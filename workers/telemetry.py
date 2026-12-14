import argparse
from contextlib import closing
import collections
import hashlib
import hmac
import json
import os
import re
import sqlite3
import sys
from pathlib import Path

ID = re.compile(r"[a-z0-9][a-z0-9-]{0,62}")
COLUMNS = {
    "arrival": {"deadlineMs"},
    "attempt": {"attempt"},
    "no_execution": {"attempt"},
    "execution": {"attempt", "work", "inputTokens", "hitTokens", "generatedTokens"},
    "terminal": {"attempt", "outcome", "firstMs", "lastMs", "outputTokens"},
}
COMMON = {"source", "boot", "seq", "logical", "kind", "timeMs"}
OUTCOMES = {"delivered", "rejected", "interrupted", "timeout", "cancelled"}


def check(condition):
    if not condition:
        raise ValueError("invalid-evidence")


def unique(pairs):
    obj = dict(pairs)
    check(len(pairs) == len(obj))
    return obj


def load(text):
    return json.loads(text, object_pairs_hook=unique)


def number(value):
    return type(value) is int and 0 <= value < 2**53


def percentile(values):
    if not values:
        return None
    return sorted(values)[(len(values) * 99 - 1) // 100]


class Journal:
    def __init__(self, path, key, capacity=500000):
        check(len(key) >= 32 and 1 <= capacity <= 5000000)
        self.key = key
        self.capacity = capacity
        self.db = sqlite3.connect(path)
        try:
            self._initialize()
        except (sqlite3.Error, ValueError):
            self.db.close()
            raise

    def _initialize(self):
        self.db.execute("PRAGMA journal_mode=WAL")
        self.db.execute("PRAGMA synchronous=FULL")
        self.db.execute(
            "CREATE TABLE IF NOT EXISTS events("
            "source TEXT,boot TEXT,seq INTEGER,body TEXT,PRIMARY KEY(source,boot,seq)) WITHOUT ROWID"
        )

    def append(self, rows):
        with self.db:
            count = self.db.execute("SELECT count(*) FROM events").fetchone()[0]
            for row in rows:
                kind = row["kind"]
                check(kind in COLUMNS and set(row) == COMMON | COLUMNS[kind])
                for name, value in row.items():
                    if name in {"work", "logical"}:
                        check(isinstance(value, str) and 0 < len(value) <= 256)
                    elif name in {"source", "boot"}:
                        check(ID.fullmatch(value))
                    elif name == "outcome":
                        check(value in OUTCOMES)
                    elif name != "kind":
                        check(number(value))
                record = dict(row)
                for field in ("logical", "work"):
                    if field in row:
                        record[field] = hmac.digest(self.key, (field + "/" + row[field]).encode(), "sha256").hex()
                key = (row["source"], row["boot"], row["seq"])
                data = json.dumps(record, sort_keys=True, separators=(",", ":"))
                cur = self.db.execute("INSERT OR IGNORE INTO events VALUES (?,?,?,?)", (*key, data))
                if cur.rowcount:
                    count += 1
                    check(count <= self.capacity)
                else:
                    existing = self.db.execute(
                        "SELECT body FROM events WHERE source=? AND boot=? AND seq=?", key
                    ).fetchone()
                    check(existing[0] == data)

    def read(self, windows):
        check(windows)
        seen = set()
        for source, boot, first, last in windows:
            check(ID.fullmatch(source) and ID.fullmatch(boot) and number(first) and number(last))
            check(first <= last and (source, boot) not in seen)
            seen.add((source, boot))
            cursor = self.db.execute(
                "SELECT seq,body FROM events WHERE source=? AND boot=? AND seq BETWEEN ? AND ? ORDER BY seq",
                (source, boot, first, last),
            )
            expected = first
            for seq, data in cursor:
                check(seq == expected)
                expected += 1
                yield json.loads(data)
            check(expected == last + 1)


def workload_summary(requests, attempts, completed, executions, skipped, work):
    check(not (executions.keys() & skipped.keys()))
    check(all(pair in attempts and attempts[pair] <= at for pair, at in skipped.items()))
    check(all(completed[pair]["outputTokens"] == 0 for pair in skipped.keys() & completed.keys()))
    covered = len({logical for logical, _ in attempts}) == len(requests)
    for pair in attempts:
        if pair in skipped:
            continue
        ids = executions.get(pair)
        if not ids or pair in completed and sum(work[k][3] for k in ids) < completed[pair]["outputTokens"]:
            covered = False
    inputs = sum(row[1] for row in work.values())
    hits = sum(row[2] for row in work.values())
    generated = sum(row[3] for row in work.values())
    check(number(inputs) and number(generated))
    return {
        "workloadStatus": "OBSERVED" if covered else "UNKNOWN",
        "executions": len(work) if covered else None,
        "inputTokens": inputs if covered else None,
        "maxInput": max((row[1] for row in work.values()), default=0) if covered else None,
        "prefillTokens": inputs - hits if covered else None,
        "hitTokens": hits if covered else None,
        "generatedTokens": generated if covered else None,
    }


def summarize(rows, start, end, watermark, ttft, tpot):
    check(all(number(n) for n in (start, end, watermark, ttft, tpot)))
    check(0 <= start < end <= watermark and ttft > 0 and tpot > 0)
    requests = collections.defaultdict(dict)
    attempts, completed, work = {}, {}, {}
    scheduling, skipped, work_times = {}, {}, {}
    executions = collections.defaultdict(set)
    for row in rows:
        logical, kind = row["logical"], row["kind"]
        check(row["timeMs"] <= watermark)
        if kind == "arrival":
            check(start <= row["timeMs"] < end and row["deadlineMs"] >= row["timeMs"])
            check(not requests[logical])
            requests[logical] = row
            continue
        pair = (logical, row["attempt"])
        if kind == "attempt":
            check(pair not in attempts)
            attempts[pair] = row["timeMs"]
        elif kind == "no_execution":
            check(pair not in skipped)
            skipped[pair] = row["timeMs"]
        elif kind == "execution":
            check(row["hitTokens"] <= row["inputTokens"])
            scheduling[pair] = min(row["timeMs"], scheduling.get(pair, row["timeMs"]))
            value = (logical, row["inputTokens"], row["hitTokens"], row["generatedTokens"])
            check(work.setdefault(row["work"], value) == value)
            check(work_times.setdefault(row["work"], row["timeMs"]) == row["timeMs"])
            executions[pair].add(row["work"])
        else:
            check(kind == "terminal" and pair not in completed and row["outcome"] in OUTCOMES)
            completed[pair] = row
    check(requests and all(logical in requests for logical, *_ in work.values()))
    check(completed.keys() <= attempts.keys())
    check(all(pair in attempts and attempts[pair] <= at for pair, at in scheduling.items()))
    workload = workload_summary(requests, attempts, completed, executions, skipped, work)
    terminals = collections.defaultdict(list)
    unfinished = set()
    for pair, when in attempts.items():
        logical = pair[0]
        check(logical in requests and when >= requests[logical]["timeMs"])
        if pair in completed:
            check(completed[pair]["timeMs"] >= when)
            terminal = completed[pair]
            if terminal["outcome"] == "delivered":
                check(terminal["outputTokens"] > 0 and when <= terminal["firstMs"] <= terminal["lastMs"] <= terminal["timeMs"])
            terminals[logical].append(terminal)
        else:
            unfinished.add(logical)
    totals = collections.Counter()
    times, periods = [], []
    timely, single = 0, 0
    for logical, arrival in requests.items():
        sent, due = arrival["timeMs"], arrival["deadlineMs"]
        check(due <= watermark)
        results = terminals[logical]
        delivered = [r for r in results if r["outcome"] == "delivered"]
        if not delivered:
            status = "unknown"
            if results and logical not in unfinished:
                status = max(results, key=lambda r: (r["timeMs"], r["attempt"]))["outcome"]
            totals[status] += 1
            continue
        result = min(delivered, key=lambda r: (r["timeMs"], r["attempt"]))
        first, last, count = result["firstMs"], result["lastMs"], result["outputTokens"]
        elapsed = first - sent
        times.append(elapsed)
        if count > 1:
            periods.append((last - first + count - 2) // (count - 1))
        else:
            single += 1
        timely += result["timeMs"] <= due
        ok = result["timeMs"] <= due and elapsed <= ttft and (count == 1 or periods[-1] <= tpot)
        totals["good" if ok else "slow"] += 1
    delivery = "UNKNOWN" if totals["unknown"] else "OBSERVED"
    return {
        "status": "OBSERVED" if delivery == workload["workloadStatus"] == "OBSERVED" else "UNKNOWN",
        "deliveryStatus": delivery, "delivered": timely, "singleTokenDeliveries": single,
        "startMs": start, "endMs": end, "watermarkMs": watermark, "samples": len(requests),
        "attempts": len(attempts), **workload,
        "ttftP99ms": percentile(times), "tpotP99ms": percentile(periods),
        "goodputRps": totals["good"] * 1000 / (end - start), "outcomes": dict(totals),
    }


def main():
    args = argparse.ArgumentParser()
    args.add_argument("--journal", required=True)
    args.add_argument("--key", type=Path, required=True)
    args.add_argument("--window", type=Path, required=True)
    opts = args.parse_args()
    os.umask(0o077)
    try:
        spec = load(opts.window.read_text())
        journal = Journal(opts.journal, opts.key.read_bytes())
        with closing(journal.db):
            journal.append(load(line) for line in sys.stdin)
            rows = journal.read(spec.pop("sources"))
            summary = summarize(rows, **spec)
    except (ValueError, KeyError, TypeError, OSError, sqlite3.Error):
        summary = {"status": "UNKNOWN", "reason": "invalid-or-incomplete-window"}
    print(json.dumps(summary, sort_keys=True))
    return 0 if summary["status"] == "OBSERVED" else 2


if __name__ == "__main__":
    sys.exit(main())
