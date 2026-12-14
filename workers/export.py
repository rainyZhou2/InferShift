"""Scope-bound history and activity export. No control mutations or archival deletion."""
import argparse
import fcntl
import hashlib
import itertools
import os
from pathlib import Path
import signal
import sqlite3
import sys
import threading
import time
import hmac
import re

from workers.evidence import encode
from workers.outbox import Outbox
from workers.export_targets import Publisher, fetch
from workers.site_transport import auth, origin
from workers.telemetry import ID, check, load, number


def validate(config):
    check(set(config) in ({"tenant", "scope", "targets"}, {"tenant", "scope", "targets", "control"}))
    check(ID.fullmatch(config["tenant"]) and ID.fullmatch(config["scope"]))
    targets = config["targets"]
    check(targets and set(targets) <= {"clickhouse", "s3", "kafka"})
    for kind, target in targets.items():
        if kind != "kafka" or "brokers" not in target:
            origin(target["endpoint"])
        if kind == "s3":
            check(set(target) == {"endpoint", "region", "bucket"} and ID.fullmatch(target["region"]))
            check(re.fullmatch("[a-z0-9][a-z0-9-]{1,61}[a-z0-9]", target["bucket"]))
        elif kind == "kafka":
            check(set(target) in ({"endpoint", "topic"}, {"brokers", "topic"}))
            check(re.fullmatch("[a-zA-Z0-9][a-zA-Z0-9_.-]{0,248}", target["topic"]))
            if "brokers" in target:
                brokers = target["brokers"]
                check(type(brokers) is list and 1 <= len(brokers) <= 16)
                check(len({b.lower() for b in brokers}) == len(brokers))
                for address in brokers:
                    check(re.fullmatch(r"[A-Za-z0-9][A-Za-z0-9.-]{0,252}:[1-9][0-9]{0,4}", address))
                    check(int(address.split(":")[1]) <= 65535)
        else:
            check(set(target) == {"endpoint", "table"})
            check(re.fullmatch(r"[a-zA-Z_][a-zA-Z_0-9]{0,62}(?:\.[a-zA-Z_][a-zA-Z_0-9]{0,62})?", target["table"]))
    if "control" in config:
        c = config["control"]
        check(set(c) == {"endpoint", "clusters", "hours", "activity"})
        origin(c["endpoint"])
        check(type(c["clusters"]) is list and type(c["activity"]) is bool)
        check(c["clusters"] or c["activity"])
        check(len(set(c["clusters"])) == len(c["clusters"]) <= 32 and all(ID.fullmatch(i) for i in c["clusters"]))
        check(number(c["hours"]) and c["hours"] in (1, 6, 24, 168))


def _opaque(key, values):
    check(len(key) >= 32)
    return hmac.digest(key, encode(values), "sha256").hex()


def _event(config, key, kind, identity, version, at, payload):
    tenant, scope = config["tenant"], config["scope"]
    event_id = _opaque(key, [tenant, scope, kind, identity])
    return dict(tenant=tenant, scope=scope, kind=kind, event_id=event_id, version=version,
                at=at, payload=encode(payload).decode())


def activity(config, key, row):
    check(set(row) == {"Trace", "Span", "RequestID", "Actor", "Role", "Method", "Path", "At", "DurationMS", "Status"})
    check(all(re.fullmatch("[0-9a-f]{32}", row[k]) for k in ("Trace", "Span")))
    check(row["Role"] in ("operator", "auditor", "approver", "automation", "executor", "observer", "sre"))
    check(row["Method"] in ("POST", "PUT", "DELETE", "PATCH"))
    check(number(row["At"]) and row["At"] > 0 and number(row["DurationMS"]))
    check(number(row["Status"]) and (row["Status"] == 0 or 100 <= row["Status"] <= 599))
    check(ID.fullmatch(row["Actor"]) and (not row["RequestID"] or ID.fullmatch(row["RequestID"])))
    check(isinstance(row["Path"], str) and row["Path"].startswith("/") and len(row["Path"]) <= 256)
    data = {k: row[k] for k in ("Role", "Method", "DurationMS", "Status")}
    for k in ("Trace", "Actor", "RequestID", "Path"):
        if row[k]:
            data[k + "Digest"] = _opaque(key, [config["tenant"], config["scope"], k, row[k]])
    return _event(config, key, "activity", row["Span"], 2 if row["Status"] else 1, row["At"], data)


COUNTS = {"Count", "Eligible", "Good", "Measured", "MissingLatency", "SingleToken"}


def history(config, key, cluster, value):
    check(set(value) == COUNTS | {"Cluster", "Pool", "StepSec", "From", "To", "Series"})
    check(value["Cluster"] == cluster and ID.fullmatch(cluster) and ID.fullmatch(value["Pool"]))
    step = value["StepSec"]
    check(step in (60, 3600) and all(number(value[k]) for k in COUNTS | {"From", "To", "StepSec"}))
    check(0 < value["From"] <= value["To"] and len(value["Series"]) <= 1440)
    rows, previous = [], -1
    for point in value["Series"]:
        check(set(point) == COUNTS | {"At", "Last", "Stable", "GPUs", "Util", "KV", "RPS", "TTFT", "TPOT", "Active"})
        check(type(point["Stable"]) is bool and all(number(n) for k, n in point.items() if k != "Stable"))
        at, last = point["At"], point["Last"]
        check(previous < at and at%step == 0 and value["From"] <= at <= last <= value["To"] and last < at + step)
        check(point["Count"] > 0 and point["Count"] >= point["Eligible"] >= point["Good"])
        check(point["Eligible"] == point["Measured"] + point["MissingLatency"] + point["SingleToken"])
        check(point["Good"] <= point["Measured"] + point["SingleToken"])
        check(max(point["Util"], point["KV"]) <= 100 and point["GPUs"] > 0)
        identity = [cluster, value["Pool"], step, at]
        data = dict(point, Cluster=cluster, Pool=value["Pool"], StepSec=step)
        rows.append(_event(config, key, "history", identity, last, at, data))
        previous = at
    check(all(value[k] == sum(p[k] for p in value["Series"]) for k in COUNTS))
    return rows


def archive(config, key, path):
    check(path.is_file() and not path.is_symlink())
    with path.open("rb") as stream:
        raw = stream.read(1048577)
    check(0 < len(raw) <= 1048576 and raw.endswith(b"\n"))
    tenant, scope = config["tenant"], config["scope"]
    check(path.name == f"{tenant}.{scope}.{hashlib.sha256(raw).hexdigest()}.jsonl")
    rows = []
    for line in raw.splitlines():
        entry = load(line)
        check(set(entry) == {"Trace", "Key"})
        row = entry["Trace"]
        check(row["Status"] > 0 and re.fullmatch(f"activity/{tenant}/{scope}/[0-9]{{16}}-" + re.escape(row["Span"]), entry["Key"]))
        rows.append(activity(config, key, row))
    check(0 < len(rows) <= 96)
    return rows


class Queue(Outbox):
    """Single local publisher. Pin destinations and use the bridge's durable retry machinery."""

    def __init__(self, path, config, key):
        validate(config)
        self.capacity = 4096
        self.tenant, self.scope = config["tenant"], config["scope"]
        self.targets = sorted(config["targets"])
        super().__init__(path)
        try:
            self.db.execute("CREATE TABLE IF NOT EXISTS pages(id INTEGER PRIMARY KEY, cursor TEXT)")
            self.enqueue("@destination", _opaque(key, ["export-v1", config]), [])
        except BaseException:
            self.db.close()
            raise

    def __enter__(self):
        return self

    def __exit__(self, *args):
        self.db.close()

    def compact(self):
        return self.archive()

    def stage(self, records):
        check(len(records) <= 1440)
        with self.db:
            self.db.execute("BEGIN IMMEDIATE")
            fresh = []
            for row in records:
                check((row["tenant"], row["scope"]) == (self.tenant, self.scope))
                check(row["kind"] in ("activity", "history") and len(encode(row)) <= 4096)
                name = f"{row['event_id']}/{row['version']}"
                digest = hashlib.sha256(encode(row)).hexdigest()
                if not self.known(name, digest):
                    fresh.append(row)
                    self.db.execute("INSERT INTO batches VALUES(?,?)", (name, digest))
            if not fresh:
                return
            tasks = [(target, fresh[i:i + 64], None)
                     for i in range(0, len(fresh), 64) for target in self.targets]
            pending, = self.db.execute("SELECT COUNT(*) FROM spool WHERE state!='sent'").fetchone()
            if pending + len(tasks) > self.capacity:
                raise BufferError("export-backpressure")
            digest = hashlib.sha256(encode(tasks)).hexdigest()
            self.enqueue("@group/" + digest, digest, tasks)


def collect(queue, config, credentials, key):
    control = config["control"]
    uri = origin(control["endpoint"])
    folder = credentials / "control"
    context, headers = auth(folder, "token")
    context.load_cert_chain(folder / "tls.crt", folder / "tls.key")

    def get(path):
        return load(fetch(uri, context, headers, path, maximum=8388608))

    overview = get("/v1/console")
    user = overview["User"]
    check(overview["Environment"] == "control" and user["Role"] == "auditor")
    check((user["Tenant"], user["Scope"]) == (config["tenant"], config["scope"]))
    for cluster in control["clusters"]:
        path = f"/v1/insights/history?cluster={cluster}&hours={control['hours']}"
        queue.stage(history(config, key, cluster, get(path)))
    if control["activity"]:
        scan_activity(queue, config, key, get)


def scan_activity(queue, config, key, get, limit=16):
    row = queue.db.execute("SELECT cursor FROM pages WHERE id=1").fetchone()
    after = row[0] if row else ""
    for _ in range(limit):
        page = get("/v1/activity" + ("?after=" + after if after else ""))
        next_page = page["Next"]
        check(next_page == "" or (re.fullmatch("[0-9]{16}-[0-9a-f]{32}", next_page) and next_page > after))
        check(type(page["Rows"]) is list and len(page["Rows"]) <= 50)
        queue.stage([activity(config, key, r) for r in page["Rows"]])
        with queue.db:
            queue.db.execute("INSERT OR REPLACE INTO pages VALUES(1,?)", (next_page,))
        if not next_page:
            break
        after = next_page


def cycle(args, queue, config, key):
    errors = []
    if not args.flush:
        if "control" in config:
            try:
                collect(queue, config, args.credentials, key)
            except (OSError, BufferError, ValueError, TypeError, IndexError, AttributeError, KeyError, OverflowError, RecursionError) as exc:
                errors.append(type(exc).__name__)
        if args.archives:
            check(args.archives.is_dir())
            files = list(itertools.islice(args.archives.glob("*.jsonl"), 4097))
            check(len(files) <= 4096)
            for path in sorted(files):
                try:
                    queue.stage(archive(config, key, path))
                except (OSError, BufferError, ValueError, TypeError, IndexError, AttributeError, KeyError, OverflowError, RecursionError) as exc:
                    errors.append(type(exc).__name__)
        check("control" in config or args.archives)
    if args.send:
        queue.flush(Publisher(config, args.credentials), int(time.time()))
    counts = dict(queue.db.execute("SELECT state,count(*) FROM spool GROUP BY state"))
    ok = not errors and not counts.get("dead") and (not args.send or not counts.get("pending"))
    print(encode(dict(status=("SENT" if args.send else "STAGED") if ok else "UNKNOWN",
                      rejected=len(errors), errors=sorted(set(errors)), counts=counts)).decode(), flush=True)
    return 0 if ok else 2


def run(args):
    with args.config.open("rb") as stream:
        raw = stream.read(1048577)
    check(len(raw) <= 1048576)
    config = load(raw)
    key = (args.credentials / "export.key").read_bytes()
    check(32 <= len(key) <= 4096)
    with (args.db.parent / (args.db.name + ".lock")).open("a") as lock:
        fcntl.flock(lock, fcntl.LOCK_EX | fcntl.LOCK_NB)
        with Queue(args.db, config, key) as queue:
            if args.status or args.compact or args.retry:
                if args.retry:
                    queue.retry(args.retry)
                if args.compact:
                    queue.compact()
                print(encode(queue.status()).decode())
                return 0
            stopped = threading.Event()
            signal.signal(signal.SIGTERM, lambda *_:stopped.set())
            signal.signal(signal.SIGINT, lambda *_:stopped.set())
            while not stopped.is_set():
                result = cycle(args, queue, config, key)
                if not args.interval:
                    return result
                stopped.wait(args.interval)


def main():
    parser = argparse.ArgumentParser()
    for name in ("db", "config", "credentials", "archives"):
        parser.add_argument("--" + name, type=Path, required=name != "archives")
    parser.add_argument("--send", action="store_true")
    parser.add_argument("--interval", type=int, default=0)
    commands = parser.add_mutually_exclusive_group()
    commands.add_argument("--flush", action="store_true")
    commands.add_argument("--status", action="store_true")
    commands.add_argument("--compact", action="store_true")
    commands.add_argument("--retry")
    args = parser.parse_args()
    if args.flush and not args.send or not (args.interval == 0 or 10 <= args.interval <= 86400):
        parser.error("flush requires --send, interval must be zero or 10..86400 seconds")
    os.umask(0o077)
    try:
        return run(args)
    except (OSError, BufferError, KeyError, TypeError, ValueError, sqlite3.Error, OverflowError, RecursionError, IndexError, AttributeError) as exc:
        print(encode(dict(status="UNKNOWN", reason=type(exc).__name__)).decode())
        return 2


if __name__ == "__main__":
    sys.exit(main())
