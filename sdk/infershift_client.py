"""Independent client, gateway and engine recorders for the local site collector."""
import hashlib
import hmac
import json
import os
from pathlib import Path
import re
import sqlite3
import tempfile
import time


def _check(ok):
    if not ok:
        raise ValueError("invalid-site-event")


def _int(n):
    return type(n) is int and 0 <= n < 2**53


def _encode(data):
    return json.dumps(data, sort_keys=True, separators=(",", ":"), allow_nan=False).encode()


def _wall_ms():
    return time.time_ns() // 1000000


def regional_request_id(tenant, scope, package_id, request_id):
    """Derive the regional logical ID for observation before an L7 edge call."""
    fields = tenant, scope, package_id, request_id
    _check(all(type(v) is str and re.fullmatch("[a-z0-9][a-z0-9-]{0,62}", v) for v in fields))
    return hashlib.sha256(_encode("requests/" + "/".join(fields))).hexdigest()[:48]


class Recorder:
    """One writer per thread, one SQLite file per source and binding. Close on exit."""

    def __init__(self, db, role, source, boot, binding, signing_key, join_key, *, capacity=500000):
        _check(role in ("client", "gateway", "engine") and signing_key != join_key)
        _check(min(len(signing_key), len(join_key)) >= 32 and _int(capacity) and 0 < capacity <= 5000000)
        _check(all(re.fullmatch("[a-z0-9][a-z0-9-]{0,62}", v) for v in (source, boot)))
        _check(set(binding) == {"cluster", "pool", "generation", "model", "group", "target", "route", "revision"})
        self.identity = dict(role=role, source=source, boot=boot, binding=dict(binding))
        self.key, self.join_key, self.capacity = signing_key, join_key, capacity
        fingerprint = self._fingerprint()
        self.db = sqlite3.connect(db, timeout=1)
        try:
            self.db.executescript("""
                PRAGMA journal_mode=WAL;
                PRAGMA synchronous=FULL;
                CREATE TABLE IF NOT EXISTS state(id INTEGER PRIMARY KEY, identity BLOB, until INTEGER, seq INTEGER, n INTEGER);
                CREATE TABLE IF NOT EXISTS events(start INTEGER, token BLOB, body BLOB, PRIMARY KEY(start,token));
                CREATE TABLE IF NOT EXISTS seals(start INTEGER PRIMARY KEY, end INTEGER, watermark INTEGER, first INTEGER);
                CREATE TABLE IF NOT EXISTS frontier(id INTEGER PRIMARY KEY, watermark INTEGER NOT NULL);
            """)
            with self.db:
                self.db.execute("INSERT OR IGNORE INTO state VALUES(1,?,0,0,0)", (fingerprint,))
                self.db.execute("INSERT OR IGNORE INTO frontier SELECT 1,coalesce(max(watermark),0) FROM seals")
                _check(self.db.execute("SELECT identity FROM state").fetchone()[0] == fingerprint)
        except BaseException:
            self.close()
            raise

    def _fingerprint(self):
        digest = hashlib.sha256(_encode(self.identity) + hashlib.sha256(self.join_key).digest()).digest()
        return hmac.digest(self.key, digest, "sha256")

    def close(self):
        self.db.close()

    def __enter__(self):
        return self

    def __exit__(self, *exc):
        self.close()

    def _token(self, name, value):
        _check(type(value) is str and 0 < len(value) <= 256)
        return hmac.digest(self.join_key, _encode([name, value]), "sha256").hex()

    def _record(self, start, logical, time_ms, event, **fields):
        _check(event.split(".")[0] == self.identity["role"])
        _check(_int(start) and start > 0 and _int(time_ms) and time_ms >= start * 1000)
        _check(all(_int(v) for k, v in fields.items() if k not in ("outcome", "work")))
        _check(fields.get("attempt", 1) > 0)
        token = self._token("logical", logical)
        row = dict(logical=token, event=event, timeMs=time_ms, **fields)
        index = _encode([token, fields.get("attempt"), fields.get("work")])
        with self.db:
            self.db.execute("BEGIN IMMEDIATE")
            until, n = self.db.execute("SELECT until,n FROM state").fetchone()
            _check(start >= until)
            old = self.db.execute("SELECT body FROM events WHERE start=? AND token=?", (start, index)).fetchone()
            if old:
                _check(old[0] == _encode(row))
                return
            if n >= self.capacity:
                raise BufferError("site-journal-full")
            self.db.execute("INSERT INTO events VALUES(?,?,?)", (start, index, _encode(row)))
            self.db.execute("UPDATE state SET n=n+1")

    def request(self, start, logical, timeout_ms, *, clock_ms=_wall_ms):
        """Call at first send. All retries belong to this original arrival window."""
        sent = clock_ms()
        _check(_int(timeout_ms) and timeout_ms > 0)
        self._record(start, logical, sent, "client.request", deadlineMs=sent + timeout_ms)
        return ClientTrace(self, start, logical, sent, clock_ms)

    def start(self, start, logical, attempt, time_ms):
        self._record(start, logical, time_ms, "gateway.start", attempt=attempt)

    def skipped(self, start, logical, attempt, time_ms):
        """Only after the engine confirms that the attempt did no work."""
        self._record(start, logical, time_ms, "engine.skipped", attempt=attempt)

    def work(self, start, logical, attempt, time_ms, work_id, inputs, hits, generated):
        _check(_int(hits) and _int(inputs) and hits <= inputs)
        self._record(start, logical, time_ms, "engine.work", attempt=attempt,
                     work=self._token("work", work_id), inputTokens=inputs,
                     hitTokens=hits, generatedTokens=generated)

    def seal(self, start, end, watermark, *, empty=False):
        """Seal in arrival-window order. Caller attests completeness through watermark UTC seconds."""
        _check(all(_int(n) for n in (start, end, watermark)) and 0 < start < end <= watermark)
        with self.db:
            self.db.execute("BEGIN IMMEDIATE")
            _check(self.db.execute("SELECT identity FROM state").fetchone()[0] == self._fingerprint())
            old = self.db.execute("SELECT end,watermark,first FROM seals WHERE start=?", (start,)).fetchone()
            if old:
                _check(old[:2] == (end, watermark))
                first = old[2]
            else:
                until, seq = self.db.execute("SELECT until,seq FROM state").fetchone()
                _check(until in (0, start))
                _check(watermark >= self.db.execute("SELECT watermark FROM frontier WHERE id=1").fetchone()[0])
                _check(not self.db.execute("SELECT 1 FROM events WHERE start>=? AND start<? AND start<>? LIMIT 1",
                                           (until, end, start)).fetchone())
                first = seq + 1
            rows = []
            for i, (raw,) in enumerate(self.db.execute("SELECT body FROM events WHERE start=? ORDER BY rowid LIMIT 100001",
                                                     (start,))):
                item = json.loads(raw)
                _check(i < 100000 and max(item["timeMs"], item.get("deadlineMs", 0)) <= watermark*1000)
                _check(item["event"] != "client.request" or item["timeMs"] < end*1000)
                rows.append(dict(item, seq=first + i, source=self.identity["source"], boot=self.identity["boot"]))
            _check(empty is (not rows) and _int(first + len(rows)))
            value = dict(self.identity, start=start, end=end, watermark=watermark, records=rows, first=first, empty=empty)
            payload = _encode(value)
            _check(len(payload) < 32000000)
            if not old:
                self.db.execute("INSERT INTO seals VALUES(?,?,?,?)", (start, end, watermark, first))
                self.db.execute("UPDATE state SET until=?,seq=?", (end, first + len(rows)-1))
                self.db.execute("UPDATE frontier SET watermark=? WHERE id=1", (watermark,))
        return dict(value, signature=hmac.digest(self.key, payload, "sha256").hex())

    def export(self, directory, start, end, watermark, *, empty=False):
        """Publish an immutable sealed envelope on a filesystem supporting atomic links."""
        payload = _encode(self.seal(start, end, watermark, empty=empty))
        path = Path(directory) / f"{start}-{self.identity['source']}.json"
        with tempfile.NamedTemporaryFile(dir=directory, delete=False) as f:
            tmp = Path(f.name)
            try:
                f.write(payload)
                os.fchmod(f.fileno(), 0o640)
                f.flush()
                os.fsync(f.fileno())
                os.link(tmp, path)
            except FileExistsError:
                _check(not path.is_symlink() and path.stat().st_size == len(payload) and path.read_bytes() == payload)
            finally:
                tmp.unlink()
        directory_fd = os.open(directory, os.O_RDONLY)
        try:
            os.fsync(directory_fd)
        finally:
            os.close(directory_fd)
        return path

    def archive_through(self, end):
        """Only after independent receipt and backup. Keep sequence and closed-window fence."""
        _check(_int(end))
        with self.db:
            self.db.execute("BEGIN IMMEDIATE")
            _check(self.db.execute("SELECT until FROM state").fetchone()[0] >= end)
            count = self.db.execute("DELETE FROM events WHERE start IN (SELECT start FROM seals WHERE end<=?)",
                                    (end,)).rowcount
            self.db.execute("DELETE FROM seals WHERE end<=?", (end,))
            self.db.execute("UPDATE state SET n=n-?", (count,))
            return count


class ClientTrace:
    def __init__(self, recorder, start, logical, sent, clock):
        self.recorder, self.start, self.logical = recorder, start, logical
        self.clock, self.previous = clock, sent
        self.tokens, self.ended = {}, set()

    def _now(self, attempt):
        t = self.clock()
        _check(_int(attempt) and attempt > 0 and attempt not in self.ended and _int(t) and t >= self.previous)
        self.previous = t
        return t

    def visible(self, attempt, tokens=1):
        """Call once per visible chunk with exact visible token count, never a byte count."""
        _check(_int(tokens) and tokens > 0)
        now = self._now(attempt)
        first, _, count = self.tokens.get(attempt, (now, now, 0))
        self.tokens[attempt] = first, now, count + tokens

    def last_frame(self, attempt):
        """Only after the consumer verified and accepted the final frame."""
        _check(attempt in self.tokens)
        self._finish(attempt, "client.last_frame", "delivered")

    def closed(self, attempt, outcome):
        _check(outcome in ("rejected", "interrupted", "timeout", "cancelled"))
        self._finish(attempt, "client.closed", outcome)

    def _finish(self, attempt, event, outcome):
        first, last, count = self.tokens.get(attempt, (0, 0, 0))
        self.recorder._record(self.start, self.logical, self._now(attempt), event, attempt=attempt,
                              outcome=outcome, firstMs=first, lastMs=last, outputTokens=count)
        self.ended.add(attempt)
