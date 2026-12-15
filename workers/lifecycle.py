"""Signed, resumable vLLM event transfer and conservative release.v1 assembly."""
import argparse
from contextlib import closing
import hashlib
import hmac
import os
from pathlib import Path
import sqlite3
import sys
import time

from workers.evidence import encode
from workers.lifecycle_journal import ENGINE_ID, FRONT, NONCE, SCHEDULER, database, validate_binding
from workers.recovery_readback import matching_holds
from workers.site import publish, read
from workers.telemetry import ID, check, number

PAGE = 4096
FIELDS = ("seq", "id", "plan", "route", "engine", "event", "timeMs", "boot")


def _read_only(path):
    return sqlite3.connect(Path(path).absolute().as_uri() + "?mode=ro", uri=True, timeout=1)


def export(path, target, key, after=0, limit=PAGE):
    check(number(after) and number(limit) and 0 < limit <= PAGE)
    check(ID.fullmatch(target) and 32 <= len(key) <= 4096)
    with closing(_read_only(path)) as db:
        db.execute("BEGIN")
        source, stream = db.execute("SELECT target,stream FROM origin").fetchone()
        head = db.execute("SELECT coalesce(max(seq),0) FROM lifecycle").fetchone()[0]
        check(source == target and head >= after)
        events = [dict(zip(FIELDS, row)) for row in db.execute("""
            SELECT seq,rid,plan,route,engine,event,time_ms,boot
            FROM lifecycle JOIN attempts USING(engine) WHERE seq>? ORDER BY seq LIMIT ?
        """, (after, limit))]
    check(len(events) == min(limit, head-after))
    page = dict(kind="lifecycle.v1", target=target, stream=stream, head=head, after=after, events=events)
    page["signature"] = hmac.digest(key, encode(page), "sha256").hex()
    return page


def _verify(page, target, key):
    data = dict(page)
    signature = data.pop("signature")
    check(32 <= len(key) <= 4096 and hmac.compare_digest(signature, hmac.digest(key, encode(data), "sha256").hex()))
    check(set(data) == {"kind", "target", "stream", "head", "after", "events"})
    check(data["kind"] == "lifecycle.v1" and ID.fullmatch(target) and data["target"] == target)
    check(NONCE.fullmatch(data["stream"]) and number(data["head"]) and number(data["after"]))
    events = data["events"]
    check(type(events) is list and len(events) <= PAGE and data["after"]+len(events) <= data["head"])
    for seq, event in enumerate(events, data["after"]+1):
        check(set(event) == set(FIELDS) and number(event["seq"]) and event["seq"] == seq)
        validate_binding(event["id"], event["plan"], event["route"])
        check(number(event["timeMs"]) and event["timeMs"] > 0 and NONCE.fullmatch(event["boot"]))
        check(ENGINE_ID.fullmatch(event["engine"]) and event["event"] in FRONT | SCHEDULER)


def _archive(db):
    db.executescript("""
        CREATE TABLE IF NOT EXISTS sources(
            target TEXT PRIMARY KEY, stream TEXT UNIQUE, key_hash BLOB UNIQUE,
            ack INTEGER, head INTEGER, conflict INTEGER);
        CREATE TABLE IF NOT EXISTS received(
            target TEXT, seq INTEGER, rid TEXT, plan TEXT, route TEXT, engine TEXT,
            event TEXT, time_ms INTEGER, boot TEXT, PRIMARY KEY(target,seq), UNIQUE(target,engine,event));
        CREATE INDEX IF NOT EXISTS by_request ON received(route,plan,rid,seq);
        CREATE TABLE IF NOT EXISTS receipts(
            route TEXT, plan TEXT, rid TEXT, target TEXT, first_ms INTEGER, last_ms INTEGER, kv_ms INTEGER,
            PRIMARY KEY(route,plan,rid));
        CREATE INDEX IF NOT EXISTS unresolved ON receipts(route,plan) WHERE kv_ms IS NULL;
    """)


def _confirmed(rows):
    if not 5 <= len(rows) <= 6 or len({row[:2] for row in rows}) != 1:
        return False
    if rows[0][2] != "accepted" or any(a[3] > b[3] for a, b in zip(rows, rows[1:])):
        return False
    front = [(event, boot) for _, _, event, _, boot in rows if event in FRONT]
    scheduler = [(event, boot) for _, _, event, _, boot in rows if event in SCHEDULER]
    if len(front) != 2 or front[0][1] != front[1][1] or len({boot for _, boot in scheduler}) != 1:
        return False
    stages = [event for event, _ in scheduler]
    if stages == ["queued", "running", "finished", "kv_released"]:
        return front[1][0] == "returned"
    return (front[1][0] in ("returned", "disconnected") and
            stages in (["queued", "cancelled", "kv_released"], ["queued", "running", "cancelled", "kv_released"]))


def _index(db, identity):
    rows = db.execute("""
        SELECT target,engine,event,time_ms,boot FROM received
        WHERE route=? AND plan=? AND rid=? ORDER BY seq LIMIT 7
    """, identity).fetchall()
    released = next(row[3] for row in rows if row[2] == "kv_released") if _confirmed(rows) else None
    db.execute("INSERT OR REPLACE INTO receipts VALUES(?,?,?,?,?,?,?)",
               (*identity, rows[0][0], rows[0][3], rows[-1][3], released))


def _merge(db, target, key, page):
    source = target, page["stream"], hashlib.sha256(key).digest()
    db.execute("INSERT OR IGNORE INTO sources VALUES(?,?,?,0,0,0)", source)
    state = db.execute("SELECT stream,key_hash,conflict,ack FROM sources WHERE target=?", (target,)).fetchone()
    if not state or state[:3] != (*source[1:], 0):
        return None
    ack = state[3]
    db.execute("SAVEPOINT event_page")
    changed = set()
    for row in page["events"]:
        values = (target, *(row[k] for k in FIELDS))
        if db.execute("INSERT OR IGNORE INTO received VALUES(?,?,?,?,?,?,?,?,?)", values).rowcount:
            changed.add((row["route"], row["plan"], row["id"]))
        elif db.execute("SELECT * FROM received WHERE target=? AND seq=?", (target, row["seq"])).fetchone() != values:
            db.execute("ROLLBACK TO event_page")
            return None
    for identity in changed:
        _index(db, identity)
    for (seq,) in db.execute("SELECT seq FROM received WHERE target=? AND seq>? ORDER BY seq", (target, ack)):
        if seq != ack+1:
            break
        ack = seq
    db.execute("UPDATE sources SET ack=?,head=max(head,?) WHERE target=?", (ack, page["head"], target))
    return ack


def ingest(path, target, key, page):
    """Commit a signed page. Return only the highest contiguous durable sequence."""
    _verify(page, target, key)
    with closing(database(path)) as db:
        _archive(db)
        with db:
            ack = _merge(db, target, key, page)
            if ack is None:
                db.execute("UPDATE sources SET conflict=1 WHERE target=?", (target,))
        if ack is None:
            raise ValueError("lifecycle-conflict-manual-review")
        return ack


def status(path, target):
    with closing(_read_only(path)) as db:
        db.execute("BEGIN")
        state = db.execute("SELECT ack,head,conflict FROM sources WHERE target=?", (target,)).fetchone()
        check(state is not None)
        rows = db.execute("""
            SELECT route,plan,rid FROM receipts WHERE target=? AND kv_ms IS NULL
            ORDER BY route,plan,rid LIMIT 49
        """, (target,)).fetchall()
        return dict(ack=state[0], head=state[1], conflict=bool(state[2]), truncated=len(rows) > 48,
                    unconfirmed=[dict(route=r, plan=p, id=i) for r, p, i in rows[:48]])


def release(path, pending, traces, now):
    """Use trusted pending and HOLD readbacks from the same regional domain; never issue a grant."""
    route, plan, grant = pending["Route"], pending["Plan"], pending["GrantID"]
    holds = matching_holds(pending, traces)
    check(number(now) and pending["Since"] < now)
    records = []
    with closing(_read_only(path)) as db:
        db.execute("BEGIN")
        if db.execute("SELECT 1 FROM receipts WHERE route=? AND plan=? AND kv_ms IS NULL LIMIT 1",
                      (route, plan)).fetchone():
            raise ValueError("unresolved-lifecycle-manual-review")
        for trace in holds:
            rid = trace["RequestID"]
            check(ID.fullmatch(trace["Target"]) and trace["Decode"] == "")
            check(trace["Reason"] in {"engine-unconfirmed", "release-unconfirmed"})
            check(number(trace["At"]) and number(trace.get("TerminalMS")))
            check(0 < trace["At"] * 1000 <= trace["TerminalMS"] <= now * 1000)
            row = db.execute("""
                SELECT first_ms,last_ms,kv_ms FROM receipts JOIN sources USING(target)
                WHERE route=? AND plan=? AND rid=? AND target=? AND conflict=0 AND ack=head
            """, (route, plan, rid, trace["Target"])).fetchone()
            if (not row or not trace["At"]*1000 <= row[0] <= trace["TerminalMS"]
                    or not row[0] <= row[1] <= now*1000):
                raise ValueError("unconfirmed-lifecycle-manual-review")
            records.append(dict(id=rid, event="gateway.terminal", timeMs=trace["TerminalMS"], grant=grant))
            records.append(dict(id=rid, event="engine.kv_released", timeMs=row[2], grant=grant))
    return dict(kind="release.v1", route=route, plan=plan, grant=grant, watermark=now, records=records,
                queued=0, retrying=0, inFlight=0, kv=0)


def main():
    parser = argparse.ArgumentParser()
    commands = parser.add_subparsers(dest="command", required=True)
    for cmd in ("export", "ingest", "status", "release"):
        sub = commands.add_parser(cmd)
        sub.add_argument("--db", required=True, type=Path)
        if cmd != "release":
            sub.add_argument("--target", required=True)
        if cmd == "status":
            continue
        if cmd != "release":
            sub.add_argument("--key", required=True, type=Path)
        if cmd != "ingest":
            sub.add_argument("--out", required=True, type=Path)
        if cmd == "export":
            sub.add_argument("--after", type=int, default=0)
        elif cmd == "ingest":
            sub.add_argument("--input", required=True, type=Path)
        else:
            sub.add_argument("--pending", required=True, type=Path)
            sub.add_argument("--holds", required=True, type=Path)
    args = parser.parse_args()
    os.umask(0o077)
    if args.command == "status":
        result = status(args.db, args.target)
    elif args.command == "release":
        value = release(args.db, read(args.pending), read(args.holds, 32000000), int(time.time()))
        publish(args.out, encode(value), immutable=True)
        result = dict(records=len(value["records"]), watermark=value["watermark"])
    else:
        key = args.key.read_bytes()
        if args.command == "export":
            page = export(args.db, args.target, key, args.after)
            publish(args.out, encode(page), immutable=True)
            result = dict(last=args.after+len(page["events"]), head=page["head"])
        else:
            result = dict(ack=ingest(args.db, args.target, key, read(args.input, 32000000)))
    print(encode(result).decode())


if __name__ == "__main__":
    try:
        main()
    except (ValueError, KeyError, TypeError, OSError, sqlite3.Error, RecursionError) as exc:
        sys.exit("lifecycle-unconfirmed manual-review " + type(exc).__name__)
