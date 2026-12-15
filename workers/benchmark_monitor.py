"""Bounded, replayable isolated benchmark campaigns. No network or control-plane client."""
from contextlib import closing
from itertools import islice
import math
from pathlib import Path
import sqlite3
import time

from workers.benchmark_validation import evaluate_window
from workers.evidence import encode
from workers.profiles import _digest
from workers.site import publish, read
from workers.site_calibration import Rejected, validate
from workers.telemetry import check, load, number

MAX_REPORTS = 1024
MAX_BYTES = 128000000
SCHEMA = "benchmark-monitor.v1"


def _append(db, reports, verify_from):
    count, size, latest = db.execute("SELECT count(*), coalesce(sum(length(body)),0), max(start) FROM ramps").fetchone()
    frozen = latest is not None and latest >= verify_from
    for value in reports:
        run = value["run"]
        validate(run)
        check(number(value["start"]))
        body = encode(value)
        check(len(body) <= 8000000)
        existing = db.execute("SELECT body FROM ramps WHERE incident=?", (run["incident"],)).fetchone()
        if existing:
            if existing[0] != body:
                raise Rejected("incident-conflict")
            continue
        if frozen and value["start"] < verify_from:
            raise Rejected("frozen-fit")
        count += 1
        size += len(body)
        if count > MAX_REPORTS or size > MAX_BYTES:
            raise Rejected("campaign-full")
        db.execute("INSERT INTO ramps VALUES (?,?,?)", (run["incident"], value["start"], body))
    return [load(body) for body, in db.execute("SELECT body FROM ramps ORDER BY start")]


def _campaign(db, catalog, reports, now, split, result):
    db.execute("CREATE TABLE IF NOT EXISTS campaign(binding TEXT PRIMARY KEY, watermark INTEGER, invalid TEXT)")
    db.execute("CREATE TABLE IF NOT EXISTS ramps(incident TEXT PRIMARY KEY, start INTEGER, body BLOB)")
    binding = _digest([SCHEMA, result["catalogDigest"], split])
    row = db.execute("SELECT binding, watermark, invalid FROM campaign").fetchone()
    if row is None:
        db.execute("INSERT INTO campaign VALUES (?,?,NULL)", (binding, now))
    elif row[0] != binding:
        db.execute("UPDATE campaign SET invalid='catalog-mismatch'")
        return dict(reason="catalog-mismatch")
    elif now < row[1]:
        return dict(reason="clock-regression")
    elif row[2]:
        return dict(reason=row[2])
    db.execute("UPDATE campaign SET watermark=?", (now,))
    db.execute("SAVEPOINT batch")
    try:
        ordered = _append(db, reports, split)
        return evaluate_window(catalog, ordered, now, split)
    except (ValueError, TypeError, KeyError, IndexError, AttributeError, OverflowError, RecursionError) as exc:
        reason = str(exc) if isinstance(exc, Rejected) else "invalid-evidence"
        if reason != "missing-profile":
            db.execute("ROLLBACK TO batch")
            db.execute("UPDATE campaign SET invalid=?", (reason,))
        return dict(reason=reason)


def refresh(state, catalog, reports, as_of, verify_from):
    """Commit one bounded batch atomically. Replays preserve incident identity across restarts."""
    check(number(as_of) and as_of and number(verify_from) and verify_from)
    check(not Path(state).is_symlink() and len(reports) <= MAX_REPORTS)
    result = dict(schema=SCHEMA, asOf=as_of, verifyFrom=verify_from, catalogDigest=_digest(catalog),
                  mode="Advisory", writeEnabled=False)
    with closing(sqlite3.connect(state, timeout=5)) as db, db:
        db.execute("PRAGMA synchronous=FULL")
        db.execute("BEGIN IMMEDIATE")
        result.update(_campaign(db, catalog, reports, as_of, verify_from, result))
    result["status"] = "UNKNOWN" if "reason" in result else "OBSERVED"
    result["digest"] = _digest(result)
    return result


def _inbox(directory):
    check(directory.is_dir() and not directory.is_symlink())
    paths = list(islice(directory.glob("*.json"), MAX_REPORTS + 1))
    check(len(paths) <= MAX_REPORTS)
    return sorted(paths)


def collect(args):
    """Read atomically published local reports. A watch loop never initiates inference."""
    import fcntl
    check(args.interval_sec is None or (args.inbox and args.as_of is None and 1 <= args.interval_sec <= 3600))
    check(not args.inbox or args.output.resolve().parent != args.inbox.resolve())
    check(args.output.resolve() not in {args.catalog.resolve(), args.state.resolve()})
    check(args.output.resolve() not in {p.resolve() for p in args.reports})
    check(not args.output.is_symlink() and not args.state.is_symlink())
    with Path(str(args.state)+".lock").open("a") as state, Path(str(args.output)+".lock").open("a") as output:
        for lock in (state, output):
            fcntl.flock(lock, fcntl.LOCK_EX | fcntl.LOCK_NB)
        return _watch(args)


def _changes(args, seen):
    paths = list(args.reports) + (_inbox(args.inbox) if args.inbox else [])
    check(len(paths) <= MAX_REPORTS)
    current = {}
    for path in paths:
        stat = path.lstat()
        current[path] = (stat.st_ino, stat.st_mtime_ns, stat.st_ctime_ns, stat.st_size)
    changes = [p for p in paths if seen.get(p) != current[p]]
    check(sum(current[p][-1] for p in changes) <= MAX_BYTES)
    return current, [read(path, 8000000) for path in changes]


def _watch(args):
    if args.output.exists():
        prior = read(args.output, MAX_BYTES)
        check(prior["schema"] == SCHEMA and prior.pop("digest") == _digest(prior))
    seen, result = {}, {}
    while True:
        try:
            if seen and not args.state.is_file():
                raise sqlite3.DatabaseError("missing campaign")
            current, batch = _changes(args, seen)
            catalog = read(args.catalog)
            now = math.ceil(time.time()) if args.as_of is None else args.as_of
            if (not batch and result.get("catalogDigest") == _digest(catalog)
                    and result["asOf"] <= now < result.get("until", 0) and args.output.is_file()):
                time.sleep(args.interval_sec)
                continue
            result = refresh(args.state, catalog, batch, now, args.verify_from)
            seen = current
        except (ValueError, OSError, KeyError, TypeError, RecursionError, OverflowError, sqlite3.Error) as exc:
            reason = "state-unavailable" if isinstance(exc, sqlite3.Error) else "unreadable-input"
            result = dict(schema=SCHEMA, mode="Advisory", writeEnabled=False, status="UNKNOWN", reason=reason)
            result["digest"] = _digest(result)
        publish(args.output, encode(result) + b"\n")
        print(encode({k: result[k] for k in ("status", "reason", "digest") if k in result}).decode(), flush=True)
        if not args.interval_sec:
            return 2 if result["status"] == "UNKNOWN" else 0
        time.sleep(args.interval_sec)
