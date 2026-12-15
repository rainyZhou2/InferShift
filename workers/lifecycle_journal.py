"""Append-only journal shared by the authenticated ASGI listener and one vLLM engine."""
import os
import re
import secrets
import sqlite3
import time
from pathlib import Path

from workers.evidence import DIGEST
from workers.telemetry import ID, check, number

ENGINE_ID = re.compile(r"cmpl-is-[0-9a-f]{32}-0|chatcmpl-is-[0-9a-f]{32}")
NONCE = re.compile(r"[0-9a-f]{32}")
FRONT = {"accepted", "returned", "disconnected", "error"}
SCHEDULER = {"queued", "running", "finished", "cancelled", "ignored", "failed", "kv_released"}


def validate_binding(rid, plan, route):
    check(ID.fullmatch(rid) and DIGEST.fullmatch(plan))
    parts = route.split("/")
    check(len(parts) == 3 and all(ID.fullmatch(part) for part in parts))


def database(path):
    db = sqlite3.connect(path, timeout=.1)
    try:
        db.execute("PRAGMA journal_mode=WAL")
        db.execute("PRAGMA synchronous=FULL")
        db.execute("PRAGMA foreign_keys=ON")
        return db
    except sqlite3.Error:
        db.close()
        raise


def now_ms():
    return time.time_ns() // 1_000_000


class Journal:
    @classmethod
    def configured(cls):
        path = Path(os.environ["INFERSHIFT_LIFECYCLE_DB"])
        check(path.is_absolute() and not path.is_symlink())
        return cls(path, os.environ["INFERSHIFT_LIFECYCLE_TARGET"])

    def __init__(self, path, target, *, clock_ms=now_ms):
        check(ID.fullmatch(target))
        self.clock_ms = clock_ms
        self.boot = secrets.token_hex(16)
        self.db = database(path)
        try:
            self.db.executescript("""
                CREATE TABLE IF NOT EXISTS origin(singleton INTEGER PRIMARY KEY, target TEXT, stream TEXT);
                CREATE TABLE IF NOT EXISTS attempts(
                    engine TEXT PRIMARY KEY, rid TEXT, plan TEXT, route TEXT, UNIQUE(route,plan,rid));
                CREATE TABLE IF NOT EXISTS lifecycle(
                    seq INTEGER PRIMARY KEY, engine TEXT REFERENCES attempts(engine),
                    event TEXT, time_ms INTEGER, boot TEXT, UNIQUE(engine,event));
            """)
            with self.db:
                self.db.execute("INSERT OR IGNORE INTO origin VALUES(1,?,?)", (target, secrets.token_hex(16)))
                check(self.db.execute("SELECT target FROM origin").fetchone() == (target,))
        except (ValueError, sqlite3.Error):
            self.close()
            raise

    def close(self):
        self.db.close()

    def accept(self, rid, plan, route, *, chat):
        validate_binding(rid, plan, route)
        token = secrets.token_hex(16)
        engine = f"chatcmpl-is-{token}" if chat else f"cmpl-is-{token}-0"
        with self.db:
            self.db.execute("INSERT INTO attempts VALUES(?,?,?,?)", (engine, rid, plan, route))
            self._append(engine, "accepted")
        return engine

    def _append(self, engine, event):
        at = self.clock_ms()
        check(number(at) and at > 0)
        self.db.execute("INSERT INTO lifecycle(engine,event,time_ms,boot) VALUES(?,?,?,?)",
                        (engine, event, at, self.boot))

    def record(self, engine, event):
        check(event in FRONT | SCHEDULER and event != "accepted")
        with self.db:
            self._append(engine, event)
