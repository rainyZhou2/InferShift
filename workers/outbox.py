import hashlib
import sqlite3
import time
from workers import watermarks
from workers.drain import reconcile
from workers.evidence import encode
from workers.sources import MAX_STREAMS
from workers.telemetry import check, load


class Outbox:
    def __init__(self, path):
        self.db = sqlite3.connect(path, timeout=10)
        try:
            self._initialize()
        except (sqlite3.Error, ValueError):
            self.db.close()
            raise

    def _initialize(self):
        self.db.execute("PRAGMA journal_mode=WAL")
        self.db.execute("PRAGMA synchronous=FULL")
        self.db.executescript("""
            CREATE TABLE IF NOT EXISTS batches(name TEXT PRIMARY KEY, digest TEXT NOT NULL);
            CREATE TABLE IF NOT EXISTS spool(
                key TEXT PRIMARY KEY, payload BLOB NOT NULL, attempts INTEGER NOT NULL DEFAULT 0,
                due INTEGER NOT NULL DEFAULT 0, state TEXT NOT NULL DEFAULT 'pending', receipt TEXT);
            CREATE INDEX IF NOT EXISTS due ON spool(state,due);
            CREATE TABLE IF NOT EXISTS rejected(
                file TEXT,digest TEXT,reason TEXT,at INTEGER,PRIMARY KEY(file,digest));
            CREATE TABLE IF NOT EXISTS health(role TEXT PRIMARY KEY, at INTEGER, ready INTEGER);
            CREATE TABLE IF NOT EXISTS legacy(name TEXT PRIMARY KEY);
            CREATE TABLE IF NOT EXISTS retry_log(key TEXT, at INTEGER, attempts INTEGER, reason TEXT);
        """)

        watermarks.initialize(self.db)
        with self.db:
            self.db.execute("BEGIN IMMEDIATE")
            version = self.db.execute("PRAGMA user_version").fetchone()[0]
            check(version in (0, 1))
            if version == 0:
                self.db.execute("INSERT OR IGNORE INTO legacy SELECT name FROM batches WHERE name!='@destination'")
                self.db.execute("PRAGMA user_version=1")

    def pending_upgrade(self):
        return self.db.execute("SELECT count(*) FROM legacy").fetchone()[0]

    def backfill(self, name, value, key):
        evidence = watermarks.historical(value, key)
        with self.db:
            if evidence:
                watermarks.advance(self.db, evidence)
            self.db.execute("DELETE FROM legacy WHERE name=?", (name,))

    def mark(self, role, ready=True):
        with self.db:
            self.db.execute("INSERT OR REPLACE INTO health VALUES (?,?,?)", (role, int(time.time()), int(ready)))

    def healthy(self, ready=False):
        rows = self.db.execute("SELECT role,at,ready FROM health").fetchall()
        if {r[0] for r in rows} != {"scan", "send"}:
            return False
        return all(0 <= int(time.time())-at < (90 if ready else 300) and (ok or not ready) for _, at, ok in rows)

    def reject(self, file, digest, reason):
        with self.db:
            self.db.execute("INSERT OR REPLACE INTO rejected VALUES(?,?,?,?)", (file, digest, reason, int(time.time())))

    def status(self):
        self.db.row_factory = sqlite3.Row
        try:
            def rows(sql):
                return [dict(x) for x in self.db.execute(sql)]
            return dict(migrationPending=self.pending_upgrade(),
                        missing=rows("SELECT digest FROM batches JOIN legacy USING(name) LIMIT 100"),
                        retries=rows("SELECT * FROM retry_log ORDER BY rowid DESC LIMIT 100"),
                        counts=dict(self.db.execute("SELECT state,count(*) FROM spool GROUP BY state")),
                        jobs=rows("SELECT key,state,attempts,due,receipt FROM spool WHERE state!='sent' ORDER BY due LIMIT 100"),
                        rejected=rows("SELECT * FROM rejected ORDER BY at DESC LIMIT 100"),
                        streams=rows(f"SELECT * FROM cursors ORDER BY source,boot LIMIT {MAX_STREAMS}"),
                        streamCount=self.db.execute("SELECT count(*) FROM cursors").fetchone()[0],
                        health=rows("SELECT * FROM health"))
        finally:
            self.db.row_factory = None

    def archive(self):
        with self.db:
            return self.db.execute("UPDATE spool SET payload=x'' WHERE key IN (SELECT key FROM spool "
                                   "WHERE state='sent' AND length(receipt)=64 AND length(payload)>0 LIMIT 1000)").rowcount

    def known(self, name, digest):
        row = self.db.execute("SELECT digest FROM batches WHERE name=?", (name,)).fetchone()
        check(row is None or row[0] == digest)
        return row is not None

    def enqueue(self, name, digest, tasks, evidence=None):
        with self.db:
            self.db.execute("INSERT OR IGNORE INTO batches VALUES (?,?)", (name, digest))
            self.known(name, digest)
            if evidence:
                watermarks.advance(self.db, evidence)
            for item in tasks:
                body = encode(item)
                uid = hashlib.sha256(body).hexdigest()
                self.db.execute("INSERT OR IGNORE INTO spool(key,payload) VALUES (?,?)", (uid, body))

    def flush(self, send, now):
        work = self.db.execute("SELECT key,payload,attempts FROM spool WHERE state='pending' AND due<=? "
                               "ORDER BY due,rowid LIMIT 64", (now,)).fetchall()
        for uid, payload, attempts in work:
            try:
                path, body, revision = load(payload)
                if path == "@drain":
                    result = reconcile(body, revision, send)
                else:
                    result = send(path, body, revision)
                receipt = hashlib.sha256(encode(result)).hexdigest()
                state = "sent"
            except (OSError, ValueError, TypeError, KeyError, IndexError, OverflowError, RecursionError) as exc:
                state = "dead" if attempts >= 11 else "pending"
                receipt = type(exc).__name__
            with self.db:
                self.db.execute("UPDATE spool SET state=?,attempts=attempts+1,due=?,receipt=? "
                                "WHERE key=? AND state='pending' AND attempts=?",
                                (state, now + min(60, 2 ** attempts), receipt, uid, attempts))

            self.mark("send", state == "sent")
        stalled = self.db.execute("SELECT 1 FROM spool WHERE state='dead' OR (state='pending' AND attempts>1) LIMIT 1").fetchone()
        self.mark("send", not stalled)

    def retry(self, uid):
        with self.db:
            self.db.execute("INSERT INTO retry_log SELECT key,?,attempts,receipt FROM spool "
                            "WHERE key=? AND state='dead'", (int(time.time()), uid))
            cursor = self.db.execute("UPDATE spool SET state='pending',due=0,attempts=0 "
                                     "WHERE key=? AND state='dead'", (uid,))
            check(cursor.rowcount == 1)
