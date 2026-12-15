from contextlib import closing
import copy
import hmac
import json
from pathlib import Path
import sqlite3
import subprocess
import sys
import time
import tempfile
import unittest

from workers.evidence import encode
from workers.sources import normalize

PLAN = "sha256:" + "4" * 64
ROUTE = "gateway/pool/chat"
KEY = b"s" * 32
PENDING = dict(Route=ROUTE, Plan=PLAN, GrantID="stop", Since=12, Active=1, Tickets=["r1"])
TRACE = dict(RequestID="r1", Pool="pool", Class="chat", Target="a", State="HOLD",
             Reason="engine-unconfirmed", Plan=PLAN, At=10, ElapsedMS=200, TerminalMS=10200, Decode="")


class Lifecycle(unittest.TestCase):
    def setUp(self):
        from workers.lifecycle_journal import Journal
        temp = tempfile.TemporaryDirectory()
        self.addCleanup(temp.cleanup)
        base = Path(temp.name)
        self.source = base / "engine.db"
        self.archive = base / "archive.db"
        clock = iter(range(10100, 11000, 20))
        self.open = lambda: Journal(self.source, "a", clock_ms=lambda: next(clock))
        self.front = self.open()
        self.engine = self.open()
        self.addCleanup(self.front.close)
        self.addCleanup(self.engine.close)

    def record(self, name="r1", events=("queued", "running", "finished", "kv_released"), end="returned"):
        engine = self.front.accept(name, PLAN, ROUTE, chat=False)
        for event in events:
            self.engine.record(engine, event)
        if end:
            self.front.record(engine, end)
        return engine

    def page(self, after=0, limit=100):
        from workers.lifecycle import export
        return export(self.source, "a", KEY, after, limit)

    def ingest(self, page):
        from workers.lifecycle import ingest
        return ingest(self.archive, "a", KEY, page)

    def release(self, pending=PENDING, traces=None, now=13):
        from workers.lifecycle import release
        return release(self.archive, pending, [TRACE] if traces is None else traces, now)

    def test_exact_kv_receipt_is_bound_to_request_route_target_and_zero_grant(self):
        engine = self.record()
        self.assertRegex(engine, r"^cmpl-is-[0-9a-f]{32}-0$")
        page = self.page()
        self.assertEqual(self.ingest(page), 6)
        self.assertEqual(self.ingest(page), 6)
        value = self.release()
        self.assertEqual(value["records"], [
            dict(id="r1", event="gateway.terminal", timeMs=10200, grant="stop"),
            dict(id="r1", event="engine.kv_released", timeMs=10180, grant="stop")])
        self.assertEqual(normalize(value)["executions"], [dict(id="r1", terminal=True, released=True)])
        for changes in (dict(Target="b"), dict(State="STARTING"), dict(Plan="sha256:" + "f"*64),
                        dict(At=11), dict(Decode="d"), dict(Reason="admission-unconfirmed")):
            with self.assertRaises(ValueError):
                self.release(traces=[dict(TRACE, **changes)])
        for changes in (dict(Route="other/pool/chat"), dict(Since=13), dict(Tickets=["another"]),
                        dict(Active=2), dict(GrantID="")):
            with self.assertRaises(ValueError):
                self.release(pending=dict(PENDING, **changes))

    def test_durable_out_of_order_pages_resume_from_contiguous_ack(self):
        self.record()
        self.assertEqual(self.ingest(self.page(3)), 0)
        with self.assertRaises(ValueError):
            self.release()
        self.assertEqual(self.ingest(self.page(0, 2)), 2)
        self.assertEqual(self.ingest(self.page(2, 2)), 6)
        self.assertEqual(self.release()["records"][1]["timeMs"], 10180)
        with closing(self.open()) as resumed:
            with self.assertRaises(sqlite3.IntegrityError):
                resumed.accept("r1", PLAN, ROUTE, chat=False)
            second = resumed.accept("r2", PLAN, ROUTE, chat=True)
            self.assertRegex(second, r"^chatcmpl-is-[0-9a-f]{32}$")
        self.assertEqual(self.ingest(self.page(6)), 7)
        with self.assertRaises(ValueError):
            self.release()

    def test_process_restart_is_not_a_release_even_at_later_watermark(self):
        engine = self.record(events=("queued", "running", "finished"))
        self.ingest(self.page())
        with self.assertRaises(ValueError):
            self.release(now=999999)
        with closing(self.open()) as restarted:
            restarted.record(engine, "kv_released")
        self.ingest(self.page(5))
        with self.assertRaises(ValueError):
            self.release(now=999999)

    def test_explicit_abort_before_running_still_requires_real_release(self):
        engine = self.record(events=("queued", "cancelled"), end="disconnected")
        self.ingest(self.page())
        with self.assertRaises(ValueError):
            self.release()
        self.engine.record(engine, "kv_released")
        self.ingest(self.page(4))
        self.assertEqual(self.release()["records"][1]["timeMs"], 10180)

    def test_unknown_termination_retains_manual_review(self):
        self.record(events=("queued", "running", "failed"), end="error")
        self.ingest(self.page())
        with self.assertRaises(ValueError):
            self.release()

    def test_mutation_wrong_target_and_authentic_conflict_fail_closed(self):
        from workers.lifecycle import ingest
        self.record()
        page = self.page()
        self.ingest(page)
        with self.assertRaises(ValueError):
            ingest(self.archive, "b", KEY, page)
        changed = copy.deepcopy(page)
        changed["events"][2]["timeMs"] += 1
        with self.assertRaises(ValueError):
            self.ingest(changed)
        changed.pop("signature")
        changed["signature"] = hmac.digest(KEY, encode(changed), "sha256").hex()
        with self.assertRaises(ValueError):
            self.ingest(changed)
        with self.assertRaises(ValueError):
            self.release()

    def test_status_survives_restart_and_lists_incomplete_requests(self):
        from workers.lifecycle import status
        self.record(events=("queued", "running"), end=None)
        self.assertEqual(self.ingest(self.page(1)), 0)
        self.assertEqual(status(self.archive, "a")["head"], 3)
        self.assertEqual(self.ingest(self.page()), 3)
        report = status(self.archive, "a")
        self.assertEqual((report["ack"], report["conflict"]), (3, False))
        self.assertEqual(report["unconfirmed"], [dict(route=ROUTE, plan=PLAN, id="r1")])
        with self.assertRaises(ValueError):
            status(self.archive, "other")

    def test_terminal_before_admission_cannot_close_a_different_attempt(self):
        self.record()
        self.ingest(self.page())
        with self.assertRaises(ValueError):
            self.release(traces=[dict(TRACE, TerminalMS=10001)])

    def test_missing_pages_from_the_same_source_cannot_be_ignored(self):
        self.record()
        self.record("r2")
        self.ingest(self.page(limit=6))
        with self.assertRaises(ValueError):
            self.release()
        self.assertEqual(self.ingest(self.page(6)), 12)
        self.assertEqual(len(self.release()["records"]), 2)

    def test_export_ingest_cli_to_immutable_bridge_input(self):
        self.record()
        base = self.archive.parent
        key, page = base / "secret", base / "page"
        key.write_bytes(KEY)
        (base / "holds").write_bytes(encode([TRACE]))
        (base / "pending").write_bytes(encode(PENDING))

        def run(*args):
            cmd = [sys.executable, "-B", "-m", "workers.lifecycle", *args]
            return json.loads(subprocess.check_output(cmd, timeout=5))

        auth = ["--key", key, "--target", "a"]
        self.assertEqual(run("export", "--db", self.source, *auth, "--out", page), dict(head=6, last=6))
        self.assertEqual(run("ingest", "--db", self.archive, *auth, "--input", page), dict(ack=6))
        self.assertEqual(run("status", "--db", self.archive, "--target", "a")["unconfirmed"], [])
        result = run("release", "--db", self.archive, "--out", base/"batch.json",
                     "--pending", base/"pending", "--holds", base/"holds")
        self.assertEqual(result["records"], 2)
        self.assertLessEqual(result["watermark"], int(time.time()))
        value = json.loads((base/"batch.json").read_bytes())
        self.assertEqual(normalize(value)["executions"], [dict(id="r1", terminal=True, released=True)])

    def test_conflict_freezes_source_without_partially_appending_other_events(self):
        from workers.lifecycle import status
        self.record()
        self.ingest(self.page(3))
        changed = self.page()
        changed["events"][3]["timeMs"] += 1
        del changed["signature"]
        changed["signature"] = hmac.digest(KEY, encode(changed), "sha256").hex()
        with self.assertRaises(ValueError):
            self.ingest(changed)
        self.assertTrue(status(self.archive, "a")["conflict"])
        with closing(sqlite3.connect(self.archive)) as db:
            self.assertEqual([r[0] for r in db.execute("SELECT seq FROM received ORDER BY seq")], [4, 5, 6])
