import copy
import hashlib
import json
from pathlib import Path
import tempfile
import unittest

from workers.evidence import encode

POINT = dict(At=120, Last=125, Stable=True, Count=2, Eligible=2, Measured=1, MissingLatency=1,
             SingleToken=0, Good=1, GPUs=1, Util=31, KV=43, RPS=42, TTFT=300, TPOT=15, Active=7)
HISTORY = dict(Cluster="east", Pool="blue", From=60, To=180, StepSec=60,
               Count=2, Eligible=2, Measured=1, MissingLatency=1, Good=1, SingleToken=0, Series=[POINT])
ACTIVITY = dict(Trace="1"*32, Span="2"*32, RequestID="private-request", Actor="private-actor", Role="sre",
                Method="POST", Path="/v1/private-path", At=100, DurationMS=19, Status=202)
KEY = b"q"*32
CONFIG = dict(tenant="east", scope="ai", targets={
    "clickhouse": dict(endpoint="https://db.invalid", table="metrics.infershift"),
    "s3": dict(endpoint="https://s3.invalid", bucket="archive", region="us-east-1"),
    "kafka": dict(endpoint="https://queue.invalid", topic="site-audit")})


class Exports(unittest.TestCase):
    def setUp(self):
        import workers.export as m
        self.m = m
        d = tempfile.TemporaryDirectory()
        self.addCleanup(d.cleanup)
        self.root = Path(d.name)
        self.state = self.root / "state"
        self.queue = m.Queue(self.state, CONFIG, KEY)
        self.addCleanup(self.queue.db.close)

    def history(self, value=HISTORY):
        return self.m.history(CONFIG, KEY, "east", value)

    def activity(self, value=ACTIVITY):
        return self.m.activity(CONFIG, KEY, value)

    def test_redacted_audit_and_versioned_bucket_updates_remain_distinct(self):
        pending = self.activity(dict(ACTIVITY, Status=0))
        done = self.activity()
        self.assertNotIn("private", str(done))
        self.assertNotIn(ACTIVITY["Trace"], str(done))
        self.assertEqual(done["event_id"], pending["event_id"])
        self.assertGreater(done["version"], pending["version"])
        sample, = self.history()
        updated, = self.history(dict(HISTORY, Series=[dict(POINT, Last=130, RPS=50)]))
        self.assertEqual(sample["event_id"], updated["event_id"])
        self.assertEqual((sample["version"], updated["version"]), (125, 130))
        self.assertEqual(json.loads(updated["payload"])["RPS"], 50)
        self.queue.stage([pending, done, sample, updated])
        self.assertNotIn("private", str(self.queue.db.execute("SELECT payload FROM spool").fetchall()))

    def test_unknown_fields_malformed_coverage_and_cross_tenant_rejected(self):
        for value in (dict(ACTIVITY, Prompt="x"), dict(ACTIVITY, Status=True), dict(ACTIVITY, Method="GET")):
            with self.assertRaises(ValueError):
                self.activity(value)
        for value in (dict(HISTORY, Cluster="other"), dict(HISTORY, Good=2), dict(HISTORY, Series=[POINT, POINT]),
                      dict(HISTORY, Series=[dict(POINT, Util=101)]), dict(HISTORY, Series=[dict(POINT, Last=180)])):
            with self.assertRaises(ValueError):
                self.history(value)
        with self.assertRaises(ValueError):
            self.queue.stage([dict(self.activity(), tenant="elsewhere")])
        with self.assertRaises(ValueError):
            self.m.Queue(self.state, dict(CONFIG, scope="other"), KEY)

    def test_content_addressed_archive_matches_recovery_format_and_scope(self):
        value = dict(Key="activity/east/ai/0000000000000001-" + ACTIVITY["Span"], Trace=ACTIVITY)
        data = encode(value) + b"\n"
        file = self.root / ("east.ai." + hashlib.sha256(data).hexdigest() + ".jsonl")
        file.write_bytes(data)
        self.assertEqual(self.m.archive(CONFIG, KEY, file), [self.activity()])
        file.write_bytes(data + b" ")
        with self.assertRaises(ValueError):
            self.m.archive(CONFIG, KEY, file)
        for row in (dict(value, Key=value["Key"].replace("east", "west")),
                    dict(value, Trace=dict(ACTIVITY, Status=0))):
            raw = encode(row) + b"\n"
            path = self.root / ("east.ai." + hashlib.sha256(raw).hexdigest() + ".jsonl")
            path.write_bytes(raw)
            with self.assertRaises(ValueError):
                self.m.archive(CONFIG, KEY, path)

    def test_replayed_or_reordered_pages_create_no_duplicate_task(self):
        items = [self.activity(), *self.history()]
        self.queue.stage(items)
        self.queue.stage(items[::-1])
        self.assertEqual(self.queue.status()["counts"], {"pending": 3})
        with self.assertRaises(ValueError):
            self.queue.stage([self.activity(dict(ACTIVITY, Status=409))])
        def partial(target, rows, revision):
            if target == "kafka":
                raise OSError("unconfirmed")
            return dict(receipt="ok")
        self.queue.flush(partial, 100)
        with self.m.Queue(self.state, CONFIG, KEY) as restored:
            restored.stage(items)
            self.assertEqual(restored.status()["counts"], {"sent": 2, "pending": 1})
            sent = []
            restored.flush(lambda target, *a:sent.append(target), 200)
            self.assertEqual(sent, ["kafka"])
            restored.compact()
            restored.stage(items)
            self.assertEqual(restored.status()["counts"], {"sent": 3})

    def test_bounded_queue_and_endpoint_change_preserve_data(self):
        self.queue.capacity = 2
        with self.assertRaises(BufferError):
            self.queue.stage(self.history())
        self.queue.capacity = 3
        self.queue.stage(self.history())
        bad = copy.deepcopy(CONFIG)
        bad["targets"]["s3"]["bucket"] = "other"
        with self.assertRaises(ValueError):
            self.m.Queue(self.state, bad, KEY)
        self.assertEqual(self.queue.status()["counts"], {"pending": 3})

    def test_target_validation_disallows_sql_and_path_injection(self):
        for kind, key, bad in (("s3", "bucket", "../a"), ("kafka", "topic", "a?q=1"),
                             ("clickhouse", "table", "events;SELECT 1"), ("s3", "endpoint", "http://local"),
                             ("kafka", "endpoint", "https://user@host")):
            config = copy.deepcopy(CONFIG)
            config["targets"][kind][key] = bad
            with self.subTest(kind=kind), self.assertRaises(ValueError):
                self.m.validate(config)

    def test_native_kafka_requires_unambiguous_broker_addresses_and_mtls(self):
        kafka = dict(topic="events", brokers=["127.0.0.1:9093", "broker.local:9093"])
        config = dict(CONFIG, targets={"kafka": kafka})
        self.m.validate(config)
        for patch in (dict(endpoint="https://extra"), dict(brokers=[]), dict(brokers=["user@host:443"]),
                      dict(brokers=["host"]), dict(brokers=["host:0"]), dict(brokers=["h:1,h:2"]),
                      dict(brokers=["h:1", "h:1"]), dict(brokers=["host:66666"]), dict(topic="/etc")):
            with self.subTest(patch=patch), self.assertRaises(ValueError):
                self.m.validate(dict(config, targets={"kafka": dict(kafka, **patch)}))
        with self.m.Queue(self.root / "broker.db", config, KEY) as q:
            q.stage(self.history())
            q.flush(self.m.Publisher(config, self.root), 1)
            self.assertEqual(q.status()["counts"], {"pending": 1})

    def test_backpressure_allows_previously_queued_delivery_and_returns_unknown(self):
        import contextlib
        import io
        from types import SimpleNamespace
        row = dict(Key="activity/east/ai/0000000000000001-" + ACTIVITY["Span"], Trace=ACTIVITY)
        data = encode(row) + b"\n"
        (self.root / ("east.ai." + hashlib.sha256(data).hexdigest() + ".jsonl")).write_bytes(data)
        self.queue.capacity = 3
        self.queue.stage(self.history())
        args = SimpleNamespace(flush=False, archives=self.root, send=False)
        out = io.StringIO()
        with contextlib.redirect_stdout(out):
            code = self.m.cycle(args, self.queue, CONFIG, KEY)
        self.assertEqual(code, 2)
        self.assertEqual(json.loads(out.getvalue())["rejected"], 1)
        self.assertEqual(self.queue.status()["counts"], {"pending": 3})

    def test_activity_pagination_resumes_after_restart_and_revisits_status_zero(self):
        config = dict(CONFIG, control=dict(endpoint="https://control.invalid", clusters=[], activity=True, hours=1))
        def get(path):
            if path == "/v1/activity":
                return dict(Next="0000000000000001-" + "2"*32, Rows=[dict(ACTIVITY, Status=0)])
            return dict(Next="", Rows=[dict(ACTIVITY, Span="3"*32)])
        self.m.scan_activity(self.queue, config, KEY, get, limit=1)
        self.assertEqual(self.queue.status()["counts"], {"pending": 3})
        with self.m.Queue(self.state, CONFIG, KEY) as q:
            self.m.scan_activity(q, config, KEY, get, limit=1)
            self.assertEqual(q.status()["counts"], {"pending": 6})
            self.m.scan_activity(q, config, KEY, lambda path:dict(Next="", Rows=[ACTIVITY]))
            self.assertEqual(q.status()["counts"], {"pending": 9})
