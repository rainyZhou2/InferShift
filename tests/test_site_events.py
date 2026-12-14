import copy
import json
import tempfile
import unittest
from pathlib import Path

from workers.evidence import compile_batch

BINDING = dict(cluster="east", pool="p", generation=1, model="chat", group="live",
               route="gw/p/chat", target="blue", revision=2)
KEYS = {role: bytes([i]) * 32 for i, role in enumerate(("client", "gateway", "engine"), 1)}
OPTIONS = dict(outputs=["usage", "deployment"], limits=dict(TTFTms=150, TPOTms=45))


class SiteEvents(unittest.TestCase):
    def setUp(self):
        from sdk.infershift_client import Recorder
        d = tempfile.TemporaryDirectory()
        self.addCleanup(d.cleanup)
        self.root = Path(d.name)
        self.open = lambda role: Recorder(self.root / role, role, role + "1", "boot", BINDING, KEYS[role], bytes(32))
        self.roles = {role: self.open(role) for role in KEYS}
        for recorder in self.roles.values():
            self.addCleanup(recorder.close)
        self.client, self.gateway, self.engine = self.roles.values()

    def collect(self, rows):
        from workers.site_events import assemble
        sources = {r + "1": (r, k) for r, k in KEYS.items()}
        return assemble([dict(binding=BINDING, sources=sources, envelopes=rows)], OPTIONS, 133)

    def record(self, end=True, worked=True):
        clock = iter([100000, 100030, 100100, 100140, 100180, 100185])
        trace = self.client.request(100, "private-id", 1500, clock_ms=lambda: next(clock))
        self.gateway.start(100, "private-id", 1, 100005)
        self.engine.work(100, "private-id", 1, 100010, "private-job", 13, 0, 1)
        trace.closed(1, "timeout")
        self.gateway.start(100, "private-id", 2, 100040)
        if worked:
            self.engine.work(100, "private-id", 2, 100060, "other", 13, 10, 3)
        trace.visible(2)
        trace.visible(2)
        trace.visible(2)
        if end:
            trace.last_frame(2)
        return [s.seal(100, 130, 132) for s in self.roles.values()]

    def test_real_bridge_counts_retries_once_for_delivery_twice_for_work(self):
        rows = self.record()
        self.assertNotIn("private", json.dumps(rows))
        batch, result = self.collect(rows)
        self.assertEqual([result[k] for k in ("attempts", "samples", "executions", "prefillTokens",
                         "ttftP99ms", "tpotP99ms")], [2, 1, 2, 16, 100, 40])
        tasks = {path: body for path, body, _ in compile_batch(batch, bytes(32), None)}
        self.assertEqual(tasks["/v1/compute/windows"]["Window"]["Joint"], 1)
        self.assertEqual(tasks["/v1/insights/usage"]["Models"], [dict(Model="chat", Input=26, Output=4)])

    def test_unfinished_and_unmetered_cannot_produce_a_healthy_sample(self):
        _, result = self.collect(self.record(False, False))
        self.assertEqual((result["deliveryStatus"], result["workloadStatus"]), ("UNKNOWN", "UNKNOWN"))

    def test_wrong_role_missing_source_modified_and_rebound_rows_fail_closed(self):
        original = self.record()
        for change in ("role", "missing", "repeated", "modified", "binding"):
            rows = copy.deepcopy(original)
            if change == "role":
                rows[0]["role"] = "engine"
            elif change == "missing":
                rows.pop()
            elif change == "repeated":
                rows.append(rows[0])
            elif change == "modified":
                rows[0]["records"][0]["seq"] += 1
            else:
                rows[1]["binding"]["revision"] += 1
            with self.assertRaises(ValueError, msg=change):
                self.collect(rows)

    def test_restart_replays_same_seal_and_continues_sequence(self):
        previous = self.record()[1]
        with self.open("gateway") as restarted:
            self.assertEqual(previous, restarted.seal(100, 130, 132))
            with self.assertRaises(ValueError):
                restarted.start(100, "new", 3, 100012)
            restarted.start(130, "new", 1, 130012)
            restarted.start(130, "new", 1, 130012)
            with self.assertRaises(ValueError):
                restarted.start(130, "new", 1, 130013)
            rows = restarted.seal(130, 160, 162)["records"]
            self.assertEqual([r["seq"] for r in rows], [3])

    def test_client_may_not_attest_work_or_report_empty_delivery(self):
        with self.assertRaises(ValueError):
            self.client.skipped(100, "id", 1, 100030)
        t = self.client.request(100, "id", 1000, clock_ms=lambda:100000)
        with self.assertRaises(ValueError):
            t.last_frame(1)
        t.visible(1)
        t.closed(1, "interrupted")
        with self.assertRaises(ValueError):
            t.last_frame(1)

    def test_join_small_intervals_preserves_sequence_and_requires_every_partition(self):
        from workers import site_events
        windows = []
        for start in (100, 105, 110, 115, 120, 125):
            base = start*1000
            key = str(start)
            times = iter([base, base + 100, base + 130, base + 150])
            client = self.client.request(start, key, 500, clock_ms=lambda:next(times))
            client.visible(1)
            client.visible(1)
            client.last_frame(1)
            self.gateway.start(start, key, 1, base + 10)
            self.engine.work(start, key, 1, base + 30, "job" + key, 13, 8, 2)
            rows = [v.seal(start, start + 5, start + 6) for v in self.roles.values()]
            batch, _ = self.collect(rows)
            windows.append(batch)
        joined, summary = site_events.join(windows)
        self.assertEqual(summary["samples"], 6)
        tasks = {path: body for path, body, _ in compile_batch(joined, bytes(32), None)}
        self.assertEqual(tasks["/v1/compute/windows"]["Window"]["Joint"], 6)
        self.assertEqual(tasks["/v1/insights/usage"]["Models"][0]["Output"], 12)
        with self.assertRaises(ValueError):
            site_events.join(windows[:3] + windows[4:])
        broken = copy.deepcopy(windows)
        broken[1]["streams"][0]["sources"][1][2] += 1
        with self.assertRaises(ValueError):
            site_events.join(broken)

    def test_backpressure_archive_and_recovery_preserve_closed_window_fence(self):
        self.record()
        self.gateway.capacity = 2
        with self.assertRaises(BufferError):
            self.gateway.start(130, "b", 1, 130002)
        self.assertEqual(self.gateway.archive_through(130), 2)
        self.gateway.start(130, "b", 1, 130002)
        self.assertEqual(self.gateway.seal(130, 160, 161)["records"][0]["seq"], 3)
        with self.assertRaises(ValueError):
            self.gateway.start(100, "a", 1, 100009)

    def test_idle_intervals_require_signed_zero_declarations_from_every_role(self):
        from workers.site_events import join
        with self.assertRaises(ValueError):
            self.client.seal(90, 100, 101)
        rows = [s.seal(90, 100, 101, empty=True) for s in self.roles.values()]
        idle, summary = self.collect(rows)
        self.assertEqual(summary["samples"], 0)
        self.assertIsNone(summary["ttftP99ms"])
        active, _ = self.collect(self.record())
        merged, summary = join([idle, active])
        self.assertEqual((merged["start"], merged["end"], summary["samples"]), (90, 130, 1))

    def test_sealed_sdk_output_validates_against_envelope_schema(self):
        import jsonschema
        schema = json.loads(Path("contracts/site-envelope.schema.json").read_bytes())
        for row in self.record():
            jsonschema.validate(row, schema)
            with self.assertRaises(jsonschema.ValidationError):
                jsonschema.validate(dict(row, prompt="forbidden"), schema)

    def test_authenticated_but_unexpected_fields_and_nonpositive_empty_intervals_are_rejected(self):
        import hmac
        from workers.evidence import encode
        original = [s.seal(100, 110, 112, empty=True) for s in self.roles.values()]
        for patch in (dict(start=110), dict(boot="invalid!"), dict(prompt="forbidden")):
            rows = copy.deepcopy(original)
            for row in rows:
                row.pop("signature")
                row.update(patch)
                row["signature"] = hmac.digest(KEYS[row["role"]], encode(row), "sha256").hex()
            with self.subTest(patch=patch), self.assertRaises(ValueError):
                self.collect(rows)

    def test_recording_mutated_binding_cannot_rebind_an_existing_journal(self):
        self.gateway.identity["binding"]["generation"] += 1
        self.gateway.start(100, "a", 1, 100000)
        with self.assertRaises(ValueError):
            self.gateway.seal(100, 130, 132)

    def test_seal_watermark_survives_restart_compaction_and_empty_windows(self):
        self.client.seal(100, 105, 125, empty=True)
        self.client.archive_through(105)
        with self.open("client") as source:
            with self.assertRaises(ValueError):
                source.seal(105, 110, 111, empty=True)
            self.assertEqual(source.seal(105, 110, 126, empty=True)["watermark"], 126)


class EdgeIdentity(unittest.TestCase):
    def test_edge_logical_id_matches_regional_idempotency_key(self):
        import sdk.infershift_client as sdk
        parts = ["team", "chat", "pkg-a", "r-1"]
        self.assertEqual(sdk.regional_request_id(*parts), "d66a742c37a7009d4c6cca81de25646352860771e0480442")
        for i in range(4):
            for bad in ("name/extra", "UPPER", "", None, "x"*64):
                with self.subTest(key=i, value=bad), self.assertRaises(ValueError):
                    sdk.regional_request_id(*parts[:i], bad, *parts[i + 1:])
