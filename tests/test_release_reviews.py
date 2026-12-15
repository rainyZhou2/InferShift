from pathlib import Path
import tempfile
import unittest
from workers.bridge import Outbox, cycle
from workers.evidence import encode


class Operator:
    gateway = False
    resolutions = True
    plan = "sha256:"+"a"*64

    def __init__(self):
        self.reviews = []
        self.row = dict(Plan=self.plan, Class="chat", Pool="pool", At=9, State="HOLD", RequestID="r1")

    def __call__(self, path, body=None, revision=None):
        if body is not None:
            self.reviews.append((path, body))
            return {}
        if path.endswith("?after=previous"):
            return dict(Rows=[self.row], After="")
        if path == "/v1/routing/resolutions":
            return dict(Rows=[], After="previous")
        raise ValueError("unknown")


def release():
    value = dict(kind="release.v1", route="gw/pool/chat", grant="stop", plan=Operator.plan,
                 watermark=21, queued=0, retrying=0, inFlight=0, kv=0)
    value["records"] = [dict(id="r1", event=e, timeMs=20000, grant="stop")
                        for e in ("gateway.terminal", "engine.kv_released")]
    return value


class Reviews(unittest.TestCase):
    def setUp(self):
        temp = tempfile.TemporaryDirectory()
        self.addCleanup(temp.cleanup)
        self.inbox = Path(temp.name)
        self.client = Operator()
        self.out = Outbox(":memory:")
        self.addCleanup(self.out.db.close)

    def flush(self, value):
        (self.inbox/"batch.json").write_bytes(encode(value))
        return cycle(self.inbox, self.out, bytes(32), self.client)

    def test_paired_release_reviews_matching_holds_once(self):
        self.assertEqual(self.flush(release()), 0)
        self.assertEqual(self.flush(release()), 0)
        (path, row), = self.client.reviews
        self.assertEqual(path, "/v1/routing/resolutions")
        self.assertEqual(row["RequestID"], "r1")
        self.assertEqual(row["Outcome"], "TERMINATED")
        self.assertNotEqual(row["Engine"], row["KV"])
        for k in ("TraceDigest", "Engine", "KV", "ReleaseDigest"):
            self.assertRegex(row[k], "^sha256:[a-f0-9]{64}$")

    def test_no_automatic_closure_for_partial_or_inconsistent_evidence(self):
        value = release()
        for bad in [dict(value, records=value["records"][:1]), dict(value, kv=1),
                    dict(value, plan="sha256:"+"b"*64), dict(value, watermark=8),
                    dict(value, route="gw/other/chat"), dict(value, kind="drain",
                    executions=[dict(id="r1", terminal=True, released=True)])]:
            self.assertEqual(self.flush(bad), 1)
        self.client.row["State"] = "STARTING"
        self.assertEqual(self.flush(value), 1)
        self.assertFalse(self.client.reviews)

    def test_receipts_cannot_predate_execution(self):
        value = release()
        value["records"][0]["timeMs"] = 1000
        self.assertEqual(self.flush(value), 1)
        self.assertFalse(self.client.reviews)

    def test_terminal_receipt_must_match_observed_gateway_close(self):
        self.client.row["TerminalMS"] = 19999
        self.assertEqual(self.flush(release()), 1)
        self.assertFalse(self.client.reviews)

    def test_targeted_readback_does_not_scan_completed_history(self):
        from workers.reviews import attempts
        called = []
        def fetch(path):
            called.append(path)
            return self.client.row
        rows = attempts(["r1"], fetch)
        self.assertEqual(rows, [self.client.row])
        self.assertEqual(called, ["/v1/routing/resolutions?attempt=r1"])
        for ids in (["../bad"], ["r1", "r1"], ["other"], []):
            with self.assertRaises(ValueError):
                attempts(ids, fetch)

    def test_readback_scopes_pending_tickets_without_resolving_unknowns(self):
        from workers.recovery_readback import read_holds, read_pending
        pending = dict(Route="gw/pool/chat", Plan=Operator.plan, GrantID="stop", Since=10,
                       Tickets=["r1"], Active=1)
        def gw(path, body):
            self.assertEqual((path, body), ("/internal/pending", {"Route": pending["Route"]}))
            return pending
        self.assertEqual(read_pending(pending["Route"], gw), pending)
        def operator(path):
            self.assertEqual(path, "/v1/routing/resolutions?attempt=r1")
            return self.client.row
        self.assertEqual(read_holds(pending, operator), [self.client.row])
        for change in (dict(State="STARTING"), dict(Pool="other"),dict(Plan="sha256:"+"b"*64)):
            with self.assertRaises(ValueError):
                read_holds(pending, lambda path: dict(self.client.row, **change))
        with self.assertRaises(ValueError):
            read_holds(dict(pending, Active=2), operator)
