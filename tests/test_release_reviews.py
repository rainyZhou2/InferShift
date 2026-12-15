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
