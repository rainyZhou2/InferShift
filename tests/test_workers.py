import unittest

from workers.calibrate import fit
from workers.telemetry import Journal, summarize


class Telemetry(unittest.TestCase):
    def setUp(self):
        self.log = Journal(":memory:", bytes(range(32)))
        self.addCleanup(self.log.db.close)
        base = dict(source="gw", boot="boot", logical="private-session")
        self.events = [
            dict(base, seq=1, timeMs=1000, kind="arrival", deadlineMs=5000),
            dict(base, seq=2, timeMs=1001, kind="attempt", attempt=1),
            dict(base, seq=3, timeMs=1010, kind="attempt", attempt=2),
            dict(base, seq=4, timeMs=1100, kind="execution", attempt=1, work="shared",
                 inputTokens=4000, hitTokens=800, generatedTokens=3),
            dict(base, seq=5, timeMs=1200, kind="terminal", attempt=1, firstMs=1100, lastMs=1190,
                 outputTokens=3, outcome="delivered")
        ]

    def test_reordered_dedup(self):
        self.log.append(reversed(self.events))
        self.log.append(self.events)
        self.log.append([dict(self.events[3], seq=6, attempt=2)])
        rows = list(self.log.read([["gw", "boot", 1, 6]]))
        self.assertNotIn("private-session", str(rows))
        report = summarize(rows, 1000, 31000, 35000, 1000, 50)
        self.assertEqual((report["samples"], report["attempts"], report["executions"]), (1, 2, 1))
        self.assertEqual(report["prefillTokens"], 3200)
        self.assertEqual(report["outcomes"], {"good": 1})
        self.assertEqual(report["tpotP99ms"], 45)

    def test_missing_and_conflict(self):
        self.log.append(self.events[:2])
        with self.assertRaises(ValueError):
            list(self.log.read([["gw", "boot", 1, 5]]))
        for event in [dict(self.events[0], deadlineMs=5001), dict(self.events[0], prompt="x")]:
            with self.assertRaises(ValueError):
                self.log.append([event])
        report = summarize(self.events[:2], 1000, 31000, 35000, 1000, 50)
        self.assertEqual(report["status"], "UNKNOWN")

    def test_single_token_and_late_result(self):
        self.events[-1].update(outputTokens=1, timeMs=5100)
        report = summarize(self.events, 1000, 31000, 35000, 1000, 50)
        self.assertIsNone(report["tpotP99ms"])
        self.assertEqual(report["outcomes"], {"slow": 1})

    def test_calibration(self):
        rows = [dict(incident=i, predicted=42, measured=40, split="calibration") for i in range(19)]
        test = dict(incident=20, predicted=42, measured=40, split="holdout")
        self.assertEqual(fit(rows + [test])["ErrorRPS"], 2)
        self.assertEqual(fit(rows[:5] + [test])["status"], "UNKNOWN")
        with self.assertRaises(ValueError):
            fit(rows + [dict(test, incident=1)])

    def test_delivery_does_not_imply_complete_execution_evidence(self):
        rows = self.events[:2] + [dict(self.events[-1], seq=3, outputTokens=2, lastMs=1140)]
        self.log.append(rows)
        report = summarize(self.log.read([["gw", "boot", 1, 3]]), 1000, 31000, 35000, 1000, 50)
        self.assertEqual(report["status"], "UNKNOWN")
        self.assertEqual(report["deliveryStatus"], "OBSERVED")
        self.assertEqual(report["workloadStatus"], "UNKNOWN")
        self.assertEqual(report["delivered"], 1)
        self.assertEqual(report["outcomes"], {"good": 1})
        for key in ("executions", "inputTokens", "maxInput", "prefillTokens", "hitTokens", "generatedTokens"):
            self.assertIsNone(report[key])

    def test_missing_retry_workload_and_inconsistent_delivery_fail_closed(self):
        for rows in (self.events, self.events[:2] + [dict(self.events[3], generatedTokens=1), self.events[-1]]):
            self.assertEqual(summarize(rows, 1000, 31000, 35000, 1000, 50)["status"], "UNKNOWN")

    def test_attested_rejection_has_known_zero_work(self):
        rows = self.events[:2] + [
            dict(self.events[1], kind="no_execution", seq=3, timeMs=1020),
            dict(self.events[-1], seq=4, firstMs=0, lastMs=0, outputTokens=0, outcome="rejected"),
        ]
        self.log.append(rows)
        report = summarize(self.log.read([["gw", "boot", 1, 4]]), 1000, 31000, 35000, 1000, 50)
        self.assertEqual(report["status"], "OBSERVED")
        self.assertEqual(report["executions"], 0)
        self.assertEqual(report["generatedTokens"], 0)
        with self.assertRaises(ValueError):
            summarize(rows + [self.events[3]], 1000, 31000, 35000, 1000, 50)
        with self.assertRaises(ValueError):
            summarize(rows[:-1] + [self.events[-1]], 1000, 31000, 35000, 1000, 50)

    def test_single_token_delivery_and_work_are_separate(self):
        rows = self.events[:2] + [self.events[3], dict(self.events[-1], outputTokens=1, lastMs=1100)]
        report = summarize(rows, 1000, 31000, 35000, 1000, 50)
        self.assertEqual(report["status"], "OBSERVED")
        self.assertEqual((report["inputTokens"], report["maxInput"], report["generatedTokens"]), (4000, 4000, 3))
        self.assertIsNone(report["tpotP99ms"])
        self.assertEqual(report["watermarkMs"], 35000)
        self.assertEqual((report["delivered"], report["singleTokenDeliveries"]), (1, 1))
        rows[-1]["timeMs"] = 5001
        self.assertEqual(summarize(rows, 1000, 31000, 35000, 1000, 50)["delivered"], 0)

    def test_earlier_rejection_does_not_resolve_an_unreported_retry(self):
        rows = self.events[:4] + [
            dict(self.events[-1], outcome="rejected", outputTokens=0, firstMs=0, lastMs=0),
            dict(self.events[3], seq=6, attempt=2, work="retry"),
        ]
        report = summarize(rows, 1000, 31000, 35000, 1000, 50)
        self.assertEqual(report["deliveryStatus"], "UNKNOWN")
        self.assertEqual(report["workloadStatus"], "OBSERVED")
        self.assertEqual(report["executions"], 2)
        self.assertEqual(report["outcomes"], {"unknown": 1})

    def test_released_evidence_requires_both_receipts_and_source_times(self):
        from workers.sources import normalize
        report = dict(kind="release.v1",grant="stop",watermark=20,records=[
            dict(id="one",grant="stop",timeMs=15000,event="gateway.terminal"),
            dict(id="one",grant="stop",timeMs=17000,event="engine.kv_released"),
        ])
        complete = normalize(report)
        self.assertEqual(complete["executions"], [dict(id="one",terminal=True,released=True)])
        with self.assertRaises(ValueError):
            normalize(dict(report,records=report["records"][:1]))
        with self.assertRaises(ValueError):
            normalize(dict(report,watermark=16))
        with self.assertRaises(ValueError):
            normalize(dict(report,grant="other"))

    def test_dead_letters_and_archive_preserve_receipts(self):
        from workers.outbox import Outbox
        out = Outbox(":memory:")
        self.addCleanup(out.db.close)
        self.assertFalse(out.healthy())
        out.mark("scan")
        out.enqueue("one","digest",[("/v1/a",{},None)])
        def failed(*args):
            raise OSError()
        for i in range(12):
            out.flush(failed,i*100)
        self.assertTrue(out.healthy())
        self.assertFalse(out.healthy(ready=True))
        self.assertEqual(out.archive(),0)
        report = out.status()
        self.assertEqual(report["counts"],{"dead":1})
        out.retry(report["jobs"][0]["key"])
        delivered = []
        out.flush(lambda *args: delivered.append(args),1300)
        self.assertTrue(out.healthy(ready=True))
        self.assertEqual(out.archive(),1)
        out.enqueue("same","digest",[("/v1/a",{},None)])
        out.flush(lambda *args: delivered.append(args),1400)
        self.assertEqual(len(delivered),1)
        self.assertEqual(out.status()["counts"],{"sent":1})
