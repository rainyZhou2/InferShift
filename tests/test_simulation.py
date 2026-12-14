import unittest

from tools.validate_simulation import summarize


class Accuracy(unittest.TestCase):
    def setUp(self):
        digest = "sha256:" + "a" * 64
        keys = dict(TraceHash=digest, Calibration=digest, Policy=digest,
                    Scenario=dict(RequestID="run", Snapshot=digest, Failure="power-b", Class="chat",
                                  Seconds=60, RPS=60, FailureSec=10, DownSec=30, DeadlineMS=9000,
                                  Retries=1, Seed=42, Trace=[]))
        metrics = dict(TTFT99=300, TPOT99=0, PrefillTokens=1600, PeakKV=1024, Delivered=2,
                       Good=1, Interrupted=0, Rejected=0, Cancelled=0, Timeout=0, Logical=2)
        self.run_data = dict(keys, Predicted=dict(metrics, TTFT99=280, Good=2), Cold=metrics)
        self.measured = dict(keys, incident="test", split="holdout", Metrics=metrics)

    def test_bias_and_missing_quantile(self):
        result = summarize([(self.run_data, self.measured)])
        stats = result["summary"]["Predicted"]
        self.assertEqual(stats["TTFT99"]["medianAbsolute"], 20)
        self.assertEqual(stats["TPOT99"]["samples"], 0)
        self.assertEqual(stats["Good"]["overestimated"], 1)
        self.assertIsNone(result["incidents"]["test"]["Cold"]["Rejected"]["relative"])

    def test_mismatch_and_duplicate(self):
        pair = (self.run_data, self.measured)
        with self.assertRaises(ValueError):
            summarize([pair, pair])
        self.measured["TraceHash"] = "other"
        with self.assertRaises(ValueError):
            summarize([pair])
