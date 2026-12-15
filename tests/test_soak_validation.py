import json
import tempfile
import unittest
from pathlib import Path

from tools.verify_soak import verify


class SoakEvidence(unittest.TestCase):
    def setUp(self):
        tmp = tempfile.TemporaryDirectory()
        self.addCleanup(tmp.cleanup)
        self.root = Path(tmp.name)
        self.status = dict(state="running", dayPassed=False, error=None, startedAt=1000,
                           updatedAt=1031, durationSec=86400, intervalSec=30, windows=2,
                           elapsedSec=31, wallSec=31, reports=200, lastHeartbeatAt=1030,
                           physicalGPUs=0, sites=100, maxVisibleMS=1200, visibleP99MS=1200,
                           maxWatchdogGapSec=1.1, maxHeartbeatGapSec=30, tokenBatches=2,
                           plannerChecks=1, partitionChecks=1, hotChecks=1, hotP95MS=300,
                           hotP99MS=300, hotMaxMS=300, probeEnabled=True, probeChecks=1,
                           probeCPUGenerations=3, probeManagedFixtureCompletions=2)
        self.rows = [dict(window=i+1, reports=(i+1)*100, elapsed=1+i*30, at=1000+i*30,
                          visibleMS=1200, hotChecks=1, probeChecks=1) for i in range(2)]

    def read(self, now=1035):
        (self.root / "status.json").write_text(json.dumps(self.status))
        (self.root / "result.log").write_text("".join(json.dumps(v)+"\n" for v in self.rows))
        return verify(self.root, now)

    def test_follow_coverage_is_independent_of_initial_delivery(self):
        self.read()
        with self.assertRaises(ValueError):
            verify(self.root, 1035, require_follow=True)
        self.status["probeFollowCompletions"] = 3
        for row in self.rows:
            row["followCompletions"] = 3
        self.assertEqual(self.read()["followCompletions"], 3)
        self.rows[0]["followCompletions"] = 0
        with self.assertRaises(ValueError):
            self.read()

    def test_sustained_growth_excludes_spikes_missing_and_incomplete_hours(self):
        from tools.verify_soak import resource_trends

        rows = []
        for i in range(360):
            sample = {"infershift_runtime_heap_bytes": (8 + 24*(i//120)) << 20,
                      "infershift_runtime_goroutines": 50 if i % 2 else 250}
            rows.append({"api": sample, "planner": dict(sample)})
        self.assertEqual(resource_trends(rows[:-1], 30)["state"], "insufficient")
        result = resource_trends(rows, 30)
        self.assertEqual(result["state"], "investigate")
        self.assertEqual(sorted(result["growth"]), ["api.heap_bytes", "planner.heap_bytes"])
        for row in rows[120:240]:
            row["api"] = None
            row["planner"]["infershift_runtime_heap_bytes"] = 8 << 20
        self.assertEqual(resource_trends(rows, 30)["state"], "incomplete")
        for row in rows:
            row["api"] = row["planner"]
        self.assertEqual(resource_trends(rows, 30)["state"], "stable")

    def test_renewal_profile_requires_exact_deadlines_and_readback(self):
        (self.root / "SHA256SUMS").write_text("digest  bin/compute.test\n")
        with self.assertRaises(ValueError):
            self.read()
        self.status.update(renewalEnabled=True, renewalChecks=1, renewalWorstNS=2300000000)
        self.rows[0].update(renewalNS=[])
        self.rows[1].update(renewalNS=[2200000000, 2300000000, 2010000000])
        self.assertEqual(self.read()["renewalChecks"], 1)
        for bad in ([], [1, 2], [1, 2, 3500000000], [-1, 1, 2300000000], [1, 1, 1]):
            with self.subTest(bad=bad), self.assertRaises(ValueError):
                self.rows[1].update(renewalNS=bad)
                self.read()
        self.rows[1].update(renewalNS=[])
        self.status.update(renewalChecks=0, renewalWorstNS=0)
        for i in (2, 3):
            self.rows.append(dict(self.rows[1], window=i+1, reports=(i+1)*100, elapsed=1+i*30, at=1000+i*30))
        self.status.update(updatedAt=1091, windows=4, elapsedSec=91, wallSec=91, reports=400,
                           lastHeartbeatAt=1090, tokenBatches=4)
        with self.assertRaisesRegex(ValueError, "renewal"):
            self.read(1092)

    def test_active_never_passes(self):
        self.assertEqual(self.read()["state"], "running")
        with self.assertRaises(ValueError):
            self.read(1200)
        self.status.update(state="passed", dayPassed=True)
        with self.assertRaises(ValueError):
            self.read()

    def test_blob_gc_requires_timed_readback_and_counter_continuity(self):
        self.status.update(blobGCEnabled=True, blobGCSweeps=2, blobGCRemoved=0, blobGCStaged=1,
                           blobGCChecks=0, lastBlobGCAt=1000)
        for row in self.rows:
            row.update(blobGCSweeps=2, blobGCRemoved=0, blobGCStaged=1, blobGCChecks=0, lastBlobGCAt=1000)
        self.assertEqual(self.read()["blobGCChecks"], 0)
        for key, value in (("blobGCChecks", 1), ("blobGCStaged", 0), ("blobGCSweeps", 1),
                           ("lastBlobGCAt", 800), ("blobGCRemoved", -1)):
            with self.subTest(key=key):
                old = self.rows[1][key]
                self.rows[1][key] = self.status[key] = value
                with self.assertRaises(ValueError):
                    self.read()
                self.rows[1][key] = self.status[key] = old
        del self.status["blobGCEnabled"]
        with self.assertRaises(ValueError):
            self.read()

    def test_repeated_missing_and_tampered_windows(self):
        for key, val in (("window", 1), ("reports", 100), ("at", 1000), ("visibleMS", 10001),
                         ("probeChecks", 0), ("elapsed", 5)):
            with self.subTest(key=key):
                old = self.rows[1][key]
                self.rows[1][key] = val
                with self.assertRaises(ValueError):
                    self.read()
                self.rows[1][key] = old
        self.rows.pop()
        with self.assertRaises(ValueError):
            self.read()

    def test_final_summary_must_match(self):
        self.status.update(state="passed", durationSec=30)
        with self.assertRaises(ValueError):
            self.read()
        self.rows.append({k: v for k, v in self.status.items() if k != "updatedAt"})
        self.assertEqual(self.read()["state"], "short")
        self.rows[-1]["reports"] = 0
        with self.assertRaises(ValueError):
            self.read()

    def test_synthetic_schedule_checks_last_window_without_extra_probe(self):
        self.rows = [dict(window=i+1, reports=(i+1)*100, elapsed=1+i*30, at=1000+i*30,
                          visibleMS=1200, hotChecks=min(288, i//10+1), probeChecks=min(288, i//10+1))
                     for i in range(2881)]
        self.status.update(state="passed", dayPassed=True, windows=2881, reports=288100,
                           tokenBatches=2881, lastHeartbeatAt=87400, updatedAt=87401,
                           elapsedSec=86401, wallSec=86401, probeChecks=288, hotChecks=288,
                           partitionChecks=288, plannerChecks=288, probeCPUGenerations=864,
                           probeManagedFixtureCompletions=576)
        self.rows.append({k: v for k, v in self.status.items() if k != "updatedAt"})
        self.assertEqual(self.read(87403)["state"], "passed")
        for i, row in enumerate(self.rows[:-1]):
            row.update(blobGCStaged=min(288, i//10+1), blobGCChecks=i//10, blobGCRemoved=i//10,
                       blobGCSweeps=1+i//2, lastBlobGCAt=1000+60*(i//2))
        self.status.update(blobGCEnabled=True, blobGCStaged=288, blobGCChecks=288, blobGCRemoved=288,
                           blobGCSweeps=1441, lastBlobGCAt=87400)
        self.rows[-1] = {k: v for k, v in self.status.items() if k != "updatedAt"}
        self.assertEqual(self.read(87403)["blobGCChecks"], 288)
        self.rows[2880]["blobGCChecks"] -= 1
        with self.assertRaises(ValueError):
            self.read(87403)
        self.rows[2880]["blobGCChecks"] += 1
        self.rows[2880]["probeChecks"] += 1
        with self.assertRaises(ValueError):
            self.read(87403)

    def test_snapshot_marks_blob_gc_as_required(self):
        (self.root / "SHA256SUMS").write_text("1"*64 + "  bin/soakblob\n")
        with self.assertRaises(ValueError):
            self.read()
