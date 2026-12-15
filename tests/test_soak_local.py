import json
import os
from pathlib import Path
import tempfile
from types import SimpleNamespace
import unittest
from unittest.mock import patch

import soak_local as soak


class SoakTests(unittest.TestCase):
    def test_wall_jump_suspend_and_paused_process_fail(self):
        for wall, mono in [(100, 1), (0, 2), (8, 8)]:
            with self.subTest(wall=wall, mono=mono):
                clock = soak.Timeline(1000, 50)
                with self.assertRaises(soak.Failure):
                    clock.sample(1000 + wall, 50 + mono)

    def test_both_clocks_must_reach_target(self):
        clock = soak.Timeline(1000, 50)
        self.assertLess(clock.sample(1001.9, 52), 2)
        self.assertLess(clock.sample(1002.1, 52.01), 2.1)
        self.assertGreaterEqual(clock.sample(1003, 53), 3)

    def test_rolling_history_is_exact(self):
        keys = soak.SITES
        history = [soak.sample(t) for t in range(1000, 1060)]
        rows = [dict(ID=k, History=history, Version=2, State="ACTIVE", Alarms=[]) for k in keys]
        page = dict(Clusters=rows, Next="")
        soak.verify(page, history, 1060)
        for bad in [dict(ID=keys[1]), dict(History=history[:-1]), dict(History=history[1:]),
                    dict(Alarms=[{"Kind": "OFFLINE"}]), dict(Version=1), dict(State="DRAINING")]:
            with self.subTest(bad=list(bad)), self.assertRaises(soak.Failure):
                soak.verify(dict(page, Clusters=[dict(rows[0], **bad), *rows[1:]]), history, 1060)
        for now in (1058, 1059 + 75):
            with self.assertRaises(soak.Failure):
                soak.verify(page, history, now)

    def test_status_exclusive_and_private(self):
        with tempfile.TemporaryDirectory() as folder:
            path = Path(folder) / "status.json"
            soak.write_status(path, {"state": "starting"}, first=True)
            with self.assertRaises(FileExistsError):
                soak.write_status(path, {"state": "passed"}, first=True)
            self.assertEqual(json.loads(path.read_text())["state"], "starting")
            soak.write_status(path, {"state": "running"})
            self.assertEqual(json.loads(path.read_text())["state"], "running")
            self.assertEqual(path.stat().st_mode & 0o777, 0o600)
            self.assertEqual(list(path.parent.iterdir()), [path])

    def test_probe_does_not_use_a_shell(self):
        with tempfile.TemporaryDirectory() as folder:
            probe = Path(folder) / "test;exit 0"
            probe.write_text("#!/bin/sh\nexit 19\n")
            os.chmod(probe, 0o700)
            with self.assertRaisesRegex(soak.Failure, "19"):
                soak.probe(probe)

    @patch("soak_local.os.killpg")
    @patch("soak_local.subprocess.Popen")
    def test_probe_timeout(self, popen, kill):
        proc = popen.return_value.__enter__.return_value
        proc.returncode = None
        proc.wait.side_effect = soak.subprocess.TimeoutExpired(["probe"], 15)
        with self.assertRaisesRegex(soak.Failure, "timeout"):
            soak.probe(Path("/probe"))
        proc.wait.assert_called_once_with(timeout=15)
        self.assertTrue(popen.call_args.kwargs["start_new_session"])
        kill.assert_called_once_with(proc.pid, soak.signal.SIGKILL)

    def test_renewal_probe_rejects_empty_partial_or_timeout(self):
        prefix = "isolated mTLS issuer and independent gateway readback\n"
        suffix = "\n--- PASS: TestRenewalProbe4096 (12.5s)\nPASS\n"
        marker = "renewal-4096-ns 1 2 3"
        self.assertEqual(soak.renewal_samples(prefix + marker + suffix), [1, 2, 3])
        for bad in ("", suffix, marker + suffix, prefix + marker, prefix + marker*2 + suffix,
                    prefix + "renewal-4096-ns 1 2 3500000000" + suffix):
            with self.subTest(bad=bad), self.assertRaises(soak.Failure):
                soak.renewal_samples(bad)

    def test_schedule_includes_end_and_no_extra_review(self):
        class Clock:
            now = 0

            @classmethod
            def time(cls):
                return cls.now

            monotonic = time

            @classmethod
            def sleep(cls, seconds):
                cls.now += seconds

        class Control:
            processes = {}
            root = None

            def open(self, options, stack):
                pass

            def heartbeat(self, status):
                status["windows"] += 1
                return 50

            def review(self, status, probe):
                status["plannerChecks"] += 1
                status["partitionChecks"] += 1
                status["hotChecks"] += 1
                status["probeChecks"] += 1
                reviews.append(Clock.now)

        options = SimpleNamespace(duration=86400, interval=30, status=None, probe=True)
        status = dict(windows=0, plannerChecks=0, partitionChecks=0, probeChecks=0, hotChecks=0)
        reviews = []
        with patch.multiple(soak, time=Clock, Control=Control, disk_check=lambda *_: None,
                            write_status=lambda *_: None):
            soak.run(options, status, [])
        self.assertEqual(status["windows"], 2881)
        self.assertEqual(reviews, list(range(0, 86400, 300)))
        self.assertEqual((status["wallSec"], status["elapsedSec"]), (86400, 86400))

    @patch("soak_local.shutil.disk_usage")
    def test_low_disk_space(self, usage):
        with tempfile.TemporaryDirectory() as folder:
            usage.return_value.free = 512 * soak.MIB - 1
            with self.assertRaisesRegex(soak.Failure, "storage"):
                soak.disk_check(Path(folder), {"peakTempBytes": 0})

    def test_hot_set_drift_and_latency(self):
        row = dict(EligiblePools=128, Status="CANDIDATE", PhysicalGPUs=0, Samples=1,
                   AssignedRPS=6400, DemandRPS=100000, UnassignedRPS=93600,
                   FrozenDigest="abc", ResultDigest="def", MaxMS=750)
        status = {}
        samples = []
        soak.check_hot(row, samples, status)
        self.assertEqual((status["hotChecks"], status["hotP95MS"], status["hotP99MS"]), (1, 750, 750))
        for bad in (dict(MaxMS=20001), dict(MaxMS=10001), dict(ResultDigest="other"),
                    dict(AssignedRPS=0), dict(EligiblePools=129), dict(Status="UNKNOWN")):
            with self.subTest(bad=bad), self.assertRaises(soak.Failure):
                soak.check_hot(dict(row, **bad), samples.copy(), status.copy())

class HeartbeatDiagnostics(unittest.TestCase):
    def test_window_breakdown_preserved_on_failure(self):
        record = {}
        with patch("soak_local.time.monotonic", side_effect=[0, 1, 3, 12]):
            phases = soak.HeartbeatPhases(record)
            phases.mark("clock")
            phases.mark("submit")
            phases.mark("readback")
        self.assertEqual(record["heartbeatMS"], {"clock": 1000, "submit": 2000, "readback": 9000})
        with self.assertRaisesRegex(soak.Failure, "visibility"):
            phases.visible(0)

    def test_telemetry_is_numeric_bounded_and_redacted(self):
        rows = b'# HELP a b\nprocess_cpu_seconds_total 3.5\nunknown_label{user="p"} 1\ninfershift_runtime_heap_bytes 50\nprocess_resident_memory_bytes NaN'
        self.assertEqual(soak.runtime_counters(rows), {"process_cpu_seconds_total": 3.5,
                                                       "infershift_runtime_heap_bytes": 50})
