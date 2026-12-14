import hashlib
import tempfile
import unittest
from pathlib import Path
from unittest.mock import patch
from subprocess import CompletedProcess, TimeoutExpired

from tools.gpu_acceptance import gates, inspect


class Acceptance(unittest.TestCase):
    def setUp(self):
        self.root = Path(self.enterContext(tempfile.TemporaryDirectory()))
        self.sites = [dict(status="READY", identity=str(i)) for i in range(3)]
        self.evidence = dict(clusters=["0", "1", "2"], rpo=0, rto=60, watermarkP99=10,
                             planningP95=10, planningP99=20, auditGaps=0, unauthorized=0,
                             duplicateGrants=0, unconfirmedReleases=0, hours=24,
                             burstSec=300, peakMultiplier=3, gpuMetadata=80000,
                             pools=2000, logicalRps=100000,
                             incidents=[dict(id=str(i), recommended=9, goodput=9,
                                             attainable=10, overload=False) for i in range(299)],
                             faults={})
        for name in ["loadTest", "prediction", "inventory", *(f"F{i:02d}" for i in range(1, 19))]:
            (self.root / name).write_bytes(name.encode())
            row = dict(artifact=name, sha256=hashlib.sha256(name.encode()).hexdigest(), passed=True)
            if name.startswith("F"):
                self.evidence["faults"][name] = row
            else:
                self.evidence[name] = row

    def test_confidence_and_data_quality(self):
        self.assertEqual(gates(self.sites, self.evidence, self.root), [])
        self.evidence["incidents"].pop()
        self.assertIn("overload-confidence", gates(self.sites, self.evidence, self.root))
        self.evidence["incidents"][2]["attainable"] = float("nan")
        self.assertIn("malformed-incident", gates(self.sites, self.evidence, self.root))

    def test_invalid_proofs_and_duplicate_sites(self):
        (self.root / "F01").write_text("changed")
        self.evidence["faults"]["F02"]["artifact"] = "../F02"
        self.evidence["unauthorized"] = 1
        self.evidence["incidents"][10]["overload"] = True
        self.evidence["incidents"][11]["id"] = "10"
        self.sites[1] = self.sites[0]
        failures = gates(self.sites, self.evidence, self.root)
        self.assertTrue({"independent-gpu-sites", "F01", "F02", "unauthorized",
                         "duplicate-incident", "overload-confidence"} <= set(failures))

    @patch("tools.gpu_acceptance.subprocess.run")
    def test_read_only_inspection(self, run):
        run.side_effect = [CompletedProcess([], 0, "uid"), CompletedProcess([], 0, '{"items":[]}')]
        site = inspect("internal-name")
        self.assertEqual(site["status"], "INSUFFICIENT")
        self.assertNotIn("internal-name", str(site))
        for call in run.call_args_list:
            self.assertEqual(call.args[0][4], "get")
        run.side_effect = TimeoutExpired("query", 1)
        self.assertEqual(inspect("internal-name")["status"], "UNVERIFIED")
