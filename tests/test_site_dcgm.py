from hashlib import sha256
import json
from pathlib import Path
import subprocess
import sys
import tempfile
import time
import unittest

from workers import site_metrics
from workers.site_mig import verified

LISTING = """GPU 0: NVIDIA A100-SXM4-40GB (UUID: GPU-a)
  MIG 1g.5gb Device 0: (UUID: MIG-x)
"""
TOPO = """    GPU0 CPU Affinity NUMA Affinity GPU NUMA ID
GPU0 X 0-7 0 N/A
"""
GPU = "0, GPU-a, NVIDIA A100-SXM4-40GB, 40960, 4200, [N/A], Enabled, Enabled, 0"
PARENT = 'gpu="0",UUID="GPU-a"'
CHILD = PARENT + ',GPU_I_PROFILE="1g.5gb",GPU_I_ID="13"'
RAW = f"""# HELP DCGM_FI_PROF_GR_ENGINE_ACTIVE Graphics activity
DCGM_FI_PROF_GR_ENGINE_ACTIVE{{{PARENT}}} 0.316
DCGM_FI_PROF_GR_ENGINE_ACTIVE{{{CHILD}}} 0.25
DCGM_FI_DEV_FB_USED{{{CHILD}}} 128
DCGM_FI_DEV_FB_FREE{{{CHILD}}} 4736
""".encode()
KEY = bytes(range(32))


def record(raw=RAW, **changes):
    row = dict(UUID="MIG-x", Parent="GPU-a", MIG="1g.5gb", instance=13, Healthy=True)
    return dict(At=98, uid="node-1", generation=4, metricsSha256=sha256(raw).hexdigest(), devices=[row]) | changes


class DCGM(unittest.TestCase):
    def setUp(self):
        self.node = json.loads(Path("examples/site/node-mig.json").read_bytes())["node"]

    def test_physical_parent_measured_separately_and_signed_output_is_accepted_by_node(self):
        for raw in [RAW, RAW.replace(b"UUID", b"uuid")]:
            body = site_metrics.dcgm_partitions(self.node, record(raw), raw, 100, KEY)
            readback = verified(self.node, LISTING, body, KEY, 100)
            value = site_metrics.inventory(self.node, GPU, TOPO, 100, readback)
            parent, child = value["Devices"]
            self.assertEqual((parent["Util"], child["Util"], value["At"]), (32, 25, 98))
            self.assertEqual((child["MemoryMiB"], child["UsedMiB"], child["Healthy"]), (4864, 128, True))
            with self.assertRaises(ValueError):
                verified(self.node, LISTING, dict(body, At=99), KEY, 100)

    def test_byte_counters_round_used_up_and_available_capacity_down_preserving_health(self):
        raw = RAW.replace(b"GR_ENGINE_ACTIVE", b"GR_ENGINE_UTIL_RATIO")
        raw = raw.replace(b"FB_USED", b"FB_USED_BYTES").replace(b"FB_FREE", b"FB_FREE_BYTES")
        raw = raw.replace(b" 128\n", b" 134217729\n").replace(b" 4736\n", b" 4966055936\n")
        stamp = record(raw)
        stamp["devices"][0]["Healthy"] = False
        proof = site_metrics.dcgm_partitions(self.node, stamp, raw, 100, KEY)
        child, = verified(self.node, LISTING, proof, KEY, 100)["devices"]
        self.assertEqual((child["MemoryMiB"], child["UsedMiB"], child["Healthy"]), (4864, 129, False))

    def test_missing_duplicate_or_inconsistent_metric_and_unbound_slice_rejected(self):
        for raw in [
            RAW*2, b"\n".join(RAW.splitlines()[2:]), b"\n".join(RAW.splitlines()[:-1]),
            RAW.replace(b" 128", b" NaN"), RAW.replace(b" 128", b" 1.2"),
            RAW.replace(b" 128", b" 9223372036854775794"), RAW.replace(b" 0.25", b" 25"),
            RAW.replace(b"GPU_I_ID", b'GPU_CI_ID="1",GPU_I_ID'), RAW.replace(b'ID="13"', b'ID="4"'),
            RAW.replace(b"1g.5gb", b"2g.10gb"), RAW.replace(b"GPU-a", b"GPU-b"),
            RAW.replace(b"UUID=", b'uuid="GPU-a",UUID='), RAW.replace(b"FB_USED", b"FB_USED_BYTES"),
        ]:
            with self.subTest(raw=raw), self.assertRaises(ValueError):
                site_metrics.dcgm_partitions(self.node, record(raw), raw, 100, KEY)

    def test_stale_wrong_digest_invalid_health_or_ambiguous_mapping_cannot_be_signed(self):
        first = record()["devices"][0]
        for stamp in [
            record(At=55), record(At=101), record(generation=2), record(metricsSha256="b"*64),
            record(devices=[dict(first, Healthy=1)]), record(devices=[dict(first, instance=True)]),
            record(devices=[dict(first, UUID="MIG-z")]), record(prompt="private"),
        ]:
            with self.subTest(stamp=stamp), self.assertRaises(ValueError):
                site_metrics.dcgm_partitions(self.node, stamp, RAW, 100, KEY)
        node = self.node
        node["mig"]["slots"].append(dict(UUID="MIG-y", Parent="GPU-a", MIG="1g.5gb"))
        node["mig"]["allocatable"] = {"1g.5gb":2}
        with self.assertRaises(ValueError):
            site_metrics.dcgm_partitions(node, record(devices=[first, dict(first, UUID="MIG-y")]), RAW, 100, KEY)

    def test_local_signer_publishes_only_valid_samples_and_withdraws_stale_evidence(self):
        import jsonschema
        path = Path("examples/site")
        self.assertTrue((path / "dcgm.json").is_file())
        stamp = json.loads((path / "dcgm.json").read_text())
        schema = json.loads((path / "dcgm.schema.json").read_text())
        jsonschema.validate(stamp, schema)
        with self.assertRaises(jsonschema.ValidationError):
            jsonschema.validate(dict(stamp, prompt="private"), schema)
        with tempfile.TemporaryDirectory() as d:
            root = Path(d)
            (root / "node-1.mig.key").write_bytes(KEY)

            def run():
                (root / "stamp").write_text(json.dumps(stamp))
                return subprocess.run(
                    [sys.executable, "-B", "tools/site_dcgm.py", "--config", path / "node-mig.json",
                     "--credentials", root, "--stamp", root / "stamp", "--metrics", path / "dcgm.prom",
                     "--output", root], timeout=5, text=True, capture_output=True)

            stamp["At"] = int(time.time())
            ok = run()
            self.assertEqual(ok.returncode, 0, ok.stdout + ok.stderr)
            self.assertEqual(json.loads(ok.stdout)["status"], "OBSERVED")
            self.assertNotIn("MIG-x", ok.stdout)
            proof = json.loads((root / "mig.json").read_text())
            child, = verified(self.node, LISTING, proof, KEY, int(time.time()))["devices"]
            self.assertEqual((child["Util"], child["UsedMiB"]), (25, 128))
            stamp["At"] -= 45
            failure = run()
            self.assertNotEqual(failure.returncode, 0)
            self.assertEqual(json.loads(failure.stdout)["status"], "UNKNOWN")
            self.assertFalse((root / "mig.json").exists())

    def test_missing_measurement_time_unbound_identity_and_weak_key_never_yield_a_proof(self):
        for stamp, now, key in [
            (record(At=0), 1, KEY), (record(uid="not/a/node"), 100, KEY), (record(), 100, b"weak")
        ]:
            with self.subTest(stamp=stamp, now=now), self.assertRaises(ValueError):
                site_metrics.dcgm_partitions(self.node | dict(uid=stamp["uid"]), stamp, RAW, now, key)

    def test_fractional_utilization_above_integer_boundary_rounds_up_without_precision_loss(self):
        raw = RAW.replace(b"0.25", b"0.250000000000000000000000000001")
        body = site_metrics.dcgm_partitions(self.node, record(raw), raw, 100, KEY)
        child, = verified(self.node, LISTING, body, KEY, 100)["devices"]
        self.assertEqual(child["Util"], 26)
        from test_site_metrics import VLLM, METRICS
        engine = VLLM.replace("0.835", "0.250000000000000000000000000001")
        self.assertEqual(site_metrics.metrics(METRICS, engine)["kv_percent"], 26)
