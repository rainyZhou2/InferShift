import tempfile
import unittest
from pathlib import Path
from unittest.mock import Mock, patch

GPU = """0, GPU-a, NVIDIA A100, 40960, 4200, 25, Disabled, Disabled, 0
1, GPU-b, NVIDIA A100, 40960, 2300, 38, Disabled, Disabled, 1
"""
TOPO = """        GPU0 GPU1 NIC0 CPU Affinity NUMA Affinity GPU NUMA ID
GPU0 X NV12 PIX 0-7,16-23 0 N/A
GPU1 NV12 X SYS 8-15,24-31 1 N/A
NIC0 PIX SYS X

Legend:
  X    = Self
"""
NODE = dict(uid="node-1", name="NVIDIA A100", sku="NVIDIA-A100", count=2)
VLLM = """# HELP vllm:kv_cache_usage_perc KV cache
vllm:kv_cache_usage_perc{model_name="chat",engine="0"} 0.835
vllm:num_requests_running{model_name="chat"} 3
vllm:num_requests_waiting{model_name="chat"} 2.0
vllm:prompt_tokens_total{model_name="chat"} 1.28e+3
vllm:generation_tokens_total{model_name="chat"} 50
"""
SGLANG = """sglang:token_usage{model_name="chat"} 0.3
sglang:num_running_reqs{model_name="chat"} 1
sglang:num_queue_reqs{model_name="chat"} 4
sglang:prompt_tokens_total{model_name="chat"} 123
sglang:generation_tokens_total{model_name="chat"} 80
"""
METRICS = dict(kind="vllm", labels={"model_name": "chat"})


class Hardware(unittest.TestCase):
    def setUp(self):
        from workers.site_metrics import inventory, metrics
        self.inventory, self.metrics = inventory, metrics

    def test_topology_uses_uuid_not_index_or_nic(self):
        devices = self.inventory(NODE, GPU, TOPO, 100)["Devices"]
        self.assertEqual(devices, [
            dict(UUID="GPU-a", SKU="NVIDIA-A100", NUMA="0", MIG="", Parent="", NVLink=["GPU-b"],
                 MemoryMiB=40960, UsedMiB=4200, Util=25, Healthy=True),
            dict(UUID="GPU-b", SKU="NVIDIA-A100", NUMA="1", MIG="", Parent="", NVLink=["GPU-a"],
                 MemoryMiB=40960, UsedMiB=2300, Util=38, Healthy=False)])

    def test_partial_asymmetric_mig_ambiguous_or_out_of_range_fails_closed(self):
        for gpu, topo in [(GPU.splitlines()[0], TOPO), (GPU, TOPO.replace("NV12", "SYS", 1)),
                         (GPU, TOPO.replace("GPU1 NV12", "GPU2 NV12")), (GPU.replace("GPU-b", "GPU-A"), TOPO),
                         (GPU.replace("25", "101"), TOPO), (GPU.replace("4200", "41900"), TOPO),
                         (GPU.replace("Disabled", "Enabled", 1), TOPO), (GPU.replace("25", "[N/A]"), TOPO),
                         (GPU.replace("NVIDIA A100", "NVIDIA V100"), TOPO)]:
            with self.subTest(gpu=gpu, matrix=topo), self.assertRaises(ValueError):
                self.inventory(NODE, gpu, topo, 100)

    def test_smi_topology_decorated_header(self):
        header, body = TOPO.split("\n", 1)
        decorated = "\x1b[4m" + header + "\x1b[0m\n" + body
        self.assertEqual(self.inventory(NODE, GPU, decorated, 100), self.inventory(NODE, GPU, TOPO, 100))
        with self.assertRaises(ValueError):
            self.inventory(NODE, GPU, decorated.replace("\x1b[4m", "\x1b[2J"), 100)

    def test_na_mig_needs_independent_device_capability(self):
        from workers.site_metrics import scan
        row = GPU.replace("Disabled", "[N/A]")
        with self.assertRaises(ValueError):
            self.inventory(NODE, row, TOPO, 100)
        with tempfile.TemporaryDirectory() as d:
            exe = Path(d) / "nvidia-smi"
            for raw, permitted, expected in [
                (row, {"GPU-a", "GPU-b"}, True),
                (row, {"GPU-a"}, False),
                (row.replace("[N/A]", "Disabled", 1), {"GPU-a", "GPU-b"}, False),
                (row.replace("25,", "[N/A],", 1), {"GPU-a", "GPU-b"}, False),
            ]:
                exe.write_text("#!/bin/sh\ncase \"$1\" in\n--query-gpu=*) cat <<'IN'\n" + raw +
                               "IN\n;;\ntopo) cat <<'IN'\n" + TOPO + "IN\n;;\n*) exit 1;;\nesac\n")
                exe.chmod(0o700)
                with patch("workers.site_metrics._mig_unsupported", side_effect=permitted.__contains__):
                    if expected:
                        self.assertEqual(scan(NODE, exe)["Devices"], self.inventory(NODE, GPU, TOPO, 100)["Devices"])
                    else:
                        with self.assertRaises(ValueError):
                            scan(NODE, exe)

    def test_nvml_only_accepts_explicit_unsupported_status_for_resolved_uuid(self):
        import ctypes
        from workers.site_metrics import _mig_unsupported

        def resolve(uid, handle):
            self.assertEqual(uid, b"GPU-a")
            ctypes.cast(handle, ctypes.POINTER(ctypes.c_void_p))[0] = 1
            return 0

        for init, lookup, status, expected in [(0, True, 3, True), (0, True, 0, False), (0, True, 4, False),
                                                (0, False, 3, False), (4, False, 3, False)]:
            lib = Mock()
            lib.nvmlInit_v2.return_value = init
            lib.nvmlDeviceGetHandleByUUID.side_effect = resolve if lookup else lambda *_: 6
            lib.nvmlDeviceGetMigMode.return_value = status
            with self.subTest(init=init, lookup=lookup, status=status), patch("ctypes.CDLL", return_value=lib):
                self.assertIs(_mig_unsupported("GPU-a"), expected)
                self.assertEqual(lib.nvmlShutdown.call_count, int(init == 0))
                self.assertEqual(lib.nvmlDeviceGetMigMode.call_count, int(lookup))
        with patch("ctypes.CDLL", side_effect=OSError):
            self.assertFalse(_mig_unsupported("GPU-a"))

    def test_live_subprocess_uses_readonly_smi_queries(self):
        from workers.site_metrics import scan
        with tempfile.TemporaryDirectory() as d:
            exe = Path(d) / "nvidia-smi"
            exe.write_text("#!/bin/sh\ncase \"$1\" in\n--query-gpu=*) cat <<'IN'\n" + GPU +
                           "IN\n;;\ntopo) cat <<'IN'\n" + TOPO + "IN\n;;\n*) exit 1;;\nesac\n")
            exe.chmod(0o700)
            self.assertEqual(scan(NODE, exe)["Devices"][1]["NVLink"], ["GPU-a"])

    def test_adapter_contract_ratio_counter_and_variants(self):
        for kind, raw in (("vllm", VLLM), ("vllm-legacy", VLLM.replace("kv_cache", "gpu_cache")),
                         ("sglang", SGLANG)):
            result = self.metrics(dict(METRICS, kind=kind), raw)
            self.assertEqual(result, dict(kv_percent=30, running=1, queued=4, prompt_total=123, generated_total=80)
                             if kind == "sglang" else
                             dict(kv_percent=84, running=3, queued=2, prompt_total=1280, generated_total=50))

    def test_bad_units_partial_response_wrong_model_and_duplicate_gauges(self):
        for raw in (VLLM.replace("0.835", "83.5"), VLLM.replace("0.835", "NaN"), VLLM.replace("2.0", "-1"),
                    VLLM.replace("2.0", "0.4"), VLLM*2, VLLM.replace("chat", "other", 1),
                    VLLM.replace(" 50", " 50 99999"), VLLM.replace("1.28e+3", "1e+10000"),
                    VLLM.replace('engine="0"', 'model_name="bad"')):
            with self.subTest(raw=raw), self.assertRaises(ValueError):
                self.metrics(METRICS, raw)


class Partitioned(unittest.TestCase):
    def setUp(self):
        from workers.site_mig import verified
        self.verified = verified
        self.node = dict(NODE, mig=dict(generation=4, allocatable={"1g.10gb": 1},
                         slots=[dict(UUID="MIG-x", Parent="GPU-a", MIG="1g.10gb")]))
        self.listing = """GPU 0: NVIDIA A100 (UUID: GPU-a)
  MIG 1g.10gb Device 0: (UUID: MIG-x)
GPU 1: NVIDIA A100 (UUID: GPU-b)
"""
        self.readback = dict(At=98, uid="node-1", generation=4,
                             parents={"GPU-a": 32}, devices=[
                             dict(UUID="MIG-x", Parent="GPU-a", MIG="1g.10gb", MemoryMiB=10000,
                                  UsedMiB=1024, Util=25, Healthy=True)])
        self.key = b"p"*32

    def proof(self):
        from workers.evidence import encode
        import hmac
        return dict(self.readback, signature=hmac.digest(self.key, encode(self.readback), "sha256").hex())

    def test_only_complete_matching_signed_and_fresh_partitions_are_visible(self):
        from workers.site_metrics import inventory
        from workers.site import prometheus, heartbeat
        partitions = self.verified(self.node, self.listing, self.proof(), self.key, 100)
        raw = GPU.replace("25, Disabled, Disabled", "[N/A], Enabled, Enabled")
        value = inventory(self.node, raw, TOPO, 100, partitions)
        self.assertEqual(value["At"], 98)
        parent, other, child = value["Devices"]
        self.assertEqual((parent["Util"], child["Parent"], child["MIG"]), (32, "GPU-a", "1g.10gb"))
        self.assertEqual(child["NUMA"], parent["NUMA"])
        sample = heartbeat(value["Devices"], [dict(kv_percent=20, running=1, queued=3)],
                           dict(status="OBSERVED", samples=3, ttftP99ms=10, tpotP99ms=5, startMs=95000, endMs=98000), 98)
        self.assertEqual(sample["GPUs"], 2)
        self.assertEqual(prometheus({"cluster": "east", "pool": "p"}, {"node-1": value}, sample), b"")
        for bad in (GPU, raw.replace("[N/A], Enabled, Enabled", "30, Enabled, Disabled")):
            with self.assertRaises(ValueError):
                inventory(self.node, bad, TOPO, 100, partitions)

    def test_signature_only_cannot_bypass_missing_slice_parent_generation_or_profile(self):
        for text in (self.listing.replace("GPU-a", "GPU-c"), self.listing.replace("MIG-x", "MIG-z"),
                     self.listing.replace("1g.10gb", "2g.20gb"), self.listing.splitlines()[0]):
            with self.assertRaises(ValueError):
                self.verified(self.node, text, self.proof(), self.key, 100)
        for proof in (dict(self.proof(), At=100), dict(self.proof(), signature="x")):
            with self.assertRaises(ValueError):
                self.verified(self.node, self.listing, proof, self.key, 100)
        for field, value in (("generation", 3), ("At", 55), ("parents", {}), ("devices", [])):
            old = self.readback[field]
            self.readback[field] = value
            with self.assertRaises(ValueError):
                self.verified(self.node, self.listing, self.proof(), self.key, 100)
            self.readback[field] = old
