from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
import json
import os
from pathlib import Path
import ssl
import subprocess
import sys
import tempfile
import threading
import time
import unittest

from sdk.infershift_client import Recorder
from test_site_events import BINDING, KEYS, OPTIONS
from test_site_metrics import GPU, NODE, TOPO, VLLM
from workers.evidence import compile_batch


class Engine(BaseHTTPRequestHandler):
    def log_message(self, *args):
        pass

    def do_GET(self):
        if self.headers.get("Authorization") != "Bearer read-only":
            self.send_error(403)
            return
        body = self.server.metrics.encode() if self.path == "/metrics" else b"ok"
        self.send_response(200 if self.path in ("/metrics", "/health") else 404)
        for name, value in getattr(self.server, "identity", {}).items():
            self.send_header(name, value)
        self.send_header("Content-Length", str(len(body)))
        self.end_headers()
        self.wfile.write(body)


def local_tls(root, handler):
    cert = root / "ca.crt"
    key = root / "server.key"
    subprocess.run(["openssl", "req", "-x509", "-newkey", "rsa:2048", "-nodes", "-days", "1",
                    "-subj", "/CN=localhost", "-addext", "subjectAltName=IP:127.0.0.1",
                    "-keyout", str(key), "-out", str(cert)], check=True, capture_output=True)
    context = ssl.SSLContext(ssl.PROTOCOL_TLS_SERVER)
    context.load_cert_chain(cert, key)
    server = ThreadingHTTPServer(("127.0.0.1", 0), handler)
    server.socket = context.wrap_socket(server.socket, server_side=True)
    thread = threading.Thread(target=server.serve_forever, args=(0.03,))
    thread.start()
    return server, thread


class Pipeline(unittest.TestCase):
    def setUp(self):
        d = tempfile.TemporaryDirectory()
        self.addCleanup(d.cleanup)
        self.root = root = Path(d.name)
        for name in ("nodes", "sealed", "output", "inbox"):
            (root / name).mkdir()
        self.server, thread = local_tls(root, Engine)
        self.addCleanup(thread.join, 3)
        self.addCleanup(self.server.server_close)
        self.addCleanup(self.server.shutdown)
        self.server.metrics = VLLM
        self.start = int(time.time())-32
        (root / "metrics.token").write_text("read-only")
        (root / "node-1.key").write_bytes(b"x"*32)
        self.exe = root / "nvidia-smi"
        self.exe.write_text("#!/bin/sh\ncase \"$1\" in\n--query-gpu=*) cat <<'IN'\n" +
                            GPU.replace(", 1\n", ", 0\n") + "IN\n;;\ntopo) cat <<'IN'\n" + TOPO + "IN\n;;\nesac\n")
        self.exe.chmod(0o700)
        (root / "node.json").write_text(json.dumps(dict(cluster="east", pool="p", node=NODE)))
        self.config = dict(cluster="east", pool="p", nodes=[NODE], options=OPTIONS, firstStart=self.start,
                           engines=[dict(kind="vllm", labels={"model_name": "chat"}, target="blue",
                                         endpoint=f"https://127.0.0.1:{self.server.server_port}")],
                           streams=[dict(binding=BINDING, sources={k + "1": k for k in KEYS})])
        self.events(self.start)

    def events(self, start, seconds=30):
        for role, key in KEYS.items():
            (self.root / (role + "1.key")).write_bytes(key)
            with Recorder(self.root / role, role, role + "1", "b", BINDING, key, bytes(32)) as src:
                base = start*1000
                if role == "client":
                    clock = iter([base, base + 110, base + 150, base + 151])
                    request = src.request(start, "secret-id" + str(start), 500, clock_ms=lambda:next(clock))
                    request.visible(1)
                    request.visible(1)
                    request.last_frame(1)
                elif role == "gateway":
                    src.start(start, "secret-id" + str(start), 1, base + 10)
                else:
                    src.work(start, "secret-id" + str(start), 1, base + 30, "some-job" + str(start), 23, 8, 2)
                src.export(self.root / "sealed", start, start + seconds, start + seconds + 1)

    def invoke(self, mode="pool", code=0):
        r = self.root
        (r / "pool.json").write_text(json.dumps(self.config))
        env = dict(os.environ, PATH=str(r) + os.pathsep + os.environ.get("PATH", ""))
        args = ["--sealed", r / "sealed", "--output", r / "output", "--inbox", r / "inbox"] if mode == "pool" else []
        if mode == "node" and (r / "proof.json").exists():
            args += ["--partitions", r / "proof.json"]
        result = subprocess.run([sys.executable, "-B", "-m", "workers.site", mode, "--once", "--config",
                                 r / (mode + ".json"), "--credentials", r, "--nodes", r / "nodes", *args],
                                env=env, capture_output=True, text=True, timeout=15)
        self.assertEqual(result.returncode, code, result.stderr + result.stdout)
        self.assertNotIn("secret-id", result.stdout + result.stderr)
        self.assertNotIn("read-only", result.stdout + result.stderr)
        return json.loads(result.stdout)

    def test_signed_node_and_sources_to_prometheus_and_real_bridge(self):
        self.invoke("node")
        self.invoke()
        self.invoke()
        metrics = (self.root / "output/infershift.prom").read_text().splitlines()
        self.assertEqual(len(metrics), 22)
        self.assertEqual(sum('node_uid="node-1"' in m and 'sku="NVIDIA-A100"' in m for m in metrics), 12)
        self.assertIn('nvlink="GPU-b"', "\n".join(metrics))
        sample = json.loads((self.root / "output/sample.json").read_bytes())
        direct = json.loads((self.root / "output/agent.json").read_bytes())
        self.assertEqual(direct, dict(Cluster="east", Pool="p", Sample=sample,
                         Nodes=json.loads((self.root / "output/annotations.json").read_bytes())))
        self.assertEqual(sample, dict(At=self.start, GPUs=2, Util=32, KV=84, RPS=1, TTFT=110, TPOT=40,
                         Latency="MEASURED", Active=5, Healthy=True, Drained=False, Peers=[]))
        batch, = (self.root / "inbox").glob("*.json")
        self.assertEqual(len(list(compile_batch(json.loads(batch.read_text()), bytes(32), None))), 2)
        self.assertNotIn("secret-id", batch.read_text())

    def test_partial_response_does_not_keep_exporting_old_sample(self):
        self.invoke("node")
        self.invoke()
        self.server.metrics = ""
        self.assertEqual(self.invoke(code=2)["status"], "UNKNOWN")
        self.assertFalse((self.root / "output/infershift.prom").read_text().strip())
        self.assertFalse((self.root / "output/sample.json").exists())
        self.assertFalse((self.root / "output/agent.json").exists())

    def test_missing_node_secret_removes_the_last_signed_reading(self):
        self.invoke("node")
        (self.root / "node-1.key").unlink()
        self.invoke("node", code=2)
        self.assertFalse((self.root / "nodes/node-1.json").exists())

    def test_node_and_event_roles_cannot_share_a_signing_key(self):
        (self.root / "node-1.key").write_bytes(KEYS["client"])
        self.invoke("node")
        self.invoke(code=2)
        self.assertFalse((self.root / "output/agent.json").exists())

    def test_valid_signature_cannot_rebind_a_pending_group_source(self):
        import hmac
        from workers.evidence import encode
        self.invoke("node")
        self.invoke()
        for role in KEYS:
            with Recorder(self.root / role, role, role + "1", "b", BINDING, KEYS[role], bytes(32)) as src:
                start = self.start + 30
                src.export(self.root / "sealed", start, start+1, start+1, empty=True)
        path = self.root / "sealed" / f"{start}-client1.json"
        data = json.loads(path.read_bytes())
        data.pop("signature")
        data["first"] += 1
        data["signature"] = hmac.digest(KEYS["client"], encode(data), "sha256").hex()
        path.write_bytes(encode(data))
        self.invoke(code=2)
        self.assertFalse((self.root / "output/agent.json").exists())

    def test_revision_bound_scrape_rejects_unattested_or_reloaded_engine(self):
        self.invoke("node")
        self.config["engines"][0]["runtime"] = dict(version="v1", revision=2, tokenizerDigest="sha256:" + "a"*64,
                                                   templateDigest="sha256:" + "b"*64)
        self.invoke(code=2)
        self.server.identity = {"X-Model-Version": "v1", "X-Deployment-Revision": "2",
                                "X-Tokenizer-Digest": "sha256:" + "a"*64, "X-Chat-Template-Digest": "sha256:" + "b"*64}
        self.invoke()
        self.server.identity["X-Deployment-Revision"] = "3"
        self.invoke(code=2)
        self.assertFalse((self.root / "output/agent.json").exists())

    def test_insecure_origins_missing_node_and_forged_measurements_fail_closed(self):
        self.assertEqual(self.invoke(code=2)["status"], "UNKNOWN")
        self.invoke("node")
        base = self.config["engines"][0]["endpoint"]
        for url in [base.replace("https", "http"), base + "/path", base.replace("https://", "https://user@")]:
            self.config["engines"][0]["endpoint"] = url
            self.invoke(code=2)
        self.config["engines"][0]["endpoint"] = base
        report = self.root / "nodes/node-1.json"
        report.write_text(report.read_text().replace("GPU-b", "GPU-c"))
        self.invoke(code=2)
        self.assertEqual(list((self.root / "inbox").iterdir()), [])

    def test_backpressure_preserves_next_sequence_and_skips_no_window(self):
        self.invoke("node")
        path = next((self.root / "sealed").glob("*-client1.json"))
        data = path.read_bytes()
        path.unlink()
        self.invoke(code=2)
        path.write_bytes(data)
        self.invoke()
        self.assertEqual(len(list((self.root / "inbox").glob("*.json"))), 1)

    def test_fast_samples_update_between_full_bridge_windows(self):
        self.invoke("node")
        d = tempfile.TemporaryDirectory()
        self.addCleanup(d.cleanup)
        other = Path(d.name)
        (other / "sealed").mkdir()
        self.config["firstStart"] = self.start
        self.config["bridgeSeconds"] = 30
        root = self.root
        self.root = other
        self.events(self.start, 5)
        self.root = root
        (root / "sealed").rename(root / "long")
        (other / "sealed").rename(root / "sealed")
        self.invoke()
        self.assertEqual(list((root / "inbox").glob("*.json")), [])
        (root / "sealed").rename(other / "sealed")
        self.root = other
        for i in range(1, 6):
            self.events(self.start + i*5, 5)
        self.root = root
        (other / "sealed").rename(root / "sealed")
        self.invoke()
        self.assertEqual(json.loads((root / "output/sample.json").read_text())["At"], self.start + 25)
        path, = (root / "inbox").glob("*.json")
        batch = json.loads(path.read_bytes())
        self.assertEqual(batch["end"]-batch["start"], 30)

    def test_reused_heartbeat_timestamp_does_not_overwrite_prior_sample(self):
        self.invoke("node")
        self.invoke()
        previous = (self.root / "output/sample.json").read_bytes()
        self.server.metrics = VLLM.replace("0.835", "0.91")
        self.invoke()
        self.assertEqual((self.root / "output/sample.json").read_bytes(), previous)

    def test_mig_cli_uses_file_instead_of_prometheus_and_blocks_stale_claim(self):
        from workers.evidence import encode
        import hmac
        uid = "node-1"
        key = b"m"*32
        node = dict(NODE, mig=dict(generation=4, allocatable={"1g.10gb": 1},
                                  slots=[dict(UUID="MIG-x", Parent="GPU-a", MIG="1g.10gb")]))
        (self.root / "node.json").write_bytes(encode(dict(cluster="east", pool="p", node=node)))
        (self.root / (uid + ".mig.key")).write_bytes(key)
        self.config["nodes"] = [node]
        listing = "GPU 0: NVIDIA A100 (UUID: GPU-a)\n MIG 1g.10gb Device 0: (UUID: MIG-x)\nGPU 1: NVIDIA A100 (UUID: GPU-b)\n"
        raw = GPU.replace("25, Disabled, Disabled", "[N/A], Enabled, Enabled")
        self.exe.write_text("#!/bin/sh\ncase \"$1\" in\n--query-gpu=*) cat <<'IN'\n" + raw +
                            "IN\n;;\ntopo) cat <<'IN'\n" + TOPO + "IN\n;;\n-L) cat <<'IN'\n" + listing + "IN\n;;\nesac\n")
        proof = dict(At=int(time.time())-1, uid=uid, generation=4, parents={"GPU-a": 32}, devices=[
                     dict(UUID="MIG-x", Parent="GPU-a", MIG="1g.10gb", MemoryMiB=10000,
                          UsedMiB=1024, Util=25, Healthy=True)])
        def publish():
            (self.root / "proof.json").write_bytes(encode(dict(proof, signature=hmac.digest(key, encode(proof), "sha256").hex())))
        publish()
        self.invoke("node")
        self.invoke()
        self.assertEqual(json.loads((self.root / "output/annotations.json").read_bytes())[uid]["Devices"][2]["Parent"], "GPU-a")
        self.assertEqual(json.loads((self.root / "output/sample.json").read_bytes())["GPUs"], 2)
        self.assertEqual((self.root / "output/infershift.prom").read_bytes(), b"")
        direct = json.loads((self.root / "output/agent.json").read_bytes())
        self.assertEqual(direct["Nodes"][uid]["Devices"][2]["MIG"], "1g.10gb")
        proof["At"] -= 100
        publish()
        self.invoke("node", code=2)
        self.assertFalse((self.root / "nodes/node-1.json").exists())
