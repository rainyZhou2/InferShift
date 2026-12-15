import base64
import hashlib
import json
import os
import shutil
import socket
import ssl
import sys
import subprocess
import tempfile
import time
import unittest
from pathlib import Path
from urllib.error import HTTPError, URLError
from urllib.request import HTTPSHandler, ProxyHandler, Request, build_opener

import jsonschema
import yaml

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT))
from workers.bridge import Outbox, Transport, cycle
from test_bridge import batch

API = yaml.safe_load((ROOT / "contracts/openapi.yaml").read_text())


def encode(raw):
    return base64.urlsafe_b64encode(raw).rstrip(b"=").decode()


def packed(obj):
    return json.dumps(obj, separators=(",", ":"), sort_keys=True).encode()


def address():
    with socket.socket() as sock:
        sock.bind(("127.0.0.1", 0))
        return "127.0.0.1:" + str(sock.getsockname()[1])


class Integration(unittest.TestCase):
    def ssl_command(self, *args):
        return subprocess.run(["openssl", *args], cwd=self.root, check=True,
                              capture_output=True).stdout

    def issue(self, name):
        path = self.root / name
        path.mkdir()
        self.ssl_command("req", "-new", "-newkey", "rsa:2048", "-nodes", "-subj",
                         "/CN=" + name, "-keyout", path / "tls.key", "-out", path / "cert.csr")
        (path / "ext").write_text("subjectAltName=IP:127.0.0.1,URI:spiffe://local/" + name)
        self.ssl_command("x509", "-req", "-in", path / "cert.csr", "-CA", "ca.crt",
                         "-CAkey", "ca.key", "-CAcreateserial", "-days", "1", "-extfile",
                         path / "ext", "-out", path / "tls.crt")
        shutil.copy(self.root / "ca.crt", path / "ca.crt")
        context = ssl.create_default_context(cafile=path / "ca.crt")
        context.load_cert_chain(path / "tls.crt", path / "tls.key")
        return build_opener(ProxyHandler({}), HTTPSHandler(context=context))

    def token(self, role):
        now = int(time.time())
        body = dict(iss="test", aud="infershift", iat=now, exp=now + 120, tenant="team",
                    scope="chat-prod", sub=role, role=role, cnf={"x5t#S256": self.thumbprint})
        data = encode(packed({"alg": "EdDSA"})) + "." + encode(packed(body))
        (self.root / "payload").write_text(data)
        signed = self.ssl_command("pkeyutl", "-sign", "-inkey", "identity.key", "-rawin",
                                  "-in", "payload")
        return data + "." + encode(signed)

    def start(self, *args):
        process = subprocess.Popen(args, cwd=self.root, env={k: v for k, v in os.environ.items()
                                                            if not k.startswith("ETCD_")})
        def finish():
            process.terminate()
            try:
                process.wait(timeout=5)
            except subprocess.TimeoutExpired:
                process.kill()
                process.wait()
        self.addCleanup(finish)
        return process

    def wait(self, fn):
        until = time.monotonic() + 20
        while time.monotonic() < until:
            try:
                if fn():
                    return
            except (URLError, ConnectionError) as exc:
                if isinstance(getattr(exc, "reason", None), ssl.SSLError):
                    raise
            time.sleep(0.2)
        self.fail("timeout waiting for transition")

    def database(self, name):
        ep, peer = "https://" + address(), "http://" + address()
        self.start(os.environ["ETCD_BIN"], "--name", name, "--data-dir", self.root / (name + ".data"),
                   "--listen-client-urls", ep, "--advertise-client-urls", ep,
                   "--listen-peer-urls", peer, "--initial-advertise-peer-urls", peer,
                   "--initial-cluster", name + "=" + peer, "--cert-file", "etcd/tls.crt",
                   "--key-file", "etcd/tls.key", "--trusted-ca-file", "ca.crt",
                   "--client-cert-auth", "--log-level", "fatal")
        self.wait(lambda: self.client.open(ep + "/health", timeout=1).status == 200)
        return ep

    def setUp(self):
        self.root = Path(self.enterContext(tempfile.TemporaryDirectory()))
        self.binary = Path(os.environ["INFERSHIFT_BIN"]).resolve()
        self.ssl_command("req", "-x509", "-newkey", "rsa:2048", "-nodes", "-days", "1",
                         "-subj", "/CN=Local", "-addext", "keyUsage=critical,keyCertSign,cRLSign", "-keyout", "ca.key", "-out", "ca.crt")
        self.issue("etcd")
        self.issue("service")
        self.issue("reconciler")
        self.client = self.issue("ingress")
        cert = self.ssl_command("x509", "-in", "ingress/tls.crt", "-outform", "DER")
        self.thumbprint = encode(hashlib.sha256(cert).digest())
        for name in ["identity", "issuer"]:
            self.ssl_command("genpkey", "-algorithm", "ed25519", "-out", name + ".key")
            self.ssl_command("pkey", "-in", name + ".key", "-pubout", "-out", name + ".pub")
        db, region = self.database("control"), self.database("region")
        gateways = {key: "https://" + address() for key in ("gw-b", "gw-c")}
        base = dict(Endpoints=[db], Guarded=True, Trust=1, Rate=40, ClockErrorMS=100,
                    Issuer="issuer", KeyID="current", TokenIssuer="test", Audience="",
                    ReconcilerURI="spiffe://local/reconciler", ControllerURI="spiffe://local/service", IngressURI="spiffe://local/ingress",
                    Gateways=gateways, Routes={})
        if getattr(self, "directory_admin", False):
            base["DirectoryOwners"] = {"team": "chat-prod/operator"}
        isolated = getattr(self, "isolated_issuer", False)
        if isolated:
            base.update(SignerURL="https://" + address(), SignerURI="spiffe://local/signer",
                        ControllerURI="spiffe://local/dispatcher")
            for role, key in [("signer", "issuer.key"), ("dispatcher", "issuer.pub")]:
                self.issue(role)
                dest = self.root / (role + "-mount")
                shutil.copytree(self.root / role, dest / "service")
                shutil.copytree(self.root / "etcd", dest / "etcd")
                shutil.copy2(self.root / key, dest / key)
            (self.root / "issuer.key").unlink()
        (self.root / "control.json").write_bytes(packed(base))
        self.urls = {}
        self.services = {}
        for role in ["api", "planner"] + (["signer"] if isolated else []) + ["dispatcher", "gw-b", "gw-c"]:
            mode, cfg, url = role, "control.json", "https://" + address()
            if role == "signer":
                url = base["SignerURL"]
            credentials = role + "-mount" if isolated and role in ("signer", "dispatcher") else "."
            if role in gateways:
                mode, cfg, url = "gateway", role + ".json", gateways[role]
                routes = {role + "/chat-" + role[-1] + "/chat":
                          dict(Scope="chat-prod", Config="config-1", MaxRPS=200, MaxInFlight=1000, RequireProof=True)}
                (self.root / cfg).write_bytes(packed(dict(base, Audience=role, Routes=routes,
                                                          Endpoints=[region])))
            self.urls[role] = url
            web = ROOT / "web" / "dist"
            flags = ["-web", web] if role == "api" and (web / "index.html").exists() else []
            self.services[role] = self.start(
                self.binary, "-mode", mode, "-config", cfg, "-credentials", credentials,
                "-listen", url.removeprefix("https://"), *flags)
            self.wait(lambda: self.client.open(url + "/readyz", timeout=2).status == 200)

            if mode in ("planner", "gateway"):
                self.wait(lambda: self.collector_ready(url))

    def collector_ready(self, url):
        with self.client.open(url + "/metrics", timeout=2) as reply:
            metrics = dict(line.split() for line in reply.read().decode().splitlines()
                           if line.startswith("infershift_blob_gc_"))
        return (int(metrics["infershift_blob_gc_sweeps_total"]) > 0
                and int(metrics["infershift_blob_gc_last_success_seconds"]) > 0
                and int(metrics["infershift_blob_gc_errors_total"]) == 0)

    def call(self, path, body=None, role="sre", code=200, version=None, svc="api", *, connection=None):
        headers = {"Content-Type": "application/json"}
        if role:
            headers["Authorization"] = "Bearer " + self.token(role)
        if body and ("requestId" in body or "RequestID" in body):
            headers["Idempotency-Key"] = body.get("requestId", body.get("RequestID"))
        if version:
            headers["If-Match"] = version
        contract = API["paths"].get(path, {}).get("post" if body else "get")
        if contract and body:
            self.validate_contract(contract["requestBody"], body)
        req = Request(self.urls[svc] + path, packed(body) if body else None, headers)
        try:
            if connection is None:
                res = self.client.open(req, timeout=6)
            else:
                connection.request(req.get_method(), req.selector, req.data, dict(req.header_items()))
                res = connection.getresponse()
        except HTTPError as exc:
            res = exc
        with res:
            data = json.loads(res.read() or b"{}")
            self.assertEqual(res.status, code, (path, data))
            if contract:
                self.validate_contract(contract["responses"].get(str(code), contract["responses"]["default"]), data)
            if code >= 400:
                self.schema("error", data)
            if code == 202 and path != "/v1/insights/drills":
                self.schema("operation", data)
            return data, res.headers

    def validate_contract(self, contract, data):
        spec = contract["content"]["application/json"]["schema"]
        schema = dict(spec, components=API["components"])
        jsonschema.Draft202012Validator(schema).validate(data)

    def schema(self, name, data):
        schema = json.loads((ROOT / "contracts" / (name + ".schema.json")).read_text())
        jsonschema.validate(data, schema, format_checker=jsonschema.FormatChecker())

    def console(self, manifest):
        if (ROOT / "web/dist/index.html").exists():
            with self.client.open(self.urls["api"] + "/", timeout=3) as page:
                self.assertIn("frame-ancestors 'none'", page.headers["Content-Security-Policy"])
                self.assertIn(b"infershift", page.read().lower())
        self.call("/v1/console", role=None, code=401)
        current = self.call("/v1/console", role="auditor")[0]
        self.assertEqual(current["Environment"], "control")
        self.assertEqual(current["Catalog"]["Manifest"], manifest)
        self.assertEqual(current["Clusters"], [])
        config = dict(ID="east", Name="东区", Region="cn-east", Pool="chat-b", Engine="vllm",
                      Source="observer", LatE3=120000, LonE3=300000)
        rules = dict(Util=90, KV=90, TTFT=1000, TPOT=60)
        cmd = dict(RequestID="register", Action="REGISTER", AlarmID="", Version=0, Config=config, Rules=rules)
        self.call("/v1/clusters", cmd, "auditor", 403, '"0"')
        self.call("/v1/clusters", cmd, "operator", 412, '"1"')
        registered = self.call("/v1/clusters", cmd, "operator", 200, '"0"')[0]
        self.assertEqual(registered["Version"], 1)
        self.assertEqual(self.call("/v1/clusters", cmd, "operator", 200, '"0"')[0], registered)
        sample = dict(At=int(time.time()), GPUs=8, Util=93, KV=50, RPS=10, TTFT=300, TPOT=25,
                      Active=1, Healthy=True, Drained=False, Peers=[])
        report = dict(RequestID="sample", ID="east", Version=1, Sample=sample)
        self.call("/v1/telemetry", report, "operator", 403, '"1"')
        observed = self.call("/v1/telemetry", report, "observer", 200, '"1"')[0]
        activate = dict(cmd, RequestID="activate", Action="ACTIVATE", Version=1)
        self.call("/v1/clusters", activate, "operator", 200, '"1"')
        self.assertEqual(self.call("/v1/telemetry", report, "observer", 200, '"1"')[0], observed)
        self.call("/v1/telemetry", dict(report, RequestID="old-sample"), "observer", 412, '"1"')
        self.call("/v1/telemetry", dict(report, Sample=dict(sample, RPS=9)), "observer", 409, '"1"')
        cluster = self.call("/v1/console")[0]["Clusters"][0]
        self.assertEqual(cluster["State"], "ACTIVE")
        self.assertEqual(cluster["Alarms"][0]["Kind"], "GPU")
        other = dict(config, ID="south", Pool="chat-c")
        self.call("/v1/clusters", dict(cmd, RequestID="register-c", Config=other), "operator", 200, '"0"')
        credentials = self.root / "ingress"
        (credentials / "token").write_text(self.token("observer"))
        command = [sys.executable, ROOT / "tools/report_cluster.py", "--api", self.urls["api"],
                   "--credentials", credentials, "--cluster", "south", "--version", "1"]
        south = dict(sample, At=int(time.time()))
        for _ in range(2):
            result = subprocess.run(command, input=packed(south), capture_output=True)
            self.assertEqual(result.returncode, 0, result.stdout)
            self.assertTrue(json.loads(result.stdout)["accepted"])
        self.call("/v1/clusters", dict(activate, RequestID="activate-c", Config=other), "operator", 200, '"1"')
        run = dict(RequestID="run", Snapshot=manifest["Snapshot"], Class="chat", Failure="power-c",
                   RPS=20, Seconds=5, FailureSec=2, DownSec=1, DeadlineMS=9000, Retries=1, Seed=42, Trace=[])
        self.call("/v1/simulations", run, "observer", 403)
        result = self.call("/v1/simulations", run)[0]
        self.assertEqual(result["Predicted"]["Logical"], 100)
        self.assertEqual(result, self.call("/v1/simulations", run)[0])
        self.call("/v1/simulations", dict(run, Seed=11), code=409)

    def platform(self):
        req = Request(self.urls["api"] + "/v1/stream",
                      headers={"Authorization": "Bearer " + self.token("auditor")})
        with self.client.open(req, timeout=4) as response:
            self.assertTrue(response.readline().startswith(b"id: "))
            self.assertEqual(response.readline().strip(), b"event: refresh")
        profile = self.call("/v1/access", role="operator")[0]["Profile"]
        profile["Quota"]["RPS"] = 5000
        change = dict(RequestID="quota", Profile=profile)
        self.call("/v1/access", change, "auditor", 403, '"0"')
        self.call("/v1/access", change, "operator", 200, '"0"')
        self.call("/v1/access", change, "operator", 200, '"0"')
        self.call("/v1/access", dict(change, RequestID="stale"), "operator", 412, '"0"')
        recipe = dict(ID="review", Name="review", Target="east", Trigger="MANUAL", Signal="",
                      Plan="", Version=0, EverySec=0, Enabled=True,
                      Steps=[dict(Kind="CHECK", When="ALWAYS", DelaySec=0)])
        self.call("/v1/workflows", dict(Action="SAVE", Recipe=recipe, RequestID="save"),
                  "operator", 200, '"0"')
        run = dict(Action="START", RequestID="start", ID="review", Version=1)
        expected = self.call("/v1/workflows", run, "operator", 200, '"1"')[0]
        self.assertEqual(expected, self.call("/v1/workflows", run, "operator", 200, '"1"')[0])
        self.wait(lambda: self.call("/v1/workflows")[0]["Runs"][0]["State"] == "DONE")
        self.assertEqual(len(self.call("/v1/workflows")[0]["Runs"]), 1)
        self.assertTrue(self.call("/v1/activity?q=quota", role="auditor")[0]["Rows"])
        self.call("/v1/activity", role="observer", code=403)
        output = self.root / "snapshot.db"
        digest = subprocess.check_output([self.binary, "-mode", "backup", "-config", "control.json",
                                          "-credentials", ".", "-output", output], cwd=self.root)
        data = output.read_bytes()
        self.assertEqual(hashlib.sha256(data[:-32]).digest(), data[-32:])
        self.assertEqual(digest.strip().decode(), "sha256:" + data[-32:].hex())
        validation = subprocess.check_output([sys.executable, ROOT / "tools/restore.py", output,
                                              "--digest", digest.strip().decode()])
        self.assertIn(b"verified bytes", validation)
        if shutil.which("etcdutl"):
            def status(path):
                return json.loads(subprocess.check_output(
                    ["etcdutl", "snapshot", "status", path, "--write-out=json"], timeout=60))
            initial = status(output)
            target = self.root / "isolated"
            subprocess.run([sys.executable, ROOT / "tools/restore.py", output,
                            "--digest", digest.strip().decode(), "--revision", str(initial["revision"]),
                            "--stage", target], check=True, timeout=120)
            restored = status(target / "member/snap/db")
            self.assertGreater(initial["totalKey"], 0)
            self.assertEqual(restored["revision"], initial["revision"])
            self.assertEqual(restored["totalKey"], initial["totalKey"])

    def bridge(self, name, value, gateway=False):
        folder = self.root / ("reconciler" if gateway else "ingress")
        destination = self.urls[name]
        inbox = self.root / ("batches-" + name)
        inbox.mkdir(exist_ok=True)
        file = inbox / (str(value["watermark"]) + ".json")
        file.write_bytes(packed(value))
        outbox = Outbox(self.root / ("outbox-" + name))
        self.addCleanup(outbox.db.close)
        sender = Transport(destination, folder, gateway)
        secret = hashlib.sha256(name.encode()).digest()
        for _ in range(2):
            self.assertEqual(cycle(inbox, outbox, secret, sender), 0)

    def verify_windows(self, decision):
        for i in range(3):
            path = "/v1/plans/" + decision["planId"] + "/requirements"
            expected = self.call(path, role="observer")[0]
            end = expected["NextEnd"]
            while time.time() < end:
                time.sleep(min(10, max(0, end - time.time())))
                at = int(time.time())
                for cluster in ("east", "south"):
                    sample = dict(At=at, GPUs=8, Util=62, KV=50, RPS=10, TTFT=300, TPOT=25,
                                  Active=1, Healthy=True, Drained=False, Peers=[])
                    self.call("/v1/telemetry", dict(RequestID=f"{cluster}-{at}", ID=cluster,
                              Version=2, Sample=sample), "observer", 200, '"2"')
            value = batch()
            value.update(plan=decision["planId"], start=end-30, end=end, watermark=end, outputs=["plan"])
            streams = []
            for n, route in enumerate(expected["Groups"]):
                part = batch()["streams"][0]
                part["route"], part["target"] = route, "pod-" + str(n)
                part["sources"][0] = ["source-" + str(n), "boot", i*4+1, i*4+4]
                for row in part["events"]:
                    row.update(source="source-" + str(n), logical=f"r-{i}-{n}", seq=row["seq"]+i*4)
                    if "work" in row:
                        row["work"] = f"w-{i}-{n}"
                    for key in ("timeMs", "deadlineMs", "firstMs", "lastMs"):
                        if key in row:
                            row[key] += (end - 31) * 1000
                streams.append(part)
            value["streams"] = streams
            self.bridge("api", value)
            state = self.call("/v1/decisions/" + decision["requestId"])[1]["Plan-State"]
            self.assertEqual(state, "COMMITTED" if i == 2 else "VERIFYING")

    def test_edge(self):
        from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
        from threading import Event, Thread

        closed, calls = Event(), []
        plan = "sha256:" + "a" * 64
        class Endpoint(BaseHTTPRequestHandler):
            def log_message(self, *_):
                pass

            def reply(self, code, data):
                self.send_response(code)
                self.send_header("Content-Length", str(len(data)))
                self.send_header("Content-Type", "application/json")
                self.end_headers()
                self.wfile.write(data)

            def do_GET(self):
                if (closed.is_set() or self.path != "/v1/upstream/gw-b"
                        or self.headers.get("Authorization") != "Bearer local-projection"
                        or ("URI", "spiffe://local/control") not in self.connection.getpeercert()["subjectAltName"]):
                    self.reply(403, b"{}")
                    return
                now = int(time.time())
                self.reply(200, packed(dict(Domain="team/chat-prod/", PlanID="sample",
                    Plan=plan, Group=plan, At=now, Until=now+7,
                    Limits=[dict(pool="pool", ingress="gw-b", trafficClass="chat", incrementRps=2,
                                 burstRequests=0, maxInFlight=4, retryRps=0, bottleneck="LINK")])))

            def do_POST(self):
                self.rfile.read(int(self.headers["Content-Length"]))
                calls.append(dict(self.headers.items()))
                if (self.headers.get("Authorization") or self.headers.get("X-InferShift-Plan") != plan
                        or ("URI", "spiffe://local/regional") not in self.connection.getpeercert()["subjectAltName"]):
                    self.reply(403, b"{}")
                    return
                self.reply(200, b'{"accepted":true}')

        def endpoint():
            server = ThreadingHTTPServer(("127.0.0.1", 0), Endpoint)
            self.addCleanup(server.server_close)
            context = ssl.SSLContext(ssl.PROTOCOL_TLS_SERVER)
            context.load_cert_chain(self.root / "service/tls.crt", self.root / "service/tls.key")
            context.load_verify_locations(self.root / "ca.crt")
            context.verify_mode = ssl.CERT_REQUIRED
            server.socket = context.wrap_socket(server.socket, server_side=True)
            thread = Thread(target=server.serve_forever)
            thread.start()
            self.addCleanup(thread.join)
            self.addCleanup(server.shutdown)
            return "https://127.0.0.1:" + str(server.server_port)

        self.issue("control")
        self.issue("regional")
        (self.root / "control/token").write_text("local-projection")
        key = "test-" + "a" * 40
        cfg = json.loads((self.root / "control.json").read_bytes())
        cfg["Edge"] = dict(Domain="team/chat-prod/", Class="chat", Anchor="gw-b", Slots=4,
                           Control=endpoint(), Sites={"gw-b": endpoint()}, AuditURI="spiffe://local/audit",
                           Clients={"spiffe://local/ingress": dict(ID="paid", RPS=2, Daily=1,
                                    KeyDigest="sha256:" + hashlib.sha256(key.encode()).hexdigest())})
        (self.root / "edge.json").write_bytes(packed(cfg))
        url = "https://" + address()
        edge = self.start(self.binary, "-mode", "edge", "-config", "edge.json", "-credentials", ".",
                          "-listen", url.removeprefix("https://"))
        self.wait(lambda: edge.poll() is None and self.client.open(url + "/readyz", timeout=2).status == 200)
        self.wait(lambda: self.collector_ready(url))

        def send(expected, identity, secret=key):
            headers = {"Content-Type": "application/json", "Idempotency-Key": identity,
                       "X-InferShift-Session": "opaque-1", "Authorization": "Bearer " + secret}
            try:
                reply = self.client.open(Request(url + "/v1/chat/completions", b"{}", headers), timeout=3)
            except HTTPError as exc:
                reply = exc
            with reply:
                self.assertEqual(reply.status, expected)
                return json.loads(reply.read())
        send(401, "first", "wrong")
        self.assertTrue(send(200, "first")["accepted"])
        self.assertEqual(send(202, "first")["Status"], "FORWARDED")
        send(429, "second")
        self.assertEqual(len(calls), 1)
        self.assertNotEqual(calls[0]["Idempotency-Key"], "first")
        request = Request(url + "/v1/subscription", headers={"Authorization": "Bearer " + key})
        with self.client.open(request, timeout=3) as res:
            self.assertEqual(json.load(res)["Used"], 1)
        closed.set()
        def not_ready():
            try:
                self.client.open(url + "/readyz", timeout=2).close()
                return False
            except HTTPError as exc:
                return exc.code == 503
        self.wait(not_ready)
        send(503, "third")
        request = Request(url + "/v1/requests/first", headers={"Authorization": "Bearer " + key})
        with self.client.open(request, timeout=3) as res:
            audit = json.load(res)
            expected = hashlib.sha256(packed("requests/team/chat-prod/paid/first")).hexdigest()[:48]
            self.assertEqual(audit["RegionalID"], expected)
            self.assertEqual(audit["RegionalID"], calls[0]["Idempotency-Key"])
            self.assertEqual(audit["Status"], "FORWARDED")
            self.assertNotIn("Hash", audit)


    def test_guarded(self):
        self.exercise_guarded()

    def exercise_guarded(self, *, lose_signer=False):
        source = ROOT / "examples/control"
        bundle = json.loads((source / "bundle.json").read_text())
        now = int(time.time())
        bundle["Snapshot"]["AsOf"] = now
        bundle["Snapshot"]["Pools"][0]["Prefix"]["chat"][0]["Until"] = now + 600
        bundle["Calibration"]["Until"] = now + 600
        bundle["Policy"].update(Guarded=True, MinSamples=1, Observer="observer", AllowStatic=True)
        (self.root / "input.json").write_bytes(packed(bundle))
        result = subprocess.check_output([self.binary, "-mode", "publish", "-config", "control.json",
                                          "-credentials", ".", "-bundle", "input.json"], cwd=self.root)
        manifest = json.loads(result)
        self.console(manifest)
        self.platform()
        req = json.loads((source / "evaluation.json").read_text())
        req.update(mode="Guarded", snapshot=manifest["Snapshot"], policy=manifest["Policy"],
                   calibration=manifest["Calibration"])
        self.call("/v1/evaluations", req, role=None, code=401)
        self.call("/v1/evaluations", req, role="auditor", code=403)
        op, headers = self.call("/v1/evaluations", req, code=202)
        self.assertEqual(op, self.call("/v1/evaluations", req, code=202)[0])
        self.call("/v1/evaluations", dict(req, seed=99), code=409)
        self.wait(lambda: self.call(headers["Location"])[0]["state"] == "PROPOSED")
        get = "/v1/decisions/" + req["requestId"]
        decision, response = self.call(get)
        self.schema("decision", decision)
        proof, _ = self.call("/v1/evidence/" + decision["proof"])
        self.assertEqual("sha256:" + hashlib.sha256(packed(proof)).hexdigest(), decision["proof"])
        digest = response["Plan-Digest"]
        self.assertEqual("sha256:" + hashlib.sha256(packed(decision)).hexdigest(), digest)
        path = "/v1/plans/" + decision["planId"] + "/transitions"

        def transition(action, role):
            data = dict(requestId=action.lower(), step=0, evidence=decision["proof"],
                        planDigest=digest, action=action)
            if action == "APPROVE":
                self.call(path, data, role, 412, '"1"')
            return self.call(path, data, role, 202, self.call(get)[1]["ETag"])[1]["Location"]

        transition("APPROVE", "approver")
        transition("RESERVE", "executor")
        if lose_signer:
            proc = self.services["signer"]
            proc.terminate()
            self.assertEqual(proc.wait(timeout=10), 0)
        apply = transition("APPLY", "executor")
        if lose_signer:
            self.wait(lambda: self.call(apply)[0]["state"] == "HOLD")
            view = self.call("/v1/plans/" + decision["planId"] + "/execution", role="auditor")[0]
            self.assertTrue(view["Reserved"] and view["Entries"])
            self.assertFalse(view.get("Group"))
            self.assertTrue(all(not row.get("Observed") for row in view["Entries"]))
            self.assertFalse((self.root / "dispatcher-mount/issuer.key").exists())
            self.assertIsNone(self.services["dispatcher"].poll())
            return
        self.wait(lambda: self.call(apply)[0]["state"] == "VERIFYING")
        self.verify_windows(decision)
        event = dict(Pool="chat-b", Class="chat", Plan=digest, RequestID="req-1", Action="START")
        self.call("/internal/events", event, None, 204, svc="gw-b")
        execution = "/v1/plans/" + decision["planId"] + "/execution"
        self.wait(lambda: any(row.get("Observed", {}).get("Accepted") == 1 for row in
                              self.call(execution, role="auditor")[0]["Entries"]))
        confirmed = self.call(execution, role="auditor")[0]
        self.assertTrue(confirmed["Group"])
        self.assertEqual(confirmed["IssuanceAudit"]["Action"], "authorize")
        self.assertEqual(confirmed["IssuanceAudit"]["Plan"], decision["planId"])
        self.assertRegex(confirmed["IssuanceAudit"]["Evidence"], r"^sha256:[0-9a-f]{64}$")
        self.assertTrue(all(row["Status"] == "LEASED" for row in confirmed["Entries"]))
        revoke = transition("REVOKE", "executor")
        for site in ("b", "c"):
            name = "gw-" + site
            route = name + "/chat-" + site + "/chat"
            client = Transport(self.urls[name], self.root / "reconciler", True)
            def pending():
                try:
                    data = client("/internal/pending", {"Route": route})
                    return time.time() >= data["Since"] + 2
                except ValueError:
                    return False
            self.wait(pending)
            data = client("/internal/pending", {"Route": route})
            self.assertEqual(data["Tickets"], ["req-1"] if site == "b" else [])
            proof = dict(kind="drain", route=route, plan=digest, grant=data["GrantID"],
                         watermark=int(time.time()), queued=0, retrying=0, inFlight=0, kv=0,
                         executions=[dict(id=t, terminal=True, released=True) for t in data["Tickets"]])
            self.bridge(name, proof, True)
        self.wait(lambda: self.call(revoke)[0]["state"] == "REVOKED")
        self.call("/internal/events", event, None, 409, svc="gw-b")
        receipts = self.call(execution, role="auditor")[0]
        self.assertFalse(receipts["Reserved"])
        self.assertTrue(all(row["Status"] == "DRAINED" for row in receipts["Entries"]))
        self.assertEqual(sum(row["Observed"].get("Settled", 0) for row in receipts["Entries"]), 1)
        history = path.replace("/transitions", "/audit")
        events, headers = self.call(history, role="auditor")
        self.assertEqual(events[-1]["State"], "REVOKED")
        self.assertEqual(self.call(history + "?after=" + str(len(events)), role="auditor")[0], [])
        self.call(history, role="automation", code=403)


if __name__ == "__main__":
    unittest.main()
