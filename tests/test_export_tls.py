import copy
import hashlib
import json
from pathlib import Path
import shutil
import subprocess
import sys
import tempfile
import unittest
from urllib.parse import parse_qs, urlsplit

from test_site_pipeline import Engine, local_tls
from test_exports import ACTIVITY, CONFIG, HISTORY, KEY
from workers.evidence import encode


class Targets(Engine):
    def reply(self, content=b"", code=200):
        self.send_response(code)
        self.send_header("Content-Length", str(len(content)))
        self.end_headers()
        self.wfile.write(content)

    def do_GET(self):
        if self.path.startswith("/archive/east/ai/"):
            self.reply(self.server.store[self.path])
            return
        if self.headers.get("Authorization") != "Bearer read-only":
            self.reply(code=401)
        elif self.path == "/v1/console":
            self.reply(encode(dict(User=dict(Tenant=self.server.tenant, Scope="ai", Role="auditor"), Environment="control")))
        elif self.path == "/v1/activity":
            self.reply(encode(dict(Rows=[ACTIVITY], Next="")))
        elif self.path == "/v1/insights/history?cluster=east&hours=1":
            self.reply(encode(HISTORY))
        else:
            self.reply(code=404)

    def do_PUT(self):
        data = self.rfile.read(int(self.headers["Content-Length"]))
        if (self.headers.get("If-None-Match") != "*" or not self.headers.get("Authorization", "").startswith("AWS4-HMAC-SHA256")
            or self.headers.get("x-amz-content-sha256") != hashlib.sha256(data).hexdigest()):
            self.reply(code=401)
        elif self.path in self.server.store:
            self.reply(code=412)
        else:
            self.server.store[self.path] = data
            self.reply()

    def do_POST(self):
        data = self.rfile.read(int(self.headers["Content-Length"]))
        if self.path.startswith("/?"):
            query = parse_qs(urlsplit(self.path).query)
            if (self.headers.get("X-ClickHouse-User") != "writer" or self.headers.get("X-ClickHouse-Key") != "local-only"
                or query["wait_end_of_query"] != ["1"] or query["query"] != ["INSERT INTO metrics.infershift FORMAT JSONEachRow"]):
                self.reply(code=403)
                return
            self.server.db.extend(json.loads(row) for row in data.splitlines())
            self.reply(b"Code: 1 exception" if self.server.partial else b"")
        elif self.path == "/topics/site-audit":
            if self.headers.get("Authorization") != "Bearer queue-token" or self.headers["Content-Type"] != "application/vnd.kafka.json.v2+json":
                self.reply(code=403)
                return
            rows = json.loads(data)["records"]
            self.server.topic.extend(rows)
            offsets = [dict(partition=1, offset=i) for i in range(len(rows))]
            if self.server.partial:
                offsets[0]["error_code"] = 404
            self.reply(encode(dict(offsets=offsets)))
        else:
            self.reply(code=404)


class External(unittest.TestCase):
    def setUp(self):
        d = tempfile.TemporaryDirectory()
        self.addCleanup(d.cleanup)
        root = self.root = Path(d.name)
        self.server, thread = local_tls(root, Targets)
        self.addCleanup(thread.join, 3)
        self.addCleanup(self.server.server_close)
        self.addCleanup(self.server.shutdown)
        self.server.db = []
        self.server.topic = []
        self.server.partial = False
        self.server.store = {}
        self.server.tenant = "east"
        url = f"https://127.0.0.1:{self.server.server_port}"
        self.config = copy.deepcopy(CONFIG)
        self.config["control"] = dict(endpoint=url, hours=1, clusters=["east"], activity=True)
        for target in self.config["targets"].values():
            target["endpoint"] = url
        (root / "config.json").write_bytes(encode(self.config))
        (root / "export.key").write_bytes(KEY)
        for name in ("s3", "clickhouse", "kafka", "control"):
            (root / name).mkdir()
            shutil.copy(root / "ca.crt", root / name / "ca.crt")
        shutil.copy(root / "ca.crt", root / "control/tls.crt")
        shutil.copy(root / "server.key", root / "control/tls.key")
        for path, value in [("control/token", "read-only"), ("s3/access", "LOCALONLY"), ("s3/secret", "local-only-value"),
                           ("kafka/token", "queue-token"), ("clickhouse/user", "writer"), ("clickhouse/password", "local-only")]:
            (root / path).write_text(value)

    def invoke(self, *flags, code=0):
        result = subprocess.run([sys.executable, "-B", "-m", "workers.export", "--db", self.root / "outbox",
                               "--credentials", self.root, "--config", self.root / "config.json", *flags],
                              capture_output=True, text=True, timeout=15)
        self.assertEqual(result.returncode, code, result.stderr + result.stdout)
        self.assertNotIn("private", result.stderr + result.stdout)
        return json.loads(result.stdout)

    def test_stage_requires_send_flag_and_restart_replays_nothing(self):
        staged = self.invoke()
        self.assertEqual(staged["counts"], {"pending": 6})
        self.assertEqual(self.server.store, {})
        self.assertEqual(self.invoke("--send")["counts"], {"sent": 6})
        self.assertEqual(self.invoke("--send")["counts"], {"sent": 6})
        self.assertEqual(len(self.server.db), 2)
        self.assertEqual(len(self.server.topic), 2)
        self.assertEqual(len(self.server.store), 2)
        self.assertEqual({item["key"] for item in self.server.topic}, {r["event_id"] for r in self.server.db})
        self.assertNotIn("private", str(self.server.db) + str(self.server.topic) + str(self.server.store))

    def test_different_tenant_prevents_export(self):
        self.server.tenant = "west"
        self.invoke("--send", code=2)
        self.assertEqual(self.server.topic, [])

    def test_s3_replay_reads_existing_object_and_rejects_conflict(self):
        from workers.export import activity
        from workers.export_targets import Publisher
        send = Publisher(self.config, self.root)
        rows = [activity(CONFIG, KEY, ACTIVITY)]
        first = send("s3", rows, None)
        self.assertEqual(send("s3", rows, None), first)
        self.server.store[next(iter(self.server.store))] = b"other data"
        with self.assertRaises(ValueError):
            send("s3", rows, None)

    def test_broker_errors_in_http_success_remain_pending(self):
        self.server.partial = True
        self.assertEqual(self.invoke("--send", code=2)["counts"], {"pending": 4, "sent": 2})


class Signing(unittest.TestCase):
    def test_aws_published_get_object_signature(self):
        from workers.export_targets import signed
        values = signed("GET", "examplebucket.s3.amazonaws.com", "/test.txt", "us-east-1",
                      "AKIAIOSFODNN7EXAMPLE", "wJalrXUtnFEMI/K7MDENG/bPxRfiCYEXAMPLEKEY", "20130524T000000Z",
                      b"", {"range": "bytes=0-9"})
        self.assertEqual(values["Authorization"].split("Signature=")[1],
                         "f0e8bdb87c964420e857bd35b5d6ed310bd44f0170aba48dd91039c6036bdb41")
