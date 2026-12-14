import json
from http.server import BaseHTTPRequestHandler, HTTPServer
from pathlib import Path
import ssl
import subprocess
import sys
import tempfile
import threading
import unittest

from tools.site_export_check import credentials


class Ledger(BaseHTTPRequestHandler):
    def log_message(self, *args):
        pass

    def reply(self, code, body):
        raw = json.dumps(body).encode()
        self.send_response(code)
        self.send_header("Content-Length", str(len(raw)))
        self.end_headers()
        self.wfile.write(raw)

    def do_GET(self):
        self.server.reads += 1
        if self.path != "/v1/insights/budget" or self.headers.get("Authorization") != "Bearer operator-only":
            return self.reply(403, "operator-only")
        if self.server.writes and self.server.readback == "unavailable":
            return self.reply(503, "operator-only")
        if self.server.writes and self.server.readback == "rolled-back":
            return self.reply(200, dict(self.server.ledger, Version=3))
        self.reply(200, self.server.ledger)

    def do_POST(self):
        row = json.loads(self.rfile.read(int(self.headers["Content-Length"])))
        ledger = self.server.ledger
        self.server.writes.append(row)
        if (self.path != "/v1/insights/invoices" or self.headers.get("Authorization") != "Bearer operator-only"
                or self.headers.get("Content-Type") != "application/json"
                or self.headers.get("Idempotency-Key") != row.get("RequestID")
                or self.headers.get("If-Match") != f'"{ledger["Version"]}"' or row.get("Version") != ledger["Version"]):
            return self.reply(412, "operator-only")
        if self.server.reject:
            return self.reply(412, "operator-only")
        ledger["Version"] += 1
        if not self.server.lose_write:
            ledger["Invoices"] = (ledger["Invoices"] or []) + [row]
        if self.server.lose_receipt:
            self.close_connection = True
            return
        self.reply(200, ledger["Version"])


class InvoiceImport(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        tmp = tempfile.TemporaryDirectory()
        cls.addClassCleanup(tmp.cleanup)
        cls.root = Path(tmp.name)
        certs = cls.root / "certs"
        credentials(certs)
        (certs / "token").write_text("operator-only\n")
        context = ssl.SSLContext(ssl.PROTOCOL_TLS_SERVER)
        context.load_cert_chain(certs / "server.crt", certs / "server.key")
        context.verify_mode = ssl.CERT_REQUIRED
        context.load_verify_locations(certs / "ca.crt")
        cls.server = HTTPServer(("127.0.0.1", 0), Ledger)
        cls.server.socket = context.wrap_socket(cls.server.socket, server_side=True)
        thread = threading.Thread(target=cls.server.serve_forever, args=(0.02,))
        thread.start()
        cls.addClassCleanup(thread.join, 2)
        cls.addClassCleanup(cls.server.server_close)
        cls.addClassCleanup(cls.server.shutdown)
        subprocess.run(["openssl", "genpkey", "-algorithm", "ed25519", "-out", "issuer.key"], cwd=cls.root, check=True)
        subprocess.run(["openssl", "pkey", "-in", "issuer.key", "-pubout", "-out", "issuer.pub"], cwd=cls.root, check=True)

    def setUp(self):
        server = self.server
        server.reads, server.writes = 0, []
        server.readback = "current"
        server.lose_receipt = server.lose_write = server.reject = False
        server.ledger = dict(Tenant="team", Scope="app", ThroughDay=20001, Days=30,
                             Invoices=None, Version=4, Rows=[], Purchases=[], Unallocated=[])
        self.lines = [
            dict(ID="a", Cluster="east", Day=20000, ComputeMicros=4, NetworkMicros=1, StorageMicros=3),
            dict(ID="b", Cluster="west", Day=20001, ComputeMicros=10, NetworkMicros=0, StorageMicros=0),
        ]
        provider = dict(Tenant="team", Scope="app", ThroughDay=20001, Days=30,
                        Format="InferShift/Invoice/v1", Currency="CNY", Invoices=self.lines)
        (self.root / "statement").write_text(json.dumps(provider))
        subprocess.run(["openssl", "pkeyutl", "-sign", "-rawin", "-inkey", "issuer.key",
                        "-in", "statement", "-out", "proof"], cwd=self.root, check=True)

    def invoke(self, code, *options):
        result = subprocess.run([sys.executable, "-B", "tools/import_invoice.py", self.root / "statement",
                                 self.root / "proof", self.root / "issuer.pub",
                                 "--api", f"https://127.0.0.1:{self.server.server_port}",
                                 "--credentials", self.root / "certs", *options],
                                capture_output=True, text=True, timeout=10)
        self.assertNotIn("operator-only", result.stdout + result.stderr)
        self.assertEqual(result.returncode, code, result.stdout + result.stderr)
        return json.loads(result.stdout)

    def test_preview_and_apply_only_missing_lines(self):
        self.server.ledger["Invoices"] = [dict(self.lines[0], RequestID="old", Version=2)]
        view = self.invoke(0)
        self.assertEqual((view["state"], view["missing"], view["totalMicros"]), ("READY", ["b"], 18))
        self.assertFalse(self.server.writes)
        result = self.invoke(0, "--apply")
        self.assertEqual((result["state"], result["version"], result["recordedMicros"]), ("MATCH", 5, 18))
        self.assertEqual(self.invoke(0, "--apply")["state"], "MATCH")
        self.assertEqual(len(self.server.writes), 1)
        row = self.server.writes[0]
        self.assertRegex(row["RequestID"], r"^[a-z0-9][a-z0-9-]{0,62}$")
        self.assertEqual(row, dict(self.lines[1], RequestID=row["RequestID"], Version=4))

    def test_invalid_signature_makes_no_connection(self):
        with (self.root / "statement").open("ab") as f:
            f.write(b" ")
        self.assertEqual(self.invoke(1, "--apply")["state"], "UNVERIFIED")
        self.assertEqual((self.server.reads, self.server.writes), (0, []))

    def test_preflight_stops_on_different_project_or_ledger_conflict(self):
        self.server.ledger["Scope"] = "other"
        self.assertEqual(self.invoke(1, "--apply")["state"], "UNVERIFIED")
        self.server.ledger["Scope"] = "app"
        self.server.ledger["Invoices"] = [dict(self.lines[1], NetworkMicros=2)]
        self.assertEqual(self.invoke(2, "--apply")["changed"], ["b"])
        self.server.ledger["Invoices"] = [dict(self.lines[1], ID="extra")]
        self.assertEqual(self.invoke(2, "--apply")["unexpected"], ["extra"])
        self.assertFalse(self.server.writes)

    def test_disconnect_after_commit_stops_then_resumes_from_readback(self):
        self.server.lose_receipt = True
        partial = self.invoke(2, "--apply")
        self.assertEqual((partial["state"], partial["missing"], partial["version"]), ("PARTIAL", ["b"], 5))
        self.assertEqual(len(self.server.writes), 1)
        self.server.lose_receipt = False
        self.assertEqual(self.invoke(0, "--apply")["state"], "MATCH")
        self.assertEqual([(row["ID"], row["Version"]) for row in self.server.writes], [("a", 4), ("b", 5)])

    def test_stale_version_stops_and_repeated_submission_has_same_key(self):
        self.server.reject = True
        for _ in range(2):
            self.assertEqual(self.invoke(2, "--apply")["missing"], ["a", "b"])
        self.assertEqual(len(self.server.writes), 2)
        self.assertEqual(self.server.writes[0], self.server.writes[1])

    def test_acknowledgement_without_readback_does_not_confirm(self):
        self.server.lose_write = True
        self.assertEqual(self.invoke(2, "--apply")["missing"], ["a", "b"])

    def test_stale_or_unavailable_final_read_preserves_prior_evidence(self):
        for failure in ("rolled-back", "unavailable"):
            self.server.ledger.update(Version=4, Invoices=None)
            self.server.writes = []
            self.server.readback = failure
            with self.subTest(failure=failure):
                result = self.invoke(2, "--apply")
                self.assertEqual(result["state"], "UNCONFIRMED")
                self.assertEqual(result["initial"]["version"], 4)
                self.assertEqual(result["lastAcknowledgedVersion"], 6)
