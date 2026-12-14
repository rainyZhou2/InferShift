import json
from pathlib import Path
import subprocess
import tempfile
import unittest

from tools.verify_invoice import verify


class InvoiceEvidence(unittest.TestCase):
    def setUp(self):
        tmp = tempfile.TemporaryDirectory()
        self.addCleanup(tmp.cleanup)
        root = Path(tmp.name)
        self.provider, self.report = root / "provider.json", root / "export.json"
        self.key, self.sig = root / "public.pem", root / "proof"
        private = root / "billing.key"
        subprocess.run(["openssl", "genpkey", "-algorithm", "ed25519", "-out", private], check=True)
        subprocess.run(["openssl", "pkey", "-in", private, "-pubout", "-out", self.key], check=True)
        self.line = dict(ID="line-1", Cluster="site-1", Day=20000, ComputeMicros=30,
                         NetworkMicros=0, StorageMicros=7)
        self.payload = dict(Tenant="team", Scope="prod", ThroughDay=20001, Days=30,
                            Invoices=[self.line])
        self.provider.write_text(json.dumps(dict(self.payload, Format="InferShift/Invoice/v1",
                                                  Currency="CNY")))
        subprocess.run(["openssl", "pkeyutl", "-sign", "-rawin", "-inkey", private,
                        "-in", self.provider, "-out", self.sig], check=True)

    def compare(self, **changes):
        self.report.write_text(json.dumps(dict(self.payload, Version=2, **changes)))
        return verify(self.report, self.provider, self.sig, self.key)

    def test_equivalence(self):
        result = self.compare(Invoices=[dict(self.line, Version=1, RequestID="request")])
        self.assertEqual((result["state"], result["totalMicros"]), ("MATCH", 37))
        self.assertEqual(self.compare(Invoices=[dict(self.line, StorageMicros=6)])["changed"], ["line-1"])
        diff = self.compare(Invoices=[dict(self.line, ID="b")])
        self.assertEqual((diff["missing"], diff["unexpected"]), (["line-1"], ["b"]))

    def test_reject_inconsistent_evidence(self):
        for change in (dict(ThroughDay=20002), dict(Scope="other"), dict(Tenant="other"),
                       dict(Invoices=[self.line]*2), dict(Invoices=[dict(self.line, Day=19971)]),
                       dict(Invoices=[dict(self.line, NetworkMicros=False)])):
            with self.subTest(change=change), self.assertRaises(ValueError):
                self.compare(**change)
        self.provider.write_bytes(self.provider.read_bytes() + b" ")
        with self.assertRaises(ValueError):
            self.compare()
