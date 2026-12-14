"""Exercise a separate signer process, mTLS identities and isolated key mounts."""
import json
import subprocess
import sys
import time
import unittest

import integration as fixture


class Issuer(fixture.Integration):
    test_edge = None
    isolated_issuer = True

    def console(self, manifest):
        super().console(manifest)
        day = int(time.time()) // 86400
        center = dict(ID="root", Parent="", LimitMicros=500, Clusters=["east", "south"])
        tree = dict(RequestID="tree", Version=0, Centers=[center])
        self.call("/v1/insights/budget", tree, "operator", 200, '"0"')
        line = dict(ID="first", Cluster="east", Day=day, ComputeMicros=145, StorageMicros=12, NetworkMicros=0)
        invoice = dict(line, RequestID="charge", Version=1)
        self.call("/v1/insights/invoices", invoice, "operator", 200, '"1"')
        report = self.call("/v1/insights/budget", role="auditor")[0]
        self.assertEqual(report["Rows"][0]["BilledMicros"], 157)
        self.assertEqual(report["ThroughDay"], day)
        # Independent provider signs only its own source, never the local export.
        provider = dict(Format="InferShift/Invoice/v1", Currency="CNY", Tenant="team",
                        Scope="chat-prod", ThroughDay=day, Days=30, Invoices=[line])
        (self.root / "bill").write_bytes(fixture.packed(provider))
        (self.root / "export").write_bytes(fixture.packed(report))
        for args in (["genpkey", "-algorithm", "ed25519", "-out", "supplier.key"],
                     ["pkey", "-in", "supplier.key", "-pubout", "-out", "supplier.pub"],
                     ["pkeyutl", "-sign", "-rawin", "-inkey", "supplier.key", "-in", "bill", "-out", "sig"]):
            subprocess.run(["openssl", *args], cwd=self.root, check=True)
        result = subprocess.check_output([sys.executable, "-B", fixture.ROOT / "tools/verify_invoice.py",
                                          "export", "bill", "sig", "supplier.pub"], cwd=self.root)
        self.assertEqual(json.loads(result)["state"], "MATCH")

    def test_stopped_signer(self):
        self.exercise_guarded(lose_signer=True)


if __name__ == "__main__":
    unittest.main()
