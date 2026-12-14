import base64
import copy
import hashlib
import json
import os
from pathlib import Path
import shutil
import subprocess
import tempfile
import sys
import unittest

from tools import recovery, recovery_export


ROUTE = "east/a/chat"
OLD_KEY = "sha256:" + "1" * 64
NEW_KEY = "sha256:" + "2" * 64
PLAN = "sha256:" + "a" * 64


def dump(entries):
    def encode(raw):
        return base64.b64encode(raw.encode()).decode()

    return {"header": {"revision": 100}, "count": len(entries),
            "kvs": [{"key": encode("/infershift/" + key), "value": encode(json.dumps(value))}
                    for key, value in entries.items()]}


class RecoveryTests(unittest.TestCase):
    def setUp(self):
        self.command = dict(grantId="grant", audience="east", trustGeneration=1,
                            ownerEpoch=7, grantSeq=9, keyId="old", planDigest=PLAN,
                            limits=[dict(ingress="east", pool="a", trafficClass="chat", incrementRps=0)])
        self.control = {
            "control/v1/plans/team/chat/plan": {
                "Reserved": True, "Commands": [self.command], "State": "HOLD", "Version": 7,
                "Charges": {"gpu": 1}},
            "control/v1/reserved/team/chat/plan": {"ID": "plan"},
            "control/v1/fences/" + ROUTE: {"Owner": "team/chat/plan", "Epoch": 7, "Seq": 9},
            "control/v1/ledger/gpu": {"Used": 1},
            "control/v1/key/team/chat/credential": {"Digest": "sensitive"},
        }
        self.state = {"Grant": copy.deepcopy(self.command), "Active": 0, "Frozen": False, "Drained": False}
        self.site = {"region/v1/applied/" + ROUTE: self.state}
        self.policy = dict(sites=["east"], operator="owner", trust_floor=1, next_trust=2,
                           next_key=NEW_KEY, next_key_id="new")

    def inventory(self, site, records):
        stamp = hashlib.sha256(site.encode()).hexdigest()
        return recovery_export.inventory(dump(records), site=site, trust=1, key=OLD_KEY,
                                         snapshot="sha256:" + stamp, source="sha256:" + stamp)

    def report(self):
        control = self.inventory("control", self.control)
        site = self.inventory("east", self.site)
        self.assertNotIn("sensitive", json.dumps(control))
        return recovery.compare(control, [site], self.policy)

    def test_reservation_kept_until_every_release(self):
        report = self.report()
        self.assertEqual(report["action"], "TIGHTEN_ONLY")
        self.assertEqual(report["reserved"], ["team/chat/plan"])
        self.assertEqual(report["routes"][0]["floor"], [1, 7, 9])
        self.assertFalse(report["allow_expansion"])
        self.state["Drained"] = True
        self.assertEqual(self.report()["action"], "TIGHTEN_ONLY")
        self.control["control/v1/plans/team/chat/plan"]["Reserved"] = False
        self.control["control/v1/plans/team/chat/plan"]["State"] = "REVOKED"
        self.control["control/v1/ledger/gpu"]["Used"] = 0
        self.control["control/v1/fences/" + ROUTE]["Owner"] = ""
        del self.control["control/v1/reserved/team/chat/plan"]
        self.assertEqual(self.report()["action"], "ISOLATED_RESTORE")
        self.site["router/v1/request/team/chat/req"] = {"Trace": {"State": "STARTING"}}
        self.assertEqual(self.report()["action"], "HOLD")

    def test_ahead_conflict_and_trust(self):
        self.state["Grant"]["grantSeq"] = 10
        report = self.report()
        self.assertIn("region-ahead", report["routes"][0]["issues"])
        self.assertEqual(report["action"], "HOLD")
        self.state["Grant"]["grantSeq"] = 8
        self.assertIn("control-ahead", self.report()["routes"][0]["issues"])
        self.state["Grant"]["grantSeq"] = 9
        self.state["Grant"]["grantId"] = "other"
        self.assertIn("same-order-conflict", self.report()["routes"][0]["issues"])
        self.state["Grant"]["grantId"] = "grant"
        for field, value in [("next_key", OLD_KEY), ("next_key_id", "old"),
                             ("next_trust", 1), ("trust_floor", 2)]:
            policy = dict(self.policy)
            self.policy[field] = value
            self.assertEqual(self.report()["action"], "HOLD", field)
            self.policy = policy

    def test_lack_of_route_records_cannot_certify_isolation(self):
        self.site = {"region/v1/other/misc": {}}
        self.control = {"control/v1/other/misc": {}}
        self.assertEqual(self.report()["action"], "HOLD")

    def test_missing_and_repeated_imports(self):
        control = self.inventory("control", self.control)
        site = self.inventory("east", self.site)
        self.assertEqual(recovery.compare(control, [], self.policy)["action"], "HOLD")
        self.assertEqual(recovery.compare(control, [site, site], self.policy), self.report())
        with self.assertRaises(ValueError):
            recovery.compare(control, [site, dict(site, revision=101)], self.policy)
        self.control["control/v1/ledger/gpu"]["Used"] = 0
        self.assertEqual(self.report()["action"], "HOLD")

    def test_reject_partial_or_malformed_sources(self):
        blob = dump(self.site)
        for broken in [dict(blob, more=True), dict(blob, count=3), dict(blob, kvs=blob["kvs"] * 2, count=2)]:
            with self.assertRaises(ValueError):
                recovery_export.inventory(broken, site="east", trust=1, key=OLD_KEY,
                                          snapshot=PLAN, source=PLAN)
        with self.assertRaises(ValueError):
            recovery_export.loads('{"revision": 3, "revision": 0}')

    def test_cli_source_integrity_and_output_replay(self):
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory)
            status = root / "etcdutl"
            status.write_text(f"#!{sys.executable}\n" + """
import json
from pathlib import Path
import sys
if sys.argv[1:3] != ["snapshot", "status"] or sys.argv[4:] != ["--write-out=json"]:
    raise SystemExit(1)
if Path(sys.argv[3]).read_bytes()[:4] not in (b"cont", b"east"):
    raise SystemExit(2)
print(json.dumps({"revision": int(Path("revision").read_text())}))
""")
            status.chmod(0o700)
            env = dict(os.environ, PATH=str(root))
            command = [sys.executable, "-B", str(Path(recovery.__file__).resolve())]
            for site, records in [("control", self.control), ("east", self.site)]:
                source = json.dumps(dump(records)).encode()
                (root / "dump").write_bytes(source)
                body = site.encode().ljust(512)
                (root / "snapshot").write_bytes(body + hashlib.sha256(body).digest())
                args = command + ["export", "--site", site, "--trust", "1", "--key", OLD_KEY,
                                  "--snapshot", "snapshot", "--snapshot-digest", recovery_export.digest(body),
                                  "--dump", "dump", "--dump-digest", recovery_export.digest(source),
                                  "--output", site]
                (root / "revision").write_text("99")
                mismatch = subprocess.run(args, cwd=root, env=env, capture_output=True)
                self.assertNotEqual(mismatch.returncode, 0)
                self.assertIn(b"revisions differ", mismatch.stderr)
                self.assertFalse((root / site).exists())
                (root / "revision").write_text("100")
                subprocess.run(args, cwd=root, env=env, check=True, capture_output=True)
                original = (root / site).read_bytes()
                self.assertNotIn(b"sensitive", original)
                self.assertNotEqual(subprocess.run(args, cwd=root, env=env, capture_output=True).returncode, 0)
                self.assertEqual((root / site).read_bytes(), original)
                (root / "dump").write_bytes(source + b" ")
                self.assertNotEqual(subprocess.run(args[:-1] + ["tampered"], cwd=root, env=env,
                                                  capture_output=True).returncode, 0)
                self.assertFalse((root / "tampered").exists())
            (root / "policy").write_text(json.dumps(self.policy))
            args = command + ["report", "--control", "control", "--region", "east", "--policy",
                              "policy", "--output", "plan"]
            subprocess.run(args, cwd=root, env=env, capture_output=True, check=True)
            self.assertEqual(json.loads((root / "plan").read_text())["action"], "TIGHTEN_ONLY")

    @unittest.skipUnless(shutil.which("openssl"), "OpenSSL signing unavailable")
    def test_independent_signature_binds_report_and_scope(self):
        with tempfile.TemporaryDirectory() as directory:
            key = Path(directory) / "test.key"
            public = Path(directory) / "test.pub"
            subprocess.run(["openssl", "genpkey", "-algorithm", "ED25519", "-out", key], check=True)
            subprocess.run(["openssl", "pkey", "-in", key, "-pubout", "-out", public], check=True)
            report = self.report()
            with self.assertRaises(ValueError):
                recovery.approve(report, "owner", key)
            approval = recovery.approve(report, "reviewer", key)
            recovery.verify(report, approval, "reviewer", public)
            for changed in [dict(report, reserved=[]), dict(report, next_trust=4),
                            dict(report, allow_expansion=True)]:
                with self.assertRaises(ValueError):
                    recovery.verify(changed, approval, "reviewer", public)
            self.policy["next_trust"] = 1
            with self.assertRaises(ValueError):
                recovery.approve(self.report(), "reviewer", key)
