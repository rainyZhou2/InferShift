import base64
import json
from pathlib import Path
import subprocess
import tempfile
import unittest

from tools import recovery_export as data, recovery
import test_recovery


class Settlement(unittest.TestCase):
    def setUp(self):
        self.rig = test_recovery.RecoveryTests()
        self.rig.setUp()

    def test_signed_joint_statement(self):
        with tempfile.TemporaryDirectory() as name:
            root = Path(name)

            def run(*args):
                return subprocess.run(["openssl", *args], capture_output=True, cwd=root, check=True).stdout

            run("genpkey", "-algorithm", "ED25519", "-out", "key")
            key = run("pkey", "-in", "key", "-pubout", "-outform", "DER")[-32:]
            members = {c: dict(Units=50, Key=base64.b64encode(v).decode())
                       for c, v in [("a", key), ("b", bytes(32))]}
            manifest = dict(Resource="wan", Total=100, Epoch=9, Members=members)
            partition = data.digest(manifest)
            move = dict(ID="transfer", Resource="wan", Partition=partition, From="a", To="b", Units=15)
            (root / "message").write_bytes(b"InferShift/Share/v1\0" + json.dumps(
                move, separators=(",", ":"), sort_keys=True).encode())
            sig = run("pkeyutl", "-sign", "-rawin", "-in", "message", "-inkey", "key")

            def inventory(cell, signature):
                records = dict(self.rig.control)
                records.update({
                    "control/v1/escrow/manifest/wan": dict(Cell=cell, Manifest=manifest),
                    "control/v1/ledger/wan": dict(Partition=partition, Used=0, Share=35 if cell == "a" else 65),
                    "control/v1/escrow/transfer/wan/a/transfer": dict(Move=move, Signature=signature),
                })
                return self.rig.inventory("control", records)

            a = inventory("a", None)
            site = self.rig.inventory("east", self.rig.site)
            for signed, valid in [(sig, True), (bytes(64), False)]:
                b = inventory("b", base64.b64encode(signed).decode())
                report = recovery.compare(a, [site], self.rig.policy, [b])
                self.assertEqual(report["action"], "TIGHTEN_ONLY" if valid else "HOLD")
                if valid:
                    self.assertEqual(report["partitions"]["wan"]["settled"], ["a/transfer"])

    def test_resolution_needs_original_terminal_and_drain(self):
        route, plan = test_recovery.ROUTE, test_recovery.PLAN
        original = dict(RequestID="request", At=1, Class="chat", Pool="a", State="HOLD", Plan=plan)
        reviewed = dict(original, State="RECONCILED", Reason="TERMINATED")
        page = dict(Plan=plan, Route=route, Terminal=["request"], SourceDigest=plan,
                    GrantID="grant", Watermark=9, Queued=0, InFlight=0, Retrying=0, KV=0)
        ticket = dict(At=10, GrantID="grant", Outcome="RECONCILED", Proof=data.digest(page))
        review = dict(RequestID="request", Engine=plan, KV=plan, TraceDigest=data.digest(original), Outcome="TERMINATED")
        closure = dict(Route=route, RequestID="request", Plan=plan, GrantID="grant", Watermark=9,
                       Outcome="RECONCILED", Drain=data.digest(page), Ticket=data.digest(ticket))
        self.rig.state["Drained"] = True
        self.rig.site["router/v1/request/team/chat/request"] = dict(Trace=reviewed)
        self.assertEqual(self.rig.report()["action"], "HOLD")
        self.rig.site["router/v1/resolution/team/chat/request"] = dict(Reviewer="reviewer", Original=original,
                                                                    Review=review, Proof=closure)
        self.rig.site["region/v1/drain/" + route + "/grant/" + data.digest(page)] = page
        self.assertEqual(self.rig.report()["action"], "HOLD")
        self.rig.site["region/v1/terminal/" + route + "/" + plan + "/request"] = ticket
        self.assertEqual(self.rig.report()["action"], "TIGHTEN_ONLY")
        review["KV"] = "missing"
        self.assertEqual(self.rig.report()["action"], "HOLD")
