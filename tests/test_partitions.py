import base64
import unittest
from tools import recovery, recovery_export
import test_recovery


class PartitionRecovery(unittest.TestCase):
    def setUp(self):
        self.rig = test_recovery.RecoveryTests()
        self.rig.setUp()
        self.manifest = dict(Resource="wan", Total=100, Epoch=1, Members={
            c: dict(Units=n, Key=base64.b64encode(c.encode()*32).decode())
            for c, n in [("a", 60), ("b", 40)]})
        self.partition = recovery_export.digest(self.manifest)
        self.move = dict(ID="move", Resource="wan", Partition=self.partition,
                         From="a", To="b", Units=10)

    def source(self, cell, amount, sent=False):
        data = dict(self.rig.control)
        data["control/v1/ledger/wan"] = dict(Used=0, Share=amount, Partition=self.partition)
        data["control/v1/escrow/manifest/wan"] = dict(Cell=cell, Manifest=self.manifest)
        if sent:
            data["control/v1/escrow/transfer/wan/a/move"] = dict(Move=self.move, Signature=None)
        return self.rig.inventory("control", data)

    def report(self, a, *others):
        return recovery.compare(a, [self.rig.inventory("east", self.rig.site)], self.rig.policy, others)

    def test_joint_recovery(self):
        a, b = self.source("a", 60), self.source("b", 40)
        self.assertEqual(self.report(a)["action"], "HOLD")
        self.assertEqual(self.report(a, b)["action"], "TIGHTEN_ONLY")
        self.assertEqual(self.report(self.source("a", 120), b)["action"], "HOLD")
        transit = self.report(self.source("a", 50, True), b)
        self.assertEqual(transit["partitions"]["wan"]["in_transit"], 10)
        self.assertEqual(transit["action"], "HOLD")
        self.assertEqual(self.report(a, self.source("b", 50, True))["action"], "HOLD")
