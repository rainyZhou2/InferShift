import json
from pathlib import Path
import shutil
import subprocess
import sys
import tempfile
import unittest

from tools.rollout import fingerprint


@unittest.skipUnless(shutil.which("helm"), "requires helm")
class RolloutPlan(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        tmp = tempfile.TemporaryDirectory()
        cls.addClassCleanup(tmp.cleanup)
        cls.root = Path(tmp.name)
        subprocess.run(["helm", "package", "deploy/control", "--destination", cls.root],
                       check=True, capture_output=True, timeout=15)
        cls.chart = next(cls.root.glob("*.tgz"))

    def setUp(self):
        self.path = self.root / "plan.json"
        self.targets = []
        for i, name in enumerate(["control", "east", "west"]):
            target = dict(role="management" if i == 0 else "region", context=name, namespace="shift",
                          namespaceUID=f"uid-{name}", release=f"shift-{name}", revision=i,
                          values=f"{name}.yaml")
            self.targets.append(target)
            values = dict(image="registry.test/shift:1", modes=["api", "planner"] if i == 0 else ["gateway"],
                          config={"Endpoints": [f"https://etcd-{name}.test:2379"]})
            if i:
                values["config"].update(Audience=name, ReconcilerURI=f"spiffe://shift/reconciler-{name}",
                                        IngressURI=f"spiffe://shift/ingress-{name}",
                                        Routes={f"{name}/pool/model": dict(Scope="app", Config="first",
                                                                          RequireProof=True, MaxRPS=1, MaxInFlight=1)})
            (self.root / target["values"]).write_text(json.dumps(values))
        self.save()

    def save(self):
        self.path.write_text(json.dumps(dict(chart=self.chart.name, targets=self.targets)))

    def invoke(self, *options, success=True):
        result = subprocess.run([sys.executable, "-B", "tools/rollout_plan.py", self.path, *options],
                                timeout=30, capture_output=True, text=True)
        self.assertTrue(result.stdout, result.stderr)
        self.assertEqual(result.returncode, 0 if success else 1, result.stdout + result.stderr)
        data = json.loads(result.stdout)
        if not success:
            self.assertEqual(data["state"], "BLOCKED")
            self.assertNotIn("next", data)
        return data

    def receipt(self, target):
        values = self.root / target["values"]
        render = subprocess.check_output(["helm", "-n", target["namespace"], "template",
                                          target["release"], self.chart, "-f", values], timeout=15)
        receipt = {k: target[k] for k in ("context", "namespace", "namespaceUID", "release", "revision")}
        receipt["digest"] = fingerprint(*receipt.values(), self.chart.read_bytes(), values.read_bytes(), render)
        receipt["revision"] += 1
        receipt["changed"] = True
        roles = ["api", "planner"] if target["role"] == "management" else ["gateway"]
        receipt["workloads"] = ["deployment/" + target["release"] + "-" + role for role in roles]
        path = self.root / (target["context"] + ".json")
        path.write_text(json.dumps(receipt))
        return path

    def test_only_reviewed_plan_and_sequential_receipts_reveal_next_target(self):
        plan = self.invoke()
        self.assertEqual(plan["state"], "REVIEW_REQUIRED")
        self.assertNotIn("next", plan)
        self.assertEqual([x["action"] for x in plan["targets"]], ["install", "upgrade", "upgrade"])
        options = ["--reviewed", plan["digest"]]
        for target in self.targets:
            state = self.invoke(*options)
            path = self.receipt(target)
            self.assertEqual(state["next"]["context"], target["context"])
            self.assertEqual(state["next"]["digest"], json.loads(path.read_text())["digest"])
            self.assertFalse(state["changed"])
            options.extend(["--receipt", path])
        result = self.invoke(*options)
        self.assertEqual(result["state"], "RECEIPTS_MATCH")
        self.assertNotIn("next", result)

    def test_reject_stale_approval_or_preflight_in_place_of_receipt(self):
        digest = self.invoke()["digest"]
        path = self.receipt(self.targets[0])
        valid = json.loads(path.read_text())
        for changes in [dict(changed=False), dict(revision=0), dict(revision=True), dict(namespaceUID="other"),
                        dict(workloads=[]), dict(digest="sha256:" + "a"*64)]:
            path.write_text(json.dumps(dict(valid, **changes)))
            with self.subTest(changes=changes):
                self.invoke("--reviewed", digest, "--receipt", path, success=False)
        self.invoke("--reviewed", digest, "--receipt", self.receipt(self.targets[1]), success=False)
        self.invoke("--receipt", self.receipt(self.targets[0]), success=False)
        with (self.root / "west.yaml").open("a") as f:
            f.write("\n")
        self.invoke("--reviewed", digest, success=False)

    def test_wrong_role_shared_context_or_shared_database_blocks_entire_sequence(self):
        for changes in [dict(context="control"), dict(namespaceUID="uid-east"), dict(role="management"),
                        dict(values="control.yaml"), dict(values="east.yaml"), dict(revision=True),
                        dict(execute=True)]:
            original = self.targets[-1]
            self.targets[-1] = dict(original, **changes)
            self.save()
            with self.subTest(changes=changes):
                self.invoke(success=False)
            self.targets[-1] = original
        self.save()
        config = self.root / "east.yaml"
        content = json.loads(config.read_text())
        content["config"]["Endpoints"] = ["https://etcd-control.test:2379"]
        config.write_text(json.dumps(content))
        self.invoke(success=False)

    def test_approval_binds_regional_order(self):
        digest = self.invoke()["digest"]
        self.targets[1], self.targets[2] = self.targets[2], self.targets[1]
        self.save()
        self.invoke("--reviewed", digest, success=False)

    def test_preflight_rejects_guarded_writes_and_mixed_trust(self):
        config = self.root / "west.yaml"
        content = json.loads(config.read_text())
        for changes in [dict(Guarded=True), dict(Trust=2), dict(Audience="east")]:
            config.write_text(json.dumps(dict(content, config=dict(content["config"], **changes))))
            with self.subTest(changes=changes):
                self.invoke(success=False)
