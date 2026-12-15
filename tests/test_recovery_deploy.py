import json
import shutil
import subprocess
import unittest

import yaml


@unittest.skipUnless(shutil.which("helm"), "helm is required for rendering")
class RecoveryDeployment(unittest.TestCase):
    def render(self, name, chart, *args, valid=True):
        p = subprocess.run(["helm", "template", name, "deploy/"+chart, *args], text=True, capture_output=True)
        self.assertEqual(p.returncode == 0, valid, p.stderr)
        return {doc["metadata"]["name"]+"/"+doc["kind"]: doc for doc in yaml.safe_load_all(p.stdout) if doc}

    def test_separate_review_process_and_read_only_evidence(self):
        identities = set()
        for name in ("gateway", "resolutions"):
            release = self.render(name, "bridge", "-f", f"deploy/bridge/{name}.yaml",
                                  "--set", "credentialsRevision=rotated")
            template = release[name+"-bridge/StatefulSet"]["spec"]["template"]
            pod = template["spec"]
            self.assertEqual(template["metadata"]["annotations"]["infershift.io/credentials-revision"], "rotated")
            args = pod["containers"][0]["args"]
            self.assertEqual(set(args) & {"--resolutions","--gateway"}, {"--"+name})
            volumes = {v["name"]: v for v in pod["volumes"]}
            self.assertTrue(volumes["events"]["persistentVolumeClaim"]["readOnly"])
            identities.add(volumes["auth"]["secret"]["secretName"])
        self.assertEqual(len(identities), 2)

    def test_conflicting_or_implicit_operator_identity_is_rejected(self):
        for settings in ("gateway=true,resolutions=true", "resolutions=true",
                         "resolutions=true,credentialsSecret=infershift-operator,inboxClaim="):
            self.render("bad", "bridge", "--set", settings, valid=False)

    def test_recovery_requires_opt_in_and_reachable_review_service(self):
        self.assertFalse(self.render("pool", "router", "-f", "deploy/router/recovery.yaml"))
        flags = ("-f", "deploy/router/recovery.yaml", "--set", "config.Guarded=true")
        docs = self.render("pool", "router", *flags)
        regional = json.loads(docs["pool-router/ConfigMap"]["data"]["config.json"])["Regional"]
        self.assertTrue(docs["pool-router-operator/Service"]["spec"]["publishNotReadyAddresses"])
        self.assertNotIn("publishNotReadyAddresses", docs["pool-router/Service"]["spec"])
        self.assertEqual(regional["ReadinessTimeoutMS"], 500)
        self.assertEqual(len({b["Pool"] for b in regional["Backends"].values()}), 2)
        self.assertEqual(regional["Clients"]["spiffe://infershift/upstream"]["MaxPools"], 2)
        for override in ("config.Regional.ReadinessTimeoutMS=0", "config.Regional.PlanID=one",
                         "config.Regional.Backends.replica-b.Pool=chat-b","clients[0]=0.0.0.0/0"):
            self.render("pool", "router", *flags, "--set", override, valid=False)
