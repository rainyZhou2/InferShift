import shutil
import subprocess
import unittest

import yaml


@unittest.skipUnless(shutil.which("helm"), "helm not installed")
class Install(unittest.TestCase):
    def render(self, *args):
        return subprocess.run(["helm", "template", "collect", "deploy/site", *args], text=True, capture_output=True)

    def test_only_pool_aggregator_can_write_to_output_and_inbox(self):
        rendered = self.render()
        self.assertEqual(rendered.returncode, 0, rendered.stderr)
        resources = {r["kind"]: r for r in yaml.safe_load_all(rendered.stdout)}
        self.assertEqual(set(resources), {"Deployment", "NetworkPolicy"})
        pod = resources["Deployment"]["spec"]["template"]["spec"]
        self.assertFalse(pod["automountServiceAccountToken"])
        self.assertTrue(pod["securityContext"]["runAsNonRoot"])
        self.assertFalse(any("hostPath" in v for v in pod["volumes"]))
        container, = pod["containers"]
        self.assertFalse(container["securityContext"]["allowPrivilegeEscalation"])
        self.assertEqual({v["mountPath"] for v in container["volumeMounts"] if not v.get("readOnly")},
                         {"/inbox", "/output"})
        self.assertEqual(resources["NetworkPolicy"]["spec"]["ingress"], [])

    def test_unbounded_egress_or_shared_sealed_and_output_claim_rejected(self):
        for flag in ["egressCIDRs[0]=0.0.0.0/0", "egressCIDRs[0]=::/0", "outputClaim=site-sealed"]:
            self.assertNotEqual(self.render("--set", flag).returncode, 0)
