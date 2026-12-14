"""The remote issue path should never mount a private key in the dispatcher."""
import json
import shutil
import subprocess
import unittest

import yaml


@unittest.skipUnless(shutil.which("helm"), "requires helm")
class SigningChart(unittest.TestCase):
    def render(self, *args, invalid=False):
        proc = subprocess.run(["helm", "template", "ctrl", "deploy/control", *args],
                              capture_output=True, text=True)
        if invalid:
            self.assertNotEqual(proc.returncode, 0)
            return
        self.assertEqual(proc.returncode, 0, proc.stderr)
        return {(r["kind"], r["metadata"]["name"].removeprefix("ctrl-")): r
                for r in yaml.safe_load_all(proc.stdout) if r}

    def test_private_key_isolation(self):
        rows = self.render("-f", "deploy/control/issuer.yaml")
        for role in ("dispatcher", "signer", "planner", "api"):
            pod = rows["Deployment", role]["spec"]["template"]["spec"]
            keys = {item["key"] for v in pod["volumes"] if "secret" in v
                    for item in v["secret"]["items"]}
            self.assertEqual("issuer.key" in keys, role == "signer")
            self.assertEqual("issuer.pub" in keys, role == "dispatcher")
            cfg = json.loads(rows["ConfigMap", role]["data"]["config.json"])
            self.assertEqual(cfg["SignerURL"], "https://ctrl-signer:8443")
        self.assertIn(("Service", "signer"), rows)
        def peers(mode, direction, selector):
            return [p for rule in rows["NetworkPolicy", mode]["spec"][direction]
                    if {"port": 8443} in rule["ports"] for p in rule[selector]]
        self.assertEqual(peers("signer", "ingress", "from"),
                         [{"podSelector": {"matchLabels": {"app": "ctrl-dispatcher"}}}])
        self.assertIn({"podSelector": {"matchLabels": {"app": "ctrl-signer"}}},
                      peers("dispatcher", "egress", "to"))
        self.assertTrue(peers("signer", "egress", "to"))

    def test_reject_partial(self):
        for option in ("config.SignerURI=", "config.SignerURI=spiffe://infershift/dispatcher",
                       "modes={api,dispatcher}", "config.SignerURL=https://other.invalid"):
            self.render("-f", "deploy/control/issuer.yaml", "--set", option, invalid=True)

    def test_regional_reader(self):
        cfg = json.loads(self.render("-f", "deploy/control/region.yaml",
                                     "--set", "config.SignerURI=spiffe://infershift/signer")
                         ["ConfigMap", "gateway"]["data"]["config.json"])
        self.assertIn("SignerURI", cfg)
        self.assertNotIn("SignerURL", cfg)

    def test_renewal_reservations_are_opt_in_and_role_specific(self):
        for profile, roles in [("issuer", ("dispatcher", "signer")), ("region", ("gateway",))]:
            flags = ["-f", f"deploy/control/{profile}.yaml"]
            base = self.render(*flags)
            sized = self.render(*flags, "-f", "deploy/control/renewal.yaml")
            for kind, role in base:
                if kind != "Deployment":
                    continue
                def resources(manifests):
                    return manifests[kind, role]["spec"]["template"]["spec"]["containers"][0]["resources"]
                original = resources(base)
                self.assertEqual(original["requests"]["cpu"], "250m")
                if role in roles:
                    selected = resources(sized)
                    self.assertEqual(selected["limits"], {"cpu": "2", "memory": "512Mi"})
                    self.assertEqual(selected["limits"], selected["requests"])
                else:
                    self.assertEqual(resources(sized), original)
