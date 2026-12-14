"""A production-mode console with independent client certificates, real workers and etcd."""

import hashlib
import json
import subprocess
import time
import unittest
import integration as fixture


class Live(fixture.Integration):
    test_guarded = test_edge = None
    directory_admin = True

    def browser(self, scenario, role, cert="ingress"):
        original = self.thumbprint
        raw = self.ssl_command("x509", "-in", cert + "/tls.crt", "-outform", "DER")
        self.thumbprint = fixture.encode(hashlib.sha256(raw).digest())
        try:
            token = self.token(role)
        finally:
            self.thumbprint = original
        subprocess.run(["node", fixture.ROOT / "web/tests/live.mjs", self.urls["api"],
                        self.root / cert, scenario], input=token.encode(), check=True, timeout=60)

    def test_fleet_telemetry(self):
        rules = dict(Util=90, KV=90, TTFT=1000, TPOT=60)
        # Cross the 128-cluster API page boundary. Only the last three have telemetry.
        for i in range(130):
            name = f"site-{i:03d}"
            config = dict(ID=name, Name=name, Region="east", Pool=f"pool-{i:03d}", Engine="vllm",
                          Source="observer", LatE3=120000, LonE3=300000)
            create = dict(RequestID="register-" + name, Action="REGISTER", AlarmID="",
                          Version=0, Config=config, Rules=rules)
            self.call("/v1/clusters", create, "operator", 200, '"0"')
            if i < 127:
                continue
            latency, ttft, tpot = {127: ("MEASURED", 300, 25), 128: ("SINGLE_TOKEN", 231, 0),
                                   129: ("MISSING", 0, 0)}[i]
            sample = dict(At=int(time.time()), GPUs=8, Util=43, KV=50, RPS=17, Latency=latency,
                          TTFT=ttft, TPOT=tpot, Active=1, Healthy=True, Drained=False, Peers=[])
            report = dict(RequestID="sample-" + name, ID=name, Version=1, Sample=sample)
            self.call("/v1/telemetry", report, "observer", 200, '"1"')
            activate = dict(create, RequestID="activate-" + name, Action="ACTIVATE", Version=1)
            self.call("/v1/clusters", activate, "operator", 200, '"1"')
        self.browser("telemetry", "operator")

    def test_persisted_operations(self):
        quota = dict(GPUs=8, RPS=20, InFlight=100)
        directory = "/v1/organization"
        self.call(directory, role="sre", code=403)
        for version, (name, parent, owner) in enumerate(
                [("research", "", ""), ("preview", "research", "operator")]):
            unit = dict(ID=name, Name=name, Parent=parent, Owner=owner, Quota=quota)
            change = dict(RequestID=name, Unit=unit, Version=version)
            self.call(directory, change, "operator", 200, f'"{version}"')
        self.assertEqual(self.call(directory, role="operator")[0]["Version"], 2)
        conflict = dict(change, Version=2, RequestID="over",
                        Unit=dict(unit, Name="over", ID="over"))
        self.call(directory, conflict, "operator", 400, '"2"')

        source = fixture.ROOT / "examples/control"
        bundle = json.loads((source / "bundle.json").read_bytes())
        bundle["Policy"]["Classes"][0]["Output"] = 1
        (self.root / "single-token.json").write_bytes(fixture.packed(bundle))
        manifest = json.loads(subprocess.check_output([
            self.binary, "-mode", "publish", "-config", "control.json", "-credentials", ".",
            "-bundle", "single-token.json"], cwd=self.root))
        planner = self.services["planner"]
        planner.terminate()
        planner.wait(timeout=10)
        endpoint = "/v1/insights/drills"
        payload = dict(RequestID="recover", Snapshot=manifest["Snapshot"], Class="chat",
                       Domains=["idc-a", "power-c"], RPS=35, ThresholdBPS=9900)
        queued, headers = self.call(endpoint, payload, "operator", 202)
        self.assertEqual(queued["State"], "QUEUED")
        self.assertEqual(headers["Location"], endpoint + "/recover")
        self.assertEqual(self.call(headers["Location"])[0]["Records"], [])
        self.services["planner"] = self.start(*planner.args)
        self.wait(lambda: self.call(headers["Location"])[0]["State"] == "DONE")
        records = self.call(headers["Location"])[0]["Records"]
        self.assertEqual([t["Domain"] for t in records], payload["Domains"])
        self.assertTrue(all(t["Result"]["Predicted"]["Logical"] == 1050 for t in records))
        self.assertEqual(self.call(endpoint, payload, "operator", 202)[0], queued)
        self.assertEqual(len(self.call(endpoint)[0]), 1)
        uri = "/v1/insights/partitions"
        # A denied caller may get the 403 before an HTTP/1 client finishes uploading.
        self.call(uri, dict(RequestID="denied"), "auditor", 403)
        self.browser("partitions", "sre")
        result, = self.call(uri, role="auditor")[0]
        self.assertEqual(result["Requester"], "sre")
        self.assertEqual(result["Origin"], "IMPORTED")
        self.assertEqual(result["Verdict"], "CANDIDATE")
        self.assertEqual(result["Pools"], 2000)
        self.assertEqual(sum(result["Assigned"].values()), 100000)
        frozen = json.loads(subprocess.check_output([fixture.ROOT / "bin/scale", "-dump"]))
        review = dict(RequestID=result["RequestID"], Input=frozen)
        self.assertEqual(self.call(uri, review, "sre")[0], result)
        self.assertEqual(self.call(uri, role="auditor")[0], [result])

    def test_approval(self):
        source = fixture.ROOT / "examples/control"
        b = json.loads((source / "bundle.json").read_bytes())
        now = int(time.time())
        b["Snapshot"]["AsOf"] = now
        b["Snapshot"]["Pools"][0]["Prefix"]["chat"][0]["Until"] = now + 600
        b["Calibration"]["Until"] = now + 600
        b["Policy"].update(Guarded=True, MinSamples=1, Observer="observer", AllowStatic=True)
        (self.root / "input.json").write_bytes(fixture.packed(b))
        manifest = json.loads(subprocess.check_output([
            self.binary, "-mode", "publish", "-config", "control.json", "-credentials", ".",
            "-bundle", "input.json"], cwd=self.root))
        self.console(manifest)
        recipe = dict(ID="maintenance", Name="局部排空", Target="east", Trigger="MANUAL",
                      Signal="", Plan="", Version=0, EverySec=0, Enabled=True,
                      Steps=[dict(Kind="DRAIN", When="ALWAYS", DelaySec=0)])
        self.call("/v1/workflows", dict(Action="SAVE", Recipe=recipe, RequestID="save"),
                  "operator", 200, '"0"')
        self.call("/v1/workflows", dict(Action="START", RequestID="start", ID=recipe["ID"],
                  Version=1), "operator", 200, '"1"')
        def execution():
            return self.call("/v1/workflows", role="auditor")[0]["Runs"][0]
        self.wait(lambda: execution()["State"] == "APPROVAL")
        pending = execution()
        denied = dict(RequestID="unauthorized", Action="APPROVE", ID=pending["ID"],
                      Digest=pending["Digest"], Version=pending["Version"])
        self.call("/v1/workflows", denied, "operator", 403, f'"{pending["Version"]}"')
        self.issue("reviewer")
        self.browser("approval", "approver", "reviewer")
        self.wait(lambda: any(c["ID"] == "east" and c["State"] == "DRAINING"
                              for c in self.call("/v1/console", role="auditor")[0]["Clusters"]))
        self.assertEqual(execution()["Reviewer"]["Subject"], "approver")


if __name__ == "__main__":
    unittest.main()
