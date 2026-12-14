"""Check maintenance on the router's own namespace without serving traffic."""
import json
import unittest
from urllib.error import HTTPError

import yaml

import integration as fixture


class RouterGC(fixture.Integration):
    test_edge = test_guarded = None

    def test_router_collector_before_readiness(self):
        for role in ("gateway", "engine", "control"):
            self.issue(role)
        cfg = yaml.safe_load((fixture.ROOT / "deploy/router/values.yaml").read_text())["config"]
        endpoints = json.loads((self.root / "gw-b.json").read_bytes())["Endpoints"]
        cfg.update(Endpoints=endpoints, Control=self.urls["api"], Gateway=self.urls["gw-b"], Guarded=True)
        cfg["Regional"]["Backends"]["replica-a"]["URL"] = "https://" + fixture.address()
        (self.root / "router.json").write_bytes(fixture.packed(cfg))
        probes = fixture.address()
        router = self.start(self.binary.with_name("router"), "-config", "router.json", "-credentials", ".",
                            "-listen", fixture.address(), "-probes", probes)
        url = "http://" + probes
        self.wait(lambda: router.poll() is None and self.collector_ready(url))
        with self.client.open(url + "/metrics", timeout=2) as response:
            self.assertIn(b"infershift_router_queue_depth 0", response.read())
        # Maintenance must not grant admission in the absence of a signed projection.
        with self.assertRaises(HTTPError) as failure:
            self.client.open(url + "/readyz", timeout=2)
        self.assertEqual(failure.exception.code, 503)
        failure.exception.close()


if __name__ == "__main__":
    unittest.main()
