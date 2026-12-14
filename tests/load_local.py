"""End-to-end summary visibility through the real mTLS API, planner and local etcd.

Only the private fixture endpoints are reachable. Counts describe synthetic cluster
summaries, not inference traffic. No token or temporary path appears in the report.
"""
from concurrent.futures import ThreadPoolExecutor
import json
import math
import time
import unittest

import integration as fixture


class Load(fixture.Integration):
    test_guarded = test_edge = None

    def token(self, role):
        cached = getattr(self, "tokens", {})
        if role in cached:
            return cached[role]
        return super().token(role)

    def read_all(self):
        after = ""
        rows = {}
        while True:
            page = self.call("/v1/fleet?after=" + after, role="auditor")[0]
            for item in page["Clusters"]:
                self.assertNotIn(item["ID"], rows)
                rows[item["ID"]] = item
            after = page["Next"]
            if not after:
                return rows

    def report(self, i):
        result = self.call("/v1/telemetry", self.messages[i], "observer", 200, '"1"')[0]
        self.assertEqual(result["ID"], self.messages[i]["ID"])
        return time.monotonic()

    def test_summary_visibility(self):
        self.tokens = {role: self.token(role) for role in ["operator", "observer", "auditor"]}
        results = []
        counts = {}
        with ThreadPoolExecutor(max_workers=8) as pool:
            for factor in (1, 2, 3):
                n = 100 * factor
                for i in range(n - 100, n):
                    key = f"site-{i:03d}"
                    cfg = dict(ID=key, Name=key, Region=f"region-{i//5}", Pool=f"pool-{i}",
                               Engine="vllm", Source="observer", LatE3=0, LonE3=0)
                    cmd = dict(RequestID="register-" + key, Action="REGISTER", AlarmID="",
                               Version=0, Config=cfg, Rules=dict(Util=90, KV=90, TTFT=1000, TPOT=60))
                    self.call("/v1/clusters", cmd, "operator", 200, '"0"')
                    counts[key] = 0
                for turn in range(2):
                    # Use an identical second-resolution event timestamp for the entire burst.
                    time.sleep(1.01)
                    watermark = int(time.time())
                    sample = dict(At=watermark, GPUs=800, Util=75, KV=65, RPS=1000,
                                  TTFT=270, TPOT=20, Active=3, Healthy=True, Drained=False, Peers=[])
                    self.messages = [dict(RequestID=f"report-{factor}-{turn}-{key}", ID=key,
                                          Version=1, Sample=sample) for key in counts]
                    start = time.monotonic()
                    latency = sorted(round(1000 * (t - start)) for t in pool.map(self.report, range(n)))
                    # Replay the same key after multiple peer writes. It must not advance history.
                    self.report(n - 1)
                    rows = self.read_all()
                    visible = math.ceil(1000 * (time.time() - watermark))
                    self.assertEqual(rows.keys(), counts.keys())
                    for key, row in rows.items():
                        counts[key] += 1
                        self.assertEqual(len(row["History"]), counts[key])
                        self.assertEqual(row["History"][-1]["At"], watermark)
                        self.assertEqual(row["Events"][0]["Action"], "REGISTER")
                    self.assertLessEqual(visible, 10000)
                    results.append(dict(sites=n, window=turn+1, summaryAckP99MS=latency[math.ceil(n*.99)-1],
                                        allVisibleWithinMS=visible, verifiedHistories=len(rows)))
        print(json.dumps(dict(mode="local-mTLS", store="etcd", physicalGPUs=0, inferenceRequests=0,
                              sent=sum(counts.values()), duplicateSubmissions=6, windows=results)))


if __name__ == "__main__":
    unittest.main()
