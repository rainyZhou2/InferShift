import unittest
from pathlib import Path
from tempfile import TemporaryDirectory

from workers.evidence import compile_batch
from workers.outbox import Outbox
from workers.sources import ranges
from workers.watermarks import capture


def part(i):
    ingress, row = divmod(i, 256)
    pool = (125 * ingress + row % 125) % 2000
    route = (f"edge-{ingress:02d}/pool-{pool:04d}/class-{row//125:02d}" if i < 4096
             else f"protected/class-{i-4096:02d}")
    client, gateway, engine = (f"{kind}-{i}" for kind in ("client", "gateway", "engine"))
    base = dict(boot="first", logical=f"logical-{i}", seq=1)
    return dict(route=route, model="chat", group="stable", target=f"release-{pool}", revision=1,
                sources=[[client, "first", 1, 2], [gateway, "first", 1, 1], [engine, "first", 1, 1]],
                events=[
                    dict(base, source=client, kind="arrival", timeMs=1000, deadlineMs=4000),
                    dict(base, source=gateway, kind="attempt", timeMs=1010, attempt=1),
                    dict(base, source=engine, kind="execution", timeMs=1020, attempt=1, work=f"work-{i}",
                         inputTokens=10, hitTokens=4, generatedTokens=3),
                    dict(base, source=client, kind="terminal", timeMs=1150, attempt=1, outputTokens=3,
                         firstMs=1100, lastMs=1140, outcome="delivered") | {"seq": 2},
                ])


class LargeEvidence(unittest.TestCase):
    def test_plan_window_keeps_all_routes_protected_classes_and_sources(self):
        streams = [part(i) for i in range(4160)]
        requirements = dict(ID="plan", Digest="sha256:" + "a" * 64, NextEnd=31, TTFTms=250, TPOTms=100,
                            Groups=sorted(row["route"] for row in streams), MinSamples=1)
        batch = dict(kind="events", streams=streams, plan="plan", outputs=["plan"], cluster="observer",
                     generation=2, start=1, end=31, watermark=35, healthy=True)
        tasks = list(compile_batch(batch, bytes(32), lambda _: requirements))
        self.assertEqual(len(tasks), 1)
        endpoint, body, _ = tasks[0]
        self.assertEqual(endpoint, "/v1/plans/plan/windows")
        self.assertTrue(body["mature"])
        self.assertEqual((body["samples"], body["delivered"]), (4160, 4160))
        self.assertEqual([g["Route"] for g in body["groups"]], requirements["Groups"])
        self.assertEqual(len(body["streams"]), 12480)
        with TemporaryDirectory() as folder:
            path = Path(folder) / "spool"
            out = Outbox(path)
            out.enqueue("first", "hash", tasks, capture(batch, bytes(32), tasks))
            out.db.close()
            out = Outbox(path)
            self.addCleanup(out.db.close)
            self.assertEqual(len(out.status()["streams"]), 12480)
            delivered = []
            out.flush(lambda *args: delivered.append(args), 42)
            self.assertEqual(delivered, tasks)

    def test_source_limit_and_gaps_fail_closed(self):
        rows = [[f"source-{i}", "boot", 1, 3] for i in range(16384)]
        batch = dict(streams=[dict(sources=rows)])
        self.assertEqual(len(ranges(batch)), 16384)
        rows.append(["source-extra", "boot", 1, 3])
        with self.assertRaises(ValueError):
            ranges(batch)
        rows[-1] = ["source-9999", "boot", 5, 6]
        with self.assertRaises(ValueError):
            ranges(batch)

    def test_incomplete_large_window_cannot_be_mature(self):
        streams = [part(i) for i in range(300)]
        requirements = dict(ID="plan", Digest="sha256:" + "a" * 64, NextEnd=31, TTFTms=250, TPOTms=100,
                            Groups=sorted(row["route"] for row in streams), MinSamples=1)
        batch = dict(kind="events", streams=streams[:-1], plan="plan", outputs=["plan"], cluster="observer",
                     generation=2, start=1, end=31, watermark=35, healthy=True)
        _, body, _ = next(compile_batch(batch, bytes(32), lambda _: requirements))
        self.assertFalse(body["mature"])


class PlanningContracts(unittest.TestCase):
    def test_atomic_decision_shard_and_observer_boundaries(self):
        try:
            from jsonschema import Draft202012Validator
            import yaml
        except ImportError:
            self.skipTest("requires jsonschema and PyYAML")
        import json
        root = Path(__file__).resolve().parent.parent
        api = yaml.safe_load((root / "contracts/openapi.yaml").read_text())
        schema = api["components"]["schemas"]
        decision = json.loads((root / "examples/decision.json").read_text())
        decision.update(mode="Guarded", atomicDigest="sha256:" + "0" * 64)
        decision["steps"] = decision["steps"][:1]
        limits = decision["steps"][0]["limits"]
        limits[:] = [dict(limits[0], pool=f"pool-{i%2000}", ingress=f"edge-{i%16}", trafficClass=f"class-{i//2000}")
                     for i in range(4096)]
        verify = Draft202012Validator(schema["Decision"])
        self.assertTrue(verify.is_valid(decision))
        limits.append(limits[-1])
        self.assertFalse(verify.is_valid(decision))
        limits.pop()
        del decision["atomicDigest"]
        self.assertFalse(verify.is_valid(decision))

        def response(path):
            return api["paths"][path]["get"]["responses"]["200"]["content"]["application/json"]["schema"]
        shards = response("/v1/evidence/{digest}")["properties"]["AtomicShards"]
        shard = shards["items"]["properties"]["Routes"]
        groups = response("/v1/plans/{planId}/requirements")["properties"]["Groups"]
        entries = response("/v1/plans/{plan}/execution")["properties"]["Entries"]
        digest = "sha256:" + "1" * 64
        for prop, maximum, make in [
            (shards, 2000, lambda i: dict(Ingress=f"edge-{i}", Routes=[f"edge-{i}/pool-{i}/chat"],
                                           Charges=dict(link=1), Digest=digest)),
            (shard, 256, lambda i: f"edge/pool-{i}/chat"),
            (groups, 4160, lambda i: f"edge/pool-{i}/chat" if i < 4096 else f"protected/class-{i}"),
            (schema["Window"]["properties"]["streams"], 16384,
             lambda i: dict(source=f"source-{i}", boot="boot", first=1, last=3)),
            (schema["Window"]["properties"]["groups"], 4160,
             lambda i: dict(Route=f"route-{i}", Samples=1, Delivered=1, Joint=1, TTFT=20, TPOT=10)),
            (entries, 4096, lambda i: dict(Route=f"route-{i}", GrantID=f"grant-{i}", Status="PENDING", IntentRPS=1, Seq=1)),
        ]:
            bounds = Draft202012Validator(prop)
            rows = [make(i) for i in range(maximum)]
            self.assertTrue(bounds.is_valid(rows))
            self.assertFalse(bounds.is_valid(rows + [make(maximum)]))
