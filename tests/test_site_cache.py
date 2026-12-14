import copy
import json
from pathlib import Path
import subprocess
import sys
import tempfile
import unittest

from sdk.infershift_cache import PrefixEncoder, replay

A, B, C, SCOPE = (c*64 for c in "abc1")


def reset(seq=1, generation=1):
    return dict(seq=seq, generation=generation, atMs=100+seq, event="RESET")


def store(seq, block, parent="", until=400, remote=False):
    row = dict(seq=seq, atMs=100+seq, generation=1, event="STORE", block=block, parent=parent,
               tokens=16, untilMs=until, tier="HBM")
    if remote:
        row.update(tier="EXTERNAL", wireBytes=800, memoryBytes=1024)
    return row


def replica(*events, slot=1, generation=1):
    return dict(slot=slot, generation=generation, binding=SCOPE, keyEpoch=3, watermarkMs=200,
                lastSeq=1+len(events), events=[reset(), *events])


def sample(*replicas):
    return dict(kind="cache.replay.v1", atMs=200, binding=SCOPE, keyEpoch=3, inputTokens=51, maxReuseTokens=48,
                chain=[dict(block=b, tokens=16) for b in (A, B, C)], prefillTokensPerSecond=1000,
                replicas=list(replicas), transfer=dict(wireBytesPerSecond=100000, queueMs=2, rttMs=1,
                                                      budgetBytes=10000, memoryBytes=8192))


class CacheReplay(unittest.TestCase):
    def test_prefix_stops_at_first_gap_and_cannot_borrow_from_another_replica(self):
        missing = replica(store(2, A), store(3, C, B), slot=2)
        isolated = replica(store(2, B, A), store(3, C, B))
        data = sample(missing, isolated)
        report = replay(data)
        self.assertEqual(report["status"], "REPLAY_ONLY")
        self.assertEqual([(r["slot"], r["localTokens"], r["recomputeTokens"], r["recomputeMs"])
                          for r in report["replicas"]], [(1, 0, 51, 51), (2, 16, 35, 35)])
        self.assertNotIn(A, json.dumps(report))
        self.assertNotIn(SCOPE, json.dumps(report))
        data["replicas"].reverse()
        self.assertEqual(replay(data), report)

    def test_ancestor_eviction_replacement_and_generation_reset_never_revive_children(self):
        evict = dict(event="EVICT", atMs=104, block=A, generation=1, seq=4)
        start = [store(2, A), store(3, B, A)]
        for tail, generation, expected in [
            ([], 1, 32), ([evict], 1, 0), ([evict, store(5, A)], 1, 16),
            ([reset(4, 2)], 2, 0), ([reset(4, 2), dict(store(5, A), generation=2)], 2, 16),
        ]:
            with self.subTest(tail=tail):
                data = sample(replica(*start, *tail, generation=generation))
                self.assertEqual(replay(data)["replicas"][0]["localTokens"], expected)

    def test_wrong_binding_key_epoch_lineage_expired_or_partial_block_gets_no_credit(self):
        r = replica(store(2, A), store(3, B, A))
        for item, expected in [
            (dict(r, binding="2"*64), 0), (dict(r, keyEpoch=4), 0),
            (replica(store(2, A, until=200)), 0), (replica(store(2, A), store(3, B, C)), 16),
            (replica(store(2, A), dict(store(3, B, A), tokens=10)), 16),
        ]:
            with self.subTest(item=item):
                self.assertEqual(replay(sample(item))["replicas"][0]["localTokens"], expected)
        for ceiling, expected in [(0, 0), (15, 0), (16, 16), (31, 16), (32, 32)]:
            data = dict(sample(r), maxReuseTokens=ceiling)
            self.assertEqual(replay(data)["replicas"][0]["localTokens"], expected)

    def test_external_cost_is_projected_separately_and_charged_once_per_block(self):
        data = sample(replica(store(2, A), store(3, B, A, remote=True), store(4, C, B, remote=True)))
        row, = replay(data)["replicas"]
        self.assertEqual((row["localTokens"], row["recomputeTokens"], row["recomputeMs"]), (16, 35, 35))
        self.assertEqual(row["projection"], dict(reuseTokens=48, externalTokens=32, wireBytes=1600,
                          memoryBytes=2048, transferMs=19, recomputeTokens=3, totalMs=22, savedMs=13))
        data["transfer"]["budgetBytes"] = 800
        self.assertEqual(replay(data)["replicas"][0]["projection"]["savedMs"], 5)
        data["transfer"]["wireBytesPerSecond"] = 10000
        self.assertIsNone(replay(data)["replicas"][0]["projection"])
        del data["transfer"]
        self.assertIsNone(replay(data)["replicas"][0]["projection"])

    def test_both_tiers_must_survive_until_projected_use_and_fit_transfer_budget(self):
        for local, external, memory, budget in [(211, 400, 1024, 800), (400, 211, 1024, 800),
                                                (400, 400, 1023, 800), (400, 400, 1024, 799)]:
            data = sample(replica(store(2, A, until=local), store(3, B, A, external, True)))
            data["transfer"].update(memoryBytes=memory, budgetBytes=budget)
            with self.subTest(data=data):
                self.assertIsNone(replay(data)["replicas"][0]["projection"])

    def test_gaps_stale_watermarks_untrusted_fields_and_invalid_bounds_fail_closed(self):
        base = sample(replica(store(2, A), store(3, B, A)))
        for section, patch in [
            ("root", dict(kind="unknown")), ("root", dict(tokens=[1])),
            ("root", dict(inputTokens=48)), ("root", dict(prefillTokensPerSecond=False)),
            ("root", dict(replicas=base["replicas"]*2)), ("root", dict(chain=base["chain"][:1]*2)),
            ("root", dict(binding="user")), ("replica", dict(lastSeq=4)), ("replica", dict(generation=2)),
            ("replica", dict(watermarkMs=199)), ("event", dict(atMs=201)), ("event", dict(atMs=100)),
            ("event", dict(seq=4)), ("event", dict(generation=2)), ("event", dict(prompt="secret")),
            ("event", dict(tier="EXTERNAL")), ("event", dict(untilMs=103)), ("event", dict(tokens=0)),
            ("event", dict(block=A)), ("transfer", dict(rttMs=-1)), ("transfer", dict(wireBytesPerSecond=0)),
        ]:
            data = copy.deepcopy(base)
            r = data["replicas"][0]
            {"root": data, "replica": r, "event": r["events"][-1], "transfer": data["transfer"]}[section].update(patch)
            with self.subTest(section=section, patch=patch), self.assertRaises(ValueError):
                replay(data)

    def test_keyed_fingerprints_bind_parent_runtime_sharing_domain_and_rotation(self):
        context = dict(model=A, tokenizer=B, template=C, adapter=A, position=B, layout=C, sharing=A)
        encoder = PrefixEncoder(b"x"*32, 3, **context)
        first = encoder.block(B, 16)
        second = encoder.block(B, 16, first)
        self.assertNotEqual(first, second)
        self.assertNotEqual(first, B)
        self.assertNotEqual(first, encoder.block(B, 15))
        self.assertEqual(first, PrefixEncoder(b"x"*32, 3, **context).block(B, 16))
        for changes in [dict(epoch=4), dict(key=b"y"*32), *({k:"4"*64} for k in context)]:
            changed = PrefixEncoder(**(dict(key=b"x"*32, epoch=3, **context) | changes))
            self.assertNotEqual(changed.binding, encoder.binding)
            self.assertNotEqual(changed.block(B, 16), first)
        with self.assertRaises(ValueError):
            PrefixEncoder(b"x", 3, **context)
        with self.assertRaises(ValueError):
            encoder.block("prompt", 16)

    def test_cli_accepts_replay_sample_and_rejects_invalid_inputs_without_logging_the_payload(self):
        with tempfile.TemporaryDirectory() as folder:
            path = Path(folder) / "sample.json"

            def run(raw):
                path.write_text(raw)
                return subprocess.run([sys.executable, "-B", "-m", "sdk.infershift_cache", str(path)],
                                      text=True, capture_output=True, timeout=5)

            data = sample(replica(store(2, A)))
            result = run(json.dumps(data))
            self.assertEqual(result.returncode, 0, result.stderr)
            self.assertTrue(result.stdout)
            self.assertEqual(json.loads(result.stdout)["replicas"][0]["recomputeTokens"], 35)
            for raw in ['{"secret"', json.dumps(dict(data, secret="private")),
                        '{"kind":"secret",' + json.dumps(data)[1:]]:
                failure = run(raw)
                self.assertNotEqual(failure.returncode, 0)
                self.assertNotIn("secret", failure.stdout + failure.stderr)
                self.assertEqual(json.loads(failure.stdout), {"status":"UNKNOWN"})

    def test_distributed_example_validates_and_conserves_tokens(self):
        import jsonschema
        path = Path("examples/site")
        self.assertTrue((path / "cache.json").is_file())
        data = json.loads((path / "cache.json").read_text())
        schema = json.loads((path / "cache.schema.json").read_text())
        jsonschema.validate(data, schema)
        with self.assertRaises(jsonschema.ValidationError):
            jsonschema.validate(dict(data, prompt="forbidden"), schema)
        rows = replay(data)["replicas"]
        self.assertEqual([(r["localTokens"], r["recomputeTokens"]) for r in rows], [(16, 35), (0, 51)])
        self.assertEqual(rows[0]["projection"]["totalMs"], 22)

    def test_time_and_lineage_evidence_explains_cold_or_unprofitable_paths(self):
        data = sample(replica(store(2, A, until=350), store(3, B, A, until=300), store(4, C, B, remote=True)))
        data["transfer"]["wireBytesPerSecond"] = 10000
        row, = replay(data)["replicas"]
        self.assertEqual((row["localAgeMs"], row["localUntilMs"]), (98, 300))
        self.assertEqual((row["localStop"], row["transferStatus"]), ("EXTERNAL", "NO_SAVING"))
        for event, expected in [(store(2, A, parent=B), "LINEAGE"), (store(2, B, A), "MISSING"),
                                (store(2, A, until=199), "EXPIRED")]:
            row, = replay(sample(replica(event)))["replicas"]
            self.assertEqual(row["localStop"], expected)
            self.assertIsNone(row["localAgeMs"])
            self.assertIsNone(row["localUntilMs"])
        for stamp, expected in [(dict(keyEpoch=5), "KEY_EPOCH"), (dict(binding=B), "BINDING")]:
            row, = replay(sample(replica(store(2, A)) | stamp))["replicas"]
            self.assertEqual(row["localStop"], expected)
        for policy, expected in [(dict(memoryBytes=1023), "MEMORY"), (dict(budgetBytes=799), "WIRE"),
                                 (dict(queueMs=100), "EXPIRES"), (dict(wireBytesPerSecond=100000), "PROJECTED")]:
            query = dict(data, transfer=data["transfer"] | policy)
            row, = replay(query)["replicas"]
            self.assertEqual(row["transferStatus"], expected)

    def test_equal_cost_has_no_projected_saving_and_ties_prefer_less_data(self):
        data = sample(replica(store(2, A), store(3, B, A, remote=True)))
        data["transfer"]["queueMs"] = 7
        row, = replay(data)["replicas"]
        self.assertIsNone(row["projection"])
        self.assertEqual(row["transferStatus"], "NO_SAVING")
        data = sample(replica(store(2, A), store(3, B, A, remote=True),
                              dict(store(4, C, B, remote=True), wireBytes=1600)))
        row, = replay(data)["replicas"]
        self.assertEqual(row["projection"]["wireBytes"], 800)
