from contextlib import contextmanager
from concurrent.futures import ThreadPoolExecutor
from email.message import Message
import io
import json
from pathlib import Path
import subprocess
import sys
import tempfile
import time
import unittest
from unittest.mock import patch

from test_profiles import BASE, catalog
from test_site_benchmark import events, wire
from workers import site_calibration as bench


MIX = dict(BASE, workload=[[8, 16], [4096], [8]], inputTokens=4096,
           steps=[4, 8], predictedRPS=8)


class Workload(unittest.TestCase):
    def test_mixed_run_example_uses_whole_cycles_and_binds_engine_identity(self):
        import jsonschema
        sample_run = json.loads(Path("examples/site/benchmark-mixed.json").read_bytes())
        schema = json.loads(Path("examples/site/profiles.schema.json").read_bytes())
        p = bench.validate(sample_run)
        jsonschema.validate(catalog(p), schema)
        self.assertTrue(p["requireEngineIdentity"])
        self.assertEqual(bench.workload(p), [(128, 0, True), (512, 1, False), (256, 0, False), (8192, 0, False)])

    def test_engine_identity_must_be_unique_and_match_the_bound_version(self):
        from workers.site_transport import runtime_headers
        profile = dict(BASE, model="model-A", requireEngineIdentity=True)
        bench.validate_profile(profile)
        headers = Message()
        for k, v in runtime_headers(profile).items():
            headers[k] = v
        headers["Content-Type"] = "text/event-stream"
        headers["X-Inference-Engine"] = "vllm"

        @contextmanager
        def request(*_):
            stream = io.BytesIO(wire(events()))
            stream.headers = headers
            yield stream

        def send():
            return bench._one(profile, None, None, {}, [1]*8, time.monotonic())

        with patch.object(bench, "request", request), patch.object(bench, "measure", return_value={"ttftMs": 1}):
            self.assertEqual(send(), dict(error="deployment-changed"))
            headers["X-Engine-Version"] = profile["version"]
            self.assertEqual(send(), {"ttftMs": 1})
            headers["X-Engine-Version"] = "0.12"
            self.assertEqual(send(), dict(error="deployment-changed"))
            del headers["X-Engine-Version"]
            headers["X-Engine-Version"] = "0.12"
            self.assertEqual(send(), dict(error="deployment-changed"))

    def test_stream_yields_only_metered_cache_hits_and_validated_turn_tokens(self):
        data = list(events())
        for i, frame in enumerate(data[:3]):
            frame["choices"][0]["token_ids"] = [110+i]
        usage = data[-2]["usage"]
        profile = dict(BASE, model="model-A")

        def read(ids):
            times = iter([10000, 30000, 40000, 99000, 105000])
            return bench.measure(io.BytesIO(wire(data)), profile, lambda: next(times), ids)

        for hits in (0, 6):
            usage["prompt_tokens_details"] = dict(cached_tokens=hits)
            ids = []
            value = read(ids)
            self.assertEqual(value, dict(ttftMs=10, tpotMs=15, terminalMs=105, cachedTokens=hits))
            self.assertEqual(ids, [110, 111, 112])
        for bad in (True, 9, -1, 2.5):
            usage["prompt_tokens_details"] = dict(cached_tokens=bad)
            with self.assertRaises(ValueError):
                read([])
        del usage["prompt_tokens_details"]
        self.assertNotIn("cachedTokens", read([]))
        del data[1]["choices"][0]["token_ids"]
        with self.assertRaises(ValueError):
            read([])

    def test_mixed_turns_extend_the_previous_completion_without_recording_tokens(self):
        seen = []

        def send(p, tokens, at, continuation=None):
            seen.append((p["inputTokens"], tokens))
            if continuation is not None:
                continuation.extend([501, 502, 503])
            return dict(ttftMs=10, tpotMs=1, terminalMs=12, cachedTokens=len(tokens))

        with patch.object(bench, "_one", send):
            rows = bench._step(bench.validate_profile(MIX), 4, 5, 0, ())
        self.assertEqual([n for n, _ in seen], [8, 16, 4096, 8])
        self.assertEqual(seen[1][1][:11], seen[0][1]+[501, 502, 503])
        self.assertEqual(seen[0][1][:2], seen[2][1][:2])
        self.assertNotEqual(seen[0][1], seen[3][1])
        self.assertNotIn("501", str(rows))
        self.assertEqual([r["cachedTokens"] for r in rows], [8, 16, 4096, 8])
        run = dict(profile=dict(MIX, steps=[4]), seed=5, incident="chat", holdout=False)
        value = bench.report(run, 10, 11, [rows], "ISOLATED")
        self.assertEqual(bench.verified_reports([value]), [value])
        rows[0]["cachedTokens"] = 9
        with self.assertRaises(ValueError):
            bench.report(run, 10, 11, [rows], "ISOLATED")

    def test_incomplete_cycles_or_impossible_turns_cannot_be_mislabeled(self):
        for change in (dict(workload=[]), dict(workload=[[8, 9], [4096], [8]]),
                       dict(workload=[[8], [7]]), dict(workload=[[1], [4096]]),
                       dict(steps=[2]), dict(workload=[[True], [4096]])):
            with self.subTest(change=change), self.assertRaises(ValueError):
                bench.validate_profile(dict(MIX, **change))


PROFILE = dict(BASE, predictedRPS=4, requireEngineIdentity=True)


def sample(i, profile=PROFILE, *, actual=4, hit=4, ttft=30, source="ISOLATED", **overrides):
    run = dict(profile=profile, seed=i, incident=f"ramp-{i}", holdout=i >= 19)
    run.update(overrides)
    start = 1000 + i*5 if i < 19 else 2000 + (i-19)*5 if i < 24 else 3000 + (i-24)*5
    rows = []
    for rate in profile["steps"]:
        first = ttft if rate <= actual else 110
        row = dict(ttftMs=first, tpotMs=5, terminalMs=first+10)
        if hit is not None:
            row["cachedTokens"] = hit
        rows.append([row]*rate)
        if rate > actual:
            break
    return bench.report(run, start, start+len(rows), rows, source)


class ContinuousCalibration(unittest.TestCase):
    def setUp(self):
        from workers import benchmark_monitor
        self.monitor = benchmark_monitor
        folder = tempfile.TemporaryDirectory()
        self.addCleanup(folder.cleanup)
        self.root = Path(folder.name)
        self.state = self.root/"state.sqlite"
        self.catalog = dict(catalog(PROFILE, error=0), maxAgeSec=10000)
        self.initial = [sample(i) for i in range(24)]

    def refresh(self, reports, now=4600, **changes):
        return self.monitor.refresh(self.state, dict(self.catalog, **changes), reports, now, 3000)

    def test_replay_and_restarts_keep_the_third_split_independent(self):
        initial = self.refresh(self.initial[:18], 1900)
        self.assertEqual(initial["status"], "UNKNOWN")
        complete = self.refresh(self.initial[18:], 2200)
        self.assertEqual(complete["reason"], "missing-validation")
        self.assertEqual(complete["curves"][0]["holdout"]["incidents"], 5)
        new = self.refresh([sample(24)])
        self.assertEqual(self.refresh([sample(24)]+self.initial[::-1]), new)
        self.assertEqual(self.refresh([]), new)
        self.assertEqual(new["mode"], "Advisory")
        self.assertFalse(new["writeEnabled"])
        self.assertNotIn("candidate", new)
        self.assertEqual(new["reason"], "insufficient-confidence")
        audit = new["curves"][0]["validation"]
        self.assertEqual(audit["incidents"], 1)
        self.assertEqual(audit["predicted"], dict(rps=4, ttftMs=30, tpotMs=5, terminalMs=40))
        self.assertEqual(audit["errors"]["rps"]["maxAbs"], 0)
        self.assertAlmostEqual(audit["overAdmissionUpper95"], 0.95)
        self.assertEqual(audit["accuracy"], 1)
        self.assertEqual(audit["rejectionRate"], 0)
        self.assertEqual(self.refresh([], now=4599)["reason"], "clock-regression")

    def test_concurrent_duplicate_delivery_never_counts_or_loses_an_incident(self):
        self.refresh(self.initial)
        with ThreadPoolExecutor(3) as pool:
            outcomes = list(pool.map(self.refresh, [[sample(24)], [sample(25)], [sample(24)]]))
        self.assertTrue(all(r["reason"] == "insufficient-confidence" for r in outcomes))
        self.assertEqual(self.refresh([])["curves"][0]["validation"]["incidents"], 2)

    def test_older_evidence_expires_without_silently_reducing_the_sample(self):
        self.catalog["maxAgeSec"] = 2200
        self.assertEqual(self.refresh(self.initial+[sample(24)], 3199)["until"], 3200)
        self.assertEqual(self.refresh([], 3200)["reason"], "stale-evidence")
        self.assertEqual(self.refresh([sample(25)], 3300)["reason"], "stale-evidence")

    def test_a_ramp_straddling_validation_or_reusing_a_window_is_rejected(self):
        item = sample(24)
        for start, expected in ((2999, "validation-overlap"), (3001, "overlapping-ramps")):
            self.state = self.root/f"state-{start}"
            value = bench.report(dict(item["run"], seed=999, incident="other"), start, start+3,
                                 [s["requests"] for s in item["steps"]], "ISOLATED")
            rows = self.initial + ([item] if start > 3000 else []) + [value]
            self.assertEqual(self.refresh(rows)["reason"], expected)

    def test_risk_bound_uses_incidents_and_never_promotes_even_at_299(self):
        result = self.refresh(self.initial + [sample(i) for i in range(24, 322)])
        self.assertEqual(result["reason"], "insufficient-confidence")
        result = self.refresh([sample(322)])
        self.assertEqual(result["status"], "OBSERVED")
        self.assertNotIn("candidate", result)
        self.assertFalse(result["writeEnabled"])
        stats = result["curves"][0]["validation"]
        self.assertEqual((stats["incidents"], stats["violations"]), (299, 0))
        self.assertAlmostEqual(stats["overAdmissionUpper95"], 0.00996914679)
        self.assertEqual(self.refresh([], 5000)["reason"], "expired-catalog")

    def test_rejection_over_admission_and_zero_safe_incident_are_all_counted(self):
        result = self.refresh(self.initial+[sample(24, actual=6), sample(25, actual=0)])
        self.assertEqual(result["status"], "UNKNOWN")
        audit = result["curves"][0]["validation"]
        self.assertEqual(audit["incidents"], 2)
        self.assertEqual(audit["overAdmissionRate"], .5)
        self.assertAlmostEqual(audit["overAdmissionUpper95"], .974679434)
        self.assertEqual(audit["rejectionRate"], 1/3)
        self.assertEqual(audit["accuracy"], 0)
        self.assertEqual(audit["errors"]["rps"]["maxAbs"], 4)
        self.assertEqual(audit["observedRange"]["rps"], [0, 6])
        self.assertEqual(self.refresh([]), result)

    def test_deployment_change_and_conflicting_replays_remain_invalid_on_restart(self):
        for i, (value, reason) in enumerate([
            (sample(25, dict(PROFILE, model="changed")), "deployment-changed"),
            (sample(25, dict(PROFILE, engine="sglang")), "deployment-changed"),
            (sample(25, dict(PROFILE, version="0.12")), "deployment-changed"),
            (sample(25, dict(PROFILE, runtime=dict(BASE["runtime"], revision=9))), "deployment-changed"),
            (sample(24, hit=1), "incident-conflict"), (sample(25, seed=23), "duplicate-incident"),
            (sample(25, holdout=False), "holdout-overlap"), (sample(25, source="CPU_FIXTURE"), "non-isolated"),
            (sample(19, incident="late", seed=150), "frozen-fit"),
        ]):
            with self.subTest(reason=reason):
                self.state = self.root/f"state-{i}"
                self.refresh(self.initial+[sample(24)])
                self.assertEqual(self.refresh([value])["reason"], reason)
                self.assertEqual(self.refresh([])["reason"], reason)

    def test_changing_back_to_old_catalog_does_not_revive_the_campaign(self):
        self.refresh(self.initial)
        self.assertEqual(self.refresh([], revision=12)["reason"], "catalog-mismatch")
        self.assertEqual(self.refresh([])["reason"], "catalog-mismatch")

    def test_invalid_digest_incomplete_transport_and_changed_stream_fail_closed(self):
        broken = sample(24)
        broken["digest"] = "sha256:" + "f"*64
        for i, (value, expected) in enumerate([
            (broken, "invalid-evidence"),
            (bench.report(broken["run"], 3000, 3001, [[dict(error="transport")]], "ISOLATED"), "incomplete-ramp"),
            (bench.report(broken["run"], 3000, 3001, [[dict(error="deployment-changed")]], "ISOLATED"), "deployment-changed"),
        ]):
            with self.subTest(reason=expected):
                self.state = self.root/f"state-{i}"
                self.assertEqual(self.refresh(self.initial+[value])["reason"], expected)
                self.assertEqual(self.refresh([])["reason"], expected)

    def test_watcher_observes_new_arrivals_and_expires_even_without_new_data(self):
        from argparse import Namespace
        inbox = self.root/"watch"
        inbox.mkdir()
        args = Namespace(state=self.state, output=self.root/"latest.json", as_of=None, verify_from=3000,
                         inbox=inbox, reports=[], interval_sec=1, catalog=self.root/"catalog.json")
        args.catalog.write_text(json.dumps(self.catalog))
        for i, item in enumerate(self.initial):
            (inbox/f"{i}.json").write_text(json.dumps(item))
        outcomes = []

        def tick(_):
            outcomes.append(json.loads(args.output.read_bytes())["reason"])
            if len(outcomes) == 1:
                (inbox/"next.json").write_text(json.dumps(sample(24)))
            elif len(outcomes) == 3:
                raise KeyboardInterrupt

        with patch.object(self.monitor, "time") as clock, patch("sys.stdout", new=io.StringIO()):
            clock.time.side_effect = [2500, 3400, 5000]
            clock.sleep.side_effect = tick
            with self.assertRaises(KeyboardInterrupt):
                self.monitor.collect(args)
        self.assertEqual(outcomes, ["missing-validation", "insufficient-confidence", "expired-catalog"])

    def test_drift_checks_each_ramp_and_distinguishes_unknown_cache_from_zero(self):
        for i, (change, expected) in enumerate([
            (dict(hit=0), "cache-drift"), (dict(hit=None), "cache-unobserved"),
            (dict(ttft=60), "latency-drift"), (dict(actual=2), "rate-drift"),
        ]):
            with self.subTest(change=change):
                self.state = self.root/f"state-{i}"
                value = self.refresh(self.initial+[sample(24, **change), sample(25)])
                self.assertEqual(value["reason"], expected)
                self.assertNotIn("candidate", value)
                self.assertEqual(value["curves"][0]["validation"]["incidents"], 2)

    def test_mixed_workload_cache_drift_cannot_hide_behind_long_context(self):
        self.catalog = dict(catalog(MIX, error=0), maxAgeSec=10000, maxDriftPct=20)
        samples = [sample(i, MIX, actual=8) for i in range(25)]
        last = samples[-1]
        steps = [step["requests"] for step in last["steps"]]
        steps[0][0] = dict(steps[0][0], cachedTokens=0)
        samples[-1] = bench.report(last["run"], last["start"], last["end"], steps, "ISOLATED")
        value = self.refresh(samples)
        self.assertEqual(value["reason"], "cache-drift")
        strata = value["curves"][0]["cache"]
        self.assertEqual({(v["inputTokens"], v["turn"]) for v in strata}, {(8, 1), (16, 2), (4096, 1)})
        self.assertEqual(strata[0]["trainingHitRate"], 0.5)
        self.assertEqual(strata[0]["validationHitRate"], 0.25)

    def test_cli_collects_published_files_and_refreshes_an_expired_campaign(self):
        inbox = self.root/"inbox"
        inbox.mkdir()
        spec, output = self.root/"catalog.json", self.root/"monitor.json"
        spec.write_text(json.dumps(self.catalog))
        cmd = [sys.executable, "-B", "-m", "workers.site_benchmark", "monitor", "--catalog", spec,
               "--state", self.state, "--inbox", inbox, "--verify-from", "3000", "--output", output]

        def run(now):
            process = subprocess.run(cmd + ["--as-of", str(now)], capture_output=True)
            self.assertEqual(process.returncode, 2, process.stderr)
            self.assertTrue(output.exists(), process.stderr)
            value = json.loads(output.read_bytes())
            self.assertEqual(json.loads(process.stdout)["digest"], value["digest"])
            return value

        for i, sample_data in enumerate(self.initial):
            (inbox/f"{i}.json").write_text(json.dumps(sample_data))
        self.assertEqual(run(2300)["reason"], "missing-validation")
        (inbox/"24.json").write_text(json.dumps(sample(24)))
        value = run(3200)
        self.assertEqual(value["reason"], "insufficient-confidence")
        self.assertEqual(run(3200), value)
        self.assertEqual(run(5000)["reason"], "expired-catalog")
        (inbox/"bad.json").write_text("{")
        self.assertEqual(run(5100)["reason"], "unreadable-input")
