import copy
import json
from pathlib import Path
import subprocess
import sys
import tempfile
import unittest

from workers import site_calibration as benchmark


BASE = dict(key="short", source="lab", model="chat", engine="vllm", version="0.11",
            hardwareDigest="sha256:" + "1"*64, configDigest="sha256:" + "2"*64,
            runtime=dict(version="v3", revision=7, tokenizerDigest="sha256:" + "3"*64,
                         templateDigest="sha256:" + "4"*64),
            steps=[2, 4, 6], seconds=1, maxInFlight=8, maxBatch=4,
            deadlineMs=1000, ttftMs=100, tpotMs=30, inputTokens=8, outputTokens=3,
            sharedPrefixTokens=2, vocabStart=100, vocabSize=100,
            predictedMs=20, predictedTPOT=4, predictedRPS=6)

def catalog(*profiles, error=1):
    return dict(revision=11, until=5000, holdoutFrom=2000, maxAgeSec=1600, maxDriftPct=25,
                profiles=[dict(profile=p, errorRPS=error) for p in profiles])


def ramp(index, profile=BASE, *, group=0, rate=4, ttft=30, tpot=5, origin="ISOLATED", **changes):
    holdout = index >= 19
    start = (2000 if holdout else 1000) + (index % 19)*5 + group*100
    ident = group*100 + index
    run = dict(profile=profile, incident=f"incident-{ident}", holdout=holdout, seed=ident)
    run.update(changes)
    points = []
    for rps in profile["steps"]:
        first = ttft if rps <= rate else 101
        row = dict(ttftMs=first, tpotMs=tpot, terminalMs=first+tpot*(profile["outputTokens"]-1))
        points.append([row]*(rps*profile["seconds"]))
        if rps > rate:
            break
    return benchmark.report(run, start, start+len(points), points, origin)


def series(profile=BASE, **kwargs):
    return [ramp(i, profile, **kwargs) for i in range(24)]


class BenchmarkIdentity(unittest.TestCase):
    def test_batch_cap_is_bound_to_the_report_and_legacy_format_still_combines(self):
        try:
            batch = benchmark.combine(series())
        except ValueError:
            self.fail("a declared scheduler batch limit must be accepted")
        self.assertEqual(batch["offlineMargin"]["ErrorRPS"], 2)
        old = dict(BASE)
        del old["maxBatch"]
        self.assertEqual(len(benchmark.combine(series(old))["Measurements"]), 24)
        for value in (0, -1, True, 1.0, 20001):
            with self.subTest(value=value), self.assertRaises(ValueError):
                ramp(0, dict(BASE, maxBatch=value))

    def test_recomputed_report_rejects_type_confusion_or_truncated_failed_step(self):
        old = dict(BASE)
        del old["maxBatch"]
        reports = series(old)
        for bad in (1, 1.0):
            broken = copy.deepcopy(reports)
            broken[0]["steps"][0]["passed"] = bad
            with self.subTest(bad=bad), self.assertRaises(ValueError):
                benchmark.combine(broken)
        item = reports[0]
        steps = [s["requests"] for s in item["steps"]]
        steps[-1] = steps[-1][:1]
        reports[0] = benchmark.report(item["run"], item["start"], item["end"], steps, "ISOLATED")
        with self.assertRaises(ValueError):
            benchmark.combine(reports)


class ProfileCLI(unittest.TestCase):
    def invoke(self, reports, catalog_data, as_of=2300):
        with tempfile.TemporaryDirectory() as folder:
            work = Path(folder)
            inputs = work / "catalog.json"
            output = work / "result.json"
            inputs.write_text(json.dumps(catalog_data))
            paths = []
            for index, value in enumerate(reports):
                path = work / f"{index}.json"
                path.write_text(json.dumps(value))
                paths.append(path)
            command = [sys.executable, "-B", "-m", "workers.site_benchmark", "profile",
                       "--catalog", inputs, "--as-of", str(as_of), "--output", output, *paths]
            result = subprocess.run(command, capture_output=True)
            self.assertTrue(output.exists(), result.stderr)
            report = json.loads(output.read_bytes())
            self.assertEqual(json.loads(result.stdout)["status"], report["status"])
            self.assertEqual(result.returncode, 0 if report["status"] == "CANDIDATE" else 2)
            self.assertEqual(json.loads(inputs.read_bytes()), catalog_data)
            return report

    def test_command_preserves_independent_curves_and_proposes_only_tighter_limits(self):
        long = dict(BASE, inputTokens=128, outputTokens=8, sharedPrefixTokens=0, maxInFlight=16)
        large = dict(BASE, key="wide", maxBatch=12, configDigest="sha256:" + "5"*64)
        reports = series() + series(long, group=1, ttft=42) + series(large, group=2, rate=6)
        result = self.invoke(reports[::-1], catalog(BASE, long, large))
        self.assertEqual(result["status"], "CANDIDATE")
        self.assertEqual(len(result["curves"]), 3)
        small, longer, wide = result["curves"]
        self.assertEqual(small["profile"], BASE)
        self.assertEqual(longer["profile"], long)
        self.assertEqual(wide["profile"], large)
        self.assertEqual(small["training"], dict(start=1000, end=1093, incidents=19))
        self.assertEqual(small["holdout"], dict(start=2000, end=2023, incidents=5))
        self.assertEqual([(p["rps"], p["attempts"], p["passed"], p["good"], p["requests"])
                          for p in small["steps"]], [(2, 24, 24, 48, 48), (4, 24, 24, 96, 96), (6, 24, 0, 0, 144)])
        self.assertEqual(small["steps"][0]["p99"], dict(ttftMs=30, tpotMs=5, terminalMs=40))
        self.assertEqual(longer["steps"][0]["p99"]["ttftMs"], 42)
        self.assertEqual(wide["steps"][-1]["passed"], 24)
        self.assertEqual(small["baselineError"]["rps"]["maxAbs"], 2)
        self.assertEqual(small["fittedError"]["rps"]["maxAbs"], 0)
        self.assertEqual(small["baselineError"]["ttftMs"]["maxAbs"], 10)
        self.assertEqual(small["fittedError"]["ttftMs"]["maxAbs"], 0)
        plan = result["candidate"]
        self.assertEqual((plan["expectedRevision"], plan["revision"], plan["until"]), (11, 12, 2600))
        self.assertEqual(plan["updates"][0]["profileDigest"], small["profileDigest"])
        self.assertEqual([(x["maxRPS"], x["safeRPS"], x["ttftMs"], x["tpotMs"])
                          for x in plan["updates"]], [(4, 2, 30, 5), (4, 2, 42, 5), (6, 4, 30, 5)])
        self.assertNotIn("requests\":[", json.dumps(result, separators=(",", ":")))
        self.assertEqual(self.invoke(reports, catalog(BASE, long, large)), result)

    def test_fixture_cannot_produce_a_candidate(self):
        result = self.invoke(series(origin="CPU_FIXTURE"), catalog(BASE))
        self.assertEqual(result["status"], "UNKNOWN")
        self.assertNotIn("candidate", result)

    def test_older_training_evidence_future_holdouts_and_expired_catalog_fail_closed(self):
        for now, until, reason in [(2600, 5000, "stale-evidence"), (2022, 5000, "future-evidence"),
                                   (2300, 2300, "expired-catalog")]:
            with self.subTest(reason=reason):
                result = self.invoke(series(), dict(catalog(BASE), until=until), now)
                self.assertEqual(result["reason"], reason)
                self.assertNotIn("candidate", result)

    def test_switching_runtime_or_reusing_incidents_across_workloads_is_rejected(self):
        other = dict(BASE, inputTokens=18)
        for changed in (ramp(23, other, group=1, incident="incident-0"),
                        ramp(23, other, group=1, seed=0),
                        ramp(23, dict(other, runtime=dict(other["runtime"], revision=8)), group=1),
                        ramp(23, dict(other, configDigest="sha256:"+"a"*64), group=1),
                        ramp(23, other, group=1, holdout=False)):
            with self.subTest(changed=changed["digest"]):
                result = self.invoke(series()+series(other, group=1)[:-1]+[changed], catalog(BASE, other))
                self.assertEqual(result["status"], "UNKNOWN")
                self.assertNotIn("candidate", result)

    def test_any_failed_cell_withholds_the_entire_update_and_keeps_error_evidence(self):
        other = dict(BASE, maxInFlight=4)
        for field, replacement, reason in [
            ("rps", dict(rate=2), "rate-drift"),
            ("ttftMs", dict(ttft=50), "latency-drift"),
            ("tpotMs", dict(tpot=9), "latency-drift"),
        ]:
            with self.subTest(field=field):
                samples = series()[:-1] + [ramp(23, **replacement)]
                result = self.invoke(samples + series(other, group=1), catalog(BASE, other))
                self.assertEqual(result["reason"], reason)
                self.assertNotIn("candidate", result)
                curve = next(c for c in result["curves"] if c["profile"] == BASE)
                self.assertEqual(curve["fitted"]["ttftMs"], 30)
                self.assertEqual(curve["fitted"]["rps"], 4)
                self.assertGreater(curve["fittedError"][field]["maxAbs"], 0)

    def test_no_prediction_from_missing_sparse_or_unbound_profiles(self):
        old = dict(BASE)
        old.pop("runtime")
        for data, expected, reason in [
            (series(), catalog(BASE, dict(BASE, maxInFlight=4)), "missing-profile"),
            (series()[1:], catalog(BASE), "insufficient-calibration"),
            (series()[:-1], catalog(BASE), "insufficient-holdout"),
            (series(old), catalog(old), "unbound-profile"),
            (series(), catalog(BASE, error=3), "no-tested-rate"),
        ]:
            with self.subTest(reason=reason):
                result = self.invoke(data, expected)
                self.assertEqual(result["reason"], reason)
                self.assertNotIn("candidate", result)


class ProfileReadback(unittest.TestCase):
    def setUp(self):
        from workers import profiles
        self.profiles = profiles

    def test_exact_lookup_requires_a_pinned_result_and_current_catalog(self):
        data = catalog(BASE)
        result = self.profiles.evaluate(data, series(), 2300)
        with tempfile.TemporaryDirectory() as folder:
            work = Path(folder)
            report, inputs = work/"report.json", work/"catalog.json"
            config = work/"config.json"
            inputs.write_text(json.dumps(data))
            report.write_text(json.dumps(result))
            for i, (now, requested, pinned, reason) in enumerate([
                (2599, BASE, result["digest"], None),
                (2600, BASE, result["digest"], "expired-candidate"),
                (2200, BASE, result["digest"], "future-evidence"),
                (2400, dict(BASE, inputTokens=9), result["digest"], "out-of-domain"),
                (2400, BASE, "sha256:" + "1"*64, "report-mismatch"),
                (2400, BASE, result["digest"], "catalog-mismatch"),
                (2400, BASE, result["digest"], "report-mismatch"),
            ]):
                with self.subTest(reason=reason):
                    revision = 12 if reason == "catalog-mismatch" else 11
                    inputs.write_text(json.dumps(dict(data, revision=revision)))
                    if reason == "report-mismatch" and pinned == result["digest"]:
                        result["candidate"]["updates"][0]["safeRPS"] = 99
                        report.write_text(json.dumps(result))
                    config.write_text(json.dumps(dict(ramp(0)["run"], profile=requested)))
                    output = work/f"update-{i}.json"
                    cmd = [sys.executable, "-B", "-m", "workers.site_benchmark", "lookup",
                           "--as-of", str(now), "--report", report, "--catalog", inputs, "--config", config,
                           "--digest", pinned, "--output", output]
                    readback = subprocess.run(cmd, capture_output=True)
                    self.assertTrue(output.is_file(), readback.stderr)
                    value = json.loads(output.read_bytes())
                    if reason:
                        self.assertEqual(readback.returncode, 2)
                        self.assertEqual(value, dict(status="UNKNOWN", reason=reason))
                    else:
                        self.assertEqual(readback.returncode, 0)
                        self.assertEqual(value["update"]["safeRPS"], 2)
                        self.assertEqual(value["until"], 2600)

    def test_step_diagnostics_keep_lower_level_latency_regressions_visible(self):
        samples = series()
        for i, sample in enumerate(samples):
            points = [s["requests"] for s in sample["steps"]]
            first = 20 if i < 19 else 29
            points[0] = [dict(ttftMs=first, tpotMs=5, terminalMs=first+10)] * 2
            samples[i] = benchmark.report(sample["run"], sample["start"], sample["end"], points, "ISOLATED")
        result = self.profiles.evaluate(catalog(BASE), samples, 2300)
        self.assertEqual(result.get("reason"), "latency-drift")
        step = result["curves"][0]["steps"][0]
        self.assertEqual((step["trainingP99"]["ttftMs"], step["holdoutP99"]["ttftMs"]), (20, 29))
        self.assertNotIn("candidate", result)

    def test_candidate_does_not_loosen_a_conservative_baseline_or_mutate_inputs(self):
        p = dict(copy.deepcopy(BASE), predictedMs=55, predictedTPOT=9, predictedRPS=4)
        source = catalog(p)
        samples = series(p, rate=6)
        before = copy.deepcopy((source, samples))
        result = self.profiles.evaluate(source, samples, 2300)
        self.assertEqual(result["status"], "CANDIDATE")
        change = result["candidate"]["updates"][0]
        self.assertEqual((change["maxRPS"], change["ttftMs"], change["tpotMs"]), (4, 55, 9))
        result["curves"][0]["profile"]["runtime"]["revision"] = 99
        self.assertEqual((source, samples), before)

    def test_different_declared_batch_caps_cannot_share_one_scheduler_digest(self):
        changed = dict(BASE, key="larger", maxBatch=8)
        result = self.profiles.evaluate(catalog(BASE, changed), series()+series(changed, group=1), 2300)
        self.assertEqual(result["status"], "UNKNOWN")
        self.assertNotIn("candidate", result)

    def test_rate_comparison_uses_the_effective_candidate_after_reserve_and_rounding(self):
        result = self.profiles.evaluate(catalog(BASE), series(), 2300)
        base = result["curves"][0]["baselineError"]["rps"]
        self.assertEqual(base.get("overestimates"), 5)
        self.assertEqual(base["medianRateRatio"], 1.5)
        safe = result["candidate"]["updates"][0]["holdoutError"]["rps"]
        self.assertEqual(safe["overestimates"], 0)
        self.assertEqual(safe["medianRateRatio"], 0.5)
        self.assertEqual((safe["minSigned"], safe["maxSigned"]), (-2, -2))

    def test_incomplete_ramps_and_non_isolated_sources_are_identified(self):
        rows = series()
        base = rows[-1]
        incomplete = benchmark.report(base["run"], base["start"], base["end"], [[{"error": "transport"}]], "ISOLATED")
        for report, reason in [(incomplete, "incomplete-ramp"), (ramp(23, origin="CPU_FIXTURE"), "non-isolated"),
                               (rows[0], "duplicate-incident")]:
            with self.subTest(reason=reason):
                result = self.profiles.evaluate(catalog(BASE), rows[:-1]+[report], 2300)
                self.assertEqual(result.get("reason"), reason)
                self.assertNotIn("candidate", result)

    def test_catalog_example_replays_a_complete_set_of_isolated_report_shapes(self):
        path = Path("examples/site/profiles.json")
        self.assertTrue(path.is_file())
        data = json.loads(path.read_bytes())
        reports = []
        for group, item in enumerate(data["profiles"]):
            profile = item["profile"]
            for index in range(24):
                sample = ramp(index, profile, group=group, rate=2)
                start = 1799999800 + (index-19)*16 + group*8
                reports.append(benchmark.report(sample["run"], start, start+6,
                                                [s["requests"] for s in sample["steps"]], "ISOLATED"))
        result = self.profiles.evaluate(data, reports, 1800000000)
        self.assertEqual(result["status"], "CANDIDATE")
        self.assertEqual([v["safeRPS"] for v in result["candidate"]["updates"]], [1, 1])

    def test_catalog_schema_and_runtime_reject_unknown_or_out_of_range_fields(self):
        import jsonschema
        path = Path("examples/site/profiles.schema.json")
        self.assertTrue(path.is_file())
        schema = json.loads(path.read_bytes())
        jsonschema.validate(json.loads(path.with_name("profiles.json").read_bytes()), schema)
        for data in (dict(catalog(BASE), revision=2**53-1), dict(catalog(BASE), maxAgeSec=True),
                     dict(catalog(BASE), maxDriftPct=101), catalog(dict(BASE, maxBatch=20001)),
                     catalog(dict(BASE, prompt="private")), catalog(BASE, error=-1)):
            with self.subTest(data=data):
                with self.assertRaises(jsonschema.ValidationError):
                    jsonschema.validate(data, schema)
                self.assertEqual(self.profiles.evaluate(data, series(), 2300)["status"], "UNKNOWN")

    def test_resealed_update_cannot_expand_capacity_or_shrink_time_budgets(self):
        import hashlib
        from workers.evidence import encode

        baseline = catalog(BASE)
        result = self.profiles.evaluate(baseline, series(), 2300)
        for patch in (dict(safeRPS=4), dict(safeRPS=1), dict(maxRPS=7), dict(errorRPS=0),
                      dict(ttftMs=19), dict(tpotMs=31), dict(terminalMs=True)):
            with self.subTest(patch=patch):
                modified = copy.deepcopy(result)
                del modified["digest"]
                modified["candidate"]["updates"][0].update(patch)
                modified["digest"] = "sha256:" + hashlib.sha256(encode(modified)).hexdigest()
                read = self.profiles.lookup(baseline, modified, modified["digest"], BASE, 2301)
                self.assertEqual(read["status"], "UNKNOWN")
                self.assertNotIn("update", read)

    def test_report_timing_must_cover_the_visible_tokens_and_the_scheduled_steps(self):
        samples = series()
        item = samples[0]
        points = [s["requests"] for s in item["steps"]]
        for elapsed, last in [(2, 40), (3, 37)]:
            with self.subTest(elapsed=elapsed, last=last):
                points[0][0] = dict(ttftMs=30, tpotMs=5, terminalMs=last)
                invalid = benchmark.report(item["run"], 1000, 1000+elapsed, points, "ISOLATED")
                result = self.profiles.evaluate(catalog(BASE), [invalid]+samples[1:], 2300)
                self.assertEqual(result.get("reason"), "invalid-timing")

    def test_a_single_ramp_cannot_straddle_the_calendar_split(self):
        reports = series()
        result = self.profiles.evaluate(dict(catalog(BASE), holdoutFrom=2001), reports, 2300)
        self.assertEqual(result.get("reason"), "holdout-overlap")
        sample = reports[0]
        earlier = benchmark.report(sample["run"], 1003, 1006, [s["requests"] for s in sample["steps"]], "ISOLATED")
        overlap = self.profiles.evaluate(catalog(BASE), [earlier]+reports[1:], 2300)
        self.assertEqual(overlap.get("reason"), "overlapping-ramps")
