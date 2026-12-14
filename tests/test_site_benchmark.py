import copy
import io
import json
from pathlib import Path
import ssl
import tempfile
import time
import unittest
from concurrent.futures import Future
from unittest.mock import Mock, patch

from test_site_pipeline import Engine, local_tls

PROFILE = dict(key="engine-a", source="lab", model="model-A", engine="vllm", version="0.11",
               hardwareDigest="sha256:" + "1"*64, configDigest="sha256:" + "2"*64,
               steps=[2], seconds=1, maxInFlight=2, deadlineMs=1000, ttftMs=500, tpotMs=100,
               inputTokens=8, outputTokens=3, sharedPrefixTokens=2, vocabStart=100, vocabSize=100,
               predictedMs=40, predictedTPOT=20, predictedRPS=3)
RUN = dict(profile=PROFILE, incident="east-june", holdout=False, seed=7)


def events():
    for i in range(3):
        yield dict(id="gen-1", model="model-A", choices=[dict(index=0, text="private",
                   finish_reason=None if i < 2 else "length", logprobs=dict(tokens=["x"]))])
    yield dict(id="gen-1", model="model-A", choices=[], usage=dict(prompt_tokens=8, completion_tokens=3))
    yield "[DONE]"


def wire(data):
    return b"".join(b"data: " + (e if isinstance(e, str) else json.dumps(e)).encode() + b"\n\n" for e in data)


class SSE(Engine):
    # Send each token immediately. Nagle can otherwise batch the 8 ms frames
    # behind a delayed ACK, hiding their spacing from the TLS client.
    disable_nagle_algorithm = True

    def do_POST(self):
        if self.path != "/v1/completions" or self.headers.get("Authorization") != "Bearer isolated":
            self.send_error(400)
            return
        data = json.loads(self.rfile.read(int(self.headers["Content-Length"])))
        if not data["stream"] or data["max_tokens"] != 3 or len(data["prompt"]) != 8:
            self.send_error(400)
            return
        self.send_response(200)
        self.send_header("Content-Type", "text/event-stream")
        for key, value in getattr(self.server, "identity", {}).items():
            self.send_header(key, value)
        self.end_headers()
        for item in events():
            try:
                self.wfile.write(wire([item]))
                self.wfile.flush()
            except (ConnectionResetError, BrokenPipeError, ssl.SSLEOFError):
                if not getattr(self.server, "expect_disconnect", False):
                    raise
                return
            time.sleep(.008)


class Benchmark(unittest.TestCase):
    def setUp(self):
        import workers.site_calibration as module
        self.b = module

    def test_completed_requests_free_capacity_out_of_order_without_reordering_results(self):
        slow = Mock(spec=Future)
        slow.done.return_value = False
        completed = [Future(), Future()]
        expected = [dict(ttftMs=i, tpotMs=1, terminalMs=i+2) for i in (40, 2, 3)]
        slow.result.return_value = expected[0]
        for future, row in zip(completed, expected[1:]):
            future.set_result(row)
        pending = iter([slow, *completed])

        def submit(*args):
            item = next(pending)
            if item is completed[-1]:
                slow.done.return_value = True
            return item

        with patch.object(self.b, "ThreadPoolExecutor") as pool, patch.object(self.b, "time") as clock:
            pool.return_value.__enter__.return_value.submit.side_effect = submit
            clock.monotonic.return_value = 0
            rows = self.b._step(PROFILE, 3, 10, 0, ())
        self.assertEqual(rows, expected)

    def test_stop_on_earlier_error_even_when_another_request_completes_successfully(self):
        # Both finish between two scheduler ticks.
        a, b = Future(), Future()
        good = dict(ttftMs=1, tpotMs=1, terminalMs=3)

        def submit(*args):
            if worker.submit.call_count == 1:
                return a
            a.set_result({"error": "transport"})
            b.set_result(good)
            return b

        with patch.object(self.b, "ThreadPoolExecutor") as pool, patch.object(self.b, "time") as clock:
            worker = pool.return_value.__enter__.return_value
            worker.submit.side_effect = submit
            clock.monotonic.return_value = 0
            rows = self.b._step(PROFILE, 3, 10, 0, ())
        self.assertEqual(rows, [{"error": "transport"}, good])
        self.assertEqual(worker.submit.call_count, 2)

    def test_client_backpressure_reasons_are_not_capacity_evidence(self):
        cfg = dict(RUN, profile=dict(PROFILE, steps=[1, 2]))
        good = dict(ttftMs=1, tpotMs=1, terminalMs=3)
        for reason in ("overflow", "inflight-limit", "schedule-lag", "dispatch-timeout",
                       "invalid-stream", "usage-mismatch"):
            row = dict(error=reason)
            result = self.b.report(cfg, 10, 12, [[good], [row]], "ISOLATED")
            self.assertEqual(result["status"], "UNKNOWN")
            self.assertNotIn("measurement", result)
        with patch.object(self.b, "time") as clock:
            clock.monotonic.side_effect = [0, 0, 0.51]
            self.assertEqual(self.b._step(PROFILE, 2, 1, 0, ()), [{"error": "schedule-lag"}])
        self.assertEqual(self.b._one(PROFILE, None, None, {}, [], time.monotonic()-2),
                         {"error": "dispatch-timeout"})

    def test_capacity_limit_drains_submitted_requests_in_order(self):
        outstanding = Mock(spec=Future)
        outstanding.done.return_value = False
        good = dict(ttftMs=1, tpotMs=1, terminalMs=3)
        outstanding.result.return_value = good
        with patch.object(self.b, "ThreadPoolExecutor") as pool, patch.object(self.b, "time") as clock:
            pool.return_value.__enter__.return_value.submit.return_value = outstanding
            clock.monotonic.return_value = 0
            rows = self.b._step(dict(PROFILE, maxInFlight=1), 2, 10, 0, ())
        self.assertEqual(rows, [good, {"error": "inflight-limit"}])
        outstanding.result.assert_called_once()

    def test_sustained_load_requires_one_rate_and_keeps_total_request_limit(self):
        import jsonschema
        catalog = json.loads(Path("examples/site/profiles.schema.json").read_bytes())
        schema = {"$schema": catalog["$schema"], "$defs": catalog["$defs"], "$ref": "#/$defs/profile"}
        for seconds, rates in [(1860, [10]), (3600, [5]), (180, [1, 2])]:
            p = dict(PROFILE, steps=rates, seconds=seconds)
            jsonschema.validate(p, schema)
            self.b.validate_profile(p)
        for seconds, rates in [(181, [1, 2]), (3601, [1])]:
            p = dict(PROFILE, steps=rates, seconds=seconds)
            with self.assertRaises(jsonschema.ValidationError):
                jsonschema.validate(p, schema)
            with self.assertRaises(ValueError):
                self.b.validate_profile(p)
        with self.assertRaises(ValueError):
            self.b.validate_profile(dict(PROFILE, steps=[11], seconds=1860))

    def test_client_measures_visible_timing_ignores_usage_and_final_frame_for_tpot(self):
        times = iter([10000, 30000, 40000, 99000, 105000])
        value = self.b.measure(io.BytesIO(wire(events())), PROFILE, lambda:next(times))
        self.assertEqual((value["ttftMs"], value["tpotMs"], value["terminalMs"]), (10, 15, 105))
        self.assertNotIn("private", str(value))

    def test_vllm_partial_character_needs_visible_flush_and_uses_visible_timing(self):
        for index in (0, 1):
            data = list(events())
            for i in (index, index+1):
                choice = data[i]["choices"][0]
                choice.update(token_ids=[100+i])
                choice["logprobs"]["text_offset"] = [7 * index]
            empty, flush = [data[j]["choices"][0] for j in (index, index+1)]
            empty["text"] = ""
            empty["logprobs"]["tokens"] = ["\ufffd"]
            flush["logprobs"]["tokens"] = ["\ufffd"]
            flush["text"] = "云"
            times = iter([10000, 30000, 40000, 99000, 105000])
            result = self.b.measure(io.BytesIO(wire(data)), PROFILE, lambda: next(times))
            self.assertEqual(result, dict(ttftMs=10 if index else 30, tpotMs=30 if index else 10,
                                          terminalMs=105, bufferedTokens=1))
            self.assertEqual(self.b.report(RUN, 10, 11, [[result, result]], "ISOLATED")["status"], "OBSERVED")
            for mutation in ("offset", "opaque", "ids", "hidden", "sglang", "reasoning", "usage"):
                changed = copy.deepcopy(data)
                partial = changed[index]["choices"][0]
                after = changed[index+1]["choices"][0]
                p = PROFILE
                if mutation == "offset":
                    after["logprobs"]["text_offset"] = [55]
                if mutation == "opaque":
                    after["logprobs"]["tokens"] = ["x"]
                if mutation == "ids":
                    partial.pop("token_ids")
                if mutation == "hidden":
                    partial["logprobs"]["tokens"] = ["hidden"]
                if mutation == "sglang":
                    p = dict(PROFILE, engine="sglang")
                if mutation == "reasoning":
                    changed[3]["usage"]["completion_tokens_details"] = {"reasoning_tokens": 1}
                if mutation == "usage":
                    changed[3]["usage"]["completion_tokens"] = 2
                with self.subTest(mutation=mutation), self.assertRaises(ValueError):
                    self.b.measure(io.BytesIO(wire(changed)), p, lambda: time.monotonic_ns()//1000)

    def test_vllm_disables_suppression_and_distinguishes_stream_from_usage_errors(self):
        from contextlib import contextmanager
        from email.message import Message
        data = list(events())

        @contextmanager
        def request(uri, context, headers, path, timeout, raw):
            body = json.loads(raw)
            self.assertFalse(body["skip_special_tokens"])
            self.assertTrue(body["return_token_ids"])
            stream = io.BytesIO(wire(data))
            stream.headers = Message()
            stream.headers["Content-Type"] = "text/event-stream"
            yield stream

        with patch.object(self.b, "request", request):
            data[-2]["usage"]["completion_tokens"] = 4
            self.assertEqual(self.b._one(PROFILE, None, None, {}, [], time.monotonic()), {"error": "usage-mismatch"})
            data[0]["choices"][0]["text"] = ""
            self.assertEqual(self.b._one(PROFILE, None, None, {}, [], time.monotonic()), {"error": "invalid-stream"})

    def test_buffered_token_counts_cannot_hide_impossible_timing_or_unsafe_output(self):
        row = dict(ttftMs=10, tpotMs=11, terminalMs=20, bufferedTokens=1)
        value = self.b.report(RUN, 10, 11, [[row]*2], "ISOLATED")
        self.assertEqual(self.b.verified_reports([value]), [value])
        for number in (True, 0, 2, 3, -1):
            with self.subTest(number=number), self.assertRaises(ValueError):
                self.b.report(RUN, 10, 11, [[dict(row, bufferedTokens=number)]*2], "ISOLATED")
        invalid = self.b.report(RUN, 10, 11, [[dict(row, terminalMs=19)]*2], "ISOLATED")
        with self.assertRaisesRegex(self.b.Rejected, "invalid-timing"):
            self.b.verified_reports([invalid])
        with self.assertRaises(ValueError):
            self.b.report(dict(RUN, profile=dict(PROFILE, engine="sglang")), 10, 11, [[row]*2], "ISOLATED")

    def test_reject_truncation_cross_model_mixed_identity_bad_count_or_missing_finish(self):
        for mutation in ("eof", "missing-finish", "wrong-count", "id", "model", "error", "hidden"):
            data = list(events())
            if mutation == "eof":
                data.pop()
            elif mutation == "missing-finish":
                data[2]["choices"][0]["finish_reason"] = None
            elif mutation == "wrong-count":
                data[3]["usage"]["completion_tokens"] = 4
            elif mutation == "error":
                data[2]["error"] = {"message": "business"}
            elif mutation == "hidden":
                data[0]["choices"][0]["text"] = ""
            else:
                data[1][mutation] = "other"
            clock = iter(range(10000, 100000, 10000))
            with self.subTest(mutation=mutation), self.assertRaises(ValueError):
                self.b.measure(io.BytesIO(wire(data)), PROFILE, lambda:next(clock))

    def test_open_loop_tls_benchmark_compiles_single_incident(self):
        with tempfile.TemporaryDirectory() as folder:
            d = Path(folder)
            (d / "benchmark.token").write_text("isolated")
            server, thread = local_tls(d, SSE)
            try:
                result = self.b.live(RUN, f"https://127.0.0.1:{server.server_port}", d)
            finally:
                server.shutdown()
                server.server_close()
                thread.join(3)
        self.assertEqual(result["status"], "OBSERVED")
        self.assertEqual(result["measurement"]["ActualRPS"], 2)
        self.assertGreater(result["measurement"]["ActualTPOT"], 1)
        self.assertEqual(len(result["steps"][0]["requests"]), 2)
        self.assertNotIn("isolated", str(result))
        self.assertNotIn("private", str(result))

    def test_zero_safe_step_and_client_overflow_do_not_produce_positive_rates(self):
        profile = dict(PROFILE, steps=[2, 3])
        for row in (dict(ttftMs=800, tpotMs=1, terminalMs=900), dict(error="overflow")):
            result = self.b.report(dict(RUN, profile=profile), 100, 102, [[row, row]], "CPU_FIXTURE")
            self.assertEqual(result["status"], "UNKNOWN")
            self.assertNotIn("measurement", result)

    def test_bound_model_identity_checked_on_every_real_stream(self):
        from urllib.parse import urlsplit
        runtime = dict(version="v3", revision=7, tokenizerDigest="sha256:" + "1"*64, templateDigest="sha256:" + "2"*64)
        profile = self.b.validate(dict(RUN, profile=dict(PROFILE, runtime=runtime)))
        with tempfile.TemporaryDirectory() as folder:
            d = Path(folder)
            server, thread = local_tls(d, SSE)
            try:
                server.identity = {"X-Model-Version": "v3", "X-Deployment-Revision": "7",
                                   "X-Tokenizer-Digest": runtime["tokenizerDigest"],
                                   "X-Chat-Template-Digest": runtime["templateDigest"]}
                args = (profile, urlsplit(f"https://127.0.0.1:{server.server_port}"),
                        ssl.create_default_context(cafile=d/"ca.crt"), {"Authorization": "Bearer isolated"}, [2]*8)
                self.assertIn("ttftMs", self.b._one(*args, time.monotonic()))
                server.expect_disconnect = True
                server.identity["X-Deployment-Revision"] = "8"
                self.assertEqual(self.b._one(*args, time.monotonic()), {"error": "transport"})
            finally:
                server.shutdown()
                server.server_close()
                thread.join(3)

    def test_holdouts_cannot_leak_or_reuse_a_single_ramp_as_multiple_incidents(self):
        reports = []
        for i in range(4):
            row = dict(ttftMs=25, tpotMs=2, terminalMs=29)
            bad = dict(ttftMs=510, tpotMs=2, terminalMs=520)
            config = dict(RUN, incident=f"i-{i}", seed=i, holdout=i == 3, profile=dict(PROFILE, steps=[2, 3]))
            reports.append(self.b.report(config, 100 + 5*i, 103 + 5*i, [[row, row], [bad]*3], "ISOLATED"))
        batch = self.b.combine(reports)
        self.assertEqual(batch["MeasurementSource"], "lab")
        self.assertEqual(len(batch["Measurements"]), 4)
        self.assertEqual(batch["Measurements"][0], dict(Key="engine-a", Incident="i-0", At=103,
                         Holdout=False, PredictedMS=40, ActualMS=25, PredictedTPOT=20, ActualTPOT=2,
                         PredictedRPS=3, ActualRPS=2))
        self.assertEqual(batch["offlineMargin"]["status"], "UNKNOWN")
        for change in ("replayed", "retimed", "profile", "synthetic", "digest", "withdrawn"):
            altered = copy.deepcopy(reports)
            if change == "replayed":
                altered.append(altered[0])
            elif change == "retimed":
                altered[0]["end"] = 115
            elif change == "profile":
                altered[1]["run"]["profile"]["inputTokens"] = 10
            elif change == "synthetic":
                altered[2]["origin"] = "CPU_FIXTURE"
            elif change == "digest":
                altered[0]["measurement"]["ActualRPS"] = 999
            else:
                altered.pop()
            with self.subTest(change=change), self.assertRaises(ValueError):
                self.b.combine(altered)

    def test_reproducible_workload_varies_only_unshared_prefix(self):
        a, b = [self.b.prompt(PROFILE, 7, i) for i in (0, 1)]
        self.assertEqual(a[:2], b[:2])
        self.assertNotEqual(a[2:], b[2:])
        self.assertEqual(a, self.b.prompt(PROFILE, 7, 0))


class Command(unittest.TestCase):
    def test_fixture_runs_without_network_and_cannot_be_combined_as_real_data(self):
        import subprocess
        import sys
        with tempfile.TemporaryDirectory() as d:
            out = Path(d) / "fixture.json"
            cmd = [sys.executable, "-B", "tools/site_benchmark.py"]
            result = subprocess.run(cmd + ["fixture", "--output", out], capture_output=True)
            self.assertEqual(result.returncode, 0, result.stderr)
            data = json.loads(out.read_bytes())
            self.assertEqual(data["origin"], "CPU_FIXTURE")
            self.assertEqual(data["measurement"]["ActualRPS"], 2)
            self.assertEqual([s["passed"] for s in data["steps"]], [True, True, False])
            self.assertNotEqual(subprocess.run(cmd + ["combine", *([out]*4), "--output", Path(d) / "measure"],
                                               capture_output=True).returncode, 0)

    def test_live_requires_explicit_isolated_endpoint(self):
        import subprocess
        import sys
        result = subprocess.run([sys.executable, "-B", "tools/site_benchmark.py", "live",
                                 "--config", "examples/site/benchmark.json"], capture_output=True)
        self.assertNotEqual(result.returncode, 0)
        self.assertIn(b"--confirm-isolated", result.stderr)

    def test_installed_benchmark_has_no_fixture_mode_and_refuses_unapproved_runs(self):
        import subprocess
        import sys
        result = subprocess.run([sys.executable, "-B", "-m", "workers.site_benchmark", "--help"], capture_output=True)
        self.assertEqual(result.returncode, 0, result.stderr)
        self.assertNotIn(b"fixture", result.stdout)
        live = subprocess.run([sys.executable, "-B", "-m", "workers.site_benchmark", "live"], capture_output=True)
        self.assertIn(b"--confirm-isolated", live.stderr)
