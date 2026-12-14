import asyncio
import json
import unittest

from sdk.infershift_runtime import BoundEngine, Runtime


class Readiness(unittest.IsolatedAsyncioTestCase):
    async def test_generation_never_enters_a_cold_or_replaced_runtime(self):
        runtime = Runtime.from_loaded("chat", "v1", 1, b"a", b"b", lambda x: x)
        started, release = [], asyncio.Event()

        async def warm(app, current, scope):
            started.append(current)
            await release.wait()
            return True

        async def app(scope, receive, send):
            await send(dict(type="http.response.start", status=200, headers=[]))
            await send(dict(type="http.response.body", body=b""))

        gate = BoundEngine(app, lambda: runtime, warmup=warm)

        async def check(path="/health"):
            replies = []

            async def send(event):
                replies.append(event)

            async def receive():
                raise AssertionError("read a client body before readiness")

            await gate(dict(type="http", method="GET" if path == "/health" else "POST",
                            path=path), receive, send)
            return replies[0]

        self.assertEqual((await check())["status"], 503)
        self.assertEqual((await check("/v1/completions"))["status"], 503)
        await asyncio.sleep(0)
        self.assertEqual(started, [runtime])
        release.set()
        await asyncio.sleep(0)
        self.assertEqual(dict((await check())["headers"])[b"x-infershift-warm"], b"ready")
        runtime = Runtime.from_loaded("chat", "v1", 1, b"a", b"b", lambda x: x)
        self.assertEqual((await check())["status"], 503)

    async def test_warmup_requires_three_consecutive_complete_fast_generations(self):
        from workers.site_warmup import GenerationWarmup
        runtime = Runtime.from_loaded("chat", "v1", 1, b"a", b"b", lambda x: x)
        observations = []

        async def app(scope, receive, send):
            self.assertEqual(scope["path"], "/v1/completions")
            self.assertNotIn(b"client-private", repr(scope).encode())
            self.assertEqual(len(json.loads((await receive())["body"])["prompt"]), 256)
            await send(dict(type="http.response.start", status=200,
                            headers=[(b"content-type", b"text/event-stream")]))
            if len(observations) == 2:
                await send(dict(type="http.response.body", body=b"data: [DONE]\n\n"))
                return
            for i in range(16):
                row = dict(model="chat", id="a", choices=[dict(index=0, text="x",
                           logprobs=dict(tokens=["x"]), finish_reason="length" if i == 15 else None)])
                await send(dict(type="http.response.body", more_body=True,
                                body=b"data: "+json.dumps(row).encode()+b"\n\n"))
            row = dict(model="chat", id="a", choices=[], usage=dict(prompt_tokens=256, completion_tokens=16))
            await send(dict(type="http.response.body", body=b"data: "+json.dumps(row).encode()+b"\n\ndata: [DONE]\n\n"))

        probe = GenerationWarmup(observe=observations.append, concurrency=1)
        self.assertTrue(await probe(app, runtime, dict(headers=[(b"x", b"client-private")])))
        self.assertEqual(len(observations), 6)
        self.assertIn("error", observations[2])
        self.assertTrue(all(set(x) <= {"error", "ttftMs", "tpotMs", "terminalMs", "bufferedTokens"} for x in observations))

    async def test_slow_valid_stream_resets_warmup(self):
        from workers.site_warmup import GenerationWarmup
        rows = iter([35, 34, 8031, 32, 32, 32])
        observed = []

        class Probe(GenerationWarmup):
            async def sample(self, app, runtime, scope, index):
                return dict(ttftMs=next(rows), tpotMs=22, terminalMs=400)

        self.assertTrue(await Probe(observe=observed.append, concurrency=1)(None, None, {}))
        self.assertEqual(len(observed), 6)

    async def test_first_batch_latency_is_not_hidden_by_single_request_probes(self):
        from workers.site_warmup import GenerationWarmup
        active = peak = 0
        samples = []

        class Probe(GenerationWarmup):
            async def sample(self, app, runtime, scope, index):
                nonlocal active, peak
                active += 1
                peak = max(active, peak)
                await asyncio.sleep(0)
                active -= 1
                return dict(ttftMs=1195 if index == 4 else 40, tpotMs=22, terminalMs=1500)

        self.assertTrue(await Probe(observe=samples.append)(None, None, {}))
        self.assertEqual(peak, 4)
        self.assertEqual(len(samples), 3 + 4 * 4)
