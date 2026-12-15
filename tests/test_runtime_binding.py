import hashlib
import json
import unittest

from sdk.infershift_runtime import BoundEngine, Runtime


class RuntimeBinding(unittest.IsolatedAsyncioTestCase):
    def setUp(self):
        self.calls, self.tokens = [], []

        async def tokenizer(query):
            self.tokens.append(query)
            return [2, 5]

        async def engine(scope, receive, send):
            self.calls.append(await receive())
            await send({"type": "http.response.start", "status": 200, "headers": self.headers})
            await send({"type": "http.response.body", "body": b"data: [DONE]\\n\\n"})

        self.headers = []
        self.live = Runtime.from_loaded("chat", "v1", 1, b"tok", b"template", tokenizer)
        self.wrapper = BoundEngine(engine, lambda: self.live, slots=1)
        self.query = dict(model="chat", messages=[dict(role="user", content="text")],
                          tools=[dict(type="function")], max_tokens=10)

    async def dispatch(self, path, body=None):
        sent = []
        async def send(event):
            sent.append(event)
        raw = json.dumps(body or self.query).encode()
        async def receive():
            return {"type": "http.request", "body": raw}
        await self.wrapper({"type": "http", "method": "POST", "path": path}, receive, send)
        return sent

    async def test_template_and_usage_are_bound_to_loaded_runtime(self):
        start, body = await self.dispatch("/tokenize")
        self.assertEqual(start["status"], 200)
        self.assertEqual(json.loads(body["body"]), dict(count=2, tokens=[2, 5]))
        self.assertEqual(self.tokens, [self.query])
        self.assertFalse(self.calls)
        first, end = await self.dispatch("/v1/chat/completions")
        self.assertEqual(dict(first["headers"])[b"x-tokenizer-digest"],
                         b"sha256:" + hashlib.sha256(b"tok").hexdigest().encode())
        self.assertEqual(dict(first["headers"])[b"x-chat-template-digest"],
                         b"sha256:" + hashlib.sha256(b"template").hexdigest().encode())
        self.assertEqual(json.loads(self.calls[0]["body"]), self.query)
        self.assertEqual(end["body"], b"data: [DONE]\\n\\n")

    async def test_reject_mismatch_and_unready(self):
        self.assertEqual((await self.dispatch("/tokenize", dict(model="other")))[0]["status"], 400)
        self.assertFalse(self.calls)
        self.headers = [(b"X-model-version", b"stale")]
        result = await self.dispatch("/v1/chat/completions")
        self.assertEqual(result[0]["status"], 503)
        self.assertNotIn(b"data:", result[1]["body"])
        self.live = None
        self.assertEqual((await self.dispatch("/tokenize"))[0]["status"], 503)

    async def test_reload_during_tokenization_discards_response(self):
        async def swap(_):
            self.live = None
            return [10]
        self.live = Runtime.from_loaded("chat", "v1", 1, b"tok", b"template", swap)
        self.assertEqual((await self.dispatch("/tokenize"))[0]["status"], 503)

    async def test_metrics_access_is_opt_in_scoped_and_does_not_relay_credentials(self):
        async def engine(scope, receive, send):
            self.assertEqual(scope["headers"], [])
            await send(dict(type="http.response.start", status=200))
            await send(dict(type="http.response.body", body=b"gauge 2"))
        async def scrape(wrapper, headers):
            sent = []
            async def send(event):
                sent.append(event)
            await wrapper(dict(type="http", method="GET", path="/metrics", headers=headers), None, send)
            return sent
        auth = [(b"authorization", b"Bearer " + b"a"*32)]
        self.assertEqual((await scrape(self.wrapper, auth))[0]["status"], 404)
        wrapper = BoundEngine(engine, lambda:self.live, metrics_token=b"a"*32)
        for headers in ([], auth*2, [(b"Authorization", b"Bearer invalid")]):
            self.assertEqual((await scrape(wrapper, headers))[0]["status"], 403)
        start, body = await scrape(wrapper, auth)
        self.assertEqual(dict(start["headers"]), self.live.headers())
        self.assertEqual(body["body"], b"gauge 2")
        async def send(_):
            return
        await wrapper(dict(type="http", method="GET", path="/health", headers=auth), None, send)

    async def test_reject_nonfinite_input_and_request_rebound_during_stream(self):
        self.assertEqual((await self.dispatch("/tokenize", dict(self.query, temperature=float("inf"))))[0]["status"], 400)
        sent = []
        async def send(event):
            sent.append(event)
        async def receive():
            return dict(type="http.request", body=b'{"model":"chat","temperature":1e309}')
        await self.wrapper(dict(type="http", method="POST", path="/tokenize"), receive, send)
        self.assertEqual(sent[0]["status"], 400)
        async def swap(scope, receive, send):
            await send(dict(type="http.response.start", status=200))
            self.live = None
            await send(dict(type="http.response.body", body=b"bad"))
        self.wrapper = BoundEngine(swap, lambda:self.live)
        with self.assertRaises(ConnectionAbortedError):
            await self.dispatch("/v1/chat/completions")

    async def test_configured_warmup_and_engine_identity(self):
        from unittest.mock import patch
        from pathlib import Path
        from workers.site_warmup import GenerationWarmup
        with patch("importlib.metadata.version", return_value="0.11.1") as installed:
            probe = GenerationWarmup.from_file(Path("examples/site/generation.json"))
            self.assertEqual(probe.concurrency, 4)
            self.wrapper = BoundEngine(self.wrapper.app, lambda: self.live, engine=probe.engine)
            installed.assert_called_once_with("vllm")
        result = await self.dispatch("/v1/chat/completions", self.query)
        headers = dict(result[0]["headers"])
        self.assertEqual(headers[b"x-inference-engine"], b"vllm")
        self.assertEqual(headers[b"x-engine-version"], b"0.11.1")
        self.headers.append((b"X-Engine-Version", b"0.11.1"))
        self.assertEqual((await self.dispatch("/v1/chat/completions", self.query))[0]["status"], 503)
        for engine in ("other", ""):
            with self.assertRaises(ValueError):
                BoundEngine(self.wrapper.app, lambda: self.live, engine=engine)
