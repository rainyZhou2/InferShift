"""In-process, synthetic generation checks for the BoundEngine readiness hook."""
import asyncio
from collections import deque
import io
import time

from workers.site_calibration import generation_payload, measure, prompt
from workers.telemetry import check


class GenerationWarmup:
    @classmethod
    def from_file(cls, path, *, bearer=None, observe=None):
        from workers.site import read
        settings = read(path, 4096)
        check(type(settings) is dict and set(settings) == {
            "engine", "concurrency", "ttft_ms", "tpot_ms", "deadline_ms"})
        return cls(**settings, bearer=bearer, observe=observe)

    def __init__(self, *, engine="vllm", ttft_ms=250, tpot_ms=50, deadline_ms=6000,
                 concurrency=4, bearer=None, observe=None):
        check(engine in ("vllm", "sglang"))
        check(type(concurrency) is int and 1 <= concurrency <= 16)
        self.concurrency = concurrency
        check(all(type(x) is int and 0 < x <= 60000 for x in (ttft_ms, tpot_ms, deadline_ms)))
        self.engine, self.bearer, self.observe = engine, bearer, observe
        self.ttft, self.tpot, self.deadline = ttft_ms, tpot_ms, deadline_ms

    async def __call__(self, app, runtime, scope):
        # A single stream does not exercise the engine's first batched decode.
        index = 0
        for width in dict.fromkeys((1, self.concurrency)):
            consecutive = 0
            for _ in range(10):
                rows = await asyncio.gather(*(self._checked(app, runtime, scope, index + j)
                                              for j in range(width)))
                index += width
                if self.observe:
                    for row in rows:
                        self.observe(row)
                ok = all("error" not in row and row["ttftMs"] <= self.ttft
                         and row["tpotMs"] <= self.tpot and row["terminalMs"] <= self.deadline
                         for row in rows)
                consecutive = consecutive + 1 if ok else 0
                if consecutive == 3:
                    break
                if not ok:
                    await asyncio.sleep(.1)
            else:
                return False
        return True

    async def _checked(self, app, runtime, scope, index):
        try:
            async with asyncio.timeout(60):
                return await self.sample(app, runtime, scope, index)
        except Exception:
            return {"error": "unconfirmed"}

    async def sample(self, app, runtime, scope, index):
        profile = dict(model=runtime.model, engine=self.engine, inputTokens=256, outputTokens=16,
                       sharedPrefixTokens=0, vocabStart=15, vocabSize=10)
        payload = generation_payload(profile, prompt(profile, 327611, index))
        headers = [(b"content-type", b"application/json"), (b"accept", b"text/event-stream"),
                   (b"content-length", str(len(payload)).encode())]
        if self.bearer is not None:
            headers.append((b"authorization", b"Bearer " + self.bearer))
        request = dict(type="http", method="POST", scheme="https", http_version="1.1",
                       path="/v1/completions", raw_path=b"/v1/completions", query_string=b"",
                       asgi={"version": "3.0", "spec_version": "2.3"}, headers=headers,
                       client=("127.0.0.1", 0), state=dict(scope.get("state", {})))
        for key in ("app", "server"):
            if key in scope:
                request[key] = scope[key]
        sent = started = done = False
        stream, times = io.BytesIO(), deque()

        async def receive():
            nonlocal sent
            if sent:
                await asyncio.Future()
            sent = True
            return dict(type="http.request", body=payload, more_body=False)

        async def send(event):
            nonlocal started, done
            check(not done)
            if event["type"] == "http.response.start":
                check(not started and event["status"] == 200)
                check(dict(event["headers"])[b"content-type"].split(b";")[0] == b"text/event-stream")
                started = True
                return
            check(started and event["type"] == "http.response.body")
            data = event.get("body", b"")
            check(stream.tell() + len(data) <= 8388608 and len(times) < 20000)
            if data:
                stream.write(data)
                times.append((stream.tell(), (time.monotonic_ns() - start) // 1000))
            done = not event.get("more_body", False)

        def elapsed():
            while times[0][0] < stream.tell():
                times.popleft()
            return times[0][1]

        start = time.monotonic_ns()
        await app(request, receive, send)
        check(done and sent)
        stream.seek(0)
        row = measure(stream, profile, elapsed)
        check(not stream.read().strip())
        return row
