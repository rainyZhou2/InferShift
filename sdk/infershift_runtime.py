"""ASGI model binding for a single trusted, loaded engine behind the regional mTLS listener."""
import asyncio
from dataclasses import dataclass
import hashlib
from importlib import metadata
import hmac
import json
import math
import re
from typing import Awaitable, Callable


@dataclass(frozen=True)
class Runtime:
    model: str
    version: str
    revision: int
    tokenizer_digest: bytes
    template_digest: bytes
    tokenize: Callable[[dict], Awaitable[list[int]]]

    @classmethod
    def from_loaded(cls, model, version, revision, tokenizer_bytes, template_bytes, tokenize):
        """Call after the engine loaded the exact assets. Replace the instance on every reload."""
        def digest(data):
            if not isinstance(data, bytes) or not data:
                raise ValueError("missing loaded artifact")
            return b"sha256:" + hashlib.sha256(data).hexdigest().encode()
        if not (all(re.fullmatch(r"[a-zA-Z0-9][a-zA-Z0-9._/-]{0,127}", v) for v in (model, version))
                and type(revision) is int and 0 < revision < 2**53 and callable(tokenize)):
            raise ValueError("invalid model binding")
        return cls(model, version, revision, digest(tokenizer_bytes), digest(template_bytes), tokenize)

    def headers(self):
        return {b"x-model-version": self.version.encode(),
                b"x-deployment-revision": str(self.revision).encode(),
                b"x-tokenizer-digest": self.tokenizer_digest,
                b"x-chat-template-digest": self.template_digest}


def _unique(pairs):
    data = dict(pairs)
    if len(pairs) != len(data):
        raise ValueError("ambiguous input")
    return data


def _invalid(_):
    raise ValueError("invalid constant")


def _finite(value):
    n = float(value)
    if not math.isfinite(n):
        raise ValueError("nonfinite input")
    return n


async def _body(receive, runtime):
    data = bytearray()
    for _ in range(1024):
        part = await receive()
        if part["type"] != "http.request":
            raise ValueError("request disconnected")
        data.extend(part.get("body", b""))
        if len(data) > 1 << 20:
            raise ValueError("request too large")
        if not part.get("more_body"):
            break
    else:
        raise ValueError("fragment budget exceeded")
    query = json.loads(data.decode(), object_pairs_hook=_unique, parse_constant=_invalid, parse_float=_finite)
    if not isinstance(query, dict) or query.get("model") != runtime.model:
        raise ValueError("unbound model")
    return bytes(data), query


async def _reply(send, code, data=b"{}", headers=None):
    fields = [(b"content-type", b"application/json"), (b"cache-control", b"no-store")]
    fields.extend((headers or {}).items())
    await send({"type": "http.response.start", "status": code, "headers": fields})
    await send({"type": "http.response.body", "body": data})


class BoundEngine:
    """Wrap a single-model ASGI application. live() must read the current ready instance."""
    def __init__(self, app, live, slots=16, *, metrics_token=None, warmup=None, engine=None):
        if type(slots) is not int or not 1 <= slots <= 1024:
            raise ValueError("invalid concurrency limit")
        self.app, self.live, self.slots = app, live, asyncio.Semaphore(slots)
        if metrics_token is not None and (type(metrics_token) is not bytes or
                                          not re.fullmatch(rb"[A-Za-z0-9_.~+/=-]{32,8192}", metrics_token)):
            raise ValueError("invalid read-only metrics token")
        self.engine_headers = {}
        if engine is not None:
            if engine not in ("vllm", "sglang"):
                raise ValueError("unsupported engine")
            version = metadata.version(engine)
            if not re.fullmatch(r"[a-zA-Z0-9][a-zA-Z0-9._+-]{0,127}", version):
                raise ValueError("invalid installed engine version")
            self.engine_headers = {b"x-inference-engine": engine.encode(), b"x-engine-version": version.encode()}
        self.metrics_token = metrics_token
        if warmup is not None and not callable(warmup):
            raise ValueError("invalid warmup")
        self.warmup = warmup
        self._ready = self._warming = None
        self._retry_at = 0

    async def _prepare(self, runtime, scope):
        try:
            async with asyncio.timeout(120):
                if await self.warmup(self.app, runtime, scope) is True and self.live() is runtime:
                    self._ready = runtime
                    return
        except Exception:
            # Exceptions from an engine can contain its input or response.
            pass
        self._retry_at = asyncio.get_running_loop().time() + 5

    def _warmed(self, runtime, scope):
        if self._ready is runtime:
            return True
        self._ready = None
        loop = asyncio.get_running_loop()
        if (self._warming is None or self._warming.done()) and loop.time() >= self._retry_at:
            # Never share the caller's body, headers or cancellation with internal probes.
            context = {k: scope[k] for k in ("app", "state", "server") if k in scope}
            self._warming = loop.create_task(self._prepare(runtime, context))
        return False

    async def __call__(self, scope, receive, send):
        if scope["type"] != "http":
            return await self.app(scope, receive, send)
        path, method = scope["path"], scope["method"]
        if (method, path) in {("GET", "/metrics"), ("GET", "/health")} and self.metrics_token:
            headers = scope.get("headers", [])
            token = [v for k, v in headers if k.lower() == b"authorization"]
            permitted = len(token) == 1 and hmac.compare_digest(token[0], b"Bearer " + self.metrics_token)
            if path == "/metrics" and not permitted:
                return await _reply(send, 403)
            if permitted:
                scope = dict(scope, headers=[(k, v) for k, v in headers if k.lower() != b"authorization"])
        elif (method, path) not in {("GET", "/health"), ("GET", "/v1/models"),
                                  ("POST", "/tokenize"), ("POST", "/v1/completions"),
                                  ("POST", "/v1/chat/completions")}:
            return await _reply(send, 404)
        if self.slots.locked():
            return await _reply(send, 429)
        async with self.slots:
            runtime = self.live()
            if not isinstance(runtime, Runtime):
                return await _reply(send, 503)
            headers = runtime.headers() | self.engine_headers
            if self.warmup is not None and path != "/metrics":
                if not self._warmed(runtime, scope):
                    return await _reply(send, 503)
                if path == "/health":
                    headers[b"x-infershift-warm"] = b"ready"
            raw = None
            if method == "POST":
                try:
                    raw, query = await asyncio.wait_for(_body(receive, runtime), 3)
                except (TimeoutError, ValueError, RecursionError):
                    return await _reply(send, 400)
                if self.live() is not runtime:
                    return await _reply(send, 503)
                if path == "/tokenize":
                    try:
                        ids = await asyncio.wait_for(runtime.tokenize(query), 2.5)
                        if (not isinstance(ids, list) or not 1 <= len(ids) <= 1000000 or
                                any(type(v) is not int or not 0 <= v < 2**31 for v in ids)):
                            raise ValueError("invalid tokens")
                        encoded = json.dumps(dict(count=len(ids), tokens=ids), separators=(",", ":")).encode()
                    except Exception:
                        # Tokenizers can include prompt fragments in exception messages.
                        return await _reply(send, 503)
                    if len(encoded) > 4 << 20 or self.live() is not runtime:
                        return await _reply(send, 503)
                    return await _reply(send, 200, encoded, headers)

            async def replay():
                nonlocal raw
                if raw is None:
                    return await receive()
                body, raw = raw, None
                return {"type": "http.request", "body": body, "more_body": False}

            rejected = False

            async def bound(event):
                nonlocal rejected
                if rejected:
                    return
                if event["type"] == "http.response.start":
                    original = list(event.get("headers", []))
                    if self.live() is not runtime or any(k.lower() in headers for k, _ in original):
                        rejected = True
                        return await _reply(send, 503)
                    event = dict(event, headers=original + list(headers.items()))
                elif self.live() is not runtime:
                    raise ConnectionAbortedError("runtime replaced during stream")
                await send(event)

            await self.app(scope, replay, bound)
