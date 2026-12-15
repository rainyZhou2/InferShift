"""Bind one authenticated unified generation to one opaque vLLM request ID."""
import asyncio
import logging
import sqlite3

from workers.lifecycle_journal import Journal
from workers.telemetry import check, load

_ENDPOINTS = {"/v1/completions", "/v1/chat/completions"}
_HEADERS = (b"x-request-id", b"x-infershift-plan", b"x-infershift-route")
_LOG = logging.getLogger(__name__)


async def _reject(send, status):
    await send(dict(type="http.response.start", status=status, headers=[(b"cache-control", b"no-store")]))
    await send(dict(type="http.response.body", body=b"{}"))


async def _single(receive, chat):
    raw = bytearray()
    for _ in range(1024):
        message = await receive()
        check(message["type"] == "http.request")
        raw.extend(message.get("body", b""))
        check(len(raw) <= 1 << 20)
        if not message.get("more_body"):
            break
    else:
        raise ValueError("fragment-limit")
    data = load(raw.decode())
    check(type(data) is dict)
    for field in ("n", "best_of"):
        check(type(data.get(field, 1)) is int and data.get(field, 1) == 1)
    check(data.get("use_beam_search", False) is False and "prompt_embeds" not in data)
    if not chat:
        prompt = data.get("prompt")
        check(type(prompt) is str or type(prompt) is list and prompt and all(type(n) is int for n in prompt))
    return bytes(raw)


class LifecycleMiddleware:
    """Install after authentication and outside BoundEngine so internal warmups bypass collection."""
    def __init__(self, app, *, allow_unbound=False, slots=64):
        check(type(allow_unbound) is bool and type(slots) is int and 1 <= slots <= 1024)
        self.app = app
        self.allow_unbound = allow_unbound
        self.slots = asyncio.Semaphore(slots)
        self.journal = Journal.configured()

    def close(self):
        self.journal.close()

    async def __call__(self, scope, receive, send):
        if scope["type"] == "lifespan":
            try:
                return await self.app(scope, receive, send)
            finally:
                self.close()
        if scope["type"] != "http" or scope["method"] != "POST" or scope["path"] not in _ENDPOINTS:
            return await self.app(scope, receive, send)
        headers = [(k.lower(), v) for k, v in scope["headers"]]
        parts = [[v for k, v in headers if k == name] for name in _HEADERS]
        if self.allow_unbound and not any(parts[1:]):
            return await self.app(scope, receive, send)
        if any(len(part) != 1 for part in parts):
            return await _reject(send, 400)
        if self.slots.locked():
            return await _reject(send, 429)
        async with self.slots:
            chat = scope["path"] == "/v1/chat/completions"
            try:
                raw = await asyncio.wait_for(_single(receive, chat), 3)
                engine = self.journal.accept(*(p[0].decode("ascii") for p in parts), chat=chat)
            except (ValueError, TimeoutError, RecursionError):
                return await _reject(send, 400)
            except sqlite3.IntegrityError:
                return await _reject(send, 409)
            except sqlite3.Error:
                return await _reject(send, 503)
            token = engine.removeprefix("chatcmpl-") if chat else engine.removeprefix("cmpl-").removesuffix("-0")
            forwarded = [(k, v) for k, v in headers if k not in _HEADERS]
            forwarded.append((_HEADERS[0], token.encode()))
            return await self._run(dict(scope, headers=forwarded), raw, engine, receive, send)

    async def _run(self, scope, raw, engine, receive, send):
        outcome = "error"
        ok = complete = False

        async def replay():
            nonlocal raw
            if raw is None:
                return await receive()
            body, raw = raw, None
            return dict(type="http.request", body=body, more_body=False)

        async def observe(event):
            nonlocal ok, complete
            await send(event)
            if event["type"] == "http.response.start":
                ok = event["status"] == 200
            elif event["type"] == "http.response.body" and not event.get("more_body", False):
                complete = True

        try:
            await self.app(scope, replay, observe)
            if not complete:
                outcome = "disconnected"
            elif ok:
                outcome = "returned"
        except (asyncio.CancelledError, ConnectionError):
            outcome = "disconnected"
            raise
        finally:
            try:
                self.journal.record(engine, outcome)
            except (sqlite3.Error, ValueError) as exc:
                _LOG.error("lifecycle-asgi-unconfirmed %s", type(exc).__name__)
