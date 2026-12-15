import asyncio
import os
from pathlib import Path
import tempfile
import unittest
from types import SimpleNamespace as Fields
from unittest.mock import patch

from workers.evidence import encode


class SchedulerFixture:
    def __init__(self):
        self.requests = {}
        self.groups = [Fields(req_to_blocks={}, num_cached_block={}) for _ in range(2)]
        self.kv_cache_manager = Fields(coordinator=Fields(single_type_managers=self.groups))
        self.scheduler_config = Fields(async_scheduling=False)
        self.connector = self.ec_connector = None
        self.fault = None

    def add_request(self, request):
        self.requests[request.request_id] = request

    def schedule(self):
        new = []
        for engine, request in self.requests.items():
            if request.status.name == "WAITING":
                new.append(Fields(req_id=engine))
                request.status.name = "RUNNING"
                for group in self.groups:
                    group.req_to_blocks[engine] = [] if self.fault == "missing" else [Fields(ref_cnt=2, is_null=False)]
                    group.num_cached_block[engine] = 1
        return Fields(scheduled_new_reqs=new)

    def _free_request(self, request):
        if self.fault != "delayed":
            self._free_blocks(request)

    def _free_blocks(self, request):
        if self.fault == "exception":
            raise RuntimeError("cannot free")
        engine = request.request_id
        for group in self.groups:
            if group is self.groups[-1] and self.fault == "leak":
                continue
            blocks = group.req_to_blocks.pop(engine, [])
            group.num_cached_block.pop(engine, None)
            if self.fault != "refcount":
                for block in blocks:
                    block.ref_cnt -= 1
        del self.requests[engine]

    def shutdown(self):
        pass


class Hooks(unittest.IsolatedAsyncioTestCase):
    def setUp(self):
        from workers.lifecycle_asgi import LifecycleMiddleware
        from workers.vllm_hooks import LifecycleHooks

        class Scheduler(LifecycleHooks, SchedulerFixture):
            pass

        temp = tempfile.TemporaryDirectory()
        self.addCleanup(temp.cleanup)
        self.path = Path(temp.name) / "source.db"
        env = patch.dict(os.environ, INFERSHIFT_LIFECYCLE_DB=str(self.path), INFERSHIFT_LIFECYCLE_TARGET="a")
        env.start()
        self.addCleanup(env.stop)
        self.scheduler = Scheduler()
        self.addCleanup(self.scheduler.shutdown)
        self.listener = LifecycleMiddleware(self.app)
        self.addCleanup(self.listener.close)
        self.headers = [(b"x-request-id", b"r1"), (b"x-infershift-route", b"gateway/pool/chat"),
                        (b"x-infershift-plan", b"sha256:" + b"7"*64)]
        self.abort = False

    def evidence(self):
        from workers.lifecycle import export
        return export(self.path, "a", bytes(32))["events"]

    def events(self):
        return [row["event"] for row in self.evidence()]

    async def app(self, scope, receive, send):
        body = await receive()
        self.assertIn(b"private", body["body"])
        token = dict(scope["headers"])[b"x-request-id"].decode()
        engine = "chatcmpl-" + token if "chat" in scope["path"] else "cmpl-" + token + "-0"
        req = Fields(request_id=engine, status=Fields(name="WAITING"))
        self.req = req
        self.scheduler.add_request(req)
        if self.abort:
            req.status.name = "FINISHED_ABORTED"
            self.scheduler._free_request(req)
            raise asyncio.CancelledError
        self.scheduler.schedule()
        self.scheduler.schedule()
        req.status.name = "FINISHED_LENGTH_CAPPED"
        self.scheduler._free_request(req)
        await send(dict(type="http.response.start", status=200))
        await send(dict(type="http.response.body", body=b"private"))

    async def call(self, chat=False, **options):
        path = "/v1/chat/completions" if chat else "/v1/completions"
        data = dict(messages=[dict(role="user", content="private")]) if chat else dict(prompt="private")
        payload = encode(dict(data, **options))
        response = []

        async def receive():
            return dict(type="http.request", body=payload)

        async def send(message):
            response.append(message)

        await self.listener(dict(type="http", method="POST", path=path, headers=self.headers), receive, send)
        return response[0]["status"]

    async def test_completion_tracks_only_first_schedule_and_verified_free(self):
        self.assertEqual(await self.call(), 200)
        self.assertEqual(self.events(), ["accepted", "queued", "running", "finished", "kv_released", "returned"])
        self.assertNotIn(b"private", encode(self.evidence()))
        self.assertEqual({r["engine"] for r in self.evidence()}, {self.req.request_id})
        self.assertEqual({r["id"] for r in self.evidence()}, {"r1"})
        self.assertEqual(await self.call(), 409)
        self.assertEqual(len(self.events()), 6)

    async def test_chat_abort_records_real_terminal_and_reraises(self):
        self.abort = True
        with self.assertRaises(asyncio.CancelledError):
            await self.call(chat=True)
        self.assertTrue(self.req.request_id.startswith("chatcmpl-is-"))
        self.assertEqual(self.events(), ["accepted", "queued", "cancelled", "kv_released", "disconnected"])

    async def test_waits_for_actual_free_after_terminal(self):
        self.scheduler.fault = "delayed"
        await self.call()
        self.assertNotIn("kv_released", self.events())
        self.scheduler._free_blocks(self.req)
        self.assertEqual(self.events()[-1], "kv_released")

    async def test_failed_free_and_request_exception_are_durable(self):
        self.scheduler.fault = "exception"
        with self.assertRaises(RuntimeError):
            await self.call()
        self.assertNotIn("kv_released", self.events())
        self.assertIn("failed", self.events())
        self.assertIn("error", self.events())

    async def test_leaked_cache_group_or_reference_is_not_a_receipt(self):
        for fault in ("leak", "refcount", "missing"):
            self.headers[0] = (b"x-request-id", fault.encode())
            self.scheduler.fault = fault
            await self.call()
            self.assertNotIn("kv_released", self.events())

    async def test_multi_execution_and_forged_or_missing_bindings_are_rejected(self):
        for options in (dict(n=True), dict(n=2), dict(prompt=["private", "private"]), dict(use_beam_search=True),
                        dict(prompt_embeds="private"), dict(best_of=2)):
            self.assertEqual(await self.call(**options), 400)
        self.headers.append(self.headers[0])
        self.assertEqual(await self.call(), 400)
        self.headers = []
        self.assertEqual(await self.call(), 400)
        self.assertEqual(self.events(), [])

    async def test_preemption_and_scheduler_failure_never_imply_release(self):
        engine = self.listener.journal.accept("first", "sha256:"+"3"*64, "entry/pool/chat", chat=True)
        req = Fields(request_id=engine, status=Fields(name="WAITING"))
        self.scheduler.add_request(req)
        self.scheduler.schedule()
        for group in self.scheduler.groups:
            group.req_to_blocks.pop(engine)
            group.num_cached_block.pop(engine)
        req.status.name = "PREEMPTED"
        self.scheduler.schedule()
        self.assertEqual(self.events(), ["accepted", "queued", "running"])
        with patch.object(SchedulerFixture, "schedule", side_effect=RuntimeError):
            with self.assertRaises(RuntimeError):
                self.scheduler.schedule()
        self.assertEqual(self.events(), ["accepted", "queued", "running", "failed"])
