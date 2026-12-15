"""vLLM V1 scheduler hooks, independent of CUDA imports for contract testing."""
import logging
import sqlite3

from workers.lifecycle_journal import ENGINE_ID, Journal
from workers.telemetry import check

_LOG = logging.getLogger(__name__)
_TERMINALS = {
    "FINISHED_STOPPED": "finished",
    "FINISHED_LENGTH_CAPPED": "finished",
    "FINISHED_ABORTED": "cancelled",
    "FINISHED_IGNORED": "ignored",
}


def _references(groups, engine):
    # Prefix-cached blocks may still have owners. Only this request's references must be gone.
    expected = {}
    for group in groups:
        for block in group.req_to_blocks.get(engine, ()):
            if not block.is_null:
                _, count = expected.get(id(block), (block, block.ref_cnt))
                expected[id(block)] = (block, count-1)
    return expected.values()


class LifecycleHooks:
    def __init__(self, *args, **kwargs):
        super().__init__(*args, **kwargs)
        check(not self.scheduler_config.async_scheduling and self.connector is None and self.ec_connector is None)
        groups = self.kv_cache_manager.coordinator.single_type_managers
        check(groups and all(hasattr(g, "req_to_blocks") and hasattr(g, "num_cached_block") for g in groups))
        self._lifecycle = Journal.configured()

    def shutdown(self):
        try:
            return super().shutdown()
        finally:
            self._lifecycle.close()

    def _observe(self, engine, event):
        if ENGINE_ID.fullmatch(engine):
            try:
                self._lifecycle.record(engine, event)
            except (sqlite3.Error, ValueError) as exc:
                _LOG.error("lifecycle-engine-unconfirmed %s %s", event, type(exc).__name__)

    def add_request(self, request):
        try:
            super().add_request(request)
        except Exception:
            self._observe(request.request_id, "failed")
            raise
        self._observe(request.request_id, "queued")

    def schedule(self):
        try:
            output = super().schedule()
        except Exception:
            for engine in self.requests:
                self._observe(engine, "failed")
            raise
        for request in output.scheduled_new_reqs:
            self._observe(request.req_id, "running")
        return output

    def update_from_output(self, scheduler_output, model_runner_output):
        try:
            return super().update_from_output(scheduler_output, model_runner_output)
        except Exception:
            for engine in scheduler_output.num_scheduled_tokens:
                self._observe(engine, "failed")
            raise

    def _free_request(self, request):
        self._observe(request.request_id, _TERMINALS.get(request.status.name, "failed"))
        try:
            return super()._free_request(request)
        except Exception:
            self._observe(request.request_id, "failed")
            raise

    def _free_blocks(self, request):
        engine = request.request_id
        if not ENGINE_ID.fullmatch(engine):
            return super()._free_blocks(request)
        groups = self.kv_cache_manager.coordinator.single_type_managers
        owned = self.requests.get(engine) is request
        refs = _references(groups, engine)
        super()._free_blocks(request)
        released = (owned and engine not in self.requests
                    and (refs or request.status.name == "FINISHED_ABORTED")
                    and all(engine not in g.req_to_blocks and engine not in g.num_cached_block for g in groups)
                    and all(block.ref_cnt == expected >= 0 for block, expected in refs))
        self._observe(engine, "kv_released" if released else "failed")
