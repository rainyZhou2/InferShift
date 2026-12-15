"""Opt in with --scheduler-cls workers.vllm_scheduler.LifecycleScheduler."""
from vllm import __version__
from vllm.v1.core.sched.scheduler import Scheduler

from workers.vllm_hooks import LifecycleHooks


class LifecycleScheduler(LifecycleHooks, Scheduler):
    def __init__(self, *args, **kwargs):
        if __version__.partition("+")[0] != "0.11.1":
            raise RuntimeError("unsupported vLLM scheduler version")
        super().__init__(*args, **kwargs)
