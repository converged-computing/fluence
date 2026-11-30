"""
fluence.providers.mock, the mock vendor for free, repeatable experiments.

The real providers wrap vendor queues nobody controls, which is exactly what
makes a scheduling experiment against them noise: the queue the trial meets
is never the queue the next trial meets. This provider IS the queue. Its wait
is deterministic from three numbers:

    wait = base_overhead + queue_depth * service_time

so an experiment can draw queue_depth per trial from a measured distribution
(flux-quantum-experiments/queues, 42 days of one-minute observations of real
vendor queues) and replay the same draw through both arms of a comparison.
This mirrors the mock vendor on the Flux side (flux_quantum.backends.mock),
down to the parameter names, so the two resource managers can replay the
same committed plans.

Configuration, per pod (the experiment sets these in the pod spec):

    FLUENCE_MOCK_QUEUE          tasks ahead of ours (default 0)
    FLUENCE_MOCK_SERVICE_TIME   seconds the device takes per task (default 0.05)
    FLUENCE_MOCK_BASE_OVERHEAD  seconds of fixed wait at depth zero (default 2)
    FLUENCE_MOCK_FAIL           "true" fails the task instead, which exercises
                                the workers-stay-gated path

Attribute fallbacks (from the matched qdevice's properties, surfaced as
FLUXION_*): queue, service_time, base_overhead. The env wins, since a trial
sets its own draw.

The clock starts when the sidecar discovers the task, which in a real vendor
is moments after the scout submits. There is no SDK to intercept, so the
interceptor half is a no-op that reports success.

Self-registers via register(PROVIDER) at import, like every provider.
"""

from __future__ import annotations

import math
import os
import time

from fluence.providers.base import (
    Provider,
    Task,
    log,
    register,
    ungate_position,
)


def _env_float(name, attrs, attr_key, default):
    """FLUENCE_MOCK_<name> wins, then the qdevice attribute, then the default."""
    raw = os.environ.get("FLUENCE_MOCK_" + name)
    if raw is None:
        raw = (attrs or {}).get(attr_key)
    try:
        return float(raw)
    except (TypeError, ValueError):
        return float(default)


class MockTask(Task):
    def __init__(self, pod_uid, depth, service, overhead, clock=time.time):
        self.pod_uid = pod_uid
        self.depth = depth
        self.service = service
        self.overhead = overhead
        self.clock = clock
        self.anchor = clock()
        self.deadline = self.anchor + overhead + depth * service

    def remaining(self):
        return max(0.0, self.deadline - self.clock())

    def position(self):
        """Tasks still ahead of ours, 0 once the queue has drained to us."""
        left = self.remaining()
        if left <= 0:
            return 0
        if self.service <= 0:
            return 0
        # the fixed overhead is not queue, so it does not count as position
        queued = left - max(0.0, self.overhead - (self.clock() - self.anchor))
        return max(0, math.ceil(queued / self.service))


class MockProvider(Provider):
    name = "mock"

    # ── interceptor half ─────────────────────────────────────────────────────

    def install_interceptor(self, pod_uid: str) -> bool:
        # no SDK to patch; the sidecar fabricates the task from the pod uid
        log("[mock] no SDK to intercept, the sidecar will fabricate the task")
        return True

    # ── sidecar half ─────────────────────────────────────────────────────────

    def matches(self, attrs: "dict[str, str]") -> bool:
        for key in ("qrmi_type", "vendor", "backend"):
            if "mock" in (attrs.get(key) or "").lower():
                return True
        return False

    def _attrs_from_env(self):
        return {
            k[len("FLUXION_") :].lower(): v
            for k, v in os.environ.items()
            if k.startswith("FLUXION_")
        }

    def find_my_task(self, pod_uid, backend, timeout):
        attrs = self._attrs_from_env()
        depth = _env_float("QUEUE", attrs, "queue", 0)
        service = _env_float("SERVICE_TIME", attrs, "service_time", 0.05)
        overhead = _env_float("BASE_OVERHEAD", attrs, "base_overhead", 2)
        task = MockTask(pod_uid, depth, service, overhead)
        log(
            "[mock] fabricated task for {}: depth={} service={}s overhead={}s "
            "-> wait {:.2f}s".format(
                pod_uid, depth, service, overhead, task.deadline - task.anchor
            )
        )
        return task

    def is_ready_to_ungate(self, task: MockTask, position=None) -> bool:
        """Ready when the remaining wait is at most `position` service times.

        position is the lead time in task-units, like a real queue position:
        1 ungates one task-service early so the gang can start up, 0 ungates
        exactly when the wait (fixed overhead included) is over.
        """
        if self.task_failed(task):
            return False
        if position is None:
            position = ungate_position()
        return task.remaining() <= max(0, int(position)) * max(task.service, 0.0)

    def task_failed(self, task: MockTask) -> bool:
        return os.environ.get("FLUENCE_MOCK_FAIL", "").lower() == "true"

    def queue_position(self, task: MockTask):
        return task.position()

    def job_id(self, task: MockTask) -> str:
        return "mock-{}".format(task.pod_uid[:8] or "task")

    def session_id(self, task: MockTask) -> str:
        return "mock-session-{}".format(task.pod_uid[:8] or "task")


PROVIDER = MockProvider()
register(PROVIDER)
