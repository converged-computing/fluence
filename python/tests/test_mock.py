"""
Tests for the mock provider: registration and routing (including that a
qrmi_type of "mock" is not taken by the qrmi provider), the deterministic
wait = overhead + depth * service_time, the position countdown, the ungate
threshold, the env-over-attribute precedence, and the failure hook.

No SDK, no cluster, no sleeps longer than the waits under test.

Run: PYTHONPATH=python python3 -m pytest python/tests/test_mock.py
"""

import time


# ── registration & routing ───────────────────────────────────────────────────


def test_mock_registered():
    from fluence.providers import all_providers

    assert "mock" in [p.name for p in all_providers()]


def test_resolve_mock_by_each_attribute():
    from fluence.providers import resolve

    assert resolve({"vendor": "mock"}).name == "mock"
    assert resolve({"backend": "mock_forte"}).name == "mock"
    assert resolve({"qrmi_type": "mock"}).name == "mock"


def test_mock_qrmi_type_is_not_taken_by_qrmi():
    # qrmi claims any non-braket qrmi_type, so registration order is what
    # keeps "mock" ours. This test pins that order.
    from fluence.providers import resolve

    assert resolve({"qrmi_type": "mock", "vendor": "mock"}).name == "mock"


def test_real_vendors_still_resolve():
    from fluence.providers import resolve

    assert resolve({"qrmi_type": "braket-gate"}).name == "braket"
    assert resolve({"qrmi_type": "qiskit-runtime-service"}).name == "qrmi"


def test_interceptor_is_a_successful_noop():
    from fluence.providers.mock import MockProvider

    assert MockProvider().install_interceptor("uid-123") is True


# ── the deterministic wait ───────────────────────────────────────────────────


def _task(monkeypatch, depth, service, overhead, uid="pod-uid-0123"):
    from fluence.providers.mock import MockProvider

    monkeypatch.setenv("FLUENCE_MOCK_QUEUE", str(depth))
    monkeypatch.setenv("FLUENCE_MOCK_SERVICE_TIME", str(service))
    monkeypatch.setenv("FLUENCE_MOCK_BASE_OVERHEAD", str(overhead))
    prov = MockProvider()
    return prov, prov.find_my_task(uid, "mock_forte", timeout=5)


def test_wait_is_overhead_plus_depth_times_service(monkeypatch):
    _, task = _task(monkeypatch, depth=10, service=0.5, overhead=2)
    assert abs((task.deadline - task.anchor) - 7.0) < 1e-6


def test_not_ready_then_ready(monkeypatch):
    prov, task = _task(monkeypatch, depth=2, service=0.05, overhead=0.1)
    assert prov.is_ready_to_ungate(task, position=0) is False
    time.sleep(0.25)
    assert prov.is_ready_to_ungate(task, position=0) is True


def test_position_counts_down_and_ungates_at_threshold(monkeypatch):
    prov, task = _task(monkeypatch, depth=5, service=10, overhead=0)
    # freeze time by driving the task's clock by hand
    t0 = task.anchor
    task.clock = lambda: t0  # 5 tasks ahead
    assert prov.queue_position(task) == 5
    assert prov.is_ready_to_ungate(task, position=1) is False
    task.clock = lambda: t0 + 41  # 0.9 tasks ahead -> position 1
    assert prov.queue_position(task) == 1
    assert prov.is_ready_to_ungate(task, position=1) is True
    task.clock = lambda: t0 + 51  # past the deadline
    assert prov.queue_position(task) == 0
    assert prov.is_ready_to_ungate(task, position=0) is True


def test_overhead_does_not_count_as_queue_position(monkeypatch):
    prov, task = _task(monkeypatch, depth=0, service=10, overhead=100)
    t0 = task.anchor
    task.clock = lambda: t0
    assert prov.queue_position(task) == 0  # nothing ahead, just overhead
    assert prov.is_ready_to_ungate(task, position=0) is False  # but not ready


def test_depth_zero_waits_only_the_overhead(monkeypatch):
    prov, task = _task(monkeypatch, depth=0, service=100, overhead=0.1)
    assert task.deadline - task.anchor < 0.2
    time.sleep(0.15)
    assert prov.is_ready_to_ungate(task, position=0) is True


# ── configuration precedence ─────────────────────────────────────────────────


def test_env_wins_over_attributes(monkeypatch):
    from fluence.providers.mock import MockProvider

    monkeypatch.setenv("FLUXION_QUEUE", "50")
    monkeypatch.setenv("FLUXION_SERVICE_TIME", "1")
    monkeypatch.setenv("FLUXION_BASE_OVERHEAD", "9")
    monkeypatch.setenv("FLUENCE_MOCK_QUEUE", "3")
    monkeypatch.setenv("FLUENCE_MOCK_SERVICE_TIME", "2")
    monkeypatch.delenv("FLUENCE_MOCK_BASE_OVERHEAD", raising=False)
    task = MockProvider().find_my_task("uid", "mock_forte", 5)
    # queue and service from env, overhead falls through to the attribute
    assert abs((task.deadline - task.anchor) - (9 + 3 * 2)) < 1e-6


def test_defaults_without_any_configuration(monkeypatch):
    from fluence.providers.mock import MockProvider

    for var in (
        "FLUENCE_MOCK_QUEUE",
        "FLUENCE_MOCK_SERVICE_TIME",
        "FLUENCE_MOCK_BASE_OVERHEAD",
        "FLUXION_QUEUE",
        "FLUXION_SERVICE_TIME",
        "FLUXION_BASE_OVERHEAD",
    ):
        monkeypatch.delenv(var, raising=False)
    task = MockProvider().find_my_task("uid", "mock_forte", 5)
    assert abs((task.deadline - task.anchor) - 2.0) < 1e-6  # overhead only


# ── identifiers and the failure hook ─────────────────────────────────────────


def test_job_and_session_ids_derive_from_the_pod_uid(monkeypatch):
    prov, task = _task(monkeypatch, 0, 0.05, 0, uid="abcdef12-3456")
    assert prov.job_id(task) == "mock-abcdef12"
    assert prov.session_id(task) == "mock-session-abcdef12"


def test_failure_hook_keeps_workers_gated(monkeypatch):
    prov, task = _task(monkeypatch, 0, 0.05, 0)
    monkeypatch.setenv("FLUENCE_MOCK_FAIL", "true")
    assert prov.task_failed(task) is True
    task.clock = lambda: task.deadline + 10
    assert prov.is_ready_to_ungate(task, position=0) is False
