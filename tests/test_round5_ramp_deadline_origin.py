"""The scored fan-in run budget must originate at the authoritative release (T0).

Regression coverage for the live ``fanin_worker_ramp_ready_timeout`` failure.

Root cause (confirmed by independent audit): ``_execute_sharded_fanin`` anchored
``run_deadline = loop.time() + FANIN_WORKER_RUN_TIMEOUT_SECONDS`` at resident
*stage*.  The competitor lane then dwells ~10-11 minutes behind the RDS Proxy
exact gate between the "ready" barrier and the authoritative release.  By the
time the parent reached ``await_stage("ramp_ready")`` the 600 s deadline -- spent
entirely on the unscored Proxy wait -- had already expired, so every bout timed
out mechanically the instant it was released, regardless of Aurora capacity.

The fix splits one clock into two:
  * a pre-release *readiness* budget (``FANIN_WORKER_READY_BUDGET_SECONDS``) that
    bounds only the "ready" barrier, and
  * the scored ``FANIN_WORKER_RUN_TIMEOUT_SECONDS`` budget, re-based off the
    *release* instant and used only for ramp/hold/samples/result.
The release dwell itself waits for release-or-cancel without subtracting any
scored budget, and pre-release parent telemetry is reset at T0 so it cannot
contaminate the scored ramp window.

Both structural tests (locking the ordering the way the rest of this suite locks
parent-barrier invariants) and behavioral tests (driving the real
``_execute_sharded_fanin`` against a fake resident pool) are included; the
behavioral tests fail against the stage-anchored code.
"""

from __future__ import annotations

import asyncio
import inspect
import json
import queue
import random
import re
import threading
from dataclasses import dataclass

import pytest

from runner import connection_spike_runner as runner


# --------------------------------------------------------------------------- #
# Structural invariants (fail against the stage-anchored source).
# --------------------------------------------------------------------------- #
def _sharded_source() -> str:
    return inspect.getsource(runner._execute_sharded_fanin)


def test_run_budget_is_not_anchored_at_stage() -> None:
    """No scored-budget origin exists before the authoritative release."""

    source = _sharded_source()
    release = source.index("release_ns.value = time.monotonic_ns()")
    pre_release = source[:release]
    # The stage/preparation region must NOT anchor the scored run budget.  Old
    # code had exactly this line at stage; its presence pre-release is the bug.
    assert "FANIN_WORKER_RUN_TIMEOUT_SECONDS" not in pre_release
    # Pre-release, run_deadline holds only the readiness budget.
    assert "stage_entered_at + FANIN_WORKER_READY_BUDGET_SECONDS" in pre_release


def test_run_budget_is_rebased_at_authoritative_release() -> None:
    """release_ns -> run_deadline -> telemetry reset -> release_event -> ramp."""

    source = _sharded_source()
    release_ns = source.index("release_ns.value = time.monotonic_ns()")
    rebase = source.index("FANIN_WORKER_RUN_TIMEOUT_SECONDS", release_ns)
    telemetry_reset = source.index("parent_safety = fanin.TelemetrySummary()", rebase)
    release_event = source.index("release_event.set()", telemetry_reset)
    ramp_ready = source.index('await_stage("ramp_ready")', release_event)
    # Exactly the audit-mandated order.
    assert release_ns < rebase < telemetry_reset < release_event < ramp_ready
    # The re-base is release-anchored, not stage-anchored.
    assert "released_at + FANIN_WORKER_RUN_TIMEOUT_SECONDS" in source


def test_release_wait_does_not_subtract_scored_budget() -> None:
    """The Proxy dwell waits release-or-cancel with no scored-budget timeout."""

    source = _sharded_source()
    gate = source.index("if resident_release_gate is not None:")
    release_ns = source.index("release_ns.value = time.monotonic_ns()", gate)
    dwell = source[gate:release_ns]
    # No asyncio.timeout / run_deadline bound on the unscored dwell (old code
    # wrapped it in ``asyncio.timeout(max(0.0, run_deadline - loop.time()))``).
    assert "asyncio.timeout" not in dwell
    assert "run_deadline" not in dwell
    # It waits both events and settles promptly on cancel.
    assert "return_when=asyncio.FIRST_COMPLETED" in dwell
    assert 'RunnerCancelled("fanin_cancelled")' in dwell


def test_ready_barrier_precedes_release() -> None:
    source = _sharded_source()
    ready = source.index('await_stage("ready")')
    release_ns = source.index("release_ns.value = time.monotonic_ns()")
    # ``ramp_ready`` also appears inside the await_stage body; anchor on the
    # actual post-release call site.
    ramp_ready = source.index('await_stage("ramp_ready")', release_ns)
    assert ready < release_ns < ramp_ready


def test_release_emits_structured_deadline_trace() -> None:
    source = _sharded_source()
    assert "FANIN_RELEASE_TRACE_JSON:" in source
    assert '"deadline_origin": "release"' in source
    assert '"worker_count": fanin.WORKER_COUNT' in source


def test_bounded_main_does_not_double_bound_the_fanin_path() -> None:
    source = inspect.getsource(runner.main)
    assert "timeout = None if fanin_request is not None else RUN_TIMEOUT_SECONDS" in source


def test_scored_constants_are_preserved_exactly() -> None:
    assert runner.fanin.TARGET_CLIENTS_PER_LANE == 10_000
    assert runner.fanin.WORKER_COUNT == 4
    assert runner.fanin.PARTITION_CLIENTS_PER_LANE == 2_500
    assert runner.fanin.HOLD_SECONDS == 30
    assert runner.fanin.SAMPLED_QUERIES_PER_LANE == 64
    # 600 s scored worker budget and 720 s resident visibility unchanged.
    assert runner.FANIN_WORKER_RUN_TIMEOUT_SECONDS == 600.0
    assert runner.fanin.RUN_TIMEOUT_SECONDS == 600.0
    assert "VisibilityTimeout=720" in inspect.getsource(runner._resident_agent)


# --------------------------------------------------------------------------- #
# Behavioral coverage against a fake resident pool.
# --------------------------------------------------------------------------- #
class _FakeValue:
    """Stand-in for a multiprocessing shared ``Value("q", 0)``."""

    def __init__(self) -> None:
        self.value = 0
        self._lock = threading.Lock()

    def get_lock(self) -> threading.Lock:
        return self._lock


class _FakeProc:
    """A worker that reports alive with pid 0 so parent telemetry no-ops."""

    def __init__(self, index: int) -> None:
        self.name = f"round5-fanin-{index}"
        self.pid = 0  # excluded from telemetry -> sample_parent_safety returns early
        self.exitcode = None
        self._alive = True

    def is_alive(self) -> bool:
        return self._alive

    def join(self, timeout: float | None = None) -> None:
        del timeout

    def terminate(self) -> None:
        self._alive = False


class _FakePool:
    worker_ready_indexes = tuple(range(runner.fanin.WORKER_COUNT))

    def __init__(self) -> None:
        self.context = None
        self.control_queue: queue.Queue = queue.Queue()
        self.result_queue: queue.Queue = queue.Queue()
        self.release_event = threading.Event()
        self.hold_prepare_event = threading.Event()
        self.hold_epoch_event = threading.Event()
        self.sample_release_event = threading.Event()
        self.teardown_event = threading.Event()
        self.cancel_event = threading.Event()
        self.release_ns = _FakeValue()
        self.hold_ns = _FakeValue()
        self.processes = [_FakeProc(i) for i in range(runner.fanin.WORKER_COUNT)]
        self.submitted: list = []

    def submit(self, request) -> None:
        self.submitted.append(request)


_RUN_ID = "job-deadline-origin"
_DIGEST = "prepared-digest-deadline-origin"


def _request() -> dict:
    return {
        "run_id": _RUN_ID,
        "prepared_request_digest": _DIGEST,
        "targets": [{"lane_id": "competitor"}],
    }


def _seed_ready(pool: _FakePool) -> None:
    for index in range(runner.fanin.WORKER_COUNT):
        pool.control_queue.put(
            (
                "ready",
                index,
                {
                    "run_id": _RUN_ID,
                    "worker_index": index,
                    "worker_pid": 4096 + index,
                    "runner_harness_sha256": runner.LOADED_RUNNER_HARNESS_SHA256,
                    "request_sha256": _DIGEST,
                },
            )
        )


@pytest.mark.asyncio
async def test_cancel_during_unreleased_dwell_settles_promptly_with_zero_clients(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """A towel during the Proxy dwell settles as a cancel, not a run-timeout.

    Fails against the stage-anchored code: with the scored budget mocked below
    the tiny dwell, old code raised ``asyncio.TimeoutError`` out of the dwell's
    ``asyncio.timeout(run_deadline - now)`` wrapper long before the towel; the
    fix waits release-or-cancel with no scored bound and settles on the towel.
    """

    # Tiny scored budget; generous readiness budget.  In the fixed code the
    # scored budget is only consulted post-release, so a tiny value is harmless
    # here -- the dwell must be governed purely by release-or-cancel.
    monkeypatch.setattr(runner, "FANIN_WORKER_RUN_TIMEOUT_SECONDS", 0.05)
    monkeypatch.setattr(runner, "FANIN_WORKER_READY_BUDGET_SECONDS", 30.0)

    pool = _FakePool()
    _seed_ready(pool)
    cancelled = asyncio.Event()
    release_gate = asyncio.Event()  # never set: the Proxy "never finishes"

    async def towel_after_dwell() -> None:
        # Dwell far longer than the mocked scored budget before the towel.
        await asyncio.sleep(0.3)
        cancelled.set()

    towel = asyncio.create_task(towel_after_dwell())
    try:
        with pytest.raises(runner.RunnerCancelled) as excinfo:
            await runner._execute_sharded_fanin(
                _request(),
                cancelled,
                resident_pool=pool,
                resident_release_gate=release_gate,
            )
        assert "fanin_cancelled" in str(excinfo.value)
    finally:
        towel.cancel()
        await asyncio.gather(towel, return_exceptions=True)

    # The authoritative release epoch was never taken -> no scored ramp began
    # -> zero client work.  (The finally-block sets the raw worker events during
    # teardown, so ``release_ns`` -- not ``release_event`` -- is the T0 witness.)
    assert pool.release_ns.value == 0


@pytest.mark.asyncio
async def test_post_release_ramp_stall_times_out_and_cleans_up(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """After release, a stalled ramp fails deterministically with cleanup.

    This proves the scored deadline is live *after* release (re-based at T0):
    with no worker reaching ``ramp_ready`` the parent raises the ramp-ready
    timeout within the re-based budget and terminates every worker in finally.
    """

    monkeypatch.setattr(runner, "FANIN_WORKER_RUN_TIMEOUT_SECONDS", 0.2)
    monkeypatch.setattr(runner, "FANIN_WORKER_READY_BUDGET_SECONDS", 30.0)

    pool = _FakePool()
    _seed_ready(pool)
    cancelled = asyncio.Event()
    release_gate = asyncio.Event()
    release_gate.set()  # Proxy is ready: release fires right after the ready barrier

    with pytest.raises(runner.RunnerContractError) as excinfo:
        await runner._execute_sharded_fanin(
            _request(),
            cancelled,
            resident_pool=pool,
            resident_release_gate=release_gate,
        )
    assert str(excinfo.value) == "fanin_worker_ramp_ready_timeout"

    # Release happened (deadline re-based at T0) and every worker was cleaned up.
    assert pool.release_ns.value != 0
    assert pool.release_event.is_set()
    assert all(not proc.is_alive() for proc in pool.processes)


# --------------------------------------------------------------------------- #
# The readiness barrier says how far preparation got. On 2026-12-01 a competitor
# bout failed on a bare `fanin_worker_ready_timeout` after 300 seconds, and which
# step was still running (the observer, or the new Proxy's hostname lookup) had
# to be reconstructed from AWS's database metrics.
# --------------------------------------------------------------------------- #
WORKERS = range(runner.fanin.WORKER_COUNT)
RUNNER_CODE = re.compile(r"^[A-Za-z0-9_]{1,64}$")


def _step(index: int, step: str, elapsed_ms: float = 0.0) -> tuple:
    return ("prepare_step", index, {"step": step, "elapsed_ms": elapsed_ms})


def _ready_message(index: int, **extra: object) -> tuple:
    return (
        "ready",
        index,
        {
            "run_id": _RUN_ID,
            "worker_index": index,
            "worker_pid": 4096 + index,
            "runner_harness_sha256": runner.LOADED_RUNNER_HARNESS_SHA256,
            "request_sha256": _DIGEST,
            **extra,
        },
    )


class _BarrierClock:
    """The parent barrier's clock (`asyncio.get_running_loop().time()`), moved only by the test."""

    def __init__(self) -> None:
        self.now = 1_000.0


@dataclass(frozen=True)
class _Tick:
    """In a scripted queue: move the barrier's clock before handing out the next message."""

    seconds: float


class _ScriptedControlQueue:
    """Hands the parent its messages in order; once they run out, its readiness budget passes."""

    def __init__(self, clock: _BarrierClock, *messages: object) -> None:
        self.clock = clock
        self.messages = list(messages)

    def get(self, block: bool = True, timeout: float | None = None) -> object:
        del block, timeout
        while self.messages:
            message = self.messages.pop(0)
            if not isinstance(message, _Tick):
                return message
            self.clock.now += message.seconds
        self.clock.now += runner.FANIN_WORKER_READY_BUDGET_SECONDS + 1
        raise queue.Empty


def _use_barrier_clock(monkeypatch: pytest.MonkeyPatch, clock: _BarrierClock) -> None:
    """Give `_execute_sharded_fanin` the test's clock without touching the event loop's.

    Only the runner module's own `asyncio` name is replaced, so the loop running the test, and
    every timer on it, keeps real time.
    """

    real = asyncio

    class Loop:
        def __init__(self, loop: asyncio.AbstractEventLoop) -> None:
            self._loop = loop

        def __getattr__(self, name: str) -> object:
            return getattr(self._loop, name)

        def time(self) -> float:
            return clock.now

    class AsyncioOnTheTestsClock:
        def __getattr__(self, name: str) -> object:
            return getattr(real, name)

        def get_running_loop(self) -> Loop:
            return Loop(real.get_running_loop())

    monkeypatch.setattr(runner, "asyncio", AsyncioOnTheTestsClock())


async def _run_until_prepared(pool: _FakePool) -> list[dict]:
    """Drive the barrier; the towel the callback throws ends the bout before its release."""

    cancelled = asyncio.Event()
    prepared: list[dict] = []

    async def on_prepared(evidence) -> None:
        prepared.append(dict(evidence))
        cancelled.set()

    with pytest.raises(runner.RunnerCancelled):
        await runner._execute_sharded_fanin(
            _request(),
            cancelled,
            resident_pool=pool,
            resident_release_gate=asyncio.Event(),
            on_resident_prepared=on_prepared,
        )
    assert pool.release_ns.value == 0  # never released: no client was opened
    return prepared


MALFORMED_PREPARE_STEPS = (
    ("prepare_step",),
    ("prepare_step", "1", {"step": "started"}),
    ("prepare_step", True, {"step": "started"}),
    ("prepare_step", 7, {"step": "started"}),
    ("prepare_step", 2, {"step": "teleporting"}),
    ("prepare_step", 2, {"step": "ready"}),
    ("prepare_step", 3, "started"),
    ("prepare_step", 3, {"step": "started"}, "extra"),
)


@pytest.mark.parametrize("seed", range(12))
async def test_prepare_steps_in_any_interleaving_never_disturb_the_ready_barrier(
    seed: int,
) -> None:
    """Advisory: any mix across workers, malformed or unknown ones included, is accepted, and a
    worker whose ready carries no prepare evidence (an older harness's) still counts."""

    shuffle = random.Random(seed)
    # Each worker's own messages stay in order, as one process's queue writes do.
    per_worker = [
        [
            _step(index, "started"),
            _step(index, "observer_ready", 15_000.0),
            _ready_message(index),
        ]
        for index in WORKERS
    ]
    noise = list(MALFORMED_PREPARE_STEPS)
    messages: list[tuple] = []
    while any(per_worker) or noise:
        sources = [pending for pending in (*per_worker, noise) if pending]
        messages.append(shuffle.choice(sources).pop(0))
    pool = _FakePool()
    for message in messages:
        pool.control_queue.put(message)

    prepared = await _run_until_prepared(pool)

    assert len(prepared) == 1
    assert prepared[0]["observer_preflight_ms"] == 0.0
    assert prepared[0]["endpoint_resolution_ms"] == 0.0
    assert prepared[0]["endpoint_resolution_attempts"] == 0
    assert prepared[0]["stage_to_ready_ms"] >= 0.0


@pytest.mark.parametrize(
    ("messages", "worker_steps", "pending_step"),
    [
        (
            # Worker 3 never said it had started.
            (
                _ready_message(0),
                _step(1, "started"),
                _step(1, "observer_ready"),
                _step(2, "started"),
            ),
            ["ready", "observer_ready", "started", "none"],
            "worker_start",
        ),
        (
            # Worker 2's observer had not seen the database quiet.
            (
                _ready_message(0),
                _step(1, "observer_ready"),
                _step(2, "started"),
                _step(3, "started"),
                _step(3, "observer_ready"),
            ),
            ["ready", "observer_ready", "started", "observer_ready"],
            "observer_preflight",
        ),
        (
            # 2026-12-01: every observer was ready, and the hostname never resolved.
            (
                *(_step(index, "started") for index in WORKERS),
                *(_step(index, "observer_ready", 15_000.0) for index in WORKERS),
                _ready_message(0),
                _ready_message(2),
            ),
            ["ready", "observer_ready", "ready", "observer_ready"],
            "endpoint_resolution",
        ),
    ],
    ids=["worker_start", "observer_preflight", "endpoint_resolution"],
)
async def test_a_ready_timeout_names_the_step_the_slowest_worker_was_in(
    monkeypatch: pytest.MonkeyPatch,
    capsys: pytest.CaptureFixture[str],
    messages: tuple,
    worker_steps: list[str],
    pending_step: str,
) -> None:
    clock = _BarrierClock()
    _use_barrier_clock(monkeypatch, clock)
    pool = _FakePool()
    pool.control_queue = _ScriptedControlQueue(clock, *messages)

    with pytest.raises(runner.RunnerContractError) as raised:
        await runner._execute_sharded_fanin(
            _request(),
            asyncio.Event(),
            resident_pool=pool,
            resident_release_gate=asyncio.Event(),
            on_resident_prepared=None,
        )

    code = str(raised.value)
    assert code == f"fanin_worker_ready_timeout_{pending_step}"
    assert RUNNER_CODE.fullmatch(code)
    traces = [
        json.loads(line.removeprefix("FANIN_READY_TIMEOUT_JSON:"))
        for line in capsys.readouterr().out.splitlines()
        if line.startswith("FANIN_READY_TIMEOUT_JSON:")
    ]
    assert traces == [
        {
            "budget_seconds": runner.FANIN_WORKER_READY_BUDGET_SECONDS,
            "pending_step": pending_step,
            "worker_steps": worker_steps,
        }
    ]
    assert pool.release_ns.value == 0
    assert all(not proc.is_alive() for proc in pool.processes)


def test_every_ready_timeout_code_survives_the_resident_agents_sanitizer() -> None:
    """The resident agent replaces a code that is longer than 64 characters, or holds anything
    but letters, digits and underscores, with `resident_runner_failed`."""

    for pending_step in runner._PENDING_PREPARE_STEP.values():
        code = f"fanin_worker_ready_timeout_{pending_step}"
        assert RUNNER_CODE.fullmatch(code), code
        assert code.replace("_", "").isalnum() and len(code) <= 64


@pytest.mark.parametrize(
    ("message", "code"),
    [
        (
            (
                "crashed",
                1,
                "competitor_host_resolution_failed",
                {"operation": "endpoint_resolution"},
            ),
            "competitor_host_resolution_failed",
        ),
        (
            ("partial_result", 2, "fanin_worker_partial_result", {"lanes": []}),
            "fanin_worker_partial_result",
        ),
    ],
    ids=["crashed", "partial_result"],
)
async def test_a_workers_own_failure_before_the_deadline_still_decides_the_code(
    monkeypatch: pytest.MonkeyPatch,
    message: tuple,
    code: str,
) -> None:
    clock = _BarrierClock()
    _use_barrier_clock(monkeypatch, clock)
    pool = _FakePool()
    pool.control_queue = _ScriptedControlQueue(
        clock,
        *(_step(index, "started") for index in WORKERS),
        *(_step(index, "observer_ready") for index in WORKERS),
        _ready_message(0),
        message,
    )

    with pytest.raises(runner.RunnerContractError) as raised:
        await runner._execute_sharded_fanin(
            _request(),
            asyncio.Event(),
            resident_pool=pool,
            resident_release_gate=asyncio.Event(),
        )

    assert str(raised.value) == code
    assert pool.cancel_event.is_set()


async def test_prepared_carries_the_slowest_workers_figures_printed_before_it_is_published(
    monkeypatch: pytest.MonkeyPatch,
    capsys: pytest.CaptureFixture[str],
) -> None:
    clock = _BarrierClock()
    _use_barrier_clock(monkeypatch, clock)
    pool = _FakePool()
    pool.control_queue = _ScriptedControlQueue(
        clock,
        _ready_message(
            0,
            prepare={
                "observer_preflight_ms": 14_500.0,
                "endpoint_resolution_ms": 1_000.0,
                "endpoint_resolution_attempts": 1,
            },
        ),
        _ready_message(
            1,
            prepare={
                "observer_preflight_ms": 15_000.5,
                "endpoint_resolution_ms": float("nan"),
                "endpoint_resolution_attempts": 3,
            },
        ),
        _ready_message(
            2,
            prepare={
                "observer_preflight_ms": -5.0,
                "endpoint_resolution_ms": 90_000.25,
                "endpoint_resolution_attempts": True,
                "unexpected": "ignored",
            },
        ),
        _Tick(123.456),
        _ready_message(
            3,
            prepare={
                "observer_preflight_ms": float("inf"),
                "endpoint_resolution_ms": "120000",
                "endpoint_resolution_attempts": 10**400,
            },
        ),
    )
    expected = {
        "observer_preflight_ms": 15_000.5,
        "endpoint_resolution_ms": 90_000.25,
        "endpoint_resolution_attempts": 3,
        "stage_to_ready_ms": 123_456.0,
    }
    printed_first: list[object] = []
    cancelled = asyncio.Event()

    async def on_prepared(evidence) -> None:
        printed_first.extend(
            json.loads(line.removeprefix("FANIN_PREPARE_TRACE_JSON:"))
            for line in capsys.readouterr().out.splitlines()
            if line.startswith("FANIN_PREPARE_TRACE_JSON:")
        )
        assert dict(evidence) == expected
        cancelled.set()

    with pytest.raises(runner.RunnerCancelled):
        await runner._execute_sharded_fanin(
            _request(),
            cancelled,
            resident_pool=pool,
            resident_release_gate=asyncio.Event(),
            on_resident_prepared=on_prepared,
        )

    assert printed_first == [expected]
    assert pool.release_ns.value == 0
