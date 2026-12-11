"""Round 1's return to idle after a towel that cut off Lakebase's connection.

A release run threw the towel 2.5 s after the bell, while Lakebase's lane was still
connecting and Lakebase was slow to start its compute. The cooldown took the next two IDLE
answers as proof of rest, but the connect the towel cut off had already asked Lakebase to
wake, and the control plane did not show that start for several seconds more. The next bout
rang into it and timed 12.6 s, where a wake from rest takes about a second.

So after such a towel an IDLE answer is not yet proof of rest. It becomes proof once the
control plane has shown a definite state other than IDLE, after which the ordinary rule
applies, or once IDLE has held without a break for the settle time.

Every time rule here runs on the cooldown's injectable clock, which these tests move by
hand. None is proved with a real sleep or a real-time bound: a full garbage collection on
Python 3.12 can stop the interpreter for well over 100 ms in a long session, and a short
real-time window then fails only in full runs. The bounds in `until` only report a hang.
"""

from __future__ import annotations

import asyncio
import logging
from collections.abc import Callable
from datetime import UTC, datetime, timedelta

import pytest

from server.manager import CooldownWatch, RunManager, SessionRecord
from server.models import (
    CompetitorId,
    CooldownLaneSnapshot,
    CooldownLaneState,
    CooldownState,
    Corner,
    LaneState,
    ResetMode,
    RoundId,
    SessionCreate,
    SessionState,
    TowelSnapshot,
    TowelState,
)
from server.targets import (
    LakebaseCredentialProvider,
    TargetConfigurationError,
    TargetNotArmedError,
)
from server.verifier import NeutralVerifier, RetryPolicy
from tests.test_targets import FakeLakebaseRunner, configure_lakebase, idle_lakebase_endpoint

LAKEBASE = "lakebase"
COMPETITOR = "competitor"
SETTLE_ENV = "ANTI_DEMO_LAKEBASE_CUTOFF_SETTLE_SECONDS"
CUTOFF_BASIS = "cutoff_towel_settled_idle"
HELD_LOG = "round1_cutoff_idle_held"


def held_status(settle: str = "60") -> str:
    return (
        "IDLE observed, but the towel cut off a connection that may have started a wake; "
        "waiting until that wake has shown and passed, or the endpoint has read IDLE for "
        f"{settle} s without a break"
    )


def settled_status(settle: str = "60") -> str:
    return (
        f"IDLE confirmed: it held for {settle} s without a break after the towel cut off "
        "the connection"
    )


PREVERIFY_CONFIRMED = (
    "IDLE confirmed after a pre-verify towel; no verified lane activity exists to reconcile"
)
SETTLED_TOWEL_CONFIRMED = (
    "IDLE confirmed after the towel settled the run whose connection-close timestamp did not "
    "arrive"
)
UNPROVED_ACTIVITY = (
    "IDLE observed, but no verified lane transaction and final connection close prove "
    "post-bout activity"
)


class CooldownClock:
    """The cooldown's monotonic clock, which only the test moves."""

    def __init__(self) -> None:
        self.now_ns = 7_000_000_000_000

    def __call__(self) -> int:
        return self.now_ns

    def advance(self, seconds: float) -> None:
        self.now_ns += round(seconds * 1_000_000_000)


def idle(provider_updated_at: datetime | None = None) -> dict[str, object]:
    """An IDLE answer, shaped as `LakebaseCredentialProvider.assert_armed` returns one."""

    return {
        "state": "IDLE",
        "disabled": False,
        "provider_updated_at": (
            None if provider_updated_at is None else provider_updated_at.isoformat()
        ),
    }


async def lakebase_refusal(
    monkeypatch: pytest.MonkeyPatch,
    *,
    current_state: str | None,
    disabled: bool = False,
) -> TargetNotArmedError:
    """What `LakebaseCredentialProvider.assert_armed` raises for an endpoint not at IDLE."""

    configure_lakebase(monkeypatch)
    endpoint = idle_lakebase_endpoint()
    status = endpoint["status"]
    assert isinstance(status, dict)
    if current_state is None:
        status.pop("current_state")
    else:
        status["current_state"] = current_state
    if disabled:
        status["disabled"] = True
    provider = LakebaseCredentialProvider(runner=FakeLakebaseRunner(endpoint))
    with pytest.raises(TargetNotArmedError) as raised:
        await provider.assert_armed(not_before=datetime.now(UTC) - timedelta(seconds=5))
    return raised.value


async def round_one_record(
    *,
    competitor: CompetitorId = CompetitorId.RDS_POSTGRES,
) -> tuple[RunManager, SessionRecord, CooldownClock]:
    manager = RunManager()
    clock = CooldownClock()
    manager._cooldown_clock_ns = clock
    created = await manager.create(
        SessionCreate(
            competitor=competitor,
            primary_persona="sre",
            corners=[Corner.PERFORMANCE],
            round_id=RoundId.WAKE_IDLE_APP,
        )
    )
    record = manager._records[created.id]
    # The durable bell, accepted as `_perform_bell_handoff` accepts one.
    committed_at = datetime.now(UTC) - timedelta(seconds=5)
    record.bell_committed_at = committed_at
    record.snapshot.run_started_at = committed_at
    record.snapshot.lanes[COMPETITOR].state = (
        LaneState.NOT_SUPPORTED if competitor == CompetitorId.RDS_POSTGRES else LaneState.SEALED
    )
    return manager, record, clock


def towel(record: SessionRecord) -> None:
    record.snapshot.state = SessionState.TOWELLED
    record.snapshot.towel = TowelSnapshot(
        state=TowelState.READY,
        requested_at=datetime.now(UTC) - timedelta(seconds=2),
    )


def start_watch(manager: RunManager, record: SessionRecord) -> CooldownWatch:
    cooldown = record.snapshot.cooldown = manager._new_cooldown(record, ResetMode.RETURN_TO_IDLE)
    return CooldownWatch(cooldown, None)


async def cut_off_towel(
    shape: str = "preverify",
) -> tuple[RunManager, SessionRecord, CooldownWatch, CooldownClock]:
    """A towel that landed after the bell, before Lakebase's connection was proven closed.

    `preverify` is the incident's shape: RDS has no scale-to-zero, and the towel froze
    Lakebase while it was still connecting, so no lane verified. The two `settled_*` shapes
    are towels with a verified lane but no Lakebase close timestamp: Lakebase verified with
    none, or Aurora verified while Lakebase was still connecting.
    """

    competitor = (
        CompetitorId.AURORA_SERVERLESS_V2
        if shape == "settled_competitor_verified"
        else CompetitorId.RDS_POSTGRES
    )
    manager, record, clock = await round_one_record(competitor=competitor)
    # `_run` crossed its timed start: the lanes were sent to connect.
    record.run_started_monotonic_ns = clock.now_ns - 2_500_000_000
    lakebase = record.snapshot.lanes[LAKEBASE]
    lakebase.connection_closed_at = None
    if shape == "settled_lakebase_verified":
        lakebase.state = LaneState.VERIFIED
    else:
        lakebase.state = LaneState.TOWELLED
    if shape == "settled_competitor_verified":
        aurora = record.snapshot.lanes[COMPETITOR]
        aurora.state = LaneState.VERIFIED
        aurora.connection_closed_at = datetime.now(UTC) - timedelta(seconds=1)
    towel(record)
    return manager, record, start_watch(manager, record), clock


async def towel_before_the_bell() -> tuple[RunManager, SessionRecord, CooldownWatch, CooldownClock]:
    """A towel that beat `_run` to its timed start: nothing was ever sent to connect."""

    manager, record, clock = await round_one_record()
    assert record.run_started_monotonic_ns is None
    lakebase = record.snapshot.lanes[LAKEBASE]
    lakebase.state = LaneState.TOWELLED
    lakebase.status = "Toweled before the bell · not timed"
    towel(record)
    return manager, record, start_watch(manager, record), clock


async def verified_bout() -> tuple[RunManager, SessionRecord, CooldownWatch, CooldownClock]:
    """A bout whose Lakebase lane verified and whose connection close is known."""

    manager, record, clock = await round_one_record(competitor=CompetitorId.AURORA_SERVERLESS_V2)
    record.run_started_monotonic_ns = clock.now_ns - 4_000_000_000
    for lane in record.snapshot.lanes.values():
        lane.state = LaneState.VERIFIED
        lane.connection_closed_at = datetime.now(UTC) - timedelta(seconds=3)
    record.snapshot.state = SessionState.VERIFIED
    return manager, record, start_watch(manager, record), clock


async def observe(
    manager: RunManager,
    record: SessionRecord,
    watch: CooldownWatch,
    check: dict[str, object] | Exception,
    after_seconds: float,
    lane_id: str = LAKEBASE,
) -> CooldownLaneSnapshot:
    """Apply one control-plane answer completed `after_seconds` into the cooldown."""

    applied = await manager._apply_cooldown_observation(
        record,
        watch,
        lane_id,
        check,
        watch.cooldown.started_at + timedelta(seconds=after_seconds),
    )
    assert applied is not None
    return applied[1].lanes[lane_id]


def at(watch: CooldownWatch, after_seconds: float) -> datetime:
    return watch.cooldown.started_at + timedelta(seconds=after_seconds)


def held_logs(caplog: pytest.LogCaptureFixture) -> list[logging.LogRecord]:
    return [record for record in caplog.records if record.getMessage().startswith(HELD_LOG)]


# --- The regression: the incident's two quick IDLE reads -------------------------------


@pytest.mark.parametrize(
    "shape", ["preverify", "settled_lakebase_verified", "settled_competitor_verified"]
)
async def test_two_quick_idle_reads_after_a_cut_off_connect_are_not_rest(shape: str) -> None:
    manager, record, watch, clock = await cut_off_towel(shape)

    first = await observe(manager, record, watch, idle(), 0)
    clock.advance(5)
    second = await observe(manager, record, watch, idle(), 5)

    # The unchanged code confirmed zero here, and the next bout rang into a start in flight.
    assert second.state == CooldownLaneState.WATCHING
    assert second.confirmed_at is None
    assert second.elapsed_ms is None
    assert second.confirmation_basis is None
    assert (first.observation_count, second.observation_count) == (1, 2)
    assert second.observed_state == "IDLE"
    assert first.status == second.status == held_status()


async def test_a_provider_update_inside_the_window_does_not_end_a_cut_off_hold() -> None:
    manager, record, watch, clock = await cut_off_towel()
    updated = watch.cooldown.lanes[LAKEBASE].started_at + timedelta(seconds=1)

    first = await observe(manager, record, watch, idle(updated), 2)
    clock.advance(5)
    second = await observe(manager, record, watch, idle(updated), 7)

    # `update_time` can move for reasons that are not a suspend, so it proves nothing alone.
    for lane in (first, second):
        assert lane.state == CooldownLaneState.WATCHING
        assert lane.confirmation_basis is None
        assert lane.provider_updated_at == updated
        assert lane.status == held_status()


# --- (a) Wake seen: the ordinary rule judges the IDLE reads after it ---------------------


@pytest.mark.parametrize(
    ("shape", "dwell_basis", "provider_basis", "confirmed_status"),
    [
        (
            "preverify",
            "preverify_towel_observed_idle_dwell",
            "preverify_towel_provider_idle",
            PREVERIFY_CONFIRMED,
        ),
        (
            "settled_lakebase_verified",
            "settled_towel_observed_idle_dwell",
            "settled_towel_provider_idle",
            SETTLED_TOWEL_CONFIRMED,
        ),
        (
            "settled_competitor_verified",
            "settled_towel_observed_idle_dwell",
            "settled_towel_provider_idle",
            SETTLED_TOWEL_CONFIRMED,
        ),
    ],
    ids=["preverify", "settled_lakebase_verified", "settled_competitor_verified"],
)
@pytest.mark.parametrize("corroborated", [False, True], ids=["dwell", "provider"])
async def test_after_a_wake_has_shown_the_ordinary_rule_confirms_idle(
    monkeypatch: pytest.MonkeyPatch,
    shape: str,
    dwell_basis: str,
    provider_basis: str,
    confirmed_status: str,
    corroborated: bool,
) -> None:
    manager, record, watch, clock = await cut_off_towel(shape)
    active = await lakebase_refusal(monkeypatch, current_state="ACTIVE")

    before = await observe(manager, record, watch, idle(), 0)
    assert before.state == CooldownLaneState.WATCHING
    clock.advance(5)
    woke = await observe(manager, record, watch, active, 5)
    assert woke.state == CooldownLaneState.WATCHING
    assert woke.observation_count == 0
    assert woke.observed_state is None
    assert woke.status == "Lakebase endpoint is ACTIVE, not IDLE"

    # The wake passes: Lakebase suspends 60 s after the cut-off connection let go.
    clock.advance(65)
    suspended_at = watch.cooldown.lanes[LAKEBASE].started_at + timedelta(seconds=69)
    first = await observe(manager, record, watch, idle(suspended_at if corroborated else None), 70)
    if corroborated:
        assert first.state == CooldownLaneState.CONFIRMED_ZERO
        assert first.confirmation_basis == provider_basis
        assert first.confirmed_at == at(watch, 70)
        assert first.status == confirmed_status
        return
    assert first.state == CooldownLaneState.WATCHING
    assert first.observation_count == 1
    assert first.status == UNPROVED_ACTIVITY
    clock.advance(5)
    second = await observe(manager, record, watch, idle(), 75)
    assert second.state == CooldownLaneState.CONFIRMED_ZERO
    assert second.confirmation_basis == dwell_basis
    assert second.confirmed_at == at(watch, 75)
    assert second.elapsed_ms == pytest.approx(
        (at(watch, 75) - watch.cooldown.lanes[LAKEBASE].started_at).total_seconds() * 1000
    )
    assert second.status == confirmed_status


# --- (b) Settled: IDLE without a break for the settle time ------------------------------


@pytest.mark.parametrize(
    ("final_after", "confirmed"),
    [(59.999, False), (60.0, True), (60.001, True), (90.0, True)],
)
async def test_unbroken_idle_for_the_settle_time_is_rest(
    final_after: float, confirmed: bool
) -> None:
    manager, record, watch, clock = await cut_off_towel()

    previous = 0.0
    for after in (0.0, 5.0, 30.0):
        clock.advance(after - previous)
        previous = after
        lane = await observe(manager, record, watch, idle(), after)
        assert lane.state == CooldownLaneState.WATCHING
        assert lane.status == held_status()
    clock.advance(final_after - previous)
    lane = await observe(manager, record, watch, idle(), final_after)

    assert lane.observation_count == 4
    if not confirmed:
        assert lane.state == CooldownLaneState.WATCHING
        assert lane.confirmed_at is None
        assert lane.status == held_status()
        return
    assert lane.state == CooldownLaneState.CONFIRMED_ZERO
    assert lane.confirmation_basis == CUTOFF_BASIS
    assert lane.confirmed_at == at(watch, final_after)
    assert lane.elapsed_ms == pytest.approx(
        (at(watch, final_after) - watch.cooldown.lanes[LAKEBASE].started_at).total_seconds()
        * 1000
    )
    assert lane.status == settled_status()


@pytest.mark.parametrize("shape", ["settled_lakebase_verified", "settled_competitor_verified"])
async def test_a_settled_towel_without_a_close_settles_the_same_way(shape: str) -> None:
    manager, record, watch, clock = await cut_off_towel(shape)

    await observe(manager, record, watch, idle(), 0)
    clock.advance(60)
    lane = await observe(manager, record, watch, idle(), 60)

    assert lane.state == CooldownLaneState.CONFIRMED_ZERO
    assert lane.confirmation_basis == CUTOFF_BASIS
    assert lane.status == settled_status()


async def test_one_idle_read_never_settles_however_long_the_cooldown_has_run() -> None:
    manager, record, watch, clock = await cut_off_towel()

    clock.advance(600)
    lane = await observe(manager, record, watch, idle(), 600)

    assert lane.state == CooldownLaneState.WATCHING
    assert lane.observation_count == 1


@pytest.mark.parametrize(
    "failure",
    [
        TimeoutError(),
        RuntimeError("temporary control-plane failure"),
        TargetConfigurationError("A Lakebase control-plane request failed"),
    ],
    ids=["timeout", "runtime-error", "control-plane-error"],
)
async def test_a_failed_read_restarts_the_settle_time_and_is_not_a_wake(
    failure: Exception,
) -> None:
    manager, record, watch, clock = await cut_off_towel()

    await observe(manager, record, watch, idle(), 0)
    clock.advance(30)
    gap = await observe(manager, record, watch, failure, 30)
    assert gap.state == CooldownLaneState.WATCHING
    assert gap.status == "Control-plane check delayed; retrying"
    # A wake keeps the endpoint ACTIVE for at least 60 s, so it can only hide in a gap
    # between reads, and a failed read is a gap.
    assert gap.observation_count == 0

    clock.advance(10)
    restart = await observe(manager, record, watch, idle(), 40)
    assert restart.observation_count == 1
    # 99.999 s since the first IDLE, but only 59.999 s since the error. Had the error
    # counted as a wake, the ordinary rule would have confirmed this second read.
    clock.advance(59.999)
    still = await observe(manager, record, watch, idle(), 99.999)
    assert still.state == CooldownLaneState.WATCHING
    assert still.observation_count == 2
    assert still.status == held_status()

    clock.advance(0.001)
    settled = await observe(manager, record, watch, idle(), 100)
    assert settled.state == CooldownLaneState.CONFIRMED_ZERO
    assert settled.confirmation_basis == CUTOFF_BASIS
    assert settled.confirmed_at == at(watch, 100)


@pytest.mark.parametrize(
    ("current_state", "disabled", "message"),
    [
        ("ACTIVE", True, "Lakebase is disabled, not naturally suspended at scale zero"),
        (None, False, "Lakebase endpoint is UNKNOWN, not IDLE"),
        ("", False, "Lakebase endpoint is UNKNOWN, not IDLE"),
    ],
    ids=["disabled", "no-state", "empty-state"],
)
async def test_a_disabled_endpoint_or_an_answer_with_no_state_is_not_a_wake(
    monkeypatch: pytest.MonkeyPatch,
    current_state: str | None,
    disabled: bool,
    message: str,
) -> None:
    refusal = await lakebase_refusal(monkeypatch, current_state=current_state, disabled=disabled)
    assert str(refusal) == message
    assert refusal.observed_state is None
    manager, record, watch, clock = await cut_off_towel()

    await observe(manager, record, watch, idle(), 0)
    clock.advance(5)
    refused = await observe(manager, record, watch, refusal, 5)
    assert refused.observation_count == 0
    assert refused.status == message
    clock.advance(5)
    await observe(manager, record, watch, idle(), 10)
    clock.advance(5)
    lane = await observe(manager, record, watch, idle(), 15)

    assert lane.state == CooldownLaneState.WATCHING
    assert lane.status == held_status()


# --- The answer `assert_armed` gives -----------------------------------------------------


async def test_assert_armed_names_a_definite_state_only_when_it_saw_one(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    active = await lakebase_refusal(monkeypatch, current_state="ACTIVE")
    assert str(active) == "Lakebase endpoint is ACTIVE, not IDLE"
    assert active.observed_state == "ACTIVE"
    assert (await lakebase_refusal(monkeypatch, current_state=None)).observed_state is None
    disabled = await lakebase_refusal(monkeypatch, current_state="ACTIVE", disabled=True)
    assert disabled.observed_state is None
    # Every other refusal carries no state, as before.
    other = TargetNotArmedError("Aurora writer control plane is not available")
    assert other.observed_state is None


# --- What does not change ----------------------------------------------------------------


@pytest.mark.parametrize("corroborated", [False, True])
async def test_a_towel_before_the_bell_still_confirms_on_two_idle_reads(
    caplog: pytest.LogCaptureFixture,
    corroborated: bool,
) -> None:
    caplog.set_level(logging.WARNING, logger="server.manager")
    manager, record, watch, clock = await towel_before_the_bell()
    updated = watch.cooldown.lanes[LAKEBASE].started_at + timedelta(seconds=1)

    first = await observe(manager, record, watch, idle(updated if corroborated else None), 2)
    if corroborated:
        assert first.state == CooldownLaneState.CONFIRMED_ZERO
        assert first.confirmation_basis == "preverify_towel_provider_idle"
    else:
        assert first.state == CooldownLaneState.WATCHING
        assert first.status == UNPROVED_ACTIVITY
        clock.advance(5)
        second = await observe(manager, record, watch, idle(), 7)
        assert second.state == CooldownLaneState.CONFIRMED_ZERO
        assert second.confirmation_basis == "preverify_towel_observed_idle_dwell"
        assert second.confirmed_at == at(watch, 7)
        assert second.status == PREVERIFY_CONFIRMED
    assert held_logs(caplog) == []


@pytest.mark.parametrize("corroborated", [False, True])
async def test_a_verified_bout_still_confirms_on_two_idle_reads_or_provider_corroboration(
    caplog: pytest.LogCaptureFixture,
    corroborated: bool,
) -> None:
    caplog.set_level(logging.WARNING, logger="server.manager")
    manager, record, watch, clock = await verified_bout()
    updated = watch.cooldown.lanes[LAKEBASE].started_at + timedelta(seconds=1)

    first = await observe(manager, record, watch, idle(updated if corroborated else None), 2)
    if corroborated:
        assert first.state == CooldownLaneState.CONFIRMED_ZERO
        assert first.confirmation_basis == "provider_update_corroboration"
        assert first.confirmed_at == at(watch, 2)
    else:
        assert first.state == CooldownLaneState.WATCHING
        clock.advance(5)
        second = await observe(manager, record, watch, idle(), 7)
        assert second.state == CooldownLaneState.CONFIRMED_ZERO
        assert second.confirmation_basis == "observed_idle_dwell"
        assert second.confirmed_at == at(watch, 7)
    assert held_logs(caplog) == []


async def test_a_towel_after_lakebase_verified_and_closed_still_confirms_on_two_reads() -> None:
    manager, record, clock = await round_one_record(competitor=CompetitorId.AURORA_SERVERLESS_V2)
    record.run_started_monotonic_ns = clock.now_ns - 4_000_000_000
    lakebase = record.snapshot.lanes[LAKEBASE]
    lakebase.state = LaneState.VERIFIED
    lakebase.connection_closed_at = datetime.now(UTC) - timedelta(seconds=3)
    record.snapshot.lanes[COMPETITOR].state = LaneState.TOWELLED
    towel(record)
    watch = start_watch(manager, record)

    await observe(manager, record, watch, idle(), 0)
    clock.advance(5)
    lane = await observe(manager, record, watch, idle(), 5)

    assert lane.state == CooldownLaneState.CONFIRMED_ZERO
    assert lane.confirmation_basis == "observed_idle_dwell"


async def test_a_failed_read_outside_a_cut_off_cooldown_still_keeps_the_idle_count() -> None:
    manager, record, watch, clock = await verified_bout()

    await observe(manager, record, watch, idle(), 0)
    clock.advance(5)
    gap = await observe(manager, record, watch, RuntimeError("temporary"), 5)
    assert gap.observation_count == 1
    clock.advance(5)
    lane = await observe(manager, record, watch, idle(), 10)

    assert lane.state == CooldownLaneState.CONFIRMED_ZERO
    assert lane.observation_count == 2


async def test_the_competitor_lane_is_untouched_by_a_cut_off_cooldown() -> None:
    manager, record, watch, clock = await cut_off_towel("settled_competitor_verified")
    aurora_closed = watch.cooldown.lanes[COMPETITOR].started_at

    held = await observe(manager, record, watch, idle(), 0)
    assert held.observation_count == 1
    delayed = await observe(manager, record, watch, RuntimeError("temporary"), 1, COMPETITOR)
    assert delayed.status == "Control-plane check delayed; retrying"
    # A definite state, so only the lane it came from keeps it from reading as a wake.
    waiting = await observe(
        manager,
        record,
        watch,
        TargetNotArmedError(
            "Aurora is waiting for a successful pause event", observed_state="AVAILABLE"
        ),
        2,
        COMPETITOR,
    )
    assert waiting.state == CooldownLaneState.WATCHING
    assert waiting.status == "Aurora is waiting for a successful pause event"
    # The opponent's answers neither end Lakebase's run nor count as Lakebase's wake.
    clock.advance(5)
    still = await observe(manager, record, watch, idle(), 5)
    assert still.observation_count == 2
    assert still.state == CooldownLaneState.WATCHING

    paused = await observe(
        manager,
        record,
        watch,
        {"state": "ZERO", "observed_at": (aurora_closed + timedelta(seconds=3)).isoformat()},
        6,
        COMPETITOR,
    )
    assert paused.state == CooldownLaneState.CONFIRMED_ZERO
    assert paused.confirmation_basis == "observed_samples"
    assert paused.confirmed_at == aurora_closed + timedelta(seconds=3)
    assert paused.status == "Control plane confirmed zero"


async def test_an_opponent_with_no_scale_to_zero_is_still_not_supported() -> None:
    manager, record, watch, _ = await cut_off_towel()

    lane = await observe(
        manager,
        record,
        watch,
        {"eligible": False, "state": "NO_SCALE_TO_ZERO", "reason": "No automatic wake."},
        0,
        COMPETITOR,
    )

    assert lane.state == CooldownLaneState.NOT_SUPPORTED
    assert lane.confirmation_basis == "engine_capability"
    assert lane.status == "No automatic scale-to-zero"


# --- The one diagnostic line --------------------------------------------------------------


async def test_a_cut_off_hold_logs_one_warning_per_watch(
    monkeypatch: pytest.MonkeyPatch,
    caplog: pytest.LogCaptureFixture,
) -> None:
    caplog.set_level(logging.WARNING, logger="server.manager")
    manager, record, watch, clock = await cut_off_towel()
    stale = watch.cooldown.lanes[LAKEBASE].started_at - timedelta(minutes=3)

    await observe(manager, record, watch, idle(stale), 0)
    logged = held_logs(caplog)
    assert len(logged) == 1
    assert logged[0].levelno == logging.WARNING
    message = logged[0].getMessage()
    assert f"session={record.snapshot.id}" in message
    assert "settle_seconds=60" in message
    # `update_time` as `assert_armed` carried it, uninterpreted.
    assert f"update_time={stale.isoformat()!r}" in message

    # Not per poll: more held reads, a wake and the reads after it add nothing.
    clock.advance(5)
    await observe(manager, record, watch, idle(stale), 5)
    clock.advance(5)
    await observe(manager, record, watch, RuntimeError("temporary"), 10)
    clock.advance(5)
    await observe(manager, record, watch, idle(stale), 15)
    clock.advance(5)
    active = await lakebase_refusal(monkeypatch, current_state="ACTIVE")
    await observe(manager, record, watch, active, 20)
    clock.advance(70)
    await observe(manager, record, watch, idle(stale), 90)
    assert len(held_logs(caplog)) == 1

    # A new watch of a new cooldown says so once more.
    later = start_watch(manager, record)
    await observe(manager, record, later, idle(None), 0)
    await observe(manager, record, later, idle(None), 1)
    again = held_logs(caplog)
    assert len(again) == 2
    assert "update_time=None" in again[1].getMessage()


# --- The settle time's environment variable ---------------------------------------------


@pytest.mark.parametrize(
    ("raw", "expected"),
    [(None, 60.0), ("90", 90.0), ("0.5", 0.5), ("0", 0.001), ("-30", 0.001)],
)
async def test_the_settle_time_comes_from_its_environment_variable(
    monkeypatch: pytest.MonkeyPatch,
    raw: str | None,
    expected: float,
) -> None:
    if raw is None:
        monkeypatch.delenv(SETTLE_ENV, raising=False)
    else:
        monkeypatch.setenv(SETTLE_ENV, raw)

    assert RunManager()._lakebase_cutoff_settle == expected


async def test_a_configured_settle_time_is_the_one_held_and_said(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    monkeypatch.setenv(SETTLE_ENV, "90")
    manager, record, watch, clock = await cut_off_towel()

    await observe(manager, record, watch, idle(), 0)
    clock.advance(89.999)
    held = await observe(manager, record, watch, idle(), 89.999)
    assert held.state == CooldownLaneState.WATCHING
    assert held.status == held_status("90")
    clock.advance(0.001)
    settled = await observe(manager, record, watch, idle(), 90)

    assert settled.state == CooldownLaneState.CONFIRMED_ZERO
    assert settled.confirmation_basis == CUTOFF_BASIS
    assert settled.status == settled_status("90")


async def test_the_settle_time_floor_still_needs_two_reads(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    monkeypatch.setenv(SETTLE_ENV, "0")
    manager, record, watch, clock = await cut_off_towel()

    first = await observe(manager, record, watch, idle(), 0)
    assert first.state == CooldownLaneState.WATCHING
    assert first.status == held_status("0.001")
    clock.advance(0.001)
    second = await observe(manager, record, watch, idle(), 0.001)

    assert second.state == CooldownLaneState.CONFIRMED_ZERO
    assert second.confirmation_basis == CUTOFF_BASIS


# --- Through the manager: whether the bell had rung is the runner's own mark ------------


class StalledConnect:
    """Lakebase's timed connect, still waiting on a compute start when the towel lands."""

    id = LAKEBASE
    name = "Lakebase"

    def __init__(self, started: asyncio.Event) -> None:
        self.started = started

    async def attempt(self, nonce: str, expected_value: str, timeout_seconds: float) -> None:
        self.started.set()
        await asyncio.Event().wait()


class SlowStartLakebase:
    """Round 1's Lakebase lane, with every cooldown read answered by the test.

    Arm and the bell's re-check read IDLE at once. A cooldown read, the only kind that names
    `not_before`, waits for the answer the test gives next, so the test decides how many
    reads there are and what its clock says when each is applied.
    """

    id = LAKEBASE
    name = "Lakebase"

    def __init__(self, *, hold_prepare: bool = False) -> None:
        self.prepare_entered = asyncio.Event()
        self.allow_prepare = asyncio.Event()
        if not hold_prepare:
            self.allow_prepare.set()
        self.connect_started = asyncio.Event()
        self.cooldown_reads = 0
        self.answers: asyncio.Queue[dict[str, object] | Exception] = asyncio.Queue()

    async def assert_armed(self, *, not_before: datetime | None = None) -> dict[str, object]:
        if not_before is None:
            return idle()
        self.cooldown_reads += 1
        answer = await self.answers.get()
        if isinstance(answer, Exception):
            raise answer
        return answer

    async def prepare(self) -> StalledConnect:
        self.prepare_entered.set()
        await self.allow_prepare.wait()
        return StalledConnect(self.connect_started)


class NoScaleToZero:
    id = COMPETITOR
    name = "RDS PostgreSQL"

    async def assert_armed(self, *, not_before: datetime | None = None) -> dict[str, object]:
        return {
            "eligible": False,
            "state": "NO_SCALE_TO_ZERO",
            "reason": "No automatic connection-triggered wake.",
        }

    async def prepare(self) -> None:
        raise AssertionError("A lane with no scale-to-zero is never prepared")


class SlowStartResolver:
    def __init__(self, lakebase: SlowStartLakebase) -> None:
        self.lakebase = lakebase

    def resolve(self, competitor: CompetitorId) -> tuple[SlowStartLakebase, NoScaleToZero]:
        assert competitor == CompetitorId.RDS_POSTGRES
        return self.lakebase, NoScaleToZero()


async def until(predicate: Callable[[], bool], what: str) -> None:
    """Wait for background work to get somewhere. The bound only turns a hang into a failure."""

    for _ in range(30_000):
        if predicate():
            return
        await asyncio.sleep(0.001)
    raise AssertionError(f"never happened: {what}")


async def started_bout(
    lakebase: SlowStartLakebase,
) -> tuple[RunManager, SessionRecord, CooldownClock]:
    # A verifier that would wait minutes on the stalled connect: only the towel ends it.
    verifier = NeutralVerifier(
        RetryPolicy(
            overall_timeout_seconds=600,
            attempt_timeout_seconds=300,
            initial_delay_seconds=0.001,
            maximum_delay_seconds=0.001,
        )
    )
    manager = RunManager(resolver=SlowStartResolver(lakebase), verifier=verifier)
    manager._arm_poll = 0.001
    clock = CooldownClock()
    manager._cooldown_clock_ns = clock
    created = await manager.create(
        SessionCreate(
            competitor=CompetitorId.RDS_POSTGRES,
            primary_persona="sre",
            corners=[Corner.PERFORMANCE],
            round_id=RoundId.WAKE_IDLE_APP,
        )
    )
    record = manager._records[created.id]
    await manager.start_arm(created.id)
    await until(lambda: record.snapshot.state == SessionState.ARMED, "the card armed")
    await manager.start_run(created.id)
    return manager, record, clock


def cooldown_ready(record: SessionRecord) -> Callable[[], bool]:
    return lambda: (
        record.snapshot.cooldown is not None
        and record.snapshot.cooldown.state == CooldownState.READY
    )


async def answer_read(
    lakebase: SlowStartLakebase,
    record: SessionRecord,
    number: int,
    answer: dict[str, object] | Exception,
) -> None:
    """Give the `number`th cooldown read its answer, and wait until the watch has applied it.

    The watch applies every read of a poll before it starts the next, so the next read
    beginning is the sign this one has been applied, and the clock may move. A cooldown
    that reads READY instead has applied it too, and starts no next read.
    """

    await until(lambda: lakebase.cooldown_reads == number, f"cooldown read {number}")
    lakebase.answers.put_nowait(answer)
    ready = cooldown_ready(record)
    await until(
        lambda: lakebase.cooldown_reads == number + 1 or ready(),
        f"cooldown read {number} applied",
    )


async def test_a_towel_that_cuts_off_lakebases_connect_holds_the_round_until_idle_settles(
    caplog: pytest.LogCaptureFixture,
) -> None:
    caplog.set_level(logging.WARNING, logger="server.manager")
    lakebase = SlowStartLakebase()
    manager, record, clock = await started_bout(lakebase)
    try:
        await asyncio.wait_for(lakebase.connect_started.wait(), timeout=30)
        towelled = await manager.start_towel(record.snapshot.id)
        assert towelled.state == SessionState.TOWELLED
        assert towelled.lanes[LAKEBASE].state == LaneState.TOWELLED
        assert towelled.towel is not None and LAKEBASE in towelled.towel.censored_lower_bounds_ms
        assert record.run_started_monotonic_ns is not None

        await answer_read(lakebase, record, 1, idle())
        clock.advance(5)
        # The read that reopened the round in the release run.
        await answer_read(lakebase, record, 2, idle())
        held = await manager.get(record.snapshot.id)
        assert held.towel is not None and held.towel.state == TowelState.READY
        assert held.cooldown is not None
        assert held.cooldown.state == CooldownState.WATCHING
        assert held.cooldown.lanes[LAKEBASE].state == CooldownLaneState.WATCHING
        assert held.cooldown.lanes[LAKEBASE].observation_count == 2
        assert held.cooldown.lanes[LAKEBASE].status == held_status()
        assert len(held_logs(caplog)) == 1

        clock.advance(55)
        lakebase.answers.put_nowait(idle())
        await until(cooldown_ready(record), "the cooldown read READY")
        assert record.snapshot.cooldown is not None
        lane = record.snapshot.cooldown.lanes[LAKEBASE]
        assert lane.confirmation_basis == CUTOFF_BASIS
        assert lane.status == settled_status()
        assert len(held_logs(caplog)) == 1
    finally:
        await manager.close()


async def test_a_towel_that_beats_the_runner_to_its_start_reopens_on_two_idle_reads(
    caplog: pytest.LogCaptureFixture,
) -> None:
    caplog.set_level(logging.WARNING, logger="server.manager")
    lakebase = SlowStartLakebase(hold_prepare=True)
    manager, record, clock = await started_bout(lakebase)
    try:
        await asyncio.wait_for(lakebase.prepare_entered.wait(), timeout=30)
        towelled = await manager.start_towel(record.snapshot.id)
        assert towelled.state == SessionState.TOWELLED
        assert towelled.lanes[LAKEBASE].status == "Toweled before the bell · not timed"
        lakebase.allow_prepare.set()

        await answer_read(lakebase, record, 1, idle())
        clock.advance(5)
        await answer_read(lakebase, record, 2, idle())
        await until(cooldown_ready(record), "the cooldown read READY")

        # The runner never crossed its timed start, so nothing was sent to connect.
        assert record.run_started_monotonic_ns is None
        assert not lakebase.connect_started.is_set()
        assert record.snapshot.cooldown is not None
        lane = record.snapshot.cooldown.lanes[LAKEBASE]
        assert lane.confirmation_basis == "preverify_towel_observed_idle_dwell"
        assert held_logs(caplog) == []
    finally:
        await manager.close()
