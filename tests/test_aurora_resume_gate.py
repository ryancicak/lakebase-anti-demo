"""Round 1's Aurora gate: a zero-capacity sample older than the writer's newest move proves nothing.

On 2026-12-03 a Round 1 bout armed on two zero one-minute capacity samples (18:03 and 18:04 UTC)
while RDS had already resumed the writer for another connection: `Initiated resume` at
18:05:18.670, `Successfully resumed` at 18:05:37.869. The round armed at 18:05:44.97, the bell
rang at 18:05:47.43, and Aurora answered in 341 ms because it was already awake. The sampler
decided alone whenever the newest RDS event was not a fresh `Successfully paused`, so an event
saying the writer had moved could only narrate the wait, never stop it.

The gate now counts a zero sample only if its minute began after the newest RDS transition that
is not `Successfully paused`, and refuses with the wait reason the room already reads. These
tests replay the incident, pin the bell's re-check to the same rule, and pin everything around
the rule that must not move: the fresh-pause fast path, the no-events path, and the re-do clock.
"""

import asyncio
import logging
from collections.abc import Callable
from datetime import UTC, datetime, timedelta
from types import SimpleNamespace

import pytest

from server.manager import RunManager
from server.models import CompetitorId, Corner, RoundId, SessionCreate, SessionState
from server.targets import (
    AuroraCredentialProvider,
    LiveTarget,
    PsycopgPreparedTarget,
    TargetNotArmedError,
    _aurora_pause_wait_reason,
)
from tests.test_manager import FakeLiveTarget, make_verifier
from tests.test_targets import FakeAuroraSession, RecordingCloudWatchClient, configure_aurora

WRITER = "anti-demo-aurora-writer"
#: The fake cluster's `SecondsUntilAutoPause`.
AUTO_PAUSE_SECONDS = 300

INITIATED_RESUME = f"Initiated resume for the DB instance: {WRITER} due to user activity"
RESUMED = f"Successfully resumed the DB instance: {WRITER}"
INITIATED_PAUSE = f"Initiated pause for the DB instance: {WRITER}"
PAUSED = f"Successfully paused the DB instance: {WRITER}"

#: When the incident's bout armed. The gate measures freshness against `datetime.now`, so the
#: incident is replayed with every time shifted by the same amount to put its arm at "now".
INCIDENT_ARMED_AT = datetime(2026, 12, 3, 18, 5, 44, 970000, tzinfo=UTC)


def _incident_clock() -> Callable[..., datetime]:
    shift = datetime.now(UTC) - INCIDENT_ARMED_AT

    def at(hour: int, minute: int, second: int, microsecond: int = 0) -> datetime:
        return datetime(2026, 12, 3, hour, minute, second, microsecond, tzinfo=UTC) + shift

    return at


def _event(when: datetime, message: str) -> dict[str, object]:
    return {"Date": when, "Message": message}


def _samples(*starts: datetime, capacity: float = 0.0) -> list[dict[str, object]]:
    # CloudWatch stamps each one-minute datapoint with the start of its minute.
    return [{"Timestamp": start, "Maximum": capacity} for start in starts]


def _ago(seconds: float) -> datetime:
    return datetime.now(UTC) - timedelta(seconds=seconds)


def _aurora(
    monkeypatch: pytest.MonkeyPatch,
    *,
    events: list[dict[str, object]],
    samples: list[dict[str, object]],
) -> FakeAuroraSession:
    configure_aurora(monkeypatch)
    session = FakeAuroraSession(events=events)
    session.cloudwatch = RecordingCloudWatchClient(samples)
    monkeypatch.setattr("server.targets.boto3.Session", lambda **kwargs: session)
    return session


def _incident_session(monkeypatch: pytest.MonkeyPatch) -> tuple[FakeAuroraSession, datetime]:
    """The incident's view at its arm: two zero samples, both older than a resume."""

    at = _incident_clock()
    resumed_at = at(18, 5, 37, 869000)
    session = _aurora(
        monkeypatch,
        # Aurora had been asleep for longer than the hour the events cover, so the window
        # holds only the resume that something else's connection set off.
        events=[_event(at(18, 5, 18, 670000), INITIATED_RESUME), _event(resumed_at, RESUMED)],
        samples=_samples(at(18, 3, 0), at(18, 4, 0)),
    )
    return session, resumed_at


async def test_a_resume_newer_than_both_samples_refuses_the_arm(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    session, resumed_at = _incident_session(monkeypatch)

    with pytest.raises(TargetNotArmedError) as raised:
        await AuroraCredentialProvider().assert_armed()

    # The existing wait reason, word for word: the room reads why it waits, as it did.
    assert str(raised.value) == _aurora_pause_wait_reason(
        WRITER, resumed_at, RESUMED, AUTO_PAUSE_SECONDS
    )
    # The samples were read, and they were zero and recent. Their age relative to the resume is
    # the only thing that refused them.
    assert len(session.cloudwatch.requests) == 1


async def test_the_bell_refuses_a_resume_that_landed_after_the_arm(
    monkeypatch: pytest.MonkeyPatch,
    caplog: pytest.LogCaptureFixture,
) -> None:
    """The bell re-runs the same check after preparing credentials, before any lane connects.

    The arm here passes on the sampler exactly as the incident's did. A resume then lands
    between the arm and the bell, and the bell's re-check must refuse on the very samples the
    arm accepted, with no timed transaction begun.
    """

    caplog.set_level(logging.ERROR, logger="server.manager")
    session = _aurora(monkeypatch, events=[], samples=_samples(_ago(165), _ago(105)))
    connections: list[str] = []

    async def no_connection(self, nonce: str, expected_value: str, timeout_seconds: float):
        connections.append(self.id)
        raise AssertionError("a refused bell must not open a lane connection")

    monkeypatch.setattr(PsycopgPreparedTarget, "attempt", no_connection)
    lakebase = FakeLiveTarget("lakebase", "Lakebase", 0.005)
    aurora = LiveTarget("competitor", "Aurora Serverless v2", AuroraCredentialProvider())
    manager = RunManager(
        resolver=SimpleNamespace(resolve=lambda _competitor: (lakebase, aurora)),
        verifier=make_verifier(),
    )
    created = await manager.create(
        SessionCreate(
            competitor=CompetitorId.AURORA_SERVERLESS_V2,
            primary_persona="sre",
            corners=[Corner.PERFORMANCE],
            round_id=RoundId.WAKE_IDLE_APP,
        )
    )

    await manager.start_arm(created.id)
    armed = await _settled(manager, created.id, SessionState.ARMED)
    assert armed.lanes["competitor"].status == "Scale zero verified"

    resumed_at = datetime.now(UTC)
    session.rds.events = [_event(resumed_at, INITIATED_RESUME)]
    await manager.start_run(created.id)
    failed = await _settled(manager, created.id, SessionState.FAILED)

    assert failed.failure is not None
    assert "Start state changed before the bell; no timed transaction began" in failed.failure
    assert connections == []
    assert failed.lanes["lakebase"].elapsed_ms is None
    assert failed.lanes["competitor"].elapsed_ms is None
    # One look at arm, one at the bell; the refusal names the resume in the operator log.
    assert lakebase.arm_calls == 2
    assert _aurora_pause_wait_reason(
        WRITER, resumed_at, INITIATED_RESUME, AUTO_PAUSE_SECONDS
    ) in caplog.text
    await manager.close()


async def test_the_arm_holds_while_the_samples_predate_a_resume_and_the_room_reads_why(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    monkeypatch.setenv("ANTI_DEMO_ARM_POLL_SECONDS", "0.01")
    session, resumed_at = _incident_session(monkeypatch)
    reason = _aurora_pause_wait_reason(WRITER, resumed_at, RESUMED, AUTO_PAUSE_SECONDS)
    lakebase = FakeLiveTarget("lakebase", "Lakebase", 0.005)
    aurora = LiveTarget("competitor", "Aurora Serverless v2", AuroraCredentialProvider())
    manager = RunManager(
        resolver=SimpleNamespace(resolve=lambda _competitor: (lakebase, aurora)),
        verifier=make_verifier(),
    )
    created = await manager.create(
        SessionCreate(
            competitor=CompetitorId.AURORA_SERVERLESS_V2,
            primary_persona="sre",
            corners=[Corner.PERFORMANCE],
            round_id=RoundId.WAKE_IDLE_APP,
        )
    )
    record = manager._records[created.id]

    await manager.start_arm(created.id)
    waiting = await _first_event(record, "arm_waiting")

    assert waiting.payload["status"] == reason
    assert (await manager.get(created.id)).state == SessionState.CHECKING

    # The successful pause lands (compressed in time: AWS cannot really pause it for five
    # minutes) and the very next look arms on the event, as it always has.
    paused_at = datetime.now(UTC)
    session.rds.events = [*session.rds.events, _event(paused_at, PAUSED)]
    await _settled(manager, created.id, SessionState.ARMED)
    armed = await _first_event(record, "armed")

    assert armed.payload["evidence"]["competitor"]["evidence"] == "RDS_EVENT_SUCCESSFULLY_PAUSED"
    assert armed.payload["evidence"]["competitor"]["observed_at"] == paused_at.isoformat()
    await manager.close()


@pytest.mark.parametrize("watching", [False, True], ids=["arm_or_bell", "return_to_idle_watch"])
async def test_zero_samples_that_begin_after_the_resume_still_arm(
    monkeypatch: pytest.MonkeyPatch,
    watching: bool,
) -> None:
    # The pause event never arrived. Capacity cannot read zero while the writer is up, so two
    # zero minutes that began after the resume are proof enough, and the round is not held
    # forever waiting for an event AWS did not publish.
    resumed_at = _ago(385)
    session = _aurora(
        monkeypatch,
        events=[_event(_ago(400), INITIATED_RESUME), _event(resumed_at, RESUMED)],
        samples=_samples(_ago(150), _ago(90)),
    )
    not_before = _ago(240) if watching else None

    evidence = await AuroraCredentialProvider().assert_armed(not_before=not_before)

    assert evidence["state"] == "SCALE_ZERO"
    assert evidence["samples"] == 2
    assert "evidence" not in evidence
    assert len(session.cloudwatch.requests) == 1


async def test_an_initiated_pause_newer_than_a_sample_refuses_with_its_wait_reason(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    # AWS has only begun to pause. The first sample's minute began before that, while the
    # writer was still up, so it cannot count even though it reads zero.
    began_at = _ago(100)
    _aurora(
        monkeypatch,
        events=[
            _event(_ago(700), INITIATED_RESUME),
            _event(_ago(685), RESUMED),
            _event(began_at, INITIATED_PAUSE),
        ],
        samples=_samples(_ago(150), _ago(90)),
    )

    with pytest.raises(TargetNotArmedError) as raised:
        await AuroraCredentialProvider().assert_armed()

    assert str(raised.value) == _aurora_pause_wait_reason(
        WRITER, began_at, INITIATED_PAUSE, AUTO_PAUSE_SECONDS
    )
    assert "began pausing" in str(raised.value)


async def test_samples_that_begin_after_an_initiated_pause_arm_without_its_success_event(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    _aurora(
        monkeypatch,
        events=[
            _event(_ago(800), INITIATED_RESUME),
            _event(_ago(785), RESUMED),
            _event(_ago(200), INITIATED_PAUSE),
        ],
        samples=_samples(_ago(150), _ago(90)),
    )

    evidence = await AuroraCredentialProvider().assert_armed()

    assert evidence["state"] == "SCALE_ZERO"
    assert evidence["samples"] == 2
    assert "evidence" not in evidence


async def test_a_resume_during_the_return_to_idle_watch_is_not_confirmed_from_older_samples(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    # The watch's own clock began five minutes ago and Aurora paused inside it. Then something
    # woke it again. Both samples are zero and both began after the watch's clock, which is all
    # the re-do clock asks; they began before the new resume, which is what now refuses them.
    woke_at = _ago(20)
    _aurora(
        monkeypatch,
        events=[
            _event(_ago(277), INITIATED_PAUSE),
            _event(_ago(270), PAUSED),
            _event(woke_at, INITIATED_RESUME),
        ],
        samples=_samples(_ago(150), _ago(90)),
    )

    with pytest.raises(TargetNotArmedError) as raised:
        await AuroraCredentialProvider().assert_armed(not_before=_ago(300))

    assert str(raised.value) == _aurora_pause_wait_reason(
        WRITER, woke_at, INITIATED_RESUME, AUTO_PAUSE_SECONDS
    )


@pytest.mark.parametrize("watching", [False, True], ids=["arm_or_bell", "return_to_idle_watch"])
async def test_a_fresh_successful_pause_still_arms_at_once_without_reading_capacity(
    monkeypatch: pytest.MonkeyPatch,
    watching: bool,
) -> None:
    paused_at = _ago(40)
    session = _aurora(
        monkeypatch,
        events=[
            _event(_ago(540), INITIATED_RESUME),
            _event(_ago(525), RESUMED),
            _event(_ago(47), INITIATED_PAUSE),
            _event(paused_at, PAUSED),
        ],
        # Still reporting capacity: the event wins the instant it lands, as before.
        samples=_samples(_ago(150), _ago(90), capacity=1.5),
    )
    not_before = _ago(480) if watching else None

    evidence = await AuroraCredentialProvider().assert_armed(not_before=not_before)

    assert evidence["evidence"] == "RDS_EVENT_SUCCESSFULLY_PAUSED"
    assert evidence["observed_at"] == paused_at.isoformat()
    assert session.cloudwatch.requests == []


@pytest.mark.parametrize(
    ("ages", "capacity", "refusal"),
    [
        ((150, 90), 0.0, None),
        ((150, 90), 1.5, "Aurora writer has not produced two consecutive zero-capacity samples"),
        ((400, 340), 0.0, "Aurora zero-capacity evidence is stale"),
        ((90,), 0.0, "Aurora needs two recent writer-level capacity samples to prove scale zero"),
    ],
    ids=["zero_and_recent", "awake", "stale", "one_sample"],
)
async def test_with_no_events_the_sampler_decides_exactly_as_before(
    monkeypatch: pytest.MonkeyPatch,
    ages: tuple[int, ...],
    capacity: float,
    refusal: str | None,
) -> None:
    # Asleep for longer than the hour the events cover: the events have nothing to say, so
    # there is nothing for a sample to be older than.
    _aurora(
        monkeypatch,
        events=[],
        samples=_samples(*(_ago(age) for age in ages), capacity=capacity),
    )

    if refusal is None:
        evidence = await AuroraCredentialProvider().assert_armed()
        assert evidence["state"] == "SCALE_ZERO"
        assert evidence["samples"] == 2
        return
    with pytest.raises(TargetNotArmedError) as raised:
        await AuroraCredentialProvider().assert_armed()
    assert str(raised.value) == refusal


async def test_the_redo_clock_still_refuses_first_and_in_its_own_words(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    # Both samples are older than the re-do clock and older than the resume. The newest event
    # is a pause from before the clock, so no event explains the wait, and the re-do clock's
    # refusal still speaks first, exactly as it did.
    _aurora(
        monkeypatch,
        events=[_event(_ago(200), INITIATED_RESUME), _event(_ago(120), PAUSED)],
        samples=_samples(_ago(250), _ago(190)),
    )

    with pytest.raises(TargetNotArmedError) as raised:
        await AuroraCredentialProvider().assert_armed(not_before=_ago(60))

    assert str(raised.value) == (
        "Aurora is waiting for two zero-capacity samples after the re-do clock began"
    )


async def _settled(manager: RunManager, session_id: str, state: SessionState):
    for _ in range(500):
        snapshot = await manager.get(session_id)
        if snapshot.state == state:
            return snapshot
        await asyncio.sleep(0.01)
    raise AssertionError(f"Session never reached {state}; it is {snapshot.state}")


async def _first_event(record, name: str):
    for _ in range(500):
        for event in record.event_log.events:
            if event.event == name:
                return event
        await asyncio.sleep(0.01)
    raise AssertionError(f"No {name} event was published")
