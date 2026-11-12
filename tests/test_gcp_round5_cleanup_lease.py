"""Round 5's cleanup on GCP after a restart, through the shared fence and journal (FINDINGS 88).

When the App's process dies during a Round 5 bout, the new process's warm owner runs the inherited
`reconcile_failed_cleanup`. It re-takes the Round 5 artifact ring for cleanup with a 90 s lease
(`app._Round5ArtifactCleanupFence.reclaim_expired_cleanup`), and every assertion of the fence after
that renews the lease for 90 s more; nothing renews a lapsed one. The journal asserts, commits
DELETE_INTENT, asserts, calls the adapter's delete, inspects, and commits DELETED behind one more
assertion. AWS's delete returns in a moment. Google's is the pool's reset, about 2 min 20 s, so on
the live installation the lease lapsed under it and the DELETED commit was refused with
`LeaseLostError`, three restarts of three, until the retry found the pool off. The reset now
asserts the authority again every `RESET_AUTHORITY_INTERVAL_SECONDS` while it runs.

All of it is the real code but two fakes: the ring's lease store (`RingLeases`, which expires on
the test's clock) and Google's API (`FakeGcp`, from the pool's tests). The reset takes 140 s on that
clock. In the App it waits out AlloyDB's operation in a worker thread while the event loop goes on;
here it gives the loop over every 30 clock-seconds until the keeper has taken its turn.
"""

from __future__ import annotations

import asyncio
import contextlib
import logging
from dataclasses import dataclass, replace
from datetime import timedelta
from typing import Any

import pytest
from test_azure_round5_setup import MemoryJournal
from test_gcp_round5_pool import (
    BOUT,
    CLUSTER,
    INSTANCE,
    REGION,
    RUNNERS,
    SPEC,
    Clock,
    FakeGcp,
    FakeLakebase,
    bell,
    build,
    config,
    no_sleep,
    wake,
)

from app import _Round5ArtifactCleanupFence
from server import gcp_round5_pool
from server.connection_spike_journal import CleanupReport, Round5CreationCoordinator
from server.coordination import LeaseLostError
from server.gcp_round5_pool import (
    AlloyDbPool,
    BaselineProof,
    GcpConnectionSpikeSetupOrchestrator,
)

#: The reset's length after a restart, on the test's clock (FINDINGS 88: about 2 min 20 s).
RESET_SECONDS = 140.0
#: The App's keeper interval (`RESET_AUTHORITY_INTERVAL_SECONDS`), on the test's clock: the reset
#: gives the event loop over once every this many clock-seconds.
KEEPER_TURN_SECONDS = 30.0
#: The keeper's own interval in these tests, in real seconds.
KEEPER_INTERVAL = 0.01
#: How long, in real seconds, the reset gives the loop over for one turn. With the keeper this is
#: never reached: its timer is due long before and runs first. It ends a turn no keeper takes.
TURN_BOUND_SECONDS = 5.0


@dataclass(frozen=True)
class RingLease:
    """The ring's one row, with the fields the fence reads and the store's statements match on."""

    lease_id: str
    fencing_token: int
    session_id: str
    owner_subject: str
    phase: str
    expires_at: float

    def identity(self) -> tuple[str, int, str, str, str]:
        return (self.lease_id, self.fencing_token, self.session_id, self.owner_subject,
                self.phase)


class RingLeases:
    """The artifact ring's lease store on the test's clock, as `LakebaseBoutLeaseStore`'s
    statements keep it. A lease is live while its expiry is ahead of the clock
    (``expires_at > clock_timestamp()``). A reclaim takes only a ring with no live lease, and
    advances its fence. A renewal or a release needs the same lease, still live: nothing revives a
    lapsed one, so `renew` raises the store's own `LeaseLostError` and `release` answers False.

    Each renewal's time is kept, and `renewed_at` waits for one: the keeper's turn.
    """

    def __init__(self, clock: Clock, departed: RingLease) -> None:
        self.clock = clock
        self.lease: RingLease | None = departed
        self.reclaim_ttls: list[float] = []
        self.renewals: list[float] = []
        self.released: list[RingLease] = []
        self._renewed = asyncio.Event()

    def _live(self) -> RingLease | None:
        lease = self.lease
        return lease if lease is not None and lease.expires_at > self.clock.now else None

    def _holds(self, lease: RingLease) -> bool:
        live = self._live()
        return live is not None and live.identity() == lease.identity()

    async def current(self) -> RingLease | None:
        return self._live()

    async def reclaim_expired_cleanup(self, *, session_id: str, expected_previous_token: int,
                                      ttl: timedelta) -> RingLease:
        del expected_previous_token  # the warm owner's bout fence, which the store never compares
        if self._live() is not None:
            raise LeaseLostError("Round 5 cleanup ring could not be reclaimed in its bout lineage")
        token = (self.lease.fencing_token if self.lease is not None else 0) + 1
        self.reclaim_ttls.append(ttl.total_seconds())
        self.lease = RingLease(lease_id=f"ring-lease-{token}", fencing_token=token,
                               session_id=session_id, owner_subject="round5-cleanup-recovery",
                               phase="round5_cleanup",
                               expires_at=self.clock.now + ttl.total_seconds())
        return self.lease

    async def renew(self, lease: RingLease, *, ttl: timedelta) -> RingLease:
        live = self._live()
        if live is None or not self._holds(lease):
            raise LeaseLostError("RING LEASE LOST DURING ACTIVE WORK")
        self.lease = replace(live, expires_at=self.clock.now + ttl.total_seconds())
        self.renewals.append(self.clock.now)
        self._renewed.set()
        return self.lease

    async def release(self, lease: RingLease) -> bool:
        if not self._holds(lease):
            return False
        self.lease = None
        self.released.append(lease)
        return True

    async def renewed_at(self, when: float, *, bound_seconds: float) -> None:
        """Until the lease has been renewed at `when` on the clock or later, for `bound_seconds` of
        real time at most."""

        with contextlib.suppress(TimeoutError):
            async with asyncio.timeout(bound_seconds):
                while not self.renewals or self.renewals[-1] < when:
                    self._renewed.clear()
                    await self._renewed.wait()


def the_departed_sessions_lease(clock: Clock) -> RingLease:
    """The ring lease the bout's own session held, lapsed with the process that renewed it."""

    return RingLease(lease_id="ring-lease-40", fencing_token=40, session_id=BOUT,
                     owner_subject="local:operator", phase="run_committed",
                     expires_at=clock.now - 1.0)


class SlowReset(AlloyDbPool):
    """The r5 pool, whose reset takes `RESET_SECONDS` on the test's clock before it does its work.

    Every `KEEPER_TURN_SECONDS` of it, the event loop is given over until the ring's lease has been
    renewed at that time: the turn the App's keeper takes while AlloyDB's operation is waited out
    in a worker thread. The loop is given over once first, so the keeper is waiting on its own
    timer before any turn's bound is set.
    """

    def __init__(self, gcp: FakeGcp, leases: RingLeases, *, turn_bound_seconds: float) -> None:
        super().__init__(gcp, region=REGION, cluster=CLUSTER, instance=INSTANCE,  # type: ignore[arg-type]
                         channel=gcp, competitor_runner_vm=RUNNERS["competitor"],  # type: ignore[arg-type]
                         gate_spec=SPEC, gate=gcp.gate, sleep=no_sleep)
        self.leases = leases
        self.turn_bound_seconds = turn_bound_seconds
        self.spans: list[tuple[float, float]] = []

    async def reset_baseline(self) -> BaselineProof:
        clock = self.leases.clock
        started = clock.now
        await asyncio.sleep(0)
        turn = started + KEEPER_TURN_SECONDS
        while turn < started + RESET_SECONDS:
            clock.now = turn
            await self.leases.renewed_at(turn, bound_seconds=self.turn_bound_seconds)
            turn += KEEPER_TURN_SECONDS
        clock.now = started + RESET_SECONDS
        self.spans.append((started, clock.now))
        return await super().reset_baseline()


async def departed_bout() -> tuple[FakeGcp, MemoryJournal]:
    """The bout the departed process rang: its switch journaled, the pool on."""

    gcp, journal = FakeGcp(), MemoryJournal()
    departed = build(gcp, journal)
    await bell(departed, [])
    await departed._lakebase_wake.close()
    assert gcp.enabled and journal.states() == ["create_intent", "created"]
    return gcp, journal


def restarted(gcp: FakeGcp, journal: MemoryJournal, leases: RingLeases, *,
              turn_bound_seconds: float = TURN_BOUND_SECONDS,
              ) -> GcpConnectionSpikeSetupOrchestrator:
    """The new process's orchestrator: the shared fence over the ring's leases, the slow reset."""

    async def fresh_host() -> str:
        return "lakebase.test"

    return GcpConnectionSpikeSetupOrchestrator(
        config(), api=gcp, channel=gcp,  # type: ignore[arg-type]
        pool=SlowReset(gcp, leases, turn_bound_seconds=turn_bound_seconds), journal=journal,
        fence=_Round5ArtifactCleanupFence(leases), fresh_lakebase_host=fresh_host,
        lakebase_wake=wake(FakeLakebase()), sleep=no_sleep)


def recorded_reports(monkeypatch: pytest.MonkeyPatch) -> list[CleanupReport]:
    """Every report the journal's `reconcile_incomplete` returns, in order (the call unchanged)."""

    reports: list[CleanupReport] = []
    reconcile_incomplete = Round5CreationCoordinator.reconcile_incomplete

    async def recorded(self: Round5CreationCoordinator, scope: Any,
                       **kwargs: Any) -> CleanupReport:
        report = await reconcile_incomplete(self, scope, **kwargs)
        reports.append(report)
        return report

    monkeypatch.setattr(Round5CreationCoordinator, "reconcile_incomplete", recorded)
    return reports


def inside(times: list[float], span: tuple[float, float]) -> list[float]:
    """The distinct times strictly inside `span`, from its start."""

    started, ended = span
    return sorted({when - started for when in times if started < when < ended})


async def test_a_restarted_apps_cleanup_keeps_its_ring_through_the_pools_reset_and_commits(
        monkeypatch: pytest.MonkeyPatch, caplog: pytest.LogCaptureFixture) -> None:
    # The App's interval, before this test shortens the keeper's to milliseconds of real time.
    assert gcp_round5_pool.RESET_AUTHORITY_INTERVAL_SECONDS == KEEPER_TURN_SECONDS
    monkeypatch.setattr(gcp_round5_pool, "RESET_AUTHORITY_INTERVAL_SECONDS", KEEPER_INTERVAL)
    monkeypatch.setattr(gcp_round5_pool, "_RESETS", {})
    reports = recorded_reports(monkeypatch)
    gcp, journal = await departed_bout()
    clock = Clock()
    leases = RingLeases(clock, the_departed_sessions_lease(clock))
    orchestrator, warm_owner = restarted(gcp, journal, leases), []

    async def cleanup_authority() -> None:  # the warm owner's own guard, which the fence runs
        warm_owner.append(clock.now)

    with caplog.at_level(logging.WARNING):
        await orchestrator.reconcile_failed_cleanup(BOUT, 7, cleanup_authority=cleanup_authority)
    # The ring was re-taken for cleanup with the live installation's 90 s lease, and the reset
    # outlived it: without an assertion inside the reset, the lease lapsed 90 s in.
    assert leases.reclaim_ttls == [90.0]
    (span,) = orchestrator._pool.spans
    assert span[1] - span[0] == RESET_SECONDS > leases.reclaim_ttls[0]
    # The keeper asserted the whole of the recovery fence every 30 s inside it: the warm owner's
    # guard, then the ring's renewal.
    assert inside(leases.renewals, span) == [30.0, 60.0, 90.0, 120.0]
    assert inside(warm_owner, span) == [30.0, 60.0, 90.0, 120.0]
    # So the DELETED commit after the reset went through and the cleanup is complete: the first
    # pass deleted the switch, the pass after the parent's absence found it gone.
    assert journal.states() == ["create_intent", "created", "delete_intent", "deleted"]
    assert [report.complete for report in reports] == [True, True]
    assert reports[0].deleted_ordinals == (1,) and reports[1].already_absent_ordinals == (1,)
    assert await journal.unresolved_bout_ids() == () and not gcp.enabled
    # The reclaimed lease was let go while still live, and nothing warned.
    assert len(leases.released) == 1 and leases.lease is None
    assert "could not assert its cleanup authority" not in caplog.text
    assert "child cleanup journal is incomplete" not in caplog.text


async def test_with_no_assertion_inside_the_reset_the_cleanup_is_refused_as_it_was_live(
        monkeypatch: pytest.MonkeyPatch) -> None:
    # The keeper's interval longer than the reset, so nothing asserts inside it: the cleanup as it
    # ran before the keeper. The DELETED commit after the reset is refused in the live words, with
    # DELETE_INTENT the journal's last row and the pool already off.
    monkeypatch.setattr(gcp_round5_pool, "RESET_AUTHORITY_INTERVAL_SECONDS", 2 * RESET_SECONDS)
    monkeypatch.setattr(gcp_round5_pool, "_RESETS", {})
    gcp, journal = await departed_bout()
    clock = Clock()
    leases = RingLeases(clock, the_departed_sessions_lease(clock))
    orchestrator = restarted(gcp, journal, leases, turn_bound_seconds=0.0)

    async def cleanup_authority() -> None:
        return None

    with pytest.raises(LeaseLostError, match="RING LEASE LOST DURING ACTIVE WORK"):
        await orchestrator.reconcile_failed_cleanup(BOUT, 7, cleanup_authority=cleanup_authority)
    (span,) = orchestrator._pool.spans
    assert inside(leases.renewals, span) == []
    assert journal.states()[-1] == "delete_intent" and not gcp.enabled
    # The retry, as on the live installation, re-takes the ring, finds the pool off and commits.
    await orchestrator.reconcile_failed_cleanup(BOUT, 7, cleanup_authority=cleanup_authority)
    assert journal.states()[-1] == "deleted" and await journal.unresolved_bout_ids() == ()
    assert leases.reclaim_ttls == [90.0, 90.0] and len(orchestrator._pool.spans) == 1
