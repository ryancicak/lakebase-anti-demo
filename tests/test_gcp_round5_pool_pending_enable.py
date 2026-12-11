"""Round 5's cleanup on GCP when a towel lands before AlloyDB has answered the bell's switch.

The bell's switch is one instance PATCH, sent from a worker thread (`AlloyDbPool.begin_pooled_path`)
while the competitor's setup goes on. Until AlloyDB has accepted it, the instance record shows
nothing of it: no ``reconciling``, the pool off. A towel's cleanup can reach the journal's
inspection of the pool (`_inspect_pool`) in that window: the PATCH still queued for its worker, on
its way, or being sent again (`GcpClient.patch_instance` sends it again behind another update every
5 s, and a request that got no answer is sent again). The inspection took that record for the pool
absent, so the journal recorded the switch deleted without calling `_reset_pool`, the only path that
waited for the PATCH, and the pool could come on after the cleanup had said it was off.

These pin that the cleanup takes the pool for absent only once the bout's own switch can no longer
land: its PATCH answered, accepted or refused, before the record that reads off. A switch still
unanswered at `SWITCH_RETURN_BOUND_SECONDS` leaves the bout's cleanup owed, for the convergence
path's retry. In each, the pool ends off.

All of it is the real orchestrator, journal sequencing and towel path but Google's API
(`MeasuredGcp` and `FakeGcp`, from the pool's tests), the journal and the fence. The PATCH in
flight is a future the test answers (`AwaitedSwitch`), as AlloyDB answers the worker's request.
"""

from __future__ import annotations

import asyncio
from collections.abc import Callable
from typing import Any

import pytest
from test_azure_round5_setup import MemoryJournal
from test_gcp_round5_pool import (
    BOUT,
    CLUSTER,
    INSTANCE,
    REFUSED,
    REGION,
    AwaitedSwitch,
    Clock,
    FakeGcp,
    MeasuredGcp,
    build,
)

from server import gcp_round5_pool
from server.gcp_api import GcpError
from server.gcp_round5 import GcpRound5WarmProvider
from server.gcp_round5_pool import (
    SWITCH_RETURN_BOUND_SECONDS,
    GcpConnectionSpikeSetupOrchestrator,
    PooledPathStart,
    PoolReading,
    pool_state,
)

#: The record of a pool off with no update in flight.
SETTLED_OFF = PoolReading(enabled=False, ceiling=None, reconciling=False)


@pytest.fixture(autouse=True)
def own_resets(monkeypatch: pytest.MonkeyPatch) -> None:
    """`_RESETS` this test's own, so a reset a failing test leaves holding the instance's lock
    cannot hold up another test's."""

    monkeypatch.setattr(gcp_round5_pool, "_RESETS", {})


def hold_the_switch(orchestrator: GcpConnectionSpikeSetupOrchestrator,
                    ) -> tuple[AwaitedSwitch, asyncio.Event]:
    """The bell's switch, sent and not yet answered, so AlloyDB (the fake) has seen nothing of it.
    `sent` is set at the bell's request; the test answers the PATCH when AlloyDB is to have
    taken it, or refused it."""

    switch, sent = AwaitedSwitch(), asyncio.Event()
    pool = orchestrator._pool

    def begin_pooled_path(*, executor: Any = None) -> PooledPathStart:
        sent.set()
        return PooledPathStart(started=pool._clock(), write=switch, requested_ns=[])

    pool.begin_pooled_path = begin_pooled_path  # type: ignore[method-assign]
    return switch, sent


async def towel_once_the_switch_is_sent(
    orchestrator: GcpConnectionSpikeSetupOrchestrator, *,
    before_bell: Callable[[], Any] = lambda: None, after_send: Callable[[], Any] = lambda: None,
) -> AwaitedSwitch:
    """Arm and ring, then throw the towel once the bell's switch is sent and before AlloyDB has
    answered it, as the engine does (`stop_setup_and_begin_cleanup`): the setup is cancelled, its
    own path hands the bout to cleanup, and the engine's begin after it finds the cleanup begun."""

    switch, sent = hold_the_switch(orchestrator)
    await orchestrator.warm(1)
    await orchestrator.prepare(BOUT, 7)
    await orchestrator.precommit_launch_intent(BOUT, 7)
    before_bell()
    setup = asyncio.create_task(orchestrator.setup(BOUT, 7, t0_ns=orchestrator._monotonic_ns()))
    await asyncio.wait_for(sent.wait(), timeout=10)
    after_send()
    setup.cancel()
    await asyncio.gather(setup, return_exceptions=True)
    await orchestrator.begin_cleanup(BOUT)
    return switch


def switch_on(gcp: FakeGcp) -> dict[str, Any]:
    """AlloyDB taking the bell's switch: the operation its PATCH is answered with."""

    return gcp.set_connection_pooling(REGION, CLUSTER, INSTANCE, enabled=True,
                                      max_client_connections=10100)


async def authorized() -> None:
    """The warm owner's cleanup authority, which the retry's fence asserts."""


@pytest.mark.parametrize(("behind_an_update", "answer"), [
    (False, "accepted"), (True, "accepted"), (False, "refused"),
], ids=["on-its-way", "sent-again-behind-an-update", "refused"])
async def test_a_towel_before_alloydb_answers_the_switch_waits_for_the_answer_before_any_absence(
        behind_an_update: bool, answer: str) -> None:
    gcp, journal = MeasuredGcp(Clock()), MemoryJournal()
    orchestrator = build(gcp, journal)
    update_ends: list[float] = []

    def an_update_in_flight() -> None:
        # Another update holds the instance at the bell (an instance's label change is about
        # 2 min 10 s: FINDINGS 61), so AlloyDB refuses the switch with ABORTED and the client
        # sends it again every 5 s. The record reads reconciling through that update, then off.
        if behind_an_update:
            update_ends.append(gcp.clock.now + 130.0)
            gcp.updates.append((gcp.clock.now, update_ends[0]))

    switch = await towel_once_the_switch_is_sent(orchestrator, before_bell=an_update_in_flight)
    cleanup = asyncio.create_task(orchestrator.wait_for_cleanup_complete(BOUT))
    awaited = asyncio.create_task(switch.awaited.wait())
    done, _ = await asyncio.wait({cleanup, awaited}, timeout=10,
                                 return_when=asyncio.FIRST_COMPLETED)
    # The cleanup read the record off, and waits for the switch's answer with nothing journaled
    # deleted. Before, it recorded the switch deleted here and called no reset.
    assert awaited in done and not cleanup.done(), journal.states()
    assert journal.states() == ["create_intent", "created"] and gcp.patches == []
    if update_ends:  # the other update was waited out first, within the inspection's own bound
        assert gcp.clock.now >= update_ends[0]
    if answer == "refused":
        # A 400 starts nothing, so the record that reads off is the answer: absent, nothing sent.
        switch.set_exception(REFUSED)
        await asyncio.wait_for(cleanup, timeout=10)
        assert journal.states() == ["create_intent", "created", "deleted"]
        assert gcp.patches == []
    else:
        # AlloyDB takes the switch late. The cleanup waits out its operation, finds the pool on,
        # and switches it off once.
        switch.set_result(switch_on(gcp))
        await asyncio.wait_for(cleanup, timeout=10)
        assert journal.states() == ["create_intent", "created", "delete_intent", "deleted"]
        assert [patch["enabled"] for patch in gcp.patches] == [True, False]
        assert gcp.first("switch off") >= gcp.switches[0].ends
        assert "6432 refuses" in gcp.whats()[gcp.whats().index("switch off"):]
    assert await journal.unresolved_bout_ids() == ()
    assert not gcp.enabled
    assert pool_state(gcp.get_instance(REGION, CLUSTER, INSTANCE)) == SETTLED_OFF
    await orchestrator._lakebase_wake.close()


async def test_a_switch_still_unanswered_at_the_bound_keeps_the_cleanup_owed_until_its_retry(
        monkeypatch: pytest.MonkeyPatch) -> None:
    # The PATCH is not answered within the bound (a resend after no answer, a worker held up),
    # so whether the pool will come on cannot be said.
    assert SWITCH_RETURN_BOUND_SECONDS == 60.0
    monkeypatch.setattr(gcp_round5_pool, "SWITCH_RETURN_BOUND_SECONDS", 0.05)
    gcp, journal = MeasuredGcp(Clock()), MemoryJournal()
    orchestrator = build(gcp, journal)
    switch = await towel_once_the_switch_is_sent(orchestrator)
    with pytest.raises(GcpError, match="still on its way to AlloyDB") as unanswered:
        await orchestrator.wait_for_cleanup_complete(BOUT)
    # Nothing says the pool is off: the journal recorded an inspection that failed, the bout's
    # cleanup is still owed, and the warm provider retries it rather than blocking the round.
    assert journal.states() == ["create_intent", "created", "refused"]
    assert journal.rows[-1].error == "provider_inspection_failed"
    assert await journal.unresolved_bout_ids() == (BOUT,)
    assert GcpRound5WarmProvider._retryable(unanswered.value)
    assert gcp.patches == []
    # The switch lands afterwards. The retry waits out its operation and switches the pool off.
    switch.set_result(switch_on(gcp))
    await orchestrator.reconcile_failed_cleanup(BOUT, 7, cleanup_authority=authorized)
    assert journal.states()[3:] == ["delete_intent", "deleted"]
    assert await journal.unresolved_bout_ids() == ()
    assert [patch["enabled"] for patch in gcp.patches] == [True, False] and not gcp.enabled
    assert pool_state(gcp.get_instance(REGION, CLUSTER, INSTANCE)) == SETTLED_OFF
    await orchestrator._lakebase_wake.close()


async def test_a_reset_lets_go_of_the_switch_only_once_answered_so_a_late_resend_stays_owed(
        monkeypatch: pytest.MonkeyPatch) -> None:
    # AlloyDB took the switch's first send, but the answer never came back, so the client is still
    # to send it again (`GcpClient.request` sends an idempotent PATCH that got no answer again).
    # The towel's cleanup finds the pool on and resets it while the switch is still unanswered at
    # the reset's bound: the resend can switch the pool on again after the reset.
    monkeypatch.setattr(gcp_round5_pool, "SWITCH_RETURN_BOUND_SECONDS", 0.05)
    gcp, journal = FakeGcp(), MemoryJournal()
    orchestrator = build(gcp, journal)
    switch = await towel_once_the_switch_is_sent(orchestrator, after_send=lambda: switch_on(gcp))
    with pytest.raises(GcpError, match="still on its way to AlloyDB"):
        await orchestrator.wait_for_cleanup_complete(BOUT)
    # The reset switched the pool off, but its delete is not confirmed while the switch can still
    # land, so the bout's cleanup stays owed.
    assert [patch["enabled"] for patch in gcp.patches] == [True, False] and not gcp.enabled
    assert journal.states() == ["create_intent", "created", "delete_intent", "delete_failed"]
    assert await journal.unresolved_bout_ids() == (BOUT,)
    # The resend lands and is answered, the pool on again; the retry switches it off.
    switch.set_result(switch_on(gcp))
    assert gcp.enabled
    await orchestrator.reconcile_failed_cleanup(BOUT, 7, cleanup_authority=authorized)
    assert journal.states()[4:] == ["delete_intent", "deleted"]
    assert await journal.unresolved_bout_ids() == ()
    assert [patch["enabled"] for patch in gcp.patches] == [True, False, True, False]
    assert not gcp.enabled
    await orchestrator._lakebase_wake.close()
