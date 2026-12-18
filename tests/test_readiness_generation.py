"""Force changes of owner between the startup gate's separate coordination reads."""

from __future__ import annotations

import asyncio

import pytest

from server.models import BoutOperator
from server.readiness import ShowtimeReadinessGate
from tests.test_coordination import claim
from tests.test_readiness import (
    CleanupEngine,
    DurableFakeLeaseStore,
    FakeReadinessStore,
    manifest,
)


def _gate(leases, state, calls):
    return ShowtimeReadinessGate(
        manifest(),
        leases,
        state_store=state,
        safe_change_factory=lambda _: CleanupEngine(calls, "r2"),
        recovery_factory=lambda _: CleanupEngine(calls, "r3"),
        round5_factory=None,
        poll_seconds=0,
    )


async def test_follower_cannot_reset_a_generation_cleaned_after_its_read(monkeypatch):
    leases = DurableFakeLeaseStore()
    state = FakeReadinessStore(leases)
    calls = []
    follower = _gate(leases, state, calls)
    leader = _gate(leases, state, calls)
    selected = asyncio.Event()
    resume = asyncio.Event()
    read = state.read

    async def delayed_result():
        snapshot = await read()
        if not selected.is_set():
            selected.set()
            await resume.wait()
        return snapshot

    monkeypatch.setattr(state, "read", delayed_result)
    async with asyncio.timeout(2), asyncio.TaskGroup() as tasks:
        tasks.create_task(follower.run())
        await selected.wait()
        await leader.run()
        assert leader.status.ring_ready and await leases.current() is None
        resume.set()

    assert follower.status.ring_ready
    assert calls == ["r2", "r3"]
    assert state.value.fencing_token == await state.ring_generation() == 1


@pytest.mark.parametrize("stamp", ["maintenance", "ready"])
async def test_owner_can_finish_without_changing_the_observed_generation(monkeypatch, stamp):
    leases = DurableFakeLeaseStore()
    state = FakeReadinessStore(leases)
    calls = []
    follower = _gate(leases, state, calls)
    owner = await follower._claim("other-replica")
    await state.write(owner, manifest_seal=follower._seal, state=stamp, detail=None)
    current = leases.current

    async def finish_before_idle_check():
        monkeypatch.setattr(leases, "current", current)
        if stamp == "maintenance":
            await state.write(owner, manifest_seal=follower._seal, state="ready", detail=None)
        assert await leases.release(owner)
        return await current()

    monkeypatch.setattr(leases, "current", finish_before_idle_check)
    await asyncio.wait_for(follower.run(), 2)

    assert follower.status.ring_ready
    assert calls == []
    assert await current() is None  # Even a matching READY must not bypass a live owner.
    assert await state.ring_generation() == owner.fencing_token


@pytest.mark.parametrize("during", ["read", "release"])
async def test_bout_can_displace_ready_before_the_gate_caches_it(monkeypatch, during):
    leases = DurableFakeLeaseStore()
    state = FakeReadinessStore(leases)
    calls = []
    if during == "read":
        await _gate(leases, state, calls).run()

    # A bout takes and drops the ring while the result is in flight. Neither
    # an old READY read nor our own successful release proves it is still clean.
    store = state if during == "read" else leases
    original = getattr(store, during)

    async def displaced(*args):
        result = await original(*args)
        monkeypatch.setattr(store, during, original)
        bout = await claim(leases, "bout", BoutOperator(display_name="tester", subject="tester"))
        assert await leases.release(bout)
        return result

    monkeypatch.setattr(store, during, displaced)
    gate = _gate(leases, state, calls)
    await asyncio.wait_for(gate.run(), 2)

    assert gate.status.ring_ready
    assert calls == ["r2", "r3", "r2", "r3"]
    assert state.value.fencing_token == await state.ring_generation() == 3
