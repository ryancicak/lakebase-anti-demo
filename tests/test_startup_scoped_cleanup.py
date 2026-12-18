"""Startup must share a fence with the round whose copy it is about to reset."""

from __future__ import annotations

import asyncio
import shutil
from datetime import timedelta
from unittest.mock import AsyncMock

import pytest

from server.coordination import (
    LakebaseBoutLeaseStore,
    is_retryable_startup_error,
    round_ring_key,
)
from server.gcp_api import GcpError
from server.gcp_runtime import build_gcp_recovery_engine, build_gcp_safe_change_engine
from server.models import BoutOperator, CompetitorId, RoundId, SessionState
from server.readiness import ShowtimeReadinessGate, StartupReadinessStore
from tests.test_coordination import _FakeCursor
from tests.test_gcp_api import Response, client, error
from tests.test_gcp_lifecycle import sealed_round4
from tests.test_gcp_safe_change import FakeAlloyDb, Reports, cluster
from tests.test_readiness import (
    CleanupEngine,
    DurableFakeLeaseStore,
    FakeReadinessStore,
    manifest,
)
from tests.test_round5_readiness_carry_forward_pg import (
    _fake_workspace_client,
    _local_pg_connector,
)
from tests.test_round5_readiness_carry_forward_pg import pg_dsn as pg_dsn


def _cleanup_engine(owned, google):
    engine = build_gcp_safe_change_engine(owned, environment={}, api=google, cleanup_only=True)
    engine.lakebase.inspect_artifact = AsyncMock(return_value=None)
    engine.lakebase.settle_pending_mutations = AsyncMock()
    return engine


@pytest.mark.parametrize("version", [7, 8, 9])
@pytest.mark.parametrize("busy", [RoundId.MAKE_SCHEMA_CHANGE_SAFELY, RoundId.RECOVER_DELETED_ORDER])
async def test_startup_waits_for_the_live_round_before_resetting_it(
    version, busy, monkeypatch,
) -> None:
    owned = manifest()
    owned.manifest_version = version
    owned.installation_id = "test-install"
    main = DurableFakeLeaseStore()
    rings = {
        key: DurableFakeLeaseStore(ring_key=key)
        for key in (
            round_ring_key(owned.installation_id, RoundId.MAKE_SCHEMA_CHANGE_SAFELY.value),
            round_ring_key(owned.installation_id, RoundId.RECOVER_DELETED_ORDER.value),
        )
    }
    rows = {key: FakeReadinessStore(ring) for key, ring in rings.items()}
    monkeypatch.setattr(main, "for_ring_key", rings.__getitem__)
    # Keep the actual common-snapshot query; fake its counts and each ring's persistence.
    cursor = _FakeCursor([(0,), (2,)])
    summary = StartupReadinessStore(lambda operation: operation(cursor))
    monkeypatch.setattr(summary, "initialize", AsyncMock())
    monkeypatch.setattr(
        "server.readiness.StartupReadinessStore", lambda _run, *, ring_key: rows[ring_key]
    )
    calls = []
    gate = ShowtimeReadinessGate(
        owned, main, state_store=summary, poll_seconds=0,
        safe_change_factory=lambda _: CleanupEngine(calls, "r2"),
        recovery_factory=lambda _: CleanupEngine(calls, "r3"), round5_factory=None,
    )
    ring = rings[round_ring_key(owned.installation_id, busy.value)]
    active = await ring.claim(
        session_id="live-bout", operator=BoutOperator(display_name="tester", subject="tester"),
        phase="run_committed", session_state=SessionState.RUNNING,
        round_id=busy.value, round_title=busy.value, competitor_id="test", competitor_name="test",
        ttl=timedelta(minutes=1),
    )
    observed = asyncio.Event()
    current = ring.current

    async def observe():
        held = await current()
        if held == active:
            observed.set()
        return held

    monkeypatch.setattr(ring, "current", observe)
    async with asyncio.timeout(2), asyncio.TaskGroup() as tasks:
        tasks.create_task(gate.run())
        await observed.wait()
        assert not gate.status.ring_ready
        assert calls == ([] if busy == RoundId.MAKE_SCHEMA_CHANGE_SAFELY else ["r2"])
        assert await ring.release(active)

    assert gate.status.ring_ready
    assert calls == ["r2", "r3"]
    for key, row in rows.items():
        assert await rings[key].current() is None
        assert row.value.state == "ready"
        assert row.value.fencing_token == await row.ring_generation()
    assert cursor.parameters == [(list(rings), gate._seal)] * 2
    for sql in cursor.statements:
        assert "AND (ring.lease_id IS NULL OR ring.expires_at <= clock_timestamp())" in sql


@pytest.mark.skipif(
    not shutil.which("initdb") or not shutil.which("pg_ctl"), reason="requires local PostgreSQL"
)
async def test_a_replica_cannot_reset_a_live_copy_or_reuse_ready_after_a_crash(
    pg_dsn, monkeypatch,
) -> None:
    """Exercise production SQL and the real AlloyDB reset; only the cloud is simulated."""

    owned = sealed_round4()
    assert owned.round4 is not None
    google = FakeAlloyDb()
    calls = []

    def store():
        return LakebaseBoutLeaseStore(
            endpoint_name="test-endpoint", database=pg_dsn["dbname"], host=pg_dsn["host"],
            user=pg_dsn["user"], port=pg_dsn["port"], connector=_local_pg_connector,
            workspace_client=_fake_workspace_client(),
        )

    def round2(current):
        calls.append("r2")
        return _cleanup_engine(current, google)

    async def boot(current, recovery=None):
        main = store()
        await main.initialize()
        gate = ShowtimeReadinessGate(
            current, main, safe_change_factory=round2,
            recovery_factory=lambda _: recovery or CleanupEngine(calls, "r3"), round5_factory=None,
            poll_seconds=0.01,
        )
        try:
            await gate.run()
            assert gate.status.ring_ready, gate.status
        finally:
            await main.close()

    await boot(owned)
    await boot(owned)
    assert calls == ["r2", "r3"]  # a second replica reuses two current READY stamps
    calls.clear()
    lane = CompetitorId.ALLOYDB_POSTGRES
    engine = _cleanup_engine(owned, google)
    adapter = engine.competitors[lane]
    plan = engine.plans_for(lane)[1]
    key = round_ring_key(owned.installation_id, RoundId.MAKE_SCHEMA_CHANGE_SAFELY.value)
    ring = store().for_ring_key(key)

    async def claim(ttl):
        return await ring.claim(
            session_id="r2-bout", operator=BoutOperator(display_name="tester", subject="tester"),
            phase="run_committed", session_state=SessionState.RUNNING,
            round_id=RoundId.MAKE_SCHEMA_CHANGE_SAFELY.value, round_title="Round 2",
            competitor_id=lane.value, competitor_name="AlloyDB", ttl=ttl,
        )

    # Let the crashed owner's lease expire. No change to the manifest or main ring:
    # only the round's own generation tells the next replica to reset the copy.
    await claim(timedelta(microseconds=1))
    await adapter.create_isolated(plan, Reports())
    await asyncio.wait_for(boot(owned), 5)
    assert calls == ["r2"] and plan.artifact_id not in google.clusters
    calls.clear()

    # A changed seal must not let the next replica delete an *active* copy.
    lease = await claim(timedelta(minutes=1))
    await adapter.create_isolated(plan, Reports())
    changed = owned.model_copy(update={
        "round4": owned.round4.model_copy(update={"warehouse_id": "different-warehouse"}),
    })
    busy = asyncio.Event()
    read = LakebaseBoutLeaseStore.current

    async def observe(self):
        current = await read(self)
        if self.ring_key == key and current and current.lease_id == lease.lease_id:
            busy.set()
        return current

    monkeypatch.setattr(LakebaseBoutLeaseStore, "current", observe)
    restart = asyncio.create_task(boot(changed))
    try:
        await asyncio.wait_for(busy.wait(), 5)
        assert not restart.done()
        assert calls == [] and plan.artifact_id in google.clusters
        assert await ring.release(lease)
        await asyncio.wait_for(restart, 5)
        assert calls == ["r2", "r3"] and plan.artifact_id not in google.clusters

        class CrashDuringR3:
            async def reset_all(self):
                calls.append("r3")
                await claim(timedelta(microseconds=1))
                await adapter.create_isolated(plan, Reports())

        # The first READY stamp can go stale while the second reset runs.
        calls.clear()
        await asyncio.wait_for(boot(owned, CrashDuringR3()), 5)
        assert calls == ["r2", "r3", "r2"]
        assert plan.artifact_id not in google.clusters
    finally:
        restart.cancel()
        await asyncio.gather(restart, return_exceptions=True)
        await ring.close()


@pytest.mark.parametrize("refused", [False, True])
async def test_absent_recovery_source_cannot_block_other_rounds_but_unreadable_still_blocks(
    refused,
) -> None:
    owned = sealed_round4()
    source = owned.gcp.clusters["r3"].cluster

    class Google(FakeAlloyDb):
        def get_cluster(self, region, name):
            if name == source:
                if refused:
                    raise GcpError("read refused", status=403)
                return None
            return super().get_cluster(region, name)

    google = Google()
    engine = build_gcp_recovery_engine(owned, api=google, environment={}, cleanup_only=True)
    engine.lakebase.inspect_recovery = AsyncMock(return_value=None)
    engine.lakebase.connect_source = AsyncMock(return_value=AsyncMock(
        fetch_one=AsyncMock(return_value=None)))
    lane = CompetitorId.ALLOYDB_POSTGRES
    plan = engine.plans_for(lane)[1]
    copy = plan.artifact_id
    google.clusters[copy] = cluster(copy, labels=engine.competitors[lane]._labels(plan))
    leases = DurableFakeLeaseStore()
    gate = ShowtimeReadinessGate(
        manifest(), leases, state_store=FakeReadinessStore(leases),
        safe_change_factory=lambda _: CleanupEngine([], "r2"),
        recovery_factory=lambda _: engine, round5_factory=None,
    )
    await asyncio.wait_for(gate.run(), 3)
    assert gate.status.ring_ready is not refused
    assert (copy in google.clusters) is refused
    assert google.delete_force == ([] if refused else [False])  # no primary to cascade to
    engine.lakebase.connect_source.assert_awaited_once()


@pytest.mark.parametrize("status", [429, 503, 403])
async def test_only_transient_google_answers_retry_the_whole_startup_reset(status) -> None:
    api, transport, _ = client(
        [("GET", "/clusters/", error(status, "refused", "fixture"))] * (1 if status == 403 else 5)
        + [("GET", "/clusters/", Response(404, {}, {}))]
    )
    leases = DurableFakeLeaseStore()
    gate = ShowtimeReadinessGate(
        manifest(), leases, state_store=FakeReadinessStore(leases),
        safe_change_factory=lambda _: _cleanup_engine(sealed_round4(), api),
        recovery_factory=lambda _: CleanupEngine([], "r3"), round5_factory=None,
        poll_seconds=0.01, retry_seconds=0.01,
    )
    await asyncio.wait_for(gate.run(), 3)
    if status == 403:
        assert not gate.status.ring_ready and gate.recovery.state == "given_up"
        assert len(transport.calls) == 1
    else:
        assert gate.status.ring_ready and gate.recovery.state == "settled"
        assert len(transport.calls) == 6 and not transport.script
    assert await leases.current() is None
    assert not is_retryable_startup_error(GcpError("bad request", status=400))
