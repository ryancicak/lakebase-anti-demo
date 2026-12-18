"""Round 3's GCP lane (server/gcp_recovery.py) against Round 2's fake AlloyDB API.

Pins the restore to the exact recovery point (UTC, milliseconds), the recovery contract label on
every copy (written and required), that eligibility waits for nothing because the restore request
is AlloyDB's own test (FINDINGS 25, 31), and that a point AlloyDB cannot serve yet is asked for
again, the same point, never stepped back.
"""

from __future__ import annotations

from dataclasses import replace
from datetime import UTC, datetime, timedelta, timezone
from typing import Any

import pytest
from test_gcp_safe_change import (
    CONFIG,
    COPY_PUBLIC_IP,
    OWN_LABELS,
    SCOPE,
    SOURCE,
    Connector,
    FakeAlloyDb,
    Reports,
    _sleep,
    cluster,
    instance,
)

from server.gcp_recovery import AlloyDbRecoveryAdapter, recovery_point
from server.recovery import RecoveryPlan
from server.safe_change import SafeChangeOwnershipScope, SafeChangeProvider
from server.safe_change_live import SafeChangeControlPlaneError, SafeChangeLiveConfigurationError

COPY = "adrc-ad-test-001-alloydb"
PLAN = RecoveryPlan(lane_id="alloydb_postgres", name="AlloyDB for PostgreSQL",
                    provider=SafeChangeProvider.ALLOYDB_POSTGRES, source_id=SOURCE,
                    artifact_id=COPY, scope=SCOPE)
RECOVERY_AT = datetime(2026, 11, 9, 20, 6, 52, 982448, tzinfo=UTC)
CONTRACT = {"anti-demo-contract": "recovery-v1"}


def adapter(api: FakeAlloyDb, *, config=CONFIG, clock: list[float] | None = None
            ) -> AlloyDbRecoveryAdapter:
    ticks = clock if clock is not None else [0.0]

    def tick() -> float:
        ticks[0] += 1.0
        return ticks[0]

    # A fake connector always: the default would dial the copy's documentation address for real.
    return AlloyDbRecoveryAdapter(
        config, api=api,  # type: ignore[arg-type]
        password=lambda: api.access_secret(config.password_secret), connector=Connector(),
        sleep=_sleep, clock=tick)


@pytest.mark.parametrize("config", [
    CONFIG,
    replace(CONFIG, policy_labels=(*CONFIG.policy_labels, ("anti-demo-contract", "legacy"))),
])
async def test_the_copy_is_restored_to_the_exact_point_with_the_contract_label(config) -> None:
    api = FakeAlloyDb()
    artifact = await adapter(api, config=config).create_recovery(PLAN, RECOVERY_AT, Reports())
    # Milliseconds, as the AWS and Azure lanes send their points.
    assert api.restore_points == [datetime(2026, 11, 9, 20, 6, 52, 982000, tzinfo=UTC)]
    assert api.restore_bodies[0]["labels"] == {**OWN_LABELS, **CONTRACT}
    assert api.instance_bodies[0]["labels"] == {**OWN_LABELS, **CONTRACT}
    assert artifact.owner == "operator@example.com" and artifact.artifact_id == COPY
    assert artifact.metadata["endpoint"] == COPY_PUBLIC_IP


async def test_a_recovery_point_in_another_zone_is_sent_in_utc() -> None:
    api = FakeAlloyDb()
    central = timezone(timedelta(hours=-6))
    await adapter(api).create_recovery(PLAN, datetime(2026, 11, 9, 14, 6, 52, tzinfo=central),
                                       Reports())
    assert api.restore_points == [datetime(2026, 11, 9, 20, 6, 52, tzinfo=UTC)]
    with pytest.raises(ValueError, match="timezone-aware"):
        recovery_point(datetime(2026, 11, 9, 14, 6, 52))


async def test_a_point_alloydb_cannot_serve_yet_is_asked_for_again_never_moved() -> None:
    api = FakeAlloyDb(refuse_points=2)
    reports = Reports()
    await adapter(api).create_recovery(PLAN, RECOVERY_AT, reports)
    assert api.restore_points == [recovery_point(RECOVERY_AT)] * 3
    said = [status for status, _ in reports.lines]
    assert said.count("AlloyDB for PostgreSQL could not serve the recovery point yet; asking "
                      "again in 0 s") == 2
    assert not any("asking for" in line for line in said)


async def test_waiting_for_the_point_is_bounded() -> None:
    api = FakeAlloyDb(refuse_points=99)
    config = type(CONFIG)(**{**CONFIG.__dict__, "restore_not_ready_bound_seconds": 2.0})
    with pytest.raises(SafeChangeControlPlaneError,
                       match="could not serve a restore to the recovery point yet"):
        await adapter(api, config=config).create_recovery(PLAN, RECOVERY_AT, Reports())
    assert 1 <= len(api.restore_points) <= 3
    assert not api.instance_bodies


async def test_the_recovery_contract_is_required_on_the_copy_and_its_primary() -> None:
    api = FakeAlloyDb()
    lane = adapter(api)
    api.clusters[COPY] = cluster(COPY, labels={**OWN_LABELS, "anti-demo-contract": "other"})
    primary = instance(COPY, public=COPY_PUBLIC_IP, labels={**OWN_LABELS, **CONTRACT})
    api.instances[(COPY, f"{COPY}-primary")] = primary
    assert (await lane.inspect_recovery(PLAN)).owner == ""
    api.clusters[COPY] = cluster(COPY, labels={})
    assert (await lane.inspect_recovery(PLAN)).owner == ""
    api.clusters[COPY] = cluster(COPY, labels=OWN_LABELS)
    assert (await lane.inspect_recovery(PLAN)).owner == ""
    api.clusters[COPY] = cluster(COPY, labels={**OWN_LABELS, **CONTRACT})
    assert (await lane.inspect_recovery(PLAN)).owner == "operator@example.com"
    del primary["labels"]["anti-demo-contract"]
    assert (await lane.inspect_recovery(PLAN)).owner == ""


@pytest.mark.parametrize("state", ["DELETING", "READY"])
async def test_an_unowned_copy_is_never_deleted_but_a_delete_in_progress_can_clear(state) -> None:
    from server.coordination import is_retryable_startup_error
    from server.safe_change import ArtifactInTransitionError

    api = FakeAlloyDb()
    lane = adapter(api)
    api.clusters[COPY] = cluster(COPY, state=state,
                                 labels={**OWN_LABELS, "anti-demo-contract": "other"})
    artifact = await lane.inspect_recovery(PLAN)
    refusal = ArtifactInTransitionError if state == "DELETING" else SafeChangeLiveConfigurationError
    with pytest.raises(refusal, match="does not own") as raised:
        await lane.delete_recovery(PLAN, artifact, Reports())
    assert is_retryable_startup_error(raised.value) is (state == "DELETING")
    assert not api.delete_force


async def test_eligibility_waits_for_nothing_and_says_why() -> None:
    api = FakeAlloyDb()
    evidence = await adapter(api).wait_recovery_point(PLAN, RECOVERY_AT, Reports())
    assert evidence == {"eligibility": "alloydb_restore_request_is_the_test",
                        "recovery_at": "2026-11-09T20:06:52.982Z"}
    assert api.calls == []


async def test_the_recovery_lane_connects_deletes_and_abandons_as_round_two_does() -> None:
    api = FakeAlloyDb()
    lane = adapter(api)
    artifact = await lane.create_recovery(PLAN, RECOVERY_AT, Reports())
    await lane.connect_recovery(PLAN, artifact)
    await lane.delete_recovery(PLAN, artifact, Reports())
    assert COPY not in api.clusters and api.delete_force == [True]
    await lane.abandon_recovery(PLAN)
    assert await lane.settle_pending_mutations() is None


async def test_a_plan_scoped_to_another_cloud_is_refused_before_any_call() -> None:
    api = FakeAlloyDb()
    azure = SafeChangeOwnershipScope(
        run_id="ad-test-001", owner="operator@example.com", expires_at="2030-01-01T00:00:00Z",
        cloud="azure", azure_subscription_id="00000000-1111-2222-3333-444444444444",
        azure_region="westus2")
    plan: Any = RecoveryPlan(**{**PLAN.__dict__, "scope": azure})
    with pytest.raises(SafeChangeLiveConfigurationError):
        await adapter(api).wait_recovery_point(plan, RECOVERY_AT, Reports())
    assert api.calls == []
