"""A Round 2 or Round 3 copy met mid-transition is waited out, not given up on.

Found by the AWS release bar on 2026-12-08. It redeployed the App 90 seconds after a
Round 2 bell, while the Aurora lane's clone had just been created and its writer was
being created. The old process, shutting down, cancelled the lane and asked AWS to
delete both. The new process's startup cleanup met that clone still deleting; its
ownership proof failed on the half-deleted copy, it made no delete call, and the
readiness gate gave up: "NOT RETRYING · OPERATOR ACTION REQUIRED", every round blocked
until something restarted the App again. A restart a few minutes later found the clone
gone and every round came back.

Nothing may be deleted without proof, and nothing here changes that. What changes is
the verdict on a proof that failed while the provider said the copy was being created,
deleted or modified: a retry clears it, so the gate retries.
"""

from __future__ import annotations

import asyncio
import dataclasses
from contextlib import suppress
from types import SimpleNamespace

import pytest

from server.coordination import is_retryable_startup_error
from server.readiness import ShowtimeReadinessGate
from server.recovery import RecoveryResetError
from server.recovery_live import AuroraRecoveryAdapter, LakebaseRecoveryAdapter
from server.safe_change import (
    ArtifactInspection,
    ArtifactInTransitionError,
    SafeChangeProvider,
    SafeChangeResetError,
    SafeChangeResetLaneResult,
    SafeChangeResetResult,
    UnsafeCleanupError,
    artifact_in_transition,
    ownership_refusal,
)
from server.safe_change_live import LakebaseSafeChangeAdapter, LakebaseSafeChangeConfig
from tests.test_readiness import CleanupEngine, DurableFakeLeaseStore, FakeReadinessStore, manifest
from tests.test_recovery_live import SCOPE, rds_recovery_adapter
from tests.test_recovery_live import artifact as recovery_artifact
from tests.test_recovery_live import plan as recovery_plan_for
from tests.test_safe_change import make_engine
from tests.test_safe_change_live import (
    LAKEBASE_SOURCE,
    OWNER,
    REGION,
    FakeDatabricksRunner,
    RecordingConnector,
    created_aurora_clone,
    deletes,
    no_sleep,
    quiet_report,
)
from tests.test_safe_change_live import plan as live_plan


def _summary(cause: BaseException) -> SafeChangeResetResult:
    return SafeChangeResetResult(
        competitor=None,
        lanes={
            "competitor-aurora_serverless_v2": SafeChangeResetLaneResult(
                lane_id="competitor-aurora_serverless_v2",
                name="Aurora Serverless v2",
                provider=SafeChangeProvider.AURORA,
                artifact_id="adsc-ad-test-001-aurora",
                ok=False,
                error=str(cause),
                cause=cause,
            ),
        },
    )


MISMATCH = "Artifact ownership mismatch for adsc-ad-test-001-aurora: owner"


@pytest.mark.parametrize(
    "state",
    [
        "AVAILABLE/AVAILABLE", "available", "BACKING-UP", "", None,
        "READY/ACTIVE", "READY/IDLE", "READY/DEGRADED", "ARCHIVED/ABSENT", "READY/ABSENT",
    ],
)
def test_a_failed_proof_on_a_settled_copy_stays_final(state: str | None) -> None:
    refusal = ownership_refusal(MISMATCH, state)

    assert type(refusal) is UnsafeCleanupError
    assert not artifact_in_transition(state)
    assert not is_retryable_startup_error(SafeChangeResetError(_summary(refusal)))
    assert not is_retryable_startup_error(RecoveryResetError(_summary(refusal)))


@pytest.mark.parametrize(
    "state",
    [
        # RDS and Aurora.
        "DELETING/DELETING", "AVAILABLE/DELETING", "CREATING/ABSENT", "modifying", "deleting",
        # Lakebase: a branch on its way in or out, an endpoint starting.
        "INIT/ABSENT", "READY/INIT", "IMPORTING/ABSENT", "RESETTING/ACTIVE", "DELETED/ABSENT",
    ],
)
def test_a_failed_proof_on_a_copy_mid_transition_is_retried(state: str) -> None:
    refusal = ownership_refusal(MISMATCH, state)

    # Still the refusal it always was, for anything that reads it as one...
    assert isinstance(refusal, UnsafeCleanupError)
    assert isinstance(refusal, ArtifactInTransitionError)
    assert "ownership mismatch" in str(refusal)
    assert state in str(refusal)
    # ...but a retry can clear it, through both rounds' fan-in summaries.
    assert is_retryable_startup_error(SafeChangeResetError(_summary(refusal)))
    assert is_retryable_startup_error(RecoveryResetError(_summary(refusal)))


def _unproven(plan, state: str) -> ArtifactInspection:
    """The copy as an ownership proof that failed sees it: no owner."""

    return ArtifactInspection(
        artifact_id=plan.artifact_id,
        provider=SafeChangeProvider.AURORA,
        source_id=plan.source_id,
        run_id=plan.scope.run_id,
        owner="",
        state=state,
        aws_account_id=plan.scope.aws_account_id,
        aws_region=plan.scope.aws_region,
    )


async def test_round2_reset_leaves_a_deleting_clone_alone_and_says_a_retry_can_clear_it() -> None:
    engine, _lakebase, aurora, _rds = make_engine()
    aurora.artifact = _unproven(engine._plan("competitor-aurora", aurora), "DELETING/DELETING")

    with pytest.raises(SafeChangeResetError) as raised:
        await engine.reset_all()

    causes = raised.value.underlying_causes()
    assert [type(cause) for cause in causes] == [ArtifactInTransitionError]
    assert aurora.delete_calls == 0
    assert is_retryable_startup_error(raised.value)


async def test_round2_reset_still_stops_on_a_settled_clone_it_cannot_prove() -> None:
    engine, _lakebase, aurora, _rds = make_engine()
    aurora.artifact = _unproven(engine._plan("competitor-aurora", aurora), "AVAILABLE/AVAILABLE")

    with pytest.raises(SafeChangeResetError) as raised:
        await engine.reset_all()

    causes = raised.value.underlying_causes()
    assert [type(cause) for cause in causes] == [UnsafeCleanupError]
    assert aurora.delete_calls == 0
    assert not is_retryable_startup_error(raised.value)


async def test_an_aurora_clone_deleting_after_a_cancelled_teardown_reads_as_in_transition() -> None:
    """One shape AWS can describe it in: the writer listed, but not (or no longer) the writer.

    The writer was created and deleted before it ever served, so the member entry
    that the ownership proof requires (one member, flagged ``IsClusterWriter``) is
    not there to find. Whatever the field, the copy reads ``deleting``.
    """

    session, adapter, plan = await created_aurora_clone()
    writer_id = f"{plan.artifact_id}-writer"
    cluster = session.rds.clusters[plan.artifact_id]
    cluster["Status"] = "deleting"
    cluster["DBClusterMembers"] = [{"DBInstanceIdentifier": writer_id, "IsClusterWriter": False}]
    session.rds.instances[writer_id]["DBInstanceStatus"] = "deleting"

    artifact = await adapter.inspect_artifact(plan)
    assert artifact is not None
    assert artifact.state == "DELETING/DELETING"
    assert artifact.owner == ""

    with pytest.raises(ArtifactInTransitionError, match="ownership mismatch"):
        await adapter.delete_isolated(plan, artifact, quiet_report)
    assert deletes(session) == []


@pytest.mark.parametrize(
    ("state", "refusal"),
    [("DELETING", ArtifactInTransitionError), ("AVAILABLE", UnsafeCleanupError)],
)
def test_round3_refuses_an_unproven_restore_and_says_whether_a_retry_can_clear_it(
    state: str, refusal: type[UnsafeCleanupError]
) -> None:
    adapter, recovery_plan = rds_recovery_adapter("available")
    unproven = dataclasses.replace(recovery_artifact(recovery_plan), owner="", state=state)

    with pytest.raises(UnsafeCleanupError, match="RDS recovery restore ownership") as raised:
        adapter._assert_owned(recovery_plan, unproven)

    assert type(raised.value) is refusal
    assert is_retryable_startup_error(RecoveryResetError(_summary(raised.value))) is (
        refusal is ArtifactInTransitionError
    )


@pytest.mark.parametrize(
    ("state", "refusal"),
    [
        ("INIT/ABSENT", ArtifactInTransitionError),
        ("READY/INIT", ArtifactInTransitionError),
        ("READY/ACTIVE", UnsafeCleanupError),
    ],
)
def test_round2_lakebase_refuses_an_unproven_branch_and_says_whether_a_retry_can_clear_it(
    state: str, refusal: type[UnsafeCleanupError]
) -> None:
    adapter = LakebaseSafeChangeAdapter(
        LakebaseSafeChangeConfig(
            profile="fe-vm-test",
            source_endpoint=LAKEBASE_SOURCE,
            database="anti_demo",
            user=OWNER,
            expected_region=REGION,
            poll_interval_seconds=0.01,
        ),
        runner=FakeDatabricksRunner(),
        connector=RecordingConnector(),
        sleep=no_sleep,
    )
    branch_plan = live_plan(SafeChangeProvider.LAKEBASE, LAKEBASE_SOURCE)
    unproven = ArtifactInspection(
        artifact_id=branch_plan.artifact_id,
        provider=SafeChangeProvider.LAKEBASE,
        source_id=branch_plan.source_id,
        run_id=branch_plan.scope.run_id,
        owner="",
        state=state,
    )

    with pytest.raises(UnsafeCleanupError, match="Lakebase artifact ownership") as raised:
        adapter._assert_owned_artifact(branch_plan, unproven)
    assert type(raised.value) is refusal


def _round3_lakebase() -> tuple[LakebaseRecoveryAdapter, object]:
    source = "projects/ad-test/branches/production/endpoints/primary"
    underlying = SimpleNamespace(
        name="Lakebase",
        source_id=source,
        _project="projects/ad-test",
        _source_branch="projects/ad-test/branches/production",
    )
    return (
        LakebaseRecoveryAdapter(underlying),  # type: ignore[arg-type]
        recovery_plan_for(SafeChangeProvider.LAKEBASE, source, "recovery-ad-test-003"),
    )


def _round3_aurora() -> tuple[AuroraRecoveryAdapter, object]:
    underlying = SimpleNamespace(
        name="Aurora Serverless v2",
        source_id="anti-demo-aurora",
        config=SimpleNamespace(account_id=SCOPE.aws_account_id, region=SCOPE.aws_region),
    )
    return (
        AuroraRecoveryAdapter(underlying),  # type: ignore[arg-type]
        recovery_plan_for(SafeChangeProvider.AURORA, "anti-demo-aurora", "adrc-ad-test-003-aurora"),
    )


@pytest.mark.parametrize(
    ("make", "state", "refusal", "words"),
    [
        (_round3_lakebase, "INIT/ABSENT", ArtifactInTransitionError, "Lakebase recovery branch"),
        (_round3_lakebase, "READY/ACTIVE", UnsafeCleanupError, "Lakebase recovery branch"),
        (_round3_aurora, "DELETING/DELETING", ArtifactInTransitionError, "Aurora recovery cluster"),
        (_round3_aurora, "AVAILABLE/AVAILABLE", UnsafeCleanupError, "Aurora recovery cluster"),
    ],
)
def test_round3_lakebase_and_aurora_say_whether_a_retry_can_clear_an_unproven_copy(
    make, state: str, refusal: type[UnsafeCleanupError], words: str
) -> None:
    adapter, recovery_plan = make()
    unproven = dataclasses.replace(recovery_artifact(recovery_plan), owner="", state=state)

    with pytest.raises(UnsafeCleanupError, match=words) as raised:
        adapter._assert_owned(recovery_plan, unproven)
    assert type(raised.value) is refusal


async def test_the_readiness_gate_waits_out_a_copy_mid_transition_and_settles() -> None:
    """The 2026-12-08 sequence: the first look meets the clone deleting, the next finds it gone."""

    attempts = 0

    class DeletingThenGone(CleanupEngine):
        async def reset_all(self) -> None:
            nonlocal attempts
            attempts += 1
            if attempts == 1:
                raise SafeChangeResetError(
                    _summary(
                        ownership_refusal(
                            "Aurora Serverless v2 artifact ownership mismatch for "
                            "adsc-ad-test-001-aurora",
                            "DELETING/DELETING",
                        )
                    )
                )

    leases = DurableFakeLeaseStore()
    gate = ShowtimeReadinessGate(
        manifest(),
        leases,
        safe_change_factory=lambda _manifest: DeletingThenGone([], "round2"),
        recovery_factory=lambda _manifest: CleanupEngine([], "round3"),
        round5_factory=None,
        state_store=FakeReadinessStore(leases),
        retry_seconds=0.01,
        retry_ceiling_seconds=0.01,
    )
    task = asyncio.create_task(gate.run())
    try:
        for _ in range(500):
            if gate.status.ring_ready or gate.recovery.state == "given_up":
                break
            await asyncio.sleep(0.01)
    finally:
        task.cancel()
        with suppress(asyncio.CancelledError):
            await task

    assert gate.recovery.state != "given_up"
    assert attempts >= 2
    assert gate.status.ring_ready


async def test_the_readiness_gate_still_gives_up_on_a_settled_copy_it_cannot_prove() -> None:
    class Unproven(CleanupEngine):
        async def reset_all(self) -> None:
            raise SafeChangeResetError(
                _summary(
                    ownership_refusal(
                        "Aurora Serverless v2 artifact ownership mismatch for "
                        "adsc-ad-test-001-aurora",
                        "AVAILABLE/AVAILABLE",
                    )
                )
            )

    leases = DurableFakeLeaseStore()
    gate = ShowtimeReadinessGate(
        manifest(),
        leases,
        safe_change_factory=lambda _manifest: Unproven([], "round2"),
        recovery_factory=lambda _manifest: CleanupEngine([], "round3"),
        round5_factory=None,
        state_store=FakeReadinessStore(leases),
        retry_seconds=0.01,
        retry_ceiling_seconds=0.01,
    )
    await asyncio.wait_for(gate.run(), timeout=5)

    assert gate.recovery.state == "given_up"
    assert gate.status.maintenance_state == "blocked"
    assert not gate.status.ring_ready
