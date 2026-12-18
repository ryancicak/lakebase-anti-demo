"""Round 3's GCP lane: restore the AlloyDB cluster to the recovery point, then read the order.

Like-for-like with RDS and Azure (design section 6.3): restore to `recovery_at`, create the copy's
primary (the restore carries no instance), read the deleted order from the copy and prove it absent
on the source. It is Round 2's copy at a fixed point instead of "the newest accepted point", so it
is built on `AlloyDbSafeChangeAdapter`, with the recovery contract label the AWS and Azure recovery
adapters add.

**Eligibility is AlloyDB's, inside the restore** (FINDINGS 25, 31). RDS's adapter waits for
`LatestRestorableTime` to pass the recovery point before asking. AlloyDB exposes
`continuousBackupInfo.earliestRestorableTime`, which stayed empty all afternoon while a restore to a
point five seconds old succeeded, so the field is read by nothing here: `wait_recovery_point` waits
for nothing and says so, and `create_recovery` asks for the exact point. A point AlloyDB cannot
serve yet is asked for again, the same point, until it can or the bound passes: Round 2 may step
back to find the newest accepted point, but moving Round 3's point would change what the round
proves.
"""

from __future__ import annotations

from collections.abc import Mapping
from datetime import UTC, datetime

from .gcp_safe_change import AlloyDbSafeChangeAdapter
from .recovery import RecoveryPlan, deterministic_recovery_artifact_id
from .safe_change import ArtifactInspection, SafeChangeSqlConnection

#: The label the AWS and Azure recovery adapters add as a tag (server/recovery_live.py), so one
#: ownership rule holds across the clouds.
_CONTRACT_LABEL = "anti-demo-contract"
_CONTRACT_VALUE = "recovery-v1"


def recovery_point(recovery_at: datetime) -> datetime:
    """The point as it is sent: UTC, at millisecond precision, as the other clouds' adapters send
    theirs (the AWS and Azure lanes restore to the millisecond; one rule, one receipt)."""

    if recovery_at.tzinfo is None or recovery_at.utcoffset() is None:
        raise ValueError("recovery_at must be timezone-aware")
    utc = recovery_at.astimezone(UTC)
    return utc.replace(microsecond=(utc.microsecond // 1000) * 1000)


def _rfc3339(moment: datetime) -> str:
    return moment.isoformat(timespec="milliseconds").replace("+00:00", "Z")


class AlloyDbRecoveryAdapter(AlloyDbSafeChangeAdapter):
    """The `RecoveryAdapter` for AlloyDB for PostgreSQL."""

    round_key = "r3"
    extra_labels = {_CONTRACT_LABEL: _CONTRACT_VALUE}

    @classmethod
    def copy_id(cls, run_id: str) -> str:
        return deterministic_recovery_artifact_id(run_id, cls.provider)

    async def inspect_recovery(self, plan: RecoveryPlan) -> ArtifactInspection | None:
        return await self.inspect_artifact(plan)  # type: ignore[arg-type]

    async def source_absent_for_cleanup(self, plan: RecoveryPlan) -> bool:
        """Only a 404 of the source cluster proves its synthetic row cannot remain.

        A missing primary, an unavailable login or an API error proves nothing.
        The timed lane still requires the entire source to be present and ready.
        """
        self._assert_plan(plan)  # type: ignore[arg-type]
        return await self._call(
            self._api.get_cluster, self.config.region, self.config.source_cluster,
        ) is None

    async def wait_recovery_point(
        self, plan: RecoveryPlan, recovery_at: datetime, report
    ) -> Mapping[str, object]:
        """Nothing to wait for before asking: the restore request is AlloyDB's own eligibility
        test, and a point it cannot serve yet is asked for again by `create_recovery`."""

        self._assert_plan(plan)  # type: ignore[arg-type]
        return {"eligibility": "alloydb_restore_request_is_the_test",
                "recovery_at": _rfc3339(recovery_point(recovery_at))}

    async def create_recovery(
        self, plan: RecoveryPlan, recovery_at: datetime, report
    ) -> ArtifactInspection:
        return await self._restore_copy(plan, report,  # type: ignore[arg-type]
                                        point=recovery_point(recovery_at))

    async def connect_recovery(
        self, plan: RecoveryPlan, artifact: ArtifactInspection
    ) -> SafeChangeSqlConnection:
        return await self.connect_isolated(plan, artifact)  # type: ignore[arg-type]

    async def delete_recovery(
        self, plan: RecoveryPlan, artifact: ArtifactInspection, report
    ) -> None:
        await self.delete_isolated(plan, artifact, report)  # type: ignore[arg-type]

    async def abandon_recovery(self, plan: RecoveryPlan) -> None:
        await self.abandon_isolated(plan)  # type: ignore[arg-type]
