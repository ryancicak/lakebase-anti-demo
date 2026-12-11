"""A GCP installation's ownership scope for Rounds 2 and 3, and the engine's check of it.

An installation lives in one cloud for life, so a scope carries one cloud's identity and refuses
the others', and the engine proves an AlloyDB artifact owned by project and region exactly as it
proves an AWS one by account and region. The AWS and Azure paths are unchanged
(tests/test_safe_change.py, tests/test_safe_change_azure_scope.py).
"""

from __future__ import annotations

import re

import pytest

from server.safe_change import (
    ArtifactInspection,
    SafeChangeEngine,
    SafeChangeOwnershipScope,
    SafeChangePlan,
    SafeChangeProvider,
    UnsafeCleanupError,
)

PROJECT = "example-project"
COMMON = {"run_id": "ad-test-001", "owner": "operator@example.com",
          "expires_at": "2030-01-01T00:00:00Z"}


def gcp_scope(**overrides: str) -> SafeChangeOwnershipScope:
    values = {**COMMON, "cloud": "gcp", "gcp_project_id": PROJECT, "gcp_region": "us-west1",
              **overrides}
    return SafeChangeOwnershipScope(**values)


def test_a_gcp_scope_needs_its_project_and_region() -> None:
    scope = gcp_scope()
    assert (scope.cloud, scope.gcp_region, scope.aws_account_id, scope.azure_region) == (
        "gcp", "us-west1", "", "")
    with pytest.raises(ValueError, match="Google project ID"):
        gcp_scope(gcp_project_id="Not A Project")
    with pytest.raises(ValueError, match="gcp_region"):
        gcp_scope(gcp_region="US West 1")


def test_a_scope_never_carries_another_clouds_identity() -> None:
    with pytest.raises(ValueError, match="no AWS account"):
        gcp_scope(aws_account_id="123456789012")
    with pytest.raises(ValueError, match="no Azure subscription"):
        gcp_scope(azure_subscription_id="00000000-1111-2222-3333-444444444444")
    with pytest.raises(ValueError, match="no GCP project"):
        SafeChangeOwnershipScope(**COMMON, aws_account_id="123456789012", aws_region="us-west-2",
                                 gcp_project_id=PROJECT)


def plan(scope: SafeChangeOwnershipScope) -> SafeChangePlan:
    return SafeChangePlan(lane_id="alloydb_postgres", name="AlloyDB for PostgreSQL",
                          provider=SafeChangeProvider.ALLOYDB_POSTGRES, source_id="r2-src",
                          artifact_id="r2-src-copy", scope=scope)


def artifact(**overrides: object) -> ArtifactInspection:
    values: dict[str, object] = {
        "artifact_id": "r2-src-copy", "provider": SafeChangeProvider.ALLOYDB_POSTGRES,
        "source_id": "r2-src", "run_id": "ad-test-001", "owner": "operator@example.com",
        "state": "READY", "gcp_project_id": PROJECT, "gcp_region": "us-west1"}
    values.update(overrides)
    return ArtifactInspection(**values)  # type: ignore[arg-type]


def validate(target: SafeChangePlan, found: ArtifactInspection) -> None:
    SafeChangeEngine._validate_artifact(None, target, found)  # type: ignore[arg-type]


def test_an_alloydb_artifact_in_the_scopes_project_and_region_is_owned() -> None:
    validate(plan(gcp_scope()), artifact())


def test_an_alloydb_artifact_in_another_project_or_region_is_refused() -> None:
    with pytest.raises(UnsafeCleanupError, match="GCP project"):
        validate(plan(gcp_scope()), artifact(gcp_project_id="someone-elses-project"))
    with pytest.raises(UnsafeCleanupError, match="GCP region"):
        validate(plan(gcp_scope()), artifact(gcp_region="us-east4"))


def test_a_gcp_plan_never_accepts_an_artifact_proved_only_by_another_clouds_fields() -> None:
    with pytest.raises(UnsafeCleanupError, match="GCP project, GCP region"):
        validate(plan(gcp_scope()), artifact(gcp_project_id=None, gcp_region=None,
                                             aws_account_id="123456789012",
                                             aws_region="us-west-2"))


def test_alloydb_copy_names_are_valid_cluster_ids() -> None:
    # AlloyDB cluster IDs: lowercase letters, digits and hyphens, starting with a letter, 63 at
    # most; so the provider's value is "alloydb", as Azure's is "azure".
    from server.recovery import deterministic_recovery_artifact_id
    from server.safe_change import deterministic_artifact_id

    run, alloydb = "ad-test-001-padded-to-real-length", SafeChangeProvider.ALLOYDB_POSTGRES
    for name in (deterministic_artifact_id(run, alloydb),
                 deterministic_recovery_artifact_id(run, alloydb)):
        assert re.fullmatch(r"[a-z][a-z0-9-]{0,62}", name), name
        assert name.endswith("-alloydb")


def test_the_engine_knows_alloydbs_provider() -> None:
    from server.models import CompetitorId

    class Adapter:
        provider = SafeChangeProvider.ALLOYDB_POSTGRES

    class Lakebase:
        provider = SafeChangeProvider.LAKEBASE

    engine = SafeChangeEngine(scope=gcp_scope(), lakebase=Lakebase(),  # type: ignore[arg-type]
                              competitors={CompetitorId.ALLOYDB_POSTGRES: Adapter()})  # type: ignore[arg-type]
    assert set(engine.competitors) == {CompetitorId.ALLOYDB_POSTGRES}
    with pytest.raises(ValueError, match="must identify as provider alloydb"):
        SafeChangeEngine(scope=gcp_scope(), lakebase=Lakebase(),  # type: ignore[arg-type]
                         competitors={CompetitorId.ALLOYDB_POSTGRES: Lakebase()})  # type: ignore[arg-type]
