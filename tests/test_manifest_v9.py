"""Manifest v9: a GCP installation (GCP design section 9), and the other editions' manifests
unchanged.

An installation lives in one cloud for life. An AWS manifest is v1-v7, with `aws` and nothing
else's; an Azure one is v8, with `azure`; a GCP one is v9, with `gcp` and no AWS or Azure field at
all. A v7 or v8 file reads exactly as it did: the schema grew a cloud, not a migration.
"""

from __future__ import annotations

import json
import os
from datetime import UTC, datetime, timedelta
from typing import Any

import pytest
from pydantic import ValidationError
from test_azure_manifest import manifest as azure_section
from test_gcp_manifest import manifest as gcp_section
from test_manifest import (
    _round5_round4_resources,
    _v7_aurora,
    _v7_lakebase,
    _v7_manifest,
    _v7_round6,
)
from test_manifest_v8 import azure_manifest

from server.gcp_manifest import AlloyDbEnvironmentSeal
from server.manifest import (
    DatabricksManifest,
    DemoManifest,
    LakebaseEnvironmentSeal,
    RoundEnvironmentSeal,
    apply_manifest_environment,
    load_manifest,
    save_manifest,
)
from server.models import RoundId
from server.targets import lakebase_region_from_host

INSTALLATION = "018f6f50-7d3a-7cc1-9d5d-4d9ac8d107a1"
NOW = datetime(2026, 11, 9, 20, 0, tzinfo=UTC)


def _gcp_lakebase(project_id: str, number: int) -> LakebaseEnvironmentSeal:
    """Lakebase on GCP: the AWS shape under Google's domain (the gate workspace's, 2026-11-09)."""

    return _v7_lakebase(project_id, number).model_copy(
        update={
            "direct_host": f"ep-r{number}.database.us-west1.gcp.databricks.com",
            "pooled_host": f"ep-r{number}-pooler.database.us-west1.gcp.databricks.com",
        }
    )


def gcp_manifest(**updates: Any) -> DemoManifest:
    lakebase = {
        round_id: _gcp_lakebase(f"install-r{number}", number)
        for number, round_id in enumerate(RoundId, start=1)
    }
    coordination = _gcp_lakebase("install-coordination", 7)
    round1 = lakebase[RoundId.WAKE_IDLE_APP]
    values: dict[str, Any] = {
        "manifest_version": 9,
        "cloud": "gcp",
        "installation_id": INSTALLATION,
        "run_id": "gcp-20261109-test",
        "owner": "operator@example.com",
        "created_at": NOW,
        "expires_at": NOW + timedelta(hours=72),
        "status": "ready",
        "gcp": gcp_section(),
        "databricks": DatabricksManifest(
            profile="anti-demo-gcp-test",
            project_id=round1.project_id,
            endpoint_name=round1.endpoint_name,
            coordination_endpoint_name=coordination.endpoint_name,
        ),
        "round_environments": {
            round_id: RoundEnvironmentSeal(lakebase=sealed) for round_id, sealed in lakebase.items()
        },
        "coordination_environment": coordination,
    }
    values.update(updates)
    return DemoManifest(**values)


def test_a_gcp_installation_round_trips_as_v9_and_its_file_names_no_other_clouds_field(
    tmp_path,
) -> None:
    manifest = gcp_manifest()
    path = save_manifest(manifest, tmp_path / "manifest.json")
    written = json.loads(path.read_text(encoding="utf-8"))

    assert written["cloud"] == "gcp" and written["manifest_version"] == 9
    assert "aws" not in written and "azure" not in written and "round5_azure" not in written
    assert not {name for name in written if name.startswith("round") and "aws" in name}
    loaded = load_manifest(path)
    assert loaded == manifest
    assert loaded.gcp is not None and loaded.gcp.region == "us-west1"
    sealed = loaded.round_environment(2)
    assert sealed.aurora is None and sealed.rds is None and sealed.gcp is None
    # An unsealed GCP half is absent from the file, as an Azure manifest's AWS halves are.
    assert "gcp" not in written["round_environments"]["make_schema_change_safely"]


def test_the_other_editions_manifests_are_written_exactly_as_before(tmp_path) -> None:
    aws = _v7_manifest(tmp_path)
    aws_path = save_manifest(aws, tmp_path / "manifest-v7.json")
    aws_written = json.loads(aws_path.read_text(encoding="utf-8"))
    assert "cloud" not in aws_written and "gcp" not in aws_written
    assert "round5_gcp" not in aws_written
    assert "gcp" not in aws_written["round_environments"]["wake_idle_app"]
    assert load_manifest(aws_path).cloud == "aws"

    azure = azure_manifest()
    azure_path = save_manifest(azure, tmp_path / "manifest-v8.json")
    azure_written = json.loads(azure_path.read_text(encoding="utf-8"))
    assert azure_written["manifest_version"] == 8 and "gcp" not in azure_written
    assert "round5_gcp" not in azure_written
    assert load_manifest(azure_path) == azure


def test_the_cloud_is_sealed_for_life() -> None:
    manifest = gcp_manifest()
    with pytest.raises(ValidationError, match="frozen"):
        manifest.cloud = "aws"


@pytest.mark.parametrize(
    "updates, refusal",
    [
        ({"manifest_version": 8}, "requires manifest_version 9"),
        ({"manifest_version": 7}, "requires manifest_version 9"),
        ({"gcp": None}, "requires its gcp section"),
        ({"round4_aws_source_location": "s3://bucket-name/round4/source"}, "got round4_aws"),
        ({"round6_aws_unsupported": "no"}, "got round6_aws_unsupported"),
        ({"installation_id": None}, "requires a full installation_id"),
        ({"coordination_environment": None}, "requires a coordination environment"),
    ],
)
def test_what_a_gcp_manifest_refuses(updates: dict[str, Any], refusal: str) -> None:
    with pytest.raises(ValidationError, match=refusal):
        gcp_manifest(**updates)


def test_a_gcp_manifest_with_another_clouds_section_names_it(tmp_path) -> None:
    aws = _v7_manifest(tmp_path).aws
    with pytest.raises(ValidationError, match="carries no AWS field; got aws"):
        gcp_manifest(aws=aws)
    with pytest.raises(ValidationError, match="a GCP installation carries no azure"):
        gcp_manifest(azure=azure_section())


def test_a_gcp_round_cannot_seal_an_aws_database() -> None:
    manifest = gcp_manifest()
    environments = dict(manifest.round_environments or {})
    environments[RoundId.MAKE_SCHEMA_CHANGE_SAFELY] = RoundEnvironmentSeal(
        lakebase=environments[RoundId.MAKE_SCHEMA_CHANGE_SAFELY].lakebase, aurora=_v7_aurora(2)
    )
    with pytest.raises(ValidationError, match="seals an AWS database on a GCP installation"):
        gcp_manifest(round_environments=environments)


def _alloydb(number: int) -> AlloyDbEnvironmentSeal:
    from test_gcp_manifest import cluster

    return AlloyDbEnvironmentSeal.model_validate(cluster(f"r{number}-src", number))


def test_a_gcp_round_seals_its_alloydb_cluster_and_no_other_cloud_may() -> None:
    manifest = gcp_manifest()
    environments = dict(manifest.round_environments or {})
    environments[RoundId.MAKE_SCHEMA_CHANGE_SAFELY] = RoundEnvironmentSeal(
        lakebase=environments[RoundId.MAKE_SCHEMA_CHANGE_SAFELY].lakebase, gcp=_alloydb(2)
    )
    sealed = gcp_manifest(round_environments=environments)
    assert sealed.round_environment(2).gcp is not None
    assert sealed.round_environment(2).gcp.shape == "AlloyDB 2 vCPU · 16 GiB · basic"

    azure = azure_manifest()
    azure_environments = dict(azure.round_environments or {})
    azure_environments[RoundId.MAKE_SCHEMA_CHANGE_SAFELY] = RoundEnvironmentSeal(
        lakebase=azure_environments[RoundId.MAKE_SCHEMA_CHANGE_SAFELY].lakebase, gcp=_alloydb(2)
    )
    with pytest.raises(ValidationError, match="seals an AlloyDB cluster on an Azure installation"):
        azure_manifest(round_environments=azure_environments)


def test_an_aws_manifest_refuses_the_gcp_editions_fields(tmp_path) -> None:
    aws = _v7_manifest(tmp_path)
    payload = aws.model_dump(mode="json")
    with pytest.raises(ValidationError, match="carries no gcp section"):
        DemoManifest.model_validate({**payload, "gcp": gcp_section()})
    with pytest.raises(ValidationError, match="manifest_version 9 is the GCP edition's"):
        DemoManifest.model_validate({**payload, "manifest_version": 9})
    environments = dict(aws.round_environments or {})
    environments[RoundId.MAKE_SCHEMA_CHANGE_SAFELY] = environments[
        RoundId.MAKE_SCHEMA_CHANGE_SAFELY
    ].model_copy(update={"gcp": _alloydb(2)})
    with pytest.raises(ValidationError, match="seals an AlloyDB cluster on an AWS installation"):
        aws.model_copy(update={"round_environments": environments}).model_validate(
            aws.model_copy(update={"round_environments": environments}).model_dump()
        )


def test_an_azure_manifest_refuses_the_gcp_editions_fields() -> None:
    payload = azure_manifest().model_dump(mode="json")
    with pytest.raises(ValidationError, match="an Azure installation carries no gcp"):
        DemoManifest.model_validate({**payload, "gcp": gcp_section()})


def test_a_gcp_manifest_still_seals_six_rounds_or_none() -> None:
    manifest = gcp_manifest()
    environments = dict(manifest.round_environments or {})
    environments.pop(RoundId.ANALYZE_LIVE_ORDERS)
    with pytest.raises(ValidationError, match="exactly the six canonical RoundId keys"):
        gcp_manifest(round_environments=environments)
    provisioning = gcp_manifest(status="provisioning", round_environments=None)
    assert provisioning.round_environments is None


def test_a_gcp_installations_lakebase_seals_are_checked_once_sealed() -> None:
    manifest = gcp_manifest()
    assert manifest.round5_ready is False and manifest.round6_ready is False
    assert manifest.round5_available is False
    with pytest.raises(RuntimeError, match="Round 5 on GCP requires"):
        manifest.require_gcp_round5_resources()

    round4_lakebase = manifest.round_lakebase(4)
    round4 = _round5_round4_resources().model_copy(
        update={
            "project_uid": round4_lakebase.project_uid,
            "branch_uid": round4_lakebase.branch_uid,
            "branch": round4_lakebase.branch_name,
            "endpoint_name": round4_lakebase.endpoint_name,
        }
    )
    sealed = gcp_manifest(round4=round4, round6=_v7_round6(manifest.round_lakebase(6)))
    # GCP's Round 6 is its own stream and batch: it needs no Round 5 seal.
    assert sealed.round6_ready is True and sealed.round5_ready is False

    with pytest.raises(ValidationError, match="Round 4 adapter identities do not match"):
        gcp_manifest(round4=round4.model_copy(update={"project_uid": "someone-elses"}))
    with pytest.raises(ValidationError, match="Round 6 adapter identities do not match"):
        gcp_manifest(round6=_v7_round6(manifest.round_lakebase(2)))


def test_a_gcp_manifest_exports_lakebase_and_never_aws_or_azure(monkeypatch) -> None:
    for name in ("AWS_PROFILE", "AWS_REGION", "AURORA_CLUSTER_ID", "RDS_SECRET_ARN",
                 "AZURE_TENANT_ID", "AZURE_SUBSCRIPTION_ID"):
        monkeypatch.setenv(name, "left-over-from-another-shell")

    apply_manifest_environment(gcp_manifest())

    assert not {name for name in os.environ
                if name.startswith(("AWS_", "AURORA_", "RDS_", "AZURE_"))}
    assert os.environ["LAKEBASE_EXPECTED_REGION"] == "us-west1"
    assert os.environ["LAKEBASE_ENDPOINT_NAME"].startswith("projects/install-r1/")
    assert os.environ["GCP_PROJECT"] == gcp_section()["project_id"]
    assert (os.environ["GCP_REGION"], os.environ["GCP_ZONE"]) == ("us-west1", "us-west1-b")


def test_an_azure_manifest_still_exports_nothing_of_gcps(monkeypatch) -> None:
    monkeypatch.setenv("GCP_PROJECT", "left-over-from-another-shell")
    apply_manifest_environment(azure_manifest())
    # The Azure export is unchanged: it scrubs AWS's names and leaves the rest of the shell alone.
    assert os.environ["AZURE_SUBSCRIPTION_ID"] == azure_section()["subscription_id"]
    assert "GCP_REGION" not in os.environ


def test_a_lakebase_host_names_its_region_on_every_cloud() -> None:
    assert lakebase_region_from_host("ep-r1.database.us-west1.gcp.databricks.com") == "us-west1"
    assert lakebase_region_from_host("ep-r1.database.westus2.azuredatabricks.net") == "westus2"
    assert lakebase_region_from_host("ep-r1.database.us-west-2.cloud.databricks.com") == (
        "us-west-2"
    )
