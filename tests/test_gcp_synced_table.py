"""The GCP edition reads Round 4's synced table through the Postgres API alone.

A GCP workspace has retired the legacy ``/api/2.0/database`` API ("The Lakebase Database API is
deprecated. Use the Postgres APIs instead", the first live install, 2026-11-09). The shared Round 4
code keeps its two-view vocabulary, so on GCP the legacy view is translated from the Postgres read
(``server/gcp_synced_table.py``), and AWS and Azure keep reading the legacy API as they did.
"""

from __future__ import annotations

import asyncio
from types import SimpleNamespace
from typing import Any

import pytest

from server import lifecycle, model_score_live
from server.gcp_synced_table import legacy_status, legacy_view

CATALOG = "anti_demo_gcp_20260101_0000_0000"
TOKEN = "gcp_20260101_0000_0000"
PROJECT = "projects/anti-demo-example-r4"
BRANCH = f"{PROJECT}/branches/production"
SYNCED_TABLE_ID = f"{CATALOG}.anti_demo_online_{TOKEN}.model_scores"
SOURCE_TABLE = f"{CATALOG}.anti_demo_{TOKEN}.model_scores_source"
PIPELINE = "00000000-0000-0000-0000-000000000001"
PROJECT_UID = "project-uid-example"
BRANCH_UID = "branch-uid-example"


def names() -> dict[str, str]:
    return {
        "catalog": CATALOG,
        "project": PROJECT,
        "source_schema": f"anti_demo_{TOKEN}",
        "storage_schema": f"anti_demo_sync_{TOKEN}",
        "online_schema": f"anti_demo_online_{TOKEN}",
        "source_table": SOURCE_TABLE,
        "synced_table_id": SYNCED_TABLE_ID,
        "resource_name": f"synced_tables/{SYNCED_TABLE_ID}",
        "branch": BRANCH,
        "database": f"{BRANCH}/databases/{lifecycle.ROUND4_DATABASE}",
        "endpoint_name": f"{BRANCH}/endpoints/primary",
    }


def postgres_payload(*, state: str = "SYNCED_TABLE_ONLINE_CONTINUOUS_UPDATE",
                     processed: str | None = "7") -> dict[str, Any]:
    """The Postgres API's SyncedTable as the SDK (0.128) shapes it, in the states the spike saw."""

    status: dict[str, Any] = {
        "detailed_state": state,
        "pipeline_id": PIPELINE,
        "project": PROJECT,
        "message": "The synced table is online.",
        "unity_catalog_provisioning_state": "ACTIVE",
        "last_sync": {
            "sync_start_time": "2026-01-01T00:04:50Z",
            "sync_end_time": "2026-01-01T00:04:59Z",
            "delta_table_sync_info": {
                "delta_commit_version": "7",
                "delta_commit_time": "2026-01-01T00:04:58Z",
            },
        },
        "last_sync_time": "2026-01-01T00:05:00Z",
        "ongoing_sync_progress": {"sync_progress_completion": 1.0, "synced_row_count": "3",
                                  "total_row_count": "3"},
    }
    if processed is not None:
        status["last_processed_commit_version"] = processed
    return {
        "name": f"synced_tables/{SYNCED_TABLE_ID}",
        "synced_table_id": SYNCED_TABLE_ID,
        "uid": "00000000-0000-0000-0000-0000000000cc",
        "create_time": "2026-01-01T00:03:00Z",
        "spec": {
            "branch": BRANCH,
            "postgres_database": lifecycle.ROUND4_DATABASE,
            "source_table_full_name": SOURCE_TABLE,
            "primary_key_columns": ["entity_id"],
            "scheduling_policy": "CONTINUOUS",
            "create_database_objects_if_missing": True,
            "new_pipeline_spec": {"storage_catalog": CATALOG,
                                  "storage_schema": f"anti_demo_sync_{TOKEN}"},
        },
        "status": status,
    }


def test_the_translation_table_holds() -> None:
    view = legacy_view(postgres_payload(), names(), project_uid=PROJECT_UID, branch_uid=BRANCH_UID)
    assert view["name"] == SYNCED_TABLE_ID
    assert view["effective_database_project_id"] == PROJECT_UID
    assert view["effective_database_branch_id"] == BRANCH_UID
    assert view["effective_logical_database_name"] == lifecycle.ROUND4_DATABASE
    assert view["unity_catalog_provisioning_state"] == "ACTIVE"
    assert view["spec"]["source_table_full_name"] == SOURCE_TABLE
    status = view["data_synchronization_status"]
    assert status["detailed_state"] == "SYNCED_TABLE_ONLINE_CONTINUOUS_UPDATE"
    assert status["pipeline_id"] == PIPELINE
    assert status["last_sync"] == {
        "sync_start_timestamp": "2026-01-01T00:04:50Z",
        "sync_end_timestamp": "2026-01-01T00:04:59Z",
        "delta_table_sync_info": {"delta_commit_version": "7",
                                  "delta_commit_timestamp": "2026-01-01T00:04:58Z"},
    }
    assert status["continuous_update_status"]["last_processed_commit_version"] == "7"
    assert status["continuous_update_status"]["timestamp"] == "2026-01-01T00:05:00Z"
    assert "provisioning_status" not in status
    # Nothing is invented: without the UIDs the identity fields are absent, not empty.
    bare = legacy_view(postgres_payload(), {"synced_table_id": SYNCED_TABLE_ID})
    assert "effective_database_project_id" not in bare and bare["name"] == SYNCED_TABLE_ID


def test_a_provisioning_table_reports_no_continuous_position_yet() -> None:
    payload = postgres_payload(state="SYNCED_TABLE_PROVISIONING_PIPELINE_RESOURCES", processed=None)
    payload["status"].pop("last_sync")
    payload["status"].pop("last_sync_time")
    payload["status"]["provisioning_phase"] = "PROVISIONING_PHASE_INDEX_SCAN"
    status = legacy_status(payload["status"])
    assert "continuous_update_status" not in status and "last_sync" not in status
    progress = status["provisioning_status"]["initial_pipeline_sync_progress"]
    assert progress["provisioning_phase"] == "PROVISIONING_PHASE_INDEX_SCAN"
    # The continuous state without a processed version falls back to the last commit the sync
    # applied (the live GCP GET carries no last_processed_commit_version), with the timestamp.
    continuous_only = legacy_status(postgres_payload(processed=None)["status"])
    assert continuous_only["continuous_update_status"] == {
        "last_processed_commit_version": "7",
        "timestamp": "2026-01-01T00:05:00Z",
        "initial_pipeline_sync_progress": {"sync_progress_completion": 1.0,
                                           "synced_row_count": "3", "total_row_count": "3"},
    }


def test_the_shared_validator_accepts_the_view_and_still_refuses_a_wrong_pipeline() -> None:
    view = legacy_view(postgres_payload(), names(), project_uid=PROJECT_UID, branch_uid=BRANCH_UID)
    lifecycle._validate_round4_database_synced_table(
        view, names(), project_uid=PROJECT_UID, branch_uid=BRANCH_UID, pipeline_id=PIPELINE,
        require_sync_position=True)
    with pytest.raises(RuntimeError, match="pipeline identity is not exact"):
        lifecycle._validate_round4_database_synced_table(
            view, names(), project_uid=PROJECT_UID, branch_uid=BRANCH_UID,
            pipeline_id="00000000-0000-0000-0000-000000000002")
    with pytest.raises(RuntimeError, match="unexpected effective_database_project_id"):
        lifecycle._validate_round4_database_synced_table(
            view, names(), project_uid="other", branch_uid=BRANCH_UID, pipeline_id=PIPELINE)
    # A parked pipeline's view (no processed version) is fine while no position is required.
    parked = legacy_view(postgres_payload(state="SYNCED_TABLE_ONLINE_NO_PENDING_UPDATE",
                                          processed=None),
                         names(), project_uid=PROJECT_UID, branch_uid=BRANCH_UID)
    lifecycle._validate_round4_database_synced_table(
        parked, names(), project_uid=PROJECT_UID, branch_uid=BRANCH_UID, pipeline_id=PIPELINE)


def live_gcp_payload() -> dict[str, Any]:
    """The GET as a GCP workspace answered it on 2026-11-10 (run 3 of the first install): no
    ``spec`` at all, its fields flattened into ``status``, no ``last_processed_commit_version``
    and no ``last_sync_time``; identifiers replaced."""

    return {
        "name": f"synced_tables/{SYNCED_TABLE_ID}",
        "synced_table_id": SYNCED_TABLE_ID,
        "uid": "00000000-0000-0000-0000-0000000000cc",
        "status": {
            "branch": BRANCH,
            "detailed_state": "SYNCED_TABLE_ONLINE_CONTINUOUS_UPDATE",
            "last_sync": {
                "delta_table_sync_info": {"delta_commit_time": "2026-01-01T00:04:58.925Z",
                                          "delta_commit_version": 1},
                "sync_end_time": "2026-01-01T00:04:59.765803Z",
                "sync_start_time": "2026-01-01T00:04:55.258376Z",
            },
            "message": "Synced table creation succeeded using Delta Live Tables: "
                       "https://0000000000000000.0.gcp.databricks.com#joblist/pipelines/"
                       f"{PIPELINE}/updates/00000000-0000-0000-0000-0000000000dd.",
            "ongoing_sync_progress": {"latest_version_currently_processing": 1},
            "pipeline_id": PIPELINE,
            "postgres_database": lifecycle.ROUND4_DATABASE,
            "primary_key_columns": ["entity_id"],
            "project": PROJECT,
            "scheduling_policy": "CONTINUOUS",
            "source_table_full_name": SOURCE_TABLE,
            "unity_catalog_provisioning_state": "ACTIVE",
        },
    }


def test_the_live_gcp_shape_without_a_spec_passes_the_shared_validator() -> None:
    # Run 3 of the first install failed here with "unexpected effective_logical_database_name":
    # the GET carried no spec, so the database name (and the rest of the spec) must come from the
    # flattened status fields.
    view = legacy_view(live_gcp_payload(), names(), project_uid=PROJECT_UID, branch_uid=BRANCH_UID)
    assert view["effective_logical_database_name"] == lifecycle.ROUND4_DATABASE
    assert view["spec"] == {
        "source_table_full_name": SOURCE_TABLE,
        "primary_key_columns": ["entity_id"],
        "scheduling_policy": "CONTINUOUS",
        "postgres_database": lifecycle.ROUND4_DATABASE,
        "branch": BRANCH,
    }
    status = view["data_synchronization_status"]
    assert status["continuous_update_status"]["timestamp"] == "2026-01-01T00:04:59.765803Z"
    assert status["last_sync"]["delta_table_sync_info"]["delta_commit_version"] == 1
    lifecycle._validate_round4_database_synced_table(
        view, names(), project_uid=PROJECT_UID, branch_uid=BRANCH_UID, pipeline_id=PIPELINE,
        require_sync_position=True)


def _manifest(cloud: str) -> Any:
    return SimpleNamespace(
        cloud=cloud,
        run_id="gcp-20260101-0000-0000" if cloud == "gcp" else "gcp-20260101-0000-0000",
        databricks=SimpleNamespace(profile="example-profile"),
        round4=SimpleNamespace(pipeline_id=PIPELINE, synced_table_id=SYNCED_TABLE_ID,
                               synced_table_resource_name=f"synced_tables/{SYNCED_TABLE_ID}"),
    )


def test_the_installer_reads_the_legacy_view_from_postgres_on_gcp_and_from_database_elsewhere(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    legacy_calls: list[str] = []
    project_reads: list[str] = []

    def api_optional(profile: str, path: str) -> dict[str, Any] | None:
        legacy_calls.append(path)
        return {"name": SYNCED_TABLE_ID}

    monkeypatch.setattr(lifecycle, "_databricks_api_optional", api_optional)
    monkeypatch.setattr(lifecycle, "_round4_get_synced_table", lambda m, n: postgres_payload())

    def get_project(manifest: Any, *, project_id: str | None = None, **_: Any) -> dict[str, Any]:
        project_reads.append(str(project_id))
        return {"uid": PROJECT_UID}

    monkeypatch.setattr(lifecycle, "_get_lakebase_project_or_none", get_project)
    monkeypatch.setattr(lifecycle, "_round4_get_branch", lambda m, n: {"uid": BRANCH_UID})
    lifecycle._ROUND4_GCP_UIDS.clear()

    view = lifecycle._round4_get_database_synced_table(_manifest("gcp"), names())
    assert view == legacy_view(postgres_payload(), names(), project_uid=PROJECT_UID,
                               branch_uid=BRANCH_UID)
    assert legacy_calls == []  # the retired API is never asked on GCP
    assert project_reads == ["anti-demo-example-r4"]
    # The UIDs are read once per installation and branch, not on every poll.
    lifecycle._round4_get_database_synced_table(_manifest("gcp"), names())
    assert project_reads == ["anti-demo-example-r4"]
    # Both views converge at once on GCP, since they are one read.
    postgres, database = lifecycle._wait_round4_cross_endpoint_table(
        _manifest("gcp"), names(), timeout=1)
    assert postgres == postgres_payload() and database == view

    # AWS and Azure keep the legacy read, path and all.
    for cloud in ("aws", "azure"):
        assert lifecycle._round4_get_database_synced_table(_manifest(cloud), names()) == {
            "name": SYNCED_TABLE_ID}
    assert legacy_calls == [f"/api/2.0/database/synced_tables/{SYNCED_TABLE_ID}"] * 2
    lifecycle._ROUND4_GCP_UIDS.clear()


def test_an_absent_synced_table_reads_as_absent_on_gcp(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setattr(lifecycle, "_round4_get_synced_table", lambda m, n: None)
    monkeypatch.setattr(lifecycle, "_get_lakebase_project_or_none",
                        lambda *a, **k: pytest.fail("no UID read for an absent table"))
    assert lifecycle._round4_get_database_synced_table(_manifest("gcp"), names()) is None


def _gcp_live_config() -> model_score_live.ModelScoreLiveConfig:
    return model_score_live.ModelScoreLiveConfig(
        profile="example-profile",
        warehouse_id="warehouse-1",
        setup_principal="operator@example.com",
        source_table_full_name=SOURCE_TABLE,
        storage_catalog=CATALOG,
        storage_schema=f"anti_demo_sync_{TOKEN}",
        synced_table_resource_name=f"synced_tables/{SYNCED_TABLE_ID}",
        synced_table_id=SYNCED_TABLE_ID,
        synced_table_uid="00000000-0000-0000-0000-0000000000cc",
        pipeline_id=PIPELINE,
        physical_database=lifecycle.ROUND4_DATABASE,
        physical_schema=f"anti_demo_online_{TOKEN}",
        physical_table="model_scores",
        project_uid=PROJECT_UID,
        branch_uid=BRANCH_UID,
        branch=BRANCH,
        endpoint_name=f"{BRANCH}/endpoints/primary",
        cloud="gcp",
    )


def test_the_app_inspects_the_synced_table_through_postgres_on_gcp() -> None:
    adapter = model_score_live.LiveModelScoreAdapter(
        _gcp_live_config(), workspace_client=object(), statement_runner=object())
    paths: list[str] = []

    async def get_json(path: str) -> dict[str, Any]:
        paths.append(path)
        assert "/api/2.0/database/" not in path, "the retired API is never asked on GCP"
        return postgres_payload()

    adapter._get_json = get_json  # type: ignore[method-assign]
    view = asyncio.run(adapter._database_synced_table_read())
    assert paths == [f"/api/2.0/postgres/synced_tables/{SYNCED_TABLE_ID}"]
    state, processed, last_sync = adapter._validate_database_synced_table(view)
    assert (state, processed) == ("SYNCED_TABLE_ONLINE_CONTINUOUS_UPDATE", 7)
    assert last_sync["delta_table_sync_info"]["delta_commit_version"] == "7"
    # The default cloud is the AWS edition's, and it reads the legacy API as before.
    legacy = model_score_live.LiveModelScoreAdapter(
        model_score_live.ModelScoreLiveConfig(**{**_gcp_live_config().__dict__, "cloud": "aws"}),
        workspace_client=object(), statement_runner=object())
    legacy_paths: list[str] = []

    async def legacy_get(path: str) -> dict[str, Any]:
        legacy_paths.append(path)
        return {}

    legacy._get_json = legacy_get  # type: ignore[method-assign]
    asyncio.run(legacy._database_synced_table_read())
    assert legacy_paths == [f"/api/2.0/database/synced_tables/{SYNCED_TABLE_ID}"]
    assert model_score_live.ModelScoreLiveConfig(
        **{k: v for k, v in _gcp_live_config().__dict__.items() if k != "cloud"}).cloud == "aws"


def test_the_arm_time_pipeline_signals_read_postgres_on_gcp_and_database_elsewhere() -> None:
    calls: list[tuple[str, str, str]] = []

    def api(profile: str, method: str, path: str) -> dict[str, Any]:
        calls.append((profile, method, path))
        if path.startswith("/api/2.0/pipelines/"):
            return {"state": "IDLE", "latest_updates": []}
        if path.startswith("/api/2.0/postgres/"):
            return postgres_payload()
        return {"data_synchronization_status": {"detailed_state": "SYNCED_TABLE_ONLINE",
                                                "continuous_update_status": {}}}

    signals = asyncio.run(model_score_live.read_pipeline_signals(
        _manifest("gcp"), api, pipeline_id=PIPELINE))
    assert signals.synced_table_state == "SYNCED_TABLE_ONLINE_CONTINUOUS_UPDATE"
    assert signals.continuous_reported is True and signals.pipeline_state == "IDLE"
    assert [path for _p, _m, path in calls] == [
        f"/api/2.0/pipelines/{PIPELINE}", f"/api/2.0/postgres/synced_tables/{SYNCED_TABLE_ID}"]
    calls.clear()
    aws = asyncio.run(model_score_live.read_pipeline_signals(
        _manifest("aws"), api, pipeline_id=PIPELINE))
    assert aws.synced_table_state == "SYNCED_TABLE_ONLINE" and aws.continuous_reported is False
    assert calls[1] == ("example-profile", "get",
                        f"/api/2.0/database/synced_tables/{SYNCED_TABLE_ID}")
