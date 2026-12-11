"""On GCP, a stopped Round 4 pipeline is proven a deliberate stop from the live signals, as on AWS.

An App process shut down inside a settled bout's stop window stops Round 4's pipeline itself, and
the durable record of that stop can be lost with the stores torn down beside it. The next process
inherits the unmatched ``stop_owed`` and settles it without a second stop only when the live
signals prove the deliberate-stop shape (`model_score_live.pipeline_signals_prove_deliberate_stop`),
part of which is that no continuous update is reported. A GCP workspace answers for the synced
table through the Postgres API alone, and its translation into the legacy shape
(`server/gcp_synced_table.py`) built a ``continuous_update_status`` for a stopped table from its
last applied commit, so on GCP that proof could never hold: recovery refused a stop the App had
made itself and reported the debt as unpaid.

Every test here reads the signals through that translation, from the Postgres payload of a stopped
table (keys as a GCP installation returned them on 2026-12-04; values and identifiers invented):
the App's signal read, its startup recovery, and the installer's own signal read. Nothing here
reaches Databricks or Google.
"""

from __future__ import annotations

import asyncio
import copy
import dataclasses
import logging
from datetime import UTC, datetime, timedelta
from types import SimpleNamespace
from typing import Any

import pytest
from test_gcp_synced_table import (
    BRANCH_UID,
    PROJECT_UID,
    SYNCED_TABLE_ID,
    live_gcp_payload,
    names,
    stopped_postgres_payload,
)
from test_manifest import _round5_round4_resources
from test_manifest_v9 import gcp_manifest
from test_round4_stop_recovery import (
    PIPELINE_ID,
    PROVEN_STOPPED,
    Clock,
    PowerStore,
    _owed,
    _round4_store,
)

from server import lifecycle, pipeline_power
from server.coordination import InMemoryBoutLeaseStore
from server.manifest import DemoManifest
from server.model_score_live import (
    PipelineSignals,
    pipeline_signals_are_healthy,
    pipeline_signals_prove_deliberate_stop,
    read_pipeline_signals,
)
from server.round4_stop_recovery import (
    InheritedRound4StopRecovery,
    build_inherited_round4_stop_recovery,
)

PIPELINE_PATH = f"/api/2.0/pipelines/{PIPELINE_ID}"
POSTGRES_PATH = f"/api/2.0/postgres/synced_tables/{SYNCED_TABLE_ID}"
STOPPED_PIPELINE = {
    "pipeline_id": PIPELINE_ID,
    "state": "IDLE",
    "latest_updates": [{"update_id": "update-stopped", "state": "CANCELED"}],
}
RUNNING_PIPELINE = {
    "pipeline_id": PIPELINE_ID,
    "state": "RUNNING",
    "latest_updates": [{"update_id": "update-running", "state": "RUNNING"}],
}


@pytest.fixture(autouse=True)
def _no_power_state_left_behind():
    pipeline_power.install_pipeline_power_store(None)
    pipeline_power.install_owed_stop_snapshot(None)
    yield
    pipeline_power.install_pipeline_power_store(None)
    pipeline_power.install_owed_stop_snapshot(None)


def _gcp_manifest() -> DemoManifest:
    """A sealed GCP installation (v9) whose Round 4 pipeline is the stop recovery fakes' own."""

    base = gcp_manifest()
    lakebase = base.round_lakebase(4)
    round4 = _round5_round4_resources().model_copy(update={
        "project_uid": lakebase.project_uid,
        "branch_uid": lakebase.branch_uid,
        "branch": lakebase.branch_name,
        "endpoint_name": lakebase.endpoint_name,
        "pipeline_id": PIPELINE_ID,
        "synced_table_id": SYNCED_TABLE_ID,
        "synced_table_resource_name": f"synced_tables/{SYNCED_TABLE_ID}",
    })
    return gcp_manifest(round4=round4)


def _stopped_table() -> dict[str, Any]:
    return stopped_postgres_payload(pipeline_id=PIPELINE_ID)


class GcpWorkspaceApi:
    """The two GETs a GCP workspace answers for these signals. The retired ``/database`` API, any
    other path and any verb fail the read they are asked from."""

    def __init__(self, pipeline: dict[str, Any], synced_table: dict[str, Any]) -> None:
        self.pipeline = pipeline
        self.synced_table = synced_table
        self.calls: list[tuple[str, str]] = []

    def __call__(self, profile: str, method: str, path: str, *, body: Any = None,
                 timeout: float = 600) -> dict[str, Any]:
        self.calls.append((method, path))
        assert method == "get", f"a signal read issued {method.upper()} {path}"
        if path == PIPELINE_PATH:
            return copy.deepcopy(self.pipeline)
        if path == POSTGRES_PATH:
            return copy.deepcopy(self.synced_table)
        raise AssertionError(f"a GCP signal read asked for {path}")


async def test_a_stopped_gcp_pipeline_reads_as_the_deliberate_stop_it_is() -> None:
    api = GcpWorkspaceApi(STOPPED_PIPELINE, _stopped_table())

    signals = await read_pipeline_signals(_gcp_manifest(), api, pipeline_id=PIPELINE_ID)

    assert signals.continuous_reported is False
    assert signals.describe() == (
        "pipeline IDLE · update CANCELED · SYNCED_TABLE_ONLINE_PIPELINE_FAILED, "
        "no continuous update reported yet"
    )
    assert pipeline_signals_prove_deliberate_stop(signals) is True
    assert pipeline_signals_are_healthy(signals) is False
    # The very signals the AWS edition's measured stop produces.
    assert dataclasses.replace(signals, update_id="") == PROVEN_STOPPED
    assert sorted(path for _method, path in api.calls) == sorted([PIPELINE_PATH, POSTGRES_PATH])


async def test_a_running_gcp_pipeline_still_reads_healthy_and_never_as_a_stop() -> None:
    api = GcpWorkspaceApi(RUNNING_PIPELINE, live_gcp_payload(pipeline_id=PIPELINE_ID))

    signals = await read_pipeline_signals(_gcp_manifest(), api, pipeline_id=PIPELINE_ID)

    assert signals.synced_table_state == "SYNCED_TABLE_ONLINE_CONTINUOUS_UPDATE"
    assert signals.continuous_reported is True
    assert pipeline_signals_are_healthy(signals) is True
    assert pipeline_signals_prove_deliberate_stop(signals) is False


async def test_startup_recovery_settles_a_stop_the_app_made_on_gcp_without_stopping_again(
    caplog: pytest.LogCaptureFixture,
) -> None:
    clock = Clock(datetime(2026, 12, 4, 18, 0, tzinfo=UTC))
    inherited = _owed(clock.now() - timedelta(minutes=5))
    power = PowerStore(inherited)
    root = InMemoryBoutLeaseStore(clock=clock.now)
    manifest = _gcp_manifest()
    api = GcpWorkspaceApi(STOPPED_PIPELINE, _stopped_table())

    async def read_signals() -> PipelineSignals:
        return await read_pipeline_signals(manifest, api, pipeline_id=PIPELINE_ID)

    async def stop_pipeline() -> dict[str, Any]:
        pytest.fail("a stop the signals prove already happened must not be issued again")

    pipeline_power.install_owed_stop_snapshot(inherited)
    recovery = InheritedRound4StopRecovery(
        manifest,
        _round4_store(root),
        power,  # type: ignore[arg-type]
        inherited,
        read_signals=read_signals,
        stop_pipeline=stop_pipeline,
        now=clock.now,
        sleep=clock.sleep,
        retry_base_seconds=0,
        retry_max_seconds=0.01,
    )
    caplog.set_level(logging.INFO)

    await asyncio.wait_for(recovery.run(), timeout=5)

    assert (recovery.status.state, recovery.status.error) == ("settled", None)
    assert [record["intent"] for record in power.records] == ["stop_owed", "stopped"]
    assert power.records[-1]["stopped_by"] == "operator stop confirmed by startup recovery"
    assert power.records[-1]["run_id"] == inherited["run_id"]
    assert pipeline_power.owed_stop_notice(now=clock.now) is None
    assert [record.getMessage() for record in caplog.records
            if record.levelno >= logging.ERROR] == []
    assert await _round4_store(root).current() is None


async def test_the_deployed_recovery_on_gcp_reads_postgres_and_issues_no_stop() -> None:
    """The same debt through the production binding: the App's workspace client, no fakes between.

    Only GETs reach the workspace, and only the pipeline and the Postgres API: a POST here would be
    the second stop, and a ``/database`` read the retired API.
    """

    pipeline_api = GcpWorkspaceApi(STOPPED_PIPELINE, _stopped_table())

    def do(method: str, path: str, body: Any = None) -> dict[str, Any]:
        return pipeline_api("", method.lower(), path, body=body)

    workspace = SimpleNamespace(api_client=SimpleNamespace(do=do))
    inherited = _owed(datetime.now(UTC) - timedelta(minutes=5))
    power = PowerStore(inherited)
    recovery = build_inherited_round4_stop_recovery(
        _gcp_manifest(),
        InMemoryBoutLeaseStore(),
        power,  # type: ignore[arg-type]
        inherited,
        workspace=workspace,
    )

    await asyncio.wait_for(recovery.run(), timeout=5)

    assert (recovery.status.state, recovery.status.error) == ("settled", None)
    assert [record["intent"] for record in power.records] == ["stop_owed", "stopped"]
    assert sorted(pipeline_api.calls) == sorted([("get", PIPELINE_PATH), ("get", POSTGRES_PATH)])


def test_the_installers_signal_read_on_gcp_sees_no_continuous_update_on_a_stopped_table(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    def refuse(*_args: Any, **_kwargs: Any) -> Any:
        raise AssertionError("the installer's signal read reached the Databricks CLI")

    def serve(pipeline: dict[str, Any], table: dict[str, Any]) -> None:
        monkeypatch.setattr(lifecycle, "_round4_get_pipeline",
                            lambda _manifest, _pipeline_id: copy.deepcopy(pipeline))
        monkeypatch.setattr(lifecycle, "_round4_get_synced_table",
                            lambda _manifest, _names: copy.deepcopy(table))

    monkeypatch.setattr(lifecycle, "_databricks_api", refuse)
    monkeypatch.setattr(lifecycle, "_databricks_api_optional", refuse)
    monkeypatch.setattr(lifecycle, "_get_lakebase_project_or_none",
                        lambda *_a, **_k: {"uid": PROJECT_UID})
    monkeypatch.setattr(lifecycle, "_round4_get_branch", lambda *_a: {"uid": BRANCH_UID})
    monkeypatch.setattr(lifecycle, "_ROUND4_GCP_UIDS", {})
    manifest = _gcp_manifest()

    serve(STOPPED_PIPELINE, _stopped_table())
    stopped = lifecycle._round4_pipeline_signals(manifest, names(), PIPELINE_ID)
    assert stopped.continuous_reported is False
    assert stopped.synced_table_state == "SYNCED_TABLE_ONLINE_PIPELINE_FAILED"
    assert pipeline_signals_prove_deliberate_stop(stopped) is True
    assert pipeline_signals_are_healthy(stopped) is False

    # A running sync still reads healthy, which is what the installer's start waits for.
    serve(RUNNING_PIPELINE, live_gcp_payload(pipeline_id=PIPELINE_ID))
    running = lifecycle._round4_pipeline_signals(manifest, names(), PIPELINE_ID)
    assert running.continuous_reported is True
    assert pipeline_signals_are_healthy(running) is True
