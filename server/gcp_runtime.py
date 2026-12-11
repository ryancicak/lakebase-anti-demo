"""The serving App's GCP side: its Google API client, and the round engines built on it.

`server/safe_change_live.py`, `server/recovery_live.py`, `server/round4_race_live.py` and
`server/round6_race_live.py` hand a GCP installation's manifest here, so the AWS and Azure editions'
builders are unchanged and nothing on this path makes a boto3 or ARM client. What the engines race,
bell, verify and clean up is the AWS edition's; only the competitor's lane is GCP's (design
section 6):

* **Rounds 2 and 3** restore the round's own cluster to a point in time, then create its primary
  instance (two long-running operations, both inside the clock): `AlloyDbSafeChangeAdapter` and
  `AlloyDbRecoveryAdapter`, built only through `config_from_manifest`, so the manifest's label
  rules always apply.
* **Rounds 4 and 6** race Lakebase alone, the AlloyDB lane "not installed", until their lane seals
  (`gcp.round4`, `gcp.round6`) exist; sealed, Round 4 submits a Serverless Spark batch at the
  bell (`gcp_spark.Round4SparkLane`) and Round 6 resumes its paused Datastream stream and
  submits the merge batch (`gcp_datastream.Round6DatastreamLane`), both as the App's identity.
* **Round 5** is built elsewhere: `app.py`'s Round 5 factory
  (`connection_spike_factory_from_manifest`) takes a GCP installation to `server/gcp_round5.py`
  (`build_gcp_round5_engine`), AWS's engine with AlloyDB's managed pool as the competitor's timed
  setup, once the installer has sealed Round 5 (`round5_gcp`). Without that seal the round is not
  executable on this installation.
* **Google tokens:** the deployed App's come from its Unity Catalog service credential, the
  laptop's from `gcloud` (`server/gcp_identity.py`). Neither is a Google key.
* **The clusters' password** is read from Secret Manager through the same client, once per lane,
  never sealed in the manifest and never bound to the App's environment.
* **TLS to AlloyDB is `sslmode=require`,** disclosed (design decision 3): its port 5432 presents a
  certificate nothing can verify, so no CA bundle lives here; every connection demands SCRAM.
"""

from __future__ import annotations

import asyncio
import os
import time
from collections.abc import Awaitable, Callable, Mapping
from datetime import UTC, datetime
from typing import Any

import psycopg

from .gcp_api import GcpClient
from .gcp_identity import gcloud_token_source, service_credential_token_source
from .gcp_manifest import GcpManifest
from .gcp_recovery import AlloyDbRecoveryAdapter
from .gcp_safe_change import AlloyDbSafeChangeAdapter, config_from_manifest
from .manifest import DemoManifest
from .models import CompetitorId


class GcpRuntimeError(RuntimeError):
    """The GCP installation can't serve this round, for the reason named."""


def _app_mode(env: Mapping[str, str]) -> bool:
    return env.get("ANTI_DEMO_ENV", "").strip() == "databricks-app" or bool(
        env.get("DATABRICKS_APP_NAME", "").strip()
    )


def gcp_section(manifest: DemoManifest) -> GcpManifest:
    section = getattr(manifest, "gcp", None)
    if section is None:
        raise GcpRuntimeError("this manifest is not a GCP installation's")
    return section


def app_gcp_client(
    manifest: DemoManifest,
    *,
    environment: Mapping[str, str] | None = None,
    workspace: Any | None = None,
) -> GcpClient:
    """The Google API client for this installation's project, as this process may hold one.

    Deployed, the token comes from the App's service credential: the App is the only principal
    with ACCESS on it. On the operator's laptop it comes from `gcloud auth login`.
    """

    env = os.environ if environment is None else environment
    gcp = gcp_section(manifest)
    if _app_mode(env):
        sealed = gcp.unity_catalog
        if sealed is None:
            raise GcpRuntimeError("the App's Google service credential is not sealed yet")
        if workspace is None:
            from databricks.sdk import WorkspaceClient

            workspace = WorkspaceClient()
        source = service_credential_token_source(workspace, sealed.app_service_credential)
    else:
        source = gcloud_token_source()
    return GcpClient(gcp.project_id, token_source=source)


def _require_alloydb(competitor: CompetitorId) -> None:
    if competitor != CompetitorId.ALLOYDB_POSTGRES:
        raise GcpRuntimeError(f"the GCP edition races AlloyDB, not {competitor}")


def cluster_password(api: GcpClient, secret: str) -> Callable[[], str]:
    """The clusters' ``postgres`` password, read from Secret Manager when a lane first connects,
    never at construction. The adapter calls it off the event loop and keeps the answer."""

    def read() -> str:
        return api.access_secret(secret)

    return read


def build_gcp_safe_change_engine(
    manifest: DemoManifest,
    *,
    cleanup_only: bool = False,
    round_number: int = 2,
    environment: Mapping[str, str] | None = None,
    databricks_runner: Any | None = None,
    connector: Any = psycopg.AsyncConnection.connect,
    sleep: Callable[[float], Any] = asyncio.sleep,
    clock: Callable[[], float] = time.monotonic,
    api: GcpClient | None = None,
) -> Any:
    """Round 2's engine (or Round 3's source half): Lakebase's branch against AlloyDB's restore."""

    from .bout_limit import BOUT_TIME_LIMIT_SECONDS
    from .safe_change import SafeChangeEngine, SafeChangeOwnershipScope
    from .safe_change_live import (
        DEFAULT_POLL_TIMEOUT_SECONDS,
        DEFAULT_RUN_TIMEOUT_SECONDS,
        LakebaseSafeChangeAdapter,
        LakebaseSafeChangeConfig,
        SafeChangeLiveConfigurationError,
        _positive_float,
    )

    env = os.environ if environment is None else environment
    gcp = gcp_section(manifest)
    if round_number not in (2, 3):
        raise SafeChangeLiveConfigurationError("Safe-change source round must be 2 or 3")
    if not cleanup_only and manifest.status != "ready":
        raise SafeChangeLiveConfigurationError(
            f"Owned demo manifest is {manifest.status.upper()}, not READY")
    if manifest.round_environments is None:
        raise SafeChangeLiveConfigurationError("the GCP installation's rounds are not sealed")
    round_key = "r2" if round_number == 2 else "r3"
    if round_key not in gcp.clusters:
        raise SafeChangeLiveConfigurationError(
            f"Round {round_number}'s AlloyDB cluster is not sealed")
    app_mode = _app_mode(env)
    if app_mode:
        if manifest.round4 is None:
            raise SafeChangeLiveConfigurationError(
                "Databricks App runtime requires a sealed manifest v2 identity")
        dbx_profile = ""
        lakebase_user = manifest.round4.app_service_principal_client_id
    else:
        dbx_profile = manifest.databricks.profile
        lakebase_user = manifest.databricks.user
    scope = SafeChangeOwnershipScope(
        run_id=manifest.run_id,
        owner=manifest.owner,
        expires_at=manifest.expires_at.astimezone(UTC).strftime("%Y-%m-%dT%H:%M:%SZ"),
        cloud="gcp",
        gcp_project_id=gcp.project_id,
        gcp_region=gcp.region,
    )
    lakebase = LakebaseSafeChangeAdapter(
        LakebaseSafeChangeConfig(
            profile=dbx_profile,
            source_endpoint=manifest.round_lakebase(round_number).endpoint_name,
            database=manifest.databricks.database,
            user=lakebase_user,
            expected_region=gcp.region,
            # The AWS edition's tuning, from the same settings.
            control_timeout_seconds=_positive_float(
                env, "ANTI_DEMO_SAFE_CHANGE_CONTROL_TIMEOUT_SECONDS", 120.0),
            poll_timeout_seconds=_positive_float(
                env, "ANTI_DEMO_SAFE_CHANGE_POLL_TIMEOUT_SECONDS", DEFAULT_POLL_TIMEOUT_SECONDS),
            poll_interval_seconds=_positive_float(
                env, "ANTI_DEMO_SAFE_CHANGE_POLL_SECONDS", 5.0),
            connect_timeout_seconds=_positive_float(
                env, "ANTI_DEMO_SAFE_CHANGE_CONNECT_TIMEOUT_SECONDS", 30.0),
        ),
        runner=databricks_runner,
        connector=connector,
        sleep=sleep,
        clock=clock,
    )
    google = api or app_gcp_client(manifest, environment=env)
    adapter_type = AlloyDbSafeChangeAdapter if round_number == 2 else AlloyDbRecoveryAdapter
    competitor = adapter_type(
        config_from_manifest(gcp, round_key, database=manifest.databricks.database),
        api=google,
        password=cluster_password(google, gcp.clusters[round_key].password_secret),
        connector=connector,
        sleep=sleep,
        clock=clock,
    )
    # The AWS edition's bounds, from the same settings (`safe_change_live`'s engine builder), as
    # the Azure edition takes them: the bout's 900 s limit, not the engine's own defaults.
    return SafeChangeEngine(
        scope=scope,
        lakebase=lakebase,
        competitors={CompetitorId.ALLOYDB_POSTGRES: competitor},
        arm_ttl_seconds=_positive_float(env, "ANTI_DEMO_ARM_TTL_SECONDS", 180.0),
        preflight_timeout_seconds=_positive_float(
            env, "ANTI_DEMO_SAFE_CHANGE_PREFLIGHT_TIMEOUT_SECONDS", 180.0),
        run_timeout_seconds=_positive_float(
            env, "ANTI_DEMO_SAFE_CHANGE_RUN_TIMEOUT_SECONDS", BOUT_TIME_LIMIT_SECONDS),
        reset_timeout_seconds=_positive_float(
            env, "ANTI_DEMO_SAFE_CHANGE_RESET_TIMEOUT_SECONDS", DEFAULT_RUN_TIMEOUT_SECONDS),
    )


def build_gcp_recovery_engine(
    manifest: DemoManifest,
    *,
    cleanup_only: bool = False,
    **options: Any,
) -> Any:
    """Round 3's engine: Lakebase's point-in-time branch against AlloyDB's point-in-time restore."""

    from .recovery import RecoveryEngine
    from .recovery_live import LakebaseRecoveryAdapter

    safe_change = build_gcp_safe_change_engine(
        manifest, cleanup_only=cleanup_only, round_number=3, **options)
    return RecoveryEngine(
        scope=safe_change.scope,
        lakebase=LakebaseRecoveryAdapter(safe_change.lakebase),
        competitors={
            CompetitorId.ALLOYDB_POSTGRES: safe_change.competitors[CompetitorId.ALLOYDB_POSTGRES]
        },
        arm_ttl_seconds=safe_change.arm_ttl_seconds,
        run_timeout_seconds=safe_change.run_timeout_seconds,
        reset_timeout_seconds=safe_change.reset_timeout_seconds,
    )


def alloydb_connector(
    manifest: DemoManifest, key: str, *, api: GcpClient | None = None,
    environment: Mapping[str, str] | None = None,
) -> Callable[[str], Awaitable[Any]]:
    """An async `connect(application_name)` to one round's cluster over its public address:
    ``sslmode=require`` and SCRAM alone (design decision 3), the admin's password read from Secret
    Manager on the first connection and kept."""

    from .gcp_safe_change import scram_only_connector

    gcp = gcp_section(manifest)
    seal = gcp.clusters.get(key)
    if seal is None:
        raise GcpRuntimeError(f"the {key} cluster is not sealed")
    if not seal.public_ip:
        raise GcpRuntimeError(f"the {key} instance has no public address to connect to")
    client = api or app_gcp_client(manifest, environment=environment)
    read = cluster_password(client, seal.password_secret)
    held: list[str] = []
    connect = scram_only_connector(psycopg.AsyncConnection.connect)

    async def open_connection(application_name: str) -> Any:
        if not held:
            held.append(await asyncio.to_thread(read))
        return await connect(host=seal.public_ip, port=seal.port,
                             dbname=manifest.databricks.database, user=seal.admin_login,
                             password=held[0], sslmode="require",
                             application_name=application_name, connect_timeout=15,
                             autocommit=True)

    return open_connection


def _subnet_uri(gcp: GcpManifest) -> str:
    return f"projects/{gcp.project_id}/regions/{gcp.region}/subnetworks/{gcp.subnet}"


def _rfc3339(moment: datetime) -> str:
    return moment.astimezone(UTC).strftime("%Y-%m-%dT%H:%M:%S.%fZ")


class _SourceHead:
    """Round 4's source head version, read off the clock when a settling lane asks for it."""

    def __init__(self, adapter: Any) -> None:
        self._adapter = adapter

    async def head_version(self) -> int:
        version, _ = await self._adapter._source_head()
        return int(version)


def build_gcp_round4_race_engine(manifest: DemoManifest, competitor: CompetitorId) -> Any:
    """Round 4's engine: Lakebase's synced table against the sealed Serverless Spark lane.

    Lakebase races alone, the competitor's lane marked not installed, until the lane is sealed
    (`gcp.round4`), as the AWS edition marks its Glue lane without `round4_aws`. Building the
    engine asks nothing of Google: the batch job and the connector read lazily.
    """

    from psycopg import sql

    from .gcp_spark import (
        ROUND4_LEDGER_TABLE,
        ROUND4_SCHEMA,
        SPARK_SETTLE_TIMEOUT_SECONDS,
        Round4SparkLane,
        SparkBatchJob,
        batch_body,
        password_secret_version,
        round4_batch_arguments,
    )
    from .model_score_live import LiveModelScoreAdapter, build_model_score_engine
    from .round4_race import Round4RaceEngine
    from .round4_race_live import DeltaSource, LakebaseSyncLane, PostgresReader, commit_entity

    _require_alloydb(competitor)
    v1 = build_model_score_engine(manifest)
    adapter = v1.adapter
    assert isinstance(adapter, LiveModelScoreAdapter)
    source = DeltaSource(adapter)
    lanes: list[Any] = [LakebaseSyncLane(manifest, adapter, source)]
    gcp = gcp_section(manifest)
    seal = gcp.round4
    if seal is not None and manifest.round4 is not None:
        cluster = gcp.clusters.get("r4")
        if cluster is None or not cluster.public_ip:
            raise GcpRuntimeError("Round 4's lane is sealed but its r4 cluster is not")
        api = app_gcp_client(manifest)
        connect = alloydb_connector(manifest, "r4", api=api)
        view = sql.Identifier(ROUND4_SCHEMA, "model_scores")
        ledger_table = sql.Identifier(ROUND4_SCHEMA, ROUND4_LEDGER_TABLE)
        source_table = manifest.round4.source_table_full_name
        workspace = adapter._workspace

        async def open_reader() -> Any:
            async def reconnect() -> Any:
                return await connect("lakebase-anti-demo-round4-verifier")

            return PostgresReader(await reconnect(), view, reconnect=reconnect)

        async def ledger(entity_id: str) -> Mapping[str, Any] | None:
            connection = await connect("lakebase-anti-demo-round4-evidence")
            async with connection:
                async with connection.cursor() as cursor:
                    await cursor.execute(
                        sql.SQL("SELECT delta_table_id, delta_commit_version, deleted, applied_at "
                                "FROM {} WHERE entity_id = %s").format(ledger_table),
                        (entity_id,))
                    row = await cursor.fetchone()
            if row is None:
                return None
            return dict(zip(("delta_table_id", "delta_commit_version", "deleted",
                             "applied_at"), row, strict=True))

        async def source_location() -> str:
            table = await asyncio.to_thread(lambda: workspace.tables.get(source_table))
            return str(getattr(table, "storage_location", "") or "")

        job = SparkBatchJob(api, gcp.region, run_id=manifest.run_id, round_key="r4")
        secret = password_secret_version(gcp.project_id, cluster.password_secret)

        def batch_for(location: str, version: int, table_id: str) -> Mapping[str, Any]:
            return batch_body(
                job_file=seal.job_file,
                args=round4_batch_arguments(
                    source_location=location, version=version, table_id=table_id,
                    host=str(cluster.public_ip), port=cluster.port,
                    database=manifest.databricks.database, user=cluster.admin_login,
                    password_secret=secret),
                service_account=seal.spark_service_account, subnet=seal.subnet,
                labels=job.labels("round4-bout"), jar_files=[seal.jdbc_jar],
                runtime_version=seal.runtime_version)

        lanes.append(Round4SparkLane(job, _SourceHead(adapter), open_reader, ledger,
                                     entity_id=commit_entity(None),  # type: ignore[arg-type]
                                     source_location=source_location, batch_for=batch_for))
        return Round4RaceEngine(source, lanes, contract=v1.contract,
                                settle_timeout_seconds=SPARK_SETTLE_TIMEOUT_SECONDS)
    return Round4RaceEngine(source, lanes, contract=v1.contract)


def build_gcp_round6_race_engine(manifest: DemoManifest, competitor: CompetitorId) -> Any:
    """Round 6's engine: Lakebase's built-in change feed against the sealed Datastream lane.

    Lakebase races alone, the competitor's lane marked not installed, until the lane is sealed
    (`gcp.round6`). Building the engine asks nothing of Google.
    """

    from .gcp_datastream import AlloyDbHistory, Round6DatastreamLane, StreamControl
    from .gcp_spark import (
        ROUND6_MERGE_RUN_SECONDS,
        SparkBatchJob,
        batch_body,
        history_location,
        round6_merge_arguments,
    )
    from .live_orders import LiveOrdersLiveAdapter, build_live_orders_engine
    from .round6_adf_lane import PostgresOrderStore
    from .round6_race import Round6RaceEngine
    from .round6_race_live import LakebaseFeedLane

    _require_alloydb(competitor)
    v1 = build_live_orders_engine(manifest)
    adapter = v1.adapter
    assert isinstance(adapter, LiveOrdersLiveAdapter)
    baseline = v1.contract.baseline
    lanes: list[Any] = [LakebaseFeedLane(adapter, baseline)]
    gcp = gcp_section(manifest)
    seal = gcp.round6
    if seal is not None:
        if "r6" not in gcp.clusters:
            raise GcpRuntimeError("Round 6's lane is sealed but its r6 cluster is not")
        api = app_gcp_client(manifest)
        job = SparkBatchJob(api, gcp.region, run_id=manifest.run_id, round_key="r6")
        target = history_location(gcp.bucket)
        subnet = _subnet_uri(gcp)

        def merge_batch(since: datetime, _batch: str) -> Mapping[str, Any]:
            return batch_body(
                job_file=seal.merge_job_file,
                args=round6_merge_arguments(source=seal.output_prefix, target=target,
                                            since=_rfc3339(since),
                                            run_seconds=ROUND6_MERGE_RUN_SECONDS),
                service_account=gcp.spark_service_account, subnet=subnet,
                labels=job.labels("round6-bout"))

        lanes.append(Round6DatastreamLane(
            StreamControl(api, gcp.region, seal.stream), job,
            PostgresOrderStore(alloydb_connector(manifest, "r6", api=api), "round6",
                               "live_orders"),
            AlloyDbHistory(adapter._statements, seal.history_table), merge_batch))
    return Round6RaceEngine(lanes, baseline=baseline)
