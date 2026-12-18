"""The installer's Rounds 4 and 6 AlloyDB lanes: built once, proven once cold, then sealed.

Kept apart from `server/gcp_lifecycle.py` because each lane is its own short story, told in the
order Phase 0 (2026-11-09) learned it (GCP design 6.4, 6.6 and 8.3 step 7):

* **Round 4** writes into the r4 cluster as the AWS lane's writer owns its ledger and view
  (`round4_aws_lifecycle.ensure_writer_target`, unchanged), through a staging table the batch
  fills before its guarded upsert. The batch reads Round 4's Delta source straight from the bucket,
  the version the bell names, as the Data Factory flow did. The source is an external table the
  open-source reader can read (`gcp_lifecycle.prepare_round4_source`); one that carries a feature
  it can't is refused before any batch is submitted. Its job file and the PostgreSQL JDBC
  driver live in the bucket, uploaded here. The batch logs in as the cluster's admin, whose
  password its service account reads from Secret Manager (the account already holds
  `secretAccessor` on that secret, `infra/gcp/iam.tf`); the admin is a member of the writer role,
  so the ledger stays the writer's.
* **Round 6** captures from the r6 cluster's `round6.live_orders`, the AWS lane's source exactly
  (`round6_aws_lifecycle.source_statements`), through a publication and a `pgoutput` slot the
  replication role owns (AlloyDB's `postgres` is not a superuser, FINDINGS 16). The stream is
  created paused-to-be: it starts once here, backfills the baseline order, its first file is
  waited for, the merge batch turns that file into the Delta history, Unity Catalog registers the
  history as an external table **after** that first write (an empty `LOCATION` makes a table with
  no columns, FINDINGS 22), and the stream is paused even on failure. A retry uses the generation's
  recorded cutoff and exact merge input, never all the files under the stream's prefix. The
  connection profile verifies the instance against the certificate port 5432 presents where
  that is self-signed (FINDINGS 16), and against the cluster's root CA where the port presents a
  chain (2026-12-09), chosen here only when the profile is created.
* **Each lane runs once, cold, before it is sealed,** and the seal names only what that run used.
  A lane whose run didn't land is left unsealed, and its round races Lakebase alone, saying so.
* **Idempotent and resumable:** every step asks before it creates (a profile, a stream, a role, a
  publication, a slot, an object), so a run that stopped resumes at the step that stopped it. The
  replication role's password is made once and kept in the generation. A run that finds the
  source profile checks that password by logging in as the role, without resetting it.

The coordinator (`gcp_lifecycle.GcpSetup._rounds`) calls `lanes_terraform_vars` before its second
apply, so the r4 and r6 clusters exist and the r6 instance admits Datastream's addresses, and then
`install_lanes` once Rounds 4 and 6's Lakebase halves are sealed.
"""

from __future__ import annotations

import asyncio
import hashlib
import json
import re
import secrets
import string
import time
import urllib.request
from collections.abc import Callable, Iterator, Mapping
from contextlib import contextmanager, suppress
from datetime import UTC, datetime, timedelta
from pathlib import Path
from typing import Any

from psycopg import sql
from pydantic import AwareDatetime, BaseModel, ConfigDict

from . import lifecycle
from .gcp_api import DATASTREAM, GcpClient
from .gcp_datastream import (
    STREAM_ACTIVE_STATES,
    STREAM_NOT_STARTED,
    STREAM_PAUSED,
    STREAM_RUNNING,
    DatastreamLaneError,
    avro_objects,
    certificate_verifies,
    destination_profile_body,
    first_avro_object,
    gs_split,
    new_objects,
    server_certificate,
    server_verification_ca,
    set_stream_state,
    source_profile_body,
    stream_body,
    stream_state,
    wait_for_new_object,
    wait_stream_state,
)
from .gcp_lifecycle import (
    GcpSetupError,
    _private,
    alloydb_material,
    gcp_client,
    seal_clusters,
    unreadable_features,
)
from .gcp_manifest import AlloyDbEnvironmentSeal, GcpDatastreamLaneSeal, GcpSparkLaneSeal
from .gcp_spark import (
    ROUND4_LEDGER_TABLE,
    ROUND4_SCHEMA,
    SparkBatchJob,
    batch_body,
    batch_id,
    history_location,
    password_secret_version,
    round4_batch_arguments,
    round6_merge_arguments,
)
from .gcp_spark_jobs import ROUND4_JOB, ROUND6_JOB
from .manifest import DemoManifest, save_manifest
from .models import RoundId
from .round4_aws_lifecycle import ensure_writer_target
from .round6_aws_lifecycle import (
    BASELINE_ROW,
    ROUND6_BASELINE_ORDER_ID,
    history_table_statement,
    source_statements,
)

#: The rounds whose AlloyDB clusters this phase adds, and every round that has one after it.
LANE_ROUNDS: tuple[str, ...] = ("r4", "r6")
#: Every round that gets an AlloyDB cluster once the lanes are built: r4 and r6 (this module's) and
#: r5 (Round 5's, stood by the same second apply). Run 5 of the first install (2026-11-10) stopped
#: on this list lacking r5 while the apply's outputs rightly carried it.
ALL_CLUSTER_ROUNDS: tuple[str, ...] = ("r2", "r3", "r4", "r5", "r6")
ROUND_IDS: Mapping[str, RoundId] = {"r4": RoundId.PUT_MODEL_SCORE_IN_APP,
                                    "r6": RoundId.ANALYZE_LIVE_ORDERS}
#: Round 6's source on r6 (the AWS names), its replication role, publication and slot, and the
#: history table Unity Catalog reads beside Lakebase's.
ROUND6_SCHEMA = "round6"
ROUND6_TABLE = "live_orders"
ROUND6_REPLICATION_ROLE = "round6_replication"
ROUND6_PUBLICATION = "anti_demo_round6"
ROUND6_SLOT = "anti_demo_round6"
ROUND6_HISTORY_TABLE = "live_orders_alloydb_history"
#: Datastream keeps the password its profile was made with. Once that profile exists, the
#: generation's copy is required: an earlier backfill cannot prove the next login will work.
ROUND6_REPLICATION_PASSWORD_FILE = "round6-replication-password"
#: The original proof's lower bound, then the exact GCS generation submitted for merge.
ROUND6_BACKFILL_RECORD = "round6-backfill.json"
_MISSING_REPLICATION_PASSWORD = (
    "Round 6's replication password is missing or blank. Restore this generation's original "
    f"{ROUND6_REPLICATION_PASSWORD_FILE} before retrying; an existing Datastream source "
    "profile cannot use a replacement."
)
#: Where the stream writes: joined to the destination profile's root, the bucket's `datastream`
#: prefix. The history lives where `gcp_spark.history_location` says, which the App recomputes.
STREAM_PATH = "/round6"
#: The PostgreSQL JDBC driver the Round 4 batch carries, by version; its bytes are verified against
#: the checksum Maven Central publishes beside it and then sealed by digest.
JDBC_JAR_VERSION = "42.7.4"
JDBC_JAR_PATH = (f"org/postgresql/postgresql/{JDBC_JAR_VERSION}/"
                 f"postgresql-{JDBC_JAR_VERSION}.jar")
#: Maven Central and Google's mirror of it on Cloud Storage, tried in order. Run 6 of the first
#: install (2026-11-10) found repo1.maven.org refused outright from the operator's laptop (an
#: endpoint policy, 2 ms), while the mirror served the jar and its .sha1 (it publishes no .sha256).
MAVEN_MIRRORS: tuple[str, ...] = (
    "https://repo1.maven.org/maven2/",
    "https://storage.googleapis.com/maven-central/maven2/",
)
JDBC_JAR_URL = MAVEN_MIRRORS[0] + JDBC_JAR_PATH
#: Datastream's service agent, named for the project's number, and the bucket roles it needs to
#: write files there (Google's documented set for a Cloud Storage destination).
DATASTREAM_AGENT = "service-{number}@gcp-sa-datastream.iam.gserviceaccount.com"
DATASTREAM_AGENT_ROLES: tuple[str, ...] = (
    "roles/storage.objectViewer", "roles/storage.objectCreator", "roles/storage.legacyBucketReader",
)
#: A cold batch took 130 to 141 s in Phase 0; a proof run waits well past that before it calls
#: the lane broken. The stream's first start took 138 s and its first file 24 s.
PROOF_BOUND_SECONDS = 1800.0
PROOF_POLL_SECONDS = 10.0
#: A lost START response may precede a first start (138 s) or a resume (66 s).
PROOF_START_RECOVERY_SECONDS = 180.0
OPERATION_BOUND_SECONDS = 900.0
#: How much of a failed operation's validations its error carries (`_failed_validations`).
_VALIDATIONS_TEXT_LIMIT = 400
_PASSWORD_CLASSES = (string.ascii_uppercase, string.ascii_lowercase, string.digits, "-_.")


class GcpLaneSetupError(RuntimeError):
    """A lane couldn't be built or proven, for the reason named."""


# --- What the coordinator needs before its apply ------------------------------------------------


def lanes_terraform_vars(api: GcpClient, region: str) -> dict[str, Any]:
    """The variables `infra/gcp` needs for this phase: the rounds that get a cluster (r4 and r6
    join r2 and r3) and Datastream's regional addresses, which the r6 instance must authorize
    (FINDINGS 16, 21). Merged into the generation's tfvars before the second apply."""

    addresses = api.fetch_datastream_static_ips(region)
    if not addresses:
        raise GcpLaneSetupError(f"Datastream published no addresses for {region}")
    return {"rounds": list(ALL_CLUSTER_ROUNDS),
            "datastream_cidrs": [f"{address}/32" for address in addresses]}


def _output(outputs: Mapping[str, Any], name: str) -> Any:
    value = (outputs.get(name) or {}).get("value")
    if value is None:
        raise GcpSetupError(f"infra/gcp has no {name} output")
    return value


def _gcp(manifest: DemoManifest) -> Any:
    if manifest.gcp is None:
        raise GcpSetupError("this manifest is not a GCP installation's: it has no gcp section")
    return manifest.gcp


def reseal_clusters(manifest: DemoManifest, outputs: Mapping[str, Any]) -> DemoManifest:
    """The r4 and r6 clusters from the second apply's outputs, sealed beside r2's and r3's, and
    each round's environment seal carrying its AlloyDB lane (`RoundEnvironmentSeal.gcp`)."""

    gcp = _gcp(manifest)
    clusters = seal_clusters(outputs, rounds=ALL_CLUSTER_ROUNDS)
    manifest.gcp = gcp.model_copy(update={"clusters": {**gcp.clusters, **clusters}})
    if manifest.round_environments is not None:
        for key in LANE_ROUNDS:
            round_id = ROUND_IDS[key]
            current = manifest.round_environments[round_id]
            manifest.round_environments[round_id] = current.model_copy(
                update={"gcp": clusters[key]})
    DemoManifest.model_validate(manifest.model_dump())
    return manifest


def _lane_cluster(manifest: DemoManifest, key: str) -> AlloyDbEnvironmentSeal:
    clusters = _gcp(manifest).clusters
    if key not in clusters:
        raise GcpLaneSetupError(f"the {key} cluster is not sealed: apply infra/gcp with rounds "
                                f"{list(ALL_CLUSTER_ROUNDS)} first")
    return clusters[key]


# --- Passwords, digests and objects --------------------------------------------------------------


def new_role_password() -> str:
    """A role password `password.enforce_complexity=on` accepts (FINDINGS 16): upper, lower, a
    digit and a symbol, 32 characters, nothing a shell or a JDBC property would quote."""

    alphabet = "".join(_PASSWORD_CLASSES)
    while True:
        candidate = "".join(secrets.choice(alphabet) for _ in range(32))
        if all(any(char in group for char in candidate) for group in _PASSWORD_CLASSES):
            return candidate


def kept_role_password(path: Path, *, create: bool = True) -> str:
    """A role password made once and kept at `path`, readable by this user alone, as the admin
    password is (`gcp_lifecycle._private`). Only a new source profile permits creation."""

    try:
        value = path.read_text(encoding="utf-8").strip()
    except FileNotFoundError:
        if not create:
            raise GcpLaneSetupError(_MISSING_REPLICATION_PASSWORD) from None
        value = new_role_password()
        _private(path, value)
    if not value:
        raise GcpLaneSetupError(_MISSING_REPLICATION_PASSWORD)
    return value


def sha256_of(data: bytes) -> str:
    return hashlib.sha256(data).hexdigest()


def fetch_jdbc_jar(
    fetch: Callable[[str], bytes] | None = None, *, mirrors: tuple[str, ...] = MAVEN_MIRRORS,
) -> tuple[bytes, str]:
    """The pinned PostgreSQL JDBC driver from the first Maven mirror that answers, verified
    against the checksum that mirror publishes beside it (``.sha256``, else ``.sha1``). Returns
    (bytes, sha256). A mirror that refuses or cannot be reached is skipped; a mirror whose jar
    fails its own checksum is a refusal, never skipped."""

    read = fetch or _read_url
    unreachable: list[str] = []
    for mirror in mirrors:
        url = mirror + JDBC_JAR_PATH
        try:
            jar = read(url)
        except Exception as error:  # noqa: BLE001 - the next mirror may answer
            unreachable.append(f"{url}: {error}")
            continue
        digest = sha256_of(jar)
        try:
            published = read(f"{url}.sha256").decode("ascii").split()[0].lower()
            matches = published == digest
        except Exception:  # noqa: BLE001 - Google's mirror publishes sha1 alone
            published = read(f"{url}.sha1").decode("ascii").split()[0].lower()
            matches = published == hashlib.sha1(jar).hexdigest()  # noqa: S324 - Maven's checksum
        if not matches:
            raise GcpLaneSetupError(f"the JDBC driver {JDBC_JAR_VERSION} from {mirror} did not "
                                    "match the checksum it publishes for it")
        return jar, digest
    raise GcpLaneSetupError(
        f"no Maven mirror served the JDBC driver {JDBC_JAR_VERSION}: " + "; ".join(unreachable)
        + ". Check this machine's egress to repo1.maven.org or storage.googleapis.com.")


def _read_url(url: str) -> bytes:
    with urllib.request.urlopen(url, timeout=120) as answer:  # noqa: S310 - a pinned https URL
        return bytes(answer.read())


def ensure_object(
    api: GcpClient, bucket: str, name: str, data: bytes, *, content_type: str,
    echo: Callable[[str], None],
) -> str:
    """The object with these bytes in the bucket, uploaded unless an object of that name and size
    is already there. Returns its ``gs://`` URL."""

    current = api.get_object(bucket, name)
    if current is None or str(current.get("size")) != str(len(data)):
        echo(f"UPLOAD gs://{bucket}/{name} ({len(data)} bytes)")
        api.upload_object(bucket, name, data, content_type=content_type)
    return f"gs://{bucket}/{name}"


# --- SQL on the clusters -------------------------------------------------------------------------


async def _admin(
    manifest: DemoManifest, key: str, password: str,
    statements: list[tuple[Any, tuple[Any, ...] | None]], *, database: str | None = None,
) -> list[tuple[Any, ...]]:
    """Run `statements` on one cluster as its admin, autocommitted; the last one's rows."""

    material = alloydb_material(manifest, key, password,
                                database=database or manifest.databricks.database)
    connection = await lifecycle._connect(material, autocommit=True)
    rows: list[tuple[Any, ...]] = []
    async with connection:
        async with connection.cursor() as cursor:
            for statement, parameters in statements:
                await cursor.execute(statement, parameters)
                rows = list(await cursor.fetchall()) if cursor.description else []
    return rows


async def _ensure_database(manifest: DemoManifest, key: str, password: str) -> None:
    database = manifest.databricks.database
    rows = await _admin(manifest, key, password,
                        [("SELECT 1 FROM pg_database WHERE datname = %s", (database,))],
                        database="postgres")
    if not rows:
        await _admin(manifest, key, password,
                     [(sql.SQL("CREATE DATABASE {}").format(sql.Identifier(database)), None)],
                     database="postgres")


async def seed_lane_clusters(manifest: DemoManifest, password: str) -> None:
    """The installation's database and the identical base schema on r4 and r6, as the installer
    seeded them on r2 and r3 (`gcp_lifecycle.seed`)."""

    await asyncio.gather(*(_ensure_database(manifest, key, password) for key in LANE_ROUNDS))
    materials = [alloydb_material(manifest, key, password, database=manifest.databricks.database)
                 for key in LANE_ROUNDS]
    await asyncio.gather(*(lifecycle._apply_schema(material) for material in materials))


# --- Round 4 ------------------------------------------------------------------------------------


def cluster_batch_arguments(
    *, source_location: str, version: int, table_id: str, cluster: AlloyDbEnvironmentSeal,
    database: str, project_id: str,
) -> list[str]:
    """The Round 4 job's arguments for one sealed cluster (`gcp_spark.round4_batch_arguments`, the
    list the App builds at the bell too, so the proof runs what the bout runs)."""

    if not cluster.public_ip:
        raise GcpLaneSetupError("the r4 instance has no public address for the batch to reach")
    return round4_batch_arguments(
        source_location=source_location, version=version, table_id=table_id,
        host=cluster.public_ip, port=cluster.port, database=database, user=cluster.admin_login,
        # Pass the Secret Manager ID, never the password.
        password_secret=password_secret_version(project_id, cluster.password_secret))


def refuse_unreadable_source(profile: str, warehouse_id: str, table: str) -> None:
    """Refuse Round 4's source while it carries a reader feature the batch's open-source Delta
    reader can't read (`gcp_lifecycle.OPEN_DELTA_UNREADABLE_FEATURES`), read from the table's own
    Delta log before any batch is submitted. Run 7 of the first install (2026-11-10) learned it
    from a failed cold batch and its two-minute wait."""

    carried = unreadable_features(profile, warehouse_id, table)
    if carried:
        raise GcpLaneSetupError(
            f"Round 4's source {table} carries the Delta reader feature(s) {', '.join(carried)}, "
            "which the Spark batch's open-source Delta reader can't read, so no batch was "
            "submitted. Run the same command again: the installer repairs Round 4's source before "
            "it gets here (gcp_lifecycle.repair_round4_source).")


def prove_batch(
    job: SparkBatchJob, batch: str, body: Mapping[str, Any], label: str, *,
    echo: Callable[[str], None], sleep: Callable[[float], None] = time.sleep,
    clock: Callable[[], float] = time.monotonic,
    already_written: Callable[[], bool] | None = None,
) -> None:
    """One cold batch to its end, unless an earlier attempt committed the write already."""

    job.park()
    # An interrupted run's batch could have committed while the park waited for it to end.
    if already_written is not None and already_written():
        echo(f"REUSE {label}'s existing Delta commit; checking the history")
        return
    try:
        job.start(batch, body)
        started = clock()
        echo(f"PROVE {label}: batch {batch} submitted cold")
        while True:
            run = job.run(batch)
            if run.ended:
                break
            if clock() - started >= PROOF_BOUND_SECONDS:
                raise GcpLaneSetupError(f"{label}'s proof batch was still {run.state} after "
                                        f"{PROOF_BOUND_SECONDS:.0f}s")
            sleep(PROOF_POLL_SECONDS)
    except BaseException as failure:
        # A lost submit response or a failed poll doesn't stop a billable batch.
        try:
            job.park()
        except Exception as cleanup:
            warning = f"WARNING Could not confirm proof batch {batch} stopped: {cleanup}"
            failure.add_note(warning)
            with suppress(Exception):
                echo(warning)
        raise
    if run.state != "SUCCEEDED":
        reason = f": {run.message}" if run.message else ""
        raise GcpLaneSetupError(f"{label}'s proof batch {batch} ended {run.state}{reason}")
    echo(f"OK    {label}: batch {batch} SUCCEEDED in {clock() - started:.0f}s")


def ensure_round4_lane(
    api: GcpClient, manifest: DemoManifest, outputs: Mapping[str, Any], workspace: Any, *,
    warehouse_id: str, password: str, echo: Callable[[str], None],
    jdbc: Callable[[], tuple[bytes, str]] = fetch_jdbc_jar,
) -> GcpSparkLaneSeal:
    """Round 4's AlloyDB lane, proven by one cold batch that carries the baseline row into r4."""

    gcp = _gcp(manifest)
    if manifest.round4 is None:
        raise GcpLaneSetupError("Round 4's AlloyDB lane needs Round 4's Lakebase seal first")
    cluster = _lane_cluster(manifest, "r4")
    prefixes = _output(outputs, "bucket_prefixes")

    async def targets() -> None:
        connection = await lifecycle._connect(alloydb_material(
            manifest, "r4", password, database=manifest.databricks.database), autocommit=True)
        async with connection:
            async with connection.cursor() as cursor:
                await ensure_writer_target(cursor, database=manifest.databricks.database,
                                           password=new_role_password())

    echo("CREATE/VERIFY Round 4's writer role, ledger and view on r4")
    asyncio.run(targets())
    table = workspace.tables.get(manifest.round4.source_table_full_name)
    location = str(getattr(table, "storage_location", "") or "")
    if not location.startswith(f"gs://{gcp.bucket}/"):
        raise GcpLaneSetupError(f"Round 4's source isn't in the installation's bucket: {location}")
    table_id = str(getattr(table, "table_id", "") or "")
    if not re.fullmatch(r"[A-Za-z0-9-]{1,64}", table_id):
        raise GcpLaneSetupError("Round 4's source has no Delta table ID")
    refuse_unreadable_source(manifest.databricks.profile, warehouse_id,
                             manifest.round4.source_table_full_name)
    head = int(lifecycle._sql_rows(lifecycle._sql_statement(
        manifest.databricks.profile, warehouse_id,
        f"DESCRIBE HISTORY {manifest.round4.source_table_full_name} LIMIT 1"))[0]["version"])

    job_bytes = ROUND4_JOB.read_bytes()
    job_file = ensure_object(api, gcp.bucket, f"{prefixes['spark_jobs']}/{ROUND4_JOB.name}",
                             job_bytes, content_type="text/x-python", echo=echo)
    jar_bytes, jar_digest = jdbc()
    jdbc_jar = ensure_object(api, gcp.bucket,
                             f"{prefixes['spark_jars']}/postgresql-{JDBC_JAR_VERSION}.jar",
                             jar_bytes, content_type="application/java-archive", echo=echo)
    subnet = f"projects/{gcp.project_id}/regions/{gcp.region}/subnetworks/{gcp.subnet}"
    job = SparkBatchJob(api, gcp.region, run_id=manifest.run_id, round_key="r4")
    body = batch_body(
        job_file=job_file,
        args=cluster_batch_arguments(source_location=location, version=head, table_id=table_id,
                                     cluster=cluster, database=manifest.databricks.database,
                                     project_id=gcp.project_id),
        service_account=gcp.spark_service_account, subnet=subnet,
        labels=job.labels("round4-proof"), jar_files=[jdbc_jar])
    prove_batch(job, batch_id("adr4-proof", f"{datetime.now(UTC):%Y%m%d-%H%M%S}"), body,
                "Round 4's Spark batch", echo=echo)
    rows = asyncio.run(_admin(manifest, "r4", password, [(sql.SQL(
        "SELECT delta_commit_version, delta_table_id FROM {} WHERE entity_id = %s").format(
        sql.Identifier(ROUND4_SCHEMA, ROUND4_LEDGER_TABLE)),
        (lifecycle.ROUND4_BASELINE_ENTITY_ID,))]))
    if not rows or int(rows[0][0]) != head or str(rows[0][1]) != table_id:
        raise GcpLaneSetupError("Round 4's proof batch didn't carry the baseline row into r4")
    return GcpSparkLaneSeal(job_file=job_file, job_file_sha256=sha256_of(job_bytes),
                            jdbc_jar=jdbc_jar, jdbc_jar_sha256=jar_digest,
                            spark_service_account=gcp.spark_service_account, subnet=subnet)


# --- Round 6 ------------------------------------------------------------------------------------


def sealed_history_location(manifest: DemoManifest, outputs: Mapping[str, Any]) -> str:
    """Where the merge batch writes Round 6's AlloyDB history, a path the `r6_history` external
    location covers. The App recomputes it from the bucket alone (`gcp_spark.history_location`),
    so the bucket's prefix must be the one that function assumes; a renamed prefix stops here."""

    gcp = _gcp(manifest)
    location = history_location(gcp.bucket)
    prefix = str(_output(outputs, "bucket_prefixes")["r6_history"]).strip("/")
    if not location.startswith(f"gs://{gcp.bucket}/{prefix}/"):
        raise GcpLaneSetupError(f"infra/gcp's r6_history prefix is {prefix!r}, which "
                                "gcp_spark.history_location does not expect")
    return location


def history_table_full_name(manifest: DemoManifest) -> str:
    """Round 6's AlloyDB history, registered in Unity Catalog beside Lakebase's destination."""

    if manifest.round6 is None:
        raise GcpLaneSetupError("Round 6's Lakebase destination is not sealed")
    return (f"{manifest.round6.destination_catalog}.{manifest.round6.destination_schema}."
            f"{ROUND6_HISTORY_TABLE}")


def ensure_datastream_agent_roles(
    api: GcpClient, bucket: str, *, echo: Callable[[str], None]
) -> str:
    """Datastream's service agent with its bucket roles. The agent exists only once the API has
    been used in the project, so this runs after the first profile; a role already granted is
    left alone. Returns the agent's email."""

    agent = DATASTREAM_AGENT.format(number=api.project_number())
    member = f"serviceAccount:{agent}"
    policy = api.bucket_iam_policy(bucket)
    bindings = [dict(item) for item in policy.get("bindings") or []]
    changed = False
    for role in DATASTREAM_AGENT_ROLES:
        binding = next((item for item in bindings
                        if item.get("role") == role and not item.get("condition")), None)
        if binding is None:
            bindings.append({"role": role, "members": [member]})
            changed = True
        elif member not in (binding.get("members") or []):
            binding["members"] = [*binding.get("members", []), member]
            changed = True
    if changed:
        echo(f"GRANT Datastream's service agent its roles on gs://{bucket}")
        api.set_bucket_iam_policy(bucket, {**policy, "bindings": bindings, "version": 3})
    return agent


def _failed_validations(api: GcpClient, service: str, operation: Mapping[str, Any]) -> str:
    """The validations an operation that did not succeed names as FAILED, with their message
    codes, from one more read of it by its name; empty when it names none or cannot be read.

    Datastream's error for a source profile it could not verify said only "Unknown Error." on
    2026-12-09; the operation's ``metadata.validationResult`` said why."""

    try:
        polled = api.request("GET", f"{service}/{operation.get('name')}")
        body = polled.body if polled.status == 200 and isinstance(polled.body, dict) else {}
        result = (body.get("metadata") or {}).get("validationResult") or {}
        failed: list[str] = []
        for validation in result.get("validations") or []:
            if validation.get("state") != "FAILED":
                continue
            codes = [str(message["code"]) for message in validation.get("message") or []
                     if message.get("code")]
            name = str(validation.get("code") or "UNKNOWN")
            failed.append(f"{name} ({', '.join(codes)})" if codes else name)
    except Exception:  # noqa: BLE001 - best effort: the operation's own error stands without it
        return ""
    if not failed:
        return ""
    return f"; failed validations: {', '.join(failed)}"[:_VALIDATIONS_TEXT_LIMIT]


def _wait(api: GcpClient, service: str, operation: Mapping[str, Any], what: str) -> Any:
    state, detail = api.wait_operation(service, operation, bound_seconds=OPERATION_BOUND_SECONDS)
    if state != "Succeeded":
        failed = _failed_validations(api, service, operation)
        raise GcpLaneSetupError(f"{what} did not finish: {state}: {detail}{failed}")
    return detail


def _create_connection_profile(
    api: GcpClient, region: str, profile: str, body: Mapping[str, Any], *,
    echo: Callable[[str], None],
) -> None:
    echo(f"CREATE Datastream connection profile {profile}")
    _wait(api, DATASTREAM, api.create_connection_profile(region, profile, body),
          f"connection profile {profile}")


def ensure_connection_profile(
    api: GcpClient, region: str, profile: str,
    body: Mapping[str, Any] | Callable[[], Mapping[str, Any]], *,
    echo: Callable[[str], None],
) -> str:
    """The profile's resource name, created (and validated by Datastream) unless it exists. A
    `body` that is a function is called only to create the profile, so a run that finds the
    source profile reads no certificate and asks AlloyDB for no root CA."""

    if api.get_connection_profile(region, profile) is None:
        built = body() if callable(body) else body
        _create_connection_profile(api, region, profile, built, echo=echo)
    return api.connection_profile_path(region, profile)


def ensure_stream(
    api: GcpClient, region: str, stream: str, body: Mapping[str, Any], *,
    echo: Callable[[str], None],
) -> str:
    """The stream, created unless it exists, its create operation waited for (FINDINGS 19);
    returns its state."""

    if api.get_stream(region, stream) is None:
        echo(f"CREATE Datastream stream {stream} (its validations run now)")
        _wait(api, DATASTREAM, api.create_stream(region, stream, body), f"stream {stream}")
    state = stream_state(api, region, stream)
    if state is None:
        raise GcpLaneSetupError(f"the stream {stream} was created but cannot be read")
    return state


def _settle_start(api: GcpClient, region: str, stream: str, state: str) -> str:
    if state == "STARTING":
        return wait_stream_state(api, region, stream, (STREAM_RUNNING, STREAM_PAUSED),
                                 bound_seconds=PROOF_START_RECOVERY_SECONDS)
    return state


def _owned_stream(
    api: GcpClient, manifest: DemoManifest, stream: str,
) -> dict[str, Any] | None:
    """A derived name is only a candidate. Require the creation labels and full live path."""

    gcp = _gcp(manifest)
    refusal = f"Cannot verify ownership of Datastream stream {stream}"
    if api.project != gcp.project_id or not manifest.run_id.strip() or not manifest.owner.strip():
        raise GcpLaneSetupError(refusal)
    current = api.get_stream(gcp.region, stream)
    if current is None:
        return None
    if not isinstance(current, Mapping) or "error" in current:
        raise GcpLaneSetupError(refusal)
    name = current.get("name")
    # Datastream may return the project's number instead of its ID.
    if isinstance(name, str) and (alias := re.match(r"projects/([0-9]+)/", name)):
        if alias[1] != api.project_number():
            raise GcpLaneSetupError(refusal)
        name = f"projects/{gcp.project_id}/{name[alias.end():]}"
    labels = current.get("labels")
    expected = gcp.labels(manifest.run_id, manifest.owner, manifest.expires_at)
    if (name != api.stream_path(gcp.region, stream) or not isinstance(labels, Mapping)
            or labels.get("anti-demo-round") != "r6"
            or any(labels.get(key) != expected[key] for key in (
                "anti-demo-run-id", "owner", "managed-by"))):
        raise GcpLaneSetupError(refusal)
    return current


def _pause_proof_stream(
    api: GcpClient, manifest: DemoManifest, stream: str, *,
    allow_unstarted: bool, echo: Callable[[str], None],
) -> None:
    region = _gcp(manifest).region
    current = _owned_stream(api, manifest, stream)
    if allow_unstarted and (current is None or current.get("state") == STREAM_NOT_STARTED):
        return
    state = str((current or {}).get("state") or "")
    if state == "STARTING":
        state = _settle_start(api, region, stream, state)
        if (_owned_stream(api, manifest, stream) or {}).get("state") != state:
            raise GcpLaneSetupError(f"the state of stream {stream} changed before pause")
    if state in STREAM_ACTIVE_STATES:
        set_stream_state(api, region, stream, STREAM_PAUSED)
        if (_owned_stream(api, manifest, stream) or {}).get("state") != STREAM_PAUSED:
            raise GcpLaneSetupError(f"the stream {stream} is not confirmed PAUSED")
        with suppress(Exception):
            echo(f"PAUSED Datastream stream {stream} between bouts")
    elif state != STREAM_PAUSED:
        raise GcpLaneSetupError(f"the stream {stream} is {state or 'UNKNOWN'}, not PAUSED")


def park_inherited_round6(
    api: GcpClient, manifest: DemoManifest, *, echo: Callable[[str], None] = print,
) -> None:
    """Stop an interrupted proof before even the seed or Round 4 can fail on the next run.

    A sealed cluster gives the candidate name, and a sealed lane belongs to the App.
    """

    gcp = _gcp(manifest)
    if gcp.round6 is not None or "r6" not in gcp.clusters:
        return
    stream = f"{gcp.clusters['r6'].cluster}-stream"
    _pause_proof_stream(api, manifest, stream, allow_unstarted=True, echo=echo)


@contextmanager
def _park_after_proof(
    api: GcpClient, manifest: DemoManifest, stream: str, *, echo: Callable[[str], None],
) -> Iterator[Callable[[], None]]:
    """Track this attempt's START as well as a stream inherited running from an earlier one."""

    region = _gcp(manifest).region
    _owned_stream(api, manifest, stream)  # refuse a collision before touching even the source
    pending_start = False

    def start() -> None:
        nonlocal pending_start
        echo(f"START Datastream stream {stream} (a first start took 138 s in Phase 0)")
        current = _owned_stream(api, manifest, stream)
        if not current or current.get("state") not in (STREAM_PAUSED, STREAM_NOT_STARTED):
            raise GcpLaneSetupError(f"the state of stream {stream} changed before START")
        pending_start = True
        set_stream_state(api, region, stream, STREAM_RUNNING)
        pending_start = False  # the start was observed RUNNING

    failure: BaseException | None = None
    try:
        yield start
    except BaseException as error:
        failure = error
        raise
    finally:
        try:
            if pending_start:
                # A lost response doesn't cancel the request. NOT_STARTED or PAUSED can still
                # be the pre-request state, and a pause during STARTING can be refused.
                with suppress(Exception):
                    echo(f"CHECK Datastream stream {stream}: waiting for an unconfirmed START")
                wait_stream_state(api, region, stream, (STREAM_RUNNING,),
                                  bound_seconds=PROOF_START_RECOVERY_SECONDS)
                pending_start = False
            _pause_proof_stream(api, manifest, stream, allow_unstarted=failure is not None,
                                echo=echo)
        except Exception as cleanup:
            reason = " after an unconfirmed START" if pending_start else ""
            warning = (f"WARNING Could not confirm Datastream stream {stream} is PAUSED{reason}: "
                       f"{cleanup}. Check the stream; it may still be running.")
            # The CLI prints only the original exception's message, not its notes.
            with suppress(Exception):
                echo(warning)
            if failure is None:
                raise
            failure.add_note(warning)


class _BackfillRecord(BaseModel):
    """Persist the cutoff before START, the file before parking, and intent before submit."""

    model_config = ConfigDict(extra="forbid", frozen=True, strict=True)
    scope: dict[str, str]
    since: AwareDatetime
    avro: tuple[str, str] | None = None  # object name, immutable GCS generation
    merge_requested: bool = False

    def save(self, path: Path | None) -> None:
        if path is not None:
            _private(path, self.model_dump_json(indent=2) + "\n")

    @classmethod
    def read(cls, path: Path | None) -> _BackfillRecord | None:
        if path is None:
            return None
        try:
            return cls.model_validate_json(path.read_bytes())
        except FileNotFoundError:
            return None
        except ValueError:
            raise GcpLaneSetupError(f"invalid Round 6 backfill record: {path.name}") from None


def _avro_generation(api: GcpClient, bucket: str, item: Mapping[str, Any]) -> str:
    """Read the generation omitted by list_objects and guard against a replacement."""

    name = item["name"]
    # Spark accepts globs and normalizes paths. Its single input must be a literal file.
    if re.search(r"[\\*?{}\[\]#%]", name) or any(p in ("", ".", "..") for p in name.split("/")):
        raise GcpLaneSetupError("Round 6's Avro file is not a literal Spark path")
    current = api.get_object(bucket, name) or {}
    generation = str(current.get("generation") or "")
    if (current.get("name") != name or current.get("timeCreated") != item["timeCreated"]
            or str(current.get("size")) != str(item.get("size"))
            or not re.fullmatch(r"[1-9][0-9]*", str(current.get("size")))
            or not re.fullmatch(r"[1-9][0-9]*", generation)):
        raise GcpLaneSetupError("Round 6's Avro file is missing, changed or incomplete")
    return generation


def _round6_backfill(
    api: GcpClient, manifest: DemoManifest, stream: str, state: str, output_prefix: str,
    since: datetime, *, record_file: Path | None, start: Callable[[], None],
    echo: Callable[[str], None],
) -> tuple[_BackfillRecord, dict[str, Any], str]:
    """Only this run's backfill can be replayed. A paused stream by itself proves nothing."""

    bucket, prefix = gs_split(output_prefix)
    region = _gcp(manifest).region
    state = _settle_start(api, region, stream, state)
    if state not in (STREAM_NOT_STARTED, STREAM_PAUSED, STREAM_RUNNING):
        raise GcpLaneSetupError(f"cannot prove Round 6: stream {stream} is {state or 'UNKNOWN'}")

    current = _owned_stream(api, manifest, stream) or {}
    if current.get("state") != state:
        raise GcpLaneSetupError(f"the state of stream {stream} changed before proof")
    try:
        created = datetime.fromisoformat(str(current.get("createTime")))
    except ValueError:
        raise GcpLaneSetupError(f"cannot identify the creation time of stream {stream}") from None
    if created.tzinfo is None or since.tzinfo is None:
        raise GcpLaneSetupError("Round 6 needs timezone-aware stream and proof times")
    since = max(created, since)
    scope = {"run_id": manifest.run_id, "region": region, "stream": stream,
             "created": current["createTime"], "output_prefix": output_prefix}
    record = _BackfillRecord.read(record_file)
    if record is not None and (record.scope != scope or not created <= record.since <= since
                               or (record.merge_requested and not record.avro)):
        raise GcpLaneSetupError("Round 6's backfill record does not match this stream and run")
    first = None
    if record is None or state == STREAM_NOT_STARTED:
        # A file already there can't be this START's, even with clock skew. On a genuinely
        # new stream ignore older leftovers: the batch will be pinned to the new file alone.
        existing = avro_objects(api, bucket, prefix)
        if existing and state != STREAM_NOT_STARTED:
            raise GcpLaneSetupError("cannot prove the existing Round 6 backfill belongs to this "
                                    f"start; restore the original {ROUND6_BACKFILL_RECORD}")
        if new_objects(existing, since):
            raise GcpLaneSetupError("Round 6's Avro file predates START despite its timestamp")
    elif record.avro:
        # Once selected, the original file is unambiguous even if CDC later wrote other files.
        previous = [item for item in avro_objects(api, bucket, prefix)
                    if item["name"] == record.avro[0]]
        matches = new_objects(previous, record.since)
        if len(matches) != 1:
            raise GcpLaneSetupError("Round 6's recorded Avro file is missing or ambiguous")
        first = matches[0]
    else:
        # An interrupted START may have delivered the one file before we saw its response.
        try:
            first = first_avro_object(api, bucket, prefix, record.since, require_single=True)
        except DatastreamLaneError as error:
            raise GcpLaneSetupError(str(error)) from error
    if first is None or record is None:
        if record is not None and record.avro:
            raise GcpLaneSetupError("Round 6's recorded Avro file is missing")
        record = _BackfillRecord(scope=scope, since=since)
        record.save(record_file)
        if state != STREAM_RUNNING:
            start()
        echo("WAIT  the stream's first Avro file")
        try:
            first = wait_for_new_object(api, bucket, prefix, since, require_single=True)
        except DatastreamLaneError as error:
            raise GcpLaneSetupError(f"Round 6's stream: {error}") from error
        action = "OK   "
    else:
        action = "REUSE"
    deadline = record.since + timedelta(seconds=PROOF_BOUND_SECONDS)
    if not record.since <= datetime.fromisoformat(first["timeCreated"]) <= deadline:
        raise GcpLaneSetupError("Round 6's Avro file is outside its proof window")
    generation = _avro_generation(api, bucket, first)
    selected = (first["name"], generation)
    if record.avro is None:
        record = record.model_copy(update={"avro": selected})
        record.save(record_file)
    elif record.avro != selected:
        raise GcpLaneSetupError("Round 6's recorded Avro file has changed")
    echo(f"{action} Datastream Avro file {first['name']} from {first['timeCreated']}")
    return record, first, generation


def _register_round6_history(
    manifest: DemoManifest, warehouse_id: str, history: str, target: str,
) -> None:
    """A commit alone isn't proof. Register it and read the baseline, even on a retry."""

    profile = manifest.databricks.profile
    lifecycle._sql_statement(profile, warehouse_id, history_table_statement(history, target))
    quoted = ".".join(f"`{part}`" for part in history.split("."))
    order_id, sku, store, quantity, total, status, nonce = BASELINE_ROW
    rows = lifecycle._sql_rows(lifecycle._sql_statement(
        profile, warehouse_id,
        f"SELECT count(CASE WHEN order_id = '{order_id}' "
        f"AND proof_nonce = '{nonce}' AND sku = '{sku}' AND store = '{store}' "
        f"AND quantity = {quantity} AND total_cents = {total} AND status = '{status}' "
        f"THEN 1 END) AS n FROM {quoted} HAVING count(*) = 1"))
    if len(rows) != 1 or str(rows[0].get("n")) != "1":
        raise GcpLaneSetupError("Round 6's history must hold exactly one baseline order")
    app = manifest.round4.app_service_principal_client_id if manifest.round4 else ""
    if app:
        lifecycle._sql_statement(profile, warehouse_id,
                                 f"GRANT SELECT ON TABLE {quoted} TO `{app}`")


def ensure_round6_lane(
    api: GcpClient, manifest: DemoManifest, outputs: Mapping[str, Any], *,
    warehouse_id: str, password: str, echo: Callable[[str], None],
    replication_password: str | None = None,
    replication_password_file: Path | None = None,
    backfill_record: Path | None = None,
    certificate: Callable[[str, int], str] = server_certificate,
    verifies: Callable[[str, int, str], bool] = certificate_verifies,
    now: Callable[[], datetime] = lambda: datetime.now(UTC),
) -> GcpDatastreamLaneSeal:
    """Round 6's AlloyDB lane, proven by one start, one file and one merge that land the baseline
    order in the Delta history Unity Catalog reads; the stream is left paused.

    `install_lanes` supplies the generation's `replication_password_file`; direct callers can
    supply the same `replication_password` instead. Neither may generate a replacement while
    Datastream retains the original source profile. A `backfill_record` beside the password file
    (or explicitly supplied by a direct caller) is required to reuse an earlier file or commit."""

    gcp = _gcp(manifest)
    cluster = _lane_cluster(manifest, "r6")
    stream = f"{cluster.cluster}-stream"

    async def source(*, create_profile: bool) -> None:
        connection = await lifecycle._connect(alloydb_material(
            manifest, "r6", password, database=database), autocommit=True)
        async with connection:
            async with connection.cursor() as cursor:
                for statement in source_statements():
                    await cursor.execute(statement)
                await cursor.execute(sql.SQL(
                    "INSERT INTO {} (order_id, sku, store, quantity, total_cents, status, "
                    "proof_nonce) VALUES (%s, %s, %s, %s, %s, %s, %s) "
                    "ON CONFLICT (order_id) DO NOTHING").format(table), BASELINE_ROW)
                await cursor.execute(sql.SQL("DELETE FROM {} WHERE order_id <> %s").format(table),
                                     (ROUND6_BASELINE_ORDER_ID,))
                # ON CONFLICT doesn't repair an existing order with a different payload. A
                # previously committed history mustn't hide a source that is no longer exact.
                await cursor.execute(sql.SQL(
                    "SELECT 1 FROM {} HAVING count(*) <> 1 OR count(*) FILTER (WHERE "
                    "(order_id, sku, store, quantity, total_cents, status, proof_nonce) = "
                    "(%s, %s, %s, %s, %s, %s, %s)) <> 1").format(table), BASELINE_ROW)
                if await cursor.fetchone() is not None:
                    raise GcpLaneSetupError("Round 6's source is not at its exact baseline")
                # On reuse, slot() must authenticate with the saved password, not one we just
                # wrote over the role's. Datastream would still have the original.
                if create_profile:
                    await cursor.execute("SELECT 1 FROM pg_catalog.pg_roles WHERE rolname = %s",
                                         (ROUND6_REPLICATION_ROLE,))
                    verb = "ALTER" if await cursor.fetchone() else "CREATE"
                    await cursor.execute(sql.SQL(
                        f"{verb} ROLE {{}} LOGIN REPLICATION PASSWORD {{}}").format(
                        role, sql.Literal(replication_password)))
                await cursor.execute(sql.SQL("GRANT CONNECT ON DATABASE {} TO {}").format(
                    sql.Identifier(database), role))
                await cursor.execute(sql.SQL("GRANT USAGE ON SCHEMA {} TO {}").format(
                    sql.Identifier(ROUND6_SCHEMA), role))
                await cursor.execute(sql.SQL("GRANT SELECT ON {} TO {}").format(table, role))
                await cursor.execute("SELECT 1 FROM pg_catalog.pg_publication WHERE pubname = %s",
                                     (ROUND6_PUBLICATION,))
                if await cursor.fetchone() is None:
                    await cursor.execute(sql.SQL("CREATE PUBLICATION {} FOR TABLE {}").format(
                        sql.Identifier(ROUND6_PUBLICATION), table))

    async def slot() -> None:
        # The replication role makes its own slot: AlloyDB's postgres may not (FINDINGS 16).
        material = alloydb_material(manifest, "r6", replication_password, database=database)
        material = material.__class__(**{**material.__dict__, "user": ROUND6_REPLICATION_ROLE})
        connection = await lifecycle._connect(material, autocommit=True)
        async with connection:
            async with connection.cursor() as cursor:
                await cursor.execute(
                    "SELECT 1 FROM pg_catalog.pg_replication_slots WHERE slot_name = %s",
                    (ROUND6_SLOT,))
                if await cursor.fetchone() is None:
                    await cursor.execute(
                        "SELECT pg_create_logical_replication_slot(%s, 'pgoutput')",
                        (ROUND6_SLOT,))

    def source_body() -> dict[str, Any]:
        # The CA is chosen only to create the profile: a run that finds it reads nothing new.
        echo(f"READ  the r6 instance's certificate from {host}:{cluster.port}")
        pem, which = server_verification_ca(
            host, cluster.port, presented=certificate, verifies=verifies,
            roots=lambda: api.cluster_root_certificates(gcp.region, cluster.cluster,
                                                        cluster.instance))
        echo(f"OK    Datastream's CA for the r6 instance: {which}")
        return source_profile_body(
            display_name=f"Lakebase Anti-Demo {manifest.run_id} r6 AlloyDB", host=host,
            port=cluster.port, username=ROUND6_REPLICATION_ROLE, password=replication_password,
            database=database, ca_certificate=pem, labels=labels)

    with _park_after_proof(api, manifest, stream, echo=echo) as start:
        if manifest.round6 is None:
            raise GcpLaneSetupError("Round 6's AlloyDB lane needs Round 6's Lakebase seal first")
        if not cluster.public_ip:
            raise GcpLaneSetupError("the r6 instance has no public address for Datastream to reach")
        host = cluster.public_ip
        database = manifest.databricks.database
        table = sql.Identifier(ROUND6_SCHEMA, ROUND6_TABLE)
        role = sql.Identifier(ROUND6_REPLICATION_ROLE)
        labels = gcp.labels(manifest.run_id, manifest.owner, manifest.expires_at)
        labels = {**labels, "anti-demo-round": "r6"}
        source_profile = f"{cluster.cluster}-source"
        destination_profile = f"{cluster.cluster}-bucket"
        prefixes = _output(outputs, "bucket_prefixes")
        root_path = f"/{str(prefixes['datastream']).strip('/')}"
        target = sealed_history_location(manifest, outputs)
        history = history_table_full_name(manifest)
        create_profile = api.get_connection_profile(gcp.region, source_profile) is None
        if replication_password_file is not None:
            if replication_password is not None:
                raise ValueError("supply the replication password or its file, not both")
            if backfill_record is None:
                backfill_record = replication_password_file.with_name(ROUND6_BACKFILL_RECORD)
            replication_password = kept_role_password(replication_password_file,
                                                      create=create_profile)
        elif replication_password is None and create_profile:
            replication_password = new_role_password()
        if not replication_password or not replication_password.strip():
            raise GcpLaneSetupError(_MISSING_REPLICATION_PASSWORD)
        echo("CREATE/VERIFY Round 6's source, at its baseline, its replication role, publication "
             "and slot on r6")
        asyncio.run(source(create_profile=create_profile))
        asyncio.run(slot())

        # The same lookup decides both writes. If a profile appeared after we chose a new
        # password, its create must fail rather than silently adopting a different login.
        if create_profile:
            _create_connection_profile(api, gcp.region, source_profile, source_body(), echo=echo)
        source_name = api.connection_profile_path(gcp.region, source_profile)
        # Datastream's agent exists once the API has been used; the first profile does that.
        ensure_datastream_agent_roles(api, gcp.bucket, echo=echo)
        destination_name = ensure_connection_profile(
            api, gcp.region, destination_profile, destination_profile_body(
                display_name=f"Lakebase Anti-Demo {manifest.run_id} bucket", bucket=gcp.bucket,
                root_path=root_path, labels=labels), echo=echo)
        state = ensure_stream(api, gcp.region, stream, stream_body(
            display_name=f"Lakebase Anti-Demo {manifest.run_id} Round 6",
            source_profile=source_name, destination_profile=destination_name,
            schema=ROUND6_SCHEMA, table=ROUND6_TABLE, publication=ROUND6_PUBLICATION,
            replication_slot=ROUND6_SLOT, path=STREAM_PATH, labels=labels), echo=echo)
        output_prefix = f"gs://{gcp.bucket}{root_path}{STREAM_PATH}/"
        merge_bytes = ROUND6_JOB.read_bytes()
        merge_file = ensure_object(api, gcp.bucket, f"{prefixes['spark_jobs']}/{ROUND6_JOB.name}",
                                   merge_bytes, content_type="text/x-python", echo=echo)

        started = now()
        record, avro, generation = _round6_backfill(
            api, manifest, stream, state, output_prefix, started,
            record_file=backfill_record, start=start, echo=echo)
        subnet = f"projects/{gcp.project_id}/regions/{gcp.region}/subnetworks/{gcp.subnet}"
        job = SparkBatchJob(api, gcp.region, run_id=manifest.run_id, round_key="r6")
        # Hadoop listFiles accepts a file as well as a directory. A timestamp on a directory
        # would admit old inputs through Spark's skew margin or a later metadata update.
        source_file = f"gs://{gcp.bucket}/{avro['name']}"
        body = batch_body(
            job_file=merge_file,
            args=round6_merge_arguments(source=source_file, target=target,
                                        since=record.since.isoformat(), run_seconds=0),
            service_account=gcp.spark_service_account, subnet=subnet,
            labels=job.labels("round6-proof"))

        def committed() -> bool:
            # This run's first and only pre-seal write is a single Delta transaction. Data
            # files alone can be orphans; version zero survives a stop before UC registration.
            bucket, prefix = gs_split(target)
            first_commit = f"{prefix}/_delta_log/00000000000000000000.json"
            commit = api.get_object(bucket, first_commit)
            if commit is None:
                return False
            if (commit.get("name") != first_commit
                    or not new_objects([commit], datetime.fromisoformat(avro["timeCreated"]))
                    or not re.fullmatch(r"[1-9][0-9]*", str(commit.get("size")))):
                raise GcpLaneSetupError("Round 6's Delta commit is stale or incomplete")
            return True

        def already_written() -> bool:
            if _avro_generation(api, gcp.bucket, avro) != generation:
                raise GcpLaneSetupError("Round 6's Avro file changed during batch park")
            if committed():
                if not record.merge_requested:
                    raise GcpLaneSetupError("Round 6's Delta commit has no recorded proof submit")
                return True
            # Only after the park has ruled out a pre-existing commit can a retry adopt one.
            record.model_copy(update={"merge_requested": True}).save(backfill_record)
            return False

        prove_batch(job, batch_id("adr6-proof", f"{started:%Y%m%d-%H%M%S}"), body,
                    "Round 6's merge batch", echo=echo, already_written=already_written)
        if _avro_generation(api, gcp.bucket, avro) != generation or not committed():
            raise GcpLaneSetupError("Round 6's input changed or its Delta commit is missing")
        _register_round6_history(manifest, warehouse_id, history, target)
    return GcpDatastreamLaneSeal(
        stream=stream, source_profile=source_profile, destination_profile=destination_profile,
        publication=ROUND6_PUBLICATION, replication_slot=ROUND6_SLOT, output_prefix=output_prefix,
        history_table=history, merge_job_file=merge_file,
        merge_job_file_sha256=sha256_of(merge_bytes))


# --- The coordinator's one call ------------------------------------------------------------------


def install_lanes(
    setup: Any, manifest: DemoManifest, outputs: Mapping[str, Any],
    echo: Callable[[str], None] = lambda line: print(line, flush=True), *,
    api: GcpClient | None = None, workspace: Any | None = None,
) -> DemoManifest:
    """Rounds 4 and 6's AlloyDB lanes on a READY installation whose second apply has stood the r4
    and r6 clusters: reseal the clusters, seed them, build and prove each lane, and seal it.
    Each lane is skipped once its seal is in the manifest."""

    if api is None:
        api = gcp_client(setup.inputs)
    park_inherited_round6(api, manifest, echo=echo)
    if workspace is None:
        from databricks.sdk import WorkspaceClient

        workspace = WorkspaceClient(profile=setup.inputs.databricks_profile)
    password = setup.generation.admin_password.read_text(encoding="utf-8").strip()
    warehouse_id = setup.inputs.warehouse_id
    if not warehouse_id:
        raise GcpSetupError("DATABRICKS_WAREHOUSE_ID is required for Rounds 4 and 6")
    gcp = _gcp(manifest)
    if any(key not in gcp.clusters for key in LANE_ROUNDS):
        manifest = reseal_clusters(manifest, outputs)
        if "r6" not in gcp.clusters:
            park_inherited_round6(api, manifest, echo=echo)
        save_manifest(manifest, setup.generation.manifest)

    def persist(key: str, lane: GcpSparkLaneSeal | GcpDatastreamLaneSeal) -> None:
        # save_manifest validates and atomically replaces the on-disk snapshot. Don't let a
        # failed save make a retry with the same in-memory manifest skip the incomplete lane.
        updated = _gcp(manifest).model_copy(update={key: lane})
        save_manifest(manifest.model_copy(update={"gcp": updated}), setup.generation.manifest)
        manifest.gcp = updated

    echo("SEED  the base schema on the r4 and r6 clusters")
    asyncio.run(seed_lane_clusters(manifest, password))
    if _gcp(manifest).round4 is None:
        seal = ensure_round4_lane(api, manifest, outputs, workspace, warehouse_id=warehouse_id,
                                  password=password, echo=echo)
        persist("round4", seal)
        echo("SEALED Round 4's AlloyDB lane")
    if _gcp(manifest).round6 is None:
        seal6 = ensure_round6_lane(
            api, manifest, outputs, warehouse_id=warehouse_id, password=password, echo=echo,
            replication_password_file=setup.generation.root / ROUND6_REPLICATION_PASSWORD_FILE)
        persist("round6", seal6)
        echo("SEALED Round 6's AlloyDB lane")
    return manifest


def lanes_summary(manifest: DemoManifest) -> dict[str, Any]:
    """What the lanes sealed, for the installer's log and the tests."""

    gcp = _gcp(manifest)
    return {
        "round4": None if gcp.round4 is None else json.loads(gcp.round4.model_dump_json()),
        "round6": None if gcp.round6 is None else json.loads(gcp.round6.model_dump_json()),
    }


__all__ = [
    "ALL_CLUSTER_ROUNDS",
    "DATASTREAM_AGENT_ROLES",
    "JDBC_JAR_PATH",
    "JDBC_JAR_URL",
    "JDBC_JAR_VERSION",
    "MAVEN_MIRRORS",
    "LANE_ROUNDS",
    "ROUND6_BACKFILL_RECORD",
    "ROUND6_HISTORY_TABLE",
    "ROUND6_PUBLICATION",
    "ROUND6_REPLICATION_PASSWORD_FILE",
    "ROUND6_REPLICATION_ROLE",
    "ROUND6_SCHEMA",
    "ROUND6_SLOT",
    "ROUND6_TABLE",
    "STREAM_PATH",
    "GcpLaneSetupError",
    "cluster_batch_arguments",
    "ensure_connection_profile",
    "ensure_datastream_agent_roles",
    "ensure_object",
    "ensure_round4_lane",
    "ensure_round6_lane",
    "ensure_stream",
    "fetch_jdbc_jar",
    "history_table_full_name",
    "install_lanes",
    "kept_role_password",
    "lanes_summary",
    "lanes_terraform_vars",
    "new_role_password",
    "park_inherited_round6",
    "prove_batch",
    "refuse_unreadable_source",
    "reseal_clusters",
    "sealed_history_location",
    "seed_lane_clusters",
    "sha256_of",
]
