"""Rounds 4 and 6's Spark side: one Serverless for Apache Spark batch per bout, submitted at the
bell and cancelled by a park, and Round 4's lane on it.

The GCP counterpart of `server/azure_adf_job.py` and `server/round4_adf_lane.py`, behind the same
`Lane` verbs of `server/round4_race.py`, so the engine, the bell, the verifier and the evidence rule
are the AWS edition's. What differs is what Phase 0 measured (2026-11-09, FINDINGS 14, 15, 18, 22):

* **The bell is one ``batches.create``.** A batch reads one Delta version (``versionAsOf``), the
  one just after the version Prepare verified, as the Data Factory flow does; the source's
  location and the version ride as the job's arguments, so nothing is looked up on the clock. The
  location itself is read before the bell (`before_bell`), off the clock.
* **Cold every time.** Nothing stands between bouts: the job file and the JDBC driver live in the
  bucket, Delta rides as a Maven package (runtime 2.2 carries none on a batch's classpath), and
  the batch's cold start, package resolve and Delta read took about 100 s of a 140 s run. That is
  Google's time, and the clock includes it.
* **Parking is "cancel what is in flight and see it end."** A batch is found by the labels it was
  submitted with (the run and the round), never remembered, so a restarted process asks Dataproc
  what it would have remembered.
* **Any ended batch is the end of the lane's attempt, SUCCEEDED included.** A batch that finished
  without the row will never write it; the engine still reads once more after a failure, so a row
  that landed before the batch ended is verified as usual.
* **The route is the public address through Cloud NAT** and ``sslmode=require`` (design decision
  3), because Serverless Spark cannot reach the Private Services Access range.

Synchronous, like the Google client. The app calls it through ``asyncio.to_thread``.
"""

from __future__ import annotations

import asyncio
import logging
import re
import time
from collections.abc import Awaitable, Callable, Mapping, Sequence
from dataclasses import dataclass
from datetime import UTC, datetime
from typing import Any, Protocol

from .gcp_api import BATCH_ENDED_STATES, GcpClient
from .model_score import DeltaCommit
from .round4_race import COMPETITOR_LANE, Bell, Notify, Reader

LOGGER = logging.getLogger(__name__)

#: A batch still going, or about to.
ACTIVE_STATES = frozenset({"PENDING", "RUNNING", "CANCELLING"})
ENDED_STATES = BATCH_ENDED_STATES
#: Serverless for Apache Spark's runtime, and what a batch must carry to read Delta and Avro on
#: it (FINDINGS 14, 24): Scala 2.13 builds for runtime 2.2.
SPARK_RUNTIME_VERSION = "2.2"
DELTA_PACKAGES: tuple[str, ...] = (
    "io.delta:delta-spark_2.13:3.3.2",
    "org.apache.spark:spark-avro_2.13:3.5.3",
)
DELTA_PROPERTIES: Mapping[str, str] = {
    "spark.sql.extensions": "io.delta.sql.DeltaSparkSessionExtension",
    "spark.sql.catalog.spark_catalog": "org.apache.spark.sql.delta.catalog.DeltaCatalog",
}
#: How long a park waits for cancelled batches to end, and how often it looks.
PARK_BOUND_SECONDS = 600.0
PARK_POLL_SECONDS = 3.0
#: How long a settling lane would wait for a cold batch: Phase 0's ran 130 to 141 s; the Azure
#: lane's bound is kept, so a slow region does not fail a settle.
SPARK_SETTLE_TIMEOUT_SECONDS = 900.0
#: The labels every batch carries, so a park and the inventory find it.
RUN_LABEL = "anti-demo-run-id"
ROUND_LABEL = "anti-demo-round"
PURPOSE_LABEL = "anti-demo-purpose"
_BATCH_ID = re.compile(r"[a-z][a-z0-9-]{2,61}[a-z0-9]")
_TABLE_ID = re.compile(r"[A-Za-z0-9-]{1,64}")


#: Round 4's target on r4: the writer's schema, ledger and staging table (the AWS names).
ROUND4_SCHEMA = "round4"
ROUND4_LEDGER_TABLE = "model_score_ledger"
ROUND4_STAGING_TABLE = "model_score_staging"
#: How long Round 6's merge batch keeps appending new files after the first (the bout's clock is
#: the engine's 900 s; the batch outlives a verified bout and is parked after it).
ROUND6_MERGE_RUN_SECONDS = 600.0


class SparkLaneError(RuntimeError):
    """A batch could not be submitted, cancelled or read the way the round needs."""


def password_secret_version(project_id: str, secret_id: str) -> str:
    """The Secret Manager version name a batch reads the cluster's password from."""

    return f"projects/{project_id}/secrets/{secret_id}/versions/latest"


def round4_batch_arguments(
    *, source_location: str, version: int, table_id: str, host: str, port: int, database: str,
    user: str, password_secret: str,
) -> list[str]:
    """The Round 4 job's arguments (`gcp_spark_jobs/round4_upsert.py`): the same list from the
    installer's proof and the App's bell, so the proof runs what the bout runs."""

    if not source_location.startswith("gs://"):
        raise SparkLaneError("Round 4's source must be a gs:// location")
    return ["--source", source_location, "--version", str(int(version)), "--table-id", table_id,
            "--host", host, "--port", str(int(port)), "--database", database, "--user", user,
            "--password-secret", password_secret, "--schema", ROUND4_SCHEMA,
            "--table", ROUND4_LEDGER_TABLE, "--staging", ROUND4_STAGING_TABLE]


def round6_merge_arguments(
    *, source: str, target: str, since: str, run_seconds: float
) -> list[str]:
    """The merge job's arguments (`gcp_spark_jobs/round6_merge.py`), from the installer's proof
    (one backfill file, one pass) and the App's bell (the bout's prefix, kept merging)."""

    return ["--source", source, "--target", target, "--since", since,
            "--run-seconds", f"{run_seconds:.0f}"]


#: The bucket prefix Round 6's history lives under (`infra/gcp/storage.tf`'s `r6_history`, the
#: folder ``r6/history``) and the lane's folder in it; the installer checks the apply agrees.
R6_HISTORY_PREFIX = "r6/history"
R6_HISTORY_FOLDER = "alloydb"


def history_location(bucket: str) -> str:
    """Where Round 6's merge batch writes the AlloyDB lane's Delta history, from the bucket alone,
    so the installer (which registers it) and the App (which names it at the bell) agree."""

    return f"gs://{bucket}/{R6_HISTORY_PREFIX}/{R6_HISTORY_FOLDER}/"


@dataclass(frozen=True)
class BatchRun:
    batch_id: str
    state: str
    created_at: datetime | None
    ended_at: datetime | None
    message: str = ""

    @property
    def active(self) -> bool:
        return self.state in ACTIVE_STATES

    @property
    def ended(self) -> bool:
        return self.state in ENDED_STATES

    @classmethod
    def from_api(cls, payload: Mapping[str, Any]) -> BatchRun:
        state = str(payload.get("state") or "STATE_UNSPECIFIED")
        return cls(batch_id=str(payload.get("name") or "").rsplit("/", 1)[-1], state=state,
                   created_at=_instant(payload.get("createTime")),
                   ended_at=_instant(payload.get("stateTime")) if state in ENDED_STATES else None,
                   message=str(payload.get("stateMessage") or "")[:500])


def _instant(value: object) -> datetime | None:
    if not isinstance(value, str) or not value:
        return None
    try:
        parsed = datetime.fromisoformat(value.replace("Z", "+00:00"))
    except ValueError:
        return None
    return parsed if parsed.tzinfo else parsed.replace(tzinfo=UTC)


def batch_id(prefix: str, token: str) -> str:
    """A batch ID Dataproc accepts (4 to 63 characters, lowercase letters, digits and hyphens,
    starting with a letter), made of the lane's prefix and the bout's token."""

    cleaned = re.sub(r"-+", "-", re.sub(r"[^a-z0-9]", "-", token.lower())).strip("-")
    if not cleaned:
        raise SparkLaneError("a batch needs the bout's token in its ID")
    candidate = f"{prefix}-{cleaned}"[:63].rstrip("-")
    if not _BATCH_ID.fullmatch(candidate):
        raise SparkLaneError(f"{candidate!r} is not a batch ID Dataproc accepts")
    return candidate


def batch_labels(run_id: str, round_key: str, purpose: str) -> dict[str, str]:
    return {RUN_LABEL: run_id, ROUND_LABEL: round_key, PURPOSE_LABEL: purpose}


def batch_body(
    *,
    job_file: str,
    args: Sequence[str],
    service_account: str,
    subnet: str,
    labels: Mapping[str, str],
    jar_files: Sequence[str] = (),
    runtime_version: str = SPARK_RUNTIME_VERSION,
    packages: Sequence[str] = DELTA_PACKAGES,
    properties: Mapping[str, str] | None = None,
) -> dict[str, Any]:
    """One PySpark batch as the Dataproc API takes it: the job file and its arguments, the jars it
    carries, the packages it resolves, the account and subnet it runs in, and its labels. Each
    property is its own key here, so gcloud's comma rule (FINDINGS 22) never applies."""

    if not job_file.startswith("gs://"):
        raise SparkLaneError("a batch's job file must be a gs:// object")
    runtime: dict[str, Any] = {"version": runtime_version, "properties": {
        **DELTA_PROPERTIES, **(properties or {})}}
    if packages:
        runtime["properties"]["spark.jars.packages"] = ",".join(packages)
    batch: dict[str, Any] = {
        "pysparkBatch": {"mainPythonFileUri": job_file, "args": list(args)},
        "runtimeConfig": runtime,
        "environmentConfig": {"executionConfig": {"serviceAccount": service_account,
                                                  "subnetworkUri": subnet}},
        "labels": dict(labels),
    }
    if jar_files:
        batch["pysparkBatch"]["jarFileUris"] = list(jar_files)
    return batch


class SparkBatchJob:
    """One lane's batches, found by the run's and the round's labels, in one region."""

    def __init__(
        self,
        api: GcpClient,
        region: str,
        *,
        run_id: str,
        round_key: str,
        clock: Callable[[], float] = time.monotonic,
        sleep: Callable[[float], None] = time.sleep,
    ) -> None:
        if not run_id or not round_key:
            raise SparkLaneError("a Spark lane needs its run ID and round")
        self._api = api
        self.region = region
        self.run_id = run_id
        self.round_key = round_key
        self._clock = clock
        self._sleep = sleep

    @property
    def filter(self) -> str:
        return f"labels.{RUN_LABEL} = {self.run_id} AND labels.{ROUND_LABEL} = {self.round_key}"

    def labels(self, purpose: str) -> dict[str, str]:
        return batch_labels(self.run_id, self.round_key, purpose)

    def active_batches(self) -> list[BatchRun]:
        """Every batch not known to have ended. An unknown state is not a stopped batch."""

        runs = (BatchRun.from_api(item) for item in self._api.list_batches(self.region,
                                                                            filter=self.filter))
        return [run for run in runs if not run.ended]

    def run(self, batch: str) -> BatchRun:
        payload = self._api.get_batch(self.region, batch)
        if payload is None:
            raise SparkLaneError(f"batch {batch} does not exist")
        return BatchRun.from_api(payload)

    def start(self, batch: str, body: Mapping[str, Any]) -> str:
        """The bell's one call. Returns the batch ID once Dataproc has accepted the submit."""

        self._api.create_batch(self.region, batch, body)
        return batch

    def park(self, notify: Callable[[str], None] | None = None) -> list[str]:
        """Cancel every batch of this lane still in flight and wait for each to end. Returns those
        cancelled. Raises if one is still going when the bound passes: a lane that can't be parked
        is billing and must say so."""

        say = notify or (lambda _message: None)
        deadline = self._clock() + PARK_BOUND_SECONDS
        cancelled: list[str] = []
        while True:
            active = self.active_batches()
            if not active:
                return cancelled
            uncertain: list[str] = []
            for run in active:
                if not run.active or not run.batch_id.strip():
                    uncertain.append(f"{run.batch_id or '<unnamed>'} ({run.state})")
                    continue
                if run.batch_id not in cancelled and run.state != "CANCELLING":
                    self._api.cancel_batch(self.region, run.batch_id)
                    cancelled.append(run.batch_id)
                    say(f"Cancelling the Spark batch {run.batch_id}")
            if uncertain:
                raise SparkLaneError(
                    f"Cannot confirm {self.round_key} is parked: missing batch ID or unknown "
                    f"state for {', '.join(uncertain)}; these batches may still be billing")
            if self._clock() >= deadline:
                raise SparkLaneError(f"The Spark batches of {self.round_key} did not stop within "
                                     f"{PARK_BOUND_SECONDS:.0f}s; they are still billing")
            self._sleep(PARK_POLL_SECONDS)


async def _quiet(_message: str) -> None:
    return None


class VersionedSource(Protocol):
    async def head_version(self) -> int: ...


#: The ledger row the guarded upsert keeps for an entity: delta_table_id, delta_commit_version,
#: deleted, applied_at. None when the target holds no row for it.
LedgerReader = Callable[[str], Awaitable[Mapping[str, Any] | None]]
#: The batch for one bout: (the source's location, the version to read, the source's table ID).
BatchBuilder = Callable[[str, int, str], Mapping[str, Any]]


class Round4SparkLane:
    """GCP's lane: a Serverless Spark batch that moves Round 4's Delta row into AlloyDB."""

    lane_id = COMPETITOR_LANE
    label = "Serverless for Apache Spark → AlloyDB for PostgreSQL"

    def __init__(
        self,
        job: SparkBatchJob,
        source: VersionedSource,
        open_reader: Callable[[], Awaitable[Reader]],
        ledger: LedgerReader,
        *,
        entity_id: str,
        source_location: Callable[[], Awaitable[str]],
        batch_for: BatchBuilder,
    ) -> None:
        self._job = job
        self._source = source
        self._open_reader = open_reader
        self._ledger = ledger
        self._entity_id = entity_id
        self._source_location = source_location
        self._batch_for = batch_for
        self._location: str | None = None
        self._batch_id = ""
        self._version: int | None = None
        self._started_at: datetime | None = None

    def _threaded_notify(self, notify: Notify) -> Callable[[str], None]:
        loop = asyncio.get_running_loop()

        def say(message: str) -> None:
            asyncio.run_coroutine_threadsafe(notify(message), loop)

        return say

    async def confirm_parked(self, notify: Notify) -> None:
        say = self._threaded_notify(notify)
        await asyncio.to_thread(lambda: self._job.park(say))

    async def park(self, notify: Notify) -> None:
        say = self._threaded_notify(notify)
        await asyncio.to_thread(lambda: self._job.park(say))

    async def open_reader(self) -> Reader:
        return await self._open_reader()

    async def before_bell(self) -> None:
        """Read the source's location (one Unity Catalog call) before the bell, off the clock."""

        self._location = await self._source_location()
        if not self._location.startswith("gs://"):
            raise ValueError("Round 4's source is not in the installation's bucket")

    async def start(self, bell: Bell) -> None:
        """One ``batches.create`` naming the version to read and the Delta table it belongs to.

        The table ID rides on every batch, as Glue's ``--source_table_id`` does, so a source
        re-created since the last run wins the guard instead of looking like an older version.
        """

        if not _TABLE_ID.fullmatch(bell.source_table_id or ""):
            raise ValueError("Round 4's source table ID is not a Delta table ID")
        if bell.source_version is None:
            version = await self._source.head_version()  # settling: no clock is running
        else:
            version = bell.source_version + 1
        location = self._location or await self._source_location()
        batch = batch_id("adr4", bell.bout_id)
        body = self._batch_for(location, version, bell.source_table_id)
        submitted_at = datetime.now(UTC)
        await asyncio.to_thread(lambda: self._job.start(batch, body))
        self._batch_id, self._version, self._started_at = batch, version, submitted_at

    async def ensure_running(self, bell: Bell) -> bool:
        """Have a batch that can carry the source's head (settling only). Always returns True.

        Our own batch already reading the head is kept. Anything else in flight read an earlier
        version, so it's parked and a batch at the head submitted. Either way it's a cold batch,
        which is the expected wait, so the engine gives it the whole bound and no restart kick.
        """

        active = await asyncio.to_thread(self._job.active_batches)
        head = await self._source.head_version()
        if (len(active) == 1 and active[0].active and active[0].batch_id == self._batch_id
                and self._version is not None and self._version >= head):
            return True
        if active:
            await self.park(_quiet)
        await self.start(bell)
        return True

    async def failure(self) -> str | None:
        batch = self._batch_id
        if not batch:
            return None
        run = await asyncio.to_thread(lambda: self._job.run(batch))
        if not run.ended:
            return None
        if run.state == "SUCCEEDED":
            return "The Spark batch ended without delivering the row"
        # The card shows this sentence. Dataproc's own message can name the bucket, the project
        # or an address, so it goes to the log alone.
        LOGGER.warning("Round 4's Spark batch %s ended %s: %s", batch, run.state,
                       run.message or "no message")
        return f"The Spark batch ended {run.state.capitalize()}"

    async def evidence(self, commit: DeltaCommit, bell: Bell) -> Mapping[str, Any]:
        """The ledger's record of the bout's row, and when Dataproc says the batch began and
        ended."""

        # The keys the room's replay reads (frontend, GCP blocks): the batch, the version it read
        # from, and when it was submitted at the bell.
        evidence: dict[str, Any] = {
            "spark_batch": self._batch_id, "competitor": "alloydb_postgres",
            "spark_starting_version": self._version,
            "spark_batch_started_at": (self._started_at.isoformat()
                                       if self._started_at is not None else None),
        }
        row = await self._ledger(self._entity_id)
        if row is not None:
            version = int(row["delta_commit_version"])
            applied = row.get("applied_at")
            evidence.update({
                "ledger_delta_table_id": str(row["delta_table_id"]),
                "ledger_delta_commit_version": version,
                "ledger_deleted": bool(row.get("deleted")),
                "ledger_applied_at": applied.isoformat() if applied is not None else None,
                "ledger_version_covers_commit": version >= commit.version,
            })
        batch = self._batch_id
        if batch:
            run = await asyncio.to_thread(lambda: self._job.run(batch))
            evidence["spark_batch_state"] = run.state
            if run.created_at is not None:
                evidence["spark_batch_created_at"] = run.created_at.isoformat()
            if run.ended_at is not None:
                evidence["spark_batch_ended_at"] = run.ended_at.isoformat()
        return evidence


__all__ = [
    "ACTIVE_STATES",
    "DELTA_PACKAGES",
    "DELTA_PROPERTIES",
    "ENDED_STATES",
    "PARK_BOUND_SECONDS",
    "SPARK_RUNTIME_VERSION",
    "SPARK_SETTLE_TIMEOUT_SECONDS",
    "R6_HISTORY_FOLDER",
    "R6_HISTORY_PREFIX",
    "ROUND4_LEDGER_TABLE",
    "ROUND4_SCHEMA",
    "ROUND4_STAGING_TABLE",
    "ROUND6_MERGE_RUN_SECONDS",
    "BatchRun",
    "Round4SparkLane",
    "SparkBatchJob",
    "SparkLaneError",
    "batch_body",
    "batch_id",
    "batch_labels",
    "history_location",
    "password_secret_version",
    "round4_batch_arguments",
    "round6_merge_arguments",
]
