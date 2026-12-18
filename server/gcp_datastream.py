"""Round 6's AlloyDB lane: the installation's standing Datastream stream, paused between bouts and
resumed at the bell, and the Spark batch that merges its files into Delta.

The GCP counterpart of `server/round6_adf_lane.py` (and of the AWS edition's DMS-plus-Glue lane),
behind the `Lane` verbs of `server/round6_race.py`. The verifier is the same warehouse question, on
the Unity Catalog external table over the lane's Delta history. What differs is what Phase 0
measured (2026-11-09, FINDINGS 16, 19, 21, 23, 24):

* **Log-based capture, standing and paused.** Datastream reads the r6 cluster's logical
  replication slot through a publication (both the replication user's, since AlloyDB's
  ``postgres`` is not a superuser) and writes each change as an Avro file in the bucket. Between
  bouts the stream is ``PAUSED`` and the slot retains the little WAL the round writes.
* **The bell is two calls:** the stream's state to ``RUNNING`` (resume took 66 s, a first start
  138 s) and one ``batches.create`` for the merge, which waits for the bout's files inside its own
  cold start and keeps appending new ones (`server/gcp_spark_jobs/round6_merge.py`). Both run as
  the App's identity; neither waits on the clock for the other.
* **Parking is "cancel the batch, pause the stream, see both end."** A restarted process asks
  Google what it would have remembered: the stream's state, and the batches by their labels.
* **The stream's TLS to AlloyDB verifies the instance against one CA, chosen at install**
  (`server_verification_ca`) and handed to the connection profile as its server-verification CA
  (FINDINGS 16). Port 5432 has presented two things: the self-signed ``CN=unused`` placeholder,
  which is its own CA, and, first seen on instances created on 2026-12-09, a leaf and the
  intermediate that issued it. Datastream's verification failed with the leaf, the intermediate
  or both as its CA, and passed with the cluster's root (``CN=root.alloydb``), which the port does
  not send and AlloyDB's v1beta API offers (`GcpClient.cluster_root_certificates`).

Synchronous helpers, like the Google client; the lane calls them through ``asyncio.to_thread``.
"""

from __future__ import annotations

import asyncio
import logging
import socket
import ssl
import struct
import time
from collections.abc import Callable, Iterable, Mapping
from datetime import UTC, datetime
from typing import Any

from .gcp_api import DATASTREAM, GcpClient, GcpError
from .gcp_spark import SparkBatchJob, batch_id
from .live_orders import LiveOrder
from .reconcile import GCP_RESUME_COMMAND
from .round6_adf_lane import History, OrderStore, WarehouseHistory
from .round6_race import COMPETITOR_LANE, Notify, Round6RaceError

LOGGER = logging.getLogger(__name__)

STREAM_RUNNING = "RUNNING"
STREAM_PAUSED = "PAUSED"
STREAM_NOT_STARTED = "NOT_STARTED"
#: States in which the stream is reading, or about to; a park pauses these.
STREAM_ACTIVE_STATES = frozenset({"RUNNING", "STARTING", "MAINTENANCE", "DRAINING"})
STREAM_FAILED_STATES = frozenset({"FAILED", "FAILED_PERMANENTLY"})
#: How long a state change is followed (a first start took 138 s, a resume 66 s, a pause 19 s),
#: and how often the stream is read while it changes.
STATE_BOUND_SECONDS = 600.0
STATE_POLL_SECONDS = 5.0
#: How long the installer's proof waits for the stream's first file (24 s in Phase 0).
FILE_WAIT_BOUND_SECONDS = 600.0
FILE_POLL_SECONDS = 2.0
#: Datastream's PostgreSQL port and the installation's file rotation, the shortest the API took.
FILE_ROTATION_MB = 1
FILE_ROTATION_INTERVAL = "15s"
#: The Avro change files' shape the merge batch reads, named for the design.
AVRO_FORMAT: Mapping[str, Any] = {"avroFileFormat": {}}


class DatastreamLaneError(RuntimeError):
    """The stream or its profiles could not be made, moved or read the way the round needs."""


# --- The instance's certificate -----------------------------------------------------------------


def _request_tls(plain: socket.socket, host: str, port: int) -> None:
    """PostgreSQL's SSLRequest on a new connection; a port that does not answer ``S`` raises."""

    plain.sendall(struct.pack("!II", 8, 80877103))  # SSLRequest
    if plain.recv(1) != b"S":
        raise DatastreamLaneError(f"{host}:{port} did not offer TLS to a PostgreSQL client")


def _tls_handshake(host: str, port: int, timeout: float) -> bytes:
    """The DER certificate AlloyDB's direct port presents, the leaf alone: PostgreSQL's
    SSLRequest, then a TLS handshake that verifies nothing (no root verified the ``CN=unused``
    placeholder, FINDINGS 13), so it reads whatever the port presents."""

    with socket.create_connection((host, port), timeout=timeout) as plain:
        _request_tls(plain, host, port)
        context = ssl.SSLContext(ssl.PROTOCOL_TLS_CLIENT)
        context.check_hostname = False
        context.verify_mode = ssl.CERT_NONE
        with context.wrap_socket(plain, server_hostname=host) as secured:
            der = secured.getpeercert(binary_form=True)
    if not der:
        raise DatastreamLaneError(f"{host}:{port} presented no certificate")
    return der


def server_certificate(
    host: str, port: int = 5432, *, timeout: float = 10.0,
    handshake: Callable[[str, int, float], bytes] = _tls_handshake,
) -> str:
    """The certificate the instance's direct port presents, as PEM: the leaf alone."""

    return ssl.DER_cert_to_PEM_cert(handshake(host, port, timeout))


def certificate_verifies(host: str, port: int, ca_pem: str, *, timeout: float = 10.0) -> bool:
    """Whether the port's TLS verifies with `ca_pem` as its only CA, as Datastream's server
    verification checks it: the chain the port presents must end at a self-signed certificate in
    `ca_pem`. No partial chain is allowed (Python 3.13's ``ssl.create_default_context`` allows
    one), so a leaf or an intermediate never verifies as its own CA, and that is what tells the
    ``CN=unused`` placeholder from a chain. No host name is checked: the profile names none."""

    context = ssl.SSLContext(ssl.PROTOCOL_TLS_CLIENT)
    context.check_hostname = False
    context.verify_mode = ssl.CERT_REQUIRED
    context.load_verify_locations(cadata=ca_pem)
    with socket.create_connection((host, port), timeout=timeout) as plain:
        _request_tls(plain, host, port)
        try:
            with context.wrap_socket(plain, server_hostname=host):
                return True
        except ssl.SSLCertVerificationError:
            return False


def server_verification_ca(
    host: str, port: int, *, roots: Callable[[], Iterable[str]],
    presented: Callable[[str, int], str] = server_certificate,
    verifies: Callable[[str, int, str], bool] = certificate_verifies,
) -> tuple[str, str]:
    """The CA the source profile hands Datastream for the instance's port, and a few words for the
    installer's log saying which it is.

    The certificate the port presents is the CA when it verifies as its own, as the self-signed
    ``CN=unused`` placeholder does, and `roots` is never called. A port that presents a leaf and
    the intermediate that issued it (first seen 2026-12-09) verifies with neither, so the CA is
    the first of `roots` that verifies the port: the cluster's root, which the port does not send.
    """

    leaf = presented(host, port)
    if verifies(host, port, leaf):
        return leaf, "the certificate its port presents"
    offered = False
    for candidate in roots():
        offered = True
        if verifies(host, port, candidate):
            return candidate, "its cluster's root CA"
    reason = ("the root CA AlloyDB offers for its cluster does not verify the port either"
              if offered else "AlloyDB offered no root CA for its cluster")
    raise DatastreamLaneError("the instance's port presents a certificate that does not verify "
                              f"itself, and {reason}, so Datastream's server verification has "
                              "no CA to use")


# --- Bodies -------------------------------------------------------------------------------------


def source_profile_body(
    *, display_name: str, host: str, port: int, username: str, password: str, database: str,
    ca_certificate: str, labels: Mapping[str, str],
) -> dict[str, Any]:
    """An AlloyDB (PostgreSQL) connection profile over the instance's public address, with
    server-only verification against `ca_certificate`, the CA `server_verification_ca` chose (the
    REST field, which gcloud does not offer: FINDINGS 16)."""

    if "BEGIN CERTIFICATE" not in ca_certificate:
        raise DatastreamLaneError("the source profile needs the instance's PEM certificate")
    return {
        "displayName": display_name,
        "postgresqlProfile": {
            "hostname": host, "port": int(port), "username": username, "password": password,
            "database": database,
            "sslConfig": {"serverVerification": {"caCertificate": ca_certificate}},
        },
        "staticServiceIpConnectivity": {},
        "labels": dict(labels),
    }


def destination_profile_body(
    *, display_name: str, bucket: str, root_path: str, labels: Mapping[str, str],
) -> dict[str, Any]:
    """A Cloud Storage connection profile on the installation's bucket, under one root path."""

    if not root_path.startswith("/"):
        raise DatastreamLaneError("a destination root path starts with '/'")
    return {"displayName": display_name,
            "gcsProfile": {"bucket": bucket, "rootPath": root_path},
            "labels": dict(labels)}


def stream_body(
    *, display_name: str, source_profile: str, destination_profile: str, schema: str, table: str,
    publication: str, replication_slot: str, path: str, labels: Mapping[str, str],
    backfill: bool = True,
) -> dict[str, Any]:
    """The stream: the one table through the publication and slot, Avro files rotated every
    `FILE_ROTATION_INTERVAL` or megabyte under `path` (joined to the destination's root path),
    and a backfill of the table's rows, so the baseline order is in the history from the first
    start."""

    if not path.startswith("/"):
        raise DatastreamLaneError("a stream's path starts with '/'")
    body: dict[str, Any] = {
        "displayName": display_name,
        "sourceConfig": {
            "sourceConnectionProfile": source_profile,
            "postgresqlSourceConfig": {
                "includeObjects": {"postgresqlSchemas": [
                    {"schema": schema, "postgresqlTables": [{"table": table}]}]},
                "replicationSlot": replication_slot,
                "publication": publication,
            },
        },
        "destinationConfig": {
            "destinationConnectionProfile": destination_profile,
            "gcsDestinationConfig": {
                "path": path, "fileRotationMb": FILE_ROTATION_MB,
                "fileRotationInterval": FILE_ROTATION_INTERVAL, **AVRO_FORMAT,
            },
        },
        "labels": dict(labels),
    }
    body["backfillAll" if backfill else "backfillNone"] = {}
    return body


# --- The stream's state -------------------------------------------------------------------------


def stream_state(api: GcpClient, region: str, stream: str) -> str | None:
    current = api.get_stream(region, stream)
    return None if current is None else str(current.get("state") or "")


def wait_stream_state(
    api: GcpClient, region: str, stream: str, wanted: Iterable[str], *,
    bound_seconds: float = STATE_BOUND_SECONDS, sleep: Callable[[float], None] = time.sleep,
    clock: Callable[[], float] = time.monotonic,
) -> str:
    """The stream's state once it is one of `wanted`; a failed stream or the bound raises."""

    accepted = frozenset(wanted)
    started = clock()
    while True:
        state = stream_state(api, region, stream)
        if state in accepted:
            return str(state)
        if state is None:
            raise DatastreamLaneError(f"the stream {stream} does not exist")
        if state not in STREAM_ACTIVE_STATES and state not in (STREAM_PAUSED, STREAM_NOT_STARTED):
            raise DatastreamLaneError(f"the stream {stream} is {state or 'UNKNOWN'}")
        if clock() - started >= bound_seconds:
            raise DatastreamLaneError(
                f"the stream {stream} was still {state} after {bound_seconds:.0f}s "
                f"waiting for {', '.join(sorted(accepted))}")
        sleep(STATE_POLL_SECONDS)


def set_stream_state(
    api: GcpClient, region: str, stream: str, state: str, *, wait: bool = True,
    bound_seconds: float = STATE_BOUND_SECONDS, sleep: Callable[[float], None] = time.sleep,
    clock: Callable[[], float] = time.monotonic,
) -> dict[str, Any]:
    """Ask for ``RUNNING`` or ``PAUSED``; with `wait`, follow the operation and then the stream to
    that state. Returns the operation."""

    operation = api.set_stream_state(region, stream, state)
    if wait:
        outcome, detail = api.wait_operation(DATASTREAM, operation, bound_seconds=bound_seconds)
        if outcome == "Failed":
            raise DatastreamLaneError(f"the stream {stream} could not be set {state}: {detail}")
        if outcome != "Succeeded":
            raise DatastreamLaneError(f"the stream {stream}'s change to {state}: {outcome}")
        wait_stream_state(api, region, stream, (state,), bound_seconds=bound_seconds,
                          sleep=sleep, clock=clock)
    return operation


# --- The files ----------------------------------------------------------------------------------


def gs_split(uri: str) -> tuple[str, str]:
    """``gs://bucket/prefix/`` as (bucket, prefix)."""

    if not uri.startswith("gs://"):
        raise DatastreamLaneError(f"not a gs:// location: {uri!r}")
    bucket, _, prefix = uri.removeprefix("gs://").partition("/")
    if not bucket:
        raise DatastreamLaneError(f"not a gs:// location: {uri!r}")
    return bucket, prefix.strip("/")


def new_objects(objects: Iterable[Mapping[str, Any]], since: datetime) -> list[dict[str, Any]]:
    """The objects created at or after `since`, oldest first."""

    found: list[tuple[datetime, dict[str, Any]]] = []
    for item in objects:
        created = item.get("timeCreated")
        if not isinstance(created, str):
            continue
        try:
            moment = datetime.fromisoformat(created.replace("Z", "+00:00"))
        except ValueError:
            continue
        if moment.tzinfo is not None and moment >= since:
            found.append((moment, dict(item)))
    return [item for _, item in sorted(found, key=lambda pair: pair[0])]


def avro_objects(api: GcpClient, bucket: str, prefix: str) -> list[dict[str, Any]]:
    """Inputs the merge can see. A GCS prefix is a string, not a directory boundary."""

    folder = prefix.rstrip("/") + "/"
    return [item for item in api.list_objects(bucket, folder)
            if isinstance(name := item.get("name"), str) and name.startswith(folder)
            and name.endswith(".avro") and str(item.get("size")) != "0"]


def first_avro_object(
    api: GcpClient, bucket: str, prefix: str, since: datetime, *, require_single: bool = False,
) -> dict[str, Any] | None:
    """The first eligible input. A one-row backfill must not guess between files."""

    candidates = new_objects(avro_objects(api, bucket, prefix), since)
    if require_single and len(candidates) > 1:
        raise DatastreamLaneError(f"multiple Avro files under gs://{bucket}/{prefix} "
                                  "could be the baseline backfill")
    return candidates[0] if candidates else None


def wait_for_new_object(
    api: GcpClient, bucket: str, prefix: str, since: datetime, *,
    bound_seconds: float = FILE_WAIT_BOUND_SECONDS, poll_seconds: float = FILE_POLL_SECONDS,
    sleep: Callable[[float], None] = time.sleep, clock: Callable[[], float] = time.monotonic,
    require_single: bool = False,
) -> dict[str, Any]:
    """The first Avro file written under `prefix` since `since`; the bound raises."""

    started = clock()
    while True:
        fresh = first_avro_object(api, bucket, prefix, since, require_single=require_single)
        if fresh is not None:
            return fresh
        if clock() - started >= bound_seconds:
            raise DatastreamLaneError(f"no new Avro file landed under gs://{bucket}/{prefix} "
                                      f"within {bound_seconds:.0f}s")
        sleep(poll_seconds)


# --- The lane -----------------------------------------------------------------------------------


class StreamControl:
    """One stream's state, read and moved as the lane needs."""

    def __init__(
        self, api: GcpClient, region: str, stream: str, *,
        clock: Callable[[], float] = time.monotonic,
        sleep: Callable[[float], None] = time.sleep,
    ) -> None:
        if not stream:
            raise DatastreamLaneError("a Datastream lane needs its sealed stream name")
        self._api = api
        self.region = region
        self.stream = stream
        self._clock = clock
        self._sleep = sleep
        self._pending_resume: dict[str, Any] | None = None

    def state(self) -> str | None:
        return stream_state(self._api, self.region, self.stream)

    def resume(self) -> dict[str, Any]:
        """The bell's call: ask for ``RUNNING`` and return at once; the slot replays the commit."""

        if self._pending_resume is not None:
            raise DatastreamLaneError(f"the stream {self.stream} already has a pending resume")
        # Mark intent before the PATCH: losing its response doesn't cancel the resume.
        self._pending_resume = {}
        try:
            operation = set_stream_state(self._api, self.region, self.stream, STREAM_RUNNING,
                                         wait=False)
        except GcpError as error:
            if error.write_refused:
                self._pending_resume = None
            raise
        self._pending_resume = operation or {}
        return operation

    def _state_for_park(self) -> str | None:
        """PAUSED can still be the pre-bell reading, even as Spark cancellation finishes."""

        pending = self._pending_resume
        if pending is None:
            return self.state()
        if pending.get("name"):
            outcome, _ = self._api.wait_operation(DATASTREAM, pending,
                                                  bound_seconds=STATE_BOUND_SECONDS)
            if outcome == "Failed":  # terminal, but still check what actually runs
                self._pending_resume = None
                return self.state()
            if outcome != "Succeeded":
                raise DatastreamLaneError(f"the stream {self.stream}'s resume: {outcome}")
        # The stream read can lag the operation. With no operation handle this is
        # our only evidence the request landed. Keep the intent if the wait fails.
        state = wait_stream_state(self._api, self.region, self.stream,
                                  STREAM_ACTIVE_STATES - {"STARTING"},
                                  sleep=self._sleep, clock=self._clock)
        self._pending_resume = None
        return state

    def pause(self, notify: Callable[[str], None] | None = None) -> str:
        """Park: a reading stream is paused and seen paused; a paused or never-started one is left
        alone. Returns the state the stream ended in."""

        say = notify or (lambda _message: None)
        state = self._state_for_park()
        if state is None:
            raise DatastreamLaneError(f"the stream {self.stream} does not exist")
        if state == "STARTING":  # a pause during a start can be refused
            state = wait_stream_state(self._api, self.region, self.stream,
                                      (STREAM_RUNNING, STREAM_PAUSED),
                                      sleep=self._sleep, clock=self._clock)
        if state in (STREAM_PAUSED, STREAM_NOT_STARTED):
            return state
        if state not in STREAM_ACTIVE_STATES:
            raise DatastreamLaneError(f"the stream {self.stream} is {state or 'UNKNOWN'}, "
                                      "not confirmed paused")
        say(f"Pausing the Datastream stream {self.stream}")
        set_stream_state(self._api, self.region, self.stream, STREAM_PAUSED, wait=True,
                         sleep=self._sleep, clock=self._clock)
        return STREAM_PAUSED


class AlloyDbHistory(WarehouseHistory):
    """The lane's Delta history through the SQL warehouse: the Azure reader, plus when the merge
    batch's write landed (the history's ``applied_at``, stamped by the batch)."""

    async def applied_at(self, order: LiveOrder) -> str | None:
        row = await self._first(
            f"SELECT max(applied_at) AS applied_at FROM {self._table} "
            "WHERE order_id = :order_id AND proof_nonce = :proof_nonce", order)
        value = row.get("applied_at")
        return str(value) if value else None


#: The merge batch for one bout: the bell's instant, which the batch reads files from, and the
#: batch's ID.
MergeBatchBuilder = Callable[[datetime, str], Mapping[str, Any]]


class Round6DatastreamLane:
    """GCP's lane: the r6 cluster, its paused stream, and the merge batch submitted at the bell."""

    lane_id = COMPETITOR_LANE
    label = "Datastream + Serverless Spark from AlloyDB for PostgreSQL"

    def __init__(
        self,
        stream: StreamControl,
        job: SparkBatchJob,
        orders: OrderStore,
        history: History,
        merge_batch: MergeBatchBuilder,
        *,
        now: Callable[[], datetime] = lambda: datetime.now(UTC),
    ) -> None:
        self._stream = stream
        self._job = job
        self._orders = orders
        self._history = history
        self._merge_batch = merge_batch
        self._now = now
        self._batch_id = ""
        self.since: datetime | None = None

    def _threaded_notify(self, notify: Notify) -> Callable[[str], None]:
        loop = asyncio.get_running_loop()

        def say(message: str) -> None:
            asyncio.run_coroutine_threadsafe(notify(message), loop)

        return say

    async def _park_both(self, notify: Notify) -> None:
        """Neither a failed cancellation nor its wait can keep the stream reading."""

        say = self._threaded_notify(notify)
        batches, state = await asyncio.gather(
            asyncio.to_thread(self._job.park, say),
            asyncio.to_thread(self._stream.pause, say),
            return_exceptions=True,
        )
        if isinstance(batches, BaseException):
            if isinstance(state, BaseException):
                raise Round6RaceError(f"Spark park failed: {batches}; Datastream pause failed: "
                                      f"{state}") from batches
            raise batches
        if isinstance(state, BaseException):
            raise state
        if state == STREAM_NOT_STARTED:
            raise Round6RaceError(
                "Round 6's Datastream stream has never started. Check its installation and "
                f"resume incomplete setup with '{GCP_RESUME_COMMAND}' in the original checkout."
            )
        if state != STREAM_PAUSED:
            raise Round6RaceError("Round 6's Datastream stream is not confirmed paused")

    async def confirm_parked(self, notify: Notify) -> None:
        """Park (Prepare): no batch in flight, the stream paused and healthy."""

        await self._park_both(notify)

    async def read_source(self, order_id: str) -> LiveOrder | None:
        return await self._orders.read(order_id)

    async def commit(self, order: LiveOrder) -> None:
        await self._orders.commit(order)

    async def read_history(self, order: LiveOrder) -> bool:
        return await self._history.holds(order)

    async def start(self, *, on_refused: Callable[[BaseException], None] | None = None) -> None:
        """The bell: the stream to ``RUNNING`` and one ``batches.create``. Returns once Google has
        accepted both, not once they run."""

        since = self._now()
        batch = batch_id("adr6", f"{since:%Y%m%d-%H%M%S}-{since.microsecond // 1000:03d}")

        def bell() -> None:
            self._stream.resume()
            self._job.start(batch, self._merge_batch(since, batch))

        try:
            await asyncio.to_thread(bell)
        except Exception as refusal:
            if on_refused is not None:
                on_refused(refusal)
            raise
        self.since, self._batch_id = since, batch

    async def failure(self) -> str | None:
        batch = self._batch_id
        if not batch:
            return None
        state = await asyncio.to_thread(self._stream.state)
        if state in STREAM_FAILED_STATES:
            return f"The Datastream stream is {state}"
        run = await asyncio.to_thread(lambda: self._job.run(batch))
        if not run.ended:
            return None
        if run.state == "SUCCEEDED":
            return "The Spark batch ended without delivering the order"
        # Dataproc's own message can name the bucket, the project or an address.
        LOGGER.warning("Round 6's Spark batch %s ended %s: %s", batch, run.state,
                       run.message or "no message")
        return f"The Spark batch ended {run.state.capitalize()}"

    async def park(self, notify: Notify) -> None:
        await self._park_both(notify)

    async def delete(self, order: LiveOrder) -> None:
        await self._orders.delete(order)

    async def residue(self) -> list[LiveOrder]:
        return await self._orders.residue()

    async def evidence(self, order: LiveOrder) -> Mapping[str, Any]:
        """When the source committed the order, the stream's state, and the batch that carried
        it, read after the race."""

        # The keys the room's replay reads (frontend, GCP blocks): the batch, when the stream was
        # resumed at the bell, and when the merge batch's write landed.
        evidence: dict[str, Any] = {
            "competitor": "alloydb_postgres", "datastream_stream": self._stream.stream,
            "spark_batch": self._batch_id,
            "stream_started_at": self.since.isoformat() if self.since else None,
            "committed_at": await self._history.committed_at(order),
            "history_copies": await self._history.copies(order),
        }
        applied = getattr(self._history, "applied_at", None)
        evidence["spark_applied_at"] = await applied(order) if applied is not None else None
        evidence["stream_state"] = await asyncio.to_thread(self._stream.state)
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
    "FILE_ROTATION_INTERVAL",
    "FILE_ROTATION_MB",
    "FILE_WAIT_BOUND_SECONDS",
    "STATE_BOUND_SECONDS",
    "STREAM_ACTIVE_STATES",
    "STREAM_FAILED_STATES",
    "STREAM_NOT_STARTED",
    "STREAM_PAUSED",
    "STREAM_RUNNING",
    "AlloyDbHistory",
    "DatastreamLaneError",
    "Round6DatastreamLane",
    "StreamControl",
    "avro_objects",
    "certificate_verifies",
    "destination_profile_body",
    "first_avro_object",
    "gs_split",
    "new_objects",
    "server_certificate",
    "server_verification_ca",
    "set_stream_state",
    "source_profile_body",
    "stream_body",
    "stream_state",
    "wait_for_new_object",
    "wait_stream_state",
]
