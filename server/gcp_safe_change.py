"""Round 2's GCP lane: restore the AlloyDB cluster to a copy, then give the copy a primary.

Like-for-like with RDS and Azure (design section 6.2). AlloyDB restores the r2 cluster to a **new
cluster** at a point in time, and a cluster serves nothing until it has a **primary instance**, so
the lane creates one: 2 vCPU / 16 GiB basic, the source's shape, with a public address, the sealed
authorized networks and the source's database flags set on the one create call. Both steps are
AlloyDB's real workflow, so both are on AlloyDB's clock:

* **The restore** took 107 s and **the copy's primary** 318 s in Phase 0 (FINDINGS 25), about 425 s
  in all, inside the 900 s rule. Where Azure's card printed "27 firewall rules, one at a time", this
  one prints "restored cluster, then its instance, one network call".
* **The restore request is the eligibility test.** AlloyDB publishes no "latest restorable time":
  ``continuousBackupInfo.earliestRestorableTime`` stayed empty all afternoon while a restore to a
  point five seconds old succeeded (FINDINGS 25, 31). So the lane asks, and reads the answer.
  Round 2 asks for the newest point it expects to be served (now minus `NEWEST_POINT_LAG_SECONDS`)
  and, on a refusal, **steps back** (twice as far each time, a bounded number of times, each step
  in the journal) until a point is accepted: the newest accepted point is the round's "latest
  restorable time". Round 3's point is fixed (`gcp_recovery.py`), so a refusal there is a wait,
  never a move.
* **One operation per instance at a time** (FINDINGS 25, 26): a write refused with ``ABORTED``
  "unable to queue the operation" ran nothing and is sent again within a bound.

**Ownership rests on the copy's name and its labels.** The copy sits in the installation's project
and region under the run's deterministic name (`adsc-<run>-alloydb`), and its labels, which the
restore request writes and AlloyDB keeps, name this run, this provider and this manager. A label
that merely is missing proves nothing either way (a copy from an older build of this adapter); one
that names another run, provider or manager is a refusal.

**A stopped lane's restore request is waited for.** Cancelling the lane (a towel, or its bound)
cannot stop a request already in its thread, and Google may accept it after cleanup's first read of
the copy's name. So cleanup reads the copy only once that request has answered, and a request still
unanswered at `request_settle_seconds` keeps cleanup pending: the round is not released over a copy
that may yet appear.

**TLS is `sslmode=require`, disclosed** (design decision 3): AlloyDB's direct port presents a
certificate no root verifies (`CN=unused`, FINDINGS 13), so no bundle lives here and the server is
not authenticated. The password still never crosses the wire in clear: every connection demands
SCRAM (`scram_only_connector`), so an impostor at the address learns nothing it can replay.

Errors that can reach the audience name the product, never a host, an address or the project (see
`DataPlaneConnectionRefusedError`; `GcpError` cuts the project out of Google's words).
"""

from __future__ import annotations

import asyncio
import concurrent.futures
import re
import time
from collections.abc import Callable, Mapping
from dataclasses import dataclass
from datetime import UTC, datetime, timedelta
from typing import Any, Literal

import psycopg

from .gcp_api import ALLOYDB, WRITE_TIMEOUT_SECONDS, GcpClient, GcpError
from .gcp_manifest import MANAGED_BY, GcpManifest, label_value, lease_label_value
from .safe_change import (
    ArtifactInspection,
    SafeChangePlan,
    SafeChangeProvider,
    SafeChangeSqlConnection,
)
from .safe_change_live import (
    _SAFE_CHANGE_MANAGER,
    _TAG_EXPIRY,
    _TAG_MANAGED_BY,
    _TAG_OWNER,
    _TAG_PROVIDER,
    _TAG_RUN_ID,
    _TAG_SOURCE,
    DatabaseCredentials,
    DatabaseTarget,
    DataPlaneConnectionRefusedError,
    PsycopgConnector,
    SafeChangeControlPlaneError,
    SafeChangeLiveConfigurationError,
    Sleeper,
    _fresh_tls_connection,
)

_LABEL = "AlloyDB for PostgreSQL"
#: The newest point Round 2 asks for first: now minus this. A point five seconds old was accepted
#: on a cluster whose automated backup had run six minutes earlier (FINDINGS 25).
NEWEST_POINT_LAG_SECONDS = 5.0
#: A refused point is asked again this many times farther back each time, this many times at most:
#: 5, 10, 20, 40, 80 and 160 s. Beyond that the cluster has no servable point and the lane says so.
STEP_BACK_FACTOR = 2.0
STEP_BACK_ATTEMPTS = 6
#: AlloyDB's port, where the copy's primary answers over its public address.
PORT = 5432
#: The copy's primary is created with the pool off, as the source stands; nothing else differs.
#: A cluster or instance in these states serves; MAINTENANCE is AlloyDB's own housekeeping, which
#: must not refuse a bout (the rule since rc10 on AWS, and Azure's `updating`).
_SERVING_STATES = frozenset({"READY", "MAINTENANCE"})
#: A copy in this state is already on its way out, so it is waited out, not deleted again.
_BEING_DELETED = frozenset({"DELETING"})
#: Google's error codes a refused point comes back with, as a status name or a gRPC number.
_POINT_REFUSED = frozenset({"FAILED_PRECONDITION", "INVALID_ARGUMENT", "OUT_OF_RANGE"})
_GRPC_STATUS = {3: "INVALID_ARGUMENT", 5: "NOT_FOUND", 6: "ALREADY_EXISTS",
                9: "FAILED_PRECONDITION", 10: "ABORTED", 11: "OUT_OF_RANGE", 13: "INTERNAL",
                14: "UNAVAILABLE"}
_QUEUE_REFUSED = re.compile(r"unable to queue", re.IGNORECASE)
#: ``projects/<project>/locations/<region>/clusters/<id>``, the cluster's own name.
_CLUSTER_NAME = re.compile(
    r"^projects/(?P<project>[a-z][a-z0-9-]{4,28}[a-z0-9])/locations/(?P<region>[a-z]+-[a-z]+[0-9])"
    r"/clusters/(?P<cluster>[a-z][a-z0-9-]{0,62})$")


def scram_only_connector(connector: PsycopgConnector) -> PsycopgConnector:
    """`connector`, accepting SCRAM alone.

    `_fresh_tls_connection` asks for ``sslmode=require``, AlloyDB's documented direct mode (design
    decision 3), which encrypts and authenticates nothing. libpq would still send a cleartext
    password to any server that asked for one, and the admin password opens every cluster and every
    copy; so the GCP lanes refuse any authentication but SCRAM, and an impostor at the address gets
    an exchange it cannot replay. The server's certificate is not verified: FINDINGS 13 shows no
    root, name or bundle can make it verify, and the card says so.
    """

    async def connect(**options: Any) -> Any:
        return await connector(**{**options, "require_auth": "scram-sha-256"})

    return connect


@dataclass(frozen=True)
class AlloyDbSafeChangeConfig:
    project_id: str
    #: Google's region and zone names, e.g. ``us-west1`` and ``us-west1-b``.
    region: str
    zone: str
    source_cluster: str
    source_instance: str
    database: str
    admin_login: str
    #: The Secret Manager secret holding the clusters' ``postgres`` password; a restore carries the
    #: roles and their passwords (they are data), so the copy opens with the same one.
    password_secret: str
    #: The operator's /32 and the region's Databricks egress prefixes, set on the copy's primary
    #: in its create call (the one network call the card names).
    authorized_networks: tuple[str, ...]
    expected_database_version: str = "POSTGRES_17"
    #: Labels the project's policy requires on every resource, written on each copy as given
    #: (the installation's `GCP_POLICY_LABELS`), and the label carrying the lease's date, if any.
    policy_labels: tuple[tuple[str, str], ...] = ()
    lease_date_label: str | None = None
    newest_point_lag_seconds: float = NEWEST_POINT_LAG_SECONDS
    #: How long each of the lane's operations may run: the restore, the primary's create, the
    #: copy's delete. Phase 0 measured 107 s, 318 s, and a delete well under a minute.
    restore_bound_seconds: float = 900.0
    instance_bound_seconds: float = 900.0
    delete_bound_seconds: float = 900.0
    #: How long cleanup waits for a restore request a stopped lane left on its way before it reads
    #: the copy's name: one write's own timeout (`gcp_api.WRITE_TIMEOUT_SECONDS`). A request still
    #: unanswered then keeps cleanup pending, and the next attempt waits again.
    request_settle_seconds: float = WRITE_TIMEOUT_SECONDS
    #: Round 3 asks for its fixed point again this often, for this long, while AlloyDB cannot
    #: serve it yet (its WAL for the point still on its way).
    restore_retry_seconds: float = 20.0
    restore_not_ready_bound_seconds: float = 600.0
    #: A write refused for an operation already running on the resource is sent again this often.
    queue_retry_seconds: float = 5.0
    connect_timeout_seconds: float = 10.0
    connection_ready_timeout_seconds: float = 300.0
    poll_interval_seconds: float = 2.0


def config_from_manifest(
    gcp: GcpManifest, round_key: Literal["r2", "r3"], *, database: str
) -> AlloyDbSafeChangeConfig:
    """Round 2's or Round 3's lane config, from the installation's sealed GCP section."""

    seal = gcp.clusters[round_key]
    return AlloyDbSafeChangeConfig(
        project_id=gcp.project_id, region=gcp.region, zone=gcp.zone, source_cluster=seal.cluster,
        source_instance=seal.instance, database=database, admin_login=seal.admin_login,
        password_secret=seal.password_secret, authorized_networks=gcp.authorized_networks(),
        policy_labels=tuple(sorted(gcp.policy_labels.items())),
        lease_date_label=gcp.lease_date_label)


def _status_of(error: Any) -> tuple[str, str]:
    """A ``google.rpc.Status`` (an operation's ``error``) as (status name, message)."""

    if not isinstance(error, Mapping):
        return "", str(error or "")
    code: Any = error.get("status") or error.get("code")
    if isinstance(code, int):
        code = _GRPC_STATUS.get(code, str(code))
    return str(code or ""), str(error.get("message") or "")


def _point_refused(code: str) -> bool:
    return code in _POINT_REFUSED


def _cluster_name(resource: Mapping[str, Any]) -> tuple[str, str, str]:
    """(project, region, cluster id) from a cluster resource's own ``name``; empty when it has
    none the installation recognizes."""

    match = _CLUSTER_NAME.fullmatch(str(resource.get("name") or ""))
    if match is None:
        return "", "", ""
    return match.group("project"), match.group("region"), match.group("cluster")


def _labels_of(resource: Mapping[str, Any]) -> dict[str, str]:
    labels = resource.get("labels")
    if not isinstance(labels, Mapping):
        return {}
    return {str(key): str(value) for key, value in labels.items()}


class AlloyDbSafeChangeAdapter:
    """The `SafeChangeAdapter` for AlloyDB for PostgreSQL."""

    provider = SafeChangeProvider.ALLOYDB_POSTGRES
    name = _LABEL
    #: Labels a subclass adds to every copy it makes, and requires on every copy it calls its own
    #: (Round 3 adds its contract label, as the AWS and Azure recovery adapters do).
    extra_labels: Mapping[str, str] = {}

    def __init__(
        self,
        config: AlloyDbSafeChangeConfig,
        *,
        api: GcpClient,
        password: Callable[[], str],
        connector: PsycopgConnector = psycopg.AsyncConnection.connect,
        sleep: Sleeper = asyncio.sleep,
        clock: Callable[[], float] = time.monotonic,
        now: Callable[[], datetime] | None = None,
    ) -> None:
        self.config = config
        self.source_id = config.source_cluster
        self._api = api
        self._password = password
        self._cached_password: str | None = None
        self._connector = scram_only_connector(connector)
        self._sleep = sleep
        self._clock = clock
        self._now = now or (lambda: datetime.now(UTC))
        #: The source cluster's network (the copy restores into the same network and range) and
        #: its primary's shape, flags and networks (the copy's primary is created with the same),
        #: read at preflight.
        self._source_network: Mapping[str, Any] | None = None
        self._source_primary: Mapping[str, Any] | None = None
        #: Restore requests a stopped lane left on their way, each still in its thread, until
        #: Google answers them (`_send_restore`).
        self._restores_in_flight: set[asyncio.Future[Any]] = set()

    # Calls ----------------------------------------------------------------------------------------

    async def _call(self, function: Callable[..., Any], *args: Any, **kwargs: Any) -> Any:
        try:
            return await asyncio.to_thread(function, *args, **kwargs)
        except GcpError as exc:
            # GcpError messages carry Google's status and the resource's own name, never the
            # project; still, a lane error is quoted to the room, so it says what failed and
            # keeps Google's words for the log.
            raise SafeChangeControlPlaneError(
                f"{_LABEL} control plane refused a request ({exc.code or exc.status})") from exc

    async def _wait(self, operation: Mapping[str, Any], *, bound_seconds: float,
                    what: str) -> tuple[str, Any]:
        """Follow an AlloyDB operation; ``Failed`` is returned for the caller to read, a timeout is
        the lane's error."""

        status, payload = await self._call(self._api.wait_operation, ALLOYDB, operation,
                                           bound_seconds=bound_seconds)
        if status == "Timeout":
            raise SafeChangeControlPlaneError(
                f"{_LABEL} {what} did not finish within {bound_seconds:.0f} s")
        return status, payload

    async def _write_when_queued(self, function: Callable[..., Any], *args: Any,
                                 bound_seconds: float, **kwargs: Any) -> Any:
        """Send a write, and send it again while AlloyDB refuses to queue it behind an operation
        already running on the resource (nothing ran), within `bound_seconds`."""

        started = self._clock()
        while True:
            try:
                return await asyncio.to_thread(function, *args, **kwargs)
            except GcpError as exc:
                queued = exc.code == "ABORTED" or _QUEUE_REFUSED.search(str(exc)) is not None
                if not queued or self._clock() - started >= bound_seconds:
                    raise SafeChangeControlPlaneError(
                        f"{_LABEL} control plane refused a request "
                        f"({exc.code or exc.status})") from exc
            await self._sleep(self.config.queue_retry_seconds)

    def _assert_plan(self, plan: SafeChangePlan) -> None:
        scope = plan.scope
        if plan.provider != self.provider or plan.source_id != self.source_id:
            raise SafeChangeLiveConfigurationError(f"{_LABEL} plan is for another lane")
        if (scope.cloud != "gcp" or scope.gcp_project_id != self.config.project_id
                or scope.gcp_region != self.config.region):
            raise SafeChangeLiveConfigurationError(
                f"{_LABEL} plan scope does not match the installation's project and region")

    # The source ----------------------------------------------------------------------------------

    async def _source(self) -> Mapping[str, Any]:
        cluster = await self._call(self._api.get_cluster, self.config.region,
                                   self.config.source_cluster)
        if cluster is None:
            raise SafeChangeLiveConfigurationError(f"{_LABEL} source cluster does not exist")
        state = str(cluster.get("state") or "").upper()
        if state not in _SERVING_STATES:
            raise SafeChangeLiveConfigurationError(
                f"{_LABEL} source cluster is not ready (state {state or 'unknown'})")
        if str(cluster.get("databaseVersion") or "") != self.config.expected_database_version:
            raise SafeChangeLiveConfigurationError(f"{_LABEL} source PostgreSQL version changed")
        project, region, _cluster = _cluster_name(cluster)
        if (project, region) != (self.config.project_id, self.config.region):
            raise SafeChangeLiveConfigurationError(
                f"{_LABEL} source is outside the installation's project and region")
        backup = cluster.get("continuousBackupConfig")
        if not (isinstance(backup, Mapping) and backup.get("enabled")):
            raise SafeChangeLiveConfigurationError(
                f"{_LABEL} source has no point-in-time restore window")
        network = cluster.get("networkConfig")
        if not (isinstance(network, Mapping) and network.get("network")):
            raise SafeChangeLiveConfigurationError(f"{_LABEL} source cluster names no network")
        primary = await self._call(self._api.get_instance, self.config.region,
                                   self.config.source_cluster, self.config.source_instance)
        if primary is None:
            raise SafeChangeLiveConfigurationError(f"{_LABEL} source primary does not exist")
        if str(primary.get("state") or "").upper() not in _SERVING_STATES:
            raise SafeChangeLiveConfigurationError(
                f"{_LABEL} source primary is not ready "
                f"(state {str(primary.get('state') or '').upper() or 'unknown'})")
        if not primary.get("publicIpAddress"):
            raise SafeChangeLiveConfigurationError(
                f"{_LABEL} source primary has no public address; the lane dials it there")
        self._source_network = dict(network)
        self._source_primary = dict(primary)
        return cluster

    async def preflight(self, plan: SafeChangePlan) -> Mapping[str, object]:
        self._assert_plan(plan)
        cluster = await self._source()
        assert self._source_primary is not None
        backup = cluster.get("continuousBackupConfig") or {}
        machine = self._source_primary.get("machineConfig") or {}
        return {
            "capability": "native_pitr_restore",
            "source_cluster": self.config.source_cluster,
            "database_version": str(cluster.get("databaseVersion") or ""),
            "cpu_count": int(machine.get("cpuCount") or 0),
            "recovery_window_days": int(backup.get("recoveryWindowDays") or 0),
            # The restore request is the eligibility test (FINDINGS 25, 31); nothing is read first.
            "eligibility": "the restore request itself",
            "authorized_networks": len(self.config.authorized_networks),
            "region": self.config.region,
        }

    # Labels and ownership ------------------------------------------------------------------------

    def _labels(self, plan: SafeChangePlan) -> dict[str, str]:
        """Every label the copy carries: the project's policy labels first, the lease's date if a
        label carries it, then the installation's own last, so a policy label can't take one over.
        Values pass through the label grammar (`expires-at` is epoch seconds, decision 13)."""

        labels: dict[str, str] = {}
        for name, value in self.config.policy_labels:
            labels[name] = label_value(value)
        if self.config.lease_date_label:
            labels[self.config.lease_date_label] = plan.scope.expires_at[:10]
        expiry = datetime.fromisoformat(plan.scope.expires_at.replace("Z", "+00:00"))
        labels.update({
            _TAG_RUN_ID: label_value(plan.scope.run_id),
            _TAG_OWNER: label_value(plan.scope.owner),
            _TAG_EXPIRY: lease_label_value(expiry),
            _TAG_SOURCE: label_value(plan.source_id),
            _TAG_PROVIDER: plan.provider.value,
            _TAG_MANAGED_BY: _SAFE_CHANGE_MANAGER,
            **{name: label_value(value) for name, value in self.extra_labels.items()},
        })
        return labels

    def _labels_contradict(self, plan: SafeChangePlan, labels: Mapping[str, str]) -> bool:
        """Whether a copy's labels say it belongs to someone else.

        Ownership rests on the copy's deterministic name (it carries the run ID) in the
        installation's project and region; a label that is merely missing proves nothing either
        way, and one naming a different run, provider or manager is a refusal. Terraform's own
        ``managed-by`` is the installation's, and allowed.
        """

        run = labels.get(_TAG_RUN_ID)
        provider = labels.get(_TAG_PROVIDER)
        manager = labels.get(_TAG_MANAGED_BY)
        if run and run != label_value(plan.scope.run_id):
            return True
        if provider and provider != plan.provider.value:
            return True
        if manager and manager not in (_SAFE_CHANGE_MANAGER, MANAGED_BY, "terraform"):
            return True
        return any(labels.get(key) not in (None, label_value(value))
                   for key, value in self.extra_labels.items())

    @staticmethod
    def primary_name(cluster: str) -> str:
        """The copy's primary instance, one standing name per copy (the inventory lists it)."""

        return f"{cluster}-primary"

    async def inspect_artifact(self, plan: SafeChangePlan) -> ArtifactInspection | None:
        self._assert_plan(plan)
        # The copy reads absent only once no restore request into it is still on its way.
        await self._settle_restores()
        return await self._read_copy(plan)

    async def _settle_restores(self) -> None:
        """Wait for the restore requests stopped lanes left on their way, within
        `request_settle_seconds`.

        Once a request has answered, a copy Google accepted stands under the copy's name, where the
        read that follows finds it and cleanup deletes it. A request still unanswered at the bound
        has an outcome nobody knows yet, so the copy's absence is unproven: cleanup is refused and
        stays pending, and its next attempt waits again.
        """

        in_flight = [request for request in self._restores_in_flight if not request.done()]
        if not in_flight:
            return
        _answered, unanswered = await asyncio.wait(
            in_flight, timeout=self.config.request_settle_seconds)
        if unanswered:
            raise SafeChangeControlPlaneError(
                f"{_LABEL} restore request sent before the lane stopped has not answered within "
                f"{self.config.request_settle_seconds:.0f} s; cleanup cannot report the copy gone")

    async def _read_copy(self, plan: SafeChangePlan) -> ArtifactInspection | None:
        """The copy as AlloyDB has it now, by its name: `inspect_artifact` without the wait."""

        cluster = await self._call(self._api.get_cluster, self.config.region, plan.artifact_id)
        if cluster is None:
            return None
        project, region, cluster_id = _cluster_name(cluster)
        labels = _labels_of(cluster)
        owned = ((project, region, cluster_id)
                 == (self.config.project_id, self.config.region, plan.artifact_id)
                 and not self._labels_contradict(plan, labels))
        cluster_state = str(cluster.get("state") or "").upper()
        primary = None
        if cluster_state not in _BEING_DELETED:
            primary = await self._call(self._api.get_instance, self.config.region,
                                       plan.artifact_id, self.primary_name(plan.artifact_id))
        if primary is not None:
            state = str(primary.get("state") or "").upper()
            endpoint = str(primary.get("publicIpAddress") or "")
            machine = primary.get("machineConfig") or {}
            sku = (f"{int(machine.get('cpuCount') or 0)} vCPU "
                   f"{primary.get('availabilityType') or ''}")
        else:
            # A restored cluster serves nothing until its primary exists: AlloyDB's own word for
            # a cluster with no instance is READY, which would read as servable here.
            state = cluster_state if cluster_state not in _SERVING_STATES else "NO_PRIMARY"
            endpoint, sku = "", ""
        return ArtifactInspection(
            artifact_id=cluster_id,
            provider=self.provider,
            source_id=plan.source_id if owned else labels.get(_TAG_SOURCE, ""),
            run_id=plan.scope.run_id if owned else labels.get(_TAG_RUN_ID, ""),
            owner=plan.scope.owner if owned else "",
            state=state,
            gcp_project_id=project or None,
            gcp_region=region or None,
            metadata={
                "endpoint": endpoint,
                "port": PORT,
                "restore_type": "pitr",
                "sku": sku.strip(),
                "instance": self.primary_name(plan.artifact_id) if primary is not None else "",
            },
        )

    # The copy -------------------------------------------------------------------------------------

    async def create_isolated(self, plan: SafeChangePlan, report) -> ArtifactInspection:
        return await self._restore_copy(plan, report, point=None)

    def _primary_body(self, plan: SafeChangePlan) -> dict[str, Any]:
        """The copy's primary: the source primary's shape, flags and networks (the restore carries
        none of them, design 6.2), public address on, TLS required, the pool off. It asks for the
        zone the source reports, else the installation's (the runners'). The sources report none:
        AlloyDB placed each in a zone of the region itself (FINDINGS 75)."""

        assert self._source_primary is not None
        source = self._source_primary
        flags = {str(key): str(value)
                 for key, value in (source.get("databaseFlags") or {}).items()}
        # Every public-IP instance must carry it (FINDINGS 9); the source does, and a copy of a
        # source that somehow lost it is refused by AlloyDB, so it is set either way.
        flags["password.enforce_complexity"] = "on"
        networks = source.get("networkConfig") or {}
        authorized = [str(entry.get("cidrRange"))
                      for entry in networks.get("authorizedExternalNetworks") or []
                      if isinstance(entry, Mapping) and entry.get("cidrRange")]
        if not authorized:
            authorized = list(self.config.authorized_networks)
        machine = source.get("machineConfig") or {}
        return {
            "instanceType": "PRIMARY",
            "machineConfig": {"cpuCount": int(machine.get("cpuCount") or 2)},
            "availabilityType": str(source.get("availabilityType") or "ZONAL"),
            "gceZone": str(source.get("gceZone") or self.config.zone),
            "databaseFlags": flags,
            "networkConfig": {
                "enablePublicIp": True,
                "enableOutboundPublicIp": False,
                "authorizedExternalNetworks": [{"cidrRange": cidr} for cidr in authorized],
            },
            "clientConnectionConfig": {
                "requireConnectors": False,
                "sslConfig": {"sslMode": "ENCRYPTED_ONLY"},
            },
            "labels": self._labels(plan),
        }

    async def _restore_copy(
        self, plan: SafeChangePlan, report, *, point: datetime | None
    ) -> ArtifactInspection:
        """Restore the source to `point` (None: the newest point AlloyDB accepts), then create the
        copy's primary.

        Round 2 (`point` None) asks for now minus `newest_point_lag_seconds` and steps back on a
        refusal; Round 3 (`point` fixed) asks for its point again until AlloyDB can serve it or the
        bound passes, because moving the recovery point would change what the round proves.
        """

        self._assert_plan(plan)
        if self._source_network is None or self._source_primary is None:
            await self._source()  # preflight normally cached both
        assert self._source_network is not None
        started = self._clock()
        lag = self.config.newest_point_lag_seconds
        refusals = 0
        reported = False
        cluster_body = {"networkConfig": dict(self._source_network), "labels": self._labels(plan)}
        while True:
            asked = point if point is not None else self._now() - timedelta(seconds=lag)
            try:
                operation = await self._send_restore(plan, asked, cluster_body)
            except GcpError as exc:
                # A point AlloyDB refuses before it starts the operation comes back here with the
                # same codes as one it refuses inside it.
                if not _point_refused(exc.code or ""):
                    raise SafeChangeControlPlaneError(
                        f"{_LABEL} control plane refused a request "
                        f"({exc.code or exc.status})") from exc
                status, payload = "Failed", {"status": exc.code, "message": str(exc)}
            else:
                if not reported:
                    await report(f"{_LABEL} point-in-time restore request accepted",
                                 "AlloyDB.Clusters.Restore")
                    reported = True
                status, payload = await self._wait(operation,
                                                   bound_seconds=self.config.restore_bound_seconds,
                                                   what="restore")
            if status == "Succeeded":
                break
            code, message = _status_of(payload)
            if not _point_refused(code):
                raise SafeChangeControlPlaneError(
                    f"{_LABEL} restore failed ({code or 'unknown'})")
            if point is None:
                refusals += 1
                if (refusals >= STEP_BACK_ATTEMPTS
                        or self._clock() - started >= self.config.restore_bound_seconds):
                    raise SafeChangeControlPlaneError(
                        f"{_LABEL} refused every point in time asked for, back to "
                        f"{lag:.0f} s ago ({code})")
                farther = lag * STEP_BACK_FACTOR
                await report(f"{_LABEL} refused a restore to {lag:.0f} s ago; asking for "
                             f"{farther:.0f} s ago", "AlloyDB.Clusters.Restore")
                lag = farther
                continue
            if self._clock() - started >= self.config.restore_not_ready_bound_seconds:
                raise SafeChangeControlPlaneError(
                    f"{_LABEL} could not serve a restore to the recovery point yet ({code})")
            await report(f"{_LABEL} could not serve the recovery point yet; asking again in "
                         f"{self.config.restore_retry_seconds:.0f} s", "AlloyDB.Clusters.Restore")
            await self._sleep(self.config.restore_retry_seconds)
        await report(f"Creating the copy's primary instance: the source's shape, flags and "
                     f"{len(self.config.authorized_networks)} authorized networks in one call",
                     "AlloyDB.Instances.Create")
        operation = await self._write_when_queued(
            self._api.create_instance, self.config.region, plan.artifact_id,
            self.primary_name(plan.artifact_id), self._primary_body(plan),
            bound_seconds=self.config.instance_bound_seconds)
        status, payload = await self._wait(operation,
                                           bound_seconds=self.config.instance_bound_seconds,
                                           what="primary instance")
        if status != "Succeeded":
            code, _message = _status_of(payload)
            raise SafeChangeControlPlaneError(
                f"{_LABEL} copy's primary instance failed ({code or 'unknown'})")
        artifact = await self.inspect_artifact(plan)
        if artifact is None:
            raise SafeChangeControlPlaneError(f"{_LABEL} restore disappeared after creation")
        if not artifact.owner:
            raise SafeChangeControlPlaneError(f"{_LABEL} restore is not an owned copy")
        if artifact.state not in _SERVING_STATES:
            raise SafeChangeControlPlaneError(
                f"{_LABEL} restore is not a ready copy (state {artifact.state or 'unknown'})")
        return artifact

    async def _send_restore(self, plan: SafeChangePlan, asked: datetime,
                            cluster_body: Mapping[str, Any]) -> Any:
        """One restore request, sent from a worker thread by the same `asyncio.to_thread` await.

        Cancelling the lane (a towel, or its bound) cannot stop a request whose thread has begun,
        and Google may accept it after cleanup's first read of the copy's name. So a request the
        lane stops waiting for is kept in `_restores_in_flight` until it answers, and cleanup reads
        the copy only after that (`_settle_restores`). A request whose thread had not begun is
        never sent.
        """

        sent: concurrent.futures.Future[Any] = concurrent.futures.Future()

        def send() -> Any:
            if not sent.set_running_or_notify_cancel():
                return None  # the lane stopped before this thread began: nothing is sent
            try:
                operation = self._api.restore_cluster(
                    self.config.region, plan.artifact_id,
                    source_cluster=self.config.source_cluster, point_in_time=asked,
                    cluster_body=cluster_body)
            except BaseException as exc:
                sent.set_exception(exc)
                raise
            sent.set_result(operation)
            return operation

        try:
            return await asyncio.to_thread(send)
        except asyncio.CancelledError:
            if not sent.cancel():
                in_flight = asyncio.wrap_future(sent)
                self._restores_in_flight.add(in_flight)
                in_flight.add_done_callback(self._restore_answered)
            raise

    def _restore_answered(self, in_flight: asyncio.Future[Any]) -> None:
        self._restores_in_flight.discard(in_flight)
        if not in_flight.cancelled():
            in_flight.exception()  # read here: the stopped lane is not there to read a refusal

    # Connections ----------------------------------------------------------------------------------

    async def _secret(self) -> str:
        """The clusters' password, read from Secret Manager once per adapter, off any clock that
        matters (the first connection's retries dwarf one read)."""

        if self._cached_password is None:
            self._cached_password = str(await self._call(self._password))
        return self._cached_password

    async def _connect(self, host: str) -> SafeChangeSqlConnection:
        if not host:
            raise SafeChangeLiveConfigurationError(
                f"{_LABEL} control plane did not return a database endpoint")
        target = DatabaseTarget(host=host, port=PORT, database=self.config.database,
                                credentials=DatabaseCredentials(self.config.admin_login,
                                                                await self._secret()))
        deadline = self._clock() + self.config.connection_ready_timeout_seconds
        while True:
            try:
                return await _fresh_tls_connection(
                    target, connector=self._connector,
                    connect_timeout_seconds=self.config.connect_timeout_seconds, label=_LABEL)
            except DataPlaneConnectionRefusedError as exc:
                sqlstate = exc.sqlstate
                if not (sqlstate is None or sqlstate.startswith("08") or sqlstate == "57P03"):
                    raise
                last: BaseException = exc
            except (OSError, TimeoutError) as exc:
                last = exc
            if self._clock() >= deadline:
                raise SafeChangeControlPlaneError(
                    f"{_LABEL} data-plane endpoint did not become reachable") from last
            await self._sleep(self.config.poll_interval_seconds)

    async def connect_source(self, plan: SafeChangePlan) -> SafeChangeSqlConnection:
        self._assert_plan(plan)
        await self._source()
        assert self._source_primary is not None
        return await self._connect(str(self._source_primary.get("publicIpAddress") or ""))

    async def connect_isolated(
        self, plan: SafeChangePlan, artifact: ArtifactInspection
    ) -> SafeChangeSqlConnection:
        current = await self.inspect_artifact(plan)
        if current is None or not current.owner or current.artifact_id != artifact.artifact_id:
            raise SafeChangeLiveConfigurationError(f"{_LABEL} copy is no longer the owned one")
        return await self._connect(str(current.metadata.get("endpoint") or ""))

    # Deletion -------------------------------------------------------------------------------------

    async def delete_isolated(
        self, plan: SafeChangePlan, artifact: ArtifactInspection, report
    ) -> None:
        current = await self.inspect_artifact(plan)
        if current is None:
            return
        if not current.owner or current.run_id != plan.scope.run_id:
            raise SafeChangeLiveConfigurationError(
                f"{_LABEL} refused to delete a copy this installation does not own")
        deadline = self._clock() + self.config.delete_bound_seconds
        if current.state in _BEING_DELETED:
            # Already on its way out (a towel's abandon, or a crashed bout's): a second delete would
            # be refused for the operation already running, so the copy is waited out.
            await report(f"The {_LABEL} copy is already being deleted; waiting for it to go",
                         "AlloyDB.Clusters.Get")
            await self._wait_gone(plan, deadline)
            return
        await report(f"Deleting the owned {_LABEL} copy, its primary with it",
                     "AlloyDB.Clusters.Delete")
        operation = await self._write_when_queued(
            self._api.delete_cluster, self.config.region, plan.artifact_id, force=True,
            bound_seconds=self.config.delete_bound_seconds)
        if operation is None:
            return  # gone between the inspection and the delete
        status, payload = await self._wait(
            operation, bound_seconds=max(deadline - self._clock(), self.config.queue_retry_seconds),
            what="copy's delete")
        if status != "Succeeded":
            code, _message = _status_of(payload)
            raise SafeChangeControlPlaneError(
                f"{_LABEL} copy's delete failed ({code or 'unknown'})")
        await self._wait_gone(plan, deadline)

    async def _wait_gone(self, plan: SafeChangePlan, deadline: float) -> None:
        """Until the copy reads absent: a cluster id is free again only then."""

        while await self._call(self._api.get_cluster, self.config.region,
                               plan.artifact_id) is not None:
            if self._clock() >= deadline:
                raise SafeChangeControlPlaneError(
                    f"{_LABEL} still listed the copy {self.config.delete_bound_seconds:.0f} s "
                    "after its delete")
            await self._sleep(self.config.poll_interval_seconds)

    async def abandon_isolated(self, plan: SafeChangePlan) -> None:
        """Issue the delete of a cancelled lane's copy and return at once."""

        self._assert_plan(plan)
        # Without waiting for a restore request still on its way: cleanup waits for that one.
        current = await self._read_copy(plan)
        if current is None or not current.owner or current.run_id != plan.scope.run_id:
            return
        if current.state in _BEING_DELETED:
            return
        try:
            await asyncio.to_thread(self._api.delete_cluster, self.config.region,
                                    plan.artifact_id, force=True)
        except GcpError:
            # Best effort inside a short shield: the next Prepare finds the copy by name and
            # deletes it, and the inventory lists it until then.
            return
