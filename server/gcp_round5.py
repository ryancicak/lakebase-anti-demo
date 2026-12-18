"""Round 5's engine on Google Cloud: AWS's engine and warm provider, with AlloyDB as the competitor.

`build_gcp_connection_spike_engine` is `build_connection_spike_live_engine` for the GCP seal
(`Round5GcpResources`): the same `LiveConnectionSpikeEngine`, with Google's setup orchestrator
(AlloyDB's managed pool timed at the bell, `gcp_round5_pool`) and lane adapters (the metadata
request channel where SSM was, `gcp_round5_runner.RunnerChannel`).

`GcpRound5WarmProvider` is `LiveRound5WarmProvider` with one variant, `Round5Variant.ALLOYDB`, as
`azure_round5_engine.AzureRound5WarmProvider` is with Azure's. Its warm failures are classified as
AWS's are, under the same codes, so the coordinator retries or blocks the same way.

**The transport** (the App's side of the control plane): SQS FIFO's SendMessage, on Pub/Sub. Each
control event goes to its lane's topic with the ordering key ``<lane>-<job>`` (a message group's
order) and the event's ID as an attribute (the runner's agent reads events by ID and sequence, so a
resend lands as a duplicate it already settled). The runners pull their lane's subscription
(`runner/gcp_io.py`).

**The arm's Lakebase wake** (`gcp_lakebase_wake`): the setup orchestrator's `prepare` wakes the r5
Lakebase endpoint before the bell and holds it awake (`gcp_round5_pool.LakebaseWake`), over one
connection to its sealed direct host as the App's own Lakebase login, TLS verify-full.

Three AWS names stay on inside AWS's protocol, never on a screen: the competitor's credential is
``rds`` to the harness, its timed setup's journal kind is ``rds_proxy``, and the runner's capacity
class is ``c7i.2xlarge``, the harness's name for the 8 vCPU / 16 GiB its model sizes. Google's
``c3-highcpu-8`` (`capacity.GCP_ROUND5_RUNNER_SIZE`) is that shape.
"""

from __future__ import annotations

import asyncio
import base64
import gzip
import hashlib
import json
import logging
import os
from collections.abc import Awaitable, Callable, Mapping, Sequence
from dataclasses import dataclass
from datetime import UTC, datetime, timedelta
from typing import Any

from .capacity import GCP_ROUND5_RUNNER_SIZE
from .connection_spike_live import (
    DISPATCH_CAPSULE_SAFETY_SECONDS,
    FANIN_RUNNER_INSTANCE_TYPE,
    SETUP_DEADLINE_SECONDS,
    SSM_TIMEOUT_SECONDS,
    TRUST_BUNDLE_PATH,
    ConnectionSpikeCleanupError,
    ConnectionSpikeLiveConfigurationError,
    ConnectionSpikeLiveOperationError,
    ConnectionSpikeLiveSourceUnavailableError,
    ConnectionSpikeLiveSourceUnresolvedError,
    ConnectionSpikeLiveTransientError,
    ConnectionSpikeTarget,
    FanInContract,
    LiveConnectionSpikeAdapter,
    LiveConnectionSpikeEngine,
    LiveRound5WarmEngineReceipt,
    LiveRound5WarmProvider,
    Round5ResidentBindingChangedError,
    _runner_error_code,
    fanin_capacity_model_sha256,
    runner_harness_sha256,
)
from .gcp_api import PUBSUB, GcpClient, GcpError
from .gcp_manifest import Round5GcpResources
from .gcp_round5_pool import (
    WAKE_APPLICATION_NAME,
    AlloyDbPool,
    GcpConnectionSpikeSetupOrchestrator,
    GcpRound5SetupConfig,
    LakebaseWake,
    LakebaseWakeError,
    PoolGateSpec,
    check_watcher,
    gather_warm,
    run_probe,
)
from .gcp_round5_runner import (
    GCP_RUNNER_PATH,
    POOLED_PORT,
    RunnerChannel,
    RunnerInstallError,
    RunnerTimeoutError,
    gcp_runner_sha256,
    queue_address,
    run_runner_request,
    secret_identifier,
)
from .manifest import DemoManifest
from .models import CompetitorId

logger = logging.getLogger(__name__)

COMPETITOR = CompetitorId.ALLOYDB_POSTGRES
#: The harness's runner capacity class (round5_fanin.RUNNER_INSTANCE_TYPE): 8 vCPU, 16 GiB.
CAPACITY_CLASS = "c7i.2xlarge"
CAPSULE_LIFETIME_SECONDS = 3600.0
#: The AlloyDB instance's direct port: the observer and the setup requests reach it there; the
#: bout clients reach the pool on `POOLED_PORT` through the runner's shim.
DIRECT_PORT = 5432


def gcp_round5_config_sha256(baseline_sha256: str, contract_sha256: str) -> str:
    """The seal's config digest, computed as AWS's is."""

    return hashlib.sha256(json.dumps(
        {"baseline_sha256": baseline_sha256, "contract_sha256": contract_sha256},
        sort_keys=True, separators=(",", ":")).encode()).hexdigest()


def instance_resource_name(project: str, region: str, cluster: str, instance: str) -> str:
    return f"projects/{project}/locations/{region}/clusters/{cluster}/instances/{instance}"


def _gcp(manifest: DemoManifest) -> Any:
    gcp = getattr(manifest, "gcp", None)
    if gcp is None:
        raise ConnectionSpikeLiveConfigurationError("Round 5 on GCP needs the gcp section sealed")
    return gcp


def _targets(manifest: DemoManifest,
             resources: Round5GcpResources) -> tuple[ConnectionSpikeTarget, ...]:
    gcp = _gcp(manifest)
    return (
        ConnectionSpikeTarget(
            lane_id="lakebase", secret_arn="", endpoint_host=resources.lakebase_pooled_host,
            credential_host=resources.lakebase_direct_host,
            credential_sha256=resources.lakebase_credential_sha256,
            observer_credential_sha256=resources.lakebase_observer_credential_sha256),
        ConnectionSpikeTarget(
            # The endpoint is the instance's own private address: the pooled path is this host,
            # on 6432, which the runner's shim gives the bout clients.
            lane_id="competitor",
            secret_arn=secret_identifier(gcp.region, resources.competitor_master_secret),
            endpoint_host=resources.instance_private_ip,
            credential_host=resources.instance_private_ip,
            competitor_id=COMPETITOR.value, competitor_target_id=resources.instance,
            competitor_resource_id=instance_resource_name(
                gcp.project_id, gcp.region, resources.cluster, resources.instance),
            credential_sha256=resources.competitor_credential_sha256,
            observer_credential_sha256=resources.competitor_observer_credential_sha256),
    )


@dataclass(frozen=True)
class GcpConnectionSpikeLiveConfig:
    """One lane's adapter inputs: what the inherited resident path and the engine read
    (`targets`, `resident_installation_id`, `runner_harness_sha256`, `runner_instance_type`,
    `trust_bundle_sha256`, `runner_instance_id`), and the VM, project and zone the channel needs.
    """

    targets: tuple[ConnectionSpikeTarget, ...]
    #: The lane's runner VM, by name: the channel's target, and how a leak is named.
    runner_instance_id: str
    resident_installation_id: str
    runner_harness_sha256: str
    trust_bundle_sha256: str
    project: str
    zone: str
    resident_control_queue_url: str = ""
    resident_control_secret_arn: str = ""
    runner_vm_size: str = GCP_ROUND5_RUNNER_SIZE
    runner_instance_type: str = CAPACITY_CLASS
    runner_path: str = GCP_RUNNER_PATH
    trust_bundle_path: str = str(TRUST_BUNDLE_PATH)
    command_timeout_seconds: float = SSM_TIMEOUT_SECONDS
    contract_sha256: str = ""

    def __post_init__(self) -> None:
        if len(self.targets) != 2 or len({target.lane_id for target in self.targets}) != 2:
            raise ConnectionSpikeLiveConfigurationError(
                "Round 5 requires two distinct, sealed target lanes")
        if (not self.runner_instance_id.strip() or not self.resident_installation_id.strip()
                or not self.project.strip() or not self.zone.strip()):
            raise ConnectionSpikeLiveConfigurationError(
                "Round 5's GCP runner VM, project, zone and installation identity are required")
        if self.runner_instance_type != CAPACITY_CLASS:
            raise ConnectionSpikeLiveConfigurationError(
                "Round 5's runner capacity class is the harness's own")


def gcp_lane_config(manifest: DemoManifest, lane: str) -> GcpConnectionSpikeLiveConfig:
    resources = manifest.require_gcp_round5_resources()
    if gcp_round5_config_sha256(resources.baseline_sha256,
                                resources.contract_sha256) != resources.config_sha256:
        raise ConnectionSpikeLiveConfigurationError(
            "Round 5 runtime configuration does not match its sealed digest")
    gcp = _gcp(manifest)
    lakebase = lane == "lakebase"
    return GcpConnectionSpikeLiveConfig(
        targets=_targets(manifest, resources),
        runner_instance_id=(resources.lakebase_runner_vm if lakebase
                            else resources.competitor_runner_vm),
        resident_installation_id=(getattr(manifest, "installation_id", None)
                                  or manifest.run_id),
        runner_harness_sha256=resources.runner_harness_sha256,
        trust_bundle_sha256=resources.trust_bundle_sha256,
        project=gcp.project_id,
        zone=gcp.zone,
        resident_control_queue_url=queue_address(
            gcp.project_id,
            resources.lakebase_control_subscription if lakebase
            else resources.competitor_control_subscription),
        resident_control_secret_arn=secret_identifier(
            gcp.region,
            resources.lakebase_control_secret if lakebase else resources.competitor_control_secret),
        runner_vm_size=resources.runner_machine_type,
        contract_sha256=resources.contract_sha256,
    )


def gcp_setup_config(manifest: DemoManifest) -> GcpRound5SetupConfig:
    resources = manifest.require_gcp_round5_resources()
    gcp = _gcp(manifest)
    return GcpRound5SetupConfig(
        baseline_sha256=resources.baseline_sha256,
        deterministic_name_prefix=f"anti-demo-{manifest.run_id}"[:40],
        lakebase_pooled_host=resources.lakebase_pooled_host,
        lakebase_credential_sha256=resources.lakebase_credential_sha256,
        competitor_credential_sha256=resources.competitor_credential_sha256,
        proxy_secret_arn=secret_identifier(gcp.region, resources.competitor_master_secret),
        competitor_target_id=resources.instance,
        competitor_resource_id=instance_resource_name(
            gcp.project_id, gcp.region, resources.cluster, resources.instance),
        competitor_host=resources.instance_private_ip,
        runner_vm_names={"lakebase": resources.lakebase_runner_vm,
                         "competitor": resources.competitor_runner_vm},
    )


def gate_spec(manifest: DemoManifest) -> PoolGateSpec:
    """The runner's gate: the pool on the instance's private address, as the cluster's admin."""

    resources = manifest.require_gcp_round5_resources()
    gcp = _gcp(manifest)
    cluster = gcp.clusters.get("r5")
    if cluster is None:
        raise ConnectionSpikeLiveConfigurationError("Round 5 on GCP needs the r5 cluster sealed")
    return PoolGateSpec(host=resources.instance_private_ip, port=POOLED_PORT,
                        dbname=manifest.databricks.database, project=gcp.project_id,
                        secret_id=resources.competitor_master_secret,
                        username=cluster.admin_login)


# The arm's Lakebase wake ------------------------------------------------------------------------


def endpoint_current_state(endpoint: Any) -> str:
    """``status.current_state`` off an SDK endpoint or its JSON, as ACTIVE, IDLE, INIT, DEGRADED."""

    status = (endpoint.get("status") if isinstance(endpoint, Mapping)
              else getattr(endpoint, "status", None))
    state = (status.get("current_state") if isinstance(status, Mapping)
             else getattr(status, "current_state", None))
    return str(getattr(state, "value", state) or "").upper() or "UNKNOWN"


def _public_roots() -> str:
    """The public CA roots the endpoint's certificate chains to, as the runners verify it (the
    runner VM's own bundle, `gcp_round5_runner.SYSTEM_CA_BUNDLE`, holds the same Mozilla set)."""

    try:
        import certifi
    except ImportError as exc:
        raise LakebaseWakeError(
            "Round 5's Lakebase wake has no CA bundle to verify the endpoint with") from exc
    return certifi.where()


def gcp_lakebase_wake(
    manifest: DemoManifest,
    *,
    environment: Mapping[str, str] | None = None,
    provider: Any | None = None,
    workspace: Any | None = None,
    connector: Callable[..., Awaitable[Any]] | None = None,
) -> LakebaseWake:
    """The arm's Lakebase wake as this process makes it.

    One connection to the r5 endpoint's sealed direct host, TLS verify-full, as the App's own
    Lakebase login (`_ensure_lakebase_app_roles` makes it on the r5 branch in the GCP setup's Round
    5 step), or the operator's on a laptop (the round's own `_round_lakebase_provider`). The
    endpoint's state is the Postgres API's, read with the same identity rule as the App's
    `fresh_lakebase_host`. `provider`, `workspace` and `connector` are the seams the tests fake.
    """

    from . import lifecycle
    from .gcp_runtime import _app_mode

    env = os.environ if environment is None else environment
    resources = manifest.require_gcp_round5_resources()
    gcp = _gcp(manifest)
    endpoint_name = lifecycle._round_lakebase_binding(manifest, 5).endpoint_name
    deployed = _app_mode(env)
    if provider is None:
        if deployed:
            from .targets import LakebaseCredentialProvider

            round4 = getattr(manifest, "round4", None)
            client_id = str(getattr(round4, "app_service_principal_client_id", "") or "")
            if not client_id:
                raise ConnectionSpikeLiveConfigurationError(
                    "Round 5's Lakebase wake needs the App's sealed identity")
            provider = LakebaseCredentialProvider(
                endpoint=endpoint_name, profile="", database=manifest.databricks.database,
                user=client_id, expected_region=gcp.region)
        else:
            provider = lifecycle._round_lakebase_provider(manifest, 5)
    connect_with = connector
    if connect_with is None:
        import psycopg

        connect_with = psycopg.AsyncConnection.connect
    direct_host = resources.lakebase_direct_host

    async def connect() -> Any:
        material = await provider.connection_material()
        if material.host != direct_host:
            raise LakebaseWakeError(
                "Round 5's Lakebase control plane names another direct host than the seal's")
        return await connect_with(
            host=material.host, port=material.port, dbname=material.database,
            user=material.user, password=material.password, sslmode="verify-full",
            sslrootcert=_public_roots(), application_name=WAKE_APPLICATION_NAME,
            connect_timeout=10, autocommit=True)

    workspaces: list[Any] = [] if workspace is None else [workspace]

    def endpoint_state() -> str:
        if not workspaces:
            from databricks.sdk import WorkspaceClient

            workspaces.append(WorkspaceClient() if deployed
                              else WorkspaceClient(profile=manifest.databricks.profile))
        return endpoint_current_state(workspaces[0].postgres.get_endpoint(endpoint_name))

    return LakebaseWake(connect=connect, endpoint_state=endpoint_state)


# The lane adapter ------------------------------------------------------------------------------


@dataclass(frozen=True)
class GcpDispatchCapsule:
    """The inherited dispatch checks' "clients": a window, and no AWS client in it."""

    expires_at: datetime
    rds: None = None


class GcpConnectionSpikeAdapter(LiveConnectionSpikeAdapter):
    """AWS's lane adapter, with the metadata channel for its pre-bell calls.

    Everything after the bell rides the resident transport (the control outbox to the runner's
    Pub/Sub subscription). Before the bell this replaces exactly AWS's STS capsule, SSM ping and
    EC2 description, RDS describe and the SSM-sent capacity preflight (`azure_round5_adapter`'s
    rule): the capsule is a window, the runner check is the VM running with its watcher attested,
    and the capacity preflight goes over the channel (`run_runner_request`). Bouts go resident.
    """

    def __init__(
        self,
        config: GcpConnectionSpikeLiveConfig,
        *,
        channel: RunnerChannel,
        clock: Callable[[], datetime] = lambda: datetime.now(UTC),
        **kwargs: Any,
    ) -> None:
        super().__init__(config, session_factory=None, **kwargs)  # type: ignore[arg-type]
        self._channel = channel
        self._clock = clock

    async def _assumed_clients(self, run_id: str) -> GcpDispatchCapsule:  # type: ignore[override]
        return GcpDispatchCapsule(
            expires_at=self._clock() + timedelta(seconds=CAPSULE_LIFETIME_SECONDS))

    async def _preflight_runner(self, clients: Any) -> None:
        vm = self.config.runner_instance_id
        if await check_watcher(self._channel, vm) is None:
            # AWS's "temporarily absent from SSM": retried, never a configuration fault.
            raise ConnectionSpikeLiveTransientError(
                f"Round 5's runner VM {vm} is not running with its watcher ready")

    async def _preflight_targets(self, rds: Any, *,
                                 targets: Sequence[ConnectionSpikeTarget] | None = None) -> None:
        """Nothing to describe per lane: the setup orchestrator's warm proves the instance."""

    async def execute(self, run_id: str, request: Mapping[str, object], *,
                      targets: Sequence[ConnectionSpikeTarget] | None = None) -> dict[str, object]:
        """The capacity preflight, over the channel. Bouts go resident (`execute_prepared`)."""

        if request.get("action") != "preflight":
            raise ConnectionSpikeLiveConfigurationError(
                "Round 5's GCP runners take bouts on the resident path only")
        if self._dispatch_lock.locked() or self._settlement_debt:
            raise ConnectionSpikeLiveOperationError(
                "A Round 5 runner command or unsettled prior job is already active in this app "
                "replica")
        async with self._dispatch_lock:
            self._validate_run_id(run_id)
            self._validate_request(run_id, request)
            clients = await self._assumed_clients(run_id)
            await self._preflight_runner(clients)
            encoded = base64.urlsafe_b64encode(gzip.compress(
                json.dumps(request, sort_keys=True, separators=(",", ":")).encode(),
                mtime=0)).decode()
            try:
                # Withdraw queued work, but keep the dispatch lock until a submitted
                # harness has drained, even if setup or the other lane failed.
                status, output = await run_probe(lambda cancel: run_runner_request(
                    self._channel, self.config.runner_instance_id, encoded=encoded,
                    cancel_event=cancel))
            except RunnerTimeoutError as exc:
                raise ConnectionSpikeLiveTransientError(str(exc)) from exc
            except RunnerInstallError as exc:
                raise ConnectionSpikeLiveOperationError(str(exc)) from exc
            if status != 0:
                code = _runner_error_code(output)
                # The watcher's subprocess timeout is exit 124, with its diagnostic on stderr.
                # No capacity evidence was returned. Only a later warm can supply it.
                if status == 124 or code == "request_timed_out":
                    raise ConnectionSpikeLiveTransientError(
                        "Round 5 runner capacity preflight timed out")
                raise ConnectionSpikeLiveOperationError(
                    "Round 5 runner command did not succeed"
                    + (f": the runner refused with {code}" if code else ""))
            self._require_settlement(run_id, output)
            parsed = self._parse_preflight_output(run_id, output)
            self._prepared_clients = clients  # type: ignore[assignment]
            return parsed


# The transport ---------------------------------------------------------------------------------


class PubSubPublishError(RuntimeError):
    """Pub/Sub didn't take a control event; the dispatcher retries it, as an SQS failure."""


def message_attributes(event: Any) -> dict[str, str]:
    """The two keys SQS FIFO reads off a message, in Pub/Sub's names: the ordering key is the
    message group, the event's ID rides as an attribute for the agent's own deduplication."""

    return {"ordering_key": f"{event.lane_id}-{event.job_id}", "event_id": str(event.event_id)}


def publish_ordered(api: GcpClient, topic: str, data: bytes, *, ordering_key: str,
                    attributes: Mapping[str, str]) -> str:
    """One ordered publish (a private helper over the client: `GcpClient.publish` sends no
    ordering key). Returns the message ID."""

    body = {"messages": [{
        "data": base64.b64encode(data).decode("ascii"),
        "attributes": dict(attributes),
        "orderingKey": ordering_key,
    }]}
    response = api.request("POST", f"{PUBSUB}/{api.project_path}/topics/{topic}:publish", body)
    if response.status != 200 or not isinstance(response.body, dict):
        raise PubSubPublishError(f"Pub/Sub answered topic {topic} with HTTP {response.status}")
    ids = response.body.get("messageIds") or []
    return str(ids[0]) if ids else ""


def pubsub_publisher(api: GcpClient, topics: Mapping[str, str]) -> Callable[[Any], Awaitable[None]]:
    """`publish_control` for `Round5ControlDispatcher`: one ordered publish per control event."""

    if set(topics) != {"lakebase", "competitor"} or not all(topics.values()):
        raise ValueError("Round 5's transport needs both lanes' topics")

    async def publish_control(event: Any) -> None:
        attributes = message_attributes(event)

        def send() -> None:
            try:
                publish_ordered(api, topics[event.lane_id], event.encoded_body().encode("utf-8"),
                                ordering_key=attributes["ordering_key"], attributes=attributes)
            except GcpError as error:
                raise PubSubPublishError(
                    f"Pub/Sub refused {event.lane_id}'s control event: {error}") from error

        await asyncio.to_thread(send)

    return publish_control


def gcp_round5_publisher(manifest: DemoManifest, *,
                         environment: Mapping[str, str] | None = None,
                         api: GcpClient | None = None) -> Callable[..., Any]:
    """`publish_control` for Round 5's dispatcher: each event to its lane's Pub/Sub topic."""

    from .gcp_runtime import app_gcp_client

    resources = manifest.require_gcp_round5_resources()
    client = api if api is not None else app_gcp_client(manifest, environment=environment)
    return pubsub_publisher(client, {"lakebase": resources.lakebase_control_topic,
                                     "competitor": resources.competitor_control_topic})


# The engine --------------------------------------------------------------------------------------


def build_gcp_connection_spike_engine(
    manifest: DemoManifest,
    *,
    api: GcpClient,
    channel: RunnerChannel,
    pool: AlloyDbPool,
    journal: Any,
    fence: Any,
    fresh_lakebase_host: Any,
    resident_transport: Any,
    lakebase_wake: LakebaseWake,
) -> LiveConnectionSpikeEngine:
    """AWS's Round 5 engine, wired to Google's setup and adapters from the GCP seal, with the arm's
    Lakebase wake (`gcp_lakebase_wake`) in the setup orchestrator."""

    resources = manifest.require_gcp_round5_resources()
    if resources.runner_harness_sha256 != runner_harness_sha256():
        raise ConnectionSpikeLiveConfigurationError(
            "Installed Round 5 runner assets do not match the sealed harness digest")
    if resources.gcp_runner_sha256 != gcp_runner_sha256():
        # The runners still run the Google files they were sealed with; the GCP setup run
        # refreshes them (gcp_round5_setup.round5_stale), as `runner refresh` does on AWS.
        raise ConnectionSpikeLiveConfigurationError(
            "Round 5's runners run other Google runner files than this App's: run the GCP "
            "setup again to refresh them")
    setup = GcpConnectionSpikeSetupOrchestrator(
        gcp_setup_config(manifest), api=api, channel=channel, pool=pool, journal=journal,
        fence=fence, fresh_lakebase_host=fresh_lakebase_host, lakebase_wake=lakebase_wake)
    adapters = {
        lane: GcpConnectionSpikeAdapter(gcp_lane_config(manifest, lane), channel=channel,
                                        resident_transport=resident_transport)
        for lane in ("lakebase", "competitor")
    }
    return LiveConnectionSpikeEngine(adapters["lakebase"], lane_adapters=adapters,
                                     setup_orchestrator=setup, warm_gather=gather_warm)


def build_gcp_round5_engine(manifest: DemoManifest, *, journal: Any, fence: Any,
                            fresh_lakebase_host: Any, resident_transport: Any,
                            environment: Mapping[str, str] | None = None,
                            api: GcpClient | None = None) -> LiveConnectionSpikeEngine:
    """Round 5's engine on GCP: AWS's engine with Google's setup and lane adapters.

    The App's Google client is its Unity Catalog service credential's; on a laptop it is gcloud's
    (`gcp_runtime.app_gcp_client`). The pool's gate runs on the competitor's runner. The arm wakes
    the r5 Lakebase endpoint as the App's own Lakebase login (`gcp_lakebase_wake`).
    """

    from .gcp_runtime import app_gcp_client

    env = os.environ if environment is None else environment
    client = api if api is not None else app_gcp_client(manifest, environment=env)
    resources = manifest.require_gcp_round5_resources()
    gcp = _gcp(manifest)
    channel = RunnerChannel(client, zone=gcp.zone)
    pool = AlloyDbPool(client, region=gcp.region, cluster=resources.cluster,
                       instance=resources.instance, channel=channel,
                       competitor_runner_vm=resources.competitor_runner_vm,
                       gate_spec=gate_spec(manifest))
    return build_gcp_connection_spike_engine(
        manifest, api=client, channel=channel, pool=pool, journal=journal, fence=fence,
        fresh_lakebase_host=fresh_lakebase_host, resident_transport=resident_transport,
        lakebase_wake=gcp_lakebase_wake(manifest, environment=env))


# The warm provider -----------------------------------------------------------------------------


class GcpRound5WarmProvider(LiveRound5WarmProvider):
    """AWS's warm provider with Google's one competitor variant."""

    #: How long before a READY capsule's launch-margin cliff the coordinator's keep-alive starts
    #: refreshing it (AWS and Azure state nothing and get the 60 s
    #: `round5_warm.RUNNER_CREDENTIAL_REFRESH_LEAD_SECONDS`). Google's refresh checks each
    #: lane's watcher, then asks the competitor runner's gate for the database-only proof.
    #: They share a guest-read budget per VM. A refresh took about 66 to 70 s on the live
    #: installation before the watcher checks were shared (FINDINGS 64), so a
    #: 60 s lead lets the capsule pass its cliff 6 to 10 s before the new one is published. 240 s
    #: is about three and a half times that refresh, and still far inside a capsule's launchable
    #: life (its control context's 3600 s less the 1860 s launch margin: 29 minutes), so a
    #: refresh never chases its own tail.
    credential_refresh_lead_seconds = 240.0

    def _variant_engine(self) -> LiveConnectionSpikeEngine | None:
        return self._engines.get(COMPETITOR.value)

    @staticmethod
    def _retryable(error: BaseException) -> bool:
        """AWS's taxonomy, with Google's own failures in passing beside it.

        A runner that gave no timely answer, a Google API that timed out, throttled (429),
        was busy (409) or answered from its gateway or the service behind it (5xx); and the
        network under either. A refusal or malformed answer still fails closed.
        """

        if LiveRound5WarmProvider._retryable(error):
            return True
        current: BaseException | None = error
        seen: set[int] = set()
        while current is not None and id(current) not in seen:
            seen.add(id(current))
            if isinstance(current, RunnerTimeoutError):  # also through the pooled gate's wrapper
                return True
            if isinstance(current, GcpError) and (
                current.status is None or current.status in (408, 409, 429) or current.status >= 500
            ):
                return True
            if isinstance(current, OSError):  # urllib's URLError, socket timeouts
                return True
            current = current.__cause__
        return False

    @staticmethod
    def _classified(exc: BaseException, generation: int, requires_cleaned_bout: bool,
                    retryable: Callable[[BaseException], bool]) -> BaseException:
        """AWS's warm-failure taxonomy (`LiveRound5WarmProvider.prepare`), code for code."""

        from .manager import operator_diagnosis
        from .round5_warm import BlockedWarmError, RetryableWarmError

        diagnosis = operator_diagnosis(exc)
        if isinstance(exc, ConnectionSpikeLiveSourceUnresolvedError):
            logger.warning("round5_warm_source_unresolved generation=%s diagnosis=%s",
                           generation, diagnosis)
            return RetryableWarmError("warm_source_unresolved")
        if isinstance(exc, ConnectionSpikeLiveSourceUnavailableError):
            logger.warning("round5_warm_source_unavailable generation=%s diagnosis=%s",
                           generation, diagnosis)
            return RetryableWarmError("warm_source_unavailable")
        if isinstance(exc, ConnectionSpikeCleanupError):
            logger.warning("round5_warm_runner_settlement_unconfirmed generation=%s diagnosis=%s",
                           generation, diagnosis)
            return RetryableWarmError("warm_runner_settlement_unconfirmed")
        if retryable(exc):
            logger.warning("round5_warm_provider_retryable generation=%s diagnosis=%s",
                           generation, diagnosis)
            return RetryableWarmError("warm_provider_retryable")
        if isinstance(exc, ConnectionSpikeLiveConfigurationError):
            logger.warning("round5_warm_baseline_invalid generation=%s diagnosis=%s",
                           generation, diagnosis)
            return BlockedWarmError("warm_baseline_invalid")
        if isinstance(exc, Round5ResidentBindingChangedError) and requires_cleaned_bout:
            logger.warning("round5_warm_resident_binding_transition generation=%s diagnosis=%s",
                           generation, diagnosis)
            return RetryableWarmError("warm_resident_binding_transition")
        logger.warning("round5_warm_baseline_unexpected generation=%s diagnosis=%s",
                       generation, diagnosis)
        return BlockedWarmError("warm_baseline_unexpected")

    async def prepare(self, *, generation: int, coordinator_fence: int, process_epoch: str,
                      broker_epoch: str, warm_attempt_token: str,
                      requires_cleaned_bout: bool) -> object:
        from .round5_warm import BlockedWarmError, Round5Variant

        del process_epoch
        self._requires_cleaned_bout = requires_cleaned_bout
        if not requires_cleaned_bout:
            self._cleaned_bout_id = None
        await self._check_authority()
        try:
            engine = self._factory_engine(COMPETITOR)
            receipt = await engine.warm(generation, warm_attempt_token)
        except asyncio.CancelledError:
            raise
        except Exception as exc:
            raise self._classified(exc, generation, requires_cleaned_bout,
                                   self._retryable) from exc
        boots = receipt.runner_process_boot_ids
        if (receipt.warm_attempt_token != warm_attempt_token
                or set(boots) != {"lakebase", "competitor"}
                or any((not boot) or boot == "unattested" for boot in boots.values())):
            raise BlockedWarmError("warm_ready_without_fresh_preload")
        self._engines = {COMPETITOR.value: engine}
        self._receipts = {COMPETITOR.value: receipt}
        self._credential_generation += 1
        return self._assemble_preparation(
            generation=generation, coordinator_fence=coordinator_fence, broker_epoch=broker_epoch,
            warm_attempt_token=warm_attempt_token, engines={Round5Variant.ALLOYDB: engine},
            receipts={Round5Variant.ALLOYDB: receipt})

    async def validate_ready(self, slot: object, capsule: object) -> bool:
        del capsule
        engine = self._variant_engine()
        if slot.shared_receipt is None or engine is None:
            return False
        try:
            return await engine.validate_ready_provenance(slot.shared_receipt,
                                                          slot.warm_attempt_token or "")
        except asyncio.CancelledError:
            raise
        except Exception as exc:
            from .round5_warm import RetryableWarmError

            if isinstance(exc, RetryableWarmError):
                raise
            if self._retryable(exc):
                raise RetryableWarmError("runner_provenance_probe_retryable") from exc
            return False

    async def _refreshed(self, slot: object, *, failure: str) -> tuple[Any, Any]:
        from .round5_warm import BlockedWarmError, RetryableWarmError, Round5Variant

        engine = self._variant_engine()
        if engine is None:
            raise BlockedWarmError("launch_capsule_missing")
        try:
            receipt = await engine.refresh_warm(slot.generation)
        except asyncio.CancelledError:
            raise
        except Exception as exc:
            if self._retryable(exc):
                raise RetryableWarmError("credential_refresh_retryable") from exc
            raise BlockedWarmError(failure) from exc
        return {Round5Variant.ALLOYDB: engine}, {Round5Variant.ALLOYDB: receipt}

    async def refresh_preparation(self, slot: object, capsule: object) -> object:
        del capsule
        engines, receipts = await self._refreshed(slot, failure="credential_refresh_failed")
        self._receipts = {COMPETITOR.value: next(iter(receipts.values()))}
        self._credential_generation += 1
        # The slot's broker_epoch is kept, as AWS keeps it (see its refresh_preparation).
        return self._assemble_preparation(
            generation=slot.generation, coordinator_fence=slot.coordinator_fence,
            broker_epoch=slot.broker_epoch, warm_attempt_token=slot.warm_attempt_token,
            engines=engines, receipts=receipts)

    async def refresh_capsule(self, slot: object, previous: object) -> object:
        del previous
        engines, receipts = await self._refreshed(slot, failure="credential_refresh_failed")
        self._credential_generation += 1
        return self._capsule(generation=slot.generation, coordinator_fence=slot.coordinator_fence,
                             broker_epoch=slot.broker_epoch, engines=engines, receipts=receipts)

    def _assemble_preparation(self, *, generation: int, coordinator_fence: int,
                              broker_epoch: str, warm_attempt_token: str,
                              engines: Mapping[object, LiveConnectionSpikeEngine | None],
                              receipts: Mapping[object, LiveRound5WarmEngineReceipt]) -> object:
        from .round5_warm import (
            BlockedWarmError,
            Round5RunnerReceipt,
            Round5SharedReceipt,
            Round5Variant,
            Round5WarmPreparation,
        )

        resources = self._manifest.require_gcp_round5_resources()
        runner_expiration = datetime.now(UTC) + timedelta(minutes=45)
        reference = receipts[Round5Variant.ALLOYDB]
        if reference.warm_attempt_token != warm_attempt_token:
            raise BlockedWarmError("runner_boot_identity_changed")
        harnesses = {lane: reference.arm.preflights[lane].runner_harness_sha256
                     for lane in ("lakebase", "competitor")}
        if (len(set(harnesses.values())) != 1
                or next(iter(harnesses.values())) != resources.runner_harness_sha256):
            raise BlockedWarmError("runner_harness_identity_changed")
        image_digest = next(iter(harnesses.values()))
        capacity_digest = fanin_capacity_model_sha256()
        engine = engines[Round5Variant.ALLOYDB]
        assert engine is not None
        runners = {
            lane: Round5RunnerReceipt(
                lane_id=lane,
                instance_id=(resources.lakebase_runner_vm if lane == "lakebase"
                             else resources.competitor_runner_vm),
                boot_id=reference.runner_boot_ids[lane],
                process_boot_id=reference.runner_process_boot_ids[lane],
                process_pid=engine._lane_adapters[lane]._resident_process_pid,
                instance_type=FANIN_RUNNER_INSTANCE_TYPE,
                image_sha256=image_digest,
                loaded_harness_sha256=harnesses[lane],
                capacity_model_sha256=capacity_digest,
                expires_at=runner_expiration,
            )
            for lane in ("lakebase", "competitor")
        }
        shared = Round5SharedReceipt(
            source_sha256=resources.baseline_sha256,
            config_sha256=resources.config_sha256,
            runner_image_sha256=image_digest,
            fanin_contract_sha256=FanInContract().sha256,
            capacity_model_sha256=capacity_digest,
            lakebase_binding_sha256=hashlib.sha256(
                (resources.lakebase_direct_host + "\0" + resources.lakebase_pooled_host).encode()
            ).hexdigest(),
            static_network_fixture_sha256=resources.network_sha256,
            lakebase_runner=runners["lakebase"],
            competitor_runner=runners["competitor"],
        )
        return Round5WarmPreparation(
            shared_receipt=shared,
            variants={Round5Variant.ALLOYDB: self._variant_receipt(
                Round5Variant.ALLOYDB, reference, expires_at=runner_expiration)},
            capsule=self._capsule(generation=generation, coordinator_fence=coordinator_fence,
                                  broker_epoch=broker_epoch, engines=engines, receipts=receipts),
        )

    def _variant_receipt(self, variant: object, receipt: LiveRound5WarmEngineReceipt, *,
                         expires_at: datetime) -> object:
        from .round5_warm import Round5VariantReceipt

        resources = self._manifest.require_gcp_round5_resources()
        engine = self._variant_engine()
        values = {
            "target": instance_resource_name(_gcp(self._manifest).project_id,
                                             _gcp(self._manifest).region, resources.cluster,
                                             resources.instance),
            "source": resources.instance_private_ip,
            "secret": resources.competitor_master_secret,
            "role": resources.runner_service_account,
            "auth": "SCRAM-SHA-256",
            # Decision 3, disclosed: the competitor lane's TLS encrypts and authenticates nothing.
            "tls": "require",
            "sg": resources.network_sha256,
            "subnets": resources.network_sha256,
            "vpc": resources.network_sha256,
            "request": engine._adapter.config.contract_sha256 if engine is not None else "",
        }

        def hashed(name: str) -> str:
            return hashlib.sha256(str(values[name]).encode()).hexdigest()

        # "proxy_absent": the per-bout pooler is off at warm (the managed pool at the
        # database-only start), which the setup orchestrator's warm proved and stamped.
        return Round5VariantReceipt(
            variant=variant, target_sha256=hashed("target"), source_sha256=hashed("source"),
            secret_ref_sha256=hashed("secret"), role_sha256=hashed("role"),
            auth_sha256=hashed("auth"), tls_sha256=hashed("tls"),
            security_group_sha256=hashed("sg"), subnet_sha256=hashed("subnets"),
            vpc_sha256=hashed("vpc"), proxy_absent=True,
            proxy_absence_observed_at=receipt.setup_context.observed_at,
            request_template_sha256=hashed("request"), expires_at=expires_at)

    def _capsule(self, *, generation: int, coordinator_fence: int, broker_epoch: str,
                 engines: Mapping[object, LiveConnectionSpikeEngine | None],
                 receipts: Mapping[object, LiveRound5WarmEngineReceipt]) -> object:
        from .round5_warm import Round5LaunchCapsule, Round5Variant

        engine = engines.get(Round5Variant.ALLOYDB)
        receipt = receipts[Round5Variant.ALLOYDB]
        if engine is None:
            raise ValueError("Round 5 capsule requires its variant engine")
        control_expires = receipt.setup_context.clients.expires_at
        dispatch_expires = {lane: receipt.dispatch_expires_at[lane]
                            for lane in ("lakebase", "competitor")}
        return Round5LaunchCapsule(
            generation=generation,
            coordinator_fence=coordinator_fence,
            credential_generation=self._credential_generation,
            broker_epoch=broker_epoch,
            runner_contexts=dict(dispatch_expires),
            aws_control_contexts={Round5Variant.ALLOYDB: receipt.setup_context},
            lakebase_context=receipt.setup_context,
            variant_contexts={Round5Variant.ALLOYDB: engine},
            control_expires_at=control_expires,
            dispatch_expires_at=dispatch_expires,
            expires_at=min(control_expires, *dispatch_expires.values()),
            renew_by=min(
                control_expires - timedelta(seconds=SETUP_DEADLINE_SECONDS + 60),
                *(value - timedelta(seconds=DISPATCH_CAPSULE_SAFETY_SECONDS)
                  for value in dispatch_expires.values()),
            ),
            warm_attempt_token=receipt.warm_attempt_token,
        )


__all__ = [
    "CAPACITY_CLASS",
    "COMPETITOR",
    "DIRECT_PORT",
    "GcpConnectionSpikeAdapter",
    "GcpConnectionSpikeLiveConfig",
    "GcpDispatchCapsule",
    "GcpRound5WarmProvider",
    "PubSubPublishError",
    "build_gcp_connection_spike_engine",
    "build_gcp_round5_engine",
    "endpoint_current_state",
    "gate_spec",
    "gcp_lakebase_wake",
    "gcp_lane_config",
    "gcp_round5_config_sha256",
    "gcp_round5_publisher",
    "gcp_setup_config",
    "instance_resource_name",
    "message_attributes",
    "publish_ordered",
    "pubsub_publisher",
]
