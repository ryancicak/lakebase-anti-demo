"""server/gcp_round5.py: AWS's engine and warm provider, with AlloyDB as the one competitor.

The warm provider warms one engine and seals its receipts from the GCP seal; its failures are
classified under AWS's codes. The engine factory builds AWS's `LiveConnectionSpikeEngine` from the
GCP seal, with Google's setup orchestrator and lane adapters; the transport publishes each control
event to its lane's topic in order.
"""

from __future__ import annotations

import asyncio
import base64
import gzip
import hashlib
import json
import threading
from concurrent.futures import CancelledError
from dataclasses import replace
from datetime import UTC, datetime, timedelta
from types import SimpleNamespace
from typing import Any
from unittest.mock import AsyncMock

import pytest
from test_azure_round5_setup import Fence, MemoryJournal
from test_gcp_round5_pool import FakeLakebase, wake

from server import gcp_round5_runner
from server.connection_fanin import evaluate_capacity_preflight
from server.connection_spike_live import (
    FANIN_PROTOCOL,
    FANIN_SCHEMA_VERSION,
    SAFETY_EVIDENCE_VERSION,
    WORKER_COUNT,
    ConnectionSpikeLiveConfigurationError,
    ConnectionSpikeLiveOperationError,
    ConnectionSpikeLiveSourceUnavailableError,
    FanInContract,
    LiveConnectionSpikeEngine,
    fanin_capacity_model_sha256,
    fanin_config_sha256,
    fanin_generator_sha256,
    runner_asset_sha256s,
    runner_harness_sha256,
)
from server.gcp_api import GcpError
from server.gcp_manifest import Round5GcpResources
from server.gcp_round5 import (
    CAPACITY_CLASS,
    CAPSULE_LIFETIME_SECONDS,
    GcpConnectionSpikeAdapter,
    GcpRound5WarmProvider,
    PubSubPublishError,
    build_gcp_connection_spike_engine,
    gate_spec,
    gcp_lane_config,
    gcp_round5_config_sha256,
    gcp_round5_publisher,
    gcp_setup_config,
    instance_resource_name,
    message_attributes,
    pubsub_publisher,
)
from server.gcp_round5_pool import (
    CLIENT_LIFETIME_SECONDS,
    AlloyDbPool,
    GcpConnectionSpikeSetupOrchestrator,
)
from server.gcp_round5_runner import (
    Reply,
    RunnerChannel,
    RunnerInstallError,
    RunnerTimeoutError,
    gcp_runner_sha256,
)
from server.manager import InvalidStateError, RunManager
from server.models import CompetitorId, Corner, RoundId, SessionCreate, SessionState
from server.round5_control import (
    InMemoryRound5ControlStore,
    Round5ControlDispatcher,
    Round5ControlKind,
    Round5ResidentTransport,
    Round5RunnerEvent,
    Round5RunnerEventKind,
)
from server.round5_warm import (
    GCP_ROUND5_VARIANTS,
    ROUND5_VARIANT_SETS,
    RUNNER_CREDENTIAL_REFRESH_LEAD_SECONDS,
    BlockedWarmError,
    InMemoryRound5WarmStore,
    RetryableWarmError,
    Round5Variant,
    Round5WarmCoordinator,
    Round5WarmState,
    WarmBellMarginError,
    WarmStoreConflictError,
    round5_variant,
)

NOW = datetime(2026, 11, 10, 6, 0, tzinfo=UTC)
CONTRACT = "c" * 64
BASELINE = "b" * 64
PROJECT = "example-project"
RUNNER_0 = "lad-test-i00000000000000000000-r5-runner-0"
RUNNER_1 = "lad-test-i00000000000000000000-r5-runner-1"


def seal(**overrides: Any) -> Round5GcpResources:
    values: dict[str, Any] = dict(
        lakebase_direct_host="lakebase-direct.test", lakebase_pooled_host="lakebase-pooled.test",
        cluster="lad-test-r5", instance="lad-test-r5-primary", instance_private_ip="10.20.0.5",
        lakebase_runner_vm=RUNNER_0, competitor_runner_vm=RUNNER_1,
        runner_machine_type="c3-highcpu-8",
        runner_service_account=f"lad-test-runner@{PROJECT}.iam.gserviceaccount.com",
        runner_egress_ip="203.0.113.7",
        lakebase_control_topic="lad-test-r5-runner-0",
        competitor_control_topic="lad-test-r5-runner-1",
        lakebase_control_subscription="lad-test-r5-runner-0-pull",
        competitor_control_subscription="lad-test-r5-runner-1-pull",
        lakebase_control_secret="lad-test-r5-runner-0-control",
        competitor_control_secret="lad-test-r5-runner-1-control",
        competitor_master_secret="lad-test-alloydb-password",
        network_sha256="d" * 64, runner_harness_sha256=runner_harness_sha256(),
        gcp_runner_sha256=gcp_runner_sha256(), trust_bundle_sha256="f" * 64,
        runner_public_key_sha256="1" * 64, competitor_runner_public_key_sha256="2" * 64,
        lakebase_credential_sha256="3" * 64, lakebase_observer_credential_sha256="4" * 64,
        competitor_credential_sha256="5" * 64, competitor_observer_credential_sha256="6" * 64,
        baseline_sha256=BASELINE, contract_sha256=CONTRACT,
        config_sha256=gcp_round5_config_sha256(BASELINE, CONTRACT), sealed_at=NOW)
    return Round5GcpResources(**{**values, **overrides})


class Manifest:
    cloud = "gcp"
    run_id = "gcp-20261110-test"
    installation_id = "gcp-20261110-test"

    def __init__(self, resources: Round5GcpResources) -> None:
        self.round5_gcp = resources
        self.databricks = SimpleNamespace(database="anti_demo")
        self.gcp = SimpleNamespace(
            project_id=PROJECT, region="us-west1", zone="us-west1-b",
            clusters={"r5": SimpleNamespace(cluster="lad-test-r5", instance="lad-test-r5-primary",
                                            private_ip="10.20.0.5", admin_login="postgres")})

    def require_gcp_round5_resources(self) -> Round5GcpResources:
        return self.round5_gcp


class Engine:
    """The parts of a warmed `LiveConnectionSpikeEngine` the provider reads."""

    def __init__(self, resources: Round5GcpResources, *, fails: BaseException | None = None,
                 token: str = "attempt-1") -> None:
        self.fails, self.token = fails, token
        self.warmed: list[int] = []
        self.refreshed: list[int] = []
        self._lane_adapters = {lane: SimpleNamespace(_resident_process_pid=pid)
                               for lane, pid in (("lakebase", 4101), ("competitor", 4102))}
        self._adapter = SimpleNamespace(config=SimpleNamespace(contract_sha256=CONTRACT))
        self.resources = resources

    def receipt(self) -> Any:
        preflights = {
            lane: SimpleNamespace(runner_harness_sha256=self.resources.runner_harness_sha256)
            for lane in ("lakebase", "competitor")}
        return SimpleNamespace(
            arm=SimpleNamespace(preflights=preflights),
            runner_boot_ids={"lakebase": "boot-0", "competitor": "boot-1"},
            runner_process_boot_ids={"lakebase": "process-0", "competitor": "process-1"},
            warm_attempt_token=self.token,
            setup_context=SimpleNamespace(
                observed_at=NOW, clients=SimpleNamespace(expires_at=NOW + timedelta(hours=1))),
            dispatch_expires_at={"lakebase": NOW + timedelta(hours=1),
                                 "competitor": NOW + timedelta(hours=1)})

    async def warm(self, generation: int, warm_attempt_token: str) -> Any:
        self.warmed.append(generation)
        if self.fails is not None:
            raise self.fails
        return self.receipt()

    async def refresh_warm(self, generation: int) -> Any:
        self.refreshed.append(generation)
        return self.receipt()

    async def validate_ready_provenance(self, shared: Any, token: str) -> bool:
        return token == self.token


def provider(engine: Engine, resources: Round5GcpResources) -> GcpRound5WarmProvider:
    asked: list[str] = []

    def factory(competitor: Any) -> Engine:
        asked.append(str(competitor))
        return engine

    built = GcpRound5WarmProvider(Manifest(resources), factory)  # type: ignore[arg-type]
    built.asked = asked  # type: ignore[attr-defined]
    return built


async def warm(built: GcpRound5WarmProvider) -> Any:
    return await built.prepare(generation=3, coordinator_fence=9, process_epoch="p",
                               broker_epoch="broker-1", warm_attempt_token="attempt-1",
                               requires_cleaned_bout=False)


async def test_prepare_warms_the_one_gcp_engine_and_seals_receipts_from_the_gcp_seal() -> None:
    resources = seal()
    engine = Engine(resources)
    built = provider(engine, resources)
    preparation = await warm(built)
    assert built.asked == ["alloydb_postgres"] and engine.warmed == [3]  # type: ignore[attr-defined]
    assert set(preparation.variants) == {Round5Variant.ALLOYDB}
    shared = preparation.shared_receipt
    assert shared.lakebase_runner.instance_id == RUNNER_0
    assert shared.competitor_runner.instance_id == RUNNER_1
    assert shared.competitor_runner.process_pid == 4102
    assert shared.static_network_fixture_sha256 == resources.network_sha256
    assert preparation.capsule.variant_contexts == {Round5Variant.ALLOYDB: engine}
    assert preparation.capsule.coordinator_fence == 9
    # Decision 3, on the receipt: the competitor lane's TLS mode is "require".
    import hashlib

    variant = preparation.variants[Round5Variant.ALLOYDB]
    assert variant.tls_sha256 == hashlib.sha256(b"require").hexdigest()
    assert variant.proxy_absent


async def test_a_warm_that_fails_is_classified_under_awss_codes() -> None:
    resources = seal()
    unavailable = provider(Engine(resources, fails=ConnectionSpikeLiveSourceUnavailableError(
        "instance busy")), resources)
    with pytest.raises(RetryableWarmError) as raised:
        await warm(unavailable)
    assert raised.value.code == "warm_source_unavailable"
    invalid = provider(Engine(resources, fails=ConnectionSpikeLiveConfigurationError(
        "sealed instance differs")), resources)
    with pytest.raises(BlockedWarmError) as blocked:
        await warm(invalid)
    assert blocked.value.code == "warm_baseline_invalid"


def test_googles_failures_in_passing_are_retried_and_its_refusals_are_not() -> None:
    retryable = GcpRound5WarmProvider._retryable
    assert retryable(GcpError("Google gave no answer to a GET"))
    assert retryable(GcpError("throttled", status=429))
    assert retryable(GcpError("timed out", status=408))
    assert retryable(GcpError("gateway", status=504))
    assert retryable(GcpError("operation in flight", status=409))
    assert retryable(RuntimeError("wrapped").with_traceback(None)) is False
    wrapped = ConnectionSpikeLiveConfigurationError("x")
    wrapped.__cause__ = GcpError("gateway", status=503)
    assert retryable(wrapped)
    wrapped.__cause__ = RunnerTimeoutError("watcher did not answer")
    assert retryable(wrapped)
    wrapped.__cause__ = RunnerInstallError("watcher answered with a malformed reply")
    assert not retryable(wrapped)
    assert not retryable(GcpError("forbidden", status=403))
    assert not retryable(GcpError("not found", status=404))


async def test_a_warm_from_another_attempt_or_another_harness_is_blocked() -> None:
    resources = seal()
    with pytest.raises(BlockedWarmError) as stale:
        await warm(provider(Engine(resources, token="attempt-0"), resources))
    assert stale.value.code == "warm_ready_without_fresh_preload"
    drifted = seal()
    engine = Engine(drifted)
    engine.resources = seal(runner_harness_sha256="9" * 64)
    with pytest.raises(BlockedWarmError) as changed:
        await warm(provider(engine, drifted))
    assert changed.value.code == "runner_harness_identity_changed"


async def test_refreshes_renew_the_one_engine_and_ready_reads_its_provenance() -> None:
    resources = seal()
    engine = Engine(resources)
    built = provider(engine, resources)
    preparation = await warm(built)
    slot = SimpleNamespace(generation=3, coordinator_fence=9, broker_epoch="broker-1",
                           warm_attempt_token="attempt-1",
                           shared_receipt=preparation.shared_receipt)
    renewed = await built.refresh_preparation(slot, preparation.capsule)
    capsule = await built.refresh_capsule(slot, preparation.capsule)
    assert engine.refreshed == [3, 3]
    assert set(renewed.variants) == {Round5Variant.ALLOYDB}
    assert capsule.broker_epoch == "broker-1"
    assert await built.validate_ready(slot, capsule)


class MintedEngine(Engine):
    """`Engine`, its windows the ones Google's setup orchestrator (`CLIENT_LIFETIME_SECONDS`) and
    lane adapters (`CAPSULE_LIFETIME_SECONDS`) mint at NOW."""

    def receipt(self) -> Any:
        receipt = super().receipt()
        receipt.setup_context.clients.expires_at = NOW + timedelta(seconds=CLIENT_LIFETIME_SECONDS)
        receipt.dispatch_expires_at = {
            lane: NOW + timedelta(seconds=CAPSULE_LIFETIME_SECONDS)
            for lane in ("lakebase", "competitor")}
        return receipt


async def test_the_provider_states_a_refresh_lead_inside_its_capsules_launchable_life() -> None:
    # FINDINGS 64: Google's keep-alive refresh takes about 66 to 70 s through the runners'
    # metadata channel, past the 60 s default lead, so the provider states its own. It has to
    # stay inside the time from a capsule's mint to its launch-margin cliff, computed here from the
    # windows Google mints and the coordinator's own margins, or every refresh would chase its tail.
    resources = seal()
    built = provider(MintedEngine(resources), resources)
    preparation = await warm(built)
    life = (preparation.capsule.launch_margin_cliff() - NOW).total_seconds()
    lead = built.credential_refresh_lead_seconds
    assert lead == 240.0
    assert RUNNER_CREDENTIAL_REFRESH_LEAD_SECONDS < lead < life
    # The coordinator reads it off the provider the App hands it.
    coordinator = Round5WarmCoordinator(
        installation_id="gcp-20260101-0000-abcd", warm_contract_sha256=CONTRACT,
        store=InMemoryRound5WarmStore(), provider=built)
    assert coordinator._credential_refresh_lead_seconds == lead


def test_the_engine_is_awss_with_googles_setup_and_adapters() -> None:
    manifest = Manifest(seal())
    lakebase_wake = wake(FakeLakebase())
    engine = build_gcp_connection_spike_engine(
        manifest, api=object(), channel=object(), pool=object(),  # type: ignore[arg-type]
        journal=object(), fence=object(), fresh_lakebase_host=object(),
        resident_transport=object(), lakebase_wake=lakebase_wake)
    assert isinstance(engine._setup_orchestrator, GcpConnectionSpikeSetupOrchestrator)
    assert engine._setup_orchestrator._lakebase_wake is lakebase_wake
    assert all(isinstance(adapter, GcpConnectionSpikeAdapter)
               for adapter in engine._lane_adapters.values())
    competitor = gcp_lane_config(manifest, "competitor")  # type: ignore[arg-type]
    assert competitor.runner_instance_id == RUNNER_1
    assert competitor.resident_control_queue_url == (
        f"pubsub://{PROJECT}/lad-test-r5-runner-1-pull")
    assert competitor.resident_control_secret_arn == (
        "arn:aws:secretsmanager:us-west1:000000000000:secret:lad-test-r5-runner-1-control")
    assert (competitor.project, competitor.zone) == (PROJECT, "us-west1-b")
    (_, target) = competitor.targets
    assert (target.competitor_id, target.endpoint_host) == ("alloydb_postgres", "10.20.0.5")
    assert target.competitor_resource_id.endswith("/clusters/lad-test-r5/instances/"
                                                   "lad-test-r5-primary")
    setup = gcp_setup_config(manifest)  # type: ignore[arg-type]
    assert setup.competitor_host == "10.20.0.5"
    assert setup.competitor_target_id == "lad-test-r5-primary"
    spec = gate_spec(manifest)  # type: ignore[arg-type]
    assert spec.as_request() == {"host": "10.20.0.5", "port": 6432, "dbname": "anti_demo",
                                 "project": PROJECT, "secret_id": "lad-test-alloydb-password",
                                 "username": "postgres"}


def test_a_seal_whose_digests_do_not_match_is_refused() -> None:
    # Runners still on the Google files of an older App wait for the setup run that refreshes them.
    with pytest.raises(ConnectionSpikeLiveConfigurationError, match="run the GCP setup again"):
        build_gcp_connection_spike_engine(
            Manifest(seal(gcp_runner_sha256="e" * 64)), api=object(), channel=object(),  # type: ignore[arg-type]
            pool=object(), journal=object(), fence=object(), fresh_lakebase_host=object(),
            resident_transport=object(), lakebase_wake=object())  # type: ignore[arg-type]
    with pytest.raises(ConnectionSpikeLiveConfigurationError, match="sealed digest"):
        gcp_lane_config(Manifest(seal(config_sha256="0" * 64)), "lakebase")  # type: ignore[arg-type]
    with pytest.raises(ValueError, match="two distinct"):
        seal(competitor_runner_vm=RUNNER_0)


def test_the_gcp_variant_is_its_own_set_and_the_other_editions_are_unchanged() -> None:
    assert GCP_ROUND5_VARIANTS == frozenset({Round5Variant.ALLOYDB})
    assert GCP_ROUND5_VARIANTS in ROUND5_VARIANT_SETS and len(ROUND5_VARIANT_SETS) == 3
    assert round5_variant("alloydb_postgres") is Round5Variant.ALLOYDB
    assert round5_variant("azure_postgres") is Round5Variant.AZURE
    assert round5_variant("rds_postgres") is Round5Variant.RDS
    from server.connection_spike_live import _COMPETITOR_IDS, _TARGET_COMPETITOR_IDS

    assert _COMPETITOR_IDS == {"rds_postgres", "aurora_serverless_v2"}
    assert "alloydb_postgres" in _TARGET_COMPETITOR_IDS


# The arm's path -----------------------------------------------------------------------------------

#: A runner that can hold both lanes' 10,000 (the shared engine tests' passing measurements), in
#: the harness's capacity class.
MEASURED: dict[str, Any] = dict(
    instance_type=CAPACITY_CLASS, cpu_count=8, physical_memory_bytes=15 * 1024**3,
    available_memory_bytes=14 * 1024**3, baseline_rss_bytes=100 * 1024**2,
    fd_soft_limit=65_535, fd_hard_limit=65_535, open_fds=7, ephemeral_port_first=20_000,
    ephemeral_port_last=49_999, event_loop_p99_ms=0.1, cpu_calibration_ms=50.0,
    event_loop_microbatch_p99_ms=0.0, event_loop_selector_fanout_peak_ms=0.0,
    event_loop_selector_fanout_baseline_peak_ms=0.0, event_loop_selector_fanout_peak_deferred=0)
#: The session the arm is for; the manager uses its ID as the bout's.
BOUT = "0f1e2d3c4b5a69788796a5b4c3d2e1f0"


def preflight_output(run_id: str, boot_id: str) -> str:
    """The harness's capacity preflight on stdout, with its settlement lines."""

    assert evaluate_capacity_preflight(**MEASURED).sufficient
    payload = {
        "protocol": FANIN_PROTOCOL, "schema_version": FANIN_SCHEMA_VERSION, "action": "preflight",
        "safety_evidence_version": SAFETY_EVIDENCE_VERSION,
        "contract_sha256": FanInContract().sha256, "config_sha256": fanin_config_sha256(),
        "capacity_model_sha256": fanin_capacity_model_sha256(),
        "generator_sha256": fanin_generator_sha256(),
        "runner_harness_sha256": runner_harness_sha256(),
        "runner_asset_sha256s": runner_asset_sha256s(),
        "shard_process_preflight": {"worker_count": WORKER_COUNT,
                                    "unique_processes": WORKER_COUNT,
                                    "unique_cpus": WORKER_COUNT, "sufficient": True},
        "telemetry_advisories": [], **MEASURED, "boot_id": boot_id, "sufficient": True,
        "protocol_failures": [], "hard_safety_failures": [], "failures": []}
    return (f"PREFLIGHT_RESULT:{json.dumps(payload)}\nCLEANUP_CONFIRMED:{run_id}\n"
            f"RUNNER_FLOCK_RELEASED:{run_id}\n")


class Google:
    """The r5 instance, its pool off at rest, and the two runner VMs' request channel.

    The channel answers the two kinds of request warm sends: the capacity preflight (the harness,
    on a runner whose boot is its VM's) and the gate, which finds the pooled port refusing.
    """

    def __init__(self, resources: Round5GcpResources) -> None:
        self.resources = resources
        self.requests: list[tuple[str, str]] = []
        self.switched: list[Any] = []

    def get_instance(self, region: str, cluster: str, instance: str) -> dict[str, Any]:
        return {"name": instance_resource_name(PROJECT, region, cluster, instance),
                "ipAddress": self.resources.instance_private_ip, "state": "READY",
                "connectionPoolConfig": {"enabled": False}}

    def set_connection_pooling(self, *args: Any, **kwargs: Any) -> dict[str, Any]:
        self.switched.append((args, kwargs))
        raise AssertionError("nothing before the bell switches the pool")

    def watcher_ready(self, vm: str) -> str:
        return f"boot-{vm[-1]}:101"

    def request(self, vm: str, kind: str, payload: str, *, bound_seconds: float) -> Reply:
        self.requests.append((vm, kind))
        if kind == "gate":
            return Reply(f"gate-{len(self.requests)}", 0,
                         json.dumps({"committed": False, "refused": True,
                                     "error": "OperationalError"}), "")
        assert kind == "harness"
        request = json.loads(gzip.decompress(base64.urlsafe_b64decode(payload)))
        assert request["action"] == "preflight"
        return Reply(f"harness-{len(self.requests)}", 0,
                     preflight_output(str(request["run_id"]), f"boot-{vm[-1]}"), "")


class Residents:
    """Each runner's resident agent: a PRELOAD answered with its readiness, as the agent does."""

    def __init__(self) -> None:
        self.store = InMemoryRound5ControlStore()
        self.preloaded: list[str] = []
        self.transport = Round5ResidentTransport(
            self.store,
            Round5ControlDispatcher(self.store, self, sleep=lambda _delay: asyncio.sleep(0)),
            sleep=lambda _delay: asyncio.sleep(0))

    async def __call__(self, event: Any) -> None:
        if event.kind != Round5ControlKind.PRELOAD:
            return
        lane = event.binding.lane_id
        self.preloaded.append(lane)
        binding = replace(event.binding, runner_process_boot_id=f"process-{lane}")
        await self.store.append_runner_event(Round5RunnerEvent(
            event_id=hashlib.sha256(f"{binding.job_id}\0agent_ready".encode()).hexdigest(),
            binding=binding, sequence=1, kind=Round5RunnerEventKind.AGENT_READY,
            occurred_at=datetime.now(UTC),
            payload={"worker_count": 4, "worker_ready_indexes": [0, 1, 2, 3],
                     "warm_attempt_token": binding.warm_attempt_token,
                     "runner_boot_id": binding.runner_boot_id,
                     "runner_process_boot_id": binding.runner_process_boot_id,
                     "process_pid": 4101 if lane == "lakebase" else 4102,
                     "runner_harness_sha256": binding.runner_harness_sha256}))


class ArmPath:
    """One GCP installation's Round 5 as the App wires it: factory, warm coordinator, manager.

    The factory is the App's `gcp_factory`: a new engine on every call, over one Google client and
    channel and one resident transport. Only Google, the runners and the r5 Lakebase endpoint
    (the arm's wake) are fakes.
    """

    def __init__(self, *, coordinated: bool) -> None:
        self.resources = seal()
        self.manifest = Manifest(self.resources)
        self.google = Google(self.resources)
        self.residents = Residents()
        self.lakebase = FakeLakebase()
        self.wakes: list[Any] = []
        self.journal, self.fence = MemoryJournal(), Fence()
        self.engines: list[LiveConnectionSpikeEngine] = []
        self.coordinator = Round5WarmCoordinator(
            installation_id=Manifest.installation_id, warm_contract_sha256="a" * 64,
            store=InMemoryRound5WarmStore(),
            provider=GcpRound5WarmProvider(self.manifest, self.factory),  # type: ignore[arg-type]
        ) if coordinated else None
        self.manager = RunManager(connection_spike_factory=self.factory,
                                  round5_warm_coordinator=self.coordinator, cloud="gcp")

    def factory(self, _competitor: Any) -> LiveConnectionSpikeEngine:
        resources = self.resources

        async def fresh_host() -> str:
            return resources.lakebase_pooled_host

        pool = AlloyDbPool(self.google, region="us-west1", cluster=resources.cluster,  # type: ignore[arg-type]
                           instance=resources.instance, channel=self.google,  # type: ignore[arg-type]
                           competitor_runner_vm=resources.competitor_runner_vm,
                           gate_spec=gate_spec(self.manifest))  # type: ignore[arg-type]
        lakebase_wake = wake(self.lakebase)
        self.wakes.append(lakebase_wake)
        engine = build_gcp_connection_spike_engine(
            self.manifest, api=self.google, channel=self.google, pool=pool,  # type: ignore[arg-type]
            journal=self.journal, fence=self.fence, fresh_lakebase_host=fresh_host,
            resident_transport=self.residents.transport, lakebase_wake=lakebase_wake)
        self.engines.append(engine)
        return engine

    def record(self, slot: Any = None, capsule: Any = None) -> Any:
        """What the manager's arm holds when it proves the start state (`start_arm`)."""

        return SimpleNamespace(
            snapshot=SimpleNamespace(id=BOUT, competitor=SimpleNamespace(
                id=CompetitorId.ALLOYDB_POSTGRES)),
            round5_launch_capsule=capsule, round5_warm_slot=slot,
            round5_lease=SimpleNamespace(fencing_token=7), connection_spike_engine=None)

    async def close(self) -> None:
        for lakebase_wake in self.wakes:
            await lakebase_wake.close()
        if self.coordinator is not None:
            await self.coordinator.close()
        await self.manager.close()
        await self.residents.transport.dispatcher.close()


async def test_with_no_warm_coordinator_the_arm_finds_no_launch_context() -> None:
    # The live defect: the GCP App started its Round 5 factory and no warm coordinator, so the
    # arm took a fresh engine nothing had warmed and refused before any run (2026-11-10).
    path = ArmPath(coordinated=False)
    try:
        with pytest.raises(ConnectionSpikeLiveOperationError,
                           match="Round 5 automatic warm launch context is unavailable"):
            await path.manager._verify_round5_start_state(path.record())
        assert path.google.requests == [] and path.lakebase.events == []
    finally:
        await path.close()


@pytest.mark.parametrize("fault", ["no-answer", "execution-timeout", "bad-gzip", "refusal"])
async def test_only_transient_preflight_faults_can_rewarm(
        monkeypatch: pytest.MonkeyPatch, fault: str) -> None:
    path = ArmPath(coordinated=True)
    coordinator = path.coordinator
    assert coordinator is not None
    request = path.google.request

    def interrupt(vm: str, kind: str, payload: str, *, bound_seconds: float) -> Reply:
        if kind != "harness" or vm != RUNNER_0:
            return request(vm, kind, payload, bound_seconds=bound_seconds)
        if fault == "no-answer":
            raise RunnerTimeoutError("no answer")
        if fault == "execution-timeout":
            return Reply("harness-id", 124, "", "RUNNER_ERROR:request_timed_out")
        if fault == "bad-gzip":
            # gzip.BadGzipFile is an OSError, but the channel got a complete, invalid reply.
            return RunnerChannel._decode(vm, "harness-id", "done:0", {
                "harness-id__n": "1", "harness-id__o__0": base64.b64encode(b"bad").decode()})
        return Reply("harness-id", 65, "RUNNER_ERROR:request_invalid", "")

    try:
        await coordinator.store.initialize()
        monkeypatch.setattr(coordinator._random, "uniform", lambda *_args: 0.0)
        monkeypatch.setattr(path.google, "request", interrupt)
        await coordinator.run_one_cycle()
        slot = await coordinator.store.read(Manifest.installation_id)
        assert slot is not None and not path.residents.preloaded
        if fault in {"bad-gzip", "refusal"}:
            assert slot.state == Round5WarmState.BLOCKED
            assert slot.last_error_code == "warm_baseline_unexpected"
            return
        assert slot.state == Round5WarmState.WARMING
        assert slot.last_error_code == "warm_provider_retryable" and slot.next_retry_at is not None
        monkeypatch.setattr(path.google, "request", request)
        await coordinator.run_one_cycle()
        ready = await coordinator.store.read(Manifest.installation_id)
        assert ready is not None and ready.state == Round5WarmState.READY
        assert sorted(path.residents.preloaded) == ["competitor", "lakebase"]
    finally:
        await path.close()


@pytest.mark.parametrize("failure", ["setup", "lane"])
async def test_failed_warm_cannot_dispatch_a_late_harness_after_retry_is_ready(
        monkeypatch, failure) -> None:
    path = ArmPath(coordinated=True)
    coordinator = path.coordinator
    assert coordinator is not None
    waiting, resume = asyncio.Event(), asyncio.Event()
    delayed = []
    check = GcpConnectionSpikeAdapter._preflight_runner

    async def fail(*_args, **_kwargs):
        await waiting.wait()
        raise RunnerTimeoutError("watcher timed out")

    async def preflight(adapter, clients):
        if adapter.config.runner_instance_id == RUNNER_1:
            delayed.append(asyncio.current_task())
            waiting.set()
            await resume.wait()
        elif failure == "lane":
            await fail()
        await check(adapter, clients)

    try:
        await coordinator.store.initialize()
        monkeypatch.setattr(coordinator._random, "uniform", lambda *_: 0.0)
        async with asyncio.timeout(3):
            with monkeypatch.context() as first:
                first.setattr(GcpConnectionSpikeAdapter, "_preflight_runner", preflight)
                if failure == "setup":
                    first.setattr(GcpConnectionSpikeSetupOrchestrator, "warm", fail)
                await coordinator.run_one_cycle()
            assert coordinator.last_slot.last_error_code == "warm_provider_retryable"
            assert not path.residents.preloaded
            await coordinator.run_one_cycle()
            assert coordinator.ring_ready
            commands = list(path.google.requests)
            resume.set()  # An orphaned first attempt would now dispatch against READY.
            await asyncio.gather(*delayed, return_exceptions=True)
            assert path.google.requests == commands
            assert len(delayed) == 1 and delayed[0].cancelled()
            assert commands.count((RUNNER_1, "harness")) == 1
    finally:
        resume.set()
        await path.close()


def test_cancelled_warm_withdraws_a_queued_harness_before_the_metadata_write(monkeypatch):
    cancel, released = threading.Event(), threading.Event()

    def acquire(*, timeout):
        cancel.set()  # The warm failed while this request was waiting for the VM.
        return True

    lock = SimpleNamespace(acquire=acquire, release=released.set)
    monkeypatch.setitem(gcp_round5_runner._REQUEST_LOCKS, ("us-west1-b", RUNNER_1), lock)
    api = SimpleNamespace(set_metadata_item=lambda *_: pytest.fail("late harness write"))
    channel = RunnerChannel(api, zone="us-west1-b")  # type: ignore[arg-type]
    with pytest.raises(CancelledError):
        gcp_round5_runner.run_runner_request(channel, RUNNER_1, encoded="QUJD", cancel_event=cancel)
    assert released.is_set()


@pytest.mark.parametrize("stop", ["failure", "cancel"])
async def test_initial_warm_joins_a_submitted_harness_before_return(monkeypatch, stop):
    path = ArmPath(coordinated=True)
    coordinator = path.coordinator
    assert coordinator is not None
    loop = asyncio.get_running_loop()
    submitted, draining = asyncio.Event(), asyncio.Event()
    finish, settled = threading.Event(), threading.Event()

    async def preflight(adapter, clients):
        if adapter.config.runner_instance_id == RUNNER_0:
            await submitted.wait()
            if stop == "cancel":
                await asyncio.Event().wait()
            raise RunnerTimeoutError("other watcher timed out")

    def harness(_channel, vm, *, encoded, cancel_event=None):
        assert vm == RUNNER_1
        loop.call_soon_threadsafe(submitted.set)
        if cancel_event is not None and cancel_event.wait(4):
            loop.call_soon_threadsafe(draining.set)
        if finish.wait(4):
            settled.set()
        raise RunnerInstallError("a late failure must not replace the original error")

    monkeypatch.setattr(GcpConnectionSpikeAdapter, "_preflight_runner", preflight)
    monkeypatch.setattr("server.gcp_round5.run_runner_request", harness)
    await coordinator.store.initialize()
    cycle = asyncio.create_task(coordinator.run_one_cycle())
    cycle.add_done_callback(lambda _: draining.set())
    try:
        async with asyncio.timeout(3):
            await submitted.wait()
            if stop == "cancel":
                cycle.cancel()
            await draining.wait()
            assert not cycle.done()
            assert path.engines[0]._lane_adapters["competitor"]._dispatch_lock.locked()
            finish.set()
            if stop == "cancel":
                with pytest.raises(asyncio.CancelledError):
                    await cycle
            else:
                await cycle
                assert coordinator.last_slot.last_error_code == "warm_provider_retryable"
            assert settled.is_set() and not path.residents.preloaded
    finally:
        finish.set()
        cycle.cancel()
        await asyncio.gather(cycle, return_exceptions=True)
        await path.close()


async def test_once_the_warm_coordinator_has_run_the_arm_prepares_its_bout(
        monkeypatch: pytest.MonkeyPatch) -> None:
    # The arm's own path after one warm cycle: claim the READY slot, take the capsule's engine and
    # prove the start state (`verify_start_state`, then the setup orchestrator's `prepare`).
    path = ArmPath(coordinated=True)
    coordinator = path.coordinator
    assert coordinator is not None
    try:
        await coordinator.store.initialize()
        await coordinator.run_one_cycle()
        slot = await coordinator.store.read(Manifest.installation_id)
        assert slot is not None and slot.state == Round5WarmState.READY
        assert set(slot.variants) == {Round5Variant.ALLOYDB}
        # Warm went over Google's channel: both runners' preflights, and the pooled port refusing
        # on the competitor's runner. Both residents were preloaded.
        assert sorted(path.google.requests) == [
            (RUNNER_0, "harness"), (RUNNER_1, "gate"), (RUNNER_1, "harness")]
        assert sorted(path.residents.preloaded) == ["competitor", "lakebase"]
        claimed, capsule = await coordinator.claim(
            session_id=BOUT, bout_id=BOUT,
            selected_variant=round5_variant(CompetitorId.ALLOYDB_POSTGRES), bout_fence=7)
        record = path.record(claimed, capsule)
        await path.manager._verify_round5_start_state(record)
        engine = record.connection_spike_engine
        assert engine is capsule.variant_contexts[Round5Variant.ALLOYDB]
        assert engine in path.engines
        assert engine._setup_orchestrator._prepared == {BOUT: 7}
        # Start-state verification binds the claim only. The background arm owns the wake
        # and may stage the Lakebase resident only once that wake is held.
        assert path.lakebase.events == []
        staged: list[str] = []

        async def stage(*, binding: Any, request: Any) -> None:
            assert engine._setup_orchestrator._lakebase_wake.holding(BOUT)
            staged.append(binding.lane_id)

        monkeypatch.setattr(path.residents.transport, "stage", stage)
        await engine.prepare(BOUT, 7)
        assert staged == ["lakebase"]
        # As on AWS: no journal row, and the pool still off. Then the GCP edition's one addition:
        # the r5 Lakebase endpoint woken (one connection, SELECT 1, ACTIVE) and held for the bell.
        assert path.journal.rows == [] and path.google.switched == []
        assert path.lakebase.events == ["state", "connect", "select 1", "state"]
        assert engine._setup_orchestrator._lakebase_wake.holding(BOUT)
        assert not path.lakebase.connections[0].closed
    finally:
        await path.close()
    assert path.lakebase.connections[0].closed


@pytest.fixture
async def warm_card(monkeypatch: pytest.MonkeyPatch):
    path = ArmPath(coordinated=True)
    try:
        assert path.coordinator is not None
        await path.coordinator.store.initialize()
        await path.coordinator.run_one_cycle()
        monkeypatch.setattr(path.residents.transport, "stage", AsyncMock())
        card = await path.manager.create(SessionCreate(
            competitor=CompetitorId.ALLOYDB_POSTGRES, primary_persona="sre",
            corners=[Corner.PERFORMANCE], round_id=RoundId.SURVIVE_CONNECTION_SPIKE))
        yield path, path.manager._records[card.id]
    finally:
        await path.close()


@pytest.mark.parametrize("stop", ["timeout", "refusal", "cancel"])
async def test_refresh_drains_setup_and_the_other_lane_before_reporting_failure(
        warm_card, monkeypatch, stop) -> None:
    path, _ = warm_card
    coordinator = path.coordinator
    held = coordinator.capsule
    engine = held.variant_contexts[Round5Variant.ALLOYDB]
    setup = engine._setup_orchestrator
    old = setup._warm_context
    siblings = []
    started, stopping, finish = asyncio.Event(), asyncio.Event(), asyncio.Event()
    cancelled = []

    async def hold(*_args, **_kwargs):
        siblings.append(asyncio.current_task())
        if len(siblings) == 2:
            started.set()
        try:
            await asyncio.Event().wait()
        except asyncio.CancelledError:
            cancelled.append(asyncio.current_task())
            if len(cancelled) == 2:
                stopping.set()
            await finish.wait()
            raise

    error = RunnerTimeoutError("no answer") if stop == "timeout" else RunnerInstallError("bad")

    async def watcher(_clients):
        await started.wait()
        if stop == "cancel":
            await asyncio.Event().wait()
        raise error

    monkeypatch.setattr(setup, "_assumed_clients", hold)
    monkeypatch.setattr(engine._lane_adapters["competitor"], "_preflight_runner", hold)
    monkeypatch.setattr(engine._lane_adapters["lakebase"], "_preflight_runner", watcher)
    refresh = asyncio.create_task(
        coordinator.provider.refresh_preparation(coordinator.last_slot, held))
    refresh.add_done_callback(lambda _: stopping.set())
    try:
        async with asyncio.timeout(2):
            await started.wait()
            if stop == "cancel":
                refresh.cancel()
            await stopping.wait()
            assert len(cancelled) == 2 and not refresh.done()
            finish.set()
            if stop == "cancel":
                with pytest.raises(asyncio.CancelledError):
                    await refresh
            else:
                retry = stop == "timeout"
                with pytest.raises(RetryableWarmError if retry else BlockedWarmError) as caught:
                    await refresh
                assert caught.value.__cause__ is error
                assert caught.value.code == (
                    "credential_refresh_retryable" if retry else "credential_refresh_failed")
            assert all(task.cancelled() for task in siblings)
            assert setup._warm_context is old
    finally:
        finish.set()
        for task in [refresh, *siblings]:
            task.cancel()
        await asyncio.gather(refresh, *siblings, return_exceptions=True)


async def test_coordinator_retry_stops_a_paced_watcher_before_return(warm_card, monkeypatch):
    path, _ = warm_card
    coordinator = path.coordinator
    held = coordinator.capsule
    engine = held.variant_contexts[Round5Variant.ALLOYDB]
    loop = asyncio.get_running_loop()
    waiting, stopped = asyncio.Event(), threading.Event()

    def paced_read(_vm, *, bound_seconds, cancel_event=None):
        loop.call_soon_threadsafe(waiting.set)
        if cancel_event is not None and cancel_event.wait(3):
            stopped.set()
        yield {}

    async def timeout(_clients):
        await waiting.wait()
        raise RunnerTimeoutError("watcher timed out")

    api = SimpleNamespace(get_compute_instance=lambda *_: {"status": "RUNNING"})
    channel = RunnerChannel(api, zone="us-west1-b")  # type: ignore[arg-type]
    monkeypatch.setattr(channel, "_reads", paced_read)
    monkeypatch.setattr(engine._lane_adapters["competitor"], "_channel", channel)
    monkeypatch.setattr(engine._lane_adapters["lakebase"], "_preflight_runner", timeout)
    now = held.launch_margin_cliff() - timedelta(seconds=240)
    monkeypatch.setattr(coordinator, "_clock", lambda: now)
    path.google.requests.clear()
    async with asyncio.timeout(2):
        await coordinator.run_one_cycle()
    assert stopped.is_set() and not path.google.requests
    assert coordinator.capsule is held and coordinator.ring_ready
    assert engine._setup_orchestrator._warm_context is held.lakebase_context


async def test_each_refresh_checks_each_watcher_once_before_the_gate(warm_card, monkeypatch):
    path, _ = warm_card
    coordinator = path.coordinator
    held = coordinator.capsule
    engine = held.variant_contexts[Round5Variant.ALLOYDB]
    observed = []
    ready = path.google.watcher_ready

    def observe(vm):
        observed.append(vm)
        return ready(vm)

    monkeypatch.setattr(path.google, "watcher_ready", observe)
    path.google.requests.clear()
    for _ in range(2):
        observed.clear()
        renewed = await coordinator.provider.refresh_preparation(coordinator.last_slot, held)
        assert sorted(observed) == [RUNNER_0, RUNNER_1]
        assert renewed.capsule.lakebase_context is engine._setup_orchestrator._warm_context
    old = engine._setup_orchestrator._warm_context

    def missing(vm):
        return None if vm == RUNNER_1 else ready(vm)

    monkeypatch.setattr(path.google, "watcher_ready", missing)
    with pytest.raises(RetryableWarmError) as caught:
        await coordinator.provider.refresh_preparation(coordinator.last_slot, held)
    assert caught.value.code == "credential_refresh_retryable"
    assert engine._setup_orchestrator._warm_context is old
    assert path.google.requests == [(RUNNER_1, "gate")] * 2


@pytest.mark.parametrize("when", ["stage", "transition"])
async def test_a_lost_wake_cannot_publish_armed(warm_card, monkeypatch, when) -> None:
    path, record = warm_card
    session = record.snapshot.id
    store = path.manager._round5_cleanup_store()
    transition = store.transition
    reconcile = path.coordinator.provider.reconcile
    cleanup_phases = []

    async def settle(slot):
        cleanup_phases.append((record.lease.phase, record.round5_lease.phase))
        return await reconcile(slot)

    async def drop_during_transition(*args, **kwargs):
        if kwargs["phase"] == "armed":
            await path.wakes[0].close()
        return await transition(*args, **kwargs)

    monkeypatch.setattr(path.coordinator.provider, "reconcile", settle)
    if when == "stage":
        path.residents.transport.stage.side_effect = lambda **_: path.wakes[0].release(session)
    else:
        monkeypatch.setattr(store, "transition", drop_during_transition)
    async with asyncio.timeout(2):
        await path.manager.start_arm(session)
        await record.task
        if record.connection_spike_cleanup_task is not None:
            await record.connection_spike_cleanup_task
    assert record.snapshot.state == SessionState.FAILED
    assert "armed" not in [event.event for event in record.event_log.events]
    assert path.lakebase.connections[0].closed and not path.google.switched
    assert cleanup_phases == [("cooldown", "round5_cleanup")]
    assert path.coordinator.last_slot.state == Round5WarmState.WARMING


@pytest.mark.parametrize("stop", ["owner", "shutdown"])
async def test_cancellation_while_pinning_the_armed_lease_releases_the_exact_hold(
        warm_card, monkeypatch, stop) -> None:
    path, record = warm_card
    session, entered = record.snapshot.id, asyncio.Event()
    store = path.manager._round5_cleanup_store()
    transition = store.transition

    async def pause(*args, **kwargs):
        if kwargs["phase"] == "armed":
            entered.set()
            await asyncio.Event().wait()
        return await transition(*args, **kwargs)

    monkeypatch.setattr(store, "transition", pause)
    async with asyncio.timeout(2):
        await path.manager.start_arm(session)
        await entered.wait()
        claim_id = record.round5_warm_slot.claim.claim_id
        assert path.wakes[0].holding(session)
        adopted = path.coordinator.provider._adopted_engines[claim_id]
        assert adopted is record.connection_spike_engine
        if stop == "owner":
            await path.manager.cancel_arm(session, record.operator)
            cleaned = await path.coordinator.converge_cleanup(claim_id)
            assert cleaned.state == Round5WarmState.WARMING and len(path.wakes) == 1
        else:
            await path.manager.close()
    assert record.task.cancelled() and not path.wakes[0].holding(session)
    assert path.lakebase.events.count("close") == 1


async def test_a_hold_lost_in_the_atomic_bell_never_authorizes_release(
        warm_card, monkeypatch) -> None:
    path, record = warm_card
    session, store = record.snapshot.id, path.coordinator.store
    releases = []
    monkeypatch.setattr(path.residents.transport.dispatcher, "allow_release", releases.append)

    async def commit(slot, *, claim_id, bell_id, bell_at_utc, release_event, ttl, **kwargs):
        assert release_event.binding.bout_id == session and path.wakes[0].holding(session)
        main, cleanup = [
            await ring.transition(
                lease, operator=lease.operator, expected_phase="armed",
                phase="run_committed", session_state=SessionState.RUNNING, ttl=ttl)
            for ring, lease in ((path.manager._lease_store, kwargs["main_lease"]),
                                (path.manager._round5_cleanup_store(), kwargs["cleanup_lease"]))
        ]
        running = await store.accept_bell(
            slot, claim_id=claim_id, bell_id=bell_id, bell_at_utc=bell_at_utc)
        await path.wakes[0].close()
        return running, main.updated_at, main.expires_at, cleanup.updated_at, cleanup.expires_at

    monkeypatch.setattr(store, "accept_bell_with_leases", commit, raising=False)
    async with asyncio.timeout(2):
        await path.manager.start_arm(session)
        await record.task
        with pytest.raises(InvalidStateError, match="nothing was launched"):
            await path.manager.start_run(session)
    assert not releases and not path.google.switched
    assert record.snapshot.state == SessionState.FAILED
    assert record.round5_warm_slot.state == Round5WarmState.CLEANING
    assert record.round5_warm_slot.bell_id == record.round5_bell_context.bell_id


async def test_a_claim_68_seconds_into_refresh_only_offers_its_remaining_window(
        warm_card, monkeypatch) -> None:
    path, record = warm_card
    coordinator = path.coordinator
    cliff = coordinator.capsule.launch_margin_cliff()
    now = cliff - timedelta(seconds=240)
    claim_at = now + timedelta(seconds=68)
    due, claimed = asyncio.Event(), asyncio.Event()

    class Frozen(datetime):
        @classmethod
        def now(cls, tz=None):
            return now

    async def tick(seconds):
        nonlocal now
        now = min(now + timedelta(seconds=seconds), claim_at)
        if now == claim_at:
            due.set()
            await claimed.wait()

    async def refreshing(*_args):
        await asyncio.Event().wait()

    monkeypatch.setattr("server.manager.datetime", Frozen)
    for owner in (coordinator, path.manager._lease_store, path.manager._round5_cleanup_store()):
        monkeypatch.setattr(owner, "_clock", lambda: now)
    monkeypatch.setattr(coordinator, "_sleep", tick)
    monkeypatch.setattr(coordinator.provider, "refresh_preparation", refreshing)
    async with asyncio.timeout(2):
        cycle = asyncio.create_task(coordinator.run_one_cycle())
        try:
            await due.wait()
            assert coordinator.ring_ready
            await path.manager.start_arm(record.snapshot.id)
            await record.task
        finally:
            claimed.set()
            with pytest.raises(WarmStoreConflictError):
                await cycle
        assert record.snapshot.state == SessionState.ARMED
        deadline = claim_at + timedelta(seconds=167)  # 240 - 68 - 5 dispatch headroom
        assert record.snapshot.armed_expires_at == record.lease.expires_at == deadline
        assert record.round5_lease.expires_at == deadline
        claim = record.round5_warm_slot.claim
        assert coordinator._active_claim_deadlines[claim.claim_id] == deadline
        now = deadline
        with pytest.raises(WarmBellMarginError):
            coordinator.require_dispatchable(claim)
        # A timer scheduled at the cutoff must not add a fresh 180-second wait.
        path.manager._cancel_armed_expiry(record)
        abandon = AsyncMock()
        monkeypatch.setattr(path.manager, "_abandon_armed_bout", abandon)
        await path.manager._expire_abandoned_arm(record, record.armed_at_monotonic)
        abandon.assert_awaited_once_with(record, record.armed_at_monotonic)


# The arm's Lakebase wake, as the App makes it ----------------------------------------------------

R5_ENDPOINT = "projects/anti-demo-test-r5/branches/production/endpoints/primary"
APP_CLIENT = "lad-test-app-client"


class WakeManifest(Manifest):
    """What the wake reads besides the seal: the round's Lakebase endpoint, the App's sealed
    identity, and the operator's profile for a laptop."""

    round_environments = object()

    def __init__(self, resources: Round5GcpResources) -> None:
        super().__init__(resources)
        self.databricks = SimpleNamespace(database="anti_demo", profile="lad-test-profile",
                                          user="operator@example.com")
        self.round4: Any = SimpleNamespace(app_service_principal_client_id=APP_CLIENT)

    def round_lakebase(self, round_id: Any) -> Any:
        assert round_id == 5
        return SimpleNamespace(project_id="anti-demo-test-r5", endpoint_name=R5_ENDPOINT)


class Postgres:
    """The Postgres API's `get_endpoint`, answering as the SDK does."""

    def __init__(self) -> None:
        self.asked: list[str] = []

    def get_endpoint(self, name: str) -> Any:
        from databricks.sdk.service.postgres import EndpointStatusState

        self.asked.append(name)
        return SimpleNamespace(status=SimpleNamespace(current_state=EndpointStatusState.ACTIVE))


async def test_the_arms_wake_is_the_apps_own_lakebase_login_verify_full_to_the_sealed_host(
        monkeypatch: pytest.MonkeyPatch) -> None:
    import certifi

    from server import targets
    from server.gcp_round5 import gcp_lakebase_wake

    asked: list[tuple[str, str, str]] = []

    async def material(provider: Any) -> Any:
        asked.append((provider.endpoint, provider.profile, provider.user))
        return SimpleNamespace(host="lakebase-direct.test", port=5432, database=provider.database,
                               user=provider.user, password="token-test")

    monkeypatch.setattr(targets.LakebaseCredentialProvider, "connection_material", material)
    connected: list[dict[str, Any]] = []

    async def connector(**options: Any) -> str:
        connected.append(options)
        return "connection"

    manifest, postgres = WakeManifest(seal()), Postgres()
    workspace = SimpleNamespace(postgres=postgres)
    deployed = gcp_lakebase_wake(
        manifest, environment={"ANTI_DEMO_ENV": "databricks-app"},  # type: ignore[arg-type]
        workspace=workspace, connector=connector)
    assert await deployed._connect() == "connection"
    # The App's own Lakebase login, and no profile: a deployed App has none to name.
    assert asked == [(R5_ENDPOINT, "", APP_CLIENT)]
    assert connected == [{
        "host": "lakebase-direct.test", "port": 5432, "dbname": "anti_demo", "user": APP_CLIENT,
        "password": "token-test", "sslmode": "verify-full", "sslrootcert": certifi.where(),
        "application_name": "lakebase-anti-demo-r5-wake", "connect_timeout": 10,
        "autocommit": True}]
    # The endpoint's state is the Postgres API's, for the round's own endpoint.
    assert deployed._endpoint_state() == "ACTIVE" and postgres.asked == [R5_ENDPOINT]
    # A laptop may name the App it installs. That alone must not select the App's identity.
    for env in ({}, {"DATABRICKS_APP_NAME": "lad-test-app"}):
        laptop = gcp_lakebase_wake(manifest, environment=env, workspace=workspace,  # type: ignore[arg-type]
                                   connector=connector)
        await laptop._connect()
        assert asked[-1] == (R5_ENDPOINT, "lad-test-profile", "operator@example.com")


async def test_the_wake_connects_only_to_the_sealed_host_and_needs_the_apps_identity() -> None:
    from server.gcp_round5 import gcp_lakebase_wake
    from server.gcp_round5_pool import LakebaseWakeError

    class Moved:
        async def connection_material(self) -> Any:
            return SimpleNamespace(host="elsewhere.test", port=5432, database="anti_demo",
                                   user="operator@example.com", password="token-test")

    async def connector(**options: Any) -> Any:
        raise AssertionError("nothing connects to a host the seal does not name")

    moved = gcp_lakebase_wake(WakeManifest(seal()), environment={}, provider=Moved(),  # type: ignore[arg-type]
                              workspace=object(), connector=connector)
    with pytest.raises(LakebaseWakeError, match="another direct host than the seal's"):
        await moved._connect()
    unsealed = WakeManifest(seal())
    unsealed.round4 = None
    with pytest.raises(ConnectionSpikeLiveConfigurationError, match="App's sealed identity"):
        gcp_lakebase_wake(unsealed, environment={"ANTI_DEMO_ENV": "databricks-app"})  # type: ignore[arg-type]


def test_the_endpoints_state_is_read_off_the_sdk_or_its_json() -> None:
    from databricks.sdk.service.postgres import EndpointStatusState

    from server.gcp_round5 import endpoint_current_state

    assert endpoint_current_state(SimpleNamespace(status=SimpleNamespace(
        current_state=EndpointStatusState.IDLE))) == "IDLE"
    assert endpoint_current_state({"status": {"current_state": "active"}}) == "ACTIVE"
    assert endpoint_current_state(SimpleNamespace(status=None)) == "UNKNOWN"


# The transport ------------------------------------------------------------------------------------


class Api:
    project_path = f"projects/{PROJECT}"

    def __init__(self, status: int = 200) -> None:
        self.status = status
        self.calls: list[tuple[str, str, dict[str, Any]]] = []

    def request(self, method: str, url: str, body: dict[str, Any] | None = None) -> Any:
        self.calls.append((method, url, body or {}))
        return SimpleNamespace(status=self.status, body={"messageIds": ["m-1"]})


def event(lane: str) -> Any:
    return SimpleNamespace(lane_id=lane, job_id="job-7", event_id=42,
                           encoded_body=lambda: '{"kind":"dispatch"}')


async def test_the_app_publishes_each_event_to_its_lanes_topic_in_its_jobs_order() -> None:
    api = Api()
    publish = pubsub_publisher(api, {"lakebase": "topic-0", "competitor": "topic-1"})  # type: ignore[arg-type]
    await publish(event("competitor"))
    (method, url, body), = api.calls
    assert method == "POST" and url.endswith(f"projects/{PROJECT}/topics/topic-1:publish")
    (message,) = body["messages"]
    assert message["orderingKey"] == "competitor-job-7"
    assert message["attributes"] == {"ordering_key": "competitor-job-7", "event_id": "42"}
    assert json.loads(base64.b64decode(message["data"])) == {"kind": "dispatch"}
    assert message_attributes(event("lakebase")) == {"ordering_key": "lakebase-job-7",
                                                     "event_id": "42"}


async def test_a_refused_publish_is_the_dispatchers_to_retry() -> None:
    publish = pubsub_publisher(Api(status=503), {"lakebase": "t0", "competitor": "t1"})  # type: ignore[arg-type]
    with pytest.raises(PubSubPublishError, match="HTTP 503"):
        await publish(event("lakebase"))
    with pytest.raises(ValueError, match="both lanes"):
        pubsub_publisher(Api(), {"lakebase": "t0"})  # type: ignore[arg-type]


def test_the_publisher_reads_the_seals_topics() -> None:
    api = Api()
    publish = gcp_round5_publisher(Manifest(seal()), api=api)  # type: ignore[arg-type]
    assert callable(publish)
