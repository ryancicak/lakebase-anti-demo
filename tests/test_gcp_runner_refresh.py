"""No network: exercise the actual v9 maintenance protocol with shared in-memory stores."""

from __future__ import annotations

import asyncio
import json
import threading
from datetime import UTC, datetime, timedelta
from types import SimpleNamespace
from unittest.mock import AsyncMock, Mock

import pytest
from test_gcp_api import client, error, ok
from test_gcp_lane_apply_retry import inputs
from test_gcp_round5_engine import seal
from test_gcp_round5_runner import OUTPUTS
from test_manifest_v9 import gcp_manifest

from server import gcp_lifecycle
from server import gcp_round5_setup as setup
from server import gcp_runner_refresh as refresh
from server.coordination import InMemoryBoutLeaseStore, LeaseLostError, round_ring_key
from server.gcp_lifecycle import GcpSetupError, Generation
from server.models import BoutOperator, RoundId, SessionState
from server.round5_warm import (
    InMemoryRound5WarmStore,
    Round5WarmState,
    WarmCoordinatorHeldError,
)

NAME = "test-app"
CLIENT = "demo-principal"


class Apps:
    def __init__(self):
        self.state = "ACTIVE"
        self.client = CLIENT
        self.events = []
        self.pending = None
        self.snapshot = {"deployment_id": "old", "mode": "SNAPSHOT",
                         "source_code_path": "/Workspace/Users/operator@example.com/test-app"}
        self.lost_ack = False

    def get(self, name):
        assert name == NAME
        return SimpleNamespace(as_dict=lambda: {
            "name": name, "service_principal_client_id": self.client,
            "compute_status": {"state": self.state}, "active_deployment": dict(self.snapshot),
            "pending_deployment": self.pending,
        })

    def _change(self, name, state):
        assert name == NAME and self.state != state
        self.events.append(state)

        def result(timeout):
            assert timeout.total_seconds() > 0
            self.state = state
            if self.lost_ack:
                raise TimeoutError()

        return SimpleNamespace(result=result)

    def stop(self, name):
        return self._change(name, "STOPPED")

    def start(self, name):
        return self._change(name, "ACTIVE")


@pytest.fixture
async def upgrade(tmp_path):
    manifest = gcp_manifest()
    manifest.databricks.user = "operator@example.com"
    manifest.round5_gcp = seal(gcp_runner_sha256="0" * 64)
    generation = Generation(tmp_path)
    generation.app_record.write_text(json.dumps(dict(name=NAME, created=True, client_id=CLIENT)))
    workspace = SimpleNamespace(apps=Apps())
    fence = refresh._RefreshFence(manifest, workspace)
    assert fence.primary.endpoint_name == manifest.coordination_lakebase.endpoint_name
    fence.primary = InMemoryBoutLeaseStore(ring_key=fence.primary.ring_key)
    fence.warm = InMemoryRound5WarmStore()
    fence.journal = SimpleNamespace(unresolved_bout_ids=AsyncMock(return_value=()))
    await fence.warm.ensure_warming(
        installation_id=manifest.installation_id, warm_contract_sha256="b" * 64,
        process_epoch="old", broker_epoch="old", now=datetime.now(UTC))

    def install(check):
        check()
        assert workspace.apps.state == "STOPPED"
        assert fence.slot.coordinator_owner == fence.epoch
        assert len(fence.held) == 7
        if setup.round5_stale(manifest):
            workspace.apps.events.append("install")
            manifest.round5_gcp = seal()
        return manifest

    def deploy(updated, check):
        check()
        assert not setup.round5_stale(updated)
        assert workspace.apps.state == "ACTIVE"
        assert fence.slot.coordinator_owner == fence.epoch
        workspace.apps.events.append("deploy")
        return "https://test.example.com"

    async def run(**overrides):
        return await refresh._cutover(fence, workspace, manifest, generation, NAME, CLIENT,
                                      **({"install": install, "deploy": deploy} | overrides))

    return SimpleNamespace(run=run, fence=fence, apps=workspace.apps, workspace=workspace,
                           manifest=manifest, generation=generation, install=install,
                           marker=tmp_path/"runner-refresh.json")


@pytest.mark.parametrize("state", ["ACTIVE", "STOPPED"])
@pytest.mark.parametrize("lost_ack", [True, False])
async def test_old_warmer_is_excluded_through_deploy_and_all_leases_released(
    upgrade, state, lost_ack, monkeypatch,
):
    u = upgrade
    u.apps.state = state
    u.apps.lost_ack = lost_ack
    assert refresh.needs_refresh(u.manifest, u.generation)
    _, url = await u.run()
    assert url == "https://test.example.com"
    assert u.apps.events == (["STOPPED"] if state == "ACTIVE" else []) + [
        "install", "ACTIVE", "deploy"]
    assert refresh.needs_refresh(u.manifest, u.generation)
    ready = Mock(return_value={"round5_ring_ready": True})
    monkeypatch.setattr(gcp_lifecycle, "verify_readyz", ready)
    refresh.confirm_ready(u.generation, url, "test-profile")
    ready.assert_called_once_with(url, "test-profile", require_runners=True)
    assert not refresh.needs_refresh(u.manifest, u.generation)
    assert not u.marker.exists()
    expected = {round_ring_key(u.manifest.installation_id, r.value) for r in RoundId}
    expected.add(round_ring_key(u.manifest.installation_id, "survive_connection_spike",
                                cleanup=True))
    assert {s.ring_key for s, _ in u.fence.held} == expected
    for store, _ in u.fence.held:
        assert await store.current() is None
    with pytest.raises(WarmCoordinatorHeldError):
        await u.fence.warm.acquire_coordinator(
            installation_id=u.manifest.installation_id, process_epoch="old", broker_epoch="old",
            ttl=timedelta(seconds=90), now=datetime.now(UTC))


@pytest.mark.parametrize("busy", [*RoundId, "cleanup"])
async def test_active_bout_or_cleanup_is_not_stopped_even_on_partial_acquisition(upgrade, busy):
    u = upgrade
    store = u.fence.primary if busy == "cleanup" else u.fence.primary.for_ring_key(
        round_ring_key(u.manifest.installation_id, busy.value))
    lease = await store.claim(
        session_id="live", operator=BoutOperator(display_name="presenter", subject="existing"),
        phase="run_committed", session_state=SessionState.RUNNING, round_id="live",
        round_title="live", competitor_id="all", competitor_name="all", ttl=timedelta(minutes=5))
    with pytest.raises(GcpSetupError, match="active"):
        await u.run()
    assert not u.apps.events and not u.marker.exists()
    assert await store.current() == lease
    for held, _ in u.fence.held:
        assert await held.current() is None


@pytest.mark.parametrize("case", ["journal", "claim", "wrong-app", "pending", "auto-sync"])
async def test_ambiguous_or_busy_never_stops_an_app(upgrade, case):
    u = upgrade
    if case == "journal":
        u.fence.journal.unresolved_bout_ids.return_value = ("unsettled",)
    elif case == "claim":
        u.fence.warm.read = AsyncMock(return_value=SimpleNamespace(
            claim=object(), state=Round5WarmState.CLEANING))
    elif case == "wrong-app":
        u.apps.client = "unrelated"
    elif case == "pending":
        u.apps.pending = {"deployment_id": "other"}
    else:
        u.apps.snapshot["mode"] = "AUTO_SYNC"
    with pytest.raises(GcpSetupError):
        await u.run()
    assert not u.apps.events and not u.marker.exists()


async def test_old_coordinator_that_does_not_drain_restores_unmodified_app(upgrade, monkeypatch):
    u = upgrade
    monkeypatch.setattr(refresh, "_DRAIN_SECONDS", 0)
    await u.fence.warm.acquire_coordinator(
        installation_id=u.manifest.installation_id, process_epoch="old", broker_epoch="old",
        ttl=timedelta(seconds=90), now=datetime.now(UTC))
    with pytest.raises(GcpSetupError, match="still warming"):
        await u.run()
    assert u.apps.events == ["STOPPED", "ACTIVE"]
    assert not u.marker.exists()


async def test_setup_failure_after_vm_mutation_leaves_stopped_resumable_state(upgrade):
    u = upgrade
    with pytest.raises(RuntimeError, match="VM"):
        await u.run(install=Mock(side_effect=RuntimeError("VM failed")))
    assert u.apps.events == ["STOPPED"] and u.marker.is_file()
    assert refresh.needs_refresh(u.manifest, u.generation)
    assert json.loads(u.marker.read_text()) == dict(
        name=NAME, installation_id=u.manifest.installation_id, run_id=u.manifest.run_id,
        client_id=CLIENT)


async def test_failure_after_reseal_resumes_cutover_without_resetting_vms(upgrade, monkeypatch):
    u = upgrade
    with pytest.raises(RuntimeError, match="sync"):
        await u.run(deploy=Mock(side_effect=RuntimeError("sync failed")))
    assert u.apps.events == ["STOPPED", "install", "ACTIVE", "STOPPED"]
    assert not setup.round5_stale(u.manifest) and refresh.needs_refresh(u.manifest, u.generation)
    # A new process waiting out the previous lease takes the same durable slot.
    prior = u.fence
    fresh = refresh._RefreshFence(u.manifest, u.workspace)
    fresh.primary, fresh.journal, fresh.warm = prior.primary, prior.journal, prior.warm
    await prior.warm.heartbeat_coordinator(
        prior.slot, now=datetime.now(UTC), ttl=timedelta(0))
    deploy = Mock(return_value="https://test.example.com")
    await refresh._cutover(fresh, u.workspace, u.manifest, u.generation, NAME, CLIENT,
                           lambda check: u.manifest, deploy)
    deploy.assert_called_once()
    assert u.apps.events[-1] == "ACTIVE" and u.apps.events.count("install") == 1
    monkeypatch.setattr(gcp_lifecycle, "verify_readyz",
                        Mock(return_value={"round5_ring_ready": True}))
    refresh.confirm_ready(u.generation, deploy.return_value, "test-profile")
    assert not u.marker.exists()


async def test_unready_runner_never_allows_the_weaker_redeploy_on_retry(upgrade, monkeypatch):
    u = upgrade
    _, url = await u.run()
    verify = Mock(side_effect=[GcpSetupError("timeout"), {"ring_ready": True},
                               {"ring_ready": True, "round5_ring_ready": False},
                               {"ring_ready": True, "round5_ring_ready": True}])
    monkeypatch.setattr(gcp_lifecycle, "verify_readyz", verify)
    for _ in range(3):
        with pytest.raises(GcpSetupError):
            refresh.confirm_ready(u.generation, url, "test-profile")
        assert not setup.round5_stale(u.manifest)
        assert refresh.needs_refresh(u.manifest, u.generation)
    refresh.confirm_ready(u.generation, url, "test-profile")
    assert not refresh.needs_refresh(u.manifest, u.generation)
    assert all(call.kwargs["require_runners"] for call in verify.call_args_list)


def test_expired_maintenance_fence_cannot_apply_a_prepared_plan(tmp_path, monkeypatch):
    gen = Generation(tmp_path)
    gen.admin_password.write_text("fixture")
    terraform = gcp_lifecycle.Terraform(gen, inputs())
    run = Mock(side_effect=[
        SimpleNamespace(returncode=0), SimpleNamespace(returncode=2),
        SimpleNamespace(returncode=0, stdout=json.dumps({
            "complete": True, "applyable": True, "errored": False,
            "resource_changes": [{"change": {"actions": ["update"]}}],
        })),
    ])
    monkeypatch.setattr(terraform, "_terraform", run)
    with pytest.raises(GcpSetupError, match="lost"):
        terraform.apply(check=Mock(side_effect=GcpSetupError("lease lost")))
    assert [call.args[0] for call in run.call_args_list] == ["init", "plan", "show"]


def test_upgrade_path_neither_repairs_nor_grants_and_rechecks_after_fence_loss(
    tmp_path, monkeypatch,
):
    import databricks.sdk
    from test_gcp_lifecycle import sealed_round4
    from test_gcp_manifest import datastream_lane, spark_lane
    from test_manifest import _v7_round6

    gen = Generation(tmp_path)
    gen.restore_proof.write_text("{}")
    gen.app_record.write_text(json.dumps(dict(name=NAME, created=True, client_id=CLIENT)))
    manifest = sealed_round4(round4=spark_lane(), round6=datastream_lane())
    manifest.round6 = _v7_round6(manifest.round_lakebase(6))
    manifest.round5_gcp = seal(gcp_runner_sha256="0" * 64)
    workspace = SimpleNamespace()
    for key in ("DATABRICKS_APP_CLIENT_ID", "DATABRICKS_WAREHOUSE_ID",
                gcp_lifecycle.lifecycle.ROUND4_CATALOG_ENV, "DATABRICKS_CDF_CATALOG"):
        monkeypatch.setenv(key, "test")
    monkeypatch.setattr(databricks.sdk, "WorkspaceClient", lambda profile: workspace)
    monkeypatch.setattr(gcp_lifecycle.Terraform, "outputs", lambda self: OUTPUTS)
    monkeypatch.setattr(gcp_lifecycle, "ensure_app", lambda *a: CLIENT)
    monkeypatch.setattr(gcp_lifecycle, "gcp_client", lambda _: object())
    monkeypatch.setattr(gcp_lifecycle, "_round4_source",
                        lambda *a: SimpleNamespace(kind="EXTERNAL"))
    monkeypatch.setattr(gcp_lifecycle, "unreadable_features", lambda *a: ())
    monkeypatch.setattr(setup, "verify_refresh_targets", Mock())
    forbidden = Mock(side_effect=AssertionError("unguarded mutation"))
    for name in ("repair_round4_source", "grant_app_service_credential"):
        monkeypatch.setattr(gcp_lifecycle, name, forbidden)
    monkeypatch.setattr(setup, "install_round5", forbidden)
    monkeypatch.setattr(refresh, "refresh_and_deploy",
                        lambda *a: a[-1](Mock(side_effect=GcpSetupError("lease lost"))))
    with pytest.raises(GcpSetupError, match="lease lost"):
        gcp_lifecycle.GcpSetup(inputs(), gen)._rounds(manifest)
    forbidden.assert_not_called()


async def test_refresh_marker_cannot_retarget_another_installation(upgrade):
    u = upgrade
    u.marker.write_text('{"run_id": "other"}')
    with pytest.raises(GcpSetupError, match="another installation"):
        await u.run()
    assert not u.apps.events


async def test_lost_heartbeat_stops_reseal_and_holds_rings_until_the_worker_drains(
    upgrade, monkeypatch,
):
    u = upgrade
    entered = threading.Event()
    blocked = threading.Event()
    original = u.fence.primary.renew

    async def renew(lease, **kw):
        if entered.is_set():
            raise LeaseLostError("injected loss")
        return await original(lease, **kw)

    def install(check):
        entered.set()
        assert u.fence.lost.wait(4)
        assert u.fence.primary._lease is not None
        blocked.set()
        check()
        pytest.fail("published a stale seal")

    monkeypatch.setattr(refresh, "_HEARTBEAT", 0.01)
    monkeypatch.setattr(u.fence.primary, "renew", renew)
    with pytest.raises(GcpSetupError, match="fence"):
        await u.run(install=install)
    assert blocked.is_set() and not await u.fence.primary.current()
    assert u.apps.events == ["STOPPED"] and u.marker.is_file()


async def test_cancelled_refresh_drains_before_releasing(upgrade):
    u = upgrade
    entered = threading.Event()
    drained = threading.Event()

    def install(check):
        entered.set()
        assert u.fence.lost.wait(4)
        assert u.fence.primary._lease is not None
        drained.set()
        check()

    task = asyncio.create_task(u.run(install=install))
    assert await asyncio.to_thread(entered.wait, 4)
    task.cancel()
    with pytest.raises(asyncio.CancelledError):
        await task
    assert drained.is_set() and await u.fence.primary.current() is None
    assert u.apps.events == ["STOPPED"] and u.marker.is_file()


def test_new_install_and_current_runner_redeploy_do_not_use_the_outage_path(tmp_path):
    generation = Generation(tmp_path)
    manifest = gcp_manifest()
    assert not refresh.needs_refresh(manifest, generation)
    manifest.round5_gcp = seal()
    assert not refresh.needs_refresh(manifest, generation)


def test_google_retry_cannot_write_after_maintenance_lease_is_lost():
    api, transport, _ = client([("POST", "/reset", error(429, "RESOURCE_EXHAUSTED", "wait")),
                                 ("POST", "/reset", ok({"name": "must-not-send"}))])
    api._before_write = Mock(side_effect=[None, GcpSetupError("fence lost")])
    with pytest.raises(GcpSetupError, match="fence lost"):
        api.reset_instance("us-west1-b", "runner")
    assert len(transport.calls) == 1


@pytest.mark.parametrize("conflict", [None, "uid", "service-account", "run", "control", "zone"])
def test_exact_vm_identity_required_before_refresh(conflict):
    import copy

    outputs = copy.deepcopy(OUTPUTS)
    manifest = gcp_manifest()
    gcp = manifest.gcp
    outputs.update(bucket={"name": gcp.bucket}, round5_runner_egress_ip="203.0.113.7")
    outputs["secrets"]["alloydb_password"] = {"secret_id": "lad-test-alloydb-password"}
    targets = setup.runner_targets(outputs, project=gcp.project_id, region=gcp.region)
    vms = {}
    for index, target in enumerate(targets):
        key = f"runner-{index}"
        runner = outputs["round5_runners"][key]
        outputs["round5_control"][key]["topic"] = f"topic-{index}"
        runner["instance_id"] = str(index + 1)
        runner["service_account"] = gcp.runner_service_account
        vms[target.vm_name] = dict(
            name=target.vm_name, id=runner["instance_id"], status="RUNNING", zone=gcp.zone,
            serviceAccounts=[{"email": gcp.runner_service_account}],
            labels={"anti-demo-run-id": manifest.run_id, "anti-demo-runner": key,
                    "anti-demo-round": "r5", "managed-by": "terraform"})
    manifest.round5_gcp = seal(
        network_sha256=setup.network_sha256(outputs),
        runner_service_account=gcp.runner_service_account,
        lakebase_runner_vm=targets[0].vm_name, competitor_runner_vm=targets[1].vm_name,
        lakebase_control_topic="topic-0", competitor_control_topic="topic-1")
    api = SimpleNamespace(project=gcp.project_id, get_compute_instance=lambda zone, name: vms[name])
    if not conflict:
        setup.verify_refresh_targets(api, manifest, outputs)
        return
    vm = vms[targets[1].vm_name]
    if conflict == "uid":
        vm["id"] = "999"
    elif conflict == "service-account":
        vm["serviceAccounts"] = []
    elif conflict == "run":
        vm["labels"]["anti-demo-run-id"] = "other"
    elif conflict == "control":
        outputs["round5_control"]["runner-1"]["topic"] = "other"
    else:
        vm["zone"] = "us-west1-c"
    with pytest.raises(setup.RunnerInstallError):
        setup.verify_refresh_targets(api, manifest, outputs)
