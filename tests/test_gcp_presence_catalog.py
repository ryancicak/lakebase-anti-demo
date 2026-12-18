"""The GCP sweep, the catalog and the fight card share evidence, not a live read."""

from __future__ import annotations

import asyncio
import threading
from contextlib import asynccontextmanager
from types import SimpleNamespace

import pytest
from fastapi import FastAPI
from httpx import ASGITransport, AsyncClient
from test_gcp_inventory import full_install
from test_gcp_manifest import BUCKET, account, datastream_lane, spark_lane
from test_gcp_runtime import FakeGoogle

from server import api, lifecycle, round_availability, selfheal
from server.gcp_manifest import GcpDatastreamLaneSeal, GcpSparkLaneSeal
from server.manager import RunManager
from server.manifest import DemoManifest
from server.models import RoundId
from server.reconcile import (
    PRESENCE_MISSING,
    PRESENCE_NEVER_CHECKED,
    PRESENCE_PRESENT,
    PRESENCE_UNVERIFIED,
    InstallationPresence,
    ReconciliationReport,
)

R1, R2, R3, R4, R5, R6 = RoundId


def _installation(*, lanes: bool = True) -> DemoManifest:
    manifest = full_install()
    if lanes:
        manifest.gcp.round4 = GcpSparkLaneSeal.model_validate(spark_lane())
        manifest.gcp.round6 = GcpDatastreamLaneSeal.model_validate(datastream_lane())
    return manifest


def _client() -> AsyncClient:
    def no_factory(*_args):
        pytest.fail("the catalog constructed a live adapter")

    app = FastAPI()
    app.include_router(api.router)
    app.state.run_manager = RunManager(
        cloud="gcp",
        model_score_factory=no_factory,
        connection_spike_factory=no_factory,
        live_orders_factory=no_factory,
    )
    return AsyncClient(transport=ASGITransport(app=app), base_url="http://anti-demo.test")


async def _catalog(client: AsyncClient) -> dict[RoundId, dict]:
    response = await client.get("/api/catalog")
    assert response.status_code == 200
    return {RoundId(item["id"]): item for item in response.json()["rounds"]}


async def test_stale_cloud_asset_hits_cannot_keep_round_three_ready(monkeypatch):
    manifest = _installation()
    # Independent views: Cloud Asset still has the pre-delete snapshot, including the primary.
    index = FakeGoogle(manifest)
    live = FakeGoogle(manifest, gone=("r3-src",))
    monkeypatch.setattr(live, "search_resources", index.search_resources)
    monkeypatch.setattr("server.gcp_runtime.app_gcp_client", lambda _: live)
    monkeypatch.setattr(lifecycle, "load_manifest", lambda: pytest.fail("read a local manifest"))
    lifecycle.reset_installation_presence_cache()

    loss = lifecycle.installation_presence(manifest=manifest)
    assert (loss.state, loss.absent, loss.affected_rounds) == (PRESENCE_MISSING, 2, {R3})
    assert live.asked("list_clusters") == [manifest.gcp.region]
    assert not live.asked("get_instance")
    assert api._catalog_presence("gcp") is loss
    calls = list(live.calls)
    async with _client() as client:
        catalog = await _catalog(client)
    assert {key for key, item in catalog.items() if item["availability"] != "ready"} == {R3}
    assert live.calls == calls and len(index.asked("search_resources")) == 1


@pytest.mark.parametrize("failure", ["denied", "malformed"])
def test_untrustworthy_live_cluster_evidence_is_neither_present_nor_missing(monkeypatch, failure):
    manifest = _installation()
    google = FakeGoogle(manifest, refused="list_clusters")
    if failure == "malformed":
        monkeypatch.setattr(google, "list_clusters", lambda _: [{"name": "r3-src"}])
    monkeypatch.setattr("server.gcp_runtime.app_gcp_client", lambda _: google)
    presence, _, ttl = lifecycle._observe_gcp_presence(manifest)
    assert presence.state == PRESENCE_UNVERIFIED
    assert not presence.absent and not presence.affected_rounds
    assert ttl == lifecycle.INSTALLATION_PRESENCE_FAILURE_TTL_SECONDS
    assert not google.asked("list_global_addresses")


async def test_catalog_and_board_use_the_last_sweep_until_another_answers(monkeypatch) -> None:
    manifest = _installation()
    google = FakeGoogle(manifest, gone=("r3-src",))
    monkeypatch.setattr("server.gcp_runtime.app_gcp_client", lambda _: google)
    monkeypatch.setattr(lifecycle, "load_manifest", lambda: pytest.fail("catalog read a manifest"))
    lifecycle.reset_deployed_aws_posture_cache()
    lifecycle.deployed_aws_posture(manifest=manifest)
    monkeypatch.setenv("ANTI_DEMO_ENV", "databricks-app")
    lifecycle.reset_installation_presence_cache()

    async with _client() as client:
        assert api._catalog_presence("gcp").state == PRESENCE_NEVER_CHECKED
        assert all(item["availability"] == "ready" for item in (await _catalog(client)).values())
        assert not google.calls

        loss = lifecycle.installation_presence(manifest=manifest)
        assert loss.verified_missing and lifecycle.cached_installation_report() is None
        assert loss.affected_rounds == {R3}
        # Expired, but still the last evidence. Only the sweep is allowed to replace it.
        monkeypatch.setattr(lifecycle, "_INSTALLATION_PRESENCE", (0.0, loss, None))
        google.gone.clear()
        calls = list(google.calls)
        catalog = await _catalog(client)
        board = (await client.get("/api/bout/all")).json()["rounds"]
        assert google.calls == calls
        assert catalog[R3]["availability"] == "unavailable"
        assert catalog[R3]["availability_reason"] == loss.detail
        assert "r3-src" not in loss.detail and "AWS" not in loss.detail
        assert "Google Cloud" in catalog[R3]["availability_headline"]
        assert not board[R3]["can_start"] and board[R3]["state"] == "unavailable"
        for other in (R1, R2, R4, R5, R6):
            assert catalog[other]["availability"] == "ready"
            assert "availability_reason" not in catalog[other]
        assert board[R1]["can_start"]

        assert lifecycle.installation_presence(manifest=manifest).state == PRESENCE_PRESENT
        assert (await _catalog(client))[R3]["availability"] == "ready"


async def test_a_forced_recheck_does_not_reopen_round_three_while_waiting(monkeypatch) -> None:
    manifest = _installation()
    google = FakeGoogle(manifest)
    monkeypatch.setattr("server.gcp_runtime.app_gcp_client", lambda _: google)
    monkeypatch.setattr(lifecycle, "load_manifest", lambda: manifest)
    lifecycle.reset_installation_presence_cache()
    assert (await selfheal.observe_presence())[0].state == PRESENCE_PRESENT

    # /readyz has seen the loss since the last banner poll.
    google.gone.add("r3-src")
    lifecycle.reset_installation_presence_cache()
    loss = lifecycle.installation_presence()
    assert loss.affected_rounds == {R3}
    assert (await selfheal.observe_presence())[0] is loss

    def during_recheck(_manifest):
        assert api._catalog_presence("gcp") is loss
        return google

    monkeypatch.setattr("server.gcp_runtime.app_gcp_client", during_recheck)
    google.gone.clear()
    fresh, _age = await selfheal.observe_presence(force=True)
    assert fresh.state == PRESENCE_PRESENT and api._catalog_presence("gcp") is fresh


@asynccontextmanager
async def _delayed_sweep(monkeypatch, *, manifest=None):
    """Hold the first worker after it has read the inventory, before it can publish."""
    measured = threading.Event()
    release = threading.Event()
    sweep = lifecycle._observe_installation_presence

    def hold_first(manifest):
        result = sweep(manifest)
        if not measured.is_set():
            measured.set()
            assert release.wait(timeout=5)
        return result

    monkeypatch.setattr(lifecycle, "_observe_installation_presence", hold_first)
    pending = asyncio.create_task(lifecycle.installation_presence_async(manifest=manifest))
    try:
        assert await asyncio.to_thread(measured.wait, 5)
        yield pending
    finally:
        release.set()
        await pending


@pytest.mark.parametrize("sync_first", [False, True])
async def test_normal_polls_share_one_worker_even_when_the_first_disconnects(
    monkeypatch, sync_first
) -> None:
    loop = asyncio.get_running_loop()
    entered = asyncio.Event()
    release = threading.Event()
    present = InstallationPresence(PRESENCE_PRESENT, cloud="gcp")
    submitted = []
    submit = loop.run_in_executor

    def record(executor, fn, *args):
        submitted.append(fn)
        return submit(executor, fn, *args)

    def sweep(_manifest):
        loop.call_soon_threadsafe(entered.set)
        assert release.wait(timeout=5)
        return present, None, lifecycle.INSTALLATION_PRESENCE_TTL_SECONDS

    lifecycle.reset_installation_presence_cache()
    monkeypatch.setattr(lifecycle, "_observe_installation_presence", sweep)
    monkeypatch.setattr(loop, "run_in_executor", record)
    first = asyncio.create_task(
        asyncio.to_thread(lifecycle.installation_presence)
        if sync_first else lifecycle.installation_presence_async()
    )
    followers = []
    try:
        await asyncio.wait_for(entered.wait(), timeout=5)
        first.cancel()
        with pytest.raises(asyncio.CancelledError):
            await first

        # All polls enter before the marker, while the first worker is still blocked.
        followers = [asyncio.create_task(selfheal.observe_presence()) for _ in range(40)]
        marker = asyncio.Event()
        loop.call_soon(marker.set)
        await marker.wait()
        cancelled = followers.pop()
        cancelled.cancel()
        with pytest.raises(asyncio.CancelledError):
            await cancelled
        assert not any(task.done() for task in followers)
    finally:
        release.set()
        responses = await asyncio.gather(*followers)

    assert len(submitted) == 1  # Not even a waiting thread per poll.
    assert all(answer is present for answer, _ in responses)


async def test_a_late_healthy_sweep_cannot_reopen_a_forced_loss(monkeypatch) -> None:
    manifest = _installation()
    google = FakeGoogle(manifest)
    monkeypatch.setattr("server.gcp_runtime.app_gcp_client", lambda _: google)
    monkeypatch.setattr(lifecycle, "load_manifest", lambda: manifest)
    lifecycle.reset_installation_presence_cache()

    async with _delayed_sweep(monkeypatch) as pending:
        google.gone.add("r3-src")
        loss, _ = await selfheal.observe_presence(force=True)
        assert loss.affected_rounds == {R3}

    assert pending.result() is loss
    assert api._catalog_presence("gcp") is loss
    assert (await selfheal.observe_presence())[0] is loss
    assert not selfheal.build_offer(loss, selfheal.ManifestState(exists=True)).offered
    async with _client() as client:
        assert (await _catalog(client))[R3]["availability"] == "unavailable"


async def test_a_late_worker_cannot_clear_or_renew_a_retained_loss(monkeypatch) -> None:
    manifest = _installation()
    google = FakeGoogle(manifest, gone=("r3-src",))
    monkeypatch.setattr("server.gcp_runtime.app_gcp_client", lambda _: google)
    monkeypatch.setattr(lifecycle, "load_manifest", lambda: manifest)
    lifecycle.reset_installation_presence_cache()
    loss = lifecycle.installation_presence()
    assert loss.affected_rounds == {R3}

    google.gone.clear()
    lifecycle.reset_installation_presence_cache(rechecking=True)
    async with _delayed_sweep(monkeypatch) as pending:
        lifecycle.reset_installation_presence_cache(rechecking=True)

    assert pending.result() is loss
    assert api._catalog_presence("gcp") is loss
    assert (await selfheal.observe_presence())[0].state == PRESENCE_PRESENT


@pytest.mark.parametrize("rechecking", [False, True])
async def test_reset_without_a_verdict_discards_the_pending_report(monkeypatch, rechecking) -> None:
    report = ReconciliationReport(run_id="old")
    monkeypatch.setattr(lifecycle, "load_manifest", lambda: SimpleNamespace(cloud="aws"))
    monkeypatch.setattr(lifecycle, "reconcile_live", lambda *_: report)
    lifecycle.reset_installation_presence_cache()
    async with _delayed_sweep(monkeypatch) as pending:
        lifecycle.reset_installation_presence_cache(rechecking=rechecking)

    assert pending.result().state == PRESENCE_NEVER_CHECKED
    assert lifecycle.last_installation_presence() is None
    assert lifecycle.cached_installation_report() is None


async def test_a_superseded_sweep_cannot_borrow_another_clouds_verdict(monkeypatch) -> None:
    manifest = _installation()
    google = FakeGoogle(manifest, gone=("r3-src",))
    monkeypatch.setattr("server.gcp_runtime.app_gcp_client", lambda _: google)
    monkeypatch.setattr(lifecycle, "load_manifest", lambda: manifest)
    report = ReconciliationReport(run_id="new")
    monkeypatch.setattr(lifecycle, "reconcile_live", lambda *_: report)
    lifecycle.reset_installation_presence_cache()

    async with _delayed_sweep(monkeypatch) as pending:
        current = await lifecycle.installation_presence_async(manifest=SimpleNamespace(cloud="aws"))
    assert pending.result() == InstallationPresence(PRESENCE_NEVER_CHECKED, cloud="gcp")
    assert lifecycle.last_installation_presence() is current
    assert lifecycle.cached_installation_report() is report
    assert lifecycle.installation_presence(manifest=manifest).affected_rounds == {R3}
    assert lifecycle.cached_installation_report() is None


async def test_refresh_and_cached_answers_are_scoped_to_the_installation(monkeypatch) -> None:
    one = SimpleNamespace(cloud="azure", installation_id="one", run_id="run")
    two = SimpleNamespace(cloud="azure", installation_id="two", run_id="run")

    def sweep(manifest):
        state = PRESENCE_PRESENT if manifest is one else PRESENCE_UNVERIFIED
        return InstallationPresence(state, cloud="azure"), None, 30.0

    monkeypatch.setattr(lifecycle, "_observe_installation_presence", sweep)
    lifecycle.reset_installation_presence_cache()
    async with _delayed_sweep(monkeypatch, manifest=one) as pending:
        other = await lifecycle.installation_presence_async(manifest=two)
        assert other.state == PRESENCE_UNVERIFIED
        assert lifecycle.installation_observation_after(other)[0] is other
    assert pending.result().state == PRESENCE_NEVER_CHECKED
    assert lifecycle.installation_presence(manifest=one).state == PRESENCE_PRESENT


@pytest.mark.parametrize("replace", [False, True])
async def test_a_late_banner_cannot_republish_an_invalidated_recovery_offer(
    monkeypatch, replace
) -> None:
    """The worker finished before the reset; its coroutine resumes only afterwards."""
    missing = InstallationPresence(PRESENCE_MISSING, sealed=1, absent=1)
    present = InstallationPresence(PRESENCE_PRESENT, sealed=1)
    answers = iter((missing, present))
    monkeypatch.setattr(
        lifecycle,
        "_observe_installation_presence",
        lambda _: (next(answers), None, lifecycle.INSTALLATION_PRESENCE_TTL_SECONDS),
    )
    measured, release = asyncio.Event(), asyncio.Event()
    real = selfheal.installation_presence_async

    async def delay_first():
        result = await real()
        if not measured.is_set():
            measured.set()
            await release.wait()
        return result

    monkeypatch.setattr(selfheal, "installation_presence_async", delay_first)
    pending = asyncio.create_task(selfheal.observe_presence(force=True))
    try:
        await asyncio.wait_for(measured.wait(), timeout=5)
        if replace:
            assert (await selfheal.observe_presence(force=True))[0] is present
        else:
            lifecycle.reset_installation_presence_cache()
    finally:
        release.set()
        late, _ = await pending

    assert late.state == (PRESENCE_PRESENT if replace else PRESENCE_NEVER_CHECKED)
    assert not selfheal.build_offer(late, selfheal.ManifestState(exists=True)).offered
    assert (await selfheal.observe_presence())[0] is present


async def test_banner_uses_the_sweeps_age_and_both_expiries(monkeypatch) -> None:
    now = 100.0
    monkeypatch.setattr(lifecycle, "time", SimpleNamespace(monotonic=lambda: now))
    manifest = _installation()
    google = FakeGoogle(manifest, refused="get_bucket")
    monkeypatch.setattr("server.gcp_runtime.app_gcp_client", lambda _: google)
    monkeypatch.setattr(lifecycle, "load_manifest", lambda: manifest)
    lifecycle.reset_installation_presence_cache()

    failed = lifecycle.installation_presence()
    assert failed.state == PRESENCE_UNVERIFIED
    google.refused = None
    google.gone.add("r3-src")
    now += lifecycle.INSTALLATION_PRESENCE_FAILURE_TTL_SECONDS - 1
    assert await selfheal.observe_presence() == (failed, now - 100.0)
    now += 1
    loss, _ = await selfheal.observe_presence()
    assert loss.affected_rounds == {R3}
    google.gone.clear()
    now += lifecycle.INSTALLATION_PRESENCE_TTL_SECONDS - 1
    assert (await selfheal.observe_presence())[0] is loss
    now += 1
    assert (await selfheal.observe_presence())[0].state == PRESENCE_PRESENT


async def test_failed_sweep_backs_off_from_completion_but_ages_from_start(monkeypatch) -> None:
    now = 100.0
    monkeypatch.setattr(lifecycle, "time", SimpleNamespace(monotonic=lambda: now))
    blind = InstallationPresence(PRESENCE_UNVERIFIED)
    present = InstallationPresence(PRESENCE_PRESENT)
    timeout = lifecycle.INSTALLATION_PRESENCE_FAILURE_TTL_SECONDS

    def slow_read(_manifest):
        nonlocal now
        now += 2 * timeout
        return blind, None, timeout

    lifecycle.reset_installation_presence_cache()
    monkeypatch.setattr(lifecycle, "_observe_installation_presence", slow_read)
    assert await selfheal.observe_presence() == (blind, 2 * timeout)
    monkeypatch.setattr(
        lifecycle,
        "_observe_installation_presence",
        lambda _: (present, None, lifecycle.INSTALLATION_PRESENCE_TTL_SECONDS),
    )
    now += timeout - 1
    assert await selfheal.observe_presence() == (blind, 3 * timeout - 1)
    now += 1
    assert await selfheal.observe_presence() == (present, 0.0)


@pytest.mark.parametrize(
    "gone, affected",
    [
        (("r2-src-primary",), {R2}),
        (("r4-src", "r6-src-primary"), {R4, R6}),
        (("r5-src",), {R5}),
        (("r5-runner-0",), {R5}),
        (("r5-runner-1-control",), {R5}),
        ((account("runner"),), {R5}),
        ((account("spark"),), {R4, R6}),
        ((BUCKET,), {R4, R6}),
        (("anti-demo-test-subnet",), {R4, R5, R6}),
        (("anti-demo-test-net",), {R2, R3, R4, R5, R6}),
    ],
)
async def test_only_rounds_using_missing_residents_are_withdrawn(
    monkeypatch, gone, affected
) -> None:
    manifest = _installation()
    google = FakeGoogle(manifest, gone=gone, lagging=gone)
    monkeypatch.setattr("server.gcp_runtime.app_gcp_client", lambda _: google)
    lifecycle.reset_installation_presence_cache()
    presence = lifecycle.installation_presence(manifest=manifest)
    assert presence.state == PRESENCE_MISSING and presence.affected_rounds == affected
    async with _client() as client:
        catalog = await _catalog(client)
    assert {key for key, item in catalog.items() if item["availability"] != "ready"} == affected


@pytest.mark.parametrize("refused", [None, "get_bucket"])
async def test_an_unsealed_opponent_or_unverified_sweep_cannot_close_a_round(
    monkeypatch, refused
) -> None:
    manifest = _installation(lanes=False)
    gone = ("r3-src",) if refused else ("r4-src", "r6-src", account("spark"))
    google = FakeGoogle(manifest, gone=gone, refused=refused)
    monkeypatch.setattr("server.gcp_runtime.app_gcp_client", lambda _: google)
    lifecycle.reset_installation_presence_cache()
    presence = lifecycle.installation_presence(manifest=manifest)
    assert presence.state == (PRESENCE_UNVERIFIED if refused else PRESENCE_MISSING)
    assert not presence.affected_rounds and not presence.capabilities
    async with _client() as client:
        catalog = await _catalog(client)
    assert all(item["availability"] == "ready" for item in catalog.values())


def test_a_missing_runner_does_not_promise_automatic_rewarming(monkeypatch) -> None:
    manifest = _installation()
    google = FakeGoogle(manifest, gone=("r5-runner-0",))
    monkeypatch.setattr("server.gcp_runtime.app_gcp_client", lambda _: google)
    lifecycle.reset_installation_presence_cache()
    signals = round_availability.AvailabilitySignals(
        presence=lifecycle.installation_presence(manifest=manifest),
        round5_ring_ready=False,
        round5_start_stage="rewarming",
    )
    refusal = round_availability.refusal(R5, signals)
    assert refusal is not None and "missing" in refusal.headline
    assert refusal.reason_code is None
