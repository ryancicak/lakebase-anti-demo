"""The GCP sweep, the catalog and the fight card share evidence, not a live read."""

from __future__ import annotations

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
    monkeypatch.setattr(selfheal, "_OBSERVED", (0.0, None))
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
