"""The serving App on a GCP installation: every builder hands it to the GCP side, which says by
name what is not written yet (Phase 2 wave 2) rather than run another cloud's lane.

"Nothing to do with the other two" is a test, not a promise (GCP design 11.5): each path here runs
with boto3's constructors and the Azure runtime's builders made to raise. Identifiers are
placeholders; nothing here reaches Google or Databricks.
"""

from __future__ import annotations

import asyncio
from typing import Any

import boto3
import pytest
from test_manifest_v9 import gcp_manifest

from server import azure_runtime, lifecycle
from server.capacity import build_capacity_disclosure
from server.gcp_api import GcpClient
from server.gcp_runtime import (
    GcpRuntimeError,
    app_gcp_client,
    build_gcp_round4_race_engine,
    build_gcp_round6_race_engine,
    gcp_section,
)
from server.models import CompetitorId, RoundId
from server.pricing import build_cost_receipt
from server.targets import TargetResolver

OTHER_CLOUDS_WORDS = ("AWS", "Aurora", "RDS", "Glue", "DMS", "Azure", "Data Factory",
                      "Flexible Server")


@pytest.fixture(autouse=True)
def no_other_cloud(monkeypatch):
    def refuse(*_args: Any, **_kwargs: Any) -> Any:
        raise AssertionError("a GCP installation's path reached another cloud")

    monkeypatch.setattr(boto3, "Session", refuse)
    monkeypatch.setattr(boto3, "client", refuse)
    for name in ("build_azure_safe_change_engine", "build_azure_recovery_engine",
                 "build_azure_round4_race_engine", "build_azure_round6_race_engine",
                 "app_arm_client"):
        monkeypatch.setattr(azure_runtime, name, refuse)


class FakeRunner:
    async def json(self, *_args: Any, **_kwargs: Any) -> Any:
        raise AssertionError("no Databricks call at construction")


def test_rounds_two_and_three_build_alloydb_lanes_on_the_shared_engines():
    from test_gcp_manifest import cluster
    from test_gcp_manifest import manifest as gcp_section_values

    from server.bout_limit import BOUT_TIME_LIMIT_SECONDS
    from server.gcp_recovery import AlloyDbRecoveryAdapter
    from server.gcp_safe_change import AlloyDbSafeChangeAdapter
    from server.recovery_live import build_recovery_engine
    from server.safe_change_live import SafeChangeLiveConfigurationError, build_safe_change_engine

    engine = build_safe_change_engine(gcp_manifest(), databricks_runner=FakeRunner(),
                                      environment={})
    assert set(engine.competitors) == {CompetitorId.ALLOYDB_POSTGRES}
    lane = engine.competitors[CompetitorId.ALLOYDB_POSTGRES]
    assert type(lane) is AlloyDbSafeChangeAdapter and lane.source_id == "r2-src"
    assert (engine.scope.cloud, engine.scope.gcp_project_id, engine.scope.gcp_region) == (
        "gcp", "example-project", "us-west1")
    assert engine.scope.azure_subscription_id == "" and engine.scope.aws_account_id == ""
    # The bout's 900 s limit, as the Azure edition takes it, not the engine's own default.
    assert engine.run_timeout_seconds == BOUT_TIME_LIMIT_SECONDS
    # Nothing was asked of Google or Secret Manager at construction.
    assert lane._api._token is None and lane._cached_password is None

    recovery = build_recovery_engine(gcp_manifest(), cleanup_only=True)
    recovery_lane = recovery.competitors[CompetitorId.ALLOYDB_POSTGRES]
    assert type(recovery_lane) is AlloyDbRecoveryAdapter and recovery_lane.source_id == "r3-src"
    assert recovery.scope == engine.scope

    with pytest.raises(SafeChangeLiveConfigurationError, match="must be 2 or 3"):
        build_safe_change_engine(gcp_manifest(), round_number=4, databricks_runner=FakeRunner(),
                                 environment={})
    only_r2 = gcp_manifest(gcp=gcp_section_values(clusters={"r2": cluster("r2-src", 2)}))
    with pytest.raises(SafeChangeLiveConfigurationError, match="Round 3's AlloyDB cluster"):
        build_recovery_engine(only_r2, cleanup_only=True)


def test_rounds_four_and_six_race_lakebase_alone_until_their_lanes_are_sealed(monkeypatch):
    from types import SimpleNamespace

    from test_manifest import _round5_round4_resources, _v7_round6

    from server import live_orders, model_score_live
    from server.round4_race_live import build_round4_race_engine
    from server.round6_race_live import build_round6_race_engine

    monkeypatch.setattr(model_score_live, "WorkspaceClient", lambda *_a, **_k: SimpleNamespace())
    monkeypatch.setattr(live_orders, "WorkspaceClient", lambda *_a, **_k: SimpleNamespace())
    base = gcp_manifest()
    round4_lakebase = base.round_lakebase(4)
    round4 = _round5_round4_resources().model_copy(update={
        "project_uid": round4_lakebase.project_uid, "branch_uid": round4_lakebase.branch_uid,
        "branch": round4_lakebase.branch_name, "endpoint_name": round4_lakebase.endpoint_name})
    contract = model_score_live.ModelScoreContract(
        pipeline_id=round4.pipeline_id, source_table=round4.source_table_full_name,
        synced_table=f"{round4.physical_database}.{round4.physical_schema}.{round4.physical_table}")
    manifest = gcp_manifest(round4=round4.model_copy(update={"contract_sha256": contract.sha256}),
                            round6=_v7_round6(base.round_lakebase(6)))

    engine4 = build_round4_race_engine(manifest, CompetitorId.ALLOYDB_POSTGRES)
    assert [type(lane).__name__ for lane in engine4.lanes] == ["LakebaseSyncLane"]
    engine6 = build_round6_race_engine(manifest, CompetitorId.ALLOYDB_POSTGRES)
    assert [type(lane).__name__ for lane in engine6.lanes] == ["LakebaseFeedLane"]
    with pytest.raises(GcpRuntimeError, match="races AlloyDB, not"):
        build_gcp_round4_race_engine(manifest, CompetitorId.RDS_POSTGRES)
    with pytest.raises(GcpRuntimeError, match="races AlloyDB, not"):
        build_gcp_round6_race_engine(manifest, CompetitorId.AZURE_POSTGRES)


def test_sealed_spark_and_datastream_lanes_build_real_engines_without_asking_google(monkeypatch):
    from types import SimpleNamespace

    from test_gcp_manifest import cluster, datastream_lane, spark_lane
    from test_gcp_manifest import manifest as gcp_section_values
    from test_manifest import _round5_round4_resources, _v7_round6

    from server import gcp_runtime, live_orders, model_score_live

    monkeypatch.setattr(model_score_live, "WorkspaceClient", lambda *_a, **_k: SimpleNamespace())
    monkeypatch.setattr(live_orders, "WorkspaceClient", lambda *_a, **_k: SimpleNamespace())

    def no_token() -> Any:
        raise AssertionError("a Google token was asked for at construction")

    monkeypatch.setattr(gcp_runtime, "gcloud_token_source", lambda: no_token)
    clusters = {key: cluster(f"{key}-src", int(key[1:])) for key in ("r2", "r3", "r4", "r6")}
    base = gcp_manifest(gcp=gcp_section_values(clusters=clusters, round4=spark_lane(),
                                               round6=datastream_lane()))
    round4_lakebase = base.round_lakebase(4)
    round4 = _round5_round4_resources().model_copy(update={
        "project_uid": round4_lakebase.project_uid, "branch_uid": round4_lakebase.branch_uid,
        "branch": round4_lakebase.branch_name, "endpoint_name": round4_lakebase.endpoint_name})
    contract = model_score_live.ModelScoreContract(
        pipeline_id=round4.pipeline_id, source_table=round4.source_table_full_name,
        synced_table=f"{round4.physical_database}.{round4.physical_schema}.{round4.physical_table}")
    manifest = base.model_copy(update={
        "round4": round4.model_copy(update={"contract_sha256": contract.sha256}),
        "round6": _v7_round6(base.round_lakebase(6))})

    engine4 = build_gcp_round4_race_engine(manifest, CompetitorId.ALLOYDB_POSTGRES)
    assert [type(lane).__name__ for lane in engine4.lanes] == ["LakebaseSyncLane",
                                                                "Round4SparkLane"]
    assert engine4.lanes[1].label == "Serverless for Apache Spark → AlloyDB for PostgreSQL"
    engine6 = build_gcp_round6_race_engine(manifest, CompetitorId.ALLOYDB_POSTGRES)
    assert [type(lane).__name__ for lane in engine6.lanes] == ["LakebaseFeedLane",
                                                                "Round6DatastreamLane"]
    assert engine6.lanes[1].label == "Datastream + Serverless Spark from AlloyDB for PostgreSQL"
    for lane in (engine4.lanes[1], engine6.lanes[1]):
        assert not any(word in lane.label for word in OTHER_CLOUDS_WORDS)


def test_round_one_times_lakebase_alone_without_asking_google() -> None:
    _lakebase, alloydb = TargetResolver().resolve(CompetitorId.ALLOYDB_POSTGRES)
    assert alloydb.name == "AlloyDB"
    verdict = asyncio.run(alloydb.assert_armed())
    assert verdict["eligible"] is False and verdict["state"] == "NO_SCALE_TO_ZERO"
    assert verdict["gcp_calls"] == 0 and "412 s" in str(verdict["reason"])


@pytest.mark.parametrize("round_id", list(RoundId), ids=lambda item: item.value)
def test_capacity_and_cost_name_googles_products_alone(round_id: RoundId) -> None:
    capacity = build_capacity_disclosure(round_id, CompetitorId.ALLOYDB_POSTGRES)
    receipt = build_cost_receipt(round_id, CompetitorId.ALLOYDB_POSTGRES)
    words = capacity.model_dump_json() + receipt.model_dump_json()
    found = [word for word in OTHER_CLOUDS_WORDS if word in words]
    assert not found, found
    assert receipt.region == "us-west1"
    # Lakebase's GCP rate is the workspace's own: pending, never AWS's $0.26/DBU.
    assert all(line.unit_rate_usd is None for line in receipt.lines if line.lane_id == "lakebase")
    if round_id is RoundId.WAKE_IDLE_APP:
        assert [lane.lane_id for lane in capacity.lanes] == ["lakebase"]
        assert "no cluster stands" in capacity.note
    elif round_id in (RoundId.PUT_MODEL_SCORE_IN_APP, RoundId.ANALYZE_LIVE_ORDERS):
        assert [lane.lane_id for lane in capacity.lanes] == ["lakebase"]
        assert "times data movement" in capacity.note
    else:
        competitor = capacity.lanes[1]
        assert (competitor.product, competitor.configured, competitor.memory) == (
            "AlloyDB", "2 vCPU / 16 GiB basic primary", "16 GiB")
        assert "favors AlloyDB" in capacity.note or "same memory" in capacity.note


def test_the_receipt_prices_alloydbs_primary_from_its_published_rates() -> None:
    receipt = build_cost_receipt(RoundId.MAKE_SCHEMA_CHANGE_SAFELY, CompetitorId.ALLOYDB_POSTGRES)
    by_component = {line.component: line for line in receipt.lines}
    primary = by_component["AlloyDB for PostgreSQL primary (2 vCPU / 16 GiB basic) compute"]
    # 2 × $0.06608 + 16 × $0.0112 an hour (AlloyDB's pricing page, read 2026-11-09).
    assert primary.unit_rate_usd == pytest.approx(0.31136)
    assert primary.scope == "required_monthly_carrying_cost"
    copy = by_component["AlloyDB temporary isolated copy (2 vCPU / 16 GiB basic)"]
    assert copy.scope == "bout_estimate"


def test_round_fives_receipt_prices_its_runners_and_boot_disks_never_in_a_bout() -> None:
    from datetime import UTC, datetime

    receipt = build_cost_receipt(RoundId.SURVIVE_CONNECTION_SPIKE, CompetitorId.ALLOYDB_POSTGRES)
    shared = {line.component: line for line in receipt.lines if line.lane_id == "shared"}
    assert set(shared) == {"Two isolated c3-highcpu-8 runners",
                           "Two isolated runner pd-balanced boot disks",
                           "Runner Cloud NAT gateway", "Four runner NAT static IPv4 addresses"}
    assert all(line.scope == "installation_overhead" for line in shared.values())
    # Google's on-demand list for us-west1, the same in us-central1, read off its own pricing pages
    # on 2026-11-11: c3-highcpu-8 at $0.340208 an hour, balanced persistent disk at $0.10 a
    # GiB-month.
    runners = shared["Two isolated c3-highcpu-8 runners"]
    assert (runners.unit_rate_usd, runners.unit, runners.cadence) == (
        0.340208, "instance-hour", "month")
    # Its hours are pending, as AWS's and Azure's runner lines' are: a rate, never a guessed total.
    assert runners.quantity is None and runners.subtotal_usd is None
    # Each runner's 20 GiB boot disk, both of them, for the month.
    disks = shared["Two isolated runner pd-balanced boot disks"]
    assert (disks.quantity, disks.unit, disks.unit_rate_usd, disks.subtotal_usd) == (
        40.0, "GiB-month", 0.10, 4.0)
    assert (disks.cadence, disks.status, disks.quantity_method) == (
        "month", "estimate", "selected_configuration")
    for line in (runners, disks):
        assert line.source.startswith("Google Cloud ") and " · us-west1 · " in line.source
        assert "https://cloud.google.com/" in line.source
        assert line.source_as_of == datetime(2026, 11, 11, tzinfo=UTC)
        assert line.confidence == "high"
    # The month's known overhead is the disks'; nothing shared reaches the bout's estimate.
    assert receipt.known_installation_overhead_usd == 4.0
    assert receipt.known_bout_estimate_usd is None


def test_the_runners_the_receipt_prices_are_the_ones_infra_gcp_creates() -> None:
    import re
    from pathlib import Path

    from server.capacity import GCP_ROUND5_RUNNER_SIZE
    from server.pricing import GCP_ROUND5_RUNNER_BOOT_DISK_GIB

    infra = Path(__file__).resolve().parents[1] / "infra" / "gcp"
    variables = (infra / "variables.tf").read_text(encoding="utf-8")
    machine = re.search(r'variable "runner_machine_type" \{.*?\bdefault\s*=\s*"([^"]+)"',
                        variables, re.S)
    assert machine is not None and machine.group(1) == GCP_ROUND5_RUNNER_SIZE
    runner = (infra / "round5_runners.tf").read_text(encoding="utf-8")
    disk = re.search(r"initialize_params \{(?P<body>.*?)\}", runner, re.S)
    assert disk is not None
    size = re.search(r"\bsize\s*=\s*(\d+)", disk.group("body"))
    kind = re.search(r'\btype\s*=\s*"([^"]+)"', disk.group("body"))
    assert size is not None and float(size.group(1)) == GCP_ROUND5_RUNNER_BOOT_DISK_GIB
    assert kind is not None
    receipt = build_cost_receipt(RoundId.SURVIVE_CONNECTION_SPIKE, CompetitorId.ALLOYDB_POSTGRES)
    assert f"Two isolated runner {kind.group(1)} boot disks" in {
        line.component for line in receipt.lines}


def test_the_nat_addresses_the_receipt_prices_are_the_ones_infra_gcp_creates() -> None:
    import re
    from pathlib import Path

    from server import pricing

    variables = (Path(__file__).resolve().parents[1] / "infra" / "gcp" / "variables.tf").read_text(
        encoding="utf-8")
    count = re.search(r'variable "nat_address_count" \{.*?\bdefault\s*=\s*(\d+)', variables, re.S)
    assert count is not None and int(count.group(1)) == pricing.GCP_NAT_ADDRESSES == 4
    receipt = build_cost_receipt(RoundId.SURVIVE_CONNECTION_SPIKE, CompetitorId.ALLOYDB_POSTGRES)
    (addresses,) = [line for line in receipt.lines if "NAT static IPv4" in line.component]
    # The count is in the name, and only there: its hours are pending, as the runners' are, so
    # no address-hours are claimed and nothing reaches a known total.
    assert addresses.component == "Four runner NAT static IPv4 addresses"
    assert (addresses.unit, addresses.unit_rate_usd) == ("address-hour", 0.005)
    assert addresses.quantity is None and addresses.subtotal_usd is None


def _doc_section(name: str, heading: str) -> str:
    from pathlib import Path

    text = (Path(__file__).resolve().parents[1] / "docs" / name).read_text(encoding="utf-8")
    start = text.index(heading)
    end = text.find("\n## ", start + len(heading))
    return text[start:] if end < 0 else text[start:end]


def _priced_rows(section: str) -> dict[str, Any]:
    """A markdown table's rows that state a dollar figure: first cell (bold dropped) to the first
    figure in the second."""

    import re
    from decimal import Decimal

    rows: dict[str, Any] = {}
    for line in section.splitlines():
        cells = [cell.strip() for cell in line.strip().strip("|").split("|")]
        figure = re.search(r"\$([0-9]+(?:\.[0-9]+)?)", cells[1]) if len(cells) > 1 else None
        if line.startswith("|") and figure is not None:
            rows[cells[0].replace("**", "")] = Decimal(figure.group(1))
    return rows


def test_docs_gcp_cost_table_is_arithmetic_over_the_receipts_rates() -> None:
    from decimal import ROUND_HALF_UP, Decimal

    from server import pricing
    from server.gcp_lanes_setup import ALL_CLUSTER_ROUNDS

    clusters, runners = len(ALL_CLUSTER_ROUNDS), pricing.GCP_ROUND5_RUNNERS
    # docs/PRICING.md's rule: an hourly rate times 24, a monthly one prorated over 730 hours.
    daily = {
        "Five AlloyDB primaries for Rounds 2 to 6 (2 vCPU / 16 GiB basic)":
            clusters * pricing.ALLOYDB_PRIMARY_HOUR_USD * 24,
        "Their storage, at the 10 GiB a cluster the app assumes":
            clusters * pricing.ALLOYDB_CLUSTER_STORAGE_GIB * pricing.ALLOYDB_STORAGE_GIB_MONTH_USD
            * 24 / 730,
        "Round 5's two runners (`c3-highcpu-8`)": runners * pricing.GCP_ROUND5_RUNNER_HOUR_USD * 24,
        "Their boot disks, 20 GiB of `pd-balanced` each":
            runners * pricing.GCP_ROUND5_RUNNER_BOOT_DISK_GIB
            * pricing.GCP_BALANCED_DISK_GIB_MONTH_USD * 24 / 730,
        "Cloud NAT for the two runners, and its four addresses":
            (runners * pricing.GCP_NAT_VM_HOUR_USD
             + pricing.GCP_NAT_ADDRESSES * pricing.GCP_STATIC_IP_HOUR_USD) * 24,
    }
    section = _doc_section("GCP.md", "## What it costs")
    stated = _priced_rows(section)
    total = stated.pop("Google Cloud resources the app prices")
    cent = Decimal("0.01")
    assert stated == {label: Decimal(str(value)).quantize(cent, ROUND_HALF_UP)
                      for label, value in daily.items()}
    # The total is the column's own sum, and within a cent of the unrounded arithmetic.
    assert total == sum(stated.values())
    assert abs(total - Decimal(str(sum(daily.values())))) < cent
    assert "not priced yet" not in section
    assert "This is arithmetic, not a bill" in " ".join(section.split())


def test_docs_pricing_states_the_receipts_google_cloud_rates() -> None:
    from decimal import Decimal

    from server import pricing

    rates = {
        "AlloyDB vCPU": pricing.ALLOYDB_VCPU_HOUR_USD,
        "AlloyDB memory": pricing.ALLOYDB_GIB_HOUR_USD,
        "AlloyDB primary, 2 vCPU / 16 GiB basic": pricing.ALLOYDB_PRIMARY_HOUR_USD,
        "AlloyDB storage": pricing.ALLOYDB_STORAGE_GIB_MONTH_USD,
        "Serverless for Apache Spark": pricing.SPARK_DCU_HOUR_USD,
        "Datastream": pricing.DATASTREAM_GIB_USD,
        "Cloud NAT": pricing.GCP_NAT_VM_HOUR_USD,
        "Cloud NAT's static IPv4 address": pricing.GCP_STATIC_IP_HOUR_USD,
        "Round 5's two `c3-highcpu-8` runners": pricing.GCP_ROUND5_RUNNER_HOUR_USD,
        "Their boot disks, 20 GiB of `pd-balanced` each": pricing.GCP_BALANCED_DISK_GIB_MONTH_USD,
    }
    section = _doc_section("PRICING.md", "## The Google Cloud edition's rates")
    assert _priced_rows(section) == {label: Decimal(str(rate)) for label, rate in rates.items()}


def test_the_deployed_posture_reads_the_gcp_section() -> None:
    def posture_of(manifest: Any) -> lifecycle.DeployedAwsPosture:
        lifecycle.reset_deployed_aws_posture_cache()
        try:
            return lifecycle.deployed_aws_posture(manifest=manifest)
        finally:
            lifecycle.reset_deployed_aws_posture_cache()

    posture = posture_of(gcp_manifest())
    assert posture.egress_sealed and posture.egress_prefix_count == 2
    assert not posture.round4_aws_sealed and not posture.runtime_role_sealed


def test_the_installations_region_and_operator_address_come_from_its_gcp_section() -> None:
    manifest = gcp_manifest()
    assert lifecycle._installation_region(manifest) == "us-west1"
    assert gcp_section(manifest).operator_cidr == "192.0.2.10/32"
    with pytest.raises(GcpRuntimeError, match="not a GCP installation"):
        from test_manifest_v8 import azure_manifest

        gcp_section(azure_manifest())


def test_the_deployed_app_takes_its_token_from_its_service_credential() -> None:
    from test_gcp_manifest import manifest as gcp_section_values

    from server.gcp_manifest import GcpUnityCatalogSeal

    uc = GcpUnityCatalogSeal(
        storage_credential="anti_demo_test_uc", external_locations={},
        catalog="anti_demo_test", app_service_credential="anti_demo_test_app")
    manifest = gcp_manifest(gcp=gcp_section_values(unity_catalog=uc.model_dump()))

    class Credentials:
        def __init__(self) -> None:
            self.asked: list[tuple[str, Any]] = []

        def generate_temporary_service_credential(self, name: str, *, gcp_options: Any) -> Any:
            self.asked.append((name, gcp_options.scopes))
            return type("Minted", (), {
                "gcp_oauth_token": type("Token", (), {"oauth_token": "t0ken"})(),
                "expiration_time": 1_800_003_600_000})()

    workspace = type("Workspace", (), {"credentials": Credentials()})()
    api = app_gcp_client(manifest, environment={"ANTI_DEMO_ENV": "databricks-app"},
                         workspace=workspace)
    assert isinstance(api, GcpClient) and api.project == "example-project"
    assert api._bearer() == "t0ken"
    assert workspace.credentials.asked == [
        ("anti_demo_test_app", ["https://www.googleapis.com/auth/cloud-platform"])]
    with pytest.raises(GcpRuntimeError, match="service credential is not sealed"):
        app_gcp_client(gcp_manifest(), environment={"ANTI_DEMO_ENV": "databricks-app"},
                       workspace=workspace)


def test_the_operators_laptop_takes_its_token_from_gcloud() -> None:
    api = app_gcp_client(gcp_manifest(), environment={})
    # Nothing runs at construction; the first call would ask `gcloud`.
    assert isinstance(api, GcpClient) and api._token is None


def _answering(api: GcpClient, answer: Any, sends: int) -> tuple[Any, list[float]]:
    """`api`, its token and transport stood in for, answering `sends` calls with `answer`."""

    from test_gcp_api import ScriptedTransport

    from server.gcp_api import AccessToken

    slept: list[float] = []
    transport = ScriptedTransport([("GET", "/clusters/c", answer)] * sends)
    api._token_source = lambda: AccessToken("tok")
    api._transport, api._sleep = transport, slept.append
    return transport, slept


def test_the_installers_clients_wait_a_throttle_out_and_the_deployed_apps_never_do(
        capsys) -> None:
    # The installer, the uninstaller, and the coordination step's operator client build their
    # clients in their own functions, the App only in `app_gcp_client` (deployed, or on the laptop
    # that serves it), so the two are told apart where each is made.
    from test_gcp_api import OWN_RETRIES, throttled
    from test_gcp_manifest import manifest as gcp_section_values

    from server import gcp_lifecycle, gcp_round5_setup, gcp_uninstall
    from server.gcp_api import THROTTLE_WAIT_SECONDS, GcpError
    from server.gcp_manifest import GcpUnityCatalogSeal

    inputs = gcp_lifecycle.GcpInputs(databricks_profile="anti-demo-gcp-test",
                                     project_id="example-project", owner="operator@example.com",
                                     operator_cidr="198.51.100.7/32")
    manifest = gcp_manifest()
    installers = {
        "installer": gcp_lifecycle.gcp_client(inputs),
        "uninstaller": gcp_uninstall.gcp_client(inputs, manifest),
        "coordination": gcp_round5_setup.operator_gcp_client(manifest),
    }
    uc = GcpUnityCatalogSeal(storage_credential="anti_demo_test_uc", external_locations={},
                             catalog="anti_demo_test", app_service_credential="anti_demo_test_app")
    deployed = gcp_manifest(gcp=gcp_section_values(unity_catalog=uc.model_dump()))
    apps = {
        "deployed App": app_gcp_client(deployed, environment={"ANTI_DEMO_ENV": "databricks-app"},
                                       workspace=object()),
        "App on the laptop": app_gcp_client(manifest, environment={}),
    }
    assert {name: api.throttle_waits for name, api in installers.items()} == dict.fromkeys(
        installers, THROTTLE_WAIT_SECONDS)
    assert sum(THROTTLE_WAIT_SECONDS) == 240.0  # minutes of patience, beyond 15 s of retries
    assert {name: api.throttle_waits for name, api in apps.items()} == dict.fromkeys(apps, ())
    # What that means for one call Google throttles throughout: the installer's waits it out, a
    # WAIT line a pause, before it answers the 429; the App's answers it after its own retries.
    for name, api in installers.items():
        transport, slept = _answering(api, throttled(), 5 * (len(THROTTLE_WAIT_SECONDS) + 1))
        with pytest.raises(GcpError):
            api.get_cluster("us-west1", "c")
        waits = [pause for pause in slept if pause not in OWN_RETRIES]
        assert waits == list(THROTTLE_WAIT_SECONDS) and transport.script == [], name
        printed = capsys.readouterr().out.splitlines()
        assert len(printed) == len(THROTTLE_WAIT_SECONDS), name
        assert all(line.startswith("WAIT  ") for line in printed), name
    for name, api in apps.items():
        transport, slept = _answering(api, throttled(), 5)
        with pytest.raises(GcpError):
            api.get_cluster("us-west1", "c")
        assert slept == OWN_RETRIES and transport.script == [], name
        assert capsys.readouterr().out == "", name


# The installation's presence: the banner's, /readyz's and `antidemo status`'s one sweep ---------

RUN = "gcp-20261109-test"  # test_manifest_v9's run id
#: Reads the presence check never makes: none is a resident, and none of the App's roles in
#: infra/gcp/iam.tf is there for the first two.
NOT_ASKED = frozenset({"project_iam_policy", "service_connections", "list_batches"})
#: Words of the other editions' banners, which a GCP installation's must never use.
OTHER_PRESENCE_WORDS = (*OTHER_CLOUDS_WORDS, "account", "resource group", "'./antidemo setup'")


class FakeGoogle:
    """The Google reads the App's presence check makes, over one project.

    What stands is the manifest's residents less `gone` (a gone cluster takes its primary with it).
    Cloud Asset's search index lists what stands less `lagging`, as it does for minutes after a
    create; AlloyDB's own cluster list carries the run's label except on `unlabeled`. A read named
    in `refused` answers 403, as one the App's roles do not grant does. Compute's list of the run's
    global addresses shows the PSA reserved range only when `psa` names it: none by default, so the
    counts below are the manifest's alone.
    """

    def __init__(self, manifest: Any, *, gone: tuple[str, ...] = (),
                 lagging: tuple[str, ...] = (), unlabeled: tuple[str, ...] = (),
                 refused: str | None = None, psa: str | None = None) -> None:
        gcp, round5 = manifest.gcp, manifest.round5_gcp
        self.region, self.zone = gcp.region, gcp.zone
        self.gone, self.lagging, self.unlabeled = set(gone), set(lagging), set(unlabeled)
        self.refused = refused
        self.psa = psa
        self.calls: list[tuple[str, str]] = []
        self.clusters = {seal.cluster: seal.instance for seal in gcp.clusters.values()}
        self.vms: set[str] = set()
        self.topics: set[str] = set()
        if round5 is not None:
            self.clusters.setdefault(round5.cluster, round5.instance)
            self.vms = {round5.lakebase_runner_vm, round5.competitor_runner_vm}
            self.topics = {round5.lakebase_control_topic, round5.competitor_control_topic}
        self.named = {gcp.network, gcp.subnet, gcp.bucket, gcp.runner_service_account,
                      gcp.spark_service_account}

    def _ask(self, read: str, name: str) -> None:
        from server.gcp_api import GcpError

        self.calls.append((read, name))
        if read in NOT_ASKED:
            raise AssertionError(f"the presence check asked for {read}")
        if read == self.refused:
            raise GcpError(f"{name} could not be read: PERMISSION_DENIED: The caller does not "
                           "have permission", status=403, code="PERMISSION_DENIED")

    def asked(self, read: str) -> list[str]:
        return [name for method, name in self.calls if method == read]

    def _standing_clusters(self) -> dict[str, str]:
        return {name: primary for name, primary in self.clusters.items() if name not in self.gone}

    def search_resources(self, *, query: str, asset_types: Any = ()) -> list[dict[str, Any]]:
        from server.gcp_inventory import CLUSTER_TYPE, INSTANCE_TYPE, TOPIC_TYPE, VM_TYPE

        self._ask("search_resources", query)
        assert query == f'labels:"{RUN}"'
        home = f"//alloydb.googleapis.com/projects/example-project/locations/{self.region}"
        compute = f"//compute.googleapis.com/projects/example-project/zones/{self.zone}"
        found = [(f"{home}/clusters/{name}", CLUSTER_TYPE, name)
                 for name in self._standing_clusters()]
        found += [(f"{home}/clusters/{name}/instances/{primary}", INSTANCE_TYPE, primary)
                  for name, primary in self._standing_clusters().items()]
        found += [(f"{compute}/instances/{vm}", VM_TYPE, vm) for vm in self.vms - self.gone]
        found += [(f"//pubsub.googleapis.com/projects/example-project/topics/{topic}", TOPIC_TYPE,
                   topic) for topic in self.topics - self.gone]
        labels = {"anti-demo-run-id": RUN, "managed-by": "terraform"}
        results = [{"name": full, "assetType": kind, "labels": labels}
                   for full, kind, short in found if short not in self.lagging]
        # Another run's cluster in the same project is nobody's here.
        results.append({"name": f"{home}/clusters/r2-src-other", "assetType": CLUSTER_TYPE,
                        "labels": {"anti-demo-run-id": "gcp-20260101-0000-0000"}})
        return results

    def list_clusters(self, region: str) -> list[dict[str, Any]]:
        self._ask("list_clusters", region)
        return [{"name": f"projects/example-project/locations/{region}/clusters/{name}",
                 "labels": {} if name in self.unlabeled else {"anti-demo-run-id": RUN}}
                for name in self._standing_clusters()]

    def get_instance(self, region: str, cluster: str, instance: str) -> dict[str, Any] | None:
        self._ask("get_instance", instance)
        standing = self._standing_clusters().get(cluster) == instance
        return {"name": instance} if standing and instance not in self.gone else None

    def get_compute_instance(self, zone: str, name: str) -> dict[str, Any] | None:
        self._ask("get_compute_instance", name)
        assert zone == self.zone
        return {"name": name} if name in self.vms - self.gone else None

    def get_topic(self, topic: str) -> dict[str, Any] | None:
        self._ask("get_topic", topic)
        return {"name": topic} if topic in self.topics - self.gone else None

    def _named(self, read: str, name: str) -> dict[str, Any] | None:
        self._ask(read, name)
        return {"name": name} if name in self.named - self.gone else None

    def get_network(self, name: str) -> dict[str, Any] | None:
        return self._named("get_network", name)

    def get_subnetwork(self, _region: str, name: str) -> dict[str, Any] | None:
        return self._named("get_subnetwork", name)

    def get_bucket(self, bucket: str) -> dict[str, Any] | None:
        return self._named("get_bucket", bucket)

    def get_service_account(self, email: str) -> dict[str, Any] | None:
        return self._named("get_service_account", email)

    def list_global_addresses(self, filter: str | None = None) -> list[dict[str, Any]]:
        self._ask("list_global_addresses", str(filter))
        assert filter == f'labels.anti-demo-run-id="{RUN}"'
        if self.psa is None or self.psa in self.gone:
            return []
        return [{"name": self.psa, "purpose": "VPC_PEERING",
                 "labels": {"anti-demo-run-id": RUN, "managed-by": "terraform"}}]

    def project_iam_policy(self) -> dict[str, Any]:
        self._ask("project_iam_policy", "")
        return {}

    def service_connections(self, network: str) -> list[dict[str, Any]]:
        self._ask("service_connections", network)
        return []

    def list_batches(self, region: str, **_filters: Any) -> list[dict[str, Any]]:
        self._ask("list_batches", region)
        return []


def sweep(monkeypatch, manifest: Any, google: Any) -> Any:
    """`_observe_installation_presence` with `google` as the App's Google client: the path the
    banner, /readyz and `antidemo status` share. AWS's reconciliation must never run for it."""

    monkeypatch.setattr("server.gcp_runtime.app_gcp_client", lambda *_a, **_k: google)
    monkeypatch.setattr(lifecycle, "reconcile_live",
                        lambda *_a, **_k: pytest.fail("a GCP installation ran AWS's sweep"))
    return lifecycle._observe_installation_presence(manifest)


def assert_gcp_words(presence: Any) -> None:
    from server.reconcile import PRESENCE_MISSING

    assert presence.cloud == "gcp"
    text = " ".join((presence.detail, *presence.capabilities))
    assert "GCP" in text and "project" in text
    if presence.state == PRESENCE_MISSING:
        assert "AlloyDB for PostgreSQL" in text and "reconcile the original installation" in text
        assert "gcp-setup" not in text and "Every round" not in text
    found = [word for word in OTHER_PRESENCE_WORDS if word in text]
    assert not found, found


def test_presence_finds_every_sealed_resident_by_the_index_and_by_name(monkeypatch) -> None:
    from test_gcp_inventory import round5_sealed

    from server.reconcile import PRESENCE_PRESENT

    manifest = round5_sealed()
    google = FakeGoogle(manifest)
    presence, report, ttl = sweep(monkeypatch, manifest, google)
    assert (presence.state, presence.sealed, presence.absent) == (PRESENCE_PRESENT, 15, 0)
    assert presence.detail == "all 15 sealed GCP resources are present in the project"
    assert_gcp_words(presence)
    # Azure's shape: no AWS reconciliation report, a full verdict's TTL.
    assert report is None and ttl == lifecycle.INSTALLATION_PRESENCE_TTL_SECONDS
    # One search, AlloyDB's list once, each resident sealed by name once; nothing the index
    # already listed is read again.
    assert len(google.asked("search_resources")) == 1 and len(google.asked("list_clusters")) == 1
    assert sorted(google.asked("get_service_account")) == sorted(
        (manifest.gcp.runner_service_account, manifest.gcp.spark_service_account))
    assert not google.asked("get_instance") and not google.asked("get_compute_instance")
    assert not google.asked("get_topic")


def test_a_cluster_gone_from_alloydbs_own_list_is_missing_and_named(monkeypatch) -> None:
    from test_gcp_inventory import round5_sealed

    from server.gcp_inventory import absent_residents
    from server.reconcile import PRESENCE_MISSING

    manifest = round5_sealed()
    presence, _report, ttl = sweep(monkeypatch, manifest, FakeGoogle(manifest, gone=("r3-src",)))
    assert (presence.state, presence.sealed, presence.absent) == (PRESENCE_MISSING, 15, 2)
    assert "2 of 15 sealed resources" in presence.detail and "Affected: Round 3." in presence.detail
    assert presence.affected_rounds == {RoundId.RECOVER_DELETED_ORDER}
    assert presence.capabilities == (
        "Round 3: a required resource is missing from the GCP project",
    )
    assert_gcp_words(presence)
    assert ttl == lifecycle.INSTALLATION_PRESENCE_TTL_SECONDS
    # Named: the cluster, and the primary that went with it, which is not asked for.
    google = FakeGoogle(manifest, gone=("r3-src",))
    assert [str(item) for item in absent_residents(google, manifest)] == [
        "AlloyDB cluster r3-src", "AlloyDB instance r3-src-primary"]
    # Called absent only on AlloyDB's own word: its list, read again by name.
    assert len(google.asked("list_clusters")) == 2 and not google.asked("get_instance")


@pytest.mark.parametrize("lagging, unlabeled, direct", [
    # Made minutes ago: AlloyDB lists the cluster, the index has neither it nor its primary.
    (("r3-src", "r3-src-primary"), (), {"get_instance": ["r3-src-primary"]}),
    # A runner the index hasn't caught up with is Compute's to confirm.
    (("r5-runner-1",), (), {"get_compute_instance": ["r5-runner-1"]}),
    # A cluster whose labels don't carry the run is still found in AlloyDB's list, by its name.
    (("r2-src",), ("r2-src",), {"list_clusters": ["us-west1", "us-west1"]}),
], ids=["new cluster", "runner", "unlabeled cluster"])
def test_a_lagging_index_never_reads_as_gone(monkeypatch, lagging, unlabeled, direct) -> None:
    from test_gcp_inventory import round5_sealed

    from server.reconcile import PRESENCE_PRESENT

    manifest = round5_sealed()
    google = FakeGoogle(manifest, lagging=lagging, unlabeled=unlabeled)
    presence, _report, _ttl = sweep(monkeypatch, manifest, google)
    assert (presence.state, presence.sealed, presence.absent) == (PRESENCE_PRESENT, 15, 0)
    for read, names in direct.items():
        assert google.asked(read) == names


@pytest.mark.parametrize("refused, lagging", [
    ("search_resources", ()),
    ("get_bucket", ()),
    # infra/gcp/iam.tf binds the App Publisher on the topics, which reads none, so a topic the
    # index doesn't list can't be read by name from the App: unverified, never gone.
    ("get_topic", ("r5-runner-0-control",)),
])
def test_a_refused_google_read_is_unverified_and_says_why(monkeypatch, refused, lagging) -> None:
    from test_gcp_inventory import round5_sealed

    from server.reconcile import PRESENCE_UNVERIFIED

    manifest = round5_sealed()
    google = FakeGoogle(manifest, lagging=lagging, refused=refused, psa="anti-demo-test-psa")
    presence, report, ttl = sweep(monkeypatch, manifest, google)
    # The manifest's residents alone: once a read has failed, the range's list is never asked.
    assert (presence.state, presence.sealed, presence.absent) == (PRESENCE_UNVERIFIED, 15, 0)
    assert not google.asked("list_global_addresses")
    assert presence.reason.startswith("the project could not be read (GcpError: ")
    assert "PERMISSION_DENIED" in presence.reason
    assert presence.detail.startswith(
        "THE SEALED GCP INFRASTRUCTURE COULD NOT BE CHECKED: the project could not be read")
    assert "IS GONE" not in presence.detail and presence.capabilities == ()
    assert_gcp_words(presence)
    # Retried soon, as the other editions' failed sweeps are.
    assert report is None and ttl == lifecycle.INSTALLATION_PRESENCE_FAILURE_TTL_SECONDS


@pytest.mark.parametrize("psa, refused, sealed", [
    # Compute lists the run's PSA reserved range: one more resident, standing.
    ("anti-demo-test-psa", None, 20),
    # The list shows none: unconfirmed, so left out, never called absent.
    (None, None, 19),
    # The list refused: left out as well, and the installation is still verified present.
    ("anti-demo-test-psa", "list_global_addresses", 19),
], ids=["listed", "not listed", "list refused"])
def test_a_full_install_counts_its_psa_range_only_once_compute_lists_it(
    monkeypatch, psa, refused, sealed
) -> None:
    from test_gcp_inventory import full_install

    from server.gcp_inventory import sealed_residents
    from server.reconcile import PRESENCE_PRESENT

    manifest = full_install()
    assert len(sealed_residents(manifest)) == 19  # it seals the range's CIDR, not its name
    google = FakeGoogle(manifest, psa=psa, refused=refused)
    presence, report, ttl = sweep(monkeypatch, manifest, google)
    assert (presence.state, presence.sealed, presence.absent) == (PRESENCE_PRESENT, sealed, 0)
    assert presence.detail == f"all {sealed} sealed GCP resources are present in the project"
    assert_gcp_words(presence)
    assert google.asked("list_global_addresses") == [f'labels.anti-demo-run-id="{RUN}"']
    assert report is None and ttl == lifecycle.INSTALLATION_PRESENCE_TTL_SECONDS


def test_a_token_that_cannot_be_minted_is_unverified_too(monkeypatch) -> None:
    from server.reconcile import PRESENCE_UNVERIFIED

    def unsealed(*_args: Any, **_kwargs: Any) -> Any:
        raise GcpRuntimeError("the App's Google service credential is not sealed yet")

    monkeypatch.setattr("server.gcp_runtime.app_gcp_client", unsealed)
    presence, _report, ttl = lifecycle._observe_installation_presence(gcp_manifest())
    assert (presence.state, presence.sealed) == (PRESENCE_UNVERIFIED, 9)
    assert presence.reason == ("the project could not be read (GcpRuntimeError: the App's Google "
                               "service credential is not sealed yet)")
    assert_gcp_words(presence)
    assert ttl == lifecycle.INSTALLATION_PRESENCE_FAILURE_TTL_SECONDS


def test_the_deployed_apps_cached_sweep_is_gcps_not_awss(monkeypatch) -> None:
    """The live defect (2026-11-10): the App's manifest arrives from its environment, the check
    ran AWS's sweep, and the banner read "THE SEALED AWS INFRASTRUCTURE COULD NOT BE CHECKED:
    AttributeError: 'NoneType' object has no attribute 'auth_mode'" over 0 sealed resources."""

    from server.reconcile import PRESENCE_PRESENT

    manifest = gcp_manifest()
    monkeypatch.setattr(lifecycle, "load_manifest", lambda: manifest)
    monkeypatch.setattr("server.gcp_runtime.app_gcp_client",
                        lambda *_a, **_k: FakeGoogle(manifest))
    monkeypatch.setattr(lifecycle, "reconcile_live",
                        lambda *_a, **_k: pytest.fail("a GCP installation ran AWS's sweep"))
    lifecycle.reset_installation_presence_cache()
    presence = asyncio.run(lifecycle.installation_presence_async())
    assert (presence.state, presence.sealed, presence.cloud) == (PRESENCE_PRESENT, 9, "gcp")
    assert "auth_mode" not in presence.detail and "AWS" not in presence.detail
    # The cost disclosure's drift hook still has no AWS report. The catalog reads the verdict.
    assert lifecycle.cached_installation_report() is None
    assert lifecycle.last_installation_presence() is presence
    check = lifecycle.installation_presence_check(manifest)
    assert check.ok and not check.advisory and check.detail == presence.detail
