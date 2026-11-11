"""server/gcp_lanes_setup.py: the installer's Rounds 4 and 6 AlloyDB lanes against fakes for
Google, the clusters, the warehouse and Unity Catalog, plus the inventory's and the uninstall's
lane additions.

The live path (a real batch, a real stream) is the release bar's; this holds the order of the
steps, what each asks before it creates, what the seals carry, and what a proof refuses.
"""

from __future__ import annotations

import asyncio
import hashlib
import json
from types import SimpleNamespace
from typing import Any

import pytest
from test_gcp_api import client, ok, operation
from test_gcp_manifest import cluster, datastream_lane, spark_lane
from test_gcp_manifest import manifest as gcp_section_values
from test_manifest_v9 import gcp_manifest

from server import gcp_lanes_setup, lifecycle
from server.gcp_inventory import (
    InventoryScope,
    NamedResource,
    active_batches,
    lane_resources,
    scope_of,
)
from server.gcp_lanes_setup import (
    ALL_CLUSTER_ROUNDS,
    DATASTREAM_AGENT_ROLES,
    JDBC_JAR_URL,
    GcpLaneSetupError,
    cluster_batch_arguments,
    ensure_connection_profile,
    ensure_datastream_agent_roles,
    ensure_object,
    ensure_round4_lane,
    ensure_stream,
    fetch_jdbc_jar,
    history_table_full_name,
    install_lanes,
    lanes_terraform_vars,
    new_role_password,
    prove_batch,
    refuse_unreadable_source,
    reseal_clusters,
    sealed_history_location,
    seed_lane_clusters,
)
from server.gcp_lifecycle import GcpInputs, Generation
from server.gcp_manifest import AlloyDbEnvironmentSeal, GcpDatastreamLaneSeal, GcpSparkLaneSeal
from server.gcp_spark import BatchRun, history_location
from server.gcp_uninstall import remove_lanes
from server.manifest import save_manifest
from server.models import RoundId

PROJECT = "example-project"
REGION = "us-west1"
BUCKET = "example-anti-demo-bucket"
PREFIXES = {"r4_source": "r4/source", "r6_history": "r6/history", "change_feed": "r6/change-feed",
            "datastream": "r6/datastream", "runner_archive": "r5/runner",
            "spark_jobs": "spark/jobs", "spark_jars": "spark/jars", "uc_managed": "uc/managed"}


def output_cluster(key: str, number: int) -> dict[str, Any]:
    name = f"{key}-src"
    return {"cluster_id": name, "instance_id": f"{name}-primary",
            "cluster": f"projects/{PROJECT}/locations/{REGION}/clusters/{name}",
            "private_ip": f"10.20.0.{number}", "public_ip": f"203.0.113.{20 + number}",
            "port": 5432, "admin_login": "antidemo_admin", "cpu_count": 2}


def outputs(*rounds: str) -> dict[str, Any]:
    keys = rounds or ALL_CLUSTER_ROUNDS
    return {"alloydb_clusters": {"value": {key: output_cluster(key, int(key[1:])) for key in keys}},
            "bucket_prefixes": {"value": dict(PREFIXES)},
            "secrets": {"value": {"alloydb_password": {
                "secret_id": "lakebase-anti-demo-i0000-alloydb-password",
                "name": ("projects/example-project/secrets/"
                         "lakebase-anti-demo-i0000-alloydb-password"),
                "version": "1"}, "runner_control": {}}}}


def full_manifest(**gcp_overrides: Any) -> Any:
    clusters = {key: cluster(f"{key}-src", int(key[1:])) for key in ALL_CLUSTER_ROUNDS}
    return gcp_manifest(gcp=gcp_section_values(clusters=clusters, **gcp_overrides))


class FakeApi:
    """The Google calls the lanes installer makes, recorded; nothing reaches Google."""

    def __init__(self) -> None:
        self.calls: list[tuple[str, Any]] = []
        self.objects: dict[str, int] = {}
        self.profiles: set[str] = set()
        self.streams: dict[str, str] = {}
        self.policy: dict[str, Any] = {"etag": "e1", "bindings": []}

    def fetch_datastream_static_ips(self, region: str) -> list[str]:
        return ["203.0.113.1", "203.0.113.2"]

    def get_object(self, bucket: str, name: str) -> dict[str, Any] | None:
        size = self.objects.get(name)
        return None if size is None else {"name": name, "size": str(size)}

    def upload_object(self, bucket: str, name: str, data: bytes, *, content_type: str) -> dict:
        self.calls.append(("upload", (name, len(data), content_type)))
        self.objects[name] = len(data)
        return {"name": name, "size": str(len(data))}

    def project_number(self) -> str:
        return "123456789012"

    def bucket_iam_policy(self, bucket: str) -> dict[str, Any]:
        return json.loads(json.dumps(self.policy))

    def set_bucket_iam_policy(self, bucket: str, policy: dict[str, Any]) -> dict[str, Any]:
        self.calls.append(("set_policy", policy))
        self.policy = {**policy, "etag": "e2"}
        return self.policy

    def connection_profile_path(self, region: str, profile: str) -> str:
        return f"projects/{PROJECT}/locations/{region}/connectionProfiles/{profile}"

    def get_connection_profile(self, region: str, profile: str) -> dict[str, Any] | None:
        return {"name": profile} if profile in self.profiles else None

    def create_connection_profile(self, region: str, profile: str, body: dict) -> dict[str, Any]:
        self.calls.append(("create_profile", (profile, body)))
        self.profiles.add(profile)
        return {"name": f"operations/{profile}"}

    def get_stream(self, region: str, stream: str) -> dict[str, Any] | None:
        state = self.streams.get(stream)
        return None if state is None else {"name": stream, "state": state}

    def create_stream(self, region: str, stream: str, body: dict) -> dict[str, Any]:
        self.calls.append(("create_stream", (stream, body)))
        self.streams[stream] = "NOT_STARTED"
        return {"name": f"operations/{stream}"}

    def set_stream_state(self, region: str, stream: str, state: str) -> dict[str, Any]:
        self.calls.append(("stream_state", (stream, state)))
        self.streams[stream] = state
        return {"name": f"operations/{stream}-{state}"}

    def wait_operation(self, api: str, op: dict, *, bound_seconds: float) -> tuple[str, Any]:
        return "Succeeded", {}

    def list_objects(self, bucket: str, prefix: str, **_: Any) -> list[dict[str, Any]]:
        return [{"name": f"{prefix}/round6_live_orders/2026/11/10/03/00/a.avro",
                 "timeCreated": "2999-01-01T00:00:00Z"}]


def test_the_coordinator_gets_the_rounds_and_datastreams_addresses_for_its_apply() -> None:
    variables = lanes_terraform_vars(FakeApi(), REGION)  # type: ignore[arg-type]
    # r5 rides the same apply (run 5 of the first install stopped on a list without it).
    assert variables == {"rounds": ["r2", "r3", "r4", "r5", "r6"],
                         "datastream_cidrs": ["203.0.113.1/32", "203.0.113.2/32"]}


def test_the_lanes_clusters_are_resealed_from_the_second_applys_outputs() -> None:
    manifest = gcp_manifest()  # r2 and r3 alone, the Phase 2 state
    assert set(manifest.gcp.clusters) == {"r2", "r3"}
    resealed = reseal_clusters(manifest, outputs())
    assert set(resealed.gcp.clusters) == set(ALL_CLUSTER_ROUNDS)
    assert resealed.gcp.clusters["r6"].public_ip == "203.0.113.26"
    assert resealed.round_environments[RoundId.ANALYZE_LIVE_ORDERS].gcp.cluster == "r6-src"
    assert resealed.round_environments[RoundId.MAKE_SCHEMA_CHANGE_SAFELY].gcp is None


def test_a_role_password_passes_alloydbs_complexity_policy() -> None:
    for _ in range(20):
        password = new_role_password()
        assert len(password) == 32
        assert any(c.isupper() for c in password) and any(c.islower() for c in password)
        assert any(c.isdigit() for c in password) and any(c in "-_." for c in password)


def test_the_jdbc_driver_is_verified_against_the_checksum_maven_central_publishes() -> None:
    jar = b"PK\x03\x04 the driver"
    digest = hashlib.sha256(jar).hexdigest()

    def fetch(url: str) -> bytes:
        if url == JDBC_JAR_URL:
            return jar
        if url.endswith(".sha256"):
            return f"{digest}  postgresql.jar\n".encode()
        raise AssertionError(url)

    assert fetch_jdbc_jar(fetch) == (jar, digest)

    def wrong(url: str) -> bytes:
        return jar if url == JDBC_JAR_URL else b"0" * 64

    with pytest.raises(GcpLaneSetupError, match="checksum"):
        fetch_jdbc_jar(wrong)

    def sha1_only(url: str) -> bytes:
        if url == JDBC_JAR_URL:
            return jar
        if url.endswith(".sha256"):
            raise OSError("404")
        return hashlib.sha1(jar).hexdigest().encode()  # noqa: S324

    assert fetch_jdbc_jar(sha1_only)[1] == digest


def test_an_object_is_uploaded_once_and_left_alone_when_its_size_matches() -> None:
    api = FakeApi()
    url = ensure_object(api, BUCKET, "spark/jobs/x.py", b"abcd",  # type: ignore[arg-type]
                        content_type="text/x-python", echo=lambda _l: None)
    assert url == f"gs://{BUCKET}/spark/jobs/x.py"
    ensure_object(api, BUCKET, "spark/jobs/x.py", b"abcd",  # type: ignore[arg-type]
                  content_type="text/x-python", echo=lambda _l: None)
    assert [call for call in api.calls if call[0] == "upload"] == [
        ("upload", ("spark/jobs/x.py", 4, "text/x-python"))]


def test_datastreams_agent_gets_its_bucket_roles_once() -> None:
    api = FakeApi()
    agent = ensure_datastream_agent_roles(api, BUCKET, echo=lambda _l: None)  # type: ignore[arg-type]
    assert agent == "service-123456789012@gcp-sa-datastream.iam.gserviceaccount.com"
    policy = api.calls[-1][1]
    assert {binding["role"] for binding in policy["bindings"]} == set(DATASTREAM_AGENT_ROLES)
    assert all(binding["members"] == [f"serviceAccount:{agent}"] for binding in policy["bindings"])
    ensure_datastream_agent_roles(api, BUCKET, echo=lambda _l: None)  # type: ignore[arg-type]
    assert len([call for call in api.calls if call[0] == "set_policy"]) == 1


def test_profiles_and_the_stream_are_created_once_and_their_operations_waited_for() -> None:
    api = FakeApi()
    name = ensure_connection_profile(api, REGION, "r6-src", {"displayName": "x"},  # type: ignore[arg-type]
                                     echo=lambda _l: None)
    assert name.endswith("/connectionProfiles/r6-src")
    ensure_connection_profile(api, REGION, "r6-src", {"displayName": "x"},  # type: ignore[arg-type]
                              echo=lambda _l: None)
    assert len([call for call in api.calls if call[0] == "create_profile"]) == 1
    assert ensure_stream(api, REGION, "r6-stream", {"displayName": "s"},  # type: ignore[arg-type]
                         echo=lambda _l: None) == "NOT_STARTED"
    api.streams["r6-stream"] = "PAUSED"
    assert ensure_stream(api, REGION, "r6-stream", {"displayName": "s"},  # type: ignore[arg-type]
                         echo=lambda _l: None) == "PAUSED"
    assert len([call for call in api.calls if call[0] == "create_stream"]) == 1


class FakeJob:
    def __init__(self, ends: str = "SUCCEEDED", *, after: int = 2) -> None:
        self.ends = ends
        self.after = after
        self.reads = 0
        self.started: list[str] = []
        self.parks = 0

    def park(self, notify: Any = None) -> list[str]:
        self.parks += 1
        return []

    def start(self, batch: str, body: Any) -> str:
        self.started.append(batch)
        return batch

    def run(self, batch: str) -> BatchRun:
        self.reads += 1
        state = self.ends if self.reads >= self.after else "RUNNING"
        return BatchRun(batch_id=batch, state=state, created_at=None, ended_at=None,
                        message="boom" if state == "FAILED" else "")


def test_a_proof_batch_runs_cold_to_its_end_and_a_failure_names_it() -> None:
    job = FakeJob()
    prove_batch(job, "adr4-proof-1", {}, "Round 4's Spark batch",  # type: ignore[arg-type]
                echo=lambda _l: None, sleep=lambda _s: None, clock=lambda: 0.0)
    assert job.started == ["adr4-proof-1"] and job.parks == 1
    failing = FakeJob("FAILED")
    with pytest.raises(GcpLaneSetupError, match="ended FAILED: boom"):
        prove_batch(failing, "adr4-proof-2", {}, "Round 4's Spark batch",  # type: ignore[arg-type]
                    echo=lambda _l: None, sleep=lambda _s: None, clock=lambda: 0.0)
    ticks = [0.0]
    stuck = FakeJob(after=10_000)
    with pytest.raises(GcpLaneSetupError, match="still RUNNING"):
        prove_batch(stuck, "adr4-proof-3", {}, "Round 4's Spark batch",  # type: ignore[arg-type]
                    echo=lambda _l: None, sleep=lambda _s: ticks.__setitem__(0, ticks[0] + 1000),
                    clock=lambda: ticks[0])
    assert stuck.parks == 2  # parked before the submit, and again when the bound passed


def test_the_batchs_arguments_name_the_sealed_cluster_and_the_admin_secret() -> None:
    seal = AlloyDbEnvironmentSeal(**cluster("r4-src", 4))
    args = cluster_batch_arguments(source_location=f"gs://{BUCKET}/r4/source/t", version=3,
                                   table_id="t-1", cluster=seal, database="anti_demo",
                                   project_id=PROJECT)
    assert args[args.index("--host") + 1] == "203.0.113.24"
    assert args[args.index("--user") + 1] == "antidemo_admin"
    assert args[args.index("--password-secret") + 1].startswith(f"projects/{PROJECT}/secrets/")
    with pytest.raises(GcpLaneSetupError, match="public address"):
        cluster_batch_arguments(source_location="gs://b/x", version=1, table_id="t",
                                cluster=seal.model_copy(update={"public_ip": None}),
                                database="d", project_id=PROJECT)


def test_the_history_lives_where_the_app_will_look_for_it() -> None:
    manifest = full_manifest()
    assert sealed_history_location(manifest, outputs()) == history_location(BUCKET)
    renamed = {**outputs(), "bucket_prefixes": {"value": {**PREFIXES, "r6_history": "elsewhere"}}}
    with pytest.raises(GcpLaneSetupError, match="r6_history prefix"):
        sealed_history_location(manifest, renamed)


def _lakebase_rounds(manifest: Any) -> Any:
    from test_manifest import _round5_round4_resources, _v7_round6

    round4_lakebase = manifest.round_lakebase(4)
    round4 = _round5_round4_resources().model_copy(update={
        "project_uid": round4_lakebase.project_uid, "branch_uid": round4_lakebase.branch_uid,
        "branch": round4_lakebase.branch_name, "endpoint_name": round4_lakebase.endpoint_name})
    return manifest.model_copy(update={"round4": round4,
                                       "round6": _v7_round6(manifest.round_lakebase(6))})


def test_a_source_the_open_delta_reader_cannot_read_is_refused_before_any_batch(
    monkeypatch,
) -> None:
    # Run 7 of the first install (2026-11-10) learned that its source was catalog-managed from a
    # failed cold batch and its wait. The guard reads the table's own Delta log first, so nothing
    # is uploaded, fetched or submitted for a source the batch's reader would refuse.
    manifest = _lakebase_rounds(full_manifest())
    properties = {"delta.enableChangeDataFeed": "true",
                  "delta.feature.catalogManaged": "supported"}
    statements: list[str] = []

    def warehouse(profile: str, warehouse_id: str, statement: str, **_: Any) -> dict[str, Any]:
        statements.append(statement)
        assert statement.startswith("SHOW TBLPROPERTIES "), statement
        return {"manifest": {"schema": {"columns": [{"name": "key"}, {"name": "value"}]}},
                "result": {"data_array": [list(item) for item in properties.items()]}}

    class Connection:
        async def __aenter__(self) -> Connection:
            return self

        async def __aexit__(self, *_: Any) -> None:
            return None

        def cursor(self) -> Connection:
            return self

    async def connect(material: Any, *, autocommit: bool = False) -> Connection:
        return Connection()

    async def writer(cursor: Any, *, database: str, password: str) -> None:
        return None

    monkeypatch.setattr(lifecycle, "_sql_statement", warehouse)
    monkeypatch.setattr(lifecycle, "_connect", connect)
    monkeypatch.setattr(gcp_lanes_setup, "ensure_writer_target", writer)
    monkeypatch.setattr(gcp_lanes_setup, "SparkBatchJob",
                        lambda *a, **k: pytest.fail("a batch job was made"))
    monkeypatch.setattr(gcp_lanes_setup, "prove_batch",
                        lambda *a, **k: pytest.fail("a batch was submitted"))
    table = SimpleNamespace(table_id="source-table-1", storage_location=(
        f"gs://{BUCKET}/r4/source/external/anti_demo_gcp_20261109_test/model_scores_source"))
    workspace = SimpleNamespace(tables=SimpleNamespace(get=lambda _name: table))
    api = FakeApi()
    with pytest.raises(GcpLaneSetupError, match="catalogManaged.*no batch was submitted"):
        ensure_round4_lane(api, manifest, outputs(), workspace,  # type: ignore[arg-type]
                           warehouse_id="w", password="Admin-Pw1", echo=lambda _l: None,
                           jdbc=lambda: pytest.fail("the JDBC driver was fetched"))
    assert statements == ["SHOW TBLPROPERTIES `catalog`.`source`.`model_scores_source`"]
    assert api.calls == []  # neither the job file nor the driver was uploaded
    # The same source without the feature passes the guard.
    del properties["delta.feature.catalogManaged"]
    refuse_unreadable_source("p", "w", manifest.round4.source_table_full_name)


def test_install_lanes_seeds_builds_and_seals_each_lane_once(tmp_path, monkeypatch) -> None:
    manifest = _lakebase_rounds(full_manifest())
    generation = Generation(tmp_path / ".anti-demo-gcp")
    generation.ensure()
    generation.admin_password.write_text("Admin-Pw1\n", encoding="utf-8")
    save_manifest(manifest, generation.manifest)
    setup = SimpleNamespace(inputs=GcpInputs(databricks_profile="p", project_id=PROJECT,
                                             owner="operator@example.com",
                                             operator_cidr="192.0.2.10/32", warehouse_id="w"),
                            generation=generation)
    built: list[str] = []

    async def seeded(_manifest: Any, password: str) -> None:
        built.append(f"seed:{password}")

    monkeypatch.setattr(gcp_lanes_setup, "seed_lane_clusters", seeded)
    monkeypatch.setattr(gcp_lanes_setup, "ensure_round4_lane",
                        lambda *a, **k: built.append("r4") or GcpSparkLaneSeal(**spark_lane()))
    monkeypatch.setattr(gcp_lanes_setup, "ensure_round6_lane",
                        lambda *a, **k: built.append("r6") or GcpDatastreamLaneSeal(
                            **datastream_lane()))
    sealed = install_lanes(setup, manifest, outputs(), echo=lambda _l: None,
                           api=FakeApi(), workspace=object())  # type: ignore[arg-type]
    assert built == ["seed:Admin-Pw1", "r4", "r6"]
    assert sealed.gcp.round4 is not None and sealed.gcp.round6 is not None
    reloaded = json.loads(generation.manifest.read_text(encoding="utf-8"))
    assert reloaded["gcp"]["round6"]["stream"] == "anti-demo-r6-stream"
    # Run again: the seals stand, so nothing is rebuilt but the seeding, which is idempotent.
    install_lanes(setup, sealed, outputs(), echo=lambda _l: None,
                  api=FakeApi(), workspace=object())  # type: ignore[arg-type]
    assert built == ["seed:Admin-Pw1", "r4", "r6", "seed:Admin-Pw1"]


def test_install_lanes_reseals_the_clusters_when_the_second_apply_added_them(tmp_path, monkeypatch):
    manifest = _lakebase_rounds(gcp_manifest())  # r2 and r3 alone
    generation = Generation(tmp_path / ".anti-demo-gcp")
    generation.ensure()
    generation.admin_password.write_text("Admin-Pw1\n", encoding="utf-8")
    save_manifest(manifest, generation.manifest)
    setup = SimpleNamespace(inputs=GcpInputs(databricks_profile="p", project_id=PROJECT,
                                             owner="o", operator_cidr="192.0.2.10/32",
                                             warehouse_id="w"), generation=generation)

    async def seeded(_manifest: Any, _password: str) -> None:
        return None

    monkeypatch.setattr(gcp_lanes_setup, "seed_lane_clusters", seeded)
    monkeypatch.setattr(gcp_lanes_setup, "ensure_round4_lane",
                        lambda *a, **k: GcpSparkLaneSeal(**spark_lane()))
    monkeypatch.setattr(gcp_lanes_setup, "ensure_round6_lane",
                        lambda *a, **k: GcpDatastreamLaneSeal(**datastream_lane()))
    sealed = install_lanes(setup, manifest, outputs(), echo=lambda _l: None,
                           api=FakeApi(), workspace=object())  # type: ignore[arg-type]
    assert set(sealed.gcp.clusters) == set(ALL_CLUSTER_ROUNDS)
    assert history_table_full_name(sealed).endswith(".live_orders_alloydb_history")


def test_seeding_the_lane_clusters_makes_the_database_and_applies_the_schema(monkeypatch) -> None:
    manifest = full_manifest()
    seen: list[tuple[str, str]] = []

    class Cursor:
        description = None

        def __init__(self, material: Any) -> None:
            self.material = material

        async def __aenter__(self) -> Cursor:
            return self

        async def __aexit__(self, *_: Any) -> None:
            return None

        async def execute(self, statement: Any, parameters: Any = None) -> None:
            seen.append((self.material.host, str(statement)[:40]))
            self.description = [("one",)] if "pg_database" in str(statement) else None

        async def fetchall(self) -> list[tuple[Any, ...]]:
            return []  # no database yet: CREATE DATABASE follows

    class Connection:
        def __init__(self, material: Any) -> None:
            self.material = material

        async def __aenter__(self) -> Connection:
            return self

        async def __aexit__(self, *_: Any) -> None:
            return None

        def cursor(self) -> Cursor:
            return Cursor(self.material)

    async def connect(material: Any, *, autocommit: bool = False) -> Connection:
        return Connection(material)

    applied: list[str] = []

    async def apply_schema(material: Any) -> str:
        applied.append(material.host)
        return "170000"

    monkeypatch.setattr(lifecycle, "_connect", connect)
    monkeypatch.setattr(lifecycle, "_apply_schema", apply_schema)
    asyncio.run(seed_lane_clusters(manifest, "Admin-Pw1"))
    hosts = {host for host, _ in seen}
    assert hosts == {"203.0.113.24", "203.0.113.26"}  # r4 and r6 alone
    assert any("CREATE DATABASE" in statement for _, statement in seen)
    assert sorted(applied) == ["203.0.113.24", "203.0.113.26"]


# --- The inventory and the uninstall know the lanes -----------------------------------------------


def test_the_inventory_reads_round_sixs_stream_and_profiles_by_their_sealed_names() -> None:
    manifest = full_manifest(round6=datastream_lane())
    scope = scope_of(manifest)
    kinds = {(item.kind, item.name) for item in scope.named}
    assert {("stream", "anti-demo-r6-stream"), ("connection_profile", "anti-demo-r6-alloydb"),
            ("connection_profile", "anti-demo-r6-bucket")} <= kinds
    assert lane_resources(gcp_manifest().gcp) == []
    assert all(item.region == REGION for item in lane_resources(manifest.gcp))
    assert isinstance(lane_resources(manifest.gcp)[0], NamedResource)


def test_a_running_batch_of_the_run_is_a_leak_and_an_ended_one_is_not() -> None:
    api, _, _ = client([("GET", "/batches?", ok({"batches": [
        {"name": f"projects/{PROJECT}/locations/{REGION}/batches/adr6-a", "state": "RUNNING"},
        {"name": f"projects/{PROJECT}/locations/{REGION}/batches/adr4-b", "state": "SUCCEEDED"},
    ]}))])
    standing = active_batches(api, InventoryScope("gcp-20261109-test", REGION, lanes=True))
    assert [(item.name, item.reason) for item in standing] == [("adr6-a", "running batch")]
    # A scope without a sealed Spark lane never asks Dataproc: nothing could have submitted one.
    assert scope_of(gcp_manifest()).lanes is False
    assert scope_of(full_manifest(round6=datastream_lane())).lanes is True


def test_the_uninstall_cancels_batches_pauses_and_deletes_the_stream_then_its_profiles() -> None:
    manifest = full_manifest(round6=datastream_lane())
    running = {"name": f"projects/{PROJECT}/locations/{REGION}/batches/adr6-a", "state": "RUNNING",
               "operation": f"projects/{PROJECT}/regions/{REGION}/operations/op-a"}
    api, transport, _ = client([
        ("GET", "/batches?", ok({"batches": [running]})),
        ("GET", "/batches/adr6-a", ok(running)),
        ("POST", "/operations/op-a:cancel", ok({})),
        ("GET", "/streams/anti-demo-r6-stream", ok({"state": "RUNNING"})),
        ("PATCH", "/streams/anti-demo-r6-stream?updateMask=state", ok(operation("pause"))),
        ("GET", "/operations/pause", ok(operation("pause", done=True, response={}))),
        ("GET", "/streams/anti-demo-r6-stream", ok({"state": "PAUSED"})),
        ("DELETE", "/streams/anti-demo-r6-stream", ok(operation("del-stream"))),
        ("GET", "/operations/del-stream", ok(operation("del-stream", done=True, response={}))),
        ("GET", "/connectionProfiles/anti-demo-r6-alloydb", ok({"name": "x"})),
        ("DELETE", "/connectionProfiles/anti-demo-r6-alloydb", ok(operation("del-src"))),
        ("GET", "/operations/del-src", ok(operation("del-src", done=True, response={}))),
        ("GET", "/connectionProfiles/anti-demo-r6-bucket", ok({"name": "y"})),
        ("DELETE", "/connectionProfiles/anti-demo-r6-bucket", ok(operation("del-dst"))),
        ("GET", "/operations/del-dst", ok(operation("del-dst", done=True, response={}))),
        # The cancelled batch is seen to end, and then its record is deleted: an ended batch is
        # still a record carrying the run's labels, which ALL GONE counts.
        ("GET", "/batches/adr6-a", ok({**running, "state": "CANCELLED"})),
        ("DELETE", "/batches/adr6-a", ok({})),
    ])
    removed = remove_lanes(api, manifest, echo=lambda _l: None, sleep=lambda _s: None)
    assert removed == ["Datastream stream anti-demo-r6-stream",
                       "Datastream connection profile anti-demo-r6-alloydb",
                       "Datastream connection profile anti-demo-r6-bucket",
                       "Spark batch adr6-a"]
    order = [method for method, _, _ in transport.calls]
    assert order.index("POST") < order.index("PATCH")  # cancelled first: nothing bills meanwhile
    assert order.index("PATCH") < order.index("DELETE")  # paused before deleted
    assert not transport.script
    # No lane sealed: the run's batches are still asked for, since a lane's setup submits its
    # proof batch before it seals, and nothing else is.
    unsealed, asked, _ = client([("GET", "/batches?", ok({}))])
    assert remove_lanes(unsealed, gcp_manifest(), echo=lambda _l: None) == []
    assert [method for method, _, _ in asked.calls] == ["GET"]


def test_a_refused_maven_central_falls_to_googles_mirror_and_its_sha1() -> None:
    # Run 6 of the first install (2026-11-10): repo1.maven.org was refused outright from the
    # laptop; storage.googleapis.com served the jar and a .sha1 (no .sha256 there).
    import urllib.error

    from server.gcp_lanes_setup import JDBC_JAR_PATH, MAVEN_MIRRORS

    jar = b"PK\x03\x04 the driver"
    mirror = MAVEN_MIRRORS[1] + JDBC_JAR_PATH
    asked: list[str] = []

    def fetch(url: str) -> bytes:
        asked.append(url)
        if url.startswith(MAVEN_MIRRORS[0]):
            raise urllib.error.URLError("[Errno 61] Connection refused")
        if url == mirror:
            return jar
        if url == mirror + ".sha256":
            raise urllib.error.HTTPError(url, 404, "Not Found", None, None)  # type: ignore[arg-type]
        if url == mirror + ".sha1":
            return f"{hashlib.sha1(jar).hexdigest()}  postgresql.jar\n".encode()  # noqa: S324
        raise AssertionError(url)

    assert fetch_jdbc_jar(fetch) == (jar, hashlib.sha256(jar).hexdigest())
    assert asked[0] == JDBC_JAR_URL and asked[1] == mirror

    def nothing(url: str) -> bytes:
        raise urllib.error.URLError("[Errno 61] Connection refused")

    with pytest.raises(GcpLaneSetupError, match="no Maven mirror served"):
        fetch_jdbc_jar(nothing)
