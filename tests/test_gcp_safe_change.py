"""Round 2's GCP lane against a fake AlloyDB API and a fake connector: no network, no Google.

Pins what Phase 0 measured (server/gcp_safe_change.py): the restore request is the eligibility
test and the lane's first control-plane call, a refused point is stepped back twice as far each
time within a bound, the copy's primary is created in one call with the source's shape, flags and
networks, every connection is ``sslmode=require`` plus SCRAM, and a copy and its primary must
both prove ownership at their deterministic paths.

Identifiers are placeholders: the project is `example-project`, addresses are RFC 5737 and RFC
1918 space.
"""

from __future__ import annotations

import json
from datetime import UTC, datetime
from typing import Any

import psycopg
import pytest
from test_gcp_api import ScriptedTransport, client, error, ok, patient, throttled

from server.gcp_api import ALLOYDB, AccessToken, GcpClient, GcpError, Response
from server.gcp_safe_change import (
    STEP_BACK_ATTEMPTS,
    AlloyDbSafeChangeAdapter,
    AlloyDbSafeChangeConfig,
    config_from_manifest,
)
from server.safe_change import SafeChangeOwnershipScope, SafeChangePlan, SafeChangeProvider
from server.safe_change_live import (
    DataPlaneConnectionRefusedError,
    SafeChangeControlPlaneError,
    SafeChangeLiveConfigurationError,
)

PROJECT = "example-project"
REGION = "us-west1"
HOME = f"projects/{PROJECT}/locations/{REGION}/clusters/"
SOURCE = "r2-src"
COPY = "adsc-ad-test-001-alloydb"
NETWORK = {"network": f"projects/{PROJECT}/global/networks/anti-demo-test-net",
           "allocatedIpRange": "anti-demo-test-psa"}
SOURCE_NETWORKS = ("192.0.2.10/32", "198.51.100.0/24", "203.0.113.0/24")
COPY_PUBLIC_IP = "203.0.113.40"
NOW = datetime(2026, 11, 9, 20, 6, 57, 175000, tzinfo=UTC)
CONFIG = AlloyDbSafeChangeConfig(
    project_id=PROJECT, region=REGION, zone="us-west1-b", source_cluster=SOURCE,
    source_instance=f"{SOURCE}-primary", database="postgres", admin_login="postgres",
    password_secret="r2-src-admin-password", authorized_networks=SOURCE_NETWORKS[:2],
    policy_labels=(("cost-center", "demo"),), lease_date_label="removeafter",
    restore_retry_seconds=0, queue_retry_seconds=0, poll_interval_seconds=0)
SCOPE = SafeChangeOwnershipScope(run_id="ad-test-001", owner="operator@example.com",
                                 expires_at="2030-01-01T00:00:00Z", cloud="gcp",
                                 gcp_project_id=PROJECT, gcp_region=REGION)
PLAN = SafeChangePlan(lane_id="alloydb_postgres", name="AlloyDB for PostgreSQL",
                      provider=SafeChangeProvider.ALLOYDB_POSTGRES, source_id=SOURCE,
                      artifact_id=COPY, scope=SCOPE)
OWN_LABELS = {"anti-demo-run-id": "ad-test-001", "owner": "operator_at_example_com",
              "expires-at": str(int(datetime(2030, 1, 1, tzinfo=UTC).timestamp())),
              "safe-change-source-id": SOURCE, "safe-change-provider": "alloydb",
              "managed-by": "lakebase-anti-demo-round-2", "cost-center": "demo",
              "removeafter": "2030-01-01"}


def cluster(name: str, *, labels: dict[str, str] | None = None, state: str = "READY",
            project: str = PROJECT, region: str = REGION, version: str = "POSTGRES_17",
            backup: bool = True, network: dict[str, str] | None = NETWORK) -> dict[str, Any]:
    body: dict[str, Any] = {
        "name": f"projects/{project}/locations/{region}/clusters/{name}", "state": state,
        "databaseVersion": version, "clusterType": "PRIMARY", "uid": f"uid-{name}",
        "continuousBackupConfig": {"enabled": backup, "recoveryWindowDays": 14},
        "labels": dict(labels or {})}
    if network is not None:
        body["networkConfig"] = dict(network)
    return body


def instance(parent: str, *, state: str = "READY", public: str | None = "203.0.113.22",
             flags: dict[str, str] | None = None, labels: dict[str, str] | None = None,
             networks: tuple[str, ...] = SOURCE_NETWORKS) -> dict[str, Any]:
    body: dict[str, Any] = {
        "name": f"{HOME}{parent}/instances/{parent}-primary", "state": state,
        "uid": f"uid-{parent}-primary",
        "instanceType": "PRIMARY", "machineConfig": {"cpuCount": 2}, "availabilityType": "ZONAL",
        "gceZone": "us-west1-b", "ipAddress": "10.20.0.2",
        "databaseFlags": dict(flags if flags is not None
                              else {"password.enforce_complexity": "on",
                                    "max_connections": "1000"}),
        "networkConfig": {"enablePublicIp": True,
                          "authorizedExternalNetworks": [{"cidrRange": cidr} for cidr in networks]},
        "clientConnectionConfig": {"requireConnectors": False,
                                   "sslConfig": {"sslMode": "ENCRYPTED_ONLY"}},
        "labels": dict(labels or {})}
    if public:
        body["publicIpAddress"] = public
    return body


class FakeAlloyDb:
    """Behaves as AlloyDB did in Phase 0: a restore is accepted or refused for its point inside
    its operation, a cluster serves nothing until its primary exists, one operation at a time."""

    project = PROJECT

    def __init__(self, *, refuse_points: int = 0, refusal: Any = 9,
                 refuse_queue: int = 0, timeout: bool = False) -> None:
        self.clusters: dict[str, dict[str, Any]] = {
            SOURCE: cluster(SOURCE, labels={"managed-by": "terraform",
                                            "anti-demo-run-id": "ad-test-001"})}
        self.instances: dict[tuple[str, str], dict[str, Any]] = {
            (SOURCE, f"{SOURCE}-primary"): instance(SOURCE)}
        self.calls: list[str] = []
        self.restore_points: list[datetime] = []
        self.restore_bodies: list[dict[str, Any]] = []
        self.instance_bodies: list[dict[str, Any]] = []
        self.delete_force: list[bool] = []
        #: How many restores are refused for their point, and with what (a gRPC number or a status
        #: name, as an operation's ``error`` carries either).
        self.refuse_points = refuse_points
        self.refusal = refusal
        #: How many writes are refused with ABORTED, "unable to queue the operation".
        self.refuse_queue = refuse_queue
        self.timeout = timeout
        self.secret_reads = 0

    def get_cluster(self, region: str, name: str) -> dict[str, Any] | None:
        self.calls.append(f"get-cluster:{name}")
        found = self.clusters.get(name)
        return json.loads(json.dumps(found)) if found is not None else None

    def get_instance(self, region: str, parent: str, name: str) -> dict[str, Any] | None:
        self.calls.append(f"get-instance:{parent}/{name}")
        found = self.instances.get((parent, name))
        return json.loads(json.dumps(found)) if found is not None else None

    def request(self, method: str, url: str) -> Response:
        parent = url.split("/")[-2]
        assert method == "GET" and url == f"{ALLOYDB}/{HOME}{parent}/instances"
        self.calls.append(f"list-instances:{parent}")
        rows = [row for (cluster, _), row in self.instances.items() if cluster == parent]
        return ok({"instances": json.loads(json.dumps(rows))})

    def restore_cluster(self, region: str, name: str, *, source_cluster: str,
                        point_in_time: datetime, cluster_body: dict[str, Any]) -> dict[str, Any]:
        self.calls.append(f"restore:{name}")
        self.restore_points.append(point_in_time)
        self.restore_bodies.append(json.loads(json.dumps(cluster_body)))
        return {"name": f"operations/restore-{len(self.restore_points)}", "kind": "restore",
                "cluster": name, "body": cluster_body}

    def _queue(self, what: str) -> None:
        if self.refuse_queue > 0:
            self.refuse_queue -= 1
            raise GcpError(f"{what} was refused: ABORTED: unable to queue the operation",
                           status=409, code="ABORTED")

    def create_instance(self, region: str, parent: str, name: str,
                        body: dict[str, Any]) -> dict[str, Any]:
        self._queue(f"instance {name}")
        self.calls.append(f"create-instance:{parent}/{name}")
        self.instance_bodies.append(json.loads(json.dumps(body)))
        return {"name": "operations/instance", "kind": "instance", "cluster": parent,
                "instance": name, "body": body}

    def delete_cluster(self, region: str, name: str, *, force: bool = True,
                       etag: str | None = None) -> dict | None:
        self._queue(f"cluster {name}")
        self.calls.append(f"delete:{name}")
        self.delete_force.append(force)
        if name not in self.clusters:
            return None
        assert etag == self.clusters[name].get("etag")
        return {"name": "operations/delete", "kind": "delete", "cluster": name}

    def wait_operation(self, api: str, operation: dict[str, Any], *,
                       bound_seconds: float) -> tuple[str, Any]:
        assert api == ALLOYDB
        kind = operation["kind"]
        self.calls.append(f"wait:{kind}")
        if self.timeout:
            return "Timeout", dict(operation)
        if kind == "restore":
            if self.refuse_points > 0:
                self.refuse_points -= 1
                return "Failed", {"code": self.refusal, "message": "the point in time cannot "
                                  "be served for projects/example-project"}
            made = cluster(operation["cluster"], labels=operation["body"]["labels"],
                           backup=False)
            self.clusters[operation["cluster"]] = made
            return "Succeeded", made
        if kind == "instance":
            body = operation["body"]
            made = instance(operation["cluster"], public=COPY_PUBLIC_IP,
                            labels=body.get("labels"))
            self.instances[(operation["cluster"], operation["instance"])] = made
            return "Succeeded", made
        if kind == "delete":
            self.clusters.pop(operation["cluster"], None)
            for key in [key for key in self.instances if key[0] == operation["cluster"]]:
                del self.instances[key]
            return "Succeeded", {}
        raise AssertionError(kind)

    def access_secret(self, secret: str, version: str = "latest") -> str:
        self.calls.append(f"secret:{secret}")
        self.secret_reads += 1
        assert secret == CONFIG.password_secret
        return "pw-from-secret-manager"


class Connector:
    """Records every connect; refuses the first `refusals` with the SQLSTATEs given."""

    def __init__(self, refusals: tuple[str | None, ...] = ()) -> None:
        self.kwargs: list[dict[str, Any]] = []
        self.refusals = list(refusals)

    async def __call__(self, **kwargs: Any) -> object:
        self.kwargs.append(dict(kwargs))
        if self.refusals:
            sqlstate = self.refusals.pop(0)
            if sqlstate is None:
                raise psycopg.OperationalError("endpoint DNS is not ready")
            raise psycopg.errors.lookup(sqlstate)(
                f'connection to server at "{kwargs.get("host")}", port 5432 failed')
        return object()


class Reports:
    def __init__(self) -> None:
        self.lines: list[tuple[str, str | None]] = []

    async def __call__(self, status: str, wire_call: str | None = None) -> None:
        self.lines.append((status, wire_call))


async def _sleep(_: float) -> None:
    return None


def adapter(api: FakeAlloyDb, *, connector: Connector | None = None, config=CONFIG,
            clock: list[float] | None = None) -> AlloyDbSafeChangeAdapter:
    ticks = clock if clock is not None else [0.0]

    def tick() -> float:
        ticks[0] += 1.0
        return ticks[0]

    return AlloyDbSafeChangeAdapter(
        config, api=api,  # type: ignore[arg-type]
        password=lambda: api.access_secret(config.password_secret),
        connector=connector or Connector(), sleep=_sleep, clock=tick, now=lambda: NOW)


# Preflight ----------------------------------------------------------------------------------------


async def test_preflight_reads_the_source_and_says_the_restore_request_is_the_test() -> None:
    api = FakeAlloyDb()
    evidence = await adapter(api).preflight(PLAN)
    assert evidence == {"capability": "native_pitr_restore", "source_cluster": SOURCE,
                        "database_version": "POSTGRES_17", "cpu_count": 2,
                        "recovery_window_days": 14, "eligibility": "the restore request itself",
                        "authorized_networks": 2, "region": REGION}
    assert api.calls == [f"get-cluster:{SOURCE}", f"get-instance:{SOURCE}/{SOURCE}-primary"]


@pytest.mark.parametrize(("change", "refusal"), [
    (lambda api: api.clusters.pop(SOURCE), "source cluster does not exist"),
    (lambda api: api.clusters[SOURCE].update(state="STOPPED"), "not ready"),
    (lambda api: api.clusters[SOURCE].update(databaseVersion="POSTGRES_16"), "version changed"),
    (lambda api: api.clusters[SOURCE].update(name=f"projects/someone-elses/locations/{REGION}"
                                                   f"/clusters/{SOURCE}"),
     "outside the installation's project and region"),
    (lambda api: api.clusters[SOURCE]["continuousBackupConfig"].update(enabled=False),
     "no point-in-time restore window"),
    (lambda api: api.clusters[SOURCE].pop("networkConfig"), "names no network"),
    (lambda api: api.instances.pop((SOURCE, f"{SOURCE}-primary")), "source primary does not exist"),
    (lambda api: api.instances[(SOURCE, f"{SOURCE}-primary")].pop("publicIpAddress"),
     "no public address"),
])
async def test_preflight_refuses_a_source_it_cannot_restore_from(change, refusal) -> None:
    api = FakeAlloyDb()
    change(api)
    with pytest.raises(SafeChangeLiveConfigurationError, match=refusal):
        await adapter(api).preflight(PLAN)
    assert not any(call.startswith("restore:") for call in api.calls)


async def test_a_plan_scoped_to_another_cloud_or_lane_is_refused_before_any_call() -> None:
    api = FakeAlloyDb()
    aws = SafeChangeOwnershipScope(run_id="ad-test-001", owner="operator@example.com",
                                   expires_at="2030-01-01T00:00:00Z", aws_account_id="123456789012",
                                   aws_region="us-west-2")
    for plan in (SafeChangePlan(**{**PLAN.__dict__, "scope": aws}),
                 SafeChangePlan(**{**PLAN.__dict__, "source_id": "r3-src"}),
                 SafeChangePlan(**{**PLAN.__dict__, "artifact_id": SOURCE}),
                 SafeChangePlan(**{**PLAN.__dict__, "artifact_id": COPY.replace("adsc", "adrc")}),
                 SafeChangePlan(**{**PLAN.__dict__,
                                   "provider": SafeChangeProvider.AZURE_POSTGRES})):
        with pytest.raises(SafeChangeLiveConfigurationError):
            await adapter(api).preflight(plan)
    api.project = "another-project"
    with pytest.raises(SafeChangeLiveConfigurationError):
        await adapter(api).abandon_isolated(PLAN)
    assert api.calls == []


# The copy -----------------------------------------------------------------------------------------


async def test_create_restores_to_the_newest_point_then_creates_the_primary_in_one_call() -> None:
    api = FakeAlloyDb()
    lane = adapter(api)
    await lane.preflight(PLAN)
    reports = Reports()
    artifact = await lane.create_isolated(PLAN, reports)

    # The restore is the lane's first control-plane request, before any report, and asks for now
    # minus five seconds (FINDINGS 25) into the source's own network and range.
    assert api.restore_points == [datetime(2026, 11, 9, 20, 6, 52, 175000, tzinfo=UTC)]
    assert api.restore_bodies == [{"networkConfig": NETWORK, "labels": OWN_LABELS}]
    writes = [call for call in api.calls if call.startswith(("restore:", "create-instance:"))]
    assert writes == [f"restore:{COPY}", f"create-instance:{COPY}/{COPY}-primary"]
    assert reports.lines[0] == ("AlloyDB for PostgreSQL point-in-time restore request accepted",
                                "AlloyDB.Clusters.Restore")
    assert reports.lines[1][1] == "AlloyDB.Instances.Create" and "one call" in reports.lines[1][0]
    # The copy's primary: the source primary's shape, flags, zone and networks, a public address,
    # TLS required, and the installation's labels.
    [body] = api.instance_bodies
    assert body["instanceType"] == "PRIMARY" and body["machineConfig"] == {"cpuCount": 2}
    assert (body["availabilityType"], body["gceZone"]) == ("ZONAL", "us-west1-b")
    assert body["databaseFlags"] == {"password.enforce_complexity": "on", "max_connections": "1000"}
    assert body["networkConfig"] == {
        "enablePublicIp": True, "enableOutboundPublicIp": False,
        "authorizedExternalNetworks": [{"cidrRange": cidr} for cidr in SOURCE_NETWORKS]}
    assert body["clientConnectionConfig"] == {"requireConnectors": False,
                                              "sslConfig": {"sslMode": "ENCRYPTED_ONLY"}}
    assert body["labels"] == OWN_LABELS
    # The artifact is owned, serving, and dialed at the copy's public address.
    assert (artifact.artifact_id, artifact.owner, artifact.run_id) == (
        COPY, "operator@example.com", "ad-test-001")
    assert (artifact.state, artifact.gcp_project_id, artifact.gcp_region) == (
        "READY", PROJECT, REGION)
    assert artifact.metadata == {"endpoint": COPY_PUBLIC_IP, "port": 5432, "restore_type": "pitr",
                                 "sku": "2 vCPU ZONAL", "instance": f"{COPY}-primary",
                                 "cluster_uid": f"uid-{COPY}", "etag": None,
                                 "instance_uid": f"uid-{COPY}-primary"}


async def test_the_source_primary_without_the_complexity_flag_still_gets_it_on_the_copy() -> None:
    api = FakeAlloyDb()
    api.instances[(SOURCE, f"{SOURCE}-primary")]["databaseFlags"] = {}
    await adapter(api).create_isolated(PLAN, Reports())
    assert api.instance_bodies[0]["databaseFlags"] == {"password.enforce_complexity": "on"}


async def test_a_source_primary_naming_no_networks_takes_the_sealed_ones() -> None:
    api = FakeAlloyDb()
    api.instances[(SOURCE, f"{SOURCE}-primary")]["networkConfig"] = {"enablePublicIp": True}
    await adapter(api).create_isolated(PLAN, Reports())
    assert api.instance_bodies[0]["networkConfig"]["authorizedExternalNetworks"] == [
        {"cidrRange": "192.0.2.10/32"}, {"cidrRange": "198.51.100.0/24"}]


async def test_a_refused_point_is_stepped_back_twice_as_far_each_time_and_each_step_is_said():
    api = FakeAlloyDb(refuse_points=2)
    reports = Reports()
    await adapter(api).create_isolated(PLAN, reports)
    seconds_back = [(NOW - point).total_seconds() for point in api.restore_points]
    assert seconds_back == [5.0, 10.0, 20.0]
    said = [status for status, _ in reports.lines]
    assert "AlloyDB for PostgreSQL refused a restore to 5 s ago; asking for 10 s ago" in said
    assert "AlloyDB for PostgreSQL refused a restore to 10 s ago; asking for 20 s ago" in said
    # The acceptance was reported once, on the first request, not once per step.
    assert said.count("AlloyDB for PostgreSQL point-in-time restore request accepted") == 1


async def test_a_point_refused_by_name_or_number_is_the_same_refusal() -> None:
    for refusal in (9, "FAILED_PRECONDITION", 3, "INVALID_ARGUMENT", 11, "OUT_OF_RANGE"):
        api = FakeAlloyDb(refuse_points=1, refusal=refusal)
        await adapter(api).create_isolated(PLAN, Reports())
        assert len(api.restore_points) == 2, refusal


async def test_a_synchronous_refusal_of_the_point_is_stepped_back_too() -> None:
    api = FakeAlloyDb()
    original = api.restore_cluster
    refused = [True]

    def restore(*args: Any, **kwargs: Any) -> dict[str, Any]:
        if refused:
            refused.clear()
            api.restore_points.append(kwargs["point_in_time"])
            raise GcpError("the restore of r2-src into the copy was refused: FAILED_PRECONDITION: "
                           "too recent", status=400, code="FAILED_PRECONDITION")
        return original(*args, **kwargs)

    api.restore_cluster = restore  # type: ignore[method-assign]
    await adapter(api).create_isolated(PLAN, Reports())
    assert [(NOW - point).total_seconds() for point in api.restore_points] == [5.0, 10.0]


async def test_a_point_refused_every_time_fails_the_lane_by_name_within_the_bound() -> None:
    api = FakeAlloyDb(refuse_points=STEP_BACK_ATTEMPTS + 2)
    with pytest.raises(SafeChangeControlPlaneError, match="refused every point in time .* 160 s"):
        await adapter(api).create_isolated(PLAN, Reports())
    assert len(api.restore_points) == STEP_BACK_ATTEMPTS
    assert not api.instance_bodies


async def test_a_restore_that_fails_for_another_reason_is_not_stepped_back() -> None:
    api = FakeAlloyDb(refuse_points=1, refusal="INTERNAL")
    with pytest.raises(SafeChangeControlPlaneError, match=r"restore failed \(INTERNAL\)"):
        await adapter(api).create_isolated(PLAN, Reports())
    assert len(api.restore_points) == 1


async def test_an_operation_past_its_bound_is_the_lanes_error() -> None:
    api = FakeAlloyDb(timeout=True)
    with pytest.raises(SafeChangeControlPlaneError, match="restore did not finish within 900 s"):
        await adapter(api).create_isolated(PLAN, Reports())


async def test_a_primary_create_refused_for_a_running_operation_is_sent_again() -> None:
    api = FakeAlloyDb(refuse_queue=2)
    await adapter(api).create_isolated(PLAN, Reports())
    assert api.calls.count(f"create-instance:{COPY}/{COPY}-primary") == 1
    assert len(api.instance_bodies) == 1


async def test_a_primary_create_refused_past_its_bound_fails_by_code() -> None:
    api = FakeAlloyDb(refuse_queue=99)
    config = AlloyDbSafeChangeConfig(**{**CONFIG.__dict__, "instance_bound_seconds": 3.0})
    with pytest.raises(SafeChangeControlPlaneError, match=r"refused a request \(ABORTED\)"):
        await adapter(api, config=config).create_isolated(PLAN, Reports())


# Ownership ----------------------------------------------------------------------------------------


async def test_inspect_reads_absent_owned_and_not_owned_copies() -> None:
    api = FakeAlloyDb()
    lane = adapter(api)
    assert await lane.inspect_artifact(PLAN) is None

    api.clusters[COPY] = cluster(COPY, labels={})
    api.instances[(COPY, f"{COPY}-primary")] = instance(COPY, public=COPY_PUBLIC_IP)
    assert (await lane.inspect_artifact(PLAN)).owner == ""
    api.clusters[COPY]["labels"] = dict(OWN_LABELS)
    assert (await lane.inspect_artifact(PLAN)).owner == ""
    api.instances[(COPY, f"{COPY}-primary")]["labels"] = dict(OWN_LABELS)
    owned = await lane.inspect_artifact(PLAN)
    assert owned is not None and owned.owner == "operator@example.com"

    api.clusters[COPY]["labels"] = {**OWN_LABELS, "anti-demo-run-id": "someone-else"}
    assert (await lane.inspect_artifact(PLAN)).owner == ""
    api.clusters[COPY]["labels"] = {**OWN_LABELS, "safe-change-provider": "rds"}
    assert (await lane.inspect_artifact(PLAN)).owner == ""
    api.clusters[COPY]["labels"] = {**OWN_LABELS, "managed-by": "another-tool"}
    assert (await lane.inspect_artifact(PLAN)).owner == ""
    api.clusters[COPY]["labels"] = {**OWN_LABELS, "managed-by": "terraform"}
    assert (await lane.inspect_artifact(PLAN)).owner == ""
    api.clusters[COPY]["labels"] = dict(OWN_LABELS)
    assert (await lane.inspect_artifact(PLAN)).owner == "operator@example.com"

    api.clusters[COPY] = cluster(COPY, labels=OWN_LABELS, project="someone-elses")
    elsewhere = await lane.inspect_artifact(PLAN)
    assert elsewhere.owner == "" and elsewhere.gcp_project_id == "someone-elses"


@pytest.mark.parametrize(("settings", "value"), [
    ({"policy_labels": {"anti-demo-contract": "legacy"}}, "legacy"),
    ({"policy_labels": {"anti-demo-contract": ""}}, ""),
    ({"lease_date_label": "anti-demo-contract"}, "2030-01-01"),
])
async def test_round_two_requires_the_exact_contract_written_by_a_legacy_seal(settings, value):
    from test_gcp_manifest import manifest as gcp_section

    from server.gcp_manifest import GcpManifest

    sealed = GcpManifest.model_validate(gcp_section(**settings))
    api = FakeAlloyDb()
    lane = adapter(api, config=config_from_manifest(sealed, "r2", database="postgres"))
    artifact = await lane.create_isolated(PLAN, Reports())
    assert artifact.owner == SCOPE.owner
    for resource in (api.clusters[COPY], api.instances[(COPY, f"{COPY}-primary")]):
        labels = resource["labels"]
        assert labels.pop("anti-demo-contract") == value
        assert (await lane.inspect_artifact(PLAN)).owner == ""
        labels["anti-demo-contract"] = "recovery-v1"
        with pytest.raises(SafeChangeLiveConfigurationError, match="does not own"):
            await lane.delete_isolated(PLAN, artifact, Reports())
        await lane.abandon_isolated(PLAN)
        assert not api.delete_force
        labels["anti-demo-contract"] = value
    await lane.delete_isolated(PLAN, artifact, Reports())
    assert api.delete_force == [True] and COPY not in api.clusters


@pytest.mark.parametrize("number", ["123", "456"])
async def test_project_number_aliases_are_verified_on_both_resources(number):
    primary = instance(COPY, labels=OWN_LABELS)
    primary["name"] = primary["name"].replace(PROJECT, number)
    api, transport, _ = client([
        ("GET", f"/clusters/{COPY}", ok(cluster(COPY, labels=OWN_LABELS, project="123"))),
        ("GET", f"/projects/{PROJECT}", ok({"projectNumber": "123", "projectId": PROJECT})),
        ("GET", f"/clusters/{COPY}/instances", ok({"instances": [primary]})),
    ])
    lane = AlloyDbSafeChangeAdapter(CONFIG, api=api, password=lambda: "")
    seen = await lane.inspect_artifact(PLAN)
    assert seen.owner == (SCOPE.owner if number == "123" else "")
    assert not transport.script


@pytest.mark.parametrize(("phase", "state"), [
    ("READY", "NO_PRIMARY"), ("MAINTENANCE", "NO_PRIMARY"), ("CREATING", "CREATING"),
    ("EMPTY", "EMPTY"), ("FAILED", "FAILED"),
])
async def test_a_cluster_without_its_primary_is_not_a_serving_copy(phase, state) -> None:
    api = FakeAlloyDb()
    api.clusters[COPY] = cluster(COPY, labels=OWN_LABELS, state=phase)
    lane = adapter(api)
    seen = await lane.inspect_artifact(PLAN)
    assert seen.owner == SCOPE.owner and seen.state == state and seen.metadata["endpoint"] == ""
    await lane.delete_isolated(PLAN, seen, Reports())
    assert api.delete_force == [False] and COPY not in api.clusters


async def test_a_copy_being_deleted_reads_deleting_and_its_primary_is_not_asked_for() -> None:
    api = FakeAlloyDb()
    api.clusters[COPY] = cluster(COPY, labels=OWN_LABELS, state="DELETING")
    seen = await adapter(api).inspect_artifact(PLAN)
    assert seen.state == "DELETING"
    assert api.calls == [f"get-cluster:{COPY}"]


@pytest.mark.parametrize("listing", [
    None, {"instances": None}, {"instances": [None]}, {"unexpected": []}, {"error": {}},
    {"unreachable": [REGION]}, {"unreachable": None}, {"nextPageToken": "more"},
    {"nextPageToken": None}, {"instances": [instance(COPY, labels=OWN_LABELS)] * 2},
    {"instances": [{**instance(COPY, labels=OWN_LABELS), "instanceType": "READ_POOL"}]},
    {"instances": [{**instance(COPY, labels=OWN_LABELS), "uid": " "}]},
    {"instances": [{**instance(COPY, labels=OWN_LABELS), "name": f"{HOME}other/instances/x"}]},
])
async def test_only_a_complete_owned_census_allows_use_delete_or_abandon(listing, monkeypatch):
    api = FakeAlloyDb()
    lane = adapter(api)
    artifact = await lane.create_isolated(PLAN, Reports())
    monkeypatch.setattr(api, "request", lambda *_: ok(listing))
    assert (await lane.inspect_artifact(PLAN)).owner == ""
    with pytest.raises(SafeChangeLiveConfigurationError, match="no longer the owned one"):
        await lane.connect_isolated(PLAN, artifact)
    with pytest.raises(SafeChangeLiveConfigurationError, match="does not own"):
        await lane.delete_isolated(PLAN, artifact, Reports())
    await lane.abandon_isolated(PLAN)
    assert not api.delete_force and not api.secret_reads


async def test_a_failed_instance_list_is_not_an_empty_copy(monkeypatch):
    api = FakeAlloyDb()
    lane = adapter(api)
    artifact = await lane.create_isolated(PLAN, Reports())
    monkeypatch.setattr(api, "request", lambda *_: Response(404, None, {}))
    with pytest.raises(SafeChangeControlPlaneError, match="404"):
        await lane.delete_isolated(PLAN, artifact, Reports())
    await lane.abandon_isolated(PLAN)
    assert not api.delete_force


# Connections --------------------------------------------------------------------------------------


async def test_every_connection_requires_tls_and_scram_and_reads_the_password_once() -> None:
    api = FakeAlloyDb()
    connector = Connector()
    lane = adapter(api, connector=connector)
    artifact = await lane.create_isolated(PLAN, Reports())
    await lane.connect_source(PLAN)
    await lane.connect_isolated(PLAN, artifact)
    assert [kwargs["host"] for kwargs in connector.kwargs] == ["203.0.113.22", COPY_PUBLIC_IP]
    for kwargs in connector.kwargs:
        assert kwargs["sslmode"] == "require" and kwargs["require_auth"] == "scram-sha-256"
        assert "sslrootcert" not in kwargs
        assert (kwargs["port"], kwargs["user"], kwargs["password"], kwargs["dbname"]) == (
            5432, "postgres", "pw-from-secret-manager", "postgres")
    assert api.secret_reads == 1


async def test_a_connection_refused_in_transit_is_asked_again_and_a_bad_password_is_not() -> None:
    api = FakeAlloyDb()
    connector = Connector(refusals=("08006", None))
    lane = adapter(api, connector=connector)
    artifact = await lane.create_isolated(PLAN, Reports())
    await lane.connect_isolated(PLAN, artifact)
    assert len(connector.kwargs) == 3

    refused = Connector(refusals=("28P01",))
    lane = adapter(api, connector=refused)
    with pytest.raises(DataPlaneConnectionRefusedError) as caught:
        await lane.connect_isolated(PLAN, artifact)
    assert caught.value.sqlstate == "28P01" and COPY_PUBLIC_IP not in str(caught.value)


async def test_a_copy_that_never_answers_is_bounded() -> None:
    api = FakeAlloyDb()
    config = AlloyDbSafeChangeConfig(**{**CONFIG.__dict__,
                                        "connection_ready_timeout_seconds": 2.0})
    lane = adapter(api, connector=Connector(refusals=("08006",) * 99), config=config)
    artifact = await lane.create_isolated(PLAN, Reports())
    with pytest.raises(SafeChangeControlPlaneError, match="did not become reachable"):
        await lane.connect_isolated(PLAN, artifact)


async def test_connect_isolated_refuses_a_copy_that_is_no_longer_the_owned_one() -> None:
    api = FakeAlloyDb()
    lane = adapter(api)
    artifact = await lane.create_isolated(PLAN, Reports())
    api.clusters[COPY]["labels"] = {"anti-demo-run-id": "someone-else"}
    with pytest.raises(SafeChangeLiveConfigurationError, match="no longer the owned one"):
        await lane.connect_isolated(PLAN, artifact)


# Deletion -----------------------------------------------------------------------------------------


async def test_delete_refuses_a_copy_it_does_not_own_and_deletes_one_it_does_with_force() -> None:
    api = FakeAlloyDb()
    lane = adapter(api)
    artifact = await lane.create_isolated(PLAN, Reports())
    api.clusters[COPY]["labels"] = {"anti-demo-run-id": "someone-else"}
    with pytest.raises(SafeChangeLiveConfigurationError, match="does not own"):
        await lane.delete_isolated(PLAN, artifact, Reports())
    assert not api.delete_force

    api.clusters[COPY]["labels"] = dict(OWN_LABELS)
    reports = Reports()
    await lane.delete_isolated(PLAN, artifact, reports)
    assert api.delete_force == [True] and COPY not in api.clusters
    assert (COPY, f"{COPY}-primary") not in api.instances
    assert reports.lines[0][1] == "AlloyDB.Clusters.Delete"
    # Gone means absent; a second delete finds nothing and says nothing.
    await lane.delete_isolated(PLAN, artifact, Reports())
    assert api.delete_force == [True]


async def test_a_copy_already_being_deleted_is_waited_out_and_never_deleted_again() -> None:
    api = FakeAlloyDb()
    lane = adapter(api)
    artifact = await lane.create_isolated(PLAN, Reports())
    api.clusters[COPY]["state"] = "DELETING"
    reads = [0]
    original = api.get_cluster

    def vanishing(region: str, name: str) -> dict[str, Any] | None:
        if name == COPY:
            reads[0] += 1
            if reads[0] > 3:
                api.clusters.pop(COPY, None)
        return original(region, name)

    api.get_cluster = vanishing  # type: ignore[method-assign]
    reports = Reports()
    await lane.delete_isolated(PLAN, artifact, reports)
    assert not api.delete_force and COPY not in api.clusters
    assert "already being deleted" in reports.lines[0][0]


async def test_a_delete_refused_for_a_running_operation_is_sent_again() -> None:
    api = FakeAlloyDb()
    lane = adapter(api)
    artifact = await lane.create_isolated(PLAN, Reports())
    api.refuse_queue = 2
    await lane.delete_isolated(PLAN, artifact, Reports())
    assert api.delete_force == [True] and COPY not in api.clusters
    assert api.calls.count(f"list-instances:{COPY}") == 4  # create, delete, two retries


@pytest.mark.parametrize("child", [False, True])
async def test_a_new_uid_since_inspection_is_not_the_selected_copy(child):
    api = FakeAlloyDb()
    lane = adapter(api)
    artifact = await lane.create_isolated(PLAN, Reports())
    live = api.instances[(COPY, f"{COPY}-primary")] if child else api.clusters[COPY]
    live["uid"] = "replacement"
    with pytest.raises(SafeChangeLiveConfigurationError, match="no longer the owned one"):
        await lane.connect_isolated(PLAN, artifact)
    with pytest.raises(SafeChangeLiveConfigurationError, match="does not own"):
        await lane.delete_isolated(PLAN, artifact, Reports())
    assert not api.delete_force and not api.secret_reads


@pytest.mark.parametrize("refused", [error(409, "ABORTED", "unable to queue"), throttled("9")])
@pytest.mark.parametrize("change", ["cluster uid", "primary uid", "extra child", "owner"])
async def test_every_delete_retry_rechecks_both_live_resources(refused, change):
    path = f"/clusters/{COPY}"
    live = {**cluster(COPY, labels=OWN_LABELS), "etag": "initial"}
    primary = instance(COPY, labels=OWN_LABELS)
    reads = [("GET", path, ok(live)), ("GET", f"{path}/instances", ok({"instances": [primary]}))]
    now = {**live, "etag": "new"}
    children = [instance(COPY, labels=OWN_LABELS)]
    if change == "cluster uid":
        now["uid"] = "replacement"
    elif change == "primary uid":
        children[0]["uid"] = "replacement"
    elif change == "owner":
        children[0]["labels"]["owner"] = "different"
    else:
        children.append({"name": f"{HOME}{COPY}/instances/stranger"})
    api, transport, waits, _ = patient([
        *reads, *reads, ("DELETE", f"{path}?force=true&etag=initial", refused),
        ("GET", path, ok(now)), ("GET", f"{path}/instances", ok({"instances": children})),
    ], (60,))
    lane = AlloyDbSafeChangeAdapter(CONFIG, api=api, password=lambda: "", sleep=_sleep)
    artifact = await lane.inspect_artifact(PLAN)
    with pytest.raises(SafeChangeLiveConfigurationError, match="does not own"):
        await lane.delete_isolated(PLAN, artifact, Reports())
    assert not waits and not transport.script
    assert [verb for verb, *_ in transport.calls] == ["GET"] * 4 + ["DELETE", "GET", "GET"]


async def test_a_delete_that_fails_or_leaves_the_copy_listed_is_the_lanes_error() -> None:
    api = FakeAlloyDb()
    lane = adapter(api)
    artifact = await lane.create_isolated(PLAN, Reports())
    original = api.wait_operation

    def failing(service: str, operation: dict[str, Any], *, bound_seconds: float):
        if operation["kind"] == "delete":
            return "Failed", {"code": 13, "message": "internal"}
        return original(service, operation, bound_seconds=bound_seconds)

    api.wait_operation = failing  # type: ignore[method-assign]
    with pytest.raises(SafeChangeControlPlaneError, match=r"delete failed \(INTERNAL\)"):
        await lane.delete_isolated(PLAN, artifact, Reports())

    def lingering(service: str, operation: dict[str, Any], *, bound_seconds: float):
        if operation["kind"] == "delete":
            return "Succeeded", {}  # the operation says done; the cluster still lists
        return original(service, operation, bound_seconds=bound_seconds)

    api.wait_operation = lingering  # type: ignore[method-assign]
    config = AlloyDbSafeChangeConfig(**{**CONFIG.__dict__, "delete_bound_seconds": 3.0})
    lane = adapter(api, config=config)
    with pytest.raises(SafeChangeControlPlaneError, match="still listed the copy 3 s"):
        await lane.delete_isolated(PLAN, artifact, Reports())


async def test_abandon_issues_the_delete_and_returns_without_waiting() -> None:
    api = FakeAlloyDb()
    lane = adapter(api)
    await lane.create_isolated(PLAN, Reports())
    before = len(api.calls)
    await lane.abandon_isolated(PLAN)
    assert api.delete_force == [True]
    assert "wait:delete" not in api.calls[before:]
    # Absent, being deleted, or refused: nothing to do, nothing raised.
    api.clusters[COPY]["state"] = "DELETING"
    await lane.abandon_isolated(PLAN)
    api.clusters.pop(COPY)
    await lane.abandon_isolated(PLAN)
    assert api.delete_force == [True]
    api.clusters[COPY] = cluster(COPY, labels=OWN_LABELS)
    api.refuse_queue = 1
    await lane.abandon_isolated(PLAN)


# Words --------------------------------------------------------------------------------------------


async def test_a_control_plane_refusal_names_no_project_or_address() -> None:
    api = FakeAlloyDb()

    def forbidden(region: str, name: str) -> dict[str, Any] | None:
        raise GcpError(f"cluster {name} could not be read: PERMISSION_DENIED: the caller lacks "
                       "alloydb.clusters.get on projects/<project>", status=403,
                       code="PERMISSION_DENIED")

    api.get_cluster = forbidden  # type: ignore[method-assign]
    with pytest.raises(SafeChangeControlPlaneError) as caught:
        await adapter(api).preflight(PLAN)
    assert str(caught.value) == ("AlloyDB for PostgreSQL control plane refused a request "
                                 "(PERMISSION_DENIED)")
    assert PROJECT not in str(caught.value)


def test_the_config_comes_from_the_sealed_section_alone() -> None:
    from test_gcp_manifest import manifest as gcp_section

    from server.gcp_manifest import GcpManifest

    gcp = GcpManifest.model_validate(gcp_section(policy_labels={"cost-center": "demo"},
                                                 lease_date_label="removeafter"))
    config = config_from_manifest(gcp, "r3", database="anti_demo")
    assert (config.source_cluster, config.source_instance, config.password_secret) == (
        "r3-src", "r3-src-primary", "r3-src-admin-password")
    assert config.authorized_networks == ("192.0.2.10/32", "198.51.100.0/24", "203.0.113.0/24")
    assert (config.policy_labels, config.lease_date_label) == ((("cost-center", "demo"),),
                                                               "removeafter")
    assert (config.project_id, config.region, config.zone, config.database) == (
        PROJECT, REGION, "us-west1-b", "anti_demo")


# Through the real client --------------------------------------------------------------------------


@pytest.mark.parametrize("refused", [
    throttled(), error(401, "UNAUTHENTICATED", "expired"),
    error(503, "UNAVAILABLE", "unknown outcome"), TimeoutError(),
])
def test_cluster_delete_never_replays_on_the_transport(refused):
    api, transport, waits, _ = patient([("DELETE", f"/clusters/{COPY}?force=true", refused)], (60,))
    with pytest.raises(GcpError):
        api.delete_cluster(REGION, COPY, force=True)
    assert len(transport.calls) == 1 and not waits


async def test_the_restore_and_the_primary_go_to_alloydbs_own_urls_through_the_real_client():
    done = {"name": f"projects/{PROJECT}/locations/{REGION}/operations/op", "done": True,
            "response": {}}
    copy_primary = instance(COPY, public=COPY_PUBLIC_IP, labels=OWN_LABELS)
    script = [
        ("GET", f"/clusters/{SOURCE}/instances/{SOURCE}-primary", ok(instance(SOURCE))),
        ("GET", f"/clusters/{SOURCE}", ok(cluster(SOURCE))),
        ("POST", "/clusters:restore", ok(done)),
        ("POST", f"/clusters/{COPY}/instances?instanceId={COPY}-primary", ok(done)),
        ("GET", f"/clusters/{COPY}", ok(cluster(COPY, labels=OWN_LABELS))),
        ("GET", f"/clusters/{COPY}/instances", ok({"instances": [copy_primary]})),
    ]
    transport = ScriptedTransport(script)
    api = GcpClient(PROJECT, token_source=lambda: AccessToken("tok"), transport=transport,
                    sleep=lambda _: None)
    lane = AlloyDbSafeChangeAdapter(CONFIG, api=api, password=lambda: "pw", connector=Connector(),
                                    sleep=_sleep, now=lambda: NOW)
    artifact = await lane.create_isolated(PLAN, Reports())
    assert artifact.owner == "operator@example.com" and artifact.state == "READY"
    restore = next(call for call in transport.calls if call[1].endswith("clusters:restore"))
    assert restore[1] == f"{ALLOYDB}/projects/{PROJECT}/locations/{REGION}/clusters:restore"
    # AlloyDB's RestoreClusterRequest: the source under `continuousBackupSource` (run 4 of the
    # first live install was refused for naming it `pointInTime`).
    assert restore[2] == {
        "continuousBackupSource": {"cluster": f"{HOME}{SOURCE}",
                                   "pointInTime": "2026-11-09T20:06:52.175000Z"},
        "clusterId": COPY, "cluster": {"networkConfig": NETWORK, "labels": OWN_LABELS}}
    primary = next(call for call in transport.calls if "/instances?" in call[1])
    assert primary[1] == (f"{ALLOYDB}/{HOME}{COPY}/instances?instanceId={COPY}-primary")
    assert primary[2]["labels"] == OWN_LABELS
    assert transport.calls[-1] == ("GET", f"{ALLOYDB}/{HOME}{COPY}/instances", None)
    assert transport.script == []
