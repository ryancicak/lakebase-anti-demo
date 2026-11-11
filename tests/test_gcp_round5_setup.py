"""server/gcp_round5_setup.py: Round 5 on GCP installed, from runner requests to the seal."""

from __future__ import annotations

import base64
import gzip
import json
from types import SimpleNamespace
from typing import Any

import pytest
from test_gcp_api import ScriptedTransport, error, ok

from server.gcp_api import AccessToken, GcpClient, GcpError
from server.gcp_round5_pool import PoolSetupError
from server.gcp_round5_runner import Reply, RunnerInstallError, RunnerTarget
from server.gcp_round5_setup import (
    master_secret_id,
    network_sha256,
    prove_pool_off,
    public_key,
    publish_resident_logins,
    published_password,
    round5_stale,
    setup_request,
)

PROJECT = "example-project"
TARGET = RunnerTarget(
    vm_name="lad-test-r5-runner-1", zone="us-west1-b", lane_id="competitor",
    queue_address=f"pubsub://{PROJECT}/lad-test-r5-runner-1-pull",
    control_secret="arn:aws:secretsmanager:us-west1:000000000000:secret:lad-test-r5-runner-1-control",
    control_secret_id="lad-test-r5-runner-1-control", project=PROJECT)


class Channel:
    """The runner's watcher, answering one harness request with the lines it is given."""

    def __init__(self, stdout: str, status: int = 0) -> None:
        self.stdout, self.status = stdout, status
        self.requests: list[tuple[str, str, dict[str, Any]]] = []

    def request(self, vm: str, kind: str, payload: str, *, bound_seconds: float) -> Reply:
        decoded = json.loads(gzip.decompress(base64.b64decode(payload)))
        self.requests.append((vm, kind, decoded))
        return Reply(request_id="harness-1", status=self.status,
                     stdout=self.stdout.replace("@NONCE@", decoded["nonce"]), stderr="")


def test_a_setup_request_is_settled_exactly_or_refused_by_name() -> None:
    answer = {"protocol": "connection-spike-setup-v1", "action": "public_key", "nonce": "@NONCE@",
              "status": "verified", "public_key": base64.b64encode(b"k" * 32).decode(),
              "public_key_sha256": __import__("hashlib").sha256(b"k" * 32).hexdigest()}
    good = Channel("SETUP_RESULT:" + json.dumps(answer).replace('"@NONCE@"', '"@NONCE@"')
                   + "\nSETUP_SETTLED:@NONCE@\n")
    key, digest = public_key(good, TARGET)  # type: ignore[arg-type]
    assert base64.b64decode(key) == b"k" * 32 and len(digest) == 64
    (vm, kind, payload), = good.requests
    assert (vm, kind, payload["action"]) == (TARGET.vm_name, "harness", "public_key")
    refused = Channel("RUNNER_ERROR:request_invalid\n", status=65)
    with pytest.raises(RunnerInstallError, match="refused with request_invalid"):
        setup_request(refused, TARGET, {"protocol": "connection-spike-setup-v1",  # type: ignore[arg-type]
                                        "action": "public_key", "nonce": "n"})
    unsettled = Channel("SETUP_RESULT:" + json.dumps(answer) + "\n")
    with pytest.raises(RunnerInstallError, match="no exact settled"):
        public_key(unsettled, TARGET)  # type: ignore[arg-type]
    other = Channel("SETUP_RESULT:" + json.dumps({**answer, "action": "prepare_lakebase"})
                    + "\nSETUP_SETTLED:@NONCE@\n")
    with pytest.raises(RunnerInstallError, match="did not match"):
        public_key(other, TARGET)  # type: ignore[arg-type]


def test_the_master_secret_is_terraforms_and_the_seals_key_name_is_the_fallback() -> None:
    manifest = SimpleNamespace(gcp=SimpleNamespace(clusters={"r5": SimpleNamespace(
        password_secret="alloydb-postgres-admin-password")}))
    outputs = {"secrets": {"alloydb_password": {"secret_id": "lad-test-alloydb-password"}}}
    assert master_secret_id(manifest, outputs) == "lad-test-alloydb-password"  # type: ignore[arg-type]
    assert master_secret_id(manifest, {}) == "alloydb-postgres-admin-password"  # type: ignore[arg-type]
    with pytest.raises(RunnerInstallError, match="password secret"):
        master_secret_id(SimpleNamespace(gcp=SimpleNamespace(clusters={})), {})  # type: ignore[arg-type]


def test_the_network_digest_covers_the_egress_address_and_the_vms() -> None:
    outputs = {"round5_runner_egress_ip": "203.0.113.7",
               "round5_runners": {"runner-0": {"id": "a"}, "runner-1": {"id": "b"}}}
    assert network_sha256(outputs) == network_sha256(dict(reversed(list(outputs.items()))))
    assert network_sha256(outputs) != network_sha256({**outputs, "round5_runner_egress_ip": "x"})


def test_a_published_password_is_reused_only_for_its_own_role() -> None:
    # Put together from its parts, as the Azure edition's install test builds its own.
    digest, quoted = "abc", "p%40ss"
    dsn = f"postgresql://anti_demo_r5_lakebase_{digest}:{quoted}@host/db?sslmode=verify-full"
    assert published_password(dsn, "anti_demo_r5_lakebase_abc") == "p@ss"
    assert published_password(dsn, "anti_demo_r5_competitor_abc") is None
    assert published_password(None, "x") is None and published_password("http://x", "x") is None


def test_stale_means_no_seal_or_other_runner_files() -> None:
    from server.connection_spike_live import runner_harness_sha256
    from server.gcp_round5_runner import gcp_runner_sha256

    assert round5_stale(SimpleNamespace(round5_gcp=None))  # type: ignore[arg-type]
    current = SimpleNamespace(runner_harness_sha256=runner_harness_sha256(),
                              gcp_runner_sha256=gcp_runner_sha256())
    assert not round5_stale(SimpleNamespace(round5_gcp=current))  # type: ignore[arg-type]
    assert round5_stale(SimpleNamespace(round5_gcp=SimpleNamespace(  # type: ignore[arg-type]
        runner_harness_sha256=runner_harness_sha256(), gcp_runner_sha256="0" * 64)))


class Api:
    def __init__(self) -> None:
        self.versions: dict[str, list[str]] = {}

    def access_secret(self, secret: str, version: str = "latest") -> str:
        held = self.versions.get(secret)
        if not held:
            raise GcpError("no version", status=404)
        return held[-1]

    def add_secret_version(self, secret: str, data: str) -> str:
        self.versions.setdefault(secret, []).append(data)
        return f"{secret}/versions/{len(self.versions[secret])}"


class Store:
    def __init__(self) -> None:
        self.rotations: list[tuple[str, str, str]] = []

    async def _run(self, work: Any) -> None:
        await work(self)


async def test_resident_logins_are_published_once_and_reused_by_role(
        monkeypatch: pytest.MonkeyPatch) -> None:
    from server import gcp_round5_setup, lifecycle

    rotated: list[tuple[str, str]] = []

    async def rotate(cursor: Any, *, database: str, role: str, password: str, lane_id: str) -> None:
        rotated.append((lane_id, role))

    async def retire(cursor: Any, *, database: str, role: str) -> None:
        rotated.append(("retired", role))

    def dsn(*, host: str, database: str, role: str, password: str, trust_bundle_path: str) -> str:
        return f"postgresql://{role}:{password}@{host}/{database}"

    monkeypatch.setattr(lifecycle, "_rotate_round5_resident_login", rotate)
    monkeypatch.setattr(lifecycle, "_retire_round5_shared_resident_login", retire)
    monkeypatch.setattr(lifecycle, "_round5_resident_dsn", dsn)
    manifest = SimpleNamespace(
        installation_id="gcp-20260101-0000-0000", run_id="gcp-20260101-0000-0000",
        databricks=SimpleNamespace(database="anti_demo"),
        require_gcp_round5_resources=lambda: SimpleNamespace(
            lakebase_control_secret="lad-test-r5-runner-0-control",
            competitor_control_secret="lad-test-r5-runner-1-control"))
    api, store = Api(), Store()
    await publish_resident_logins(manifest, store, "lakebase.test", api)  # type: ignore[arg-type]
    assert [lane for lane, _ in rotated] == ["lakebase", "competitor", "retired"]
    first = {name: versions[-1] for name, versions in api.versions.items()}
    assert set(first) == {"lad-test-r5-runner-0-control", "lad-test-r5-runner-1-control"}
    # A second publish re-applies the passwords the agents already hold: no new version.
    await publish_resident_logins(manifest, store, "lakebase.test", api)  # type: ignore[arg-type]
    assert {name: versions[-1] for name, versions in api.versions.items()} == first
    assert all(len(versions) == 1 for versions in api.versions.values())
    assert gcp_round5_setup.SETUP_PROTOCOL == "connection-spike-setup-v1"


def test_terraforms_output_envelopes_are_unwrapped_once_and_bare_values_pass_through(
        monkeypatch: pytest.MonkeyPatch) -> None:
    # Run 8 of the first install (2026-11-10): `terraform output -json` wraps every output in
    # {"value", "type", "sensitive"}; read as values, two running runners looked like none.
    from server import gcp_round5_setup
    from server.gcp_round5_setup import install_round5, plain_outputs

    runners = {"runner-0": {"id": "a", "machine_type": "c3-highcpu-8"}, "runner-1": {"id": "b"}}
    enveloped = {"round5_runners": {"value": runners, "type": ["object", {}], "sensitive": False},
                 "round5_runner_egress_ip": {"value": "203.0.113.9", "type": "string"},
                 "bucket": {"name": "example-anti-demo-bucket"}}
    plain = plain_outputs(enveloped)
    assert plain["round5_runners"] == runners and plain["round5_runner_egress_ip"] == "203.0.113.9"
    assert plain["bucket"] == {"name": "example-anti-demo-bucket"}  # a bare value passes through
    assert plain_outputs(plain) == plain

    monkeypatch.setattr(gcp_round5_setup, "round5_stale", lambda _manifest: False)
    steps: list[str] = []
    monkeypatch.setattr(gcp_round5_setup.lifecycle, "ensure_coordination",
                        lambda manifest: steps.append("coordination") or manifest)
    monkeypatch.setattr(gcp_round5_setup, "ensure_lakebase_size",
                        lambda manifest, echo: steps.append("lakebase size"))
    monkeypatch.setattr(gcp_round5_setup, "ensure_app_wake_login",
                        lambda manifest, echo: steps.append("wake login"))
    lines: list[str] = []
    manifest = SimpleNamespace(round5_gcp=object())
    setup = SimpleNamespace()
    assert install_round5(setup, manifest, enveloped, echo=lines.append) is manifest  # type: ignore[arg-type]
    assert lines == ["R5    Round 5 is sealed and its runners are current"]
    # A current seal still passes through the logins: the runners' control DSNs, the r5 Lakebase
    # endpoint's fixed size, then the App's own Lakebase login for the arm's wake.
    assert steps == ["coordination", "lakebase size", "wake login"]
    with pytest.raises(Exception, match="two runner VMs"):
        install_round5(setup, manifest, {"round5_runners": {"value": {}}},  # type: ignore[arg-type]
                       echo=lines.append)


def test_the_setup_makes_the_apps_own_lakebase_login_on_the_r5_branch_for_the_arms_wake(
        monkeypatch: pytest.MonkeyPatch) -> None:
    # The arm wakes the r5 endpoint as the App (gcp_round5_pool.LakebaseWake, FINDINGS 54), and
    # Lakebase admits an OAuth identity only through a role on the branch; the App had none there.
    from server import lifecycle
    from server.gcp_round5_setup import ensure_app_wake_login

    made: list[tuple[str, tuple[str, ...], float]] = []

    def ensure_roles(manifest: Any, client_id: str, branches: tuple[str, ...], *,
                     timeout: float) -> None:
        made.append((client_id, branches, timeout))

    monkeypatch.setattr(lifecycle, "_ensure_lakebase_app_roles", ensure_roles)
    manifest = SimpleNamespace(
        round_environments=object(),
        round4=SimpleNamespace(app_service_principal_client_id="lad-test-app-client"),
        round_lakebase=lambda number: SimpleNamespace(
            project_id="anti-demo-test-r5",
            endpoint_name="projects/anti-demo-test-r5/branches/production/endpoints/primary"))
    lines: list[str] = []
    ensure_app_wake_login(manifest, lines.append)  # type: ignore[arg-type]
    assert made == [("lad-test-app-client", ("projects/anti-demo-test-r5/branches/production",),
                     600.0)]
    assert lines == ["R5    the App's own Lakebase login on the r5 branch, for the arm's wake"]
    with pytest.raises(RunnerInstallError, match="identity is not sealed yet"):
        ensure_app_wake_login(SimpleNamespace(round4=None), lines.append)  # type: ignore[arg-type]


R5_ENDPOINT = "projects/anti-demo-test-r5/branches/production/endpoints/primary"


def _r5_manifest(**fields: Any) -> SimpleNamespace:
    """A sealed installation's r5 Lakebase binding, read by `lifecycle._round_lakebase_binding`."""

    asked: list[Any] = []

    def round_lakebase(round_id: Any) -> SimpleNamespace:
        asked.append(round_id)
        return SimpleNamespace(project_id="anti-demo-test-r5", endpoint_name=R5_ENDPOINT)

    return SimpleNamespace(databricks=SimpleNamespace(profile="anti-demo-gcp-test"),
                           round_environments=object(), round_lakebase=round_lakebase,
                           asked=asked, **fields)


@pytest.mark.parametrize("stale", [False, True], ids=["sealed", "runners-reinstalled"])
@pytest.mark.parametrize(("minimum", "maximum"), [(0.5, 2.0), (2.0, 2.0)],
                         ids=["lakebase-range", "fixed"])
def test_every_rerun_reads_the_r5_lakebase_endpoints_size_once_and_fixes_it_only_if_needed(
        monkeypatch: pytest.MonkeyPatch, tmp_path: Any, stale: bool, minimum: float,
        maximum: float) -> None:
    # FINDINGS 69: an installation sealed before Round 5's Lakebase endpoint was fixed at 2 CU reads
    # 0.5 to 2 CU. Its next installer run sets 2 to 2 and says so, whether it keeps the runners or
    # reinstalls them; the run after that reads 2 to 2 and changes nothing, silently.
    from server import gcp_lifecycle, gcp_round5_setup, lifecycle
    from server.gcp_round5_setup import install_round5

    steps: list[str] = []
    configured: list[dict[str, Any]] = []

    def endpoint_capacity(profile: str, endpoint_name: str) -> tuple[float, float]:
        steps.append(f"read {profile} {endpoint_name}")
        return maximum, minimum

    monkeypatch.setattr(lifecycle, "_endpoint_capacity", endpoint_capacity)
    monkeypatch.setattr(lifecycle, "_configure_lakebase",
                        lambda manifest, **kwargs: configured.append(kwargs))
    monkeypatch.setattr(lifecycle, "ensure_coordination",
                        lambda manifest: steps.append("coordination") or manifest)
    monkeypatch.setattr(gcp_round5_setup, "ensure_app_wake_login",
                        lambda manifest, echo: steps.append("wake login"))
    monkeypatch.setattr(gcp_round5_setup, "round5_stale", lambda _manifest: stale)
    monkeypatch.setattr(gcp_lifecycle, "gcp_client", lambda inputs: "api")
    monkeypatch.setattr(gcp_round5_setup, "RunnerChannel", lambda api, *, zone: "channel")
    monkeypatch.setattr(gcp_round5_setup, "ensure_round5", lambda manifest, **kwargs: "sealed")
    monkeypatch.setattr(gcp_round5_setup, "save_manifest", lambda manifest, path: path)
    (tmp_path / "admin-password").write_text("Sw0rdfish-Aa1\n", encoding="utf-8")
    setup = SimpleNamespace(inputs=object(), generation=SimpleNamespace(
        admin_password=tmp_path / "admin-password", manifest=tmp_path / "manifest.json"))
    manifest = _r5_manifest(round5_gcp=None, gcp=SimpleNamespace(zone="us-west1-b"))
    lines: list[str] = []

    install_round5(setup, manifest, {"round5_runners": {"runner-0": {"id": "a"},  # type: ignore[arg-type]
                                                        "runner-1": {"id": "b"}}},
                   echo=lines.append)

    # One read on every run, after the control logins and before the App's own wake login.
    assert steps == ["coordination", f"read anti-demo-gcp-test {R5_ENDPOINT}", "wake login"]
    assert manifest.asked and set(manifest.asked) == {5}
    kept = ("SEAL  Round 5: both runners set up, the managed pool proved off" if stale
            else "R5    Round 5 is sealed and its runners are current")
    if minimum == maximum:
        assert configured == [] and lines == [kept]
    else:
        assert configured == [{"project_id": "anti-demo-test-r5", "endpoint_name": R5_ENDPOINT,
                               "max_cu": 2.0, "min_cu": 2.0}]
        assert lines == [kept, "R5    Round 5's Lakebase endpoint fixed at 2 CU while awake "
                               "(it read 0.5 to 2 CU)"]


@pytest.mark.parametrize(("minimum", "maximum", "read"), [
    (None, None, "its limits were not reported"),
    (2.0, None, "its limits were not reported"),
    (2.0, 4.0, "it read 2 to 4 CU"),
    (1.0, 1.0, "it read 1 to 1 CU"),
], ids=["unreported", "ceiling-unreported", "another-ceiling", "another-fixed-size"])
def test_any_size_but_the_fixed_one_is_set_again_and_named_as_read(
        monkeypatch: pytest.MonkeyPatch, minimum: float | None, maximum: float | None,
        read: str) -> None:
    # The card says "2 CU, fixed", so the check holds both limits to it, not the floor alone: a
    # reading with no limits, or with another ceiling or size, is set again and named as read.
    from server import lifecycle
    from server.gcp_round5_setup import LAKEBASE_SIZE_LINE, ensure_lakebase_size

    reads: list[tuple[str, str]] = []
    configured: list[tuple[Any, dict[str, Any]]] = []
    monkeypatch.setattr(lifecycle, "_endpoint_capacity",
                        lambda profile, name: reads.append((profile, name)) or (maximum, minimum))
    monkeypatch.setattr(lifecycle, "_configure_lakebase",
                        lambda manifest, **kwargs: configured.append((manifest, kwargs)))
    manifest = _r5_manifest()
    lines: list[str] = []

    ensure_lakebase_size(manifest, lines.append)  # type: ignore[arg-type]

    assert reads == [("anti-demo-gcp-test", R5_ENDPOINT)]
    assert configured == [(manifest, {"project_id": "anti-demo-test-r5",
                                      "endpoint_name": R5_ENDPOINT, "max_cu": 2.0,
                                      "min_cu": 2.0})]
    assert lines == [f"R5    {LAKEBASE_SIZE_LINE} ({read})"]
    assert LAKEBASE_SIZE_LINE == "Round 5's Lakebase endpoint fixed at 2 CU while awake"


def test_round_five_seeds_the_installations_database_on_r5_before_anything_connects(
        monkeypatch: pytest.MonkeyPatch) -> None:
    # Run 10 of the first install (2026-11-10): the harness connected to a database that did not
    # exist on r5 and could only say baseline_role_setup_failed. r5 is seeded like r2, r3, r4, r6.
    import asyncio

    from server import gcp_lifecycle, lifecycle
    from server.gcp_round5_setup import seed_r5_cluster

    calls: list[tuple[str, Any]] = []

    async def ensure_database(manifest: Any, key: str, password: str) -> None:
        calls.append(("database", (key, password)))

    def material(manifest: Any, key: str, password: str, *, database: str) -> Any:
        calls.append(("material", (key, database)))
        return SimpleNamespace(key=key, database=database)

    async def apply_schema(material_: Any) -> str:
        calls.append(("schema", (material_.key, material_.database)))
        return "170011"

    monkeypatch.setattr(gcp_lifecycle, "_ensure_alloydb_database", ensure_database)
    monkeypatch.setattr(gcp_lifecycle, "alloydb_material", material)
    monkeypatch.setattr(lifecycle, "_apply_schema", apply_schema)
    manifest = SimpleNamespace(databricks=SimpleNamespace(database="anti_demo"))
    asyncio.run(seed_r5_cluster(manifest, "Sw0rdfish-Aa1"))  # type: ignore[arg-type]
    assert calls == [("database", ("r5", "Sw0rdfish-Aa1")), ("material", ("r5", "anti_demo")),
                     ("schema", ("r5", "anti_demo"))]


def test_an_empty_control_secret_reads_as_nothing_published_and_a_refusal_still_raises() -> None:
    # Run 11 of the first install (2026-11-10): Terraform makes the control secrets with no version;
    # access_secret raised "has no version latest" without an HTTP status and the publish stopped.
    from server.gcp_api import GcpError
    from server.gcp_round5_setup import _current_secret

    class Empty:
        def access_secret(self, secret_id: str, version: str = "latest") -> str:
            raise GcpError(f"secret {secret_id} has no version {version}")

    class Gone:
        def access_secret(self, secret_id: str, version: str = "latest") -> str:
            raise GcpError("NOT_FOUND", status=404)

    class Refused:
        def access_secret(self, secret_id: str, version: str = "latest") -> str:
            raise GcpError("PERMISSION_DENIED", status=403)

    class Published:
        def access_secret(self, secret_id: str, version: str = "latest") -> str:
            return "postgresql://control"

    assert _current_secret(Empty(), "example-control") is None  # type: ignore[arg-type]
    assert _current_secret(Gone(), "example-control") is None  # type: ignore[arg-type]
    assert _current_secret(Published(), "example-control") == "postgresql://control"  # type: ignore[arg-type]
    with pytest.raises(GcpError, match="PERMISSION_DENIED"):
        _current_secret(Refused(), "example-control")  # type: ignore[arg-type]


class GateChannel:
    """The competitor runner's watcher, answering the pool gate as it does with the pool off."""

    def __init__(self) -> None:
        self.kinds: list[str] = []

    def request(self, vm: str, kind: str, payload: str, *, bound_seconds: float) -> Reply:
        self.kinds.append(kind)
        return Reply(request_id="gate-1", status=0, stdout=json.dumps(
            {"committed": False, "refused": True, "error": "OperationalError"}), stderr="")


@pytest.mark.parametrize("refused", [False, True], ids=["accepted", "refused"])
def test_the_pool_off_step_has_alloydb_validate_the_bells_switch_and_stops_on_a_refusal(
        refused: bool) -> None:
    # FINDINGS 60: no install step ever sent the bell's switch, so the request AlloyDB refuses
    # reached the first live bouts. The pool-off step now has AlloyDB validate it (validateOnly),
    # and a refusal stops the install, with the API's message, before the seal is made.
    instance = "/instances/lad-test-r5-primary"
    validation = (error(400, "INVALID_ARGUMENT", 'MCP flag with name "max_client_conn" does not '
                                                 "exist") if refused
                  else ok({"name": "", "metadata": {}, "done": True}))
    transport = ScriptedTransport([
        ("GET", instance, ok({"connectionPoolConfig": {"enabled": False}})),
        ("PATCH", f"{instance}?updateMask=connectionPoolConfig&validateOnly=true", validation),
    ])
    api = GcpClient(PROJECT, token_source=lambda: AccessToken("tok"), transport=transport,
                    sleep=lambda _: None)
    channel = GateChannel()
    manifest = SimpleNamespace(
        gcp=SimpleNamespace(region="us-west1", project_id=PROJECT, clusters={"r5": SimpleNamespace(
            cluster="lad-test-r5", instance="lad-test-r5-primary", private_ip="10.20.0.5",
            admin_login="postgres")}),
        databricks=SimpleNamespace(database="anti_demo"))
    lines: list[str] = []

    def step() -> None:
        prove_pool_off(api, channel, manifest,  # type: ignore[arg-type]
                       competitor_runner_vm=TARGET.vm_name, secret="lad-test-alloydb-password",
                       report=lines.append)

    if refused:
        with pytest.raises(PoolSetupError, match="AlloyDB refused the managed pool switch the "
                                                 'bell sends: .*MCP flag with name '
                                                 '"max_client_conn" does not exist'):
            step()
    else:
        step()
    # The pool proved off (its state, then the gate refusing on 6432), then the bell's own
    # switch, validated and never sent.
    assert channel.kinds == ["gate"]
    assert lines == ["Round 5: the bell's managed pool switch, validated by AlloyDB without "
                     "running it"]
    assert [(method, url.rsplit(instance, 1)[-1]) for method, url, _ in transport.calls] == [
        ("GET", ""), ("PATCH", "?updateMask=connectionPoolConfig&validateOnly=true")]
    assert transport.calls[-1][2] == {"connectionPoolConfig": {"enabled": True, "flags": {
        "max_client_connections": "10100", "pool_mode": "transaction"}}}
