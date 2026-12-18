"""The Azure installer's post-READY stages against fakes: what each makes, and in what order.

Unity Catalog's objects, a lane's proof run, and the App's secrets and resources. Nothing here
reaches Azure or Databricks; the live install is the release bar's.
"""

from __future__ import annotations

import base64
import shutil
import subprocess
from pathlib import Path
from types import SimpleNamespace
from typing import Any

import pytest
from test_manifest_v8 import azure_manifest

from server import lifecycle
from server.azure_arm import Response as ArmResponse
from server.azure_deploy import (
    ADMIN_PASSWORD_SECRET,
    MANIFEST_SECRET,
    bind_resources,
    publish_secrets,
    secret_scope_name,
)
from server.azure_lanes_setup import AzureLaneSetupError, make_source_readable, prove
from server.azure_lifecycle import ensure_unity_catalog, uc_names
from server.azure_runtime import ROUND4_SOURCE_PROPERTIES

REPO = Path(__file__).resolve().parents[1]
GROUP = "/subscriptions/00000000-1111-2222-3333-444444444444/resourceGroups/rg-test/providers/"
OUTPUTS = {
    "access_connector": {"value": {"id": f"{GROUP}Microsoft.Databricks/accessConnectors/ac-uc"}},
    "app_access_connector": {
        "value": {"id": f"{GROUP}Microsoft.Databricks/accessConnectors/ac-app"}},
}


class NotFound(Exception):
    """What the SDK raises for an absent object, by name."""


class Collection:
    def __init__(self, calls: list[tuple[Any, ...]], kind: str) -> None:
        self.calls, self.kind, self.items = calls, kind, set()

    def get(self, name: str) -> Any:
        if name not in self.items:
            raise NotFound(f"{self.kind} {name} does not exist")
        return {"name": name}

    def get_credential(self, name: str) -> Any:
        return self.get(name)

    def create(self, name: str, *args: Any, **kwargs: Any) -> Any:
        self.calls.append((self.kind, name, args, kwargs))
        self.items.add(name)
        return {"name": name}

    def create_credential(self, *, name: str, **kwargs: Any) -> Any:
        return self.create(name, **kwargs)


class Workspace:
    def __init__(self) -> None:
        self.calls: list[tuple[Any, ...]] = []
        self.storage_credentials = Collection(self.calls, "storage_credential")
        self.external_locations = Collection(self.calls, "external_location")
        self.catalogs = Collection(self.calls, "catalog")
        self.credentials = Collection(self.calls, "credential")


def test_unity_catalog_is_made_on_the_installations_own_adls_and_sealed() -> None:
    manifest = azure_manifest()
    workspace = Workspace()
    ensure_unity_catalog(manifest, OUTPUTS, workspace)
    kinds = [call[0] for call in workspace.calls]
    # The credential first, every container's location on it, the catalog, then the App's own.
    assert kinds == ["storage_credential", *["external_location"] * 4, "catalog", "credential"]
    account = manifest.azure.storage_account
    urls = {call[2][0] for call in workspace.calls if call[0] == "external_location"}
    assert urls == {f"abfss://{container}@{account}.dfs.core.windows.net/"
                    for container in ("r4source", "r6history", "change-feed", "uc-managed")}
    catalog = next(call for call in workspace.calls if call[0] == "catalog")
    assert catalog[3]["storage_root"] == f"abfss://uc-managed@{account}.dfs.core.windows.net/catalog"
    app = next(call for call in workspace.calls if call[0] == "credential")
    assert app[3]["azure_managed_identity"].access_connector_id.endswith("/ac-app")
    sealed = manifest.azure.unity_catalog
    names = uc_names(manifest)
    assert sealed is not None and sealed.catalog == names["catalog"]
    assert sealed.app_service_credential == names["app_service_credential"]
    assert sealed.external_locations["r4source"] == names["r4_source"]


def test_unity_catalog_objects_already_there_are_kept() -> None:
    manifest = azure_manifest()
    workspace = Workspace()
    ensure_unity_catalog(manifest, OUTPUTS, workspace)
    made = len(workspace.calls)
    ensure_unity_catalog(manifest, OUTPUTS, workspace)
    assert len(workspace.calls) == made


class Job:
    def __init__(self, states: list[str], message: str = "") -> None:
        self.states, self.parked, self.message = list(states), 0, message

    def start(self, parameters: Any) -> str:
        self.parameters = parameters
        return "run-1"

    def run(self, run_id: str) -> Any:
        state = self.states.pop(0) if len(self.states) > 1 else self.states[0]
        return type("Run", (), {"state": state, "message": self.message})()

    def park(self) -> None:
        self.parked += 1


def test_a_proof_run_is_waited_to_its_end() -> None:
    job = Job(["Queued", "InProgress", "Succeeded"])
    assert prove(job, {"version": 3}, "Round 4", sleep=lambda _: None) == "run-1"  # type: ignore[arg-type]
    assert job.parameters == {"version": 3}


@pytest.mark.parametrize("state", ["Failed", "Cancelled"])
def test_a_proof_run_that_did_not_succeed_seals_nothing(state: str) -> None:
    with pytest.raises(AzureLaneSetupError, match=f"ended {state}"):
        prove(Job([state]), None, "Round 6", sleep=lambda _: None)  # type: ignore[arg-type]


def test_a_failed_proof_run_names_data_factorys_reason() -> None:
    # The 2026-10-19 install's first Round 4 run, as Data Factory reported it.
    reason = ("Operation on target move failed: Unable to read table because it requires reader "
              "table feature(s) that are unsupported by this version of Delta Lake 2.4")
    with pytest.raises(AzureLaneSetupError) as caught:
        prove(Job(["Failed"], reason), None, "Round 4", sleep=lambda _: None)  # type: ignore[arg-type]
    assert str(caught.value) == f"Round 4's proof run run-1 ended Failed: {reason}"


def test_a_proof_run_past_its_bound_is_parked() -> None:
    moments = iter([0.0, 0.0, 10_000.0])
    job = Job(["InProgress"])
    with pytest.raises(AzureLaneSetupError, match="still InProgress"):
        prove(job, None, "Round 6", sleep=lambda _: None,  # type: ignore[arg-type]
              clock=lambda: next(moments))
    assert job.parked == 1


class Postgres:
    """The Azure servers as psycopg reaches them, and each connection's options.

    A connection is this object itself. Its cursor answers the reads a lane's setup makes: no role
    exists yet, a new role holds no attribute, and the ledger holds the proof run's row at `head`.
    """

    def __init__(self, head: int) -> None:
        self.head = head
        self.opened: list[dict[str, Any]] = []
        self.description: Any = None
        self._rows: list[tuple[Any, ...]] = []

    async def connect(self, **options: Any) -> Any:
        self.opened.append(options)
        return self

    async def __aenter__(self) -> Any:
        return self

    async def __aexit__(self, *_exc: Any) -> None:
        return None

    def cursor(self) -> Any:
        return self

    async def execute(self, statement: Any, parameters: Any = None) -> None:
        text = str(statement)
        self.description = ("column",) if "SELECT" in text else None
        self._rows = ([(False,) * 5] if "SELECT rolsuper" in text
                      else [(self.head,)] if "SELECT delta_commit_version" in text else [])

    async def fetchone(self) -> Any:
        return self._rows[0] if self._rows else None

    async def fetchall(self) -> list[tuple[Any, ...]]:
        return list(self._rows)


class FactoryArm:
    """The factory as a lane's setup writes it: every object it puts is accepted."""

    def factory_path(self, factory: str) -> str:
        return f"{GROUP}Microsoft.DataFactory/factories/{factory}"

    def request(self, method: str, url: str, body: Any = None, **_: Any) -> ArmResponse:
        assert method == "PUT", f"a lane's setup asked the factory to {method} {url}"
        return ArmResponse(200, {}, {})


def test_the_lanes_connect_with_the_generations_password_when_the_env_file_names_the_app(
    monkeypatch, tmp_path
) -> None:
    # The fresh install of 2026-11-12 stopped 45 minutes in, at "CREATE/VERIFY Round 4's writer
    # role": its env file named the App, bootstrap.sh exported DATABRICKS_APP_NAME to the
    # installer, and the installer took itself for the App, whose password is a binding no laptop
    # has. Both lanes are set up here as `AzureSetup._rounds` sets them up, Round 4's then Round
    # 6's, with only the network and the factory's run faked.
    import psycopg
    from test_azure_runtime import sealed
    from test_manifest import _v7_round6

    from server import azure_lanes_setup, azure_runtime
    from server.azure_lanes_setup import ensure_round4_lane, ensure_round6_lane
    from server.azure_lifecycle import Generation

    # The password the installer makes is the very file the runtime reads.
    assert azure_runtime.ADMIN_PASSWORD_FILE == Generation().admin_password
    generation = Generation(tmp_path / ".anti-demo-azure")
    generation.ensure()
    generation.admin_password.write_text("generation-password\n", encoding="utf-8")
    monkeypatch.setattr(azure_runtime, "ADMIN_PASSWORD_FILE", generation.admin_password)
    monkeypatch.setenv("DATABRICKS_APP_NAME", "lakebase-anti-demo")
    postgres = Postgres(head=7)
    monkeypatch.setattr(psycopg.AsyncConnection, "connect", staticmethod(postgres.connect))

    def warehouse(profile: str, warehouse_id: str, statement: str) -> list[dict[str, str]]:
        # Round 4's source is readable already, at version 7; Round 6's history holds the
        # baseline order once.
        if statement.startswith("DESCRIBE HISTORY"):
            return [{"version": "7"}]
        return [{"n": "1"}] if "count(*)" in statement else []

    monkeypatch.setattr(lifecycle, "_sql_statement", warehouse)
    monkeypatch.setattr(lifecycle, "_sql_rows", lambda rows: rows)
    monkeypatch.setattr(azure_lanes_setup, "AdfDataFlowJob", lambda *_args: Job(["Succeeded"]))
    manifest = sealed(round6=_v7_round6(azure_manifest().round_lakebase(6)))
    folder = "catalog/__unitystorage/tables/source"
    source = SimpleNamespace(table_id="table-uid-example", storage_location=(
        f"abfss://r4source@{manifest.azure.storage_account}.dfs.core.windows.net/{folder}"))
    workspace = SimpleNamespace(tables=SimpleNamespace(get=lambda _name: source))
    arm = FactoryArm()
    lane = {"runtime": "ir-test", "factory": "adf-test", "warehouse_id": "warehouse"}

    round4 = ensure_round4_lane(manifest, arm, workspace,  # type: ignore[arg-type]
                                writer_password="writer-password", **lane)
    round6 = ensure_round6_lane(manifest, arm,  # type: ignore[arg-type]
                                reader_password="reader-password", **lane)

    r4, r6 = manifest.azure.servers["r4"].host, manifest.azure.servers["r6"].host
    assert [(options["host"], options["user"], options["password"])
            for options in postgres.opened] == [
        (r4, "antidemo_admin", "generation-password"),  # the writer role, ledger and staging
        (r4, "antidemo_admin", "generation-password"),  # the proof run's row in the ledger
        (r6, "antidemo_admin", "generation-password"),  # Round 6's source and its reader
    ]
    # Still verified against the pinned roots, as every Azure connection is.
    assert {options["sslmode"] for options in postgres.opened} == {"verify-full"}
    assert (round4.pipeline, round4.folder, round6.pipeline) == (
        "r4_pipeline", folder, "r6_pipeline")


class Secrets:
    def __init__(self) -> None:
        self.scopes: list[str] = []
        self.put: dict[tuple[str, str], str] = {}

    def list_scopes(self) -> list[Any]:
        return [type("Scope", (), {"name": name})() for name in self.scopes]

    def create_scope(self, scope: str) -> None:
        self.scopes.append(scope)

    def put_secret(self, scope: str, key: str, *, string_value: str) -> None:
        self.put[(scope, key)] = string_value


def test_the_secrets_are_the_manifest_and_the_password_and_the_app_reads_them_alone() -> None:
    manifest = azure_manifest()
    secrets = Secrets()
    updates: list[Any] = []
    apps = type("Apps", (), {"update": lambda _self, name, app: updates.append((name, app))})()
    workspace = type("Workspace", (), {"secrets": secrets, "apps": apps})()
    scope = secret_scope_name("lakebase-anti-demo", manifest.run_id)
    publish_secrets(workspace, scope, manifest, "pw")
    assert secrets.scopes == [scope]
    assert set(secrets.put) == {(scope, MANIFEST_SECRET), (scope, ADMIN_PASSWORD_SECRET)}
    assert '"cloud":"azure"' in secrets.put[(scope, MANIFEST_SECRET)]
    bind_resources(workspace, "lakebase-anti-demo", scope)
    (name, app), = updates
    assert name == "lakebase-anti-demo"
    assert sorted(resource.name for resource in app.resources) == sorted(
        [MANIFEST_SECRET, ADMIN_PASSWORD_SECRET])
    assert {resource.secret.permission.value for resource in app.resources} == {"READ"}


@pytest.mark.parametrize("arrived", [True, False])
def test_the_deploy_syncs_the_built_frontend_and_asks_the_workspace_it_arrived(
    monkeypatch, tmp_path, arrived: bool
) -> None:
    from server import azure_deploy

    for name in ("publish_secrets", "bind_resources", "build_frontend", "build_stamp"):
        monkeypatch.setattr(azure_deploy, name, lambda *args, **kwargs: None)
    staged = tmp_path / "stage" / "src"
    staged.mkdir(parents=True)
    monkeypatch.setattr(azure_deploy, "stage_source", lambda *args, **kwargs: staged)
    calls: list[list[str]] = []

    def run(args: list[str], **_: Any) -> subprocess.CompletedProcess[str]:
        calls.append(args)
        return subprocess.CompletedProcess(args, 0, '{"url": "https://app.example"}', "")

    asked: list[list[str]] = []

    def status(args: list[str], **_: Any) -> subprocess.CompletedProcess[str]:
        asked.append(args)
        return subprocess.CompletedProcess(args, 0 if arrived else 1, "", "")

    monkeypatch.setattr(azure_deploy, "_run", run)
    monkeypatch.setattr(azure_deploy.subprocess, "run", status)

    def deploy() -> str:
        return azure_deploy.deploy(object(), profile="p", app_name="app", manifest=azure_manifest(),
                                   admin_password="pw", principal="operator@example.com")

    if arrived:
        assert deploy() == "https://app.example"
    else:
        with pytest.raises(azure_deploy.AzureDeployError, match="no frontend/dist/index.html"):
            deploy()
    sync = next(call for call in calls if call[:2] == ["databricks", "sync"])
    assert sync[sync.index("--include") + 1] == "frontend/dist"
    index = "/Workspace/Users/operator@example.com/app/frontend/dist/index.html"
    assert asked == [["databricks", "workspace", "get-status", index, "-p", "p"]]
    # A tree without the frontend is never deployed.
    assert any(call[:3] == ["databricks", "apps", "deploy"] for call in calls) is arrived


def test_the_staged_app_yaml_is_what_makes_the_deployed_process_the_app(tmp_path) -> None:
    # `azure_runtime._app_mode` reads ANTI_DEMO_ENV alone, since the installer names the App as
    # well (2026-11-12). So the deploy must ship it, in the same env list as the two bindings.
    import yaml

    from server.azure_deploy import stage_source
    from server.azure_runtime import ADMIN_PASSWORD_ENV, _app_mode

    root = tmp_path / "root"
    (root / "frontend" / "dist").mkdir(parents=True)
    (root / "frontend" / "dist" / "index.html").write_text("<html></html>", encoding="utf-8")
    shutil.copy2(REPO / "app.azure.yaml", root / "app.azure.yaml")
    shutil.copy2(REPO / "app.gcp.yaml", root / "app.gcp.yaml")
    staged = stage_source(root)
    try:
        assert not (staged / "app.gcp.yaml").exists()
        document = yaml.safe_load((staged / "app.yaml").read_text(encoding="utf-8"))
    finally:
        shutil.rmtree(staged.parent, ignore_errors=True)
    env = {item["name"]: item for item in document["env"]}
    assert _app_mode({name: str(item["value"]) for name, item in env.items() if "value" in item})
    assert env["ANTI_DEMO_MANIFEST_JSON"]["valueFrom"] == MANIFEST_SECRET
    assert env[ADMIN_PASSWORD_ENV]["valueFrom"] == ADMIN_PASSWORD_SECRET


class Warehouse:
    """The SQL warehouse as `lifecycle._sql_statement` reaches it: one table's features."""

    def __init__(self, features: list[str]) -> None:
        self.features, self.statements = list(features), []

    def statement(self, profile: str, warehouse_id: str, statement: str) -> Any:
        self.statements.append(statement)
        if statement.startswith("ALTER TABLE"):
            self.features.remove(statement.rsplit(" ", 1)[1])
        return [{"key": f"delta.feature.{name}", "value": "supported"} for name in self.features]


def test_round4s_source_loses_only_the_features_data_factory_cant_read(monkeypatch) -> None:
    # A new managed table's features in the metastore of the first install (2026-10-19).
    warehouse = Warehouse(["appendOnly", "catalogManaged", "deletionVectors", "rowTracking",
                           "vacuumProtocolCheck"])
    monkeypatch.setattr(lifecycle, "_sql_statement", warehouse.statement)
    monkeypatch.setattr(lifecycle, "_sql_rows", lambda rows: rows)
    table = "cat.sch.model_scores_source"
    assert make_source_readable("p", "w", table) == ("catalogManaged", "vacuumProtocolCheck")
    # catalogManaged first, the order tested live; deletion vectors stay, which ADF reads.
    assert warehouse.statements[1:] == [
        "ALTER TABLE `cat`.`sch`.`model_scores_source` DROP FEATURE catalogManaged",
        "ALTER TABLE `cat`.`sch`.`model_scores_source` DROP FEATURE vacuumProtocolCheck",
        "SHOW TBLPROPERTIES `cat`.`sch`.`model_scores_source`"]
    assert warehouse.features == ["appendOnly", "deletionVectors", "rowTracking"]
    # Once it's readable, nothing more is committed to it.
    warehouse.statements.clear()
    assert make_source_readable("p", "w", table) == ()
    assert warehouse.statements == ["SHOW TBLPROPERTIES `cat`.`sch`.`model_scores_source`"]


def test_a_drop_that_did_not_change_the_delta_features_stops_setup(monkeypatch) -> None:
    from server.azure_lanes_setup import AzureLaneSetupError

    monkeypatch.setattr(lifecycle, "_sql_rows", lambda _: [{"key": "delta.feature.catalogManaged"}])
    monkeypatch.setattr(lifecycle, "_sql_statement", lambda *_: {})
    with pytest.raises(AzureLaneSetupError, match="still carries catalogManaged"):
        make_source_readable("p", "w", "cat.sch.model_scores_source")


def repair_notebook(monkeypatch, manifest: Any) -> str:
    """The notebook Round 4's repair job is given, caught as it's imported."""

    class Imported(Exception):
        pass

    def api(profile: str, method: str, path: str, body: Any = None, **_: Any) -> Any:
        if path == "/api/2.0/workspace/import":
            raise Imported(base64.b64decode(body["content"]).decode())
        return {}

    monkeypatch.setattr(lifecycle, "_databricks_api", api)
    with pytest.raises(Imported) as caught:
        lifecycle._ensure_round4_source_repair_job(
            manifest, {"source_table": "cat.sch.model_scores_source"},
            setup_principal="operator@example.com", app_client_id="app-client")
    source = str(caught.value)
    compile(source, "round4-source-repair", "exec")
    return source


def test_the_repair_rebuilds_azures_source_as_data_factory_reads_it(monkeypatch) -> None:
    source = repair_notebook(monkeypatch, azure_manifest())
    assert f"TBLPROPERTIES ({ROUND4_SOURCE_PROPERTIES})" in source
    # Dropped once the table is rebuilt, before its baseline row is written.
    assert (source.index("CREATE OR REPLACE TABLE") < source.index("DROP FEATURE")
            < source.index("INSERT INTO"))


def test_the_repair_on_aws_rebuilds_the_source_as_glue_reads_it(monkeypatch) -> None:
    # Its one property, as always, and none of Azure's: then only the one feature AWS Glue's
    # Delta reader can't read is dropped (tests/test_round4_aws_source_readable.py).
    aws = SimpleNamespace(installation_id="018f6f50-7d3a-4cc1-9d5d-4d9ac8d107a1",
                          run_id="run-test", databricks=SimpleNamespace(profile="p"), round4=None)
    source = repair_notebook(monkeypatch, aws)
    assert ("TBLPROPERTIES ('delta.enableChangeDataFeed' = 'true')\"\"\")\n"
            "    present = {row.key for row in ") in source
    assert "    for feature in ('catalogManaged',):\n" in source
    assert "checkpointPolicy" not in source and "vacuumProtocolCheck" not in source
