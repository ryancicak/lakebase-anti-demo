"""Round 4's AWS source, made a table AWS Glue's Delta reader can read (`server/lifecycle.py`).

The AWS edition makes Round 4's Delta source a MANAGED table, and the metastore makes every new
MANAGED table with catalog-managed commits, which Round 4's AWS Glue writers (Glue's Delta Lake
3.3.0) refuse to read: a fresh installation stopped at Round 4's Glue proof on
`DELTA_UNSUPPORTED_FEATURES_FOR_READ`. So the installer drops `catalogManaged`, and only it, right
after it makes the table, before the baseline MERGE and before anything syncs from it, as the
Azure and GCP editions drop their own readers' features; the repair notebook drops it again after
a rebuild. These pin that order, that a readable table costs one read and changes nothing, that a
drop that didn't take stops setup, that the features Glue reads are left alone, and that the Azure
and GCP editions' shared path and repair notebooks are as they were.
"""

from __future__ import annotations

import base64
import hashlib
from collections.abc import Callable
from types import SimpleNamespace
from typing import Any

import pytest
from test_lifecycle import make_manifest
from test_manifest_v8 import azure_manifest
from test_manifest_v9 import gcp_manifest

from server import lifecycle
from server.manifest import DemoManifest

WAREHOUSE = "warehouse-example"
#: A new MANAGED table's reader features on this metastore, as `SHOW TBLPROPERTIES` lists them.
NEW_MANAGED_TABLE = ("catalogManaged", "deletionVectors", "v2Checkpoint", "vacuumProtocolCheck")
#: The ones Glue reads, which the AWS edition never drops.
GLUE_READS = ("deletionVectors", "v2Checkpoint", "vacuumProtocolCheck")


@pytest.fixture(autouse=True)
def example_catalog(monkeypatch) -> None:
    monkeypatch.setenv(lifecycle.ROUND4_CATALOG_ENV, "example_catalog")


def quoted(table: str) -> str:
    return ".".join(f"`{part}`" for part in table.split("."))


def first_lines(statements: list[str]) -> list[str]:
    return [statement.splitlines()[0] for statement in statements]


class Warehouse:
    """`lifecycle._sql_statement` on Round 4's source: SHOW TBLPROPERTIES lists `features` beside
    the change feed's property, a DROP FEATURE takes its feature away unless it is `kept`, and
    DESCRIBE HISTORY reads the baseline MERGE's commit as version 1."""

    def __init__(self, features: tuple[str, ...], *, kept: tuple[str, ...] = ()) -> None:
        self.features = list(features)
        self.kept = set(kept)
        self.statements: list[str] = []

    def __call__(self, profile: str, warehouse_id: str, statement: str, **_: Any) -> Any:
        self.statements.append(statement)
        if statement.startswith("SHOW TBLPROPERTIES "):
            rows = [["delta.enableChangeDataFeed", "true"]]
            rows += [[f"delta.feature.{feature}", "supported"] for feature in self.features]
            return {"manifest": {"schema": {"columns": [{"name": "key"}, {"name": "value"}]}},
                    "result": {"data_array": rows}}
        if statement.startswith("DESCRIBE HISTORY "):
            return {"manifest": {"schema": {"columns": [{"name": "version"}]}},
                    "result": {"data_array": [["1"]]}}
        if " DROP FEATURE " in statement:
            feature = statement.rsplit(" ", 1)[1]
            if feature not in self.kept:
                self.features.remove(feature)
        return {}


def installer_statements(names: dict[str, str]) -> list[str]:
    """The first line of each statement `_prepare_round4_source_artifacts` ran before the drop."""

    table = quoted(names["source_table"])
    return [
        f"CREATE SCHEMA IF NOT EXISTS `example_catalog`.`{names['source_schema']}`",
        f"CREATE SCHEMA IF NOT EXISTS `example_catalog`.`{names['storage_schema']}`",
        f"CREATE SCHEMA IF NOT EXISTS `example_catalog`.`{names['online_schema']}`",
        f"CREATE TABLE IF NOT EXISTS {table} (",
        f"ALTER TABLE {table} SET TBLPROPERTIES ('delta.enableChangeDataFeed' = 'true')",
    ]


def test_aws_drops_catalog_managed_after_the_change_feed_and_before_the_baseline_merge(
    monkeypatch, capsys,
) -> None:
    manifest = make_manifest()
    names = lifecycle._round4_names(manifest)
    table = quoted(names["source_table"])
    warehouse = Warehouse(NEW_MANAGED_TABLE)
    monkeypatch.setattr(lifecycle, "_sql_statement", warehouse)

    assert lifecycle._prepare_round4_source(manifest, names, WAREHOUSE) == 1

    assert first_lines(warehouse.statements) == [
        *installer_statements(names),
        f"SHOW TBLPROPERTIES {table}",
        f"ALTER TABLE {table} DROP FEATURE catalogManaged",
        f"SHOW TBLPROPERTIES {table}",
        f"MERGE INTO {table} AS target",
        f"DESCRIBE HISTORY {table} LIMIT 1",
    ]
    assert capsys.readouterr().out == (
        "ALTER Round 4's source: drop catalogManaged, which AWS Glue's Delta reader can't read\n")


def test_a_readable_aws_source_costs_one_read_and_drops_nothing(monkeypatch, capsys) -> None:
    # A re-run, or a table already fixed: one SHOW TBLPROPERTIES, and nothing committed to it.
    manifest = make_manifest()
    names = lifecycle._round4_names(manifest)
    warehouse = Warehouse(GLUE_READS)
    monkeypatch.setattr(lifecycle, "_sql_statement", warehouse)

    lifecycle._prepare_round4_source_artifacts(manifest, names, WAREHOUSE)

    assert first_lines(warehouse.statements) == [
        *installer_statements(names), f"SHOW TBLPROPERTIES {quoted(names['source_table'])}"]
    assert not any(" DROP FEATURE " in statement for statement in warehouse.statements)
    assert capsys.readouterr().out == ""


def test_an_aws_source_still_catalog_managed_after_its_drop_stops_setup(monkeypatch) -> None:
    # A Glue proof on it could only fail, so setup stops before the baseline MERGE, by name.
    manifest = make_manifest()
    names = lifecycle._round4_names(manifest)
    table = quoted(names["source_table"])
    warehouse = Warehouse(NEW_MANAGED_TABLE, kept=("catalogManaged",))
    monkeypatch.setattr(lifecycle, "_sql_statement", warehouse)

    with pytest.raises(RuntimeError, match="still carries the Delta reader feature") as refused:
        lifecycle._prepare_round4_source(manifest, names, WAREHOUSE)

    assert "catalogManaged" in str(refused.value) and names["source_table"] in str(refused.value)
    assert first_lines(warehouse.statements)[-3:] == [
        f"SHOW TBLPROPERTIES {table}",
        f"ALTER TABLE {table} DROP FEATURE catalogManaged",
        f"SHOW TBLPROPERTIES {table}",
    ]
    assert not any(statement.startswith("MERGE") for statement in warehouse.statements)


def test_aws_leaves_the_reader_features_glue_reads(monkeypatch) -> None:
    # Glue reads these three: a source that carries them, with only `catalogManaged` dropped, is
    # one the same writers read. So they stay, unlike on Azure and GCP.
    assert lifecycle.GLUE_UNREADABLE_FEATURES == ("catalogManaged",)
    table = "example_catalog.example_schema.model_scores_source"
    warehouse = Warehouse(NEW_MANAGED_TABLE)
    monkeypatch.setattr(lifecycle, "_sql_statement", warehouse)

    assert lifecycle._make_round4_source_readable_by_glue("p", WAREHOUSE, table) == (
        "catalogManaged",)

    assert [statement for statement in warehouse.statements if " DROP FEATURE " in statement] == [
        f"ALTER TABLE {quoted(table)} DROP FEATURE catalogManaged"]
    assert warehouse.features == list(GLUE_READS)


def repair_notebook(monkeypatch, manifest: DemoManifest,
                    source_table: dict[str, Any] | None = None) -> str:
    """The notebook Round 4's repair job is given, as it is imported; Unity Catalog answers the
    source's `tables.get` with `source_table`."""

    imported: list[str] = []

    def api(profile: str, method: str, path: str, *, body: Any = None, **_: Any) -> Any:
        if path == "/api/2.0/workspace/import":
            imported.append(base64.b64decode(body["content"]).decode())
        return {"job_id": 123} if path == "/api/2.1/jobs/create" else {}

    monkeypatch.setattr(lifecycle, "_databricks_api", api)
    monkeypatch.setattr(lifecycle, "_databricks_api_optional", lambda profile, path: source_table)
    monkeypatch.setattr(lifecycle, "_run", lambda *args, **kwargs: SimpleNamespace(stdout="{}"))
    lifecycle._ensure_round4_source_repair_job(
        manifest, lifecycle._round4_names(manifest), setup_principal="operator@example.com",
        app_client_id="app-client")
    (source,) = imported
    return source


class RepairSpark:
    """The `spark` the repair notebook runs against: DESCRIBE TABLE EXTENDED answers with
    `metadata`, DESCRIBE HISTORY finds no Delta log, SHOW TBLPROPERTIES lists `features`, and the
    baseline proof reads back the row the notebook wrote."""

    def __init__(self, metadata: list[tuple[str, str]], features: tuple[str, ...]) -> None:
        self.metadata = [SimpleNamespace(col_name=name, data_type=kind) for name, kind in metadata]
        self.features = features
        self.statements: list[str] = []

    def sql(self, statement: str) -> Any:
        self.statements.append(statement)
        rows: list[Any] = []
        if statement.startswith("DESCRIBE TABLE EXTENDED"):
            rows = self.metadata
        elif statement.startswith("DESCRIBE HISTORY"):
            raise RuntimeError("[DELTA_PATH_DOES_NOT_EXIST] the source's Delta log is gone")
        elif statement.startswith("SHOW TBLPROPERTIES"):
            rows = [SimpleNamespace(key=f"delta.feature.{feature}") for feature in self.features]
        elif statement.startswith("SELECT"):
            rows = [("customer-0001", 0.25, "risk-v0", "round4-baseline")]
        return SimpleNamespace(collect=lambda: rows)


def test_the_aws_repair_notebook_drops_catalog_managed_after_its_rebuild(
    monkeypatch, capsys,
) -> None:
    # The rebuilt table is a new MANAGED table, catalog-managed again, so the notebook drops the
    # one feature the installer drops, after the rebuild and before the baseline row is written.
    manifest = make_manifest()
    source = repair_notebook(monkeypatch, manifest)
    table = quoted(lifecycle._round4_names(manifest)["source_table"])
    metadata = [("entity_id", "string"), ("score", "double"), ("model_version", "string"),
                ("proof_nonce", "string"), ("updated_at", "timestamp"), ("", ""),
                ("# Detailed Table Information", ""), ("Owner", "operator@example.com"),
                ("Provider", "delta"), ("Type", "MANAGED")]
    spark = RepairSpark(metadata, NEW_MANAGED_TABLE)

    exec(source, {"spark": spark})

    create, insert, select = spark.statements[2], spark.statements[5], spark.statements[7]
    assert create.startswith(f"CREATE OR REPLACE TABLE {table} (")
    assert create.endswith(") USING DELTA TBLPROPERTIES ('delta.enableChangeDataFeed' = 'true')")
    assert insert.startswith(f"INSERT INTO {table} VALUES")
    assert spark.statements == [
        f"DESCRIBE TABLE EXTENDED {table}", f"DESCRIBE HISTORY {table} LIMIT 1", create,
        f"SHOW TBLPROPERTIES {table}", f"ALTER TABLE {table} DROP FEATURE catalogManaged",
        insert, f"GRANT SELECT, MODIFY ON TABLE {table} TO `app-client`", select]
    assert capsys.readouterr().out == "ROUND4_SOURCE_REPAIRED\n"


@pytest.mark.parametrize("make", [azure_manifest, gcp_manifest], ids=["azure", "gcp"])
def test_azure_and_gcp_skip_the_glue_drop_on_the_shared_path(
    monkeypatch, make: Callable[[], DemoManifest],
) -> None:
    # Both editions reach `_prepare_round4_source_artifacts` through `_ensure_round4`, after their
    # own `prepare_round4_source` made the table readable by their own lane: the statements they
    # run there are the five they always ran, even on a table that carries `catalogManaged`.
    manifest = make()
    names = lifecycle._round4_names(manifest)
    warehouse = Warehouse(NEW_MANAGED_TABLE)
    monkeypatch.setattr(lifecycle, "_sql_statement", warehouse)

    lifecycle._prepare_round4_source_artifacts(manifest, names, WAREHOUSE)

    assert first_lines(warehouse.statements) == installer_statements(names)
    assert warehouse.features == list(NEW_MANAGED_TABLE)


#: The Azure and GCP editions' repair notebooks for the fixtures below, by their SHA-256, as they
#: were before the AWS edition's notebook learned to drop `catalogManaged`. Only the AWS notebook
#: changed; when one of these changes on purpose, its digest moves with it.
REPAIR_NOTEBOOK_SHA256 = {
    "azure": "85cded022a8421d0f726aff79f243a6559b63367075bd450848ff9abf9acdd45",
    "gcp": "d602aa3ea6ca119db5ccd06088022dbaf037d8546f23d0b4bd7e6936a25a6048",
}


def gcp_source_table(manifest: DemoManifest) -> dict[str, Any]:
    schema = lifecycle._round4_names(manifest)["source_schema"]
    return {"table_type": "EXTERNAL", "storage_location": (
        f"gs://{manifest.gcp.bucket}/r4-source/external/{schema}/model_scores_source")}


@pytest.mark.parametrize("cloud", ["azure", "gcp"])
def test_the_azure_and_gcp_repair_notebooks_are_as_they_were(monkeypatch, cloud: str) -> None:
    manifest = azure_manifest() if cloud == "azure" else gcp_manifest()
    source = repair_notebook(
        monkeypatch, manifest, gcp_source_table(manifest) if cloud == "gcp" else None)
    assert "    for feature in ('catalogManaged', 'vacuumProtocolCheck', 'v2Checkpoint'):\n" in (
        source)
    assert hashlib.sha256(source.encode()).hexdigest() == REPAIR_NOTEBOOK_SHA256[cloud]
