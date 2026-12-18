"""Round 4 setup must prove ownership before a mutation and absence before clearing the seal."""

from __future__ import annotations

from operator import attrgetter
from unittest.mock import Mock

import pytest
from databricks.sdk.errors import NotFound, PermissionDenied, ResourceDoesNotExist, Unauthenticated
from databricks.sdk.service.catalog import DataSourceFormat, TableType
from databricks.sdk.service.postgres import SyncedTableSyncedTableSpec
from test_gcp_lifecycle import (
    CATALOG,
    OUTPUTS,
    SEALED_SOURCE,
    SYNCED_TABLE,
    RepairWorkspace,
    SyncedTables,
    Ticks,
    Warehouse,
    inputs,
    sealed_round4,
    source_table,
)

from server import lifecycle
from server.gcp_lifecycle import (
    GcpSetupError,
    Generation,
    ensure_unity_credentials,
    prepare_round4_source,
    repair_round4_source,
)
from server.manifest import load_manifest, save_manifest

AMBIGUOUS = "does not exist or you do not have permission"
DELETE_SYNC = ("delete", SYNCED_TABLE)
DELETE_PIPELINE = ("pipeline", "pipeline-id")
DROP = ("sql", f"DROP TABLE IF EXISTS {SEALED_SOURCE}")


class Repair:
    def __init__(self, tmp_path, monkeypatch):
        self.generation = Generation(tmp_path)
        self.manifest = sealed_round4()
        self.seal = self.manifest.round4
        save_manifest(self.manifest, self.generation.manifest)
        self.before = self.generation.manifest.read_bytes()
        self.journal = []
        self.ticks = Ticks()
        self.ws = RepairWorkspace(source_table(TableType.MANAGED), SyncedTables(self.journal))
        self.sql = Warehouse({}, journal=self.journal)
        monkeypatch.setenv(lifecycle.ROUND4_CATALOG_ENV, CATALOG)
        monkeypatch.setattr(lifecycle, "_sql_statement", self.sql)
        monkeypatch.setattr(lifecycle, "_databricks_api_optional",
                            lambda *_: pytest.fail("the CLI's ambiguous absence check ran"))

    def run(self):
        return repair_round4_source(
            self.manifest, self.ws, warehouse_id=inputs().warehouse_id, outputs=OUTPUTS,
            generation=self.generation, clock=self.ticks.clock, sleep=self.ticks.sleep)

    def mutations(self):
        return [(verb, name) for verb, name in self.journal
                if verb != "get" and not (verb == "sql" and name.startswith("SHOW "))]

    def assert_stopped(self, *mutations):
        assert self.mutations() == list(mutations)
        assert self.manifest.round4 is self.seal
        assert self.generation.manifest.read_bytes() == self.before


@pytest.fixture
def repair(tmp_path, monkeypatch):
    return Repair(tmp_path, monkeypatch)


@pytest.mark.parametrize("error", [
    PermissionDenied(AMBIGUOUS), PermissionDenied("does not exist"),
    Unauthenticated("not found"), NotFound(AMBIGUOUS), NotFound("not found or hidden"),
    NotFound("does not exist", error_code="PERMISSION_DENIED"),
    NotFound("No API found for GET /api/2.0/postgres/synced_tables"),
    RuntimeError("profile not found"),
])
def test_no_denial_or_ambiguous_lookup_authorizes_creation_or_reset(repair, error):
    ws = repair.ws
    ws.storage_credentials = Mock()
    ws.storage_credentials.get.side_effect = error
    with pytest.raises(type(error)):
        ensure_unity_credentials(repair.manifest.run_id, ws)
    ws.storage_credentials.create.assert_not_called()
    ws.source = error
    with pytest.raises(type(error)):
        repair.run()
    repair.assert_stopped()


@pytest.mark.parametrize("error", [PermissionDenied(AMBIGUOUS), NotFound(AMBIGUOUS)])
@pytest.mark.parametrize("stage", [
    "sync", "sink", "pipeline", "permissions", "sync-delete", "sync-poll",
    "pipeline-recheck", "pipeline-delete", "pipeline-readback",
])
def test_an_ambiguous_answer_always_stops_the_delete_chain(repair, stage, error):
    ws = repair.ws
    allowed = []
    if stage == "sync":
        ws.postgres.get_synced_table = Mock(side_effect=error)
    elif stage == "sink":
        ws.sink = error
    elif stage == "pipeline":
        ws.api_client.do = Mock(side_effect=error)
    elif stage == "permissions":
        ws.pipelines.get_permissions = Mock(side_effect=error)
    elif stage == "sync-delete":
        ws.postgres.delete_synced_table = Mock(side_effect=error)
    else:
        allowed.append(DELETE_SYNC)
        if stage == "sync-poll":
            ws.postgres.get_synced_table = Mock(side_effect=[ws.postgres.sync, error])
        elif stage == "pipeline-recheck":
            ws.api_client.do = Mock(side_effect=[ws.pipeline, error])
        elif stage == "pipeline-delete":
            ws.pipelines.delete = Mock(side_effect=error)
        else:
            ws.api_client.do = Mock(side_effect=[ws.pipeline, ws.pipeline, error])
            allowed.append(DELETE_PIPELINE)
    with pytest.raises(type(error)):
        repair.run()
    repair.assert_stopped(*allowed)


@pytest.mark.parametrize("kind", [TableType.EXTERNAL, TableType.MANAGED])
@pytest.mark.parametrize(("field", "value"), [
    ("full_name", "other.schema.source"), ("name", "other"), ("owner", "other@example.com"),
    ("created_by", "other@example.com"), ("owner", None), ("table_id", None),
    ("data_source_format", DataSourceFormat.PARQUET),
    ("storage_location", "gs://example-anti-demo-bucket/r4-source/another-run/table"),
    ("storage_location", "gs://another-bucket/r4-source/table"),
])
def test_only_an_exact_owned_delta_source_may_be_altered_or_dropped(repair, kind, field, value):
    repair.ws.source = source_table(kind)
    setattr(repair.ws.source, field, value)
    repair.sql.properties["delta.feature.v2Checkpoint"] = "supported"
    with pytest.raises(RuntimeError, match="source"):
        repair.run()
    assert not repair.journal
    repair.assert_stopped()


@pytest.mark.parametrize("missing", [False, True])
@pytest.mark.parametrize(("target", "field"), [
    ("manifest", "run_id"), ("manifest.databricks", "user"), ("seal", "setup_principal"),
    ("seal", "synced_table_id"), ("seal", "storage_schema"), ("seal", "pipeline_id"),
    ("seal", "warehouse_id"), ("seal", "contract_sha256"), ("ws.schema", "owner"),
    ("ws.postgres.project", "uid"), ("ws.postgres.branch", "uid"),
    ("ws.postgres.sync", "name"), ("ws.postgres.sync", "uid"),
    ("ws.postgres.sync", "synced_table_id"), ("ws.postgres.sync.status", "project"),
    ("ws.postgres.sync.status", "pipeline_id"), ("ws.sink", "owner"), ("ws.sink", "created_by"),
    ("ws.sink", "pipeline_id"), ("ws.acl", "object_id"),
])
def test_missing_source_is_not_an_ownership_bypass(repair, missing, target, field):
    if missing:
        repair.ws.source = None
    setattr(attrgetter(target)(repair), field, "different")
    repair.sql.properties["delta.feature.catalogManaged"] = "supported"
    with pytest.raises(RuntimeError, match="Round 4"):
        repair.run()
    repair.assert_stopped()


@pytest.mark.parametrize("field", ["source_table_full_name", "branch", "existing_pipeline_id"])
def test_a_returned_postgres_spec_must_not_contradict_the_seal(repair, field):
    repair.ws.postgres.sync.spec = SyncedTableSyncedTableSpec(**{field: "other"})
    with pytest.raises(RuntimeError, match="Round 4"):
        repair.run()
    repair.assert_stopped()


@pytest.mark.parametrize("orphan", [True, False])
@pytest.mark.parametrize("changed", [
    "creator", "sink", "owner", "ambiguous-owner", "inherited", "unreadable",
])
def test_pipeline_proof_precedes_even_the_implicit_delete(repair, orphan, changed):
    ws = repair.ws
    ws.source = None
    if orphan:
        ws.postgres.present = False
        ws.sink = None
    if changed == "creator":
        ws.pipeline["creator_user_name"] = "other@example.com"
    elif changed == "sink":
        sync = ws.pipeline["spec"]["managed_definition"]["database_table_sync"]
        sync["sinks"][0]["dest_table_id"] = "other"
    elif changed == "owner":
        ws.acl.access_control_list[0].user_name = "other@example.com"
    elif changed == "ambiguous-owner":
        ws.acl.access_control_list[0].group_name = "another-group"
    elif changed == "inherited":
        ws.acl.access_control_list[0].all_permissions[0].inherited = True
    else:
        del ws.pipeline["spec"]["managed_definition"]
    with pytest.raises(RuntimeError, match="Round 4 pipeline"):
        repair.run()
    repair.assert_stopped()


@pytest.mark.parametrize("change", [
    "new-source", "replacement", "owner", "pipeline-transfer", "new-sync",
])
def test_the_wait_cannot_authorize_deleting_a_replacement(repair, change):
    ws = repair.ws
    if change == "new-source":
        ws.source = None

    def during_wait(seconds):
        repair.ticks.now += seconds
        if change == "new-source":
            ws.source = source_table(TableType.MANAGED)
        elif change == "replacement":
            ws.source.table_id = "new-id"
        elif change == "owner":
            ws.source.owner = "other@example.com"
        elif change == "new-sync":
            ws.postgres.sync.uid = "replacement"
        else:
            ws.acl.access_control_list[0].user_name = "other@example.com"

    repair.ticks.sleep = during_wait
    with pytest.raises(RuntimeError, match="Round 4"):
        repair.run()
    repair.assert_stopped(DELETE_SYNC)


@pytest.mark.parametrize("replacement", ["sync", "sink"])
def test_the_source_is_kept_if_a_new_sync_appears_during_pipeline_deletion(repair, replacement):
    ws = repair.ws

    def delete(pipeline_id):
        ws.delete_pipeline(pipeline_id)
        if replacement == "sync":
            ws.postgres.get_synced_table = Mock(return_value=ws.postgres.sync)
        else:
            ws.postgres.deleting = False  # UC still has a table at this name

    ws.pipelines.delete = delete
    with pytest.raises(GcpSetupError, match="synced table or UC sink"):
        repair.run()
    repair.assert_stopped(DELETE_SYNC, DELETE_PIPELINE)


def test_a_missing_source_finishes_only_the_verified_orphan_pipeline(repair):
    repair.ws.source = ResourceDoesNotExist("Table does not exist.")
    repair.ws.postgres.present = False
    repair.ws.sink = None
    assert repair.run().round4 is None
    assert repair.mutations() == [DELETE_PIPELINE]
    assert load_manifest(repair.generation.manifest).round4 is None


def test_an_owned_sync_can_reap_its_own_pipeline(repair):
    ws = repair.ws
    ws.api_client.do = Mock(side_effect=[ws.pipeline, NotFound("Pipeline not found")])
    assert repair.run().round4 is None
    assert repair.mutations() == [DELETE_SYNC, DROP]


@pytest.mark.parametrize("blind", [True, False])
def test_a_name_only_delete_never_clears_the_seal_on_an_unverified_drop(repair, blind):
    def read(name):
        if DROP in repair.journal:
            if blind:
                raise PermissionDenied(AMBIGUOUS)
            return repair.ws.source
        return repair.ws.get_table(name)

    repair.ws.tables.get = read
    with pytest.raises((PermissionDenied, GcpSetupError)):
        repair.run()
    repair.assert_stopped(DELETE_SYNC, DELETE_PIPELINE, DROP)


def test_no_destructive_migration_without_a_round4_seal(repair):
    repair.manifest.round4 = None
    with pytest.raises(GcpSetupError, match="unsealed"):
        repair.run()
    assert not repair.journal


@pytest.mark.parametrize("object_name", ["schema", "source"])
def test_create_if_not_exists_cannot_authorize_altering_a_foreign_object(repair, object_name):
    repair.manifest.round4 = None
    repair.ws.source = source_table()
    getattr(repair.ws, object_name).owner = "other@example.com"
    repair.sql.properties["delta.feature.v2Checkpoint"] = "supported"
    with pytest.raises(RuntimeError, match="ownership"):
        prepare_round4_source(repair.manifest, inputs().warehouse_id, OUTPUTS, workspace=repair.ws)
    assert not any("DROP FEATURE" in sql for sql in repair.sql.statements)
    if object_name == "schema":
        assert not any(sql.startswith("ALTER") for sql in repair.sql.statements)
