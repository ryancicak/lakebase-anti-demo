"""Interrupted GCP installs: the uninstall and release census owe the same proof of absence."""

from __future__ import annotations

import json
from types import SimpleNamespace
from typing import Any
from urllib.parse import quote

import pytest
from databricks.sdk.errors import NotFound, PermissionDenied
from test_gcp_api import PROJECT, REGION, client, ok
from test_gcp_lifecycle import RepairWorkspace, SyncedTables, source_table
from test_gcp_release_bar import _all_gone, _cli, _replace, gone
from test_gcp_uninstall import (
    HOME,
    INPUTS,
    RUN,
    STOPPED_INPUTS,
    TERRAFORM_CLUSTERS,
    _backup_read,
    _deleted,
    _first_apply_state,
    _no_backups,
    _no_round4,
    _removal_fakes,
    _resource,
    _sealed_removal,
    _stopped,
    backup,
    sealed_rounds_manifest,
)
from test_gcp_uninstall_confirmed_gone import _kept
from test_lifecycle import pipeline_payload
from test_manifest_v9 import INSTALLATION, gcp_manifest

from server import gcp_uninstall, lifecycle
from server.gcp_inventory import RUN_LABEL
from server.gcp_lifecycle import GcpSetupError
from server.gcp_uninstall import (
    BACKUP_TYPE,
    GcpUninstall,
    delete_backups,
    infra_cluster_names,
    run_backups,
    state_backup,
)

OTHER = "018f6f50-7d3a-7cc1-9d5d-4d9ac8d107a2"  # even the first eight characters are shared
TAKEN = "2026-11-11T06:00:00Z"


def _cluster_state(**attrs: Any) -> str:
    return json.dumps({"version": 4, "resources": [
        _resource("google_alloydb_cluster", attrs),
        _resource("google_alloydb_cluster", {"cluster_id": "a-data-source"}, mode="data"),
    ]})


def _census(plan, *backups):
    api, _, _ = client(_replace(_all_gone(), f"/locations/{REGION}/backups",
                                ok({"backups": list(backups)})))
    return gone.report(gone.count(api, plan, run=_cli()[0]))


@pytest.mark.parametrize(("key", "file"), [
    ("r4", "terraform.tfstate"), ("r5", "terraform.tfstate.backup"),
    ("r6", "terraform.tfstate"),
])
def test_an_interrupted_lane_apply_keeps_its_backup_in_scope_across_destroy_and_retry(
    tmp_path, monkeypatch, capsys, key, file,
) -> None:
    manifest = gcp_manifest()
    assert set(manifest.gcp.clusters) == {"r2", "r3"}
    generation, _, _ = _removal_fakes(tmp_path, monkeypatch, manifest, projects_stand=False)
    monkeypatch.setattr(gcp_uninstall, "run_backups", run_backups)
    monkeypatch.setattr(gcp_uninstall, "delete_backups", delete_backups)
    monkeypatch.setattr(gcp_uninstall, "ALL_GONE_SETTLE_SECONDS", 0.0)
    prefix = "custom-prefix"
    generation.tfvars.write_text(json.dumps({
        "run_id": RUN, "installation_id": INSTALLATION, "project": PROJECT, "region": REGION,
        "name_prefix": prefix, "rounds": ["r2", "r3", "r4", "r5", "r6"],
    }))
    cluster = infra_cluster_names(RUN, INSTALLATION, name_prefix=prefix)[key]
    name = f"contin-bkp-{key}"
    generation.state.write_text('{"resources":[]}')
    (generation.root / file).write_text(_cluster_state(
        cluster_id=cluster, name=f"{HOME}/clusters/{cluster}", project=PROJECT, location=REGION,
        labels={RUN_LABEL: RUN, "anti-demo-round": key, "managed-by": "terraform"}))
    kept = backup(name, cluster, TAKEN, kind="CONTINUOUS")
    theirs = backup("not-ours", infra_cluster_names(RUN, OTHER, name_prefix=prefix)[key],
                    TAKEN, kind="CONTINUOUS")
    listing = ("GET", "/backups?", ok({"backups": [kept, theirs]}))

    def destroy(self):
        # Repeated Terraform runs may rotate away the only state naming the unsealed cluster.
        self.generation.state.write_text('{"resources":[]}')
        state_backup(self.generation).write_text('{"resources":[]}')
        return True

    monkeypatch.setattr(GcpUninstall, "_destroy", destroy)
    api, transport, _ = client([listing, listing, listing, _backup_read(kept),
                                *_kept(name, "refused"), listing])
    monkeypatch.setattr(gcp_uninstall, "gcp_client", lambda *_: api)
    removal = GcpUninstall(INPUTS, generation)
    assert f"GCP {BACKUP_TYPE} {name}" in removal.run(yes=False).found
    assert [method for method, *_ in transport.calls] == ["GET"]
    plan = gone.plan_from_manifest(manifest, generation.root)
    assert not plan.problems and cluster in plan.clusters
    assert _census(plan, kept, theirs)[0] == 1
    with pytest.raises(GcpSetupError, match="1 resources of run .* survive: not ALL GONE"):
        removal.run(yes=True)
    assert not transport.script and generation.manifest.exists()
    out = capsys.readouterr().out
    assert f"SURVIVES GCP {BACKUP_TYPE} {name}" in out and "ALL GONE:" not in out
    # Same ownership after state and backup rotation, both in the external check and on retry.
    code, lines = _census(gone.plan_from_manifest(manifest, generation.root), kept, theirs)
    assert code == 1 and lines[-1] == "LEFT: 1 resources"
    assert f"LEFT  alloydb_backups {name} (CONTINUOUS READY, of {cluster})" in lines
    api, transport, _ = client([listing, listing, _backup_read(kept), *_deleted(name),
                                _no_backups()])
    report = removal.run(yes=True)
    assert not transport.script and not generation.root.exists()
    assert f"AlloyDB backup {name}" in report.removed
    (archive,) = tmp_path.glob(".anti-demo-gcp.removed-*")
    assert _census(gone.plan_from_manifest(manifest, archive), theirs)[0] == 0


def test_only_exact_owned_backup_sources_or_this_runs_label_authorize_deletion() -> None:
    owned = [
        backup("labeled", "not-in-the-manifest", TAKEN, run=RUN),
        backup("sealed", "r2-src", TAKEN, kind="CONTINUOUS"),
        backup("partial", TERRAFORM_CLUSTERS["r5"], TAKEN, kind="CONTINUOUS"),
    ]
    others = [
        backup("foreign-installation", infra_cluster_names(RUN, OTHER)["r5"], TAKEN),
        backup("unrelated", "a-data-source", TAKEN),
        backup("foreign-run", "r2-src", TAKEN, run="another-run"),
        {**backup("elsewhere", "r2-src", TAKEN),
         "clusterName": f"projects/other-project/locations/{REGION}/clusters/r2-src"},
    ]
    listing = ("GET", "/backups?", ok({"backups": [*owned, *others]}))
    api, transport, _ = client([listing, listing, *(_backup_read(item) for item in owned),
                                *_deleted("partial"), *_deleted("labeled"), *_deleted("sealed")])
    assert run_backups(api, gcp_manifest()) == owned
    assert set(delete_backups(api, gcp_manifest())) == {"partial", "labeled", "sealed"}
    assert not transport.script


@pytest.mark.parametrize("file", ["terraform.tfstate", "terraform.tfstate.backup"])
@pytest.mark.parametrize("state", [
    "{",
    '{"resources": {"invalid": true}}',
    _cluster_state(cluster_id="arbitrary", labels={RUN_LABEL: RUN}),
    _cluster_state(cluster_id=infra_cluster_names(RUN, OTHER)["r4"]),
    _cluster_state(cluster_id=TERRAFORM_CLUSTERS["r4"], labels={RUN_LABEL: "foreign-run"}),
    _cluster_state(cluster_id=TERRAFORM_CLUSTERS["r4"], effective_labels={"managed-by": "other"}),
    _cluster_state(cluster_id=TERRAFORM_CLUSTERS["r4"], project="other-project"),
    _cluster_state(cluster_id=TERRAFORM_CLUSTERS["r4"], location="us-east4"),
    _cluster_state(cluster_id=TERRAFORM_CLUSTERS["r4"], id=f"{HOME}/clusters/other"),
])
def test_bad_state_neither_authorizes_a_delete_nor_passes_the_release_bar(
    tmp_path, monkeypatch, file, state,
) -> None:
    manifest = gcp_manifest()
    generation, order, _ = _removal_fakes(tmp_path, monkeypatch, manifest, projects_stand=False)
    (generation.root / file).write_text(state)
    with pytest.raises(GcpSetupError, match=file):
        GcpUninstall(INPUTS, generation).run(yes=True)
    assert order == [] and generation.manifest.exists()
    plan = gone.plan_from_manifest(manifest, generation.root)
    assert "arbitrary" not in plan.clusters
    assert any(file in problem for problem in plan.problems)
    assert _census(plan)[0] == 2


@pytest.mark.parametrize("field", ["installation_id", "run_id", "project", "region"])
def test_the_variables_cannot_redirect_the_manifest_to_another_identity(
    tmp_path, monkeypatch, field,
) -> None:
    manifest = gcp_manifest()
    generation, order, _ = _removal_fakes(tmp_path, monkeypatch, manifest, projects_stand=False)
    generation.tfvars.write_text(json.dumps({field: "unrelated"}))
    with pytest.raises(GcpSetupError, match=field):
        GcpUninstall(INPUTS, generation).run(yes=True)
    assert order == [] and generation.manifest.exists()
    assert _census(gone.plan_from_manifest(manifest, generation.root))[0] == 2


def test_without_a_manifest_an_untrusted_cluster_cannot_authorize_destruction(
    tmp_path, monkeypatch,
) -> None:
    generation = _stopped(tmp_path, state=_first_apply_state(
        _resource("google_alloydb_cluster", {"cluster_id": "foreign"})))
    monkeypatch.setattr(lifecycle, "_verify_databricks_identity",
                        lambda *_: pytest.fail("untrusted state reached the workspace"))
    with pytest.raises(GcpSetupError, match="ownership cannot be verified"):
        GcpUninstall(STOPPED_INPUTS, generation).run(yes=True)
    assert generation.provision_record.exists()


# Round 4's workspace objects outlive both the Lakebase project and the catalog.
FOLDER = f"/Shared/lakebase-anti-demo/{INSTALLATION}"
NOTEBOOK = f"{FOLDER}/round4-source-repair"
JOB_NAME = f"lakebase-anti-demo-{INSTALLATION[:8]}-round4-source-repair"
PIPELINE = "/api/2.0/pipelines/pipeline-id"
JOB = "/api/2.1/jobs/get?job_id=123"
JOB_LIST = f"/api/2.1/jobs/list?name={JOB_NAME}&limit=25"
STATUS = f"/api/2.0/workspace/get-status?path={quote(FOLDER, safe='')}"
CONTENTS = f"/api/2.0/workspace/list?path={quote(FOLDER, safe='')}"
TABLE = ("/api/2.0/postgres/synced_tables/"
         "anti_demo_gcp_20261109_test.anti_demo_online_gcp_20261109_test.model_scores")


def _round4_manifest():
    """The GCP seal, even without a project."""

    manifest = sealed_rounds_manifest()
    manifest.round6 = None
    manifest.round4.source_repair_job_id = "123"
    return manifest


def _orphans(tmp_path, monkeypatch, *, survives=None):
    manifest = _round4_manifest()
    generation, order, workspace = _removal_fakes(tmp_path, monkeypatch, manifest,
                                                  projects_stand=False)
    objects = {
        PIPELINE: pipeline_payload(manifest, lifecycle._round4_names(manifest)),
        JOB: {"job_id": 123, "creator_user_name": manifest.databricks.user,
              "settings": {"name": JOB_NAME, "tasks": [{
                  "task_key": "repair_exact_round4_source",
                  "notebook_task": {"notebook_path": NOTEBOOK}}]}},
        STATUS: {"path": FOLDER, "object_type": "DIRECTORY"},
        CONTENTS: {"objects": [{"path": NOTEBOOK, "object_type": "NOTEBOOK"}]},
    }
    reads = []

    def read(method, path):
        reads.append(path)
        return objects[path] if path in objects else _no_round4(method, path)

    def delete(path):
        order.append(f"delete {path}")
        if path != survives:
            objects.pop(path)

    def command(args, **_kwargs):
        assert args[0] == "databricks"
        if args[1:4] == ["jobs", "delete", "123"]:
            delete(JOB)
        elif args[1:4] == ["workspace", "delete", NOTEBOOK]:
            assert "--recursive" not in args
            objects[CONTENTS]["objects"].clear()
            order.append(f"delete {NOTEBOOK}")
        else:
            assert args[1:4] == ["workspace", "delete", FOLDER] and "--recursive" not in args
            assert not objects[CONTENTS]["objects"]
            delete(STATUS)

    workspace.api_client.do = read
    acl = RepairWorkspace(None, SyncedTables([], present=False)).acl
    workspace.pipelines = SimpleNamespace(
        get_permissions=lambda _: acl,
        delete=lambda pipeline: delete(f"/api/2.0/pipelines/{pipeline}"))
    monkeypatch.setattr(lifecycle, "_databricks_api_optional",
                        lambda *_: pytest.fail("unsafe optional CLI read"))
    monkeypatch.setattr(lifecycle, "_delete_round4_resources",
                        lambda *_: pytest.fail("unsafe shared CLI delete"))
    monkeypatch.setattr(lifecycle, "_run", command)
    return generation, order, objects, reads


def test_a_gone_project_still_gets_the_verified_pipeline_job_and_folder_cleanup(
    tmp_path, monkeypatch,
) -> None:
    generation, order, _, reads = _orphans(tmp_path, monkeypatch)
    report = GcpUninstall(INPUTS, generation).run(yes=True)
    assert [line for line in order if line.startswith("delete ")] == [
        f"delete {PIPELINE}", f"delete {JOB}", f"delete {NOTEBOOK}", f"delete {STATUS}"]
    # Full SDK preflight, ownership recheck, delete/readback and final census.
    assert reads.count(PIPELINE) == 7 and reads.count(STATUS) == reads.count(JOB) == 4
    assert not report.survivors and not generation.root.exists()


def _live_sync():
    manifest = _round4_manifest()
    names = lifecycle._round4_names(manifest)
    journal = []
    postgres = SyncedTables(journal, lingers=0)
    source = source_table()
    source.storage_location = source.storage_location.replace("r4-source", "r4/source")
    ws = RepairWorkspace(source, postgres)
    schemas = {}
    for key in ("online_schema", "storage_schema", "source_schema"):
        name = f"{names['catalog']}.{names[key]}"
        schemas[name] = {**ws.schema.as_dict(), "full_name": name, "schema_id": key}

    def tables(catalog_name, schema_name):
        if schema_name == names["online_schema"] and postgres.present:
            yield ws.sink
        if schema_name == names["source_schema"] and ws.source:
            yield ws.source

    def remove_schema(name, *, force):
        assert not force
        journal.append(("schema", name))
        del schemas[name]

    def remove_table(name):
        assert name == names["source_table"]
        journal.append(("source", name))
        ws.source = None

    ws.schemas = SimpleNamespace(
        get=lambda name: SimpleNamespace(as_dict=lambda: schemas[name]), delete=remove_schema)
    ws.tables.list = tables
    ws.tables.delete = remove_table
    return manifest, ws, schemas, journal


def test_owned_sync_then_orphan_pipeline_then_only_empty_schemas():
    manifest, ws, schemas, journal = _live_sync()
    gcp_uninstall._remove_round4_data(manifest, ws)
    assert [action for action, _ in journal if action != "get"] == [
        "delete", "pipeline", "source", "schema", "schema", "schema"]
    assert not schemas and manifest.round4 is not None


@pytest.mark.parametrize("when", ["before", "after-sync", "after-delete"])
def test_an_ambiguous_sdk_pipeline_answer_never_allows_further_cleanup(when):
    manifest, ws, schemas, journal = _live_sync()
    read = ws.api_client.do

    def ambiguous(method, path):
        if (when == "before" or (when == "after-sync" and ws.postgres.deleting)
                or (when == "after-delete" and ws.pipeline is None)):
            raise NotFound("Pipeline does not exist or is hidden")
        return read(method, path)

    ws.api_client.do = ambiguous
    with pytest.raises(NotFound, match="hidden"):
        gcp_uninstall._remove_round4_data(manifest, ws)
    assert (("pipeline", manifest.round4.pipeline_id) in journal) == (when == "after-delete")
    assert len(schemas) == 3 and ws.source


def test_a_pipeline_transferred_during_sync_is_not_deleted():
    manifest, ws, _, journal = _live_sync()

    def permissions(_):
        if ws.postgres.deleting:
            ws.acl.access_control_list[0].user_name = "other@example.com"
        return ws.acl

    ws.pipelines.get_permissions = permissions
    with pytest.raises(GcpSetupError, match="current owner"):
        gcp_uninstall._remove_round4_data(manifest, ws)
    assert ws.postgres.deleting and not any(action == "pipeline" for action, _ in journal)


@pytest.mark.parametrize("key", [
    "catalog_name", "owner", "created_by", "storage_root", "name", "properties",
])
def test_foreign_schema_evidence_is_an_explicit_refusal_before_sync_delete(key):
    manifest, ws, schemas, journal = _live_sync()
    next(iter(schemas.values()))[key] = (
        {"anti_demo_run_id": "another-run"} if key == "properties" else "another-installation")
    with pytest.raises(RuntimeError, match="Round 4"):
        gcp_uninstall._remove_round4_data(manifest, ws)
    assert not any(action != "get" for action, _ in journal)


def test_a_late_schema_replacement_blocks_removing_the_original_source():
    manifest, ws, schemas, journal = _live_sync()
    delete = ws.pipelines.delete

    def replace(pipeline):
        delete(pipeline)
        next(iter(schemas.values()))["schema_id"] = "replacement"

    ws.pipelines.delete = replace
    with pytest.raises(GcpSetupError, match="targets changed"):
        gcp_uninstall._remove_round4_data(manifest, ws)
    assert ws.source and len(schemas) == 3


@pytest.mark.parametrize("path", [PIPELINE, JOB, STATUS])
def test_an_orphan_that_survives_its_delete_blocks_archiving(tmp_path, monkeypatch, path) -> None:
    generation, order, _, _ = _orphans(tmp_path, monkeypatch, survives=path)
    failure = "still in the workspace and still billing" if path == PIPELINE else "not ALL GONE"
    with pytest.raises(RuntimeError, match=failure):
        GcpUninstall(INPUTS, generation).run(yes=True)
    assert f"delete {path}" in order and generation.manifest.exists()
    if path == PIPELINE:
        assert "destroy" not in order


@pytest.mark.parametrize("change", ["pipeline", "creator", "notebook", "folder"])
def test_the_orphan_must_be_exactly_the_installations_before_any_delete(
    tmp_path, monkeypatch, change,
) -> None:
    generation, order, objects, _ = _orphans(tmp_path, monkeypatch)
    if change == "pipeline":
        objects[PIPELINE]["creator_user_name"] = "someone@example.com"
    elif change == "creator":
        objects[JOB]["creator_user_name"] = "someone@example.com"
    elif change == "notebook":
        task = objects[JOB]["settings"]["tasks"][0]["notebook_task"]
        task["notebook_path"] = NOTEBOOK.replace(INSTALLATION, OTHER)
    else:
        objects[CONTENTS]["objects"].append({"path": f"{FOLDER}/other", "object_type": "FILE"})
    with pytest.raises(RuntimeError, match="Round 4"):
        GcpUninstall(INPUTS, generation).run(yes=True)
    assert not order and generation.manifest.exists()


def test_the_folder_is_checked_again_after_the_slow_lane_cleanup(tmp_path, monkeypatch) -> None:
    generation, order, objects, _ = _orphans(tmp_path, monkeypatch)
    remove_data = gcp_uninstall._remove_round4_data

    def changed(manifest, workspace):
        remove_data(manifest, workspace)
        objects[CONTENTS]["objects"].append({"path": f"{FOLDER}/other", "object_type": "FILE"})

    monkeypatch.setattr(gcp_uninstall, "_remove_round4_data", changed)
    with pytest.raises(GcpSetupError, match="unexpected contents"):
        GcpUninstall(INPUTS, generation).run(yes=True)
    assert "lanes" in order and f"delete {STATUS}" not in order
    assert generation.manifest.exists()


@pytest.mark.parametrize("path", [PIPELINE, JOB, STATUS])
def test_a_full_uninstall_checks_the_workspace_after_the_shared_cleanup(
    tmp_path, monkeypatch, path,
) -> None:
    manifest = sealed_rounds_manifest()
    manifest.round4.source_repair_job_id = "123"
    generation, order, workspace = _sealed_removal(tmp_path, monkeypatch, manifest)

    def read(method, url):
        if url == path and "round4 delete" in order:
            return {"still": "present"}
        return _no_round4(method, url)

    workspace.api_client.do = read
    with pytest.raises(GcpSetupError, match="1 resources of run .* survive: not ALL GONE"):
        GcpUninstall(INPUTS, generation).run(yes=True)
    assert generation.manifest.exists()


@pytest.mark.parametrize(("path", "live"), [
    (JOB_LIST, {"jobs": [{"job_id": 123, "settings": {"name": JOB_NAME}}]}),
    (STATUS, {"path": FOLDER, "object_type": "DIRECTORY"}),
    (TABLE, {"status": {"pipeline_id": "not-yet-sealed"}}),
])
def test_partial_setup_lists_the_candidate_and_refuses_to_guess_ownership(
    tmp_path, monkeypatch, path, live,
) -> None:
    generation, order, workspace = _removal_fakes(tmp_path, monkeypatch, gcp_manifest(),
                                                  projects_stand=False)
    workspace.api_client.do = lambda method, url: live if url == path else _no_round4(method, url)
    removal = GcpUninstall(INPUTS, generation)
    assert any(line.startswith("Round 4 ") for line in removal.run(yes=False).found)
    with pytest.raises(GcpSetupError, match="unsealed; ownership is unknown"):
        removal.run(yes=True)
    assert order == [] and generation.manifest.exists()


def test_an_unsealed_job_first_visible_at_the_final_read_blocks_archiving(
    tmp_path, monkeypatch,
) -> None:
    generation, order, workspace = _removal_fakes(tmp_path, monkeypatch, gcp_manifest(),
                                                  projects_stand=False)

    def read(method, path):
        if path != JOB_LIST:
            return _no_round4(method, path)
        name = JOB_NAME if "destroy" in order else f"{JOB_NAME}-not-ours"
        return {"jobs": [{"job_id": 123, "settings": {"name": name}}]}

    workspace.api_client.do = read
    with pytest.raises(GcpSetupError, match="1 resources of run .* survive: not ALL GONE"):
        GcpUninstall(INPUTS, generation).run(yes=True)
    assert "destroy" in order and generation.manifest.exists()


@pytest.mark.parametrize("answer", [NotFound("no list"), PermissionDenied("denied"),
                                    {"jobs": [], "has_more": True}, {"jobs": [{}]}])
def test_a_failed_or_incomplete_repair_job_search_cannot_prove_absence(
    tmp_path, monkeypatch, answer,
) -> None:
    generation, order, workspace = _removal_fakes(tmp_path, monkeypatch, gcp_manifest(),
                                                  projects_stand=False)

    def read(method, path):
        if path != JOB_LIST:
            return _no_round4(method, path)
        if isinstance(answer, Exception):
            raise answer
        return answer

    workspace.api_client.do = read
    with pytest.raises(GcpSetupError, match="Round 4 repair job"):
        GcpUninstall(INPUTS, generation).run(yes=True)
    assert order == [] and generation.manifest.exists()


@pytest.mark.parametrize(("sealed", "path", "answer", "code", "kind"), [
    (True, PIPELINE, (0, "{}", ""), 1, "round4_pipelines"),
    (True, JOB, (0, "{}", ""), 1, "round4_repair_jobs"),
    (True, STATUS, (0, "{}", ""), 1, "round4_repair_folders"),
    (True, PIPELINE, (1, "", "PERMISSION_DENIED"), 2, "round4_pipelines"),
    (True, JOB, (1, "", "Job not found or no permission"), 2, "round4_repair_jobs"),
    (False, TABLE, (0, "{}", ""), 1, "round4_synced_tables"),
    (False, STATUS, (0, "{}", ""), 1, "round4_repair_folders"),
    (False, JOB_LIST, (0, json.dumps({"jobs": [{"settings": {"name": JOB_NAME}}]}), ""),
     2, "round4_repair_jobs"),
    (False, JOB_LIST, (0, '{"jobs": [], "has_more": true}', ""), 2, "round4_repair_jobs"),
    (False, JOB_LIST, (0, "not JSON", ""), 2, "round4_repair_jobs"),
    (False, JOB_LIST, (1, "", "RESOURCE_DOES_NOT_EXIST"), 2, "round4_repair_jobs"),
])
def test_the_release_census_checks_round4_even_after_the_project_is_gone(
    tmp_path, sealed, path, answer, code, kind,
) -> None:
    plan = gone.plan_from_manifest(_round4_manifest() if sealed else gcp_manifest(), tmp_path)
    run, commands = _cli({path: answer})
    census = gone.Census()
    gone.databricks_census(plan, census, run=run)
    result, lines = gone.report(census)
    assert result == code and lines[-1] != "ALL GONE"
    assert any(line.startswith((f"LEFT  {kind} ", f"UNKNOWN {kind} ")) for line in lines)
    assert any(command[1:4] == ["api", "get", path] for command in commands)
