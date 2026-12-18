"""server/gcp_uninstall.py: the dry run lists only what is there and removes nothing; `--yes`
removes in the order the dependencies allow, asks again for what it removed, and declares ALL GONE
only when nothing of the run's is left.

The live `--yes` path against Google and a workspace is the release bar's (design section 13). This
holds its logic against fakes for the workspace, the Google API, Terraform and the Databricks CLI.
"""

from __future__ import annotations

import json
import re
import subprocess
from datetime import UTC, datetime
from pathlib import Path
from types import SimpleNamespace
from typing import Any

import pytest
from databricks.sdk.errors import BadRequest, NotFound, PermissionDenied
from databricks.sdk.service.jobs import JobPermissions
from test_gcp_api import PROJECT, REGION, client, error, ok, operation, patient, throttled
from test_gcp_lifecycle import sealed_round4
from test_gcp_manifest import cluster
from test_gcp_manifest import manifest as gcp_section
from test_manifest import _v7_round6
from test_manifest_v9 import INSTALLATION, gcp_manifest

from server import cli as cli_module
from server import gcp_lifecycle, gcp_uninstall, round6_lifecycle
from server.gcp_api import OPERATION_QUEUE_RETRY_SECONDS, GcpError, Response
from server.gcp_inventory import CLUSTER_TYPE, InventoryScope, NamedResource, Standing
from server.gcp_lanes_setup import history_table_full_name
from server.gcp_lifecycle import (
    GcpInputs,
    GcpSetupError,
    Generation,
    ProvisionRecord,
    inputs_from_manifest,
    new_provision_record,
    terraform_vars,
)
from server.gcp_spark import PARK_POLL_SECONDS, SparkBatchJob, SparkLaneError
from server.gcp_uninstall import (
    BACKUP_TYPE,
    BUCKET_PREFIXES,
    DESTROY_PASSWORD_PLACEHOLDER,
    INFRA_NAME_PREFIX,
    INFRA_NAT_ADDRESS_COUNT,
    INFRA_ROUND_KEYS,
    TERRAFORM_ROOT,
    GcpUninstall,
    delete_backups,
    delete_copies,
    destroy_infra,
    infra_cluster_names,
    infra_named_resources,
    inputs_from_provision_record,
    remove_lanes,
    run_clusters,
    secret_scope_name,
    still_standing,
    uc_object_names,
    unsealed_clusters,
    unsealed_scope,
)
from server.generation_lock import generation_lock_path, lock_is_held
from server.manifest import save_manifest

INPUTS = GcpInputs(databricks_profile="p", project_id="example-project", owner="o",
                   operator_cidr="192.0.2.10/32")
#: The fixture's run; its copies carry the shared deterministic ids.
RUN = "gcp-20261109-test"
R2_COPY = "adsc-gcp-20261109-test-alloydb"
R3_COPY = "adrc-gcp-20261109-test-alloydb"
#: The restore proofs `gcp_lifecycle.prove_restore` would name for the fixture's two clusters.
PROOFS = ("r2-src-proof", "r3-src-proof")
HOME = f"projects/{PROJECT}/locations/{REGION}"


class Missing(NotFound):
    """An explicit SDK not-found response."""


def _absent(*_args: Any, **_kwargs: Any) -> Any:
    raise Missing("does not exist")


def _project_reader(manifest, standing):
    def get(name):
        project = name.removeprefix("projects/")
        if project not in standing:
            raise NotFound(f"{name} does not exist")
        if manifest.round_environments:
            seals = [env.lakebase for env in manifest.round_environments.values()]
            seals.append(manifest.coordination_lakebase)
            uid = next(seal.project_uid for seal in seals if seal.project_id == project)
        else:
            uid = "new-project-uid"
        return SimpleNamespace(name=name, uid=uid, status=SimpleNamespace(project_id=project))

    return get


def _no_round4(method: str, path: str) -> Any:
    assert method == "GET"
    if path.startswith("/api/2.1/jobs/list?name="):
        return {"jobs": []}
    raise NotFound(path)


class Workspace:
    """Nothing in Unity Catalog, no secret scope, no App source: the state before a first install's
    Databricks side, and after an uninstall's."""

    def __init__(self) -> None:
        self.deleted: list[str] = []
        self.api_client = SimpleNamespace(do=_no_round4)
        self.postgres = SimpleNamespace(get_project=_absent, get_synced_table=_absent)
        self.tables = SimpleNamespace(get=_absent)
        self.schemas = SimpleNamespace(get=_absent)
        self.jobs = SimpleNamespace(get_permissions=_absent)
        for name in ("catalogs", "external_locations", "storage_credentials", "credentials",
                     "secrets", "workspace"):
            setattr(self, name, type(name, (), {
                "get": staticmethod(_absent), "get_credential": staticmethod(_absent),
                "list_secrets": staticmethod(_absent), "get_status": staticmethod(_absent),
                "delete": staticmethod(lambda *a, **k: self.deleted.append(str(a))),
            })())


def _generation(tmp_path, manifest) -> Generation:
    generation = Generation(tmp_path / ".anti-demo-gcp")
    generation.ensure()
    if not manifest.databricks.user:
        manifest.databricks.user = "operator@example.com"
    # A manifest is written only after a successful first apply. Even a retry after a
    # successful destroy still has the original variables and an empty current state.
    generation.tfvars.write_text(json.dumps({
        "run_id": manifest.run_id, "installation_id": manifest.installation_id,
        "project": manifest.gcp.project_id, "region": manifest.gcp.region,
        "zone": manifest.gcp.zone, "owner": manifest.owner,
        "storage_credential_service_account": manifest.gcp.storage_credential_service_account,
        "service_credential_service_account": manifest.gcp.app_service_account,
    }))
    generation.state.write_text('{"version": 4, "resources": []}')
    save_manifest(manifest, generation.manifest)
    return generation


def _record(generation: Generation, **record: Any) -> None:
    generation.app_record.write_text(json.dumps(record), encoding="utf-8")


def backup(name: str, of: str, created: str, *, run: str | None = None,
           kind: str = "AUTOMATED") -> dict[str, Any]:
    """An AlloyDB backup as AlloyDB's list answers it (the live list's fields, 2026-11-11): an
    automated one carries the labels `infra/gcp/alloydb.tf` gives it, a continuous one none."""

    labels = {"labels": {"anti-demo-run-id": run, "managed-by": "terraform"}} if run else {}
    return {"name": f"{HOME}/backups/{name}", "clusterName": f"{HOME}/clusters/{of}",
            "uid": f"uid-{name}", "clusterUid": f"uid-{of}",
            "createTime": created, "type": kind, "state": "READY", **labels}


def batch(name: str, state: str) -> dict[str, Any]:
    """A Serverless Spark batch of the run as Dataproc's list answers it."""

    return {"name": f"{HOME}/batches/{name}", "state": state,
            "operation": f"projects/{PROJECT}/regions/{REGION}/operations/run-{name}",
            "labels": {"anti-demo-run-id": RUN, "anti-demo-round": name[2:4]}}


def test_a_dry_run_lists_only_what_is_there_and_removes_nothing(tmp_path, monkeypatch) -> None:
    manifest = gcp_manifest()
    generation = _generation(tmp_path, manifest)
    _record(generation, name="lakebase-anti-demo", created=True, client_id="app-client")
    workspace = Workspace()
    api, transport, _ = client([("GET", "/backups?", ok({"backups": [
        backup("automated-bkp-1", "r2-src", "2026-11-11T06:01:19Z", run=RUN),
        backup("contin-bkp-1", "r2-src", "2026-11-10T17:00:37Z", kind="CONTINUOUS"),
        backup("contin-bkp-theirs", "someone-elses", "2026-11-10T17:00:37Z", kind="CONTINUOUS"),
    ]}))])
    monkeypatch.setattr("databricks.sdk.WorkspaceClient", lambda **_k: workspace)
    monkeypatch.setattr(gcp_uninstall, "gcp_client", lambda _inputs, _manifest: api)
    monkeypatch.setattr(gcp_uninstall, "_direct_residue", lambda *a, **kw: [])
    monkeypatch.setattr(gcp_uninstall, "inventory", lambda _api, _scope: [
        Standing("r2-src", CLUSTER_TYPE, "run label"),
        Standing("automated-bkp-1", BACKUP_TYPE, "run label")])
    present = {manifest.round_lakebase(1).project_id}
    workspace.postgres.get_project = _project_reader(manifest, present)
    report = GcpUninstall(INPUTS, generation).run(yes=False)
    assert report.found == [
        "Databricks App lakebase-anti-demo",
        f"Lakebase project {manifest.round_lakebase(1).project_id}",
        "GCP alloydb.googleapis.com/Cluster r2-src",
        "GCP alloydb.googleapis.com/Backup automated-bkp-1",
        # The search can't find a backup with no label, and `--yes` deletes it, so it is listed.
        "GCP alloydb.googleapis.com/Backup contin-bkp-1",
    ]
    assert report.removed == [] and workspace.deleted == []
    assert [method for method, _, _ in transport.calls] == ["GET"]  # one read, and nothing else
    assert generation.manifest.exists()


def test_the_uninstaller_takes_the_settings_its_installation_sealed(tmp_path) -> None:
    # The Azure cleanup once refused to run because it read the installer's environment, which
    # only bootstrap.sh exports; the settings are the manifest's.
    manifest = gcp_manifest()
    generation = Generation(tmp_path / ".anti-demo-gcp")
    generation.ensure()
    generation.tfvars.write_text(
        json.dumps({"zone": "us-west1-b", "lease_date_label": "removeafter"}), encoding="utf-8")
    _record(generation, name="anti-demo-test", created=True, client_id="app-client")
    inputs = inputs_from_manifest(manifest, generation)
    assert inputs.databricks_profile == manifest.databricks.profile
    assert (inputs.project_id, inputs.zone) == ("example-project", "us-west1-b")
    assert inputs.operator_cidr == manifest.gcp.operator_cidr
    assert (inputs.lease_date_label, inputs.app_name) == ("removeafter", "anti-demo-test")


def test_unity_catalog_names_come_from_the_seal_or_else_from_the_run_id() -> None:
    sealed = gcp_manifest(gcp=gcp_section(unity_catalog={
        "storage_credential": "anti_demo_x_uc", "catalog": "anti_demo_x",
        "app_service_credential": "anti_demo_x_app",
        "external_locations": {"r4_source": "anti_demo_x_r4_source"}}))
    assert uc_object_names(sealed) == {
        "catalog": "anti_demo_x", "storage_credential": "anti_demo_x_uc",
        "app_service_credential": "anti_demo_x_app",
        "external_locations": {"r4_source": "anti_demo_x_r4_source"}}
    # An install that stopped before sealing Unity Catalog may have made any of these; each is
    # asked for by name before it is touched.
    derived = uc_object_names(gcp_manifest())
    assert derived["catalog"] == "anti_demo_gcp_20261109_test"
    assert derived["storage_credential"] == "anti_demo_gcp_20261109_test_uc"
    assert derived["app_service_credential"] == "anti_demo_gcp_20261109_test_app"
    assert set(derived["external_locations"]) == set(BUCKET_PREFIXES)
    assert derived["external_locations"]["uc_managed"] == "anti_demo_gcp_20261109_test_uc_managed"


def test_the_secret_scope_is_named_as_the_deploy_names_it() -> None:
    try:
        from server.gcp_deploy import secret_scope_name as deploy_scope_name
    except ImportError:
        expected = "lakebase-anti-demo-gcp-20260101-0000-0000"
    else:
        expected = deploy_scope_name("lakebase-anti-demo", "gcp-20260101-0000-0000")
    assert secret_scope_name("lakebase-anti-demo", "gcp-20260101-0000-0000") == expected


def _terraform(outcomes: list[subprocess.CompletedProcess[str] | None]) -> tuple[Any, list[Any]]:
    """A `subprocess.run` that answers `terraform init` with success and each destroy with the next
    outcome, recording every call."""

    calls: list[tuple[list[str], dict[str, Any]]] = []

    def run(args: list[str], **kwargs: Any) -> subprocess.CompletedProcess[str]:
        calls.append((args, kwargs))
        if args[1] == "init":
            return subprocess.CompletedProcess(args, 0, "", "")
        outcome = outcomes.pop(0)
        if outcome is None or not outcome.returncode:
            path = next(arg.split("=", 1)[1] for arg in args if arg.startswith("-var-file="))
            _rotate_state(Generation(Path(path).parent))
        return outcome or subprocess.CompletedProcess(args, 0, "", "")

    return run, calls


def _rotate_state(generation: Generation) -> None:
    if generation.state.exists():
        gcp_uninstall.state_backup(generation).write_bytes(generation.state.read_bytes())
        generation.state.write_text('{"version": 4, "resources": []}')


def test_the_destroy_runs_from_the_generation_with_the_password_terraform_requires(
    tmp_path,
) -> None:
    generation = _generation(tmp_path, gcp_manifest())
    generation.admin_password.write_text("correct-horse-battery-staple\n", encoding="utf-8")
    run, calls = _terraform([None])
    assert destroy_infra(generation, run=run, sleep=lambda _s: None, echo=lambda _l: None) is True
    (init, init_options), (destroy, destroy_options) = calls
    assert init[:2] == ["terraform", "init"]
    assert f"-backend-config=path={generation.state}" in init and "-reconfigure" in init
    assert destroy[:2] == ["terraform", "destroy"]
    assert {"-auto-approve", "-input=false", f"-var-file={generation.tfvars}"} <= set(destroy)
    assert destroy_options["cwd"] == TERRAFORM_ROOT
    # The ephemeral, required variable: Terraform evaluates the configuration on a destroy too.
    assert destroy_options["env"]["TF_VAR_alloydb_password"] == "correct-horse-battery-staple"
    assert destroy_options["env"]["TF_IN_AUTOMATION"] == "1"
    assert "TF_VAR_alloydb_password" not in __import__("os").environ


def test_without_a_password_file_the_destroy_still_satisfies_the_variable(tmp_path) -> None:
    # An install that stopped before writing one: the destroy sends the value nowhere.
    generation = _generation(tmp_path, gcp_manifest())
    run, calls = _terraform([None])
    destroy_infra(generation, run=run, sleep=lambda _s: None, echo=lambda _l: None)
    assert calls[1][1]["env"]["TF_VAR_alloydb_password"] == DESTROY_PASSWORD_PLACEHOLDER
    assert 16 <= len(DESTROY_PASSWORD_PLACEHOLDER) <= 128


def test_no_state_means_nothing_to_destroy(tmp_path) -> None:
    generation = Generation(tmp_path / ".anti-demo-gcp")
    generation.ensure()
    run, calls = _terraform([])
    said: list[str] = []
    assert destroy_infra(generation, run=run, sleep=lambda _s: None, echo=said.append) is False
    assert calls == [] and said == ["SKIP  infra/gcp: no Terraform state in the generation, "
                                    "nothing to destroy"]


def test_the_destroy_is_asked_again_only_for_refusals_a_second_run_gets_past(tmp_path) -> None:
    generation = _generation(tmp_path, gcp_manifest())
    held = subprocess.CompletedProcess(
        ["terraform"], 1, "",
        "│ Error: Error when reading or editing Network: googleapi: Error 400: The network "
        "resource 'projects/example-project/global/networks/n' is already being used by "
        "'projects/example-project/global/addresses/psa', resourceInUseByAnotherResource\n")
    run, calls = _terraform([held, None])
    slept: list[float] = []
    assert destroy_infra(generation, run=run, sleep=slept.append, echo=lambda _l: None) is True
    assert slept == [gcp_uninstall.DESTROY_RETRY_SECONDS]
    assert [args[1] for args, _ in calls] == ["init", "destroy", "destroy"]

    refused = subprocess.CompletedProcess(
        ["terraform"], 1, "", "│ Error: googleapi: Error 403: Permission denied on resource\n")
    run, calls = _terraform([refused, None])
    with pytest.raises(GcpSetupError, match="terraform destroy failed"):
        destroy_infra(generation, run=run, sleep=lambda _s: None, echo=lambda _l: None)
    assert [args[1] for args, _ in calls] == ["init", "destroy"]


def _no_proofs() -> list[tuple[str, str, Response]]:
    return [("GET", f"/clusters/{proof}", Response(404, None, {})) for proof in PROOFS]


def _restored(name: str) -> dict[str, Any]:
    labels = {"anti-demo-run-id": RUN, "owner": "operator_at_example_com",
              "expires-at": "1790000000"}
    if name in PROOFS:
        labels.update({"managed-by": "terraform", "anti-demo-purpose": "restore-proof"})
    else:
        labels.update({"managed-by": "lakebase-anti-demo-round-2",
                       "safe-change-provider": "alloydb",
                       "safe-change-source-id": "r2-src" if name == R2_COPY else "r3-src"})
        if name == R3_COPY:
            labels["anti-demo-contract"] = "recovery-v1"
    return {"name": f"{HOME}/clusters/{name}", "state": "READY", "labels": labels,
            "uid": f"uid-{name}", "clusterType": "PRIMARY"}


def _copy_primary(name: str) -> dict[str, Any]:
    return {"name": f"{HOME}/clusters/{name}/instances/{name}-primary",
            "state": "READY", "labels": _restored(name)["labels"],
            "uid": f"uid-{name}-primary", "instanceType": "PRIMARY"}


def _copy_reads(name: str, *, state: str = "READY") -> list[tuple[str, str, Response]]:
    copy = _restored(name)
    primary = _copy_primary(name)
    return [("GET", f"/clusters/{name}", ok({**copy, "state": state})),
            ("GET", f"/clusters/{name}/instances", ok({"instances": [primary]}))]


@pytest.mark.parametrize("name", [R2_COPY, R3_COPY, PROOFS[0]])
@pytest.mark.parametrize("change", [
    "wrong-name", "project", "region", "no-labels", "anti-demo-run-id", "owner", "managed-by",
    "anti-demo-round", "anti-demo-purpose", "no-uid",
])
def test_a_copy_name_is_not_authority_to_delete_a_foreign_cluster(name, change):
    live = _restored(name)
    if change == "wrong-name":
        live["name"] += "-other"
    elif change == "project":
        live["name"] = live["name"].replace(PROJECT, "another-project")
    elif change == "region":
        live["name"] = live["name"].replace(REGION, "us-east4")
    elif change == "no-labels":
        del live["labels"]
    elif change == "no-uid":
        del live["uid"]
    else:
        live["labels"][change] = "different"
    api, transport, _ = client([
        ("GET", f"/clusters/{name}", ok(live)),
        *(("GET", f"/clusters/{copy}", Response(404, None, {}))
          for copy in (R2_COPY, R3_COPY) if copy != name),
    ])
    with pytest.raises(GcpSetupError, match="ownership"):
        delete_copies(api, gcp_manifest())
    assert all(method == "GET" for method, *_ in transport.calls)


@pytest.mark.parametrize("policy", [{}, {"anti-demo-contract": "foreign"}])
@pytest.mark.parametrize("label", ["safe-change-source-id", "safe-change-provider",
                                   "anti-demo-contract"])
def test_a_recovery_copy_with_a_conflicting_adapter_contract_is_not_deleted(label, policy):
    live = _restored(R3_COPY)
    live["labels"][label] = "foreign"
    api, transport, _ = client([("GET", f"/clusters/{R3_COPY}", ok(live))])
    with pytest.raises(GcpSetupError, match="ownership"):
        delete_copies(api, gcp_manifest(gcp=gcp_section(policy_labels=policy)))
    assert all(method == "GET" for method, *_ in transport.calls)


@pytest.mark.parametrize(("settings", "value"), [
    ({"policy_labels": {"anti-demo-contract": "legacy"}}, "legacy"),
    ({"lease_date_label": "anti-demo-contract"}, "2026-11-12"),
])
def test_uninstall_recognizes_legacy_contract_values_only_on_round_two(settings, value):
    manifest = gcp_manifest(gcp=gcp_section(**settings))
    script = []
    for copy, contract in ((R3_COPY, "recovery-v1"), (R2_COPY, value)):
        live, primary = _restored(copy), _copy_primary(copy)
        for row in (live, primary):
            row["labels"]["anti-demo-contract"] = contract
            row["labels"]["expires-at"] = str(int(manifest.expires_at.timestamp()))
        path = f"/clusters/{copy}"
        script.extend([
            ("GET", path, ok(live)), ("GET", f"{path}/instances", ok({"instances": [primary]})),
            ("DELETE", f"{path}?force=true", ok(operation("del", done=True, response={}))),
            ("GET", path, Response(404, None, {})),
        ])
    api, transport, _ = client([*script, *_no_proofs()])
    assert delete_copies(api, manifest) == [R3_COPY, R2_COPY]
    assert not transport.script


@pytest.mark.parametrize("change", ["owner", "name", "extra", "more"])
def test_a_cascading_delete_needs_the_exact_owned_primary(change):
    live = _restored(R3_COPY)
    primary = _copy_primary(R3_COPY)
    listing = {"instances": [primary]}
    if change == "owner":
        primary["labels"]["owner"] = "someone-else"
    elif change == "name":
        primary["name"] += "-other"
    elif change == "extra":
        listing["instances"].append({"name": "another-primary"})
    else:
        listing["nextPageToken"] = "more"
    api, transport, _ = client([
        ("GET", f"/clusters/{R3_COPY}", ok(live)),
        ("GET", f"/clusters/{R3_COPY}/instances", ok(listing)),
    ])
    with pytest.raises(GcpSetupError):
        delete_copies(api, gcp_manifest())
    assert all(method == "GET" for method, *_ in transport.calls)


@pytest.mark.parametrize("refused", [error(409, "ABORTED", "unable to queue"), throttled("9")])
@pytest.mark.parametrize("change", ["run", "cluster uid", "primary uid"])
def test_a_queue_or_throttle_retry_rechecks_the_copy_it_would_actually_delete(refused, change):
    replacement = _restored(R3_COPY)
    reads = []
    if change == "run":
        replacement["labels"]["anti-demo-run-id"] = "another-run"
    elif change == "cluster uid":
        replacement["uid"] = "new-cluster"
    else:
        primary = {**_copy_primary(R3_COPY), "uid": "new-primary"}
        reads.append(("GET", f"/clusters/{R3_COPY}/instances", ok({"instances": [primary]})))
    api, transport, waits, _ = patient([
        *_copy_reads(R3_COPY),
        ("DELETE", f"/clusters/{R3_COPY}?force=true", refused),
        ("GET", f"/clusters/{R3_COPY}", ok(replacement)),
        *reads,
    ], (60,))
    slept = []
    with pytest.raises(GcpSetupError, match="ownership"):
        delete_copies(api, gcp_manifest(), sleep=slept.append)
    assert slept == [9 if refused.status == 429 else OPERATION_QUEUE_RETRY_SECONDS]
    assert not waits and not transport.script
    assert [method for method, *_ in transport.calls].count("DELETE") == 1


def test_a_retry_uses_the_current_etag_and_does_not_cascade_over_an_empty_copy():
    path = f"/clusters/{R3_COPY}"
    api, transport, _ = client([
        *_copy_reads(R3_COPY),
        ("DELETE", f"{path}?force=true", throttled()),
        ("GET", path, ok({**_restored(R3_COPY), "etag": "current"})),
        ("GET", f"{path}/instances", ok({})),
        ("DELETE", f"{path}?etag=current", ok(operation("del", done=True, response={}))),
        ("GET", path, Response(404, None, {})),
        ("GET", f"/clusters/{R2_COPY}", Response(404, None, {})),
        *_no_proofs(),
    ])
    assert delete_copies(api, gcp_manifest(), sleep=lambda _: None) == [R3_COPY]
    assert not transport.script
    sends = [url for method, url, _ in transport.calls if method == "DELETE"]
    assert len(sends) == 2 and "force" not in sends[1]


def test_a_successful_operation_with_a_copy_still_present_is_not_absence():
    api, _, _ = client([
        *_copy_reads(R3_COPY),
        ("DELETE", f"/clusters/{R3_COPY}", ok(operation("del", done=True, response={}))),
        ("GET", f"/clusters/{R3_COPY}", ok(_restored(R3_COPY))),
    ])
    with pytest.raises(GcpSetupError, match="still exists"):
        delete_copies(api, gcp_manifest())


def test_a_copy_already_deleting_is_only_waited_out():
    api, transport, _ = client([
        ("GET", f"/clusters/{R3_COPY}", ok({**_restored(R3_COPY), "state": "DELETING"})),
        ("GET", f"/clusters/{R3_COPY}", Response(404, None, {})),
        ("GET", f"/clusters/{R2_COPY}", Response(404, None, {})),
        *_no_proofs(),
    ])
    assert delete_copies(api, gcp_manifest(), sleep=lambda _: None) == []
    assert not transport.script and all(method == "GET" for method, *_ in transport.calls)


def test_copies_are_deleted_by_their_one_name_each_and_waited_for() -> None:
    api, transport, _ = client([
        *_copy_reads(R2_COPY),
        ("DELETE", f"/clusters/{R2_COPY}?force=true", ok(operation("del"))),
        ("GET", "/operations/del", ok(operation("del", done=True, response={}))),
        ("GET", f"/clusters/{R2_COPY}", Response(404, None, {})),
        ("GET", f"/clusters/{R3_COPY}", Response(404, None, {})),
        *_no_proofs(),
    ])
    assert delete_copies(api, gcp_manifest(), echo=lambda _l: None) == [R2_COPY]
    deletes = [url for method, url, _ in transport.calls if method == "DELETE"]
    assert len(deletes) == 1 and f"{R2_COPY}?force=true" in deletes[0]
    # Nothing is ever asked for under a name built from the source cluster, but its restore proof.
    assert not any("-copy" in url for _, url, _ in transport.calls)
    assert not transport.script


def test_a_restore_proof_the_installer_never_deleted_goes_with_the_copies() -> None:
    # An install that stopped mid-proof leaves a labeled cluster that holds the peering, and
    # Terraform never made it: nothing else would remove it.
    api, transport, _ = client([
        ("GET", f"/clusters/{R2_COPY}", Response(404, None, {})),
        ("GET", f"/clusters/{R3_COPY}", Response(404, None, {})),
        ("GET", "/clusters/r2-src-proof", ok(_restored(PROOFS[0]))),
        ("DELETE", "/clusters/r2-src-proof", ok(operation("del-proof"))),
        ("GET", "/operations/del-proof", ok(operation("del-proof", done=True, response={}))),
        ("GET", "/clusters/r2-src-proof", Response(404, None, {})),
        ("GET", "/clusters/r3-src-proof", Response(404, None, {})),
    ])
    assert delete_copies(api, gcp_manifest(), echo=lambda _l: None) == ["r2-src-proof"]
    assert all("force=true" not in url for _, url, _ in transport.calls)
    assert not transport.script


def test_a_copy_still_being_restored_is_deleted_once_alloydb_will_queue_it() -> None:
    # A copy whose restore or primary is still being made refuses a second operation with
    # ABORTED, as an instance does (FINDINGS 26): nothing ran, so the delete is sent again.
    slept: list[float] = []
    api, transport, _ = client([
        ("GET", f"/clusters/{R3_COPY}", Response(404, None, {})),
        *_copy_reads(R2_COPY, state="CREATING"),
        ("DELETE", f"/clusters/{R2_COPY}?force=true",
         error(409, "ABORTED", "unable to queue the operation")),
        *_copy_reads(R2_COPY),
        ("DELETE", f"/clusters/{R2_COPY}?force=true", ok(operation("del"))),
        ("GET", "/operations/del", ok(operation("del", done=True, response={}))),
        ("GET", f"/clusters/{R2_COPY}", Response(404, None, {})),
        *_no_proofs(),
    ])
    assert delete_copies(api, gcp_manifest(), echo=lambda _l: None, sleep=slept.append,
                         clock=lambda: 0.0) == [R2_COPY]
    assert slept == [OPERATION_QUEUE_RETRY_SECONDS] and not transport.script
    refused, _, _ = client([
        ("GET", f"/clusters/{R3_COPY}", Response(404, None, {})),
        *_copy_reads(R2_COPY),
        ("DELETE", f"/clusters/{R2_COPY}?force=true", error(403, "PERMISSION_DENIED", "denied")),
    ])
    with pytest.raises(GcpError, match="PERMISSION_DENIED"):
        delete_copies(refused, gcp_manifest(), echo=lambda _l: None, sleep=slept.append,
                      clock=lambda: 0.0)
    assert slept == [OPERATION_QUEUE_RETRY_SECONDS]  # only a refusal to queue is sent again


def test_a_backup_is_the_runs_by_its_label_or_by_the_name_of_one_of_its_clusters() -> None:
    # The union includes Terraform's exact IDs even before the second apply reseals the manifest.
    # Both fixtures have the same installation ID and eight-character run stem.
    assert run_clusters(gcp_manifest()) == {
        "r2-src", "r3-src", *PROOFS, R2_COPY, R3_COPY, *TERRAFORM_CLUSTERS.values(),
    }


@pytest.mark.parametrize("prefix", ["team", "long-project-name", "exampleteam-demo"])
def test_the_first_seal_recovers_an_unrecorded_terraform_prefix_even_after_destroy(
    tmp_path, monkeypatch, prefix,
):
    from test_gcp_release_bar import gone

    # Replace only the prefix on Terraform's evaluated names, including a truncation at '-'.
    def renamed(name):
        return prefix[:12] + name[len(INFRA_NAME_PREFIX[:12]):]

    name = renamed(TERRAFORM_INSTALLATION_NAME)
    ids = {key: renamed(value) for key, value in TERRAFORM_CLUSTERS.items()}
    manifest = gcp_manifest(gcp=gcp_section(
        network=name, bucket=name,
        clusters={"r2": cluster(ids["r2"], 2), "r3": cluster(ids["r3"], 3)}))
    generation, order, _ = _removal_fakes(tmp_path, monkeypatch, manifest, projects_stand=False)
    generation.tfvars.write_text(json.dumps({"run_id": RUN, "installation_id": INSTALLATION,
                                              "region": REGION, "project": PROJECT}))
    generation.state.write_text(json.dumps({"resources": [
        _resource("google_alloydb_cluster", {"cluster_id": ids["r6"],
                                              "id": f"{HOME}/clusters/{ids['r6']}"}),
    ]}))
    monkeypatch.setenv("TF_VAR_name_prefix", "unrelated")
    GcpUninstall(INPUTS, generation).run(yes=False)
    assert not order
    generation.state.write_text('{"resources":[]}')
    plan = gone.plan_from_manifest(manifest, generation.root)
    assert not plan.problems
    assert set(ids.values()) <= plan.clusters == run_clusters(manifest)
    assert plan.clusters.isdisjoint(TERRAFORM_CLUSTERS.values())
    generation.tfvars.write_text('{"name_prefix":"unrelated"}')
    with pytest.raises(GcpSetupError, match="name_prefix"):
        GcpUninstall(INPUTS, generation).run(yes=True)
    assert not order and gone.plan_from_manifest(manifest, generation.root).problems


def test_current_environment_and_state_alone_cannot_authorize_another_prefix(
    tmp_path, monkeypatch,
):
    generation, order, _ = _removal_fakes(tmp_path, monkeypatch, gcp_manifest(),
                                          projects_stand=False)
    monkeypatch.setenv("TF_VAR_name_prefix", "other")
    name = infra_cluster_names(RUN, INSTALLATION, name_prefix="other")["r6"]
    generation.state.write_text(json.dumps({"resources": [
        _resource("google_alloydb_cluster", {"cluster_id": name}),
    ]}))
    with pytest.raises(GcpSetupError, match="ownership cannot be verified"):
        GcpUninstall(INPUTS, generation).run(yes=True)
    assert not order


def _deleted(name: str) -> list[tuple[str, str, Response]]:
    """A backup's delete, answered with an operation that one poll finds done."""

    return [("DELETE", f"/backups/{name}", ok(operation(f"del-{name}"))),
            ("GET", f"/operations/del-{name}",
             ok(operation(f"del-{name}", done=True, response={})))]


def _backup_read(item: dict[str, Any]) -> tuple[str, str, Response]:
    return ("GET", item["name"], ok(item))


@pytest.mark.parametrize("change", ["foreign-manager", "name", "source", "replacement", "labels"])
def test_an_unverified_backup_or_replacement_blocks_delete(change):
    item = backup("b-mine", "r2-src", "2026-11-11T06:00:00Z", run=RUN)
    if change == "name":
        item["name"] = item["name"].replace(PROJECT, "other-project")
    elif change == "source":
        item["clusterName"] = item["clusterName"].replace(REGION, "us-east4")
    elif change == "foreign-manager":
        item["labels"]["managed-by"] = "another-tool"
    elif change == "labels":
        item["labels"] = []
    replacement = {**item, "labels": {"anti-demo-run-id": "not-ours"}}
    api, transport, _ = client([("GET", "/backups?", ok({"backups": [item]})),
                                _backup_read(replacement)])
    with pytest.raises(GcpSetupError):
        delete_backups(api, gcp_manifest())
    assert all(method == "GET" for method, *_ in transport.calls)


def test_raw_or_mutated_lists_do_not_authorize_backup_deletion():
    item = backup("b-mine", "r2-src", "2026-11-11T06:00:00Z", run=RUN)
    api, transport, _ = client([("GET", "/backups?", ok({"backups": [item]}))])
    selection = gcp_uninstall.run_backups(api, gcp_manifest())
    with pytest.raises(GcpSetupError, match="selection"):
        gcp_uninstall.delete_listed_backups(api, REGION, [item])
    selection[0]["labels"]["anti-demo-run-id"] = "another-run"
    with pytest.raises(GcpSetupError, match="selection"):
        gcp_uninstall.delete_listed_backups(api, REGION, selection)
    assert len(transport.calls) == 1


def test_the_runs_backups_go_newest_first_each_awaited_and_no_one_elses_is_touched() -> None:
    listing = [
        backup("automated-bkp-r2-old", "r2-src", "2026-11-10T06:01:12.902419897Z", run=RUN),
        backup("contin-bkp-r2", "r2-src", "2026-11-10T17:00:37.675007520Z", kind="CONTINUOUS"),
        backup("automated-bkp-r2-new", "r2-src", "2026-11-11T06:01:19.572318489Z", run=RUN),
        backup("automated-bkp-r3", "r3-src", "2026-11-11T06:01:19.667214322Z", run=RUN),
        # A copy left standing gets AlloyDB's own continuous backups, labeled with nothing.
        backup("contin-bkp-copy", R2_COPY, "2026-11-10T23:00:37Z", kind="CONTINUOUS"),
        # Another run's, by its label, and a stranger's, by its cluster: neither is this run's.
        backup("automated-bkp-theirs", "theirs-r2", "2026-11-11T06:00:00Z", run="gcp-other-run"),
        backup("contin-bkp-stranger", "someone-elses", "2026-11-11T07:00:00Z", kind="CONTINUOUS"),
    ]
    ours = ("contin-bkp-copy", "automated-bkp-r2-new", "automated-bkp-r3", "contin-bkp-r2",
            "automated-bkp-r2-old")
    api, transport, _ = client([("GET", "/backups?", ok({"backups": listing})),
                                *(_backup_read(item) for item in listing[:5]),
                                *(call for name in ours for call in _deleted(name))])
    said: list[str] = []
    assert delete_backups(api, gcp_manifest(), echo=said.append) == list(ours)
    calls = [f"{method} {url.rsplit('/', 1)[-1]}" for method, url, _ in transport.calls]
    # The chains side by side, each cluster's newest first, each delete waited out before the
    # next of its cluster is sent: Google refuses one a later incremental backup still needs.
    assert [call for call in calls if call.startswith("DELETE")] == [
        f"DELETE {name}" for name in ours]
    assert calls.index("GET del-automated-bkp-r2-new") < calls.index("DELETE contin-bkp-r2")
    assert calls.index("GET del-contin-bkp-r2") < calls.index("DELETE automated-bkp-r2-old")
    assert not transport.script  # every delete followed to its end
    assert said == [f"DELETE AlloyDB backup {name}" for name in ours]


def test_a_backup_already_gone_is_gone_and_one_google_keeps_is_named_while_the_rest_go() -> None:
    needed = (f"Backup {HOME}/backups/b-kept is needed by a later backup")
    listing = [
        backup("b-gone", "r2-src", "2026-11-11T06:00:00Z", run=RUN),
        backup("b-vanished", "r3-src", "2026-11-11T06:00:00Z", run=RUN),
        backup("b-kept", "r3-src", "2026-11-10T06:00:00Z", run=RUN),
        backup("b-refused", R2_COPY, "2026-11-10T23:00:00Z", kind="CONTINUOUS"),
    ]
    api, transport, _ = client([
        ("GET", "/backups?", ok({"backups": listing})),
        *(_backup_read(item) for item in listing),
        ("DELETE", "/backups/b-refused", error(400, "FAILED_PRECONDITION", "managed by a plan")),
        ("DELETE", "/backups/b-gone", Response(404, None, {})),
        # A delete whose operation failed, but a read finds no backup: gone all the same.
        ("DELETE", "/backups/b-vanished", ok(operation("del-vanished"))),
        ("GET", "/operations/del-vanished", ok(operation(
            "del-vanished", done=True, error={"code": 5, "message": "not found"}))),
        ("GET", "/backups/b-vanished", Response(404, None, {})),
        ("DELETE", "/backups/b-kept", ok(operation("del-kept"))),
        ("GET", "/operations/del-kept", ok(operation(
            "del-kept", done=True, error={"code": 9, "message": needed}))),
        ("GET", "/backups/b-kept", ok(backup("b-kept", "r3-src", "2026-11-10T06:00:00Z"))),
    ])
    said: list[str] = []
    assert delete_backups(api, gcp_manifest(), echo=said.append) == ["b-gone", "b-vanished"]
    warnings = [line for line in said if line.startswith("WARN")]
    assert warnings == [
        "WARN  AlloyDB backup b-refused was not deleted: FAILED_PRECONDITION: managed by a plan",
        "WARN  AlloyDB backup b-kept was not deleted: 9: Backup projects/<project>/locations/"
        "us-west1/backups/b-kept is needed by a later backup"]
    assert not transport.script


def test_a_backup_delete_out_of_time_and_unreadable_after_is_never_called_gone() -> None:
    clock = [0.0]
    item = backup("b-slow", "r2-src", "2026-11-11T06:00:00Z", run=RUN)
    api, _, _ = client([
        ("GET", "/backups?", ok({"backups": [item]})), _backup_read(item),
        ("DELETE", "/backups/b-slow", ok(operation("del-slow"))),
        ("GET", "/operations/del-slow", ok(operation("del-slow"))),
        ("GET", "/backups/b-slow", error(403, "PERMISSION_DENIED", "alloydb.backups.get denied")),
    ], clock=clock)
    api._sleep = lambda _seconds: clock.__setitem__(0, clock[0] + 600.0)
    said: list[str] = []
    # Nothing raised: ALL GONE counts the backup if it stands, and reads it again.
    assert delete_backups(api, gcp_manifest(), echo=said.append) == []
    assert said[-1] == "WARN  AlloyDB backup b-slow was still being deleted after 600s"


def test_a_backup_delete_alloydb_refuses_to_queue_is_sent_again() -> None:
    item = backup("automated-bkp-1", "r2-src", "2026-11-11T06:00:00Z", run=RUN)
    api, transport, _ = client([
        ("GET", "/backups?", ok({"backups": [item]})),
        _backup_read({**item, "etag": "a/b+c="}),
        ("DELETE", "/backups/automated-bkp-1?etag=a%2Fb%2Bc%3D",
         error(409, "ABORTED", "unable to queue")),
        _backup_read({**item, "etag": "new"}),
        *_deleted("automated-bkp-1"),
    ])
    assert delete_backups(api, gcp_manifest(), echo=lambda _l: None) == ["automated-bkp-1"]
    assert [method for method, _, _ in transport.calls] == [
        "GET", "GET", "DELETE", "GET", "DELETE", "GET"]
    assert transport.calls[4][1].endswith("/automated-bkp-1?etag=new") and not transport.script


@pytest.mark.parametrize("refused", [
    error(409, "ABORTED", "unable to queue"), OSError("lost acknowledgement"),
    error(503, "UNAVAILABLE", "gateway"), Response(401, None, {}), throttled(),
])
def test_no_retry_deletes_a_replacement_even_with_the_same_run_and_source(refused):
    item = backup("b-mine", "r2-src", "2026-11-11T06:00:00Z", run=RUN)
    api, transport, _ = client([
        ("GET", "/backups?", ok({"backups": [item]})), _backup_read(item),
        ("DELETE", item["name"], refused), _backup_read({**item, "uid": "replacement"}),
    ])
    with pytest.raises(GcpSetupError, match="identity"):
        delete_backups(api, gcp_manifest())
    assert [method for method, *_ in transport.calls] == ["GET", "GET", "DELETE", "GET"]
    assert not transport.script


@pytest.mark.parametrize("change", [
    {"labels": {"anti-demo-run-id": "other-run"}}, {"labels": {"owner": "another-owner"}},
    {"clusterName": f"{HOME}/clusters/r3-src"}, {"clusterUid": "another-cluster"},
    {"clusterName": f"projects/999/locations/{REGION}/clusters/r2-src"},
    {"createTime": "2026-11-12T06:00:00Z"}, {"etag": []},
])
def test_the_retry_after_a_long_throttle_rechecks_the_entire_backup_identity(change):
    item = backup("b-mine", "r2-src", "2026-11-11T06:00:00Z", kind="CONTINUOUS")
    numbered = {**item, "name": item["name"].replace(PROJECT, "123"),
                "clusterName": item["clusterName"].replace(PROJECT, "123")}
    api, transport, slept, _ = patient([
        ("GET", "/backups?", ok({"backups": [numbered]})),
        ("GET", f"cloudresourcemanager.googleapis.com/v1/projects/{PROJECT}",
         ok({"projectNumber": "123"})),
        *[_backup_read(item), ("DELETE", item["name"], throttled())] * 5,
        _backup_read({**item, **change}),
    ], (30.0,))
    with pytest.raises(GcpSetupError):
        delete_backups(api, gcp_manifest())
    assert slept[-1] == 30.0 and not transport.script
    assert [m for m, *_ in transport.calls] == ["GET", "GET", *(["GET", "DELETE"] * 5), "GET"]


@pytest.mark.parametrize("uid", [None, " ", 1])
def test_a_backup_without_a_verified_uid_cannot_be_deleted(uid):
    item = backup("b-mine", "r2-src", "2026-11-11T06:00:00Z", run=RUN)
    item["uid"] = uid
    api, transport, _ = client([("GET", "/backups?", ok({"backups": [item]})),
                                _backup_read(item)])
    with pytest.raises(GcpSetupError):
        delete_backups(api, gcp_manifest())
    assert all(method == "GET" for method, *_ in transport.calls)


@pytest.mark.parametrize("status", [403, 404])
def test_a_lost_delete_ack_needs_a_direct_404_to_count_as_gone(status):
    item = backup("b-mine", "r2-src", "2026-11-11T06:00:00Z", run=RUN)
    api, transport, _ = client([
        ("GET", "/backups?", ok({"backups": [item]})), _backup_read(item),
        ("DELETE", item["name"], OSError("lost acknowledgement")),
        ("GET", item["name"], Response(status, None, {})),
    ])
    if status == 404:
        assert delete_backups(api, gcp_manifest()) == ["b-mine"]
    else:
        with pytest.raises(GcpSetupError, match="Cannot verify"):
            delete_backups(api, gcp_manifest())
    assert [method for method, *_ in transport.calls] == ["GET", "GET", "DELETE", "GET"]


def _batch_pages(rows):
    for start in range(0, len(rows), 100):
        page = {"batches": rows[start:start + 100]}
        if start + 100 < len(rows):
            page["nextPageToken"] = f"at-{start + 100}"
        yield ("GET", f"pageToken=at-{start}" if start else "/batches?", ok(page))


@pytest.mark.parametrize("uncertain", [False, True])
def test_park_sees_active_and_unverified_batches_beyond_two_thousand_records(uncertain):
    ended = [batch(f"adr4-job-{i}", "SUCCEEDED") for i in range(2000)]
    running = batch("adr4-last", "RUNNING")
    extra = [batch("adr4-unknown", "NEW_STATE")] if uncertain else []
    api, transport, _ = client([
        *_batch_pages([*ended, running, *extra]),
        ("GET", "/batches/adr4-last", ok(running)),
        ("POST", "/operations/run-adr4-last:cancel", ok({})),
        *([] if uncertain else _batch_pages([*ended, batch("adr4-last", "CANCELLED")])),
    ])
    job = SparkBatchJob(api, REGION, run_id=RUN, round_key="r4", sleep=lambda _: None)
    if uncertain:
        with pytest.raises(SparkLaneError, match="adr4-unknown"):
            job.park()
    else:
        assert job.park() == ["adr4-last"]
    assert not transport.script


def test_uninstall_checks_all_batch_records_but_resolves_the_project_number_only_once():
    names = [f"adr4-job-{i}" for i in range(2001)]
    rows = [batch(name, "SUCCEEDED") for name in names]
    for row in rows:
        row["name"] = row["name"].replace(PROJECT, "123456789012")
    api, transport, _ = client([
        *_batch_pages(rows),
        ("GET", f"cloudresourcemanager.googleapis.com/v1/projects/{PROJECT}",
         ok({"projectNumber": "123456789012"})),
        *(call for name, row in zip(names, rows, strict=True) for call in (
            ("GET", f"/batches/{name}", ok(row)), ("DELETE", f"/batches/{name}", ok({})))),
    ])
    assert remove_lanes(api, gcp_manifest(), echo=lambda _: None) == [
        f"Spark batch {name}" for name in names]
    assert not transport.script


def test_ended_batches_are_deleted_and_one_in_flight_cancelled_seen_to_end_then_deleted() -> None:
    # An ended batch is still a record carrying the run's labels, which ALL GONE counts.
    listed = [batch("adr4-bout", "SUCCEEDED"), batch("adr4-settle", "CANCELLED"),
              batch("adr4-proof", "FAILED"), batch("adr6-merge", "RUNNING"),
              batch("adr4-parked", "CANCELLING"), batch("adr4-gone", "SUCCEEDED")]
    api, transport, _ = client([
        ("GET", "/batches?", ok({"batches": listed})),
        # Cancelled through its operation; the one already cancelling is left to finish.
        ("GET", "/batches/adr6-merge", ok(batch("adr6-merge", "RUNNING"))),
        ("POST", "/operations/run-adr6-merge:cancel", ok({})),
        # Each one still going is read until it has ended: Dataproc deletes only an ended batch.
        ("GET", "/batches/adr4-parked", ok(batch("adr4-parked", "CANCELLED"))),
        ("GET", "/batches/adr6-merge", ok(batch("adr6-merge", "CANCELLING"))),
        ("GET", "/batches/adr6-merge", ok(batch("adr6-merge", "CANCELLED"))),
        *(("GET", f"/batches/{name}", ok(batch(name, "CANCELLED"))) for name in
          ("adr4-bout", "adr4-settle", "adr4-proof", "adr6-merge", "adr4-parked", "adr4-gone")),
        *(("DELETE", f"/batches/{name}", ok({}))
          for name in ("adr4-bout", "adr4-settle", "adr4-proof", "adr6-merge", "adr4-parked")),
        ("DELETE", "/batches/adr4-gone", Response(404, None, {})),
    ])
    said: list[str] = []
    slept: list[float] = []
    removed = remove_lanes(api, gcp_manifest(), echo=said.append, sleep=slept.append,
                           clock=lambda: 0.0)
    assert removed == [f"Spark batch {name}" for name in
                       ("adr4-bout", "adr4-settle", "adr4-proof", "adr6-merge", "adr4-parked")]
    assert [line for line in said if line.startswith("CANCEL")] == ["CANCEL Spark batch adr6-merge"]
    assert slept == [PARK_POLL_SECONDS] and not transport.script
    calls = [f"{method} {url.rsplit('/', 1)[-1]}" for method, url, _ in transport.calls]
    reads = [index for index, call in enumerate(calls) if call == "GET adr6-merge"]
    assert len(reads) == 4  # cancellation, two polls, identity check at delete
    assert reads[2] < min(index for index, call in enumerate(calls) if call.startswith("DELETE"))
    assert reads[3] == calls.index("DELETE adr6-merge") - 1


def test_a_lanes_proof_batch_is_found_even_when_the_lane_never_sealed() -> None:
    # A lane's setup submits its proof before it seals; the first live install's first Round 4
    # proof FAILED, and only a later one sealed the lane.
    manifest = gcp_manifest()
    assert manifest.gcp.round4 is None and manifest.gcp.round6 is None
    api, transport, _ = client([
        ("GET", "/batches?", ok({"batches": [batch("adr4-proof-20260101-000000", "FAILED")]})),
        ("GET", "/batches/adr4-proof-20260101-000000",
         ok(batch("adr4-proof-20260101-000000", "FAILED"))),
        ("DELETE", "/batches/adr4-proof-20260101-000000", ok({})),
    ])
    assert remove_lanes(api, manifest, echo=lambda _l: None) == [
        "Spark batch adr4-proof-20260101-000000"]
    # By the run's label alone, in Dataproc's own filter.
    assert f"filter=labels.anti-demo-run-id+%3D+{RUN}" in transport.calls[0][1]


def test_a_batch_that_will_not_end_stops_the_uninstall_before_any_record_goes() -> None:
    api, transport, _ = client([
        ("GET", "/batches?", ok({"batches": [batch("adr6-stuck", "RUNNING"),
                                             batch("adr4-done", "SUCCEEDED")]})),
        ("GET", "/batches/adr6-stuck", ok(batch("adr6-stuck", "RUNNING"))),
        ("POST", "/operations/run-adr6-stuck:cancel", ok({})),
        *[("GET", "/batches/adr6-stuck", ok(batch("adr6-stuck", "CANCELLING")))] * 5,
    ])
    now = [0.0]
    with pytest.raises(GcpSetupError, match="adr6-stuck did not end within 600s .* still billing"):
        remove_lanes(api, gcp_manifest(), echo=lambda _l: None, clock=lambda: now[0],
                     sleep=lambda seconds: now.__setitem__(0, now[0] + 300.0))
    assert not [url for method, url, _ in transport.calls if method == "DELETE"]


@pytest.mark.parametrize("change", ["list", "region", "cancel", "delete", "operation"])
def test_a_foreign_batch_is_neither_cancelled_nor_deleted(change):
    state = "SUCCEEDED" if change == "delete" else "RUNNING"
    listed, live = batch("adr4-proof", state), batch("adr4-proof", state)
    if change == "list":
        listed["labels"]["anti-demo-run-id"] = "another-run"
    elif change == "region":
        listed["name"] = listed["name"].replace(REGION, "us-east4")
    elif change == "operation":
        live["operation"] = live["operation"].replace(PROJECT, "another-project")
    else:
        live["labels"]["anti-demo-run-id"] = "another-run"
    api, transport, _ = client([
        ("GET", "/batches?", ok({"batches": [listed]})),
        ("GET", "/batches/adr4-proof", ok(live)),
    ])
    with pytest.raises(GcpSetupError):
        remove_lanes(api, gcp_manifest())
    assert all(method == "GET" for method, *_ in transport.calls)


@pytest.mark.parametrize("which", ["streams/r6-src-stream", "connectionProfiles/r6-src-source"])
def test_a_foreign_datastream_resource_is_not_paused_or_deleted(which):
    manifest = gcp_manifest(gcp=gcp_section(clusters={"r6": cluster("r6-src", 6)}))
    live = {"name": f"{HOME}/{which}", "state": "RUNNING",
            "labels": {"anti-demo-run-id": "another-run", "anti-demo-round": "r6",
                       "owner": "operator_at_example_com", "managed-by": "terraform"}}
    api, transport, _ = client([("GET", "/batches?", ok({})), ("GET", which, ok(live)),
                                ("GET", "/streams/r6-src-stream", Response(404, None, {}))])
    with pytest.raises(GcpSetupError, match="ownership"):
        remove_lanes(api, manifest)
    assert all(method == "GET" for method, *_ in transport.calls)


def test_round6s_stream_is_found_by_the_names_its_setup_gives_it_before_any_seal() -> None:
    # `gcp_lanes_setup.ensure_round6_lane` makes the profiles and the stream before it seals.
    manifest = gcp_manifest(gcp=gcp_section(clusters={"r2": cluster("r2-src", 2),
                                                      "r6": cluster("r6-src", 6)}))
    assert manifest.gcp.round6 is None
    labels = {"anti-demo-run-id": RUN, "anti-demo-round": "r6",
              "owner": "operator_at_example_com", "managed-by": "terraform"}
    stream = {"name": f"{HOME}/streams/r6-src-stream", "labels": labels}
    api, transport, _ = client([
        ("GET", "/batches?", ok({})),
        ("GET", "/streams/r6-src-stream", ok({**stream, "state": "RUNNING"})),
        ("PATCH", "/streams/r6-src-stream?updateMask=state", ok(operation("pause"))),
        ("GET", "/operations/pause", ok(operation("pause", done=True, response={}))),
        ("GET", "/streams/r6-src-stream", ok({"state": "PAUSED"})),
        ("GET", "/streams/r6-src-stream", ok({**stream, "state": "PAUSED"})),
        ("DELETE", "/streams/r6-src-stream", ok(operation("del-stream"))),
        ("GET", "/operations/del-stream", ok(operation("del-stream", done=True, response={}))),
        ("GET", "/connectionProfiles/r6-src-source",
         ok({"name": f"{HOME}/connectionProfiles/r6-src-source", "labels": labels})),
        ("DELETE", "/connectionProfiles/r6-src-source", ok(operation("del-source"))),
        ("GET", "/operations/del-source", ok(operation("del-source", done=True, response={}))),
        ("GET", "/connectionProfiles/r6-src-bucket", Response(404, None, {})),
    ])
    assert remove_lanes(api, manifest, echo=lambda _l: None) == [
        "Datastream stream r6-src-stream", "Datastream connection profile r6-src-source"]
    assert not transport.script


def _removal_fakes(tmp_path, monkeypatch, manifest, *, projects_stand: bool) -> tuple[
    Generation, list[str], Workspace,
]:
    """Fakes for a `--yes` run: the App is this installation's, the copies, the lanes, the destroy
    and the backups are recorded, and the Lakebase projects stand or not as `projects_stand`
    says."""

    generation = _generation(tmp_path, manifest)
    _record(generation, name="lakebase-anti-demo", created=True, client_id="app-client")
    order: list[str] = []
    workspace = Workspace()
    if projects_stand:
        workspace.postgres.get_project = _project_reader(
            manifest, set(gcp_uninstall._project_ids(manifest)))
    if manifest.round4:
        workspace.jobs.get_permissions = lambda job_id: _job_permissions(
            job_id, manifest.round4.setup_principal)

    deleted = False

    def databricks(_profile: str, *args: str, **_kwargs: Any) -> subprocess.CompletedProcess[str]:
        nonlocal deleted
        assert _profile == manifest.databricks.profile
        assert args[0] == "apps" and args[1] in ("get", "delete")
        order.append(f"app {args[1]}")
        if deleted:
            assert args[1] == "get"
            return subprocess.CompletedProcess(
                list(args), 1, "", f"Error: App with name {args[2]} does not exist or is deleted.")
        deleted = args[1] == "delete"
        app = {"name": args[2], "service_principal_client_id": "app-client"}
        return subprocess.CompletedProcess(list(args), 0, json.dumps(app), "")

    def copies(_api: Any, _manifest: Any, **_kwargs: Any) -> list[str]:
        order.append("copies")
        return [R2_COPY]

    def lanes(_api: Any, _manifest: Any, **_kwargs: Any) -> list[str]:
        order.append("lanes")
        return ["Spark batch adr4-example"]

    def destroy(_self: Any) -> bool:
        order.append("destroy")
        _rotate_state(_self.generation)
        return True

    def backups(_api: Any, _manifest: Any, **_kwargs: Any) -> list[str]:
        order.append("backups")
        return ["automated-bkp-example"]

    def project(_manifest: Any, project_id: str) -> dict[str, str] | None:
        return {"name": project_id} if projects_stand else None

    def delete_project(_manifest: Any, _profile: str, project_id: str) -> None:
        order.append(f"project {project_id}")

    # `run` exports the generation's manifest, as the CLI's other commands find it; restored after.
    monkeypatch.setenv("ANTI_DEMO_MANIFEST", str(generation.manifest))
    monkeypatch.setattr("databricks.sdk.WorkspaceClient", lambda **_k: workspace)
    monkeypatch.setattr(gcp_uninstall, "gcp_client", lambda _inputs, _manifest: object())
    monkeypatch.setattr(gcp_uninstall, "inventory", lambda _api, _scope: [])
    monkeypatch.setattr(gcp_uninstall, "_direct_residue", lambda *a, **kw: [])
    monkeypatch.setattr(gcp_uninstall, "run_backups", lambda _api, _manifest, *, clusters: [])
    monkeypatch.setattr(gcp_uninstall, "_databricks", databricks)
    monkeypatch.setattr(gcp_uninstall, "delete_copies", copies)
    monkeypatch.setattr(gcp_uninstall, "remove_lanes", lanes)
    monkeypatch.setattr(GcpUninstall, "_destroy", destroy)
    monkeypatch.setattr(gcp_uninstall, "delete_backups", backups)
    monkeypatch.setattr("server.lifecycle._verify_databricks_identity",
                        lambda _: manifest.databricks.user)
    monkeypatch.setattr("server.lifecycle._get_lakebase_project_or_none", project)
    monkeypatch.setattr("server.lifecycle._delete_lakebase_project", delete_project)
    return generation, order, workspace


def test_an_uninstall_removes_in_dependency_order_and_archives_the_generation(
    tmp_path, monkeypatch,
) -> None:
    generation, order, _ = _removal_fakes(tmp_path, monkeypatch, gcp_manifest(),
                                          projects_stand=False)
    report = GcpUninstall(INPUTS, generation).run(yes=True)
    # The App first (nothing may start a bout), the copies (they hold the peering), the lanes,
    # Terraform (while the accounts its bindings name exist), the backups once no cluster stands
    # to take another, then the rest of the Databricks side. No round sealed here, so no round's
    # Databricks objects go before Terraform: see the sealed installation's test below.
    assert order == ["app get", "app delete", "app get", "copies", "lanes", "destroy", "backups",
                     "app get"]
    assert report.removed[:6] == ["Databricks App lakebase-anti-demo", f"AlloyDB copy {R2_COPY}",
                                  "Spark batch adr4-example", "the per-bout leftovers",
                                  "infra/gcp", "AlloyDB backup automated-bkp-example"]
    assert {"the Lakebase projects", "the Unity Catalog objects"} <= set(report.removed)
    assert report.removed[-1] == "secret scope lakebase-anti-demo-gcp-20261109-test"
    assert report.survivors == []
    # ALL GONE: the generation is archived, never deleted.
    assert not generation.root.exists()
    assert list(tmp_path.glob(".anti-demo-gcp.removed-*"))


def test_an_install_that_stopped_before_its_seals_has_its_lakebase_projects_removed(
    tmp_path, monkeypatch,
) -> None:
    # Reading the seals alone would leave all seven standing and still say ALL GONE.
    manifest = gcp_manifest(status="provisioning", round_environments=None,
                            coordination_environment=None)
    generation, order, workspace = _removal_fakes(tmp_path, monkeypatch, manifest,
                                                  projects_stand=True)
    standing: set[str] = set()

    compact = INSTALLATION.replace("-", "")
    made = [*(f"anti-demo-{compact}-r{number}" for number in range(1, 7)),
            f"anti-demo-{compact}-coord"]
    standing.update(made)
    workspace.postgres.get_project = _project_reader(manifest, standing)
    monkeypatch.setattr("server.lifecycle._delete_lakebase_project",
                        lambda _m, _p, project_id: (order.append(f"project {project_id}"),
                                                    standing.discard(project_id)))
    report = GcpUninstall(INPUTS, generation).run(yes=True)
    assert [line.removeprefix("project ") for line in order if line.startswith("project ")] == made
    assert report.survivors == []
    assert list(tmp_path.glob(".anti-demo-gcp.removed-*"))


def test_all_gone_needs_the_databricks_side_gone_too(tmp_path, monkeypatch) -> None:
    manifest = gcp_manifest(status="provisioning", round_environments=None,
                            coordination_environment=None)
    generation, _, _ = _removal_fakes(tmp_path, monkeypatch, manifest, projects_stand=True)
    with pytest.raises(GcpSetupError, match="7 resources of run .* survive: not ALL GONE"):
        GcpUninstall(INPUTS, generation).run(yes=True)
    # Not archived: the next run finds the installation and asks again.
    assert generation.manifest.exists()
    assert not list(tmp_path.glob(".anti-demo-gcp.removed-*"))


def test_a_google_leftover_blocks_all_gone_and_is_named(tmp_path, monkeypatch) -> None:
    generation, _, _ = _removal_fakes(tmp_path, monkeypatch, gcp_manifest(), projects_stand=False)
    survivor = Standing(R2_COPY, "alloydb.googleapis.com/Cluster", "copy name")
    monkeypatch.setattr(gcp_uninstall, "inventory", lambda _api, _scope: [survivor])
    monkeypatch.setattr(gcp_uninstall, "ALL_GONE_SETTLE_SECONDS", 0.0)
    with pytest.raises(GcpSetupError, match="1 resources of run .* survive"):
        GcpUninstall(INPUTS, generation).run(yes=True)
    assert generation.manifest.exists()


def test_all_gone_lets_the_search_index_catch_up_with_a_finished_delete(monkeypatch) -> None:
    cluster_left = Standing("r2-src", "alloydb.googleapis.com/Cluster", "run label")
    answers = [[cluster_left], [cluster_left], []]
    monkeypatch.setattr(gcp_uninstall, "inventory", lambda _api, _scope: answers.pop(0))
    now = [0.0]
    slept: list[float] = []

    def sleep(seconds: float) -> None:
        slept.append(seconds)
        now[0] += seconds

    scope = InventoryScope("gcp-20260101-0000-0000", "us-west1")
    assert gcp_uninstall.standing_after_destroy(object(), scope, sleep=sleep,  # type: ignore[arg-type]
                                                clock=lambda: now[0]) == []
    assert slept == [gcp_uninstall.ALL_GONE_POLL_SECONDS] * 2
    # One that really stands is reported once the bound has passed.
    monkeypatch.setattr(gcp_uninstall, "inventory", lambda _api, _scope: [cluster_left])
    now[0] = 0.0
    assert gcp_uninstall.standing_after_destroy(object(), scope, sleep=sleep,  # type: ignore[arg-type]
                                                clock=lambda: now[0]) == [cluster_left]
    assert now[0] >= gcp_uninstall.ALL_GONE_SETTLE_SECONDS


def test_what_only_the_search_still_lists_counts_only_if_a_direct_read_finds_it() -> None:
    # Cloud Asset's index lags a delete by minutes; the resource's own API is the answer.
    gone = Standing("automated-bkp-1", BACKUP_TYPE, "run label",
                    f"//alloydb.googleapis.com/{HOME}/backups/automated-bkp-1")
    here = Standing("adr4-bout", "dataproc.googleapis.com/Batch", "run label",
                    f"//dataproc.googleapis.com/{HOME}/batches/adr4-bout")
    unread = Standing("r5-control", "secretmanager.googleapis.com/Secret", "run label",
                      "//secretmanager.googleapis.com/projects/123456789012/secrets/r5-control")
    # AlloyDB's own list and a read by sealed name are direct reads already: never asked again.
    listed = Standing("r2-src", CLUSTER_TYPE, "run label", f"{HOME}/clusters/r2-src")
    named = Standing("anti-demo-test-net", "network", "resource name")
    api, transport, _ = client([
        ("GET", "/backups/automated-bkp-1", Response(404, None, {})),
        ("GET", "/batches/adr4-bout", ok({"state": "SUCCEEDED"})),
        ("GET", "/secrets/r5-control", error(403, "PERMISSION_DENIED", "denied")),
    ])
    # A read that fails is never taken for gone.
    assert still_standing(api, [gone, here, unread, listed, named]) == [here, unread, listed, named]
    assert len(transport.calls) == 3


def test_all_gone_waits_on_no_index_once_the_deletes_have_finished(monkeypatch) -> None:
    gone = Standing("automated-bkp-1", BACKUP_TYPE, "run label",
                    f"//alloydb.googleapis.com/{HOME}/backups/automated-bkp-1")
    monkeypatch.setattr(gcp_uninstall, "inventory", lambda _api, _scope: [gone])
    api, _, _ = client([("GET", "/backups/automated-bkp-1", Response(404, None, {}))])
    now = [0.0]
    slept: list[float] = []

    def sleep(seconds: float) -> None:
        slept.append(seconds)
        now[0] += seconds

    assert gcp_uninstall.standing_after_destroy(api, InventoryScope(RUN, REGION), sleep=sleep,
                                                clock=lambda: now[0]) == []
    assert slept == []


def test_an_app_whose_create_never_confirmed_is_removed_only_on_the_installers_proof(
    tmp_path, monkeypatch,
) -> None:
    manifest = gcp_manifest()
    generation = Generation(tmp_path / ".anti-demo-gcp")
    generation.ensure()
    _record(generation, name="lakebase-anti-demo", creation_pending=True)
    live = {"name": "lakebase-anti-demo", "service_principal_client_id": "app-client"}
    monkeypatch.setattr(gcp_uninstall, "_databricks", lambda _profile, *args, **_k: (
        subprocess.CompletedProcess(list(args), 0, json.dumps(live), "")))
    uninstall = GcpUninstall(INPUTS, generation)
    # The proof is the installer's (`gcp_lifecycle.app_made_by_installation`); without it the App
    # is left alone, never guessed to be ours.
    monkeypatch.delattr(gcp_uninstall.gcp_lifecycle, "app_made_by_installation", raising=False)
    with pytest.raises(GcpSetupError, match="pending create cannot be verified"):
        uninstall._app(manifest)
    monkeypatch.setattr(gcp_uninstall.gcp_lifecycle, "app_made_by_installation",
                        lambda _live, _manifest: True, raising=False)
    assert uninstall._app(manifest) == ("lakebase-anti-demo", "app-client")
    monkeypatch.setattr(gcp_uninstall.gcp_lifecycle, "app_made_by_installation",
                        lambda _live, _manifest: False, raising=False)
    with pytest.raises(GcpSetupError, match="pending create cannot be verified"):
        uninstall._app(manifest)
    # A confirmed record needs no proof.
    _record(generation, name="lakebase-anti-demo", created=True, client_id="app-client")
    assert uninstall._app(manifest) == ("lakebase-anti-demo", "app-client")


# --- Rounds 4 and 6 sealed: each round's Databricks objects go while the bucket stands ------------

#: What Round 6's seal check said on the first live uninstall (2026-11-11). Its last read is the
#: baseline row of the round's Delta history, through the SQL warehouse, and `terraform destroy` had
#: already taken the bucket the history's files were in.
BUCKET_GONE = "Statement Execution failed: BAD_REQUEST · SQLSTATE 42P01"
#: The fixture's seven Lakebase projects, and the App's secret scope.
PROJECTS = (*(f"install-r{number}" for number in range(1, 7)), "install-coordination")
SCOPE = "lakebase-anti-demo-gcp-20261109-test"


def sealed_rounds_manifest() -> Any:
    """The real Round 4 run-derived contract and a matching App client on both rounds."""

    base = sealed_round4()
    base.round4.app_service_principal_client_id = "app-client"
    base.round6 = _v7_round6(base.round_lakebase(6)).model_copy(update={
        "app_service_principal_client_id": "app-client"})
    return base


def _job_permissions(job_id: str, owner: str, **grant: Any) -> JobPermissions:
    field = "user_name" if "@" in owner else "service_principal_name"
    return JobPermissions.from_dict({
        "object_id": f"/jobs/{job_id}", "object_type": "job",
        "access_control_list": [
            {field: owner, "all_permissions": [{"permission_level": "IS_OWNER", **grant}]},
            {"service_principal_name": "app-client",
             "all_permissions": [{"permission_level": "CAN_MANAGE_RUN"}]},
        ],
    })


def _repair_job(manifest, workspace):
    from server import lifecycle

    seal = manifest.round4
    seal.source_repair_job_id = "123"
    manifest.databricks.user = seal.setup_principal
    name, notebook = lifecycle.round4_source_repair_identity(manifest)
    field = "user_name" if "@" in seal.setup_principal else "service_principal_name"
    body = {
        "job_id": 123, "creator_user_name": seal.setup_principal,
        "run_as_user_name": seal.setup_principal,
        "settings": {
            "name": name, "run_as": {field: seal.setup_principal}, "max_concurrent_runs": 1,
            "tasks": [{"task_key": "repair_exact_round4_source",
                       "notebook_task": {"notebook_path": notebook, "source": "WORKSPACE"}}],
        },
    }
    item = gcp_uninstall.round4_objects(manifest)[1]
    workspace.api_client.do = lambda method, path: (
        body if path == item.path else _no_round4(method, path))
    return item, body


@pytest.mark.parametrize("error", [
    BadRequest("Job 123 not found or no permission"),
    BadRequest("Job 1234 does not exist"),
    NotFound("Job 1234 does not exist"),
    NotFound("Job 123 not found or hidden"),
    NotFound("Job 123 does not exist or you do not have access."),
    NotFound("No API found for GET /api/2.1/jobs/get"),
    PermissionDenied("Job 123 not found"),
])
def test_an_ambiguous_job_answer_cannot_authorize_teardown(tmp_path, monkeypatch, error):
    manifest = sealed_rounds_manifest()
    manifest.round4.source_repair_job_id = "123"
    generation, order, workspace = _removal_fakes(tmp_path, monkeypatch, manifest,
                                                  projects_stand=False)

    def lookup(method, path):
        if path == "/api/2.1/jobs/get?job_id=123":
            raise error
        return _no_round4(method, path)

    workspace.api_client.do = lookup
    with pytest.raises(GcpSetupError, match="Could not verify Round 4 repair job 123"):
        GcpUninstall(INPUTS, generation).run(yes=True)
    assert not order and generation.manifest.exists()


def test_a_deleted_jobs_exact_400_is_absence():
    manifest = sealed_rounds_manifest()
    manifest.round4.source_repair_job_id = "123"
    workspace = Workspace()

    def lookup(method, path):
        if path == "/api/2.1/jobs/get?job_id=123":
            raise BadRequest("Job 123 does not exist.")
        return _no_round4(method, path)

    workspace.api_client.do = lookup
    assert not gcp_uninstall._round4_standing(workspace, gcp_uninstall.round4_objects(manifest))


@pytest.mark.parametrize("principal", ["operator@example.com", "setup-application-id"])
def test_the_sealed_repair_job_needs_its_current_user_or_service_principal_owner(principal):
    workspace = Workspace()
    manifest = sealed_rounds_manifest()
    manifest.round4.setup_principal = principal
    item, body = _repair_job(manifest, workspace)
    workspace.jobs.get_permissions = lambda job_id: _job_permissions(job_id, principal)
    gcp_uninstall._verify_round4_workspace(manifest, workspace, {item: body})
    # Legacy reads omit the explicit run_as block or both defaulted fields.
    del body["settings"]["run_as"]
    gcp_uninstall._verify_round4_workspace(manifest, workspace, {item: body})
    del body["run_as_user_name"]
    del body["settings"]["tasks"][0]["notebook_task"]["source"]
    gcp_uninstall._verify_round4_workspace(manifest, workspace, {item: body})


@pytest.mark.parametrize("drift", [
    "transferred", "manage-only", "inherited", "two-owners", "wrong-job", "unreadable",
    "explicit-run-as", "effective-run-as", "git", "parameters", "partial",
])
def test_repair_job_drift_stops_before_any_delete(tmp_path, monkeypatch, drift):
    manifest = sealed_rounds_manifest()
    manifest.round4.source_repair_job_id = "123"
    principal = manifest.databricks.user = manifest.round4.setup_principal
    generation, order, workspace = _removal_fakes(tmp_path, monkeypatch, manifest,
                                                  projects_stand=False)
    _, body = _repair_job(manifest, workspace)
    other = "someone@example.com"

    def permissions(job_id):
        assert job_id == "123"
        if drift == "unreadable":
            raise NotFound("No permission to see job 123")
        grant = {"permission_level": "CAN_MANAGE"} if drift == "manage-only" else {}
        acl = _job_permissions("456" if drift == "wrong-job" else job_id,
                               other if drift == "transferred" else principal,
                               inherited=drift == "inherited", **grant)
        if drift == "two-owners":
            acl.access_control_list.append(_job_permissions(job_id, other).access_control_list[0])
        return acl

    workspace.jobs.get_permissions = permissions
    if drift == "explicit-run-as":
        body["settings"]["run_as"] = {"user_name": other}
    elif drift == "effective-run-as":
        body["run_as_user_name"] = other
    elif drift == "git":
        body["settings"]["tasks"][0]["notebook_task"]["source"] = "GIT"
    elif drift == "parameters":
        body["settings"]["parameters"] = [{"name": "another"}]
    elif drift == "partial":
        body["next_page_token"] = "another-page"
    with pytest.raises(GcpSetupError, match="Round 4 repair job"):
        GcpUninstall(INPUTS, generation).run(yes=True)
    assert not order and generation.manifest.exists()


def test_a_job_transferred_during_the_sync_delete_is_not_deleted(tmp_path, monkeypatch):
    manifest = sealed_rounds_manifest()
    manifest.round4.source_repair_job_id = "123"
    manifest.databricks.user = manifest.round4.setup_principal
    generation, order, workspace = _removal_fakes(tmp_path, monkeypatch, manifest,
                                                  projects_stand=False)
    _repair_job(manifest, workspace)
    monkeypatch.setattr("server.lifecycle._run", lambda *a, **kw: pytest.fail("unsafe delete"))

    def sync_only(candidate, workspace):
        assert candidate.round4.source_repair_job_id == "123"
        order.append("sync")
        workspace.jobs.get_permissions = lambda job_id: _job_permissions(job_id, "new@example.com")

    monkeypatch.setattr(gcp_uninstall, "_remove_round4_data", sync_only)
    with pytest.raises(GcpSetupError, match="repair job owner"):
        GcpUninstall(INPUTS, generation).run(yes=True)
    assert "sync" in order and "destroy" not in order and generation.manifest.exists()


class SealedWorkspace:
    """A sealed installation's workspace, each delete recorded in `order`.

    The Unity Catalog objects and the secret scope stand until deleted. So does Round 6's half:
    its change feed, its destination schema, holding Lakebase's destination and the AlloyDB lane's
    history, and its Postgres source schema, unless `round6_removed` says an earlier removal's Round
    6 cleanup took them. `bucket_gone` says whether Terraform's destroy has taken the bucket under
    the round's history; `seal_check` stands for `round6_lifecycle._check_round6` over all of it.
    """

    def __init__(self, order: list[str], manifest: Any, *, round6_removed: bool = False,
                 bucket_gone: bool = False) -> None:
        sealed = manifest.round6
        names = uc_object_names(manifest)
        self.bucket_gone = bucket_gone
        self.schema = f"{sealed.destination_catalog}.{sealed.destination_schema}"
        self.source = f"Postgres schema {sealed.source_schema}"
        self.standing = {names["catalog"], names["storage_credential"],
                         names["app_service_credential"], *names["external_locations"].values(),
                         SCOPE}
        self.round6 = (set() if round6_removed
                       else {sealed.cdf_config_name, self.schema, self.source})
        tables = [{"full_name": sealed.destination_table_full_name,
                   "table_id": sealed.destination_table_id},
                  {"full_name": history_table_full_name(manifest), "table_id": "history-id"}]

        def get(name: str) -> dict[str, Any]:
            if name not in self.standing:
                raise Missing("does not exist")
            item = {"name": name, "comment": f"Lakebase Anti-Demo {manifest.run_id}",
                    "owner": manifest.databricks.user, "created_by": manifest.databricks.user}
            root = f"gs://{manifest.gcp.bucket}"
            if name == names["catalog"]:
                return {**item, "storage_root": f"{root}/uc/managed/catalog/"}
            for key, location in names["external_locations"].items():
                if location == name:
                    return {**item, "url": f"{root}/{gcp_uninstall._BUCKET_PATHS[key]}/",
                            "credential_name": names["storage_credential"]}
            email = (manifest.gcp.app_service_account if name == names["app_service_credential"]
                     else manifest.gcp.storage_credential_service_account)
            return {**item, "databricks_gcp_service_account": {"email": email}}

        def list_secrets(name: str):
            get(name)  # A missing scope raises only when the iterator is consumed.
            yield SimpleNamespace(key="anti-demo-manifest-json")

        def delete(name: str, **_options: Any) -> None:
            order.append(f"delete {name}")
            self.standing.discard(name)

        def remove(name: str, absent: str) -> None:
            # Absent in the words the service uses, which the cleanup reads as already done.
            if name not in self.round6:
                raise NotFound(absent)
            order.append(f"delete {name}")
            self.round6.discard(name)

        def delete_config(name: str, force: bool) -> Any:
            remove(name, f"CdfConfig not found: {name}")
            return SimpleNamespace(wait=lambda: None)

        def list_tables(catalog_name: str, schema_name: str) -> Any:
            if f"{catalog_name}.{schema_name}" not in self.round6:
                raise NotFound(f"Schema '{catalog_name}.{schema_name}' does not exist.")
            return iter(tables)

        self.catalogs = SimpleNamespace(get=get, delete=delete)
        self.external_locations = SimpleNamespace(get=get, delete=delete)
        self.storage_credentials = SimpleNamespace(get=get, delete=delete)
        self.credentials = SimpleNamespace(get_credential=get, delete_credential=delete)
        self.secrets = SimpleNamespace(list_secrets=list_secrets, delete_scope=delete)
        self.api_client = SimpleNamespace(do=_no_round4)
        self.workspace = SimpleNamespace(get_status=_absent)
        self.postgres = SimpleNamespace(
            get_synced_table=_absent,
            delete_cdf_config=delete_config,
            list_cdf_configs=lambda parent: iter(
                [{"name": name} for name in self.round6 if name == sealed.cdf_config_name]))
        self.schemas = SimpleNamespace(
            get=_absent, list=lambda catalog_name: iter(()),
            delete=lambda name, force: remove(name, f"Schema '{name}' does not exist."))
        self.tables = SimpleNamespace(get=_absent, list=list_tables)

    def seal_check(self, manifest: Any) -> tuple[bool, str, tuple[()]]:
        """As much of `_check_round6` as these tests need: its read of the destination schema
        refuses once the schema is gone, and its last read, the baseline row through the
        warehouse, once the bucket is."""

        if self.schema not in self.round6:
            return False, f"Schema '{self.schema}' does not exist.", ()
        if self.bucket_gone:
            return False, BUCKET_GONE, ()
        return True, manifest.round6.destination_table_full_name, ()


def _sealed_removal(tmp_path, monkeypatch, manifest, **round6: bool) -> tuple[
    Generation, list[str], SealedWorkspace,
]:
    """`_removal_fakes` for an installation whose Rounds 4 and 6 are sealed: a `SealedWorkspace`
    (`round6` as it takes them), the Lakebase projects standing until deleted, Round 4's cleanup
    and Round 6's Postgres schema recorded, and Terraform's destroy taking the bucket with it."""

    generation, order, _ = _removal_fakes(tmp_path, monkeypatch, manifest, projects_stand=True)
    workspace = SealedWorkspace(order, manifest, **round6)
    projects = set(PROJECTS)
    workspace.postgres.get_project = _project_reader(manifest, projects)

    def destroy(_self: Any) -> bool:
        order.append("destroy")
        _rotate_state(_self.generation)
        workspace.bucket_gone = True
        return True

    def delete_project(_manifest: Any, _profile: str, project_id: str) -> None:
        order.append(f"project {project_id}")
        projects.discard(project_id)

    remove_data = gcp_uninstall._remove_round4_data

    def delete_round4(candidate: Any, client: Any) -> None:
        order.append("round4 inspect")
        remove_data(candidate, client)
        order.append("round4 delete")

    async def delete_source(_sealed: Any, candidate: Any) -> None:
        # The real one connects to the round's endpoint and drops the sealed table and schema
        # when they are there, and does nothing when they are not.
        assert candidate is workspace
        if workspace.source in workspace.round6:
            order.append(f"delete {workspace.source}")
            workspace.round6.discard(workspace.source)

    monkeypatch.setattr("databricks.sdk.WorkspaceClient", lambda **_k: workspace)
    monkeypatch.setattr(GcpUninstall, "_destroy", destroy)
    monkeypatch.setattr("server.lifecycle._get_lakebase_project_or_none",
                        lambda _manifest, project_id: (
                            {"name": project_id} if project_id in projects else None))
    monkeypatch.setattr("server.lifecycle._delete_lakebase_project", delete_project)
    monkeypatch.setattr(gcp_uninstall, "_remove_round4_data", delete_round4)
    monkeypatch.setattr("server.round6_lifecycle._check_round6",
                        lambda candidate, *, workspace: workspace.seal_check(candidate))
    monkeypatch.setattr("server.round6_lifecycle._delete_source_schema", delete_source)
    return generation, order, workspace


def test_each_rounds_databricks_objects_go_while_the_bucket_stands_and_the_rest_after_the_destroy(
    tmp_path, monkeypatch,
) -> None:
    # The first live uninstall (2026-11-11) ran `terraform destroy` before the Databricks side, and
    # Round 6's seal check, whose last read is the round's history through the warehouse from the
    # bucket, refused on SQLSTATE 42P01 with the projects, the catalog and the scope standing.
    manifest = sealed_rounds_manifest()
    generation, order, workspace = _sealed_removal(tmp_path, monkeypatch, manifest)
    report = GcpUninstall(INPUTS, generation).run(yes=True)
    names = uc_object_names(manifest)
    assert order == [
        "app get", "app delete", "app get", "copies", "lanes",
        # Round 6's cleanup, its seal verified while the bucket stands, then Round 4's.
        f"delete {manifest.round6.cdf_config_name}", f"delete {workspace.schema}",
        f"delete {workspace.source}", "round4 inspect", "round4 delete",
        "destroy", "backups",
        # The rest of the Databricks side once Terraform's bindings are gone: the credentials
        # behind the accounts those bindings named are among it.
        *(f"project {project}" for project in PROJECTS),
        f"delete {names['catalog']}", f"delete {names['app_service_credential']}",
        *(f"delete {location}" for location in names["external_locations"].values()),
        f"delete {names['storage_credential']}", f"delete {SCOPE}", "app get",
    ]
    assert report.removed[3:7] == ["the per-bout leftovers", "Round 6's change feed and schemas",
                                   "Round 4's synced table, pipeline and schemas", "infra/gcp"]
    assert report.survivors == [] and list(tmp_path.glob(".anti-demo-gcp.removed-*"))


@pytest.mark.parametrize("changed", [
    "operator", "project", "catalog", "account", "owner", "url", "extra-secret",
])
def test_workspace_ownership_conflicts_stop_before_deleting_the_app(tmp_path, monkeypatch, changed):
    manifest = sealed_rounds_manifest()
    generation, order, workspace = _sealed_removal(tmp_path, monkeypatch, manifest)
    if changed == "operator":
        monkeypatch.setattr("server.lifecycle._verify_databricks_identity",
                            lambda _: "other@example.com")
    elif changed == "project":
        workspace.postgres.get_project = lambda name: SimpleNamespace(name=name, uid="other")
    elif changed == "extra-secret":
        workspace.secrets.list_secrets = lambda _: iter([SimpleNamespace(key="foreign-key")])
    else:
        key, value = {
            "owner": ("owner", "other@example.com"),
            "catalog": ("storage_root", "gs://another-bucket/uc/managed/catalog"),
            "url": ("url", "gs://another-bucket/r4/source"),
            "account": ("databricks_gcp_service_account", {"email": APP_ACCOUNT}),
        }[changed]
        collection = (workspace.storage_credentials if changed == "account" else
                      workspace.external_locations if changed == "url" else workspace.catalogs)
        get = collection.get
        collection.get = lambda name: {**get(name), key: value}
    with pytest.raises(GcpSetupError):
        GcpUninstall(INPUTS, generation).run(yes=True)
    assert not order and generation.manifest.exists()


@pytest.mark.parametrize("late", [False, True])
def test_a_foreign_schema_blocks_even_an_owned_catalog_delete(tmp_path, monkeypatch, late):
    manifest = sealed_rounds_manifest()
    generation, order, workspace = _sealed_removal(tmp_path, monkeypatch, manifest)
    catalog = manifest.gcp.unity_catalog.catalog

    def children(catalog_name):
        assert catalog_name == catalog
        yield SimpleNamespace(name="information_schema", owner="system")
        if not late or "destroy" in order:
            yield SimpleNamespace(name=manifest.round4.physical_schema, owner="other@example.com")

    workspace.schemas.list = children
    with pytest.raises(GcpSetupError, match="Foreign schema"):
        GcpUninstall(INPUTS, generation).run(yes=True)
    assert ("destroy" in order) == late and catalog in workspace.standing
    assert generation.manifest.exists()


def test_a_project_replaced_during_terraform_destroy_is_not_purged(tmp_path, monkeypatch):
    generation, order, workspace = _sealed_removal(tmp_path, monkeypatch, sealed_rounds_manifest())
    get = workspace.postgres.get_project

    def changed(name):
        live = get(name)
        if "destroy" in order:
            live.uid = "replacement"
        return live

    workspace.postgres.get_project = changed
    with pytest.raises(GcpSetupError, match="UID differs"):
        GcpUninstall(INPUTS, generation).run(yes=True)
    assert not any(step.startswith("project ") for step in order)
    assert "destroy" in order and generation.manifest.exists()


def test_a_lazy_failed_scope_read_does_not_mean_gone(tmp_path, monkeypatch):
    generation, order, workspace = _sealed_removal(tmp_path, monkeypatch, sealed_rounds_manifest())
    original = workspace.secrets.list_secrets

    def read(name):
        if f"delete {SCOPE}" in order:
            raise PermissionDenied("Scope not found or access denied")
        yield from original(name)

    workspace.secrets.list_secrets = read
    with pytest.raises(PermissionDenied):
        GcpUninstall(INPUTS, generation).run(yes=True)
    assert generation.manifest.exists()


@pytest.mark.parametrize(("state", "unverified"), [
    # The first live uninstall's installation: its bucket went first, and all of Round 6 stands.
    ({"bucket_gone": True}, BUCKET_GONE),
    # A removal that stopped once Round 6's cleanup had run: its feed and schemas are gone.
    ({"round6_removed": True}, "Schema 'main.anti_demo_r6' does not exist."),
], ids=["bucket went first", "stopped after round 6"])
def test_a_removal_run_again_past_a_round6_seal_it_cant_verify_needs_the_token(
    tmp_path, monkeypatch, capsys, state, unverified,
) -> None:
    manifest = sealed_rounds_manifest()
    generation, order, workspace = _sealed_removal(tmp_path, monkeypatch, manifest, **state)
    with pytest.raises(RuntimeError) as refusal:
        GcpUninstall(INPUTS, generation).run(yes=True)
    # The way out, in the words of the command that takes it on GCP.
    sentence = unverified if unverified.endswith(".") else f"{unverified}."
    assert str(refusal.value) == (
        f"Cleanup refused: {sentence} If an earlier cleanup already removed part of Round 6, run "
        f"it again as ./antidemo gcp-cleanup --yes --force-round6 {RUN}: that prints everything "
        "it will destroy first, and every ownership check still applies.")
    # Refused at Round 6's gate: nothing of Round 6's, Round 4's or Terraform's went, nor the rest.
    assert order == ["app get", "app delete", "app get", "copies", "lanes"]
    assert generation.manifest.exists()

    capsys.readouterr()
    report = GcpUninstall(INPUTS, generation).run(yes=True, force_round6=RUN)
    out = capsys.readouterr().out
    assert "FORCE --force-round6: the Round 6 seal check is being OVERRIDDEN." in out
    assert f"FORCE seal check failed with: {unverified}" in out
    assert not workspace.round6 and order.index("round4 delete") < order.index("destroy")
    assert report.survivors == [] and f"ALL GONE: run {RUN}." in out
    # Its audit record was written into the generation, so it is archived with the record.
    (archive,) = tmp_path.glob(".anti-demo-gcp.removed-*")
    (entry,) = [json.loads(line) for line in
                (archive / "round6-force.jsonl").read_text(encoding="utf-8").splitlines()]
    assert (entry["run_id"], entry["confirmation_token"], entry["seal_failure"],
            entry["dry_run"]) == (RUN, RUN, unverified, False)


def test_a_dry_run_names_round6s_override_and_with_the_token_prints_what_it_would_destroy(
    tmp_path, monkeypatch, capsys,
) -> None:
    manifest = sealed_rounds_manifest()
    generation, order, workspace = _sealed_removal(tmp_path, monkeypatch, manifest,
                                                   bucket_gone=True)
    GcpUninstall(INPUTS, generation).run(yes=False)
    out = capsys.readouterr().out
    # What `--yes` would refuse on, and the command that gets past it, before anything is removed.
    assert f"DRIFT Round 6 cleanup would refuse: {BUCKET_GONE}" in out
    assert ("DRIFT   If this drift is real and the environment is to be reaped anyway: "
            f"./antidemo gcp-cleanup --yes --force-round6 {RUN}") in out
    assert not (generation.root / "round6-force.jsonl").exists()

    GcpUninstall(INPUTS, generation).run(yes=False, force_round6=RUN)
    out = capsys.readouterr().out
    assert "FORCE --force-round6: the Round 6 seal check is being OVERRIDDEN." in out
    assert f"FORCE   CDF config      {manifest.round6.cdf_config_name}" in out
    assert "FORCE Dry run: nothing was deleted. Re-run with --yes to act." in out
    assert out.rstrip().endswith("DRY RUN: nothing was removed. Run again with --yes to remove "
                                 "all of it.")
    assert order == [] and len(workspace.round6) == 3 and generation.manifest.exists()
    # As AWS's forced dry run, it is on the record, in the generation.
    entry = json.loads((generation.root / "round6-force.jsonl").read_text(encoding="utf-8"))
    assert (entry["confirmation_token"], entry["dry_run"]) == (RUN, True)


def test_a_token_that_names_another_installation_is_refused_before_anything_is_touched(
    tmp_path, monkeypatch,
) -> None:
    # A `--force-round6` recalled from shell history carries the previous installation's run ID.
    # Round 6's own cleanup would refuse it too, but only once the App, the copies and the lanes
    # were gone.
    manifest = sealed_rounds_manifest()
    generation, order, _ = _sealed_removal(tmp_path, monkeypatch, manifest, bucket_gone=True)
    previous = "gcp-20260101-0000-abcd"
    for yes in (False, True):
        with pytest.raises(RuntimeError, match=f"token '{previous}' does not name this "
                                               f"environment; this manifest accepts {RUN}"):
            GcpUninstall(INPUTS, generation).run(yes=yes, force_round6=previous)
    assert order == [] and generation.manifest.exists()
    assert not (generation.root / "round6-force.jsonl").exists()


# --- An installation with no manifest -------------------------------------------------------------
#
# The installer writes the manifest only once its first apply has finished. A run that stopped
# before (a zone out of a machine type, a quota) has a provision record, the two Unity Catalog
# credentials, Terraform's variables and, once the apply began, Terraform's state.

#: The placeholder run of an install that stopped before its manifest was written, and what it
#: made in the workspace before its apply: the two credentials named for it.
STOPPED_RUN = "gcp-20260101-0000-abcd"
STORAGE_CREDENTIAL = "anti_demo_gcp_20260101_0000_abcd_uc"
SERVICE_CREDENTIAL = "anti_demo_gcp_20260101_0000_abcd_app"
#: The Databricks-generated accounts behind those credentials, as Terraform's variables hold them.
STORAGE_ACCOUNT = "db-uc-storage@uc-example.iam.gserviceaccount.com"
APP_ACCOUNT = "db-uc-app@uc-example.iam.gserviceaccount.com"
#: What Terraform 1.12 made of infra/gcp/locals.tf for STOPPED_RUN and INSTALLATION (`terraform
#: console` over a copy of the file, 2026-11-11): the Python mirror is held to these, never to
#: itself.
TERRAFORM_INSTALLATION_NAME = "lakebase-ant-gcp-2026-ibd270528a0be09bbf958-app"
TERRAFORM_IDENTITY_SLUG = "i3de3dbd5e08c746b1b67"
TERRAFORM_CLUSTERS = {
    "r2": "lakebase-ant-gcp-2026-i0d091892236a4527d562-r2",
    "r3": "lakebase-ant-gcp-2026-id2c286c7dd7090179242-r3",
    "r4": "lakebase-ant-gcp-2026-i9de02ba9728a9b55be50-r4",
    "r5": "lakebase-ant-gcp-2026-ib3beef6697cc1d6dce31-r5",
    "r6": "lakebase-ant-gcp-2026-i0ccb91ef60b60827c0f9-r6",
}
RUNNER_ACCOUNT = f"{TERRAFORM_IDENTITY_SLUG}-runner@{PROJECT}.iam.gserviceaccount.com"
SPARK_ACCOUNT = f"{TERRAFORM_IDENTITY_SLUG}-spark@{PROJECT}.iam.gserviceaccount.com"
STOPPED_INPUTS = GcpInputs(databricks_profile="anti-demo-gcp-test", project_id=PROJECT, owner="",
                           operator_cidr="")
#: The env file `./antidemo` would read, absent unless a test writes it.
ENV_FILE = "stopped.env"
#: The real backup deletion, which the fakes record and then call.
DELETE_LISTED_BACKUPS = gcp_uninstall.delete_listed_backups


def _stopped_record() -> ProvisionRecord:
    return new_provision_record(
        STOPPED_INPUTS, databricks_user="operator@example.com", principal="operator@example.com",
        region=REGION, egress=(("198.51.100.0/24",), 1_790_000_000), run_id=STOPPED_RUN,
        installation_id=INSTALLATION, now=datetime(2026, 1, 1, tzinfo=UTC))


def _stopped(tmp_path: Path, *, variables: bool = True,
             state: dict[str, Any] | None = None) -> Generation:
    """A generation whose install stopped before its manifest was written: its password and its
    provision record, Terraform's variables unless `variables` is False, and `state` as
    Terraform's state."""

    generation = Generation(tmp_path / ".anti-demo-gcp")
    generation.ensure()
    generation.admin_password.write_text("correct-horse-battery-staple\n", encoding="utf-8")
    record = _stopped_record()
    record.write(generation.provision_record)
    if variables:
        generation.tfvars.write_text(json.dumps(terraform_vars(
            record, INPUTS, storage_credential_service_account=STORAGE_ACCOUNT,
            service_credential_service_account=APP_ACCOUNT)), encoding="utf-8")
    if state is not None:
        generation.state.write_text(json.dumps(state), encoding="utf-8")
    return generation


def _resource(kind: str, *attributes: dict[str, Any], mode: str = "managed",
              block: str | None = None) -> dict[str, Any]:
    blocks = {
        "google_alloydb_cluster": "by_round", "google_alloydb_instance": "primary",
        "google_compute_firewall": "internal", "google_compute_global_address": "psa",
        "google_service_networking_connection": "psa", "google_compute_address": "nat_extra",
        "google_compute_instance": "runner", "google_service_account": "runner",
        "google_project_iam_custom_role": "address_labels",
        "google_secret_manager_secret": "alloydb_password",
        "google_secret_manager_secret_version": "alloydb_password",
        "google_pubsub_subscription": "round5_control", "google_pubsub_topic": "round5_control",
    }
    return {"mode": mode, "type": kind, "name": block or blocks.get(kind, "installation"),
            "instances": [{"attributes": values} for values in attributes]}


def _first_apply_state(*extra: dict[str, Any]) -> dict[str, Any]:
    """Terraform's state as a first apply that stopped part way leaves it: the network, the
    runner's account and Round 2's cluster made (and a data source, which is no resource)."""

    return {"version": 4, "resources": [
        _resource("google_compute_network", {"name": TERRAFORM_INSTALLATION_NAME}),
        _resource("google_service_account", {"email": RUNNER_ACCOUNT}),
        _resource("google_alloydb_cluster", {"cluster_id": TERRAFORM_CLUSTERS["r2"]}),
        _resource("google_project", {"name": "example"}, mode="data"),
        *extra,
    ]}


class StoppedWorkspace:
    """A workspace holding what a stopped provision makes there: the run's credentials named in
    `standing`, each there until deleted. Everything else reads absent."""

    def __init__(self, order: list[str], *standing: str) -> None:
        self.standing = set(standing)

        def get(name: str) -> dict[str, Any]:
            if name not in self.standing:
                raise Missing("does not exist")
            account = APP_ACCOUNT if name == SERVICE_CREDENTIAL else STORAGE_ACCOUNT
            return {"name": name, "comment": f"Lakebase Anti-Demo {STOPPED_RUN}",
                    "owner": "operator@example.com", "created_by": "operator@example.com",
                    "databricks_gcp_service_account": {"email": account}}

        def delete(name: str, **options: Any) -> None:
            assert options == {"force": True}
            order.append(f"delete {name}")
            self.standing.discard(name)

        self.storage_credentials = SimpleNamespace(get=get, delete=delete)
        self.credentials = SimpleNamespace(get_credential=get, delete_credential=delete)
        self.catalogs = SimpleNamespace(get=_absent)
        self.external_locations = SimpleNamespace(get=_absent)
        self.secrets = SimpleNamespace(list_secrets=_absent)
        self.postgres = SimpleNamespace(get_project=_absent)


def _unsealed_fakes(
    monkeypatch, api: Any, workspace: Any, order: list[str], *,
    standing: tuple[Standing, ...] = (), destroy: Any = None,
) -> list[InventoryScope]:
    """Fakes for a removal from a provision record: the operator signs in as the record's user, no
    Lakebase project of the run stands, the inventory answers `standing` until the destroy and
    nothing after, and `destroy` (by default a recorded success) stands for Terraform. Returns
    each scope the inventory was asked about."""

    scopes: list[InventoryScope] = []
    destroyed = [False]

    def listing(_api: Any, scope: InventoryScope) -> list[Standing]:
        scopes.append(scope)
        return [] if destroyed[0] else list(standing)

    def recorded_destroy(self: GcpUninstall) -> bool:
        order.append("destroy")
        result = destroy(self) if destroy is not None else True
        if destroy is None:
            _rotate_state(self.generation)
        destroyed[0] = True
        return result

    def backups(*args: Any, **kwargs: Any) -> list[str]:
        order.append("backups")
        return DELETE_LISTED_BACKUPS(*args, **kwargs)

    monkeypatch.setattr("databricks.sdk.WorkspaceClient", lambda **_k: workspace)
    monkeypatch.setattr(gcp_lifecycle, "gcp_client", lambda _inputs: api)
    monkeypatch.setattr("server.lifecycle._verify_databricks_identity",
                        lambda _profile: "operator@example.com")
    monkeypatch.setattr("server.lifecycle._get_lakebase_project_or_none",
                        lambda _identity, project_id, profile=None: None)
    monkeypatch.setattr(workspace.postgres, "get_project", _absent)
    monkeypatch.setattr(gcp_uninstall, "inventory", listing)
    monkeypatch.setattr(gcp_uninstall, "_direct_residue", lambda *a, **kw: [])
    monkeypatch.setattr(gcp_uninstall, "delete_listed_backups", backups)
    monkeypatch.setattr(GcpUninstall, "_destroy", recorded_destroy)
    return scopes


def _no_backups() -> tuple[str, str, Response]:
    return ("GET", "/backups?", ok({}))


@pytest.mark.parametrize("variables", [True, False])
def test_a_different_credential_at_the_stopped_runs_name_is_not_deleted(
    tmp_path, monkeypatch, variables,
):
    generation = _stopped(tmp_path, variables=variables)
    order = []
    workspace = StoppedWorkspace(order, STORAGE_CREDENTIAL)
    get = workspace.storage_credentials.get
    changed = ({"databricks_gcp_service_account": {"email": APP_ACCOUNT}}
               if variables else {"created_by": "other@example.com"})
    workspace.storage_credentials.get = lambda name: {**get(name), **changed}
    api, _, _ = client([_no_backups()])
    _unsealed_fakes(monkeypatch, api, workspace, order)
    with pytest.raises(GcpSetupError, match="Unity Catalog"):
        GcpUninstall(STOPPED_INPUTS, generation).run(yes=True)
    assert not order and generation.provision_record.exists()


def test_an_install_stopped_in_its_first_apply_is_destroyed_from_its_generation_and_proved_gone(
    tmp_path, monkeypatch, capsys,
) -> None:
    # Without this, `gcp-cleanup` said "No owned demo manifest exists" here, and the installer's
    # own zone remedy (remove the installation and install again) could not be followed.
    generation = _stopped(tmp_path, state=_first_apply_state())
    order: list[str] = []
    workspace = StoppedWorkspace(order, STORAGE_CREDENTIAL, SERVICE_CREDENTIAL)
    listing = ok({"backups": [
        # Round 2's cluster stood until its first backups: a continuous one carries no label.
        backup("contin-bkp-r2", TERRAFORM_CLUSTERS["r2"], "2026-01-01T03:00:00Z",
               kind="CONTINUOUS"),
        backup("contin-bkp-theirs", "someone-elses", "2026-01-01T03:00:00Z", kind="CONTINUOUS"),
    ]})
    # The last list is ALL GONE's: the run's backups read again by the rule they were deleted by.
    api, transport, _ = client([("GET", "/backups?", listing), ("GET", "/backups?", listing),
                                _backup_read(listing.body["backups"][0]),
                                *_deleted("contin-bkp-r2"), _no_backups()])
    run, calls = _terraform([None])
    scopes = _unsealed_fakes(
        monkeypatch, api, workspace, order,
        standing=(Standing(TERRAFORM_CLUSTERS["r2"], CLUSTER_TYPE, "run label"),),
        destroy=lambda self: destroy_infra(self.generation, run=run, sleep=lambda _s: None,
                                           echo=lambda _l: None))
    report = GcpUninstall(STOPPED_INPUTS, generation).run(yes=True)

    assert report.found == [
        "infra/gcp's Terraform state: 3 resources",
        f"storage credential {STORAGE_CREDENTIAL}", f"service credential {SERVICE_CREDENTIAL}",
        f"GCP {CLUSTER_TYPE} {TERRAFORM_CLUSTERS['r2']}",
        f"GCP {BACKUP_TYPE} contin-bkp-r2",
    ]
    # Terraform first, while the accounts its bindings name exist; the backups once no cluster
    # stands to take another; the credentials last.
    assert order == ["destroy", "backups", f"delete {SERVICE_CREDENTIAL}",
                     f"delete {STORAGE_CREDENTIAL}"]
    assert report.removed == ["infra/gcp", "AlloyDB backup contin-bkp-r2",
                              f"service credential {SERVICE_CREDENTIAL}",
                              f"storage credential {STORAGE_CREDENTIAL}"]
    # The destroy the sealed path uses: the generation's own state, variables and password.
    (init, _), (destroy, options) = calls
    assert f"-backend-config=path={generation.state}" in init
    assert destroy[:2] == ["terraform", "destroy"] and f"-var-file={generation.tfvars}" in destroy
    assert options["env"]["TF_VAR_alloydb_password"] == "correct-horse-battery-staple"
    # ALL GONE over the scope read before the destroy: the run's label, what infra/gcp names from
    # the record, what the state named, and the four accounts' IAM bindings.
    assert len(scopes) == 2 and scopes[0] is scopes[1]
    scope = scopes[0]
    assert (scope.run_id, scope.region) == (STOPPED_RUN, REGION)
    assert {("network", TERRAFORM_INSTALLATION_NAME), ("bucket", TERRAFORM_INSTALLATION_NAME),
            ("service_account", RUNNER_ACCOUNT), ("service_account", SPARK_ACCOUNT)} <= {
        (item.kind, item.name) for item in scope.named}
    assert set(scope.members) == {f"serviceAccount:{account}" for account in (
        RUNNER_ACCOUNT, SPARK_ACCOUNT, APP_ACCOUNT, STORAGE_ACCOUNT)}
    assert report.survivors == [] and not transport.script
    # Archived, never deleted, as a sealed installation's generation is.
    assert not generation.root.exists()
    (archive,) = tmp_path.glob(".anti-demo-gcp.removed-*")
    assert (archive / "provision.json").exists() and (archive / "terraform.tfstate").exists()
    assert f"ALL GONE: run {STOPPED_RUN}." in capsys.readouterr().out


@pytest.mark.parametrize("standing", [
    (STORAGE_CREDENTIAL, SERVICE_CREDENTIAL),
    # One the run made, and one an earlier removal already deleted: absent is fine.
    (STORAGE_CREDENTIAL,),
    (),
])
def test_with_no_state_only_the_credentials_are_removed_and_one_already_gone_is_skipped(
    tmp_path, monkeypatch, standing,
) -> None:
    # The install stopped after making the two credentials and before Terraform recorded anything.
    generation = _stopped(tmp_path, variables=False)
    order: list[str] = []
    workspace = StoppedWorkspace(order, *standing)
    # Two lists to find and delete the backups, and ALL GONE's to prove none is left.
    api, transport, _ = client([_no_backups(), _no_backups(), _no_backups()])

    def no_terraform(*_args: Any, **_kwargs: Any) -> Any:
        raise AssertionError("no state: Terraform has nothing to destroy")

    _unsealed_fakes(monkeypatch, api, workspace, order, destroy=lambda self: destroy_infra(
        self.generation, run=no_terraform, sleep=lambda _s: None, echo=lambda _l: None))
    report = GcpUninstall(STOPPED_INPUTS, generation).run(yes=True)
    deleted = [name for name in (SERVICE_CREDENTIAL, STORAGE_CREDENTIAL) if name in standing]
    assert order == ["destroy", "backups", *(f"delete {name}" for name in deleted)]
    assert "infra/gcp" not in report.removed and not workspace.standing
    assert report.survivors == [] and not transport.script
    assert list(tmp_path.glob(".anti-demo-gcp.removed-*")) and not generation.root.exists()


def test_a_destroy_that_fails_stops_the_removal_and_keeps_the_generation_for_a_rerun(
    tmp_path, monkeypatch,
) -> None:
    generation = _stopped(tmp_path, state=_first_apply_state())
    order: list[str] = []
    workspace = StoppedWorkspace(order, STORAGE_CREDENTIAL, SERVICE_CREDENTIAL)
    refused = subprocess.CompletedProcess(
        ["terraform"], 1, "", "│ Error: googleapi: Error 403: Permission denied on resource\n")
    run, _ = _terraform([refused])
    api, _, _ = client([_no_backups()])
    _unsealed_fakes(monkeypatch, api, workspace, order, destroy=lambda self: destroy_infra(
        self.generation, run=run, sleep=lambda _s: None, echo=lambda _l: None))
    with pytest.raises(GcpSetupError, match="terraform destroy failed"):
        GcpUninstall(STOPPED_INPUTS, generation).run(yes=True)
    # Nothing after the destroy ran: the credentials Terraform's bindings name are kept, and so is
    # every file a rerun of the removal, or of the install, reads.
    assert order == ["destroy"]
    assert workspace.standing == {STORAGE_CREDENTIAL, SERVICE_CREDENTIAL}
    assert all(path.exists() for path in (generation.provision_record, generation.tfvars,
                                          generation.state, generation.admin_password))
    assert not list(tmp_path.glob(".anti-demo-gcp.removed-*"))

    # Run again once Google lets the destroy through: it picks up where it stopped.
    api, _, _ = client([_no_backups(), _no_backups(), _no_backups()])
    _unsealed_fakes(monkeypatch, api, workspace, order)
    GcpUninstall(STOPPED_INPUTS, generation).run(yes=True)
    assert list(tmp_path.glob(".anti-demo-gcp.removed-*"))


@pytest.mark.parametrize("state", [_first_apply_state(), None], ids=["state", "no state"])
def test_a_dry_run_with_no_manifest_lists_what_it_found_and_removes_nothing(
    tmp_path, monkeypatch, capsys, state,
) -> None:
    generation = _stopped(tmp_path, state=state)
    before = sorted(path.name for path in generation.root.iterdir())
    order: list[str] = []
    workspace = StoppedWorkspace(order, STORAGE_CREDENTIAL, SERVICE_CREDENTIAL)
    api, transport, _ = client([_no_backups()])
    _unsealed_fakes(monkeypatch, api, workspace, order)
    report = GcpUninstall(STOPPED_INPUTS, generation).run(yes=False)
    assert report.found == [
        *(["infra/gcp's Terraform state: 3 resources"] if state else []),
        f"storage credential {STORAGE_CREDENTIAL}", f"service credential {SERVICE_CREDENTIAL}"]
    assert report.removed == [] and order == []
    assert [method for method, _, _ in transport.calls] == ["GET"]  # the backups' one read
    assert sorted(path.name for path in generation.root.iterdir()) == before
    out = capsys.readouterr().out
    assert f"FOUND storage credential {STORAGE_CREDENTIAL}" in out
    assert "DRY RUN: nothing was removed." in out


def test_with_neither_a_manifest_nor_a_record_there_is_nothing_to_remove(
    tmp_path, capsys,
) -> None:
    # Only the password: the install stopped in its preflight, before it named its run.
    generation = Generation(tmp_path / ".anti-demo-gcp")
    generation.ensure()
    generation.admin_password.write_text("correct-horse-battery-staple\n", encoding="utf-8")
    for yes in (False, True):
        report = GcpUninstall(STOPPED_INPUTS, generation).run(yes=yes)
        assert (report.found, report.removed) == ([], [])
    assert [path.name for path in generation.root.iterdir()] == ["admin-password"]
    assert "NOTHING TO REMOVE" in capsys.readouterr().out


@pytest.mark.parametrize("name", ["app-source.json", "runner-refresh.json", "round6-backfill.json"])
@pytest.mark.parametrize("provision", [False, True])
def test_later_stage_receipts_are_never_mistaken_for_a_pre_manifest_stop(
    tmp_path, monkeypatch, name, provision,
):
    generation = _stopped(tmp_path, variables=False) if provision else Generation(tmp_path)
    marker = generation.root / name
    marker.write_text("{}")

    def refuse(*args, **kwargs):
        pytest.fail("a lost manifest reached the workspace")

    monkeypatch.setattr("server.lifecycle._verify_databricks_identity", refuse)
    monkeypatch.setattr("databricks.sdk.WorkspaceClient", refuse)
    for yes in (False, True):
        with pytest.raises(GcpSetupError, match=name):
            GcpUninstall(STOPPED_INPUTS, generation).run(yes=yes)
    assert marker.exists()


def test_a_late_runner_record_blocks_archiving_an_unsealed_generation(tmp_path, monkeypatch):
    generation = _stopped(tmp_path, variables=False)
    api, _, _ = client([_no_backups(), _no_backups(), _no_backups()])

    def changed(removal):
        (removal.generation.root / "runner-refresh.json").write_text("{}")
        return False

    _unsealed_fakes(monkeypatch, api, StoppedWorkspace([]), [], destroy=changed)
    with pytest.raises(GcpSetupError, match="not ALL GONE"):
        GcpUninstall(STOPPED_INPUTS, generation).run(yes=True)
    assert generation.provision_record.exists()


def test_a_run_with_no_manifest_that_went_past_its_first_apply_is_refused_before_any_removal(
    tmp_path, monkeypatch,
) -> None:
    # A Lakebase project of the run means its manifest was lost, not left unwritten: only the
    # manifest seals what the later stages made, and removing Google's half alone would orphan
    # Databricks'.
    generation = _stopped(tmp_path, state=_first_apply_state())
    order: list[str] = []
    workspace = StoppedWorkspace(order, STORAGE_CREDENTIAL, SERVICE_CREDENTIAL)
    project = f"anti-demo-{INSTALLATION.replace('-', '')}-r1"
    for yes in (False, True):
        api, _, _ = client([_no_backups()])
        _unsealed_fakes(monkeypatch, api, workspace, order)
        workspace.postgres.get_project = _project_reader(
            SimpleNamespace(round_environments=None), {project})
        with pytest.raises(GcpSetupError, match=f"Lakebase project {project} is made only once a "
                                                "manifest exists.*put it back at"):
            GcpUninstall(STOPPED_INPUTS, generation).run(yes=yes)
    assert order == [] and workspace.standing == {STORAGE_CREDENTIAL, SERVICE_CREDENTIAL}
    # So is a generation holding a file the installer writes only once its manifest exists.
    generation.app_record.write_text(json.dumps({"name": "lakebase-anti-demo"}), encoding="utf-8")
    api, _, _ = client([_no_backups()])
    _unsealed_fakes(monkeypatch, api, workspace, order)
    with pytest.raises(GcpSetupError, match="the App's record app.json is made only once"):
        GcpUninstall(STOPPED_INPUTS, generation).run(yes=True)
    assert order == [] and generation.root.exists()


def test_a_run_with_no_manifest_refuses_force_round6_before_anything_is_read(
    tmp_path, monkeypatch,
) -> None:
    # Nothing of Round 6 is made before a manifest, so the token has nothing to override, and one
    # typed here was meant for an installation that sealed its Round 6: maybe another than this.
    generation = _stopped(tmp_path, state=_first_apply_state())
    order: list[str] = []
    workspace = StoppedWorkspace(order, STORAGE_CREDENTIAL, SERVICE_CREDENTIAL)
    api, transport, _ = client([])
    _unsealed_fakes(monkeypatch, api, workspace, order)
    signed_in: list[str] = []
    monkeypatch.setattr("server.lifecycle._verify_databricks_identity",
                        lambda profile: signed_in.append(profile) or "operator@example.com")
    for yes in (False, True):
        with pytest.raises(GcpSetupError, match=f"run {STOPPED_RUN} has no manifest, so it has no "
                                                "Round 6 seal for --force-round6 to override: run "
                                                "this again without it. Nothing was removed."):
            GcpUninstall(STOPPED_INPUTS, generation).run(yes=yes, force_round6=STOPPED_RUN)
    assert order == [] and transport.calls == [] and signed_in == []
    assert workspace.standing == {STORAGE_CREDENTIAL, SERVICE_CREDENTIAL}
    assert generation.root.exists()


def test_a_removal_with_no_manifest_runs_as_the_databricks_user_its_record_sealed(
    tmp_path, monkeypatch,
) -> None:
    # The profile is read from outside the generation, so it is held to the record, as every
    # resumed install is: a profile signed in as someone else is refused before any read.
    generation = _stopped(tmp_path, state=_first_apply_state())
    order: list[str] = []
    api, transport, _ = client([])
    _unsealed_fakes(monkeypatch, api, StoppedWorkspace(order), order)
    monkeypatch.setattr("server.lifecycle._verify_databricks_identity",
                        lambda _profile: "someone@example.com")
    with pytest.raises(GcpSetupError, match="set up by operator@example.com, not "
                                            "someone@example.com: set DATABRICKS_PROFILE"):
        GcpUninstall(STOPPED_INPUTS, generation).run(yes=True)
    assert order == [] and transport.calls == []


def test_terraforms_state_without_its_variables_is_refused_before_anything_is_read(
    tmp_path, monkeypatch,
) -> None:
    # The installer writes the variables before the apply, so a state without them was edited by
    # hand; a destroy could not evaluate infra/gcp, and the removal must not get half way.
    generation = _stopped(tmp_path, variables=False, state=_first_apply_state())
    order: list[str] = []
    api, transport, _ = client([])
    _unsealed_fakes(monkeypatch, api, StoppedWorkspace(order), order)
    with pytest.raises(GcpSetupError, match="state is in .* but its variables "
                                            r"\(terraform.tfvars.json\) are not"):
        GcpUninstall(STOPPED_INPUTS, generation).run(yes=False)
    assert order == [] and transport.calls == []


@pytest.mark.parametrize("written", ["", '{"version": 4, "resour', "[]"],
                         ids=["empty", "cut short", "not a state"])
@pytest.mark.parametrize("file", ["terraform.tfstate", "terraform.tfstate.backup"])
def test_a_state_an_apply_left_unreadable_is_named_before_anything_is_read(
    tmp_path, monkeypatch, file, written,
) -> None:
    # An apply killed while it wrote its state can leave the file cut short. The removal names the
    # file rather than stopping on a JSON error, or worse, half way.
    generation = _stopped(tmp_path, state=_first_apply_state())
    (generation.root / file).write_text(written, encoding="utf-8")
    order: list[str] = []
    api, transport, _ = client([])
    _unsealed_fakes(monkeypatch, api, StoppedWorkspace(order, STORAGE_CREDENTIAL), order)
    with pytest.raises(GcpSetupError, match=f"Terraform's state .*{re.escape(file)} can't be "
                                            "read .* Nothing was removed"):
        GcpUninstall(STOPPED_INPUTS, generation).run(yes=True)
    assert order == [] and transport.calls == [] and generation.root.exists()


def test_the_names_a_stopped_run_is_found_by_are_the_ones_terraform_gives_it() -> None:
    assert infra_cluster_names(STOPPED_RUN, INSTALLATION) == TERRAFORM_CLUSTERS
    assert infra_named_resources(STOPPED_RUN, INSTALLATION, project=PROJECT, region=REGION) == (
        NamedResource("network", TERRAFORM_INSTALLATION_NAME),
        NamedResource("subnetwork", f"{TERRAFORM_INSTALLATION_NAME}-subnet", REGION),
        NamedResource("global_address", f"{TERRAFORM_INSTALLATION_NAME}-psa"),
        NamedResource("firewall", f"{TERRAFORM_INSTALLATION_NAME}-internal"),
        NamedResource("router", f"{TERRAFORM_INSTALLATION_NAME}-router", REGION),
        NamedResource("address", f"{TERRAFORM_INSTALLATION_NAME}-nat", REGION),
        # Cloud NAT's other three at the default count (network.tf's nat_extra, 2026-11-12).
        NamedResource("address", f"{TERRAFORM_INSTALLATION_NAME}-nat-2", REGION),
        NamedResource("address", f"{TERRAFORM_INSTALLATION_NAME}-nat-3", REGION),
        NamedResource("address", f"{TERRAFORM_INSTALLATION_NAME}-nat-4", REGION),
        NamedResource("bucket", TERRAFORM_INSTALLATION_NAME),
        NamedResource("service_account", RUNNER_ACCOUNT),
        NamedResource("service_account", SPARK_ACCOUNT),
    )
    # The default prefix and NAT address count, and every round locals.tf names a cluster for.
    variables = _terraform_text("variables.tf")
    prefix = re.search(r'variable "name_prefix" \{.*?default = "([^"]+)"', variables)
    assert prefix is not None and prefix.group(1) == INFRA_NAME_PREFIX
    count = re.search(r'variable "nat_address_count" \{.*?default = (\d+) ', variables)
    assert count is not None and int(count.group(1)) == INFRA_NAT_ADDRESS_COUNT == 4
    assert 'all_round_keys = toset(["r2", "r3", "r4", "r5", "r6"])' in _terraform_text("locals.tf")
    assert set(TERRAFORM_CLUSTERS) == set(INFRA_ROUND_KEYS)


def _terraform_text(name: str) -> str:
    """One of infra/gcp's files with its whitespace collapsed, so `terraform fmt`'s alignment
    never reads as a change."""

    return " ".join((TERRAFORM_ROOT / name).read_text(encoding="utf-8").split())


@pytest.mark.parametrize(("file", "expressions"), [
    ("locals.tf", (
        'stable_id_base = var.installation_id != null ? var.installation_id : var.run_id',
        'round => "i${substr(sha256("${trimspace(local.stable_id_base)}:${round}"), 0, 20)}'
        '-${round}"',
        'app_slug = "i${substr(sha256("${trimspace(local.stable_id_base)}:app"), 0, 20)}-app"',
        'identity_slug = "i${substr(sha256("${trimspace(local.stable_id_base)}:identity"), 0, '
        '20)}"',
        'name_stem = "${substr(var.name_prefix, 0, 12)}-${substr(var.run_id, 0, 8)}"',
        'round => "${local.name_stem}-${slug}"',
        'installation_name = "${local.name_stem}-${local.app_slug}"',
        'runner_service_account_id = "${local.identity_slug}-runner"',
        'spark_service_account_id = "${local.identity_slug}-spark"')),
    ("network.tf", (
        "name = local.installation_name", 'name = "${local.installation_name}-subnet"',
        'name = "${local.installation_name}-psa"', 'name = "${local.installation_name}-internal"',
        'name = "${local.installation_name}-nat"', 'name = "${local.installation_name}-router"',
        "count = var.nat_address_count - 1",
        'name = "${local.installation_name}-nat-${count.index + 2}"')),
    ("storage.tf", ("name = local.installation_name",)),
    ("identity.tf", ("account_id = local.runner_service_account_id",
                     "account_id = local.spark_service_account_id")),
    ("alloydb.tf", ("cluster_id = local.v7_round_resource_names[each.key]",)),
])
def test_the_name_mirror_still_matches_infra_gcps_own_expressions(file, expressions) -> None:
    # The mirror finds what a stopped run left without its outputs. If infra/gcp names a resource
    # another way, this fails before a removal looks in the wrong place: update the mirror and the
    # Terraform-evaluated names above together.
    text = _terraform_text(file)
    assert [expression for expression in expressions if expression not in text] == []


def test_the_scope_and_the_backups_also_take_what_terraforms_state_names(tmp_path) -> None:
    # Names a state holds are asked for even where they part from the mirror, from the state and
    # from the copy Terraform keeps beside it, which still names what a destroy removed.
    renamed = _resource("google_alloydb_cluster", {"cluster_id": "renamed-by-hand-r3"})
    firewall = _resource("google_compute_firewall", {"name": "added-by-hand-fw"})
    generation = _stopped(tmp_path, state=_first_apply_state(renamed))
    (generation.root / "terraform.tfstate.backup").write_text(
        json.dumps({"version": 4, "resources": [firewall]}), encoding="utf-8")
    record = ProvisionRecord.read(generation.provision_record)
    scope = unsealed_scope(record, generation, PROJECT)
    assert NamedResource("firewall", "added-by-hand-fw") in scope.named
    assert unsealed_clusters(record, generation) == {*TERRAFORM_CLUSTERS.values(),
                                                     "renamed-by-hand-r3"}


@pytest.mark.parametrize(("written", "count"), [(None, 4), (6, 6)],
                         ids=["the default", "set by hand"])
def test_the_scope_asks_for_every_nat_address_the_apply_was_given(tmp_path, written, count) -> None:
    # A first apply that stopped before writing its state leaves Cloud NAT's addresses only where
    # Cloud Asset's lagging index and these names can find them. The installer freezes
    # the count in the variables, including an explicit non-default count.
    generation = _stopped(tmp_path)
    if written is not None:
        variables = json.loads(generation.tfvars.read_text(encoding="utf-8"))
        assert variables["nat_address_count"] == 4
        generation.tfvars.write_text(json.dumps({**variables, "nat_address_count": written}),
                                     encoding="utf-8")
    record = ProvisionRecord.read(generation.provision_record)
    scope = unsealed_scope(record, generation, PROJECT)
    addresses = [item for item in scope.named if item.kind == "address"]
    assert addresses == [
        NamedResource("address", f"{TERRAFORM_INSTALLATION_NAME}-nat", REGION),
        *(NamedResource("address", f"{TERRAFORM_INSTALLATION_NAME}-nat-{number}", REGION)
          for number in range(2, count + 1))]


def _env_file(tmp_path: Path, text: str) -> dict[str, str]:
    path = tmp_path / ENV_FILE
    path.write_text(text, encoding="utf-8")
    return {"ANTI_DEMO_ENV_FILE": str(path)}


def _legacy_stopped(tmp_path: Path, *, variables: bool = True) -> Generation:
    generation = _stopped(tmp_path, variables=variables)
    record = json.loads(generation.provision_record.read_text())
    for field in ("databricks_profile", "project_id", "warehouse_id"):
        del record[field]
    generation.provision_record.write_text(json.dumps(record))
    return generation


def test_a_new_provision_uses_its_recorded_targets_even_without_tfvars(tmp_path) -> None:
    generation = _stopped(tmp_path, variables=False)
    changed = _env_file(tmp_path, "DATABRICKS_PROFILE=other\nGCP_PROJECT=other-project\n")
    inputs = inputs_from_provision_record(generation, changed)
    assert inputs.databricks_profile == STOPPED_INPUTS.databricks_profile
    assert inputs.project_id == STOPPED_INPUTS.project_id
    generation.tfvars.write_text(json.dumps({"project": "other-project"}))
    with pytest.raises(GcpSetupError, match="project differs from provision.json"):
        inputs_from_provision_record(generation, changed)


def test_with_no_manifest_the_settings_come_from_the_generation_then_where_the_installer_got_them(
    tmp_path,
) -> None:
    generation = _legacy_stopped(tmp_path)
    # The project is Terraform's own, where its state is, whatever is exported since.
    environ = {**_env_file(tmp_path, 'export DATABRICKS_PROFILE="anti-demo-gcp-test"\n'
                                     "GCP_PROJECT=another-project  # moved since\n"),
               "GCP_PROJECT": "exported-project", "DATABRICKS_PROFILE": "exported-profile"}
    inputs = inputs_from_provision_record(generation, environ)
    assert inputs.project_id == PROJECT
    # The profile is the env file's: bootstrap.sh sources it over the shell for the installer.
    assert inputs.databricks_profile == "anti-demo-gcp-test"
    assert (inputs.zone, inputs.app_name) == (f"{REGION}-b", "lakebase-anti-demo")
    # Before Terraform's variables, the project is the env file's, then the environment's.
    generation.tfvars.unlink()
    assert inputs_from_provision_record(generation, environ).project_id == "another-project"
    exported = {**_env_file(tmp_path, "# GCP_PROJECT=commented-out\nDATABRICKS_PROFILE=\n"),
                "GCP_PROJECT": "exported-project", "DATABRICKS_PROFILE": "exported-profile"}
    filled = inputs_from_provision_record(generation, exported)
    assert (filled.project_id, filled.databricks_profile) == ("exported-project",
                                                              "exported-profile")


def test_with_no_manifest_a_setting_in_neither_place_is_named_and_nothing_is_read(tmp_path) -> None:
    generation = _legacy_stopped(tmp_path, variables=False)
    environ = {"ANTI_DEMO_ENV_FILE": str(tmp_path / "absent.env")}
    with pytest.raises(GcpSetupError, match="holds DATABRICKS_PROFILE and GCP_PROJECT, which the "
                                            "manifest would have sealed: set them in"):
        inputs_from_provision_record(generation, environ)
    with pytest.raises(GcpSetupError, match="holds DATABRICKS_PROFILE, which"):
        inputs_from_provision_record(generation, {**environ, "GCP_PROJECT": PROJECT})
    # A value the shell would expand is never read as its letters.
    shell = _env_file(tmp_path, "DATABRICKS_PROFILE=${PROFILE:-anti-demo}\n")
    with pytest.raises(GcpSetupError, match="DATABRICKS_PROFILE in .* is a shell expression"):
        inputs_from_provision_record(generation, {**shell, "GCP_PROJECT": PROJECT})
    quoted = _env_file(tmp_path, "DATABRICKS_PROFILE='anti-demo $literal'\n")
    assert inputs_from_provision_record(generation, {**quoted, "GCP_PROJECT": PROJECT}
                                        ).databricks_profile == "anti-demo $literal"


def _cleanup(monkeypatch, generation_root: Path, *flags: str, yes: bool = True) -> int:
    """`./antidemo gcp-cleanup` against a generation at `generation_root`, with `flags`."""

    monkeypatch.setattr(gcp_lifecycle, "GENERATION", generation_root)
    monkeypatch.setattr("sys.argv",
                        ["antidemo", "gcp-cleanup", *(["--yes"] if yes else []), *flags])
    return cli_module.main()


def test_the_command_says_there_is_nothing_to_remove_and_makes_no_generation(
    tmp_path, monkeypatch, capsys,
) -> None:
    root = tmp_path / ".anti-demo-gcp"
    assert _cleanup(monkeypatch, root) == 0
    out = capsys.readouterr().out
    assert out.startswith("NOTHING TO REMOVE: there is no GCP installation here")
    assert not root.exists()  # the generation's lock would have made it
    # Only the password: a preflight that stopped. Left as it is, nothing archived.
    root.mkdir()
    (root / "admin-password").write_text("correct-horse-battery-staple\n", encoding="utf-8")
    assert _cleanup(monkeypatch, root, yes=False) == 0
    assert "holds no manifest and no provision record" in capsys.readouterr().out
    assert [path.name for path in root.iterdir()] == ["admin-password"]
    assert not list(tmp_path.glob(".anti-demo-gcp.removed-*"))


def test_the_command_removes_a_stopped_run_with_the_settings_launched_from_its_folder(
    tmp_path, monkeypatch, capsys,
) -> None:
    # `./antidemo` carries no installation setting out of .env.bootstrap, and nothing in the
    # legacy generation holds the profile, so the command reads it from the installation's folder.
    generation = _legacy_stopped(tmp_path, variables=False)
    for name in ("DATABRICKS_PROFILE", "GCP_PROJECT", "DATABRICKS_APP_NAME"):
        monkeypatch.delenv(name, raising=False)
    env = _env_file(tmp_path, f"DATABRICKS_PROFILE=anti-demo-gcp-test\nGCP_PROJECT={PROJECT}\n")
    monkeypatch.setenv("ANTI_DEMO_ENV_FILE", env["ANTI_DEMO_ENV_FILE"])
    seen: list[tuple[GcpInputs, bool, str, bool]] = []

    def removal(self: GcpUninstall, *, yes: bool, force_round6: str) -> gcp_uninstall.Removal:
        seen.append((self.inputs, yes, force_round6,
                     lock_is_held(generation_lock_path(self.generation.manifest))))
        return gcp_uninstall.Removal()

    monkeypatch.setattr(GcpUninstall, "run", removal)
    assert _cleanup(monkeypatch, generation.root) == 0
    ((inputs, yes, token, locked),) = seen
    assert (inputs.databricks_profile, inputs.project_id, yes, token, locked) == (
        "anti-demo-gcp-test", PROJECT, True, "", True)
    assert f"from {env['ANTI_DEMO_ENV_FILE']}" in capsys.readouterr().out
    assert not lock_is_held(generation_lock_path(generation.manifest))

    # Neither the file nor the environment naming the profile: the command names it and stops.
    _env_file(tmp_path, f"GCP_PROJECT={PROJECT}\n")
    seen.clear()
    assert _cleanup(monkeypatch, generation.root) == 1
    assert seen == []
    err = capsys.readouterr().err
    assert err.startswith("ERROR run gcp-20260101-0000-abcd has no manifest")
    assert "holds DATABRICKS_PROFILE" in err


def test_the_command_hands_its_force_round6_token_to_round6s_cleanup(
    tmp_path, monkeypatch, capsys,
) -> None:
    # The first live uninstall's state, run again with the token its refusal named.
    manifest = sealed_rounds_manifest()
    generation, order, _ = _sealed_removal(tmp_path, monkeypatch, manifest, bucket_gone=True)
    handed: list[dict[str, Any]] = []
    cleanup_round6 = round6_lifecycle.cleanup_round6

    def recorded(*args: Any, **kwargs: Any) -> tuple[str, ...]:
        handed.append(kwargs)
        return cleanup_round6(*args, **kwargs)

    monkeypatch.setattr("server.round6_lifecycle.cleanup_round6", recorded)
    assert _cleanup(monkeypatch, generation.root, "--force-round6", RUN) == 0
    (kwargs,) = handed
    # The audit record's directory is the generation the command removes, which is archived.
    assert (kwargs["force_token"], kwargs["state_dir"], kwargs["dry_run"]) == (
        RUN, generation.root, False)
    assert f"ALL GONE: run {RUN}." in capsys.readouterr().out
    assert order.index("round4 delete") < order.index("destroy")


def test_the_command_refuses_a_token_that_names_another_installation_before_any_delete(
    tmp_path, monkeypatch, capsys,
) -> None:
    manifest = sealed_rounds_manifest()
    generation, order, _ = _sealed_removal(tmp_path, monkeypatch, manifest, bucket_gone=True)
    assert _cleanup(monkeypatch, generation.root, "--force-round6", "gcp-20260101-0000-abcd") == 1
    err = capsys.readouterr().err
    assert err.startswith("ERROR Cleanup refused: --force-round6 token 'gcp-20260101-0000-abcd' "
                          "does not name this environment")
    # Not even the App was read, let alone removed.
    assert order == [] and generation.manifest.exists()
    assert not lock_is_held(generation_lock_path(generation.manifest))


def test_gcp_cleanups_force_round6_is_argv_only_and_needs_a_value(monkeypatch) -> None:
    # As `cleanup`'s: no default, no environment shortcut, and no bare switch form.
    monkeypatch.setenv("ANTI_DEMO_FORCE_ROUND6", "yes")
    monkeypatch.setenv("FORCE_ROUND6", "yes")
    parser = cli_module._parser()
    assert parser.parse_args(["gcp-cleanup"]).force_round6 == ""
    assert parser.parse_args(["gcp-cleanup", "--yes"]).force_round6 == ""
    assert parser.parse_args(["gcp-cleanup", "--yes", "--force-round6", RUN]).force_round6 == RUN
    with pytest.raises(SystemExit):
        parser.parse_args(["gcp-cleanup", "--yes", "--force-round6"])
