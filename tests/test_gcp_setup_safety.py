"""GCP installer ownership checks, using only scripted CLI answers and temporary generations."""

from __future__ import annotations

import json
import subprocess
from unittest.mock import Mock

import pytest
from databricks.sdk.service.apps import App
from test_gcp_lane_apply_retry import OPERATOR, installed
from test_gcp_lifecycle import inputs, proof_cluster, record, sealed_round4
from test_manifest import _v7_round6
from test_manifest_v9 import gcp_manifest

from server import gcp_deploy, gcp_lifecycle, gcp_uninstall, lifecycle
from server.gcp_api import GcpError
from server.gcp_lifecycle import (
    APP_DESCRIPTION,
    GcpSetup,
    GcpSetupError,
    Generation,
    ensure_app,
    inputs_from_environment,
)
from server.manifest import load_manifest, save_manifest

APP = "my-custom-app"
CLIENT = "app-client"
PENDING = {"name": APP, "creation_pending": True}
CREATED = {"name": APP, "created": True, "client_id": CLIENT}
MISSING = subprocess.CompletedProcess(
    [], 1, "", f"Error: App with name {APP} does not exist or is deleted.")


def live(manifest, **overrides):
    app = App(name=APP, service_principal_client_id=CLIENT, creator=OPERATOR,
              description=gcp_lifecycle._app_description(manifest),
              create_time=manifest.created_at.isoformat()).as_dict()
    return subprocess.CompletedProcess([], 0, json.dumps({**app, **overrides}), "")


@pytest.mark.parametrize("create_confirms", [True, False])
def test_a_new_app_is_recorded_and_reused_even_if_create_lost_its_answer(tmp_path, create_confirms):
    generation = Generation(tmp_path)
    manifest = gcp_manifest()
    manifest.databricks.user = OPERATOR
    verbs = []

    def run(args, **_):
        assert args[:2] == ["databricks", "apps"] and args[3] == APP
        verbs.append(args[2])
        if len(verbs) == 1:
            return MISSING
        if args[2] == "create":
            assert json.loads(generation.app_record.read_text()) == PENDING
            assert args[args.index("--description") + 1] == json.loads(
                live(manifest).stdout)["description"]
            if not create_confirms:
                return subprocess.CompletedProcess(args, 1, "", "compute is still starting")
        return live(manifest)

    for _ in range(2):
        assert ensure_app(generation, manifest.databricks.profile, APP, manifest, run=run) == CLIENT
        assert json.loads(generation.app_record.read_text()) == CREATED
    assert verbs == ["get", "create", "get"] + ([] if create_confirms else ["get"])


@pytest.mark.parametrize("client_id", [CLIENT, "replacement"])
def test_a_partial_create_must_read_the_marker_back_on_the_same_principal(tmp_path, client_id):
    generation = Generation(tmp_path)
    manifest = gcp_manifest()
    manifest.databricks.user = OPERATOR
    partial = App(name=APP, service_principal_client_id=CLIENT)
    reply = subprocess.CompletedProcess([], 0, json.dumps(partial.as_dict()), "")
    run = Mock(side_effect=[MISSING, reply, live(manifest, service_principal_client_id=client_id)])
    if client_id == CLIENT:
        assert ensure_app(generation, manifest.databricks.profile, APP, manifest, run=run) == CLIENT
        assert json.loads(generation.app_record.read_text()) == CREATED
    else:
        with pytest.raises(GcpSetupError, match="client ID"):
            ensure_app(generation, manifest.databricks.profile, APP, manifest, run=run)
        assert json.loads(generation.app_record.read_text()) == PENDING


@pytest.mark.parametrize("other", [
    {"installation_id": "018f6f50-7d3a-7cc1-9d5d-4d9ac8d107a2"},
    {"run_id": "gcp-20261109-other"},
])
def test_a_losing_concurrent_create_cannot_adopt_or_uninstall_the_winner(
    tmp_path, monkeypatch, other,
):
    first, second = gcp_manifest(), gcp_manifest(**other)
    first.databricks.user = second.databricks.user = OPERATOR
    profile = first.databricks.profile
    winner, loser = Generation(tmp_path / "first"), Generation(tmp_path / "second")
    winner.ensure()
    loser.ensure()
    winning_app = None

    def create(args, **_):
        nonlocal winning_app
        if args[2] == "get":
            return MISSING
        winning_app = live(first, description=args[args.index("--description") + 1])
        return winning_app

    assert ensure_app(winner, profile, APP, first, run=create) == CLIENT
    # Both initial reads saw the name free. Same name, creator, and exact creation time.
    conflict = subprocess.CompletedProcess([], 1, "", "Error: RESOURCE_ALREADY_EXISTS")
    run = Mock(side_effect=[MISSING, conflict, winning_app, winning_app])
    for _ in range(2):  # the failed create and the next resume
        with pytest.raises(GcpSetupError, match="cannot verify"):
            ensure_app(loser, profile, APP, second, run=run)
        assert json.loads(loser.app_record.read_text()) == PENDING
    assert [call.args[0][2] for call in run.call_args_list] == ["get", "create", "get", "get"]
    monkeypatch.setattr(gcp_uninstall, "_databricks", Mock(return_value=winning_app))
    with pytest.raises(GcpSetupError, match="pending create"):
        gcp_uninstall.GcpUninstall(inputs(), loser)._app(second)
    assert json.loads(winner.app_record.read_text()) == CREATED


def test_a_legacy_description_is_usable_only_with_a_confirmed_client_id(tmp_path):
    generation = Generation(tmp_path)
    manifest = gcp_manifest()
    manifest.databricks.user = OPERATOR
    legacy = live(manifest, description=APP_DESCRIPTION)
    # Even a successful CLI wait by name must not confirm an unmarked App.
    run = Mock(side_effect=[MISSING, legacy, legacy, legacy])
    for _ in range(2):
        with pytest.raises(GcpSetupError, match="cannot verify"):
            ensure_app(generation, manifest.databricks.profile, APP, manifest, run=run)
        assert json.loads(generation.app_record.read_text()) == PENDING
    assert not gcp_lifecycle.app_made_by_installation(json.loads(legacy.stdout), manifest)
    generation.app_record.write_text(json.dumps(CREATED))
    assert ensure_app(generation, manifest.databricks.profile, APP, manifest, run=run) == CLIENT
    assert generation.app_record.read_text() == json.dumps(CREATED)


def test_only_a_pending_create_with_ownership_evidence_can_adopt_a_live_app(tmp_path):
    generation = Generation(tmp_path)
    manifest = gcp_manifest()
    manifest.databricks.user = OPERATOR
    profile = manifest.databricks.profile
    with pytest.raises(GcpSetupError, match="didn't make it"):
        ensure_app(generation, profile, APP, manifest, run=Mock(return_value=live(manifest)))
    assert not generation.app_record.exists()
    timed_out = Mock(side_effect=[MISSING, subprocess.TimeoutExpired(["apps", "create"], 1800)])
    with pytest.raises(subprocess.TimeoutExpired):
        ensure_app(generation, profile, APP, manifest, run=timed_out)
    assert json.loads(generation.app_record.read_text()) == PENDING
    for changed in ({"creator": "someone@example.com"}, {"description": "another App"},
                    {"create_time": "2000-01-01T00:00:00Z"}):
        with pytest.raises(GcpSetupError, match="didn't make it"):
            ensure_app(generation, profile, APP, manifest,
                       run=Mock(return_value=live(manifest, **changed)))
        assert json.loads(generation.app_record.read_text()) == PENDING
    run = Mock(return_value=live(manifest))
    assert ensure_app(generation, profile, APP, manifest, run=run) == CLIENT
    assert run.call_count == 1 and json.loads(generation.app_record.read_text()) == CREATED


def test_a_pending_create_can_retry_only_the_same_missing_app(tmp_path):
    generation = Generation(tmp_path)
    generation.app_record.write_text(json.dumps(PENDING))
    manifest = gcp_manifest()
    manifest.databricks.user = OPERATOR
    profile = manifest.databricks.profile
    absent = subprocess.CompletedProcess([], 1, "", "Error: RESOURCE_DOES_NOT_EXIST")
    run = Mock(side_effect=[absent, subprocess.CompletedProcess([], 1, "", "failed"), MISSING])
    with pytest.raises(GcpSetupError, match="DATABRICKS_APP_NAME"):
        ensure_app(generation, profile, "another-app", manifest, run=run)
    assert not run.called
    with pytest.raises(GcpSetupError, match="could not create"):
        ensure_app(generation, profile, APP, manifest, run=run)
    assert generation.app_record.read_text() == json.dumps(PENDING)
    retry = Mock(side_effect=[MISSING, live(manifest)])
    assert ensure_app(generation, profile, APP, manifest, run=retry) == CLIENT
    assert json.loads(generation.app_record.read_text()) == CREATED


@pytest.mark.parametrize("invalid", [
    "{", "{}", '{"name":"my-custom-app","created":true}',
    json.dumps({"name": APP, "client_id": CLIENT}),
    json.dumps({**CREATED, "created": False}),
    json.dumps({**CREATED, "creation_pending": True}),
])
def test_a_damaged_app_record_is_preserved(tmp_path, invalid):
    generation = Generation(tmp_path)
    generation.app_record.write_text(invalid)
    manifest = gcp_manifest()
    run = Mock()
    with pytest.raises(GcpSetupError, match=r"app\.json"):
        ensure_app(generation, manifest.databricks.profile, APP, manifest, run=run)
    assert not run.called and generation.app_record.read_text() == invalid


@pytest.mark.parametrize("response", [
    subprocess.CompletedProcess([], 1, "", "Error: PERMISSION_DENIED"),
    subprocess.CompletedProcess([], 1, "", f"App {APP} does not exist or you have no permission"),
    subprocess.CompletedProcess([], 1, "", "Error: i/o timeout"),
    subprocess.CompletedProcess([], 1, "", "Error: profile not found"),
    subprocess.CompletedProcess([], 1, "", "Error: App with name another-app does not exist"),
    subprocess.CompletedProcess([], 1, "", ""),
    subprocess.CompletedProcess([], 0, "not JSON", ""),
    subprocess.CompletedProcess([], 0, "null", ""),
    subprocess.CompletedProcess([], 0, "{}", ""),
])
@pytest.mark.parametrize("prior", [None, CREATED])
def test_a_failed_lookup_never_writes_an_intent_or_starts_a_create(tmp_path, prior, response):
    generation = Generation(tmp_path)
    if prior:
        generation.app_record.write_text(json.dumps(prior))
    run = Mock(return_value=response)
    manifest = gcp_manifest()
    with pytest.raises(GcpSetupError):
        ensure_app(generation, manifest.databricks.profile, APP, manifest, run=run)
    assert run.call_count == 1 and run.call_args.args[0][2] == "get"
    if prior:
        assert generation.app_record.read_text() == json.dumps(prior)
    else:
        assert not generation.app_record.exists()


@pytest.mark.parametrize("prior", [CREATED, PENDING])
@pytest.mark.parametrize("seal", [4, 6])
def test_no_replacement_or_adoption_over_a_sealed_client_id(tmp_path, prior, seal):
    generation = Generation(tmp_path)
    generation.app_record.write_text(json.dumps(prior))
    manifest = sealed_round4()
    manifest.databricks.user = OPERATOR
    if seal == 6:
        manifest.round4 = None  # even while Round 4 is being repaired
        manifest.round6 = _v7_round6(manifest.round_lakebase(6))
    for answer in (MISSING, live(manifest)):
        run = Mock(return_value=answer)
        with pytest.raises(GcpSetupError, match="client ID"):
            ensure_app(generation, manifest.databricks.profile, APP, manifest, run=run)
        assert all(call.args[0][2] == "get" for call in run.call_args_list)
        assert generation.app_record.read_text() == json.dumps(prior)


def test_a_recorded_app_is_not_recreated_or_replaced_even_before_the_rounds_are_sealed(tmp_path):
    generation = Generation(tmp_path)
    generation.app_record.write_text(json.dumps(CREATED))
    manifest = gcp_manifest()
    for answer in (MISSING, live(manifest, service_principal_client_id="different")):
        run = Mock(return_value=answer)
        with pytest.raises(GcpSetupError, match="client ID"):
            ensure_app(generation, manifest.databricks.profile, APP, manifest, run=run)
        assert run.call_count == 1 and generation.app_record.read_text() == json.dumps(CREATED)


@pytest.mark.parametrize("setting", ["", APP, "another-app", "lakebase-anti-demo"])
def test_resume_uses_the_recorded_name_for_lookup_and_deploy_or_refuses_before_either(
    tmp_path, monkeypatch, setting,
):
    setup, infra, _ = installed(tmp_path, monkeypatch, [])
    generation = setup.generation
    manifest = load_manifest(generation.manifest)
    manifest.round4 = sealed_round4().round4
    manifest.round4.app_service_principal_client_id = CLIENT
    save_manifest(manifest, generation.manifest)
    generation.app_record.write_text(json.dumps(CREATED))
    env = {"DATABRICKS_PROFILE": manifest.databricks.profile, "GCP_PROJECT": inputs().project_id,
           "DATABRICKS_WAREHOUSE_ID": inputs().warehouse_id, "ANTI_DEMO_OPERATOR_IP": "192.0.2.10"}
    if setting:
        env["DATABRICKS_APP_NAME"] = setting
    setup = GcpSetup(inputs_from_environment(env), generation)
    run = Mock(side_effect=[live(manifest)])
    monkeypatch.setattr(gcp_lifecycle, "ensure_app", lambda *args: ensure_app(*args, run=run))
    deploy = Mock(return_value="https://app.example.com")
    monkeypatch.setattr(gcp_deploy, "deploy", deploy)
    if setting in ("", APP):
        setup.run()
        assert run.call_args.args[0][2:4] == ["get", APP]
        assert deploy.call_args.kwargs["app_name"] == APP
    else:
        with pytest.raises(GcpSetupError, match="DATABRICKS_APP_NAME"):
            setup.run()
        assert not run.called and not deploy.called and not infra.applies
    assert generation.app_record.read_text() == json.dumps(CREATED)


@pytest.mark.parametrize("sealed", [True, False])
@pytest.mark.parametrize(("field", "setting"), [
    ("databricks_profile", "DATABRICKS_PROFILE"),
    ("project_id", "GCP_PROJECT"),
    ("warehouse_id", "DATABRICKS_WAREHOUSE_ID"),
])
def test_resuming_cannot_retarget_the_manifest_or_a_stopped_provision(
    tmp_path, monkeypatch, sealed, field, setting,
):
    generation = Generation(tmp_path)
    if sealed:
        save_manifest(sealed_round4(), generation.manifest)
    else:
        record().write(generation.provision_record)
    monkeypatch.setattr(GcpSetup, "_scrub_other_clouds", lambda _: None)
    monkeypatch.setattr(gcp_lifecycle, "_require_terraform_version", lambda: None)
    monkeypatch.setenv("ANTI_DEMO_MANIFEST", "set-by-test")
    monkeypatch.setattr(lifecycle, "_verify_databricks_identity", lambda _: pytest.fail("lookup"))
    with pytest.raises(GcpSetupError, match=setting):
        GcpSetup(inputs(**{field: "another"}), generation)._run_once()
    assert not generation.admin_password.exists()


def test_resume_checks_the_other_round_and_legacy_terraform_variables(tmp_path):
    generation = Generation(tmp_path)
    setup = GcpSetup(inputs(), generation)
    manifest = sealed_round4()
    manifest.round6 = _v7_round6(manifest.round_lakebase(6))
    with pytest.raises(GcpSetupError, match="DATABRICKS_WAREHOUSE_ID"):
        setup._resume_identity(manifest)
    record().write(generation.provision_record)
    legacy = json.loads(generation.provision_record.read_text())
    for name in ("project_id", "databricks_profile", "warehouse_id"):
        del legacy[name]
    generation.provision_record.write_text(json.dumps(legacy))
    generation.tfvars.write_text(json.dumps({"project": "different"}))
    with pytest.raises(GcpSetupError, match="GCP_PROJECT"):
        setup._resume_identity(None)
    generation.tfvars.write_text(json.dumps({"project": inputs().project_id}))
    assert setup._resume_identity(None) == OPERATOR
    for key in ("run_id", "installation_id"):
        generation.tfvars.write_text(json.dumps({"project": inputs().project_id, key: "other"}))
        with pytest.raises(GcpSetupError, match=key):
            setup._resume_identity(None)


@pytest.mark.parametrize(("state", "readback"), [
    ("Failed", {"state": "READY"}),
    ("Timeout", {"state": "DELETING"}),
    ("Succeeded", {"state": "DELETING"}),
    ("Succeeded", GcpError("cluster r2-src-proof could not be read")),
])
def test_an_unconfirmed_delete_never_records_or_announces_a_proof(
    tmp_path, monkeypatch, capsys, state, readback,
):
    setup, _, _ = installed(tmp_path, monkeypatch, [])
    setup.generation.restore_proof.unlink()
    api = Mock(project=setup.inputs.project_id)
    api.get_cluster.side_effect = [None, proof_cluster(), readback]
    api.wait_operation.side_effect = [("Succeeded", {}), (state, {})]
    monkeypatch.setattr(gcp_lifecycle, "gcp_client", lambda _: api)
    with pytest.raises((GcpSetupError, GcpError), match="r2-src-proof"):
        setup._run_once()
    api.delete_cluster.assert_called_once_with("us-west1", "r2-src-proof", force=False)
    assert not setup.generation.restore_proof.exists()
    assert "proof cluster is deleted" not in capsys.readouterr().out


@pytest.mark.parametrize("result", [
    subprocess.CompletedProcess([], 0, '{"terraform_version":"1.11.9"}', ""),
    subprocess.CompletedProcess([], 0, '{"terraform_version":"1.12.0-rc1"}', ""),
    subprocess.CompletedProcess([], 1, '{"terraform_version":"1.12.0"}', "failed"),
    subprocess.CompletedProcess([], 0, "not JSON", ""),
    subprocess.CompletedProcess([], 0, "{}", ""),
    subprocess.TimeoutExpired(["terraform", "version"], 30),
    FileNotFoundError("terraform"),
])
@pytest.mark.parametrize("resume", [False, True])
def test_even_direct_setup_checks_terraform_before_any_provision(tmp_path, monkeypatch,
                                                               result, resume):
    generation = Generation(tmp_path)
    if resume:
        record().write(generation.provision_record)
    monkeypatch.setattr(GcpSetup, "_scrub_other_clouds", lambda _: None)
    monkeypatch.setenv("ANTI_DEMO_MANIFEST", "set-by-test")
    monkeypatch.setattr(lifecycle, "_verify_databricks_identity", lambda _: pytest.fail("lookup"))
    run = Mock(side_effect=[result])
    monkeypatch.setattr(subprocess, "run", run)
    with pytest.raises(GcpSetupError, match=r"Terraform >= 1\.12"):
        GcpSetup(inputs(), generation).run()
    assert run.call_count == 1 and run.call_args.args[0] == ["terraform", "version", "-json"]
    assert not generation.admin_password.exists() and not generation.tfvars.exists()


@pytest.mark.parametrize("version", ["1.12.0", "1.12.2+ent", "1.13.1", "2.0.0"])
def test_terraform_release_at_or_above_the_gcp_floor_is_accepted(monkeypatch, version):
    response = subprocess.CompletedProcess([], 0, json.dumps({"terraform_version": version}), "")
    monkeypatch.setattr(subprocess, "run", Mock(return_value=response))
    gcp_lifecycle._require_terraform_version()
