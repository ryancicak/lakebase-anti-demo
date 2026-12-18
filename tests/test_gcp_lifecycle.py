"""server/gcp_lifecycle.py: the GCP installer's own rules, without Google or Databricks.

Identifiers are placeholders and addresses documentation space (RFC 5737), as the identifier guard
requires. The live run is the release bar's; this is what that run can rely on.
"""

from __future__ import annotations

import base64
import json
import re
import subprocess
from datetime import UTC, datetime, timedelta
from pathlib import Path
from types import SimpleNamespace
from typing import Any

import pytest
from databricks.sdk.errors import NotFound
from databricks.sdk.service.catalog import DataSourceFormat, SchemaInfo, TableInfo, TableType
from databricks.sdk.service.pipelines import PipelinePermissions
from databricks.sdk.service.postgres import Branch, Project, SyncedTable
from test_gcp_api import PROJECT, client, ok
from test_gcp_manifest import manifest as gcp_section
from test_lifecycle import pipeline_payload
from test_manifest import _round5_round4_resources
from test_manifest_v9 import gcp_manifest

from server import lifecycle
from server.gcp_lifecycle import (
    OPEN_DELTA_UNREADABLE_FEATURES,
    ROUND4_SOURCE_PROPERTIES,
    ROUND_KEYS,
    TERRAFORM_ATTEMPTS,
    GcpInputs,
    GcpSetup,
    GcpSetupError,
    Generation,
    ProvisionRecord,
    Terraform,
    alloydb_material,
    backup_start_hour,
    default_zone,
    ensure_unity_catalog,
    ensure_unity_credentials,
    gs,
    inputs_from_environment,
    inputs_from_manifest,
    make_source_readable,
    merge_terraform_vars,
    new_admin_password,
    new_manifest,
    new_provision_record,
    new_run_id,
    only_retryable,
    operator_principal,
    prepare_round4_source,
    prove_restore,
    repair_round4_source,
    round4_source_location,
    seal_clusters,
    seal_lakebase,
    terraform_vars,
    uc_names,
    verify_readyz,
)
from server.gcp_preflight import CDF_PREVIEW_CHECK, Finding, check_cdf_preview
from server.manifest import DemoManifest, load_manifest, save_manifest
from server.model_score import ModelScoreContract

REPO = Path(__file__).resolve().parents[1]
NOW = datetime(2026, 11, 9, 20, 57, tzinfo=UTC)
INSTALLATION = "018f6f50-7d3a-7cc1-9d5d-4d9ac8d107a1"
EGRESS = (("198.51.100.0/24", "203.0.113.0/24"), 1_790_000_000)


def inputs(**changes: Any) -> GcpInputs:
    values: dict[str, Any] = {
        "databricks_profile": "anti-demo-gcp-test", "project_id": PROJECT,
        "owner": "operator@example.com", "operator_cidr": "192.0.2.10/32",
        "warehouse_id": "0123456789abcdef"}
    return GcpInputs(**{**values, **changes})


def record(**changes: Any) -> ProvisionRecord:
    return new_provision_record(
        inputs(**{k: v for k, v in changes.items() if k in ("zone", "ttl_hours")}),
        databricks_user="operator@example.com", principal="operator@example.com",
        region="us-west1", egress=EGRESS, run_id="gcp-20991231-2359-test",
        installation_id=INSTALLATION, now=NOW)


def _cluster(key: str, number: int) -> dict[str, Any]:
    cluster_id = f"lakebase-anti-demo-{key}"
    return {"cluster_id": cluster_id,
            "cluster": f"projects/{PROJECT}/locations/us-west1/clusters/{cluster_id}",
            "instance_id": f"{cluster_id}-primary",
            "instance": f"projects/{PROJECT}/locations/us-west1/clusters/{cluster_id}/instances/"
                        f"{cluster_id}-primary",
            "private_ip": f"10.20.0.{number}", "public_ip": f"203.0.113.{20 + number}",
            "port": 5432, "pooler_port": 6432, "admin_login": "postgres",
            "database_version": "POSTGRES_17", "cpu_count": 2, "zone": "us-west1-b",
            "database_flags": {"password.enforce_complexity": "on"},
            "authorized_networks": ["192.0.2.10/32", "198.51.100.0/24"]}


def _account(name: str, domain: str = PROJECT) -> dict[str, str]:
    return {"email": f"{name}@{domain}.iam.gserviceaccount.com"}


OUTPUTS: dict[str, Any] = {
    "project": {"value": PROJECT}, "region": {"value": "us-west1"}, "zone": {"value": "us-west1-b"},
    "network": {"value": {"name": "lakebase-anti-demo-net", "id": "n", "self_link": "s"}},
    "subnet": {"value": {"name": "lakebase-anti-demo-subnet", "cidr": "10.10.0.0/24"}},
    "psa_range": {"value": {"name": "lakebase-anti-demo-psa", "address": "10.20.0.0",
                            "prefix_length": 20, "cidr": "10.20.0.0/20"}},
    "nat_address": {"value": "203.0.113.5"},
    "alloydb_clusters": {"value": {"r2": _cluster("r2", 2), "r3": _cluster("r3", 3)}},
    "bucket": {"value": {"name": "example-anti-demo-bucket", "url": "gs://example-anti-demo-bucket",
                         "location": "US-WEST1"}},
    "bucket_prefixes": {"value": {"r4_source": "r4-source", "r6_history": "r6-history",
                                  "change_feed": "change-feed", "datastream": "datastream",
                                  "runner_archive": "runner", "spark_jobs": "spark/jobs",
                                  "spark_jars": "spark/jars", "uc_managed": "uc"}},
    "service_accounts": {"value": {
        "runner": _account("anti-demo-runner"), "spark": _account("anti-demo-spark"),
        "app": _account("db-uc-credential-app", "uc-example"),
        "storage_credential": _account("db-uc-credential-storage", "uc-example")}},
    "secrets": {"value": {
        "alloydb_password": {"secret_id": "lakebase-anti-demo-i0000-alloydb-password",
                             "name": f"projects/{PROJECT}/secrets/"
                                     "lakebase-anti-demo-i0000-alloydb-password",
                             "version": "1"},
        "runner_control": {}}},
}


# --- Inputs --------------------------------------------------------------------------------------


def test_the_inputs_are_four_values_and_the_optional_ones_and_no_other_clouds() -> None:
    env = {"DATABRICKS_PROFILE": "p", "GCP_PROJECT": PROJECT,
           "ANTI_DEMO_OPERATOR_IP": "192.0.2.10",
           "GCP_POLICY_LABELS": "team=demo, cost-center=field",
           "GCP_LEASE_DATE_LABEL": "removeafter", "GCP_ZONE": "us-west1-c",
           "DATABRICKS_WAREHOUSE_ID": "w", "ANTI_DEMO_OWNER": "o@example.com"}
    values = inputs_from_environment(env)
    assert values.project_id == PROJECT and values.zone == "us-west1-c"
    assert values.policy_labels == {"team": "demo", "cost-center": "field"}
    assert values.lease_date_label == "removeafter" and values.warehouse_id == "w"
    assert values.operator_cidr == "192.0.2.10/32" and values.owner == "o@example.com"
    bare = inputs_from_environment({"DATABRICKS_PROFILE": "p", "GCP_PROJECT": PROJECT,
                                    "ANTI_DEMO_OPERATOR_IP": "192.0.2.10"})
    assert bare.zone is None and bare.policy_labels == {} and bare.app_name == "lakebase-anti-demo"
    for prefix in ("custom-install", bare.name_prefix):
        settings = inputs_from_environment({**env, "TF_VAR_name_prefix": prefix})
        variables = terraform_vars(record(), settings, storage_credential_service_account="s",
                                    service_credential_service_account="a")
        assert variables["name_prefix"] == prefix
    with pytest.raises(GcpSetupError, match="TF_VAR_name_prefix"):
        inputs_from_environment({**env, "TF_VAR_name_prefix": "invalid--prefix"})
    with pytest.raises(GcpSetupError, match="needs DATABRICKS_PROFILE, GCP_PROJECT"):
        inputs_from_environment({})
    assert not any(name.startswith(("AWS_", "AZURE_")) for name in GcpInputs.__dataclass_fields__)


def test_the_run_id_fits_terraforms_rule_and_names_the_edition() -> None:
    run_id = new_run_id(NOW)
    assert run_id.startswith("gcp-20261109-2057-") and len(run_id) == 22
    rule = re.search(r'variable "run_id" \{(.*?)\n\}',
                     (REPO / "infra/gcp/variables.tf").read_text(encoding="utf-8"), re.S)
    assert rule is not None and "<= 24" in rule.group(1)
    assert re.fullmatch(r"[a-z0-9](?:[a-z0-9-]*[a-z0-9])", run_id) and "--" not in run_id


def test_the_admin_password_satisfies_alloydbs_complexity_flag() -> None:
    password = new_admin_password()
    assert 16 <= len(password) <= 128
    assert re.search(r"[A-Z]", password) and re.search(r"[a-z]", password)
    assert re.search(r"[0-9]", password) and re.search(r"[^A-Za-z0-9]", password)
    assert new_admin_password() != password


def test_the_zone_and_the_backup_hour_are_chosen_from_the_region_and_the_clock() -> None:
    assert default_zone("us-west1") == "us-west1-b"
    assert backup_start_hour(NOW) == 22  # 20:57 + 5 min is past 21:00, so the next hour is 22
    assert backup_start_hour(datetime(2026, 11, 9, 20, 50, tzinfo=UTC)) == 21
    assert backup_start_hour(datetime(2026, 11, 9, 23, 58, tzinfo=UTC)) == 1


def test_the_provision_record_keeps_what_a_lost_manifest_would_lose(tmp_path) -> None:
    kept = record()
    assert kept.zone == "us-west1-b" and kept.automated_backup_start_hour_utc == 22
    assert kept.expires_at == NOW + timedelta(hours=72)
    assert record(zone="us-west1-c").zone == "us-west1-c"
    kept.write(tmp_path / "provision.json")
    assert (tmp_path / "provision.json").stat().st_mode & 0o077 == 0
    assert ProvisionRecord.read(tmp_path / "provision.json") == kept


def test_terraform_is_given_the_identity_the_settings_and_never_the_password() -> None:
    values = terraform_vars(record(), inputs(),
                            storage_credential_service_account=OUTPUTS["service_accounts"]["value"][
                                "storage_credential"]["email"],
                            service_credential_service_account=OUTPUTS["service_accounts"]["value"][
                                "app"]["email"])
    assert values["run_id"] == "gcp-20991231-2359-test"
    assert values["installation_id"] == INSTALLATION
    assert values["expires_at"] == str(int((NOW + timedelta(hours=72)).timestamp()))
    assert values["expires_at"].isdigit()
    assert values["rounds"] == ["r2", "r3"] == list(ROUND_KEYS)
    assert values["round5_runner_count"] == 0
    assert values["automated_backup_start_hour_utc"] == 22
    assert values["databricks_egress_cidrs"] == ["198.51.100.0/24", "203.0.113.0/24"]
    assert values["zone"] == "us-west1-b" and values["manage_iam_bindings"] is True
    assert "alloydb_password" not in values and "policy_labels" not in values
    labeled = terraform_vars(record(), inputs(policy_labels={"team": "demo"},
                                              lease_date_label="removeafter"),
                             storage_credential_service_account="a@b.iam.gserviceaccount.com",
                             service_credential_service_account="c@d.iam.gserviceaccount.com")
    assert labeled["policy_labels"] == {"team": "demo"}
    assert labeled["lease_date_label"] == "removeafter"
    # Every key is a variable infra/gcp declares, so the apply never sees an undeclared one.
    declared = set(re.findall(r'^variable "([a-z0-9_]+)"',
                              (REPO / "infra/gcp/variables.tf").read_text(encoding="utf-8"), re.M))
    assert set(labeled) <= declared, set(labeled) - declared


# --- Terraform -----------------------------------------------------------------------------------


def test_the_lanes_second_apply_happens_only_when_the_variables_change(tmp_path: Path) -> None:
    # The first install (2026-11-09) applied r2 and r3 before the Round 4 and 6 lanes existed; its
    # next run merges the lanes' variables and applies again, and a run after that applies nothing.
    path = tmp_path / "terraform.tfvars.json"
    path.write_text(json.dumps({"rounds": ["r2", "r3"], "round5_runner_count": 0,
                                "project": PROJECT}), encoding="utf-8")
    wanted = {"rounds": ["r2", "r3", "r4", "r6"], "datastream_cidrs": ["203.0.113.5/32"]}
    assert merge_terraform_vars(path, wanted) is True
    written = json.loads(path.read_text(encoding="utf-8"))
    assert written["rounds"] == ["r2", "r3", "r4", "r6"]
    assert written["datastream_cidrs"] == ["203.0.113.5/32"]
    assert written["project"] == PROJECT and written["round5_runner_count"] == 0
    assert (path.stat().st_mode & 0o777) == 0o600
    assert merge_terraform_vars(path, wanted) is False
    assert json.loads(path.read_text(encoding="utf-8")) == written
    # A missing file is written whole.
    fresh = tmp_path / "fresh.tfvars.json"
    assert merge_terraform_vars(fresh, wanted) is True
    assert json.loads(fresh.read_text(encoding="utf-8")) == wanted


@pytest.mark.parametrize("log, retry", [
    ("Error: Error waiting for Creating Instance: ABORTED: unable to queue the operation", True),
    ("│ Error: Error applying IAM policy: Error 400: Service account "
     "anti-demo-runner@example-project.iam.gserviceaccount.com does not exist.", True),
    ("Error: googleapi: Error 409: already exists\n\nError: Error 403: permission denied", False),
    ("Apply complete! Resources: 0 added, 0 changed, 0 destroyed.", False),
])
def test_a_run_is_asked_again_only_when_every_error_is_one_a_second_run_gets_past(
    log: str, retry: bool
) -> None:
    assert only_retryable(log) is retry


class Shell:
    """A scripted `terraform`: plan's exit code, then each apply's."""

    def __init__(self, plan: int, applies: list[int],
                 outputs: dict[str, Any] | None = None) -> None:
        self.plan, self.applies, self.outputs = plan, list(applies), outputs or {}
        self.calls: list[tuple[list[str], dict[str, str]]] = []

    def __call__(self, arguments: list[str], **kwargs: Any) -> subprocess.CompletedProcess[str]:
        self.calls.append((arguments, dict(kwargs.get("env") or {})))
        command = arguments[1]
        if command == "init":
            return subprocess.CompletedProcess(arguments, 0, "", "")
        if command == "plan":
            return subprocess.CompletedProcess(arguments, self.plan, "", "")
        if command == "show":
            return subprocess.CompletedProcess(arguments, 0, json.dumps({
                "complete": True, "applyable": True, "errored": False,
                "resource_changes": [{"change": {"actions": ["create"]}}],
            }), "")
        if command == "apply":
            code = self.applies.pop(0)
            return subprocess.CompletedProcess(
                arguments, code, "", "" if code == 0 else
                "Error: ABORTED: unable to queue the operation")
        if command == "output":
            return subprocess.CompletedProcess(arguments, 0, json.dumps(self.outputs), "")
        raise AssertionError(arguments)


def _generation(tmp_path: Path) -> Generation:
    generation = Generation(tmp_path / ".anti-demo-gcp")
    generation.ensure()
    generation.admin_password.write_text("Sw0rdfishSw0rdfishSw0rdfishAa1-\n", encoding="utf-8")
    generation.tfvars.write_text(json.dumps({"run_id": "gcp-20991231-2359-test"}), encoding="utf-8")
    return generation


def test_the_password_reaches_terraform_as_a_write_only_variable_and_nothing_else_does(
    tmp_path,
) -> None:
    shell = Shell(plan=2, applies=[0])
    echoed: list[str] = []
    Terraform(_generation(tmp_path), inputs(), run=shell, sleep=lambda _: None,
              echo=echoed.append).apply()
    commands = [arguments[1] for arguments, _ in shell.calls]
    assert commands == ["init", "plan", "show", "apply"]
    (_, _), (plan, _), (show, _), (apply, _) = shell.calls
    assert f"-out={show[-1]}" in plan and apply[-1] == show[-1]
    assert not Path(show[-1]).parent.exists()
    init, _ = shell.calls[0]
    assert f"-backend-config=path={tmp_path / '.anti-demo-gcp' / 'terraform.tfstate'}" in init
    for arguments, env in shell.calls:
        assert env["TF_VAR_alloydb_password"] == "Sw0rdfishSw0rdfishSw0rdfishAa1-"
        assert env["TF_IN_AUTOMATION"] == "1"
        assert "Sw0rdfish" not in " ".join(arguments)
    tfvars = (tmp_path / ".anti-demo-gcp" / "terraform.tfvars.json").read_text(encoding="utf-8")
    assert "alloydb_password" not in tfvars
    assert echoed == ["APPLY infra/gcp (attempt 1 of 3)"]


@pytest.mark.parametrize("actions", [
    ["delete"], ["delete", "create"], ["create", "delete"], ["forget"], [], ["unexpected"],
])
def test_setup_does_not_apply_destructive_terraform_plans(tmp_path, actions):
    shell = Shell(plan=2, applies=[])

    def run(args, **kwargs):
        result = shell(args, **kwargs)
        if args[1] == "show":
            payload = json.loads(result.stdout)
            payload["resource_changes"].append({"change": {"actions": actions}})
            result.stdout = json.dumps(payload)
        return result

    with pytest.raises(GcpSetupError, match="deletion, replacement"):
        Terraform(_generation(tmp_path), inputs(), run=run).apply()
    assert [args[1] for args, _ in shell.calls] == ["init", "plan", "show"]


@pytest.mark.parametrize("document", ["", "null", "{}", '{"resource_changes":[null]}'])
def test_unreadable_plans_are_not_approved(document):
    with pytest.raises(GcpSetupError, match="Cannot verify"):
        Terraform._require_safe_plan(subprocess.CompletedProcess([], 0, document, ""))


def test_a_plan_with_nothing_to_change_applies_nothing(tmp_path) -> None:
    shell = Shell(plan=0, applies=[])
    echoed: list[str] = []
    Terraform(_generation(tmp_path), inputs(), run=shell, echo=echoed.append).apply()
    assert [arguments[1] for arguments, _ in shell.calls] == ["init", "plan"]
    assert echoed == ["OK    infra/gcp matches its state: nothing to apply"]


def test_a_queued_refusal_is_applied_again_within_the_bound(tmp_path) -> None:
    shell = Shell(plan=2, applies=[1, 0])
    slept: list[float] = []
    Terraform(_generation(tmp_path), inputs(), run=shell, sleep=slept.append,
              echo=lambda _: None).apply()
    assert [arguments[1] for arguments, _ in shell.calls].count("apply") == 2 and slept == [60.0]
    assert [arguments[1] for arguments, _ in shell.calls].count("show") == 2
    exhausted = Shell(plan=2, applies=[1] * TERRAFORM_ATTEMPTS)
    with pytest.raises(GcpSetupError, match="terraform apply failed"):
        Terraform(_generation(tmp_path), inputs(), run=exhausted, sleep=lambda _: None,
                  echo=lambda _: None).apply()


def test_a_zone_out_of_machines_names_only_what_a_run_can_still_change() -> None:
    # The zone is sealed in provision.json and the tfvars at the first provision, so GCP_ZONE set
    # later changes nothing: the old advice to set it sent the operator round the same refusal.
    from server.gcp_lifecycle import _remedy

    said = _remedy("Error: Error waiting for instance to create: The zone 'projects/"
                   "example-project/zones/us-west1-b' does not have enough resources available "
                   "to fulfill the request.")
    assert "GCP_ZONE chooses the zone only before an installation's first run" in said
    assert "Run the same command again later" in said
    assert "(./antidemo gcp-cleanup --yes) and install again with GCP_ZONE set" in said
    assert "Set GCP_ZONE to another zone" not in said
    assert _remedy("Error: ZONE_RESOURCE_POOL_EXHAUSTED") == said
    assert _remedy("Apply complete! Resources: 2 added, 0 changed, 0 destroyed.") == ""


# --- Sealing from the outputs --------------------------------------------------------------------


def test_each_rounds_cluster_is_sealed_from_terraforms_output() -> None:
    sealed = seal_clusters(OUTPUTS)
    assert sorted(sealed) == ["r2", "r3"]
    assert sealed["r2"].cluster == "lakebase-anti-demo-r2"
    assert sealed["r2"].instance == "lakebase-anti-demo-r2-primary"
    assert sealed["r2"].resource_name.endswith("/clusters/lakebase-anti-demo-r2")
    assert sealed["r2"].public_ip == "203.0.113.22" and sealed["r2"].private_ip == "10.20.0.2"
    assert sealed["r3"].shape == "AlloyDB 2 vCPU · 16 GiB · basic"
    # The seal names Terraform's Secret Manager secret (what the restore adapters, the Spark
    # batches and the runners read), never the App's secret-scope key for the same value: the
    # first install (2026-11-10) sealed the key and every restore bout would have read a 404.
    assert {seal.password_secret for seal in sealed.values()} == {
        "lakebase-anti-demo-i0000-alloydb-password"}
    assert "alloydb-admin-password" not in {seal.password_secret for seal in sealed.values()}
    with pytest.raises(GcpSetupError, match="expected"):
        seal_clusters({**OUTPUTS, "alloydb_clusters": {"value": {"r2": _cluster("r2", 2)}}})
    with pytest.raises(GcpSetupError, match="alloydb_password"):
        seal_clusters({**OUTPUTS, "secrets": {"value": {"runner_control": {}}}})


def test_the_first_manifest_is_v9_gcp_sealed_from_the_outputs_and_builds_no_round_yet() -> None:
    manifest = new_manifest(record(), inputs(), OUTPUTS)
    assert (manifest.manifest_version, manifest.cloud, manifest.status) == (
        9, "gcp", "provisioning")
    assert manifest.aws is None and manifest.azure is None and manifest.gcp is not None
    assert manifest.created_at == NOW and manifest.expires_at == NOW + timedelta(hours=72)
    gcp = manifest.gcp
    assert (gcp.project_id, gcp.region, gcp.zone) == (PROJECT, "us-west1", "us-west1-b")
    assert gcp.network == "lakebase-anti-demo-net" and gcp.bucket == "example-anti-demo-bucket"
    assert gcp.private_services_range == "10.20.0.0/20" and gcp.nat_address == "203.0.113.5"
    assert gcp.databricks_egress_cidrs == ("198.51.100.0/24", "203.0.113.0/24")
    assert gcp.app_service_account == "db-uc-credential-app@uc-example.iam.gserviceaccount.com"
    assert gcp.runner_service_account.startswith("anti-demo-runner@")
    assert sorted(gcp.clusters) == ["r2", "r3"] and gcp.unity_catalog is None
    assert manifest.databricks.project_id == f"anti-demo-{INSTALLATION.replace('-', '')}-r1"
    assert manifest.databricks.user == "operator@example.com"
    assert manifest.round_environments is None and manifest.round4 is None


def test_the_first_manifest_cannot_seal_terraform_outputs_from_another_project() -> None:
    with pytest.raises(GcpSetupError, match="GCP_PROJECT"):
        new_manifest(record(), inputs(), {**OUTPUTS, "project": {"value": "another-project"}})


def test_a_sealed_installations_settings_are_read_back_from_its_manifest(tmp_path) -> None:
    generation = Generation(tmp_path / ".anti-demo-gcp")
    generation.ensure()
    generation.app_record.write_text(json.dumps({"name": "my-app", "created": True,
                                                  "client_id": "c"}))
    manifest = gcp_manifest()
    values = inputs_from_manifest(manifest, generation)
    assert values.project_id == manifest.gcp.project_id and values.zone == "us-west1-b"
    assert values.operator_cidr == manifest.gcp.operator_cidr
    assert values.databricks_profile == "anti-demo-gcp-test" and values.app_name == "my-app"


def _endpoint_updates(endpoint: str, limits: str) -> list[list[str]]:
    """`lifecycle._configure_lakebase`'s two commands for one endpoint: its limits, its suspend."""

    tail = ["--timeout", "10m", "-p", "anti-demo-gcp-test", "-o", "json"]
    return [
        ["databricks", "postgres", "update-endpoint", endpoint,
         "spec.autoscaling_limit_min_cu,spec.autoscaling_limit_max_cu", "--json", limits, *tail],
        ["databricks", "postgres", "update-endpoint", endpoint, "spec.suspension", "--json",
         '{"spec": {"suspend_timeout_duration": "60s"}}', *tail],
    ]


def test_the_installer_fixes_round_5s_lakebase_endpoint_at_2_cu_and_the_others_as_before(
        monkeypatch, capsys) -> None:
    # FINDINGS 54, 69 and 79: the pin keeps the r5 endpoint's compute from resizing under the ramp.
    # It is not what handles a login answered XX000 (the GCP runner retries that one). The shared
    # step configures the seven endpoints as on AWS and Azure, then Round 5's is set once more
    # with its floor at its ceiling.
    from test_manifest_v9 import _gcp_lakebase

    from server.models import RoundId

    manifest = new_manifest(record(), inputs(), OUTPUTS)
    stem = f"anti-demo-{INSTALLATION.replace('-', '')}"
    sealed = {f"{stem}-r{number}": _gcp_lakebase(f"{stem}-r{number}", number)
              for number in range(1, 7)}
    sealed[f"{stem}-coord"] = _gcp_lakebase(f"{stem}-coord", 7)
    sent: list[list[str]] = []

    def run(arguments: list[str], **kwargs: Any) -> None:
        sent.append(list(arguments))

    monkeypatch.setattr(lifecycle, "_run", run)
    monkeypatch.setattr(
        lifecycle, "_get_lakebase_project_or_none",
        lambda manifest, *, project_id=None, profile=None: {"project_id": project_id})
    monkeypatch.setattr(lifecycle, "_validate_lakebase_project",
                        lambda manifest, project, *, project_id=None: None)
    monkeypatch.setattr(lifecycle, "_seal_lakebase_environment",
                        lambda manifest, binding: sealed[binding.project_id])

    seal_lakebase(manifest)

    ranged = '{"spec": {"autoscaling_limit_min_cu": 0.5, "autoscaling_limit_max_cu": 2}}'
    expected = [update for number in range(1, 7)
                for update in _endpoint_updates(sealed[f"{stem}-r{number}"].endpoint_name, ranged)]
    expected += _endpoint_updates(
        sealed[f"{stem}-coord"].endpoint_name,
        '{"spec": {"autoscaling_limit_min_cu": 0.5, "autoscaling_limit_max_cu": 1}}')
    expected += _endpoint_updates(
        sealed[f"{stem}-r5"].endpoint_name,
        '{"spec": {"autoscaling_limit_min_cu": 2.0, "autoscaling_limit_max_cu": 2.0}}')
    assert sent == expected
    assert manifest.round_lakebase(RoundId.SURVIVE_CONNECTION_SPIKE) == sealed[f"{stem}-r5"]
    assert manifest.coordination_lakebase == sealed[f"{stem}-coord"]
    lines = capsys.readouterr().out.splitlines()
    assert lines[-1] == "SIZE  Round 5's Lakebase endpoint fixed at 2 CU while awake"
    assert [line for line in lines if "2 CU" in line] == [lines[-1]]


# --- Unity Catalog -------------------------------------------------------------------------------


class Collection:
    def __init__(self, calls: list[tuple[Any, ...]], kind: str, email: str | None = None) -> None:
        self.calls, self.kind, self.items, self.email = calls, kind, set(), email

    def _made(self, name: str) -> Any:
        account = SimpleNamespace(email=self.email) if self.email else None
        return SimpleNamespace(name=name, databricks_gcp_service_account=account)

    def get(self, name: str) -> Any:
        if name not in self.items:
            raise NotFound(f"{self.kind} {name} does not exist")
        return self._made(name)

    def get_credential(self, name: str) -> Any:
        return self.get(name)

    def create(self, name: str, *args: Any, **kwargs: Any) -> Any:
        self.calls.append((self.kind, name, args, kwargs))
        self.items.add(name)
        return self._made(name)

    def create_credential(self, *, name: str, **kwargs: Any) -> Any:
        return self.create(name, **kwargs)


class Workspace:
    def __init__(self) -> None:
        self.calls: list[tuple[Any, ...]] = []
        self.storage_credentials = Collection(
            self.calls, "storage_credential",
            "db-uc-credential-storage@uc-example.iam.gserviceaccount.com")
        self.credentials = Collection(
            self.calls, "credential", "db-uc-credential-app@uc-example.iam.gserviceaccount.com")
        self.external_locations = Collection(self.calls, "external_location")
        self.catalogs = Collection(self.calls, "catalog")


def test_the_two_credentials_are_made_before_terraform_and_their_accounts_handed_to_it() -> None:
    workspace = Workspace()
    storage, app = ensure_unity_credentials("gcp-20991231-2359-test", workspace)
    assert storage == "db-uc-credential-storage@uc-example.iam.gserviceaccount.com"
    assert app == "db-uc-credential-app@uc-example.iam.gserviceaccount.com"
    kinds = [(call[0], call[1]) for call in workspace.calls]
    assert kinds == [("storage_credential", "anti_demo_gcp_20991231_2359_test_uc"),
                     ("credential", "anti_demo_gcp_20991231_2359_test_app")]
    storage_call = workspace.calls[0][3]
    assert storage_call["skip_validation"] is True
    assert type(storage_call["databricks_gcp_service_account"]).__name__ == (
        "DatabricksGcpServiceAccountRequest")
    assert workspace.calls[1][3]["purpose"].value == "SERVICE"
    made = len(workspace.calls)
    assert ensure_unity_credentials("gcp-20991231-2359-test", workspace) == (storage, app)
    assert len(workspace.calls) == made


def test_unity_catalog_is_made_on_the_installations_own_bucket_and_sealed() -> None:
    manifest = new_manifest(record(), inputs(), OUTPUTS)
    workspace = Workspace()
    ensure_unity_catalog(manifest, OUTPUTS, workspace)
    kinds = [call[0] for call in workspace.calls]
    assert kinds == [*["external_location"] * 4, "catalog"]
    urls = {call[2][0] for call in workspace.calls if call[0] == "external_location"}
    assert urls == {f"gs://example-anti-demo-bucket/{prefix}/"
                    for prefix in ("uc", "r4-source", "r6-history", "change-feed")}
    credentials = {call[2][1] for call in workspace.calls if call[0] == "external_location"}
    assert credentials == {"anti_demo_gcp_20991231_2359_test_uc"}
    catalog = next(call for call in workspace.calls if call[0] == "catalog")
    assert catalog[3]["storage_root"] == "gs://example-anti-demo-bucket/uc/catalog/"
    sealed = manifest.gcp.unity_catalog
    names = uc_names(manifest.run_id)
    assert sealed is not None
    assert sealed.catalog == names["catalog"] == "anti_demo_gcp_20991231_2359_test"
    assert sealed.external_locations["r4_source"] == names["r4_source"]
    assert sealed.app_service_credential == names["app_service_credential"]
    made = len(workspace.calls)
    ensure_unity_catalog(manifest, OUTPUTS, workspace)
    assert len(workspace.calls) == made
    assert gs("b", "/uc/", "catalog") == "gs://b/uc/catalog/"


# --- Round 4's source ----------------------------------------------------------------------------

#: Round 4's source and synced table on the catalog of `gcp_manifest()`'s run.
CATALOG = "anti_demo_gcp_20261109_test"
SOURCE_SCHEMA = "anti_demo_gcp_20261109_test"
ONLINE_SCHEMA = "anti_demo_online_gcp_20261109_test"
SEALED_SOURCE = f"`{CATALOG}`.`{SOURCE_SCHEMA}`.`model_scores_source`"
SYNCED_TABLE = f"synced_tables/{CATALOG}.{ONLINE_SCHEMA}.model_scores"
OPERATOR = "operator@example.com"


def sealed_round4(**gcp_overrides: Any) -> DemoManifest:
    """A READY installation with Round 4's Lakebase half sealed, as the first install's was when
    run 7 (2026-11-10) stopped on the proof batch."""

    gcp_overrides.setdefault("unity_catalog", {
        "storage_credential": f"{CATALOG}_uc", "catalog": CATALOG,
        "app_service_credential": f"{CATALOG}_app",
        "external_locations": {"r4_source": f"{CATALOG}_r4_source"}})
    manifest = gcp_manifest(gcp=gcp_section(**gcp_overrides))
    manifest.databricks.user = OPERATOR
    lakebase = manifest.round_lakebase(4)
    source = SEALED_SOURCE.replace("`", "")
    round4 = _round5_round4_resources().model_copy(update={
        "warehouse_id": inputs().warehouse_id, "setup_principal": OPERATOR,
        "source_table_full_name": source, "storage_catalog": CATALOG,
        "storage_schema": "anti_demo_sync_gcp_20261109_test", "physical_schema": ONLINE_SCHEMA,
        "synced_table_id": SYNCED_TABLE.removeprefix("synced_tables/"),
        "synced_table_resource_name": SYNCED_TABLE,
        "contract_sha256": ModelScoreContract(
            pipeline_id="pipeline-id", source_table=source,
            synced_table=f"anti_demo.{ONLINE_SCHEMA}.model_scores").sha256,
        "project_uid": lakebase.project_uid, "branch_uid": lakebase.branch_uid,
        "branch": lakebase.branch_name, "endpoint_name": lakebase.endpoint_name})
    return manifest.model_copy(update={"round4": round4})


def source_table(kind: TableType = TableType.EXTERNAL) -> TableInfo:
    location = (f"gs://example-anti-demo-bucket/r4-source/external/{SOURCE_SCHEMA}/"
                "model_scores_source")
    if kind == TableType.MANAGED:
        location = (f"gs://example-anti-demo-bucket/r4-source/{SOURCE_SCHEMA}/"
                    "__unitystorage/schemas/schema-placeholder/tables/table-placeholder")
    return TableInfo(
        full_name=SEALED_SOURCE.replace("`", ""), name="model_scores_source", catalog_name=CATALOG,
        schema_name=SOURCE_SCHEMA, owner=OPERATOR, created_by=OPERATOR, table_type=kind,
        table_id="table-placeholder", data_source_format=DataSourceFormat.DELTA,
        storage_location=location)


class Warehouse:
    """`lifecycle._sql_statement`, scripted: SHOW TBLPROPERTIES answers from `properties`; a DROP
    FEATURE takes its feature away, or raises `refusal` when one is given."""

    def __init__(self, properties: dict[str, str], *, refusal: str = "",
                 journal: list[tuple[str, str]] | None = None) -> None:
        self.properties = dict(properties)
        self.refusal = refusal
        self.journal: list[tuple[str, str]] = [] if journal is None else journal
        self.statements: list[str] = []

    def __call__(self, profile: str, warehouse_id: str, statement: str, **_: Any) -> dict[str, Any]:
        self.statements.append(statement)
        self.journal.append(("sql", statement))
        if statement.startswith("SHOW TBLPROPERTIES "):
            return {"manifest": {"schema": {"columns": [{"name": "key"}, {"name": "value"}]}},
                    "result": {"data_array": [list(item) for item in self.properties.items()]}}
        if " DROP FEATURE " in statement:
            if self.refusal:
                raise RuntimeError(self.refusal)
            self.properties.pop(f"delta.feature.{statement.rsplit(' ', 1)[1]}", None)
        return {}


class SyncedTables:
    """`workspace.postgres`: a synced table that is still read `lingers` times after its delete."""

    def __init__(self, journal: list[tuple[str, str]], *, present: bool = True,
                 lingers: int = 2) -> None:
        self.journal, self.present, self.lingers = journal, present, lingers
        self.deleting = False
        lakebase = sealed_round4().round_lakebase(4)
        project = f"projects/{lakebase.project_id}"
        self.project = Project.from_dict({
            "name": project, "project_id": lakebase.project_id, "uid": lakebase.project_uid,
            "status": {"pg_version": 17, "project_id": lakebase.project_id}})
        self.branch = Branch(name=lakebase.branch_name, branch_id="production", parent=project,
                             uid=lakebase.branch_uid)
        # GCP's GET can omit spec and flatten fields into status the typed SDK does not retain.
        self.sync = SyncedTable.from_dict({
            "name": SYNCED_TABLE, "uid": "synced-table-uid",
            "synced_table_id": SYNCED_TABLE.removeprefix("synced_tables/"),
            "status": {"project": project, "pipeline_id": "pipeline-id",
                       "source_table_full_name": SEALED_SOURCE.replace("`", ""),
                       "branch": lakebase.branch_name}})

    def get_project(self, name: str) -> Project:
        assert name == "projects/install-r4"
        return self.project

    def get_branch(self, name: str) -> Branch:
        assert name == "projects/install-r4/branches/production"
        return self.branch

    def delete_synced_table(self, name: str) -> Any:
        self.journal.append(("delete", name))
        if not self.present:
            raise NotFound(f"Synced table {name} does not exist")
        self.deleting = True
        return SimpleNamespace(name=f"operations/delete-{name}")  # the SDK's operation, unread

    def get_synced_table(self, name: str) -> Any:
        self.journal.append(("get", name))
        if self.present and (not self.deleting or self.lingers > 0):
            if self.deleting:
                self.lingers -= 1
            return self.sync
        self.present = False
        raise NotFound(f"Synced table {name} does not exist")


class RepairWorkspace:
    """SDK-shaped UC and Postgres reads, and the complete GET the typed pipeline omits."""

    def __init__(self, table: TableInfo | Exception | None, postgres: SyncedTables) -> None:
        self.postgres = postgres
        self.source = table
        self.schema = SchemaInfo(full_name=f"{CATALOG}.{SOURCE_SCHEMA}",
                                 owner=OPERATOR, created_by=OPERATOR)
        self.sink = TableInfo(
            full_name=SYNCED_TABLE.removeprefix("synced_tables/"), owner=OPERATOR,
            created_by=OPERATOR, pipeline_id="pipeline-id") if postgres.present else None
        self.tables = SimpleNamespace(get=self.get_table)
        self.schemas = SimpleNamespace(get=lambda name: self.schema)
        manifest = sealed_round4()
        self.pipeline = (pipeline_payload(manifest, lifecycle._round4_names(manifest))
                         if postgres.present else None)
        self.api_client = SimpleNamespace(do=self.read_pipeline)
        self.acl = PipelinePermissions.from_dict({
            "object_id": "/pipelines/pipeline-id",
            "access_control_list": [{"user_name": OPERATOR, "all_permissions": [
                {"permission_level": "IS_OWNER", "inherited": False}]}]})
        self.pipelines = SimpleNamespace(get_permissions=lambda pipeline_id: self.acl,
                                         delete=self.delete_pipeline)

    def get_table(self, name: str) -> TableInfo:
        if name == SEALED_SOURCE.replace("`", ""):
            table = self.source
            if ("sql", f"DROP TABLE IF EXISTS {SEALED_SOURCE}") in self.postgres.journal:
                table = None
        else:
            assert name == SYNCED_TABLE.removeprefix("synced_tables/")
            table = None if self.postgres.deleting and not self.postgres.present else self.sink
        if table is None:
            raise NotFound(f"Table '{name}' does not exist.")
        if isinstance(table, Exception):
            raise table
        return table

    def read_pipeline(self, method: str, path: str) -> dict[str, Any]:
        assert method == "GET" and path == "/api/2.0/pipelines/pipeline-id"
        if self.pipeline is None:
            raise NotFound("Pipeline pipeline-id does not exist.")
        return self.pipeline

    def delete_pipeline(self, pipeline_id: str) -> None:
        self.postgres.journal.append(("pipeline", pipeline_id))
        self.pipeline = None


class Ticks:
    def __init__(self) -> None:
        self.now = 0.0
        self.slept: list[float] = []

    def sleep(self, seconds: float) -> None:
        self.slept.append(seconds)
        self.now += seconds

    def clock(self) -> float:
        return self.now


def run_repair(
    manifest: DemoManifest, table: Any, postgres: SyncedTables, generation: Generation, *,
    echo: list[str] | None = None, ticks: Ticks | None = None,
) -> DemoManifest:
    """`repair_round4_source` against a workspace whose source is `table` (None: no source)."""

    ticks = ticks or Ticks()
    workspace = RepairWorkspace(table, postgres)
    return repair_round4_source(
        manifest, workspace, warehouse_id=inputs().warehouse_id, outputs=OUTPUTS,
        generation=generation, echo=echo.append if echo is not None else (lambda _line: None),
        sleep=ticks.sleep, clock=ticks.clock)


async def test_install_logins_pin_scram_only_for_alloydb(monkeypatch) -> None:
    from dataclasses import replace

    from server.targets import ConnectionMaterial

    calls = []

    async def connect(**options):
        calls.append(options)

    monkeypatch.setattr(lifecycle.psycopg.AsyncConnection, "connect", connect)
    direct = alloydb_material(gcp_manifest(), "r2", "fixture", database="postgres")
    await lifecycle._connect(direct)
    await lifecycle._connect(replace(direct, user="replication_role"), autocommit=True)
    await lifecycle._connect(ConnectionMaterial("db.test", 5432, "postgres", "user", "fixture"))
    assert [call.get("require_auth") for call in calls] == ["scram-sha-256", "scram-sha-256", None]
    assert all(call["sslmode"] == "require" for call in calls)


def test_round_4s_source_is_an_external_table_the_open_delta_reader_can_read(monkeypatch) -> None:
    # Run 7 of the first install (2026-11-10): the source was a MANAGED table this metastore had
    # made catalog-managed, and the proof batch's delta-spark 3.3.2 could not read it. It is now
    # external, in a folder of its own beside the schema's managed location (Unity Catalog refuses
    # an external table inside managed storage), with Azure's properties word for word, and a
    # feature it carries anyway is dropped before anything syncs from it.
    monkeypatch.setenv(lifecycle.ROUND4_CATALOG_ENV, CATALOG)
    warehouse = Warehouse({"delta.enableChangeDataFeed": "true",
                           "delta.feature.vacuumProtocolCheck": "supported"})
    monkeypatch.setattr(lifecycle, "_sql_statement", warehouse)
    manifest = sealed_round4()
    manifest.round4 = None
    prepare_round4_source(manifest, "warehouse-test", OUTPUTS,
                          workspace=RepairWorkspace(source_table(), SyncedTables([])))
    table = SEALED_SOURCE
    schema_location = f"gs://example-anti-demo-bucket/r4-source/{SOURCE_SCHEMA}/"
    table_location = (f"gs://example-anti-demo-bucket/r4-source/external/{SOURCE_SCHEMA}/"
                      "model_scores_source")
    assert round4_source_location(manifest, OUTPUTS) == table_location
    assert not table_location.startswith(schema_location.rstrip("/"))
    assert ROUND4_SOURCE_PROPERTIES == (
        "'delta.enableChangeDataFeed' = 'true', 'delta.checkpointPolicy' = 'classic', "
        "'delta.autoOptimize.optimizeWrite' = 'false', 'delta.autoOptimize.autoCompact' = 'false'")
    assert warehouse.statements == [
        f"CREATE SCHEMA IF NOT EXISTS `{CATALOG}`.`{SOURCE_SCHEMA}` MANAGED LOCATION "
        f"'{schema_location}'",
        f"ALTER SCHEMA `{CATALOG}`.`{SOURCE_SCHEMA}` DISABLE PREDICTIVE OPTIMIZATION",
        f"CREATE TABLE IF NOT EXISTS {table} (\n"
        "  entity_id STRING NOT NULL,\n"
        "  score DOUBLE NOT NULL,\n"
        "  model_version STRING NOT NULL,\n"
        "  proof_nonce STRING NOT NULL,\n"
        "  updated_at TIMESTAMP NOT NULL\n"
        ") USING DELTA\n"
        f"LOCATION '{table_location}'\n"
        f"TBLPROPERTIES ({ROUND4_SOURCE_PROPERTIES})",
        f"SHOW TBLPROPERTIES {table}",
        f"ALTER TABLE {table} DROP FEATURE vacuumProtocolCheck",
        f"SHOW TBLPROPERTIES {table}",
    ]


def test_only_the_features_a_source_carries_are_dropped_in_azures_order(monkeypatch) -> None:
    carried = {f"delta.feature.{feature}": "supported"
               for feature in reversed(OPEN_DELTA_UNREADABLE_FEATURES)}
    warehouse = Warehouse({**carried, "delta.feature.deletionVectors": "supported"})
    monkeypatch.setattr(lifecycle, "_sql_statement", warehouse)
    lines: list[str] = []
    dropped = make_source_readable("p", "w", "c.s.t", echo=lines.append)
    assert dropped == ("catalogManaged", "vacuumProtocolCheck", "v2Checkpoint")
    assert warehouse.statements[1:-1] == [f"ALTER TABLE `c`.`s`.`t` DROP FEATURE {feature}"
                                          for feature in dropped]
    assert warehouse.statements[-1] == "SHOW TBLPROPERTIES `c`.`s`.`t`"
    assert len(lines) == 3 and all(line.startswith("ALTER Round 4's source") for line in lines)
    # deletionVectors, which the reader reads (FINDINGS 18), stays; a readable table drops nothing.
    assert make_source_readable("p", "w", "c.s.t", echo=lines.append) == ()
    assert warehouse.statements[-1] == "SHOW TBLPROPERTIES `c`.`s`.`t`" and len(lines) == 3


class RepairSpark:
    """The `spark` Round 4's repair notebook runs against: DESCRIBE TABLE EXTENDED answers with
    `metadata`, DESCRIBE HISTORY finds no Delta log, SHOW TBLPROPERTIES lists `features`, and the
    baseline proof reads back the row the notebook wrote."""

    def __init__(self, metadata: list[tuple[str, str]], features: tuple[str, ...] = ()) -> None:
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


def repair_job_notebook(monkeypatch, manifest: DemoManifest, table: dict[str, Any] | None) -> str:
    """The notebook Round 4's repair job is given, where Unity Catalog answers the source's
    `tables.get` with `table` (None: there is no such table)."""

    imported: list[str] = []

    def api(profile: str, method: str, path: str, *, body: Any = None, **_: Any) -> Any:
        if path == "/api/2.0/workspace/import":
            imported.append(base64.b64decode(body["content"]).decode())
        return {"job_id": 123} if path == "/api/2.1/jobs/create" else {}

    monkeypatch.setattr(lifecycle, "_databricks_api", api)
    monkeypatch.setattr(lifecycle, "_databricks_api_optional", lambda profile, path: table)
    monkeypatch.setattr(lifecycle, "_run", lambda *args, **kwargs: SimpleNamespace(stdout="{}"))
    lifecycle._ensure_round4_source_repair_job(
        manifest, lifecycle._round4_names(manifest), setup_principal="operator@example.com",
        app_client_id="app-client")
    (source,) = imported
    return source


def test_the_repair_job_rebuilds_gcps_source_where_it_stands_as_the_installer_made_it(
    monkeypatch, capsys,
) -> None:
    # The repair rebuilds a source whose Delta log is gone. On GCP that is the installer's EXTERNAL
    # table, at the path Unity Catalog holds for it, with the installer's properties and drops; it
    # is replaced in place, never dropped, as on AWS and Azure.
    monkeypatch.delenv(lifecycle.ROUND4_CATALOG_ENV, raising=False)
    manifest = gcp_manifest()
    location = round4_source_location(manifest, OUTPUTS)
    source = repair_job_notebook(
        monkeypatch, manifest, {"table_type": "EXTERNAL", "storage_location": location})
    rebuild = f") USING DELTA LOCATION '{location}' TBLPROPERTIES ({ROUND4_SOURCE_PROPERTIES})"
    assert rebuild in source and repr(OPEN_DELTA_UNREADABLE_FEATURES) in source
    assert 'fields.get("Type") != "EXTERNAL"' in source and "MANAGED" not in source
    assert "DROP TABLE" not in source
    assert (source.index("CREATE OR REPLACE TABLE") < source.index("DROP FEATURE")
            < source.index("INSERT INTO"))

    quoted = ".".join(f"`{part}`" for part in lifecycle._round4_names(manifest)["source_table"]
                      .split("."))
    metadata = [("entity_id", "string"), ("score", "double"), ("model_version", "string"),
                ("proof_nonce", "string"), ("updated_at", "timestamp"), ("", ""),
                ("# Detailed Table Information", ""), ("Owner", "operator@example.com"),
                ("Provider", "delta"), ("Type", "EXTERNAL"), ("Location", location)]
    spark = RepairSpark(metadata, features=("vacuumProtocolCheck",))
    exec(source, {"spark": spark})
    create, insert, select = spark.statements[2], spark.statements[5], spark.statements[7]
    assert create.startswith(f"CREATE OR REPLACE TABLE {quoted} (") and create.endswith(rebuild)
    assert insert.startswith(f"INSERT INTO {quoted} VALUES")
    assert spark.statements == [
        f"DESCRIBE TABLE EXTENDED {quoted}", f"DESCRIBE HISTORY {quoted} LIMIT 1", create,
        f"SHOW TBLPROPERTIES {quoted}", f"ALTER TABLE {quoted} DROP FEATURE vacuumProtocolCheck",
        insert, f"GRANT SELECT, MODIFY ON TABLE {quoted} TO `app-client`", select]
    assert capsys.readouterr().out == "ROUND4_SOURCE_REPAIRED\n"

    # A MANAGED source on GCP is the one the lane can't read: refused before anything changes.
    managed = RepairSpark([*metadata[:-2], ("Type", "MANAGED"), ("Location", location)])
    with pytest.raises(RuntimeError, match="exact metadata contract changed"):
        exec(source, {"spark": managed})
    assert managed.statements == [f"DESCRIBE TABLE EXTENDED {quoted}"]


def test_the_repair_job_refuses_a_gcp_source_it_cant_give_a_path_by_name(monkeypatch) -> None:
    # The installer's path needs the bucket's prefixes, which only Terraform's outputs carry, so a
    # source that is gone, or isn't an external table in the installation's bucket, is refused by
    # name before the job or its notebook is written, rather than given a path.
    monkeypatch.delenv(lifecycle.ROUND4_CATALOG_ENV, raising=False)
    manifest = gcp_manifest()
    names = lifecycle._round4_names(manifest)
    location = round4_source_location(manifest, OUTPUTS)
    monkeypatch.setattr(lifecycle, "_databricks_api",
                        lambda *args, **kwargs: pytest.fail("the repair job was written"))
    for table, why in (
        (None, "does not exist"),
        ({"table_type": "MANAGED", "storage_location": location}, "is not an EXTERNAL table"),
        ({"table_type": "EXTERNAL", "storage_location": "gs://example-other-bucket/r4-source/t"},
         "is not an EXTERNAL table"),
        ({"table_type": "EXTERNAL"}, "is not an EXTERNAL table"),
    ):
        monkeypatch.setattr(lifecycle, "_databricks_api_optional",
                            lambda profile, path, table=table: table)
        with pytest.raises(RuntimeError,
                           match=re.escape(f"Round 4's source {names['source_table']} {why}")):
            lifecycle._ensure_round4_source_repair_job(
                manifest, names, setup_principal="operator@example.com",
                app_client_id="app-client")


def test_an_external_source_is_left_alone_or_fixed_where_it_stands(tmp_path, monkeypatch) -> None:
    monkeypatch.delenv(lifecycle.ROUND4_CATALOG_ENV, raising=False)
    generation = Generation(tmp_path / ".anti-demo-gcp")
    manifest = sealed_round4()
    sealed = manifest.round4
    table = source_table()
    journal: list[tuple[str, str]] = []
    monkeypatch.setattr(lifecycle, "_sql_statement",
                        Warehouse({"delta.enableChangeDataFeed": "true"}, journal=journal))
    lines: list[str] = []
    kept = run_repair(manifest, table, SyncedTables(journal), generation, echo=lines)
    assert kept.round4 is sealed
    assert journal == [("sql", f"SHOW TBLPROPERTIES {SEALED_SOURCE}")] and lines == []
    assert not generation.manifest.exists()
    # One that carries a feature has it dropped in place: nothing deleted, nothing to reseal.
    journal.clear()
    monkeypatch.setattr(lifecycle, "_sql_statement", Warehouse(
        {"delta.feature.vacuumProtocolCheck": "supported"}, journal=journal))
    assert run_repair(manifest, table, SyncedTables(journal), generation).round4 is sealed
    assert journal == [("sql", f"SHOW TBLPROPERTIES {SEALED_SOURCE}"),
                       ("sql", f"ALTER TABLE {SEALED_SOURCE} DROP FEATURE vacuumProtocolCheck"),
                       ("sql", f"SHOW TBLPROPERTIES {SEALED_SOURCE}")]


def test_a_successful_alter_that_left_the_feature_cannot_prove_readability(
    tmp_path, monkeypatch,
) -> None:
    warehouse = Warehouse({"delta.feature.v2Checkpoint": "supported"})
    monkeypatch.setattr(lifecycle, "_sql_statement", lambda *args: (
        warehouse(*args) if args[2].startswith("SHOW") else {}))
    manifest = sealed_round4()
    seal = manifest.round4
    with pytest.raises(GcpSetupError, match="still carries v2Checkpoint"):
        run_repair(manifest, source_table(), SyncedTables([]), Generation(tmp_path))
    assert manifest.round4 is seal and len(warehouse.statements) == 2


@pytest.mark.parametrize(("state", "message", "attempts"), [
    ("CANCELED", "user canceled", 1),
    ("CLOSED", "warehouse closed", 1),
    ("timeout", "HTTP request timed out", 1),
    ("FAILED", "service unavailable", 4),
    ("FAILED", "[DELTA_FEATURE_DROP_WAIT_FOR_RETENTION_PERIOD] TRUNCATE HISTORY", 1),
])
def test_a_failed_show_never_authorizes_a_round4_reset(
    tmp_path, monkeypatch, state, message, attempts,
) -> None:
    monkeypatch.delenv(lifecycle.ROUND4_CATALOG_ENV, raising=False)
    generation = Generation(tmp_path)
    manifest = sealed_round4()
    save_manifest(manifest, generation.manifest)
    before, seal = generation.manifest.read_bytes(), manifest.round4
    journal: list[tuple[str, str]] = []

    def api(_profile, _method, _path, *, body, **_):
        journal.append(("sql", body["statement"]))
        if state == "timeout":
            raise TimeoutError(message)
        return {"status": {"state": state, "error": {"message": message}}}

    monkeypatch.setattr(lifecycle, "_databricks_api", api)
    monkeypatch.setattr(lifecycle.time, "sleep", lambda _: None)
    with pytest.raises((RuntimeError, TimeoutError), match=re.escape(message)):
        run_repair(manifest, source_table(), SyncedTables(journal), generation)
    assert journal == [("sql", f"SHOW TBLPROPERTIES {SEALED_SOURCE}")] * attempts
    assert manifest.round4 is seal and generation.manifest.read_bytes() == before


@pytest.mark.parametrize("failure", ["PERMISSION_DENIED", "connection timed out", "CANCELED",
                                     "PERMISSION_DENIED: TRUNCATE HISTORY not allowed"])
def test_an_unrelated_alter_failure_keeps_the_source_sync_pipeline_and_seal(
    tmp_path, monkeypatch, failure,
) -> None:
    monkeypatch.delenv(lifecycle.ROUND4_CATALOG_ENV, raising=False)
    generation = Generation(tmp_path)
    manifest = sealed_round4()
    seal = manifest.round4
    journal: list[tuple[str, str]] = []
    monkeypatch.setattr(lifecycle, "_sql_statement", Warehouse(
        {"delta.feature.v2Checkpoint": "supported"}, refusal=failure, journal=journal))
    with pytest.raises(RuntimeError, match=failure):
        run_repair(manifest, source_table(), SyncedTables(journal), generation)
    assert journal == [("sql", f"SHOW TBLPROPERTIES {SEALED_SOURCE}"),
                       ("sql", f"ALTER TABLE {SEALED_SOURCE} DROP FEATURE v2Checkpoint")]
    assert manifest.round4 is seal and not generation.manifest.exists()


def test_only_a_confirmed_missing_owned_source_can_finish_a_reset(tmp_path, monkeypatch) -> None:
    monkeypatch.delenv(lifecycle.ROUND4_CATALOG_ENV, raising=False)
    generation = Generation(tmp_path)
    manifest = sealed_round4()
    seal = manifest.round4
    journal: list[tuple[str, str]] = []
    monkeypatch.setattr(lifecycle, "_sql_statement", lambda *_: pytest.fail("unexpected SQL"))
    with pytest.raises(RuntimeError, match="profile not found"):
        run_repair(manifest, RuntimeError("profile not found"), SyncedTables(journal), generation)
    with pytest.raises(GcpSetupError, match="unknown type"):
        run_repair(manifest, TableInfo(), SyncedTables(journal), generation)
    seal.source_table_full_name = "another.schema.source"
    with pytest.raises(GcpSetupError, match="differs from its seal"):
        run_repair(manifest, None, SyncedTables(journal), generation)
    assert not journal and manifest.round4 is seal and not generation.manifest.exists()


def test_the_first_installs_managed_source_resets_round_4_for_the_run_to_make_again(
    tmp_path, monkeypatch,
) -> None:
    # The first install after run 7 (2026-11-10): Round 4 sealed on a MANAGED source carrying
    # catalogManaged and the v2 checkpoints the metastore's upgrade brought, so the run would
    # never prepare Round 4 again. The drop is tried and refused (a reader feature can't leave a
    # table whose history carries it), and Round 4 is reset for the run to make the source again.
    monkeypatch.delenv(lifecycle.ROUND4_CATALOG_ENV, raising=False)
    generation = Generation(tmp_path / ".anti-demo-gcp")
    manifest = sealed_round4()
    save_manifest(manifest, generation.manifest)
    target = round4_source_location(manifest, OUTPUTS)
    journal: list[tuple[str, str]] = []
    refusal = ("Databricks SQL statement failed with state FAILED (warehouse=warehouse-test, "
               "statement=statement-placeholder, attempt 1/4): "
               "[DELTA_FEATURE_DROP_WAIT_FOR_RETENTION_PERIOD] Dropping catalogManaged was "
               "partially successful.\nTo drop it now: ALTER TABLE ... DROP FEATURE "
               "catalogManaged TRUNCATE HISTORY")
    monkeypatch.setattr(lifecycle, "_sql_statement", Warehouse(
        {"delta.feature.catalogManaged": "supported", "delta.feature.v2Checkpoint": "supported",
         "delta.checkpointPolicy": "v2"}, refusal=refusal, journal=journal))
    table = source_table(TableType.MANAGED)
    ticks = Ticks()
    lines: list[str] = []
    repaired = run_repair(manifest, table, SyncedTables(journal), generation, echo=lines,
                          ticks=ticks)
    assert journal == [
        ("sql", f"SHOW TBLPROPERTIES {SEALED_SOURCE}"),
        ("get", SYNCED_TABLE),  # verify before the first ALTER
        ("sql", f"ALTER TABLE {SEALED_SOURCE} DROP FEATURE catalogManaged"),  # tried, refused
        ("get", SYNCED_TABLE),  # verify again before deleting
        ("delete", SYNCED_TABLE),
        ("get", SYNCED_TABLE), ("get", SYNCED_TABLE), ("get", SYNCED_TABLE),
        ("pipeline", "pipeline-id"),  # asked while the seal still names it
        ("get", SYNCED_TABLE),  # no replacement while removing the pipeline
        ("sql", f"DROP TABLE IF EXISTS {SEALED_SOURCE}"),
    ]
    assert ticks.slept == [10.0, 10.0]
    assert repaired.round4 is None and load_manifest(generation.manifest).round4 is None
    said = next(line for line in lines if line.startswith("REPAIR"))
    assert "is a MANAGED table" in said and target in said and "DELTA_FEATURE_DROP" in said
    assert lines[-1].startswith("RESET Round 4's seal is cleared")


def test_whatever_an_earlier_reset_already_removed_is_no_error(tmp_path, monkeypatch) -> None:
    monkeypatch.delenv(lifecycle.ROUND4_CATALOG_ENV, raising=False)
    generation = Generation(tmp_path / ".anti-demo-gcp")
    journal: list[tuple[str, str]] = []
    monkeypatch.setattr(lifecycle, "_sql_statement", Warehouse({}, journal=journal))
    # A synced table already gone: the MANAGED source is still reset, with nothing to wait for.
    managed = source_table(TableType.MANAGED)
    ticks = Ticks()
    repaired = run_repair(sealed_round4(), managed, SyncedTables(journal, present=False),
                          generation, ticks=ticks)
    assert repaired.round4 is None and ticks.slept == []
    assert journal == [("sql", f"SHOW TBLPROPERTIES {SEALED_SOURCE}"), ("get", SYNCED_TABLE),
                       ("get", SYNCED_TABLE), ("sql", f"DROP TABLE IF EXISTS {SEALED_SOURCE}")]
    # The source itself gone under a sealed Round 4: a reset that stopped part way, finished.
    journal.clear()
    repaired = run_repair(sealed_round4(), None, SyncedTables(journal, present=False), generation)
    assert repaired.round4 is None and load_manifest(generation.manifest).round4 is None
    assert journal == [("get", SYNCED_TABLE), ("get", SYNCED_TABLE)]
    # No source and no seal is a first install: `prepare_round4_source` makes it.
    journal.clear()
    monkeypatch.setenv(lifecycle.ROUND4_CATALOG_ENV, CATALOG)
    fresh = sealed_round4()
    fresh.round4 = None
    assert run_repair(fresh, None, SyncedTables(journal), generation) is fresh and journal == []


def test_external_history_refusal_keeps_the_source_pipeline_and_seal(
    tmp_path, monkeypatch,
) -> None:
    # Recreating an external table at the same path cannot change its log.
    monkeypatch.delenv(lifecycle.ROUND4_CATALOG_ENV, raising=False)
    generation = Generation(tmp_path / ".anti-demo-gcp")
    manifest = sealed_round4()
    save_manifest(manifest, generation.manifest)
    before = generation.manifest.read_bytes()
    location = round4_source_location(manifest, OUTPUTS)
    journal: list[tuple[str, str]] = []
    monkeypatch.setattr(lifecycle, "_sql_statement", Warehouse(
        {"delta.feature.v2Checkpoint": "supported"}, journal=journal,
        refusal="[DELTA_FEATURE_DROP_WAIT_FOR_RETENTION_PERIOD] Dropping v2Checkpoint was "
                "partially successful."))
    table = source_table()
    table.storage_location = f"{location}/"
    with pytest.raises(GcpSetupError, match="Keep the source and its files"):
        run_repair(manifest, table, SyncedTables(journal, present=False), generation)
    assert journal == [("sql", f"SHOW TBLPROPERTIES {SEALED_SOURCE}"),
                       ("sql", f"ALTER TABLE {SEALED_SOURCE} DROP FEATURE v2Checkpoint")]
    assert manifest.round4 and generation.manifest.read_bytes() == before


def test_the_wait_for_a_deleted_synced_table_is_bounded_and_keeps_the_seal(
    tmp_path, monkeypatch,
) -> None:
    monkeypatch.delenv(lifecycle.ROUND4_CATALOG_ENV, raising=False)
    generation = Generation(tmp_path / ".anti-demo-gcp")
    manifest = sealed_round4()
    save_manifest(manifest, generation.manifest)
    journal: list[tuple[str, str]] = []
    monkeypatch.setattr(lifecycle, "_sql_statement", Warehouse({}, journal=journal))
    managed = source_table(TableType.MANAGED)
    ticks = Ticks()
    with pytest.raises(GcpSetupError, match="still there 600s after its delete"):
        run_repair(manifest, managed, SyncedTables(journal, lingers=10_000), generation,
                   ticks=ticks)
    assert sum(ticks.slept) <= 600
    # Nothing was dropped or cleared, so the next run's repair starts the same reset again.
    assert ("pipeline", "pipeline-id") not in journal
    assert ("sql", f"DROP TABLE IF EXISTS {SEALED_SOURCE}") not in journal
    assert load_manifest(generation.manifest).round4 is not None


def test_the_run_repairs_round_4s_source_before_it_decides_to_prepare_round_4(
    tmp_path, monkeypatch,
) -> None:
    # Run 7's installation is sealed on its unreadable source, so a repair placed after the
    # `round4 is None` check would never reach it.
    import databricks.sdk

    from server import gcp_lifecycle

    generation = _generation(tmp_path)
    manifest = sealed_round4(unity_catalog={
        "storage_credential": "anti_demo_x_uc", "catalog": "catalog",
        "app_service_credential": "anti_demo_x_app",
        "external_locations": {"r4_source": "anti_demo_x_r4_source"}})
    for name in ("DATABRICKS_WAREHOUSE_ID", "DATABRICKS_APP_CLIENT_ID",
                 lifecycle.ROUND4_CATALOG_ENV, "DATABRICKS_CDF_CATALOG"):
        monkeypatch.setenv(name, "set-by-this-test")  # undone after the run overwrites it
    monkeypatch.setattr(databricks.sdk, "WorkspaceClient", lambda profile: SimpleNamespace())
    monkeypatch.setattr(Terraform, "outputs", lambda self: OUTPUTS)
    monkeypatch.setattr(gcp_lifecycle, "ensure_app", lambda *a, **k: "app-client-placeholder")
    order: list[str] = []

    def repair(sealed: DemoManifest, workspace: Any, **kwargs: Any) -> DemoManifest:
        order.append("repair")
        assert kwargs["generation"] is generation and kwargs["outputs"] is OUTPUTS
        sealed.round4 = None  # what a reset leaves
        return sealed

    class Stop(Exception):
        pass

    def reseal(sealed: DemoManifest, *, timeout: float) -> DemoManifest:
        order.append("reseal")
        raise Stop

    monkeypatch.setattr(gcp_lifecycle, "repair_round4_source", repair)
    monkeypatch.setattr(gcp_lifecycle, "prepare_round4_source",
                        lambda *args, **kwargs: order.append("prepare"))
    monkeypatch.setattr(lifecycle, "_prepare_and_reseal_round4", reseal)
    with pytest.raises(Stop):
        GcpSetup(inputs(), generation=generation)._rounds(manifest)
    assert order == ["repair", "prepare", "reseal"]


# --- The restore proof and the App's readiness --------------------------------------------------


def _operation(name: str, *, done: bool, error: str | None = None) -> dict[str, Any]:
    body: dict[str, Any] = {"name": f"projects/{PROJECT}/locations/us-west1/operations/{name}",
                            "done": done}
    if done:
        body["error" if error else "response"] = {"code": 9, "message": error} if error else {}
    return body


def proof_cluster() -> dict[str, Any]:
    return {"name": f"projects/{PROJECT}/locations/us-west1/clusters/r2-src-proof",
            "uid": "proof-uid", "state": "READY",
            "labels": {"anti-demo-run-id": "gcp-20261109-test", "owner": "operator_at_example_com",
                       "anti-demo-purpose": "restore-proof", "managed-by": "terraform",
                       "expires-at": "1790000000"}}


def test_the_restore_proof_waits_out_the_first_backup_then_deletes_its_cluster() -> None:
    manifest = gcp_manifest()
    proof = "/clusters/r2-src-proof"
    api, transport, _ = client([
        ("GET", proof, ok(proof_cluster())),  # left behind before the lease was extended
        ("DELETE", proof, ok(_operation("del-0", done=True))),
        ("GET", proof, _absent()),
        ("POST", "clusters:restore", ok(_operation("op-1", done=False))),
        ("GET", "/operations/op-1", ok(_operation(
            "op-1", done=True, error="FAILED_PRECONDITION: no restorable point"))),
        ("GET", proof, _absent()),
        ("POST", "clusters:restore", ok(_operation("op-2", done=False))),
        ("GET", "/operations/op-2", ok(_operation("op-2", done=True))),
        ("GET", proof, ok(proof_cluster())),
        ("DELETE", proof, ok(_operation("del-1", done=True))),
        ("GET", proof, _absent()),
    ])
    ticks = [0.0]
    slept: list[float] = []

    def sleep(seconds: float) -> None:
        slept.append(seconds)
        ticks[0] += seconds

    lines: list[str] = []
    took = prove_restore(api, manifest, sleep=sleep, clock=lambda: ticks[0], echo=lines.append,
                         now=lambda: NOW)
    assert took >= 0 and transport.script == []
    assert slept == [60.0]
    assert any(line.startswith("WAIT  no restorable point") for line in lines)
    assert lines[-1].startswith("OK    a point-in-time restore of r2-src works")
    restores = [call for call in transport.calls if call[0] == "POST"]
    assert restores[0][2]["clusterId"] == "r2-src-proof"
    source = restores[0][2]["continuousBackupSource"]
    assert source["cluster"].endswith("/clusters/r2-src")
    assert source["pointInTime"] == "2026-11-09T20:56:55.000000Z"
    assert restores[0][2]["cluster"]["labels"]["anti-demo-purpose"] == "restore-proof"
    assert restores[0][2]["cluster"]["labels"]["anti-demo-run-id"] == "gcp-20261109-test"
    assert all("force=true" not in url for verb, url, _ in transport.calls if verb == "DELETE")


def _absent() -> Any:
    from server.gcp_api import Response

    return Response(404, {"error": {"code": 404, "status": "NOT_FOUND", "message": "no"}}, {})


@pytest.mark.parametrize("already_gone", [True, False])
def test_a_proof_cluster_confirmed_gone_is_idempotent_even_after_a_failed_delete(already_gone):
    proof = "/clusters/r2-src-proof"
    deleted = [("DELETE", proof, _absent())] if already_gone else [
        ("DELETE", proof, ok(_operation("delete", done=True, error="already deleted"))),
        ("GET", proof, _absent()),
    ]
    api, transport, _ = client([("GET", proof, _absent()),
                                ("POST", "clusters:restore", ok(_operation("op", done=True))),
                                ("GET", proof, ok(proof_cluster())),
                                *deleted])
    assert prove_restore(api, gcp_manifest(), clock=lambda: 0.0, now=lambda: NOW) == 0
    assert not transport.script


@pytest.mark.parametrize("after_restore", [False, True])
@pytest.mark.parametrize("changed", [
    {"name": "projects/example-other/locations/us-west1/clusters/r2-src-proof"},
    {"name": "projects/example-project/locations/us-west1/clusters/another-proof"},
    {"labels": None}, {"labels": {}}, {"error": {"status": "PERMISSION_DENIED"}},
    *({"labels": {**proof_cluster()["labels"], key: "other"}} for key in (
        "anti-demo-run-id", "owner", "managed-by", "anti-demo-purpose", "anti-demo-round")),
])
def test_the_restore_proof_never_deletes_a_name_match_without_ownership(after_restore, changed):
    proof = "/clusters/r2-src-proof"
    prior = [("GET", proof, _absent()),
             ("POST", "clusters:restore", ok(_operation("op", done=True)))] if after_restore else []
    api, transport, _ = client([*prior, ("GET", proof, ok({**proof_cluster(), **changed}))])
    with pytest.raises(GcpSetupError, match="ownership.*r2-src-proof"):
        prove_restore(api, gcp_manifest(), now=lambda: NOW)
    assert not transport.script and all(verb != "DELETE" for verb, *_ in transport.calls)


def test_a_replaced_proof_cluster_is_refused_even_if_it_has_the_expected_labels():
    proof = "/clusters/r2-src-proof"
    restored = {**_operation("op", done=True), "response": {"uid": "restored-uid"}}
    api, transport, _ = client([("GET", proof, _absent()),
                                ("POST", "clusters:restore", ok(restored)),
                                ("GET", proof, ok(proof_cluster()))])
    with pytest.raises(GcpSetupError, match="changed identity"):
        prove_restore(api, gcp_manifest(), now=lambda: NOW)
    assert not transport.script


def test_the_restore_client_must_be_bound_to_the_sealed_project():
    from server.gcp_api import GcpClient

    api = GcpClient("other-project", token_source=lambda: pytest.fail("unexpected request"))
    with pytest.raises(GcpSetupError, match="different project"):
        prove_restore(api, gcp_manifest())


def test_the_restore_proof_is_bounded_and_names_what_to_check() -> None:
    manifest = gcp_manifest()
    api, _, _ = client([
        ("GET", "/clusters/r2-src-proof", _absent()),
        ("POST", "clusters:restore", ok(_operation("op-1", done=False))),
        ("GET", "/operations/op-1", ok(_operation("op-1", done=True, error="not yet"))),
    ])
    ticks = [0.0]

    def sleep(seconds: float) -> None:
        ticks[0] += seconds

    with pytest.raises(GcpSetupError, match="automated backup"):
        prove_restore(api, manifest, sleep=sleep, clock=lambda: ticks[0], echo=lambda _: None,
                      now=lambda: NOW, bound_seconds=60)


def test_the_restore_proof_stops_at_once_on_a_request_alloydb_cannot_parse() -> None:
    # Run 4 of the first install (2026-11-10): a wrong field name in the restore body read as "no
    # restorable point yet" and would have been retried for two hours.
    from server.gcp_api import GcpError

    manifest = new_manifest(record(), inputs(), OUTPUTS)
    refusal = ('INVALID_ARGUMENT: Invalid JSON payload received. Unknown name "pointInTime": '
               'Cannot find field.')

    class Client:
        project = PROJECT

        def get_cluster(self, *_a: Any, **_k: Any) -> None:
            return None

        def restore_cluster(self, *_a: Any, **_k: Any) -> dict[str, Any]:
            raise GcpError(refusal)

    slept: list[float] = []
    with pytest.raises(GcpSetupError, match="malformed"):
        prove_restore(Client(), manifest, sleep=slept.append, clock=lambda: 0.0,
                      echo=lambda _: None, now=lambda: NOW, bound_seconds=7200)
    assert slept == []


def test_readyz_is_asked_with_the_operators_token_until_the_ring_is_ready() -> None:
    answers = [
        (503, {"ring_ready": False}),
        (200, {"ring_ready": True, "installation_state": "never_checked"}),
        (200, {"ring_ready": True, "installation_state": "unverified"}),
        (200, {"ring_ready": True, "installation_state": "verified_present", "rounds": 6}),
    ]
    asked: list[tuple[str, str]] = []

    def fetch(url: str, token: str) -> tuple[int, Any]:
        asked.append((url, token))
        return answers.pop(0)

    def run(arguments: list[str], **_: Any) -> subprocess.CompletedProcess[str]:
        assert arguments[:3] == ["databricks", "auth", "token"]
        return subprocess.CompletedProcess(arguments, 0, json.dumps({"access_token": "tok"}), "")

    ticks = [0.0]

    def sleep(seconds: float) -> None:
        ticks[0] += seconds

    payload = verify_readyz("https://app.example.com/", "p", run=run, fetch=fetch, sleep=sleep,
                            clock=lambda: ticks[0])
    assert payload["rounds"] == 6
    assert asked == [("https://app.example.com/readyz", "tok")] * 4
    with pytest.raises(GcpSetupError, match="missing GCP resources"):
        verify_readyz("https://app.example.com", "p", run=run, fetch=lambda *_: (
            200, {"ring_ready": True, "installation_state": "verified_missing"}))
    with pytest.raises(GcpSetupError, match="did not report ring_ready"):
        verify_readyz("https://app.example.com", "p", run=run,
                      fetch=lambda *_: (503, {}), sleep=sleep, clock=lambda: ticks[0],
                      bound_seconds=25)


def test_the_operator_principal_is_gclouds_signed_in_account() -> None:
    def run(arguments: list[str], **_: Any) -> subprocess.CompletedProcess[str]:
        return subprocess.CompletedProcess(arguments, 0, "operator@example.com\n", "")

    assert operator_principal(run) == "operator@example.com"
    with pytest.raises(GcpSetupError, match="gcloud auth login"):
        operator_principal(lambda *a, **k: subprocess.CompletedProcess(a, 1, "", "unset"))


# --- The preflight's one wait --------------------------------------------------------------------


class Preview:
    """`workspace.postgres` as the preview's check reads it: off for the first `off` reads."""

    def __init__(self, off: int) -> None:
        self.off, self.reads = off, 0

    def list_cdf_configs(self, *, parent: str) -> Any:
        self.reads += 1
        if self.reads <= self.off:
            raise RuntimeError("Lakebase CDF APIs are not enabled.")
        return iter([])


def preview_finding(*, on: bool) -> Finding:
    return check_cdf_preview(SimpleNamespace(postgres=Preview(off=0 if on else 1)))


WORKSPACE_FINE = [Finding("identity length", True, "operator@example.com is 20 bytes"),
                  Finding("Lakebase region", True, "its endpoint is in us-west1"),
                  Finding("Unity Catalog privileges", True, "the metastore's owner")]
PROJECT_FINE = [Finding("project", True, "the project is ACTIVE"),
                Finding("IAM permissions", True, "all permissions held")]


def scripted_preflight(
    monkeypatch, tmp_path: Path, *, workspace_findings: list[Finding],
    project_findings: list[Finding], preview: Preview, bound_seconds: float = 7200.0,
) -> tuple[GcpSetup, list[str], Ticks]:
    """`GcpSetup._preflight` over both preflights' scripted findings, with the real wait for the
    preview on a test's clock. Returns the setup, the order the steps ran in, and the ticks."""

    import databricks.sdk

    from server import gcp_lifecycle, gcp_preflight

    order: list[str] = []
    ticks = Ticks()
    workspace = SimpleNamespace(postgres=preview)
    wait = gcp_preflight.wait_for_cdf_preview

    def run_databricks(client: Any, **_: Any) -> tuple[str, list[Finding]]:
        assert client is workspace
        order.append("databricks")
        return "us-west1", list(workspace_findings)

    def run_google(client: Any, **kwargs: Any) -> list[Finding]:
        assert (client, kwargs["region"], kwargs["zone"]) == ("google", "us-west1", "us-west1-b")
        order.append("google")
        return list(project_findings)

    def wait_for_preview(client: Any, *, profile: str) -> Finding:
        assert client is workspace and profile == "anti-demo-gcp-test"
        order.append("wait")
        return wait(client, profile=profile, sleep=ticks.sleep, clock=ticks.clock,
                    bound_seconds=bound_seconds)

    monkeypatch.setattr(databricks.sdk, "WorkspaceClient", lambda profile: workspace)
    monkeypatch.setattr(gcp_preflight, "run_databricks", run_databricks)
    monkeypatch.setattr(gcp_preflight, "run_google", run_google)
    monkeypatch.setattr(gcp_preflight, "wait_for_cdf_preview", wait_for_preview)
    monkeypatch.setattr(gcp_lifecycle, "gcp_client", lambda _inputs: "google")
    return GcpSetup(inputs(), generation=Generation(tmp_path / ".anti-demo-gcp")), order, ticks


def test_a_preview_off_alone_is_waited_for_after_every_other_check_and_the_run_goes_on(
    tmp_path, monkeypatch, capsys,
) -> None:
    # Design 8.2: the installer prints the click a workspace admin makes, waits, then goes on. The
    # off preview used to fail the report itself, so the wait was never reached when it was off.
    off = preview_finding(on=False)
    setup, order, ticks = scripted_preflight(
        monkeypatch, tmp_path, workspace_findings=[*WORKSPACE_FINE, off],
        project_findings=PROJECT_FINE, preview=Preview(off=1))
    assert setup._preflight("operator@example.com") == "us-west1"
    assert order == ["databricks", "google", "wait"] and ticks.slept == [30.0]
    out = capsys.readouterr().out
    assert "FAIL" not in out and (off.remedy or "?") not in out
    assert out.count("Turn it on in") == 1  # the page and the toggle, printed once, by the wait
    assert out.rstrip().endswith("the preview is on; continuing")


@pytest.mark.parametrize("refused_by", ["the workspace", "the project"])
def test_any_other_refusal_stops_the_preflight_before_any_wait(
    tmp_path, monkeypatch, capsys, refused_by: str,
) -> None:
    on_workspace = refused_by == "the workspace"
    refused = (Finding("Unity Catalog privileges", False, "missing CREATE_CATALOG",
                       "Have a metastore admin run: GRANT CREATE CATALOG ON METASTORE")
               if on_workspace else
               Finding("IAM permissions", False, "missing iam.roles.create",
                       "Grant the operator the roles the apply needs on the project."))
    setup, order, ticks = scripted_preflight(
        monkeypatch, tmp_path,
        workspace_findings=[*WORKSPACE_FINE, *([refused] if on_workspace else []),
                            preview_finding(on=False)],
        project_findings=[*PROJECT_FINE[:1], *([] if on_workspace else [refused])],
        preview=Preview(off=1))
    with pytest.raises(GcpSetupError,
                       match=f"^preflight failed on {refused.check}; nothing was built"):
        setup._preflight("operator@example.com")
    assert order == (["databricks"] if on_workspace else ["databricks", "google"])
    assert ticks.slept == []
    assert f"FAIL  {refused.check}: {refused.detail}" in capsys.readouterr().out


def test_a_preview_already_on_is_reported_and_never_waited_for(
    tmp_path, monkeypatch, capsys,
) -> None:
    setup, order, ticks = scripted_preflight(
        monkeypatch, tmp_path, workspace_findings=[*WORKSPACE_FINE, preview_finding(on=True)],
        project_findings=PROJECT_FINE, preview=Preview(off=0))
    assert setup._preflight("operator@example.com") == "us-west1"
    assert order == ["databricks", "google"] and ticks.slept == []
    out = capsys.readouterr().out
    assert f"OK    {CDF_PREVIEW_CHECK}: the API answers for the preview" in out
    assert "WAIT" not in out


def test_a_preview_still_off_at_the_bound_stops_the_run_as_the_wait_does(
    tmp_path, monkeypatch,
) -> None:
    setup, order, ticks = scripted_preflight(
        monkeypatch, tmp_path, workspace_findings=[*WORKSPACE_FINE, preview_finding(on=False)],
        project_findings=PROJECT_FINE, preview=Preview(off=10_000), bound_seconds=120.0)
    with pytest.raises(GcpSetupError, match="was still off after"):
        setup._preflight("operator@example.com")
    assert order == ["databricks", "google", "wait"] and 0 < sum(ticks.slept) < 120


# --- The run's resume ----------------------------------------------------------------------------


def test_a_kept_provision_record_skips_the_preflight_and_a_fresh_run_does_not(
    tmp_path, monkeypatch,
) -> None:
    generation = Generation(tmp_path / ".anti-demo-gcp")
    generation.ensure()
    setup = GcpSetup(inputs(), generation=generation)
    preflights: list[str] = []
    monkeypatch.setattr(GcpSetup, "_preflight",
                        lambda self, user: preflights.append(user) or "us-west1")
    monkeypatch.setattr("server.gcp_lifecycle.lifecycle.fetch_serverless_egress_cidrs",
                        lambda region, home: EGRESS)
    monkeypatch.setattr("server.gcp_lifecycle.operator_principal", lambda: "operator@example.com")
    fresh = setup._provision_record("operator@example.com")
    assert preflights == ["operator@example.com"] and fresh.region == "us-west1"
    assert generation.provision_record.exists()
    kept = setup._provision_record("operator@example.com")
    assert kept == fresh and preflights == ["operator@example.com"]


def test_a_manifest_of_another_cloud_or_another_user_is_refused(tmp_path, monkeypatch) -> None:
    from server.manifest import save_manifest

    generation = Generation(tmp_path / ".anti-demo-gcp")
    generation.ensure()
    manifest = gcp_manifest()
    manifest.databricks.user = "someone-else@example.com"
    save_manifest(manifest, generation.manifest)
    monkeypatch.setattr("server.gcp_lifecycle._require_terraform_version", lambda: None)
    monkeypatch.setattr("server.gcp_lifecycle.lifecycle._verify_databricks_identity",
                        lambda profile: "operator@example.com")
    monkeypatch.setenv("AWS_PROFILE", "someone-elses")
    monkeypatch.setenv("AZURE_TENANT_ID", "someone-elses")
    with pytest.raises(GcpSetupError, match="set up by someone-else@example.com"):
        GcpSetup(inputs(), generation=generation)._run_once()
    import os

    assert "AWS_PROFILE" not in os.environ and "AZURE_TENANT_ID" not in os.environ


def test_a_change_to_infra_gcps_own_files_is_applied_once_on_the_next_run(tmp_path: Path) -> None:
    # The first install (2026-11-10) needed new IAM roles with no variable moving; the files digest
    # recorded beside the state decides whether the next run applies.
    from server.gcp_lifecycle import infra_applied, infra_digest, record_infra_applied

    root = tmp_path / "infra"
    root.mkdir()
    (root / "main.tf").write_text("resource \"a\" \"b\" {}\n", encoding="utf-8")
    (root / "iam.tf").write_text("locals {}\n", encoding="utf-8")
    (root / "README.md").write_text("not hashed\n", encoding="utf-8")
    generation = _generation(tmp_path)
    generation.ensure()
    assert not infra_applied(generation, root)  # nothing recorded yet: the live install today
    record_infra_applied(generation, root)
    assert infra_applied(generation, root)
    assert (generation.infra_digest.stat().st_mode & 0o777) == 0o600
    (root / "README.md").write_text("docs change nothing\n", encoding="utf-8")
    assert infra_applied(generation, root)
    (root / "iam.tf").write_text("locals { changed = true }\n", encoding="utf-8")
    assert not infra_applied(generation, root)
    assert infra_digest(root) != (generation.infra_digest.read_text(encoding="utf-8").strip())
