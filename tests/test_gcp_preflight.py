"""server/gcp_preflight.py against scripted Databricks and Google answers, including the exact
refusals Phase 0 met (2026-11-09): the 74-byte identity, the preview that is off, the quota."""

from __future__ import annotations

import re
import subprocess
from pathlib import Path
from types import SimpleNamespace
from typing import Any

import pytest
from databricks.sdk.errors import NotFound, PermissionDenied
from test_gcp_api import OWN_RETRIES, PROJECT, client, error, ok, patient, throttled

from server.gcp_api import SERVICE_USAGE, THROTTLE_WAIT_SECONDS, GcpClient, GcpError, Response
from server.gcp_lifecycle import GcpSetupError
from server.gcp_preflight import (
    ALLOYDB_CLUSTERS_NEEDED,
    CDF_PREVIEW_CHECK,
    CDF_PREVIEW_NAME,
    CDF_PROBE_PARENT,
    PROJECT_READ_WAIT_SECONDS,
    REQUIRED_PERMISSIONS,
    REQUIRED_PRIVILEGES,
    Finding,
    check_alloydb_quota,
    check_apis,
    check_application_default_credentials,
    check_apps,
    check_cdf_preview,
    check_gcloud_token,
    check_identity_length,
    check_labels,
    check_permissions,
    check_privileges,
    check_project_active,
    check_region_supported,
    check_warehouse,
    check_zone,
    probe_lakebase_region,
    report,
    run_databricks,
    run_google,
    set_preview_apart,
    wait_for_cdf_preview,
)

DEPLOYER = "lakebase-anti-demo-deployer@example-project.iam.gserviceaccount.com"
REPO = Path(__file__).resolve().parents[1]


# --- Databricks ----------------------------------------------------------------------------------


def test_the_identity_is_held_to_postgres_63_bytes_as_lakebase_holds_it() -> None:
    assert check_identity_length("operator@example.com").ok
    refused = check_identity_length(DEPLOYER)
    assert not refused.ok and f"{len(DEPLOYER)} bytes" in refused.detail and len(DEPLOYER) > 63
    assert "service principal" in (refused.remedy or "")


class Cli:
    """A scripted `databricks` CLI: `create-project` answers, `get-endpoint` names a host."""

    def __init__(self, host: str | None = "ep-probe.database.us-west1.gcp.databricks.com",
                 create_fails: bool = False) -> None:
        self.calls: list[tuple[str, ...]] = []
        self.deleted: list[list[str]] = []
        self.host, self.create_fails = host, create_fails

    def json(self, profile: str, *arguments: str, **_: Any) -> dict[str, Any]:
        self.calls.append(arguments)
        if arguments[1] == "create-project":
            if self.create_fails:
                raise RuntimeError("Lakebase is not available in this region")
            return {"name": f"projects/{arguments[2]}"}
        if arguments[1] == "get-endpoint":
            return {"status": {"hosts": {"host": self.host} if self.host else {}}}
        raise AssertionError(arguments)

    def run(self, arguments: list[str], **_: Any) -> Any:
        self.deleted.append(arguments)
        return subprocess.CompletedProcess(arguments, 0, "{}", "")


def test_the_probe_project_names_the_region_and_is_deleted_whatever_happened() -> None:
    cli = Cli()
    finding, region = probe_lakebase_region("p", databricks=cli.json, run=cli.run,
                                            project="anti-demo-preflight-abc123")
    assert finding.ok and region == "us-west1"
    assert cli.calls[0][:3] == ("postgres", "create-project", "anti-demo-preflight-abc123")
    assert cli.deleted[0][:4] == ["databricks", "postgres", "delete-project",
                                  "projects/anti-demo-preflight-abc123"]
    assert "--purge" in cli.deleted[0]
    # A host that names no region is a failure, and the project is still deleted.
    nameless = Cli(host="not-a-lakebase-host")
    finding, region = probe_lakebase_region("p", databricks=nameless.json, run=nameless.run)
    assert not finding.ok and region is None and len(nameless.deleted) == 1


def test_a_region_lakebase_cannot_create_in_is_the_gates_refusal_and_nothing_is_deleted() -> None:
    cli = Cli(create_fails=True)
    finding, region = probe_lakebase_region("p", databricks=cli.json, run=cli.run)
    assert not finding.ok and region is None
    assert "refused to create a project" in finding.detail
    assert cli.deleted == []


def test_the_region_must_be_one_alloydb_and_datastream_serve() -> None:
    assert check_region_supported("us-west1").ok
    refused = check_region_supported("europe-west1")
    assert not refused.ok and "us-west1" in (refused.remedy or "")


def test_the_warehouse_and_apps_are_read_through_the_sdk() -> None:
    workspace = SimpleNamespace(
        warehouses=SimpleNamespace(get=lambda _id: SimpleNamespace(
            name="Starter Warehouse", enable_serverless_compute=True)),
        apps=SimpleNamespace(list=lambda: iter([])))
    assert check_warehouse(workspace, "abc").detail == "Starter Warehouse (serverless)"
    assert check_apps(workspace).ok
    unset = check_warehouse(workspace, "")
    assert not unset.ok and "DATABRICKS_WAREHOUSE_ID" in (unset.remedy or "")

    def refuse(_id: str) -> Any:
        raise RuntimeError("PERMISSION_DENIED")

    assert not check_warehouse(SimpleNamespace(warehouses=SimpleNamespace(get=refuse)), "abc").ok


def _metastore_workspace(owner: str, privileges: list[str],
                         calls: list[tuple[Any, ...]] | None = None) -> Any:
    assignments = [SimpleNamespace(privileges=[SimpleNamespace(privilege=SimpleNamespace(value=p))
                                               for p in privileges])]

    def get_effective(*args: Any, **kwargs: Any) -> Any:
        if calls is not None:
            calls.append((*args, kwargs))
        return SimpleNamespace(privilege_assignments=assignments)

    return SimpleNamespace(
        metastores=SimpleNamespace(
            current=lambda: SimpleNamespace(metastore_id="meta-1"),
            get=lambda _id: SimpleNamespace(owner=owner)),
        grants=SimpleNamespace(get_effective=get_effective))


def test_the_four_privileges_are_held_by_grant_or_by_owning_the_metastore() -> None:
    calls: list[tuple[Any, ...]] = []
    assert check_privileges(_metastore_workspace("admin@example.com", list(REQUIRED_PRIVILEGES),
                                                 calls), "operator@example.com").ok
    # The first live run (2026-11-09): the SDK takes the REST path's word, not the enum, whose
    # str() the API refused as "SECURABLETYPE.METASTORE is not a valid securable type".
    assert calls == [("metastore", "meta-1", {"principal": "operator@example.com"})]
    # The owner holds every privilege without a grant, and the grants are not read for the owner
    # (the live owner's effective list held only USE_MARKETPLACE_ASSETS).
    owner_calls: list[tuple[Any, ...]] = []
    assert check_privileges(_metastore_workspace("operator@example.com", [], owner_calls),
                            "operator@example.com").ok
    assert owner_calls == []
    missing = check_privileges(_metastore_workspace("admin@example.com", ["CREATE_CATALOG"]),
                               "operator@example.com")
    assert not missing.ok
    assert "CREATE_STORAGE_CREDENTIAL" in missing.detail
    assert "GRANT CREATE SERVICE CREDENTIAL ON METASTORE" in (missing.remedy or "")


class Postgres:
    def __init__(self, answer: Exception | list[Any]) -> None:
        self.answer, self.parents = answer, []

    def list_cdf_configs(self, *, parent: str) -> Any:
        self.parents.append(parent)
        if isinstance(self.answer, Exception):
            raise self.answer
        return iter(self.answer)


@pytest.mark.parametrize("message", ["Lakebase CDF APIs are not enabled.", "not enabled"])
def test_the_preview_is_read_from_the_apis_own_words(message) -> None:
    off = check_cdf_preview(SimpleNamespace(postgres=Postgres(RuntimeError(message))))
    assert not off.ok
    assert CDF_PREVIEW_NAME in (off.remedy or "") and "Previews" in (off.remedy or "")
    # Both forms of a missing probe parent and a successful list prove the API answered.
    assert check_cdf_preview(SimpleNamespace(postgres=Postgres(
        NotFound("Project anti-demo-preflight does not exist")))).ok
    assert check_cdf_preview(SimpleNamespace(postgres=Postgres(
        RuntimeError("NOT_FOUND: CdfConfig not found")))).ok
    assert check_cdf_preview(SimpleNamespace(postgres=Postgres([]))).ok


@pytest.mark.parametrize("error", [
    TimeoutError("read timed out"),
    ConnectionResetError("reset"),
    PermissionDenied("not authorized"),
    RuntimeError("HTTP 503"),
    RuntimeError("authentication is not enabled"),
    NotFound(f"No API found for GET /api/2.0/postgres/{CDF_PROBE_PARENT}/cdf-configs"),
    RuntimeError("NOT_FOUND: workspace not found"),
    AttributeError("list_cdf_configs"),
])
def test_an_unreadable_preview_is_neither_on_nor_waiting_for_an_admin(error):
    workspace = SimpleNamespace(postgres=Postgres(error))
    finding = check_cdf_preview(workspace)
    assert not finding.ok and "could not verify" in finding.detail
    assert set_preview_apart([finding]) == ([finding], False)
    with pytest.raises(GcpSetupError, match=CDF_PREVIEW_CHECK):
        report([finding], echo=lambda _: None)


def test_a_timeout_during_the_admin_wait_cannot_release_the_installer():
    postgres = Postgres(RuntimeError("Lakebase CDF APIs are not enabled."))
    lines, sleeps = [], []

    def sleep(seconds):
        sleeps.append(seconds)
        postgres.answer = TimeoutError("read timed out")

    with pytest.raises(GcpSetupError, match="could not verify.*timed out"):
        wait_for_cdf_preview(SimpleNamespace(postgres=postgres), profile="p", sleep=sleep,
                             clock=lambda: sum(sleeps), echo=lines.append, bound_seconds=120)
    assert sleeps == [30.0] and len(postgres.parents) == 2
    assert not any(line.startswith("OK") for line in lines)


def test_the_installer_prints_the_click_once_and_waits_until_the_preview_is_on() -> None:
    answers = [RuntimeError("Lakebase CDF APIs are not enabled.")] * 3 + [[]]
    postgres = Postgres(answers[0])
    calls = {"n": 0}

    def list_cdf_configs(*, parent: str) -> Any:
        answer = answers[min(calls["n"], len(answers) - 1)]
        calls["n"] += 1
        if isinstance(answer, Exception):
            raise answer
        return iter(answer)

    postgres.list_cdf_configs = list_cdf_configs  # type: ignore[method-assign]
    lines: list[str] = []
    slept: list[float] = []
    ticks = [0.0]

    def sleep(seconds: float) -> None:
        slept.append(seconds)
        ticks[0] += seconds

    finding = wait_for_cdf_preview(SimpleNamespace(postgres=postgres), profile="p", sleep=sleep,
                                   clock=lambda: ticks[0], echo=lines.append)
    assert finding.ok and len(slept) == 3
    assert sum(CDF_PREVIEW_NAME in line and "Turn it on" in line for line in lines) == 1
    assert lines[-1].startswith("OK")


def test_the_wait_for_the_preview_is_bounded() -> None:
    postgres = Postgres(RuntimeError("Lakebase CDF APIs are not enabled."))
    ticks = [0.0]

    def sleep(seconds: float) -> None:
        ticks[0] += seconds

    with pytest.raises(GcpSetupError, match="still off"):
        wait_for_cdf_preview(SimpleNamespace(postgres=postgres), profile="p", sleep=sleep,
                             clock=lambda: ticks[0], echo=lambda _: None, bound_seconds=120)


def test_an_off_preview_leaves_the_report_for_the_wait_and_nothing_else_does() -> None:
    # The installer waits for the preview instead of stopping on it (design 8.2), so an off
    # finding is set apart from the report; every other finding stays, refusals included.
    off = check_cdf_preview(SimpleNamespace(postgres=Postgres(
        RuntimeError("Lakebase CDF APIs are not enabled."))))
    on = check_cdf_preview(SimpleNamespace(postgres=Postgres([])))
    assert off.check == on.check == CDF_PREVIEW_CHECK and not off.ok and on.ok
    refused = Finding("Unity Catalog privileges", False, "missing CREATE_CATALOG", "Grant it.")
    fine = Finding("SQL warehouse", True, "w (serverless)")
    assert set_preview_apart([fine, off]) == ([fine], True)
    assert set_preview_apart([fine, refused, off]) == ([fine, refused], True)
    assert set_preview_apart([fine, on]) == ([fine, on], False)
    lines: list[str] = []
    kept, waits = set_preview_apart([fine, off])
    report(kept, echo=lines.append)  # nothing to stop on: the wait names the page, once
    assert waits and lines == ["OK    SQL warehouse: w (serverless)"]
    with pytest.raises(GcpSetupError, match=r"preflight failed on Unity Catalog privileges; "):
        report(set_preview_apart([fine, refused, off])[0], echo=lambda _: None)


def test_run_databricks_stops_at_the_identity_before_making_a_probe_project() -> None:
    cli = Cli()
    workspace = SimpleNamespace(
        warehouses=SimpleNamespace(get=lambda _id: SimpleNamespace(name="w")),
        apps=SimpleNamespace(list=lambda: iter([])),
        postgres=Postgres([]),
        **vars(_metastore_workspace("operator@example.com", [])))
    region, findings = run_databricks(workspace, profile="p", user=DEPLOYER, warehouse_id="w",
                                      databricks=cli.json, run=cli.run)
    assert region is None and cli.calls == []
    assert [finding.check for finding in findings] == [
        "identity length", "SQL warehouse", "Databricks Apps", "Unity Catalog privileges",
        "Lakebase Change Data Feed preview"]
    region, findings = run_databricks(workspace, profile="p", user="operator@example.com",
                                      warehouse_id="w", databricks=cli.json, run=cli.run)
    assert region == "us-west1" and all(finding.ok for finding in findings)


# --- Google --------------------------------------------------------------------------------------


def _gcloud(*, token: bool = True, adc: bool = True) -> Any:
    def run(arguments: list[str], **_: Any) -> subprocess.CompletedProcess[str]:
        is_adc = "application-default" in arguments
        good = adc if is_adc else token
        return subprocess.CompletedProcess(arguments, 0 if good else 1, "tok" if good else "",
                                           "" if good else "no credentials")
    return run


def test_gcloud_and_application_default_credentials_each_name_their_login() -> None:
    assert check_gcloud_token(_gcloud()).ok
    refused = check_gcloud_token(_gcloud(token=False))
    assert not refused.ok and "gcloud auth login" in (refused.remedy or "")
    adc = check_application_default_credentials(_gcloud(adc=False))
    assert not adc.ok and "application-default login" in (adc.remedy or "")


def test_the_project_must_be_active_and_readable() -> None:
    api, _, _ = client([("GET", f"/projects/{PROJECT}", ok({"lifecycleState": "ACTIVE"}))])
    assert check_project_active(api).ok
    api, _, _ = client([("GET", f"/projects/{PROJECT}", error(403, "PERMISSION_DENIED", "no"))])
    refused = check_project_active(api)
    assert not refused.ok and "GCP_PROJECT" in (refused.remedy or "")
    api, _, _ = client([("GET", f"/projects/{PROJECT}",
                         ok({"lifecycleState": "DELETE_REQUESTED"}))])
    assert "DELETE_REQUESTED" in check_project_active(api).detail


PROJECT_READ = f"/projects/{PROJECT}"
UNANSWERED_REMEDY = "Nothing was built. Run the same command again in a few minutes."


def never(_: Any) -> None:
    raise AssertionError("not waited for here")


def test_a_throttled_project_read_is_waited_out_and_never_called_a_project_not_active() -> None:
    # A fresh install, 2026-12-03: "FAIL  project: the project is 429, not ACTIVE" and "Install
    # into an ACTIVE project.", for a read Google throttled through all five of the client's sends;
    # the same read answered ACTIVE three minutes later. The installer's client waits a throttle
    # out itself, a WAIT line a pause, before the 429 reaches the check.
    sends = 5 * (len(THROTTLE_WAIT_SECONDS) + 1)
    api, transport, slept, lines = patient([("GET", PROJECT_READ, throttled())] * sends,
                                           THROTTLE_WAIT_SECONDS)
    finding = check_project_active(api, sleep=never, echo=lines.append)
    assert transport.script == [] and len(lines) == len(THROTTLE_WAIT_SECONDS)
    assert [pause for pause in slept if pause not in OWN_RETRIES] == list(THROTTLE_WAIT_SECONDS)
    assert all(line.startswith("WAIT  ") and "cloudresourcemanager.googleapis.com" in line
               and line.endswith("Google throttled it (HTTP 429)") for line in lines)
    assert not finding.ok and finding.detail == (
        "Google throttled the project read (HTTP 429) and kept throttling it; nothing is wrong "
        "with the project as far as is known")
    assert finding.remedy == UNANSWERED_REMEDY
    printed: list[str] = []
    with pytest.raises(GcpSetupError, match="preflight failed on project; nothing was built"):
        report([finding], echo=printed.append)
    assert printed == [f"FAIL  project: {finding.detail}", f"      {UNANSWERED_REMEDY}"]
    # A throttle that lifts inside the waits goes on to the project's own state.
    api, transport, _, lines = patient([*[("GET", PROJECT_READ, throttled())] * 6,
                                        ("GET", PROJECT_READ, ok({"lifecycleState": "ACTIVE"}))],
                                       THROTTLE_WAIT_SECONDS)
    assert check_project_active(api, sleep=never, echo=lines.append).ok
    assert len(lines) == 1 and transport.script == []


def test_a_project_read_google_failed_or_did_not_answer_is_waited_out_then_read() -> None:
    api, transport, _ = client([
        *[("GET", PROJECT_READ, Response(503, None, {}))] * 5,
        *[("GET", PROJECT_READ, TimeoutError("timed out"))] * 5,
        ("GET", PROJECT_READ, ok({"lifecycleState": "ACTIVE"})),
    ])
    slept: list[float] = []
    lines: list[str] = []
    assert check_project_active(api, sleep=slept.append, echo=lines.append).ok
    assert slept == list(PROJECT_READ_WAIT_SECONDS[:2]) and transport.script == []
    assert lines == [
        "WAIT  30s for Google, then the project read again: Google answered HTTP 503",
        "WAIT  60s for the network, then the project read again: Google gave no answer "
        "(TimeoutError)"]


@pytest.mark.parametrize(("answer", "said"), [
    (Response(503, None, {}), "Google answered the project read with HTTP 503 however often asked"),
    (Response(500, {"error": {"code": 500, "status": "INTERNAL", "message": "backend"}}, {}),
     "Google answered the project read with HTTP 500 however often asked"),
    (ConnectionResetError("reset"),
     "Google gave no answer to the project read (ConnectionResetError) however often asked"),
])
def test_a_project_read_google_never_answers_fails_as_that_and_not_as_the_project(
        answer: Response | Exception, said: str) -> None:
    sends = 5 * (len(PROJECT_READ_WAIT_SECONDS) + 1)
    api, transport, _ = client([("GET", PROJECT_READ, answer)] * sends)
    slept: list[float] = []
    lines: list[str] = []
    finding = check_project_active(api, sleep=slept.append, echo=lines.append)
    assert not finding.ok and finding.remedy == UNANSWERED_REMEDY
    assert finding.detail == f"{said}; nothing is wrong with the project as far as is known"
    assert slept == list(PROJECT_READ_WAIT_SECONDS) and len(lines) == len(slept)
    assert transport.script == []
    assert "ACTIVE" not in finding.detail + (finding.remedy or "")


def test_a_project_read_gcloud_cannot_sign_in_for_is_not_waited_out() -> None:
    # Only Google's own silence is waited out: a token gcloud cannot mint is the operator's to
    # fix, and its words reach them at once.
    def no_token() -> Any:
        raise GcpError("gcloud could not mint an access token: run 'gcloud auth login', then try "
                       "again")

    api = GcpClient(PROJECT, token_source=no_token, transport=lambda *_: ok({}))
    with pytest.raises(GcpError, match="gcloud auth login"):
        check_project_active(api, sleep=never, echo=never)


def test_disabled_apis_are_enabled_by_the_installer_when_it_may() -> None:
    services = ("alloydb.googleapis.com", "pubsub.googleapis.com")
    operation = f"{PROJECT}/operations/enable-1"
    api, transport, _ = client([
        ("GET", "/services/alloydb.googleapis.com", ok({"state": "ENABLED"})),
        ("GET", "/services/pubsub.googleapis.com", ok({"state": "DISABLED"})),
        ("POST", "/services/pubsub.googleapis.com:enable",
         ok({"name": operation, "done": False})),
        ("GET", f"/{operation}", ok({"name": operation, "done": True, "response": {}})),
    ])
    finding = check_apis(api, services=services)
    assert finding.ok and "enabled now: pubsub.googleapis.com" in finding.detail
    assert transport.script == []
    api, _, _ = client([("GET", "/services/alloydb.googleapis.com", ok({"state": "DISABLED"}))])
    named = check_apis(api, services=services[:1], enable=False)
    assert not named.ok and "gcloud services enable alloydb.googleapis.com" in (named.remedy or "")
    assert SERVICE_USAGE.startswith("https://serviceusage.googleapis.com/")


def test_the_permissions_the_apply_needs_are_tested_in_one_call() -> None:
    held = list(REQUIRED_PERMISSIONS[:-2])
    api, transport, _ = client([("POST", f"/projects/{PROJECT}:testIamPermissions",
                                 ok({"permissions": held}))])
    finding = check_permissions(api)
    assert not finding.ok
    assert REQUIRED_PERMISSIONS[-1] in finding.detail and REQUIRED_PERMISSIONS[-2] in finding.detail
    assert transport.calls[0][2] == {"permissions": list(REQUIRED_PERMISSIONS)}
    api, _, _ = client([("POST", ":testIamPermissions",
                         ok({"permissions": list(REQUIRED_PERMISSIONS)}))])
    assert check_permissions(api).ok
    # The remedy names a list that exists: docs/GCP.md's (infra/gcp/README.md never held one).
    assert "docs/GCP.md" in (finding.remedy or "") and (REPO / "docs/GCP.md").is_file()
    assert len(set(REQUIRED_PERMISSIONS)) == len(REQUIRED_PERMISSIONS) == 40


#: `infra/gcp/iam.tf`'s binding resources, by the permission prefix of the policy each one reads
#: and writes back.
IAM_MEMBER_POLICIES = {
    "google_project_iam_member": "resourcemanager.projects",
    "google_storage_bucket_iam_member": "storage.buckets",
    "google_secret_manager_secret_iam_member": "secretmanager.secrets",
    "google_pubsub_topic_iam_member": "pubsub.topics",
    "google_pubsub_subscription_iam_member": "pubsub.subscriptions",
    "google_service_account_iam_member": "iam.serviceAccounts",
}
#: What a test on the project can't answer for: Owner and Editor hold these only through a new
#: bucket's own policy (roles/storage.legacyBucketOwner), and the live check of 2026-11-11 found
#: the first install's operator holding neither policy permission on the project. Testing them
#: there would refuse an operator who installs.
UNTESTABLE_ON_THE_PROJECT = "storage.buckets"
BUCKET_OWN_POLICY = ("storage.buckets.getIamPolicy", "storage.buckets.setIamPolicy",
                     "storage.objects.create")


def test_every_iam_policy_and_custom_role_the_apply_touches_is_tested() -> None:
    # The first list (19) tested no policy but the project's and no custom role, so an operator
    # holding all of it could still fail the apply at a binding on a secret, a topic, a
    # subscription or a service account, or at the two custom roles.
    infra = "\n".join(path.read_text(encoding="utf-8")
                      for path in sorted((REPO / "infra/gcp").glob("*.tf")))
    bindings = set(re.findall(r'^resource "(google_\w+_iam_member)"', infra, re.M))
    assert bindings == set(IAM_MEMBER_POLICIES), bindings ^ set(IAM_MEMBER_POLICIES)
    for prefix in IAM_MEMBER_POLICIES.values():
        if prefix != UNTESTABLE_ON_THE_PROJECT:
            assert {f"{prefix}.getIamPolicy", f"{prefix}.setIamPolicy"} <= set(
                REQUIRED_PERMISSIONS)
    assert not set(BUCKET_OWN_POLICY) & set(REQUIRED_PERMISSIONS)
    assert re.search(r'^resource "google_project_iam_custom_role"', infra, re.M)
    assert {f"iam.roles.{verb}" for verb in ("create", "get", "update", "delete")} <= set(
        REQUIRED_PERMISSIONS)
    # Every request Terraform makes names the project as its quota project (versions.tf).
    assert re.search(r"user_project_override\s*=\s*true", infra)
    assert "serviceusage.services.use" in REQUIRED_PERMISSIONS


def test_docs_gcp_lists_exactly_the_permissions_the_preflight_tests() -> None:
    text = (REPO / "docs/GCP.md").read_text(encoding="utf-8")
    start = text.index("**The permissions.**")
    section = text[start:text.index("\n  - **", start)]
    listed = re.findall(r"`([a-z]+(?:\.[A-Za-z]+){2})`", section)
    assert sorted(listed) == sorted(REQUIRED_PERMISSIONS)


def test_alloydb_quota_leaves_room_for_five_standing_and_two_restoring() -> None:
    clusters = [{"name": f"c{i}"} for i in range(3)]
    api, _, _ = client([("GET", "/locations/us-west1/clusters", ok({"clusters": clusters}))])
    assert check_alloydb_quota(api, "us-west1").ok
    api, _, _ = client([("GET", "/locations/us-west1/clusters",
                         ok({"clusters": clusters + [{"name": "c3"}]}))])
    short = check_alloydb_quota(api, "us-west1")
    assert not short.ok and "Request 1 more" in (short.remedy or "")
    assert ALLOYDB_CLUSTERS_NEEDED == 7


def test_the_zone_and_the_labels_are_held_to_their_grammars() -> None:
    assert check_zone("us-west1-b", "us-west1").ok
    assert not check_zone("us-central1-a", "us-west1").ok
    assert not check_zone("us-west1", "us-west1").ok
    assert check_labels({"cost-center": "demo"}, "removeafter").ok
    assert check_labels({}, None).detail == "no policy labels required"
    bad = check_labels({"Cost": "demo", "owner": "x"}, "owner")
    assert not bad.ok
    assert "'Cost' is not a label-safe key" in bad.detail
    assert "installation's own" in bad.detail
    assert not check_labels({"team": "demo"}, "team").ok


def test_new_policy_and_lease_inputs_cannot_claim_the_recovery_contract():
    key = "anti-demo-contract"
    for finding in (check_labels({key: "recovery-v1"}, None), check_labels({}, key)):
        assert not finding.ok and key in finding.detail


@pytest.mark.parametrize("setting", [
    'policy_labels={"anti-demo-contract"="legacy"}', "lease_date_label=anti-demo-contract",
])
def test_offline_contract_validation_on_create_and_destroy(tmp_path, setting):
    import json
    import shutil

    terraform = shutil.which("terraform")
    if not terraform:
        pytest.skip("needs Terraform")
    # Only Terraform's built-in resource, no Google provider or remote state.
    variables = (REPO / "infra/gcp/variables.tf").read_text(encoding="utf-8")
    section = variables[variables.index('variable "policy_labels"'):
                        variables.index('variable "operator_cidr"')]
    (tmp_path / "main.tf").write_text(
        section + 'resource "terraform_data" "old" { input = [var.policy_labels, '
        'var.lease_date_label] }\n')

    def plan(*flags):
        return subprocess.run(
            [terraform, "plan", "-input=false", "-no-color", *flags],
            cwd=tmp_path, capture_output=True, text=True, timeout=10,
            env={"HOME": str(tmp_path), "CHECKPOINT_DISABLE": "1", "TF_IN_AUTOMATION": "1"})

    ordinary = plan()
    assert ordinary.returncode == 0 and "copy_contract_label_guard" not in ordinary.stdout
    fresh = plan(f"-var={setting}")
    assert fresh.returncode == 1 and "anti-demo-contract is reserved" in fresh.stderr, fresh.stderr

    # Without existing state even a variable validation can appear to permit destroy.
    (tmp_path / "terraform.tfstate").write_text(json.dumps({
        "version": 4, "serial": 1, "resources": [{
            "mode": "managed", "type": "terraform_data", "name": "old",
            "provider": 'provider["terraform.io/builtin/terraform"]',
            "instances": [{"schema_version": 0, "attributes": {"id": "old"}}],
        }],
    }))
    removal = plan("-destroy", f"-var={setting}")
    assert removal.returncode == 0 and "1 to destroy" in removal.stdout, removal.stderr


def test_run_google_stops_at_the_sign_in_and_otherwise_runs_every_check_in_order() -> None:
    api, _, _ = client([])
    findings = run_google(api, region="us-west1", zone="us-west1-b", policy_labels={},
                          lease_date_label=None, run=_gcloud(token=False))
    assert [finding.check for finding in findings] == ["gcloud sign-in",
                                                        "Application Default Credentials"]
    api, _, _ = client([
        ("GET", f"/projects/{PROJECT}", ok({"lifecycleState": "ACTIVE"})),
        *[("GET", f"/services/{service}", ok({"state": "ENABLED"}))
          for service in ("alloydb.googleapis.com", "compute.googleapis.com",
                          "servicenetworking.googleapis.com", "storage.googleapis.com",
                          "secretmanager.googleapis.com", "pubsub.googleapis.com",
                          "datastream.googleapis.com", "dataproc.googleapis.com",
                          "cloudasset.googleapis.com", "iam.googleapis.com",
                          "cloudresourcemanager.googleapis.com", "serviceusage.googleapis.com")],
        ("POST", ":testIamPermissions", ok({"permissions": list(REQUIRED_PERMISSIONS)})),
        ("GET", "/locations/us-west1/clusters", ok({"clusters": []})),
    ])
    findings = run_google(api, region="us-west1", zone="us-west1-b",
                          policy_labels={"team": "demo"}, lease_date_label=None, run=_gcloud())
    assert [finding.check for finding in findings] == [
        "gcloud sign-in", "Application Default Credentials", "project", "APIs",
        "IAM permissions", "AlloyDB clusters", "zone", "labels"]
    assert all(finding.ok for finding in findings)


def test_the_report_prints_every_finding_and_stops_on_a_failure_naming_its_remedy() -> None:
    lines: list[str] = []
    report([Finding("a", True, "fine")], echo=lines.append)
    assert lines == ["OK    a: fine"]
    lines.clear()
    with pytest.raises(GcpSetupError, match="preflight failed on b, c"):
        report([Finding("a", True, "fine"), Finding("b", False, "bad", "Do this."),
                Finding("c", False, "worse")], echo=lines.append)
    assert lines == ["OK    a: fine", "FAIL  b: bad", "      Do this.", "FAIL  c: worse"]
