"""The GCP edition's release-bar scripts: `gcp_lease_check.py`, `gcp_backup.py` and `gcp_gone.py`,
and `alloydb_postgres` accepted wherever `azure_postgres` is.

Every Google read goes through the scripted client the other GCP tests use, every Databricks read
through a fake CLI or SDK, and every app call through the release-bar tests' FakeApp. Nothing
reaches a cloud, nothing sleeps, and every identifier is a placeholder.
"""

from __future__ import annotations

import importlib.util
import json
import re
import subprocess
import sys
import urllib.parse
from datetime import UTC, datetime, timedelta
from pathlib import Path
from types import SimpleNamespace
from typing import Any

import pytest
from test_gcp_api import client, error, ok
from test_gcp_manifest import cluster, round5
from test_gcp_manifest import manifest as gcp_section
from test_manifest_v9 import NOW, gcp_manifest
from test_release_bar_scripts import FakeApp, FakeClock

from server.gcp_api import GcpError, Response
from server.gcp_lease import GcpLeaseInventory, GcpLeaseScope
from server.gcp_uninstall import run_clusters
from server.lease import LeaseTarget
from server.manifest import save_manifest

REPO = Path(__file__).resolve().parent.parent
BAR = REPO / "scripts" / "release_bar"
RUN = "gcp-20261109-test"  # test_manifest_v9's run id
R2_COPY = f"adsc-{RUN}-alloydb"
CLUSTER = "alloydb.googleapis.com/Cluster"
GONE = Response(404, None, {})


def _load(name: str) -> Any:
    spec = importlib.util.spec_from_file_location(f"release_bar_{name}", BAR / f"{name}.py")
    assert spec is not None and spec.loader is not None
    module = importlib.util.module_from_spec(spec)
    # A dataclass looks its own module up while it is built, so the module is registered first.
    sys.modules[spec.name] = module
    spec.loader.exec_module(module)
    return module


lease_check = _load("gcp_lease_check")
gcp_backup = _load("gcp_backup")
gone = _load("gcp_gone")


def _install(checkout: Path, manifest: Any, *, generation: str = ".anti-demo-gcp") -> Path:
    root = checkout / generation
    save_manifest(manifest, root / "manifest.json")
    return root


# --- gcp_lease_check.py ----------------------------------------------------------------------


#: Ten hours into a 72-hour installation: old enough that a renewal is due.
LATER = NOW + timedelta(hours=10)
MOVED = LATER + timedelta(hours=72)
SEALED = NOW + timedelta(hours=72)


def target(name: str, lease: datetime | None, service: str = CLUSTER) -> LeaseTarget:
    return LeaseTarget(service, f"//alloydb.googleapis.com/projects/example-project/locations/"
                                f"us-west1/clusters/{name}", lease)


class Resources:
    """`get_resource` over a dict of full names: a resource's labels, None when gone, or an
    exception to raise."""

    def __init__(self, answers: dict[str, Any] | None = None) -> None:
        self.answers = answers or {}
        self.asked: list[str] = []

    def get_resource(self, full_name: str) -> Any:
        self.asked.append(full_name)
        answer = self.answers[full_name]
        if isinstance(answer, BaseException):
            raise answer
        return answer


def _judge(inventory: GcpLeaseInventory, api: Any = None, *, now: datetime = LATER,
           seen: list[Any] | None = None) -> Any:
    def discover(_api: Any, scope: Any) -> GcpLeaseInventory:
        if seen is not None:
            seen.append(scope)
        return inventory

    return lease_check.judge_leases(api or Resources(), gcp_manifest(), now=now,
                                    discover=discover)


def test_a_lease_the_app_keeps_moving_passes_without_a_second_read() -> None:
    api = Resources()
    verdict = _judge(GcpLeaseInventory((target("r2-src", MOVED), target("r3-src", MOVED))), api)

    assert verdict.failures == ()
    assert api.asked == []
    assert verdict.behind == {}


def test_a_lease_behind_the_floor_in_the_index_is_read_again_from_the_resource() -> None:
    # Cloud Asset's index lags a relabel by minutes; the resource carries what the App last wrote.
    stale = target("r2-src", SEALED)
    api = Resources({stale.identifier: {"labels": {"expires-at": str(int(MOVED.timestamp()))}}})

    verdict = _judge(GcpLeaseInventory((stale, target("r3-src", MOVED))), api)

    assert verdict.failures == ()
    assert api.asked == [stale.identifier]


def test_a_lease_still_behind_on_the_resource_fails_and_says_what_is_behind() -> None:
    stale = target("r2-src", SEALED)
    api = Resources({stale.identifier: {"labels": {"expires-at": str(int(SEALED.timestamp()))}}})

    verdict = _judge(GcpLeaseInventory((stale, target("r3-src", MOVED))), api)

    assert any("is before" in failure for failure in verdict.failures)
    assert any("never moved past the expiry sealed at install" in failure
               for failure in verdict.failures)
    assert verdict.behind == {CLUSTER: 1}
    assert any(line.startswith("behind the floor") and CLUSTER in line for line in verdict.lines)


def test_an_unreadable_search_or_resource_fails_and_names_only_its_type() -> None:
    refused = target("r2-src", None)
    api = Resources({refused.identifier: GcpError("refused", status=403, code="PERMISSION_DENIED")})

    verdict = _judge(GcpLeaseInventory((refused, target("r3-src", MOVED)),
                                       unreadable=("cloud asset: UNAVAILABLE",)), api)

    assert verdict.failures[0] == ("leases could not be read for: cloud asset: UNAVAILABLE, "
                                   f"{CLUSTER}: PERMISSION_DENIED")
    assert "r2-src" not in " ".join(verdict.failures)


def test_a_target_gone_since_the_search_listed_it_is_counted_not_failed() -> None:
    vanished = target("r2-src-proof", None)
    api = Resources({vanished.identifier: None})

    verdict = _judge(GcpLeaseInventory((vanished, target("r2-src", MOVED))), api)

    assert verdict.failures == ()
    assert "vanished since the search listed them: 1" in verdict.lines


def test_nothing_found_or_nothing_readable_fails() -> None:
    assert _judge(GcpLeaseInventory(())).failures == ("no Terraform-made resources were found",)
    lost = target("r2-src", None)
    verdict = _judge(GcpLeaseInventory((lost,)), Resources({lost.identifier: None}))
    assert verdict.failures == ("no target's lease could be read",)


def test_a_young_installation_is_not_held_to_a_renewal_yet() -> None:
    verdict = _judge(GcpLeaseInventory((target("r2-src", SEALED),)), now=NOW + timedelta(hours=1))

    assert verdict.failures == ()
    assert any(line.startswith("too young") for line in verdict.lines)


def test_the_scope_is_the_one_the_apps_own_keeper_renews_with() -> None:
    seen: list[Any] = []
    _judge(GcpLeaseInventory((target("r2-src", MOVED),)), seen=seen)

    assert seen == [GcpLeaseScope("example-project", "us-west1", "us-west1-b", RUN, None)]


def _verdict(*failures: str, behind: dict[str, int] | None = None) -> Any:
    return lease_check.LeaseVerdict(tuple(failures), (), behind or {})


def test_the_wait_judges_again_until_the_clusters_catch_up() -> None:
    # The keeper leaves clusters alone while a bout holds the ring and comes back 600 s later.
    passes = [_verdict("the earliest lease ... is before ...", behind={CLUSTER: 5}), _verdict()]
    slept: list[float] = []
    ticks = iter([0.0, 30.0, 60.0])

    verdict = lease_check.judge_until_passing(lambda: passes.pop(0), wait=900,
                                              sleep=slept.append, clock=lambda: next(ticks),
                                              echo=lambda _line: None)

    assert verdict.failures == ()
    assert slept == [lease_check.WAIT_POLL_SECONDS]


def test_the_wait_ends_at_its_bound_with_what_was_still_behind() -> None:
    behind = _verdict("the earliest lease ... is before ...", behind={CLUSTER: 5})
    slept: list[float] = []
    ticks = iter(range(0, 10_000, 30))

    verdict = lease_check.judge_until_passing(lambda: behind, wait=90, sleep=slept.append,
                                              clock=lambda: float(next(ticks)),
                                              echo=lambda _line: None)

    assert verdict is behind and verdict.behind == {CLUSTER: 5}
    assert 1 <= len(slept) <= 4


def test_no_wait_judges_once() -> None:
    judged: list[int] = []

    def judge() -> Any:
        judged.append(1)
        return _verdict("no Terraform-made resources were found")

    lease_check.judge_until_passing(judge, wait=0, sleep=lambda _s: pytest.fail("slept"),
                                    echo=lambda _line: None)
    assert judged == [1]


def _generation(tmp_path: Path) -> Path:
    root = tmp_path / ".anti-demo-gcp"
    root.mkdir()
    (root / "admin-password").write_text("placeholder-password-value\n", encoding="utf-8")
    (root / "terraform.tfvars.json").write_text("{}", encoding="utf-8")
    return root


def _terraform(show: dict[str, Any] | None = None, *, plan_code: int = 0):
    commands: list[list[str]] = []

    def run(command: list[str], **_kwargs: Any) -> subprocess.CompletedProcess[str]:
        commands.append(command)
        if command[1] == "plan" and plan_code:
            return subprocess.CompletedProcess(command, plan_code, "", "Error: the state is locked")
        out = json.dumps(show or {}) if command[1] == "show" else ""
        return subprocess.CompletedProcess(command, 0, out, "")

    return run, commands


def test_the_plan_reads_terraform_and_applies_nothing(tmp_path: Path) -> None:
    run, commands = _terraform({"resource_changes": [
        {"address": "google_alloydb_cluster.by_round[\"r2\"]", "change": {"actions": ["no-op"]}}]})
    lines: list[str] = []

    failures = lease_check.plan_failures(_generation(tmp_path), gcp_manifest(), run=run,
                                         echo=lines.append)

    assert failures == []
    assert [command[1] for command in commands] == ["init", "plan", "show"]
    plan = commands[1]
    assert "-input=false" in plan and any(item.startswith("-out=") for item in plan)
    assert f"-var-file={tmp_path / '.anti-demo-gcp' / 'terraform.tfvars.json'}" in plan
    assert not any(word in command for command in commands for word in ("apply", "destroy"))
    assert "terraform plan resource changes: 0" in lines


def test_a_plan_that_proposes_a_change_fails(tmp_path: Path) -> None:
    run, _ = _terraform({"resource_changes": [
        {"address": "google_project_iam_custom_role.secret_labels",
         "change": {"actions": ["create"]}}]})

    failures = lease_check.plan_failures(_generation(tmp_path), gcp_manifest(), run=run,
                                         echo=lambda _line: None)

    assert failures == ["terraform plan proposes 1 resource changes, []"]


def test_a_plan_that_cannot_run_fails_in_terraforms_words(tmp_path: Path) -> None:
    run, _ = _terraform(plan_code=1)

    failures = lease_check.plan_failures(_generation(tmp_path), gcp_manifest(), run=run,
                                         echo=lambda _line: None)

    assert failures and failures[0].startswith("terraform plan could not be read: terraform plan "
                                               "failed")
    assert "the state is locked" in failures[0]


def test_a_generation_without_its_password_cannot_plan(tmp_path: Path) -> None:
    root = _generation(tmp_path)
    (root / "admin-password").unlink()
    run, commands = _terraform()

    failures = lease_check.plan_failures(root, gcp_manifest(), run=run, echo=lambda _line: None)

    assert failures and failures[0].startswith("terraform plan could not be read")
    assert commands == []


def test_the_lease_check_refuses_a_checkout_without_a_gcp_installation(tmp_path: Path) -> None:
    assert lease_check.main([str(tmp_path)]) == 2


# --- gcp_backup.py ---------------------------------------------------------------------------


BACKUP_ID = "release-bar-r2-20260101t000000"
BACKUP_SOURCE = "projects/example-project/locations/us-west1/clusters/r2-src"
BACKUP_SOURCE_READ = ("GET", "/clusters/r2-src", ok({
    "name": BACKUP_SOURCE, "state": "READY", "uid": "source-uid",
    "labels": {"anti-demo-run-id": RUN, "managed-by": "terraform"},
}))


def backup_install(monkeypatch, checkout: Path) -> Any:
    """A sealed checkout and its deployed App. Only the SDK response model is real."""
    from dataclasses import replace

    from databricks.sdk.service.apps import App
    from test_gcp_uninstall import _stopped_record, sealed_rounds_manifest

    manifest = sealed_rounds_manifest()
    root = _install(checkout, manifest)
    record = {"name": "test-app", "created": True, "client_id": "app-client"}
    (root / "app.json").write_text(json.dumps(record))
    provision = replace(
        _stopped_record(), run_id=manifest.run_id, installation_id=manifest.installation_id,
        project_id=manifest.gcp.project_id, databricks_profile=manifest.databricks.profile,
        region=manifest.gcp.region, zone=manifest.gcp.zone, principal=manifest.gcp.principal,
        databricks_user=manifest.databricks.user)
    provision.write(root / "provision.json")
    key = "anti-demo-manifest-json"
    live = {
        "name": "test-app", "service_principal_client_id": "app-client",
        "url": "https://test-app.example.invalid",
        "app_status": {"state": "RUNNING"}, "compute_status": {"state": "ACTIVE"},
        "resources": [{"name": key, "secret": {
            "key": key, "scope": f"test-app-{manifest.run_id}", "permission": "READ"}}],
        "active_deployment": {
            "deployment_id": "original", "status": {"state": "SUCCEEDED"}, "mode": "SNAPSHOT",
            "source_code_path": f"/Users/{manifest.databricks.user}/test-app"},
    }
    reads = []

    def workspace(*, profile):
        def get(name):
            reads.append((profile, name))
            return App.from_dict(live)

        return SimpleNamespace(apps=SimpleNamespace(get=get))

    monkeypatch.setattr(sys, "path", sys.path.copy())
    monkeypatch.setenv("ANTI_DEMO_PROFILE", manifest.databricks.profile)
    monkeypatch.setenv("ANTI_DEMO_APP_URL", live["url"] + "/")
    monkeypatch.setattr("databricks.sdk.WorkspaceClient", workspace)
    return SimpleNamespace(root=root, manifest=manifest, live=live, reads=reads)


class FakeRecorder:
    def __init__(self, *args: Any) -> None:
        self.args = args
        self.started = False

    def start(self) -> None:
        self.started = True


def _backup(api: Any, **options: Any) -> Any:
    return gcp_backup.OnDemandBackup(api, region="us-west1", cluster="r2-src",
                                     backup_id=BACKUP_ID, labels={"anti-demo-run-id": RUN},
                                     recorder=FakeRecorder, check_app=lambda: None, **options)


def _request_id(url: str) -> str:
    return urllib.parse.parse_qs(urllib.parse.urlsplit(url).query)["requestId"][0]


def test_the_backup_is_asked_for_once_with_the_installations_labels() -> None:
    api, transport, _ = client([BACKUP_SOURCE_READ, ("POST", "/backups?backupId=", ok({
        "name": "projects/example-project/locations/us-west1/operations/op-1", "done": False}))])
    backup = _backup(api)

    backup.take()

    assert [call[0] for call in transport.calls] == ["GET", "POST"]
    _, url, body = transport.calls[1]
    nonce = _request_id(url).replace("-", "")
    assert re.fullmatch("[0-9a-f]{32}", nonce)
    assert url.startswith("https://alloydb.googleapis.com/v1/projects/example-project/locations/"
                          f"us-west1/backups?backupId={BACKUP_ID}-{nonce}&requestId=")
    assert body == {"clusterName": BACKUP_SOURCE, "type": "ON_DEMAND",
                    "labels": {"anti-demo-run-id": RUN, "anti-demo-backup-nonce": nonce,
                               "managed-by": "release-bar",
                               "anti-demo-purpose": "release-bar-backup"}}
    assert backup.requested and backup.recorder.started
    assert backup.recorder.args[-1].endswith("/v1/projects/example-project/locations/us-west1/"
                                             "operations/op-1")


def test_a_refused_backup_says_so_in_googles_words() -> None:
    api, _, _ = client([BACKUP_SOURCE_READ, ("POST", "/backups?backupId=",
                         error(403, "PERMISSION_DENIED", "alloydb.backups.create denied"))])
    backup = _backup(api)

    with pytest.raises(LookupError, match="Google refused the backup: PERMISSION_DENIED"):
        backup.take()
    assert backup.requested and backup.recorder is None


def test_a_backup_queued_behind_another_operation_is_asked_again_under_one_request_id() -> None:
    api, transport, _ = client([
        BACKUP_SOURCE_READ,
        ("POST", "/backups?backupId=", error(409, "ABORTED", "unable to queue the operation")),
        BACKUP_SOURCE_READ,
        ("POST", "/backups?backupId=", ok({"name": "projects/example-project/locations/us-west1/"
                                                   "operations/op-2", "done": False})),
    ])
    slept: list[float] = []

    _backup(api, sleep=slept.append, clock=lambda: 0.0).take()

    assert [call[0] for call in transport.calls] == ["GET", "POST", "GET", "POST"]
    first, second = (url for method, url, _body in transport.calls if method == "POST")
    assert _request_id(first) == _request_id(second)
    assert slept == [gcp_backup.QUEUE_RETRY_SECONDS]


def test_a_backup_still_queued_at_the_bound_is_refused() -> None:
    queued = error(409, "ABORTED", "unable to queue the operation")
    api, _, _ = client([BACKUP_SOURCE_READ, ("POST", "/backups?backupId=", queued)] * 3)
    ticks = iter([0.0, 60.0, 200.0])

    with pytest.raises(LookupError, match="ABORTED"):
        _backup(api, sleep=lambda _s: None, clock=lambda: next(ticks)).take()


def test_a_backup_never_asked_for_is_never_looked_for() -> None:
    api, transport, _ = client([])

    assert _backup(api).delete() == "no backup was asked for"
    assert transport.calls == []


def _asked(backup: Any) -> Any:
    backup.requested = True
    backup.source_uid = "source-uid"
    backup.recorder = SimpleNamespace(backup_uid="backup-uid", is_alive=lambda: False,
                                      ended=SimpleNamespace(is_set=lambda: True))
    return backup


def _backup_read(backup: Any) -> tuple[str, str, Response]:
    return ("GET", f"/backups/{backup.backup_id}", ok({
        "name": backup.backup_path, "uid": "backup-uid", "clusterName": BACKUP_SOURCE,
        "clusterUid": "source-uid", "type": "ON_DEMAND", "state": "READY",
        "labels": backup.labels,
    }))


def test_the_backup_is_deleted_and_waited_out() -> None:
    api, transport, _ = client([])
    backup = _asked(_backup(api, sleep=lambda _s: None))
    transport.script.extend([
        _backup_read(backup),
        ("DELETE", f"/backups/{backup.backup_id}", ok({
            "name": "projects/example-project/locations/us-west1/operations/op-3", "done": True})),
        ("GET", f"/backups/{backup.backup_id}", GONE),
    ])

    assert backup.delete() == "backup deleted"
    assert [method for method, _url, _body in transport.calls] == ["GET", "DELETE", "GET"]


def test_one_404_right_after_the_request_is_not_taken_for_no_backup() -> None:
    api, _, _ = client([("GET", f"/backups/{BACKUP_ID}", GONE)] * 4)
    slept: list[float] = []

    assert _asked(_backup(api, sleep=slept.append)).delete() == "no backup to delete"
    assert slept == [10, 10, 10]


def test_a_delete_google_keeps_refusing_is_left_for_a_person() -> None:
    api, transport, _ = client([])
    ticks = iter([0.0, 10.0, 2000.0, 4000.0])
    backup = _asked(_backup(api, sleep=lambda _s: None, clock=lambda: next(ticks)))
    transport.script.extend([_backup_read(backup), ("DELETE", f"/backups/{backup.backup_id}",
                             error(400, "FAILED_PRECONDITION", "backup is in use"))] * 3)

    with pytest.raises(SystemExit, match="delete it by hand"):
        backup.delete()


def test_the_recorder_follows_the_operation_and_keeps_googles_error() -> None:
    operation = "https://alloydb.googleapis.com/v1/projects/example-project/locations/us-west1/" \
                "operations/op-1"
    api, _, _ = client([
        ("GET", "/clusters/r2-src", ok({"state": "READY", "reconciling": False})),
        ("GET", "/operations/op-1", ok({"name": "op-1", "done": False})),
        ("GET", "/clusters/r2-src", ok({"state": "READY", "reconciling": True})),
        ("GET", "/operations/op-1", ok({"name": "op-1", "done": True,
                                        "error": {"code": 9, "message": "the cluster is busy"}})),
        ("GET", "/clusters/r2-src", ok({"state": "READY"})),
    ])
    recorder = gcp_backup.Recorder(api, "us-west1", "r2-src", operation)

    for _ in range(3):
        recorder.sample()

    assert [(state, op) for _at, state, op in recorder.samples] == [
        ("READY", "InProgress"), ("READY reconciling", "Failed"), ("READY", "ended")]
    assert recorder.ended.is_set() and recorder.error == "9: the cluster is busy"


def test_overlap_requires_a_fresh_sample_after_the_bell() -> None:
    recorder = gcp_backup.Recorder(None, "us-west1", "r2-src", "op")
    recorder.samples = [(NOW, "READY", "InProgress"),
                        (NOW + timedelta(seconds=4), "READY", "InProgress"),
                        (NOW + timedelta(seconds=9), "READY", "Succeeded")]

    assert recorder.operation_at(NOW) == "InProgress"
    assert recorder.operation_at(NOW + timedelta(seconds=3)) == "InProgress"
    assert recorder.operation_at(NOW + timedelta(seconds=4)) == "Succeeded"
    assert recorder.operation_at(NOW + timedelta(seconds=5)) == "Succeeded"
    assert recorder.operation_at(NOW - timedelta(seconds=10)) is None
    assert recorder.operation_at(NOW + timedelta(seconds=30)) is None
    assert recorder.operation_at(None) is None


def _harness(monkeypatch, tmp_path: Path, take: Any,
             round_id: str = "make_schema_change_safely", *,
             check_app=lambda: None) -> tuple[Any, FakeApp]:
    chaos = gcp_backup.chaos
    clock = FakeClock()
    app = FakeApp(chaos)
    app.clock = clock.monotonic
    monkeypatch.setattr(chaos, "time", clock)
    monkeypatch.setattr(gcp_backup, "datetime",
                        SimpleNamespace(now=lambda _zone: NOW + timedelta(seconds=clock.seconds)))
    monkeypatch.setattr(chaos, "AppClient", lambda: app)
    monkeypatch.setattr(chaos, "ROUNDS", (round_id,))
    monkeypatch.setattr(chaos, "SCENARIOS", ("full-proof",))
    monkeypatch.setenv("CHAOS_QUIET", "1")
    monkeypatch.setenv("CHAOS_COMPETITOR", "alloydb_postgres")
    return gcp_backup.BackupHarness(tmp_path / "chaos", take, check_app=check_app), app


def test_the_backup_is_asked_for_between_the_fight_card_and_its_arm(monkeypatch, tmp_path) -> None:
    seen: list[list[tuple[str, str]]] = []
    harness, app = _harness(monkeypatch, tmp_path, lambda: seen.append(list(app.calls)))

    assert harness.run() == 0

    posts_before = [call for call in seen[0] if call[0] == "POST"]
    assert posts_before == [("POST", "/api/sessions")]
    arm = app.calls.index(("POST", "/api/sessions/s1/arm"))
    bell = app.calls.index(("POST", "/api/sessions/s1/run"))
    assert len(seen[0]) <= arm < bell
    assert harness.arm_sent_at is not None and harness.bell_at is not None
    assert harness.arm_sent_at <= harness.bell_at
    assert ("/api/sessions", {"competitor": "alloydb_postgres", "primary_persona": "sre",
                              "corners": ["performance", "simplicity"],
                              "round_id": "make_schema_change_safely"}) in app.bodies
    assert harness.results[0]["passed"] is True


def test_a_refused_backup_never_arms_the_card(monkeypatch, tmp_path) -> None:
    def refuse() -> None:
        raise gcp_backup.BackupRefused("Google refused the backup: PERMISSION_DENIED: denied")

    harness, app = _harness(monkeypatch, tmp_path, refuse)

    assert harness.run() == 1

    assert harness.refusal == "Google refused the backup: PERMISSION_DENIED: denied"
    assert ("POST", "/api/sessions/s1/arm") not in app.calls
    assert harness.results[0]["passed"] is False
    assert harness.bell_at is None


def _recorder(*samples: tuple[datetime, str], error_text: str | None = None) -> Any:
    recorder = gcp_backup.Recorder(None, "us-west1", "r2-src", "op")
    recorder.samples = [(at, "READY", op) for at, op in samples]
    recorder.error = error_text
    return recorder


def _bout(passed: bool = True, **fields: Any) -> dict[str, Any]:
    state = "verified" if passed else "failed"
    return {"round": "make_schema_change_safely", "passed": passed,
            "started_at": NOW.isoformat(),
            "terminal": {"state": state, "lanes": {
                "lakebase": {"state": state}, "competitor": {"state": state}}}, **fields}


@pytest.mark.parametrize("round_id", ["make_schema_change_safely", "recover_deleted_order"])
def test_backup_overlap_starts_at_the_first_physical_lane_clock(monkeypatch, tmp_path, round_id):
    harness, app = _harness(monkeypatch, tmp_path, lambda: None, round_id)
    app.revalidation = 6
    assert harness.run() == 0
    bell = NOW + timedelta(seconds=6)
    assert harness.bell_at == bell  # first observed elapsed is 0, not the terminal reading
    row, report = harness.results[0], {}
    # The backup was still live after /run, while both lanes were sealed.
    before = (NOW + timedelta(seconds=2), "InProgress")
    after = bell + timedelta(seconds=1)
    for samples in [(before,), (before, (after, "Succeeded"))]:
        failures, inconclusive = gcp_backup.judge(harness, _recorder(*samples), row, report)
        assert not failures and inconclusive
        assert report["bout"]["backup_at_bell"] != "InProgress"
    live = _recorder(before, (after, "InProgress"))
    assert gcp_backup.judge(harness, live, row, report) == ([], [])
    assert report["bout"]["bell_at"] == bell.isoformat()
    towelled = {**row, "terminal": {"state": "towelled"}}
    assert gcp_backup.judge(harness, live, towelled, report)[0]


@pytest.mark.parametrize("elapsed", [None, False, -1, "0", float("nan"), float("inf")])
def test_a_verified_session_without_a_real_clock_cannot_prove_overlap(
    monkeypatch, tmp_path, elapsed,
):
    harness, app = _harness(monkeypatch, tmp_path, lambda: None)

    def no_timer(session):
        session.update(state="verified",
                       lanes={key: {"state": "verified", "elapsed_ms": elapsed}
                              for key in ("lakebase", "competitor")})

    monkeypatch.setattr(app, "_tick", no_timer)
    assert harness.run() == 0  # a verified chaos bout, not evidence that it raced a backup
    assert harness.bell_at is None
    recorder = _recorder((NOW + timedelta(seconds=1), "InProgress"))
    failures, inconclusive = gcp_backup.judge(harness, recorder, harness.results[0], {})
    assert not failures and "no physical bell" in inconclusive[0]


def test_round_five_already_has_a_bell_relative_clock_in_the_run_answer(monkeypatch, tmp_path):
    round_id = "survive_connection_spike"
    harness, _ = _harness(monkeypatch, tmp_path, lambda: None, round_id)
    session_id = harness.create(round_id)
    harness.post(session_id, "arm")
    answer = harness.post(session_id, "run")
    assert answer["round5_runtime"]["lanes"]["competitor"]["elapsed_at_snapshot_ms"] == 0
    assert harness.bell_at == NOW


@pytest.mark.parametrize("round_id", list(gcp_backup.ROUND_SOURCES))
def test_a_verified_stoppage_is_not_a_full_backup_proof(monkeypatch, tmp_path, round_id):
    harness, _ = _harness(monkeypatch, tmp_path, lambda: None, round_id)
    assert harness.run() == 0
    row, = harness.results
    recorder = _recorder((NOW + timedelta(seconds=1), "InProgress"))
    assert gcp_backup.judge(harness, recorder, row, {}) == ([], [])
    terminal = row["terminal"]
    for lane in ("lakebase", "competitor"):
        terminal["lanes"][lane]["state"] = "failed"
        assert gcp_backup.judge(harness, recorder, row, {})[0]
        terminal["lanes"][lane]["state"] = "verified"
    if round_id == "survive_connection_spike":
        for clock in terminal["round5_runtime"]["lanes"].values():
            observed = clock["bell_to_10000_observed_ms"]
            for invalid in (None, False, -1, float("inf")):
                clock["bell_to_10000_observed_ms"] = invalid
                assert gcp_backup.judge(harness, recorder, row, {})[0]
            clock["bell_to_10000_observed_ms"] = observed
    del terminal["lanes"]["lakebase"]
    assert gcp_backup.judge(harness, recorder, row, {})[0]


def test_a_changed_deployment_blocks_the_card_before_any_post(monkeypatch, tmp_path):
    install = backup_install(monkeypatch, tmp_path)
    check_app = gcp_backup.app_guard(install.root, install.manifest)
    harness, app = _harness(monkeypatch, tmp_path, lambda: pytest.fail("created a backup"),
                            check_app=check_app)
    install.live["active_deployment"]["deployment_id"] = "replacement"
    assert harness.run() == 1
    assert "deployment changed" in harness.results[0]["detail"]
    assert all(method == "GET" for method, _ in app.calls)
    assert install.reads == [(install.manifest.databricks.profile, "test-app")] * 3


@pytest.mark.parametrize(("harness", "recorder", "row", "expected"), [
    pytest.param(SimpleNamespace(refusal="Google refused the backup: X", arm_sent_at=None,
                                 bell_at=None, isolation_failures=[]),
                 None, _bout(False), ([], ["Google refused the backup: X"]), id="refused"),
    pytest.param(SimpleNamespace(refusal=None, arm_sent_at=NOW, bell_at=NOW,
                                 isolation_failures=[]),
                 _recorder((NOW, "InProgress")), None, (["the bout left no result"], []),
                 id="no-result"),
    pytest.param(SimpleNamespace(refusal=None, arm_sent_at=NOW, bell_at=NOW,
                                 isolation_failures=[]),
                 _recorder((NOW, "InProgress")), _bout(False, detail="arm failed: not READY"),
                 (["the bout failed: arm failed: not READY"], []), id="bout-failed"),
    pytest.param(SimpleNamespace(refusal=None, arm_sent_at=NOW, bell_at=NOW,
                                 isolation_failures=[{"round": "wake_idle_app"}]),
                 _recorder((NOW, "InProgress")), _bout(),
                 (["another round left READY during the bout (1 isolation failures)"], []),
                 id="isolation"),
    pytest.param(SimpleNamespace(refusal=None, arm_sent_at=NOW, bell_at=NOW,
                                 isolation_failures=[]),
                 _recorder((NOW, "Failed"), error_text="9: busy"), _bout(),
                 ([], ["Google accepted the backup, then failed it: 9: busy"]), id="google-failed"),
    pytest.param(SimpleNamespace(refusal=None, arm_sent_at=NOW, bell_at=NOW,
                                 isolation_failures=[]),
                 _recorder((NOW + timedelta(seconds=1), "Succeeded")), _bout(),
                 ([], ["backup ended by the first sample after the bell; overlap is unverified"]),
                 id="missed"),
    pytest.param(SimpleNamespace(refusal=None, arm_sent_at=NOW,
                                 bell_at=NOW + timedelta(seconds=3), isolation_failures=[]),
                 _recorder((NOW, "InProgress"), (NOW + timedelta(seconds=4), "InProgress")),
                 _bout(), ([], []), id="passed"),
    pytest.param(SimpleNamespace(refusal=None, arm_sent_at=NOW,
                                 bell_at=NOW + timedelta(seconds=2), isolation_failures=[]),
                 _recorder((NOW, "InProgress"), (NOW + timedelta(seconds=8), "Succeeded")),
                 _bout(), ([], ["no fresh backup observation after the bell; "
                                "overlap is unverified"]),
                 id="sampling-gap"),
])
def test_a_bout_inside_a_backup_is_judged_as_azure_judges_its_own(
    harness: Any, recorder: Any, row: Any, expected: Any
) -> None:
    report: dict[str, Any] = {}

    assert gcp_backup.judge(harness, recorder, row, report) == expected


class FakeBackup:
    made: list[FakeBackup] = []

    def __init__(self, api: Any, **options: Any) -> None:
        self.options = options
        self.backup_id = options["backup_id"]
        self.recorder: Any = None
        self.deleted = 0
        self.delete_error: BaseException | None = None
        FakeBackup.made.append(self)

    def take(self) -> None:  # the fake harness never calls it
        raise AssertionError("took a backup")

    def delete(self) -> str:
        self.deleted += 1
        if self.delete_error is not None:
            raise self.delete_error
        return "backup deleted"


def _main(monkeypatch, tmp_path: Path, *, run=None, settle=None, delete_error=None,
          refusal=None, passed=True) -> tuple[int, dict[str, Any], list[Any]]:
    """gcp_backup.main over a saved manifest, with the cloud and the harness faked."""

    checkout = tmp_path / "checkout"
    backup_install(monkeypatch, checkout)
    out = tmp_path / "out"
    harnesses: list[Any] = []
    FakeBackup.made = []

    class FakeHarness:
        def __init__(self, evidence: Path, take: Any, *, check_app) -> None:
            import os

            check_app()
            self.competitor = os.environ.get("CHAOS_COMPETITOR")
            self.refusal, self.isolation_failures = refusal, []
            self.arm_sent_at, self.bell_at = NOW, NOW + timedelta(seconds=2)
            self.results: list[dict[str, Any]] = []
            harnesses.append(self)

        def run(self) -> int:
            if run is not None:
                return run()
            backup = FakeBackup.made[-1]
            backup.recorder = SimpleNamespace(
                error=None, operation_at=lambda moment: "InProgress", samples=[],
                stopped=SimpleNamespace(set=lambda: None), join=lambda timeout: None)
            self.results.append(_bout(passed))
            return 0 if passed else 1

    monkeypatch.setattr(gcp_backup, "gcp_client", lambda project: SimpleNamespace())
    monkeypatch.setattr(gcp_backup, "OnDemandBackup", FakeBackup)
    monkeypatch.setattr(gcp_backup, "BackupHarness", FakeHarness)
    monkeypatch.setattr(gcp_backup, "settle_source", settle or (lambda *args, **kwargs: None))
    monkeypatch.setattr(gcp_backup.chaos, "ROUNDS", gcp_backup.chaos.ROUNDS)
    monkeypatch.setattr(gcp_backup.chaos, "SCENARIOS", gcp_backup.chaos.SCENARIOS)
    monkeypatch.setenv("CHAOS_COMPETITOR", "unset-by-the-test")
    monkeypatch.setenv("CHAOS_QUIET", "0")
    if delete_error is not None:
        original = FakeBackup.__init__

        def failing(self, api: Any, **options: Any) -> None:
            original(self, api, **options)
            self.delete_error = delete_error

        monkeypatch.setattr(FakeBackup, "__init__", failing)
    code = gcp_backup.main([str(checkout), "make_schema_change_safely", str(out)])
    report = json.loads((out / "backup.json").read_text(encoding="utf-8"))
    return code, report, harnesses


def test_a_bout_that_passed_inside_the_backup_passes_and_the_backup_is_deleted(
    monkeypatch, tmp_path
) -> None:
    code, report, harnesses = _main(monkeypatch, tmp_path)

    assert code == 0 and report["result"] == "passed"
    assert FakeBackup.made[0].deleted == 1
    assert FakeBackup.made[0].options["cluster"] == "r2-src"
    assert harnesses[0].competitor == "alloydb_postgres"
    assert report["cleanup"] == "backup deleted"


def test_a_refused_backup_is_inconclusive_not_a_failure(monkeypatch, tmp_path) -> None:
    code, report, _ = _main(monkeypatch, tmp_path, refusal="Google refused the backup: X: y")

    assert code == 2 and report["result"] == "Google refused the backup: X: y"
    assert FakeBackup.made[0].deleted == 1


def test_a_failed_bout_fails(monkeypatch, tmp_path) -> None:
    code, report, _ = _main(monkeypatch, tmp_path, passed=False)

    assert code == 1 and report["result"].startswith("the bout failed")


def test_a_harness_that_raises_still_deletes_the_backup(monkeypatch, tmp_path) -> None:
    def explode() -> int:
        raise RuntimeError("initial live ring was not fully ready; yielding")

    code, report, _ = _main(monkeypatch, tmp_path, run=explode)

    assert code == 1 and report["result"].startswith("RuntimeError: initial live ring")
    assert FakeBackup.made[0].deleted == 1


def test_a_defect_in_the_bout_fails_the_step_rather_than_reading_inconclusive(
    monkeypatch, tmp_path
) -> None:
    # A KeyError is a LookupError too; only Google's refusal and an unsettled source are findings.
    def broken() -> int:
        raise KeyError("rounds")

    code, report, _ = _main(monkeypatch, tmp_path, run=broken)

    assert code == 1 and report["result"].startswith("KeyError")


def test_a_backup_that_cannot_be_deleted_fails_the_step(monkeypatch, tmp_path) -> None:
    code, report, _ = _main(monkeypatch, tmp_path,
                            delete_error=SystemExit("the backup still reads present; delete it by "
                                                    "hand"))

    assert code == 1 and "cleanup: the backup still reads present" in report["result"]


def test_a_source_that_never_settles_is_inconclusive_and_runs_no_bout(
    monkeypatch, tmp_path
) -> None:
    def busy(*_args: Any, **_kwargs: Any) -> None:
        raise gcp_backup.SourceUnsettled("the source never read READY at rest (it read READY "
                                         "with an update in flight)")

    code, report, harnesses = _main(monkeypatch, tmp_path, settle=busy)

    assert code == 2 and report["result"].startswith("the source never read READY")
    assert harnesses == []
    assert FakeBackup.made[0].deleted == 1


def test_the_source_settles_once_ready_with_nothing_in_flight() -> None:
    answers = iter([{"state": "MAINTENANCE"}, {"state": "READY", "reconciling": True},
                    {"state": "READY", "reconciling": False}])
    api = SimpleNamespace(get_cluster=lambda region, cluster: next(answers))
    slept: list[float] = []

    gcp_backup.settle_source(api, "us-west1", "r2-src", sleep=slept.append, clock=lambda: 0.0)

    assert slept == [gcp_backup.POLL_SECONDS, gcp_backup.POLL_SECONDS]


def test_a_source_still_busy_at_the_bound_is_named() -> None:
    api = SimpleNamespace(get_cluster=lambda region, cluster: {"state": "READY",
                                                                "reconciling": True})
    ticks = iter([0.0, 700.0])

    with pytest.raises(LookupError, match="with an update in flight"):
        gcp_backup.settle_source(api, "us-west1", "r2-src", sleep=lambda _s: None,
                                 clock=lambda: next(ticks))


def test_each_round_backs_up_its_own_source() -> None:
    clusters = {key: cluster(f"{key}-src", int(key[1:])) for key in ("r2", "r3")}
    plain = gcp_manifest(gcp=gcp_section(clusters=clusters))
    assert gcp_backup.source_cluster(plain, "make_schema_change_safely") == "r2-src"
    assert gcp_backup.source_cluster(plain, "recover_deleted_order") == "r3-src"
    with pytest.raises(SystemExit, match="no r5 cluster"):
        gcp_backup.source_cluster(plain, "survive_connection_spike")
    sealed = gcp_manifest(round5_gcp=round5(cluster="r5-pool-src"))
    assert gcp_backup.source_cluster(sealed, "survive_connection_spike") == "r5-pool-src"


def test_the_backup_carries_the_runs_labels_so_all_gone_finds_it() -> None:
    labeled = gcp_manifest(gcp=gcp_section(policy_labels={"cost-center": "demo"}))

    labels = gcp_backup.backup_labels(labeled)

    assert labels["anti-demo-run-id"] == RUN
    assert labels["managed-by"] == "release-bar"
    assert labels["cost-center"] == "demo"
    assert labels["owner"] == "operator_at_example_com"
    identifier = gcp_backup.backup_id("r3", datetime(2026, 1, 1, tzinfo=UTC))
    assert identifier == "release-bar-r3-20260101t000000"
    assert re.fullmatch(r"[a-z]([a-z0-9-]{0,61}[a-z0-9])?", identifier)


# --- gcp_gone.py -----------------------------------------------------------------------------


#: What Terraform's state named before the destroy, kept by the destroy as its backup.
STATE_BEFORE_DESTROY = {"resources": [
    {"mode": "managed", "type": "google_compute_firewall", "name": "internal",
     "instances": [{"attributes": {"name": "anti-demo-test-internal"}}]},
    {"mode": "managed", "type": "google_compute_router", "name": "installation",
     "instances": [{"attributes": {
         "name": "anti-demo-test-router",
         "region": "https://www.googleapis.com/compute/v1/projects/example-project/regions/"
                   "us-west1"}}]},
    {"mode": "managed", "type": "google_compute_global_address", "name": "psa",
     "instances": [{"attributes": {"name": "anti-demo-test-psa"}}]},
    {"mode": "managed", "type": "google_project_iam_custom_role", "name": "address_labels",
     "instances": [{"attributes": {
         "role_id": "anti_demo_test_address_labels",
         "name": "projects/example-project/roles/anti_demo_test_address_labels"}}]},
]}
ACCOUNTS = "example-project.iam.gserviceaccount.com"


def _removed(tmp_path: Path, *, backup: str | None = None, record: dict[str, Any] | None = None,
             stamp: str = "20260101-000000") -> Path:
    """A checkout whose installation `gcp-cleanup` has removed and archived."""

    root = _install(tmp_path, gcp_manifest(), generation=f".anti-demo-gcp.removed-{stamp}")
    (root / "terraform.tfstate").write_text(json.dumps({"resources": []}), encoding="utf-8")
    (root / "terraform.tfstate.backup").write_text(
        backup if backup is not None else json.dumps(STATE_BEFORE_DESTROY), encoding="utf-8")
    (root / "app.json").write_text(json.dumps(record or {
        "name": "lakebase-anti-demo-rc", "created": True, "client_id": "client-one"}),
        encoding="utf-8")
    return root


def _plan(tmp_path: Path, **overrides: Any) -> Any:
    root = _removed(tmp_path)
    manifest = gcp_manifest()
    manifest.databricks.user = "demo@example.com"
    return gone.plan_from_manifest(manifest, root, **overrides)


def test_the_plan_takes_its_names_from_the_manifest_the_states_and_the_apps_record(
    tmp_path: Path,
) -> None:
    plan = _plan(tmp_path)

    assert (plan.run_id, plan.project, plan.profile) == (RUN, "example-project",
                                                         "anti-demo-gcp-test")
    assert plan.sources == ("manifest", "terraform.tfstate", "terraform.tfstate.backup",
                            "app.json")
    assert {(item.kind, item.name) for item in plan.scope.named} >= {
        ("network", "anti-demo-test-net"), ("subnetwork", "anti-demo-test-subnet"),
        ("bucket", "example-anti-demo-bucket"), ("firewall", "anti-demo-test-internal"),
        ("router", "anti-demo-test-router"), ("global_address", "anti-demo-test-psa")}
    assert plan.roles == ("anti_demo_test_address_labels", "anti_demo_test_secret_labels")
    assert plan.names.app == "lakebase-anti-demo-rc"
    assert plan.names.app_client_id == "client-one"
    assert plan.names.app_source == "/Workspace/Users/demo@example.com/lakebase-anti-demo-rc"
    assert plan.names.secret_scope == f"lakebase-anti-demo-rc-{RUN}"
    assert plan.names.projects is not None and len(plan.names.projects) == 7
    assert "install-r1" in plan.names.projects and "install-coordination" in plan.names.projects
    assert plan.names.catalog == "anti_demo_gcp_20261109_test"
    assert plan.problems == ()
    # The clusters a backup of the run's can name are the uninstall's own, copies included.
    assert plan.clusters == run_clusters(gcp_manifest())
    assert {"r2-src", "r3-src", R2_COPY} <= plan.clusters


def test_given_values_win_over_the_manifests(tmp_path: Path) -> None:
    plan = _plan(tmp_path, app="lakebase-anti-demo-other", profile="another-profile",
                 region="us-east4")

    assert plan.names.app == "lakebase-anti-demo-other"
    # The record names another App, so its service principal says nothing about this one.
    assert plan.names.app_client_id is None
    assert plan.profile == "another-profile" and plan.scope.region == "us-east4"
    assert plan.problems  # a census of a different target can't clear the recorded generation


def test_a_state_that_cannot_be_read_is_unknown_never_gone(tmp_path: Path) -> None:
    root = _removed(tmp_path, backup="{ not json")
    plan = gone.plan_from_manifest(gcp_manifest(), root)

    assert plan.problems == ("the names in terraform.tfstate.backup (JSONDecodeError)",)
    assert plan.roles == ("anti_demo_test_address_labels", "anti_demo_test_secret_labels")


def _all_gone() -> list[tuple[str, str, Any]]:
    return [
        ("GET", "/locations/us-west1/clusters", ok({"clusters": []})),
        ("GET", "/locations/us-west1/backups", ok({"backups": []})),
        ("GET", "/locations/us-west1/batches?", ok({})),
        ("GET", ":searchAllResources", ok({"results": []})),
        ("GET", "/global/addresses?filter", ok({"items": []})),
        ("GET", "/global/networks/anti-demo-test-net", GONE),
        ("GET", "/subnetworks/anti-demo-test-subnet", GONE),
        ("GET", "/b/example-anti-demo-bucket", GONE),
        ("GET", "/serviceAccounts/anti-demo-runner@", GONE),
        ("GET", "/serviceAccounts/anti-demo-spark@", GONE),
        ("GET", "/secrets/r2-src-admin-password", GONE),
        ("GET", "/secrets/r3-src-admin-password", GONE),
        # Also used with custom prefixes in test_gcp_teardown_safety. The exact paths
        # for a default install are asserted below, not just the common suffix.
        *(("GET", f"-r5-runner-{number}{suffix}", GONE)
          for number in (0, 1) for suffix in ("-pull", "-control", "", "")),
        ("GET", "/global/firewalls/anti-demo-test-internal", GONE),
        ("GET", "/routers/anti-demo-test-router", GONE),
        ("GET", "/global/addresses/anti-demo-test-psa", GONE),
        ("POST", ":getIamPolicy", ok({"bindings": []})),
        ("GET", "/roles/anti_demo_test_address_labels", GONE),
        ("GET", "/roles/anti_demo_test_secret_labels", GONE),
    ]


def _cli(answers: dict[str, tuple[int, str, str]] | None = None):
    """A fake `databricks` CLI: the first matching answer, else an empty job list or an absent
    resource. Records every command."""

    commands: list[list[str]] = []

    def run(command: list[str], **_kwargs: Any) -> subprocess.CompletedProcess[str]:
        commands.append(command)
        asked = " ".join(command)
        for fragment, (code, out, err) in (answers or {}).items():
            if fragment in asked:
                return subprocess.CompletedProcess(command, code, out, err)
        if command[1:3] == ["apps", "get"]:
            return subprocess.CompletedProcess(
                command, 1, "", f"Error: App with name {command[3]} does not exist or is deleted.")
        if "/api/2.1/jobs/list?name=" in asked:
            return subprocess.CompletedProcess(command, 0, '{"jobs": []}', "")
        return subprocess.CompletedProcess(command, 1, "", "Error: RESOURCE_DOES_NOT_EXIST: no")

    return run, commands


def _replace(script: list[tuple[str, str, Any]], fragment: str, answer: Any) -> list[Any]:
    return [(method, piece, answer if piece == fragment else old)
            for method, piece, old in script]


def test_an_installation_that_is_all_gone_says_exactly_that(tmp_path: Path) -> None:
    from test_gcp_uninstall import TERRAFORM_CLUSTERS

    api, transport, _ = client(_all_gone())
    run, commands = _cli()

    census = gone.count(api, _plan(tmp_path), run=run)
    code, lines = gone.report(census)

    assert (code, lines[-1]) == (0, "ALL GONE")
    assert not transport.script  # every Google read was made, and no other
    assert {method for method, _url, _body in transport.calls} == {"GET", "POST"}
    urls = [url for _method, url, _body in transport.calls]
    for number in (0, 1):
        runner = f"{TERRAFORM_CLUSTERS['r5']}-runner-{number}"
        for path in (f"/topics/{runner}", f"/subscriptions/{runner}-pull",
                     f"/secrets/{runner}-control", f"/zones/us-west1-b/instances/{runner}"):
            assert sum(url.endswith(path) for url in urls) == 1
    asked = [" ".join(command) for command in commands]
    assert any("apps get lakebase-anti-demo-rc -p anti-demo-gcp-test" in item for item in asked)
    assert any("workspace get-status /Workspace/Users/demo@example.com/lakebase-anti-demo-rc"
               in item for item in asked)
    assert sum("postgres get-project projects/" in item for item in asked) == 7
    assert any(f"secrets list-secrets lakebase-anti-demo-rc-{RUN}" in item for item in asked)
    assert any("/unity-catalog/credentials/anti_demo_gcp_20261109_test_app" in item
               for item in asked)


def test_what_is_left_is_counted_once_each_by_kind_and_named(tmp_path: Path) -> None:
    assets = "//compute.googleapis.com/projects/example-project"
    backups = "projects/example-project/locations/us-west1/backups"
    script = _all_gone()
    script = _replace(script, "/locations/us-west1/clusters", ok({"clusters": [
        {"name": f"projects/example-project/locations/us-west1/clusters/{R2_COPY}",
         "state": "READY", "labels": {}}]}))
    script = _replace(script, "/locations/us-west1/backups", ok({"backups": [
        {"name": f"{backups}/automated-1", "type": "AUTOMATED", "state": "READY",
         "labels": {"anti-demo-run-id": RUN, "managed-by": "terraform"}},
        {"name": f"{backups}/theirs", "type": "ON_DEMAND", "labels": {"anti-demo-run-id": "other"}},
    ]}))
    script = _replace(script, ":searchAllResources", ok({"results": [
        {"name": f"{assets}/zones/us-west1-b/instances/r5-runner-0",
         "assetType": "compute.googleapis.com/Instance", "state": "RUNNING",
         "labels": {"anti-demo-run-id": RUN}},
        {"name": "//storage.googleapis.com/example-anti-demo-bucket",
         "assetType": "storage.googleapis.com/Bucket", "labels": {"anti-demo-run-id": RUN}},
        {"name": f"//alloydb.googleapis.com/{backups}/automated-1",
         "assetType": "alloydb.googleapis.com/Backup", "labels": {"anti-demo-run-id": RUN}},
    ]}))
    script = _replace(script, "/global/networks/anti-demo-test-net",
                      ok({"name": "anti-demo-test-net"}))
    script = _replace(script, "/b/example-anti-demo-bucket",
                      ok({"name": "example-anti-demo-bucket"}))
    script = _replace(script, ":getIamPolicy", ok({"bindings": [
        {"role": "roles/alloydb.client", "members": [f"serviceAccount:anti-demo-app@{ACCOUNTS}"]},
        {"role": "roles/viewer", "members": ["user:someone@example.com"]}]}))
    # A deleted custom role reads `deleted` until Google purges it, and grants nothing.
    script = _replace(script, "/roles/anti_demo_test_address_labels",
                      ok({"name": "projects/example-project/roles/anti_demo_test_address_labels",
                          "deleted": True}))
    script.append(("GET", "servicenetworking.googleapis.com/connections",
                   ok({"connections": [{"peering": "servicenetworking-googleapis-com"}]})))
    # What the search lists is read again by its full name: the runner, and the bucket, which its
    # sealed name reads a second time. The backup the backup list counted is not asked again.
    script += [("GET", "/zones/us-west1-b/instances/r5-runner-0",
                ok({"name": "r5-runner-0", "status": "RUNNING",
                    "labels": {"anti-demo-run-id": RUN}})),
               ("GET", "/b/example-anti-demo-bucket", ok({"name": "example-anti-demo-bucket"}))]
    api, transport, _ = client(script)
    run, _ = _cli()

    code, lines = gone.report(gone.count(api, _plan(tmp_path), run=run))

    assert not transport.script
    assert not any(url.endswith("/backups/automated-1") for _method, url, _body in transport.calls)
    assert code == 1 and lines[-1] == "LEFT: 7 resources"
    for kind, number in (("alloydb_clusters", 1), ("alloydb_backups", 1), ("vms", 1),
                         ("buckets", 1), ("networks", 1), ("service_networking_peerings", 1),
                         ("iam_bindings", 1), ("custom_roles", 0), ("subnetworks", 0)):
        assert f"  {kind}: {number}" in lines
    assert "LEFT  alloydb_backups automated-1 (AUTOMATED READY)" in lines
    assert f"LEFT  alloydb_clusters {R2_COPY} (READY)" in lines


def test_a_read_that_fails_is_unknown_never_gone(tmp_path: Path) -> None:
    script = _replace(_all_gone(), ":searchAllResources",
                      error(403, "PERMISSION_DENIED", "cloudasset.assets.searchAllResources"))
    api, _, _ = client(script)
    run, _ = _cli({"catalogs/": (1, "", "Error: PERMISSION_DENIED: not allowed")})

    code, lines = gone.report(gone.count(api, _plan(tmp_path), run=run))

    assert code == 2
    assert lines[-1] == "LEFT: 0 resources"
    assert "UNKNOWN Cloud Asset's search by the run's label (PERMISSION_DENIED)" in lines
    assert any(line.startswith("UNKNOWN uc_catalogs anti_demo_gcp_20261109_test (Error: "
                               "PERMISSION_DENIED") for line in lines)


RUNNER_ASSET = ("//compute.googleapis.com/projects/example-project/zones/us-west1-b/instances/"
                "r5-runner-0")


def _searched(*results: dict[str, Any]) -> list[tuple[str, str, Any]]:
    """`_all_gone()`, but for what Cloud Asset's search still lists."""

    return _replace(_all_gone(), ":searchAllResources", ok({"results": list(results)}))


def test_what_only_the_search_still_lists_counts_only_if_a_direct_read_finds_it(
    tmp_path: Path,
) -> None:
    # Cloud Asset's index lags a delete by minutes, so each answer is read by its full name, as
    # the uninstall's own ALL GONE reads it (`gcp_uninstall.still_standing`).
    script = _searched(
        {"name": RUNNER_ASSET, "assetType": "compute.googleapis.com/Instance", "state": "RUNNING",
         "labels": {"anti-demo-run-id": RUN}},
        {"name": "//pubsub.googleapis.com/projects/example-project/topics/r5-control",
         "assetType": "pubsub.googleapis.com/Topic", "labels": {"anti-demo-run-id": RUN}})
    script += [("GET", "/zones/us-west1-b/instances/r5-runner-0", GONE),
               ("GET", "/topics/r5-control", GONE)]
    api, transport, _ = client(script)
    run, _ = _cli()

    code, lines = gone.report(gone.count(api, _plan(tmp_path), run=run))

    assert (code, lines[-1]) == (0, "ALL GONE")
    assert not transport.script  # each answer was read directly, once
    assert "  vms: 0" in lines and "  topics: 0" in lines


def test_a_direct_read_that_fails_keeps_its_resource_counted_and_the_check_unknown(
    tmp_path: Path,
) -> None:
    script = _searched({"name": RUNNER_ASSET, "assetType": "compute.googleapis.com/Instance",
                        "state": "RUNNING", "labels": {"anti-demo-run-id": RUN}})
    script.append(("GET", "/zones/us-west1-b/instances/r5-runner-0",
                   error(403, "PERMISSION_DENIED", "compute.instances.get denied")))
    api, _, _ = client(script)
    run, _ = _cli()

    code, lines = gone.report(gone.count(api, _plan(tmp_path), run=run))

    assert code == 2 and lines[-1] == "LEFT: 1 resources"
    assert "LEFT  vms r5-runner-0 (RUNNING)" in lines
    assert "UNKNOWN the direct read of vms r5-runner-0 (PERMISSION_DENIED)" in lines


@pytest.mark.parametrize(("collection", "suffix"), [("topics", ""), ("subscriptions", "-pull")])
def test_unlabeled_first_apply_controls_and_a_backup_only_nat_address_block_the_bar(
    tmp_path, collection, suffix,
):
    from test_gcp_uninstall import TERRAFORM_CLUSTERS

    address = "anti-demo-test-nat-4"
    backup = {"resources": [*STATE_BEFORE_DESTROY["resources"], {
        "mode": "managed", "type": "google_compute_address", "name": "nat_extra",
        "instances": [{"index_key": 2, "attributes": {"name": address, "region": "us-west1"}}],
    }]}
    root = _removed(tmp_path, backup=json.dumps(backup))
    plan = gone.plan_from_manifest(gcp_manifest(), root)
    name = f"{TERRAFORM_CLUSTERS['r5']}-runner-1{suffix}"
    path = f"projects/example-project/{collection}/{name}"
    script = _all_gone()
    script.remove(("GET", f"-r5-runner-1{suffix}", GONE))
    api, transport, _ = client([
        ("GET", path, ok({"name": path})),
        ("GET", f"/regions/us-west1/addresses/{address}", ok({"name": address})),
        *script,
    ])
    census = gone.count(api, plan, run=_cli()[0])
    assert not census.unknown and not transport.script
    assert set(census.left) == {(collection, name), ("addresses", address)}
    assert gone.report(census)[0] == 1


@pytest.mark.parametrize(("live", "code"), [
    ({"labels": {"anti-demo-run-id": "new-run"}}, 0),
    ({"labels": {"anti-demo-run-id": RUN}}, 1),
    ({"labels": {"anti-demo-run-id": RUN, "managed-by": "other"}}, 2),
    ({"labels": {"anti-demo-run-id": RUN, "owner": "someone_else"}}, 2),
    ({"name": "projects/other-project/zones/us-west1-b/instances/r5-runner-0",
      "labels": {"anti-demo-run-id": "other-run"}}, 2),
    ({"labels": {}}, 2), ({"labels": []}, 2), ({"name": "wrong"}, 2),
])
def test_a_search_hit_needs_current_ownership_evidence(tmp_path, live, code):
    script = _searched({"name": RUNNER_ASSET, "assetType": "compute.googleapis.com/Instance",
                        "labels": {"anti-demo-run-id": RUN}})
    script.append(("GET", "/instances/r5-runner-0", ok({"name": "r5-runner-0", **live})))
    api, transport, _ = client(script)
    census = gone.count(api, _plan(tmp_path), run=_cli()[0])
    assert gone.report(census)[0] == code and not transport.script
    if code == 0:
        assert census.gone  # the replacement is not the old index entry
    assert all(method == "GET" or url.endswith(":getIamPolicy")
               for method, url, _ in transport.calls)


def test_same_short_name_in_two_zones_is_confirmed_before_deduplication(tmp_path):
    other = RUNNER_ASSET.replace("us-west1-b", "us-east4-a")
    labels = {"anti-demo-run-id": RUN}
    script = _searched(*({"name": name, "assetType": "compute.googleapis.com/Instance",
                          "labels": labels} for name in (other, RUNNER_ASSET, RUNNER_ASSET)))
    api, transport, _ = client([
        *script, ("GET", "/zones/us-east4-a/instances/r5-runner-0", GONE),
        ("GET", "/zones/us-west1-b/instances/r5-runner-0",
         ok({"name": "r5-runner-0", "labels": labels})),
    ])
    census = gone.count(api, _plan(tmp_path), run=_cli()[0])
    assert not census.unknown and not transport.script
    assert set(census.left) == {("vms", "r5-runner-0")}


@pytest.mark.parametrize("matching", [True, False])
def test_a_numeric_project_in_an_index_hit_must_resolve_to_this_project(tmp_path, matching):
    name = "projects/123456789012/secrets/old-control"
    labels = {"anti-demo-run-id": RUN}
    script = _searched({"name": f"//secretmanager.googleapis.com/{name}",
                        "assetType": "secretmanager.googleapis.com/Secret", "labels": labels})
    script.append(("GET", "cloudresourcemanager.googleapis.com/v1/projects/example-project",
                   ok({"projectNumber": "123456789012" if matching else "999"})))
    if matching:
        script.append(("GET", name, ok({"name": name, "labels": labels})))
    api, transport, _ = client(script)
    census = gone.count(api, _plan(tmp_path), run=_cli()[0])
    assert gone.report(census)[0] == (1 if matching else 2)
    assert not transport.script
    assert any(url.endswith(name) for _, url, _ in transport.calls) is matching


def test_a_numeric_project_in_valid_secret_state_is_not_a_different_project(tmp_path):
    name = "anti-demo-test-alloydb-password"
    path = f"projects/123456789012/secrets/{name}"
    backup = {"resources": [*STATE_BEFORE_DESTROY["resources"], {
        "mode": "managed", "type": "google_secret_manager_secret", "name": "alloydb_password",
        "instances": [{"attributes": {"secret_id": name, "name": path, "id": path,
                                      "project": "example-project"}}],
    }]}
    root = _removed(tmp_path, backup=json.dumps(backup))
    plan = gone.plan_from_manifest(gcp_manifest(), root, project_number=lambda: "123456789012")
    assert not plan.problems
    api, transport, _ = client([
        *_all_gone(), ("GET", f"/secrets/{name}", ok({"name": path})),
        ("GET", "cloudresourcemanager.googleapis.com/v1/projects/example-project",
         ok({"projectNumber": "123456789012"})),
    ])
    census = gone.count(api, plan, run=_cli()[0])
    assert not census.unknown and not transport.script
    assert set(census.left) == {("secrets", name)}


@pytest.mark.parametrize("different", [None, "state", "backup"])
def test_both_states_and_live_backup_aliases_use_one_verified_project_number(
    tmp_path, monkeypatch, capsys, different,
):
    number = "123456789012"
    other = "111122223333"
    current = other if different == "state" else number
    old = other if different == "backup" else number
    bucket = "example-anti-demo-bucket"
    state = {"version": 4, "resources": [{
        "mode": "managed", "type": "google_storage_bucket", "name": "installation",
        "instances": [{"attributes": {
            "name": bucket, "id": bucket, "location": "US-WEST1",
            "project": "example-project", "project_number": int(current),
        }}],
    }]}
    backup = json.dumps(STATE_BEFORE_DESTROY).replace(
        "projects/example-project/", f"projects/{old}/")
    root = _removed(tmp_path, backup=backup)
    (root / "terraform.tfstate").write_text(json.dumps(state))
    listing = _alloydb_backup("old-continuous", "r2-src", kind="CONTINUOUS")
    for key in ("name", "clusterName"):
        listing[key] = listing[key].replace("example-project", number)
    script = _replace(_all_gone(), "/locations/us-west1/backups", ok({"backups": [listing]}))
    role = "anti_demo_test_secret_labels"
    script = _replace(script, f"/roles/{role}",
                      ok({"name": f"projects/{number}/roles/{role}", "deleted": True}))
    api, transport, _ = client([
        ("GET", "cloudresourcemanager.googleapis.com/v1/projects/example-project",
         ok({"projectId": "example-project", "projectNumber": number})),
        *(script if not different else []),
    ])
    run, commands = _cli()
    count = gone.count
    monkeypatch.setattr(sys, "path", sys.path.copy())
    monkeypatch.setattr(gone, "gcp_client", lambda _project: api)
    monkeypatch.setattr(gone, "count", lambda api, plan: count(api, plan, run=run))
    code = gone.main([str(root), "--wait", "0"])
    out = capsys.readouterr().out
    assert "ALL GONE" not in out
    if different:
        assert code == 2 and "UNKNOWN the names in terraform.tfstate" in out
        assert not commands and len(transport.calls) == 1
    else:
        assert code == 1 and "LEFT  alloydb_backups old-continuous" in out
    assert not transport.script
    assert sum(url.endswith("/projects/example-project") for _, url, _ in transport.calls) == 1


def test_two_valid_terraform_states_must_still_have_the_same_lineage(tmp_path):
    root = _removed(tmp_path, backup=json.dumps({**STATE_BEFORE_DESTROY, "lineage": "original"}))
    state = root / "terraform.tfstate"
    state.write_text('{"lineage":"original","resources":[]}')
    assert not gone.plan_from_manifest(gcp_manifest(), root).problems
    state.write_text('{"lineage":"different","resources":[]}')
    plan = gone.plan_from_manifest(gcp_manifest(), root)
    assert any("terraform.tfstate.backup" in problem for problem in plan.problems)


@pytest.mark.parametrize(("key", "body", "refusal"), [
    ("/locations/us-west1/clusters", {"clusters": [None]}, "INCOMPLETE_LIST"),
    ("/locations/us-west1/backups", {"backups": [], "unreachable": ["us-west1"]},
     "INCOMPLETE_LIST"),
    (":searchAllResources", {"error": {"status": "PERMISSION_DENIED"}}, "PERMISSION_DENIED"),
    ("/global/addresses?filter", {"items": {}}, "INCOMPLETE_LIST"),
    ("/locations/us-west1/batches?", {"batches": [{"name": "adr4-proof"}]},
     "UNKNOWN_BATCH_STATE"),
    ("/locations/us-west1/batches?", {"batches": [{"name": "adr4-proof", "state": "UNKNOWN"}]},
     "UNKNOWN_BATCH_STATE"),
])
def test_incomplete_google_evidence_is_unknown_in_the_independent_census(
    tmp_path, key, body, refusal,
):
    api, transport, _ = client(_replace(_all_gone(), key, ok(body)))
    census = gone.count(api, _plan(tmp_path), run=_cli()[0])
    code, lines = gone.report(census)
    assert code == 2 and lines[-1] != "ALL GONE" and not transport.script
    assert len(census.unknown) == 1 and refusal in census.unknown[0]


@pytest.mark.parametrize("state", ["FAILED", "SUCCEEDED", "CANCELLED", "PENDING", "RUNNING"])
def test_unsealed_proof_batches_count_even_when_the_search_index_is_empty(tmp_path, state):
    plan = _plan(tmp_path)
    assert not plan.scope.lanes
    batch = {"name": "projects/example-project/locations/us-west1/batches/adr4-proof",
             "state": state, "labels": {"anti-demo-run-id": RUN, "anti-demo-round": "r4"}}
    script = _replace(_all_gone(), "/locations/us-west1/batches?", ok({"batches": [batch]}))
    api, transport, _ = client(script)
    census = gone.count(api, plan, run=_cli()[0])
    assert gone.report(census)[0] == 1 and set(census.left) == {("spark_batches", "adr4-proof")}
    assert not transport.script
    assert any(f"filter=labels.anti-demo-run-id+%3D+{RUN}" in url for _, url, _ in transport.calls)


def test_a_wrong_role_tombstone_or_backup_owner_cannot_clear_the_run(tmp_path):
    backup = _alloydb_backup("automated", "r2-src", run=RUN)
    backup["labels"]["owner"] = "other"
    script = _replace(_all_gone(), "/locations/us-west1/backups", ok({"backups": [backup]}))
    script = _replace(script, "/roles/anti_demo_test_secret_labels",
                      ok({"name": "projects/example-project/roles/different", "deleted": True}))
    api, transport, _ = client(script)
    census = gone.count(api, _plan(tmp_path), run=_cli()[0])
    assert gone.report(census)[0] == 2 and not transport.script
    assert any("backup list" in line for line in census.unknown)
    assert any("custom role anti_demo_test_secret_labels" in line for line in census.unknown)


def test_a_conflicting_filtered_range_is_unverified_not_gone(tmp_path):
    address = {"name": "remaining-psa",
               "labels": {"anti-demo-run-id": RUN, "managed-by": "other"}}
    script = _replace(_all_gone(), "/global/addresses?filter", ok({"items": [address]}))
    api, _, _ = client(script)
    census = gone.count(api, _plan(tmp_path), run=_cli()[0])
    assert gone.report(census)[0] == 2
    assert any("global addresses (OWNERSHIP_CONFLICT)" in line for line in census.unknown)


@pytest.mark.parametrize("policy", [{"error": "refused"}, {"bindings": {}}, {"bindings": [{}]}])
def test_unreadable_project_bindings_are_not_an_empty_policy(tmp_path, policy):
    api, _, _ = client(_replace(_all_gone(), ":getIamPolicy", ok(policy)))
    census = gone.count(api, _plan(tmp_path), run=_cli()[0])
    assert gone.report(census)[0] == 2
    assert any("IAM policy (INVALID_POLICY)" in line for line in census.unknown)


def _alloydb_backup(name: str, cluster: str, *, kind: str = "AUTOMATED",
                    run: str | None = None) -> dict[str, Any]:
    """One entry of AlloyDB's backup list: a continuous backup carries no labels at all."""

    location = "projects/example-project/locations/us-west1"
    return {"name": f"{location}/backups/{name}", "clusterName": f"{location}/clusters/{cluster}",
            "type": kind, "state": "READY",
            **({"labels": {"anti-demo-run-id": run, "managed-by": "terraform"}} if run else {})}


def _backups_left(tmp_path: Path, *backups: dict[str, Any]) -> tuple[int, list[str]]:
    """gcp_gone over an installation of which nothing is left but AlloyDB's `backups`."""

    api, _, _ = client(_replace(_all_gone(), "/locations/us-west1/backups",
                                ok({"backups": list(backups)})))
    run, _ = _cli()
    return gone.report(gone.count(api, _plan(tmp_path), run=run))


def test_a_backup_carrying_the_runs_label_left_is_counted(tmp_path: Path) -> None:
    # Found by its label whatever cluster it was taken of: r4-src is no cluster the manifest seals.
    code, lines = _backups_left(tmp_path, _alloydb_backup("automated-bkp-r4", "r4-src", run=RUN))

    assert code == 1 and lines[-1] == "LEFT: 1 resources"
    assert "LEFT  alloydb_backups automated-bkp-r4 (AUTOMATED READY)" in lines


def test_an_unlabeled_backup_of_one_of_the_runs_clusters_left_is_counted(tmp_path: Path) -> None:
    # AlloyDB's own continuous backups carry no label, and a copy left standing takes them too.
    code, lines = _backups_left(
        tmp_path,
        _alloydb_backup("contin-bkp-r2", "r2-src", kind="CONTINUOUS"),
        _alloydb_backup("contin-bkp-copy", R2_COPY, kind="CONTINUOUS"))

    assert code == 1 and lines[-1] == "LEFT: 2 resources"
    assert "LEFT  alloydb_backups contin-bkp-r2 (CONTINUOUS READY, of r2-src)" in lines
    assert f"LEFT  alloydb_backups contin-bkp-copy (CONTINUOUS READY, of {R2_COPY})" in lines


def test_another_installations_backups_are_not_counted(tmp_path: Path) -> None:
    # Another run's, by its label, and a stranger's, by its cluster: neither is this run's.
    code, lines = _backups_left(
        tmp_path,
        _alloydb_backup("automated-bkp-theirs", "theirs-r2", run="gcp-other-run"),
        _alloydb_backup("contin-bkp-stranger", "someone-elses", kind="CONTINUOUS"))

    assert (code, lines[-1]) == (0, "ALL GONE")
    assert "  alloydb_backups: 0" in lines


def test_an_app_of_that_name_made_by_another_installation_is_not_counted(tmp_path: Path) -> None:
    api, _, _ = client(_all_gone())
    theirs = json.dumps({"name": "lakebase-anti-demo-rc", "service_principal_client_id": "other"})
    run, _ = _cli({"apps get": (0, theirs, "")})

    census = gone.count(api, _plan(tmp_path), run=run)

    assert census.gone and census.notes
    code, lines = gone.report(census)
    assert code == 0 and lines[-1] == "ALL GONE"
    assert any(line.startswith("NOTE  a Databricks App named lakebase-anti-demo-rc stands")
               for line in lines)


def test_this_installations_app_still_standing_is_left(tmp_path: Path) -> None:
    api, _, _ = client(_all_gone())
    ours = json.dumps({"name": "lakebase-anti-demo-rc",
                       "service_principal_client_id": "client-one"})
    run, _ = _cli({"apps get": (0, ours, "")})

    code, lines = gone.report(gone.count(api, _plan(tmp_path), run=run))

    assert code == 1 and "LEFT  databricks_app lakebase-anti-demo-rc (present)" in lines


@pytest.mark.parametrize(("answer", "code"), [
    ((0, '{"path":"/Users/demo@example.com/lakebase-anti-demo-rc",'
         '"object_type":"DIRECTORY"}', ""), 1),
    ((1, "", "Error: Path (/Users/demo@example.com/lakebase-anti-demo-rc) doesn't exist."), 0),
    ((1, "", "Error: Path (/Users/example@example.com/wrong) doesn't exist."), 2),
    ((1, "", "Error: RESOURCE_DOES_NOT_EXIST or not authorized"), 2),
    ((1, "", "Error: profile not found"), 2),
    ((0, "not JSON", ""), 2), ((0, '{"path":"/Users/example/wrong"}', ""), 2),
])
def test_a_missing_app_does_not_clear_its_workspace_source(tmp_path, answer, code):
    run, commands = _cli({"workspace get-status": answer})
    api, _, _ = client(_all_gone())
    plan = _plan(tmp_path)
    census = gone.count(api, plan, run=run)
    assert gone.report(census)[0] == code
    if code == 1:
        assert set(census.left) == {("databricks_app_source", plan.names.app_source)}
    assert [command[1:4] for command in commands if command[1] == "workspace"] == [
        ["workspace", "get-status", plan.names.app_source]]
    assert not any("delete" in command for command in commands)


def test_a_deployable_app_without_a_source_principal_is_unverified(tmp_path):
    from test_gcp_uninstall import sealed_rounds_manifest

    root = _removed(tmp_path, record={"name": "demo", "created": True, "client_id": "app-client"})
    manifest = sealed_rounds_manifest()
    manifest.databricks.user = ""
    plan = gone.plan_from_manifest(manifest, root)
    assert not plan.names.app_source and any("workspace user" in s for s in plan.problems)
    api, _, _ = client(_all_gone())
    assert gone.report(gone.count(api, plan, run=_cli()[0]))[0] == 2


@pytest.mark.parametrize("answer", [
    (0, "{}", ""), (0, "null", ""), (0, "[]", ""), (0, "not-json", ""),
    (0, '{"service_principal_client_id":42}', ""),
    (0, '{"name":"another-app","service_principal_client_id":"another"}', ""),
    (1, "", "App with name another-app does not exist or is deleted."),
    (1, "", "App does not exist or you do not have permission."),
    (1, "", "Error: profile not found"),
])
def test_an_unverified_app_is_never_excluded_as_someone_elses(tmp_path, answer):
    run, _ = _cli({"apps get": answer})
    census = gone.Census()
    gone.databricks_census(_plan(tmp_path), census, run=run)
    code, lines = gone.report(census)
    assert code == 2 and any(line.startswith("UNKNOWN databricks_app ") for line in lines)


@pytest.mark.parametrize("record", [None, "{", "[]", "{}", "mismatch"])
def test_missing_or_inconsistent_app_record_after_sealing_is_unknown(tmp_path, record):
    from test_gcp_uninstall import sealed_rounds_manifest

    root = _removed(tmp_path)
    if record is None:
        (root / "app.json").unlink()
    elif record != "mismatch":
        (root / "app.json").write_text(record)
    plan = gone.plan_from_manifest(sealed_rounds_manifest(), root)
    api, _, _ = client(_all_gone())
    code, lines = gone.report(gone.count(api, plan, run=_cli()[0]))
    assert code == 2
    assert any(line.startswith("UNKNOWN the App identity in app.json") for line in lines)


def test_a_pre_app_archive_can_still_prove_absence(tmp_path):
    root = _removed(tmp_path)
    (root / "app.json").unlink()
    plan = gone.plan_from_manifest(gcp_manifest(), root)
    api, _, _ = client(_all_gone())
    run, commands = _cli()
    assert gone.count(api, plan, run=run).gone
    assert not any(cmd[1] in ("apps", "workspace") for cmd in commands)


def test_workspace_source_uses_the_original_setup_identity_and_rejects_a_mixed_record(tmp_path):
    from dataclasses import replace

    from test_gcp_uninstall import _stopped_record

    manifest = gcp_manifest()
    manifest.databricks.user = "demo@example.com"
    root = _removed(tmp_path)
    save_manifest(manifest, root / "manifest.json")
    record = replace(_stopped_record(), run_id=manifest.run_id, zone=manifest.gcp.zone,
                     databricks_user=manifest.databricks.user)
    record.write(root / "provision.json")
    plan = gone.plan_from_manifest(manifest, root)
    assert not plan.problems and "provision.json" in plan.sources
    assert plan.names.app_source == "/Workspace/Users/demo@example.com/lakebase-anti-demo-rc"
    replace(record, databricks_user="other@example.com").write(root / "provision.json")
    mixed = gone.plan_from_manifest(manifest, root)
    assert any("provision.json" in problem for problem in mixed.problems)


@pytest.mark.parametrize(("message", "code"), [
    ("Job 123 does not exist.", 0),
    ("Job 1234 does not exist.", 2),
    ("Job 123 does not exist or is not visible.", 2),
])
def test_the_job_absence_must_be_unambiguous_and_for_the_sealed_id(tmp_path, message, code):
    from test_gcp_uninstall import sealed_rounds_manifest

    root = _removed(tmp_path, record={"name": "demo", "created": True, "client_id": "app-client"})
    manifest = sealed_rounds_manifest()
    manifest.databricks.user = "demo@example.com"
    manifest.round4.source_repair_job_id = "123"
    api, _, _ = client(_all_gone())
    run, _ = _cli({"jobs/get?job_id=123": (1, "", message)})
    census = gone.count(api, gone.plan_from_manifest(manifest, root), run=run)
    assert gone.report(census)[0] == code
    if code:
        assert any("round4_repair_jobs 123" in line for line in census.unknown)


def test_a_corrupt_state_makes_the_whole_check_unknown(tmp_path: Path) -> None:
    root = _removed(tmp_path, backup="{ not json")
    plan = gone.plan_from_manifest(gcp_manifest(), root)
    script = [entry for entry in _all_gone()
              if not any(name in entry[1] for name in ("internal", "router", "psa"))]
    api, _, _ = client(script)
    run, _ = _cli()

    code, lines = gone.report(gone.count(api, plan, run=run))

    assert code == 2
    assert "UNKNOWN the names in terraform.tfstate.backup (JSONDecodeError)" in lines


def test_a_bare_run_id_can_never_say_all_gone() -> None:
    plan = gone.plan_from_run_id(RUN, project="example-project", region="us-west1",
                                 profile="anti-demo-gcp-test", app=None)
    api, _, _ = client([
        ("GET", "/locations/us-west1/clusters", ok({"clusters": []})),
        ("GET", "/locations/us-west1/backups", ok({"backups": []})),
        ("GET", ":searchAllResources", ok({"results": []})),
        ("GET", "/global/addresses?filter", ok({"items": []})),
        ("GET", "/batches", ok({"batches": []})),
    ])
    run, _ = _cli()

    code, lines = gone.report(gone.count(api, plan, run=run))

    assert code == 2 and lines[-1] == "LEFT: 0 resources"
    unknown = [line for line in lines if line.startswith("UNKNOWN")]
    # The unlabeled names, the clusters' unlabeled backups, the custom role, the Lakebase projects.
    assert len(unknown) == 4
    assert plan.clusters is None
    assert ("UNKNOWN the unlabeled backups of the run's clusters (no manifest names the clusters)"
            in unknown)
    assert plan.names.app == "lakebase-anti-demo"
    assert plan.names.catalog == "anti_demo_gcp_20261109_test"


def test_without_a_profile_the_databricks_side_is_unknown(tmp_path: Path) -> None:
    plan = _plan(tmp_path)
    census = gone.Census()

    gone.databricks_census(gone.GonePlan(**{**plan.__dict__, "profile": None}), census,
                           run=lambda *a, **k: pytest.fail("asked the CLI"))

    assert census.unknown == ["the Databricks side (no profile given, and no manifest names one)"]


def test_the_count_is_taken_again_until_the_index_catches_up() -> None:
    left = gone.Census()
    left.add("buckets", "example-anti-demo-bucket", "run label")
    passes = [left, gone.Census()]
    slept: list[float] = []
    ticks = iter([0.0, 15.0, 30.0])

    census = gone.count_until_gone(lambda: passes.pop(0), wait=300, poll=15, sleep=slept.append,
                                   clock=lambda: next(ticks), echo=lambda _line: None)

    assert census.gone and slept == [15]


def test_the_count_ends_at_its_bound_with_what_is_still_there() -> None:
    left = gone.Census(unknown=["the project's IAM policy (UNAVAILABLE)"])
    ticks = iter(range(0, 10_000, 15))

    census = gone.count_until_gone(lambda: left, wait=30, poll=15, sleep=lambda _s: None,
                                   clock=lambda: float(next(ticks)), echo=lambda _line: None)

    assert census is left


def test_the_report_counts_every_kind_and_ends_on_one_of_two_lines() -> None:
    code, lines = gone.report(gone.Census())
    assert code == 0 and lines[-1] == "ALL GONE"
    assert len([line for line in lines if line.startswith("  ")]) == (
        len(gone.GOOGLE_KINDS) + len(gone.DATABRICKS_KINDS))


def test_a_checkout_is_read_from_its_live_generation_or_else_its_newest_archive(
    tmp_path: Path,
) -> None:
    older = _removed(tmp_path, stamp="20260101-000000")
    newer = _removed(tmp_path, stamp="20260102-000000")
    assert gone.locate(str(tmp_path)) == (newer / "manifest.json", newer)
    assert gone.locate(str(older)) == (older / "manifest.json", older)
    assert gone.locate(str(older / "manifest.json")) == (older / "manifest.json", older)
    live = _install(tmp_path, gcp_manifest())
    assert gone.locate(str(tmp_path)) == (live / "manifest.json", live)
    assert gone.locate("gcp-20260101-0000-abcd") == (None, None)
    with pytest.raises(LookupError, match="does not exist"):
        gone.locate(str(tmp_path / "missing" / "place"))
    empty = tmp_path / "empty"
    empty.mkdir()
    with pytest.raises(LookupError, match="holds no GCP generation"):
        gone.locate(str(empty))


@pytest.mark.parametrize("name", [".anti-demo-gcp", ".anti-demo-gcp.removed-20260102-000000"])
def test_an_incomplete_generation_does_not_silently_select_a_previous_archive(
    tmp_path, monkeypatch, name,
):
    _removed(tmp_path)
    newest = tmp_path / name
    newest.mkdir()
    (newest / "provision.json").write_text("{}")
    monkeypatch.setattr(gone, "gcp_client", lambda *_: pytest.fail("asked for the wrong run"))
    assert gone.main([str(tmp_path)]) == 2


def test_missing_terraform_state_and_backup_cannot_clear_a_manifest(tmp_path):
    root = _install(tmp_path, gcp_manifest())
    plan = gone.plan_from_manifest(gcp_manifest(), root)
    assert any("neither Terraform state nor backup" in problem for problem in plan.problems)
    api, _, _ = client(_all_gone())
    assert gone.report(gone.count(api, plan, run=_cli()[0]))[0] == 2


def test_cli_refuses_to_clear_a_different_region_before_live_reads(tmp_path, monkeypatch, capsys):
    root = _removed(tmp_path)
    monkeypatch.setattr(sys, "path", sys.path.copy())
    monkeypatch.setattr(gone, "gcp_client", lambda *_: pytest.fail("redirected the inventory"))
    assert gone.main([str(root), "--region", "us-east4"]) == 2
    out = capsys.readouterr().out
    assert "UNKNOWN" in out and "region" in out and "ALL GONE" not in out


def test_a_bare_run_id_without_its_project_is_refused(tmp_path: Path, capsys) -> None:
    assert gone.main(["gcp-20260101-0000-abcd"]) == 2
    assert "needs --project and --region" in capsys.readouterr().out
    assert gone.main([str(tmp_path)]) == 2


def test_the_code_that_reads_a_generation_is_its_own_checkouts_while_it_has_one(
    tmp_path: Path,
) -> None:
    root = _removed(tmp_path)
    assert gone.code_root(root) == gone.REPO  # this checkout has no server/ of its own
    (tmp_path / "server").mkdir()
    (tmp_path / "server" / "gcp_inventory.py").write_text("", encoding="utf-8")
    assert gone.code_root(root) == tmp_path
    assert gone.code_root(None) == gone.REPO


@pytest.mark.parametrize("helper", ["check_cluster_state", "round4_objects", "read_app_record"])
def test_an_incompatible_checkout_exits_unknown_before_any_live_reads(
    tmp_path, monkeypatch, capsys, helper,
):
    from server import gcp_uninstall

    archive = _removed(tmp_path)
    monkeypatch.setattr(sys, "path", sys.path.copy())
    monkeypatch.delattr(gcp_uninstall, helper)
    monkeypatch.setattr(gone, "gcp_client", lambda *_: pytest.fail("live read"))
    assert gone.main([str(archive)]) == 2
    out = capsys.readouterr().out
    assert "UNKNOWN incompatible GCP checkout" in out and helper in out and "ALL GONE" not in out


# --- alloydb_postgres wherever azure_postgres is ----------------------------------------------


def test_chaos_races_alloydb_when_told_to(monkeypatch, tmp_path: Path) -> None:
    chaos = _load("chaos")
    app = FakeApp(chaos)
    app.duration = 0
    monkeypatch.setattr(chaos, "AppClient", lambda: app)
    monkeypatch.setattr(chaos, "ROUNDS", ("recover_deleted_order",))
    monkeypatch.setattr(chaos, "SCENARIOS", ("full-proof",))
    monkeypatch.setattr(chaos.time, "sleep", lambda _seconds: None)
    monkeypatch.setenv("CHAOS_QUIET", "1")
    monkeypatch.setenv("CHAOS_COMPETITOR", "alloydb_postgres")

    assert chaos.Harness(tmp_path / "chaos").run() == 0
    created = [body for path, body in app.bodies if path == "/api/sessions"]
    assert [body["competitor"] for body in created] == ["alloydb_postgres"]
    assert "alloydb_postgres" in (chaos.__doc__ or "")


def test_restart_races_alloydb_when_told_to(monkeypatch, tmp_path: Path) -> None:
    restart = _load("restart")
    app = FakeApp(_load("_common"))
    clock = FakeClock()
    app.clock = clock.monotonic
    monkeypatch.setattr(restart, "AppClient", lambda: app)
    monkeypatch.setattr(restart, "time", clock)
    arguments = [str(tmp_path / "crash"), "--after-bell", "0", "--stop-start", "--competitor",
                 "alloydb_postgres", "put_model_score_in_app"]
    monkeypatch.setattr(sys, "argv", ["restart.py", *arguments])

    assert restart.main() == 0
    created = [body for path, body in app.bodies if path == "/api/sessions"]
    assert [body["competitor"] for body in created] == ["alloydb_postgres"]
    assert "alloydb_postgres" in (restart.__doc__ or "")


def test_summarize_reads_the_gcp_bars_evidence_as_it_reads_run_shs(tmp_path: Path) -> None:
    # bar.sh writes run.sh's layout: steps.tsv, chaos/<phase>/, <crash step>/summary.json.
    evidence = tmp_path / "bar"
    for phase in ("all-alloydb", "crash-heal-put_model_score_in_app"):
        (evidence / "chaos" / phase).mkdir(parents=True)
        (evidence / "chaos" / phase / "results.json").write_text(
            json.dumps([{"scenario": "full-proof", "round": "put_model_score_in_app",
                         "passed": True}]), encoding="utf-8")
        (evidence / "chaos" / phase / "isolation-failures.json").write_text("[]", encoding="utf-8")
    (evidence / "crash-put_model_score_in_app").mkdir()
    (evidence / "crash-put_model_score_in_app" / "summary.json").write_text(
        json.dumps({"healed": True, "ready_after_restart_s": {"put_model_score_in_app": 41.0}}),
        encoding="utf-8")
    steps = ["preflight", "chaos-all-alloydb", "backup-r2", "crash-put_model_score_in_app",
             "chaos-crash-heal-put_model_score_in_app", "leaks", "lease"]
    (evidence / "steps.tsv").write_text(
        "".join(f"{step}\t{2 if step == 'backup-r2' else 0}\t2026-01-01T00:00:00Z\t"
                "2026-01-01T00:01:00Z\n" for step in steps), encoding="utf-8")

    result = subprocess.run([sys.executable, str(BAR / "summarize.py"), str(evidence)],
                            capture_output=True, text=True, timeout=60)

    summary = (evidence / "summary.md").read_text(encoding="utf-8")
    assert result.returncode == 1  # an inconclusive backup is not a pass
    assert "| backup-r2 | FAILED (exit 2) |" in summary
    assert "Chaos scenarios: 2/2 passed." in summary
    assert "READY again after put_model_score_in_app 41.0s" in summary
