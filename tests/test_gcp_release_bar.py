"""The GCP edition's release-bar scripts: `gcp_lease_check.py`, `gcp_backup.py` and `gcp_gone.py`,
and `alloydb_postgres` accepted wherever `azure_postgres` is.

Every Google read goes through the scripted client the other GCP tests use, every Databricks read
through a fake `databricks` CLI, and every app call through the release-bar tests' FakeApp. Nothing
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
from test_release_bar_scripts import FakeApp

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


class InstantApp(FakeApp):
    """The FakeApp, but a rung bout reads verified at once, so no test waits on a clock; and every
    body the harness sends is kept."""

    def __init__(self, common: Any) -> None:
        super().__init__(common)
        self.bodies: list[tuple[str, Any]] = []

    def call(self, method: str, path: str, body=None, timeout: float = 120):
        if body is not None:
            self.bodies.append((path, body))
        session = self.sessions.get(path.removeprefix("/api/sessions/"))
        if method == "GET" and session is not None and session["state"] == "running":
            session["state"] = "verified"
        return super().call(method, path, body, timeout)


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


class FakeRecorder:
    def __init__(self, *args: Any) -> None:
        self.args = args
        self.started = False

    def start(self) -> None:
        self.started = True


def _backup(api: Any, **options: Any) -> Any:
    return gcp_backup.OnDemandBackup(api, region="us-west1", cluster="r2-src",
                                     backup_id=BACKUP_ID, labels={"anti-demo-run-id": RUN},
                                     recorder=FakeRecorder, **options)


def _request_id(url: str) -> str:
    return urllib.parse.parse_qs(urllib.parse.urlsplit(url).query)["requestId"][0]


def test_the_backup_is_asked_for_once_with_the_installations_labels() -> None:
    api, transport, _ = client([("POST", "/backups?backupId=", ok({
        "name": "projects/example-project/locations/us-west1/operations/op-1", "done": False}))])
    backup = _backup(api)

    backup.take()

    method, url, body = transport.calls[0]
    assert (method, len(transport.calls)) == ("POST", 1)
    assert url.startswith("https://alloydb.googleapis.com/v1/projects/example-project/locations/"
                          f"us-west1/backups?backupId={BACKUP_ID}&requestId=")
    assert body == {"clusterName": "projects/example-project/locations/us-west1/clusters/r2-src",
                    "type": "ON_DEMAND", "labels": {"anti-demo-run-id": RUN}}
    assert backup.requested and backup.recorder.started
    assert backup.recorder.args[-1].endswith("/v1/projects/example-project/locations/us-west1/"
                                             "operations/op-1")


def test_a_refused_backup_says_so_in_googles_words() -> None:
    api, _, _ = client([("POST", "/backups?backupId=",
                         error(403, "PERMISSION_DENIED", "alloydb.backups.create denied"))])
    backup = _backup(api)

    with pytest.raises(LookupError, match="Google refused the backup: PERMISSION_DENIED"):
        backup.take()
    assert backup.requested and backup.recorder is None


def test_a_backup_queued_behind_another_operation_is_asked_again_under_one_request_id() -> None:
    api, transport, _ = client([
        ("POST", "/backups?backupId=", error(409, "ABORTED", "unable to queue the operation")),
        ("POST", "/backups?backupId=", ok({"name": "projects/example-project/locations/us-west1/"
                                                   "operations/op-2", "done": False})),
    ])
    slept: list[float] = []

    _backup(api, sleep=slept.append, clock=lambda: 0.0).take()

    first, second = (url for _method, url, _body in transport.calls)
    assert _request_id(first) == _request_id(second)
    assert slept == [gcp_backup.QUEUE_RETRY_SECONDS]


def test_a_backup_still_queued_at_the_bound_is_refused() -> None:
    queued = error(409, "ABORTED", "unable to queue the operation")
    api, _, _ = client([("POST", "/backups?backupId=", queued)] * 3)
    ticks = iter([0.0, 60.0, 200.0])

    with pytest.raises(LookupError, match="ABORTED"):
        _backup(api, sleep=lambda _s: None, clock=lambda: next(ticks)).take()


def test_a_backup_never_asked_for_is_never_looked_for() -> None:
    api, transport, _ = client([])

    assert _backup(api).delete() == "no backup was asked for"
    assert transport.calls == []


def _asked(backup: Any) -> Any:
    backup.requested = True
    backup.recorder = SimpleNamespace(is_alive=lambda: False, ended=SimpleNamespace(
        is_set=lambda: True))
    return backup


def test_the_backup_is_deleted_and_waited_out() -> None:
    api, transport, _ = client([
        ("GET", f"/backups/{BACKUP_ID}", ok({"state": "READY"})),
        ("DELETE", f"/backups/{BACKUP_ID}", ok({"name": "projects/example-project/locations/"
                                                        "us-west1/operations/op-3", "done": True})),
        ("GET", f"/backups/{BACKUP_ID}", GONE),
    ])

    assert _asked(_backup(api, sleep=lambda _s: None)).delete() == "backup deleted"
    assert [method for method, _url, _body in transport.calls] == ["GET", "DELETE", "GET"]


def test_one_404_right_after_the_request_is_not_taken_for_no_backup() -> None:
    api, _, _ = client([("GET", f"/backups/{BACKUP_ID}", GONE)] * 4)
    slept: list[float] = []

    assert _asked(_backup(api, sleep=slept.append)).delete() == "no backup to delete"
    assert slept == [10, 10, 10]


def test_a_delete_google_keeps_refusing_is_left_for_a_person() -> None:
    api, _, _ = client([("GET", f"/backups/{BACKUP_ID}", ok({"state": "READY"})),
                        *[("DELETE", f"/backups/{BACKUP_ID}",
                           error(400, "FAILED_PRECONDITION", "backup is in use"))] * 3])
    ticks = iter([0.0, 10.0, 2000.0, 4000.0])

    with pytest.raises(SystemExit, match="delete it by hand"):
        _asked(_backup(api, sleep=lambda _s: None, clock=lambda: next(ticks))).delete()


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


def test_the_status_at_a_moment_is_the_last_sample_no_later_than_its_tolerance() -> None:
    recorder = gcp_backup.Recorder(None, "us-west1", "r2-src", "op")
    recorder.samples = [(NOW, "READY", "InProgress"),
                        (NOW + timedelta(seconds=4), "READY", "InProgress"),
                        (NOW + timedelta(seconds=9), "READY", "Succeeded")]

    assert recorder.operation_at(NOW) == "InProgress"
    assert recorder.operation_at(NOW - timedelta(seconds=10)) is None
    assert recorder.operation_at(NOW + timedelta(seconds=30)) == "Succeeded"
    assert recorder.operation_at(None) is None


def _harness(monkeypatch, tmp_path: Path, take: Any) -> tuple[Any, InstantApp]:
    chaos = gcp_backup.chaos
    app = InstantApp(chaos)
    monkeypatch.setattr(chaos, "AppClient", lambda: app)
    monkeypatch.setattr(chaos, "ROUNDS", ("make_schema_change_safely",))
    monkeypatch.setattr(chaos, "SCENARIOS", ("full-proof",))
    monkeypatch.setattr(chaos.time, "sleep", lambda _seconds: None)
    monkeypatch.setenv("CHAOS_QUIET", "1")
    monkeypatch.setenv("CHAOS_COMPETITOR", "alloydb_postgres")
    return gcp_backup.BackupHarness(tmp_path / "chaos", take), app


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
    return {"round": "make_schema_change_safely", "passed": passed,
            "started_at": NOW.isoformat(), **fields}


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
                 _recorder((NOW, "Succeeded")), _bout(),
                 ([], ["the backup had ended before the bell, so the bout did not race inside "
                       "it"]), id="missed"),
    pytest.param(SimpleNamespace(refusal=None, arm_sent_at=NOW,
                                 bell_at=NOW + timedelta(seconds=3), isolation_failures=[]),
                 _recorder((NOW, "InProgress"), (NOW + timedelta(seconds=4), "InProgress")),
                 _bout(), ([], []), id="passed"),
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
    _install(checkout, gcp_manifest())
    out = tmp_path / "out"
    harnesses: list[Any] = []
    FakeBackup.made = []

    class FakeHarness:
        def __init__(self, evidence: Path, take: Any) -> None:
            import os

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
    return gone.plan_from_manifest(gcp_manifest(), root, **overrides)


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
    assert plan.roles == ("anti_demo_test_address_labels",)
    assert plan.names.app == "lakebase-anti-demo-rc"
    assert plan.names.app_client_id == "client-one"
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


def test_a_state_that_cannot_be_read_is_unknown_never_gone(tmp_path: Path) -> None:
    root = _removed(tmp_path, backup="{ not json")
    plan = gone.plan_from_manifest(gcp_manifest(), root)

    assert plan.problems == ("the names in terraform.tfstate.backup (JSONDecodeError)",)
    assert plan.roles == ()


def _all_gone() -> list[tuple[str, str, Any]]:
    return [
        ("GET", "/locations/us-west1/clusters", ok({"clusters": []})),
        ("GET", "/locations/us-west1/backups", ok({"backups": []})),
        ("GET", ":searchAllResources", ok({"results": []})),
        ("GET", "/global/addresses?filter", ok({"items": []})),
        ("GET", "/global/networks/anti-demo-test-net", GONE),
        ("GET", "/subnetworks/anti-demo-test-subnet", GONE),
        ("GET", "/b/example-anti-demo-bucket", GONE),
        ("GET", "/serviceAccounts/anti-demo-runner@", GONE),
        ("GET", "/serviceAccounts/anti-demo-spark@", GONE),
        ("GET", "/global/firewalls/anti-demo-test-internal", GONE),
        ("GET", "/routers/anti-demo-test-router", GONE),
        ("GET", "/global/addresses/anti-demo-test-psa", GONE),
        ("POST", ":getIamPolicy", ok({"bindings": []})),
        ("GET", "/roles/anti_demo_test_address_labels", GONE),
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
    api, transport, _ = client(_all_gone())
    run, commands = _cli()

    census = gone.count(api, _plan(tmp_path), run=run)
    code, lines = gone.report(census)

    assert (code, lines[-1]) == (0, "ALL GONE")
    assert not transport.script  # every Google read was made, and no other
    assert {method for method, _url, _body in transport.calls} == {"GET", "POST"}
    asked = [" ".join(command) for command in commands]
    assert any("apps get lakebase-anti-demo-rc -p anti-demo-gcp-test" in item for item in asked)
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
    script = _replace(script, "/global/networks/anti-demo-test-net", ok({"name": "net"}))
    script = _replace(script, "/b/example-anti-demo-bucket", ok({"name": "bucket"}))
    script = _replace(script, ":getIamPolicy", ok({"bindings": [
        {"role": "roles/alloydb.client", "members": [f"serviceAccount:anti-demo-app@{ACCOUNTS}"]},
        {"role": "roles/viewer", "members": ["user:someone@example.com"]}]}))
    # A deleted custom role reads `deleted` until Google purges it, and grants nothing.
    script = _replace(script, "/roles/anti_demo_test_address_labels",
                      ok({"name": "role", "deleted": True}))
    script.append(("GET", "servicenetworking.googleapis.com/connections",
                   ok({"connections": [{"peering": "servicenetworking-googleapis-com"}]})))
    # What the search lists is read again by its full name: the runner, and the bucket, which its
    # sealed name reads a second time. The backup the backup list counted is not asked again.
    script += [("GET", "/zones/us-west1-b/instances/r5-runner-0", ok({"status": "RUNNING"})),
               ("GET", "/b/example-anti-demo-bucket", ok({"name": "bucket"}))]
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
    assert gone.count(api, plan, run=_cli()[0]).gone


@pytest.mark.parametrize(("message", "code"), [
    ("Job 123 does not exist.", 0),
    ("Job 1234 does not exist.", 2),
    ("Job 123 does not exist or is not visible.", 2),
])
def test_the_job_absence_must_be_unambiguous_and_for_the_sealed_id(tmp_path, message, code):
    from test_gcp_uninstall import sealed_rounds_manifest

    root = _removed(tmp_path, record={"name": "demo", "created": True, "client_id": "app-client"})
    manifest = sealed_rounds_manifest()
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
              if not any(name in entry[1] for name in ("internal", "router", "psa", "/roles/"))]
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
    app = InstantApp(chaos)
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
    app = InstantApp(_load("_common"))
    monkeypatch.setattr(restart, "AppClient", lambda: app)
    monkeypatch.setattr(restart.time, "sleep", lambda _seconds: None)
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
