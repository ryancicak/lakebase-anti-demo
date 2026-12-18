"""The release bar must prove both AlloyDB identities before deleting an on-demand backup."""

from __future__ import annotations

import json
import re
import sys
from types import SimpleNamespace
from urllib.parse import parse_qs, urlsplit

import pytest
from test_gcp_api import PROJECT, REGION, client, error, ok, operation
from test_gcp_release_bar import RUN, gcp_backup
from test_manifest_v9 import NOW, gcp_manifest

from server.gcp_api import GcpError, Response
from server.manifest import save_manifest

HOME = f"projects/{PROJECT}/locations/{REGION}"
SOURCE = {
    "name": f"{HOME}/clusters/r2-src", "uid": "cluster-uid", "state": "READY",
    "labels": {"anti-demo-run-id": RUN, "managed-by": "terraform", "anti-demo-round": "r2",
               "owner": "operator_at_example_com", "expires-at": "1900000000"},
}
READ_SOURCE = ("GET", "/clusters/r2-src", ok(SOURCE))
POST = ("POST", "/backups?backupId=")
DENIED = error(403, "PERMISSION_DENIED", "denied")
GONE = Response(404, None, {})
NUMBER = "123456789012"
PROJECT_READ = ("GET", f"cloudresourcemanager.googleapis.com/v1/projects/{PROJECT}")


class OneSample(gcp_backup.Recorder):
    """Run the real recorder synchronously, with no clock or network."""

    def start(self):
        if not self.ended.is_set():
            self.sample()


def _backup(api):
    return gcp_backup.OnDemandBackup(
        api, project=PROJECT, region=REGION, cluster="r2-src",
        backup_id=gcp_backup.backup_id("r2", NOW), recorder=OneSample, sleep=lambda _: None,
        labels={**gcp_backup.backup_labels(gcp_manifest()), "anti-demo-round": "r2",
                "cost-center": "demo"})


def _created():
    api, transport, _ = client([READ_SOURCE])
    backup = _backup(api)
    live = {**backup.body(), "uid": "backup-uid", "name": f"{HOME}/backups/{backup.backup_id}",
            "clusterUid": SOURCE["uid"], "state": "READY"}
    transport.script.extend([
        (*POST, ok(operation("create"))), READ_SOURCE,
        ("GET", "/operations/create", ok(operation("create", done=True, response=live))),
    ])
    backup.take()
    assert backup.recorder.backup_uid == live["uid"]
    return backup, transport, live


def test_same_second_bouts_get_distinct_ids_and_queue_retries_reuse_the_nonce():
    api, transport, _ = client([
        READ_SOURCE, (*POST, error(409, "ABORTED", "unable to queue")),
        READ_SOURCE, (*POST, ok(operation("create", done=True, response={"uid": "backup-uid"}))),
    ])
    backup = _backup(api)
    assert backup.backup_id != _backup(api).backup_id
    assert re.fullmatch("[a-z][a-z0-9-]{0,61}[a-z0-9]", backup.backup_id)
    backup.take()
    assert [method for method, _, _ in transport.calls] == ["GET", "POST", "GET", "POST"]
    assert transport.calls[1] == transport.calls[3]
    _, url, body = transport.calls[1]
    query = parse_qs(urlsplit(url).query)
    nonce = query["requestId"][0].replace("-", "")
    assert query["backupId"] == [f"{gcp_backup.backup_id('r2', NOW)}-{nonce}"]
    assert body["labels"]["anti-demo-backup-nonce"] == nonce
    assert body["labels"]["anti-demo-run-id"] == RUN
    assert body["labels"]["managed-by"] == "release-bar"
    assert body["labels"]["anti-demo-purpose"] == "release-bar-backup"
    assert backup.recorder.backup_uid == "backup-uid"


def test_a_normalized_run_id_or_colliding_policy_label_cannot_claim_a_backup():
    manifest = gcp_manifest()
    with pytest.raises(SystemExit, match="labels"):
        gcp_backup.backup_labels(manifest.model_copy(update={"run_id": RUN.upper()}))
    manifest.gcp.policy_labels["anti-demo-backup-nonce"] = "policy"
    with pytest.raises(SystemExit, match="labels"):
        gcp_backup.backup_labels(manifest)


@pytest.mark.parametrize("answer", [
    DENIED, error(409, "ALREADY_EXISTS", "taken"), OSError("lost reply"),
    ok(operation("create", done=True, error={"code": 6, "message": "taken"})),
    ok({}), ok({"name": f"{HOME}/clusters/r2-src"}),
])
def test_refused_or_unconfirmed_create_never_touches_a_backup_by_name(answer):
    api, transport, _ = client([READ_SOURCE, (*POST, answer)])
    backup = _backup(api)
    with pytest.raises((gcp_backup.BackupRefused, RuntimeError)):
        backup.take()
    assert "no delete" in backup.delete()
    assert [method for method, _, _ in transport.calls] == ["GET", "POST"]


def test_an_operation_that_reports_a_late_conflict_does_not_authorize_cleanup():
    api, transport, _ = client([
        READ_SOURCE, (*POST, ok(operation("create"))), READ_SOURCE,
        ("GET", "/operations/create",
         ok(operation("create", done=True, error={"code": 6, "message": "taken"}))),
    ])
    backup = _backup(api)
    backup.take()
    assert backup.recorder.error == "6: taken"
    assert "no delete" in backup.delete()
    assert [method for method, _, _ in transport.calls] == ["GET", "POST", "GET", "GET"]


@pytest.mark.parametrize("answer", [
    DENIED, GONE, ok([]), ok({"state": "READY"}), ok({**SOURCE, "error": {}}),
    ok({**SOURCE, "name": SOURCE["name"].replace(PROJECT, "other-project")}),
    ok({**SOURCE, "name": SOURCE["name"].replace(REGION, "other-region")}),
    ok({**SOURCE, "uid": " "}), ok({**SOURCE, "uid": 4}), ok({**SOURCE, "labels": []}),
    *(ok({**SOURCE, "labels": {**SOURCE["labels"], key: "foreign"}})
      for key in ("managed-by", "owner", "anti-demo-round", "anti-demo-run-id")),
])
def test_an_unverified_or_unreadable_source_blocks_the_create(answer):
    api, transport, _ = client([("GET", "/clusters/r2-src", answer)])
    backup = _backup(api)
    with pytest.raises(RuntimeError):
        backup.take()
    assert backup.delete() == "no backup was asked for"
    assert [method for method, _, _ in transport.calls] == ["GET"]


@pytest.mark.parametrize("queue", [False, True])
def test_cli_rechecks_the_settled_uid_at_arm_and_on_queue_retries(tmp_path, monkeypatch, queue):
    save_manifest(gcp_manifest(), tmp_path / ".anti-demo-gcp" / "manifest.json")
    api, transport, _ = client([
        READ_SOURCE,
        *([READ_SOURCE, (*POST, error(409, "ABORTED", "busy"))] if queue else []),
        ("GET", "/clusters/r2-src", ok({**SOURCE, "uid": "replacement"})),
    ])
    monkeypatch.setattr(sys, "path", sys.path.copy())
    monkeypatch.setattr(gcp_backup, "gcp_client", lambda project: api)
    monkeypatch.setattr(gcp_backup, "BackupHarness", lambda path, take: SimpleNamespace(run=take))
    monkeypatch.setattr(gcp_backup.chaos, "ROUNDS", ())
    monkeypatch.setattr(gcp_backup.chaos, "SCENARIOS", ())
    monkeypatch.setenv("CHAOS_QUIET", "0")
    monkeypatch.setenv("CHAOS_COMPETITOR", "test")
    monkeypatch.setattr(gcp_backup, "QUEUE_RETRY_SECONDS", 0)
    out = tmp_path / "report"
    assert gcp_backup.main([str(tmp_path), "make_schema_change_safely", str(out)]) == 1
    assert "ownership" in json.loads((out / "backup.json").read_text())["result"]
    assert not transport.script
    assert [m for m, _, _ in transport.calls if m != "GET"] == (["POST"] if queue else [])


@pytest.mark.parametrize("change", [
    {"name": f"{HOME}/backups/other"}, {"type": "CONTINUOUS"}, {"type": "AUTOMATED"},
    {"clusterName": f"{HOME}/clusters/other"},
    {"clusterName": SOURCE["name"].replace(PROJECT, "other-project")},
    {"clusterName": SOURCE["name"].replace(REGION, "other-region")},
    {"uid": "replacement"}, {"uid": None}, {"clusterUid": None}, {"clusterUid": "replacement"},
    {"error": {}}, {"labels": []}, {"labels": {}}, {"etag": []}, {"state": []},
    "anti-demo-run-id", "managed-by", "anti-demo-purpose", "anti-demo-backup-nonce",
    "owner", "cost-center",
])
def test_even_an_accepted_create_cannot_authorize_a_different_live_backup(change):
    backup, transport, live = _created()
    if isinstance(change, str):
        change = {"labels": {**live["labels"], change: "foreign"}}
    transport.script.append(("GET", live["name"], ok({**live, **change})))
    with pytest.raises(SystemExit, match="ownership"):
        backup.delete()
    assert not any(m == "DELETE" for m, _, _ in transport.calls)


@pytest.mark.parametrize("answer", [
    DENIED, ok([]), ok({}), ok(operation("other", done=True, response={"uid": "backup-uid"})),
    ok(operation("create", done=True, response={})), ok(operation("create", done="false")),
])
def test_unreadable_operation_or_missing_create_uid_is_not_proof(answer):
    api, transport, _ = client([
        READ_SOURCE, (*POST, ok(operation("create"))), READ_SOURCE,
        ("GET", "/operations/create", answer),
    ])
    backup = _backup(api)
    backup.take()
    assert backup.recorder.samples[-1][2] == "Failed"
    with pytest.raises(SystemExit, match="cannot verify"):
        backup.delete()
    assert not any(m == "DELETE" for m, _, _ in transport.calls)


def test_the_recorder_surfaces_a_denied_source_read_even_when_the_operation_succeeded():
    api, transport, _ = client([
        READ_SOURCE, (*POST, ok(operation("create"))), ("GET", "/clusters/r2-src", DENIED),
        ("GET", "/operations/create", ok(operation("create", done=True, response={"uid": "b"}))),
    ])
    backup = _backup(api)
    backup.take()
    with pytest.raises(SystemExit, match="PERMISSION_DENIED"):
        backup.delete()
    assert not transport.script and not any(m == "DELETE" for m, _, _ in transport.calls)


@pytest.mark.parametrize("phase", ["before", "operation", "after"])
@pytest.mark.parametrize("answer", [DENIED, ok([]), ok({"error": "unknown"})])
def test_denied_or_malformed_reads_are_not_absence_or_permission_to_retry(phase, answer):
    backup, transport, live = _created()
    if phase != "before":
        transport.script.extend([
            ("GET", live["name"], ok(live)),
            ("DELETE", live["name"], ok(operation("delete", done=phase == "after"))),
        ])
    transport.script.append(("GET", "/operations/delete" if phase == "operation" else live["name"],
                             answer))
    with pytest.raises((RuntimeError, SystemExit), match="403|PERMISSION_DENIED|malformed|"
                        "could not be read|cannot verify"):
        backup.delete()
    assert not transport.script
    assert sum(m == "DELETE" for m, _, _ in transport.calls) == (phase != "before")


@pytest.mark.parametrize("refused", [error(409, "ABORTED", "busy"), error(503, "UNAVAILABLE", "")])
def test_a_retry_cannot_delete_a_replacement_with_identical_labels(refused):
    backup, transport, live = _created()
    transport.script.extend([
        ("GET", live["name"], ok(live)), ("DELETE", live["name"], refused),
        ("GET", live["name"], ok({**live, "uid": "replacement"})),
    ])
    with pytest.raises(SystemExit, match="ownership"):
        backup.delete()
    assert [m for m, _, _ in transport.calls[-3:]] == ["GET", "DELETE", "GET"]


def test_a_retry_can_delete_the_same_verified_backup_after_a_refusal():
    backup, transport, live = _created()
    transport.script.extend([
        ("GET", live["name"], ok({**live, "etag": "first"})),
        ("DELETE", "?etag=first", error(400, "FAILED_PRECONDITION", "in use")),
        ("GET", live["name"], ok({**live, "etag": "second"})),
        ("DELETE", "?etag=second", ok(operation("delete", done=True))),
        ("GET", live["name"], GONE),
    ])
    assert backup.delete() == "backup deleted" and not transport.script
    assert [m for m, _, _ in transport.calls[-5:]] == ["GET", "DELETE", "GET", "DELETE", "GET"]


@pytest.mark.parametrize("answer", [DENIED, ok({}), ok({"projectNumber": "999"})])
def test_a_numeric_project_alias_needs_independent_verification(answer):
    backup, transport, live = _created()
    live["clusterName"] = live["clusterName"].replace(PROJECT, NUMBER)
    transport.script.extend([("GET", live["name"], ok(live)), (*PROJECT_READ, answer)])
    with pytest.raises((GcpError, SystemExit)):
        backup.delete()
    assert not transport.script and not any(m == "DELETE" for m, _, _ in transport.calls)


def test_a_verified_project_number_matches_both_names_and_delete_uses_the_fresh_etag():
    numbered = {**SOURCE, "name": SOURCE["name"].replace(PROJECT, NUMBER)}
    api, transport, _ = client([
        ("GET", "/clusters/r2-src", ok(numbered)), (*PROJECT_READ, ok({"projectNumber": NUMBER})),
        (*POST, ok(operation("create", done=True, response={"uid": "backup-uid"}))),
    ])
    backup = _backup(api)
    backup.take()
    live = {**backup.body(), "name": backup.backup_path.replace(PROJECT, NUMBER),
            "uid": "backup-uid", "clusterName": numbered["name"], "clusterUid": SOURCE["uid"],
            "etag": "a/b+c="}
    transport.script.extend([
        ("GET", backup.backup_path, GONE), ("GET", backup.backup_path, ok(live)),
        ("DELETE", backup.backup_path, ok(operation("delete"))),
        ("GET", "/operations/delete", ok(operation("delete", done=True))),
        ("GET", backup.backup_path, GONE),
    ])
    assert backup.delete() == "backup deleted" and not transport.script
    delete, = [url for m, url, _ in transport.calls if m == "DELETE"]
    assert parse_qs(urlsplit(delete).query) == {"etag": [live["etag"]]}
