"""server/gcp_uninstall.py: nothing is taken for gone on a read that didn't say so.

* The App is absent only on the Databricks CLI's word that it isn't there. A read that fails any
  other way (a network that didn't answer, a refusal, a login that ran out) stops the removal
  before anything the App could use goes, and the generation is kept for a rerun.
* ALL GONE lists the run's AlloyDB backups again, by the rule they were deleted by, in the sealed
  path and in the path with no manifest: the search finds a backup by the run's label alone, and a
  continuous backup carries none, so one whose delete failed would otherwise be left billing
  behind an ALL GONE and an archived generation.

Against the fakes `tests/test_gcp_uninstall.py` holds the rest of the uninstall to: no workspace,
no Google, no Terraform.
"""

from __future__ import annotations

import json
import re
import subprocess
from typing import Any

import pytest
from test_gcp_api import REGION, client, error, ok, operation
from test_gcp_uninstall import (
    HOME,
    INPUTS,
    RUN,
    SERVICE_CREDENTIAL,
    STOPPED_INPUTS,
    STOPPED_RUN,
    STORAGE_CREDENTIAL,
    TERRAFORM_CLUSTERS,
    StoppedWorkspace,
    _deleted,
    _first_apply_state,
    _record,
    _removal_fakes,
    _sealed_removal,
    _stopped,
    _unsealed_fakes,
    backup,
    sealed_rounds_manifest,
)
from test_manifest_v9 import gcp_manifest

from server import gcp_lifecycle, gcp_uninstall
from server.gcp_api import GcpError, Response
from server.gcp_inventory import InventoryScope, Standing
from server.gcp_lifecycle import GcpSetupError
from server.gcp_uninstall import (
    ALL_GONE_POLL_SECONDS,
    ALL_GONE_SETTLE_SECONDS,
    BACKUP_TYPE,
    GcpUninstall,
    standing_after_destroy,
)

APP = "lakebase-anti-demo"
#: The Databricks CLI's words for an App that isn't there: the one failed read that is absence.
NOT_THERE = f"Error: App with name {APP} does not exist or is deleted."
#: Failed reads that say nothing about whether the App stands.
NO_ANSWER = {
    "network": (f'Error: Get "https://example.cloud.databricks.com/api/2.0/apps/{APP}": dial tcp: '
                "lookup example.cloud.databricks.com: i/o timeout"),
    "permission": "Error: PERMISSION_DENIED: User does not have CAN_VIEW permission on this app.",
    "ambiguous": f"Error: App {APP} does not exist or you do not have permission.",
    "profile": "Error: configuration profile not found",
    "different": "Error: App with name another-app does not exist or is deleted.",
    "unavailable": "Error: TEMPORARILY_UNAVAILABLE: The service is temporarily unavailable.",
    "login": "Error: default auth: databricks-cli: cannot get access token: the refresh token is "
             "invalid",
}
UNREAD = re.escape(f"could not read the Databricks App {APP}, so it may still stand; nothing was "
                   "removed")
#: The real ones, which `_removal_fakes` stands in for.
RUN_BACKUPS = gcp_uninstall.run_backups
DELETE_BACKUPS = gcp_uninstall.delete_backups


def _cli(order: list[str], app_get: tuple[int, str, str]) -> Any:
    """A `databricks` CLI whose `apps get` answers `app_get` (exit code, stdout, stderr) and whose
    other commands succeed, each recorded in `order` as `_removal_fakes` records them."""

    def databricks(_profile: str, *args: str, **_kwargs: Any) -> subprocess.CompletedProcess[str]:
        order.append(f"app {args[1]}")
        if args[:2] == ("apps", "get"):
            return subprocess.CompletedProcess(list(args), *app_get)
        return subprocess.CompletedProcess(
            list(args), 0, json.dumps({"service_principal_client_id": "app-client"}), "")

    return databricks


def _archived(tmp_path) -> list[Any]:
    return list(tmp_path.glob(".anti-demo-gcp.removed-*"))


# --- The App --------------------------------------------------------------------------------------


@pytest.mark.parametrize("said", NO_ANSWER.values(), ids=NO_ANSWER.keys())
def test_an_app_read_that_fails_but_not_as_absent_stops_the_removal_and_archives_nothing(
    tmp_path, monkeypatch, capsys, said,
) -> None:
    generation, order, _ = _removal_fakes(tmp_path, monkeypatch, gcp_manifest(),
                                          projects_stand=False)
    monkeypatch.setattr(gcp_uninstall, "_databricks", _cli(order, (1, "", said)))
    with pytest.raises(GcpSetupError, match=UNREAD):
        GcpUninstall(INPUTS, generation).run(yes=True)
    # Not taken for gone: nothing the App could use went (the copies, the lanes, Terraform, the
    # backups), and the generation is kept for a rerun.
    assert order == ["app get"]
    assert generation.manifest.exists() and not _archived(tmp_path)
    assert "ALL GONE" not in capsys.readouterr().out

    # Run again once the workspace answers that the App isn't there: that, and only that, is its
    # absence, and the removal goes on without a delete.
    order.clear()
    monkeypatch.setattr(gcp_uninstall, "_databricks", _cli(order, (1, "", NOT_THERE)))
    report = GcpUninstall(INPUTS, generation).run(yes=True)
    assert order == ["app get", "copies", "lanes", "destroy", "backups", "app get"]
    assert report.survivors == [] and _archived(tmp_path)


@pytest.mark.parametrize("said", NO_ANSWER.values(), ids=NO_ANSWER.keys())
def test_an_app_whose_create_never_confirmed_is_not_called_absent_on_a_read_that_failed(
    tmp_path, monkeypatch, said,
) -> None:
    generation, order, _ = _removal_fakes(tmp_path, monkeypatch, gcp_manifest(),
                                          projects_stand=False)
    _record(generation, name=APP, creation_pending=True)
    # The installer's proof is there, so the App is read (`GcpUninstall._app`).
    monkeypatch.setattr(gcp_lifecycle, "app_made_by_installation",
                        lambda _live, _manifest: True, raising=False)
    monkeypatch.setattr(gcp_uninstall, "_databricks", _cli(order, (1, "", said)))
    # Neither the dry run nor `--yes` takes it for one the create never made.
    for yes in (False, True):
        with pytest.raises(GcpSetupError, match=UNREAD):
            GcpUninstall(INPUTS, generation).run(yes=yes)
    assert order == ["app get", "app get"]
    assert generation.manifest.exists() and not _archived(tmp_path)

    # The CLI's word that it isn't there: the create never made it, and there is none to remove.
    order.clear()
    monkeypatch.setattr(gcp_uninstall, "_databricks", _cli(order, (1, "", NOT_THERE)))
    report = GcpUninstall(INPUTS, generation).run(yes=True)
    assert order == ["app get", "copies", "lanes", "destroy", "backups", "app get"]
    assert not [line for line in (*report.found, *report.removed) if "Databricks App" in line]
    assert _archived(tmp_path)


LIVE = (0, json.dumps({"name": APP, "service_principal_client_id": "app-client"}), "")
MISSING = (1, "", NOT_THERE)


def _app_replies(monkeypatch, order, *replies):
    reads = iter(replies)

    def cli(profile, *args):
        assert args[0] == "apps" and args[2] == APP
        answer = next(reads) if args[1] == "get" else (0, "", "")
        return _cli(order, answer)(profile, *args)

    monkeypatch.setattr(gcp_uninstall, "_databricks", cli)


@pytest.mark.parametrize("answer", [
    LIVE, (1, "", NO_ANSWER["ambiguous"]), (0, "null", ""), (0, "{}", ""), (0, "invalid", ""),
    (0, json.dumps({"name": "other", "service_principal_client_id": "app-client"}), ""),
    (0, json.dumps({"name": APP, "service_principal_client_id": "replacement"}), ""),
])
def test_app_delete_must_be_confirmed_before_removing_even_its_source(
    tmp_path, monkeypatch, answer,
) -> None:
    generation, order, workspace = _removal_fakes(tmp_path, monkeypatch, gcp_manifest(),
                                                  projects_stand=False)
    workspace.workspace.get_status = lambda *_: pytest.fail("source cleanup started")
    _app_replies(monkeypatch, order, LIVE, answer)
    with pytest.raises(GcpSetupError, match="Databricks App"):
        GcpUninstall(INPUTS, generation).run(yes=True)
    assert order == ["app get", "app delete", "app get"]
    assert generation.manifest.exists() and not _archived(tmp_path)


@pytest.mark.parametrize("pending", [True, False])
@pytest.mark.parametrize("final", [LIVE, (1, "", NO_ANSWER["profile"])])
def test_the_app_is_checked_again_at_all_gone_even_after_an_earlier_404(
    tmp_path, monkeypatch, capsys, pending, final,
) -> None:
    generation, order, _ = _removal_fakes(tmp_path, monkeypatch, gcp_manifest(),
                                          projects_stand=False)
    if pending:
        _record(generation, name=APP, creation_pending=True)
    _app_replies(monkeypatch, order, *([MISSING] if pending else [LIVE, MISSING]), final)
    with pytest.raises(GcpSetupError, match="not ALL GONE|could not read the Databricks App"):
        GcpUninstall(INPUTS, generation).run(yes=True)
    assert order[-2:] == ["backups", "app get"]
    out = capsys.readouterr().out
    if final == LIVE:
        assert f"SURVIVES Databricks App {APP}" in out
    assert "ALL GONE:" not in out and generation.manifest.exists() and not _archived(tmp_path)


@pytest.mark.parametrize("record", [
    "{", "null", "[]", "{}",
    '{"name":"demo","client_id":"app-client"}',
    '{"name":"demo","created":true}',
    '{"name":"demo","created":"true","client_id":"app-client"}',
    '{"name":"../demo","created":true,"client_id":"app-client"}',
    '{"name":"demo","created":true,"client_id":"   "}',
    '{"name":"demo","created":true,"client_id":"app-client","creation_pending":true}',
])
def test_a_malformed_app_record_stops_even_before_any_round_is_sealed(
    tmp_path, monkeypatch, record,
) -> None:
    generation, order, _ = _removal_fakes(tmp_path, monkeypatch, gcp_manifest(),
                                          projects_stand=False)
    generation.app_record.write_text(record)
    with pytest.raises(GcpSetupError, match="app.json"):
        GcpUninstall(INPUTS, generation).run(yes=True)
    assert not order and generation.app_record.read_text() == record


@pytest.mark.parametrize("seal", ["round4", "round6", "both"])
@pytest.mark.parametrize("record", ["missing", "pending", "mismatch"])
def test_all_sealed_app_principals_must_match_the_create_record(
    tmp_path, monkeypatch, seal, record,
) -> None:
    manifest = sealed_rounds_manifest()
    if seal == "round4":
        manifest.round6 = None
    elif seal == "round6":
        manifest.round4 = None
    if record == "mismatch":
        if manifest.round6:
            manifest.round6 = manifest.round6.model_copy(
                update={"app_service_principal_client_id": "other"})
        else:
            manifest.round4.app_service_principal_client_id = "other"
    generation, order, _ = _removal_fakes(tmp_path, monkeypatch, manifest, projects_stand=False)
    if record == "missing":
        generation.app_record.unlink()
    elif record == "pending":
        _record(generation, name=APP, creation_pending=True)
    with pytest.raises(GcpSetupError, match="app.json"):
        GcpUninstall(INPUTS, generation).run(yes=True)
    assert not order and generation.manifest.exists()


def test_no_app_record_before_sealing_never_targets_a_default_app(tmp_path, monkeypatch):
    generation, order, _ = _removal_fakes(tmp_path, monkeypatch, gcp_manifest(),
                                          projects_stand=False)
    generation.app_record.unlink()
    _app_replies(monkeypatch, order)
    report = GcpUninstall(INPUTS, generation).run(yes=True)
    assert order == ["copies", "lanes", "destroy", "backups"]
    assert not report.survivors and _archived(tmp_path)


def test_a_missing_live_app_with_its_original_record_is_a_safe_retry(tmp_path, monkeypatch):
    generation, order, _ = _sealed_removal(tmp_path, monkeypatch, sealed_rounds_manifest())
    _app_replies(monkeypatch, order, MISSING, MISSING)
    report = GcpUninstall(INPUTS, generation).run(yes=True)
    assert order[0] == order[-1] == "app get" and "app delete" not in order
    assert not any("Databricks App" in item for item in report.removed)
    assert not report.survivors and _archived(tmp_path)


def test_the_live_app_must_still_have_the_recorded_client(tmp_path, monkeypatch):
    generation, order, _ = _sealed_removal(tmp_path, monkeypatch, sealed_rounds_manifest())
    _app_replies(monkeypatch, order, (0, '{"service_principal_client_id":"other"}', ""))
    with pytest.raises(GcpSetupError, match="isn't the one this installation made"):
        GcpUninstall(INPUTS, generation).run(yes=True)
    assert order == ["app get"] and generation.manifest.exists()


# --- The backups ----------------------------------------------------------------------------------

#: Two ways Google keeps a backup of the run's: it refuses the delete, or the delete's operation
#: fails and a read finds the backup still there. Each with the backup's labels: a continuous
#: backup carries none, an automated one the run's.
KEPT = [
    pytest.param("contin-bkp-r2", False, "refused", id="unlabeled, delete refused"),
    pytest.param("automated-bkp-r2", True, "failed", id="labeled, delete failed"),
]


def _kept(name: str, how: str) -> list[tuple[str, str, Response]]:
    if how == "refused":
        return [("DELETE", f"/backups/{name}",
                 error(400, "FAILED_PRECONDITION", "managed by a plan"))]
    needed = {"code": 9, "message": "needed by a later backup"}
    return [("DELETE", f"/backups/{name}", ok(operation(f"del-{name}"))),
            ("GET", f"/operations/del-{name}",
             ok(operation(f"del-{name}", done=True, error=needed))),
            ("GET", f"/backups/{name}", ok({"name": f"{HOME}/backups/{name}"}))]


def _theirs() -> Response:
    """AlloyDB's list once the run's backups are gone: another run's, by its label, and a
    stranger's, by its cluster. Neither is the run's, so neither counts against ALL GONE."""

    return ok({"backups": [
        backup("automated-bkp-theirs", "theirs-r2", "2026-11-11T06:00:00Z", run="gcp-other-run"),
        backup("contin-bkp-stranger", "someone-elses", "2026-11-11T07:00:00Z", kind="CONTINUOUS"),
    ]})


@pytest.mark.parametrize(("name", "labeled", "how"), KEPT)
def test_a_backup_whose_delete_failed_blocks_all_gone_and_keeps_the_generation(
    tmp_path, monkeypatch, capsys, name, labeled, how,
) -> None:
    generation, _, _ = _removal_fakes(tmp_path, monkeypatch, gcp_manifest(), projects_stand=False)
    kept = backup(name, "r2-src", "2026-11-11T06:01:19Z",
                  **({"run": RUN} if labeled else {"kind": "CONTINUOUS"}))
    listing = ok({"backups": [kept]})
    api, transport, _ = client([
        ("GET", "/backups?", listing),  # the run's backups, as the listing of what is found reads
        ("GET", "/backups?", listing),  # them, and as their deletion does once no cluster stands
        *_kept(name, how),
        ("GET", "/backups?", listing),  # ALL GONE's own read: still there
    ])
    # The search, which finds a backup by the run's label alone, lists none (`_removal_fakes`).
    monkeypatch.setattr(gcp_uninstall, "gcp_client", lambda _inputs, _manifest: api)
    monkeypatch.setattr(gcp_uninstall, "run_backups", RUN_BACKUPS)
    monkeypatch.setattr(gcp_uninstall, "delete_backups", DELETE_BACKUPS)
    monkeypatch.setattr(gcp_uninstall, "ALL_GONE_SETTLE_SECONDS", 0.0)
    with pytest.raises(GcpSetupError, match=f"1 resources of run {RUN} survive: not ALL GONE"):
        GcpUninstall(INPUTS, generation).run(yes=True)
    out = capsys.readouterr().out
    assert f"WARN  AlloyDB backup {name} was not deleted" in out
    assert f"SURVIVES GCP {BACKUP_TYPE} {name}" in out and "ALL GONE:" not in out
    assert generation.manifest.exists() and not _archived(tmp_path)
    assert not transport.script

    # Run again once Google lets the delete through: ALL GONE reads the list again, counts no one
    # else's backup, and archives.
    api, transport, _ = client([("GET", "/backups?", listing), ("GET", "/backups?", listing),
                                *_deleted(name), ("GET", "/backups?", _theirs())])
    monkeypatch.setattr(gcp_uninstall, "gcp_client", lambda _inputs, _manifest: api)
    report = GcpUninstall(INPUTS, generation).run(yes=True)
    assert f"AlloyDB backup {name}" in report.removed and report.survivors == []
    assert not transport.script  # ALL GONE's read was made
    assert f"ALL GONE: run {RUN}." in capsys.readouterr().out
    assert _archived(tmp_path)


def test_a_backup_list_all_gone_cannot_read_is_never_taken_for_gone(tmp_path, monkeypatch) -> None:
    generation, _, _ = _removal_fakes(tmp_path, monkeypatch, gcp_manifest(), projects_stand=False)
    api, transport, _ = client([
        ("GET", "/backups?", ok({})), ("GET", "/backups?", ok({})),
        ("GET", "/backups?", error(403, "PERMISSION_DENIED", "alloydb.backups.list denied")),
    ])
    monkeypatch.setattr(gcp_uninstall, "gcp_client", lambda _inputs, _manifest: api)
    monkeypatch.setattr(gcp_uninstall, "run_backups", RUN_BACKUPS)
    monkeypatch.setattr(gcp_uninstall, "delete_backups", DELETE_BACKUPS)
    with pytest.raises(GcpError, match="could not be listed: PERMISSION_DENIED"):
        GcpUninstall(INPUTS, generation).run(yes=True)
    assert not transport.script
    assert generation.manifest.exists() and not _archived(tmp_path)


@pytest.mark.parametrize(("name", "labeled", "how"), KEPT)
def test_with_no_manifest_a_backup_whose_delete_failed_blocks_all_gone_too(
    tmp_path, monkeypatch, capsys, name, labeled, how,
) -> None:
    generation = _stopped(tmp_path, state=_first_apply_state())
    order: list[str] = []
    workspace = StoppedWorkspace(order, STORAGE_CREDENTIAL, SERVICE_CREDENTIAL)
    # Round 2's cluster stood until its first backups; Terraform's state names it.
    kept = backup(name, TERRAFORM_CLUSTERS["r2"], "2026-01-01T03:00:00Z",
                  **({"run": STOPPED_RUN} if labeled else {"kind": "CONTINUOUS"}))
    listing = ok({"backups": [kept]})
    api, transport, _ = client([("GET", "/backups?", listing), ("GET", "/backups?", listing),
                                *_kept(name, how), ("GET", "/backups?", listing)])
    _unsealed_fakes(monkeypatch, api, workspace, order)
    monkeypatch.setattr(gcp_uninstall, "ALL_GONE_SETTLE_SECONDS", 0.0)
    with pytest.raises(GcpSetupError,
                       match=f"1 resources of run {STOPPED_RUN} survive: not ALL GONE"):
        GcpUninstall(STOPPED_INPUTS, generation).run(yes=True)
    out = capsys.readouterr().out
    assert f"SURVIVES GCP {BACKUP_TYPE} {name}" in out and "ALL GONE:" not in out
    assert generation.provision_record.exists() and not _archived(tmp_path)
    assert not transport.script

    api, transport, _ = client([("GET", "/backups?", listing), ("GET", "/backups?", listing),
                                *_deleted(name), ("GET", "/backups?", _theirs())])
    _unsealed_fakes(monkeypatch, api, workspace, order)
    report = GcpUninstall(STOPPED_INPUTS, generation).run(yes=True)
    assert f"AlloyDB backup {name}" in report.removed and report.survivors == []
    assert not transport.script  # ALL GONE's read was made
    assert f"ALL GONE: run {STOPPED_RUN}." in capsys.readouterr().out
    assert _archived(tmp_path)


def test_all_gone_reads_the_backups_again_on_every_pass_and_counts_each_one_once(
    monkeypatch,
) -> None:
    scope = InventoryScope(RUN, REGION)
    labeled = backup("automated-bkp-r2", "r2-src", "2026-11-11T06:01:19Z", run=RUN)
    unlabeled = backup("contin-bkp-r2", "r2-src", "2026-11-10T17:00:37Z", kind="CONTINUOUS")
    # A labeled backup the inventory found too (AlloyDB's path: a direct read, never read again)
    # counts once, beside the unlabeled one only AlloyDB's list finds.
    found = Standing("automated-bkp-r2", BACKUP_TYPE, "run label", labeled["name"])
    monkeypatch.setattr(gcp_uninstall, "inventory", lambda _api, _scope: [found])
    monkeypatch.setattr(gcp_uninstall, "ALL_GONE_SETTLE_SECONDS", 0.0)
    standing = standing_after_destroy(object(), scope,  # type: ignore[arg-type]
                                      backups=lambda: [labeled, unlabeled])
    assert [(item.type, item.name) for item in standing] == [
        (BACKUP_TYPE, "automated-bkp-r2"), (BACKUP_TYPE, "contin-bkp-r2")]

    # Inside the settle bound: a backup whose delete is still finishing is read again, and its
    # going counts as soon as AlloyDB's list stops answering it; one that stays is named once the
    # bound has passed.
    monkeypatch.setattr(gcp_uninstall, "ALL_GONE_SETTLE_SECONDS", ALL_GONE_SETTLE_SECONDS)
    monkeypatch.setattr(gcp_uninstall, "inventory", lambda _api, _scope: [])
    lists = [[unlabeled], [unlabeled], []]
    now = [0.0]
    slept: list[float] = []

    def sleep(seconds: float) -> None:
        slept.append(seconds)
        now[0] += seconds

    assert standing_after_destroy(object(), scope, backups=lambda: lists.pop(0),  # type: ignore[arg-type]
                                  sleep=sleep, clock=lambda: now[0]) == []
    assert slept == [ALL_GONE_POLL_SECONDS] * 2
    now[0] = 0.0
    left = standing_after_destroy(object(), scope, backups=lambda: [unlabeled],  # type: ignore[arg-type]
                                  sleep=sleep, clock=lambda: now[0])
    assert [(item.type, item.name) for item in left] == [(BACKUP_TYPE, "contin-bkp-r2")]
    assert now[0] >= ALL_GONE_SETTLE_SECONDS
