"""The v1.4.0 App snapshot is still available before deletion, never on a 404 retry."""

from __future__ import annotations

import json
from types import SimpleNamespace

import pytest
from test_gcp_deploy import _hashes, _legacy
from test_gcp_deploy import install as install
from test_gcp_uninstall import INPUTS, _removal_fakes
from test_manifest_v9 import gcp_manifest

from server import gcp_deploy, gcp_uninstall
from server.gcp_lifecycle import GcpSetupError
from server.gcp_uninstall import GcpUninstall


@pytest.fixture
def upgrade(tmp_path, monkeypatch, install):
    i = install
    generation, order, workspace = _removal_fakes(tmp_path, monkeypatch, i.manifest,
                                                  projects_stand=False)
    generation.app_record.write_text(json.dumps(i.record))
    generation.restore_proof.write_text("{}")
    identity = dict(installation_id=i.manifest.installation_id, run_id=i.manifest.run_id,
                    client_id=i.record["client_id"], name=i.record["name"])
    (generation.root / "runner-refresh.json").write_text(json.dumps(identity))
    receipt = generation.root / "app-source.json"
    snapshot, old = _legacy(i)
    i.live["active_deployment"]["deployment_id"] = "v140"

    def interrupt():
        raise TimeoutError("lost lease before the first receipt")

    with pytest.raises(TimeoutError, match="lost lease"):
        i.deploy(generation=generation, check=interrupt)
    assert not receipt.exists() and i.files.tree(i.source) == old
    i.live["compute_status"] = {"state": "STOPPED"}
    workspace.workspace = i.files
    i.files.events = order
    state = SimpleNamespace(cleanup=GcpUninstall(INPUTS, generation), receipt=receipt, order=order,
                            expected={**identity, "path": i.source, "files": _hashes(old)},
                            snapshot=snapshot, old=old, lose_reply=False)
    apps = gcp_uninstall._databricks

    def cli(profile, *args):
        reply = apps(profile, *args)  # Stateful fake: a delete makes every later GET return 404.
        if args[1] == "get" and not reply.returncode:
            reply.stdout = json.dumps(i.live)
        elif args[1] == "delete":
            assert json.loads(receipt.read_text()) == state.expected
            assert receipt.stat().st_mode & 0o777 == 0o600
            if state.lose_reply:
                reply.returncode, reply.stderr = 1, "lost delete reply"
        return reply

    monkeypatch.setattr(gcp_uninstall, "_databricks", cli)
    monkeypatch.setattr(gcp_deploy, "build_stamp", lambda: pytest.fail("used the new checkout"))
    return state


@pytest.mark.parametrize("lose_reply", [False, True])
def test_interrupted_upgrade_seals_the_snapshot_before_losing_the_app(install, upgrade, lose_reply):
    if lose_reply:
        upgrade.lose_reply = True
        with pytest.raises(GcpSetupError, match="lost delete reply"):
            upgrade.cleanup.run(yes=True)
        assert install.files.tree(install.source) == upgrade.old
        assert "destroy" not in upgrade.order
    report = upgrade.cleanup.run(yes=True)
    assert upgrade.order.count("app delete") == 1
    assert upgrade.order.index("delete") < upgrade.order.index("destroy")
    assert not report.survivors and install.source not in install.files.folders
    assert install.files.tree(upgrade.snapshot) == upgrade.old


@pytest.mark.parametrize("conflict", [
    "client", "source", "pending", "self", "edited", "receipted", "extra", "replaced", "write",
])
def test_unverified_source_or_failed_receipt_keeps_the_app(install, upgrade, monkeypatch, conflict):
    i = install
    active = i.live["active_deployment"]
    if conflict == "client":
        i.live["service_principal_client_id"] = "replacement"
    elif conflict == "source":
        active["source_code_path"] = upgrade.snapshot
    elif conflict == "pending":
        i.live["pending_deployment"] = active
    elif conflict == "self":
        active["deployment_artifacts"]["source_code_path"] = i.source
    elif conflict in ("edited", "receipted"):
        if conflict == "receipted":
            upgrade.receipt.write_text(json.dumps(upgrade.expected))
        i.files.seed(i.source, {"app.py": b"someone else's edit"})
    elif conflict == "extra":
        i.files.seed(i.source, {"frontend/dist/assets/new.js": b"not in the snapshot"})
    elif conflict == "replaced":
        download = i.files.download

        def replace(path):
            active["deployment_id"] = "replacement"
            return download(path)

        monkeypatch.setattr(i.files, "download", replace)
    else:
        upgrade.receipt.with_suffix(".json.tmp").mkdir()
    with pytest.raises(GcpSetupError):
        upgrade.cleanup.run(yes=True)
    assert set(upgrade.order) == {"app get"}
    assert upgrade.receipt.exists() == (conflict == "receipted")


def test_first_install_with_no_synced_tree_needs_no_legacy_checkout(tmp_path, monkeypatch):
    generation, _, _ = _removal_fakes(tmp_path, monkeypatch, gcp_manifest(), projects_stand=False)
    generation.restore_proof.write_text("{}")
    assert not GcpUninstall(INPUTS, generation).run(yes=True).survivors
