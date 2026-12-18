"""server/gcp_deploy.py and app.gcp.yaml: the App's secrets, resources and staged source bind no
AWS or Azure setting and no Google key. Nothing here reaches Databricks."""

from __future__ import annotations

import hashlib
import json
import shutil
from io import BytesIO
from pathlib import Path
from types import SimpleNamespace
from typing import Any

import pytest
import yaml
from databricks.sdk.errors import NotFound
from databricks.sdk.service.apps import App
from databricks.sdk.service.workspace import ImportFormat
from test_manifest_v9 import gcp_manifest

from server import gcp_deploy, gcp_uninstall
from server.gcp_deploy import (
    MANIFEST_SECRET,
    GcpDeployError,
    bind_resources,
    publish_manifest,
    secret_scope_name,
    stage_source,
)
from server.gcp_lifecycle import Generation
from server.gcp_round5_runner import installed_files

REPO = Path(__file__).resolve().parent.parent


class Secrets:
    def __init__(self) -> None:
        self.scopes: list[str] = []
        self.values: dict[tuple[str, str], str] = {}

    def list_scopes(self) -> list[Any]:
        return [SimpleNamespace(name=name) for name in self.scopes]

    def create_scope(self, scope: str) -> None:
        self.scopes.append(scope)

    def put_secret(self, scope: str, key: str, *, string_value: str) -> None:
        self.values[(scope, key)] = string_value


class Apps:
    def __init__(self) -> None:
        self.updates: list[tuple[str, Any]] = []

    def update(self, name: str, app: Any) -> None:
        self.updates.append((name, app))


def test_the_scope_receives_only_the_manifest_and_is_made_once() -> None:
    manifest = gcp_manifest()
    secrets = Secrets()
    workspace = SimpleNamespace(secrets=secrets)
    scope = secret_scope_name("lakebase-anti-demo", manifest.run_id)
    assert scope == "lakebase-anti-demo-gcp-20261109-test"
    publish_manifest(workspace, scope, manifest)
    publish_manifest(workspace, scope, manifest)
    assert secrets.scopes == [scope]
    assert set(secrets.values) == {(scope, MANIFEST_SECRET)}
    assert '"cloud":"gcp"' in secrets.values[(scope, MANIFEST_SECRET)]
    assert "aws" not in secrets.values[(scope, MANIFEST_SECRET)].split('"cloud":"gcp"')[0][-20:]


def test_the_app_is_bound_only_to_the_manifest_read_only() -> None:
    apps = Apps()
    bind_resources(SimpleNamespace(apps=apps), "lakebase-anti-demo", "scope-x")
    (name, app), = apps.updates
    assert name == "lakebase-anti-demo"
    bound = {(resource.secret.scope, resource.secret.key, resource.secret.permission.value)
             for resource in app.resources}
    assert bound == {("scope-x", MANIFEST_SECRET, "READ")}
    assert [resource.name for resource in app.resources] == [MANIFEST_SECRET]


def _tree(tmp_path: Path, app_yaml: str | None = None) -> Path:
    root = tmp_path / "root"
    (root / "frontend" / "dist").mkdir(parents=True)
    (root / "frontend" / "dist" / "index.html").write_text("<html></html>", encoding="utf-8")
    (root / ".anti-demo-gcp").mkdir()
    (root / ".anti-demo-gcp" / "manifest.json").write_text("{}", encoding="utf-8")
    (root / "app.yaml").write_text("env:\n  - name: AWS_REGION\n    value: us-west-2\n",
                                   encoding="utf-8")
    (root / "app.azure.yaml").write_text("env:\n  - name: AZURE_X\n    value: y\n",
                                         encoding="utf-8")
    if app_yaml is None:
        shutil.copy2(REPO / "app.gcp.yaml", root / "app.gcp.yaml")
    else:
        (root / "app.gcp.yaml").write_text(app_yaml, encoding="utf-8")
    return root


def test_the_staged_source_carries_the_gcp_app_yaml_alone_and_no_local_state(tmp_path) -> None:
    staged = stage_source(_tree(tmp_path))
    try:
        text = (staged / "app.yaml").read_text(encoding="utf-8")
        assert "alloydb-admin-password" not in text
        assert "ALLOYDB_POSTGRES_ADMIN_PASSWORD" not in text
        assert 2 <= len(MANIFEST_SECRET) <= 30
        assert "AWS_" not in text and "AZURE_" not in text
        assert not (staged / "app.gcp.yaml").exists()
        assert not (staged / "app.azure.yaml").exists()
        assert not (staged / ".anti-demo-gcp").exists()
        assert (staged / "frontend" / "dist" / "index.html").is_file()
    finally:
        shutil.rmtree(staged.parent, ignore_errors=True)


@pytest.mark.parametrize("binding, words", [
    ("env:\n  - name: AWS_ACCESS_KEY_ID\n    valueFrom: k\n", "an AWS setting"),
    ("env:\n  - name: AZURE_CLIENT_SECRET\n    valueFrom: k\n", "an Azure setting"),
    ("env:\n  - name: GOOGLE_APPLICATION_CREDENTIALS\n    value: /k.json\n", "a Google key"),
])
def test_a_staged_app_yaml_that_binds_another_clouds_setting_or_a_key_is_refused(
    tmp_path, binding: str, words: str
) -> None:
    with pytest.raises(GcpDeployError, match=words):
        stage_source(_tree(tmp_path, binding))


def test_an_unbuilt_frontend_is_refused_before_anything_is_staged(tmp_path) -> None:
    root = _tree(tmp_path)
    (root / "frontend" / "dist" / "index.html").unlink()
    with pytest.raises(GcpDeployError, match="frontend/dist is not built"):
        stage_source(root)


def test_the_gcp_app_yaml_binds_the_manifest_and_no_password() -> None:
    document = yaml.safe_load((REPO / "app.gcp.yaml").read_text(encoding="utf-8"))
    env = {item["name"]: item for item in document["env"]}
    assert env["ANTI_DEMO_MANIFEST_JSON"]["valueFrom"] == MANIFEST_SECRET
    assert "ALLOYDB_POSTGRES_ADMIN_PASSWORD" not in env
    bound = {name for name, item in env.items() if "valueFrom" in item}
    assert bound == {"ANTI_DEMO_MANIFEST_JSON"}
    assert not any(name.startswith(("AWS_", "AZURE_", "ARM_", "GOOGLE_")) for name in env)
    assert env["ANTI_DEMO_ENV"]["value"] == "databricks-app"
    # The same command and uv settings as the other editions' App files.
    azure = yaml.safe_load((REPO / "app.azure.yaml").read_text(encoding="utf-8"))
    assert document["command"] == azure["command"]
    for name in ("UV_CONCURRENT_DOWNLOADS", "UV_HTTP_TIMEOUT", "UV_COMPILE_BYTECODE"):
        assert env[name]["value"] == {item["name"]: item for item in azure["env"]}[name]["value"]


INDEX = "frontend/dist/index.html"
ASSETS = "frontend/dist/assets"


def _write(root: Path, name: str, data: bytes = b"fixture") -> None:
    (root / name).parent.mkdir(parents=True, exist_ok=True)
    (root / name).write_bytes(data)


def test_only_tracked_runtime_files_and_reachable_built_assets_are_packaged(tmp_path):
    root = _tree(tmp_path)
    runtime = {"app.py", "pyproject.toml", "uv.lock", "server/api.py", "config/personas.json",
               "server/gcp_spark_jobs/round6_merge.py", "sql/003_add_delivery_instructions.sql",
               *(f"runner/{name}" for name in installed_files())}
    for name in runtime | {"README.md", "server/new-untracked.py", "server/local_only.py",
                           ".env", ".env.example", "frontend/dist/.env.local", "server/app.log",
                           "release-bar-evidence/result.json", "tests/test_gcp_deploy.py",
                           "frontend/src/App.tsx", "build-info.json", f"{ASSETS}/stale.js",
                           f"{ASSETS}/evidence.png", "runner/untracked.sh", "requirements.txt"}:
        _write(root, name)
    frontend = {
        INDEX: b'<script src="/assets/main-123.js"></script>',
        "frontend/dist/music.html": b'<link href="/assets/music-123.css">',
        f"{ASSETS}/main-123.js": b'import "./chunk.js";const art="/assets/header-ring.svg";',
        f"{ASSETS}/chunk.js": b'import "./main-123.js";',
        f"{ASSETS}/header-ring.svg": b"<svg/>",
        f"{ASSETS}/music-123.css": b"src:url(/assets/font-1.woff2)",
        f"{ASSETS}/font-1.woff2": b"font",
    }
    for name, data in frontend.items():
        _write(root, name, data)
    staged = stage_source(root)
    try:
        assert {str(p.relative_to(staged)) for p in staged.rglob("*") if p.is_file()} == (
            runtime | frontend.keys() | {"app.yaml"})
    finally:
        shutil.rmtree(staged.parent)


@pytest.mark.parametrize("name", ["app.gcp.yaml", "server/api.py", INDEX, ASSETS])
def test_runtime_and_frontend_links_cannot_escape_the_release(tmp_path, name):
    root = _tree(tmp_path)
    _write(root, INDEX, b'<script src="/assets/main.js"></script>')
    _write(tmp_path, "outside/main.js")
    link = root / name
    link.parent.mkdir(parents=True, exist_ok=True)
    link.unlink(missing_ok=True)
    link.symlink_to(tmp_path / ("outside" if name == ASSETS else "outside/main.js"))
    with pytest.raises(GcpDeployError, match="Symbolic link"):
        stage_source(root)


class _WorkspaceFiles:
    """An in-memory Workspace API with nonrecursive delete and create-only imports."""

    def __init__(self, events):
        self.files: dict[str, bytes] = {}
        self.folders: set[str] = set()
        self.events = events

    def seed(self, root, contents):
        for name, data in contents.items():
            path = f"{root}/{name}"
            self.files[path] = data
            self.folders.update(str(p) for p in Path(path).parents)

    def tree(self, root):
        return {path.removeprefix(f"{root}/"): data for path, data in self.files.items()
                if path.startswith(f"{root}/")}

    def get_status(self, path):
        if path not in self.folders:
            raise NotFound(f"Path {path} does not exist")
        return {"path": path.removeprefix("/Workspace"), "object_type": "DIRECTORY"}

    def list(self, parent):
        assert parent in self.folders
        for path in self.folders | self.files.keys():
            if path.rpartition("/")[0] == parent:
                yield {"path": path, "object_type": "FILE" if path in self.files else "DIRECTORY"}

    def download(self, path):
        return BytesIO(self.files[path])

    def mkdirs(self, path):
        self.events.append("mkdir")
        self.folders.add(path)
        self.folders.update(str(p) for p in Path(path).parents)

    def upload(self, path, data, *, format, overwrite):
        assert format == ImportFormat.RAW and overwrite is False
        assert path not in self.files and path.rpartition("/")[0] in self.folders
        self.events.append("upload")
        self.files[path] = data

    def delete(self, path, *, recursive):
        assert recursive is False
        self.events.append("delete")
        if path in self.files:
            del self.files[path]
        else:
            assert not self.tree(path) and not any(p.startswith(f"{path}/") for p in self.folders)
            self.folders.remove(path)


@pytest.fixture
def install(tmp_path, monkeypatch):
    manifest = gcp_manifest()
    manifest.databricks.user = "operator@example.com"
    record = {"name": "test-app", "created": True, "client_id": "app-client"}
    generation = Generation(tmp_path / "generation")
    generation.ensure()
    generation.app_record.write_text(json.dumps(record))
    source = gcp_uninstall.app_source_path(manifest, record["name"])
    staged = _tree(tmp_path)
    shutil.copyfile(staged / "app.gcp.yaml", staged / "app.yaml")
    _write(staged, "app.py", b"new")
    _write(staged, INDEX, b'<script src="/assets/new.js"></script>')
    _write(staged, f"{ASSETS}/new.js", b"bundle")
    _write(staged, ".env.local")
    _write(staged, "server/untracked.py")
    _write(staged, "build-info.json", b"not a build stamp")
    stamp = {"commit": "a" * 40, "dirty": False, "deployed_at": "2026-11-20T00:00:00Z"}
    tracked = {"app.py", "app.gcp.yaml", "app.yaml", "tests/test_gcp_deploy.py"}
    monkeypatch.setattr(gcp_deploy, "_tracked", lambda root: tracked)
    monkeypatch.setattr(gcp_deploy, "build_stamp", lambda: stamp)
    monkeypatch.setattr(gcp_deploy, "build_frontend", lambda: pytest.fail("rebuilt a stage"))
    events = []
    files = _WorkspaceFiles(events)
    live = {"name": record["name"], "service_principal_client_id": record["client_id"],
            "url": "https://app.example.com"}
    workspace = SimpleNamespace(
        apps=SimpleNamespace(get=lambda name: App.from_dict(live),
                             update=lambda *args: events.append("bind")),
        secrets=SimpleNamespace(list_scopes=lambda: [],
                                create_scope=lambda s: events.append("scope"),
                                put_secret=lambda *a, **kw: events.append("publish")),
        workspace=files,
    )
    private = gcp_deploy._private

    def save(path, text):
        events.append("record")
        private(path, text)

    def run(args, **kwargs):
        assert args == ["databricks", "apps", "deploy", record["name"], "--source-code-path",
                        source, "-p", manifest.databricks.profile]
        events.append("deploy")

    monkeypatch.setattr(gcp_deploy, "_private", save)
    monkeypatch.setattr(gcp_deploy, "_run", run)
    kwargs = dict(profile=manifest.databricks.profile, app_name=record["name"], manifest=manifest,
                  principal=manifest.databricks.user, staged=staged, generation=generation,
                  staged_revision=stamp.copy(), client_id=record["client_id"],
                  check=lambda: events.append("check"))
    return SimpleNamespace(workspace=workspace, manifest=manifest, record=record, staged=staged,
                           generation=generation, receipt=generation.root / "app-source.json",
                           source=source, live=live, files=files, stamp=stamp, events=events,
                           deploy=lambda **kw: gcp_deploy.deploy(workspace, **(kwargs | kw)))


def _hashes(files):
    return {name: hashlib.sha256(data).hexdigest() for name, data in files.items()}


@pytest.mark.parametrize("change", [{"dirty": True}, {"commit": "b" * 40}])
def test_cannot_restamp_a_prebuilt_tree_with_another_revision(install, change):
    install.stamp.update(change)
    with pytest.raises(GcpDeployError, match="checkout changed"):
        install.deploy()
    assert not install.events


def test_a_checkout_change_during_sync_does_not_publish(install, monkeypatch):
    upload = install.files.upload

    def concurrent_change(*args, **kwargs):
        upload(*args, **kwargs)
        install.stamp["commit"] = "b" * 40

    monkeypatch.setattr(install.files, "upload", concurrent_change)
    with pytest.raises(GcpDeployError, match="checkout changed"):
        install.deploy()
    assert not set(install.events).intersection({"publish", "bind", "deploy"})


def test_without_a_prebuilt_stage_the_deploy_builds_and_packages_once(install, monkeypatch):
    i = install
    monkeypatch.setattr(gcp_deploy, "PROJECT_ROOT", i.staged)
    monkeypatch.setattr(gcp_deploy, "build_frontend", lambda: i.events.append("build"))
    _write(i.staged, "app.yaml", b"AWS_REGION")
    assert i.deploy(staged=None) == i.live["url"]
    assert i.events.count("build") == 1 and i.events[0] == "build"
    assert i.files.tree(i.source)["app.yaml"] == (i.staged / "app.gcp.yaml").read_bytes()


def test_a_deploy_checks_each_write_and_uninstall_accepts_the_exact_receipt(install):
    i = install
    assert i.deploy() == i.live["url"]
    assert i.events[::2] == ["check"] * (len(i.events) // 2)
    assert i.events[1] == "record"
    assert i.events[1::2][-4:] == ["scope", "publish", "bind", "deploy"]
    expected = {name: (i.staged / name).read_bytes()
                for name in ("app.py", "app.yaml", INDEX, f"{ASSETS}/new.js")}
    expected["build-info.json"] = (json.dumps(i.stamp) + "\n").encode()
    assert i.files.tree(i.source) == expected
    assert json.loads(i.receipt.read_text()) == {
        "installation_id": i.manifest.installation_id, "run_id": i.manifest.run_id,
        "name": "test-app", "client_id": "app-client", "path": i.source, "files": _hashes(expected),
    }
    assert i.receipt.stat().st_mode & 0o777 == 0o600
    assert gcp_uninstall._remove_app_source(i.workspace, i.generation, i.manifest,
                                            i.record, i.source)
    assert i.source not in i.files.folders


def _legacy(i):
    snapshot = "/Workspace/Users/operator@example.com/.snapshots/first"
    i.live["active_deployment"] = {
        "mode": "SNAPSHOT", "source_code_path": i.source.removeprefix("/Workspace"),
        "deployment_artifacts": {"source_code_path": snapshot},
    }
    old = {"app.py": b"old", "app.yaml": (i.staged / "app.yaml").read_bytes(),
           "build-info.json": json.dumps({**i.stamp, "commit": "b" * 40}).encode(),
           INDEX: b'<script src="/assets/old.js"></script>', f"{ASSETS}/old.js": b"old bundle",
           "tests/test_gcp_deploy.py": b"old tests"}
    i.files.seed(i.source, old)
    i.files.seed(snapshot, old)
    return snapshot, old


@pytest.mark.parametrize("stop", ["delete", "upload"])
def test_v140_snapshot_upgrade_resumes_after_a_partial_sync(install, monkeypatch, stop):
    i = install
    snapshot, old = _legacy(i)
    mutation = getattr(i.files, stop)

    def interrupt(*args, **kwargs):
        mutation(*args, **kwargs)
        raise TimeoutError("lost the reply")

    monkeypatch.setattr(i.files, stop, interrupt)
    with pytest.raises(TimeoutError):
        i.deploy()
    assert i.events[1] == "record" and "deploy" not in i.events
    hashes = json.loads(i.receipt.read_text())["files"]
    assert _hashes(i.files.tree(i.source)).items() <= hashes.items()
    if stop == "delete":
        assert hashes == _hashes(old)
    monkeypatch.setattr(i.files, stop, mutation)
    i.stamp["deployed_at"] = "2026-11-21T00:00:00Z"
    assert i.deploy() == i.live["url"]
    assert i.events[::2] == ["check"] * (len(i.events) // 2)
    assert i.files.tree(snapshot) == old
    current = i.files.tree(i.source)
    assert current["app.py"] == b"new" and current[f"{ASSETS}/new.js"] == b"bundle"
    assert f"{ASSETS}/old.js" not in current and f"{i.source}/tests" not in i.files.folders
    assert json.loads(i.receipt.read_text())["files"] == _hashes(current)


@pytest.mark.parametrize("conflict", [
    "foreign", "edited", "folder", "same-source", "wrong-source", "client", "auto-sync", "no-app",
])
def test_no_adoption_or_publishing_without_provenance(install, conflict):
    i = install
    snapshot, _ = _legacy(i)
    active = i.live["active_deployment"]
    if conflict == "foreign":
        i.files.seed(i.source, {f"{ASSETS}/new.js": b"bundle"})  # even if we'd ship it
    elif conflict == "edited":
        i.files.seed(i.source, {"app.py": b"new"})
    elif conflict == "folder":
        i.files.folders.add(f"{i.source}/private")
    elif conflict == "same-source":
        active["deployment_artifacts"]["source_code_path"] = i.source
    elif conflict == "wrong-source":
        active["source_code_path"] = snapshot
    elif conflict == "client":
        i.live["service_principal_client_id"] = "another"
    elif conflict == "auto-sync":
        active["mode"] = "AUTO_SYNC"
    else:
        del i.live["active_deployment"]
    with pytest.raises(GcpDeployError):
        i.deploy()
    assert not i.events and not i.receipt.exists()


@pytest.mark.parametrize("conflict", ["run", "bad-file", "unknown", "changed"])
def test_a_redeploy_cannot_replace_a_bad_receipt_or_bless_mutable_contents(install, conflict):
    i = install
    i.deploy()
    i.events.clear()
    receipt = json.loads(i.receipt.read_text())
    if conflict == "run":
        receipt["run_id"] = "another-run"
    elif conflict == "bad-file":
        receipt["files"]["../other"] = "f" * 64
    elif conflict == "unknown":
        i.files.seed(i.source, {"notes.txt": b"foreign file"})
    else:
        i.files.seed(i.source, {"app.py": b"modified"})
    i.receipt.write_text(json.dumps(receipt))
    with pytest.raises(GcpDeployError):
        i.deploy()
    assert not i.events and json.loads(i.receipt.read_text()) == receipt


def test_a_lost_lease_stops_before_publishing_the_manifest(install):
    i = install

    def check():
        if "scope" in i.events:
            raise RuntimeError("lease lost")

    with pytest.raises(RuntimeError, match="lease lost"):
        i.deploy(check=check)
    assert i.events[-1] == "scope"
    assert i.deploy(client_id="") == i.live["url"]


def test_a_successful_upload_is_not_proof_of_the_bytes_received(install, monkeypatch):
    i = install
    upload = i.files.upload

    def corrupt(path, data, **kwargs):
        upload(path, b"wrong" if path.endswith("index.html") else data, **kwargs)

    monkeypatch.setattr(i.files, "upload", corrupt)
    with pytest.raises(GcpDeployError, match="contents changed"):
        i.deploy()
    assert "publish" not in i.events and "deploy" not in i.events
    assert json.loads(i.receipt.read_text())["files"][INDEX] != hashlib.sha256(b"wrong").hexdigest()
