"""Deploy the GCP App from a scoped, receipted workspace tree.

The App gets READ on just the sealed manifest. The runtime resolves the AlloyDB login
directly in Secret Manager; the deploy never receives it.
"""

from __future__ import annotations

import hashlib
import json
import re
import shutil
import subprocess
import tempfile
from collections.abc import Callable, Iterable
from datetime import UTC, datetime
from pathlib import Path
from typing import Any

from . import gcp_uninstall
from .gcp_lifecycle import Generation, _private
from .manifest import PROJECT_ROOT, DemoManifest

MANIFEST_SECRET = "anti-demo-manifest-json"
_INDEX = "frontend/dist/index.html"
_MUSIC = "frontend/dist/music.html"
_ASSET = r"[A-Za-z0-9_-]+\.(?:js|css|png|svg|woff2?)"
_ASSET_LINK = re.compile(rf"""(?:assets/|\./)({_ASSET})(?=["'`?#)])""")


class GcpDeployError(RuntimeError):
    """The deploy stopped on something it names."""


def secret_scope_name(app_name: str, run_id: str) -> str:
    return f"{app_name}-{run_id}"


def _run(args: list[str], *, timeout: float = 600) -> subprocess.CompletedProcess[str]:
    result = subprocess.run(args, capture_output=True, text=True, timeout=timeout, check=False)
    if result.returncode != 0:
        tail = "\n".join(f"{result.stdout}\n{result.stderr}".strip().splitlines()[-4:])
        raise GcpDeployError(f"{' '.join(args[:3])} failed: {tail}")
    return result


def _no_check() -> None:
    pass


def publish_manifest(
    workspace: Any, scope: str, manifest: DemoManifest, *, check: Callable[[], None] = _no_check,
) -> None:
    existing = {item.name for item in workspace.secrets.list_scopes()}
    if scope not in existing:
        print(f"CREATE secret scope {scope}", flush=True)
        check()
        workspace.secrets.create_scope(scope)
    check()
    workspace.secrets.put_secret(scope, MANIFEST_SECRET,
                                 string_value=manifest.model_dump_json(exclude_none=True))
    print(f"OK    the manifest is in {scope}", flush=True)


def bind_resources(
    workspace: Any, app_name: str, scope: str, *, check: Callable[[], None] = _no_check,
) -> None:
    from databricks.sdk.service.apps import (
        App,
        AppResource,
        AppResourceSecret,
        AppResourceSecretSecretPermission,
    )

    manifest = AppResource(name=MANIFEST_SECRET, secret=AppResourceSecret(
        scope=scope, key=MANIFEST_SECRET, permission=AppResourceSecretSecretPermission.READ))
    check()
    workspace.apps.update(app_name, App(name=app_name, resources=[manifest]))
    print(f"OK    the App's resources are bound to {scope}", flush=True)


def build_frontend(root: Path = PROJECT_ROOT) -> None:
    """The bundle the App serves, built from this tree, as bootstrap.sh builds it."""

    frontend = root / "frontend"
    if not (frontend / "node_modules").is_dir():
        print("BUILD frontend dependencies (npm ci)", flush=True)
        _run(["npm", "ci", "--prefix", str(frontend)], timeout=1200)
    print("BUILD frontend (npm run build)", flush=True)
    _run(["npm", "run", "build", "--prefix", str(frontend)], timeout=1200)


def _tracked(root: Path) -> set[str]:
    try:
        result = subprocess.run(["git", "ls-files", "-z"], cwd=root, capture_output=True,
                                check=True, text=True, timeout=60)
    except (OSError, subprocess.SubprocessError) as error:
        raise GcpDeployError("Cannot identify the tracked App files; use a Git checkout") from error
    return set(result.stdout.split("\0")) - {""}


def _bundle(root: Path, *, prebuilt: bool) -> dict[str, bytes]:
    """Only release paths, even for a caller-provided stage. Never glob the working tree."""

    from .gcp_round5_runner import installed_files

    if root.is_symlink():
        raise GcpDeployError("The App source directory is a symbolic link")
    root = root.resolve(strict=True)

    def path(name: str) -> Path:
        candidate = root / name
        if candidate.resolve() != candidate:
            raise GcpDeployError(f"Symbolic link in the App source: {name}")
        if candidate.exists() and not candidate.is_file():
            raise GcpDeployError(f"Not a regular App source file: {name}")
        return candidate

    if not path(_INDEX).is_file():
        raise GcpDeployError("frontend/dist is not built: run 'npm ci && npm run build' in "
                             "frontend/ first")
    checkout = not prebuilt and (root / ".git").exists()
    tracked = _tracked(root if checkout else PROJECT_ROOT)
    if "app.gcp.yaml" not in tracked:
        raise GcpDeployError("The GCP App configuration is not tracked")
    files = {"app.yaml": path("app.yaml" if prebuilt else "app.gcp.yaml").read_bytes()}
    staged = files["app.yaml"].decode("utf-8")
    for marker, cloud in (("AWS_", "an AWS"), ("AZURE_", "an Azure"), ("ARM_", "an Azure")):
        if marker in staged:
            raise GcpDeployError(f"the staged app.yaml binds {cloud} setting")
    if "GOOGLE_APPLICATION_CREDENTIALS" in staged or "GOOGLE_CREDENTIALS" in staged:
        raise GcpDeployError("the staged app.yaml binds a Google key; the App's identity is its "
                             "Unity Catalog service credential")

    # Round 5 hashes the installed runner contract at runtime, including the shell wrappers.
    runtime = {"app.py", "pyproject.toml", "uv.lock", "config/personas.json",
               "sql/003_add_delivery_instructions.sql", "sql/round5_receipt_least_privilege.sql",
               *(f"runner/{name}" for name in installed_files())}
    if checkout and not runtime <= tracked:
        raise GcpDeployError("One or more required App runtime files are not tracked")
    for name in sorted(tracked):
        if name in runtime or re.fullmatch(r"server/(?:gcp_spark_jobs/)?\w+\.py", name):
            source = path(name)
            if source.is_file():
                files[name] = source.read_bytes()
            elif checkout or prebuilt:
                raise GcpDeployError(f"Missing App runtime file: {name}")

    # Vite emits both HTML entries, absolute /assets/ URLs and relative chunk imports.
    # Follow those references, not stale chunks or incidental files in the ignored dist/.
    pending = [_INDEX]
    if path(_MUSIC).is_file():
        pending.append(_MUSIC)
    while pending:
        name = pending.pop()
        if name in files:
            continue
        source = path(name)
        if not source.is_file():
            raise GcpDeployError(f"Missing built frontend asset: {name}")
        files[name] = source.read_bytes()
        if name.endswith((".html", ".js", ".css")):
            for asset in _ASSET_LINK.findall(files[name].decode("utf-8")):
                pending.append(f"frontend/dist/assets/{asset}")
    return files


def stage_source(root: Path = PROJECT_ROOT) -> Path:
    """Stage the GCP bundle. The caller owns the returned directory's temporary parent."""

    files = _bundle(root, prebuilt=False)
    stage = Path(tempfile.mkdtemp(prefix="anti-demo-gcp-stage-"))
    target = stage / "src"
    try:
        for name, contents in files.items():
            (target / name).parent.mkdir(parents=True, exist_ok=True)
            (target / name).write_bytes(contents)
        return target
    except BaseException:
        shutil.rmtree(stage, ignore_errors=True)
        raise


def build_stamp(root: Path = PROJECT_ROOT) -> dict[str, object] | None:
    commit = subprocess.run(["git", "rev-parse", "HEAD"], cwd=root, capture_output=True,
                            text=True, check=False).stdout.strip()
    if len(commit) != 40:
        return None
    status = subprocess.run(["git", "--no-optional-locks", "status", "--porcelain",
                             "--untracked-files=no"],
                            cwd=root, capture_output=True, text=True, check=False)
    if status.returncode:
        raise GcpDeployError("Cannot establish whether the App checkout is clean")
    return {"commit": commit, "dirty": bool(status.stdout.strip()),
            "deployed_at": datetime.now(UTC).strftime("%Y-%m-%dT%H:%M:%SZ")}


def check_revision(stamp: dict[str, object] | None) -> dict[str, object]:
    """Never label an earlier stage with the HEAD found after a long runner upgrade."""

    current = build_stamp()
    if (not stamp or not current or current["commit"] != stamp["commit"]
            or current["dirty"] != stamp["dirty"]):
        raise GcpDeployError("App checkout changed after staging or has no verifiable revision")
    return current.copy()


def _folders(names: Iterable[str]) -> set[str]:
    return {str(p) for name in names for p in Path(name).parents if p != Path(".")}


def _digest(workspace: Any, source: str, name: str) -> str:
    digest = hashlib.sha256()
    with workspace.workspace.download(f"{source}/{name}") as stream:
        while chunk := stream.read(1024 * 1024):
            digest.update(chunk)
    return digest.hexdigest()


def _saved_hashes(receipt: Path, identity: dict[str, Any]) -> dict[str, str] | None:
    if not gcp_uninstall._generation_file(receipt):
        return None
    try:
        saved = json.loads(receipt.read_text(encoding="utf-8"),
                           object_pairs_hook=gcp_uninstall._unique_object)
    except (ValueError, OSError) as error:
        raise GcpDeployError("Cannot read app-source.json; restore the original record") from error
    if (not isinstance(saved, dict) or any(saved.get(k) != v for k, v in identity.items())
            or not isinstance(saved.get("files"), dict) or not saved["files"]):
        raise GcpDeployError("app-source.json does not match this installation")
    for name, digest in saved["files"].items():
        if ({"", ".", ".."}.intersection(name.split("/")) or re.search(r"[%\\\x00-\x1f]", name)
                or not isinstance(digest, str) or not re.fullmatch("[0-9a-f]{64}", digest)):
            raise GcpDeployError("Invalid file in app-source.json")
    return saved["files"]


def _snapshot_hashes(
    workspace: Any, source: str, active: dict[str, Any], files: set[str],
) -> dict[str, str]:
    """v1.4.0 copied much of the checkout. Compare it with the App's actual deployed
    snapshot, not the new checkout and never just the mutable workspace source."""

    artifact = gcp_uninstall._value(active.get("deployment_artifacts"), "source_code_path")
    snapshot = gcp_uninstall._workspace_path(artifact or "")
    if (active.get("mode") != "SNAPSHOT"
            or gcp_uninstall._value(active.get("status"), "state") not in (None, "SUCCEEDED")
            or not snapshot.startswith("/Workspace/")
            or {"", ".", ".."}.intersection(snapshot.split("/")[1:])
            or re.search(r"[%\\\x00-\x1f]", snapshot) or source == snapshot
            or source.startswith(f"{snapshot}/") or snapshot.startswith(f"{source}/")
            or not gcp_uninstall._source_present(workspace, snapshot)):
        raise GcpDeployError("No verified active App snapshot for the existing source")
    deployed, _ = gcp_uninstall._source_tree(workspace, snapshot)
    known = _tracked(PROJECT_ROOT) - {"app.gcp.yaml", "app.azure.yaml"}
    known.update({"build-info.json", _INDEX, _MUSIC})
    if not {"app.yaml", _INDEX} <= files <= deployed:
        raise GcpDeployError("Cannot match the legacy App source to its active snapshot")
    for name in files:
        asset = re.fullmatch(f"frontend/dist/assets/{_ASSET}", name)
        if (any(part.startswith((".anti-demo", ".env")) for part in name.split("/"))
                or (name not in known and not asset)):
            raise GcpDeployError("Unrecognized file in the legacy App source")
    return {name: _digest(workspace, snapshot, name) for name in files}


def _sync_source(
    workspace: Any, generation: Generation, identity: dict[str, Any], active: dict[str, Any],
    bundle: dict[str, bytes], check: Callable[[], None],
) -> None:
    """Keep one valid uninstall receipt across either side of an interrupted sync.

    A fresh `sync --full` doesn't prune old bundles and can overwrite foreign files.
    Retire only verified differences under the old receipt. Then *both* the kept files
    and any subset of create-only uploads are covered by the new receipt.
    """

    from databricks.sdk.service.workspace import ImportFormat

    source = identity["path"]
    receipt = gcp_uninstall._source_record(generation)
    prior = _saved_hashes(receipt, identity)
    hashes = {name: hashlib.sha256(data).hexdigest() for name, data in bundle.items()}
    wanted = _folders(hashes)

    def record(values: dict[str, str]) -> None:
        gcp_uninstall._generation_file(receipt.with_suffix(receipt.suffix + ".tmp"))
        check()
        _private(receipt, json.dumps({**identity, "files": values}, sort_keys=True) + "\n")

    def verify(name: str, expected: str) -> None:
        if _digest(workspace, source, name) != expected:
            raise GcpDeployError(f"Databricks App source contents changed: {name}")

    keep, folders = set(), set()
    if gcp_uninstall._source_present(workspace, source):
        files, folders = gcp_uninstall._source_tree(workspace, source)
        old = prior or _snapshot_hashes(workspace, source, active, files)
        if not files <= old.keys() or not folders <= _folders(old):
            raise GcpDeployError("Unexpected contents in the Databricks App source")
        for name in files:
            verify(name, old[name])
        if prior is None:
            record(old)
        keep = {name for name in files if old[name] == hashes.get(name)}
        for name in sorted(files - keep):
            verify(name, old[name])
            check()
            workspace.workspace.delete(f"{source}/{name}", recursive=False)
        for folder in sorted(folders - wanted, key=lambda p: p.count("/"), reverse=True):
            check()
            workspace.workspace.delete(f"{source}/{folder}", recursive=False)
        if gcp_uninstall._source_tree(workspace, source) != (keep, folders & wanted):
            raise GcpDeployError("The App source changed during sync; retry after verification")

    if prior != hashes:
        record(hashes)
    for folder in sorted(wanted - folders):
        check()
        workspace.workspace.mkdirs(f"{source}/{folder}")
    for name in sorted(hashes.keys() - keep):
        check()
        workspace.workspace.upload(f"{source}/{name}", bundle[name], format=ImportFormat.RAW,
                                   overwrite=False)

    if (not gcp_uninstall._source_present(workspace, source)
            or gcp_uninstall._source_tree(workspace, source) != (set(hashes), wanted)):
        raise GcpDeployError("The synced App source differs from the staged release")
    for name, digest in hashes.items():
        verify(name, digest)


def deploy(
    workspace: Any,
    *,
    profile: str,
    app_name: str,
    manifest: DemoManifest,
    principal: str,
    staged: Path | None = None,
    staged_revision: dict[str, object] | None = None,
    generation: Generation | None = None,
    client_id: str = "",
    check: Callable[[], None] | None = None,
) -> str:
    """Sync, publish, bind and deploy. Return the URL. A supplied stage is caller-owned."""

    if check is None:
        check = _no_check
    generation = generation or Generation()
    record = gcp_uninstall.read_app_record(manifest, generation)
    client_id = client_id or record.get("client_id", "")
    if (not client_id or record.get("name") != app_name or record.get("client_id") != client_id
            or principal != manifest.databricks.user or profile != manifest.databricks.profile):
        raise GcpDeployError("Deployment target disagrees with app.json or the manifest")
    remote = gcp_uninstall.app_source_path(manifest, app_name)
    identity = {"installation_id": manifest.installation_id, "run_id": manifest.run_id,
                "name": app_name, "client_id": client_id, "path": remote}

    def live_app() -> dict[str, Any]:
        app = workspace.apps.get(app_name)
        live = app.as_dict() if hasattr(app, "as_dict") else app
        if gcp_uninstall.app_client_id(app_name, live) != client_id:
            raise GcpDeployError("Databricks App has a different client ID")
        active = live.get("active_deployment")
        if live.get("pending_deployment") or (active and (
                active.get("mode") != "SNAPSHOT" or gcp_uninstall._workspace_path(
                    gcp_uninstall._value(active, "source_code_path")) != remote)):
            raise GcpDeployError("Databricks App has a pending deployment or a different source")
        return live

    if staged is None:
        staged_revision = build_stamp()
        build_frontend()
    bundle = _bundle(staged or PROJECT_ROOT, prebuilt=staged is not None)
    stamp = check_revision(staged_revision)
    bundle["build-info.json"] = (json.dumps(stamp) + "\n").encode()
    app = live_app()
    if (app.get("compute_status") or {}).get("state") == "STOPPED":
        # Resume even if the previous attempt sealed both runners and then stopped
        # before deploying. The previous snapshot still needs its original bindings.
        check()
        workspace.apps.start(app_name).result()
        app = live_app()
        if (app.get("compute_status") or {}).get("state") != "ACTIVE":
            raise GcpDeployError("App compute did not become active")
    active = app.get("active_deployment") or {}
    print(f"SYNC  the source to {remote}", flush=True)
    _sync_source(workspace, generation, identity, active, bundle, check)
    check_revision(stamp)
    if (live_app().get("active_deployment") or {}).get("deployment_id") != active.get(
            "deployment_id"):
        raise GcpDeployError("Another App deployment replaced the snapshot during sync")
    scope = secret_scope_name(app_name, manifest.run_id)
    publish_manifest(workspace, scope, manifest, check=check)
    bind_resources(workspace, app_name, scope, check=check)
    print(f"DEPLOY Databricks App {app_name}", flush=True)
    check()
    _run(["databricks", "apps", "deploy", app_name, "--source-code-path", remote, "-p", profile],
         timeout=2400)
    return str(live_app().get("url") or "")
