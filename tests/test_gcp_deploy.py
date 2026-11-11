"""server/gcp_deploy.py and app.gcp.yaml: the App's secrets, resources and staged source bind no
AWS or Azure setting and no Google key. Nothing here reaches Databricks."""

from __future__ import annotations

import shutil
from pathlib import Path
from types import SimpleNamespace
from typing import Any

import pytest
import yaml
from test_manifest_v9 import gcp_manifest

from server import gcp_lifecycle
from server.gcp_deploy import (
    ADMIN_PASSWORD_ENV,
    ADMIN_PASSWORD_SECRET,
    MANIFEST_SECRET,
    GcpDeployError,
    bind_resources,
    publish_secrets,
    secret_scope_name,
    stage_source,
)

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


def test_the_scope_holds_the_manifest_and_the_password_and_is_made_once() -> None:
    manifest = gcp_manifest()
    secrets = Secrets()
    workspace = SimpleNamespace(secrets=secrets)
    scope = secret_scope_name("lakebase-anti-demo", manifest.run_id)
    assert scope == "lakebase-anti-demo-gcp-20261109-test"
    publish_secrets(workspace, scope, manifest, "Sw0rdfish-Aa1-")
    publish_secrets(workspace, scope, manifest, "Sw0rdfish-Aa1-")
    assert secrets.scopes == [scope]
    assert secrets.values[(scope, ADMIN_PASSWORD_SECRET)] == "Sw0rdfish-Aa1-"
    assert '"cloud":"gcp"' in secrets.values[(scope, MANIFEST_SECRET)]
    assert "aws" not in secrets.values[(scope, MANIFEST_SECRET)].split('"cloud":"gcp"')[0][-20:]


def test_the_app_is_bound_to_exactly_the_two_secrets_read_only() -> None:
    apps = Apps()
    bind_resources(SimpleNamespace(apps=apps), "lakebase-anti-demo", "scope-x")
    (name, app), = apps.updates
    assert name == "lakebase-anti-demo"
    bound = {(resource.secret.scope, resource.secret.key, resource.secret.permission.value)
             for resource in app.resources}
    assert bound == {("scope-x", MANIFEST_SECRET, "READ"),
                     ("scope-x", ADMIN_PASSWORD_SECRET, "READ")}


def test_the_password_secret_is_named_once_for_the_installer_and_the_deploy() -> None:
    assert ADMIN_PASSWORD_SECRET == gcp_lifecycle.ADMIN_PASSWORD_SECRET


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
        assert "alloydb-admin-password" in text
        # The Apps API binds each secret as a resource of the same name, 2 to 30 characters.
        assert all(len(key) <= 30 for key in (MANIFEST_SECRET, ADMIN_PASSWORD_SECRET))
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


def test_the_gcp_app_yaml_binds_the_manifest_and_the_password_and_nothing_else() -> None:
    document = yaml.safe_load((REPO / "app.gcp.yaml").read_text(encoding="utf-8"))
    env = {item["name"]: item for item in document["env"]}
    assert env["ANTI_DEMO_MANIFEST_JSON"]["valueFrom"] == MANIFEST_SECRET
    assert env[ADMIN_PASSWORD_ENV]["valueFrom"] == ADMIN_PASSWORD_SECRET
    bound = {name for name, item in env.items() if "valueFrom" in item}
    assert bound == {"ANTI_DEMO_MANIFEST_JSON", ADMIN_PASSWORD_ENV}
    assert not any(name.startswith(("AWS_", "AZURE_", "ARM_", "GOOGLE_")) for name in env)
    assert env["ANTI_DEMO_ENV"]["value"] == "databricks-app"
    # The same command and uv settings as the other editions' App files.
    azure = yaml.safe_load((REPO / "app.azure.yaml").read_text(encoding="utf-8"))
    assert document["command"] == azure["command"]
    for name in ("UV_CONCURRENT_DOWNLOADS", "UV_HTTP_TIMEOUT", "UV_COMPILE_BYTECODE"):
        assert env[name]["value"] == {item["name"]: item for item in azure["env"]}[name]["value"]
