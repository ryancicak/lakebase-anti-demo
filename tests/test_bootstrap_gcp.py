"""bootstrap.sh on a GCP workspace: the GCP installer, with no AWS or Azure tool, value or call.

The one command is the same on every cloud (`./bootstrap.sh --apply --deploy-app --yes`), and a
`gcp.databricks.com` host hands the run to `./antidemo gcp-setup` before anything AWS's runs.
Copies of bootstrap.sh run here against stubs: `aws` and `az` are absent from PATH, `gcloud` is a
stub, and `./antidemo` only records how it was called.
"""

from __future__ import annotations

import shutil
import subprocess
from pathlib import Path

import pytest
from test_bootstrap_stub_harness import SYSTEM_PATH_DIRS, _sanitised_system_path

REPO = Path(__file__).resolve().parent.parent
GCP_TOOLS = ("uv", "node", "npm", "databricks", "gcloud", "terraform", "python3", "jq")
ENV = (
    "DATABRICKS_HOST=https://0000000000000000.0.gcp.databricks.com\n"
    "DATABRICKS_PROFILE=anti-demo-gcp-test\n"
    "DATABRICKS_WAREHOUSE_ID=0123456789abcdef\n"
    "GCP_PROJECT=example-project\n"
    "GCP_POLICY_LABELS=team=demo\n"
)


def run(tmp_path: Path, env_text: str, *, ambient: dict[str, str] | None = None):
    tree, bin_dir = tmp_path / "tree", tmp_path / "bin"
    (tree / ".venv" / "bin").mkdir(parents=True)
    bin_dir.mkdir()
    shutil.copy2(REPO / "bootstrap.sh", tree / "bootstrap.sh")
    record = tmp_path / "antidemo-calls"
    launcher = tree / "antidemo"
    launcher.write_text(
        "#!/usr/bin/env bash\n"
        f"printf '%s\\n' \"$*\" >> {record}\n"
        f"env | sort > {tmp_path / 'antidemo-env'}\n", encoding="utf-8")
    launcher.chmod(0o755)
    python = tree / ".venv" / "bin" / "python"
    python.write_text("#!/usr/bin/env bash\nexit 0\n", encoding="utf-8")
    python.chmod(0o755)
    for tool in GCP_TOOLS:
        shim = bin_dir / tool
        if tool == "python3":
            # The real interpreter: bootstrap reads its inputs with it before the dispatch.
            shim.symlink_to(shutil.which("python3") or "/usr/bin/python3")
            continue
        shim.write_text("#!/usr/bin/env bash\nexit 0\n", encoding="utf-8")
        shim.chmod(0o755)
    path = f"{bin_dir}:{_sanitised_system_path(tmp_path, SYSTEM_PATH_DIRS)}"
    assert shutil.which("aws", path=path) is None, "aws must be absent for these runs"
    assert shutil.which("az", path=path) is None, "az must be absent for these runs"
    (tmp_path / "env").write_text(env_text, encoding="utf-8")
    result = subprocess.run(
        [shutil.which("bash") or "bash", str(tree / "bootstrap.sh"), "--apply", "--deploy-app",
         "--yes", "--env-file", str(tmp_path / "env")],
        cwd=tree, env={"PATH": path, "HOME": str(tmp_path), **(ambient or {})},
        stdin=subprocess.DEVNULL, capture_output=True, text=True, timeout=120)
    calls = record.read_text(encoding="utf-8").splitlines() if record.exists() else []
    handed = (tmp_path / "antidemo-env").read_text() if (tmp_path / "antidemo-env").exists() else ""
    return result, calls, handed


@pytest.mark.skipif(shutil.which("bash") is None, reason="bash is not on PATH")
def test_a_gcp_workspace_is_handed_to_the_gcp_installer_with_no_aws_or_azure_tool(tmp_path):
    result, calls, handed = run(tmp_path, ENV, ambient={"AWS_PROFILE": "someone-elses",
                                                        "AZURE_TENANT_ID": "someone-elses",
                                                        "ARM_SUBSCRIPTION_ID": "someone-elses"})
    output = result.stdout + result.stderr
    assert result.returncode == 0, output
    assert calls == ["gcp-setup"]
    assert "installing the GCP edition" in output
    assert "gcloud" in output
    # Ambient AWS and Azure settings aren't handed on, and the GCP settings are.
    assert "AWS_PROFILE=" not in handed
    assert "AZURE_TENANT_ID=" not in handed
    assert "ARM_SUBSCRIPTION_ID=" not in handed
    assert "GCP_PROJECT=example-project" in handed
    assert "GCP_POLICY_LABELS=team=demo" in handed
    assert "DATABRICKS_WAREHOUSE_ID=0123456789abcdef" in handed


@pytest.mark.skipif(shutil.which("bash") is None, reason="bash is not on PATH")
def test_an_aws_value_in_a_gcp_env_file_is_named_and_refused(tmp_path):
    result, calls, _ = run(tmp_path, ENV + "AWS_ACCESS_KEY_ID=AKIASTUB\n")
    output = result.stdout + result.stderr
    assert result.returncode != 0
    assert "remove AWS_ACCESS_KEY_ID" in output
    assert calls == []


@pytest.mark.skipif(shutil.which("bash") is None, reason="bash is not on PATH")
def test_an_azure_value_in_a_gcp_env_file_is_named_and_refused(tmp_path):
    result, calls, _ = run(tmp_path, ENV + "AZURE_SUBSCRIPTION_ID=00000000-1111-2222-3333-4444\n")
    output = result.stdout + result.stderr
    assert result.returncode != 0
    assert "remove AZURE_SUBSCRIPTION_ID" in output
    assert calls == []


def test_the_gcp_env_example_names_the_four_inputs_and_no_other_clouds_value():
    text = (REPO / "docs" / "bootstrap.gcp.env.example").read_text(encoding="utf-8")
    live = [line for line in text.splitlines() if line and not line.startswith("#")]
    assert [line.split("=", 1)[0] for line in live] == [
        "DATABRICKS_HOST", "DATABRICKS_PROFILE", "DATABRICKS_WAREHOUSE_ID", "GCP_PROJECT"]
    assert "DATABRICKS_HOST=https://0000000000000000.0.gcp.databricks.com" in live
    assert "AWS_" not in text.replace("No AWS_* or AZURE_*", "")
    assert "AZURE_" not in text.replace("No AWS_* or AZURE_*", "")
    assert "GOOGLE_APPLICATION_CREDENTIALS" not in text
    for optional in ("GCP_ZONE", "GCP_POLICY_LABELS", "GCP_LEASE_DATE_LABEL", "ANTI_DEMO_OWNER",
                     "ANTI_DEMO_OPERATOR_IP", "DATABRICKS_APP_NAME"):
        assert f"# {optional}=" in text, optional
