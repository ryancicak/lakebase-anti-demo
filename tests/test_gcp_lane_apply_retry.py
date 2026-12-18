"""server/gcp_lifecycle.py: a lane apply that failed or was cut off is applied again.

The second apply's variables (the r4, r5 and r6 clusters, the two Round 5 runners and Datastream's
addresses) are merged into the generation's tfvars before Terraform runs. A run that stopped inside
that apply leaves them merged, so the next run's merge changes nothing; what says the apply is still
owed is the record of the last apply that finished, which covers the variables as well as
`infra/gcp`'s files.

Nothing here reaches Google, Databricks or Terraform: `Terraform.apply` and `Terraform.outputs` are
scripted over a state that moves only when an apply finishes, and every step after the apply is
recorded rather than done. Identifiers are placeholders and addresses documentation space
(RFC 5737).
"""

from __future__ import annotations

import json
import os
import subprocess
from collections.abc import Callable
from pathlib import Path
from types import SimpleNamespace
from typing import Any

import pytest
from test_gcp_manifest import manifest as gcp_section
from test_manifest_v9 import gcp_manifest

from server import (
    gcp_deploy,
    gcp_lanes_setup,
    gcp_lifecycle,
    gcp_round5_runner,
    gcp_round5_setup,
    lifecycle,
)
from server.gcp_lifecycle import (
    GcpInputs,
    GcpSetup,
    GcpSetupError,
    Generation,
    Terraform,
    infra_applied,
    merge_terraform_vars,
    record_infra_applied,
)
from server.manifest import DemoManifest, save_manifest

OPERATOR = "operator@example.com"
#: What the first apply (`_provision`'s) was given: r2 and r3, and no Round 5 runner.
FIRST_APPLY: dict[str, Any] = {"project": "example-project", "region": "us-west1",
                               "zone": "us-west1-b", "rounds": ["r2", "r3"],
                               "round5_runner_count": 0}
#: What `gcp_lanes_setup.lanes_terraform_vars` asks for; the run adds r5 and the runners.
LANES: dict[str, Any] = {"rounds": ["r2", "r3", "r4", "r6"],
                         "datastream_cidrs": ["203.0.113.1/32", "203.0.113.2/32"]}
ALL_CLUSTERS = ["r2", "r3", "r4", "r5", "r6"]
RUNNERS = ["runner-0", "runner-1"]
#: A refusal no retry gets past, so the run stops on it: the runners' machine quota is full. Its
#: remedy (`_remedy`) is to raise the quota and run the same command again.
QUOTA_FULL = ("terraform apply failed: Error: Error creating instance: googleapi: Error 403: Quota "
              "'C3_CPUS' exceeded. Limit: 8.0 in region us-west1., quotaExceeded")


class Infra:
    """`infra/gcp` as `Terraform.apply` and `Terraform.outputs` reach it. Each apply is given the
    generation's tfvars as they stand; while `failures` lasts it raises the next one and the state
    keeps what the last finished apply left. The outputs are that state's: a cluster for each round
    it applied, a runner for each one it counted."""

    def __init__(self, generation: Generation, failures: list[BaseException]) -> None:
        self.generation = generation
        self.failures = list(failures)
        self.state: dict[str, Any] = json.loads(generation.tfvars.read_text(encoding="utf-8"))
        self.applies: list[dict[str, Any]] = []

    def apply(self) -> None:
        given = json.loads(self.generation.tfvars.read_text(encoding="utf-8"))
        self.applies.append(given)
        if self.failures:
            raise self.failures.pop(0)
        self.state = given

    def outputs(self) -> dict[str, Any]:
        runners = {f"runner-{number}": {"name": f"example-runner-{number}"}
                   for number in range(int(self.state["round5_runner_count"]))}
        return {"alloydb_clusters": {"value": {key: {"cluster_id": f"example-{key}"}
                                               for key in self.state["rounds"]}},
                "round5_runners": {"value": runners}}


def inputs() -> GcpInputs:
    return GcpInputs(databricks_profile="anti-demo-gcp-test", project_id="example-project",
                     owner=OPERATOR, operator_cidr="192.0.2.10/32",
                     warehouse_id="0123456789abcdef")


def installed(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, failures: list[BaseException],
) -> tuple[GcpSetup, Infra, list[tuple[str, list[str]]]]:
    """A READY installation whose first apply finished (r2 and r3, recorded as `_provision` records
    it), with Unity Catalog sealed, the restore proven and no AlloyDB lane sealed. Returns the
    setup, the scripted `infra/gcp`, and what the lanes' and Round 5's installers were handed."""

    import databricks.sdk

    generation = Generation(tmp_path / ".anti-demo-gcp")
    generation.ensure()
    generation.admin_password.write_text("Sw0rdfishSw0rdfishSw0rdfishAa1-\n", encoding="utf-8")
    generation.tfvars.write_text(json.dumps(FIRST_APPLY, indent=2) + "\n", encoding="utf-8")
    record_infra_applied(generation)
    generation.restore_proof.write_text("{}\n", encoding="utf-8")
    manifest = gcp_manifest(gcp=gcp_section(unity_catalog={
        "storage_credential": "anti_demo_x_uc", "catalog": "catalog",
        "app_service_credential": "anti_demo_x_app",
        "external_locations": {"r4_source": "anti_demo_x_r4_source"}}))
    manifest.databricks.user = OPERATOR
    save_manifest(manifest, generation.manifest)

    infra = Infra(generation, failures)
    seen: list[tuple[str, list[str]]] = []

    def install_lanes(setup: Any, sealed: DemoManifest, outputs: Any, **_: Any) -> DemoManifest:
        seen.append(("lanes", sorted(outputs["alloydb_clusters"]["value"])))
        return sealed

    def install_round5(setup: Any, sealed: DemoManifest, outputs: Any, **_: Any) -> DemoManifest:
        seen.append(("round5", sorted(outputs["round5_runners"]["value"])))
        return sealed

    def no_terraform(self: Terraform, *arguments: str, **_: Any) -> Any:
        pytest.fail(f"a real terraform was run: {arguments}")

    monkeypatch.setattr(gcp_lifecycle, "_require_terraform_version", lambda: None)
    monkeypatch.setattr(gcp_lifecycle, "operator_principal", lambda: OPERATOR)
    monkeypatch.setattr(Terraform, "apply", lambda self: infra.apply())
    monkeypatch.setattr(Terraform, "outputs", lambda self: infra.outputs())
    monkeypatch.setattr(Terraform, "_terraform", no_terraform)
    monkeypatch.setattr(databricks.sdk, "WorkspaceClient", lambda profile: SimpleNamespace())
    monkeypatch.setattr(lifecycle, "_verify_databricks_identity", lambda profile: OPERATOR)
    monkeypatch.setattr(lifecycle, "_prepare_and_reseal_round4", lambda sealed, **_: sealed)
    monkeypatch.setattr(lifecycle, "_prepare_and_reseal_round6", lambda sealed, **_: sealed)
    monkeypatch.setattr(gcp_lifecycle, "gcp_client", lambda _inputs: SimpleNamespace())
    monkeypatch.setattr(gcp_lifecycle, "ensure_app", lambda *_a, **_k: "app-client-placeholder")
    monkeypatch.setattr(gcp_lifecycle, "repair_round4_source", lambda sealed, *_a, **_k: sealed)
    monkeypatch.setattr(gcp_lifecycle, "prepare_round4_source", lambda *_a, **_k: None)
    monkeypatch.setattr(gcp_lifecycle, "grant_app_service_credential", lambda *_a, **_k: None)
    monkeypatch.setattr(gcp_lifecycle, "verify_readyz", lambda *_a, **_k: {"ring_ready": True})
    monkeypatch.setattr(gcp_lanes_setup, "lanes_terraform_vars", lambda api, region: dict(LANES))
    monkeypatch.setattr(gcp_lanes_setup, "install_lanes", install_lanes)
    monkeypatch.setattr(gcp_round5_runner, "startup_script", lambda: "#!/bin/bash\n# placeholder\n")
    monkeypatch.setattr(gcp_round5_setup, "install_round5", install_round5)
    monkeypatch.setattr(gcp_deploy, "deploy", lambda *_a, **_k: "https://app.example.com")
    for name in ("ANTI_DEMO_MANIFEST", "DATABRICKS_WAREHOUSE_ID", "DATABRICKS_APP_CLIENT_ID",
                 lifecycle.ROUND4_CATALOG_ENV, "DATABRICKS_CDF_CATALOG"):
        monkeypatch.setenv(name, "set-by-this-test")  # the run overwrites each; undone after
    for name in [name for name in os.environ if name.startswith(("AWS_", "AZURE_", "ARM_"))]:
        monkeypatch.delenv(name)  # the run scrubs these; put back after
    return GcpSetup(inputs(), generation=generation), infra, seen


@pytest.mark.parametrize("failure", [
    pytest.param(lambda: GcpSetupError(QUOTA_FULL), id="refused"),
    pytest.param(KeyboardInterrupt, id="interrupted"),
])
def test_a_lane_apply_that_failed_or_was_cut_off_is_applied_again_by_the_next_run(
    tmp_path, monkeypatch, capsys, failure: Callable[[], BaseException],
) -> None:
    stopped = failure()
    setup, infra, seen = installed(tmp_path, monkeypatch, failures=[stopped])
    with pytest.raises(type(stopped)):
        setup.run()
    # The lanes' variables were merged and handed to the apply that stopped; nothing was sealed.
    assert [given["rounds"] for given in infra.applies] == [ALL_CLUSTERS]
    assert infra.state["rounds"] == ["r2", "r3"] and seen == []
    capsys.readouterr()

    # The operator runs the same command again: the apply is still owed, so it runs, and the
    # lanes and Round 5 are installed from what it stood, never from the state before it.
    GcpSetup(inputs(), generation=setup.generation).run()
    assert [given["rounds"] for given in infra.applies] == [ALL_CLUSTERS, ALL_CLUSTERS]
    assert infra.applies[-1]["round5_runner_count"] == 2
    assert infra.applies[-1]["datastream_cidrs"] == LANES["datastream_cidrs"]
    assert seen == [("lanes", ALL_CLUSTERS), ("round5", RUNNERS)]
    assert "APPLY infra/gcp" in capsys.readouterr().out

    # A run after that finished apply applies nothing, as before.
    GcpSetup(inputs(), generation=setup.generation).run()
    assert len(infra.applies) == 2
    assert seen[2:] == [("lanes", ALL_CLUSTERS), ("round5", RUNNERS)]
    assert infra_applied(setup.generation)


def test_a_lane_apply_past_its_bound_is_applied_again_when_the_run_resumes_itself(
    tmp_path, monkeypatch, capsys,
) -> None:
    # One command, no operator: `terraform apply` outlived its bound, which `GcpSetup.run` reads
    # as transient, so the run resumed by itself. The resumed attempt must apply again before it
    # installs any lane.
    past_bound = subprocess.TimeoutExpired(["terraform", "apply"], 5400)
    setup, infra, seen = installed(tmp_path, monkeypatch, failures=[past_bound])
    monkeypatch.setattr(gcp_lifecycle, "SETUP_RESUME_SECONDS", 0.0)
    setup.run()
    assert "RESUME the run stopped on a transient error" in capsys.readouterr().out
    assert [given["rounds"] for given in infra.applies] == [ALL_CLUSTERS, ALL_CLUSTERS]
    assert seen == [("lanes", ALL_CLUSTERS), ("round5", RUNNERS)]


def test_merged_variables_are_owed_an_apply_until_one_finishes(tmp_path: Path) -> None:
    # The record of the last finished apply covers the variables: a merge that no apply has
    # finished leaves the apply owed, and only a finished apply's record settles it.
    root = tmp_path / "infra"
    root.mkdir()
    (root / "main.tf").write_text('variable "rounds" {}\n', encoding="utf-8")
    generation = Generation(tmp_path / ".anti-demo-gcp")
    generation.ensure()
    generation.tfvars.write_text(json.dumps(FIRST_APPLY, indent=2) + "\n", encoding="utf-8")
    record_infra_applied(generation, root)
    assert infra_applied(generation, root)
    assert merge_terraform_vars(generation.tfvars, LANES) is True
    assert not infra_applied(generation, root)
    record_infra_applied(generation, root)
    assert infra_applied(generation, root)
    assert merge_terraform_vars(generation.tfvars, LANES) is False
    assert infra_applied(generation, root)
