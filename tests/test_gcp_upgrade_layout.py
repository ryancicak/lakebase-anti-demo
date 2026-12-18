"""Historical v1.4.0 GCP layout and scope, in memory and in a disposable fixture."""

import json
from types import SimpleNamespace
from unittest.mock import Mock

import pytest
from test_gcp_manifest import cluster
from test_gcp_manifest import manifest as gcp_section
from test_gcp_uninstall import INPUTS, INSTALLATION, RUN, _resource
from test_manifest_v9 import gcp_manifest

from server import gcp_uninstall as uninstall
from server.gcp_deploy import MANIFEST_SECRET
from server.gcp_lifecycle import GcpSetup, GcpSetupError, Generation, inputs_from_environment


def _legacy(tmp_path, prefix="custom-demo", count=5):
    gen = Generation(tmp_path)
    base = f"{prefix[:12]}-{RUN[:8]}-{uninstall._slug(INSTALLATION, 'app')}-app"
    ids = uninstall.infra_cluster_names(RUN, INSTALLATION, name_prefix=prefix)
    m = gcp_manifest(gcp=gcp_section(
        network=base, bucket=base, subnet=f"{base}-subnet",
        clusters={k: cluster(ids[k], n) for n, k in enumerate(("r2", "r3"), 2)}))
    m.databricks.user = "operator@example.com"
    gen.tfvars.write_text(json.dumps(dict(project=m.gcp.project_id, region=m.gcp.region,
                                         run_id=RUN, installation_id=INSTALLATION)))
    nat = dict(router=f"{base}-router", address_names=uninstall.nat_names(base, count))
    extra = _resource("google_compute_address", {"name": nat["address_names"][-1],
                                                 "project": m.gcp.project_id}, block="nat_extra")
    extra["instances"][0]["index_key"] = count - 2
    gen.state.write_text(json.dumps({"outputs": {"nat": {"value": nat}}, "resources": [extra]}))
    return gen, m


@pytest.mark.parametrize("prefix", ["lakebase-anti-demo", "custom-demo", "custom-test-extra"])
def test_upgrade_recovers_only_layout_corroborated_by_the_seal(tmp_path, monkeypatch, prefix):
    monkeypatch.delenv("TF_VAR_name_prefix", raising=False)
    monkeypatch.delenv("TF_VAR_nat_address_count", raising=False)
    gen, m = _legacy(tmp_path, prefix)
    before = gen.tfvars.read_bytes()
    guard = uninstall._generation_guard(gen, manifest=m)
    assert uninstall._check_states(gen, guard) == 1
    assert gen.tfvars.read_bytes() == before
    GcpSetup(INPUTS, gen)._pin_layout(m)
    variables = json.loads(gen.tfvars.read_text())
    assert variables["name_prefix"][:12] == prefix[:12]
    assert variables["nat_address_count"] == 5
    assert uninstall.run_clusters(m, variables=variables) == uninstall.run_clusters(m)


def test_foreign_nat_identity_or_changed_legacy_prefix_refuses_before_apply(tmp_path):
    gen, m = _legacy(tmp_path)
    before = gen.tfvars.read_bytes()
    state = json.loads(gen.state.read_text())
    state["outputs"]["nat"]["value"]["address_names"][-1] = "foreign-nat-5"
    gen.state.write_text(json.dumps(state))
    with pytest.raises(GcpSetupError, match="NAT"):
        GcpSetup(INPUTS, gen)._pin_layout(m)
    assert gen.tfvars.read_bytes() == before
    gen.tfvars.write_text(json.dumps({**json.loads(before), "name_prefix": "new-prefix"}))
    with pytest.raises(GcpSetupError, match="name_prefix"):
        GcpSetup(INPUTS, gen)._pin_layout(m)


def test_more_than_four_addresses_are_preserved_from_first_apply():
    env = {"GCP_PROJECT": "example-project", "DATABRICKS_PROFILE": "example",
           "ANTI_DEMO_OPERATOR_IP": "192.0.2.10", "TF_VAR_nat_address_count": "5"}
    assert inputs_from_environment(env).nat_address_count == 5
    for bad in ("3", "4.5", "301", "-4", ""):
        with pytest.raises(GcpSetupError, match="nat_address_count"):
            inputs_from_environment({**env, "TF_VAR_nat_address_count": bad})


@pytest.mark.parametrize(("keys", "accepted"), [
    ([MANIFEST_SECRET], True),
    ([MANIFEST_SECRET, "alloydb-admin-password"], True),
    (["alloydb-admin-password", MANIFEST_SECRET], True),
    (["alloydb-admin-password"], False),
    ([MANIFEST_SECRET, "operator-private"], False),
    (["alloydb-admin-password", MANIFEST_SECRET, "unrelated"], False),
])
def test_scope_ownership_permits_only_the_known_legacy_pair(keys, accepted):
    secrets = Mock()
    secrets.list_secrets.return_value = ({"key": key} for key in keys)
    targets = uninstall._WorkspaceTargets(SimpleNamespace(secrets=secrets), {}, Mock(), "owner")
    if accepted:
        assert [v["key"] for v in targets.scope("test-scope")] == keys
    else:
        with pytest.raises(GcpSetupError, match="Unexpected contents"):
            targets.scope("test-scope")
    assert len(secrets.mock_calls) == 1
