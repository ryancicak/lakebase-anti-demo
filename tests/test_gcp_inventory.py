"""server/gcp_inventory.py: an installation's leftovers by label, by copy name, by sealed name and
in IAM; whatever else the project holds is not the installation's.

Fixtures carry placeholder identifiers only: `example-project`, example.com accounts and
documentation addresses.
"""

from __future__ import annotations

import json
from typing import Any

import pytest
from test_gcp_api import client, error, ok
from test_manifest_v9 import gcp_manifest

from server.gcp_api import GcpError, Response
from server.gcp_inventory import (
    CLUSTER_TYPE,
    INSTANCE_TYPE,
    InventoryScope,
    NamedResource,
    Standing,
    absent_residents,
    active_batches,
    all_gone,
    classify,
    copy_instance_name,
    copy_names,
    inventory,
    named_from_state,
    presence_scope,
    scope_of,
    sealed_residents,
)

PROJECT = "example-project"
RUN = "gcp-20261109-test"  # test_manifest_v9's run id
ACCOUNTS = f"{PROJECT}.iam.gserviceaccount.com"
#: The shared deterministic ids Rounds 2 and 3 restore into, as the Azure copies are named.
R2_COPY = f"adsc-{RUN}-alloydb"
R3_COPY = f"adrc-{RUN}-alloydb"


def asset(full_name: str, asset_type: str, **labels: str) -> dict[str, Any]:
    return {"name": full_name, "assetType": asset_type, "labels": labels}


def alloydb(cluster: str) -> str:
    return f"//alloydb.googleapis.com/projects/{PROJECT}/locations/us-west1/clusters/{cluster}"


def test_copy_names_are_the_shared_deterministic_ids_of_rounds_two_and_three() -> None:
    # The shared engine's identity check needs artifact_id == plan.artifact_id, so the copies
    # carry the ids every edition's adapters derive, never a name built from the source cluster.
    assert copy_names(gcp_manifest()) == {R2_COPY, R3_COPY}
    assert copy_names(RUN) == {R2_COPY, R3_COPY}
    assert copy_instance_name(R2_COPY) == f"{R2_COPY}-primary"


def test_an_unlabeled_copy_is_found_by_its_name_and_a_labeled_resource_by_its_label() -> None:
    # A restore the adapter never got to label carries nothing of the run's; its name is enough.
    scope = InventoryScope(RUN, "us-west1", copies=frozenset({R2_COPY}))
    standing = classify([
        asset(alloydb(R2_COPY), CLUSTER_TYPE, owner="o"),
        asset("//storage.googleapis.com/example-anti-demo-bucket", "storage.googleapis.com/Bucket",
              **{"anti-demo-run-id": RUN, "managed-by": "terraform"}),
    ], scope)
    assert [(item.name, item.reason) for item in standing] == [
        (R2_COPY, "copy name"), ("example-anti-demo-bucket", "run label")]
    assert not all_gone(standing)


def test_a_labeled_copy_is_found_by_the_run_label_first() -> None:
    # The adapter's labels: the run's id with its own managed-by; a survivor is ours either way.
    scope = InventoryScope(RUN, "us-west1", copies=frozenset({R2_COPY}))
    standing = classify([asset(
        alloydb(R2_COPY), CLUSTER_TYPE,
        **{"anti-demo-run-id": RUN, "managed-by": "lakebase-anti-demo-round-2",
           "safe-change-provider": "alloydb", "safe-change-source-id": "r2-src"})], scope)
    assert standing == [Standing(R2_COPY, CLUSTER_TYPE, "run label")]


def test_another_runs_resources_and_strangers_are_not_ours() -> None:
    scope = InventoryScope(RUN, "us-west1", copies=frozenset({R2_COPY}))
    standing = classify([
        asset(alloydb("adsc-gcp-other-run-alloydb"), CLUSTER_TYPE),
        asset(alloydb("r2"), CLUSTER_TYPE, **{"anti-demo-run-id": "gcp-other-run"}),
        asset(f"//compute.googleapis.com/projects/{PROJECT}/zones/us-west1-b/instances/theirs",
              "compute.googleapis.com/Instance", team="theirs"),
        # A copy's name on something that isn't a cluster is not a copy.
        asset(f"//secretmanager.googleapis.com/projects/{PROJECT}/secrets/{R2_COPY}",
              "secretmanager.googleapis.com/Secret"),
    ], scope)
    assert standing == []
    assert all_gone(standing)


def test_alloydbs_own_cluster_list_is_classified_too() -> None:
    # AlloyDB's list carries `name` as a path and `labels`, no asset type: every item is a cluster.
    scope = InventoryScope(RUN, "us-west1", copies=frozenset({R3_COPY}))
    standing = classify([
        {"name": f"projects/{PROJECT}/locations/us-west1/clusters/{R3_COPY}", "labels": {}},
        {"name": f"projects/{PROJECT}/locations/us-west1/clusters/r3-src",
         "labels": {"anti-demo-run-id": RUN}},
    ], scope)
    assert standing == [Standing(R3_COPY, CLUSTER_TYPE, "copy name"),
                        Standing("r3-src", CLUSTER_TYPE, "run label")]


def test_each_answer_keeps_the_name_it_was_found_under_which_is_not_its_identity() -> None:
    # ALL GONE reads the search's answers again by their full names, since the index lags a
    # delete by minutes; the same resource found by another read is still the same item.
    scope = InventoryScope(RUN, "us-west1", copies=frozenset({R2_COPY}))
    backup = (f"//alloydb.googleapis.com/projects/{PROJECT}/locations/us-west1/backups/"
              "automated-bkp-1")
    listed = f"projects/{PROJECT}/locations/us-west1/clusters/{R2_COPY}"
    searched, copy = classify([
        asset(backup, "alloydb.googleapis.com/Backup", **{"anti-demo-run-id": RUN}),
        {"name": listed, "labels": {}},
    ], scope)
    assert (searched.full_name, copy.full_name) == (backup, listed)
    assert searched == Standing("automated-bkp-1", "alloydb.googleapis.com/Backup", "run label")
    assert copy == Standing(R2_COPY, CLUSTER_TYPE, "copy name", "found some other way")
    assert len({searched, Standing("automated-bkp-1", "alloydb.googleapis.com/Backup",
                                   "run label")}) == 1


def test_the_scope_names_what_takes_no_label_from_the_manifest_and_terraforms_state(
    tmp_path,
) -> None:
    manifest = gcp_manifest()
    state = tmp_path / "terraform.tfstate"
    region = f"https://www.googleapis.com/compute/v1/projects/{PROJECT}/regions/us-west1"
    state.write_text(json.dumps({"resources": [
        {"mode": "managed", "type": "google_compute_firewall", "name": "internal",
         "instances": [{"attributes": {"name": "lakebase-anti-demo-fw"}}]},
        {"mode": "managed", "type": "google_compute_router", "name": "installation",
         "instances": [{"attributes": {"name": "lakebase-anti-demo-router", "region": region}}]},
        {"mode": "managed", "type": "google_compute_global_address", "name": "psa",
         "instances": [{"attributes": {"name": "lakebase-anti-demo-psa"}}]},
        {"mode": "managed", "type": "google_service_account", "name": "runner",
         "instances": [{"attributes": {
             "name": f"projects/{PROJECT}/serviceAccounts/anti-demo-runner@{ACCOUNTS}",
             "email": f"anti-demo-runner@{ACCOUNTS}"}}]},
        # Labeled resources are Cloud Asset's to find; a data source is nobody's to delete.
        {"mode": "managed", "type": "google_alloydb_cluster", "name": "by_round",
         "instances": [{"attributes": {"name": "labeled-elsewhere"}}]},
        {"mode": "data", "type": "google_compute_network", "name": "shared",
         "instances": [{"attributes": {"name": "not-ours"}}]},
    ]}), encoding="utf-8")
    scope = scope_of(manifest, state)
    assert (scope.run_id, scope.region) == (RUN, "us-west1")
    assert scope.copies == {R2_COPY, R3_COPY}
    assert set(scope.named) == {
        NamedResource("network", "anti-demo-test-net"),
        NamedResource("subnetwork", "anti-demo-test-subnet", "us-west1"),
        NamedResource("bucket", "example-anti-demo-bucket"),
        NamedResource("service_account", f"anti-demo-runner@{ACCOUNTS}"),
        NamedResource("service_account", f"anti-demo-spark@{ACCOUNTS}"),
        NamedResource("secret", "r2-src-admin-password"),
        NamedResource("secret", "r3-src-admin-password"),
        NamedResource("firewall", "lakebase-anti-demo-fw"),
        NamedResource("router", "lakebase-anti-demo-router", "us-west1"),
        NamedResource("global_address", "lakebase-anti-demo-psa"),
    }
    assert scope.members == tuple(
        f"serviceAccount:anti-demo-{name}@{ACCOUNTS}" for name in ("runner", "spark", "app",
                                                                      "storage"))
    assert named_from_state(tmp_path / "missing.tfstate") == []
    # Without a state file (an install that stopped before its apply) the manifest's names serve.
    assert {item.kind for item in scope_of(manifest).named} == {
        "network", "subnetwork", "bucket", "service_account", "secret"}


def test_inventory_reads_the_search_the_cluster_list_the_names_and_the_policy() -> None:
    api, transport, _ = client([
        ("GET", ":searchAllResources", ok({"results": [
            asset(alloydb("r2-src"), CLUSTER_TYPE,
                  **{"anti-demo-run-id": RUN, "managed-by": "terraform"}),
            asset(f"//secretmanager.googleapis.com/projects/{PROJECT}/secrets/theirs",
                  "secretmanager.googleapis.com/Secret", **{"anti-demo-run-id": "gcp-other-run"}),
        ]})),
        # AlloyDB's own list: a copy the search index hasn't caught up with, and r2-src again.
        ("GET", "/locations/us-west1/clusters", ok({"clusters": [
            {"name": f"projects/{PROJECT}/locations/us-west1/clusters/{R3_COPY}", "labels": {}},
            {"name": f"projects/{PROJECT}/locations/us-west1/clusters/r2-src",
             "labels": {"anti-demo-run-id": RUN}},
        ]})),
        ("GET", "/global/addresses?filter=", ok({"items": [
            {"name": "remaining-psa", "labels": {"anti-demo-run-id": RUN}}]})),
        ("GET", "/global/networks/anti-demo-test-net", ok({"name": "anti-demo-test-net"})),
        ("GET", "/subnetworks/anti-demo-test-subnet", Response(404, None, {})),
        ("GET", "/b/example-anti-demo-bucket", Response(404, None, {})),
        ("GET", f"/serviceAccounts/anti-demo-runner@{ACCOUNTS}", Response(404, None, {})),
        ("GET", f"/serviceAccounts/anti-demo-spark@{ACCOUNTS}",
         ok({"email": f"anti-demo-spark@{ACCOUNTS}"})),
        ("GET", "/secrets/r2-src-admin-password", Response(404, None, {})),
        ("GET", "/secrets/r3-src-admin-password", Response(404, None, {})),
        ("GET", "servicenetworking.googleapis.com/connections", ok({"connections": [
            {"peering": "servicenetworking-googleapis-com",
             "reservedPeeringRanges": ["lakebase-anti-demo-psa"]}]})),
        ("POST", ":getIamPolicy", ok({"bindings": [
            {"role": "roles/alloydb.admin",
             "members": [f"serviceAccount:anti-demo-app@{ACCOUNTS}", "user:someone@example.com"]},
            {"role": "roles/viewer", "members": ["user:someone@example.com"]},
        ]})),
    ])
    standing = inventory(api, scope_of(gcp_manifest()))
    assert {(item.name, item.type, item.reason) for item in standing} == {
        ("r2-src", CLUSTER_TYPE, "run label"),
        (R3_COPY, CLUSTER_TYPE, "copy name"),
        ("remaining-psa", "global_address", "run label"),
        ("anti-demo-test-net", "network", "resource name"),
        (f"anti-demo-spark@{ACCOUNTS}", "service_account", "resource name"),
        ("anti-demo-test-net peering", "service_connection", "resource name"),
        (f"roles/alloydb.admin for serviceAccount:anti-demo-app@{ACCOUNTS}", "iam binding",
         "iam binding"),
    }
    assert not all_gone(standing)
    # One search, for every asset type the installation can leave, by the run's label.
    search = next(url for method, url, _ in transport.calls if ":searchAllResources" in url)
    assert "assetTypes=alloydb.googleapis.com%2FCluster" in search
    assert "assetTypes=iam.googleapis.com%2FServiceAccount" in search
    assert f"query=labels%3A%22{RUN}%22" in search


def test_a_project_with_nothing_of_the_runs_is_all_gone() -> None:
    api, _, _ = client([
        ("GET", ":searchAllResources", ok({"results": []})),
        ("GET", "/locations/us-west1/clusters", ok({})),
        ("GET", "/global/addresses?filter=", ok({})),
        ("GET", "/global/networks/anti-demo-test-net", Response(404, None, {})),
        ("GET", "/subnetworks/anti-demo-test-subnet", Response(404, None, {})),
        ("GET", "/b/example-anti-demo-bucket", Response(404, None, {})),
        ("GET", f"/serviceAccounts/anti-demo-runner@{ACCOUNTS}", Response(404, None, {})),
        ("GET", f"/serviceAccounts/anti-demo-spark@{ACCOUNTS}", Response(404, None, {})),
        ("GET", "/secrets/r2-src-admin-password", Response(404, None, {})),
        ("GET", "/secrets/r3-src-admin-password", Response(404, None, {})),
        ("POST", ":getIamPolicy", ok({"bindings": [
            {"role": "roles/viewer", "members": ["user:someone@example.com"]}]})),
    ])
    standing = inventory(api, scope_of(gcp_manifest()))
    assert standing == [] and all_gone(standing)


def test_teardown_finds_an_unlabeled_restore_proof_and_an_unsealed_stream_by_name() -> None:
    from server.gcp_uninstall import run_clusters

    manifest = full_install()
    assert manifest.gcp.round6 is None
    scope = scope_of(manifest, clusters=run_clusters(manifest))
    assert {item for item in scope.named if item.kind in ("stream", "connection_profile")} == {
        NamedResource("stream", "r6-src-stream", "us-west1"),
        NamedResource("connection_profile", "r6-src-source", "us-west1"),
        NamedResource("connection_profile", "r6-src-bucket", "us-west1"),
    }
    assert classify([
        {"name": f"projects/{PROJECT}/locations/us-west1/clusters/r2-src-proof"},
        {"name": f"projects/{PROJECT}/locations/us-west1/clusters/unrelated-proof"},
    ], scope) == [Standing("r2-src-proof", CLUSTER_TYPE, "cluster name")]


def test_the_pre_destroy_scope_keeps_backup_only_addresses_and_unlabeled_controls(tmp_path):
    from server.gcp_uninstall import standing_after_destroy

    state = tmp_path / "terraform.tfstate"
    state.write_text('{"resources":[]}')
    backup = state.with_name(f"{state.name}.backup")
    region = f"https://www.googleapis.com/compute/v1/projects/{PROJECT}/regions/us-west1"
    resources = {
        "google_compute_address": {"name": "anti-demo-test-nat-4", "region": region},
        "google_pubsub_topic": {"name": "runner-0"},
        "google_pubsub_subscription": {"name": "runner-0-pull"},
        "google_secret_manager_secret": {"secret_id": "runner-0-control",
                                         "name": f"projects/{PROJECT}/secrets/runner-0-control"},
        "google_compute_instance": {"name": "runner-0", "zone": "us-west1-b"},
    }
    backup.write_text(json.dumps({"resources": [
        {"mode": "managed", "type": kind, "instances": [{"attributes": attrs}]}
        for kind, attrs in resources.items()
    ]}))
    scope = scope_of(gcp_manifest(), state)
    backup.write_text('{"resources":[]}')  # destroy rotates it before the final pass
    gone = Response(404, None, {})
    api, transport, _ = client([
        ("GET", ":searchAllResources", ok({})),
        ("GET", "/locations/us-west1/clusters", ok({})),
        ("GET", "/global/addresses?filter=", ok({})),
        ("GET", "/global/networks/anti-demo-test-net", gone),
        ("GET", "/subnetworks/anti-demo-test-subnet", gone),
        ("GET", "/b/example-anti-demo-bucket", gone),
        ("GET", "/serviceAccounts/anti-demo-runner@", gone),
        ("GET", "/serviceAccounts/anti-demo-spark@", gone),
        ("GET", "/secrets/r2-src-admin-password", gone),
        ("GET", "/secrets/r3-src-admin-password", gone),
        ("GET", "/regions/us-west1/addresses/anti-demo-test-nat-4",
         ok({"name": "anti-demo-test-nat-4"})),
        ("GET", f"/projects/{PROJECT}/topics/runner-0",
         ok({"name": f"projects/{PROJECT}/topics/runner-0"})),
        ("GET", "/subscriptions/runner-0-pull", ok({"name": "runner-0-pull"})),
        ("GET", "/secrets/runner-0-control", ok({"name": "runner-0-control"})),
        ("GET", "/zones/us-west1-b/instances/runner-0", ok({"name": "runner-0"})),
        ("POST", ":getIamPolicy", ok({})),
    ])
    left = standing_after_destroy(api, scope, clock=iter((0.0, 600.0)).__next__)
    assert {(item.type, item.name) for item in left} == {
        ("address", "anti-demo-test-nat-4"), ("topic", "runner-0"),
        ("subscription", "runner-0-pull"), ("secret", "runner-0-control"), ("vm", "runner-0"),
    }
    assert not transport.script
    assert all(method == "GET" or url.endswith(":getIamPolicy")
               for method, url, _ in transport.calls)
    assert not any("/versions" in url for _, url, _ in transport.calls)


def test_pre_seal_and_sealed_controls_have_exact_lookup_names():
    from test_gcp_uninstall import TERRAFORM_CLUSTERS

    from server.gcp_uninstall import run_clusters

    first = gcp_manifest()
    assert "r5" not in first.gcp.clusters and not first.round5_gcp
    for scope in (
        scope_of(first, clusters=run_clusters(first)),
        InventoryScope(RUN, "us-west1", clusters=frozenset(TERRAFORM_CLUSTERS.values())),
    ):
        for number in (0, 1):
            stem = f"{TERRAFORM_CLUSTERS['r5']}-runner-{number}"
            assert {NamedResource("topic", stem), NamedResource("subscription", f"{stem}-pull"),
                    NamedResource("secret", f"{stem}-control")} <= set(scope.lookups)
        assert len(scope.lookups) == len(set(scope.lookups))
    sealed = scope_of(round5_sealed())
    assert NamedResource("topic", "r5-runner-0-control") in sealed.lookups
    assert NamedResource("subscription", "r5-runner-1-pull") in sealed.lookups


def test_a_stale_hit_cannot_displace_a_direct_regional_cluster():
    from server.gcp_uninstall import standing_after_destroy

    scope = InventoryScope(RUN, "us-west1", copies=copy_names(RUN), project=PROJECT)
    other = alloydb(R2_COPY).replace("us-west1", "us-east4")
    here = f"projects/{PROJECT}/locations/us-west1/clusters/{R2_COPY}"
    assert not classify([asset(other, CLUSTER_TYPE)], scope)  # a name alone isn't global
    api, transport, _ = client([
        ("GET", ":searchAllResources", ok({"results": [
            asset(other, CLUSTER_TYPE, **{"anti-demo-run-id": RUN}),
            asset(alloydb(R2_COPY), CLUSTER_TYPE, **{"anti-demo-run-id": RUN}),
        ]})),
        ("GET", "/locations/us-west1/clusters", ok({"clusters": [{"name": here}]})),
        ("GET", f"/locations/us-east4/clusters/{R2_COPY}", Response(404, None, {})),
    ])
    left = standing_after_destroy(api, scope, clock=iter((0.0, 600.0)).__next__)
    assert [item.full_name for item in left] == [here]
    assert not transport.script and all(method == "GET" for method, *_ in transport.calls)


@pytest.mark.parametrize("labels", [
    {"anti-demo-run-id": "another-run"},
    {"anti-demo-run-id": RUN, "managed-by": "somebody-else"},
    {"anti-demo-run-id": []},
])
def test_a_conflicting_exact_name_is_not_safe_to_claim_or_clear(labels):
    scope = InventoryScope(RUN, "us-west1", named=(NamedResource("topic", "test-runner"),))
    api, transport, _ = client([
        ("GET", ":searchAllResources", ok({})),
        ("GET", "/locations/us-west1/clusters", ok({})),
        ("GET", "/topics/test-runner", ok({"name": "test-runner", "labels": labels})),
    ])
    with pytest.raises(GcpError):
        inventory(api, scope)
    assert not transport.script and all(method == "GET" for method, *_ in transport.calls)


@pytest.mark.parametrize("attrs", [
    {}, {"name": "nat", "project": "other-project"}, {"name": "nat", "region": "us-east4"},
    {"name": "nat", "effective_labels": {"anti-demo-run-id": "other-run"}},
    {"name": "nat", "labels": {"managed-by": "other"}},
])
def test_unverified_address_in_the_backup_does_not_mean_an_empty_scope(tmp_path, attrs):
    state = tmp_path / "terraform.tfstate"
    state.write_text('{"resources":[]}')
    state.with_name(f"{state.name}.backup").write_text(json.dumps({"resources": [
        {"type": "google_compute_address", "instances": [{"attributes": attrs}]},
    ]}))
    with pytest.raises(ValueError, match="address.*backup"):
        scope_of(gcp_manifest(), state)


@pytest.mark.parametrize("fields", [
    {}, {"state": None}, {"state": ""}, {"state": "STATE_UNSPECIFIED"}, {"state": "NEW_STATE"},
    {"state": []}, {"state": "RUNNING", "name": None},
    {"state": "FAILED", "name": f"projects/{PROJECT}/locations/us-east4/batches/adr4-proof"},
    {"state": "SUCCEEDED", "labels": {"anti-demo-run-id": "other-run"}},
])
def test_uncertain_spark_batches_cannot_clear_the_inventory(fields):
    batch = {"name": f"projects/{PROJECT}/locations/us-west1/batches/adr4-proof", **fields}
    api, transport, _ = client([
        ("GET", ":searchAllResources", ok({})), ("GET", "/clusters", ok({})),
        ("GET", "/batches?", ok({"batches": [batch]})),
    ])
    with pytest.raises(GcpError):
        inventory(api, InventoryScope(RUN, "us-west1", lanes=True))
    assert not transport.script and all(method == "GET" for method, *_ in transport.calls)


def test_park_and_teardown_have_distinct_requirements_for_ended_batch_records():
    states = ["PENDING", "RUNNING", "CANCELLING", "CANCELLED", "SUCCEEDED", "FAILED"]
    batches = [{"name": f"projects/{PROJECT}/locations/us-west1/batches/adr4-proof-{index}",
                "state": state, "labels": {"anti-demo-run-id": RUN, "anti-demo-round": "r4"}}
               for index, state in enumerate(states)]
    api, transport, _ = client([("GET", "/batches?", ok({"batches": batches}))] * 2)
    scope = InventoryScope(RUN, "us-west1", lanes=True)
    assert len(active_batches(api, scope)) == 3
    assert len(active_batches(api, scope, include_ended=True)) == 6
    assert all(f"filter=labels.anti-demo-run-id+%3D+{RUN}" in url
               for _, url, _ in transport.calls)


# The App's presence check ----------------------------------------------------------------------


def round5_sealed(rounds: tuple[str, ...] = ("r2", "r3", "r5")) -> Any:
    """An installation with `rounds`' clusters (Rounds 2, 3 and 5's by default) and Round 5's
    runners and topics sealed."""

    from datetime import UTC, datetime

    from test_gcp_manifest import account, cluster
    from test_gcp_manifest import manifest as gcp_section

    from server.gcp_manifest import Round5GcpResources

    digests = ("network", "runner_harness", "gcp_runner", "trust_bundle", "runner_public_key",
               "competitor_runner_public_key", "lakebase_credential",
               "lakebase_observer_credential", "competitor_credential",
               "competitor_observer_credential", "baseline", "contract", "config")
    round5 = Round5GcpResources(
        lakebase_direct_host="lakebase-direct.test", lakebase_pooled_host="lakebase-pooled.test",
        cluster="r5-src", instance="r5-src-primary", instance_private_ip="10.20.0.5",
        lakebase_runner_vm="r5-runner-0", competitor_runner_vm="r5-runner-1",
        runner_machine_type="c3-highcpu-8", runner_service_account=account("runner"),
        runner_egress_ip="203.0.113.5",
        lakebase_control_topic="r5-runner-0-control",
        competitor_control_topic="r5-runner-1-control",
        lakebase_control_subscription="r5-runner-0-pull",
        competitor_control_subscription="r5-runner-1-pull",
        lakebase_control_secret="r5-runner-0-secret",
        competitor_control_secret="r5-runner-1-secret",
        competitor_master_secret="r5-src-admin-password",
        sealed_at=datetime(2026, 11, 10, 6, 0, tzinfo=UTC),
        **{f"{name}_sha256": "a" * 64 for name in digests})
    clusters = {key: cluster(f"{key}-src", int(key[1:])) for key in rounds}
    return gcp_manifest(gcp=gcp_section(clusters=clusters), round5_gcp=round5)


def full_install() -> Any:
    """Every round's cluster (Rounds 2 to 6) and Round 5's runners and topics: the 19 residents a
    full install's manifest seals."""

    return round5_sealed(("r2", "r3", "r4", "r5", "r6"))


#: The PSA reserved range as Compute lists it for the run: infra/gcp/network.tf's one global
#: address, labeled as everything Terraform makes.
PSA_RANGE = {"name": "anti-demo-test-psa", "purpose": "VPC_PEERING", "address": "10.20.0.0",
             "prefixLength": 20, "labelFingerprint": "fp-psa",
             "labels": {"anti-demo-run-id": RUN, "managed-by": "terraform"}}


def test_the_presence_check_expects_what_the_manifest_sealed() -> None:
    # The clusters by round and their primaries, then what is sealed by name; no copy, and neither
    # Databricks-generated account (the App's and the storage credential's).
    assert [str(item) for item in sealed_residents(gcp_manifest())] == [
        "AlloyDB cluster r2-src", "AlloyDB instance r2-src-primary",
        "AlloyDB cluster r3-src", "AlloyDB instance r3-src-primary",
        "network anti-demo-test-net", "subnet anti-demo-test-subnet",
        "bucket example-anti-demo-bucket",
        f"service account anti-demo-runner@{ACCOUNTS}",
        f"service account anti-demo-spark@{ACCOUNTS}",
    ]
    # Round 5 sealed adds its runners and their topics; its cluster is the r5 round's, counted once.
    residents = [str(item) for item in sealed_residents(round5_sealed())]
    assert len(residents) == 15 and len(set(residents)) == 15
    assert residents.count("AlloyDB cluster r5-src") == 1
    assert residents[-4:] == ["Round 5 runner VM r5-runner-0", "Round 5 runner VM r5-runner-1",
                              "Pub/Sub topic r5-runner-0-control",
                              "Pub/Sub topic r5-runner-1-control"]


def test_the_psa_range_is_a_resident_only_once_computes_own_list_confirms_it() -> None:
    # The manifest seals the range's CIDR, not its name, and Cloud Asset's search refuses its
    # type: from the manifest alone a full install is 19 residents, and 20 once Compute lists it.
    manifest = full_install()
    sealed = sealed_residents(manifest)
    assert len(sealed) == 19
    hand_made = {"name": "hand-made", "labels": {"anti-demo-run-id": RUN, "managed-by": "someone"}}
    api, transport, _ = client([
        ("GET", "/global/addresses?filter=", ok({"items": [PSA_RANGE, hand_made]}))])
    confirmed = sealed_residents(manifest, api)
    assert len(confirmed) == 20 and confirmed[:19] == sealed
    assert str(confirmed[-1]) == "Private Services Access range anti-demo-test-psa"
    assert transport.calls[0][1].endswith(
        f"/projects/{PROJECT}/global/addresses?filter=labels.anti-demo-run-id%3D%22{RUN}%22")
    # A list that shows no range, or one Google refuses, leaves it out: unconfirmed, never absent.
    empty, _, _ = client([("GET", "/global/addresses?filter=", ok({}))])
    refused, _, _ = client([("GET", "/global/addresses?filter=", error(
        403, "PERMISSION_DENIED", "Required 'compute.globalAddresses.list' permission"))])
    assert sealed_residents(manifest, empty) == sealed_residents(manifest, refused) == sealed


def test_the_presence_scope_is_the_manifests_alone_and_asks_only_for_residents() -> None:
    scope = presence_scope(gcp_manifest())
    assert (scope.run_id, scope.region, scope.copies) == (RUN, "us-west1", {R2_COPY, R3_COPY})
    assert {(item.kind, item.name) for item in scope.named} == {
        ("network", "anti-demo-test-net"), ("subnetwork", "anti-demo-test-subnet"),
        ("bucket", "example-anti-demo-bucket"), ("service_account", f"anti-demo-runner@{ACCOUNTS}"),
        ("service_account", f"anti-demo-spark@{ACCOUNTS}")}
    # No IAM policy, no batches and no peering: none is a resident, and the App holds no role to
    # read the policy or the peering with. ALL GONE's scope still asks for all three.
    assert scope.members == () and not scope.lanes and not scope.peering
    assert scope_of(gcp_manifest()).peering


def _project(clusters: list[str], *, indexed: list[str]) -> list[tuple[str, str, Response]]:
    """The inventory's reads of a project whose AlloyDB holds `clusters` (each with its primary)
    and whose search index lists `indexed` of them, everything sealed by name standing."""

    home = f"projects/{PROJECT}/locations/us-west1/clusters"
    labels = {"anti-demo-run-id": RUN, "managed-by": "terraform"}
    return [
        ("GET", ":searchAllResources", ok({"results": [
            asset("//storage.googleapis.com/example-anti-demo-bucket",
                  "storage.googleapis.com/Bucket", **labels),
            *(asset(alloydb(name), CLUSTER_TYPE, **labels) for name in indexed),
            *(asset(f"{alloydb(name)}/instances/{name}-primary", INSTANCE_TYPE, **labels)
              for name in indexed),
        ]})),
        ("GET", "/locations/us-west1/clusters", ok({"clusters": [
            {"name": f"{home}/{name}", "labels": labels} for name in clusters]})),
        ("GET", "/global/networks/anti-demo-test-net", ok({"name": "anti-demo-test-net"})),
        ("GET", "/subnetworks/anti-demo-test-subnet", ok({"name": "anti-demo-test-subnet"})),
        ("GET", "/b/example-anti-demo-bucket", ok({"name": "example-anti-demo-bucket"})),
        ("GET", f"/serviceAccounts/anti-demo-runner@{ACCOUNTS}",
         ok({"email": f"anti-demo-runner@{ACCOUNTS}"})),
        ("GET", f"/serviceAccounts/anti-demo-spark@{ACCOUNTS}",
         ok({"email": f"anti-demo-spark@{ACCOUNTS}"})),
    ]


@pytest.mark.parametrize(("live", "indexed"), [
    ([], ["r3-src"]), ([], ["r2-src", "r3-src"]), (["r2-src"], ["r2-src", "r3-src"]),
])
def test_a_stale_index_cannot_resurrect_a_cluster_or_its_primary(live, indexed):
    # The index still reports the lost cluster AND its primary. Only the regional
    # service knows which clusters still exist; it need not be polled per resident.
    api, transport, _ = client(_project(live, indexed=indexed))
    absent = absent_residents(api, gcp_manifest())
    expected = ["r3-src"] if live else ["r2-src", "r3-src"]
    assert [str(item) for item in absent] == [
        description for name in expected
        for description in (f"AlloyDB cluster {name}", f"AlloyDB instance {name}-primary")
    ]
    assert not transport.script
    urls = [url for method, url, _ in transport.calls if method == "GET"]
    assert len(urls) == len(transport.calls)
    assert sum(url.endswith("/locations/us-west1/clusters") for url in urls) == 1
    assert not any("/instances/" in url for url in urls)


@pytest.mark.parametrize("answer", [
    error(403, "PERMISSION_DENIED", "cannot list clusters"),
    ok({"unreachable": ["us-west1"]}),
    ok({"clusters": [{"name": "r3-src"}]}),
    ok({"clusters": [{"name": "projects/other-project/locations/us-west1/clusters/r3-src"}]}),
    ok({"clusters": [{"name": f"projects/{PROJECT}/locations/us-east4/clusters/r3-src"}]}),
    ok({"clusters": [{"name": f"projects/{PROJECT}/locations/us-west1/clusters/r3-src",
                      "labels": []}]}),
])
def test_a_positive_index_cannot_replace_an_unverified_regional_list(answer):
    script = _project([], indexed=["r2-src", "r3-src"])
    script[1] = ("GET", "/locations/us-west1/clusters", answer)
    api, transport, _ = client(script)
    with pytest.raises(GcpError):
        absent_residents(api, gcp_manifest())
    assert all(method == "GET" for method, *_ in transport.calls)


@pytest.mark.parametrize("numeric_in", ["index", "regional list"])
def test_verified_project_aliases_do_not_force_one_get_per_primary(numeric_in):
    script = _project(["r2-src", "r3-src"], indexed=["r2-src", "r3-src"])
    rows = (script[0][2].body["results"] if numeric_in == "index"
            else script[1][2].body["clusters"])
    for row in rows:
        row["name"] = row["name"].replace(f"projects/{PROJECT}/", "projects/123456789012/")
    api, transport, _ = client([
        *script, ("GET", f"cloudresourcemanager.googleapis.com/v1/projects/{PROJECT}",
                  ok({"projectId": PROJECT, "projectNumber": "123456789012"})),
    ])
    assert absent_residents(api, gcp_manifest()) == []
    assert not transport.script and not any("/instances/" in url for _, url, _ in transport.calls)


def test_an_indexed_instance_of_a_different_cluster_does_not_confirm_the_primary():
    script = _project(["r2-src", "r3-src"], indexed=["r2-src", "r3-src"])
    for row in script[0][2].body["results"]:
        if row["name"].endswith("/instances/r3-src-primary"):
            row["name"] = f"{alloydb('r2-src')}/instances/r3-src-primary"
    api, transport, _ = client([
        *script, ("GET", "/clusters/r3-src/instances/r3-src-primary", Response(404, None, {})),
    ])
    assert [str(item) for item in absent_residents(api, gcp_manifest())] == [
        "AlloyDB instance r3-src-primary"]
    assert not transport.script


@pytest.mark.parametrize("answer", [
    error(403, "PERMISSION_DENIED", "cannot read the instance"), ok({}),
    ok({"name": f"projects/{PROJECT}/locations/us-west1/clusters/r2-src/instances/r3-src-primary"}),
])
def test_a_failed_or_malformed_primary_read_is_not_proof_of_absence_or_presence(answer):
    api, transport, _ = client([
        *_project(["r2-src", "r3-src"], indexed=["r2-src"]),
        ("GET", "/clusters/r3-src/instances/r3-src-primary", answer),
    ])
    with pytest.raises(GcpError):
        absent_residents(api, gcp_manifest())
    assert not transport.script


def test_a_cluster_alloydbs_own_list_has_lost_is_named_with_its_primary() -> None:
    home = f"projects/{PROJECT}/locations/us-west1/clusters"
    api, transport, _ = client([
        *_project(["r2-src"], indexed=["r2-src"]),
        # The confirmation, by name: AlloyDB's own list has no r3-src either.
        ("GET", "/locations/us-west1/clusters", ok({"clusters": [{"name": f"{home}/r2-src"}]})),
    ])
    absent = absent_residents(api, gcp_manifest())
    assert [str(item) for item in absent] == ["AlloyDB cluster r3-src",
                                              "AlloyDB instance r3-src-primary"]
    assert not transport.script
    # A gone cluster took its primary with it, so the primary is never asked for; and nothing the
    # App may not read, nor anything that isn't a resident, is asked at all.
    urls = [url for _method, url, _body in transport.calls]
    assert not any("/instances/" in url for url in urls)
    assert not any(part in url for url in urls
                   for part in (":getIamPolicy", "servicenetworking", "/batches"))


def test_a_cluster_the_index_has_not_caught_up_with_is_read_before_it_is_called_absent() -> None:
    # r3-src was just made: AlloyDB lists it, labeled; Cloud Asset's index has neither it nor its
    # primary yet, so the primary is read directly.
    api, transport, _ = client([
        *_project(["r2-src", "r3-src"], indexed=["r2-src"]),
        ("GET", "/clusters/r3-src/instances/r3-src-primary", ok({"name": "r3-src-primary"})),
    ])
    assert absent_residents(api, gcp_manifest()) == []
    assert not transport.script
