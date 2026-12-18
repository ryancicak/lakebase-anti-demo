"""Only the resources infra/gcp made may reach destroy, including after a partial apply."""

from __future__ import annotations

import json
import re
import subprocess
from typing import Any

import pytest
from test_gcp_api import PROJECT, REGION, client, ok
from test_gcp_manifest import cluster
from test_gcp_manifest import manifest as gcp_section
from test_gcp_uninstall import (
    APP_ACCOUNT,
    HOME,
    INPUTS,
    RUN,
    RUNNER_ACCOUNT,
    SPARK_ACCOUNT,
    STOPPED_INPUTS,
    STOPPED_RUN,
    STORAGE_ACCOUNT,
    TERRAFORM_CLUSTERS,
    TERRAFORM_INSTALLATION_NAME,
    _first_apply_state,
    _removal_fakes,
    _resource,
    _stopped,
    batch,
)
from test_manifest_v9 import gcp_manifest

from server import gcp_uninstall, lifecycle
from server.gcp_inventory import RUN_LABEL
from server.gcp_lifecycle import TERRAFORM_ROOT, GcpSetupError
from server.gcp_uninstall import GcpUninstall, check_cluster_state, destroy_infra, state_backup

BASE = TERRAFORM_INSTALLATION_NAME
PROJECT_PATH = f"projects/{PROJECT}"
REGIONAL = f"{PROJECT_PATH}/regions/{REGION}"
ZONE = f"{REGION}-b"
COMPUTE = "https://www.googleapis.com/compute/v1"
NETWORK = f"{PROJECT_PATH}/global/networks/{BASE}"
SUBNET = f"{REGIONAL}/subnetworks/{BASE}-subnet"
RUNNER = f"{TERRAFORM_CLUSTERS['r5']}-runner-0"
TOPIC = f"{PROJECT_PATH}/topics/{RUNNER}"
SECRET = f"{PROJECT_PATH}/secrets/{BASE}-alloydb-password"
ACCOUNT = f"{PROJECT_PATH}/serviceAccounts/{RUNNER_ACCOUNT}"
APP = f"serviceAccount:{APP_ACCOUNT}"
ROLE = f"{BASE.replace('-', '_')}_address_labels"
R2 = TERRAFORM_CLUSTERS["r2"]
CLUSTER = f"{HOME}/clusters/{R2}"
FILES = ("terraform.tfstate", "terraform.tfstate.backup")


def _manifest():
    manifest = gcp_manifest(gcp=gcp_section(
        network=BASE, bucket=BASE, subnet=f"{BASE}-subnet",
        storage_credential_service_account=STORAGE_ACCOUNT, app_service_account=APP_ACCOUNT,
        runner_service_account=RUNNER_ACCOUNT, spark_service_account=SPARK_ACCOUNT,
        clusters={key: cluster(TERRAFORM_CLUSTERS[key], i) for i, key in enumerate(("r2", "r3"), 2)}
    ))
    manifest.databricks.user = "operator@example.com"
    return manifest


# A provider-shaped instance of every managed type. Project paths, self links, uppercase
# bucket locations, IAM IDs, empty gce_zone, and off-project UC identities are intentional.
TARGETS: dict[str, dict[str, Any]] = {
    "google_compute_network": {"name": BASE, "id": NETWORK, "self_link": f"{COMPUTE}/{NETWORK}"},
    "google_compute_subnetwork": {"name": f"{BASE}-subnet", "network": NETWORK, "id": SUBNET,
                                  "region": f"{COMPUTE}/{REGIONAL}"},
    "google_compute_global_address": {"name": f"{BASE}-psa", "network": f"{COMPUTE}/{NETWORK}"},
    "google_compute_firewall": {"name": f"{BASE}-internal", "network": NETWORK},
    "google_compute_router": {"name": f"{BASE}-router", "region": REGION, "network": NETWORK},
    "google_compute_address": {"name": f"{BASE}-nat-2", "region": REGION,
                               "id": f"{REGIONAL}/addresses/{BASE}-nat-2"},
    "google_compute_router_nat": {"name": f"{BASE}-nat", "router": f"{BASE}-router",
                                  "id": f"{REGIONAL}/routers/{BASE}-router/{BASE}-nat",
                                  "nat_ips": [f"{COMPUTE}/{REGIONAL}/addresses/{BASE}-nat"],
                                  "subnetwork": [{"name": SUBNET}]},
    "google_service_networking_connection": {
        "network": NETWORK, "service": "servicenetworking.googleapis.com",
        "reserved_peering_ranges": [f"{BASE}-psa"],
        "id": f"{NETWORK}:servicenetworking.googleapis.com"},
    "google_compute_instance": {
        "name": RUNNER, "instance_id": "123", "zone": ZONE,
        "id": f"{PROJECT_PATH}/zones/{ZONE}/instances/{RUNNER}",
        "boot_disk": [{"source": f"{COMPUTE}/{PROJECT_PATH}/zones/{ZONE}/disks/{RUNNER}",
                       "initialize_params": [
                           {"image": "projects/ubuntu-os-cloud/global/images/family/ubuntu"}]}],
        "network_interface": [{"network": NETWORK, "subnetwork": SUBNET}],
        "service_account": [{"email": RUNNER_ACCOUNT}]},
    "google_storage_bucket": {"location": REGION.upper(), "name": BASE, "id": BASE,
                              "url": f"gs://{BASE}",
                              "self_link": f"https://storage.googleapis.com/storage/v1/b/{BASE}"},
    "google_service_account": {"email": RUNNER_ACCOUNT, "name": ACCOUNT, "id": ACCOUNT,
                               "member": f"serviceAccount:{RUNNER_ACCOUNT}"},
    "google_alloydb_cluster": {"cluster_id": R2, "id": CLUSTER, "name": CLUSTER,
                               "location": REGION, "network_config": [{"network": NETWORK}]},
    "google_alloydb_instance": {"cluster": CLUSTER, "instance_id": f"{R2}-primary",
                                "name": f"{CLUSTER}/instances/{R2}-primary", "gce_zone": ""},
    "google_secret_manager_secret": {
        "secret_id": f"{BASE}-alloydb-password", "name": SECRET, "id": SECRET,
        "replication": [{"user_managed": [{"replicas": [{"location": REGION}]}]}]},
    "google_secret_manager_secret_version": {"secret": SECRET, "name": f"{SECRET}/versions/1",
                                             "id": f"{SECRET}/versions/1", "version": "1"},
    "google_pubsub_topic": {"name": RUNNER, "id": TOPIC,
                            "message_storage_policy": [{"allowed_persistence_regions": [REGION]}]},
    "google_pubsub_subscription": {"name": f"{RUNNER}-pull", "topic": TOPIC,
                                   "id": f"{PROJECT_PATH}/subscriptions/{RUNNER}-pull"},
    "google_project_iam_custom_role": {"role_id": ROLE, "name": f"{PROJECT_PATH}/roles/{ROLE}"},
    "google_project_iam_member": {"project": PROJECT, "member": APP, "role": "roles/alloydb.admin",
                                  "id": f"{PROJECT}/roles/alloydb.admin/{APP}"},
    "google_storage_bucket_iam_member": {
        "bucket": BASE, "role": "roles/storage.admin",
        "member": APP, "id": f"b/{BASE}/roles/storage.admin/{APP}"},
    "google_secret_manager_secret_iam_member": {"secret_id": f"{BASE}-alloydb-password",
                                                "role": "roles/secretmanager.secretAccessor",
                                                "member": f"serviceAccount:{SPARK_ACCOUNT}"},
    "google_pubsub_topic_iam_member": {"topic": RUNNER, "role": "roles/pubsub.editor",
                                      "id": f"{TOPIC}/roles/pubsub.editor/{APP}", "member": APP},
    "google_pubsub_subscription_iam_member": {"subscription": f"{RUNNER}-pull",
                                             "member": f"serviceAccount:{RUNNER_ACCOUNT}",
                                             "role": "roles/pubsub.subscriber"},
    "google_service_account_iam_member": {"service_account_id": ACCOUNT, "member": APP,
                                         "role": "roles/iam.serviceAccountUser"},
}


# Terraform for_each and count identities from the root, independent of the Python mirror.
KEYS = {
    "google_compute_address": 0,
    "google_compute_instance": "runner-0",
    "google_alloydb_cluster": "r2",
    "google_alloydb_instance": "r2",
    "google_pubsub_topic": "runner-0",
    "google_pubsub_subscription": "runner-0",
    "google_project_iam_member": "app:alloydb.admin",
    "google_storage_bucket_iam_member": "app:storage.admin",
    "google_secret_manager_secret_iam_member": "alloydb-password:spark:secretAccessor",
    "google_pubsub_topic_iam_member": "runner-0:app:editor",
    "google_pubsub_subscription_iam_member": "runner-0:runner:subscriber",
    "google_service_account_iam_member": "runner:app:iam.serviceAccountUser",
}
EXTRA_BLOCKS = [
    _resource("google_compute_address", {"name": f"{BASE}-nat"}, block="nat"),
    _resource("google_service_account", {"email": SPARK_ACCOUNT}, block="spark"),
    _resource("google_project_iam_custom_role",
              {"role_id": ROLE.replace("_address_labels", "_secret_labels")},
              block="secret_labels"),
    _resource("google_secret_manager_secret", {"secret_id": f"{RUNNER}-control"},
              block="runner_control"),
]


def _state(*resources):
    return json.dumps({"version": 4, "resources": list(resources),
                       "outputs": {"project": {"value": PROJECT}, "zone": {"value": ZONE},
                                   "region": {"value": REGION}}})


def test_every_declared_block_has_a_positive_fixture():
    files = ("alloydb", "network", "storage", "identity", "iam", "secrets", "round5_control",
             "round5_runners", "locals", "outputs", "variables", "versions")
    declared = {block for name in files for block in re.findall(
        r'resource "([^"]+)" "([^"]+)"', (TERRAFORM_ROOT / f"{name}.tf").read_text())}
    examples = [_resource(kind, attrs) for kind, attrs in TARGETS.items()]
    assert {(item["type"], item["name"]) for item in [*examples, *EXTRA_BLOCKS]} == declared


@pytest.mark.parametrize("sealed", [False, True])
def test_provider_ids_and_parents_survive_a_successful_destroy_and_rotation(
    tmp_path, monkeypatch, sealed,
):
    if sealed:
        generation, _, _ = _removal_fakes(tmp_path, monkeypatch, _manifest(), projects_stand=False)
    else:
        generation = _stopped(tmp_path)
    resources = [_resource(kind, attrs) for kind, attrs in TARGETS.items()]
    for resource in resources:
        resource["provider"] = 'provider["registry.terraform.io/hashicorp/google"]'
        if resource["type"] in KEYS:
            resource["instances"][0]["index_key"] = KEYS[resource["type"]]
    resources.extend([
        *EXTRA_BLOCKS,
        _resource("google_alloydb_cluster", {"cluster_id": TERRAFORM_CLUSTERS["r5"],
                                             "labels": {RUN_LABEL: RUN if sealed else STOPPED_RUN,
                                                        "anti-demo-round": "r5"}}),
        _resource("google_project", {"project": "another-project"}, mode="data"),
    ])
    generation.state.write_text(_state(*resources))
    calls = []

    def run(args, **options):
        calls.append(args[1])
        env = options["env"]
        assert env["TF_WORKSPACE"] == "default"
        assert not {"TF_CLI_ARGS", "TF_CLI_ARGS_destroy", "TF_VAR_project"} & env.keys()
        if args[1] == "destroy":
            state_backup(generation).write_bytes(generation.state.read_bytes())
            generation.state.write_text(_state())
        return subprocess.CompletedProcess(args, 0)

    for key in ("TF_WORKSPACE", "TF_CLI_ARGS", "TF_CLI_ARGS_destroy", "TF_VAR_project"):
        monkeypatch.setenv(key, "other")
    assert destroy_infra(generation, run=run)
    assert calls == ["init", "destroy"]


def _refuses(tmp_path, monkeypatch, sealed, file, resource):
    if sealed:
        generation, order, _ = _removal_fakes(tmp_path, monkeypatch, _manifest(),
                                              projects_stand=False)
    else:
        generation = _stopped(tmp_path, state=_first_apply_state())
        order = []
    (generation.root / file).write_text(_state(resource))

    def refuse(*args, **kwargs):
        pytest.fail("untrusted state reached a client or delete")

    monkeypatch.setattr("databricks.sdk.WorkspaceClient", refuse)
    monkeypatch.setattr(lifecycle, "_verify_databricks_identity", refuse)
    monkeypatch.setattr(GcpUninstall, "_destroy", refuse)
    with pytest.raises(GcpSetupError, match=file):
        GcpUninstall(INPUTS if sealed else STOPPED_INPUTS, generation).run(yes=True)
    assert not order and generation.root.exists()


@pytest.mark.parametrize("sealed", [False, True])
@pytest.mark.parametrize("file", FILES)
@pytest.mark.parametrize("kind", TARGETS)
def test_a_single_foreign_project_blocks_all_effects(tmp_path, monkeypatch, sealed, file, kind):
    resource = _resource(kind, TARGETS[kind], {**TARGETS[kind], "project": "another-project"})
    resource["instances"][-1]["deposed"] = "deadbeef"
    _refuses(tmp_path, monkeypatch, sealed, file, resource)


@pytest.mark.parametrize(("kind", "override"), [
    ("compute_network", {"name": "not-the-network"}),
    ("compute_network", {"self_link": f"{COMPUTE}/{NETWORK}".replace(PROJECT, "other")}),
    ("compute_network", {"id": f"{NETWORK}-other"}),
    ("compute_network", {"description": "Lakebase anti-demo another-run: another network"}),
    ("compute_subnetwork", {"region": f"{COMPUTE}/{REGIONAL}".replace(PROJECT, "other")}),
    ("compute_firewall", {"network": f"{NETWORK}-other"}),
    ("compute_router", {"region": "us-east4"}),
    ("compute_address", {"name": f"{BASE}-nat-5"}),
    ("compute_instance", {"zone": f"{REGION}-a"}),
    ("compute_instance", {"boot_disk": [{"source": f"projects/other/zones/{ZONE}/disks/x"}]}),
    ("compute_instance", {"network_interface": [{"subnetwork": "other"}]}),
    ("compute_instance", {"service_account": [{"email": SPARK_ACCOUNT}]}),
    ("compute_instance", {"labels": {"anti-demo-runner": "runner-1"}}),
    ("service_networking_connection", {"network": NETWORK.replace(PROJECT, "other")}),
    ("compute_router_nat", {"router": "another-router"}),
    ("compute_router_nat", {"nat_ips": [f"{COMPUTE}/{REGIONAL}/addresses/foreign"]}),
    ("storage_bucket", {"location": "US-EAST4"}),
    ("storage_bucket", {"labels": {RUN_LABEL: RUN}, "effective_labels": {RUN_LABEL: "other"}}),
    ("storage_bucket", {"terraform_labels": {"managed-by": "another-tool"}}),
    ("service_account", {"email": SPARK_ACCOUNT}),
    ("service_account", {"account_id": "other-account"}),
    ("alloydb_instance", {"cluster": CLUSTER.replace(REGION, "us-east4")}),
    ("alloydb_instance", {"gce_zone": "us-east4-b"}),
    ("alloydb_instance", {"instance_id": f"{TERRAFORM_CLUSTERS['r3']}-primary"}),
    ("alloydb_cluster", {"cluster_id": f"{R2}-proof", "name": f"{CLUSTER}-proof",
                         "id": f"{CLUSTER}-proof"}),
    ("alloydb_cluster", {"network_config": [{"network": NETWORK.replace(PROJECT, "other")}]}),
    ("alloydb_cluster", {"automated_backup_policy": [{"labels": {RUN_LABEL: "other"}}]}),
    ("secret_manager_secret", {"secret_id": "other"}),
    ("secret_manager_secret_version", {"name": f"{SECRET}/versions/2"}),
    ("pubsub_topic", {"labels": []}),
    ("pubsub_subscription", {"topic": TOPIC.replace("runner-0", "runner-1")}),
    ("project_iam_custom_role", {"role_id": "other"}),
    ("project_iam_member", {"role": "roles/owner"}),
    ("project_iam_member", {"id": f"another-project/roles/alloydb.admin/{APP}"}),
    ("storage_bucket_iam_member", {"bucket": "someone-elses-bucket"}),
    ("secret_manager_secret_iam_member", {"secret_id": f"{RUNNER}-control"}),
    ("pubsub_topic_iam_member", {"member": f"serviceAccount:{RUNNER_ACCOUNT}"}),
    ("pubsub_subscription_iam_member", {"role": "roles/pubsub.publisher"}),
    ("service_account_iam_member", {"service_account_id": ACCOUNT.replace(PROJECT, "other")}),
])
def test_one_contradiction_beside_an_owned_id_is_not_authority(tmp_path, monkeypatch, kind,
                                                             override):
    kind = f"google_{kind}"
    _refuses(tmp_path, monkeypatch, True, FILES[0], _resource(kind, {**TARGETS[kind], **override}))


@pytest.mark.parametrize("resource", [
    _resource("google_project", {"project": PROJECT}),
    _resource("google_compute_network", {}),
    _resource("google_compute_network", {"name": BASE}, mode="unsupported"),
    {"type": "google_compute_network", "instances": [{"attributes": None}]},
    {"type": "google_alloydb_cluster", "name": "by_round",
     "instances": [{"attributes": {"cluster_id": R2}, "index_key": "r3"}]},
    _resource("google_service_account", {"email": RUNNER_ACCOUNT}, block="spark"),
    _resource("google_compute_network", {"name": BASE}, block="other"),
    {**_resource("google_compute_network", {"name": BASE}), "module": "module.other"},
    {**_resource("google_compute_network", {"name": BASE}), "provider": "other"},
])
def test_unknown_or_malformed_state_fails_closed(tmp_path, monkeypatch, resource):
    _refuses(tmp_path, monkeypatch, False, FILES[1], resource)


def test_a_changed_state_during_workspace_discovery_is_refused_before_the_app(
    tmp_path, monkeypatch,
):
    generation, order, _ = _removal_fakes(tmp_path, monkeypatch, _manifest(), projects_stand=False)

    def changed(api, scope):
        state_backup(generation).write_text(_state(_resource("google_compute_network", {
            "name": BASE, "project": "another-project"})))
        return []

    monkeypatch.setattr(gcp_uninstall, "inventory", changed)
    with pytest.raises(GcpSetupError, match=FILES[1]):
        GcpUninstall(INPUTS, generation).run(yes=True)
    assert not order and generation.manifest.exists()


def test_numeric_project_aliases_need_independent_confirmation(tmp_path, monkeypatch):
    manifest = _manifest()
    generation, _, _ = _removal_fakes(tmp_path, monkeypatch, manifest, projects_stand=False)
    path = generation.state
    number = "123456789012"
    path.write_text(_state(_resource("google_secret_manager_secret", {
        **TARGETS["google_secret_manager_secret"], "name": SECRET.replace(PROJECT, number)})))
    kwargs = dict(run_id=RUN, project=PROJECT, region=REGION,
                  clusters=gcp_uninstall.run_clusters(manifest), manifest=manifest)
    check_cluster_state(path, **kwargs, project_number=lambda: number)
    with pytest.raises(ValueError, match="numeric project"):
        check_cluster_state(path, **kwargs, project_number=lambda: "111122223333")


@pytest.mark.parametrize(("kind", "valid", "invalid"), [
    ("compute_subnetwork", {"role": ""}, {"network": f"{NETWORK}-other"}),
    ("compute_router_nat", {"id": f"{PROJECT}/{REGION}/{BASE}-router/{BASE}-nat"},
     {"id": f"not-this-project/{REGION}/{BASE}-router/{BASE}-nat"}),
    ("service_networking_connection",
     {"id": NETWORK.replace("/", "%2F") + ":servicenetworking.googleapis.com"},
     {"id": NETWORK.replace("/", "%2F") + "-other:servicenetworking.googleapis.com"}),
    ("storage_bucket_iam_member", {"bucket": f"b/{BASE}"}, {"bucket": f"b/{BASE}-other"}),
    ("secret_manager_secret_version",
     {"project": None, "id": f"{SECRET.replace(PROJECT, '123456789012')}/versions/1"},
     {"secret": f"{SECRET}-other"}),
])
def test_provider_exported_aliases_do_not_relax_owner_checks(tmp_path, kind, valid, invalid):
    generation = _stopped(tmp_path)
    name = f"google_{kind}"
    resource = _resource(name, {**TARGETS[name], **valid})
    instance = resource["instances"][0]
    if kind == "secret_manager_secret_version":
        instance["identity"] = {"project": "", "secret": SECRET, "version": "1"}
    elif kind == "storage_bucket_iam_member":
        instance["identity"] = {"bucket": f"b/{BASE}", "condition_title": None}
    options = dict(run_id=STOPPED_RUN, project=PROJECT, region=REGION,
                   clusters=frozenset(TERRAFORM_CLUSTERS.values()),
                   project_number=lambda: "123456789012")
    generation.state.write_text(_state(resource))
    check_cluster_state(generation.state, **options)
    instance["attributes"].update(invalid)
    generation.state.write_text(_state(resource))
    with pytest.raises(GcpSetupError, match="ownership cannot be verified"):
        check_cluster_state(generation.state, **options)


@pytest.mark.parametrize(("kind", "identity", "conflict"), [
    ("compute_subnetwork", {"region": REGION, "network": BASE, "project": PROJECT},
     {"region": f"{COMPUTE}/projects/another-project/regions/{REGION}"}),
    ("compute_instance", {"zone": f"{COMPUTE}/{PROJECT_PATH}/zones/{ZONE}"},
     {"zone": f"{REGION}-a"}),
    ("compute_network", {"id": f"https://compute.googleapis.com/compute/v1/{NETWORK}"},
     {"id": f"{NETWORK}-other"}),
    ("alloydb_cluster", {"location": HOME, "project": "123456789012"},
     {"project": "111122223333"}),
    ("secret_manager_secret_version",
     {"name": f"{SECRET.replace(PROJECT, '123456789012')}/versions/1"},
     {"name": f"{SECRET}/versions/2"}),
    ("pubsub_subscription", {"topic": RUNNER}, {"topic": f"{RUNNER}-other"}),
    ("storage_bucket", {"location": REGION}, {"location": "US-EAST4"}),
    ("project_iam_member", {"member": APP.lower()}, {"member": f"serviceAccount:{SPARK_ACCOUNT}"}),
])
def test_provider_identity_and_attributes_must_resolve_to_the_same_target(
    tmp_path, kind, identity, conflict,
):
    generation = _stopped(tmp_path)
    name = f"google_{kind}"
    resource = _resource(name, TARGETS[name])
    instance = resource["instances"][0]
    instance.update(identity_schema_version=0, identity=identity)
    options = dict(run_id=STOPPED_RUN, project=PROJECT, region=REGION,
                   clusters=frozenset(TERRAFORM_CLUSTERS.values()),
                   project_number=lambda: "123456789012")
    generation.state.write_text(_state(resource))
    check_cluster_state(generation.state, **options)
    instance["identity"] = {**identity, **conflict}
    state_backup(generation).write_text(_state(resource))
    with pytest.raises(GcpSetupError, match="ownership cannot be verified"):
        check_cluster_state(state_backup(generation), **options)


def test_a_custom_role_alias_in_a_composite_iam_id_still_requires_the_original_project(tmp_path):
    generation = _stopped(tmp_path)
    role = f"{PROJECT_PATH}/roles/{ROLE}"
    resource = _resource("google_project_iam_member", {
        "project": PROJECT, "role": role, "member": APP,
        "id": f"{PROJECT}/{role.replace(PROJECT, '123456789012')}/{APP.lower()}",
    })
    resource["instances"][0]["index_key"] = "app:addressLabels"
    generation.state.write_text(_state(resource))
    options = dict(run_id=STOPPED_RUN, project=PROJECT, region=REGION,
                   clusters=frozenset(TERRAFORM_CLUSTERS.values()))
    check_cluster_state(generation.state, **options, project_number=lambda: "123456789012")
    with pytest.raises(ValueError, match="numeric project"):
        check_cluster_state(generation.state, **options, project_number=lambda: "111122223333")


@pytest.mark.parametrize("file", ["terraform.tfstate", "terraform.tfvars.json"])
def test_a_manifest_without_its_generation_files_is_not_a_pre_apply_stop(
    tmp_path, monkeypatch, file,
):
    generation, order, _ = _removal_fakes(tmp_path, monkeypatch, _manifest(), projects_stand=False)
    (generation.root / file).unlink()
    with pytest.raises(GcpSetupError, match=file):
        GcpUninstall(INPUTS, generation).run(yes=True)
    assert not order and generation.manifest.exists()


def test_a_backup_is_not_a_substitute_for_active_state_or_ownership_records(tmp_path):
    generation = _stopped(tmp_path)
    state_backup(generation).write_text(json.dumps(_first_apply_state()))
    with pytest.raises(GcpSetupError, match=FILES[1]):
        GcpUninstall(STOPPED_INPUTS, generation).run(yes=True)
    generation.provision_record.unlink()
    with pytest.raises(GcpSetupError, match=FILES[1]):
        gcp_uninstall.nothing_to_remove(generation)


@pytest.mark.parametrize("bad", [
    '{"resources":[],"lineage":"another-generation"}',
    '{"resources":[],"outputs":{"project":{"value":"another-project"}}}',
    '{"resources":[],"outputs":{"network":{"value":{"name":"another-network"}}}}',
    '{"resources":[],"resources":[]}',
    '{"resources":[],"version":3}',
])
def test_a_conflicting_or_unreadable_backup_cannot_be_ignored_even_when_empty(
    tmp_path, monkeypatch, bad,
):
    generation, order, _ = _removal_fakes(tmp_path, monkeypatch, _manifest(), projects_stand=False)
    generation.state.write_text('{"resources":[],"lineage":"this-generation"}')
    state_backup(generation).write_text(bad)
    with pytest.raises(GcpSetupError, match=FILES[1]):
        GcpUninstall(INPUTS, generation).run(yes=True)
    assert not order and generation.manifest.exists()


def test_destroy_rechecks_the_rotated_backup_before_a_retry(tmp_path):
    generation = _stopped(tmp_path, state=_first_apply_state())
    calls = []

    def run(args, **kwargs):
        calls.append(args[1])
        if args[1] == "init":
            return subprocess.CompletedProcess(args, 0)
        state_backup(generation).write_text(_state(_resource("google_storage_bucket", {
            "name": "somebody-elses-bucket"})))
        return subprocess.CompletedProcess(args, 1, "", "Error: ABORTED")

    with pytest.raises(GcpSetupError, match=FILES[1]):
        destroy_infra(generation, run=run, sleep=lambda _: None)
    assert calls == ["init", "destroy"]


def test_a_success_exit_with_managed_resources_still_in_state_does_not_prove_destroy(tmp_path):
    generation = _stopped(tmp_path, state=_first_apply_state())
    with pytest.raises(GcpSetupError, match="not ALL GONE"):
        destroy_infra(generation, run=lambda args, **kw: subprocess.CompletedProcess(args, 0))
    assert generation.provision_record.exists()


@pytest.mark.parametrize("left", ["role", "ended-batch", "unknown", "none"])
def test_unindexed_custom_roles_and_ended_proof_batches_are_checked_directly(
    tmp_path, monkeypatch, left,
):
    direct = gcp_uninstall._direct_residue
    generation, _, _ = _removal_fakes(tmp_path, monkeypatch, _manifest(), projects_stand=False)
    address = f"{PROJECT_PATH}/roles/{ROLE}"
    secret = address.replace("_address_labels", "_secret_labels")
    final = {"name": address, "deleted": left != "role"}
    if left == "unknown":
        final["name"] = "another-role"
    script = [
        ("GET", address, ok({"name": address})), ("GET", secret, ok({"name": secret})),
        ("GET", address, ok(final)),
    ]
    if left != "unknown":
        script += [
            ("GET", secret, ok({"name": secret, "deleted": True})),
            ("GET", "/batches?", ok({"batches": [batch("adr4-proof", "FAILED")]}
                                    if left == "ended-batch" else {})),
        ]
    api, transport, _ = client(script)
    monkeypatch.setattr(gcp_uninstall, "gcp_client", lambda *_: api)
    monkeypatch.setattr(gcp_uninstall, "_direct_residue", direct)
    monkeypatch.setattr(gcp_uninstall, "ALL_GONE_SETTLE_SECONDS", 0.0)
    cleanup = GcpUninstall(INPUTS, generation)
    if left == "none":
        assert not cleanup.run(yes=True).survivors and not generation.root.exists()
    else:
        with pytest.raises(GcpSetupError, match="custom role|not ALL GONE"):
            cleanup.run(yes=True)
        assert generation.manifest.exists()
    assert not transport.script
