"""What a GCP installation still has standing: the read-only half of cleanup and of ALL GONE.

The design (section 10) proves ALL GONE by what is left, never by having deleted a project. An
installation's resources are found three ways, because labels alone are not enough:

* **By label.** Everything Terraform makes that takes labels carries ``anti-demo-run-id`` (clusters
  and their instances and backups, VMs, both addresses, the bucket, the secrets, the topics and
  subscriptions), and Cloud Asset Inventory searches the project for it in one call. The search
  index lags a delete by minutes, so `gcp_uninstall`'s ALL GONE reads each of its answers again by
  the full name it carries (`Standing.full_name`), and it lags a create too, so AlloyDB's own list
  is read beside it.
* **By deterministic name.** A Round 2 or Round 3 copy is a restore of the round's own cluster
  into the shared deterministic id every edition's adapters use: ``adsc-<run>-alloydb`` for Round
  2 and ``adrc-<run>-alloydb`` for Round 3 (`safe_change.deterministic_artifact_id` and
  `recovery.deterministic_recovery_artifact_id`, as Azure's copies are named), each with a primary
  ``<copy>-primary``. A copy whose adapter never got to label it is still found by that name, in
  AlloyDB's list.
* **By the names the installation sealed.** Networks, subnets, firewall rules, routers and
  service accounts take no labels, and the Service Networking peering is a property of the
  network. Their names come from the manifest and from Terraform's state as it stood before the
  destroy, and each is asked for by name. The project's IAM policy is read for any binding that
  still names one of the installation's four service accounts.

**Nothing else in the project is the installation's.** A shared project holds other people's
resources beside an installation's, and they carry none of the run's labels or names. They are
neither counted against ALL GONE nor deleted.

**The App's presence check asks the opposite question** (`absent_residents`): not "is anything
left" but "is every resident the manifest sealed still standing", as the AWS edition counts its
databases and runners and the Azure edition its servers. It reads through the same inventory, from
the manifest alone (the App has no Terraform state), and a resident the search index has not
caught up with is read directly before it is called absent, so a lagging index never reads as
GONE. The one exception is the Private Services Access reserved range: the manifest seals its
range, not its name, and the search refuses its type, so it counts only once Compute's own list of
the run's global addresses shows it (`run_global_addresses`), and is never called absent.

Read-only: nothing here deletes.
"""

from __future__ import annotations

import json
from collections.abc import Iterable, Mapping
from dataclasses import dataclass, field
from pathlib import Path
from typing import Any

from .gcp_api import GcpClient, GcpError
from .gcp_manifest import MANAGED_BY
from .manifest import DemoManifest
from .recovery import deterministic_recovery_artifact_id
from .safe_change import SafeChangeProvider, deterministic_artifact_id

RUN_LABEL = "anti-demo-run-id"
#: The label Terraform writes `MANAGED_BY` under, which the lease and the presence check select on.
MANAGED_BY_LABEL = "managed-by"
#: Cloud Asset's name for a global address's type, which its search refuses (below). The lease
#: files the run's global addresses under it; they are found by Compute's own list.
GLOBAL_ADDRESS_TYPE = "compute.googleapis.com/GlobalAddress"

#: Every asset type a labeled resource of an installation can have, Rounds 4 to 6's included, so
#: a later phase's leftovers are found by the same search.
ASSET_TYPES: tuple[str, ...] = (
    "alloydb.googleapis.com/Cluster",
    "alloydb.googleapis.com/Instance",
    "alloydb.googleapis.com/Backup",
    "compute.googleapis.com/Instance",
    "compute.googleapis.com/Disk",
    "compute.googleapis.com/Address",
    # Not compute.googleapis.com/GlobalAddress: Cloud Asset's search refuses it as unsupported
    # (INVALID_ARGUMENT, the live App 2026-11-10), and it would fail the whole search. The PSA
    # reserved range is found by name instead (the network's service connections, the seal), and
    # by Compute's own list of the run's global addresses (`run_global_addresses`).
    "compute.googleapis.com/Network",
    "compute.googleapis.com/Subnetwork",
    "compute.googleapis.com/Firewall",
    "compute.googleapis.com/Router",
    "storage.googleapis.com/Bucket",
    "secretmanager.googleapis.com/Secret",
    "pubsub.googleapis.com/Topic",
    "pubsub.googleapis.com/Subscription",
    "iam.googleapis.com/ServiceAccount",
    "datastream.googleapis.com/Stream",
    "datastream.googleapis.com/ConnectionProfile",
    "dataproc.googleapis.com/Batch",
)
CLUSTER_TYPE = "alloydb.googleapis.com/Cluster"
INSTANCE_TYPE = "alloydb.googleapis.com/Instance"
VM_TYPE = "compute.googleapis.com/Instance"
TOPIC_TYPE = "pubsub.googleapis.com/Topic"

#: Terraform resource types that take no label, or whose Cloud Asset entry may lag, read from the
#: generation's state before the destroy: (inventory kind, whether the name is regional).
_STATE_KINDS: Mapping[str, tuple[str, bool]] = {
    "google_compute_network": ("network", False),
    "google_compute_subnetwork": ("subnetwork", True),
    "google_compute_firewall": ("firewall", False),
    "google_compute_router": ("router", True),
    "google_compute_global_address": ("global_address", False),
    "google_compute_address": ("address", True),
    "google_service_account": ("service_account", False),
    "google_storage_bucket": ("bucket", False),
}


@dataclass(frozen=True)
class Standing:
    name: str
    type: str
    reason: str  # "run label", "copy name", "resource name" or "iam binding"
    #: The name the read that found it gave: Cloud Asset's full resource name
    #: (``//<service>/<path>``) for the search's answers, AlloyDB's path for its own list's, empty
    #: for the rest. Not part of what the item is, whichever read found it. ALL GONE reads the
    #: search's answers again by it, because the index lags a delete by minutes.
    full_name: str = field(default="", compare=False)


@dataclass(frozen=True)
class NamedResource:
    """A resource found by the name the installation sealed, not by a label."""

    #: network, subnetwork, firewall, router, global_address, address, service_account, bucket,
    #: stream or connection_profile (Round 6's, sealed in `gcp.round6`).
    kind: str
    name: str
    region: str | None = None


@dataclass(frozen=True)
class InventoryScope:
    """What one installation's inventory looks for: its run, its region, the copy names its
    clusters can have, the unlabeled resources it sealed and the members ALL GONE must not find."""

    run_id: str
    region: str
    copies: frozenset[str] = frozenset()
    named: tuple[NamedResource, ...] = ()
    #: IAM members (``serviceAccount:<email>``) whose project bindings the destroy removes.
    members: tuple[str, ...] = ()
    #: Whether a Spark lane is sealed (Round 4's or Round 6's), so a running batch of the run is
    #: looked for; an installation without one has nothing that submits batches.
    lanes: bool = False
    #: Whether the network's Private Services Access peering is looked for once the network
    #: stands. ALL GONE asks; the App's presence check doesn't: the peering is not a resident it
    #: counts, and infra/gcp/iam.tf binds the App no Service Networking role to read it with.
    peering: bool = True
    #: Teardown also knows the exact IDs a partial apply or a restore proof could have left.
    clusters: frozenset[str] = frozenset()


def copy_names(installation: DemoManifest | str) -> frozenset[str]:
    """The only cluster names a Round 2 or Round 3 copy of this installation can have: the shared
    deterministic artifact ids the adapters restore into (``adsc-<run>-alloydb`` and
    ``adrc-<run>-alloydb``), as `azure_inventory.copy_names` derives Azure's. Takes the manifest or
    its run id."""

    run_id = installation if isinstance(installation, str) else installation.run_id
    provider = SafeChangeProvider.ALLOYDB_POSTGRES
    return frozenset({deterministic_artifact_id(run_id, provider),
                      deterministic_recovery_artifact_id(run_id, provider)})


def copy_instance_name(copy: str) -> str:
    """A copy's primary instance, as the adapters name it."""

    return f"{copy}-primary"


def _short(full_name: str) -> str:
    return full_name.rstrip("/").rsplit("/", 1)[-1]


def _labels(resource: Mapping[str, Any]) -> dict[str, str]:
    labels = resource.get("labels")
    return ({str(key): str(value) for key, value in labels.items()}
            if isinstance(labels, Mapping) else {})


def classify(results: Iterable[Mapping[str, Any]], scope: InventoryScope) -> list[Standing]:
    """Cloud Asset search results (or AlloyDB's cluster list) that are this installation's."""

    found: list[Standing] = []
    for resource in results:
        full_name = str(resource.get("name") or "")
        name = _short(full_name)
        kind = str(resource.get("assetType") or resource.get("type") or CLUSTER_TYPE)
        if _labels(resource).get(RUN_LABEL) == scope.run_id:
            found.append(Standing(name, kind, "run label", full_name))
        elif kind == CLUSTER_TYPE and name in scope.copies:
            found.append(Standing(name, kind, "copy name", full_name))
        elif kind == CLUSTER_TYPE and name in scope.clusters:
            found.append(Standing(name, kind, "cluster name", full_name))
    return found


def named_from_state(state_path: Path) -> list[NamedResource]:
    """The unlabeled resources Terraform's state names, read before a destroy empties it."""

    if not state_path.exists():
        return []
    state = json.loads(state_path.read_text(encoding="utf-8"))
    named: list[NamedResource] = []
    for resource in state.get("resources") or []:
        if resource.get("mode") not in (None, "managed"):
            continue
        kinds = _STATE_KINDS.get(str(resource.get("type") or ""))
        if kinds is None:
            continue
        kind, regional = kinds
        for instance in resource.get("instances") or []:
            attributes = instance.get("attributes") or {}
            name = str(attributes.get("email") or attributes.get("name") or "")
            if not name:
                continue
            region = _short(str(attributes.get("region") or "")) if regional else None
            named.append(NamedResource(kind, name, region or None))
    return named


def _gcp_section(manifest: DemoManifest) -> Any:
    gcp = getattr(manifest, "gcp", None)
    if gcp is None:
        raise ValueError("this manifest is not a GCP installation's: it has no gcp section")
    return gcp


def sealed_names(gcp: Any) -> tuple[NamedResource, ...]:
    """The resources every GCP installation seals by name in its manifest, which the inventory
    reads one by one: its network and subnet (they take no label), its bucket, and the two service
    accounts Terraform makes for it (the runner's and the Spark batches')."""

    return (
        NamedResource("network", gcp.network),
        NamedResource("subnetwork", gcp.subnet, gcp.region),
        NamedResource("bucket", gcp.bucket),
        NamedResource("service_account", gcp.runner_service_account),
        NamedResource("service_account", gcp.spark_service_account),
    )


def scope_of(
    manifest: DemoManifest, state_path: Path | None = None, *,
    clusters: frozenset[str] = frozenset(),
) -> InventoryScope:
    """The inventory's scope for `manifest`: the manifest's own names, plus Terraform's state when
    the generation has one."""

    gcp = _gcp_section(manifest)
    named: dict[tuple[str, str], NamedResource] = {}
    for item in (
        *sealed_names(gcp),
        *lane_resources(gcp),
        *(named_from_state(state_path) if state_path is not None else ()),
    ):
        named.setdefault((item.kind, item.name), item)
    members = tuple(dict.fromkeys(
        f"serviceAccount:{email}" for email in (
            gcp.runner_service_account, gcp.spark_service_account, gcp.app_service_account,
            gcp.storage_credential_service_account)))
    return InventoryScope(run_id=manifest.run_id, region=gcp.region, copies=copy_names(manifest),
                          named=tuple(named.values()), members=members, clusters=clusters,
                          lanes=getattr(gcp, "round4", None) is not None
                          or getattr(gcp, "round6", None) is not None)


def _read_named(api: GcpClient, item: NamedResource, region: str) -> dict[str, Any] | None:
    where = item.region or region
    if item.kind == "network":
        return api.get_network(item.name)
    if item.kind == "subnetwork":
        return api.get_subnetwork(where, item.name)
    if item.kind == "firewall":
        return api.get_firewall(item.name)
    if item.kind == "router":
        return api.get_router(where, item.name)
    if item.kind == "global_address":
        return api.get_global_address(item.name)
    if item.kind == "address":
        return api.get_address(where, item.name)
    if item.kind == "service_account":
        return api.get_service_account(item.name)
    if item.kind == "bucket":
        return api.get_bucket(item.name)
    if item.kind == "stream":
        return api.get_stream(where, item.name)
    if item.kind == "connection_profile":
        return api.get_connection_profile(where, item.name)
    raise ValueError(f"no reader for a {item.kind}")


def round6_names(gcp: Any) -> tuple[str, str, str] | None:
    """The very same three names for deletion and verification, even if setup stopped after
    creating the profiles or stream but before sealing the lane (`ensure_round6_lane`)."""

    seal = getattr(gcp, "round6", None)
    if seal is not None:
        return seal.stream, seal.source_profile, seal.destination_profile
    cluster = gcp.clusters.get("r6")
    if cluster is None:
        return None
    return f"{cluster.cluster}-stream", f"{cluster.cluster}-source", f"{cluster.cluster}-bucket"


def lane_resources(gcp: Any) -> list[NamedResource]:
    """Round 6's Datastream resources, read directly without waiting for Cloud Asset's index."""

    names = round6_names(gcp)
    if names is None:
        return []
    stream, *profiles = names
    return [NamedResource("stream", stream, gcp.region),
            *(NamedResource("connection_profile", profile, gcp.region) for profile in profiles)]


def active_batches(api: GcpClient, scope: InventoryScope) -> list[Standing]:
    """The installation's Serverless Spark batches still running: a Round 4 or Round 6 batch a
    bout left behind bills until it ends, so ALL GONE lists it (a batch that has ended is only
    a record, and the destroy of its labels' owner is enough)."""

    found = []
    for item in api.list_batches(scope.region, filter=f"labels.{RUN_LABEL} = {scope.run_id}"):
        if item.get("state") in ("PENDING", "RUNNING", "CANCELLING"):
            name = str(item.get("name") or "").rsplit("/", 1)[-1]
            found.append(Standing(name, "dataproc.googleapis.com/Batch", "running batch"))
    return found


def run_label_filter(run_id: str) -> str:
    """Compute's list filter for one run's labeled resources. Compute's list calls take AIP-160
    filters, where a label is a nested field: ``labels.anti-demo-run-id="<run>"``."""

    return f'labels.{RUN_LABEL}="{run_id}"'


def run_global_addresses(api: GcpClient, run_id: str) -> list[dict[str, Any]]:
    """The run's Terraform-made global addresses, by Compute's own list: today the one
    infra/gcp/network.tf makes, the Private Services Access reserved range.

    Cloud Asset's search refuses the type, and the manifest seals the range's CIDR, not its
    name, so this list is how the lease and the presence check find it. Each address carries
    the run's label and ``managed-by = terraform``, checked here as well as by the filter. A
    refused list raises its `GcpError`; the caller decides what that means.
    """

    return [item for item in api.list_global_addresses(filter=run_label_filter(run_id))
            if _labels(item).get(RUN_LABEL) == run_id
            and _labels(item).get(MANAGED_BY_LABEL) == MANAGED_BY]


def inventory(api: GcpClient, scope: InventoryScope) -> list[Standing]:
    """Everything in the project that belongs to the installation, or rides on it.

    Three reads, each catching what the others miss: Cloud Asset's search by label (its index can
    lag a create or a delete by minutes), AlloyDB's own cluster list (a copy being restored, or one
    its adapter never labeled), and each unlabeled resource by its sealed name, with the project's
    IAM policy read for bindings that still name the installation's accounts.
    """

    found: dict[tuple[str, str], Standing] = {}

    def add(items: Iterable[Standing]) -> None:
        for item in items:
            found.setdefault((item.type, item.name), item)

    add(classify(api.search_resources(query=f'labels:"{scope.run_id}"', asset_types=ASSET_TYPES),
                 scope))
    add(classify(api.list_clusters(scope.region), scope))
    if scope.lanes:
        add(active_batches(api, scope))
    network_stands = False
    for item in scope.named:
        if _read_named(api, item, scope.region) is None:
            continue
        add([Standing(item.name, item.kind, "resource name")])
        network_stands = network_stands or item.kind == "network"
    if network_stands and scope.peering:
        for item in scope.named:
            if item.kind == "network" and api.service_connections(item.name):
                add([Standing(f"{item.name} peering", "service_connection", "resource name")])
    if scope.members:
        for binding in api.project_iam_policy().get("bindings") or []:
            role = str(binding.get("role") or "")
            for member in binding.get("members") or []:
                if member in scope.members:
                    add([Standing(f"{role} for {member}", "iam binding", "iam binding")])
    return list(found.values())


def all_gone(standing: Iterable[Standing]) -> bool:
    """ALL GONE: nothing of the run's left, by label, by copy name, by sealed name or in IAM."""

    return not list(standing)


# The App's presence check --------------------------------------------------------------------


@dataclass(frozen=True)
class SealedResident:
    """One resource a GCP installation sealed, which the App's presence check expects to stand."""

    #: cluster, instance (a cluster's primary), network, subnetwork, bucket, service_account, vm
    #: (a Round 5 runner), topic (a Round 5 control topic) or global_address (the PSA reserved
    #: range, counted only once Compute's list shows it).
    kind: str
    name: str
    #: An AlloyDB instance's cluster.
    cluster: str | None = None

    def __str__(self) -> str:
        return f"{_RESIDENT_WORDS[self.kind]} {self.name}"


_RESIDENT_WORDS: Mapping[str, str] = {
    "cluster": "AlloyDB cluster", "instance": "AlloyDB instance", "network": "network",
    "subnetwork": "subnet", "bucket": "bucket", "service_account": "service account",
    "vm": "Round 5 runner VM", "topic": "Pub/Sub topic",
    "global_address": "Private Services Access range",
}

#: What the inventory reports each kind of resident as. A labeled one is found by Cloud Asset's
#: search, a cluster by AlloyDB's own list as well. One sealed by name counts only by that name's
#: read, which is the resource's own answer: the search index can still list a bucket whose delete
#: has finished.
_FOUND_AS: Mapping[str, str] = {
    "cluster": CLUSTER_TYPE, "instance": INSTANCE_TYPE, "vm": VM_TYPE, "topic": TOPIC_TYPE,
    "network": "network", "subnetwork": "subnetwork", "bucket": "bucket",
    "service_account": "service_account", "global_address": "global_address",
}


def sealed_residents(
    manifest: DemoManifest, api: GcpClient | None = None
) -> tuple[SealedResident, ...]:
    """Every resource the presence check expects to find standing: the manifest's, and with `api`
    the Private Services Access reserved range once Compute's own list confirms it.

    From the manifest: the clusters by round and their primaries, the network, the subnet, the
    bucket and the installation's own two service accounts; once Round 5 is sealed, its cluster
    and primary (the r5 round's, counted once), its two runner VMs and their two control topics. A
    Round 2 or Round 3 copy is a bout's and is never sealed; the two Databricks-generated service
    accounts are Unity Catalog's, not Terraform's.

    The range counts if, and only if, `run_global_addresses` lists it. The manifest seals its
    CIDR, not its name, so it is never called absent: a list that doesn't show it, or one Google
    refuses, leaves it out. A full install (five rounds' clusters and Round 5) counts 19 without
    it and 20 with it.
    """

    gcp = _gcp_section(manifest)
    residents: dict[tuple[str, str, str | None], SealedResident] = {}

    def add(resident: SealedResident) -> None:
        residents.setdefault((resident.kind, resident.name, resident.cluster), resident)

    for key in sorted(gcp.clusters):
        seal = gcp.clusters[key]
        add(SealedResident("cluster", seal.cluster))
        add(SealedResident("instance", seal.instance, seal.cluster))
    round5 = getattr(manifest, "round5_gcp", None)
    if round5 is not None:
        add(SealedResident("cluster", round5.cluster))
        add(SealedResident("instance", round5.instance, round5.cluster))
    for item in sealed_names(gcp):
        add(SealedResident(item.kind, item.name))
    if round5 is not None:
        for vm in (round5.lakebase_runner_vm, round5.competitor_runner_vm):
            add(SealedResident("vm", vm))
        for topic in (round5.lakebase_control_topic, round5.competitor_control_topic):
            add(SealedResident("topic", topic))
    if api is not None:
        try:
            addresses = run_global_addresses(api, manifest.run_id)
        except GcpError:
            addresses = []  # unconfirmed, so left out: never absent on a refused read
        for address in addresses:
            if address.get("name"):
                add(SealedResident("global_address", str(address["name"])))
    return tuple(residents.values())


def presence_scope(manifest: DemoManifest) -> InventoryScope:
    """The inventory's scope as the App reads it: from the manifest alone, since the App has no
    Terraform state, and nothing but residents. No IAM policy, Spark batch or peering is looked
    for: none is a resident, and none of the roles infra/gcp/iam.tf binds for the App is there to
    read the project's IAM policy or its Service Networking peering."""

    gcp = _gcp_section(manifest)
    return InventoryScope(run_id=manifest.run_id, region=gcp.region, copies=copy_names(manifest),
                          named=sealed_names(gcp), peering=False)


def absent_residents(api: GcpClient, manifest: DemoManifest) -> list[SealedResident]:
    """The sealed residents (`sealed_residents`) the project no longer holds, in their order.
    Read-only.

    One inventory pass over `presence_scope`: Cloud Asset's search by the run's label, AlloyDB's
    own cluster list and a read of each resident sealed by name. The search index lags a create by
    minutes, so a labeled resident it doesn't list is read directly before it is called absent: a
    cluster by AlloyDB's own list (by name, whatever its labels say), a primary by `get_instance`,
    a runner by `get_compute_instance`, a topic by `get_topic`. A cluster that is gone took its
    primary with it, so that primary isn't asked for.

    A read that fails raises (a `GcpError`, or the token source's own error), so the caller reports
    the installation unverified rather than a resident absent on the strength of a failed read.
    """

    gcp = _gcp_section(manifest)
    standing = inventory(api, presence_scope(manifest))
    found = {(item.type, item.name) for item in standing}
    unconfirmed = [resident for resident in sealed_residents(manifest)
                   if (_FOUND_AS[resident.kind], resident.name) not in found]
    gone_clusters: set[str] = set()
    if any(resident.kind == "cluster" for resident in unconfirmed):
        listed = {_short(str(item.get("name") or "")) for item in api.list_clusters(gcp.region)}
        gone_clusters = {resident.name for resident in unconfirmed
                         if resident.kind == "cluster" and resident.name not in listed}
    absent: list[SealedResident] = []
    for resident in unconfirmed:
        if resident.kind == "cluster":
            stands = resident.name not in gone_clusters
        elif resident.kind == "instance":
            stands = resident.cluster not in gone_clusters and api.get_instance(
                gcp.region, str(resident.cluster), resident.name) is not None
        elif resident.kind == "vm":
            stands = api.get_compute_instance(gcp.zone, resident.name) is not None
        elif resident.kind == "topic":
            stands = api.get_topic(resident.name) is not None
        else:
            # Read by its sealed name inside the inventory, and that read found nothing.
            stands = False
        if not stands:
            absent.append(resident)
    return absent


__all__ = [
    "ASSET_TYPES",
    "CLUSTER_TYPE",
    "GLOBAL_ADDRESS_TYPE",
    "INSTANCE_TYPE",
    "MANAGED_BY_LABEL",
    "RUN_LABEL",
    "TOPIC_TYPE",
    "VM_TYPE",
    "InventoryScope",
    "NamedResource",
    "SealedResident",
    "Standing",
    "absent_residents",
    "all_gone",
    "classify",
    "copy_instance_name",
    "copy_names",
    "inventory",
    "named_from_state",
    "presence_scope",
    "round6_names",
    "run_global_addresses",
    "run_label_filter",
    "scope_of",
    "sealed_names",
    "sealed_residents",
]
