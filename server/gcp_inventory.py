"""What a GCP installation still has standing: the read-only half of cleanup and of ALL GONE.

The design (section 10) proves ALL GONE by what is left, never by having deleted a project. An
installation's resources are found three ways, because labels alone are not enough:

* **By label.** Everything Terraform makes that takes labels carries ``anti-demo-run-id`` (clusters
  and their instances and backups, VMs, both addresses, the bucket, the secrets, the topics and
  subscriptions), and Cloud Asset Inventory searches the project for it in one call. The search
  index lags a delete or relabel by minutes, so teardown checks each candidate's full name and
  current labels. It lags a create too, so AlloyDB's own list is read beside it.
* **By deterministic name.** A Round 2 or Round 3 copy is a restore of the round's own cluster
  into the shared deterministic id every edition's adapters use: ``adsc-<run>-alloydb`` for Round
  2 and ``adrc-<run>-alloydb`` for Round 3 (`safe_change.deterministic_artifact_id` and
  `recovery.deterministic_recovery_artifact_id`, as Azure's copies are named), each with a primary
  ``<copy>-primary``. A copy whose adapter never got to label it is still found by that name, in
  AlloyDB's list.
* **By the names the installation sealed.** Networks, subnets, firewall rules, routers and
  service accounts take no labels, and the Service Networking peering is a property of the
  network. Their names come from the manifest, Terraform's state and its backup. Round 5's
  Pub/Sub pairs and control secrets stand from the first apply, even before its cluster or
  seal exists. The project's IAM policy is read for any binding that still names one of the
  installation's four service accounts.

**Nothing else in the project is the installation's.** A shared project holds other people's
resources beside an installation's, and they carry none of the run's labels or names. They are
neither counted against ALL GONE nor deleted.

**The App's presence check asks the opposite question** (`absent_residents`): not "is anything
left" but "is every resident the manifest sealed still standing", as the AWS edition counts its
databases and runners and the Azure edition its servers. AlloyDB's regional list decides which
sealed clusters exist. A stale index entry cannot keep a missing cluster or its primary
present. Other residents missing from the index are read directly before they are called
absent. The one exception is the Private Services Access reserved range: the manifest seals its
range, not its name, and the search refuses its type, so it counts only once Compute's own list of
the run's global addresses shows it (`run_global_addresses`), and is never called absent.

Read-only: nothing here deletes.
"""

from __future__ import annotations

import json
import re
from collections.abc import Iterable, Mapping
from dataclasses import dataclass, field
from pathlib import Path
from typing import Any

from .gcp_api import BATCH_ENDED_STATES, GcpClient, GcpError, resource_path
from .gcp_manifest import MANAGED_BY, label_value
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

#: A direct lookup and an index hit for the same resource count once.
_ASSET_FOR_KIND = {
    "network": "compute.googleapis.com/Network", "subnetwork": "compute.googleapis.com/Subnetwork",
    "firewall": "compute.googleapis.com/Firewall", "router": "compute.googleapis.com/Router",
    "address": "compute.googleapis.com/Address", "global_address": GLOBAL_ADDRESS_TYPE,
    "bucket": "storage.googleapis.com/Bucket",
    "service_account": "iam.googleapis.com/ServiceAccount",
    "stream": "datastream.googleapis.com/Stream",
    "connection_profile": "datastream.googleapis.com/ConnectionProfile",
    "vm": VM_TYPE, "topic": TOPIC_TYPE, "subscription": "pubsub.googleapis.com/Subscription",
    "secret": "secretmanager.googleapis.com/Secret",
}

#: Terraform resource types that take no label, or whose Cloud Asset entry may lag, read from the
#: generation's state before the destroy: (inventory kind, location field).
_STATE_KINDS: Mapping[str, tuple[str, str | None]] = {
    "google_compute_network": ("network", None),
    "google_compute_subnetwork": ("subnetwork", "region"),
    "google_compute_firewall": ("firewall", None),
    "google_compute_router": ("router", "region"),
    "google_compute_global_address": ("global_address", None),
    "google_compute_address": ("address", "region"),
    "google_compute_instance": ("vm", "zone"),
    "google_service_account": ("service_account", None),
    "google_storage_bucket": ("bucket", None),
    "google_pubsub_topic": ("topic", None),
    "google_pubsub_subscription": ("subscription", None),
    "google_secret_manager_secret": ("secret", None),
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
    #: vm, secret, topic, subscription, stream or connection_profile.
    kind: str
    name: str
    #: A Compute instance is zonal, not regional.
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
    project: str = ""
    zone: str = ""
    owner_label: str = ""
    #: The App's presence check has a separate, resident-only confirmation path.
    confirm_assets: bool = True

    @property
    def lookups(self) -> tuple[NamedResource, ...]:
        """Include the exact first-apply names even for a provision without a manifest.

        `run_clusters` and `unsealed_clusters` both supply Terraform's r5 ID, including
        installations with a non-default name prefix. No prefix search of the project.
        """

        if not self.confirm_assets:  # The App only reads residents, never teardown controls.
            return self.named
        names = dict.fromkeys(self.named)
        for cluster in sorted(self.clusters):
            if cluster.endswith("-r5"):
                names.update(dict.fromkeys(_runner_names(cluster, self.zone)))
        return tuple(names)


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


def _live_labels(resource: Mapping[str, Any]) -> Mapping[str, str]:
    labels = resource.get("labels", {})
    if ("error" in resource or not isinstance(labels, Mapping)
            or any(not isinstance(labels[key], str) or not labels[key]
                   for key in (RUN_LABEL, MANAGED_BY_LABEL) if key in labels)):
        raise GcpError("invalid resource identity", code="INVALID_IDENTITY")
    return labels


def _check_ownership(labels: Mapping[str, str], scope: InventoryScope, name: str,
                     kind: str) -> None:
    """Missing labels don't erase an exact name. Explicit contradictions are not ownership."""

    managers = {MANAGED_BY}
    if kind in (CLUSTER_TYPE, INSTANCE_TYPE):
        if name in scope.copies or name.removesuffix("-primary") in scope.copies:
            managers.add("lakebase-anti-demo-round-2")  # both copy adapters
    elif kind == "alloydb.googleapis.com/Backup":
        managers.add("release-bar")
    if (labels.get(RUN_LABEL, scope.run_id) != scope.run_id
            or (scope.owner_label and labels.get("owner", scope.owner_label) != scope.owner_label)
            or labels.get(MANAGED_BY_LABEL, MANAGED_BY) not in managers):
        raise GcpError(f"conflicting ownership labels on {kind} {name}", code="OWNERSHIP_CONFLICT")


def _local_cluster(full_name: str, scope: InventoryScope) -> bool:
    match = re.fullmatch(r"projects/([^/]+)/locations/([^/]+)/clusters/[^/]+",
                         resource_path(full_name))
    return bool(match and match[2] == scope.region
                and (not scope.project or match[1] == scope.project or match[1].isdigit()))


def classify(results: Iterable[Mapping[str, Any]], scope: InventoryScope) -> list[Standing]:
    """Candidates from the index or direct evidence from the regional cluster list.

    A deterministic name identifies a cluster only in its own region. Never let a stale
    index hit overrule either a direct list or a different full name with the same last part.
    """

    found: list[Standing] = []
    for resource in results:
        full_name = str(resource.get("name") or "")
        name = _short(full_name)
        kind = str(resource.get("assetType") or resource.get("type") or CLUSTER_TYPE)
        local = kind == CLUSTER_TYPE and _local_cluster(full_name, scope)
        exact = local and (name in scope.copies or name in scope.clusters)
        labels = _live_labels(resource) if scope.confirm_assets else _labels(resource)
        if scope.confirm_assets and not full_name.startswith("//"):
            if not local:
                raise GcpError("invalid regional cluster name", code="INVALID_IDENTITY")
            if exact or labels.get(RUN_LABEL) == scope.run_id:
                _check_ownership(labels, scope, name, kind)
        if labels.get(RUN_LABEL) == scope.run_id:
            found.append(Standing(name, kind, "run label", full_name))
        elif exact and name in scope.copies:
            found.append(Standing(name, kind, "copy name", full_name))
        elif exact:
            found.append(Standing(name, kind, "cluster name", full_name))
    return found


def _project_path(api: GcpClient, path: str) -> str:
    """Only the target project's ID or its independently resolved number are equivalent."""

    parts = path.split("/", 2)
    if (len(parts) != 3 or parts[0] != "projects"
            or (parts[1] != api.project
                and not (parts[1].isdigit() and parts[1] == api.project_number()))):
        raise GcpError("unverified resource project", code="INVALID_IDENTITY")
    return parts[2]


def confirm_asset(api: GcpClient, scope: InventoryScope, item: Standing) -> Standing | None:
    """Recheck an index hit by its *full* identity, not just the last path component.

    A replacement carrying a different run's label isn't ours. If the only link was a
    stale label and the live answer has no run label, ownership is unknown, not absence.
    """

    path = resource_path(item.full_name)
    service = item.type.split("/", 1)[0]
    invalid = GcpError(f"unverified identity of {item.type} {item.name}", code="INVALID_IDENTITY")
    if (item.type not in ASSET_TYPES or not item.full_name.startswith(f"//{service}/")
            or not re.fullmatch(r"[\w@.~+%-]+(?:/[\w@.~+%-]+)*", path)
            or {"..", "."}.intersection(path.split("/"))):
        raise invalid
    if service == "storage.googleapis.com" and path != item.name:
        raise invalid
    relative = path if service == "storage.googleapis.com" else _project_path(api, path)
    if service == "secretmanager.googleapis.com" and not re.fullmatch(
            r"secrets/[A-Za-z0-9_-]{1,255}", relative):
        raise invalid
    live = api.get_resource(item.full_name)
    if live is None:
        return None
    if not isinstance(live, Mapping) or not isinstance(live.get("name"), str):
        raise invalid
    # Compute responds with a short name. Other APIs respond with a project-qualified path.
    name = resource_path(live["name"])
    if name not in (item.name, path) and _project_path(api, name) != relative:
        raise invalid
    labels = _live_labels(live)
    exact = (item.type == CLUSTER_TYPE and _local_cluster(path, scope)
             and (item.name in scope.copies or item.name in scope.clusters))
    exact = exact or any(
        item.type == _ASSET_FOR_KIND.get(target.kind) and item.name == target.name
        and (not target.region or f"/{target.region}/" in path) for target in scope.lookups)
    if not exact:
        if RUN_LABEL not in labels:
            raise invalid
        if labels[RUN_LABEL] != scope.run_id:
            return None
    _check_ownership(labels, scope, item.name, item.type)
    # This is direct evidence now. `still_standing` must not replace it with another
    # GET made after a different object has acquired the same name.
    return Standing(item.name, item.type, item.reason, path)


def named_from_state(
    state_path: Path, *, run_id: str = "", project: str = "", region: str = "", zone: str = "",
) -> list[NamedResource]:
    """Exact read targets, never authority to remove a resource.

    The provider stores Compute locations as names or self links, Secret Manager names as
    paths alongside `secret_id`, and service accounts by email. Do not turn a broken entry
    into an empty result or silently transplant another project's name into this one.
    """

    if state_path.is_symlink():
        raise ValueError(f"unverified Terraform state: {state_path.name}")
    if not state_path.exists():
        return []
    state = json.loads(state_path.read_text(encoding="utf-8"))
    if not isinstance(state, dict) or not isinstance(state.get("resources"), list):
        raise ValueError(f"invalid Terraform state: {state_path.name}")
    named: list[NamedResource] = []
    for resource in state["resources"]:
        if not isinstance(resource, dict) or not resource.get("type"):
            raise ValueError(f"invalid Terraform resource in {state_path.name}")
        if resource.get("mode") == "data":
            continue
        kinds = _STATE_KINDS.get(str(resource.get("type") or ""))
        if kinds is None:
            continue
        kind, location = kinds
        invalid = f"unverified {kind} in {state_path.name}"
        if (resource.get("mode") not in (None, "managed")
                or not isinstance(resource.get("instances"), list)):
            raise ValueError(invalid)
        for instance in resource["instances"]:
            attrs = instance.get("attributes") if isinstance(instance, dict) else None
            if (not isinstance(attrs, dict)
                    or (project and attrs.get("project", project) != project)):
                raise ValueError(invalid)
            field = {"service_account": "email", "secret": "secret_id"}.get(kind, "name")
            raw = attrs.get(field) or attrs.get("name")
            if not isinstance(raw, str) or not re.fullmatch(r"[\w@.~+%-]+", _short(raw)):
                raise ValueError(invalid)
            name = _short(raw)
            prefix = f"projects/{project}/" if project else "projects/"
            if name in (".", "..") or ("/" in raw and not raw.startswith(prefix)):
                raise ValueError(invalid)
            where = _short(str(attrs.get(location) or "")) if location else ""
            expected = zone if location == "zone" else region
            if location and expected and where and where != expected:
                raise ValueError(invalid)
            for key in ("labels", "terraform_labels", "effective_labels"):
                labels = attrs.get(key)
                if labels is not None and (
                    not isinstance(labels, dict)
                    or (run_id and labels.get(RUN_LABEL, run_id) != run_id)
                    or labels.get(MANAGED_BY_LABEL, MANAGED_BY) != MANAGED_BY
                ):
                    raise ValueError(invalid)
            place = (where or expected or None) if location else None
            named.append(NamedResource(kind, name, place))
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


def _runner_names(cluster: str, zone: str) -> Iterable[NamedResource]:
    """infra/gcp/{round5_control,round5_runners,secrets}.tf use the same two runner keys."""

    for key in ("runner-0", "runner-1"):
        name = f"{cluster}-{key}"
        yield NamedResource("topic", name)
        yield NamedResource("subscription", f"{name}-pull")
        yield NamedResource("secret", f"{name}-control")
        if zone:  # A provision that stopped before the manifest has no VMs.
            yield NamedResource("vm", name, zone)


def _control_names(manifest: DemoManifest) -> Iterable[NamedResource]:
    gcp = _gcp_section(manifest)
    for seal in gcp.clusters.values():
        yield NamedResource("secret", seal.password_secret)
    round5 = manifest.round5_gcp
    if round5 is not None:
        for side in ("lakebase", "competitor"):
            yield NamedResource("vm", getattr(round5, f"{side}_runner_vm"), gcp.zone)
            yield NamedResource("topic", getattr(round5, f"{side}_control_topic"))
            yield NamedResource("subscription", getattr(round5, f"{side}_control_subscription"))
            yield NamedResource("secret", getattr(round5, f"{side}_control_secret"))
        yield NamedResource("secret", round5.competitor_master_secret)
    elif "r5" in gcp.clusters:
        yield from _runner_names(gcp.clusters["r5"].cluster, gcp.zone)


def scope_of(
    manifest: DemoManifest, state_path: Path | None = None, *,
    clusters: frozenset[str] = frozenset(),
) -> InventoryScope:
    """Freeze every name before a destroy can empty the state and rotate its backup."""

    gcp = _gcp_section(manifest)
    named = [*sealed_names(gcp), *lane_resources(gcp), *_control_names(manifest)]
    if state_path is not None:
        for path in (state_path, state_path.with_name(f"{state_path.name}.backup")):
            named.extend(named_from_state(path, run_id=manifest.run_id, project=gcp.project_id,
                                          region=gcp.region, zone=gcp.zone))
    members = tuple(dict.fromkeys(
        f"serviceAccount:{email}" for email in (
            gcp.runner_service_account, gcp.spark_service_account, gcp.app_service_account,
            gcp.storage_credential_service_account)))
    clusters = clusters | {seal.cluster for seal in gcp.clusters.values()}
    return InventoryScope(run_id=manifest.run_id, region=gcp.region, copies=copy_names(manifest),
                          named=tuple(dict.fromkeys(named)), members=members, clusters=clusters,
                          project=gcp.project_id, zone=gcp.zone,
                          owner_label=label_value(manifest.owner),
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
    if item.kind == "vm":
        if item.region is None:
            raise ValueError(f"no zone for VM {item.name}")
        return api.get_compute_instance(item.region, item.name)
    if item.kind == "topic":
        return api.get_topic(item.name)
    if item.kind == "subscription":
        return api.get_subscription(item.name)
    if item.kind == "secret":
        if not re.fullmatch(r"[A-Za-z0-9_-]{1,255}", item.name):
            raise ValueError("expected a Secret Manager ID, not a path")
        return api.get_secret(item.name)  # metadata only, never a version or its payload
    if item.kind == "stream":
        return api.get_stream(where, item.name)
    if item.kind == "connection_profile":
        return api.get_connection_profile(where, item.name)
    raise ValueError(f"no reader for a {item.kind}")


def read_named(api: GcpClient, item: NamedResource, scope: InventoryScope) -> dict[str, Any] | None:
    """An exact-name match is a survivor even without labels; do not claim a conflicting one."""

    live = _read_named(api, item, scope.region)
    if live is not None:
        name = live.get("name") if isinstance(live, Mapping) else None
        if item.kind == "service_account" and isinstance(live, Mapping):
            name = live.get("email", name)
        if not isinstance(name, str) or _short(name) != item.name:
            raise GcpError(f"unexpected {item.kind} identity", code="INVALID_IDENTITY")
        if "/" in name:
            path = _project_path(api, resource_path(name))
            if item.region and f"/{item.region}/" not in path:
                raise GcpError(f"unexpected {item.kind} location", code="INVALID_IDENTITY")
        _check_ownership(_live_labels(live), scope, item.name, item.kind)
    return live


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


def active_batches(
    api: GcpClient, scope: InventoryScope, *, include_ended: bool = False,
) -> list[Standing]:
    """A bout must leave no active batch; uninstall must also remove the ended records.

    A missing or unfamiliar state is not evidence that billing stopped.
    """

    found = []
    for item in api.list_batches(scope.region, filter=f"labels.{RUN_LABEL} = {scope.run_id}"):
        state = item.get("state")
        if not isinstance(state, str) or (state not in BATCH_ENDED_STATES
                                         and state not in ("PENDING", "RUNNING", "CANCELLING")):
            raise GcpError("unverified Spark batch state", code="UNKNOWN_BATCH_STATE")
        path = item.get("name")
        if (not isinstance(path, str) or not _short(path)
                or _project_path(api, path) != f"locations/{scope.region}/batches/{_short(path)}"
                or _live_labels(item).get(RUN_LABEL, scope.run_id) != scope.run_id):
            raise GcpError("unverified Spark batch identity", code="INVALID_IDENTITY")
        ended = state in BATCH_ENDED_STATES
        if include_ended or not ended:
            found.append(Standing(_short(path), "dataproc.googleapis.com/Batch",
                                  "batch record" if ended else "running batch", path))
    return found


def run_label_filter(run_id: str) -> str:
    """Compute's list filter for one run's labeled resources. Compute's list calls take AIP-160
    filters, where a label is a nested field: ``labels.anti-demo-run-id="<run>"``."""

    return f'labels.{RUN_LABEL}="{run_id}"'


def run_global_addresses(
    api: GcpClient, run_id: str, *, teardown: bool = False,
) -> list[dict[str, Any]]:
    """The run's Terraform-made global addresses, by Compute's own list: today the one
    infra/gcp/network.tf makes, the Private Services Access reserved range.

    Cloud Asset's search refuses the type, and the manifest seals the range's CIDR, not its
    name, so this list is how the lease and the presence check find it. Each address carries
    the run's label and ``managed-by = terraform``, checked here as well as by the filter. A
    refused list raises its `GcpError`; the caller decides what that means. For teardown
    even a missing manager cannot clear a run-labeled address; a conflict is unverified.
    """

    found = []
    for item in api.list_global_addresses(filter=run_label_filter(run_id)):
        labels = _live_labels(item) if teardown else _labels(item)
        if labels.get(RUN_LABEL) != run_id:
            continue
        if teardown and (not item.get("name")
                         or labels.get(MANAGED_BY_LABEL, MANAGED_BY) != MANAGED_BY):
            raise GcpError("unverified global address", code="OWNERSHIP_CONFLICT")
        if teardown or labels.get(MANAGED_BY_LABEL) == MANAGED_BY:
            found.append(item)
    return found


def iam_bindings(api: GcpClient, scope: InventoryScope) -> list[Standing]:
    """A failed or malformed policy lookup isn't an empty project policy."""

    policy = api.project_iam_policy()
    invalid = GcpError("invalid project IAM policy", code="INVALID_POLICY")
    if (not isinstance(policy, Mapping) or "error" in policy
            or not isinstance(policy.get("bindings", []), list)):
        raise invalid
    found = []
    for binding in policy.get("bindings", []):
        if (not isinstance(binding, Mapping) or not isinstance(binding.get("role"), str)
                or not isinstance(binding.get("members"), list)):
            raise invalid
        for member in binding["members"]:
            if not isinstance(member, str):
                raise invalid
            if member in scope.members:
                name = f"{binding['role']} for {member}"
                found.append(Standing(name, "iam binding", "iam binding"))
    return found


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
            # Presence distinguishes a direct bucket read from an indexed one.
            kind = _ASSET_FOR_KIND.get(item.type, item.type) if scope.confirm_assets else item.type
            found.setdefault((kind, item.name), item)

    indexed = classify(api.search_resources(query=f'labels:"{scope.run_id}"',
                                             asset_types=ASSET_TYPES), scope)
    if scope.confirm_assets:
        listed = classify(api.list_clusters(scope.region), scope)
        add(listed)
        direct = {f"//alloydb.googleapis.com/{item.full_name}" for item in listed}
        for item in indexed:
            if item.full_name not in direct:
                confirmed = confirm_asset(api, scope, item)
                if confirmed is not None:
                    add([confirmed])
                direct.add(item.full_name)
    else:
        add(_presence_assets(api, scope, indexed))
    if scope.members:
        add(Standing(item["name"], "global_address", "run label")
            for item in run_global_addresses(api, scope.run_id, teardown=True))
    if scope.lanes:
        add(active_batches(api, scope))
    for item in scope.lookups:
        if read_named(api, item, scope) is None:
            continue
        add([Standing(item.name, item.kind, "resource name")])
        if scope.peering and item.kind == "network" and api.service_connections(item.name):
            add([Standing(f"{item.name} peering", "service_connection", "resource name")])
    if scope.members:
        add(iam_bindings(api, scope))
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

#: What the inventory reports each kind of resident as. A cluster counts only in AlloyDB's
#: own list. A resource sealed by name counts only by that name's direct read.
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
    clusters = frozenset(item.name for item in sealed_residents(manifest)
                         if item.kind == "cluster")
    return InventoryScope(run_id=manifest.run_id, region=gcp.region, copies=copy_names(manifest),
                          project=gcp.project_id, clusters=clusters,
                          named=sealed_names(gcp), peering=False, confirm_assets=False)


def _presence_assets(
    api: GcpClient, scope: InventoryScope, indexed: list[Standing],
) -> Iterable[Standing]:
    """Use the service's snapshot for clusters, never a union with the lagging index."""

    if getattr(api, "project", scope.project) != scope.project:
        raise GcpError("unexpected AlloyDB project", code="INVALID_IDENTITY")
    discovered = {item.name for item in indexed if item.type == CLUSTER_TYPE}
    home = f"projects/{scope.project}/"

    def canonical(path: str) -> str:
        # The index and AlloyDB can use different aliases for the same project.
        return path if path.startswith(home) else home + _project_path(api, path)

    def regional() -> list[Standing]:
        rows = api.list_clusters(scope.region)
        invalid = GcpError("unverified regional AlloyDB list", code="INVALID_IDENTITY")
        if not isinstance(rows, list):
            raise invalid
        live = []
        for row in rows:
            path = row.get("name") if isinstance(row, Mapping) else None
            if (not isinstance(path, str) or not path.startswith("projects/")
                    or not _local_cluster(path, scope)
                    or not re.fullmatch(r"[a-z][a-z0-9-]{0,62}", _short(path))):
                raise invalid
            path = canonical(path)
            name = _short(path)
            labels = _live_labels(row)
            if name in scope.clusters:
                _check_ownership(labels, scope, name, CLUSTER_TYPE)
                if RUN_LABEL in labels:
                    discovered.add(name)
                reason = "run label" if RUN_LABEL in labels else "cluster name"
                live.append(Standing(name, CLUSTER_TYPE, reason, path))
        return live

    live = regional()
    # Keep one shared confirmation for label discovery misses in a nonempty list.
    # Neither a stale positive nor an empty regional list needs an extra poll.
    if live and scope.clusters - discovered:
        live = regional()
    yield from live
    parents = {item.name for item in live}
    service = "//alloydb.googleapis.com/"
    for item in indexed:
        if item.type == CLUSTER_TYPE:
            continue
        if item.type == INSTANCE_TYPE:
            parent, _, instance = resource_path(item.full_name).rpartition("/instances/")
            if (not item.full_name.startswith(service) or instance != item.name
                    or _short(parent) not in parents or not _local_cluster(parent, scope)):
                continue
            path = f"{service}{canonical(parent)}/instances/{instance}"
            item = Standing(item.name, item.type, item.reason, path)
        yield item


def absent_residents(api: GcpClient, manifest: DemoManifest) -> list[SealedResident]:
    """The sealed residents (`sealed_residents`) the project no longer holds, in their order.
    Read-only.

    One inventory pass over `presence_scope`: Cloud Asset's search by the run's label, AlloyDB's
    own cluster list and a read of each resident sealed by name. The search index lags a create by
    minutes, so a labeled resident it doesn't list is read directly before it is called absent: a
    cluster by AlloyDB's own list (even without labels), a primary by `get_instance`,
    a runner by `get_compute_instance`, a topic by `get_topic`. A cluster that is gone took its
    primary with it, so that primary isn't asked for.

    A read that fails raises (a `GcpError`, or the token source's own error), so the caller reports
    the installation unverified rather than a resident absent on the strength of a failed read.
    """

    gcp = _gcp_section(manifest)
    scope = presence_scope(manifest)
    found = {(item.type, item.name): item for item in inventory(api, scope)}
    absent: list[SealedResident] = []
    for resident in sealed_residents(manifest):
        hit = found.get((_FOUND_AS[resident.kind], resident.name))
        if resident.kind == "instance":
            parent = found.get((CLUSTER_TYPE, resident.cluster))
            if parent is None:
                absent.append(resident)
                continue
            path = f"{parent.full_name}/instances/{resident.name}"
            if hit and hit.full_name == f"//alloydb.googleapis.com/{path}":
                continue
            live = api.get_instance(gcp.region, parent.name, resident.name)
            if live is not None:
                name = live.get("name") if isinstance(live, Mapping) else None
                if (not isinstance(name, str)
                        or (name not in (resident.name, path)
                            and _project_path(api, name) != _project_path(api, path))):
                    raise GcpError("unverified AlloyDB primary", code="INVALID_IDENTITY")
                _check_ownership(_live_labels(live), scope, resident.name, INSTANCE_TYPE)
                continue
        elif hit:
            continue
        elif resident.kind in ("vm", "topic"):
            zone = gcp.zone if resident.kind == "vm" else None
            item = NamedResource(resident.kind, resident.name, zone)
            if read_named(api, item, scope) is not None:
                continue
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
    "confirm_asset",
    "copy_instance_name",
    "copy_names",
    "iam_bindings",
    "inventory",
    "named_from_state",
    "presence_scope",
    "read_named",
    "round6_names",
    "run_global_addresses",
    "run_label_filter",
    "scope_of",
    "sealed_names",
    "sealed_residents",
]
