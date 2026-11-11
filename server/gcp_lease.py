"""Keep a GCP installation's lease moving while people use it: the GCP half of server/lease.py.

The rules are `server/lease.py`'s, and its `LeaseKeeper` runs this (`gcp_lease_keeper`), paced so a
pass that left clusters to a bout comes back at the next check rather than at the next request.
Only discovery, the label's encoding and the label-writing calls are Google's:

* **Only what Terraform made, and of AlloyDB the clusters alone.** A resource is a lease target
  when it carries this run's ``anti-demo-run-id`` and ``managed-by = terraform``, and takes a label
  update: the AlloyDB clusters, the Round 5 VMs, both addresses, the bucket, the secrets, the
  topics and subscriptions. Not the clusters' primaries: an instance's label update is an operation
  of about two minutes that holds the instance (FINDINGS 61), and an instance can't outlive its
  cluster, so the cluster's lease covers it. A Round 2 or Round 3 copy (``adsc-<run>-alloydb``,
  ``adrc-<run>-alloydb`` and their primaries) carries its adapter's own expiry and ``managed-by``
  (``lakebase-anti-demo-round-2`` or ``-3``) and is left as it is, as on AWS and Azure, by that
  label and by its name; so is anything whose labels don't prove the run's.
* **AlloyDB is left alone while a bout holds the ring.** A cluster's label update takes about 14 s,
  and a bout's own operation on that cluster's instance (Round 5's pool switch) or its backups
  (Rounds 2 and 3 restore from it) would wait behind it, on the competitor's clock. So the renewal
  asks `hold` before each cluster's write and leaves a held cluster for the next check, neither
  renewed nor failed. Nothing else it writes starts an AlloyDB operation, so the rest still moves.
* **The value is seconds since the epoch** (`gcp_manifest.lease_label_value`, design decision 13):
  a label value cannot hold RFC 3339's colons. An RFC 3339 value is still read, through the shared
  `parse_lease`, so a label someone wrote by hand in the other editions' form reads as a lease.
* **One update per resource, keeping its other labels.** Each API replaces the whole label map
  except Storage's, so the resource is read first and the lease's keys merged in: ``expires-at``,
  and the project's date label when the installation names one (`GcpLeaseScope.lease_date_label`),
  holding the lease's date as ``YYYY-MM-DD``.
* **Never backwards.** ``expires-at`` moves only to a later value, judged on the resource's own
  fresh read, never on Cloud Asset's search index, which can lag a write by minutes. The date label
  is written only when the new date is later than the one the resource carries, so a date someone
  moved further out by hand stays where they put it.
* **Discovery is Cloud Asset Inventory's search,** one call for the project, **and Compute's own
  list of the run's global addresses** (`gcp_inventory.run_global_addresses`): the search refuses
  that type, and the PSA reserved range is one. A read that fails is reported in `unreadable`,
  never passed off as a project with nothing in it, and the other read's targets still move.
"""

from __future__ import annotations

import logging
from collections.abc import Callable, Mapping
from dataclasses import dataclass, field
from datetime import UTC, date, datetime, timedelta
from typing import Any

from .gcp_api import GcpClient, GcpError, resource_path
from .gcp_inventory import (
    CLUSTER_TYPE,
    GLOBAL_ADDRESS_TYPE,
    RUN_LABEL,
    copy_instance_name,
    copy_names,
    run_global_addresses,
)
from .gcp_manifest import lease_from_label, lease_label_value
from .lease import (
    LEASE_TAG,
    MANAGED_BY_TAG,
    TERRAFORM_MANAGED,
    LeaseInventory,
    LeaseKeeper,
    LeaseRenewal,
    LeaseTarget,
    parse_lease,
)
from .manifest import DemoManifest

LOGGER = logging.getLogger(__name__)

#: Everything the lease moves on. Of AlloyDB, the clusters alone. Replacing an instance's labels
#: is an `update` operation of about 2 min 10 s, during which the instance reads `reconciling` and
#: any other update of it queues behind (Round 5's pool switch at the bell among them); a cluster's
#: takes about 14 s (FINDINGS 61). An instance can't outlive its cluster, so the cluster's lease
#: covers its primary. AlloyDB backups ride on their cluster and go with it, so they are
#: inventory's (ALL GONE) and not the lease's.
_ALLOYDB_CLUSTER_TYPE = CLUSTER_TYPE
# Not compute.googleapis.com/GlobalAddress: Cloud Asset's search refuses it (INVALID_ARGUMENT, the
# live App 2026-11-10) and would fail every renewal. The PSA reserved range is found by Compute's
# own list instead, filed under `GLOBAL_ADDRESS_TYPE`, and relabeled by `set_global_address_labels`.
_COMPUTE_TYPES = frozenset({"compute.googleapis.com/Instance", "compute.googleapis.com/Address"})
_BUCKET_TYPE = "storage.googleapis.com/Bucket"
_SECRET_TYPE = "secretmanager.googleapis.com/Secret"
_PUBSUB_TYPES = frozenset({"pubsub.googleapis.com/Topic", "pubsub.googleapis.com/Subscription"})
LEASE_ASSET_TYPES: tuple[str, ...] = tuple(sorted(
    {_ALLOYDB_CLUSTER_TYPE} | _COMPUTE_TYPES | {_BUCKET_TYPE, _SECRET_TYPE} | _PUBSUB_TYPES))


@dataclass(frozen=True)
class GcpLeaseScope:
    project: str
    region: str
    zone: str
    run_id: str
    #: The label that carries the lease's date (YYYY-MM-DD) for the project's policy, if any.
    lease_date_label: str | None = None


@dataclass(frozen=True)
class GcpLeaseInventory(LeaseInventory):
    #: Each target's asset type, by its full resource name: the writer is chosen by it.
    asset_types: Mapping[str, str] = field(default_factory=dict)
    #: Each target's current date label, by full resource name, where it carries one.
    date_labels: Mapping[str, str] = field(default_factory=dict)


@dataclass(frozen=True)
class GcpLeaseRenewal(LeaseRenewal):
    #: AlloyDB clusters that were due but left as they were because a bout held the ring: neither
    #: renewed nor failed, and still in `earliest` with their old lease.
    held: int = 0

    def summary(self) -> str:
        said = super().summary()
        if not self.held:
            return said
        clusters = "cluster" if self.held == 1 else "clusters"
        return (f"{said}; {self.held} AlloyDB {clusters} left for the next check: "
                "a bout holds the ring")


def format_gcp_lease(moment: datetime) -> str:
    """The lease as the GCP edition writes it: seconds since the epoch."""

    return lease_label_value(moment.astimezone(UTC))


def parse_gcp_lease(value: object) -> datetime | None:
    """The lease in either form a label may hold: epoch seconds (ours), or RFC 3339 (the other
    editions' form, read through the shared parser)."""

    if not isinstance(value, str):
        return None
    try:
        return lease_from_label(value)
    except ValueError:
        return parse_lease(value)


def _date_label_behind(current: str | None, target: date) -> bool:
    """Whether the date label should move to `target`: it's missing, or a date before it. A value
    that isn't a date is someone's own and is left exactly as it is, never pulled back."""

    if current is None:
        return True
    try:
        return datetime.strptime(current.strip()[:10], "%Y-%m-%d").date() < target
    except ValueError:
        return False


def _labels(resource: Mapping[str, Any]) -> dict[str, str]:
    labels = resource.get("labels")
    return ({str(key): str(value) for key, value in labels.items()}
            if isinstance(labels, Mapping) else {})


def _is_copy(full_name: str, copies: frozenset[str]) -> bool:
    """Whether the resource is a Round 2 or Round 3 copy, or a copy's primary, by its name."""

    short = full_name.rstrip("/").rsplit("/", 1)[-1]
    return short in copies or short in {copy_instance_name(copy) for copy in copies}


def discover_gcp_lease_targets(api: GcpClient, scope: GcpLeaseScope) -> GcpLeaseInventory:
    """Every Terraform-made, label-bearing resource of this installation, with its lease. Reads
    only: one Cloud Asset search, then Compute's own list of the run's global addresses, which
    the search refuses. Either read that fails is named in `unreadable`; the other's targets are
    still returned."""

    targets: list[LeaseTarget] = []
    asset_types: dict[str, str] = {}
    date_labels: dict[str, str] = {}
    unreadable: list[str] = []

    def add(full_name: str, asset_type: str, labels: Mapping[str, str]) -> None:
        targets.append(LeaseTarget(asset_type, full_name, parse_gcp_lease(labels.get(LEASE_TAG))))
        asset_types[full_name] = asset_type
        if scope.lease_date_label and scope.lease_date_label in labels:
            date_labels[full_name] = labels[scope.lease_date_label]

    try:
        results = api.search_resources(query=f'labels:"{scope.run_id}"',
                                       asset_types=LEASE_ASSET_TYPES)
    except GcpError as error:
        results = []
        unreadable.append(f"cloud asset: {error.code or error.status or 'error'}")
    copies = copy_names(scope.run_id)
    for resource in results:
        labels = _labels(resource)
        if labels.get(RUN_LABEL) != scope.run_id or labels.get(MANAGED_BY_TAG) != TERRAFORM_MANAGED:
            continue
        full_name = str(resource.get("name") or "")
        asset_type = str(resource.get("assetType") or "")
        if not full_name or asset_type not in LEASE_ASSET_TYPES or _is_copy(full_name, copies):
            continue
        add(full_name, asset_type, labels)
    try:
        addresses = run_global_addresses(api, scope.run_id)
    except GcpError as error:
        addresses = []
        unreadable.append(f"compute global addresses: {error.code or error.status or 'error'}")
    for address in addresses:
        if address.get("name"):
            # Filed under its Cloud Asset full name, which `get_resource` reads it back by.
            add(f"//compute.googleapis.com/{api.project_path}/global/addresses/{address['name']}",
                GLOBAL_ADDRESS_TYPE, _labels(address))
    return GcpLeaseInventory(tuple(targets), tuple(unreadable), asset_types=asset_types,
                             date_labels=date_labels)


def _write_labels(api: GcpClient, asset_type: str, full_name: str, current: Mapping[str, Any],
                  lease_labels: Mapping[str, str]) -> None:
    """One label update, by the resource's API. `current` is the resource's fresh read."""

    path = resource_path(full_name)
    merged = {**_labels(current), **lease_labels}
    if asset_type == _ALLOYDB_CLUSTER_TYPE:
        api.patch_alloydb_labels(path, merged)
    elif asset_type in _COMPUTE_TYPES:
        api.set_compute_labels(path, merged, fingerprint=str(current.get("labelFingerprint") or ""))
    elif asset_type == GLOBAL_ADDRESS_TYPE:
        api.set_global_address_labels(path.rsplit("/", 1)[-1], merged,
                                      fingerprint=str(current.get("labelFingerprint") or ""))
    elif asset_type == _BUCKET_TYPE:
        api.patch_bucket_labels(path, lease_labels)
    elif asset_type == _SECRET_TYPE:
        api.patch_secret_labels(path, merged)
    elif asset_type in _PUBSUB_TYPES:
        api.patch_pubsub_labels(path, merged)
    else:
        raise ValueError(f"no label update for {asset_type}")


def _asking(hold: Callable[[], bool] | None) -> Callable[[], bool]:
    """`hold` as one renewal asks it. A `hold` that raises counts as not held, since an observer may
    never break the renewal, and is logged at WARNING the first time it raises in the pass."""

    if hold is None:
        return lambda: False
    warned = False

    def held() -> bool:
        nonlocal warned
        try:
            return bool(hold())
        except Exception:  # noqa: BLE001 - an observer may never break the renewal
            if not warned:
                warned = True
                LOGGER.warning("LEASE could not tell whether a bout holds the ring; the AlloyDB "
                               "clusters' lease moves as though none does", exc_info=True)
            return False

    return held


def renew_gcp_lease(
    api: GcpClient,
    scope: GcpLeaseScope,
    target: datetime,
    *,
    minimum_gain: timedelta = timedelta(0),
    inventory: GcpLeaseInventory | None = None,
    hold: Callable[[], bool] | None = None,
) -> GcpLeaseRenewal:
    """Move the lease on every Terraform-made resource to `target`, never back.

    A resource is relabeled only when `target` is at least `minimum_gain` past its current lease,
    or it carries no lease this can read; the current lease is the resource's own fresh read, so a
    search index that lags a renewal never causes a second one. Never raises for a single
    resource: each refusal is collected, so one resource Google will not label can't keep the rest
    on the old lease.

    `hold` is asked immediately before each AlloyDB cluster's write, once its fresh read has shown
    it due. While it answers true the cluster is left as it is, counted in `held` and neither
    renewed nor failed, and its current lease stays in `earliest`, so the keeper comes back for it.
    """

    target = target.astimezone(UTC).replace(microsecond=0)
    inventory = (inventory if inventory is not None
                 else discover_gcp_lease_targets(api, scope))
    gain = max(minimum_gain, timedelta(seconds=1))
    value = format_gcp_lease(target)
    lagging = [item for item in inventory.targets
               if item.lease is None or target - item.lease >= gain]
    ring_held = _asking(hold)
    renewed = 0
    vanished = 0
    held = 0
    failed: list[str] = []
    after: list[datetime | None] = [item.lease for item in inventory.targets
                                    if item not in lagging]
    for item in lagging:
        asset_type = inventory.asset_types.get(item.identifier, item.service)
        try:
            current = api.get_resource(item.identifier)
            if current is None:
                vanished += 1
                continue
            labels = _labels(current)
            fresh = parse_gcp_lease(labels.get(LEASE_TAG))
            if fresh is not None and target - fresh < gain:
                after.append(fresh)  # the search index lagged a renewal already made
                continue
            lease_labels = {LEASE_TAG: value}
            if scope.lease_date_label and _date_label_behind(
                    labels.get(scope.lease_date_label, inventory.date_labels.get(item.identifier)),
                    target.date()):
                lease_labels[scope.lease_date_label] = target.date().isoformat()
            if asset_type == _ALLOYDB_CLUSTER_TYPE and ring_held():
                held += 1
                after.append(fresh)  # its lease as it stands, so the keeper comes back for it
                continue
            _write_labels(api, asset_type, item.identifier, current, lease_labels)
        except GcpError as error:
            if error.status == 404:
                vanished += 1
                continue
            failed.append(f"{asset_type} {error.code or error.status or type(error).__name__}")
            after.append(item.lease)
            continue
        except ValueError as error:
            failed.append(f"{asset_type} {type(error).__name__}")
            after.append(item.lease)
            continue
        renewed += 1
        after.append(target)
    earliest = (None if not after or any(lease is None for lease in after)
                else min(lease for lease in after if lease is not None))
    return GcpLeaseRenewal(target=target, resources=len(inventory.targets), renewed=renewed,
                           vanished=vanished, failed=tuple(failed),
                           unreadable=inventory.unreadable, earliest=earliest, held=held)


class _GcpLeaseKeeper(LeaseKeeper):
    """`server/lease.py`'s keeper, coming back for held clusters at its next check.

    A pass that left due clusters to a bout is complete, and its `earliest` is their old lease, so
    the shared keeper would be due again at once: every request a person makes while the bout runs
    (an open board polls every few seconds) would wake it into another whole pass, a Cloud Asset
    search and a fresh read of every lagging resource each time. So the pass after a held one waits
    for the next check (`interval_seconds`), under the rule a failed renewal's retry keeps: a
    request meanwhile does not bring it forward.
    """

    async def tick(self) -> LeaseRenewal | None:
        started = self._clock()
        renewal = await super().tick()
        if not isinstance(renewal, GcpLeaseRenewal) or not renewal.held:
            return renewal
        resume = started + timedelta(seconds=self._interval)
        self._retry_after = max(resume, self._retry_after or resume)
        if renewal.complete and not renewal.renewed:
            # The shared keeper calls a pass that moved nothing "all resources already current",
            # and the held clusters are not.
            self._detail = f"Kept alive while in use: {renewal.summary()}."
            LOGGER.info("LEASE %s", renewal.summary())
        return renewal


def gcp_lease_keeper(
    manifest: DemoManifest,
    scope: GcpLeaseScope,
    api_factory: Callable[[], GcpClient],
    *,
    hold: Callable[[], bool] | None = None,
    **keeper_options: Any,
) -> LeaseKeeper:
    """`server/lease.py`'s keeper, renewing through Google's APIs instead of boto3, and leaving the
    AlloyDB clusters as they are while `hold` says a bout holds the ring (`renew_gcp_lease`)."""

    def renew(api: GcpClient, _manifest: DemoManifest, target: datetime,
              **options: Any) -> LeaseRenewal:
        return renew_gcp_lease(api, scope, target, hold=hold, **options)

    return _GcpLeaseKeeper(manifest, lambda _manifest: api_factory(), renew=renew,
                           **keeper_options)


__all__ = [
    "LEASE_ASSET_TYPES",
    "GcpLeaseInventory",
    "GcpLeaseRenewal",
    "GcpLeaseScope",
    "discover_gcp_lease_targets",
    "format_gcp_lease",
    "gcp_lease_keeper",
    "parse_gcp_lease",
    "renew_gcp_lease",
]
