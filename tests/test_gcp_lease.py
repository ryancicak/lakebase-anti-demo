"""server/gcp_lease.py against a scripted Google API: only Terraform-made resources of this run
move, never backwards, as epoch seconds, through each API's own label update, with the project's
date label beside `expires-at` when the installation names one. Of AlloyDB only the clusters move,
and not while a bout holds the ring."""

from __future__ import annotations

import logging
import re
from datetime import UTC, datetime, timedelta
from pathlib import Path
from typing import Any

from test_gcp_api import client, error, ok, operation

from server.gcp_api import COMPUTE, Response
from server.gcp_lease import (
    LEASE_ASSET_TYPES,
    GcpLeaseInventory,
    GcpLeaseScope,
    discover_gcp_lease_targets,
    format_gcp_lease,
    gcp_lease_keeper,
    parse_gcp_lease,
    renew_gcp_lease,
)
from server.lease import LEASE_CHECK_SECONDS, LeaseRenewal, LeaseTarget, format_lease

PROJECT = "example-project"
RUN = "gcp-20260101-0000-0000"
NOW = datetime(2026, 11, 10, 7, 0, tzinfo=UTC)
OURS = {"anti-demo-run-id": RUN, "managed-by": "terraform"}
SCOPE = GcpLeaseScope(PROJECT, "us-west1", "us-west1-b", RUN)
DATED = GcpLeaseScope(PROJECT, "us-west1", "us-west1-b", RUN, lease_date_label="removeafter")
CLUSTER = "alloydb.googleapis.com/Cluster"
INSTANCE = "alloydb.googleapis.com/Instance"
BUCKET = "//storage.googleapis.com/example-anti-demo-bucket"
INFRA = Path(__file__).resolve().parents[1] / "infra" / "gcp"
#: Rounds 2 and 3's copies: the shared deterministic ids the adapters restore into.
R2_COPY = f"adsc-{RUN}-alloydb"
R3_COPY = f"adrc-{RUN}-alloydb"
#: The PSA reserved range: infra/gcp/network.tf's one global address, which Cloud Asset's search
#: refuses to list, so the lease asks Compute for the run's global addresses by this filter.
PSA = "anti-demo-test-psa"
ADDRESS_LIST = f"/global/addresses?filter=labels.anti-demo-run-id%3D%22{RUN}%22"
GLOBAL_ADDRESS = "compute.googleapis.com/GlobalAddress"


def full(service: str, path: str) -> str:
    return f"//{service}.googleapis.com/projects/{PROJECT}/{path}"


def asset(name: str, asset_type: str, **labels: str) -> dict[str, Any]:
    return {"name": name, "assetType": asset_type, "labels": labels}


def global_address(name: str, **labels: str) -> dict[str, Any]:
    return {"name": name, "purpose": "VPC_PEERING", "labels": labels,
            "labelFingerprint": f"fp-{name}"}


def addresses(*items: dict[str, Any]) -> tuple[str, str, Response]:
    """Compute's answer to the lease's list of the run's global addresses."""

    return ("GET", ADDRESS_LIST, ok({"items": list(items)}))


def test_the_lease_reads_as_epoch_seconds_or_rfc_3339_and_writes_as_epoch_seconds() -> None:
    moment = datetime(2027, 1, 15, 8, 0, tzinfo=UTC)
    assert parse_gcp_lease("1800000000") == moment
    assert format_gcp_lease(moment) == "1800000000"
    # The other editions' form still reads, so a hand-written label is a lease, not "unknown".
    assert parse_gcp_lease("2026-10-20T00:00:00Z") == datetime(2026, 10, 20, tzinfo=UTC)
    assert parse_gcp_lease("someday") is None and parse_gcp_lease(None) is None


def test_only_this_runs_terraform_made_label_bearing_resources_are_lease_targets() -> None:
    api, transport, _ = client([("GET", ":searchAllResources", ok({"results": [
        asset(full("alloydb", "locations/us-west1/clusters/r2"), CLUSTER, **OURS,
              **{"expires-at": "1800000000"}),
        # Round 2's copy and its primary, wearing the source's labels until the adapter's own show:
        # excluded by their deterministic names (and the primary, as every instance is, by type).
        asset(full("alloydb", f"locations/us-west1/clusters/{R2_COPY}"), CLUSTER, **OURS),
        asset(full("alloydb", f"locations/us-west1/clusters/{R2_COPY}/instances/{R2_COPY}-primary"),
              INSTANCE, **OURS),
        # Round 3's copy with the adapter's own labels: excluded by managed-by as well.
        asset(full("alloydb", f"locations/us-west1/clusters/{R3_COPY}"), CLUSTER,
              **{"anti-demo-run-id": RUN, "managed-by": "lakebase-anti-demo-round-3",
                 "safe-change-provider": "alloydb", "safe-change-source-id": "r3-src",
                 "expires-at": "1800000000"}),
        # A backup rides on its cluster: inventory's, not the lease's.
        asset(full("alloydb", "locations/us-west1/backups/b1"), "alloydb.googleapis.com/Backup",
              **OURS),
        asset(full("secretmanager", "secrets/pw"), "secretmanager.googleapis.com/Secret", **OURS,
              removeafter="2026-11-12"),
        asset(BUCKET, "storage.googleapis.com/Bucket",
              **{"anti-demo-run-id": "gcp-other-run", "managed-by": "terraform"}),
        asset(full("compute", "zones/us-west1-b/instances/vm"), "compute.googleapis.com/Instance",
              **{"anti-demo-run-id": RUN, "managed-by": "lakebase-anti-demo-round-5"}),
    ]})), addresses()])
    inventory = discover_gcp_lease_targets(api, DATED)
    assert [target.identifier.rsplit("/", 1)[-1] for target in inventory.targets] == ["r2", "pw"]
    assert inventory.targets[0].lease == datetime(2027, 1, 15, 8, 0, tzinfo=UTC)
    assert inventory.targets[1].lease is None and inventory.earliest is None
    assert inventory.date_labels == {full("secretmanager", "secrets/pw"): "2026-11-12"}
    assert inventory.asset_types[full("secretmanager", "secrets/pw")] == (
        "secretmanager.googleapis.com/Secret")
    search = transport.calls[0][1]
    assert all(f"assetTypes={kind.replace('/', '%2F')}" in search for kind in LEASE_ASSET_TYPES)
    assert "Backup" not in search
    # The type Cloud Asset refuses (INVALID_ARGUMENT, the live App 2026-11-10) is never asked for.
    assert "GlobalAddress" not in search and GLOBAL_ADDRESS not in LEASE_ASSET_TYPES


def test_a_search_that_fails_is_reported_not_passed_off_as_empty() -> None:
    api, _, _ = client([("GET", ":searchAllResources",
                         error(403, "PERMISSION_DENIED", "cloudasset.assets.searchAllResources")),
                        addresses()])
    inventory = discover_gcp_lease_targets(api, SCOPE)
    assert inventory.targets == () and inventory.unreadable == ("cloud asset: PERMISSION_DENIED",)


def test_an_alloydb_instance_is_never_a_lease_target_and_its_cluster_still_is() -> None:
    # Relabeling an instance is a two-minute operation that holds it (the live Round 5 primary,
    # 2026-11-10, FINDINGS 61); its cluster's lease covers it. So the search never asks for the
    # type, and an instance it returned anyway, with the run's labels and a lease to move, is not a
    # target.
    cluster = full("alloydb", "locations/us-west1/clusters/r5")
    api, transport, _ = client([("GET", ":searchAllResources", ok({"results": [
        asset(cluster, CLUSTER, **OURS, **{"expires-at": "1800000000"}),
        asset(f"{cluster}/instances/r5-primary", INSTANCE, **OURS, **{"expires-at": "1700000000"}),
    ]})), addresses()])
    inventory = discover_gcp_lease_targets(api, SCOPE)
    assert [target.identifier for target in inventory.targets] == [cluster]
    assert inventory.asset_types == {cluster: CLUSTER}
    assert INSTANCE not in LEASE_ASSET_TYPES and CLUSTER in LEASE_ASSET_TYPES
    assert "alloydb.googleapis.com%2FInstance" not in transport.calls[0][1]


def test_an_instance_handed_to_the_renewal_is_refused_never_relabeled() -> None:
    # An inventory from elsewhere that still names a primary: the writer has no update for the type.
    primary = full("alloydb", "locations/us-west1/clusters/r5/instances/r5-primary")
    api, transport, _ = client([("GET", "/instances/r5-primary", ok({"labels": dict(OURS)}))])
    inventory = GcpLeaseInventory((LeaseTarget(INSTANCE, primary, None),),
                                  asset_types={primary: INSTANCE})
    renewal = renew_gcp_lease(api, SCOPE, NOW + timedelta(hours=72), inventory=inventory)
    assert (renewal.renewed, renewal.failed) == (0, (f"{INSTANCE} ValueError",))
    assert [method for method, _, _ in transport.calls] == ["GET"]


def test_renewal_moves_every_kind_through_its_own_api_keeping_its_other_labels() -> None:
    target = NOW + timedelta(hours=72)
    value, old = format_gcp_lease(target), format_gcp_lease(NOW)
    cluster = full("alloydb", "locations/us-west1/clusters/r2")
    vm = full("compute", "zones/us-west1-b/instances/vm-0")
    secret = full("secretmanager", "secrets/pw")
    topic = full("pubsub", "topics/control-0")
    subscription = full("pubsub", "subscriptions/control-0")
    address = full("compute", "regions/us-west1/addresses/nat")
    api, transport, _ = client([
        ("GET", ":searchAllResources", ok({"results": [
            asset(cluster, CLUSTER, **OURS, **{"expires-at": old}),
            asset(vm, "compute.googleapis.com/Instance", **OURS, **{"expires-at": old}),
            asset(BUCKET, "storage.googleapis.com/Bucket", **OURS, **{"expires-at": old}),
            asset(secret, "secretmanager.googleapis.com/Secret", **OURS),
            asset(topic, "pubsub.googleapis.com/Topic", **OURS, **{"expires-at": old}),
            asset(subscription, "pubsub.googleapis.com/Subscription", **OURS,
                  **{"expires-at": old}),
            asset(address, "compute.googleapis.com/Address", **OURS, **{"expires-at": old}),
        ]})),
        # The PSA reserved range, which the search refuses, from Compute's own list.
        addresses(global_address(PSA, **OURS, **{"expires-at": old})),
        # Each is read fresh, then written in its API's shape; AlloyDB's is an operation.
        ("GET", "/clusters/r2",
         ok({"labels": {**OURS, "expires-at": old, "anti-demo-round": "r2"}})),
        ("PATCH", "/clusters/r2?updateMask=labels", ok(operation("lbl"))),
        ("GET", "/operations/lbl", ok(operation("lbl", done=True, response={}))),
        ("GET", "/instances/vm-0", ok({"labels": dict(OURS), "labelFingerprint": "fp-1"})),
        ("POST", "/instances/vm-0/setLabels", ok({"name": "op", "status": "DONE"})),
        ("GET", "/b/example-anti-demo-bucket", ok({"name": "example-anti-demo-bucket",
                                                  "labels": {**OURS, "expires-at": old}})),
        ("PATCH", "/b/example-anti-demo-bucket", ok({"name": "example-anti-demo-bucket"})),
        ("GET", "/secrets/pw", ok({"labels": {**OURS, "purpose": "password"}})),
        ("PATCH", "/secrets/pw?updateMask=labels", ok({"name": f"projects/{PROJECT}/secrets/pw"})),
        ("GET", "/topics/control-0", ok({"labels": dict(OURS)})),
        ("PATCH", "/topics/control-0", ok({"name": f"projects/{PROJECT}/topics/control-0"})),
        ("GET", "/subscriptions/control-0", ok({"labels": dict(OURS)})),
        ("PATCH", "/subscriptions/control-0",
         ok({"name": f"projects/{PROJECT}/subscriptions/control-0"})),
        ("GET", "/regions/us-west1/addresses/nat", ok({"labels": dict(OURS),
                                                       "labelFingerprint": "fp-2"})),
        ("POST", "/addresses/nat/setLabels", ok({"name": "op2", "status": "DONE"})),
        ("GET", f"/global/addresses/{PSA}", ok({"labels": {**OURS, "expires-at": old},
                                                "labelFingerprint": "fp-3"})),
        ("POST", f"/global/addresses/{PSA}/setLabels", ok({"name": "op3", "status": "DONE"})),
    ])
    renewal = renew_gcp_lease(api, DATED, target)
    assert (renewal.renewed, renewal.resources, renewal.vanished, renewal.failed) == (8, 8, 0, ())
    assert renewal.complete and renewal.earliest == target

    def written(method: str, fragment: str) -> Any:
        return next(body for called, url, body in transport.calls
                    if called == method and fragment in url)

    moved = {"expires-at": value, "removeafter": "2026-11-13"}
    assert written("PATCH", "/clusters/r2") == {
        "labels": {**OURS, "anti-demo-round": "r2", **moved}}
    assert written("POST", "/instances/vm-0/setLabels") == {"labels": {**OURS, **moved},
                                                             "labelFingerprint": "fp-1"}
    # Storage merges, so the bucket gets the lease's keys alone.
    assert written("PATCH", "/b/example-anti-demo-bucket") == {"labels": moved}
    assert written("PATCH", "/secrets/pw") == {"labels": {**OURS, "purpose": "password", **moved}}
    assert written("PATCH", "/topics/control-0") == {
        "topic": {"name": f"projects/{PROJECT}/topics/control-0", "labels": {**OURS, **moved}},
        "updateMask": "labels"}
    assert written("PATCH", "/subscriptions/control-0")["subscription"]["labels"] == {
        **OURS, **moved}
    assert written("POST", "/addresses/nat/setLabels")["labelFingerprint"] == "fp-2"
    # The range through Compute's global setLabels, under its fresh read's fingerprint.
    assert written("POST", f"{COMPUTE}/projects/{PROJECT}/global/addresses/{PSA}/setLabels") == {
        "labels": {**OURS, **moved}, "labelFingerprint": "fp-3"}


def test_the_date_label_moves_forward_only_and_a_value_not_a_date_is_left_alone() -> None:
    target = NOW + timedelta(hours=72)  # 2026-11-13
    a, b, c = (full("secretmanager", f"secrets/{name}") for name in ("a", "b", "c"))
    api, transport, _ = client([
        ("GET", ":searchAllResources", ok({"results": [
            asset(a, "secretmanager.googleapis.com/Secret", **OURS, removeafter="someday"),
            asset(b, "secretmanager.googleapis.com/Secret", **OURS, removeafter="2027-01-01"),
            asset(c, "secretmanager.googleapis.com/Secret", **OURS, removeafter="2026-11-01"),
        ]})),
        addresses(),
        ("GET", "/secrets/a", ok({"labels": {**OURS, "removeafter": "someday"}})),
        ("PATCH", "/secrets/a?updateMask=labels", ok({"name": "a"})),
        ("GET", "/secrets/b", ok({"labels": {**OURS, "removeafter": "2027-01-01"}})),
        ("PATCH", "/secrets/b?updateMask=labels", ok({"name": "b"})),
        ("GET", "/secrets/c", ok({"labels": {**OURS, "removeafter": "2026-11-01"}})),
        ("PATCH", "/secrets/c?updateMask=labels", ok({"name": "c"})),
    ])
    renew_gcp_lease(api, DATED, target)
    labels = {url.split("/secrets/")[1][0]: body["labels"]
              for method, url, body in transport.calls if method == "PATCH"}
    assert labels["a"]["removeafter"] == "someday"  # someone's own value, untouched
    assert labels["b"]["removeafter"] == "2027-01-01"  # already past the lease's date
    assert labels["c"]["removeafter"] == "2026-11-13"
    assert all(entry["expires-at"] == format_gcp_lease(target) for entry in labels.values())


def test_a_fresh_read_decides_and_a_refusal_or_a_vanished_resource_is_counted_not_raised() -> None:
    target = NOW + timedelta(hours=72)
    value, old = format_gcp_lease(target), format_gcp_lease(NOW)
    a, b, c = (full("alloydb", f"locations/us-west1/clusters/{name}") for name in "abc")
    d = full("secretmanager", "secrets/d")
    api, transport, _ = client([
        ("GET", ":searchAllResources", ok({"results": [
            asset(a, CLUSTER, **OURS, **{"expires-at": old}),
            asset(b, CLUSTER, **OURS, **{"expires-at": old}),
            asset(c, CLUSTER, **OURS),
            asset(d, "secretmanager.googleapis.com/Secret", **OURS, **{"expires-at": value}),
        ]})),
        addresses(),
        # The search index lagged a renewal already made: the fresh read is current, no write.
        ("GET", "/clusters/a", ok({"labels": {**OURS, "expires-at": value}})),
        # Gone between the search and the write: not a failure.
        ("GET", "/clusters/b", Response(404, None, {})),
        # Refused: collected, so the others still moved.
        ("GET", "/clusters/c", ok({"labels": dict(OURS)})),
        ("PATCH", "/clusters/c?updateMask=labels",
         error(409, "ABORTED", "unable to queue the operation")),
    ])
    renewal = renew_gcp_lease(api, SCOPE, target)
    assert (renewal.resources, renewal.renewed, renewal.vanished) == (4, 0, 1)
    assert renewal.failed == ("alloydb.googleapis.com/Cluster ABORTED",)
    assert not renewal.complete
    assert renewal.earliest is None  # c kept no readable lease
    assert not any(method == "PATCH" and "/clusters/a" in url for method, url, _ in transport.calls)
    # Within the hysteresis of its lease, a resource is not touched at all.
    api, transport, _ = client([("GET", ":searchAllResources", ok({"results": [
        asset(a, CLUSTER, **OURS, **{"expires-at": format_gcp_lease(target - timedelta(hours=1))}),
    ]})), addresses()])
    renewal = renew_gcp_lease(api, SCOPE, target, minimum_gain=timedelta(hours=6))
    assert renewal.renewed == 0 and len(transport.calls) == 2  # the search and the address list
    assert renewal.earliest == target - timedelta(hours=1)


# AlloyDB while a bout holds the ring: a cluster's label update would queue the bout's own ---------


def _cluster_relabel(name: str, old: str) -> list[tuple[str, str, Response]]:
    """A cluster read fresh as due, then relabeled through AlloyDB's operation to its end."""

    done = operation(f"lbl-{name}", done=True, response={})
    return [("GET", f"/clusters/{name}", ok({"labels": {**OURS, "expires-at": old}})),
            ("PATCH", f"/clusters/{name}?updateMask=labels", ok(operation(f"lbl-{name}"))),
            ("GET", f"/operations/lbl-{name}", ok(done))]


def test_a_held_pass_leaves_the_due_clusters_and_moves_everything_else() -> None:
    target = NOW + timedelta(hours=72)
    value, old = format_gcp_lease(target), format_gcp_lease(NOW)
    r2, r5, r6 = (full("alloydb", f"locations/us-west1/clusters/{name}")
                  for name in ("r2", "r5", "r6"))
    secret = full("secretmanager", "secrets/pw")
    vm = full("compute", "zones/us-west1-b/instances/vm-0")
    asked: list[str] = []

    def hold() -> bool:
        asked.append("asked")
        return True

    api, transport, _ = client([
        ("GET", ":searchAllResources", ok({"results": [
            asset(r2, CLUSTER, **OURS, **{"expires-at": old}),
            asset(r5, CLUSTER, **OURS, **{"expires-at": old}),
            # The index lags a renewal already made: read fresh as current, `hold` is never asked.
            asset(r6, CLUSTER, **OURS, **{"expires-at": old}),
            asset(BUCKET, "storage.googleapis.com/Bucket", **OURS, **{"expires-at": old}),
            asset(secret, "secretmanager.googleapis.com/Secret", **OURS, **{"expires-at": old}),
            asset(vm, "compute.googleapis.com/Instance", **OURS, **{"expires-at": old}),
        ]})),
        addresses(global_address(PSA, **OURS, **{"expires-at": old})),
        ("GET", "/clusters/r2", ok({"labels": {**OURS, "expires-at": old}})),
        ("GET", "/clusters/r5", ok({"labels": {**OURS, "expires-at": old}})),
        ("GET", "/clusters/r6", ok({"labels": {**OURS, "expires-at": value}})),
        ("GET", "/b/example-anti-demo-bucket", ok({"labels": {**OURS, "expires-at": old}})),
        ("PATCH", "/b/example-anti-demo-bucket", ok({"name": "example-anti-demo-bucket"})),
        ("GET", "/secrets/pw", ok({"labels": {**OURS, "expires-at": old}})),
        ("PATCH", "/secrets/pw?updateMask=labels", ok({"name": f"projects/{PROJECT}/secrets/pw"})),
        ("GET", "/instances/vm-0", ok({"labels": {**OURS, "expires-at": old},
                                       "labelFingerprint": "fp-vm"})),
        ("POST", "/instances/vm-0/setLabels", ok({"name": "op-vm", "status": "DONE"})),
        ("GET", f"/global/addresses/{PSA}", ok({"labels": {**OURS, "expires-at": old},
                                                "labelFingerprint": "fp-psa"})),
        ("POST", f"/global/addresses/{PSA}/setLabels", ok({"name": "op-psa", "status": "DONE"})),
    ])
    renewal = renew_gcp_lease(api, SCOPE, target, hold=hold)
    # Neither renewed nor failed nor gone: the bucket, secret, VM and range moved, the two due
    # clusters were left, and the pass is complete.
    assert (renewal.resources, renewal.renewed, renewal.held, renewal.vanished) == (7, 4, 2, 0)
    assert renewal.failed == () and renewal.complete
    # The clusters' old lease stays the installation's earliest, so the keeper comes back for them.
    assert renewal.earliest == NOW
    # Asked once per due cluster, after its fresh read; never for r6, nor for anything else.
    assert asked == ["asked", "asked"]
    assert not [url for method, url, _ in transport.calls
                if "/clusters/" in url and method != "GET"]
    assert renewal.summary() == (
        f"4 of 7 resources moved to {format_lease(target)}; "
        "2 AlloyDB clusters left for the next check: a bout holds the ring")

    # The next pass, with no bout: the clusters move, each through AlloyDB's operation.
    api, transport, _ = client([
        ("GET", ":searchAllResources", ok({"results": [
            asset(r2, CLUSTER, **OURS, **{"expires-at": old}),
            asset(r5, CLUSTER, **OURS, **{"expires-at": old}),
            asset(secret, "secretmanager.googleapis.com/Secret", **OURS, **{"expires-at": value}),
        ]})),
        addresses(),
        *_cluster_relabel("r2", old),
        *_cluster_relabel("r5", old),
    ])
    renewal = renew_gcp_lease(api, SCOPE, target, hold=lambda: False)
    assert (renewal.renewed, renewal.held, renewal.failed) == (2, 0, ())
    assert renewal.earliest == target and renewal.summary() == (
        f"2 of 3 resources moved to {format_lease(target)}")
    assert [url.rsplit("/", 1)[-1] for method, url, _ in transport.calls if method == "PATCH"] == [
        "r2?updateMask=labels", "r5?updateMask=labels"]


def test_a_hold_that_raises_counts_as_not_held_and_is_logged_once(caplog) -> None:
    caplog.set_level(logging.WARNING, logger="server.gcp_lease")
    target = NOW + timedelta(hours=72)
    old = format_gcp_lease(NOW)
    clusters = [full("alloydb", f"locations/us-west1/clusters/{name}") for name in ("r2", "r5")]

    def hold() -> bool:
        raise RuntimeError("the run manager could not answer")

    api, _, _ = client([
        ("GET", ":searchAllResources", ok({"results": [
            asset(name, CLUSTER, **OURS, **{"expires-at": old}) for name in clusters]})),
        addresses(),
        *_cluster_relabel("r2", old),
        *_cluster_relabel("r5", old),
    ])
    renewal = renew_gcp_lease(api, SCOPE, target, hold=hold)
    # An observer may never break the renewal: both clusters moved as though no bout held the ring.
    assert (renewal.renewed, renewal.held, renewal.failed) == (2, 0, ())
    assert renewal.complete and renewal.earliest == target
    warnings = [record for record in caplog.records
                if record.name == "server.gcp_lease" and record.levelno == logging.WARNING]
    assert len(warnings) == 1, [record.getMessage() for record in warnings]
    assert "could not tell whether a bout holds the ring" in warnings[0].getMessage()


async def test_after_a_held_pass_the_keeper_comes_back_at_its_next_check_not_its_next_request(
        caplog) -> None:
    from test_manifest_v9 import gcp_manifest

    caplog.set_level(logging.INFO, logger="server.gcp_lease")
    clock = [NOW]
    holding = [True]
    old = format_gcp_lease(NOW)
    cluster = full("alloydb", "locations/us-west1/clusters/r5")
    search = ("GET", ":searchAllResources", ok({"results": [
        asset(cluster, CLUSTER, **OURS, **{"expires-at": old})]}))
    api, transport, _ = client([
        # The held pass: the cluster is read fresh, found due, and left.
        search, addresses(), ("GET", "/clusters/r5", ok({"labels": {**OURS, "expires-at": old}})),
        # The next check's pass, with the bout over: the cluster moves.
        search, addresses(), *_cluster_relabel("r5", old),
    ])
    keeper = gcp_lease_keeper(gcp_manifest(), SCOPE, lambda: api, hold=lambda: holding[0],
                              window=timedelta(hours=72), clock=lambda: clock[0])
    keeper.note_activity()
    renewal = await keeper.tick()
    assert renewal is not None and (renewal.renewed, renewal.held, renewal.failed) == (0, 1, ())
    snapshot = keeper.snapshot()
    # Complete, not partial: no failure, and the lease still reads as the cluster's own.
    assert snapshot["lease_state"] == "current"
    assert snapshot["lease_expires_at"] == format_lease(NOW)
    assert "already current" not in snapshot["lease_detail"]
    assert snapshot["lease_detail"].endswith(
        "1 AlloyDB cluster left for the next check: a bout holds the ring.")
    assert any("1 AlloyDB cluster left" in record.getMessage() for record in caplog.records)

    # A request a minute later does not wake it into another whole pass (the board polls every
    # few seconds while a bout runs), and a tick then reads nothing.
    calls = len(transport.calls)
    clock[0] = NOW + timedelta(minutes=1)
    keeper.note_activity()
    assert not keeper._due(clock[0])
    assert await keeper.tick() is None and len(transport.calls) == calls

    # At its next check it is due again, and with no bout the cluster moves.
    clock[0] = NOW + timedelta(seconds=LEASE_CHECK_SECONDS)
    assert keeper._due(clock[0])
    holding[0] = False
    renewal = await keeper.tick()
    moved_to = NOW + timedelta(minutes=1, hours=72)
    assert renewal is not None and (renewal.renewed, renewal.held) == (1, 0)
    assert keeper.snapshot()["lease_expires_at"] == format_lease(moved_to)
    assert keeper.snapshot()["lease_detail"] == (
        f"Kept alive while in use: 1 of 1 resources moved to {format_lease(moved_to)}.")
    assert not keeper._due(clock[0])


# The PSA reserved range: Compute's own list, since Cloud Asset's search refuses its type ----------


def test_the_psa_range_is_found_by_computes_own_list_and_kept_only_when_terraform_made_it() -> None:
    psa = full("compute", f"global/addresses/{PSA}")
    api, transport, _ = client([
        ("GET", ":searchAllResources", ok({"results": []})),
        addresses(global_address(PSA, **OURS, **{"expires-at": "1800000000"},
                                 removeafter="2027-01-15"),
                  # The run's label on an address someone else made: not Terraform's, not a target.
                  global_address("hand-made", **{"anti-demo-run-id": RUN, "managed-by": "x"})),
    ])
    inventory = discover_gcp_lease_targets(api, DATED)
    # Filed by its Cloud Asset full name, so the fresh read is `get_resource`'s, as for the rest.
    assert [target.identifier for target in inventory.targets] == [psa]
    assert inventory.targets[0].lease == datetime(2027, 1, 15, 8, 0, tzinfo=UTC)
    assert inventory.asset_types == {psa: GLOBAL_ADDRESS} and inventory.unreadable == ()
    assert inventory.date_labels == {psa: "2027-01-15"}
    # Compute's list takes AIP-160: the label is a nested field and the run id a quoted string.
    assert transport.calls[1][1] == f"{COMPUTE}/projects/{PROJECT}{ADDRESS_LIST}"


def test_a_lagging_psa_range_is_relabeled_by_fingerprint_and_a_current_one_skipped() -> None:
    target = NOW + timedelta(hours=72)  # 2026-11-13
    value, old = format_gcp_lease(target), format_gcp_lease(NOW)
    api, transport, _ = client([
        ("GET", ":searchAllResources", ok({"results": []})),
        addresses(global_address(PSA, **OURS, **{"expires-at": old})),
        # The fresh read carries the fingerprint setLabels must send back, and labels to keep.
        ("GET", f"/global/addresses/{PSA}", ok({
            "name": PSA, "labelFingerprint": "fp-now",
            "labels": {**OURS, "expires-at": old, "removeafter": "2026-11-01", "team": "x"}})),
        ("POST", f"/global/addresses/{PSA}/setLabels", ok({"name": "op-g", "status": "RUNNING"})),
    ])
    renewal = renew_gcp_lease(api, DATED, target)
    assert (renewal.resources, renewal.renewed, renewal.failed) == (1, 1, ()) and renewal.complete
    assert transport.calls[-1] == (
        "POST", f"{COMPUTE}/projects/{PROJECT}/global/addresses/{PSA}/setLabels",
        {"labels": {**OURS, "expires-at": value, "removeafter": "2026-11-13", "team": "x"},
         "labelFingerprint": "fp-now"})
    # Already current on Compute's own list: neither read again nor written.
    api, transport, _ = client([
        ("GET", ":searchAllResources", ok({"results": []})),
        addresses(global_address(PSA, **OURS, **{"expires-at": value})),
    ])
    renewal = renew_gcp_lease(api, DATED, target)
    assert (renewal.resources, renewal.renewed) == (1, 0) and renewal.complete
    assert len(transport.calls) == 2 and renewal.earliest == target


def test_a_refused_relabel_or_a_vanished_range_is_counted_and_the_rest_still_move() -> None:
    target = NOW + timedelta(hours=72)
    old = format_gcp_lease(NOW)
    secret = full("secretmanager", "secrets/pw")
    api, _, _ = client([
        ("GET", ":searchAllResources", ok({"results": [
            asset(secret, "secretmanager.googleapis.com/Secret", **OURS, **{"expires-at": old})]})),
        addresses(global_address(PSA, **OURS, **{"expires-at": old}),
                  global_address("gone", **OURS, **{"expires-at": old})),
        ("GET", "/secrets/pw", ok({"labels": {**OURS, "expires-at": old}})),
        ("PATCH", "/secrets/pw?updateMask=labels", ok({"name": "pw"})),
        ("GET", f"/global/addresses/{PSA}", ok({"labels": {**OURS, "expires-at": old},
                                                "labelFingerprint": "fp"})),
        # Google's answer to a caller without compute.globalAddresses.setLabels.
        ("POST", f"/global/addresses/{PSA}/setLabels", error(
            403, "PERMISSION_DENIED", "Required 'compute.globalAddresses.setLabels' permission")),
        # Deleted between the list and the write: gone, not a failure.
        ("GET", "/global/addresses/gone", Response(404, None, {})),
    ])
    renewal = renew_gcp_lease(api, SCOPE, target)
    assert (renewal.resources, renewal.renewed, renewal.vanished) == (3, 1, 1)
    assert renewal.failed == (f"{GLOBAL_ADDRESS} PERMISSION_DENIED",)
    assert not renewal.complete and renewal.earliest == NOW  # the range kept its old lease


def test_a_refused_address_list_or_search_does_not_fail_the_whole_renewal() -> None:
    target = NOW + timedelta(hours=72)
    old = format_gcp_lease(NOW)
    secret = full("secretmanager", "secrets/pw")
    api, _, _ = client([
        ("GET", ":searchAllResources", ok({"results": [
            asset(secret, "secretmanager.googleapis.com/Secret", **OURS, **{"expires-at": old})]})),
        ("GET", ADDRESS_LIST, error(403, "PERMISSION_DENIED",
                                    "Required 'compute.globalAddresses.list' permission")),
        ("GET", "/secrets/pw", ok({"labels": {**OURS, "expires-at": old}})),
        ("PATCH", "/secrets/pw?updateMask=labels", ok({"name": "pw"})),
    ])
    renewal = renew_gcp_lease(api, SCOPE, target)
    assert (renewal.resources, renewal.renewed, renewal.failed) == (1, 1, ())
    # Reported, never passed off as a project with no range in it.
    assert renewal.unreadable == ("compute global addresses: PERMISSION_DENIED",)
    assert not renewal.complete
    assert renewal.summary().endswith("not listed: compute global addresses: PERMISSION_DENIED")
    # The other way round: a search Google refuses still lets the range move.
    api, _, _ = client([
        ("GET", ":searchAllResources", error(400, "INVALID_ARGUMENT", "unsupported asset type")),
        addresses(global_address(PSA, **OURS, **{"expires-at": old})),
        ("GET", f"/global/addresses/{PSA}", ok({"labels": {**OURS, "expires-at": old},
                                                "labelFingerprint": "fp"})),
        ("POST", f"/global/addresses/{PSA}/setLabels", ok({"name": "op", "status": "DONE"})),
    ])
    renewal = renew_gcp_lease(api, SCOPE, target)
    assert (renewal.resources, renewal.renewed) == (1, 1)
    assert renewal.unreadable == ("cloud asset: INVALID_ARGUMENT",)


def test_the_app_starts_the_gcp_keeper_for_a_gcp_installation() -> None:
    # app.py used to log that no GCP keeper existed and start none; now a GCP manifest gets this
    # module's keeper, on the shared LeaseKeeper, renewing through the App's own Google client.
    import asyncio
    from types import SimpleNamespace

    from test_manifest_v9 import gcp_manifest

    import app as application

    holder = SimpleNamespace(state=SimpleNamespace())

    async def start() -> None:
        task = application._start_lease_keeper(holder, gcp_manifest())  # type: ignore[arg-type]
        try:
            keeper = holder.state.lease_keeper
            assert keeper is not None and task is not None
            assert keeper.window == timedelta(hours=72)
            assert keeper._renew.__qualname__ == "gcp_lease_keeper.<locals>.renew"
        finally:
            if task is not None:
                task.cancel()

    asyncio.run(start())


def test_the_apps_gcp_keeper_holds_the_clusters_while_its_run_manager_holds_the_ring(
        monkeypatch) -> None:
    # The App's keeper asks its own run manager, from the renewal's worker thread; no manager, or
    # one that cannot answer, is "not held", so the lease moves as it did before.
    import asyncio
    from types import SimpleNamespace

    from test_manifest_v9 import gcp_manifest

    import app as application
    import server.gcp_lease as module

    seen: dict[str, Any] = {}

    def renew(api: Any, scope: GcpLeaseScope, target: datetime, **options: Any) -> LeaseRenewal:
        seen.update(options)
        return LeaseRenewal(target, 0, 0, 0, (), (), target)

    monkeypatch.setattr(module, "renew_gcp_lease", renew)
    holder = SimpleNamespace(state=SimpleNamespace())

    async def start() -> None:
        task = application._start_lease_keeper(holder, gcp_manifest())  # type: ignore[arg-type]
        try:
            holder.state.lease_keeper._renew_once(NOW)
        finally:
            if task is not None:
                task.cancel()

    asyncio.run(start())
    hold = seen["hold"]
    assert hold() is False  # no run manager yet

    def broken() -> bool:
        raise RuntimeError("the manager could not answer")

    for ring_in_use, held in ((lambda: True, True), (lambda: False, False), (broken, False)):
        holder.state.run_manager = SimpleNamespace(ring_in_use=ring_in_use)
        assert hold() is held


def test_the_keeper_renews_through_the_api_the_factory_hands_it(monkeypatch) -> None:
    from test_manifest_v9 import gcp_manifest

    import server.gcp_lease as module

    seen: dict[str, Any] = {}

    def renew(api: Any, scope: GcpLeaseScope, target: datetime, **options: Any) -> LeaseRenewal:
        seen.update(api=api, scope=scope, target=target, options=options)
        return LeaseRenewal(target, 0, 0, 0, (), (), target)

    monkeypatch.setattr(module, "renew_gcp_lease", renew)
    api = object()
    keeper = gcp_lease_keeper(gcp_manifest(), SCOPE, lambda: api)
    assert keeper._renew_once(NOW).target == NOW
    assert seen["api"] is api and seen["scope"] is SCOPE and seen["target"] == NOW
    assert "minimum_gain" in seen["options"]
    # And the hold it was given, if any, into every pass.

    def hold() -> bool:
        return True

    gcp_lease_keeper(gcp_manifest(), SCOPE, lambda: api, hold=hold)._renew_once(NOW)
    assert seen["options"]["hold"] is hold


# The Terraform the lease relies on ----------------------------------------------------------------


def _terraform(name: str) -> str:
    return (INFRA / name).read_text(encoding="utf-8")


def _block(text: str, header: str) -> str:
    """The body of the top-level block that opens with `header`, up to its closing brace."""

    found = re.search(rf"^{re.escape(header)} \{{\n(.*?)^\}}", text, re.S | re.M)
    assert found is not None, header
    return found.group(1)


def _ignored(block: str) -> list[str]:
    """What a block's `lifecycle` lists under `ignore_changes`, in order."""

    found = re.search(r"^\s*ignore_changes\s*=\s*\[([^\]]*)\]", block, re.M)
    assert found is not None, "no ignore_changes"
    return [name.strip() for name in found.group(1).split(",") if name.strip()]


def test_the_app_may_move_its_secrets_labels_on_those_secrets_alone() -> None:
    # The live App read "3 refused (secretmanager.googleapis.com/Secret PERMISSION_DENIED)" every
    # ten minutes: neither secretAccessor nor secretVersionAdder carries secrets.get or update.
    iam = _terraform("iam.tf")
    role = _block(iam, 'resource "google_project_iam_custom_role" "secret_labels"')
    permissions = re.search(r"permissions = \[(.*?)\]", role, re.S)
    assert permissions is not None
    assert re.findall(r'"([^"]+)"', permissions.group(1)) == [
        "secretmanager.secrets.get", "secretmanager.secrets.update"]
    assert ('role_id = replace("${local.installation_name}_secret_labels", "-", "_")'
            in " ".join(role.split()))
    # Bound to the App on the password secret and on each control secret, and nowhere else.
    bindings = re.search(r"^  secret_bindings = merge\(\n(.*?)^  \)$", iam, re.S | re.M)
    assert bindings is not None
    granted = [" ".join(line.split()) for line in bindings.group(1).splitlines()
               if "google_project_iam_custom_role.secret_labels.id" in line]
    assert granted == [
        '"alloydb-password:app:secretLabels" = { secret = "alloydb-password", '
        "member = local.app_member, role = google_project_iam_custom_role.secret_labels.id }",
        '{ for key in local.control_keys : "control-${key}:app:secretLabels" => '
        '{ secret = "control-${key}", member = local.app_member, '
        "role = google_project_iam_custom_role.secret_labels.id } },",
    ]
    assert iam.count("custom_role.secret_labels") == 2
    controls = re.search(r"control_keys\s*=\s*toset\(\[(.*?)\]\)", _terraform("locals.tf"))
    assert controls is not None and re.findall(r'"([^"]+)"', controls.group(1)) == [
        "runner-0", "runner-1"]  # so three secrets in all
    project = re.search(r"^  project_bindings = \{\n(.*?)^  \}$", iam, re.S | re.M)
    assert project is not None and "secret" not in project.group(1)
    # Every secret binding is made per secret, or listed for an administrator, by the same map.
    assert "for_each = var.manage_iam_bindings ? local.secret_bindings : {}" in iam
    assert '[for key, binding in local.secret_bindings : { scope = "secret"' in iam


def test_the_alloydb_instances_carry_no_lease_and_their_clusters_do() -> None:
    alloydb = _terraform("alloydb.tf")
    instance = _block(alloydb, 'resource "google_alloydb_instance" "primary"')
    assert re.search(r"^  labels = merge\(local\.required_labels, \{$", instance, re.M)
    assert "required_labels_with_lease" not in instance
    # An existing installation's instance keeps whatever it carries; nothing moves it any more.
    assert "labels" in _ignored(instance)
    cluster = _block(alloydb, 'resource "google_alloydb_cluster" "by_round"')
    assert re.search(r"^  labels = merge\(local\.required_labels_with_lease, \{$", cluster, re.M)
    required = re.search(r"^  required_labels = merge\((.*?)^  \}\)$", _terraform("locals.tf"),
                         re.S | re.M)
    assert required is not None
    assert "expires-at" not in required.group(1) and "lease" not in required.group(1)


def test_the_alloydb_primaries_ask_for_no_zone() -> None:
    """While the primaries set `gce_zone`, no plan of infra/gcp was empty (FINDINGS 75).

    Every primary was created with `gce_zone = var.zone`, the Round 5 runners' zone. AlloyDB placed
    each in a zone of the region itself (on 2026-11-11 all five ran in the region's zone a while
    `var.zone` was its zone b), and no instance reports the field, so Terraform's state held it
    empty and every plan proposed updating all five primaries for this one argument. The release
    bar's lease check fails on any proposed change, so its plan step failed on them; an apply spent
    five instance updates of about two minutes each on the argument and left every primary where
    it was. Google documents the field for a ZONAL instance, but through provider 8.10.0 it was
    honored neither at create nor at update. An argument known to do nothing is not kept, not even
    under `ignore_changes`.
    """

    instance = _block(_terraform("alloydb.tf"), 'resource "google_alloydb_instance" "primary"')
    assert re.search(r"^\s*gce_zone\s*=", instance, re.M) is None


def test_the_alloydb_primaries_leave_round5s_pool_to_the_app() -> None:
    """Terraform neither sets nor reconciles Round 5's managed pool (FINDINGS 78).

    The pool is the App's: off when an instance is created, AlloyDB's default, as on every
    primary; the bout's one update switches it on at the bell and the bout's cleanup switches it
    off. infra/gcp gave r5 alone `connection_pool_config { enabled = false }`. Google reports no
    `connectionPoolConfig` on an instance whose pool has never been switched, so right after a
    fresh install Terraform's state held `connection_pool_config = []` for r5, as for the other
    four, and the plan proposed adding the block: the release bar's lease check failed on an
    installation nobody had played on (2026-11-11). Once a bout has switched the pool on and off,
    Google reports `{enabled: false, flags: {}, poolerCount: 0}`, so the same block planned clean
    only after a bout. Both halves are needed: with no block a new instance plans clean, and with
    `connection_pool_config` under `ignore_changes` so does one whose pool the App has switched
    (Google then reports the setting, and the configuration has none).
    """

    instance = _block(_terraform("alloydb.tf"), 'resource "google_alloydb_instance" "primary"')
    assert re.search(r'^\s*(dynamic\s+"connection_pool_config"\s*\{|connection_pool_config\s*[{=])',
                     instance, re.M) is None
    assert sorted(_ignored(instance)) == ["connection_pool_config", "labels"]


# Cloud NAT's addresses and ports ------------------------------------------------------------------

#: `google_compute_address.nat` as every installation has had it from its first apply, byte for
#: byte. An address takes no update but its labels, so any edit here would replace the address the
#: manifest seals, Round 5's seal digests and every instance authorizes.
FIRST_NAT_ADDRESS = """\
  name         = "${local.installation_name}-nat"
  description  = "Lakebase anti-demo ${var.run_id}: the one egress address"
  region       = var.region
  address_type = "EXTERNAL"
  network_tier = "PREMIUM"

  labels = local.required_labels_with_lease

  lifecycle {
    ignore_changes = [labels]
  }
"""
#: One NAT address's usable ports (1024 to 65535), and the most VMs that stand behind the NAT at
#: once: two runners and three Spark batches of a driver and two executors each.
NAT_ADDRESS_PORTS = 65535 - 1024 + 1
PEAK_NAT_VMS = 2 + 3 * 3


def _nat_address_count_default() -> int:
    found = re.search(r'^variable "nat_address_count" \{\n.*?^  default\s*=\s*(\d+)$',
                      _terraform("variables.tf"), re.S | re.M)
    assert found is not None
    return int(found.group(1))


def test_the_first_nat_address_is_the_one_every_installation_has() -> None:
    assert _block(_terraform("network.tf"), 'resource "google_compute_address" "nat"') == (
        FIRST_NAT_ADDRESS)


def test_the_other_nat_addresses_stand_beside_the_first_named_and_labeled_the_same_way() -> None:
    network = _terraform("network.tf")
    first = _block(network, 'resource "google_compute_address" "nat"')
    extra = _block(network, 'resource "google_compute_address" "nat_extra"')
    assert re.search(r"^  count = var\.nat_address_count - 1$", extra, re.M)
    assert re.search(r'^  name\s*=\s*"\$\{local\.installation_name\}-nat-\$\{count\.index \+ 2\}"$',
                     extra, re.M)
    # Its place and never the count: a description is fixed at creation too, so one that named
    # the count would replace every address after the first whenever the count moved.
    description = re.search(r'^  description\s*=\s*"([^"]*)"$', extra, re.M)
    assert description is not None and "nat_address_count" not in description.group(1)
    assert "${count.index + 2}" in description.group(1)

    def rest(body: str) -> list[str]:
        return [" ".join(line.split()) for line in body.splitlines()
                if line.strip() and not re.match(r"^  (name|description|count)\s*=", line)]

    # The region, type, tier, labels and lifecycle are the first's.
    assert rest(extra) == rest(first)
    assert _ignored(extra) == ["labels"]


def test_the_gateway_takes_every_nat_address_the_first_one_first() -> None:
    network = _terraform("network.tf")
    assert re.search(r"^  nat_addresses = concat\(\[google_compute_address\.nat\], "
                     r"google_compute_address\.nat_extra\)$", network, re.M)
    gateway = _block(network, 'resource "google_compute_router_nat" "installation"')
    assert re.search(r'^  nat_ip_allocate_option\s*=\s*"MANUAL_ONLY"$', gateway, re.M)
    assert re.search(r"^  nat_ips\s*=\s*local\.nat_addresses\[\*\]\.self_link$", gateway, re.M)
    assert "google_compute_address.nat." not in gateway


def test_every_vm_holds_its_nat_ports_before_round_5s_ramp() -> None:
    """At a minimum of 4,096 ports per VM, dynamic allocation grew the Lakebase runner to 16,384
    during its ramp, and in 7 of about 25 bouts the NAT dropped 36 to 57 connection attempts
    meanwhile (OUT_OF_RESOURCES), each retried by the kernel on its 1, 3, 7, 15 and 31 s rungs
    against the harness's 20 s login limit (FINDINGS 85). Holding 16,384 from the start leaves the
    ramp nothing to allocate; four addresses reserve that for every VM that can stand at once."""

    network = _terraform("network.tf")
    gateway = _block(network, 'resource "google_compute_router_nat" "installation"')
    settings = dict(re.findall(r"^  (\w+)\s*=\s*(\S+)$", gateway, re.M))
    assert settings["min_ports_per_vm"] == "16384"
    assert settings["enable_dynamic_port_allocation"] == "true"
    assert settings["max_ports_per_vm"] == "65536"
    assert settings["enable_endpoint_independent_mapping"] == "false"
    # A VM's ports may span the gateway's addresses, so the reservation is the pool's.
    assert _nat_address_count_default() * NAT_ADDRESS_PORTS // 16384 == 15 >= PEAK_NAT_VMS == 11


def test_every_nat_address_is_authorized_on_every_instance_that_authorizes_one() -> None:
    alloydb = _terraform("alloydb.tf")
    networks = re.search(r"^  alloydb_authorized_networks = \{\n(.*?)^  \}$", alloydb, re.S | re.M)
    assert networks is not None
    assert ('[for address in local.nat_addresses : "${address.address}/32"],'
            in " ".join(networks.group(1).split()))
    # No single address is authorized by name any more, and every primary takes its round's list.
    assert "google_compute_address.nat." not in alloydb
    instance = _block(alloydb, 'resource "google_alloydb_instance" "primary"')
    assert "for_each = local.alloydb_authorized_networks[each.key]" in " ".join(instance.split())


def test_nat_address_count_is_a_whole_number_of_at_least_four() -> None:
    variable = _block(_terraform("variables.tf"), 'variable "nat_address_count"')
    assert re.search(r"^  type\s*=\s*number$", variable, re.M)
    assert _nat_address_count_default() == 4
    condition = re.search(r"^    condition\s*=\s*(.+)$", variable, re.M)
    assert condition is not None and condition.group(1) == (
        "var.nat_address_count >= 4 && floor(var.nat_address_count) == var.nat_address_count")


def test_the_outputs_keep_the_first_nat_address_and_list_every_one() -> None:
    outputs = _terraform("outputs.tf")

    def value(name: str) -> str:
        found = re.search(r"^  value\s*=\s*(.+)$", _block(outputs, f'output "{name}"'), re.M)
        assert found is not None, name
        return found.group(1)

    # What the installer seals and Round 5's seal digests stay the first address.
    assert value("nat_address") == value("round5_runner_egress_ip") == (
        "google_compute_address.nat.address")
    assert value("nat_addresses") == value("round5_runner_egress_ips") == (
        "local.nat_addresses[*].address")
    nat = " ".join(_block(outputs, 'output "nat"').split())
    assert all(entry in nat for entry in (
        "address_name = google_compute_address.nat.name",
        "address = google_compute_address.nat.address",
        "address_names = local.nat_addresses[*].name",
        "addresses = local.nat_addresses[*].address"))


def test_the_lease_may_relabel_every_nat_address_through_one_project_binding() -> None:
    # The lease finds addresses by the run's label, so each new one is a target by itself; the
    # App's address-labels role is bound on the project, not on one address, so it may move them.
    iam = _terraform("iam.tf")
    project = re.search(r"^  project_bindings = \{\n(.*?)^  \}$", iam, re.S | re.M)
    assert project is not None
    assert ('"app:addressLabels" = { member = local.app_member, '
            "role = google_project_iam_custom_role.address_labels.id }"
            in " ".join(project.group(1).split()))
    assert iam.count("custom_role.address_labels") == 1
    role = _block(iam, 'resource "google_project_iam_custom_role" "address_labels"')
    permissions = re.search(r"permissions = \[(.*?)\]", role, re.S)
    assert permissions is not None
    assert "compute.addresses.setLabels" in re.findall(r'"([^"]+)"', permissions.group(1))
