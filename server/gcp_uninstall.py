"""The GCP edition's uninstall (design section 10): what the installation made, removed in an order
its dependencies allow, then proof that none of it is left (ALL GONE).

`./antidemo gcp-cleanup` lists what it would remove, and what Round 6's cleanup would refuse on;
`--yes` removes it. Every object is found by the name the manifest seals or the run ID derives,
never by a pattern a stranger's could match:

1. **The App**, if this installation provably made it: it is the one thing that could start a bout
   and restore a new copy while the rest is being removed. Confirm its absence, then remove its
   verified source files individually, even on a retry that finds no App. Check both again at
   ALL GONE. A failed or ambiguous lookup stops the removal.
2. **The per-bout leftovers:** Rounds 2 and 3's copies (``adsc-<run>-alloydb`` and
   ``adrc-<run>-alloydb``, the shared deterministic ids the adapters restore into) and a restore
   proof the installer never got to delete (``<cluster>-proof``), deleted and waited for first,
   because a restored cluster holds the network's Private Services Access peering, and the peering
   holds the network. Then Rounds 4 and 6's movers: every Serverless Spark batch of the run (one
   still going cancelled and seen to end, and every record deleted, ended ones included), and
   Round 6's stream and its two connection profiles.
3. **Each round's Databricks objects, while the bucket stands:** Round 6's change feed and schemas
   (`round6_lifecycle.cleanup_round6`), then Round 4's synced table, pipeline and schemas. Round
   6's cleanup verifies the round's seal before it deletes anything, and the seal's last read is
   the baseline row of the round's Delta history, through the SQL warehouse, from files in the
   bucket Terraform owns. The first live uninstall (2026-11-11) destroyed Terraform's half first,
   and that read then failed (SQLSTATE 42P01). Round 4's inspection reads only APIs; its pipeline,
   repair job and workspace folder can outlive even the Lakebase project.
4. **`terraform destroy`** from the generation (state and variables in `.anti-demo-gcp/`), asked
   again on the refusals a second run gets past. It goes before the rest of the Databricks side so
   the IAM bindings on the two Databricks-generated service accounts are removed while those
   accounts still exist: they go with the two Unity Catalog credentials, in step 6. Check every
   managed target in state and backup before step 1 and again before every destroy attempt.
5. **The backups:** AlloyDB keeps a cluster's backups after the cluster is deleted, the automated
   ones `infra/gcp/alloydb.tf` labels with the run and its own continuous ones, which carry no
   label. Each one of the run's goes now, newest first, once no cluster stands to take another.
6. **The rest of Databricks:** the seven Lakebase projects, the catalog, the external locations
   and both credentials, the secret scope.
7. **ALL GONE:** nothing in the project carries the run ID or one of the installation's sealed
   names, no backup of one of its clusters is left (AlloyDB's own list, read again by the rule of
   step 5: a continuous backup carries no label for the search to find), no IAM binding names its
   service accounts, neither custom role is active and no Databricks object named for it survives.
   Cloud Asset's index lags a delete by minutes, so whatever only the index still lists is read
   directly before it counts, and the whole count is taken again for up to five minutes. Only then
   is the generation archived, never deleted: its record outlives it.

The project is never deleted. It is the operator's, and deleting it would prove nothing about what
lived outside it.

**A removal that stopped part way** is run again, and what the earlier run removed is skipped, with
one exception: Round 6's cleanup refuses, by design, a seal it can no longer verify, and a removal
that stopped once that cleanup had run leaves exactly such a seal, as did the first live uninstall,
whose bucket went first. `--force-round6 <token>` (the run ID, or the round's sealed branch or
endpoint UID) overrides that one check and nothing else. It is held to this
installation before anything is read or removed (`round6_lifecycle.authorize_force_round6`), it
prints everything it will destroy, and its audit record is written into the generation, which is
archived with the installation's record. A dry run with it prints what the forced run would do.

**An installation with no manifest.** The installer writes the manifest only once its first
`terraform apply` has finished (`gcp_lifecycle.GcpSetup._provision`). Before that, a run has
already sealed its identity in `provision.json`, made the two Unity Catalog credentials named for
the run, written Terraform's variables and started the apply, which can stop part way (a zone out
of a machine type, a quota) with a network, clusters, a bucket, service accounts and their IAM
bindings in Terraform's state. Such a generation is removed from its provision record
(`GcpUninstall._run_unsealed`): `terraform destroy` as above, the backups of the clusters the
record and the state name, the two credentials, then ALL GONE over what the record and the state
name (`unsealed_scope`). Older records without a Databricks profile fall back to the installer's
settings (`unsealed_settings`). Nothing of Round 6 is made before a manifest, so
`--force-round6` has no seal to override there, and is refused before anything is read. A
generation with neither a manifest nor a provision record is never archived. If later-stage files
are present, the missing identity records must be recovered before cleanup.
"""

from __future__ import annotations

import hashlib
import json
import os
import re
import stat
import subprocess
import time
from collections.abc import Callable, Iterable, Mapping
from dataclasses import dataclass, field
from datetime import UTC, datetime
from functools import cache
from pathlib import Path
from types import SimpleNamespace
from typing import Any
from urllib.parse import quote

from . import gcp_lifecycle, lifecycle
from .gcp_api import (
    ALLOYDB,
    BATCH_ENDED_STATES,
    DATAPROC,
    IAM,
    OPERATION_QUEUE_RETRY_SECONDS,
    THROTTLE_WAIT_SECONDS,
    GcpClient,
    GcpError,
    _error_of,
)
from .gcp_identity import gcloud_token_source
from .gcp_inventory import (
    MANAGED_BY_LABEL,
    RUN_LABEL,
    InventoryScope,
    NamedResource,
    Standing,
    all_gone,
    copy_instance_name,
    copy_names,
    inventory,
    named_from_state,
    round6_names,
    scope_of,
)
from .gcp_lifecycle import (
    TERRAFORM_ROOT,
    GcpInputs,
    GcpSetupError,
    Generation,
    ProvisionRecord,
    _absent,
    _get_or_none,
)
from .gcp_manifest import MANAGED_BY, label_value
from .manifest import _INSTALLATION_ID_PATTERN, PROJECT_ROOT, DemoManifest, load_manifest


@dataclass
class Removal:
    """What one uninstall found, and what it removed."""

    found: list[str] = field(default_factory=list)
    removed: list[str] = field(default_factory=list)
    survivors: list[str] = field(default_factory=list)


#: How long ALL GONE gives Cloud Asset's search index to catch up with deletes that have finished.
#: The index lags a delete by minutes (Google documents it as eventually consistent), as Azure's
#: resource lists did right after a destroy (2026-10-22). Each pass reads what only the index still
#: lists directly, so a finished delete never waits on the index; and a pass is never cut short (the
#: bound is checked between passes), so it holds however long its reads take.
ALL_GONE_SETTLE_SECONDS = 300.0
ALL_GONE_POLL_SECONDS = 15.0
#: How long one copy's delete is followed. A restored copy's delete is an AlloyDB operation; Phase
#: 0 measured creates at minutes, and a delete is shorter.
COPY_DELETE_BOUND_SECONDS = 900.0
#: How long one backup's delete is followed, and its refusals to queue sent again.
BACKUP_DELETE_BOUND_SECONDS = 600.0
#: Cloud Asset's type for an AlloyDB backup, as the inventory lists one.
BACKUP_TYPE = "alloydb.googleapis.com/Backup"
#: What `gcp_lifecycle.prove_restore` adds to a sealed cluster's name for its restore proof.
RESTORE_PROOF_SUFFIX = "-proof"
DESTROY_ATTEMPTS = 3
DESTROY_RETRY_SECONDS = 60.0
#: `infra/gcp` declares `alloydb_password` ephemeral and required, with no default, so Terraform
#: needs a value to evaluate the configuration even for a destroy, where nothing is sent anywhere.
#: The generation's own file is used when it exists; an install that stopped before writing one gets
#: this, which satisfies the variable's 16-128 character check and reaches no API.
DESTROY_PASSWORD_PLACEHOLDER = "destroy-only-placeholder-value"
#: Google refusals a second destroy gets past: an operation refused for another on the same
#: resource, a resource still held by one being deleted, throttling, a gateway that didn't answer.
DESTROY_RETRYABLE = re.compile(
    r"ABORTED|unable to queue|RESOURCE_IN_USE|resourceInUseByAnotherResource|is being used by|"
    r"FAILED_PRECONDITION|DEADLINE_EXCEEDED|UNAVAILABLE|Error 429|Error 50[0-9]|"
    r"googleapi: Error 409",
    re.IGNORECASE,
)
#: The bucket prefixes `infra/gcp/storage.tf` documents, each with an external location on it; the
#: names an install that stopped before sealing Unity Catalog may have made.
_BUCKET_PATHS = {"r4_source": "r4/source", "r6_history": "r6/history",
                 "change_feed": "r6/change-feed", "datastream": "r6/datastream",
                 "runner_archive": "r5/runner", "spark_jobs": "spark/jobs",
                 "spark_jars": "spark/jars", "uc_managed": "uc/managed"}
BUCKET_PREFIXES = tuple(_BUCKET_PATHS)


def secret_scope_name(app_name: str, run_id: str) -> str:
    """The App's secret scope, as `gcp_deploy` names it (the Azure deploy's formula)."""

    try:
        from .gcp_deploy import secret_scope_name as deploy_scope_name
    except ImportError:
        return f"{app_name}-{run_id}"
    return deploy_scope_name(app_name, run_id)


def uc_object_names(manifest: DemoManifest) -> dict[str, Any]:
    """The Unity Catalog objects an installation makes: the sealed names where it got that far,
    otherwise the names it would have given them, each asked for by name before it is touched."""

    gcp = manifest.gcp
    if gcp is None:
        raise GcpSetupError("this manifest is not a GCP installation's: it has no gcp section")
    if gcp.unity_catalog is not None:
        sealed = gcp.unity_catalog
        return {"catalog": sealed.catalog, "storage_credential": sealed.storage_credential,
                "app_service_credential": sealed.app_service_credential,
                "external_locations": dict(sealed.external_locations)}
    token = manifest.run_id.replace("-", "_")
    return {"catalog": f"anti_demo_{token}", "storage_credential": f"anti_demo_{token}_uc",
            "app_service_credential": f"anti_demo_{token}_app",
            "external_locations": {key: f"anti_demo_{token}_{key}" for key in BUCKET_PREFIXES}}


def gcp_client(inputs: GcpInputs, manifest: DemoManifest) -> GcpClient:
    """The operator's Google API client: `gcloud auth login`'s token, the manifest's project.
    It waits a throttle out for minutes, a WAIT line for each pause, as the installer's does
    (`gcp_lifecycle.gcp_client`): a removal a throttle stopped would leave the rest standing."""

    gcp = manifest.gcp
    if not gcp or gcp.project_id != inputs.project_id:
        raise GcpSetupError("Cannot confirm the cleanup project")
    return GcpClient(gcp.project_id, token_source=gcloud_token_source(account=gcp.principal),
                     throttle_waits=THROTTLE_WAIT_SECONDS,
                     report=lambda line: print(line, flush=True))


def _short(name: str) -> str:
    return name.rstrip("/").rsplit("/", 1)[-1]


def _labels(resource: Mapping[str, Any]) -> dict[str, str]:
    labels = resource.get("labels")
    return ({str(key): str(value) for key, value in labels.items()}
            if isinstance(labels, Mapping) else {})


def _queued(error: GcpError) -> bool:
    """AlloyDB's refusal to queue an operation behind one already running: nothing ran."""

    return error.code == "ABORTED" or "unable to queue" in str(error).lower()


def still_standing(api: GcpClient, standing: Iterable[Standing]) -> list[Standing]:
    """`standing`, less whatever a direct read no longer finds.

    Cloud Asset's search index lags a delete by minutes, so each of its answers is read again by
    the full resource name it came with (`GcpClient.get_resource`: None for a 404) and counts only
    if it is still there. Whatever else the inventory found came from a direct read already
    (AlloyDB's own list, a read by sealed name, the IAM policy) and counts as it is. A read that
    fails keeps the item: unconfirmed is never gone.
    """

    kept: list[Standing] = []
    for item in standing:
        if item.full_name.startswith("//"):
            try:
                if api.get_resource(item.full_name) is None:
                    continue
            except (GcpError, ValueError):
                pass  # not confirmed gone, so it still counts
        kept.append(item)
    return kept


def standing_after_destroy(
    api: GcpClient,
    scope: InventoryScope,
    *,
    backups: Callable[[], Iterable[Mapping[str, Any]]] | None = None,
    extra: Callable[[], Iterable[Standing]] | None = None,
    sleep: Callable[[float], None] = time.sleep,
    clock: Callable[[], float] = time.monotonic,
) -> list[Standing]:
    """What still stands of the run (`still_standing` over the inventory), read again until
    nothing does or the settle bound passes.

    `backups` reads the run's AlloyDB backups by the rule they were deleted by (`backups_of`), on
    every pass. The inventory's search finds a backup by the run's label alone, and AlloyDB's
    continuous backups carry none (`run_backups`), so one whose delete failed would be found by
    nothing else. A read of them that fails raises, as the inventory's own reads do.
    """

    deadline = clock() + ALL_GONE_SETTLE_SECONDS
    while True:
        standing = still_standing(api, inventory(api, scope))
        if extra is not None:
            listed = {(item.type, item.name) for item in standing}
            standing.extend(item for item in extra() if (item.type, item.name) not in listed)
        if backups is not None:
            standing = _with_backups(standing, backups(), scope.run_id)
        if not standing or clock() >= deadline:
            return standing
        sleep(ALL_GONE_POLL_SECONDS)


def _with_backups(
    standing: Iterable[Standing], backups: Iterable[Mapping[str, Any]], run_id: str,
) -> list[Standing]:
    """`standing`, and each of the run's `backups` not already among it. AlloyDB's own list is a
    direct read, so what it answers counts as it is (`still_standing`)."""

    found = {(item.type, item.name): item for item in standing}
    for backup in backups:
        full_name = str(backup.get("name") or "")
        name = _short(full_name)
        if name:
            reason = "run label" if _labels(backup).get(RUN_LABEL) == run_id else "cluster name"
            found.setdefault((BACKUP_TYPE, name), Standing(name, BACKUP_TYPE, reason, full_name))
    return list(found.values())


def restore_proofs(manifest: DemoManifest) -> frozenset[str]:
    """The restore proofs the installer can have made: one per sealed cluster at most, named
    ``<cluster>-proof`` (`gcp_lifecycle.prove_restore`, which proves r2's and deletes its proof at
    once). One an install that stopped mid-proof left carries the run's labels, so ALL GONE counts
    it, and it holds the Private Services Access peering, as a copy does. Terraform never made
    it."""

    gcp = manifest.gcp
    if gcp is None:
        return frozenset()
    return frozenset(f"{seal.cluster}{RESTORE_PROOF_SUFFIX}" for seal in gcp.clusters.values())


def _live_path(api: GcpClient, value: Any) -> Any:
    """Google may substitute a project number in an API response. Verify it before use."""

    if isinstance(value, str) and (match := re.match(r"projects/([0-9]+)/", value)):
        if match[1] != api.project_number():
            raise GcpSetupError("Cannot verify ownership of a resource in a different project")
        return f"{api.project_path}/{value[match.end():]}"
    return value


def _owned_live(
    api: GcpClient, resource: Any, path: str, expected: Mapping[str, str],
) -> None:
    """A successful read by name alone is not authority to destroy what answered."""

    labels = resource.get("labels") if isinstance(resource, Mapping) else None
    if (not isinstance(labels, Mapping) or _live_path(api, resource.get("name")) != path
            or "error" in resource
            or any(labels.get(key) != value for key, value in expected.items())):
        raise GcpSetupError(f"Cannot verify ownership of {_short(path)}; not deleting")


def _copy_has_primary(
    api: GcpClient, manifest: DemoManifest, copy: str, live: Mapping[str, Any],
    *, selected: dict[str, str] | None = None,
) -> bool:
    """A force delete cascades to *all* children. Only the adapter's primary is allowed."""

    from .gcp_recovery import AlloyDbRecoveryAdapter
    from .gcp_safe_change import AlloyDbSafeChangeAdapter

    gcp = manifest.gcp
    assert gcp is not None
    adapter = next((lane for lane in (AlloyDbSafeChangeAdapter, AlloyDbRecoveryAdapter)
                    if copy == lane.copy_id(manifest.run_id)), None)
    if adapter is None or adapter.round_key not in gcp.clusters:
        raise GcpSetupError(f"Cannot verify ownership of {copy} without its source seal")
    try:
        owned, primary = adapter.verify_copy(
            api, live, project=gcp.project_id, region=gcp.region, run_id=manifest.run_id,
            owner=manifest.owner, source=gcp.clusters[adapter.round_key].cluster,
            primary_name=copy_instance_name(copy),
            sealed_labels=gcp.labels(manifest.run_id, manifest.owner, manifest.expires_at))
    except GcpError as error:
        raise GcpSetupError(f"Cannot verify all instances of {copy}; not deleting") from error
    if not owned or (primary is not None and selected is not None
                     and selected.setdefault("primary", primary["uid"]) != primary["uid"]):
        raise GcpSetupError(f"Cannot verify ownership of {copy} and its instances; not deleting")
    return primary is not None


def _delete_cluster(
    api: GcpClient, manifest: DemoManifest, cluster: str, *, bound_seconds: float,
    sleep: Callable[[float], None], clock: Callable[[], float], echo: Callable[[str], None],
) -> dict[str, Any] | None:
    """Recheck the cluster and all children after every queue refusal or throttle."""

    gcp = manifest.gcp
    assert gcp is not None
    deadline = clock() + bound_seconds
    project, region = gcp.project_id, gcp.region
    selected: dict[str, str] = {}
    while True:
        if api.project != project or (gcp.project_id, gcp.region) != (project, region):
            raise GcpSetupError("Cannot verify AlloyDB ownership: the project or region differs")
        live = api.get_cluster(region, cluster)
        if live is None:
            return None
        if (not isinstance(live, Mapping) or "error" in live
                or not isinstance(live.get("uid"), str) or not live["uid"].strip()
                or selected.setdefault("cluster", live["uid"]) != live["uid"]):
            raise GcpSetupError(f"Cannot verify ownership of {cluster}; not deleting")
        if cluster in restore_proofs(manifest):
            gcp_lifecycle.verify_restore_proof(manifest, cluster, live)
            force = False  # The installer's proof never creates any instances.
        else:
            force = _copy_has_primary(api, manifest, cluster, live, selected=selected)
        if str(live.get("state") or "").upper() == "DELETING":
            if clock() >= deadline:
                raise GcpSetupError(f"the copy {cluster} is still being deleted")
            sleep(OPERATION_QUEUE_RETRY_SECONDS)
            continue
        echo(f"DELETE AlloyDB copy {cluster}")
        try:
            return api.delete_cluster(region, cluster, force=force, etag=live.get("etag"))
        except GcpError as error:
            delay = max(OPERATION_QUEUE_RETRY_SECONDS, error.retry_after)
            if (not _queued(error) and error.status != 429) or clock() + delay >= deadline:
                raise
        sleep(delay)


def delete_copies(
    api: GcpClient, manifest: DemoManifest, *, bound_seconds: float = COPY_DELETE_BOUND_SECONDS,
    echo: Callable[[str], None] = lambda line: print(line, flush=True),
    sleep: Callable[[float], None] = time.sleep,
    clock: Callable[[], float] = time.monotonic,
) -> list[str]:
    """Delete every Round 2 or Round 3 copy, and any restore proof (`restore_proofs`), that
    stands, instances included, and wait for each.

    A copy holds the Private Services Access peering, which holds the network, so this goes before
    `terraform destroy`. Copies are asked for by their one deterministic name each.
    """

    gcp = manifest.gcp
    if gcp is None:
        return []
    if getattr(api, "project", None) != gcp.project_id:
        raise GcpSetupError("Cannot verify AlloyDB ownership: the client project differs")
    deleted: list[str] = []
    for copy in sorted({*copy_names(manifest), *restore_proofs(manifest)}):
        operation = _delete_cluster(api, manifest, copy, bound_seconds=bound_seconds,
                                    sleep=sleep, clock=clock, echo=echo)
        if operation is None:
            continue
        state, _ = api.wait_operation(ALLOYDB, operation, bound_seconds=bound_seconds)
        if api.get_cluster(gcp.region, copy) is not None:
            raise GcpSetupError(f"the copy {copy} still exists after its delete ({state})")
        deleted.append(copy)
    return deleted


def _batch_state(
    api: GcpClient, region: str, run_id: str, batch: str, live: Mapping[str, Any],
) -> str:
    """The filter selects candidates. It cannot authorize a short ID in another project."""

    path = f"{api.location_path(region)}/batches/{batch}"
    match = re.fullmatch(r"ad(r4|r6)-[a-z0-9-]{0,57}[a-z0-9]", batch)
    if not match or not run_id:
        raise GcpSetupError("Cannot verify Spark batch identity")
    _owned_live(api, live, path, {RUN_LABEL: run_id, "anti-demo-round": match[1]})
    if MANAGED_BY_LABEL in live["labels"] or not isinstance(live.get("state"), str):
        raise GcpSetupError(f"Cannot verify Spark batch {batch}")
    return live["state"]


def _direct_residue(
    api: GcpClient, guard: _StateGuard, *, batches: bool,
) -> Iterable[Standing]:
    """Custom roles are not indexed. Ended proof batches can predate both lane seals."""

    if api.project != guard.project:
        raise GcpSetupError("The inventory client is for a different project")
    for path in guard.roles:
        response = api.request("GET", f"{IAM}/{path}")
        if response.status == 404:
            continue
        role = response.body
        if (response.status != 200 or not isinstance(role, dict) or "error" in role
                or guard.canonical_path(role.get("name")) != path
                or not isinstance(role.get("deleted", False), bool)):
            raise GcpSetupError(f"Could not verify custom role {_short(path)}")
        # A soft-deleted role is retained for recovery for several days; it grants nothing.
        if not role.get("deleted"):
            yield Standing(_short(path), "custom_role", "resource name")
    if batches:
        for item in api.list_batches(guard.region, filter=f"labels.{RUN_LABEL} = {guard.run_id}"):
            batch = _short(str(item.get("name") or ""))
            _batch_state(api, guard.region, guard.run_id, batch, item)
            yield Standing(batch, "dataproc.googleapis.com/Batch", "run label")


class _RunBatches(dict[str, str]):
    """Carry the authority of cancel_batches through to delete_batches, not just short IDs."""

    def __init__(self, run_id: str, project: str, region: str) -> None:
        super().__init__()
        self.run_id, self.project, self.region = run_id, project, region


def cancel_batches(
    api: GcpClient, region: str, run_id: str, *,
    echo: Callable[[str], None] = lambda line: print(line, flush=True),
) -> dict[str, str]:
    """The run's Serverless Spark batches by ID, each with the state it was listed in; every one
    still going is cancelled, and one already cancelling is left to finish, as a park leaves it.

    Found by the run's label alone (Dataproc's own filter, which answered exactly the run's fifteen
    batches on the first live install, 2026-11-11), so a lane's proof batch is found even when the
    lane never sealed: its setup submits the proof first (that install's first Round 4 proof
    FAILED, and its lane sealed only on a later one).
    """

    batches = _RunBatches(run_id, api.project, region)
    for item in api.list_batches(region, filter=f"labels.{RUN_LABEL} = {run_id}"):
        batch = _short(str(item.get("name") or ""))
        batches[batch] = _batch_state(api, region, run_id, batch, item)
    for batch, state in batches.items():
        if state not in ("PENDING", "RUNNING"):
            continue
        live = api.get_batch(region, batch)
        if live is None or _batch_state(api, region, run_id, batch, live) not in (
                "PENDING", "RUNNING"):
            continue
        # Cancel exactly the operation we verified. cancel_batch() would issue another GET
        # and use an unchecked operation path from that different response.
        operation = _live_path(api, str(live.get("operation") or ""))
        if not re.fullmatch(rf"{api.project_path}/(?:locations|regions)/{region}/operations/"
                            r"[a-zA-Z0-9_-]+", operation):
            raise GcpSetupError(f"Cannot verify the operation of Spark batch {batch}")
        echo(f"CANCEL Spark batch {batch}")
        response = api.request("POST", f"{DATAPROC}/{operation}:cancel", {}, idempotent=False)
        if response.status not in (200, 404):
            raise GcpSetupError(f"Spark batch {batch} was not cancelled ({response.status})")
    return batches


def _batch_ended(api: GcpClient, region: str, run_id: str, batch: str) -> bool:
    current = api.get_batch(region, batch)
    return (current is None
            or _batch_state(api, region, run_id, batch, current) in BATCH_ENDED_STATES)


def delete_batches(
    api: GcpClient, region: str, batches: Mapping[str, str], *,
    run_id: str = "",
    echo: Callable[[str], None] = lambda line: print(line, flush=True),
    sleep: Callable[[float], None] = time.sleep,
    clock: Callable[[], float] = time.monotonic,
) -> list[str]:
    """Delete every batch's record (`batches`, as `cancel_batches` listed them) once it has ended.
    A caller supplying a plain mapping must pass the installation's `run_id` explicitly.

    Dataproc deletes only a batch that has ended, so each one still going is read until it has,
    within a park's bound (`gcp_spark.PARK_BOUND_SECONDS`); one still going then is still billing,
    and the uninstall stops and says so. Then every record goes, ended ones included: a batch that
    has ended remains as a record carrying the run's labels, which Cloud Asset indexes and ALL GONE
    counts (the first live install's dry run listed fifteen, SUCCEEDED, CANCELLED and FAILED). One
    already gone is skipped.
    """

    from .gcp_spark import PARK_BOUND_SECONDS, PARK_POLL_SECONDS

    if isinstance(batches, _RunBatches):
        if ((api.project, region) != (batches.project, batches.region)
                or (run_id and run_id != batches.run_id)):
            raise GcpSetupError("Spark batch selection differs from the cleanup targets")
        run_id = batches.run_id
    if batches and (not run_id or any(not re.fullmatch(r"adr[46]-[a-z0-9-]+", batch)
                                      for batch in batches)):
        raise GcpSetupError("Cannot verify Spark batch selection")
    going = {batch for batch, state in batches.items() if state not in BATCH_ENDED_STATES}
    deadline = clock() + PARK_BOUND_SECONDS
    while True:
        going = {batch for batch in sorted(going) if not _batch_ended(api, region, run_id, batch)}
        if not going:
            break
        if clock() >= deadline:
            raise GcpSetupError(f"the Spark batches {', '.join(sorted(going))} did not end within "
                                f"{PARK_BOUND_SECONDS:.0f}s of their cancel; they are still "
                                "billing")
        sleep(PARK_POLL_SECONDS)
    removed: list[str] = []
    for batch in batches:
        live = api.get_batch(region, batch)
        if live is None:
            continue
        if _batch_state(api, region, run_id, batch, live) not in BATCH_ENDED_STATES:
            raise GcpSetupError(f"Spark batch {batch} is no longer ended")
        echo(f"DELETE Spark batch {batch}")
        if api.delete_batch(region, batch):
            removed.append(f"Spark batch {batch}")
    return removed


def remove_stream(
    api: GcpClient, gcp: Any, *, echo: Callable[[str], None], bound_seconds: float,
    run_id: str = "", owner: str = "",
) -> list[str]:
    """Round 6's stream (paused first, so its delete is clean) and then its two connection
    profiles. Require the parent manifest's run ID and owner; the GCP section lacks both."""

    from .gcp_api import DATASTREAM
    from .gcp_datastream import STREAM_ACTIVE_STATES, STREAM_PAUSED, set_stream_state

    names = round6_names(gcp)
    if names is None:
        return []
    if not run_id or not owner or api.project != gcp.project_id:
        raise GcpSetupError("Cannot verify Datastream cleanup targets")
    stream, *profiles = names
    expected = {RUN_LABEL: run_id, "anti-demo-round": "r6", MANAGED_BY_LABEL: MANAGED_BY,
                "owner": label_value(owner)}
    removed: list[str] = []
    current = api.get_stream(gcp.region, stream)
    if current is not None:
        path = api.stream_path(gcp.region, stream)
        _owned_live(api, current, path, expected)
        if current.get("state") in STREAM_ACTIVE_STATES:
            echo(f"PAUSE Datastream stream {stream}")
            set_stream_state(api, gcp.region, stream, STREAM_PAUSED, bound_seconds=bound_seconds)
            _owned_live(api, api.get_stream(gcp.region, stream), path, expected)
        echo(f"DELETE Datastream stream {stream}")
        operation = api.delete_stream(gcp.region, stream)
        if operation is not None:
            state, detail = api.wait_operation(DATASTREAM, operation, bound_seconds=bound_seconds)
            if state != "Succeeded":
                raise GcpSetupError(f"the stream {stream} was not deleted: {state}: {detail}")
        removed.append(f"Datastream stream {stream}")
    for profile in profiles:
        current = api.get_connection_profile(gcp.region, profile)
        if current is None:
            continue
        _owned_live(api, current, api.connection_profile_path(gcp.region, profile), expected)
        echo(f"DELETE Datastream connection profile {profile}")
        operation = api.delete_connection_profile(gcp.region, profile)
        if operation is not None:
            state, detail = api.wait_operation(DATASTREAM, operation, bound_seconds=bound_seconds)
            if state != "Succeeded":
                raise GcpSetupError(f"the connection profile {profile} was not deleted: {state}: "
                                    f"{detail}")
        removed.append(f"Datastream connection profile {profile}")
    return removed


def remove_lanes(
    api: GcpClient, manifest: DemoManifest, *,
    echo: Callable[[str], None] = lambda line: print(line, flush=True),
    bound_seconds: float = COPY_DELETE_BOUND_SECONDS,
    sleep: Callable[[float], None] = time.sleep,
    clock: Callable[[], float] = time.monotonic,
) -> list[str]:
    """Rounds 4 and 6's movers, which Terraform never made: every Serverless Spark batch of the
    run, records included, and Round 6's stream and its two connection profiles. Idempotent: what
    is gone is skipped. Returns what was removed, in the uninstall's words.

    The batches still going are cancelled first, so nothing bills while the stream goes, and their
    records are deleted last, once each has ended (`cancel_batches`, `remove_stream`,
    `delete_batches`). Both are found whether or not their lane sealed: a lane's setup submits its
    proof batch and makes its stream before it seals.
    """

    gcp = manifest.gcp
    if gcp is None:
        return []
    if getattr(api, "project", None) != gcp.project_id:
        raise GcpSetupError("The lane client is for a different project")
    batches = cancel_batches(api, gcp.region, manifest.run_id, echo=echo)
    removed = remove_stream(api, gcp, run_id=manifest.run_id, owner=manifest.owner,
                            echo=echo, bound_seconds=bound_seconds)
    return [*removed, *delete_batches(api, gcp.region, batches, run_id=manifest.run_id,
                                      echo=echo, sleep=sleep, clock=clock)]


def sealed_prefix(manifest: DemoManifest) -> str | None:
    """Recover a legacy prefix from independent sealed names, never state or today's shell."""

    gcp, stable_id = manifest.gcp, manifest.installation_id
    if (not stable_id or gcp is None or gcp.network != gcp.bucket
            or not {"r2", "r3"} <= gcp.clusters.keys()):
        return None
    suffix = f"-{manifest.run_id[:8]}-{_slug(stable_id, 'app')}-app"
    prefix = gcp.network.removesuffix(suffix)
    # A valid longer prefix can truncate to a trailing hyphen at character twelve.
    if (not gcp.network.endswith(suffix) or not 3 <= len(prefix) <= 12 or "--" in prefix
            or (len(prefix) < 12 and prefix.endswith("-"))):
        return None
    inferred = infra_cluster_names(manifest.run_id, stable_id, name_prefix=prefix)
    if any(seal.cluster != inferred[key] for key, seal in gcp.clusters.items()):
        return None
    # Terraform uses only the first 12 characters, but the whole input must be valid
    # (no trailing hyphen). Use the original default when it yields the same names.
    if prefix == INFRA_NAME_PREFIX[:12]:
        return INFRA_NAME_PREFIX
    return prefix + "x" if prefix.endswith("-") else prefix


def _clusters_from_first_seal(manifest: DemoManifest) -> dict[str, str] | None:
    prefix = sealed_prefix(manifest)
    if prefix is None:
        return None
    return infra_cluster_names(manifest.run_id, manifest.installation_id, name_prefix=prefix)


def _manifest_rounds(manifest: DemoManifest, variables: Mapping[str, Any]) -> dict[str, str]:
    gcp = manifest.gcp
    assert gcp is not None
    rounds = _infra_clusters(manifest.run_id, manifest.installation_id, gcp.project_id, gcp.region,
                             variables)
    inferred = _clusters_from_first_seal(manifest)
    if inferred is not None:
        if "name_prefix" in variables and inferred != rounds:
            raise GcpSetupError("Terraform's name_prefix differs from the first seal")
        rounds = inferred
    return rounds


def run_clusters(
    manifest: DemoManifest, *, variables: Mapping[str, Any] | None = None,
) -> frozenset[str]:
    """Every cluster a backup can name, including copies and restore proofs.

    The second apply can stand r4, r5 and r6 before `install_lanes` replaces the first seal.
    Include Terraform's exact IDs from the installation's immutable identity alongside the seal.
    This works even after repeated destroys have emptied *both* state files. Older generations
    could inherit TF_VAR_name_prefix without recording it in their variables.
    """

    gcp = manifest.gcp
    if gcp is None:
        return frozenset()
    rounds = _manifest_rounds(manifest, variables or {})
    sealed = {seal.cluster for seal in gcp.clusters.values()}
    round5 = getattr(manifest, "round5_gcp", None)
    if round5 is not None:
        sealed.add(round5.cluster)
    return frozenset({*sealed, *rounds.values(), *restore_proofs(manifest), *copy_names(manifest)})


def _created(backup: Mapping[str, Any]) -> datetime:
    value = str(backup.get("createTime") or "")
    try:
        moment = datetime.fromisoformat(value.replace("Z", "+00:00"))
    except ValueError:
        return datetime.min.replace(tzinfo=UTC)
    return moment if moment.tzinfo else moment.replace(tzinfo=UTC)


def run_backups(
    api: GcpClient, manifest: DemoManifest, *, clusters: frozenset[str] | None = None,
) -> list[dict[str, Any]]:
    """The installation's AlloyDB backups in its region, newest first.

    A backup "exists independently of its source cluster, so you can restore from it even after
    that cluster is deleted" (Google's AlloyDB backup overview), and two kinds of the run's are
    left when its clusters go: the daily automated backups, which `infra/gcp/alloydb.tf` labels
    with the run, and AlloyDB's own continuous backups, which carry no label at all (the first live
    install held seven of the one and five of the other, 2026-11-11). So a backup is the
    installation's when it carries the run's label or was taken of one of its clusters, by name
    (`run_clusters`). Another run's, or a stranger's, is neither.
    """

    gcp = manifest.gcp
    if gcp is None:
        return []
    if getattr(api, "project", None) != gcp.project_id:
        raise GcpSetupError("The backup client is for a different project")
    return backups_of(api, gcp.region, manifest.run_id,
                      run_clusters(manifest) if clusters is None else clusters,
                      owner=manifest.owner)


def _backup_name(api: GcpClient, region: str, backup: Mapping[str, Any]) -> str:
    name = _live_path(api, backup.get("name"))
    source = _live_path(api, backup.get("clusterName"))
    labels = backup.get("labels", {})
    if (not isinstance(name, str) or not re.fullmatch("[a-z][a-z0-9-]{0,62}", _short(name))
            or name != api.backup_path(region, _short(name))
            or (source is not None and (not isinstance(source, str)
                                        or not re.fullmatch("[a-z][a-z0-9-]{0,62}", _short(source))
                                        or source != api.cluster_path(region, _short(source))))):
        raise GcpSetupError("AlloyDB returned a backup without an exact project/region name")
    if (not isinstance(labels, dict) or "error" in backup
            or labels.get(MANAGED_BY_LABEL, MANAGED_BY) not in (MANAGED_BY, "release-bar")):
        raise GcpSetupError("Cannot verify ownership of AlloyDB backup")
    return _short(name)


class _RunBackups(list[dict[str, Any]]):
    """The selection made by backups_of, including the authority for unlabeled backups."""

    def __init__(self, run_id: str, sources: set[str]) -> None:
        super().__init__()
        self.run_id = run_id
        self.sources = frozenset(sources)

    def owns(self, api: GcpClient, item: Mapping[str, Any]) -> bool:
        labels = item.get("labels", {})
        if RUN_LABEL in labels:
            return labels[RUN_LABEL] == self.run_id
        return _live_path(api, item.get("clusterName")) in self.sources


def backups_of(
    api: GcpClient, region: str, run_id: str, clusters: Iterable[str], *, owner: str = "",
) -> list[dict[str, Any]]:
    """The run's AlloyDB backups in `region`, newest first: each one that carries the run's label
    or was taken of one of `clusters`, by name (`run_backups` says why both)."""

    # A different run's explicit label beats a reused name. Never strip another project or
    # region off a cluster name to establish ownership, or off a backup name to issue a delete.
    mine = _RunBackups(run_id, {api.cluster_path(region, cluster) for cluster in clusters})
    for backup in api.list_backups(region):
        labels = backup.get("labels", {})
        if (not isinstance(labels, dict) or not backup.get("name") or "error" in backup
                or (RUN_LABEL in labels and (not isinstance(labels[RUN_LABEL], str)
                                             or not labels[RUN_LABEL]))
                or (RUN_LABEL not in labels and not isinstance(backup.get("clusterName"), str))):
            raise GcpSetupError("AlloyDB returned a backup with an unverified identity")
        if not mine.owns(api, backup):
            continue
        _backup_name(api, region, backup)
        if owner and labels.get("owner", label_value(owner)) != label_value(owner):
            raise GcpSetupError("AlloyDB backup carries a different owner")
        mine.append(backup)
    mine.sort(key=_created, reverse=True)
    return mine


def _backup_gone(
    api: GcpClient, region: str, backup: str, operation: Mapping[str, Any] | None, *,
    bound_seconds: float, echo: Callable[[str], None],
) -> bool:
    """Whether `backup` is gone once its delete's `operation` (None: it was gone already) ends: a
    delete that failed or ran out of time is gone if a read of the backup answers 404. A read that
    fails proves nothing, so the backup is not called gone."""

    if operation is None:
        return True
    state, detail = api.wait_operation(ALLOYDB, operation, bound_seconds=bound_seconds)
    if state == "Succeeded":
        return True
    try:
        if api.get_backup(region, backup) is None:
            return True
    except GcpError:
        pass  # unconfirmed, so not gone; ALL GONE reads it again
    if state == "Failed":
        code, message = _error_of(detail)
        echo(f"WARN  AlloyDB backup {backup} was not deleted: {code or state}: {message}")
    else:
        echo(f"WARN  AlloyDB backup {backup} was still being deleted after "
             f"{bound_seconds:.0f}s")
    return False


def delete_backups(
    api: GcpClient, manifest: DemoManifest, *,
    clusters: frozenset[str] | None = None,
    bound_seconds: float = BACKUP_DELETE_BOUND_SECONDS,
    echo: Callable[[str], None] = lambda line: print(line, flush=True),
) -> list[str]:
    """Delete every backup of the installation (`run_backups`) and wait for each; returns the
    names of those gone.

    This goes after the clusters are destroyed and the copies deleted, so no cluster stands whose
    policies could take another. Automated and continuous backups are incremental, and Google
    refuses to delete one a later backup still needs ("in a chain of incremental backups, you must
    delete the newest one before deleting the one before it"), so each cluster's go newest first,
    each delete waited out before the next of that cluster is sent, while the clusters' chains go
    side by side. A backup already gone (404 on its delete, or on a read after one that did not
    finish) is gone. One Google keeps is named in a WARN line and the rest still go: ALL GONE then
    lists the run's backups again by the same rule, and counts each one that stands
    (`standing_after_destroy`).
    """

    gcp = manifest.gcp
    if gcp is None:
        return []
    return delete_listed_backups(api, gcp.region, run_backups(api, manifest, clusters=clusters),
                                 bound_seconds=bound_seconds, echo=echo)


def delete_listed_backups(
    api: GcpClient, region: str, backups: Iterable[Mapping[str, Any]], *,
    bound_seconds: float = BACKUP_DELETE_BOUND_SECONDS,
    echo: Callable[[str], None] = lambda line: print(line, flush=True),
) -> list[str]:
    """Consume the original `backups_of` selection, never a raw list without its run and sources.
    Each cluster's chain goes newest first, the chains side by side. Return the names gone."""

    def identity(item: Mapping[str, Any]) -> dict[str, Any]:
        name = _backup_name(api, region, item)
        if (not isinstance(backups, _RunBackups) or not backups.owns(api, item)
                or not item.get("clusterName") or not item.get("uid")
                or any(not isinstance(item[key], str) or not item[key].strip()
                       for key in ("uid", "clusterUid", "etag") if key in item)):
            raise GcpSetupError("AlloyDB backup is not a verified backups_of selection")
        return {"name": name, "uid": item["uid"], "labels": dict(item.get("labels", {})),
                "clusterName": _live_path(api, item["clusterName"]),
                "clusterUid": item.get("clusterUid"), "createTime": item.get("createTime"),
                "type": item.get("type")}

    def read_owned(listed: Mapping[str, Any]) -> Mapping[str, Any] | None:
        name = listed["name"]
        try:
            live = api.get_backup(region, name)
            if live is None:
                return None
            if identity(live) != listed:
                raise GcpSetupError(f"AlloyDB backup {name} changed identity; not deleting")
        except GcpError as error:
            # An unreadable identity must stop cleanup, not become a refused-delete warning.
            raise GcpSetupError(f"Cannot verify AlloyDB backup {name}: {error}") from error
        echo(f"DELETE AlloyDB backup {name}")
        return live

    # Pin the selection before any chain starts. Only the etag may be refreshed on a retry.
    chains: dict[str, list[Mapping[str, Any]]] = {}
    for item in backups:
        listed = identity(item)
        chains.setdefault(_short(listed["clusterName"]), []).append(listed)
    gone: list[str] = []
    while any(chains.values()):
        started: list[tuple[str, dict[str, Any] | None]] = []
        for cluster in sorted(chains):
            if not chains[cluster]:
                continue
            listed = chains[cluster].pop(0)
            backup = listed["name"]
            try:
                operation = api.delete_backup(region, backup, bound_seconds=bound_seconds,
                                              verify=lambda item=listed: read_owned(item))
                started.append((backup, operation))
            except GcpError as error:
                echo(f"WARN  AlloyDB {error}")  # "backup <name> was not deleted: <Google's words>"
        for backup, operation in started:
            if _backup_gone(api, region, backup, operation, bound_seconds=bound_seconds,
                            echo=echo):
                gone.append(backup)
    return gone


def _databricks(profile: str, *args: str, timeout: float = 900) -> subprocess.CompletedProcess[str]:
    return subprocess.run(["databricks", *args, "-p", profile, "-o", "json"],
                          capture_output=True, text=True, timeout=timeout, check=False)


def _tail(result: subprocess.CompletedProcess[str], lines: int = 12) -> str:
    text = f"{result.stdout or ''}\n{result.stderr or ''}".strip().splitlines()
    return "\n".join(text[-lines:])


#: What the SDK and the Databricks CLI say, in any of their words, about an object that isn't
#: there (`scripts/release_bar/gcp_gone.py` reads the CLI's answers by the same words).
_ABSENT_MARKERS = ("notfound", "not found", "does not exist", "doesn't exist",
                   "resourcedoesnotexist", "resource_does_not_exist")
_AMBIGUOUS_ABSENCE = (
    "permission", "forbidden", "unauthorized", "not authorized", "unauthenticated",
    "access denied", "have access", "no access", "cannot access", "cannot be accessed",
    "not accessible", "not allowed", "privilege", "profile ", "default auth", "no api found",
)


def databricks_absent(
    text: str, *, not_found: bool = False, job_id: str | None = None,
) -> bool:
    """An ambiguous 404 is not proof of absence, even when the SDK mapped it to NotFound."""

    detail = " ".join(text.casefold().split())
    if any(marker in detail for marker in _AMBIGUOUS_ABSENCE):
        return False
    # "not found or ..." can deliberately hide the existence of an inaccessible object.
    if re.search(r"(?:not found|does not exist|doesn't exist) or (?!is deleted\b)", detail):
        return False
    if job_id is not None:
        # The SDK can remap a Jobs 400 to NotFound. Never accept another ID's absence.
        job = re.search(r"\bjob (?:with id |id )?([0-9]+)\b", detail)
        if job and job[1] != job_id:
            return False
        if not job and not not_found and "resource_does_not_exist" not in detail:
            return False
    return not_found or any(marker in detail for marker in _ABSENT_MARKERS)


def _later_records(generation: Generation) -> dict[Path, str]:
    """Files produced only after setup has written the GCP manifest."""

    paths = {
        generation.app_record: "App's record",
        _source_record(generation): "App source record",
        generation.restore_proof: "restore proof's record",
        generation.root / "round6-backfill.json": "Round 6 backfill record",
        generation.root / "runner-refresh.json": "runner refresh record",
    }
    return {path: what for path, what in paths.items() if _generation_file(path)}


def read_app_record(manifest: DemoManifest, generation: Generation) -> dict[str, Any]:
    """No App record is normal only before setup sealed an App principal on either round."""

    later = _later_records(generation)
    record = gcp_lifecycle._app_record(generation, None)
    sealed = {seal.app_service_principal_client_id
              for seal in (manifest.round4, manifest.round6) if seal is not None}
    deployed = bool(manifest.round5_gcp or later.keys() - {generation.app_record})
    if not record:
        if sealed or deployed:
            raise GcpSetupError("Missing app.json for a sealed App; restore the original record")
        return {}
    if (sealed and sealed != {record.get("client_id")}) or (
            not record.get("created") and deployed):
        raise GcpSetupError("app.json and the round seals disagree on the App client ID")
    return record


def app_client_id(name: str, live: Any) -> str:
    """A malformed successful GET proves neither absence nor a different App's identity."""

    client = live.get("service_principal_client_id") if isinstance(live, dict) else None
    if (not isinstance(client, str) or not re.fullmatch(r"\S+", client)
            or "error_code" in live or live.get("name") != name):
        raise GcpSetupError(f"Could not verify the identity of Databricks App {name}")
    return client


def _live_app(profile: str, name: str, *, final_check: bool = False) -> dict[str, Any] | None:
    """None only for the Apps API's explicit missing-App response, as in setup."""

    try:
        live = _databricks(profile, "apps", "get", name)
        if live.returncode == 0:
            payload = json.loads(live.stdout or "")
            app_client_id(name, payload)
            return payload
    except (OSError, subprocess.SubprocessError, ValueError) as error:
        raise GcpSetupError(f"Could not verify Databricks App {name} "
                            f"({type(error).__name__})") from error
    if gcp_lifecycle._app_not_found(live, name):
        return None
    action = "cleanup stopped" if final_check else "nothing was removed"
    detail = lifecycle._redact_databricks_secrets(_tail(live, 3))
    raise GcpSetupError(f"could not read the Databricks App {name}, so it may still stand; "
                        f"{action}: {detail}")


def _source_record(generation: Generation) -> Path:
    return generation.root / "app-source.json"


def app_source_path(manifest: DemoManifest, name: str) -> str:
    """The deployment destination, never a path selected by the live App."""

    user = manifest.databricks.user
    if (user in (".", "..") or not re.fullmatch(r"[^/\\%\s\x00-\x1f]+", user)
            or not re.fullmatch(r"[a-z0-9][a-z0-9-]*", name)):
        raise GcpSetupError("Cannot verify the Databricks App source path")
    return f"/Workspace/Users/{user}/{name}"


def _value(item: Any, key: str) -> Any:
    return item.get(key) if isinstance(item, Mapping) else getattr(item, key, None)


def _workspace_path(path: Any) -> str:
    # The Workspace API may omit the /Workspace alias from its answer.
    if not isinstance(path, str):
        raise GcpSetupError("Invalid workspace path for the App source")
    return f"/Workspace{path}" if path.startswith("/Users/") else path


def _source_kind(item: Any) -> str:
    kind = _value(item, "object_type")
    return getattr(kind, "value", kind)


def _source_present(workspace: Any, source: str) -> bool:
    try:
        status = workspace.workspace.get_status(source)
    except Exception as error:
        if _absent(error):
            return False
        raise GcpSetupError("Could not verify the Databricks App source") from error
    if (_source_kind(status) != "DIRECTORY" or _value(status, "error_code")
            or _workspace_path(_value(status, "path")) != source):
        raise GcpSetupError("Could not verify the Databricks App source directory")
    return True


def _source_tree(workspace: Any, source: str) -> tuple[set[str], set[str]]:
    """Validate every child before following a directory. Never traverse a repo or a link."""

    files, folders = set(), set()
    pending = [source]
    while pending:
        parent = pending.pop()
        for item in workspace.workspace.list(parent):
            path = _workspace_path(_value(item, "path"))
            directory, _, name = path.rpartition("/")
            relative = path.removeprefix(f"{source}/")
            if (directory != parent or name in ("", ".", "..") or re.search(r"[%\\\x00-\x1f]", name)
                    or relative in files or relative in folders or _value(item, "error_code")):
                raise GcpSetupError("Unexpected child in the Databricks App source")
            if _source_kind(item) == "FILE":
                files.add(relative)
            elif _source_kind(item) == "DIRECTORY":
                folders.add(relative)
                pending.append(path)
            else:
                raise GcpSetupError("Unexpected object in the Databricks App source")
    return files, folders


def _legacy_source_hashes(
    workspace: Any, source: str, manifest: DemoManifest, files: set[str],
) -> dict[str, str]:
    """Older deploys wrote a build stamp but no per-file receipt. Require the original build.

    A stamp or a familiar top-level directory alone cannot authorize a recursive delete.
    Restrict the comparison to tracked paths (including the staged GCP app.yaml) and the
    generated frontend gcp_deploy explicitly syncs. Never use a remote path as a local glob.
    """

    from .gcp_deploy import build_stamp

    if not {"app.yaml", "build-info.json", "frontend/dist/index.html"} <= files:
        raise GcpSetupError("Unverified Databricks App source; verify the folder before retrying")
    with workspace.workspace.download(f"{source}/build-info.json") as stream:
        stamp = stream.read(4097)
    if len(stamp) > 4096:
        raise GcpSetupError("Invalid Databricks App source build stamp")
    saved = json.loads(stamp, object_pairs_hook=_unique_object)
    local = build_stamp()
    if (not isinstance(saved, dict) or not local or set(saved) != set(local)
            or saved["commit"] != local["commit"] or saved["dirty"] is not local["dirty"]
            or not manifest.created_at <= datetime.fromisoformat(saved["deployed_at"])
            <= datetime.fromisoformat(local["deployed_at"])):
        raise GcpSetupError("Cannot match the Databricks App source to this installation's build")
    tracked = subprocess.run(["git", "ls-files", "-z"], cwd=PROJECT_ROOT, capture_output=True,
                             text=True, check=True, timeout=60)
    known = set(tracked.stdout.split("\0")) - {"app.azure.yaml", "app.gcp.yaml"}
    hashes = {"build-info.json": hashlib.sha256(stamp).hexdigest()}
    for name in files - hashes.keys():
        if (any(part.startswith((".anti-demo", ".env")) for part in name.split("/"))
                or (name not in known and not re.fullmatch(
                    r"frontend/dist/(?:(?:index|music)\.html|assets/[\w.-]+)", name))):
            raise GcpSetupError("Unrecognized file in the Databricks App source; not deleting")
        path = PROJECT_ROOT / ("app.gcp.yaml" if name == "app.yaml" else name)
        if path.resolve(strict=True) != path or not path.is_file():
            raise GcpSetupError("Cannot verify the original Databricks App source files")
        with path.open("rb") as stream:
            hashes[name] = hashlib.file_digest(stream, "sha256").hexdigest()
    return hashes


def _remove_app_source(
    workspace: Any, generation: Generation, manifest: DemoManifest, record: Mapping[str, Any],
    source: str, *, verify_only: bool = False, active: dict[str, Any] | None = None,
) -> bool:
    """Before App deletion, verify and seal only. Once it is gone, recheck before each delete."""

    if not _source_present(workspace, source):
        return False
    identity = {"installation_id": manifest.installation_id, "run_id": manifest.run_id,
                "name": record["name"], "client_id": record["client_id"], "path": source}
    receipt = _source_record(generation)
    try:
        files, folders = _source_tree(workspace, source)
        legacy = not _generation_file(receipt)
        if legacy:
            # Setup cannot have synced a tree before its restore proof was recorded.
            if not _generation_file(generation.restore_proof):
                raise GcpSetupError("Unverified App source before deployment; not deleting")
            if active is not None:
                # An interrupted v1.4.0 upgrade can already have a different checkout.
                from .gcp_deploy import _snapshot_hashes

                hashes = _snapshot_hashes(workspace, source, active, files)
            else:
                hashes = _legacy_source_hashes(workspace, source, manifest, files)
        else:
            saved = json.loads(receipt.read_text(encoding="utf-8"),
                               object_pairs_hook=_unique_object)
            if (not isinstance(saved, dict) or any(saved.get(k) != v for k, v in identity.items())
                    or not isinstance(saved.get("files"), dict) or not saved["files"]):
                raise GcpSetupError("The App source record does not match this installation")
            hashes = saved["files"]
            for name, digest in hashes.items():
                if ({"", ".", ".."}.intersection(name.split("/")) or "\\" in name
                        or not isinstance(digest, str) or not re.fullmatch("[0-9a-f]{64}", digest)):
                    raise GcpSetupError("Invalid Databricks App source record")
        allowed = {str(parent) for name in hashes for parent in Path(name).parents}
        if not files <= hashes.keys() or not folders <= allowed:
            raise GcpSetupError("Unexpected contents in the Databricks App source; not deleting")

        def verify(name: str) -> None:
            digest = hashlib.sha256()
            with workspace.workspace.download(f"{source}/{name}") as stream:
                while chunk := stream.read(1024 * 1024):
                    digest.update(chunk)
            if digest.hexdigest() != hashes[name]:
                raise GcpSetupError("Databricks App source contents changed; not deleting")

        if legacy or verify_only:
            for name in files:
                verify(name)
        if verify_only and _source_tree(workspace, source) != (files, folders):
            raise GcpSetupError("Databricks App source changed during verification")
        if verify_only and active is not None:
            # The comparison can take hundreds of downloads. Still the same App and snapshot?
            current = _live_app(manifest.databricks.profile, record["name"])
            if (not current or current["service_principal_client_id"] != record["client_id"]
                    or current.get("pending_deployment") is not None
                    or current.get("active_deployment") != active):
                raise GcpSetupError("Databricks App changed during source verification")
        if legacy:
            # App deletion loses the snapshot. A retry must be safe even without the build stamp.
            _generation_file(receipt.with_suffix(receipt.suffix + ".tmp"))
            gcp_lifecycle._private(receipt, json.dumps({**identity, "files": hashes}) + "\n")
        if verify_only:
            return True
        print(f"DELETE Databricks App source {source}", flush=True)
        for name in sorted(files):
            verify(name)
            workspace.workspace.delete(f"{source}/{name}", recursive=False)
        for folder in sorted(folders, key=lambda path: path.count("/"), reverse=True):
            workspace.workspace.delete(f"{source}/{folder}", recursive=False)
        workspace.workspace.delete(source, recursive=False)
    except GcpSetupError:
        raise
    except Exception as error:
        raise GcpSetupError("Could not verify or remove the Databricks App source; "
                            "check the original deployment before retrying") from error
    if _source_present(workspace, source):
        raise GcpSetupError("Databricks App source survived deletion; not ALL GONE")
    return True


def _project(workspace: Any, identity: Any, project: str) -> Any:
    """Use a typed lookup: a CLI 'profile not found' is not a missing Lakebase project."""

    path = f"projects/{project}"
    live = workspace.postgres.get_project(path)
    uid = _value(live, "uid")
    if (_value(live, "name") != path or _value(live, "error_code")
            or _value(live, "project_id") not in (None, project)
            or _value(_value(live, "status"), "project_id") not in (None, project)):
        raise GcpSetupError(f"Cannot verify the identity of Lakebase project {project}")
    if identity.round_environments is not None:
        seals = [env.lakebase for env in identity.round_environments.values()]
        seals.append(identity.coordination_lakebase)
        if not uid or not any(seal and (seal.project_id, seal.project_uid) == (project, uid)
                              for seal in seals):
            raise GcpSetupError(f"Lakebase project {project} UID differs from its seal")
    return live


def _project_ids(manifest: DemoManifest) -> list[str]:
    """The installation's seven Lakebase projects, whether or not it got as far as sealing them.

    An install that stopped before its seals has still made some, under IDs derived from its
    installation ID, as AWS's and Azure's cleanups derive them. Reading the seals alone would leave
    them standing and still say ALL GONE.
    """

    if manifest.round_environments is None and manifest.installation_id is None:
        return []
    return [*(lifecycle._round_lakebase_binding(manifest, number).project_id
              for number in range(1, 7)),
            lifecycle._coordination_lakebase_binding(manifest).project_id]


@dataclass(frozen=True)
class Round4Object:
    """An exact workspace lookup shared by removal and the independent release census."""

    kind: str
    name: str
    path: str
    sealed: bool

    @property
    def label(self) -> str:
        return f"Round 4 {self.kind} {self.name}"

    @property
    def job_search(self) -> bool:
        return self.kind == "repair job" and not self.sealed

    def present(self, payload: Any) -> bool:
        """Only a complete, successful list can prove that an unsealed job is absent."""

        if not isinstance(payload, dict) or "error_code" in payload:
            raise GcpSetupError(f"Invalid response for {self.label}")
        if not self.job_search:
            return True
        jobs = payload.get("jobs", [])
        if (not isinstance(jobs, list) or payload.get("next_page_token") or payload.get("has_more")
                or ("jobs" not in payload and payload.keys() - {"has_more"})):
            raise GcpSetupError(f"Incomplete list for {self.label}")
        for job in jobs:
            settings = job.get("settings") if isinstance(job, dict) else None
            if not isinstance(settings, dict) or not settings.get("name"):
                raise GcpSetupError(f"Invalid job in the list for {self.label}")
            if settings["name"] == self.name:
                return True
        return False


def round4_objects(manifest: DemoManifest) -> tuple[Round4Object, ...]:
    """The repair notebook and job are created *before* Round 4 is sealed. The job name uses
    just eight characters of the installation ID: a candidate blocks ALL GONE, not proof enough
    to delete. Without a pipeline ID the synced table is the lookup for its Managed Sync lane."""

    sealed = manifest.round4
    job_name, notebook = lifecycle.round4_source_repair_identity(manifest)
    folder = notebook.rsplit("/", 1)[0]
    job_id = sealed.source_repair_job_id if sealed else ""
    if job_id and not re.fullmatch(r"[0-9]+", job_id):
        raise GcpSetupError("Round 4 repair job ID is not an integer")
    if sealed:
        pipeline = sealed.pipeline_id
        sync = Round4Object("pipeline", pipeline, f"/api/2.0/pipelines/{quote(pipeline, safe='')}",
                            True)
    else:
        catalog = uc_object_names(manifest)["catalog"]
        schema = f"anti_demo_online_{manifest.run_id.replace('-', '_')}"
        table = f"{catalog}.{schema}.{lifecycle.ROUND4_SYNCED_TABLE}"
        sync = Round4Object("synced table", table,
                            f"/api/2.0/postgres/synced_tables/{quote(table, safe='')}", False)
    job_path = (f"/api/2.1/jobs/get?job_id={quote(job_id, safe='')}" if job_id else
                f"/api/2.1/jobs/list?name={quote(job_name, safe='')}&limit=25")
    return (
        sync,
        Round4Object("repair job", job_id or job_name, job_path, bool(job_id)),
        Round4Object("repair folder", folder,
                     f"/api/2.0/workspace/get-status?path={quote(folder, safe='')}", bool(job_id)),
    )


def _round4_standing(
    workspace: Any, objects: tuple[Round4Object, ...],
) -> dict[Round4Object, dict[str, Any]]:
    from databricks.sdk.errors import BadRequest, NotFound

    found = {}
    for item in objects:
        try:
            # The typed SDK pipeline response drops the managed sink needed for verification.
            payload = workspace.api_client.do("GET", item.path)
        except Exception as error:
            # Jobs can return a 400 for a deleted job ID. A failed *list* never means empty.
            detail = f"{getattr(error, 'error_code', '') or ''} {error}"
            job_id = item.name if item.kind == "repair job" else None
            not_found = isinstance(error, NotFound)
            if (not item.job_search
                    and (_absent(error) or (job_id is not None and isinstance(error, BadRequest)))
                    and databricks_absent(detail, not_found=not_found, job_id=job_id)):
                continue
            raise GcpSetupError(
                f"Could not verify {item.label} ({type(error).__name__})") from error
        if item.present(payload):
            found[item] = payload
    return found


def _is_principal(identity: Any, principal: str) -> bool:
    """As in _ensure_round4_source_repair_job: user email or service principal application ID."""

    field = "user_name" if "@" in principal else "service_principal_name"
    return isinstance(identity, dict) and {
        key: identity[key] for key in ("user_name", "service_principal_name", "group_name")
        if identity.get(key) is not None
    } == {field: principal}


def _verify_repair_job(
    workspace: Any, live: dict[str, Any], *, job_id: str, name: str, notebook: str, principal: str,
) -> None:
    """Creator and run-as are not proof of current ownership. Only a direct IS_OWNER is."""

    settings = live.get("settings")
    tasks = settings.get("tasks") if isinstance(settings, dict) else None
    task = tasks[0] if isinstance(tasks, list) and len(tasks) == 1 else None
    source = task.get("notebook_task") if isinstance(task, dict) else None
    # Older responses can omit defaults: the creator/owner runs the job and a notebook
    # without a Git source is a workspace notebook. Reject any conflicting explicit value.
    if (str(live.get("job_id")) != job_id or live.get("creator_user_name") != principal
            or live.get("next_page_token") or live.get("has_more")
            or live.get("run_as_user_name", principal) != principal
            or not isinstance(settings, dict) or settings.get("name") != name
            or ("run_as" in settings and not _is_principal(settings["run_as"], principal))
            or settings.get("max_concurrent_runs", 1) != 1 or settings.get("parameters")
            or settings.get("git_source") or not isinstance(task, dict)
            or task.get("task_key") != "repair_exact_round4_source"
            or not isinstance(source, dict) or source.get("notebook_path") != notebook
            or source.get("source", "WORKSPACE") != "WORKSPACE" or source.get("base_parameters")):
        raise GcpSetupError("Cleanup refused: Round 4 repair job identity or contract changed")

    try:
        # GET /api/2.0/permissions/jobs/{id}. The App's CAN_MANAGE_RUN grant is not ownership.
        acl = workspace.jobs.get_permissions(job_id).as_dict()
    except Exception as error:
        raise GcpSetupError("Could not verify Round 4 repair job permissions") from error
    owners = [(entry, grant) for entry in acl.get("access_control_list", [])
              for grant in entry.get("all_permissions", [])
              if grant.get("permission_level") == "IS_OWNER"]
    if (acl.get("object_id", job_id) not in (job_id, f"/jobs/{job_id}")
            or len(owners) != 1 or not _is_principal(owners[0][0], principal)
            or owners[0][1].get("inherited", False) is not False
            or owners[0][1].get("inherited_from_object")):
        raise GcpSetupError("Cleanup refused: Round 4 repair job owner is not the setup principal")


def _verify_round4_workspace(
    manifest: DemoManifest, workspace: Any, found: Mapping[Round4Object, dict[str, Any]],
) -> str | None:
    """Return the single verified repair notebook, if present. Refuse unexpected children."""

    sealed = manifest.round4
    job_name, notebook = lifecycle.round4_source_repair_identity(manifest)
    repair = None
    for item, live in found.items():
        if not item.sealed or sealed is None:
            raise GcpSetupError(f"Cleanup refused: {item.label} is unsealed; ownership is "
                                "unknown. Verify it in the workspace before retrying.")
        if not manifest.databricks.user or sealed.setup_principal != manifest.databricks.user:
            raise GcpSetupError("Cleanup refused: Round 4 setup identity differs from the manifest")
        if item.kind == "pipeline":
            lifecycle._validate_round4_pipeline(
                live, pipeline_id=sealed.pipeline_id, synced_table_uid=sealed.synced_table_uid,
                setup_principal=sealed.setup_principal, names=lifecycle._round4_names(manifest))
        elif item.kind == "repair job":
            _verify_repair_job(workspace, live, job_id=item.name, name=job_name,
                               notebook=notebook, principal=sealed.setup_principal)
        elif item.kind == "repair folder":
            path = f"/api/2.0/workspace/list?path={quote(item.name, safe='')}"
            listing = workspace.api_client.do("GET", path)
            if (live.get("path") != item.name or live.get("object_type") != "DIRECTORY"
                    or not isinstance(listing, dict) or "error_code" in listing
                    or listing.get("next_page_token") or listing.get("has_more")
                    or ("objects" not in listing and listing.keys() - {"has_more"})
                    or not isinstance(listing.get("objects", []), list)
                    or len(listing.get("objects", [])) > 1
                    or any(not isinstance(child, dict) or child.get("path") != notebook
                           or child.get("object_type") != "NOTEBOOK"
                           for child in listing.get("objects", []))):
                raise GcpSetupError(f"Cleanup refused: unexpected contents in {item.label}")
            if listing.get("objects"):
                repair = notebook
    return repair


def _round4_schemas(
    manifest: DemoManifest, workspace: Any, names: dict[str, str],
) -> tuple[dict[str, str | None], gcp_lifecycle._Round4Source | None, bool]:
    """The source, sink and schemas can be absent independently on a retry. Never infer
    absence from a failed list or authorize a cascade by the schema's name alone."""

    sealed = manifest.round4
    assert sealed is not None and manifest.gcp is not None
    source = gcp_lifecycle._round4_source(
        manifest, workspace, names, {"bucket_prefixes": {"value": _BUCKET_PATHS}})
    sink = _get_or_none(lambda: workspace.tables.get(names["synced_table_id"]))
    if sink is not None:
        item = lifecycle._validate_round4_uc_object(
            sink.as_dict(), full_name=names["synced_table_id"],
            setup_principal=sealed.setup_principal, label="synced table")
        if item.get("pipeline_id") != sealed.pipeline_id:
            raise GcpSetupError("Round 4 UC sink belongs to another pipeline")
    catalog = names["catalog"]
    schemas = {}
    for key, expected in (("online_schema", [names["synced_table_id"]] if sink else []),
                          ("storage_schema", []),
                          ("source_schema", [names["source_table"]] if source else [])):
        full = f"{catalog}.{names[key]}"
        schema = _get_or_none(lambda full=full: workspace.schemas.get(full))
        if schema is None:
            if expected:
                raise GcpSetupError(f"Round 4 table has no verified schema {full}")
            continue
        info = lifecycle._validate_round4_uc_object(
            schema.as_dict(), full_name=full, setup_principal=sealed.setup_principal, label=key)
        bucket = f"gs://{manifest.gcp.bucket}/"
        properties = info.get("properties") or {}
        if (info.get("catalog_name", catalog) != catalog
                or info.get("name", names[key]) != names[key]
                or not isinstance(properties, Mapping)
                or properties.get("anti_demo_run_id", manifest.run_id) != manifest.run_id
                or any(info.get(k) and not str(info[k]).startswith(bucket)
                       for k in ("storage_root", "storage_location"))):
            raise GcpSetupError(f"Round 4 schema {full} conflicts with its catalog or bucket")
        tables = workspace.tables.list(catalog_name=catalog, schema_name=names[key])
        if [_value(table, "full_name") for table in tables] != expected:
            raise GcpSetupError(f"Round 4 schema {full} contains unexpected tables")
        schemas[full] = info.get("schema_id")
    return schemas, source, sink is not None


def _inspect_round4(
    manifest: DemoManifest, workspace: Any,
) -> tuple[dict[str, str], dict[str, str | None], gcp_lifecycle._Round4Source | None, bool]:
    """Only a live sync requires its project and branch. An orphan pipeline still needs its
    sealed sink definition and the setup principal's current, direct ownership grant."""

    sealed = manifest.round4
    assert sealed is not None
    names = lifecycle._round4_names(manifest)
    gcp_lifecycle._verify_round4_identity(manifest, names, sealed.warehouse_id)
    schemas, source, sink = _round4_schemas(manifest, workspace, names)
    sync = _get_or_none(lambda: workspace.postgres.get_synced_table(names["resource_name"]))
    if sync is None:
        if sink:
            raise GcpSetupError("Round 4 UC sink has no verified sync")
        gcp_lifecycle._owned_round4_pipeline(workspace, names, sealed)
    elif not sink or not gcp_lifecycle._verify_round4_reset(manifest, workspace, names, sealed):
        raise GcpSetupError("Round 4 sync and UC sink disagree")
    return names, schemas, source, sync is not None


def _remove_round4_data(manifest: DemoManifest, workspace: Any) -> None:
    sealed = manifest.round4
    assert sealed is not None
    names, schemas, source, sync = _inspect_round4(manifest, workspace)
    if sync:
        gcp_lifecycle._delete_round4_synced_table(
            workspace, sealed, echo=print, sleep=time.sleep, clock=time.monotonic)
    # Managed Sync can take minutes and can delete the pipeline itself. Verify again here.
    if gcp_lifecycle._owned_round4_pipeline(workspace, names, sealed):
        try:
            workspace.pipelines.delete(sealed.pipeline_id)
        except Exception as error:
            if not _absent(error):
                raise
        if gcp_lifecycle._owned_round4_pipeline(workspace, names, sealed):
            raise GcpSetupError("Round 4 pipeline is still in the workspace and still billing")
    remaining, current, sink = _round4_schemas(manifest, workspace, names)
    if (sink or current != source or not remaining.items() <= schemas.items()
            or _get_or_none(lambda: workspace.postgres.get_synced_table(
                names["resource_name"])) is not None):
        raise GcpSetupError("Round 4 sync survived or its UC targets changed; not deleting")
    if source is not None:
        workspace.tables.delete(names["source_table"])
    for full in remaining:
        workspace.schemas.delete(full, force=False)  # A late-arriving child blocks this delete.


def _remove_round4(
    manifest: DemoManifest, workspace: Any, objects: tuple[Round4Object, ...],
) -> None:
    found = _round4_standing(workspace, objects)
    _verify_round4_workspace(manifest, workspace, found)
    _remove_round4_data(manifest, workspace)
    for item in found:
        if item.kind not in ("repair job", "repair folder"):
            continue
        current = _round4_standing(workspace, (item,))
        if not current:
            continue
        repair = _verify_round4_workspace(manifest, workspace, current)
        # A new child arriving between the list and the delete must block folder deletion.
        kind = "jobs" if item.kind == "repair job" else "workspace"
        for name in ([repair, item.name] if repair else [item.name]):
            lifecycle._run(["databricks", kind, "delete", name, "-p", manifest.databricks.profile],
                           capture=True)


def terraform_environment(generation: Generation) -> dict[str, str]:
    """The destroy's environment: the clusters' password for Terraform's required ephemeral
    variable (never sent anywhere by a destroy), and automation mode."""

    password = (generation.admin_password.read_text(encoding="utf-8").strip()
                if generation.admin_password.exists() else "")
    # A CLI flag or a non-default workspace can redirect the local backend away from the
    # state we checked. No variable from today's shell is authoritative for a destroy.
    env = {key: value for key, value in os.environ.items()
           if not key.startswith(("TF_CLI_ARGS", "TF_VAR_"))}
    return {**env, "TF_VAR_alloydb_password": password or DESTROY_PASSWORD_PLACEHOLDER,
            "TF_WORKSPACE": "default", "TF_IN_AUTOMATION": "1"}


def destroy_infra(
    generation: Generation,
    *,
    guard: _StateGuard | None = None,
    run: Callable[..., subprocess.CompletedProcess[str]] = subprocess.run,
    sleep: Callable[[float], None] = time.sleep,
    echo: Callable[[str], None] = lambda line: print(line, flush=True),
) -> bool:
    """`terraform destroy` of `infra/gcp` from the generation's state and variables.

    Returns False when the generation holds no state (an install that stopped before its apply):
    there is nothing for Terraform to destroy, and the inventory still proves what stands. Asked
    again, up to `DESTROY_ATTEMPTS` times, only when every error is one a second run gets past.
    """

    if (guard is None and not _generation_file(generation.state)
            and not _generation_file(state_backup(generation))
            and not _generation_file(generation.manifest) and not generation.infra_digest.exists()):
        echo("SKIP  infra/gcp: no Terraform state in the generation, nothing to destroy")
        return False
    if guard is None:
        guard = _generation_guard(generation)
    _check_states(generation, guard)
    if not guard.has_state:
        echo("SKIP  infra/gcp: no Terraform state in the generation, nothing to destroy")
        return False
    environment = terraform_environment(generation)

    def terraform(*args: str, timeout: float) -> subprocess.CompletedProcess[str]:
        return run(["terraform", *args], cwd=TERRAFORM_ROOT, env=environment,
                   capture_output=True, text=True, timeout=timeout, check=False)

    init = terraform("init", "-input=false", "-no-color", "-reconfigure",
                     f"-backend-config=path={generation.state}", timeout=600)
    if init.returncode != 0:
        raise GcpSetupError(f"terraform init failed: {_tail(init)}")
    for attempt in range(1, DESTROY_ATTEMPTS + 1):
        _check_states(generation, guard)
        echo(f"DESTROY infra/gcp (attempt {attempt} of {DESTROY_ATTEMPTS})")
        result = terraform("destroy", "-input=false", "-no-color", "-auto-approve",
                           f"-var-file={generation.tfvars}", timeout=5400)
        if result.returncode == 0:
            _check_states(generation, guard, destroyed=True)
            return True
        log = f"{result.stdout}\n{result.stderr}"
        if attempt == DESTROY_ATTEMPTS or not _only_retryable(log):
            raise GcpSetupError(f"terraform destroy failed: {_tail(result)}")
        echo(f"WAIT  Google refused a delete another is holding up; destroying again in "
             f"{DESTROY_RETRY_SECONDS:.0f}s")
        sleep(DESTROY_RETRY_SECONDS)
    raise AssertionError("unreachable")


def _only_retryable(log: str) -> bool:
    """True when the run printed errors and every one names a refusal a second run gets past."""

    errors = re.split(r"(?m)^[│ ]*Error: ", log)[1:]
    return bool(errors) and all(DESTROY_RETRYABLE.search(error) for error in errors)


# --- Terraform identities shared by sealed and interrupted installations --------------------------

#: The installer's default for older generations without a prefix on record.
INFRA_NAME_PREFIX = gcp_lifecycle.INFRA_NAME_PREFIX
#: `infra/gcp/variables.tf`'s default `nat_address_count` for legacy installations.
#: Cloud NAT's addresses are ``<installation>-nat``, then ``-nat-2`` up to the count.
INFRA_NAT_ADDRESS_COUNT = gcp_lifecycle.INFRA_NAT_ADDRESS_COUNT
#: Every round `infra/gcp/locals.tf` names a cluster for (`all_round_keys`). A first apply that
#: stopped makes r2's and r3's at most; a backup of a cluster that never stood matches nothing.
INFRA_ROUND_KEYS = ("r2", "r3", "r4", "r5", "r6")
#: What a removal with no manifest needs that only the manifest seals, read where the installer got
#: it (`unsealed_settings`): the Databricks profile, the project until Terraform's variables hold
#: it, and the App's name, which names its secret scope.
UNSEALED_SETTINGS = ("DATABRICKS_PROFILE", "GCP_PROJECT", "DATABRICKS_APP_NAME")
#: One assignment in a shell env file, exported or not.
_ASSIGNMENT = re.compile(r"^\s*(?:export\s+)?(?P<name>[A-Za-z_][A-Za-z0-9_]*)=(?P<value>.*)$")


def _slug(stable_id: str, key: str) -> str:
    """`infra/gcp/locals.tf`'s slug: ``i`` and the first 20 hex digits of the SHA-256 of the
    installation's stable ID and a key."""

    return "i" + hashlib.sha256(f"{stable_id.strip()}:{key}".encode()).hexdigest()[:20]


def _name_stem(run_id: str, name_prefix: str) -> str:
    return f"{name_prefix[:12]}-{run_id[:8]}"


def infra_cluster_names(
    run_id: str, stable_id: str, *, name_prefix: str = INFRA_NAME_PREFIX
) -> dict[str, str]:
    """Each round's AlloyDB cluster ID as `infra/gcp/locals.tf` names it
    (`v7_round_resource_names`): ``<prefix, 12>-<run id, 8>-<slug>-<round>``."""

    stem = _name_stem(run_id, name_prefix)
    return {key: f"{stem}-{_slug(stable_id, key)}-{key}" for key in INFRA_ROUND_KEYS}


def _infra_clusters(
    run_id: str, installation_id: str | None, project: str, region: str,
    variables: Mapping[str, Any],
) -> dict[str, str]:
    """The variables can supply a prefix, never a different installation's identity."""

    expected = {"run_id": run_id, "installation_id": installation_id,
                "project": project, "region": region}
    for key, value in expected.items():
        if not value or variables.get(key, value) != value:
            raise GcpSetupError(f"Terraform's {key} does not match this installation; "
                                "ownership is unverified")
    if (not re.fullmatch(r"[a-z0-9][a-z0-9-]{1,22}[a-z0-9]", run_id) or "--" in run_id
            or not isinstance(installation_id, str)
            or not re.fullmatch(_INSTALLATION_ID_PATTERN, installation_id)):
        raise GcpSetupError("Invalid Terraform run_id or installation_id")
    prefix = variables.get("name_prefix", INFRA_NAME_PREFIX)
    if (not isinstance(prefix, str) or "--" in prefix
            or not re.fullmatch(r"[a-z][a-z0-9-]{1,22}[a-z0-9]", prefix)):
        raise GcpSetupError("Terraform's name_prefix is invalid; ownership is unverified")
    return infra_cluster_names(run_id, installation_id, name_prefix=prefix)


def infra_named_resources(
    run_id: str, stable_id: str, *, project: str, region: str,
    name_prefix: str = INFRA_NAME_PREFIX, nat_address_count: int = INFRA_NAT_ADDRESS_COUNT,
) -> tuple[NamedResource, ...]:
    """The unlabeled resources `infra/gcp` names from the run and installation IDs alone (its
    `installation_name` and `identity_slug`), as the inventory reads them by name: the network, its
    subnet, the Private Services Access range, the firewall rule, the router, every NAT address
    (`nat_address_count` of them), the bucket, and the runner's and the Spark batches' service
    accounts.

    A mirror of `locals.tf`, held to Terraform's own evaluation of it, and matched on 2026-11-11
    against every one of these names in the first live install's state; the NAT addresses after
    the first (``-nat-2`` on, 2026-11-12) are held to `network.tf`'s expression for them.
    """

    installation = f"{_name_stem(run_id, name_prefix)}-{_slug(stable_id, 'app')}-app"
    identity = _slug(stable_id, "identity")
    return (
        NamedResource("network", installation),
        NamedResource("subnetwork", f"{installation}-subnet", region),
        NamedResource("global_address", f"{installation}-psa"),
        NamedResource("firewall", f"{installation}-internal"),
        NamedResource("router", f"{installation}-router", region),
        NamedResource("address", f"{installation}-nat", region),
        *(NamedResource("address", f"{installation}-nat-{number}", region)
          for number in range(2, nat_address_count + 1)),
        NamedResource("bucket", installation),
        *(NamedResource("service_account", f"{identity}-{role}@{project}.iam.gserviceaccount.com")
          for role in ("runner", "spark")),
    )


def state_backup(generation: Generation) -> Path:
    """Terraform's copy of the state as it stood before its last run, beside the state: after a
    destroy, the one that still names what the destroy removed."""

    return generation.state.with_name(f"{generation.state.name}.backup")


def _unique_object(pairs: list[tuple[str, Any]]) -> dict[str, Any]:
    result = dict(pairs)
    if len(result) != len(pairs):
        raise ValueError("duplicate JSON field")
    return result


def _generation_file(path: Path) -> bool:
    """A broken link is not a missing file; never hand Terraform a redirected state."""

    if path.parent.is_symlink():
        raise GcpSetupError("The generation directory is a symbolic link; cleanup refused")
    try:
        mode = path.lstat().st_mode
    except FileNotFoundError:
        return False
    except OSError as error:
        raise GcpSetupError(f"Could not check generation file {path}") from error
    if not stat.S_ISREG(mode):
        raise GcpSetupError(f"{path} is not a regular generation file")
    return True


def _read_state(path: Path) -> dict[str, Any]:
    if not _generation_file(path):
        raise GcpSetupError(f"Missing Terraform state {path}; restore the original file")
    state = json.loads(path.read_text(encoding="utf-8"), object_pairs_hook=_unique_object)
    if (not isinstance(state, dict) or state.get("version", 4) != 4
            or not isinstance(state.get("version", 4), int)
            or not isinstance(state.get("serial", 0), int) or state.get("serial", 0) < 0
            or not isinstance(state.get("resources"), list)
            or not isinstance(state.get("outputs", {}), dict)):
        raise ValueError("it is not a Terraform v4 state")
    return state


def _managed(
    state: Mapping[str, Any], *, allowed: Iterable[str] | None = None,
) -> Iterable[tuple[str, str, Mapping[str, Any]]]:
    """All instances, including deposed and tainted objects. Data sources are never destroyed."""

    for resource in state["resources"]:
        if not isinstance(resource, dict) or not isinstance(resource.get("type"), str):
            raise ValueError("invalid Terraform resource")
        if resource.get("mode") == "data":
            continue
        provider = 'provider["registry.terraform.io/hashicorp/google"]'
        if (resource.get("mode", "managed") != "managed" or "module" in resource
                or not isinstance(resource.get("name"), str) or not resource["name"]
                or (allowed is not None and resource["type"] not in allowed)
                or resource.get("provider", provider) != provider
                or not isinstance(resource.get("instances"), list)):
            raise ValueError("unexpected Terraform provider, module or resource instances")
        for instance in resource["instances"]:
            if not isinstance(instance, dict) or not isinstance(instance.get("attributes"), dict):
                raise ValueError("invalid Terraform resource attributes")
            identity = instance.get("identity")
            if identity is not None and not isinstance(identity, dict):
                raise ValueError("invalid Terraform resource identity")
            yield resource["type"], resource["name"], instance


def _state_instances(path: Path) -> list[tuple[str, Mapping[str, Any]]]:
    if not _generation_file(path):
        return []
    return [(kind, instance["attributes"]) for kind, _, instance in _managed(_read_state(path))]


@dataclass(frozen=True)
class _Target:
    """One legal destroy target, not independent allowlists of names, parents and members."""

    block: str
    required: tuple[str, ...]
    fields: Mapping[str, str | tuple[str, ...]]
    index: str | int | None
    labels: Mapping[str, str]


def _blocks(attrs: Mapping[str, Any], key: str) -> list[dict[str, Any]]:
    blocks = attrs.get(key, [])
    if not isinstance(blocks, list) or not all(isinstance(block, dict) for block in blocks):
        raise ValueError(f"invalid Terraform {key} blocks")
    return blocks


class _StateGuard:
    """Mirror the destructive identities in infra/gcp, never learning targets from state.

    A partial apply need not hold every resource or every computed attribute. It must still
    identify *each* target, and every representation present must agree, including the provider
    ID, parent, for_each key and all three Google label maps. Copies/proofs are deliberately
    absent: their names authorize inventory reads, not a Terraform destroy.
    """

    def __init__(
        self, *, run_id: str, project: str, region: str, clusters: frozenset[str],
        variables: Mapping[str, Any], manifest: DemoManifest | None = None,
        record: ProvisionRecord | None = None, project_number: Callable[[], str] | None = None,
        generation: Generation | Path | None = None,
    ) -> None:
        self.run_id, self.project, self.region = run_id, project, region
        self.variables = variables
        self.clusters = clusters
        self.has_state = False
        self.lineage: str | None = None
        self.number = cache(project_number) if project_number else None
        self.targets: dict[str, list[_Target]] = {}
        self.roles: tuple[str, ...] = ()
        self.labels = {RUN_LABEL: run_id, MANAGED_BY_LABEL: MANAGED_BY}
        self.home = f"projects/{project}"
        self.regional = f"{self.home}/regions/{region}"
        self.common = {"project": project, "project_id": project, "run_id": run_id,
                       "region": (region, self.regional),
                       "location": (region, f"{self.home}/locations/{region}")}
        gcp = manifest.gcp if manifest else None
        if manifest and (not gcp or (manifest.run_id, gcp.project_id, gcp.region)
                         != (run_id, project, region)):
            raise GcpSetupError("The manifest and Terraform cleanup targets disagree")
        if record and ((record.run_id, record.region) != (run_id, region)
                       or (record.project_id and record.project_id != project)):
            raise GcpSetupError("The installation and provision.json disagree")
        if record and manifest and gcp and (
                record.installation_id != manifest.installation_id
                or (manifest.databricks.user and record.databricks_user != manifest.databricks.user)
                or record.principal != gcp.principal or record.zone != gcp.zone
                or (record.databricks_profile
                    and record.databricks_profile != manifest.databricks.profile)):
            raise GcpSetupError("The installation and provision.json disagree")

        if not manifest and not record:
            # Compatibility with callers checking an isolated cluster-only file. Other kinds
            # cannot be verified without an installation ID; never accept them by run label.
            for cluster in clusters - copy_names(run_id):
                if not cluster.endswith(RESTORE_PROOF_SUFFIX):
                    key = cluster.rsplit("-", 1)[-1]
                    self._cluster(cluster, key if key in INFRA_ROUND_KEYS else None)
            return
        stable = manifest.installation_id if manifest else record.installation_id
        zone = gcp.zone if gcp else record.zone
        self.user = (manifest.databricks.user if manifest else "") or (
            record.databricks_user if record else "")
        owner = manifest.owner if manifest else variables.get("owner")
        rounds = (_manifest_rounds(manifest, variables) if manifest else
                  _infra_clusters(run_id, stable, project, region, variables))
        if (not stable or not isinstance(project, str) or not isinstance(region, str)
                or not re.fullmatch(r"[a-z][a-z0-9-]{4,28}[a-z0-9]", project)
                or not re.fullmatch(r"[a-z]+-[a-z]+[0-9]", region)
                or not isinstance(zone, str) or not re.fullmatch(rf"{region}-[a-z]", zone)):
            raise GcpSetupError("Invalid installation identity, project, region or zone")
        self.zone = zone
        self.common.update(installation_id=stable, zone=(zone, f"{self.home}/zones/{zone}"))
        if owner:
            if not isinstance(owner, str):
                raise GcpSetupError("Invalid Terraform owner")
            self.labels["owner"] = label_value(owner)
        expected = {"zone": zone, "owner": owner}
        if gcp:
            expected.update(service_credential_service_account=gcp.app_service_account,
                            storage_credential_service_account=gcp.storage_credential_service_account)
        for key, value in expected.items():
            if variables.get(key, value) != value:
                raise GcpSetupError(f"Terraform's {key} differs from this installation")

        # A first seal can predate the apply that added the remaining three rounds.
        if gcp:
            rounds.update({key: seal.cluster for key, seal in gcp.clusters.items()})
            if any(seal.instance != f"{seal.cluster}-primary" for seal in gcp.clusters.values()):
                raise GcpSetupError("The AlloyDB instance and cluster seals disagree")
        if (not set(rounds.values()) <= clusters or set(rounds.values()) & copy_names(run_id)
                or any(name.endswith(RESTORE_PROOF_SUFFIX) for name in rounds.values())):
            raise GcpSetupError("Terraform's clusters disagree with the installation")
        for key, cluster in rounds.items():
            self._cluster(cluster, key)
        prefix = variables.get("name_prefix", INFRA_NAME_PREFIX)
        base = f"{_name_stem(run_id, prefix)}-{_slug(stable, 'app')}-app"
        if gcp:
            # Older independent network/subnet seals use <installation>-net and -subnet.
            base = gcp.network
            if base.endswith("-net") and gcp.subnet == f"{base[:-4]}-subnet":
                base = base[:-4]
        self.network = gcp.network if gcp else base
        self.subnet = gcp.subnet if gcp else f"{base}-subnet"
        self.bucket = gcp.bucket if gcp else base
        if gcp and gcp.network == gcp.bucket and _clusters_from_first_seal(manifest) is None:
            raise GcpSetupError("The installation's network and cluster seals disagree")
        self.net = f"{self.home}/global/networks/{self.network}"
        self.sub = f"{self.regional}/subnetworks/{self.subnet}"
        self.psa = f"{base}-psa"
        self.addresses = nat_names(base, verified_nat_count(generation, base, variables))
        identity = _slug(stable, "identity")
        accounts = {
            "runner": gcp.runner_service_account if gcp else
            f"{identity}-runner@{project}.iam.gserviceaccount.com",
            "spark": gcp.spark_service_account if gcp else
            f"{identity}-spark@{project}.iam.gserviceaccount.com",
            "app": gcp.app_service_account if gcp else variables.get(
                "service_credential_service_account"),
            "storage-credential": gcp.storage_credential_service_account if gcp else variables.get(
                "storage_credential_service_account"),
        }
        self.accounts = accounts
        for who, email in accounts.items():
            if email is not None and (not isinstance(email, str) or not re.fullmatch(
                    r"[a-z0-9-]+@[a-z0-9.-]+\.gserviceaccount\.com", email)):
                raise GcpSetupError(f"Invalid {who} service account for this installation")
            if who in ("runner", "spark") and not email.endswith(
                    f"@{project}.iam.gserviceaccount.com"):
                raise GcpSetupError(f"The {who} account is outside this installation's project")
        self._resources(base, zone, rounds["r5"])

    def _add(
        self, kind: str, required: str, *, index: str | int | None = None,
        block: str = "installation",
        labels: Mapping[str, str] | None = None, **fields: str | tuple[str, ...],
    ) -> None:
        target = _Target(block, tuple(required.split()), fields, index,
                         {**self.labels, **(labels or {})})
        self.targets.setdefault(f"google_{kind}", []).append(target)

    def _cluster(self, cluster: str, key: str | None) -> None:
        full = f"{self.home}/locations/{self.region}/clusters/{cluster}"
        labels = {"anti-demo-round": key} if key else {}
        self._add("alloydb_cluster", "cluster_id", block="by_round", index=key, labels=labels,
                  cluster_id=cluster, id=full, name=full)
        primary = f"{cluster}-primary"
        instance = f"{full}/instances/{primary}"
        self._add("alloydb_instance", "cluster instance_id", block="primary", index=key,
                  labels=labels,
                  cluster=full, instance_id=primary, id=instance, name=instance)

    def _resources(self, base: str, zone: str, r5: str) -> None:
        def compute(kind: str, name: str, parent: str, **kwargs: Any) -> None:
            path = f"{parent}/{name}"
            self._add(f"compute_{kind}", "name", name=name, id=path, self_link=path, **kwargs)

        network = (self.network, self.net)
        compute("network", self.network, f"{self.home}/global/networks")
        # Subnetwork.role is a Compute property, not an IAM grant. The default is "".
        compute("subnetwork", self.subnet, f"{self.regional}/subnetworks", network=network,
                role="")
        compute("firewall", f"{base}-internal", f"{self.home}/global/firewalls",
                block="internal", network=network)
        compute("global_address", self.psa, f"{self.home}/global/addresses",
                block="psa", network=network)
        service = "servicenetworking.googleapis.com"
        # Google provider state escapes the path component of the peering's composite ID.
        # Construct the one permitted encoding; do not decode arbitrary paths from state.
        self._add("service_networking_connection", "service network", block="psa", service=service,
                  network=self.net, id=(f"{self.net}:{service}",
                                        f"{self.net.replace('/', '%2F')}:{service}"))
        for i, address in enumerate(self.addresses):
            compute("address", address, f"{self.regional}/addresses",
                    block="nat_extra" if i else "nat", index=i - 1 if i else None)
        router = f"{base}-router"
        compute("router", router, f"{self.regional}/routers", network=network)
        path = f"{self.regional}/routers/{router}"
        nat = self.addresses[0]
        self._add("compute_router_nat", "name router", name=nat, router=(router, path),
                  id=(f"{path}/{nat}", f"{path}/nats/{nat}",
                      f"{self.project}/{self.region}/{router}/{nat}"))
        bucket = self.bucket
        self._add("storage_bucket", "name", name=bucket, id=bucket, url=f"gs://{bucket}",
                  self_link=(f"https://www.googleapis.com/storage/v1/b/{bucket}",
                             f"https://storage.googleapis.com/storage/v1/b/{bucket}"),
                  location=(self.region, self.region.upper()),
                  labels={"anti-demo-purpose": "installation-storage"})
        for role in ("runner", "spark"):
            email = self.accounts[role]
            path = f"{self.home}/serviceAccounts/{email}"
            self._add("service_account", "email", block=role, email=email,
                      account_id=email.split("@")[0], id=path, name=path,
                      member=f"serviceAccount:{email}")
            self._binding("service_account", f"{role}:app:iam.serviceAccountUser", "app",
                          "roles/iam.serviceAccountUser", path, service_account_id=path)

        roles = {}
        for name in ("address_labels", "secret_labels"):
            role_id = f"{base}_{name}".replace("-", "_")
            roles[name] = path = f"{self.home}/roles/{role_id}"
            self._add("project_iam_custom_role", "role_id", block=name, role_id=role_id,
                      id=path, name=path)
        self.roles = tuple(roles.values())
        for role in ("alloydb.admin", "compute.instanceAdmin.v1", "dataproc.editor",
                     "datastream.admin", "cloudasset.viewer", "serviceusage.serviceUsageConsumer",
                     "addressLabels", "dataproc.worker"):
            who = "spark" if role == "dataproc.worker" else "app"
            binding = roles["address_labels"] if role == "addressLabels" else f"roles/{role}"
            self._binding("project", f"{who}:{role}", who, binding, (self.project, self.home),
                          project=self.project)
        for who, role in (("storage-credential", "legacyBucketReader"),
                          ("storage-credential", "objectAdmin"), ("app", "admin"),
                          ("runner", "objectViewer"), ("spark", "objectAdmin")):
            self._binding("storage_bucket", f"{who}:storage.{role}", who, f"roles/storage.{role}",
                          (bucket, f"b/{bucket}"), bucket=(bucket, f"b/{bucket}"))

        password = f"{base}-alloydb-password"
        secret = f"{self.home}/secrets/{password}"
        self._add("secret_manager_secret", "secret_id", block="alloydb_password",
                  secret_id=password, name=secret, id=secret,
                  labels={"anti-demo-purpose": "alloydb-password"})
        self._add("secret_manager_secret_version", "secret id", block="alloydb_password",
                  secret=secret,
                  id=f"{secret}/versions", name=f"{secret}/versions")
        secrets = {"alloydb-password": password}
        for runner in ("runner-0", "runner-1"):
            name = f"{r5}-{runner}"
            labels = {"anti-demo-round": "r5", "anti-demo-runner": runner}
            compute("instance", name, f"{self.home}/zones/{zone}/instances", block="runner",
                    index=runner, labels=labels)
            control = f"{name}-control"
            secrets[f"control-{runner}"] = control
            path = f"{self.home}/secrets/{control}"
            self._add("secret_manager_secret", "secret_id", block="runner_control",
                      index=runner, labels=labels,
                      secret_id=control, id=path, name=path)
            topic = f"{self.home}/topics/{name}"
            self._add("pubsub_topic", "name", block="round5_control",
                      index=runner, labels=labels, name=name, id=topic)
            sub = f"{name}-pull"
            self._add("pubsub_subscription", "name topic", block="round5_control",
                      index=runner, labels=labels,
                      name=sub, topic=(topic, name), id=f"{self.home}/subscriptions/{sub}")
            for kind, target, grant in (("topic", name, "publisher"),
                                        ("subscription", sub, "subscriber")):
                path = f"{self.home}/{kind}s/{target}"
                for who, permission in (("app", "editor"), ("runner", grant)):
                    self._binding(f"pubsub_{kind}", f"{runner}:{who}:{permission}", who,
                                  f"roles/pubsub.{permission}", path, **{kind: (target, path)})
        for key, name in secrets.items():
            path = f"{self.home}/secrets/{name}"
            for who in ("app", "runner", "spark"):
                if who == "spark" and name != password:
                    continue
                grants = (["secretAccessor", "secretVersionAdder", "secretLabels"]
                          if who == "app" else ["secretAccessor"])
                for grant in grants:
                    role = (roles["secret_labels"] if grant == "secretLabels" else
                            f"roles/secretmanager.{grant}")
                    self._binding("secret_manager_secret", f"{key}:{who}:{grant}", who, role,
                                  path, secret_id=(name, path))

    def _binding(
        self, kind: str, index: str, who: str, role: str, parents: str | tuple[str, ...],
        **resource: str | tuple[str, ...],
    ) -> None:
        email = self.accounts[who]
        if not email:
            return  # No trusted account, so no binding of this kind is authorized.
        if isinstance(parents, str):
            parents = (parents,)
        member = f"serviceAccount:{email}"
        principals = (member, member.lower())
        ids = tuple(f"{parent}/{role}/{principal}"
                    for parent in parents for principal in principals)
        self._add(f"{kind}_iam_member", f"member role {next(iter(resource))}", index=index,
                  member=principals, role=role, id=ids, **resource)

    def canonical_path(self, value: Any) -> Any:
        """Accept the provider's relative IDs and Compute self links, never just their tails."""

        if not isinstance(value, str):
            return value
        path = re.sub(r"^https://(?:www|compute)\.googleapis\.com/compute/v1/(?=projects/)",
                      "", value)

        # Only an independent lookup can confirm a numeric project alias.
        # A project IAM member's composite ID can also embed a project-scoped custom role.
        def project(match: re.Match[str]) -> str:
            if not self.number or match[1] != self.number():
                raise ValueError("unverified numeric project")
            return self.home

        return re.sub(r"(?:^|(?<=/))projects/([0-9]+)(?=/)", project, path)

    def _matches(self, value: Any, expected: str | tuple[str, ...]) -> bool:
        choices = expected if isinstance(expected, tuple) else (expected,)
        return self.canonical_path(value) in choices

    def _nested(self, kind: str, attrs: Mapping[str, Any]) -> bool:
        if kind == "google_service_networking_connection":
            return attrs.get("reserved_peering_ranges", [self.psa]) == [self.psa]
        if kind == "google_compute_router_nat":
            addresses = {f"{self.regional}/addresses/{name}" for name in self.addresses}
            ips = attrs.get("nat_ips", [])
            return (isinstance(ips, list)
                    and all(isinstance(ip, str) and self.canonical_path(ip) in addresses
                            for ip in ips)
                    and all(self.canonical_path(sub.get("name")) == self.sub
                            for sub in _blocks(attrs, "subnetwork")))
        if kind == "google_compute_instance":
            # Only the auto-created boot disk is deleted. Its source image, by contrast,
            # normally comes from a public project and is not itself a destroy target.
            disk = f"{self.home}/zones/{self.zone}/disks/{attrs['name']}"
            return (not attrs.get("attached_disk")
                    and str(attrs.get("instance_id", "0")).isdigit()
                    and all(self.canonical_path(boot.get("source", disk)) == disk
                            for boot in _blocks(attrs, "boot_disk"))
                    and all(self.canonical_path(nic.get("network", self.net)) == self.net
                            and self.canonical_path(nic.get("subnetwork")) == self.sub
                            and nic.get("subnetwork_project", self.project) == self.project
                            for nic in _blocks(attrs, "network_interface"))
                    and all(account.get("email") == self.accounts["runner"]
                            for account in _blocks(attrs, "service_account")))
        if kind == "google_secret_manager_secret":
            return all(replica.get("location") == self.region
                       for replication in _blocks(attrs, "replication")
                       for managed in _blocks(replication, "user_managed")
                       for replica in _blocks(managed, "replicas"))
        if kind == "google_pubsub_topic":
            return all(policy.get("allowed_persistence_regions") == [self.region]
                       for policy in _blocks(attrs, "message_storage_policy"))
        if kind == "google_alloydb_cluster":
            if not hasattr(self, "net") and (attrs.get("network_config") or attrs.get("network")):
                return False
            return ((not attrs.get("network") or self.canonical_path(attrs["network"]) == self.net)
                    and all(self.canonical_path(config.get("network")) == self.net
                            and config.get("allocated_ip_range", self.psa) == self.psa
                            for config in _blocks(attrs, "network_config"))
                    and all(policy.get("location", self.region) == self.region
                            and self._labels(policy, self.labels)
                            for policy in _blocks(attrs, "automated_backup_policy")))
        if kind == "google_alloydb_instance":
            # AlloyDB chooses a zone within the region; the provider often returns "".
            zone = attrs.get("gce_zone")
            return (zone in (None, "") or (isinstance(zone, str)
                                           and bool(re.fullmatch(rf"{self.region}-[a-z]", zone))))
        return not (kind.endswith("_iam_member") and attrs.get("condition"))

    @staticmethod
    def _labels(attrs: Mapping[str, Any], expected: Mapping[str, str]) -> bool:
        for label_map in ("labels", "terraform_labels", "effective_labels"):
            labels = attrs.get(label_map, {})
            if not isinstance(labels, dict):
                return False
            for key, value in labels.items():
                if (not isinstance(value, str) or ((key in expected or key in (
                        "anti-demo-round", "anti-demo-runner", "anti-demo-purpose"))
                        and value != expected.get(key))):
                    return False
        return True

    def _owned(
        self, kind: str, attrs: Mapping[str, Any], index: Any, *, block: str | None = None,
        identity: Mapping[str, Any] | None = None,
    ) -> bool:
        fields = attrs
        if kind == "google_secret_manager_secret_version":
            # A version inherits its project from the required fully qualified `secret`
            # and `id` below. Provider 1.12 identity can have an empty project and the
            # corresponding attribute can be null. Do not discard a non-empty project.
            if fields.get("project") in (None, ""):
                fields = {k: v for k, v in fields.items() if k != "project"}
            if identity and identity.get("project") in (None, ""):
                identity = {k: v for k, v in identity.items() if k != "project"}
        if fields.get("project", self.project) != self.project:
            return False
        if "project_number" in fields and (
                not self.number or str(fields["project_number"]) != self.number()):
            return False
        if kind == "google_secret_manager_secret_version":
            # Terraform records the server-assigned version in both paths. No "latest".
            version = _short(str(fields.get("id") or ""))
            if (not re.fullmatch("[1-9][0-9]*", version)
                    or str(fields.get("version", version)) != version):
                return False
        for key in ("description", "display_name"):
            text = fields.get(key)
            if isinstance(text, str) and text.startswith("Lakebase anti-demo "):
                if not re.match(rf"Lakebase anti-demo {re.escape(self.run_id)}(?:[: ]|$)", text):
                    return False
        for target in self.targets.get(kind, []):
            if ((block is not None and block != target.block)
                    or not all(key in fields for key in target.required)
                    or (index is not None and (index != target.index or isinstance(index, bool)))
                    or not self._labels(fields, target.labels)):
                continue
            expected = {**self.common, **target.fields}
            if kind == "google_secret_manager_secret_version":
                expected["name"] = expected["id"] = f"{expected['id']}/{version}"
            if any(key in fields and key not in expected for key in (
                    "id", "name", "self_link", "email", "member", "role", "role_id", "secret_id",
                    "cluster", "cluster_id", "account_id", "service_account_id", "bucket")):
                continue
            # Unused optional Compute references may be null or empty. A populated parent
            # is either part of this exact target or one of the nested forms checked below.
            if any(fields.get(key) and key not in expected for key in (
                    "secret", "service", "router", "topic", "subscription")):
                continue
            if (fields.get("network") and "network" not in expected
                    and kind != "google_alloydb_cluster"):
                continue
            if fields.get("subnetwork") and kind != "google_compute_router_nat":
                continue
            if not all(self._matches(fields[k], v) for k, v in expected.items() if k in fields):
                continue
            # Terraform 1.12+ can record a second provider identity. Its region, zone or
            # parent can be a short ID while attributes hold an absolute self link (or vice
            # versa). Both must match this *same* target. Never use identity to fill a hole.
            for key, value in (identity or {}).items():
                if key == "project_number" or (
                        key in ("project", "project_id") and str(value).isdigit()):
                    if not self.number or str(value) != self.number():
                        return False
                elif key in expected:
                    if not self._matches(value, expected[key]):
                        return False
                elif fields.get(key) != value:
                    return False
            return self._nested(kind, fields)
        return False

    def check(self, path: Path) -> int:
        state = _read_state(path)
        if "lineage" in state:
            lineage = state["lineage"]
            if (not isinstance(lineage, str) or not lineage.strip()
                    or self.lineage not in (None, lineage)):
                raise GcpSetupError(f"Terraform's state {path.name} has a conflicting lineage")
            self.lineage = lineage
        named_outputs = {
            "network": "google_compute_network", "subnet": "google_compute_subnetwork",
            "bucket": "google_storage_bucket", "psa_range": "google_compute_global_address",
        }
        for key, output in state.get("outputs", {}).items():
            if not isinstance(output, dict) or "value" not in output:
                raise ValueError("invalid Terraform output")
            value = output["value"]
            if key in self.common and not self._matches(value, self.common[key]):
                raise ValueError(f"unexpected Terraform {key} output")
            if key in named_outputs and (not isinstance(value, dict)
                                         or not self._owned(named_outputs[key], value, None)):
                raise ValueError(f"conflicting Terraform {key} output")
            if key == "installation_summary":
                if not isinstance(value, dict) or not hasattr(self, "network"):
                    raise ValueError("unverified Terraform installation summary")
                expected = {"project": self.project, "region": self.region, "zone": self.zone,
                            "network": self.network, "bucket": self.bucket,
                            "managed_by": MANAGED_BY}
                if any(value.get(k, v) != v for k, v in expected.items()):
                    raise ValueError("unexpected Terraform installation summary")
            if key == "labels" and (not isinstance(value, dict) or not self._labels(
                    {"labels": value.get("required", {})}, self.labels)):
                raise ValueError("unexpected Terraform labels output")
        count = 0
        for kind, block, instance in _managed(state, allowed=self.targets):
            if not self._owned(kind, instance["attributes"], instance.get("index_key"),
                               block=block, identity=instance.get("identity")):
                raise GcpSetupError(f"Terraform's state {path.name} names a {kind} whose "
                                    "ownership cannot be verified for this installation")
            count += 1
        return count


def check_cluster_state(
    path: Path, *, run_id: str, project: str, region: str, clusters: frozenset[str],
    manifest: DemoManifest | None = None, variables: Mapping[str, Any] | None = None,
    project_number: Callable[[], str] | None = None,
) -> None:
    """Compatibility entry point for the release census; now checks every managed resource."""

    files = Generation(path.parent)
    if manifest is None and _generation_file(files.manifest):
        manifest = load_manifest(files.manifest)
    record = read_provision_record(files) if _generation_file(files.provision_record) else None
    guard = _StateGuard(run_id=run_id, project=project, region=region, clusters=clusters,
                        manifest=manifest, record=record, project_number=project_number,
                        generation=path,
                        variables=generation_variables(files) if variables is None else variables)
    guard.check(path)


def _generation_guard(
    generation: Generation, *, manifest: DemoManifest | None = None,
    record: ProvisionRecord | None = None, project: str = "",
    project_number: Callable[[], str] | None = None,
) -> _StateGuard:
    """Freeze the original identity across inventory, slow workspace cleanup and destroy retries."""

    if not manifest and _generation_file(generation.manifest):
        manifest = load_manifest(generation.manifest)
    if not record and _generation_file(generation.provision_record):
        record = read_provision_record(generation)
    recorded = variables = generation_variables(generation)
    if manifest and manifest.gcp:
        project = manifest.gcp.project_id
        run_id, region = manifest.run_id, manifest.gcp.region
        clusters = run_clusters(manifest, variables=variables)
    elif record and not manifest:
        variables = provision_layout(generation, record, recorded)
        project = project or record.project_id or variables.get("project", "")
        run_id, region = record.run_id, record.region
        clusters = frozenset(_infra_clusters(run_id, record.installation_id, project, region,
                                             variables).values())
    else:
        raise GcpSetupError("Terraform destroy requires a GCP manifest or provision record")
    guard = _StateGuard(run_id=run_id, project=project, region=region, clusters=clusters,
                        manifest=manifest, record=record, variables=variables,
                        project_number=project_number, generation=generation)
    # The raw variables are immutable throughout teardown. Do not infer again from
    # a state snapshot Terraform may already have emptied or rotated.
    guard.variables = recorded
    guard.has_state = _generation_file(generation.state)
    return guard


def _check_states(
    generation: Generation, guard: _StateGuard, *, destroyed: bool = False, initial: bool = False,
) -> int:
    if guard.variables != generation_variables(generation):
        raise GcpSetupError("Terraform's variables changed during cleanup")
    active = _generation_file(generation.state)
    backup = state_backup(generation)
    if active != guard.has_state:
        raise GcpSetupError(f"{generation.state.name} appeared or disappeared during cleanup")
    if not active and (generation.manifest.exists() or _generation_file(backup)
                       or generation.infra_digest.exists()):
        raise GcpSetupError(f"Missing {generation.state.name}; restore the original state "
                            f"(a {backup.name} alone is not enough)")
    if not active:
        return 0  # A first provision may have stopped before Terraform wrote anything.
    if not _generation_file(generation.tfvars):
        raise GcpSetupError(f"Terraform's state is in {generation.root} but its variables "
                            f"({generation.tfvars.name}) are not; restore the original file")
    for key in ("project", "region", "run_id", "installation_id"):
        if key not in guard.variables:
            raise GcpSetupError(f"Missing Terraform {key}; restore {generation.tfvars.name}")
    resources = 0
    for path in (generation.state, backup):
        if path == backup and not _generation_file(path):
            continue
        try:
            count = guard.check(path)
        except (OSError, ValueError, TypeError, RecursionError) as error:
            note = " Nothing was removed." if initial else ""
            raise GcpSetupError(
                f"run {guard.run_id}: Terraform's state {path} can't be read "
                f"({type(error).__name__}).{note}") from error
        if path == generation.state:
            resources = count
    if destroyed and resources:
        raise GcpSetupError("Terraform's active state still holds resources; not ALL GONE")
    return resources


def read_provision_record(generation: Generation) -> ProvisionRecord:
    """The generation's provision record, or a refusal that names the file."""

    path = generation.provision_record
    try:
        if not _generation_file(path):
            raise ValueError("missing record")
        record = ProvisionRecord.read(path)
        if (not re.fullmatch(_INSTALLATION_ID_PATTERN, record.installation_id)
                or not re.fullmatch(r"[a-z0-9][a-z0-9-]{1,22}[a-z0-9]", record.run_id)
                or "--" in record.run_id
                or not re.fullmatch(r"[a-z]+-[a-z]+[0-9]", record.region)
                or not re.fullmatch(rf"{record.region}-[a-z]", record.zone)
                or not isinstance(record.databricks_user, str) or not record.databricks_user
                or not isinstance(record.databricks_profile, str)
                or not isinstance(record.project_id, str)):
            raise ValueError("invalid provision identity")
        return record
    except (KeyError, OSError, TypeError, ValueError) as error:
        raise GcpSetupError(f"the provision record {path} can't be read "
                            f"({type(error).__name__}: {error}), so it names no run to remove"
                            ) from error


def generation_variables(generation: Generation) -> dict[str, Any]:
    """Terraform's variables as the generation keeps them; none before the first provision wrote
    them."""

    path = generation.tfvars
    if not _generation_file(path):
        return {}
    try:
        variables = json.loads(path.read_text(encoding="utf-8"), object_pairs_hook=_unique_object)
    except (OSError, ValueError, RecursionError):
        variables = None
    if not isinstance(variables, dict):
        raise GcpSetupError(f"Terraform's variables {path} can't be read as the installer writes "
                            "them, so the destroy could not be given them")
    return variables


def _stable_id_and_prefix(record: ProvisionRecord, variables: Mapping[str, Any]) -> tuple[str, str]:
    """What `infra/gcp/locals.tf` derives every name from: the installation ID and the name prefix
    the apply was given, and the record's and the default before any variables were written."""

    return (str(variables.get("installation_id") or record.installation_id),
            str(variables.get("name_prefix") or INFRA_NAME_PREFIX))


def provision_layout(
    generation: Generation, record: ProvisionRecord, variables: dict[str, Any],
) -> dict[str, Any]:
    """Recover v1.4.0 layout only before a first seal exists.

    The independently saved installation ID fixes the hashed suffix. Also require
    the project and run marker on any object supplying a custom prefix. The
    subsequent state guard still checks every block, including the backup.
    """

    if not variables or {"name_prefix", "nat_address_count"} <= variables.keys():
        return variables
    run_id = record.run_id
    stable = record.installation_id
    project = record.project_id or variables.get("project")
    _infra_clusters(run_id, stable, project, record.region, variables)
    prefix = variables.get("name_prefix")
    suffix = f"-{run_id[:8]}-{_slug(stable, 'app')}-app"
    if prefix is None:
        candidates = set()
        for path in (generation.state, state_backup(generation)):
            for kind, attrs in _state_instances(path):
                if kind not in ("google_compute_network", "google_storage_bucket"):
                    continue
                name = str(attrs.get("name") or "")
                if not name.endswith(suffix):
                    continue
                stem = name.removesuffix(suffix)
                if (attrs.get("project") == project and (
                        _labels(attrs).get(RUN_LABEL) == run_id
                        or str(attrs.get("description", "")).startswith(
                            f"Lakebase anti-demo {run_id}:"))):
                    candidates.add(stem)
        if len(candidates) > 1:
            raise GcpSetupError("Conflicting first-apply GCP prefix evidence; not resuming")
        if candidates:
            stem = candidates.pop()
            if not 3 <= len(stem) <= 12 or (len(stem) < 12 and stem.endswith("-")):
                raise GcpSetupError("Invalid original GCP prefix; not resuming")
            prefix = stem + "x" if stem.endswith("-") else stem
        else:
            prefix = INFRA_NAME_PREFIX
    layout = {**variables, "name_prefix": prefix}
    _infra_clusters(run_id, stable, project, record.region, layout)
    layout["nat_address_count"] = verified_nat_count(generation, prefix[:12] + suffix, layout)
    return layout


def _nat_address_count(variables: Mapping[str, Any]) -> int:
    """The recorded count, or the legacy default."""

    count = variables.get("nat_address_count", INFRA_NAT_ADDRESS_COUNT)
    if not isinstance(count, int) or not INFRA_NAT_ADDRESS_COUNT <= count <= 300:
        raise GcpSetupError("Invalid Terraform nat_address_count")
    return count


def nat_names(base: str, count: int) -> list[str]:
    return [f"{base}-nat", *(f"{base}-nat-{n}" for n in range(2, count + 1))]


def verified_nat_count(
    generation: Generation | Path | None, base: str, variables: Mapping[str, Any],
) -> int:
    """v1.4.0 could inherit a count without saving it. The output supplies a count,
    never arbitrary names: every address and the router must match the sealed prefix.
    A destroyed state may retain the original output only in its backup.
    """

    if generation is not None and "nat_address_count" not in variables:
        # The independent census diagnoses each file separately. A malformed backup
        # must not prevent it from reading names from the intact primary and vice versa.
        separate = isinstance(generation, Path)
        paths = (generation,) if separate else (generation.state, state_backup(generation))
        for path in paths:
            if not _generation_file(path):
                continue
            try:
                nat = _read_state(path).get("outputs", {}).get("nat", {}).get("value")
            except (OSError, ValueError, AttributeError, RecursionError) as error:
                if separate and isinstance(error, (OSError, ValueError)):
                    raise
                raise GcpSetupError(f"Cannot read {path.name} to verify NAT sizing") from error
            if nat is None:
                continue
            names = nat.get("address_names") if isinstance(nat, dict) else None
            if (not isinstance(names, list) or nat.get("router") != f"{base}-router"
                    or not INFRA_NAT_ADDRESS_COUNT <= len(names) <= 300
                    or names != nat_names(base, len(names))):
                raise GcpSetupError(f"Cannot verify the original NAT addresses in {path.name}")
            return len(names)
    return _nat_address_count(variables)


def env_file(environ: Mapping[str, str] | None = None) -> Path:
    """The installer's env file where `./antidemo` looks for it: `ANTI_DEMO_ENV_FILE`, or
    `.env.bootstrap` beside the launcher."""

    env = os.environ if environ is None else environ
    return Path(env.get("ANTI_DEMO_ENV_FILE") or PROJECT_ROOT / ".env.bootstrap").expanduser()


def env_file_settings(path: Path, names: Iterable[str]) -> dict[str, str]:
    """What `path` assigns each of `names`, read as text and never run (the release bar's reading
    of the same file, `scripts/release_bar/_common.py`): the last assignment wins, as when a shell
    sources it, and nothing is exported. A value the shell would expand is refused by name rather
    than read literally."""

    wanted = frozenset(names)
    values: dict[str, str] = {}
    if not path.is_file():
        return values
    for line in path.read_text(encoding="utf-8").splitlines():
        match = _ASSIGNMENT.match(line)
        if match is not None and match["name"] in wanted:
            values[match["name"]] = _shell_value(match["name"], match["value"], path)
    return values


def _shell_value(name: str, raw: str, path: Path) -> str:
    """One assignment's value as a shell reads it: a quoted word without its quotes, an unquoted
    word up to the first blank (where a trailing comment begins), nothing after a bare ``=``."""

    if not raw or raw[0].isspace():
        return ""
    if raw[0] == "'":
        return raw[1:].split("'", 1)[0]
    word = raw[1:].split('"', 1)[0] if raw[0] == '"' else raw.split(None, 1)[0]
    if "$" in word or "`" in word:
        raise GcpSetupError(f"{name} in {path} is a shell expression, which this command reads "
                            f"but never runs: export {name} with its value, then run this again")
    return word


def unsealed_settings(
    environ: Mapping[str, str] | None = None,
) -> tuple[dict[str, str], dict[str, str]]:
    """`UNSEALED_SETTINGS` as the installer had them, and where each was read: the env file's
    path, or "the environment".

    `bootstrap.sh` sources the env file over the environment it was started in and hands both to
    `./antidemo gcp-setup`, so a value the file assigns is the one the installer read, and the
    environment fills in what the file leaves out. `./antidemo` itself carries only credentials and
    the operator's address out of the file, so a removal launched the same way, from the
    installation's folder, reads the file here. Only this removal does: everywhere else these are
    the manifest's, and here there is none.
    """

    env = os.environ if environ is None else environ
    path = env_file(env)
    from_file = env_file_settings(path, UNSEALED_SETTINGS)
    values: dict[str, str] = {}
    sources: dict[str, str] = {}
    for name in UNSEALED_SETTINGS:
        filed = from_file.get(name, "").strip()
        values[name] = filed or (env.get(name) or "").strip()
        sources[name] = str(path) if filed else "the environment"
    return values, sources


def inputs_from_provision_record(
    generation: Generation, environ: Mapping[str, str] | None = None
) -> GcpInputs:
    """The settings an installation with no manifest is removed with, as
    `gcp_lifecycle.inputs_from_manifest` gives a sealed one's.

    Prefer the targets recorded before the first apply. Terraform's variables must agree.
    Only older generations need to recover a missing profile or project from the original
    installer environment.
    """

    record = read_provision_record(generation)
    variables = generation_variables(generation)
    project = str(variables.get("project") or "").strip()
    if record.project_id and project and project != record.project_id:
        raise GcpSetupError("Terraform's project differs from provision.json; nothing was removed")
    if record.databricks_profile and record.project_id:
        settings, sources = {"DATABRICKS_APP_NAME": lifecycle.DEFAULT_APP_NAME}, {}
    else:
        settings, sources = unsealed_settings(environ)
    if record.databricks_profile:
        settings["DATABRICKS_PROFILE"] = record.databricks_profile
        sources["DATABRICKS_PROFILE"] = "provision.json"
    if record.project_id or project:
        settings["GCP_PROJECT"] = record.project_id or project
        sources["GCP_PROJECT"] = "provision.json" if record.project_id else "Terraform's variables"
    missing = [name for name in ("DATABRICKS_PROFILE", "GCP_PROJECT") if not settings[name]]
    if missing:
        named, them = " and ".join(missing), "them" if len(missing) > 1 else "it"
        raise GcpSetupError(
            f"run {record.run_id} has no manifest (its install stopped before the first apply "
            f"finished), and nothing in {generation.root} holds {named}, which the manifest would "
            f"have sealed: set {them} in {env_file(environ)} as the install had {them}, or export "
            f"{them}, then run this again")
    print(f"READ  the Databricks profile from {sources['DATABRICKS_PROFILE']} and the project from "
          f"{sources['GCP_PROJECT']}: run {record.run_id} has no manifest to seal them", flush=True)
    return GcpInputs(
        databricks_profile=settings["DATABRICKS_PROFILE"], project_id=settings["GCP_PROJECT"],
        owner=str(variables.get("owner") or ""),
        operator_account=record.principal,
        operator_cidr=str(variables.get("operator_cidr") or ""), zone=record.zone,
        policy_labels=dict(variables.get("policy_labels") or {}),
        lease_date_label=variables.get("lease_date_label") or None,
        app_name=settings["DATABRICKS_APP_NAME"] or lifecycle.DEFAULT_APP_NAME)


def unsealed_identity(record: ProvisionRecord) -> Any:
    """The record's identity in the manifest's shape with nothing sealed: what `_project_ids` and
    `uc_object_names` derive an install's names from before its seals, as
    `scripts/release_bar/gcp_gone.py` reads a bare run ID's."""

    return SimpleNamespace(run_id=record.run_id, installation_id=record.installation_id,
                           round_environments=None, coordination_lakebase=None,
                           gcp=SimpleNamespace(unity_catalog=None))


def unsealed_scope(record: ProvisionRecord, generation: Generation, project: str) -> InventoryScope:
    """The inventory's scope for a run with no manifest: the smallest honest equivalent of
    `gcp_inventory.scope_of`, whose sealed names are Terraform's outputs, which no record holds.

    * By label, as `scope_of` reads it: the run's ID in the record's region (Cloud Asset's search
      and AlloyDB's own cluster list), and the two copies' names the run ID derives.
    * By name: what `infra/gcp/locals.tf` names from the run and installation IDs
      (`infra_named_resources`), joined with what Terraform's state and its backup name of the
      kinds `named_from_state` reads, so a name the state holds is asked for even if the mirror and
      `locals.tf` ever part. Read before the destroy, which empties the state.
    * IAM: any project binding that names the runner's or the Spark batches' account, or one of the
      two Databricks-generated accounts Terraform's variables handed the apply.

    No running Spark batch is looked for in Dataproc's own list: nothing submits one before a
    manifest exists, and an ended one is a labeled record the search finds.
    """

    variables = provision_layout(generation, record, generation_variables(generation))
    stable_id, prefix = _stable_id_and_prefix(record, variables)
    installation = f"{_name_stem(record.run_id, prefix)}-{_slug(stable_id, 'app')}-app"
    named: dict[tuple[str, str], NamedResource] = {}
    state_names = [item for path in (generation.state, state_backup(generation))
                   for item in named_from_state(path, run_id=record.run_id, project=project,
                                                region=record.region, zone=record.zone)]
    for item in (*infra_named_resources(record.run_id, stable_id, project=project,
                                        region=record.region, name_prefix=prefix,
                                        nat_address_count=_nat_address_count(variables)),
                 NamedResource("secret", f"{installation}-alloydb-password"), *state_names):
        named.setdefault((item.kind, item.name), item)
    accounts = [item.name for item in named.values() if item.kind == "service_account"]
    accounts += [str(variables[key]) for key in ("service_credential_service_account",
                                                  "storage_credential_service_account")
                 if variables.get(key)]
    return InventoryScope(
        run_id=record.run_id, region=record.region, zone=record.zone, project=project,
        copies=copy_names(record.run_id), owner_label=label_value(variables.get("owner") or ""),
        named=tuple(named.values()), clusters=unsealed_clusters(record, generation),
        members=tuple(dict.fromkeys(f"serviceAccount:{email}" for email in accounts)))


def unsealed_clusters(record: ProvisionRecord, generation: Generation) -> frozenset[str]:
    """Names for the read-only inventory, including any discrepancies in the state and backup.
    Only the IDs verified separately by `_check_unsealed` authorize backup deletion."""

    variables = provision_layout(generation, record, generation_variables(generation))
    stable_id, prefix = _stable_id_and_prefix(record, variables)
    names = set(infra_cluster_names(record.run_id, stable_id, name_prefix=prefix).values())
    for path in (generation.state, state_backup(generation)):
        names.update(str(attributes.get("cluster_id") or "")
                     for kind, attributes in _state_instances(path)
                     if kind == "google_alloydb_cluster")
    names.discard("")
    return frozenset(names)


def nothing_to_remove(generation: Generation) -> str:
    """What `gcp-cleanup` says where no install got as far as naming its run."""

    if generation.root.is_symlink():
        raise GcpSetupError("The generation directory is a symbolic link; cleanup refused")
    if not generation.root.exists():
        return (f"NOTHING TO REMOVE: there is no GCP installation here ({generation.root} does not "
                "exist).")
    if _generation_file(generation.manifest) or _generation_file(generation.provision_record):
        raise GcpSetupError("The installation records changed; retry cleanup")
    for path in (generation.state, state_backup(generation), generation.tfvars,
                 generation.infra_digest, *_later_records(generation)):
        if _generation_file(path):
            raise GcpSetupError(f"{path} remains without a manifest or provision record. "
                                "Restore this installation's records before cleanup.")
    return (f"NOTHING TO REMOVE: {generation.root} holds no manifest and no provision record. "
            "No resources were checked or removed. The directory is left as it is.")


@dataclass(frozen=True)
class _WorkspaceTargets:
    """Use the same live identities for discovery, destructive calls and the final census."""

    workspace: Any
    names: Mapping[str, Any]
    guard: _StateGuard
    user: str

    def _verify(self, item: Any, name: str) -> None:
        comment = f"Lakebase Anti-Demo {self.guard.run_id}"
        if (_value(item, "name") != name or _value(item, "error_code")
                or _value(item, "comment") != comment
                or any(_value(item, key) not in (None, self.user)
                       for key in ("owner", "created_by"))):
            raise GcpSetupError(f"Cannot verify Unity Catalog ownership of {name}")

    def credential(self, which: str) -> Any:
        service = which == "app"
        name = self.names["app_service_credential" if service else "storage_credential"]
        item = (self.workspace.credentials.get_credential(name) if service else
                self.workspace.storage_credentials.get(name))
        self._verify(item, name)
        account = gcp_lifecycle._generated_account(item, name)
        # Credentials are created before the variables file. In that short window only
        # their exact run-derived names, creation marker and operator identify them.
        expected = self.guard.accounts[which]
        if ((expected is not None and account != expected)
                or (expected is None and _value(item, "created_by") != self.user)):
            raise GcpSetupError(f"Cannot verify the original Unity Catalog credential {name}")
        return item

    def catalog(self) -> Any:
        name = self.names["catalog"]
        item = self.workspace.catalogs.get(name)
        self._verify(item, name)
        expected = f"gs://{self.guard.bucket}/{_BUCKET_PATHS['uc_managed']}/catalog"
        if str(_value(item, "storage_root") or "").rstrip("/") != expected:
            raise GcpSetupError(f"Unity Catalog storage root differs for {name}")
        # A catalog delete cascades. Even before a round sealed, a foreign child is an
        # explicit refusal. A failed child listing cannot turn a successful GET into absence.
        try:
            schemas = list(self.workspace.schemas.list(catalog_name=name))
        except Exception as error:
            raise GcpSetupError(f"Could not verify schemas in catalog {name}") from error
        token = self.guard.run_id.replace("-", "_")
        allowed = {f"anti_demo_{prefix}{token}" for prefix in ("", "sync_", "online_", "r6_")}
        for schema in schemas:
            short = _value(schema, "name")
            if (_value(schema, "catalog_name") not in (None, name)
                    or _value(schema, "full_name") not in (None, f"{name}.{short}")):
                raise GcpSetupError(f"Unexpected schema identity in catalog {name}")
            if short in ("information_schema", "default"):
                continue
            properties = _value(schema, "properties") or {}
            if (not isinstance(short, str) or short not in allowed
                    or any(_value(schema, key) not in (None, self.user)
                           for key in ("owner", "created_by"))
                    or not isinstance(properties, Mapping)
                    or properties.get("anti_demo_run_id", self.guard.run_id) != self.guard.run_id):
                raise GcpSetupError(f"Foreign schema in catalog {name}; not deleting")
        return item

    def location(self, key: str) -> Any:
        name = self.names["external_locations"][key]
        item = self.workspace.external_locations.get(name)
        self._verify(item, name)
        if (key not in _BUCKET_PATHS
                or _value(item, "credential_name") != self.names["storage_credential"]
                or str(_value(item, "url") or "").rstrip("/")
                != f"gs://{self.guard.bucket}/{_BUCKET_PATHS[key]}"):
            raise GcpSetupError(f"Unity Catalog external location differs for {name}")
        return item

    def scope(self, name: str) -> list[Any]:
        from .gcp_deploy import MANIFEST_SECRET

        # v1.4.0 also stored the database login here. An upgrade removes the App
        # binding, not the key. Recognize only that exact pair, never read either
        # value, and still reject the legacy key on its own or any unrelated key.
        items = list(self.workspace.secrets.list_secrets(name))
        keys = [_value(item, "key") for item in items]
        if keys and keys != [MANIFEST_SECRET] and not (
                len(keys) == 2 and MANIFEST_SECRET in keys and "alloydb-admin-password" in keys):
            raise GcpSetupError(f"Unexpected contents in secret scope {name}")
        return items

    def reads(
        self, identity: Any, scope_name: str,
    ) -> tuple[list[tuple[str, Callable[[], Any]]], list[tuple[str, Callable[[], Any]]]]:
        names = self.names
        credentials = [
            (f"storage credential {names['storage_credential']}",
             lambda: self.credential("storage-credential")),
            (f"service credential {names['app_service_credential']}",
             lambda: self.credential("app")),
        ]
        later = [
            *((f"Lakebase project {project}",
               lambda project=project: _project(self.workspace, identity, project))
              for project in _project_ids(identity)),
            (f"catalog {names['catalog']} and its schemas", self.catalog),
            *((f"external location {location}", lambda key=key: self.location(key))
              for key, location in names["external_locations"].items()),
            (f"secret scope {scope_name}", lambda: self.scope(scope_name)),
        ]
        return credentials, later

    def remove_uc(self, *, credentials_only: bool = False) -> list[str]:
        ws, names = self.workspace, self.names
        removed = []
        if not credentials_only and _get_or_none(self.catalog) is not None:
            print(f"DELETE catalog {names['catalog']}", flush=True)
            ws.catalogs.delete(names["catalog"], force=True)
        credential = names["app_service_credential"]
        if _get_or_none(lambda: self.credential("app")) is not None:
            print(f"DELETE service credential {credential}", flush=True)
            ws.credentials.delete_credential(credential, force=True)
            removed.append(f"service credential {credential}")
        if not credentials_only:
            for key, location in names["external_locations"].items():
                if _get_or_none(lambda key=key: self.location(key)) is not None:
                    ws.external_locations.delete(location, force=True)
        storage = names["storage_credential"]
        if _get_or_none(lambda: self.credential("storage-credential")) is not None:
            print(f"DELETE storage credential {storage}", flush=True)
            ws.storage_credentials.delete(storage, force=True)
            removed.append(f"storage credential {storage}")
        return removed


class GcpUninstall:
    def __init__(self, inputs: GcpInputs, generation: Generation | None = None) -> None:
        self.inputs = inputs
        self.generation = generation or Generation()
        self._guard: _StateGuard | None = None

    def _app(
        self, manifest: DemoManifest, record: Mapping[str, Any] | None = None,
    ) -> tuple[str, str] | None:
        """The App this installation made, by its record, or None.

        A record that says only that a create was pending names an App that may stand anyway: its
        create can fail after making it. Such an App is removed only on the same proof that adopts
        it (`gcp_lifecycle.app_made_by_installation`, the installer's), and is called absent only
        on the CLI's word that it isn't there (`_live_app`).
        """

        if record is None:
            record = read_app_record(manifest, self.generation)
        if not record:
            return None
        name = record["name"]
        if record.get("created"):
            return name, record["client_id"]
        app = _live_app(manifest.databricks.profile, name)
        if app is None:
            return None
        proof = getattr(gcp_lifecycle, "app_made_by_installation", None)
        if proof is None or not proof(app, manifest):
            raise GcpSetupError(f"Databricks App {name} exists but its pending create cannot be "
                                "verified. Nothing was removed.")
        return name, app["service_principal_client_id"]

    def run(self, *, yes: bool, force_round6: str = "") -> Removal:
        """List the installation, or with `yes` remove it to ALL GONE (the module docstring).

        `force_round6` is the operator's `--force-round6` token, empty on every ordinary run. It
        reaches one check, Round 6's seal verification (`_round6`). Round 6's cleanup holds the
        token to this installation itself, but only once the App, the copies and the lanes are
        gone, so it is held here first, before anything is read or removed, as AWS's cleanup holds
        it before its first delete.
        """

        if not _generation_file(self.generation.manifest):
            # An install that stopped before its first apply finished, or none at all.
            return self._run_unsealed(yes=yes, force_round6=force_round6)
        from databricks.sdk import WorkspaceClient

        from .round6_lifecycle import authorize_force_round6

        os.environ["ANTI_DEMO_MANIFEST"] = str(self.generation.manifest)
        manifest = load_manifest(self.generation.manifest)
        if manifest.gcp is None:
            raise GcpSetupError(f"{self.generation.manifest} is not a GCP installation's")
        token = force_round6.strip()
        if token:
            # A token recalled from another installation's removal names the wrong one.
            authorize_force_round6(manifest, token)
        record = read_app_record(manifest, self.generation)
        app_name = record.get("name")
        self._guard = _generation_guard(
            self.generation, manifest=manifest,
            project_number=lambda: gcp_client(self.inputs, manifest).project_number())
        _check_states(self.generation, self._guard, initial=True)
        clusters = self._guard.clusters
        if not manifest.databricks.user:
            manifest.databricks.user = self._guard.user  # Older manifests: provision.json only.
        source = app_source_path(manifest, app_name) if record.get("created") else None
        # Freeze the same scope for discovery, deletion and every final read before destroy
        # replaces the state and can rotate its backup.
        scope = scope_of(manifest, self.generation.state, clusters=clusters)
        profile = manifest.databricks.profile
        if yes and (not manifest.databricks.user
                    or lifecycle._verify_databricks_identity(profile) != manifest.databricks.user):
            raise GcpSetupError("Cleanup requires the Databricks user who installed this run")
        workspace = WorkspaceClient(profile=profile)
        api = gcp_client(self.inputs, manifest)
        names = uc_object_names(manifest)
        report = Removal()
        scope_name = secret_scope_name(app_name or self.inputs.app_name, manifest.run_id)
        targets = _WorkspaceTargets(workspace, names, self._guard, manifest.databricks.user)
        credentials, later = targets.reads(manifest, scope_name)
        present = [*later, *credentials]
        round4 = round4_objects(manifest)
        workspace_objects = _round4_standing(workspace, round4)
        standing = inventory(api, scope)
        standing.extend(_direct_residue(api, self._guard, batches=False))
        listed = {(item.type, item.name) for item in standing}
        # The backups the run's clusters left that carry no label: the search can't find them,
        # and `--yes` deletes them with the rest (`run_backups`).
        unlabeled = [name for name in (_short(str(backup.get("name") or ""))
                                       for backup in run_backups(api, manifest, clusters=clusters))
                     if (BACKUP_TYPE, name) not in listed]
        report.found = [
            *(label for label, read in present if _get_or_none(read) is not None),
            *(item.label for item in workspace_objects),
            *(f"GCP {item.type} {item.name}" for item in standing),
            *(f"GCP {BACKUP_TYPE} {name}" for name in unlabeled),
        ]
        # An in-flight create can complete during inventory. Resolve a pending record last.
        app = self._app(manifest, record)
        if app is not None:
            report.found.insert(0, f"Databricks App {app[0]}")
        if not yes and source and _source_present(workspace, source):
            report.found.append(f"Databricks App source {source}")
        for line in report.found:
            print(f"FOUND {line}", flush=True)
        if not yes:
            for item in workspace_objects:
                if not item.sealed:
                    print(f"DRIFT Cleanup would refuse: {item.label} is unsealed", flush=True)
            # Round 6's own inventory too, as AWS's dry run gives it: a seal its cleanup could not
            # verify is named with the command that overrides it, and with a token, everything the
            # forced run would destroy. Nothing is deleted either way.
            self._round6(manifest, workspace, dry_run=True, token=token)
            print("DRY RUN: nothing was removed. Run again with --yes to remove all of it.")
            return report

        _verify_round4_workspace(manifest, workspace, workspace_objects)
        if manifest.round4 is not None:
            _inspect_round4(manifest, workspace)
        if not source and f"secret scope {scope_name}" in report.found:
            raise GcpSetupError("Cannot remove a secret scope without a confirmed App record")
        _check_states(self.generation, self._guard, initial=True)
        # 1. The App first: nothing may start a bout, or restore a copy, while the rest goes.
        if app is not None and self._remove_app(workspace, profile, *app, manifest=manifest):
            report.removed.append(f"Databricks App {app[0]}")
        # The synced tree outlives its App. A previous attempt can have removed just the App.
        if source and _remove_app_source(workspace, self.generation, manifest, record, source):
            label = f"Databricks App source {source}"
            report.found.append(label)
            report.removed.append(label)
        # 2. The per-bout leftovers: a copy holds the peering, which holds the network.
        for copy in delete_copies(api, manifest):
            report.removed.append(f"AlloyDB copy {copy}")
        # Rounds 4 and 6's movers: a running batch bills until it ends, an ended one is still a
        # record of the run's, and the stream and its profiles are the installer's, not Terraform's.
        for line in remove_lanes(api, manifest):
            report.removed.append(line)
        report.removed.append("the per-bout leftovers")
        # 3. Each round's Databricks objects, before Terraform takes the bucket. Round 6's cleanup
        # verifies the round's seal before it deletes anything, and the seal's last read is the
        # baseline row of the round's Delta history, through the SQL warehouse, from the bucket:
        # after the destroy that read fails (SQLSTATE 42P01, the first live uninstall) and the
        # cleanup refuses. Round 4's workspace objects can outlive both the project and the table.
        if self._round6(manifest, workspace, dry_run=False, token=token):
            report.removed.append("Round 6's change feed and schemas")
        if manifest.round4 is not None:
            _remove_round4(manifest, workspace, round4)
            report.removed.append("Round 4's synced table, pipeline and schemas")
        # 4. Terraform, while the Databricks-generated accounts its bindings name still exist: those
        # are the accounts behind the two Unity Catalog credentials, which step 6 deletes.
        _check_states(self.generation, self._guard)
        if self._destroy():
            report.removed.append("infra/gcp")
        _check_states(self.generation, self._guard, destroyed=True)
        # 5. The backups, which outlive their clusters, go once no cluster stands to take another.
        for backup in delete_backups(api, manifest, clusters=clusters):
            report.removed.append(f"AlloyDB backup {backup}")
        # 6. The rest of the Databricks side, once Terraform's bindings are gone: the Lakebase
        # projects (step 3 has removed each round's objects while its project stood), then the
        # catalog, its external locations and both credentials, then the secret scope.
        for project in _project_ids(manifest):
            # Each asked for first, as the dry run does: a rerun finds some already gone, and
            # deleting a project that isn't there is refused ("Project ... not found").
            if _get_or_none(lambda project=project: _project(workspace, manifest, project)) is None:
                continue
            print(f"DELETE Lakebase project {project}", flush=True)
            lifecycle._delete_lakebase_project(manifest, profile, project)
        report.removed.append("the Lakebase projects")
        targets.remove_uc()
        report.removed.append("the Unity Catalog objects")
        if source and _get_or_none(lambda: targets.scope(scope_name)) is not None:
            workspace.secrets.delete_scope(scope_name)
        report.removed.append(f"secret scope {scope_name}")
        # 7. ALL GONE asks again, by name, for everything it removed, not only for what Google
        # labels: a Lakebase project left standing still bills, and so does a backup whose delete
        # failed, which only AlloyDB's own list finds when it carries no label (`run_backups`).
        standing = standing_after_destroy(
            api, scope, backups=lambda: run_backups(api, manifest, clusters=clusters),
            extra=lambda: _direct_residue(api, self._guard, batches=True))
        report.survivors = [
            *(f"GCP {item.type} {item.name}" for item in standing),
            *(label for label, read in present if _get_or_none(read) is not None),
            *(item.label for item in _round4_standing(workspace, round4)),
        ]
        if app_name and _live_app(profile, app_name, final_check=True) is not None:
            report.survivors.append(f"Databricks App {app_name}")
        if source and _source_present(workspace, source):
            report.survivors.append(f"Databricks App source {source}")
        _check_states(self.generation, self._guard, destroyed=True)
        if report.survivors or not all_gone(standing):
            for line in report.survivors:
                print(f"SURVIVES {line}", flush=True)
            raise GcpSetupError(f"{len(report.survivors)} resources of run "
                                f"{manifest.run_id} survive: not ALL GONE")
        archive = self.generation.root.with_name(
            f"{self.generation.root.name}.removed-{datetime.now(UTC):%Y%m%d-%H%M%S}")
        self.generation.root.rename(archive)
        print(f"ALL GONE: run {manifest.run_id}. Its record is kept at {archive}.", flush=True)
        return report

    def _run_unsealed(self, *, yes: bool, force_round6: str = "") -> Removal:
        """Remove an installation whose install stopped before its manifest was written, from its
        provision record, or say there is nothing to remove (the module docstring).

        What such a run can have left goes in the sealed path's order: whatever Terraform's state
        holds, then the backups of the clusters the record and the state name (none unless a
        cluster stood until its first backup), then the two Unity Catalog credentials made for the
        run; then ALL GONE over `unsealed_scope`, those clusters' backups and every Databricks name
        the run ID derives.
        Nothing else of an installation is made before its manifest, so a later stage's object
        beside no manifest (a Lakebase project, the catalog, an external location, the secret
        scope, the App's record or the restore proof's) means the manifest was lost, not left
        unwritten. That is refused before anything is removed: only the manifest seals what those
        stages made. No round's cleanup runs here, before the destroy or after it: Rounds 4 and 6
        are later stages too, so `force_round6` has no seal to override and is refused.
        """

        if not _generation_file(self.generation.provision_record):
            print(nothing_to_remove(self.generation), flush=True)
            return Removal()
        from databricks.sdk import WorkspaceClient

        record = read_provision_record(self.generation)
        if force_round6.strip():
            # Refused rather than ignored: a token typed here was meant for an installation that
            # sealed its Round 6, which this one never did, so it may well name another.
            raise GcpSetupError(
                f"run {record.run_id} has no manifest, so it has no Round 6 seal for "
                "--force-round6 to override: run this again without it. Nothing was removed.")
        self._refuse_later_stages(record, [])
        clusters = self._check_unsealed(record)
        assert self._guard is not None
        print(f"READ  run {record.run_id} from its provision record: its install stopped before "
              "the manifest was written", flush=True)
        workspace = WorkspaceClient(profile=self.inputs.databricks_profile)
        api = gcp_lifecycle.gcp_client(self.inputs)
        identity = unsealed_identity(record)
        targets = _WorkspaceTargets(workspace, uc_object_names(identity), self._guard,
                                    record.databricks_user)
        scope_name = secret_scope_name(self.inputs.app_name, record.run_id)
        credentials, later = targets.reads(identity, scope_name)
        # Read now, while Terraform's state still names what it made.
        scope = unsealed_scope(record, self.generation, self.inputs.project_id)
        standing = inventory(api, scope)
        standing.extend(_direct_residue(api, self._guard, batches=False))
        listed = {(item.type, item.name) for item in standing}

        def backups() -> list[dict[str, Any]]:
            return backups_of(api, record.region, record.run_id, clusters,
                              owner=scope.owner_label)

        # The backups the run's clusters left that carry no label, as the sealed path lists them.
        unlabeled = [name for name in (_short(backup["name"]) for backup in backups())
                     if (BACKUP_TYPE, name) not in listed]
        stood = {label for label, read in (*credentials, *later) if _get_or_none(read) is not None}
        resources = len(_state_instances(self.generation.state))
        report = Removal(found=[
            *([f"infra/gcp's Terraform state: {resources} resources"] if resources else []),
            *(label for label, _ in (*credentials, *later) if label in stood),
            *(f"GCP {item.type} {item.name}" for item in standing),
            *(f"GCP {BACKUP_TYPE} {name}" for name in unlabeled),
        ])
        for line in report.found:
            print(f"FOUND {line}", flush=True)
        self._refuse_later_stages(record, [label for label, _ in later if label in stood])
        if not yes:
            print("DRY RUN: nothing was removed. Run again with --yes to remove all of it.")
            return report

        # 1. Terraform, while the Databricks-generated accounts its bindings name still exist. A
        # destroy that fails stops here, with the generation and both credentials kept for a rerun.
        if not self._guard.has_state and (standing or unlabeled):
            raise GcpSetupError("GCP resources remain without terraform.tfstate; restore the "
                                "original state before cleanup")
        _check_states(self.generation, self._guard, initial=True)
        if self._destroy():
            report.removed.append("infra/gcp")
        _check_states(self.generation, self._guard, destroyed=True)
        # 2. The backups, which outlive their clusters, once no cluster stands to take another.
        current = backups()
        if current and not self._guard.has_state:
            raise GcpSetupError("GCP backups remain without terraform.tfstate; not deleting")
        for backup in delete_listed_backups(api, record.region, current):
            report.removed.append(f"AlloyDB backup {backup}")
        # 3. The two Unity Catalog credentials, made for the run before its apply.
        report.removed.extend(targets.remove_uc(credentials_only=True))
        # 4. ALL GONE asks again for everything the run's names reach, in Google and Databricks,
        # the backups of its clusters among them, by the rule step 2 deleted them by.
        standing = standing_after_destroy(
            api, scope, backups=backups, extra=lambda: _direct_residue(api, self._guard,
                                                                       batches=False))
        report.survivors = [
            *(f"GCP {item.type} {item.name}" for item in standing),
            *(label for label, read in (*credentials, *later) if _get_or_none(read) is not None),
            *(f"generation record {path.name}" for path in _later_records(self.generation)),
        ]
        _check_states(self.generation, self._guard, destroyed=True)
        if report.survivors or not all_gone(standing):
            for line in report.survivors:
                print(f"SURVIVES {line}", flush=True)
            raise GcpSetupError(f"{len(report.survivors)} resources of run {record.run_id} "
                                "survive: not ALL GONE")
        archive = self.generation.root.with_name(
            f"{self.generation.root.name}.removed-{datetime.now(UTC):%Y%m%d-%H%M%S}")
        self.generation.root.rename(archive)
        print(f"ALL GONE: run {record.run_id}. Its record is kept at {archive}.", flush=True)
        return report

    def _check_unsealed(self, record: ProvisionRecord) -> frozenset[str]:
        """What a removal from the record needs before it reads anything: Terraform's variables
        beside its state (a destroy can't evaluate `infra/gcp` without them), a state and a backup
        that agree with the record, and the Databricks identity the record sealed. Returns the
        verified cluster IDs, never additional IDs supplied by the state."""

        project = self.inputs.project_id
        if ((record.project_id and project != record.project_id)
                or (record.databricks_profile
                    and self.inputs.databricks_profile != record.databricks_profile)):
            raise GcpSetupError("Cleanup targets differ from provision.json; nothing was removed")
        self._guard = _generation_guard(
            self.generation, record=record, project=project,
            project_number=lambda: gcp_lifecycle.gcp_client(self.inputs).project_number())
        _check_states(self.generation, self._guard, initial=True)
        user = lifecycle._verify_databricks_identity(self.inputs.databricks_profile)
        if user != record.databricks_user:
            raise GcpSetupError(
                f"run {record.run_id} was set up by {record.databricks_user}, not {user}: set "
                "DATABRICKS_PROFILE to the profile that installed it (an env file's value wins "
                "over an exported one, as it did for the install), then run this again")
        return self._guard.clusters

    def _refuse_later_stages(self, record: ProvisionRecord, standing: list[str]) -> None:
        """Refuse a lost manifest, even when only a later stage's local record survives."""

        files = [f"the {what} {path.name}"
                 for path, what in _later_records(self.generation).items()]
        beyond = [*standing, *files]
        if beyond:
            raise GcpSetupError(
                f"run {record.run_id} has no manifest, but it went past its first apply: "
                f"{'; '.join(beyond)} {'is' if len(beyond) == 1 else 'are'} made only once a "
                "manifest exists. Its manifest was lost, not left unwritten, and only the manifest "
                f"seals what those later stages made: put it back at {self.generation.manifest}, "
                "then run this again. Nothing was removed.")

    def _round6(self, manifest: DemoManifest, workspace: Any, *, dry_run: bool, token: str) -> bool:
        """Round 6's own cleanup (`round6_lifecycle.cleanup_round6`), its lines printed, while the
        round's Lakebase project stands; returns whether it ran.

        `token` is `--force-round6`'s, empty unless the operator typed one: it downgrades the seal
        check alone to a recorded override. Its audit record (`round6-force.jsonl`) is written into
        the generation, as AWS's lands beside its manifest, so the archive at ALL GONE keeps it with
        the installation's record. A dry run deletes nothing, with a token or without.
        """

        if manifest.round6 is None or _get_or_none(
                lambda: _project(workspace, manifest, manifest.round_lakebase(6).project_id)
        ) is None:
            return False
        from .round6_lifecycle import cleanup_round6

        for line in cleanup_round6(manifest, dry_run=dry_run, workspace=workspace,
                                   force_token=token, state_dir=self.generation.root):
            print(line, flush=True)
        return True

    def _remove_app(self, workspace: Any, profile: str, name: str, client_id: str, *,
                    manifest: DemoManifest) -> bool:
        """Delete the App this installation made, once a read shows it is still that one. It is
        gone already only on the CLI's word that it isn't there (`_live_app`): a read that fails
        any other way stops the removal before anything the App could use goes."""

        live = _live_app(profile, name)
        if live is None:
            return False
        if live.get("service_principal_client_id") != client_id:
            raise GcpSetupError(f"the Databricks App {name} isn't the one this installation made: "
                                "it is left alone")
        active = live.get("active_deployment")
        source = app_source_path(manifest, name)
        if live.get("pending_deployment") is not None or (active is not None and (
                not isinstance(active, dict) or active.get("mode") != "SNAPSHOT"
                or _workspace_path(active.get("source_code_path")) != source)):
            raise GcpSetupError("Databricks App has a pending deployment or a different source")
        # A first create can predate both the restore proof and any source sync.
        if (active is not None or _generation_file(self.generation.restore_proof)
                or _generation_file(_source_record(self.generation))):
            _remove_app_source(workspace, self.generation, manifest,
                               {"name": name, "client_id": client_id}, source,
                               verify_only=True, active=active)
        print(f"DELETE Databricks App {name}", flush=True)
        deleted = _databricks(profile, "apps", "delete", name)
        if deleted.returncode != 0:
            detail = lifecycle._redact_databricks_secrets(_tail(deleted, 3))
            raise GcpSetupError(f"could not delete the Databricks App {name}: {detail}")
        if _live_app(profile, name, final_check=True) is not None:
            raise GcpSetupError(f"Databricks App {name} still exists after delete; leaving its "
                                "dependencies in place. Retry once the App is gone.")
        return True

    def _destroy(self) -> bool:
        return destroy_infra(self.generation, guard=self._guard)


__all__ = [
    "ALL_GONE_POLL_SECONDS",
    "ALL_GONE_SETTLE_SECONDS",
    "BACKUP_DELETE_BOUND_SECONDS",
    "BACKUP_TYPE",
    "BUCKET_PREFIXES",
    "DESTROY_PASSWORD_PLACEHOLDER",
    "GcpUninstall",
    "INFRA_NAME_PREFIX",
    "INFRA_NAT_ADDRESS_COUNT",
    "INFRA_ROUND_KEYS",
    "RESTORE_PROOF_SUFFIX",
    "Removal",
    "Round4Object",
    "TERRAFORM_ROOT",
    "UNSEALED_SETTINGS",
    "app_client_id",
    "app_source_path",
    "backups_of",
    "cancel_batches",
    "check_cluster_state",
    "databricks_absent",
    "delete_backups",
    "delete_batches",
    "delete_copies",
    "delete_listed_backups",
    "env_file",
    "env_file_settings",
    "generation_variables",
    "infra_cluster_names",
    "infra_named_resources",
    "inputs_from_provision_record",
    "nothing_to_remove",
    "read_app_record",
    "read_provision_record",
    "remove_lanes",
    "remove_stream",
    "destroy_infra",
    "gcp_client",
    "restore_proofs",
    "round4_objects",
    "round6_names",
    "run_backups",
    "run_clusters",
    "secret_scope_name",
    "standing_after_destroy",
    "state_backup",
    "still_standing",
    "terraform_environment",
    "uc_object_names",
    "unsealed_clusters",
    "unsealed_identity",
    "unsealed_scope",
    "unsealed_settings",
]
