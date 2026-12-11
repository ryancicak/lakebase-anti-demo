"""The GCP edition's uninstall (design section 10): what the installation made, removed in an order
its dependencies allow, then proof that none of it is left (ALL GONE).

`./antidemo gcp-cleanup` lists what it would remove, and what Round 6's cleanup would refuse on;
`--yes` removes it. Every object is found by the name the manifest seals or the run ID derives,
never by a pattern a stranger's could match:

1. **The App**, if this installation provably made it: it is the one thing that could start a bout
   and restore a new copy while the rest is being removed. Only the Databricks CLI's word that it
   isn't there is its absence: a read of it that fails any other way stops the removal there.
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
   and that read then failed (SQLSTATE 42P01). Round 4's inspection reads only APIs; its objects go
   here beside Round 6's, while their Lakebase project stands.
4. **`terraform destroy`** from the generation (state and variables in `.anti-demo-gcp/`), asked
   again on the refusals a second run gets past. It goes before the rest of the Databricks side so
   the IAM bindings on the two Databricks-generated service accounts are removed while those
   accounts still exist: they go with the two Unity Catalog credentials, in step 6.
5. **The backups:** AlloyDB keeps a cluster's backups after the cluster is deleted, the automated
   ones `infra/gcp/alloydb.tf` labels with the run and its own continuous ones, which carry no
   label. Each one of the run's goes now, newest first, once no cluster stands to take another.
6. **The rest of Databricks:** the seven Lakebase projects, the catalog, the external locations
   and both credentials, the secret scope.
7. **ALL GONE:** nothing in the project carries the run ID or one of the installation's sealed
   names, no backup of one of its clusters is left (AlloyDB's own list, read again by the rule of
   step 5: a continuous backup carries no label for the search to find), no IAM binding names its
   service accounts, and no Databricks object named for it survives.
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
name (`unsealed_scope`). Neither file holds the Databricks profile, so it is read where the
installer got it (`unsealed_settings`). Nothing of Round 6 is made before a manifest, so
`--force-round6` has no seal to override there, and is refused before anything is read. A
generation with neither a manifest nor a provision record never got as far as naming its run: there
is nothing to remove, and nothing is archived.
"""

from __future__ import annotations

import hashlib
import json
import os
import re
import subprocess
import time
from collections.abc import Callable, Iterable, Mapping
from dataclasses import dataclass, field
from datetime import UTC, datetime
from pathlib import Path
from types import SimpleNamespace
from typing import Any

from . import gcp_lifecycle, lifecycle
from .gcp_api import (
    ALLOYDB,
    BATCH_ENDED_STATES,
    OPERATION_QUEUE_RETRY_SECONDS,
    THROTTLE_WAIT_SECONDS,
    GcpClient,
    GcpError,
    _error_of,
)
from .gcp_identity import gcloud_token_source
from .gcp_inventory import (
    RUN_LABEL,
    InventoryScope,
    NamedResource,
    Standing,
    all_gone,
    copy_names,
    inventory,
    named_from_state,
    scope_of,
)
from .gcp_lifecycle import (
    TERRAFORM_ROOT,
    GcpInputs,
    GcpSetupError,
    Generation,
    ProvisionRecord,
)
from .manifest import PROJECT_ROOT, DemoManifest, load_manifest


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
BUCKET_PREFIXES = ("r4_source", "r6_history", "change_feed", "datastream", "runner_archive",
                   "spark_jobs", "spark_jars", "uc_managed")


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

    project = manifest.gcp.project_id if manifest.gcp is not None else inputs.project_id
    return GcpClient(project, token_source=gcloud_token_source(),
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


def _delete_cluster(
    api: GcpClient, region: str, cluster: str, *, bound_seconds: float,
    sleep: Callable[[float], None], clock: Callable[[], float],
) -> dict[str, Any] | None:
    """`delete_cluster` with its instances, sent again while AlloyDB refuses to queue it.

    A copy whose restore or primary is still being made has an operation running, and AlloyDB
    refuses a second with ``ABORTED: unable to queue the operation`` while one runs, as it does on
    an instance (FINDINGS 26): nothing ran, so the delete is sent again within `bound_seconds`.
    """

    started = clock()
    while True:
        try:
            return api.delete_cluster(region, cluster, force=True)
        except GcpError as error:
            if not _queued(error) or clock() - started >= bound_seconds:
                raise
        sleep(OPERATION_QUEUE_RETRY_SECONDS)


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
    deleted: list[str] = []
    for copy in sorted({*copy_names(manifest), *restore_proofs(manifest)}):
        if api.get_cluster(gcp.region, copy) is None:
            continue
        echo(f"DELETE AlloyDB copy {copy}")
        operation = _delete_cluster(api, gcp.region, copy, bound_seconds=bound_seconds,
                                    sleep=sleep, clock=clock)
        if operation is None:
            continue
        state, detail = api.wait_operation(ALLOYDB, operation, bound_seconds=bound_seconds)
        if state != "Succeeded":
            raise GcpSetupError(f"the copy {copy} was not deleted: {state}: {detail}")
        deleted.append(copy)
    return deleted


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

    batches: dict[str, str] = {}
    for item in api.list_batches(region, filter=f"labels.{RUN_LABEL} = {run_id}"):
        batch = _short(str(item.get("name") or ""))
        if not batch:
            continue
        batches[batch] = str(item.get("state") or "")
        if batches[batch] in ("PENDING", "RUNNING"):
            echo(f"CANCEL Spark batch {batch}")
            api.cancel_batch(region, batch)
    return batches


def _batch_ended(api: GcpClient, region: str, batch: str) -> bool:
    current = api.get_batch(region, batch)
    return current is None or current.get("state") in BATCH_ENDED_STATES


def delete_batches(
    api: GcpClient, region: str, batches: Mapping[str, str], *,
    echo: Callable[[str], None] = lambda line: print(line, flush=True),
    sleep: Callable[[float], None] = time.sleep,
    clock: Callable[[], float] = time.monotonic,
) -> list[str]:
    """Delete every batch's record (`batches`, as `cancel_batches` listed them) once it has ended.

    Dataproc deletes only a batch that has ended, so each one still going is read until it has,
    within a park's bound (`gcp_spark.PARK_BOUND_SECONDS`); one still going then is still billing,
    and the uninstall stops and says so. Then every record goes, ended ones included: a batch that
    has ended remains as a record carrying the run's labels, which Cloud Asset indexes and ALL GONE
    counts (the first live install's dry run listed fifteen, SUCCEEDED, CANCELLED and FAILED). One
    already gone is skipped.
    """

    from .gcp_spark import PARK_BOUND_SECONDS, PARK_POLL_SECONDS

    going = {batch for batch, state in batches.items() if state not in BATCH_ENDED_STATES}
    deadline = clock() + PARK_BOUND_SECONDS
    while True:
        going = {batch for batch in sorted(going) if not _batch_ended(api, region, batch)}
        if not going:
            break
        if clock() >= deadline:
            raise GcpSetupError(f"the Spark batches {', '.join(sorted(going))} did not end within "
                                f"{PARK_BOUND_SECONDS:.0f}s of their cancel; they are still "
                                "billing")
        sleep(PARK_POLL_SECONDS)
    removed: list[str] = []
    for batch in batches:
        echo(f"DELETE Spark batch {batch}")
        if api.delete_batch(region, batch):
            removed.append(f"Spark batch {batch}")
    return removed


def round6_names(gcp: Any) -> tuple[str, str, str] | None:
    """Round 6's stream, source profile and destination profile: the seal's names or, for an
    install that stopped before sealing the lane, the names its setup gives them from the r6
    cluster's (`gcp_lanes_setup.ensure_round6_lane`: ``<cluster>-stream``, ``-source`` and
    ``-bucket``). None without an r6 cluster: then nothing could have made a stream."""

    seal = gcp.round6
    if seal is not None:
        return seal.stream, seal.source_profile, seal.destination_profile
    cluster = gcp.clusters.get("r6")
    if cluster is None:
        return None
    return f"{cluster.cluster}-stream", f"{cluster.cluster}-source", f"{cluster.cluster}-bucket"


def remove_stream(
    api: GcpClient, gcp: Any, *, echo: Callable[[str], None], bound_seconds: float,
) -> list[str]:
    """Round 6's stream (paused first, so its delete is clean) and then its two connection
    profiles, each deleted and waited for; what is gone is skipped."""

    from .gcp_api import DATASTREAM
    from .gcp_datastream import STREAM_ACTIVE_STATES, STREAM_PAUSED, set_stream_state

    names = round6_names(gcp)
    if names is None:
        return []
    stream, *profiles = names
    removed: list[str] = []
    current = api.get_stream(gcp.region, stream)
    if current is not None:
        if current.get("state") in STREAM_ACTIVE_STATES:
            echo(f"PAUSE Datastream stream {stream}")
            set_stream_state(api, gcp.region, stream, STREAM_PAUSED, bound_seconds=bound_seconds)
        echo(f"DELETE Datastream stream {stream}")
        operation = api.delete_stream(gcp.region, stream)
        if operation is not None:
            state, detail = api.wait_operation(DATASTREAM, operation, bound_seconds=bound_seconds)
            if state != "Succeeded":
                raise GcpSetupError(f"the stream {stream} was not deleted: {state}: {detail}")
        removed.append(f"Datastream stream {stream}")
    for profile in profiles:
        if api.get_connection_profile(gcp.region, profile) is None:
            continue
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
    batches = cancel_batches(api, gcp.region, manifest.run_id, echo=echo)
    removed = remove_stream(api, gcp, echo=echo, bound_seconds=bound_seconds)
    return [*removed, *delete_batches(api, gcp.region, batches, echo=echo, sleep=sleep,
                                      clock=clock)]


def run_clusters(manifest: DemoManifest) -> frozenset[str]:
    """Every cluster a backup of this installation can name: each round's (Round 5's among them),
    each restore proof's (`restore_proofs`) and Rounds 2 and 3's copies (`copy_names`). A restored
    cluster gets AlloyDB's own continuous backups (Phase 0's copy had its first three hours after
    its restore), so a copy left standing has some too."""

    gcp = manifest.gcp
    if gcp is None:
        return frozenset()
    sealed = {seal.cluster for seal in gcp.clusters.values()}
    round5 = getattr(manifest, "round5_gcp", None)
    if round5 is not None:
        sealed.add(round5.cluster)
    return frozenset({*sealed, *restore_proofs(manifest), *copy_names(manifest)})


def _created(backup: Mapping[str, Any]) -> datetime:
    value = str(backup.get("createTime") or "")
    try:
        moment = datetime.fromisoformat(value.replace("Z", "+00:00"))
    except ValueError:
        return datetime.min.replace(tzinfo=UTC)
    return moment if moment.tzinfo else moment.replace(tzinfo=UTC)


def run_backups(api: GcpClient, manifest: DemoManifest) -> list[dict[str, Any]]:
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
    return backups_of(api, gcp.region, manifest.run_id, run_clusters(manifest))


def backups_of(
    api: GcpClient, region: str, run_id: str, clusters: Iterable[str]
) -> list[dict[str, Any]]:
    """The run's AlloyDB backups in `region`, newest first: each one that carries the run's label
    or was taken of one of `clusters`, by name (`run_backups` says why both)."""

    names = frozenset(clusters)
    mine = [backup for backup in api.list_backups(region)
            if _labels(backup).get(RUN_LABEL) == run_id
            or _short(str(backup.get("clusterName") or "")) in names]
    return sorted(mine, key=_created, reverse=True)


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
    return delete_listed_backups(api, gcp.region, run_backups(api, manifest),
                                 bound_seconds=bound_seconds, echo=echo)


def delete_listed_backups(
    api: GcpClient, region: str, backups: Iterable[Mapping[str, Any]], *,
    bound_seconds: float = BACKUP_DELETE_BOUND_SECONDS,
    echo: Callable[[str], None] = lambda line: print(line, flush=True),
) -> list[str]:
    """`delete_backups` for backups already listed (`backups_of`), newest first, in `region`:
    each cluster's chain newest first, the chains side by side. Returns the names of those gone."""

    chains: dict[str, list[str]] = {}
    for backup in backups:
        chains.setdefault(_short(str(backup.get("clusterName") or "")), []).append(
            _short(str(backup.get("name") or "")))
    gone: list[str] = []
    while any(chains.values()):
        started: list[tuple[str, dict[str, Any] | None]] = []
        for cluster in sorted(chains):
            if not chains[cluster]:
                continue
            backup = chains[cluster].pop(0)
            echo(f"DELETE AlloyDB backup {backup}")
            try:
                started.append((backup, api.delete_backup(region, backup,
                                                          bound_seconds=bound_seconds)))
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


def _says_absent(text: str) -> bool:
    lowered = text.lower()
    return any(marker in lowered for marker in _ABSENT_MARKERS)


def _absent(error: BaseException) -> bool:
    """Any of the SDK's NotFound family, whatever it says (the Azure uninstall's reading)."""

    from databricks.sdk.errors import NotFound

    if isinstance(error, NotFound):
        return True
    return _says_absent(f"{type(error).__name__} {error}")


def _get_or_none(read: Callable[[], Any]) -> Any:
    try:
        return read()
    except Exception as error:  # the SDK's NotFound, or a gateway's 404 in its words
        if _absent(error):
            return None
        raise


def _live_app(profile: str, name: str) -> dict[str, Any] | None:
    """The Databricks App `name` as `databricks apps get` answers, or None when the CLI says it
    isn't there, in `_absent`'s words. A read that fails any other way (a refusal, a network that
    didn't answer, a login that ran out) says nothing about the App, which may still stand and
    bill, so it stops the removal. It is read before anything is removed."""

    live = _databricks(profile, "apps", "get", name)
    if live.returncode == 0:
        return json.loads(live.stdout)
    if _says_absent(f"{live.stdout or ''}\n{live.stderr or ''}"):
        return None
    raise GcpSetupError(f"could not read the Databricks App {name}, so it may still stand; "
                        f"nothing was removed: {_tail(live, 3)}")


def _project_standing(manifest: DemoManifest, round_number: int) -> bool:
    """Whether that round's Lakebase project still stands."""

    project = manifest.round_lakebase(round_number).project_id
    return lifecycle._get_lakebase_project_or_none(manifest, project_id=project) is not None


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


def terraform_environment(generation: Generation) -> dict[str, str]:
    """The destroy's environment: the clusters' password for Terraform's required ephemeral
    variable (never sent anywhere by a destroy), and automation mode."""

    password = (generation.admin_password.read_text(encoding="utf-8").strip()
                if generation.admin_password.exists() else "")
    return {**os.environ, "TF_VAR_alloydb_password": password or DESTROY_PASSWORD_PLACEHOLDER,
            "TF_IN_AUTOMATION": "1"}


def destroy_infra(
    generation: Generation,
    *,
    run: Callable[..., subprocess.CompletedProcess[str]] = subprocess.run,
    sleep: Callable[[float], None] = time.sleep,
    echo: Callable[[str], None] = lambda line: print(line, flush=True),
) -> bool:
    """`terraform destroy` of `infra/gcp` from the generation's state and variables.

    Returns False when the generation holds no state (an install that stopped before its apply):
    there is nothing for Terraform to destroy, and the inventory still proves what stands. Asked
    again, up to `DESTROY_ATTEMPTS` times, only when every error is one a second run gets past.
    """

    if not generation.state.exists():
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
        echo(f"DESTROY infra/gcp (attempt {attempt} of {DESTROY_ATTEMPTS})")
        result = terraform("destroy", "-input=false", "-no-color", "-auto-approve",
                           f"-var-file={generation.tfvars}", timeout=5400)
        if result.returncode == 0:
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


# --- An installation with no manifest -------------------------------------------------------------

#: `infra/gcp/variables.tf`'s default `name_prefix`. `gcp_lifecycle.terraform_vars` never writes
#: one, so a generation's variables name another only if edited by hand, and then theirs is used.
INFRA_NAME_PREFIX = "lakebase-anti-demo"
#: `infra/gcp/variables.tf`'s default `nat_address_count`, which `terraform_vars` never writes
#: either: Cloud NAT's addresses are ``<installation>-nat``, then ``-nat-2`` up to the count.
INFRA_NAT_ADDRESS_COUNT = 4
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


def _state_instances(path: Path) -> list[tuple[str, Mapping[str, Any]]]:
    """Each managed resource instance a Terraform state holds, as (type, attributes); none
    without a state."""

    if not path.exists():
        return []
    state = json.loads(path.read_text(encoding="utf-8"))
    if not isinstance(state, dict):
        raise ValueError("it is not a Terraform state")
    return [(str(resource.get("type") or ""), instance.get("attributes") or {})
            for resource in state.get("resources") or []
            if resource.get("mode") in (None, "managed")
            for instance in resource.get("instances") or []]


def read_provision_record(generation: Generation) -> ProvisionRecord:
    """The generation's provision record, or a refusal that names the file."""

    path = generation.provision_record
    try:
        return ProvisionRecord.read(path)
    except (KeyError, TypeError, ValueError) as error:
        raise GcpSetupError(f"the provision record {path} can't be read "
                            f"({type(error).__name__}: {error}), so it names no run to remove"
                            ) from error


def generation_variables(generation: Generation) -> dict[str, Any]:
    """Terraform's variables as the generation keeps them; none before the first provision wrote
    them."""

    path = generation.tfvars
    if not path.exists():
        return {}
    try:
        variables = json.loads(path.read_text(encoding="utf-8"))
    except ValueError:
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


def _nat_address_count(variables: Mapping[str, Any]) -> int:
    """How many NAT addresses the apply was given: the variables' `nat_address_count`, written
    only by hand, else the default."""

    return int(variables.get("nat_address_count") or INFRA_NAT_ADDRESS_COUNT)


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

    The provision record holds the run's identity, region and zone, and Terraform's variables, once
    written, the project the apply ran in, which is where Terraform's state is, whatever has been
    exported since. Neither holds the Databricks profile, which only the manifest seals, so it, and
    the project before the variables exist, are read where the installer got them
    (`unsealed_settings`). A setting in neither place stops the removal by name before anything is
    read or removed.
    """

    record = read_provision_record(generation)
    variables = generation_variables(generation)
    settings, sources = unsealed_settings(environ)
    if str(variables.get("project") or "").strip():
        settings["GCP_PROJECT"] = str(variables["project"]).strip()
        sources["GCP_PROJECT"] = "Terraform's variables"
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
        operator_cidr=str(variables.get("operator_cidr") or ""), zone=record.zone,
        policy_labels=dict(variables.get("policy_labels") or {}),
        lease_date_label=variables.get("lease_date_label") or None,
        app_name=settings["DATABRICKS_APP_NAME"] or "lakebase-anti-demo")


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

    variables = generation_variables(generation)
    stable_id, prefix = _stable_id_and_prefix(record, variables)
    named: dict[tuple[str, str], NamedResource] = {}
    for item in (*infra_named_resources(record.run_id, stable_id, project=project,
                                        region=record.region, name_prefix=prefix,
                                        nat_address_count=_nat_address_count(variables)),
                 *named_from_state(generation.state), *named_from_state(state_backup(generation))):
        named.setdefault((item.kind, item.name), item)
    accounts = [item.name for item in named.values() if item.kind == "service_account"]
    accounts += [str(variables[key]) for key in ("service_credential_service_account",
                                                  "storage_credential_service_account")
                 if variables.get(key)]
    return InventoryScope(
        run_id=record.run_id, region=record.region, copies=copy_names(record.run_id),
        named=tuple(named.values()),
        members=tuple(dict.fromkeys(f"serviceAccount:{email}" for email in accounts)))


def unsealed_clusters(record: ProvisionRecord, generation: Generation) -> frozenset[str]:
    """Every cluster a backup of a run with no manifest can name: each round's as
    `infra/gcp/locals.tf` names it (`infra_cluster_names`), and as Terraform's state and its backup
    name it. A continuous backup carries no label (`run_backups`), so its cluster's name is the only
    way to know it for the run's."""

    stable_id, prefix = _stable_id_and_prefix(record, generation_variables(generation))
    names = set(infra_cluster_names(record.run_id, stable_id, name_prefix=prefix).values())
    for path in (generation.state, state_backup(generation)):
        names.update(str(attributes.get("cluster_id") or "")
                     for kind, attributes in _state_instances(path)
                     if kind == "google_alloydb_cluster")
    names.discard("")
    return frozenset(names)


def nothing_to_remove(generation: Generation) -> str:
    """What `gcp-cleanup` says where no install got as far as naming its run."""

    if not generation.root.exists():
        return (f"NOTHING TO REMOVE: there is no GCP installation here ({generation.root} does not "
                "exist).")
    return (f"NOTHING TO REMOVE: {generation.root} holds no manifest and no provision record, so "
            "no install here got as far as naming its run, and nothing of one was made. The "
            "directory is left as it is.")


class GcpUninstall:
    def __init__(self, inputs: GcpInputs, generation: Generation | None = None) -> None:
        self.inputs = inputs
        self.generation = generation or Generation()

    def _app(self, manifest: DemoManifest) -> tuple[str, str] | None:
        """The App this installation made, by its record, or None.

        A record that says only that a create was pending names an App that may stand anyway: its
        create can fail after making it. Such an App is removed only on the same proof that adopts
        it (`gcp_lifecycle.app_made_by_installation`, the installer's), and is called absent only
        on the CLI's word that it isn't there (`_live_app`).
        """

        path = self.generation.app_record
        record = json.loads(path.read_text(encoding="utf-8")) if path.exists() else {}
        if record.get("created") and record.get("client_id"):
            return str(record["name"]), str(record["client_id"])
        if not record.get("creation_pending") or not record.get("name"):
            return None
        proof = getattr(gcp_lifecycle, "app_made_by_installation", None)
        if proof is None:
            print(f"KEEP  Databricks App {record['name']}: its create never confirmed, and no "
                  "proof of this installation's making is available; it is left alone",
                  flush=True)
            return None
        app = _live_app(self.inputs.databricks_profile, str(record["name"]))
        if app is None:
            return None
        client_id = str(app.get("service_principal_client_id") or "")
        if not client_id or not proof(app, manifest):
            return None
        return str(record["name"]), client_id

    def run(self, *, yes: bool, force_round6: str = "") -> Removal:
        """List the installation, or with `yes` remove it to ALL GONE (the module docstring).

        `force_round6` is the operator's `--force-round6` token, empty on every ordinary run. It
        reaches one check, Round 6's seal verification (`_round6`). Round 6's cleanup holds the
        token to this installation itself, but only once the App, the copies and the lanes are
        gone, so it is held here first, before anything is read or removed, as AWS's cleanup holds
        it before its first delete.
        """

        if not self.generation.manifest.exists():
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
        profile = self.inputs.databricks_profile
        workspace = WorkspaceClient(profile=profile)
        api = gcp_client(self.inputs, manifest)
        names = uc_object_names(manifest)
        app = self._app(manifest)
        report = Removal()
        scope_name = secret_scope_name(self.inputs.app_name, manifest.run_id)
        # The inventory's scope is read now, while Terraform's state still names what it made.
        scope = scope_of(manifest, self.generation.state)
        # Only what is there: each one asked for by its own name.
        present: list[tuple[str, Callable[[], Any]]] = [
            *((f"Lakebase project {project}",
               lambda project=project: lifecycle._get_lakebase_project_or_none(
                   manifest, project_id=project)) for project in _project_ids(manifest)),
            (f"catalog {names['catalog']} and its schemas",
             lambda: workspace.catalogs.get(names["catalog"])),
            *((f"external location {location}",
               lambda location=location: workspace.external_locations.get(location))
              for location in names["external_locations"].values()),
            (f"storage credential {names['storage_credential']}",
             lambda: workspace.storage_credentials.get(names["storage_credential"])),
            (f"service credential {names['app_service_credential']}",
             lambda: workspace.credentials.get_credential(names["app_service_credential"])),
            (f"secret scope {scope_name}", lambda: workspace.secrets.list_secrets(scope_name)),
        ]
        standing = inventory(api, scope)
        listed = {(item.type, item.name) for item in standing}
        # The backups the run's clusters left that carry no label: the search can't find them,
        # and `--yes` deletes them with the rest (`run_backups`).
        unlabeled = [name for name in (_short(str(backup.get("name") or ""))
                                       for backup in run_backups(api, manifest))
                     if (BACKUP_TYPE, name) not in listed]
        report.found = [
            *([f"Databricks App {app[0]}"] if app else []),
            *(label for label, read in present if _get_or_none(read) is not None),
            *(f"GCP {item.type} {item.name}" for item in standing),
            *(f"GCP {BACKUP_TYPE} {name}" for name in unlabeled),
        ]
        for line in report.found:
            print(f"FOUND {line}", flush=True)
        if not yes:
            # Round 6's own inventory too, as AWS's dry run gives it: a seal its cleanup could not
            # verify is named with the command that overrides it, and with a token, everything the
            # forced run would destroy. Nothing is deleted either way.
            self._round6(manifest, workspace, dry_run=True, token=token)
            print("DRY RUN: nothing was removed. Run again with --yes to remove all of it.")
            return report

        # 1. The App first: nothing may start a bout, or restore a copy, while the rest goes.
        if app is not None:
            self._remove_app(workspace, profile, *app, manifest=manifest)
            report.removed.append(f"Databricks App {app[0]}")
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
        # cleanup refuses. Round 4's inspection reads only APIs, and its synced table and pipeline
        # go here, while their project stands. A removal that stopped part way is run again, so
        # each round's objects are removed only while its Lakebase project stands. Once it's gone,
        # what they were lived in it or in the catalog, which step 6 removes with `force`.
        if self._round6(manifest, workspace, dry_run=False, token=token):
            report.removed.append("Round 6's change feed and schemas")
        if manifest.round4 is not None and _project_standing(manifest, 4):
            inventory_round4 = lifecycle._inspect_round4_for_cleanup(manifest)
            lifecycle._delete_round4_resources(manifest, inventory_round4)
            report.removed.append("Round 4's synced table, pipeline and schemas")
        elif manifest.round4 is not None:
            # A workspace object, outside the project and the catalog: removed by its sealed ID.
            pipeline_id = manifest.round4.pipeline_id
            if _get_or_none(lambda: workspace.pipelines.get(pipeline_id)) is not None:
                print(f"DELETE Round 4's pipeline {pipeline_id}", flush=True)
                workspace.pipelines.delete(pipeline_id)
            report.removed.append("Round 4's pipeline")
        # 4. Terraform, while the Databricks-generated accounts its bindings name still exist: those
        # are the accounts behind the two Unity Catalog credentials, which step 6 deletes.
        if self._destroy():
            report.removed.append("infra/gcp")
        # 5. The backups, which outlive their clusters, go once no cluster stands to take another.
        for backup in delete_backups(api, manifest):
            report.removed.append(f"AlloyDB backup {backup}")
        # 6. The rest of the Databricks side, once Terraform's bindings are gone: the Lakebase
        # projects (step 3 has removed each round's objects while its project stood), then the
        # catalog, its external locations and both credentials, then the secret scope.
        for project in _project_ids(manifest):
            # Each asked for first, as the dry run does: a rerun finds some already gone, and
            # deleting a project that isn't there is refused ("Project ... not found").
            if lifecycle._get_lakebase_project_or_none(manifest, project_id=project) is None:
                continue
            print(f"DELETE Lakebase project {project}", flush=True)
            lifecycle._delete_lakebase_project(manifest, profile, project)
        report.removed.append("the Lakebase projects")
        self._remove_unity_catalog(workspace, names)
        report.removed.append("the Unity Catalog objects")
        if _get_or_none(lambda: workspace.secrets.list_secrets(scope_name)) is not None:
            workspace.secrets.delete_scope(scope_name)
        report.removed.append(f"secret scope {scope_name}")
        # 7. ALL GONE asks again, by name, for everything it removed, not only for what Google
        # labels: a Lakebase project left standing still bills, and so does a backup whose delete
        # failed, which only AlloyDB's own list finds when it carries no label (`run_backups`).
        standing = standing_after_destroy(api, scope, backups=lambda: run_backups(api, manifest))
        report.survivors = [
            *(f"GCP {item.type} {item.name}" for item in standing),
            *(label for label, read in present if _get_or_none(read) is not None),
        ]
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

        if not self.generation.provision_record.exists():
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
        self._check_unsealed(record)
        print(f"READ  run {record.run_id} from its provision record: its install stopped before "
              "the manifest was written", flush=True)
        workspace = WorkspaceClient(profile=self.inputs.databricks_profile)
        api = gcp_lifecycle.gcp_client(self.inputs)
        names = uc_object_names(unsealed_identity(record))
        credentials, later = self._unsealed_reads(record, workspace, names)
        # Read now, while Terraform's state still names what it made.
        scope = unsealed_scope(record, self.generation, self.inputs.project_id)
        clusters = unsealed_clusters(record, self.generation)
        standing = inventory(api, scope)
        listed = {(item.type, item.name) for item in standing}
        # The backups the run's clusters left that carry no label, as the sealed path lists them.
        unlabeled = [name for name in (_short(str(backup.get("name") or "")) for backup in
                                       backups_of(api, record.region, record.run_id, clusters))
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
        if self._destroy():
            report.removed.append("infra/gcp")
        # 2. The backups, which outlive their clusters, once no cluster stands to take another.
        for backup in delete_listed_backups(
                api, record.region, backups_of(api, record.region, record.run_id, clusters)):
            report.removed.append(f"AlloyDB backup {backup}")
        # 3. The two Unity Catalog credentials, made for the run before its apply.
        report.removed.extend(self._remove_credentials(workspace, names))
        # 4. ALL GONE asks again for everything the run's names reach, in Google and Databricks,
        # the backups of its clusters among them, by the rule step 2 deleted them by.
        standing = standing_after_destroy(api, scope, backups=lambda: backups_of(
            api, record.region, record.run_id, clusters))
        report.survivors = [
            *(f"GCP {item.type} {item.name}" for item in standing),
            *(label for label, read in (*credentials, *later) if _get_or_none(read) is not None),
        ]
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

    def _check_unsealed(self, record: ProvisionRecord) -> None:
        """What a removal from the record needs before it reads anything: Terraform's variables
        beside its state (a destroy can't evaluate `infra/gcp` without them), a state and a backup
        that read as JSON (an apply killed while writing one can leave it cut short), and the
        Databricks identity the record sealed, which every resumed install checks the same way."""

        if self.generation.state.exists() and not self.generation.tfvars.exists():
            raise GcpSetupError(
                f"run {record.run_id}: Terraform's state is in {self.generation.root} but its "
                f"variables ({self.generation.tfvars.name}) are not, and a destroy can't evaluate "
                "infra/gcp without them. Put the file back, then run this again. Nothing was "
                "removed.")
        for path in (self.generation.state, state_backup(self.generation)):
            try:
                _state_instances(path)
            except ValueError as error:
                raise GcpSetupError(
                    f"run {record.run_id}: Terraform's state {path} can't be read ({error}), so "
                    "neither the destroy nor the check after it could use it. Nothing was "
                    "removed.") from error
        user = lifecycle._verify_databricks_identity(self.inputs.databricks_profile)
        if user != record.databricks_user:
            raise GcpSetupError(
                f"run {record.run_id} was set up by {record.databricks_user}, not {user}: set "
                "DATABRICKS_PROFILE to the profile that installed it (an env file's value wins "
                "over an exported one, as it did for the install), then run this again")

    def _unsealed_reads(
        self, record: ProvisionRecord, workspace: Any, names: Mapping[str, Any],
    ) -> tuple[list[tuple[str, Callable[[], Any]]], list[tuple[str, Callable[[], Any]]]]:
        """Each Databricks object the run's IDs name, as a read by that name: the two credentials
        a stopped provision makes, and what only a later stage makes (`_run_unsealed`)."""

        identity = unsealed_identity(record)
        profile = self.inputs.databricks_profile
        scope_name = secret_scope_name(self.inputs.app_name, record.run_id)
        credentials: list[tuple[str, Callable[[], Any]]] = [
            (f"storage credential {names['storage_credential']}",
             lambda: workspace.storage_credentials.get(names["storage_credential"])),
            (f"service credential {names['app_service_credential']}",
             lambda: workspace.credentials.get_credential(names["app_service_credential"])),
        ]
        later: list[tuple[str, Callable[[], Any]]] = [
            *((f"Lakebase project {project}",
               lambda project=project: lifecycle._get_lakebase_project_or_none(
                   identity, project_id=project, profile=profile))
              for project in _project_ids(identity)),
            (f"catalog {names['catalog']} and its schemas",
             lambda: workspace.catalogs.get(names["catalog"])),
            *((f"external location {location}",
               lambda location=location: workspace.external_locations.get(location))
              for location in names["external_locations"].values()),
            (f"secret scope {scope_name}", lambda: workspace.secrets.list_secrets(scope_name)),
        ]
        return credentials, later

    def _refuse_later_stages(self, record: ProvisionRecord, standing: list[str]) -> None:
        """Stop before anything is removed when a run with no manifest went past its first apply:
        `standing` is what a later stage made that still stands, and two of the generation's files
        are written only once a manifest exists."""

        files = [f"the {what} {path.name}" for what, path in (
            ("App's record", self.generation.app_record),
            ("restore proof's record", self.generation.restore_proof)) if path.exists()]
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

        if manifest.round6 is None or not _project_standing(manifest, 6):
            return False
        from .round6_lifecycle import cleanup_round6

        for line in cleanup_round6(manifest, dry_run=dry_run, workspace=workspace,
                                   force_token=token, state_dir=self.generation.root):
            print(line, flush=True)
        return True

    @staticmethod
    def _remove_credentials(workspace: Any, names: Mapping[str, Any]) -> list[str]:
        """The run's two Unity Catalog credentials, the App's service credential first, as
        `_remove_unity_catalog` removes them. One already gone is skipped."""

        removed: list[str] = []
        credential = names["app_service_credential"]
        if _get_or_none(lambda: workspace.credentials.get_credential(credential)) is not None:
            print(f"DELETE service credential {credential}", flush=True)
            workspace.credentials.delete_credential(credential, force=True)
            removed.append(f"service credential {credential}")
        storage = names["storage_credential"]
        if _get_or_none(lambda: workspace.storage_credentials.get(storage)) is not None:
            print(f"DELETE storage credential {storage}", flush=True)
            workspace.storage_credentials.delete(storage, force=True)
            removed.append(f"storage credential {storage}")
        return removed

    @staticmethod
    def _remove_app(workspace: Any, profile: str, name: str, client_id: str, *,
                    manifest: DemoManifest) -> None:
        """Delete the App this installation made, once a read shows it is still that one. It is
        gone already only on the CLI's word that it isn't there (`_live_app`): a read that fails
        any other way stops the removal before anything the App could use goes."""

        live = _live_app(profile, name)
        if live is None:
            return
        if live.get("service_principal_client_id") != client_id:
            raise GcpSetupError(f"the Databricks App {name} isn't the one this installation made: "
                                "it is left alone")
        print(f"DELETE Databricks App {name}", flush=True)
        deleted = _databricks(profile, "apps", "delete", name)
        if deleted.returncode != 0:
            raise GcpSetupError(f"could not delete the Databricks App {name}: {_tail(deleted, 3)}")
        source = f"/Workspace/Users/{manifest.databricks.user}/{name}"
        if _get_or_none(lambda: workspace.workspace.get_status(source)) is not None:
            workspace.workspace.delete(source, recursive=True)

    @staticmethod
    def _remove_unity_catalog(workspace: Any, names: dict[str, Any]) -> None:
        if _get_or_none(lambda: workspace.catalogs.get(names["catalog"])) is not None:
            print(f"DELETE catalog {names['catalog']}", flush=True)
            workspace.catalogs.delete(names["catalog"], force=True)
        credential = names["app_service_credential"]
        if _get_or_none(lambda: workspace.credentials.get_credential(credential)) is not None:
            workspace.credentials.delete_credential(credential, force=True)
        for location in names["external_locations"].values():
            if _get_or_none(lambda name=location: workspace.external_locations.get(name)):
                workspace.external_locations.delete(location, force=True)
        storage = names["storage_credential"]
        if _get_or_none(lambda: workspace.storage_credentials.get(storage)) is not None:
            workspace.storage_credentials.delete(storage, force=True)

    def _destroy(self) -> bool:
        return destroy_infra(self.generation)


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
    "TERRAFORM_ROOT",
    "UNSEALED_SETTINGS",
    "backups_of",
    "cancel_batches",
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
    "read_provision_record",
    "remove_lanes",
    "remove_stream",
    "destroy_infra",
    "gcp_client",
    "restore_proofs",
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
