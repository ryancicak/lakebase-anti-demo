"""The GCP edition's uninstall (design section 10): what the installation made, removed in an order
its dependencies allow, then proof that none of it is left (ALL GONE).

`./antidemo gcp-cleanup` lists what it would remove, and what Round 6's cleanup would refuse on;
`--yes` removes it. Every object is found by the name the manifest seals or the run ID derives,
never by a pattern a stranger's could match:

1. **The App**, if this installation provably made it: it is the one thing that could start a bout
   and restore a new copy while the rest is being removed. Confirm its absence before removing
   anything else and again at ALL GONE. A failed or ambiguous lookup stops the removal.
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
name (`unsealed_scope`). Older records without a Databricks profile fall back to the installer's
settings (`unsealed_settings`). Nothing of Round 6 is made before a manifest, so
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
from urllib.parse import quote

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
    MANAGED_BY_LABEL,
    RUN_LABEL,
    InventoryScope,
    NamedResource,
    Standing,
    all_gone,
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
)
from .gcp_manifest import MANAGED_BY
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


def _clusters_from_first_seal(manifest: DemoManifest) -> dict[str, str] | None:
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
    return inferred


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
    variables = variables or {}
    rounds = _infra_clusters(manifest.run_id, manifest.installation_id, gcp.project_id, gcp.region,
                             variables)
    inferred = _clusters_from_first_seal(manifest)
    if inferred is not None:
        if "name_prefix" in variables and inferred != rounds:
            raise GcpSetupError("Terraform's name_prefix differs from the first seal")
        rounds = inferred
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
    return backups_of(api, gcp.region, manifest.run_id,
                      run_clusters(manifest) if clusters is None else clusters)


def backups_of(
    api: GcpClient, region: str, run_id: str, clusters: Iterable[str]
) -> list[dict[str, Any]]:
    """The run's AlloyDB backups in `region`, newest first: each one that carries the run's label
    or was taken of one of `clusters`, by name (`run_backups` says why both)."""

    # A different run's explicit label beats a reused name. Never strip another project or
    # region off a cluster name to establish ownership, or off a backup name to issue a delete.
    names = {api.cluster_path(region, cluster) for cluster in clusters}
    mine = []
    for backup in api.list_backups(region):
        label = _labels(backup).get(RUN_LABEL)
        if label != run_id and (label is not None or backup.get("clusterName") not in names):
            continue
        name = str(backup.get("name") or "")
        if not _short(name) or name != api.backup_path(region, _short(name)):
            raise GcpSetupError("AlloyDB returned a backup without an exact project/region name")
        mine.append(backup)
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


def _absent(error: BaseException) -> bool:
    from databricks.sdk.errors import NotFound, PermissionDenied, Unauthenticated

    if isinstance(error, (PermissionDenied, Unauthenticated)):
        return False
    return databricks_absent(str(error), not_found=isinstance(error, NotFound))


def _get_or_none(read: Callable[[], Any]) -> Any:
    try:
        return read()
    except Exception as error:  # the SDK's NotFound, or a gateway's 404 in its words
        if _absent(error):
            return None
        raise


def read_app_record(manifest: DemoManifest, generation: Generation) -> dict[str, Any]:
    """No App record is normal only before setup sealed an App principal on either round."""

    record = gcp_lifecycle._app_record(generation, None)
    sealed = {seal.app_service_principal_client_id
              for seal in (manifest.round4, manifest.round6) if seal is not None}
    if not record:
        if sealed:
            raise GcpSetupError("Missing app.json for a sealed App; restore the original record")
        return {}
    if sealed and sealed != {record.get("client_id")}:
        raise GcpSetupError("app.json and the round seals disagree on the App client ID")
    return record


def app_client_id(name: str, live: Any) -> str:
    """A malformed successful GET proves neither absence nor a different App's identity."""

    client = live.get("service_principal_client_id") if isinstance(live, dict) else None
    if (not isinstance(client, str) or not re.fullmatch(r"\S+", client)
            or "error_code" in live or live.get("name", name) != name):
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
                    and (not_found or (job_id is not None and isinstance(error, BadRequest)))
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
) -> None:
    """Refuse unsealed candidates, an orphan pipeline without its exact sink, and anything
    unexpected under the directory cleanup removes recursively."""

    sealed = manifest.round4
    job_name, notebook = lifecycle.round4_source_repair_identity(manifest)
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
                    or any(not isinstance(child, dict) or child.get("path") != notebook
                           or child.get("object_type") != "NOTEBOOK"
                           for child in listing.get("objects", []))):
                raise GcpSetupError(f"Cleanup refused: unexpected contents in {item.label}")


def _remove_round4(
    manifest: DemoManifest, workspace: Any, objects: tuple[Round4Object, ...],
) -> None:
    sealed = manifest.round4
    assert sealed is not None
    inventory = lifecycle._inspect_round4_for_cleanup(manifest)
    found = _round4_standing(workspace, objects)
    _verify_round4_workspace(manifest, workspace, found)

    # Shared cleanup can spend 700s waiting for Managed Sync, then deletes a repair job
    # by creator alone. Give it only the sync and schemas. Keep this installation's seal
    # intact, and recheck the current owner and directory contents at their actual deletes.
    sync_only = manifest.model_copy(update={
        "round4": sealed.model_copy(update={"source_repair_job_id": ""}),
    })
    lifecycle._delete_round4_resources(sync_only, inventory)
    for item in found:
        if item.kind not in ("repair job", "repair folder"):
            continue
        current = _round4_standing(workspace, (item,))
        if not current:
            continue
        _verify_round4_workspace(manifest, workspace, current)
        args = (["jobs", "delete", item.name] if item.kind == "repair job"
                else ["workspace", "delete", item.name, "--recursive"])
        lifecycle._run(["databricks", *args, "-p", manifest.databricks.profile], capture=True)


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

#: The installer's default for older generations without a prefix on record.
INFRA_NAME_PREFIX = gcp_lifecycle.INFRA_NAME_PREFIX
#: `infra/gcp/variables.tf`'s default `nat_address_count`, which `terraform_vars` never writes.
#: Cloud NAT's addresses are ``<installation>-nat``, then ``-nat-2`` up to the count.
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


def _state_instances(path: Path) -> list[tuple[str, Mapping[str, Any]]]:
    """Each managed resource instance a Terraform state holds, as (type, attributes); none
    without a state."""

    if not path.exists():
        return []
    state = json.loads(path.read_text(encoding="utf-8"))
    if not isinstance(state, dict) or not isinstance(state.get("resources"), list):
        raise ValueError("it is not a Terraform state")
    instances = []
    for resource in state["resources"]:
        if not isinstance(resource, dict) or not resource.get("type"):
            raise ValueError("invalid Terraform resource")
        if resource.get("mode") == "data":
            continue
        if (resource.get("mode") not in (None, "managed")
                or not isinstance(resource.get("instances"), list)):
            raise ValueError("invalid Terraform resource instances")
        for instance in resource["instances"]:
            if not isinstance(instance, dict) or not isinstance(instance.get("attributes"), dict):
                raise ValueError("invalid Terraform resource attributes")
            instances.append((resource["type"], instance["attributes"]))
    return instances


def check_cluster_state(
    path: Path, *, run_id: str, project: str, region: str, clusters: frozenset[str],
) -> None:
    """State can confirm ownership, not grant it. A stale or foreign state must neither feed
    new names to backup deletion nor be handed to Terraform to destroy."""

    for kind, attrs in _state_instances(path):
        if kind != "google_alloydb_cluster":
            continue
        cluster = attrs.get("cluster_id")
        full_name = f"projects/{project}/locations/{region}/clusters/{cluster}"
        expected = {"project": project, "location": region, "region": region,
                    "name": full_name, "id": full_name}
        label_sets = (attrs.get(key, {}) for key in
                      ("labels", "terraform_labels", "effective_labels"))
        if (not isinstance(cluster, str) or cluster not in clusters
                or any(attrs.get(key, value) != value for key, value in expected.items())
                or any(not isinstance(labels, dict) or labels.get(RUN_LABEL, run_id) != run_id
                       or labels.get(MANAGED_BY_LABEL, MANAGED_BY) != MANAGED_BY
                       for labels in label_sets)):
            raise GcpSetupError(f"Terraform's state {path.name} names an AlloyDB cluster whose "
                                "ownership cannot be verified for this installation")


def _check_states(
    generation: Generation, run_id: str, project: str, region: str, clusters: frozenset[str],
) -> None:
    for path in (generation.state, state_backup(generation)):
        try:
            check_cluster_state(path, run_id=run_id, project=project, region=region,
                                clusters=clusters)
        except (OSError, ValueError) as error:
            raise GcpSetupError(
                f"run {run_id}: Terraform's state {path} can't be read ({error}), so neither "
                "the destroy nor the check after it could use it. Nothing was removed.") from error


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
        named=tuple(named.values()), clusters=unsealed_clusters(record, generation),
        members=tuple(dict.fromkeys(f"serviceAccount:{email}" for email in accounts)))


def unsealed_clusters(record: ProvisionRecord, generation: Generation) -> frozenset[str]:
    """Names for the read-only inventory, including any discrepancies in the state and backup.
    Only the IDs verified separately by `_check_unsealed` authorize backup deletion."""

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
        record = read_app_record(manifest, self.generation)
        app_name = record.get("name")
        clusters = run_clusters(manifest, variables=generation_variables(self.generation))
        _check_states(self.generation, manifest.run_id, manifest.gcp.project_id,
                      manifest.gcp.region, clusters)
        # Freeze the same scope for discovery, deletion and every final read before destroy
        # replaces the state and can rotate its backup.
        scope = scope_of(manifest, self.generation.state, clusters=clusters)
        profile = manifest.databricks.profile
        workspace = WorkspaceClient(profile=profile)
        api = gcp_client(self.inputs, manifest)
        names = uc_object_names(manifest)
        report = Removal()
        scope_name = secret_scope_name(app_name or self.inputs.app_name, manifest.run_id)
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
        round4 = round4_objects(manifest)
        workspace_objects = _round4_standing(workspace, round4)
        standing = inventory(api, scope)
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
        # 1. The App first: nothing may start a bout, or restore a copy, while the rest goes.
        if app is not None and self._remove_app(workspace, profile, *app, manifest=manifest):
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
        # cleanup refuses. Round 4's workspace objects can outlive both the project and the table.
        if self._round6(manifest, workspace, dry_run=False, token=token):
            report.removed.append("Round 6's change feed and schemas")
        if manifest.round4 is not None:
            _remove_round4(manifest, workspace, round4)
            report.removed.append("Round 4's synced table, pipeline and schemas")
        # 4. Terraform, while the Databricks-generated accounts its bindings name still exist: those
        # are the accounts behind the two Unity Catalog credentials, which step 6 deletes.
        if self._destroy():
            report.removed.append("infra/gcp")
        # 5. The backups, which outlive their clusters, go once no cluster stands to take another.
        for backup in delete_backups(api, manifest, clusters=clusters):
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
        standing = standing_after_destroy(
            api, scope, backups=lambda: run_backups(api, manifest, clusters=clusters))
        report.survivors = [
            *(f"GCP {item.type} {item.name}" for item in standing),
            *(label for label, read in present if _get_or_none(read) is not None),
            *(item.label for item in _round4_standing(workspace, round4)),
        ]
        if app_name and _live_app(profile, app_name, final_check=True) is not None:
            report.survivors.append(f"Databricks App {app_name}")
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
        clusters = self._check_unsealed(record)
        print(f"READ  run {record.run_id} from its provision record: its install stopped before "
              "the manifest was written", flush=True)
        workspace = WorkspaceClient(profile=self.inputs.databricks_profile)
        api = gcp_lifecycle.gcp_client(self.inputs)
        names = uc_object_names(unsealed_identity(record))
        credentials, later = self._unsealed_reads(record, workspace, names)
        # Read now, while Terraform's state still names what it made.
        scope = unsealed_scope(record, self.generation, self.inputs.project_id)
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

    def _check_unsealed(self, record: ProvisionRecord) -> frozenset[str]:
        """What a removal from the record needs before it reads anything: Terraform's variables
        beside its state (a destroy can't evaluate `infra/gcp` without them), a state and a backup
        that agree with the record, and the Databricks identity the record sealed. Returns the
        verified cluster IDs, never additional IDs supplied by the state."""

        if self.generation.state.exists() and not self.generation.tfvars.exists():
            raise GcpSetupError(
                f"run {record.run_id}: Terraform's state is in {self.generation.root} but its "
                f"variables ({self.generation.tfvars.name}) are not, and a destroy can't evaluate "
                "infra/gcp without them. Put the file back, then run this again. Nothing was "
                "removed.")
        project = self.inputs.project_id
        if ((record.project_id and project != record.project_id)
                or (record.databricks_profile
                    and self.inputs.databricks_profile != record.databricks_profile)):
            raise GcpSetupError("Cleanup targets differ from provision.json; nothing was removed")
        clusters = frozenset(_infra_clusters(
            record.run_id, record.installation_id, project, record.region,
            generation_variables(self.generation)).values())
        _check_states(self.generation, record.run_id, project, record.region, clusters)
        user = lifecycle._verify_databricks_identity(self.inputs.databricks_profile)
        if user != record.databricks_user:
            raise GcpSetupError(
                f"run {record.run_id} was set up by {record.databricks_user}, not {user}: set "
                "DATABRICKS_PROFILE to the profile that installed it (an env file's value wins "
                "over an exported one, as it did for the install), then run this again")
        return clusters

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
        print(f"DELETE Databricks App {name}", flush=True)
        deleted = _databricks(profile, "apps", "delete", name)
        if deleted.returncode != 0:
            raise GcpSetupError(f"could not delete the Databricks App {name}: {_tail(deleted, 3)}")
        if _live_app(profile, name, final_check=True) is not None:
            raise GcpSetupError(f"Databricks App {name} still exists after delete; leaving its "
                                "dependencies in place. Retry once the App is gone.")
        source = f"/Workspace/Users/{manifest.databricks.user}/{name}"
        if _get_or_none(lambda: workspace.workspace.get_status(source)) is not None:
            workspace.workspace.delete(source, recursive=True)
        return True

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
    "Round4Object",
    "TERRAFORM_ROOT",
    "UNSEALED_SETTINGS",
    "app_client_id",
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
