"""Read-only: after an uninstall, is anything of a GCP installation left?

    gcp_gone.py TARGET [--run-id ID] [--project ID] [--region REGION] [--profile NAME]
                       [--app NAME] [--wait SECONDS]

TARGET is the checkout the installation was made from, one of its generation directories, a
manifest file, or a bare run ID. Once its own ALL GONE passes, `./antidemo gcp-cleanup` renames a
checkout's `.anti-demo-gcp/` to `.anti-demo-gcp.removed-<stamp>/` and keeps it
(`server/gcp_uninstall.py`): the manifest, the App's record and Terraform's state in it are what
this reads. For a checkout, the live generation is read when there is one, otherwise the newest
one it archived. The run ID, project, region, Databricks profile and App name are that manifest's
(the App's name its record's). Conflicting overrides cannot clear the recorded installation.
A bare run ID needs --project and --region, and --profile for the Databricks side.

It asks again, one read at a time, for everything the uninstall's own ALL GONE asks for, through
`server/gcp_inventory.py`'s functions and with `server/gcp_uninstall.py`'s names and rules:

* Google, by label: Cloud Asset's search for the run's `anti-demo-run-id` over every asset type an
  installation can leave (`gcp_inventory.ASSET_TYPES`: clusters, instances and backups, VMs and
  disks, addresses, the bucket, secrets, topics, subscriptions, Datastream's stream and profiles,
  Spark batches), with AlloyDB's own cluster list (a copy is found by its name), Compute's list of
  the run's global addresses (the search refuses that type) and all of the run's Spark batch
  records, including proof batches submitted before the lanes sealed. The search's index
  lags deletes and label changes, so candidates are confirmed
  by full name and current labels (`gcp_inventory.confirm_asset`). A direct read that fails
  keeps its resource counted, and is UNKNOWN.
* Google's backups: AlloyDB keeps a cluster's backups after the cluster is deleted, and its
  continuous backups carry no label, so AlloyDB's backup list is read for every backup that carries
  the run's label or was taken of one of its clusters, by the rule the uninstall deletes them by
  (`gcp_uninstall.backups_of` over `run_clusters`: each round's cluster, Round 5's, each restore
  proof's and Rounds 2 and 3's copies). Another installation's, or a stranger's, is neither. A bare
  run ID names none of the clusters, so the unlabeled backups are UNKNOWN for it.
* Google, by name: the network, subnet, bucket and service accounts the manifest seals, Round 5's
  runners, topics, subscriptions and secret metadata, Round 6's stream and profiles, firewall
  rules, the router, addresses and the Private Services Access range. A destroy
  empties the state, and `terraform.tfstate.backup` beside it keeps the state as it stood before
  that run, so both are read. Then the network's Private Services Access peering while the network
  stands, the project's IAM policy for any binding that still names one of the installation's
  service accounts, and both Terraform custom roles, which the index doesn't cover: a deleted
  role reads `deleted` for a week or two before Google purges it, grants nothing meanwhile, and
  counts as gone.
* Databricks, through the profile: the App (one of that name whose service principal isn't the one
  the installation recorded is someone else's, and isn't counted), the workspace source directory
  independently of the App, the seven Lakebase projects, the
  Unity Catalog catalog, its external locations, the storage and service credentials, the secret
  scope, and Round 4's pipeline, repair job and workspace folder, even without a project.

A resource whose delete is still running still stands, so `--wait` (by default the uninstall's own
five minutes) counts everything again until nothing is left or the bound passes. A read that fails
is UNKNOWN, never gone. Prints the count per kind, each resource left, each read that failed, and
then a last line that is exactly `ALL GONE` or `LEFT: <n> resources`. Exit 0 when all gone, 1 when
something is left, 2 when a read failed or something could not be asked for: a bare run ID names no
network, no service account, no Lakebase project and no cluster, so its check is never complete.
"""

from __future__ import annotations

import argparse
import json
import os
import re
import subprocess
import sys
import time
from collections import Counter
from collections.abc import Callable, Mapping, Sequence
from dataclasses import dataclass, field, replace
from functools import cache
from pathlib import Path
from types import SimpleNamespace
from typing import Any

sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
from _common import GCP_GENERATION, GCP_REMOVED_PREFIX, gcp_client  # noqa: E402

#: The repository this script is in: its code reads a target whose checkout is gone.
REPO = Path(__file__).resolve().parents[2]
DEFAULT_APP = "lakebase-anti-demo"

#: The kind each inventory type is counted under, so a resource found twice (by its label and by
#: its name) counts once.
_KIND_OF: Mapping[str, str] = {
    "alloydb.googleapis.com/Cluster": "alloydb_clusters",
    "alloydb.googleapis.com/Instance": "alloydb_instances",
    "alloydb.googleapis.com/Backup": "alloydb_backups",
    "compute.googleapis.com/Instance": "vms",
    "vm": "vms",
    "compute.googleapis.com/Disk": "disks",
    "compute.googleapis.com/Address": "addresses",
    "address": "addresses",
    "compute.googleapis.com/GlobalAddress": "global_addresses",
    "global_address": "global_addresses",
    "compute.googleapis.com/Network": "networks",
    "network": "networks",
    "compute.googleapis.com/Subnetwork": "subnetworks",
    "subnetwork": "subnetworks",
    "compute.googleapis.com/Firewall": "firewalls",
    "firewall": "firewalls",
    "compute.googleapis.com/Router": "routers",
    "router": "routers",
    "service_connection": "service_networking_peerings",
    "storage.googleapis.com/Bucket": "buckets",
    "bucket": "buckets",
    "secretmanager.googleapis.com/Secret": "secrets",
    "secret": "secrets",
    "pubsub.googleapis.com/Topic": "topics",
    "topic": "topics",
    "pubsub.googleapis.com/Subscription": "subscriptions",
    "subscription": "subscriptions",
    "iam.googleapis.com/ServiceAccount": "service_accounts",
    "service_account": "service_accounts",
    "datastream.googleapis.com/Stream": "datastream_streams",
    "stream": "datastream_streams",
    "datastream.googleapis.com/ConnectionProfile": "datastream_profiles",
    "connection_profile": "datastream_profiles",
    "dataproc.googleapis.com/Batch": "spark_batches",
    "iam binding": "iam_bindings",
    "custom_role": "custom_roles",
}
GOOGLE_KINDS = tuple(dict.fromkeys(_KIND_OF.values()))
_ROUND4_KINDS = {
    "pipeline": "round4_pipelines", "synced table": "round4_synced_tables",
    "repair job": "round4_repair_jobs", "repair folder": "round4_repair_folders",
}
DATABRICKS_KINDS = ("databricks_app", "databricks_app_source", "lakebase_projects",
                    "uc_catalogs", "uc_external_locations",
                    "uc_storage_credentials", "uc_service_credentials", "secret_scopes",
                    *_ROUND4_KINDS.values())


def kind_of(inventory_type: str) -> str:
    return _KIND_OF.get(inventory_type, inventory_type)


def _short(name: str) -> str:
    return name.rstrip("/").rsplit("/", 1)[-1]


def _labels(resource: Mapping[str, Any]) -> dict[str, str]:
    labels = resource.get("labels")
    return ({str(key): str(value) for key, value in labels.items()}
            if isinstance(labels, Mapping) else {})


def _refusal(error: BaseException) -> str:
    code = getattr(error, "code", None) or getattr(error, "status", None)
    return str(code) if code else type(error).__name__


@dataclass(frozen=True)
class Left:
    kind: str
    name: str
    detail: str = ""


@dataclass
class Census:
    """One count: what still stands, by kind and name, each read that failed, and notes."""

    left: dict[tuple[str, str], Left] = field(default_factory=dict)
    unknown: list[str] = field(default_factory=list)
    notes: list[str] = field(default_factory=list)

    def add(self, kind: str, name: str, detail: str = "") -> None:
        self.left.setdefault((kind, name), Left(kind, name, detail))

    def read(self, what: str, call: Callable[[], Any]) -> tuple[bool, Any]:
        """(True, the answer), or (False, None) with the read noted UNKNOWN: never gone."""

        try:
            return True, call()
        except Exception as error:  # noqa: BLE001 - a GcpError, a token source's, a bad file's
            self.unknown.append(f"{what} ({_refusal(error)})")
            return False, None

    @property
    def gone(self) -> bool:
        return not self.left and not self.unknown


@dataclass(frozen=True)
class DatabricksNames:
    """The Databricks objects an installation makes, by the names the uninstall gives them."""

    app: str
    #: The App's service principal, as the installation recorded it; None when it never did.
    app_client_id: str | None
    #: The seven Lakebase projects; None when no manifest names them.
    projects: tuple[str, ...] | None
    catalog: str
    external_locations: tuple[str, ...]
    storage_credential: str
    service_credential: str
    secret_scope: str
    round4: tuple[Any, ...]  # gcp_uninstall.Round4Object
    app_source: str | None = None
    probe_app: bool = True


@dataclass(frozen=True)
class GonePlan:
    """Everything one check asks for, and where its names came from."""

    run_id: str
    project: str
    scope: Any  # gcp_inventory.InventoryScope
    names: DatabricksNames
    profile: str | None
    #: Terraform's custom roles by ID; None when a bare run ID cannot name them.
    roles: tuple[str, ...] | None
    #: Whether a manifest named the unlabeled resources (the network, subnet and accounts).
    named_known: bool
    sources: tuple[str, ...]
    #: Files the plan could not read (a Terraform state that isn't JSON): each one is UNKNOWN.
    problems: tuple[str, ...] = ()
    #: Every cluster a backup of the run's can name (`gcp_uninstall.run_clusters`), so a continuous
    #: backup, which carries no label, is still found; None when no manifest names them.
    clusters: frozenset[str] | None = None


def roles_from_state(path: Path) -> tuple[str, ...]:
    """Terraform's custom role IDs, as a state names them. `gcp_inventory.named_from_state` reads
    every other unlabeled resource from a state; it has no custom role."""

    return _state_metadata(path)[1]


def _state_metadata(path: Path) -> tuple[str | None, tuple[str, ...]]:
    if not path.is_file():
        return None, ()
    roles: list[str] = []
    state = json.loads(path.read_text(encoding="utf-8"))
    for resource in state.get("resources") or []:
        if (resource.get("mode") not in (None, "managed")
                or resource.get("type") != "google_project_iam_custom_role"):
            continue
        for instance in resource.get("instances") or []:
            attributes = instance.get("attributes") or {}
            role = str(attributes.get("role_id") or _short(str(attributes.get("name") or "")))
            if not re.fullmatch(r"[\w.]+", role):
                raise ValueError("invalid custom role in Terraform state")
            if role not in roles:
                roles.append(role)
    return state.get("lineage"), tuple(roles)


def databricks_names(manifest: Any | None, *, run_id: str, app: str,
                     app_client_id: str | None) -> DatabricksNames:
    """The uninstall's names: sealed where the installation got that far, else derived from the
    run ID as `gcp_uninstall.uc_object_names` derives them for an install that stopped early."""

    from server.gcp_uninstall import (
        _project_ids,
        round4_objects,
        secret_scope_name,
        uc_object_names,
    )

    unsealed = SimpleNamespace(gcp=SimpleNamespace(unity_catalog=None), run_id=run_id)
    uc = uc_object_names(manifest if manifest is not None else unsealed)
    return DatabricksNames(
        app=app, app_client_id=app_client_id,
        projects=tuple(_project_ids(manifest)) if manifest is not None else None,
        catalog=str(uc["catalog"]),
        external_locations=tuple(str(name) for name in dict(uc["external_locations"]).values()),
        storage_credential=str(uc["storage_credential"]),
        service_credential=str(uc["app_service_credential"]),
        secret_scope=secret_scope_name(app, run_id),
        round4=round4_objects(manifest) if manifest is not None else ())


def plan_from_manifest(
    manifest: Any, generation: Path, *, run_id: str | None = None, project: str | None = None,
    region: str | None = None, profile: str | None = None, app: str | None = None,
    project_number: Callable[[], str] | None = None,
) -> GonePlan:
    """What to ask for, from a generation's manifest, App record and Terraform states."""

    from server.gcp_inventory import copy_names, named_from_state, scope_of
    from server.gcp_lifecycle import GcpSetupError, Generation
    from server.gcp_uninstall import (
        check_cluster_state,
        generation_variables,
        read_app_record,
        read_provision_record,
        run_clusters,
        state_backup,
    )

    # infra/gcp/iam.tf creates both roles even if a repeated destroy rotated out the
    # state that named them. Older seals used <installation>-net and -subnet.
    base = manifest.gcp.network
    if base.endswith("-net") and manifest.gcp.subnet == f"{base[:-4]}-subnet":
        base = base[:-4]
    roles = [f"{base}_{purpose}_labels".replace("-", "_") for purpose in ("address", "secret")]
    sources = ["manifest"]
    problems: list[str] = []
    files = Generation(generation)
    variables = {}
    try:
        if files.tfvars.is_symlink():
            raise GcpSetupError("redirected Terraform variables")
        variables = generation_variables(files)
        clusters = run_clusters(manifest, variables=variables)
        if files.tfvars.exists():
            sources.append(files.tfvars.name)
    except (OSError, GcpSetupError) as error:
        problems.append(f"the cluster names in {files.tfvars.name} ({type(error).__name__})")
        clusters = run_clusters(manifest)
    scope = scope_of(manifest, clusters=clusters)
    named = list(scope.named)
    # Bind both states to the same identity and an independently resolved project number.
    # Never silently drop this check when reading an incompatible checkout.
    number = cache(project_number) if project_number is not None else None
    states = (files.state, state_backup(files))
    lineage = None
    if not any(path.is_file() for path in states):
        problems.append("neither Terraform state nor backup names the installation's resources")
    for path in states:
        if path.is_symlink():
            problems.append(f"the names in {path.name} (redirected state)")
            continue
        if not path.exists():
            continue
        try:
            check_cluster_state(path, run_id=manifest.run_id, project=manifest.gcp.project_id,
                                region=scope.region, clusters=clusters, manifest=manifest,
                                variables=variables, project_number=number)
            items = named_from_state(path, project=scope.project, region=scope.region,
                                     zone=scope.zone, run_id=scope.run_id)
            # The per-file validator cannot compare the two state snapshots.
            current_lineage, found_roles = _state_metadata(path)
            if current_lineage is not None:
                if lineage is not None and lineage != current_lineage:
                    raise ValueError("conflicting Terraform state lineage")
                lineage = current_lineage
        except (OSError, TypeError, ValueError, RuntimeError, subprocess.SubprocessError) as error:
            problems.append(f"the names in {path.name} ({type(error).__name__})")
            continue
        sources.append(path.name)
        named.extend(items)
        roles.extend(role for role in found_roles if role not in roles)
    run = run_id or manifest.run_id
    scope = replace(scope, run_id=run, copies=copy_names(run), named=tuple(dict.fromkeys(named)),
                    region=region or scope.region)
    try:
        if files.app_record.is_symlink():
            raise GcpSetupError("redirected App record")
        record = read_app_record(manifest, files)
    except (OSError, GcpSetupError) as error:
        problems.append(f"the App identity in {files.app_record.name} ({error})")
        record = {}
    if record:
        sources.append(files.app_record.name)
    app_name = app or str(record.get("name") or DEFAULT_APP)
    recorded_client = (str(record["client_id"]) if record.get("client_id")
                       and record.get("name") == app_name else None)
    for field_name, given, sealed in (
        ("run ID", run_id, manifest.run_id), ("project", project, manifest.gcp.project_id),
        ("region", region, manifest.gcp.region), ("profile", profile, manifest.databricks.profile),
        ("App", app, record.get("name")),
    ):
        if given and sealed and given != sealed:
            problems.append(f"the requested {field_name} disagrees with the generation")

    # `gcp_deploy.deploy` syncs as the setup user, not the label owner or App principal.
    # Older manifests may omit the user. Never redirect this check to today's CLI user.
    user = manifest.databricks.user
    if files.provision_record.is_symlink():
        problems.append("the identity in provision.json (redirected record)")
    elif files.provision_record.exists():
        try:
            provision = read_provision_record(files)
            if (provision.run_id != manifest.run_id
                    or provision.installation_id != manifest.installation_id
                    or provision.region != manifest.gcp.region or provision.zone != scope.zone
                    or (provision.project_id and provision.project_id != scope.project)
                    or (provision.databricks_profile
                        and provision.databricks_profile != manifest.databricks.profile)
                    or (user and user != provision.databricks_user)):
                raise ValueError("generation identity mismatch")
            user = provision.databricks_user
            sources.append(files.provision_record.name)
        except (OSError, ValueError, GcpSetupError) as error:
            problems.append(f"the identity in {files.provision_record.name} ({_refusal(error)})")
    names = databricks_names(manifest, run_id=run, app=app_name, app_client_id=recorded_client)
    if record.get("created"):
        if (isinstance(user, str) and re.fullmatch(r"[^/\\%\s]+", user)
                and user not in (".", "..")):
            names = replace(names, app_source=f"/Workspace/Users/{user}/{record['name']}")
        elif (user or manifest.gcp.unity_catalog or manifest.round4 or manifest.round6
              or manifest.round5_gcp or files.restore_proof.exists()):
            # Setup cannot sync before UC, the round seals and the restore proof.
            problems.append("the workspace user for the App source is unverified")
    elif files.restore_proof.exists() or manifest.round5_gcp:
        problems.append("the App source has no confirmed App identity")
    elif not record and not app:
        # No create intent: never attribute an unrelated default-name App to this run.
        names = replace(names, probe_app=False)
    return GonePlan(
        run_id=run, project=project or manifest.gcp.project_id, scope=scope,
        names=names,
        profile=profile or manifest.databricks.profile, roles=tuple(roles), named_known=True,
        sources=tuple(sources), problems=tuple(problems), clusters=clusters)


def plan_from_run_id(run_id: str, *, project: str, region: str, profile: str | None,
                     app: str | None) -> GonePlan:
    """What can be asked for with a run ID alone: everything labeled, Rounds 2 and 3's copies by
    their names, the Unity Catalog objects and the secret scope by the names the run ID derives,
    and the App by its name. Nothing unlabeled, an unlabeled backup of the run's clusters among
    it: the installation ID those names hash is unknown."""

    from server.gcp_inventory import InventoryScope, copy_names

    scope = InventoryScope(run_id=run_id, region=region, copies=copy_names(run_id),
                           project=project, lanes=True)
    return GonePlan(
        run_id=run_id, project=project, scope=scope,
        names=databricks_names(None, run_id=run_id, app=app or DEFAULT_APP, app_client_id=None),
        profile=profile, roles=None, named_known=False, sources=("run ID",))


def backup_detail(backup: Mapping[str, Any], run_id: str) -> str:
    """What the LEFT line says of one of the run's AlloyDB backups: its type and state, and the
    cluster it was taken of when that, not the run's label, is what makes it the run's."""

    from server.gcp_inventory import RUN_LABEL

    detail = f"{backup.get('type') or 'type unknown'} {backup.get('state') or ''}".strip()
    if _labels(backup).get(RUN_LABEL) == run_id:
        return detail
    return f"{detail}, of {_short(str(backup.get('clusterName') or ''))}"


class _ProjectReads:
    """Share only the project's immutable ID-to-number lookup, never a resource listing."""

    def __init__(self, api: Any) -> None:
        self._api = api
        self.project_number = cache(lambda: api.project_number())

    def __getattr__(self, name: str) -> Any:
        return getattr(self._api, name)


def role_stands(api: Any, role: str) -> bool:
    """Whether Terraform's custom role still stands. A deleted one reads `deleted` until Google
    purges it, and grants nothing meanwhile."""

    from server.gcp_api import IAM, GcpError
    from server.gcp_inventory import _project_path

    response = api.request("GET", f"{IAM}/{api.project_path}/roles/{role}")
    if response.status == 404:
        return False
    if (response.status != 200 or not isinstance(response.body, dict)
            or "error" in response.body or not isinstance(response.body.get("name"), str)
            or _project_path(api, response.body["name"]) != f"roles/{role}"
            or not isinstance(response.body.get("deleted", False), bool)):
        raise GcpError(f"custom role {role} could not be read", status=response.status,
                       code="INVALID_ROLE" if response.status == 200 else None)
    return not response.body.get("deleted")


def google_census(api: Any, plan: GonePlan, census: Census) -> None:
    """The Google half, one read at a time; the pieces are `gcp_inventory.inventory`'s, and the
    search's answers are confirmed as `gcp_uninstall`'s ALL GONE confirms them."""

    from server.gcp_inventory import (
        ASSET_TYPES,
        _project_path,
        active_batches,
        classify,
        confirm_asset,
        iam_bindings,
        read_named,
        run_global_addresses,
    )
    from server.gcp_uninstall import backups_of

    scope = plan.scope
    if getattr(api, "project", None) != plan.project or scope.project != plan.project:
        census.unknown.append("the Google client or inventory names a different project")
        return
    if not isinstance(api, _ProjectReads):
        api = _ProjectReads(api)
    direct: set[str] = set()

    def clusters() -> None:
        for resource in api.list_clusters(scope.region):
            for item in classify([resource], scope):
                _project_path(api, item.full_name)
                direct.add(f"//alloydb.googleapis.com/{item.full_name}")
                census.add(kind_of(item.type), item.name, str(resource.get("state") or item.reason))

    def indexed() -> None:
        results = api.search_resources(query=f'labels:"{scope.run_id}"', asset_types=ASSET_TYPES)
        for resource in results:
            for item in classify([resource], scope):
                if item.full_name in direct:
                    continue
                direct.add(item.full_name)
                kind = kind_of(item.type)
                ok, live = census.read(f"the direct read of {kind} {item.name}",
                                       lambda item=item: confirm_asset(api, scope, item))
                if not ok or live is not None:
                    census.add(kind, item.name, str(resource.get("state") or item.reason))

    census.read("AlloyDB's cluster list", clusters)
    # The uninstall's own rule for which backups are the run's, for this check's run and region.
    ok, backups = census.read("AlloyDB's backup list", lambda: backups_of(
        api, scope.region, scope.run_id, plan.clusters or (), owner=scope.owner_label))
    if plan.clusters is None:
        census.unknown.append("the unlabeled backups of the run's clusters (no manifest names the "
                              "clusters)")
    for backup in backups or []:
        direct.add(f"//alloydb.googleapis.com/{backup['name']}")
        census.add("alloydb_backups", _short(str(backup.get("name") or "")),
                   backup_detail(backup, scope.run_id))
    # Setup submits proof batches before sealing either lane. The uninstall deletes
    # ended records too, so an empty Cloud Asset index cannot certify their absence.
    _, batches = census.read("the run's Spark batch records",
                             lambda: active_batches(api, scope, include_ended=True))
    for batch in batches or ():
        direct.add(f"//dataproc.googleapis.com/{batch.full_name}")
        census.add("spark_batches", batch.name, batch.reason)
    census.read("Cloud Asset's search by the run's label", indexed)
    ok, addresses = census.read("Compute's list of the run's global addresses",
                                lambda: run_global_addresses(api, scope.run_id, teardown=True))
    for address in addresses or []:
        census.add("global_addresses", str(address.get("name") or ""), "run label")
    if not plan.named_known:
        census.unknown.append("the network, subnet, firewall rules, router, service accounts and "
                              "their IAM bindings (no manifest names them)")
    networks: list[str] = []
    for item in scope.lookups:
        ok, found = census.read(f"{item.kind} {item.name}",
                                lambda item=item: read_named(api, item, scope))
        if ok and found is not None:
            census.add(kind_of(item.kind), item.name, "by name")
            if item.kind == "network":
                networks.append(item.name)
    if scope.peering:
        for network in networks:
            ok, connections = census.read(f"the peering on {network}",
                                          lambda network=network: api.service_connections(network))
            if ok and connections:
                census.add("service_networking_peerings", f"{network} peering", "by name")
    if scope.members:
        _, bindings = census.read("the project's IAM policy", lambda: iam_bindings(api, scope))
        for binding in bindings or ():
            census.add("iam_bindings", binding.name, binding.reason)
    if plan.roles is None:
        census.unknown.append("Terraform's custom role (no Terraform state names it)")
    for role in plan.roles or ():
        ok, stands = census.read(f"custom role {role}", lambda role=role: role_stands(api, role))
        if ok and stands:
            census.add("custom_roles", role, "not deleted")


def databricks_read(
    profile: str, args: Sequence[str], *,
    run: Callable[..., subprocess.CompletedProcess[str]] = subprocess.run,
    allow_absent: bool = True,
    job_id: str | None = None,
) -> tuple[str, Any]:
    """("present", its JSON or None), ("gone", None) or ("unknown", why) for one CLI read."""

    from server.gcp_lifecycle import _app_not_found
    from server.gcp_uninstall import databricks_absent

    try:
        result = run(["databricks", *args, "-p", profile, "-o", "json"], capture_output=True,
                     text=True, timeout=120, check=False)
    except (OSError, subprocess.SubprocessError) as error:
        return "unknown", type(error).__name__
    text = f"{result.stdout or ''}\n{result.stderr or ''}".strip()
    if result.returncode == 0:
        try:
            return "present", json.loads(result.stdout or "null")
        except ValueError:
            return "present", None
    is_app = len(args) == 3 and tuple(args[:2]) == ("apps", "get")
    absent = _app_not_found(result, args[2]) if is_app else databricks_absent(text, job_id=job_id)
    if len(args) == 3 and tuple(args[:2]) == ("workspace", "get-status"):
        # A missing profile, CLI command, or *different* directory isn't an absent source.
        paths = re.findall(r"(?:/Workspace)?/Users/[^\s'\"`()]+", text)
        expected = args[2].removeprefix("/Workspace")
        absent = absent and (
            all(path.removeprefix("/Workspace").rstrip("./") == expected for path in paths)
            if paths else "RESOURCE_DOES_NOT_EXIST" in text)
    if allow_absent and absent:
        return "gone", None
    return "unknown", (text.splitlines()[-1][:200] if text else f"exit {result.returncode}")


def databricks_census(
    plan: GonePlan, census: Census, *,
    run: Callable[..., subprocess.CompletedProcess[str]] = subprocess.run,
) -> None:
    """The Databricks half, through the profile, by the uninstall's names."""

    from server.gcp_uninstall import app_client_id

    names = plan.names
    if not plan.profile or not plan.profile.strip():
        census.unknown.append("the Databricks side (no profile given, and no manifest names one)")
        return
    profile = plan.profile

    def check(kind: str, name: str, args: Sequence[str],
              owned: Callable[[Any], bool] = lambda _live: True) -> None:
        state, payload = databricks_read(profile, args, run=run)
        if state == "unknown":
            census.unknown.append(f"{kind} {name} ({payload})")
        elif state == "present" and owned(payload):
            census.add(kind, name, "present")

    def the_installations(live: Any) -> bool:
        ok, client = census.read(f"databricks_app {names.app}",
                                 lambda: app_client_id(names.app, live))
        if not ok:
            return False
        if names.app_client_id is None or client == names.app_client_id:
            return True
        census.notes.append(f"a Databricks App named {names.app} stands, but its service "
                            "principal isn't the one this installation recorded: not counted")
        return False

    if names.probe_app:
        check("databricks_app", names.app, ["apps", "get", names.app], the_installations)
    if names.app_source:
        # Sync precedes deploy. The source can survive App deletion or a retry of cleanup.
        source = names.app_source
        state, payload = databricks_read(profile, ["workspace", "get-status", source], run=run)
        if state == "unknown":
            census.unknown.append(f"databricks_app_source {source} ({payload})")
        elif state == "present":
            if (not isinstance(payload, dict) or "error_code" in payload
                    or payload.get("object_type") != "DIRECTORY"
                    or payload.get("path") not in (source, source.removeprefix("/Workspace"))):
                census.unknown.append(f"databricks_app_source {source} (unverified status)")
            else:
                census.add("databricks_app_source", source, "present")
    if names.projects is None:
        census.unknown.append("the Lakebase projects (no manifest names them)")
    for project in names.projects or ():
        check("lakebase_projects", project, ["postgres", "get-project", f"projects/{project}"])
    for item in names.round4:
        kind = _ROUND4_KINDS[item.kind]
        job_id = item.name if item.kind == "repair job" and item.sealed else None
        state, payload = databricks_read(profile, ["api", "get", item.path], run=run,
                                         allow_absent=not item.job_search, job_id=job_id)
        if state == "unknown":
            census.unknown.append(f"{kind} {item.name} ({payload})")
        elif state == "present":
            _, present = census.read(f"{kind} {item.name}",
                                     lambda item=item, data=payload: item.present(data))
            if present and item.job_search:
                census.unknown.append(f"{kind} {item.name} (unsealed job; ownership unknown)")
            elif present:
                census.add(kind, item.name, "present")
    uc = "/api/2.1/unity-catalog"
    check("uc_catalogs", names.catalog, ["api", "get", f"{uc}/catalogs/{names.catalog}"])
    for location in names.external_locations:
        check("uc_external_locations", location,
              ["api", "get", f"{uc}/external-locations/{location}"])
    check("uc_storage_credentials", names.storage_credential,
          ["api", "get", f"{uc}/storage-credentials/{names.storage_credential}"])
    check("uc_service_credentials", names.service_credential,
          ["api", "get", f"{uc}/credentials/{names.service_credential}"])
    check("secret_scopes", names.secret_scope, ["secrets", "list-secrets", names.secret_scope])


def count(
    api: Any, plan: GonePlan, *,
    run: Callable[..., subprocess.CompletedProcess[str]] = subprocess.run,
) -> Census:
    census = Census(unknown=list(plan.problems))
    google_census(api, plan, census)
    databricks_census(plan, census, run=run)
    return census


def count_until_gone(
    count_once: Callable[[], Census], *, wait: float, poll: float,
    sleep: Callable[[float], None] = time.sleep, clock: Callable[[], float] = time.monotonic,
    echo: Callable[[str], None] = lambda line: print(line, flush=True),
) -> Census:
    """`count_once()` again every `poll` seconds until nothing is left or `wait` passes."""

    deadline = clock() + wait
    while True:
        census = count_once()
        if census.gone or clock() >= deadline:
            return census
        echo(f"WAIT  {len(census.left)} left, {len(census.unknown)} unknown; counting again in "
             f"{poll:.0f}s")
        sleep(poll)


def report(census: Census) -> tuple[int, list[str]]:
    """The exit status and the lines to print, the verdict last and exactly one of two forms."""

    counts = Counter(item.kind for item in census.left.values())
    kinds = [*GOOGLE_KINDS, *DATABRICKS_KINDS]
    lines = [f"  {kind}: {counts.get(kind, 0)}" for kind in kinds]
    lines += [f"  {kind}: {number}" for kind, number in sorted(counts.items()) if kind not in kinds]
    lines += [f"LEFT  {item.kind} {item.name}" + (f" ({item.detail})" if item.detail else "")
              for item in census.left.values()]
    lines += [f"NOTE  {note}" for note in census.notes]
    lines += [f"UNKNOWN {item}" for item in census.unknown]
    if census.gone:
        return 0, [*lines, "ALL GONE"]
    return (2 if census.unknown else 1), [*lines, f"LEFT: {len(census.left)} resources"]


def locate(target: str) -> tuple[Path | None, Path | None]:
    """(the manifest, its generation directory) for TARGET, or (None, None) for a bare run ID.
    LookupError when TARGET names a place with no GCP manifest in it."""

    path = Path(target).expanduser()
    if path.is_file():
        manifest = path.resolve()
        return manifest, manifest.parent
    if path.is_dir():
        # Do not skip a newer, incomplete generation to certify an older one as gone.
        root = path.resolve()
        generation = root if (root / "manifest.json").is_file() else root / GCP_GENERATION
        if not generation.exists():
            generation = max((p for p in root.glob(f"{GCP_REMOVED_PREFIX}*") if p.is_dir()),
                             default=None)
        if generation is None or not (generation / "manifest.json").is_file():
            raise LookupError(f"{path} holds no GCP generation (.anti-demo-gcp/ or "
                              ".anti-demo-gcp.removed-*/) with a manifest in it")
        return generation / "manifest.json", generation
    if "/" in target or target.endswith(".json"):
        raise LookupError(f"{target} does not exist")
    return None, None


def code_root(generation: Path | None) -> Path:
    """The checkout whose code reads the generation: its own, while it still has one."""

    if generation is not None and (generation.parent / "server" / "gcp_inventory.py").is_file():
        return generation.parent
    return REPO


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    parser.add_argument("target", metavar="TARGET")
    parser.add_argument("--run-id")
    parser.add_argument("--project")
    parser.add_argument("--region")
    parser.add_argument("--profile")
    parser.add_argument("--app")
    parser.add_argument("--wait", type=float, metavar="SECONDS")
    args = parser.parse_args(argv)
    try:
        manifest_path, generation = locate(args.target)
    except LookupError as missing:
        print(missing)
        return 2
    root = code_root(generation)
    sys.path.insert(0, str(root))
    try:
        return _check_target(args, manifest_path, generation)
    except ImportError as error:
        # TARGET can be a checkout older than this script. Do not silently switch to
        # another version's inventory rules or report success over a partial census.
        print(f"UNKNOWN incompatible GCP checkout at {root}: required helper unavailable: {error}")
        return 2
    except (OSError, ValueError, RuntimeError) as error:
        print(f"UNKNOWN could not verify GCP generation ({_refusal(error)})")
        return 2


def _check_target(args: argparse.Namespace, manifest_path: Path | None,
                  generation: Path | None) -> int:
    from server.gcp_inventory import confirm_asset, read_named  # noqa: F401 - checkout contract
    from server.gcp_uninstall import ALL_GONE_POLL_SECONDS, ALL_GONE_SETTLE_SECONDS
    from server.manifest import load_manifest

    @cache
    def client(project: str) -> _ProjectReads:
        return _ProjectReads(gcp_client(project))

    if manifest_path is not None and generation is not None:
        manifest = load_manifest(manifest_path)
        if manifest.gcp is None:
            print(f"{manifest_path} is not a GCP installation's manifest")
            return 2
        plan = plan_from_manifest(
            manifest, generation, run_id=args.run_id, project=args.project,
            region=args.region, profile=args.profile, app=args.app,
            project_number=lambda: client(manifest.gcp.project_id).project_number())
    else:
        if not (args.project and args.region):
            print("a bare run ID needs --project and --region (and --profile for Databricks)")
            return 2
        plan = plan_from_run_id(args.run_id or args.target, project=args.project,
                                region=args.region, profile=args.profile, app=args.app)
    print(f"gcp_gone: run {plan.run_id} in {plan.scope.region}, names from "
          f"{', '.join(plan.sources)}", flush=True)
    if plan.problems:
        # Polling can't repair a local record. In particular, don't query a redirected target.
        for problem in plan.problems:
            print(f"UNKNOWN {problem}")
        return 2
    api = client(plan.project)
    census = count_until_gone(
        lambda: count(api, plan),
        wait=ALL_GONE_SETTLE_SECONDS if args.wait is None else args.wait,
        poll=ALL_GONE_POLL_SECONDS)
    code, lines = report(census)
    for line in lines:
        print(line)
    return code


if __name__ == "__main__":
    raise SystemExit(main())
