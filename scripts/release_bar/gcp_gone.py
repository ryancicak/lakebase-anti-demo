"""Read-only: after an uninstall, is anything of a GCP installation left?

    gcp_gone.py TARGET [--run-id ID] [--project ID] [--region REGION] [--profile NAME]
                       [--app NAME] [--wait SECONDS]

TARGET is the checkout the installation was made from, one of its generation directories, a
manifest file, or a bare run ID. Once its own ALL GONE passes, `./antidemo gcp-cleanup` renames a
checkout's `.anti-demo-gcp/` to `.anti-demo-gcp.removed-<stamp>/` and keeps it
(`server/gcp_uninstall.py`): the manifest, the App's record and Terraform's state in it are what
this reads. For a checkout, the live generation is read when there is one, otherwise the newest
one it archived. The run ID, project, region, Databricks profile and App name are that manifest's
(the App's name its record's) unless given here; a bare run ID needs --project and --region, and
--profile for the Databricks side.

It asks again, one read at a time, for everything the uninstall's own ALL GONE asks for, through
`server/gcp_inventory.py`'s functions and with `server/gcp_uninstall.py`'s names and rules:

* Google, by label: Cloud Asset's search for the run's `anti-demo-run-id` over every asset type an
  installation can leave (`gcp_inventory.ASSET_TYPES`: clusters, instances and backups, VMs and
  disks, addresses, the bucket, secrets, topics, subscriptions, Datastream's stream and profiles,
  Spark batches), with AlloyDB's own cluster list (a copy is found by its name), Compute's list of
  the run's global addresses (the search refuses that type) and the Spark batches still running
  beside it. The search's index lags a delete by minutes, so each of its answers is read again by
  the full name it came with, as the uninstall's own ALL GONE reads them
  (`gcp_uninstall.still_standing`), and counts only if that read finds it; one a direct list has
  counted already isn't asked again. A direct read that fails keeps its resource counted, and is
  UNKNOWN.
* Google's backups: AlloyDB keeps a cluster's backups after the cluster is deleted, and its
  continuous backups carry no label, so AlloyDB's backup list is read for every backup that carries
  the run's label or was taken of one of its clusters, by the rule the uninstall deletes them by
  (`gcp_uninstall.backups_of` over `run_clusters`: each round's cluster, Round 5's, each restore
  proof's and Rounds 2 and 3's copies). Another installation's, or a stranger's, is neither. A bare
  run ID names none of the clusters, so the unlabeled backups are UNKNOWN for it.
* Google, by name: the network, subnet, bucket and service accounts the manifest seals, Round 6's
  stream and profiles, and what Terraform's state names that takes no label: firewall rules, the
  router (Cloud NAT is part of it), addresses and the Private Services Access range. A destroy
  empties the state, and `terraform.tfstate.backup` beside it keeps the state as it stood before
  that run, so both are read. Then the network's Private Services Access peering while the network
  stands, the project's IAM policy for any binding that still names one of the installation's
  service accounts, and Terraform's custom role, which the inventory doesn't enumerate: a deleted
  role reads `deleted` for a week or two before Google purges it, grants nothing meanwhile, and
  counts as gone.
* Databricks, through the profile: the App (one of that name whose service principal isn't the one
  the installation recorded is someone else's, and isn't counted), the seven Lakebase projects, the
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
import subprocess
import sys
import time
from collections import Counter
from collections.abc import Callable, Iterable, Mapping, Sequence
from dataclasses import dataclass, field, replace
from pathlib import Path
from types import SimpleNamespace
from typing import Any

sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
from _common import gcp_client, gcp_generation  # noqa: E402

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
    "pubsub.googleapis.com/Topic": "topics",
    "pubsub.googleapis.com/Subscription": "subscriptions",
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
DATABRICKS_KINDS = ("databricks_app", "lakebase_projects", "uc_catalogs", "uc_external_locations",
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


@dataclass(frozen=True)
class GonePlan:
    """Everything one check asks for, and where its names came from."""

    run_id: str
    project: str
    scope: Any  # gcp_inventory.InventoryScope
    names: DatabricksNames
    profile: str | None
    #: Terraform's custom roles by ID; None when no Terraform state could name them.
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

    if not path.is_file():
        return ()
    roles: list[str] = []
    state = json.loads(path.read_text(encoding="utf-8"))
    for resource in state.get("resources") or []:
        if (resource.get("mode") not in (None, "managed")
                or resource.get("type") != "google_project_iam_custom_role"):
            continue
        for instance in resource.get("instances") or []:
            attributes = instance.get("attributes") or {}
            role = str(attributes.get("role_id") or _short(str(attributes.get("name") or "")))
            if role and role not in roles:
                roles.append(role)
    return tuple(roles)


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
) -> GonePlan:
    """What to ask for, from a generation's manifest, App record and Terraform states."""

    from server.gcp_inventory import copy_names, named_from_state, scope_of
    from server.gcp_lifecycle import GcpSetupError, Generation
    from server.gcp_uninstall import (
        check_cluster_state,
        generation_variables,
        read_app_record,
        run_clusters,
        state_backup,
    )

    # The manifest's own names first, then each state's: `scope_of` reads one state, and the
    # destroy left the one that names everything as the backup.
    roles: list[str] = []
    sources = ["manifest"]
    problems: list[str] = []
    files = Generation(generation)
    try:
        clusters = run_clusters(manifest, variables=generation_variables(files))
        if files.tfvars.exists():
            sources.append(files.tfvars.name)
    except (OSError, GcpSetupError) as error:
        problems.append(f"the cluster names in {files.tfvars.name} ({type(error).__name__})")
        clusters = run_clusters(manifest)
    scope = scope_of(manifest, clusters=clusters)
    named = {(item.kind, item.name): item for item in scope.named}
    for path in (files.state, state_backup(files)):
        if not path.exists():
            continue
        try:
            check_cluster_state(path, run_id=manifest.run_id, project=manifest.gcp.project_id,
                                region=scope.region, clusters=clusters)
            items, found_roles = named_from_state(path), roles_from_state(path)
        except (OSError, ValueError, GcpSetupError) as error:
            problems.append(f"the names in {path.name} ({type(error).__name__})")
            continue
        sources.append(path.name)
        for item in items:
            named.setdefault((item.kind, item.name), item)
        roles.extend(role for role in found_roles if role not in roles)
    run = run_id or manifest.run_id
    scope = replace(scope, run_id=run, copies=copy_names(run), named=tuple(named.values()),
                    region=region or scope.region)
    try:
        record = read_app_record(manifest, files)
    except (OSError, GcpSetupError) as error:
        problems.append(f"the App identity in {files.app_record.name} ({error})")
        record = {}
    if record:
        sources.append(files.app_record.name)
    app_name = app or str(record.get("name") or DEFAULT_APP)
    recorded_client = (str(record["client_id"]) if record.get("client_id")
                       and record.get("name") == app_name else None)
    return GonePlan(
        run_id=run, project=project or manifest.gcp.project_id, scope=scope,
        names=databricks_names(manifest, run_id=run, app=app_name, app_client_id=recorded_client),
        profile=profile or manifest.databricks.profile, roles=tuple(roles), named_known=True,
        sources=tuple(sources), problems=tuple(problems), clusters=clusters)


def plan_from_run_id(run_id: str, *, project: str, region: str, profile: str | None,
                     app: str | None) -> GonePlan:
    """What can be asked for with a run ID alone: everything labeled, Rounds 2 and 3's copies by
    their names, the Unity Catalog objects and the secret scope by the names the run ID derives,
    and the App by its name. Nothing unlabeled, an unlabeled backup of the run's clusters among
    it: the installation ID those names hash is unknown."""

    from server.gcp_inventory import InventoryScope, copy_names

    scope = InventoryScope(run_id=run_id, region=region, copies=copy_names(run_id), lanes=True)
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


class DirectReads:
    """The client as `gcp_uninstall.still_standing` reads through it.

    Each read goes to `api`. One that fails is noted UNKNOWN by the census, as every failed read
    here is, and then raised to `still_standing` as a `GcpError`, which keeps the resource it was
    for: unconfirmed is never gone.
    """

    def __init__(self, api: Any, census: Census, names: Mapping[str, str]) -> None:
        self._api = api
        self._census = census
        #: Each full name as the census counts it ("vms r5-runner-0").
        self._names = names

    def get_resource(self, full_name: str) -> Any:
        from server.gcp_api import GcpError

        what = self._names.get(full_name) or _short(full_name)
        ok, found = self._census.read(f"the direct read of {what}",
                                      lambda: self._api.get_resource(full_name))
        if not ok:
            raise GcpError("a direct read failed, so the resource still counts")
        return found


def role_stands(api: Any, role: str) -> bool:
    """Whether Terraform's custom role still stands. A deleted one reads `deleted` until Google
    purges it, and grants nothing meanwhile."""

    from server.gcp_api import IAM, GcpError

    response = api.request("GET", f"{IAM}/{api.project_path}/roles/{role}")
    if response.status == 404:
        return False
    if response.status != 200 or not isinstance(response.body, dict):
        raise GcpError(f"custom role {role} could not be read", status=response.status)
    return not response.body.get("deleted")


def google_census(api: Any, plan: GonePlan, census: Census) -> None:
    """The Google half, one read at a time; the pieces are `gcp_inventory.inventory`'s, and the
    search's answers are confirmed as `gcp_uninstall`'s ALL GONE confirms them."""

    from server.gcp_inventory import (
        ASSET_TYPES,
        _read_named,
        active_batches,
        classify,
        run_global_addresses,
    )
    from server.gcp_uninstall import backups_of, still_standing

    scope = plan.scope

    def classified(results: Iterable[Mapping[str, Any]]) -> None:
        for resource in results:
            for item in classify([resource], scope):
                census.add(kind_of(item.type), item.name, str(resource.get("state") or item.reason))

    def confirmed(results: Iterable[Mapping[str, Any]]) -> None:
        # The index lags a delete by minutes, so each answer is read directly before it counts,
        # unless a direct list has counted it already.
        unread: dict[tuple[str, str], tuple[Any, str]] = {}
        for resource in results:
            for item in classify([resource], scope):
                key = (kind_of(item.type), item.name)
                if key not in census.left:
                    unread.setdefault(key, (item, str(resource.get("state") or item.reason)))
        reads = DirectReads(api, census, {item.full_name: f"{kind} {name}"
                                          for (kind, name), (item, _) in unread.items()})
        for item in still_standing(reads, [item for item, _detail in unread.values()]):
            key = (kind_of(item.type), item.name)
            census.add(*key, unread[key][1])

    ok, clusters = census.read("AlloyDB's cluster list", lambda: api.list_clusters(scope.region))
    if ok:
        classified(clusters)
    # The uninstall's own rule for which backups are the run's, for this check's run and region.
    ok, backups = census.read("AlloyDB's backup list", lambda: backups_of(
        api, scope.region, scope.run_id, plan.clusters or ()))
    if plan.clusters is None:
        census.unknown.append("the unlabeled backups of the run's clusters (no manifest names the "
                              "clusters)")
    for backup in backups or []:
        census.add("alloydb_backups", _short(str(backup.get("name") or "")),
                   backup_detail(backup, scope.run_id))
    ok, results = census.read(
        "Cloud Asset's search by the run's label",
        lambda: api.search_resources(query=f'labels:"{scope.run_id}"', asset_types=ASSET_TYPES))
    if ok:
        confirmed(results)
    ok, addresses = census.read("Compute's list of the run's global addresses",
                                lambda: run_global_addresses(api, scope.run_id))
    for address in addresses or []:
        census.add("global_addresses", str(address.get("name") or ""), "run label")
    if scope.lanes:
        ok, batches = census.read("the Spark batches still running",
                                  lambda: active_batches(api, scope))
        for batch in batches or []:
            census.add("spark_batches", batch.name, "running")
    if not plan.named_known:
        census.unknown.append("the network, subnet, firewall rules, router, service accounts and "
                              "their IAM bindings (no manifest names them)")
    networks: list[str] = []
    for item in scope.named:
        ok, found = census.read(f"{item.kind} {item.name}",
                                lambda item=item: _read_named(api, item, scope.region))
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
        ok, policy = census.read("the project's IAM policy", api.project_iam_policy)
        for binding in (policy or {}).get("bindings") or []:
            role = str(binding.get("role") or "")
            for member in binding.get("members") or []:
                if member in scope.members:
                    census.add("iam_bindings", f"{role} for {member}", "iam binding")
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
    if plan.profile is None:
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

    check("databricks_app", names.app, ["apps", "get", names.app], the_installations)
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
        generation = (path.resolve() if (path / "manifest.json").is_file()
                      else gcp_generation(path, archived=True))
        if generation is None:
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


def _check_target(args: argparse.Namespace, manifest_path: Path | None,
                  generation: Path | None) -> int:
    from server.gcp_uninstall import ALL_GONE_POLL_SECONDS, ALL_GONE_SETTLE_SECONDS
    from server.manifest import load_manifest

    if manifest_path is not None and generation is not None:
        manifest = load_manifest(manifest_path)
        if manifest.gcp is None:
            print(f"{manifest_path} is not a GCP installation's manifest")
            return 2
        plan = plan_from_manifest(manifest, generation, run_id=args.run_id, project=args.project,
                                  region=args.region, profile=args.profile, app=args.app)
    else:
        if not (args.project and args.region):
            print("a bare run ID needs --project and --region (and --profile for Databricks)")
            return 2
        plan = plan_from_run_id(args.run_id or args.target, project=args.project,
                                region=args.region, profile=args.profile, app=args.app)
    print(f"gcp_gone: run {plan.run_id} in {plan.scope.region}, names from "
          f"{', '.join(plan.sources)}", flush=True)
    api = gcp_client(plan.project)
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
