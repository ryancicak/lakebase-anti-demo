"""The GCP edition's preflight: what the workspace and the project would refuse, found before
anything is built (GCP design section 8.2). It provisions nothing, with one exception it deletes:
one Lakebase project, made to learn the workspace's region and to prove Lakebase creates there.

Each check is one Phase 0 met (2026-11-09), and each names its own remedy:

* **The identity's name is at most 63 bytes.** Lakebase names a Postgres role after the creating
  identity, and Postgres identifiers stop at 63 bytes; a Google service account's email was refused
  with ``name is too long`` (FINDINGS 1).
* **Lakebase creates in the region.** The regional gate stopped the Azure edition's first install;
  here the probe project's endpoint host also names the region (FINDINGS 0 and 2), which is never
  a setting.
* **The Lakebase Change Data Feed preview is on.** There is no public API for the toggle
  (FINDINGS 8), so the installer detects the missing preview, prints the exact page and toggle,
  and waits until it is on, then continues by itself (`wait_for_cdf_preview`). Its being off is
  the one finding that fails no report (`set_preview_apart`): the wait comes once every other
  check has passed.
* **The four Unity Catalog privileges,** the SQL warehouse and Apps; **Google:** a signed-in
  `gcloud`, Application Default Credentials for Terraform, an ACTIVE project, the APIs (enabled
  here when the identity may), the permissions the install and its removal need, AlloyDB cluster
  quota with room for seven (five standing and two restoring, against the default of ten per
  region), a zone in the region, and label-safe policy labels.

**What it can't check.** Whether a zone has C3 machines at the moment of the apply: no read
predicts it, so the apply reports it with its remedy (`gcp_lifecycle._remedy`).
"""

from __future__ import annotations

import json
import re
import secrets
import subprocess
import time
from collections.abc import Callable, Iterable, Mapping
from dataclasses import dataclass
from typing import Any

from . import lifecycle
from .gcp_api import _UNANSWERED, SERVICE_USAGE, THROTTLE_WAIT_SECONDS, GcpClient, GcpError
from .gcp_lifecycle import SUPPORTED_REGIONS, GcpSetupError
from .gcp_manifest import LABEL_KEY_PATTERN, LABEL_VALUE_PATTERN, OWN_LABELS
from .gcp_safe_change import COPY_CONTRACT_LABEL
from .targets import TargetConfigurationError, lakebase_region_from_host

CLOUD_RESOURCE_MANAGER = "https://cloudresourcemanager.googleapis.com/v1"
#: The APIs the installation drives (design 8.2, check 3), by their service names.
REQUIRED_APIS = (
    "alloydb.googleapis.com", "compute.googleapis.com", "servicenetworking.googleapis.com",
    "storage.googleapis.com", "secretmanager.googleapis.com", "pubsub.googleapis.com",
    "datastream.googleapis.com", "dataproc.googleapis.com", "cloudasset.googleapis.com",
    "iam.googleapis.com", "cloudresourcemanager.googleapis.com", "serviceusage.googleapis.com",
)
#: What the operator must hold for an install and its removal to finish, asked of
#: `testIamPermissions` in one call (check 4). One permission stands for each kind of resource
#: the install makes, as a role grants a kind's together. The IAM-policy getters and setters are
#: their own lines: every `google_*_iam_member` in `infra/gcp/iam.tf` reads a policy and writes
#: it back, and a role that makes a resource may not set its policy (Editor's doesn't). What the
#: install does inside its own bucket is the one thing a test on the project can't answer for
#: (below). Owner holds every permission here.
REQUIRED_PERMISSIONS = (
    "alloydb.clusters.create",  # the clusters, and the restore proof's copy
    "alloydb.instances.create",  # each cluster's primary
    "alloydb.backups.delete",  # removal deletes the clusters' backups, which outlive them
    "compute.networks.create",  # the VPC
    "compute.subnetworks.create",  # its subnet
    "compute.firewalls.create",  # its firewall rule
    "compute.routers.create",  # the Cloud Router and its NAT
    "compute.addresses.create",  # the NAT's address
    "compute.globalAddresses.create",  # the Private Services Access range
    "compute.instances.create",  # Round 5's runners, then driven by metadata and resets
    "servicenetworking.services.addPeering",  # the Private Services Access peering
    "storage.buckets.create",  # the bucket
    # Not storage.buckets.getIamPolicy, storage.buckets.setIamPolicy or storage.objects.create,
    # though the install needs all three in its bucket (its bindings, Datastream's agent's roles,
    # the job files, the JDBC driver, the runner archive): Owner and Editor hold none of them on
    # the project, and a new bucket's own policy gives all three to the project's owners and
    # editors (roles/storage.legacyBucketOwner), where a test on the project can't see them. The
    # live check of 2026-11-11 found the first install's operator holding neither policy
    # permission on the project, though that install had set the bucket's policy.
    "iam.serviceAccounts.create",  # the runner and Spark accounts
    "iam.serviceAccounts.actAs",  # a runner VM and a Spark batch run as those accounts
    "iam.serviceAccounts.getIamPolicy",  # the App's serviceAccountUser on both accounts
    "iam.serviceAccounts.setIamPolicy",  # the same
    "iam.roles.create",  # the two custom roles: address labels and secret labels
    "iam.roles.get",  # read back on every plan
    "iam.roles.update",  # a changed permission list
    "iam.roles.delete",  # removal deletes them
    "resourcemanager.projects.getIamPolicy",  # the project's bindings; ALL GONE reads them too
    "resourcemanager.projects.setIamPolicy",  # the App's and the Spark account's project roles
    "secretmanager.secrets.create",  # the password and control secrets
    "secretmanager.secrets.getIamPolicy",  # their bindings
    "secretmanager.secrets.setIamPolicy",  # the same
    "secretmanager.versions.add",  # the password's version and each runner's control DSN
    "secretmanager.versions.access",  # each control DSN, read back before a new one is added
    "pubsub.topics.create",  # Round 5's control topics
    "pubsub.topics.getIamPolicy",  # their bindings
    "pubsub.topics.setIamPolicy",  # the same
    "pubsub.subscriptions.create",  # their pull subscriptions
    "pubsub.subscriptions.getIamPolicy",  # their bindings
    "pubsub.subscriptions.setIamPolicy",  # the same
    "datastream.connectionProfiles.create",  # Round 6's two connection profiles
    "datastream.streams.create",  # Round 6's stream
    "dataproc.batches.create",  # Rounds 4 and 6's proof batches
    "dataproc.batches.delete",  # removal deletes every batch record of the run
    "serviceusage.services.enable",  # the APIs this preflight turns on
    "serviceusage.services.use",  # Terraform names the project as every request's quota project
    "cloudasset.assets.searchAllResources",  # the inventory, and removal's ALL GONE
)
#: Five standing clusters and two restoring at once, against AlloyDB's default of ten per region.
ALLOYDB_CLUSTERS_NEEDED = 7
ALLOYDB_CLUSTER_QUOTA_DEFAULT = 10
#: Postgres identifiers stop here, and Lakebase names a role after the creating identity.
IDENTITY_MAX_BYTES = 63
REQUIRED_PRIVILEGES = ("CREATE_STORAGE_CREDENTIAL", "CREATE_SERVICE_CREDENTIAL",
                       "CREATE_EXTERNAL_LOCATION", "CREATE_CATALOG")
#: The preview's check, as its finding names it: the one the installer waits out rather than
#: stops on (`set_preview_apart`).
CDF_PREVIEW_CHECK = "Lakebase Change Data Feed preview"
#: The preview's name as the Previews page shows it, and where the page is.
CDF_PREVIEW_NAME = "Lakebase Change Data Feed"
CDF_PREVIEW_PAGE = ("the workspace's Previews page: the profile menu at the top right, then "
                    "Previews")
#: How the Lakebase API words the preview being off (FINDINGS 8).
CDF_OFF_MARKER = "not enabled"
#: A parent no installation owns: a successful list or a NotFound for that parent proves the
#: preview API answered. An unreadable API proves neither on nor off.
CDF_PROBE_PARENT = ("projects/anti-demo-preflight/branches/production/databases/"
                    "databricks-postgres")
CDF_WAIT_BOUND_SECONDS = 2 * 3600.0
CDF_POLL_SECONDS = 30.0
API_ENABLE_BOUND_SECONDS = 300.0
#: The pauses the preflight waits out a project read that Google answered with a server error or
#: did not answer at all, a WAIT line each: the pauses the installer's client waits a throttle out
#: with (`gcp_api.THROTTLE_WAIT_SECONDS`), which it does itself before a 429 reaches here.
PROJECT_READ_WAIT_SECONDS = THROTTLE_WAIT_SECONDS
#: What a project read Google throttled or did not answer says once its waits are spent, in place
#: of "not ACTIVE": the read failed, not the project, and the preflight builds nothing.
PROJECT_NOT_FAULTED = "nothing is wrong with the project as far as is known"
PROJECT_READ_REMEDY = "Nothing was built. Run the same command again in a few minutes."


@dataclass(frozen=True)
class Finding:
    check: str
    ok: bool
    detail: str
    remedy: str | None = None
    wait_for_admin: bool = False


# --- Databricks ----------------------------------------------------------------------------------


def check_identity_length(user: str) -> Finding:
    """The installing identity's name, in bytes, against Postgres' identifier limit."""

    length = len(user.encode("utf-8"))
    if length <= IDENTITY_MAX_BYTES:
        return Finding("identity length", True, f"{user} is {length} bytes")
    return Finding(
        "identity length", False,
        f"{user} is {length} bytes; Lakebase refuses a creating identity over "
        f"{IDENTITY_MAX_BYTES} (its Postgres role is named after it)",
        "Run the installer as a user or a Databricks service principal, or as a service account "
        "whose email is at most 63 bytes.")


def probe_lakebase_region(
    profile: str,
    *,
    databricks: Callable[..., dict[str, Any]] = lifecycle._databricks_json,
    run: Callable[..., Any] = lifecycle._run,
    project: str | None = None,
) -> tuple[Finding, str | None]:
    """Make one Lakebase project, read its endpoint's region, delete it.

    The project's creation is the regional gate (FINDINGS 0); its endpoint host is the only place
    the workspace's Lakebase region is read from (FINDINGS 2). The project is deleted whatever
    happened after its creation.
    """

    project = project or f"anti-demo-preflight-{secrets.token_hex(3)}"
    spec = {"spec": {"display_name": "Lakebase Anti-Demo preflight", "pg_version": 17}}
    try:
        databricks(profile, "postgres", "create-project", project, "--json", json.dumps(spec),
                   "--timeout", "10m")
    except Exception as error:
        return Finding(
            "Lakebase region", False, f"Lakebase refused to create a project: {error}",
            "Lakebase must be able to create a project in this workspace's region; ask Databricks "
            "to enable Lakebase for the workspace, or install on a workspace in a region it "
            "serves."), None
    try:
        endpoint = databricks(profile, "postgres", "get-endpoint",
                              f"projects/{project}/branches/production/endpoints/primary")
        host = str((((endpoint.get("status") or {}).get("hosts") or {}).get("host")) or "")
        region = lakebase_region_from_host(host) if host else None
    except (Exception, TargetConfigurationError) as error:
        region = None
        detail = f"the probe project's endpoint named no region: {error}"
    else:
        detail = f"Lakebase created a project; its endpoint is in {region}" if region else (
            f"the probe project's endpoint host {host!r} named no region")
    finally:
        run(["databricks", "postgres", "delete-project", f"projects/{project}", "--purge",
             "--timeout", "10m", "-p", profile, "-o", "json"], capture=True, timeout=700)
    if region is None:
        return Finding("Lakebase region", False, detail,
                       "The endpoint host must read <endpoint>.database.<region>.gcp.databricks"
                       ".com; check the workspace is a GCP workspace."), None
    return Finding("Lakebase region", True, detail), region


def check_region_supported(region: str) -> Finding:
    if region in SUPPORTED_REGIONS:
        return Finding("region", True, f"{region} serves Lakebase, AlloyDB and Datastream")
    return Finding("region", False, f"{region} is not one of {', '.join(SUPPORTED_REGIONS)}",
                   "Install on a workspace whose Lakebase region is one AlloyDB and Datastream "
                   f"also serve: {', '.join(SUPPORTED_REGIONS)}.")


def check_warehouse(workspace: Any, warehouse_id: str) -> Finding:
    if not warehouse_id.strip():
        return Finding("SQL warehouse", False, "DATABRICKS_WAREHOUSE_ID is unset",
                       "Set DATABRICKS_WAREHOUSE_ID to a serverless SQL warehouse's id; Rounds 4 "
                       "and 6 read through it.")
    try:
        warehouse = workspace.warehouses.get(warehouse_id)
    except Exception as error:
        return Finding("SQL warehouse", False, f"warehouse {warehouse_id} unreadable: {error}",
                       "Set DATABRICKS_WAREHOUSE_ID to a warehouse this identity can use.")
    name = str(getattr(warehouse, "name", "") or warehouse_id)
    serverless = bool(getattr(warehouse, "enable_serverless_compute", False))
    detail = f"{name} ({'serverless' if serverless else 'not serverless'})"
    return Finding("SQL warehouse", True, detail)


def check_apps(workspace: Any) -> Finding:
    try:
        iterator = iter(workspace.apps.list())
        next(iterator, None)
    except Exception as error:
        return Finding("Databricks Apps", False, f"the Apps API refused: {error}",
                       "Databricks Apps must be available to this identity on the workspace.")
    return Finding("Databricks Apps", True, "the Apps API answers")


def _privilege_names(assignments: Iterable[Any]) -> set[str]:
    names: set[str] = set()
    for assignment in assignments:
        for item in getattr(assignment, "privileges", None) or []:
            privilege = getattr(item, "privilege", item)
            names.add(str(getattr(privilege, "value", privilege)))
    return names


def check_privileges(workspace: Any, user: str) -> Finding:
    """The four metastore privileges the installer's Unity Catalog objects need, read as the
    identity's effective privileges; the metastore's owner holds them all."""

    try:
        assignment = workspace.metastores.current()
        metastore_id = str(getattr(assignment, "metastore_id", "") or "")
        if not metastore_id:
            raise RuntimeError("the workspace has no metastore assigned")
        metastore = workspace.metastores.get(metastore_id)
        owner = str(getattr(metastore, "owner", "") or "")
    except Exception as error:
        return Finding("Unity Catalog privileges", False, f"unreadable: {error}",
                       "The workspace must have a Unity Catalog metastore this identity can read.")
    # The owner holds every privilege without a grant, so the grants are not read for the owner
    # (the first live run, 2026-11-09, listed only USE_MARKETPLACE_ASSETS for the owner).
    if owner.casefold() == user.casefold():
        return Finding("Unity Catalog privileges", True,
                       f"{user} owns the metastore {metastore_id}")
    try:
        # The SDK (0.128) takes the securable type as the REST path's word, "metastore"; the
        # SecurableType enum stringifies to "SecurableType.METASTORE", which the API refuses as
        # "not a valid securable type" (the first live run's refusal).
        effective = workspace.grants.get_effective("metastore", metastore_id, principal=user)
    except Exception as error:
        return Finding("Unity Catalog privileges", False, f"unreadable: {error}",
                       "The workspace must have a Unity Catalog metastore this identity can read "
                       "grants on.")
    held = _privilege_names(getattr(effective, "privilege_assignments", None) or [])
    missing = [name for name in REQUIRED_PRIVILEGES if name not in held]
    if missing:
        grants = "; ".join(f"GRANT {name.replace('_', ' ')} ON METASTORE TO `{user}`"
                           for name in missing)
        return Finding("Unity Catalog privileges", False, f"missing {', '.join(missing)}",
                       f"Have a metastore admin run: {grants}")
    return Finding("Unity Catalog privileges", True, f"{', '.join(REQUIRED_PRIVILEGES)} held")


def check_cdf_preview(workspace: Any, *, parent: str = CDF_PROBE_PARENT) -> Finding:
    """Whether the Lakebase Change Data Feed preview is on, read from the API's own answer."""

    from databricks.sdk.errors import NotFound

    try:
        next(iter(workspace.postgres.list_cdf_configs(parent=parent)), None)
    except Exception as error:
        text = str(error).strip().lower()
        if CDF_OFF_MARKER in text and (text.rstrip(".") == CDF_OFF_MARKER
                                       or "cdf" in text or "change data feed" in text):
            return Finding(
                CDF_PREVIEW_CHECK, False,
                "the preview is off on this workspace (Round 6's Lakebase lane needs it)",
                f"Turn on \"{CDF_PREVIEW_NAME}\" in {CDF_PREVIEW_PAGE}. There is no API for it; "
                "the installer waits until it is on, then continues by itself.",
                wait_for_admin=True)
        missing = isinstance(error, NotFound) or text.startswith("not_found:")
        target = re.search(r"\b(parent|project|branch|database|cdfconfig)\b", text)
        if missing and "no api found" not in text and (target or parent.lower() in text):
            return Finding(CDF_PREVIEW_CHECK, True, "the API answered: probe parent not found")
        detail = lifecycle._redact_databricks_secrets(f"{type(error).__name__}: {error}")
        return Finding(CDF_PREVIEW_CHECK, False,
                       f"could not verify the preview ({detail.splitlines()[0][:160]})",
                       "Check the Databricks profile and Lakebase API access, then retry.")
    return Finding(CDF_PREVIEW_CHECK, True, "the API answers for the preview")


def set_preview_apart(findings: Iterable[Finding]) -> tuple[list[Finding], bool]:
    """The findings `report` judges, and whether the preview is off and must be waited for.

    The preview off is never a refusal (design 8.2): no API turns it on, so the installer waits
    for a workspace admin's click (`wait_for_cdf_preview`), and that wait prints the page and the
    toggle, once. So the off finding leaves the report, and every other failure still stops the
    run before any wait. A preview that is on stays, as its OK line.
    """

    kept: list[Finding] = []
    off = False
    for finding in findings:
        if finding.check == CDF_PREVIEW_CHECK and finding.wait_for_admin:
            off = True
        else:
            kept.append(finding)
    return kept, off


def wait_for_cdf_preview(
    workspace: Any,
    *,
    profile: str,
    sleep: Callable[[float], None] = time.sleep,
    clock: Callable[[], float] = time.monotonic,
    echo: Callable[[str], None] = lambda line: print(line, flush=True),
    bound_seconds: float = CDF_WAIT_BOUND_SECONDS,
) -> Finding:
    """Wait, polling, until the preview is on, so the install is unattended from the click on."""

    started = clock()
    asked = False
    while True:
        finding = check_cdf_preview(workspace)
        if finding.ok:
            if asked:
                echo(f"OK    {CDF_PREVIEW_NAME}: the preview is on; continuing")
            return finding
        if not finding.wait_for_admin:
            raise GcpSetupError(f"{finding.check}: {finding.detail}. {finding.remedy}")
        if not asked:
            echo(f"WAIT  {CDF_PREVIEW_NAME} is off on this workspace, and no API can turn it on.")
            echo(f"      Turn it on in {CDF_PREVIEW_PAGE}, as a workspace admin, under the name "
                 f"\"{CDF_PREVIEW_NAME}\" (profile {profile}).")
            echo(f"      The installer checks every {CDF_POLL_SECONDS:.0f}s and continues by "
                 "itself once it is on.")
            asked = True
        if clock() - started + CDF_POLL_SECONDS >= bound_seconds:
            raise GcpSetupError(
                f"{CDF_PREVIEW_NAME} was still off after {bound_seconds / 3600:.0f} hours. "
                f"Turn it on in {CDF_PREVIEW_PAGE} and run the same command again.")
        sleep(CDF_POLL_SECONDS)


def run_databricks(
    workspace: Any,
    *,
    profile: str,
    user: str,
    warehouse_id: str,
    databricks: Callable[..., dict[str, Any]] = lifecycle._databricks_json,
    run: Callable[..., Any] = lifecycle._run,
) -> tuple[str | None, list[Finding]]:
    """Every Databricks check (design 8.2, check 1 and check 7). Returns the region the probe
    found and the findings; the preview is checked here, and the caller sets an off one apart
    (`set_preview_apart`) and waits for it once every other check has passed."""

    findings = [check_identity_length(user)]
    region: str | None = None
    if findings[0].ok:
        probe, region = probe_lakebase_region(profile, databricks=databricks, run=run)
        findings.append(probe)
        if region is not None:
            findings.append(check_region_supported(region))
    findings.extend([check_warehouse(workspace, warehouse_id), check_apps(workspace),
                     check_privileges(workspace, user), check_cdf_preview(workspace)])
    return region, findings


# --- Google --------------------------------------------------------------------------------------


def check_gcloud_token(run: Callable[..., subprocess.CompletedProcess[str]] = subprocess.run
                       ) -> Finding:
    result = run(["gcloud", "auth", "print-access-token"], capture_output=True, text=True,
                 timeout=60, check=False)
    if result.returncode == 0 and (result.stdout or "").strip():
        return Finding("gcloud sign-in", True, "gcloud mints an access token")
    return Finding("gcloud sign-in", False, "gcloud has no usable sign-in",
                   "Run 'gcloud auth login' as the operator who installs.")


def check_application_default_credentials(
    run: Callable[..., subprocess.CompletedProcess[str]] = subprocess.run,
) -> Finding:
    result = run(["gcloud", "auth", "application-default", "print-access-token"],
                 capture_output=True, text=True, timeout=60, check=False)
    if result.returncode == 0 and (result.stdout or "").strip():
        return Finding("Application Default Credentials", True, "Terraform's credentials exist")
    return Finding("Application Default Credentials", False,
                   "no Application Default Credentials; Terraform's google provider needs them",
                   "Run 'gcloud auth application-default login' as the same operator.")


def check_project_active(
    client: GcpClient,
    *,
    waits: Iterable[float] = PROJECT_READ_WAIT_SECONDS,
    sleep: Callable[[float], None] = time.sleep,
    echo: Callable[[str], None] = lambda line: print(line, flush=True),
) -> Finding:
    """Whether the project is ACTIVE, as Cloud Resource Manager reads it.

    A read Google answered with a server error (5xx), or did not answer at all, says nothing about
    the project: it is waited out, a pause of each of `waits` with a WAIT line each, and asked
    again. A throttle (429) is the client's to wait out, and the installer's waits one out for
    minutes, saying so (`gcp_api.THROTTLE_WAIT_SECONDS`). Any of the three that outlasts its waits
    fails the check as what it is, never as a project that is not ACTIVE: a fresh install's
    preflight called a throttled read "the project is 429, not ACTIVE" (2026-12-03).
    """

    pauses = iter(waits)
    while True:
        try:
            response = client.request("GET", f"{CLOUD_RESOURCE_MANAGER}/projects/{client.project}")
        except GcpError as error:
            if not isinstance(error.__cause__, _UNANSWERED):
                raise  # not Google's silence: gcloud's sign-in, say
            cause = type(error.__cause__).__name__
            waited_for, reason = "the network", f"Google gave no answer ({cause})"
            failure = f"Google gave no answer to the project read ({cause}) however often asked"
        else:
            body = response.body if isinstance(response.body, Mapping) else {}
            state = str(body.get("lifecycleState") or "")
            if response.status == 200 and state == "ACTIVE":
                return Finding("project", True, "the project is ACTIVE")
            if response.status in (403, 404):
                return Finding("project", False, f"the project is unreadable ({response.status})",
                               "Set GCP_PROJECT to a project this operator can read, or ask for "
                               "Viewer on it.")
            if response.status == 429:
                return Finding("project", False, "Google throttled the project read (HTTP 429) "
                               f"and kept throttling it; {PROJECT_NOT_FAULTED}",
                               PROJECT_READ_REMEDY)
            if response.status < 500:
                return Finding("project", False,
                               f"the project is {state or response.status}, not ACTIVE",
                               "Install into an ACTIVE project.")
            waited_for, reason = "Google", f"Google answered HTTP {response.status}"
            failure = (f"Google answered the project read with HTTP {response.status} however "
                       "often asked")
        pause = next(pauses, None)
        if pause is None:
            return Finding("project", False, f"{failure}; {PROJECT_NOT_FAULTED}",
                           PROJECT_READ_REMEDY)
        echo(f"WAIT  {pause:.0f}s for {waited_for}, then the project read again: {reason}")
        sleep(pause)


def check_apis(
    client: GcpClient, *, enable: bool = True, services: Iterable[str] = REQUIRED_APIS
) -> Finding:
    """Every API enabled, enabling the disabled ones when `enable` is set and the identity may."""

    disabled = [service for service in services if not client.service_enabled(service)]
    if not disabled:
        return Finding("APIs", True, "all enabled")
    if not enable:
        return Finding("APIs", False, f"disabled: {', '.join(disabled)}",
                       f"Run 'gcloud services enable {' '.join(disabled)}'.")
    failed: list[str] = []
    for service in disabled:
        response = client.request(
            "POST", f"{SERVICE_USAGE}/{client.project_path}/services/{service}:enable", {},
            idempotent=False)
        if response.status != 200 or not isinstance(response.body, Mapping):
            failed.append(service)
            continue
        state, _ = client.wait_operation(SERVICE_USAGE, response.body,
                                         bound_seconds=API_ENABLE_BOUND_SECONDS)
        if state != "Succeeded":
            failed.append(service)
    if failed:
        return Finding("APIs", False, f"could not enable: {', '.join(failed)}",
                       f"Have a project owner run 'gcloud services enable {' '.join(failed)}'.")
    return Finding("APIs", True, f"enabled now: {', '.join(disabled)}")


def check_permissions(
    client: GcpClient, permissions: Iterable[str] = REQUIRED_PERMISSIONS
) -> Finding:
    wanted = list(permissions)
    response = client.request(
        "POST", f"{CLOUD_RESOURCE_MANAGER}/projects/{client.project}:testIamPermissions",
        {"permissions": wanted}, idempotent=False)
    body = response.body if isinstance(response.body, Mapping) else {}
    if response.status != 200:
        return Finding("IAM permissions", False, f"unreadable ({response.status})",
                       "The operator needs at least Viewer on the project to test permissions.")
    held = set(body.get("permissions") or [])
    missing = [name for name in wanted if name not in held]
    if missing:
        return Finding("IAM permissions", False, f"missing {', '.join(missing)}",
                       "Grant the operator the roles the apply needs on the project (Owner, or "
                       "roles that hold every permission docs/GCP.md lists), then try again.")
    return Finding("IAM permissions", True, f"all {len(wanted)} permissions held")


def check_alloydb_quota(client: GcpClient, region: str) -> Finding:
    try:
        used = len(client.list_clusters(region))
    except GcpError as error:
        return Finding("AlloyDB clusters", False, f"the clusters in {region} are unreadable: "
                       f"{error}", "Enable the AlloyDB API and grant alloydb.clusters.list.")
    free = ALLOYDB_CLUSTER_QUOTA_DEFAULT - used
    detail = (f"{used} of {ALLOYDB_CLUSTER_QUOTA_DEFAULT} used in {region}, {free} free, "
              f"{ALLOYDB_CLUSTERS_NEEDED} needed")
    if free >= ALLOYDB_CLUSTERS_NEEDED:
        return Finding("AlloyDB clusters", True, detail)
    return Finding("AlloyDB clusters", False, detail,
                   f"Request {ALLOYDB_CLUSTERS_NEEDED - free} more AlloyDB clusters in {region} "
                   "(the console's Quotas page), delete clusters this project no longer needs, "
                   "or install in another region.")


def check_zone(zone: str, region: str) -> Finding:
    if re.fullmatch(r"[a-z]+-[a-z]+[0-9]-[a-z]", zone) and zone.startswith(f"{region}-"):
        return Finding("zone", True, f"{zone} is in {region}")
    return Finding("zone", False, f"{zone} is not a zone of {region}",
                   f"Set GCP_ZONE to a zone of {region}, such as {region}-b, or leave it unset.")


def check_labels(policy_labels: Mapping[str, str], lease_date_label: str | None) -> Finding:
    """Every policy label is label-safe and none collides with the installation's own."""

    # Reserve the copy contract at input, not when reading older manifests for cleanup.
    reserved = OWN_LABELS | {COPY_CONTRACT_LABEL}
    problems: list[str] = []
    for name, value in policy_labels.items():
        if re.fullmatch(LABEL_KEY_PATTERN, name) is None:
            problems.append(f"{name!r} is not a label-safe key")
        elif re.fullmatch(LABEL_VALUE_PATTERN, value) is None:
            problems.append(f"{name}'s value {value!r} is not label-safe")
        if name in reserved:
            problems.append(f"{name!r} is one of the installation's own labels")
    if lease_date_label:
        if re.fullmatch(LABEL_KEY_PATTERN, lease_date_label) is None:
            problems.append(f"GCP_LEASE_DATE_LABEL {lease_date_label!r} is not a label-safe key")
        if lease_date_label in policy_labels:
            problems.append(f"{lease_date_label!r} is both the lease's date label and a fixed "
                            "policy label")
        if lease_date_label in reserved:
            problems.append(f"{lease_date_label!r} would write a date over an installation label")
    if problems:
        return Finding("labels", False, "; ".join(problems),
                       "Labels are lowercase letters, digits, '_' and '-', 63 characters at most, "
                       "keys starting with a letter; fix GCP_POLICY_LABELS or "
                       "GCP_LEASE_DATE_LABEL.")
    count = len(policy_labels) + (1 if lease_date_label else 0)
    return Finding("labels", True, f"{count} policy label(s), all label-safe" if count
                   else "no policy labels required")


def run_google(
    client: GcpClient,
    *,
    region: str,
    zone: str,
    policy_labels: Mapping[str, str],
    lease_date_label: str | None,
    run: Callable[..., subprocess.CompletedProcess[str]] = subprocess.run,
    enable_apis: bool = True,
) -> list[Finding]:
    """Every Google check (design 8.2, checks 2 to 6), in the order each depends on the last."""

    findings = [check_gcloud_token(run), check_application_default_credentials(run)]
    if not findings[0].ok:
        return findings
    findings.append(check_project_active(client))
    if not findings[-1].ok:
        return findings
    findings.extend([check_apis(client, enable=enable_apis), check_permissions(client),
                     check_alloydb_quota(client, region), check_zone(zone, region),
                     check_labels(policy_labels, lease_date_label)])
    return findings


def report(findings: Iterable[Finding],
           echo: Callable[[str], None] = lambda line: print(line, flush=True)) -> None:
    """Print every finding; stop on the first group with a failure, naming each remedy."""

    failed: list[Finding] = []
    for finding in findings:
        if finding.ok:
            echo(f"OK    {finding.check}: {finding.detail}")
        else:
            echo(f"FAIL  {finding.check}: {finding.detail}")
            if finding.remedy:
                echo(f"      {finding.remedy}")
            failed.append(finding)
    if failed:
        names = ", ".join(finding.check for finding in failed)
        raise GcpSetupError(f"preflight failed on {names}; nothing was built. Each line above "
                            "names what to do.")


__all__ = [
    "ALLOYDB_CLUSTERS_NEEDED",
    "CDF_PREVIEW_CHECK",
    "CDF_PREVIEW_NAME",
    "IDENTITY_MAX_BYTES",
    "REQUIRED_APIS",
    "REQUIRED_PERMISSIONS",
    "REQUIRED_PRIVILEGES",
    "Finding",
    "check_alloydb_quota",
    "check_apis",
    "check_application_default_credentials",
    "check_apps",
    "check_cdf_preview",
    "check_gcloud_token",
    "check_identity_length",
    "check_labels",
    "check_permissions",
    "check_privileges",
    "check_project_active",
    "check_region_supported",
    "check_warehouse",
    "check_zone",
    "probe_lakebase_region",
    "report",
    "run_databricks",
    "run_google",
    "set_preview_apart",
    "wait_for_cdf_preview",
]
