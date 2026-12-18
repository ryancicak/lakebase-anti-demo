"""The GCP edition's installer: `./antidemo gcp-setup` (GCP design, section 8).

This module is the Google Cloud counterpart of `azure_lifecycle.py`, one for one where the clouds
allow it. The installation is built from four settings and no key (design 8.1):

    DATABRICKS_HOST=https://<workspace>.<n>.gcp.databricks.com   the edition comes from the host
    DATABRICKS_PROFILE=<profile>                                   the operator's Databricks sign-in
    DATABRICKS_WAREHOUSE_ID=<id>                                   Rounds 4 and 6 read through it
    GCP_PROJECT=<project id>                                       pre-existing; never created here

Optional: `GCP_ZONE` (the Round 5 runners' zone; `<region>-b` when unset, because
`<region>-a` had no C3 machines on 2026-11-09), `GCP_POLICY_LABELS` (`name=value` pairs written on
every labeled resource), `GCP_LEASE_DATE_LABEL` (a label carrying the lease's date as YYYY-MM-DD,
moved with `expires-at`), `ANTI_DEMO_OWNER`, `ANTI_DEMO_OPERATOR_IP` (detected when unset) and
`DATABRICKS_APP_NAME`.

**No Google secret.** The operator is `gcloud` (a signed-in user, whose Application Default
Credentials Terraform uses); the App is the Unity Catalog service credential's service account; the
runners and the Spark batches are their attached service accounts. The region is the workspace's,
never a setting: the preflight makes one Lakebase project, reads its endpoint's region and deletes
it, which is also the regional gate that stopped the Azure edition's first install.

**What it calls from the AWS installer as it is** (`server/lifecycle.py`), because it is
Databricks' and the same on every cloud: Lakebase's seven projects and their seals, the base schema
and its proof (on Lakebase and on each AlloyDB cluster alike), the coordination store, the wait for
scale zero, Round 4's synced table and Round 6's change feed over a catalog this installer owns.

**What is Google's:** `infra/gcp`, with the two Unity Catalog credentials' service accounts as
inputs, its clusters sealed from its outputs; Unity Catalog on the installation's own bucket (a
storage credential, an external location per prefix, a catalog on one of them); the App's Google
identity, a Unity Catalog service credential, so the App holds no Google secret; and the proof
that a point-in-time restore works before Rounds 2 and 3 are offered, because a new cluster has no
restorable point until its first automated backup has run (FINDINGS 20).

**All six rounds, in this order.** The first apply stands the network, the bucket, the identities
and their roles, the secrets, Round 5's control topics and Rounds 2 and 3's clusters, and the
manifest is sealed from it. After Lakebase's projects, the seeds and the wait for scale zero come
Unity Catalog's objects, the App, Round 4's synced table on its external source and Round 6's
change feed. `infra/gcp` is applied again whenever its own files or its variables changed since
the last apply that finished (their digest is kept beside the state, `infra_applied`), so an apply
that failed or was cut off is made again on the next run. The second apply, while any AlloyDB lane
is unsealed and only when its variables moved, adds the r4, r5 and r6 clusters, the two Round 5
runners and Datastream's addresses on r6's instance. Then `gcp_lanes_setup.install_lanes` builds
Round 4's Spark lane and Round 6's Datastream lane, proves each once cold and seals it, and
`gcp_round5_setup.install_round5` installs both runners, makes each lane's roles, proves the
managed pool off and seals Round 5. The restore proof and the deploy come last, and the run ends
only once the App's `/readyz` reports the ring ready. Until a lane is sealed, Round 4 or 6 races
Lakebase alone, saying so, and Round 5 is not executable.

**The generation directory** (`.anti-demo-gcp/`) holds the manifest, Terraform's state and
variables, the first provision's identity (so even a run that stopped before Terraform finished
resumes with the same names and settings), the `postgres` password (readable
by this user alone; it reaches AlloyDB and Secret Manager through Terraform's write-only variables
and is never in state), the App's record, the digest of `infra/gcp`'s files and variables at the
last apply that finished, and the restore proof's record. `./antidemo gcp-cleanup` acts on exactly
the installation this directory describes.
"""

from __future__ import annotations

import asyncio
import hashlib
import json
import os
import re
import secrets
import string
import subprocess
import tempfile
import time
import urllib.error
import urllib.request
from collections.abc import Callable, Mapping
from dataclasses import asdict, dataclass, field, replace
from datetime import UTC, datetime, timedelta
from pathlib import Path
from typing import Any
from uuid import uuid4

from . import lifecycle
from .gcp_api import ALLOYDB, THROTTLE_WAIT_SECONDS, GcpClient, GcpError
from .gcp_identity import gcloud_token_source
from .gcp_manifest import AlloyDbEnvironmentSeal, GcpManifest, GcpUnityCatalogSeal
from .home_cloud import GCP
from .manifest import (
    PROJECT_ROOT,
    DatabricksManifest,
    DemoManifest,
    Round4Resources,
    RoundEnvironmentSeal,
    apply_manifest_environment,
    load_manifest,
    save_manifest,
)
from .model_score import ModelScoreContract
from .models import RoundId
from .reconcile import GCP_LOSS_GUIDANCE, GCP_RESUME_COMMAND, PRESENCE_MISSING, PRESENCE_PRESENT
from .targets import ConnectionMaterial

#: The installation's files on the operator's machine (the Azure edition's `.anti-demo-azure/`).
GENERATION = PROJECT_ROOT / ".anti-demo-gcp"
TERRAFORM_ROOT = PROJECT_ROOT / "infra" / "gcp"
INFRA_NAME_PREFIX = "lakebase-anti-demo"
INFRA_NAT_ADDRESS_COUNT = 4
#: Every cluster's initial user. Rounds 2 and 3's restored copies carry its login over.
ADMIN_LOGIN = "postgres"
#: The rounds whose AlloyDB clusters the first apply stands and seals (infra/gcp's `rounds`
#: variable). Round 1 never has one (design 6.1: AlloyDB has no scale-to-zero); r4, r5 and r6 join
#: at the second apply, with their lanes (`gcp_lanes_setup.ALL_CLUSTER_ROUNDS`).
ROUND_KEYS = ("r2", "r3")
#: The rounds that race on the orders schema, and so get it seeded. Round 5's Lakebase project is
#: seeded as on Azure; its r5 cluster comes with the second apply and gets the same schema from
#: Round 5's setup (`gcp_round5_setup.seed_r5_cluster`), as r4 and r6 get it from `gcp_lanes_setup`.
SEEDED_LAKEBASE_ROUNDS = (1, 2, 3, 5)
SEEDED_ALLOYDB_ROUNDS = ("r2", "r3")
#: The regions Lakebase serves on GCP that AlloyDB and Datastream also serve (design 8.1). The
#: workspace's region must be one of them; the preflight refuses the others by name.
SUPPORTED_REGIONS = ("us-central1", "us-east4", "us-west1")
#: The bucket prefixes that get a Unity Catalog external location: the catalog's managed
#: location, Round 4's source, Round 6's history and the change feed's destination.
EXTERNAL_LOCATION_PREFIXES = ("uc_managed", "r4_source", "r6_history", "change_feed")

#: A Terraform run that stopped only on these is asked again: AlloyDB runs one operation per
#: instance at a time and refuses a second with ABORTED (FINDINGS 26); Google's front end
#: throttles and times out; and an IAM binding on a service account made seconds earlier can be
#: refused as if the account did not exist until IAM has caught up.
TERRAFORM_RETRYABLE = re.compile(
    r"unable to queue the operation|ABORTED|Error 409|Error 429|rateLimitExceeded"
    r"|Error 50[023]|backendError|internalError"
    r"|Service account [^ ]+ does not exist|Invalid service account"
)
TERRAFORM_ATTEMPTS = 3
TERRAFORM_RETRY_SECONDS = 60.0
#: How many times one install resumes itself after a transient error (`GcpSetup.run`), and how
#: long it waits first.
SETUP_ATTEMPTS = 3
SETUP_RESUME_SECONDS = 30.0
#: How long Unity Catalog's validation of a new external location may keep failing while the
#: storage credential's new bucket roles propagate (about a minute in Phase 0, bounded like
#: Azure's).
UC_VALIDATION_BOUND_SECONDS = 900.0
UC_VALIDATION_RETRY_SECONDS = 20.0
#: The restore proof: a new cluster has no restorable point until its first automated backup has
#: run, and `earliestRestorableTime` never said when (FINDINGS 31), so the installer proves a
#: restore instead. The backup window is the next whole hour, so the proof may wait up to about
#: an hour and a quarter; each attempt is one restore operation, bounded like a bout's.
RESTORE_PROOF_BOUND_SECONDS = 2 * 3600.0
RESTORE_PROOF_RETRY_SECONDS = 60.0
RESTORE_OPERATION_BOUND_SECONDS = 900.0
#: How long the deployed App may take to report every round READY on `/readyz`.
READYZ_BOUND_SECONDS = 600.0
READYZ_RETRY_SECONDS = 10.0


class GcpSetupError(RuntimeError):
    """The GCP installer stopped on something it names, with what to do about it."""


@dataclass(frozen=True)
class GcpInputs:
    """What a GCP installation is built from (design 8.1), all of it settings, none secret."""

    databricks_profile: str
    project_id: str
    owner: str
    operator_cidr: str
    #: The Round 5 runners' zone; None takes `default_zone` for the workspace's region (design
    #: 8.1 pins a zone because unpinned creates landed on refusing machine types on Azure).
    #: AlloyDB places each primary in a zone of the region itself.
    zone: str | None = None
    policy_labels: Mapping[str, str] = field(default_factory=dict)
    lease_date_label: str | None = None
    ttl_hours: float = 72.0
    #: The SQL warehouse Rounds 4 and 6 read through, and the App's name in the workspace.
    warehouse_id: str = ""
    app_name: str = lifecycle.DEFAULT_APP_NAME
    #: Explicitly choosing the default name is different from omitting it on resume.
    app_name_explicit: bool = False
    name_prefix: str = INFRA_NAME_PREFIX
    nat_address_count: int = INFRA_NAT_ADDRESS_COUNT
    # Filled only from the active gcloud operator or an existing installation's seal.
    operator_account: str = ""


@dataclass(frozen=True)
class Generation:
    """The installation's files on the operator's machine."""

    root: Path = GENERATION

    @property
    def manifest(self) -> Path:
        return self.root / "manifest.json"

    @property
    def state(self) -> Path:
        return self.root / "terraform.tfstate"

    @property
    def tfvars(self) -> Path:
        return self.root / "terraform.tfvars.json"

    @property
    def admin_password(self) -> Path:
        """The clusters' `postgres` password: Terraform's write-only variable, read from here."""

        return self.root / "admin-password"

    @property
    def provision_record(self) -> Path:
        """The first provision's identity and original settings (`ProvisionRecord`)."""

        return self.root / "provision.json"

    @property
    def app_record(self) -> Path:
        return self.root / "app.json"

    @property
    def infra_digest(self) -> Path:
        """The digest of `infra/gcp`'s files and variables at the last apply that finished
        (`infra_applied`)."""

        return self.root / "infra-digest"

    @property
    def restore_proof(self) -> Path:
        """When a point-in-time restore was proven to work, and how long it took."""

        return self.root / "restore-proof.json"

    def ensure(self) -> None:
        self.root.mkdir(mode=0o700, parents=True, exist_ok=True)


def _private(path: Path, text: str) -> None:
    """Write `text` readable by this user alone, as the manifest is."""

    temporary = path.with_suffix(path.suffix + ".tmp")
    temporary.write_text(text, encoding="utf-8")
    temporary.chmod(0o600)
    os.replace(temporary, path)


def new_run_id(now: datetime | None = None) -> str:
    """The AWS installer's shape, ``gcp-`` for ``ad-``: when it began, and four hex digits.

    22 characters, inside infra/gcp's 24-character rule for `run_id`.
    """

    stamp = (now or datetime.now(UTC)).strftime("%Y%m%d-%H%M")
    return f"gcp-{stamp}-{secrets.token_hex(2)}"


def new_admin_password() -> str:
    """28 random letters and digits, and one of each class `password.enforce_complexity=on`
    requires on every public-IP instance (FINDINGS 9)."""

    alphabet = string.ascii_letters + string.digits
    return "".join(secrets.choice(alphabet) for _ in range(28)) + "Aa1-"


def default_zone(region: str) -> str:
    """The zone an installation takes when `GCP_ZONE` is unset: ``<region>-b``. Every region has
    one, and in us-west1 it was the zone with C3 machines when zone a had none (FINDINGS 11)."""

    return f"{region}-b"


def backup_start_hour(now: datetime | None = None) -> int:
    """The daily automated backup's hour (UTC): the next whole hour at least five minutes ahead.

    Continuous backup's first restorable point exists only after the first automated backup has
    run (FINDINGS 20), so the installer sets the window just ahead of the apply and then proves a
    restore (`prove_restore`) before Rounds 2 and 3 are offered.
    """

    moment = (now or datetime.now(UTC)).astimezone(UTC) + timedelta(minutes=5)
    return (moment.replace(minute=0, second=0, microsecond=0) + timedelta(hours=1)).hour


def _gcp(manifest: DemoManifest) -> GcpManifest:
    if manifest.gcp is None:
        raise GcpSetupError("this manifest is not a GCP installation's: it has no gcp section")
    return manifest.gcp


def parse_policy_labels(value: str) -> dict[str, str]:
    """`GCP_POLICY_LABELS`: comma-separated `name=value` pairs; the label grammar is checked by
    the manifest (`gcp_manifest.own_labels` and `GcpManifest`) and the preflight, not here."""

    labels: dict[str, str] = {}
    pairs = (item.strip() for item in value.split(","))
    for pair in filter(None, pairs):
        name, _, label_value = pair.partition("=")
        labels[name.strip()] = label_value.strip()
    return labels


def inputs_from_environment(environ: Mapping[str, str] | None = None) -> GcpInputs:
    """The installer's settings from the environment (`.env.bootstrap` on the GCP path)."""

    env = dict(os.environ if environ is None else environ)
    required = ("DATABRICKS_PROFILE", "GCP_PROJECT")
    missing = [name for name in required if not env.get(name, "").strip()]
    if missing:
        raise GcpSetupError(f"the GCP installer needs {', '.join(missing)}. To load the original "
                            f".env.bootstrap settings, run '{GCP_RESUME_COMMAND}'.")
    prefix = env.get("TF_VAR_name_prefix", INFRA_NAME_PREFIX)
    if not re.fullmatch(r"[a-z][a-z0-9-]{1,22}[a-z0-9]", prefix) or "--" in prefix:
        raise GcpSetupError("TF_VAR_name_prefix is not a valid infra/gcp name prefix")
    count = env.get("TF_VAR_nat_address_count", str(INFRA_NAT_ADDRESS_COUNT))
    if not re.fullmatch(r"[0-9]{1,3}", count) or not INFRA_NAT_ADDRESS_COUNT <= int(count) <= 300:
        raise GcpSetupError("TF_VAR_nat_address_count must be a whole number from 4 to 300")
    # An AWS or Azure value in the env file is refused by bootstrap.sh, which names its line; one
    # the operator's shell exported is never read here, and `GcpSetup.run` drops it.
    # ANTI_DEMO_OPERATOR_IP names the operator's address outright, as on AWS (an address or its
    # /32); otherwise it's detected.
    named = env.get(lifecycle.OPERATOR_IP_ENV, "").strip()
    operator_cidr = lifecycle._validate_operator_cidr(
        (named if "/" in named else f"{named}/32") if named
        else lifecycle._require_operator_cidr())
    app_name = env.get("DATABRICKS_APP_NAME", "").strip()
    return GcpInputs(
        databricks_profile=env["DATABRICKS_PROFILE"].strip(),
        project_id=env["GCP_PROJECT"].strip(),
        owner=env.get("ANTI_DEMO_OWNER", "").strip(),
        operator_cidr=operator_cidr,
        zone=env.get("GCP_ZONE", "").strip() or None,
        policy_labels=parse_policy_labels(env.get("GCP_POLICY_LABELS", "")),
        lease_date_label=env.get("GCP_LEASE_DATE_LABEL", "").strip() or None,
        warehouse_id=env.get("DATABRICKS_WAREHOUSE_ID", "").strip(),
        app_name=app_name or lifecycle.DEFAULT_APP_NAME,
        app_name_explicit=bool(app_name),
        name_prefix=prefix,
        nat_address_count=int(count),
    )


def inputs_from_manifest(manifest: DemoManifest, generation: Generation) -> GcpInputs:
    """The settings a sealed installation was built with, for a command that acts on it.

    `./antidemo gcp-cleanup` removes exactly the installation in the generation, so it takes the
    project and profile that installation sealed, never ones exported since. The launcher carries
    only credentials from `.env.bootstrap`, and installation settings are the manifest's (the AWS
    edition's rule).
    """

    gcp = _gcp(manifest)
    variables = (json.loads(generation.tfvars.read_text(encoding="utf-8"))
                 if generation.tfvars.exists() else {})
    record = _app_record(generation, None)
    return GcpInputs(
        databricks_profile=manifest.databricks.profile,
        project_id=gcp.project_id,
        owner=manifest.owner,
        operator_cidr=gcp.operator_cidr,
        zone=gcp.zone,
        policy_labels=dict(gcp.policy_labels),
        lease_date_label=gcp.lease_date_label or variables.get("lease_date_label"),
        warehouse_id=str(getattr(manifest.round4, "warehouse_id", "") or ""),
        app_name=str(record.get("name") or lifecycle.DEFAULT_APP_NAME),
        name_prefix=variables.get("name_prefix", INFRA_NAME_PREFIX),
        nat_address_count=variables.get("nat_address_count", INFRA_NAT_ADDRESS_COUNT),
        operator_account=gcp.principal,
    )


# --- The Google side's identity and client --------------------------------------------------------


def gcp_client(inputs: GcpInputs, *, before_write: Callable[[], None] | None = None) -> GcpClient:
    """The operator's Google client: `gcloud auth login`, no service account key.

    It waits a throttle out for minutes, a WAIT line for each pause (`THROTTLE_WAIT_SECONDS`),
    where a call's own retries give up after about 15 s: a throttle that outlasts those would stop
    an install half built. The deployed App's clients never wait so long (`gcp_runtime`).
    """

    return GcpClient(inputs.project_id,
                     token_source=gcloud_token_source(account=inputs.operator_account or None),
                     throttle_waits=THROTTLE_WAIT_SECONDS,
                     before_write=before_write,
                     report=lambda line: print(line, flush=True))


def operator_principal(
    run: Callable[..., subprocess.CompletedProcess[str]] = subprocess.run,
) -> str:
    """The signed-in operator's Google account, sealed so a later run as anyone else stops."""

    result = run(["gcloud", "config", "get-value", "account"], capture_output=True, text=True,
                 timeout=60, check=False)
    account = (result.stdout or "").strip()
    if result.returncode != 0 or not re.fullmatch(r"[^@\s]+@[^@\s]+\.[^@\s]+", account):
        raise GcpSetupError("gcloud has no signed-in account: run 'gcloud auth login' as the "
                            "operator who installs, then try again")
    return account


# --- The first provision's identity ---------------------------------------------------------------


@dataclass(frozen=True)
class ProvisionRecord:
    """What a first provision decided before Terraform ran, so a run that stopped before the
    apply finished resumes with the same names, region, lease and egress seal (the Azure
    installer keeps the same facts in its Terraform variables)."""

    run_id: str
    installation_id: str
    expires_at: datetime
    region: str
    zone: str
    principal: str
    databricks_user: str
    databricks_egress_cidrs: tuple[str, ...]
    databricks_egress_published_at: int
    automated_backup_start_hour_utc: int
    # These preflight inputs were absent in older records. Check the manifest and tfvars too.
    databricks_profile: str = ""
    project_id: str = ""
    warehouse_id: str = ""

    def write(self, path: Path) -> None:
        values = asdict(self)
        values["expires_at"] = _rfc3339(self.expires_at)
        values["databricks_egress_cidrs"] = list(self.databricks_egress_cidrs)
        _private(path, json.dumps(values, indent=2) + "\n")

    @classmethod
    def read(cls, path: Path) -> ProvisionRecord:
        values = json.loads(path.read_text(encoding="utf-8"))
        values["expires_at"] = datetime.fromisoformat(
            str(values["expires_at"]).replace("Z", "+00:00"))
        values["databricks_egress_cidrs"] = tuple(values["databricks_egress_cidrs"])
        return cls(**values)


def _rfc3339(moment: datetime) -> str:
    return moment.astimezone(UTC).strftime("%Y-%m-%dT%H:%M:%SZ")


def _epoch_seconds(moment: datetime) -> str:
    """The lease as infra/gcp's `expires_at` takes it (design decision 13)."""

    return str(int(moment.astimezone(UTC).timestamp()))


def new_provision_record(
    inputs: GcpInputs,
    *,
    databricks_user: str,
    principal: str,
    region: str,
    egress: tuple[tuple[str, ...], int],
    run_id: str | None = None,
    installation_id: str | None = None,
    expires_at: datetime | None = None,
    now: datetime | None = None,
) -> ProvisionRecord:
    # Whole seconds: the record is written as RFC 3339 and the lease as epoch seconds.
    created_at = (now or datetime.now(UTC)).astimezone(UTC).replace(microsecond=0)
    cidrs, published_at = egress
    return ProvisionRecord(
        run_id=run_id or new_run_id(created_at),
        installation_id=installation_id or str(uuid4()),
        expires_at=expires_at or created_at + timedelta(hours=inputs.ttl_hours),
        region=region,
        zone=inputs.zone or default_zone(region),
        principal=principal,
        databricks_user=databricks_user,
        databricks_egress_cidrs=tuple(cidrs),
        databricks_egress_published_at=published_at,
        automated_backup_start_hour_utc=backup_start_hour(created_at),
        databricks_profile=inputs.databricks_profile,
        project_id=inputs.project_id,
        warehouse_id=inputs.warehouse_id,
    )


# --- Terraform -----------------------------------------------------------------------------------


def _require_terraform_version() -> None:
    """Direct gcp-setup and resumed provisions can bypass bootstrap and the cloud preflights."""

    requirement = "the GCP edition requires Terraform >= 1.12"
    try:
        result = subprocess.run(["terraform", "version", "-json"], capture_output=True,
                                text=True, timeout=30, check=False)
        data = json.loads(result.stdout or "") if result.returncode == 0 else None
    except (OSError, subprocess.SubprocessError, ValueError) as error:
        raise GcpSetupError(f"{requirement}; could not read its version") from error
    version = data.get("terraform_version") if isinstance(data, dict) else None
    release = r"([0-9]+)\.([0-9]+)(?:\.[0-9]+)?(?:\+[0-9A-Za-z.-]+)?"
    if not isinstance(version, str) or not (match := re.fullmatch(release, version)):
        raise GcpSetupError(f"{requirement}; could not verify a release version")
    if (int(match[1]), int(match[2])) < (1, 12):
        raise GcpSetupError(f"{requirement} (found {version})")


def terraform_vars(
    record: ProvisionRecord,
    inputs: GcpInputs,
    *,
    storage_credential_service_account: str,
    service_credential_service_account: str,
) -> dict[str, Any]:
    """Freeze naming inputs before apply so a changed shell can't move backup ownership.
    Never include the password: that is `TF_VAR_alloydb_password`, write-only."""

    values: dict[str, Any] = {
        "project": inputs.project_id,
        "region": record.region,
        "zone": record.zone,
        "run_id": record.run_id,
        "installation_id": record.installation_id,
        "name_prefix": inputs.name_prefix,
        "nat_address_count": inputs.nat_address_count,
        "owner": inputs.owner or record.databricks_user,
        "expires_at": _epoch_seconds(record.expires_at),
        "operator_cidr": inputs.operator_cidr,
        "databricks_egress_cidrs": list(record.databricks_egress_cidrs),
        "rounds": list(ROUND_KEYS),
        "round5_runner_count": 0,
        "automated_backup_start_hour_utc": record.automated_backup_start_hour_utc,
        "storage_credential_service_account": storage_credential_service_account,
        "service_credential_service_account": service_credential_service_account,
        "manage_iam_bindings": True,
    }
    if inputs.policy_labels:
        values["policy_labels"] = dict(inputs.policy_labels)
    if inputs.lease_date_label:
        values["lease_date_label"] = inputs.lease_date_label
    return values


def infra_digest(root: Path = TERRAFORM_ROOT) -> str:
    """A digest of `infra/gcp`'s own files (every `*.tf`, by name and content), so a change to the
    root itself (an IAM role, a flag) is applied on the next run even when no variable moved."""

    digest = hashlib.sha256()
    for path in sorted(root.glob("*.tf")):
        digest.update(path.name.encode("utf-8"))
        digest.update(b"\0")
        digest.update(path.read_bytes())
        digest.update(b"\0")
    return digest.hexdigest()


def apply_inputs_digest(generation: Generation, root: Path = TERRAFORM_ROOT) -> str:
    """A digest of what an apply of `infra/gcp` is given: its files (`infra_digest`) and the
    generation's variables file, byte for byte. The password is not in it: it is the write-only
    `TF_VAR_alloydb_password`, made once and kept. The lanes' variables are merged into the file
    before their apply runs, so a run that stopped inside that apply leaves them merged, and only
    this digest, recorded once an apply has finished, says that apply is still owed."""

    digest = hashlib.sha256(infra_digest(root).encode("utf-8"))
    digest.update(b"\0")
    if generation.tfvars.exists():
        digest.update(generation.tfvars.read_bytes())
    return digest.hexdigest()


def infra_applied(generation: Generation, root: Path = TERRAFORM_ROOT) -> bool:
    """True when the generation records a finished apply of exactly these `infra/gcp` files and
    these variables."""

    path = generation.infra_digest
    return (path.exists()
            and path.read_text(encoding="utf-8").strip() == apply_inputs_digest(generation, root))


def record_infra_applied(generation: Generation, root: Path = TERRAFORM_ROOT) -> None:
    """Record what the apply that just finished was given; called only after it finished."""

    _private(generation.infra_digest, apply_inputs_digest(generation, root) + "\n")


def merge_terraform_vars(path: Path, wanted: Mapping[str, Any]) -> bool:
    """Merge `wanted` into the generation's tfvars. True when a value changed, so the caller
    applies; False when every wanted value is already there. Whether an apply of them finished is
    `infra_applied`'s to say: a run that stopped inside that apply left them merged. The file is
    rewritten only on a change, readable by this user alone, as it was written."""

    variables = json.loads(path.read_text(encoding="utf-8")) if path.exists() else {}
    if all(variables.get(name) == value for name, value in wanted.items()):
        return False
    variables.update(wanted)
    _private(path, json.dumps(variables, indent=2) + "\n")
    return True


def only_retryable(log: str) -> bool:
    """True when the run printed errors and every one names a refusal a second run gets past."""

    errors = re.split(r"(?m)^[│ ]*Error: ", log)[1:]
    return bool(errors) and all(TERRAFORM_RETRYABLE.search(error) for error in errors)


class Terraform:
    """`infra/gcp`, with its state and variables in the generation directory."""

    def __init__(
        self,
        generation: Generation,
        inputs: GcpInputs,
        *,
        run: Callable[..., subprocess.CompletedProcess[str]] = subprocess.run,
        sleep: Callable[[float], None] = time.sleep,
        echo: Callable[[str], None] = lambda line: print(line, flush=True),
    ) -> None:
        self._generation = generation
        self._inputs = inputs
        self._run = run
        self._sleep = sleep
        self._echo = echo

    def _environment(self) -> dict[str, str]:
        password = self._generation.admin_password.read_text(encoding="utf-8").strip()
        # These inputs belong to the generation, including when a legacy install is
        # resumed from a different shell. Never allow ambient plan/apply flags.
        env = {k: v for k, v in os.environ.items() if not k.startswith("TF_CLI_ARGS")
               and k not in ("TF_VAR_name_prefix", "TF_VAR_nat_address_count")}
        return {**env, "TF_WORKSPACE": "default", "TF_VAR_alloydb_password": password,
                "TF_IN_AUTOMATION": "1",
                "GOOGLE_CLOUD_PROJECT": self._inputs.project_id}

    def _terraform(self, *args: str, timeout: float) -> subprocess.CompletedProcess[str]:
        return self._run(["terraform", *args], cwd=TERRAFORM_ROOT, env=self._environment(),
                         capture_output=True, text=True, timeout=timeout, check=False)

    def init(self) -> None:
        result = self._terraform("init", "-input=false", "-no-color", "-reconfigure",
                                 f"-backend-config=path={self._generation.state}", timeout=600)
        if result.returncode != 0:
            raise GcpSetupError(f"terraform init failed: {_tail(result)}")

    def apply(self, *, check: Callable[[], None] | None = None) -> None:
        """Apply, asked again only when every error is a refusal a second run gets past.

        Planned first: state that already matches its configuration is left alone, so a resumed
        run changes nothing it doesn't have to.
        """

        self.init()
        for attempt in range(1, TERRAFORM_ATTEMPTS + 1):
            # Never auto-approve a *second* plan. Partial applies require a new,
            # independently checked plan. TemporaryDirectory is private to the user.
            with tempfile.TemporaryDirectory(prefix="anti-demo-plan-") as directory:
                saved = str(Path(directory) / "setup.tfplan")
                plan = self._terraform("plan", "-input=false", "-no-color", "-detailed-exitcode",
                                       f"-out={saved}", f"-var-file={self._generation.tfvars}",
                                       timeout=1800)
                if plan.returncode == 0:
                    self._echo("OK    infra/gcp matches its state: nothing to apply")
                    return
                if plan.returncode != 2:
                    raise GcpSetupError(f"terraform plan failed: {_tail(plan)}")
                shown = self._terraform("show", "-json", saved, timeout=600)
                self._require_safe_plan(shown)
                if check:
                    check()
                self._echo(f"APPLY infra/gcp (attempt {attempt} of {TERRAFORM_ATTEMPTS})")
                result = self._terraform("apply", "-input=false", "-no-color", saved,
                                         timeout=5400)
            log = f"{result.stdout}\n{result.stderr}"
            if result.returncode == 0:
                return
            if attempt == TERRAFORM_ATTEMPTS or not only_retryable(log):
                raise GcpSetupError(f"terraform apply failed: {_tail(result)}" + _remedy(log))
            self._echo(f"WAIT  Google refused part of the apply for the moment; applying again in "
                       f"{TERRAFORM_RETRY_SECONDS:.0f}s, for only what the last run missed")
            self._sleep(TERRAFORM_RETRY_SECONDS)

    @staticmethod
    def _require_safe_plan(shown: subprocess.CompletedProcess[str]) -> None:
        """Changing the runner or the deployment must never silently replace a database."""

        try:
            plan = json.loads(shown.stdout)
            if (shown.returncode or not isinstance(plan, dict) or plan.get("errored") is not False
                    or plan.get("applyable") is not True or plan.get("complete") is not True
                    or plan.get("deferred_changes")
                    or not isinstance(plan.get("resource_changes"), list)):
                raise ValueError
            for change in plan["resource_changes"]:
                if change["change"]["actions"] not in (
                        ["no-op"], ["create"], ["read"], ["update"]):
                    raise GcpSetupError("GCP setup refused a plan containing deletion, replacement "
                                        "or an unsupported action. Check the original installation "
                                        "inputs and state; nothing was applied.")
        except (ValueError, TypeError, KeyError) as exc:
            raise GcpSetupError("Cannot verify the saved Terraform plan; not applying") from exc

    def state_addresses(self) -> frozenset[str]:
        """Every resource address in Terraform's state; none before the first apply."""

        if not self._generation.state.exists():
            return frozenset()
        result = self._terraform("state", "list", "-no-color", timeout=300)
        if result.returncode != 0:
            raise GcpSetupError(f"terraform state list failed: {_tail(result)}")
        return frozenset(line.strip() for line in result.stdout.splitlines() if line.strip())

    def outputs(self) -> dict[str, Any]:
        result = self._terraform("output", "-json", "-no-color", timeout=300)
        if result.returncode != 0:
            raise GcpSetupError(f"terraform output failed: {_tail(result)}")
        return json.loads(result.stdout or "{}")


def _tail(result: subprocess.CompletedProcess[str], lines: int = 12) -> str:
    text = f"{result.stdout or ''}\n{result.stderr or ''}".strip().splitlines()
    return "\n".join(text[-lines:])


def _remedy(log: str) -> str:
    """What to do about the refusals no read predicts: a zone out of a machine type, a quota."""

    remedies = []
    if re.search(r"ZONE_RESOURCE_POOL_EXHAUSTED|does not have enough resources", log):
        remedies.append("\nThe zone is out of this machine type right now. GCP_ZONE chooses the "
                        "zone only before an installation's first run: after that the zone is "
                        "sealed, and setting GCP_ZONE changes nothing. Run the same command again "
                        "later (capacity in a zone comes and goes), or remove the installation "
                        "(./antidemo gcp-cleanup --yes) and install again with GCP_ZONE set to "
                        "another zone of the region.")
    if re.search(r"QUOTA_EXCEEDED|Quota .* exceeded|quota", log, re.IGNORECASE):
        remedies.append("\nA quota in this project is full. The error names it; request more in "
                        "the console's Quotas page, or pick another region.")
    return "".join(remedies)


# --- Sealing from Terraform's outputs -----------------------------------------------------------


def _output(outputs: Mapping[str, Any], name: str) -> Any:
    value = (outputs.get(name) or {}).get("value")
    if value is None:
        raise GcpSetupError(f"infra/gcp has no {name} output")
    return value


def password_secret_id(outputs: Mapping[str, Any]) -> str:
    """The Secret Manager secret that holds every cluster's `postgres` password, from `infra/gcp`'s
    `secrets` output (`<installation>-alloydb-password`). This is what the App's Round 2 and 3
    adapters, the Spark batches and the runners read."""

    secrets_output = _output(outputs, "secrets")
    secret = (secrets_output.get("alloydb_password") or {}) if isinstance(
        secrets_output, Mapping) else {}
    secret_id = str(secret.get("secret_id") or "")
    if not secret_id:
        raise GcpSetupError("infra/gcp's secrets output names no alloydb_password secret")
    return secret_id


def seal_clusters(
    outputs: Mapping[str, Any], *, rounds: tuple[str, ...] = ROUND_KEYS
) -> dict[str, AlloyDbEnvironmentSeal]:
    """Each round's cluster and primary, from `infra/gcp`'s `alloydb_clusters` output."""

    clusters = _output(outputs, "alloydb_clusters")
    if not isinstance(clusters, dict) or set(clusters) != set(rounds):
        raise GcpSetupError(f"infra/gcp output clusters for {sorted(clusters or {})}, expected "
                            f"{list(rounds)}")
    secret_id = password_secret_id(outputs)
    return {
        key: AlloyDbEnvironmentSeal(
            cluster=str(item["cluster_id"]), instance=str(item["instance_id"]),
            resource_name=str(item["cluster"]), private_ip=str(item["private_ip"]),
            public_ip=str(item["public_ip"]) if item.get("public_ip") else None,
            port=int(item.get("port") or 5432), admin_login=str(item["admin_login"]),
            cpu_count=int(item.get("cpu_count") or 2), availability_type="ZONAL",
            password_secret=secret_id,
        )
        for key, item in sorted(clusters.items())
    }


def new_manifest(
    record: ProvisionRecord, inputs: GcpInputs, outputs: Mapping[str, Any]
) -> DemoManifest:
    """The first manifest, written once Terraform has stood the installation: its identity, the
    Google resources sealed from the outputs, and no round sealed yet."""

    if _output(outputs, "project") != inputs.project_id:
        raise GcpSetupError("GCP_PROJECT differs from the project Terraform provisioned")
    compact = record.installation_id.replace("-", "")
    round1 = f"anti-demo-{compact}-r1"
    coordination = f"anti-demo-{compact}-coord"
    accounts = _output(outputs, "service_accounts")
    # When the provision began: the lease is the record's, so the start is the lease less the TTL.
    created_at = record.expires_at - timedelta(hours=inputs.ttl_hours)
    return DemoManifest(
        manifest_version=9,
        cloud="gcp",
        installation_id=record.installation_id,
        run_id=record.run_id,
        owner=inputs.owner or record.databricks_user,
        created_at=created_at,
        expires_at=record.expires_at,
        status="provisioning",
        gcp=GcpManifest(
            project_id=str(_output(outputs, "project")),
            region=str(_output(outputs, "region")),
            zone=str(_output(outputs, "zone")),
            principal=record.principal,
            operator_cidr=inputs.operator_cidr,
            databricks_egress_cidrs=record.databricks_egress_cidrs,
            databricks_egress_published_at=record.databricks_egress_published_at,
            private_services_range=str(_output(outputs, "psa_range")["cidr"]),
            network=str(_output(outputs, "network")["name"]),
            subnet=str(_output(outputs, "subnet")["name"]),
            nat_address=str(_output(outputs, "nat_address")),
            bucket=str(_output(outputs, "bucket")["name"]),
            storage_credential_service_account=str(accounts["storage_credential"]["email"]),
            app_service_account=str(accounts["app"]["email"]),
            runner_service_account=str(accounts["runner"]["email"]),
            spark_service_account=str(accounts["spark"]["email"]),
            policy_labels=dict(inputs.policy_labels),
            lease_date_label=inputs.lease_date_label,
            clusters=seal_clusters(outputs),
        ),
        databricks=DatabricksManifest(
            profile=inputs.databricks_profile,
            project_id=round1,
            endpoint_name=f"projects/{round1}/branches/production/endpoints/primary",
            coordination_endpoint_name=(
                f"projects/{coordination}/branches/production/endpoints/primary"
            ),
            user=record.databricks_user,
        ),
        schema_sha256=lifecycle._schema_sha256(),
    )


def seal_lakebase(manifest: DemoManifest) -> None:
    """Lakebase's seven projects, sealed as on AWS, with no AWS database beside any of them; then
    Round 5's endpoint fixed at its ceiling while awake (`gcp_round5_setup.fix_lakebase_size`).

    The step all three editions share sets every endpoint to Lakebase's own range and takes no
    per-round floor, so Round 5's endpoint is set once more here, its floor at its ceiling, and the
    AWS and Azure installers send what they always sent.
    """

    from . import gcp_round5_setup

    rounds, coordination = lifecycle._ensure_v7_lakebase_projects(manifest)
    manifest.round_environments = {
        round_id: RoundEnvironmentSeal(lakebase=rounds[round_id]) for round_id in RoundId
    }
    manifest.coordination_environment = coordination
    manifest.databricks.coordination_endpoint_name = coordination.endpoint_name
    DemoManifest.model_validate(manifest.model_dump())
    gcp_round5_setup.fix_lakebase_size(manifest)
    print(f"SIZE  {gcp_round5_setup.LAKEBASE_SIZE_LINE}", flush=True)


# --- The seeds -----------------------------------------------------------------------------------


def alloydb_material(
    manifest: DemoManifest, key: str, password: str, *, database: str
) -> ConnectionMaterial:
    """Use the same TLS and SCRAM requirements as the direct runtime connections."""

    seal = _gcp(manifest).clusters[key]
    if not seal.public_ip:
        raise GcpSetupError(f"the {key} cluster has no public address to seed over")
    return ConnectionMaterial(
        host=seal.public_ip, port=seal.port, database=database,
        user=seal.admin_login, password=password, require_auth="scram-sha-256",
    )


async def _ensure_alloydb_database(manifest: DemoManifest, key: str, password: str) -> None:
    """The installation's database on one cluster. AlloyDB creates only `postgres`."""

    database = manifest.databricks.database
    connection = await lifecycle._connect(
        alloydb_material(manifest, key, password, database="postgres"), autocommit=True)
    async with connection:
        async with connection.cursor() as cursor:
            await cursor.execute("SELECT 1 FROM pg_database WHERE datname = %s", (database,))
            if await cursor.fetchone() is None:
                from psycopg import sql

                await cursor.execute(sql.SQL("CREATE DATABASE {}").format(sql.Identifier(database)))


async def seed(manifest: DemoManifest, password: str) -> None:
    """The identical base schema on every Lakebase round and AlloyDB cluster that races on it."""

    apply_manifest_environment(manifest)
    await asyncio.gather(*(_ensure_alloydb_database(manifest, key, password)
                           for key in SEEDED_ALLOYDB_ROUNDS))
    providers = [lifecycle._round_lakebase_provider(manifest, number)
                 for number in SEEDED_LAKEBASE_ROUNDS]
    await asyncio.gather(*(
        lifecycle._ensure_lakebase_database(manifest.databricks.database, provider)
        for provider in providers))
    lakebase = await asyncio.gather(*(provider.connection_material() for provider in providers))
    alloydb = [alloydb_material(manifest, key, password, database=manifest.databricks.database)
               for key in SEEDED_ALLOYDB_ROUNDS]
    versions = await asyncio.gather(*(lifecycle._apply_schema(material)
                                      for material in (*lakebase, *alloydb)))
    print(f"OK    base schema on Lakebase rounds {list(SEEDED_LAKEBASE_ROUNDS)} and AlloyDB "
          f"clusters {list(SEEDED_ALLOYDB_ROUNDS)} (server_version_num {sorted(set(versions))})",
          flush=True)


# --- Unity Catalog, the App, and the rounds' Lakebase halves -------------------------------------


def uc_names(run_id: str) -> dict[str, str]:
    """The Unity Catalog objects an installation makes, each named for its run."""

    token = run_id.replace("-", "_")
    names = {"catalog": f"anti_demo_{token}", "storage_credential": f"anti_demo_{token}_uc",
             "app_service_credential": f"anti_demo_{token}_app"}
    names.update({key: f"anti_demo_{token}_{key}" for key in EXTERNAL_LOCATION_PREFIXES})
    return names


def gs(bucket: str, prefix: str, path: str = "") -> str:
    """A `gs://` URL of a prefix in the bucket, with the trailing slash Unity Catalog expects."""

    folder = prefix.strip("/")
    tail = f"{folder}/{path.strip('/')}" if path else folder
    return f"gs://{bucket}/{tail}/"


def _absent(error: BaseException) -> bool:
    """Only an unambiguous SDK NotFound. A denial can say 'does not exist', and a 404
    can deliberately conceal a resource the user cannot see."""

    from databricks.sdk.errors import NotFound

    if not isinstance(error, NotFound):
        return False
    code = str(error.error_code or "").upper()
    if code and not code.endswith(("NOT_FOUND", "DOES_NOT_EXIST")):
        return False
    text = " ".join(str(error).casefold().split())
    return not (re.search(r"\bor\b(?! is deleted\b)", text) or any(word in text for word in (
        "permission", "denied", "access", "privilege", "forbidden", "unauthoriz", "not authoriz",
        "unauthenticated", "not allowed", "profile ", "default auth", "no api found")))


def _get_or_none(read: Callable[[], Any]) -> Any:
    try:
        resource = read()
    except Exception as error:
        if _absent(error):
            return None
        raise
    if resource is None:
        raise GcpSetupError("Databricks returned an empty lookup; cannot verify absence")
    return resource


def _validated(create: Callable[[], Any], what: str, *, sleep: Callable[[float], None] = time.sleep,
               clock: Callable[[], float] = time.monotonic) -> Any:
    """Create, retrying while Unity Catalog can't yet use the credential's new bucket roles."""

    deadline = clock() + UC_VALIDATION_BOUND_SECONDS
    while True:
        try:
            return create()
        except Exception as error:
            text = str(error).lower()
            denied = any(marker in text for marker in ("permission", "authoriz", "403",
                                                      "forbidden", "not authorized"))
            if not denied or clock() + UC_VALIDATION_RETRY_SECONDS >= deadline:
                raise GcpSetupError(f"Unity Catalog refused {what}: {error}") from error
            print(f"WAIT  {what}: the storage credential's roles are still reaching the bucket; "
                  f"again in {UC_VALIDATION_RETRY_SECONDS:.0f}s", flush=True)
            sleep(UC_VALIDATION_RETRY_SECONDS)


def _generated_account(info: Any, what: str) -> str:
    account = getattr(info, "databricks_gcp_service_account", None)
    email = str(getattr(account, "email", "") or "") if account is not None else ""
    if not email and isinstance(info, Mapping):
        email = str(((info.get("databricks_gcp_service_account") or {}).get("email")) or "")
    if not email:
        raise GcpSetupError(f"{what} came back with no Databricks-generated service account")
    return email


def ensure_unity_credentials(run_id: str, workspace: Any) -> tuple[str, str]:
    """The two Unity Catalog credentials, made before Terraform runs (design 7.2's one ordering
    rule): the storage credential's and the service credential's generated service accounts are
    Terraform inputs, so their roles land in the same apply.

    Returns their emails: (storage credential's, service credential's). Idempotent: an existing
    credential of the run's name is read, never remade.
    """

    from databricks.sdk.service.catalog import (
        CredentialPurpose,
        DatabricksGcpServiceAccount,
        DatabricksGcpServiceAccountRequest,
    )

    names = uc_names(run_id)
    comment = f"Lakebase Anti-Demo {run_id}"
    storage = _get_or_none(lambda: workspace.storage_credentials.get(names["storage_credential"]))
    if storage is None:
        print(f"CREATE storage credential {names['storage_credential']}", flush=True)
        storage = workspace.storage_credentials.create(
            names["storage_credential"], comment=comment,
            databricks_gcp_service_account=DatabricksGcpServiceAccountRequest(),
            skip_validation=True)
    service = _get_or_none(
        lambda: workspace.credentials.get_credential(names["app_service_credential"]))
    if service is None:
        print(f"CREATE the App's service credential {names['app_service_credential']}", flush=True)
        service = workspace.credentials.create_credential(
            name=names["app_service_credential"], purpose=CredentialPurpose.SERVICE,
            comment=comment, databricks_gcp_service_account=DatabricksGcpServiceAccount())
    return (_generated_account(storage, f"storage credential {names['storage_credential']}"),
            _generated_account(service, f"service credential {names['app_service_credential']}"))


def ensure_unity_catalog(
    manifest: DemoManifest, outputs: Mapping[str, Any], workspace: Any
) -> None:
    """The installation's own external locations and catalog, all on its own bucket, sealed with
    the two credentials `ensure_unity_credentials` made before the apply."""

    gcp = _gcp(manifest)
    names = uc_names(manifest.run_id)
    prefixes = _output(outputs, "bucket_prefixes")
    comment = f"Lakebase Anti-Demo {manifest.run_id}"
    missing = [key for key in EXTERNAL_LOCATION_PREFIXES if key not in prefixes]
    if missing:
        raise GcpSetupError(f"infra/gcp's bucket_prefixes output names no {', '.join(missing)}")
    locations: dict[str, str] = {}
    for key in EXTERNAL_LOCATION_PREFIXES:
        name = names[key]
        locations[key] = name
        if _get_or_none(lambda name=name: workspace.external_locations.get(name)) is None:
            url = gs(gcp.bucket, str(prefixes[key]))
            print(f"CREATE external location {name} on {url}", flush=True)
            _validated(lambda name=name, url=url: workspace.external_locations.create(
                name, url, names["storage_credential"], comment=comment),
                f"external location {name}")
    if _get_or_none(lambda: workspace.catalogs.get(names["catalog"])) is None:
        root = gs(gcp.bucket, str(prefixes["uc_managed"]), "catalog")
        print(f"CREATE catalog {names['catalog']} on {root}", flush=True)
        workspace.catalogs.create(names["catalog"], comment=comment, storage_root=root)
    manifest.gcp = gcp.model_copy(update={"unity_catalog": GcpUnityCatalogSeal(
        storage_credential=names["storage_credential"], external_locations=locations,
        catalog=names["catalog"], app_service_credential=names["app_service_credential"])})


#: Older Apps have just this description. It is not proof of which installation made them.
APP_DESCRIPTION = "Lakebase: The Anti-Demo (GCP edition)"


def _app_description(manifest: DemoManifest) -> str:
    # Send the identity *with* create. Setting it afterwards would also mark the winner of a
    # concurrent create, or lose the only proof when the CLI times out waiting for compute.
    return f"{APP_DESCRIPTION} [installation={manifest.installation_id}; run={manifest.run_id}]"


def app_made_by_installation(live: Mapping[str, Any], manifest: DemoManifest) -> bool:
    """Proof for an unconfirmed create, shared with uninstall. Two installations by the same
    user can race for the same name within seconds. Never infer ownership from time alone."""

    try:
        created = datetime.fromisoformat(str(live.get("create_time") or ""))
    except ValueError:
        return False
    if created.tzinfo is None:
        created = created.replace(tzinfo=UTC)
    user = manifest.databricks.user.strip().casefold()
    return (
        bool(user)
        and bool(manifest.installation_id and manifest.run_id and live.get("name"))
        and str(live.get("creator") or "").strip().casefold() == user
        and live.get("description") == _app_description(manifest)
        and created >= manifest.created_at - timedelta(minutes=1)
    )


def _app_record(generation: Generation, requested: str | None) -> dict[str, Any]:
    """Never replace an unreadable ownership record with a new creation intent."""

    if not generation.app_record.exists():
        return {}
    record = lifecycle._read_json_object(generation.app_record) or {}
    name, client = record.get("name"), record.get("client_id")
    # Setup and removal must agree on which records prove a completed create
    # and which still need confirmation from the workspace.
    pending = (record.get("creation_pending") is True and "client_id" not in record
               and record.get("created", False) is False)
    confirmed = (record.get("created") is True and record.get("creation_pending", False) is False
                 and isinstance(client, str) and re.fullmatch(r"\S+", client))
    if (not isinstance(name, str) or not re.fullmatch(r"[a-z0-9][a-z0-9-]*", name)
            or not (pending or confirmed)):
        raise GcpSetupError("app.json has no unambiguous App ownership record; restore it first")
    if requested is not None and requested != name:
        raise GcpSetupError("DATABRICKS_APP_NAME disagrees with app.json; resume with "
                            f"{name} or omit the setting")
    return record


def _app_not_found(result: subprocess.CompletedProcess[str], name: str) -> bool:
    """Match the Apps API's absence, not e.g. a CLI profile or workspace 'not found'."""

    detail = f"{result.stderr or ''}\n{result.stdout or ''}".strip()
    detail = re.sub(r"^Error:\s*", "", detail, flags=re.IGNORECASE)
    if detail in {"RESOURCE_DOES_NOT_EXIST", "NOT_FOUND"}:
        return True
    return bool(re.fullmatch(
        r"(?:(?:RESOURCE_DOES_NOT_EXIST|NOT_FOUND):\s*)?"
        rf"(?:App(?: with name)?(?: ['\"`]?{re.escape(name)}['\"`]?)? )?"
        r"(?:does not exist(?: or is deleted)?|doesn't exist|not found)\.?",
        detail, re.IGNORECASE))


def ensure_app(generation: Generation, profile: str, app_name: str, manifest: DemoManifest, *,
               run: Callable[..., subprocess.CompletedProcess[str]] = subprocess.run) -> str:
    """The Databricks App, made by this installation, and its service principal's client ID.

    An App of that name that this installation didn't make is refused, never adopted: its
    principal would be handed every grant below. One whose create didn't confirm is adopted only
    if `app_made_by_installation` proves it this installation's.
    """

    record_path = generation.app_record
    record = _app_record(generation, app_name)
    expected = {seal.app_service_principal_client_id
                for seal in (manifest.round4, manifest.round6) if seal is not None}
    if record.get("client_id"):
        expected.add(record["client_id"])
    if len(expected) > 1:
        raise GcpSetupError("app.json and the round seals disagree on the App client ID")

    def checked_app(result: subprocess.CompletedProcess[str]) -> dict[str, Any]:
        try:
            app = json.loads(result.stdout or "")
        except ValueError as error:
            raise GcpSetupError(f"could not read the Databricks App {app_name}") from error
        if (not isinstance(app, dict) or "error_code" in app
                or app.get("name", app_name) != app_name):
            raise GcpSetupError(f"the Apps API did not return the requested App {app_name}")
        client_id = app.get("service_principal_client_id")
        if not isinstance(client_id, str) or not re.fullmatch(r"\S+", client_id):
            raise GcpSetupError(f"Databricks App {app_name} returned no service principal")
        if expected and client_id not in expected:
            raise GcpSetupError(f"Databricks App {app_name} has a different client ID from the "
                                "one this installation recorded")
        return app

    def live_app() -> dict[str, Any] | None:
        found = run(["databricks", "apps", "get", app_name, "-p", profile, "-o", "json"],
                    capture_output=True, text=True, timeout=120, check=False)
        if found.returncode == 0:
            return checked_app(found)
        if _app_not_found(found, app_name):
            return None
        detail = lifecycle._redact_databricks_secrets(_tail(found, 3))
        raise GcpSetupError(f"could not read the Databricks App {app_name}: {detail}")

    def confirm(app: Mapping[str, Any]) -> str:
        if not app_made_by_installation(app, manifest):
            raise GcpSetupError(f"cannot verify the pending create of Databricks App {app_name}; "
                                "this installation didn't make it or its ownership marker is "
                                "missing. Verify the original app.json before retrying.")
        client_id = app["service_principal_client_id"]
        _private(record_path, json.dumps({"name": app_name, "created": True,
                                          "client_id": client_id}) + "\n")
        return client_id

    existing = live_app()
    if existing is not None:
        # A confirmed client ID outlives edits to the description and predates the marker.
        if record.get("client_id"):
            return existing["service_principal_client_id"]
        if record.get("creation_pending"):
            return confirm(existing)
        remedy = ("verify the installation's app.json before retrying" if record or expected
                  else "set DATABRICKS_APP_NAME to another")
        raise GcpSetupError(f"a Databricks App named {app_name} already exists and this "
                            f"installation didn't make it: {remedy}")
    if expected:
        raise GcpSetupError(f"the recorded Databricks App {app_name} is missing; a replacement "
                            "would have a different client ID")
    if not manifest.installation_id or not manifest.run_id or not manifest.databricks.user.strip():
        raise GcpSetupError("cannot create a Databricks App without the installation identity")
    if not record:
        _private(record_path, json.dumps({"name": app_name, "creation_pending": True}) + "\n")
    print(f"CREATE Databricks App {app_name} (its compute starts now)", flush=True)
    created = run(["databricks", "apps", "create", app_name, "--description",
                   _app_description(manifest), "-p", profile, "-o", "json"],
                  capture_output=True, text=True, timeout=1800, check=False)
    if created.returncode == 0:
        made = checked_app(created)
        if all(made.get(key) for key in ("name", "description", "creator", "create_time")):
            return confirm(made)
        # A partial create response can identify the principal without echoing the description.
        # Read the marker back, but never accept a different principal from that second read.
        expected.add(made["service_principal_client_id"])
    made = live_app()
    if made is None:
        detail = ("missing after create" if created.returncode == 0
                  else lifecycle._redact_databricks_secrets(_tail(created, 8)))
        raise GcpSetupError(f"could not create the Databricks App {app_name}: {detail}")
    return confirm(made)


#: Round 4's Delta source as the Spark lane's open-source reader (delta-spark 3.3.2 on Serverless
#: for Apache Spark 2.2) can read it, in the Azure edition's words (`azure_runtime`): classic
#: checkpoints, because a v2 checkpoint policy brings `v2Checkpoint`; and no optimized writes or
#: auto-compaction, so nothing but a bout commits to it between Prepare and the bell.
ROUND4_SOURCE_PROPERTIES = (
    "'delta.enableChangeDataFeed' = 'true', 'delta.checkpointPolicy' = 'classic', "
    "'delta.autoOptimize.optimizeWrite' = 'false', 'delta.autoOptimize.autoCompact' = 'false'")
#: The reader features Round 4's source must not carry. `catalogManaged` is the one delta-spark
#: 3.3.2 refused: this metastore makes every new MANAGED table catalog-managed, and run 7 of the
#: first install (2026-11-10) lost its proof batch reading one
#: (`DELTA_UNSUPPORTED_FEATURES_FOR_READ`). The other two are Azure's list; the table Phase 0
#: proved the lane on (FINDINGS 18) carried neither. Dropped in this order where a table carries
#: them (`make_source_readable`), and refused before a batch is submitted
#: (`gcp_lanes_setup.refuse_unreadable_source`).
OPEN_DELTA_UNREADABLE_FEATURES = ("catalogManaged", "vacuumProtocolCheck", "v2Checkpoint")
#: The source table's folder under the bucket's `r4_source` prefix: beside the source schema's
#: managed location, never inside it, because Unity Catalog refuses an external table inside
#: managed storage ("Managed storage locations cannot overlap with external tables").
ROUND4_SOURCE_FOLDER = "external"
#: How long the repair waits for Round 4's deleted synced table to be gone, and how often it asks.
SYNCED_TABLE_DELETE_BOUND_SECONDS = 600.0
SYNCED_TABLE_DELETE_POLL_SECONDS = 10.0


def round4_source_location(manifest: DemoManifest, outputs: Mapping[str, Any]) -> str:
    """Where Round 4's source table keeps its files:
    ``gs://<bucket>/<r4_source>/external/<source schema>/model_scores_source``."""

    schema = lifecycle._round4_names(manifest)["source_schema"]
    prefix = str(_output(outputs, "bucket_prefixes")["r4_source"])
    folder = f"{ROUND4_SOURCE_FOLDER}/{schema}/{lifecycle.ROUND4_SOURCE_TABLE}"
    return gs(_gcp(manifest).bucket, prefix, folder).rstrip("/")


def _quoted(table: str) -> str:
    return ".".join(f"`{part}`" for part in table.split("."))


def unreadable_features(profile: str, warehouse_id: str, table: str) -> tuple[str, ...]:
    """The features of `OPEN_DELTA_UNREADABLE_FEATURES` the table carries, as its own Delta log
    says (`SHOW TBLPROPERTIES`), in the order they're dropped."""

    rows = lifecycle._sql_rows(lifecycle._sql_statement(
        profile, warehouse_id, f"SHOW TBLPROPERTIES {_quoted(table)}"))
    present = {str(row.get("key") or "") for row in rows}
    return tuple(feature for feature in OPEN_DELTA_UNREADABLE_FEATURES
                 if f"delta.feature.{feature}" in present)


class _FeatureDropRefused(GcpSetupError):
    """Delta history prevented an ALTER of a feature the source actually carries."""


def make_source_readable(
    profile: str, warehouse_id: str, table: str, *,
    echo: Callable[[str], None] = lambda line: print(line, flush=True),
    before_alter: Callable[[], None] | None = None,
) -> tuple[str, ...]:
    """Drop each reader feature the Spark lane's open-source Delta reader can't read from Round 4's
    source, Azure's `azure_lanes_setup.make_source_readable` for this lane's reader.

    Only an ALTER can establish a feature-drop refusal. A failed SHOW or an unrelated ALTER
    error must reach the caller unchanged, never authorize a reset on resume.
    """

    dropped = unreadable_features(profile, warehouse_id, table)
    for feature in dropped:
        if before_alter is not None:
            before_alter()
        echo(f"ALTER Round 4's source: drop {feature}, which the Spark lane's open-source Delta "
             "reader can't read")
        try:
            lifecycle._sql_statement(profile, warehouse_id,
                                     f"ALTER TABLE {_quoted(table)} DROP FEATURE {feature}")
        except RuntimeError as error:
            if not _drop_refused(str(error)):
                raise
            raise _FeatureDropRefused(str(error)) from error
    if dropped and (remaining := unreadable_features(profile, warehouse_id, table)):
        raise GcpSetupError(f"Round 4's source still carries {', '.join(remaining)} after ALTER; "
                            "the reader is not ready. No reset was attempted.")
    return dropped


def _verify_round4_identity(
    manifest: DemoManifest, names: Mapping[str, str], warehouse_id: str,
) -> None:
    """Check the run-derived targets even when the source itself is already gone."""

    principal = manifest.databricks.user
    catalog = _gcp(manifest).unity_catalog
    if (not principal.strip() or catalog is None or names["catalog"] != catalog.catalog
            or catalog.catalog != uc_names(manifest.run_id)["catalog"]):
        raise GcpSetupError("cannot verify Round 4's setup principal and run-owned catalog")
    sealed = manifest.round4
    if sealed is None:
        return
    lakebase = manifest.round_lakebase(4)
    expected = {
        "setup_principal": principal, "warehouse_id": warehouse_id,
        "source_table_full_name": names["source_table"], "storage_schema": names["storage_schema"],
        "synced_table_id": names["synced_table_id"],
        "synced_table_resource_name": names["resource_name"],
        "branch": names["branch"], "endpoint_name": names["endpoint_name"],
        "project_uid": lakebase.project_uid, "branch_uid": lakebase.branch_uid,
        "physical_database": lifecycle.ROUND4_DATABASE, "physical_schema": names["online_schema"],
        "physical_table": lifecycle.ROUND4_SYNCED_TABLE,
    }
    for key, value in expected.items():
        if getattr(sealed, key) != value:
            raise GcpSetupError(f"Round 4 {key} differs from its seal; not repairing")
    contract = ModelScoreContract(
        pipeline_id=sealed.pipeline_id, source_table=sealed.source_table_full_name,
        synced_table=f"{sealed.physical_database}.{sealed.physical_schema}.{sealed.physical_table}")
    if (contract.sha256 != sealed.contract_sha256 or not sealed.synced_table_uid.strip()
            or not re.fullmatch(r"[A-Za-z0-9-]+", sealed.pipeline_id)):
        raise GcpSetupError("Round 4's sealed pipeline or sync contract changed; not repairing")


def _verify_source_schema(manifest: DemoManifest, workspace: Any, names: Mapping[str, str]) -> None:
    name = f"{names['catalog']}.{names['source_schema']}"
    lifecycle._validate_round4_uc_object(
        workspace.schemas.get(name).as_dict(), full_name=name,
        setup_principal=manifest.databricks.user, label="source schema")


@dataclass(frozen=True)
class _Round4Source:
    kind: str
    table_id: str
    location: str


def _round4_source(
    manifest: DemoManifest, workspace: Any, names: Mapping[str, str], outputs: Mapping[str, Any],
) -> _Round4Source | None:
    """Only the installer's external table or its original managed predecessor. Snapshot the
    UC ID too: a table at this name after the Managed Sync wait may be a replacement."""

    name = names["source_table"]
    table = _get_or_none(lambda: workspace.tables.get(name))
    if table is None:
        return None
    item = table.as_dict()
    kind = item.get("table_type")
    if kind not in ("EXTERNAL", "MANAGED"):
        raise GcpSetupError(f"Round 4's source {name} has unknown type {kind!r}; not repairing")
    lifecycle._validate_round4_uc_object(
        item, full_name=name, setup_principal=manifest.databricks.user, label="source table")
    location = str(item.get("storage_location") or "").rstrip("/")
    if kind == "EXTERNAL":
        owned = location == round4_source_location(manifest, outputs)
    else:
        prefix = str(_output(outputs, "bucket_prefixes")["r4_source"])
        root = gs(_gcp(manifest).bucket, prefix, names["source_schema"])
        owned = re.fullmatch(
            re.escape(root) + r"__unitystorage/schemas/[\w-]+/tables/[\w-]+", location) is not None
    if (not owned or item.get("data_source_format") != "DELTA" or not item.get("table_id")
            or item.get("catalog_name", names["catalog"]) != names["catalog"]
            or item.get("schema_name", names["source_schema"]) != names["source_schema"]
            or item.get("name", lifecycle.ROUND4_SOURCE_TABLE) != lifecycle.ROUND4_SOURCE_TABLE):
        raise GcpSetupError(f"Round 4's source {name} has an unexpected identity or location")
    return _Round4Source(kind, item["table_id"], location)


def prepare_round4_source(
    manifest: DemoManifest, warehouse_id: str, outputs: Mapping[str, Any], *,
    workspace: Any | None = None,
) -> None:
    """Round 4's Delta source, made under the bucket's `r4_source` prefix before Round 4's setup.

    Round 4's own setup (`lifecycle._ensure_round4`) creates the schema and table if they're
    missing, managed, in the catalog's managed location. Made here first, by Azure's recipe
    (`azure_lifecycle.prepare_round4_source`) with one difference:
    - the table is EXTERNAL, at `round4_source_location`, the path the Spark lane reads: this
      metastore makes every new MANAGED table catalog-managed, which no open-source Delta reader
      reads (run 7 of the first install, 2026-11-10), and an external table never becomes one;
    - its properties are `ROUND4_SOURCE_PROPERTIES`, and any feature of
      `OPEN_DELTA_UNREADABLE_FEATURES` it carries anyway is dropped (`make_source_readable`)
      before Round 4's synced table first reads it.
    The schema keeps its managed location under the same prefix, with nothing managed in it.
    Nothing else may commit to the table between Prepare and the bell, so predictive optimization
    is off for the schema, as on Azure.
    """

    from databricks.sdk import WorkspaceClient

    names = lifecycle._round4_names(manifest)
    _verify_round4_identity(manifest, names, warehouse_id)
    gcp = _gcp(manifest)
    catalog, schema = names["catalog"], names["source_schema"]
    schema_location = gs(gcp.bucket, str(_output(outputs, "bucket_prefixes")["r4_source"]), schema)
    table_location = round4_source_location(manifest, outputs)
    profile = manifest.databricks.profile
    if workspace is None:
        workspace = WorkspaceClient(profile=profile)
    # IF NOT EXISTS can also succeed on somebody else's object. Verify before either ALTER.
    lifecycle._sql_statement(
        profile, warehouse_id,
        f"CREATE SCHEMA IF NOT EXISTS `{catalog}`.`{schema}` MANAGED LOCATION '{schema_location}'")
    _verify_source_schema(manifest, workspace, names)
    for statement in (
        f"ALTER SCHEMA `{catalog}`.`{schema}` DISABLE PREDICTIVE OPTIMIZATION",
        f"""CREATE TABLE IF NOT EXISTS `{catalog}`.`{schema}`.`{lifecycle.ROUND4_SOURCE_TABLE}` (
  entity_id STRING NOT NULL,
  score DOUBLE NOT NULL,
  model_version STRING NOT NULL,
  proof_nonce STRING NOT NULL,
  updated_at TIMESTAMP NOT NULL
) USING DELTA
LOCATION '{table_location}'
TBLPROPERTIES ({ROUND4_SOURCE_PROPERTIES})""",
    ):
        lifecycle._sql_statement(profile, warehouse_id, statement)
    source = _round4_source(manifest, workspace, names, outputs)
    if source is None or source.kind != "EXTERNAL":
        raise GcpSetupError("Round 4's external Delta source could not be verified after CREATE")

    def check_source() -> None:
        if _round4_source(manifest, workspace, names, outputs) != source:
            raise GcpSetupError("Round 4's source changed during setup; not altering it")

    make_source_readable(profile, warehouse_id, names["source_table"], before_alter=check_source)


def _drop_refused(message: str) -> bool:
    """Only a known Delta retention refusal, not a mention of SQL or a failed submission."""

    return ("[DELTA_FEATURE_DROP_WAIT_FOR_RETENTION_PERIOD]" in message
            and not re.search("permission|denied|forbidden|not authorized", message, re.I))


def _owned_round4_pipeline(
    workspace: Any, names: dict[str, str], sealed: Round4Resources,
) -> bool:
    """False only if gone. The SDK's typed pipeline drops the Managed Sync sink, so read
    the full definition through its API client. The creator alone is not the current owner."""

    pipeline = sealed.pipeline_id
    live = _get_or_none(lambda: workspace.api_client.do("GET", f"/api/2.0/pipelines/{pipeline}"))
    if live is None:
        return False
    principal = sealed.setup_principal
    if (not isinstance(live, dict) or "error" in live or "error_code" in live
            or not isinstance(live.get("spec"), dict)
            or live["spec"].get("id", pipeline) != pipeline
            or live.get("run_as_user_name", principal) != principal):
        raise GcpSetupError(f"cannot verify Round 4 pipeline {pipeline}")
    lifecycle._validate_round4_pipeline(
        live, pipeline_id=pipeline, synced_table_uid=sealed.synced_table_uid,
        setup_principal=principal, names=names)
    acl = workspace.pipelines.get_permissions(pipeline).as_dict()
    owners = [(entry, grant) for entry in acl.get("access_control_list", [])
              for grant in entry.get("all_permissions", [])
              if grant.get("permission_level") == "IS_OWNER"]
    identity = "user_name" if "@" in principal else "service_principal_name"
    owner, grant = owners[0] if len(owners) == 1 else ({}, {})
    identities = {key: owner[key] for key in ("user_name", "service_principal_name", "group_name")
                  if owner.get(key) is not None}
    if (acl.get("object_id", pipeline) not in (pipeline, f"/pipelines/{pipeline}")
            or identities != {identity: principal}
            or grant.get("inherited", False) is not False or grant.get("inherited_from_object")):
        raise GcpSetupError(f"cannot verify Round 4 pipeline {pipeline}'s current owner")
    return True


def _verify_round4_reset(
    manifest: DemoManifest, workspace: Any, names: dict[str, str], sealed: Round4Resources,
) -> bool:
    """Validate the entire delete chain before touching it. Return whether the sync still stands.
    Deleting the synced table can implicitly delete its pipeline as well as its UC sink."""

    _verify_source_schema(manifest, workspace, names)
    lifecycle._validate_round4_project_and_branch(
        manifest, names, workspace.postgres.get_project(names["project"]).as_dict(),
        workspace.postgres.get_branch(names["branch"]).as_dict(), sealed=sealed)
    # SyncedTable has no owner. Its immutable ID and status identify the sealed sync even
    # when GCP omits spec; the UC table and the pipeline supply independent owner evidence.
    sink = _get_or_none(lambda: workspace.tables.get(names["synced_table_id"]))
    pipeline = _owned_round4_pipeline(workspace, names, sealed)
    sync = _get_or_none(lambda: workspace.postgres.get_synced_table(names["resource_name"]))
    if sync is None and sink is None:
        return False
    if sync is None or sink is None or not pipeline:
        raise GcpSetupError("Round 4's synced table, UC sink and pipeline disagree; not resetting")
    payload = sync.as_dict()
    lifecycle._validate_round4_synced_table(manifest, payload, names, sealed=sealed)
    existing_pipeline = (payload.get("spec") or {}).get("existing_pipeline_id")
    if existing_pipeline not in (None, "", sealed.pipeline_id):
        raise GcpSetupError("Round 4's synced table refers to another pipeline")
    item = lifecycle._validate_round4_uc_object(
        sink.as_dict(), full_name=names["synced_table_id"],
        setup_principal=sealed.setup_principal, label="synced table")
    if item.get("pipeline_id") != sealed.pipeline_id:
        raise GcpSetupError("Round 4's UC sink belongs to another pipeline")
    return True


def repair_round4_source(
    manifest: DemoManifest,
    workspace: Any,
    *,
    warehouse_id: str,
    outputs: Mapping[str, Any],
    generation: Generation,
    echo: Callable[[str], None] = lambda line: print(line, flush=True),
    sleep: Callable[[float], None] = time.sleep,
    clock: Callable[[], float] = time.monotonic,
) -> DemoManifest:
    """Leave Round 4's source one the Spark lane can read, or reset Round 4 so this run makes it.

    The first install (run 7, 2026-11-10) sealed Round 4 on a MANAGED source that the metastore
    had made catalog-managed, and a sealed Round 4 never reaches `prepare_round4_source` again.
    So this runs on every installer run, before Round 4 is prepared:

    - no source and no Round 4 seal: nothing to do; `prepare_round4_source` makes it;
    - an EXTERNAL source that carries no feature of `OPEN_DELTA_UNREADABLE_FEATURES`: nothing;
    - an EXTERNAL source that carries one: the feature is dropped where the table stands;
    - a drop Delta history prevents on an EXTERNAL source: stop without dropping anything;
      registering the same files again would leave the same unreadable history;
    - a MANAGED source (its drop is tried first): reset Round 4.
      Its synced table is deleted and waited out, its pipeline checked gone, the source dropped and
      the Round 4 seal cleared and saved, so this run makes the source again as an external table
      and reseals Round 4 on it (`lifecycle._prepare_and_reseal_round4`);
    - a sealed Round 4 whose source is gone: a reset that stopped part way, finished here.

    Lakebase is reached through the Postgres API alone: GCP workspaces have retired the legacy
    database API.
    """

    names = lifecycle._round4_names(manifest)
    _verify_round4_identity(manifest, names, warehouse_id)
    source = names["source_table"]
    sealed = manifest.round4
    table = _round4_source(manifest, workspace, names, outputs)
    if table is None:
        if sealed is None:
            return manifest
        echo(f"REPAIR Round 4's source {source} is gone, though Round 4 is sealed on it: a reset "
             "stopped part way; finishing it")
        return _reset_round4(manifest, workspace, names, table, outputs,
                             generation=generation, echo=echo, sleep=sleep, clock=clock)
    if table.kind == "MANAGED" and sealed is None:
        raise GcpSetupError("Round 4's managed source is unsealed; cannot verify a safe reset")

    def check_source() -> None:
        if table.kind == "MANAGED" and sealed is not None:
            _verify_round4_reset(manifest, workspace, names, sealed)
        if _round4_source(manifest, workspace, names, outputs) != table:
            raise GcpSetupError("Round 4's source changed during repair; not altering it")

    refusal = ""
    try:
        make_source_readable(manifest.databricks.profile, warehouse_id, source, echo=echo,
                             before_alter=check_source)
    except _FeatureDropRefused as error:
        if table.kind == "EXTERNAL":
            raise GcpSetupError(
                f"Delta history still requires an unreadable feature on {source}. "
                "Keep the source and its files. Wait for the retention period to pass and "
                "retry setup; recreating the table at the same location would not fix it."
            ) from error
        refusal = str(error).strip()
    if table.kind != "MANAGED":
        return manifest
    target = round4_source_location(manifest, outputs)
    why = (f"is a MANAGED table, which this metastore makes catalog-managed and the Spark "
           f"lane's open-source Delta reader can't read; it is made again as an EXTERNAL table "
           f"at {target}")
    if refusal:
        why += f" (the drop of its unreadable features failed too: {refusal.splitlines()[0][:300]})"
    echo(f"REPAIR Round 4's source {source} {why}: resetting Round 4")
    return _reset_round4(manifest, workspace, names, table, outputs,
                         generation=generation, echo=echo, sleep=sleep, clock=clock)


def _reset_round4(
    manifest: DemoManifest,
    workspace: Any,
    names: dict[str, str],
    source: _Round4Source | None,
    outputs: Mapping[str, Any],
    *,
    generation: Generation,
    echo: Callable[[str], None],
    sleep: Callable[[float], None],
    clock: Callable[[], float],
) -> DemoManifest:
    """Round 4 as it was before it was first prepared: its synced table deleted (its Postgres table
    goes with it) and waited out, its pipeline checked gone, its source dropped, its seal cleared
    and saved. In that order, so a run that stops part way leaves the seal naming whatever is
    left, and the next run's repair finishes the reset."""

    sealed = manifest.round4
    if sealed is None or (source is not None and source.kind != "MANAGED"):
        raise GcpSetupError("cannot reset an unsealed Round 4 or its external source")

    def check_source() -> None:
        if _round4_source(manifest, workspace, names, outputs) != source:
            raise GcpSetupError("Round 4's source changed during reset; not dropping it")

    sync = _verify_round4_reset(manifest, workspace, names, sealed)
    check_source()
    if sync:
        _delete_round4_synced_table(workspace, sealed, echo=echo, sleep=sleep, clock=clock)
        check_source()
    # Recheck an orphan at the actual delete: the table wait can take ten minutes. Do not use
    # the CLI's optional GET here: it treats some permissions failures as "does not exist".
    if _owned_round4_pipeline(workspace, names, sealed):
        echo(f"DELETE Round 4 pipeline {sealed.pipeline_id}; it outlived its synced table")
        try:
            workspace.pipelines.delete(sealed.pipeline_id)
        except Exception as error:
            if not _absent(error):
                raise
        if _owned_round4_pipeline(workspace, names, sealed):
            raise GcpSetupError(f"Round 4 pipeline {sealed.pipeline_id} still exists after delete")
    remaining = _get_or_none(lambda: workspace.postgres.get_synced_table(names["resource_name"]))
    sink = _get_or_none(lambda: workspace.tables.get(names["synced_table_id"]))
    if remaining is not None or sink is not None:
        raise GcpSetupError("Round 4's synced table or UC sink still exists; keeping its seal")
    # Never issue a name-based DROP for a source already missing at the start of the reset.
    check_source()
    if source is not None:
        echo(f"DROP  Round 4's source {names['source_table']}")
        lifecycle._sql_statement(manifest.databricks.profile, sealed.warehouse_id,
                                 f"DROP TABLE IF EXISTS {_quoted(names['source_table'])}")
        if _round4_source(manifest, workspace, names, outputs) is not None:
            raise GcpSetupError("Round 4's source still exists after DROP; keeping its seal")
    manifest.round4 = None
    save_manifest(manifest, generation.manifest)
    echo("RESET Round 4's seal is cleared: this run makes its source again and reseals it")
    return manifest


def _delete_round4_synced_table(
    workspace: Any, sealed: Round4Resources, *, echo: Callable[[str], None],
    sleep: Callable[[float], None], clock: Callable[[], float],
) -> None:
    """Round 4's synced table deleted and waited out, within the bound. One already gone is no
    error. The SDK returns a long-running operation; its end is read as the table's absence."""

    name = sealed.synced_table_resource_name
    try:
        workspace.postgres.delete_synced_table(name)
    except Exception as error:  # the SDK's NotFound: an earlier run's delete got there first
        if not _absent(error):
            raise
    echo(f"DELETE Round 4's synced table {name}; waiting for it to be gone")
    deadline = clock() + SYNCED_TABLE_DELETE_BOUND_SECONDS
    while (live := _get_or_none(lambda: workspace.postgres.get_synced_table(name))) is not None:
        if live.uid not in (None, sealed.synced_table_uid):
            raise GcpSetupError(f"Round 4's synced table {name} was replaced during deletion")
        if clock() + SYNCED_TABLE_DELETE_POLL_SECONDS > deadline:
            raise GcpSetupError(
                f"Round 4's synced table {name} was still there "
                f"{SYNCED_TABLE_DELETE_BOUND_SECONDS:.0f}s after its delete; run the same command "
                "again once the workspace shows it gone")
        sleep(SYNCED_TABLE_DELETE_POLL_SECONDS)


def grant_app_service_credential(
    manifest: DemoManifest, workspace: Any, app_client_id: str
) -> None:
    """ACCESS on the App's service credential, for the App's principal alone."""

    from databricks.sdk.service.catalog import PermissionsChange, Privilege

    sealed = _gcp(manifest).unity_catalog
    if sealed is None:
        raise GcpSetupError("the App's service credential is not sealed yet")
    workspace.grants.update("credential", sealed.app_service_credential, changes=[
        PermissionsChange(principal=app_client_id, add=[Privilege.ACCESS])])


# --- The restore proof ---------------------------------------------------------------------------


def _proof_labels(manifest: DemoManifest) -> dict[str, str]:
    labels = _gcp(manifest).labels(manifest.run_id, manifest.owner, manifest.expires_at)
    return {**labels, "anti-demo-purpose": "restore-proof"}


def verify_restore_proof(manifest: DemoManifest, proof: str, cluster: Mapping[str, Any]) -> None:
    """A deterministic name locates a candidate. The live cluster must also carry the identity
    sent with restore, not necessarily the same lease (it can be extended)."""

    gcp = _gcp(manifest)
    key = next((key for key, seal in gcp.clusters.items() if f"{seal.cluster}-proof" == proof),
               None)
    name = f"projects/{gcp.project_id}/locations/{gcp.region}/clusters/{proof}"
    labels = cluster.get("labels") if isinstance(cluster, Mapping) else None
    expected = _proof_labels(manifest)
    if (key is None or not isinstance(labels, Mapping) or "error" in cluster
            or cluster.get("name") != name
            or labels.get("anti-demo-round", key) != key
            or any(labels.get(field) != expected[field] for field in (
                "anti-demo-run-id", "owner", "managed-by", "anti-demo-purpose"))):
        raise GcpSetupError(f"cannot verify ownership of restore proof cluster {proof}; "
                            "its resource name or ownership labels do not match this installation")


def prove_restore(
    client: GcpClient,
    manifest: DemoManifest,
    *,
    key: str = "r2",
    sleep: Callable[[float], None] = time.sleep,
    clock: Callable[[], float] = time.monotonic,
    now: Callable[[], datetime] = lambda: datetime.now(UTC),
    echo: Callable[[str], None] = lambda line: print(line, flush=True),
    bound_seconds: float = RESTORE_PROOF_BOUND_SECONDS,
) -> float:
    """Prove a point-in-time restore of the `key` cluster works, waiting out the first automated
    backup, and delete the proof cluster. Returns the seconds the successful restore took.

    The restore request is itself the eligibility test (FINDINGS 25): a point AlloyDB cannot
    serve yet fails the operation, so a failed operation means "not yet" until the bound passes.
    The proof is a cluster alone (107 s in Phase 0), never its instance: the point's existence is
    what Rounds 2 and 3 need, and their bouts build the instance on their own clock.
    """

    gcp = _gcp(manifest)
    if client.project != gcp.project_id:
        raise GcpSetupError("the restore proof client is for a different project")
    seal = gcp.clusters[key]
    proof = f"{seal.cluster}-proof"
    network = f"projects/{gcp.project_id}/global/networks/{gcp.network}"
    body = {"networkConfig": {"network": network}, "labels": _proof_labels(manifest)}
    started = clock()
    last = ""
    while True:
        _delete_proof(client, manifest, proof)
        attempt_started = clock()
        try:
            operation = client.restore_cluster(gcp.region, proof, source_cluster=seal.cluster,
                                               point_in_time=now() - timedelta(seconds=5),
                                               cluster_body=body)
            state, detail = client.wait_operation(ALLOYDB, operation,
                                                  bound_seconds=RESTORE_OPERATION_BOUND_SECONDS)
        except GcpError as error:
            if _malformed_request(str(error)):
                # A request AlloyDB cannot parse is this code's defect, never "not yet": run 4 of
                # the first install (2026-11-10) would have waited two hours on Unknown name
                # "pointInTime". Stop at once and name it.
                raise GcpSetupError(
                    f"the restore request for {seal.cluster} is malformed, so no backup wait "
                    f"would help: {str(error)[:300]}") from error
            state, detail = "Failed", {"message": str(error)}
        if state == "Succeeded":
            took = clock() - attempt_started
            uid = detail.get("uid") if isinstance(detail, Mapping) else None
            _delete_proof(client, manifest, proof, restored_uid=uid)
            echo(f"OK    a point-in-time restore of {seal.cluster} works ({took:.0f}s); the "
                 "proof cluster is deleted")
            return took
        last = str((detail or {}).get("message") if isinstance(detail, Mapping) else detail)[:300]
        if clock() - started + RESTORE_PROOF_RETRY_SECONDS >= bound_seconds:
            raise GcpSetupError(
                f"no point-in-time restore of {seal.cluster} succeeded within "
                f"{bound_seconds / 60:.0f} minutes; the last answer was: {last}. The first "
                "automated backup must run before a point can be restored: check the cluster's "
                "automated backup policy and its backups in the console, then run the same "
                "command again.")
        echo(f"WAIT  no restorable point on {seal.cluster} yet ({last or state}); the first "
             f"automated backup is still ahead; again in {RESTORE_PROOF_RETRY_SECONDS:.0f}s")
        sleep(RESTORE_PROOF_RETRY_SECONDS)


def _malformed_request(message: str) -> bool:
    """True for AlloyDB's answer to a request it cannot parse (a wrong field name, a bad JSON
    shape): `INVALID_ARGUMENT: Invalid JSON payload received. Unknown name "...": Cannot find
    field.` A refused point in time never reads like that."""

    return "Invalid JSON payload" in message or "Cannot find field" in message


def _delete_proof(
    client: GcpClient, manifest: DemoManifest, proof: str, *, restored_uid: str | None = None,
) -> None:
    """Check both a leftover and the just-restored cluster at deletion. Never cascade to
    instances: this proof creates none. A 404 proves absence, even after a failed operation."""

    region = _gcp(manifest).region
    cluster = client.get_cluster(region, proof)
    if cluster is None:
        return
    verify_restore_proof(manifest, proof, cluster)
    if restored_uid and cluster.get("uid") != restored_uid:
        raise GcpSetupError(f"the restore proof cluster {proof} changed identity; not deleting")
    operation = client.delete_cluster(region, proof, force=False)
    if operation is None:  # DELETE itself answered 404.
        return
    state, detail = client.wait_operation(ALLOYDB, operation,
                                          bound_seconds=RESTORE_OPERATION_BOUND_SECONDS)
    if client.get_cluster(region, proof) is not None:
        message = detail.get("message") if isinstance(detail, Mapping) else None
        reason = f"{state}: {str(message)[:300]}" if message else state
        raise GcpSetupError(f"the restore proof cluster {proof} still exists after its delete "
                            f"({reason}); run the same command again to retry removal")


# --- The deployed App's readiness ----------------------------------------------------------------


def verify_readyz(
    url: str,
    profile: str,
    *,
    require_runners: bool = False,
    run: Callable[..., subprocess.CompletedProcess[str]] = subprocess.run,
    fetch: Callable[[str, str], tuple[int, Any]] | None = None,
    sleep: Callable[[float], None] = time.sleep,
    clock: Callable[[], float] = time.monotonic,
    bound_seconds: float = READYZ_BOUND_SECONDS,
) -> dict[str, Any]:
    """`/readyz` on the deployed App says the ring is ready, within the bound (design 8.3, step
    9). The App is asked with the operator's own Databricks token."""

    minted = run(["databricks", "auth", "token", "-p", profile, "-o", "json"],
                 capture_output=True, text=True, timeout=120, check=False)
    token = ""
    if minted.returncode == 0:
        try:
            token = str(json.loads(minted.stdout or "{}").get("access_token") or "")
        except ValueError:
            token = ""
    if not token:
        raise GcpSetupError("could not mint a Databricks token to read the App's /readyz: run "
                            f"'databricks auth login -p {profile}', then try again")
    fetch = fetch or _fetch_json
    started = clock()
    last = "not asked yet"
    while True:
        try:
            status, payload = fetch(f"{url.rstrip('/')}/readyz", token)
        except OSError as error:
            status, payload = 0, {"error": f"{type(error).__name__}: {error}"}
        # HTTP readiness is deliberately per process. A replica can serve an
        # unaffected round while a sealed resource needed by another is gone.
        if isinstance(payload, Mapping) and payload.get("installation_state") == PRESENCE_MISSING:
            raise GcpSetupError(
                f"The App reports missing GCP resources on /readyz. {GCP_LOSS_GUIDANCE}"
            )
        if (status == 200 and isinstance(payload, Mapping) and payload.get("ring_ready") is True
                and (not require_runners or payload.get("round5_ring_ready") is True)
                and payload.get("installation_state") == PRESENCE_PRESENT):
            print("OK    the App reports its ring ready and its GCP resources present", flush=True)
            return dict(payload)
        last = f"HTTP {status}"
        if isinstance(payload, Mapping):
            last += (f", ring_ready={payload.get('ring_ready')}, "
                     f"installation_state={payload.get('installation_state')}, "
                     f"round5_ring_ready={payload.get('round5_ring_ready')}")
        if clock() - started + READYZ_RETRY_SECONDS >= bound_seconds:
            raise GcpSetupError(f"the App at {url} did not report ring_ready and verified_present "
                                f"within {bound_seconds:.0f}s; the last answer was {last}")
        sleep(READYZ_RETRY_SECONDS)


def _fetch_json(url: str, token: str) -> tuple[int, Any]:
    request = urllib.request.Request(url, headers={"Authorization": f"Bearer {token}"})
    try:
        with urllib.request.urlopen(request, timeout=30) as response:
            raw = response.read()
            status = response.status
    except urllib.error.HTTPError as error:
        raw, status = error.read(), error.code
    try:
        return status, json.loads(raw or b"null")
    except ValueError:
        return status, raw.decode("utf-8", errors="replace")[:500]


# --- The run -------------------------------------------------------------------------------------


@dataclass
class GcpSetup:
    """One run of the installer, resumable from whatever status its manifest last saved."""

    inputs: GcpInputs
    generation: Generation = field(default_factory=Generation)
    zero_timeout_seconds: float = 900.0

    def _ensure_secrets(self) -> str:
        """The clusters' admin password, made once and kept."""

        self.generation.ensure()
        if not self.generation.admin_password.exists():
            if self.generation.tfvars.exists() or self.generation.manifest.exists():
                raise GcpSetupError("Restore the original admin-password before resuming setup")
            _private(self.generation.admin_password, new_admin_password())
        password = self.generation.admin_password.read_text(encoding="utf-8").strip()
        if not password:
            raise GcpSetupError("The saved admin-password is empty; restore the original")
        return password

    def run(self) -> DemoManifest:
        """The install, resumed by itself after a transient error, as running it again would be.

        Every stage picks up where the last run stopped (the provision record, then the manifest's
        `status`, then each seal), so an attempt after a transient control-plane or network error
        repeats nothing that had finished. Anything else stops the install at once.
        """

        for attempt in range(1, SETUP_ATTEMPTS):
            try:
                return self._run_once()
            except Exception as exc:
                text = f"{type(exc).__name__} {exc}"
                if not lifecycle._sql_statement_error_is_transient(text):
                    raise
                print(f"RESUME the run stopped on a transient error ({text.splitlines()[0][:200]});"
                      f" resuming in {SETUP_RESUME_SECONDS:.0f}s (attempt {attempt + 1} of "
                      f"{SETUP_ATTEMPTS})", flush=True)
                time.sleep(SETUP_RESUME_SECONDS)
        return self._run_once()

    def _scrub_other_clouds(self) -> None:
        # Nothing to do with AWS or Azure by construction: no setting of theirs reaches anything
        # this runs. One the shell exported is dropped here; one in the env file bootstrap.sh
        # refused by name.
        for name in [name for name in os.environ
                     if name.startswith(("AWS_", "AZURE_", "ARM_"))]:
            del os.environ[name]

    def _resume_identity(self, manifest: DemoManifest | None) -> str | None:
        """Check the original targets before using the supplied profile or changing anything.

        The same operator can have access to several workspaces. Even before the first round
        seal, the provision's preflight and any existing Terraform variables bind this run.
        """

        def require(setting: str, given: str, saved: str) -> None:
            if given != saved:
                raise GcpSetupError(f"{setting} differs from this installation's recorded "
                                    f"setting; resume with {setting}={saved}")

        inputs = self.inputs
        if manifest is not None:
            if manifest.cloud != "gcp":
                raise GcpSetupError(f"{self.generation.manifest} is a {manifest.cloud} "
                                    "installation's")
            require("DATABRICKS_PROFILE", inputs.databricks_profile, manifest.databricks.profile)
            require("GCP_PROJECT", inputs.project_id, _gcp(manifest).project_id)
            for seal in (manifest.round4, manifest.round6):
                if seal is not None:
                    require("DATABRICKS_WAREHOUSE_ID", inputs.warehouse_id, seal.warehouse_id)

        record = None
        if self.generation.provision_record.exists():
            record = ProvisionRecord.read(self.generation.provision_record)
            if manifest and (record.run_id != manifest.run_id
                             or record.installation_id != manifest.installation_id
                             or record.principal != _gcp(manifest).principal
                             or record.databricks_user != manifest.databricks.user):
                raise GcpSetupError("provision.json and the manifest disagree on the installation")
            if record.databricks_profile:
                require("DATABRICKS_PROFILE", inputs.databricks_profile, record.databricks_profile)
            if record.project_id:
                require("GCP_PROJECT", inputs.project_id, record.project_id)
            if record.warehouse_id:
                require("DATABRICKS_WAREHOUSE_ID", inputs.warehouse_id, record.warehouse_id)

        if self.generation.tfvars.exists():
            variables = lifecycle._read_json_object(self.generation.tfvars)
            identity = manifest or record
            if not variables or not variables.get("project") or identity is None:
                raise GcpSetupError("cannot match Terraform's variables to this installation")
            require("GCP_PROJECT", inputs.project_id, variables["project"])
            for name in ("run_id", "installation_id"):
                if name in variables and variables[name] != getattr(identity, name):
                    raise GcpSetupError(f"Terraform's variables name a different {name}")
            if "owner" in variables:
                owner = variables["owner"]
                if not isinstance(owner, str) or not owner.strip():
                    raise GcpSetupError("Cannot verify the original ANTI_DEMO_OWNER")
                if manifest:
                    require("ANTI_DEMO_OWNER", owner, manifest.owner)
                elif inputs.owner:
                    require("ANTI_DEMO_OWNER", inputs.owner, owner)
                # Resume can be between the first apply and the first manifest write.
                # Always seal the owner whose labels Terraform actually used.
                self.inputs = replace(self.inputs, owner=owner)
        if manifest is not None:
            return manifest.databricks.user
        return record.databricks_user if record else None

    def _preflight(self, databricks_user: str) -> str:
        """Both preflights (design 8.2), nothing provisioned. Returns the workspace's region.

        The Change Data Feed preview is the one check waited out rather than stopped on: no API
        turns it on, so its remedy is a workspace admin's click, and the run goes on by itself
        once the preview answers (`gcp_preflight.wait_for_cdf_preview`). Its being off fails
        neither report, and the wait comes after both, so anything else either preflight refuses
        stops the run before any wait, and the install is unattended from the click on.
        """

        from databricks.sdk import WorkspaceClient

        from . import gcp_preflight

        workspace = WorkspaceClient(profile=self.inputs.databricks_profile)
        print("CHECK the Databricks workspace: Lakebase's region, the previews, the privileges",
              flush=True)
        region, findings = gcp_preflight.run_databricks(
            workspace, profile=self.inputs.databricks_profile, user=databricks_user,
            warehouse_id=self.inputs.warehouse_id)
        findings, preview_off = gcp_preflight.set_preview_apart(findings)
        gcp_preflight.report(findings)
        print(f"CHECK the Google project: identity, APIs, quota and labels in {region}",
              flush=True)
        gcp_preflight.report(gcp_preflight.run_google(
            gcp_client(self.inputs), region=region,
            zone=self.inputs.zone or default_zone(region),
            policy_labels=self.inputs.policy_labels,
            lease_date_label=self.inputs.lease_date_label))
        if preview_off:
            gcp_preflight.wait_for_cdf_preview(workspace, profile=self.inputs.databricks_profile)
        return region

    def _provision_record(self, databricks_user: str) -> ProvisionRecord:
        """The first provision's identity: kept from an earlier run that stopped before the
        manifest existed, or decided now after both preflights."""

        if self.generation.provision_record.exists():
            record = ProvisionRecord.read(self.generation.provision_record)
            print(f"KEEP  run {record.run_id}: the provision's identity outlived its manifest",
                  flush=True)
            return record
        region = self._preflight(databricks_user)
        print("CHECK the Databricks published egress for this region", flush=True)
        egress = lifecycle.fetch_serverless_egress_cidrs(region, home=GCP)
        record = new_provision_record(
            self.inputs, databricks_user=databricks_user,
            principal=self.inputs.operator_account or operator_principal(), region=region,
            egress=egress)
        record.write(self.generation.provision_record)
        print(f"SEAL  run {record.run_id}, installation {record.installation_id}, region "
              f"{record.region}, zone {record.zone}", flush=True)
        return record

    def _provision(self, databricks_user: str, password: str) -> DemoManifest:
        """From nothing (or a provision that stopped) to a manifest with Lakebase sealed."""

        from databricks.sdk import WorkspaceClient

        record = self._provision_record(databricks_user)
        workspace = WorkspaceClient(profile=self.inputs.databricks_profile)
        storage_account, app_account = ensure_unity_credentials(record.run_id, workspace)
        if not self.generation.tfvars.exists():
            _private(self.generation.tfvars, json.dumps(terraform_vars(
                record, self.inputs, storage_credential_service_account=storage_account,
                service_credential_service_account=app_account), indent=2) + "\n")
        terraform = Terraform(self.generation, self.inputs)
        terraform.apply()
        record_infra_applied(self.generation)
        manifest = new_manifest(record, self.inputs, terraform.outputs())
        save_manifest(manifest, self.generation.manifest)
        print(f"SEAL  infra/gcp: {len(_gcp(manifest).clusters)} AlloyDB clusters, the bucket "
              f"{_gcp(manifest).bucket} and the network {_gcp(manifest).network}", flush=True)
        return manifest

    def _pin_layout(self, manifest: DemoManifest | None) -> None:
        """Recover v1.4.0's implicit Terraform variables from the original installation.

        The first 12 prefix characters determine every resource name. Both the old
        bucket and the independently sealed cluster names must agree before a reapply.
        """

        from . import gcp_uninstall as ownership

        variables = ownership.generation_variables(self.generation)
        if not {"run_id", "installation_id", "project", "region"} <= variables.keys():
            raise GcpSetupError("Cannot pin the original layout without Terraform variables")
        if manifest is None:
            record = ownership.read_provision_record(self.generation)
            layout = ownership.provision_layout(self.generation, record, variables)
            saved, count = layout["name_prefix"], layout["nat_address_count"]
        else:
            prefix = ownership.sealed_prefix(manifest)
            if prefix is None:
                raise GcpSetupError("Cannot establish the original GCP name_prefix; not applying")
            saved = variables.get("name_prefix", prefix)
            if (not isinstance(saved, str) or saved[:12] != prefix[:12]
                    or "--" in saved or not re.fullmatch("[a-z][a-z0-9-]{1,22}[a-z0-9]", saved)):
                raise GcpSetupError("Terraform name_prefix differs from the installation seal")
            count = ownership.verified_nat_count(self.generation, _gcp(manifest).network, variables)
        if (("TF_VAR_name_prefix" in os.environ and self.inputs.name_prefix[:12] != saved[:12])
                or ("TF_VAR_nat_address_count" in os.environ
                    and self.inputs.nat_address_count != count)):
            raise GcpSetupError("Remove conflicting TF_VAR_name_prefix or TF_VAR_nat_address_count "
                                "to resume with the recorded installation layout")
        if "name_prefix" not in variables or "nat_address_count" not in variables:
            guard = ownership._generation_guard(
                self.generation, manifest=manifest, project=self.inputs.project_id,
                project_number=lambda: gcp_client(self.inputs).project_number())
            ownership._check_states(self.generation, guard, initial=True)
            merge_terraform_vars(self.generation.tfvars,
                                 {"name_prefix": saved, "nat_address_count": count})

    def _run_once(self) -> DemoManifest:
        self._scrub_other_clouds()
        os.environ["ANTI_DEMO_MANIFEST"] = str(self.generation.manifest)
        manifest = (load_manifest(self.generation.manifest)
                    if self.generation.manifest.exists() else None)
        expected_user = self._resume_identity(manifest)
        _require_terraform_version()
        print("CHECK Databricks identity and Lakebase API", flush=True)
        databricks_user = lifecycle._verify_databricks_identity(self.inputs.databricks_profile)
        if expected_user is not None and expected_user != databricks_user:
            raise GcpSetupError(f"this installation was set up by {expected_user},"
                                f" not {databricks_user}")
        principal = operator_principal()
        if manifest is not None:
            expected_principal = _gcp(manifest).principal
        elif self.generation.provision_record.exists():
            expected_principal = ProvisionRecord.read(self.generation.provision_record).principal
        else:
            expected_principal = principal
        if principal != expected_principal:
            raise GcpSetupError("The active Google account differs from the recorded operator; "
                                "resume with the original gcloud account")
        self.inputs = replace(self.inputs, operator_account=principal)
        if self.generation.state.exists() or (not manifest and self.generation.tfvars.exists()):
            self._pin_layout(manifest)
        # A proof may have started Datastream without reaching its seal. Park it before
        # another step can fail, but never pause a sealed lane owned by a running App.
        if manifest and _gcp(manifest).round6 is None and "r6" in _gcp(manifest).clusters:
            from .gcp_lanes_setup import park_inherited_round6

            park_inherited_round6(gcp_client(self.inputs), manifest)
        password = self._ensure_secrets()
        if manifest is not None:
            print(f"RESUME run {manifest.run_id} from {manifest.status}", flush=True)
        else:
            manifest = self._provision(databricks_user, password)

        if manifest.status == "provisioning":
            seal_lakebase(manifest)
            manifest.status = "seeding"
            save_manifest(manifest, self.generation.manifest)

        if manifest.status == "seeding":
            asyncio.run(seed(manifest, password))
            manifest = lifecycle.ensure_coordination(manifest)
            manifest.status = "waiting_for_zero"
            save_manifest(manifest, self.generation.manifest)

        if manifest.status == "waiting_for_zero":
            lifecycle.ensure_coordination(manifest)
            print("WAIT  for Round 1's Lakebase endpoint to scale to zero", flush=True)
            asyncio.run(lifecycle.wait_for_scale_zero(manifest, self.zero_timeout_seconds))
            manifest.status = "ready"
            save_manifest(manifest, self.generation.manifest)
        print(f"READY run {manifest.run_id}: infrastructure, Lakebase and the seeds", flush=True)
        return self._rounds(manifest)

    def _rounds(self, manifest: DemoManifest) -> DemoManifest:
        """After READY: Unity Catalog, the App, each round's seals, the restore proof, and the
        deploy. Each stage is skipped once its seal is in the manifest (or its record in the
        generation), so a run that stopped resumes at the stage that stopped it."""

        from databricks.sdk import WorkspaceClient

        from . import gcp_runner_refresh
        from .gcp_deploy import deploy

        if not self.inputs.warehouse_id:
            raise GcpSetupError("DATABRICKS_WAREHOUSE_ID is required for Rounds 4 and 6")
        profile = self.inputs.databricks_profile
        requested = self.inputs.app_name
        if not self.inputs.app_name_explicit and requested == lifecycle.DEFAULT_APP_NAME:
            requested = None
        app_name = _app_record(self.generation, requested).get("name", self.inputs.app_name)
        workspace = WorkspaceClient(profile=profile)
        outputs = Terraform(self.generation, self.inputs).outputs()
        if _gcp(manifest).unity_catalog is None:
            ensure_unity_catalog(manifest, outputs, workspace)
            save_manifest(manifest, self.generation.manifest)
        sealed_uc = _gcp(manifest).unity_catalog
        assert sealed_uc is not None
        app_client_id = ensure_app(self.generation, profile, app_name, manifest)
        os.environ.update({"DATABRICKS_WAREHOUSE_ID": self.inputs.warehouse_id,
                           "DATABRICKS_APP_CLIENT_ID": app_client_id,
                           lifecycle.ROUND4_CATALOG_ENV: sealed_uc.catalog,
                           "DATABRICKS_CDF_CATALOG": sealed_uc.catalog})
        if gcp_runner_refresh.needs_refresh(manifest, self.generation):
            # Refuse changed VMs and stale Google access before taking a working
            # App down. Recheck the actual targets immediately before reinstall.
            from .gcp_round5_setup import install_round5, plain_outputs, verify_refresh_targets

            # A runner upgrade is not permission to repair other lanes. Check the
            # old installation without any reset, UC grant, schema or pipeline writes.
            if (not manifest.round4 or not manifest.round6 or not _gcp(manifest).round4
                    or not _gcp(manifest).round6 or not self.generation.restore_proof.is_file()):
                raise GcpSetupError("Finish the original installation before upgrading the runners")
            names = lifecycle._round4_names(manifest)
            _verify_round4_identity(manifest, names, self.inputs.warehouse_id)
            source = _round4_source(manifest, workspace, names, outputs)
            if (not source or source.kind != "EXTERNAL" or unreadable_features(
                    profile, self.inputs.warehouse_id, names["source_table"])):
                raise GcpSetupError("Reconcile Round 4's source before upgrading the runners")
            verify_refresh_targets(gcp_client(self.inputs), manifest, plain_outputs(outputs))

            def refresh(check: Callable[[], None]) -> DemoManifest:
                current = self._apply_pending(outputs, check=check)
                check()
                return install_round5(self, manifest, current, echo=print, check=check)

            manifest, url = gcp_runner_refresh.refresh_and_deploy(
                workspace, manifest, self.generation, app_name, app_client_id, refresh)
            gcp_runner_refresh.confirm_ready(self.generation, url, profile)
        else:
            # Fresh installs have no old warmer. A current-seal redeploy must still
            # work during live bouts, including the release bar's restart step.
            manifest = self._prepare_lanes(manifest, workspace, outputs, app_client_id)
            url = deploy(workspace, profile=profile, app_name=app_name, manifest=manifest,
                         principal=manifest.databricks.user, generation=self.generation,
                         client_id=app_client_id)
            verify_readyz(url, profile)
        print(f"DEPLOYED {app_name}: {url}", flush=True)
        return manifest

    def _apply_pending(
        self, outputs: Mapping[str, Any], *, check: Callable[[], None] | None = None,
    ) -> Mapping[str, Any]:
        """Re-plan on changed inputs or an interrupted prior apply, not every redeploy."""
        if check:
            check()
        if infra_applied(self.generation):
            return outputs
        print("APPLY infra/gcp: its files or its variables changed since the last apply that "
              "finished", flush=True)
        terraform = Terraform(self.generation, self.inputs)
        if check:
            terraform.apply(check=check)
            check()
        else:
            terraform.apply()
        outputs = terraform.outputs()
        if check:
            check()
        record_infra_applied(self.generation)
        return outputs

    def _prepare_lanes(
        self, manifest: DemoManifest, workspace: Any, outputs: Mapping[str, Any],
        app_client_id: str,
    ) -> DemoManifest:
        # Before Round 4 is prepared, because an installation sealed on a source the Spark lane
        # can't read (the first install's, run 7) would otherwise never be prepared again.
        manifest = repair_round4_source(manifest, workspace, warehouse_id=self.inputs.warehouse_id,
                                        outputs=outputs, generation=self.generation)
        if manifest.round4 is None:
            prepare_round4_source(
                manifest, self.inputs.warehouse_id, outputs, workspace=workspace)
            manifest = lifecycle._prepare_and_reseal_round4(manifest, timeout=1800)
        grant_app_service_credential(manifest, workspace, app_client_id)
        if manifest.round6 is None:
            manifest = lifecycle._prepare_and_reseal_round6(manifest, timeout=1800)
        # The AlloyDB lanes of Rounds 4, 5 and 6 (design 6.4, 6.5, 6.6): a second apply stands
        # their clusters, the two Round 5 runners and Datastream's addresses on r6; then each lane
        # is built, proven once and sealed. An installation sealed before these lanes existed
        # takes the same path on its next run; one whose lanes are sealed applies nothing.
        from . import gcp_lanes_setup, gcp_round5_runner, gcp_round5_setup

        # A change to infra/gcp's own files (an IAM role, a flag) is applied on the next run, once,
        # even when no variable moved: a digest of the files and the variables is recorded beside
        # the state after each apply that finished. The first install (2026-11-10) needed this for
        # the App's Pub/Sub editor roles. The variables are in it because the lanes' are merged
        # below before their apply runs: one that failed or was cut off leaves them merged, so
        # the merge changes nothing on the next run, and this applies them instead.
        outputs = self._apply_pending(outputs)
        if (_gcp(manifest).round4 is None or _gcp(manifest).round6 is None
                or manifest.round5_gcp is None):
            wanted = gcp_lanes_setup.lanes_terraform_vars(gcp_client(self.inputs),
                                                          _gcp(manifest).region)
            wanted["rounds"] = sorted({*wanted["rounds"], "r5"})
            wanted["round5_runner_count"] = 2
            wanted["runner_startup_script"] = gcp_round5_runner.startup_script()
            if merge_terraform_vars(self.generation.tfvars, wanted):
                print(f"APPLY infra/gcp: AlloyDB clusters for {wanted['rounds']}, two Round 5 "
                      f"runners and Datastream's {len(wanted['datastream_cidrs'])} addresses",
                      flush=True)
                terraform = Terraform(self.generation, self.inputs)
                terraform.apply()
                outputs = terraform.outputs()
                record_infra_applied(self.generation)
        if _gcp(manifest).round4 is None or _gcp(manifest).round6 is None:
            manifest = gcp_lanes_setup.install_lanes(self, manifest, outputs)
        if outputs.get("round5_runners") or manifest.round5_gcp is not None:
            # Idempotent: reinstalls the runners only when their files changed (runner refresh),
            # and always republishes the resident logins through ensure_coordination.
            manifest = gcp_round5_setup.install_round5(self, manifest, outputs, echo=print)
        if not self.generation.restore_proof.exists():
            print("CHECK a point-in-time restore works (the first automated backup must have "
                  "run; this can take up to about an hour)", flush=True)
            took = prove_restore(gcp_client(self.inputs), manifest)
            _private(self.generation.restore_proof, json.dumps(
                {"proven_at": _rfc3339(datetime.now(UTC)), "restore_seconds": round(took, 1)})
                + "\n")
        return manifest


__all__ = [
    "ADMIN_LOGIN",
    "GENERATION",
    "OPEN_DELTA_UNREADABLE_FEATURES",
    "ROUND4_SOURCE_PROPERTIES",
    "ROUND_KEYS",
    "SUPPORTED_REGIONS",
    "TERRAFORM_ATTEMPTS",
    "GcpInputs",
    "GcpSetup",
    "GcpSetupError",
    "Generation",
    "ProvisionRecord",
    "TERRAFORM_ROOT",
    "Terraform",
    "app_made_by_installation",
    "apply_inputs_digest",
    "backup_start_hour",
    "default_zone",
    "ensure_app",
    "ensure_unity_catalog",
    "ensure_unity_credentials",
    "inputs_from_environment",
    "inputs_from_manifest",
    "make_source_readable",
    "new_admin_password",
    "new_manifest",
    "new_provision_record",
    "new_run_id",
    "infra_applied",
    "infra_digest",
    "merge_terraform_vars",
    "only_retryable",
    "password_secret_id",
    "record_infra_applied",
    "operator_principal",
    "parse_policy_labels",
    "prepare_round4_source",
    "prove_restore",
    "repair_round4_source",
    "round4_source_location",
    "seal_clusters",
    "seal_lakebase",
    "terraform_vars",
    "uc_names",
    "unreadable_features",
    "verify_readyz",
    "verify_restore_proof",
]
