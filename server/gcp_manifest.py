"""The GCP edition's manifest section (GCP design section 9).

Manifest v9 seals ``cloud`` (``aws``, ``azure`` or ``gcp``) at an installation's first provision;
``aws`` is required on AWS and absent elsewhere, ``azure`` on Azure, and ``gcp`` on GCP. This is
the GCP half: everything a GCP installation's lanes are built from, and nothing they could build an
AWS or Azure client with. `DemoManifest` carries it as ``gcp`` and refuses it beside any other
cloud's field.

Rules carried over from the Azure section (`server/azure_manifest.py`), and the ones that differ:

* **Nothing secret.** A cluster's admin password is named by its secret-scope key, never held.
  There is no Google key anywhere: the App's identity is a Unity Catalog service credential.
* **The operator is one public address** (a /32), as on AWS and Azure. AlloyDB refuses private
  ranges in an authorized network, so the section refuses them too.
* **The egress floor is a /24, for GCP rows only.** Databricks' feed publishes nothing wider for
  the ``gcp`` platform (us-west1's widest, read 2026-11-09), the AWS edition's floor.
* **Every cluster is the installation's own:** in its project and region, named in the shape
  AlloyDB allows (lowercase letters, digits and hyphens, starting with a letter).
* **The project's label policy is a setting** (`policy_labels`, `lease_date_label`). Nothing
  here knows any particular project's rules.
* **Labels have a grammar:** keys and values are lowercase letters, digits, ``_`` and ``-``, 63
  characters at most, with no colons. So the lease is written as seconds since the epoch
  (`lease_label_value`, design decision 13) and an owner's email is encoded (`label_value`),
  both exactly as ``infra/gcp`` writes them.

Addresses are judged by their RFC 1918 membership, never by `ipaddress`'s ``is_private`` or
``is_global``: Python counts the RFC 5737 documentation ranges as private, and those are the only
addresses a test fixture may carry.
"""

from __future__ import annotations

import ipaddress
import re
from datetime import UTC, datetime
from typing import Literal

from pydantic import BaseModel, ConfigDict, Field, field_validator, model_validator

#: The ranges AlloyDB's private addresses come from, and that an authorized network may not name.
RFC1918_RANGES = (
    ipaddress.ip_network("10.0.0.0/8"),
    ipaddress.ip_network("172.16.0.0/12"),
    ipaddress.ip_network("192.168.0.0/16"),
)


def _is_rfc1918(address: ipaddress.IPv4Address | ipaddress.IPv4Network) -> bool:
    network = (address if isinstance(address, ipaddress.IPv4Network)
               else ipaddress.ip_network(f"{address}/32"))
    return any(network.subnet_of(private) for private in RFC1918_RANGES)


def _no_host_connects_from(address: ipaddress.IPv4Address | ipaddress.IPv4Network) -> bool:
    """Loopback, link-local, multicast and the unspecified address: nothing dials from these."""

    return bool(address.is_unspecified or address.is_loopback or address.is_multicast
                or address.is_link_local)

#: The narrowest published prefix a GCP installation admits to a cluster's authorized networks.
GCP_EGRESS_MIN_PREFIXLEN = 24
#: Labels that are the installation's own (the names ``infra/gcp`` writes); a policy label can't
#: redefine one.
OWN_LABELS = frozenset({
    "anti-demo-run-id", "anti-demo-round", "anti-demo-runner", "anti-demo-purpose",
    "owner", "managed-by", "expires-at",
})
#: Google's label grammar: a key starts with a letter; both are lowercase, 63 characters at most.
LABEL_KEY_PATTERN = r"^[a-z][a-z0-9_-]{0,62}$"
LABEL_VALUE_PATTERN = r"^[a-z0-9_-]{0,63}$"
#: The value every labeled resource carries under ``managed-by``: what infra/gcp/locals.tf writes
#: and what the lease (server/lease.py's TERRAFORM_MANAGED) selects on, as on AWS and Azure.
MANAGED_BY = "terraform"
#: AlloyDB's primary shapes, in vCPUs; its N2 shapes carry 8 GiB per vCPU.
ALLOYDB_CPU_COUNTS = (2, 4, 8, 16, 32, 64, 96, 128)
ALLOYDB_GIB_PER_VCPU = 8

_PROJECT_ID = r"^[a-z][a-z0-9-]{4,28}[a-z0-9]$"
_REGION = r"^[a-z]+-[a-z]+[0-9]$"
_ZONE = r"^[a-z]+-[a-z]+[0-9]-[a-z]$"
#: AlloyDB cluster and instance IDs, Compute instance names, Datastream resource IDs.
_RESOURCE_ID = r"^[a-z][a-z0-9-]{0,62}$"
#: A service account's email: Google allows a 6 to 30 character account id and a 6 to 30
#: character project id. The Databricks-generated Unity Catalog accounts use all 30
#: (`db-uc-credential-<10 chars>-t0`, Phase 0), so the shorter bound refused every real install.
_SERVICE_ACCOUNT = r"^[a-z][a-z0-9-]{4,29}@[a-z][a-z0-9-]{4,29}\.iam\.gserviceaccount\.com$"
_BUCKET = r"^[a-z0-9][a-z0-9._-]{1,61}[a-z0-9]$"
_GS_URI = r"^gs://[a-z0-9][a-z0-9._-]{1,61}[a-z0-9]/.+$"
#: A Unity Catalog name as the installer makes them, `anti_demo_<run>_<purpose>`.
_UC_NAME = r"^[a-z][a-z0-9_]{0,127}$"
_UC_TABLE = r"^[a-z][a-z0-9_]{0,127}\.[a-z][a-z0-9_]{0,127}\.[a-z][a-z0-9_]{0,127}$"
_SHA256 = r"^[0-9a-f]{64}$"
_EMAIL = r"^[^@\s]+@[^@\s]+\.[^@\s]+$"
_POSTGRES_NAME = r"^[a-z_][a-z0-9_]{0,62}$"

RoundKey = Literal["r2", "r3", "r4", "r5", "r6"]


def label_value(text: str) -> str:
    """`text` as a label value, encoded as ``infra/gcp`` encodes it.

    Lowercase; ``@`` becomes ``_at_``; every other character outside the grammar becomes ``_``;
    63 characters at most. ``operator@example.com`` is ``operator_at_example_com``.
    """

    encoded = re.sub(r"[^a-z0-9_-]", "_", text.strip().lower().replace("@", "_at_"))
    return encoded[:63]


def lease_label_value(expires_at: datetime) -> str:
    """The lease as a label value: whole seconds since the epoch (design decision 13).

    A label value cannot hold an RFC 3339 timestamp's colons, so the GCP edition's ``expires-at``
    is epoch seconds, and `lease_from_label` reads it back. The AWS and Azure editions keep RFC
    3339 in their tags.
    """

    if expires_at.tzinfo is None or expires_at.utcoffset() is None:
        raise ValueError("expires_at must be timezone-aware")
    return str(int(expires_at.timestamp()))


def lease_from_label(value: str) -> datetime:
    """`lease_label_value`'s inverse: the lease as an aware UTC datetime."""

    if re.fullmatch(r"[0-9]{9,11}", value.strip()) is None:
        raise ValueError(f"expires-at label {value!r} is not seconds since the epoch")
    return datetime.fromtimestamp(int(value), tz=UTC)


def own_labels(run_id: str, owner: str, expires_at: datetime) -> dict[str, str]:
    """The installation's own labels, as every labeled resource carries them."""

    return {
        "anti-demo-run-id": label_value(run_id),
        "owner": label_value(owner),
        "managed-by": MANAGED_BY,
        "expires-at": lease_label_value(expires_at),
    }


class AlloyDbEnvironmentSeal(BaseModel):
    """One round's AlloyDB cluster and its primary instance, as Terraform made them."""

    model_config = ConfigDict(extra="forbid", frozen=True)

    cluster: str = Field(pattern=_RESOURCE_ID)
    instance: str = Field(pattern=_RESOURCE_ID)
    #: The cluster's full resource name: ``projects/<project>/locations/<region>/clusters/<id>``.
    resource_name: str = Field(min_length=1)
    #: The primary's private address (Private Services Access), where the pool answers, and its
    #: public address, where the App and the verifiers dial it.
    private_ip: str
    public_ip: str | None = None
    port: int = 5432
    admin_login: str = Field(pattern=_POSTGRES_NAME)
    cpu_count: int = 2
    availability_type: Literal["ZONAL", "REGIONAL"] = "ZONAL"
    #: The secret-scope key that holds the admin password; the password itself is never sealed.
    password_secret: str = Field(min_length=1)

    @field_validator("private_ip", "public_ip")
    @classmethod
    def require_an_ipv4_address(cls, value: str | None) -> str | None:
        if value is None:
            return None
        if ipaddress.ip_address(value).version != 4:
            raise ValueError(f"{value!r} is not an IPv4 address")
        return value

    @model_validator(mode="after")
    def require_the_names_to_agree(self) -> AlloyDbEnvironmentSeal:
        shape = (r"^projects/[a-z][a-z0-9-]{4,28}[a-z0-9]/locations/[a-z]+-[a-z]+[0-9]/clusters/"
                 + re.escape(self.cluster) + "$")
        if re.fullmatch(shape, self.resource_name) is None:
            raise ValueError(f"{self.cluster}'s resource name names another cluster")
        if self.cpu_count not in ALLOYDB_CPU_COUNTS:
            raise ValueError(f"{self.cluster}'s cpu_count {self.cpu_count} is not an AlloyDB shape")
        if not _is_rfc1918(ipaddress.ip_address(self.private_ip)):
            raise ValueError(f"{self.cluster}'s private IP {self.private_ip} is not private")
        if self.public_ip is not None:
            public = ipaddress.ip_address(self.public_ip)
            if _is_rfc1918(public) or _no_host_connects_from(public):
                raise ValueError(f"{self.cluster}'s public IP {self.public_ip} is not public")
        if not 1 <= self.port <= 65535:
            raise ValueError(f"{self.cluster}'s port {self.port} is not a port")
        return self

    @property
    def memory_gib(self) -> int:
        return self.cpu_count * ALLOYDB_GIB_PER_VCPU

    @property
    def shape(self) -> str:
        """The card's sizing line, e.g. ``AlloyDB 2 vCPU · 16 GiB · basic`` (design section 12)."""

        availability = "basic" if self.availability_type == "ZONAL" else "highly available"
        return f"AlloyDB {self.cpu_count} vCPU · {self.memory_gib} GiB · {availability}"


class GcpSparkLaneSeal(BaseModel):
    """Round 4's mover: the Serverless for Apache Spark batch's files in the bucket, and the
    service account it runs as. Nothing stands between bouts; the batch is submitted at the bell."""

    model_config = ConfigDict(extra="forbid", frozen=True)

    job_file: str = Field(pattern=_GS_URI)
    job_file_sha256: str = Field(pattern=_SHA256)
    jdbc_jar: str = Field(pattern=_GS_URI)
    jdbc_jar_sha256: str = Field(pattern=_SHA256)
    spark_service_account: str = Field(pattern=_SERVICE_ACCOUNT)
    #: The batch's network: ``projects/<project>/regions/<region>/subnetworks/<name>``.
    subnet: str = Field(pattern=r"^projects/[a-z][a-z0-9-]{4,28}[a-z0-9]/regions/[a-z]+-[a-z]+[0-9]"
                                r"/subnetworks/[a-z][a-z0-9-]{0,62}$")
    runtime_version: str = Field(default="2.2", pattern=r"^[0-9]+\.[0-9]+$")


class GcpDatastreamLaneSeal(BaseModel):
    """Round 6's capture: the Datastream stream (left paused between bouts), its two connection
    profiles, the publication and slot it reads, and the Delta history the merge batch writes."""

    model_config = ConfigDict(extra="forbid", frozen=True)

    stream: str = Field(pattern=_RESOURCE_ID)
    source_profile: str = Field(pattern=_RESOURCE_ID)
    destination_profile: str = Field(pattern=_RESOURCE_ID)
    publication: str = Field(pattern=_POSTGRES_NAME)
    replication_slot: str = Field(pattern=r"^[a-z0-9_]{1,63}$")
    output_prefix: str = Field(pattern=_GS_URI)
    #: The history table Unity Catalog reads as an external table, `catalog.schema.table`.
    history_table: str = Field(pattern=_UC_TABLE)
    merge_job_file: str = Field(pattern=_GS_URI)
    merge_job_file_sha256: str = Field(pattern=_SHA256)


class GcpUnityCatalogSeal(BaseModel):
    """What the installation made in Unity Catalog on its own bucket, and the App's identity there.

    The storage credential is a Databricks-generated service account with Storage Legacy Bucket
    Reader and Storage Object Admin on the bucket, and each prefix has an external location on it.
    The catalog's managed location is one of them, so every table the installation makes lives in
    its own project, where the Spark batches can reach it. The App's service credential is a second
    Databricks-generated service account: it is how the App reaches Google's APIs without a key.
    """

    model_config = ConfigDict(extra="forbid", frozen=True)

    storage_credential: str = Field(pattern=_UC_NAME)
    #: Each prefix's external location, by prefix.
    external_locations: dict[str, str]
    catalog: str = Field(pattern=_UC_NAME)
    app_service_credential: str = Field(pattern=_UC_NAME)


#: Pub/Sub topic and subscription IDs: 3-255 characters, starting with a letter.
_PUBSUB_ID = r"^[A-Za-z][A-Za-z0-9._~+%-]{2,254}$"
#: Secret Manager secret IDs.
_SECRET_ID = r"^[A-Za-z_][A-Za-z0-9_-]{0,254}$"
#: A Compute machine type, e.g. ``c3-highcpu-8``.
_MACHINE_TYPE = r"^[a-z][a-z0-9]*-[a-z]+-[0-9]+$"


class Round5GcpResources(BaseModel):
    """Secret-free Round 5 seal for the GCP edition (GCP design section 6.5).

    The Azure variant's shape (`server/manifest.py`'s `Round5AzureResources`) over Google's
    services: two runner VMs and their one service account, the Pub/Sub control topics and
    Secret Manager secrets they read, the r5 cluster whose managed pool is the competitor's timed
    setup, and the digests the runners attested. Written by the GCP installer's Round 5 step
    (Phase 2 wave 2) once both runners are installed, set up and proven.
    """

    model_config = ConfigDict(extra="forbid", frozen=True)

    lakebase_direct_host: str = Field(min_length=1, max_length=253)
    lakebase_pooled_host: str = Field(min_length=1, max_length=253)
    #: The r5 cluster and its primary. The pool is the same instance on 6432, private IP only.
    cluster: str = Field(pattern=_RESOURCE_ID)
    instance: str = Field(pattern=_RESOURCE_ID)
    instance_private_ip: str
    lakebase_runner_vm: str = Field(pattern=_RESOURCE_ID)
    competitor_runner_vm: str = Field(pattern=_RESOURCE_ID)
    runner_machine_type: str = Field(pattern=_MACHINE_TYPE)
    runner_service_account: str = Field(pattern=_SERVICE_ACCOUNT)
    #: The runners' one outbound address (Cloud NAT's), which the r5 cluster admits.
    runner_egress_ip: str
    lakebase_control_topic: str = Field(pattern=_PUBSUB_ID)
    competitor_control_topic: str = Field(pattern=_PUBSUB_ID)
    lakebase_control_subscription: str = Field(pattern=_PUBSUB_ID)
    competitor_control_subscription: str = Field(pattern=_PUBSUB_ID)
    lakebase_control_secret: str = Field(pattern=_SECRET_ID)
    competitor_control_secret: str = Field(pattern=_SECRET_ID)
    #: The cluster's admin credential, as JSON in Secret Manager, for the competitor's baseline
    #: setup.
    competitor_master_secret: str = Field(pattern=_SECRET_ID)
    #: A digest of the runners' network: their subnet, firewall rules and NAT address.
    network_sha256: str = Field(pattern=_SHA256)
    runner_harness_sha256: str = Field(pattern=_SHA256)
    gcp_runner_sha256: str = Field(pattern=_SHA256)
    trust_bundle_sha256: str = Field(pattern=_SHA256)
    runner_public_key_sha256: str = Field(pattern=_SHA256)
    competitor_runner_public_key_sha256: str = Field(pattern=_SHA256)
    lakebase_credential_sha256: str = Field(pattern=_SHA256)
    lakebase_observer_credential_sha256: str = Field(pattern=_SHA256)
    competitor_credential_sha256: str = Field(pattern=_SHA256)
    competitor_observer_credential_sha256: str = Field(pattern=_SHA256)
    baseline_sha256: str = Field(pattern=_SHA256)
    #: The core Round 5 contract the runners were sealed under, and the digest of the two together,
    #: as AWS's seal records them.
    contract_sha256: str = Field(pattern=_SHA256)
    config_sha256: str = Field(pattern=_SHA256)
    sealed_at: datetime

    @field_validator("instance_private_ip", "runner_egress_ip")
    @classmethod
    def require_an_ipv4_address(cls, value: str) -> str:
        if ipaddress.ip_address(value).version != 4:
            raise ValueError(f"{value!r} is not an IPv4 address")
        return value

    @model_validator(mode="after")
    def _two_distinct_runners(self) -> Round5GcpResources:
        if (self.lakebase_runner_vm == self.competitor_runner_vm
                or self.lakebase_control_topic == self.competitor_control_topic
                or self.lakebase_control_subscription == self.competitor_control_subscription
                or self.lakebase_control_secret == self.competitor_control_secret):
            raise ValueError("Round 5 on GCP needs two distinct runners, topics, subscriptions "
                             "and secrets")
        return self

    @property
    def factory_ready(self) -> bool:
        """Every field is required, so a loaded seal is complete."""

        return True


class GcpManifest(BaseModel):
    project_id: str = Field(pattern=_PROJECT_ID)
    #: Google's region and zone names, e.g. ``us-west1`` and ``us-west1-b``.
    region: str = Field(pattern=_REGION)
    zone: str = Field(pattern=_ZONE)
    #: The installer's Google identity, sealed at first provision so a later run as anyone else
    #: stops.
    principal: str = Field(pattern=_EMAIL)
    operator_cidr: str
    databricks_egress_cidrs: tuple[str, ...] | None = None
    databricks_egress_published_at: int | None = None
    #: The range Service Networking reserved for AlloyDB's private addresses.
    private_services_range: str
    network: str = Field(pattern=_RESOURCE_ID)
    subnet: str = Field(pattern=_RESOURCE_ID)
    #: The runners' and the Spark batches' one egress address (Cloud NAT's), which the clusters
    #: admit. Sealed once Terraform has it.
    nat_address: str | None = None
    bucket: str = Field(pattern=_BUCKET)
    #: The Databricks-generated service accounts behind the Unity Catalog storage and service
    #: credentials, and the installation's own runner and Spark accounts. Terraform binds their
    #: roles, so they are inputs to the apply, sealed before it.
    storage_credential_service_account: str = Field(pattern=_SERVICE_ACCOUNT)
    app_service_account: str = Field(pattern=_SERVICE_ACCOUNT)
    runner_service_account: str = Field(pattern=_SERVICE_ACCOUNT)
    spark_service_account: str = Field(pattern=_SERVICE_ACCOUNT)
    policy_labels: dict[str, str] = Field(default_factory=dict)
    lease_date_label: str | None = Field(default=None, pattern=LABEL_KEY_PATTERN)
    clusters: dict[RoundKey, AlloyDbEnvironmentSeal]
    round4: GcpSparkLaneSeal | None = None
    round6: GcpDatastreamLaneSeal | None = None
    unity_catalog: GcpUnityCatalogSeal | None = None

    @field_validator("operator_cidr")
    @classmethod
    def require_one_operator_address(cls, value: str) -> str:
        network = ipaddress.ip_network(value, strict=True)
        if network.version != 4 or network.prefixlen != 32:
            raise ValueError("operator_cidr must be one IPv4 address, a /32")
        # AlloyDB refuses RFC 1918 ranges in an authorized network, and no operator connects from
        # the others (loopback, link-local, multicast, the unspecified address).
        if _is_rfc1918(network) or _no_host_connects_from(network):
            raise ValueError(f"operator_cidr must be a public address an operator connects from; "
                             f"got {value!r}")
        return value

    @field_validator("databricks_egress_cidrs")
    @classmethod
    def require_published_gcp_egress(
        cls, value: tuple[str, ...] | None
    ) -> tuple[str, ...] | None:
        if value is None:
            return None
        if not value:
            raise ValueError("databricks_egress_cidrs cannot be empty")
        if len(set(value)) != len(value):
            raise ValueError("databricks_egress_cidrs must be distinct")
        for entry in value:
            network = ipaddress.ip_network(entry, strict=True)
            if network.version != 4:
                raise ValueError(f"databricks_egress_cidrs must be IPv4; got {entry!r}")
            if network.prefixlen < GCP_EGRESS_MIN_PREFIXLEN:
                raise ValueError(f"databricks_egress_cidrs refuses anything wider than a "
                                 f"/{GCP_EGRESS_MIN_PREFIXLEN}; got {entry!r}")
            if _no_host_connects_from(network):
                raise ValueError(f"databricks_egress_cidrs entries must be addresses something "
                                 f"can egress from; got {entry!r}")
        return value

    @field_validator("private_services_range")
    @classmethod
    def require_a_private_services_range(cls, value: str) -> str:
        network = ipaddress.ip_network(value, strict=True)
        if network.version != 4 or not _is_rfc1918(network):
            raise ValueError(f"private_services_range must be an RFC 1918 IPv4 range; "
                             f"got {value!r}")
        if not 16 <= network.prefixlen <= 24:
            raise ValueError(f"private_services_range must be a /16 to /24; got {value!r}")
        return value

    @field_validator("nat_address")
    @classmethod
    def require_a_public_nat_address(cls, value: str | None) -> str | None:
        if value is None:
            return None
        address = ipaddress.ip_address(value)
        if address.version != 4 or _is_rfc1918(address) or _no_host_connects_from(address):
            raise ValueError(f"nat_address must be a public IPv4 address; got {value!r}")
        return value

    @field_validator("policy_labels")
    @classmethod
    def require_policy_labels_leave_the_installations_alone(
        cls, value: dict[str, str]
    ) -> dict[str, str]:
        for name, text in value.items():
            if re.fullmatch(LABEL_KEY_PATTERN, name) is None:
                raise ValueError(f"policy label {name!r} is not a label-safe key")
            if re.fullmatch(LABEL_VALUE_PATTERN, text) is None:
                raise ValueError(f"policy label {name!r}'s value {text!r} is not label-safe")
            if name in OWN_LABELS:
                raise ValueError(f"policy label {name!r} would redefine the installation's own")
        return value

    @model_validator(mode="after")
    def require_the_egress_seal_is_whole(self) -> GcpManifest:
        if (self.databricks_egress_cidrs is None) != (self.databricks_egress_published_at is None):
            raise ValueError("databricks_egress_cidrs and databricks_egress_published_at are "
                             "sealed together or not at all")
        return self

    @model_validator(mode="after")
    def require_every_cluster_is_the_installations(self) -> GcpManifest:
        if not self.zone.startswith(f"{self.region}-"):
            raise ValueError(f"zone {self.zone} is not in region {self.region}")
        home = f"projects/{self.project_id}/locations/{self.region}/clusters/"
        for key, seal in self.clusters.items():
            if not seal.resource_name.startswith(home):
                raise ValueError(f"the {key} cluster is outside the installation's project and "
                                 "region")
        if self.lease_date_label and self.lease_date_label in self.policy_labels:
            raise ValueError("lease_date_label is the lease's; it can't also be a fixed policy "
                             "label")
        if self.lease_date_label and self.lease_date_label in OWN_LABELS:
            raise ValueError("lease_date_label would write a date over one of the installation's "
                             "own labels")
        return self

    def authorized_networks(self) -> tuple[str, ...]:
        """A cluster's authorized networks, in the order the adapter sets them: the operator, then
        the published egress."""

        return (self.operator_cidr, *(self.databricks_egress_cidrs or ()))

    def labels(self, run_id: str, owner: str, expires_at: datetime) -> dict[str, str]:
        """Every label a resource of this installation carries: its own, the project's policy
        labels, and the lease's date under `lease_date_label` when the project wants one."""

        labels = {**self.policy_labels, **own_labels(run_id, owner, expires_at)}
        if self.lease_date_label:
            labels[self.lease_date_label] = expires_at.astimezone(UTC).strftime("%Y-%m-%d")
        return labels
