"""The Databricks side's cloud: what differs between an AWS, an Azure and a GCP workspace.

An installation's edition comes from its workspace host, never from a switch (design § 8.1):
an ``azuredatabricks.net`` workspace is the Azure edition, a ``gcp.databricks.com`` one the GCP
edition. Everything here is a fact about where Databricks runs, not about the competitor:

* **Databricks' published egress** comes from one feed, filtered by platform. The firewall floor
  is the narrowest prefix the platform publishes: a /24 on AWS (us-west-2's widest), a /23 on
  Azure, which publishes /23s in every US region (Azure decision 1), and a /24 on GCP (us-west1's
  widest, read 2026-11-09).
* **The DNS witness:** a host that resolves whenever Databricks' own DNS does. Beside a workspace
  name that doesn't resolve, it says the workspace was removed rather than this machine being
  offline. It's the cloud's account console.
* **The storage scheme** the installation's own object store is addressed by: ``s3://``,
  ``abfss://`` and ``gs://``.
"""

from __future__ import annotations

from collections.abc import Mapping
from dataclasses import dataclass
from urllib.parse import urlsplit

from .models import InstallationCloud


@dataclass(frozen=True)
class HomeCloud:
    name: InstallationCloud
    workspace_host_suffix: str
    egress_feed_platform: str
    egress_min_prefixlen: int
    dns_witness: str
    storage_scheme: str


AWS = HomeCloud(name="aws", workspace_host_suffix=".cloud.databricks.com",
                egress_feed_platform="aws", egress_min_prefixlen=24,
                dns_witness="accounts.cloud.databricks.com", storage_scheme="s3://")
AZURE = HomeCloud(name="azure", workspace_host_suffix=".azuredatabricks.net",
                  egress_feed_platform="azure", egress_min_prefixlen=23,
                  dns_witness="accounts.azuredatabricks.net", storage_scheme="abfss://")
GCP = HomeCloud(name="gcp", workspace_host_suffix=".gcp.databricks.com",
                egress_feed_platform="gcp", egress_min_prefixlen=24,
                dns_witness="accounts.gcp.databricks.com", storage_scheme="gs://")
CLOUDS = (AWS, AZURE, GCP)

#: A Lakebase endpoint host on any of the three clouds, its region the one group. Azure's and
#: GCP's are the AWS one's shape under their own domains,
#: ``ep-….database.westus2.azuredatabricks.net`` and ``ep-….database.us-west1.gcp.databricks.com``
#: (read on the gate workspace, 2026-11-09). No two clouds share a region name, so a host is still
#: held to its own region.
LAKEBASE_HOST_PATTERN = (
    r"^[^.]+\.database\.(?P<region>[a-z0-9-]+)\."
    r"(?:cloud\.databricks\.com|azuredatabricks\.net|gcp\.databricks\.com)$"
)


def home_cloud_for_host(host: str, *, default: HomeCloud | None = None) -> HomeCloud:
    """The cloud a workspace host belongs to. Refuses a host of none, unless `default` is given.

    >>> home_cloud_for_host("https://adb-example.0.azuredatabricks.net").name
    'azure'
    >>> home_cloud_for_host("https://1234567890123456.7.gcp.databricks.com").name
    'gcp'
    """

    hostname = (urlsplit(host if "://" in host else f"https://{host}").hostname or "").lower()
    for cloud in CLOUDS:
        if hostname.endswith(cloud.workspace_host_suffix):
            return cloud
    if default is not None:
        return default
    raise ValueError(
        f"{hostname or host!r} is not an AWS, Azure or GCP Databricks workspace host"
    )


def by_cloud[T](cloud: str, *, aws: T, azure: T, gcp: T) -> T:
    """One choice per cloud, each a keyword: the server's `byCompetitor`.

    Every place the server decides by cloud goes through here instead of an "azure, else
    AWS" test, so a new cloud is a new keyword this signature has to grow
    (`tests/test_cloud_choice.py` holds it to `InstallationCloud`) and every call site then has
    to supply, rather than a path that reads as AWS in silence. An unknown cloud is a refusal.
    A branch that must not run for the other clouds is passed as a callable and called by the
    caller: ``by_cloud(cloud, aws=build_aws, azure=build_azure, gcp=build_gcp)()``.
    """

    if cloud == "aws":
        return aws
    if cloud == "azure":
        return azure
    if cloud == "gcp":
        return gcp
    raise ValueError(f"unknown installation cloud {cloud!r}")


def installation_cloud(manifest: object) -> InstallationCloud:
    """The cloud a manifest belongs to; a stand-in without the field is the AWS edition's."""

    return getattr(manifest, "cloud", "aws")


def uses_app_identity(env: Mapping[str, str]) -> bool:
    """Select the client's runtime, not the App the operator is installing.

    All three App manifests inject this marker. The Azure and GCP installers
    also export DATABRICKS_APP_NAME on a laptop, where the profile is required.
    """

    return env.get("ANTI_DEMO_ENV", "").strip() == "databricks-app"
