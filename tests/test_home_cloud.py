"""server/home_cloud.py: the Databricks side's cloud comes from the workspace host, and the egress
feed and the DNS witness follow it. The AWS edition's behavior is unchanged."""

from __future__ import annotations

import json
import socket

import pytest

from server import lifecycle
from server.home_cloud import AWS, AZURE, GCP, home_cloud_for_host
from server.targets import lakebase_region_from_host

#: The shape of Databricks' published serverless egress for the gcp platform in us-west1 (read
#: 2026-11-09): two /24s, a /28 and a /32, the widest a /24. RFC 5737 documentation addresses stand
#: in for the published ones, which never enter the repository.
GCP_US_WEST1_EGRESS = ["192.0.2.0/24", "203.0.113.16/28", "198.51.100.0/24", "203.0.113.230/32"]


def test_the_edition_comes_from_the_workspace_host() -> None:
    assert home_cloud_for_host("https://dbc-0000-0000.cloud.databricks.com") is AWS
    assert home_cloud_for_host("adb-example.0.azuredatabricks.net") is AZURE
    assert home_cloud_for_host("https://1234567890123456.7.gcp.databricks.com") is GCP
    with pytest.raises(ValueError, match="not an AWS, Azure or GCP"):
        home_cloud_for_host("https://example.test")
    assert home_cloud_for_host("https://example.test", default=AWS) is AWS


def test_the_gcp_home_cloud_reads_as_the_design_says() -> None:
    # GCP design section 11.2: egress platform `gcp`, a /24 floor, `gs://`, the account console.
    assert (GCP.egress_feed_platform, GCP.egress_min_prefixlen, GCP.storage_scheme) == (
        "gcp", 24, "gs://"
    )
    assert GCP.dns_witness == "accounts.gcp.databricks.com"
    assert (AWS.storage_scheme, AZURE.storage_scheme) == ("s3://", "abfss://")


def test_a_lakebase_host_names_its_region_on_gcp_too() -> None:
    # The gate workspace's shape (FINDINGS 1): `ep-<id>.database.<region>.gcp.databricks.com`.
    assert lakebase_region_from_host("ep-abc123.database.us-west1.gcp.databricks.com") == "us-west1"
    assert lakebase_region_from_host(
        "ep-abc123-pooler.database.us-west1.gcp.databricks.com"
    ) == "us-west1"


class _FakeFeed:
    def __init__(self, body: str) -> None:
        self._body = body.encode()

    def __enter__(self) -> _FakeFeed:
        return self

    def __exit__(self, *_: object) -> None:
        return None

    def read(self, *_: object) -> bytes:
        return self._body


def feed(*rows: dict[str, object]) -> str:
    return json.dumps({"timestampSeconds": 1_700_000_000, "prefixes": list(rows)})


def row(platform: str, prefixes: list[str]) -> dict[str, object]:
    return {"platform": platform, "region": "westus2", "service": "Databricks",
            "type": "outbound", "ipv4Prefixes": prefixes}


def test_azure_reads_its_own_platform_and_admits_its_published_slash_23(monkeypatch) -> None:
    body = feed(row("aws", ["198.51.100.0/24"]), row("azure", ["198.18.0.0/23", "192.0.2.0/24"]))
    monkeypatch.setattr(lifecycle.urllib.request, "urlopen", lambda *_a, **_k: _FakeFeed(body))
    cidrs, published_at = lifecycle.fetch_serverless_egress_cidrs("westus2", home=AZURE)
    assert sorted(cidrs) == ["192.0.2.0/24", "198.18.0.0/23"] and published_at == 1_700_000_000
    # The AWS edition, reading the same feed, still sees only its own platform's rows.
    assert lifecycle.fetch_serverless_egress_cidrs("westus2")[0] == ("198.51.100.0/24",)


def test_the_aws_edition_still_refuses_a_slash_23(monkeypatch) -> None:
    body = feed(row("aws", ["198.18.0.0/23"]))
    monkeypatch.setattr(lifecycle.urllib.request, "urlopen", lambda *_a, **_k: _FakeFeed(body))
    with pytest.raises(ValueError, match="wider than a /24"):
        lifecycle.fetch_serverless_egress_cidrs("westus2")


def _us_west1(platform: str, prefixes: list[str]) -> dict[str, object]:
    return {**row(platform, prefixes), "region": "us-west1"}


def test_gcp_reads_its_own_platform_and_keeps_the_aws_editions_slash_24_floor(
    monkeypatch,
) -> None:
    body = feed(_us_west1("aws", ["198.51.100.0/24"]), _us_west1("gcp", GCP_US_WEST1_EGRESS))
    monkeypatch.setattr(lifecycle.urllib.request, "urlopen", lambda *_a, **_k: _FakeFeed(body))
    cidrs, published_at = lifecycle.fetch_serverless_egress_cidrs("us-west1", home=GCP)
    assert sorted(cidrs) == sorted(GCP_US_WEST1_EGRESS) and published_at == 1_700_000_000
    # A /23 the feed never publishes for gcp would be refused, as on AWS.
    wider = feed(_us_west1("gcp", ["198.18.0.0/23"]))
    monkeypatch.setattr(lifecycle.urllib.request, "urlopen", lambda *_a, **_k: _FakeFeed(wider))
    with pytest.raises(ValueError, match="wider than a /24"):
        lifecycle.fetch_serverless_egress_cidrs("us-west1", home=GCP)


def test_a_vanished_azure_workspace_is_judged_against_azures_own_dns(monkeypatch) -> None:
    looked_up: list[str] = []

    def getaddrinfo(name: str, *_: object) -> list[object]:
        looked_up.append(name)
        if name.endswith(".0.azuredatabricks.net"):
            raise socket.gaierror(socket.EAI_NONAME, "nodename nor servname provided")
        return []

    monkeypatch.setattr(lifecycle.socket, "getaddrinfo", getaddrinfo)
    state, _ = lifecycle.databricks_workspace_liveness("adb-example.0.azuredatabricks.net")
    assert state == lifecycle.WORKSPACE_GONE
    assert looked_up[-1] == "accounts.azuredatabricks.net"
