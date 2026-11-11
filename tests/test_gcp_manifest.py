"""server/gcp_manifest.py: the GCP edition's manifest section and what it refuses.

Addresses are RFC 5737 documentation space or RFC 1918 private space; none is globally routable,
as the identifier guard requires. The project, bucket, accounts and clusters are placeholders.
"""

from __future__ import annotations

from datetime import UTC, datetime
from typing import Any

import pytest
from pydantic import ValidationError

from server.gcp_manifest import (
    OWN_LABELS,
    AlloyDbEnvironmentSeal,
    GcpDatastreamLaneSeal,
    GcpManifest,
    GcpSparkLaneSeal,
    GcpUnityCatalogSeal,
    Round5GcpResources,
    label_value,
    lease_from_label,
    lease_label_value,
    own_labels,
)

PROJECT = "example-project"
HOME = f"projects/{PROJECT}/locations/us-west1/clusters/"
BUCKET = "example-anti-demo-bucket"


def account(name: str) -> str:
    return f"anti-demo-{name}@{PROJECT}.iam.gserviceaccount.com"


def cluster(name: str, number: int = 2, **overrides: Any) -> dict[str, Any]:
    return {"cluster": name, "instance": f"{name}-primary", "resource_name": f"{HOME}{name}",
            "private_ip": f"10.20.0.{number}", "public_ip": f"203.0.113.{20 + number}",
            "admin_login": "antidemo_admin", "password_secret": f"{name}-admin-password",
            **overrides}


def manifest(**overrides: Any) -> dict[str, Any]:
    return {"project_id": PROJECT, "region": "us-west1", "zone": "us-west1-b",
            "principal": "operator@example.com", "operator_cidr": "192.0.2.10/32",
            "databricks_egress_cidrs": ["198.51.100.0/24", "203.0.113.0/24"],
            "databricks_egress_published_at": 1_790_000_000,
            "private_services_range": "10.20.0.0/20", "network": "anti-demo-test-net",
            "subnet": "anti-demo-test-subnet", "nat_address": "203.0.113.5", "bucket": BUCKET,
            "storage_credential_service_account": account("storage"),
            "app_service_account": account("app"), "runner_service_account": account("runner"),
            "spark_service_account": account("spark"),
            "clusters": {"r2": cluster("r2-src", 2), "r3": cluster("r3-src", 3)}, **overrides}


def test_a_whole_section_validates_and_reads_as_the_design_says() -> None:
    gcp = GcpManifest.model_validate(manifest(policy_labels={"cost-center": "demo"},
                                              lease_date_label="removeafter"))
    # The operator first, then the egress prefixes, as the adapter authorizes them.
    assert gcp.authorized_networks() == ("192.0.2.10/32", "198.51.100.0/24", "203.0.113.0/24")
    r2 = gcp.clusters["r2"]
    assert (r2.shape, r2.memory_gib, r2.port) == ("AlloyDB 2 vCPU · 16 GiB · basic", 16, 5432)
    assert gcp.lease_date_label == "removeafter" and gcp.round4 is None and gcp.round6 is None


@pytest.mark.parametrize("change, refusal", [
    ({"operator_cidr": "192.0.2.0/24"}, "a /32"),
    ({"operator_cidr": "0.0.0.0/32"}, "a public address an operator connects from"),
    ({"operator_cidr": "127.0.0.1/32"}, "a public address an operator connects from"),
    ({"operator_cidr": "10.1.2.3/32"}, "a public address an operator connects from"),
    ({"databricks_egress_cidrs": ["198.51.100.0/23"]}, "wider than a /24"),
    ({"databricks_egress_cidrs": ["198.51.100.0/24", "198.51.100.0/24"]}, "distinct"),
    ({"databricks_egress_cidrs": []}, "cannot be empty"),
    ({"databricks_egress_published_at": None}, "sealed together"),
    ({"private_services_range": "203.0.113.0/24"}, "RFC 1918"),
    ({"private_services_range": "10.0.0.0/8"}, "a /16 to /24"),
    ({"nat_address": "10.0.0.9"}, "a public IPv4 address"),
    ({"zone": "us-east4-a"}, "not in region"),
    ({"policy_labels": {"Owner": "someone"}}, "not a label-safe key"),
    ({"policy_labels": {"team": "Field:Eng"}}, "not label-safe"),
    ({"policy_labels": {"owner": "someone"}}, "redefine the installation's own"),
    ({"lease_date_label": "managed-by"}, "over one of the installation's own labels"),
    ({"lease_date_label": "removeafter", "policy_labels": {"removeafter": "2030-01-01"}},
     "can't also be a fixed policy label"),
    ({"clusters": {"r2": cluster("r2-src", resource_name=(
        "projects/someone-elses/locations/us-west1/clusters/r2-src"))}},
     "outside the installation's project and region"),
    ({"clusters": {"r2": cluster("r2-src", resource_name=f"{HOME}r9-src")}},
     "names another cluster"),
    ({"clusters": {"r2": cluster("r2-src", private_ip="203.0.113.9")}}, "is not private"),
    ({"clusters": {"r2": cluster("r2-src", public_ip="10.0.0.9")}}, "is not public"),
    ({"clusters": {"r2": cluster("r2-src", cpu_count=3)}}, "not an AlloyDB shape"),
    ({"clusters": {"r2": cluster("R2_src")}}, "pattern"),
    ({"project_id": "Example"}, "pattern"),
    ({"region": "us-west"}, "pattern"),
    ({"storage_credential_service_account": "someone@example.com"}, "pattern"),
])
def test_what_the_section_refuses(change: dict[str, Any], refusal: str) -> None:
    with pytest.raises(ValidationError, match=refusal):
        GcpManifest.model_validate(manifest(**change))


def test_a_thirty_character_service_account_id_is_admitted_and_thirty_one_refused() -> None:
    # Google's account ids run to 30 characters, and the Databricks-generated Unity Catalog
    # accounts use all 30 (`db-uc-credential-<10 chars>-t0`); a shorter bound refused real installs.
    thirty = "db-uc-credential-0000000000-t0"
    assert len(thirty) == 30
    section = GcpManifest.model_validate(manifest(
        storage_credential_service_account=f"{thirty}@uc-example-project-000000000.iam.gserviceaccount.com"))
    assert section.storage_credential_service_account.startswith(thirty)
    with pytest.raises(ValidationError):
        GcpManifest.model_validate(manifest(
            storage_credential_service_account=f"{thirty}1@uc-example.iam.gserviceaccount.com"))


def test_a_cluster_outside_the_installations_project_or_region_is_refused() -> None:
    elsewhere = cluster("r2-src", resource_name=f"projects/{PROJECT}/locations/us-east4/clusters/"
                                                "r2-src")
    with pytest.raises(ValidationError, match="outside the installation's project and region"):
        GcpManifest.model_validate(manifest(clusters={"r2": elsewhere}))


def test_the_section_names_secrets_and_holds_none_and_has_no_aws_or_azure_field() -> None:
    fields = {name for model in (GcpManifest, AlloyDbEnvironmentSeal, GcpSparkLaneSeal,
                                 GcpDatastreamLaneSeal, GcpUnityCatalogSeal, Round5GcpResources)
              for name in model.model_fields}
    assert {name for name in fields if "password" in name} == {"password_secret"}
    assert not {name for name in fields if name.startswith(("aws", "azure"))}
    # No Google key, token or credentials file: the only `key` fields are public-key digests.
    assert not {name for name in fields
                if "private_key" in name or "token" in name or name.endswith("_json")}
    assert {name for name in fields if "key" in name} == {
        "runner_public_key_sha256", "competitor_runner_public_key_sha256"}


def test_an_availability_type_names_the_shape() -> None:
    regional = AlloyDbEnvironmentSeal.model_validate(
        cluster("r5-src", 5, cpu_count=4, availability_type="REGIONAL"))
    assert regional.shape == "AlloyDB 4 vCPU · 32 GiB · highly available"


def test_labels_follow_googles_grammar_and_infras_encoding() -> None:
    # `infra/gcp` writes the owner as `first_last_at_example_com`-style values; one encoding.
    assert label_value("Operator.Name@example.com") == "operator_name_at_example_com"
    assert label_value("a" * 70) == "a" * 63
    assert set(own_labels("run-1", "operator@example.com",
                          datetime(2026, 11, 9, 20, 0, tzinfo=UTC))) <= OWN_LABELS
    moment = datetime(2026, 11, 23, 4, 0, tzinfo=UTC)
    encoded = lease_label_value(moment)
    assert encoded.isdigit() and ":" not in encoded
    assert lease_from_label(encoded) == moment
    with pytest.raises(ValueError, match="timezone-aware"):
        lease_label_value(datetime(2026, 11, 23, 4, 0))
    with pytest.raises(ValueError, match="not seconds since the epoch"):
        lease_from_label("2026-11-23T04:00:00Z")


def test_the_installations_labels_carry_the_policys_and_the_lease_date() -> None:
    gcp = GcpManifest.model_validate(manifest(policy_labels={"cost-center": "demo"},
                                              lease_date_label="removeafter"))
    moment = datetime(2026, 11, 23, 4, 0, tzinfo=UTC)
    labels = gcp.labels("run-1", "operator@example.com", moment)
    assert labels["cost-center"] == "demo" and labels["removeafter"] == "2026-11-23"
    assert labels["owner"] == "operator_at_example_com"
    assert labels["managed-by"] == "terraform"  # infra/gcp/locals.tf and lease.TERRAFORM_MANAGED
    assert lease_from_label(labels["expires-at"]) == moment
    # Without a lease date label, nothing but the installation's own and the policy's.
    bare = GcpManifest.model_validate(manifest()).labels("run-1", "operator@example.com", moment)
    assert set(bare) == {"anti-demo-run-id", "owner", "managed-by", "expires-at"}


def spark_lane(**overrides: Any) -> dict[str, Any]:
    return {"job_file": f"gs://{BUCKET}/spark/round4_upsert.py", "job_file_sha256": "1" * 64,
            "jdbc_jar": f"gs://{BUCKET}/jars/postgresql.jar", "jdbc_jar_sha256": "2" * 64,
            "spark_service_account": account("spark"),
            "subnet": f"projects/{PROJECT}/regions/us-west1/subnetworks/anti-demo-test-subnet",
            **overrides}


def datastream_lane(**overrides: Any) -> dict[str, Any]:
    return {"stream": "anti-demo-r6-stream", "source_profile": "anti-demo-r6-alloydb",
            "destination_profile": "anti-demo-r6-bucket", "publication": "anti_demo_pub",
            "replication_slot": "anti_demo_slot", "output_prefix": f"gs://{BUCKET}/r6/stream/",
            "history_table": "anti_demo_test.live_orders.alloydb_history",
            "merge_job_file": f"gs://{BUCKET}/spark/round6_merge.py",
            "merge_job_file_sha256": "3" * 64, **overrides}


def test_the_lane_seals_validate_and_refuse_files_outside_a_bucket() -> None:
    section = GcpManifest.model_validate(manifest(round4=spark_lane(), round6=datastream_lane()))
    assert section.round4 is not None and section.round4.runtime_version == "2.2"
    assert section.round6 is not None and section.round6.publication == "anti_demo_pub"
    with pytest.raises(ValidationError, match="pattern"):
        GcpSparkLaneSeal.model_validate(spark_lane(job_file="s3://bucket/round4_upsert.py"))
    with pytest.raises(ValidationError, match="pattern"):
        GcpDatastreamLaneSeal.model_validate(datastream_lane(history_table="two.parts"))


def round5(**overrides: Any) -> dict[str, Any]:
    values: dict[str, Any] = {
        "lakebase_direct_host": "ep-r5.database.us-west1.gcp.databricks.com",
        "lakebase_pooled_host": "ep-r5-pooler.database.us-west1.gcp.databricks.com",
        "cluster": "r5-src", "instance": "r5-src-primary", "instance_private_ip": "10.20.0.5",
        "lakebase_runner_vm": "anti-demo-test-r5-runner-1",
        "competitor_runner_vm": "anti-demo-test-r5-runner-2",
        "runner_machine_type": "c3-highcpu-8", "runner_service_account": account("runner"),
        "runner_egress_ip": "203.0.113.5",
        "lakebase_control_topic": "anti-demo-test-r5-control-lakebase",
        "competitor_control_topic": "anti-demo-test-r5-control-alloydb",
        "lakebase_control_subscription": "anti-demo-test-r5-control-lakebase-sub",
        "competitor_control_subscription": "anti-demo-test-r5-control-alloydb-sub",
        "lakebase_control_secret": "anti-demo-test-r5-lakebase-dsn",
        "competitor_control_secret": "anti-demo-test-r5-alloydb-dsn",
        "competitor_master_secret": "anti-demo-test-r5-alloydb-master",
        "network_sha256": "d" * 64, "runner_harness_sha256": "e" * 64,
        "gcp_runner_sha256": "f" * 64, "trust_bundle_sha256": "1" * 64,
        "runner_public_key_sha256": "2" * 64, "competitor_runner_public_key_sha256": "3" * 64,
        "lakebase_credential_sha256": "4" * 64, "lakebase_observer_credential_sha256": "5" * 64,
        "competitor_credential_sha256": "6" * 64,
        "competitor_observer_credential_sha256": "7" * 64, "baseline_sha256": "b" * 64,
        "contract_sha256": "c" * 64, "config_sha256": "a" * 64,
        "sealed_at": datetime(2026, 11, 9, 20, 0, tzinfo=UTC),
    }
    values.update(overrides)
    return values


def test_round_fives_seal_needs_two_distinct_runners_topics_and_secrets() -> None:
    sealed = Round5GcpResources.model_validate(round5())
    assert sealed.factory_ready and sealed.runner_machine_type == "c3-highcpu-8"
    for twin in ("competitor_runner_vm", "competitor_control_topic",
                 "competitor_control_subscription", "competitor_control_secret"):
        lakebase_value = round5()[twin.replace("competitor", "lakebase")]
        with pytest.raises(ValidationError, match="two distinct runners"):
            Round5GcpResources.model_validate(round5(**{twin: lakebase_value}))
    with pytest.raises(ValidationError, match="not an IPv4 address"):
        Round5GcpResources.model_validate(round5(runner_egress_ip="2001:db8::1"))
