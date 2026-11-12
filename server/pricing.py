from __future__ import annotations

from dataclasses import dataclass
from datetime import UTC, datetime
from decimal import Decimal
from math import isfinite
from typing import Literal

from .capacity import AZURE_ROUND5_RUNNER_SIZE, GCP_ROUND5_RUNNER_SIZE, RDS_INSTANCE_CLASS
from .home_cloud import by_cloud
from .models import (
    CompetitorId,
    CostLineItem,
    CostReceiptSnapshot,
    RoundId,
    aws_lane,
    competitor_cloud,
)

REGION = "us-west-2"
DBRICKS_AS_OF = datetime(2026, 8, 20, 3, 45, 20, tzinfo=UTC)
AWS_RDS_AS_OF = datetime(2026, 8, 18, 0, 11, 58, tzinfo=UTC)
AWS_EC2_AS_OF = datetime(2026, 8, 19, 16, 58, 43, tzinfo=UTC)
AWS_VPC_AS_OF = datetime(2026, 7, 24, 15, 42, 25, tzinfo=UTC)
AWS_SECRETS_AS_OF = datetime(2025, 8, 28, 15, 38, 4, tzinfo=UTC)
AWS_PROXY_AS_OF = AWS_RDS_AS_OF
#: The published list rate, read for the v1.1 design on this date, not a Price List capture.
AWS_GLUE_AS_OF = datetime(2026, 9, 28, tzinfo=UTC)

DBRICKS_PRICES = "system.billing.list_prices pricing.effective_list.default; normal pricing.default"
AWS_RDS_PRICES = (
    "AWS Price List API · AmazonRDS · OnDemand · us-west-2 · "
    "https://pricing.us-east-1.amazonaws.com/offers/v1.0/aws/AmazonRDS/current/us-west-2/index.json"
)
AWS_RDS_CROSS_AZ_PRICES = (
    f"{AWS_RDS_PRICES} · EC2 bytes sent + received counted once; no RDS-side duplicate"
)
AWS_EC2_PRICES = "AWS Price List API · AmazonEC2/AmazonVPC · OnDemand · us-west-2"
AWS_VPC_PRICES = (
    "AWS Price List API · AmazonVPC · OnDemand · us-west-2 · "
    "https://pricing.us-east-1.amazonaws.com/offers/v1.0/aws/AmazonVPC/current/us-west-2/index.json"
)
AWS_SECRETS_PRICES = "AWS Price List API · AWSSecretsManager · OnDemand · us-west-2"
AWS_PROXY_PRICES = "Amazon RDS Proxy pricing · us-west-2 · per ACU/vCPU-hour · 10-minute minimum"
AWS_GLUE_PRICES = (
    "AWS Glue pricing · Spark job DPU-hour · us-west-2 · per second, 1-minute minimum"
)
ROUND4_GLUE_DPU_HOUR_USD = 0.44
#: Read from the AWS Price List API for Round 6's lane on this date.
AWS_DMS_AS_OF = datetime(2026, 9, 29, tzinfo=UTC)
AWS_DMS_PRICES = (
    "AWS Price List API · AWSDatabaseMigrationSvc · OnDemand · us-west-2 · "
    "SKU X2XEG8FG4898H6YD (dms.t3.small, Single-AZ)"
)
#: The same rate as `cost_model.RateCard.dms_t3_small_hour`, which a test holds it to.
ROUND6_DMS_INSTANCE_HOUR_USD = 0.036
#: Round 5's two resident runners, as `cost_model` prices them (a test holds the rate to
#: `RateCard.ec2_c7i_2xlarge_hour` and the count to `InstallationShape.runner_instances`).
ROUND5_RUNNER_INSTANCE_HOUR_USD = 0.357
ROUND5_RUNNER_INSTANCES = 2
#: A month's hours, as `cost_model` bills a month.
_HOURS_PER_MONTH = 730.0

RDS_PROXY_UNIT_RATE_USD = 0.015
RDS_PROXY_MINIMUM_SECONDS = 600.0

# The RDS instance class every AWS lane runs is chosen once, in
# server/capacity.py, because that one choice has to move the provisioned box,
# the on-screen capacity disclosure, the `capacity_parity` doctor check and the
# price together. Pricing reads it rather than restating it, so a resize cannot
# change the box and leave the rate behind.
CONFIGURED_RDS_INSTANCE_CLASS = RDS_INSTANCE_CLASS


@dataclass(frozen=True, slots=True)
class RdsInstancePrice:
    """One on-demand instance-hour rate, with the AWS SKU that establishes it."""

    usd_per_hour: Decimal
    sku: str


# Single-AZ PostgreSQL on-demand rates, read from the us-west-2 Price List API
# region file `AWS_RDS_PRICES` already cites. Like every AWS figure in this
# project these are rate-card derived rather than invoice-verified:
# `ce:GetCostAndUsage` is denied to this installation and is not being pursued,
# so no AWS number here has been reconciled against a bill.
#
# Every class server/capacity.py is willing to approve appears here, and
# tests/test_cost_model.py asserts the two tables cover the same set, so a class
# that capacity parity would accept can never be one that cost cannot price.
RDS_INSTANCE_HOUR_PRICES: dict[str, RdsInstancePrice] = {
    "db.t4g.micro": RdsInstancePrice(Decimal("0.016"), "CT79XNCJJGH56FA8"),
    "db.t4g.small": RdsInstancePrice(Decimal("0.032"), "VNDRBDV7GJ67Z9MK"),
    "db.t4g.medium": RdsInstancePrice(Decimal("0.065"), "N2BHMKBGM78G338C"),
    "db.t4g.large": RdsInstancePrice(Decimal("0.129"), "QV6898M6ZB978GWA"),
    "db.m6g.large": RdsInstancePrice(Decimal("0.159"), "U83W4JXPWDSWZ252"),
}


class UnknownRdsInstanceClassError(LookupError):
    """Raised when a configured instance class has no published rate here.

    Deliberately fatal rather than defaulted. A plausible-looking rate applied to
    the wrong box puts a wrong dollar figure in front of a customer, which is the
    one failure this project cannot absorb; refusing to price is recoverable.
    """


def rds_instance_price(instance_class: str) -> RdsInstancePrice:
    """The published rate for one class, or a loud failure."""

    try:
        return RDS_INSTANCE_HOUR_PRICES[instance_class]
    except KeyError:
        known = ", ".join(sorted(RDS_INSTANCE_HOUR_PRICES))
        raise UnknownRdsInstanceClassError(
            f"no published instance-hour rate for RDS instance class {instance_class!r}; "
            f"add it to RDS_INSTANCE_HOUR_PRICES in server/pricing.py together with the "
            f"AWS SKU it was read from (priced classes: {known})"
        ) from None


def rds_instance_hour_usd(instance_class: str) -> Decimal:
    return rds_instance_price(instance_class).usd_per_hour


def rds_instance_compute_source(instance_class: str) -> str:
    """The rate-card citation for one class, naming the SKU it was read from."""

    return f"{AWS_RDS_PRICES} · SKU {rds_instance_price(instance_class).sku}"


LaneId = Literal["lakebase", "competitor", "shared"]
Cadence = Literal["bout", "hour", "month", "usage"]
CostStatus = Literal["estimate", "usage_pending", "selection_required"]
RateBasis = Literal["standard_list", "current_promotion"]
CostScope = Literal[
    "bout_estimate",
    "required_monthly_carrying_cost",
    "installation_overhead",
]
Confidence = Literal["high", "medium", "low", "pending"]
QuantityMethod = Literal[
    "rate_card_pending",
    "exact_session_window",
    "result_evidence",
    "provider_reconciliation",
    "selected_configuration",
    "selection_required",
]
ReconciliationStatus = Literal[
    "estimate",
    "pending",
    "reconciled",
    "estimate_only",
    "posted_partial",
    "posted_through_window",
    "corrected",
    "selection_required",
    "attribution_ambiguous",
    "unavailable",
]

DELAYED_DATABRICKS_USAGE = (
    "Databricks system.billing.usage delayed provider reconciliation; "
    "attribute by exact project/branch/endpoint metadata and usage interval"
)
DELTA_STORAGE_USAGE = (
    "Direct table-size observation or system.storage.table_metrics_history when populated; "
    "never infer bytes from row count"
)


def calculate_rds_proxy_cost(
    competitor_id: CompetitorId,
    billable_seconds: float,
) -> tuple[float, float]:
    """Return the capacity-hour quantity and cost for an RDS Proxy lifetime."""
    if not isfinite(billable_seconds) or billable_seconds < 0:
        raise ValueError("RDS Proxy billable seconds must be a finite non-negative value")
    capacity = 8.0 if aws_lane(competitor_id) == "aurora" else 2.0
    priced_seconds = max(RDS_PROXY_MINIMUM_SECONDS, billable_seconds)
    quantity = capacity * priced_seconds / 3600.0
    # Preserve the provider formula's operation order so exact floor examples
    # serialize cleanly as 0.02 / 0.005 instead of binary-float artifacts.
    # Normalize the finite decimal rate result before it crosses the JSON boundary.
    # Without this, a real 1,296-second Aurora lifetime serializes as
    # 0.043199999999999995 instead of the auditable $0.043200 result.
    return round(quantity, 12), round(
        RDS_PROXY_UNIT_RATE_USD * capacity * priced_seconds / 3600.0,
        12,
    )


def _line(
    lane_id: LaneId,
    component: str,
    unit: str,
    rate: float | None,
    source: str,
    source_as_of: datetime,
    *,
    quantity: float | None = None,
    subtotal: float | None = None,
    reference_list_rate: float | None = None,
    rate_basis: RateBasis = "standard_list",
    cadence: Cadence = "usage",
    status: CostStatus = "usage_pending",
    scope: CostScope = "bout_estimate",
    confidence: Confidence = "pending",
    quantity_method: QuantityMethod = "rate_card_pending",
    reconciliation_status: ReconciliationStatus = "pending",
) -> CostLineItem:
    return CostLineItem(
        lane_id=lane_id,
        component=component,
        quantity=quantity,
        unit=unit,
        unit_rate_usd=rate,
        reference_list_unit_rate_usd=reference_list_rate,
        subtotal_usd=subtotal,
        rate_basis=rate_basis,
        cadence=cadence,
        status=status,
        scope=scope,
        confidence=confidence,
        quantity_method=quantity_method,
        reconciliation_status=reconciliation_status,
        source=source,
        source_as_of=source_as_of,
    )


def _lakebase_database_lines() -> list[CostLineItem]:
    return [
        _line(
            "lakebase",
            "Lakebase compute",
            "DBU",
            0.26,
            DBRICKS_PRICES,
            DBRICKS_AS_OF,
            reference_list_rate=0.52,
            rate_basis="current_promotion",
        ),
        _line(
            "lakebase",
            "Lakebase database, PITR, and snapshot storage",
            "DSU",
            0.023,
            DBRICKS_PRICES,
            DBRICKS_AS_OF,
            scope="required_monthly_carrying_cost",
        ),
    ]


def _aws_database_lines(competitor_id: CompetitorId) -> list[CostLineItem]:
    if aws_lane(competitor_id) == "aurora":
        lines = [
            _line(
                "competitor",
                "Aurora Serverless v2 compute",
                "ACU-hour",
                0.12,
                AWS_RDS_PRICES,
                AWS_RDS_AS_OF,
            ),
            _line(
                "competitor",
                "Aurora database storage",
                "GB-month",
                0.10,
                AWS_RDS_PRICES,
                AWS_RDS_AS_OF,
                scope="required_monthly_carrying_cost",
            ),
            _line(
                "competitor",
                "Aurora standard I/O",
                "million requests",
                0.20,
                AWS_RDS_PRICES,
                AWS_RDS_AS_OF,
            ),
            _line(
                "competitor",
                "Aurora backup storage above free allocation",
                "GB-month",
                0.021,
                AWS_RDS_PRICES,
                AWS_RDS_AS_OF,
                scope="required_monthly_carrying_cost",
            ),
        ]
    else:
        lines = [
            _line(
                "competitor",
                f"RDS PostgreSQL {CONFIGURED_RDS_INSTANCE_CLASS} compute",
                "instance-hour",
                float(rds_instance_hour_usd(CONFIGURED_RDS_INSTANCE_CLASS)),
                rds_instance_compute_source(CONFIGURED_RDS_INSTANCE_CLASS),
                AWS_RDS_AS_OF,
                cadence="month",
                scope="required_monthly_carrying_cost",
            ),
            _line(
                "competitor",
                "RDS PostgreSQL gp3 storage",
                "GB-month",
                0.115,
                AWS_RDS_PRICES,
                AWS_RDS_AS_OF,
                quantity=20,
                subtotal=2.30,
                cadence="month",
                status="estimate",
                scope="required_monthly_carrying_cost",
                confidence="high",
                quantity_method="selected_configuration",
                reconciliation_status="estimate",
            ),
            _line(
                "competitor",
                "RDS backup storage above free allocation",
                "GB-month",
                0.095,
                AWS_RDS_PRICES,
                AWS_RDS_AS_OF,
                scope="required_monthly_carrying_cost",
            ),
        ]
    lines.extend(
        [
            _line(
                "competitor",
                "AWS-managed database credential",
                "secret-month",
                0.40,
                AWS_SECRETS_PRICES,
                AWS_SECRETS_AS_OF,
                quantity=1,
                subtotal=0.40,
                cadence="month",
                status="estimate",
                scope="required_monthly_carrying_cost",
                confidence="high",
                quantity_method="selected_configuration",
                reconciliation_status="estimate",
            ),
            _line(
                "competitor",
                "Database public IPv4",
                "address-hour",
                0.005,
                AWS_VPC_PRICES,
                AWS_VPC_AS_OF,
                cadence="month",
                scope="required_monthly_carrying_cost",
            ),
        ]
    )
    return lines


def _ephemeral_artifact_lines(
    round_id: RoundId,
    competitor_id: CompetitorId,
) -> list[CostLineItem]:
    purpose = (
        "isolated branch" if round_id == RoundId.MAKE_SCHEMA_CHANGE_SAFELY else "recovery branch"
    )
    lines = [
        _line(
            "lakebase",
            f"Lakebase temporary {purpose} compute",
            "DBU",
            0.26,
            DBRICKS_PRICES,
            DBRICKS_AS_OF,
            reference_list_rate=0.52,
            rate_basis="current_promotion",
        ),
        _line(
            "lakebase",
            f"Lakebase temporary {purpose} storage",
            "DSU",
            0.023,
            DBRICKS_PRICES,
            DBRICKS_AS_OF,
        ),
    ]
    aws_purpose = (
        "isolated clone" if round_id == RoundId.MAKE_SCHEMA_CHANGE_SAFELY else "PITR restore"
    )
    if aws_lane(competitor_id) == "aurora":
        lines.extend(
            [
                _line(
                    "competitor",
                    f"Aurora temporary {aws_purpose} compute",
                    "ACU-hour",
                    0.12,
                    AWS_RDS_PRICES,
                    AWS_RDS_AS_OF,
                ),
                _line(
                    "competitor",
                    f"Aurora temporary {aws_purpose} storage",
                    "GB-month",
                    0.10,
                    AWS_RDS_PRICES,
                    AWS_RDS_AS_OF,
                ),
                _line(
                    "competitor",
                    f"Aurora temporary {aws_purpose} I/O",
                    "million requests",
                    0.20,
                    AWS_RDS_PRICES,
                    AWS_RDS_AS_OF,
                ),
            ]
        )
    else:
        lines.extend(
            [
                _line(
                    "competitor",
                    # RestoreDBInstanceToPointInTime is called with the source
                    # instance's own DBInstanceClass, so the restore is billed at
                    # the same class as the baseline box it was cloned from.
                    f"RDS PostgreSQL temporary {aws_purpose} compute",
                    "instance-hour",
                    float(rds_instance_hour_usd(CONFIGURED_RDS_INSTANCE_CLASS)),
                    rds_instance_compute_source(CONFIGURED_RDS_INSTANCE_CLASS),
                    AWS_RDS_AS_OF,
                ),
                _line(
                    "competitor",
                    f"RDS PostgreSQL temporary {aws_purpose} gp3 storage",
                    "GB-month",
                    0.115,
                    AWS_RDS_PRICES,
                    AWS_RDS_AS_OF,
                ),
            ]
        )
    lines.append(
        _line(
            "competitor",
            f"Temporary {aws_purpose} public IPv4",
            "address-hour",
            0.005,
            AWS_VPC_PRICES,
            AWS_VPC_AS_OF,
        )
    )
    return lines


def _databricks_pipeline_lines(round_id: RoundId) -> list[CostLineItem]:
    if round_id == RoundId.PUT_MODEL_SCORE_IN_APP:
        native_component = "Lakeflow Connect managed sync compute"
        delta_component = "Delta model-score table storage"
    else:
        native_component = "Lakebase native CDF change-feed processing"
        delta_component = "Delta live-orders table storage"
    return [
        _line(
            "lakebase",
            native_component,
            "provider billing unit",
            None,
            DELAYED_DATABRICKS_USAGE,
            DBRICKS_AS_OF,
        ),
        _line(
            "lakebase",
            "Databricks SQL warehouse query compute",
            "DBU",
            None,
            DELAYED_DATABRICKS_USAGE,
            DBRICKS_AS_OF,
        ),
        _line(
            "lakebase",
            delta_component,
            "GB-month",
            None,
            DELTA_STORAGE_USAGE,
            DBRICKS_AS_OF,
        ),
    ]


def _round_four_glue_lines() -> list[CostLineItem]:
    """Round 4's AWS lane, where it is installed: the Glue job that carries the change.

    Its rate is the published one; its quantity is the seconds the run consumed
    resources, which Glue reports only once the run has stopped, after the bout
    settles, so it stays pending here rather than being read off a clock.
    """

    return [
        _line(
            "competitor",
            "AWS Glue job · 2 DPU (G.1X × 2) · billed seconds pending",
            "DPU-hour",
            ROUND4_GLUE_DPU_HOUR_USD,
            AWS_GLUE_PRICES,
            AWS_GLUE_AS_OF,
        ),
    ]


def _round_six_aws_lines() -> list[CostLineItem]:
    """Round 6's AWS lane, where it is installed: DMS captures the change and Glue appends it.

    The replication instance stands, so it is monthly carrying cost whether or not a bout
    runs, and its quantity is its configuration: every hour of the month. The DMS task
    bills nothing beyond it. The Glue job's quantity is the seconds its run consumed, which
    Glue reports only once the run has stopped, after the bout settles, so it stays pending
    here, as Round 4's does.
    """

    return [
        _line(
            "competitor",
            "AWS DMS replication instance · dms.t3.small · stands whether or not its tasks run",
            "instance-hour",
            ROUND6_DMS_INSTANCE_HOUR_USD,
            AWS_DMS_PRICES,
            AWS_DMS_AS_OF,
            quantity=_HOURS_PER_MONTH,
            subtotal=round(ROUND6_DMS_INSTANCE_HOUR_USD * _HOURS_PER_MONTH, 12),
            cadence="month",
            status="estimate",
            scope="required_monthly_carrying_cost",
            confidence="high",
            quantity_method="selected_configuration",
            reconciliation_status="estimate",
        ),
        _line(
            "competitor",
            "AWS Glue job · 2 DPU (G.1X × 2) · billed seconds pending",
            "DPU-hour",
            ROUND4_GLUE_DPU_HOUR_USD,
            AWS_GLUE_PRICES,
            AWS_GLUE_AS_OF,
        ),
    ]


def _external_stack_lines(round_id: RoundId) -> list[CostLineItem]:
    product = (
        "Required external reverse-ETL product"
        if round_id == RoundId.PUT_MODEL_SCORE_IN_APP
        else "Required external CDC-to-Delta stack"
    )
    source = "Select a product and published plan before pricing this required layer"
    return [
        _line(
            "competitor",
            product,
            "vendor billing unit",
            None,
            source,
            DBRICKS_AS_OF,
            status="selection_required",
            scope="required_monthly_carrying_cost",
            confidence="pending",
            quantity_method="selection_required",
            reconciliation_status="selection_required",
        ),
        _line(
            "competitor",
            f"{product} installation and configuration",
            "engineering-hour",
            None,
            "Select the product and implementation plan before estimating installation effort",
            DBRICKS_AS_OF,
            status="selection_required",
            scope="installation_overhead",
            confidence="pending",
            quantity_method="selection_required",
            reconciliation_status="selection_required",
        ),
    ]


def _round_five_lines(competitor_id: CompetitorId) -> list[CostLineItem]:
    aurora = aws_lane(competitor_id) == "aurora"
    proxy_target = "Aurora Serverless v2 · 8 ACU" if aurora else "provisioned RDS · 2 vCPU"
    proxy_unit = "ACU-hour" if aurora else "vCPU-hour"
    proxy_component = (
        f"RDS Proxy · {proxy_target} · published 10-minute minimum applies; "
        "provider lifetime pending"
    )
    return [
        _line(
            "competitor",
            "Cross-AZ runner ↔ database transfer",
            "GB",
            0.01,
            AWS_RDS_CROSS_AZ_PRICES,
            AWS_RDS_AS_OF,
        ),
        _line(
            "competitor",
            proxy_component,
            proxy_unit,
            RDS_PROXY_UNIT_RATE_USD,
            AWS_PROXY_PRICES,
            AWS_PROXY_AS_OF,
        ),
        _line(
            "competitor",
            "RDS Proxy credential in Secrets Manager",
            "secret-month",
            0.40,
            AWS_SECRETS_PRICES,
            AWS_SECRETS_AS_OF,
        ),
        _line(
            "competitor",
            "Secrets Manager API requests",
            "10,000 requests",
            0.05,
            AWS_SECRETS_PRICES,
            AWS_SECRETS_AS_OF,
        ),
        # The two resident runners, one per lane. These lines still described the
        # single m6i.large runner (at m6i.xlarge's $0.192) the two-runner seal replaced.
        _line(
            "shared",
            "Two isolated c7i.2xlarge runners",
            "instance-hour",
            ROUND5_RUNNER_INSTANCE_HOUR_USD,
            AWS_EC2_PRICES,
            AWS_EC2_AS_OF,
            cadence="month",
            scope="installation_overhead",
        ),
        _line(
            "shared",
            "Two isolated runner gp3 root volumes",
            "GB-month",
            0.08,
            AWS_EC2_PRICES,
            AWS_EC2_AS_OF,
            quantity=20 * ROUND5_RUNNER_INSTANCES,
            subtotal=round(0.08 * 20 * ROUND5_RUNNER_INSTANCES, 12),
            cadence="month",
            status="estimate",
            scope="installation_overhead",
            confidence="high",
            quantity_method="selected_configuration",
            reconciliation_status="estimate",
        ),
        _line(
            "shared",
            "Two isolated runner public IPv4 addresses",
            "address-hour",
            0.005,
            AWS_VPC_PRICES,
            AWS_VPC_AS_OF,
            cadence="month",
            scope="installation_overhead",
        ),
    ]


def _known_total(lines: list[CostLineItem], scope: CostScope) -> float | None:
    subtotals = [
        line.subtotal_usd for line in lines if line.scope == scope and line.subtotal_usd is not None
    ]
    return round(sum(subtotals), 12) if subtotals else None


def _receipt(lines: list[CostLineItem]) -> CostReceiptSnapshot:
    for line in lines:
        if line.subtotal_usd is not None and line.original_estimate_usd is None:
            line.original_estimate_usd = line.subtotal_usd
        if line.reconciliation_status in {"estimate", "pending"}:
            line.reconciliation_status = "estimate_only"
    known_bout_estimate = _known_total(lines, "bout_estimate")
    return CostReceiptSnapshot(
        region=REGION,
        lines=lines,
        reconciliation_status="estimate_only",
        original_estimate_usd=known_bout_estimate,
        known_bout_estimate_usd=known_bout_estimate,
        known_monthly_carrying_cost_usd=_known_total(lines, "required_monthly_carrying_cost"),
        known_installation_overhead_usd=_known_total(lines, "installation_overhead"),
        note=(
            "Immediate estimate, not an invoice. Bout estimate includes only known incremental "
            "usage or temporary artifacts caused by this bout; required monthly carrying cost "
            "and installation overhead are shown separately and never added to it. Null quantity "
            "means pending evidence, not zero cost. Lakebase compute uses the published $0.26/DBU "
            "promotion against the normal $0.52/DBU list rate; storage remains $0.023/DSU. "
            "Databricks system billing and AWS billed usage arrive after the bout, so later "
            "provider reconciliation must retain its exact usage watermark."
        ),
    )


#: The Azure edition's list rates, the same in westus2 and eastus2 (Azure Retail Prices API, read
#: for the design on 2026-10-19). Lakebase's own rate on Azure Databricks is the workspace's
#: `system.billing.list_prices`, which this receipt hasn't read, so its Lakebase lines say so
#: rather than borrow the AWS rate.
AZURE_PRICES_AS_OF = datetime(2026, 10, 19, tzinfo=UTC)
AZURE_PRICES = "Azure Retail Prices API · westus2 · pay as you go"
AZURE_LAKEBASE_PRICES = "system.billing.list_prices on this Azure Databricks workspace (not read)"
AZURE_B2S_HOUR_USD = 0.068
AZURE_D2DS_V5_HOUR_USD = 0.178
AZURE_STORAGE_GB_MONTH_USD = 0.115
AZURE_SERVER_STORAGE_GB = 32.0
AZURE_DATA_FLOW_VCORE_HOUR_USD = 0.2572
#: Round 5's runner overhead on Azure (Retail Prices API, read 2026-10-20): two D8ls v7 (Linux),
#: their Standard HDD S4 OS disks, the NAT gateway they leave by and its public address, and the
#: Service Bus Standard namespace their control queues are in.
AZURE_ROUND5_RUNNER_HOUR_USD = 0.469
AZURE_S4_DISK_MONTH_USD = 1.536
AZURE_NAT_GATEWAY_HOUR_USD = 0.045
AZURE_PUBLIC_IP_HOUR_USD = 0.005
AZURE_SERVICE_BUS_STANDARD_MONTH_USD = 10.0
AZURE_ROUND5_RUNNERS = 2


def _azure_cost_receipt(round_id: RoundId) -> CostReceiptSnapshot:
    """The Azure edition's receipt: its own server, copies and data flows at Azure's list rates."""

    lines = [
        _line("lakebase", "Lakebase compute", "DBU", None, AZURE_LAKEBASE_PRICES,
              AZURE_PRICES_AS_OF),
        _line("lakebase", "Lakebase database, PITR, and snapshot storage", "DSU", None,
              AZURE_LAKEBASE_PRICES, AZURE_PRICES_AS_OF, scope="required_monthly_carrying_cost"),
    ]
    if round_id != RoundId.WAKE_IDLE_APP:  # Round 1 stands no Azure server up (design 6.1)
        size, rate = (
            ("D2ds_v5", AZURE_D2DS_V5_HOUR_USD)
            if round_id == RoundId.SURVIVE_CONNECTION_SPIKE
            else ("B2s", AZURE_B2S_HOUR_USD)
        )
        lines.append(_line(
            "competitor", f"Azure Database for PostgreSQL Flexible Server {size} compute",
            "server-hour", rate, AZURE_PRICES, AZURE_PRICES_AS_OF, cadence="hour",
            status="estimate", scope="required_monthly_carrying_cost", confidence="high",
            quantity_method="selected_configuration"))
        storage = AZURE_SERVER_STORAGE_GB * AZURE_STORAGE_GB_MONTH_USD
        lines.append(_line(
            "competitor", "Azure Database for PostgreSQL storage", "GB-month",
            AZURE_STORAGE_GB_MONTH_USD, AZURE_PRICES, AZURE_PRICES_AS_OF,
            quantity=AZURE_SERVER_STORAGE_GB, subtotal=round(storage, 6), cadence="month",
            status="estimate", scope="required_monthly_carrying_cost", confidence="high",
            quantity_method="selected_configuration"))
    if round_id in {RoundId.MAKE_SCHEMA_CHANGE_SAFELY, RoundId.RECOVER_DELETED_ORDER}:
        purpose = ("isolated copy" if round_id == RoundId.MAKE_SCHEMA_CHANGE_SAFELY
                   else "point-in-time restore")
        lines.append(_line(
            "competitor", f"Azure PostgreSQL temporary {purpose} (B2s)", "server-hour",
            AZURE_B2S_HOUR_USD, AZURE_PRICES, AZURE_PRICES_AS_OF, cadence="hour"))
    if round_id in {RoundId.PUT_MODEL_SCORE_IN_APP, RoundId.ANALYZE_LIVE_ORDERS}:
        lines.append(_line(
            "competitor", "Azure Data Factory data flow (General Purpose, 8 vCores)",
            "vCore-hour", AZURE_DATA_FLOW_VCORE_HOUR_USD, AZURE_PRICES, AZURE_PRICES_AS_OF))
    if round_id == RoundId.SURVIVE_CONNECTION_SPIKE:
        # The two resident runners, one per lane, and what they stand on, as AWS's receipt
        # lists its own: installation overhead, never part of a bout's estimate.
        lines.extend([
            _line("shared", f"Two isolated {AZURE_ROUND5_RUNNER_SIZE} runners", "instance-hour",
                  AZURE_ROUND5_RUNNER_HOUR_USD, AZURE_PRICES, AZURE_PRICES_AS_OF, cadence="month",
                  scope="installation_overhead"),
            _line("shared", "Two isolated runner Standard HDD S4 OS disks", "disk-month",
                  AZURE_S4_DISK_MONTH_USD, AZURE_PRICES, AZURE_PRICES_AS_OF,
                  quantity=float(AZURE_ROUND5_RUNNERS),
                  subtotal=round(AZURE_S4_DISK_MONTH_USD * AZURE_ROUND5_RUNNERS, 12),
                  cadence="month", status="estimate", scope="installation_overhead",
                  confidence="high", quantity_method="selected_configuration"),
            _line("shared", "Runner NAT gateway", "gateway-hour", AZURE_NAT_GATEWAY_HOUR_USD,
                  AZURE_PRICES, AZURE_PRICES_AS_OF, cadence="month",
                  scope="installation_overhead"),
            _line("shared", "Runner NAT public IPv4 address", "address-hour",
                  AZURE_PUBLIC_IP_HOUR_USD, AZURE_PRICES, AZURE_PRICES_AS_OF, cadence="month",
                  scope="installation_overhead"),
            _line("shared", "Service Bus Standard namespace (the runners' control queues)",
                  "namespace-month", AZURE_SERVICE_BUS_STANDARD_MONTH_USD, AZURE_PRICES,
                  AZURE_PRICES_AS_OF, quantity=1.0,
                  subtotal=AZURE_SERVICE_BUS_STANDARD_MONTH_USD, cadence="month",
                  status="estimate", scope="installation_overhead", confidence="high",
                  quantity_method="selected_configuration"),
        ])
    receipt = _receipt(lines)
    return receipt.model_copy(update={
        "region": "westus2",
        "note": (
            "Immediate estimate, not an invoice. Azure's rates are its published list prices; "
            "Lakebase's Azure rate is this workspace's own list price, not read here, so its "
            "lines are pending rather than priced at another cloud's rate. Null quantity means "
            "pending evidence, not zero cost. Required monthly carrying cost is shown separately "
            "and never added to the bout estimate."
        ),
    })


#: The GCP edition's list rates (Google Cloud's `us-central1` on-demand list, the same in
#: us-west1, read for the GCP design on 2026-11-09). AlloyDB's compute rates were confirmed against
#: the pricing page; storage, Serverless Spark and Datastream are the design's readings, which its
#: billing sample (S-G9) checks against a real bill, so their lines carry medium confidence.
#: Lakebase's own rate on Databricks on Google Cloud is the workspace's
#: `system.billing.list_prices`, which this receipt hasn't read, so its Lakebase lines say so rather
#: than borrow the AWS rate.
GCP_PRICES_AS_OF = datetime(2026, 11, 9, tzinfo=UTC)
GCP_PRICES = "Google Cloud pricing pages · us-west1 · on-demand list"
GCP_LAKEBASE_PRICES = (
    "system.billing.list_prices on this Databricks on Google Cloud workspace (not read)"
)
ALLOYDB_VCPU_HOUR_USD = 0.06608
ALLOYDB_GIB_HOUR_USD = 0.0112
#: Every round's primary: AlloyDB's smallest production shape, a basic 2 vCPU / 16 GiB.
ALLOYDB_PRIMARY_VCPUS = 2
ALLOYDB_PRIMARY_GIB = 16
ALLOYDB_PRIMARY_HOUR_USD = round(
    ALLOYDB_PRIMARY_VCPUS * ALLOYDB_VCPU_HOUR_USD + ALLOYDB_PRIMARY_GIB * ALLOYDB_GIB_HOUR_USD, 5
)
ALLOYDB_STORAGE_GIB_MONTH_USD = 0.30
ALLOYDB_CLUSTER_STORAGE_GIB = 10.0
SPARK_DCU_HOUR_USD = 0.060
DATASTREAM_GIB_USD = 2.00
#: Round 5's runner overhead on GCP. The two runners (`capacity.GCP_ROUND5_RUNNER_SIZE`, infra/gcp's
#: `runner_machine_type`) and each one's boot disk, 20 GiB of `pd-balanced` (infra/gcp's
#: round5_runners.tf), are priced at on-demand list rates read off Google's own pricing pages on
#: 2026-11-11, the same in us-west1, where the runners stand, and in us-central1: c3-highcpu-8 at
#: $0.340208 an hour, its "Default" consumption model on Compute Engine's general-purpose machine
#: page, and balanced provisioned space at $0.10 a GiB-month on its disk pricing page. Their
#: Ubuntu LTS image carries no license charge (the page charges for Ubuntu Pro only). The Cloud
#: NAT they leave by and its static addresses' rate are the design's readings, at medium
#: confidence; the addresses are infra/gcp's `nat_address_count`, four, each at that rate.
GCP_ROUND5_PRICES_AS_OF = datetime(2026, 11, 11, tzinfo=UTC)
GCP_ROUND5_RUNNER_PRICES = (
    "Google Cloud Compute Engine pricing · us-west1 · on-demand list · "
    "https://cloud.google.com/products/compute/pricing/general-purpose"
)
GCP_ROUND5_DISK_PRICES = (
    "Google Cloud disk pricing · us-west1 · on-demand list · "
    "https://cloud.google.com/compute/disks-image-pricing"
)
GCP_ROUND5_RUNNERS = 2
GCP_ROUND5_RUNNER_HOUR_USD = 0.340208
GCP_BALANCED_DISK_GIB_MONTH_USD = 0.10
GCP_ROUND5_RUNNER_BOOT_DISK_GIB = 20.0
GCP_NAT_VM_HOUR_USD = 0.0014
GCP_STATIC_IP_HOUR_USD = 0.005
#: infra/gcp's `nat_address_count` default: every VM behind the NAT holds 16,384 ports from its
#: start, and four addresses hold that for 15 VMs (infra/gcp/network.tf).
GCP_NAT_ADDRESSES = 4


def _gcp_cost_receipt(round_id: RoundId) -> CostReceiptSnapshot:
    """The GCP edition's receipt: its own cluster, copies and movers at Google's list rates."""

    lines = [
        _line("lakebase", "Lakebase compute", "DBU", None, GCP_LAKEBASE_PRICES, GCP_PRICES_AS_OF),
        _line("lakebase", "Lakebase database, PITR, and snapshot storage", "DSU", None,
              GCP_LAKEBASE_PRICES, GCP_PRICES_AS_OF, scope="required_monthly_carrying_cost"),
    ]
    if round_id != RoundId.WAKE_IDLE_APP:  # Round 1 stands no AlloyDB cluster up (design 6.1)
        lines.append(_line(
            "competitor",
            f"AlloyDB for PostgreSQL primary ({ALLOYDB_PRIMARY_VCPUS} vCPU / "
            f"{ALLOYDB_PRIMARY_GIB} GiB basic) compute",
            "instance-hour", ALLOYDB_PRIMARY_HOUR_USD, GCP_PRICES, GCP_PRICES_AS_OF,
            cadence="hour", status="estimate", scope="required_monthly_carrying_cost",
            confidence="high", quantity_method="selected_configuration"))
        storage = ALLOYDB_CLUSTER_STORAGE_GIB * ALLOYDB_STORAGE_GIB_MONTH_USD
        lines.append(_line(
            "competitor", "AlloyDB for PostgreSQL storage", "GiB-month",
            ALLOYDB_STORAGE_GIB_MONTH_USD, GCP_PRICES, GCP_PRICES_AS_OF,
            quantity=ALLOYDB_CLUSTER_STORAGE_GIB, subtotal=round(storage, 6), cadence="month",
            status="estimate", scope="required_monthly_carrying_cost", confidence="medium",
            quantity_method="selected_configuration"))
    if round_id in {RoundId.MAKE_SCHEMA_CHANGE_SAFELY, RoundId.RECOVER_DELETED_ORDER}:
        purpose = ("isolated copy" if round_id == RoundId.MAKE_SCHEMA_CHANGE_SAFELY
                   else "point-in-time restore")
        lines.append(_line(
            "competitor",
            f"AlloyDB temporary {purpose} ({ALLOYDB_PRIMARY_VCPUS} vCPU / "
            f"{ALLOYDB_PRIMARY_GIB} GiB basic)",
            "instance-hour", ALLOYDB_PRIMARY_HOUR_USD, GCP_PRICES, GCP_PRICES_AS_OF,
            cadence="hour"))
    if round_id in {RoundId.PUT_MODEL_SCORE_IN_APP, RoundId.ANALYZE_LIVE_ORDERS}:
        lines.append(_line(
            "competitor", "Serverless for Apache Spark batch", "DCU-hour", SPARK_DCU_HOUR_USD,
            GCP_PRICES, GCP_PRICES_AS_OF, confidence="medium"))
    if round_id == RoundId.ANALYZE_LIVE_ORDERS:
        lines.append(_line(
            "competitor", "Datastream change data processed", "GiB", DATASTREAM_GIB_USD,
            GCP_PRICES, GCP_PRICES_AS_OF, confidence="medium"))
    if round_id == RoundId.SURVIVE_CONNECTION_SPIKE:
        # The two resident runners, one per lane, and what they stand on, as AWS's and Azure's
        # receipts list their own: installation overhead, never part of a bout's estimate. The
        # runners' line carries their rate with its hours pending, as those receipts' do; their
        # boot disks are their configured size.
        boot_disk_gib = GCP_ROUND5_RUNNER_BOOT_DISK_GIB * GCP_ROUND5_RUNNERS
        lines.extend([
            _line("shared", f"Two isolated {GCP_ROUND5_RUNNER_SIZE} runners", "instance-hour",
                  GCP_ROUND5_RUNNER_HOUR_USD, GCP_ROUND5_RUNNER_PRICES, GCP_ROUND5_PRICES_AS_OF,
                  cadence="month", scope="installation_overhead", confidence="high"),
            _line("shared", "Two isolated runner pd-balanced boot disks", "GiB-month",
                  GCP_BALANCED_DISK_GIB_MONTH_USD, GCP_ROUND5_DISK_PRICES, GCP_ROUND5_PRICES_AS_OF,
                  quantity=boot_disk_gib,
                  subtotal=round(GCP_BALANCED_DISK_GIB_MONTH_USD * boot_disk_gib, 12),
                  cadence="month", status="estimate", scope="installation_overhead",
                  confidence="high", quantity_method="selected_configuration"),
            _line("shared", "Runner Cloud NAT gateway", "VM-hour", GCP_NAT_VM_HOUR_USD,
                  GCP_PRICES, GCP_PRICES_AS_OF, quantity=float(GCP_ROUND5_RUNNERS),
                  cadence="month", scope="installation_overhead", confidence="medium"),
            # The count rides in the name and the hours stay pending, as the runners' line: a
            # quantity here would read as address-hours.
            _line("shared", "Four runner NAT static IPv4 addresses", "address-hour",
                  GCP_STATIC_IP_HOUR_USD, GCP_PRICES, GCP_PRICES_AS_OF, cadence="month",
                  scope="installation_overhead", confidence="medium"),
        ])
    receipt = _receipt(lines)
    return receipt.model_copy(update={
        "region": "us-west1",
        "note": (
            "Immediate estimate, not an invoice. Google Cloud's rates are its published list "
            "prices; Lakebase's rate on Databricks on Google Cloud is this workspace's own list "
            "price, not read here, so its lines are pending rather than priced at another "
            "cloud's rate. Null quantity means pending evidence, not zero cost. Required monthly "
            "carrying cost is shown separately and never added to the bout estimate."
        ),
    })


def build_cost_receipt(
    round_id: RoundId,
    competitor_id: CompetitorId,
    *,
    rds_proxy_billable_seconds: float | None = None,
    round4_aws_lane: bool = False,
    round6_aws_lane: bool = False,
) -> CostReceiptSnapshot:
    """The session's cost receipt.

    ``round4_aws_lane`` is whether this installation races Round 4's AWS Glue lane.
    With it, Round 4 prices its own Aurora or RDS database and the Glue job, like
    any raced round. Without it, Round 4 races Lakebase alone, and the AWS side is
    the reverse-ETL layer a customer would still have to select. ``round6_aws_lane``
    is the same for Round 6's AWS DMS and Glue lane, whose AWS side without it is the
    CDC-to-Delta stack a customer would still have to select.
    """

    other = by_cloud(
        competitor_cloud(competitor_id),
        aws=None,
        azure=_azure_cost_receipt,
        gcp=_gcp_cost_receipt,
    )
    if other is not None:
        return other(round_id)
    lines = _lakebase_database_lines()
    round_four_races_aws = round_id == RoundId.PUT_MODEL_SCORE_IN_APP and round4_aws_lane
    round_six_races_aws = round_id == RoundId.ANALYZE_LIVE_ORDERS and round6_aws_lane
    if (
        round_id not in {RoundId.PUT_MODEL_SCORE_IN_APP, RoundId.ANALYZE_LIVE_ORDERS}
        or round_four_races_aws
        or round_six_races_aws
    ):
        lines.extend(_aws_database_lines(competitor_id))
    if round_id in {RoundId.MAKE_SCHEMA_CHANGE_SAFELY, RoundId.RECOVER_DELETED_ORDER}:
        lines.extend(_ephemeral_artifact_lines(round_id, competitor_id))
    if round_id in {RoundId.PUT_MODEL_SCORE_IN_APP, RoundId.ANALYZE_LIVE_ORDERS}:
        lines.extend(_databricks_pipeline_lines(round_id))
        if round_four_races_aws:
            lines.extend(_round_four_glue_lines())
        elif round_six_races_aws:
            lines.extend(_round_six_aws_lines())
        else:
            lines.extend(_external_stack_lines(round_id))
    if round_id == RoundId.SURVIVE_CONNECTION_SPIKE:
        lines.extend(_round_five_lines(competitor_id))
        if rds_proxy_billable_seconds is not None:
            receipt = _receipt(lines)
            return update_terminal_cost_receipt(
                receipt,
                competitor_id,
                terminal_at=datetime.now(UTC),
                run_started_at=None,
                rds_proxy_created=True,
                rds_proxy_billable_seconds=rds_proxy_billable_seconds,
            )
    return _receipt(lines)


def update_terminal_cost_receipt(
    receipt: CostReceiptSnapshot,
    competitor_id: CompetitorId,
    *,
    terminal_at: datetime,
    run_started_at: datetime | None,
    rds_proxy_created: bool = False,
    rds_proxy_billable_seconds: float | None = None,
) -> CostReceiptSnapshot:
    """Add only quantities proved by terminal session/result evidence.

    Session elapsed time is not a database, runner, storage, network, API, or CUR
    billing quantity, so those lines deliberately remain pending.
    """
    updated = receipt.model_copy(deep=True)
    if not rds_proxy_created:
        return updated
    proxy_line = next(
        (line for line in updated.lines if line.component.startswith("RDS Proxy ·")),
        None,
    )
    if proxy_line is None:
        return updated
    billed_seconds = 0.0 if rds_proxy_billable_seconds is None else rds_proxy_billable_seconds
    quantity, subtotal = calculate_rds_proxy_cost(competitor_id, billed_seconds)
    proxy_line.quantity = quantity
    proxy_line.subtotal_usd = subtotal
    proxy_line.status = "estimate"
    proxy_line.confidence = "high" if rds_proxy_billable_seconds is not None else "medium"
    proxy_line.quantity_method = "result_evidence"
    proxy_line.reconciliation_status = "estimate_only"
    proxy_line.original_estimate_usd = subtotal
    proxy_line.observed_from = run_started_at
    proxy_line.observed_through = terminal_at
    if rds_proxy_billable_seconds is None:
        proxy_line.component = proxy_line.component.replace(
            "published 10-minute minimum applies; provider lifetime pending",
            "published 10-minute minimum evidenced; final provider lifetime pending",
        )
    else:
        proxy_line.component = proxy_line.component.replace(
            "published 10-minute minimum applies; provider lifetime pending",
            "evidenced provider lifetime estimate; billed usage pending",
        )
    updated.known_bout_estimate_usd = _known_total(updated.lines, "bout_estimate")
    updated.original_estimate_usd = updated.known_bout_estimate_usd
    updated.known_monthly_carrying_cost_usd = _known_total(
        updated.lines,
        "required_monthly_carrying_cost",
    )
    updated.known_installation_overhead_usd = _known_total(
        updated.lines,
        "installation_overhead",
    )
    return updated
