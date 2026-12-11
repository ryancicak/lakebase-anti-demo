"""The GCP edition's catalog (GCP design section 12): its competitor, its rounds and its words.

An installation offers its own cloud's competitors only, and the AWS and Azure editions' catalogs
don't change: every default below is compared with the catalog as it was.
"""

from __future__ import annotations

import re
from pathlib import Path

import pytest

from server.catalog import (
    ALLOYDB_SIZING,
    AZURE_COMPETITORS,
    AZURE_ROUNDS,
    COMPETITORS,
    GCP_COMPETITORS,
    GCP_ROUNDS,
    ROUNDS,
    build_presenter_pack,
    catalog,
    competitor_by_id,
    load_personas,
    persona_by_id,
    recommend_round,
    round_by_id,
)
from server.connection_fanin import CONNECT_TIMEOUT_SECONDS, MAX_RETRIES
from server.models import CompetitorId, Corner, RoundId, competitor_cloud

#: Words that name AWS's products, and Azure's. None may reach a GCP room.
AWS_WORDS = re.compile(r"\bAWS\b|Aurora|\bRDS\b|Glue|\bDMS\b|\bS3\b|\bIAM\b|c7i")
AZURE_WORDS = re.compile(r"\bAzure\b|Data Factory|Flexible Server|\bADLS\b|D2ds|B2s")


def _words(model) -> str:
    return model.model_dump_json()


def test_the_competitor_is_named_as_the_design_decides() -> None:
    [alloydb] = GCP_COMPETITORS
    assert (alloydb.id, alloydb.name, alloydb.short_name, alloydb.edition) == (
        CompetitorId.ALLOYDB_POSTGRES, "AlloyDB for PostgreSQL", "AlloyDB",
        "ALLOYDB FOR POSTGRESQL EDITION")
    assert competitor_by_id(CompetitorId.ALLOYDB_POSTGRES) is alloydb
    assert ALLOYDB_SIZING == "AlloyDB 2 vCPU · 16 GiB · basic"


def test_a_gcp_installation_offers_alloydb_alone() -> None:
    offered = catalog(cloud="gcp")
    assert [item.id for item in offered.competitors] == [CompetitorId.ALLOYDB_POSTGRES]
    assert [item.id for item in offered.rounds] == [item.id for item in ROUNDS]
    for item in offered.rounds:
        assert item.competitors == [CompetitorId.ALLOYDB_POSTGRES]


def test_the_other_installations_offer_exactly_what_they_did() -> None:
    assert catalog() == catalog(cloud="aws")
    assert catalog().competitors == COMPETITORS
    assert catalog(cloud="azure").competitors == AZURE_COMPETITORS
    for item in (*ROUNDS, *AZURE_ROUNDS):
        assert CompetitorId.ALLOYDB_POSTGRES not in item.competitors
    assert catalog().personas == list(load_personas())


def test_round_five_is_raced_on_gcp_like_the_other_editions() -> None:
    # No "not raced yet" headline: the pooled path is built, so an unavailable Round 5 reads as
    # the AWS edition's does, and an available one has no headline at all.
    planned = round_by_id(RoundId.SURVIVE_CONNECTION_SPIKE, cloud="gcp")
    assert planned.availability_headline == round_by_id(
        RoundId.SURVIVE_CONNECTION_SPIKE).availability_headline
    raced = round_by_id(RoundId.SURVIVE_CONNECTION_SPIKE, connection_spike_available=True,
                        cloud="gcp")
    assert raced.availability_headline is None
    assert all("not raced" not in _words(item).lower() for item in GCP_ROUNDS)


@pytest.mark.parametrize("item", GCP_ROUNDS, ids=lambda item: item.id.value)
def test_no_gcp_round_names_an_aws_or_azure_product(item) -> None:
    words = _words(item)
    assert AWS_WORDS.search(words) is None, AWS_WORDS.findall(words)
    assert AZURE_WORDS.search(words) is None, AZURE_WORDS.findall(words)


def test_the_gcp_rounds_keep_the_aws_editions_clocks_and_verifiers() -> None:
    for gcp, aws in zip(GCP_ROUNDS, ROUNDS, strict=True):
        assert (gcp.id, gcp.title, gcp.metric_specs, gcp.redo, gcp.comparison_kind) == (
            aws.id, aws.title, aws.metric_specs, aws.redo, aws.comparison_kind)


def test_rounds_four_five_and_six_describe_googles_movers() -> None:
    by_id = {item.id: item for item in GCP_ROUNDS}
    assert "Serverless for Apache Spark" in by_id[RoundId.PUT_MODEL_SCORE_IN_APP].capability
    assert "managed connection pooling" in by_id[RoundId.SURVIVE_CONNECTION_SPIKE].capability
    assert "Datastream" in by_id[RoundId.ANALYZE_LIVE_ORDERS].capability
    # Both lanes race, and the card says the GCP mover cold starts inside its own lane's clock
    # (design 6.4 and 6.6); no field says a lane is missing.
    assert any("Both integrations cold start at the bell" in claim
               for claim in by_id[RoundId.PUT_MODEL_SCORE_IN_APP].non_claims)
    assert any("The Datastream stream and the Spark batch cold start at the bell" in claim
               for claim in by_id[RoundId.ANALYZE_LIVE_ORDERS].non_claims)
    for item in GCP_ROUNDS:
        assert "not installed" not in _words(item), item.id
        assert "not executable" not in _words(item), item.id
    # The pool is an instance setting (design 6.5): one timed update, disclosed, on a 16 GiB
    # primary, with the gate on the lane's runner because the pool is private-only.
    five = by_id[RoundId.SURVIVE_CONNECTION_SPIKE]
    assert any("1 timed instance update" in claim for claim in five.non_claims)
    # Four times, not Azure's twice: Lakebase at 2 CU has about 4 GB (the capacity lane's figure).
    assert any("16 GiB, four times Lakebase's memory" in claim for claim in five.non_claims)
    assert any("run from the lane's runner" in claim for claim in five.non_claims)
    # Decision 3, disclosed on the card: the AlloyDB lane's TLS encrypts and verifies no
    # certificate. The card gives the reason as what was true when the round was built, because
    # it stopped being true of new instances: on 2026-12-09 their direct port began presenting a
    # certificate that chains to the cluster's root CA, which this edition does not verify yet.
    # The direct port alone: what the managed pool's port presents was not read (it is on only
    # during a bout, on the private address), so the card claims nothing about it.
    [tls] = [claim for claim in five.non_claims if "verify no certificate" in claim]
    assert tls.startswith(
        "The AlloyDB lane's clients require TLS and verify no certificate: this round was built "
        "when AlloyDB's ports presented a certificate no root verified, and it does not yet "
        "verify the one a new instance's direct port presents. ")
    assert not any("presents a certificate no root verifies" in claim
                   for claim in five.non_claims)
    # And the password crosses inside that channel: AlloyDB's managed pool asks each client for it
    # in cleartext inside TLS, and the lane's clients and its gate answer (FINDINGS 63).
    assert tls.endswith(
        "Lakebase's lane verifies its endpoint's certificate against the public roots. AlloyDB's "
        "managed pool asks each client for its password inside that TLS channel, and the AlloyDB "
        "lane's clients send it.")
    assert any("c3-highcpu-8" in claim
               for claim in by_id[RoundId.SURVIVE_CONNECTION_SPIKE].non_claims)


def test_round_five_says_once_why_its_lakebase_endpoint_is_fixed_at_2_cu() -> None:
    # FINDINGS 69: the installer fixes the r5 endpoint at 2 CU so its compute does not resize under
    # the ramp. FINDINGS 79: an endpoint fixed at 2 CU still answered one login XX000, so that is
    # no longer the reason given (the next test's item says what is done about it). The card and
    # the guide each say so once, with why; the AWS and Azure editions' cards say nothing of it.
    five = round_by_id(RoundId.SURVIVE_CONNECTION_SPIKE, cloud="gcp")
    fixed = [claim for claim in five.non_claims if "2 CU" in claim]
    assert fixed == [
        "Lakebase's endpoint for this round is fixed at 2 CU on Google Cloud rather than scaling "
        "up from 0.5 CU, so its compute does not resize under the ramp. It still scales to zero "
        "when idle."]
    # Beside the managed pool's and TLS's disclosures, before the bout's own rules.
    [tls] = [index for index, claim in enumerate(five.non_claims)
             if "verify no certificate" in claim]
    assert five.non_claims[tls + 1] == fixed[0]
    assert five.non_claims[tls + 2].startswith("Each independent lane opens exactly 10,000")
    others = [*ROUNDS, *AZURE_ROUNDS,
              *(item for item in GCP_ROUNDS if item.id is not RoundId.SURVIVE_CONNECTION_SPIKE)]
    assert len(others) == 17
    for item in others:
        assert not any(" CU" in claim for claim in item.non_claims), item.id

    guide = (Path(__file__).resolve().parents[1] / "docs" / "GCP.md").read_text(encoding="utf-8")
    start = guide.index("- **Round 5: Lakebase's endpoint is held awake from the arm.**")
    bullet = " ".join(guide[start:guide.index("\n- **", start)].split())
    assert bullet.endswith(
        "The installer also fixes the endpoint at 2 CU, its minimum equal to its maximum, rather "
        "than letting it scale up from 0.5 CU, so its compute does not resize under the ramp. It "
        "still scales to zero when idle.")
    assert guide.count("2 CU") == 1


def test_round_five_says_a_login_answered_with_an_internal_error_is_retried_on_gcp() -> None:
    # FINDINGS 79 (Ryan, 2026-11-11: "Retry it, both lanes"): on Google Cloud the runner retries a
    # login the server answers XX000 like a refused one, inside the lane's retry budget. The card
    # says so right after the bout's own rules, whose 100 it spends; no other edition's card does.
    five = round_by_id(RoundId.SURVIVE_CONNECTION_SPIKE, cloud="gcp")
    [rules] = [index for index, claim in enumerate(five.non_claims)
               if claim.startswith("Each independent lane opens exactly 10,000")]
    assert f"may spend up to {MAX_RETRIES} retried logins" in five.non_claims[rules]
    assert five.non_claims[rules + 1] == (
        "On Google Cloud a login the server answers with an internal error (SQLSTATE XX000) is "
        "retried like a refused one, on both lanes, inside those 100 retried logins.")
    assert MAX_RETRIES == 100
    assert [claim for claim in five.non_claims if "XX000" in claim] == [five.non_claims[rules + 1]]
    others = [*ROUNDS, *AZURE_ROUNDS,
              *(item for item in GCP_ROUNDS if item.id is not RoundId.SURVIVE_CONNECTION_SPIKE)]
    for item in others:
        assert "XX000" not in _words(item) and "internal error" not in _words(item), item.id

    # The guide's bullet, right after the one that fixes the endpoint's size: what was seen, what
    # the runner does, and that the harness is the AWS edition's.
    guide = (Path(__file__).resolve().parents[1] / "docs" / "GCP.md").read_text(encoding="utf-8")
    awake = guide.index("- **Round 5: Lakebase's endpoint is held awake from the arm.**")
    start = guide.index("- **Round 5: a login answered with an internal error is tried again.**")
    assert guide.index("\n- **", awake) + 1 == start
    bullet = " ".join(guide[start:guide.index("\n- **", start)].split())
    assert bullet == (
        "- **Round 5: a login answered with an internal error is tried again.** In the edition's "
        "first sixteen full Round 5 bouts, Lakebase's pooled endpoint twice answered one login "
        "with an internal error (SQLSTATE `XX000`), once while the endpoint was scaling up and "
        "once with it already fixed at that size, and each time that one login failed the bout. "
        "So on Google Cloud the runner retries such a login in its slot like a refused one, on "
        "both lanes and inside the lane's 100 retried logins, and each retry is counted in the "
        "bout's evidence. The harness itself is the AWS edition's, unchanged: the runner's Google "
        "shim adds that code to the logins it retries, in its own process.")


def test_round_five_says_a_login_that_times_out_is_retried_on_gcp() -> None:
    # FINDINGS 96 (Ryan, 2026-11-13: "Retry it, both lanes"): on Google Cloud the runner retries a
    # login still unfinished at the harness's 20 s, which start once its connection is made, like
    # a refused one, inside the lane's retry budget. The card says so right after XX000's item, in
    # its words; no other edition's card says it, nor any other round.
    five = round_by_id(RoundId.SURVIVE_CONNECTION_SPIKE, cloud="gcp")
    [xx000] = [index for index, claim in enumerate(five.non_claims) if "XX000" in claim]
    assert five.non_claims[xx000 + 1] == (
        "On Google Cloud a login still unfinished 20 seconds after it connects is retried on a new "
        "connection like a refused one, on both lanes, inside those 100 retried logins.")
    assert (CONNECT_TIMEOUT_SECONDS, MAX_RETRIES) == (20.0, 100)
    assert [claim for claim in five.non_claims if "20 seconds" in claim] == [
        five.non_claims[xx000 + 1]]
    others = [*ROUNDS, *AZURE_ROUNDS,
              *(item for item in GCP_ROUNDS if item.id is not RoundId.SURVIVE_CONNECTION_SPIKE)]
    for item in others:
        assert "20 seconds" not in _words(item) and "unfinished" not in _words(item), item.id

    # The guide's bullet, right after XX000's: when the 20 s start, what was seen, what the runner
    # does, and that the harness and its 20 s are the AWS edition's.
    guide = (Path(__file__).resolve().parents[1] / "docs" / "GCP.md").read_text(encoding="utf-8")
    internal = guide.index("- **Round 5: a login answered with an internal error is tried again.**")
    start = guide.index("- **Round 5: a login that times out is tried again.**")
    assert guide.index("\n- **", internal) + 1 == start
    bullet = " ".join(guide[start:guide.index("\n- **", start)].split())
    assert bullet == (
        "- **Round 5: a login that times out is tried again.** The harness gives each login 20 "
        "seconds from the moment its connection is made and does not retry one that runs out of "
        "them. In the edition's first 75 or so full Round 5 bouts, one login ran out of that time, "
        "and that one login failed the bout. So on Google Cloud the runner retries such a login in "
        "its slot like a refused one, on a new connection, on both lanes and inside the lane's 100 "
        "retried logins, and each retry is counted in the bout's evidence. The harness and its 20 "
        "seconds are the AWS edition's, unchanged: the runner's Google shim adds a login that "
        "times out to the logins it retries, in its own process.")


def test_round_four_says_the_batch_reaches_alloydb_by_its_public_address() -> None:
    # Serverless Spark can't reach the peered private range (infra/gcp/network.tf), so the batch
    # dials the instance's public address from the installation's Cloud NAT (server/gcp_spark.py).
    four = next(item for item in GCP_ROUNDS if item.id is RoundId.PUT_MODEL_SCORE_IN_APP)
    claims = " ".join(four.non_claims)
    assert ("around Unity Catalog's permissions, lineage and audit, and writes them into AlloyDB "
            "for PostgreSQL over its public address, through the installation's Cloud NAT. The "
            "supported routes for an outside engine") in claims
    assert "private address" not in _words(four)


def test_the_gcp_personas_name_no_aws_or_azure_product() -> None:
    for persona in catalog(cloud="gcp").personas:
        assert AWS_WORDS.search(_words(persona)) is None, persona.id
        assert AZURE_WORDS.search(_words(persona)) is None, persona.id
    assert persona_by_id("software_engineer", "gcp").presenter.objection.startswith(
        "AlloyDB for PostgreSQL")
    assert "RDS and Aurora" in persona_by_id("software_engineer").presenter.objection
    assert persona_by_id("software_engineer", "azure").presenter.objection.startswith(
        "Azure Database for PostgreSQL")


def test_round_one_times_lakebase_alone_against_alloydb_and_says_what_was_measured() -> None:
    primary = next(iter(load_personas()))
    selected, reason = recommend_round(CompetitorId.ALLOYDB_POSTGRES, primary)
    assert selected.competitors == [CompetitorId.ALLOYDB_POSTGRES]
    if selected.id == RoundId.WAKE_IDLE_APP:
        assert reason.startswith("AlloyDB for PostgreSQL has no automatic scale-to-zero")
        assert "412 s" in reason
    # The other competitors' reasons are as they were: no note.
    _, azure_reason = recommend_round(CompetitorId.AZURE_POSTGRES, primary)
    assert "412" not in azure_reason
    pack = build_presenter_pack(
        primary, [], round_by_id(RoundId.WAKE_IDLE_APP, cloud="gcp"), [Corner.PERFORMANCE],
        CompetitorId.ALLOYDB_POSTGRES)
    assert pack.stop_condition == (
        "Lakebase stops after commit + read-back; AlloyDB eligibility is checked before the "
        "bell and not timed.")


@pytest.mark.parametrize(
    "round_id",
    [RoundId.PUT_MODEL_SCORE_IN_APP, RoundId.SURVIVE_CONNECTION_SPIKE, RoundId.ANALYZE_LIVE_ORDERS],
)
def test_the_gcp_presenter_pack_names_googles_movers(round_id: RoundId) -> None:
    primary = next(iter(load_personas()))
    available = {"connection_spike_available": True, "live_orders_available": True,
                 "model_score_available": True}
    gcp = build_presenter_pack(primary, [], round_by_id(round_id, cloud="gcp", **available),
                               [Corner.PERFORMANCE, Corner.COST], CompetitorId.ALLOYDB_POSTGRES)
    words = gcp.stop_condition + gcp.remembered_metric
    assert AWS_WORDS.search(words) is None and AZURE_WORDS.search(words) is None
    assert "not installed" not in words and "not executable" not in words
    if round_id is RoundId.SURVIVE_CONNECTION_SPIKE:
        assert "managed connection pool" in gcp.stop_condition
    elif round_id is RoundId.ANALYZE_LIVE_ORDERS:
        assert "cold starts the Datastream stream and its Spark batch." in gcp.stop_condition
        assert gcp.remembered_metric.endswith(
            "the Datastream stream and its Spark batch cold starting at the bell")
    else:
        # Round 4's sentences are the shared ones: both integrations, each lane's clock.
        aws = build_presenter_pack(primary, [], round_by_id(round_id, **available),
                                   [Corner.PERFORMANCE, Corner.COST], CompetitorId.RDS_POSTGRES)
        assert (gcp.stop_condition, gcp.remembered_metric) == (
            aws.stop_condition, aws.remembered_metric)


@pytest.mark.parametrize("round_id", list(RoundId), ids=lambda item: item.value)
def test_the_other_editions_presenter_packs_are_as_they_were(round_id: RoundId) -> None:
    # The cloud words moved into one dispatch each; the AWS and Azure sentences are byte-identical.
    primary = next(iter(load_personas()))
    available = {"connection_spike_available": True, "live_orders_available": True,
                 "model_score_available": True}
    aws = build_presenter_pack(primary, [], round_by_id(round_id, **available),
                               [Corner.PERFORMANCE, Corner.COST], CompetitorId.RDS_POSTGRES)
    azure = build_presenter_pack(primary, [], round_by_id(round_id, cloud="azure", **available),
                                 [Corner.PERFORMANCE, Corner.COST], CompetitorId.AZURE_POSTGRES)
    if round_id is RoundId.ANALYZE_LIVE_ORDERS:
        assert aws.remembered_metric == (
            "Bell to the exact order in the lakehouse on each lane, AWS DMS and Glue cold "
            "starting at the bell")
        assert azure.remembered_metric == (
            "Bell to the exact order in the lakehouse on each lane, the Azure Data Factory "
            "data flow cold starting at the bell")
        assert "cold starts AWS DMS and Glue." in aws.stop_condition
        assert "cold starts the Azure Data Factory data flow." in azure.stop_condition
    if round_id is RoundId.WAKE_IDLE_APP:
        assert aws.stop_condition == (
            "Lakebase stops after commit + read-back; RDS eligibility is checked before "
            "the bell and not timed.")
        assert azure.stop_condition == (
            "Lakebase stops after commit + read-back; Azure PostgreSQL eligibility is checked "
            "before the bell and not timed.")
        aurora = build_presenter_pack(primary, [], round_by_id(round_id, **available),
                                      [Corner.PERFORMANCE], CompetitorId.AURORA_SERVERLESS_V2)
        assert aurora.stop_condition == (
            "Each clock stops after commit and read-back of its run-unique value.")


def test_a_competitor_belongs_to_one_cloud() -> None:
    assert competitor_cloud(CompetitorId.ALLOYDB_POSTGRES) == "gcp"
    assert competitor_cloud(CompetitorId.AZURE_POSTGRES) == "azure"
    assert competitor_cloud(CompetitorId.RDS_POSTGRES) == "aws"
    with pytest.raises(ValueError, match="unknown competitor"):
        competitor_cloud("spanner")
