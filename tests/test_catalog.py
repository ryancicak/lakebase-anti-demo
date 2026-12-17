import pytest
from pydantic import ValidationError

from server.catalog import (
    build_presenter_pack,
    catalog,
    persona_by_id,
    recommend_round,
    round_by_id,
)
from server.connection_fanin import MAX_RETRIES
from server.models import (
    Availability,
    ComparisonKind,
    CompetitorId,
    Corner,
    RoundId,
    SessionCreate,
)


def test_catalog_keeps_scope_to_two_aws_competitors() -> None:
    result = catalog()

    assert [item.id for item in result.competitors] == [
        CompetitorId.AURORA_SERVERLESS_V2,
        CompetitorId.RDS_POSTGRES,
    ]
    assert len(result.personas) == 10
    assert set(result.corners) == set(Corner)


def test_round_four_catalog_availability_copy_and_metadata_are_exact() -> None:
    planned = round_by_id(RoundId.PUT_MODEL_SCORE_IN_APP)
    ready = round_by_id(RoundId.PUT_MODEL_SCORE_IN_APP, model_score_available=True)

    assert planned.availability == Availability.PLANNED
    assert ready.availability == Availability.READY
    assert planned.availability == Availability.PLANNED
    assert ready.title == "Move lakehouse data into live applications"
    assert ready.capability == (
        "Managed reverse ETL from Unity Catalog Delta to operational Lakebase Postgres, "
        "raced against an AWS Glue job writing the same change into Aurora or RDS"
    )
    assert ready.scorecard_by_corner[Corner.PERFORMANCE] == (
        "Bell to the exact row in the app, with both integrations cold starting at the bell"
    )
    # v1.1 races both lanes, both cold at the bell, so the round is a measurement.
    assert ready.comparison_kind == ComparisonKind.MEASURED
    assert [metric.id for metric in ready.metric_specs] == [
        "bell_to_exact_read_ms",
        "managed_availability_ms",
        "delta_commit_version",
        "exact_row_verified",
    ]
    # No re-do: after a bout both integrations are running, so it could not start cold.
    assert ready.redo is None
    # The condition is on the card, so the comparison is transparent, not cherry-picked.
    assert ready.non_claims[0] == (
        "Both integrations cold start at the bell, and each lane's clock contains its "
        "own start. Neither is warmed for the audience."
    )
    assert any("around Unity Catalog" in claim for claim in ready.non_claims)
    assert "This is one live proof session, not a benchmark." in ready.non_claims
    assert not any(
        "warm" in claim.lower() and "neither" not in claim.lower() for claim in ready.non_claims
    )
    assert (
        next(
            item for item in catalog().rounds if item.id == RoundId.PUT_MODEL_SCORE_IN_APP
        ).availability
        == Availability.PLANNED
    )
    assert (
        next(
            item
            for item in catalog(model_score_available=True).rounds
            if item.id == RoundId.PUT_MODEL_SCORE_IN_APP
        ).availability
        == Availability.READY
    )


def test_round_five_is_named_for_the_outcome_it_scores() -> None:
    """The scorecard renders entry.round_title straight from the server.

    frontend/src/round5.ts overrides the server title at every other render
    site, so a stale value here reaches the audience on exactly one screen.
    """
    # Unchanged on purpose. The 10,000 is carried by the flow and proof lines beside it
    # rather than by the title, which names the operator's task.
    assert round_by_id(RoundId.SURVIVE_CONNECTION_SPIKE).title == "Ready a pooled application path"
    assert (
        round_by_id(
            RoundId.SURVIVE_CONNECTION_SPIKE,
            connection_spike_available=True,
        ).title
        == "Ready a pooled application path"
    )


def test_round_five_catalog_supports_both_configured_rds_proxy_matchups() -> None:
    planned = round_by_id(RoundId.SURVIVE_CONNECTION_SPIKE)
    ready = round_by_id(
        RoundId.SURVIVE_CONNECTION_SPIKE,
        connection_spike_available=True,
    )

    assert planned.availability == Availability.PLANNED
    assert ready.availability == Availability.READY
    assert ready.competitors == [
        CompetitorId.RDS_POSTGRES,
        CompetitorId.AURORA_SERVERLESS_V2,
    ]
    assert ready.comparison_kind == ComparisonKind.MEASURED
    # Each id is a field the fan-in lane result actually carries, so a label cannot be
    # attached to a number the runner never reported.
    assert [metric.id for metric in ready.metric_specs] == [
        "bell_to_10000_observed_ms",
        "setup_elapsed_ms",
        "peak_backend_sessions",
        "held_clients_at_gate",
        "terminal_failures",
    ]
    # The primary is one server bell to the exact held-client observation.
    assert ready.metric_specs[0].role.value == "primary"
    assert ready.metric_specs[1].role.value == "secondary"
    assert ready.metric_specs[0].direction.value == "lower_is_better"
    # Exact, so a lane cannot pass by being close. 9,999 is a failure.
    held = next(item for item in ready.metric_specs if item.id == "held_clients_at_gate")
    assert held.role.value == "guardrail"
    assert held.direction.value == "exact"
    assert "dispatches its runner at the bell." in ready.non_claims[0]
    # A bell 30 s or more after the arm first has Lakebase answer one query, on its own clock
    # (runner/connection_spike_runner.py, LANE_DATABASE_WAKE_AFTER_DWELL_SECONDS).
    assert (
        "If the bell comes 30 seconds or more after the fight card was prepared, its runner "
        "first has Lakebase answer one query on a direct connection, on Lakebase's clock"
    ) in ready.non_claims[0]
    assert "prepared automatically backstage" in ready.non_claims[0]
    assert "3 journaled timed mutations" in ready.non_claims[1]
    assert "CreateDBProxy first" in ready.non_claims[1]
    assert "target-group configuration" in ready.non_claims[1]
    assert "target registration" in ready.non_claims[1]
    assert "Proxy does not" in ready.non_claims[1]
    assert "sealed install-time prerequisites outside the setup clock" in ready.non_claims[2]
    assert "IAM service role, runner permission" in ready.non_claims[2]
    assert "AWS managed pooling option selected for this reference path" in ready.non_claims[2]
    assert "not a universal Aurora or RDS requirement" in ready.non_claims[2]
    assert "Direct connections" in ready.non_claims[2]
    assert ready.scorecard_by_corner[Corner.COST] == (
        "Published rates include the new RDS Proxy selected for the AWS reference path"
    )
    assert ready.scorecard_by_corner[Corner.SIMPLICITY] == (
        "Included Lakebase pooled endpoint versus 3 timed Proxy mutations on the "
        "selected AWS managed pooling path"
    )
    assert not any(
        "requires rds proxy" in claim.lower() or "rds proxy is required" in claim.lower()
        for claim in ready.non_claims
    )
    # The exact target, stated with no room for a near miss. Login establishment
    # may retry; the 64 sampled queries may not.
    assert "exactly 10,000 authenticated retained clients" in ready.non_claims[3]
    assert "9,999 fails" in ready.non_claims[3]
    assert "distinct physical c7i.2xlarge runner" in ready.non_claims[3]
    assert f"up to {MAX_RETRIES} retried logins" in ready.non_claims[3]
    assert "64 sampled queries must succeed with no sample retries" in ready.non_claims[3]
    assert "with no retries" not in ready.non_claims[3]
    # Multiplexing is read during the hold, never inferred from the client count.
    assert "second database role on its own" in ready.non_claims[4]
    assert "never inferred from the client count" in ready.non_claims[4]
    assert "server-observed bell to exact 10,000 held" in ready.non_claims[4]
    assert "10,000 client connections" in ready.non_claims[5]
    assert "not PostgreSQL backend sessions or simultaneous transactions" in ready.non_claims[5]
    assert "holds exactly that many per lane" in ready.non_claims[5]
    assert "did not exercise that limit" not in ready.non_claims[5]
    assert ready.redo is None
    presenter = build_presenter_pack(
        persona_by_id("sre"),
        [],
        ready,
        [Corner.PERFORMANCE],
        CompetitorId.RDS_POSTGRES,
    )
    # What the operator is asked to remember is the scored result, and setup time is named
    # beside it as the secondary it is. Scoring setup time under the primary label is what
    # made the margin on screen the RDS Proxy build.
    assert "time to hold 10,000 authenticated clients" in presenter.remembered_metric
    assert "pooled-path setup time" in presenter.remembered_metric
    # The promise made before the bell has to include the exact target with no near miss,
    # and the gates that must pass before any margin is spoken aloud.
    assert "exactly 10,000 authenticated" in presenter.stop_condition
    assert "9,999 fails" in presenter.stop_condition
    assert "winner or margin" in presenter.stop_condition
    assert f"up to {MAX_RETRIES} retried logins" in presenter.stop_condition
    assert "64 sampled queries must succeed with no sample retries" in presenter.stop_condition
    assert "with no retries" not in presenter.stop_condition


def test_round_five_says_where_lakebase_answers_a_query_before_its_first_client() -> None:
    """AWS's and Azure's runners have a Lakebase lane rung 30 s or more after its arm first make
    sure Lakebase answers, on its own clock (runner/connection_spike_runner.py). Google's runner
    switches that wait off (runner/gcp_runner.py), because its App holds the endpoint awake from
    the arm. The pre-bell hold and the separate timed gate must be disclosed."""

    late_bell = (
        "Lakebase dispatches its runner at the bell. If the bell comes 30 "
        "seconds or more after the fight card was prepared, its runner first has Lakebase answer "
        "one query on a direct connection, on Lakebase's clock, because its compute suspends a "
        "minute after its last query. Native login"
    )
    for cloud in ("aws", "azure"):
        claim = round_by_id(RoundId.SURVIVE_CONNECTION_SPIKE, cloud=cloud).non_claims[0]
        assert claim.startswith(late_bell), cloud
    google = round_by_id(RoundId.SURVIVE_CONNECTION_SPIKE, cloud="gcp").non_claims
    assert "Both databases start warm" in google[0]
    assert "wakes Lakebase" in google[0] and "direct connection, outside the clock" in google[0]
    assert "probe transaction and reply" in google[1]
    assert "probe commits, the update succeeds and the instance settings match" in google[1]
    for cloud in ("aws", "azure", "gcp"):
        claims = " ".join(round_by_id(RoundId.SURVIVE_CONNECTION_SPIKE, cloud=cloud).non_claims)
        assert "clients in waves" in claims and "first retained pooled client" not in claims


def test_redo_presentation_policy_is_locked_by_round() -> None:
    round_one = round_by_id(RoundId.WAKE_IDLE_APP)
    round_two = round_by_id(RoundId.MAKE_SCHEMA_CHANGE_SAFELY)
    round_three = round_by_id(RoundId.RECOVER_DELETED_ORDER)
    round_four = round_by_id(RoundId.PUT_MODEL_SCORE_IN_APP, model_score_available=True)
    round_five = round_by_id(RoundId.SURVIVE_CONNECTION_SPIKE)
    round_six = round_by_id(RoundId.ANALYZE_LIVE_ORDERS)

    assert round_one.redo is not None
    assert (round_one.redo.policy, round_one.redo.badge, round_one.redo.label) == (
        "show",
        "★ SHOW",
        "RE-DO ROUND",
    )
    assert round_two.redo is not None
    assert (round_two.redo.policy, round_two.redo.badge, round_two.redo.label) == (
        "optional",
        "OPTIONAL",
        "RE-DO ROUND",
    )
    assert round_three.redo is not None
    assert round_three.redo.policy == "skip"
    assert "retain" in round_three.redo.description
    # v1.1: both of Round 4's lanes are running after a bout, so a re-do could not start cold.
    assert round_four.redo is None
    assert round_five.redo is None
    assert round_six.redo is None


def test_round_four_recommendation_requires_live_availability() -> None:
    persona = persona_by_id("data_engineer")

    planned, _ = recommend_round(CompetitorId.RDS_POSTGRES, persona)
    ready, _ = recommend_round(
        CompetitorId.RDS_POSTGRES,
        persona,
        model_score_available=True,
    )

    assert planned.id != RoundId.PUT_MODEL_SCORE_IN_APP
    assert ready.id == RoundId.PUT_MODEL_SCORE_IN_APP


def test_round_four_presenter_copy_has_one_bell_and_an_exact_stop_on_each_lane() -> None:
    presenter = build_presenter_pack(
        persona_by_id("data_engineer"),
        [],
        round_by_id(RoundId.PUT_MODEL_SCORE_IN_APP, model_score_available=True),
        [Corner.COST, Corner.PERFORMANCE],
        CompetitorId.RDS_POSTGRES,
    )

    assert presenter.stop_condition == (
        "The bell cold starts both integrations and commits one Delta change. Each "
        "lane's clock stops at its first application read of the exact row, polled every "
        "250 ms on both lanes."
    )
    assert "cold starting at the bell" in presenter.remembered_metric
    assert "same outcome" not in presenter.remembered_metric.lower()


def test_aurora_recommendation_uses_ready_persona_round_when_possible() -> None:
    persona = persona_by_id("sre")

    selected, reason = recommend_round(CompetitorId.AURORA_SERVERLESS_V2, persona)

    assert selected.id == RoundId.WAKE_IDLE_APP
    assert "SRE" in reason


def test_rds_recommendation_uses_the_ready_safe_change_round_for_developers() -> None:
    persona = persona_by_id("software_engineer")

    selected, reason = recommend_round(CompetitorId.RDS_POSTGRES, persona)

    assert selected.id == RoundId.MAKE_SCHEMA_CHANGE_SAFELY
    assert CompetitorId.RDS_POSTGRES in selected.competitors
    assert "Software Engineer" in reason


def test_one_primary_and_unique_secondaries_are_enforced() -> None:
    with pytest.raises(ValidationError):
        SessionCreate(
            competitor=CompetitorId.AURORA_SERVERLESS_V2,
            primary_persona="sre",
            secondary_personas=["sre"],
            corners=[Corner.PERFORMANCE],
        )

    with pytest.raises(ValidationError):
        SessionCreate(
            competitor=CompetitorId.AURORA_SERVERLESS_V2,
            primary_persona="sre",
            secondary_personas=["executive", "executive"],
            corners=[Corner.PERFORMANCE],
        )


def test_one_to_three_unique_customer_priorities_are_enforced() -> None:
    with pytest.raises(ValidationError):
        SessionCreate(
            competitor=CompetitorId.AURORA_SERVERLESS_V2,
            primary_persona="sre",
            corners=[],
        )

    with pytest.raises(ValidationError):
        SessionCreate(
            competitor=CompetitorId.AURORA_SERVERLESS_V2,
            primary_persona="sre",
            corners=[Corner.COST, Corner.COST],
        )


def test_presenter_pack_uses_truthful_multi_priority_and_round_stop_copy() -> None:
    presenter = build_presenter_pack(
        persona_by_id("software_engineer"),
        [],
        round_by_id(RoundId.MAKE_SCHEMA_CHANGE_SAFELY),
        [Corner.COST, Corner.SIMPLICITY, Corner.PERFORMANCE],
        CompetitorId.AURORA_SERVERLESS_V2,
    )

    assert presenter.remembered_metric == (
        "Cost inputs, workflow simplicity, and elapsed workflow time to the same verified outcome"
    )
    assert "spend" not in presenter.remembered_metric.lower()
    assert presenter.stop_condition == (
        "Each clock stops after the identical migration and transaction verify and the final "
        "source check passes."
    )
