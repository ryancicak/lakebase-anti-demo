from __future__ import annotations

from copy import deepcopy
from datetime import UTC, datetime

import pytest

from server.models import (
    ComparisonKind,
    ComparisonSnapshot,
    CompetitorId,
    LaneSnapshot,
    LaneState,
    MetricValue,
    RoundFiveRuntimeLaneSnapshot,
    RoundFiveSetupLaneSnapshot,
    RoundFiveSetupState,
    RoundId,
    TowelSnapshot,
    TowelState,
)
from server.towel import (
    adjudicate_round_five_bell_towel,
    adjudicate_round_five_towel,
    adjudicate_towel,
)


def _runtime_lane(
    lane_id: str,
    *,
    phase: str,
    bell_to_10000_observed_ms: float | None,
    elapsed_at_snapshot_ms: float,
    held: int,
    sampled: int,
) -> RoundFiveRuntimeLaneSnapshot:
    return RoundFiveRuntimeLaneSnapshot(
        id=lane_id,
        phase=phase,
        elapsed_at_snapshot_ms=elapsed_at_snapshot_ms,
        bell_to_10000_observed_ms=bell_to_10000_observed_ms,
        clients_initiated=held,
        clients_authenticated=held,
        held_clients=held,
        peak_clients_authenticated=held,
        peak_held_clients=held,
        sampled_queries_succeeded=sampled,
        status=f"{lane_id} runtime",
    )


def test_v4_bell_towel_reads_runtime_and_never_promotes_the_setup_stop() -> None:
    # The reported live state: Lakebase reached 10,000 at 14.15s and was
    # towelled mid-hold; Aurora never reached 10,000 (lower bound 23.89s). The
    # generic lanes still carry the ~6ms setup stop the orchestrator promoted --
    # the adjudication must ignore it entirely.
    lanes = {
        "lakebase": _lane("lakebase", LaneState.VERIFIED, elapsed_ms=6.0),
        "competitor": _lane("competitor", LaneState.CONNECTING),
    }
    runtime_lanes = {
        "lakebase": _runtime_lane(
            "lakebase",
            phase="cancelled",
            bell_to_10000_observed_ms=14_150.0,
            elapsed_at_snapshot_ms=14_150.0,
            held=10_000,
            sampled=41,
        ),
        "competitor": _runtime_lane(
            "competitor",
            phase="cancelled",
            bell_to_10000_observed_ms=None,
            elapsed_at_snapshot_ms=23_890.0,
            held=8_400,
            sampled=0,
        ),
    }
    original_lanes = deepcopy(lanes)

    result = adjudicate_round_five_bell_towel(lanes=lanes, runtime_lanes=runtime_lanes)

    assert lanes == original_lanes  # inputs are never mutated
    # Lakebase: reached 10,000 but never VERIFIED, and the setup stop never leaks.
    assert result.lanes["lakebase"].state == LaneState.TOWELLED
    assert result.lanes["lakebase"].elapsed_ms is None
    assert result.lanes["lakebase"].evidence["reached_10000"] is True
    assert result.lanes["lakebase"].evidence["verified"] is False
    assert result.lanes["lakebase"].evidence["bell_to_10000_observed_ms"] == 14_150.0
    assert "0.01" not in result.lanes["lakebase"].status
    # Aurora: never reached, censored lower bound from its own runtime clock.
    assert result.lanes["competitor"].state == LaneState.TOWELLED
    assert result.censored_lower_bounds_ms == {"competitor": 23_890.0}
    # No winner, no margin: the full contract never completed.
    assert result.comparison.kind == ComparisonKind.NOT_COMPARABLE
    assert result.comparison.winner_lane_id is None
    assert result.comparison.margin is None
    assert result.public_result == (
        "Toweled · No exact verified result · No declared winner · "
        "Comparison incomplete · Margin N/A"
    )


def test_v4_bell_towel_keeps_a_genuinely_verified_lane_verified() -> None:
    lanes = {
        "lakebase": _lane("lakebase", LaneState.VERIFIED, elapsed_ms=6.0),
        "competitor": _lane("competitor", LaneState.CONNECTING),
    }
    runtime_lanes = {
        "lakebase": _runtime_lane(
            "lakebase",
            phase="verified",
            bell_to_10000_observed_ms=14_150.0,
            elapsed_at_snapshot_ms=14_150.0,
            held=10_000,
            sampled=64,
        ),
        "competitor": _runtime_lane(
            "competitor",
            phase="cancelled",
            bell_to_10000_observed_ms=None,
            elapsed_at_snapshot_ms=23_890.0,
            held=8_400,
            sampled=0,
        ),
    }

    result = adjudicate_round_five_bell_towel(lanes=lanes, runtime_lanes=runtime_lanes)

    # A lane that completed the hold before the towel keeps its exact verified
    # bell time -- and it is the bell observation, not the 6ms setup stop.
    assert result.lanes["lakebase"].state == LaneState.VERIFIED
    assert result.lanes["lakebase"].elapsed_ms == 14_150.0
    assert result.lanes["lakebase"].evidence["verified"] is True
    assert "Lakebase completed the 10,000-client hold" in result.public_result
    assert "No declared winner" in result.public_result and result.comparison.margin is None


def _lane(lane_id: str, state: LaneState, elapsed_ms: float | None = None) -> LaneSnapshot:
    return LaneSnapshot(
        id=lane_id,
        name="Lakebase" if lane_id == "lakebase" else "Opponent",
        state=state,
        elapsed_ms=elapsed_ms,
        status=state.value,
        evidence={"sealed_fact": lane_id},
    )


def test_round_five_towel_uses_only_shared_t0_setup_evidence() -> None:
    lanes = {
        "lakebase": _lane("lakebase", LaneState.CONNECTING),
        "competitor": _lane("competitor", LaneState.CONNECTING),
    }
    setup_lanes = {
        "lakebase": RoundFiveSetupLaneSnapshot(
            id="lakebase",
            name="Lakebase",
            state=RoundFiveSetupState.VERIFIED,
            setup_elapsed_ms=375.25,
            status="Built-in Lakebase pool verified",
        ),
        "competitor": RoundFiveSetupLaneSnapshot(
            id="competitor",
            name="RDS PostgreSQL + RDS Proxy",
            state=RoundFiveSetupState.RUNNING,
            setup_elapsed_ms=500.0,
            status="AWS is creating a new RDS Proxy",
        ),
    }
    original_lanes = deepcopy(lanes)
    original_setup = deepcopy(setup_lanes)

    result = adjudicate_round_five_towel(
        lanes=lanes,
        setup_lanes=setup_lanes,
        # The competitor kept running for 222.77 s after its last published
        # progress. An exact setup stop is never revised by a cutoff.
        elapsed_at_cutoff_ms={"lakebase": 999_999.0, "competitor": 223_270.0},
    )

    assert lanes == original_lanes
    assert setup_lanes == original_setup
    assert result.cutoff_ms is None
    assert result.censored_lower_bounds_ms == {"competitor": 223_270.0}
    assert result.lanes["lakebase"].state == LaneState.VERIFIED
    assert result.lanes["lakebase"].elapsed_ms == 375.25
    assert result.lanes["competitor"].state == LaneState.TOWELLED
    assert result.lanes["competitor"].elapsed_ms is None
    assert result.lanes["competitor"].evidence == {
        "censored": True,
        "lower_bound_ms": 223_270.0,
        "display_value": ">223.27s",
    }
    assert result.comparison.kind == ComparisonKind.NOT_COMPARABLE
    assert result.comparison.winner_lane_id is None
    assert result.comparison.margin is None
    assert result.public_result == (
        "Toweled · Lakebase setup verified first · "
        "RDS PostgreSQL + RDS Proxy unverified beyond 223.27s · "
        "Bounded check did not run · No declared winner · "
        "Comparison incomplete · Margin N/A"
    )
    assert "Neither setup" not in result.public_result


def test_round_five_towel_will_not_time_a_lane_that_never_published_progress() -> None:
    lanes = {
        "lakebase": _lane("lakebase", LaneState.CONNECTING),
        "competitor": _lane("competitor", LaneState.CONNECTING),
    }
    setup_lanes = {
        lane_id: RoundFiveSetupLaneSnapshot(
            id=lane_id,
            name=lanes[lane_id].name,
            state=RoundFiveSetupState.RUNNING,
            setup_elapsed_ms=None,
        )
        for lane_id in lanes
    }

    # No lane reported anything, so no lane has an origin to measure from, and a
    # cutoff figure must not become the first number either lane ever shows.
    result = adjudicate_round_five_towel(
        lanes=lanes,
        setup_lanes=setup_lanes,
        elapsed_at_cutoff_ms={"lakebase": 223_270.0, "competitor": 223_270.0},
    )

    assert result.censored_lower_bounds_ms == {}
    for lane in result.lanes.values():
        assert lane.state == LaneState.TOWELLED
        assert lane.elapsed_ms is None
        assert lane.evidence == {"censored": True, "display_value": "NOT TIMED"}
    assert result.public_result == (
        "Toweled · No exact setup stop verified · Bounded check did not run · "
        "No declared winner · Comparison incomplete · Margin N/A"
    )


def test_round_five_towel_preserves_a_competitor_first_exact_stop_without_a_winner() -> None:
    lanes = {
        "lakebase": _lane("lakebase", LaneState.CONNECTING),
        "competitor": _lane("competitor", LaneState.CONNECTING),
    }
    setup_lanes = {
        "lakebase": RoundFiveSetupLaneSnapshot(
            id="lakebase",
            name="Lakebase",
            state=RoundFiveSetupState.RUNNING,
            setup_elapsed_ms=500.0,
        ),
        "competitor": RoundFiveSetupLaneSnapshot(
            id="competitor",
            name="RDS PostgreSQL + RDS Proxy",
            state=RoundFiveSetupState.VERIFIED,
            setup_elapsed_ms=375.25,
        ),
    }

    result = adjudicate_round_five_towel(
        lanes=lanes,
        setup_lanes=setup_lanes,
        elapsed_at_cutoff_ms={"lakebase": 10_000.0, "competitor": 999_999.0},
    )

    assert result.comparison.kind == ComparisonKind.NOT_COMPARABLE
    assert result.comparison.winner_lane_id is None
    assert result.comparison.margin is None
    assert result.public_result == (
        "Toweled · RDS PostgreSQL + RDS Proxy setup verified first · "
        "Lakebase unverified beyond 10.00s · Bounded check did not run · "
        "No declared winner · Comparison incomplete · Margin N/A"
    )


def test_round_five_towel_does_not_compare_two_exact_setups_without_the_spike() -> None:
    lanes = {
        "lakebase": _lane("lakebase", LaneState.CONNECTING),
        "competitor": _lane("competitor", LaneState.CONNECTING),
    }
    setup_lanes = {
        "lakebase": RoundFiveSetupLaneSnapshot(
            id="lakebase",
            name="Lakebase",
            state=RoundFiveSetupState.VERIFIED,
            setup_elapsed_ms=375.25,
        ),
        "competitor": RoundFiveSetupLaneSnapshot(
            id="competitor",
            name="RDS PostgreSQL + RDS Proxy",
            state=RoundFiveSetupState.VERIFIED,
            setup_elapsed_ms=500.0,
        ),
    }

    result = adjudicate_round_five_towel(lanes=lanes, setup_lanes=setup_lanes)

    assert result.comparison.kind == ComparisonKind.NOT_COMPARABLE
    assert result.comparison.winner_lane_id is None
    assert result.comparison.margin is None
    assert result.public_result == (
        "Toweled · Exact setup stops preserved for Lakebase and "
        "RDS PostgreSQL + RDS Proxy · Bounded check did not complete · "
        "No declared winner · Comparison incomplete · Margin N/A"
    )


@pytest.mark.parametrize(
    (
        "round_id",
        "lakebase_state",
        "competitor_state",
        "normal_comparison",
        "expected_kind",
        "expected_winner",
        "expected_censored",
        "retains_normal",
    ),
    [
        (
            RoundId.WAKE_IDLE_APP,
            LaneState.CONNECTING,
            LaneState.VERIFYING,
            None,
            ComparisonKind.NOT_COMPARABLE,
            None,
            {"lakebase", "competitor"},
            False,
        ),
        (
            RoundId.MAKE_SCHEMA_CHANGE_SAFELY,
            LaneState.VERIFIED,
            LaneState.CONNECTING,
            None,
            ComparisonKind.ADJUDICATED_STOPPAGE,
            "lakebase",
            {"competitor"},
            False,
        ),
        (
            RoundId.RECOVER_DELETED_ORDER,
            LaneState.CONNECTING,
            LaneState.VERIFIED,
            None,
            ComparisonKind.ADJUDICATED_STOPPAGE,
            "competitor",
            {"lakebase"},
            False,
        ),
        (
            RoundId.RECOVER_DELETED_ORDER,
            LaneState.FAILED,
            LaneState.VERIFIED,
            None,
            ComparisonKind.NOT_COMPARABLE,
            None,
            set(),
            False,
        ),
        (
            RoundId.MAKE_SCHEMA_CHANGE_SAFELY,
            LaneState.VERIFIED,
            LaneState.FAILED,
            None,
            ComparisonKind.NOT_COMPARABLE,
            None,
            set(),
            False,
        ),
        (
            RoundId.PUT_MODEL_SCORE_IN_APP,
            LaneState.VERIFIED,
            LaneState.NOT_SUPPORTED,
            None,
            ComparisonKind.CAPABILITY_GAP,
            "lakebase",
            set(),
            False,
        ),
        (
            RoundId.SURVIVE_CONNECTION_SPIKE,
            LaneState.VERIFIED,
            LaneState.VERIFIED,
            ComparisonSnapshot(
                kind=ComparisonKind.MEASURED,
                winner_lane_id="lakebase",
                margin=MetricValue(spec_id="setup_elapsed_ms", value=1200, display_value="1.20 s"),
                detail="Existing verified setup result",
            ),
            ComparisonKind.MEASURED,
            "lakebase",
            set(),
            True,
        ),
        (
            RoundId.ANALYZE_LIVE_ORDERS,
            LaneState.VERIFYING,
            LaneState.NOT_SUPPORTED,
            None,
            ComparisonKind.NOT_COMPARABLE,
            None,
            {"lakebase"},
            False,
        ),
    ],
)
def test_universal_towel_adjudication_table(
    round_id: RoundId,
    lakebase_state: LaneState,
    competitor_state: LaneState,
    normal_comparison: ComparisonSnapshot | None,
    expected_kind: ComparisonKind,
    expected_winner: str | None,
    expected_censored: set[str],
    retains_normal: bool,
) -> None:
    lanes = {
        "lakebase": _lane("lakebase", lakebase_state, 1_250.0),
        "competitor": _lane("competitor", competitor_state, 2_500.0),
    }
    original = deepcopy(lanes)

    result = adjudicate_towel(
        round_id=round_id,
        lanes=lanes,
        cutoff_ms=10_000.0,
        normal_comparison=normal_comparison,
    )

    assert lanes == original
    assert result.comparison.kind == expected_kind
    assert result.comparison.winner_lane_id == expected_winner
    assert result.comparison.margin == (
        normal_comparison.margin if retains_normal and normal_comparison is not None else None
    )
    assert result.retains_normal_result is retains_normal
    assert set(result.censored_lower_bounds_ms) == expected_censored
    assert "Toweled" in result.public_result or "TOWEL THROWN AT" in result.public_result
    assert "Towelled" not in result.public_result
    for lane_id, lane in result.lanes.items():
        if lane_id in expected_censored:
            assert lane.state == LaneState.TOWELLED
            assert lane.elapsed_ms is None
            assert lane.evidence == {
                "censored": True,
                "lower_bound_ms": 10_000.0,
                "display_value": ">10.00s",
            }
        elif original[lane_id].state == LaneState.VERIFIED:
            assert lane == original[lane_id]
        elif original[lane_id].state == LaneState.NOT_SUPPORTED:
            assert lane.state == LaneState.NOT_SUPPORTED
            assert lane.elapsed_ms is None


def _checked_sources(lanes: dict[str, LaneSnapshot]) -> None:
    for lane in lanes.values():
        lane.evidence.update(
            order_id="primary",
            checkout_guardrail_order_id="separate",
            checkout_guardrail_commit_ms=2.0,
            checkout_guardrail_read_ms=1.0,
        )


@pytest.mark.parametrize("incomplete", [
    {}, {"checkout_guardrail_read_ms": None}, {"checkout_guardrail_commit_ms": False},
    {"checkout_guardrail_order_id": "primary"}, {"checkout_guardrail_order_id": "other"},
])
def test_history_proof_alone_cannot_win_a_towel(incomplete) -> None:
    lanes = {
        "lakebase": _lane("lakebase", LaneState.VERIFIED, 15_000.0),
        "competitor": _lane("competitor", LaneState.VERIFYING, 48_000.0),
    }
    if incomplete:
        _checked_sources(lanes)
        lanes["competitor"].evidence.update(incomplete)
    result = adjudicate_towel(
        round_id=RoundId.ANALYZE_LIVE_ORDERS, lanes=lanes, cutoff_ms=50_000.0,
    )
    assert result.comparison.kind == ComparisonKind.NOT_COMPARABLE
    assert result.comparison.winner_lane_id is result.comparison.margin is None
    assert result.lanes["lakebase"].elapsed_ms == 15_000.0


def test_the_lane_that_finished_wins_over_one_the_towel_stopped() -> None:
    # Ryan (2026-10-03): "if round 6 finishes in say 15 seconds and AWS is still running after
    # 50 seconds and i throw the towel - Lakebase should be deemed the winner!"
    lanes = {
        "lakebase": _lane("lakebase", LaneState.VERIFIED, 15_000.0),
        "competitor": _lane("competitor", LaneState.VERIFYING, 48_000.0),
    }
    _checked_sources(lanes)

    result = adjudicate_towel(
        round_id=RoundId.ANALYZE_LIVE_ORDERS, lanes=lanes, cutoff_ms=50_000.0
    )

    assert result.comparison.kind == ComparisonKind.ADJUDICATED_STOPPAGE
    assert result.comparison.winner_lane_id == "lakebase"
    assert result.comparison.margin is None
    assert result.public_result == (
        "LAKEBASE WINS · TOWEL THROWN AT 50.00s · MARGIN IS A LOWER BOUND"
    )
    assert result.lanes["lakebase"].elapsed_ms == 15_000.0
    assert result.lanes["competitor"].evidence["lower_bound_ms"] == 50_000.0


def test_a_lane_still_running_at_the_towel_is_never_handed_the_win() -> None:
    lanes = {
        "lakebase": _lane("lakebase", LaneState.CONNECTING, 48_000.0),
        "competitor": _lane("competitor", LaneState.VERIFIED, 30_000.0),
    }
    _checked_sources(lanes)

    result = adjudicate_towel(
        round_id=RoundId.ANALYZE_LIVE_ORDERS, lanes=lanes, cutoff_ms=50_000.0
    )

    assert result.comparison.winner_lane_id == "competitor"
    assert result.public_result == (
        "OPPONENT WINS · TOWEL THROWN AT 50.00s · MARGIN IS A LOWER BOUND"
    )


def test_round_four_lanes_toweled_before_the_bell_are_stopped_untimed() -> None:
    # The verifier can still be opening its connections when the towel lands; no clock has
    # started, so nothing is censored and nobody wins.
    lanes = {
        "lakebase": _lane("lakebase", LaneState.SEALED, None),
        "competitor": _lane("competitor", LaneState.SEALED, None),
    }
    original = deepcopy(lanes)

    result = adjudicate_towel(
        round_id=RoundId.PUT_MODEL_SCORE_IN_APP, lanes=lanes, cutoff_ms=0.0
    )

    assert lanes == original
    assert result.comparison.kind == ComparisonKind.NOT_COMPARABLE
    assert result.comparison.winner_lane_id is None
    assert result.censored_lower_bounds_ms == {}
    for lane in result.lanes.values():
        assert lane.state == LaneState.TOWELLED
        assert lane.elapsed_ms is None
        assert lane.status == "Toweled before the bell · not timed"


def test_towel_snapshot_reads_legacy_round_three_cutoff() -> None:
    snapshot = TowelSnapshot.model_validate(
        {
            "state": TowelState.CLEANING,
            "requested_at": datetime.now(UTC),
            "active_lane": "competitor",
            "lower_bound_ms": 12_345.0,
            "lakebase_verified_ms": 900.0,
        }
    )

    assert snapshot.cutoff_ms == 12_345.0
    assert snapshot.censored_lower_bounds_ms == {}


def test_a_lane_that_is_not_installed_is_named_by_its_own_cloud() -> None:
    # The Azure edition used to read the AWS words here; a lane is named by the cloud it is in.
    lanes = {
        "lakebase": _lane("lakebase", LaneState.VERIFIED, 1_250.0),
        "competitor": _lane("competitor", LaneState.NOT_SUPPORTED, 2_500.0),
    }
    aws = adjudicate_towel(round_id=RoundId.PUT_MODEL_SCORE_IN_APP, lanes=lanes, cutoff_ms=10_000.0)
    assert "AWS capability lane N/A" in aws.public_result
    assert "the AWS capability lane remained N/A" in aws.comparison.detail
    azure = adjudicate_towel(
        round_id=RoundId.PUT_MODEL_SCORE_IN_APP,
        lanes=lanes,
        cutoff_ms=10_000.0,
        competitor=CompetitorId.AZURE_POSTGRES,
    )
    assert "Azure capability lane N/A" in azure.public_result
    assert "AWS" not in azure.public_result and "AWS" not in azure.comparison.detail
    gcp = adjudicate_towel(
        round_id=RoundId.PUT_MODEL_SCORE_IN_APP,
        lanes=lanes,
        cutoff_ms=10_000.0,
        competitor=CompetitorId.ALLOYDB_POSTGRES,
    )
    assert "GCP capability lane N/A" in gcp.public_result
    assert "the GCP capability lane remained N/A" in gcp.comparison.detail
    for words in (gcp.public_result, gcp.comparison.detail):
        assert "AWS" not in words and "Azure" not in words
