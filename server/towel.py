from __future__ import annotations

import math
from collections.abc import Mapping

from pydantic import BaseModel

from .home_cloud import by_cloud
from .models import (
    ComparisonKind,
    ComparisonSnapshot,
    CompetitorId,
    LaneActivity,
    LaneSnapshot,
    LaneState,
    RoundFiveRuntimeLaneSnapshot,
    RoundFiveSetupLaneSnapshot,
    RoundFiveSetupState,
    RoundId,
    competitor_cloud,
    round_six_checkouts_verified,
)

_ACTIVE_STATES = {LaneState.CONNECTING, LaneState.VERIFYING}
_INTEGRATION_ROUNDS = {
    RoundId.PUT_MODEL_SCORE_IN_APP,
    RoundId.ANALYZE_LIVE_ORDERS,
}


class TowelAdjudication(BaseModel):
    """Pure presentation result for a towel cutoff; cleanup is intentionally external."""

    cutoff_ms: float | None
    lanes: dict[str, LaneSnapshot]
    censored_lower_bounds_ms: dict[str, float]
    comparison: ComparisonSnapshot
    retains_normal_result: bool = False
    public_result: str


def _cutoff_display(cutoff_ms: float) -> str:
    return f">{cutoff_ms / 1000:.2f}s"


def _censor_active_lane(lane: LaneSnapshot, cutoff_ms: float) -> LaneSnapshot:
    censored = lane.model_copy(deep=True)
    display = _cutoff_display(cutoff_ms)
    censored.state = LaneState.TOWELLED
    # A cutoff is a lower bound, never an exact completion observation.
    censored.elapsed_ms = None
    censored.status = f"Toweled · unfinished at cutoff · {display} lower bound"
    censored.error = None
    censored.verified_at = None
    censored.activity = LaneActivity(phase=LaneState.TOWELLED)
    censored.evidence = {
        "censored": True,
        "lower_bound_ms": cutoff_ms,
        "display_value": display,
    }
    return censored


def _finite_ms(value: float | None) -> float | None:
    if value is None or not math.isfinite(value) or value < 0:
        return None
    return value


def _setup_elapsed_ms(lane: RoundFiveSetupLaneSnapshot) -> float | None:
    return _finite_ms(lane.setup_elapsed_ms)


def adjudicate_round_five_towel(
    *,
    lanes: Mapping[str, LaneSnapshot],
    setup_lanes: Mapping[str, RoundFiveSetupLaneSnapshot],
    elapsed_at_cutoff_ms: Mapping[str, float] | None = None,
) -> TowelAdjudication:
    """Freeze only scored setup evidence already published from the shared T0.

    The manager does not own the setup orchestrator's private monotonic T0, so a
    Round 5 towel must never derive timing from the earlier, preflight-inclusive
    run start. Exact setup stops remain exact.

    ``setup_elapsed_ms`` is a latch that only advances when the orchestrator
    reports progress, and a lane can sit for minutes inside one silent phase --
    ``_wait_proxy_available`` polls without reporting at all. Publishing that
    latch as the lower bound of a towelled lane understates the floor by the
    whole silent interval: one recorded bout ran 230 s on a lane whose last
    published progress was 7.29 s, and the result screen said ">7.29s".

    ``elapsed_at_cutoff_ms`` is the caller's answer to that: the lane's elapsed
    time at the towel, carried forward from its own last published progress on
    the same T0 origin. It is only ever accepted when it is at least the latch,
    so this can raise a floor and never lower one, and a lane that published
    nothing still has no timing to state.
    """

    expected_lanes = {"lakebase", "competitor"}
    if set(lanes) != expected_lanes or set(setup_lanes) != expected_lanes:
        raise ValueError("Round 5 towel adjudication requires both setup lanes")
    if any(lane_id != lane.id for lane_id, lane in lanes.items()) or any(
        lane_id != lane.id for lane_id, lane in setup_lanes.items()
    ):
        raise ValueError("Round 5 towel lane keys must match lane IDs")

    at_cutoff = elapsed_at_cutoff_ms or {}
    frozen = {lane_id: lane.model_copy(deep=True) for lane_id, lane in lanes.items()}
    censored: dict[str, float] = {}
    exact_lanes: list[str] = []
    for lane_id, setup_lane in setup_lanes.items():
        lane = frozen[lane_id]
        elapsed_ms = _setup_elapsed_ms(setup_lane)
        if setup_lane.state == RoundFiveSetupState.VERIFIED and elapsed_ms is not None:
            exact_lanes.append(lane_id)
            lane.state = LaneState.VERIFIED
            lane.elapsed_ms = elapsed_ms
            lane.status = setup_lane.status
            lane.error = None
            lane.activity = LaneActivity(phase="setup_stop")
            continue

        # A lane that never published progress has no T0-anchored origin to
        # carry forward from, so it stays untimed rather than borrowing one.
        cutoff_elapsed_ms = _finite_ms(at_cutoff.get(lane_id))
        if elapsed_ms is not None and cutoff_elapsed_ms is not None:
            elapsed_ms = max(elapsed_ms, cutoff_elapsed_ms)

        lane.state = LaneState.TOWELLED
        lane.elapsed_ms = None
        lane.error = None
        lane.verified_at = None
        lane.activity = LaneActivity(phase=LaneState.TOWELLED)
        if elapsed_ms is None:
            lane.status = "Toweled · setup unfinished · no exact timing observed"
            lane.evidence = {"censored": True, "display_value": "NOT TIMED"}
            continue
        censored[lane_id] = elapsed_ms
        display = _cutoff_display(elapsed_ms)
        lane.status = f"Toweled · setup unfinished · {display} observed lower bound"
        lane.evidence = {
            "censored": True,
            "lower_bound_ms": elapsed_ms,
            "display_value": display,
        }

    if len(exact_lanes) == 1:
        verified_lane_id = exact_lanes[0]
        unverified_lane_id = next(iter(expected_lanes - {verified_lane_id}))
        verified_name = setup_lanes[verified_lane_id].name
        unverified_name = setup_lanes[unverified_lane_id].name
        lower_bound_ms = censored.get(unverified_lane_id)
        unverified_result = (
            f"{unverified_name} unverified beyond "
            f"{_cutoff_display(lower_bound_ms).removeprefix('>')}"
            if lower_bound_ms is not None
            else f"{unverified_name} unverified without an exact lower bound"
        )
        public_result = (
            f"Toweled · {verified_name} setup verified first · {unverified_result} · "
            "Bounded check did not run · No declared winner · "
            "Comparison incomplete · Margin N/A"
        )
        comparison_detail = (
            f"{verified_name} reached its exact setup stop; {unverified_result.lower()}. "
            "The bounded check did not run, so no winner or margin was declared."
        )
    elif exact_lanes:
        exact = " and ".join(setup_lanes[lane_id].name for lane_id in exact_lanes)
        public_result = (
            f"Toweled · Exact setup stops preserved for {exact} · "
            "Bounded check did not complete · No declared winner · "
            "Comparison incomplete · Margin N/A"
        )
        comparison_detail = (
            "Both setup lanes reached exact stops, but the bounded check did not complete; "
            "no winner or margin was declared."
        )
    else:
        public_result = (
            "Toweled · No exact setup stop verified · Bounded check did not run · "
            "No declared winner · Comparison incomplete · Margin N/A"
        )
        comparison_detail = (
            "Round 5 stopped before either exact setup gate and before the bounded check; "
            "no winner or margin was declared."
        )

    return TowelAdjudication(
        cutoff_ms=None,
        lanes=frozen,
        censored_lower_bounds_ms=censored,
        comparison=ComparisonSnapshot(
            kind=ComparisonKind.NOT_COMPARABLE,
            winner_lane_id=None,
            margin=None,
            detail=comparison_detail,
        ),
        public_result=public_result,
    )


def adjudicate_round_five_bell_towel(
    *,
    lanes: Mapping[str, LaneSnapshot],
    runtime_lanes: Mapping[str, RoundFiveRuntimeLaneSnapshot],
    cutoff_ms: float | None = None,
) -> TowelAdjudication:
    """Freeze a V4 (``round5-bell-to-10k-v4``) towel from the runtime, not setup.

    The scored quantity for the current protocol is the runtime's
    ``bell_to_10000_observed_ms`` -- the exact time to 10,000 authenticated held
    clients. This adjudication must therefore never promote the ~0.01s pooled-path
    *setup* stop into the generic ``snapshot.lanes`` as VERIFIED, which is the
    defect that put "0.01s · EXACT VERIFIED" on the share receipt while the arena
    correctly showed 14.15s. The truth per lane is:

    * ``phase == 'verified'``: the lane completed the full 30-second hold and all
      64 held-connection checks -> VERIFIED, exact ``bell_to_10000_observed_ms``.
    * reached 10,000 clients (``bell_to_10000_observed_ms`` set) but cancelled or
      failed mid-hold: the exact observed time is preserved as *timed evidence*,
      but the lane is TOWELLED/FAILED and never verified.
    * never reached 10,000 clients: a censored lower bound at the towel. Both clocks
      run from the one server bell, and ``cutoff_ms`` is the bell to the towel on that
      origin -- the time the room watched each lane's clock reach, as the live
      projection draws it. The lane's last published progress can raise that floor
      and never lower it. Without ``cutoff_ms`` the floor was that progress alone: a
      towel 3.09 s after the bell froze Lakebase at its 0.48 s runner release and left
      Aurora, still registering its database with the Proxy, "not timed".

    No winner or margin is ever declared here; that requires the full contract.
    """

    expected_lanes = {"lakebase", "competitor"}
    if set(lanes) != expected_lanes or set(runtime_lanes) != expected_lanes:
        raise ValueError("Round 5 bell towel adjudication requires both lanes")

    frozen = {lane_id: lane.model_copy(deep=True) for lane_id, lane in lanes.items()}
    censored: dict[str, float] = {}
    for lane_id, runtime_lane in runtime_lanes.items():
        lane = frozen[lane_id]
        lane.error = None
        lane.verified_at = None
        observed_ms = _finite_ms(runtime_lane.bell_to_10000_observed_ms)
        reached = observed_ms is not None
        if runtime_lane.phase == "verified" and reached:
            lane.state = LaneState.VERIFIED
            lane.elapsed_ms = observed_ms
            lane.status = "Exact 10,000-client held gate verified"
            lane.activity = LaneActivity(phase="verified")
            lane.evidence = {
                "reached_10000": True,
                "bell_to_10000_observed_ms": observed_ms,
                "verified": True,
            }
            continue
        if reached:
            # Reached 10,000 clients but the hold was interrupted (towel) or did
            # not verify (failure). Keep the exact observed time as evidence; it
            # is not an exact *verified* result, so elapsed_ms stays None and the
            # lane is not VERIFIED.
            lane.state = (
                LaneState.FAILED
                if runtime_lane.phase == "failed"
                else LaneState.TOWELLED
            )
            lane.elapsed_ms = None
            interrupted = runtime_lane.phase != "failed"
            lane.status = (
                "Reached 10,000 clients · hold interrupted by towel · not verified"
                if interrupted
                else "Reached 10,000 clients · hold did not verify after reaching them"
            )
            lane.activity = LaneActivity(
                phase=LaneState.TOWELLED if interrupted else LaneState.FAILED
            )
            lane.evidence = {
                "reached_10000": True,
                "bell_to_10000_observed_ms": observed_ms,
                "verified": False,
                "display_value": f"{observed_ms / 1000:.2f}s",
            }
            continue
        # Never reached 10,000 clients: its clock ran from the bell to the towel,
        # which is its censored lower bound.
        lower_bound_ms = _finite_ms(runtime_lane.elapsed_at_snapshot_ms)
        at_cutoff_ms = _finite_ms(cutoff_ms)
        if at_cutoff_ms is not None:
            lower_bound_ms = max(lower_bound_ms or 0.0, at_cutoff_ms)
        lane.state = LaneState.TOWELLED
        lane.elapsed_ms = None
        lane.activity = LaneActivity(phase=LaneState.TOWELLED)
        if lower_bound_ms is None or lower_bound_ms <= 0:
            lane.status = "Toweled · never reached 10,000 clients · no exact timing observed"
            lane.evidence = {"censored": True, "reached_10000": False, "display_value": "NOT TIMED"}
            continue
        censored[lane_id] = lower_bound_ms
        display = _cutoff_display(lower_bound_ms)
        lane.status = f"Toweled · never reached 10,000 clients · {display} observed lower bound"
        lane.evidence = {
            "censored": True,
            "reached_10000": False,
            "lower_bound_ms": lower_bound_ms,
            "display_value": display,
        }

    finished = [lane.name for lane in frozen.values() if lane.state == LaneState.VERIFIED]
    proof = (f"{' and '.join(finished)} completed the 10,000-client hold"
             if finished else "No exact verified result")
    public_result = f"Toweled · {proof} · No declared winner · Comparison incomplete · Margin N/A"
    return TowelAdjudication(
        cutoff_ms=None,
        lanes=frozen,
        censored_lower_bounds_ms=censored,
        comparison=ComparisonSnapshot(
            kind=ComparisonKind.NOT_COMPARABLE,
            winner_lane_id=None,
            margin=None,
            detail=(
                "The V4 fan-in was stopped before its contract completed; "
                "no winner or margin was declared."
            ),
        ),
        public_result=public_result,
    )


def _normal_two_lane_comparison(
    comparison: ComparisonSnapshot | None,
    lane_ids: set[str],
) -> ComparisonSnapshot:
    if comparison is None:
        raise ValueError("both verified lanes require their valid normal comparison")
    if comparison.kind == ComparisonKind.MEASURED:
        if comparison.winner_lane_id not in lane_ids or comparison.margin is None:
            raise ValueError("measured normal comparison is incomplete")
    elif comparison.kind == ComparisonKind.TIE:
        if comparison.winner_lane_id is not None or comparison.margin is not None:
            raise ValueError("tie normal comparison is invalid")
    else:
        raise ValueError("both verified lanes require a measured or tie comparison")
    return comparison.model_copy(deep=True)


def adjudicate_towel(
    *,
    round_id: RoundId,
    lanes: Mapping[str, LaneSnapshot],
    cutoff_ms: float,
    normal_comparison: ComparisonSnapshot | None = None,
    competitor: str = CompetitorId.RDS_POSTGRES,
) -> TowelAdjudication:
    """Adjudicate one two-lane bout at an authoritative monotonic cutoff.

    The caller remains responsible for stopping work, cleaning owned artifacts,
    and releasing the ring. This function only freezes truthful public evidence.
    Its inputs are never mutated. `competitor` names the cloud a lane that is not
    installed belongs to; the AWS edition's words are the default for a caller that
    does not say.
    """

    if not math.isfinite(cutoff_ms) or cutoff_ms < 0:
        raise ValueError("cutoff_ms must be finite and non-negative")
    if set(lanes) != {"lakebase", "competitor"}:
        raise ValueError("towel adjudication requires lakebase and competitor lanes")
    if any(lane_id != lane.id for lane_id, lane in lanes.items()):
        raise ValueError("towel lane keys must match lane IDs")

    frozen = {lane_id: lane.model_copy(deep=True) for lane_id, lane in lanes.items()}
    censored: dict[str, float] = {}
    resolved_bound = (
        normal_comparison
        if round_id in _INTEGRATION_ROUNDS
        and normal_comparison is not None
        and normal_comparison.kind == ComparisonKind.ADJUDICATED_STOPPAGE
        else None
    )
    for lane_id, lane in tuple(frozen.items()):
        if lane.state in _ACTIVE_STATES:
            frozen[lane_id] = _censor_active_lane(lane, cutoff_ms)
            if (
                round_id in _INTEGRATION_ROUNDS
                and ("bell_at" in lane.evidence or "checkout_guardrail_order_id" in lane.evidence)
            ):
                # Preserve the committed change and separate checkout proof.
                # The floor is for delivery only.
                stopped = frozen[lane_id]
                stopped.evidence = {**lane.evidence, **stopped.evidence}
            censored[lane_id] = cutoff_ms
        elif (
            (
                round_id in {RoundId.MAKE_SCHEMA_CHANGE_SAFELY, RoundId.RECOVER_DELETED_ORDER}
                or resolved_bound is not None
            )
            and lane.state == LaneState.FAILED
            and lane.error is None
            and (floor := lane.censored_floor_ms) is not None
        ):
            # The lane's own deadline won the race with the towel. Its clock
            # stopped there, not at this later cutoff during connection close.
            censored[lane_id] = floor
        elif lane.state == LaneState.SEALED:
            # A lane whose clock never started (Round 4 before its bell) is stopped
            # untimed: there is no elapsed time to censor.
            lane.state = LaneState.TOWELLED
            lane.elapsed_ms = None
            lane.status = "Toweled before the bell · not timed"
            lane.activity = LaneActivity(phase=LaneState.TOWELLED)
        elif lane.state == LaneState.NOT_SUPPORTED:
            # Unsupported is a capability N/A, never a censored timer.
            lane.elapsed_ms = None

    verified = [lane_id for lane_id, lane in lanes.items() if lane.state == LaneState.VERIFIED]
    cutoff = _cutoff_display(cutoff_ms)

    # A history read does not prove that either source still serves checkouts.
    # An explicit refusal also supersedes any inference from an unfinished lane.
    missing_checkout = (
        round_id == RoundId.ANALYZE_LIVE_ORDERS and not round_six_checkouts_verified(frozen)
    )
    refused = (
        round_id in _INTEGRATION_ROUNDS and normal_comparison is not None
        and normal_comparison.kind == ComparisonKind.NOT_COMPARABLE
    )
    if verified and (missing_checkout or refused):
        detail = (
            "The separate checkout was not confirmed on every participating source."
            if missing_checkout else normal_comparison.detail
        )
        return TowelAdjudication(
            cutoff_ms=cutoff_ms,
            lanes=frozen,
            censored_lower_bounds_ms=censored,
            comparison=ComparisonSnapshot(kind=ComparisonKind.NOT_COMPARABLE, detail=detail),
            public_result=(
                "Toweled · Comparison incomplete · No declared winner · Margin N/A"
            ),
        )

    if len(verified) == 2:
        # In R4/6 both callbacks can precede the engine's interval comparison
        # (and R6's checkout guardrail). Exact reads alone prove neither a win nor a tie.
        if round_id in _INTEGRATION_ROUNDS and (
            normal_comparison is None
            or normal_comparison.kind not in {ComparisonKind.MEASURED, ComparisonKind.TIE}
        ):
            return TowelAdjudication(
                cutoff_ms=cutoff_ms,
                lanes=frozen,
                censored_lower_bounds_ms=censored,
                comparison=ComparisonSnapshot(
                    kind=ComparisonKind.NOT_COMPARABLE,
                    detail="Both exact reads were recorded, but the race had no ruling at cutoff.",
                ),
                public_result=(
                    "Toweled · Both exact reads preserved · Comparison incomplete · "
                    "No declared winner · Margin N/A"
                ),
            )
        comparison = _normal_two_lane_comparison(normal_comparison, set(lanes))
        return TowelAdjudication(
            cutoff_ms=cutoff_ms,
            lanes=frozen,
            censored_lower_bounds_ms=censored,
            comparison=comparison,
            retains_normal_result=True,
            public_result=(
                "Toweled after both exact lane proofs verified · Normal result retained"
            ),
        )

    lakebase_verified_with_unsupported_aws = (
        round_id in _INTEGRATION_ROUNDS
        and lanes["lakebase"].state == LaneState.VERIFIED
        and lanes["competitor"].state == LaneState.NOT_SUPPORTED
    )
    if lakebase_verified_with_unsupported_aws:
        cloud = by_cloud(competitor_cloud(str(competitor)), aws="AWS", azure="Azure", gcp="GCP")
        detail = (
            normal_comparison.detail
            if normal_comparison is not None
            and normal_comparison.kind == ComparisonKind.CAPABILITY_GAP
            and normal_comparison.winner_lane_id == "lakebase"
            and normal_comparison.margin is None
            else f"Lakebase exact proof verified; the {cloud} capability lane remained N/A."
        )
        return TowelAdjudication(
            cutoff_ms=cutoff_ms,
            lanes=frozen,
            censored_lower_bounds_ms=censored,
            comparison=ComparisonSnapshot(
                kind=ComparisonKind.CAPABILITY_GAP,
                winner_lane_id="lakebase",
                margin=None,
                detail=detail,
            ),
            public_result=(
                "Toweled after Lakebase exact proof verified · "
                f"{cloud} capability lane N/A · Lakebase wins the capability round"
            ),
        )

    if len(verified) == 1:
        winner = verified[0]
        opponent = "competitor" if winner == "lakebase" else "lakebase"
        # Neither a towel nor time-to-error proves the other lane ran out its bound.
        if opponent not in censored or (
            resolved_bound is not None and resolved_bound.winner_lane_id != winner
        ):
            detail = (
                f"{lanes[winner].name} verified; {lanes[opponent].name} did not finish."
            )
            return TowelAdjudication(
                cutoff_ms=cutoff_ms,
                lanes=frozen,
                censored_lower_bounds_ms=censored,
                comparison=ComparisonSnapshot(kind=ComparisonKind.NOT_COMPARABLE, detail=detail),
                public_result=f"Toweled · {detail} No declared winner · Margin N/A",
            )
        # The lane that finished wins over one the towel stopped, as at the bout's own limit.
        # Ryan (2026-10-03): "if round 6 finishes in say 15 seconds and AWS is still running
        # after 50 seconds and i throw the towel - Lakebase should be deemed the winner!"
        floor_display = _cutoff_display(censored[opponent])
        public_result = (
            f"{lanes[winner].name.upper()} WINS · TOWEL THROWN AT "
            f"{cutoff.removeprefix('>')} · MARGIN IS A LOWER BOUND"
        )
        if resolved_bound is not None:
            comparison = resolved_bound.model_copy(deep=True)
        else:
            comparison = ComparisonSnapshot(
                kind=ComparisonKind.ADJUDICATED_STOPPAGE,
                winner_lane_id=winner,
                margin=None,
                detail=(
                    f"{winner} exact proof preserved; {opponent} unfinished and censored "
                    f"{floor_display}. "
                    "No speed margin was calculated."
                ),
            )
        return TowelAdjudication(
            cutoff_ms=cutoff_ms,
            lanes=frozen,
            censored_lower_bounds_ms=censored,
            comparison=comparison,
            public_result=public_result,
        )

    return TowelAdjudication(
        cutoff_ms=cutoff_ms,
        lanes=frozen,
        censored_lower_bounds_ms=censored,
        comparison=ComparisonSnapshot(
            kind=ComparisonKind.NOT_COMPARABLE,
            winner_lane_id=None,
            margin=None,
            detail="No lane had an exact verified result at the towel cutoff.",
        ),
        public_result=(f"Toweled at {cutoff} · No exact result verified · No winner · Margin N/A"),
    )
