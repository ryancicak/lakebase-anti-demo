"""A late towel freezes exact reads, but only the race engine can compare them."""

from __future__ import annotations

import asyncio
from dataclasses import replace

import pytest

from server.manager import RunManager
from server.models import (
    ComparisonKind,
    CompetitorId,
    Corner,
    LaneState,
    RoundId,
    SessionCreate,
    SessionState,
)
from server.receipts import derive_receipt
from tests import test_round4_race as r4
from tests import test_round6_race as r6
from tests.test_manager import sealed_receipt, wait_for_state, wait_for_towel
from tests.test_terminal_release import HangingReleaseOf


async def start_race(manager, round_id):
    created = await manager.create(SessionCreate(
        competitor=CompetitorId.AURORA_SERVERLESS_V2, primary_persona="software_engineer",
        corners=[Corner.PERFORMANCE], round_id=round_id,
    ))
    await manager.start_arm(created.id)
    armed = await wait_for_state(manager, created.id, SessionState.ARMED)
    accepted = await manager.start_run(created.id)
    assert "proof_nonce" not in accepted.lanes["lakebase"].evidence
    return armed


def metrics(snapshot):
    return {(metric.spec_id, metric.lane_id): metric.value for metric in snapshot.metrics}


@pytest.mark.parametrize(("round_id", "stage"), [
    (RoundId.PUT_MODEL_SCORE_IN_APP, "diagnostics"),
    (RoundId.PUT_MODEL_SCORE_IN_APP, "resolved_tie"),
    (RoundId.PUT_MODEL_SCORE_IN_APP, "resolved_win"),
    (RoundId.ANALYZE_LIVE_ORDERS, "guardrail"),
    (RoundId.ANALYZE_LIVE_ORDERS, "diagnostics"),
    (RoundId.ANALYZE_LIVE_ORDERS, "resolved_tie"),
    (RoundId.ANALYZE_LIVE_ORDERS, "resolved_win"),
])
async def test_towel_after_both_exact_reads_uses_only_the_engine_ruling(
    round_id, stage, monkeypatch,
) -> None:
    # The real pollers start at zero, both miss at 900ms, then see their
    # exact rows at 1000 and 1100ms. A miss starting at 1000 proves a win.
    bell = iter([0])
    now_ms = 900
    second_reading = asyncio.Event()
    first_finished = asyncio.Event()
    extra_misses = 2 if stage == "resolved_win" else 0

    def clock_ns():
        return next(bell, now_ms * 1_000_000)

    def manager_clock_ns():
        return 1_200_000_000 if first_finished.is_set() else 0

    async def arrives(lane_id):
        nonlocal now_ms, extra_misses
        if lane_id == "lakebase":
            await second_reading.wait()
            now_ms = 1_000
            first_finished.set()
        else:
            second_reading.set()
            await first_finished.wait()
            if extra_misses:
                extra_misses -= 1
                return False
            now_ms = 1_100
        return True

    store = HangingReleaseOf(phase="run_committed")
    if round_id == RoundId.PUT_MODEL_SCORE_IN_APP:
        source = r4.FakeSource(commit_delay=0)
        read = r4.FakeReader.read

        async def timed_read(reader, entity_id):
            row = await read(reader, entity_id)
            if row != r4.BASELINE and not await arrives(reader.lane.lane_id):
                return r4.BASELINE
            return row

        monkeypatch.setattr(r4.FakeReader, "read", timed_read)
        engine = r4.engine(
            source, r4.FakeLane("lakebase", source, delay=0),
            r4.FakeLane("competitor", source, delay=0), clock_ns=clock_ns,
        )
        manager = RunManager(
            model_score_factory=lambda _: engine, lease_store=store, clock_ns=manager_clock_ns,
        )
    else:
        class Lane(r6.FakeLane):
            async def read_history(self, order):
                return await super().read_history(order) and await arrives(self.lane_id)

            async def read_source(self, order_id):
                if stage == "guardrail" and order_id != r6.BASELINE.order_id:
                    await hold()
                return await super().read_source(order_id)

        engine = r6.engine(
            Lane("lakebase", "Lakebase"), Lane("competitor", "AWS"),
            clock_ns=clock_ns, lane_timeout_seconds=5,
        )
        manager = RunManager(
            live_orders_factory=lambda _: engine, lease_store=store, clock_ns=manager_clock_ns,
        )

    blocked = asyncio.Event()
    resolved = stage.startswith("resolved_")

    async def hold(*_):
        blocked.set()
        await asyncio.Event().wait()  # the towel cancels the runner

    if stage == "diagnostics":
        monkeypatch.setattr(engine.lanes[0], "evidence", hold)
    try:
        created = await start_race(manager, round_id)
        async with asyncio.timeout(3):
            await (store.release_started if resolved else blocked).wait()
            # The guardrail runs alongside the verifiers.
            while True:
                live = await manager.get(created.id)
                if all(lane.state == LaneState.VERIFIED for lane in live.lanes.values()):
                    break
                await asyncio.sleep(0)
        assert live.state == SessionState.RUNNING and live.comparison is None
        assert live.lanes["lakebase"].elapsed_ms == 1_000
        assert live.lanes["competitor"].elapsed_ms == 1_100
        if round_id == RoundId.PUT_MODEL_SCORE_IN_APP:
            update = source.commits[0]
            nonce = update.proof_nonce
            assert metrics(live)["delta_commit_version", None] == source.version
            for lane in live.lanes.values():
                assert lane.evidence["score"] == update.score
                assert lane.evidence["model_version"] == update.model_version
                assert lane.evidence["delta_version"] == source.version
                assert metrics(live)["bell_to_exact_read_ms", lane.id] == lane.elapsed_ms
                if resolved:
                    assert lane.evidence["lane"] == lane.id  # post-race diagnostics
        else:
            orders = {order.status: order for order in engine.lanes[0].source.values()}
            nonce = orders["checkout"].proof_nonce
            for lane in live.lanes.values():
                assert lane.evidence["order_id"] == orders["checkout"].order_id
                assert metrics(live)["bell_to_exact_history_ms", lane.id] == lane.elapsed_ms
                if stage != "guardrail":
                    assert metrics(live)["checkout_verified", lane.id] is True
                    assert lane.evidence["checkout_guardrail_order_id"] == (
                        orders["checkout-guardrail"].order_id
                    )
                if resolved:
                    assert lane.evidence["history_reads"] == lane.attempts
        assert nonce != created.lanes["lakebase"].evidence["proof_nonce"]

        stopped = await manager.start_towel(created.id)
        store.answer()
        assert stopped.metrics == live.metrics
        for key, lane in stopped.lanes.items():
            assert lane.evidence == live.lanes[key].evidence
            assert lane.evidence["proof_nonce"] == nonce
        expected = {
            "guardrail": ComparisonKind.NOT_COMPARABLE,
            "diagnostics": ComparisonKind.NOT_COMPARABLE,
            "resolved_tie": ComparisonKind.TIE,
            "resolved_win": ComparisonKind.MEASURED,
        }[stage]
        winner = "lakebase" if stage == "resolved_win" else None
        assert stopped.state == SessionState.TOWELLED
        assert stopped.towel.retains_normal_result == resolved
        assert stopped.towel.censored_lower_bounds_ms == {}
        assert stopped.comparison.kind == expected
        assert stopped.comparison.winner_lane_id == winner
        if winner:
            assert stopped.comparison.margin.value == 100
        else:
            assert stopped.comparison.margin is None
        if not resolved:
            assert "Comparison incomplete" in stopped.remembered_result
        assert live.elapsed_comparison() is None
        settled = await wait_for_towel(manager, created.id, "ready")
        assert settled.metrics == stopped.metrics
        assert settled.lanes == stopped.lanes
        receipt = await sealed_receipt(created.id)
        assert receipt.outcome == ("declared" if resolved else "stopped_short")
        assert receipt.comparison_kind == expected and receipt.winner_lane_id == winner
        assert receipt.margin_ms == (100 if winner else None)
        assert receipt.lakebase.state == receipt.opponent_lane.state == "verified"
        assert not receipt.lakebase.lower_bound and not receipt.opponent_lane.lower_bound
        assert (receipt.lakebase.ms, receipt.opponent_lane.ms) == (1_000, 1_100)
        if resolved:
            # Neither a stale declaration without a ruling nor a retained
            # comparison without its checkout proof can survive serialization.
            incomplete = settled.model_copy(
                update={"state": SessionState.VERIFIED, "towel": None, "comparison": None},
            )
            refused = derive_receipt(incomplete, "run_finished")
            assert refused.outcome == "stopped_short" and refused.margin_ms is None
            if round_id == RoundId.ANALYZE_LIVE_ORDERS:
                unguarded = settled.model_copy(deep=True)
                del unguarded.lanes["competitor"].evidence["checkout_guardrail_read_ms"]
                refused = derive_receipt(unguarded, "towel_finished")
                assert refused.comparison_kind == ComparisonKind.NOT_COMPARABLE
                assert refused.winner_lane_id is refused.margin_ms is None
    finally:
        store.answer()
        await manager.close()


@pytest.mark.parametrize("round_id", [RoundId.PUT_MODEL_SCORE_IN_APP, RoundId.ANALYZE_LIVE_ORDERS])
@pytest.mark.parametrize("stage", ["progress", "diagnostics", "release", "still_running"])
@pytest.mark.parametrize("slow", ["lakebase", "competitor"])
async def test_a_real_failed_poller_is_not_an_unfinished_clock(
    round_id, stage, slow, monkeypatch,
) -> None:
    """Same verified sibling in all cases; only a genuinely active poller can lose."""
    store = HangingReleaseOf(phase="run_committed")
    active = stage == "still_running"
    error = None if active else "The integration reported terminal failure"
    fast = "lakebase" if slow == "competitor" else "competitor"
    keys = ("lakebase", "competitor")
    if round_id == RoundId.PUT_MODEL_SCORE_IN_APP:
        source = r4.FakeSource(commit_delay=0)
        lanes = [
            r4.FakeLane(key, source, delay=60 if key == slow else 0,
                        failure=error if key == slow else None)
            for key in keys
        ]
        engine = r4.engine(source, *lanes)
        manager = RunManager(model_score_factory=lambda _: engine, lease_store=store)
        progress_method = "_apply_model_score_progress"
        exact_metric = "exact_row_verified"
    else:
        lanes = [
            r6.FakeLane(key, key, arrives_on_read=None if key == slow else 3,
                        failure_after_start=error if key == slow else None)
            for key in keys
        ]
        engine = r6.engine(*lanes, lane_timeout_seconds=5)
        manager = RunManager(live_orders_factory=lambda _: engine, lease_store=store)
        progress_method = "_apply_live_orders_progress"
        exact_metric = "exact_order_verified"
    blocked = asyncio.Event()

    async def hold(*_):
        blocked.set()
        await asyncio.Event().wait()

    if stage == "diagnostics":
        monkeypatch.setattr(lanes[0], "evidence", hold)
    elif stage == "progress":
        progress = getattr(manager, progress_method)

        async def delayed_progress(record, lane_id, phase, status, elapsed):
            if phase == "failed":
                await hold()
            await progress(record, lane_id, phase, status, elapsed)

        monkeypatch.setattr(manager, progress_method, delayed_progress)
    try:
        armed = await start_race(manager, round_id)
        async with asyncio.timeout(3):
            if not active:
                await (store.release_started if stage == "release" else blocked).wait()
            while True:
                live = await manager.get(armed.id)
                if live.lanes[fast].state == LaneState.VERIFIED and (
                    round_id != RoundId.ANALYZE_LIVE_ORDERS or len(engine.readings.guardrails) == 2
                ):
                    break
                await asyncio.sleep(0)
        assert live.lanes[slow].state == (LaneState.VERIFYING if active else LaneState.FAILED)
        stopped = await manager.start_towel(armed.id)
        store.answer()
        assert stopped.lanes[fast].state == LaneState.VERIFIED
        assert metrics(stopped)[exact_metric, fast] is True
        assert (
            stopped.lanes[fast].evidence["proof_nonce"] != armed.lanes[fast].evidence["proof_nonce"]
        )
        # Both the replay and the share caption read the common evidence
        # from Lakebase even when the other lane was the only exact read.
        assert stopped.lanes[slow].evidence["proof_nonce"] == (
            stopped.lanes[fast].evidence["proof_nonce"]
        )
        if round_id == RoundId.ANALYZE_LIVE_ORDERS:
            assert all(metrics(stopped)["checkout_verified", key] is True for key in keys)
        assert stopped.comparison.margin is None
        if active:
            assert stopped.comparison.kind == ComparisonKind.ADJUDICATED_STOPPAGE
            assert stopped.comparison.winner_lane_id == fast
            assert stopped.towel.censored_lower_bounds_ms == {slow: stopped.towel.cutoff_ms}
        else:
            assert metrics(stopped)[exact_metric, slow] is False
            assert stopped.comparison.kind == ComparisonKind.NOT_COMPARABLE
            assert stopped.comparison.winner_lane_id is None
            assert stopped.towel.censored_lower_bounds_ms == {}
            assert stopped.lanes[slow].state == LaneState.FAILED
            assert stopped.lanes[slow].error == error
            assert stopped.lanes[slow].elapsed_ms is None
            assert stopped.lanes[slow].censored_floor_ms is None
        await wait_for_towel(manager, armed.id, "ready")
        receipt = await sealed_receipt(armed.id)
        assert receipt.comparison_kind == stopped.comparison.kind
        assert receipt.winner_lane_id == (fast if active else None)
        assert receipt.margin_ms is None
        other = receipt.lakebase if slow == "lakebase" else receipt.opponent_lane
        assert other.lower_bound == active
        assert other.ms == (stopped.towel.cutoff_ms if active else None)
        if not active:
            assert other.state == "failed" and other.reason == error
        if stage == "release":
            assert error in receipt.failure
    finally:
        store.answer()
        await manager.close()


@pytest.mark.parametrize("stage", ["failed", "pending", "during_transition", "single_source"])
async def test_checkout_must_have_already_verified_when_the_towel_lands(stage, monkeypatch):
    store = HangingReleaseOf(phase="run_committed")
    attempted = asyncio.Event()
    allow_checkout = asyncio.Event()
    history_seen = asyncio.Event()

    class Lane(r6.FakeLane):
        async def read_history(self, order):
            found = await super().read_history(order)
            if found and self.lane_id in engine.readings.commit_ack_ms:
                history_seen.set()
            return found

        async def read_source(self, order_id):
            if order_id != r6.BASELINE.order_id:
                attempted.set()
                if stage in {"failed", "single_source"}:
                    return None  # the separate checkout did not read back
                await allow_checkout.wait()
            return await super().read_source(order_id)

    lanes = [Lane("lakebase", "Lakebase")]
    if stage != "single_source":
        lanes.append(r6.FakeLane("competitor", "AWS", arrives_on_read=None))
    engine = r6.engine(*lanes, lane_timeout_seconds=5)
    manager = RunManager(live_orders_factory=lambda _: engine, lease_store=store)
    if stage == "during_transition":
        transition = manager._transition_bout_to_towel
        check = engine._guardrail
        checked = asyncio.Event()

        async def signal_checkout(lane, order):
            guard = await check(lane, order)
            if lane.lane_id == "lakebase":
                checked.set()
            return guard

        monkeypatch.setattr(engine, "_guardrail", signal_checkout)

        async def finish_checkout_during_transition(record, operator):
            allow_checkout.set()
            await asyncio.wait_for(checked.wait(), timeout=2)
            assert set(engine.readings.guardrails) == {"lakebase", "competitor"}
            await transition(record, operator)

        monkeypatch.setattr(manager, "_transition_bout_to_towel", finish_checkout_during_transition)
    try:
        armed = await start_race(manager, RoundId.ANALYZE_LIVE_ORDERS)
        async with asyncio.timeout(3):
            await attempted.wait()
            await history_seen.wait()
            if stage == "single_source":
                await store.release_started.wait()
        stopped = await manager.start_towel(armed.id)
        store.answer()
        assert stopped.comparison.kind == ComparisonKind.NOT_COMPARABLE
        assert stopped.comparison.winner_lane_id is stopped.comparison.margin is None
        assert not stopped.towel.retains_normal_result
        assert stopped.lanes["lakebase"].state == LaneState.VERIFIED
        if stage in {"failed", "single_source"}:
            assert metrics(stopped)["checkout_verified", "lakebase"] is False
            assert stopped.failure
        else:
            assert ("checkout_verified", "lakebase") not in metrics(stopped)
        await wait_for_towel(manager, armed.id, "ready")
        receipt = await sealed_receipt(armed.id)
        assert receipt.outcome == "stopped_short" and receipt.failure
        assert receipt.comparison_kind == ComparisonKind.NOT_COMPARABLE
        assert receipt.winner_lane_id is receipt.margin_ms is None
    finally:
        allow_checkout.set()
        store.answer()
        await manager.close()


async def test_an_incomplete_returned_guardrail_set_cannot_declare_a_natural_win():
    class DropsOneProof(r6.Round6RaceEngine):
        async def run(self, *args):
            result = await super().run(*args)
            return replace(result, guardrails={"lakebase": result.guardrails["lakebase"]})

    engine = DropsOneProof(
        (r6.FakeLane("lakebase", "Lakebase"), r6.FakeLane("competitor", "AWS")),
        baseline=r6.BASELINE, poll_seconds=0.001,
    )
    manager = RunManager(live_orders_factory=lambda _: engine)
    try:
        armed = await start_race(manager, RoundId.ANALYZE_LIVE_ORDERS)
        failed = await wait_for_state(manager, armed.id, SessionState.FAILED)
        assert failed.comparison.kind == ComparisonKind.NOT_COMPARABLE
        assert failed.comparison.winner_lane_id is failed.comparison.margin is None
        assert all(lane.state == LaneState.VERIFIED for lane in failed.lanes.values())
        receipt = await sealed_receipt(armed.id)
        assert receipt.outcome == "stopped_short" and receipt.margin_ms is None
    finally:
        await manager.close()


@pytest.mark.parametrize("round_id", [RoundId.PUT_MODEL_SCORE_IN_APP, RoundId.ANALYZE_LIVE_ORDERS])
async def test_towel_during_release_preserves_an_adjudicated_lane_deadline(round_id):
    store = HangingReleaseOf(phase="run_committed")

    def clock_ns():
        if engine.readings is None:
            return 0
        # The exact read is at one second; only then advance past the bound.
        return 920_000_000_000 if "lakebase" in engine.readings.outcomes else 1_000_000_000

    if round_id == RoundId.PUT_MODEL_SCORE_IN_APP:
        source = r4.FakeSource(commit_delay=0)
        engine = r4.engine(
            source, r4.FakeLane("lakebase", source, delay=0),
            r4.FakeLane("competitor", source, delay=60), timeout=900, clock_ns=clock_ns,
        )
        factory = {"model_score_factory": lambda _: engine}
    else:
        engine = r6.engine(
            r6.FakeLane("lakebase", "Lakebase"),
            r6.FakeLane("competitor", "AWS", arrives_on_read=None),
            clock_ns=clock_ns, lane_timeout_seconds=900,
        )
        factory = {"live_orders_factory": lambda _: engine}
    manager = RunManager(**factory, lease_store=store, clock_ns=clock_ns)
    try:
        armed = await start_race(manager, round_id)
        await asyncio.wait_for(store.release_started.wait(), timeout=3)
        stopped = await manager.start_towel(armed.id)
        store.answer()
        assert stopped.towel.cutoff_ms > 900_000
        assert stopped.towel.censored_lower_bounds_ms == {"competitor": 900_000}
        assert stopped.comparison.kind == ComparisonKind.ADJUDICATED_STOPPAGE
        assert stopped.comparison.winner_lane_id == "lakebase"
        assert stopped.comparison.margin is None
        await wait_for_towel(manager, armed.id, "ready")
        receipt = await sealed_receipt(armed.id)
        assert receipt.opponent_lane.timed_out and receipt.opponent_lane.ms == 900_000
        assert receipt.winner_lane_id == "lakebase" and receipt.margin_ms is None
    finally:
        store.answer()
        await manager.close()
