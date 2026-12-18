"""A late towel freezes exact reads, but only the race engine can compare them."""

from __future__ import annotations

import asyncio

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
from tests import test_round4_race as r4
from tests import test_round6_race as r6
from tests.test_manager import sealed_receipt, wait_for_state, wait_for_towel
from tests.test_terminal_release import HangingReleaseOf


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
        created = await manager.create(SessionCreate(
            competitor=CompetitorId.AURORA_SERVERLESS_V2, primary_persona="software_engineer",
            corners=[Corner.PERFORMANCE], round_id=round_id,
        ))
        await manager.start_arm(created.id)
        await wait_for_state(manager, created.id, SessionState.ARMED)
        await manager.start_run(created.id)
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

        stopped = await manager.start_towel(created.id)
        store.answer()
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
        await wait_for_towel(manager, created.id, "ready")
        receipt = await sealed_receipt(created.id)
        assert receipt.outcome == ("declared" if resolved else "stopped_short")
        assert receipt.comparison_kind == expected and receipt.winner_lane_id == winner
        assert receipt.margin_ms == (100 if winner else None)
        assert receipt.lakebase.state == receipt.opponent_lane.state == "verified"
        assert not receipt.lakebase.lower_bound and not receipt.opponent_lane.lower_bound
        assert (receipt.lakebase.ms, receipt.opponent_lane.ms) == (1_000, 1_100)
    finally:
        store.answer()
        await manager.close()
