"""A restore request still on its way when a lane stops is waited for before the copy is gone.

Rounds 2 and 3 on Google Cloud send AlloyDB's ``clusters:restore`` from a worker thread
(`server/gcp_safe_change.py`). A towel, or the lane's time limit, cancels the lane, and cancelling
the await cannot stop that thread: the request can still reach Google, and Google can accept it
after cleanup's first read of the copy's name. Cleanup then reported the copy absent, and the round
could be released while Google went on making the copy.

A fake AlloyDB (no network, no Google) holds the request inside its thread until the test lets
Google answer. Each test stops the lane through its engine's own path (the towel's cancellation,
or the lane's bound) and cleans up as the manager does (`settle_pending_mutations`, then `reset`):

* a copy Google accepts once cleanup is under way is found and deleted before cleanup calls the
  round clean;
* while the request has not answered, cleanup calls nothing clean, and a later attempt finishes;
* a request whose thread had not begun when the lane stopped is never sent, and nothing waits for
  it.

Identifiers are placeholders, as in `test_gcp_safe_change`.
"""

from __future__ import annotations

import asyncio
import threading
import time
from collections.abc import Awaitable
from concurrent.futures import ThreadPoolExecutor
from dataclasses import dataclass, replace
from datetime import UTC, datetime, timedelta
from typing import Any

import pytest
from test_gcp_safe_change import (
    CONFIG,
    NOW,
    OWN_LABELS,
    PLAN,
    PROJECT,
    SCOPE,
    FakeAlloyDb,
    Reports,
    _sleep,
    cluster,
    instance,
)
from test_recovery import FakeRecoveryAdapter
from test_safe_change import FakeAdapter

from server.gcp_api import GcpError
from server.gcp_recovery import AlloyDbRecoveryAdapter
from server.gcp_safe_change import AlloyDbSafeChangeAdapter, AlloyDbSafeChangeConfig
from server.models import CompetitorId
from server.recovery import RecoveryContract, RecoveryEngine, RecoveryLaneArm, RecoveryResetError
from server.safe_change import (
    SafeChangeContract,
    SafeChangeEngine,
    SafeChangeProvider,
    SafeChangeResetError,
    SafeChangeResetResult,
)
from server.safe_change_live import SafeChangeControlPlaneError

ALLOYDB = CompetitorId.ALLOYDB_POSTGRES
ROUND_TWO_COPY = "adsc-ad-test-001-alloydb"
ROUND_THREE_COPY = "adrc-ad-test-001-alloydb"
#: Round 3's DELETE at the bell, as the source's clock read it; the recovery point is the second
#: before it.
OBSERVED_AT = datetime(2026, 11, 9, 20, 6, 53, 250000, tzinfo=UTC)


class HeldAlloyDb(FakeAlloyDb):
    """`FakeAlloyDb` with the restore request held on its way: its thread waits inside the call
    until the test lets Google answer. Google makes the copy as it accepts the request, and the
    copy reads CREATING from then on, as a restore in progress does."""

    def __init__(self, copy: str) -> None:
        super().__init__()
        self.copy = copy
        #: The request's thread is inside the call.
        self.sent = threading.Event()
        #: Google may answer it.
        self.answer = threading.Event()
        #: The thread has Google's answer.
        self.answered = threading.Event()
        #: What Google answers: None accepts the request; an error refuses it.
        self.refusal: GcpError | None = None
        #: Google accepts the request just after the next read of the copy's name has answered.
        self.answer_after_next_copy_read = False

    def get_cluster(self, region: str, name: str) -> dict[str, Any] | None:
        found = super().get_cluster(region, name)
        if name == self.copy and self.answer_after_next_copy_read:
            self.answer_after_next_copy_read = False
            if not self.answered.is_set():
                self.answer.set()
                assert self.answered.wait(5), "the held request never answered"
        return found

    def restore_cluster(self, region: str, name: str, *, source_cluster: str,
                        point_in_time: datetime, cluster_body: dict[str, Any]) -> dict[str, Any]:
        self.sent.set()
        try:
            assert self.answer.wait(10), "the test never let Google answer"
            if self.refusal is not None:
                raise self.refusal
            operation = super().restore_cluster(region, name, source_cluster=source_cluster,
                                                point_in_time=point_in_time,
                                                cluster_body=cluster_body)
            self.clusters[name] = cluster(name, labels=cluster_body["labels"], state="CREATING",
                                          backup=False)
            return operation
        finally:
            self.answered.set()


class _NoRowCursor:
    async def __aenter__(self) -> _NoRowCursor:
        return self

    async def __aexit__(self, *_exc: object) -> None:
        return None

    async def execute(self, statement: str, parameters: Any = ()) -> None:
        return None

    async def fetchone(self) -> None:
        return None


class SourceWithoutTheOrder:
    """A psycopg-shaped connection to the source, where Round 3's synthetic order is not."""

    closed = False

    def cursor(self) -> _NoRowCursor:
        return _NoRowCursor()

    async def commit(self) -> None:
        return None

    async def rollback(self) -> None:
        return None

    async def close(self) -> None:
        self.closed = True


async def source_connector(**_options: Any) -> SourceWithoutTheOrder:
    return SourceWithoutTheOrder()


class IncidentSource:
    """The source connection Round 3's bell deletes the incident on: it answers the contract's
    boundary, the second before the delete."""

    def __init__(self, contract: RecoveryContract) -> None:
        self.contract = contract

    async def execute(self, statement: str, parameters: Any = ()) -> None:
        raise AssertionError(statement)

    async def fetch_one(self, statement: str, parameters: Any = ()) -> tuple[object, ...]:
        assert statement == self.contract.delete_with_boundary_sql
        recovery_at = OBSERVED_AT.replace(microsecond=0) - timedelta(seconds=1)
        return (OBSERVED_AT, recovery_at, *self.contract.row)

    async def commit(self) -> None:
        return None

    async def rollback(self) -> None:
        return None

    async def close(self) -> None:
        return None


@dataclass
class Bout:
    """One round's engine and its AlloyDB lane's plan, over a `HeldAlloyDb`."""

    round_number: int
    api: HeldAlloyDb
    engine: Any
    plan: Any

    def lane(self) -> Awaitable[Any]:
        """The AlloyDB lane from the bell, through the engine's own lane."""

        bell = asyncio.Event()
        bell.set()
        started = {"started_ns": time.monotonic_ns()}
        if self.round_number == 2:
            return self.engine._run_lane(self.plan, bell, started, "nonce", None)
        return self.engine._run_lane(RecoveryLaneArm(plan=self.plan, evidence={}),
                                     IncidentSource(self.engine.contract), bell, started, None,
                                     None)

    async def cleanup(self) -> SafeChangeResetResult:
        """Cleanup as the manager runs it after a towel or a bout: settle, then reset."""

        await self.engine.settle_pending_mutations(ALLOYDB)
        return await self.engine.reset(ALLOYDB)


def bout(round_number: int, **bounds: float) -> Bout:
    copy = ROUND_TWO_COPY if round_number == 2 else ROUND_THREE_COPY
    api = HeldAlloyDb(copy)
    options: dict[str, Any] = {"api": api, "password": lambda: "pw-from-secret-manager",
                               "connector": source_connector, "sleep": _sleep, "now": lambda: NOW}
    engine: Any
    if round_number == 2:
        lakebase = FakeAdapter(provider=SafeChangeProvider.LAKEBASE, name="Lakebase",
                               source_id="projects/ad-test-001/branches/production", scope=SCOPE,
                               contract=SafeChangeContract())
        alloydb: Any = AlloyDbSafeChangeAdapter(CONFIG, **options)
        engine = SafeChangeEngine(scope=SCOPE, lakebase=lakebase, competitors={ALLOYDB: alloydb},
                                  **bounds)
    else:
        lakebase = FakeRecoveryAdapter(SafeChangeProvider.LAKEBASE, "Lakebase", [])
        alloydb = AlloyDbRecoveryAdapter(CONFIG, **options)
        engine = RecoveryEngine(scope=SCOPE, lakebase=lakebase, competitors={ALLOYDB: alloydb},
                                **bounds)
    _lakebase, plan = engine.plans_for(ALLOYDB)
    assert plan.artifact_id == copy
    return Bout(round_number, api, engine, plan)


@pytest.mark.parametrize("round_number", [2, 3])
@pytest.mark.parametrize("child", [False, True])
@pytest.mark.parametrize("label", [
    "owner", "safe-change-source-id", "anti-demo-round", "anti-demo-purpose", "anti-demo-contract",
])
async def test_missing_source_never_authorizes_a_foreign_copy_or_child(round_number, child, label):
    current = bout(round_number)
    api = current.api
    api.clusters.pop(current.plan.source_id)
    labels = dict(OWN_LABELS)
    if round_number == 3:
        labels["anti-demo-contract"] = "recovery-v1"
    live = api.clusters[api.copy] = cluster(api.copy, labels=labels)
    primary = api.instances[(api.copy, f"{api.copy}-primary")] = instance(api.copy, labels=labels)
    (primary if child else live)["labels"][label] = "different"

    refusal = SafeChangeResetError if round_number == 2 else RecoveryResetError
    with pytest.raises(refusal) as pending:
        await current.cleanup()
    assert not pending.value.result.lanes["competitor"].ok
    lane = current.engine.competitors[ALLOYDB]
    if round_number == 3:
        assert f"get-cluster:{current.plan.source_id}" in api.calls
        await lane.abandon_recovery(current.plan)
    else:
        await lane.abandon_isolated(current.plan)
    assert not api.delete_force and api.copy in api.clusters


@pytest.mark.parametrize("has_primary", [False, True])
async def test_recovery_reset_can_clear_a_verified_copy_after_the_source_is_gone(has_primary):
    current = bout(3)
    api = current.api
    api.clusters.pop(current.plan.source_id)
    labels = {**OWN_LABELS, "anti-demo-contract": "recovery-v1"}
    api.clusters[api.copy] = cluster(api.copy, labels=labels)
    if has_primary:
        api.instances[(api.copy, f"{api.copy}-primary")] = instance(api.copy, labels=labels)
    result = await current.cleanup()
    assert result.lanes["competitor"].ok and not result.lanes["competitor"].already_absent
    assert api.copy not in api.clusters and api.delete_force == [has_primary]


async def stop_lane_mid_request(current: Bout, stop: str) -> None:
    """Run the lane from the bell and stop it while its restore request is on its way: by the
    towel's cancellation, or by the lane's own bound."""

    lane = asyncio.create_task(current.lane())
    assert await asyncio.to_thread(current.api.sent.wait, 5), "the lane never sent its restore"
    if stop == "towel":
        lane.cancel()
        with pytest.raises(asyncio.CancelledError):
            # The cancelled lane's teardown does not wait for Google's answer.
            await asyncio.wait_for(lane, timeout=2)
    else:
        result = await asyncio.wait_for(lane, timeout=5)
        assert result.timed_out
    assert not current.api.answered.is_set()


@pytest.mark.parametrize("stop", ["towel", "time limit"])
@pytest.mark.parametrize("round_number", [2, 3])
async def test_a_copy_google_accepts_after_the_lane_stopped_is_deleted_before_cleanup_ends(
    round_number: int, stop: str
) -> None:
    current = bout(round_number, **({"run_timeout_seconds": 0.3} if stop == "time limit" else {}))
    api = current.api
    try:
        await stop_lane_mid_request(current, stop)
        # Google accepts the request just after cleanup's first read of the copy answers absent,
        # or, when cleanup reads nothing while it waits for the answer, a moment into that wait.
        api.answer_after_next_copy_read = True
        cleanup = asyncio.create_task(current.cleanup())
        await asyncio.wait({cleanup}, timeout=0.2)
        api.answer.set()
        result = await asyncio.wait_for(cleanup, timeout=10)
    finally:
        api.answer.set()

    lane = result.lanes["competitor"]
    assert lane.ok
    # Not "already absent": cleanup found the copy Google accepted, and deleted it.
    assert not lane.already_absent
    assert api.delete_force == [False]  # The interrupted restore never created a primary.
    assert api.copy not in api.clusters


@pytest.mark.parametrize("round_number", [2, 3])
async def test_cleanup_calls_nothing_clean_while_the_request_has_not_answered(
    round_number: int,
) -> None:
    current = bout(round_number, reset_timeout_seconds=1.0)
    api = current.api
    refusal = SafeChangeResetError if round_number == 2 else RecoveryResetError
    try:
        await stop_lane_mid_request(current, "towel")
        # Google stays silent past cleanup's bound: nobody knows yet whether the copy exists.
        with pytest.raises(refusal) as pending:
            await current.cleanup()
        assert not pending.value.result.lanes["competitor"].ok
        assert api.delete_force == [] and not api.answered.is_set()

        # Google accepts the request; the next attempt finds the copy and deletes it.
        api.answer.set()
        assert await asyncio.to_thread(api.answered.wait, 5)
        assert api.clusters[api.copy]["state"] == "CREATING"
        result = await current.cleanup()
    finally:
        api.answer.set()

    lane = result.lanes["competitor"]
    assert lane.ok and not lane.already_absent
    assert api.delete_force == [False]
    assert api.copy not in api.clusters


async def test_the_wait_is_bounded_and_a_request_google_refused_leaves_nothing_waited_for() -> None:
    api = HeldAlloyDb(ROUND_TWO_COPY)
    config = AlloyDbSafeChangeConfig(**{**CONFIG.__dict__, "request_settle_seconds": 0.1})
    lane = AlloyDbSafeChangeAdapter(config, api=api,  # type: ignore[arg-type]
                                    password=lambda: "pw-from-secret-manager",
                                    connector=source_connector, sleep=_sleep, now=lambda: NOW)
    try:
        restore = asyncio.create_task(lane.create_isolated(PLAN, Reports()))
        assert await asyncio.to_thread(api.sent.wait, 5)
        restore.cancel()
        with pytest.raises(asyncio.CancelledError):
            await restore
        # Unanswered within the bound: absence is not proven, and the refusal says why.
        with pytest.raises(SafeChangeControlPlaneError,
                           match="restore request .* has not answered") as unknown:
            await lane.inspect_artifact(PLAN)
        assert PROJECT not in str(unknown.value)

        # Google refuses it: nothing was made, and nothing is waited for any more.
        api.refusal = GcpError("the restore of r2-src into the copy was refused: "
                               "FAILED_PRECONDITION: too recent", status=400,
                               code="FAILED_PRECONDITION")
        api.answer.set()
        assert await asyncio.to_thread(api.answered.wait, 5)
        assert await asyncio.wait_for(lane.inspect_artifact(PLAN), timeout=2) is None
    finally:
        api.answer.set()
    assert api.delete_force == []


async def test_a_request_whose_thread_had_not_begun_is_never_sent_and_never_waited_for() -> None:
    loop = asyncio.get_running_loop()
    # One worker, so the restore request queues behind a call that holds it.
    one = ThreadPoolExecutor(max_workers=1)
    loop.set_default_executor(one)
    api = HeldAlloyDb(ROUND_TWO_COPY)
    lane = AlloyDbSafeChangeAdapter(CONFIG, api=api,  # type: ignore[arg-type]
                                    password=lambda: "pw-from-secret-manager",
                                    connector=source_connector, sleep=_sleep, now=lambda: NOW)
    hold = threading.Event()
    try:
        await lane.preflight(PLAN)  # the source is read, so the restore is the lane's next call
        busy = loop.run_in_executor(None, hold.wait, 5)
        restore = asyncio.create_task(lane.create_isolated(PLAN, Reports()))
        for _ in range(5):
            await asyncio.sleep(0)
        restore.cancel()
        with pytest.raises(asyncio.CancelledError):
            await restore
        hold.set()
        await busy
        inspected = await asyncio.wait_for(lane.inspect_artifact(PLAN), timeout=2)
    finally:
        hold.set()
        api.answer.set()
    assert inspected is None
    assert not api.sent.is_set() and api.restore_points == []


@pytest.mark.parametrize("round_number", [2, 3])
@pytest.mark.parametrize("pause", ["inspection", "delete", "absent"])
async def test_reset_drains_the_whole_shielded_abandon_after_its_wait_expires(
    round_number, pause, monkeypatch,
):
    current = bout(round_number, cancel_teardown_timeout_seconds=0.01)
    lane = current.engine.competitors[ALLOYDB]
    api = current.api
    api.clusters[api.copy] = cluster(api.copy, labels=lane._labels(current.plan))
    read, delete = api.get_cluster, api.delete_cluster
    entered, finish = threading.Event(), threading.Event()

    def hold(phase):
        if pause == phase and not entered.is_set():
            entered.set()
            assert finish.wait(5)

    def get_cluster(region, name):
        result = read(region, name)
        hold("inspection")
        return result

    def delete_cluster(region, name, **options):
        operation = delete(region, name, **options)
        hold("delete")
        api.clusters.pop(name, None)
        hold("absent")  # A GET would already see a 404, but the worker hasn't answered.
        return operation

    monkeypatch.setattr(api, "get_cluster", get_cluster)
    monkeypatch.setattr(api, "delete_cluster", delete_cluster)
    try:
        await current.engine._abandon_lane(current.plan, lane)
        assert await asyncio.to_thread(entered.wait, 2)
        # A second teardown must not replace the first pending attempt or send another DELETE.
        await current.engine._abandon_lane(current.plan, lane)
        waiting = asyncio.create_task(lane.settle_pending_mutations())
        await asyncio.sleep(0)
        assert not waiting.done()
        waiting.cancel()
        with pytest.raises(asyncio.CancelledError):
            await waiting

        # A cancelled waiter and a bounded reset must both leave the original attempt intact.
        lane.config = replace(CONFIG, request_settle_seconds=0)
        refusal = SafeChangeControlPlaneError if round_number == 2 else RecoveryResetError
        with pytest.raises(refusal):
            await current.engine.reset(ALLOYDB)
        assert api.calls.count(f"get-cluster:{api.copy}") == 1
    finally:
        lane.config = CONFIG
        finish.set()
    result = await asyncio.wait_for(current.cleanup(), 2)
    assert result.lanes["competitor"].already_absent and api.delete_force == [False]


@pytest.mark.parametrize("abandon", [False, True])
async def test_a_cancelled_delete_worker_must_settle_before_reusing_the_copy(abandon) -> None:
    api = FakeAlloyDb()
    api.clusters[PLAN.artifact_id] = cluster(PLAN.artifact_id, labels=OWN_LABELS)
    lane = AlloyDbSafeChangeAdapter(
        CONFIG, api=api, password=lambda: "", connector=source_connector, sleep=_sleep,  # type: ignore[arg-type]
    )
    entered, finish = threading.Event(), threading.Event()

    def held_delete(region, name, *, force, etag):
        assert not force and etag is None
        entered.set()
        assert finish.wait(5)
        api.clusters.pop(name)
        return None

    api.delete_cluster = held_delete  # type: ignore[method-assign]
    artifact = await lane.inspect_artifact(PLAN)
    assert artifact is not None
    deleting = asyncio.create_task(lane.abandon_isolated(PLAN) if abandon else
                                   lane.delete_isolated(PLAN, artifact, Reports()))
    try:
        assert await asyncio.to_thread(entered.wait, 2)
        deleting.cancel()
        with pytest.raises(asyncio.CancelledError):
            await deleting
        settling = asyncio.create_task(lane.settle_pending_mutations())
        await asyncio.sleep(0)
        assert not settling.done() and PLAN.artifact_id in api.clusters
    finally:
        finish.set()
    await asyncio.wait_for(settling, 2)
    assert await lane.inspect_artifact(PLAN) is None
