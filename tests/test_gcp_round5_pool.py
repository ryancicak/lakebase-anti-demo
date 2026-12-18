"""server/gcp_round5_pool.py: AWS's Round 5 setup sequencing, with AlloyDB's managed pool timed.

The sequencing (fence, journal intent before the bell, shared gate and launch barrier, cleanup
handoffs, restart reconcile) is AWS's own, inherited. These pin that AlloyDB's pool rides it: the
one patch is the bell's timed mutation, journaled before and after; the competitor's runner is
staged while the pool comes up and released once the runner's gate commits through 6432; cleanup is
the baseline reset; and a restart's reconcile finds a pool left on and resets it. Google's API and
the runner's gate are a fake that behaves as Phase 0 measured; `MeasuredGcp` plays each pool
switch on a clock as bout 6 measured it (FINDINGS 61), its record showing the switch only when the
switch's operation ends. The reset asserts the cleanup's authority again while it runs, and the
asserting never changes how the reset ends (FINDINGS 88; end to end through the shared fence and
journal in test_gcp_round5_cleanup_lease.py).

The arm's Lakebase wake rides the same orchestrator: `prepare` wakes the r5 endpoint (one
connection, ``SELECT 1`` through XX000, the API read ACTIVE) and holds it through the bell and the
ramp until the bout is cleaned up, its unrung arm is settled, or the cap passes: on Google the
ramp's pooled clients do not keep the endpoint awake (FINDINGS 58). Lakebase is a fake that behaves
as FINDINGS 3 and 54 saw it: IDLE between bouts, awake on connect, its proxy answering XX000 inside
the wake.
"""

from __future__ import annotations

import asyncio
import logging
import threading
from collections.abc import Sequence
from dataclasses import dataclass
from datetime import UTC, datetime, timedelta
from typing import Any

import psycopg
import pytest
from test_azure_round5_setup import Fence, MemoryJournal

from server import gcp_round5_pool
from server.connection_spike_journal import ResourceSpec
from server.connection_spike_live import (
    SETUP_DEADLINE_SECONDS,
    ConnectionSpikeCleanupError,
    ConnectionSpikeLiveConfigurationError,
    ConnectionSpikeLiveOperationError,
    ConnectionSpikeLiveSourceUnavailableError,
    ConnectionSpikeLiveTransientError,
)
from server.gcp_api import GcpClient, GcpError
from server.gcp_round5_pool import (
    ABSENCE_UPDATE_BOUND_SECONDS,
    GATE_BOUND_SECONDS,
    GATE_ID,
    RECORD_SETTLE_SECONDS,
    RESET_OPERATION_BOUND_SECONDS,
    ROUND5_MAX_CLIENT_CONN,
    TIMED_KIND,
    AlloyDbPool,
    GcpConnectionSpikeSetupOrchestrator,
    GcpRound5SetupConfig,
    LakebaseWake,
    PoolBusyError,
    PooledPathStart,
    PoolGateSpec,
    PoolReading,
    PoolSetupError,
    pool_state,
    wake_failure,
)

PROJECT = "example-project"
REGION = "us-west1"
CLUSTER = "lad-test-r5"
INSTANCE = "lad-test-r5-primary"
INSTANCE_ID = (f"projects/{PROJECT}/locations/{REGION}/clusters/{CLUSTER}/instances/{INSTANCE}")
HOST = "10.20.0.5"
RUNNERS = {"lakebase": "lad-test-r5-runner-0", "competitor": "lad-test-r5-runner-1"}
BOUT = "bout-gcp-1"
SEAL = "a" * 64
SPEC = PoolGateSpec(host=HOST, port=6432, dbname="anti_demo", project=PROJECT,
                    secret_id="lad-test-alloydb-password", username="postgres")


class FakeGcp:
    """AlloyDB's instance and its pool, and the runner's gate, as Phase 0 measured them.

    Each switch is recorded as the body the real client sends (`GcpClient._connection_pool_patch`),
    and the stored config reads as Phase 0's did after a switch: the ceiling and the mode in the
    pool's flags. `refusal` is a 400 every switch and every validation meets (FINDINGS 60). Here a
    switch lands at once and its operation reads finished; `reconciling` is an update the record
    says is still in flight (FINDINGS 61), which changes nothing else. `MeasuredGcp` gives each
    switch the time bout 6 measured.
    """

    def __init__(self) -> None:
        self.enabled = False
        self.limit: str | None = None
        self.mode: str | None = None
        self.patches: list[dict[str, Any]] = []
        self.bodies: list[dict[str, Any]] = []
        self.validated: list[dict[str, Any]] = []
        self.refusal: GcpError | None = None
        self.probes_since_switch = 0
        self.state = "READY"
        self.watchers = {name: "boot:1" for name in RUNNERS.values()}
        self.gate_calls: list[tuple[str, dict[str, Any]]] = []
        self.operations_waited: list[str] = []
        self.operations_read: list[str] = []
        self.reconciling = False
        self.instance_reads = 0

    # GcpClient
    def get_instance(self, region: str, cluster: str, instance: str) -> dict[str, Any] | None:
        assert (region, cluster, instance) == (REGION, CLUSTER, INSTANCE)
        self.instance_reads += 1
        config: dict[str, Any] = {"enabled": self.enabled}
        if self.enabled and self.limit is not None:
            config["flags"] = {"max_client_connections": self.limit, "pool_mode": self.mode}
        record = {"name": INSTANCE_ID, "ipAddress": HOST, "state": self.state,
                  "connectionPoolConfig": config}
        if self.reconciling:  # proto3 JSON leaves a false field out, as AlloyDB's record does
            record["reconciling"] = True
        return record

    def set_connection_pooling(self, region: str, cluster: str, instance: str, *, enabled: bool,
                               max_client_connections: int | None = None,
                               pool_mode: str = "transaction") -> dict[str, Any]:
        body = GcpClient._connection_pool_patch(enabled=enabled, pool_mode=pool_mode,
                                                max_client_connections=max_client_connections)
        if self.refusal is not None:
            raise self.refusal
        self.patches.append({"enabled": enabled, "max": max_client_connections})
        self.bodies.append(body)
        self.enabled, self.probes_since_switch = enabled, 0
        self.limit = str(max_client_connections) if enabled and max_client_connections else None
        self.mode = pool_mode.lower() if enabled else None
        return {"name": f"projects/{PROJECT}/locations/{REGION}/operations/op-{len(self.patches)}"}

    def validate_connection_pooling(self, region: str, cluster: str, instance: str, *,
                                    enabled: bool, max_client_connections: int | None = None,
                                    pool_mode: str = "transaction") -> None:
        assert (region, cluster, instance) == (REGION, CLUSTER, INSTANCE)
        self.validated.append(GcpClient._connection_pool_patch(
            enabled=enabled, pool_mode=pool_mode, max_client_connections=max_client_connections))
        if self.refusal is not None:
            raise self.refusal

    def wait_operation(self, api: str, operation: dict[str, Any], *,
                       bound_seconds: float) -> tuple[str, Any]:
        self.operations_waited.append(str(operation["name"]))
        return "Succeeded", {}

    def operation_state(self, api: str, operation: dict[str, Any]) -> tuple[str, Any]:
        self.operations_read.append(str(operation["name"]))
        return "Succeeded", {}

    # RunnerChannel
    def watcher_ready(self, vm: str) -> str | None:
        return self.watchers.get(vm)

    # gcp_round5_runner.runner_gate
    def gate(self, channel: Any, vm: str, spec: dict[str, Any]) -> dict[str, Any]:
        assert vm == RUNNERS["competitor"] and spec["port"] == 6432 and spec["host"] == HOST
        self.gate_calls.append((vm, spec))
        self.probes_since_switch += 1
        if not self.enabled or self.probes_since_switch <= 2:
            return {"committed": False, "refused": True, "error": "OperationalError"}
        return {"committed": True, "refused": False, "error": ""}


@dataclass
class Switch:
    """One pool switch AlloyDB accepted, on the fake clock: when it was asked for, when the record's
    config takes it, when the record settles, and when its operation ends."""

    enabled: bool
    limit: str | None
    mode: str | None
    requested: float
    flips: float
    settles: float
    ends: float
    error: dict[str, Any] | None = None


class MeasuredGcp(FakeGcp):
    """The same instance on a clock, each pool switch taking the time bout 6 measured.

    FINDINGS 61 (2026-11-10): a switch is an operation of about 2 min 13 s (`operation_seconds`).
    For all of it the instance record reads ``reconciling: true`` with the config from before the
    switch; the config flips `lead_seconds` before the record settles (5 s when measured), and the
    record settles `lag_seconds` after the operation ends (at its end when measured). The pooled
    port answers `pooler_seconds` after a switch-on was asked for, before its operation ends as
    bout 6's did, and goes on answering `drain_seconds` past a switch-off's end. `updates` are
    other updates in flight, as (start, end) on the clock (the lease's label change is one): the
    record reads reconciling through each and nothing else changes. `failure` is the error each
    switch made while it is set ends with; `stored_limit` is a ceiling AlloyDB keeps other than
    the one sent. `log` is what was read, asked and sent, and when.
    """

    def __init__(self, clock: Clock, *, operation_seconds: float = 133.0,
                 pooler_seconds: float = 80.0, lead_seconds: float = 5.0,
                 lag_seconds: float = 0.0, drain_seconds: float = 0.0) -> None:
        super().__init__()
        self.clock = clock
        self.operation_seconds, self.pooler_seconds = operation_seconds, pooler_seconds
        self.lead_seconds, self.lag_seconds = lead_seconds, lag_seconds
        self.drain_seconds = drain_seconds
        self.updates: list[tuple[float, float]] = []
        self.failure: dict[str, Any] | None = None
        self.stored_limit: str | None = None
        self.switches: list[Switch] = []
        self.log: list[tuple[float, str]] = []

    def whats(self) -> list[str]:
        return [what for _, what in self.log]

    def first(self, what: str) -> float:
        """When `what` first happened."""

        return next(when for when, logged in self.log if logged == what)

    def set_connection_pooling(self, region: str, cluster: str, instance: str, *, enabled: bool,
                               max_client_connections: int | None = None,
                               pool_mode: str = "transaction") -> dict[str, Any]:
        body = GcpClient._connection_pool_patch(enabled=enabled, pool_mode=pool_mode,
                                                max_client_connections=max_client_connections)
        if self.refusal is not None:
            raise self.refusal
        now = self.clock.now
        ends = now + self.operation_seconds
        settles = ends + self.lag_seconds
        limit = ((self.stored_limit or str(max_client_connections))
                 if enabled and max_client_connections else None)
        self.switches.append(Switch(
            enabled=enabled, limit=limit, mode=pool_mode.lower() if enabled else None,
            requested=now, flips=settles - self.lead_seconds, settles=settles, ends=ends,
            error=self.failure))
        self.patches.append({"enabled": enabled, "max": max_client_connections})
        self.bodies.append(body)
        self.log.append((now, "switch on" if enabled else "switch off"))
        return {"name": f"projects/{PROJECT}/locations/{REGION}/operations/op-{len(self.patches)}"}

    def _switch(self, operation: dict[str, Any]) -> Switch:
        return self.switches[int(str(operation["name"]).rsplit("-", 1)[-1]) - 1]

    def get_instance(self, region: str, cluster: str, instance: str) -> dict[str, Any] | None:
        now = self.clock.now
        for switch in self.switches:
            if switch.error is None and now >= switch.flips:
                self.enabled, self.limit, self.mode = switch.enabled, switch.limit, switch.mode
        self.reconciling = (
            any(switch.requested <= now < switch.settles for switch in self.switches)
            or any(start <= now < end for start, end in self.updates))
        record = super().get_instance(region, cluster, instance)
        self.log.append((now, ("reconciling, " if self.reconciling else "")
                         + ("on" if self.enabled else "off")))
        return record

    def operation_state(self, api: str, operation: dict[str, Any]) -> tuple[str, Any]:
        self.operations_read.append(str(operation["name"]))
        switch, now = self._switch(operation), self.clock.now
        if now < switch.ends:
            outcome, detail = "Running", dict(operation)
        elif switch.error is not None:
            outcome, detail = "Failed", switch.error
        else:
            outcome, detail = "Succeeded", {}
        self.log.append((now, f"operation {outcome.lower()}"))
        return outcome, detail

    def wait_operation(self, api: str, operation: dict[str, Any], *,
                       bound_seconds: float) -> tuple[str, Any]:
        """Followed to its end, as the client's wait blocks until then: the clock moves on."""

        self.operations_waited.append(str(operation["name"]))
        switch = self._switch(operation)
        self.clock.now = max(self.clock.now, min(switch.ends, self.clock.now + bound_seconds))
        if self.clock.now < switch.ends:
            return "Timeout", dict(operation)
        return ("Failed", switch.error) if switch.error is not None else ("Succeeded", {})

    def gate(self, channel: Any, vm: str, spec: dict[str, Any]) -> dict[str, Any]:
        assert vm == RUNNERS["competitor"] and spec["port"] == 6432 and spec["host"] == HOST
        self.gate_calls.append((vm, spec))
        now, answers = self.clock.now, False
        for switch in self.switches:
            if switch.error is None:
                changes = (switch.requested + self.pooler_seconds if switch.enabled
                           else switch.ends + self.drain_seconds)
                if now >= changes:
                    answers = switch.enabled
        self.log.append((now, "6432 commits" if answers else "6432 refuses"))
        if answers:
            return {"committed": True, "refused": False, "error": ""}
        return {"committed": False, "refused": True, "error": "OperationalError"}


async def no_sleep(_: float) -> None:
    await asyncio.sleep(0)


class Rows:
    async def fetchone(self) -> tuple[int]:
        return (1,)


class FakeConnection:
    """One connection to the endpoint's direct host. `failure` is what its next query meets."""

    def __init__(self, lakebase: FakeLakebase, failure: BaseException | None = None) -> None:
        self.lakebase, self.failure = lakebase, failure
        self.selects = 0
        self.closed = False

    async def execute(self, query: str) -> Rows:
        assert query == "SELECT 1"
        self.lakebase.events.append("select 1")
        if self.failure is not None:
            failure, self.failure = self.failure, None
            raise failure
        self.selects += 1
        self.lakebase.awake = True
        return Rows()

    async def close(self) -> None:
        self.closed = True
        self.lakebase.events.append("close")


class FakeLakebase:
    """Round 5's Lakebase endpoint as FINDINGS 3 and 54 saw it: IDLE between bouts, awake once a
    connection's query lands, and its proxy answering XX000 inside the wake.

    `failures` is what each connect attempt meets, in order: a connection error at connect, any
    other error at its ``SELECT 1``, None for none. `states` are the Postgres API's next reads;
    after them it reads `stuck` if set, else ACTIVE once awake and IDLE before.
    """

    def __init__(self, *, failures: Sequence[BaseException | None] = (),
                 states: Sequence[str] = (), stuck: str | None = None) -> None:
        self.failures = list(failures)
        self.states = list(states)
        self.stuck = stuck
        self.awake = False
        self.events: list[str] = []
        self.connections: list[FakeConnection] = []

    async def connect(self) -> FakeConnection:
        self.events.append("connect")
        failure = self.failures.pop(0) if self.failures else None
        if isinstance(failure, psycopg.OperationalError):
            raise failure
        connection = FakeConnection(self, failure)
        self.connections.append(connection)
        return connection

    def endpoint_state(self) -> str:
        self.events.append("state")
        if self.states:
            return self.states.pop(0)
        if self.stuck is not None:
            return self.stuck
        return "ACTIVE" if self.awake else "IDLE"


class Clock:
    """The wake's monotonic time, moved on only by its own sleeps (which it records)."""

    def __init__(self) -> None:
        self.now = 1_000.0
        self.slept: list[float] = []

    def __call__(self) -> float:
        return self.now

    async def sleep(self, seconds: float) -> None:
        self.slept.append(seconds)
        self.now += seconds
        await asyncio.sleep(0)


#: XX000 from Lakebase's proxy inside the wake window, at the query.
def xx000() -> BaseException:
    return psycopg.errors.lookup("XX000")("internal error")


#: A connection the waking endpoint dropped, at connect (libpq gives no SQLSTATE).
def dropped() -> psycopg.OperationalError:
    return psycopg.OperationalError("connection failed: server closed the connection unexpectedly")


def wake(lakebase: FakeLakebase, clock: Clock | None = None, **options: Any) -> LakebaseWake:
    """The wake over the fake endpoint. The keepalive waits in real time, so by default it never
    fires inside a test; tests of the keepalive shorten it."""

    clock = clock or Clock()
    return LakebaseWake(connect=lakebase.connect, endpoint_state=lakebase.endpoint_state,
                        sleep=clock.sleep, clock=clock,
                        **{"keepalive_seconds": 3_600.0, **options})


def pool(gcp: FakeGcp) -> AlloyDbPool:
    """The pool over the fake: on a measured instance's own clock, so its waits are that clock's."""

    clock = gcp.clock if isinstance(gcp, MeasuredGcp) else None
    timing: dict[str, Any] = ({"sleep": no_sleep} if clock is None
                              else {"sleep": clock.sleep, "clock": clock})
    return AlloyDbPool(gcp, region=REGION, cluster=CLUSTER, instance=INSTANCE,  # type: ignore[arg-type]
                       channel=gcp, competitor_runner_vm=RUNNERS["competitor"],  # type: ignore[arg-type]
                       gate_spec=SPEC, gate=gcp.gate, **timing)


def config() -> GcpRound5SetupConfig:
    return GcpRound5SetupConfig(
        baseline_sha256=SEAL, deterministic_name_prefix="anti-demo-test-r5",
        lakebase_pooled_host="lakebase.test", lakebase_credential_sha256="b" * 64,
        competitor_credential_sha256="c" * 64,
        proxy_secret_arn="arn:aws:secretsmanager:us-west1:000000000000:secret:lad-test-pw",
        competitor_target_id=INSTANCE, competitor_resource_id=INSTANCE_ID, competitor_host=HOST,
        runner_vm_names=dict(RUNNERS))


async def test_a_cancelled_refresh_releases_its_worker_from_the_guest_reply_wait(monkeypatch):
    loop = asyncio.get_running_loop()
    entered, stopping = asyncio.Event(), asyncio.Event()
    finish, released = threading.Event(), threading.Event()

    def wait_on_guest(_channel, _vm, _spec, *, cancel_event):
        loop.call_soon_threadsafe(entered.set)
        if cancel_event.wait(3):
            loop.call_soon_threadsafe(stopping.set)
            # A metadata write already submitted must finish under the VM lock.
            if finish.wait(3):
                released.set()

    monkeypatch.setattr(gcp_round5_pool, "runner_gate", wait_on_guest)
    gcp = FakeGcp()
    managed = AlloyDbPool(
        gcp, region=REGION, cluster=CLUSTER, instance=INSTANCE,  # type: ignore[arg-type]
        channel=gcp, competitor_runner_vm=RUNNERS["competitor"], gate_spec=SPEC,  # type: ignore[arg-type]
    )
    probe = asyncio.create_task(managed._ask_gate())
    await asyncio.wait_for(entered.wait(), 1)
    probe.cancel()
    try:
        await asyncio.wait_for(stopping.wait(), 1)
        probe.cancel()  # A shutdown racing the original cancellation cannot detach the worker.
        await asyncio.sleep(0)
        assert not probe.done()
    finally:
        finish.set()
    with pytest.raises(asyncio.CancelledError):
        await probe
    assert released.is_set()


def build(gcp: FakeGcp, journal: MemoryJournal | None = None,
          fence: Fence | None = None, *, lakebase: FakeLakebase | None = None,
          lakebase_wake: LakebaseWake | None = None,
          **options: Any) -> GcpConnectionSpikeSetupOrchestrator:
    async def fresh_host() -> str:
        return "lakebase.test"

    return GcpConnectionSpikeSetupOrchestrator(
        config(), api=gcp, channel=gcp, pool=pool(gcp), journal=journal or MemoryJournal(),  # type: ignore[arg-type]
        fence=fence or Fence(), fresh_lakebase_host=fresh_host,
        lakebase_wake=lakebase_wake or wake(lakebase or FakeLakebase()), sleep=no_sleep,
        **options)


async def bell(orchestrator: GcpConnectionSpikeSetupOrchestrator, events: list[str]) -> Any:
    await orchestrator.warm(1)
    await orchestrator.prepare(BOUT, 7)
    await orchestrator.precommit_launch_intent(BOUT, 7)

    async def staged(stop: Any) -> None:
        events.append(f"stage:{stop.lane_id}:{stop.endpoint_host}")

    async def ready(stop: Any) -> None:
        events.append(f"ready:{stop.lane_id}:{stop.endpoint_host}")

    return await orchestrator.setup(BOUT, 7, on_lane_ready=ready, on_lane_stage=staged,
                                    t0_ns=orchestrator._monotonic_ns())


# The pool -----------------------------------------------------------------------------------------


#: The bell's switch as AlloyDB accepted it with validateOnly=true (FINDINGS 60).
SWITCH_ON = {"connectionPoolConfig": {"enabled": True, "flags": {
    "max_client_connections": "10100", "pool_mode": "transaction"}}}
#: A 400 the first live bells met, word for word but for the instance's name.
REFUSED = GcpError(
    "instance lad-test-r5-primary was not updated: INVALID_ARGUMENT: Invalid JSON payload "
    "received. Unknown name \"poolMode\" at 'instance.connection_pool_config': Cannot find field.",
    status=400, code="INVALID_ARGUMENT")


def test_the_pools_state_is_read_off_the_instance() -> None:
    off = PoolReading(enabled=False, ceiling=None, reconciling=False)
    assert pool_state(None) == off
    assert pool_state({"name": INSTANCE_ID}) == off
    # Phase 0's stored config after a switch: the ceiling and the mode are the pool's flags.
    assert pool_state({"connectionPoolConfig": {"enabled": True, "flags": {
        "max_client_connections": "10100", "pool_mode": "transaction"}}}) == PoolReading(
        enabled=True, ceiling="10100", reconciling=False)
    # AlloyDB has no flag of the old name (FINDINGS 60), so it is no ceiling.
    assert pool_state({"connectionPoolConfig": {"enabled": True,
                                                "flags": {"max_client_conn": "10100"}}}) == (
        PoolReading(enabled=True, ceiling=None, reconciling=False))
    assert pool_state({"connectionPoolConfig": {"enabled": False}}) == off
    # FINDINGS 61: an update in flight reads `reconciling` with the config from before it, and
    # the reading carries both, the config and that it is not yet current.
    assert pool_state({"reconciling": True, "connectionPoolConfig": {"enabled": False}}) == (
        PoolReading(enabled=False, ceiling=None, reconciling=True))
    assert pool_state({"reconciling": True, "connectionPoolConfig": {"enabled": True, "flags": {
        "max_client_connections": "10100"}}}) == PoolReading(
        enabled=True, ceiling="10100", reconciling=True)
    assert pool_state({"reconciling": True}) == PoolReading(
        enabled=False, ceiling=None, reconciling=True)


async def test_the_bells_one_patch_switches_the_pool_on_with_the_rounds_ceiling() -> None:
    gcp = FakeGcp()
    timings = await pool(gcp).make_pooled_path()
    assert gcp.patches == [{"enabled": True, "max": 10100}]
    assert gcp.bodies == [SWITCH_ON]
    assert timings.raise_seconds == 0.0 and timings.max_client_conn == ROUND5_MAX_CLIENT_CONN
    assert len(gcp.gate_calls) == 3  # two refusals from the runner, then the commit


async def test_a_switch_alloydb_refuses_fails_the_lane_at_the_next_probe_not_at_the_bound() -> None:
    # FINDINGS 60: AlloyDB refused the PATCH with a 400 at once, so no operation ever started, and
    # the lane asked the runner's gate every 2 s for its whole 30-minute bound with the reason
    # hidden. Now the switch is looked at before every probe.
    gcp = FakeGcp()
    gcp.refusal = REFUSED
    clock, switches = Clock(), []

    async def sleep(seconds: float) -> None:
        # A probe interval on the fake clock, with the switch's worker given its time to answer.
        await clock.sleep(seconds)
        await asyncio.wait(switches, timeout=5)

    refused = AlloyDbPool(gcp, region=REGION, cluster=CLUSTER, instance=INSTANCE, channel=gcp,  # type: ignore[arg-type]
                          competitor_runner_vm=RUNNERS["competitor"], gate_spec=SPEC,
                          gate=gcp.gate, sleep=sleep, clock=clock)
    start = refused.begin_pooled_path()
    switches.append(start.write)
    with pytest.raises(PoolSetupError, match=r"AlloyDB refused the managed pool switch: .*"
                                             r'INVALID_ARGUMENT: .*Unknown name "poolMode"'):
        await refused.finish_pooled_path(start)
    # At most the one probe in flight when the PATCH failed (none if its worker had already
    # answered), then the lane failed: at most 2 s of a 30-minute bound.
    assert len(gcp.gate_calls) <= 1 and clock.now - start.started <= 2.0
    assert GATE_BOUND_SECONDS == 30 * 60.0


async def test_the_installs_validation_is_the_bells_own_switch_sent_validate_only() -> None:
    gcp = FakeGcp()
    await pool(gcp).validate_switch()
    assert gcp.validated == [SWITCH_ON] and gcp.patches == []  # validated, nothing switched
    await pool(gcp).make_pooled_path()
    assert gcp.bodies == gcp.validated
    gcp.refusal = REFUSED
    with pytest.raises(PoolSetupError, match="AlloyDB refused the managed pool switch the bell "
                                             'sends: .*Unknown name "poolMode"'):
        await pool(gcp).validate_switch()


async def test_a_pool_that_never_answers_or_loses_its_ceiling_fails_by_name() -> None:
    gcp = FakeGcp()
    gcp.probes_since_switch = -10_000  # the runner never sees the commit
    slow = AlloyDbPool(gcp, region=REGION, cluster=CLUSTER, instance=INSTANCE, channel=gcp,  # type: ignore[arg-type]
                       competitor_runner_vm=RUNNERS["competitor"], gate_spec=SPEC, gate=gcp.gate,
                       sleep=no_sleep, gate_bound_seconds=0.0)
    with pytest.raises(PoolSetupError, match="did not answer"):
        await slow.make_pooled_path()
    gcp = FakeGcp()

    def patch_without_ceiling(*args: Any, **kwargs: Any) -> dict[str, Any]:
        gcp.enabled, gcp.limit, gcp.probes_since_switch = True, None, 0
        return {"name": "op"}

    gcp.set_connection_pooling = patch_without_ceiling  # type: ignore[method-assign]
    with pytest.raises(PoolSetupError, match="client limit"):
        await pool(gcp).make_pooled_path()


async def test_the_reset_switches_off_waits_the_operation_out_and_proves_6432_refuses() -> None:
    gcp = FakeGcp()
    await pool(gcp).make_pooled_path()
    proof = await pool(gcp).reset_baseline()
    assert gcp.patches[-1] == {"enabled": False, "max": None}
    assert gcp.operations_waited == ["projects/example-project/locations/us-west1/operations/op-2"]
    assert proof.pooled_port_refused and not proof.enabled and proof.reset_max_client_conn
    # Off already: nothing is written, and the proof still holds.
    gcp.patches.clear()
    again = await pool(gcp).reset_baseline()
    assert gcp.patches == [] and not again.reset_max_client_conn


async def test_a_pool_left_on_is_not_the_database_only_start() -> None:
    gcp = FakeGcp()
    await pool(gcp).make_pooled_path()
    with pytest.raises(PoolSetupError, match="database-only start"):
        await pool(gcp).prove_database_only_start()


# The switch's operation, and the record that shows it only at the end (FINDINGS 61) ---------------

#: The fake clock's start, which every measured instance's times count from.
T0 = Clock().now
#: What the record reads, in `MeasuredGcp.log`.
RECORD_READS = ("on", "off", "reconciling, on", "reconciling, off")


async def test_the_setup_waits_for_alloydbs_operation_and_the_record_after_6432_commits(
        caplog: pytest.LogCaptureFixture) -> None:
    # Bout 6: 6432 committed about 82 s into the switch's 133 s operation, the record still read
    # reconciling with the pool off, and the lane read "off" and failed at 82.6 s. Its setup now
    # stops at the last of three: the commit, AlloyDB's operation ended, the record on.
    gcp = MeasuredGcp(Clock())
    with caplog.at_level(logging.WARNING, logger="server.gcp_round5_pool"):
        timings = await pool(gcp).make_pooled_path()
    asked = gcp.switches[0].requested
    committed, done = gcp.first("6432 commits"), gcp.first("operation succeeded")
    assert 80.0 <= committed - asked < 82.0 and 133.0 <= done - asked < 135.0
    assert timings.switch_request_to_gate_seconds == committed - T0
    assert timings.operation_done_seconds == done - T0
    assert done - T0 <= timings.request_to_ready_seconds < done - T0 + 2.0
    assert (timings.switch_request_to_gate_seconds < timings.operation_done_seconds
            <= timings.request_to_ready_seconds)
    assert timings.max_client_conn == ROUND5_MAX_CLIENT_CONN and timings.raise_seconds == 0.0
    # The record was read only once the operation had ended, and the gate was not asked again
    # after its first commit; the operation was read until its end and not after.
    assert all(when >= done for when, what in gcp.log if what in RECORD_READS)
    assert gcp.whats().count("6432 commits") == 1
    assert all(when <= committed for when, what in gcp.log if what.startswith("6432"))
    assert gcp.whats().count("operation succeeded") == 1
    assert gcp.patches == [{"enabled": True, "max": 10100}]
    # One line gives the three times, for the after-bout read of where the setup went.
    (line,) = [record.getMessage() for record in caplog.records
               if "managed pool on" in record.getMessage()]
    assert (f"6432 committed {timings.switch_request_to_gate_seconds:.1f} s after the switch "
            f"was requested") in line
    assert f"seen finished at {timings.operation_done_seconds:.1f} s" in line
    assert f"client limit at {timings.request_to_ready_seconds:.1f} s" in line
    assert HOST not in line and INSTANCE not in line and CLUSTER not in line


async def test_an_operation_that_ends_before_6432_answers_waits_for_the_commit() -> None:
    gcp = MeasuredGcp(Clock(), operation_seconds=60.0, pooler_seconds=90.0)
    timings = await pool(gcp).make_pooled_path()
    asked = gcp.switches[0].requested
    done, committed = gcp.first("operation succeeded"), gcp.first("6432 commits")
    assert 60.0 <= done - asked < 62.0 and 90.0 <= committed - asked < 92.0
    assert timings.operation_done_seconds == done - T0
    assert timings.switch_request_to_gate_seconds == committed - T0
    assert committed - T0 <= timings.request_to_ready_seconds < committed - T0 + 2.0
    # Read until it had ended, then not again while the gate was still being asked.
    assert gcp.whats().count("operation succeeded") == 1
    assert max(when for when, what in gcp.log if what.startswith("operation")) == (
        gcp.first("operation succeeded"))


async def test_a_switch_whose_operation_fails_fails_the_lane_at_once_in_alloydbs_words() -> None:
    gcp = MeasuredGcp(Clock(), operation_seconds=12.0)
    gcp.failure = {"code": 13, "message": f"Operation on projects/{PROJECT}/locations/{REGION}/"
                                          f"clusters/{CLUSTER} failed: an internal error occurred"}
    with pytest.raises(PoolSetupError, match=(
            r"AlloyDB's managed pool switch failed: Operation on projects/<project>/locations/"
            r"us-west1/clusters/lad-test-r5 failed: an internal error occurred")) as failed:
        await pool(gcp).make_pooled_path()
    assert PROJECT not in str(failed.value)
    # At the operation's end, not the gate's 30-minute bound, and with no commit waited for.
    assert gcp.clock.now - T0 < 16.0 and "6432 commits" not in gcp.whats()


async def test_the_record_is_waited_for_once_the_operation_ends_for_a_minute_at_most() -> None:
    # Measured, the record flipped about 5 s before the operation ended; a read that still lags
    # it is waited out for RECORD_SETTLE_SECONDS.
    lagging = MeasuredGcp(Clock(), operation_seconds=30.0, pooler_seconds=20.0, lag_seconds=6.0)
    timings = await pool(lagging).make_pooled_path()
    assert 6.0 <= timings.request_to_ready_seconds - timings.operation_done_seconds < 8.0
    assert lagging.whats().count("reconciling, on") >= 2  # read again, until it settled
    assert lagging.log[-1][1] == "on"
    # A record that never settles fails the lane a minute after the operation ended.
    stuck = MeasuredGcp(Clock(), operation_seconds=30.0, pooler_seconds=20.0,
                        lag_seconds=10_000.0)
    with pytest.raises(PoolSetupError, match="did not take the round's client limit"):
        await pool(stuck).make_pooled_path()
    waited = stuck.clock.now - stuck.first("operation succeeded")
    assert RECORD_SETTLE_SECONDS <= waited < RECORD_SETTLE_SECONDS + 2.0
    # A settled record with another ceiling is an answer: it fails at once, on its first read.
    other = MeasuredGcp(Clock(), operation_seconds=30.0, pooler_seconds=20.0)
    other.stored_limit = "5000"
    with pytest.raises(PoolSetupError, match="did not take the round's client limit"):
        await pool(other).make_pooled_path()
    reads = [(when, what) for when, what in other.log if what in RECORD_READS]
    assert reads == [(other.first("operation succeeded"), "on")]


async def test_a_reset_during_the_bells_switch_waits_for_it_and_switches_off_once() -> None:
    # Bout 6: the lane failed at 82.6 s and its cleanup's reset read the record "off" (the
    # switch-on still in flight), sent no switch-off, and waited 30 minutes for a port that
    # answered once the pool came up at the operation's end. The retry found it on.
    gcp = MeasuredGcp(Clock(), drain_seconds=10.0)
    gcp.set_connection_pooling(REGION, CLUSTER, INSTANCE, enabled=True,
                               max_client_connections=10100)  # the bell's switch, at T0
    gcp.clock.now += 83.0
    proof = await pool(gcp).reset_baseline()
    whats = gcp.whats()
    # The reset's first read: off, but reconciling (6432 already answered by then). Nothing was
    # decided on it, and 6432 was not asked until the record had settled.
    assert whats[:2] == ["switch on", "reconciling, off"]
    assert not [what for what in whats[:whats.index("switch off")] if what.startswith("6432")]
    # Exactly one switch-off, once the record had settled with the switch on.
    assert whats.count("switch off") == 1 and whats[whats.index("switch off") - 1] == "on"
    assert gcp.first("switch off") >= T0 + 133.0
    assert gcp.operations_waited == [f"projects/{PROJECT}/locations/{REGION}/operations/op-2"]
    # The port answered while the pooler drained, then refused; the proof followed.
    assert "6432 commits" in whats[whats.index("switch off"):]
    assert whats[-2:] == ["off", "6432 refuses"]
    assert proof.pooled_port_refused and not proof.enabled and proof.reset_max_client_conn


async def test_a_reset_seconds_after_the_bell_does_not_take_the_old_record_for_the_start() -> None:
    # A towel a few seconds after the bell finds the record off and 6432 still refusing (the
    # pooler is not up yet) with the switch-on in flight. Taken as the start, the pool came on at
    # rest two minutes later.
    gcp = MeasuredGcp(Clock())
    gcp.set_connection_pooling(REGION, CLUSTER, INSTANCE, enabled=True,
                               max_client_connections=10100)
    gcp.clock.now += 3.0
    assert gcp.gate(gcp, RUNNERS["competitor"], SPEC.as_request())["refused"]  # not up yet
    proof = await pool(gcp).reset_baseline()
    whats = gcp.whats()
    assert whats[:3] == ["switch on", "6432 refuses", "reconciling, off"]
    assert whats.count("switch off") == 1 and whats[whats.index("switch off") - 1] == "on"
    assert gcp.first("switch off") >= T0 + 133.0 and not gcp.enabled
    assert proof.pooled_port_refused and proof.reset_max_client_conn


async def test_a_reset_waits_out_a_label_change_and_switches_nothing_never_on() -> None:
    # A label-only update is an instance update of the same length (2 min 10 s, the lease's
    # relabels), and the record reads reconciling through it too.
    gcp = MeasuredGcp(Clock())
    gcp.updates.append((T0, T0 + 130.0))
    proof = await pool(gcp).reset_baseline()
    assert gcp.patches == [] and not proof.reset_max_client_conn and proof.pooled_port_refused
    assert gcp.first("6432 refuses") >= T0 + 130.0  # 6432 was not asked while it was applied


async def test_a_reset_whose_update_never_ends_says_so_at_its_bound() -> None:
    gcp = MeasuredGcp(Clock())
    gcp.updates.append((T0, float("inf")))
    with pytest.raises(PoolSetupError, match="AlloyDB's instance was still applying an update"):
        await pool(gcp).reset_baseline()
    assert gcp.clock.now - T0 >= GATE_BOUND_SECONDS
    assert gcp.patches == [] and gcp.gate_calls == []


async def test_an_instance_applying_an_update_is_not_at_the_start_and_6432_is_not_asked() -> None:
    gcp = FakeGcp()
    gcp.reconciling = True
    with pytest.raises(PoolBusyError, match="still applying an update"):
        await pool(gcp).prove_database_only_start()
    assert gcp.gate_calls == [] and issubclass(PoolBusyError, PoolSetupError)
    gcp.reconciling = False
    assert (await pool(gcp).prove_database_only_start()).pooled_port_refused


# The orchestrator ---------------------------------------------------------------------------------


async def test_the_bell_switches_the_pool_on_stages_the_runner_then_releases_it_on_6432() -> None:
    gcp, journal, events = FakeGcp(), MemoryJournal(), []
    orchestrator = build(gcp, journal)
    result = await bell(orchestrator, events)
    # The intent was journaled before the bell, the switch after it.
    assert journal.states() == ["create_intent", "created"]
    assert journal.rows[0].resource_kind == TIMED_KIND
    # The competitor is staged on the instance's private address while the pool comes up, and
    # released only once the runner's gate commits through it.
    assert events.index(f"stage:competitor:{HOST}") < events.index(f"ready:competitor:{HOST}")
    assert "ready:lakebase:lakebase.test" in events
    assert gcp.patches == [{"enabled": True, "max": 10100}]
    competitor = result.competitor
    assert competitor.create_db_proxy_requested_ns is not None
    assert competitor.create_db_proxy_requested_ns >= result.t0_ns
    assert competitor.endpoint_host == HOST
    observation = result.observations[1]
    assert observation.stop_gate_evidence.gate_id == GATE_ID
    facts = {fact.key: fact.value for fact in observation.stop_gate_evidence.observed}
    assert facts == {"connection_pool_enabled": True, "max_client_conn": 10100,
                     "pooled_port": 6432, "pooled_transaction_committed": True}
    assert observation.requires_create_db_proxy_stamp


async def test_cleanup_is_the_baseline_reset_and_proves_the_pool_off() -> None:
    gcp, journal = FakeGcp(), MemoryJournal()
    orchestrator = build(gcp, journal)
    await bell(orchestrator, [])
    await orchestrator.begin_cleanup(BOUT)
    await orchestrator.wait_for_cleanup_complete(BOUT)
    assert not gcp.enabled and gcp.patches[-1] == {"enabled": False, "max": None}
    assert journal.states()[-1] == "deleted"
    assert await journal.unresolved_bout_ids() == ()
    await orchestrator.prove_bout_absent(BOUT)


async def test_warm_refuses_a_changed_instance_and_retries_a_busy_one_or_a_lost_watcher() -> None:
    gcp = FakeGcp()
    orchestrator = build(gcp)
    gcp.state = "STOPPED"
    with pytest.raises(ConnectionSpikeLiveSourceUnavailableError):
        await orchestrator.warm(1)
    gcp.state = "READY"
    gcp.watchers[RUNNERS["competitor"]] = None  # type: ignore[assignment]
    with pytest.raises(ConnectionSpikeLiveTransientError, match="watcher"):
        await orchestrator.warm(1)
    gcp.watchers[RUNNERS["competitor"]] = "boot:2"
    changed = build(gcp)
    changed.config = GcpRound5SetupConfig(  # type: ignore[misc]
        **{**vars(config()), "competitor_host": "10.20.0.9"})
    with pytest.raises(ConnectionSpikeLiveConfigurationError, match="differs"):
        await changed.warm(1)


async def test_the_arms_prepare_binds_a_bout_only_to_the_context_warm_left() -> None:
    # The arm's inherited `verify_start_state` checks the fence and the
    # warm context this orchestrator's own `warm` left, with a bout's setup deadline and a minute
    # still on its clients. The GCP App's first arms met an orchestrator nothing had warmed, and
    # failed before any run (2026-11-10).
    gcp, journal, lakebase = FakeGcp(), MemoryJournal(), FakeLakebase()
    orchestrator = build(gcp, journal, lakebase=lakebase)
    with pytest.raises(ConnectionSpikeLiveOperationError,
                       match="automatic warm launch context is unavailable"):
        await orchestrator.verify_start_state(BOUT, 7)
    await orchestrator.warm(1)
    await orchestrator.verify_start_state(BOUT, 7)
    assert orchestrator._prepared == {BOUT: 7}
    with pytest.raises(ConnectionSpikeLiveOperationError, match="ARM never prepared"):
        await orchestrator.precommit_launch_intent(BOUT, 7)
    assert journal.rows == [] and gcp.patches == [] and lakebase.events == []
    # A context whose clients would lapse inside a bout's setup deadline is not one to arm on:
    # the warm coordinator's refresh warms again before then. Refused before any wake.
    stale = build(gcp, lakebase=lakebase, clock=lambda: datetime.now(UTC) - timedelta(
        seconds=SETUP_DEADLINE_SECONDS))
    await stale.warm(1)
    with pytest.raises(ConnectionSpikeLiveOperationError,
                       match="automatic warm launch context is unavailable"):
        await stale.verify_start_state(BOUT, 7)
    assert lakebase.events == []


async def test_warm_resets_a_pool_left_on_with_no_cleanup_outstanding() -> None:
    gcp = FakeGcp()
    await pool(gcp).make_pooled_path()  # a hand on the console, or a reset that never landed
    await build(gcp).warm(1)
    assert not gcp.enabled and gcp.patches[-1]["enabled"] is False


async def test_a_refresh_must_not_reset_a_pool_while_the_old_capsule_can_be_claimed() -> None:
    gcp = FakeGcp()
    orchestrator = build(gcp)
    old = await orchestrator.warm(1)
    await pool(gcp).make_pooled_path()
    with pytest.raises(PoolSetupError, match="database-only start"):
        await orchestrator.warm(1)
    assert orchestrator._warm_context is old
    assert gcp.enabled and len(gcp.patches) == 1


async def test_a_pool_still_on_with_a_bouts_cleanup_outstanding_is_that_cleanups() -> None:
    gcp, journal = FakeGcp(), MemoryJournal()
    orchestrator = build(gcp, journal)
    await bell(orchestrator, [])
    with pytest.raises(ConnectionSpikeLiveTransientError, match="cleanup still owns it"):
        await build(gcp, journal).warm(2)
    with pytest.raises(ConnectionSpikeCleanupError, match="journal debt"):
        await orchestrator.prove_bout_absent(BOUT)


# The orchestrator over a record that lags its operation (FINDINGS 61) ----------------------------


def timed_spec() -> ResourceSpec:
    return ResourceSpec(1, TIMED_KIND, "anti-demo-test-r5-proxy", metadata={})


async def test_a_bell_over_a_record_that_lags_its_operation_verifies_the_journaled_switch() -> None:
    # Bout 6: the record read "off" when 6432 first committed, so the setup's own read and the
    # journal's re-read after it (`_verify_journaled_resources`) both found no switch. Both now
    # come after AlloyDB's operation has ended, and find it.
    gcp, journal, events = MeasuredGcp(Clock()), MemoryJournal(), []
    orchestrator = build(gcp, journal)
    result = await bell(orchestrator, events)
    assert journal.states() == ["create_intent", "created"]
    assert events.index(f"stage:competitor:{HOST}") < events.index(f"ready:competitor:{HOST}")
    assert result.competitor.endpoint_host == HOST
    assert gcp.first("6432 commits") < gcp.first("operation succeeded")
    # The setup's read of the record, then the journal's: both settled with the switch on.
    assert gcp.whats()[-2:] == ["on", "on"]
    assert gcp.log[-1][0] >= T0 + 133.0
    await orchestrator._lakebase_wake.close()


async def test_the_journals_inspection_waits_out_an_update_and_cannot_say_past_its_bound() -> None:
    gcp = MeasuredGcp(Clock())
    orchestrator = build(gcp)
    gcp.set_connection_pooling(REGION, CLUSTER, INSTANCE, enabled=True,
                               max_client_connections=10100)  # the bell's switch, in flight
    observed = await orchestrator._inspect_pool(timed_spec(), INSTANCE_ID)
    assert observed is not None and observed.provider_id == INSTANCE_ID
    assert gcp.clock.now >= T0 + 133.0 and gcp.whats()[-1] == "on"
    # An update that does not end: the provider cannot say, and the inspection raises the
    # provider's own error, as AWS's and Azure's do; the journal records an inspection failed.
    gcp.updates.append((gcp.clock.now, float("inf")))
    waiting_from = gcp.clock.now
    with pytest.raises(GcpError, match="still applying an update"):
        await orchestrator._inspect_pool(timed_spec(), None)
    assert gcp.clock.now - waiting_from >= RESET_OPERATION_BOUND_SECONDS


class AwaitedSwitch(asyncio.Future):
    """The bell's switch with its PATCH still on its way, saying when something waits for it."""

    def __init__(self) -> None:
        super().__init__()
        self.awaited = asyncio.Event()

    def add_done_callback(self, fn: Any, *, context: Any = None) -> None:
        self.awaited.set()
        super().add_done_callback(fn, context=context)


async def test_a_reset_lets_the_switch_it_undoes_return_before_it_reads_the_record() -> None:
    # A reset that reads the record before the bell's PATCH has been accepted can find nothing to
    # undo while the switch is still on its way.
    gcp = FakeGcp()
    orchestrator = build(gcp)
    switch = AwaitedSwitch()
    orchestrator._switches.by_bout[BOUT] = PooledPathStart(started=0.0, write=switch,
                                                           requested_ns=[])

    async def authorized() -> None:
        return None

    observed = orchestrator._observed(timed_spec())
    reset = asyncio.create_task(orchestrator._reset_pool(observed, bout_id=BOUT,
                                                         assert_authority=authorized))
    awaited = asyncio.create_task(switch.awaited.wait())
    done, _ = await asyncio.wait({reset, awaited}, timeout=10,
                                 return_when=asyncio.FIRST_COMPLETED)
    assert done == {awaited} and gcp.instance_reads == 0
    # AlloyDB accepts the switch, its PATCH returns, and only then is the record read: on.
    switch.set_result(gcp.set_connection_pooling(REGION, CLUSTER, INSTANCE, enabled=True,
                                                 max_client_connections=10100))
    await reset
    assert gcp.instance_reads > 0
    assert gcp.patches == [{"enabled": True, "max": 10100}, {"enabled": False, "max": None}]
    assert BOUT not in orchestrator._switches.by_bout and orchestrator.proxy_delete_accepted(BOUT)
    # A refused PATCH will do as well: the reset goes on, with the pool as it reads.
    refused = AwaitedSwitch()
    refused.set_exception(REFUSED)
    orchestrator._switches.by_bout[BOUT] = PooledPathStart(started=0.0, write=refused,
                                                           requested_ns=[])
    await orchestrator._reset_pool(observed, bout_id=BOUT, assert_authority=authorized)
    assert len(gcp.patches) == 2


# The cleanup's authority, asserted again while the pool resets (FINDINGS 88) ----------------------

#: The keeper's interval in these tests, in real seconds. Each test waits on events and counts,
#: never on how soon a real interval passes.
KEEPER_INTERVAL = 0.01


@pytest.fixture
def short_keeper(monkeypatch: pytest.MonkeyPatch) -> float:
    """The keeper's interval made `KEEPER_INTERVAL`, and `_RESETS` this test's own, so a reset a
    failing test leaves holding the instance's lock cannot hold up another test's."""

    monkeypatch.setattr(gcp_round5_pool, "RESET_AUTHORITY_INTERVAL_SECONDS", KEEPER_INTERVAL)
    monkeypatch.setattr(gcp_round5_pool, "_RESETS", {})
    return KEEPER_INTERVAL


def keepers() -> list[asyncio.Task[Any]]:
    """The reset keepers still running, by the name `_reset_pool` gives them."""

    return [task for task in asyncio.all_tasks()
            if task.get_name().startswith("round5-reset-authority-") and not task.done()]


class Authority:
    """The bout's mutation authority as `_reset_pool` is handed it: each assertion counted, and
    `failures` raised by the assertions they are set for, by number (the reset's own is 1)."""

    def __init__(self) -> None:
        self.calls = 0
        self.failures: dict[int, BaseException] = {}
        self._asserted = asyncio.Event()

    async def __call__(self) -> None:
        self.calls += 1
        self._asserted.set()
        if self.calls in self.failures:
            raise self.failures[self.calls]

    async def until(self, calls: int) -> None:
        """Until it has been asserted `calls` times in all. The bound only ends a test whose keeper
        never asserts."""

        async with asyncio.timeout(10):
            while self.calls < calls:
                self._asserted.clear()
                await self._asserted.wait()


async def test_a_reset_asserts_its_authority_again_while_it_runs_and_never_once_it_returns(
        short_keeper: float) -> None:
    # FINDINGS 88: a cleanup after a restart holds the ring 90 s at a time, renewed by each
    # assertion, and the pool's reset ran about 2 min 20 s with none inside it, so the lease
    # lapsed under it. This reset ends only once the keeper has asserted twice while it ran.
    gcp = FakeGcp()
    await pool(gcp).make_pooled_path()  # the bout's switch, on
    orchestrator, authority = build(gcp), Authority()
    real_reset, seen = orchestrator._pool.reset_baseline, []

    async def slow_reset() -> Any:
        seen.append((authority.calls, [task.get_name() for task in keepers()]))
        await authority.until(3)
        return await real_reset()

    orchestrator._pool.reset_baseline = slow_reset  # type: ignore[method-assign]
    await orchestrator._reset_pool(orchestrator._observed(timed_spec()), bout_id=BOUT,
                                   assert_authority=authority)
    # Asserted once before the reset, with the bout's keeper beside it from the start, and then
    # by that keeper while the reset ran, which still switched the pool off.
    assert seen == [(1, [f"round5-reset-authority-{BOUT}"])]
    assert authority.calls >= 3 and not gcp.enabled
    # Once it has returned the keeper is gone, and a few intervals on nothing has asserted.
    returned = authority.calls
    assert keepers() == []
    await asyncio.sleep(5 * short_keeper)
    assert authority.calls == returned


async def test_an_assertion_that_fails_during_the_reset_is_logged_once_and_the_reset_goes_on(
        short_keeper: float, caplog: pytest.LogCaptureFixture) -> None:
    # A lease already lost, or a coordination statement that fails in passing: the keeper says so
    # once, by the exception's type alone, and asserts no more. The reset goes on, and the
    # journal's own check after it decides, as it did before the keeper.
    gcp = FakeGcp()
    await pool(gcp).make_pooled_path()
    orchestrator, authority = build(gcp), Authority()
    # The keeper's first assertion meets libpq's words, which quote the host and the user.
    authority.failures[2] = psycopg.OperationalError(
        'connection to server at "203.0.113.7", port 5432 failed: FATAL:  password '
        'authentication failed for user "operator@example.com"')
    real_reset, during = orchestrator._pool.reset_baseline, []

    async def slow_reset() -> Any:
        await authority.until(2)
        during.append(keepers())  # the keeper ended at its failure, with the reset still running,
        await asyncio.sleep(5 * short_keeper)  # and however long the reset goes on after it,
        return await real_reset()  # nothing asserts again

    orchestrator._pool.reset_baseline = slow_reset  # type: ignore[method-assign]
    with caplog.at_level(logging.WARNING, logger="server.gcp_round5_pool"):
        await orchestrator._reset_pool(orchestrator._observed(timed_spec()), bout_id=BOUT,
                                       assert_authority=authority)
    assert not gcp.enabled and gcp.patches[-1] == {"enabled": False, "max": None}
    assert authority.calls == 2 and during == [[]]
    (warning,) = [record for record in caplog.records
                  if "could not assert its cleanup authority" in record.getMessage()]
    assert warning.levelno == logging.WARNING and warning.exc_info is None
    assert warning.getMessage() == (
        "Round 5's pool reset could not assert its cleanup authority again (OperationalError); "
        "the journal's own check after the reset decides")
    assert "203.0.113.7" not in caplog.text and "operator@example.com" not in caplog.text


async def test_a_cancelled_reset_stops_its_keeper_before_the_cancellation_leaves(
        short_keeper: float) -> None:
    orchestrator, authority = build(FakeGcp()), Authority()

    async def endless_reset() -> Any:
        await asyncio.Event().wait()

    orchestrator._pool.reset_baseline = endless_reset  # type: ignore[method-assign]
    reset = asyncio.create_task(orchestrator._reset_pool(
        orchestrator._observed(timed_spec()), bout_id=BOUT, assert_authority=authority))
    await authority.until(2)  # the keeper is at work beside the reset
    assert len(keepers()) == 1
    reset.cancel()
    with pytest.raises(asyncio.CancelledError):
        await reset
    assert keepers() == []
    stopped = authority.calls
    await asyncio.sleep(5 * short_keeper)
    assert authority.calls == stopped


async def test_an_assertion_in_flight_when_the_reset_is_cancelled_is_let_finish_first(
        short_keeper: float) -> None:
    # An assertion is a statement on a reused coordination connection, and a statement cut off by
    # a cancellation leaves its connection unusable, so the keeper is stopped, never cancelled:
    # the cancelled reset lets its lock go, waits for the assertion in flight, and only then
    # leaves with its cancellation.
    orchestrator = build(FakeGcp())
    in_flight, answered, outcome = asyncio.Event(), asyncio.Event(), []
    calls = 0

    async def authority() -> None:
        nonlocal calls
        calls += 1
        if calls == 1:
            return  # the reset's own, before it starts
        in_flight.set()
        try:
            await answered.wait()
        except asyncio.CancelledError:
            outcome.append("cut off")
            raise
        outcome.append("answered")

    async def endless_reset() -> Any:
        await asyncio.Event().wait()

    orchestrator._pool.reset_baseline = endless_reset  # type: ignore[method-assign]
    reset = asyncio.create_task(orchestrator._reset_pool(
        orchestrator._observed(timed_spec()), bout_id=BOUT, assert_authority=authority))
    await asyncio.wait_for(in_flight.wait(), timeout=10)
    reset.cancel()
    for _ in range(20):
        await asyncio.sleep(0)
    assert not gcp_round5_pool._RESETS[INSTANCE_ID].locked()  # the reset itself has ended
    assert not reset.done() and outcome == [] and len(keepers()) == 1
    answered.set()
    with pytest.raises(asyncio.CancelledError):
        await reset
    assert outcome == ["answered"] and calls == 2 and keepers() == []


async def test_a_reset_that_fails_raises_its_own_error_unchanged_and_takes_its_keeper_with_it(
        short_keeper: float, caplog: pytest.LogCaptureFixture) -> None:
    orchestrator, authority = build(FakeGcp()), Authority()
    failure = PoolSetupError("AlloyDB's managed pool still answers after switching off")

    async def failing_reset() -> Any:
        await authority.until(2)  # with the keeper asserting beside it
        raise failure

    orchestrator._pool.reset_baseline = failing_reset  # type: ignore[method-assign]
    with pytest.raises(PoolSetupError) as raised:
        await orchestrator._reset_pool(orchestrator._observed(timed_spec()), bout_id=BOUT,
                                       assert_authority=authority)
    assert raised.value is failure
    assert raised.value.__cause__ is None and raised.value.__context__ is None
    assert keepers() == [] and "cleanup authority" not in caplog.text


async def test_warm_retries_an_instance_still_applying_an_update_cleanup_outstanding_or_not(
) -> None:
    gcp = FakeGcp()
    gcp.reconciling = True
    with pytest.raises(ConnectionSpikeLiveTransientError,
                       match="AlloyDB instance is still applying an update"):
        await build(gcp).warm(1)
    assert gcp.gate_calls == [] and gcp.patches == []
    # With a bout's cleanup outstanding it is the same, not "that cleanup owns it".
    gcp, journal = FakeGcp(), MemoryJournal()
    await bell(build(gcp, journal), [])
    gcp.reconciling = True
    with pytest.raises(ConnectionSpikeLiveTransientError,
                       match="AlloyDB instance is still applying an update"):
        await build(gcp, journal).warm(2)


async def test_the_absence_proof_waits_out_an_update_and_names_one_that_does_not_end() -> None:
    gcp = MeasuredGcp(Clock())
    gcp.updates.append((T0, T0 + 130.0))
    orchestrator = build(gcp)
    await orchestrator.prove_bout_absent(BOUT)
    assert gcp.first("6432 refuses") >= T0 + 130.0
    gcp.updates.append((gcp.clock.now, float("inf")))
    waiting_from = gcp.clock.now
    with pytest.raises(ConnectionSpikeCleanupError,
                       match="AlloyDB instance is still applying an update") as refused:
        await orchestrator.prove_bout_absent(BOUT)
    assert refused.value.reason_code == "instance_update_in_flight"
    assert refused.value.stage == "scoped_orphan_discovery"
    assert gcp.clock.now - waiting_from >= ABSENCE_UPDATE_BOUND_SECONDS


def test_every_override_still_replaces_a_method_of_awss_orchestrator() -> None:
    # A rename on AWS's side would leave a Google override dead and AWS's method live on GCP.
    from server.connection_spike_live import LiveConnectionSpikeSetupOrchestrator

    overrides = {name for name, value in vars(GcpConnectionSpikeSetupOrchestrator).items()
                 if callable(value) and not name.startswith("__")}
    gcp_only = {"refresh_with_dispatch", "_prove_warm", "_require_sealed_instance",
                "_observed", "_switch_on", "_inspect_pool", "_reset_pool", "_validate"}
    missing = sorted(name for name in overrides - gcp_only
                     if not hasattr(LiveConnectionSpikeSetupOrchestrator, name))
    assert missing == []
    # AWS's Lakebase lane is among them, unchanged: releasing its ramp lets nothing go, because
    # the ramp's pooled clients do not keep the endpoint awake on Google (FINDINGS 58).
    for inherited in ("setup", "precommit_launch_intent", "begin_cleanup",
                      "reconcile_failed_cleanup", "_cleanup_exactly", "_setup_lakebase"):
        assert inherited not in vars(GcpConnectionSpikeSetupOrchestrator), inherited
    # One is extended, never replaced: the arm runs AWS's binding first, then wakes and holds.
    import inspect

    source = inspect.getsource(vars(GcpConnectionSpikeSetupOrchestrator)["prepare"])
    assert "await super().prepare(" in source


def test_the_config_needs_one_distinct_runner_per_lane_and_every_identity() -> None:
    with pytest.raises(ConnectionSpikeLiveConfigurationError, match="distinct"):
        GcpRound5SetupConfig(**{**vars(config()),  # type: ignore[misc]
                                "runner_vm_names": {"lakebase": "vm", "competitor": "vm"}})
    with pytest.raises(ConnectionSpikeLiveConfigurationError, match="missing competitor_host"):
        GcpRound5SetupConfig(**{**vars(config()), "competitor_host": " "})  # type: ignore[misc]


# The arm's Lakebase wake --------------------------------------------------------------------------


@pytest.mark.parametrize("outcome", ["stale_fence", "cancel_stage", "armed"])
async def test_the_arm_and_session_read_do_not_wait_for_the_endpoint(
        monkeypatch: pytest.MonkeyPatch, outcome: str) -> None:
    from test_gcp_round5_engine import ArmPath

    from server.manager import InvalidStateError
    from server.models import CompetitorId, Corner, RoundId, SessionCreate, SessionState

    path = ArmPath(coordinated=True)
    coordinator = path.coordinator
    assert coordinator is not None
    waking, active, staging = asyncio.Event(), asyncio.Event(), asyncio.Event()

    async def await_active() -> None:
        waking.set()
        await active.wait()

    async def stage(**_kwargs: Any) -> None:
        assert active.is_set()
        path.lakebase.events.append("stage")
        staging.set()
        if outcome == "cancel_stage":
            await asyncio.Event().wait()

    try:
        await coordinator.store.initialize()
        await coordinator.run_one_cycle()
        monkeypatch.setattr(path.wakes[0], "_await_active", await_active)
        monkeypatch.setattr(path.residents.transport, "stage", stage)
        path.fence.current = outcome != "stale_fence"
        card = await path.manager.create(SessionCreate(
            competitor=CompetitorId.ALLOYDB_POSTGRES, primary_persona="sre",
            corners=[Corner.PERFORMANCE], round_id=RoundId.SURVIVE_CONNECTION_SPIKE))
        record = path.manager._records[card.id]
        async with asyncio.timeout(2):
            if outcome == "stale_fence":
                with pytest.raises(InvalidStateError):
                    await path.manager.start_arm(card.id)
                assert (await path.manager.get(card.id)).state == SessionState.DRAFT
                assert record.task is None and record.lease is None and record.round5_lease is None
                assert coordinator.ring_ready and not path.lakebase.events
                return

            checking = await path.manager.start_arm(card.id)
            assert checking.state == SessionState.CHECKING
            await waking.wait()
            assert (await path.manager.get(card.id)).state == SessionState.CHECKING
            assert (await path.manager.start_arm(card.id)).state == SessionState.CHECKING
            assert path.lakebase.events == ["state", "connect", "select 1"]
            assert not record.connection_spike_engine._resident_bindings
            active.set()
            await staging.wait()
            if outcome == "cancel_stage":
                record.task.cancel()
                with pytest.raises(asyncio.CancelledError):
                    await record.task
                # The local hold closes; the coordinator still owns the resident binding.
                assert path.lakebase.connections[0].closed and not path.wakes[0].holding(card.id)
                assert "lakebase" in record.connection_spike_engine._resident_bindings
                assert path.journal.rows == [] and path.google.switched == []
                return
            await record.task
            assert (await path.manager.get(card.id)).state == SessionState.ARMED
            assert path.lakebase.events[-1] == "stage" and path.wakes[0].holding(card.id)
            assert path.journal.rows == [] and path.google.switched == []
    finally:
        await path.close()


@pytest.mark.parametrize("stop", ["cancel", "fence_lost", "settled"])
async def test_an_interrupted_background_wake_never_leaves_a_hold_or_bell(
        monkeypatch: pytest.MonkeyPatch, stop: str) -> None:
    lakebase, fence, journal = FakeLakebase(), Fence(), MemoryJournal()
    orchestrator = build(FakeGcp(), journal, fence, lakebase=lakebase)
    waking, active = asyncio.Event(), asyncio.Event()

    async def await_active() -> None:
        waking.set()
        await active.wait()

    monkeypatch.setattr(orchestrator._lakebase_wake, "_await_active", await_active)
    await orchestrator.warm(1)
    await orchestrator.verify_start_state(BOUT, 7)
    async with asyncio.timeout(2):
        arm = asyncio.create_task(orchestrator.prepare(BOUT, 7))
        await waking.wait()
        with pytest.raises(ConnectionSpikeLiveOperationError, match="ARM never prepared"):
            await orchestrator.precommit_launch_intent(BOUT, 7)
        if stop == "cancel":
            arm.cancel()
            with pytest.raises(asyncio.CancelledError):
                await arm
        else:
            if stop == "fence_lost":
                fence.current = False
            else:
                await orchestrator.prove_bout_absent(BOUT)
            active.set()
            with pytest.raises(ConnectionSpikeLiveOperationError):
                await arm
    assert lakebase.connections[0].closed and lakebase.events.count("close") == 1
    assert BOUT not in orchestrator._prepared and not orchestrator._lakebase_wake.holding(BOUT)
    with pytest.raises(ConnectionSpikeLiveOperationError, match="ARM never prepared"):
        await orchestrator.precommit_launch_intent(BOUT, 7)
    assert journal.rows == []


async def ring(orchestrator: GcpConnectionSpikeSetupOrchestrator, lakebase: FakeLakebase) -> Any:
    """The bell after an arm, with each lane's staging and ramp release written into the fake
    endpoint's own log, so the wake's close can be ordered against them."""

    await orchestrator.precommit_launch_intent(BOUT, 7)

    async def staged(stop: Any) -> None:
        lakebase.events.append(f"stage:{stop.lane_id}")

    async def ready(stop: Any) -> None:
        lakebase.events.append(f"ready:{stop.lane_id}")

    return await orchestrator.setup(BOUT, 7, on_lane_ready=ready, on_lane_stage=staged,
                                    t0_ns=orchestrator._monotonic_ns())


async def test_the_arm_wakes_lakebase_and_holds_it_through_the_bell_until_the_bouts_cleanup(
        caplog: pytest.LogCaptureFixture) -> None:
    # FINDINGS 54 (2026-11-10): the r5 endpoint read IDLE at the bell and woke under the ramp's
    # first connections, three of which met XX000. The arm wakes it instead, and holds it awake.
    gcp, journal, lakebase, clock = FakeGcp(), MemoryJournal(), FakeLakebase(), Clock()
    lakebase_wake = wake(lakebase, clock)
    orchestrator = build(gcp, journal, lakebase_wake=lakebase_wake)
    await orchestrator.warm(1)
    with caplog.at_level(logging.WARNING, logger="server.gcp_round5_pool"):
        await orchestrator.prepare(BOUT, 7)
    # Its state, one connection and its SELECT 1, then the API's ACTIVE: all before the arm
    # returned, untimed, with nothing journaled and nothing closed.
    assert lakebase.events == ["state", "connect", "select 1", "state"]
    (held,) = lakebase.connections
    assert not held.closed and held.selects == 1 and lakebase_wake.holding(BOUT)
    assert journal.rows == []
    assert "Lakebase r5 endpoint awake in 0.0 s, at the arm and before the bell" in caplog.text
    assert "it read IDLE first; 1 connect attempt(s)" in caplog.text
    # Repeating prepare on the same fence finds the bout held: no second connection.
    await orchestrator.prepare(BOUT, 7)
    assert lakebase.events.count("connect") == 1
    # FINDINGS 58 (2026-11-10): the ramp's pooled clients do not keep the endpoint awake on
    # Google, so releasing the Lakebase lane's ramp lets nothing go. Held through the bell's
    # intent, both lanes' setup and both ramps' release, with nothing timed to let it go.
    await ring(orchestrator, lakebase)
    assert "ready:lakebase" in lakebase.events and "close" not in lakebase.events
    assert not held.closed and lakebase_wake.holding(BOUT)
    assert clock.slept == []
    # Only the bout's cleanup lets it go.
    await orchestrator.begin_cleanup(BOUT)
    await lakebase_wake.wait_closed(BOUT)
    assert held.closed and not lakebase_wake.holding(BOUT)
    assert lakebase.events[-1] == "close" and lakebase.events.count("close") == 1
    assert len(lakebase.connections) == 1
    await orchestrator.wait_for_cleanup_complete(BOUT)


async def test_an_endpoint_the_api_still_reads_idle_is_awaited_until_it_reads_active() -> None:
    # The API can trail the wake (FINDINGS 3: ACTIVE two seconds after the first connect).
    lakebase, clock = FakeLakebase(states=["IDLE", "IDLE", "INIT"]), Clock()
    orchestrator = build(FakeGcp(), lakebase_wake=wake(lakebase, clock))
    await orchestrator.warm(1)
    await orchestrator.prepare(BOUT, 7)
    assert lakebase.events == ["state", "connect", "select 1", "state", "state", "state"]
    assert clock.slept == [2.0, 2.0]  # IDLE, then INIT, two seconds apart; then ACTIVE
    assert orchestrator._lakebase_wake.holding(BOUT)
    await orchestrator._lakebase_wake.close()
    assert lakebase.connections[0].closed


async def test_xx000_and_dropped_connections_inside_the_wake_are_retried_until_it_answers() -> None:
    lakebase, clock = FakeLakebase(failures=[xx000(), dropped(), xx000()]), Clock()
    orchestrator = build(FakeGcp(), lakebase_wake=wake(lakebase, clock))
    await orchestrator.warm(1)
    await orchestrator.prepare(BOUT, 7)
    # XX000 at the query, a drop at connect, XX000 again, then the answer: four attempts two
    # seconds apart. Each refused connection was closed, and the last is the one held.
    assert lakebase.events.count("connect") == 4 and clock.slept == [2.0, 2.0, 2.0]
    assert [connection.closed for connection in lakebase.connections] == [True, True, False]
    assert orchestrator._lakebase_wake.holding(BOUT) and orchestrator._prepared == {BOUT: 7}
    await orchestrator._lakebase_wake.close()


async def test_a_wake_that_never_answers_fails_the_arm_by_name_and_nothing_can_ring() -> None:
    lakebase, clock = FakeLakebase(failures=[xx000() for _ in range(100)]), Clock()
    orchestrator = build(FakeGcp(), lakebase_wake=wake(lakebase, clock))
    await orchestrator.warm(1)
    with pytest.raises(ConnectionSpikeLiveOperationError,
                       match=r"did not answer SELECT 1 within 60 s of the arm \(31 attempts; "
                             r"the last was answered with SQLSTATE XX000\)"):
        await orchestrator.prepare(BOUT, 7)
    assert all(connection.closed for connection in lakebase.connections)
    assert not orchestrator._lakebase_wake.holding(BOUT) and BOUT not in orchestrator._prepared
    # The bell cannot ring a bout whose arm failed its wake.
    with pytest.raises(ConnectionSpikeLiveOperationError, match="ARM never prepared"):
        await orchestrator.precommit_launch_intent(BOUT, 7)


@pytest.mark.parametrize(("failure", "named"), [
    (psycopg.OperationalError(
        'connection failed: FATAL:  password authentication failed for user "x"'),
     r"refused the arm's wake connection: it was not authenticated \(the GCP setup makes"),
    (psycopg.OperationalError("connection failed: SSL error: certificate verify failed"),
     "it failed TLS verification"),
    (psycopg.errors.lookup("42501")("permission denied for database"),
     "it failed with SQLSTATE 42501"),
])
async def test_a_refused_wake_fails_the_arm_at_once_by_name(failure: BaseException,
                                                             named: str) -> None:
    lakebase = FakeLakebase(failures=[failure])
    orchestrator = build(FakeGcp(), lakebase=lakebase)
    await orchestrator.warm(1)
    with pytest.raises(ConnectionSpikeLiveOperationError, match=named):
        await orchestrator.prepare(BOUT, 7)
    assert lakebase.events.count("connect") == 1


async def test_an_endpoint_the_api_never_reads_active_fails_the_arm_and_lets_go() -> None:
    lakebase, clock = FakeLakebase(stuck="DEGRADED"), Clock()
    orchestrator = build(FakeGcp(), lakebase_wake=wake(lakebase, clock))
    await orchestrator.warm(1)
    with pytest.raises(ConnectionSpikeLiveOperationError,
                       match="answered SELECT 1, but the Postgres API still read it DEGRADED, "
                             "not ACTIVE, 90 s later"):
        await orchestrator.prepare(BOUT, 7)
    (held,) = lakebase.connections
    assert held.closed and not orchestrator._lakebase_wake.holding(BOUT)


async def until(condition: Any) -> None:
    for _ in range(500):
        if condition():
            return
        await asyncio.sleep(0.01)
    raise AssertionError("the condition never held")


async def test_the_hold_keeps_the_endpoint_awake_until_an_unrung_arm_is_settled() -> None:
    # A SELECT 1 every keepalive keeps the 60 s suspend timer from firing however long the room
    # waits between the arm and the bell; an arm that never rings is let go by its settlement.
    lakebase = FakeLakebase()
    lakebase_wake = wake(lakebase, keepalive_seconds=0.01)
    orchestrator = build(FakeGcp(), lakebase_wake=lakebase_wake)
    await orchestrator.warm(1)
    await orchestrator.prepare(BOUT, 7)
    (held,) = lakebase.connections
    await until(lambda: held.selects >= 4)
    assert not held.closed
    await orchestrator.prove_bout_absent(BOUT)
    await lakebase_wake.wait_closed(BOUT)
    assert held.closed and len(lakebase.connections) == 1


async def test_the_keepalive_goes_on_after_the_bell_until_the_bouts_cleanup() -> None:
    # FINDINGS 58 (2026-11-10): idle pooled clients and queries through the pooled host do not
    # count against the endpoint's 60 s suspend timer; only queries on its direct host do. A wake
    # let go 10 s after the ramp's release let the endpoint suspend under a ramp that takes longer
    # than 60 s on Google, and the lane lost nearly every client it held at once. So the hold's
    # SELECT 1 goes on after the bell, through the ramp, until the bout's cleanup.
    lakebase, clock = FakeLakebase(), Clock()
    lakebase_wake = wake(lakebase, clock, keepalive_seconds=0.01)
    orchestrator = build(FakeGcp(), lakebase_wake=lakebase_wake)
    await orchestrator.warm(1)
    await orchestrator.prepare(BOUT, 7)
    (held,) = lakebase.connections
    await ring(orchestrator, lakebase)
    at_bell = held.selects
    # Two minutes past the arm by the hold's own clock, past the endpoint's 60 s timer: still
    # held, and still querying the direct host after the Lakebase lane released its ramp.
    clock.now += 120.0
    await until(lambda: held.selects >= at_bell + 3)
    assert "select 1" in lakebase.events[lakebase.events.index("ready:lakebase"):]
    assert "close" not in lakebase.events
    assert not held.closed and lakebase_wake.holding(BOUT)
    # Only the bout's cleanup lets it go.
    await orchestrator.begin_cleanup(BOUT)
    await lakebase_wake.wait_closed(BOUT)
    assert held.closed and not lakebase_wake.holding(BOUT) and len(lakebase.connections) == 1
    await orchestrator.wait_for_cleanup_complete(BOUT)


async def test_a_cleanup_lets_the_wake_go() -> None:
    lakebase = FakeLakebase()
    lakebase_wake = wake(lakebase)
    orchestrator = build(FakeGcp(), lakebase_wake=lakebase_wake)
    await orchestrator.warm(1)
    await orchestrator.prepare(BOUT, 7)
    await orchestrator.begin_cleanup(BOUT)
    await lakebase_wake.wait_closed(BOUT)
    assert lakebase.connections[0].closed
    await orchestrator.wait_for_cleanup_complete(BOUT)


async def test_a_held_connection_that_drops_is_replaced_and_the_hold_goes_on() -> None:
    lakebase = FakeLakebase()
    lakebase_wake = wake(lakebase, keepalive_seconds=0.01)
    await lakebase_wake.wake(BOUT)
    (first,) = lakebase.connections
    first.failure = dropped()  # its next keepalive meets a dropped connection
    await until(lambda: len(lakebase.connections) == 2 and lakebase.connections[1].selects >= 2)
    assert first.closed and not lakebase.connections[1].closed and lakebase_wake.holding(BOUT)
    await lakebase_wake.close()
    assert lakebase.connections[1].closed


@pytest.mark.parametrize("release", [False, True])
async def test_a_reconnect_needs_its_own_active_proof_before_the_bell(
        monkeypatch: pytest.MonkeyPatch, release: bool) -> None:
    lakebase, journal = FakeLakebase(), MemoryJournal()
    held = wake(lakebase, keepalive_seconds=0.01)
    orchestrator = build(FakeGcp(), journal, lakebase_wake=held)
    await orchestrator.warm(1)
    await orchestrator.prepare(BOUT, 7)
    dropped_first, connect, connected, active = (asyncio.Event() for _ in range(4))

    async def reconnect():
        dropped_first.set()
        await connect.wait()
        return await lakebase.connect()

    async def prove_active():
        connected.set()
        await active.wait()

    monkeypatch.setattr(held, "_connect", reconnect)
    monkeypatch.setattr(held, "_await_active", prove_active)
    lakebase.connections[0].failure = dropped()
    try:
        async with asyncio.timeout(2):
            for waiting in (dropped_first, connected):
                await waiting.wait()
                assert not held.holding(BOUT)
                with pytest.raises(ConnectionSpikeLiveOperationError, match="ARM never prepared"):
                    await orchestrator.precommit_launch_intent(BOUT, 7)
                connect.set()
            assert not journal.rows
            if release:
                held.release(BOUT)
                await held.wait_closed(BOUT)
                assert lakebase.connections[1].closed
            else:
                active.set()
                await until(lambda: held.holding(BOUT))
                await orchestrator.precommit_launch_intent(BOUT, 7)
                assert journal.states() == ["create_intent"]
    finally:
        connect.set()
        active.set()
        await held.close()


async def test_a_hold_nothing_lets_go_closes_itself_at_its_cap(
        caplog: pytest.LogCaptureFixture) -> None:
    lakebase, clock = FakeLakebase(), Clock()
    lakebase_wake = wake(lakebase, clock, keepalive_seconds=0.01)
    await lakebase_wake.wake(BOUT)
    (held,) = lakebase.connections
    # A minute short of the cap the hold still holds, and still queries.
    clock.now += 29 * 60.0
    before = held.selects
    await until(lambda: held.selects >= before + 2)
    assert not held.closed and lakebase_wake.holding(BOUT)
    clock.now += 60.0
    with caplog.at_level(logging.WARNING, logger="server.gcp_round5_pool"):
        await asyncio.wait_for(lakebase_wake.wait_closed(BOUT), timeout=5)
    assert held.closed and "reached its 30-minute cap" in caplog.text


async def test_an_arm_for_another_bout_lets_the_earlier_hold_go() -> None:
    lakebase = FakeLakebase()
    lakebase_wake = wake(lakebase)
    await lakebase_wake.wake("bout-gcp-0")
    await lakebase_wake.wake(BOUT)
    await lakebase_wake.wait_closed("bout-gcp-0")
    first, second = lakebase.connections
    assert first.closed and not second.closed and lakebase_wake.holding(BOUT)
    await lakebase_wake.close()


def test_the_wakes_failures_are_retried_through_a_wake_and_refused_otherwise() -> None:
    assert wake_failure(xx000()) == (True, "was answered with SQLSTATE XX000")
    assert wake_failure(psycopg.errors.lookup("57P03")("the database system is starting up"))[0]
    assert wake_failure(psycopg.errors.lookup("08006")("connection failure"))[0]
    assert wake_failure(dropped()) == (True, "could not connect")
    assert wake_failure(TimeoutError()) == (True, "timed out")
    assert wake_failure(RuntimeError("a control-plane read")) == (True, "failed with RuntimeError")
    assert wake_failure(psycopg.errors.lookup("28P01")("bad password")) == (
        False, "was not authenticated (SQLSTATE 28P01)")
    assert wake_failure(psycopg.OperationalError('FATAL:  role "x" does not exist'))[0] is False
    assert wake_failure(psycopg.errors.lookup("3D000")("no such database"))[0] is False
