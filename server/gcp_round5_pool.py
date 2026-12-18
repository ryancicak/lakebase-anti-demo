"""Round 5's timed setup on Google Cloud: AlloyDB's managed pool, switched on at the bell.

The mapping is Lakebase's included pool (no timed mutation) against AWS's new RDS Proxy (three
mutations) against Azure's built-in PgBouncer (two) against **AlloyDB's managed connection pooling,
off at rest, switched on in one instance update** (GCP design section 6.5; Phase 0 FINDINGS 13 and
26 measured it):

* **One timed mutation.** ``connectionPoolConfig.enabled=true`` and the pool's flags, its client
  ceiling (``max_client_connections``) and ``pool_mode=transaction``, go in the same
  ``instances.patch``; Phase 0 saw the pool answer about 2 min 20 s after the request, with no
  instance restart. The default ceiling admits fewer than the round's 10,000 clients, so the ceiling
  is raised to 10,100 in that call (Azure's number, for the slot a pooler holds for itself). The
  first live bouts sent ``poolMode`` and ``max_client_conn`` instead, which AlloyDB refused with a
  400 every time (FINDINGS 60), so the install has AlloyDB validate this exact request first
  (``validateOnly``), and a refused switch fails the lane at once rather than at the gate's bound.
  The patch starts a long-running operation (2 min 13 s in bout 6, FINDINGS 61), and **AlloyDB's
  own operation is its statement that the switch is complete**: until it ends, the instance record
  reads ``reconciling: true`` with the pool config from before the switch, which flips only a few
  seconds before the end. So the record is read only once the operation has ended, and an
  operation that ends in error fails the lane at once, in AlloyDB's words.
* **The pool answers on the instance's private address alone**, port 6432. The App has no route to
  it, so the gate (one exact transaction committed through the pool) and the baseline proof (the
  port refusing) run on the competitor lane's runner, through the metadata request channel
  (`gcp_round5_runner.runner_gate`). The port can answer before the operation ends (bout 6's
  gate committed about 82 s into a 133 s operation), so **the competitor's setup stops at the last
  of three**: one transaction committed through 6432, AlloyDB's operation ended without error, and
  the record reading the pool on with the round's client limit. Bout 6 stopped at the first, read
  the record "off", and failed the lane at 82.6 s while the switch went on to succeed. The
  channel's round trip rides inside the competitor's clock and the card says so.
* **The baseline reset** turns the pool off (one patch), waits the operation out, and proves the
  port refuses, deciding only on a record with no update in flight: one still applying (the bell's
  switch, or a label change, which reads the same) is waited out first (FINDINGS 61). A ceiling
  set while on does not survive off: the API drops the config with the pool, so no anti-cheat read
  is needed beyond ``enabled`` itself.
* **No second mutation**, so ``raise_seconds`` is always zero; the timings keep Azure's shape so the
  receipt reads the same.

`GcpConnectionSpikeSetupOrchestrator` is `azure_round5_setup.AzureConnectionSpikeSetupOrchestrator`
one for one: AWS's sequencing inherited unchanged (the fence, the journal, the launch barrier, the
cleanup handoffs, `reconcile_failed_cleanup`), with the pool as the one journaled timed resource
under the kind the inherited code looks up (``rds_proxy``: internal, never shown). Its delete, the
reset, asserts the bout's authority again every 30 s while it runs, which AWS's quick delete never
needed: it outlasts the 90 s lease a cleanup after a restart holds (FINDINGS 88).

**The arm wakes Lakebase's r5 endpoint, untimed** (`LakebaseWake`). It scales to zero 60 s after its
last query and wakes on connect in about 2 s (Phase 0 FINDINGS 3), and its pooler answered three of
a bout's first 900 connections with XX000 inside that window, which the sealed harness counted as
terminal (FINDINGS 54, 2026-11-10; the GCP runner has since retried such a login, FINDINGS 79, and
the wake still keeps a waking endpoint out of the bout). Nothing else reaches the endpoint between
warm and bell on Google, so the background arm (`prepare`, after CHECKING) opens one connection to
its direct host, runs ``SELECT 1`` through a wake in progress, waits for the Postgres API to read
it ACTIVE, logs one line, and keeps that connection open with a ``SELECT 1`` every 15 s from the
arm until the bout's cleanup lets it go (`_settle_commands`), or 30 minutes pass. A wake that
fails fails the arm by name.

**The bell does not end the wake: the ramp does not keep the endpoint awake.** On Google, idle
pooled clients and queries through the pooled host do not count as activity for the endpoint's 60 s
suspend timer; only queries on its direct host do (FINDINGS 58, 2026-11-10). A ramp to 10,000 takes
longer than 60 s there, so a wake let go a few seconds after the ramp's release let the endpoint
suspend mid-ramp, and every pooled client the lane held was cut at once. The bell's clocks are
untouched all the same: the wake is one idle direct connection and a tiny query every 15 s, and the
lanes' clocks time connections through the pooled host and the pool.
"""

from __future__ import annotations

import asyncio
import logging
import threading
import time
from collections.abc import AsyncIterator, Awaitable, Callable, Coroutine, Mapping, Sequence
from contextlib import asynccontextmanager
from dataclasses import dataclass, field, replace
from datetime import UTC, datetime, timedelta
from typing import Any

import psycopg

from .connection_spike import PublicSetupEvidence, SetupLaneObservation
from .connection_spike_journal import (
    CreationScope,
    FenceGuard,
    JournalEvent,
    ResourceObservation,
    ResourceSpec,
    Round5CreationCoordinator,
)
from .connection_spike_live import (
    SETUP_DEADLINE_SECONDS,
    ConnectionSpikeCleanupError,
    ConnectionSpikeLiveConfigurationError,
    ConnectionSpikeLiveOperationError,
    ConnectionSpikeLiveSourceUnavailableError,
    ConnectionSpikeLiveSourceUnresolvedError,
    ConnectionSpikeLiveTransientError,
    ConnectionSpikeSetupLaneStop,
    LiveConnectionSpikeSetupOrchestrator,
    SetupLaneReadyCallback,
    SetupLaneStageCallback,
    SetupProgressCallback,
    _SetupResourceAdapter,
    _SetupResources,
)
from .gcp_api import ALLOYDB, GcpClient, GcpError, _error_of
from .gcp_round5_runner import RunnerChannel, RunnerInstallError, runner_gate

logger = logging.getLogger(__name__)

#: The journal kind the inherited `setup`, `precommit_launch_intent` and cleanup look the timed
#: mutation up by. On Google it names the pool's switch; it never reaches a screen.
TIMED_KIND = "rds_proxy"
#: How long the Google clients are good for: tokens are minted as needed, so this is only the
#: window the inherited checks ask for (`prepare` wants a bout deadline plus a minute of it).
CLIENT_LIFETIME_SECONDS = 3600.0
COMPETITOR_ID = "alloydb_postgres"
#: The gate's id, which the frontend's GCP Round 5 replay prints beside the setup phases.
GATE_ID = "alloydb_managed_pool_exact_data_plane"
#: The competitor's setup phases, as the catalog and the frontend name them.
SETUP_PHASES = ("switching_on_pool", "waiting_for_pooled_port", "setup_stop")
POOLED_PORT = 6432
#: Admits the round's 10,000 clients plus the slot a pooler holds for itself (Azure's number). The
#: pool's ``max_client_connections`` flag, as the instance stores it: a string.
ROUND5_MAX_CLIENT_CONN = "10100"
#: The pool's ``pool_mode`` flag at the bell, lowercase as AlloyDB takes it (FINDINGS 60).
ROUND5_POOL_MODE = "transaction"
#: The instance states in which the competitor still serves. A pool switch leaves the instance
#: READY with an operation in flight; MAINTENANCE is AWS's "backing-up".
SERVING_STATES = frozenset({"READY", "MAINTENANCE"})
#: How long the bell's setup waits for the pool to commit and its switch's operation to end, and
#: the reset for the port to refuse: the round's own setup deadline (AWS's Proxy builds can take
#: eleven minutes; the pool took about 2 min 20 s in Phase 0 and 2 min 13 s in bout 6).
GATE_BOUND_SECONDS = 30 * 60.0
#: How long one patch's operation is followed when the reset must wait it out, and how long the
#: journal's inspection waits out an update in flight before it says it cannot tell.
RESET_OPERATION_BOUND_SECONDS = 15 * 60.0
#: Once the switch's operation has ended, how long the instance record may take to read the pool
#: on. Bout 6's switch-off flipped the config about 5 s before its operation ended, and
#: ``reconciling`` went false at the end (FINDINGS 61); the minute is slack for a read that lags.
RECORD_SETTLE_SECONDS = 60.0
#: How long a reset lets the PATCH of the switch it undoes return first (accepted or refused).
SWITCH_RETURN_BOUND_SECONDS = 60.0
#: While a reset runs, how often it asserts the bout's cleanup authority again (FINDINGS 88). A
#: cleanup a restarted App runs re-takes the ring with a lease of 90 s, each assertion renews it
#: for 90 s more, and nothing renews a lapsed one. AWS's delete returns in a moment; the pool's
#: reset takes about 2 min 20 s, so the lease lapsed under it and the journal's commit after it
#: was refused, 114 to 150 s in, three restarts of three. An assertion every 30 s leaves at least
#: 60 s of the lease for the journal's own inspection and commit once the reset is done.
RESET_AUTHORITY_INTERVAL_SECONDS = 30.0
#: How long the absence proof waits out an update in flight before it proves once more: one
#: AlloyDB instance update (a pool switch, a label change) took about 2 min 10 s (FINDINGS 61).
ABSENCE_UPDATE_BOUND_SECONDS = 300.0
#: One reset at a time per instance, in this process (azure_round5_setup's `_RESETS`).
_RESETS: dict[str, asyncio.Lock] = {}

#: The arm's Lakebase wake. Connect attempts are retried this long through a wake in progress.
WAKE_CONNECT_BOUND_SECONDS = 60.0
#: How long the Postgres API may take to read the woken endpoint ACTIVE.
WAKE_ACTIVE_BOUND_SECONDS = 90.0
#: Between connect attempts, and between reads of the endpoint's state.
WAKE_RETRY_SECONDS = 2.0
#: One connect attempt, or one query on the held connection, at most this long.
WAKE_ATTEMPT_SECONDS = 15.0
#: A ``SELECT 1`` on the held connection this often keeps the 60 s suspend timer from firing
#: (Phase 0 saw the endpoint suspend 67 to 83 s after its last query).
WAKE_KEEPALIVE_SECONDS = 15.0
#: A hold that nothing lets go (an arm abandoned without this orchestrator's cleanup) closes
#: itself this long after the arm; the cap is for that alone. A bout's cleanup lets its hold go
#: well inside it (`_settle_commands`): an armed card waits at most 180 s for its bell (the
#: manager's arm TTL), each lane's run is bounded at 600 s on its runner with its 30 s hold
#: inside that (`connection_fanin.RUN_TIMEOUT_SECONDS`), and the cleanup follows. A pool that
#: takes most of its 30-minute setup deadline can keep a bout open past the cap, but the Lakebase
#: lane ramps at the bell on its own clock and has finished long before.
WAKE_HOLD_CAP_SECONDS = 30 * 60.0
WAKE_APPLICATION_NAME = "lakebase-anti-demo-r5-wake"
#: SQLSTATEs a waking endpoint answers with, which a retry outlives: XX000 from Lakebase inside
#: the wake window (FINDINGS 54), the connection class, and "not accepting connections yet".
_WAKING_SQLSTATES = frozenset({"XX000", "57P01", "57P02", "57P03", "53300", "53400"})
#: libpq's words for a refusal no retry outlives, matched case-blind. The error's own text is never
#: repeated: libpq's messages can quote the host they were given.
_WAKE_REFUSALS = (
    ("authentication failed", "was not authenticated"),
    ("does not exist", "named a role or database the endpoint does not have"),
    ("permission denied", "was not permitted to connect"),
    ("pg_hba.conf", "was not permitted to connect"),
    ("certificate", "failed TLS verification"),
)

GateRunner = Callable[[RunnerChannel, str, Mapping[str, Any]], dict[str, Any]]


class PoolSetupError(RuntimeError):
    """The pooled path could not be made, or the baseline could not be proved. No host in it."""


class PoolBusyError(PoolSetupError):
    """The instance is still applying an update, so its record says neither on nor off."""


@dataclass(frozen=True)
class PooledPathTimings:
    """What the bell's Google setup took, each stamp from the switch's request, on the pool's
    clock: the first transaction committed through 6432, the record reading the pool on with the
    round's ceiling (the setup's end), and AlloyDB's operation seen to have succeeded."""

    switch_request_to_gate_seconds: float
    raise_seconds: float
    request_to_ready_seconds: float
    max_client_conn: str
    operation_done_seconds: float = 0.0


@dataclass
class PooledPathStart:
    """The switch, sent: the patch in flight, and when it was asked for.

    The bell's two halves (`AlloyDbPool.begin_pooled_path` and `finish_pooled_path`) are apart so
    the orchestrator can stage the competitor's runner between them, as AWS stages it once
    CreateDBProxy has returned.
    """

    started: float
    write: asyncio.Future[Any]
    #: The monotonic ns at which the patch began, in the thread that makes it: the contract's
    #: request-boundary stamp (AWS's ``create_db_proxy_requested_ns``).
    requested_ns: list[int]


@dataclass(frozen=True)
class BaselineProof:
    enabled: bool
    max_client_conn_visible: bool
    pooled_port_refused: bool
    reset_max_client_conn: bool


@dataclass(frozen=True)
class PoolGateSpec:
    """What the runner's gate connects to: the instance's private address and the pooled port,
    the installation's database, and the Secret Manager secret holding the cluster's admin
    credential, which the runner reads as its own account. No credential is in it."""

    host: str
    port: int
    dbname: str
    project: str
    secret_id: str
    username: str

    def as_request(self, *, port: int | None = None) -> dict[str, Any]:
        return {"host": self.host, "port": self.port if port is None else port,
                "dbname": self.dbname, "project": self.project, "secret_id": self.secret_id,
                "username": self.username}


@dataclass(frozen=True)
class PoolReading:
    """The managed pool as one read of the instance record has it, and whether that record is
    still applying an update.

    An AlloyDB instance record shows a change only when the change's operation ends. For the whole
    operation it reads ``reconciling: true`` with the config from before; bout 6's switch-off
    flipped the config about 5 s before its operation ended, and ``reconciling`` went false at the
    end (FINDINGS 61). A label-only update reads the same. So a reconciling reading is neither on
    nor off, and nothing may be decided on its `enabled`.
    """

    enabled: bool
    ceiling: str | None
    reconciling: bool


def pool_state(instance: Mapping[str, Any] | None) -> PoolReading:
    """The pool as the instance reads: an absent config is off, an absent instance off and settled.

    The ceiling is the pool's ``max_client_connections`` flag, a string (Phase 0's stored config
    after a switch read ``flags: {max_client_connections: 10100, pool_mode: transaction}``).
    """

    if instance is None:
        return PoolReading(enabled=False, ceiling=None, reconciling=False)
    reconciling = bool(instance.get("reconciling"))
    config = instance.get("connectionPoolConfig")
    if not isinstance(config, Mapping):
        return PoolReading(enabled=False, ceiling=None, reconciling=reconciling)
    flags = config.get("flags") if isinstance(config.get("flags"), Mapping) else {}
    ceiling = flags.get("max_client_connections")
    return PoolReading(enabled=bool(config.get("enabled")),
                       ceiling=str(ceiling) if ceiling is not None else None,
                       reconciling=reconciling)


def _refused_switch(error: BaseException) -> PoolSetupError:
    return PoolSetupError(f"AlloyDB refused the managed pool switch: {error}")


def _raise_if_refused(switch: asyncio.Future[Any]) -> None:
    """Raise at once when the switch's PATCH has already failed; a switch in flight passes."""

    if switch.done() and not switch.cancelled():
        error = switch.exception()
        if error is not None:
            raise _refused_switch(error) from error


def _returned(switch: asyncio.Future[Any]) -> bool:
    """Whether the switch's PATCH has returned its operation (a refusal is raised before this)."""

    return switch.done() and not switch.cancelled() and switch.exception() is None


async def _switch_answered(switch: asyncio.Future[Any]) -> bool:
    """Whether the switch's PATCH has returned, accepted or refused, once it has been let return
    for `SWITCH_RETURN_BOUND_SECONDS` at most. A refusal is looked at, so it is not logged later as
    unseen."""

    await asyncio.wait({switch}, timeout=SWITCH_RETURN_BOUND_SECONDS)
    if not switch.done():
        return False
    if not switch.cancelled():
        switch.exception()
    return True


async def _drain_probes(*tasks: asyncio.Task[Any]) -> None:
    """A further cancellation must not detach a worker or interrupt sibling cleanup."""

    drain = asyncio.gather(*tasks, return_exceptions=True)
    cancelled = None
    while not drain.done():
        try:
            await asyncio.shield(drain)
        except asyncio.CancelledError as exc:
            cancelled = exc
    if cancelled is not None:
        raise cancelled


async def gather_warm(*operations: Coroutine[Any, Any, Any]) -> list[Any]:
    """Cancel and join siblings at each warm boundary, preserving the first error."""

    tasks = [asyncio.create_task(operation) for operation in operations]
    try:
        # Own cancellation here so gather cannot cancel a child's cleanup twice.
        return await asyncio.gather(*(asyncio.shield(task) for task in tasks))
    except BaseException:
        for task in tasks:
            task.cancel()
        await _drain_probes(*tasks)
        raise


async def run_probe[T](probe: Callable[[threading.Event], T]) -> T:
    """Stop a superseded probe's waits, then join any in-flight provider call."""

    cancel = threading.Event()
    worker = asyncio.create_task(asyncio.to_thread(probe, cancel))
    try:
        return await asyncio.shield(worker)
    except asyncio.CancelledError:
        # Cancelling to_thread alone cannot stop its worker. A submitted metadata
        # write, in particular, must finish under the VM lock before handoff.
        cancel.set()
        await _drain_probes(worker)
        raise


async def check_watcher(channel: RunnerChannel, vm: str) -> str | None:
    def check(cancel: threading.Event) -> str | None:
        if isinstance(channel, RunnerChannel):
            return channel.watcher_ready(vm, cancel_event=cancel)
        return channel.watcher_ready(vm)

    return await run_probe(check)


class AlloyDbPool:
    """The r5 instance's managed pool: switched on at the bell, proved off between bouts."""

    def __init__(
        self,
        api: GcpClient,
        *,
        region: str,
        cluster: str,
        instance: str,
        channel: RunnerChannel,
        competitor_runner_vm: str,
        gate_spec: PoolGateSpec,
        gate: GateRunner | None = None,
        sleep: Callable[[float], Awaitable[None]] = asyncio.sleep,
        clock: Callable[[], float] = time.monotonic,
        gate_bound_seconds: float = GATE_BOUND_SECONDS,
        probe_interval_seconds: float = 2.0,
    ) -> None:
        self._api = api
        self._region = region
        self._cluster = cluster
        self._instance = instance
        self._channel = channel
        self._runner = competitor_runner_vm
        self._spec = gate_spec
        self._gate = gate
        self._sleep = sleep
        self._clock = clock
        self._gate_bound = gate_bound_seconds
        self._probe_interval = probe_interval_seconds

    # Reads ------------------------------------------------------------------------------------

    def read_instance(self) -> dict[str, Any] | None:
        return self._api.get_instance(self._region, self._cluster, self._instance)

    async def state(self) -> PoolReading:
        return pool_state(await asyncio.to_thread(self.read_instance))

    async def settled_state(self, *, bound_seconds: float) -> PoolReading:
        """The record once the instance is applying no update: read every probe interval for at
        most `bound_seconds`. A reading still reconciling at the bound is returned as it is, for
        the caller to judge (FINDINGS 61: a reconciling record reads the config from before)."""

        started = self._clock()
        while True:
            reading = await self.state()
            if not reading.reconciling or self._clock() - started >= bound_seconds:
                return reading
            await self._sleep(self._probe_interval)

    async def _ask_gate(self) -> dict[str, Any]:
        """The runner's one exact transaction through the pool, or its refusal."""

        args = self._channel, self._runner, self._spec.as_request()

        def probe(cancel: threading.Event) -> dict[str, Any]:
            if self._gate is not None:
                return self._gate(*args)
            return runner_gate(*args, cancel_event=cancel)

        try:
            return await run_probe(probe)
        except RunnerInstallError as exc:
            raise PoolSetupError(f"the competitor runner's gate did not answer: {exc}") from exc

    async def _commit_once(self) -> bool:
        answer = await self._ask_gate()
        return bool(answer.get("committed"))

    async def _refused(self) -> bool:
        answer = await self._ask_gate()
        return bool(answer.get("refused")) and not answer.get("committed")

    # The bell -----------------------------------------------------------------------------------

    @staticmethod
    def switch_request() -> dict[str, Any]:
        """The bell's switch, as `begin_pooled_path` sends it and `validate_switch` has AlloyDB
        check it: the pool on, with the round's client ceiling and transaction pooling."""

        return {"enabled": True, "max_client_connections": int(ROUND5_MAX_CLIENT_CONN),
                "pool_mode": ROUND5_POOL_MODE}

    async def validate_switch(self) -> None:
        """Have AlloyDB check the bell's switch without running it (``validateOnly``), so the
        install proves the request well-formed before any bout sends it (FINDINGS 60). Nothing
        changes on the instance. Raises PoolSetupError, with the API's message, on a refusal."""

        try:
            await asyncio.to_thread(self._api.validate_connection_pooling, self._region,
                                    self._cluster, self._instance, **self.switch_request())
        except GcpError as exc:
            raise PoolSetupError(
                f"AlloyDB refused the managed pool switch the bell sends: {exc}") from exc

    async def make_pooled_path(self) -> PooledPathTimings:
        """The lane's timed setup after the bell. Raises PoolSetupError on a timeout."""

        return await self.finish_pooled_path(self.begin_pooled_path())

    def begin_pooled_path(self, *, executor: Any = None) -> PooledPathStart:
        """Send the switch, the bell's one timed mutation, and return at once.

        `executor` is a worker made before the bell, so none is created between it and the
        request (AWS warms its CreateDBProxy worker for the same reason).
        """

        requested: list[int] = []
        request = self.switch_request()

        def switch() -> dict[str, Any]:
            requested.append(time.monotonic_ns())
            return self._api.set_connection_pooling(self._region, self._cluster, self._instance,
                                                    **request)

        write = asyncio.get_running_loop().run_in_executor(executor, switch)
        return PooledPathStart(started=self._clock(), write=write, requested_ns=requested)

    async def finish_pooled_path(self, start: PooledPathStart) -> PooledPathTimings:
        """The lane's setup once the switch is sent. It is done when all three hold: one
        transaction has committed through 6432 (the runner's gate), the switch's own operation
        has ended without error, and the instance record reads the pool on with the round's
        ceiling and no update in flight. Raises PoolSetupError.

        Why all three (FINDINGS 61, bout 6): the pooled port answered about 82 s into a 133 s
        operation, and for the whole operation the record read ``reconciling: true`` with the pool
        still off. The lane read the record at the first commit, found "off", and failed at 82.6 s
        while AlloyDB went on to finish the switch. AlloyDB's operation is its statement that the
        switch is complete, and its record says "off" until then, so the competitor's setup stops
        at the last of the three.

        Each turn looks at the switch first. A refused PATCH (a 400, answered at once: FINDINGS
        60) starts no operation, so nothing will ever answer on 6432, and an operation that ends
        in error has said so: both fail the lane at once, in AlloyDB's words, not at the bound.
        Once the PATCH has returned, its operation is read once a turn until it has ended; the
        gate is asked once a turn until its first commit, and not again after it.
        """

        started, switch = start.started, start.write
        gate_at: float | None = None
        done_at: float | None = None
        while self._clock() - started < self._gate_bound:
            _raise_if_refused(switch)
            if done_at is None and _returned(switch) and await self._switch_done(switch.result()):
                done_at = self._clock() - started
            if gate_at is None and await self._commit_once():
                gate_at = self._clock() - started
            if gate_at is not None and done_at is not None:
                break
            await self._sleep(self._probe_interval)
        _raise_if_refused(switch)
        if gate_at is None:
            raise PoolSetupError("AlloyDB's managed pool did not answer on its pooled port")
        if done_at is None:
            raise PoolSetupError("AlloyDB's managed pool switch did not finish within the round's "
                                 "setup deadline")
        ready_at = await self._record_reads_on(started)
        # A warning on purpose, as the Lakebase wake's line is: it is the operator log's threshold
        # (server_launch), the App's log keeps little else, and these three times are what is read
        # after each bout to see where the competitor's setup went.
        logger.warning(
            "AlloyDB r5 managed pool on: 6432 committed %.1f s after the switch was requested, "
            "AlloyDB's operation was seen finished at %.1f s, and the instance record read the "
            "pool on with the round's client limit at %.1f s, where the competitor's setup stops.",
            gate_at, done_at, ready_at)
        return PooledPathTimings(switch_request_to_gate_seconds=gate_at, raise_seconds=0.0,
                                 request_to_ready_seconds=ready_at,
                                 max_client_conn=ROUND5_MAX_CLIENT_CONN,
                                 operation_done_seconds=done_at)

    async def _switch_done(self, operation: Mapping[str, Any]) -> bool:
        """One read of the switch's operation: True once it has succeeded, False while it runs.
        One that ended in error raises at once, with AlloyDB's message (no project in it)."""

        try:
            outcome, detail = await asyncio.to_thread(self._api.operation_state, ALLOYDB,
                                                      operation)
        except GcpError as exc:  # the PATCH answered no operation to follow
            raise PoolSetupError(
                f"AlloyDB's managed pool switch could not be followed: {exc}") from exc
        if outcome == "Failed":
            _code, message = _error_of(detail)
            raise PoolSetupError(
                f"AlloyDB's managed pool switch failed: {message or 'no reason given'}")
        return outcome == "Succeeded"

    async def _record_reads_on(self, started: float) -> float:
        """Once the switch's operation has ended: the record, until it reads the pool on with no
        update in flight, for at most `RECORD_SETTLE_SECONDS`. Returns when it did, from
        `started`. A settled record with another ceiling is an answer, and fails at once."""

        settling = self._clock()
        while True:
            reading = await self.state()
            if reading.enabled and not reading.reconciling:
                if reading.ceiling == ROUND5_MAX_CLIENT_CONN:
                    return self._clock() - started
                break
            if self._clock() - settling >= RECORD_SETTLE_SECONDS:
                break
            await self._sleep(self._probe_interval)
        raise PoolSetupError("AlloyDB's managed pool did not take the round's client limit")

    # Between bouts -----------------------------------------------------------------------------

    async def reset_baseline(self) -> BaselineProof:
        """Back to the database-only start: the pool off, its operation out, 6432 refusing.

        It corrects itself from whatever it finds, in one loop bounded by the gate's bound from
        its start. Each turn reads the record and decides only on a settled one: an update still
        in flight (the bell's switch, whose record has not flipped yet, or any other: a label
        change reads the same) is waited out; a pool on is switched off, that operation waited
        out, and the record read again; a pool off is done once 6432 refuses, and a pooler still
        draining is waited out.

        Bout 6 (FINDINGS 61) is why. Its cleanup started while the switch-on's operation was in
        flight, read the record "off", sent no switch-off, and waited its whole bound for a port
        that kept answering once the pool came up at the operation's end. A towel seconds after
        the bell would have read "off" with the pooler not yet answering and been done at once,
        leaving the pool to come on at rest two minutes later.
        """

        started = self._clock()
        reset = False
        while True:
            reading = await self.state()
            settled_off = not reading.reconciling and not reading.enabled
            if settled_off and await self._refused():
                break
            if self._clock() - started >= self._gate_bound:
                if reading.reconciling:
                    raise PoolSetupError("AlloyDB's instance was still applying an update when "
                                         "the reset's deadline passed")
                raise PoolSetupError("AlloyDB's managed pool still answers after switching off")
            if reading.reconciling or settled_off:
                await self._sleep(self._probe_interval)
                continue
            reset = reset or reading.ceiling is not None
            await self._switch_off()
        proof = await self.prove_database_only_start()
        return replace(proof, reset_max_client_conn=reset)

    async def _switch_off(self) -> None:
        """One switch-off, its operation followed to its end."""

        operation = await asyncio.to_thread(
            self._api.set_connection_pooling, self._region, self._cluster, self._instance,
            enabled=False)
        outcome, _detail = await asyncio.to_thread(
            self._api.wait_operation, ALLOYDB, operation,
            bound_seconds=RESET_OPERATION_BOUND_SECONDS)
        if outcome != "Succeeded":
            raise PoolSetupError(f"AlloyDB's managed pool did not switch off: {outcome}")

    async def prove_database_only_start(self) -> BaselineProof:
        """Before the bell: the pool off, no ceiling in its config, and 6432 refusing.

        An instance still applying an update is not at the start, and PoolBusyError says so before
        the gate is asked: its record reads the config from before the update (FINDINGS 61), so a
        towel seconds after the bell found it "off" with the pooler not yet answering, and the
        proof passed with the switch-on in flight.
        """

        reading = await self.state()
        if reading.reconciling:
            raise PoolBusyError("AlloyDB's instance is still applying an update")
        refused = await self._refused()
        if reading.enabled or reading.ceiling is not None or not refused:
            raise PoolSetupError("AlloyDB's managed pool is not at the database-only start")
        return BaselineProof(enabled=reading.enabled,
                             max_client_conn_visible=reading.ceiling is not None,
                             pooled_port_refused=refused, reset_max_client_conn=False)


# The arm's Lakebase wake --------------------------------------------------------------------------


class LakebaseWakeError(RuntimeError):
    """Round 5's Lakebase endpoint could not be woken before the bell. No host or credential."""


def wake_failure(error: BaseException) -> tuple[bool, str]:
    """Whether a failed wake attempt is worth another, and what it was, in fixed words."""

    sqlstate = getattr(error, "sqlstate", None)
    if isinstance(sqlstate, str) and sqlstate:
        if sqlstate in _WAKING_SQLSTATES or sqlstate.startswith("08"):
            return True, f"was answered with SQLSTATE {sqlstate}"
        if sqlstate.startswith("28"):
            return False, f"was not authenticated (SQLSTATE {sqlstate})"
        return False, f"failed with SQLSTATE {sqlstate}"
    if isinstance(error, TimeoutError):
        return True, "timed out"
    text = str(error).casefold()
    for marker, phrase in _WAKE_REFUSALS:
        if marker in text:
            return False, phrase
    if isinstance(error, psycopg.OperationalError | OSError):
        return True, "could not connect"
    # The credential's control-plane call, failing in passing: tried again within the bound.
    return True, f"failed with {type(error).__name__}"


async def _select_one(connection: Any) -> None:
    cursor = await connection.execute("SELECT 1")
    row = await cursor.fetchone()
    if row is None or tuple(row)[:1] != (1,):
        raise LakebaseWakeError("Round 5's Lakebase endpoint answered SELECT 1 with another row")


async def _close_quietly(connection: Any) -> None:
    if connection is None:
        return
    try:
        await connection.close()
    except Exception:  # a connection that will not close cleanly is gone either way
        logger.debug("Round 5's Lakebase wake connection did not close cleanly", exc_info=True)


@dataclass
class _WakeHold:
    """One bout's wake: its open connection, and what lets it go."""

    bout_id: str
    connection: Any
    started: float
    released: asyncio.Event = field(default_factory=asyncio.Event)
    task: asyncio.Task[None] | None = None
    active: bool = False
    reconnecting: bool = False
    keepalives: int = 0


class LakebaseWake:
    """Round 5's Lakebase endpoint, woken at the arm and held awake until the bout's cleanup.

    `connect` opens one connection to the endpoint's direct host (`gcp_round5.gcp_lakebase_wake`:
    the App's own Lakebase login, TLS verify-full); `endpoint_state` reads the endpoint's
    ``status.current_state`` off the Postgres API. One bout is held at a time.

    The hold runs through the bell and the whole ramp. On Google, idle pooled clients and queries
    through the pooled host do not count as activity for the endpoint's 60 s suspend timer; only
    queries on its direct host do (FINDINGS 58, 2026-11-10). So the ramp's clients never keep the
    endpoint awake, and this connection's ``SELECT 1`` every keepalive is what does, until
    `release` (the bout's cleanup, an unrung arm's settlement, `close`, an arm for another bout)
    or the cap lets it go.
    """

    def __init__(
        self,
        *,
        connect: Callable[[], Awaitable[Any]],
        endpoint_state: Callable[[], str],
        sleep: Callable[[float], Awaitable[None]] = asyncio.sleep,
        clock: Callable[[], float] = time.monotonic,
        connect_bound_seconds: float = WAKE_CONNECT_BOUND_SECONDS,
        active_bound_seconds: float = WAKE_ACTIVE_BOUND_SECONDS,
        retry_seconds: float = WAKE_RETRY_SECONDS,
        attempt_seconds: float = WAKE_ATTEMPT_SECONDS,
        keepalive_seconds: float = WAKE_KEEPALIVE_SECONDS,
        hold_cap_seconds: float = WAKE_HOLD_CAP_SECONDS,
    ) -> None:
        if min(attempt_seconds, keepalive_seconds) <= 0:
            raise ValueError("a wake attempt and its keepalive need positive bounds")
        self._connect = connect
        self._endpoint_state = endpoint_state
        self._sleep = sleep
        self._clock = clock
        self._connect_bound = connect_bound_seconds
        self._active_bound = active_bound_seconds
        self._retry = retry_seconds
        self._attempt = attempt_seconds
        self._keepalive = keepalive_seconds
        self._hold_cap = hold_cap_seconds
        self._holds: dict[str, _WakeHold] = {}
        self._lock = asyncio.Lock()

    def holding(self, bout_id: str) -> bool:
        """Whether this bout's hold has proved ACTIVE and has not been let go."""

        hold = self._holds.get(bout_id)
        return (hold is not None and hold.active and hold.connection is not None
                and not getattr(hold.connection, "closed", False)
                and hold.task is not None and not hold.task.done() and not hold.released.is_set()
                and self._clock() < hold.started + self._hold_cap)

    async def wake(self, bout_id: str) -> float | None:
        """Wake the endpoint for this bout and hold it awake: the seconds it took, or None when the
        bout is held already. Raises LakebaseWakeError, by name, when it cannot."""

        async with self._lock:
            if self.holding(bout_id):
                return None
            # Don't overwrite a previous hold still reconnecting for this same bout.
            for other in tuple(self._holds):
                self.release(other)
            await self.wait_closed(bout_id)
            started = self._clock()
            before = await self._state()
            connection, attempts = await self._connect_awake()
            hold = _WakeHold(bout_id=bout_id, connection=connection, started=self._clock())
            hold.task = asyncio.create_task(self._keep_awake(hold),
                                            name=f"round5-lakebase-wake-{bout_id}")
            self._holds[bout_id] = hold
            try:
                await self._await_active()
                if hold.connection is connection:
                    hold.active = True
                if not self.holding(bout_id):
                    raise LakebaseWakeError("Round 5's Lakebase wake was released during the arm")
            except BaseException:
                self.release(bout_id)
                await asyncio.gather(hold.task, return_exceptions=True)
                raise
            took = self._clock() - started
        # A warning, because that is the operator log's threshold (server_launch).
        logger.warning(
            "Lakebase r5 endpoint awake in %.1f s, at the arm and before the bell, so untimed "
            "(bout %s: it read %s first; %d connect attempt(s)). Its wake connection stays open, "
            "a SELECT 1 every %.0f s on the direct host, through the bell and the ramp until the "
            "bout's cleanup lets it go.", took, bout_id, before, attempts, self._keepalive)
        return took

    def release(self, bout_id: str) -> None:
        """Let this bout's hold go now. Idempotent; never raises."""

        hold = self._holds.get(bout_id)
        if hold is not None and not hold.released.is_set():
            hold.released.set()
            if hold.reconnecting and hold.task is not None:
                hold.task.cancel()  # Don't wait out another connect/ACTIVE budget on release.

    async def wait_closed(self, bout_id: str) -> None:
        """Until this bout's hold has closed its connection."""

        hold = self._holds.get(bout_id)
        if hold is not None and hold.task is not None:
            await asyncio.gather(hold.task, return_exceptions=True)

    async def close(self) -> None:
        """Let every hold go, and wait for their connections to close."""

        for bout_id in tuple(self._holds):
            self.release(bout_id)
        await asyncio.gather(*(hold.task for hold in self._holds.values()
                               if hold.task is not None), return_exceptions=True)

    async def _state(self) -> str:
        try:
            state = await asyncio.to_thread(self._endpoint_state)
        except Exception as exc:  # a read failing in passing: the wait reads again
            return f"UNREADABLE ({type(exc).__name__})"
        return str(state or "").upper() or "UNKNOWN"

    async def _await_active(self) -> None:
        started = self._clock()
        while True:
            state = await self._state()
            if state == "ACTIVE":
                return
            if self._clock() - started >= self._active_bound:
                raise LakebaseWakeError(
                    "Round 5's Lakebase endpoint answered SELECT 1, but the Postgres API still "
                    f"read it {state}, not ACTIVE, {self._active_bound:.0f} s later")
            await self._sleep(self._retry)

    async def _connect_awake(self) -> tuple[Any, int]:
        """One connection that has answered SELECT 1, retried through a wake in progress."""

        started = self._clock()
        attempts, last = 0, ""
        while True:
            attempts += 1
            connection: Any = None
            try:
                async with asyncio.timeout(self._attempt):
                    connection = await self._connect()
                    await _select_one(connection)
                return connection, attempts
            except (LakebaseWakeError, asyncio.CancelledError):
                await _close_quietly(connection)
                raise
            except Exception as exc:
                await _close_quietly(connection)
                retryable, last = wake_failure(exc)
                if not retryable:
                    raise LakebaseWakeError(
                        f"Round 5's Lakebase endpoint refused the arm's wake connection: it {last}"
                        + (" (the GCP setup makes the App's own Lakebase login on the r5 "
                           "branch: run it again)" if "authenticated" in last else "")
                    ) from exc
            if self._clock() - started >= self._connect_bound:
                raise LakebaseWakeError(
                    "Round 5's Lakebase endpoint did not answer SELECT 1 within "
                    f"{self._connect_bound:.0f} s of the arm ({attempts} attempts; the last "
                    f"{last})")
            await self._sleep(self._retry)

    async def _keep_awake(self, hold: _WakeHold) -> None:
        """The hold: a SELECT 1 every keepalive until let go, connecting again if it drops."""

        try:
            while not hold.released.is_set():
                remaining = hold.started + self._hold_cap - self._clock()
                if remaining <= 0:
                    logger.warning(
                        "Round 5's Lakebase wake for bout %s reached its %.0f-minute cap with "
                        "nothing letting it go; its connection closes now", hold.bout_id,
                        self._hold_cap / 60)
                    return
                try:
                    await asyncio.wait_for(hold.released.wait(),
                                           timeout=min(self._keepalive, remaining))
                except TimeoutError:
                    pass
                if hold.released.is_set():
                    return
                try:
                    async with asyncio.timeout(self._attempt):
                        await _select_one(hold.connection)
                    hold.keepalives += 1
                except Exception as exc:
                    # The previous connection's ACTIVE observation cannot authorize
                    # a bell during a reconnect, or attest the replacement connection.
                    hold.active = False
                    previous, hold.connection = hold.connection, None
                    logger.warning(
                        "Round 5's Lakebase wake connection for bout %s failed its keepalive "
                        "(%s); connecting again", hold.bout_id, type(exc).__name__)
                    await _close_quietly(previous)
                    if hold.released.is_set():
                        return
                    hold.reconnecting = True
                    try:
                        hold.connection, _ = await self._connect_awake()
                        await self._await_active()
                        hold.active = True
                    except LakebaseWakeError as error:
                        logger.error(
                            "Round 5's Lakebase wake for bout %s could not connect again (%s); "
                            "the endpoint may suspend before the bout is over", hold.bout_id,
                            error)
                        return
                    finally:
                        hold.reconnecting = False
        finally:
            hold.active = False
            await _close_quietly(hold.connection)
            hold.connection = None


@dataclass(frozen=True)
class GcpRound5SetupConfig:
    """Secret-free inputs for Google's timed setup.

    The first group is what the inherited sequencing reads from AWS's config, under the same
    names; the rest is what the Google calls need.
    """

    baseline_sha256: str
    deterministic_name_prefix: str
    lakebase_pooled_host: str
    lakebase_credential_sha256: str
    competitor_credential_sha256: str
    #: The competitor's sealed credential in Secret Manager, by its ARN-shaped identifier.
    proxy_secret_arn: str
    #: The r5 instance: its id, its full resource name and its private address. The pooled path is
    #: this address, on 6432.
    competitor_target_id: str
    competitor_resource_id: str
    competitor_host: str
    #: The runner VM serving each lane.
    runner_vm_names: Mapping[str, str]
    deadline_seconds: float = SETUP_DEADLINE_SECONDS
    secret_name_prefix: str = "anti-demo-round5"
    #: No role is made on Google.
    proxy_service_role_arn: str = ""
    competitor_id: str = COMPETITOR_ID

    def __post_init__(self) -> None:
        if set(self.runner_vm_names) != {"lakebase", "competitor"}:
            raise ConnectionSpikeLiveConfigurationError(
                "Round 5 on GCP needs exactly one runner VM per lane")
        if len(set(self.runner_vm_names.values())) != 2:
            raise ConnectionSpikeLiveConfigurationError(
                "Round 5 on GCP requires two distinct runner VMs")
        for name in ("baseline_sha256", "competitor_target_id", "competitor_resource_id",
                     "competitor_host", "proxy_secret_arn", "lakebase_pooled_host"):
            if not str(getattr(self, name)).strip():
                raise ConnectionSpikeLiveConfigurationError(
                    f"Round 5 GCP setup config is missing {name}")


@dataclass(frozen=True)
class GcpSetupClients:
    """The inherited checks' "clients": the Google client, and the window they're good for."""

    api: GcpClient
    expires_at: datetime


@dataclass(frozen=True)
class GcpWarmSetupContext:
    """What warm proved, in the shape the engine and warm provider read (`observed_at`,
    `clients.expires_at`). Google has no security groups to carry."""

    clients: GcpSetupClients
    observed_at: datetime
    rds_security_group_id: str = ""
    proxy_security_group_id: str = ""


@dataclass
class _Switches:
    """Each bout's switch in flight, from its timed patch to its gate."""

    by_bout: dict[str, PooledPathStart] = field(default_factory=dict)


@asynccontextmanager
async def _authority_kept(assert_authority: Callable[[], Awaitable[Any]], *, interval: float,
                          name: str) -> AsyncIterator[None]:
    """Assert the authority again every `interval` while the block runs, in a task of its own.

    The assertions never change the block's outcome. One that raises is logged once, by its type
    alone (an exception's text can carry a DSN), and no other is made: the journal's own check
    after the block decides, as it did before. The task waits on an event between assertions and
    is stopped through it rather than cancelled, so an assertion in flight (a statement on a
    reused coordination connection) finishes, and it is awaited before the block's return,
    exception or cancellation leaves here.
    """

    stop = asyncio.Event()

    async def keep() -> None:
        while not stop.is_set():
            try:
                await asyncio.wait_for(stop.wait(), timeout=interval)
            except TimeoutError:
                pass
            if stop.is_set():
                return
            try:
                await assert_authority()
            except Exception as exc:
                logger.warning(
                    "Round 5's pool reset could not assert its cleanup authority again (%s); the "
                    "journal's own check after the reset decides", type(exc).__name__)
                return

    keeper = asyncio.create_task(keep(), name=name)
    try:
        yield
    finally:
        stop.set()
        # Awaited, never cancelled from here. Only a second cancellation of this task, arriving
        # while it waits, reaches the keeper, as it reaches anything gathered.
        await asyncio.gather(keeper, return_exceptions=True)


class GcpConnectionSpikeSetupOrchestrator(LiveConnectionSpikeSetupOrchestrator):
    """AWS's setup sequencing, with AlloyDB's managed pool as the timed resource, and the arm's
    Lakebase wake (`LakebaseWake`), held from the arm until the bout's cleanup."""

    def __init__(
        self,
        config: GcpRound5SetupConfig,
        *,
        api: GcpClient,
        channel: RunnerChannel,
        pool: AlloyDbPool,
        journal: Any,
        fence: FenceGuard,
        fresh_lakebase_host: Any,
        lakebase_wake: LakebaseWake,
        clock: Callable[[], datetime] = lambda: datetime.now(UTC),
        **kwargs: Any,
    ) -> None:
        super().__init__(config, journal=journal, fence=fence,  # type: ignore[arg-type]
                         fresh_lakebase_host=fresh_lakebase_host, session_factory=None, **kwargs)
        self._api = api
        self._channel = channel
        self._pool = pool
        self._clock = clock
        self._switches = _Switches()
        self._lakebase_wake = lakebase_wake
        self._arm_hold_active = lakebase_wake.holding

    # The arm and the Lakebase wake -------------------------------------------------------------

    async def prepare(self, bout_id: str, fencing_token: int) -> None:
        """AWS's arm binding unchanged, then Round 5's Lakebase endpoint woken and held, untimed.

        The inherited `verify_start_state` binds under the session lock. Only the background
        arm calls this method: the endpoint can take longer to wake than the browser will wait
        for both the arm response and a read of the session.

        The hold outlives the bell. AWS's Lakebase lane (`_setup_lakebase`) is inherited
        unchanged, and releasing its ramp lets nothing go: the ramp's pooled clients do not keep
        the endpoint awake on Google (FINDINGS 58). The bout's cleanup (`_settle_commands`) or an
        unrung arm's settlement (`prove_bout_absent`) lets it go, or one of `LakebaseWake`'s own
        ends: `close`, an arm for another bout, the cap.
        """

        await super().prepare(bout_id, fencing_token)
        scope = self._scopes[bout_id]
        try:
            await self._lakebase_wake.wake(bout_id)
            # The wake can outlast a lease. Do not stage a resident for a lost or settled arm.
            await self._fence.assert_current(scope)
            if (self._prepared.get(bout_id) != fencing_token
                    or not self._lakebase_wake.holding(bout_id)):
                raise LakebaseWakeError("Round 5's Lakebase wake was released during the arm")
        except BaseException as exc:
            await self.release_failed_prepare(bout_id, fencing_token)
            if isinstance(exc, LakebaseWakeError):
                raise ConnectionSpikeLiveOperationError(str(exc)) from exc
            raise

    async def release_failed_prepare(self, bout_id: str, fencing_token: int) -> None:
        if self._prepared.get(bout_id) in {None, fencing_token}:
            await self._settle_commands(bout_id)
            await self._lakebase_wake.wait_closed(bout_id)

    # Clients and warm -------------------------------------------------------------------------

    async def _assumed_clients(  # type: ignore[override]
        self, bout_id: str, *, minimum_lifetime_seconds: float = SETUP_DEADLINE_SECONDS + 60,
    ) -> GcpSetupClients:
        lifetime = max(CLIENT_LIFETIME_SECONDS, float(minimum_lifetime_seconds) + 60.0)
        return GcpSetupClients(api=self._api,
                               expires_at=self._clock() + timedelta(seconds=lifetime))

    async def warm(  # type: ignore[override]
        self, generation: int, *, cleaned_bout_id: str | None = None,
    ) -> GcpWarmSetupContext:
        """Every slow prerequisite before a session can claim, read over Google's APIs."""

        clients = await self._assumed_clients(f"warm-{generation}")
        instance, *runners = await gather_warm(
            run_probe(lambda _: self._pool.read_instance()),
            *(check_watcher(self._channel, self.config.runner_vm_names[lane])
              for lane in ("lakebase", "competitor")),
        )
        self._require_sealed_instance(instance)
        for lane, ready in zip(("lakebase", "competitor"), runners, strict=True):
            if ready is None:
                # AWS's "temporarily absent from SSM": retried, never a configuration fault.
                raise ConnectionSpikeLiveTransientError(
                    f"Round 5's {lane} runner VM is not running with its watcher ready")
        return await self._prove_warm(
            clients, cleaned_bout_id, allow_reset=self._warm_context is None)

    async def refresh_with_dispatch(
        self, generation: int, refresh_lane: Callable[[str], Coroutine[Any, Any, datetime]],
        *, cleaned_bout_id: str | None,
    ) -> tuple[GcpWarmSetupContext, dict[str, datetime]]:
        """Each lane's dispatch preflight checks its watcher for this refresh only."""

        async def check_instance() -> GcpSetupClients:
            clients = await self._assumed_clients(f"warm-{generation}")
            self._require_sealed_instance(await run_probe(lambda _: self._pool.read_instance()))
            return clients

        lanes = tuple(self.config.runner_vm_names)
        clients, *expirations = await gather_warm(
            check_instance(), *(refresh_lane(lane) for lane in lanes))
        # No gate or context change until both live watcher checks have succeeded.
        context = await self._prove_warm(clients, cleaned_bout_id, allow_reset=False)
        return context, dict(zip(lanes, expirations, strict=True))

    async def _prove_warm(self, clients: GcpSetupClients, cleaned_bout_id: str | None, *,
                          allow_reset: bool) -> GcpWarmSetupContext:
        # A refresh on an already warm engine can overlap a claim of the old capsule.
        # Only an initial warm or a fenced cleanup can safely switch the pool off.
        await self._discover_orphaned_addons(clients, "", include_legacy=False,
                                             bout_id=cleaned_bout_id, allow_reset=allow_reset)
        context = GcpWarmSetupContext(clients=clients, observed_at=self._clock())
        self._warm_context = context  # type: ignore[assignment]
        return context

    def _require_sealed_instance(self, instance: Mapping[str, Any] | None) -> None:
        """AWS's source taxonomy: unresolved and busy are retried, a changed identity blocks."""

        if instance is None:
            raise ConnectionSpikeLiveSourceUnresolvedError(
                "Round 5's AlloyDB instance did not resolve")
        if (
            str(instance.get("name") or "") != self.config.competitor_resource_id
            or str(instance.get("ipAddress") or "") != self.config.competitor_host
        ):
            raise ConnectionSpikeLiveConfigurationError(
                "Round 5's AlloyDB instance differs from the sealed one")
        state = str(instance.get("state") or "")
        if state not in SERVING_STATES:
            raise ConnectionSpikeLiveSourceUnavailableError(
                f"Round 5's AlloyDB instance is {state or 'unknown'}, not serving")

    async def _discover_orphaned_addons(  # type: ignore[override]
        self, clients: Any, rds_security_group_id: str, *, include_legacy: bool = True,
        bout_id: str | None = None, allow_reset: bool = True,
    ) -> None:
        """Google's per-bout leftovers are one: the pool left on. Prove the database-only start.

        A fresh warm can reset a pool left on with no bout's cleanup outstanding. A refresh
        only observes, since a claim may have acquired the previous capsule in the meantime.
        With cleanup outstanding, that cleanup owns the reset. A record still applying an
        update reads the config from before the update (FINDINGS 61), so it is retried.
        """

        try:
            await self._pool.prove_database_only_start()
            return
        except PoolBusyError:
            raise ConnectionSpikeLiveTransientError(
                "Round 5's AlloyDB instance is still applying an update") from None
        except PoolSetupError:
            if not allow_reset:
                # Refuse the refresh. If still idle, its READY -> WARMING CAS will
                # give a fresh engine exclusive ownership of the repair.
                raise
            if await self._journal.unresolved_bout_ids():
                # AWS's "bout-owned proxy is still deleting": the cleanup will settle it.
                raise ConnectionSpikeLiveTransientError(
                    "Round 5's AlloyDB managed pool is on, and a bout's cleanup still owns it"
                ) from None
        logger.warning("Round 5's AlloyDB managed pool was not at the database-only start (on, or "
                       "its port still answering) with no bout's cleanup outstanding; resetting it")
        await self._pool.reset_baseline()

    async def _baseline_rds_security_group(self, clients: Any) -> str:  # type: ignore[override]
        self._require_sealed_instance(await asyncio.to_thread(self._pool.read_instance))
        return ""

    def _require_rule_bindings(self, resources: _SetupResources) -> None:
        """No per-bout firewall rules on Google: the runners reach the instance's private address
        inside the installation's network."""

    async def _settle_commands(self, bout_id: str) -> tuple[str, ...]:
        """No setup commands run on the runners during a Google bout. What a bout holds here is the
        arm's Lakebase wake, and every cleanup and failed setup lets it go through this call, once
        the lanes are stopped. Nothing in a rung bout's course lets its hold go earlier (`prepare`).
        """

        self._prepared.pop(bout_id, None)
        self._lakebase_wake.release(bout_id)
        return ()

    # The journaled timed resource ---------------------------------------------------------------

    def _coordinator(  # type: ignore[override]
        self, scope: CreationScope, clients: Any, resources: _SetupResources, *,
        fence: FenceGuard | None = None,
    ) -> tuple[Round5CreationCoordinator, tuple[ResourceSpec, ...]]:
        mutation_fence = fence or self._fence

        async def assert_mutation_authority() -> None:
            await mutation_fence.assert_current(scope)

        metadata = {
            "baseline_sha256": self.config.baseline_sha256,
            "competitor_id": self.config.competitor_id,
            "competitor_target_id": self.config.competitor_target_id,
            "competitor_resource_id": self.config.competitor_resource_id,
            "pooled_port": POOLED_PORT,
            "max_client_conn": ROUND5_MAX_CLIENT_CONN,
        }
        specs = (ResourceSpec(1, TIMED_KIND, resources.names.proxy_name, metadata=metadata),)
        adapters = {
            TIMED_KIND: _SetupResourceAdapter(
                lambda spec: self._switch_on(resources, spec, scope=scope),
                lambda spec, provider_id: self._inspect_pool(spec, provider_id,
                                                             bout_id=scope.bout_id),
                lambda observed: self._reset_pool(
                    observed, bout_id=scope.bout_id, assert_authority=assert_mutation_authority),
            ),
        }
        return (Round5CreationCoordinator(journal=self._journal, fence=mutation_fence,
                                          adapters=adapters), specs)

    def _observed(self, spec: ResourceSpec) -> ResourceObservation:
        # No label to read ownership from: the instance is the installation's own, sealed.
        return ResourceObservation(resource_kind=spec.resource_kind,
                                   provider_id=self.config.competitor_resource_id,
                                   deterministic_name=spec.deterministic_name,
                                   metadata=spec.metadata)

    async def _switch_on(self, resources: _SetupResources, spec: ResourceSpec, *,
                         scope: CreationScope) -> ResourceObservation:
        """The bell's one timed mutation: send the switch, and return at once.

        The bell capability is checked first, with no await, as AWS checks it before
        CreateDBProxy. The patch stamps its own request time, in its worker.
        """

        self._require_bell_capability(scope.bout_id, scope.fencing_token)
        resources.proxy_create_submitted_ns = self._monotonic_ns()
        start = self._pool.begin_pooled_path(executor=self._ensure_createproxy_executor())
        self._switches.by_bout[scope.bout_id] = start
        resources.proxy_endpoint = self.config.competitor_host
        resources.proxy_arn = self.config.competitor_resource_id
        return self._observed(spec)

    async def _inspect_pool(self, spec: ResourceSpec, provider_id: str | None, *,
                            bout_id: str | None = None) -> ResourceObservation | None:
        """The journal's reading of the timed resource: the pool on is the switch present.

        An inspection during an update is no reading (FINDINGS 61): the record keeps the config
        from before the update until its operation ends, so bout 6's journal could read the bell's
        switch absent while it was still going on. A reconciling instance is waited out first. One
        still reconciling after `RESET_OPERATION_BOUND_SECONDS` raises the provider's own error,
        as AWS's and Azure's inspections raise theirs (botocore's, `ArmError`) when the provider
        cannot say; the journal records that as an inspection that failed, never as absence.

        Nor is a record reading off an answer while AlloyDB has not answered the bout's own
        switch. A towel can bring the cleanup here while the bell's PATCH is still queued for its
        worker, on its way, or being sent again (`GcpClient.patch_instance` sends it again behind
        another update), and until AlloyDB accepts it the record reads the pool off with no update
        in flight. Absence then calls no reset (`_reset_pool` is the delete), and the pool could
        come on after the cleanup had recorded it off. So when this process sent the bout's switch
        and its PATCH had not returned before the record was read, a record reading off is read
        again once the PATCH has returned, accepted or refused, for `SWITCH_RETURN_BOUND_SECONDS`
        at most. One still unanswered at that bound raises as an update that does not end does,
        and the bout's cleanup stays owed. A switch already answered, as at the bell's own
        verification and in any cleanup after it, adds no wait and no read.
        """

        if provider_id is not None and provider_id != self.config.competitor_resource_id:
            return None
        start = None if bout_id is None else self._switches.by_bout.get(bout_id)
        unanswered = None if start is None or start.write.done() else start.write
        reading = await self._pool.settled_state(bound_seconds=RESET_OPERATION_BOUND_SECONDS)
        if unanswered is not None and not reading.enabled and not reading.reconciling:
            if not await _switch_answered(unanswered):
                raise GcpError("Round 5's managed pool switch was still on its way to AlloyDB, so "
                               "whether its managed pool is on cannot be read yet")
            reading = await self._pool.settled_state(bound_seconds=RESET_OPERATION_BOUND_SECONDS)
        if reading.reconciling:
            raise GcpError("Round 5's AlloyDB instance was still applying an update, so whether "
                           "its managed pool is on cannot be read yet")
        return self._observed(spec) if reading.enabled else None

    async def _reset_pool(self, observed: ResourceObservation, *, bout_id: str,
                          assert_authority: Callable[[], Any]) -> None:
        """The delete: the pool off, its operation out, then 6432 refusing.

        When this process sent the bout's switch, its PATCH is let return first (accepted or
        refused, for `SWITCH_RETURN_BOUND_SECONDS` at most): a reset must not read the record
        before the switch it undoes has been accepted or refused, or it can find nothing to undo
        while the switch is still on its way. A switch still unanswered at that bound is kept, so
        the journal's inspection after the reset does not take the pool for off while that switch
        can still land (`_inspect_pool`). The journal committed DELETE_INTENT before calling
        this, so the handoff the engine waits on is crossed once the reset starts, as AWS's is
        once DeleteDBProxy is accepted.

        The authority is asserted first, and again every `RESET_AUTHORITY_INTERVAL_SECONDS`
        until this returns: through the wait for the switch, the wait for another reset of the
        instance, and the reset itself (`_authority_kept`). AWS's delete returns in a moment; this
        one takes about 2 min 20 s, longer than the 90 s lease a cleanup after a restart holds and
        renews with each assertion (FINDINGS 88). In a normal bout's cleanup each is one read.
        """

        await assert_authority()
        async with _authority_kept(assert_authority, interval=RESET_AUTHORITY_INTERVAL_SECONDS,
                                   name=f"round5-reset-authority-{bout_id}"):
            start = self._switches.by_bout.get(bout_id)
            if start is not None and await _switch_answered(start.write):
                self._switches.by_bout.pop(bout_id, None)
            self._proxy_delete_accepted.setdefault(bout_id, asyncio.Event()).set()
            async with _RESETS.setdefault(self.config.competitor_resource_id, asyncio.Lock()):
                await self._pool.reset_baseline()

    # The timed setup ---------------------------------------------------------------------------

    async def _setup_competitor(  # type: ignore[override]
        self,
        bout_id: str,
        scope: CreationScope,
        clients: Any,
        coordinator: Round5CreationCoordinator,
        specs: tuple[ResourceSpec, ...],
        resources: _SetupResources,
        gate: asyncio.Event,
        t0_box: list[int],
        on_progress: SetupProgressCallback | None,
        on_lane_ready: SetupLaneReadyCallback | None = None,
        on_lane_stage: SetupLaneStageCallback | None = None,
        launch_barrier: asyncio.Barrier | None = None,
        proxy_intent: JournalEvent | None = None,
    ) -> ConnectionSpikeSetupLaneStop:
        await gate.wait()
        launched_ns = self._monotonic_ns()
        # Both lanes stamp their launch before either runs downstream work (see AWS's
        # `_setup_lakebase`). Nothing is awaited between here and the switch request.
        if launch_barrier is not None:
            await launch_barrier.wait()

        async def report(phase: str, status: str = "running") -> None:
            await self._report(on_progress, "competitor", phase, status, t0_ns=t0_box[0])

        (spec,) = specs
        if proxy_intent is None:
            raise ConnectionSpikeLiveOperationError(
                "Round 5's managed pool switch intent was not pre-staged before the bell")
        await coordinator.complete_prestaged(scope, spec, intent=proxy_intent)
        start = self._switches.by_bout.get(bout_id)
        if start is None:
            raise ConnectionSpikeLiveOperationError("Round 5's managed pool switch was not sent")
        await report("switching_on_pool")
        # The endpoint is the instance's own, known before the switch lands: the resident
        # prepares its workers while the pool comes up, its release held behind the gate. The
        # two run side by side; the competitor's clock must not carry the runner's transport.
        staging = None if on_lane_stage is None else asyncio.create_task(on_lane_stage(
            ConnectionSpikeSetupLaneStop(
                lane_id="competitor", launched_ns=launched_ns, stopped_ns=self._monotonic_ns(),
                credential_sha256=self.config.competitor_credential_sha256,
                endpoint_host=resources.proxy_endpoint, secret_arn=resources.secret_arn)))
        await report("waiting_for_pooled_port")
        try:
            await self._pool.finish_pooled_path(start)
            resources.proxy_create_requested_ns = (
                start.requested_ns[0] if start.requested_ns else None)
            await self._verify_journaled_resources(scope, coordinator, specs)
        except BaseException as exc:
            if staging is not None:
                staging.cancel()
                await asyncio.gather(staging, return_exceptions=True)
            if isinstance(exc, PoolSetupError):
                raise ConnectionSpikeLiveOperationError(str(exc)) from exc
            raise
        # The setup clock stops at the gate; the release still waits for the resident's PREPARED.
        stopped_ns = self._monotonic_ns()
        if staging is not None:
            await staging
        stop = ConnectionSpikeSetupLaneStop(
            lane_id="competitor", launched_ns=launched_ns, stopped_ns=stopped_ns,
            credential_sha256=self.config.competitor_credential_sha256,
            endpoint_host=resources.proxy_endpoint, secret_arn=resources.secret_arn,
            create_db_proxy_requested_ns=resources.proxy_create_requested_ns)
        # Ready the instant 6432 commits, so its 10,000 start then.
        if on_lane_ready is not None:
            await on_lane_ready(stop)
        await self._report(on_progress, "competitor", "setup_stop", "verified",
                           setup_elapsed_ms=(stopped_ns - t0_box[0]) / 1_000_000)
        return stop

    def _setup_observation(self, stop: ConnectionSpikeSetupLaneStop) -> SetupLaneObservation:
        observation = super()._setup_observation(stop)
        if stop.lane_id != "competitor":
            return observation
        facts = (
            PublicSetupEvidence("connection_pool_enabled", True),
            PublicSetupEvidence("max_client_conn", int(ROUND5_MAX_CLIENT_CONN)),
            PublicSetupEvidence("pooled_port", POOLED_PORT),
            PublicSetupEvidence("pooled_transaction_committed", True),
        )
        # The stamp AWS takes at CreateDBProxy is the switch's here, and is required the same way.
        return replace(observation, stop_gate_evidence=replace(
            observation.stop_gate_evidence, gate_id=GATE_ID, expected=facts, observed=facts))

    def _cancelled_setup_identifier(self, bout_id: str, specs: Sequence[ResourceSpec],
                                    resources: _SetupResources) -> str:
        return (f"Round 5 bout {bout_id} setup [managed pool on AlloyDB instance "
                f"{self.config.competitor_target_id}, possibly switched on]")

    # Absence ----------------------------------------------------------------------------------

    def proxy_name_for_bout(self, bout_id: str) -> str:
        """What a leak would be: the instance whose pool may still be on."""

        return f"{self.config.competitor_target_id} (managed connection pool)"

    async def prove_bout_absent(self, bout_id: str) -> None:
        """Prove a journal-free inherited claim left nothing on: no journal debt, the pool off.
        An arm that never rang is settled here, so its Lakebase wake is let go first.

        An instance still applying an update is no answer (FINDINGS 61): it is waited out, for
        `ABSENCE_UPDATE_BOUND_SECONDS` at most, and the start proved once more. A second refusal
        fails the proof, naming an update still in flight apart from a pool left on."""

        self._validate(bout_id)
        await self._settle_commands(bout_id)
        try:
            unresolved = await self._journal.unresolved_bout_ids()
        except Exception as exc:
            raise ConnectionSpikeCleanupError(
                "Round 5 absence proof could not read cleanup ownership",
                stage="journal_ownership", reason_code="journal_ownership_unavailable",
            ) from exc
        if bout_id in unresolved:
            raise ConnectionSpikeCleanupError(
                "Round 5 inherited claim still has journal debt",
                stage="journal_ownership", reason_code="current_bout_journal_debt")
        try:
            try:
                await self._pool.prove_database_only_start()
            except PoolBusyError:
                await self._pool.settled_state(bound_seconds=ABSENCE_UPDATE_BOUND_SECONDS)
                await self._pool.prove_database_only_start()
        except PoolBusyError as exc:
            raise ConnectionSpikeCleanupError(
                "Round 5's AlloyDB instance is still applying an update",
                stage="scoped_orphan_discovery", reason_code="instance_update_in_flight") from exc
        except PoolSetupError as exc:
            raise ConnectionSpikeCleanupError(
                "Round 5's AlloyDB managed pool is still on", stage="scoped_orphan_discovery",
                reason_code="managed_pool_left_on") from exc

    @staticmethod
    def _validate(bout_id: str) -> None:
        from .connection_spike_live import LiveConnectionSpikeAdapter

        LiveConnectionSpikeAdapter._validate_run_id(bout_id)


__all__ = [
    "ABSENCE_UPDATE_BOUND_SECONDS",
    "CLIENT_LIFETIME_SECONDS",
    "COMPETITOR_ID",
    "GATE_BOUND_SECONDS",
    "GATE_ID",
    "POOLED_PORT",
    "RECORD_SETTLE_SECONDS",
    "RESET_AUTHORITY_INTERVAL_SECONDS",
    "RESET_OPERATION_BOUND_SECONDS",
    "ROUND5_MAX_CLIENT_CONN",
    "ROUND5_POOL_MODE",
    "SETUP_PHASES",
    "SWITCH_RETURN_BOUND_SECONDS",
    "TIMED_KIND",
    "WAKE_ACTIVE_BOUND_SECONDS",
    "WAKE_APPLICATION_NAME",
    "WAKE_CONNECT_BOUND_SECONDS",
    "WAKE_HOLD_CAP_SECONDS",
    "WAKE_KEEPALIVE_SECONDS",
    "AlloyDbPool",
    "BaselineProof",
    "GcpConnectionSpikeSetupOrchestrator",
    "GcpRound5SetupConfig",
    "GcpSetupClients",
    "GcpWarmSetupContext",
    "LakebaseWake",
    "LakebaseWakeError",
    "PoolBusyError",
    "PoolGateSpec",
    "PoolReading",
    "PoolSetupError",
    "PooledPathStart",
    "PooledPathTimings",
    "check_watcher",
    "gather_warm",
    "pool_state",
    "run_probe",
    "wake_failure",
]
