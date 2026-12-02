"""Deterministic revocation/recovery tests for the Round 5 resident runner.

The resident recovery state machine must be *revocation-aware*: it must never
trust a persisted stage, mutate/spawn workers, and only then discover via a
rejected insert that a newer warm attempt superseded it and crash-loop. Every
local transition (startup stage/active recovery, incoming PRELOAD/STAGE, worker
spawn/stop, heartbeat, file replacement) is gated on an exact, lane-bound
disposition -- current / superseded / terminal / unknown -- computed against the
same authoritative slot/outbox/event relations the write-side RLS gate consults.
Cancelled RELEASE is a separate disposition: it is ACKed without opening the
gate or destructively discarding the active job, so the following FIFO CANCEL
can settle normally.

These tests drive the real ``_resident_agent`` loop against an in-memory control
plane that emulates the disposition classifier and the RLS ``WITH CHECK`` insert
gate, plus focused tests of the extracted primitives and the SECURITY DEFINER
disposition function's structure.

Scenario map (from the review):
1. restart on stale A while B is current -> no A insert/spawn, A removed, B ready
2. A still current on recovery -> resume works
3. delayed PRELOAD A after B -> A ACKed without touching B
4. token rotates between precheck and readiness insert -> superseded, no crash
5. stale heartbeat only clears matching A and the process stays alive
6. terminal-before-unlink crash -> no duplicate terminal event
7. unknown/tampered -> no state mutation, quarantined and ACKed
8. disposition/RLS identity is exact (event_id, lane, gen, token, job, binding)
9. both lane residents must be current for READY
"""

from __future__ import annotations

import asyncio
import inspect
import json
import re
import threading
from decimal import Decimal
from pathlib import Path

import pytest

from runner import connection_spike_runner as runner
from server import lifecycle, round5_control
from server.connection_spike_live import LiveConnectionSpikeEngine
from server.round5_control import (
    Round5ControlBinding,
    Round5ControlEvent,
    Round5ControlKind,
    _verified_runner_event,
)

BOOT_ID = runner.fanin._runner_boot_id()
HARNESS = runner.LOADED_RUNNER_HARNESS_SHA256
INSTALLATION = "install-one"
GENERATION = 9
#: What `_execute_sharded_fanin` hands `on_resident_prepared` (`_bout_prepare_evidence`).
PREPARE_EVIDENCE = {
    "observer_preflight_ms": 14_500.0,
    "endpoint_resolution_ms": 301_250.0,
    "endpoint_resolution_attempts": 151,
    "stage_to_ready_ms": 316_000.0,
}


class _StopLoop(Exception):
    """Sentinel used to break the resident's otherwise-infinite receive loop."""


def _canonical_request() -> dict[str, object]:
    request: dict[str, object] = {"protocol": runner.fanin.PROTOCOL, "action": "run_lane_v3"}
    request["prepared_request_digest"] = runner.hashlib.sha256(
        json.dumps(request, sort_keys=True, separators=(",", ":")).encode()
    ).hexdigest()
    return request


def _binding(
    *,
    lane_id: str,
    token: str,
    job_id: str,
    process_boot_id: str,
    request_sha256: str,
) -> Round5ControlBinding:
    return Round5ControlBinding(
        installation_id=INSTALLATION,
        lane_id=lane_id,
        generation=GENERATION,
        warm_attempt_token=token,
        claim_id=None,
        bout_id=None,
        bell_id=None,
        fence=0,
        job_id=job_id,
        runner_boot_id=BOOT_ID,
        runner_process_boot_id=process_boot_id,
        runner_harness_sha256=HARNESS,
        request_sha256=request_sha256,
    )


def _preload_event(*, lane_id: str, token: str, job_id: str) -> tuple[Round5ControlEvent, dict]:
    request = _canonical_request()
    request_sha256 = request["prepared_request_digest"]
    binding = _binding(
        lane_id=lane_id,
        token=token,
        job_id=job_id,
        process_boot_id="unattested",
        request_sha256=str(request_sha256),
    )
    event = Round5ControlEvent.create(
        binding=binding,
        sequence=1,
        kind=Round5ControlKind.PRELOAD,
        payload={"request": request},
    )
    return event, request


class _FakeControlPlane:
    """Emulates the disposition classifier and the RLS-gated event insert."""

    def __init__(self) -> None:
        # (installation, generation) -> current warm_attempt_token
        self.current_token: dict[tuple[str, int], str] = {}
        # dispatched control events: keyed identity -> stripped binding
        self.outbox: dict[tuple, dict] = {}
        self.outbox_kinds: dict[tuple, Round5ControlKind] = {}
        self.cancelled_jobs: set[tuple[str, str, int, str, str]] = set()
        self.events: list[dict] = []

    def dispatch(self, event: Round5ControlEvent) -> None:
        b = event.binding
        stripped = {k: v for k, v in b.wire_value().items() if k != "runner_process_boot_id"}
        key = (
            b.installation_id,
            b.lane_id,
            b.generation,
            b.warm_attempt_token,
            b.job_id,
            event.event_id,
        )
        self.outbox[key] = stripped
        self.outbox_kinds[key] = event.kind
        if event.kind == Round5ControlKind.CANCEL:
            self.cancelled_jobs.add(key[:5])

    def make_current(self, token: str) -> None:
        self.current_token[(INSTALLATION, GENERATION)] = token

    # -- emulated SQL surface ------------------------------------------------
    def disposition(self, installation, lane, gen, token, job, event_id, binding_json) -> str:
        binding = json.loads(binding_json)
        stripped = {k: v for k, v in binding.items() if k != "runner_process_boot_id"}
        key = (installation, lane, gen, token, job, event_id)
        outbox = self.outbox.get(key)
        if outbox is None or outbox != stripped:
            return "unknown"
        if (
            self.outbox_kinds[key] == Round5ControlKind.RELEASE
            and key[:5] in self.cancelled_jobs
        ):
            return "cancelled"
        if any(
            ev["installation"] == installation
            and ev["lane"] == lane
            and ev["generation"] == gen
            and ev["token"] == token
            and ev["job"] == job
            and ev["kind"] in {"settled", "quarantined"}
            for ev in self.events
        ):
            return "terminal"
        if self.current_token.get((installation, gen)) == token:
            return "current"
        return "superseded"

    def rls_authorized(self, installation, lane, gen, token, job, binding) -> bool:
        if self.current_token.get((installation, gen)) != token:
            return False
        stripped = {k: v for k, v in binding.items() if k != "runner_process_boot_id"}
        return any(
            k[:5] == (installation, lane, gen, token, job) and v == stripped
            for k, v in self.outbox.items()
        )

    def max_sequence(self, installation, lane, gen, token, job) -> int:
        return max(
            (
                ev["sequence"]
                for ev in self.events
                if (ev["installation"], ev["lane"], ev["generation"], ev["token"], ev["job"])
                == (installation, lane, gen, token, job)
            ),
            default=0,
        )

    def event_at(self, installation, lane, gen, token, job, sequence) -> dict | None:
        """The event already holding this job's sequence: the table's unique key."""
        return next(
            (
                ev
                for ev in self.events
                if (
                    ev["installation"],
                    ev["lane"],
                    ev["generation"],
                    ev["token"],
                    ev["job"],
                    ev["sequence"],
                )
                == (installation, lane, gen, token, job, sequence)
            ),
            None,
        )


class _FakeCursor:
    def __init__(self, plane: _FakeControlPlane) -> None:
        self._plane = plane
        self._result: list[tuple] = []

    def execute(self, statement: str, params=None) -> None:
        params = params or ()
        if "round5_runner_event_disposition_v1" in statement:
            disp = self._plane.disposition(*params)
            self._result = [(disp,)]
        elif "COALESCE(MAX(sequence)" in statement:
            installation, lane, gen, token, job = params
            self._result = [(self._plane.max_sequence(installation, lane, gen, token, job),)]
        elif statement.strip().startswith(
            "INSERT INTO anti_demo_coordination.round5_runner_event_v3"
        ):
            (
                event_id,
                installation,
                lane,
                gen,
                token,
                job,
                sequence,
                kind,
                binding_json,
                payload_json,
                occurred_at,
            ) = params
            binding = json.loads(binding_json)
            if not self._plane.rls_authorized(installation, lane, gen, token, job, binding):
                raise runner.psycopg.errors.InsufficientPrivilege(
                    "new row violates row-level security policy"
                )
            if self._plane.event_at(installation, lane, gen, token, job, sequence) is not None:
                # ON CONFLICT (... job_id, sequence) DO NOTHING: RETURNING yields no row.
                self._result = []
                return
            self._plane.events.append(
                {
                    "event_id": event_id,
                    "installation": installation,
                    "lane": lane,
                    "generation": gen,
                    "token": token,
                    "job": job,
                    "sequence": sequence,
                    "kind": kind,
                    "binding": binding,
                    "payload": json.loads(payload_json),
                    "occurred_at": occurred_at,
                }
            )
            self._result = [(event_id,)]
        elif "SELECT event_id, binding, payload, kind, occurred_at" in statement:
            existing = self._plane.event_at(*params)
            self._result = (
                []
                if existing is None
                else [
                    (
                        existing["event_id"],
                        existing["binding"],
                        existing["payload"],
                        existing["kind"],
                        existing["occurred_at"],
                    )
                ]
            )
        else:  # pragma: no cover - defensive
            self._result = []

    def fetchone(self):
        return self._result[0] if self._result else None

    def __enter__(self):
        return self

    def __exit__(self, *exc):
        return False


class _FakeConnection:
    def __init__(self, plane: _FakeControlPlane) -> None:
        self._plane = plane

    def cursor(self):
        return _FakeCursor(self._plane)

    def __enter__(self):
        return self

    def __exit__(self, *exc):
        return False


class _FakePool:
    worker_ready_indexes = (0, 1, 2, 3)

    def __init__(self) -> None:
        self.processes: list = []

        class _Event:
            def set(self_inner) -> None:
                return None

        self.cancel_event = _Event()

    @classmethod
    def start(cls) -> _FakePool:
        return cls()


class _FakeSqs:
    def __init__(self, batches: list[list[dict]], hooks: list | None = None) -> None:
        self._batches = list(batches)
        self._hooks = list(hooks) if hooks is not None else [None] * len(batches)
        self.deleted: list[str] = []

    def receive_message(self, **_kwargs) -> dict:
        if self._batches:
            hook = self._hooks.pop(0) if self._hooks else None
            if hook is not None:
                hook()
            return {"Messages": self._batches.pop(0)}
        raise _StopLoop

    def delete_message(self, *, QueueUrl, ReceiptHandle) -> None:  # noqa: N803
        del QueueUrl
        self.deleted.append(ReceiptHandle)


class _ResourceNotFound(Exception):
    pass


class _FakeSecrets:
    class exceptions:  # noqa: N801
        ResourceNotFoundException = _ResourceNotFound

    def get_secret_value(self, *, SecretId):  # noqa: N803
        del SecretId
        return {"SecretString": "postgresql://resident@coord/anti_demo"}


def _install_fakes(monkeypatch, tmp_path: Path, plane: _FakeControlPlane, sqs: _FakeSqs) -> None:
    monkeypatch.setattr(runner, "JOB_ROOT", tmp_path / "jobs")
    monkeypatch.setattr(runner, "RESIDENT_ATTESTATION_DIR", tmp_path / "run")
    monkeypatch.setattr(runner, "RESIDENT_LOCK_PATH", tmp_path / "resident.lock")
    (tmp_path / "run").mkdir(parents=True, exist_ok=True)
    monkeypatch.setattr(runner, "ResidentShardPool", _FakePool)
    monkeypatch.setattr(runner.secrets, "token_hex", lambda _size: "0" * 32)

    def fake_boto_client(name: str):
        if name == "sqs":
            return sqs
        if name == "secretsmanager":
            return _FakeSecrets()
        raise AssertionError(f"unexpected client {name}")

    monkeypatch.setattr(runner.boto3, "client", fake_boto_client)
    monkeypatch.setattr(
        runner.psycopg,
        "connect",
        lambda *a, **k: _FakeConnection(plane),
    )
    monkeypatch.setattr(runner.fanin, "_ephemeral_port_usage", lambda: (100_000, 0, 100_000))

    # A monotonic clock that leaps 5s per read so the >=2s heartbeat interval
    # fires on every loop iteration in these fast tests.
    ticks = {"value": 0.0}

    def clock() -> float:
        ticks["value"] += 5.0
        return ticks["value"]

    monkeypatch.setattr(runner.time, "monotonic", clock)


async def _drive(monkeypatch, tmp_path, plane, batches, hooks=None):
    sqs = _FakeSqs(batches, hooks=hooks)
    _install_fakes(monkeypatch, tmp_path, plane, sqs)
    try:
        await runner._resident_agent(
            lane_id="lakebase",
            generation=GENERATION,
            queue_url="q",
            control_secret_arn="arn",
        )
    except _StopLoop:
        pass
    return sqs


def _agent_ready_tokens(plane: _FakeControlPlane) -> list[str]:
    return [ev["token"] for ev in plane.events if ev["kind"] == "agent_ready"]


def _write_stage_file(tmp_path: Path, event: Round5ControlEvent, request: dict) -> Path:
    jobs = tmp_path / "jobs"
    jobs.mkdir(parents=True, exist_ok=True)
    path = jobs / "resident-lakebase-stage.json"
    path.write_text(
        json.dumps({"event": event.wire_value(), "request": request}),
        encoding="utf-8",
    )
    return path


# --------------------------------------------------------------------------- #
# Scenario 1: restart on a stale stage A while B is current.
# --------------------------------------------------------------------------- #
async def test_startup_discards_superseded_stage_and_does_not_emit_or_crash(
    monkeypatch, tmp_path
) -> None:
    plane = _FakeControlPlane()
    event_a, request_a = _preload_event(lane_id="lakebase", token="attempt-A", job_id="a" * 64)
    plane.dispatch(event_a)
    # Attempt B is what the durable warm slot now names; A's token is revoked.
    plane.make_current("attempt-B")
    stage_path = _write_stage_file(tmp_path, event_a, request_a)

    await _drive(monkeypatch, tmp_path, plane, batches=[])

    # No agent_ready was emitted for the stale attempt, and the stale stage was
    # discarded rather than replayed (which is what previously crash-looped).
    assert _agent_ready_tokens(plane) == []
    assert not stage_path.exists()


# --------------------------------------------------------------------------- #
# Scenario 2: a still-current stage recovers and reaches agent_ready.
# --------------------------------------------------------------------------- #
async def test_startup_current_stage_resumes_to_agent_ready(monkeypatch, tmp_path) -> None:
    plane = _FakeControlPlane()
    event_a, request_a = _preload_event(lane_id="lakebase", token="attempt-A", job_id="a" * 64)
    plane.dispatch(event_a)
    plane.make_current("attempt-A")
    _write_stage_file(tmp_path, event_a, request_a)

    await _drive(monkeypatch, tmp_path, plane, batches=[])

    assert _agent_ready_tokens(plane) == ["attempt-A"]


# --------------------------------------------------------------------------- #
# Scenario 3: a delayed PRELOAD A arrives after B is current and staged.
# --------------------------------------------------------------------------- #
async def test_delayed_preload_after_supersession_is_acked_without_touching_current(
    monkeypatch, tmp_path
) -> None:
    plane = _FakeControlPlane()
    event_b, _ = _preload_event(lane_id="lakebase", token="attempt-B", job_id="b" * 64)
    event_a, _ = _preload_event(lane_id="lakebase", token="attempt-A", job_id="a" * 64)
    plane.dispatch(event_b)
    plane.dispatch(event_a)
    plane.make_current("attempt-B")

    sqs = await _drive(
        monkeypatch,
        tmp_path,
        plane,
        batches=[
            [{"Body": event_b.encoded_body(), "ReceiptHandle": "rb"}],
            [{"Body": event_a.encoded_body(), "ReceiptHandle": "ra"}],
        ],
    )

    # B reached readiness; the delayed, superseded A was ACKed/deleted and never
    # produced its own agent_ready or displaced B's stage.
    assert "attempt-B" in _agent_ready_tokens(plane)
    assert "attempt-A" not in _agent_ready_tokens(plane)
    assert "ra" in sqs.deleted
    stage = (tmp_path / "jobs" / "resident-lakebase-stage.json").read_text()
    assert "attempt-B" in stage


# --------------------------------------------------------------------------- #
# Cancellation fence: RELEASE was already being sent when CANCEL committed.
# --------------------------------------------------------------------------- #
async def test_cancelled_inflight_release_never_opens_gate_and_fifo_cancel_settles(
    monkeypatch,
    tmp_path,
) -> None:
    plane = _FakeControlPlane()
    job_id = "a" * 64
    preload, request = _preload_event(
        lane_id="lakebase",
        token="attempt-A",
        job_id=job_id,
    )
    claimed = Round5ControlBinding(
        **{
            **preload.binding.wire_value(),
            "claim_id": "claim-one",
            "bout_id": "bout-one",
            "bell_id": "bell-one",
            "fence": 1,
            "runner_process_boot_id": "process-" + "0" * 32,
        }
    )
    stage = Round5ControlEvent.create(
        binding=claimed,
        sequence=1,
        kind=Round5ControlKind.STAGE,
        payload={"request": request},
    )
    release = Round5ControlEvent.create(
        binding=claimed,
        sequence=2,
        kind=Round5ControlKind.RELEASE,
    )
    cancel = Round5ControlEvent.create(
        binding=claimed,
        sequence=3,
        kind=Round5ControlKind.CANCEL,
    )
    for event in (preload, stage, release, cancel):
        plane.dispatch(event)
    plane.make_current("attempt-A")

    launched: list[bool] = []

    async def execute(
        _request,
        _targets,
        cancelled,
        *,
        resident_pool=None,
        resident_release_gate=None,
        on_resident_prepared=None,
    ):
        del resident_pool
        assert resident_release_gate is not None
        assert on_resident_prepared is not None
        await on_resident_prepared(PREPARE_EVIDENCE)
        cancel_wait = asyncio.create_task(cancelled.wait())
        release_wait = asyncio.create_task(resident_release_gate.wait())
        done, pending = await asyncio.wait(
            {cancel_wait, release_wait},
            return_when=asyncio.FIRST_COMPLETED,
        )
        launched.append(release_wait in done)
        for task in pending:
            task.cancel()
        await asyncio.gather(*pending, return_exceptions=True)
        raise runner.RunnerContractError("resident_cancelled")

    monkeypatch.setattr(runner, "_execute_fanin_request", execute)
    monkeypatch.setattr(
        runner,
        "_decode_fanin_request",
        lambda _encoded: (job_id, (), "", request),
    )
    sqs = await _drive(
        monkeypatch,
        tmp_path,
        plane,
        batches=[
            [{"Body": preload.encoded_body(), "ReceiptHandle": "preload"}],
            [{"Body": stage.encoded_body(), "ReceiptHandle": "stage"}],
            [{"Body": release.encoded_body(), "ReceiptHandle": "release"}],
            [{"Body": cancel.encoded_body(), "ReceiptHandle": "cancel"}],
            [],
            [],
        ],
    )

    assert launched == [False], (
        [(event["kind"], event["payload"]) for event in plane.events],
        sqs.deleted,
    )
    assert {"release", "cancel"}.issubset(sqs.deleted)
    assert not any(event["kind"] == "quarantined" for event in plane.events)
    assert any(event["kind"] == "settled" for event in plane.events)


# --------------------------------------------------------------------------- #
# A heartbeat that lands during a new job's first sequence read.
# --------------------------------------------------------------------------- #
async def test_heartbeat_during_a_new_jobs_first_publish_takes_the_next_sequence(
    monkeypatch,
    tmp_path,
) -> None:
    """rc9, 2026-10-01: a stage's 'prepared' and the heartbeat each read MAX(sequence)
    = 0 for the new job, both took sequence 1, and the second insert failed the arm as
    resident_runner_event_conflict."""

    plane = _FakeControlPlane()
    preload, request = _preload_event(lane_id="lakebase", token="attempt-A", job_id="a" * 64)
    stage_job = "b" * 64
    claimed = Round5ControlBinding(
        **{
            **preload.binding.wire_value(),
            "job_id": stage_job,
            "claim_id": "claim-one",
            "bout_id": "bout-one",
            "bell_id": "bell-one",
            "fence": 1,
            "runner_process_boot_id": "process-" + "0" * 32,
        }
    )
    stage = Round5ControlEvent.create(
        binding=claimed,
        sequence=1,
        kind=Round5ControlKind.STAGE,
        payload={"request": request},
    )
    for event in (preload, stage):
        plane.dispatch(event)
    plane.make_current("attempt-A")

    # Hold each of the stage job's MAX(sequence) reads until a second one arrives, or
    # half a second passes: the window the heartbeat and 'prepared' both landed in.
    max_sequence = plane.max_sequence
    readers = threading.Condition()
    arrived = {"reads": 0}

    def overlapping_first_read(installation, lane, gen, token, job) -> int:
        if job == stage_job:
            with readers:
                arrived["reads"] += 1
                readers.notify_all()
                readers.wait_for(lambda: arrived["reads"] >= 2, timeout=0.5)
        return max_sequence(installation, lane, gen, token, job)

    monkeypatch.setattr(plane, "max_sequence", overlapping_first_read)

    async def execute(
        _request,
        _targets,
        cancelled,
        *,
        resident_pool=None,
        resident_release_gate=None,
        on_resident_prepared=None,
    ):
        del _request, _targets, cancelled, resident_pool, resident_release_gate
        assert on_resident_prepared is not None
        await on_resident_prepared(PREPARE_EVIDENCE)
        raise runner.RunnerContractError("resident_cancelled")

    monkeypatch.setattr(runner, "_execute_fanin_request", execute)
    monkeypatch.setattr(
        runner,
        "_decode_fanin_request",
        lambda _encoded: (stage_job, (), "", request),
    )
    await _drive(
        monkeypatch,
        tmp_path,
        plane,
        batches=[
            [{"Body": preload.encoded_body(), "ReceiptHandle": "preload"}],
            [{"Body": stage.encoded_body(), "ReceiptHandle": "stage"}],
            *([[]] * 6),
        ],
    )

    stage_events = [event for event in plane.events if event["job"] == stage_job]
    kinds = [event["kind"] for event in stage_events]
    assert "prepared" in kinds and "heartbeat" in kinds, kinds
    assert not any(
        event["payload"].get("code") == "resident_runner_event_conflict" for event in stage_events
    ), [(event["sequence"], event["kind"], event["payload"]) for event in stage_events]
    # One number per event, committed in order, so a reader paging by sequence sees all.
    sequences = [event["sequence"] for event in stage_events]
    assert sequences == list(range(1, len(sequences) + 1)), sequences


def _stage_one_job(plane: _FakeControlPlane, stage_job: str) -> tuple[list[list[dict]], dict]:
    """A PRELOAD and a STAGE for `stage_job`, dispatched and current; the receive batches that
    deliver them, then enough empty receives for the job to finish."""

    preload, request = _preload_event(lane_id="lakebase", token="attempt-A", job_id="a" * 64)
    claimed = Round5ControlBinding(
        **{
            **preload.binding.wire_value(),
            "job_id": stage_job,
            "claim_id": "claim-one",
            "bout_id": "bout-one",
            "bell_id": "bell-one",
            "fence": 1,
            "runner_process_boot_id": "process-" + "0" * 32,
        }
    )
    stage = Round5ControlEvent.create(
        binding=claimed,
        sequence=1,
        kind=Round5ControlKind.STAGE,
        payload={"request": request},
    )
    for event in (preload, stage):
        plane.dispatch(event)
    plane.make_current("attempt-A")
    batches = [
        [{"Body": preload.encoded_body(), "ReceiptHandle": "preload"}],
        [{"Body": stage.encoded_body(), "ReceiptHandle": "stage"}],
        *([[]] * 20),
    ]
    return batches, request


async def test_prepared_says_what_preparation_took(monkeypatch, tmp_path) -> None:
    """Beside the three fields the server checks, so that a slow step is on the record. On
    2026-12-01 nothing recorded whether the observer or the hostname lookup had been slow."""

    plane = _FakeControlPlane()
    stage_job = "b" * 64
    batches, request = _stage_one_job(plane, stage_job)

    async def execute(_request, _targets, cancelled, *, on_resident_prepared=None, **unused):
        del _request, _targets, cancelled, unused
        assert on_resident_prepared is not None
        await on_resident_prepared(PREPARE_EVIDENCE)
        raise runner.RunnerContractError("resident_cancelled")

    monkeypatch.setattr(runner, "_execute_fanin_request", execute)
    monkeypatch.setattr(
        runner, "_decode_fanin_request", lambda _encoded: (stage_job, (), "", request)
    )
    await _drive(monkeypatch, tmp_path, plane, batches=batches)

    prepared = [
        event["payload"]
        for event in plane.events
        if event["job"] == stage_job and event["kind"] == "prepared"
    ]
    assert prepared == [
        {
            "state": "prepared",
            "worker_ready_count": runner.fanin.WORKER_COUNT,
            "request_sha256": request["prepared_request_digest"],
            "prepare": PREPARE_EVIDENCE,
        }
    ]


@pytest.mark.parametrize(
    ("raised", "code"),
    [
        ("competitor_host_resolution_failed", "competitor_host_resolution_failed"),
        ("fan-in stopped: 7 clients refused", "resident_runner_failed"),
    ],
    ids=["runner_code", "unsafe_text"],
)
async def test_a_failed_job_is_said_in_the_runners_own_log(
    monkeypatch,
    tmp_path,
    capsys,
    raised: str,
    code: str,
) -> None:
    """On 2026-12-01 the runner wrote nothing between the STAGE and its failure; the code was
    only in the FAILED event. It now prints the same sanitized code the event carries."""

    plane = _FakeControlPlane()
    stage_job = "b" * 64
    batches, request = _stage_one_job(plane, stage_job)

    async def execute(*unused, **unused_keywords):
        del unused, unused_keywords
        raise runner.RunnerContractError(raised)

    monkeypatch.setattr(runner, "_execute_fanin_request", execute)
    monkeypatch.setattr(
        runner, "_decode_fanin_request", lambda _encoded: (stage_job, (), "", request)
    )
    await _drive(monkeypatch, tmp_path, plane, batches=batches)

    failed = [
        event["payload"]
        for event in plane.events
        if event["job"] == stage_job and event["kind"] == "failed"
    ]
    assert failed == [{"code": code}]
    assert f"RESIDENT_JOB_FAILED:{code}" in capsys.readouterr().out.splitlines()


# --------------------------------------------------------------------------- #
# Advisory evidence cannot change an event's identity. The server recomputes every runner
# event's identity from the row the database hands back (`_verified_runner_event`), and a
# row whose identity changed cannot be read at all. PREPARED carries floats, and a jsonb
# column hands a float back through PostgreSQL's numeric.
# --------------------------------------------------------------------------- #
def _read_back_from_jsonb(document: str) -> object:
    """What psycopg hands back for `document` once it is stored in a jsonb column.

    A mirror of the database, not the database: PostgreSQL keeps each JSON number as numeric
    and prints it in plain decimal notation, with no exponent and no negative zero, and psycopg
    parses that text again, so `1e+22` comes back as an integer. NaN and Infinity are not JSON,
    and the column refuses them. A plain `json.loads(json.dumps(...))` keeps `1e+22` a float,
    so it could not show what the database does.
    """

    def refuse(constant: str) -> object:
        raise ValueError(f"a jsonb column refuses {constant}")

    def through_numeric(value: object) -> object:
        if isinstance(value, Decimal):
            return json.loads(format(value.copy_abs() if value.is_zero() else value, "f"))
        if isinstance(value, dict):
            return {key: through_numeric(item) for key, item in value.items()}
        if isinstance(value, list):
            return [through_numeric(item) for item in value]
        return value

    return through_numeric(
        json.loads(document, parse_float=Decimal, parse_int=Decimal, parse_constant=refuse)
    )


#: What a bug could put in a worker's report, or in the parent's own measure.
HOSTILE_MEASURES = {
    "1e22": 1e22,
    "1e300": 1e300,
    "nan": float("nan"),
    "inf": float("inf"),
    "negative": -1,
    "true": True,
    "text": "14500",
    "1e16": 1e16,
    "1e-05": 1e-05,
    "negative_zero": -0.0,
    "huge_int": 10**400,
}


def _reports(observer_ms: object, lookup_ms: object, attempts: object) -> list[dict]:
    return [
        {
            "observer_preflight_ms": observer_ms,
            "endpoint_resolution_ms": lookup_ms,
            "endpoint_resolution_attempts": attempts,
        }
    ] * runner.fanin.WORKER_COUNT


PREPARED_EVIDENCE_CASES = [
    pytest.param(_reports(0.0, 0.0, 0), 0.0, id="all_zeros"),
    pytest.param(_reports(0.001, 0.001, 0), 0.001, id="a_thousandth"),
    pytest.param(_reports(14_500.123, 301_250.5, 151), 316_000.0, id="typical"),
    pytest.param(_reports(1_559_999.999, 1_559_999.999, 780), 1_559_999.999, id="at_the_barrier"),
    *(
        pytest.param(_reports(value, value, value), value, id=f"hostile_{label}")
        for label, value in HOSTILE_MEASURES.items()
    ),
]


@pytest.mark.parametrize(("reports", "stage_to_ready_ms"), PREPARED_EVIDENCE_CASES)
async def test_prepared_evidence_survives_the_round_trip_the_server_verifies(
    monkeypatch,
    tmp_path,
    reports: list[dict],
    stage_to_ready_ms: object,
) -> None:
    """Whatever a bug puts in the reports, the server can still read the PREPARED.

    The payload is built by the runner's own `mark_prepared` from `_bout_prepare_evidence`,
    and its identity computed by the runner's own `_write_resident_event` (here on a fake
    connection); the row is read back through a mirror of the jsonb column and verified by
    the server's own `_verified_runner_event`.
    """

    plane = _FakeControlPlane()
    stage_job = "b" * 64
    batches, request = _stage_one_job(plane, stage_job)
    handed: list[dict[str, float | int]] = []

    async def execute(_request, _targets, cancelled, *, on_resident_prepared=None, **unused):
        del _request, _targets, cancelled, unused
        assert on_resident_prepared is not None
        handed.append(runner._bout_prepare_evidence(reports, stage_to_ready_ms))
        await on_resident_prepared(handed[0])
        raise runner.RunnerContractError("resident_cancelled")

    monkeypatch.setattr(runner, "_execute_fanin_request", execute)
    monkeypatch.setattr(
        runner, "_decode_fanin_request", lambda _encoded: (stage_job, (), "", request)
    )
    await _drive(monkeypatch, tmp_path, plane, batches=batches)

    (row,) = [
        event
        for event in plane.events
        if event["job"] == stage_job and event["kind"] == "prepared"
    ]

    def inserted(value: object) -> str:
        # The JSON text `_write_resident_event` inserted; the fake cursor keeps it parsed.
        return json.dumps(value, sort_keys=True, separators=(",", ":"))

    verified = _verified_runner_event(
        event_id=row["event_id"],
        binding=_read_back_from_jsonb(inserted(row["binding"])),
        sequence=row["sequence"],
        kind=row["kind"],
        occurred_at=row["occurred_at"],
        payload=_read_back_from_jsonb(inserted(row["payload"])),
    )

    assert verified.payload == row["payload"]
    assert verified.payload["prepare"] == handed[0]
    for name, number in verified.payload["prepare"].items():
        # Plain decimal notation, as the database prints it back: no exponent, no sign.
        assert re.fullmatch(r"[0-9]+(\.[0-9]+)?", json.dumps(number)), (name, number)


def test_the_runner_and_the_server_read_advisory_measures_alike() -> None:
    """The server's log reads the figures the runner reduced, so both bound them the same way,
    and below 1e16, where Python starts writing a float with an exponent."""

    assert runner.ADVISORY_MEASURE_CEILING == round5_control.ROUND5_PREPARE_MEASURE_CEILING
    assert runner.ADVISORY_MEASURE_CEILING < 1e16
    for value in (0, 0.001, 14_500.123, 1_559_999.999, 780, *HOSTILE_MEASURES.values()):
        assert runner._advisory_measure(value) == round5_control._prepare_measure(value), value


# --------------------------------------------------------------------------- #
# Scenario 4: token rotates between the precheck and the readiness insert.
# --------------------------------------------------------------------------- #
async def test_rotation_between_precheck_and_insert_is_superseded_not_crash(
    monkeypatch, tmp_path
) -> None:
    plane = _FakeControlPlane()
    event_a, _ = _preload_event(lane_id="lakebase", token="attempt-A", job_id="a" * 64)
    plane.dispatch(event_a)
    plane.make_current("attempt-A")

    # The disposition precheck sees 'current', then the token rotates before the
    # agent_ready insert, which the RLS gate rejects.
    original = plane.disposition

    def rotate_after_precheck(*args, **kwargs):
        verdict = original(*args, **kwargs)
        plane.make_current("attempt-B")  # authority rotates immediately after
        return verdict

    monkeypatch.setattr(plane, "disposition", rotate_after_precheck)

    sqs = await _drive(
        monkeypatch,
        tmp_path,
        plane,
        batches=[[{"Body": event_a.encoded_body(), "ReceiptHandle": "ra"}]],
    )

    # No crash, no agent_ready recorded under the revoked token, message ACKed.
    assert _agent_ready_tokens(plane) == []
    assert "ra" in sqs.deleted


# --------------------------------------------------------------------------- #
# Deploy safety: a legacy/foreign stage or active file must be discarded, not
# crash-loop the freshly refreshed harness.
# --------------------------------------------------------------------------- #
async def test_legacy_format_recovery_files_are_discarded_without_crash(
    monkeypatch, tmp_path
) -> None:
    plane = _FakeControlPlane()
    plane.make_current("attempt-A")
    jobs = tmp_path / "jobs"
    jobs.mkdir(parents=True, exist_ok=True)
    # Pre-event-schema residue left by an older harness version (no "event" key).
    (jobs / "resident-lakebase-stage.json").write_text(
        json.dumps({"binding": {"lane_id": "lakebase"}, "request": {}}),
        encoding="utf-8",
    )
    (jobs / "resident-lakebase-active.json").write_text(
        json.dumps({"binding": {"lane_id": "lakebase"}, "request": {}, "state": "released"}),
        encoding="utf-8",
    )

    await _drive(monkeypatch, tmp_path, plane, batches=[])

    # No crash, no events written, both residue files discarded.
    assert plane.events == []
    assert not (jobs / "resident-lakebase-stage.json").exists()
    assert not (jobs / "resident-lakebase-active.json").exists()


# --------------------------------------------------------------------------- #
# Scenario 5: a stale heartbeat only clears its own identity, process survives.
# --------------------------------------------------------------------------- #
async def test_stale_heartbeat_clears_only_matching_identity_and_survives(
    monkeypatch, tmp_path
) -> None:
    plane = _FakeControlPlane()
    event_b, _ = _preload_event(lane_id="lakebase", token="attempt-B", job_id="b" * 64)
    event_a, _ = _preload_event(lane_id="lakebase", token="attempt-A", job_id="a" * 64)
    plane.dispatch(event_b)
    plane.dispatch(event_a)
    plane.make_current("attempt-B")

    # Batch 1 stages B (current) and heartbeats it. Before batch 2, authority
    # rotates to C, so the heartbeat that fires after batch 2 is RLS-denied.
    def rotate_to_c() -> None:
        plane.make_current("attempt-C")

    sqs = await _drive(
        monkeypatch,
        tmp_path,
        plane,
        batches=[
            [{"Body": event_b.encoded_body(), "ReceiptHandle": "rb"}],
            [{"Body": event_a.encoded_body(), "ReceiptHandle": "ra"}],
        ],
        hooks=[None, rotate_to_c],
    )

    # The process did not crash (the loop ran to the _StopLoop sentinel), B did
    # reach readiness, and the stale heartbeat cleared only B's own stage residue.
    assert "attempt-B" in _agent_ready_tokens(plane)
    assert "ra" in sqs.deleted
    assert not (tmp_path / "jobs" / "resident-lakebase-stage.json").exists()


# --------------------------------------------------------------------------- #
# Scenario 6: a terminal (already-settled) job recovered from active.json.
# --------------------------------------------------------------------------- #
async def test_startup_cancelled_release_settles_before_fifo_cancel(monkeypatch, tmp_path) -> None:
    plane = _FakeControlPlane()
    preload, request = _preload_event(
        lane_id="lakebase",
        token="attempt-A",
        job_id="a" * 64,
    )
    claimed = Round5ControlBinding(
        **{
            **preload.binding.wire_value(),
            "claim_id": "claim-one",
            "bout_id": "bout-one",
            "bell_id": "bell-one",
            "fence": 1,
            "runner_process_boot_id": "process-" + "0" * 32,
        }
    )
    release = Round5ControlEvent.create(
        binding=claimed,
        sequence=2,
        kind=Round5ControlKind.RELEASE,
    )
    cancel = Round5ControlEvent.create(
        binding=claimed,
        sequence=3,
        kind=Round5ControlKind.CANCEL,
    )
    plane.dispatch(release)
    plane.dispatch(cancel)
    plane.make_current("attempt-A")
    jobs = tmp_path / "jobs"
    jobs.mkdir(parents=True, exist_ok=True)
    (jobs / "resident-lakebase-active.json").write_text(
        json.dumps(
            {
                "event": release.wire_value(),
                "request": request,
                "state": "released",
            }
        ),
        encoding="utf-8",
    )

    sqs = await _drive(
        monkeypatch,
        tmp_path,
        plane,
        batches=[[{"Body": cancel.encoded_body(), "ReceiptHandle": "cancel"}]],
    )

    settled = [event for event in plane.events if event["kind"] == "settled"]
    assert [event["payload"] for event in settled] == [{"state": "cancelled"}]
    assert not any(event["kind"] == "quarantined" for event in plane.events)
    assert "cancel" in sqs.deleted
    assert not (jobs / "resident-lakebase-active.json").exists()


async def test_startup_terminal_active_emits_no_duplicate_settlement(monkeypatch, tmp_path) -> None:
    plane = _FakeControlPlane()
    event_a, request_a = _preload_event(lane_id="lakebase", token="attempt-A", job_id="a" * 64)
    plane.dispatch(event_a)
    plane.make_current("attempt-A")
    # The job already settled before the crash.
    plane.events.append(
        {
            "installation": INSTALLATION,
            "lane": "lakebase",
            "generation": GENERATION,
            "token": "attempt-A",
            "job": "a" * 64,
            "sequence": 5,
            "kind": "settled",
            "binding": {},
            "payload": {},
        }
    )
    jobs = tmp_path / "jobs"
    jobs.mkdir(parents=True, exist_ok=True)
    active_path = jobs / "resident-lakebase-active.json"
    active_path.write_text(
        json.dumps({"event": event_a.wire_value(), "request": request_a, "state": "released"}),
        encoding="utf-8",
    )

    await _drive(monkeypatch, tmp_path, plane, batches=[])

    settled = [ev for ev in plane.events if ev["kind"] == "settled"]
    assert len(settled) == 1  # no duplicate terminal event
    assert not active_path.exists()


# --------------------------------------------------------------------------- #
# Scenario 7: an unknown/tampered incoming control event.
# --------------------------------------------------------------------------- #
async def test_unknown_incoming_event_quarantines_without_state_mutation(
    monkeypatch, tmp_path
) -> None:
    plane = _FakeControlPlane()
    # Never dispatched to the outbox -> disposition 'unknown' (tamper/forgery).
    event_a, _ = _preload_event(lane_id="lakebase", token="attempt-A", job_id="a" * 64)
    plane.make_current("attempt-A")

    sqs = await _drive(
        monkeypatch,
        tmp_path,
        plane,
        batches=[[{"Body": event_a.encoded_body(), "ReceiptHandle": "ra"}]],
    )

    # No worker events written, and no stage file created (no local mutation).
    assert plane.events == []
    assert not (tmp_path / "jobs" / "resident-lakebase-stage.json").exists()
    assert "ra" in sqs.deleted


# --------------------------------------------------------------------------- #
# Scenario 4/8 primitive: the RLS reject surfaces as a superseded signal.
# --------------------------------------------------------------------------- #
def test_write_resident_event_maps_rls_denial_to_superseded(monkeypatch) -> None:
    plane = _FakeControlPlane()
    monkeypatch.setattr(runner.psycopg, "connect", lambda *a, **k: _FakeConnection(plane))
    binding = {
        "installation_id": INSTALLATION,
        "lane_id": "lakebase",
        "generation": GENERATION,
        "warm_attempt_token": "attempt-A",
        "job_id": "a" * 64,
        "runner_process_boot_id": "process-x",
    }
    # Not authorized (no current token / no outbox) -> RLS WITH CHECK denies it.
    with pytest.raises(runner.RunnerAttemptSupersededError):
        runner._write_resident_event(
            "postgresql://x",
            binding=binding,
            sequence=1,
            kind="agent_ready",
            payload={},
        )


def test_resident_event_disposition_maps_each_classification(monkeypatch) -> None:
    plane = _FakeControlPlane()
    monkeypatch.setattr(runner.psycopg, "connect", lambda *a, **k: _FakeConnection(plane))
    event_a, _ = _preload_event(lane_id="lakebase", token="attempt-A", job_id="a" * 64)
    binding = event_a.binding.wire_value()

    def classify() -> str:
        return runner._resident_event_disposition(
            "postgresql://x",
            installation_id=INSTALLATION,
            lane_id="lakebase",
            generation=GENERATION,
            warm_attempt_token="attempt-A",
            job_id="a" * 64,
            event_id=event_a.event_id,
            binding=binding,
        )

    assert classify() == "unknown"  # not dispatched
    plane.dispatch(event_a)
    plane.make_current("attempt-A")
    assert classify() == "current"
    claimed_binding = Round5ControlBinding(
        **{
            **event_a.binding.wire_value(),
            "claim_id": "claim-one",
            "bout_id": "bout-one",
            "bell_id": "bell-one",
            "fence": 1,
        }
    )
    cancel = Round5ControlEvent.create(
        binding=claimed_binding,
        sequence=3,
        kind=Round5ControlKind.CANCEL,
    )
    release = Round5ControlEvent.create(
        binding=claimed_binding,
        sequence=2,
        kind=Round5ControlKind.RELEASE,
    )
    plane.dispatch(release)
    plane.dispatch(cancel)
    assert (
        runner._resident_event_disposition(
            "postgresql://x",
            installation_id=INSTALLATION,
            lane_id="lakebase",
            generation=GENERATION,
            warm_attempt_token="attempt-A",
            job_id="a" * 64,
            event_id=release.event_id,
            binding=claimed_binding.wire_value(),
        )
        == "cancelled"
    )
    plane.make_current("attempt-B")
    assert classify() == "superseded"
    plane.make_current("attempt-A")
    plane.events.append(
        {
            "installation": INSTALLATION,
            "lane": "lakebase",
            "generation": GENERATION,
            "token": "attempt-A",
            "job": "a" * 64,
            "sequence": 9,
            "kind": "settled",
            "binding": {},
            "payload": {},
        }
    )
    assert classify() == "terminal"


def test_resident_event_disposition_rejects_wrong_binding(monkeypatch) -> None:
    plane = _FakeControlPlane()
    monkeypatch.setattr(runner.psycopg, "connect", lambda *a, **k: _FakeConnection(plane))
    event_a, _ = _preload_event(lane_id="lakebase", token="attempt-A", job_id="a" * 64)
    plane.dispatch(event_a)
    plane.make_current("attempt-A")
    tampered = dict(event_a.binding.wire_value())
    tampered["fence"] = 999  # binding differs -> exact identity fails -> unknown
    result = runner._resident_event_disposition(
        "postgresql://x",
        installation_id=INSTALLATION,
        lane_id="lakebase",
        generation=GENERATION,
        warm_attempt_token="attempt-A",
        job_id="a" * 64,
        event_id=event_a.event_id,
        binding=tampered,
    )
    assert result == "unknown"


# --------------------------------------------------------------------------- #
# Structural guarantees on the state machine and the disposition SQL.
# --------------------------------------------------------------------------- #
def test_state_machine_checks_disposition_before_every_transition() -> None:
    source = inspect.getsource(runner._resident_agent)
    # The disposition gate precedes the PRELOAD branch (worker spawn / stage).
    gate = source.index("disposition = await disposition_of(event)")
    preload_branch = source.index('if kind == "preload":', gate)
    spawn = source.index("ResidentShardPool.start()", preload_branch)
    assert gate < preload_branch < spawn
    # Startup recovery reverifies the persisted event and classifies before spawn.
    assert "_verify_resident_control(stored_stage[\"event\"])" in source
    assert "_verify_resident_control(active_value[\"event\"])" in source
    stage_recovery = source.index("stage_disposition = await disposition_of(stored_event)")
    stage_spawn = source.index("pool = ResidentShardPool.start()", stage_recovery)
    assert stage_recovery < stage_spawn
    # Superseded/terminal discard residue and ACK without settling.
    assert "await discard_residue(binding)" in source
    # RLS rejection during a current publish is reclassified, not fatal.
    assert "except RunnerAttemptSupersededError:" in source


def test_disposition_function_binds_exact_identity_and_is_locked_down() -> None:
    source = inspect.getsource(lifecycle._rotate_round5_resident_login)
    assert "round5_runner_event_disposition_v1" in source
    # Exact identity: event_id + lane + generation + token + job + binding.
    assert "control.event_id = p_event_id" in source
    assert "control.lane_id = p_lane_id" in source
    assert "control.generation = p_generation" in source
    assert "control.warm_attempt_token = p_warm_attempt_token" in source
    assert "control.job_id = p_job_id" in source
    assert "(control.payload -> 'binding') - 'runner_process_boot_id'::text" in source
    # Classification order: unknown -> cancelled RELEASE -> terminal -> current
    # -> stale-attempt superseded.
    unknown = source.index("THEN 'unknown'")
    cancelled_release = source.index("release.event_id = p_event_id", unknown)
    cancelled = source.index("THEN 'cancelled'", cancelled_release)
    terminal = source.index("THEN 'terminal'")
    current = source.index("THEN 'current'")
    superseded = source.index("ELSE 'superseded'")
    assert unknown < cancelled_release < cancelled < terminal < current < superseded
    # Locked down like the write-side authorizer.
    assert "SECURITY DEFINER" in source
    assert "SET search_path = pg_catalog" in source
    assert "REVOKE ALL ON FUNCTION {} FROM PUBLIC" in source
    assert "GRANT EXECUTE ON FUNCTION {} TO {}" in source


# --------------------------------------------------------------------------- #
# Scenario 9: both lane residents must be current for READY.
# --------------------------------------------------------------------------- #
def test_ready_provenance_requires_all_lanes_current() -> None:
    source = inspect.getsource(LiveConnectionSpikeEngine.validate_ready_provenance)
    # Tri-state liveness: every lane is classified and gathered; an ATTESTED
    # identity change on any lane demotes (returns False), while a merely STALE/ABSENT
    # heartbeat raises RetryableWarmError (strike budget) rather than a false demotion.
    assert "resident_liveness" in source
    assert "asyncio.gather(*checks)" in source
    assert "ResidentLiveness.IDENTITY_CHANGED" in source
    assert "ResidentLiveness.STALE" in source


# --------------------------------------------------------------------------- #
# A DSN republished under a running agent is picked up without a restart.
# --------------------------------------------------------------------------- #
async def test_a_republished_control_dsn_is_used_after_the_old_one_is_refused(
    monkeypatch, tmp_path, capsys
) -> None:
    """The 2026-09-27 stranding, from the agent's side.

    The agent reads its DSN at startup; setup then publishes one with a new
    password, and the database refuses the old. The agent used to fail every
    control message from then on. Now the refusal makes it re-read the secret,
    and the redelivered PRELOAD reaches readiness on the published DSN.
    """
    plane = _FakeControlPlane()
    event, _ = _preload_event(lane_id="lakebase", token="attempt-B", job_id="b" * 64)
    plane.dispatch(event)
    plane.make_current("attempt-B")
    # Two distinct DSNs stand in for the same login before and after a password
    # change; no credential appears in either.
    old = "postgresql://resident@coord-before/anti_demo"
    new = "postgresql://resident@coord-after/anti_demo"
    published = {"dsn": old}
    used: list[str] = []

    class RepublishedSecrets(_FakeSecrets):
        def get_secret_value(self, *, SecretId):  # noqa: N803
            del SecretId
            return {"SecretString": published["dsn"]}

    def connect(dsn, *args, **kwargs):
        del args, kwargs
        used.append(dsn)
        if dsn != published["dsn"]:
            raise runner.psycopg.OperationalError("password authentication failed")
        return _FakeConnection(plane)

    sqs = _FakeSqs(
        [
            [{"Body": event.encoded_body(), "ReceiptHandle": "first"}],
            [{"Body": event.encoded_body(), "ReceiptHandle": "redelivered"}],
        ],
        # Setup republishes after the agent has read the DSN at startup.
        hooks=[lambda: published.update(dsn=new), None],
    )
    _install_fakes(monkeypatch, tmp_path, plane, sqs)
    secrets_client = RepublishedSecrets()
    monkeypatch.setattr(
        runner.boto3,
        "client",
        lambda name: sqs if name == "sqs" else secrets_client,
    )
    monkeypatch.setattr(runner.psycopg, "connect", connect)
    try:
        await runner._resident_agent(
            lane_id="lakebase",
            generation=GENERATION,
            queue_url="q",
            control_secret_arn="arn",
        )
    except _StopLoop:
        pass

    output = capsys.readouterr().out
    assert "RESIDENT_CONTROL_TRANSIENT:OperationalError" in output
    assert "RESIDENT_CONTROL_DSN_REFRESHED" in output
    assert used[0] == old and used[-1] == new
    assert "attempt-B" in _agent_ready_tokens(plane)
    assert "first" not in sqs.deleted


# --------------------------------------------------------------------------- #
# Resident burst lock is separate from the setup runner's LOCK_PATH so the
# Aurora pending-capacity wake can run in parallel with a staged burst.
# --------------------------------------------------------------------------- #
def test_resident_burst_lock_is_separate_from_setup_lock() -> None:
    assert runner.RESIDENT_LOCK_PATH != runner.LOCK_PATH
    agent_source = inspect.getsource(runner._resident_agent)
    # The resident's staged execute() holds its own lock, not the setup lock.
    assert "RESIDENT_LOCK_PATH.open(" in agent_source
    assert "LOCK_PATH.open(" not in agent_source.replace("RESIDENT_LOCK_PATH.open(", "")
    # The setup runner still acquires LOCK_PATH and prints RUNNER_FLOCK_RELEASED,
    # which the app requires as proof the setup command settled.
    main_source = inspect.getsource(runner.main)
    assert "LOCK_PATH.open(" in main_source
    assert "RUNNER_FLOCK_RELEASED" in main_source


# --------------------------------------------------------------------------- #
# Requirement 3: coordination native login is persisted in code.
# --------------------------------------------------------------------------- #
def test_ensure_coordination_persists_native_login() -> None:
    ensure = inspect.getsource(lifecycle.ensure_coordination)
    assert "_enable_coordination_lakebase_native_login(manifest)" in ensure
    helper = inspect.getsource(lifecycle._enable_coordination_lakebase_native_login)
    assert "enable_pg_native_login" in helper
    assert "_coordination_lakebase_binding(manifest).project_id" in helper
    # Idempotent: returns early when already enabled.
    assert 'get("enable_pg_native_login") is True' in helper
