"""server/gcp_round5_runner.py: the Run Command stand-in over metadata and guest attributes, and
the runner install it drives.

Both ends of the channel are exercised as they run: the watcher's side is the runner's own
`gcp_io` (its writer, its keys), the App's side is `RunnerChannel`, and the startup script is run
under ``sh``. A guest attribute is exactly NAMESPACE/KEY; a key with a slash is refused with 400,
which is how run 9 of the first install (2026-11-10) lost every answer.
"""

from __future__ import annotations

import base64
import gzip
import hashlib
import json
import os
import random
import shutil
import subprocess
import sys
import tarfile
import threading
from collections.abc import Mapping
from concurrent.futures import CancelledError, ThreadPoolExecutor
from io import BytesIO
from pathlib import Path
from typing import Any

import pytest

from server import gcp_round5_runner as installer
from server.connection_spike_live import runner_asset_sha256s, runner_harness_sha256
from server.gcp_api import READ_TIMEOUT_SECONDS, AccessToken, GcpClient, GcpError, Response
from server.gcp_round5_runner import (
    GCP_RUNNER_ASSETS,
    INSTALL_ROOT,
    METADATA_KEYS,
    REQUEST_KEY,
    THROTTLED_POLL_SECONDS,
    RunnerChannel,
    RunnerInstallError,
    RunnerTimeoutError,
    agent_unit_text,
    archive_object_name,
    configure_runner,
    failure_said,
    flat_key,
    gcp_asset_sha256s,
    gcp_runner_sha256,
    installed_files,
    run_runner_request,
    runner_archive,
    runner_gate,
    runner_targets,
    startup_script,
    watcher_unit_text,
)

RUNNER = Path(__file__).resolve().parent.parent / "runner"
if str(RUNNER) not in sys.path:
    sys.path.insert(0, str(RUNNER))

import gcp_io  # noqa: E402  (the watcher's side of the channel, as installed on the VM)
import gcp_runner  # noqa: E402

PROJECT = "example-project"
ZONE = "us-west1-b"
VM = "lad-test-r5-runner-1"
OUTPUTS = {
    "round5_runners": {
        "runner-0": {"name": "lad-test-r5-runner-0", "zone": f"projects/{PROJECT}/zones/{ZONE}",
                     "id": "1", "machine_type": "c3-highcpu-8",
                     "service_account": f"lad-test-runner@{PROJECT}.iam.gserviceaccount.com"},
        "runner-1": {"name": VM, "zone": ZONE, "id": "2", "machine_type": "c3-highcpu-8",
                     "service_account": f"lad-test-runner@{PROJECT}.iam.gserviceaccount.com"},
    },
    "round5_control": {"runner-0": {"topic": "t0", "subscription": "lad-test-r5-runner-0-pull"},
                       "runner-1": {"topic": "t1", "subscription": "lad-test-r5-runner-1-pull"}},
    "secrets": {"runner_control": {"runner-0": {"secret_id": "lad-test-r5-runner-0-control"},
                                   "runner-1": {"secret_id": "lad-test-r5-runner-1-control"}}},
}


def encode(stdout: str) -> list[str]:
    blob = base64.b64encode(gzip.compress(stdout.encode(), mtime=0)).decode()
    return [blob[index:index + 200] for index in range(0, len(blob), 200)]


class Api:
    """Compute's metadata and guest attributes for one VM."""

    project = PROJECT

    def __init__(self, attributes: dict[str, str] | None = None) -> None:
        self.attributes = attributes or {}
        self.metadata: dict[str, str] = {}
        self.status = "RUNNING"
        self.clock = Clock()
        self.read_budget = installer.GuestReadBudget()

    def get_compute_instance(self, zone: str, name: str) -> dict[str, Any] | None:
        assert zone == ZONE
        items = [{"key": key, "value": value} for key, value in self.metadata.items()]
        return {"status": self.status, "metadata": {"fingerprint": "fp", "items": items}}

    def set_metadata_item(self, zone: str, name: str, key: str, value: str) -> dict[str, Any]:
        self.metadata[key] = value
        request = json.loads(value)
        # The watcher answers at once in these tests, through the runner's own writer.
        self.answer(request, "pong")
        return {"name": "op"}

    def answer(self, request: dict[str, Any], stdout: str, *, status: int = 0,
               stderr: str = "") -> None:
        gcp_io.publish_reply(request["id"], status, stdout, stderr,
                             write=self.attributes.__setitem__)

    def wait_compute_operation(self, operation: dict[str, Any], *,
                               bound_seconds: float) -> tuple[str, Any]:
        return "Succeeded", operation

    def guest_attributes(self, zone: str, name: str, namespace: str, *,
                         timeout: float) -> dict[str, str]:
        assert namespace == "anti-demo" and timeout > 0
        return dict(self.attributes)


def channel(api: Api, *, clock: Clock | None = None, **options: Any) -> RunnerChannel:
    clock = clock or api.clock
    return RunnerChannel(api, zone=ZONE, sleep=clock.sleep, clock=clock,  # type: ignore[arg-type]
                         read_budget=api.read_budget, **options)


def test_the_targets_come_from_terraforms_outputs_one_lane_per_runner() -> None:
    lakebase, competitor = runner_targets(OUTPUTS, project=PROJECT, region="us-west1")
    assert (lakebase.lane_id, lakebase.vm_name, lakebase.zone) == (
        "lakebase", "lad-test-r5-runner-0", ZONE)
    assert competitor.queue_address == f"pubsub://{PROJECT}/lad-test-r5-runner-1-pull"
    assert competitor.control_secret == (
        "arn:aws:secretsmanager:us-west1:000000000000:secret:lad-test-r5-runner-1-control")
    with pytest.raises(RunnerInstallError, match="round5_runner_count"):
        runner_targets({**OUTPUTS, "round5_runners": {}}, project=PROJECT, region="us-west1")


def test_a_reply_is_decoded_whole_or_refused_by_what_is_missing() -> None:
    # The wire format, spelled out: one key segment per field under the namespace.
    chunks = encode("SETUP_RESULT:{}\nSETUP_SETTLED:n\n")
    api = Api({"harness-1__status": "done:0", "harness-1__n": str(len(chunks)),
               **{f"harness-1__o__{index}": chunk for index, chunk in enumerate(chunks)},
               "harness-1__err": ""})
    reply = channel(api).reply(VM, "harness-1", bound_seconds=1)
    assert reply.status == 0 and reply.stdout.startswith("SETUP_RESULT:")
    cut = Api({"harness-2__status": "done:3", "harness-2__n": "2", "harness-2__o__0": chunks[0]})
    with pytest.raises(RunnerInstallError, match="incomplete"):
        channel(cut).reply(VM, "harness-2", bound_seconds=1)
    garbled = Api({"harness-5__status": "done:0", "harness-5__n": "two"})
    with pytest.raises(RunnerInstallError, match="incomplete"):
        channel(garbled).reply(VM, "harness-5", bound_seconds=1)
    large = Api({"harness-3__status": "too_large", "harness-3__err": "reply too large: 1 chars"})
    with pytest.raises(RunnerInstallError, match="too large"):
        channel(large).reply(VM, "harness-3", bound_seconds=1)
    silent = Api({})
    with pytest.raises(RunnerInstallError, match="no answer"):
        channel(silent).reply(VM, "harness-4", bound_seconds=0)
    # The keys run 9 wrote are not an answer, and a request ID that is no key part is refused
    # before any wait.
    nested = Api({"harness-6/status": "done:0", "harness-6/n": "0"})
    with pytest.raises(RunnerInstallError, match="no answer"):
        channel(nested).reply(VM, "harness-6", bound_seconds=0)
    with pytest.raises(ValueError, match="key parts"):
        channel(api).reply(VM, "harness/1", bound_seconds=1)


def test_a_request_is_one_metadata_write_answered_in_guest_attributes() -> None:
    api = Api()
    status, stdout = run_runner_request(channel(api), VM, encoded="QUJD")
    assert (status, stdout) == (0, "pong")
    request = json.loads(api.metadata[REQUEST_KEY])
    assert request["kind"] == "harness" and request["payload"] == "QUJD"
    assert request["id"].startswith("harness-")
    with pytest.raises(ValueError, match="request kind"):
        channel(api).request(VM, "ssh", "", bound_seconds=1)
    with pytest.raises(ValueError, match="encoded"):
        run_runner_request(channel(api), VM, encoded="not base64!")


@pytest.mark.parametrize(("outcome", "failure"), [
    ("Failed", RunnerInstallError), ("Timeout", RunnerTimeoutError),
])
def test_a_request_never_polls_past_an_unproved_metadata_write(
        outcome: str, failure: type[RunnerInstallError]) -> None:
    class Unconfirmed(Api):
        def wait_compute_operation(self, operation: dict[str, Any], *,
                                   bound_seconds: float) -> tuple[str, Any]:
            assert bound_seconds == installer.METADATA_OPERATION_BOUND_SECONDS
            return outcome, {"message": "private detail"}

        def guest_attributes(self, *_args: Any, **_options: Any) -> dict[str, str]:
            raise AssertionError("the watcher cannot prove a failed metadata operation")

    api = Unconfirmed()
    with pytest.raises(failure, match=f"request metadata operation: {outcome}") as caught:
        channel(api).request(VM, "ping", "", bound_seconds=120)
    assert type(caught.value) is failure and "private detail" not in str(caught.value)
    assert api.clock.slept == []


@pytest.mark.parametrize("fields", [
    {"status": ""}, {"status": "done:--1"}, {"status": "done:0"},
    {"status": "done:0", "n": "0"}, {"status": "done:0", "n": "-1"},
    {"status": "done:0", "n": "1", "o__0": "not base64"},
    {"status": "done:0", "n": "1", "o__0": base64.b64encode(b"not gzip").decode()},
    {"status": "done:0", "n": "1", "o__0": base64.b64encode(b"\x1f\x8b").decode()},
])
def test_a_published_but_malformed_reply_is_not_a_timeout(fields: dict[str, str]) -> None:
    api = Api({f"harness-id__{key}": value for key, value in fields.items()})
    with pytest.raises(RunnerInstallError) as caught:
        channel(api).reply(VM, "harness-id", bound_seconds=60)
    assert not isinstance(caught.value, RunnerTimeoutError)
    assert api.clock.slept == []


class TurnLock:
    """A lock that says when a caller has to wait its turn for it."""

    def __init__(self, waiting: threading.Event) -> None:
        self._lock = threading.Lock()
        self._waiting = waiting

    def acquire(self, blocking: bool = True, timeout: float = -1) -> bool:
        if self._lock.acquire(blocking=False):
            return True
        self._waiting.set()
        return self._lock.acquire(blocking, timeout)

    def release(self) -> None:
        self._lock.release()

    def __enter__(self) -> bool:
        return self.acquire()

    def __exit__(self, *exc: object) -> None:
        self.release()


class OneWatcher(Api):
    """One runner's watcher, which takes one request at a time, with every metadata write and
    every answer recorded in order. It answers the first request only once the second has reached
    the VM: written over it, or waiting its turn (`TurnLock`). No real wait either way."""

    def __init__(self, second_reached: threading.Event) -> None:
        super().__init__()
        self.order: list[str] = []
        self.written: list[dict[str, Any]] = []
        self.second_reached = second_reached
        self.first_written = threading.Event()
        self.guard = threading.Lock()

    def set_metadata_item(self, zone: str, name: str, key: str, value: str) -> dict[str, Any]:
        request = json.loads(value)
        with self.guard:
            self.order.append(f"write {request['payload']}")
            self.written.append(request)
            self.metadata[key] = value
        (self.first_written if request["payload"] == "first" else self.second_reached).set()
        return {"name": "op"}

    def guest_attributes(self, zone: str, name: str, namespace: str, *,
                         timeout: float) -> dict[str, str]:
        with self.guard:
            unanswered = [request for request in self.written
                          if flat_key(request["id"], "status") not in self.attributes]
        for request in unanswered:
            if request["payload"] == "first":
                assert self.second_reached.wait(timeout=10)
            with self.guard:
                if flat_key(request["id"], "status") not in self.attributes:
                    self.order.append(f"answer {request['payload']}")
                    self.answer(request, "pong")
        with self.guard:
            return dict(self.attributes)


def test_two_requests_to_one_runner_take_turns_whichever_channel_sends_them(
        monkeypatch: pytest.MonkeyPatch) -> None:
    # The watcher takes one request at a time: a second metadata write replaces the first before
    # the watcher reads it, and the watcher clears earlier answers when it takes a new request.
    # Every warm sent two to the competitor's runner at once (the pool's gate and the capacity
    # preflight), from worker threads and from channels of their own, as here.
    second_reached = threading.Event()
    monkeypatch.setitem(installer._REQUEST_LOCKS, (ZONE, VM), TurnLock(second_reached))
    api = OneWatcher(second_reached)
    replies: dict[str, str] = {}

    def send(payload: str) -> None:
        replies[payload] = channel(api).request(VM, "ping", payload, bound_seconds=60).stdout

    def second() -> None:
        assert api.first_written.wait(timeout=10)
        send("second")

    threads = [threading.Thread(target=send, args=("first",)), threading.Thread(target=second)]
    for thread in threads:
        thread.start()
    for thread in threads:
        thread.join(timeout=30)
    assert not any(thread.is_alive() for thread in threads)
    # The second request's write came only after the first's answer.
    assert api.order == ["write first", "answer first", "write second", "answer second"]
    assert replies == {"first": "pong", "second": "pong"}


def test_a_superseded_gate_leaves_the_vm_queue_without_a_write(
        monkeypatch: pytest.MonkeyPatch) -> None:
    waiting, stop = threading.Event(), threading.Event()
    lock = TurnLock(waiting)
    monkeypatch.setitem(installer._REQUEST_LOCKS, (ZONE, VM), lock)
    api = Api()
    with ThreadPoolExecutor(max_workers=1) as pool, lock:
        gate = pool.submit(runner_gate, channel(api), VM, {}, cancel_event=stop)
        assert waiting.wait(timeout=5)
        stop.set()
        # The active command still owns the lock when this worker leaves.
        with pytest.raises(CancelledError):
            gate.result(timeout=5)
    assert api.metadata == {}


def test_direct_gate_channels_keep_their_interface_and_cannot_return_a_cancelled_verdict() -> None:
    stop = threading.Event()
    calls: list[str] = []

    class Direct:
        def request(self, vm: str, kind: str, payload: str, *, bound_seconds: float) -> Any:
            calls.append(kind)
            if len(calls) == 2:
                stop.set()
            return installer.Reply("gate-test", 0, '{"committed":true}', "")

    direct = Direct()
    assert runner_gate(direct, VM, {}, cancel_event=stop)["committed"]  # type: ignore[arg-type]
    for _ in range(2):
        with pytest.raises(CancelledError):
            runner_gate(direct, VM, {}, cancel_event=stop)  # type: ignore[arg-type]
    assert calls == ["gate", "gate"]  # cancelled during the second, never sent the third


@pytest.mark.parametrize("kind", ["gate", "harness"])
def test_cancellation_drains_the_write_and_never_abandons_a_harness(kind: str) -> None:
    stop = threading.Event()
    steps: list[str] = []

    class Submitted(Api):
        def set_metadata_item(self, zone: str, name: str, key: str, value: str) -> dict[str, Any]:
            steps.append("write")
            stop.set()
            return super().set_metadata_item(zone, name, key, value)

        def wait_compute_operation(self, operation: dict[str, Any], *,
                                   bound_seconds: float) -> tuple[str, Any]:
            assert installer._request_lock(ZONE, VM).locked()
            steps.append("operation")
            return "Succeeded", operation

        def guest_attributes(self, zone: str, name: str, namespace: str, *,
                             timeout: float) -> dict[str, str]:
            assert installer._request_lock(ZONE, VM).locked()
            steps.append("read")
            return super().guest_attributes(zone, name, namespace, timeout=timeout)

    reader = channel(Submitted())
    if kind == "gate":
        with pytest.raises(CancelledError):
            runner_gate(reader, VM, {}, cancel_event=stop)
        assert steps == ["write", "operation"]
    else:
        reply = reader.request(VM, kind, "QUJD", bound_seconds=30, cancel_event=stop)
        assert reply.stdout == "pong" and steps == ["write", "operation", "read"]
    assert not installer._request_lock(ZONE, VM).locked()


def test_cancelling_a_stale_gate_wakes_its_worker_and_frees_the_vm_for_a_new_id(
        monkeypatch: pytest.MonkeyPatch) -> None:
    waiting = threading.Event()
    ids = iter(("warm", "scored"))
    monkeypatch.setattr(installer.secrets, "token_hex", lambda _: next(ids))
    writes: list[str] = []
    reads: list[float] = []

    class Signal(threading.Event):
        def wait(self, timeout: float | None = None) -> bool:
            waiting.set()
            return super().wait(timeout)

    class Slot(Api):
        def set_metadata_item(self, zone: str, name: str, key: str, value: str) -> dict[str, Any]:
            writes.append(json.loads(value)["id"])
            return {"name": "op"}

        def guest_attributes(self, zone: str, name: str, namespace: str, *,
                             timeout: float) -> dict[str, str]:
            reads.append(self.clock())
            # Neither the stale success nor the abandoned warm's late success may count.
            slot = ['gate-older:{"committed":true}', 'gate-warm:{"committed":true}',
                    'gate-scored:{"committed":false,"refused":true}'][len(reads) - 1]
            return {installer.GATE_REPLY_KEY: slot}

    api, stop = Slot(), Signal()
    warm = RunnerChannel(api, zone=ZONE, clock=api.clock,  # type: ignore[arg-type]
                         read_budget=api.read_budget)
    with ThreadPoolExecutor(max_workers=1) as pool:
        task = pool.submit(runner_gate, warm, VM, {}, cancel_event=stop)
        try:
            assert waiting.wait(timeout=5)
        finally:
            stop.set()
        with pytest.raises(CancelledError):
            task.result(timeout=5)
    assert reads == [0] and not installer._request_lock(ZONE, VM).locked()
    assert runner_gate(channel(api), VM, {}) == {"committed": False, "refused": True}
    assert writes == ["gate-warm", "gate-scored"]
    assert reads == [0, 6, 12]  # no extra read, and no refund for the warm's actual send


def test_the_watcher_is_ready_only_on_a_running_vm_that_attested() -> None:
    api = Api({"watcher__ready": "boot-1:4242"})
    assert channel(api).watcher_ready(VM) == "boot-1:4242"
    api.status = "STOPPING"
    assert channel(api).watcher_ready(VM) is None
    assert channel(Api({})).watcher_ready(VM) is None
    # Run 9's key never reached the metadata server; were it there, it would not be the watcher's.
    assert channel(Api({"watcher/ready": "boot-1:4242"})).watcher_ready(VM) is None


def test_the_gate_answer_must_carry_a_verdict() -> None:
    class Gate(Api):
        def __init__(self, verdict: dict[str, Any]) -> None:
            super().__init__()
            self.verdict = verdict

        def set_metadata_item(self, zone: str, name: str, key: str, value: str) -> dict[str, Any]:
            request = json.loads(value)
            assert request["kind"] == "gate" and json.loads(request["payload"])["port"] == 6432
            self.answer(request, json.dumps(self.verdict))
            return {"name": "op"}

    spec = {"host": "10.20.0.5", "port": 6432}
    answer = runner_gate(channel(Gate({"committed": True, "refused": False, "error": ""})),
                         VM, spec)
    assert answer["committed"] is True
    for invalid in ({}, {"committed": "false"}, {"committed": False, "refused": "no"},
                    {"committed": True, "refused": True}):
        with pytest.raises(RunnerInstallError, match="no verdict"):
            runner_gate(channel(Gate(invalid)), VM, spec)


def test_a_gate_is_one_replaceable_reply_and_never_reuses_the_previous_success(
    tmp_path, monkeypatch,
) -> None:
    calls = []
    puts = []

    def gate(spec, _credential):
        calls.append(spec)
        return {"committed": False, "refused": True}

    monkeypatch.setattr(gcp_runner, "gate", gate)

    class Gate(Api):
        def set_metadata_item(self, zone, name, key, value):
            self.metadata[key] = value

            def put(field, data):
                if field not in gcp_io.WATCHER_KEYS:
                    puts.append((field, data))
                    if len(puts) == 1:
                        raise TimeoutError("guest PUT lost")
                self.attributes[field] = data

            gcp_runner.watch(
                credential=object(), once=True, attribute=lambda *_a, **_k: (value, "etag"),
                write=put, clear=lambda: pytest.fail("gate must not list or clear old chunks"),
                last_request=tmp_path / "last", sleep=self.clock.sleep, clock=self.clock,
            )
            return {"name": "op"}

        def guest_attributes(self, *args, **kwargs):
            if self.clock() < installer.REPLY_POLL_SECONDS:
                return {installer.GATE_REPLY_KEY: 'gate-previous:{"committed":true}'}
            return super().guest_attributes(*args, **kwargs)

    api = Gate()
    spec = {"port": 6432}
    assert runner_gate(channel(api), VM, spec) == {"committed": False, "refused": True}
    assert calls == [spec]
    first, retry = puts
    assert first == retry and first[0] == installer.GATE_REPLY_KEY
    assert first[1].partition(":")[0] == json.loads(api.metadata[REQUEST_KEY])["id"]


def test_the_units_carry_the_lane_the_pooled_port_the_tls_hosts_and_the_master_secret() -> None:
    (_, target) = runner_targets(OUTPUTS, project=PROJECT, region="us-west1")
    for text in (agent_unit_text(target, require_tls_hosts=("10.20.0.5",),
                                 master_secret_id="lad-test-alloydb-password",
                                 master_login="postgres"),
                 watcher_unit_text(target, require_tls_hosts=("10.20.0.5",),
                                   master_secret_id="lad-test-alloydb-password")):
        assert f"Environment=ANTI_DEMO_GCP_PROJECT={PROJECT}" in text
        assert "Environment=ANTI_DEMO_POOLED_PORT=6432" in text
        assert "Environment=ANTI_DEMO_REQUIRE_TLS_HOSTS=10.20.0.5" in text
        assert "Environment=ANTI_DEMO_MASTER_SECRET=lad-test-alloydb-password" in text
        assert "Environment=ANTI_DEMO_MASTER_LOGIN=postgres" in text
    agent = agent_unit_text(target)
    assert ("--resident-agent competitor 0 pubsub://example-project/lad-test-r5-runner-1-pull"
            in agent)
    assert "--watch" in watcher_unit_text(target)


def test_the_startup_script_resolves_every_token_and_reads_its_metadata_keys() -> None:
    script = startup_script()
    assert "@" not in script.replace("@databricks", "")  # no unresolved @TOKEN@
    for key in ("object", "sha256", "bucket", "lane", "agent_unit", "watcher_unit", "nonce"):
        assert METADATA_KEYS[key] in script
    assert "run_connection_spike_gcp.sh" in script and "gcp_runner.py" in script


def test_the_archive_is_the_same_bytes_every_time_and_holds_both_halves() -> None:
    first, second = runner_archive(), runner_archive()
    assert first == second
    with tarfile.open(fileobj=BytesIO(gzip.decompress(first)), mode="r") as archive:
        names = {member.name for member in archive.getmembers()}
    assert names == set(installed_files()) and set(GCP_RUNNER_ASSETS) <= names
    digest = hashlib.sha256(first).hexdigest()
    assert archive_object_name("runner/archive/", digest) == (
        f"runner/archive/round5-runner-{digest[:16]}.tar.gz")
    # The server's digest of the Google half is the runner's own.
    assert gcp_runner.gcp_runner_sha256() == gcp_runner_sha256()


# --- Both ends of the channel, one key grammar ----------------------------------------------------


def test_the_installer_and_the_runner_build_the_same_guest_attribute_keys() -> None:
    for name in ("GUEST_KEY", "GUEST_KEY_PART"):
        assert getattr(installer, name).pattern == getattr(gcp_io, name).pattern, name
    for name in ("GUEST_KEY_SEPARATOR", "GUEST_NAMESPACE", "REQUEST_KEY", "WATCHER_READY_KEY",
                 "WATCHER_GCP_KEY", "REPLY_CHUNK", "REPLY_COUNT", "REPLY_ERROR", "REPLY_STATUS",
                 "REPLY_CHUNK_CHARS", "REPLY_MAX_CHUNKS", "GATE_REPLY_KEY"):
        assert getattr(installer, name) == getattr(gcp_io, name), name
    assert (installer.WATCHER_READY_KEY, installer.WATCHER_GCP_KEY) == (
        "watcher__ready", "watcher__gcp")
    for parts in (("watcher", "ready"), ("install-0a1b2c3d4e5f", "status"),
                  ("harness-0a1b2c3d4e5f", "o", "95"), ("a" * 120, "status")):
        assert flat_key(*parts) == gcp_io.flat_key(*parts)
    for parts in ((), ("a/b",), ("o.1",), ("a_b",), ("",), ("a" * 121, "status")):
        with pytest.raises(ValueError):
            flat_key(*parts)
        with pytest.raises(ValueError):
            gcp_io.flat_key(*parts)


@pytest.mark.parametrize(("stdout", "status", "stderr", "least_chunks"), [
    ("pong", 0, "", 1),
    # Many chunks: `<id>__o__0` up to `<id>__o__<n-1>`, and the tail of a long stderr.
    ("".join(f"SETUP_RESULT:{index}:{index * 7919 % 10007}\n" for index in range(600)), 3,
     "e" * 250 + "RUNNER_ERROR:request_timed_out", 2),
    ("", 65, "RUNNER_ERROR:request_invalid", 1),
])
def test_a_reply_round_trips_from_the_runners_writer_to_the_installers_reader(
        stdout: str, status: int, stderr: str, least_chunks: int) -> None:
    written: dict[str, str] = {}
    clock = Clock()
    gcp_io.publish_reply("harness-0a1b2c3d4e5f", status, stdout, stderr,
                         write=written.__setitem__,
                         metadata=gcp_io.MetadataCalls(clock=clock, sleep=clock.sleep))
    assert all(installer.GUEST_KEY.fullmatch(key) for key in written)
    count = int(written["harness-0a1b2c3d4e5f__n"])
    assert count == len(gcp_io.encode_reply(stdout)) and count >= least_chunks
    assert {f"harness-0a1b2c3d4e5f__o__{index}" for index in range(count)} <= set(written)
    reply = channel(Api(written)).reply(VM, "harness-0a1b2c3d4e5f", bound_seconds=1)
    assert (reply.status, reply.stdout, reply.stderr) == (status, stdout, stderr[-200:])


def test_a_reply_too_large_for_guest_attributes_is_refused_whole_on_both_ends() -> None:
    written: dict[str, str] = {}
    noise = random.Random(5).randbytes(30_000).hex()
    gcp_io.publish_reply("harness-0a1b2c3d4e5f", 0, noise, "", write=written.__setitem__)
    assert written["harness-0a1b2c3d4e5f__status"] == "too_large"
    assert not [key for key in written if "__o__" in key]
    with pytest.raises(RunnerInstallError,
                       match="too large for guest attributes: reply too large"):
        channel(Api(written)).reply(VM, "harness-0a1b2c3d4e5f", bound_seconds=1)


def test_old_chunks_still_decode_but_the_same_output_now_takes_one_chunk() -> None:
    assert gcp_io.REPLY_CHUNK_CHARS * gcp_io.REPLY_MAX_CHUNKS == 96 * 240
    text = random.Random(5).randbytes(1800).hex()
    blob, = gcp_io.encode_reply(text)
    old = [blob[i:i + 240] for i in range(0, len(blob), 240)]
    assert len(old) > gcp_io.REPLY_MAX_CHUNKS
    api = Api({"install-old__status": "done:0", "install-old__n": str(len(old)),
               **{f"install-old__o__{i}": chunk for i, chunk in enumerate(old)}})
    assert channel(api).reply(VM, "install-old", bound_seconds=1).stdout == text


# --- The startup script's own answer, run under sh ------------------------------------------------

#: curl, as the startup script calls it: the metadata server's answer for the install nonce, and
#: every other attribute refused, which ends the script at its first stage before it touches the
#: machine; unless the test serves the install's metadata (`run_startup_script`'s `metadata`).
#: Each guest-attribute write is recorded; a key with a slash is refused as the metadata server
#: refuses it (400, so curl -f exits 22). Anything else, the VM's token above all, is refused.
FAKE_CURL = r"""#!/bin/sh
method=GET
data=
url=
while [ "$#" -gt 0 ]; do
  case "$1" in
    -X) method=$2; shift 2 ;;
    --data-binary) data=$2; shift 2 ;;
    -H|-o|--retry|--max-time|--retry-max-time) shift 2 ;;
    -*) shift ;;
    *) url=$1; shift ;;
  esac
done
case "$url" in
  */instance/attributes/anti-demo-install-nonce) printf '%s' "$FAKE_NONCE" ;;
  */instance/attributes/*)
    key=${url##*/}
    [ -n "${FAKE_METADATA:-}" ] && [ -f "$FAKE_METADATA/$key" ] || exit 22
    cat "$FAKE_METADATA/$key" ;;
  */instance/guest-attributes/*)
    path=${url#*/instance/guest-attributes/}
    printf '%s %s\n' "$method" "$path" >> "$FAKE_GUEST/requests"
    key=${path#*/}
    case "$key" in */*|'') exit 22 ;; esac
    [ "$key" != "${FAKE_REFUSED_KEY:-}" ] || exit 22
    printf '%s' "$data" > "$FAKE_GUEST/key-$key" ;;
  *) exit 22 ;;
esac
"""


def run_startup_script(tmp_path: Path, script: str, nonce: str, *,
                       publisher: str | None = None, metadata: Mapping[str, str] | None = None,
                       fakes: Mapping[str, str] | None = None,
                       environment: Mapping[str, str] | None = None,
                       shell: str | None = None) -> tuple[list[str], dict[str, str]]:
    """`script` under sh with `FAKE_CURL`: the guest-attribute writes it made, and what they left.
    `publisher` stands in for the venv's python (the script's `--publish-reply`); without one,
    the script answers through its own fallback writer. `metadata` is what the metadata server
    serves beside the nonce, `fakes` more commands by name (`PACKAGES_FAKES`), and `environment`
    their settings. The script's install root, log and job root are the test's own folders."""

    bin_dir, guest, root = tmp_path / "bin", tmp_path / "guest", tmp_path / "round5"
    state, served = tmp_path / "state", tmp_path / "metadata"
    for folder in (bin_dir, guest, state, served):
        folder.mkdir(parents=True, exist_ok=True)
    (state / "now").write_text(f"{START}\n", encoding="utf-8")
    for name, text in {"curl": FAKE_CURL, **(fakes or {})}.items():
        (bin_dir / name).write_text(text, encoding="utf-8")
        (bin_dir / name).chmod(0o755)
    for key, value in (metadata or {}).items():
        (served / key).write_text(value, encoding="utf-8")
    if publisher is not None:
        (root / "venv" / "bin").mkdir(parents=True)
        (root / "venv" / "bin" / "python3.12").write_text(publisher, encoding="utf-8")
        (root / "venv" / "bin" / "python3.12").chmod(0o755)
        (root / "gcp_runner.py").write_text("", encoding="utf-8")
    for line, ours in ((f"ROOT={INSTALL_ROOT}\n", f"ROOT={root}\n"),
                       (f"LOG={installer.INSTALL_LOG}\n", f"LOG={tmp_path / 'install.log'}\n"),
                       (f"JOB_ROOT={installer.JOB_ROOT}\n", f"JOB_ROOT={tmp_path / 'jobs'}\n")):
        assert line in script
        script = script.replace(line, ours, 1)
    path = tmp_path / "startup-script"
    path.write_text(script, encoding="utf-8")
    environment = {**os.environ, "PATH": f"{bin_dir}{os.pathsep}{os.environ.get('PATH', '')}",
                   "FAKE_NONCE": nonce, "FAKE_GUEST": str(guest), "FAKE_STATE": str(state),
                   "FAKE_METADATA": str(served) if metadata else "", "TMPDIR": str(tmp_path),
                   **(environment or {})}
    completed = subprocess.run([shell or shutil.which("sh") or "/bin/sh", str(path)],
                               env=environment, capture_output=True, text=True, timeout=60,
                               check=False)
    assert (guest / "requests").exists(), completed.stderr
    attributes = {entry.name.removeprefix("key-"): entry.read_text(encoding="utf-8")
                  for entry in guest.iterdir() if entry.name.startswith("key-")}
    return (guest / "requests").read_text(encoding="utf-8").splitlines(), attributes


@pytest.mark.skipif(shutil.which("sh") is None, reason="needs sh")
def test_the_startup_scripts_own_answer_reaches_the_installer_in_one_segment_keys(
        tmp_path: Path) -> None:
    requests, attributes = run_startup_script(tmp_path / "fallback", startup_script(),
                                              "0a1b2c3d4e5f")
    # Before the venv exists the shell answers alone, its output's chunks too, in the runner's own
    # writer's encoding (gcp_io.encode_reply: gzip, base64, chunks), which the installer reads.
    assert requests == ["PUT anti-demo/install-0a1b2c3d4e5f__err",
                        "PUT anti-demo/install-0a1b2c3d4e5f__o__0",
                        "PUT anti-demo/install-0a1b2c3d4e5f__n",
                        "PUT anti-demo/install-0a1b2c3d4e5f__status"]
    chunk = attributes.pop("install-0a1b2c3d4e5f__o__0")
    assert attributes == {"install-0a1b2c3d4e5f__err": "ANTI_DEMO_STAGE=inputs",
                          "install-0a1b2c3d4e5f__n": "1",
                          "install-0a1b2c3d4e5f__status": "done:22"}
    assert gcp_io.decode_reply([chunk]) == "ANTI_DEMO_EXIT=22\n"
    attributes["install-0a1b2c3d4e5f__o__0"] = chunk
    reply = channel(Api(attributes)).reply(VM, "install-0a1b2c3d4e5f", bound_seconds=1)
    assert (reply.status, reply.stdout, reply.stderr) == (
        22, "ANTI_DEMO_EXIT=22\n", "ANTI_DEMO_STAGE=inputs")
    # The venv's python could not publish (a runner file from before this install, say): the
    # script still answers, and says at which stage it stopped.
    requests, attributes = run_startup_script(tmp_path / "refused", startup_script(),
                                              "0a1b2c3d4e5f", publisher="#!/bin/sh\nexit 3\n")
    assert requests == ["PUT anti-demo/install-0a1b2c3d4e5f__err",
                        "PUT anti-demo/install-0a1b2c3d4e5f__status"]
    assert attributes == {"install-0a1b2c3d4e5f__err": "ANTI_DEMO_STAGE=inputs",
                          "install-0a1b2c3d4e5f__status": "publish_failed:22"}
    with pytest.raises(RunnerInstallError, match="with 'publish_failed:22' at stage inputs"):
        channel(Api(attributes)).reply(VM, "install-0a1b2c3d4e5f", bound_seconds=1)
    # A failed shell PUT cannot leave a done marker for a partial answer.
    requests, attributes = run_startup_script(
        tmp_path / "partial", startup_script(), "0a1b2c3d4e5f",
        environment={"FAKE_REFUSED_KEY": "install-0a1b2c3d4e5f__o__0"})
    assert requests[-1].endswith("__o__0")
    assert "install-0a1b2c3d4e5f__status" not in attributes


# --- The packages stage, run under sh -------------------------------------------------------------

#: The fake clock's start, in epoch seconds (`date +%s`), which `sleep` and `apt-get` move on.
START = 1_000
NONCE = "0a1b2c3d4e5f"
#: What the metadata server holds for an install: what the installer writes (`configure_runner`).
INSTALL_METADATA = {
    METADATA_KEYS["object"]: "runner/archive/round5-runner-test.tar.gz",
    METADATA_KEYS["sha256"]: "c" * 64, METADATA_KEYS["bucket"]: "lad-test-bucket",
    METADATA_KEYS["lane"]: "competitor", METADATA_KEYS["keep_trust"]: "",
    METADATA_KEYS["agent_unit"]: "W1VuaXRd", METADATA_KEYS["watcher_unit"]: "W1VuaXRd",
}
#: apt-get as the packages stage calls it: each call is recorded with its verb and its lock
#: timeout. A verb fails as many times as FAKE_APT_FAIL_<VERB> says (exit 100, with apt's words
#: for a lock a boot-time job holds, or $FAKE_STATE/apt-says), each failure taking FAKE_APT_SECONDS
#: of the fake clock, at most its lock timeout; then it succeeds, and a successful install makes
#: ensurepip importable.
FAKE_APT_GET = r"""#!/bin/sh
lock=
for word; do
  case "$word" in DPkg::Lock::Timeout=*) lock=${word#*=} ;; esac
done
case " $* " in
  *" update "*) verb=update; fails=${FAKE_APT_FAIL_UPDATE:-0} ;;
  *" install python3.12-venv "*) verb=install; fails=${FAKE_APT_FAIL_INSTALL:-0} ;;
  *) echo "unexpected: apt-get $*" >&2; exit 64 ;;
esac
echo "$verb lock=$lock" >> "$FAKE_STATE/apt-calls"
count=$(( $(cat "$FAKE_STATE/apt-$verb" 2>/dev/null || echo 0) + 1 ))
echo "$count" > "$FAKE_STATE/apt-$verb"
if [ "$count" -le "$fails" ]; then
  took=${FAKE_APT_SECONDS:-0}
  [ "$took" -le "$lock" ] || took=$lock
  echo $(( $(cat "$FAKE_STATE/now") + took )) > "$FAKE_STATE/now"
  if [ -f "$FAKE_STATE/apt-says" ]; then cat "$FAKE_STATE/apt-says" >&2; else
    held="It is held by process 4242 (packagekitd)"
    echo "E: Could not get lock /var/lib/apt/lists/lock. $held" >&2
    echo "E: Unable to lock directory /var/lib/apt/lists/" >&2
  fi
  exit 100
fi
[ "$verb" != install ] || : > "$FAKE_STATE/ensurepip"
"""
#: The commands the startup script runs on its way through the packages stage, none of them
#: touching this machine: systemctl knows no unit, cloud-init has finished, timeout runs its
#: command, and `date`, `sleep` and `apt-get` keep one clock in $FAKE_STATE/now, so the stage's
#: pauses and bound are seen without being waited. python3.12 imports ensurepip once apt-get has
#: installed python3.12-venv. python3 reads the VM's token at the download stage, which FAKE_CURL
#: refuses, so every install here stops there at the latest, its stderr the only words it said.
PACKAGES_FAKES = {
    "systemctl": '#!/bin/sh\n[ "$1" != cat ]\n',
    "cloud-init": "#!/bin/sh\nexit 0\n",
    "timeout": '#!/bin/sh\nshift\nexec "$@"\n',
    "date": '#!/bin/sh\ncat "$FAKE_STATE/now"\n',
    "sleep": ('#!/bin/sh\necho "$1" >> "$FAKE_STATE/slept"\n'
              'echo $(( $(cat "$FAKE_STATE/now") + $1 )) > "$FAKE_STATE/now"\n'),
    "python3.12": '#!/bin/sh\n[ -e "$FAKE_STATE/ensurepip" ]\n',
    "python3": ("#!/bin/sh\necho 'json.decoder.JSONDecodeError: Expecting value: line 1 column 1 "
                "(char 0)' >&2\nexit 1\n"),
    "apt-get": FAKE_APT_GET,
}
LOCK_HELD = ("E: Could not get lock /var/lib/apt/lists/lock. It is held by process 4242 "
             "(packagekitd) | E: Unable to lock directory /var/lib/apt/lists/")
#: Every POSIX shell here to run the startup script under: the VM's sh is dash (Ubuntu's), and this
#: machine's sh may be another (macOS's is bash).
SHELLS = sorted({path for path in (shutil.which("sh"), shutil.which("dash")) if path})


def lines_of(tmp_path: Path, name: str) -> list[str]:
    path = tmp_path / "state" / name
    return path.read_text(encoding="utf-8").splitlines() if path.exists() else []


def answer(tmp_path: Path, environment: Mapping[str, str], shell: str | None = None, *,
           fakes: Mapping[str, str] | None = None) -> tuple[dict[str, str], Any]:
    """The startup script's answer through the packages stage, and the reply the installer reads."""

    _, attributes = run_startup_script(tmp_path, startup_script(), NONCE,
                                       metadata=INSTALL_METADATA,
                                       fakes={**PACKAGES_FAKES, **(fakes or {})},
                                       environment=environment, shell=shell)
    return attributes, channel(Api(dict(attributes))).reply(VM, f"install-{NONCE}",
                                                            bound_seconds=1)


@pytest.mark.parametrize("shell", SHELLS, ids=lambda path: Path(path).name)
def test_a_failed_apt_get_is_made_again_after_a_pause_and_the_install_goes_on(
        tmp_path: Path, shell: str) -> None:
    # One runner's install failed at stage packages (2026-12-03): apt-get exited 100 while the
    # image's own boot-time apt jobs ran, and the other runner, same image, same minute, passed.
    # Here apt-get update fails twice so, then answers.
    _, reply = answer(tmp_path, {"FAKE_APT_FAIL_UPDATE": "2"}, shell)
    assert lines_of(tmp_path, "apt-calls") == [
        "update lock=420", "update lock=420", "update lock=420", "install lock=420"]
    assert lines_of(tmp_path, "slept") == ["20", "40"]  # a longer pause each time
    # Past the packages stage: this install stops at the download (the token FAKE_CURL refuses),
    # and says so in its own words, with nothing of apt's that it got past.
    assert reply.status == 1 and reply.stderr.endswith("ANTI_DEMO_STAGE=download")
    assert "ANTI_DEMO_FAILED=" not in reply.stdout
    assert reply.stdout.splitlines()[-2:] == [
        "ANTI_DEMO_TAIL=json.decoder.JSONDecodeError: Expecting value: line 1 column 1 (char 0)",
        "ANTI_DEMO_EXIT=1"]
    # Each failed attempt's words stay in the install log, as the one attempt's used to.
    assert (tmp_path / "install.log").read_text(encoding="utf-8").count("Could not get lock") == 2


@pytest.mark.skipif(shutil.which("sh") is None, reason="needs sh")
@pytest.mark.parametrize(("failing", "calls", "command"), [
    # The fifth attempt has 400 s of the stage's 600 left, the pauses having taken 200.
    ("FAKE_APT_FAIL_UPDATE", ["update lock=420"] * 4 + ["update lock=400"], "apt-get update"),
    # A failed install refreshes the lists again before it is made again.
    ("FAKE_APT_FAIL_INSTALL", ["update lock=420", "install lock=420"] * 4
     + ["update lock=400", "install lock=400"], "apt-get install python3.12-venv"),
])
def test_apt_get_failing_every_time_stops_the_install_with_what_apt_said(
        tmp_path: Path, failing: str, calls: list[str], command: str) -> None:
    def boot(vm: BootingVm) -> None:
        _, attributes = run_startup_script(
            tmp_path, vm.metadata["startup-script"], vm.metadata[METADATA_KEYS["nonce"]],
            metadata=vm.metadata, fakes=PACKAGES_FAKES, environment={failing: "99"})
        vm.attributes.update(attributes)

    with pytest.raises(RunnerInstallError) as failed:
        install(BootingVm(boot), Clock())
    assert str(failed.value) == (
        f"Round 5 runner {VM}'s install failed at stage packages: {command} failed on attempt 5 "
        f"of 5 (exit 100): {LOCK_HELD}")
    assert lines_of(tmp_path, "apt-calls") == calls
    assert lines_of(tmp_path, "slept") == ["20", "40", "60", "80"]


@pytest.mark.parametrize("shell", SHELLS, ids=lambda path: Path(path).name)
def test_the_packages_stage_never_runs_past_its_bound(tmp_path: Path, shell: str) -> None:
    # Each failed apt-get takes 250 s of the fake clock, at most the lock timeout it was given:
    # every command gets what is left of the stage's 600 s (at most 420), and a pause that would
    # end past the bound is not taken, so the third attempt is the last.
    _, reply = answer(tmp_path, {"FAKE_APT_FAIL_UPDATE": "99", "FAKE_APT_SECONDS": "250"}, shell)
    assert lines_of(tmp_path, "apt-calls") == ["update lock=420", "update lock=330",
                                               "update lock=40"]
    assert lines_of(tmp_path, "slept") == ["20", "40"]
    assert lines_of(tmp_path, "now") == [str(START + installer.APT_BOUND_SECONDS)]
    assert reply.status == 100 and reply.stderr.endswith("ANTI_DEMO_STAGE=packages")
    assert failure_said(reply.stdout) == (
        "apt-get update failed on attempt 3 of 5 (exit 100), too little of the stage's 600 s "
        f"left to try again: {LOCK_HELD}")


@pytest.mark.skipif(shutil.which("sh") is None, reason="needs sh")
def test_a_failed_installs_answer_stays_inside_guest_attributes_limits(tmp_path: Path) -> None:
    # apt-get saying more than the answer carries: long lines, bytes outside printable ASCII, a
    # control character. The answer keeps its last lines, each cut, in ASCII alone, in the
    # runner's own chunks and their count, every key one segment and every value inside its
    # bound; the installer's error quotes the end of it.
    noisy = "".join(f"W: line {index} " + "x" * 400 + " é…\x07\n" for index in range(40))
    (tmp_path / "state").mkdir(parents=True)
    (tmp_path / "state" / "apt-says").write_text(noisy, encoding="utf-8")
    attributes, reply = answer(tmp_path, {"FAKE_APT_FAIL_UPDATE": "99"})
    assert all(installer.GUEST_KEY.fullmatch(key) for key in attributes)
    chunks = [value for key, value in attributes.items() if "__o__" in key]
    assert 0 < len(chunks) == int(attributes[f"install-{NONCE}__n"]) <= installer.REPLY_MAX_CHUNKS
    assert all(len(chunk) <= installer.REPLY_CHUNK_CHARS for chunk in chunks)
    assert len(attributes[f"install-{NONCE}__err"]) <= 200
    tail = [line.removeprefix("ANTI_DEMO_TAIL=") for line in reply.stdout.splitlines()
            if line.startswith("ANTI_DEMO_TAIL=")]
    assert len(tail) == installer.FAILURE_TAIL_LINES
    assert tail[-1].startswith("W: line 39 ") and tail[0].startswith("W: line 28 ")
    assert all(len(line) <= installer.FAILURE_TAIL_CHARS and line.isascii()
               and line.isprintable() for line in tail)
    said = failure_said(reply.stdout)
    assert said.startswith("apt-get update failed on attempt 5 of 5 (exit 100): ...")
    assert len(said) <= len("apt-get update failed on attempt 5 of 5 (exit 100): ...") + (
        installer.FAILURE_QUOTE_CHARS)


@pytest.mark.skipif(shutil.which("sh") is None, reason="needs sh")
def test_an_answer_too_large_for_guest_attributes_carries_no_chunk_and_still_its_stage(
        tmp_path: Path) -> None:
    # The shell refuses to cut its answer as the runner's writer does (gcp_io.publish_reply): an
    # output past the chunks it may send (an old unit's MainPID read as 60,000 random characters,
    # here) is not sent at all, and the answer still names the stage it stopped at.
    (tmp_path / "state").mkdir(parents=True)
    (tmp_path / "state" / "main-pid").write_text(random.Random(7).randbytes(30_000).hex(),
                                                 encoding="utf-8")
    systemctl = '#!/bin/sh\nif [ "$1" = show ]; then cat "$FAKE_STATE/main-pid"; fi\n'
    attributes, reply = answer(tmp_path, {"FAKE_APT_FAIL_UPDATE": "99"},
                               fakes={"systemctl": systemctl})
    assert not [key for key in attributes if "__o__" in key]
    assert attributes[f"install-{NONCE}__n"] == "0"
    assert attributes[f"install-{NONCE}__status"] == "done:100"
    assert (reply.status, reply.stdout) == (100, "")
    assert reply.stderr.endswith("ANTI_DEMO_STAGE=packages")


def test_the_installers_wait_outlasts_everything_the_startup_script_bounds() -> None:
    # A first install runs the packages stage's apt-get and all three pip attempts: the VM cannot
    # outlast the installer's wait for its answer by its own bounds, with two minutes and more
    # left for the boot and the steps no bound covers. The apt-get attempts and their pauses fit
    # the stage's bound too, so the bound, not the count, is what stops a slow one.
    script = startup_script()
    assert 'until timeout 300 "$STAGE_ROOT/venv/bin/pip"' in script
    assert '[ "$attempt" -lt 3 ]' in script and "sleep $((attempt * 5))" in script  # 5 + 10 s
    bounded = (installer.CLOUD_INIT_WAIT_SECONDS + installer.APT_BOUND_SECONDS
               + 3 * installer.PIP_ATTEMPT_SECONDS + 5 + 10 + installer.ATTESTATION_WAIT_SECONDS)
    assert bounded == 1905 and installer.INSTALL_BOUND_SECONDS - bounded >= 120
    pauses = installer.APT_RETRY_SECONDS * sum(range(1, installer.APT_ATTEMPTS))
    assert pauses == 200 < installer.APT_BOUND_SECONDS
    assert installer.APT_SECONDS <= installer.APT_BOUND_SECONDS


@pytest.mark.parametrize(("stdout", "said"), [
    ("OLD_PID=0\nANTI_DEMO_EXIT=22\n", ""),
    ("ANTI_DEMO_TAIL=sha256sum: WARNING: 1 computed checksum did NOT match\nANTI_DEMO_EXIT=1\n",
     "sha256sum: WARNING: 1 computed checksum did NOT match"),
    ("ANTI_DEMO_FAILED=apt-get update failed on attempt 5 of 5 (exit 124)\nANTI_DEMO_EXIT=124\n",
     "apt-get update failed on attempt 5 of 5 (exit 124)"),
    ("ANTI_DEMO_FAILED=apt-get update failed on attempt 2 of 5 (exit 100)\n"
     "ANTI_DEMO_TAIL=E: one\nANTI_DEMO_TAIL=  \nANTI_DEMO_TAIL=E: two\nANTI_DEMO_EXIT=100\n",
     "apt-get update failed on attempt 2 of 5 (exit 100): E: one | E: two"),
])
def test_what_a_failed_install_said_is_its_failed_command_then_its_last_lines(
        stdout: str, said: str) -> None:
    assert failure_said(stdout) == said
    long = "".join(f"ANTI_DEMO_TAIL={index:03d} " + "y" * 150 + "\n" for index in range(12))
    quoted = failure_said(long)
    assert quoted.startswith("...") and quoted.endswith("011 " + "y" * 150)
    assert len(quoted) == 3 + installer.FAILURE_QUOTE_CHARS


def test_the_runner_archive_goes_up_through_the_clients_own_upload() -> None:
    # It was sent once, around the client, so a single throttled or dropped upload stopped the
    # install; through the client it is retried as every write is, and waited out when throttled.
    uploads: list[tuple[str, str, bytes, str]] = []

    class Storage:
        def upload_object(self, bucket: str, name: str, data: bytes, *,
                          content_type: str) -> dict[str, Any]:
            uploads.append((bucket, name, data, content_type))
            return {"name": name}

    name, digest = installer.ensure_archive(Storage(), bucket="lad-test-bucket",  # type: ignore[arg-type]
                                            prefix="runner/archive",
                                            exists=lambda *_: False)
    assert uploads == [("lad-test-bucket", name, runner_archive(), "application/gzip")]
    assert name == archive_object_name("runner/archive", digest)


# --- The install, end to end over a booting VM ----------------------------------------------------


class Clock:
    def __init__(self) -> None:
        self.now = 0.0
        self.slept: list[float] = []

    def __call__(self) -> float:
        return self.now

    def sleep(self, seconds: float) -> None:
        self.slept.append(seconds)
        self.now += seconds


class BootingVm(Api):
    """Compute for one runner VM whose reset boots it: `boot` plays the startup script against
    the metadata the installer wrote. `later` holds what the n-th guest-attribute read finds new
    (the watcher attesting a little after the startup script answered)."""

    def __init__(self, boot: Any, *, later: dict[int, dict[str, str]] | None = None) -> None:
        super().__init__()
        self.boot = boot
        self.later = dict(later or {})
        self.reads = 0

    def compute_instance_path(self, zone: str, name: str) -> str:
        return f"projects/{PROJECT}/zones/{zone}/instances/{name}"

    def request(self, method: str, url: str, body: Any = None) -> Response:
        assert method == "POST" and url.endswith(f"/instances/{VM}/setMetadata")
        self.metadata.update({item["key"]: item["value"] for item in body["items"]})
        return Response(200, {"name": "op-metadata"}, {})

    def reset_instance(self, zone: str, name: str) -> dict[str, Any]:
        self.boot(self)
        return {"name": "op-reset"}

    def guest_attributes(self, zone: str, name: str, namespace: str, *,
                         timeout: float) -> dict[str, str]:
        self.reads += 1
        self.attributes.update(self.later.pop(self.reads, {}))
        return super().guest_attributes(zone, name, namespace, timeout=timeout)


def attestation(gcp_sha256: str, boot_id: str = "boot-2") -> dict[str, str]:
    """What the runner's watcher writes as it starts (gcp_runner.watch), under its own keys."""

    return {gcp_io.WATCHER_READY_KEY: f"{boot_id}:4243", gcp_io.WATCHER_GCP_KEY: gcp_sha256}


def proved(vm: BootingVm) -> None:
    """The startup script's answer for an install that proved everything, published the way its
    `--publish-reply` does (the runner's own writer)."""

    harness, gcp = runner_harness_sha256(), gcp_runner.gcp_runner_sha256()
    assets = {**runner_asset_sha256s(), **gcp_asset_sha256s()}
    stdout = "\n".join([
        "OLD_PID=0", f"ARCHIVE={'c' * 64}", "VENV=rebuilt", "TRUST_BUNDLE=rebuilt",
        *(f"ASSET={name}:{digest}" for name, digest in assets.items()),
        f"HARNESS={harness}", f"GCP={gcp}", f"TRUST={'b' * 64}", "NEW_PID=4242",
        "NEW_PROCESS_BOOT=boot-2", f"LOADED_HARNESS={harness}", f"LOADED_GCP={gcp}",
        "INSTALL=ok", "ANTI_DEMO_EXIT=0", ""])
    nonce = vm.metadata[METADATA_KEYS["nonce"]]
    gcp_io.publish_reply(f"install-{nonce}", 0, stdout, "", write=vm.attributes.__setitem__)


def install(vm: BootingVm, clock: Clock) -> Any:
    (_, target) = runner_targets(OUTPUTS, project=PROJECT, region="us-west1")
    return configure_runner(
        vm, channel(vm, clock=clock),  # type: ignore[arg-type]
        target, bucket="lad-test-bucket",
        archive_object="runner/archive/round5-runner-test.tar.gz", archive_sha256="c" * 64,
        expected_harness_sha256=runner_harness_sha256())


def test_an_install_proves_the_watcher_runs_the_google_files_it_installed() -> None:
    current = gcp_runner.gcp_runner_sha256()

    def boot(vm: BootingVm) -> None:
        proved(vm)
        vm.attributes.update(attestation(current))

    vm = BootingVm(boot)
    done = install(vm, Clock())
    assert (done.vm_name, done.pid, done.process_boot_id, done.trust_bundle_sha256) == (
        VM, 4242, "boot-2", "b" * 64)
    assert vm.metadata["startup-script"] == startup_script()
    nonce = vm.metadata[METADATA_KEYS["nonce"]]
    assert f"install-{nonce}__status" in vm.attributes and vm.reads == 2
    # An attestation from before the reset names the old files: the new watcher's is waited for.
    stale = BootingVm(proved, later={3: attestation(current)})
    stale.attributes.update(attestation("0" * 64, boot_id="boot-1"))
    clock = Clock()
    assert install(stale, clock).pid == 4242 and stale.reads == 3
    assert clock.slept == [6.0, 6.0]  # reply and subsequent attestation share one VM budget
    # No watcher, or one still running other files, fails the install once the bound passes.
    clock = Clock()
    with pytest.raises(RunnerInstallError, match="watcher did not attest"):
        install(BootingVm(proved), clock)
    assert clock.now >= installer.WATCHER_ATTESTATION_BOUND_SECONDS
    old = BootingVm(proved)
    old.attributes.update(attestation("0" * 64, boot_id="boot-1"))
    with pytest.raises(RunnerInstallError, match="attests other Google files"):
        install(old, Clock())


@pytest.mark.parametrize("failed", ["op-metadata", "op-reset"])
def test_install_does_not_proceed_past_an_unproved_operation(failed: str) -> None:
    booted: list[str] = []

    class Unconfirmed(BootingVm):
        def wait_compute_operation(self, operation: dict[str, Any], *,
                                   bound_seconds: float) -> tuple[str, Any]:
            return ("Timeout" if operation["name"] == failed else "Succeeded"), {}

    vm = Unconfirmed(lambda _: booted.append(VM))
    with pytest.raises(RunnerTimeoutError, match="operation: Timeout"):
        install(vm, Clock())
    assert booted == ([] if failed == "op-metadata" else [VM])
    assert vm.reads == 0


@pytest.mark.skipif(shutil.which("sh") is None, reason="needs sh")
def test_an_install_that_fails_on_the_vm_names_its_stage_through_the_script_itself(
        tmp_path: Path) -> None:
    def boot(vm: BootingVm) -> None:
        _, attributes = run_startup_script(tmp_path, vm.metadata["startup-script"],
                                           vm.metadata[METADATA_KEYS["nonce"]])
        vm.attributes.update(attributes)

    with pytest.raises(RunnerInstallError, match="install failed at stage inputs"):
        install(BootingVm(boot), Clock())


# --- Compute throttling the reads ----------------------------------------------------------------


class Throttling(Api):
    """Compute answering guest-attribute reads in turn: a mapping is what that read finds new,
    an exception is what `GcpClient.guest_attributes` raises on its one attempt."""

    def __init__(self, *answers: dict[str, str] | Exception) -> None:
        super().__init__()
        self.answers = list(answers)
        self.reads = 0

    def guest_attributes(self, zone: str, name: str, namespace: str, *,
                         timeout: float) -> dict[str, str]:
        self.reads += 1
        if self.answers:
            answer = self.answers.pop(0)
            if isinstance(answer, Exception):
                raise answer
            self.attributes.update(answer)
        return super().guest_attributes(zone, name, namespace, timeout=timeout)


def throttled() -> GcpError:
    return GcpError(f"VM {VM}'s guest attributes could not be read: RESOURCE_EXHAUSTED: Quota "
                    "exceeded", status=429, code="RESOURCE_EXHAUSTED")


def test_a_throttled_read_is_not_yet_and_the_wait_goes_on_within_its_bound() -> None:
    answer: dict[str, str] = {}
    gcp_io.publish_reply("gate-0a1b2c3d4e5f", 0, '{"committed": true}', "",
                         write=answer.__setitem__)
    api = Throttling(throttled(), throttled(), {}, answer)
    clock, lines = Clock(), []
    reader = channel(api, clock=clock, report=lines.append)
    reply = reader.reply(VM, "gate-0a1b2c3d4e5f", bound_seconds=120)
    assert (reply.status, reply.stdout) == (0, '{"committed": true}')
    # 10 s after each throttled read; ten a minute again once a read goes through.
    assert clock.slept == [THROTTLED_POLL_SECONDS, THROTTLED_POLL_SECONDS, 6.0]
    assert len(lines) == 1 and "HTTP 429" in lines[0] and VM in lines[0]
    # The watcher's attestation is waited for the same way.
    attesting = Throttling(throttled(), attestation(gcp_runner_sha256()))
    clock = Clock()
    reader = channel(attesting, clock=clock, report=lines.append)
    assert reader.watcher_attested(VM, gcp_runner_sha256(), bound_seconds=60) == "boot-2:4243"
    assert clock.slept == [THROTTLED_POLL_SECONDS]


def test_throttling_that_outlasts_the_bound_fails_saying_so_and_other_errors_fail_at_once() -> None:
    still = Throttling(*(throttled() for _ in range(10)))
    clock, lines = Clock(), []
    reader = channel(still, clock=clock, report=lines.append)
    with pytest.raises(RunnerTimeoutError,
                       match=r"no answer to gate-0a1b2c3d4e5f within 30 s \(Compute throttled"):
        reader.reply(VM, "gate-0a1b2c3d4e5f", bound_seconds=30)
    assert still.reads == 3 and clock() == 30.0  # no time for a fourth HTTP request
    with pytest.raises(RunnerTimeoutError, match=r"watcher did not attest \(Compute throttled"):
        reader.watcher_attested(VM, gcp_runner_sha256(), bound_seconds=20)
    assert len(lines) == 1  # once per VM, however long the throttling lasts
    refused = Throttling(GcpError(f"VM {VM}'s guest attributes could not be read: "
                                  "PERMISSION_DENIED: no", status=403, code="PERMISSION_DENIED"))
    with pytest.raises(GcpError, match="PERMISSION_DENIED"):
        channel(refused).reply(VM, "gate-0a1b2c3d4e5f", bound_seconds=30)
    assert refused.reads == 1


def test_one_paced_transport_attempt_per_read_with_only_the_remaining_timeout() -> None:
    clock = Clock()
    answer: dict[str, str] = {}
    gcp_io.publish_reply("gate-test", 0, "ok", "", write=answer.__setitem__)
    items = [{"key": key, "value": value} for key, value in answer.items()]
    replies = iter([Response(429, None, {"Retry-After": "13"}), Response(503, None, {}),
                    TimeoutError(), Response(404, None, {}),
                    Response(200, {"queryValue": {"items": items}}, {})])
    sent: list[tuple[float, float]] = []

    def transport(_method: str, url: str, _headers: Mapping[str, str], _data: bytes | None,
                  timeout: float) -> Response:
        assert "getGuestAttributes" in url
        sent.append((clock(), timeout))
        reply = next(replies)
        if isinstance(reply, Exception):
            raise reply
        return reply

    api = GcpClient(PROJECT, token_source=lambda: AccessToken("test"), transport=transport,
                    clock=clock, sleep=lambda _: pytest.fail("unexpected HTTP retry"),
                    throttle_waits=(30.0, 60.0))
    reader = RunnerChannel(api, zone=ZONE, clock=clock, sleep=clock.sleep, poll_seconds=0.1,
                           read_budget=installer.GuestReadBudget())
    assert reader.reply(VM, "gate-test", bound_seconds=36).stdout == "ok"
    assert sent == [(0, READ_TIMEOUT_SECONDS), (13, READ_TIMEOUT_SECONDS), (23, 13), (29, 7),
                    (35, 1)]
    assert clock.slept == [13, 10, 6, 6]


@pytest.mark.parametrize("bound", [3, 8, 10, 68])
def test_a_slow_mint_cannot_spend_a_guest_slot_early_or_send_after_the_deadline(
        bound: int) -> None:
    clock = Clock()
    sent: list[tuple[float, float]] = []

    def mint() -> AccessToken:
        clock.sleep(8)
        return AccessToken("test")

    def transport(_method: str, _url: str, _headers: Mapping[str, str], _data: bytes | None,
                  timeout: float) -> Response:
        sent.append((clock(), timeout))
        return Response(404, None, {})

    api = GcpClient(PROJECT, token_source=mint, transport=transport, clock=clock)
    reader = RunnerChannel(api, zone=ZONE, clock=clock, sleep=clock.sleep,
                           read_budget=installer.GuestReadBudget())
    with pytest.raises(RunnerTimeoutError, match="no answer"):
        reader.reply(VM, "gate-test", bound_seconds=bound)
    # Previously sent at 8, 8, 14, ...: eleven reads in the minute starting at the first send.
    assert sent == [(t, min(READ_TIMEOUT_SECONDS, bound - t)) for t in range(8, bound, 6)]
    assert clock() == max(bound, 8)


def test_a_slow_401_remint_also_paces_the_next_read_from_the_actual_send() -> None:
    clock = Clock()
    tokens = iter(("old", "new"))
    sent: list[tuple[float, str]] = []

    def mint() -> AccessToken:
        token = next(tokens)
        if token == "new":
            clock.sleep(8)
        return AccessToken(token)

    def transport(_method: str, _url: str, headers: Mapping[str, str], _data: bytes | None,
                  timeout: float) -> Response:
        sent.append((clock(), headers["Authorization"]))
        if len(sent) == 1:
            return Response(401, None, {})
        verdict = "gate-old" if len(sent) == 2 else "gate-test"
        item = {"key": installer.GATE_REPLY_KEY, "value": verdict + ':{"committed":true}'}
        return Response(200, {"queryValue": {"items": [item]}}, {})

    api = GcpClient(PROJECT, token_source=mint, transport=transport, clock=clock)
    reader = RunnerChannel(api, zone=ZONE, clock=clock, sleep=clock.sleep,
                           read_budget=installer.GuestReadBudget())
    assert reader.reply(VM, "gate-test", bound_seconds=30).stdout == '{"committed":true}'
    assert [auth for _, auth in sent] == ["Bearer old", "Bearer new", "Bearer new"]
    assert sent[1][0] >= 8 and sent[2][0] == sent[1][0] + 6


@pytest.mark.parametrize("cancel", [False, True])
def test_a_failed_or_cancelled_mint_spends_no_guest_read(cancel: bool) -> None:
    clock, stop = Clock(), threading.Event()
    budget = installer.GuestReadBudget()

    def mint() -> AccessToken:
        if not cancel:
            raise GcpError("no token")
        stop.set()
        return AccessToken("test")

    client = GcpClient(PROJECT, token_source=mint, clock=clock,
                       transport=lambda *_: pytest.fail("unexpected send"))
    reader = RunnerChannel(client, zone=ZONE, clock=clock, sleep=clock.sleep, read_budget=budget)
    with pytest.raises(CancelledError if cancel else GcpError):
        reader.reply(VM, "gate-old", bound_seconds=30, cancel_event=stop)
    assert budget.reserve((PROJECT, ZONE, VM), clock(), 6) == 0
    assert clock.slept == []


def test_a_snapshot_arriving_after_the_deadline_cannot_pass_the_gate() -> None:
    class Late(Api):
        def guest_attributes(self, zone: str, name: str, namespace: str, *,
                             timeout: float) -> dict[str, str]:
            assert timeout == 3
            self.clock.sleep(4)
            return super().guest_attributes(zone, name, namespace, timeout=timeout)

    api = Late()
    api.answer({"id": "gate-test"}, '{"committed":true,"refused":false}')
    with pytest.raises(RunnerTimeoutError):
        channel(api).reply(VM, "gate-test", bound_seconds=3)
    assert api.clock.slept == [4]


def test_watcher_checks_and_replies_share_the_budget_across_channels_per_vm(
        monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setattr(installer._GUEST_READS, "_next", {})
    clock, first, second = Clock(), Throttling(), Throttling()
    readers = [RunnerChannel(api, zone=ZONE, clock=clock, sleep=clock.sleep)  # type: ignore[arg-type]
               for api in (first, second)]
    assert readers[0].watcher_ready(VM) is None
    assert readers[1].watcher_ready("runner-0") is None
    assert clock() == 0.0  # parallel VMs do not spend each other's slots
    with pytest.raises(RunnerTimeoutError):
        readers[1].reply(VM, "no-answer", bound_seconds=4.5)
    assert clock() == 4.5 and second.reads == 1  # no new read at or after the deadline
    for turn in range(9):
        readers[turn % 2].attributes(VM)
    assert clock() == 54.0 and first.reads + second.reads == 11  # 10 on VM and one on runner-0
    with pytest.raises(RunnerTimeoutError):
        readers[0].reply(VM, "still-waiting", bound_seconds=6)
    assert clock() == 60.0 and first.reads + second.reads == 11


def test_throttle_outlives_a_short_wait_and_the_next_channel_observes_it() -> None:
    api = Throttling(GcpError("wait", status=429, retry_after=18),
                     {"watcher__ready": "boot:101"})
    with pytest.raises(RunnerTimeoutError):
        channel(api).reply(VM, "no-answer", bound_seconds=2.5)
    assert api.clock() == 2.5 and api.reads == 1
    assert channel(api).watcher_ready(VM) == "boot:101"
    assert api.clock() == 18 and api.reads == 2


def test_a_rejected_token_gets_one_paced_remint_not_endless_retries() -> None:
    api = Throttling(GcpError("expired", status=401), GcpError("unauthorized", status=401))
    with pytest.raises(GcpError, match="unauthorized"):
        channel(api).reply(VM, "no-answer", bound_seconds=120)
    assert api.reads == 2 and api.clock.slept == [6]
