"""A Databricks read is asked again when the network, or the control plane, is all that failed it.

2026-12-03, a fresh AWS install. This laptop lost name lookups for about six minutes, and the first
thing that cost was one read of a Lakebase role: the Databricks CLI gave up on it after its own
60 s of inactivity, and setup stopped half an hour in on that one read, which answered in a second
when it was asked again later. The installer asked nothing again but a Terraform step.

So a read made through `_databricks_api_optional`, or through `_databricks_api` with GET, is asked
again after the pauses a Terraform step waits out (`lifecycle.NETWORK_RETRY_SECONDS`) for as long
as it fails for a reason asking again can cure. A "not found" is still an answer, a refusal still
raises at once, and a write is never asked again: one that timed out may have been applied. Nor is
a read against a workspace the platform says is gone (`databricks_workspace_liveness`): a reaped
installation's reads report as fast as before, while a read through a dropped network waits.
"""

from __future__ import annotations

import json
import subprocess
from collections.abc import Callable
from typing import Any

import pytest

from server import lifecycle

PATH = "/api/2.0/postgres/projects/example-r2/branches/production/roles/app-example"
URL = f"https://workspace.example{PATH}"
#: The host `_databricks_profile_host` answers for the profile "profile", as faked below.
HOST = "https://profile.example"
INACTIVE = f'Error: Get "{URL}": request timed out after 1m0s of inactivity'
NO_HOST = f'Error: Get "{URL}": dial tcp: lookup workspace.example: no such host'
NO_ROUTE = f'Error: Get "{URL}": dial tcp: lookup workspace.example: i/o timeout'
REFUSED = "Error: PERMISSION_DENIED: the caller may not read this role"
NOT_FOUND = "Error: RESOURCE_DOES_NOT_EXIST: Role app-example does not exist"
ROLE = '{"name": "projects/example-r2/branches/production/roles/app-example"}'
SECRET = "not-a-real-credential-value"
WAIT = "then the Databricks read again"


def optional_read() -> Any:
    return lifecycle._databricks_api_optional("profile", PATH)


def get_read() -> Any:
    return lifecycle._databricks_api("profile", "get", PATH)


READS = [pytest.param(optional_read, id="optional"), pytest.param(get_read, id="get")]


class Liveness:
    """`databricks_workspace_liveness`, faked: answers `state` (or raises it) for every host."""

    def __init__(self) -> None:
        self.state: str | BaseException = lifecycle.WORKSPACE_UNVERIFIED
        self.asked: list[str] = []

    def __call__(self, host: str, **_: Any) -> tuple[str, str]:
        self.asked.append(host)
        if isinstance(self.state, BaseException):
            raise self.state
        return self.state, "faked"


@pytest.fixture(autouse=True)
def liveness(monkeypatch) -> Liveness:
    """Every test reads a workspace that is not known gone, unless it says otherwise, and none
    may reach a real name lookup or HTTPS request: one that does fails."""

    fake = Liveness()
    monkeypatch.setattr(lifecycle, "databricks_workspace_liveness", fake)
    monkeypatch.setattr(lifecycle, "_databricks_profile_host", lambda profile: f"https://{profile}.example")

    def refuse(*_: Any, **__: Any) -> Any:
        pytest.fail("a test reached a real network lookup")

    monkeypatch.setattr(lifecycle.socket, "getaddrinfo", refuse)
    monkeypatch.setattr(lifecycle.urllib.request, "urlopen", refuse)
    return fake


class Cli:
    """The Databricks CLI as `subprocess.run` reaches it, and `time.sleep`, faked. Each call takes
    the next answer: a failure's own `Error:` line, the JSON it prints, or what it raises."""

    def __init__(self, monkeypatch, *answers: str | BaseException) -> None:
        self.answers = list(answers)
        self.calls: list[list[str]] = []
        self.slept: list[float] = []
        monkeypatch.setattr(lifecycle.subprocess, "run", self.run)
        monkeypatch.setattr(lifecycle.time, "sleep", self.slept.append)

    def run(self, arguments: list[str], **_: Any) -> subprocess.CompletedProcess[str]:
        self.calls.append(list(arguments))
        assert self.answers, "the CLI was asked once more than scripted"
        answer = self.answers.pop(0)
        if isinstance(answer, BaseException):
            raise answer
        if answer.startswith("Error:"):
            return subprocess.CompletedProcess(arguments, 1, stdout="", stderr=answer)
        return subprocess.CompletedProcess(arguments, 0, stdout=answer, stderr="")


def test_a_read_that_stalls_once_is_asked_again_after_the_first_pause(
    monkeypatch, capsys, liveness,
) -> None:
    cli = Cli(monkeypatch, INACTIVE, ROLE)

    assert lifecycle._databricks_api_optional("profile", PATH) == json.loads(ROLE)

    assert len(cli.calls) == 2 and cli.calls[0] == cli.calls[1]
    assert cli.slept == [30.0] and liveness.asked == [HOST]
    assert capsys.readouterr().out == f"WAIT  30s for the network, {WAIT}: {INACTIVE}\n"


def test_the_read_that_stopped_the_install_answers_on_its_fifth_attempt(
    monkeypatch, capsys, liveness,
) -> None:
    # One inactivity timeout, then three name lookups that fail, and the network is back: asked
    # again after 30, 60, 120 and 240 s, as a Terraform step would have been.
    cli = Cli(monkeypatch, INACTIVE, NO_HOST, NO_HOST, NO_HOST, ROLE)

    assert lifecycle._databricks_api_optional("profile", PATH) == json.loads(ROLE)

    assert len(cli.calls) == 5 and liveness.asked == [HOST] * 4
    assert cli.slept == list(lifecycle.NETWORK_RETRY_SECONDS[:4]) == [30.0, 60.0, 120.0, 240.0]
    assert capsys.readouterr().out.count(WAIT) == 4


def test_a_read_that_fails_on_every_attempt_raises_the_last_failure(monkeypatch, liveness) -> None:
    last = f'Error: Get "{URL}": request timed out after 1m0s of inactivity, the last time'
    cli = Cli(monkeypatch, INACTIVE, NO_HOST, NO_HOST, NO_HOST, NO_HOST, last)

    with pytest.raises(RuntimeError) as failure:
        lifecycle._databricks_api_optional("profile", PATH)

    # As it would have raised with no retry at all: the same type and the same words.
    assert type(failure.value) is RuntimeError and str(failure.value) == last
    assert len(cli.calls) == len(lifecycle.NETWORK_RETRY_SECONDS) + 1 == 6
    assert cli.slept == list(lifecycle.NETWORK_RETRY_SECONDS) == [30.0, 60.0, 120.0, 240.0, 300.0]
    assert liveness.asked == [HOST] * 5


def test_not_found_is_still_an_answer_after_one_attempt(monkeypatch, liveness) -> None:
    cli = Cli(monkeypatch, NOT_FOUND)

    assert lifecycle._databricks_api_optional("profile", PATH) is None

    assert len(cli.calls) == 1 and cli.slept == [] and liveness.asked == []


def test_a_refusal_raises_at_once(monkeypatch, capsys, liveness) -> None:
    cli = Cli(monkeypatch, REFUSED)

    with pytest.raises(RuntimeError) as failure:
        lifecycle._databricks_api_optional("profile", PATH)

    assert str(failure.value) == REFUSED
    assert len(cli.calls) == 1 and cli.slept == [] and capsys.readouterr().out == ""
    assert liveness.asked == []


@pytest.mark.parametrize("lost", [NO_HOST, NO_ROUTE], ids=["no-such-host", "i-o-timeout"])
def test_a_lost_network_is_asked_again(monkeypatch, liveness, lost: str) -> None:
    cli = Cli(monkeypatch, lost, ROLE)

    assert lifecycle._databricks_api_optional("profile", PATH) == json.loads(ROLE)

    assert len(cli.calls) == 2 and cli.slept == [30.0] and liveness.asked == [HOST]


def test_a_cli_that_outlives_its_timeout_is_asked_again(monkeypatch, liveness) -> None:
    cli = Cli(monkeypatch, subprocess.TimeoutExpired(["databricks"], 120), ROLE)

    assert lifecycle._databricks_api_optional("profile", PATH) == json.loads(ROLE)

    assert len(cli.calls) == 2 and cli.slept == [30.0] and liveness.asked == [HOST]


def test_a_cli_that_never_answers_says_so_after_the_last_attempt(monkeypatch, liveness) -> None:
    attempts = len(lifecycle.NETWORK_RETRY_SECONDS) + 1
    cli = Cli(monkeypatch, *[subprocess.TimeoutExpired(["databricks"], 120)] * attempts)

    with pytest.raises(RuntimeError) as failure:
        lifecycle._databricks_api_optional("profile", PATH)

    assert str(failure.value) == f"A Databricks API lookup of {PATH} did not answer within 120s"
    # Not chained to the command's own error, whose captured output is unredacted.
    assert failure.value.__cause__ is None and failure.value.__suppress_context__
    assert len(cli.calls) == attempts and cli.slept == list(lifecycle.NETWORK_RETRY_SECONDS)
    assert liveness.asked == [HOST] * 5


@pytest.mark.parametrize("method", ["get", "GET"])
def test_a_get_that_stalls_once_is_asked_again(monkeypatch, liveness, method: str) -> None:
    cli = Cli(monkeypatch, INACTIVE, ROLE)

    assert lifecycle._databricks_api("profile", method, PATH) == json.loads(ROLE)

    assert [call[:3] for call in cli.calls] == [["databricks", "api", "get"]] * 2
    assert cli.slept == [30.0] and liveness.asked == [HOST]


@pytest.mark.parametrize("method", ["post", "POST", "patch", "PUT", "delete"])
def test_a_write_that_stalls_is_never_asked_again(
    monkeypatch, capsys, liveness, method: str,
) -> None:
    # It may have been applied before the CLI gave up on its answer.
    cli = Cli(monkeypatch, INACTIVE)

    with pytest.raises(RuntimeError) as failure:
        lifecycle._databricks_api("profile", method, PATH, body={"spec": {}})

    assert str(failure.value) == INACTIVE
    assert len(cli.calls) == 1 and cli.slept == [] and capsys.readouterr().out == ""
    assert liveness.asked == []


@pytest.mark.parametrize(
    "call",
    [
        pytest.param(lambda: lifecycle._databricks_json("profile", "apps", "get", "example-app"),
                     id="databricks-json"),
        pytest.param(lambda: lifecycle._databricks_api_delete_no_response("profile", PATH),
                     id="delete-no-response"),
    ],
)
def test_the_other_cli_calls_are_never_asked_again(
    monkeypatch, liveness, call: Callable[[], Any],
) -> None:
    cli = Cli(monkeypatch, INACTIVE)

    with pytest.raises(RuntimeError, match="request timed out"):
        call()

    assert len(cli.calls) == 1 and cli.slept == [] and liveness.asked == []


@pytest.mark.parametrize("read", READS)
def test_the_wait_line_never_carries_what_redaction_removes(
    monkeypatch, capsys, liveness, read: Callable[[], Any],
) -> None:
    leaky = f"{INACTIVE} (Authorization: Bearer {SECRET})"
    assert SECRET not in lifecycle._redact_databricks_secrets(leaky)
    Cli(monkeypatch, leaky, ROLE)

    read()

    out = capsys.readouterr().out
    assert WAIT in out and "Bearer [redacted]" in out and SECRET not in out
    assert liveness.asked == [HOST]


@pytest.mark.parametrize("read", READS)
def test_a_read_against_a_workspace_that_is_gone_raises_at_once(
    monkeypatch, capsys, liveness, read: Callable[[], Any],
) -> None:
    # A reaped installation's workspace name no longer resolves, which reads like a lost network.
    # Asking again cannot bring it back, so the failure raises as it did before any retry.
    liveness.state = lifecycle.WORKSPACE_GONE
    cli = Cli(monkeypatch, NO_HOST)

    with pytest.raises(lifecycle.NetworkFailure) as failure:
        read()

    assert str(failure.value) == NO_HOST
    assert len(cli.calls) == 1 and cli.slept == [] and capsys.readouterr().out == ""
    assert liveness.asked == [HOST]


@pytest.mark.parametrize("state", [lifecycle.WORKSPACE_UNVERIFIED, lifecycle.WORKSPACE_LIVE])
@pytest.mark.parametrize("read", READS)
def test_a_read_against_a_workspace_not_known_gone_is_asked_again(
    monkeypatch, liveness, read: Callable[[], Any], state: str,
) -> None:
    # Unverified is this laptop offline, and live is a workspace that answered: both wait.
    liveness.state = state
    cli = Cli(monkeypatch, NO_HOST, ROLE)

    assert read() == json.loads(ROLE)

    assert len(cli.calls) == 2 and cli.slept == [30.0] and liveness.asked == [HOST]


@pytest.mark.parametrize("broken", ["liveness", "host"])
def test_a_liveness_check_that_fails_is_not_a_verdict(monkeypatch, liveness, broken: str) -> None:
    def unreadable(profile: str) -> str:
        raise OSError("the profile's config could not be read")

    if broken == "liveness":
        liveness.state = OSError("the workspace's front door could not be asked")
    else:
        monkeypatch.setattr(lifecycle, "_databricks_profile_host", unreadable)
    cli = Cli(monkeypatch, NO_HOST, ROLE)

    assert lifecycle._databricks_api_optional("profile", PATH) == json.loads(ROLE)

    assert len(cli.calls) == 2 and cli.slept == [30.0]
    assert liveness.asked == ([HOST] if broken == "liveness" else [])


@pytest.mark.parametrize(
    ("read", "answer"),
    [
        pytest.param(optional_read, ROLE, id="optional-answers"),
        pytest.param(optional_read, REFUSED, id="optional-refused"),
        pytest.param(optional_read, NOT_FOUND, id="optional-not-found"),
        pytest.param(get_read, ROLE, id="get-answers"),
        pytest.param(get_read, REFUSED, id="get-refused"),
    ],
)
def test_liveness_is_asked_only_after_a_failure_worth_asking_again(
    monkeypatch, liveness, read: Callable[[], Any], answer: str,
) -> None:
    # Answered as gone, so a check made here would change nothing; it must not be made at all.
    liveness.state = lifecycle.WORKSPACE_GONE
    cli = Cli(monkeypatch, answer)

    if answer == REFUSED:
        with pytest.raises(RuntimeError, match="PERMISSION_DENIED"):
            read()
    else:
        assert read() == (None if answer == NOT_FOUND else json.loads(ROLE))

    assert len(cli.calls) == 1 and liveness.asked == []
