"""server/gcp_api.py against a scripted transport: no network, no Google.

Each behavior pinned here was measured in Phase 0 (2026-11-09) and is named in the module
docstring: one operation per instance at a time, long operations followed to their end, two kinds
of operation, and the token and retry rules the Azure client proved out.
"""

from __future__ import annotations

import base64
import http.client
import json
import urllib.parse
from collections.abc import Mapping
from typing import Any

import pytest

from server.gcp_api import (
    ALLOYDB,
    COMPUTE,
    OPERATION_QUEUE_RETRY_SECONDS,
    THROTTLE_PAUSE_CEILING_SECONDS,
    TOKEN_EXPIRY_MARGIN_SECONDS,
    TOKEN_REUSE_SECONDS,
    AccessToken,
    GcpClient,
    GcpError,
    Response,
    token_reuse_seconds,
)

PROJECT = "example-project"
REGION = "us-west1"


class ScriptedTransport:
    """Answers each call with the next scripted response whose (method, fragment) matches. A
    scripted exception is raised instead, as urllib raises a call that got no answer."""

    def __init__(self, script: list[tuple[str, str, Response | Exception]]) -> None:
        self.script = list(script)
        self.calls: list[tuple[str, str, Any]] = []
        self.bearers: list[str] = []

    def __call__(self, method: str, url: str, headers: Mapping[str, str], data: bytes | None,
                 timeout: float) -> Response:
        self.calls.append((method, url, json.loads(data) if data else None))
        self.bearers.append(headers["Authorization"].removeprefix("Bearer "))
        for index, (want_method, fragment, response) in enumerate(self.script):
            if want_method == method and fragment in url:
                del self.script[index]
                if isinstance(response, Exception):
                    raise response
                return response
        raise AssertionError(f"unscripted call {method} {url}")


def client(
    script: list[tuple[str, str, Response | Exception]],
    *, tokens: list[AccessToken] | None = None, clock: list[float] | None = None,
) -> tuple[GcpClient, ScriptedTransport, list[int]]:
    transport = ScriptedTransport(script)
    minted = [0]
    supply = list(tokens or [AccessToken("tok")])

    def source() -> AccessToken:
        minted[0] += 1
        return supply.pop(0) if len(supply) > 1 else supply[0]

    ticks = clock if clock is not None else [0.0]
    api = GcpClient(PROJECT, token_source=source, transport=transport, sleep=lambda _: None,
                    clock=lambda: ticks[0], now=lambda: 1_800_000_000.0 + ticks[0])
    return api, transport, minted


def ok(body: Any) -> Response:
    return Response(200, body, {})


def error(status: int, code: str, message: str) -> Response:
    return Response(status, {"error": {"code": status, "status": code, "message": message}}, {})


def operation(name: str, *, done: bool = False, **rest: Any) -> dict[str, Any]:
    return {"name": f"projects/{PROJECT}/locations/{REGION}/operations/{name}", "done": done,
            **rest}


def test_the_token_is_minted_once_and_reused() -> None:
    api, transport, minted = client([
        ("GET", "/clusters/a", Response(404, None, {})),
        ("GET", "/clusters/b", Response(404, None, {})),
    ])
    assert api.get_cluster(REGION, "a") is None and api.get_cluster(REGION, "b") is None
    assert minted[0] == 1 and transport.bearers == ["tok", "tok"]


def test_a_token_is_reused_only_until_shortly_before_its_own_expiry() -> None:
    now = 1_800_000_000.0
    assert token_reuse_seconds(AccessToken("t", now + 3600), now=lambda: now) == (
        TOKEN_REUSE_SECONDS)
    assert token_reuse_seconds(AccessToken("t", now + 600), now=lambda: now) == (
        600 - TOKEN_EXPIRY_MARGIN_SECONDS)
    assert token_reuse_seconds(AccessToken("t", now + 60), now=lambda: now) == 0.0
    # `gcloud` says nothing about expiry, so its token keeps the ceiling.
    assert token_reuse_seconds(AccessToken("t"), now=lambda: now) == TOKEN_REUSE_SECONDS
    with pytest.raises(ValueError, match="empty"):
        AccessToken("  ")


def test_a_token_that_expires_soon_is_minted_again_before_it_does() -> None:
    clock = [0.0]
    base = 1_800_000_000.0
    # The service credential's token says it has ten minutes left, as Phase 0 saw near an hour.
    api, transport, minted = client(
        [("GET", "/clusters/a", Response(404, None, {}))] * 3,
        tokens=[AccessToken("first", base + 600), AccessToken("second", base + 4000)],
        clock=clock)
    api.get_cluster(REGION, "a")
    clock[0] = 400.0  # inside the token's 480 s of reuse
    api.get_cluster(REGION, "a")
    assert minted[0] == 1
    clock[0] = 500.0  # past it, though well inside the 30-minute ceiling
    api.get_cluster(REGION, "a")
    assert minted[0] == 2 and transport.bearers == ["first", "first", "second"]


def test_a_401_mints_a_new_token_and_sends_the_call_once_more() -> None:
    api, transport, minted = client(
        [("GET", "/clusters/a", Response(401, None, {})), ("GET", "/clusters/a", ok({"n": 1}))],
        tokens=[AccessToken("stale"), AccessToken("fresh")])
    assert api.get_cluster(REGION, "a") == {"n": 1}
    assert minted[0] == 2 and transport.bearers == ["stale", "fresh"]


@pytest.mark.parametrize("status", [401, 429, 503])
@pytest.mark.parametrize(("operation", "fragment"), [
    ("delete_batch", "/batches/"), ("delete_stream", "/streams/"),
    ("delete_connection_profile", "/connectionProfiles/"),
])
def test_a_delete_cannot_retry_on_a_name_without_fresh_proof(status, operation, fragment):
    api, transport, _ = client([("DELETE", fragment, error(status, "refused", "fixture"))])
    with pytest.raises(GcpError) as caught:
        getattr(api, operation)(REGION, "example")
    assert caught.value.status == status
    assert len(transport.calls) == 1


def test_throttling_is_retried_after_its_retry_after() -> None:
    slept: list[float] = []
    transport = ScriptedTransport([
        ("GET", "/clusters/a", Response(429, None, {"Retry-After": "3"})),
        ("GET", "/clusters/a", Response(404, None, {})),
    ])
    api = GcpClient(PROJECT, token_source=lambda: AccessToken("tok"), transport=transport,
                    sleep=slept.append)
    assert api.get_cluster(REGION, "a") is None
    assert slept == [3.0]


def throttled(retry_after: str | None = None) -> Response:
    """Google's answer to a call over a quota, with its Retry-After when it gives one."""

    return Response(429, {"error": {"code": 429, "status": "RESOURCE_EXHAUSTED",
                                    "message": "Quota exceeded for quota metric 'Read requests'"}},
                    {"Retry-After": retry_after} if retry_after else {})


#: The pauses of one call's own retries, between its five sends: 1, 2, 4 and 8 s.
OWN_RETRIES = [1.0, 2.0, 4.0, 8.0]


def patient(script: list[tuple[str, str, Response | Exception]], waits: tuple[float, ...]
            ) -> tuple[GcpClient, ScriptedTransport, list[float], list[str]]:
    """A client with throttle patience, as the installer's has, its pauses and WAIT lines kept."""

    transport = ScriptedTransport(script)
    slept: list[float] = []
    lines: list[str] = []
    api = GcpClient(PROJECT, token_source=lambda: AccessToken("tok"), transport=transport,
                    sleep=slept.append, throttle_waits=waits, report=lines.append)
    return api, transport, slept, lines


def test_a_client_answers_a_throttle_once_its_own_retries_are_spent_by_default() -> None:
    # The deployed App's clients: five sends, four short pauses, then the 429 as it stands, as
    # before any client could wait longer. Inside a timed bout a longer wait would be measured.
    transport = ScriptedTransport([("GET", "/clusters/a", throttled())] * 5)
    slept: list[float] = []
    api = GcpClient(PROJECT, token_source=lambda: AccessToken("tok"), transport=transport,
                    sleep=slept.append)
    assert api.throttle_waits == ()
    with pytest.raises(GcpError) as refused:
        api.get_cluster(REGION, "a")
    assert refused.value.status == 429 and refused.value.code == "RESOURCE_EXHAUSTED"
    assert slept == OWN_RETRIES and len(transport.calls) == 5 and transport.script == []


def test_a_patient_client_waits_a_throttle_out_saying_so_and_honoring_retry_after() -> None:
    # The installer's clients: once the call's own retries are spent, a pause of each of its
    # throttle waits, a WAIT line each, and the call's retries again. Google's Retry-After counts
    # where it asks for longer than the pause.
    api, transport, slept, lines = patient([
        *[("GET", "/clusters/a", throttled())] * 4,
        ("GET", "/clusters/a", throttled(retry_after="75")),
        ("GET", "/clusters/a", throttled()),
        ("GET", "/clusters/a", ok({"name": "a"})),
    ], (30.0, 60.0))
    assert api.get_cluster(REGION, "a") == {"name": "a"}
    assert slept == [*OWN_RETRIES, 75.0, 1.0] and transport.script == []
    assert lines == ["WAIT  75s for Google, then the GET to alloydb.googleapis.com again: Google "
                     "throttled it (HTTP 429)"]
    # A Retry-After past the ceiling is held to it.
    api, _, slept, _ = patient([*[("GET", "/clusters/a", throttled(retry_after="86400"))] * 5,
                                ("GET", "/clusters/a", ok({"name": "a"}))], (30.0,))
    assert api.get_cluster(REGION, "a") == {"name": "a"}
    assert slept == [30.0] * 4 + [THROTTLE_PAUSE_CEILING_SECONDS]


def test_a_throttle_that_outlasts_the_patience_is_answered_and_nothing_else_is_waited_out() -> None:
    api, transport, slept, lines = patient([("GET", "/clusters/a", throttled())] * 15,
                                           (30.0, 60.0))
    with pytest.raises(GcpError) as refused:
        api.get_cluster(REGION, "a")
    assert refused.value.status == 429 and transport.script == []
    assert slept == [*OWN_RETRIES, 30.0, *OWN_RETRIES, 60.0, *OWN_RETRIES]
    assert [line.split(" for ")[0] for line in lines] == ["WAIT  30s", "WAIT  60s"]
    # The WAIT line names the API's host, never the URL's path, which carries the project.
    assert not [line for line in lines if PROJECT in line]
    # 429 alone: a gateway that keeps failing, or a refusal, gets the call's own retries and no
    # more, as from any client.
    api, transport, slept, lines = patient([("GET", "/clusters/b", Response(503, None, {}))] * 5,
                                           (30.0, 60.0))
    assert api.request("GET", f"{ALLOYDB}/projects/{PROJECT}/clusters/b").status == 503
    assert slept == OWN_RETRIES and lines == [] and transport.script == []
    api, _, slept, lines = patient([("GET", "/clusters/c", error(403, "PERMISSION_DENIED", "no"))],
                                   (30.0, 60.0))
    with pytest.raises(GcpError, match="PERMISSION_DENIED"):
        api.get_cluster(REGION, "c")
    assert slept == [] and lines == []


def test_a_patient_clients_upload_waits_a_throttle_out_too() -> None:
    sent: list[str] = []
    answers = [throttled()] * 5 + [ok({"name": "runner/archive/a.tar.gz", "size": "3"})]

    def transport(method: str, url: str, headers: Mapping[str, str], data: bytes | None,
                  timeout: float) -> Response:
        sent.append(method)
        return answers.pop(0)

    slept: list[float] = []
    lines: list[str] = []
    api = GcpClient(PROJECT, token_source=lambda: AccessToken("tok"), transport=transport,
                    sleep=slept.append, throttle_waits=(30.0,), report=lines.append)
    assert api.upload_object("example-anti-demo-bucket", "runner/archive/a.tar.gz", b"abc",
                             content_type="application/gzip")["size"] == "3"
    assert sent == ["POST"] * 6 and slept == [*OWN_RETRIES, 30.0]
    assert lines == ["WAIT  30s for Google, then the POST to storage.googleapis.com again: Google "
                     "throttled it (HTTP 429)"]


@pytest.mark.parametrize(("answer", "status", "delay"), [
    (throttled("17"), 429, 17.0), (Response(503, None, {}), 503, 0.0),
    (TimeoutError(), None, 0.0),
])
def test_only_the_channel_retries_guest_reads_even_on_a_patient_client(
        answer: Response | Exception, status: int | None, delay: float) -> None:
    api, transport, slept, lines = patient(
        [("GET", "/instances/runner-1/getGuestAttributes", answer)], (30.0, 60.0))
    with pytest.raises(GcpError) as refused:
        api.guest_attributes("us-west1-b", "runner-1", "anti-demo")
    assert (refused.value.status, refused.value.retry_after) == (status, delay)
    assert slept == [] and lines == [] and len(transport.calls) == 1


def test_a_rejected_guest_read_token_is_renewed_on_the_next_permitted_read() -> None:
    path = "/instances/runner-1/getGuestAttributes"
    api, transport, minted = client(
        [("GET", path, Response(401, None, {})), ("GET", path, ok({}))],
        tokens=[AccessToken("stale"), AccessToken("fresh")])
    with pytest.raises(GcpError) as refused:
        api.guest_attributes("us-west1-b", "runner-1", "anti-demo")
    assert refused.value.status == 401 and minted == [1] and len(transport.calls) == 1
    assert api.guest_attributes("us-west1-b", "runner-1", "anti-demo") == {}
    assert minted == [2] and transport.bearers == ["stale", "fresh"]


def test_guest_read_admission_runs_after_auth_and_can_stop_before_transport() -> None:
    steps: list[str] = []

    def mint() -> AccessToken:
        steps.append("mint")
        return AccessToken("test")

    def permit() -> float:
        steps.append("permit")
        return 1.5

    def expired() -> float:
        raise TimeoutError("deadline passed")

    def send(_method: str, _url: str, _headers: Mapping[str, str], _body: bytes | None,
             timeout: float) -> Response:
        steps.append("send")
        assert timeout == 1.5
        return ok({})

    api = GcpClient(PROJECT, token_source=mint, transport=send)
    assert api.guest_attributes("us-west1-b", "runner-1", "anti-demo", before_send=permit) == {}
    with pytest.raises(TimeoutError, match="deadline passed"):
        api.guest_attributes("us-west1-b", "runner-1", "anti-demo", before_send=expired)
    assert steps == ["mint", "permit", "send"]


def test_a_gateway_timeout_is_sent_again_only_when_the_call_is_idempotent() -> None:
    api, transport, _ = client([
        ("GET", "/clusters/a", Response(503, None, {})),
        ("GET", "/clusters/a", ok({"name": "a"})),
    ])
    assert api.get_cluster(REGION, "a") == {"name": "a"}
    publish, _, _ = client([("POST", ":publish", Response(503, None, {}))])
    with pytest.raises(GcpError, match="was refused: 503"):
        publish.publish("control", b"go")


def test_a_call_that_got_no_answer_is_sent_again_when_idempotent() -> None:
    api, _, _ = client([
        ("GET", "/clusters/a", http.client.RemoteDisconnected("closed")),
        ("GET", "/clusters/a", ok({"name": "a"})),
    ])
    assert api.get_cluster(REGION, "a") == {"name": "a"}
    batch, _, _ = client([("POST", "/batches", OSError("reset"))])
    with pytest.raises(GcpError, match="no answer to a POST") as unanswered:
        batch.create_batch(REGION, "b1", {"pysparkBatch": {}})
    assert unanswered.value.code == "GCP_TRANSPORT_NO_RESPONSE"
    assert unanswered.value.retry_can_clear


def test_a_long_running_operation_is_followed_to_its_end() -> None:
    api, transport, _ = client([
        ("POST", "/clusters?clusterId=copy", ok(operation("op-1"))),
        ("GET", "/operations/op-1", ok(operation("op-1"))),
        ("GET", "/operations/op-1", ok(operation("op-1", done=True, response={"name": "copy"}))),
    ])
    started = api.create_cluster(REGION, "copy", {"network": "n"})
    assert api.wait_operation(ALLOYDB, started, bound_seconds=60.0) == (
        "Succeeded", {"name": "copy"})
    failed, _, _ = client([("GET", "/operations/op-2", ok(operation(
        "op-2", done=True, error={"code": 9, "message": "point too recent"})))])
    status, detail = failed.wait_operation(ALLOYDB, operation("op-2"), bound_seconds=60.0)
    assert status == "Failed" and detail["message"] == "point too recent"


def test_an_operation_that_never_finishes_is_bounded() -> None:
    clock = [0.0]
    api, _, _ = client([("GET", "/operations/op-3", ok(operation("op-3")))] * 50, clock=clock)
    api._sleep = lambda seconds: clock.__setitem__(0, clock[0] + 10.0)
    status, body = api.wait_operation(ALLOYDB, operation("op-3"), bound_seconds=30.0)
    assert status == "Timeout" and body["done"] is False
    with pytest.raises(GcpError, match="no operation to follow"):
        api.wait_operation(ALLOYDB, {}, bound_seconds=1.0)


def test_one_read_of_an_operation_says_where_it_stands_and_never_waits() -> None:
    # Round 5's setup reads the bell's switch once a turn, between the runner's gate asks: the
    # instance record shows the switch only once its operation has ended (FINDINGS 61).
    sent = operation("op-4")
    running = operation("op-4", metadata={"verb": "update"})
    api, transport, _ = client([
        ("GET", "/operations/op-4", ok(running)),
        ("GET", "/operations/op-4", ok(operation("op-4", done=True, response={"name": "r5"}))),
        ("GET", "/operations/op-4", ok(operation(
            "op-4", done=True, error={"code": 13, "message": "an internal error has occurred"}))),
    ])
    slept: list[float] = []
    api._sleep = slept.append
    assert api.operation_state(ALLOYDB, sent) == ("Running", running)
    assert api.operation_state(ALLOYDB, sent) == ("Succeeded", {"name": "r5"})
    status, detail = api.operation_state(ALLOYDB, sent)
    assert status == "Failed" and detail["message"] == "an internal error has occurred"
    # One GET each, by the operation's name under the service, and no wait between them.
    assert [(method, url) for method, url, _ in transport.calls] == [
        ("GET", f"{ALLOYDB}/{sent['name']}")] * 3
    assert slept == []
    # An operation the caller already holds as done is not read again.
    assert api.operation_state(ALLOYDB, operation("op-5", done=True, response={})) == (
        "Succeeded", {})
    assert len(transport.calls) == 3


def test_an_operation_read_that_fails_is_not_known_yet_never_a_failed_operation() -> None:
    sent = operation("op-6")
    api, transport, _ = client([
        ("GET", "/operations/op-6", error(403, "PERMISSION_DENIED", "operations.get denied")),
        *[("GET", "/operations/op-6", OSError("connection reset"))] * 5,
    ])
    # A refused read, and a read that got no answer through all of the client's own retries: both
    # answer the mapping given, still running.
    assert api.operation_state(ALLOYDB, sent) == ("Running", sent)
    assert api.operation_state(ALLOYDB, sent) == ("Running", sent)
    assert len(transport.calls) == 6 and transport.script == []
    with pytest.raises(GcpError, match="no operation to follow"):
        api.operation_state(ALLOYDB, {"done": False})
    assert len(transport.calls) == 6


def test_a_compute_operation_is_followed_by_its_self_link() -> None:
    link = f"{COMPUTE}/projects/{PROJECT}/zones/us-west1-b/operations/op-c"
    api, _, _ = client([
        ("GET", "/operations/op-c", ok({"status": "RUNNING", "selfLink": link})),
        ("GET", "/operations/op-c", ok({"status": "DONE", "selfLink": link,
                                        "error": {"errors": [{"code": "ZONE_RESOURCE_POOL"}]}})),
    ])
    status, detail = api.wait_compute_operation({"status": "PENDING", "selfLink": link},
                                                bound_seconds=60.0)
    assert status == "Failed" and detail["errors"][0]["code"] == "ZONE_RESOURCE_POOL"


def test_a_restore_sends_the_point_in_utc_microseconds_and_the_new_clusters_body() -> None:
    from datetime import UTC, datetime, timedelta, timezone

    api, transport, _ = client([("POST", "/clusters:restore", ok(operation("op-r")))])
    point = datetime(2026, 11, 9, 14, 30, 5, 123456, tzinfo=timezone(timedelta(hours=-6)))
    api.restore_cluster(REGION, "copy", source_cluster="r2-src", point_in_time=point,
                        cluster_body={"network": "n"})
    _, _, body = transport.calls[-1]
    # AlloyDB's RestoreClusterRequest names the source `continuousBackupSource`; the first live
    # install (2026-11-10) sent `pointInTime` at the top and was refused as an unknown name.
    assert body == {
        "continuousBackupSource": {
            "cluster": f"projects/{PROJECT}/locations/{REGION}/clusters/r2-src",
            "pointInTime": "2026-11-09T20:30:05.123456Z"},
        "clusterId": "copy", "cluster": {"network": "n"}}
    assert "pointInTime" not in body
    with pytest.raises(ValueError, match="timezone-aware"):
        api.restore_cluster(REGION, "copy", source_cluster="r2-src",
                            point_in_time=datetime(2026, 11, 9, 14, 30), cluster_body={})
    assert datetime.now(UTC).tzinfo is UTC  # the helper's reference frame


def test_a_queued_instance_write_is_sent_again_within_its_bound() -> None:
    # FINDINGS 26: a second operation on an instance answers ABORTED, "unable to queue".
    slept: list[float] = []
    transport = ScriptedTransport([
        ("PATCH", "/instances/r5-primary?updateMask=connectionPoolConfig",
         error(409, "ABORTED", "unable to queue the operation")),
        ("PATCH", "/instances/r5-primary?updateMask=connectionPoolConfig", ok(operation("op-p"))),
    ])
    api = GcpClient(PROJECT, token_source=lambda: AccessToken("tok"), transport=transport,
                    sleep=slept.append)
    started = api.set_connection_pooling(REGION, "r5", "r5-primary", enabled=True,
                                         max_client_connections=10_100)
    assert started["name"].endswith("op-p") and slept == [OPERATION_QUEUE_RETRY_SECONDS]
    _, _, body = transport.calls[-1]
    assert body == {"connectionPoolConfig": {
        "enabled": True, "flags": {"max_client_connections": "10100", "pool_mode": "transaction"}}}


def test_the_pool_switch_is_the_v1_apis_grammar_as_alloydb_validated_it() -> None:
    # FINDINGS 60 (2026-11-10): AlloyDB refused every bell's switch with a 400. Its
    # ConnectionPoolConfig has no poolMode field; the flags are gcloud's names with underscores,
    # max_client_conn does not exist, and pool_mode's values are lowercase. These bodies are the
    # ones AlloyDB accepted with validateOnly=true.
    api, transport, _ = client([
        ("PATCH", "/instances/r5-primary?updateMask=connectionPoolConfig", ok(operation("op-1"))),
        ("PATCH", "/instances/r5-primary?updateMask=connectionPoolConfig", ok(operation("op-2"))),
        ("PATCH", "/instances/r5-primary?updateMask=connectionPoolConfig", ok(operation("op-3"))),
    ])
    api.set_connection_pooling(REGION, "r5", "r5-primary", enabled=True,
                               max_client_connections=10_100, pool_mode="TRANSACTION")
    api.set_connection_pooling(REGION, "r5", "r5-primary", enabled=True, pool_mode="Session")
    api.set_connection_pooling(REGION, "r5", "r5-primary", enabled=False)
    bodies = [body for _, _, body in transport.calls]
    assert bodies == [
        {"connectionPoolConfig": {"enabled": True, "flags": {
            "max_client_connections": "10100", "pool_mode": "transaction"}}},
        {"connectionPoolConfig": {"enabled": True, "flags": {"pool_mode": "session"}}},
        {"connectionPoolConfig": {"enabled": False}},
    ]
    assert not [url for _, url, _ in transport.calls if "validateOnly" in url]
    assert "poolMode" not in json.dumps(bodies) and '"max_client_conn"' not in json.dumps(bodies)
    with pytest.raises(ValueError, match="pool_mode must be one of"):
        api.set_connection_pooling(REGION, "r5", "r5-primary", enabled=True,
                                   pool_mode="statement")
    assert len(transport.calls) == 3  # a mode AlloyDB would refuse is never sent


def test_validating_a_pool_switch_sends_the_same_request_with_validate_only() -> None:
    # A valid request answers an empty, finished operation and changes nothing; a malformed one
    # meets the switch's own 400, raised with the API's message.
    unknown = ('Invalid JSON payload received. Unknown name "poolMode" at '
               "'instance.connection_pool_config': Cannot find field.")
    api, transport, _ = client([
        ("PATCH", "/instances/r5-primary?updateMask=connectionPoolConfig&validateOnly=true",
         ok({"name": "", "metadata": {}, "done": True})),
        ("PATCH", "/instances/r5-primary?updateMask=connectionPoolConfig&validateOnly=true",
         error(400, "INVALID_ARGUMENT", unknown)),
    ])
    assert api.validate_connection_pooling(REGION, "r5", "r5-primary", enabled=True,
                                           max_client_connections=10_100) is None
    method, url, body = transport.calls[-1]
    assert method == "PATCH" and url.endswith(
        "/instances/r5-primary?updateMask=connectionPoolConfig&validateOnly=true")
    assert body == {"connectionPoolConfig": {"enabled": True, "flags": {
        "max_client_connections": "10100", "pool_mode": "transaction"}}}
    with pytest.raises(GcpError, match=r'did not validate: INVALID_ARGUMENT: .*Unknown name '
                                       r'"poolMode"') as refused:
        api.validate_connection_pooling(REGION, "r5", "r5-primary", enabled=True,
                                        max_client_connections=10_100)
    assert refused.value.status == 400 and refused.value.code == "INVALID_ARGUMENT"
    assert transport.calls[-1][2] == body  # the same body the switch sends


def test_a_queued_write_that_never_clears_is_a_gcp_error_and_other_refusals_are_immediate() -> None:
    clock = [0.0]
    api, _, _ = client(
        [("PATCH", "/instances/r5-primary", error(409, "ABORTED", "unable to queue"))] * 5,
        clock=clock)
    api._sleep = lambda seconds: clock.__setitem__(0, clock[0] + 300.0)
    with pytest.raises(GcpError, match="ABORTED") as queued:
        api.patch_instance(REGION, "r5", "r5-primary", {"x": 1}, update_mask=("x",),
                           bound_seconds=600.0)
    assert queued.value.code == "ABORTED"
    refused, _, _ = client([("PATCH", "/instances/r5-primary",
                             error(400, "INVALID_ARGUMENT", "bad flag"))])
    with pytest.raises(GcpError, match="INVALID_ARGUMENT: bad flag"):
        refused.patch_instance(REGION, "r5", "r5-primary", {"x": 1}, update_mask=("x",))


def test_switching_the_pool_off_sends_no_flags() -> None:
    api, transport, _ = client([("PATCH", "/instances/r5-primary", ok(operation("op-off")))])
    api.set_connection_pooling(REGION, "r5", "r5-primary", enabled=False)
    assert transport.calls[-1][2] == {"connectionPoolConfig": {"enabled": False}}
    with pytest.raises(ValueError, match="positive"):
        api.set_connection_pooling(REGION, "r5", "r5-primary", enabled=True,
                                   max_client_connections=0)


def test_a_delete_of_a_cluster_already_gone_is_done() -> None:
    api, transport, _ = client([
        ("DELETE", "/clusters/copy?force=true", Response(404, None, {})),
        ("DELETE", "/clusters/other?force=true", ok(operation("op-d"))),
    ])
    assert api.delete_cluster(REGION, "copy") is None
    assert api.delete_cluster(REGION, "other")["name"].endswith("op-d")


def pem(body: str) -> str:
    """A PEM-shaped placeholder: the client checks the shape, never the bytes."""

    return f"-----BEGIN CERTIFICATE-----\n{body}\n-----END CERTIFICATE-----\n"


def root_certificates(cluster: Response, info: Response) -> list[str]:
    """`cluster_root_certificates` for r6's cluster, the cluster read answering `cluster` and the
    instance's connection info `info`."""

    api, _, _ = client([("GET", "/clusters/r6-src", cluster), ("GET", "/connectionInfo", info)])
    return list(api.cluster_root_certificates(REGION, "r6-src", "r6-src-primary"))


def test_a_clusters_root_ca_is_read_from_alloydbs_v1beta_api_and_offered_once() -> None:
    # The v1 API returns neither field (2026-12-09). That day the instance's chain held the
    # cluster's root alone, so the two reads offer one CA, however each one ends its lines.
    root = pem("cm9vdA==")
    api, transport, _ = client([
        ("GET", "/clusters/r6-src", ok({"certificateAuthorityInfo": {"rootCaCert": root}})),
        ("GET", "/connectionInfo", ok({"pemCertificateChain": [root.strip()]})),
    ])
    assert list(api.cluster_root_certificates(REGION, "r6-src", "r6-src-primary")) == [root]
    cluster = (f"https://alloydb.googleapis.com/v1beta/projects/{PROJECT}/locations/{REGION}"
               "/clusters/r6-src")
    assert [(method, url) for method, url, _ in transport.calls] == [
        ("GET", cluster), ("GET", f"{cluster}/instances/r6-src-primary/connectionInfo")]


def test_the_instances_chain_is_read_only_when_the_clusters_root_did_not_do() -> None:
    # A caller the cluster's root satisfies takes it and stops, so the second read is never made
    # and a refusal of it cannot stop an install that already has its CA. One that asks on gets
    # that read's own answer.
    root = pem("cm9vdA==")
    api, transport, _ = client([
        ("GET", "/clusters/r6-src", ok({"certificateAuthorityInfo": {"rootCaCert": root}})),
        ("GET", "/connectionInfo", error(403, "PERMISSION_DENIED", "denied")),
    ])
    offered = api.cluster_root_certificates(REGION, "r6-src", "r6-src-primary")
    assert next(offered) == root
    assert len(transport.calls) == 1
    with pytest.raises(GcpError, match="r6-src-primary's connection info could not be read"):
        next(offered)
    assert len(transport.calls) == 2


def test_each_root_ca_alloydb_offers_is_kept_in_order_and_nothing_else_is() -> None:
    root, intermediate = pem("cm9vdA=="), pem("aW50ZXJtZWRpYXRl")
    with_root = ok({"certificateAuthorityInfo": {"rootCaCert": root}})
    chain = ok({"pemCertificateChain": [intermediate, "not a certificate", root]})
    bundle = f"{intermediate}{root}"
    missing = Response(404, None, {})
    # The cluster's root first, then the instance's chain as one bundle of its certificates.
    assert root_certificates(with_root, chain) == [root, bundle]
    assert root_certificates(with_root, ok({"name": "info"})) == [root]
    assert root_certificates(ok({"name": "r6-src"}), chain) == [bundle]
    assert root_certificates(missing, chain) == [bundle]
    assert root_certificates(with_root, missing) == [root]
    # Absent, empty or not a certificate: nothing to try.
    assert root_certificates(missing, missing) == []
    assert root_certificates(ok({"certificateAuthorityInfo": {"rootCaCert": ""}}),
                             ok({"pemCertificateChain": []})) == []
    assert root_certificates(ok({"certificateAuthorityInfo": "root"}),
                             ok({"pemCertificateChain": ["not a certificate", 7]})) == []


def test_a_refused_read_of_a_clusters_root_ca_is_a_gcp_error() -> None:
    with pytest.raises(GcpError, match="cluster r6-src could not be read: PERMISSION") as cut:
        root_certificates(error(403, "PERMISSION_DENIED", "denied"),
                          ok({"pemCertificateChain": [pem("cm9vdA==")]}))
    assert (cut.value.status, cut.value.code) == (403, "PERMISSION_DENIED")
    with pytest.raises(GcpError, match="r6-src-primary's connection info could not be read"):
        root_certificates(ok({"certificateAuthorityInfo": {"rootCaCert": pem("cm9vdA==")}}),
                          error(403, "PERMISSION_DENIED", "denied"))


def test_every_page_of_the_regions_backups_is_read() -> None:
    # A backup outlives its cluster, so the uninstall reads AlloyDB's own list after the destroy.
    base = f"{ALLOYDB}/projects/{PROJECT}/locations/{REGION}/backups"
    automated = {"name": f"projects/{PROJECT}/locations/{REGION}/backups/automated-bkp-1",
                 "type": "AUTOMATED", "labels": {"anti-demo-run-id": "gcp-20260101-0000-abcd"}}
    continuous = {"name": f"projects/{PROJECT}/locations/{REGION}/backups/contin-bkp-1",
                  "type": "CONTINUOUS"}
    api, transport, _ = client([
        ("GET", "/backups?pageSize=500", ok({"backups": [automated], "nextPageToken": "p2"})),
        ("GET", "pageToken=p2", ok({"backups": [continuous]})),
        ("GET", "/backups/contin-bkp-1", ok(continuous)),
        ("GET", "/backups/gone", Response(404, None, {})),
    ])
    assert api.list_backups(REGION) == [automated, continuous]
    assert [url for _, url, _ in transport.calls] == [f"{base}?pageSize=500",
                                                      f"{base}?pageSize=500&pageToken=p2"]
    assert api.get_backup(REGION, "contin-bkp-1") == continuous
    assert api.get_backup(REGION, "gone") is None
    refused, _, _ = client([("GET", "/backups?", error(403, "PERMISSION_DENIED", "denied"))])
    with pytest.raises(GcpError, match="the backups in us-west1 could not be listed"):
        refused.list_backups(REGION)


@pytest.mark.parametrize("refusal", [Response(401, None, {}), throttled()])
def test_a_caller_verified_non_idempotent_delete_is_never_replayed_by_name(refusal):
    api, transport, slept, _ = patient([("DELETE", "/backups/one", refusal)], (30.0,))
    url = f"{ALLOYDB}/{api.backup_path(REGION, 'one')}"
    assert api.request("DELETE", url, idempotent=False) == refusal
    assert len(transport.calls) == 1 and not slept


def _verified_backup() -> dict[str, str]:
    """Stand in for the uninstaller's live ownership check in the transport-only tests."""

    return {"uid": "original"}


def test_a_backup_delete_answers_its_operation_or_none_when_already_gone() -> None:
    api, transport, _ = client([
        ("DELETE", "/backups/automated-bkp-1", ok(operation("op-b"))),
        ("DELETE", "/backups/automated-bkp-2", Response(404, None, {})),
    ])
    with pytest.raises(ValueError, match="ownership"):
        api.delete_backup(REGION, "automated-bkp-1", verify=None)  # type: ignore[arg-type]
    started = api.delete_backup(REGION, "automated-bkp-1", verify=_verified_backup)
    assert started["name"].endswith("op-b")
    assert api.delete_backup(REGION, "automated-bkp-2", verify=_verified_backup) is None
    assert transport.calls[0][:2] == (
        "DELETE", f"{ALLOYDB}/projects/{PROJECT}/locations/{REGION}/backups/automated-bkp-1")


def test_a_queued_backup_delete_is_sent_again_and_other_refusals_are_immediate() -> None:
    # A refusal to queue means nothing ran (FINDINGS 26's shape on an instance), as patch_instance
    # reads it.
    slept: list[float] = []
    transport = ScriptedTransport([
        ("DELETE", "/backups/b1", error(409, "ABORTED", "unable to queue the operation")),
        ("DELETE", "/backups/b1", ok(operation("op-b1"))),
        ("DELETE", "/backups/b2", error(400, "FAILED_PRECONDITION",
                                        f"projects/{PROJECT}/locations/{REGION}/backups/b2 is "
                                        "needed by a later backup")),
    ])
    api = GcpClient(PROJECT, token_source=lambda: AccessToken("tok"), transport=transport,
                    sleep=slept.append)
    assert api.delete_backup(REGION, "b1", verify=_verified_backup)["name"].endswith("op-b1")
    assert slept == [OPERATION_QUEUE_RETRY_SECONDS]
    with pytest.raises(GcpError, match="backup b2 was not deleted: FAILED_PRECONDITION") as kept:
        api.delete_backup(REGION, "b2", verify=_verified_backup)
    assert slept == [OPERATION_QUEUE_RETRY_SECONDS]  # never sent again
    assert PROJECT not in str(kept.value) and kept.value.code == "FAILED_PRECONDITION"
    clock = [0.0]
    stuck, _, _ = client([("DELETE", "/backups/b3", error(409, "ABORTED", "unable to queue"))] * 5,
                         clock=clock)
    stuck._sleep = lambda seconds: clock.__setitem__(0, clock[0] + 300.0)
    with pytest.raises(GcpError, match="ABORTED"):
        stuck.delete_backup(REGION, "b3", verify=_verified_backup, bound_seconds=600.0)


def test_metadata_is_merged_under_the_vms_fingerprint() -> None:
    vm = {"metadata": {"fingerprint": "fp-1", "items": [
        {"key": "startup-script", "value": "#!/bin/sh"},
        {"key": "anti-demo-request", "value": "old"}]}}
    api, transport, _ = client([
        ("GET", "/instances/runner-1", ok(vm)),
        ("POST", "/instances/runner-1/setMetadata", ok({"status": "RUNNING", "selfLink": "x"})),
    ])
    api.set_metadata_item("us-west1-b", "runner-1", "anti-demo-request", "new")
    _, _, body = transport.calls[-1]
    assert body["fingerprint"] == "fp-1"
    assert body["items"] == [{"key": "startup-script", "value": "#!/bin/sh"},
                             {"key": "anti-demo-request", "value": "new"}]
    missing, _, _ = client([("GET", "/instances/runner-9", Response(404, None, {}))])
    with pytest.raises(GcpError, match="does not exist"):
        missing.set_metadata_item("us-west1-b", "runner-9", "k", "v")


def test_guest_attributes_read_as_a_map_and_an_unwritten_namespace_is_empty() -> None:
    api, transport, _ = client([
        ("GET", "/instances/runner-1/getGuestAttributes?queryPath=anti-demo%2F",
         ok({"queryValue": {"items": [
             {"namespace": "anti-demo", "key": "reply", "value": "ok"},
             {"namespace": "anti-demo", "key": "digest", "value": "d"}]}})),
        ("GET", "/instances/runner-2/getGuestAttributes", Response(404, None, {})),
    ])
    assert api.guest_attributes("us-west1-b", "runner-1", "anti-demo") == {
        "reply": "ok", "digest": "d"}
    assert api.guest_attributes("us-west1-b", "runner-2", "anti-demo") == {}


def test_secrets_are_decoded_and_versions_added_as_base64() -> None:
    payload = base64.b64encode(b"postgresql://control").decode()
    api, transport, _ = client([
        ("GET", "/secrets/r5-dsn/versions/latest:access", ok({"payload": {"data": payload}})),
        ("POST", "/secrets/r5-dsn:addVersion",
         ok({"name": f"projects/{PROJECT}/secrets/r5-dsn/versions/2"})),
        ("GET", "/secrets/absent/versions/latest:access", Response(404, None, {})),
    ])
    assert api.access_secret("r5-dsn") == "postgresql://control"
    assert api.add_secret_version("r5-dsn", "new-value").endswith("/versions/2")
    assert base64.b64decode(transport.calls[1][2]["payload"]["data"]) == b"new-value"
    with pytest.raises(GcpError, match="has no version latest"):
        api.access_secret("absent")


def test_pubsub_messages_are_published_pulled_and_acknowledged() -> None:
    data = base64.b64encode(b'{"kind":"bell"}').decode()
    api, transport, _ = client([
        ("POST", "/topics/control:publish", ok({"messageIds": ["m1"]})),
        ("POST", "/subscriptions/control-sub:pull",
         ok({"receivedMessages": [{"ackId": "a1", "message": {"data": data,
                                                              "attributes": {"lane": "x"}}}]})),
        ("POST", "/subscriptions/control-sub:acknowledge", ok({})),
    ])
    assert api.publish("control", b'{"kind":"bell"}', {"lane": "x"}) == ["m1"]
    assert transport.calls[0][2]["messages"][0]["attributes"] == {"lane": "x"}
    [received] = api.pull("control-sub", max_messages=5)
    assert received["ackId"] == "a1" and received["message"]["data"] == b'{"kind":"bell"}'
    api.acknowledge("control-sub", ["a1"])
    assert transport.calls[-1][2] == {"ackIds": ["a1"]}
    api.acknowledge("control-sub", [])  # nothing to send, nothing sent
    assert len(transport.calls) == 3


def test_every_page_of_a_search_is_read() -> None:
    api, transport, _ = client([
        ("GET", ":searchAllResources?", ok({"results": [{"name": "a"}], "nextPageToken": "p2"})),
        ("GET", "pageToken=p2", ok({"results": [{"name": "b"}]})),
    ])
    found = api.search_resources(query="labels.anti-demo-run-id=run-1",
                                 asset_types=["alloydb.googleapis.com/Cluster"])
    assert [item["name"] for item in found] == ["a", "b"]
    assert "assetTypes=alloydb.googleapis.com%2FCluster" in transport.calls[0][1]


def test_page_tokens_are_opaque_and_never_accumulate_in_the_original_query():
    tokens = ["p+2/= &other=1?#", "p%3D3"]
    api, transport, _ = client([
        ("GET", ":searchAllResources?", ok({"nextPageToken": tokens[0]})),
        ("GET", "pageToken=", ok({"results": [{"name": "one"}], "nextPageToken": tokens[1]})),
        ("GET", "pageToken=", ok({"results": [{"name": "two"}], "nextPageToken": ""})),
    ])
    kinds = ["alloydb.googleapis.com/Cluster", "alloydb.googleapis.com/Backup"]
    assert api.search_resources(query="labels:demo", asset_types=kinds, pages=3) == [
        {"name": "one"}, {"name": "two"}]
    assert not transport.script
    for token, (method, url, _) in zip([None, *tokens], transport.calls, strict=True):
        parsed = urllib.parse.urlsplit(url)
        assert method == "GET" and not parsed.fragment
        assert urllib.parse.parse_qs(parsed.query) == {
            "assetTypes": kinds, "pageSize": ["500"], "query": ["labels:demo"],
            **({"pageToken": [token]} if token else {}),
        }


@pytest.mark.parametrize(("tokens", "limit", "reason"), [
    ([], 0, "page limit"),
    (["first"], 1, "page limit"),
    (["first", "second"], 2, "page limit"),
    (["first", "first"], 10, "repeated nextPageToken"),
    (["first", "second", "first"], 10, "repeated nextPageToken"),
])
def test_a_truncated_or_cyclic_listing_never_returns_a_partial_prefix(tokens, limit, reason):
    api, transport, _ = client([
        ("GET", "/backups?", ok({"backups": [{"name": "a"}], "nextPageToken": token}))
        for token in tokens
    ])
    with pytest.raises(GcpError, match=reason) as failed:
        api.list_backups(REGION, pages=limit)
    assert failed.value.code == "INCOMPLETE_LIST"
    assert not transport.script and len(transport.calls) == len(tokens)
    assert PROJECT not in str(failed.value) and all(t not in str(failed.value) for t in tokens)


@pytest.mark.parametrize("bad", [
    [], None, {"wrongCollection": []}, {"clusters": None}, {"clusters": {}},
    {"clusters": "invalid"}, {"clusters": [None]}, {"clusters": [{"name": "a"}, 1]},
    {"clusters": [{}]}, {"clusters": [{"name": 1}]}, {"clusters": [{"name": " "}]},
    {"clusters": [{"name": "a", "error": {}}]}, {"clusters": [], "error": {}},
    {"clusters": [], "unreachable": ["us-east4"]}, {"unreachable": None},
    {"nextPageToken": 0}, {"nextPageToken": None}, {"nextPageToken": ["p2"]},
    {"nextPageToken": "  "}, {"warning": {"code": "PARTIAL_SUCCESS"}},
])
def test_a_bad_second_page_invalidates_the_whole_listing(bad):
    api, transport, _ = client([
        ("GET", "/clusters", ok({"clusters": [{"name": "first"}], "nextPageToken": "p2"})),
        ("GET", "/clusters?pageToken=p2", ok(bad)),
    ])
    with pytest.raises(GcpError, match="could not be listed") as failed:
        api.list_clusters(REGION)
    assert failed.value.code == "INCOMPLETE_LIST" and not transport.script


def test_a_google_error_inside_http_200_is_not_an_empty_listing():
    api, _, _ = client([("GET", "/backups?", ok({
        "backups": [], "error": {"code": 403, "status": "PERMISSION_DENIED",
                                  "message": f"Cannot read projects/{PROJECT}/locations"}
    }))])
    with pytest.raises(GcpError, match="PERMISSION_DENIED") as failed:
        api.list_backups(REGION)
    assert failed.value.code == "PERMISSION_DENIED" and PROJECT not in str(failed.value)


@pytest.mark.parametrize(("last", "reason"), [
    ({"nextPageToken": "more"}, "repeated nextPageToken"),
    ({"nextPageToken": "another"}, "page limit"),
    ({"batches": [None]}, "invalid batches entry"),
    ({"batches": [{"state": "SUCCEEDED"}]}, "unnamed batches entry"),
])
def test_batch_history_must_end_cleanly_even_after_a_page_of_ended_records(last, reason):
    api, transport, _ = client([
        ("GET", "/batches?", ok({"batches": [{"name": "done", "state": "SUCCEEDED"}],
                                 "nextPageToken": "more"})),
        ("GET", "pageToken=more", ok(last)),
    ])
    with pytest.raises(GcpError, match=reason) as failed:
        api.list_batches(REGION, pages=2)
    assert failed.value.code == "INCOMPLETE_LIST" and not transport.script


def test_real_empty_and_metadata_only_pages_are_not_failures():
    api, transport, _ = client([
        ("GET", "/clusters", ok({})),
        ("GET", "/backups?", ok({"unreachable": [], "nextPageToken": ""})),
        ("GET", "/global/addresses", ok({"kind": "compute#addressList", "id": "example",
                                         "warning": {"code": "NO_RESULTS_ON_PAGE"},
                                         "nextPageToken": "p2"})),
        ("GET", "/global/addresses?pageToken=p2", ok({"items": [{"name": "psa"}]})),
        ("GET", "/b/example-bucket/o?", ok({"kind": "storage#objects", "prefixes": []})),
        ("GET", "/connectionProfiles", ok({"connectionProfiles": [{"name": "profile"}]})),
        ("GET", "/streams", ok({"streams": [{"name": "stream", "errors": []}]})),
    ])
    assert api.list_clusters(REGION) == api.list_backups(REGION) == []
    assert api.list_global_addresses() == [{"name": "psa"}]
    assert api.list_objects("example-bucket", "folder/") == []
    assert api.list_connection_profiles(REGION) == [{"name": "profile"}]
    assert api.list_streams(REGION) == [{"name": "stream", "errors": []}]
    assert not transport.script


def test_a_peering_is_not_a_named_resource_but_must_still_identify_a_connection():
    connection = {"network": f"projects/{PROJECT}/global/networks/test",
                  "reservedPeeringRanges": ["test-psa"]}
    api, transport, _ = client([
        ("GET", "/connections?", ok({"connections": [connection]})),
        ("GET", "/connections?", ok({"connections": [{"peering": []}]})),
    ])
    assert api.service_connections("test") == [connection]
    with pytest.raises(GcpError, match="invalid service connection"):
        api.service_connections("test")
    assert not transport.script


def test_service_usage_and_service_networking_and_streams_and_batches_read_plainly() -> None:
    api, transport, _ = client([
        ("GET", "/services/alloydb.googleapis.com", ok({"state": "ENABLED"})),
        ("GET", "/services/datastream.googleapis.com", ok({"state": "DISABLED"})),
        ("GET", "/connections?network=", ok({"connections": [{"peering": "servicenetworking"}]})),
        ("GET", "/streams/s1", ok({"state": "PAUSED"})),
        ("PATCH", "/streams/s1?updateMask=state", ok(operation("op-s"))),
        ("GET", "/batches/b1", Response(404, None, {})),
    ])
    assert api.service_enabled("alloydb.googleapis.com") is True
    assert api.service_enabled("datastream.googleapis.com") is False
    assert api.service_connections("anti-demo-net")[0]["peering"] == "servicenetworking"
    assert api.get_stream(REGION, "s1") == {"state": "PAUSED"}
    assert api.set_stream_state(REGION, "s1", "RUNNING")["name"].endswith("op-s")
    assert transport.calls[-1][2] == {"state": "RUNNING"}
    assert api.get_batch(REGION, "b1") is None
    with pytest.raises(ValueError, match="RUNNING or PAUSED"):
        api.set_stream_state(REGION, "s1", "STOPPED")


def test_a_refusal_naming_the_project_has_it_cut_out() -> None:
    api, _, _ = client([("GET", "/clusters/a", error(
        403, "PERMISSION_DENIED",
        f"Permission denied on resource projects/{PROJECT}/locations/us-west1/clusters/a"))])
    with pytest.raises(GcpError) as refused:
        api.get_cluster(REGION, "a")
    assert PROJECT not in str(refused.value)
    assert "projects/<project>/locations/us-west1/clusters/a" in str(refused.value)
    assert (refused.value.status, refused.value.code) == (403, "PERMISSION_DENIED")


def test_an_empty_project_is_refused_at_construction() -> None:
    with pytest.raises(ValueError, match="project is empty"):
        GcpClient("  ", token_source=lambda: AccessToken("tok"))


@pytest.mark.parametrize("bad", [
    error(403, "PERMISSION_DENIED", "denied"), ok({}), ok({"projectNumber": "not-a-number"}),
    ok({"projectNumber": "123", "projectId": "another-project"}),
    ok({"projectNumber": "123", "error": {}}),
])
def test_only_a_verified_project_number_is_cached_and_only_on_that_client(bad):
    path = f"cloudresourcemanager.googleapis.com/v1/projects/{PROJECT}"
    api, transport, _ = client([
        ("GET", path, bad),
        ("GET", path, ok({"projectId": PROJECT, "projectNumber": "123"})),
    ])
    with pytest.raises(GcpError):
        api.project_number()
    assert api.project_number() == api.project_number() == "123"
    assert len(transport.calls) == 2
    other, _, _ = client([("GET", path, ok({"projectNumber": "456"}))])
    assert other.project_number() == "456"


# Names, labels and bindings: what the inventory, the lease and ALL GONE call -------------------


def test_full_resource_names_map_to_their_apis_paths() -> None:
    from server.gcp_api import IAM, SECRET_MANAGER, STORAGE, api_url, resource_path

    cluster = f"//alloydb.googleapis.com/projects/{PROJECT}/locations/{REGION}/clusters/c"
    assert resource_path(cluster) == f"projects/{PROJECT}/locations/{REGION}/clusters/c"
    assert api_url(cluster) == f"{ALLOYDB}/projects/{PROJECT}/locations/{REGION}/clusters/c"
    # A bucket's full name is its name alone, read under Storage's /b/.
    assert resource_path("//storage.googleapis.com/my-bucket") == "my-bucket"
    assert api_url("//storage.googleapis.com/my-bucket") == f"{STORAGE}/b/my-bucket"
    assert api_url(f"//secretmanager.googleapis.com/projects/{PROJECT}/secrets/s") == (
        f"{SECRET_MANAGER}/projects/{PROJECT}/secrets/s")
    assert api_url(f"//iam.googleapis.com/projects/{PROJECT}/serviceAccounts/a@b") == (
        f"{IAM}/projects/{PROJECT}/serviceAccounts/a@b")
    assert resource_path("projects/x/secrets/s") == "projects/x/secrets/s"
    with pytest.raises(ValueError, match="no API is known"):
        api_url("//unknown.googleapis.com/projects/x")
    with pytest.raises(ValueError, match="not a full resource name"):
        api_url("projects/x")


def test_the_inventorys_readers_ask_each_api_by_name_and_read_absence_as_none() -> None:
    from server.gcp_api import IAM, PUBSUB, SECRET_MANAGER, STORAGE

    account = f"sa@{PROJECT}.iam.gserviceaccount.com"
    api, transport, _ = client([
        ("GET", "/global/networks/net", ok({"name": "net"})),
        ("GET", f"/regions/{REGION}/subnetworks/sub", Response(404, None, {})),
        ("GET", "/global/firewalls/fw", ok({"name": "fw"})),
        ("GET", f"/regions/{REGION}/routers/rt", Response(404, None, {})),
        ("GET", "/global/addresses/psa", ok({"name": "psa"})),
        ("GET", f"/regions/{REGION}/addresses/nat", ok({"name": "nat"})),
        ("GET", f"/serviceAccounts/{account}", Response(404, None, {})),
        ("GET", "/b/bucket-1", ok({"name": "bucket-1"})),
        ("GET", "/secrets/s1", ok({"name": "s1"})),
        ("GET", "/topics/t1", Response(404, None, {})),
        ("GET", "/subscriptions/sub1", ok({"name": "sub1"})),
        ("GET", "/clusters/c", ok({"name": "c"})),
    ])
    assert api.get_network("net") == {"name": "net"}
    assert api.get_subnetwork(REGION, "sub") is None
    assert api.get_firewall("fw") == {"name": "fw"}
    assert api.get_router(REGION, "rt") is None
    assert api.get_global_address("psa") == {"name": "psa"}
    assert api.get_address(REGION, "nat") == {"name": "nat"}
    assert api.get_service_account(account) is None
    assert api.get_bucket("bucket-1") == {"name": "bucket-1"}
    assert api.get_secret("s1") == {"name": "s1"}
    assert api.get_topic("t1") is None
    assert api.get_subscription("sub1") == {"name": "sub1"}
    cluster = f"//alloydb.googleapis.com/projects/{PROJECT}/locations/{REGION}/clusters/c"
    assert api.get_resource(cluster) == {"name": "c"}
    urls = [url for _, url, _ in transport.calls]
    assert urls[0] == f"{COMPUTE}/projects/{PROJECT}/global/networks/net"
    assert urls[6] == f"{IAM}/projects/{PROJECT}/serviceAccounts/{account}"
    assert urls[7] == f"{STORAGE}/b/bucket-1"
    assert urls[8] == f"{SECRET_MANAGER}/projects/{PROJECT}/secrets/s1"
    assert urls[9] == f"{PUBSUB}/projects/{PROJECT}/topics/t1"


def test_the_project_iam_policy_is_read_at_version_three() -> None:
    api, transport, _ = client([("POST", ":getIamPolicy", ok({"bindings": []}))])
    assert api.project_iam_policy() == {"bindings": []}
    method, url, body = transport.calls[0]
    assert url.endswith(f"/projects/{PROJECT}:getIamPolicy")
    assert body == {"options": {"requestedPolicyVersion": 3}}


def test_label_updates_take_each_apis_shape() -> None:
    api, transport, _ = client([
        ("PATCH", "/clusters/c?updateMask=labels", ok(operation("lbl"))),
        ("GET", "/operations/lbl", ok(operation("lbl", done=True, response={}))),
        ("POST", "/instances/vm/setLabels", ok({"name": "op", "status": "DONE"})),
        ("PATCH", "/b/bucket-1", ok({"name": "bucket-1"})),
        ("PATCH", "/secrets/s1?updateMask=labels", ok({"name": "s1"})),
        ("PATCH", "/topics/t1", ok({"name": "t1"})),
        ("PATCH", "/subscriptions/sub1", ok({"name": "sub1"})),
    ])
    api.patch_alloydb_labels(f"projects/{PROJECT}/locations/{REGION}/clusters/c", {"a": "1"})
    api.set_compute_labels(f"projects/{PROJECT}/zones/us-west1-b/instances/vm", {"a": "1"},
                           fingerprint="fp")
    api.patch_bucket_labels("bucket-1", {"a": "1"})
    api.patch_secret_labels(f"projects/{PROJECT}/secrets/s1", {"a": "1"})
    api.patch_pubsub_labels(f"projects/{PROJECT}/topics/t1", {"a": "1"})
    api.patch_pubsub_labels(f"projects/{PROJECT}/subscriptions/sub1", {"a": "1"})

    def written(method: str, fragment: str) -> Any:
        return next(body for called, url, body in transport.calls
                    if called == method and fragment in url)

    assert written("PATCH", "/clusters/c") == {"labels": {"a": "1"}}
    assert written("POST", "/setLabels") == {"labels": {"a": "1"}, "labelFingerprint": "fp"}
    assert written("PATCH", "/b/bucket-1") == {"labels": {"a": "1"}}
    assert written("PATCH", "/secrets/s1") == {"labels": {"a": "1"}}
    assert written("PATCH", "/topics/t1") == {
        "topic": {"name": f"projects/{PROJECT}/topics/t1", "labels": {"a": "1"}},
        "updateMask": "labels"}
    assert written("PATCH", "/subscriptions/sub1") == {
        "subscription": {"name": f"projects/{PROJECT}/subscriptions/sub1", "labels": {"a": "1"}},
        "updateMask": "labels"}


def test_global_addresses_are_listed_by_label_read_and_relabeled_under_a_fingerprint() -> None:
    # Cloud Asset's search refuses compute.googleapis.com/GlobalAddress (the live App, 2026-11-10),
    # so the lease and the presence check reach the PSA reserved range through Compute's own calls.
    base = f"{COMPUTE}/projects/{PROJECT}/global/addresses"
    run_filter = 'labels.anti-demo-run-id="gcp-20260101-0000-0000"'
    psa = {"name": "anti-demo-test-psa", "purpose": "VPC_PEERING", "labelFingerprint": "fp-g",
           "labels": {"anti-demo-run-id": "gcp-20260101-0000-0000"}}
    link = f"{COMPUTE}/projects/{PROJECT}/global/operations/op-g"
    api, transport, _ = client([
        ("GET", "/global/addresses?filter=", ok({"items": [psa], "nextPageToken": "p2"})),
        ("GET", "pageToken=p2", ok({"items": [{"name": "another"}]})),
        ("GET", "/global/addresses/anti-demo-test-psa", ok(psa)),
        ("GET", "/global/addresses/gone", Response(404, None, {})),
        ("POST", "/global/addresses/anti-demo-test-psa/setLabels",
         ok({"name": "op-g", "status": "RUNNING", "selfLink": link})),
        ("GET", "/global/addresses", ok({})),
    ])
    assert [item["name"] for item in api.list_global_addresses(filter=run_filter)] == [
        "anti-demo-test-psa", "another"]
    assert api.get_global_address("anti-demo-test-psa") == psa
    assert api.get_global_address("gone") is None
    # A global operation, returned unwaited as set_compute_labels returns a zone's or a region's.
    assert api.set_global_address_labels("anti-demo-test-psa", {"a": "1"},
                                         fingerprint="fp-g")["selfLink"] == link
    assert api.list_global_addresses() == []
    urls = [url for _, url, _ in transport.calls]
    # AIP-160, URL-encoded: the label is a nested field, its value a quoted string.
    assert urls[0] == f"{base}?filter=labels.anti-demo-run-id%3D%22gcp-20260101-0000-0000%22"
    assert urls[1] == f"{urls[0]}&pageToken=p2"
    assert urls[2:4] == [f"{base}/anti-demo-test-psa", f"{base}/gone"]
    assert transport.calls[4] == ("POST", f"{base}/anti-demo-test-psa/setLabels",
                                  {"labels": {"a": "1"}, "labelFingerprint": "fp-g"})
    assert urls[5] == base  # no filter, no query
    refused, _, _ = client([("GET", "/global/addresses?filter=", error(
        403, "PERMISSION_DENIED", "Required 'compute.globalAddresses.list' permission"))])
    with pytest.raises(GcpError, match="could not be listed: PERMISSION_DENIED") as denied:
        refused.list_global_addresses(filter=run_filter)
    assert (denied.value.status, denied.value.code) == (403, "PERMISSION_DENIED")


def test_an_alloydb_label_update_whose_operation_fails_is_an_error() -> None:
    api, _, _ = client([
        ("PATCH", "/clusters/c?updateMask=labels", ok(operation("lbl"))),
        ("GET", "/operations/lbl", ok(operation("lbl", done=True,
                                                error={"code": 7, "message": "denied"}))),
    ])
    with pytest.raises(GcpError, match="c's labels were not updated: 7: denied"):
        api.patch_alloydb_labels(f"projects/{PROJECT}/locations/{REGION}/clusters/c", {})
