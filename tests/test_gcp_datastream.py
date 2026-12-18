"""server/gcp_datastream.py: Round 6's GCP lane through the real Round6RaceEngine, and the
stream's bodies, states and files over a scripted Google API.

Datastream, Dataproc, the r6 cluster and the Delta history are faked. A bout resumes the paused
stream and submits one merge batch, which lands the order committed after the bell in the history
after a cold start (resume 66 s, first file 20 s, batch 130 s in Phase 0; milliseconds here).
The CA the source profile verifies the instance with is chosen against a local stand-in for its
port on 127.0.0.1, serving certificates each test makes for itself. Identifiers are placeholders.
"""

from __future__ import annotations

import asyncio
import contextlib
import ipaddress
import socket
import ssl
import struct
import threading
from collections.abc import Iterator
from datetime import UTC, datetime, timedelta
from pathlib import Path
from types import SimpleNamespace
from typing import Any

import pytest
from test_gcp_api import client, error, ok, operation
from test_gcp_lanes_setup import _lakebase_rounds, full_manifest
from test_gcp_manifest import datastream_lane

from server import gcp_runtime, live_orders
from server.gcp_api import GcpError, Response
from server.gcp_datastream import (
    DatastreamLaneError,
    Round6DatastreamLane,
    StreamControl,
    certificate_verifies,
    destination_profile_body,
    gs_split,
    new_objects,
    server_certificate,
    server_verification_ca,
    set_stream_state,
    source_profile_body,
    stream_body,
    wait_for_new_object,
    wait_stream_state,
)
from server.gcp_spark import ROUND6_MERGE_RUN_SECONDS, BatchRun, SparkLaneError
from server.gcp_spark_jobs import round6_merge
from server.live_orders import LiveOrder
from server.models import CompetitorId
from server.round6_race import (
    COMPETITOR_LANE,
    LAKEBASE_LANE,
    Round6RaceError,
    Verdict,
    new_bout_orders,
)
from tests.test_round6_race import BASELINE, FakeLane, engine, quiet

PROJECT = "example-project"
REGION = "us-west1"
RUN = "gcp-20260101-0000-0000"
PEM_MARK = "-----BEGIN CERTIFICATE-----"


def test_the_instances_certificate_is_read_as_pem_from_its_direct_port() -> None:
    seen: list[tuple[str, int]] = []

    def handshake(host: str, port: int, timeout: float) -> bytes:
        seen.append((host, port))
        return b"\x30\x03\x02\x01\x01"

    pem = server_certificate("203.0.113.26", 5432, handshake=handshake)
    assert pem.startswith(PEM_MARK) and seen == [("203.0.113.26", 5432)]


# --- The CA Datastream verifies the instance with -------------------------------------------------

PRESENTED = f"{PEM_MARK}\nbGVhZg==\n-----END CERTIFICATE-----\n"
ROOT = f"{PEM_MARK}\ncm9vdA==\n-----END CERTIFICATE-----\n"
OTHER_ROOT = f"{PEM_MARK}\nb3RoZXI=\n-----END CERTIFICATE-----\n"


def test_a_certificate_that_verifies_itself_is_the_ca_and_alloydb_is_asked_for_nothing() -> None:
    # The CN=unused placeholder is its own CA, and is handed to Datastream as before.
    tried: list[tuple[str, int, str]] = []

    def verifies(host: str, port: int, ca: str) -> bool:
        tried.append((host, port, ca))
        return ca == PRESENTED

    assert server_verification_ca(
        "203.0.113.26", 5432, presented=lambda host, port: PRESENTED, verifies=verifies,
        roots=lambda: pytest.fail("AlloyDB was asked for a root CA")) == (
        PRESENTED, "the certificate its port presents")
    assert tried == [("203.0.113.26", 5432, PRESENTED)]


def test_a_chain_is_verified_with_the_first_root_alloydb_offers_that_verifies_it() -> None:
    # 2026-12-09: the port's leaf is not its own CA, so the cluster's root is tried, in order.
    tried: list[str] = []

    def verifies(host: str, port: int, ca: str) -> bool:
        tried.append(ca)
        return ROOT in ca

    def choose(offers: list[str]) -> tuple[str, str]:
        return server_verification_ca("203.0.113.26", 5432, presented=lambda host, port: PRESENTED,
                                      verifies=verifies, roots=lambda: offers)

    assert choose([ROOT, f"{ROOT}{OTHER_ROOT}"]) == (ROOT, "its cluster's root CA")
    assert tried == [PRESENTED, ROOT]  # the first that verifies; the bundle after it is not tried
    tried.clear()
    assert choose([OTHER_ROOT, ROOT]) == (ROOT, "its cluster's root CA")
    assert tried == [PRESENTED, OTHER_ROOT, ROOT]


def test_a_chain_no_offered_root_verifies_leaves_datastream_no_ca_and_says_why() -> None:
    def choose(offers: list[str]) -> tuple[str, str]:
        return server_verification_ca("203.0.113.26", 5432, presented=lambda host, port: PRESENTED,
                                      verifies=lambda host, port, ca: False, roots=lambda: offers)

    with pytest.raises(DatastreamLaneError, match="AlloyDB offered no root CA for its cluster") as (
            nothing):
        choose([])
    with pytest.raises(DatastreamLaneError, match="the root CA AlloyDB offers for its cluster does "
                                                  "not verify the port either") as refused:
        choose([ROOT])
    for raised in (nothing, refused):
        message = str(raised.value)
        assert "does not verify itself" in message and "no CA to use" in message
        assert "203.0.113" not in message and "5432" not in message  # no address in the error
    assert str(nothing.value) != str(refused.value)


#: PostgreSQL's SSLRequest, which a client sends before it asks the port for TLS.
SSL_REQUEST = struct.pack("!II", 8, 80877103)


def der(pem: str) -> bytes:
    return ssl.PEM_cert_to_DER_cert(pem)


def cluster_pki(tmp_path: Path) -> SimpleNamespace:
    """A cluster's certificates as port 5432 presented them on 2026-12-09, made for one test and
    kept in memory and `tmp_path` alone: the cluster's root, an intermediate (a CA, path length 0)
    and a leaf for 127.0.0.1, served with the intermediate; another cluster's root of the same
    name; and a self-signed placeholder like ``CN=unused``. Each is PEM; ``chain`` and ``alone``
    are the (certificates, key) files the two kinds of port serve."""

    pytest.importorskip("cryptography")
    from cryptography import x509
    from cryptography.hazmat.primitives import hashes, serialization
    from cryptography.hazmat.primitives.asymmetric import ec
    from cryptography.x509.oid import NameOID

    begins = datetime.now(UTC) - timedelta(hours=1)

    def issue(name: str, key: Any, *, signer: tuple[Any, Any] | None = None, ca: bool,
              path_length: int | None = None, names: tuple[Any, ...] = ()) -> Any:
        """`name`'s certificate for `key`, signed by `signer` (a certificate and its key), or
        self-signed."""

        subject = x509.Name([x509.NameAttribute(NameOID.COMMON_NAME, name)])
        issuer, signing_key = (signer[0].subject, signer[1]) if signer else (subject, key)
        builder = (x509.CertificateBuilder().subject_name(subject).issuer_name(issuer)
                   .public_key(key.public_key()).serial_number(x509.random_serial_number())
                   .not_valid_before(begins).not_valid_after(begins + timedelta(days=1))
                   .add_extension(x509.BasicConstraints(ca=ca, path_length=path_length),
                                  critical=True))
        if names:
            builder = builder.add_extension(x509.SubjectAlternativeName(list(names)),
                                            critical=False)
        return builder.sign(signing_key, hashes.SHA256())

    def text(certificate: Any) -> str:
        return certificate.public_bytes(serialization.Encoding.PEM).decode("ascii")

    def served(name: str, certificates: list[Any], key: Any) -> tuple[Path, Path]:
        chain, private = tmp_path / f"{name}.pem", tmp_path / f"{name}.key"
        chain.write_text("".join(text(item) for item in certificates), encoding="ascii")
        private.write_bytes(key.private_bytes(serialization.Encoding.PEM,
                                              serialization.PrivateFormat.PKCS8,
                                              serialization.NoEncryption()))
        return chain, private

    root_key, middle_key, leaf_key, other_key, alone_key = (
        ec.generate_private_key(ec.SECP256R1()) for _ in range(5))
    root = issue("root.alloydb", root_key, ca=True)
    intermediate = issue("server.alloydb", middle_key, signer=(root, root_key), ca=True,
                         path_length=0)
    leaf = issue("instance.server.alloydb", leaf_key, signer=(intermediate, middle_key), ca=False,
                 names=(x509.IPAddress(ipaddress.ip_address("127.0.0.1")),
                        x509.DNSName("localhost")))
    other_root = issue("root.alloydb", other_key, ca=True)
    placeholder = issue("unused", alone_key, ca=False, names=(x509.DNSName("localhost"),))
    return SimpleNamespace(
        root=text(root), intermediate=text(intermediate), leaf=text(leaf),
        other_root=text(other_root), placeholder=text(placeholder),
        chain=served("chain", [leaf, intermediate], leaf_key),
        alone=served("placeholder", [placeholder], alone_key))


@contextlib.contextmanager
def postgres_port(served: tuple[Path, Path] | None, *,
                  answer: bytes = b"S") -> Iterator[tuple[int, list[bytes]]]:
    """A stand-in for AlloyDB's direct port on 127.0.0.1, for one client after another until the
    block ends: it reads each client's first 8 bytes, answers `answer`, and after ``S`` serves TLS
    with `served` (certificates and key). Yields the port and the 8 bytes each client sent."""

    context = None
    if served is not None:
        context = ssl.SSLContext(ssl.PROTOCOL_TLS_SERVER)
        context.load_cert_chain(*served)
    listener = socket.create_server(("127.0.0.1", 0))
    listener.settimeout(0.1)
    requests: list[bytes] = []
    done = threading.Event()

    def serve() -> None:
        while not done.is_set():
            try:
                accepted, _ = listener.accept()
            except TimeoutError:
                continue
            except OSError:
                return
            with accepted:
                try:
                    accepted.settimeout(5.0)
                    request = b""
                    while len(request) < 8 and (more := accepted.recv(8 - len(request))):
                        request += more
                    requests.append(request)
                    accepted.sendall(answer)
                    if context is not None and answer == b"S":
                        with context.wrap_socket(accepted, server_side=True):
                            pass
                except OSError:
                    pass  # a client that refused the certificate, or hung up

    thread = threading.Thread(target=serve, daemon=True)
    thread.start()
    try:
        yield listener.getsockname()[1], requests
    finally:
        done.set()
        thread.join(timeout=5.0)
        listener.close()


def test_a_ca_verifies_a_chain_only_as_the_root_the_port_does_not_send(tmp_path: Path) -> None:
    # 2026-12-09: Datastream refused the leaf, the intermediate and the pair as the CA and took
    # the cluster's root, in either order beside the intermediate. A handshake that allows no
    # partial chain answers the same, on every Python CI runs.
    pki = cluster_pki(tmp_path)
    with postgres_port(pki.chain) as (port, requests):
        def verifies(ca: str) -> bool:
            return certificate_verifies("127.0.0.1", port, ca)

        assert verifies(pki.leaf) is False
        assert verifies(pki.intermediate) is False
        assert verifies(pki.leaf + pki.intermediate) is False
        assert verifies(pki.root) is True
        assert verifies(pki.root + pki.intermediate) is True
        assert verifies(pki.intermediate + pki.root) is True
        assert verifies(pki.other_root) is False  # another cluster's root, of the same name
        # The installer's own reads end to end: the port's leaf, then the root that verifies it.
        presented = server_certificate("127.0.0.1", port)
        chosen = server_verification_ca("127.0.0.1", port,
                                        roots=lambda: [pki.other_root, pki.root])
    assert der(presented) == der(pki.leaf)
    assert chosen == (pki.root, "its cluster's root CA")
    assert requests and set(requests) == {SSL_REQUEST}


def test_a_self_signed_placeholder_verifies_as_its_own_ca_and_with_no_other(tmp_path: Path) -> None:
    pki = cluster_pki(tmp_path)
    with postgres_port(pki.alone) as (port, _):
        assert certificate_verifies("127.0.0.1", port, pki.placeholder) is True
        assert certificate_verifies("127.0.0.1", port, pki.root) is False
        chosen, which = server_verification_ca(
            "127.0.0.1", port, roots=lambda: pytest.fail("AlloyDB was asked for a root CA"))
    assert der(chosen) == der(pki.placeholder) and which == "the certificate its port presents"


def test_a_port_that_offers_no_tls_is_an_error_not_a_failed_verification(tmp_path: Path) -> None:
    pki = cluster_pki(tmp_path)
    with postgres_port(None, answer=b"N") as (port, requests):
        with pytest.raises(DatastreamLaneError, match="did not offer TLS"):
            certificate_verifies("127.0.0.1", port, pki.root)
        with pytest.raises(DatastreamLaneError, match="did not offer TLS"):
            server_certificate("127.0.0.1", port)
    assert requests == [SSL_REQUEST, SSL_REQUEST]


def test_the_profiles_and_the_stream_take_the_shapes_phase_zero_proved() -> None:
    labels = {"anti-demo-run-id": RUN}
    source = source_profile_body(display_name="r6", host="203.0.113.26", port=5432,
                                 username="round6_replication", password="Pw-1aB", database="d",
                                 ca_certificate=f"{PEM_MARK}\nMA==\n-----END CERTIFICATE-----\n",
                                 labels=labels)
    # Server-only verification against the port's own certificate (gcloud offers mutual TLS alone).
    assert source["postgresqlProfile"]["sslConfig"] == {
        "serverVerification": {"caCertificate": source["postgresqlProfile"]["sslConfig"]
                               ["serverVerification"]["caCertificate"]}}
    assert source["staticServiceIpConnectivity"] == {} and source["labels"] == labels
    with pytest.raises(DatastreamLaneError):
        source_profile_body(display_name="r6", host="h", port=5432, username="u", password="p",
                            database="d", ca_certificate="not a certificate", labels={})
    destination = destination_profile_body(display_name="b", bucket="example-anti-demo-bucket",
                                           root_path="/r6/datastream", labels=labels)
    assert destination["gcsProfile"] == {"bucket": "example-anti-demo-bucket",
                                         "rootPath": "/r6/datastream"}
    stream = stream_body(display_name="s", source_profile="p/src", destination_profile="p/dst",
                         schema="round6", table="live_orders", publication="anti_demo_round6",
                         replication_slot="anti_demo_round6", path="/round6", labels=labels)
    postgres = stream["sourceConfig"]["postgresqlSourceConfig"]
    assert postgres["publication"] == "anti_demo_round6"
    assert postgres["replicationSlot"] == "anti_demo_round6"
    assert postgres["includeObjects"] == {"postgresqlSchemas": [
        {"schema": "round6", "postgresqlTables": [{"table": "live_orders"}]}]}
    gcs = stream["destinationConfig"]["gcsDestinationConfig"]
    assert gcs == {"path": "/round6", "fileRotationMb": 1, "fileRotationInterval": "15s",
                   "avroFileFormat": {}}
    assert stream["backfillAll"] == {} and "backfillNone" not in stream
    with pytest.raises(DatastreamLaneError):
        stream_body(display_name="s", source_profile="a", destination_profile="b", schema="s",
                    table="t", publication="p", replication_slot="r", path="round6", labels={})


def test_a_state_change_is_followed_through_the_operation_and_then_the_stream() -> None:
    api, transport, _ = client([
        ("PATCH", "/streams/r6-stream?updateMask=state", ok(operation("resume"))),
        ("GET", "/operations/resume", ok(operation("resume", done=True, response={}))),
        ("GET", "/streams/r6-stream", ok({"state": "STARTING"})),
        ("GET", "/streams/r6-stream", ok({"state": "RUNNING"})),
    ])
    set_stream_state(api, REGION, "r6-stream", "RUNNING", sleep=lambda _s: None,
                     clock=lambda: 0.0)
    patch = next(body for method, _, body in transport.calls if method == "PATCH")
    assert patch == {"state": "RUNNING"}
    failed, _, _ = client([("GET", "/streams/r6-stream", ok({"state": "FAILED_PERMANENTLY"}))])
    with pytest.raises(DatastreamLaneError, match="FAILED_PERMANENTLY"):
        wait_stream_state(failed, REGION, "r6-stream", ("RUNNING",), sleep=lambda _s: None)


def test_the_streams_control_pauses_a_reading_stream_and_leaves_a_paused_one_alone() -> None:
    api, transport, _ = client([
        ("GET", "/streams/r6-stream", ok({"state": "RUNNING"})),
        ("PATCH", "/streams/r6-stream?updateMask=state", ok(operation("pause"))),
        ("GET", "/operations/pause", ok(operation("pause", done=True, response={}))),
        ("GET", "/streams/r6-stream", ok({"state": "PAUSED"})),
        ("GET", "/streams/r6-stream", ok({"state": "PAUSED"})),
    ])
    control = StreamControl(api, REGION, "r6-stream", clock=lambda: 0.0, sleep=lambda _s: None)
    assert control.pause() == "PAUSED"
    assert control.pause() == "PAUSED"  # a paused stream: one read, no PATCH
    assert len([call for call in transport.calls if call[0] == "PATCH"]) == 1
    gone, _, _ = client([("GET", "/streams/r6-stream", Response(404, None, {}))])
    with pytest.raises(DatastreamLaneError, match="does not exist"):
        StreamControl(gone, REGION, "r6-stream").pause()


@pytest.mark.parametrize("payload", [{}, {"state": "UNKNOWN"}, {"state": "FAILED"}])
def test_pausing_never_certifies_an_ambiguous_or_failed_stream(payload) -> None:
    api, _, _ = client([("GET", "/streams/r6-stream", ok(payload))])
    with pytest.raises(DatastreamLaneError, match="not confirmed paused"):
        StreamControl(api, REGION, "r6-stream").pause()


def test_park_waits_for_a_start_before_pausing_and_bounds_the_wait() -> None:
    ticks = [0.0]
    starting = ("GET", "/streams/r6-stream", ok({"state": "STARTING"}))
    api, transport, _ = client([
        starting, starting,
        ("GET", "/streams/r6-stream", ok({"state": "RUNNING"})),
        ("PATCH", "/streams/r6-stream?updateMask=state", ok(operation("pause", done=True))),
        ("GET", "/streams/r6-stream", ok({"state": "PAUSED"})),
        starting, starting, starting,
    ])
    control = StreamControl(api, REGION, "r6-stream", clock=lambda: ticks[0],
                            sleep=lambda _s: ticks.__setitem__(0, ticks[0] + 600))
    assert control.pause() == "PAUSED"
    with pytest.raises(DatastreamLaneError, match="still STARTING"):
        control.pause()
    assert not transport.script


@pytest.mark.parametrize(("status", "code", "attempts"), [
    (400, "INVALID_ARGUMENT", 1), (403, "PERMISSION_DENIED", 1),
    (401, "UNAUTHENTICATED", 2), (429, "RESOURCE_EXHAUSTED", 5),
])
def test_a_refused_resume_checks_stream_without_waiting_for_activation(status, code, attempts):
    refused = ("PATCH", "/streams/r6-stream", error(status, code, "resume refused"))
    api, transport, _ = client([refused] * attempts + [
        ("GET", "/streams/r6-stream", ok({"state": "PAUSED"})),
        ("PATCH", "/streams/r6-stream", ok(operation("retry", done=True))),
        ("GET", "/streams/r6-stream", ok({"state": "RUNNING"})),
        ("PATCH", "/streams/r6-stream", ok(operation("pause", done=True))),
        ("GET", "/streams/r6-stream", ok({"state": "PAUSED"})),
    ])
    control = StreamControl(api, REGION, "r6-stream",
                            sleep=lambda _s: pytest.fail("waited for a refused resume"))
    with pytest.raises(GcpError, match="resume refused") as refusal:
        control.resume()
    assert (refusal.value.status, refusal.value.code) == (status, code)
    assert control.pause() == "PAUSED"
    assert [method for method, *_ in transport.calls] == ["PATCH"] * attempts + ["GET"]
    control.resume()  # the next bell can submit normally
    assert control.pause() == "PAUSED"
    assert not transport.script


def test_a_gateway_error_is_not_replayed_into_a_misleading_refusal():
    ticks = [0.0]
    api, transport, _ = client([
        ("PATCH", "/streams/r6-stream", error(503, "UNAVAILABLE", "lost upstream")),
        ("PATCH", "/streams/r6-stream", error(403, "PERMISSION_DENIED", "retry refused")),
        ("GET", "/streams/r6-stream", ok({"state": "PAUSED"})),
        ("GET", "/streams/r6-stream", ok({"state": "PAUSED"})),
    ])
    control = StreamControl(api, REGION, "r6-stream", clock=lambda: ticks[0],
                            sleep=lambda _s: ticks.__setitem__(0, ticks[0] + 600))
    with pytest.raises(GcpError) as ambiguous:
        control.resume()
    assert ambiguous.value.status == 503
    with pytest.raises(DatastreamLaneError, match="PAUSED"):
        control.pause()
    with pytest.raises(DatastreamLaneError, match="pending resume"):
        control.resume()
    assert [method for method, *_ in transport.calls] == ["PATCH", "GET", "GET"]


@pytest.mark.parametrize(("answer", "failure"), [
    (OSError("lost response"), "no answer"),
    (GcpError("unknown prior sends", status=403), "unknown prior sends"),
    (ok({}), None),
], ids=["lost", "status-alone", "no-handle"])
def test_an_unconfirmed_resume_stays_owed_across_park_attempts(answer, failure) -> None:
    ticks = [0.0]
    paused = ("GET", "/streams/r6-stream", ok({"state": "PAUSED"}))
    api, transport, _ = client([
        ("PATCH", "/streams/r6-stream", answer),
        paused, paused, paused,  # first park reaches the bound
        paused,  # the next park still can't trust the pre-bell state
        ("GET", "/streams/r6-stream", ok({"state": "STARTING"})),
        ("GET", "/streams/r6-stream", ok({"state": "RUNNING"})),
        ("PATCH", "/streams/r6-stream", ok(operation("pause", done=True))),
        paused, paused,
    ])
    control = StreamControl(api, REGION, "r6-stream", clock=lambda: ticks[0],
                            sleep=lambda _s: ticks.__setitem__(0, ticks[0] + 300))
    if failure:
        with pytest.raises(GcpError, match=failure):
            control.resume()
    else:
        assert control.resume() == {}
    with pytest.raises(DatastreamLaneError, match="PAUSED"):
        control.pause()
    with pytest.raises(DatastreamLaneError, match="pending resume"):
        control.resume()
    assert control.pause() == "PAUSED"
    assert control.pause() == "PAUSED"  # the next Prepare needs just one read
    assert [body["state"] for method, _, body in transport.calls if method == "PATCH"] == [
        "RUNNING", "PAUSED"]
    assert not transport.script


@pytest.mark.parametrize("transition", ["RUNNING", "PAUSED"])
def test_an_unknown_operation_outcome_never_proves_pause(monkeypatch, transition) -> None:
    initial = "RUNNING" if transition == "PAUSED" else "PAUSED"
    api, _, _ = client([
        ("GET", "/streams/r6-stream", ok({"state": initial})),
        ("PATCH", "/streams/r6-stream", ok(operation("move"))),
        ("GET", "/streams/r6-stream", ok({"state": "PAUSED"})),
    ])
    monkeypatch.setattr(api, "wait_operation", lambda *a, **kw: ("Timeout", {}))
    control = StreamControl(api, REGION, "r6-stream")
    if transition == "RUNNING":
        control.resume()
    with pytest.raises(DatastreamLaneError, match="Timeout"):
        control.pause()


def test_the_streams_first_file_is_an_avro_under_its_own_prefix_since_the_start() -> None:
    since = datetime(2026, 11, 10, 3, 0, tzinfo=UTC)
    older = {"name": "r6/datastream/round6/a.avro", "timeCreated": "2026-11-10T02:59:00Z"}
    newer = {"name": "r6/datastream/round6/b.avro", "timeCreated": "2026-11-10T03:00:24Z"}
    assert new_objects([newer, older], since) == [newer]
    api, transport, _ = client([
        ("GET", "/b/example-anti-demo-bucket/o?prefix=r6%2Fdatastream%2Fround6%2F",
         ok({"items": [older, {**newer, "name": "r6/datastream/round60/other.avro"},
                       {**newer, "name": "r6/datastream/round6/marker"},
                       {**newer, "size": "0"}, {**newer, "timeCreated": "unknown"}]})),
        ("GET", "/b/example-anti-demo-bucket/o?prefix=r6%2Fdatastream%2Fround6%2F",
         ok({"items": [older, newer]})),
    ])
    found = wait_for_new_object(api, "example-anti-demo-bucket", "r6/datastream/round6", since,
                                sleep=lambda _s: None, clock=lambda: 0.0)
    assert found == newer and not transport.script
    assert gs_split("gs://example-anti-demo-bucket/r6/datastream/round6/") == (
        "example-anti-demo-bucket", "r6/datastream/round6")


def test_datastreams_addresses_and_profiles_go_through_the_client() -> None:
    api, transport, _ = client([
        ("GET", ":fetchStaticIps", ok({"staticIps": ["203.0.113.1", "203.0.113.2"]})),
        ("POST", "/connectionProfiles?connectionProfileId=r6-src", Response(503, None, {})),
    ])
    assert api.fetch_datastream_static_ips(REGION) == ["203.0.113.1", "203.0.113.2"]
    with pytest.raises(GcpError):
        api.create_connection_profile(REGION, "r6-src", {"displayName": "x"})
    # A profile create carries a password, so it is never sent twice on a silent server error.
    assert len([call for call in transport.calls if call[0] == "POST"]) == 1


def test_an_object_upload_sends_the_bytes_with_their_content_type() -> None:
    from server.gcp_api import AccessToken, GcpClient

    sent: list[tuple[str, str, dict[str, str], bytes | None]] = []

    def transport(method: str, url: str, headers: Any, data: bytes | None,
                  timeout: float) -> Response:
        sent.append((method, url, dict(headers), data))
        return Response(200, {"name": "spark/jobs/x.py", "size": "4"}, {})

    api = GcpClient(PROJECT, token_source=lambda: AccessToken("tok"), transport=transport,
                    sleep=lambda _s: None)
    assert api.upload_object("example-anti-demo-bucket", "spark/jobs/x.py", b"abcd",
                             content_type="text/x-python")["size"] == "4"
    method, url, headers, data = sent[0]
    assert method == "POST" and "/upload/storage/v1/b/example-anti-demo-bucket/o?" in url
    assert "name=spark%2Fjobs%2Fx.py" in url and "uploadType=media" in url
    assert data == b"abcd" and headers["Content-Type"] == "text/x-python"


def test_bucket_policies_and_the_project_number_go_through_the_client() -> None:
    api, _, _ = client([
        ("GET", "/b/example-anti-demo-bucket/iam?optionsRequestedPolicyVersion=3",
         ok({"etag": "e1", "bindings": []})),
        ("PUT", "/b/example-anti-demo-bucket/iam", ok({"etag": "e2", "bindings": []})),
        ("GET", "/projects/example-project", ok({"projectNumber": "123456789012"})),
    ])
    assert api.bucket_iam_policy("example-anti-demo-bucket")["etag"] == "e1"
    api.set_bucket_iam_policy("example-anti-demo-bucket", {"etag": "e1", "bindings": []})
    assert api.project_number() == "123456789012"


# --- The lane through the real engine -------------------------------------------------------------

BELL = datetime(2026, 11, 10, 3, 0, 0, 123456, tzinfo=UTC)
AVRO_FILES = [
    ("backfill.avro", int((BELL - timedelta(minutes=1)).timestamp() * 1000)),
    ("changes.avro", int((BELL + timedelta(seconds=20)).timestamp() * 1000)),
]


class World:
    """The r6 cluster (orders with their commit tick), the stream, and the history they land in."""

    def __init__(self) -> None:
        self.now = BELL
        self.checkouts_committed = threading.Event()
        self.clock = 0
        self.source: dict[str, tuple[LiveOrder, int]] = {BASELINE.order_id: (BASELINE, 0)}
        self.history: dict[str, tuple[LiveOrder, int]] = {}
        self.stream_state = "PAUSED"
        self.stream_events: list[str] = []
        # The tick the stream last paused at: its slot holds every order committed after it.
        self.paused_at = 0


class FakeOrders:
    def __init__(self, world: World) -> None:
        self.world = world

    async def read(self, order_id: str) -> LiveOrder | None:
        held = self.world.source.get(order_id)
        return held[0] if held else None

    async def commit(self, order: LiveOrder) -> None:
        self.world.clock += 1
        self.world.source[order.order_id] = (order, self.world.clock)
        if self.world.clock == 2:
            self.world.checkouts_committed.set()

    async def delete(self, order: LiveOrder) -> None:
        self.world.source.pop(order.order_id, None)

    async def residue(self) -> list[LiveOrder]:
        return [order for order, _ in self.world.source.values() if order != BASELINE]


class FakeHistory:
    def __init__(self, world: World) -> None:
        self.world = world

    async def newest_committed_at(self) -> str | None:
        stamps = [at for _, at in self.world.history.values()]
        return str(max(stamps)) if stamps else None

    async def holds(self, order: LiveOrder) -> bool:
        return self.world.history.get(order.order_id, (None, 0))[0] == order

    async def copies(self, order: LiveOrder) -> int:
        return int(await self.holds(order))

    async def committed_at(self, order: LiveOrder) -> str | None:
        held = self.world.history.get(order.order_id)
        return str(held[1]) if held else None

    async def applied_at(self, order: LiveOrder) -> str | None:
        return "2026-11-10T03:03:00Z" if await self.holds(order) else None


class FakeStream:
    """`StreamControl`'s verbs, with an optional barrier before the resume response."""

    def __init__(self, world: World, *, fails: bool = False, after_checkouts: bool = False) -> None:
        self.world = world
        self.stream = "r6-stream"
        self.fails = fails
        self.after_checkouts = after_checkouts

    def state(self) -> str | None:
        return "FAILED" if self.fails else self.world.stream_state

    def resume(self) -> dict[str, Any]:
        if self.after_checkouts:
            assert self.world.checkouts_committed.wait(timeout=2), "checkouts did not commit"
            # The stream made the changes file before the client got its response.
            self.world.now = BELL + timedelta(minutes=1)
        self.world.stream_events.append("resume")
        self.world.stream_state = "RUNNING"
        return {"name": "op"}

    def pause(self, notify: Any = None) -> str | None:
        if self.world.stream_state in ("RUNNING", "STARTING"):
            self.world.stream_events.append("pause")
            self.world.stream_state = "PAUSED"
            self.world.paused_at = self.world.clock
        return self.world.stream_state


class FakeMergeJob:
    """A merge batch lands the orders committed after the bell once its cold start ends, as long
    as the stream is running."""

    def __init__(self, world: World, *, ends: str = "SUCCEEDED",
                 delivers: bool = True) -> None:
        self.world = world
        self.ends = ends
        self.delivers = delivers
        self.runs: list[dict[str, Any]] = []
        self.parks = 0

    def start(self, batch: str, body: dict[str, Any]) -> str:
        args = round6_merge.parse_arguments(body["pysparkBatch"]["args"])
        self.runs.append({"id": batch, "args": args, "reads": 0,
                          "tick": self.world.paused_at, "clock_at_start": self.world.clock,
                          "cancelled": False, "done": False})
        return batch

    def _state(self, run: dict[str, Any]) -> str:
        if run["cancelled"]:
            return "CANCELLED"
        if run["reads"] < 6:  # cold start in verifier reads, not elapsed wall-clock time
            return "RUNNING"
        if (self.ends == "SUCCEEDED" and not run["done"] and self.delivers
                and self.world.stream_state == "RUNNING"):
            # The slot governs what was captured; the submitted --since governs what Spark
            # reads. A cutoff taken after resume would miss the replay, even with clock skew.
            cutoff = round6_merge.since_millis(run["args"].since)
            files = round6_merge.new_avro_files(AVRO_FILES, cutoff, merged=[])
            for order_id, (order, at) in self.world.source.items():
                path = "changes.avro" if at > run["tick"] else "backfill.avro"
                if path in files:
                    self.world.history[order_id] = (order, at)
            run["done"] = True
        return self.ends

    def run(self, batch: str) -> BatchRun:
        run = next(item for item in self.runs if item["id"] == batch)
        return BatchRun(batch_id=batch, state=self._state(run), created_at=None, ended_at=None)

    def active_batches(self) -> list[BatchRun]:
        return [self.run(item["id"]) for item in self.runs if self._state(item) == "RUNNING"]

    def park(self, notify: Any = None) -> list[str]:
        self.parks += 1
        for item in self.runs:
            if self._state(item) == "RUNNING":
                item["cancelled"] = True
        return []


class WatchedHistory(FakeHistory):
    """The verifier's reads also let a finished batch land, as Dataproc's would on its own."""

    def __init__(self, world: World, job: FakeMergeJob) -> None:
        super().__init__(world)
        self.job = job

    async def holds(self, order: LiveOrder) -> bool:
        for run in self.job.runs:
            run["reads"] += 1
            self.job._state(run)
        return await super().holds(order)


def gcp_lane(*, ends: str = "SUCCEEDED", delivers: bool = True,
             after_checkouts: bool = False) -> tuple[Round6DatastreamLane, World, FakeMergeJob]:
    world = World()
    job = FakeMergeJob(world, ends=ends, delivers=delivers)
    stream = FakeStream(world, after_checkouts=after_checkouts)

    # Use the App's actual batch builder, without constructing either provider's client.
    manifest = _lakebase_rounds(full_manifest(round6=datastream_lane()))
    with pytest.MonkeyPatch.context() as patch:
        patch.setattr(live_orders, "WorkspaceClient", lambda **kw: SimpleNamespace())
        patch.setattr(gcp_runtime, "app_gcp_client", lambda _manifest: SimpleNamespace())
        runtime = gcp_runtime.build_gcp_round6_race_engine(manifest, CompetitorId.ALLOYDB_POSTGRES)

    lane = Round6DatastreamLane(stream, job, FakeOrders(world),  # type: ignore[arg-type]
                                WatchedHistory(world, job), runtime.lanes[1]._merge_batch,
                                now=lambda: world.now)
    return lane, world, job


def bout(race: Any) -> Any:
    async def run() -> Any:
        arm = await race.prepare(quiet)
        order, guardrail = new_bout_orders(BASELINE)
        return await race.run(arm, order, guardrail, quiet)

    return asyncio.run(run())


def test_prepare_parks_the_batches_and_pauses_the_stream_and_starts_nothing() -> None:
    lane, world, job = gcp_lane()
    world.stream_state = "RUNNING"
    asyncio.run(lane.confirm_parked(quiet))
    assert world.stream_events == ["pause"] and job.parks == 1 and not job.runs


async def test_an_early_towel_waits_out_the_bells_pending_resume(monkeypatch) -> None:
    lane, world, job = gcp_lane()
    inspecting, activated = threading.Event(), threading.Event()
    cancel = job.park
    reads = []

    def park(notify):
        # The stream still looked PAUSED at the first check. The resume lands while
        # Spark cancellation is in flight, before the two workers join.
        assert inspecting.wait(timeout=2)
        world.stream_state = "RUNNING"
        activated.set()
        return cancel(notify)

    def read(region, stream):
        # Even the first GET after the operation completes can be stale.
        reads.append(world.stream_state if reads else "PAUSED")
        inspecting.set()
        return {"state": reads[-1]}

    def move(region, stream, state):
        world.stream_events.append(state)
        if state == "PAUSED":
            assert world.stream_state == "RUNNING"
            world.stream_state = state
        return operation(state)

    def wait(service, op, *, bound_seconds):
        assert job.runs, "the bell must not wait for Datastream before submitting Spark"
        if op == operation("RUNNING"):
            inspecting.set()
            assert activated.wait(timeout=2)
        return "Succeeded", {}

    api = SimpleNamespace(get_stream=read, set_stream_state=move, wait_operation=wait)
    lane._stream = StreamControl(api, REGION, "r6-stream", sleep=lambda _s: None)
    monkeypatch.setattr(job, "park", park)
    await lane.start()
    assert job.runs and not inspecting.is_set()
    await lane.park(quiet)
    assert job.runs[0]["cancelled"] and world.stream_state == "PAUSED"
    assert world.stream_events == ["RUNNING", "PAUSED"]
    assert reads == ["PAUSED", "RUNNING", "PAUSED"]


@pytest.mark.parametrize("verb", ["confirm_parked", "park"])
def test_a_batch_park_failure_does_not_skip_the_pause(monkeypatch, verb) -> None:
    lane, world, job = gcp_lane()
    world.stream_state = "RUNNING"

    def refused(_notify: Any) -> None:
        raise SparkLaneError("cancel refused")

    monkeypatch.setattr(job, "park", refused)
    with pytest.raises(SparkLaneError, match="cancel refused"):
        asyncio.run(getattr(lane, verb)(quiet))
    assert world.stream_events == ["pause"] and world.stream_state == "PAUSED"


@pytest.mark.parametrize("cancel_fails", [False, True])
def test_park_reports_a_pause_failure_even_if_cancel_also_fails(monkeypatch, cancel_fails) -> None:
    lane, _, job = gcp_lane()

    def cancel(_notify: Any) -> None:
        raise SparkLaneError("cancel refused")

    def pause(_notify: Any) -> None:
        raise DatastreamLaneError("pause refused")

    monkeypatch.setattr(lane._stream, "pause", pause)
    if cancel_fails:
        monkeypatch.setattr(job, "park", cancel)
        with pytest.raises(Round6RaceError, match="cancel refused.*pause refused"):
            asyncio.run(lane.park(quiet))
    else:
        with pytest.raises(DatastreamLaneError, match="pause refused"):
            asyncio.run(lane.park(quiet))
        assert job.parks == 1


@pytest.mark.parametrize("verb", ["confirm_parked", "park"])
def test_a_stream_that_never_started_cannot_confirm_pause(verb) -> None:
    lane, world, _ = gcp_lane()
    world.stream_state = "NOT_STARTED"
    with pytest.raises(Round6RaceError, match="never started"):
        asyncio.run(getattr(lane, verb)(quiet))


def test_a_bout_resumes_the_stream_submits_one_merge_batch_and_verifies() -> None:
    lane, world, job = gcp_lane()
    race = engine(FakeLane(LAKEBASE_LANE, "Lakebase"), lane)

    result = bout(race)

    # The stream was already paused between bouts, so Prepare moved nothing; the bell resumed it.
    assert world.stream_events == ["resume"]
    assert len(job.runs) == 1 and job.runs[0]["id"].startswith("adr6-")
    batch = job.runs[0]["id"]
    since = datetime.fromisoformat(job.runs[0]["args"].since)
    assert since == BELL and job.runs[0]["args"].run_seconds == ROUND6_MERGE_RUN_SECONDS
    outcome = result.outcomes[COMPETITOR_LANE]
    assert outcome.verified
    # The keys the room's replay reads.
    assert outcome.evidence["spark_batch"] == batch
    assert outcome.evidence["stream_started_at"] == since.isoformat()
    assert outcome.evidence["spark_applied_at"] == "2026-11-10T03:03:00Z"
    assert outcome.evidence["stream_state"] == "RUNNING"
    assert result.resolution.verdict is Verdict.WIN and result.resolution.winner == LAKEBASE_LANE


def test_the_order_lands_when_the_bells_thread_submits_the_batch_after_both_checkouts() -> None:
    """The bell resumes the stream and submits the batch in a worker thread while the loop commits
    the checkout and the guardrail's order; on GitHub's runner the thread got there after both.
    The stream's slot holds everything committed since it paused, so the order lands anyway."""

    lane, world, job = gcp_lane(after_checkouts=True)
    result = bout(engine(FakeLane(LAKEBASE_LANE, "Lakebase"), lane, now=lambda: BELL))

    # Both checkouts (the bout's and the guardrail's) committed before the batch was submitted.
    assert job.runs[0]["clock_at_start"] == 2 and job.runs[0]["tick"] == 0
    assert datetime.fromisoformat(job.runs[0]["args"].since) == result.rung_at < world.now
    assert set(world.history) == {result.order.order_id, result.guardrail_order.order_id}
    outcome = result.outcomes[COMPETITOR_LANE]
    assert outcome.verified, outcome
    assert result.resolution.verdict is Verdict.WIN and result.resolution.winner == LAKEBASE_LANE


def test_a_cutoff_taken_after_the_replay_misses_both_checkouts() -> None:
    # Negative control: the fake must not deliver just because the slot had the two orders.
    lane, world, job = gcp_lane(after_checkouts=True)
    world.now = BELL + timedelta(minutes=1)
    result = bout(engine(FakeLane(LAKEBASE_LANE, "Lakebase"), lane, now=lambda: BELL))
    assert datetime.fromisoformat(job.runs[0]["args"].since) == world.now > result.rung_at
    assert not result.outcomes[COMPETITOR_LANE].verified
    assert world.history == {}


def test_a_failed_batch_is_the_lanes_failure() -> None:
    lane, _, _ = gcp_lane(ends="FAILED")
    result = bout(engine(FakeLane(LAKEBASE_LANE, "Lakebase"), lane))
    outcome = result.outcomes[COMPETITOR_LANE]
    assert not outcome.verified and outcome.failure == "The Spark batch ended Failed"


def test_a_batch_that_succeeded_without_the_order_ends_the_lane_rather_than_censor_it() -> None:
    lane, _, _ = gcp_lane(delivers=False)
    result = bout(engine(FakeLane(LAKEBASE_LANE, "Lakebase"), lane))
    outcome = result.outcomes[COMPETITOR_LANE]
    assert not outcome.verified and not outcome.timed_out
    assert outcome.failure == "The Spark batch ended without delivering the order"


def test_a_failed_stream_is_the_lanes_failure() -> None:
    lane, world, job = gcp_lane()
    asyncio.run(lane.start())
    assert asyncio.run(lane.failure()) is None
    stream = FakeStream(world, fails=True)
    lane._stream = stream  # the stream fails mid-bout
    assert asyncio.run(lane.failure()) == "The Datastream stream is FAILED"
    assert job.runs  # the batch was submitted at the bell before the stream failed
