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
import time
from collections.abc import Iterator
from datetime import UTC, datetime, timedelta
from pathlib import Path
from types import SimpleNamespace
from typing import Any

import pytest
from test_gcp_api import client, ok, operation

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
from server.gcp_spark import BatchRun
from server.live_orders import LiveOrder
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


def test_the_streams_first_file_is_the_newest_object_since_the_start() -> None:
    since = datetime(2026, 11, 10, 3, 0, tzinfo=UTC)
    older = {"name": "r6/datastream/round6/a.avro", "timeCreated": "2026-11-10T02:59:00Z"}
    newer = {"name": "r6/datastream/round6/b.avro", "timeCreated": "2026-11-10T03:00:24Z"}
    assert new_objects([newer, older], since) == [newer]
    api, _, _ = client([
        ("GET", "/b/example-anti-demo-bucket/o?prefix=r6%2Fdatastream%2Fround6",
         ok({"items": [older]})),
        ("GET", "/b/example-anti-demo-bucket/o?prefix=r6%2Fdatastream%2Fround6",
         ok({"items": [older, newer]})),
    ])
    found = wait_for_new_object(api, "example-anti-demo-bucket", "r6/datastream/round6", since,
                                sleep=lambda _s: None, clock=lambda: 0.0)
    assert found["name"].endswith("b.avro")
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


class World:
    """The r6 cluster (orders with their commit tick), the stream, and the history they land in."""

    def __init__(self) -> None:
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
    """`StreamControl`'s verbs: resume is one call that returns at once; pause waits."""

    def __init__(self, world: World, *, fails: bool = False, resume_delay: float = 0.0) -> None:
        self.world = world
        self.stream = "r6-stream"
        self.fails = fails
        # How long the bell's resume call takes in its thread before the batch is submitted.
        self.resume_delay = resume_delay

    def state(self) -> str | None:
        return "FAILED" if self.fails else self.world.stream_state

    def resume(self) -> dict[str, Any]:
        if self.resume_delay:
            time.sleep(self.resume_delay)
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

    def __init__(self, world: World, *, delay: float = 0.05, ends: str = "SUCCEEDED",
                 delivers: bool = True) -> None:
        self.world = world
        self.delay = delay
        self.ends = ends
        self.delivers = delivers
        self.runs: list[dict[str, Any]] = []
        self.parks = 0

    def start(self, batch: str, body: dict[str, Any]) -> str:
        # What the batch will land is what the stream's slot holds: every order committed since
        # the stream last paused, whether the bell's thread got here before or after the
        # checkouts committed.
        self.runs.append({"id": batch, "body": body, "at": time.monotonic(),
                          "tick": self.world.paused_at, "clock_at_start": self.world.clock,
                          "cancelled": False, "done": False})
        return batch

    def _state(self, run: dict[str, Any]) -> str:
        if run["cancelled"]:
            return "CANCELLED"
        if time.monotonic() - run["at"] < self.delay:
            return "RUNNING"
        if (self.ends == "SUCCEEDED" and not run["done"] and self.delivers
                and self.world.stream_state == "RUNNING"):
            # The slot held everything committed since the pause, whichever of the bell's calls
            # (the resume and the batch in their thread, the commits on the loop) ran first.
            for order_id, (order, at) in self.world.source.items():
                if at > run["tick"]:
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
            self.job._state(run)
        return await super().holds(order)


def gcp_lane(**options: Any) -> tuple[Round6DatastreamLane, World, FakeMergeJob]:
    world = World()
    job = FakeMergeJob(world, **{key: value for key, value in options.items()
                                 if key in ("delay", "ends", "delivers")})
    stream = FakeStream(world, fails=bool(options.get("stream_fails")),
                        resume_delay=float(options.get("resume_delay", 0.0)))
    bodies: list[tuple[datetime, str]] = []

    def merge_batch(since: datetime, batch: str) -> dict[str, Any]:
        bodies.append((since, batch))
        return {"args": ["--since", since.isoformat()]}

    lane = Round6DatastreamLane(stream, job, FakeOrders(world),  # type: ignore[arg-type]
                                WatchedHistory(world, job), merge_batch)
    world.bodies = bodies  # type: ignore[attr-defined]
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


def test_a_stream_that_never_started_refuses_to_arm_by_name() -> None:
    lane, world, _ = gcp_lane()
    world.stream_state = "NOT_STARTED"
    with pytest.raises(Round6RaceError, match="never started"):
        asyncio.run(lane.confirm_parked(quiet))


def test_a_bout_resumes_the_stream_submits_one_merge_batch_and_verifies() -> None:
    lane, world, job = gcp_lane(delay=0.05)
    race = engine(FakeLane(LAKEBASE_LANE, "Lakebase"), lane)

    result = bout(race)

    # The stream was already paused between bouts, so Prepare moved nothing; the bell resumed it.
    assert world.stream_events == ["resume"]
    assert len(job.runs) == 1 and job.runs[0]["id"].startswith("adr6-")
    since, batch = world.bodies[0]  # type: ignore[attr-defined]
    assert batch == job.runs[0]["id"] and since.tzinfo is not None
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

    lane, world, job = gcp_lane(delay=0.05, resume_delay=0.2)
    result = bout(engine(FakeLane(LAKEBASE_LANE, "Lakebase"), lane))

    # Both checkouts (the bout's and the guardrail's) committed before the batch was submitted.
    assert job.runs[0]["clock_at_start"] == 2 and job.runs[0]["tick"] == 0
    outcome = result.outcomes[COMPETITOR_LANE]
    assert outcome.verified, outcome
    assert result.resolution.verdict is Verdict.WIN and result.resolution.winner == LAKEBASE_LANE


def test_a_failed_batch_is_the_lanes_failure() -> None:
    lane, _, _ = gcp_lane(delay=0.02, ends="FAILED")
    result = bout(engine(FakeLane(LAKEBASE_LANE, "Lakebase"), lane))
    outcome = result.outcomes[COMPETITOR_LANE]
    assert not outcome.verified and outcome.failure == "The Spark batch ended Failed"


def test_a_batch_that_succeeded_without_the_order_ends_the_lane_rather_than_censor_it() -> None:
    lane, _, _ = gcp_lane(delay=0.02, delivers=False)
    result = bout(engine(FakeLane(LAKEBASE_LANE, "Lakebase"), lane))
    outcome = result.outcomes[COMPETITOR_LANE]
    assert not outcome.verified and not outcome.timed_out
    assert outcome.failure == "The Spark batch ended without delivering the order"


def test_a_failed_stream_is_the_lanes_failure() -> None:
    lane, world, job = gcp_lane(delay=10.0)
    asyncio.run(lane.start())
    assert asyncio.run(lane.failure()) is None
    stream = FakeStream(world, fails=True)
    lane._stream = stream  # the stream fails mid-bout
    assert asyncio.run(lane.failure()) == "The Datastream stream is FAILED"
    assert job.runs  # the batch was submitted at the bell before the stream failed
