"""Round 6's AlloyDB lane, set up again after a run that stopped once its Datastream source profile
existed: the replication role and that profile must still hold one password, the one the stream
logs in to r6 with.

Datastream keeps the password its source profile was made with. A retry must prove it still has
that login without changing the role, even when a previous batch produced all the proof data.
Fakes stand in for Google, the r6 cluster and the warehouse; nothing leaves the process.
"""

from __future__ import annotations

import re
import stat
from datetime import timedelta
from functools import partial
from types import SimpleNamespace
from typing import Any
from urllib.parse import parse_qs

import psycopg
import pytest
from test_gcp_lanes_setup import (
    BACKFILL,
    HISTORY_COMMIT,
    PRESENTED_PEM,
    PROJECT,
    PROOF_START,
    FakeApi,
    _lakebase_rounds,
    full_manifest,
)
from test_gcp_lanes_setup import outputs as lane_outputs
from test_gcp_manifest import datastream_lane, spark_lane

from server import gcp_lanes_setup, lifecycle
from server.gcp_api import GcpError, Response
from server.gcp_datastream import StreamControl, wait_for_new_object
from server.gcp_lanes_setup import ROUND6_REPLICATION_ROLE, GcpLaneSetupError, install_lanes
from server.gcp_lifecycle import GcpInputs, Generation
from server.gcp_manifest import GcpSparkLaneSeal
from server.manifest import load_manifest, save_manifest

ADMIN_PASSWORD = "Admin-Pw1"
#: Round 6's names on the r6 cluster the manifest seals (`test_gcp_manifest.cluster`).
SOURCE_PROFILE = "r6-src-source"
DESTINATION_PROFILE = "r6-src-bucket"
STREAM = "r6-src-stream"
#: How the lane's SQL gives the replication role its password, as psycopg renders it.
ROLE_PASSWORD = re.compile(
    rf"(?:CREATE|ALTER) ROLE \"{ROUND6_REPLICATION_ROLE}\" LOGIN REPLICATION PASSWORD '([^']*)'")


class R6Cluster:
    """The r6 cluster as Round 6's setup and Datastream see it: each login's password, and
    whether the publication and the slot exist."""

    def __init__(self, admin_login: str) -> None:
        self.passwords: dict[str, str] = {admin_login: ADMIN_PASSWORD}
        self.role_writes = 0
        self.publication = False
        self.slot = False

    def login(self, user: str, password: str) -> None:
        if self.passwords.get(user) != password:
            raise psycopg.OperationalError(f'password authentication failed for user "{user}"')

    def logs_in(self, user: str, password: str) -> bool:
        try:
            self.login(user, password)
        except psycopg.OperationalError:
            return False
        return True


class Cursor:
    def __init__(self, cluster: R6Cluster) -> None:
        self._cluster = cluster
        self._last = ""

    async def __aenter__(self) -> Cursor:
        return self

    async def __aexit__(self, *_: Any) -> None:
        return None

    async def execute(self, statement: Any, parameters: Any = None) -> None:
        text = statement if isinstance(statement, str) else statement.as_string(None)
        self._last = text
        role = ROLE_PASSWORD.search(text)
        if role:
            self._cluster.role_writes += 1
            self._cluster.passwords[ROUND6_REPLICATION_ROLE] = role.group(1)
        elif text.startswith("CREATE PUBLICATION"):
            self._cluster.publication = True
        elif "pg_create_logical_replication_slot" in text:
            self._cluster.slot = True

    async def fetchone(self) -> tuple[int] | None:
        found = (("pg_roles" in self._last and ROUND6_REPLICATION_ROLE in self._cluster.passwords)
                 or ("pg_publication" in self._last and self._cluster.publication)
                 or ("pg_replication_slots" in self._last and self._cluster.slot))
        return (1,) if found else None


class Connection(Cursor):
    def cursor(self) -> Cursor:
        return Cursor(self._cluster)


class Google(FakeApi):
    """`FakeApi`, plus what Datastream holds and does with it: the login each source profile was
    made with, a create that Google refuses once, and a stream that logs in to r6 with its source
    profile's login as its create is validated and each time it starts."""

    def __init__(self, cluster: R6Cluster) -> None:
        super().__init__()
        self.cluster = cluster
        self.logins: dict[str, tuple[str, str]] = {}
        self.stream_sources: dict[str, str] = {}
        self.refused: set[str] = set()
        self.failed: set[str] = set()

    def _logs_in(self, profile: str) -> bool:
        return self.cluster.logs_in(*self.logins[profile])

    def create_connection_profile(self, region: str, profile: str, body: dict) -> dict[str, Any]:
        if profile in self.refused:
            self.refused.discard(profile)
            raise GcpError(f"connection profile {profile} was refused: 503: unavailable",
                           status=503)
        source = body.get("postgresqlProfile")
        if source is not None:
            self.logins[profile] = (source["username"], source["password"])
            if not self._logs_in(profile):  # Datastream validates a profile as it makes it
                self.failed.add(f"operations/{profile}")
                return {"name": f"operations/{profile}"}
        return super().create_connection_profile(region, profile, body)

    def request(self, method: str, url: str, body: Any = None, **_: Any) -> Response:
        """Datastream's update of a profile, a PATCH naming its fields in ``updateMask``: the
        other way to keep the two passwords one. Any other call is not found."""

        path, _, query = url.partition("?")
        if method != "PATCH" or "/connectionProfiles/" not in path:
            return Response(404, None, {})
        profile = path.rsplit("/", 1)[-1]
        fields = {field.replace("_", "").lower()
                  for field in ",".join(parse_qs(query).get("updateMask", [])).split(",")}
        if "postgresqlprofile.password" in fields:
            username, _old = self.logins[profile]
            self.logins[profile] = (username, body["postgresqlProfile"]["password"])
        self.calls.append(("update_profile", profile))
        return Response(200, {"name": f"operations/{profile}-update"}, {})

    def create_stream(self, region: str, stream: str, body: dict) -> dict[str, Any]:
        source = str(body["sourceConfig"]["sourceConnectionProfile"]).rsplit("/", 1)[-1]
        if not self._logs_in(source):  # the create's validations log in to the source
            self.failed.add(f"operations/{stream}")
            return {"name": f"operations/{stream}"}
        self.stream_sources[stream] = source
        return super().create_stream(region, stream, body)

    def set_stream_state(self, region: str, stream: str, state: str) -> dict[str, Any]:
        operation = super().set_stream_state(region, stream, state)
        if state == "RUNNING" and not self._logs_in(self.stream_sources[stream]):
            self.streams[stream] = "FAILED"
        return operation

    def wait_operation(self, api: str, op: dict, *, bound_seconds: float) -> tuple[str, Any]:
        if op.get("name") in self.failed:
            return "Failed", {"code": 9, "message": "the source could not be logged in to"}
        return "Succeeded", {}


async def seeded(_manifest: Any, _password: str) -> None:
    return None


def installation(tmp_path: Any, manifest: Any) -> tuple[Any, Generation]:
    """The installer's view of one installation: its generation, holding the admin password and
    the manifest, and the inputs `install_lanes` reads."""

    generation = Generation(tmp_path / ".anti-demo-gcp")
    generation.ensure()
    generation.admin_password.write_text(f"{ADMIN_PASSWORD}\n", encoding="utf-8")
    save_manifest(manifest, generation.manifest)
    setup = SimpleNamespace(inputs=GcpInputs(databricks_profile="p", project_id=PROJECT,
                                             owner="o", operator_cidr="192.0.2.10/32",
                                             warehouse_id="w"), generation=generation)
    return setup, generation


@pytest.mark.parametrize(("stop", "record"), [
    ("destination profile", "intact"), ("proof batch", "intact"),
    ("registration", "intact"), ("grant", "intact"),
    ("registration", "missing"), ("registration", "blank"), ("registration", "wrong"),
])
def test_a_resumed_round_six_lane_leaves_its_role_and_source_profile_one_working_password(
    tmp_path, monkeypatch, stop: str, record: str,
) -> None:
    # The first run makes the source profile, then stops before Round 6 is sealed: before the
    # stream exists, after its only backfill, or after the merge already committed. Retry on
    # the same generation a day later: no credential drift, no new changes and no second append.
    manifest = _lakebase_rounds(full_manifest())
    cluster = R6Cluster(manifest.gcp.clusters["r6"].admin_login)
    google = Google(cluster)
    setup, generation = installation(tmp_path, manifest)
    starts = iter((PROOF_START, PROOF_START + timedelta(days=1)))
    statements: list[str] = []

    def warehouse(profile: str, warehouse_id: str, statement: str, **_: Any) -> dict[str, Any]:
        assert HISTORY_COMMIT in google.objects
        statements.append(statement)
        if statements.count(statement) == 1 and (
            (stop == "registration" and statement.startswith("CREATE TABLE"))
            or (stop == "grant" and statement.startswith("GRANT"))
        ):
            raise GcpLaneSetupError(f"{stop} failed")
        return {"manifest": {"schema": {"columns": [{"name": "n"}]}},
                "result": {"data_array": [["1"]]}}

    async def connect(material: Any, *, autocommit: bool = False) -> Connection:
        cluster.login(material.user, material.password)
        return Connection(cluster)

    monkeypatch.setattr(lifecycle, "_connect", connect)
    monkeypatch.setattr(lifecycle, "_sql_statement", warehouse)
    monkeypatch.setattr(gcp_lanes_setup, "seed_lane_clusters", seeded)
    monkeypatch.setattr(gcp_lanes_setup, "ensure_round4_lane",
                        lambda *a, **k: GcpSparkLaneSeal(**spark_lane()))
    monkeypatch.setattr(gcp_lanes_setup, "wait_for_new_object",
                        partial(wait_for_new_object, bound_seconds=0))
    # The instance's port is never dialed: the certificate it presents verifies itself.
    monkeypatch.setattr(gcp_lanes_setup, "ensure_round6_lane", partial(
        gcp_lanes_setup.ensure_round6_lane, certificate=lambda host, port: PRESENTED_PEM,
        verifies=lambda host, port, ca: True, now=lambda: next(starts)))
    if stop == "destination profile":
        google.refused.add(DESTINATION_PROFILE)
    elif stop == "proof batch":
        google.batch_state = "FAILED"
    lines: list[str] = []

    with pytest.raises(GcpError if stop == "destination profile" else GcpLaneSetupError):
        install_lanes(setup, load_manifest(generation.manifest), lane_outputs(),
                      echo=lines.append, api=google, workspace=object())  # type: ignore[arg-type]
    assert SOURCE_PROFILE in google.profiles
    assert load_manifest(generation.manifest).gcp.round6 is None
    first = google.logins[SOURCE_PROFILE][1]
    assert google.streams.get(STREAM) == (None if stop == "destination profile" else "PAUSED")
    assert (HISTORY_COMMIT in google.objects) == (stop in ("registration", "grant"))

    if record != "intact":
        # Both proof artifacts are present. They say nothing about the next stream login.
        assert google.files == [BACKFILL] and HISTORY_COMMIT in google.objects
        path = generation.root / gcp_lanes_setup.ROUND6_REPLICATION_PASSWORD_FILE
        if record == "missing":
            path.unlink()
        else:
            path.write_text(" \n" if record == "blank" else "Wrong-Pw1", encoding="utf-8")
        before = len(google.calls)
        error = psycopg.OperationalError if record == "wrong" else GcpLaneSetupError
        with pytest.raises(error, match="password") as refused:
            install_lanes(setup, load_manifest(generation.manifest), lane_outputs(),
                          echo=lines.append, api=google, workspace=object())  # type: ignore[arg-type]
        assert first not in str(refused.value)
        assert len(google.calls) == before and google.streams[STREAM] == "PAUSED"
        assert load_manifest(generation.manifest).gcp.round6 is None
        assert cluster.role_writes == 1 and google._logs_in(SOURCE_PROFILE)
        if record == "missing":
            assert not path.exists()
        elif record == "blank":
            assert path.read_text(encoding="utf-8") == " \n"
        # Restoring the original record lets setup finish without a second backfill.
        path.write_text(first, encoding="utf-8")

    google.batch_state = "SUCCEEDED"
    sealed = install_lanes(setup, load_manifest(generation.manifest), lane_outputs(),
                           echo=lines.append, api=google, workspace=object())  # type: ignore[arg-type]
    assert sealed.gcp.round6 is not None and sealed.gcp.round6.source_profile == SOURCE_PROFILE
    assert google.files == [BACKFILL]
    assert [move[1] for call, move in google.calls if call == "stream_state"] == [
        "RUNNING", "PAUSED"]
    batches = [body for call, body in google.calls if call == "create_batch"]
    assert len(batches) == (2 if stop == "proof batch" else 1)
    assert [text.split()[0] for text in statements[-3:]] == ["CREATE", "SELECT", "GRANT"]
    if stop in ("registration", "grant"):
        assert any("REUSE" in line and "Delta commit" in line for line in lines)
    # Every retry found the source profile and made no other.
    assert [call[1][0] for call in google.calls if call[0] == "create_profile"].count(
        SOURCE_PROFILE) == 1
    username, held = google.logins[SOURCE_PROFILE]
    assert username == ROUND6_REPLICATION_ROLE
    assert cluster.role_writes == 1
    assert held == cluster.passwords[ROUND6_REPLICATION_ROLE]  # the one password
    # The first bout's resume logs the stream in with it.
    StreamControl(google, sealed.gcp.region, STREAM).resume()  # type: ignore[arg-type]
    assert google.streams[STREAM] == "RUNNING"
    # Neither password was printed.
    assert not [line for line in lines if first in line or held in line]


def test_the_replication_password_is_made_once_and_kept_for_this_user_alone(tmp_path) -> None:
    # Kept beside the admin password, as that one is: a later run reads it and never replaces it.
    path = tmp_path / gcp_lanes_setup.ROUND6_REPLICATION_PASSWORD_FILE
    made = gcp_lanes_setup.kept_role_password(path)
    assert stat.S_IMODE(path.stat().st_mode) == 0o600
    assert path.read_text(encoding="utf-8") == made and len(made) == 32
    assert gcp_lanes_setup.kept_role_password(path) == made
    assert not list(tmp_path.glob("*.tmp"))  # written whole, then moved into place


def test_a_sealed_round_six_lane_is_not_set_up_again_and_no_password_is_made(
    tmp_path, monkeypatch,
) -> None:
    # An installation whose lanes are sealed never reaches their setup again, so its replication
    # role, its source profile and its stream are left as they are.
    manifest = _lakebase_rounds(full_manifest(round4=spark_lane(), round6=datastream_lane()))
    setup, generation = installation(tmp_path, manifest)
    monkeypatch.setattr(gcp_lanes_setup, "seed_lane_clusters", seeded)
    monkeypatch.setattr(gcp_lanes_setup, "ensure_round4_lane",
                        lambda *a, **k: pytest.fail("Round 4's lane was set up again"))
    monkeypatch.setattr(gcp_lanes_setup, "ensure_round6_lane",
                        lambda *a, **k: pytest.fail("Round 6's lane was set up again"))
    install_lanes(setup, load_manifest(generation.manifest), lane_outputs(),
                  echo=lambda _line: None, api=FakeApi(), workspace=object())  # type: ignore[arg-type]
    assert not (generation.root / gcp_lanes_setup.ROUND6_REPLICATION_PASSWORD_FILE).exists()
