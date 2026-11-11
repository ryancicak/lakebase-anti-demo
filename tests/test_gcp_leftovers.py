"""scripts/release_bar/gcp_leftovers.py: the GCP edition's `leaks` step.

A bout's leftovers are Rounds 2 and 3's copies by their deterministic names, a Spark batch of the
run that has not ended, Round 6's stream still reading, and Round 5's pool left on or its instance
still mid-update. A read Google refuses is never taken for "nothing left". Every read goes through
the scripted Google client the other GCP tests use; nothing reaches Google and nothing sleeps.
"""

from __future__ import annotations

import importlib.util
import sys
from pathlib import Path
from typing import Any

import pytest
from test_gcp_api import client, error, ok
from test_gcp_manifest import cluster, datastream_lane, round5, spark_lane
from test_gcp_manifest import manifest as gcp_section
from test_manifest_v9 import gcp_manifest

from server.gcp_api import Response

SCRIPT = Path(__file__).resolve().parent.parent / "scripts" / "release_bar" / "gcp_leftovers.py"
spec = importlib.util.spec_from_file_location("release_bar_gcp_leftovers", SCRIPT)
assert spec and spec.loader
gcp_leftovers = importlib.util.module_from_spec(spec)
# A dataclass looks its own module up while it is built, so the module is registered first.
sys.modules[spec.name] = gcp_leftovers
spec.loader.exec_module(gcp_leftovers)

RUN = "gcp-20261109-test"  # test_manifest_v9's run id
R2_COPY = f"adsc-{RUN}-alloydb"
R3_COPY = f"adrc-{RUN}-alloydb"
GONE = Response(404, None, {})


def full_manifest() -> Any:
    """Every lane sealed: both copies' rounds, Rounds 4 and 6's Spark lane, Round 6's stream and
    Round 5's pool."""

    clusters = {key: cluster(f"{key}-src", int(key[1:])) for key in ("r2", "r3", "r5")}
    return gcp_manifest(gcp=gcp_section(clusters=clusters, round4=spark_lane(),
                                        round6=datastream_lane()),
                        round5_gcp=round5())


def at_rest(*, stream: str = "PAUSED", pool: bool = False, reconciling: bool = False,
            batches: list[dict[str, Any]] | None = None) -> list[tuple[str, str, Any]]:
    """The answers of an installation at rest, one per read, in the order the step reads."""

    return [
        ("GET", f"/clusters/{R3_COPY}", GONE),
        ("GET", f"/clusters/{R2_COPY}", GONE),
        ("GET", "/batches", ok({"batches": batches or []})),
        ("GET", "/streams/anti-demo-r6-stream", ok({"state": stream})),
        ("GET", "/clusters/r5-src/instances/r5-src-primary", ok({
            "state": "READY", "reconciling": reconciling,
            "connectionPoolConfig": {"enabled": pool}})),
    ]


def test_an_installation_at_rest_reads_clean() -> None:
    api, transport, _ = client(at_rest())

    result = gcp_leftovers.leftovers(api, full_manifest())

    assert result.clean
    assert gcp_leftovers.verdict(result) == (0, ["no leftovers"])
    # Every read was one the step makes, and nothing was written.
    assert {method for method, _url, _body in transport.calls} == {"GET"}
    assert not transport.script


def test_each_kind_of_leftover_is_named_by_kind_and_short_name() -> None:
    batches = "projects/example-project/locations/us-west1/batches"
    script = [
        ("GET", f"/clusters/{R3_COPY}", GONE),
        ("GET", f"/clusters/{R2_COPY}/instances/{R2_COPY}-primary", ok({"state": "CREATING"})),
        ("GET", f"/clusters/{R2_COPY}", ok({"state": "READY"})),
        # One batch still running; one ended, which is only a record and bills nothing.
        ("GET", "/batches", ok({"batches": [{"name": f"{batches}/adr4-bout-1", "state": "RUNNING"},
                                            {"name": f"{batches}/adr6-bout-0",
                                             "state": "SUCCEEDED"}]})),
        ("GET", "/streams/anti-demo-r6-stream", ok({"state": "RUNNING"})),
        ("GET", "/clusters/r5-src/instances/r5-src-primary", ok({
            "state": "READY", "reconciling": True, "connectionPoolConfig": {"enabled": True}})),
    ]
    api, _, _ = client(script)

    result = gcp_leftovers.leftovers(api, full_manifest())

    assert result.found == (
        f"copy cluster {R2_COPY} (READY)",
        f"copy primary {R2_COPY}-primary (CREATING)",
        "Spark batch adr4-bout-1 (not ended)",
        "Datastream stream anti-demo-r6-stream (RUNNING)",
        "managed pool on at r5-src-primary",
        "update in flight on r5-src-primary (reconciling)",
    )
    code, lines = gcp_leftovers.verdict(result)
    assert code == 1
    assert lines[-1].startswith("6 leftover(s): copy cluster ")
    assert f"LEFT  copy primary {R2_COPY}-primary (CREATING)" in lines


def test_a_copy_that_is_gone_took_its_primary_with_it() -> None:
    # The primary lives under the cluster's path; asking for it would be a wasted read, and an
    # unscripted call fails the test.
    api, transport, _ = client(at_rest())

    gcp_leftovers.leftovers(api, full_manifest())

    assert not any("/instances/" in url and "-alloydb" in url for _m, url, _b in transport.calls)


@pytest.mark.parametrize(("state", "left"), [
    ("PAUSED", False), ("NOT_STARTED", False), ("FAILED", False),
    ("RUNNING", True), ("STARTING", True), ("DRAINING", True), ("MAINTENANCE", True),
])
def test_a_stream_counts_only_while_it_reads(state: str, left: bool) -> None:
    api, _, _ = client(at_rest(stream=state))

    result = gcp_leftovers.leftovers(api, full_manifest())

    assert bool(result.found) is left


def test_a_refused_read_is_never_taken_for_nothing_left() -> None:
    script = at_rest()
    script[0] = ("GET", f"/clusters/{R3_COPY}",
                 error(403, "PERMISSION_DENIED", "Permission denied on resource"))
    api, _, _ = client(script)

    result = gcp_leftovers.leftovers(api, full_manifest())

    assert result.found == ()
    assert result.unreadable == (f"copy cluster {R3_COPY} (PERMISSION_DENIED)",)
    code, lines = gcp_leftovers.verdict(result)
    assert code == 2
    assert lines[-1].startswith("no leftover seen, but 1 read(s) failed")


def test_an_installation_without_lanes_or_round_five_reads_only_its_copies() -> None:
    api, transport, _ = client(at_rest()[:2])

    result = gcp_leftovers.leftovers(api, gcp_manifest())

    assert result.clean
    assert len(transport.calls) == 2


def test_the_wait_reads_again_until_clean_without_sleeping_for_real() -> None:
    passes = [gcp_leftovers.Leftovers(found=("copy cluster x (DELETING)",)),
              gcp_leftovers.Leftovers()]
    slept: list[float] = []
    ticks = iter([0.0, 10.0, 40.0])

    result = gcp_leftovers.read_until_clean(lambda: passes.pop(0), wait=1800, sleep=slept.append,
                                            clock=lambda: next(ticks), echo=lambda _line: None)

    assert result.clean
    assert slept == [gcp_leftovers.POLL_SECONDS]


def test_the_wait_ends_at_its_bound_with_what_is_still_there() -> None:
    left = gcp_leftovers.Leftovers(found=("Spark batch adr4-x (not ended)",))
    slept: list[float] = []
    ticks = iter(range(0, 10_000, 30))

    result = gcp_leftovers.read_until_clean(lambda: left, wait=90, sleep=slept.append,
                                            clock=lambda: float(next(ticks)),
                                            echo=lambda _line: None)

    assert result is left
    assert slept and len(slept) <= 4
    assert gcp_leftovers.verdict(result)[0] == 1


def test_no_wait_reads_once() -> None:
    reads: list[int] = []

    def read() -> Any:
        reads.append(1)
        return gcp_leftovers.Leftovers(unreadable=("Spark batches (UNAVAILABLE)",))

    gcp_leftovers.read_until_clean(read, wait=0, sleep=lambda _s: pytest.fail("slept"),
                                   echo=lambda _line: None)
    assert reads == [1]


def test_a_checkout_without_a_gcp_installation_exits_two(tmp_path: Path, capsys) -> None:
    assert gcp_leftovers.main([str(tmp_path)]) == 2
    assert "no GCP installation" in capsys.readouterr().out
