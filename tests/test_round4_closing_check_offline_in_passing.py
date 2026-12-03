"""Setup does not end on one read of SYNCED_TABLE_OFFLINE_FAILED at its closing check.

2026-12-03, a fresh AWS install. Round 4's pipeline was parked after a settled sync, and the
post-park watch saw nothing. About 43 minutes later the closing check's aurora pass accepted the
synced table, and its rds pass, about 100 s after, read SYNCED_TABLE_OFFLINE_FAILED and stopped
the install 72 minutes in. Minutes later both views read SYNCED_TABLE_ONLINE_PIPELINE_FAILED, the
shape every settled park leaves, and the same check passed, with no update or error in the
pipeline's log.

So a closing check that fails on that alone, behind a pipeline that reads parked, gives the table
what its park gets (`lifecycle._park_round4_pipeline`) and checks once more. A pipeline that is
running, or that cannot be read, is never settled and parked by it: setup stops at once, as on
any other failure, and as on anything the second pass fails.
"""

from __future__ import annotations

from types import SimpleNamespace

import pytest
from test_lifecycle import attach_round4, make_manifest, ready_round5_stub

from server import lifecycle
from server.lifecycle import Check

OFFLINE = Check(
    "round4_managed_sync", False,
    "Round 4 synced table is not healthy: SYNCED_TABLE_OFFLINE_FAILED")
DATABASE_OFFLINE = Check(
    "round4_managed_sync", False,
    "Round 4 /database synced table is not healthy: SYNCED_TABLE_OFFLINE_FAILED")
CONTRACT = Check(
    "round4_managed_sync", False, "Round 4 contract hash differs from the sealed resources")
ORPHAN = Check("resource_reconciliation", False, "1 orphan(s), 0 missing")
RESUMING = Check("aurora_scale_zero", False, "Aurora is still resuming")
ADVISORY = Check("operator_ingress", False, "this host's address moved", advisory=True)
WAIT = "WAIT  Round 4's synced table read SYNCED_TABLE_OFFLINE_FAILED at the closing check"


class Doctor:
    """`doctor`, scripted: the n-th closing pass answers each competitor with `passes[n]`."""

    def __init__(self, journal: list[str], *passes: dict[str, list[Check]]) -> None:
        self.journal = journal
        self.passes = passes
        self.asked: dict[str, int] = {}

    def __call__(self, competitor: str, *, timeout_seconds: float) -> list[Check]:
        assert timeout_seconds == 321
        index = self.asked.get(competitor, 0)
        self.asked[competitor] = index + 1
        self.journal.append(f"doctor:{competitor}")
        assert index < len(self.passes), f"a closing pass beyond the {len(self.passes)} scripted"
        return [Check("owned_manifest", True, "run ad-test-001 (ready)"),
                *self.passes[index].get(competitor, [])]


class Installation:
    """A ready installation whose `antidemo setup` re-run reaches the closing checks with nothing
    else to do, driven as `test_setup_says_why_its_closing_checks_failed` drives it, with
    `_park_round4_pipeline` recorded rather than run, and its pipeline read as `parked` (an
    exception is a read that fails)."""

    def __init__(self, monkeypatch, tmp_path, *passes: dict[str, list[Check]],
                 parked: bool | Exception = True) -> None:
        manifest = make_manifest(status="ready")
        attach_round4(manifest)
        manifest.round5 = ready_round5_stub()
        manifest.round6 = SimpleNamespace()
        manifest.manifest_version = 6
        self.manifest = manifest
        self.parked = parked
        self.journal: list[str] = []
        self.parks: list[tuple[str, dict[str, str], int]] = []
        owned_manifest = tmp_path / "manifest.json"
        owned_manifest.touch()
        monkeypatch.setattr(lifecycle, "manifest_path", lambda: owned_manifest)
        monkeypatch.setattr(lifecycle, "load_manifest", lambda: manifest)
        monkeypatch.setattr(lifecycle, "_require_round5_clean_baseline", lambda candidate: None)
        monkeypatch.setattr(lifecycle, "reconcile_infrastructure", lambda candidate: candidate)
        monkeypatch.setattr(lifecycle, "reset", lambda timeout: manifest)
        for stage in ("_prepare_and_reseal_round5", "_prepare_and_reseal_round6"):
            monkeypatch.setattr(lifecycle, stage, lambda candidate, *, timeout: candidate)
        monkeypatch.setattr(lifecycle, "_keep_lease_current", lambda candidate: None)
        monkeypatch.setattr(lifecycle, "doctor", Doctor(self.journal, *passes))
        monkeypatch.setattr(lifecycle, "_round4_pipeline_parked", self.read_parked)
        monkeypatch.setattr(lifecycle, "_park_round4_pipeline", self.park)

    def read_parked(self, candidate, pipeline_id: str) -> bool:
        assert candidate is self.manifest and pipeline_id == self.manifest.round4.pipeline_id
        self.journal.append("parked?")
        if isinstance(self.parked, Exception):
            raise self.parked
        return self.parked

    def park(self, candidate, pipeline_id: str, *, settle_names: dict[str, str],
             repairs_left: int) -> None:
        assert candidate is self.manifest
        self.journal.append("park")
        self.parks.append((pipeline_id, settle_names, repairs_left))

    def setup(self):
        return lifecycle.setup(
            databricks_profile="", aws_profile="", aws_region="", expected_account="",
            owner="", operator_cidr=None, ttl_hours=None, timeout_seconds=321)


#: One pass, and no read of the pipeline: what every other failure, and a clean pass, cost.
ONE_PASS = ["doctor:aurora", "doctor:rds"]
TWO_PASSES = ["doctor:aurora", "doctor:rds", "parked?", "park", "doctor:aurora", "doctor:rds"]


def test_one_offline_read_gets_the_post_park_wait_and_a_second_pass(
    monkeypatch, tmp_path, capsys,
) -> None:
    install = Installation(monkeypatch, tmp_path, {"rds": [OFFLINE]}, {})

    assert install.setup() is install.manifest

    assert install.journal == TWO_PASSES
    assert install.parks == [(install.manifest.round4.pipeline_id,
                              lifecycle._round4_names(install.manifest),
                              lifecycle._ROUND4_PARK_REPAIRS)]
    assert capsys.readouterr().out.count(WAIT) == 1


def test_a_second_pass_that_fails_again_is_final(monkeypatch, tmp_path, capsys) -> None:
    # Even on OFFLINE_FAILED alone again: there is no third pass, and the error is the second's.
    install = Installation(monkeypatch, tmp_path, {"rds": [OFFLINE]},
                           {"aurora": [DATABASE_OFFLINE], "rds": [DATABASE_OFFLINE]})

    with pytest.raises(RuntimeError) as failure:
        install.setup()

    assert str(failure.value) == (
        "Setup checks failed: aurora:round4_managed_sync, rds:round4_managed_sync\n"
        f"  round4_managed_sync: {DATABASE_OFFLINE.detail}")
    assert install.journal == TWO_PASSES and len(install.parks) == 1
    assert capsys.readouterr().out.count(WAIT) == 1


@pytest.mark.parametrize(
    ("first", "message"),
    [
        pytest.param(
            {"aurora": [ORPHAN], "rds": [ORPHAN]},
            "Setup checks failed: aurora:resource_reconciliation, rds:resource_reconciliation\n"
            f"  resource_reconciliation: {ORPHAN.detail}",
            id="another-check"),
        pytest.param(
            {"rds": [CONTRACT]},
            "Setup checks failed: rds:round4_managed_sync\n"
            f"  round4_managed_sync: {CONTRACT.detail}",
            id="round4-for-another-reason"),
        pytest.param(
            {"aurora": [RESUMING], "rds": [OFFLINE]},
            "Setup checks failed: aurora:aurora_scale_zero, rds:round4_managed_sync\n"
            f"  aurora_scale_zero: {RESUMING.detail}\n  round4_managed_sync: {OFFLINE.detail}",
            id="offline-beside-another-check"),
        pytest.param(
            {"aurora": [OFFLINE], "rds": [CONTRACT]},
            "Setup checks failed: aurora:round4_managed_sync, rds:round4_managed_sync\n"
            f"  round4_managed_sync: {OFFLINE.detail}\n  round4_managed_sync: {CONTRACT.detail}",
            id="offline-beside-round4-for-another-reason"),
    ],
)
def test_any_other_closing_failure_stops_setup_at_once(
    monkeypatch, tmp_path, capsys, first: dict[str, list[Check]], message: str,
) -> None:
    install = Installation(monkeypatch, tmp_path, first)

    with pytest.raises(RuntimeError) as failure:
        install.setup()

    assert str(failure.value) == message
    assert install.journal == ONE_PASS and install.parks == []
    assert WAIT not in capsys.readouterr().out


@pytest.mark.parametrize(
    "parked",
    [False, RuntimeError("Databricks API GET /api/2.0/pipelines failed")],
    ids=["not-parked", "unreadable"],
)
def test_one_offline_read_behind_a_pipeline_not_read_as_parked_stops_setup_at_once(
    monkeypatch, tmp_path, capsys, parked: bool | Exception,
) -> None:
    # Something else may be using a pipeline that is running, and one that cannot be read may be
    # running: setup never settles and parks it. The operator sees the check's own failure, not
    # the read's.
    install = Installation(monkeypatch, tmp_path, {"rds": [OFFLINE]}, parked=parked)

    with pytest.raises(RuntimeError) as failure:
        install.setup()

    assert str(failure.value) == (
        f"Setup checks failed: rds:round4_managed_sync\n  round4_managed_sync: {OFFLINE.detail}")
    assert failure.value.__context__ is None and failure.value.__cause__ is None
    assert install.journal == [*ONE_PASS, "parked?"] and install.parks == []
    assert WAIT not in capsys.readouterr().out


def test_an_unsealed_round4_is_not_waited_for(monkeypatch, tmp_path, capsys) -> None:
    # The wait parks the sealed pipeline, so without a seal there is nothing to give it.
    install = Installation(monkeypatch, tmp_path, {"rds": [OFFLINE]})
    unsealed = install.manifest.model_copy(update={"round4": None})
    monkeypatch.setattr(lifecycle, "reset", lambda timeout: unsealed)
    monkeypatch.setattr(lifecycle, "_follow_operator_address", lambda candidate: None)

    with pytest.raises(RuntimeError, match="^Setup checks failed: rds:round4_managed_sync\n"):
        install.setup()

    assert install.journal == ONE_PASS and install.parks == []
    assert WAIT not in capsys.readouterr().out


def test_advisory_checks_are_still_skipped(monkeypatch, tmp_path, capsys) -> None:
    # Alone, an advisory finding fails nothing; beside one offline read, it does not count as
    # another failure, and is skipped again on the second pass.
    alone = Installation(monkeypatch, tmp_path, {"aurora": [ADVISORY], "rds": [ADVISORY]})
    assert alone.setup() is alone.manifest
    assert alone.journal == ONE_PASS and alone.parks == []
    assert WAIT not in capsys.readouterr().out

    beside = Installation(monkeypatch, tmp_path, {"aurora": [ADVISORY], "rds": [OFFLINE]},
                          {"aurora": [ADVISORY]})
    assert beside.setup() is beside.manifest
    assert beside.journal == TWO_PASSES and len(beside.parks) == 1
    assert capsys.readouterr().out.count(WAIT) == 1
