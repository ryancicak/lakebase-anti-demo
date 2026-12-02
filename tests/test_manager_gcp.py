"""The run manager on a GCP installation: it offers AlloyDB alone, in Google's words.

`RunManager(cloud="gcp")` is what the App builds from a GCP manifest. A bout created for any round
carries GCP's capacity, cost receipt and presenter copy, and never an AWS or Azure product's name;
another cloud's competitor is refused there, as AlloyDB is on an AWS or Azure installation.
"""

from __future__ import annotations

import asyncio
import logging
from datetime import UTC, datetime, timedelta
from types import SimpleNamespace

import pytest
from test_connection_fanin import finalize, raw_lane
from test_manager import SuccessfulTwoPhaseConnectionSpikeEngine
from test_manager_azure import RESULTS

from server import manager
from server.coordination import BoutLease
from server.manager import RunManager, SessionRecord
from server.models import (
    BoutOperator,
    CompetitorId,
    Corner,
    LaneState,
    RoundId,
    SessionCreate,
    SessionSnapshot,
    SessionState,
)
from server.round4_race import COMPETITOR_LANE
from server.round5_warm import BellContext, Round5Variant

OTHER_CLOUDS_WORDS = ("AWS", "Aurora", "RDS", "Glue", "DMS", "Azure", "Data Factory",
                      "Flexible Server")
#: Rounds 4 and 6 need their live factories to be offered; these three need nothing installed.
OFFLINE_ROUNDS = (
    RoundId.WAKE_IDLE_APP,
    RoundId.MAKE_SCHEMA_CHANGE_SAFELY,
    RoundId.RECOVER_DELETED_ORDER,
)


def create(run_manager: RunManager, competitor: CompetitorId, round_id: RoundId | None = None):
    return asyncio.run(run_manager.create(SessionCreate(
        competitor=competitor, primary_persona="software_engineer",
        corners=[Corner.PERFORMANCE, Corner.COST], round_id=round_id)))


@pytest.mark.parametrize("round_id", OFFLINE_ROUNDS, ids=lambda item: item.value)
def test_a_gcp_bout_names_googles_products_alone(round_id: RoundId) -> None:
    snapshot = create(RunManager(cloud="gcp"), CompetitorId.ALLOYDB_POSTGRES, round_id)
    assert snapshot.competitor.id == CompetitorId.ALLOYDB_POSTGRES
    assert snapshot.lanes["competitor"].name == "AlloyDB"
    assert snapshot.round.competitors == [CompetitorId.ALLOYDB_POSTGRES]
    words = snapshot.model_dump_json()
    found = [word for word in OTHER_CLOUDS_WORDS if word in words]
    assert not found, found
    # No cost room of its own yet: receipt yes, standing, bout and descent panels none.
    assert snapshot.descent_cost is None and snapshot.bout_cost is None
    assert snapshot.standing_cost is None
    assert snapshot.cost_receipt is not None and snapshot.cost_receipt.region == "us-west1"


def test_the_recommended_round_is_a_gcp_one() -> None:
    snapshot = create(RunManager(cloud="gcp"), CompetitorId.ALLOYDB_POSTGRES)
    assert snapshot.round.competitors == [CompetitorId.ALLOYDB_POSTGRES]


def test_each_installation_refuses_another_clouds_competitor() -> None:
    for competitor in (CompetitorId.RDS_POSTGRES, CompetitorId.AZURE_POSTGRES):
        with pytest.raises(ValueError, match="does not offer this competitor"):
            create(RunManager(cloud="gcp"), competitor, RoundId.MAKE_SCHEMA_CHANGE_SAFELY)
    for cloud in ("aws", "azure"):
        with pytest.raises(ValueError, match="does not offer this competitor"):
            create(RunManager(cloud=cloud), CompetitorId.ALLOYDB_POSTGRES,
                   RoundId.MAKE_SCHEMA_CHANGE_SAFELY)


def test_round_one_names_alloydb_as_the_challenger_that_cannot_enter() -> None:
    snapshot = create(RunManager(cloud="gcp"), CompetitorId.ALLOYDB_POSTGRES,
                      RoundId.WAKE_IDLE_APP)
    snapshot.lanes["lakebase"].state = LaneState.VERIFIED
    snapshot.lanes["competitor"].state = LaneState.NOT_SUPPORTED
    assert RunManager._remembered_result(snapshot) == (
        "LAKEBASE WINS — ALLOYDB CANNOT ENTER THE ROUND")


@pytest.mark.parametrize("compare", ["_round_four_comparison", "_round_six_comparison"])
@pytest.mark.parametrize("shape", list(RESULTS))
def test_rounds_four_and_six_verdicts_name_googles_products_alone(compare: str, shape: str) -> None:
    result = RESULTS[shape]
    comparison, _ = getattr(manager, compare)(
        result, "AlloyDB", has_competitor=COMPETITOR_LANE in result.outcomes,
        competitor=CompetitorId.ALLOYDB_POSTGRES)
    found = [word for word in OTHER_CLOUDS_WORDS if word in comparison.detail]
    assert not found, comparison.detail
    if compare == "_round_six_comparison" and shape != "lane not installed":
        assert "Datastream and the Spark batch start cold at the bell" in comparison.detail
    if shape == "lane not installed":
        assert "GCP lane is not installed" in comparison.detail


def test_a_lane_not_installed_is_named_as_gcps() -> None:
    status, reason = manager._lane_not_installed(4, CompetitorId.ALLOYDB_POSTGRES)
    assert status == "GCP lane not installed on this installation"
    assert reason.startswith("Round 4's GCP lane is not installed")
    aws_status, aws_reason = manager._lane_not_installed(4, CompetitorId.RDS_POSTGRES)
    assert aws_status == "AWS lane not installed on this installation"
    assert aws_reason == manager._ROUND_FOUR_UNSUPPORTED_REASON


def test_round_fives_words_name_alloydbs_pool() -> None:
    assert manager._pooled_path(CompetitorId.ALLOYDB_POSTGRES) == (
        "AlloyDB managed connection pooling")
    assert manager._pooled_path(CompetitorId.RDS_POSTGRES) == "RDS Proxy"
    assert manager._pooled_path(CompetitorId.AZURE_POSTGRES) == "PgBouncer"
    status = RunManager._round_five_setup_status
    assert status("competitor", "switching_on_pool", CompetitorId.ALLOYDB_POSTGRES) == (
        "GCP is switching on AlloyDB's managed connection pool")
    assert status("competitor", "setup_stop", CompetitorId.ALLOYDB_POSTGRES) == (
        "Managed connection pooling path verified")
    # The Azure and AWS words are as they were.
    assert status("competitor", "switching_on_pgbouncer", CompetitorId.AZURE_POSTGRES) == (
        "Azure is switching on its built-in PgBouncer")
    assert status("competitor", "setup_stop", CompetitorId.AZURE_POSTGRES) == (
        "Built-in PgBouncer path verified")
    assert status("competitor", "anything", CompetitorId.RDS_POSTGRES) == (
        "Preparing and verifying the per-bout pooling path")


async def _round_five_fairness_tls(cloud: str, competitor: CompetitorId) -> tuple[str, str]:
    """The TLS mode a Round 5 bout's fairness record states once it arms and once it finishes,
    the bout run through the manager on `cloud` with the AWS suite's two-phase engine."""

    engine = SuccessfulTwoPhaseConnectionSpikeEngine(burst_valid=True)
    run_manager = RunManager(cloud=cloud, connection_spike_factory=lambda _competitor: engine)
    operator = BoutOperator(display_name="Round Five Owner", subject="round-five-owner")
    try:
        created = await run_manager.create(SessionCreate(
            competitor=competitor, primary_persona="sre", corners=[Corner.PERFORMANCE],
            round_id=RoundId.SURVIVE_CONNECTION_SPIKE))
        record = run_manager._records[created.id]
        await run_manager.start_arm(created.id, operator)
        await record.task
        armed = await run_manager.get(created.id)
        assert armed.state == SessionState.ARMED, armed.failure
        await run_manager.start_run(created.id, operator)
        await record.task
        finished = await run_manager.get(created.id)
        assert finished.state == SessionState.VERIFIED, finished.failure
        return armed.fairness.tls, finished.fairness.tls
    finally:
        await run_manager.close()


async def test_round_fives_fairness_record_names_each_lanes_tls_on_gcp() -> None:
    # The room's Round 5 screen prints it ("TLS ... · timeout ..."). It read verify-full on every
    # edition, and on GCP that is the Lakebase lane's mode alone: AlloyDB's is `require`
    # (bout 7, 2026-11-11).
    words = "verify-full to Lakebase, require to AlloyDB"
    assert await _round_five_fairness_tls("gcp", CompetitorId.ALLOYDB_POSTGRES) == (words, words)
    assert manager._round_five_tls(CompetitorId.ALLOYDB_POSTGRES) == words


async def test_round_fives_fairness_record_on_aws_and_azure_is_as_it_was() -> None:
    assert await _round_five_fairness_tls("aws", CompetitorId.AURORA_SERVERLESS_V2) == (
        "verify-full", "verify-full")
    for competitor in (CompetitorId.AURORA_SERVERLESS_V2, CompetitorId.RDS_POSTGRES,
                       CompetitorId.AZURE_POSTGRES):
        assert manager._round_five_tls(competitor) == "verify-full"


# Round 5's lane evidence: each lane's TLS mode as its clients connected ---------------------------

#: What every bout's lanes state on AWS and Azure, and the Lakebase lane's on GCP.
HARNESS_TLS = {"lakebase": "verify-full", "competitor": "verify-full"}
GCP_TLS = {"lakebase": "verify-full", "competitor": "require"}
#: Each edition's competitors, with the TLS modes their bout's public lane evidence states.
EDITIONS = [
    ("gcp", CompetitorId.ALLOYDB_POSTGRES, GCP_TLS),
    ("aws", CompetitorId.AURORA_SERVERLESS_V2, HARNESS_TLS),
    ("aws", CompetitorId.RDS_POSTGRES, HARNESS_TLS),
    ("azure", CompetitorId.AZURE_POSTGRES, HARNESS_TLS),
]


def _exact_lane(lane_id: str):
    """The sealed harness's exact 10,000-client lane, which states verify-full like every lane."""

    return finalize(raw_lane(lane_id))


@pytest.mark.parametrize(("cloud", "competitor", "tls"), EDITIONS,
                         ids=lambda value: getattr(value, "value", None))
def test_round_fives_lane_evidence_states_each_lanes_tls_as_its_clients_connected(
    cloud: str, competitor: CompetitorId, tls: dict[str, str]
) -> None:
    # The harness says verify-full for every lane; on GCP the AlloyDB lane's clients connect
    # `require` through the runner's shim, and its public evidence said verify-full (2026-11-11).
    del cloud
    for lane_id in ("lakebase", "competitor"):
        harness = RunManager._round_five_evidence(_exact_lane(lane_id))
        assert harness["tls_mode"] == "verify-full"
        public = RunManager._round_five_lane_evidence(
            _exact_lane(lane_id), lane_id=lane_id, competitor=competitor)
        assert public["tls_mode"] == tls[lane_id]
        # Nothing else in the lane's evidence moves, and on AWS and Azure nothing at all.
        assert {**public, "tls_mode": "verify-full"} == harness
        if tls[lane_id] == "verify-full":
            assert public == harness


def test_only_a_stated_tls_mode_is_restated() -> None:
    # An AlloyDB lane whose harness stated no mode keeps none; a burst lane from before the fan-in,
    # which has no such field, gains none.
    silent = {key: value for key, value in raw_lane("competitor").items() if key != "tls_mode"}
    evidence = RunManager._round_five_lane_evidence(
        silent, lane_id="competitor", competitor=CompetitorId.ALLOYDB_POSTGRES)
    assert evidence["tls_mode"] is None
    burst = SimpleNamespace(
        lane_id="competitor", scheduled_clients=128, terminal_clients=128, successful_clients=128,
        error_clients=0, successful_latency_ms=(1.0,) * 128, witness_verified_clients=64,
        unique_backend_pids=8, peak_backend_sessions=12)
    assert "tls_mode" not in RunManager._round_five_lane_evidence(
        burst, lane_id="competitor", competitor=CompetitorId.ALLOYDB_POSTGRES)


class _ExactLanesEngine(SuccessfulTwoPhaseConnectionSpikeEngine):
    """The two-phase engine, its burst answering with the harness's exact 10,000-client lanes."""

    async def run(self, _arm, on_progress):
        await on_progress(SimpleNamespace(phase="burst"))
        return SimpleNamespace(
            lanes={lane_id: _exact_lane(lane_id) for lane_id in ("lakebase", "competitor")})


async def _burst_lane_tls(cloud: str, competitor: CompetitorId) -> dict[str, object]:
    """Each lane's TLS mode in its public evidence once a bout's burst returns the harness's
    lanes, the bout run through `start_arm` and `start_run` as the fairness record's is."""

    engine = _ExactLanesEngine(burst_valid=True)
    run_manager = RunManager(cloud=cloud, connection_spike_factory=lambda _competitor: engine)
    operator = BoutOperator(display_name="Round Five Owner", subject="round-five-owner")
    try:
        created = await run_manager.create(SessionCreate(
            competitor=competitor, primary_persona="sre", corners=[Corner.PERFORMANCE],
            round_id=RoundId.SURVIVE_CONNECTION_SPIKE))
        record = run_manager._records[created.id]
        await run_manager.start_arm(created.id, operator)
        await record.task
        await run_manager.start_run(created.id, operator)
        await record.task
        finished = await run_manager.get(created.id)
        assert finished.state == SessionState.VERIFIED, finished.failure
        return {lane_id: lane.evidence.get("tls_mode") for lane_id, lane in finished.lanes.items()}
    finally:
        await run_manager.close()


@pytest.mark.parametrize(("cloud", "competitor", "tls"), EDITIONS,
                         ids=lambda value: getattr(value, "value", None))
async def test_a_bouts_burst_lanes_state_each_lanes_tls_as_its_clients_connected(
    cloud: str, competitor: CompetitorId, tls: dict[str, str]
) -> None:
    assert await _burst_lane_tls(cloud, competitor) == tls


async def _resident_lane_tls(cloud: str, competitor: CompetitorId) -> dict[str, object]:
    """Each lane's TLS mode in its public evidence once the warm bout's lane pipelines hand the
    manager their verified harness results (`on_lane_result`), as a live bout's do. The bout then
    stops before its burst, so that evidence is the last word on both verified lanes."""

    class Engine:
        has_timed_setup = True
        _armed = object()

        def bind_claim(self, claim) -> None:
            del claim

        async def prepare(self, bout_id, fencing_token) -> None:
            del bout_id, fencing_token

        async def precommit_launch_intent(self, bout_id, fencing_token) -> None:
            del bout_id, fencing_token

        async def setup(self, bout_id, fencing_token, on_setup_progress, on_lane_progress,
                        on_lane_result):
            del bout_id, fencing_token, on_setup_progress
            for lane_id in ("lakebase", "competitor"):
                await on_lane_progress(SimpleNamespace(
                    lane_id=lane_id, phase="holding", initiated_clients=10_000,
                    authenticated_clients=10_000, held_clients=10_000, peak_held_clients=10_000,
                    sampled_queries_succeeded=64, time_to_target_ms=12_500.0,
                    elapsed_ms=12_500.0, sequence=1))
                await on_lane_result(_exact_lane(lane_id))
            raise RuntimeError("the bout stops after both lanes' results")

        async def cancel_setup_and_settle(self, bout_id) -> None:
            del bout_id

    engine = Engine()
    claim = SimpleNamespace(claim_id="claim-tls", lakebase_job_id="c" * 64,
                            competitor_job_id="d" * 64)
    capsule = SimpleNamespace(variant_contexts={variant: engine for variant in Round5Variant})

    class Warm:
        ring_ready = True
        store = SimpleNamespace()

        async def claim(self, **kwargs):
            del kwargs
            return SimpleNamespace(claim=claim), capsule

        def release_claim_active(self, claim_id) -> None:
            del claim_id

        def require_dispatchable(self, claim) -> None:
            del claim

        async def accept_bell(self, claim_id):
            return BellContext(
                bell_id="bell-tls", claim_id=claim_id, warm_generation=9, bout_id="bout-tls",
                bout_fence=1, bell_at_utc=datetime(2026, 11, 11, tzinfo=UTC),
                t0_monotonic_ns=1_000_000_000)

    run_manager = RunManager(cloud=cloud, connection_spike_factory=lambda _competitor: engine,
                             round5_warm_coordinator=Warm(), clock_ns=lambda: 11_000_000_000)
    operator = BoutOperator(display_name="Round Five Owner", subject="round-five-owner")
    try:
        created = await run_manager.create(SessionCreate(
            competitor=competitor, primary_persona="sre", corners=[Corner.PERFORMANCE],
            round_id=RoundId.SURVIVE_CONNECTION_SPIKE))
        await run_manager.start_arm(created.id, operator)
        for _ in range(100):
            if (await run_manager.get(created.id)).state == SessionState.ARMED:
                break
            await asyncio.sleep(0)
        await run_manager.start_run(created.id, operator)
        for _ in range(200):
            stopped = await run_manager.get(created.id)
            if stopped.state == SessionState.FAILED:
                break
            await asyncio.sleep(0)
        assert stopped.state == SessionState.FAILED, stopped.state
        assert {lane.state for lane in stopped.lanes.values()} == {LaneState.VERIFIED}
        return {lane_id: lane.evidence.get("tls_mode") for lane_id, lane in stopped.lanes.items()}
    finally:
        await run_manager.close()


@pytest.mark.parametrize(("cloud", "competitor", "tls"), EDITIONS,
                         ids=lambda value: getattr(value, "value", None))
async def test_a_warm_bouts_lane_results_state_each_lanes_tls_as_its_clients_connected(
    cloud: str, competitor: CompetitorId, tls: dict[str, str]
) -> None:
    assert await _resident_lane_tls(cloud, competitor) == tls


def test_an_aws_and_an_azure_bout_are_exactly_as_they_were() -> None:
    aws = create(RunManager(), CompetitorId.RDS_POSTGRES, RoundId.WAKE_IDLE_APP)
    assert aws.lanes["competitor"].name == "RDS PostgreSQL"
    assert aws.descent_cost is not None and aws.bout_cost is not None
    assert aws.cost_receipt is not None and aws.cost_receipt.region == "us-west-2"
    azure = create(RunManager(cloud="azure"), CompetitorId.AZURE_POSTGRES, RoundId.WAKE_IDLE_APP)
    assert azure.lanes["competitor"].name == "Azure PostgreSQL"
    assert azure.cost_receipt is not None and azure.cost_receipt.region == "westus2"


# Round 5's timed setup as the room reads it: each edition's own words -----------------------------

#: What a setup phase no edition names still reads, on every edition.
GENERIC_SETUP = "Preparing and verifying the per-bout pooling path"
#: A phase no orchestrator reports, as a later one might.
UNNAMED_PHASE = "rebuilding_the_ring"

# Each line is a phase the competitor's orchestrator reports, the words the room then reads on the
# lane (as its status, and on its setup and runtime lanes), and the lane's runtime phase.
AWS_PROXY_TARGET = ("waiting_for_proxy_target",
                    "Waiting for Proxy and database target to become available",
                    "provisioning_proxy")
#: AWS's competitor setup, in its orchestrator's order (`server/connection_spike_live.py`).
AWS_BUILD = (
    ("creating_proxy", "AWS is creating a new RDS Proxy", "provisioning_proxy"),
    ("freezing_proxy_settings", "Configuring the new RDS Proxy", "provisioning_proxy"),
    ("registering_proxy_target", "Registering the database with the Proxy", "provisioning_proxy"),
    ("waiting_for_proxy_endpoint", "Waiting for AWS to publish the new Proxy's address",
     "provisioning_proxy"),
    AWS_PROXY_TARGET,
)
#: Aurora's wake when its new Proxy waits on capacity, and the Proxy waited for again.
AURORA_WAKE = (("resuming_database", "Waking Aurora for the new Proxy", "provisioning_proxy"),
               AWS_PROXY_TARGET)
AWS_CHECK = (("verifying_topology", "Checking the exact Proxy and database bindings",
              "verifying_proxy"),)
SETUP_LINES = [
    pytest.param("gcp", CompetitorId.ALLOYDB_POSTGRES, (
        ("switching_on_pool", "GCP is switching on AlloyDB's managed connection pool",
         "provisioning_proxy"),
        ("waiting_for_pooled_port", "Waiting for the managed pool to answer on port 6432",
         "provisioning_proxy"),
    ), id="gcp"),
    pytest.param("azure", CompetitorId.AZURE_POSTGRES, (
        ("switching_on_pgbouncer", "Azure is switching on its built-in PgBouncer",
         "provisioning_proxy"),
        ("waiting_for_pooled_port", "Waiting for PgBouncer to commit on port 6432",
         "provisioning_proxy"),
    ), id="azure"),
    pytest.param("aws", CompetitorId.AURORA_SERVERLESS_V2, (*AWS_BUILD, *AURORA_WAKE, *AWS_CHECK),
                 id="aws-aurora"),
    pytest.param("aws", CompetitorId.RDS_POSTGRES, (*AWS_BUILD, *AWS_CHECK), id="aws-rds"),
]


async def _setup_reads(cloud: str, competitor: CompetitorId,
                       phases: list[str]) -> list[SessionSnapshot]:
    """The bout as the room reads it at the bell, then after each of `phases` the competitor's
    timed setup reports. Each report goes through the manager's own setup progress from a warm
    bout's bell, as a live orchestrator's does; the bout then stops before either lane is ready."""

    reads: list[SessionSnapshot] = []
    bout: dict[str, str] = {}

    class Engine:
        has_timed_setup = True
        _armed = object()

        def bind_claim(self, claim) -> None:
            del claim

        async def prepare(self, bout_id, fencing_token) -> None:
            del bout_id, fencing_token

        async def precommit_launch_intent(self, bout_id, fencing_token) -> None:
            del bout_id, fencing_token

        async def setup(self, bout_id, fencing_token, on_setup_progress, on_lane_progress,
                        on_lane_result):
            del bout_id, fencing_token, on_lane_progress, on_lane_result
            reads.append(await run_manager.get(bout["id"]))
            for second, phase in enumerate(phases, start=1):
                await on_setup_progress(SimpleNamespace(
                    lane_id="competitor", phase=phase, status="running",
                    setup_elapsed_ms=second * 1_000.0))
                reads.append(await run_manager.get(bout["id"]))
            raise RuntimeError("the bout stops before either lane is ready")

        async def cancel_setup_and_settle(self, bout_id) -> None:
            del bout_id

    engine = Engine()
    claim = SimpleNamespace(claim_id="claim-words", lakebase_job_id="e" * 64,
                            competitor_job_id="f" * 64)
    capsule = SimpleNamespace(variant_contexts={variant: engine for variant in Round5Variant})

    class Warm:
        ring_ready = True
        store = SimpleNamespace()

        async def claim(self, **kwargs):
            del kwargs
            return SimpleNamespace(claim=claim), capsule

        def release_claim_active(self, claim_id) -> None:
            del claim_id

        def require_dispatchable(self, claim) -> None:
            del claim

        async def accept_bell(self, claim_id):
            return BellContext(
                bell_id="bell-words", claim_id=claim_id, warm_generation=9, bout_id="bout-words",
                bout_fence=1, bell_at_utc=datetime(2026, 12, 2, tzinfo=UTC),
                t0_monotonic_ns=1_000_000_000)

    run_manager = RunManager(cloud=cloud, connection_spike_factory=lambda _competitor: engine,
                             round5_warm_coordinator=Warm(), clock_ns=lambda: 11_000_000_000)
    operator = BoutOperator(display_name="Round Five Owner", subject="round-five-owner")
    try:
        created = await run_manager.create(SessionCreate(
            competitor=competitor, primary_persona="sre", corners=[Corner.PERFORMANCE],
            round_id=RoundId.SURVIVE_CONNECTION_SPIKE))
        bout["id"] = created.id
        await run_manager.start_arm(created.id, operator)
        for _ in range(100):
            if (await run_manager.get(created.id)).state == SessionState.ARMED:
                break
            await asyncio.sleep(0)
        await run_manager.start_run(created.id, operator)
        for _ in range(200):
            stopped = await run_manager.get(created.id)
            if stopped.state == SessionState.FAILED:
                break
            await asyncio.sleep(0)
        assert stopped.state == SessionState.FAILED, stopped.state
        assert len(reads) == len(phases) + 1
        return reads
    finally:
        await run_manager.close()


def _competitor_reads(read: SessionSnapshot) -> tuple[object, ...]:
    """The competitor lane as the room reads it: its activity, its status, the same status on its
    setup and runtime lanes, and its runtime phase."""

    lane, runtime = read.lanes["competitor"], read.round5_runtime.lanes["competitor"]
    return (lane.activity.phase, lane.status, read.round5_setup.lanes["competitor"].status,
            runtime.status, runtime.phase)


def _lakebase_reads(read: SessionSnapshot) -> tuple[object, ...]:
    """Everything the room reads of the Lakebase lane while the competitor sets up."""

    lane, setup = read.lanes["lakebase"], read.round5_setup.lanes["lakebase"]
    runtime = read.round5_runtime.lanes["lakebase"]
    return (lane.state, lane.status, lane.activity, setup.state, setup.status, runtime.phase,
            runtime.status)


@pytest.mark.parametrize(("cloud", "competitor", "lines"), SETUP_LINES)
async def test_each_editions_competitor_setup_reaches_the_room_in_its_own_words(
    cloud: str, competitor: CompetitorId, lines: tuple[tuple[str, str, str], ...]
) -> None:
    # GCP's lane read "Preparing and verifying the per-bout pooling path" through all of AlloyDB's
    # two-minute switch, and Azure's through PgBouncer's: their phases never passed the manager's
    # public ones, so the words kept for them were never looked up.
    phases = [phase for phase, _, _ in lines]
    bell, *reads = await _setup_reads(cloud, competitor, [*phases, UNNAMED_PHASE])
    assert [_competitor_reads(read) for read in reads] == [
        *((phase, words, words, words, runtime) for phase, words, runtime in lines),
        # A phase no edition names is still read as setup, in the generic words.
        ("setup", GENERIC_SETUP, GENERIC_SETUP, GENERIC_SETUP, "verifying_proxy"),
    ]
    # The competitor's setup says nothing on the Lakebase lane, which reads as it did at the bell.
    assert [_lakebase_reads(read) for read in reads] == [_lakebase_reads(bell)] * len(reads)


@pytest.mark.parametrize(("reported", "public"), [
    # The Azure and GCP editions' own setup phases pass as themselves.
    ("switching_on_pool", "switching_on_pool"),
    ("switching_on_pgbouncer", "switching_on_pgbouncer"),
    ("waiting_for_pooled_port", "waiting_for_pooled_port"),
    # AWS's read as they did, and so does everything the burst reports
    # (`LiveConnectionSpikeEngine.run`).
    ("waiting_for_proxy_target", "waiting_for_proxy_target"),
    ("setup_stop", "setup_stop"),
    ("burst", "burst"),
    ("verifying", "setup"),
    ("verified", "setup"),
    # A phase no edition names is still "setup".
    (UNNAMED_PHASE, "setup"),
])
def test_round_fives_public_phases_add_each_editions_setup_and_nothing_else(
    reported: str, public: str
) -> None:
    assert RunManager._round_five_public_phase(reported) == public


# Whether a bout holds the ring: the GCP lease's hold, read from memory alone ----------------------


async def _record(run_manager: RunManager, round_id: RoundId) -> SessionRecord:
    snapshot = await run_manager.create(SessionCreate(
        competitor=CompetitorId.ALLOYDB_POSTGRES, primary_persona="software_engineer",
        corners=[Corner.PERFORMANCE, Corner.COST], round_id=round_id))
    return run_manager._records[snapshot.id]


def _ring_lease(record: SessionRecord, phase: str, *, expires_in: timedelta) -> BoutLease:
    now = datetime.now(UTC)
    return BoutLease(
        lease_id=f"lease-{phase}", fencing_token=7, session_id=record.snapshot.id,
        operator=BoutOperator(display_name="Local operator"),
        owner_subject="local:local operator", phase=phase,
        session_state=record.snapshot.state, round_id=record.snapshot.round.id.value,
        round_title=record.snapshot.round.title,
        competitor_id=record.snapshot.competitor.id.value,
        competitor_name=record.snapshot.competitor.short_name,
        started_at=now - timedelta(minutes=2), updated_at=now, expires_at=now + expires_in)


def test_no_session_and_a_card_only_drafted_hold_no_ring() -> None:
    run_manager = RunManager(cloud="gcp")
    assert run_manager.ring_in_use() is False
    create(run_manager, CompetitorId.ALLOYDB_POSTGRES, RoundId.MAKE_SCHEMA_CHANGE_SAFELY)
    assert run_manager.ring_in_use() is False


@pytest.mark.parametrize("state", [SessionState.CHECKING, SessionState.ARMED, SessionState.RUNNING])
def test_a_checking_armed_or_running_bout_holds_the_ring(state: SessionState) -> None:
    run_manager = RunManager(cloud="gcp")
    snapshot = create(run_manager, CompetitorId.ALLOYDB_POSTGRES, RoundId.RECOVER_DELETED_ORDER)
    run_manager._records[snapshot.id].snapshot.state = state
    assert run_manager.ring_in_use() is True


async def test_a_finished_bout_holds_the_ring_until_its_cooldown_or_cleanup_settles() -> None:
    run_manager = RunManager(cloud="gcp", connection_spike_factory=lambda _competitor: object())
    # Round 1 verified, its return-to-idle cooldown still watching both corners.
    cooled = await _record(run_manager, RoundId.WAKE_IDLE_APP)
    cooled.snapshot.state = SessionState.VERIFIED
    idle = asyncio.Event()
    cooled.cooldown_task = asyncio.create_task(idle.wait())
    assert run_manager.ring_in_use() is True
    idle.set()
    await cooled.cooldown_task
    assert run_manager.ring_in_use() is False

    # Round 2 toweled, its copy's cleanup still fenced by the ring lease the card reads.
    towelled = await _record(run_manager, RoundId.MAKE_SCHEMA_CHANGE_SAFELY)
    towelled.snapshot.state = SessionState.TOWELLED
    towelled.lease = _ring_lease(towelled, "towel_cleanup", expires_in=timedelta(seconds=60))
    assert run_manager.ring_in_use() is True
    # A lease past its expiry is no authority anywhere: the row is free and the card reopens.
    towelled.lease = _ring_lease(towelled, "towel_cleanup", expires_in=timedelta(seconds=-1))
    assert run_manager.ring_in_use() is False

    # Round 5 failed, its pool's cleanup fenced by the cleanup ring, then its convergence retry.
    spiked = await _record(run_manager, RoundId.SURVIVE_CONNECTION_SPIKE)
    spiked.snapshot.state = SessionState.FAILED
    spiked.round5_lease = _ring_lease(spiked, "round5_cleanup", expires_in=timedelta(seconds=60))
    assert run_manager.ring_in_use() is True
    spiked.round5_lease = None
    converged = asyncio.Event()
    spiked.connection_spike_cleanup_retry_task = asyncio.create_task(converged.wait())
    assert run_manager.ring_in_use() is True
    converged.set()
    await spiked.connection_spike_cleanup_retry_task

    # Every bout settled: nothing holds the ring.
    assert run_manager.ring_in_use() is False


async def test_ring_in_use_reads_memory_alone_from_a_worker_thread() -> None:
    # The lease asks from its renewal's worker thread: with every lock the manager has taken by the
    # event loop, the answer still comes back, so none is waited on.
    run_manager = RunManager(cloud="gcp")
    record = await _record(run_manager, RoundId.MAKE_SCHEMA_CHANGE_SAFELY)
    record.snapshot.state = SessionState.ARMED
    async with run_manager._records_lock, record.lock, record.lease_lock:
        assert await asyncio.wait_for(asyncio.to_thread(run_manager.ring_in_use), 5) is True


def test_ring_in_use_never_raises(monkeypatch, caplog) -> None:
    caplog.set_level(logging.WARNING, logger="server.manager")
    run_manager = RunManager(cloud="gcp")
    create(run_manager, CompetitorId.ALLOYDB_POSTGRES, RoundId.MAKE_SCHEMA_CHANGE_SAFELY)

    def broken(_record: SessionRecord) -> list[asyncio.Task[None]]:
        raise RuntimeError("a record this cannot read")

    monkeypatch.setattr(RunManager, "_ring_work", staticmethod(broken))
    # Read as not in use, so the lease moves as it did before it asked, and said in the log.
    assert run_manager.ring_in_use() is False
    assert any("Could not tell whether a bout holds the ring" in record.getMessage()
               for record in caplog.records)
