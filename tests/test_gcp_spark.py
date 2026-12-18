"""server/gcp_spark.py: Round 4's GCP lane through the real Round4RaceEngine, and the batch job
over a scripted Google API.

Dataproc and the r4 cluster are faked. Each bout is one batch at one Delta version, and it carries
the source's row once that version holds it, after a cold start (130 to 141 s in Phase 0,
milliseconds here). Identifiers are placeholders.
"""

from __future__ import annotations

import time
from datetime import UTC, datetime
from typing import Any

import pytest
from test_gcp_api import client, ok

from server.gcp_api import GcpError
from server.gcp_spark import (
    DELTA_PACKAGES,
    BatchRun,
    Round4SparkLane,
    SparkBatchJob,
    SparkLaneError,
    batch_body,
    batch_id,
    history_location,
    password_secret_version,
    round4_batch_arguments,
    round6_merge_arguments,
)
from server.round4_race import COMPETITOR_LANE, LAKEBASE_LANE, Verdict
from tests.test_round4_race import BASELINE, FakeLane, FakeSource, engine, quiet, update

PROJECT = "example-project"
REGION = "us-west1"
RUN = "gcp-20260101-0000-0000"
LOCATION = "gs://example-anti-demo-bucket/r4/source/anti_demo/model_scores_source"


def test_a_batch_run_reads_dataprocs_fields() -> None:
    run = BatchRun.from_api({
        "name": f"projects/{PROJECT}/locations/{REGION}/batches/adr4-bout-1", "state": "SUCCEEDED",
        "createTime": "2026-11-10T03:00:00.5Z", "stateTime": "2026-11-10T03:02:20Z",
        "stateMessage": "done"})
    assert run.batch_id == "adr4-bout-1" and run.ended and not run.active
    assert run.created_at == datetime(2026, 11, 10, 3, 0, 0, 500_000, tzinfo=UTC)
    assert run.ended_at == datetime(2026, 11, 10, 3, 2, 20, tzinfo=UTC)
    running = BatchRun.from_api({"name": "x/adr4-bout-2", "state": "RUNNING"})
    assert running.active and running.ended_at is None


def test_batch_ids_follow_dataprocs_grammar() -> None:
    assert batch_id("adr4", "Bout_ID 123") == "adr4-bout-id-123"
    assert len(batch_id("adr6", "x" * 90)) <= 63
    with pytest.raises(SparkLaneError):
        batch_id("adr4", "")


def test_a_batch_body_carries_delta_and_avro_with_each_property_its_own_key() -> None:
    body = batch_body(job_file="gs://b/spark/jobs/round4_upsert.py", args=["--x", "1"],
                      service_account=f"anti-demo-spark@{PROJECT}.iam.gserviceaccount.com",
                      subnet=f"projects/{PROJECT}/regions/{REGION}/subnetworks/net",
                      labels={"anti-demo-run-id": RUN}, jar_files=["gs://b/spark/jars/pg.jar"])
    properties = body["runtimeConfig"]["properties"]
    # Phase 0's gcloud gotcha (FINDINGS 22) cannot happen: the packages list is one value.
    assert properties["spark.jars.packages"] == ",".join(DELTA_PACKAGES)
    assert properties["spark.sql.extensions"] == "io.delta.sql.DeltaSparkSessionExtension"
    assert body["runtimeConfig"]["version"] == "2.2"
    assert body["pysparkBatch"] == {"mainPythonFileUri": "gs://b/spark/jobs/round4_upsert.py",
                                    "args": ["--x", "1"], "jarFileUris": ["gs://b/spark/jars/pg.jar"]}
    assert body["environmentConfig"]["executionConfig"]["subnetworkUri"].endswith("/net")
    assert body["labels"] == {"anti-demo-run-id": RUN}
    with pytest.raises(SparkLaneError):
        batch_body(job_file="s3://b/x.py", args=[], service_account="a", subnet="s", labels={})


def test_the_jobs_arguments_are_one_list_for_the_proof_and_the_bell() -> None:
    args = round4_batch_arguments(
        source_location=LOCATION, version=11, table_id="0000-1111", host="203.0.113.24",
        port=5432, database="anti_demo", user="postgres",
        password_secret=password_secret_version(PROJECT, "example-alloydb-password"))
    assert args[:6] == ["--source", LOCATION, "--version", "11", "--table-id", "0000-1111"]
    assert "--password-secret" in args and args[args.index("--password-secret") + 1] == (
        f"projects/{PROJECT}/secrets/example-alloydb-password/versions/latest")
    assert args[-6:] == ["--schema", "round4", "--table", "model_score_ledger",
                         "--staging", "model_score_staging"]
    merge = round6_merge_arguments(source="gs://b/r6/datastream/round6/",
                                   target=history_location("b"),
                                   since="2026-11-10T03:00:00.000000Z", run_seconds=600)
    assert merge == ["--source", "gs://b/r6/datastream/round6/", "--target",
                     "gs://b/r6/history/alloydb/", "--since", "2026-11-10T03:00:00.000000Z",
                     "--run-seconds", "600"]


def test_the_job_lists_cancels_and_parks_its_batches_over_the_api() -> None:
    running = {"name": f"projects/{PROJECT}/locations/{REGION}/batches/adr4-a", "state": "RUNNING",
               "operation": f"projects/{PROJECT}/regions/{REGION}/operations/op-a"}
    ended = {"name": f"projects/{PROJECT}/locations/{REGION}/batches/adr4-b", "state": "SUCCEEDED"}
    api, transport, _ = client([
        ("GET", "/batches?", ok({"batches": [running, ended]})),
        ("GET", "/batches/adr4-a", ok(running)),
        ("POST", "/operations/op-a:cancel", ok({})),
        ("GET", "/batches?", ok({"batches": [{**running, "state": "CANCELLED"}, ended]})),
    ])
    job = SparkBatchJob(api, REGION, run_id=RUN, round_key="r4", clock=lambda: 0.0,
                        sleep=lambda _s: None)
    assert job.filter == f"labels.anti-demo-run-id = {RUN} AND labels.anti-demo-round = r4"
    assert job.park() == ["adr4-a"]
    listed = [url for method, url, _ in transport.calls if "/batches?" in url]
    assert all("filter=labels.anti-demo-run-id" in url for url in listed)
    assert any(url.endswith("op-a:cancel") for _, url, _ in transport.calls)


def test_a_park_that_cannot_end_a_batch_says_it_is_still_billing() -> None:
    running = {"name": "x/adr4-a", "state": "RUNNING",
               "operation": "projects/p/regions/r/operations/o"}
    ticks = [0.0]
    api, _, _ = client([
        ("GET", "/batches?", ok({"batches": [running]})),
        ("GET", "/batches/adr4-a", ok(running)),
        ("POST", "/operations/o:cancel", ok({})),
        ("GET", "/batches?", ok({"batches": [{**running, "state": "CANCELLING"}]})),
    ], clock=ticks)
    job = SparkBatchJob(api, REGION, run_id=RUN, round_key="r4", clock=lambda: ticks[0],
                        sleep=lambda seconds: ticks.__setitem__(0, ticks[0] + 1000.0))
    with pytest.raises(SparkLaneError, match="still billing"):
        job.park()


@pytest.mark.parametrize("ambiguous", [
    {"name": "x/adr6-uncertain"}, {"name": "x/adr6-uncertain", "state": None},
    {"name": "x/adr6-uncertain", "state": "STATE_UNSPECIFIED"},
    {"name": "x/adr6-uncertain", "state": "NEW_STATE"}, {"state": "RUNNING"},
])
def test_park_refuses_an_ambiguous_batch_but_cancels_a_known_sibling(ambiguous) -> None:
    running = {"name": "x/adr6-known", "state": "RUNNING", "operation": "operations/known"}
    api, transport, _ = client([
        ("GET", "/batches?", ok({"batches": [ambiguous, running]})),
        ("GET", "/batches/adr6-known", ok(running)),
        ("POST", "/operations/known:cancel", ok({})),
    ])
    job = SparkBatchJob(api, REGION, run_id=RUN, round_key="r6")
    with pytest.raises(SparkLaneError, match="Cannot confirm r6 is parked") as failed:
        job.park()
    assert (ambiguous.get("state") or "STATE_UNSPECIFIED") in str(failed.value)
    assert not transport.script


def test_a_cancel_is_not_proof_when_the_next_listing_omits_state() -> None:
    running = {"name": "x/adr4-known", "state": "RUNNING", "operation": "operations/known"}
    api, transport, _ = client([
        ("GET", "/batches?", ok({"batches": [running]})),
        ("GET", "/batches/adr4-known", ok(running)),
        ("POST", "/operations/known:cancel", ok({})),
        ("GET", "/batches?", ok({"batches": [{"name": "x/adr4-known"}]})),
    ])
    job = SparkBatchJob(api, REGION, run_id=RUN, round_key="r4", sleep=lambda _s: None)
    with pytest.raises(SparkLaneError, match="adr4-known.*STATE_UNSPECIFIED"):
        job.park()
    assert not transport.script


def test_a_submit_is_never_sent_twice_on_a_silent_server_error() -> None:
    from server.gcp_api import Response

    api, transport, _ = client([("POST", "/batches?batchId=adr4-x", Response(503, None, {}))])
    job = SparkBatchJob(api, REGION, run_id=RUN, round_key="r4")
    with pytest.raises(GcpError):
        job.start("adr4-x", {"pysparkBatch": {}})
    assert len([call for call in transport.calls if call[0] == "POST"]) == 1


# --- The lane through the real engine -------------------------------------------------------------


class FakeSparkJob:
    """`SparkBatchJob`'s verbs over a fake Dataproc: a batch reads one version and lands it."""

    def __init__(self, source: FakeSource, *, delay: float = 0.05, ends: str = "SUCCEEDED",
                 delivers: bool = True) -> None:
        self.source = source
        self.delay = delay
        self.ends = ends
        self.delivers = delivers
        self.runs: list[dict[str, Any]] = []
        self.destination = BASELINE
        self.parks = 0

    def start(self, batch: str, body: dict[str, Any]) -> str:
        args = body["args"]
        self.runs.append({"id": batch, "version": int(args[args.index("--version") + 1]),
                          "table_id": args[args.index("--table-id") + 1],
                          "location": args[args.index("--source") + 1],
                          "at": time.monotonic(), "cancelled": False})
        return batch

    def _state(self, run: dict[str, Any]) -> str:
        if run["cancelled"]:
            return "CANCELLED"
        return self.ends if time.monotonic() - run["at"] >= self.delay else "RUNNING"

    def run(self, batch: str) -> BatchRun:
        run = next(item for item in self.runs if item["id"] == batch)
        return BatchRun(batch_id=batch, state=self._state(run), created_at=None, ended_at=None)

    def active_batches(self) -> list[BatchRun]:
        return [self.run(item["id"]) for item in self.runs if self._state(item) == "RUNNING"]

    def park(self, notify: Any = None) -> list[str]:
        self.parks += 1
        cancelled = []
        for item in self.runs:
            if self._state(item) == "RUNNING":
                item["cancelled"] = True
                cancelled.append(item["id"])
        return cancelled

    def read_target(self) -> Any:
        for item in self.runs:
            if (self.delivers and self._state(item) == "SUCCEEDED"
                    and item["version"] >= self.source.version):
                self.destination = self.source.row
        return self.destination


class TargetReader:
    def __init__(self, job: FakeSparkJob) -> None:
        self.job = job

    async def read(self, entity_id: str) -> Any:
        return self.job.read_target()

    async def aclose(self) -> None:
        return None


def spark_lane(source: FakeSource, **options: Any) -> tuple[Round4SparkLane, FakeSparkJob, list]:
    job = FakeSparkJob(source, **options)
    location_reads: list[str] = []

    async def open_reader() -> TargetReader:
        return TargetReader(job)

    async def ledger(entity_id: str) -> dict[str, Any] | None:
        done = [item for item in job.runs if job._state(item) == "SUCCEEDED"]
        return None if not done else {"delta_table_id": "table-1", "deleted": False,
                                      "delta_commit_version": done[-1]["version"],
                                      "applied_at": None}

    async def source_location() -> str:
        location_reads.append(LOCATION)
        return LOCATION

    def batch_for(location: str, version: int, table_id: str) -> dict[str, Any]:
        return {"args": ["--source", location, "--version", str(version), "--table-id", table_id]}

    lane = Round4SparkLane(job, source, open_reader, ledger,  # type: ignore[arg-type]
                           entity_id="customer-0001", source_location=source_location,
                           batch_for=batch_for)
    return lane, job, location_reads


@pytest.mark.asyncio
async def test_the_bell_submits_one_batch_at_the_version_after_prepares_and_it_verifies() -> None:
    source = FakeSource()
    lakebase = FakeLane(LAKEBASE_LANE, source, delay=0.01)
    gcp, job, location_reads = spark_lane(source, delay=0.08)
    race = engine(source, lakebase, gcp)

    arm = await race.prepare(quiet)
    result = await race.run(arm, update(), quiet)

    assert arm.source_version == 10
    assert [run["version"] for run in job.runs] == [11]  # one batches.create, just after Prepare's
    assert job.runs[0]["table_id"] == "table-1"  # the bell's table, as Glue's run argument is
    assert job.runs[0]["location"] == LOCATION and location_reads == [LOCATION]  # before the bell
    assert job.runs[0]["id"].startswith("adr4-")
    outcome = result.outcomes[COMPETITOR_LANE]
    assert outcome.verified
    # The keys the room's replay reads.
    assert outcome.evidence["spark_starting_version"] == 11
    assert outcome.evidence["spark_batch"] == job.runs[0]["id"]
    assert outcome.evidence["spark_batch_started_at"].endswith("+00:00")
    assert outcome.evidence["ledger_version_covers_commit"] is True
    assert result.resolution.verdict is Verdict.WIN and result.resolution.winner == LAKEBASE_LANE


@pytest.mark.asyncio
async def test_a_failed_batch_is_the_lanes_failure_with_dataprocs_words_kept_off_the_card() -> None:
    source = FakeSource()
    lakebase = FakeLane(LAKEBASE_LANE, source, delay=0.01)
    gcp, _, _ = spark_lane(source, delay=0.02, ends="FAILED")
    race = engine(source, lakebase, gcp)

    result = await race.run(await race.prepare(quiet), update(), quiet)

    outcome = result.outcomes[COMPETITOR_LANE]
    assert not outcome.verified and not outcome.timed_out
    assert outcome.failure == "The Spark batch ended Failed"


@pytest.mark.asyncio
async def test_a_batch_that_succeeded_without_the_row_ends_the_lane_rather_than_censor_it() -> None:
    source = FakeSource()
    lakebase = FakeLane(LAKEBASE_LANE, source, delay=0.01)
    gcp, _, _ = spark_lane(source, delay=0.02, delivers=False)
    race = engine(source, lakebase, gcp)

    result = await race.run(await race.prepare(quiet), update(), quiet)

    outcome = result.outcomes[COMPETITOR_LANE]
    assert not outcome.verified and not outcome.timed_out
    assert outcome.failure == "The Spark batch ended without delivering the row"


@pytest.mark.asyncio
async def test_prepare_parks_whatever_batch_is_in_flight() -> None:
    source = FakeSource()
    gcp, job, _ = spark_lane(source, delay=10.0)
    job.start("adr4-old", {"args": ["--source", LOCATION, "--version", "9", "--table-id", "t"]})
    assert job.active_batches()
    await gcp.confirm_parked(quiet)
    assert job.parks == 1 and not job.active_batches()
