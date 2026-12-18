"""The installer's Round 6 proof across process boundaries. No Google, Spark or warehouse."""

from __future__ import annotations

import json
import sqlite3
import stat
from contextlib import closing
from datetime import datetime, timedelta

import pytest
from test_gcp_lanes_setup import (
    BACKFILL,
    BUCKET,
    HISTORY_COMMIT,
    PROOF_START,
    FakeApi,
    _lakebase_rounds,
    full_manifest,
    interrupted_merge,
    round6_lane,
)

from server import gcp_lanes_setup, lifecycle
from server.gcp_lanes_setup import GcpLaneSetupError
from server.gcp_spark import SparkLaneError
from server.gcp_spark_jobs import round6_merge
from server.round6_aws_lifecycle import BASELINE_ROW

STREAM = "r6-src-stream"
PREFIX = f"gs://{BUCKET}/r6/datastream/round6/"


def test_cold_and_warm_merges_both_exclude_old_files_even_inside_sparks_margin(
    monkeypatch, tmp_path,
):
    api = FakeApi()
    api.files.append({**BACKFILL, "name": "r6/datastream/round6/old.avro",
                      "timeCreated": "2026-11-10T02:59:59Z", "updated": "2026-11-10T03:01:10Z"})
    options = {"replication_password": "Kept-Pw1", "backfill_record": tmp_path / "proof.json"}
    api.batch_state = "FAILED"
    with pytest.raises(GcpLaneSetupError, match="ended FAILED"):
        round6_lane(monkeypatch, api, **options)
    api.batch_state = "SUCCEEDED"
    seal, _ = round6_lane(monkeypatch, api, now=lambda: PROOF_START + timedelta(days=1),
                          **options)
    assert seal.output_prefix == PREFIX  # the live bout must still see the full prefix
    batches = [body for call, body in api.calls if call == "create_batch"]
    assert len(batches) == 2
    listing = [(f"gs://{BUCKET}/{item['name']}", int(datetime.fromisoformat(
        item.get("updated", item["timeCreated"])).timestamp() * 1000)) for item in api.files]
    for batch in batches:
        args = round6_merge.parse_arguments(batch["pysparkBatch"]["args"])
        assert datetime.fromisoformat(args.since) == PROOF_START
        cutoff = round6_merge.since_millis(args.since)
        # Negative control: listing the prefix would append the baseline twice.
        assert len(round6_merge.new_avro_files(listing, cutoff, [])) == 2
        actual = [(name, stamp) for name, stamp in listing
                  if name == args.source or name.startswith(args.source + "/")]
        assert round6_merge.new_avro_files(actual, cutoff, []) == [
            f"gs://{BUCKET}/{BACKFILL['name']}"]


def test_a_lost_start_can_recover_its_file_before_any_batch_was_submitted(monkeypatch, tmp_path):
    api = FakeApi()
    record = tmp_path / "proof.json"
    move = api.set_stream_state
    options = {"replication_password": "Kept-Pw1", "backfill_record": record}

    def lost(region, stream, state):
        if state == "RUNNING":
            saved = json.loads(record.read_text())
            assert datetime.fromisoformat(saved["since"]) == PROOF_START
            assert saved["avro"] is None and not saved["merge_requested"]
            move(region, stream, state)
            raise OSError("lost response")
        return move(region, stream, state)

    monkeypatch.setattr(api, "set_stream_state", lost)
    with pytest.raises(OSError, match="lost response"):
        round6_lane(monkeypatch, api, **options)
    assert api.streams[STREAM] == "PAUSED" and api.files == [BACKFILL]
    round6_lane(monkeypatch, api, now=lambda: PROOF_START + timedelta(days=1), **options)
    assert [move[1] for call, move in api.calls if call == "stream_state"] == ["RUNNING", "PAUSED"]
    saved = json.loads(record.read_text())
    assert saved["avro"] == [BACKFILL["name"], "1"] and saved["merge_requested"]
    assert stat.S_IMODE(record.stat().st_mode) == 0o600 and "Kept-Pw1" not in record.read_text()


@pytest.mark.parametrize("damage", [
    "missing record", "corrupt record", "different run", "different stream", "epoch cutoff",
    "missing input", "replaced generation", "late file", "stale commit", "empty commit",
])
def test_an_unprovable_retry_never_submits_registers_or_grants(monkeypatch, tmp_path, damage):
    api = FakeApi()
    options = interrupted_merge(monkeypatch, api, tmp_path)
    record = options["backfill_record"]
    api.streams[STREAM] = "RUNNING"
    api.objects[HISTORY_COMMIT] = 256
    if damage == "missing record":
        record.unlink()
    elif damage == "corrupt record":
        record.write_text("{")
    elif damage == "different run":
        record.write_text(record.read_text().replace("gcp-20261109-test", "another-run"))
    elif damage == "different stream":
        api.stream_created = "2026-11-10T02:56:00Z"
    elif damage == "epoch cutoff":
        altered = {**json.loads(record.read_text()), "since": round6_merge.EPOCH}
        record.write_text(json.dumps(altered))
    elif damage == "missing input":
        api.files.clear()
    elif damage == "replaced generation":
        api.files[0]["generation"] = "2"
    elif damage == "late file":
        api.files[0]["timeCreated"] = "2026-11-10T04:00:00Z"
        api.commit_created = "2026-11-10T04:02:00Z"
    elif damage == "stale commit":
        api.commit_created = "2026-11-10T02:59:00Z"
    elif damage == "empty commit":
        api.objects[HISTORY_COMMIT] = 0
    with pytest.raises(GcpLaneSetupError):
        round6_lane(monkeypatch, api, now=lambda: PROOF_START + timedelta(days=1), **options)
    assert api.streams[STREAM] == "PAUSED"
    assert not any(call in ("create_batch", "warehouse") for call, _ in api.calls)


def test_a_stray_delta_commit_is_never_adopted_even_after_repeated_failures(monkeypatch, tmp_path):
    api = FakeApi()
    api.objects[HISTORY_COMMIT] = 256
    record = tmp_path / "proof.json"
    for _ in range(2):
        with pytest.raises(GcpLaneSetupError, match="no recorded proof submit"):
            round6_lane(monkeypatch, api, replication_password="Kept-Pw1", backfill_record=record)
        assert not json.loads(record.read_text())["merge_requested"]
    assert api.streams[STREAM] == "PAUSED"
    assert not any(call in ("create_batch", "warehouse") for call, _ in api.calls)


def test_history_cannot_mask_a_different_source_at_the_same_order_id(monkeypatch, tmp_path):
    api = FakeApi()
    options = interrupted_merge(monkeypatch, api, tmp_path)
    api.objects[HISTORY_COMMIT] = 256
    api.streams[STREAM] = "RUNNING"
    with pytest.raises(GcpLaneSetupError, match="source is not at its exact baseline"):
        round6_lane(monkeypatch, api, source_matches=False, **options)
    assert api.calls == [("stream_state", (STREAM, "PAUSED"))]


def test_two_new_files_without_a_proven_choice_stop_before_the_append(monkeypatch, tmp_path):
    api = FakeApi()
    move = api.set_stream_state

    def duplicate(region, stream, state):
        operation = move(region, stream, state)
        if state == "RUNNING":
            api.files.append({**BACKFILL, "name": "r6/datastream/round6/second.avro"})
        return operation

    monkeypatch.setattr(api, "set_stream_state", duplicate)
    for _ in range(2):
        with pytest.raises(GcpLaneSetupError, match="multiple Avro files"):
            round6_lane(monkeypatch, api, replication_password="Kept-Pw1",
                        backfill_record=tmp_path / "proof.json")
    assert api.streams[STREAM] == "PAUSED"
    assert not any(call in ("create_batch", "warehouse") for call, _ in api.calls)


@pytest.mark.parametrize("during", ["list_batches", "create_batch"])
def test_a_replacement_during_park_or_merge_never_seals(monkeypatch, tmp_path, during):
    api = FakeApi()
    action = getattr(api, during)

    def replace(*args, **kwargs):
        api.files[0]["generation"] = "2"
        return action(*args, **kwargs)

    monkeypatch.setattr(api, during, replace)
    for _ in range(2):
        with pytest.raises(GcpLaneSetupError, match="changed"):
            round6_lane(monkeypatch, api, replication_password="Kept-Pw1",
                        backfill_record=tmp_path / "proof.json")
    assert api.streams[STREAM] == "PAUSED"
    assert sum(call == "create_batch" for call, _ in api.calls) == int(during == "create_batch")
    assert not any(call == "warehouse" for call, _ in api.calls)


def test_a_failed_park_preserves_the_original_selection_despite_later_files(monkeypatch, tmp_path):
    api = FakeApi()
    options = {"replication_password": "Kept-Pw1", "backfill_record": tmp_path / "proof.json"}
    listing = api.list_batches
    monkeypatch.setattr(api, "list_batches", lambda *a, **kw: [{"name": "adr6-unknown"}])
    with pytest.raises(SparkLaneError, match="STATE_UNSPECIFIED"):
        round6_lane(monkeypatch, api, **options)
    assert api.streams[STREAM] == "PAUSED"
    assert not any(call in ("create_batch", "warehouse") for call, _ in api.calls)

    monkeypatch.setattr(api, "list_batches", listing)
    api.files.append({**BACKFILL, "name": "r6/datastream/round6/later.avro",
                      "timeCreated": "2026-11-10T03:01:00Z"})
    round6_lane(monkeypatch, api, now=lambda: PROOF_START + timedelta(days=1), **options)
    [batch] = [body for call, body in api.calls if call == "create_batch"]
    args = round6_merge.parse_arguments(batch["pysparkBatch"]["args"])
    assert args.source == f"gs://{BUCKET}/{BACKFILL['name']}"


def test_failure_to_record_intent_stops_before_submit_and_preserves_the_input(
    monkeypatch, tmp_path,
):
    api = FakeApi()
    record = tmp_path / "proof.json"
    options = {"replication_password": "Kept-Pw1", "backfill_record": record}
    save = gcp_lanes_setup._private

    def fail(path, text):
        if json.loads(text)["merge_requested"]:
            raise OSError("record write failed")
        save(path, text)

    monkeypatch.setattr(gcp_lanes_setup, "_private", fail)
    with pytest.raises(OSError, match="record write failed"):
        round6_lane(monkeypatch, api, **options)
    assert json.loads(record.read_text())["avro"] == [BACKFILL["name"], "1"]
    assert api.streams[STREAM] == "PAUSED"
    assert not any(call == "create_batch" for call, _ in api.calls)
    monkeypatch.setattr(gcp_lanes_setup, "_private", save)
    api.calls.clear()
    round6_lane(monkeypatch, api, now=lambda: PROOF_START + timedelta(days=1), **options)
    assert sum(call == "create_batch" for call, _ in api.calls) == 1
    assert not any(call == "stream_state" for call, _ in api.calls)


def test_the_history_query_requires_a_single_row_with_every_baseline_field(monkeypatch):
    """Run the actual aggregate: a WHERE matching one of two different copies isn't proof."""

    manifest = _lakebase_rounds(full_manifest())
    with closing(sqlite3.connect(":memory:")) as database:
        database.execute("CREATE TABLE history (order_id, sku, store, quantity, total_cents, "
                         "status, proof_nonce)")
        grants = []

        def warehouse(profile, warehouse_id, statement):
            if statement.startswith("GRANT"):
                grants.append(statement)
            if statement.startswith("SELECT"):
                rows = database.execute(statement).fetchall()
                return {"manifest": {"schema": {"columns": [{"name": "n"}]}},
                        "result": {"data_array": rows}}
            return {}

        monkeypatch.setattr(lifecycle, "_sql_statement", warehouse)
        wrong = (*BASELINE_ROW[:-1], "wrong-nonce")
        for orders in ([], [wrong], [BASELINE_ROW, wrong], [BASELINE_ROW, BASELINE_ROW]):
            database.execute("DELETE FROM history")
            database.executemany("INSERT INTO history VALUES (?, ?, ?, ?, ?, ?, ?)", orders)
            with pytest.raises(GcpLaneSetupError, match="exactly one baseline"):
                gcp_lanes_setup._register_round6_history(manifest, "w", "history", PREFIX)
        assert not grants
        database.execute("DELETE FROM history")
        database.execute("INSERT INTO history VALUES (?, ?, ?, ?, ?, ?, ?)", BASELINE_ROW)
        gcp_lanes_setup._register_round6_history(manifest, "w", "history", PREFIX)
        assert len(grants) == 1
