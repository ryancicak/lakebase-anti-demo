"""The GCP edition's Spark job scripts (server/gcp_spark_jobs): they parse, their SQL and path
rules hold without Spark, and their arguments refuse what a batch could misuse.

No Spark, no Google: the scripts' `main()` is never called here.
"""

from __future__ import annotations

import ast

import pytest

from server.gcp_spark_jobs import ROUND4_JOB, ROUND6_JOB, round4_upsert, round6_merge


@pytest.mark.parametrize("path", [ROUND4_JOB, ROUND6_JOB], ids=lambda item: item.name)
def test_each_job_parses_and_imports_nothing_of_the_server(path) -> None:
    tree = ast.parse(path.read_text(encoding="utf-8"))
    imported = {node.module.split(".")[0] for node in ast.walk(tree)
                if isinstance(node, ast.ImportFrom) and node.module}
    imported |= {alias.name.split(".")[0] for node in ast.walk(tree)
                 if isinstance(node, ast.Import) for alias in node.names}
    # The batch runs on Serverless Spark, far from this repository: nothing of `server` rides.
    assert "server" not in imported
    assert "pyspark" in imported


def test_round_fours_upsert_is_the_glue_jobs_guard_from_the_staging_table() -> None:
    statement = round4_upsert.upsert_from_staging("round4", "model_score_ledger",
                                                  "model_score_staging")
    assert statement.startswith('INSERT INTO "round4"."model_score_ledger"')
    assert 'FROM "round4"."model_score_staging"' in statement
    assert "ON CONFLICT (entity_id) DO UPDATE SET" in statement
    # A change applies from a different Delta table or a higher commit version, never otherwise.
    assert ('WHERE "round4"."model_score_ledger".delta_table_id IS DISTINCT FROM '
            'EXCLUDED.delta_table_id OR "round4"."model_score_ledger".delta_commit_version < '
            "EXCLUDED.delta_commit_version") in statement
    assert "deleted, applied_at" in statement and "false, clock_timestamp()" in statement


def test_round_fours_identifiers_and_url_refuse_what_is_not_plain() -> None:
    with pytest.raises(ValueError):
        round4_upsert.quoted('round4"; DROP TABLE x; --')
    assert round4_upsert.jdbc_url("203.0.113.9", 5432, "anti_demo") == (
        "jdbc:postgresql://203.0.113.9:5432/anti_demo?sslmode=require")
    with pytest.raises(ValueError):
        round4_upsert.jdbc_url("203.0.113.9/evil", 5432, "anti_demo")


def test_round_fours_arguments_are_checked_before_anything_runs() -> None:
    good = ["--source", "gs://example-anti-demo-bucket/r4/source/t", "--version", "11",
            "--table-id", "0000-1111", "--host", "203.0.113.9", "--database", "anti_demo",
            "--user", "postgres", "--password-secret",
            "projects/example-project/secrets/example-alloydb-password/versions/latest"]
    args = round4_upsert.parse_arguments(good)
    assert (args.version, args.schema, args.table, args.staging) == (
        11, "round4", "model_score_ledger", "model_score_staging")
    with pytest.raises(ValueError, match="gs://"):
        round4_upsert.parse_arguments([*good[2:], "--source", "s3://bucket/x"])
    with pytest.raises(ValueError, match="Secret Manager"):
        round4_upsert.parse_arguments([*good[:-1], "not-a-secret"])


def test_round_sixs_file_rules_pick_the_bouts_new_avro_files_once() -> None:
    assert round6_merge.gs_location("gs://bucket/r6/datastream/") == "gs://bucket/r6/datastream"
    with pytest.raises(ValueError):
        round6_merge.gs_location("gs://bucket")
    since = round6_merge.since_millis("2026-11-10T03:00:10Z")
    # The skew margin is taken off, so a file stamped just before the bell is still the bout's.
    assert since == 1_794_279_610_000 - int(round6_merge.SINCE_MARGIN_SECONDS * 1000)
    listing = [("gs://b/p/2026/11/10/03/00/a.avro", since + 1),
               ("gs://b/p/2026/11/10/02/59/old.avro", since - 1),
               ("gs://b/p/2026/11/10/03/00/b.avro", since + 2),
               ("gs://b/p/2026/11/10/03/00/notes.txt", since + 3)]
    assert round6_merge.new_avro_files(listing, since, merged=[]) == [
        "gs://b/p/2026/11/10/03/00/a.avro", "gs://b/p/2026/11/10/03/00/b.avro"]
    assert round6_merge.new_avro_files(listing, since,
                                       merged=["gs://b/p/2026/11/10/03/00/a.avro"]) == [
        "gs://b/p/2026/11/10/03/00/b.avro"]


def test_round_sixs_arguments_default_to_a_bouts_waits() -> None:
    args = round6_merge.parse_arguments(["--source", "gs://b/r6/datastream/round6",
                                         "--target", "gs://b/r6/history/alloydb"])
    assert args.since == round6_merge.EPOCH
    assert (args.run_seconds, args.first_file_wait_seconds, args.poll_seconds) == (
        600.0, 600.0, 2.0)
    with pytest.raises(ValueError, match="positive"):
        round6_merge.parse_arguments(["--source", "gs://b/x/y", "--target", "gs://b/x/z",
                                      "--poll-seconds", "0"])
