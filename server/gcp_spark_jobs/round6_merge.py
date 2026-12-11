"""Round 6's AlloyDB lane, second half, run by Serverless for Apache Spark: Datastream's change
files into the lane's Delta history table in the lakehouse.

Google moves the data. Datastream captures each change to Round 6's source table from the r6
cluster over logical replication and writes it as an Avro file under the stream's prefix in the
installation's bucket, with its ``source_metadata`` (table, change type, LSN) and ``payload`` (the
row) beside the commit and read timestamps (FINDINGS 21, 24). The App submits this script as one
batch at the bell (GCP design 6.6), beside the call that resumes the paused stream.

**It waits for the bout's files, then keeps merging.** The stream resumes in about a minute and
its first file lands about twenty seconds after the commit (FINDINGS 23), inside this batch's own
cold start; so the batch lists the prefix for files created at or after the bell (``--since``),
waits for the first, appends every new file to the history, and goes on appending new files until
``--run-seconds`` has passed, as the AWS lane's streaming Glue job runs until the App stops it. The
verifier reads the history through the SQL warehouse every second and stops the clock on the exact
order; a batch that finds no file within ``--first-file-wait-seconds`` fails by name.

**The history is append-only, one row per change,** the shape Lakebase's own change feed history
holds too: the source's columns plus the change type, the LSN and both timestamps.

The path rules import without Spark; everything that needs Spark is inside ``main()``.
"""

from __future__ import annotations

import argparse
import json
import sys
import time
from collections.abc import Iterable, Sequence
from datetime import UTC, datetime

#: Every argument a batch is given, in `server/gcp_spark.py`'s order.
ARGUMENTS = ("source", "target", "since", "run_seconds", "first_file_wait_seconds", "poll_seconds")
#: Everything: the installer's proof merges whatever the stream has written so far.
EPOCH = "1970-01-01T00:00:00Z"
#: A file's modification time may trail the bell by the clock skew between Google's writers and
#: the App; files this much older than ``--since`` are still the bout's.
SINCE_MARGIN_SECONDS = 5.0


def gs_location(value: str) -> str:
    """A ``gs://bucket/prefix`` location, refusing anything a batch could write outside a bucket."""

    if not value.startswith("gs://") or len(value.removeprefix("gs://").split("/", 1)) < 2:
        raise ValueError(f"not a gs://bucket/prefix location: {value!r}")
    return value.rstrip("/")


def since_millis(value: str) -> int:
    """``--since`` as milliseconds since the epoch, with the skew margin taken off."""

    moment = datetime.fromisoformat(value.replace("Z", "+00:00"))
    if moment.tzinfo is None:
        moment = moment.replace(tzinfo=UTC)
    return max(0, int(moment.timestamp() * 1000) - int(SINCE_MARGIN_SECONDS * 1000))


def new_avro_files(
    listing: Iterable[tuple[str, int]], since_ms: int, merged: Iterable[str]
) -> list[str]:
    """The Avro files modified at or after `since_ms` that have not been merged yet, in order."""

    seen = set(merged)
    return sorted(path for path, modified_ms in listing
                  if path.endswith(".avro") and modified_ms >= since_ms and path not in seen)


def parse_arguments(argv: Sequence[str]) -> argparse.Namespace:
    parser = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    parser.add_argument("--source", required=True, help="gs:// prefix Datastream writes under")
    parser.add_argument("--target", required=True, help="gs:// location of the Delta history")
    parser.add_argument("--since", default=EPOCH, help="merge files created at or after this")
    parser.add_argument("--run-seconds", type=float, default=600.0,
                        help="keep merging new files for this long after the first")
    parser.add_argument("--first-file-wait-seconds", type=float, default=600.0)
    parser.add_argument("--poll-seconds", type=float, default=2.0)
    args = parser.parse_args(list(argv))
    args.source = gs_location(args.source)
    args.target = gs_location(args.target)
    since_millis(args.since)
    if args.run_seconds < 0 or args.first_file_wait_seconds <= 0 or args.poll_seconds <= 0:
        raise ValueError("the waits must be positive")
    return args


def _listing(spark: object, root: str) -> list[tuple[str, int]]:
    """Every file under `root`, with its modification time in milliseconds, through Hadoop's
    file system (the GCS connector), which every Serverless Spark runtime carries."""

    jvm = spark._jvm  # type: ignore[attr-defined]
    path = jvm.org.apache.hadoop.fs.Path(root)
    configuration = spark._jsc.hadoopConfiguration()  # type: ignore[attr-defined]
    system = path.getFileSystem(configuration)
    if not system.exists(path):
        return []
    files = system.listFiles(path, True)
    found: list[tuple[str, int]] = []
    while files.hasNext():
        status = files.next()
        found.append((status.getPath().toString(), int(status.getModificationTime())))
    return found


def main(argv: Sequence[str]) -> None:
    from pyspark.sql import SparkSession
    from pyspark.sql import functions as F

    started = time.time()
    args = parse_arguments(argv)
    since_ms = since_millis(args.since)
    spark = SparkSession.builder.appName("lakebase-anti-demo-round6").getOrCreate()
    took_session = time.time()

    merged: list[str] = []
    first_file_at: float | None = None
    rows_written = 0
    while True:
        files = new_avro_files(_listing(spark, args.source), since_ms, merged)
        now = time.time()
        if files:
            first_file_at = first_file_at or now
            changes = spark.read.format("avro").load(files)
            history = changes.select(
                F.col("source_metadata.table").alias("source_table"),
                F.col("source_metadata.change_type").alias("change_type"),
                F.col("source_metadata.lsn").alias("lsn"),
                F.col("source_timestamp").alias("committed_at"),
                F.col("read_timestamp").alias("read_at"),
                F.col("payload.*"),
            ).withColumn("applied_at", F.current_timestamp())  # when this batch's write landed
            rows = history.count()
            (history.write.format("delta").mode("append").option("mergeSchema", "true")
             .save(args.target))
            rows_written += rows
            merged.extend(files)
            print(f"ROUND6_MERGED {len(files)} files, {rows} change rows, "
                  f"{time.time() - started:.1f}s after submit", flush=True)
        elif first_file_at is None and now - took_session >= args.first_file_wait_seconds:
            raise SystemExit(f"no change file landed under {args.source} within "
                             f"{args.first_file_wait_seconds:.0f}s of the batch's start")
        if first_file_at is not None and now - first_file_at >= args.run_seconds:
            break
        time.sleep(args.poll_seconds)

    print("ROUND6_RESULT " + json.dumps({
        "files_merged": len(merged),
        "rows_written": rows_written,
        "seconds": {
            "spark_session": round(took_session - started, 2),
            "first_file": round(first_file_at - took_session, 2) if first_file_at else None,
            "total_in_driver": round(time.time() - started, 2),
        },
    }), flush=True)


if __name__ == "__main__":
    main(sys.argv[1:])
