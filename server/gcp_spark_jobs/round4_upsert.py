"""Round 4's AlloyDB lane, run by Serverless for Apache Spark: the lakehouse table into AlloyDB.

Google moves the data. The App submits this script as one batch at the bell (GCP design 6.4). The
batch reads one version of Round 4's Delta source straight from the installation's bucket, with the
open-source Delta reader it carries (runtime 2.2 has none on a batch's classpath, FINDINGS 14), and
writes the rows into the r4 cluster over JDBC: a staging table first, then one guarded
``INSERT ... ON CONFLICT`` into the ledger, the same guard the Glue job and the Data Factory flow
apply (a change applies when it comes from a different Delta table or a higher commit version).

**One version, named by the bell.** A batch reads a snapshot (``versionAsOf``), the version just
after the one Prepare verified, as the Data Factory flow does; nothing is looked up first, so the
lane's clock holds Google's work alone.

**Nothing secret rides in the batch.** The batch's service account reads the cluster's password
from Secret Manager through the metadata server (FINDINGS 18); the batch definition, which the
console shows, carries only the secret's name.

**The route is the public address through Cloud NAT** (FINDINGS 15, 17, 18): Serverless Spark
cannot reach the Private Services Access range, so the installation's NAT address is authorized
on the instance, and the JDBC URL asks for ``sslmode=require`` (design decision 3).

The SQL and the identifier rules are plain Python and import without Spark; everything that needs
Spark is inside ``main()``.
"""

from __future__ import annotations

import argparse
import base64
import json
import re
import sys
import time
import urllib.request
from collections.abc import Sequence

#: Every argument a batch is given, in `server/gcp_spark.py`'s order.
ARGUMENTS = (
    "source",
    "version",
    "table_id",
    "host",
    "port",
    "database",
    "user",
    "password_secret",
    "schema",
    "table",
    "staging",
)

#: The source's columns, in the order the ledger takes them.
SOURCE_COLUMNS = ("entity_id", "score", "model_version", "proof_nonce", "updated_at")
_IDENTIFIER = re.compile(r"[A-Za-z_][A-Za-z0-9_]{0,62}")
_TABLE_ID = re.compile(r"[A-Za-z0-9-]{1,64}")
_SECRET = re.compile(r"projects/[a-z0-9-]+/secrets/[A-Za-z0-9_-]+/versions/(latest|[0-9]+)")


def quoted(identifier: str) -> str:
    """A PostgreSQL identifier, double-quoted, refusing anything but a plain name."""

    if not _IDENTIFIER.fullmatch(identifier):
        raise ValueError(f"not a plain identifier: {identifier!r}")
    return f'"{identifier}"'


def upsert_from_staging(schema: str, table: str, staging: str) -> str:
    """The guarded upsert: every staged row into the ledger, applied only when it comes from a
    different Delta table or carries a higher commit version than the ledger's row (the Glue
    job's `ledger_statements`, with the staging table in place of its parameters)."""

    target = f"{quoted(schema)}.{quoted(table)}"
    source = f"{quoted(schema)}.{quoted(staging)}"
    guard = (
        f"WHERE {target}.delta_table_id IS DISTINCT FROM EXCLUDED.delta_table_id "
        f"OR {target}.delta_commit_version < EXCLUDED.delta_commit_version"
    )
    return (
        f"INSERT INTO {target} (entity_id, score, model_version, proof_nonce, delta_table_id, "
        "delta_commit_version, deleted, applied_at) "
        "SELECT entity_id, score, model_version, proof_nonce, delta_table_id, "
        f"delta_commit_version, false, clock_timestamp() FROM {source} "
        "ON CONFLICT (entity_id) DO UPDATE SET score = EXCLUDED.score, "
        "model_version = EXCLUDED.model_version, proof_nonce = EXCLUDED.proof_nonce, "
        "delta_table_id = EXCLUDED.delta_table_id, "
        "delta_commit_version = EXCLUDED.delta_commit_version, deleted = false, "
        f"applied_at = EXCLUDED.applied_at {guard}"
    )


def jdbc_url(host: str, port: int, database: str) -> str:
    """The JDBC URL: TLS required, nothing verified (AlloyDB's direct mode, design decision 3)."""

    if not re.fullmatch(r"[A-Za-z0-9.-]+", host) or not _IDENTIFIER.fullmatch(database):
        raise ValueError("the host or database is not a plain name")
    return f"jdbc:postgresql://{host}:{int(port)}/{database}?sslmode=require"


def parse_arguments(argv: Sequence[str]) -> argparse.Namespace:
    parser = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    parser.add_argument("--source", required=True, help="gs:// location of the Delta source")
    parser.add_argument("--version", required=True, type=int, help="the Delta version to read")
    parser.add_argument("--table-id", required=True, help="the source's Delta table ID")
    parser.add_argument("--host", required=True, help="the r4 instance's public address")
    parser.add_argument("--port", type=int, default=5432)
    parser.add_argument("--database", required=True)
    parser.add_argument("--user", required=True)
    parser.add_argument("--password-secret", required=True,
                        help="projects/<project>/secrets/<id>/versions/latest")
    parser.add_argument("--schema", default="round4")
    parser.add_argument("--table", default="model_score_ledger")
    parser.add_argument("--staging", default="model_score_staging")
    args = parser.parse_args(list(argv))
    if not args.source.startswith("gs://"):
        raise ValueError("--source must be a gs:// location")
    if args.version < 0:
        raise ValueError("--version must be a Delta version, 0 or more")
    if not _TABLE_ID.fullmatch(args.table_id):
        raise ValueError("--table-id is not a Delta table ID")
    if not _SECRET.fullmatch(args.password_secret):
        raise ValueError("--password-secret is not a Secret Manager version name")
    for name in ("schema", "table", "staging", "user", "database"):
        quoted(getattr(args, name))
    return args


def metadata_token() -> str:
    request = urllib.request.Request(
        "http://metadata.google.internal/computeMetadata/v1/instance/service-accounts/default/"
        "token", headers={"Metadata-Flavor": "Google"})
    with urllib.request.urlopen(request, timeout=10) as answer:
        return str(json.load(answer)["access_token"])


def secret(resource: str) -> str:
    request = urllib.request.Request(
        f"https://secretmanager.googleapis.com/v1/{resource}:access",
        headers={"Authorization": "Bearer " + metadata_token()})
    with urllib.request.urlopen(request, timeout=20) as answer:
        payload = json.load(answer)["payload"]["data"]
    return base64.b64decode(payload).decode().strip()


def main(argv: Sequence[str]) -> None:
    from pyspark.sql import SparkSession
    from pyspark.sql import functions as F

    started = time.time()
    args = parse_arguments(argv)
    password = secret(args.password_secret)
    took_secret = time.time()
    spark = SparkSession.builder.appName("lakebase-anti-demo-round4").getOrCreate()
    took_session = time.time()

    frame = (spark.read.format("delta").option("versionAsOf", args.version).load(args.source)
             .select(*SOURCE_COLUMNS)
             .withColumn("delta_table_id", F.lit(args.table_id))
             .withColumn("delta_commit_version", F.lit(int(args.version)).cast("long")))
    rows_read = frame.count()
    took_read = time.time()

    url = jdbc_url(args.host, args.port, args.database)
    properties = {"user": args.user, "password": password, "driver": "org.postgresql.Driver"}
    staging = f"{args.schema}.{args.staging}"
    frame.write.mode("overwrite").jdbc(url, staging, properties=properties)
    took_stage = time.time()

    connection = spark._jvm.java.sql.DriverManager.getConnection(url, args.user, password)
    try:
        statement = connection.createStatement()
        try:
            applied = statement.executeUpdate(
                upsert_from_staging(args.schema, args.table, args.staging))
        finally:
            statement.close()
    finally:
        connection.close()
    finished = time.time()

    print("ROUND4_RESULT " + json.dumps({
        "version": args.version,
        "table_id": args.table_id,
        "rows_read": rows_read,
        "rows_applied": applied,
        "seconds": {
            "secret": round(took_secret - started, 2),
            "spark_session": round(took_session - took_secret, 2),
            "delta_read": round(took_read - took_session, 2),
            "jdbc_stage": round(took_stage - took_read, 2),
            "upsert": round(finished - took_stage, 2),
            "total_in_driver": round(finished - started, 2),
        },
    }), flush=True)


if __name__ == "__main__":
    main(sys.argv[1:])
