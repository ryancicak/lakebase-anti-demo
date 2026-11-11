"""The GCP edition's Serverless for Apache Spark jobs, shipped to the installation's bucket.

Two PySpark scripts, one per lane (GCP design sections 6.4 and 6.6), kept beside the server so the
installer can hash and upload them and the tests can parse them without Spark:

* ``round4_upsert.py``: Round 4's AlloyDB lane. Reads one version of Round 4's Delta source from
  the bucket and upserts it into the r4 cluster's ledger over JDBC, guarded as the Glue and Data
  Factory movers guard theirs.
* ``round6_merge.py``: Round 6's AlloyDB lane's second half. Waits for the Avro change files
  Datastream writes after the bell and appends them to the lane's Delta history table.

Each imports without Spark (its SQL and path rules are plain Python, exercised by the tests);
everything that needs Spark is inside ``main()``.
"""

from __future__ import annotations

from pathlib import Path

JOBS_ROOT = Path(__file__).resolve().parent
ROUND4_JOB = JOBS_ROOT / "round4_upsert.py"
ROUND6_JOB = JOBS_ROOT / "round6_merge.py"

__all__ = ["JOBS_ROOT", "ROUND4_JOB", "ROUND6_JOB"]
