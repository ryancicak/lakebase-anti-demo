# Cloud Storage: one regional bucket with uniform access, public access prevented, no soft delete (so
# the cleanup's ALL GONE isn't held by soft-deleted objects) and force_destroy, so the cleanup's
# Terraform destroy removes whatever the lanes left. The prefixes are a convention the installer
# seals in the manifest, not objects Terraform creates: Cloud Storage has no folders.

locals {
  bucket_prefixes = {
    r4_source      = "r4/source"      # Round 4's Delta source table, written by Databricks
    r6_history     = "r6/history"     # Round 6's AlloyDB-lane history table (Delta, external)
    change_feed    = "r6/change-feed" # the Lakebase change feed's destination (Round 6)
    datastream     = "r6/datastream"  # Datastream's Avro files from the r6 instance (Round 6)
    runner_archive = "r5/runner"      # the sealed harness archive the runners pull (Round 5)
    spark_jobs     = "spark/jobs"     # the Spark batches' job files (Rounds 4 and 6)
    spark_jars     = "spark/jars"     # the PostgreSQL JDBC driver, staged at install; each batch fetches Delta from Maven
    uc_managed     = "uc/managed"     # the installation's Unity Catalog managed location
  }
}

resource "google_storage_bucket" "installation" {
  name                        = local.installation_name
  location                    = upper(var.region)
  storage_class               = "STANDARD"
  uniform_bucket_level_access = true
  public_access_prevention    = "enforced"
  force_destroy               = true

  soft_delete_policy {
    retention_duration_seconds = 0
  }

  versioning {
    enabled = false
  }

  labels = merge(local.required_labels_with_lease, {
    "anti-demo-purpose" = "installation-storage"
  })

  lifecycle {
    # The app moves the lease labels while in use; a moved lease is not drift.
    ignore_changes = [labels]
  }
}
