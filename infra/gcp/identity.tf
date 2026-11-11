# The installation's own service accounts. The App's identity and Unity Catalog's storage identity are
# Databricks-generated accounts, created before the apply and named in variables: Terraform binds
# their roles (iam.tf) but never creates them. No key exists for any account here; the runners and
# the Spark batches are their attached accounts, and the App mints its tokens through the service
# credential.

resource "google_service_account" "runner" {
  account_id   = local.runner_service_account_id
  display_name = "Lakebase anti-demo ${var.run_id} Round 5 runner"
  description  = "Attached to the Round 5 runner VMs: pulls the harness archive and its secrets, pulls and answers control messages."
}

resource "google_service_account" "spark" {
  account_id   = local.spark_service_account_id
  display_name = "Lakebase anti-demo ${var.run_id} Spark batch"
  description  = "Runs the Round 4 and Round 6 Serverless Spark batches: reads and writes the bucket, reads the AlloyDB password."
}
