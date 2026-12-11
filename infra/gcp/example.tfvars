# Placeholders only: no real project, address, account or run. The installer writes the real file into
# the generation directory from .env.bootstrap and preflight's findings; this one shows the shape and
# exercises every validation offline (README.md, Testing).
#
# alloydb_password is not here on purpose. It is ephemeral and never sits in a file: pass it as
# TF_VAR_alloydb_password or -var, as the installer does.

project = "example-anti-demo-project"
region  = "us-west1"
zone    = "us-west1-b"

run_id     = "gcp-20260101-0000-ex01"
owner      = "operator@example.com"
expires_at = "1767484800" # 2026-01-04T00:00:00Z, as seconds since the epoch

policy_labels    = {}
lease_date_label = null

# Documentation ranges (RFC 5737), never a real operator or feed
operator_cidr           = "203.0.113.10/32"
databricks_egress_cidrs = ["198.51.100.0/24", "192.0.2.0/28", "203.0.113.200/32"]
datastream_cidrs        = []

rounds                          = ["r2", "r3"]
alloydb_cpu_count               = 2
alloydb_database_version        = "POSTGRES_17"
automated_backup_start_hour_utc = 23
alloydb_password_version        = 1

round5_runner_count   = 0
runner_machine_type   = "c3-highcpu-8"
runner_startup_script = null

storage_credential_service_account = "db-uc-credential-example1@uc-example.iam.gserviceaccount.com"
service_credential_service_account = "db-uc-credential-example2@uc-example.iam.gserviceaccount.com"

manage_iam_bindings = true
