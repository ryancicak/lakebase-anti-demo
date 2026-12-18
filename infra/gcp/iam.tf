# IAM bindings: each one member on one role on one resource (google_*_iam_member, additive, never
# authoritative). Project roles apply beyond the run's labels: use a dedicated demo project.
# With var.manage_iam_bindings false, pending_iam_bindings lists the grants for an administrator.
#
# Principals:
# - the App: the Unity Catalog service credential's Databricks-generated account, the deployed App's
#   Google identity (the Azure root's second Access Connector, one for one). It restores and deletes
#   Rounds 2 and 3's copies, flips Round 5's pool, drives the runners through metadata and guest
#   attributes, submits Rounds 4 and 6's Spark batches, starts and pauses Round 6's stream, writes the
#   runner secrets, moves the lease labels, and reads the inventory.
# - Unity Catalog's storage credential account (Databricks-generated): the bucket, for the warehouse.
# - the runner account (identity.tf): the two Round 5 VMs.
# - the Spark account (identity.tf): the Round 4 and Round 6 batches.
#
# Project roles are the ones that create resources (restores, batches, streams), poll operations or
# read the whole inventory; everything else is bound on the one resource it concerns.

locals {
  app_member     = "serviceAccount:${var.service_credential_service_account}"
  storage_member = "serviceAccount:${var.storage_credential_service_account}"
  runner_member  = google_service_account.runner.member
  spark_member   = google_service_account.spark.member

  project_bindings = {
    # Rounds 2 and 3 restore and delete clusters; Round 5 flips the pool; the lease moves labels
    "app:alloydb.admin" = { member = local.app_member, role = "roles/alloydb.admin" }
    # runner metadata, guest attributes, labels and resets, and the zone operations behind them
    "app:compute.instanceAdmin.v1" = { member = local.app_member, role = "roles/compute.instanceAdmin.v1" }
    # Rounds 4 and 6 submit and cancel Spark batches
    "app:dataproc.editor" = { member = local.app_member, role = "roles/dataproc.editor" }
    # Round 6 starts and pauses the stream; the installer creates it
    "app:datastream.admin" = { member = local.app_member, role = "roles/datastream.admin" }
    # the inventory and ALL GONE, by label
    "app:cloudasset.viewer" = { member = local.app_member, role = "roles/cloudasset.viewer" }
    # every call names the project as its quota project
    "app:serviceusage.serviceUsageConsumer" = { member = local.app_member, role = "roles/serviceusage.serviceUsageConsumer" }
    # the lease moves the NAT and Private Services Access addresses' labels, which
    # compute.instanceAdmin.v1 cannot (it reads addresses but holds no setLabels on them)
    "app:addressLabels" = { member = local.app_member, role = google_project_iam_custom_role.address_labels.id }
    # a Serverless Spark batch runs as this account
    "spark:dataproc.worker" = { member = local.spark_member, role = "roles/dataproc.worker" }
  }

  # The App holds storage.admin on this one bucket, not objectAdmin: the lease moves the bucket's own
  # labels, which objectAdmin cannot touch. The two Databricks roles are the ones Unity Catalog
  # documents for a storage credential.
  bucket_bindings = {
    "storage-credential:storage.legacyBucketReader" = { member = local.storage_member, role = "roles/storage.legacyBucketReader" }
    "storage-credential:storage.objectAdmin"        = { member = local.storage_member, role = "roles/storage.objectAdmin" }
    "app:storage.admin"                             = { member = local.app_member, role = "roles/storage.admin" }
    "runner:storage.objectViewer"                   = { member = local.runner_member, role = "roles/storage.objectViewer" }
    "spark:storage.objectAdmin"                     = { member = local.spark_member, role = "roles/storage.objectAdmin" }
  }

  secret_ids = merge(
    { "alloydb-password" = google_secret_manager_secret.alloydb_password.secret_id },
    { for key in local.control_keys : "control-${key}" => google_secret_manager_secret.runner_control[key].secret_id },
  )

  # The App's secretLabels (the custom role below) on each of the three secrets lets the lease read
  # a secret fresh and replace its labels; neither secretAccessor nor secretVersionAdder carries
  # secretmanager.secrets.get or secretmanager.secrets.update.
  secret_bindings = merge(
    {
      "alloydb-password:app:secretAccessor"     = { secret = "alloydb-password", member = local.app_member, role = "roles/secretmanager.secretAccessor" }
      "alloydb-password:app:secretVersionAdder" = { secret = "alloydb-password", member = local.app_member, role = "roles/secretmanager.secretVersionAdder" }
      "alloydb-password:app:secretLabels"       = { secret = "alloydb-password", member = local.app_member, role = google_project_iam_custom_role.secret_labels.id }
      "alloydb-password:runner:secretAccessor"  = { secret = "alloydb-password", member = local.runner_member, role = "roles/secretmanager.secretAccessor" }
      "alloydb-password:spark:secretAccessor"   = { secret = "alloydb-password", member = local.spark_member, role = "roles/secretmanager.secretAccessor" }
    },
    { for key in local.control_keys : "control-${key}:app:secretAccessor" => { secret = "control-${key}", member = local.app_member, role = "roles/secretmanager.secretAccessor" } },
    { for key in local.control_keys : "control-${key}:app:secretVersionAdder" => { secret = "control-${key}", member = local.app_member, role = "roles/secretmanager.secretVersionAdder" } },
    { for key in local.control_keys : "control-${key}:app:secretLabels" => { secret = "control-${key}", member = local.app_member, role = google_project_iam_custom_role.secret_labels.id } },
    { for key in local.control_keys : "control-${key}:runner:secretAccessor" => { secret = "control-${key}", member = local.runner_member, role = "roles/secretmanager.secretAccessor" } },
  )

  # Both principals on both lanes' topics and subscriptions, so the shim may publish a control event
  # and read its answer on either lane, as the App and the installer may send on either Azure queue.
  # The App holds editor on its topics and subscriptions, not publisher and subscriber alone: it
  # also reads them for the installation's presence check (pubsub.topics.get) and moves their lease
  # labels (pubsub.topics.update, pubsub.subscriptions.update). The runners publish and pull only.
  topic_bindings = merge(
    { for key in local.control_keys : "${key}:app:editor" => { runner = key, member = local.app_member, role = "roles/pubsub.editor" } },
    { for key in local.control_keys : "${key}:runner:publisher" => { runner = key, member = local.runner_member, role = "roles/pubsub.publisher" } },
  )
  subscription_bindings = merge(
    { for key in local.control_keys : "${key}:app:editor" => { runner = key, member = local.app_member, role = "roles/pubsub.editor" } },
    { for key in local.control_keys : "${key}:runner:subscriber" => { runner = key, member = local.runner_member, role = "roles/pubsub.subscriber" } },
  )

  # actAs: Dataproc runs a batch as the Spark account only for a caller allowed to act as it, and
  # Compute refuses a metadata write on a VM that runs as an account the caller cannot act as.
  service_account_bindings = {
    "spark:app:iam.serviceAccountUser"  = { account = "spark", member = local.app_member, role = "roles/iam.serviceAccountUser" }
    "runner:app:iam.serviceAccountUser" = { account = "runner", member = local.app_member, role = "roles/iam.serviceAccountUser" }
  }

  # Every binding above, flat, for the pending_iam_bindings output.
  pending_iam_bindings = concat(
    [for key, binding in local.project_bindings : { scope = "project", resource = var.project, role = binding.role, member = binding.member }],
    [for key, binding in local.bucket_bindings : { scope = "bucket", resource = google_storage_bucket.installation.name, role = binding.role, member = binding.member }],
    [for key, binding in local.secret_bindings : { scope = "secret", resource = local.secret_ids[binding.secret], role = binding.role, member = binding.member }],
    [for key, binding in local.topic_bindings : { scope = "pubsub-topic", resource = google_pubsub_topic.round5_control[binding.runner].name, role = binding.role, member = binding.member }],
    [for key, binding in local.subscription_bindings : { scope = "pubsub-subscription", resource = google_pubsub_subscription.round5_control[binding.runner].name, role = binding.role, member = binding.member }],
    [for key, binding in local.service_account_bindings : { scope = "service-account", resource = binding.account == "spark" ? google_service_account.spark.email : google_service_account.runner.email, role = binding.role, member = binding.member }],
  )
}

# The narrowest role that lets the App move an address's labels: the predefined roles that carry
# setLabels on addresses (compute.publicIpAdmin, compute.networkAdmin) can also create and delete
# them. Role ids allow letters, digits, dots and underscores, so the installation name's hyphens
# become underscores.
resource "google_project_iam_custom_role" "address_labels" {
  role_id     = replace("${local.installation_name}_address_labels", "-", "_")
  title       = "${local.installation_name} address labels"
  description = "Lakebase anti-demo ${var.run_id}: move the lease labels on the installation's addresses."
  permissions = [
    "compute.addresses.get",
    "compute.addresses.list",
    "compute.addresses.setLabels",
    "compute.globalAddresses.get",
    "compute.globalAddresses.list",
    "compute.globalAddresses.setLabels",
  ]
}

# The narrowest role that lets the App move a secret's labels: the predefined role that carries
# secretmanager.secrets.update, roles/secretmanager.admin, can also delete the secret and set its IAM
# policy. Bound on the three secrets alone (secret_bindings), never on the project.
resource "google_project_iam_custom_role" "secret_labels" {
  role_id     = replace("${local.installation_name}_secret_labels", "-", "_")
  title       = "${local.installation_name} secret labels"
  description = "Lakebase anti-demo ${var.run_id}: move the lease labels on the installation's secrets."
  permissions = [
    "secretmanager.secrets.get",
    "secretmanager.secrets.update",
  ]
}

resource "google_project_iam_member" "installation" {
  for_each = var.manage_iam_bindings ? local.project_bindings : {}

  project = var.project
  role    = each.value.role
  member  = each.value.member
}

resource "google_storage_bucket_iam_member" "installation" {
  for_each = var.manage_iam_bindings ? local.bucket_bindings : {}

  bucket = google_storage_bucket.installation.name
  role   = each.value.role
  member = each.value.member

  # Phase 0 (FINDINGS 11): a bucket grant seconds after an account's creation failed with "does not
  # exist" and worked ten seconds later. The provider retries that answer; the dependency makes the
  # accounts exist first.
  depends_on = [google_service_account.runner, google_service_account.spark]
}

resource "google_secret_manager_secret_iam_member" "installation" {
  for_each = var.manage_iam_bindings ? local.secret_bindings : {}

  project   = var.project
  secret_id = local.secret_ids[each.value.secret]
  role      = each.value.role
  member    = each.value.member
}

resource "google_pubsub_topic_iam_member" "installation" {
  for_each = var.manage_iam_bindings ? local.topic_bindings : {}

  project = var.project
  topic   = google_pubsub_topic.round5_control[each.value.runner].name
  role    = each.value.role
  member  = each.value.member
}

resource "google_pubsub_subscription_iam_member" "installation" {
  for_each = var.manage_iam_bindings ? local.subscription_bindings : {}

  project      = var.project
  subscription = google_pubsub_subscription.round5_control[each.value.runner].name
  role         = each.value.role
  member       = each.value.member
}

resource "google_service_account_iam_member" "installation" {
  for_each = var.manage_iam_bindings ? local.service_account_bindings : {}

  service_account_id = each.value.account == "spark" ? google_service_account.spark.name : google_service_account.runner.name
  role               = each.value.role
  member             = each.value.member
}
