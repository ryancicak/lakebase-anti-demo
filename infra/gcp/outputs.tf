# Outputs the installer consumes by name. Each is a contract: the installer seals values into the
# manifest from these, never from names it could guess.

output "project" {
  description = "The project every resource lives in."
  value       = var.project
}

output "region" {
  description = "The region every resource lives in."
  value       = var.region
}

output "zone" {
  description = "The zone of the Round 5 runners. AlloyDB places each primary in a zone of the region itself, which can be another one."
  value       = var.zone
}

# Network
output "network" {
  description = "The VPC: name, id (projects/<project>/global/networks/<name>) and self_link. Spark batches are submitted into its subnet; restored clusters join it."
  value = {
    name      = google_compute_network.installation.name
    id        = google_compute_network.installation.id
    self_link = google_compute_network.installation.self_link
  }
}

output "subnet" {
  description = "The one subnet (Private Google Access on): name, id, self_link, region, cidr and gateway. The runners' and the Spark batches' addresses."
  value = {
    name      = google_compute_subnetwork.installation.name
    id        = google_compute_subnetwork.installation.id
    self_link = google_compute_subnetwork.installation.self_link
    region    = google_compute_subnetwork.installation.region
    cidr      = google_compute_subnetwork.installation.ip_cidr_range
    gateway   = google_compute_subnetwork.installation.gateway_address
  }
}

output "psa_range" {
  description = "Private Services Access: the reserved range's name (the allocated_ip_range a restored cluster names), its address, prefix length and CIDR."
  value = {
    name          = google_compute_global_address.psa.name
    address       = google_compute_global_address.psa.address
    prefix_length = google_compute_global_address.psa.prefix_length
    cidr          = "${google_compute_global_address.psa.address}/${google_compute_global_address.psa.prefix_length}"
  }
}

output "nat_address" {
  description = "The first of Cloud NAT's addresses (the runners' and the Spark batches' egress), the one the installer seals, already authorized on every AlloyDB instance; nat_addresses lists them all."
  value       = google_compute_address.nat.address
}

output "nat_addresses" {
  description = "Every Cloud NAT address in order, nat_address first (var.nat_address_count of them): the runners' and the Spark batches' egress, each already authorized on every AlloyDB instance; a restored cluster's instance must authorize them too."
  value       = local.nat_addresses[*].address
}

output "nat" {
  description = "Cloud NAT: router name, NAT name, the first static address's name and value (address_name, address), and every static address's names and values in order (address_names, addresses)."
  value = {
    router        = google_compute_router.installation.name
    name          = google_compute_router_nat.installation.name
    address_name  = google_compute_address.nat.name
    address       = google_compute_address.nat.address
    address_names = local.nat_addresses[*].name
    addresses     = local.nat_addresses[*].address
  }
}

# AlloyDB
output "alloydb_clusters" {
  description = "AlloyDB by round: cluster_id and cluster (the full name, projects/<project>/locations/<region>/clusters/<id>), instance_id and instance (full name), private_ip, public_ip, port (direct), pooler_port (the managed pool, private address only, Round 5), admin_login, database_version, cpu_count, zone (the zone given, the runners', not the one AlloyDB placed the primary in), the database_flags set and the authorized_networks list, in order."
  value = {
    for round in local.v7_round_keys : round => {
      cluster_id          = google_alloydb_cluster.by_round[round].cluster_id
      cluster             = google_alloydb_cluster.by_round[round].name
      instance_id         = google_alloydb_instance.primary[round].instance_id
      instance            = google_alloydb_instance.primary[round].name
      private_ip          = google_alloydb_instance.primary[round].ip_address
      public_ip           = google_alloydb_instance.primary[round].public_ip_address
      port                = 5432
      pooler_port         = 6432
      admin_login         = "postgres"
      database_version    = google_alloydb_cluster.by_round[round].database_version
      cpu_count           = var.alloydb_cpu_count
      zone                = var.zone
      database_flags      = local.alloydb_database_flags[round]
      authorized_networks = local.alloydb_authorized_networks[round]
    }
  }
}

output "alloydb_rounds" {
  description = "The rounds that have an AlloyDB cluster."
  value       = local.v7_round_keys
}

# Storage
output "bucket" {
  description = "The installation's bucket: name, url (gs://<name>), location, and the prefixes convention (see bucket_prefixes)."
  value = {
    name     = google_storage_bucket.installation.name
    url      = google_storage_bucket.installation.url
    location = google_storage_bucket.installation.location
    prefixes = local.bucket_prefixes
  }
}

output "bucket_prefixes" {
  description = "The documented prefixes inside the bucket, by purpose: r4_source, r6_history, change_feed, datastream, runner_archive, spark_jobs, spark_jars, uc_managed. A convention the installer seals; Terraform creates no objects."
  value       = local.bucket_prefixes
}

# Identities
output "service_accounts" {
  description = "Every account the installation uses: runner and spark (created here: email, name, unique_id, member), app (the service credential's) and storage_credential (as given: email, member)."
  value = {
    runner = {
      email     = google_service_account.runner.email
      name      = google_service_account.runner.name
      unique_id = google_service_account.runner.unique_id
      member    = google_service_account.runner.member
    }
    spark = {
      email     = google_service_account.spark.email
      name      = google_service_account.spark.name
      unique_id = google_service_account.spark.unique_id
      member    = google_service_account.spark.member
    }
    app = {
      email  = var.service_credential_service_account
      member = local.app_member
    }
    storage_credential = {
      email  = var.storage_credential_service_account
      member = local.storage_member
    }
  }
}

# Secrets
output "secrets" {
  description = "Secret Manager: alloydb_password (secret_id, name as projects/<project>/secrets/<id>, and the current version number) and runner_control by runner (secret_id, name; empty until the installer adds the DSN version)."
  value = {
    alloydb_password = {
      secret_id = google_secret_manager_secret.alloydb_password.secret_id
      name      = google_secret_manager_secret.alloydb_password.name
      version   = google_secret_manager_secret_version.alloydb_password.version
    }
    runner_control = {
      for key in local.control_keys : key => {
        secret_id = google_secret_manager_secret.runner_control[key].secret_id
        name      = google_secret_manager_secret.runner_control[key].name
      }
    }
  }
}

# Round 5 control
output "round5_control" {
  description = "Pub/Sub by runner: topic (short name), topic_id (projects/<project>/topics/<name>), subscription (short name), subscription_id."
  value = {
    for key in local.control_keys : key => {
      topic           = google_pubsub_topic.round5_control[key].name
      topic_id        = google_pubsub_topic.round5_control[key].id
      subscription    = google_pubsub_subscription.round5_control[key].name
      subscription_id = google_pubsub_subscription.round5_control[key].id
    }
  }
}

# Round 5 runners
output "round5_runners" {
  description = "Round 5 runner VMs by runner (empty while round5_runner_count is 0): name, id, instance_id (numeric), zone, machine_type, private_ip, self_link and the attached service account's email."
  value = {
    for key in local.runner_keys : key => {
      name            = google_compute_instance.runner[key].name
      id              = google_compute_instance.runner[key].id
      instance_id     = google_compute_instance.runner[key].instance_id
      zone            = google_compute_instance.runner[key].zone
      machine_type    = google_compute_instance.runner[key].machine_type
      private_ip      = google_compute_instance.runner[key].network_interface[0].network_ip
      self_link       = google_compute_instance.runner[key].self_link
      service_account = google_service_account.runner.email
    }
  }
}

output "round5_runner_egress_ip" {
  description = "Cloud NAT's first address (nat_address), the Azure root's output of the same name, which Round 5's seal digests; the runners leave by any of round5_runner_egress_ips. Here it stands with or without runners."
  value       = google_compute_address.nat.address
}

output "round5_runner_egress_ips" {
  description = "Every address the runners leave by (Cloud NAT's, in order, round5_runner_egress_ip first). Here they stand with or without runners."
  value       = local.nat_addresses[*].address
}

# Labels and the lease
output "labels" {
  description = "What every labeled resource carries: required (the full set with the lease), owner_label (the encoded owner), expires_at (epoch seconds), lease_date (YYYY-MM-DD) and lease_date_label (the key carrying it, or null)."
  value = {
    required         = local.required_labels_with_lease
    owner_label      = local.owner_label
    expires_at       = var.expires_at
    lease_date       = local.lease_date
    lease_date_label = var.lease_date_label
  }
}

output "owner_label" {
  description = "The owner as written in the owner label (an email encoded for a label value), the value inventory and ALL GONE match on."
  value       = local.owner_label
}

# Pending IAM bindings (when manage_iam_bindings = false)
output "pending_iam_bindings" {
  description = "IAM bindings an administrator must make by hand when manage_iam_bindings is false: scope (project, bucket, secret, pubsub-topic, pubsub-subscription, service-account), resource, role, member. Empty when Terraform makes them."
  value       = var.manage_iam_bindings ? [] : local.pending_iam_bindings
}

# Summary
output "installation_summary" {
  description = "Quick reference: project, region, zone, network, bucket, database rounds, runner count, provider."
  value = {
    project         = var.project
    region          = var.region
    zone            = var.zone
    network         = google_compute_network.installation.name
    bucket          = google_storage_bucket.installation.name
    database_rounds = local.v7_round_keys
    runner_count    = length(local.runner_keys)
    managed_by      = "terraform"
  }
}
