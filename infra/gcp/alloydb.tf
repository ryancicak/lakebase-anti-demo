# AlloyDB for PostgreSQL: one cluster per round in var.rounds, each with one ZONAL primary (basic, one
# node) of var.alloydb_cpu_count vCPUs, a public address with the sealed authorized networks, TLS
# required, and the password complexity flag every public-IP instance must carry (Phase 0,
# FINDINGS 9). Continuous backup is on with a 14-day window, and automated backups are on with a daily
# start hour, because continuous backup's first restorable point exists only after an automated backup
# has run (FINDINGS 20).
#
# Round 6's instance alone carries alloydb.logical_decoding=on (Datastream's prerequisite; changing it
# later restarts the instance). Round 5's pool is the App's, not this root's: off from creation,
# turned on with its limit raised in the bout's one timed update, and turned off again by cleanup.
# Where the Azure root states pgbouncer.enabled = false, this one states no pool and ignores it.
#
# The postgres password reaches Google through a write-only argument (Terraform 1.11 or later), sent
# at create and never recorded in plan or state; the same value lands in Secret Manager (secrets.tf).

locals {
  # Known-at-plan entries first and distinct; every NAT address (network.tf, the first one first),
  # each known only once it is created, last. distinct() over an unknown value would make the whole
  # list unknown, which a dynamic block refuses.
  alloydb_authorized_networks = {
    for round in local.v7_round_keys : round => concat(
      distinct(concat(var.databricks_egress_cidrs, [var.operator_cidr], round == "r6" ? var.datastream_cidrs : [])),
      [for address in local.nat_addresses : "${address.address}/32"],
    )
  }

  alloydb_database_flags = {
    for round in local.v7_round_keys : round => merge(
      { "password.enforce_complexity" = "on" },
      round == "r6" ? { "alloydb.logical_decoding" = "on" } : {},
    )
  }
}

resource "google_alloydb_cluster" "by_round" {
  for_each = local.v7_round_keys

  cluster_id          = local.v7_round_resource_names[each.key]
  location            = var.region
  database_version    = var.alloydb_database_version
  cluster_type        = "PRIMARY"
  subscription_type   = "STANDARD"
  deletion_protection = false

  network_config {
    network            = google_compute_network.installation.id
    allocated_ip_range = google_compute_global_address.psa.name
  }

  # Write-only: sent at create, never stored. Bump alloydb_password_version to rotate; the provider
  # then updates the cluster's initial user and secrets.tf writes a new secret version.
  initial_user {
    user                = "postgres"
    password_wo         = var.alloydb_password
    password_wo_version = tostring(var.alloydb_password_version)
  }

  continuous_backup_config {
    enabled              = true
    recovery_window_days = 14
  }

  automated_backup_policy {
    enabled  = true
    location = var.region

    weekly_schedule {
      days_of_week = ["MONDAY", "TUESDAY", "WEDNESDAY", "THURSDAY", "FRIDAY", "SATURDAY", "SUNDAY"]

      # AlloyDB accepts an exact hour only: minutes must be 0.
      start_times {
        hours   = var.automated_backup_start_hour_utc
        minutes = 0
        seconds = 0
        nanos   = 0
      }
    }

    time_based_retention {
      retention_period = "1209600s" # 14 days, the continuous backup window
    }

    # On the backups themselves, so the inventory finds them too.
    labels = local.required_labels
  }

  labels = merge(local.required_labels_with_lease, {
    "anti-demo-round" = each.key
  })

  lifecycle {
    # The app moves the lease labels while in use; a moved lease is not drift.
    ignore_changes = [labels]
  }

  depends_on = [google_service_networking_connection.psa]
}

resource "google_alloydb_instance" "primary" {
  for_each = local.v7_round_keys

  cluster           = google_alloydb_cluster.by_round[each.key].name
  instance_id       = "${local.v7_round_resource_names[each.key]}-primary"
  instance_type     = "PRIMARY"
  availability_type = "ZONAL" # basic: one node, the card's shape; REGIONAL would bill a standby too
  activation_policy = "ALWAYS"

  # No gce_zone: AlloyDB places each primary in a zone of the region itself. Every primary was
  # created with gce_zone = var.zone, the Round 5 runners' zone, and on 2026-11-11 all five ran in
  # the region's zone a while var.zone was its zone b. No instance reports the field, so Terraform's
  # state holds it empty and every plan proposed updating all five primaries for this one argument:
  # a plan that was never empty, and five instance updates of about two minutes each on every
  # apply, which left every primary where it was (FINDINGS 75). Google documents the field for a
  # ZONAL instance, but through provider 8.10.0 it was honored neither at create nor at update. An
  # argument known to do nothing is not kept, so it is not under ignore_changes either.

  machine_config {
    cpu_count = var.alloydb_cpu_count # N2: 2 vCPU is 16 GiB, AlloyDB's smallest production shape
  }

  database_flags = local.alloydb_database_flags[each.key]

  network_config {
    enable_public_ip          = true
    enable_outbound_public_ip = false

    dynamic "authorized_external_networks" {
      for_each = local.alloydb_authorized_networks[each.key]
      content {
        cidr_range = authorized_external_networks.value
      }
    }
  }

  client_connection_config {
    require_connectors = false # direct connections, sslmode=require (design decision 3)
    ssl_config {
      ssl_mode = "ENCRYPTED_ONLY"
    }
  }

  # No connection_pool_config, and the field is ignored (lifecycle, below). Round 5's pool is the
  # App's: off when the instance is created, AlloyDB's default, as on the other four primaries;
  # switched on at the bell by the bout's one update, which also sets max_client_connections (about
  # 2 min 20 s, no restart, FINDINGS 26); switched off by the bout's cleanup. Terraform neither sets
  # nor restores it, because Google reports the setting only once it has been switched and the App
  # changes it at every bout. The enabled = false block this root carried proposed a change in every
  # plan before an installation's first Round 5 bout (FINDINGS 78). With no block a new instance
  # plans clean; with the field ignored, so does one whose pool the App has switched.
  #
  # Besides a bout's cleanup, the installer's Round 5 step switches off a pool it finds on when it
  # seals Round 5, and so does the App's leftover check (warm between bouts, and a restart's
  # reconciliation) when no bout's cleanup still owns the pool. The absence proof that settles an
  # arm that never rang refuses a pool still on instead.

  # The lease lives on the cluster: an instance label update is a two-minute operation that holds it.
  labels = merge(local.required_labels, {
    "anti-demo-round" = each.key
  })

  # Phase 0 measured a primary at about 5.6 minutes and a restored copy's at 318 s; the defaults
  # would do, but a slow region shouldn't fail an install.
  timeouts {
    create = "40m"
    update = "40m"
    delete = "30m"
  }

  lifecycle {
    ignore_changes = [labels, connection_pool_config]
  }
}
