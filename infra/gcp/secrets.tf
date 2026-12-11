# Secret Manager: the servers' password, one version written through the write-only argument from
# the same ephemeral variable the clusters take; and one control secret per runner, created empty.
# The installer adds each runner's lane-scoped DSN as a version at seal time, as the AWS root's two
# runner-control secrets and the Azure vault's secrets are filled. The App holds secretVersionAdder
# on these three secrets alone, never on the project (iam.tf).

resource "google_secret_manager_secret" "alloydb_password" {
  secret_id           = "${local.installation_name}-alloydb-password"
  deletion_protection = false

  replication {
    user_managed {
      replicas {
        location = var.region
      }
    }
  }

  labels = merge(local.required_labels_with_lease, {
    "anti-demo-purpose" = "alloydb-password"
  })

  lifecycle {
    # The app moves the lease labels while in use; a moved lease is not drift.
    ignore_changes = [labels]
  }
}

# Write-only (Terraform 1.11 or later): sent at create, never stored. Bump alloydb_password_version
# to write a new version; the value itself is never compared.
resource "google_secret_manager_secret_version" "alloydb_password" {
  secret                 = google_secret_manager_secret.alloydb_password.id
  secret_data_wo         = var.alloydb_password
  secret_data_wo_version = tostring(var.alloydb_password_version)
  deletion_policy        = "DELETE"
}

resource "google_secret_manager_secret" "runner_control" {
  for_each = local.control_keys

  secret_id           = "${local.v7_round_resource_names["r5"]}-${each.key}-control"
  deletion_protection = false

  replication {
    user_managed {
      replicas {
        location = var.region
      }
    }
  }

  labels = merge(local.required_labels_with_lease, {
    "anti-demo-round"  = "r5"
    "anti-demo-runner" = each.key
  })

  lifecycle {
    ignore_changes = [labels]
  }
}
