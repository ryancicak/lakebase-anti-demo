# Round 5 runners: up to two Compute Engine VMs (c3-highcpu-8, Ubuntu 24.04) in the one subnet, no
# external address, the runner service account attached, guest attributes enabled. They stand by
# var.round5_runner_count: 0 until Round 5's lane is built, then 2.
#
# The Run Command stand-in (Phase 0, FINDINGS 17): a request is a metadata key the VM's resident
# watcher sees through the metadata server, and the answer is a guest attribute the App reads through
# the Compute API. No SSH, no key, no inbound port. The startup script is the watcher; the installer
# writes it at seal time and resets the VMs, and `runner refresh` does the same. Metadata is written
# at creation and never reconciled after (the App writes request keys there during a bout), so a
# changed var.runner_startup_script reaches a standing VM through the installer, not through an apply.

resource "google_compute_instance" "runner" {
  for_each = local.runner_keys

  name         = "${local.v7_round_resource_names["r5"]}-${each.key}"
  description  = "Lakebase anti-demo ${var.run_id}: Round 5 ${each.key}"
  machine_type = var.runner_machine_type
  zone         = var.zone # not necessarily the r5 primary's: AlloyDB places that itself

  allow_stopping_for_update = true
  deletion_protection       = false

  boot_disk {
    auto_delete = true

    initialize_params {
      image = var.runner_image
      size  = 20
      type  = "pd-balanced" # C3 takes no pd-standard
    }
  }

  # A private address only. Outbound goes through Cloud NAT (network.tf); the harness install reaches
  # the package index and the bucket through it from first boot.
  network_interface {
    subnetwork = google_compute_subnetwork.installation.id
  }

  service_account {
    email  = google_service_account.runner.email
    scopes = ["cloud-platform"] # IAM, not scopes, limits what the account may do
  }

  metadata = merge(
    {
      "enable-guest-attributes" = "TRUE" # the attestation and every answer
      "enable-oslogin"          = "TRUE" # the operator's door, if a firewall rule ever opens one
    },
    var.runner_startup_script == null ? {} : { "startup-script" = var.runner_startup_script },
  )

  shielded_instance_config {
    enable_secure_boot          = true
    enable_vtpm                 = true
    enable_integrity_monitoring = true
  }

  labels = merge(local.required_labels_with_lease, {
    "anti-demo-round"  = "r5"
    "anti-demo-runner" = each.key
  })

  lifecycle {
    # The app moves the lease labels and writes request keys while in use; neither is drift.
    ignore_changes = [metadata, labels]
  }

  depends_on = [google_compute_router_nat.installation]
}
