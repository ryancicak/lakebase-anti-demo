# The installation's network: one custom-mode VPC with one subnet (Private Google Access on) for the
# Round 5 runners and the Spark batches; a reserved range peered to Google's producer network for
# AlloyDB's private addresses (Private Services Access); a Cloud Router and Cloud NAT with
# var.nat_address_count static addresses (four), the runners' and the batches' one egress. Nothing
# is admitted from the internet: a custom VPC's implied rule denies every ingress the rule below
# doesn't allow, and no VM carries a public address.
#
# Networks, subnets, firewalls, routers and NAT take no labels; inventory finds them by name.

resource "google_compute_network" "installation" {
  name                            = local.installation_name
  description                     = "Lakebase anti-demo ${var.run_id}: runners, Spark batches and AlloyDB's private addresses"
  auto_create_subnetworks         = false
  routing_mode                    = "REGIONAL"
  delete_default_routes_on_create = false
}

resource "google_compute_subnetwork" "installation" {
  name                     = "${local.installation_name}-subnet"
  description              = "Lakebase anti-demo ${var.run_id}: the runners' and the Spark batches' subnet"
  network                  = google_compute_network.installation.id
  region                   = var.region
  ip_cidr_range            = var.subnet_cidr
  private_ip_google_access = true
}

# Private Services Access: Google picks a range of the given size outside the subnet; AlloyDB's
# private addresses, the restored copies' included, come from it.
resource "google_compute_global_address" "psa" {
  name          = "${local.installation_name}-psa"
  description   = "Lakebase anti-demo ${var.run_id}: AlloyDB's Private Services Access range"
  purpose       = "VPC_PEERING"
  address_type  = "INTERNAL"
  prefix_length = var.psa_prefix_length
  network       = google_compute_network.installation.id

  labels = local.required_labels_with_lease

  lifecycle {
    # The app moves the lease labels while in use; a moved lease is not drift.
    ignore_changes = [labels]
  }
}

# The peering took 47 s in Phase 0. On destroy the clusters go first (they depend on it). If a
# restored copy the cleanup missed still holds the peering, REMOVE_PEERING drops the peering from the
# network so the network can go; the copy is then the inventory's to find by label.
resource "google_service_networking_connection" "psa" {
  network                 = google_compute_network.installation.id
  service                 = "servicenetworking.googleapis.com"
  reserved_peering_ranges = [google_compute_global_address.psa.name]
  update_on_creation_fail = true
  deletion_policy         = "REMOVE_PEERING"
}

# The subnet and the PSA range to themselves, every protocol: the runners reach AlloyDB's private
# addresses and the Spark executors reach each other. Source ranges are an attribute, not a key, so
# the PSA address, known only at apply, is fine here.
resource "google_compute_firewall" "internal" {
  name        = "${local.installation_name}-internal"
  description = "Lakebase anti-demo ${var.run_id}: the subnet and the PSA range to themselves"
  network     = google_compute_network.installation.id
  direction   = "INGRESS"
  priority    = 1000

  source_ranges = [
    var.subnet_cidr,
    "${google_compute_global_address.psa.address}/${google_compute_global_address.psa.prefix_length}",
  ]

  allow {
    protocol = "tcp"
  }

  allow {
    protocol = "udp"
  }

  allow {
    protocol = "icmp"
  }
}

# The NAT's static addresses: the runners' and the Spark batches' egress, every one authorized on
# every AlloyDB instance (alloydb.tf). Serverless Spark cannot reach the peered range (Phase 0,
# FINDINGS 15), so the batches dial the public address, and these are where they come from.
#
# The first is the one address the gateway had until 2026-11-12, and it stays exactly as it was:
# the installer seals it in the manifest (outputs.tf's nat_address) and Round 5's seal digests it
# (round5_runner_egress_ip), and an existing installation's instances authorize it. An address
# takes no update but its labels, so any edit to this block, its description's "the one egress
# address" included, would replace it. The others stand beside it, named and labeled the same way,
# so an apply on an existing installation adds them and leaves the first alone.
resource "google_compute_address" "nat" {
  name         = "${local.installation_name}-nat"
  description  = "Lakebase anti-demo ${var.run_id}: the one egress address"
  region       = var.region
  address_type = "EXTERNAL"
  network_tier = "PREMIUM"

  labels = local.required_labels_with_lease

  lifecycle {
    ignore_changes = [labels]
  }
}

# The second address on: -nat-2, -nat-3 and -nat-4 at the default count. Their descriptions name
# their place and not the count, so a later count adds or removes addresses at the end and
# replaces none.
resource "google_compute_address" "nat_extra" {
  count = var.nat_address_count - 1

  name         = "${local.installation_name}-nat-${count.index + 2}"
  description  = "Lakebase anti-demo ${var.run_id}: egress address ${count.index + 2}"
  region       = var.region
  address_type = "EXTERNAL"
  network_tier = "PREMIUM"

  labels = local.required_labels_with_lease

  lifecycle {
    ignore_changes = [labels]
  }
}

locals {
  # Every NAT address, the first one first: the gateway's nat_ips, each instance's authorized
  # networks (alloydb.tf) and the nat_addresses output read this one list, in this order.
  nat_addresses = concat([google_compute_address.nat], google_compute_address.nat_extra)
}

resource "google_compute_router" "installation" {
  name    = "${local.installation_name}-router"
  region  = var.region
  network = google_compute_network.installation.id
}

resource "google_compute_router_nat" "installation" {
  name                               = "${local.installation_name}-nat"
  router                             = google_compute_router.installation.name
  region                             = var.region
  nat_ip_allocate_option             = "MANUAL_ONLY"
  nat_ips                            = local.nat_addresses[*].self_link
  source_subnetwork_ip_ranges_to_nat = "LIST_OF_SUBNETWORKS"

  subnetwork {
    name                    = google_compute_subnetwork.installation.id
    source_ip_ranges_to_nat = ["ALL_IP_RANGES"]
  }

  # The Lakebase lane's 10,000 held client connections DO pass here: Lakebase's pooled endpoint is a
  # public host, and the runner has no external address. The first Round 5 bout (2026-11-10) ran
  # with max 4,096 ports per VM: the runner was allotted 128, every held client was closed with
  # EOF, and even its control-database writes took seconds (FINDINGS 53). One NAT address has
  # 64,512 usable ports (1024 to 65535), shared by EVERY VM behind it: the two runners and each
  # Spark batch's driver and executors, which reach AlloyDB's public address here too. With ONE
  # address, a minimum of 16,384 per VM (tried 2026-11-10) left a Round 4 batch's executors with no
  # ports at all ("Connect timed out" on JDBC) while the runners held theirs (FINDINGS 55), and a
  # minimum of 8,192 fit seven VMs (FINDINGS 62).
  #
  # A minimum of 4,096 then fit every VM, but dynamic allocation grew the Lakebase runner during
  # its ramp, and connection attempts outran the growth (FINDINGS 85, one installation, 2026-11-11
  # and 11-12). The gateway's nat/allocated_ports read 8,192, 12,288 and 20,480 in successive
  # minutes of one ramp, the Lakebase runner going 4,096 to 8,192 to 16,384 while the other runner
  # kept 4,096, and nat/dropped_sent_packets_count (OUT_OF_RESOURCES, TCP) was nonzero in 7 of
  # about 25 Round 5 bouts, 36 to 57 packets each time, always inside a ramp and zero at every
  # other time. The kernel sends a dropped connection attempt again at 1, 3, 7, 15 and 31 s, and
  # the lane's slowest percent of logins sits on those rungs: 7.2 s in most bouts, and the two
  # worst (7.9 s, and 9.9 s, a percentile between the 7 s and 15 s rungs) were among the seven
  # with drops. The harness fails a login at 20 s and the rung after 15 s is 31 s, so one more lost
  # retransmission would fail a bout, though none has yet. Lakebase's side also loses some first
  # attempts (the 7 s rung shows in bouts with no drop here); this removes only the drops this NAT
  # adds.
  #
  # So every VM holds 16,384 ports from its start, what the Lakebase runner grew to, and nothing is
  # allocated during the ramp. A VM's ports can come from several of the gateway's addresses at
  # once, so var.nat_address_count addresses (four, the fewest variables.tf allows) reserve for
  # 15 VMs (4 x 64,512 / 16,384, rounded down). The most that stand at once is 11: the two
  # runners, Round 4's batch (a driver and two executors), Round 6's (the same) and a settle batch
  # overlapping them. Dynamic allocation stays on, up to 65,536 per VM, for a VM that needs more.
  # Only the AlloyDB lane of Round 5 dials the private address and never passes here.
  enable_endpoint_independent_mapping = false
  enable_dynamic_port_allocation      = true
  min_ports_per_vm                    = 16384
  max_ports_per_vm                    = 65536

  log_config {
    enable = true
    filter = "ERRORS_ONLY"
  }
}
