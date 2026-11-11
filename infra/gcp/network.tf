# The installation's network: one custom-mode VPC with one subnet (Private Google Access on) for the
# Round 5 runners and the Spark batches; a reserved range peered to Google's producer network for
# AlloyDB's private addresses (Private Services Access); a Cloud Router and Cloud NAT with one static
# address, the runners' and the batches' one egress. Nothing is admitted from the internet: a custom
# VPC's implied rule denies every ingress the rule below doesn't allow, and no VM carries a public
# address.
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

# One static address: the runners' and the Spark batches' egress, authorized on every AlloyDB
# instance (alloydb.tf). Serverless Spark cannot reach the peered range (Phase 0, FINDINGS 15), so the
# batches dial the public address, and this is where they come from.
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
  nat_ips                            = [google_compute_address.nat.self_link]
  source_subnetwork_ip_ranges_to_nat = "LIST_OF_SUBNETWORKS"

  subnetwork {
    name                    = google_compute_subnetwork.installation.id
    source_ip_ranges_to_nat = ["ALL_IP_RANGES"]
  }

  # The Lakebase lane's 10,000 held client connections DO pass here: Lakebase's pooled endpoint is a
  # public host, and the runner has no external address. The first Round 5 bout (2026-11-10) ran
  # with max 4,096 ports per VM: the runner was allotted 128, every held client was closed with
  # EOF, and even its control-database writes took seconds. One NAT address has 64,512 usable
  # ports (1024 to 65535) shared by EVERY VM behind it: the two runners and a Spark batch's three
  # or more executors, which reach AlloyDB's public address here too. A minimum of 16,384 per VM
  # (tried 2026-11-10) left a Round 4 batch's executors with no ports at all ("Connect timed out"
  # on JDBC) while the runners held theirs. 8,192 each held for one round at a time, but seven
  # VMs is all 64,512 ports allow at that minimum, and every round can run at once: the two
  # runners, Round 4's batch (a driver and two executors) and Round 6's (the same) are eight, and
  # a settle batch can overlap them. 4,096 each is fifteen VMs' worth; dynamic allocation doubles
  # the Lakebase lane's runner twice as it climbs toward 10,000 held clients (to 16,384), which
  # still leaves the rest their minimum. Only the AlloyDB lane of Round 5 dials the private
  # address and never passes here.
  enable_endpoint_independent_mapping = false
  enable_dynamic_port_allocation      = true
  min_ports_per_vm                    = 4096
  max_ports_per_vm                    = 65536

  log_config {
    enable = true
    filter = "ERRORS_ONLY"
  }
}
