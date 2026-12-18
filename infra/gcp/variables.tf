variable "project" {
  description = "Google Cloud project that holds every resource. Terraform never creates or deletes projects; deleting the project is never the cleanup path."
  type        = string

  validation {
    condition     = can(regex("^[a-z][a-z0-9-]{4,28}[a-z0-9]$", var.project))
    error_message = "project must be a project ID: 6-30 lowercase letters, digits or hyphens, starting with a letter."
  }
}

variable "region" {
  description = "Region for every resource. Must be the Lakebase workspace's region, and one AlloyDB and Datastream both serve (us-central1, us-east4 or us-west1 in the US)."
  type        = string

  validation {
    condition     = can(regex("^[a-z]+-[a-z]+[0-9]$", var.region))
    error_message = "region must be a Google Cloud region name, for example us-west1."
  }
}

variable "zone" {
  description = "Zone for both Round 5 runners. Pinned, because a machine type can be out of stock in one zone and offered in the next: us-west1-a had no c3-highcpu-8 on 2026-11-09 and us-west1-b did. It does not place the AlloyDB primaries: AlloyDB places each in a zone of the region itself, which can be another one."
  type        = string
  default     = "us-west1-b"

  validation {
    condition     = can(regex("^[a-z]+-[a-z]+[0-9]-[a-z]$", var.zone))
    error_message = "zone must be a Google Cloud zone name, for example us-west1-b."
  }

  validation {
    condition     = startswith(var.zone, "${var.region}-")
    error_message = "zone must be a zone of region."
  }
}

variable "run_id" {
  description = "Unique lowercase identifier for this owned demo run. Used in names and ownership labels."
  type        = string

  validation {
    condition = (
      length(var.run_id) >= 3 &&
      length(var.run_id) <= 24 &&
      !strcontains(var.run_id, "--") &&
      can(regex("^[a-z0-9](?:[a-z0-9-]*[a-z0-9])$", var.run_id))
    )
    error_message = "run_id must be 3-24 lowercase letters, numbers, or hyphens; it cannot begin or end with a hyphen or contain consecutive hyphens."
  }
}

variable "owner" {
  description = "Human owner email recorded on every labeled resource. A label value cannot hold '@' or '.', so the label carries an encoding (ryan.cicak@example.com becomes ryan_cicak_at_example_com); the owner_label output states the exact value written."
  type        = string

  validation {
    condition     = length(trimspace(var.owner)) >= 3 && length(var.owner) <= 128
    error_message = "owner must be a non-empty value between 3 and 128 characters."
  }
}

variable "expires_at" {
  description = "The lease, as seconds since the Unix epoch, recorded on every labeled resource. A label value cannot hold an RFC 3339 timestamp's colons, so server/gcp_lease.py reads epoch seconds via server/gcp_manifest.py. The app moves the lease while the installation is in use."
  type        = string

  validation {
    condition     = can(regex("^[0-9]{9,11}$", var.expires_at))
    error_message = "expires_at must be seconds since the Unix epoch, for example 1763884800 (digits only)."
  }
}

variable "policy_labels" {
  description = "Labels the project's own policy requires on every resource, written as given. Empty for a project that requires none. Keys and values must be label-safe: lowercase letters, digits, '_' and '-', keys starting with a letter, 63 characters at most."
  type        = map(string)
  default     = {}

  validation {
    condition = alltrue([
      for name in keys(var.policy_labels) :
      !contains(["anti-demo-run-id", "anti-demo-round", "anti-demo-runner", "anti-demo-purpose", "owner", "managed-by", "expires-at"], name)
    ])
    error_message = "policy_labels cannot redefine the installation's own labels (anti-demo-run-id, anti-demo-round, anti-demo-runner, anti-demo-purpose, owner, managed-by, expires-at)."
  }

  validation {
    condition = alltrue([
      for name, value in var.policy_labels :
      can(regex("^[a-z][a-z0-9_-]{0,62}$", name)) && can(regex("^[a-z0-9_-]{0,63}$", value))
    ])
    error_message = "policy_labels keys and values must be label-safe: lowercase letters, digits, '_' and '-'; keys start with a letter; 63 characters at most."
  }
}

variable "lease_date_label" {
  description = "Name of a label that carries the lease's date (YYYY-MM-DD) on every labeled resource, for a project whose policy expects one. The app moves it with expires-at. Null writes no such label."
  type        = string
  default     = null

  validation {
    condition     = var.lease_date_label == null || can(regex("^[a-z][a-z0-9_-]{0,62}$", coalesce(var.lease_date_label, "-")))
    error_message = "lease_date_label must be a label-safe key: lowercase letters, digits, '_' or '-', starting with a letter."
  }

  validation {
    condition     = var.lease_date_label == null || !contains(["anti-demo-run-id", "anti-demo-round", "anti-demo-runner", "anti-demo-purpose", "owner", "managed-by", "expires-at"], coalesce(var.lease_date_label, "-"))
    error_message = "lease_date_label would write a date over one of the installation's own labels."
  }

  validation {
    condition     = var.lease_date_label == null || !contains(keys(var.policy_labels), coalesce(var.lease_date_label, "-"))
    error_message = "lease_date_label is the lease's; it can't also be a fixed policy label."
  }
}

# Variable validation also runs on destroy, when older installations still supply this key.
# A null output checks normal plans without adding a value to state or blocking teardown.
output "copy_contract_label_guard" {
  value = null

  precondition {
    condition     = !contains(keys(var.policy_labels), "anti-demo-contract") && var.lease_date_label != "anti-demo-contract"
    error_message = "anti-demo-contract is reserved for recovery copies. Choose another policy or lease date label."
  }
}

variable "operator_cidr" {
  description = "Explicit public IPv4 /32 authorized on every AlloyDB instance's public address. No broader CIDR is accepted."
  type        = string

  validation {
    condition = (
      can(cidrnetmask(var.operator_cidr)) &&
      can(regex("/32$", var.operator_cidr))
    )
    error_message = "operator_cidr must be an explicit IPv4 /32, for example 203.0.113.10/32."
  }

  # AlloyDB refuses private ranges in authorized networks, and no operator connects from the
  # others (loopback, link-local, multicast).
  validation {
    condition     = !can(regex("^(0\\.|10\\.|127\\.|169\\.254\\.|172\\.(1[6-9]|2[0-9]|3[01])\\.|192\\.168\\.|22[4-9]\\.|23[0-9]\\.)", var.operator_cidr))
    error_message = "operator_cidr must be a public address an operator connects from."
  }
}

variable "databricks_egress_cidrs" {
  description = "Published Databricks serverless outbound prefixes for this region (the gcp platform in the published feed), authorized on every AlloyDB instance so the deployed app can race the AlloyDB lanes. The feed's widest prefix is a /24; this list comes from the published vendor feed and is sealed in the manifest."
  type        = list(string)
  default     = []
  nullable    = false

  validation {
    condition = alltrue([
      for cidr in var.databricks_egress_cidrs :
      can(cidrnetmask(cidr)) && tonumber(split("/", cidr)[1]) >= 24
    ]) && length(distinct(var.databricks_egress_cidrs)) == length(var.databricks_egress_cidrs)
    error_message = "databricks_egress_cidrs must be distinct IPv4 CIDRs of /24 or narrower."
  }
}

variable "datastream_cidrs" {
  description = "Datastream's published regional addresses (five /32s per region), authorized on the r6 instance only, where Round 6's stream reads the AlloyDB lane over public IP. Empty until Round 6's lane is built."
  type        = list(string)
  default     = []
  nullable    = false

  validation {
    condition = alltrue([
      for cidr in var.datastream_cidrs :
      can(cidrnetmask(cidr)) && can(regex("/32$", cidr))
    ]) && length(distinct(var.datastream_cidrs)) == length(var.datastream_cidrs)
    error_message = "datastream_cidrs must be distinct IPv4 /32s, as Datastream publishes them."
  }
}

variable "name_prefix" {
  description = "Lowercase prefix for resource names."
  type        = string
  default     = "lakebase-anti-demo"

  validation {
    condition = (
      length(var.name_prefix) >= 3 &&
      length(var.name_prefix) <= 24 &&
      !strcontains(var.name_prefix, "--") &&
      can(regex("^[a-z](?:[a-z0-9-]*[a-z0-9])$", var.name_prefix))
    )
    error_message = "name_prefix must be 3-24 lowercase letters, numbers, or hyphens, start with a letter, and cannot end with a hyphen or contain consecutive hyphens."
  }
}

variable "installation_id" {
  description = "Stable unique ID for the installation, used in the bucket's and other resource names. When null, a digest is derived from run_id."
  type        = string
  default     = null
  nullable    = true

  validation {
    condition = var.installation_id == null ? true : (
      length(trimspace(var.installation_id)) >= 8 &&
      length(var.installation_id) <= 256
    )
    error_message = "installation_id must be null or a stable non-empty identifier between 8 and 256 characters."
  }
}

variable "subnet_cidr" {
  description = "The one subnet's IPv4 range: the runners' and the Spark batches' addresses. Must not overlap the reserved Private Services Access range, which Google picks outside it."
  type        = string
  default     = "10.10.0.0/24"

  validation {
    condition     = can(cidrnetmask(var.subnet_cidr)) && tonumber(split("/", var.subnet_cidr)[1]) <= 24
    error_message = "subnet_cidr must be an IPv4 CIDR of /24 or wider."
  }
}

variable "psa_prefix_length" {
  description = "Prefix length of the range reserved for Private Services Access, AlloyDB's private addresses. Google picks the address; a /20 holds every cluster the install stands and restores."
  type        = number
  default     = 20

  validation {
    condition     = var.psa_prefix_length >= 16 && var.psa_prefix_length <= 24 && floor(var.psa_prefix_length) == var.psa_prefix_length
    error_message = "psa_prefix_length must be a whole number between 16 and 24."
  }
}

variable "nat_address_count" {
  description = "How many static addresses Cloud NAT holds for the runners' and the Spark batches' egress, every one authorized on every AlloyDB instance. Each VM holds 16,384 ports from its start, so Round 5's ramp allocates none (network.tf); a VM's ports can come from several addresses, and four reserve for 15 VMs, above the 11 that can stand at once. The first address is the one the installation has had since its first apply, and no count replaces it."
  type        = number
  default     = 4

  validation {
    condition     = var.nat_address_count >= 4 && floor(var.nat_address_count) == var.nat_address_count
    error_message = "nat_address_count must be a whole number, at least 4."
  }
}

variable "rounds" {
  description = "Rounds that get an AlloyDB cluster. Rounds 2 and 3 first (the Phase 2 scope); r4, r5 and r6 join as their lanes are built. Round 1 never has one: AlloyDB has no scale-to-zero."
  type        = set(string)
  default     = ["r2", "r3"]

  validation {
    condition     = alltrue([for round in var.rounds : contains(["r2", "r3", "r4", "r5", "r6"], round)])
    error_message = "rounds may contain only r2, r3, r4, r5 and r6."
  }
}

variable "alloydb_cpu_count" {
  description = "vCPUs of every AlloyDB primary. 2 is AlloyDB's smallest production shape (N2, 2 vCPU / 16 GiB), the design's and the card's."
  type        = number
  default     = 2

  validation {
    condition     = contains([2, 4, 8, 16, 32, 64, 96, 128], var.alloydb_cpu_count)
    error_message = "alloydb_cpu_count must be one of AlloyDB's shapes: 2, 4, 8, 16, 32, 64, 96 or 128."
  }
}

variable "alloydb_database_version" {
  description = "AlloyDB database version for every cluster. POSTGRES_17 is what the API created by default on 2026-11-09 and what Lakebase and the Azure servers run; the alloydb_clusters output states what was created."
  type        = string
  default     = "POSTGRES_17"

  validation {
    condition     = can(regex("^POSTGRES_1[4-9]$", var.alloydb_database_version))
    error_message = "alloydb_database_version must be an AlloyDB version such as POSTGRES_17."
  }
}

variable "automated_backup_start_hour_utc" {
  description = "Hour (UTC, 0-23) of every cluster's daily automated backup. AlloyDB requires an exact hour. Continuous backup's first restorable point exists only after the first automated backup has run, so the installer sets the next hour ahead and waits for a restore to work before Rounds 2 and 3 are READY."
  type        = number
  default     = 23

  validation {
    condition     = var.automated_backup_start_hour_utc >= 0 && var.automated_backup_start_hour_utc <= 23 && floor(var.automated_backup_start_hour_utc) == var.automated_backup_start_hour_utc
    error_message = "automated_backup_start_hour_utc must be a whole hour between 0 and 23."
  }
}

variable "alloydb_password" {
  description = "Password of the postgres user on every AlloyDB cluster. Ephemeral: it reaches each cluster's postgres user through the write-only initial_user.password_wo (alloydb.tf) and Secret Manager through the write-only secret_data_wo (secrets.tf), and never enters plan or state. It must satisfy password.enforce_complexity=on, which every public-IP instance carries."
  type        = string
  sensitive   = true
  ephemeral   = true

  validation {
    condition     = length(var.alloydb_password) >= 16 && length(var.alloydb_password) <= 128
    error_message = "alloydb_password must be 16-128 characters."
  }
}

variable "alloydb_password_version" {
  description = "Bump to write a new alloydb_password as a new secret version; the write-only value itself is never compared."
  type        = number
  default     = 1
}

variable "round5_runner_count" {
  description = "How many Round 5 runner VMs stand: 0 until Round 5's lane is built, then 2 (one per lane, the shape AWS and Azure run). Their network, service account, topics, subscriptions and secrets stand either way."
  type        = number
  default     = 0

  validation {
    condition     = contains([0, 1, 2], var.round5_runner_count)
    error_message = "round5_runner_count must be 0, 1 or 2."
  }
}

variable "runner_machine_type" {
  description = "Machine type of the Round 5 runners: 8 vCPU and 16 GiB, the shape the harness sizes (c7i.2xlarge on AWS, D8ls_v7 on Azure). c3-highcpu-8 held 10,000 TLS clients through AlloyDB's pool in 79 s on 2026-11-09; n2-highcpu-8 is the one to try when a zone has no C3 left."
  type        = string
  default     = "c3-highcpu-8"

  validation {
    condition     = can(regex("^[a-z][0-9][a-z]?-(highcpu|standard|highmem)-[0-9]+$", var.runner_machine_type))
    error_message = "runner_machine_type must be a Compute Engine machine type, for example c3-highcpu-8."
  }
}

variable "runner_image" {
  description = "Boot image of the Round 5 runners: Ubuntu 24.04 LTS, as on Azure."
  type        = string
  default     = "projects/ubuntu-os-cloud/global/images/family/ubuntu-2404-lts-amd64"
}

variable "runner_startup_script" {
  description = "Startup script of the Round 5 runners (the Run Command stand-in's resident watcher: it pulls the harness archive from the bucket, verifies the sealed digests and answers metadata requests in guest attributes). Null leaves the metadata key unset; the installer writes the script at seal time and resets the VMs."
  type        = string
  default     = null
  nullable    = true
}

variable "storage_credential_service_account" {
  description = "Email of the Google service account Databricks generated for the installation's Unity Catalog storage credential. Created before the apply so its bucket roles land in the same plan."
  type        = string

  validation {
    condition     = can(regex("^[a-z0-9-]+@[a-z0-9.-]+\\.gserviceaccount\\.com$", var.storage_credential_service_account))
    error_message = "storage_credential_service_account must be a service account email ending in .gserviceaccount.com."
  }
}

variable "service_credential_service_account" {
  description = "Email of the Google service account Databricks generated for the installation's Unity Catalog service credential: the deployed App's Google identity. Created before the apply so its project roles land in the same plan."
  type        = string

  validation {
    condition     = can(regex("^[a-z0-9-]+@[a-z0-9.-]+\\.gserviceaccount\\.com$", var.service_credential_service_account))
    error_message = "service_credential_service_account must be a service account email ending in .gserviceaccount.com."
  }
}

variable "manage_iam_bindings" {
  description = "If true, Terraform creates every IAM binding. If false, it outputs the exact bindings (member, role, resource) an administrator must make by hand, for a project where the operator can create resources but not grant roles."
  type        = bool
  default     = true
}
