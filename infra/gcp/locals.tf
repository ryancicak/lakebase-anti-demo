# Names, labels and the lease: the Azure root's conventions (infra/azure/locals.tf) in Google's
# vocabulary. Names derive from a SHA-256 of the installation's stable id, so two installations in one
# project never collide and a rebuild under the same id finds the same names.

locals {
  stable_id_base = var.installation_id != null ? var.installation_id : var.run_id

  # Every round that can hold an AlloyDB cluster has a slug, whether or not its cluster stands yet, so
  # Round 5's topics, secrets and runner names are stable from the first apply.
  all_round_keys = toset(["r2", "r3", "r4", "r5", "r6"])
  v7_round_keys  = var.rounds

  v7_round_slugs = {
    for round in local.all_round_keys :
    round => "i${substr(sha256("${trimspace(local.stable_id_base)}:${round}"), 0, 20)}-${round}"
  }
  app_slug      = "i${substr(sha256("${trimspace(local.stable_id_base)}:app"), 0, 20)}-app"
  identity_slug = "i${substr(sha256("${trimspace(local.stable_id_base)}:identity"), 0, 20)}"

  # <prefix, 12>-<run id, 8>-<slug>: 46 characters for a round's name and 47 for the installation's,
  # inside every name limit used here (63 for Compute, AlloyDB and buckets; 255 for secrets and
  # Pub/Sub), with room for a "-primary" or a "-runner-0" suffix.
  name_stem               = "${substr(var.name_prefix, 0, 12)}-${substr(var.run_id, 0, 8)}"
  v7_round_resource_names = { for round, slug in local.v7_round_slugs : round => "${local.name_stem}-${slug}" }
  installation_name       = "${local.name_stem}-${local.app_slug}"

  # Service account IDs are 6-30 characters and start with a letter: the slug (21) plus a role.
  runner_service_account_id = "${local.identity_slug}-runner"
  spark_service_account_id  = "${local.identity_slug}-spark"

  # A label value holds lowercase letters, digits, '_' and '-', 63 at most. The owner's email is
  # encoded, not dropped: ryan.cicak@example.com becomes ryan_cicak_at_example_com. The owner_label
  # output states the exact value, so the installer seals what the inventory will find.
  owner_label = substr(replace(replace(lower(trimspace(var.owner)), "@", "_at_"), "/[^a-z0-9_-]/", "_"), 0, 63)

  required_labels = merge(var.policy_labels, {
    "anti-demo-run-id" = var.run_id
    "owner"            = local.owner_label
    "managed-by"       = "terraform"
  })

  # The lease is epoch seconds (design decision 13: a label value cannot hold RFC 3339's colons). Its
  # date, for a project whose policy wants one, is derived here: the epoch added to 1970 as a
  # duration, then formatted.
  lease_date = formatdate("YYYY-MM-DD", timeadd("1970-01-01T00:00:00Z", "${var.expires_at}s"))
  lease_labels = merge(
    { "expires-at" = var.expires_at },
    var.lease_date_label == null ? {} : { (var.lease_date_label) = local.lease_date }
  )
  required_labels_with_lease = merge(local.required_labels, local.lease_labels)

  # Round 5 has two lanes, one runner each. Their topics, subscriptions and control secrets stand
  # from the first apply; the VMs stand by count (variables.tf), and only while Round 5's lane does.
  control_keys = toset(["runner-0", "runner-1"])
  runner_keys  = toset([for idx in range(var.round5_runner_count) : "runner-${idx}"])
}
