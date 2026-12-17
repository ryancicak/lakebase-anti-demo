# Google Cloud Terraform Root Module

This module provisions the Google Cloud resources for the Lakebase anti-demo GCP edition, one
project, one region, AlloyDB for PostgreSQL as the competitor. It is the Azure root
(`infra/azure`) in Google's vocabulary: the same names, labels, lease and flags, one for one where
the clouds allow it.

Provider: `hashicorp/google` `~> 8.10` (validated against 8.10.0). Terraform 1.12 or later (write-only
arguments and cross-variable validation).

Use a **dedicated demo project**. The App's service account receives project-wide roles for
AlloyDB, Compute Engine, Dataproc and Datastream. Additive IAM bindings preserve other grants;
they do not limit these permissions to resources with the demo's labels.

## What This Module Builds

- **AlloyDB for PostgreSQL clusters**, one per round in `rounds` (default `r2` and `r3`; `r4`, `r5`
  and `r6` join as their lanes are built; Round 1 never has one, AlloyDB has no scale-to-zero)
  - PostgreSQL 17, continuous backup on with a 14-day window, automated backups on with a daily
    start hour (`automated_backup_start_hour_utc`): continuous backup's first restorable point
    exists only after the first automated backup has run, so the installer sets the next hour
    ahead and waits for a restore to work before Rounds 2 and 3 are READY
  - One `ZONAL` primary each (basic, one node) of `alloydb_cpu_count` vCPUs (2 vCPU / 16 GiB, the
    smallest production shape), in a zone of the region AlloyDB picks itself, which can differ from
    `zone`: the module sets no `gce_zone`, which AlloyDB neither honored nor reported (`alloydb.tf`)
  - A public address with the authorized networks set at create: the published Databricks egress
    prefixes, the operator `/32`, every one of Cloud NAT's addresses (the Spark batches' egress),
    and on `r6` Datastream's regional addresses. One call carries the whole list, where Azure
    needed 23 rules
  - `ENCRYPTED_ONLY` (TLS required; direct connections verify nothing, `sslmode=require`, design
    decision 3), `password.enforce_complexity=on` (required on every public-IP instance),
    `alloydb.logical_decoding=on` on `r6` only (Datastream's prerequisite, set at create because
    changing it restarts the instance)
  - `r5`: managed connection pooling, the App's and not the module's (no `connection_pool_config`,
    and `ignore_changes`): off from creation, AlloyDB's default, as on every primary; the bout's one
    update turns it on and raises `max_client_connections`, and cleanup turns it off. Google reports
    the setting only once it has been switched, so stating it here put a change in every plan before
    the first Round 5 bout
- **Network**: one custom-mode VPC with one subnet (Private Google Access on) for the Round 5
  runners and the Spark batches; a firewall rule admitting the subnet and the Private Services
  Access range to themselves and nothing from the internet (the implied deny); a reserved `/20`
  peered to Google's producer network (Private Services Access) for AlloyDB's private addresses, the
  restored copies' included; a Cloud Router and Cloud NAT with `nat_address_count` static addresses
  (four), the one egress. Every VM behind it holds 16,384 ports from its start, so Round 5's ramp
  to 10,000 held clients allocates none: growing the Lakebase runner from 4,096 during the ramp
  dropped connection attempts in about a quarter of the bouts (`network.tf`). A VM's ports can
  come from several addresses, so four reserve for 15 VMs, and at most 11 stand at once
- **Cloud Storage bucket**: regional, uniform access, public access prevented, soft delete off,
  `force_destroy`. Prefixes are a documented convention (`bucket_prefixes`), not objects: Round 4's
  source table, Round 6's history table, the change feed's destination, Datastream's files, the
  runner archive, the Spark job files and the PostgreSQL JDBC driver, the Unity Catalog managed
  location
- **Service accounts**: the runner account (attached to the Round 5 VMs) and the Spark account (the
  Round 4 and Round 6 batches). No key exists for any account
- **IAM bindings**: for those two, for the two Databricks-generated accounts named in variables (the
  Unity Catalog storage credential's and the service credential's, the App's Google identity), each
  one member on one role on one resource, additive. `manage_iam_bindings = false` outputs them instead
- **Two project custom roles**, the installation's own: address labels and secret labels, the
  narrowest roles that let the App move the lease labels on its addresses and its secrets
- **Secret Manager**: the servers' password (one version, write-only) and one empty control secret
  per runner, which the installer fills with each runner's lane-scoped DSN
- **Pub/Sub**: one topic and one pull subscription per runner (ordered, exactly-once, 10-minute
  acknowledgment deadline, one-hour backlog, never expiring), the SQS FIFO and Service Bus
  session queues' equivalent
- **Compute Engine runners**: `round5_runner_count` VMs (0 until Round 5's lane is built, then 2)
  of `runner_machine_type` (`c3-highcpu-8`, 8 vCPU / 16 GiB), Ubuntu 24.04, Shielded VM, no
  external address, guest attributes enabled, the runner account attached, an optional startup
  script. Metadata is written at creation and never reconciled: the App writes request keys there
  during a bout and the installer rewrites the script at seal time (`runner refresh`)

## Module Inputs

| Variable | Type | Required | Default | Notes |
| --- | --- | --- | --- | --- |
| `project` | string | yes | none | Project ID; never created or deleted here |
| `region` | string | yes | none | The Lakebase workspace's region, served by AlloyDB and Datastream (`us-central1`, `us-east4`, `us-west1`) |
| `zone` | string | no | `us-west1-b` | Zone of both Round 5 runners; must belong to `region`. Pinned because a machine type can be out of stock in one zone and offered in the next. Not the AlloyDB primaries': AlloyDB places each in a zone of the region itself |
| `run_id` | string | yes | none | 3-24 lowercase letters, digits or hyphens, unique per run |
| `owner` | string | yes | none | Owner email; written label-encoded (`owner_label` output) |
| `expires_at` | string | yes | none | The lease as seconds since the epoch (labels cannot hold RFC 3339); the app moves it while in use |
| `policy_labels` | map(string) | no | `{}` | Labels the project's policy requires on every resource, label-safe keys and values |
| `lease_date_label` | string | no | `null` | Name of a label carrying the lease's date (YYYY-MM-DD), if the policy expects one |
| `operator_cidr` | string | yes | none | Operator's public IPv4 `/32`, authorized on every instance |
| `databricks_egress_cidrs` | list(string) | no | `[]` | Published Databricks serverless egress prefixes for the region (`/24` or narrower), authorized on every instance |
| `datastream_cidrs` | list(string) | no | `[]` | Datastream's five regional `/32`s, authorized on `r6` only |
| `name_prefix` | string | no | `lakebase-anti-demo` | Resource name prefix |
| `installation_id` | string | no | `null` | Stable installation ID for naming; null uses `run_id` |
| `subnet_cidr` | string | no | `10.10.0.0/24` | The one subnet's range |
| `psa_prefix_length` | number | no | `20` | Size of the Private Services Access range (Google picks the address) |
| `nat_address_count` | number | no | `4` | Cloud NAT's static addresses, every one authorized on every instance; a whole number, at least 4, which reserve 16,384 ports apiece for 15 VMs (at most 11 stand at once). The first is the installation's original address, and no count replaces it |
| `rounds` | set(string) | no | `["r2", "r3"]` | Rounds that get an AlloyDB cluster, among `r2`..`r6` |
| `alloydb_cpu_count` | number | no | `2` | vCPUs of every primary (N2; 2 is 16 GiB) |
| `alloydb_database_version` | string | no | `POSTGRES_17` | Database version of every cluster |
| `automated_backup_start_hour_utc` | number | no | `23` | Daily automated backup hour (UTC, exact hour); the installer sets the next hour ahead |
| `alloydb_password` | string | yes | none | Ephemeral, sensitive: the `postgres` password, write-only into the clusters and Secret Manager; pass as `TF_VAR_alloydb_password` or `-var`, never in a file |
| `alloydb_password_version` | number | no | `1` | Bump to rotate: the clusters' initial user is updated and a new secret version written |
| `round5_runner_count` | number | no | `0` | Round 5 runner VMs: 0 until the lane is built, then 2 |
| `runner_machine_type` | string | no | `c3-highcpu-8` | 8 vCPU / 16 GiB; `n2-highcpu-8` when a zone has no C3 left |
| `runner_image` | string | no | Ubuntu 24.04 LTS family | Runner boot image |
| `runner_startup_script` | string | no | `null` | The resident watcher; null leaves the key unset for the installer |
| `storage_credential_service_account` | string | yes | none | Databricks-generated account of the Unity Catalog storage credential |
| `service_credential_service_account` | string | yes | none | Databricks-generated account of the service credential: the App's identity |
| `manage_iam_bindings` | bool | no | `true` | Create the IAM bindings; false outputs `pending_iam_bindings` |

## What Is NOT in Terraform

- **The project and its APIs**: pre-existing; the installer's preflight checks that AlloyDB,
  Compute, Service Networking, Cloud Storage, Secret Manager, Pub/Sub, Datastream, Dataproc, Cloud
  Asset, IAM, Cloud Resource Manager and Service Usage are enabled, and enables any that are off
  when the operator may
- **The two Databricks-generated accounts**: the installer creates the Unity Catalog storage
  credential and service credential first, then passes their emails in; the bindings land in the
  same plan
- **Datastream**: no standing resource here. The installer creates the AlloyDB source profile, the
  Cloud Storage destination profile and the paused stream for Round 6
  (`server/gcp_lanes_setup.py`), and grants the Datastream service agent its bucket roles then
  (the agent exists only once the API has been used). What Terraform does carry for it is
  `datastream_cidrs`: the installer reads Datastream's regional addresses from the API
  (`locations.fetchStaticIps`) and writes them into the generation's variables, with `rounds`
  widened to `r2`, `r3`, `r4`, `r5` and `r6` and `round5_runner_count` set to 2, before the apply
  that stands the lanes' clusters and Round 5's runners
- **Dataproc**: no standing resource. A Serverless Spark batch is submitted per bout and leaves
  nothing behind; the job files and the PostgreSQL JDBC driver live in the bucket (`spark_jobs`,
  `spark_jars`), and each batch fetches Delta from Maven as it starts
- **Restored clusters**: Rounds 2 and 3 restore into this network and range per bout and delete by
  deterministic name; cleanup lists any survivor
- **The runner secrets' versions, the harness archive and the startup script's contents**: the
  installer's, at seal time
- **The runner `postgres` password's rotation through the AlloyDB Users API**: not needed; the
  cluster's write-only initial user is the path
- **Dead-letter topics** for the Pub/Sub subscriptions (SQS's `maxReceiveCount` 3 and Service Bus's
  `max_delivery_count` 3): deferred; they need the Pub/Sub service agent's grants
- **An operator door** (IAP SSH): the install does not need it; the runners are driven through
  metadata and guest attributes
- **Lakebase projects, Unity Catalog objects, the secret scope, the App**: all the installer's

## Passwords

The `postgres` password of every cluster stays out of Terraform state. It reaches AlloyDB through
the cluster's write-only `initial_user.password_wo` and Secret Manager through the version's
write-only `secret_data_wo` (Terraform 1.11 or later), from one ephemeral variable,
`alloydb_password`, that never enters plan or state. Bump `alloydb_password_version` to rotate
both. The runners' DSN secrets are created empty; the installer adds their versions.

## IAM Bindings

When `manage_iam_bindings = true` (default), one `google_*_iam_member` per line:

The App (the service credential's account):
- Project: `roles/alloydb.admin`, `roles/compute.instanceAdmin.v1`, `roles/dataproc.editor`,
  `roles/datastream.admin`, `roles/cloudasset.viewer`, `roles/serviceusage.serviceUsageConsumer`,
  and the installation's own address-labels role (get, list and `setLabels` on regional and
  global addresses, for the NAT and Private Services Access addresses' lease labels; the predefined
  roles that carry `setLabels` there would also let it create and delete addresses)
- The bucket: `roles/storage.admin` (objects for every lane, and the bucket's own labels for the
  lease, which `objectAdmin` cannot touch)
- The three secrets: `roles/secretmanager.secretAccessor`, `roles/secretmanager.secretVersionAdder`,
  and the installation's own secret-labels role (`secretmanager.secrets.get` and
  `secretmanager.secrets.update`, for each secret's lease labels; the predefined role that carries
  `secrets.update`, `roles/secretmanager.admin`, would also let it delete the secret and set its IAM
  policy), all on the secrets, not the project
- Both topics and both subscriptions: `roles/pubsub.editor` (publish and pull on either lane, the
  presence check's reads, and their lease labels)
- The Spark account and the runner account: `roles/iam.serviceAccountUser` (a batch runs as the
  Spark account only for a caller allowed to act as it; a metadata write on a VM that runs as an
  account needs the same)

The storage credential's account:
- The bucket: `roles/storage.legacyBucketReader`, `roles/storage.objectAdmin`

The runner account:
- The bucket: `roles/storage.objectViewer`
- The password secret and both control secrets: `roles/secretmanager.secretAccessor`
- Both topics: `roles/pubsub.publisher`; both subscriptions: `roles/pubsub.subscriber`

The Spark account:
- Project: `roles/dataproc.worker`
- The bucket: `roles/storage.objectAdmin`
- The password secret: `roles/secretmanager.secretAccessor`

When `manage_iam_bindings = false`, Terraform outputs every binding (scope, resource, role, member)
in `pending_iam_bindings`, and an administrator makes them, for example:

```bash
gcloud projects add-iam-policy-binding <project> --member <member> --role roles/alloydb.admin
gcloud storage buckets add-iam-policy-binding gs://<bucket> --member <member> --role roles/storage.objectViewer
```

The operator who runs the apply needs, besides the right to create every resource here,
`serviceusage.services.use` on the project (every request names it as its quota project) and
`iam.serviceAccounts.actAs` on the runner account (to create a VM that runs as it). The
installer's preflight tests those and the rest the install and its removal need in one call;
`docs/GCP.md` lists every permission it tests.

## Labels

Every resource that takes labels carries:
- `anti-demo-run-id`: run ID
- `owner`: the owner email, label-encoded (`operator@example.com` is written
  `operator_at_example_com`; the `owner_label` output states the value)
- `managed-by`: `terraform`
- `expires-at`: the lease, as seconds since the epoch (a label value cannot hold RFC 3339's
  colons). `server/gcp_lease.py` reads it using `server/gcp_manifest.py` and moves it forward
  while the installation is in use
- each of `policy_labels`, as given, and the `lease_date_label`, if set, holding the lease's date

Round-scoped resources add `anti-demo-round` (`r2`..`r6`), runner-scoped ones `anti-demo-runner`
(`runner-0`, `runner-1`), the bucket and the password's secret `anti-demo-purpose`.
`policy_labels` cannot redefine any of these. Keys and values must be label-safe (lowercase letters, digits, `_`, `-`).

Labeled: the clusters and their automated backups, the instances, the bucket, the addresses (Cloud
NAT's and the Private Services Access range), the secrets, the topics, the subscriptions, the runner
VMs. Not labeled, because Google offers no labels there: the network, subnet, firewall rule,
router, NAT, peering and service accounts; inventory finds them by the installation's name prefix.

The AlloyDB instances and the clusters' automated backups carry no lease labels (`expires-at`, the
`lease_date_label`). An instance cannot outlive its cluster, so the cluster's lease covers it, and
an instance's label update is an operation of about two minutes that would hold the instance. So
the app moves AlloyDB's lease on the clusters alone, and leaves even those alone while a bout is
armed, running or cleaning up.

Labels are written at creation and never reconciled after (`ignore_changes = [labels]`), so a
moved lease is not drift.

## Outputs

Consumed by name by the installer:

| Output | What it holds |
| --- | --- |
| `project`, `region`, `zone` | As given |
| `network` | `name`, `id`, `self_link` of the VPC |
| `subnet` | `name`, `id`, `self_link`, `region`, `cidr`, `gateway` |
| `psa_range` | `name` (the `allocated_ip_range` a restored cluster names), `address`, `prefix_length`, `cidr` |
| `nat_address` | Cloud NAT's first address, the one the installer seals, already authorized on every instance |
| `nat_addresses` | Every Cloud NAT address in order, `nat_address` first, each already authorized on every instance |
| `nat` | `router`, `name`, `address_name` and `address` (the first address), `address_names` and `addresses` (every address, in order) |
| `alloydb_clusters` | By round: `cluster_id`, `cluster` (full name), `instance_id`, `instance` (full name), `private_ip`, `public_ip`, `port` 5432, `pooler_port` 6432, `admin_login`, `database_version`, `cpu_count`, `zone` (the `zone` given, not the primary's), `database_flags`, `authorized_networks` |
| `alloydb_rounds` | The rounds that have a cluster |
| `bucket` | `name`, `url`, `location`, `prefixes` |
| `bucket_prefixes` | The prefix convention by purpose |
| `service_accounts` | `runner` and `spark` (`email`, `name`, `unique_id`, `member`), `app` and `storage_credential` (`email`, `member`) |
| `secrets` | `alloydb_password` (`secret_id`, `name`, `version`), `runner_control` by runner (`secret_id`, `name`) |
| `round5_control` | By runner: `topic`, `topic_id`, `subscription`, `subscription_id` |
| `round5_runners` | By runner: `name`, `id`, `instance_id`, `zone`, `machine_type`, `private_ip`, `self_link`, `service_account`; empty at count 0 |
| `round5_runner_egress_ip` | Cloud NAT's first address (the Azure root's output of the same name), which Round 5's seal digests |
| `round5_runner_egress_ips` | Every address the runners leave by, in order, `round5_runner_egress_ip` first |
| `labels` | `required` (the full set with the lease), `owner_label`, `expires_at`, `lease_date`, `lease_date_label` |
| `owner_label` | The encoded owner |
| `pending_iam_bindings` | The bindings to make by hand when `manage_iam_bindings = false`; empty otherwise |
| `installation_summary` | `project`, `region`, `zone`, `network`, `bucket`, `database_rounds`, `runner_count`, `managed_by` |

## Usage

Authentication is Application Default Credentials (`gcloud auth application-default login`), never
a key file. State lives beside the manifest in the generation directory.

```bash
cd infra/gcp
terraform init -backend-config=path=<generation-directory>/terraform.tfstate
terraform fmt -recursive
terraform validate
TF_VAR_alloydb_password=... terraform plan -var-file=<tfvars-file>
TF_VAR_alloydb_password=... terraform apply -var-file=<tfvars-file>
```

On destroy the clusters go before the peering. If a restored copy the cleanup missed still holds
the peering, the connection's `REMOVE_PEERING` policy drops the peering so the network can go, and
the copy is left for the inventory to find by label.

## Testing

```bash
cd infra/gcp
terraform fmt -check -recursive   # Must pass
terraform init -backend=false -input=false
terraform validate                # Must pass; all resources must be valid
```

`terraform validate` takes no variables. To exercise every validation and derived name against
`example.tfvars` without credentials, copy `variables.tf`, `locals.tf` and `example.tfvars` into
an empty directory beside a file that outputs the locals, and run
`TF_VAR_alloydb_password=<any 16+ characters> terraform plan -var-file=example.tfvars` there: no
provider is configured, so nothing is contacted.
