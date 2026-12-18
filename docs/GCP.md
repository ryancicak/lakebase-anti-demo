# The Google Cloud edition

The same six rounds, raced on Google Cloud: Lakebase on a Databricks workspace on Google Cloud
against **AlloyDB for PostgreSQL**, with Google's own integrations wherever a round moves data. An
installation is AWS, Azure or Google Cloud for life. The Google Cloud edition takes no AWS or Azure
account, key, CLI or API anywhere, and no Google key: `./bootstrap.sh` refuses an AWS or Azure value
in its inputs. The Azure edition is [docs/AZURE.md](AZURE.md).

| Round | AlloyDB's lane |
| --- | --- |
| 1 · Wake an idle app | AlloyDB has no automatic scale-to-zero: an instance stops and starts by its activation policy, an operator's command. So its lane is checked before the bell and Lakebase is timed alone (RDS's rule). No cluster stands for it. |
| 2 · Change a schema safely | A point-in-time restore of the round's own cluster to a new cluster, then a primary instance for the copy with the source's shape and flags and the sealed authorized networks, then the identical migration and transaction. Both steps are on AlloyDB's clock. |
| 3 · Recover a deleted order | A point-in-time restore to the agreed recovery point, then the copy's primary, then the exact read. |
| 4 · Move lakehouse data into an app | A Serverless for Apache Spark batch, cold at the bell, reads the Delta change from the installation's own bucket and upserts it into the round's cluster. |
| 5 · Ready a pooled path | The round's instance's managed connection pooling, switched on at the bell: AlloyDB's timed setup is one instance update (the pool on and its client limit raised to 10,100), then the gate on its port 6432, run from the lane's runner. Then each lane's runner VM opens and holds exactly 10,000 clients, Lakebase's on its pooled endpoint, with AWS's runner harness byte for byte. |
| 6 · Move app data into the lakehouse | A Datastream stream, paused between bouts and resumed at the bell, captures the checkout from the round's cluster into the bucket, and a Spark batch, cold at the bell, merges it into a Delta table that Unity Catalog reads as an external table. |

## What you need

- **Tools:** `uv`, Node.js and `npm`, the Databricks CLI, the Google Cloud CLI (`gcloud`),
  Terraform 1.12 or newer, `python3` and `jq`. Not the AWS CLI or the Azure CLI.
- **One Google account, signed in twice as the same person:** `gcloud auth login`, the installer's
  Google identity, and `gcloud auth application-default login`, the credentials Terraform uses. No
  service-account key is used anywhere.
- **A dedicated, ACTIVE Google Cloud project for this demo.** Do not install alongside production
  or unrelated workloads. The App's service account has project-wide AlloyDB Admin, Compute
  Instance Admin, Dataproc Editor and Datastream Admin roles. Run labels limit what the demo
  tries to change, not what IAM permits. The installer neither creates nor deletes the project
  and cannot verify that it is dedicated. In it:
  - **The APIs:** AlloyDB, Compute Engine, Service Networking, Cloud Storage, Secret Manager,
    Pub/Sub, Datastream, Dataproc, Cloud Asset, IAM, Cloud Resource Manager and Service Usage. The
    installer enables any that are off when the account may; otherwise it names the
    `gcloud services enable` line for a project owner.
  - **The permissions.** The preflight tests these in one call, before anything is built, so an
    operator who couldn't finish the install or its removal stops there. One permission stands
    for each kind of resource, as the roles that grant it grant the rest of that kind's; the
    IAM-policy ones are listed apart, because a role that makes a resource may not set its policy.
    Owner on the project holds them all:
    - AlloyDB: `alloydb.clusters.create` (the clusters, and the copy the restore proof makes),
      `alloydb.instances.create`, and `alloydb.backups.delete`, because a cluster's backups outlive
      it and removal deletes them;
    - Compute Engine: `compute.networks.create`, `compute.subnetworks.create`,
      `compute.firewalls.create`, `compute.routers.create`, `compute.addresses.create`,
      `compute.globalAddresses.create` and `compute.instances.create`;
    - Service Networking: `servicenetworking.services.addPeering`;
    - Cloud Storage: `storage.buckets.create`. The installer also writes objects into its bucket
      and reads and sets the bucket's IAM policy, which no test on the project can confirm: Owner
      and Editor hold those rights through a new bucket's own policy, not on the project, and
      `roles/storage.admin` holds them on the project;
    - IAM: `iam.serviceAccounts.create`, `iam.serviceAccounts.actAs`,
      `iam.serviceAccounts.getIamPolicy` and `iam.serviceAccounts.setIamPolicy`, and for the
      installation's two custom roles `iam.roles.create`, `iam.roles.get`, `iam.roles.update` and
      `iam.roles.delete`;
    - the project's own IAM policy: `resourcemanager.projects.getIamPolicy` and
      `resourcemanager.projects.setIamPolicy`;
    - Secret Manager: `secretmanager.secrets.create`, `secretmanager.secrets.getIamPolicy`,
      `secretmanager.secrets.setIamPolicy`, `secretmanager.versions.add` and
      `secretmanager.versions.access`;
    - Pub/Sub: `pubsub.topics.create`, `pubsub.topics.getIamPolicy`,
      `pubsub.topics.setIamPolicy`, `pubsub.subscriptions.create`,
      `pubsub.subscriptions.getIamPolicy` and `pubsub.subscriptions.setIamPolicy`;
    - Datastream: `datastream.connectionProfiles.create` and `datastream.streams.create`;
    - Dataproc: `dataproc.batches.create`, and `dataproc.batches.delete` for removal, which deletes
      each batch's record;
    - Service Usage: `serviceusage.services.enable`, to turn on an API that is off, and
      `serviceusage.services.use`, because Terraform names the project as every request's quota
      project;
    - Cloud Asset: `cloudasset.assets.searchAllResources`, for the inventory and removal's proof.
  - **Room for seven AlloyDB clusters in the workspace's region:** five stand, and Rounds 2 and 3
    each restore one more during a bout. The preflight counts the clusters already in the region
    against AlloyDB's default quota of ten.
- **A Databricks workspace on Google Cloud in `us-central1`, `us-east4` or `us-west1`,** the regions
  where Lakebase, AlloyDB and Datastream all run, with:
  - Lakebase available in the region. The preflight proves it by making one Lakebase project, which
    it deletes, and reads the region from that project's endpoint: the region is never a setting;
  - a Unity Catalog metastore. The installer makes a storage credential, a service credential,
    external locations and a catalog, so its identity needs `CREATE STORAGE CREDENTIAL`,
    `CREATE SERVICE CREDENTIAL`, `CREATE EXTERNAL LOCATION` and `CREATE CATALOG` on the metastore
    (its owner holds them all);
  - a SQL warehouse, and Databricks Apps;
  - **the Lakebase Change Data Feed preview,** which Round 6's Lakebase lane needs. There is no
    API for it, so the installer can't turn it on. It checks the preview, and when the preview is
    the only thing off, it prints the step (a workspace admin turns on "Lakebase Change Data Feed"
    on the workspace's Previews page: the profile menu at the top right, then Previews) and waits
    for it, checking every 30 seconds for up to two hours, then goes on by itself;
  - a Databricks CLI profile that reaches it, made with `databricks auth login`. Its identity's
    name must be at most 63 bytes, because Lakebase names a Postgres role after the creating
    identity and Postgres stops a name there. A user or a Databricks service principal fits; a
    long service-account email may not.

## The inputs

`.env.bootstrap`, beside `bootstrap.sh`, copied from `docs/bootstrap.gcp.env.example`. Nothing in it
is a secret:

```dotenv
DATABRICKS_HOST=https://<workspace-id>.<n>.gcp.databricks.com
DATABRICKS_PROFILE=<your CLI profile for that workspace>
DATABRICKS_WAREHOUSE_ID=<a SQL warehouse ID>
GCP_PROJECT=<an existing project ID>
# Optional:
# GCP_ZONE=<region>-b                the Round 5 runners' zone, in the region
# GCP_POLICY_LABELS=name=value,...   labels your project's policy requires on every resource
# GCP_LEASE_DATE_LABEL=<label name>  a label the policy reads as a date, moved with the lease
# ANTI_DEMO_OWNER=<email>            the owner on every label; unset, your Databricks user
# ANTI_DEMO_OPERATOR_IP=<IPv4>       authorized on every AlloyDB instance; unset, detected
# DATABRICKS_APP_NAME=lakebase-anti-demo
```

The edition comes from the host: a `gcp.databricks.com` workspace is the Google Cloud edition. The
region is the workspace's Lakebase region. `GCP_ZONE` unset takes the region's zone `b`, and the
zone is sealed with the installation the first time it runs.

## One command

```bash
./bootstrap.sh --apply --deploy-app --yes
```

Use that same command with the original checkout and `.env.bootstrap` to resume an incomplete
install. The wrapper loads the settings for `./antidemo gcp-setup` and checks for Terraform
1.12 or newer before provisioning. After a transient error the installer retries up to twice.
It asks no question: once both preflights pass, it builds.
State, Terraform's variables, the clusters' admin password and the App's record
are kept in `.anti-demo-gcp/`, which is gitignored. In order, it:

1. **Checks the workspace and the project** ([What you need](#what-you-need)). Nothing is built
   until every check passes, apart from the one Lakebase project the region check makes and
   deletes. If the Change Data Feed preview is the only thing off, it prints the step that turns
   it on and waits for it, then goes on.
2. **Seals the installation's identity:** its run and installation IDs, region and zone, the
   signed-in `gcloud` account, the Databricks user, the region's published Databricks egress, and the hour of the
   clusters' first automated backup. A later run must match the original Databricks profile,
   user, warehouse and Google project. Omit the App name to reuse the one in `app.json`;
   a conflicting name or service principal stops setup.
3. **Makes the two Unity Catalog credentials** first, a storage credential and the App's service
   credential, because Terraform grants roles to the service accounts Databricks generates for
   them.
4. **Applies `infra/gcp`** ([what it creates](#what-it-creates-in-the-project)), with the AlloyDB
   clusters for Rounds 2 and 3. A run that stops only because Google refused part of it for the
   moment is applied again for just what it missed.
5. **Builds Lakebase's seven projects** (six rounds and coordination), **seeds the identical
   schema** on Lakebase and on Rounds 2 and 3's clusters, and waits for Round 1's Lakebase endpoint
   to scale to zero. Each later cluster gets the same schema when its lane is built.
6. **Makes the installation's Unity Catalog objects**, all on its own bucket, and **the App**.
7. **Seals Round 4's synced table and Round 6's change feed.** Round 4's Delta source is an external
   table in the bucket.
8. **Applies `infra/gcp` again** for the remaining lanes: the clusters for Rounds 4, 5 and 6, the
   two Round 5 runners, and Datastream's regional addresses on Round 6's instance.
9. **Builds each AlloyDB lane and proves it once, cold, before sealing it:**
   - Round 4: the writer role, ledger and view on its cluster, the job file and the PostgreSQL JDBC
     driver in the bucket, and one Spark batch that carries the baseline row into the cluster;
   - Round 6: the source table, a replication role, a publication and a `pgoutput` slot on its
     cluster, Datastream's two connection profiles and its stream, one start and its first file,
     one merge batch into the Delta history, the history registered in Unity Catalog, and the
     stream paused. A failed proof also attempts to pause the stream. A retry can reuse the
     run's Avro backfill or a committed Delta write, but must still verify the baseline row
     exactly once. Keep `round6-replication-password` and `round6-backfill.json` with the
     generation. A partial installation with old files but no proof of their origin cannot
     safely reuse them;
   - Round 5: both runners installed through their instance metadata, each lane's database roles,
     the managed pool proved off at rest from the competitor's runner, the bell's pool update
     validated by AlloyDB without running it, and each lane's control secret in Secret Manager. A
     later run reinstalls the runners whenever this tree's runner files differ from the ones they
     run.
10. **Proves a point-in-time restore works** before Rounds 2 and 3 are offered. A new cluster has
    no point to restore to until its first automated backup has run, so the installer schedules
    that backup for the next whole hour, restores a copy of Round 2's cluster until one works, and
    confirms the proof cluster is gone before recording success. This can wait up to about
    an hour and a quarter after the install begins.
11. **Deploys the App** with `app.gcp.yaml`, which binds no AWS or Azure setting and no Google key,
    and waits for `/readyz` to report both `ring_ready` and `installation_state=verified_present`.

**The App holds no Google secret.** It reaches Google's APIs through a Unity Catalog service
credential, whose Databricks-generated service account holds the roles `infra/gcp` grants it, and
only the App's service principal holds `ACCESS` on that credential. Deploy publishes and binds
only the sealed manifest. The App reads the database login from Google Secret Manager. It is
not copied into the App's environment. An older installation can still have an unused password
entry in its Databricks scope until the scope is removed. Terraform uses write-only arguments
for the database password and does not keep it in state.

## What it creates in the project

`infra/gcp` makes:

- **five AlloyDB clusters,** one for each of Rounds 2 to 6 (Round 1 has none), PostgreSQL 17, with
  continuous backup over a 14-day window and a daily automated backup. Each has one basic (zonal)
  primary of 2 vCPU / 16 GiB, with TLS required and a public address whose authorized networks are
  the operator's `/32`, the region's published Databricks egress and the installation's Cloud NAT
  addresses, and on Round 6's instance Datastream's regional addresses as well. AlloyDB places each
  primary in a zone of the region itself, so Round 5's AlloyDB lane's runner, in `GCP_ZONE`, and
  its primary are in the same region and can be in different zones. Round 6's instance has logical
  decoding on from creation; Round 5's has managed connection pooling off;
- **one VPC** with one subnet (Private Google Access on), a firewall rule that admits only the
  subnet and AlloyDB's private range to themselves and nothing from the internet, a reserved range
  peered for AlloyDB's private addresses (Private Services Access), and a Cloud Router and Cloud NAT
  with four static addresses, the runners' and the Spark batches' one way out. The NAT sets aside
  16,384 ports for each VM as it starts, what Round 5's Lakebase runner grew to on its way to 10,000
  clients, so the ramp has them before the bell;
- **one Cloud Storage bucket,** with uniform access and public access prevented, for Round 4's
  Delta source, Round 6's histories, the change feed's destination, Datastream's files, the runner
  archive, and the Spark job files and JDBC driver;
- **two service accounts,** one attached to the Round 5 runners and one the Spark batches run as,
  and the IAM bindings for them and for the two Databricks-generated accounts. No account has a
  key;
- **Secret Manager secrets:** the clusters' password and one control secret per runner;
- **Pub/Sub:** one topic and one pull subscription per runner, Round 5's control queues;
- **two Compute Engine VMs,** Round 5's runners: `c3-highcpu-8`, Ubuntu 24.04, Shielded VM, and no
  external address. The App drives them through instance metadata and guest attributes, with no SSH
  and no inbound port.

The installer makes Round 6's Datastream connection profiles and stream outside Terraform, and grants
Datastream's service agent its roles on the bucket. Rounds 2 and 3's copies are made during a bout
and deleted after it by their deterministic names. Every resource that takes labels carries the
run's ID, its owner, `managed-by`, the lease below, and your `GCP_POLICY_LABELS`; the network's pieces
take no labels, and removal finds them by name.

## What each round's AlloyDB lane discloses

- **Round 1 is one corner.** AlloyDB has no automatic scale-to-zero and no wake on connect: an
  instance stopped by its activation policy comes back only on an operator's command. The round
  checks AlloyDB's lane before the bell, times Lakebase alone, and makes no compute comparison.
- **TLS to AlloyDB is `sslmode=require`.** This edition was built when AlloyDB's direct and pooled
  ports presented a placeholder certificate (`CN=unused`) that no root and no host name could
  verify, and Google documented `sslmode=require` as the only mode for a direct connection. Since
  2026-12-09 a new instance's direct port presents a certificate that chains to its cluster's
  root CA, and this edition does not verify it yet. So every direct connection to
  AlloyDB encrypts without authenticating the server: the installer's, the App's, the Round 4
  batch's, and the competitor lane's Round 5 gate and clients. Round 5's card says so. The App's
  connections accept only SCRAM authentication, so its password never crosses in a form an
  impostor at the address could replay. Round 5's harness stays as AWS seals it: the runner's
  Google shim sets `sslmode=require` for the competitor's addresses alone, and the Lakebase lane
  keeps `verify-full` against the public roots. AlloyDB's managed pool asks each client for its
  password inside that channel, and the competitor lane's gate and clients send it; the Lakebase
  lane's clients stay on `verify-full`. Datastream is the exception: its connection profile
  verifies the instance's certificate, against the placeholder itself where the port still
  presents that, and against the cluster's root CA otherwise; the installer picks at install.
- **Rounds 2 and 3: two operations, both on the clock.** AlloyDB restores a cluster to a new
  cluster, and a cluster serves nothing until it has a primary instance, so the lane creates one,
  2 vCPU / 16 GiB basic like its source. AlloyDB publishes no latest restorable time, so the restore
  request is the eligibility test. Round 2 asks for a point five seconds old and, when AlloyDB
  refuses it, steps back twice as far each time, at most six times. Round 3 restores to the agreed
  recovery point, to the millisecond, and asks for that same point again until AlloyDB can serve
  it: moving it would change what the round proves.
- **Round 4: a cold Serverless Spark batch.** The bell submits one batch, which reads the Delta
  version the bell committed straight from the bucket, around Unity Catalog's permissions, lineage
  and audit, stages it in AlloyDB and runs a guarded upsert. The supported routes for an outside
  engine (credential vending, Iceberg REST, Delta Sharing) would each put Databricks back in the
  lane. Nothing stands between bouts: the job file and the JDBC driver live in the bucket, the batch
  fetches the Delta packages as it starts, and its whole cold start is on AlloyDB's clock.
  Serverless Spark can't reach AlloyDB's private range, so the batch reaches the instance's public
  address through the installation's Cloud NAT. Round 4's source is an external Delta table made
  for the batch's open-source Delta reader: classic checkpoints, no optimized writes or
  auto-compaction, and none of the reader features that reader can't read.
- **Round 5: one timed update, and a gate run from a runner.** The pool is off at rest and proved
  off before the bell. The bell's one instance update turns it on and raises its client limit to
  10,100 in the same call; Azure's needed two parameter changes. The pool answers on the instance's
  private address alone, and the App has no route there. So the gate (one exact transaction
  committed through the pool) runs on the competitor lane's runner. That probe closes and is
  not one of the 10,000 clients. The runner releases those clients only after the probe commits,
  AlloyDB's operation succeeds and the instance confirms the configured limit. The reply's
  round trip, including any throttling, is on AlloyDB's clock. The App paces guest-attribute
  reads per VM and accepts only the current request's reply. Each
  lane owns a distinct `c3-highcpu-8` runner. AlloyDB's smallest production primary has
  16 GiB, four times Lakebase's memory. Direct connections, a self-managed PgBouncer, the AlloyDB Auth
  Proxy and application pooling were not compared.
- **Round 5: Lakebase's endpoint is held awake from the arm.** Round 5's Lakebase endpoint scales to
  zero 60 seconds after its last query. On Google, pooled clients and queries through its pooled
  host don't count as activity for that timer; only queries on its direct host do. Left alone, the
  endpoint could suspend mid-ramp and cut every pooled client the lane held. So the arm wakes it,
  untimed, and keeps one connection open to its direct host, with a `SELECT 1` every 15 seconds,
  until the bout's cleanup lets it go or 30 minutes pass. Both databases start warm. The hold
  connection is separate from the measured pooled clients. The runner's wait for Lakebase to answer before a lane rung
  30 seconds or more after its arm lets its clients go, which AWS and Azure have
  ([ROUND5_10K_PROTOCOL.md](ROUND5_10K_PROTOCOL.md#lakebase-lane)), is switched off here because of
  this hold. The installer also fixes the endpoint at 2 CU, its minimum equal to its maximum, rather
  than letting it scale up from 0.5 CU, so its compute does not resize under the ramp. It still
  scales to zero when idle.
- **Round 5: a login answered with an internal error is tried again.** In the edition's first
  sixteen full Round 5 bouts, Lakebase's pooled endpoint twice answered one login with an internal
  error (SQLSTATE `XX000`), once while the endpoint was scaling up and once with it already fixed
  at that size, and each time that one login failed the bout. So on Google Cloud the runner
  retries such a login in its slot like a refused one, on both lanes and inside the lane's 100
  retried logins, and each retry is counted in the bout's evidence. The harness itself is the AWS
  edition's, unchanged: the runner's Google shim adds that code to the logins it retries, in its
  own process.
- **Round 5: a login that times out is tried again.** The harness gives each login 20 seconds from
  the moment its connection is made and does not retry one that runs out of them. In the edition's
  first 75 or so full Round 5 bouts, one login ran out of that time, and that one login failed the
  bout. So on Google Cloud the runner retries such a login in its slot like a refused one, on a new
  connection, on both lanes and inside the lane's 100 retried logins, and each retry is counted in
  the bout's evidence. The harness and its 20 seconds are the AWS edition's, unchanged: the
  runner's Google shim adds a login that times out to the logins it retries, in its own process.
- **Round 6: Datastream plus a Spark merge, both cold at the bell.** Google has log-based change
  capture for PostgreSQL, so the AlloyDB lane uses it: Datastream reads the round's cluster's
  logical replication slot through a publication, both owned by a replication role because
  AlloyDB's `postgres` is not a superuser, and writes each change as a file in the bucket. A Spark
  batch merges the files into a Delta table that Unity Catalog reads as an external table. The
  stream, its two connection profiles, the publication and the slot are installed once and
  standing; the stream is paused between bouts. The bell requests resume and immediately submits
  the batch, without waiting for the stream's first file. AlloyDB's clock contains both starts.
  Lakebase's change feed is built into the database and
  always on, so its side has nothing to start. Each history keeps its own shape: Lakebase's feed
  writes a change type and LSN, and the AlloyDB lane writes the order as Datastream captured it.
  The claim is the order's delivery, not identical tables.
- **One opponent.** The edition offers AlloyDB for PostgreSQL alone, and every bout is two lanes in
  the workspace's region.

## Upgrades and retries

Run the [one command](#one-command) from the original Git checkout. Use Terraform 1.12
or newer. Do not rename the App, reuse another installation's state or use the AWS
`--deploy-only` path. Sign in as the original Google operator and use the same
Databricks profile, project and warehouse. Keep the original owner, name prefix and
NAT address count. Setup checks a saved plan before applying it and refuses deletes
and replacements. Resolve a mismatch against the original records before retrying.

When the runner files change, wait for all bouts and cleanup to finish. The App's
background preflights share a metadata channel with setup even while the board is idle.
Setup takes the six round leases and the Round 5 cleanup lease, stops App compute, and
waits for exclusive access to the warmer. It checks the VM identities before replacing
the runners. Databricks requires running compute to deploy, so setup starts it again
before changing the App's resource bindings. A redeploy with current runners and no
pending upgrade does not stop compute first.

Finish the original setup before upgrading. A runner refresh requires the existing
Round 4 and 6 seals, a compatible external source and the recorded restore proof.
It does not reset other lanes or reissue their Unity Catalog grants.

An interrupted upgrade may leave compute stopped. Keep `.anti-demo-gcp/` intact and
rerun the same command when the reported problem is resolved. `runner-refresh.json`
records a pending cutover even if the new runner seal is already on disk. It stays
pending until the replacement reports Round 5 ready.
`app-source.json` records the files the installer owns in the workspace. The first
upgrade from v1.4.0 verifies the old files against the active deployment snapshot.
An edited file, different service principal or ambiguous resource lookup requires
operator verification. Do not remove the records to bypass a refusal.

After a restart, **READY means a new card can be prepared**. It is not proof that
background work has stopped. Prepare can finish recovery left by an interruption.
Before leaving a test installation, verify that the managed sync pipeline is idle,
Datastream is paused, the managed pool is off and no temporary copy or Spark batch
is active. See the [Google Cloud release checks](RELEASING.md#3-the-one-command).

## What it costs

Standing Google Cloud resources, at the list rates the app records (Google's on-demand list for
`us-central1`, the same in `us-west1`, read on 2026-11-09, and for the runners and their disks on
2026-11-11). This is arithmetic, not a bill:

| What stands | Per day |
| --- | ---: |
| Five AlloyDB primaries for Rounds 2 to 6 (2 vCPU / 16 GiB basic) | $37.36 |
| Their storage, at the 10 GiB a cluster the app assumes | $0.49 |
| Round 5's two runners (`c3-highcpu-8`) | $16.33 |
| Their boot disks, 20 GiB of `pd-balanced` each | $0.13 |
| Cloud NAT for the two runners, and its four addresses | $0.55 |
| **Google Cloud resources the app prices** | **≈ $54.86** |

- The runners stand all day once Round 5's lane is built, like the primaries. Secret Manager,
  Pub/Sub and the bucket aren't priced.
- AlloyDB has no automatic idle pause, so every primary bills around the clock.
- The Databricks side comes on top: Lakebase, the App, and the SQL warehouse while it runs, at your
  workspace's own list prices, which this edition's cost receipt doesn't read.
- During a bout: a Round 2 or 3 copy bills at its primary's rate, about $0.31 an hour, for the
  minutes it stands; a Round 4 or 6 Spark batch bills $0.060 per DCU-hour while it runs; and
  Datastream bills $2.00 per GiB of change data it processes, where a bout's change is one
  checkout.
- [docs/PRICING.md](PRICING.md#the-google-cloud-editions-rates) lists each rate and its source.

## The lease

Every labeled resource `infra/gcp` makes carries an `expires-at` label, and that label is a lease:
it starts 72 hours out, and the App moves it forward while anyone uses the installation, so you never
renew anything by hand. A label value can't hold RFC 3339's colons, so on Google the lease is written
as seconds since the epoch. With `GCP_LEASE_DATE_LABEL` set, that label carries the lease's date
(YYYY-MM-DD) and moves with it, never backwards. Rounds 2 and 3's copies carry their own expiry and
are left as they are. Nothing in this project deletes anything when a lease lapses: removal is
`gcp-cleanup`, the one path that proves the whole installation gone.

## Removing it

```bash
./antidemo gcp-cleanup        # lists what is there; removes nothing
./antidemo gcp-cleanup --yes  # removes it, then proves ALL GONE
```

It removes, in this order:
- the App and its source, first, so nothing can start a bout while the rest goes;
- Rounds 2 and 3's copies, which hold the network's private peering;
- Rounds 4 and 6's movers, which Terraform never made: any of the run's Spark batches still
  running, and Round 6's stream (paused, then deleted) and its two connection profiles;
- Round 6's change feed and schemas, and Round 4's synced table, pipeline and schemas, while the
  bucket stands: Round 6's cleanup first checks the round's seal, and that check reads Round 6's
  history from the bucket;
- `infra/gcp`, while the Databricks-generated accounts its IAM bindings name still exist;
- the run's AlloyDB backups, including unlabeled continuous backups of clusters created by
  an interrupted lane apply before they were written to the manifest;
- the seven Lakebase projects;
- the Unity Catalog objects: the catalog, the external locations and both credentials;
- the secret scope.

It then proves ALL GONE: nothing in the project carries the run's ID or one of its sealed names, no
IAM binding names its service accounts, and no Databricks object named for it survives, allowing up
to five minutes for Cloud Asset's index to catch up. Only then does it archive `.anti-demo-gcp/`, as
`.anti-demo-gcp.removed-<time>`; the record is never deleted. The project stays: it was never the
installation's. Cleanup checks Round 4's pipeline, repair job and notebook folder even when
the Lakebase project is already absent. Unsealed objects and ownership conflicts require
operator verification; an inconclusive read is not proof of deletion.

- **It needs no settings exported.** It removes the installation sealed in `.anti-demo-gcp/`, with
  the project and profile that installation sealed. It works as the signed-in operator, so both
  `gcloud` sign-ins must still be current.
- **It can be run again.** A removal that stopped part way picks up where it left off: what an
  earlier run removed is skipped. The exception is Round 6: its cleanup refuses a seal it can no
  longer verify, which a removal that stopped after Round 6's cleanup leaves, and the refusal names
  the way past it, `./antidemo gcp-cleanup --yes --force-round6 <run ID>`. That overrides that one
  check alone, prints everything it will destroy first, and records the override in the
  installation's record; without `--yes` it prints the list and removes nothing.
- **It removes an installation whose install stopped before it finished**, even one that stopped
  before its first `terraform apply` completed and so has no manifest yet: it then removes what
  Terraform's state and the run's record in `.anti-demo-gcp/` name. Older provision records
  without a profile or project may still need the original `.env.bootstrap` file.

## Troubleshooting

Resuming an incomplete install is different from repairing resources lost after setup. The
installer can skip completed apply and seeding steps. If `/readyz` reports `verified_missing`,
check the affected rounds against the original manifest and Terraform state before retrying.
An `unverified` read is not evidence that any resource is gone.

The preflight prints one line per check, `OK` or `FAIL`, and names the remedy for failures.
Once every other check passes, a confirmed off Change Data Feed preview produces a `WAIT`;
the run continues when the preview is on. An unreadable preview check stops setup. The remedies:

| Check | What to do |
| --- | --- |
| `identity length` | Run the installer as a user or a Databricks service principal, or as a service account whose email is at most 63 bytes. |
| `Lakebase region` | Lakebase must be able to create a project in the workspace's region: ask Databricks to enable Lakebase for the workspace, or install on a workspace in a region it serves. If the probe's endpoint named no region, check that the workspace is a Google Cloud workspace. |
| `region` | Install on a workspace whose Lakebase region is `us-central1`, `us-east4` or `us-west1`. |
| `SQL warehouse` | Set `DATABRICKS_WAREHOUSE_ID` to a SQL warehouse this identity can use; Rounds 4 and 6 read through it. |
| `Databricks Apps` | Databricks Apps must be available to this identity on the workspace. |
| `Unity Catalog privileges` | Have a metastore admin run the `GRANT ... ON METASTORE` lines the remedy prints. |
| `Lakebase Change Data Feed preview` | A workspace admin turns on "Lakebase Change Data Feed" on the workspace's Previews page (the profile menu at the top right, then Previews). The installer is waiting and goes on by itself within 30 seconds. If the preview is still off after two hours, the run stops: turn it on, then run the same command again. |
| `gcloud sign-in` | Run `gcloud auth login` as the operator who installs. |
| `Application Default Credentials` | Run `gcloud auth application-default login` as the same operator. |
| `project` | Set `GCP_PROJECT` to an ACTIVE project this operator can read (Viewer at least). |
| `APIs` | Have a project owner run the `gcloud services enable` line the remedy prints. |
| `IAM permissions` | Grant the operator roles on the project that hold every permission [What you need](#what-you-need) lists (Owner holds them all), then try again. |
| `AlloyDB clusters` | Request more AlloyDB clusters in the region (the console's Quotas page), delete clusters the project no longer needs, or install in another region. |
| `zone` | Set `GCP_ZONE` to a zone of the region, such as its zone `b`, or leave it unset. |
| `labels` | Labels are lowercase letters, digits, `_` and `-`, at most 63 characters, keys starting with a letter, and none may be one of the installation's own; fix `GCP_POLICY_LABELS` or `GCP_LEASE_DATE_LABEL`. |

Later in the run:

| It says | What to do |
| --- | --- |
| `a GCP installation takes no AWS or Azure setting: remove <name> from <file>` | Remove that line from the env file. |
| `the GCP edition installs with --apply` | Run `./bootstrap.sh --apply --deploy-app --yes`. |
| `WAIT  Google refused part of the apply for the moment` | Nothing: it applies again for only what the last attempt missed, up to three attempts. |
| `RESUME the run stopped on a transient error` | Nothing: it resumes by itself, up to twice. |
| `The zone is out of this machine type right now` | Run the same command again later: a zone's capacity comes and goes. The zone is sealed with the installation the first time it runs, so `GCP_ZONE` chooses it only before then; to move to another zone, remove the installation (`./antidemo gcp-cleanup --yes`) and install again with `GCP_ZONE` set. |
| `A quota in this project is full` | The error names the quota: request more in the console's Quotas page. |
| `a Databricks App named <name> already exists and this installation didn't make it` | Set `DATABRICKS_APP_NAME` to another name. |
| `no Maven mirror served the JDBC driver` | Check this machine's egress to `repo1.maven.org` or `storage.googleapis.com`. |
| `no point-in-time restore of <cluster> succeeded within 120 minutes` | The first automated backup must run before a point can be restored: check the cluster's automated backup policy and its backups in the console, then run the same command again. |
| `could not mint a Databricks token to read the App's /readyz` | Run `databricks auth login -p <profile>`, then try again. |
