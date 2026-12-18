# Lakebase: The Anti-Demo

Lakebase: The Anti-Demo is a live, six-round database fight. You can put
[Databricks Lakebase](https://docs.databricks.com/aws/en/oltp/) up against
Aurora Serverless v2 or RDS PostgreSQL on AWS, against Azure Database for
PostgreSQL on Azure, or against AlloyDB for PostgreSQL on Google Cloud.

The app provisions real databases in your accounts, runs the same task through
the same verifier, and shows the result in an 8-bit boxing ring. A failed lane
stays failed on screen.

![The live Anti-Demo title screen](docs/screenshots/live-title-screen.png)

![The six-round fight card](docs/screenshots/fight-card.png)

![The Round 2 verdict screen, with both lanes verified](docs/screenshots/round-2-verdict.png)

## Install

> [!WARNING]
> Installation creates billable cloud resources and public database endpoints.
> Read [Cost and safety](#cost-and-safety) before running `--apply`.

The same six rounds run on more than one cloud, one installation per cloud. Pick
the edition your Databricks workspace is on. The installer tells the editions
apart by the workspace host, so the same clone and the same command serve all of
them.

| Your Databricks workspace | The opponent | Start here | The whole edition |
| --- | --- | --- | --- |
| AWS (`*.cloud.databricks.com`) | Aurora Serverless v2 or RDS PostgreSQL | [Install on AWS](#install-on-aws) | [docs/BOOTSTRAP.md](docs/BOOTSTRAP.md) |
| Azure (`*.azuredatabricks.net`) | Azure Database for PostgreSQL (Flexible Server) | [Install on Azure](#install-on-azure) | [docs/AZURE.md](docs/AZURE.md) |
| Google Cloud (`*.gcp.databricks.com`) | AlloyDB for PostgreSQL | [Install on Google Cloud](#install-on-google-cloud) | [docs/GCP.md](docs/GCP.md) |

### Install on AWS

You need:

- Python 3.12 or newer, `uv`, Node.js, `npm`, Terraform 1.9 or newer, the AWS
  CLI, the Databricks CLI, `psql`, and `jq`
- An AWS Databricks workspace with Lakebase enabled
- A Databricks service principal with OAuth M2M credentials
- A SQL warehouse and a Unity Catalog you can create schemas in
- An AWS region that still has its default VPC — the demo discovers that network
  and cannot be given another one
- **The IAM user pair you put in `.env.bootstrap` must itself hold** permission to
  create RDS, Aurora, EC2, IAM, KMS grants, and Secrets Manager entries. It is
  not enough for the account to allow it or for your console login to have it:
  bootstrap authenticates as that pair and nothing else. An administrator pair
  already qualifies. For a least-privilege operator instead, attach the five
  required operator policies in [`docs/iam/`](docs/iam/README.md) with
  `scripts/attach-operator-policies.sh --user <name>` first — bootstrap cannot
  grant its own permissions, because creating and attaching IAM policies is more
  privilege than the set being granted

Clone the repository and copy the environment template:

```bash
git clone https://github.com/ryancicak/lakebase-anti-demo.git
cd lakebase-anti-demo
cp docs/bootstrap.env.example .env.bootstrap
```

Fill in these five values:

```dotenv
DATABRICKS_HOST=
DATABRICKS_CLIENT_ID=
DATABRICKS_CLIENT_SECRET=
AWS_ACCESS_KEY_ID=
AWS_SECRET_ACCESS_KEY=
```

Use a permanent IAM user pair (the normal 20-character access key ID and
40-character secret, with no session token). Bootstrap asks STS who that pair
belongs to, verifies the AWS account, and seals the exact stable IAM principal
into the shared runtime-role trust automatically. It also derives the region,
workspace, app, warehouse, secret scope, and every resource identifier; none is
a sixth setup value. The one exception is a workspace that already has an
installation of this demo: bootstrap will not take over that one's app, and says
so before creating anything. Give yours its own app with one more line,
`DATABRICKS_APP_NAME=lakebase-anti-demo-2` — see
[a second installation in the same workspace](docs/BOOTSTRAP.md#a-second-installation-in-the-same-workspace).

Check your machine and accounts. This command provisions nothing:

```bash
./bootstrap.sh
```

Then install, and deploy it as a Databricks App:

```bash
./bootstrap.sh --apply --deploy-app
```

That is the whole installation. It prints the expected cost and waits for you to
type `PROVISION`, then `DEPLOY`; add `--yes` to skip both prompts and run
unattended. When it finishes it prints the App URL and verifies that the App
serves all six rounds before claiming success.

### Install on Azure

The same six rounds, with **Azure Database for PostgreSQL** (Flexible Server) in
the ring and Azure's own integrations wherever a round moves data. An Azure
installation takes no AWS account, key, CLI or API anywhere; if an `AWS_*` value
is in `.env.bootstrap`, bootstrap names the line and refuses.

You need:

- `uv`, Node.js, `npm`, the Databricks CLI, the Azure CLI (`az`), Terraform 1.12
  or newer, `python3`, and `jq`. Not the AWS CLI
- An Azure identity, signed in with `az login --tenant <tenant>`, holding
  Contributor and User Access Administrator on the subscription or on an existing
  resource group. The installation never creates or deletes the group
- An Azure Databricks workspace (Premium) in the same region, with a Unity
  Catalog metastore, Lakebase available in that region, a SQL warehouse, and a
  Databricks CLI profile that reaches it. The installer creates Unity Catalog
  storage credentials, external locations, a catalog and a service credential,
  so the profile's identity needs those privileges on the metastore

Clone the repository and copy the Azure template:

```bash
git clone https://github.com/ryancicak/lakebase-anti-demo.git
cd lakebase-anti-demo
cp docs/bootstrap.azure.env.example .env.bootstrap
```

Fill in these seven values. None of them is a secret:

```dotenv
DATABRICKS_HOST=https://adb-<workspace-id>.<n>.azuredatabricks.net
DATABRICKS_PROFILE=
DATABRICKS_WAREHOUSE_ID=
AZURE_TENANT_ID=
AZURE_SUBSCRIPTION_ID=
AZURE_RESOURCE_GROUP=
AZURE_REGION=
```

Then install and deploy in one command. The Azure edition installs with
`--apply`; the preflight-only run above is the AWS path's:

```bash
./bootstrap.sh --apply --deploy-app --yes
```

Bootstrap hands the run to `./antidemo azure-setup`, which resumes from wherever
a stopped run left off. Each round's Azure lane, the optional settings, what it
costs, how to remove it, and how to test it are in
[docs/AZURE.md](docs/AZURE.md).

### Install on Google Cloud

The same six rounds, with **AlloyDB for PostgreSQL** in the ring and Google's
own integrations wherever a round moves data. A Google Cloud installation takes
no AWS or Azure account, key, CLI or API anywhere, and no Google key either; if
an `AWS_*`, `AZURE_*` or `ARM_*` value is in `.env.bootstrap`, bootstrap names
the line and refuses.

You need:

- `uv`, Node.js, `npm`, the Databricks CLI, the Google Cloud CLI (`gcloud`),
  Terraform 1.12 or newer, `python3`, and `jq`. Not the AWS CLI or the Azure CLI
- A Google Cloud project that already exists. The installation never creates or
  deletes it
- One Google account, signed in twice: `gcloud auth login` for the installer and
  `gcloud auth application-default login` for Terraform. It needs the
  permissions the apply uses (Owner on the project holds them all), and the
  project needs room for seven AlloyDB clusters in the workspace's region
- A Databricks workspace on Google Cloud in `us-central1`, `us-east4` or
  `us-west1`, the regions where Lakebase, AlloyDB and Datastream all run, with
  Lakebase available, a Unity Catalog metastore, a SQL warehouse, and a
  Databricks CLI profile made with `databricks auth login`. The installer
  creates Unity Catalog storage and service credentials, external locations and
  a catalog, so the profile's identity needs those privileges on the metastore
- The Lakebase Change Data Feed preview, turned on by a workspace admin on the
  workspace's Previews page. There is no API for it, so the installer cannot
  turn it on itself

Clone the repository and copy the Google Cloud template:

```bash
git clone https://github.com/ryancicak/lakebase-anti-demo.git
cd lakebase-anti-demo
cp docs/bootstrap.gcp.env.example .env.bootstrap
```

Fill in these four values. None of them is a secret:

```dotenv
DATABRICKS_HOST=https://<workspace-id>.<n>.gcp.databricks.com
DATABRICKS_PROFILE=
DATABRICKS_WAREHOUSE_ID=
GCP_PROJECT=
```

Then install and deploy in one command. Like the Azure edition, it installs with
`--apply`:

```bash
./bootstrap.sh --apply --deploy-app --yes
```

Bootstrap hands the run to `./antidemo gcp-setup`, which resumes from wherever a
stopped run left off. One wait near the end is one it cannot shorten: a new
AlloyDB cluster has no point to restore to until its first automated backup has
run, which the installer schedules for the next whole hour, and Rounds 2 and 3
are offered only once a restore has worked. That proof can wait up to about an
hour and a quarter after the install begins.

At Google's list prices, the standing Google Cloud resources the app prices,
Round 5's two runners included, come to about $54.86 a day. The Databricks side
comes on top of that. Remove the installation
with `./antidemo gcp-cleanup`, which lists what is there, then
`./antidemo gcp-cleanup --yes`, which removes it and proves nothing is left.
Each round's AlloyDB lane, the optional settings, the costs line by line, and
the removal are in [docs/GCP.md](docs/GCP.md).

## Uninstall

Cleanup acts on one installation, and it will not guess which. Select it, then
destroy it:

```bash
export ANTI_DEMO_MANIFEST="$PWD/$(ls -d .anti-demo-v*/ | sort -V | tail -1)manifest.json"
./antidemo cleanup --dry-run
./antidemo cleanup --yes
```

Without that `export`, cleanup stops and says no manifest is selected rather than
acting on a previous generation's state. `sort -V` is doing real work: generations
must compare as numbers, because `.anti-demo-v10` sorts *before* `.anti-demo-v7`
as text.

`--dry-run` inventories what is still billing and deletes nothing. It is worth
reading, but it returns before the destroy path's own authorization gates, so a
clean dry run is not a promise that `--yes` will complete. `--yes` deletes the
AWS resources, the Lakebase projects, the Round 4 pipeline and its synced table,
and the deployed Databricks App.

Confirm it succeeds before closing your terminal. See
[Stopping the spend](docs/BOOTSTRAP.md#stopping-the-spend) if it does not, and
read [Cost and safety](#cost-and-safety) for what bills until then.

An Azure installation is removed with its own command and needs no export:
`./antidemo azure-cleanup` lists what is there, and `./antidemo azure-cleanup
--yes` removes it and proves nothing is left. See
[Removing it](docs/AZURE.md#removing-it). A Google Cloud installation is the
same with `./antidemo gcp-cleanup`; see
[Removing it](docs/GCP.md#removing-it) there.

## Which version is running

The app shows its release — `v1.4.1` — in the bottom-right corner of the title
screen, on the staff roll's title card and on the card it holds at the end.
`GET /api/version` says the same, plus the exact commit when `bootstrap.sh`
deployed it:

```json
{"version": "1.4.1", "commit": "0123456789ab", "dirty": false}
```

`dirty` is `true` when the deployed tree had uncommitted changes. Every release
bumps the version in `pyproject.toml` and `frontend/package.json` together — a
test holds them equal — and is tagged `v<version>` once it has passed
[the release bar](docs/RELEASING.md).

## Upgrading an existing installation

Pull the new release into the checkout the installation was made from.
[Upgrading from v1.4.0](docs/DEPLOY.md#upgrading-from-v140) needs no shared
runner or coordination migration. On Google Cloud, schedule downtime: the
installer stops the App while it updates the two Round 5 runners and starts
compute again for the deployment.

Coming from v1.3.1 or v1.3.0, refresh the Round 5 runner with `./antidemo runner
refresh`, then run the usual `./bootstrap.sh --deploy-only`:
[Upgrading from v1.3.1](docs/DEPLOY.md#upgrading-from-v131). Coming from v1.2.2,
v1.2.1 or v1.2.0, the steps are the same:
[Upgrading from v1.2.2](docs/DEPLOY.md#upgrading-from-v122). From v1.2.1 or
v1.2.0, also run the one-time billing grant What It Cost needs
([Upgrading from v1.2.1](docs/DEPLOY.md#upgrading-from-v121)). Coming from v1.1.1,
follow [Upgrading from v1.1.1](docs/DEPLOY.md#upgrading-from-v111). That is one
extra command, `./antidemo coordination-upgrade` with `ANTI_DEMO_MANIFEST`
exported as that section shows, which creates and grants the coordination table
v1.2.0 added, followed by the usual `./bootstrap.sh --deploy-only`. Do not
upgrade with `./bootstrap.sh --apply --reset-ready`: on a ready installation it
resets both database lanes. An Azure installation upgrades with
`./bootstrap.sh --apply --deploy-app --yes`, which resumes the ready installation,
reinstalls Round 5's runners only if their files changed, as they have for
v1.4.0, and deploys the App. A Google Cloud installation upgrades with the same
command: it resumes the ready installation, applies `infra/gcp` again only if
its files changed, reinstalls Round 5's runners only if their files changed, and
deploys the App.

## Run it locally instead

The App is the intended way to run this. A local server is supported for
development and needs `--apply` to have finished first, since that is what
provisions `.venv` and `frontend/dist`:

```bash
./bootstrap.sh --apply
eval "$(./bootstrap.sh --print-env)"
./antidemo serve
```

If that `eval` prints nothing it also *sets* nothing and reports no error, and
`./antidemo serve` then stops on a missing `ANTI_DEMO_MANIFEST`. `--print-env`
re-runs the whole preflight and emits its exports last, so anything wrong with
the account suppresses all of them. The `export` under
[Uninstall](#uninstall) sets the one variable serving actually needs; add
`unset AWS_PROFILE AWS_DEFAULT_PROFILE`, because this installation authenticates
from the two AWS keys and refuses a named profile alongside them.

Open [http://127.0.0.1:8000](http://127.0.0.1:8000).

For setup options and troubleshooting, see
[docs/BOOTSTRAP.md](docs/BOOTSTRAP.md).

## The six rounds

| Round | Task | What happens |
| --- | --- | --- |
| 1 | Wake an idle app | Lakebase and Aurora are verified at scale zero. RDS cannot pause, so it is not timed. |
| 2 | Change a schema safely | Lakebase branches, Aurora clones, and RDS restores to a point in time. |
| 3 | Recover a deleted order | Each lane restores and reads the same row. |
| 4 | Move lakehouse data into an app | One Delta change moves into Lakebase through its synced table, and into Aurora or RDS through an AWS Glue job. Both integrations cold start at the bell. |
| 5 | Ready a pooled application path | One bell starts both lanes. Lakebase connects through its included pooler, and the selected AWS reference path first creates a new RDS Proxy. Each clock stops at exactly 10,000 client connections authenticated and held at once. |
| 6 | Move app data into the lakehouse | One checkout moves into Delta through Lakebase's built-in change feed, and from Aurora or RDS through AWS DMS and a Glue job. AWS cold starts at the bell; Lakebase's feed is always on. |

Every round compares 2 lanes. Rounds 4 and 6 race AWS wherever the installation
has built their AWS lanes, which setup does. Without its lane, either round races
Lakebase alone, says so, and makes no AWS performance claim.

Round 5 times each lane from one bell to exactly 10,000 authenticated client
connections held at once. Each lane has its own identical runner and the same
client, and neither waits for the other. Lakebase's lane connects through its
included pooler. The selected AWS reference path creates a new RDS Proxy at the
bell, so its clock includes that build. A lane verifies only after all 10,000
clients hold for 30 seconds, 64 sampled queries succeed, and a direct observer
confirms they share fewer PostgreSQL backends than there are clients. Lakebase
documents a built-in PgBouncer `max_client_conn` product limit of
[up to 10,000 client connections](https://docs.databricks.com/aws/en/oltp/projects/connection-pooling).
Client connections are not PostgreSQL backend sessions or simultaneous transactions.
Direct AWS connections, an existing Proxy, and transaction throughput are not
compared.

[ROUNDS.md](ROUNDS.md) defines the timing and fairness rules for every round. On
Azure and Google Cloud the same six rounds race that cloud's own database and
integrations; [docs/AZURE.md](docs/AZURE.md) and [docs/GCP.md](docs/GCP.md) give
each round's lane there.

## Cost and safety

This section prices the AWS edition. The Azure and Google Cloud editions state
their own standing costs in [docs/AZURE.md](docs/AZURE.md#what-it-costs) and
[docs/GCP.md](docs/GCP.md#what-it-costs).

You never renew anything by hand. Every AWS resource carries an `expires-at` tag
for account automation that reaps by it, and that tag is a lease: it starts 72
hours out, and the app moves it forward while anyone uses the installation. Leave
the installation unused for 72 hours and the lease lapses, and automation that
honors the tag may then reap it, possibly leaving a partial installation. Nothing
in this project deletes anything on that clock, and Databricks resources are not
covered by the tag. Deliberate cleanup is still the only path that verifies the
whole installation is gone. Several things bill, they stop at different times, and only
the first is a cost you pay simply for having this installed. Read the middle
column before the number. These rates are for `us-west-2`:

| What bills | When it bills | Approximate rate |
| --- | --- | ---: |
| AWS databases, runners, storage, addresses, secrets, and Round 6's DMS instance | From `--apply` until `cleanup`, whether or not anyone runs a round | **~$29.50/day** |
| Databricks App compute | Only if you deployed the App, and then until you stop it — a running App bills for its provisioned capacity even with nobody on it | **~$10.93/day** |
| The Lakebase coordination database | While the app is running: it and Round 5's warm runners write to it every few seconds, so it does not scale to zero | **~$1.06/day** at the posted `$0.26` per DBU, measured on the test installation |
| The SQL warehouse Rounds 4 and 6 read through | Only while it runs: while a person is using the app or a bout reads through it, and then until its own auto-stop. The installer uses one your workspace already has | **~$8.40/hour** while it runs, for a Small serverless warehouse (12 DBU an hour at `$0.70` per DBU) |
| Round 4's two integrations | Only during a bout. Both are parked at rest. The bell starts Lakebase's synced-table pipeline and the AWS Glue job, and both are parked again once the bout settles, 3–5 minutes later on the test installation | pipeline **~$0.61/hour** while up; Glue **$0.44 per DPU-hour** at 2 DPU for the seconds a run consumes, **~$0.02–$0.04** a bout |
| Round 6's AWS lane | Only during a bout. Its DMS task and Glue job are parked at rest and started at the bell; the task adds nothing beyond the DMS instance above | Glue **$0.44 per DPU-hour** at 2 DPU for the seconds a run consumes |

**What you pay by default.** A local install is about `$29.50/day`. Deploy the App
as well and it is about `$40.43/day`, plus about `$1.06/day` for the coordination
database the running app keeps awake. Round 4 adds cents rather than dollars: a
bout runs each integration for its few minutes and then parks it. At the
pipeline's measured `$0.61/hour` that is about `$0.03`–`$0.05` a bout, an
estimate from the bout's measured length that has not yet been reconciled to
posted usage. Glue bills a run for the seconds it consumed resources, which
measured 78–152 s a bout. Clone it on Friday and forget it until Monday and that
is about `$89`, or about `$124` with the App deployed. The app sends the SQL
warehouse nothing while nobody is using it: it reads billing only while a person
is on it, at most once an hour.

Left up for a full day the pipeline would take the installation subtotal to about
`$44.07/day`, of which `$14.57` is the Round 4 pipeline's rate while it is up;
the subtotal drops to about `$29.50/day` with that pipeline stopped. Databricks
App compute, about `$10.93/day`, is disclosed on its own line because it bills
whether or not this project exists. The all-in figure is about `$55.00/day` while
the pipeline runs, or `$40.43/day` with the pipeline stopped. `$44.07` and
`$40.43` are two different quantities `$3.64` apart: the first is the
installation subtotal with the pipeline running; the second includes App compute
with the pipeline stopped.

The AWS figure is the cost model's arithmetic for v1.1's fleet: eleven databases,
two Round 5 runners and Round 6's DMS instance. On 2026-10-02 every rate in it was
read back from the AWS Price List API and every count from a running
installation. The coordination database and SQL warehouse rows are that
installation's posted usage and the workspace's posted prices on the same day.
The App compute figure traces to one sealed receipt: receipt `EECDD4D6`, captured
on 2026-08-25. **The Round 4 pipeline rate does not reconcile to that receipt.**
The receipt reached `$11.07/day` for that
line by dividing its posted DBU by the span from its first posted interval to its
last, and that span contained every hour the pipeline was stopped — it sampled a
62.5% duty cycle, so idle time sat in the denominator. That yields a
duty-cycle-blended average, which is not the quantity the row above promises. The
`$0.61/hour` published here is measured over 53.5 contiguous hours of uptime and
corroborated by a second clean window; `$0.32` a bout is posted usage over
complete bout windows. Databricks costs use posted usage and posted prices.
Public rate cards supply the AWS estimate; no invoice has ever confirmed it. Your
bill will vary by region and usage. [docs/PRICING.md](docs/PRICING.md) breaks that
receipt down and shows the arithmetic.

Use a disposable AWS account. The installer creates public PostgreSQL endpoints
and restricts port 5432 with security groups. Keep production data out of these
databases. Read
[the network warning](docs/BOOTSTRAP.md#the-databases-are-reachable-from-the-internet)
before provisioning.

Round 4's integrations bill for as long as they are up, and neither stops the
moment the server process dies. Neither runs unattended for long, though. The stop
each bell owes the pipeline is recorded durably, and the next serving process
repays it 30 minutes after that bell. The Glue job stops itself at its 30-minute
run timeout. The next Prepare parks both and puts Round 4's row back. A terminal
session does not mean both are already parked: they keep running until the bout's
settle restores the row, which takes a minute or two after the result. A
terminal-timed wait is an observation budget, not proof that a stop request
failed. After confirmed process death, preserve available events and stop the
pipeline yourself:

```bash
./antidemo pipeline status
./antidemo pipeline stop
```

The command's immediate `STOPPED` or `$0.00/day` summary only acknowledges the
request. Poll every 10 seconds for up to 5 minutes for the deliberate-stop shape
(`IDLE`, newest update `CANCELED`, no continuous update, synced table
`SYNCED_TABLE_ONLINE_PIPELINE_FAILED`); retry once, poll for another 5 minutes,
then escalate.

A deployed App has no idle timeout and does not scale to zero, so stop it when
you are done presenting:

```bash
databricks apps stop <app-name>
```

Destroy the installation when you finish — the commands are under
[Uninstall](#uninstall).

Both cleanup modes read across RDS, EC2, Secrets Manager and IAM to find what is
still billing, so both need those reads granted. If AWS refuses one, the command
says which call it was and stops, and the inventory it had already printed is a
partial report rather than an all-clear.

One of those reads, `secretsmanager:ListSecrets`, comes from the operator policy
set in `docs/iam/` and not from the app-runtime policy, so running `--dry-run` as
the app's own principal stops partway through on `AccessDeniedException` and marks
its report incomplete. Attach the operator policies in `docs/iam/` and the
inventory is complete.

## What has been proven and what has not

This project is experimental, and the boundary of what has been observed is stated
here rather than implied.

**The documented install has been completed end to end.** On 2026-09-14, from a
checkout holding no `.venv`, no `frontend/dist`, no `node_modules` and no
installation state, `./bootstrap.sh --apply --deploy-app --yes` reached a deployed
App serving all six rounds in **32 minutes 48 seconds**, unattended, with no manual
step. Verified from outside the installer: `/readyz` answered 200 with
`status: ready`, `degraded: false`, and every round reporting `availability: ready`.
That is one run on one machine against one pair of accounts, which is the claim: it
works, not that it always will.

The author's live runs, as of 2026-08-25 unless a row gives its own date:

| Area | Evidence |
| --- | --- |
| Round 1 | 11 verified current-generation cold-wake bouts against Aurora |
| Round 2 | 10 verified schema-change bouts — 7 against Aurora, 3 against RDS |
| Round 3 | 8 verified recovery bouts — 3 against Aurora, 5 against RDS |
| Round 4 | Re-measured for v1.1 on 2026-09-29, on a test installation: 20 two-lane bouts, 10 against Aurora and 10 against RDS, both integrations parked at every bell. Lakebase won all 20, bell to exact app read p50 31–33 s against AWS Glue's 80–89 s |
| Round 5 | Measured on the deployed app on 2026-10-13 and 2026-10-14: 4 receipt-backed bouts against Aurora Serverless v2 + RDS Proxy, each lane held to exactly 10,000 client connections. Lakebase won all 4, bell to 10,000 held clients in 13.52–15.48 s against the AWS path's 661.70–717.64 s, a clock that includes building its new RDS Proxy |
| Round 6 | 7 receipt-backed bouts and 1 earlier log-derived bout; no AWS lane was timed |
| Deployed app | All 6 rounds have run. The 2026-09-14 install above exposed all six from a single command, with no separate Round 5 IAM step |

Receipts contain live endpoints and run IDs, so they are not committed. The
deployment record and known gaps are in
[docs/DEPLOY.md](docs/DEPLOY.md#what-is-untested).

## More documentation

- [ROUNDS.md](ROUNDS.md): round contracts and scoring
- [RINGSIDE.md](RINGSIDE.md): audience personas, Explain to the Room, and proof
  boundaries
- [docs/BOOTSTRAP.md](docs/BOOTSTRAP.md): setup, credentials, networking, and
  cleanup
- [docs/AZURE.md](docs/AZURE.md): the Azure edition, from inputs to removal
- [docs/GCP.md](docs/GCP.md): the Google Cloud edition, from inputs to removal
- [docs/DEPLOY.md](docs/DEPLOY.md): Databricks App deployment and known gaps
- [docs/PRICING.md](docs/PRICING.md): how the cost figures are produced
- [docs/RELEASING.md](docs/RELEASING.md): the release bar every tag has to pass
- [PRICING_DISCOVERY.md](PRICING_DISCOVERY.md): archived 2026-08-20 rate audit
- [CONTRIBUTING.md](CONTRIBUTING.md): development setup and tests
- [brand/](brand/): source artwork

Licensed under the [MIT License](LICENSE). See [NOTICE.md](NOTICE.md) for
third-party notices.
