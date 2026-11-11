# Bootstrapping from five inputs

`./bootstrap.sh` is the single entry point from credentials to a stage-ready
installation. It takes five values — four secrets and a workspace URL — derives
everything else, provisions the local environment it needs, validates all of it
before spending anything, prints what the spend will be, and then runs
`./antidemo setup`.

> **`--apply` spends real money and the installation does not expire.** What you
> pay for merely having this installed is the AWS half: about **$29.50/day**, from
> `--apply` until `cleanup`, whether or not anyone runs a round. Deploying the App
> as well makes it about **$40.43/day**, because a running App bills for its
> provisioned capacity until someone stops it, plus about $1.06/day for the
> Lakebase coordination database the running app keeps awake. Round 4's pipeline
> is **not** a daily cost — it runs for the minutes a bout needs and is then
> released. Nor is the SQL warehouse: it bills about $8.40 for each hour it runs
> (a Small serverless warehouse), and the app sends it nothing while nobody is
> using the app.
>
> Left up for a full day that pipeline would be the largest line after AWS:
> about **$44.07/day with the Round 4 pipeline running, and
> about $29.50/day with that pipeline stopped**. Add the Databricks App's own
> compute — about **$10.93/day**, which bills whether or not this project exists
> — and the all-in figure is about **$55.00/day**, or about **$40.43/day** with
> the pipeline stopped. Which of the two pairs is yours depends on whether that
> workspace was already running an App. `$44.07` and `$40.43` are two different
> quantities `$3.64` apart: the subtotal with the pipeline **running**
> against the all-in with it **stopped**.
>
> Of the $44.07: ~$29.50 is AWS and ~$14.57 is the Round 4 pipeline. The AWS half
> is **rate-card arithmetic that no invoice has ever confirmed** —
> `ce:GetCostAndUsage` is denied to this installation, so there is no posted
> counterpart to check it against, and that is where the error bar now runs
> upward. The Databricks half is posted usage times a posted price, and the
> disclosure checks itself: posted came in 1.7% above its own projection over the
> window the two share.
>
> **The AWS figure is the cost model's arithmetic for v1.1's fleet** — eleven
> databases, two Round 5 runners and Round 6's DMS instance — with every rate read
> back from the AWS Price List API and every count from a running installation on
> 2026-10-02. **The App compute figure traces to one sealed receipt** — the
> standing-cost disclosure in receipt `EECDD4D6`, as of `2026-08-25T02:10Z` — **and
> all of it was priced in one region, `us-west-2`.** You choose your own, both
> vendors price per region, and half these figures are a live meter that moves
> between seals. Treat all of it as one installation's bill rather than yours. The
> Round 4 pipeline rate does not reconcile to that
> receipt: the receipt divided that line's posted DBU by the span between its
> first and last posted interval, which included every hour the pipeline was
> stopped, so its `$11.07/day` blends a 62.5% duty cycle into what it calls a
> rate. Dividing the same meter by uptime gives `$0.61/hour` — `$14.57/day` — and
> that is the figure above.
>
> The base $29.50 accrues whether or not anyone runs a round. Neither of Round 4's
> integrations stays resident: both are parked at rest, the bell starts the
> pipeline and the AWS Glue job, and the bout's settle parks both again, 3–5
> minutes later on the test installation. At `$0.61/hour` a bout's pipeline time
> is cents, an estimate from the bout's length that has not been reconciled to
> posted usage yet. Posted usage lags by hours, so a window read early is a
> watermark rather than the finished line and reads low. The pipeline bills for
> as long as it is up, and it does not stop itself if the server process dies, so
> do not mistake a terminal session for a completed stop: both integrations run
> until the settle has restored the row. The stop each bell owes is repaid by the
> next serving process 30 minutes after that bell, and the Glue job stops itself at
> its 30-minute timeout. If the owner process dies and you would rather not wait,
> preserve available events outside the repository, run
> `./antidemo pipeline stop`, and ignore its immediate `STOPPED` / `$0.00/day`
> acknowledgement. Poll every 10 seconds for up to 5 minutes for pipeline
> `IDLE`, newest update `CANCELED`, no continuous update, and synced table
> `SYNCED_TABLE_ONLINE_PIPELINE_FAILED`; retry once, poll for another 5 minutes,
> then escalate. A terminal-timed wait is an observation budget, not proof that
> a stop request failed.
>
> **Clone it Friday, forget it until Monday.** Three days of a local install with
> the pipeline released is about **$25**. With the App deployed as well it is
> about **$58**. Apps have no idle timeout and do not scale to zero, so
> `databricks apps stop` is a separate act from `./antidemo cleanup --yes`, which
> ends the rest of the installation's spend. The [README](../README.md) has the
> itemised figures.

The whole path is three commands:

```bash
cp docs/bootstrap.env.example .env.bootstrap   # fill in, never commit
./bootstrap.sh                                 # validate everything, provision nothing
./bootstrap.sh --apply                         # validate, show the bill, confirm, provision
```

**You fill in five values and nothing else.** The template puts those five at the
top — `DATABRICKS_HOST`, `DATABRICKS_CLIENT_ID`, `DATABRICKS_CLIENT_SECRET`,
`AWS_ACCESS_KEY_ID`, `AWS_SECRET_ACCESS_KEY` — then a loud `YOU CAN STOP HERE`
line. Everything below it is optional and commented out: bootstrap derives it and
tells you, before spending anything, if it ever needs your help. Do not worry
about the optional block, and do not add a sixth required value — there isn't
one. The region in particular is derived, not an input; pin it only if you want
to (see the region note further down).

**It installs and builds what it needs.** `uv sync --locked` provisions `.venv`
— which `./antidemo` refuses to run without — and
`npm ci --omit=dev && npm run build` provisions `frontend/dist`, which the UI
answers 503 without. The omitted development-only tree contains lint and test
tools; TypeScript, Vite and the type declarations required by the production
build are regular dependencies. Both steps run before anything is provisioned
in the cloud, both are idempotent, and both are skipped by the parts that have not changed: a second run reports
`frontend/node_modules is current` and `frontend/dist is newer than every source`
and moves on in about a second.

`--skip-install` (or `ANTI_DEMO_SKIP_INSTALL=1`) turns both off for someone who
has already done them and wants only the validation. `--print-env` implies it,
because a mode consumed by `eval` must not build anything as a side effect.

Nothing here ever runs a plain `uv run` or a bare `uv sync`. `--locked` installs
from the per-file URLs already in `uv.lock` and refuses to re-resolve; a
re-resolve is what once wrote an unreachable internal proxy hostname into all 775
of those URLs and cost 23 consecutive App deploys. See [Python
dependencies](#python-dependencies-and-the-one-command-that-needs-an-override).

`bootstrap.sh` refuses to start unless all nine of these are on `PATH`: `uv`,
`node`, `npm`, `databricks`, `aws`, `terraform`, `psql`, `python3`, `jq`. The
first seven are exactly the set `server/lifecycle.py:doctor` checks for.
`terraform` must be >= 1.9.0 (>= 1.11 only for the opt-in S3 state backend), and
Python must satisfy `requires-python = ">=3.12"`.

`.gitignore` already excludes `.env.*`, so `.env.bootstrap` cannot be committed.
The template lives at `docs/bootstrap.env.example` rather than
`.env.bootstrap.example` for the same reason: that name would have been ignored
too, and an uncommittable template is a template nobody finds.

**Exactly one env file is read, and the run prints which.** The default is
`.env.bootstrap`; `--env-file PATH` chooses another. The run echoes the absolute
path it read (`Read inputs from /…/.env.bootstrap`) and, if any sibling
`.env.bootstrap*` exists that it did *not* read — a `.env.bootstrap.prod`, a
`.env.bootstrap.bak` — it names them and says they have no effect. Nothing else
consults them. So if you keep more than one, edit the file the run names, or pass
the one you mean with `--env-file`; a change to an unused sibling is silently
inert, which is exactly the mistake this warning exists to stop. The path is the
only thing printed; the values inside are never echoed.

With no `.env.bootstrap`, every missing value is prompted for instead; secrets
are read with `read -s` and never echoed. Every one of them is also read from the
environment, so `DATABRICKS_HOST=... ./bootstrap.sh --apply` works without a file.

**The AWS region is derived, not a sixth input.** Bootstrap takes the configured
CLI region (`aws configure get region`) or falls back to the safe `us-west-2`
default, and seals it. To pin it deliberately without expanding the five-input
contract, set `AWS_REGION` or `AWS_DEFAULT_REGION` inside the env file the run
reads (the launcher and `./antidemo` carry both forward), or set a region with
`aws configure`. It is not one of the five credentials and is never prompted for.

A prompt with nobody to answer it is a **refusal, not a wait**. A `read` from
`/dev/tty` does not fail when the run is automated or supervised — it blocks for
ever, which presents as a hang with no output and no indication of which value is
wanted. So a missing input on a run with no usable terminal, or a prompt nobody
answers within `ANTI_DEMO_PROMPT_TIMEOUT_SECONDS` (default 120), exits non-zero
and names the variable, the file it belongs in, and the export that also works.

## The inputs

| Variable | Where it comes from |
|---|---|
| `DATABRICKS_HOST` | the workspace URL, `https://<host>`. Lakebase must be available on it |
| `DATABRICKS_CLIENT_ID` | the client ID of a workspace service principal's OAuth (M2M) secret |
| `DATABRICKS_CLIENT_SECRET` | the secret half of that same OAuth credential |
| `AWS_ACCESS_KEY_ID` | an IAM user with the policies in [`docs/iam/`](iam/README.md) |
| `AWS_SECRET_ACCESS_KEY` | the same |

There is no sixth region input. Bootstrap first reads a configured AWS CLI
region, shape-checks it, and says where it came from. If there is none, it uses
the documented safe default `us-west-2`.

There is no runtime-principal input either. Bootstrap calls STS with the
persistent AWS pair in an isolated environment, verifies the account, accepts
only a stable IAM user or role identity, and passes that exact ARN into
Terraform's shared runtime-role trust. The role ARN and trusted set are sealed
from Terraform outputs, so later runs verify the original decision instead of
asking the user to reproduce internal plumbing.

A personal access token is not accepted and neither is `databricks auth login`
interactive state. The mechanism is OAuth M2M: `bootstrap.sh` writes a
`~/.databrickscfg` profile containing `host`, `client_id` and `client_secret`,
which is what both the Databricks CLI and the Python SDK read. That profile name
is then passed to every `antidemo` command.

## An Azure or Google Cloud workspace

Everything else on this page is the AWS edition. `bootstrap.sh` reads
`DATABRICKS_HOST` first, and an Azure or Google Cloud host is handed to that
edition's own installer before any AWS step runs:

| The host | Its template | Its installer | Its guide |
|---|---|---|---|
| `*.azuredatabricks.net` | `docs/bootstrap.azure.env.example` | `./antidemo azure-setup` | [docs/AZURE.md](AZURE.md) |
| `*.gcp.databricks.com` | `docs/bootstrap.gcp.env.example` | `./antidemo gcp-setup` | [docs/GCP.md](GCP.md) |

### What it does with a Google Cloud env file

- **The tool check asks for `gcloud` instead of `aws`**: `uv`, `node`, `npm`,
  `databricks`, `gcloud`, `terraform`, `python3` and `jq`, and not `aws`, `az`
  or `psql`. Terraform must be 1.12 or newer, which `infra/gcp` requires.
- **It installs with `--apply` only.** A run without it stops, because the
  validate-only mode is the AWS path's; the Google Cloud installer runs its own
  preflight. `--deploy-app` and `--yes` change nothing on this path: that
  installer always deploys the App and asks no question. `--deploy-only` is
  refused too; a ready installation upgrades with the same
  `./bootstrap.sh --apply --deploy-app --yes`.
- **It takes no other cloud's setting.** An `AWS_*`, `AZURE_*` or `ARM_*` line
  with a value in the env file is named and refused before anything runs. One the
  launching shell exported is not handed on.
- **Then it hands over.** If `.venv` is missing it runs `uv sync --frozen`, then
  exports these keys, and no others, to `./antidemo gcp-setup`:

| Variable | Required | What it is |
|---|---|---|
| `DATABRICKS_HOST` | yes | the workspace URL, `https://<workspace-id>.<n>.gcp.databricks.com`; the host chooses the edition |
| `DATABRICKS_PROFILE` | yes | a Databricks CLI profile for that workspace, made with `databricks auth login`; its identity is the installer's |
| `DATABRICKS_WAREHOUSE_ID` | yes | a SQL warehouse in that workspace; Rounds 4 and 6 read through it |
| `GCP_PROJECT` | yes | an existing Google Cloud project, which the installation never creates or deletes |
| `GCP_ZONE` | no | the zone of every AlloyDB primary and Round 5 runner, in the workspace's region; unset, the region's zone `b` |
| `GCP_POLICY_LABELS` | no | `name=value` pairs, comma-separated, written on every labeled resource |
| `GCP_LEASE_DATE_LABEL` | no | a label that carries the lease's date (YYYY-MM-DD), moved with the lease and never backwards |
| `ANTI_DEMO_OWNER` | no | the owner recorded on every labeled resource; unset, the Databricks user |
| `ANTI_DEMO_OPERATOR_IP` | no | your public IPv4, authorized on every AlloyDB instance; unset, detected |
| `DATABRICKS_APP_NAME` | no | the App's name in the workspace; unset, `lakebase-anti-demo` |

There is no Google key. The installer's Google identity is your
`gcloud auth login`, and Terraform's is your
`gcloud auth application-default login`, as the same person. The region is the
workspace's Lakebase region, never an input. What the Google Cloud edition
needs, what it builds and costs, and how to remove it are in
[docs/GCP.md](GCP.md).

## What it derives, so you do not have to know about it

| Derived | How |
|---|---|
| `AWS_EXPECTED_ACCOUNT_ID` | `sts:GetCallerIdentity` |
| `ROUND5_APP_PRINCIPAL_ARN` | the caller's own IAM user/role ARN; for an assumed role, resolved through `iam:GetRole`. Overridden with the runtime role's ARN when one is configured — see below |
| `ANTI_DEMO_MANIFEST` | the highest existing `.anti-demo-v*/manifest.json`, or a new `.anti-demo-v7` |
| `DATABRICKS_PROFILE` | `anti-demo-<workspace subdomain>`, written from the OAuth credentials |
| `DATABRICKS_WAREHOUSE_ID` | selected deterministically from visible warehouses: serverless, then running, then name and ID |
| `DATABRICKS_APP_CLIENT_ID` | the Databricks App's service principal, by creating the app, or by adopting it when this installation's manifest or `bootstrap.json` already names that service principal — see [a second installation in the same workspace](#a-second-installation-in-the-same-workspace) |
| secret scope | `<app name>-<generation directory>`, so every installation's seal has a scope of its own |
| `AWS_REGION` | mirrored from `AWS_DEFAULT_REGION`, because `server/cli.py` reads only the former |
| operator ingress `/32` | the first of `checkip.amazonaws.com`, `api.ipify.org` and `ipv4.icanhazip.com` (all HTTPS) to answer — the same list `antidemo setup` uses — or `ANTI_DEMO_OPERATOR_IP` when a network blocks all three |

`AWS_PROFILE` and `AWS_DEFAULT_PROFILE` are unset on the public path. A stale
`AWS_SESSION_TOKEN` inherited from an SSO session is also cleared; the
documented permanent pair carries no token.

## What it validates before spending anything

Nothing before the confirmation prompt provisions anything or costs anything. It
is not, however, a dry run of your laptop: the default mode writes two local
files, and it has to. See [what the default mode
writes](#what-the-default-mode-writes).

**Every check below reports, and the run stops once at the end.** A check that
fails records the failure and the run carries on; checks that genuinely depend on
a failed one are printed as `not checked:` rather than guessed at; and a single
gate — placed before the first byte is written into the generation directory and
before the cost summary is printed — reports everything that is wrong and exits.
This is deliberate. A first-failure-only gate turns one bad workspace into four
runs: fix the region, discover the warehouse is ambiguous, fix that, discover the
catalog does not exist. Failing on the first item and hiding the next has bitten
this project repeatedly.

Two things still exit immediately, because continuing would be dishonest rather
than merely noisy: a `~/.databrickscfg` profile that cannot be written (every
Databricks check after it would report failures it could not attribute), and the
Terraform state-backend guards, which are refusals to act rather than findings
about the environment.

1. All nine prerequisite binaries, including the seven `antidemo doctor` checks for.
2. `sts:GetCallerIdentity`, and that the account is 12 digits.
3. That a public IPv4 address is detectable — `detect_operator_cidr` asks three
   HTTPS echoes in order and rejects IPv6. On a network that blocks all three,
   set `ANTI_DEMO_OPERATOR_IP` to this host's public IPv4 in `.env.bootstrap` or
   the environment; `antidemo` carries it too, for `renew` and the ingress repair.
4. Fourteen read probes across RDS, EC2, Secrets Manager, SSM, CloudWatch and
   IAM, plus real EC2 authorisation dry runs for `CreateSecurityGroup` and
   `RunInstances`.
5. That a default VPC exists. `server/lifecycle.py:_terraform_variables` never
   passes `vpc_id`/`subnet_ids`/`runner_subnet_id`, and `infra/aws/locals.tf`
   requires all three together, so default-VPC discovery is the only supported
   network mode today.
6. That the service principal authenticates and that `databricks postgres
   list-projects` works — the same capability check
   `_verify_databricks_identity` performs.
7. That both Unity Catalogs exist: Round 6's `DATABRICKS_CDF_CATALOG` and Round
   4's `ROUND4_CATALOG`. Round 4's is checked in step 6 rather than step 5,
   because on an existing installation the manifest's sealed catalog outranks
   anything supplied and the manifest is not resolved until then.
8. On an existing installation, that the manifest's AWS account, region and
   Databricks principal all match what you supplied. `reconcile_infrastructure`
   refuses on any of those mismatches, and finding out here costs nothing.
9. That an app already holding the app name is this installation's: its service
   principal must be the one the manifest sealed into Round 4, or the one this
   generation's `bootstrap.json` recorded. Anything else is refused — see [a
   second installation in the same workspace](#a-second-installation-in-the-same-workspace).

`rds:Create*`, `iam:CreateRole` and `secretsmanager:CreateSecret` have no dry
run. The script says so rather than implying it proved them.

## What it does not do quietly

- **It never runs Terraform on its own.** The only mutating step is
  `./antidemo setup`, under `--apply`, after an itemised cost summary and a typed
  `PROVISION` confirmation.
- **It tells you when `antidemo setup` will be destructive.** On a complete,
  ready installation `setup` runs `terraform plan` and `terraform apply`
  through `reconcile_infrastructure`, so any pending diff in `infra/aws` is
  applied. An incomplete seal resumes instead. The confirmation prompt says
  which path will run.
- **It is resumable.** `antidemo setup` decides from the manifest whether to
  provision, resume an interrupted provision, or reconcile and reset a ready
  one, so re-running `bootstrap.sh --apply` after a failure continues instead of
  duplicating. `--apply` and `--deploy-only` record their derived values in
  `<manifest dir>/bootstrap.json`, mode 600, with no credentials in it; check
  mode writes nothing there.
- **It rides out a dropped network.** A Terraform plan or apply that fails only
  because this machine lost its DNS or its connection is planned and applied
  again, after pauses that grow from 30 seconds to 5 minutes, twelve and a half
  minutes in all. Any other failure stops at once, with Terraform's own `Error:`
  line. An install that stops anyway can still go either way:
  `bootstrap.sh --apply` or `./antidemo resume` finishes it, AWS lanes included,
  and `./antidemo cleanup --yes` removes it, even with a Round 4 or Round 6 AWS
  lane half built.
- **It never prints or stores a secret.** Prompts use `read -s`; the
  `~/.databrickscfg` write happens in a subprocess that receives values through
  the environment, not `argv`; and a profile that already exists with different
  values is refused by name rather than by showing you either value.

## Re-running the installer where an installation already exists

**By default this is not a second install. It adopts the first one.** With no
`ANTI_DEMO_MANIFEST` set, bootstrap picks the highest-numbered existing
`.anti-demo-v<N>/manifest.json` and operates on it, so on a workspace that
already carries a live generation `./bootstrap.sh --apply` is not "install it
again" — it is `antidemo setup` against that installation. An incomplete
progressive seal resumes from its checkpoint. A complete ready seal requires
`--reset-ready`; that path reconciles Terraform, resets both database lanes and
clears Round 3 anchors. The confirmation prompt distinguishes the two.

That is usually what you want — it is what makes a failed provision resumable —
but it is not what "run the installer again" sounds like.

**On a complete installation whose manifest reads `ready`, `--apply` refuses.**
A complete seal is manifest v6 or newer with Round 6 present. There the reset is
not a no-op: both database lanes are reseeded and the Round 3 anchors are cleared,
so a bout in progress dies and every Round 3 recovery point taken since the last
reset is gone. The refusal names the ways forward: upgrade and redeploy, or an
explicit reset. [Upgrading from v1.1.1](DEPLOY.md#upgrading-from-v111) has the
whole upgrade sequence.

- `./antidemo coordination-upgrade` — create and grant coordination tables
  (including `round4_source_rebase`) as the schema owner. This does **not**
  reset database lanes, reseed Round 3 anchors, or run Terraform. A ready
  install whose app cannot boot after this checkout added coordination objects
  needs this step before deploy.
- `./bootstrap.sh --deploy-only` — then republish the seal and redeploy the app.
  No database is touched and no Terraform runs. Do not use this alone if the
  checkout added coordination tables the app now requires at boot.
- `./bootstrap.sh --apply --reset-ready` — the explicit opt-in, for an `infra/aws`
  diff to apply or lanes to return to a known state.

`--yes` does **not** authorise this. It suppresses the spend confirmation, and it
used to suppress the only sentence that mentioned the reset as well, so
`--apply --yes` against a ready install reset it silently. An older progressive
seal can also read `ready` before Round 5 and Round 6 have been sealed. `--apply`
treats that as an interrupted provision and resumes it; `--deploy-only` cannot
finish those missing rounds. Any non-`ready` status also falls through to the
interrupted-provision resume path.

`--new-generation` is the other behaviour: it provisions a fresh
`.anti-demo-v<N+1>` and leaves the existing generation, its Terraform state and
everything it owns untouched. **This is a second full fleet and a second full
bill.** The first one keeps billing until `./antidemo cleanup --yes` is run against
its own manifest; nothing about creating a second generation stops the first. The
first generation's app is one of the things it owns, so the new generation needs
an app of its own — set `DATABRICKS_APP_NAME`, as below.

### A second installation in the same workspace

Every installation of this repository defaults to the app name
`lakebase-anti-demo`, and every first install is `.anti-demo-v7`. So a second
installation in a workspace that already has one — a teammate's, a fresh clone of
your own, or `--new-generation` — finds an app under that name that nothing in
its own generation vouches for. Bootstrap refuses it at preflight, before
anything is created, rather than adopt it: adopting it published the new
installation's seal into the running demo and replaced it, and cleaning the new
installation up later left that app serving resources that no longer existed.

Give the second installation its own app, with one line in `.env.bootstrap`:

```bash
DATABRICKS_APP_NAME=lakebase-anti-demo-2
```

Any name no app in the workspace already has works: lowercase letters, digits
and hyphens. The app, its service principal and its secret scope
(`<app name>-<generation directory>`) are then all its own. Everything else an
installation creates is already unique to it: AWS resources are named from a
digest of its installation ID, Lakebase projects from the ID itself, and Round 4
schemas from its run ID.

If the app under the name is left over from an installation whose directory is
gone, delete it instead (`databricks apps delete <name> -p <profile>`) and run
again; the new installation creates a fresh one.

### If a sandbox reaper deleted your installation

Run the same command again: `./bootstrap.sh --apply --deploy-app`. Before it
refuses to re-provision an installation whose manifest says `ready`, it asks
`./antidemo presence` — read-only, and it writes nothing — what is really left:

- **All of it is gone** (every sealed AWS resource and every Lakebase project was
  read and none exists): it says so, asks once (`--yes` answers for you), moves
  the dead installation's records into `.anti-demo-v7/reaped-<time>/`, and
  installs afresh in the same directory. `bootstrap.json` stays behind, because
  it is how the new installation recognizes — and can re-adopt — the app and
  secret scope this directory created. If a sweep also deleted the installation's
  runtime role, the check reads AWS with your own keys instead, only once IAM
  itself says the role no longer exists, and only when those keys are in the
  installation's own account.
- **The workspace itself was deleted, and the AWS side with it**: the same, except
  that `bootstrap.json` is moved aside too — the app and secret scope it records
  went with the workspace. A deleted workspace cannot be asked about its
  projects, so the check asks the workspace's own front door instead, and counts
  them gone only on its answer: a name that no longer resolves, or Databricks
  answering "Unable to determine workspace context". Offline, or any other
  answer, is never taken as gone.
- **Only the AWS side is gone** (the account's fortnightly sweep; the workspace
  and its Lakebase projects are intact): it offers to rebuild the AWS side in
  place — `terraform apply`, then a reseed of both lanes, as `--reset-ready`
  would.
- **Some of it is still there**: it refuses, lists what is left, and names the
  way to start over — `./antidemo cleanup --yes`, then run the installer again.
  Nothing is moved aside while anything could still be billing.
- **All of it is there**: the ordinary refusal above; nothing was reaped.

If the reaper took your credentials too, the preflight says which of the five
inputs no longer works, once each, and nothing starts until you replace it in
`.env.bootstrap`:

- a deleted IAM user or key: *AWS does not know the persistent app access key ID
  (InvalidClientTokenId)*;
- a secret that is not the key's: *AWS_SECRET_ACCESS_KEY is not its secret
  (SignatureDoesNotMatch)*;
- a deleted workspace: *The Databricks workspace at … no longer exists*, with the
  workspace's own answer. Point `DATABRICKS_HOST` at a live workspace, and the
  client ID and secret at a service principal that can use it;
- a live workspace that refuses the service principal: *is live — it answered
  just now — and it rejected these credentials*.

"Highest" is now numeric rather than lexical. The previous last-wins loop over
`.anti-demo-v*/` would have adopted `.anti-demo-v9` while `.anti-demo-v10` was
the live installation, because `v10` sorts before `v7` as a string — and then
reconciled a generation nobody was using while the real one kept billing beside
it. Nothing has reached double digits yet, so this was latent rather than live.

## What the default mode writes

"Validate everything, provision nothing" is about your cloud bill, not about
your filesystem. A default run writes one credential-bearing file, and it is not
optional:

- **`~/.databrickscfg`** gains an OAuth M2M profile section named
  `anti-demo-<workspace>`, or whatever `DATABRICKS_PROFILE` says, containing the
  service principal client ID and **secret** at mode 600. This is the only one
  worth knowing about, because it persists a credential. It is also load-bearing:
  every Databricks check after it — that the principal authenticates, that
  Lakebase answers, which warehouse exists, whether both catalogs exist, whether
  the app exists — runs as `databricks -p <profile>`, so a run that refused to
  write the profile would have to skip most of what it claims to validate. A
  section that already exists with different values is refused by name rather
  than overwritten; `--force-profile` overwrites it. A section that already
  matches is left untouched.

It is not the only thing check mode touches, and this document used to say it
was. A run that gets past the preflight gate also creates the generation
directory (`mkdir -p -m 700`) and opens `<manifest dir>/mutation.lock`, which is
how it refuses to read state another process is mid-way through rewriting; the
lock lives on this shell's open file descriptor and is released by the kernel
when the shell exits, however it exits. Neither is a credential and neither
belongs to an installation, but "nothing was written" was an overstatement.
A run that **fails** the preflight gate writes neither, because the gate is
before both. `--print-env` writes none of the three.

Check mode does **not** write `<manifest dir>/bootstrap.json`. It used to, which
made the read-only mode of the installer the thing that created an
installation's first file — and left an empty `.anti-demo-v<N>/` behind after a
run whose closing line says "Nothing was provisioned". Only `--apply` and
`--deploy-only` write it now.

If you want the validation without even the profile write, use `--print-env`: it
performs the same checks against a profile that already exists, says
`print-env mode: not touching ~/.databrickscfg`, and exits before any other
write.

### `<manifest dir>/bootstrap.json`

Written by `--apply` and `--deploy-only`, mode 600, the derived values with no
credentials in it. Nothing reads it; it is a record for a human, and for
answering "what was this installation pointed at" months later.

It is **merged, not overwritten**. `--deploy-only` never authenticates to AWS, so
the caller ARN, the Round 5 principal and the operator CIDR have no answer in
that mode, and it used to record its non-answers over whatever `--apply` had
resolved — leaving `"aws_caller_arn": "(not resolved: ...)"` and a malformed
`"operator_cidr": "/32"` in a file that had been correct. A run now records only
the values it actually resolved, and `recorded_by` names the mode that last
touched it.

## Python dependencies, and the one command that needs an override

Everything here follows from a single fact about uv: **it downloads from the
per-file URLs recorded in `uv.lock`, and consults an index only when it has to
resolve.** Installing is not resolving. So the commands split cleanly in two, and
only the second group needs anything special.

**These need no index and work everywhere, including on a laptop with no route to
public PyPI:**

```
uv sync                  # provision .venv
uv run --no-sync ...     # what ./antidemo uses for every subcommand
uv run pytest            # and uv run ruff check .
uv lock --check          # verifies the lockfile without re-resolving
```

There is nothing to configure for any of these and no flag to remember.
`pyproject.toml` declares the index as a property of the project, which is what
stops a machine-global `~/.config/uv/uv.toml` from deciding it instead.

**Only commands that genuinely resolve need an index** — `uv add`, `uv remove`,
and a bare `uv lock` after editing `[project.dependencies]`. On a machine that
cannot reach `pypi.org` these fail with `Connection refused`, and the fix is one
environment variable naming whatever index that machine *can* reach:

```
UV_DEFAULT_INDEX=<your reachable index> uv add <package>
```

**If that index is a mirror rather than public PyPI, you are not done.** uv writes
the resolved index's hostname into every URL in the lockfile — all 775 of them —
and a mirror only its own network can reach is what failed twenty-two consecutive
App deploys over three days. Normalise the hostnames straight back afterwards:

```
sed -i '' -e 's#https://<your-mirror>/packages/#https://files.pythonhosted.org/packages/#g' \
          -e 's#https://<your-mirror>/simple/#https://pypi.org/simple#g' uv.lock
uv run pytest tests/test_deploy_hygiene.py
```

This is safe when the mirror is a transparent one: the paths are identical, the
recorded `sha256` hashes are unchanged, and uv verifies every download against
them, so a substitution that was not byte-identical could not install at all.

You do not have to remember the last step.
`test_uv_lock_names_only_hosts_a_build_container_can_reach` fails on any hostname
that is not public PyPI, which turns a three-day deploy outage into a red test.
Do not silence it — the deploy is what it is standing in for.

### If you are on the maintainer's laptop

`pypi.org` is blackholed there: `/etc/hosts` maps it to `127.0.0.1`, along with
every other public package index, so it is refused in about a millisecond. This
is a policy blocklist, not an outage, and no amount of retrying will change it.
`files.pythonhosted.org` is **not** on that list and is fully reachable, which is
exactly why installs work while resolution does not. The only index reachable
there is a workspace-local package proxy, set as the default index by that
machine's global `~/.config/uv/uv.toml`; it is a transparent path-preserving
mirror of PyPI, so the two-step above applies verbatim.

## Deploying as a Databricks App

`bootstrap.sh --deploy-only` publishes the seal and deploys the app, and
`--apply --deploy-app` does deploy in the same provision run;
**[docs/DEPLOY.md](DEPLOY.md) is the reference** and supersedes anything below
that disagrees with it. An existing install upgrading to a release that adds
coordination tables runs `./antidemo coordination-upgrade` first, which creates
and grants them without resetting lanes; see
[Upgrading from v1.1.1](DEPLOY.md#upgrading-from-v111).

When a change touches any file under the Round 5 runner contract, refresh that
sealed runner before deploying the app:

```bash
export ANTI_DEMO_MANIFEST="$PWD/$(ls -d .anti-demo-v*/ | sort -V | tail -1)manifest.json"
./antidemo runner refresh
env -u AWS_PROFILE -u AWS_DEFAULT_PROFILE ./bootstrap.sh --deploy-only --yes
```

`runner refresh` holds the generation lock and both Round 5 rings, verifies the
sealed account, region, principal chain, EC2 instance profile, and SSM state,
installs only the three runner assets, verifies every file and their combined
digest from EC2, then atomically changes only the Round 5 harness seal. It does
not run Terraform, reset a database, or touch another round. `--deploy-only`
independently recomputes the source digest before its first Databricks secret
write or workspace sync and exits non-zero if the source is still ahead of the
seal.


## The AWS credential the deployed app runs on

The app authenticates as whatever `AWS_ACCESS_KEY_ID` and `AWS_SECRET_ACCESS_KEY`
you put in `.env.bootstrap`. Those exact values are published into the app's
Databricks secrets and bound by `app.yaml`. There is no second credential, no
role assumption and nothing minted on your behalf.

**Supply a permanent IAM key pair, not a session.** This is the single decision
that determines whether the deployed app keeps working. Databricks Apps resolves
a `valueFrom` secret once, at container start, and the process holds that value
for its whole life — a rotated secret does not reach a running container. So:

| What you supply | What the app does |
|---|---|
| Permanent IAM user key (`AKIA…`, no session token) | works indefinitely; nothing to re-authenticate, ever |
| STS session (`ASIA…` plus a token) | works until the session expires, then Rounds 1, 2, 3 and 5 leave the card while 4 and 6 keep working |

The second row is not hypothetical. On 2026-08-24 the deployed app was found
serving as `assumed-role/AWSReservedSSO_…`, published from an `aws sso login`
that had leaked in through the environment. It worked that afternoon and was
dead the next morning. `bootstrap.sh` now **refuses** to publish a temporary
credential into the app and names the two variables to fix; `--i-know-this-expires`
overrides it if a short-lived credential really is what you want.

Nothing on the install path requires `aws sso login`. A plain access key and
secret from an IAM user is accepted end to end.

### What the deployed app does with the key

Provisioning and running have different privilege sets. The supplied permanent
pair identifies the principal and creates the shared `anti-demo-runtime` role on
a fresh install. Terraform attaches the reviewed operator policies to that role
and seals its exact trust set. Every AWS-backed round assumes the shared role;
Round 5 then makes its existing second hop into the sealed control role.

This keeps the public contract flat while allowing a repaired or rotated
installation to use a dedicated app IAM user whose only direct permission is
`sts:AssumeRole` on the exact shared role. The app does not need direct RDS,
EC2, Secrets Manager, or IAM permissions on that user. `/readyz` proves the
source credential, the assume hop, and an RDS catalog read through the role
before reporting `credentials_state: ok`; all six rounds remain on the card.

## Serve-time credentials: the same file, carried to `./antidemo serve`

`bootstrap.sh` reads `.env.bootstrap`; nothing else used to. That gap meant a
first-time user could complete `./bootstrap.sh --apply`, follow its closing
advice to run `./antidemo serve`, and get a server with no AWS credentials at
all — quietly, because the missing credential degrades to four rounds off the
card rather than to a refusal.

The `antidemo` launcher now reads the same file, and the rule is:

> **The environment wins. Only a variable that is unset or empty right now is
> filled from the file.**

Two things follow, both deliberate. A credential you exported yourself is never
overridden. And an **empty** value in the file cannot clobber a good one in the
environment — which matters, because leaving both AWS key fields blank is a
supported configuration: it is how you run `--deploy-only` without republishing
whatever AWS credential your shell happens to be carrying.

Only `AWS_ACCESS_KEY_ID`, `AWS_SECRET_ACCESS_KEY`, `AWS_SESSION_TOKEN`,
`AWS_REGION`, `AWS_DEFAULT_REGION` and `ANTI_DEMO_OPERATOR_IP` are carried.
Everything else in the file is the manifest's business at run time; a launcher
that also exported `ANTI_DEMO_MANIFEST` could silently point a serve at another
generation.

Set `ANTI_DEMO_ENV_FILE` to read from somewhere other than `.env.bootstrap` in
the repository root. Like `bootstrap.sh --env-file`, `./antidemo` reads exactly
one file: whichever `ANTI_DEMO_ENV_FILE` names, or `.env.bootstrap` by default.
A `.env.bootstrap.prod` or any other sibling is not read unless you point one of
these at it, so keep the credentials you actually serve with in the file the run
reads — `bootstrap.sh` prints that path and flags unused siblings; `./antidemo`
carries the same file forward but, holding secrets, prints nothing.

A serve that ends up with no AWS credentials prints a block naming the file and
the two variables, and says which rounds it just lost. It is not fatal — a round
that reaches Lakebase and no AWS (Round 4 or 6 on an installation without its AWS
lane) genuinely works — because the bug was never the degrade, it was the silence.
Confirm from the server rather
than from the absence of the banner:

```bash
curl -s localhost:8000/readyz | jq .credentials_state   # want "ok"
```

### SSO versus static keys

No step in this repository requires `aws sso login`, and no code path looks for
an SSO profile. Fill the two AWS fields in `.env.bootstrap` with a permanent key
pair and `./antidemo serve` needs no browser login, ever — it carries those keys
into the server itself.

Two caveats, both worth knowing before you rely on that:

- **`antidemo doctor` is not covered by it.** Doctor makes reads the narrow app
  runtime policy does not grant — `ec2:DescribeSecurityGroups` in particular — so
  on an installation whose `.env.bootstrap` holds an app-runtime key, doctor has
  to be run from a shell carrying broader credentials. `antidemo status` is
  unaffected and runs fine on the narrow key.
- **Which principal the server authenticates as decides Round 5.** See below.

### What a Round 5 principal mismatch does at launch

`antidemo serve` compares the principal it resolved against the one sealed in
`round5.control_role_trusted_principal_arn`, and on a mismatch it **prints a
warning and serves anyway**. That is deliberate and was changed on purpose: it
used to exit 1 and refuse to serve at all, which cost all six rounds to protect
one. The mismatch is already handled downstream — the credential probe reports
`principal_mismatch`, `/readyz` degrades, and `server/round_availability.py`
withholds Round 5 with the reason attached — so the round is never advertised and
cannot die at the bell.

What you see, in order: a stderr block beginning `!! SERVING WITHOUT ROUND 5`, a
`/readyz` reading `credentials_state: principal_mismatch` with
`credentials_principal` naming whoever you really are, and five rounds instead of
six in `/api/catalog`. The repair is a restart under the sealed principal. The
credential probe's five-minute re-ask cannot help, because a running process's
environment does not change.

## The AWS session token

`app.yaml` binds `AWS_SESSION_TOKEN` to the `aws-session-token` app resource
unconditionally, and it has to: Databricks Apps supports no optional `env`
binding, and a `valueFrom` whose resource is missing fails the app at startup
rather than leaving the variable unset. Removing the entry would break every
SSO-credentialled deployment, where the token is real and required.

An empty secret is the supported way to say "there is no token here":

- `botocore.credentials.EnvProvider` reads the token with `if token:`, so an
  empty `AWS_SESSION_TOKEN` is not passed to any AWS call.
- `server/aws_auth.py:_present` is `bool(environment.get(name, ""))`, so the
  same value is absent for `_validate_key_shape` and is not forwarded to
  subprocesses by `selected_subprocess_environment`.

Whitespace is not equivalent: a single space is truthy to both, and would be
signed into requests as a bogus token.

`bootstrap.sh --deploy-app` already does this for you: when `AWS_SESSION_TOKEN`
is unset it writes the resource as an empty value, on stdin like every other
secret it publishes, so no credential ever appears in `argv`. By hand, the
equivalent is `printf '' | databricks secrets put-secret SCOPE
aws-session-token`.

## Round 4's Unity Catalog

The five-input path uses Unity Catalog `main`, which Databricks creates when the
workspace is enabled for Unity Catalog. Bootstrap verifies it before spending
anything and then seals it into the manifest. Round 4 deliberately does not
create a catalog: cleanup deletes only the schemas it made, so creating a
catalog here would leave an orphan. A workspace without a visible, usable
`main` does not meet the documented prerequisite.

On every later run, `server/lifecycle.py:_round4_catalog` prefers the manifest's
sealed value. A later default or environment change cannot silently redirect
`CREATE SCHEMA`, `GRANT`, or cleanup `DELETE SCHEMA` statements.

## There is no sixth setup input

The workspace still needs the capabilities listed in the README: Lakebase,
Unity Catalog `main`, and at least one SQL warehouse visible to the service
principal. Those are workspace prerequisites, not values copied into
`.env.bootstrap`. Bootstrap verifies them, chooses a warehouse deterministically,
creates or adopts the Databricks App, derives its service-principal identity,
and seals every resulting ID.

Unsupported or ambiguous AWS identities are refused instead of asking for a
principal ARN. A permanent IAM user or role is the supported five-input path;
temporary assumed-role credentials are not suitable for an unattended deployed
app.

**Grants on the app's service principal are manual.** The deploy cannot grant them
to itself. [docs/DEPLOY.md](DEPLOY.md#coordination-database-grants--the-complete-runtime-set)
has the runnable statements.

**Terraform state is local.** `infra/aws/versions.tf` declares
`backend "local" {}`, and `_terraform_init` points it at
`<manifest dir>/terraform.tfstate`. That is a deliberate property, not an
oversight: the manifest and the state are one generation, kept together in a
gitignored directory, and `antidemo cleanup` compares manifest tags against live AWS
tags. It does mean the state file is a local artifact that must not be lost — if
it is, the resources still exist and bill, and only the ownership tags identify
them. Two people cannot bootstrap the same installation from two laptops.

An opt-in S3 backend is available: see
[docs/DEPLOY.md](DEPLOY.md#terraform-state-in-s3) for `--state-backend s3`, the
three `ANTI_DEMO_TF_*` variables and the fourth IAM policy. `_terraform_init` now
derives the backend from a per-generation `terraform-backend.json`, so
`bootstrap.sh` no longer refuses it. Local remains the default and is what every
existing installation uses — a generation with no backend record behaves exactly
as before. The S3 path is opt-in, new installations only, and no `terraform init`
has yet been run against it; DEPLOY.md is precise about what that leaves
unverified.

## The databases are reachable from the internet

Every database this installs is created with a public endpoint. All six Aurora
Serverless v2 writers and all five RDS PostgreSQL instances set
`publicly_accessible = true` — `infra/aws/aurora.tf:117` and
`infra/aws/rds.tf:78`, and `aurora.tf:49` and `rds.tf:28` on a legacy install —
so each one has a public DNS name and a public IPv4 address, and each of those
addresses is separately billable. That is a design decision, not a default that
slipped through, and it is stated here because a stranger cloning this
repository provisions it in their own account.

### What actually restricts access

One security group per database — on a current install that is six Aurora and
five RDS, from the `for_each` blocks `aurora_by_round` and `rds_by_round` in
`infra/aws/network.tf`, plus two `count`-gated blocks that only exist on a legacy
single-pair install. All four blocks are the same shape, and the whole inbound
surface is TCP 5432:

| Rule | Source | Where in `network.tf` |
|---|---|---|
| PostgreSQL 5432 | `var.operator_cidr` — your public `/32` | `482-488` and `565-571` (legacy: `101-107`, `157-163`) |
| PostgreSQL 5432 | `var.serverless_egress_cidrs` — the Databricks-published serverless egress prefixes, when sealed | the same blocks, admitted by `concat()` on the one `cidr_blocks` list |
| PostgreSQL 5432 | security-group *references* to the Round 5 competitor runner and the Round 5 Proxy, Round 5 only | `490-502` and `573-585` (legacy: `109-118`, `165-174`) |
| PostgreSQL 5432 | security-group *reference* to the Round 4 AWS Glue writer, Round 4 only, when its AWS lane is built | `506-515` and `587-596` |
| PostgreSQL 5432 | security-group *reference* to the Round 6 AWS DMS instance, Round 6 only, when its AWS lane is built | `518-527` and `598-607` |

There is no other port, no other protocol, and **no `0.0.0.0/0` inbound rule
anywhere**. Egress is open (`-1` to `0.0.0.0/0`, e.g. `network.tf:529-535`),
which is what carries stateful responses and AWS service traffic. The runners'
own groups have **no ingress rules at all** (`round5_runner` and
`round5_competitor_runner` in `network.tf`) — they are outbound-only, and they
reach the databases by being named as a source in theirs.

Two constraints are enforced rather than advised. `operator_cidr` must be an
explicit `/32` — `variables.tf:90-96` rejects every other netmask — and
`serverless_egress_cidrs` must be distinct `/24`-or-narrower prefixes, with
`variables.tf:105-110` refusing a `/16` in front of a live database in the same
words `server/manifest.py` does. The ingress blocks are **inline** on purpose: an
inline `ingress` makes Terraform authoritative over the group's entire rule set,
so a rule added by hand or by another tool is revoked on the next apply. Moving
to standalone rule resources would quietly turn that seal from enforced into
advisory.

### What that does and does not buy you

`publicly_accessible = true` behind a `/32` is not an open database. It is also
not a private one, and the difference is worth being exact about:

- **The protection is one security-group rule.** There is no VPC boundary behind
  it. Widen that rule — by accident, by a debugging session nobody reverted, or
  by a tool that manages security groups — and what is behind it is PostgreSQL
  password authentication facing the internet directly.
- **The Databricks-published prefixes are not tenant-isolated.** Databricks says
  so plainly: outbound IPs are shared across customers. Sealing them admits any
  Databricks serverless workload in that region to port 5432, where it still
  meets password auth. For throwaway demo databases that is a reasonable trade;
  for anything holding real data it is not.
- **This may breach your own organisation's policy.** Plenty of corporate AWS
  accounts prohibit public database endpoints outright, and a config rule or SCP
  may flag or block this. Settle that before `--apply`.

Keep nothing in these databases you would mind losing or exposing. They are
seeded with synthetic demo data, they are destroyed by `antidemo cleanup`, and in
the sandbox this was built in they are deleted wholesale every fortnight.

### Why not private

The demo has to be driven from two places that are both outside the VPC: an
operator's laptop, and a Databricks App running on serverless compute. A private
endpoint reaches neither without an NCC with PrivateLink, which is an
Enterprise-plan construct requiring an **account administrator** — something a
stranger cloning this cannot be assumed to have, and the reason this project does
not require one anywhere.

It was priced rather than dismissed. All seven lanes speak 5432 and PrivateLink
preserves the client port, so one listener cannot disambiguate them and the
straightforward build is seven NLBs: at the us-west-2 list rate of `$0.0225/hour`
that is **+$3.78/day** in load-balancer hours alone, before NLCUs and before
Databricks private-connectivity data transfer — several times the entire public
IPv4 bill it would replace. It also does not simplify the guard it was hoped to
simplify: Databricks requires inbound-rule enforcement **off** on the endpoint
service's NLB, and on that setting AWS's own guidance is to authorise by private
IP rather than by security-group reference, so the ingress allowlist has to
accept more than one CIDR either way.

### If this posture is not acceptable to you

There is no supported private mode, and this is the honest answer rather than a
pointer to a flag that does not exist. The options are to run it in a disposable
account where a public endpoint is acceptable, or to build the PrivateLink path
yourself — in which case `_postgres_ingress_is_exact` in `server/lifecycle.py`
and the four security groups in `infra/aws/network.tf` are the two places that
decide what a valid ingress set is, and both would need to change together.

## When your IP changes under a long-lived install

The database security groups allow exactly one address on your behalf: the public
/32 this host had at `antidemo setup`. A DHCP lease, a VPN toggle or a different
network moves it, and from that moment every round that connects directly to
Aurora or RDS fails to connect. Nothing on the demo screen says so, which is what
made this the likeliest silent killer on an install left up for days.

(An install that runs AWS-backed rounds from the *deployed* app seals a second
set alongside it — the four Databricks-published serverless egress prefixes for
the workspace's region, applied to the same security groups. Those are the
vendor's published ranges and do not move with your laptop, so nothing below
applies to them. Your `/32` is still the only address that carries a locally run
server, and losing it still costs you every direct round locally.)

Two commands name it, both read-only:

```bash
./antidemo status               # advisory 'operator_ingress' line, cached probe
./antidemo doctor               # 'operator_cidr' line, probes directly
```

`/readyz` is the third surface and the one a monitor would watch. It runs the
same cached detector (`server.lifecycle.operator_ingress_drift_async`) and folds
drift into the existing `degraded` / `degraded_detail` / `degraded_capabilities`
vocabulary: the status reads `degraded`, never `not_ready`, because only the
rounds that connect straight to Aurora or RDS are lost.

The fix is `./antidemo setup`, which re-detects the address, rewrites the manifest
and re-applies the security groups. It is the only thing that performs the
repair, deliberately: the serving process never mutates, so it cannot rewrite a
security group on a bad inference and cannot corrupt a running measurement. The
detector is cached (five minutes; thirty seconds after a failed probe), is
short-timeout, and treats an unreachable network or an IPv6-only one as "unknown"
rather than as drift — a false positive here sends an operator to re-apply
Terraform for nothing.

During an install the address is followed automatically. A first install spends
long enough in Terraform for a network that rotates its NAT address to move this
host; on 2026-09-27 one did, between the first apply and the seed. So the
installer re-checks the address before each step that connects from here to
Aurora or RDS, and a resume (`./bootstrap.sh --apply` on an unfinished install)
does the same instead of refusing. Each rebind prints `REBIND operator ingress`,
and is one Terraform plan that may do nothing but move the security groups'
ingress; a plan that would do anything more is refused. The address it moves to
is this host's own, detected the same way as at the start.

## Stopping the spend

```bash
./antidemo cleanup --dry-run    # inventory only
./antidemo cleanup --yes        # destroy manifest-owned resources
```

### The `expires-at` lease

Every AWS resource carries an `expires-at` tag for account cleanup automation
that reaps by it. It is a lease, and nobody has to renew it:

- **It starts at `created_at + ttl_hours`.** The default TTL is 72 hours
  (`server/lifecycle.py:DEFAULT_TTL_HOURS`; `ANTI_DEMO_TTL_HOURS` overrides it
  for a first provision). That TTL is also the lease window from then on.
- **The app moves it while the installation is in use.** A signed-in person
  using the deployed app, or anyone using `antidemo serve`, is a use. Health
  probes are not. When the lease has fallen six hours behind `last use +
  window`, the app retags every resource Terraform made for this installation
  (`server/lease.py`). Every `antidemo setup` does the same when it finishes, and
  gives anything Terraform just recreated a current lease.
- **Unused, it lapses on schedule.** That is the tag's purpose: an abandoned
  installation is what account cleanup exists for. `antidemo doctor` reads the
  lease from the resources themselves and warns only in the final 24 hours
  before it lapses.
- **It proves nothing about ownership.** Ownership is the run ID, the owner and
  `managed-by`, which never change. So a moved lease is not drift to cleanup or
  to any other ownership check. Terraform writes the tag at creation and then
  ignores it (`ignore_changes = [tags["expires-at"]]` on every tagged resource,
  enforced by `tests/test_installation_lease.py`).
- **Per-bout resources keep the sealed value.** The short-lived resources
  Rounds 2, 3 and 5 create are tagged with the expiry sealed into the manifest,
  because Round 5's IAM conditions require exactly that value. They live for
  minutes, and their own cleanup is what removes them.

`/readyz` reports what the app last did as `lease_state`, `lease_expires_at` and
`lease_detail`. A lease the app could not move is reported and retried; it never
degrades readiness. `antidemo renew --ttl-hours N` still exists, and moves the
sealed expiry, the Round 5 IAM conditions and every lease together. You need it
only to repair the runtime role's trust after an account sweep
([docs/iam/README.md](iam/README.md#the-sweep-ran-bring-it-back)).

Nothing enforces it either way. There is no code path that refuses on a passed
`expires_at`: the method that once did (`DemoManifest.assert_not_expired`) raised
`RuntimeError` into callers that swallowed `RuntimeError`, which silently removed
Round 5 from a running installation with no log line naming the cause. It has
been deleted, and `tests/test_expiry_renew.py` fails if it comes back. The
supported treatment is `DemoManifest.expiry_warning()`, which reports and returns.
