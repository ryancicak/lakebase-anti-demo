# Releasing

A build is tagged only after it passes the release bar below, end to end, on a
separate test installation. The bar is what the rounds must survive in front of
an audience: every round started, stopped and restarted in every way a presenter
can manage, alone and all at once, with the app restarted under live bouts, and
nothing left behind in AWS afterwards. v1.0.0 passed it with 114 of 114 chaos
scenarios before the scripts moved into this repository; they are the same
harness, with the installation-specific values taken out.

The bar is evidence for one build. Any code change after a step passes starts
the bar again on the new build: `run.sh` refuses an app that is not serving the
checkout's commit, and a pass on the previous commit says nothing about this one.

Each edition is its own installation and its own bar. AWS, Azure
([AZURE.md](AZURE.md)) and Google Cloud ([GCP.md](GCP.md)) each get a test
installation of their own, and each runs the lifecycle below, the bar, and the
last uninstall to `ALL GONE`: that is the edition's cycle. A release is every
edition's cycle on the same commit. A fix found on any one of them is a new
commit, and every edition's cycle runs again on it: one checkout serves all three
editions, so a pass on the previous commit says nothing about this one on any
cloud.

## What it costs

The whole bar takes a working day. The one command alone runs about seven and a half
hours with every round in use, on top of the test installation's standing cost
([docs/PRICING.md](PRICING.md)). The uninstall at the end stops all of it.

## 1. A test installation

Never run the bar against an installation anyone presents from: it holds every
round for hours, and its restart step redeploys the app. Make a separate one, in
its own clone, with its own app name
([a second installation in the same workspace](BOOTSTRAP.md#a-second-installation-in-the-same-workspace)):

```bash
git clone <this repository> anti-demo-release-test
cd anti-demo-release-test
git checkout <the commit under test>
cp <an existing checkout>/.env.bootstrap .
# Then set DATABRICKS_APP_NAME in .env.bootstrap to a name no app in the
# workspace has, e.g. lakebase-anti-demo-rc.
```

## 2. The lifecycle, by hand

Each step must succeed with nothing done on the side. A fix made by hand to get
past a step hides the defect the step exists to find.

1. **Fresh install.** `./bootstrap.sh --apply --deploy-app --yes`. It ends by
   printing the App URL and verifying that the app serves all six rounds.
2. **Uninstall.** Select the installation, then remove it:

   ```bash
   export ANTI_DEMO_MANIFEST="$PWD/$(ls -d .anti-demo-v*/ | sort -V | tail -1)manifest.json"
   ./antidemo cleanup --dry-run
   ./antidemo cleanup --yes
   .venv/bin/python scripts/release_bar/gone.py .
   ```

   `gone.py` must print `ALL GONE`. It counts, read-only, everything in AWS still
   tagged with the installation's run id, which it reads from the
   `cleanup-receipt.json` that cleanup leaves in place of the manifest. Check the
   app is gone too: `databricks apps get <app name> -p <profile>` must report
   that it does not exist.
3. **Reinstall into the same directory.** `./bootstrap.sh --apply --deploy-app --yes`
   again. A second install over the remains of the first is a different path
   from a fresh one.
4. **Re-run the installer on an idle installation.** Leave it untouched until
   Aurora has paused (`seconds_until_auto_pause` is 300 in `infra/aws/aurora.tf`;
   give it ten minutes), then run `./bootstrap.sh --apply --reset-ready --yes`.
   Setup racing Aurora's resume is a failure this step found just before v1.0.0.

### On Azure and Google Cloud

The same lifecycle, in the same order and with nothing done on the side, with
each edition's own commands:

1. **Fresh install** is the same `./bootstrap.sh --apply --deploy-app --yes`. It
   hands the run to the edition's installer, which deploys the App last.
2. **Uninstall** needs nothing exported. `./antidemo azure-cleanup` or
   `./antidemo gcp-cleanup` lists what is there and removes nothing; with `--yes`
   it removes it, proves ALL GONE itself, and only then archives the generation
   (`.anti-demo-azure/` or `.anti-demo-gcp/`) rather than deleting it. On Google
   Cloud, require `ALL GONE` a second time, from the independent check:

   ```bash
   .venv/bin/python scripts/release_bar/gcp_gone.py .
   ```

   `gcp_gone.py` reads the archived generation's manifest, App record, Terraform
   variables, state and backup, and counts again, read-only, what is left of the
   installation: what carries the run's label, each answer of Cloud Asset's search
   read again directly, because its index lags a delete by minutes; every AlloyDB
   backup that carries the run's label or was taken of one of its clusters,
   including clusters from an interrupted apply not yet in the manifest; the unlabeled resources, by
   name; any IAM binding that names the installation's service accounts; and the
   App and its workspace source, Lakebase projects, Round 4 pipeline and repair artifacts, Unity Catalog
   objects and secret scope.
   Its last line is `ALL GONE` or `LEFT: <n> resources`, and a read that failed
   makes it exit 2, never pass. The Azure edition has no such script: its
   uninstall's own ALL GONE is the proof, and it does not read the App again, so
   check the App is gone by hand, as on AWS.
3. **Reinstall into the same directory** is the same command again.
4. **Re-run the installer on an idle installation** has no counterpart on
   either edition. It exists for Aurora's resume, and neither Flexible Server nor
   AlloyDB pauses by itself. Running the one command again on a ready
   installation is the restart step's redeploy on both (below).

### Google Cloud runner upgrade regression

For a change to the GCP runner files, also rehearse an upgrade from the previous
tag in a disposable installation. This is **additional** to the fresh lifecycle,
not a substitute. Use a separate App name, source path and installation directory;
do not share a project with unrelated resources. When quota is limited, complete
the upgrade and uninstall before starting the fresh installation.

With the old App running, the board idle and the warmer enabled, switch the
disposable checkout to the exact candidate and run the [upgrade](GCP.md#upgrades-and-retries)
without intervention. Verify the same App principal, a new active snapshot and
the new runner digests, no pending refresh, all six cards startable, and a fresh
Round 5 proof. Verify the pool is off after settlement. Uninstall and require
both `ALL GONE` checks. Do not stop the App by hand to make the upgrade pass.

## 3. The one command

From the root of any checkout of this repository, with the installation from
step 2 in place:

```bash
export ANTI_DEMO_APP_URL=<the App URL the installer printed>
export ANTI_DEMO_PROFILE=<the Databricks CLI profile the installer wrote>
scripts/release_bar/run.sh <the test checkout>
```

Start a follower on the app's log first, because `databricks apps logs` only
returns the last few minutes and a failure's explanation is usually there:

```bash
databricks apps logs <app name> -f -p "$ANTI_DEMO_PROFILE" > app-log.txt
```

`run.sh` writes everything to `release-bar-evidence/<UTC time>/`, which git
ignores, and exits 0 only if every step passed. `touch <evidence>/PAUSE` holds the
next chaos wave (the one in flight finishes); deleting the file lets it go on.
`STEPS=lease scripts/release_bar/run.sh ...` runs a subset into a new evidence
directory, for investigating; a release needs one run with every step.

| Step | What happens | Passes when |
|---|---|---|
| preflight | Reads `/api/version` and the board. | The app serves the checkout's commit with no uncommitted changes, and all six rounds are READY. |
| chaos | Six waves: cancel before the bell (Round 1), towel early, mid-stage and late, towel then re-arm at once, and finish with the result held on screen for five minutes. First all six rounds at once against Aurora, then against RDS, then each round alone: against Aurora, and against RDS too, since every round races an AWS lane. 124 scenarios. | Every bout ends verified or toweled (Round 1's pre-bell cancel ends canceled), every round comes back READY, a held result never changes, and a round not in play is never anything but READY. |
| backup | For each Round 1, 2, 3 and 5 AWS source (seven: Round 1 has only Aurora), takes a manual snapshot, which reads `backing-up` exactly as a source does through its daily automated backup, and runs one full bout of that round inside it; for Round 5 it also runs the installer's seal check there. Then deletes the snapshot. AWS schedules the real backups in a morning block, so a run overnight never meets one; rc10 met three on 2026-10-02 and Rounds 2, 3 and 5 refused or paused on them. | Every bout is verified, Round 5's seal check passes, both started while the source still read `backing-up` (a bout that missed the window fails, because it proves nothing), and every snapshot is gone. |
| restart | Starts Rounds 2, 3, 4, 5 and 6, redeploys the same build 90 seconds after the bell, and watches. | Every round is READY again within 45 minutes, with nobody touching it. Round 5 is the slow one: it waits out its old coordinator lease, then AWS. |
| crash | Starts a Round 4 bout and stops and starts the app 20 seconds after its bell, deploying nothing, while both lanes still race; then one Round 4 bout runs to the end. Then the same for Round 6. The redeploy above is too slow to land inside either round's bout. | Every round is READY again within 45 minutes, and each next bout is verified. Round 4's Prepare stops the Glue run the crash stranded and puts every destination back to its baseline first, which can take about five minutes. Round 6's stops the DMS task and Glue run it stranded and removes the bout's orders from both sources. The summary's scenario count includes these two bouts: 126. |
| leaks | Lists every resource tagged with the run id that Terraform did not make: RDS clones, restores and proxies, security groups and rules, secrets. Also any run of Round 4's or Round 6's Glue writers still active, and any of Round 6's DMS tasks still running. | Nothing remains within 30 minutes of every round being READY. A Glue run the restart stranded ends by its job's 30-minute timeout. |
| lease | Reads the `expires-at` lease on every resource Terraform made, then runs `terraform plan`, which applies nothing. | `/readyz` says the lease is current, it is no more than 7 hours behind `now + window`, it has moved past the expiry sealed at install once the installation is over 7 hours old, and the plan proposes no change. |

Then uninstall the test installation (step 2's commands) and require `ALL GONE`
once more.

Each step is also a script of its own in `scripts/release_bar/`, for looking
into a failure without the rest of the run. Each one's docstring has its usage.

| Script | Does |
|---|---|
| `ready.py` | Prints the board; `--wait` waits for all six rounds READY. Read-only. |
| `chaos.py` | One chaos phase, configured by `CHAOS_*` variables. Its `armed-wait` wave is not one of the bar's six: `CHAOS_SCENARIOS=armed-wait` holds each armed card `CHAOS_ARMED_WAIT_SECONDS` (150 s, inside the 180 s armed window) before the bell, as a presenter talking does. |
| `restart.py` | The restart test. It waits for `run.sh` to redeploy, because `bootstrap.sh` fails its identity check when launched from Python. |
| `leftovers.py` | The leak check. Read-only. |
| `lease_check.py` | The lease check; `--plan` adds the Terraform plan. Read-only. |
| `gone.py` | After an uninstall, counts whatever is left. Read-only. |
| `summarize.py` | Writes `summary.md` from an evidence directory. |

`leftovers.py` and `gone.py` list whole resource types across the account: IAM
policies and instance profiles, SQS queues, and Glue jobs and connections, for
example. The install's own policies in [docs/iam](iam/) do not grant all of those
listings, so the AWS key in `.env.bootstrap` needs account-wide read access for
the bar.

### On Azure and Google Cloud

`run.sh` is the AWS edition's one command. Its waves race Aurora and RDS, and its
restart step redeploys with `./bootstrap.sh --deploy-only`, which the Azure and
Google Cloud editions refuse: they install and redeploy with `--apply` alone. On
those two editions the same steps run in the same order, one at a time, from the
root of the test installation's checkout (the `.` below), each script run as
`.venv/bin/python scripts/release_bar/<script>`, with `ANTI_DEMO_APP_URL` and
`ANTI_DEMO_PROFILE` set as above; on Azure that profile must be an OAuth one
([Testing it](AZURE.md#testing-it)). Before each chaos phase, backup, restart,
crash and the leak check, wait for `ready.py --wait 2400` to say every round is
READY, as `run.sh` does. Each edition has one opponent, so every chaos phase
runs once, against it, where `run.sh` runs each against Aurora and then RDS.
`chaos.py` and `restart.py` judge a pass as they do on AWS.

| Step | Azure | Google Cloud |
|---|---|---|
| preflight | The checkout has no uncommitted changes, and `ready.py --expect-commit <commit> --wait 2400` passes. The edition's deploy stamps the commit `/api/version` reports, as `bootstrap.sh` does. | The same. |
| chaos | `chaos.py` with `CHAOS_COMPETITOR=azure_postgres`: the six waves with all six rounds at once, then each round alone. | `chaos.py` with `CHAOS_COMPETITOR=alloydb_postgres`, the same phases. |
| backup | `azure_backup.py . ROUND OUT_DIR` for Rounds 2, 3 and 5; no server stands for Round 1. A `full-proof` bout runs while Azure takes an on-demand backup of the round's source, and the backup is deleted after. It passes when the bout passed and its bell rang while the backup was in progress. Azure takes no on-demand backup of a Burstable server, which Rounds 2 and 3's sources are, so on those two it reports inconclusive (exit 2); Round 5's server runs it. Unlike AWS's step, it runs no Round 5 seal check. | `gcp_backup.py . ROUND OUT_DIR` for Rounds 2, 3 and 5; no cluster stands for Round 1. The backup is asked for between making the bout's fight card and arming it, because a backup of a nearly empty cluster can end before a bout started the usual way rings its bell. It passes when the bout passed with no isolation failure and the backup was still in progress once the bell rang. The backup carries the run's labels, so one a failed delete leaves is still found at ALL GONE. It runs no Round 5 seal check either. |
| restart | `restart.py --after-bell 90 --competitor azure_postgres <evidence>/restart` over Rounds 2 to 6, Round 4 named first: on Azure it can take minutes to arm. When it writes `READY_FOR_RESTART`, run `./bootstrap.sh --apply --deploy-app --yes` in the checkout from a shell, and write `DEPLOY_FAILED` beside it if that fails, as `run.sh` does. The command resumes the ready installation and deploys only the App. | `restart.py --after-bell 90 --competitor alloydb_postgres <evidence>/restart` over Rounds 2 to 6, with the same redeploy. There it resumes the ready installation, applies `infra/gcp` again only if its files changed, reinstalls Round 5's runners only if theirs did, and deploys the App. |
| crash | `restart.py --after-bell 20 --stop-start --competitor azure_postgres` for Rounds 2 and 3 as well as 4 and 6, each followed by one `full-proof` chaos bout of that round. A copy finishes before a redeploy lands, so only a stop and start lands inside one. | `restart.py --after-bell 20 --stop-start --competitor alloydb_postgres` for Rounds 4 and 6, each followed by one `full-proof` chaos bout of that round. |
| leaks | `azure_leftovers.py . --wait 1800`: no Round 2 or 3 copy standing, no data flow run of Round 4 or 6 still going, and Round 5's PgBouncer off. | `gcp_leftovers.py . --wait 1800`: no Round 2 or 3 copy or its primary standing, no Spark batch of the run that has not ended, Round 6's stream not reading at rest, and Round 5's managed pool off with no update in flight. A read Google still refuses at the end fails it (exit 2). |
| lease | `azure_lease_check.py .`: `lease_check.py`'s rules, over every resource Terraform made in the installation's resource group. It runs no Terraform: the plan half is a `terraform plan` of `infra/azure` by hand, which must propose nothing. | `gcp_lease_check.py . --plan`: `lease_check.py`'s rules, over what Terraform made in the project, and a `terraform plan` of `infra/gcp` through the installer's own code, which applies nothing and fails on any proposed change. Give it a `--wait`: the App's keeper leaves the clusters alone while a bout holds the ring and comes back to them ten minutes later. |

Write the evidence where `run.sh` would, and `summarize.py` reads it as it reads
`run.sh`'s: each chaos phase through `EVIDENCE_DIR=<evidence>/chaos/<phase>`, the
restart into `<evidence>/restart`, each crash into `<evidence>/crash-<round>`, and
one tab-separated line per step in `<evidence>/steps.tsv`: its name
(`chaos-<phase>` for a chaos phase, `restart`, `crash-<round>`), its exit status,
and when it started and finished. Then uninstall the test installation as
section 2 says for its edition, and require `ALL GONE` once more.

On Azure the step scripts read as `az login` in the installation's tenant. On
Google Cloud they read as the operator signed in with `gcloud auth login`, the
identity the installer and its removal use, and `gcp_lease_check.py --plan` also
needs the application-default credentials Terraform uses.

## 4. Reading a failure

`summary.md` names each failed scenario. Behind it:

- `logs/` holds each step's output.
- `chaos/<phase>/events.jsonl` holds every request the harness made and every
  `/api/bout/all` answer, so a failure can be placed to the second even after the
  app's own log has rolled over.
- `chaos/<phase>/results.json` holds each scenario's end state, lanes and
  Round 5 runtime status.
- `restart/events.jsonl` holds every card change after the restart, timed from
  the restart.

A failure the app caused is a failure of the bar. Rerunning until it goes green
is not a pass. These, though, are known to look like app failures and are not:

- **This laptop lost its network.** Every round stalls at once, requests time
  out, and the log follower dies with "no route to host" at the same second.
  Check local connectivity before blaming a round.
- **Your public IP changed.** Laptop-to-Aurora or RDS connections in the
  lifecycle steps time out because the security groups admit the old address.
  `./antidemo setup` rebinds them. The one command connects only to the app and
  to AWS APIs, so it is unaffected.
- **Round 5 blames its sealed contract when a runner is unreachable.** Check
  that the runner instance is reachable over SSM before reading the error as a
  topology or seal defect.
- **CloudTrail shows `ec2:DescribeInternetGateways` denied** for the app's role on
  every Round 5 Proxy creation. That is RDS checking with the caller's
  credentials and retrying as its service-linked role. It happens on every bout
  and is harmless.

The harness already absorbs three races that used to read as failures, so they
should not reappear: a towel that loses the race with the finish (Round 1 against
RDS ends in about a second) is accepted as the UI accepts it; a poll sent before a
round was released that lands after it is not counted as an isolation failure;
and the OAuth token is minted again every five minutes, so a long phase cannot
die of a 401.

It also rides out the Databricks Apps front end answering in the app's place, with
`TEMPORARILY_UNAVAILABLE` or a proxy page (rc23, 2026-10-05). A GET is asked again
for up to fifteen seconds. A POST is settled from its session, as an answer cut
off on its way back is. The app's own 503 still fails the scenario.

## 5. Tag

**Only after all three cycles and final removals pass on one commit.** The
commit must be on `main` and have passed its own `main` CI run. A squash merge
is a new commit even if the files are identical. Qualify the merged SHA if you
squash. The version in `pyproject.toml` and `frontend/package.json` must already
be right. Do not bump it or commit release notes after testing.

### One-time repository setup

Before the first automated release, protect version tags in GitHub under
**Settings → Rules → Rulesets**. Use an active **tag** ruleset for `v*.*.*`
that restricts updates and deletions without bypasses. Leave creation available
to the release owner. The workflow requires a protected ref and an admin push.
GitHub reports whether a ruleset applies, not which rules it enforces. Check the
two restrictions explicitly: release creation by tag name cannot lock a tag
against concurrent changes.

### Prepare the approval

The release owner checks the three `summary.md` files and the separate lifecycle,
upgrade and teardown evidence. CI does **not** run these cloud tests. The tag
annotation is the owner's sign-off and the public release notes. Never attach
raw evidence or include workspace, account or operator identifiers.

Write a local Markdown file outside the tracked tree. Replace every placeholder.
The first line binds approval to the version and full 40-character commit SHA;
leave a blank line after it. The rest goes to GitHub verbatim. Use these section
headings and one line per cloud in the verification section:

```text
Release approved: v<version> <full SHA>

<What changed since the last published release, not just the last tag.>

## Upgrading
<Commands per edition and any downtime.>

## How it was verified
- AWS: PASS; ALL GONE. <AWS summary>
- Azure: PASS; ALL GONE. <Azure summary>
- Google Cloud: PASS; ALL GONE. <Google Cloud summary>

## Known limits
<What was not measured or could not be checked.>
```

Give counts and outcomes, including the upgrade when required. Record the
unsupported Azure backup windows as inconclusive, never as successful backups.
For AWS, say whether `./antidemo runner refresh` or `./antidemo coordination-upgrade`
must precede `./bootstrap.sh --deploy-only --yes`. The deploy alone neither
creates nor grants coordination tables. `--apply --reset-ready` resets both
lanes and is not an upgrade. See [Upgrading from v1.1.1](DEPLOY.md#upgrading-from-v111).
For Azure and Google Cloud, say what must precede the usual
`./bootstrap.sh --apply --deploy-app --yes` in the original directory; see
[Upgrading from v1.3.1](DEPLOY.md#upgrading-from-v131).

### Publish once

Set `TAG`, `COMMIT` and `NOTES` to the stable `vMAJOR.MINOR.PATCH` tag, the
tested SHA and the path to that file. Fetch main, create the annotated tag
locally, then check it before pushing. `--cleanup=verbatim` preserves Markdown
headings. The annotation itself becomes public on push.

```bash
git fetch --no-tags origin main &&
  git tag -a --cleanup=verbatim -F "$NOTES" "$TAG" "$COMMIT" &&
  python3 scripts/publish_release.py --check "$TAG" &&
  git push --no-follow-tags origin "refs/tags/$TAG"
```

Push **one tag** as a repository admin. For commits containing the
[release workflow](../.github/workflows/release.yml), this is the publication
step. It checks the approval and tag identity again, verifies the admin and CI,
then creates a GitHub Release and verifies Latest matches the commit and notes.
It will not overwrite a draft, promote a prerelease, move Latest backwards or
create a missing tag. A repeat run verifies a matching release without editing
it. Verify the action and the release page; a tag alone is not a GitHub Release.

If a check fails, inspect the run before retrying. Never move a public tag to
another commit. For a commit predating the workflow, or a pre-existing draft,
finish manually **after the same checks**. Verify the remote tag resolves to
the tested commit and the notes contain the final results. For a reviewed
draft use `gh release edit "$TAG" --verify-tag --draft=false --latest`; for an
approved annotated tag without a release use
`gh release create "$TAG" --verify-tag --notes-from-tag --latest`.
