# Lakebase: The Anti-Demo

## Acceptance and build specification

**Category:** The persona-aware competitive proof engine.

**Promise:** Name the competitor. Read the room. Ring the bell. The same task, data, client, transaction, and verifier run against Lakebase and one real AWS PostgreSQL competitor. The result is one verified number, not a dashboard.

## Executable contest path

Round 1 is **Wake this idle app**, with two honest matchup modes:

- **Aurora Serverless v2:** both systems are independently verified at scale zero. The same unique PostgreSQL transaction runs through the same client and retry policy. Each clock stops only after commit and nonce read-back verification.
- **RDS PostgreSQL:** the runner first describes the selected real RDS PostgreSQL instance through the AWS control plane. RDS stays in the right lane as `NO SCALE-TO-ZERO` because it has no automatic connection-triggered scale-to-zero/wake state. It receives no connection attempt, elapsed time, or fake failure. Lakebase wins only after its own transaction commits and verifies.

If Lakebase does not verify in the RDS matchup, the result is `NO WINNER DECLARED`. Manual RDS stop/start is not substituted into the round because an application connection cannot perform that wake.

Round 2 is **Make this schema change safely**:

- Both lanes start from the same seeded source contract.
- Lakebase creates a native branch, Aurora creates a copy-on-write point-in-time clone, and RDS creates a point-in-time restore.
- Each isolated environment receives the identical `orders.delivery_instructions` migration and nonce-bearing application transaction.
- A lane verifies only after reading the new value back and proving the source schema and source data remain unchanged.
- Re-do deletes only deterministic, ownership-verified isolated artifacts. It never waits for the sources to become idle.
- Rounds 2 and 3 use the same verdict rule on every cloud. Two exact proofs allow a measured comparison or a tie. One verified lane can win by stoppage if the other was still running at its time limit or the presenter stopped it. The unfinished clock is a floor, not a finish time: no exact margin or ratio. An error is not a stoppage. The other lane keeps its proof, but there is no winner or shareable comparison.

Round 3 is **Recover this deleted order**:

- Interactive arm commits the same exact run-owned row to Lakebase and the selected competitor, or accepts that exact row if already present. It rejects a mismatched payload, confirms that no recovery artifact exists, and waits only long enough for the row to predate a full provider-clock second. It does not pre-wait recovery eligibility or capture a recovery timestamp.
- The bell publishes one common monotonic deletion barrier. Each lane deletes the exact row and captures `recovery_at = floor(observed_at) - 1 second` in the same PostgreSQL statement; its timer includes eligibility waiting, restore/readiness, TLS, and both verified reads.
- Lakebase requests a branch at `spec.source_branch_time`; Aurora requests a full-copy PITR recovery cluster; RDS requests a PITR restore. AWS requests use explicit `RestoreToTime`; Round 3 does not request Aurora copy-on-write.
- A lane closes its deletion session after commit, then stops only after a fresh recovery connection reads the exact recovered order and a fresh source connection still proves it absent. READY/AVAILABLE never stops a clock.
- Fairness is explicit: same exact row, one deletion barrier, eligibility + recovery + verified read timed, and the source remains deleted.
- Re-do deletes only owned recovery artifacts and reconciles only the exact synthetic row.
- **Throw in the towel** freezes the public evidence of the running bout. Either lane may have finished first. An active lane keeps a lower bound, for example `>90.00s`. A lane still at the pre-bell recheck has no timing to censor. Fewer than two first actions means the launch skew is unknown, not zero.
- The towel stops only unfinished recovery work. In-flight provider mutations must settle before ownership-scoped cleanup removes artifacts and reconciles the exact synthetic row. Leaving the result screen does not release a ring: a cleanup failure keeps the round fenced for retry.
- The receipt distinguishes the presenter's cutoff, the exact time of any verified lane, and each unfinished lane's own lower bound. If neither lane verified, there is no winner. The same rule applies to replay, the shared caption and the summary.

Round 4 is **Move lakehouse data into live applications**:

- Both lanes move one lakehouse change into a live application's database, reverse ETL / OLAP → OLTP. Lakebase uses its managed synced table. AWS uses an AWS Glue 5.0 Spark job that reads the same Delta table's change feed straight from S3 and upserts into the selected Aurora or RDS database over JDBC. AWS moves the data: a Databricks pipeline writing into Aurora would be Databricks moving it, and AWS DMS cannot read a lakehouse.
- **Both integrations start from parked at the bell.** Prepare starts nothing: it confirms both lanes are parked and every destination reads the sealed baseline. The bell starts both integrations and commits one Delta `MERGE` of the contracted customer risk-score row: score, model version and a per-bout nonce. The pattern also applies to segments, recommendations, fraud flags, pricing, and inventory.
- Each lane's clock runs from the bell to the completion of its first fresh application read that returns that exact row. One verifier reads both destinations every 250 ms, over connections opened and woken before the bell, so no clock contains a database resume. Nothing else waits on a verifier's path.
- A bout's Glue run starts on a fresh checkpoint and reads the change feed from just after the version Prepare verified every destination holds, which is what a checkpointed stream resuming reads, and what Lakebase's pipeline reads.
- Resolution comes from evidence. A lane wins only when its first exact read completed before the other lane's last miss began; anything closer is `WITHIN MEASUREMENT RESOLUTION`. A lane that runs out its 900 s bound gives the other a lower bound, never a margin, and a lane that errors measures nothing, so nobody wins over it.
- The setup asymmetry is shown, never hidden. Lakebase's lane is one synced table. The AWS lane needs a Glue job per competitor and its script, an IAM role that reads the table's files from S3 around Unity Catalog, an isolated subnet with its own route table and S3 endpoint, a Glue security group and a database ingress rule, a Glue connection with a writer role, and a target table with its ledger. The installer builds all of it and proves each job once; nothing is created per bout.
- Lakebase's own Reverse ETL sync figure, from the synced table's timestamps, is shown as Lakebase's alone and never compared.
- After the result the row is restored while both lanes still run, and both are parked. Round 4 has no re-do: after a bout both integrations are running, so a re-do could not start cold. Racing again is a new bout.
- An installation without the AWS lane races Lakebase alone. The competitor lane says the lane is not installed and why, and no margin is claimed.

Round 5 is **Ready a pooled application path**. Each lane readies a pooled path and proves it
by holding exactly 10,000 client connections:

- One bell starts both lanes in the same server event-loop turn. Each clock runs from that bell to the server's observation of exactly 10,000 authenticated client connections held at once on that lane. Each lane has its own clock and its own sealed runner, and neither waits for the other: a finished lane's clock stops while the other keeps running from the same bell.
- Lakebase's first post-bell operation is the dispatch to its runner. Workers open retained clients in waves through the included pooled endpoint. Sampled queries run during the hold, not as a special transaction on the first client. There are no per-bout pooling infrastructure mutations on this lane.
- On AWS and Azure, after 30 seconds or more of dwell, the Lakebase runner first checks the direct host with a separate observer connection. The wait is on Lakebase's clock, after the bell, for at most two minutes. The connection closes before the workers launch, and does not count toward the client target or its retry budget.
- On Google Cloud both databases start warm. Prepare wakes the fixed 2 CU Lakebase endpoint and holds a separate direct connection outside the timing. AlloyDB's managed pool is proved off before the bell. The bell requests one instance update. The retained clients wait for a separate probe through the pool to commit and close, the update to succeed, and the instance settings to match. Observation and reply delays count on AlloyDB's clock.
- The selected Aurora/RDS lane's first timed AWS mutation is `CreateDBProxy`, issued after the bell. The lane then configures the Proxy's target group with the sealed pool settings, 90% maximum connections and a 120-second connection-borrow timeout, and registers the selected database. Its runner is dispatched only after the Proxy, its target, and the static network fixtures sealed at install all verify exactly. The AWS clock includes building the Proxy.
- IAM service role, runner permission, dedicated proxy credential secret(s), and the Proxy's static network fixtures are sealed install-time prerequisites outside the clock. They are required configuration, not timed mutations. The AWS design still adds RDS Proxy, Secrets Manager, IAM, and network configuration; RDS Proxy and Secrets Manager are incremental billable services.
- On AWS both runners are `c7i.2xlarge` instances running the same Python 3.12 client with TLS `verify-full` and the same explicit `sslrootcert`. A lane may retry at most 100 connects, at most three per client, and only for a login the pooler or the regional front door refused or dropped before it completed. Every retry is inside the clock and reported on the lane. Credentials, SCRAM, TLS identity, protocol shape, and login timeouts are terminal on the first failure. The [Google Cloud rules](docs/GCP.md#what-each-rounds-alloydb-lane-discloses) describe its TLS difference and extra retryable login failures on both lanes.
- A held client the server resets (a pooled endpoint reset one of 10,000 held connections now and then, and failed the bout for it) is logged back in, in its own slot and on its lane's clock. It keeps trying for about 30 seconds (seven tries), because a pooler at its exact client cap can go on counting the connection it reset for a while, and every try is a retry within the lane's budget. The lane's clock stops only when all 10,000 are held at once, so the reset's cost is that lane's. A reconnect once the 30-second hold has begun starts the hold again, so a verified lane still held all 10,000 clients for 30 seconds at once. Reconnects that are still restarting the hold two minutes past its 30 seconds fail the lane. The result, the replay and the receipt say how many held connections the server reset and the runner reconnected; one that can't be reconnected still fails the lane.
- A lane verifies only when exactly 10,000 clients are initiated, authenticated, distinct, and held at once with zero terminal failures, and every held client the server reset was reconnected; all of them then hold for at least 30 seconds; 64 of 64 sampled queries succeed; and a direct `pg_stat_activity` observer, on its own role and connection, sees fewer PostgreSQL backends than clients. Identity, fairness, telemetry, hard-safety, and cleanup gates must also pass. 9,999 fails.
- Launch timing is recorded, not scored: the two lanes' workflow starts after the bell (target ≤ 10 ms apart), `CreateDBProxy` within 100 ms of the bell, and each lane's first-launch spread across its four worker shards (target ≤ 10 ms). A miss is a scheduling advisory and never voids an exact result, because the delay is already charged to that lane's own clock.
- A winner and margin appear only when both lanes verify. A one-sided exact result may remain visible but never declares a winner, and a lane failure or a towel declares no winner and no margin. Reaching 10,000 clients before an interrupted hold preserves the exact observed gate time, not a verified hold. Only an unreached gate can have a lower bound.
- Cleanup closes clients, deregisters the target, deletes the per-bout Proxy and every journaled per-bout resource in reverse dependency order, and proves exact absence. Only that proof re-warms Round 5, automatically, for the next bout, which creates a new Proxy; a Proxy is never reused.
- Until cleanup proves absence, Round 5 stays closed and retries on its own; a terminal cleanup block needs an operator. The bout's posted result and receipt do not change while cleanup runs.
- RDS Proxy is the managed AWS pooling option selected for this reference path, not a universal Aurora or RDS requirement. Direct connections, an existing Proxy, PgBouncer, application pooling, and transaction throughput are not compared.

Round 6 is **Move live application data into the lakehouse**:

- Both lanes move one live checkout from an application's database into the lakehouse, OLTP → lakehouse analytics, each into a Delta history table read on the same SQL warehouse. Lakebase uses its built-in change feed (CDF). AWS uses AWS DMS, which captures the change from the selected Aurora or RDS database's write-ahead log into S3, and an AWS Glue 5.0 job that appends it to a Delta table Unity Catalog reads as an external table. AWS moves the data, as in Round 4, in an open table format.
- **AWS starts cold at the bell; Lakebase's feed is always on.** Lakebase's change feed is part of the database: it has no start or stop, and it streams continuously. The AWS lane's DMS task and Glue job are parked between bouts and started at the bell, so the AWS lane's clock contains their start. The card says so, and What It Cost states what keeping the Glue job running all day would cost.
- **Google Cloud:** the bell requests Datastream resume and then submits the Serverless Spark batch without waiting for a file. The batch checks for the bout's files while the stream starts. The installer can reuse a prior baseline backfill, but a live bout still needs a new checkout with its own nonce.
- Prepare starts nothing. It confirms Lakebase's feed is streaming, the DMS task is stopped and the Glue job has no run, and every source and history holds the sealed baseline. It removes any order an interrupted bout left behind, and only orders a bout wrote.
- The bell commits the same $84.50 checkout, with a per-bout nonce, on both sources at once, and starts the DMS task and the Glue job. Each lane's clock runs from the bell to its first read of that exact order, as one insert, in its own Delta history table. The same query reads both tables every second, on the same warehouse. The two commits' acknowledgment times are recorded, never scored: each lane's clock already contains its own commit.
- A separate checkout must also commit and read back on each source, as a correctness guardrail. This does not claim measured throughput, p99 impact, or zero production impact.
- Resolution is Round 4's evidence rule. A lane wins only when its first exact read completed before the other lane's last miss began; anything closer is `WITHIN MEASUREMENT RESOLUTION`. A lane that runs out its 900 s bound gives the other a lower bound, never a margin, and a lane that errors measures nothing, so nobody wins over it.
- The setup asymmetry is shown, never hidden. Lakebase's lane is its change feed on the source table. The AWS lane needs, per installation, a DMS replication instance, a subnet group of two isolated subnets with their own route table and S3 endpoint, and a bucket. Per competitor it needs a logical-replication parameter group on the database, a capture role, DMS source and target endpoints, a CDC task with its standing replication slot, a Glue job, and a Unity Catalog external table over its Delta table, behind a read-only storage credential and external location. The installer builds all of it and proves each competitor's pipeline once; nothing is created per bout.
- Each history keeps its own shape: Lakebase's feed writes a change type and LSN, and DMS writes an operation and commit timestamp. The claim is the order's delivery, not identical tables.
- After the result the bout's orders are deleted from both sources and the AWS pipeline is parked. The deletes are captured at the next bell; a per-bout nonce keeps an old row from ever matching.
- An installation without the AWS lane races Lakebase alone. The competitor lane says the lane is not installed and why, and no margin is claimed. No dollar savings are claimed either way.

Round 1 re-do is a different contract: each lane's clock starts when that
lane's final data-plane connection closes and independently freezes at its
confirmed idle/scale-zero evidence. The browser advances every still-live lane
from one shared UI tick; any fixed display offset comes only from the two
lane-close times and is disclosed under **More Details**, not projected beside
the clocks. The first terminal snapshot latches that lane's stop time and
elapsed value; later polls, duplicate events, stale snapshots, and refresh
reconciliation cannot move it while the other lane continues. A shared overall-cooldown
origin is deliberately not used, because it would erase real time when
Lakebase's connection closed—and may already have returned to IDLE—before the
other lane finished. A documented provider transition after the lane close may
set an exact end; stale or semantically ambiguous metadata cannot. In that case,
repeated read-only IDLE observations stop an explicitly labeled observed
upper-bound clock. The setup still uses each product's shortest native automatic
suspension timeout—60 seconds for Lakebase and 300 seconds for Aurora Serverless
v2—rather than making Lakebase wait five minutes for cosmetic parity. RDS is
explicitly `NO SCALE-TO-ZERO`, not falsely reported as idle.

## Experience contract

Backstage setup may select:

1. One competitor: Aurora Serverless v2 or RDS PostgreSQL.
2. Exactly one primary persona and at most two secondary personas.
3. One to three customer priorities: cost, simplicity, and/or performance.
4. One recommended round, with an explicit operator override before arming.

The retro title, matchup, ringside personas, and bell are a short setup ritual. The proof never leaves that world: ringing the bell cuts into one 8-bit ring with pixel database fighters and equally weighted red and blue corners. Once timing begins, the audience sees only:

- one task name;
- two equally weighted product lanes, with a timer only for each eligible participant;
- one final fairness line and one remembered result;
- in Round 5 only, a clearly separated scored 10,000-client panel, a supporting pooled-path readiness panel, and compact required component disclosure.

No chat, charts, unrelated infrastructure inventory, health bars, cumulative score, fake progress, or scrolling UI appears in the measured proof.

Setup progress is browser-native. Back and Forward restore the prior screen, while opponent, priorities, personas, round override, sound, and the last safe setup location survive a reload. Armed, running, and completed sessions are never revived from browser storage; a reload from a live stage returns safely to the fight card and requires a fresh arm.

## Persona contract

Persona selection changes discovery order, vocabulary, recommended round, and the presenter's role-specific talk track. It never changes the task, verifier, timestamps, receipt, or result.

**Explain to the room** is a minimal, audience-facing briefing that can be projected or shared. It reads top to bottom in the order a presenter speaks it:

1. `FOR THE <ROLE>` with the role's portrait and nickname, plain `COST`, `SIMPLICITY`, and `PERFORMANCE` chips for the priorities the room picked, then the two clocks as the replay scores them (one tile per lane, lane-colored; a floor such as `>90.00s` is marked a floor on its own tile), and a compact text-only role switcher only when supporting voices were selected.
2. **WHAT HAPPENED** — one line a person would say out loud, with the bout's numbers early and the measured boundary last; at most 55 words. Round 5 may use up to 90 because two clocks, the setup inside one of them, that the 10,000 are client connections and not backends, and what was not measured must all remain visible. It is the only block that changes with the outcome.
3. **WHY IT MATTERS TO YOU** — one or two sentences to the selected role about the stakes of the round, in the second person, at most 36 words.
4. **YOUR PRIORITIES** — one labeled row per priority the room picked, in the order cost, simplicity, performance, each at most 40 words and concrete to the round: cost says what is billed and what stands, simplicity what has to be built and owned, performance what the clock covered and left out.
5. **ASK THE ROOM** — one natural invitation to discuss, at most 18 words and exactly one question mark.
6. `B · BACK TO THE RING`.

The copy is three small reviewed JSONL files: a result line per round and outcome (33 shared lines), a role line per round and role (60), and a lens line per round and priority (18). Each record carries a `competitor` scope: `*` is the line every bout reads, and a variant for `aurora`, `rds`, `azure`, or `alloydb` exists only where the shared line names the other side's stack and the other edition's stack is a different thing. Every key must have its `*` line. The frontend parses the three files once into typed lookups, pins their hashes, classifies one generic evidence shape, and applies a small six-round contract layer. Main verdicts, Ringside, receipts, sharing, and scorecard eligibility consume that same decision; no second handwritten winner classifier or generated copy layer exists.

The result line is interpolated from the session; a missing token is an error, never a blank. It is invariant across role and priority for the same session. Role and lens lines are written about the round, never this bout's verdict: they name no winner, margin, or elapsed time, so a stopped, failed, or no-result bout reads them without inheriting success language, and only the result line says what happened. A line that declares nothing opens with `No result.` A towel reports the actual cutoff and any censored lower bounds as floors, not times.

Every block is dual-use: a presenter can read it verbatim without sounding like backstage instruction, and an attendee can read it silently and understand what happened and why it may matter. Visible copy never exposes template machinery or labels people as a persona, consumer, or beneficiary. Relevance is framed for the selected role and tested through the room question rather than asserted as fact. Lower bounds and material caveats are explained in plain language inside **WHAT HAPPENED**.

The dialog renders no priority cards, accordions, nested details, success measure, universal disclosure stack, or supporting priority list. Material caveats live directly in **WHAT HAPPENED**. **Instant Replay** is the play-by-play: the scoreboard figures, then every call in the order it happened with its reading on the bout's clock (the bell, each lane's pooled path or copy or wake, each clock stop, a towel's floor, a failed cleanup), then **FINAL CALL**, which is the same sentence **WHAT HAPPENED** opens with, followed by one collapsed **VIEW FULL EVIDENCE** boundary. A call that was not stamped against the bell's clock (a legacy Round 5 fan-in from its own shared start, a failure with no time) keeps its place in the sequence without a reading. The **Ringside commentator** bar during a bout speaks the same way: one headline call for where the bout stands, then one plain line per lane, with the server's status appended only where it adds a reason. That boundary contains configured capacity, exact calls, timestamps, lane facts, and Round 5's full bell-to-10,000-client proof without nested accordions. Descent, bout, standing, and pricing-receipt evidence remains in **What It Cost**, and the portable exact result remains in **Share Receipt**.

Cost language distinguishes measured rates, standing or per-event spend, and measured wait. Operator toil remains unmeasured unless executed steps are counted; cost of delay remains a discovery question. Performance names the exact executed stop boundary. Simplicity names concrete tools, tickets, runbooks, approvals, steps, handoffs, and owners without treating demo automation as proof of customer simplicity. A new acceptance condition requires a new round and explicit re-arm.

The source registry is `config/personas.json`. Authored Tiger Team content remains distinguishable from Anti-Demo drafts.

Each persona carries a `pain` line: one short, in-voice sentence naming the problem that persona lives
with. It is the only presenter copy rendered *before* selection — the roster card shows portrait,
nickname, role, and `pain`, so an audience member can recognise themselves at pick time rather than one
screen later. A `pain` line names a pain; it must not promise a capability no round demonstrates.

## Copy contract

One canonical phrase per concept. `VERIFIED` is a technical state, not a slogan; the two must never
be substituted for each other.

| Concept | Canonical phrase | Where it may appear |
| --- | --- | --- |
| Banner promise | `SAME TASK · SAME DATA · ONE HONEST RESULT` | Title art and title screen only. Never on a receipt, verdict, or lane. |
| Fair-start contract | `FAIR-START CONTRACT · <round's own enumeration>` | Receipt footer, fairness line, recap page. Always label-prefixed so it reads as a contract, not a competing promise. |
| Lane proof state | `VERIFIED` · `COULD NOT VERIFY` · `UNVERIFIED WHEN STOPPED · LOWER BOUND` · `NOT SUPPORTED · N/A` | Per-lane status and per-lane receipt value only. |
| Round outcome | `RESULT DECLARED` · `STOPPED SHORT` · `NO WINNER DECLARED` · `NO RESULT DECLARED` | Verdict band, scorecard, recap exit label. |
| Provenance | `ONE LIVE RUN · NOT A BENCHMARK` plus the receipt ID | Receipt fine print, share copy, recap footer. |
| Idle floor is billed | `FLOOR IS BILLED · NOT FREE ON EITHER SIDE` | Round 1's return-to-idle screen only, directly under the idle-policy floor line. Never abbreviated to a claim that Lakebase idles free — it does not; Lakebase bills its 60s exactly as Aurora bills its 300s, and the only claim on this axis is the 5x ratio. Dollars-per-descent and their derivations stay behind "What it cost". |
| Round not runnable here | `NOT EXECUTABLE HERE · NO SEALED CONTRACT · NO TIMED RESULT` | A round whose sealed manifest contract is absent. Says *seal*, not *verifier*: Round 6 ships a verifier in every installation, while its live-validated v6 seal is a per-installation fact — a Round 4 re-seal that changes the sealed Round 4 identity drops it, and the round stops arming until setup re-seals it. |
| Databricks feature maturity | `PUBLIC PREVIEW` | The upstream product's own maturity only (Round 6 CDF). Never a statement about whether a round can run. |

Five variants are banned because each said something its own artifact could not support: a proof
state standing in for the banner promise, a lane status standing in for a receipt verdict, a round
title naming a result its contract refuses to score, a bare lane label that omits *why* there is no
time, and one word doing duty for both upstream feature maturity and this deployment's inability to
run a round.

The table above is the definition of record, and it is prose rather than a build gate. Nothing
in this repository scans for those five variants, and nothing fails a build on them: CI runs
four jobs — `hygiene`, `python`, `bootstrap` and `frontend` — and none of them reads copy. A
`check_copy.py` scan does exist, but it lives in a sibling scratch directory on the author's
machine, outside this repository, so a reader who clones this tree cannot run it; treat that
check as unavailable and read the table by hand. A deliberate exception ends the offending line
with `copy-audit: allow <rule-id>` — the marker that scan honours — and must update the table
above regardless, because the table is the part a reader actually has.

## Runtime architecture

```text
React audience/presenter UI
        -> FastAPI orchestrator
             -> dedicated Lakebase fenced lease (coordination only)
             -> Rounds 1-4 neutral async PostgreSQL client
                  -> Lakebase Autoscaling
                  -> Aurora Serverless v2 or RDS PostgreSQL
             -> Round 4 AWS Glue API (start and park the sealed job only)
                  -> Glue Spark job: the Delta table's files in S3 -> Aurora or RDS over JDBC
             -> Round 5 least-privilege STS role -> SSM
                  -> neutral m6i.large EC2 runner
                       -> Lakebase built-in pooled host
                       -> fresh per-bout RDS Proxy -> RDS PostgreSQL
                       -> RDS PostgreSQL direct (untimed observer/cleanup only)
```

The orchestrator remains the authority in both local and deployed operation. Both Round 5 lanes originate from the same sealed runner, and database credentials never return to the app or browser.

For **deployed** Round 5 the app does not assume the execution role directly, and the difference is what makes the round reachable from a container at all. The execution role's trust policy names exactly one principal and is sealed at first provision, so an app authenticating as itself can never be that principal. Instead an installation may seal a shared `anti-demo-runtime` role that both the operator's principal and the app's service principal are trusted to assume, and the execution role is then sealed to trust *the runtime role*. The deployed path is therefore **two STS hops**: ambient app credentials assume the runtime role, and the runtime role assumes the sealed execution role. `sts:GetCallerIdentity` returns the same sealed identity from the laptop and from the app, which is the property the seal actually checks. The shared role is created only when `ANTI_DEMO_RUNTIME_PRINCIPAL_ARNS` is set at first provision; it defaults to unset, and because the trust policy is sealed at first provision, adding it later is a fresh install rather than a repair.

One fenced lease in a separate Lakebase coordination endpoint serializes infrastructure-changing
work across users and app replicas. Databricks SSO owns the lease. Waiting users can inspect the
operator name/email, round, opponent, phase, heartbeat, and expiry; internal lease and fencing
tokens never enter browser payloads. `ARMED -> RUN_COMMITTED` is one atomic database update.

Production code has no simulation mode. Deterministic fakes exist only inside automated tests. UI preview states never display invented measurements.

## Technical integrity

- Monotonic server timing; ticking browser clocks are presentation only and are replaced by authoritative server measurements at verification.
- One start barrier with recorded launch skew.
- Same PostgreSQL major version where practical, schema, seed, TLS posture, SQL, nonce, and retry policy for timed participants.
- Fresh connections; pools and health checks are sealed before a cold-wake run.
- Timed database endpoints must resolve to the same cloud region; arming fails on a mismatch.
- Compute is capacity-matched on memory, and the configured sizes are disclosed on screen behind "More details" on every round. Lakebase runs `0.5–2 CU` (~1–4 GB), Aurora Serverless v2 runs `0–2 ACU` (~0–4 GiB), and RDS PostgreSQL runs `db.t4g.medium` (2 vCPU / 4 GiB) — one 4 GB/GiB ceiling on all three, single node and no HA on any side. A `capacity_parity` check fails `doctor` if either side drifts off that ceiling or below the 128-client Round 5 contract. These are deliberately *not* vendor defaults; each side's auto-suspend interval is instead that vendor's shortest supported value (Lakebase 60s, Aurora 300s, which is AWS's documented minimum, and provisioned RDS has no automatic idle pause at all).
- Each vendor's idle floor is also *priced*, not just disclosed, and neither side's floor is free. Round 1 shows one sentence — the floor is billed on both engines, Aurora's is 5x longer, and it is charged per descent rather than per day — with the arithmetic behind "What it cost". Per descent, Lakebase bills `$0.00046–$0.00185` (0.5–2 CU × 0.213 DBU/CU-hour × 60s ÷ 3600 × $0.26/DBU) and Aurora bills at most `$0.02` (2 ACU × $0.12/ACU-hour × 300s ÷ 3600). Aurora's figure is an **upper bound, not an estimate, and now a sampled one**. It does *not* decay ACU during the descent: CloudWatch caught two real descents (a sample taken in the author's own account; the raw CloudWatch note is a local run artifact and is not published with this repository, so treat the two dollar figures below as one installation's observation rather than a representative rate) and both stepped straight to a dead-flat `0.500 ACU` — a quarter of the ceiling — held it with zero connections for the whole way down, then went to zero in one move, costing `$0.005363` and `$0.009508`. So `2 ACU × 300s` overstates because of a measured plateau, not because of an unobserved curve; at a `2 ACU` plateau the same arithmetic would be exactly met rather than conservative, which is the reading the retired "decay" wording was hiding. Two measured things the figure does not cover: the writer first holds its *bout* plateau (~`1.5 ACU`; `2.00` only transiently) after the app disconnects — 172s on one Round 1 return-to-idle wait — before the floor's clock starts at all, and those two descents ran 5 and 15 minutes against the same 300s product floor, so 300s is AWS's documented minimum rather than an observed duration. The low bound stays `$0` because Aurora's minimum capacity is 0 ACU and every parked bucket reads bit-exact zero, so no claim is made that Aurora burns compute indefinitely while idle — but a running Serverless v2 writer cannot report below `0.5 ACU`, so an actual descent cannot bill less than `$0.005`, and the on-screen band reason says so beside the band. Provisioned RDS carries the unconditional case — it cannot descend at all, so it bills every hour of every day. Compute only; storage bills on all three regardless of idle state and is a separate line. `server/descent_cost.py` derives every figure from `server/capacity.py` and `server/cost_model.py`, so a resize or a price change moves the box, the disclosure and the arithmetic together.
- Secrets never enter browser payloads, logs, Terraform output, or committed files.
- Coordination traffic never touches or wakes the measured Round 1 Lakebase endpoint.
- Every live phase has a bounded lease; active work heartbeats it and abandoned work expires.
- Aurora ingress is restricted to a sealed allow-list; never `0.0.0.0/0`.
- Aurora and direct public RDS ingress admit the operator's exact current `/32`, plus — on an installation that seals them — the four Databricks-published serverless egress prefixes for the workspace's region, which is what lets the deployed app race an opponent over TCP 5432 at all. Both sets are sealed into the manifest and applied to the database security groups by Terraform; neither permits broad CIDR ingress, and the egress prefixes are the vendor's published ranges rather than anything this project chooses. An installation that seals no egress prefixes admits the operator `/32` alone, and its deployed app is refused every AWS-backed round at the network: Rounds 1, 2, 3 and 5, and Round 4 wherever its Glue lane is sealed. RDS separately accepts scored PostgreSQL traffic from the owned proxy security group and direct observer/cleanup control traffic from the owned runner security group.
- Every baseline resource is tagged and persisted in the manifest. Per-bout resources are ownership-tagged and tracked only in the server-side cleanup journal; cleanup remains ownership-scoped and dry-run first, and journal details never enter browser payloads.
- Interrupted provisioning resumes from the same manifest and revalidates both identities before changing resources.
- Round 5 cannot arm without a complete secret-free clean-baseline manifest v5 sealing the runner baseline, exact app-assumed execution role, SSM document and harness digests, returned Lakebase hosts, install-time IAM/credential prerequisites, and every frozen proof constant. Earlier manifests do not prove the clean baseline. Per-bout security-group/rule, Proxy, target-group, and target identifiers remain internal and never enter browser payloads.
- Dedicated proxy credential secret(s) are populated and sealed at install time, outside the bout clock; credential values never enter Terraform state, the manifest, logs, browser payloads, or command output.
- The Round 5 app-assumed role can orchestrate only the sealed runner and ownership-scoped per-bout setup workflow. It cannot read database secrets. The runner permission is sealed at install time and permits access only to the dedicated proxy credential secret(s).
- Both Round 5 lanes must use the same sealed combined trust-bundle path and SHA-256 as `sslrootcert` with TLS `verify-full`; trust material is installed before readiness and cannot be downloaded during the proof.

## Definition of done

- Ten consecutive successful end-to-end Aurora rehearsals.
- Three consecutive `reset -> arm -> run` cycles without manual intervention.
- `doctor` detects expired auth, changed egress IP, missing resources, nonzero compute, open connections, and bad seed state.
- Every cloud wait is bounded and produces a useful error.
- A failed lane stays visibly failed.
- The RDS capability lane stays visibly untimed and never displays `0.00`.
- Round 1 re-do stops each clock only at independently confirmed idle/scale-zero.
- Round 2 re-do stops each clock only after its owned isolated environment is confirmed deleted.
- Round 3 re-do stops each clock only after its owned recovery environment is confirmed deleted.
- Ring Again repeats the exact completed matchup only after cleanup proves a clean baseline; it creates a new bout and never reuses the prior Proxy, even if browser history or setup selections changed.
- No secrets in UI, logs, committed files, or test snapshots.
- Audience view works at 1920x1080 without scrolling.
- Cleanup confirms no demo-owned AWS or Databricks resources remain.
- Round 5 declares a winner and margin only when both lanes reach and hold exactly 10,000 authenticated client connections, every hold, sample, multiplexing, identity, fairness, telemetry, and cleanup gate verifies, and the AWS lane's Proxy was first created after the bell, under the frozen contract.

## Explicitly out of scope for V1

- DynamoDB, Aurora DSQL, and self-managed PostgreSQL.
- Runtime LLMs or generated talk tracks.
- Raw TPS bakeoffs, migration claims, or preview-dependent hero flows.
- Provisioning inside the timed race.
