# Round 5: bell-to-10,000 protocol

Protocol: `round5-bell-to-10k-v4`

Normative implementation contract: `docs/ROUND5_BELL_TO_10K_DESIGN.md`.

This document is the concise operator-facing protocol. The v4 bell-to-10k design in
`docs/ROUND5_BELL_TO_10K_DESIGN.md` is the normative, authoritative contract wherever additional
detail is required. (The `_v3` suffix on the runtime wire names below — `run_lane_v3`,
`round5-resident-control-v3` — is the resident control wire-contract version and is current under
this v4 protocol; it does not refer to an older design.)

## Lifecycle

Round 5 is prepared automatically:

```text
WARMING -> READY -> CLAIMED -> RUNNING -> CLEANING -> WARMING
```

Startup and exact cleanup both wake the durable installation-scoped warm coordinator. Session
creation, round selection, `/arm`, and `/run` never perform slow warm work. A stale or missing warm
generation disables Round 5 while the coordinator repairs it backstage.

`/arm` is an idempotent, O(1) compatibility claim against an already-`READY` generation. It performs
coordination-store compare-and-swap only: no AWS, Databricks, SSM, hostname discovery, capacity
measurement, credential minting, or topology scan.

A warm generation proves:

- distinct Lakebase and competitor `c7i.2xlarge` physical runners, their boot identities, installed
  images, and one-lane capacity receipts;
- the Lakebase pooled/direct bindings and credentials;
- both Aurora and provisioned-RDS source, role, secret reference, TLS, auth, VPC, subnet, and static
  Proxy-network fixtures;
- exact absence of every per-bout RDS Proxy and mutable Round 5 journal debt;
- fresh rotating control-plane and per-runner dispatch capsules.

Warming never creates the per-bout Proxy.

## Bell and clocks

The accepted durable bell transition creates one `bell_id`, one UTC display timestamp, and one
server monotonic origin. Both lane gates are released in the same event-loop turn. `/run` returns a
`RUNNING` projection immediately and awaits no provider or lane work.

Both large UI clocks always mean:

```text
accepted bell -> server observation of exactly 10,000 authenticated, simultaneously held clients
```

They advance from the first `RUNNING` response, before provider progress exists. A terminal lane
stops at `bell_to_10000_observed_ms`; its sibling continues from the same bell. Browser interpolation
uses `performance.now()` seeded from the server floor, accepts only non-regressing revisions, and
never changes the clock to setup time or runner-local ramp time.

## Setup launch contract

The setup phase (`round5-fanin-v4`) scores each lane's setup from one shared monotonic `T0`. The
contract draws one hard line: **evidence/anti-cheat validity (FATAL) is separate from scheduling
conformance (ADVISORY).** A scheduling-SLO miss must never erase an exact, honestly-obtained
10,000-client proof; a slow Aurora is the *result* of the round, and every operational delay is
already charged to that lane's own bell→10,000 clock, so it cannot advantage the slow lane.

### Fatal evidence / anti-cheat invariants (void the bout)

- The per-bout RDS Proxy is absent before the bell; a warm generation proves absence.
- `CreateDBProxy` is the **first timed post-bell AWS mutation**, and its request boundary is
  genuinely observed: `create_db_proxy_requested_ns` must be **present** (a missing stamp on the AWS
  competitor is fatal — `create_db_proxy_missing` — because the one timed mutation the round measures
  was never observed; a skipped or pre-adopted Proxy presents exactly this way) and **not before
  `T0`** (a pre-bell stamp is fatal — `create_db_proxy_pre_bell` — a pre-bell request or wrong clock
  domain).
- `workflow_launched_ns` is stamped `≥ T0`; a pre-`T0` stamp is fatal (`workflow_launch_ordering`),
  because it would corrupt the shared-`T0` elapsed and skew maths.
- The exact stop gate verifies (`stop_gate_evidence`), inside the 30-minute deadline
  (`setup_deadline`), after the workflow launch (`stop_gate_before_workflow_launch`), with public
  evidence that survives redaction (`public_fact_key_rejected`).
- Downstream: exactly 10,000 initiated/authenticated/held/peak-retained per lane, the full 30-second
  hold, 64/64 sampled queries, empty `telemetry_failures`, and valid pooled-binding/proof seals.

### Advisory scheduling-conformance quality bars (never void the bout)

Both stamps below are lower bounds taken right after the shared gate releases; a miss is
host-scheduling jitter, not a cheat, and is recorded as a non-fatal advisory (surfaced in the
detailed play-by-play, never as a FAILED header or share card):

1. **Inter-lane workflow-start skew ≤ 10 ms** (`workflow_launch_skew`). A larger skew is advisory on
   both lanes; the comparison is still declared for an exact pair.
2. **`CreateDBProxy` requested ≤ 100 ms after the bell** (`create_db_proxy_window`, reference =
   bell/`T0`, stamped at the request boundary `create_db_proxy_requested_ns`). A present, `≥ T0`, but
   slower request is advisory. The observed latency is published as
   `create_db_proxy_request_delta_ms` so "12 ms vs an advisory 163 ms" is directly visible.

Implementation note: the journal-before-AWS durability write (fence + duplicate-ordinal read +
durable `CREATE_INTENT` commit) is **pre-committed before `T0`** inside `setup()`, so the mandatory
coordination hop is not charged against the 100 ms advisory and the post-gate path issues the direct
`CreateDBProxy` call with no awaited coordination I/O in front of it. This keeps `CreateDBProxy` the
first post-`T0` AWS mutation while removing the cold-connection latency that used to breach the
advisory.

Two design SLOs remain observed-only (never scored gates): the Lakebase `run_lane_v3` dispatch
≤ 100 ms after the bell, and the competitor `run_lane_v3` dispatch ≤ 100 ms after the Proxy
control-plane gate. They are visible in the `round5_runtime` snapshot; a missing or late dispatch
cannot produce an exact 10,000-client runtime lane, which is itself a fatal downstream gate.

Changing either advisory threshold, `deadline_seconds`, or the evidence-vs-scheduling semantics tag
reseals `SetupPhaseContract` (`advisory_request_launch_delay_ms`,
`advisory_workflow_launch_skew_ms`, `deadline_seconds`) via its `sha256`.

## Lakebase lane

The first post-bell external operation is the deterministic `run_lane_v3` dispatch to the dedicated
Lakebase runner. Its four workers open and authenticate retained clients in waves through the
included pooled endpoint. The first login is a progress milestone, not a special readiness
transaction. The 64 sampled queries run during the hold. There is no post-bell host discovery,
STS call, capacity preflight, or standalone verification transaction of the pooled path.

On AWS and Azure a Lakebase compute suspends 60 seconds after its last query (the installer's
`LAKEBASE_SUSPEND_SECONDS`), and the runner's last query before the bell is its observers'
preflight, made when the arm stages it. So a runner released 30 seconds or more after its workers
reported ready (`LANE_DATABASE_WAKE_AFTER_DWELL_SECONDS`) first makes sure Lakebase answers: it
opens one new connection on the observer's direct path (the observer role on the direct host, with
the observer's own login and its retries), runs `SELECT current_user`, closes the connection, and
only then releases its four workers together. The wait is after `T0`, so it is on Lakebase's clock,
inside bell to 10,000 and the runner's ramp time; the step does nothing before the bell and keeps
nothing awake while the round is armed. It lasts at most 120 seconds from the release
(`OBSERVER_READY_TIMEOUT_SECONDS`, the patience the observers get at the arm). A query that fails as
the server going away, or does not answer within 20 seconds, is asked again on a new connection.
At the limit the lane fails as `lakebase_database_wake_timeout`, an error that is not the server
going away fails it as `lakebase_database_wake_failed`, and a towel ends the wait at once; in all
three no client is opened. A runner released sooner is released as it always was: its compute
cannot have suspended. The competitor lane has no such wake step. Each wait leaves one
`FANIN_DATABASE_WAKE_TRACE_JSON` line in the runner's log: the dwell, the wait, the logins and the
outcome.

## Google Cloud start and gate

Both databases start warm. Prepare wakes Lakebase on its direct host (fixed 2 CU) and keeps it
awake with a separate connection. This starts before the bell and does not count toward the
pooled-client target. The GCP runner disables the late-bell wake above. Losing the hold before
release blocks the launch.

AlloyDB starts with its managed pool off. After the bell its runner probes port 6432 and closes
that probe connection. The lane does not release retained clients until the probe has committed,
the pool update has succeeded and the instance settings have been confirmed. The App waits for
the matching request ID; observation delays count on the lane's clock. See [GCP.md](GCP.md)
for its TLS and login-retry differences.

## AWS lane

The first timed AWS mutation is `CreateDBProxy` with the deterministic bout identity and the sealed
static network fixture. The selected Aurora/RDS lane dispatches `run_lane_v3` immediately after all
of these exact gates pass:

- expected Proxy identity and endpoint are `available`;
- the default target group has the sealed pool settings;
- exactly the selected source is registered and `available`;
- engine family, role, secret/auth, TLS, VPC, subnets, Proxy group, database group, and runner group
  match the claimed warm receipt; and
- journal ownership and the bout fence are current.

Once released, the competitor workers use the same client launch and hold checks as Lakebase.
They do not wait for Lakebase.

## Physical runners and idempotency

Each lane has a distinct physical runner, adapter, lock, durable job registry, progress stream,
active identity, task, cancellation owner, and settlement deadline. Capacity projects one 10,000
client lane per runner.

The logical job identity is:

```text
sha256(protocol + warm_generation + bell_id + lane_id)
```

The runner atomically owns or rejoins the job before opening any socket. Repeating an ambiguous SSM
send with the same job ID returns or waits for the existing logical job; a different prepared-request
digest is refused. Result and state remain queryable from the persistent registry after the first SSM
invocation exits.

## Exact proof gates

A lane verifies only when all of these hold:

- exactly 10,000 initiated, authenticated, distinct, and simultaneously retained clients;
- zero terminal failures and hold disconnects;
- at most 100 retried connects per lane (`MAX_RETRIES`, split evenly across the four shards,
  at most three per client), and only for a login the pooler or the regional front door refused
  or dropped before it completed (PgBouncer's `08P01`, `53300`, `57P03`, a reset or refused
  socket). Credentials, SCRAM, TLS identity, protocol shape and login timeouts stay terminal on
  the first failure. Every retry is inside the timed window and reported on the lane as
  "Failures / retries". Zero until 2026-09-26: the Lakebase pooler's documented ceiling is
  exactly the 10,000 clients a lane opens, and one refused login failed a whole bout;
- at least a 30-second hold;
- 64/64 sparse queries;
- multiplexing, identity, observer separation, clean-start, fairness, versioned hard-safety
  evidence, and cleanup gates; and
- no measured memory-reserve, file-descriptor-reserve, or ephemeral-port-reserve exhaustion.

Each of the four worker shards must first prove exactly 2,500 initiated, authenticated, and
currently held clients. After all four proofs arrive, every shard re-reads its live sockets and
publishes a fresh `HOLD_PREPARED` proof. Only those four fresh proofs can commit the one shared hold
epoch. A disconnect, hard-safety failure, connection/protocol failure, cancellation, worker crash,
or the one absolute run deadline aborts before the hold and sampling barrier.

Event-loop lag, host scheduling delay, CPU utilization, calibration time, and selector/fanout
timing are advisory pacing signals. They may reduce future admission concurrency and remain visible
in the evidence, but they never cancel admitted connections, block the hold, shorten the 30-second
hold, suppress the 64 samples, or invalidate an otherwise exact result. The 50 ms event-loop and
0.85 CPU thresholds remain adaptation thresholds, not pass/fail gates. First-launch skew is the same
class of signal: missing or non-finite `launch_skew_ms` fails closed as incomplete evidence, but
exceeding the 10 ms advisory target (`advisory_launch_skew_ms`, sealed with
`launch_skew_semantics: advisory_scheduling_not_fatal`) does not. The public contract still emits
`max_launch_skew_ms` as a compatibility alias of that advisory target; it is not a fatal validity
max. Unknown safety codes fail closed as protocol errors; they are never classified by string prefix.

9,999 fails. A one-sided exact result may remain visible but never declares a winner.

## Failure and cleanup

A fatal lane failure fences new dispatch, stops the sibling and outstanding Proxy work, and enters
cleanup. Every terminal path—verified, failed, toweled, lease loss, or restart—settles or records
both logical runner jobs, deregisters/reset targets, requests Proxy deletion, tears down mutable
resources in reverse dependency order, and proves exact absence.

Terminal publication is absorbing for one bell. It closes progress ingestion before cleanup starts,
allocates the next canonical revision under the session lock, and preserves the terminal verdict
while cleanup state changes. A late progress callback cannot resurrect `RUNNING`; a towel request
that loses the race to a terminal result returns that authoritative result idempotently.

Only that exact proof commits `CLEANING -> WARMING(N+1)`. It closes the old claim, increments the
generation, clears cleanup debt, and wakes the coordinator automatically. No operator action starts
the next warm.
