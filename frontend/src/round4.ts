import type {
  CooldownLaneSnapshot,
  CooldownSnapshot,
  DemoSession,
  LaneSnapshot,
  MetricValue,
  RedoSnapshot,
  RunEvent,
} from './api/types'
import { byCompetitor } from './competitor-kind'

export const ROUND_FOUR_ID = 'put_model_score_in_app' as const

export function isRoundFour(
  session: DemoSession | null | undefined,
): session is DemoSession & { round: DemoSession['round'] & { id: typeof ROUND_FOUR_ID } } {
  return session?.round.id === ROUND_FOUR_ID
}

/**
 * The integration each Round 4 lane races, printed under that lane's database.
 *
 * The lane's own name stays the database the application reads (Lakebase, or the
 * matchup's Aurora, RDS or Azure PostgreSQL), because that is where the clock stops.
 * What moved the row there is the stack, and it is the only thing the two lanes do
 * differently: AWS's Glue job, Azure's Data Factory data flow, or GCP's Serverless for Apache
 * Spark batch.
 */
export function roundFourStackLabel(
  session: Pick<DemoSession, 'competitor'>,
  laneId: 'lakebase' | 'competitor',
): string {
  if (laneId === 'lakebase') return 'Lakebase synced table'
  const name = session.competitor.short_name
  return byCompetitor(session.competitor.id, {
    aurora: `AWS Glue → ${name}`,
    rds: `AWS Glue → ${name}`,
    azure: `Azure Data Factory → ${name}`,
    alloydb: `Serverless Spark → ${name}`,
  })
}

/**
 * A Round 4 lane's integration as the ring, the receipt and the replay label it.
 *
 * Both integrations cold start at the bell, and the result is only fair with that
 * said, so each lane carries it beside its own name rather than in a caption.
 */
export function roundFourLaneLabel(
  session: Pick<DemoSession, 'competitor'>,
  laneId: 'lakebase' | 'competitor',
): string {
  return `${roundFourStackLabel(session, laneId)} (cold start)`
}

export function metricValue(
  snapshot: Pick<DemoSession, 'metrics'> | Pick<RedoSnapshot, 'metrics'>,
  specId: string,
): MetricValue | undefined {
  return snapshot.metrics?.find((metric) => metric.spec_id === specId)
}

export function metricDisplay(
  snapshot: Pick<DemoSession, 'metrics'> | Pick<RedoSnapshot, 'metrics'>,
  specId: string,
): string {
  const metric = metricValue(snapshot, specId)
  if (!metric) return '—'
  if (metric.display_value) return metric.display_value
  return String(metric.value)
}

/**
 * The row a Round 4 bout committed, as its lane evidence records it.
 *
 * A lane is only `verified` when its verifier read exactly this row back from its
 * own application, so the lane state is the proof; these are the facts it proved.
 * Anything absent stays an em dash instead of becoming an invented value.
 */
export interface ModelScoreEvidence {
  primaryKey: string
  score: string
  modelVersion: string
  proofNonce: string
  deltaVersion: string
}

function asRecord(value: unknown): Record<string, unknown> {
  return typeof value === 'object' && value !== null ? value as Record<string, unknown> : {}
}

function evidenceString(record: Record<string, unknown>, key: string): string {
  const value = record[key]
  return value === null || value === undefined ? '—' : String(value)
}

export function modelScoreEvidence(lane: LaneSnapshot): ModelScoreEvidence {
  const evidence = asRecord(lane.evidence)
  return {
    primaryKey: evidenceString(evidence, 'primary_key'),
    score: evidenceString(evidence, 'score'),
    modelVersion: evidenceString(evidence, 'model_version'),
    proofNonce: evidenceString(evidence, 'proof_nonce'),
    deltaVersion: evidenceString(evidence, 'delta_version'),
  }
}

function timestamp(value: string): number {
  const parsed = new Date(value).getTime()
  return Number.isNaN(parsed) ? Number.NEGATIVE_INFINITY : parsed
}

function redoIsTerminal(session: DemoSession): boolean {
  return session.redo?.state === 'verified' || session.redo?.state === 'failed'
}

const activeSessionRank: Partial<Record<DemoSession['state'], number>> = {
  draft: 0,
  checking: 1,
  armed: 2,
  running: 3,
}

const runningLaneRank: Partial<Record<LaneSnapshot['state'], number>> = {
  sealed: 0,
  connecting: 1,
  verifying: 2,
}

const towelStateRank: Record<NonNullable<DemoSession['towel']>['state'], number> = {
  stopping: 0,
  cleaning: 1,
  failed: 2,
  ready: 3,
}

/**
 * The live fan-in counters, which only ever climb inside one bout.
 *
 * Round 5 ramps to 10,000 clients per lane over tens of seconds, and the ring shows
 * that climbing. A refresh or an SSE reconnect can deliver a snapshot taken earlier
 * than the one already on screen, with the same lane state and the same elapsed
 * time, differing only here. Without this the counter visibly rewinds mid-ramp,
 * which reads as clients dropping.
 */
function liveClientCount(lane: LaneSnapshot): number | null {
  const evidence = asRecord(lane.evidence)
  for (const key of ['held_clients', 'authenticated_clients'] as const) {
    const value = evidence[key]
    if (typeof value === 'number' && Number.isFinite(value) && value >= 0) return value
  }
  return null
}

function runningLaneRegresses(current: LaneSnapshot, incoming: LaneSnapshot): boolean {
  const currentRank = runningLaneRank[current.state]
  const incomingRank = runningLaneRank[incoming.state]
  if (laneIsTerminal(current) && incoming.state !== current.state) return true
  // Checked before the state and elapsed comparisons below, because a stale
  // mid-ramp snapshot agrees with the current one on both of those.
  const currentClients = liveClientCount(current)
  if (currentClients !== null) {
    const incomingClients = liveClientCount(incoming)
    if (incomingClients !== null && incomingClients < currentClients) return true
  }
  // The failed progress callback can run just after a timeout. Its elapsed
  // clock must not displace the authoritative floor on the final snapshot.
  if (incoming.state === 'failed' && incoming.evidence?.censored === true
    && current.evidence?.censored !== true) return false
  if (
    laneIsTerminal(current)
    && current.elapsed_ms !== null
    && (incoming.elapsed_ms === null || incoming.elapsed_ms < current.elapsed_ms)
  ) return true
  if (currentRank !== undefined && incomingRank !== undefined && incomingRank < currentRank) {
    return true
  }
  if (current.elapsed_ms === null) return false
  return incomingRank !== undefined
    && (incoming.elapsed_ms === null || incoming.elapsed_ms < current.elapsed_ms)
}

function cooldownLaneIsTerminal(lane: CooldownLaneSnapshot): boolean {
  return lane.state === 'confirmed_zero'
    || lane.state === 'confirmed_deleted'
    || lane.state === 'not_supported'
    || lane.state === 'failed'
}

function terminalCooldownLane(
  lane: CooldownLaneSnapshot,
  observedAt: string,
): CooldownLaneSnapshot {
  if (!cooldownLaneIsTerminal(lane) || lane.elapsed_ms !== null) return lane
  const stoppedAt = Date.parse(lane.confirmed_at ?? observedAt)
  const startedAt = Date.parse(lane.started_at)
  if (!Number.isFinite(stoppedAt) || !Number.isFinite(startedAt)) return lane
  return {
    ...lane,
    confirmed_at: lane.confirmed_at ?? observedAt,
    elapsed_ms: Math.max(0, stoppedAt - startedAt),
  }
}

function mergeCooldownLatches(
  current: CooldownSnapshot | null | undefined,
  incoming: CooldownSnapshot | null | undefined,
  observedAt: string,
): CooldownSnapshot | null | undefined {
  if (!current || !incoming || current.started_at !== incoming.started_at) return incoming
  const lanes = { ...incoming.lanes }
  for (const laneId of Object.keys(lanes) as Array<keyof typeof lanes>) {
    const currentLane = current.lanes[laneId]
    const incomingLane = lanes[laneId]
    if (!currentLane || !incomingLane) continue
    lanes[laneId] = cooldownLaneIsTerminal(currentLane)
      ? terminalCooldownLane(currentLane, observedAt)
      : terminalCooldownLane(incomingLane, observedAt)
  }
  return { ...incoming, lanes }
}

export function preserveCooldownLaneLatches(
  current: DemoSession,
  incoming: DemoSession,
  observedAt = incoming.updated_at,
): DemoSession {
  const cooldown = mergeCooldownLatches(current.cooldown, incoming.cooldown, observedAt)
  return cooldown === incoming.cooldown ? incoming : { ...incoming, cooldown }
}

function mergeRunningLaneLatches(
  current: DemoSession['lanes'],
  incoming: DemoSession['lanes'],
): DemoSession['lanes'] {
  let changed = false
  const lanes = { ...incoming }
  for (const laneId of ['lakebase', 'competitor'] as const) {
    const currentLane = current[laneId]
    const incomingLane = lanes[laneId]
    if (!runningLaneRegresses(currentLane, incomingLane)) continue
    lanes[laneId] = currentLane
    changed = true
  }
  return changed ? lanes : incoming
}

/**
 * Before Prepare answers, no lane has a clock and none has settled, so there is
 * nothing to latch: the server's next word on a lane replaces the one on screen.
 * Round 6 once marked its AWS lane not supported when Prepare began, and the
 * latch held that "not installed" through Prepare and past the bell, while the
 * server raced the lane.
 */
function prepareStillDeciding(session: DemoSession): boolean {
  return session.state === 'draft' || session.state === 'checking'
}

function preserveRunningLaneLatches(
  current: DemoSession,
  incoming: DemoSession,
): DemoSession {
  if (prepareStillDeciding(current)) return incoming
  const lanes = mergeRunningLaneLatches(current.lanes, incoming.lanes)
  const redoLanes = current.redo && incoming.redo
    ? mergeRunningLaneLatches(current.redo.lanes, incoming.redo.lanes)
    : incoming.redo?.lanes
  const redo = incoming.redo && redoLanes && redoLanes !== incoming.redo.lanes
    ? { ...incoming.redo, lanes: redoLanes }
    : incoming.redo
  return lanes === incoming.lanes && redo === incoming.redo
    ? incoming
    : { ...incoming, lanes, redo }
}

function anyRunningLaneRegresses(current: DemoSession, incoming: DemoSession): boolean {
  if (prepareStillDeciding(current)) return false
  const initialRegression = (['lakebase', 'competitor'] as const).some(
    (laneId) => runningLaneRegresses(current.lanes[laneId], incoming.lanes[laneId]),
  )
  if (initialRegression) return true
  if (!current.redo || !incoming.redo) return false
  return (['lakebase', 'competitor'] as const).some(
    (laneId) => runningLaneRegresses(
      current.redo!.lanes[laneId],
      incoming.redo!.lanes[laneId],
    ),
  )
}

function authoritativeRoundFiveTerminal(
  current: DemoSession,
  incoming: DemoSession,
): boolean {
  const prior = current.round5_runtime
  const next = incoming.round5_runtime
  if (!prior || !next || prior.bell_id !== next.bell_id) return false
  const incomingTerminal = incoming.state === 'failed'
    || incoming.state === 'towelled'
    || incoming.state === 'verified'
  return incomingTerminal && current.state === 'running'
}

export function acceptsReconciledSession(current: DemoSession, incoming: DemoSession): boolean {
  if (current.id !== incoming.id) return false
  const currentRoundFive = current.round5_runtime
  const incomingRoundFive = incoming.round5_runtime
  const sameBell = Boolean(
    currentRoundFive
    && incomingRoundFive
    && currentRoundFive.bell_id === incomingRoundFive.bell_id,
  )
  if (
    sameBell
    && currentRoundFive
    && incomingRoundFive
    && (currentRoundFive.state === 'verified'
      || currentRoundFive.state === 'failed'
      || currentRoundFive.state === 'towelled')
    && (
      incomingRoundFive.state !== currentRoundFive.state
      || incoming.state !== current.state
    )
  ) return false
  const terminalSupersedes = authoritativeRoundFiveTerminal(current, incoming)
  // The POST and the first settlement event can share a millisecond.
  if (current.towel && current.towel.state !== 'stopping'
    && incoming.towel?.state === 'stopping'
    && incoming.towel.requested_at === current.towel.requested_at) return false
  const towelProgresses = Boolean(
    current.state === 'towelled'
    && incoming.state === 'towelled'
    && current.towel
    && incoming.towel
    && current.towel.requested_at === incoming.towel.requested_at
    && towelStateRank[incoming.towel.state] >= towelStateRank[current.towel.state],
  )
  if (
    sameBell
    && currentRoundFive
    && incomingRoundFive
    && incomingRoundFive.revision < currentRoundFive.revision
    && !terminalSupersedes
  ) return false
  if (
    sameBell
    && currentRoundFive
    && incomingRoundFive
    && incomingRoundFive.revision === currentRoundFive.revision
  ) {
    if (JSON.stringify(currentRoundFive) !== JSON.stringify(incomingRoundFive)) return false
  }
  const currentTimestamp = timestamp(current.updated_at)
  const incomingTimestamp = timestamp(incoming.updated_at)
  if (
    incomingTimestamp < currentTimestamp
    && !terminalSupersedes
    && !(
      sameBell
      && currentRoundFive
      && incomingRoundFive
      && incomingRoundFive.revision > currentRoundFive.revision
    )
  ) return false
  if (
    incomingTimestamp === currentTimestamp
    && anyRunningLaneRegresses(current, incoming)
    && !terminalSupersedes
    && !towelProgresses
  ) {
    return false
  }
  const currentActiveRank = activeSessionRank[current.state]
  const incomingActiveRank = activeSessionRank[incoming.state]
  if (
    currentActiveRank !== undefined
    && incomingActiveRank !== undefined
    && incomingActiveRank < currentActiveRank
  ) return false
  if (
    current.state === 'verified'
    && incoming.state !== 'verified'
    && !terminalSupersedes
    && !(
      incoming.state === 'running'
      && current.redo?.state === 'ready'
      && incoming.redo?.state === 'running'
    )
  ) return false
  if (redoIsTerminal(current) && !redoIsTerminal(incoming)) return false
  if (current.cooldown?.state === 'ready' && incoming.cooldown?.state !== 'ready') return false
  if (
    redoIsTerminal(current)
    && redoIsTerminal(incoming)
    && current.redo?.state !== incoming.redo?.state
  ) return false
  if ((current.state === 'failed' || current.state === 'towelled') && incoming.state !== current.state) return false
  if (
    current.state === 'running'
    && current.redo?.state === 'running'
    && incoming.redo?.state === 'ready'
  ) return false
  return true
}

export function selectRound4Session(
  current: DemoSession | null,
  candidate: DemoSession | null,
): DemoSession | null {
  if (!current || !candidate) return candidate
  if (current.id !== candidate.id) return candidate
  if (!acceptsReconciledSession(current, candidate)) return current
  return authoritativeRoundFiveTerminal(current, candidate)
    ? preserveCooldownLaneLatches(current, candidate)
    : preserveRunningLaneLatches(
        current,
        preserveCooldownLaneLatches(current, candidate),
      )
}

export function roundFourUnsupportedReason(lane: LaneSnapshot): string {
  const reason = asRecord(lane.evidence).unsupported_reason
  return typeof reason === 'string' && reason.trim() ? reason : lane.status
}

function laneIsTerminal(lane: LaneSnapshot): boolean {
  return lane.state === 'verified'
    || lane.state === 'failed'
    || lane.state === 'towelled'
    || lane.state === 'not_supported'
}

function updateLane(
  lane: LaneSnapshot,
  payload: Extract<RunEvent, { event: 'lane_update' | 'redo_lane_update' }>['payload'] & {
    lane_id: NonNullable<Extract<RunEvent, { event: 'lane_update' | 'redo_lane_update' }>['payload']['lane_id']>
    state: NonNullable<Extract<RunEvent, { event: 'lane_update' | 'redo_lane_update' }>['payload']['state']>
  },
  enclosingStateIsTerminal: boolean,
): LaneSnapshot {
  if (enclosingStateIsTerminal && laneIsTerminal(lane) && payload.state !== lane.state) return lane
  return {
    ...lane,
    state: payload.state,
    attempts: payload.attempts ?? lane.attempts,
    elapsed_ms: payload.elapsed_ms ?? lane.elapsed_ms,
    status: payload.status ?? lane.status,
    error: payload.error === undefined ? lane.error : payload.error,
    activity: payload.activity === undefined ? lane.activity : payload.activity,
  }
}

export function applyRunEventSnapshot(current: DemoSession | null, event: RunEvent): DemoSession | null {
  if (
    event.event === 'session_created'
    || event.event === 'armed'
    || event.event === 'session_cancelled'
    || event.event === 'run_started'
    || event.event === 'run_finished'
    || event.event === 'session_failed'
    || event.event === 'towel_started'
    || event.event === 'towel_update'
    || event.event === 'towel_finished'
    || event.event === 'cleanup_update'
    || event.event === 'redo_started'
    || event.event === 'redo_finished'
    || event.event === 'redo_failed'
  ) return event.payload.session

  if (!current) return current
  if (event.event === 'arm_started' || event.event === 'arm_waiting') {
    return { ...current, state: 'checking' }
  }
  if (event.event === 'run_preparing') return current
  if (
    event.event === 'cooldown_started'
    || event.event === 'cooldown_update'
    || event.event === 'cooldown_ready'
  ) {
    return preserveCooldownLaneLatches(
      current,
      { ...current, cooldown: event.payload.cooldown },
      event.occurred_at,
    )
  }
  if (event.event === 'lane_update') {
    if (event.payload.session) return event.payload.session
    const lane = current.lanes[event.payload.lane_id]
    if (!lane) return current
    return {
      ...current,
      lanes: {
        ...current.lanes,
        [event.payload.lane_id]: updateLane(
          lane,
          event.payload,
          current.state === 'verified' || current.state === 'failed' || current.state === 'towelled',
        ),
      },
    }
  }
  if (event.event === 'redo_lane_update') {
    const redo = current.redo
    const lane = redo?.lanes[event.payload.lane_id]
    if (!redo || !lane) return current
    return {
      ...current,
      redo: {
        ...redo,
        lanes: {
          ...redo.lanes,
          [event.payload.lane_id]: updateLane(
            lane,
            event.payload,
            redo.state === 'verified' || redo.state === 'failed',
          ),
        },
      },
    }
  }
  return current
}

export function reconcileRunEventSession(
  current: DemoSession | null,
  event: RunEvent,
): { accepted: boolean; session: DemoSession | null } {
  const projected = applyRunEventSnapshot(current, event)
  const selected = selectRound4Session(current, projected)
  return {
    accepted: !(
      current
      && projected
      && projected !== current
      && selected === current
    ),
    session: selected,
  }
}
