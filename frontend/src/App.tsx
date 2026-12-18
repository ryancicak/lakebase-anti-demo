import { useCallback, useEffect, useMemo, useRef, useState } from 'react'
import type { CSSProperties, KeyboardEvent, ReactNode } from 'react'
import { api, ApiError, subscribeToSession } from './api/client'
import type {
  AllBoutStatus,
  BoutStatus,
  CatalogResponse,
  CompetitorId,
  CooldownLaneState,
  CooldownSnapshot,
  CostLineItem,
  CostScope,
  CustomerCorner,
  DemoSession,
  DescentCostSnapshot,
  FightCardRoundStatus,
  LaneId,
  LaneSnapshot,
  PersonaId,
  RoundId,
} from './api/types'
import {
  playConfirm,
  playCursor,
  playOriginalBell,
  playStart,
  setOriginalCreditsThemeMuted,
  setOriginalRoundThemeMuted,
  setOriginalTitleThemeMuted,
  startOriginalRoundTheme,
  startOriginalTitleTheme,
  stopOriginalRoundTheme,
  stopOriginalTitleTheme,
} from './audio'
import { CreditsButton, type CreditsEntry } from './credits-entry'
import { APP_VERSION_LABEL } from './version'
import { creditsTally } from './credits-tally'
import { brandAssets, personaPortraits } from './assets'
import { useAccessibleDialog } from './hooks/useAccessibleDialog'
import { FALLBACK_CATALOG, metricForCorners, recommend, stopCondition, withBundledPortraits, type LocalRecommendation } from './catalog'
import { useReducedMotion } from './hooks/useReducedMotion'
import {
  FightRing,
  opponentBadge,
} from './ring'
import './ring.css'
import {
  type BoutReceipt,
  type LedgerVerdict,
  type RecordState,
  type RoundResult,
  ABANDONED_VERDICT,
  ledgerDay,
  racesAwsLane,
  summariseRounds,
  verdictFor,
  summaryDuration,
} from './recap'
import { offerNativeShare, shareDismissalPrefix } from './share'
import {
  BAT_SPRITE,
  HALLOWEEN,
  HALLOWEEN_IDLE_NAME,
  HALLOWEEN_ROUND_NAMES,
  TOMB_SPRITE,
  drawPixelGrid,
  fighterCostume,
  fighterSprite,
  glowSprite,
  isHalloweenSeason,
  moonSprite,
} from './halloween'
import {
  buildRingsideBriefing,
  classifyOutcome,
  type ClassifiedSessionOutcome,
  type FormalWinner,
} from './ringside-cues'
import { compactDuration, preciseDuration } from './time'
import { byCompetitor, cloudOfKind, competitorCloud, competitorKind, fighterLabel, fighterLabelForName, kindForName, scalesToZero } from './competitor-kind'
import type { CompetitorCloud } from './competitor-kind'
import { cooldownCommentary, liveCommentary } from './commentary'
import { replayTape } from './instant-replay'
import { loadScorecard, saveScorecard, type ScorecardEntry } from './scorecard-storage'
export type { ScorecardEntry } from './scorecard-storage'
import {
  isRoundFour,
  metricDisplay,
  modelScoreEvidence,
  roundFourLaneLabel,
  roundFourStackLabel,
  roundFourUnsupportedReason,
  reconcileRunEventSession,
  selectRound4Session,
} from './round4'
import {
  ROUND_FIVE_ALLOYDB_CLEANUP_COPY,
  ROUND_FIVE_ALLOYDB_GATE,
  ROUND_FIVE_ALLOYDB_START,
  ROUND_FIVE_AZURE_CLEANUP_COPY,
  ROUND_FIVE_BELL_PROTOCOL,
  ROUND_FIVE_DISPLAY_TITLE,
  ROUND_FIVE_FANIN_PROTOCOL,
  ROUND_FIVE_ID,
  ROUND_FIVE_MAX_RETRIES,
  roundFivePhaseLabel,
  ROUND_FIVE_SETUP_MAX_LAUNCH_SKEW_MS,
  ROUND_FIVE_SAMPLED_QUERIES,
  isRoundFiveFanInEvidence,
  isRoundFiveSetupEvidence,
  isRoundFive,
  roundFiveIsExplicitLegacy,
  roundFiveCountDisplay,
  roundFiveFightCardOpening,
  roundFiveBellRuntime,
  roundFiveLanePresentation,
  roundFiveLaneResult,
  roundFiveLaneVerification,
  roundFiveServerResetNote,
  roundFiveSetupElapsedDisplay,
  roundFiveSetupLaneResult,
  roundFiveFanInMarginDisplay,
  roundFiveUsesFanIn,
  type RoundFiveLanePresentation,
  type RoundFiveLaneVerification,
} from './round5'
import {
  confirmedRoundSixCheckout,
  isRoundSix,
  liveOrderEvidence,
  roundSixCondition,
  roundSixDisplayLane,
  roundSixLaneLabel,
  roundSixStackLabel,
  roundSixUnsupportedReason,
} from './round6'
import {
  loadSetupProgress,
  readBrowserView,
  requiresSession,
  saveSetupProgress,
  writeBrowserView,
  type HistoryMode,
  type SetupScene,
  type Stage,
} from './progress'
import { Summary } from './summary'

type ApiStatus = 'checking' | 'online' | 'offline'

interface BoutBoardRefresh {
  board: AllBoutStatus
  applied: boolean
}

function roundCanStart(status: FightCardRoundStatus | null): boolean {
  return status?.can_start ?? false
}

/**
 * The words this installation uses for a ring that is holding a bout, named
 * once because two surfaces now say them: the sentence under the disabled
 * PREPARE, and the round tile the bout belongs to. The fight card already
 * carried a second, drifted copy of this fact once ("… · RING UNLOCKS
 * AUTOMATICALLY"); a third would be that defect again.
 */
const BOUT_IN_PROGRESS = 'BOUT IN PROGRESS'
/**
 * The broad status board is also the cross-viewer invalidation channel.
 *
 * An all-ready response cannot wait on an "idle" cadence longer than the
 * promised active-bout discovery bound: another browser can claim a round one
 * millisecond after this browser receives that response. Keep every successful
 * cadence below five seconds, with jitter so a room full of viewers does not
 * synchronize its seven bounded lease reads.
 */
const BOUT_BOARD_BLOCKED_POLL_MIN_MS = 2500
const BOUT_BOARD_BLOCKED_POLL_JITTER_MS = 1000
const BOUT_BOARD_READY_POLL_MIN_MS = 3500
const BOUT_BOARD_READY_POLL_JITTER_MS = 1000
const BOUT_BOARD_ERROR_RETRY_MIN_MS = 3000
const BOUT_BOARD_ERROR_RETRY_JITTER_MS = 1000
const ROUND_CLEANUP_COPY: Record<RoundId, string> = {
  wake_idle_app: 'This round will reopen when both corners return to the required idle state. Other rounds remain available.',
  make_schema_change_safely: 'This round will reopen when both isolated environments are confirmed deleted. Other rounds remain available.',
  recover_deleted_order: 'This round will reopen when both recovery environments are confirmed deleted. Other rounds remain available.',
  put_model_score_in_app: 'This round will reopen when its current cleanup finishes. Other rounds remain available.',
  survive_connection_spike: 'Round 5 is removing the last bout\'s RDS Proxy and will reopen automatically once AWS confirms it is deleted. Other rounds remain available.',
  analyze_live_orders_without_slowing_checkout: 'This round will reopen when its current cleanup finishes. Other rounds remain available.',
}
function roundCleanupCopy(roundId: RoundId, competitor?: CompetitorId): string {
  if (roundId !== 'survive_connection_spike' || competitor === undefined) return ROUND_CLEANUP_COPY[roundId]
  return byCompetitor(competitor, {
    aurora: ROUND_CLEANUP_COPY[roundId],
    rds: ROUND_CLEANUP_COPY[roundId],
    azure: ROUND_FIVE_AZURE_CLEANUP_COPY,
    alloydb: ROUND_FIVE_ALLOYDB_CLEANUP_COPY,
  })
}

type RoundCardState =
  | 'available'
  | 'bout_in_progress'
  | 'cleanup_in_progress'
  | 'temporarily_unavailable'
  | 'unavailable'

/**
 * The fight card's semantic state for any round.
 *
 * A present all-round status is authoritative. The catalog fallback exists for
 * UI review and mixed-version tabs only; live selection stays locked until the
 * status board has answered.
 */
function roundCardState(
  round: CatalogResponse['rounds'][number],
  status: FightCardRoundStatus | null,
): RoundCardState {
  if (status) return status.state === 'ready' ? 'available' : status.state
  if (round.availability_reason_code === 'cleanup_in_progress') return 'cleanup_in_progress'
  // A restored fight card reads the catalog alone until its first board poll answers,
  // and without these Round 5 running or warming read as a red "unavailable tonight".
  if (round.availability_reason_code === 'bout_in_progress') return 'bout_in_progress'
  if (
    round.availability_reason_code === 'storage_checking'
    || round.availability_reason_code === 'round5_warming'
  ) return 'temporarily_unavailable'
  return round.availability === 'ready' ? 'available' : 'unavailable'
}

/**
 * What a presenter reads while Round 5 cannot start.
 *
 * Every stage except terminal-blocked is automatic and ends on its own, so the
 * copy says that in a sentence instead of printing the readiness machine's
 * tokens ("STAGE REWARMING · CAN_START FALSE"), which read as a fault on a
 * projector. The exact stage, generation and error code stay machine-readable in
 * `round5_start` and `/readyz` for operators and soak monitors.
 */
function roundFiveStartMessage(status: FightCardRoundStatus, competitor?: CompetitorId): string {
  if (status.state === 'bout_in_progress') return BOUT_IN_PROGRESS
  const start = status.round5_start!
  switch (start.stage) {
    case 'cleaning':
      if (start.recovery_scheduled === false) {
        return 'Round 5 is finishing cleanup backstage. Other rounds remain available.'
      }
      return start.cleanup_scope === 'postbell_resources'
        ? roundCleanupCopy('survive_connection_spike', competitor)
        : 'Round 5 is resetting after the last fight card and will reopen automatically in under a minute. Other rounds remain available.'
    case 'claim-drain':
      return 'Another Round 5 fight card was just prepared. Round 5 reopens automatically if it is not used. Other rounds remain available.'
    case 'rewarming':
    case 'identity-refresh':
      return 'Round 5 is warming its connection pool and will reopen automatically in under a minute. Other rounds remain available.'
    case 'terminal-blocked':
      return 'Round 5 needs operator attention and will not reopen on its own. Other rounds remain available.'
    case 'ready':
      return 'Round 5 is getting ready and will reopen automatically. Other rounds remain available.'
  }
}

function roundBoardMessage(
  roundId: RoundId,
  status: FightCardRoundStatus | null,
  competitor?: CompetitorId,
): string {
  if (
    roundId === 'survive_connection_spike'
    && status
    && !status.can_start
    && status.round5_start
  ) {
    return roundFiveStartMessage(status, competitor)
  }
  if (status?.detail) return status.detail
  if (status?.state === 'bout_in_progress') return BOUT_IN_PROGRESS
  if (status?.state === 'cleanup_in_progress') return roundCleanupCopy(roundId, competitor)
  if (status?.state === 'temporarily_unavailable') {
    return 'Round 5 is resetting and will reopen automatically. Other rounds remain available.'
  }
  if (status?.state === 'unavailable') return 'This round is unavailable right now.'
  return 'CHECKING ALL SIX ROUNDS…'
}

interface FinaleBeat {
  number: string
  /**
   * Which round this beat describes. The beats are the product's story and the
   * results are this installation's record, and the two are joined on this: a
   * beat printed against the wrong round's result is the one fault on this
   * screen that would be both invisible and disqualifying.
   */
  roundId: RoundId
  title: string
  flow: string
  proof: string
  /** The proof line where the opponent is Azure's, when it differs from AWS's. */
  azureProof?: string
  /** The proof line where the opponent is the GCP edition's, when it differs from AWS's. */
  alloydbProof?: string
  accent: 'red' | 'blue' | 'yellow'
}

const FINALE_BEATS: FinaleBeat[] = [
  { number: '01', roundId: 'wake_idle_app', title: 'Wake from zero', flow: 'Idle → exact transaction', proof: 'Application read-back stops the clock', accent: 'red' },
  { number: '02', roundId: 'make_schema_change_safely', title: 'Change safely', flow: 'Branch → isolated schema', proof: 'Changed copy verified · source untouched', accent: 'blue' },
  { number: '03', roundId: 'recover_deleted_order', title: 'Recover exactly', flow: 'Delete → exact row restored', proof: 'Recovered row verified · deletion preserved', accent: 'yellow' },
  { number: '04', roundId: 'put_model_score_in_app', title: 'Delta → live app', flow: 'Analytics → operational data', proof: 'Both cold start · exact app read stops each clock', accent: 'red' },
  { number: '05', roundId: 'survive_connection_spike', title: 'Ready a pooled path', flow: 'Pool setup → dual 10K fan-in', proof: '10,000 clients held / lane · 30s hold · multiplexing proved', accent: 'blue' },
  { number: '06', roundId: 'analyze_live_orders_without_slowing_checkout', title: 'Live app → Delta', flow: 'Checkout → exact Delta read', proof: 'AWS cold starts · exact Delta read stops each clock', azureProof: 'Data Factory cold starts · exact Delta read stops each clock', alloydbProof: 'Datastream + Spark cold start · exact Delta read stops each clock', accent: 'yellow' },
]

/**
 * The six rounds in running order, and the only place their numbers are written.
 *
 * The scorecard used to carry a three-entry lookup and fall back to the row's
 * position in the list, so Round 6 -- the one round on the card that the lookup
 * did not know -- printed whatever index it happened to sit at. A number that
 * moves with the scroll order is worse than no number.
 */
const ROUND_NUMBERS: readonly RoundId[] = [
  'wake_idle_app',
  'make_schema_change_safely',
  'recover_deleted_order',
  'put_model_score_in_app',
  'survive_connection_spike',
  'analyze_live_orders_without_slowing_checkout',
]

const ACTIVE_SESSION_KEY = 'lakebase-anti-demo:active-session:v1'

interface ActiveSessionPointer {
  id: string
  stage: Stage
  resumeStage: Stage
}

function loadActiveSessionPointer(): ActiveSessionPointer | null {
  try {
    const value: unknown = JSON.parse(window.sessionStorage.getItem(ACTIVE_SESSION_KEY) ?? 'null')
    if (!value || typeof value !== 'object') return null
    const pointer = value as Partial<ActiveSessionPointer>
    if (typeof pointer.id !== 'string' || !pointer.id) return null
    const stage = pointer.stage
    const resumeStage = pointer.resumeStage
    if (
      stage !== 'title'
      && stage !== 'matchup'
      && stage !== 'ready'
      && stage !== 'proof'
      && stage !== 'between'
      && stage !== 'finale'
    ) return null
    return {
      id: pointer.id,
      stage,
      resumeStage: resumeStage === 'matchup'
        || resumeStage === 'ready'
        || resumeStage === 'proof'
        || resumeStage === 'between'
        || resumeStage === 'finale'
        ? resumeStage
        : stage,
    }
  } catch {
    return null
  }
}

function saveActiveSessionPointer(pointer: ActiveSessionPointer | null): void {
  try {
    if (pointer) window.sessionStorage.setItem(ACTIVE_SESSION_KEY, JSON.stringify(pointer))
    else window.sessionStorage.removeItem(ACTIVE_SESSION_KEY)
  } catch {
    // A locked-down browser may disable session storage; the live SSE path still works.
  }
}

function sessionStage(session: DemoSession, preferred: Stage = 'proof'): Stage {
  if (session.state === 'draft' || session.state === 'checking') return 'matchup'
  if (session.state === 'armed') return 'ready'
  if (preferred === 'between' && session.cooldown) return 'between'
  if (
    preferred === 'finale'
    && session.state === 'verified'
    && session.round.id === 'analyze_live_orders_without_slowing_checkout'
  ) return 'finale'
  return 'proof'
}

function opponentLabel(roundId: RoundId, competitorId: CompetitorId, shortName: string): string {
  if (roundId !== 'survive_connection_spike') return shortName
  return byCompetitor(competitorId, {
    aurora: `${shortName} + RDS Proxy`,
    rds: `${shortName} + RDS Proxy`,
    azure: `${shortName} + PgBouncer`,
    alloydb: `${shortName} + managed pool`,
  })
}

/** The competitor's cloud, as share cards and receipts name it. */
function cloudOf(session: DemoSession): string {
  return competitorCloud(session.competitor.id)
}

/** How a cost line's source names its provider, so the provider's lines get its label. One entry per cloud. */
const PRICING_SOURCE_PREFIXES: Record<CompetitorCloud, readonly string[]> = { AWS: ['AWS', 'Amazon'], Azure: ['Azure'], GCP: ['Google', 'GCP'] }

const ROUND_FIVE_SETUP_SENTENCE_AWS = 'Lakebase uses its included pooled endpoint. The selected AWS managed pooling path adds a new RDS Proxy and 8 supporting changes; IAM and Proxy credentials are sealed before the clock.'

/** Round 5's component disclosure, in the edition's words: what the bout provisioned and what it did not test. */
function PoolingDisclosure({ session, awsEngineName, v4 }: { session: DemoSession; awsEngineName: string; v4: boolean }) {
  const aws = <>
    <p>{awsEngineName} · selected AWS managed pooling path · this bout provisioned a new RDS Proxy{v4 ? ' + target-group configuration + exact target registration' : ' + 8 supporting changes'}.</p>
    <p>Direct AWS connections, an existing Proxy, PgBouncer, application pooling, and sustained transaction throughput were not tested.</p>
  </>
  return byCompetitor(session.competitor.id, {
    aurora: aws,
    rds: aws,
    azure: <>
      <p>{awsEngineName} · selected Azure pooling path · this bout switched on the server’s built-in PgBouncer and raised its client limit to 10,100.</p>
      <p>Direct connections, a self-managed PgBouncer, application pooling, and sustained transaction throughput were not tested.</p>
    </>,
    alloydb: <>
      <p>{ROUND_FIVE_ALLOYDB_START}</p>
      <p>{awsEngineName} · selected GCP pooling path · one timed instance update at the bell switches on AlloyDB’s managed connection pool and raises its client limit to 10,100. {ROUND_FIVE_ALLOYDB_GATE}</p>
      <p>Direct connections, a self-managed pooler, Google’s connectors, application pooling, and sustained transaction throughput were not tested.</p>
    </>,
  })
}

/** What Round 5 did not test, as its receipt and share text say it, in the edition's words. */
function roundFiveNotTested(session: DemoSession): string {
  return byCompetitor(session.competitor.id, {
    aurora: 'Direct AWS connections, an existing Proxy, and transaction throughput were not tested',
    rds: 'Direct AWS connections, an existing Proxy, and transaction throughput were not tested',
    // The catalog's own disclosure for Azure's lane (server/catalog.py).
    azure: 'Direct connections, a self-managed PgBouncer, and transaction throughput were not tested',
    // The catalog's own disclosure for AlloyDB's lane (server/catalog.py), without naming another cloud's product.
    alloydb: 'Direct connections, a self-managed pooler, Google’s connectors, and transaction throughput were not tested',
  })
}

function fightCardOpponentLabel(roundId: RoundId, competitorId: CompetitorId, shortName: string): string {
  if (roundId !== 'survive_connection_spike') return shortName
  return byCompetitor(competitorId, {
    aurora: 'Aurora + RDS Proxy reference path',
    rds: 'RDS PostgreSQL + RDS Proxy reference path',
    azure: 'Azure PostgreSQL + built-in PgBouncer',
    alloydb: 'AlloyDB + managed connection pool',
  })
}
const STREAM_INTERRUPTION_ERROR = 'Live evidence stream interrupted. Display timers are frozen at disconnect while the app reconnects; no result has been inferred.'
const STREAM_FAILURE_ERROR = 'Live evidence stream remains unavailable after repeated reconnects. Last-known proof is retained; check the server before continuing.'

function isStreamError(value: string | null): boolean {
  return value === STREAM_INTERRUPTION_ERROR || value === STREAM_FAILURE_ERROR
}

/**
 * A client-side abort tells us nothing about the server. The bell may already be
 * ringing, so never claim "no run started" until a read-back proves it.
 */
const RUN_START_UNCONFIRMED_ERROR = 'The bell response timed out. The round may still be starting — checking with the ring before you touch anything.'
const RUN_START_NOT_STARTED_ERROR = 'The bell response timed out and the ring still reports no run. Nothing was recorded. Ring again when you are ready.'
const RUN_START_RECONCILE_INTERVAL_MS = 1_200
const RUN_START_RECONCILE_ATTEMPTS = 10
const SESSION_RESTORE_ATTEMPTS = 4
const SESSION_RESTORE_INTERVAL_MS = 2_500

/**
 * An abandoned backstage cleanup, headed and worded the same way wherever it
 * surfaces.
 *
 * A towel and a bout that ended on its own reach this state by different
 * routes and carry the diagnostic on different fields, but they mean one
 * thing to the operator: run-owned resources were never proved gone. One
 * heading and one fallback, so the two cannot drift into two vocabularies.
 *
 * The fallback is only ever reached when the server sent no sentence of its
 * own. Its sentence is the one written to be read, and it says what was
 * actually attempted; ours only says that something was not finished.
 */
const CLEANUP_ABANDONED_TITLE = 'Cleanup needs attention'
const CLEANUP_ABANDONED_FALLBACK = 'Owned cleanup could not be safely completed.'

/**
 * What a double-tapped bell reads, from the moment the first tap lands.
 *
 * WHAT THE SECOND TAP ACTUALLY DOES. Nothing, and it cannot be made to do
 * anything: the first press sets `ringBlocked` inside its own discrete event, so
 * the control is already `disabled` before a second press can be dispatched, and
 * a press on a disabled button fires no event at all. There is no handler to
 * report from -- `ring()`'s own re-entry guard is unreachable from this screen
 * for the same reason. So a message that fires *on* the second tap is not
 * available, and one that claims to have received it would be a lie.
 *
 * WHAT WAS ACTUALLY WRONG. Before this, the only thing that changed under a
 * double-tap was the button's own label, from "Ring the bell" to "Confirming the
 * bell…" -- a control the presenter has just committed to and is no longer
 * reading, and which says nothing about the second press they are mid-way
 * through making. A presenter who taps twice and sees the round not start reads
 * a frozen app. So this states the two facts that answer them, beside the button
 * rather than on it: a bell is in flight, and a second one cannot start a second
 * bout. It is on screen before the second tap can land, which is the property
 * that matters, and it costs the bout nothing because it is true of the single
 * tap too.
 */
const BELL_IN_FLIGHT = 'Bell rung · Confirming the first · A second press cannot start a second bout'

// Server-side the window is ANTI_DEMO_ARM_TTL_SECONDS, which this deliberately
// does not try to know: the warning is a fraction of a window whose length is
// read off armed_expires_at, so it stays correct if the TTL is retuned.
const ARMED_WINDOW_WARNING_SECONDS = 30

const cornerCopy: Record<CustomerCorner, string> = {
  cost: 'Published rates now; billed usage later.',
  simplicity: 'Observed workflow and manual steps.',
  performance: 'Elapsed workflow time to verified outcome.',
}

// Fighter epithets for the opponent select. `tagline` carries the wake
// behaviour that decides the round, and stays optional so a future opponent
// without one worth stating can be added without a layout of empty lines.
const competitorEpithet: Record<CompetitorId, { epithet: string; tagline?: string }> = {
  aurora_serverless_v2: { epithet: 'NOT DEAD YET', tagline: 'Like the guy on Monty Python’s plague cart, it keeps yelling “I’m not dead yet.”' },
  rds_postgres: { epithet: 'NEVER SLEEPS', tagline: 'Like Samara from the Ring, it never sleeps.' },
  azure_postgres: { epithet: 'ALWAYS COMES BACK', tagline: 'Like Michael Myers, it comes back on its own: seven days after you stop it.' },
  alloydb_postgres: { epithet: 'WAITS FOR THE SWITCH', tagline: 'Like Frankenstein’s monster, it lies still until someone throws the switch, then takes about seven minutes to get up.' },
}

interface FightSelection {
  competitor: CompetitorId
  corners: CustomerCorner[]
  primary: PersonaId
  secondary: PersonaId[]
  roundOverride: RoundId | null
}

const wait = (milliseconds: number) => new Promise<void>((resolve) => window.setTimeout(resolve, milliseconds))

// Exported for the all-surface contract matrix; it remains a pure reducer.
// eslint-disable-next-line react-refresh/only-export-components
export function scorecardEntry(session: DemoSession): ScorecardEntry | null {
  const classified = classifyOutcome(session)
  if (!classified.scorecardEligible) return null
  const lakebaseMs = classified.evidence.lakebase.exactMs
  const lakebaseLowerBoundMs = classified.evidence.lakebase.lowerBoundMs
  const competitorExactMs = classified.evidence.competitor.exactMs
  const competitorLowerBoundMs = classified.evidence.competitor.lowerBoundMs
  // A run with no winner can still prove a lane reached its own time limit.
  // A raw error duration, or a towel before either proof, is not such a limit.
  const abandoned = classified.status === 'no_verified_evidence'
  const keepFloor = (lane: LaneId) => !abandoned || (
    (session.round.id === 'make_schema_change_safely' || session.round.id === 'recover_deleted_order')
    && session.lanes[lane].state === 'failed'
    && session.lanes[lane].evidence?.censored === true
    && !session.lanes[lane].error
  )
  const roundFiveProtocol = roundFiveBellRuntime(session)?.protocol ?? session.round5_setup?.protocol

  return {
    session_id: session.id,
    round_id: session.round.id,
    round_title: session.round.title,
    competitor: session.competitor.short_name,
    ...(session.round.id === 'survive_connection_spike' && roundFiveProtocol
      ? {
          round5_protocol: roundFiveProtocol,
          round5_schema_version: session.round5_setup?.schema_version ?? undefined,
        }
      : {}),
    lakebase_ms: lakebaseMs,
    ...(keepFloor('lakebase') && lakebaseMs === null && lakebaseLowerBoundMs !== null
      ? { lakebase_lower_bound_ms: lakebaseLowerBoundMs }
      : {}),
    competitor_ms: keepFloor('competitor') ? competitorExactMs ?? competitorLowerBoundMs : null,
    competitor_censored:
      keepFloor('competitor') && competitorExactMs === null && competitorLowerBoundMs !== null,
    competitor_capability_gap: classified.evidence.shape === 'capability_gap',
    evidence_shape: classified.evidence.shape,
    contract_status: classified.status,
    formal_winner: classified.formalWinner,
    margin_ms: classified.marginMs,
    remembered_result: classified.headline,
    completed_at: session.towel?.requested_at ?? session.updated_at,
    cooldown: session.cooldown ? {
      mode: session.cooldown.mode,
      lakebase_ms: session.cooldown.lanes.lakebase.elapsed_ms,
      competitor_ms: session.cooldown.lanes.competitor.elapsed_ms,
      lakebase_state: session.cooldown.lanes.lakebase.state,
      competitor_state: session.cooldown.lanes.competitor.state,
    } : null,
  }
}

function costNumber(value: number | string): number | null {
  const parsed = typeof value === 'number' ? value : Number(value)
  return Number.isFinite(parsed) ? parsed : null
}

function formatUsd(value: number | string): string {
  const parsed = costNumber(value)
  if (parsed === null) return 'Pending'
  const sign = parsed < 0 ? '-' : ''
  const absolute = Math.abs(parsed)
  if (absolute >= 0.1) return `${sign}$${absolute.toFixed(2)}`
  return `${sign}$${absolute.toFixed(6).replace(/0+$/, '').replace(/\.$/, '')}`
}

function formatUsdRate(value: number | string): string {
  const parsed = costNumber(value)
  if (parsed === null) return 'Rate pending'
  return Math.abs(parsed) < 1 ? `$${parsed.toFixed(3)}` : `$${parsed.toFixed(2)}`
}

function formatCostTimestamp(value: string | null | undefined): string | null {
  if (!value) return null
  return value.replace('T', ' ').replace('Z', ' UTC')
}

const COST_STATUS_LABELS: Record<string, string> = {
  estimate_usage_pending: 'Estimate only',
  immediate_estimate: 'Estimate only',
  estimate: 'Estimate only',
  usage_pending: 'Estimate only',
  pending: 'Estimate only',
  partially_reconciled: 'Posted partial',
  reconciled: 'Posted through window',
  estimate_only: 'Estimate only',
  posted_partial: 'Posted partial',
  posted_through_window: 'Posted through window',
  corrected: 'Corrected',
  selection_required: 'Selection required',
  attribution_ambiguous: 'Attribution ambiguous',
  unavailable: 'Unavailable',
}

const COST_SCOPE_LABELS = {
  bout_estimate: 'Bout estimate',
  required_monthly_carrying_cost: 'Monthly carrying',
  installation_overhead: 'Installation overhead',
} as const

/**
 * What a scope's known total recurs on, read from the priced lines that make it up.
 *
 * Only a cadence every one of them shares; a mixed or unknown one gets no suffix. Round 5's
 * installation overhead is a monthly gp3 volume, which "one-time" misdescribed.
 */
function scopeTotalSuffix(lines: CostLineItem[], scope: CostScope): string {
  const cadences = new Set(lines
    .filter((line) => (line.scope ?? 'bout_estimate') === scope && line.subtotal_usd != null)
    .map((line) => line.cadence))
  return cadences.size === 1 && cadences.has('month') ? ' / month' : ''
}

function CostScopeTotal({ label, value, suffix }: { label: string; value: number | string | null | undefined; suffix: string }) {
  return (
    <div>
      <span>{label}</span>
      <strong>{value == null ? 'Pending' : formatUsd(value)}{value == null ? '' : suffix}</strong>
    </div>
  )
}

function costStatusDetail(status: string, postedThrough: string | null): string {
  if (postedThrough) return `Posted through ${postedThrough}`
  if (status === 'posted_partial' || status === 'partially_reconciled') return 'Some provider usage posted'
  if (status === 'posted_through_window' || status === 'reconciled') return 'Full bout window posted'
  if (status === 'corrected') return 'Provider cost revised'
  if (status === 'selection_required') return 'Product and plan pending'
  if (status === 'attribution_ambiguous') return 'Exact attribution pending'
  if (status === 'unavailable') return 'Provider usage unavailable'
  return 'Posted usage pending'
}

/**
 * Configured compute for both lanes, behind a click.
 *
 * The project's own on-screen rule is that every untimed prerequisite is
 * disclosed, and compute sizing is exactly that: it is never measured, but it
 * bounds what the measurement can mean. It lives in Instant Replay because it
 * answers a technical challenge rather than carrying the presenter cue.
 *
 * `basis` is rendered rather than hidden in Instant Replay. A figure read back
 * from a live control plane during arming is a stronger claim than the value
 * the installer asked for, and the difference is worth showing there.
 *
 * WHY THE SUMMARY IS A FOUR-WAY VERDICT AND NOT `matched`. The payload's
 * `matched` answers "do the constants agree", which is not the question the
 * summary line was asking on behalf of the reader. Two claims came out false.
 *
 * At session-create there are no observed values, so every lane falls back to
 * its configured class and `matched` computes true off the constants alone --
 * the whole pre-arm window asserted a parity nobody had looked at. `matched`
 * only earns the word "matched" once every lane's `basis` is `observed`;
 * before that the honest line is that the two were configured to match.
 *
 * Rounds 4 and 6 have no AWS database at all, so their single Lakebase lane
 * returns `matched` true meaning "nothing to mismatch" -- and rendered as a
 * matched ceiling on a round with no opposing box. `hasOpposingLane` is
 * therefore checked before `matched`, because that true is not about parity.
 *
 * The branches are deliberately asymmetric. "Ceilings do not match" is not
 * gated on observation: a mismatch visible in the constants is a real defect in
 * the constants and should surface at session-create rather than waiting for an
 * arm that may never come. It is only the affirmative claim that has to be paid
 * for with a live reading.
 */
export function CapacityDisclosure({
  session,
  embedded = false,
}: {
  session: DemoSession
  embedded?: boolean
}) {
  const capacity = session.capacity
  if (!capacity) return null
  const allObserved = capacity.lanes.every((lane) => lane.basis === 'observed')
  const hasOpposingLane = capacity.lanes.length > 1
  const verdict = !hasOpposingLane
    ? 'No opposing box this round'
    : !capacity.matched
      ? 'Ceilings do not match'
      : allObserved
        ? 'Matched memory ceiling'
        : 'Configured to match · not read back this run'
  const contents = (
    <>
      <div className="capacity-lanes" aria-label="Configured compute per lane">
        {capacity.lanes.map((lane) => (
          <article key={`${lane.lane_id}:${lane.product}`} data-corner={lane.lane_id === 'lakebase' ? 'red' : 'blue'}>
            <strong>{lane.product}</strong>
            <b>{lane.configured}</b>
            <span>Memory · {lane.memory}</span>
            <span>Engine · {lane.engine_version}</span>
            <span>Idle · {lane.idle_policy}</span>
            <span>Direct PostgreSQL slots · {lane.max_connections ?? 'not published'}</span>
            <em data-basis={lane.basis}>
              {lane.basis === 'observed'
                ? 'Read from the live control plane'
                : lane.basis === 'configured'
                  ? 'Configured value · not read back this run'
                  : 'Not reported by the control plane'}
            </em>
          </article>
        ))}
      </div>
      <p>{capacity.note}</p>
    </>
  )
  if (embedded) {
    return (
      <section className="capacity-disclosure capacity-evidence" aria-label="Configured compute evidence">
        <strong className="capacity-evidence-title">Configured compute · {verdict}</strong>
        {contents}
      </section>
    )
  }
  return (
    <details className="capacity-disclosure">
      <summary>Configured compute · {verdict}</summary>
      {contents}
    </details>
  )
}

/**
 * What each engine's idle floor costs, behind a click.
 *
 * The arena screen gets one sentence and a ratio; the arithmetic lives here, for
 * the same reason capacity does -- it answers a challenge rather than carrying
 * the result. Every figure is rendered with the derivation that produced it and
 * the reason its band is as wide as it is, because a bound presented as an
 * estimate is the one way a small honest number becomes a dishonest one.
 *
 * The frequency projection is the point of the whole panel. A floor paid once a
 * day is noise at any ratio; the same floor paid on every descent is where a 5x
 * actually lands, which is the cost face of Round 5's pooled-path setup story.
 *
 * `.descent-cost-measured` carries the one thing the server payload cannot: a
 * CloudWatch reading of what a real descent actually billed. It is written here
 * rather than derived because the app never samples that metric -- the arming
 * gate at `server/targets.py` reads a pre-bout window that is guaranteed to be
 * zero -- so the figures come from `.anti-demo-v7/aurora-acu-2026-08-21.md` and
 * are pinned by test instead. Four things it deliberately does not say: that
 * Lakebase idles free, that any of this applies to RDS, that the ratio is a
 * constant, or a per-round dollar total. The ratio and the two floors are what
 * was measured and what holds.
 */
export function DescentCostDisclosure({ session }: { session: DemoSession }) {
  const descent = session.descent_cost
  if (!descent) return null
  return (
    <details className="descent-cost-disclosure">
      <summary>Cost of returning to idle · {descent.floor_ratio_label}</summary>
      <p className="descent-cost-summary">{descent.summary}</p>
      <p className="descent-cost-measured">
        A wake is not a moment, it is a commitment. CloudWatch, out of band, one
        bout: a 15.31s Round 1 bout switched on 420s of billed Aurora capacity, and
        97.2% of that lane&rsquo;s cost landed after the bell. Both engines bill a
        floor — Aurora&rsquo;s is 300s against Lakebase&rsquo;s 60s, 5x longer. One
        lane, one reading: Rounds 2 and 3 measured 1.77x and 1.12x over their
        published figure, not 16x. The shorter the work, the more the floor dominates.
      </p>
      <div className="descent-cost-lanes" aria-label="Cost of one return to idle per lane">
        {descent.lanes.map((lane) => (
          <article key={`${lane.lane_id}:${lane.product}`} data-corner={lane.lane_id === 'lakebase' ? 'red' : 'blue'} data-descends={lane.descends}>
            <strong>{lane.product}</strong>
            <b>{lane.per_descent_display}</b>
            <span>Floor · {lane.floor_label}</span>
            <span>
              At {descent.illustrative_descents_per_day} descents/day · {lane.per_day_display}
            </span>
            <code>{lane.derivation}</code>
            <em>{lane.band_reason}</em>
            <small>{lane.rate_source}</small>
          </article>
        ))}
      </div>
      <p className="descent-cost-frequency">
        A floor is charged per descent, so cost follows how often a workload parks —
        not how long it sat idle. Paid once a day the difference is noise; the
        {' '}{descent.illustrative_descents_per_day}-descent column is an illustration, not a measurement.
      </p>
      <p className="descent-cost-note">{descent.note}</p>
    </details>
  )
}

/**
 * The three lanes an operator names, in the order the contrast reads best.
 *
 * One list, two readers: this panel shows these three first and puts the rest
 * behind a disclosure, and <CostRoom> renders the same three as its idle strip.
 * Two lists would let the two surfaces disagree about which lanes an audience
 * recognises, which is the only thing either of them uses this for.
 */
const NAMED_ENGINE_LANES: readonly StandingLane['lane_id'][] = ['rds', 'aurora', 'lakebase']

/**
 * One standing-cost lane. Identical on both sides of the disclosure below, on
 * purpose: a hidden lane that rendered a shorter row would look like a lane with
 * less evidence behind it, when the only difference is where it sits.
 */
function standingCostLane(lane: StandingLane) {
  return (
    <article key={lane.lane_id} data-side={lane.side} data-evidence={lane.evidence}>
      <strong>{lane.product}</strong>
      <b>{lane.figure.display}</b>
      <span>{lane.idle_label}</span>
      <code>{lane.figure.derivation}</code>
      <em>{lane.caveat}</em>
      <small>{lane.rate_source || lane.figure.rate_source}</small>
    </article>
  )
}

/**
 * What the installation is billed for while nobody is ringing the bell.
 *
 * WHY THERE IS NO FIGURE IN THIS FILE. Every number, every derivation and every
 * caveat below is read off `session.standing_cost`, built by
 * `server/standing_cost.py` from a sealed shape, a rate card and posted
 * Databricks usage. This panel used to carry its figures as literals, with a
 * comment explaining that there was no payload to read; there is one now, and a
 * guard in `standing-cost.test.tsx` asserts this component's own source contains
 * no dollar amount at all, so one cannot be typed back in. The literals that
 * were here had gone stale in five separate ways before they were removed --
 * which is the argument for the guard rather than for more careful editing.
 *
 * WHY THREE LANES ARE SHOWN AND SIX ARE RENDERED. RDS, Aurora and Lakebase are
 * the three an operator names, and together they are under a third of the bill.
 * The neutral runner belongs to neither corner, the RDS Proxy secrets stand
 * whether or not a proxy does, and the Databricks platform lane -- the
 * synced-table pipeline and the app's own compute -- is the largest of the six.
 * So the row an audience reads is the three, and the other three are one click
 * further in rather than deleted: a six-across row made every lane equally
 * unreadable, and dropping the three would leave totals that do not reconcile
 * against anything on screen.
 *
 * The disclosure is therefore not a footnote, it is the reconciliation, and its
 * summary says so -- "why the three above do not add up" -- because a reader who
 * cannot find the remainder cannot check the totals, and a total nobody can
 * check is the same as a total nobody should believe. What it may never become
 * is a fold of the platform lane into Lakebase: that would overstate Lakebase
 * roughly ninefold. The error points against us, which does not make it safe.
 *
 * WHY TWO TOTALS. One covers what this run created; the other adds compute that
 * predates the installation and would bill without it. Neither means anything
 * without the condition it holds under, so `condition` is rendered beside each
 * and the server refuses to build one without the other.
 *
 * WHY THE LANE FIGURES ADD TO THE FIRST OF THEM. `figure` on a lane is that
 * lane's share of the total this panel headlines, and the server holds compute
 * that predates the installation out of it. It did not, once: the platform lane
 * rendered a subtotal with a pre-existing workspace app inside it, so the lane
 * figures on screen added to the larger total while the panel led with the
 * smaller — the Databricks side reading high by an entire app the demo never
 * created, beside a `counted_in_installation_total` that said the lane belonged
 * to the smaller figure. That is the most audience-visible defect this panel can
 * have, because finding it takes arithmetic and no code. `predating` is what
 * carries the held-out amount, and the paragraph below the lanes is where it is
 * disclosed: visible, attributable, and not an addend.
 *
 * WHY NOTHING HERE TICKS. `credits.ticks` is a literal `false`. The accrued
 * figure is one snapshot computed server-side for an injected `as_of`, and it is
 * only ever as recent as the `as_of` beside it. The server rebuilds it on every
 * read, so the way to advance this panel is to poll the session -- not to set an
 * interval over a number the browser would then be inventing.
 *
 * WHY A ZERO IS PRINTED WHOLE. `figure.display` for a structural zero contains
 * its own basis, and the server validates that it does. Rendering anything
 * narrower than `display` would put a bare zero back on a cost screen, and a
 * bare zero is the one figure a reader cannot tell apart from a failed lookup.
 *
 * WHY THE FAIRNESS PARAGRAPH CAN VANISH. It concedes that our half is the larger
 * one. When either half is unpriced the server withholds it rather than
 * rewording it, and this component renders nothing in its place -- substituting
 * prose here would reinstate exactly the claim the server declined to make.
 *
 * WHY TWO PARAGRAPHS CARRY NO CLASS OF THEIR OWN. `continuous` discloses the
 * pipeline that is required to run between bouts as well as during them -- the
 * largest single line on the Databricks side, and a deliberate one -- and
 * `predating` discloses the compute the lane figures hold out. Both take a
 * paragraph rhythm from a direct-child rule -- `.standing-cost-disclosure > p`
 * for the one in the panel body, `.standing-cost-remainder > p` for the one
 * inside the door -- because they are step-back prose like the note and the
 * posted line, not claims the panel leads with. Both vanish on the same rule as
 * the fairness paragraph, and both are optional on the payload: the recorded
 * fixture these tests read predates them, which is why neither may be required
 * to render the panel and why no test here exercises either.
 *
 * WHY THE CONTINUOUS BREAKOUT SITS BEHIND THE SAME DOOR AS THE PLATFORM LANE.
 * It is that lane's largest component, so it is disclosed where that lane is
 * rather than a second time on first paint. What may not follow from moving it
 * is a reader concluding the cost is absent, and it does not: the headline total
 * is unchanged, the fairness paragraph on first paint still states the
 * Databricks half in dollars, and with every Lakebase endpoint scaling to zero
 * that half is very nearly this line on its own. So the money stays on first
 * paint and the attribution is what moved. The door says so on its own summary,
 * from `continuous.component` and never from prose typed here, and the lookup
 * behind that clause is the payload's own component list -- a summary that
 * named a line the disclosure did not hold would be the collapse turning into a
 * concealment. If there is no door -- no lane left over to open -- the paragraph
 * stays in the panel body instead. Collapsed, never deleted.
 */
export function StandingCostDisclosure({ session }: { session: DemoSession }) {
  const standing = session.standing_cost
  if (!standing) return null
  const { totals, credits, posted, drift, fairness } = standing
  // Partitioned out of the payload rather than mapped over the constant, so the
  // rows keep the order the server sent them in on both sides of the door.
  const engines = standing.lanes.filter((lane) => NAMED_ENGINE_LANES.includes(lane.lane_id))
  const remainder = standing.lanes.filter((lane) => !NAMED_ENGINE_LANES.includes(lane.lane_id))
  const continuous = standing.continuous?.state === 'stated' ? standing.continuous : null
  // The door may only advertise what is behind it, and the breakout may only
  // move behind a door it is actually inside. Both come off the same lookup, so
  // the summary cannot name a line the disclosure below it does not hold.
  const collapsed = continuous !== null && remainder.some(
    (lane) => lane.components.some((part) => part.component === continuous.component),
  ) ? continuous : null
  return (
    <details className="standing-cost-disclosure">
      <summary>Standing cost · What is billed with no bout running</summary>
      <p className="standing-cost-summary">{standing.summary}</p>
      {totals ? (
        <div className="standing-cost-totals" aria-label="Standing cost totals">
          {[totals.installation, totals.with_platform].map((total) => (
            <article key={total.label} data-partial={total.partial}>
              <strong>{total.label}</strong>
              <b>{total.display}</b>
              <em>{total.condition}</em>
              {total.partial ? <small>{total.partial_reason}</small> : null}
            </article>
          ))}
        </div>
      ) : (
        <p className="standing-cost-unreadable">{standing.seal_detail}</p>
      )}
      {credits ? (
        <p className="standing-cost-credits">
          {credits.display}. {credits.basis}
        </p>
      ) : null}
      {engines.length > 0 ? (
        <div className="standing-cost-lanes" aria-label="Standing cost per lane">
          {engines.map(standingCostLane)}
        </div>
      ) : null}
      {remainder.length > 0 ? (
        <details className="standing-cost-remainder">
          <summary>
            Why the three above do not add up · {remainder.map((lane) => lane.product).join(' · ')}
            {/* `continuous: true` governs how the pipeline SYNCS while it is up,
                not whether it stays up: the installation stops it between bouts
                and it bills nothing stopped. "Runs continuously" said the second
                thing. Same wording as `StandingCostContinuous` in `api/types.ts`
                and `server/models.py`, so the door and the panel behind it agree. */}
            {collapsed ? ` · includes ${collapsed.component}, which syncs continuously while it is up` : ''}
          </summary>
          <p>
            Every total above is computed over all {standing.lanes.length} lanes, these
            included, and names any lane it could not price. So the three shown first
            do not reconcile on their own: they are the three an operator names, and
            none of the lanes in here is a database engine at all.
          </p>
          <div className="standing-cost-lanes" aria-label="Standing cost per lane, the rest of the total">
            {remainder.map(standingCostLane)}
          </div>
          {collapsed ? <p>{collapsed.paragraph}</p> : null}
        </details>
      ) : null}
      {standing.predating?.state === 'stated' ? (
        <p>{standing.predating.paragraph}</p>
      ) : null}
      <p className="standing-cost-posted">
        {posted.display}. {posted.comparison_basis} {posted.explanation} {posted.aws_posted_basis}
      </p>
      <p className="standing-cost-drift" data-state={drift.state}>
        {drift.badge} · {drift.summary} {drift.separation_note}
      </p>
      {fairness.state === 'stated' ? (
        <p className="standing-cost-fairness">{fairness.paragraph}</p>
      ) : null}
      {continuous !== null && collapsed === null ? <p>{continuous.paragraph}</p> : null}
      <p className="standing-cost-note">{standing.note}</p>
      <p className="standing-cost-origin">
        {standing.origin_basis} {standing.seal_detail} {standing.shape_detail}
      </p>
    </details>
  )
}

/**
 * What each round's Aurora lane actually cost, per round, measured.
 *
 * WHY THIS PANEL EXISTS AT ALL. `_aurora_acu_quantity` used to price Aurora by
 * multiplying a lane clock by the 2 ACU ceiling, and CloudWatch showed that
 * convention understating every round it touched -- Round 1 by 16x, because
 * 97.2% of that bout's Aurora cost landed after the bell, inside the 300s
 * auto-pause descent no clock in this harness covers. The model was corrected
 * to stop inventing the quantity, which is right, and the consequence was that
 * every Aurora compute line went `unavailable`. This panel is the caller that
 * supplies the measurements explicitly, so the screen shows a measured figure
 * with its provenance rather than a gap. `server/bout_cost.py` is the only
 * caller that does it, and `estimate_bout_cost` still refuses to reach for the
 * measurement table itself.
 *
 * WHY PROVENANCE IS A PER-ROW BADGE AND NOT A FOOTNOTE. Three of these rows
 * mean genuinely different things and the difference is invisible if they are
 * styled alike. `measured` is an integral. `structural zero` is Rounds 4 and 6,
 * which provision no Aurora cluster, so their $0.00 is exact -- and it is the
 * only $0.00 this panel is allowed to print, because a zero that turns out to
 * be a failed lookup is the worst number on a cost screen. `unavailable` is
 * reachable only if a provisioned round loses its measurement, and it renders
 * as the word, never as a figure.
 *
 * WHY TWO KINDS OF BAND. Round 5's range is a spread between two real bouts,
 * 42% apart. Rounds 2 and 3's range is an unanswered question -- both reported a
 * flat 2.0 ACU for minutes after `DeleteDBInstance`, and whether AWS bills a
 * deleting instance is undocumented while `ce:GetCostAndUsage` is denied to this
 * principal. Both keep their range and each says which kind it is. Collapsing
 * either to one number would be answering a question nobody answered.
 *
 * WHY BOTH SUPERLATIVES ARE ON THE SAME PANEL. Round 5 is the dearest round
 * against Aurora and the cheapest round on Lakebase. Both are measured, both are
 * true, and either one alone reads as a contradiction of the other panel on the
 * same screen. So they are printed together with their lanes named, and the
 * claim the panel leads with is the stronger one anyway: the dearest round on
 * this lane is still cheaper than two ordinary rounds combined.
 */
export function BoutCostDisclosure({ session }: { session: DemoSession }) {
  const bout = session.bout_cost
  if (!bout) return null
  return (
    <details className="bout-cost-disclosure">
      <summary>What a bout costs on Aurora · {bout.total_display} for six rounds</summary>
      <p className="bout-cost-summary">{bout.summary}</p>
      <p className="bout-cost-superseded">
        Supersedes {bout.superseded_display}, which priced a lane clock at Aurora&rsquo;s
        ceiling. The clock stopped before Aurora did: on Round 1, 97.2% of the
        cost landed after the bell, inside the 300s auto-pause descent. The rate
        never moved — only the quantity, and only upward.
      </p>
      <div className="bout-cost-rounds" aria-label="Aurora lane marginal cost per round">
        {bout.rounds.map((round) => (
          <article
            key={round.round_id}
            data-provenance={round.provenance}
            data-band={round.band_kind}
          >
            <strong>
              R{round.round_number} · {round.label}
            </strong>
            <b>{round.usd_display}</b>
            <span>
              {round.provenance === 'measured'
                ? 'Measured · CloudWatch'
                : round.provenance === 'structural_zero'
                  ? 'Exact zero · no cluster'
                  : 'Unavailable · not zero'}
            </span>
            <code>{round.derivation}</code>
            <em>{round.band_reason}</em>
            {round.bouts.length > 0 && <small>Bouts · {round.bouts.join(' · ')}</small>}
          </article>
        ))}
      </div>
      <p className="bout-cost-dearest">{bout.dearest_claim}</p>
      <p className="bout-cost-lane">{bout.lakebase_lane_claim}</p>
      <p className="bout-cost-scope">{bout.scope_note}</p>
      <p className="bout-cost-note">{bout.note}</p>
      <p className="bout-cost-source">{bout.rate_source}</p>
    </details>
  )
}

export function CostReceiptDisclosure({ session }: { session: DemoSession }) {
  const receipt = session.cost_receipt
  if (!receipt || !session.corners.includes('cost')) return null
  const status = receipt.reconciliation_status ?? receipt.status
  const statusLabel = COST_STATUS_LABELS[status] ?? 'Estimate only'
  const postedThrough = formatCostTimestamp(receipt.posted_through)
  const queriedAt = formatCostTimestamp(receipt.queried_at ?? receipt.reconciled_at)
  const scopes = (['bout_estimate', 'required_monthly_carrying_cost', 'installation_overhead'] as const)
    .map((scope) => ({
      scope,
      lines: receipt.lines.filter((line) => (line.scope ?? 'bout_estimate') === scope),
    }))
    .filter(({ lines }) => lines.length > 0)
  const hasReconciliationMath = receipt.original_estimate_usd !== undefined
    || receipt.posted_cost_usd !== undefined
    || receipt.variance_usd !== undefined
  return (
    <details className="cost-receipt-disclosure">
      <summary>Pricing receipt · {statusLabel} · billed usage later</summary>
      <div className="cost-receipt-status" data-status={status}>
        <strong>{statusLabel}</strong>
        <span>{costStatusDetail(status, postedThrough)}</span>
        {receipt.revision != null && <span>Revision {receipt.revision}</span>}
        {queriedAt && <span>Queried {queriedAt}</span>}
      </div>
      <div className="cost-receipt-totals" aria-label="Cost scopes">
        <CostScopeTotal label="Bout estimate" value={receipt.known_bout_estimate_usd} suffix="" />
        <CostScopeTotal label="Monthly carrying" value={receipt.known_monthly_carrying_cost_usd} suffix=" / month" />
        <CostScopeTotal label="Installation overhead" value={receipt.known_installation_overhead_usd} suffix={scopeTotalSuffix(receipt.lines, 'installation_overhead')} />
      </div>
      {hasReconciliationMath && (
        <div className="cost-receipt-math" aria-label="Cost reconciliation">
          <span>Original <strong>{receipt.original_estimate_usd == null ? 'Pending' : formatUsd(receipt.original_estimate_usd)}</strong></span>
          <span>Posted <strong>{receipt.posted_cost_usd == null ? 'Pending' : formatUsd(receipt.posted_cost_usd)}</strong></span>
          <span>Variance <strong>{receipt.variance_usd == null ? 'Pending' : formatUsd(receipt.variance_usd)}</strong></span>
        </div>
      )}
      <p>{receipt.region} · published on-demand rates · no contract discounts or free tier</p>
      {scopes.map(({ scope, lines }) => (
        <section className="cost-receipt-scope" key={scope}>
          <h4>{COST_SCOPE_LABELS[scope]}</h4>
          <div className="cost-receipt-lines">
            {lines.map((line) => {
              const isDatabricksSource = line.source.startsWith('system.billing')
              const providerCloud = (Object.keys(PRICING_SOURCE_PREFIXES) as CompetitorCloud[])
                .find((cloud) => PRICING_SOURCE_PREFIXES[cloud].some((prefix) => line.source.startsWith(prefix)))
              const sourceLabel = isDatabricksSource ? 'Databricks list prices' : providerCloud ? `${providerCloud} published pricing` : line.status === 'selection_required' ? 'Product selection required' : 'Published pricing'
              const timestampLabel = providerCloud ? 'provider published' : 'checked'
              const timestamp = formatCostTimestamp(line.source_as_of)
              const rate = line.unit_rate_usd
              const rateDisplay = rate == null
                ? 'Rate pending'
                : line.rate_basis === 'current_promotion' && line.reference_list_unit_rate_usd != null
                  ? `current promo ${formatUsdRate(rate)} / ${line.unit} · normal list ${formatUsdRate(line.reference_list_unit_rate_usd)}`
                  : `${formatUsdRate(rate)} / ${line.unit}`
              const quantity = line.quantity == null ? null : `${line.quantity.toFixed(3)} ${line.unit}`
              const amount = line.status === 'selection_required'
                ? 'Selection required · price pending'
                : line.component.startsWith('RDS Proxy ·') && line.component.includes('final lifetime pending') && line.subtotal_usd != null
                  ? `10-minute minimum: ${quantity ?? 'quantity pending'} × ${rate == null ? 'rate pending' : formatUsdRate(rate)} = ${formatUsd(line.subtotal_usd)} · final Proxy lifetime pending`
                  : line.subtotal_usd != null
                    ? `${quantity ?? 'Quantity pending'}${rate == null ? ' · rate pending' : ` × ${formatUsdRate(rate)}`} = ${formatUsd(line.subtotal_usd)} / ${line.cadence}`
                    : quantity == null
                      ? `Quantity pending · ${rateDisplay}`
                      : `${quantity} · ${rateDisplay} · cost pending`
              const lineStatus = line.reconciliation_status ?? line.status
              const lineStatusLabel = COST_STATUS_LABELS[lineStatus] ?? 'Estimate only'
              const linePostedThrough = formatCostTimestamp(line.posted_through ?? line.observed_through)
              const lineMath = line.original_estimate_usd !== undefined || line.posted_cost_usd !== undefined || line.variance_usd !== undefined
              return (
                <div key={`${line.lane_id}-${line.component}`}>
                  <strong>{line.component}</strong>
                  <span>{amount}</span>
                  {lineMath && <small>Original {line.original_estimate_usd == null ? 'pending' : formatUsd(line.original_estimate_usd)} · Posted {line.posted_cost_usd == null ? 'pending' : formatUsd(line.posted_cost_usd)} · Variance {line.variance_usd == null ? 'pending' : formatUsd(line.variance_usd)}</small>}
                  <small>{lineStatusLabel}{linePostedThrough ? ` through ${linePostedThrough}` : ''} · {sourceLabel} · {timestampLabel} <time dateTime={line.source_as_of}>{timestamp}</time></small>
                </div>
              )
            })}
          </div>
        </section>
      ))}
      <p>{receipt.note}</p>
    </details>
  )
}

function priorityLabel(corners: CustomerCorner[]): string {
  return corners.map((corner) => corner.toUpperCase()).join(' + ')
}

interface RoundWhy {
  // What the room reads. One or two sentences, no port number, no security
  // group, no instruction only the operator could carry out.
  headline: string
  // The operator's full account, folded away rather than deleted. Null when the
  // headline is already the whole of it.
  detail: string | null
}

/**
 * The two registers of the WHY panel on the fight card.
 *
 * The refusal is checked before the recommender's rationale, and the order is
 * the point: a round that cannot run tonight has to say so in the slot marked
 * WHY, even when it is the round the recommender picked.
 */
function selectedRoundWhy(
  round: CatalogResponse['rounds'][number],
  recommendation: LocalRecommendation,
): RoundWhy {
  const headline = round.availability_headline ?? round.availability_reason
  if (headline) {
    const detail = round.availability_reason && round.availability_reason !== headline
      ? round.availability_reason
      : null
    return { headline, detail }
  }
  if (round.id === recommendation.round_id) return { headline: recommendation.reason, detail: null }
  if (round.availability !== 'ready') {
    return { headline: `This ${round.availability} round is non-executable; no adapter, verifier, or timer is available.`, detail: null }
  }
  return { headline: `Operator-selected ready round; the evidence and stop boundary follow “${round.title}.”`, detail: null }
}

/**
 * The one line under the fight card's buttons when the selected round is refused.
 *
 * This strip is a status token at 5-8px, and it used to be handed the entire
 * `availability_reason` paragraph: a full-width smear of overlapping lines
 * repeating, illegibly, prose the WHY panel was already showing in full. It now
 * says the one thing the panel cannot -- where to go next -- and only when
 * there is somewhere to go, because a ring that is not ready refuses every
 * round and pointing at the round list would be sending the room in a circle.
 */
function roundLockNote(
  round: CatalogResponse['rounds'][number],
  rounds: CatalogResponse['rounds'],
  state: RoundCardState,
  statuses: Record<RoundId, FightCardRoundStatus> | null,
): string {
  if (state === 'cleanup_in_progress') {
    return 'CLEANUP IN PROGRESS · OTHER ROUNDS REMAIN AVAILABLE'
  }
  if (state === 'temporarily_unavailable') {
    return 'OPENS AUTOMATICALLY · OTHER ROUNDS REMAIN AVAILABLE'
  }
  const alternative = rounds.some((item) => (
    item.id !== round.id
    && (statuses?.[item.id]?.can_start ?? item.availability === 'ready')
  ))
  return alternative
    ? 'UNAVAILABLE TONIGHT · CHANGE ROUND TO PICK ONE THAT CAN RUN'
    : 'UNAVAILABLE TONIGHT · NO ROUND CAN RUN RIGHT NOW'
}

/**
 * The ring has not answered for the round on screen yet, so nothing is known
 * about it -- which is not the same fact as the ring being busy, and must not
 * borrow that sentence. It says what is happening and stops.
 */
const RING_STATUS_UNREAD = 'CHECKING ALL SIX ROUNDS · PREPARE UNLOCKS WHEN THE BOARD ANSWERS'

/**
 * Why PREPARE FIGHT CARD will not arm, or null when it will.
 *
 * THE DEFECT THIS REPLACES. Whether the button was live was decided in one
 * place and the reasons were written in another. The all-round snapshot is now
 * the one value both branches consume: missing knowledge locks the control,
 * and every non-ready machine state carries visible copy.
 *
 * That state is not a corner case. It is entered on every fresh tab, because
 * the catalog poll can turn the API indicator green before the status-board
 * poll lands. It no longer reappears on every tile press because one snapshot
 * already contains all six rounds.
 *
 * So the sentence and the disabled state are now ONE VALUE, and `canPrepare` is
 * this returning null and nothing else. A refusal with no wording stops being
 * a thing that can be written down.
 */
function prepareRefusal(params: {
  uiReview: boolean
  restoringSession: boolean
  apiStatus: ApiStatus
  boardFresh: boolean
  ringStatus: FightCardRoundStatus | null
  roundStatuses: Record<RoundId, FightCardRoundStatus> | null
  round: CatalogResponse['rounds'][number]
  rounds: CatalogResponse['rounds']
  roundState: RoundCardState
  competitor?: CompetitorId
}): string | null {
  if (params.restoringSession) return 'RESTORING LIVE BOUT…'
  if (params.uiReview) return null
  if (params.apiStatus === 'offline') return 'LIVE UPDATES OFFLINE · LIVE PROOF LOCKED'
  // Ahead of the ring deliberately: the catalog already settled this without
  // asking, and "checking the ring" on a round that cannot run tonight is a
  // wait that never ends.
  if (
    params.roundState === 'cleanup_in_progress'
    || params.roundState === 'temporarily_unavailable'
    || params.roundState === 'unavailable'
  ) {
    return roundLockNote(
      params.round,
      params.rounds,
      params.roundState,
      params.roundStatuses,
    )
  }
  if (params.apiStatus !== 'online' || !params.boardFresh || params.ringStatus === null) {
    return params.ringStatus && !params.boardFresh
      ? 'ROUND STATUS STALE · PREPARE LOCKED UNTIL THE BOARD ANSWERS'
      : RING_STATUS_UNREAD
  }
  if (!roundCanStart(params.ringStatus)) {
    return roundBoardMessage(params.round.id, params.ringStatus, params.competitor)
  }
  return null
}

function laneReceiptTime(milliseconds: number | null): string {
  return milliseconds === null ? 'NOT TIMED' : `${(milliseconds / 1000).toFixed(2)}s`
}

function towelCutoffMs(session: DemoSession): number | null {
  const cutoff = session.towel?.cutoff_ms ?? session.towel?.lower_bound_ms
  return typeof cutoff === 'number' && Number.isFinite(cutoff) && cutoff >= 0 ? cutoff : null
}

/** A failed lane's raw elapsed_ms is not an exact time or a certified floor. */
function receiptLaneValue(classified: ClassifiedSessionOutcome, laneId: LaneId): string {
  const lane = classified.evidence[laneId]
  if (lane.notSupported) return 'N/A'
  if (lane.exactMs !== null) return laneReceiptTime(lane.exactMs)
  return lane.lowerBoundMs === null ? 'NOT VERIFIED' : `>${laneReceiptTime(lane.lowerBoundMs)}`
}

function receiptLaneStatus(session: DemoSession, classified: ClassifiedSessionOutcome, laneId: LaneId): string {
  const lane = classified.evidence[laneId]
  if (lane.lowerBoundMs !== null && lane.exactMs === null) return 'UNVERIFIED WHEN STOPPED · LOWER BOUND'
  if (!session.towel) return roundSixDisplayLane(session, laneId).status
  if (lane.notSupported) return 'NOT SUPPORTED · N/A'
  return lane.exactMs === null ? 'NO EXACT RESULT' : 'EXACT VERIFIED'
}

function towelCleanupAllowsExit(session: DemoSession): boolean {
  return !session.towel || session.towel.state === 'ready'
}

function cleanupAllowsTerminalActions(session: DemoSession): boolean {
  // Round 5 is the only round that creates a per-bout billable Proxy and whose
  // backstage ring cleanup could stall (a warm-slot CAS race). Its sealed
  // receipt/score is the end user's outcome, so Share, See Details / Instant
  // Replay, What it cost, and Next Round must be immediately available
  // regardless of ring cleanup — which now converges automatically backstage
  // and is an operator concern only. (Next Round is safe on an unclean ring: it
  // navigates to a different round or the recap, and starting a NEW Round 5
  // bout independently requires the ring to be READY, which the fight card /
  // arm path still gates on.) Other rounds keep their existing towel-exit gate.
  if (isRoundFive(session)) return true
  return towelCleanupAllowsExit(session)
}

function proofNavigationAllowsExit(session: DemoSession): boolean {
  // `towelled` is the terminal stopped-short result for every round, Round 5
  // included. The moment the result is posted the operator can leave it:
  // dropping this browser's view neither cancels the backstage cleanup task,
  // releases its per-round lease, nor marks cleanup complete. Round 5's built-in
  // pooled path plus the selected AWS proxy teardown keep settling backstage
  // regardless, so there is no reason to trap the operator on the posted towel.
  if (session.state === 'towelled') return true
  // Declared and failed results retain their existing cleanup requirements: a
  // verified or failed Round 5 that has not confirmed teardown may still own a
  // run-created proxy, so those exits stay gated on cleanup settling.
  return cleanupAllowsTerminalActions(session)
}

function competitorReceiptValue(session: DemoSession, classified: ClassifiedSessionOutcome): string {
  if (session.towel) return receiptLaneValue(classified, 'competitor')
  // Rounds 4 and 6 race an AWS lane; only an installation without it has nothing to time.
  if (
    (isRoundFour(session) || isRoundSix(session))
    && session.lanes.competitor.state === 'not_supported'
  ) {
    return 'NOT EXECUTED / TIMED'
  }
  return session.lanes.competitor.state === 'not_supported'
    ? 'NO AUTO SCALE-TO-ZERO'
    : receiptLaneValue(classified, 'competitor')
}

function measuredAt(session: DemoSession): string {
  const measured = new Date(session.updated_at)
  return Number.isNaN(measured.getTime()) ? session.updated_at : measured.toISOString()
}

/**
 * The same outcome, worded for the verdict band and nowhere else.
 *
 * The shared classification is the record. It travels to the scorecard and
 * onto the share receipt, and both of those leave this screen behind, so both
 * have to restate every caveat themselves. The band is the one surface that
 * does not have to. It
 * sits between two lane captions already carrying each lane's proof state and
 * a towel strip already saying the result is frozen, so spelling all of it out
 * again in 40px type ran the band to three lines and pushed the actions row
 * off the bottom of the screen.
 *
 * What is left is what nothing around the band says: the round outcome, who
 * the stoppage was adjudicated for, and that there is no margin. The copy
 * contract picks that vocabulary -- `STOPPED SHORT` and `NO WINNER DECLARED`
 * are its round-outcome phrases, and its lane-proof-state phrases are reserved
 * for lanes, which is where they already are.
 */
function verdictBandOutcome(session: DemoSession): string | null {
  const classified = classifyOutcome(session)
  const winner = classified.formalWinner === 'lakebase'
    || classified.formalWinner === 'competitor'
    ? session.lanes[classified.formalWinner].name.toUpperCase()
    : null
  if (!session.towel) return classified.headline
  if (classified.status === 'declared_capability' && winner) {
    return `STOPPED SHORT · ${winner} CAPABILITY WIN · MARGIN N/A`
  }
  if (classified.status === 'adjudicated_stoppage') return classified.headline
  if (
    classified.status === 'no_verified_evidence'
    && classified.evidence.exactLane === null
  ) {
    return 'STOPPED SHORT · NO WINNER DECLARED · MARGIN N/A'
  }
  return classified.headline
}

/**
 * How long a verdict line runs, so the band can size it to fit. Press Start 2P sets
 * every glyph one em wide, so the band's 2.65vw headline holds about 34 characters a
 * line. An adjudicated towel's verdict names both lanes and runs past a hundred: at
 * the headline size it took three lines, and on Round 5 it pushed the cleanup line
 * off the bottom of the frame.
 */
/**
 * The proof header's title, told its own length so its size can fit its column.
 * The desktop title never wraps, and at the header's size Round 6's "Move live
 * application data into the lakehouse" ran under the state badge and the sound
 * button. See `.proof-header h1`.
 */
function titleFit(title: string): CSSProperties {
  return { '--title-chars': title.length } as CSSProperties
}

function verdictLength(text: string | null | undefined): 'medium' | 'long' | undefined {
  const length = text?.length ?? 0
  return length > 59 ? 'long' : length > 34 ? 'medium' : undefined
}

function receiptId(session: DemoSession): string {
  return session.id.replace(/[^a-z0-9]/gi, '').slice(0, 8).toUpperCase() || 'LIVE'
}

type ReceiptWinner = FormalWinner
type ReceiptKind = 'round' | 'idle'

/**
 * Which of the two Fable share layouts the operator has chosen for the PNG.
 * `health-bars` (Fable 5.1 / "1b") is the default; `knockout` (1a) stays
 * available behind the modal selector. Both are drawn from the same verified
 * receipt -- the choice only picks the layout, never the facts. Towel, tie and
 * incomplete receipts ignore this and always draw the scorecard fallback.
 */
export type ReceiptCardStyle = 'health-bars' | 'knockout'

/** The default layout for a fresh Share modal: always the health-bars card. */
export const DEFAULT_RECEIPT_CARD_STYLE: ReceiptCardStyle = 'health-bars'

/**
 * The skin a share card is drawn in. `halloween` is offered, checked, from October 1 through
 * November 1 (`isHalloweenSeason`), on the two layouts it re-skins. The facts are the same in
 * both skins, and the scorecard fallback is always `classic`.
 */
export type ReceiptCardTheme = 'classic' | 'halloween'

export interface ReceiptPresentation {
  kind: ReceiptKind
  title: string
  focus: string
  winner: ReceiptWinner
  lakebaseLabel?: string
  competitorLabel?: string
  lakebaseValue: string
  competitorValue: string
  lakebaseStatus: string
  competitorStatus: string
  competitorCapabilityGap: boolean
  verdictLabel: string
  verdict: string
  fairness: string
  measuredAt: string
  verifiedStamp: string
  receiptLabel: string
  integrityDetail?: string
  knockout?: ReceiptKnockout
  healthBars?: ReceiptHealthBars
}

/**
 * The health-bar treatment of a receipt: both lanes' clocks drawn to scale,
 * the verdict in human units, and the exact margin beside it. Present only on
 * a complete, untowelled receipt with a named winner -- see
 * `receiptHealthBars`. Absent, the card is the scorecard (or the knockout
 * layout when the operator selects it).
 */
export interface ReceiptHealthBars {
  /** What the bars measure, printed as the card's title. */
  title: string
  /** Each lane's fill as a share of the full track: the slower lane is 1, an untimed lane 0. */
  fill: Record<LaneId, number>
  /** '14 SECONDS VS 10 MINUTES' when honest rounding keeps the order; else the ledger headline. */
  verdict: string
  /** Winner and exact margin ('LAKEBASE · 607.57s SOONER'); null when the verdict is the ledger headline. */
  aside: string | null
  /** The lane the verdict credits. */
  winner: LaneId
  /** The challenger has no clock: its track stays empty and prints why. */
  capabilityGap: boolean
}

/**
 * The one-figure treatment of a receipt: what the knockout card leads with,
 * the condition it may not travel without, and which corner it belongs to.
 * Present only on a complete, untowelled receipt with a named winner -- see
 * `receiptKnockout`. Absent, the card is the scorecard.
 */
export interface ReceiptKnockout {
  /** '45×' at 2× and above; the exact margin below that; the home clock on a capability gap. */
  hero: string
  /** The ledger headline (≤ 80 chars), or a structured line that says the same thing. */
  qualifier: string
  /** The round in plain words, printed top right in place of the verified stamp. */
  setup: string
  /** The scorecard's own chip word for this receipt. */
  chip: 'EARLIER' | 'WINNER'
  /** Home red or challenger blue -- the hero's drop shadow, never hardcoded to the home corner. */
  winnerColor: '#e8482e' | '#4a83e8'
  /** Which lane the chip sits over. */
  winner: LaneId
  /** The challenger has no clock: the right lane prints why instead of a time. */
  capabilityGap: boolean
}

function roundFiveCensoredLowerBoundMilliseconds(session: DemoSession, laneId: LaneId): number | null {
  const lowerBound = session.towel?.censored_lower_bounds_ms?.[laneId]
  return typeof lowerBound === 'number' && Number.isFinite(lowerBound) && lowerBound >= 0
    ? lowerBound
    : null
}

/**
 * The start gap every receipt surface prints: how far apart the two lanes
 * started, so lower is fairer.
 *
 * Round 5 reads it from the setup workflows' launch skew after the one bell.
 * Its `fairness.launch_skew_ms` is a different number and is never a start gap:
 * each lane runs on its own runner, and that figure is the wider of the two
 * lanes' own four-shard launch spreads (receipt 69D4C724: lanes 0.015 ms apart,
 * Aurora's shards 8.758 ms apart). Every other round's fairness skew is the
 * verifier's own gap between the lanes.
 */
function receiptStartSkewMilliseconds(session: DemoSession): number | null {
  const skew = isRoundFive(session)
    ? isRoundFiveSetupEvidence(session.round5_setup)
      ? session.round5_setup?.workflow_launch_skew_ms
      : null
    : session.fairness.launch_skew_ms
  return typeof skew === 'number' && Number.isFinite(skew) && skew >= 0 ? skew : null
}

function receiptStartSkewDisplay(session: DemoSession): string {
  const skew = receiptStartSkewMilliseconds(session)
  return skew === null ? 'N/A' : `${skew.toFixed(3)}ms`
}

/**
 * The winner-chip word under a Round 5 receipt lane. Under the fan-in protocol
 * the win is reaching exactly 10,000 held clients first (or together), never a
 * setup-clock comparison -- so it must not read "Earlier pooled path" / "Same
 * setup time". The legacy scorecard keeps the older setup wording.
 */
function roundFiveWinnerChip(session: DemoSession, winner: ReceiptWinner): string {
  if (roundFiveUsesFanIn(session)) {
    return winner === 'tie' ? 'Reached 10,000 clients together' : 'Reached 10,000 clients first'
  }
  return winner === 'tie' ? 'Same setup time' : 'Earlier pooled path'
}

function roundFiveVerifiedVerdict(session: DemoSession): string {
  const classified = classifyOutcome(session)
  if (!classified.contractComplete) return classified.headline
  const recurringFanIn = roundFiveUsesFanIn(session)
  if (!recurringFanIn) {
    return roundFiveIsExplicitLegacy(session)
      ? 'Legacy Round 5 scorecard decoded · current 10,000-client fan-in result not recorded'
      : 'Round 5 protocol evidence unavailable · no result inferred'
  }
  if (classified.formalWinner === 'tie') {
    return 'Both lanes reached exactly 10,000 held clients together'
  }
  const winnerId = classified.formalWinner
  const winner = winnerId === 'lakebase' || winnerId === 'competitor'
    ? session.round5_setup?.lanes?.[winnerId]?.name ?? session.lanes[winnerId].name
    : 'Verified lane'
  const marginLabel = classified.marginMs !== null
    ? compactDuration(classified.marginMs)
    : 'an unreported margin'
  return `${winner} reached exactly 10,000 held clients · ${marginLabel} sooner`
}

/**
 * Round 5's fair-start line, as ROUNDS.md states the V4 contract: one bell, the
 * two lanes' start gap, each lane on its own clock to exactly 10,000 held
 * clients, and each lane's own shard-launch spread (recorded, not scored).
 * "Shared post-readiness T0" belonged to V3's shared barrier, where both lanes
 * waited to be ready; a V4 clock includes the AWS lane building its Proxy, so
 * that phrase would contradict the very clocks beside it.
 */
function roundFiveFairness(session: DemoSession): string {
  if (!roundFiveUsesFanIn(session)) {
    return 'Legacy Round 5 scorecard decoded · current 10,000-client fan-in contract not recorded'
  }
  const shardSpread = session.fairness.launch_skew_ms
  const shardSpreadLabel = typeof shardSpread === 'number' && Number.isFinite(shardSpread) && shardSpread >= 0
    ? `${shardSpread.toFixed(3)} ms`
    : 'N/A'
  if (!roundFiveBellRuntime(session)) {
    return `Shared post-readiness monotonic T0 · Fan-in launch skew ${shardSpreadLabel} · Each clock stopped at exactly 10,000 authenticated held clients`
  }
  const startGap = receiptStartSkewMilliseconds(session)
  const parts = [
    'One server bell',
    startGap === null ? 'Lane start gap not recorded' : `Lanes started ${startGap.toFixed(3)} ms apart`,
    'Each clock runs to exactly 10,000 authenticated held clients',
  ]
  if (shardSpreadLabel !== 'N/A') parts.push(`Each lane's shards launched within ${shardSpreadLabel}`)
  return parts.join(' · ')
}

function roundFiveIntegrityDetail(session: DemoSession): string {
  return roundFiveUsesFanIn(session)
    ? `INTEGRITY · EXACT 10,000-CLIENT MARGIN ${roundFiveFanInMarginDisplay(session)} · 10,000 AUTHENTICATED + HELD / LANE ✓ · 30S HOLD / LANE ✓ · 64 SPARSE SAMPLES / LANE ✓ · DIRECT-OBSERVER MULTIPLEXING ✓ · CLEANUP VERIFIED ✓ · LAKEBASE INCLUDED POOL / 0 PER-BOUT POOLING CHANGES · ${byCompetitor(session.competitor.id, {
      aurora: 'SELECTED AWS PATH / 9 JOURNALED RESOURCES + TARGET DRAIN/REBIND',
      rds: 'SELECTED AWS PATH / 9 JOURNALED RESOURCES + TARGET DRAIN/REBIND',
      azure: 'SELECTED AZURE PATH / PGBOUNCER SWITCHED ON + CLIENT LIMIT RAISED',
      alloydb: 'GCP / MANAGED POOL SWITCHED ON + CLIENT LIMIT RAISED · SEPARATE PROBE COMMITTED AND CLOSED · UPDATE COMPLETE · INSTANCE SETTINGS VERIFIED',
    })}`
    : 'INTEGRITY · LEGACY SCORECARD DECODED · CURRENT 10,000-CLIENT FAN-IN EVIDENCE NOT RECORDED'
}

function publicDemoUrl(): string | null {
  const local = window.location.hostname === '127.0.0.1' || window.location.hostname === 'localhost'
  return local ? null : `${window.location.origin}${window.location.pathname}`
}

function linkedInHook(session: DemoSession, classified: ClassifiedSessionOutcome): string {
  const winner = classified.formalWinner
  if (session.towel) {
    const cutoff = towelCutoffMs(session)
    const stopped = `I threw in the towel${cutoff === null ? '' : ` at ${laneReceiptTime(cutoff)}`}`
    if (session.towel.active_lane === 'competitor' && winner === 'lakebase'
      && session.towel.cutoff_ms === undefined && classified.evidence.competitor.lowerBoundMs !== null) {
      return `${stopped} — Lakebase verified in ${receiptLaneValue(classified, 'lakebase')}; ${session.competitor.short_name} was unverified when stopped, so its result is ${receiptLaneValue(classified, 'competitor')}. 🥊`
    }
    const result = winner === 'lakebase' || winner === 'competitor'
      ? `${session.lanes[winner].name} kept its exact ${receiptLaneValue(classified, winner)} result`
      : 'no exact winner was declared'
    return `${stopped} — ${result}; ${session.lanes.lakebase.name} · ${receiptLaneValue(classified, 'lakebase')}; ${session.lanes.competitor.name} · ${receiptLaneValue(classified, 'competitor')}. 🥊`
  }
  if (isRoundFive(session)) {
    const runtime = session.round5_runtime?.protocol === ROUND_FIVE_BELL_PROTOCOL
      ? session.round5_runtime
      : null
    if (runtime) {
      return `One accepted bell: Lakebase ${laneReceiptTime(runtime.lanes.lakebase.bell_to_10000_observed_ms)}; selected ${cloudOf(session)} path ${laneReceiptTime(runtime.lanes.competitor.bell_to_10000_observed_ms)} to the observed exact 10,000-client held gate. ${roundFiveVerifiedVerdict(session)}. Both held for 30 seconds, passed 64 held-connection checks, and proved backend multiplexing. ${roundFiveNotTested(session)}. 🥊`
    }
    if (roundFiveUsesFanIn(session)) {
      return `One accepted bell: Lakebase ${laneReceiptTime(session.lanes.lakebase.elapsed_ms)}; selected ${cloudOf(session)} path ${laneReceiptTime(session.lanes.competitor.elapsed_ms)} to the observed exact 10,000-client held gate. ${roundFiveVerifiedVerdict(session)}. Both held for 30 seconds, passed 64 held-connection checks, and proved backend multiplexing. ${roundFiveNotTested(session)}. 🥊`
    }
    return 'Legacy Round 5 scorecard decoded. The current 10,000-client fan-in result was not recorded, so no fan-in claim is shown. 🥊'
  }
  if (classified.resultStatus === 'adjudicated_stoppage') return `${classified.headline} 🥊`
  const lakebaseMs = classified.evidence.lakebase.exactMs
  const difference = classified.marginMs === null ? null : laneReceiptTime(classified.marginMs)

  if (session.round.id === 'wake_idle_app') {
    if (session.lanes.competitor.state === 'not_supported') {
      return `Lakebase woke from zero and completed a real PostgreSQL transaction. ${session.competitor.short_name} cannot enter this round. 🥊`
    }
    if (winner === 'lakebase' && difference) {
      return `Lakebase woke from zero and completed a real PostgreSQL transaction ${difference} before ${session.competitor.short_name}. 🥊`
    }
  }
  if (session.round.id === 'make_schema_change_safely' && winner === 'lakebase' && difference) {
    return `Lakebase branched, changed the schema, and verified the app transaction ${difference} before ${session.competitor.short_name}. 🥊`
  }
  if (session.round.id === 'recover_deleted_order' && winner === 'lakebase' && difference) {
    return `Lakebase recovered the exact deleted order ${difference} before ${session.competitor.short_name}, while the source stayed deleted. 🥊`
  }
  if (isRoundFour(session)) {
    if (session.lanes.competitor.state === 'not_supported') {
      return `Lakebase put one Delta change into the live app in ${laneReceiptTime(lakebaseMs)} through its synced table. This installation has no ${cloudOf(session)} lane, so nothing was compared. 🥊`
    }
    if (winner === 'lakebase' && difference) {
      return `Lakebase put one Delta change into the live app ${difference} before ${roundFourStackLabel(session, 'competitor')}, with both integrations starting cold at the bell. 🥊`
    }
  }
  if (isRoundSix(session)) {
    if (session.lanes.competitor.state === 'not_supported') {
      return `Lakebase's built-in change feed put one live checkout into Delta in ${laneReceiptTime(lakebaseMs)}. This installation has no ${cloudOf(session)} lane, so nothing was compared. 🥊`
    }
    if (winner === 'lakebase' && difference) {
      return `Lakebase's built-in change feed put one live checkout into Delta ${difference} before ${roundSixStackLabel(session, 'competitor')}, which cold started at the bell. 🥊`
    }
  }
  return `${session.remembered_result ?? 'Two live PostgreSQL databases completed the same proof.'} 🥊`
}

// Exported for the receipt-copy contract test; it remains a pure renderer.
// eslint-disable-next-line react-refresh/only-export-components
export function linkedInReceipt(session: DemoSession, roundNumber: number): string {
  const demoUrl = publicDemoUrl()
  const classified = classifyOutcome(session)
  if (
    isRoundFive(session)
    && session.towel
    && !roundFiveBellRuntime(session)
    && classified.outcome.outcome_id === 'one_sided_setup_verified_towel'
  ) {
    const exactLane = classified.evidence.exactLane
    if (!exactLane) throw new Error('Round 5 one-sided receipt has no exact setup lane.')
    const unfinishedLane: LaneId = exactLane === 'lakebase' ? 'competitor' : 'lakebase'
    const exact = classified.evidence[exactLane].exactMs
    const lowerBound = classified.evidence[unfinishedLane].lowerBoundMs
    const lowerBoundLabel = lowerBound === null ? 'NOT VERIFIED' : `>${laneReceiptTime(lowerBound)}`
    const exactName = session.round5_setup?.lanes?.[exactLane]?.name
      ?? session.lanes[exactLane].name
    const unfinishedName = session.round5_setup?.lanes?.[unfinishedLane]?.name
      ?? session.lanes[unfinishedLane].name
    const fanIn = roundFiveUsesFanIn(session)
    const downstream = fanIn
      ? 'The 10,000-client fan-in never started'
      : 'The current 10,000-client fan-in was not recorded by this legacy scorecard'
    const receiptBoundary = fanIn
      ? 'Setup evidence only; the one-bell 10,000-client fan-in never started'
      : 'Legacy setup evidence only; current 10,000-client fan-in evidence was not recorded'
    const lines = [
      `${exactName} reached verified pooled-path setup in ${laneReceiptTime(exact)}. ${unfinishedName} was still unverified ${lowerBound === null ? 'without an exact lower bound' : `beyond ${laneReceiptTime(lowerBound)}`}. ${downstream}, so Round 5 declared no winner or margin. 🥊`,
      '',
      `${exactLane === 'lakebase' ? '🔴' : '🔵'} ${exactName} · ${laneReceiptTime(exact)} · exact setup verified`,
      `${unfinishedLane === 'lakebase' ? '🔴' : '🔵'} ${unfinishedName} · ${lowerBoundLabel} · unverified${lowerBound === null ? '' : ' lower bound'}`,
      '',
      `ROUND ${roundNumber} · ${ROUND_FIVE_DISPLAY_TITLE}`,
      classified.headline,
      `Receipt ${receiptId(session)} · ${receiptBoundary} · One live run, not a benchmark.`,
    ]
    if (demoUrl) lines.push(`Try the same round → ${demoUrl}`)
    lines.push('', `#Lakebase #PostgreSQL #${cloudOf(session)} #Databricks`)
    return lines.join('\n')
  }
  // A V4 bell towel is shared from the same enabled Share control the arena
  // offers, so its caption must be a real receipt that agrees with the poster --
  // the canonical runtime lane values and the honest no-winner verdict -- rather
  // than the generic "not shareable" fallback below.
  if (isRoundFive(session) && roundFiveBellRuntime(session) && session.towel) {
    const lakebase = roundFiveLanePresentationOrThrow(session, 'lakebase')
    const competitor = roundFiveLanePresentationOrThrow(session, 'competitor')
    const lakebaseName = session.round5_setup?.lanes?.lakebase?.name ?? 'Lakebase'
    const competitorName = session.round5_setup?.lanes?.competitor?.name
      ?? session.lanes.competitor.name
    const lines = [
      `${classified.headline} 🥊`,
      '',
      `🔴 ${lakebaseName} · ${lakebase.value} · ${lakebase.status}`,
      `🔵 ${competitorName} · ${competitor.value} · ${competitor.status}`,
      '',
      `ROUND ${roundNumber} · ${ROUND_FIVE_DISPLAY_TITLE}`,
      roundFiveFairness(session),
      ...byCompetitor(session.competitor.id, {
        aurora: [], rds: [], azure: [],
        alloydb: [`${ROUND_FIVE_ALLOYDB_START} The bell starts AlloyDB’s pool switch. ${ROUND_FIVE_ALLOYDB_GATE}`],
      }),
      `Receipt ${receiptId(session)} · Towel thrown mid-bout · A comparison requires both lanes to pass the 30-second hold and 64 held-connection checks · One live run, not a benchmark.`,
    ]
    if (demoUrl) lines.push(`Try the same round → ${demoUrl}`)
    lines.push('', `#Lakebase #PostgreSQL #${cloudOf(session)} #Databricks`)
    return lines.join('\n')
  }
  if (!classified.shareable) {
    return [
      `${classified.headline} 🥊`,
      '',
      `ROUND ${roundNumber} · ${session.round.title}`,
      'This outcome is not shareable until the round contract completes.',
      `Receipt ${receiptId(session)} · No unsupported winner or margin was inferred.`,
    ].join('\n')
  }
  if (isRoundFive(session)) {
    const fanIn = roundFiveUsesFanIn(session)
    const lines = [
      linkedInHook(session, classified),
      '',
      [
        `🔴 Lakebase · ${fanIn ? '10,000 authenticated held clients' : 'legacy scorecard · 10,000-client fan-in not recorded'}`,
        fanIn ? roundFiveServerResetNote(session.lanes.lakebase) : '',
      ].filter(Boolean).join(' · '),
      [
        `🔵 ${opponentLabel('survive_connection_spike', session.competitor.id, session.competitor.short_name)} · ${fanIn ? '10,000 authenticated held clients' : 'legacy scorecard · 10,000-client fan-in not recorded'}`,
        fanIn ? roundFiveServerResetNote(session.lanes.competitor) : '',
      ].filter(Boolean).join(' · '),
      '',
      `ROUND ${roundNumber} · ${ROUND_FIVE_DISPLAY_TITLE}`,
      roundFiveVerifiedVerdict(session),
      roundFiveFairness(session),
      roundFiveIntegrityDetail(session),
      byCompetitor(session.competitor.id, {
        aurora: 'Database-only declared start · Lakebase included pooling · selected AWS reference path provisioned a new RDS Proxy and dependencies.',
        rds: 'Database-only declared start · Lakebase included pooling · selected AWS reference path provisioned a new RDS Proxy and dependencies.',
        azure: 'Database-only declared start · Lakebase included pooling · Azure turned on its built-in PgBouncer.',
        alloydb: `${ROUND_FIVE_ALLOYDB_START} Lakebase used its included pool. At the bell AlloyDB turned on its managed connection pool. ${ROUND_FIVE_ALLOYDB_GATE} Workers opened clients in waves and ran sampled queries during the hold.`,
      }),
      fanIn
    ? `Receipt ${receiptId(session)} · exact 10,000 authenticated held clients per lane; 30-second hold, 64 held-connection checks, direct-observer multiplexing, fairness, contracts, and cleanup are exact gates · ${roundFiveNotTested(session)} · One live run, not a benchmark.`
        : `Receipt ${receiptId(session)} · legacy scorecard decoded; current 10,000-client fan-in evidence was not recorded · One live run, not a benchmark.`,
    ]
    if (demoUrl) lines.push(`Try the same round → ${demoUrl}`)
    lines.push('', `#Lakebase #PostgreSQL #${cloudOf(session)} #Databricks`)
    return lines.join('\n')
  }
  if (isRoundFour(session)) {
    const evidence = modelScoreEvidence(session.lanes.lakebase)
    const awsLane = session.lanes.competitor.state !== 'not_supported'
    const lines = [
      linkedInHook(session, classified),
      '',
      `🔴 ${roundFourLaneLabel(session, 'lakebase')} · ${receiptLaneValue(classified, 'lakebase')}`,
      awsLane
        ? `🔵 ${roundFourLaneLabel(session, 'competitor')} · ${competitorReceiptValue(session, classified)}`
        : `🔵 ${session.competitor.short_name} · ${cloudOf(session)} lane not installed · not timed`,
      '',
      `ROUND ${roundNumber} · ${session.round.title}`,
      fairnessCopy(session),
      `Integrity · ${evidence.primaryKey} · risk score ${scoreText(evidence.score)} · model ${evidence.modelVersion} · Delta ${evidence.deltaVersion} · nonce ${evidence.proofNonce}`,
      `Receipt ${receiptId(session)} · One live run, not a benchmark.`,
      '',
      "Don't trust this post. Ring the bell yourself.",
    ]
    if (demoUrl) lines.push(`Try the same round → ${demoUrl}`)
    lines.push('', `#Lakebase #ReverseETL #PostgreSQL #${cloudOf(session)} #Databricks`)
    return lines.join('\n')
  }
  if (isRoundSix(session)) {
    const evidence = liveOrderEvidence(session.lanes.lakebase)
    const checkout = confirmedRoundSixCheckout(session)
    const awsLane = session.lanes.competitor.state !== 'not_supported'
    const lines = [
      linkedInHook(session, classified),
      '',
      `🔴 ${roundSixLaneLabel(session, 'lakebase')} · ${receiptLaneValue(classified, 'lakebase')}`,
      awsLane
        ? `🔵 ${roundSixLaneLabel(session, 'competitor')} · ${competitorReceiptValue(session, classified)}`
        : `🔵 ${session.competitor.short_name} · ${cloudOf(session)} lane not installed · not timed`,
      '',
      `ROUND ${roundNumber} · ${session.round.title}`,
      fairnessCopy(session),
      `Integrity · order ${evidence.orderId} · ${evidence.totalDisplay} · nonce ${evidence.proofNonce}`
        + (checkout ? ` · separate checkout ${checkout} committed` : ''),
      `Receipt ${receiptId(session)} · No throughput or p99 claim · One live run, not a benchmark.`,
      '',
      "Don't trust this post. Ring the bell yourself.",
    ]
    if (demoUrl) lines.push(`Try the same round → ${demoUrl}`)
    lines.push('', `#Lakebase #PostgreSQL #DeltaLake #${cloudOf(session)} #Databricks`)
    return lines.join('\n')
  }
  const lines = [
    linkedInHook(session, classified),
    '',
    'No slides. No spin. Same task. Two live PostgreSQL databases.',
    '',
    `ROUND ${roundNumber} · ${session.round.title}`,
    `🔴 Lakebase · ${receiptLaneValue(classified, 'lakebase')}`,
    `🔵 ${session.competitor.short_name} · ${competitorReceiptValue(session, classified)}`,
    '',
    fairnessCopy(session),
    `Receipt ${receiptId(session)} · One live run, not a benchmark.`,
    '',
    "Don't trust this post. Ring the bell yourself.",
  ]
  if (demoUrl) lines.push(`Try the same round → ${demoUrl}`)
  lines.push('', `#Lakebase #PostgreSQL #${cloudOf(session)} #Databricks`)
  return lines.join('\n')
}

function isShareableIdleProof(session: DemoSession): boolean {
  const cooldown = session.cooldown
  if (!cooldown || cooldown.mode !== 'return_to_idle' || cooldown.state !== 'ready') return false
  const lakebase = cooldown.lanes.lakebase
  const competitor = cooldown.lanes.competitor
  return lakebase.state === 'confirmed_zero'
    && lakebase.elapsed_ms !== null
    && (
      (competitor.state === 'confirmed_zero' && competitor.elapsed_ms !== null)
      || competitor.state === 'not_supported'
    )
}

function idleReceiptWinner(session: DemoSession): ReceiptWinner {
  const cooldown = session.cooldown
  if (!cooldown || cooldown.lanes.competitor.state === 'not_supported') return 'lakebase'
  const lakebase = cooldown.lanes.lakebase.elapsed_ms
  const competitor = cooldown.lanes.competitor.elapsed_ms
  if (lakebase === null || competitor === null || Math.abs(lakebase - competitor) < 500) return 'tie'
  return lakebase < competitor ? 'lakebase' : 'competitor'
}

function idleReceiptVerdict(session: DemoSession): string {
  const cooldown = session.cooldown
  if (!cooldown) return 'NO IDLE RESULT DECLARED'
  const lakebase = cooldown.lanes.lakebase.elapsed_ms
  const competitor = cooldown.lanes.competitor.elapsed_ms
  if (cooldown.lanes.competitor.state === 'not_supported') {
    return `LAKEBASE REACHED ZERO · ${byCompetitor(session.competitor.id, { aurora: 'RDS', rds: 'RDS', azure: 'AZURE POSTGRESQL', alloydb: 'ALLOYDB' })} CANNOT`
  }
  if (lakebase === null || competitor === null) return 'NO IDLE RESULT DECLARED'
  const difference = compactDuration(Math.abs(lakebase - competitor))
  const winner = idleReceiptWinner(session)
  if (winner === 'tie') return 'BOTH RETURNED TO ZERO TOGETHER'
  return winner === 'lakebase'
    ? `LAKEBASE RETURNED TO ZERO ${difference} SOONER`
    : `${session.competitor.short_name.toUpperCase()} RETURNED TO ZERO ${difference} SOONER`
}

function idleMeasuredAt(session: DemoSession): string {
  const cooldown = session.cooldown
  if (!cooldown) return measuredAt(session)
  const candidates = Object.values(cooldown.lanes)
    .map((lane) => lane.confirmed_at)
    .filter((value): value is string => value !== null)
    .map((value) => new Date(value))
    .filter((value) => !Number.isNaN(value.getTime()))
  if (candidates.length === 0) return measuredAt(session)
  return new Date(Math.max(...candidates.map((value) => value.getTime()))).toISOString()
}

function idleFairnessCopy(session: DemoSession): string {
  return session.cooldown?.lanes.competitor.state === 'not_supported'
    ? `Same reset bell · Lakebase clock stopped only at confirmed zero · ${byCompetitor(session.competitor.id, { aurora: 'RDS', rds: 'RDS', azure: 'Azure PostgreSQL', alloydb: 'AlloyDB' })} capability verified`
    : 'Same reset bell · Independent control planes · Each clock stopped only at confirmed zero'
}

function linkedInIdleReceipt(session: DemoSession): string {
  const cooldown = session.cooldown
  if (!cooldown || !isShareableIdleProof(session)) return ''
  const lakebaseMs = cooldown.lanes.lakebase.elapsed_ms!
  const competitorMs = cooldown.lanes.competitor.elapsed_ms
  const competitorUnsupported = cooldown.lanes.competitor.state === 'not_supported'
  const winner = idleReceiptWinner(session)
  let hook: string
  if (competitorUnsupported) {
    hook = `Lakebase returned to zero in ${compactDuration(lakebaseMs)}. ${session.competitor.short_name} has no automatic scale-to-zero. 🥊`
  } else if (competitorMs !== null && winner !== 'tie') {
    const leader = winner === 'lakebase' ? 'Lakebase' : session.competitor.short_name
    const trailer = winner === 'lakebase' ? session.competitor.short_name : 'Lakebase'
    hook = `${leader} returned to zero ${compactDuration(Math.abs(lakebaseMs - competitorMs))} before ${trailer}. Same reset bell. Two real control planes. 🥊`
  } else {
    hook = 'Lakebase and its opponent returned to zero together. Same reset bell. Two real control planes. 🥊'
  }
  const lines = [
    hook,
    '',
    `🔴 Lakebase · ${compactDuration(lakebaseMs)}`,
    `🔵 ${session.competitor.short_name} · ${competitorUnsupported ? 'NO AUTO SCALE-TO-ZERO' : compactDuration(competitorMs!)}`,
    '',
    "Don't trust this post. Ring the bell yourself.",
    `Receipt ${receiptId(session)} · One live run, not a benchmark.`,
  ]
  const demoUrl = publicDemoUrl()
  if (demoUrl) lines.push(`Try it → ${demoUrl}`)
  lines.push('', `#Lakebase #PostgreSQL #${cloudOf(session)} #Databricks`)
  return lines.join('\n')
}

function roundFiveLanePresentationOrThrow(
  session: DemoSession,
  laneId: LaneId,
): RoundFiveLanePresentation {
  const presentation = roundFiveLanePresentation(session, laneId)
  if (!presentation) {
    throw new Error('Round 5 V4 lane presentation requires the bell runtime.')
  }
  return presentation
}

/**
 * The receipt for a V4 bell Round 5 bout, built from the canonical runtime lane
 * presentation rather than the legacy `lanes.*.elapsed_ms` / setup stop. This is
 * what keeps the shared receipt (poster + PNG) and its caption in lockstep with
 * the arena: a lane that reached 10,000 clients but was towelled mid-hold shows
 * its exact `bell_to_10000_observed_ms` labelled "10,000 clients reached · hold
 * interrupted", never a 0.01s setup clock and never "EXACT VERIFIED".
 */
function roundFiveBellReceiptPresentation(
  session: DemoSession,
  kind: ReceiptKind,
  classified: ClassifiedSessionOutcome,
): ReceiptPresentation {
  const lakebase = roundFiveLanePresentationOrThrow(session, 'lakebase')
  const competitor = roundFiveLanePresentationOrThrow(session, 'competitor')
  const contractComplete = classified.contractComplete
  const towelled = Boolean(session.towel)
  const alloydb = byCompetitor(session.competitor.id, { aurora: false, rds: false, azure: false, alloydb: true })
  const competitorName = session.round5_setup?.lanes?.competitor?.name ?? session.lanes.competitor.name
  return {
    kind,
    title: ROUND_FIVE_DISPLAY_TITLE,
    focus: alloydb ? 'BOTH DATABASES WARM · 10,000 HELD CLIENTS · 30S HOLD' : 'EXACT 10,000-CLIENT FAN-IN · 30S HOLD',
    winner: classified.formalWinner,
    lakebaseLabel: alloydb
      ? 'Lakebase · fixed 2 CU · direct host awake from arm (untimed)'
      : session.round5_setup?.lanes?.lakebase?.name ?? 'Lakebase',
    competitorLabel: alloydb ? `${competitorName} · pool switch at the bell` : competitorName,
    lakebaseValue: lakebase.value,
    competitorValue: competitor.value,
    lakebaseStatus: lakebase.status,
    competitorStatus: competitor.status,
    competitorCapabilityGap: false,
    verdictLabel: contractComplete
      ? 'BOTH PATHS CONNECTED AND HELD 10,000 CLIENTS FROM THE SAME START · ALL GATES PASSED'
      : towelled
        ? 'TOWEL RESULT · THIS ROUND'
        : 'EXACT FAN-IN COMPARISON INCOMPLETE',
    verdict: classified.headline,
    fairness: roundFiveFairness(session),
    measuredAt: towelled ? session.towel!.requested_at : measuredAt(session),
    verifiedStamp: contractComplete
      ? 'FAN-IN VERIFIED'
      : towelled
        ? 'TOWELED LIVE'
        : 'NOT DECLARED',
    receiptLabel: towelled ? 'BOUT RECEIPT' : '10K FAN-IN RECEIPT',
    integrityDetail: contractComplete ? roundFiveIntegrityDetail(session) : undefined,
  }
}

/**
 * The multiplier for the hero, or null when a multiplier would mislead.
 *
 * Floored, never rounded: 45.38 prints as 45×, so the figure understates the
 * clocks rather than the reverse (the same rule `compactDuration` applies to
 * margins). Below 2× there is no multiplier at all -- "1.3×" reads as a rout
 * that a one-second gap does not support, so the exact margin leads instead.
 */
// Exported for the receipt contract test; it remains a pure function.
// eslint-disable-next-line react-refresh/only-export-components
export function knockoutRatioLabel(winnerMs: number, loserMs: number): string | null {
  if (!(winnerMs > 0) || !Number.isFinite(loserMs) || loserMs < winnerMs) return null
  const ratio = loserMs / winnerMs
  if (ratio < 2) return null
  return ratio >= 10
    ? `${Math.floor(ratio)}×`
    : `${(Math.floor(ratio * 10) / 10).toFixed(1)}×`
}

/**
 * A lane clock is usable for a drawn comparison only when it is a finite,
 * non-negative number. Anything else -- null, NaN, Infinity, a negative
 * placeholder -- is not a clock a bar or a ratio can honestly stand on, so it
 * collapses to null and the caller falls back.
 */
function validLaneClock(value: number | null | undefined): number | null {
  return typeof value === 'number' && Number.isFinite(value) && value >= 0 ? value : null
}

/**
 * The two exact clocks a receipt compares, read from the surface that owns
 * them: the cooldown for the idle receipt, the V4 bell runtime for Round 5
 * (never the legacy setup clock), the lanes otherwise. Each is validated to a
 * finite, non-negative number (or null). Shared by both share layouts
 * (`receiptKnockout` and `receiptHealthBars`).
 */
function receiptLaneClocks(
  session: DemoSession,
  kind: ReceiptKind,
): { lakebaseMs: number | null; competitorMs: number | null } {
  if (kind === 'idle') {
    const lanes = session.cooldown?.lanes
    return {
      lakebaseMs: validLaneClock(lanes?.lakebase.elapsed_ms),
      competitorMs: validLaneClock(lanes?.competitor.elapsed_ms),
    }
  }
  const { evidence } = classifyOutcome(session)
  return {
    lakebaseMs: evidence.lakebase.exactMs,
    competitorMs: evidence.competitor.exactMs,
  }
}

/**
 * Whether a receipt may lead with one figure, and what the figure is.
 *
 * Undefined -- keep the scorecard -- for a towel, a tie, an incomplete
 * contract, a legacy Round 5 scorecard, or a race with a clock missing: none
 * of those has anything a headline number could honestly stand for. A
 * capability gap (a Round 4 or Round 6 installation without its AWS lane, or a
 * challenger that cannot enter) has no ratio and no margin, so the hero is the
 * home clock itself and the right lane says why there was no race.
 */
function receiptKnockout(
  session: DemoSession,
  kind: ReceiptKind,
  receipt: ReceiptPresentation,
): ReceiptKnockout | undefined {
  if (session.towel) return undefined
  const winner = receipt.winner
  if (winner !== 'lakebase' && winner !== 'competitor') return undefined
  if (kind === 'round') {
    if (!classifyOutcome(session).contractComplete) return undefined
    if (isRoundFive(session) && !roundFiveUsesFanIn(session)) return undefined
  }
  const winnerName = winner === 'lakebase' ? 'LAKEBASE' : session.competitor.short_name.toUpperCase()
  const headline = receipt.verdict
  const roundFive = kind === 'round' && isRoundFive(session)
  const setup = roundFive ? '10,000 CLIENTS · ONE BELL · 30S HOLD' : receipt.title.toUpperCase()
  const chip = roundFive ? 'EARLIER' : 'WINNER'
  const winnerColor = winner === 'lakebase' ? '#e8482e' : '#4a83e8'

  if (receipt.competitorCapabilityGap) {
    if (winner !== 'lakebase' || !/^\d/.test(receipt.lakebaseValue)) return undefined
    return {
      hero: receipt.lakebaseValue,
      qualifier: headline.length <= 80
        ? headline
        : `${winnerName} CAPABILITY WIN · OPPONENT NOT TIMED · MARGIN N/A`,
      setup, chip, winnerColor, winner, capabilityGap: true,
    }
  }

  const { lakebaseMs, competitorMs } = receiptLaneClocks(session, kind)
  if (lakebaseMs === null || competitorMs === null) return undefined
  const winnerMs = winner === 'lakebase' ? lakebaseMs : competitorMs
  const loserMs = winner === 'lakebase' ? competitorMs : lakebaseMs
  const marginMs = Math.abs(competitorMs - lakebaseMs)
  const marginLabel = kind === 'idle' ? compactDuration(marginMs) : preciseDuration(marginMs)
  return {
    hero: knockoutRatioLabel(winnerMs, loserMs) ?? marginLabel,
    qualifier: headline.length <= 80 ? headline : `${winnerName} WINS · MARGIN ${marginLabel}`,
    setup, chip, winnerColor, winner, capabilityGap: false,
  }
}

/**
 * A clock in the units a reader says aloud -- '14 SECONDS', '10 MINUTES',
 * '2M 45S', '2.4 SECONDS' -- rounded in the direction the caller names, and
 * only into a unit that stays within 15% of the clock. The verdict rounds the
 * winner up and the loser down, so the human line never flatters the claim;
 * `seconds` is what the label stands for, so a caller can refuse a pair that
 * rounding would put in the wrong order.
 */
// Exported for the receipt contract test; it remains a pure function.
// eslint-disable-next-line react-refresh/only-export-components
export function humanDuration(milliseconds: number, mode: 'up' | 'down'): { label: string; seconds: number } {
  const clock = Math.max(0, milliseconds) / 1000
  const round = mode === 'up' ? Math.ceil : Math.floor
  const near = (seconds: number) => Math.abs(seconds - clock) <= clock * 0.15
  const minutes = round(clock / 60)
  if (minutes > 0 && near(minutes * 60)) {
    return { label: `${minutes} ${minutes === 1 ? 'MINUTE' : 'MINUTES'}`, seconds: minutes * 60 }
  }
  if (clock >= 60) {
    let wholeMinutes = Math.floor(clock / 60)
    let rest = round(clock - wholeMinutes * 60)
    if (rest === 60) {
      wholeMinutes += 1
      rest = 0
    }
    return { label: `${wholeMinutes}M ${String(rest).padStart(2, '0')}S`, seconds: wholeMinutes * 60 + rest }
  }
  const whole = round(clock)
  if (whole > 0 && near(whole)) {
    return { label: `${whole} ${whole === 1 ? 'SECOND' : 'SECONDS'}`, seconds: whole }
  }
  const tenths = round(Math.round(clock * 1000) / 100) / 10
  return { label: `${tenths.toFixed(1)} SECONDS`, seconds: tenths }
}

/**
 * Whether a receipt may be drawn as two bars, and what they say.
 *
 * Undefined -- keep the scorecard -- for a towel, a tie, an incomplete
 * contract, a legacy Round 5 scorecard, a race with a clock missing, or clocks
 * that disagree with the declared winner: a bar drawn from any of those would
 * be a shape without a fact behind it. A capability gap (a Round 4 or Round 6
 * installation without its AWS lane, or a challenger that cannot enter) has no
 * second clock, so the home lane fills its track and the challenger's stays
 * empty and says why.
 */
function receiptHealthBars(
  session: DemoSession,
  kind: ReceiptKind,
  receipt: ReceiptPresentation,
): ReceiptHealthBars | undefined {
  if (session.towel) return undefined
  const winner = receipt.winner
  if (winner !== 'lakebase' && winner !== 'competitor') return undefined
  if (kind === 'round') {
    if (!classifyOutcome(session).contractComplete) return undefined
    if (isRoundFive(session) && !roundFiveUsesFanIn(session)) return undefined
  }
  const title = kind === 'round' && isRoundFive(session)
    ? 'BELL TO 10,000 HELD CLIENTS'
    : receipt.title.toUpperCase()

  const { lakebaseMs, competitorMs } = receiptLaneClocks(session, kind)

  // Capability gap (Round 4 or Round 6 without its AWS lane, or a challenger that
  // cannot enter): the win is structural, not a race. The home lane fills its
  // track only when it has a finite, positive clock of its own; the challenger's
  // track stays empty and says why. Detected from `competitorCapabilityGap`
  // (structured) and a validated home clock -- never from the display string.
  if (receipt.competitorCapabilityGap) {
    if (winner !== 'lakebase' || !(lakebaseMs !== null && lakebaseMs > 0)) return undefined
    return {
      title,
      fill: { lakebase: 1, competitor: 0 },
      verdict: receipt.verdict,
      aside: null,
      winner,
      capabilityGap: true,
    }
  }

  // A two-lane race needs two finite, positive clocks with the winner strictly
  // faster. Equal clocks with a named winner, a zero/negative/absent clock, or
  // an inverted pair are all shapes without a fact behind them -- fall back.
  if (lakebaseMs === null || competitorMs === null) return undefined
  const winnerMs = winner === 'lakebase' ? lakebaseMs : competitorMs
  const loserMs = winner === 'lakebase' ? competitorMs : lakebaseMs
  if (!(winnerMs > 0) || !(loserMs > 0) || !(winnerMs < loserMs)) return undefined

  const share = winnerMs / loserMs
  const marginMs = loserMs - winnerMs
  const winnerName = winner === 'lakebase' ? 'LAKEBASE' : session.competitor.short_name.toUpperCase()

  // The human verdict/aside are only honest when (a) rounding the winner up and
  // the loser down keeps the order and (b) the margin the aside would print
  // agrees with the authoritative classified/ledger margin. Otherwise the card
  // keeps its bars but prints the ledger's own headline with no margin aside.
  const sooner = humanDuration(winnerMs, 'up')
  const later = humanDuration(loserMs, 'down')
  const roundingKeepsOrder = sooner.seconds < later.seconds
  const authoritativeMarginMs = kind === 'round' ? classifyOutcome(session).marginMs : null
  const marginAgrees = authoritativeMarginMs === null
    || (Number.isFinite(authoritativeMarginMs) && Math.abs(authoritativeMarginMs - marginMs) <= 1)
  const human = roundingKeepsOrder && marginAgrees
  const marginLabel = kind === 'idle' ? compactDuration(marginMs) : preciseDuration(marginMs)
  return {
    title,
    fill: {
      lakebase: winner === 'lakebase' ? share : 1,
      competitor: winner === 'competitor' ? share : 1,
    },
    verdict: human ? `${sooner.label} VS ${later.label}` : receipt.verdict,
    aside: human ? `${winnerName} · ${marginLabel} SOONER` : null,
    winner,
    capabilityGap: false,
  }
}

// Exported for the all-surface contract matrix; it remains a pure renderer.
// eslint-disable-next-line react-refresh/only-export-components
export function receiptPresentation(
  session: DemoSession,
  kind: ReceiptKind,
): ReceiptPresentation {
  const receipt = receiptPresentationBase(session, kind)
  // Both share layouts are computed from the same verified receipt so the modal
  // selector can switch between them without recomputing the ledger. Health-bars
  // (1b) is the default the card renders; knockout (1a) stays available.
  return {
    ...receipt,
    knockout: receiptKnockout(session, kind, receipt),
    healthBars: receiptHealthBars(session, kind, receipt),
  }
}

function receiptPresentationBase(
  session: DemoSession,
  kind: ReceiptKind,
): ReceiptPresentation {
  if (kind === 'idle') {
    const cooldown = session.cooldown
    if (!cooldown || !isShareableIdleProof(session)) {
      throw new Error('A verified back-to-idle result is not ready to share.')
    }
    const competitorUnsupported = cooldown.lanes.competitor.state === 'not_supported'
    return {
      kind,
      title: 'BACK TO IDLE',
      focus: 'SCALE TO ZERO',
      winner: idleReceiptWinner(session),
      lakebaseValue: cooldownTime(cooldown.lanes.lakebase.elapsed_ms!),
      competitorValue: competitorUnsupported
        ? 'NO AUTO SCALE-TO-ZERO'
        : cooldownTime(cooldown.lanes.competitor.elapsed_ms!),
      lakebaseStatus: 'IDLE CONFIRMED · CLOCK STOPPED',
      competitorStatus: competitorUnsupported
        ? 'NO AUTOMATIC SCALE-TO-ZERO'
        : 'IDLE CONFIRMED · CLOCK STOPPED',
      competitorCapabilityGap: competitorUnsupported,
      verdictLabel: 'SCALE-TO-ZERO RESULT DECLARED',
      verdict: idleReceiptVerdict(session),
      fairness: idleFairnessCopy(session),
      measuredAt: idleMeasuredAt(session),
      verifiedStamp: 'VERIFIED ZERO',
      receiptLabel: 'IDLE RECEIPT',
    }
  }
  const classified = classifyOutcome(session)
  // Round 5 on the V4 bell runtime is the one protocol where a towel can promote
  // a ~0.01s pooled-path *setup* stop into `lanes.lakebase` as VERIFIED. Route
  // every V4 receipt (verified / towelled / failed) through the canonical
  // runtime view-model so the poster, PNG and caption read the same
  // bell_to_10000 truth the arena shows, and never the setup clock.
  if (isRoundFive(session) && roundFiveBellRuntime(session)) {
    return roundFiveBellReceiptPresentation(session, kind, classified)
  }
  if (session.towel) {
    return {
      kind,
      title: session.round.title,
      focus: priorityLabel(session.corners),
      winner: classified.formalWinner,
      ...stackLaneLabels(session),
      lakebaseValue: receiptLaneValue(classified, 'lakebase'),
      competitorValue: receiptLaneValue(classified, 'competitor'),
      lakebaseStatus: receiptLaneStatus(session, classified, 'lakebase'),
      competitorStatus: receiptLaneStatus(session, classified, 'competitor'),
      competitorCapabilityGap: classified.evidence.shape === 'capability_gap',
      verdictLabel: 'TOWEL RESULT · THIS ROUND',
      verdict: classified.headline,
      fairness: fairnessCopy(session),
      measuredAt: session.towel.requested_at,
      verifiedStamp: 'TOWELED LIVE',
      receiptLabel: 'BOUT RECEIPT',
    }
  }
  if (isRoundFive(session)) {
    const lakebase = session.round5_setup?.lanes?.lakebase
    const competitor = session.round5_setup?.lanes?.competitor
    const recurringFanIn = roundFiveUsesFanIn(session)
    return {
      kind,
      title: ROUND_FIVE_DISPLAY_TITLE,
      focus: recurringFanIn ? 'EXACT 10,000-CLIENT FAN-IN · 30S HOLD' : 'LEGACY SCORECARD · 10,000-CLIENT FAN-IN NOT RECORDED',
      winner: classified.formalWinner,
      lakebaseLabel: lakebase?.name ?? 'Lakebase',
      competitorLabel: competitor?.name ?? session.lanes.competitor.name,
      lakebaseValue: laneReceiptTime(session.lanes.lakebase.elapsed_ms),
      competitorValue: laneReceiptTime(session.lanes.competitor.elapsed_ms),
      lakebaseStatus: recurringFanIn ? '10,000 CLIENTS AUTHENTICATED + HELD · 30S HOLD VERIFIED' : 'LEGACY SCORECARD · CURRENT FAN-IN NOT RECORDED',
      competitorStatus: recurringFanIn ? '10,000 CLIENTS AUTHENTICATED + HELD · 30S HOLD VERIFIED' : 'LEGACY SCORECARD · CURRENT FAN-IN NOT RECORDED',
      competitorCapabilityGap: false,
      // The receipt says what both lanes did before it says which one won. A
      // reader who sees only the winner and a margin cannot tell whether the other
      // lane arrived at all, and under this protocol both lanes holding 10,000
      // clients is the precondition for there being a margin to report.
      verdictLabel: classified.contractComplete
        ? recurringFanIn
          ? 'BOTH PATHS CONNECTED AND HELD 10,000 CLIENTS FROM THE SAME START · ALL GATES PASSED'
          : 'LEGACY RESULT DECODED · CURRENT FAN-IN NOT RECORDED'
        : 'EXACT FAN-IN COMPARISON INCOMPLETE',
      verdict: classified.headline,
      fairness: roundFiveFairness(session),
      measuredAt: measuredAt(session),
      verifiedStamp: classified.contractComplete ? recurringFanIn ? 'FAN-IN VERIFIED' : 'LEGACY SCORECARD' : 'NOT DECLARED',
      receiptLabel: recurringFanIn ? '10K FAN-IN RECEIPT' : 'LEGACY ROUND 5 RECEIPT',
      integrityDetail: classified.contractComplete
        ? roundFiveIntegrityDetail(session)
        : undefined,
    }
  }
  const receipt: ReceiptPresentation = {
    kind,
    title: session.round.title,
    focus: priorityLabel(session.corners),
    winner: classified.formalWinner,
    lakebaseValue: receiptLaneValue(classified, 'lakebase'),
    competitorValue: competitorReceiptValue(session, classified),
    lakebaseStatus: receiptLaneStatus(session, classified, 'lakebase'),
    competitorStatus: receiptLaneStatus(session, classified, 'competitor'),
    competitorCapabilityGap: session.lanes.competitor.state === 'not_supported',
    verdictLabel: classified.contractComplete
      ? 'RESULT DECLARED · THIS ROUND'
      : 'NO RESULT DECLARED · THIS ROUND',
    verdict: classified.headline,
    fairness: fairnessCopy(session),
    measuredAt: measuredAt(session),
    verifiedStamp: classified.contractComplete ? 'VERIFIED LIVE' : 'NOT DECLARED',
    receiptLabel: 'BOUT RECEIPT',
  }
  if (isRoundFour(session)) {
    // A timed race like Rounds 1-3. What the two lanes do differently is the
    // integration that carried the row, so each lane is named by its stack, and
    // the row both lanes had to read travels with the receipt.
    const evidence = modelScoreEvidence(session.lanes.lakebase)
    return {
      ...receipt,
      ...stackLaneLabels(session),
      integrityDetail: `INTEGRITY · CUSTOMER ${evidence.primaryKey} · RISK ${scoreText(evidence.score)} · MODEL ${evidence.modelVersion} · DELTA ${evidence.deltaVersion} · NONCE ${evidence.proofNonce}`,
    }
  }
  if (isRoundSix(session)) {
    // A timed race like Rounds 1-4. What the two lanes do differently is what carried
    // the checkout into Delta, so each lane is named by its stack, and the order both
    // lanes had to deliver travels with the receipt, with its separate checkout.
    const evidence = liveOrderEvidence(session.lanes.lakebase)
    const checkout = confirmedRoundSixCheckout(session)
    return {
      ...receipt,
      ...stackLaneLabels(session),
      integrityDetail: `INTEGRITY · ORDER ${evidence.orderId} · ${evidence.totalDisplay} · NONCE ${evidence.proofNonce}`
        + (checkout ? ` · SEPARATE CHECKOUT ${checkout} COMMITTED` : ' · SEPARATE CHECKOUT NOT CONFIRMED'),
    }
  }
  return receipt
}

/**
 * The stack each lane raced with, for the receipts of Rounds 4 and 6, towelled or not:
 * what the two lanes do differently is the integration, so a lane's brand alone would
 * misname it ("Aurora Serverless v2" for a Glue job writing into it). An installation
 * without the AWS lane names only its brand there, because no stack ran.
 */
function stackLaneLabels(session: DemoSession): Pick<ReceiptPresentation, 'lakebaseLabel' | 'competitorLabel'> {
  const label = isRoundFour(session) ? roundFourLaneLabel : isRoundSix(session) ? roundSixLaneLabel : null
  if (!label) return {}
  return {
    lakebaseLabel: label(session, 'lakebase'),
    competitorLabel: session.lanes.competitor.state === 'not_supported'
      ? session.competitor.short_name
      : label(session, 'competitor'),
  }
}

function canvasLines(
  context: CanvasRenderingContext2D,
  text: string,
  maxWidth: number,
): string[] {
  const words = text.split(/\s+/)
  const lines: string[] = []
  let current = ''
  for (const word of words) {
    const candidate = current ? `${current} ${word}` : word
    if (current && context.measureText(candidate).width > maxWidth) {
      lines.push(current)
      current = word
    } else {
      current = candidate
    }
  }
  if (current) lines.push(current)
  return lines
}

function cardFont(size: number): string {
  return `400 ${size}px "Press Start 2P", monospace`
}

interface CanvasTextFit {
  size: number
  lines: string[]
  /** False when even `minSize` needed more lines, or more width, than the box allows. */
  fits: boolean
}

/**
 * The largest size, from `startSize` down to `minSize`, at which `text` wraps into at
 * most `maxLines` lines that are each no wider than `maxWidth`. Leaves `context.font`
 * at the size it returns.
 *
 * Width is checked as well as the line count. A single word is always one line, so a
 * clock like "1000.00s" used to "fit" a 280 px slot at its 40 px start size and run
 * 40 px past it. When nothing fits at `minSize`, every word is kept, in at most
 * `maxLines` lines, and `fits` is false: the caller can move the text somewhere with
 * room, and `drawFittedCanvasText` condenses what is still too wide into its box.
 */
function fitCanvasText(
  context: CanvasRenderingContext2D,
  text: string,
  options: { maxWidth: number; maxLines: number; startSize: number; minSize: number },
): CanvasTextFit {
  for (let size = options.startSize; size >= options.minSize; size -= 1) {
    context.font = cardFont(size)
    const lines = canvasLines(context, text, options.maxWidth)
    if (
      lines.length <= options.maxLines
      && lines.every((line) => context.measureText(line).width <= options.maxWidth)
    ) return { size, lines, fits: true }
  }
  context.font = cardFont(options.minSize)
  const lines = canvasLines(context, text, options.maxWidth)
  return {
    size: options.minSize,
    lines: lines.length <= options.maxLines
      ? lines
      : [...lines.slice(0, options.maxLines - 1), lines.slice(options.maxLines - 1).join(' ')],
    fits: false,
  }
}

function drawFittedCanvasText(
  context: CanvasRenderingContext2D,
  text: string,
  options: {
    x: number
    y: number
    maxWidth: number
    maxLines: number
    startSize: number
    minSize: number
    color: string
    align?: CanvasTextAlign
    lineHeight?: number
  },
): number {
  const fit = fitCanvasText(context, text, options)
  const lineHeight = options.lineHeight ?? fit.size * 1.28
  context.fillStyle = options.color
  context.textAlign = options.align ?? 'left'
  // `maxWidth` is the backstop: a line that still does not fit is condensed into its
  // box instead of drawn over its neighbor. It changes nothing for a line that fits.
  fit.lines.forEach((line, index) => context.fillText(line, options.x, options.y + index * lineHeight, options.maxWidth))
  context.textAlign = 'left'
  return options.y + fit.lines.length * lineHeight
}

/**
 * A lane's name as the PNG cards print it: the stack it raced with, in the poster's own
 * words (Rounds 4, 5 and 6), or the plain brand. A card read without its caption still
 * says that the AWS clock includes building an RDS Proxy, or starting Glue cold.
 * Press Start 2P has no "→" glyph, and a canvas draws a missing glyph in another font
 * mid-word, so the card spells the arrow out.
 */
function receiptCardLaneName(session: DemoSession, receipt: ReceiptPresentation, laneId: LaneId): string {
  const label = laneId === 'lakebase'
    ? receipt.lakebaseLabel ?? 'Lakebase'
    : receipt.competitorLabel ?? session.competitor.short_name
  return label.replace(/\s*→\s*/g, ' to ').toUpperCase()
}

/**
 * What a receipt's audit line says about the start, before its timestamp: in capitals
 * on the PNG cards, in sentence case on the text poster that mirrors them.
 *
 * Rounds 4 and 6 have no gap between the lanes' starts to report: one bell starts both
 * integrations and both clocks are read from it on the controller's clock
 * (`server/round4_race.py`, `server/round6_race.py`), so "START GAP N/A" was true and
 * read like a missing fairness check. The figure keeps its lower-case unit either way.
 */
function receiptAuditStart(session: DemoSession, kind: ReceiptKind, form: 'card' | 'poster' = 'card'): string {
  const card = form === 'card'
  if (kind === 'idle') return `${card ? 'RESET' : 'Reset'} ${session.cooldown!.started_at}`
  if ((isRoundFour(session) || isRoundSix(session)) && session.lanes.competitor.state !== 'not_supported') {
    return card ? 'BOTH CLOCKS FROM ONE BELL' : 'Both clocks from one bell'
  }
  return `${card ? 'START GAP' : 'Start gap'} ${receiptStartSkewDisplay(session)}`
}

function drawPixelFighter(
  context: CanvasRenderingContext2D,
  x: number,
  y: number,
  color: string,
  label: string,
  scale = 1,
) {
  const u = (value: number) => value * scale
  context.fillStyle = '#fff4c2'
  context.fillRect(x + u(17), y, u(46), u(9))
  context.fillStyle = color
  context.fillRect(x + u(10), y + u(12), u(60), u(18))
  context.fillStyle = '#dca36f'
  context.fillRect(x + u(18), y + u(30), u(44), u(32))
  context.fillStyle = '#070b22'
  context.fillRect(x + u(25), y + u(40), u(7), u(7))
  context.fillRect(x + u(48), y + u(40), u(7), u(7))
  context.fillStyle = color
  context.fillRect(x + u(12), y + u(64), u(56), u(44))
  context.fillRect(x, y + u(70), u(17), u(24))
  context.fillRect(x + u(63), y + u(70), u(17), u(24))
  context.fillStyle = '#fff4c2'
  context.font = `400 ${u(10)}px "Press Start 2P", monospace`
  context.textAlign = 'center'
  context.fillText(label, x + u(40), y + u(79))
  context.textAlign = 'left'
}

// Exported for the card layout test; it remains a pure renderer.
// eslint-disable-next-line react-refresh/only-export-components
export async function renderReceiptCard(
  session: DemoSession,
  roundNumber: number,
  kind: ReceiptKind,
  style: ReceiptCardStyle = DEFAULT_RECEIPT_CARD_STYLE,
  theme: ReceiptCardTheme = 'classic',
): Promise<Blob> {
  const receipt = receiptPresentation(session, kind)
  if (document.fonts) await document.fonts.ready
  const canvas = document.createElement('canvas')
  canvas.width = 1200
  canvas.height = 627
  const context = canvas.getContext('2d')
  if (!context) throw new Error('This browser cannot create the result card.')
  context.imageSmoothingEnabled = false

  // The Halloween skin re-draws the two layouts it covers from the same receipt. Anything
  // else (the scorecard fallback) is always drawn classic.
  if (theme === 'halloween' && style === 'health-bars' && receipt.healthBars) {
    drawHalloweenFrame(context, canvas.height)
    drawHalloweenHealthBarReceipt(context, canvas.height, session, roundNumber, kind, receipt, receipt.healthBars)
    return encodeReceiptCard(canvas)
  }
  if (theme === 'halloween' && style === 'knockout' && receipt.knockout) {
    drawHalloweenFrame(context, canvas.height)
    drawHalloweenKnockoutReceipt(context, canvas.height, session, roundNumber, kind, receipt, receipt.knockout)
    return encodeReceiptCard(canvas)
  }

  context.fillStyle = '#070b22'
  context.fillRect(0, 0, canvas.width, canvas.height)
  context.fillStyle = '#10183e'
  for (let x = 0; x < canvas.width; x += 32) {
    if ((x / 32) % 2 === 0) context.fillRect(x, 0, 16, canvas.height)
  }
  context.strokeStyle = '#f8d83b'
  context.lineWidth = 12
  context.strokeRect(12, 12, 1176, 603)
  context.strokeStyle = '#e8482e'
  context.lineWidth = 5
  context.strokeRect(29, 29, 1142, 569)

  context.textBaseline = 'top'
  context.fillStyle = '#e8482e'
  context.font = '400 30px "Press Start 2P", monospace'
  context.fillText('LAKEBASE', 58, 38)
  context.fillStyle = '#fff4c2'
  context.fillText('LAKEBASE', 54, 34)
  context.fillStyle = '#f8d83b'
  context.font = '400 16px "Press Start 2P", monospace'
  context.fillText('THE ANTI-DEMO', 55, 78)

  // The operator's chosen layout, when this receipt supports it. Health-bars
  // (1b) is the default; knockout (1a) is the alternate. Towel/tie/incomplete
  // receipts have neither presentation and always fall through to the scorecard.
  if (style === 'health-bars' && receipt.healthBars) {
    drawHealthBarReceipt(context, session, roundNumber, kind, receipt, receipt.healthBars)
    return encodeReceiptCard(canvas)
  }
  if (style === 'knockout' && receipt.knockout) {
    drawKnockoutReceipt(context, session, roundNumber, kind, receipt, receipt.knockout)
    return encodeReceiptCard(canvas)
  }

  context.fillStyle = '#0a2c22'
  context.fillRect(862, 36, 274, 73)
  context.strokeStyle = '#6bf39a'
  context.lineWidth = 5
  context.strokeRect(862, 36, 274, 73)
  context.fillStyle = '#6bf39a'
  context.font = '400 15px "Press Start 2P", monospace'
  context.textAlign = 'center'
  context.fillText(receipt.verifiedStamp, 999, 51)
  context.fillStyle = '#fff4c2'
  context.font = '400 10px "Press Start 2P", monospace'
  context.fillText(`${receipt.receiptLabel} ${receiptId(session)}`, 999, 82)
  context.textAlign = 'left'

  context.fillStyle = '#e8482e'
  context.fillRect(38, 128, 146, 38)
  context.fillStyle = '#fff4c2'
  context.font = '400 13px "Press Start 2P", monospace'
  context.fillText(`ROUND ${String(roundNumber).padStart(2, '0')}`, 53, 140)
  // The focus line takes the width it needs from the right of the row, and the title
  // has what is left. Round 5's focus ("EXACT 10,000-CLIENT FAN-IN · 30S HOLD") is
  // 460px, and its 620px title used to run 145px into it.
  const focusLine = `FOCUS · ${receipt.focus}`
  drawFittedCanvasText(context, focusLine, {
    x: 1140, y: 142, maxWidth: 520, maxLines: 1, startSize: 10, minSize: 7, color: '#f8d83b', align: 'right',
  })
  const focusWidth = Math.min(520, context.measureText(focusLine).width)
  drawFittedCanvasText(context, receipt.title.toUpperCase(), {
    x: 205, y: 137, maxWidth: Math.min(620, 1140 - focusWidth - 24 - 205), maxLines: 1, startSize: 21, minSize: 13, color: '#fff4c2',
  })

  const winner = receipt.winner
  const laneY = 177
  const laneWidth = 548
  const laneHeight = 200
  const drawLane = (
    x: number,
    color: string,
    label: string,
    value: string,
    status: string,
    fighter: string,
    isWinner: boolean,
    capabilityGap = false,
  ) => {
    context.fillStyle = color === '#e8482e' ? '#27132c' : '#111e48'
    context.fillRect(x, laneY, laneWidth, laneHeight)
    context.fillStyle = color
    context.fillRect(x, laneY, laneWidth, 10)
    context.globalAlpha = 0.15
    context.fillStyle = '#fff4c2'
    context.fillRect(x, laneY + 61, laneWidth, 5)
    context.fillStyle = '#f8d83b'
    context.fillRect(x, laneY + 91, laneWidth, 5)
    context.fillStyle = '#4a83e8'
    context.fillRect(x, laneY + 121, laneWidth, 5)
    context.globalAlpha = 1
    drawPixelFighter(context, x + 25, laneY + 47, color, fighter)
    // A winner's chip sits at the right of the label's row (x + 422 on), so a winner's
    // label stops 10px short of it rather than running under it: the chip used to hide
    // the end of "AURORA SERVERLESS V2", and a lane's stack name is longer still.
    drawFittedCanvasText(context, label.toUpperCase(), {
      x: x + 125, y: laneY + 28, maxWidth: isWinner ? laneWidth - 126 - 125 - 10 : 380, maxLines: 2, startSize: 17, minSize: 11, color,
    })
    drawFittedCanvasText(context, value, {
      x: x + 125,
      y: laneY + 88,
      maxWidth: 382,
      maxLines: capabilityGap ? 2 : 1,
      startSize: capabilityGap ? 20 : 43,
      minSize: 14,
      color: '#fff4c2',
    })
    drawFittedCanvasText(context, status.toUpperCase(), {
      x: x + 125, y: laneY + 155, maxWidth: 390, maxLines: 2, startSize: 9, minSize: 7, color: '#aeb9df',
    })
    if (isWinner) {
      context.fillStyle = '#f8d83b'
      context.fillRect(x + laneWidth - 126, laneY + 17, 102, 26)
      context.fillStyle = '#070b22'
      context.font = '400 9px "Press Start 2P", monospace'
      context.textAlign = 'center'
      // A tie chips both lanes, so the chip must not say WINNER on both: every round
      // says TIED, as Round 5 always did.
      context.fillText(
        winner === 'tie' ? 'TIED' : isRoundFive(session) ? 'EARLIER' : 'WINNER',
        x + laneWidth - 75,
        laneY + 25,
      )
      context.textAlign = 'left'
    }
  }
  drawLane(
    38, '#e8482e', receiptCardLaneName(session, receipt, 'lakebase'), receipt.lakebaseValue,
    receipt.lakebaseStatus, 'LB', winner === 'lakebase' || winner === 'tie',
  )
  drawLane(
    614, '#4a83e8', receiptCardLaneName(session, receipt, 'competitor'), receipt.competitorValue,
    receipt.competitorStatus,
    fighterLabel(session.competitor.id),
    winner === 'competitor' || winner === 'tie',
    receipt.competitorCapabilityGap,
  )

  context.save()
  context.translate(600, 276)
  context.rotate(Math.PI / 4)
  context.fillStyle = '#e8482e'
  context.fillRect(-37, -37, 74, 74)
  context.strokeStyle = '#f8d83b'
  context.lineWidth = 7
  context.strokeRect(-37, -37, 74, 74)
  context.restore()
  context.fillStyle = '#fff4c2'
  context.font = '400 16px "Press Start 2P", monospace'
  context.textAlign = 'center'
  context.textBaseline = 'middle'
  context.fillText('VS', 600, 276)
  context.textBaseline = 'top'
  context.textAlign = 'left'

  context.fillStyle = '#e8482e'
  context.fillRect(47, 395, 1115, 86)
  context.fillStyle = '#f8d83b'
  context.fillRect(38, 386, 1115, 86)
  context.fillStyle = '#070b22'
  context.font = '400 9px "Press Start 2P", monospace'
  context.fillText(receipt.verdictLabel, 59, 400)
  drawFittedCanvasText(context, receipt.verdict, receipt.integrityDetail
    ? { x: 59, y: 420, maxWidth: 1060, maxLines: 1, startSize: 26, minSize: 17, color: '#070b22' }
    : { x: 59, y: 426, maxWidth: 1060, maxLines: 2, startSize: 24, minSize: 14, color: '#070b22' })
  if (receipt.integrityDetail) {
    drawFittedCanvasText(context, receipt.integrityDetail, {
      x: 59, y: 454, maxWidth: 1060, maxLines: 2, startSize: 7, minSize: 6, color: '#070b22', lineHeight: 9,
    })
  }

  context.fillStyle = '#f1ebd7'
  context.fillRect(38, 491, 1115, 106)
  context.fillStyle = '#070b22'
  for (let x = 52; x < 1136; x += 24) context.fillRect(x, 491, 12, 5)
  context.font = '400 8px "Press Start 2P", monospace'
  context.fillText('FAIR-START CONTRACT', 58, 509)
  drawFittedCanvasText(context, receipt.fairness.toUpperCase(), {
    x: 58, y: 528, maxWidth: 735, maxLines: 2, startSize: 10, minSize: 8, color: '#070b22',
  })
  context.font = '400 7px "Press Start 2P", monospace'
  context.fillText(`${receiptAuditStart(session, kind)} · ${receipt.measuredAt} · RECEIPT ${receiptId(session)}`, 58, 574)

  context.strokeStyle = '#e8482e'
  context.lineWidth = 5
  context.strokeRect(818, 509, 311, 70)
  context.fillStyle = '#e8482e'
  context.font = '400 12px "Press Start 2P", monospace'
  context.textAlign = 'center'
  context.fillText('ONE LIVE RUN', 973, 526)
  context.fillStyle = '#070b22'
  context.font = '400 9px "Press Start 2P", monospace'
  context.fillText('NOT A BENCHMARK', 973, 551)
  context.textAlign = 'left'

  return encodeReceiptCard(canvas)
}

function encodeReceiptCard(canvas: HTMLCanvasElement): Promise<Blob> {
  return new Promise<Blob>((resolve, reject) => {
    canvas.toBlob((value) => value ? resolve(value) : reject(new Error('The result card could not be encoded.')), 'image/png')
  })
}

/**
 * The knockout card: one figure a phone-sized feed can read, its condition set
 * directly beneath it, and both lanes' exact clocks beside it.
 *
 * Why a second layout exists. The scorecard card carries every gate at 7-10px;
 * LinkedIn shows the image at 552px (desktop) or ~360px (phone), where that
 * type is texture, not words, and nothing on the card is large enough to land.
 * The caption already carries the integrity ledger verbatim, so the image stops
 * duplicating it and leads with the one thing the caption cannot: a figure
 * that reads at 30% scale.
 *
 * The house rules hold. The qualifier under the hero is the ledger's own
 * headline, set as large as two lines allow, so the number cannot be lifted
 * off the card without the winner, the gate and the exact margin; both lanes'
 * exact clocks are printed with the scorecard's chip over the winner; a
 * capability gap prints the challenger's "not built or timed" where its clock
 * would go; "ONE LIVE RUN · NOT A BENCHMARK" keeps its box. Only a complete,
 * untowelled receipt with a named winner gets here -- see `receiptKnockout`.
 */
function drawKnockoutReceipt(
  context: CanvasRenderingContext2D,
  session: DemoSession,
  roundNumber: number,
  kind: ReceiptKind,
  receipt: ReceiptPresentation,
  knockout: ReceiptKnockout,
) {
  const font = (size: number) => `400 ${size}px "Press Start 2P", monospace`

  // Round chip top right, where the scorecard keeps its verified stamp; the
  // stamp's words move to the receipt block, bottom right.
  context.fillStyle = '#e8482e'
  context.fillRect(1007, 40, 146, 38)
  context.fillStyle = '#fff4c2'
  context.font = font(13)
  context.textAlign = 'center'
  context.fillText(kind === 'idle' ? 'IDLE' : `ROUND ${String(roundNumber).padStart(2, '0')}`, 1080, 52)
  drawFittedCanvasText(context, knockout.setup, {
    x: 1153, y: 92, maxWidth: 560, maxLines: 1, startSize: 11, minSize: 8, color: '#f8d83b', align: 'right',
  })

  // The scorecard's two fighters at twice the size: an integer scale, so the
  // pixel grid stays a grid.
  drawPixelFighter(context, 70, 150, '#e8482e', 'LB', 2)
  drawPixelFighter(
    context, 970, 150, '#4a83e8',
    fighterLabel(session.competitor.id), 2,
  )

  // The hero: 180px for a short ratio, stepped down for a longer label, never
  // under 100px -- smaller than that it is no longer the one thing a
  // phone-sized feed can read, which is this card's whole reason to exist.
  // At the floor, a hero of eight or more characters (a margin of 1000s or more)
  // is condensed into the 700px column rather than drawn over the fighters.
  let heroSize = 180
  context.font = font(heroSize)
  while (heroSize > 100 && context.measureText(knockout.hero).width > 700) {
    heroSize -= 10
    context.font = font(heroSize)
  }
  const heroY = 150 + (180 - heroSize) / 2
  const drop = Math.round(heroSize / 24)
  context.textAlign = 'center'
  context.fillStyle = knockout.winnerColor
  context.fillText(knockout.hero, 600 + drop, heroY + drop, 700)
  context.fillStyle = '#f8d83b'
  context.fillText(knockout.hero, 600, heroY, 700)
  context.textAlign = 'left'

  // The condition on the figure, in the ledger's own words.
  drawFittedCanvasText(context, knockout.qualifier, {
    x: 600, y: 346, maxWidth: 700, maxLines: 2, startSize: 30, minSize: 16,
    color: '#fff4c2', align: 'center', lineHeight: 38,
  })

  // Both lanes, the winner chipped exactly as the scorecard chips it.
  const chipX = knockout.winner === 'lakebase' ? 70 : 1028
  context.fillStyle = '#f8d83b'
  context.fillRect(chipX, 428, 102, 20)
  context.fillStyle = '#070b22'
  context.font = font(9)
  context.textAlign = 'center'
  context.fillText(knockout.chip, chipX + 51, 434)
  context.textAlign = 'left'
  // Each lane is named by its stack. The name row is free between the two clocks'
  // columns, so each name may run 520px toward the middle: "AWS DMS + GLUE FROM AURORA
  // SERVERLESS V2 (COLD START)" fits at 10px, with 20px left between the two names.
  drawFittedCanvasText(context, receiptCardLaneName(session, receipt, 'lakebase'), {
    x: 70, y: 452, maxWidth: 520, maxLines: 1, startSize: 13, minSize: 9, color: '#e8482e',
  })
  drawFittedCanvasText(context, receipt.lakebaseValue, {
    x: 70, y: 470, maxWidth: 420, maxLines: 1, startSize: 40, minSize: 20, color: '#fff4c2',
  })
  drawFittedCanvasText(context, receiptCardLaneName(session, receipt, 'competitor'), {
    x: 1130, y: 452, maxWidth: 520, maxLines: 1, startSize: 13, minSize: 9, color: '#4a83e8', align: 'right',
  })
  if (knockout.capabilityGap) {
    // No clock to print: the lane fact, in full, where the clock would go.
    drawFittedCanvasText(context, receipt.competitorValue.toUpperCase(), {
      x: 1130, y: 470, maxWidth: 420, maxLines: 2, startSize: 16, minSize: 10, color: '#fff4c2', align: 'right', lineHeight: 19,
    })
    drawFittedCanvasText(context, receipt.competitorStatus.toUpperCase(), {
      x: 1130, y: 508, maxWidth: 420, maxLines: 1, startSize: 7, minSize: 6, color: '#aeb9df', align: 'right',
    })
  } else {
    drawFittedCanvasText(context, receipt.competitorValue, {
      x: 1130, y: 470, maxWidth: 420, maxLines: 1, startSize: 40, minSize: 20, color: '#fff4c2', align: 'right',
    })
  }
  // What was declared, before which lane took it -- the scorecard's own label.
  drawFittedCanvasText(context, receipt.verdictLabel, {
    x: 600, y: 518, maxWidth: 1060, maxLines: 1, startSize: 9, minSize: 7, color: '#aeb9df', align: 'center',
  })

  // The stub. Everything else the scorecard printed at 7-10px is in the caption
  // verbatim; what stays is the disclaimer, the invitation, and the receipt identity.
  context.fillStyle = '#f1ebd7'
  context.fillRect(38, 530, 1115, 66)
  context.fillStyle = '#070b22'
  for (let x = 52; x < 1136; x += 24) context.fillRect(x, 530, 12, 5)
  context.strokeStyle = '#e8482e'
  context.lineWidth = 5
  context.strokeRect(60.5, 540.5, 257, 46)
  context.textAlign = 'center'
  context.fillStyle = '#e8482e'
  context.font = font(12)
  context.fillText('ONE LIVE RUN', 189, 549)
  context.fillStyle = '#070b22'
  context.font = font(9)
  context.fillText('NOT A BENCHMARK', 189, 568)
  context.textAlign = 'left'
  context.font = font(16)
  context.fillStyle = '#070b22'
  context.fillText("DON'T TRUST THIS POST.", 352, 545)
  context.fillStyle = '#e8482e'
  context.fillText('RING THE BELL YOURSELF.', 352, 569)
  context.textAlign = 'right'
  context.fillStyle = '#070b22'
  context.font = font(9)
  context.fillText(`${receipt.verifiedStamp} · RECEIPT ${receiptId(session)}`, 1133, 543)
  context.font = font(7)
  context.fillText(`${receiptAuditStart(session, kind)} · ${receipt.measuredAt}`, 1133, 561)
  context.textAlign = 'left'
}

/**
 * The health-bar card (Fable 5.1 / "1b", the default): both lanes' clocks drawn
 * to scale, the verdict in human units, and the exact margin beside it.
 *
 * Why this layout. The scorecard card carries every gate at 7-10px; LinkedIn
 * shows the image at 552px (desktop) or ~360px (phone), where that type is
 * texture, not words. A bar is understood before a word is read: the slower
 * lane always fills the track and the faster lane fills its share of it, so
 * the gap is a shape rather than a subtraction the reader has to do. The
 * caption already carries the integrity ledger verbatim, so the image stops
 * duplicating it.
 *
 * The house rules hold. Both exact clocks are printed on the bars; the human
 * verdict rounds the winner up and the loser down and is used only when that
 * still preserves the order (otherwise the ledger's own headline is printed);
 * an untimed challenger gets an empty track that says why, never an invented
 * length; "ONE LIVE RUN · NOT A BENCHMARK" and the verified stamp keep their
 * places. Only a complete, untowelled receipt with a named winner gets here
 * -- see `receiptHealthBars`.
 */
function drawHealthBarReceipt(
  context: CanvasRenderingContext2D,
  session: DemoSession,
  roundNumber: number,
  kind: ReceiptKind,
  receipt: ReceiptPresentation,
  bars: ReceiptHealthBars,
) {
  const font = (size: number) => `400 ${size}px "Press Start 2P", monospace`
  const trackX = 160
  const trackWidth = 980
  const fillX = trackX + 3
  const fillWidth = trackWidth - 6

  // Round chip top right, where the scorecard keeps its verified stamp; the
  // stamp moves to the receipt block, bottom right.
  context.fillStyle = '#e8482e'
  context.fillRect(1007, 40, 146, 38)
  context.fillStyle = '#fff4c2'
  context.font = font(13)
  context.textAlign = 'center'
  context.fillText(kind === 'idle' ? 'IDLE' : `ROUND ${String(roundNumber).padStart(2, '0')}`, 1080, 52)
  context.textAlign = 'left'

  // What the bars measure, and the round's focus line under it.
  drawFittedCanvasText(context, bars.title, {
    x: 54, y: 128, maxWidth: 1090, maxLines: 1, startSize: 26, minSize: 16, color: '#fff4c2',
  })
  drawFittedCanvasText(context, receipt.focus.toUpperCase(), {
    x: 54, y: 164, maxWidth: 1090, maxLines: 1, startSize: 11, minSize: 8, color: '#f8d83b',
  })

  const drawLane = (lane: LaneId, trackY: number) => {
    const home = lane === 'lakebase'
    const color = home ? '#e8482e' : '#4a83e8'
    const value = home ? receipt.lakebaseValue : receipt.competitorValue
    const status = (home ? receipt.lakebaseStatus : receipt.competitorStatus).toUpperCase()
    drawPixelFighter(
      context, 58, trackY - 20, color,
      home ? 'LB' : fighterLabel(session.competitor.id),
    )
    drawFittedCanvasText(context, receiptCardLaneName(session, receipt, lane), {
      x: trackX, y: trackY - 20, maxWidth: trackWidth, maxLines: 1, startSize: 13, minSize: 9, color,
    })
    context.fillStyle = '#111e48'
    context.fillRect(trackX, trackY, trackWidth, 60)
    context.strokeStyle = '#46527c'
    context.lineWidth = 3
    context.strokeRect(trackX + 1.5, trackY + 1.5, trackWidth - 3, 57)

    // The status rides beside its clock, or inside its bar, only while it fits there
    // on one line. A bar of middling length leaves neither place room (a 65-character
    // Round 6 status needs 455px even at 7px), and the status used to wrap into two or
    // three rows of 7px type over the bar. Under the track a whole row is free.
    const drawStatus = (x: number, maxWidth: number, statusColor: string) => {
      if (maxWidth > 0 && fitCanvasText(context, status, { maxWidth, maxLines: 1, startSize: 9, minSize: 7 }).fits) {
        drawFittedCanvasText(context, status, {
          x, y: trackY + 26, maxWidth, maxLines: 1, startSize: 9, minSize: 7, color: statusColor,
        })
        return
      }
      drawFittedCanvasText(context, status, {
        x: trackX, y: trackY + 65, maxWidth: trackWidth, maxLines: 1, startSize: 9, minSize: 7, color: '#aeb9df',
      })
    }

    const share = bars.fill[lane]
    if (share <= 0) {
      // No clock: the track stays empty and carries the lane fact in full.
      drawFittedCanvasText(context, value.toUpperCase(), {
        x: fillX + 18, y: trackY + 11, maxWidth: fillWidth - 36, maxLines: 1, startSize: 16, minSize: 10, color: '#fff4c2',
      })
      drawFittedCanvasText(context, status, {
        x: fillX + 18, y: trackY + 37, maxWidth: fillWidth - 36, maxLines: 1, startSize: 8, minSize: 6, color: '#aeb9df',
      })
      return
    }
    // Never thinner than a visible stub, never past the track.
    const width = Math.max(12, Math.round(fillWidth * Math.min(1, share)))
    context.fillStyle = color
    context.fillRect(fillX, trackY + 3, width, 54)
    context.font = font(36)
    const valueWidth = context.measureText(value).width
    context.fillStyle = '#fff4c2'
    if (fillX + width + 18 + valueWidth + 24 + 200 <= fillX + fillWidth) {
      // A short bar: the clock and its status follow the fill along the track.
      const valueX = fillX + width + 18
      context.fillText(value, valueX, trackY + 12)
      drawStatus(valueX + valueWidth + 24, fillX + fillWidth - 18 - (valueX + valueWidth + 24), '#aeb9df')
    } else {
      // A long bar: the clock sits at its end, the status inside it.
      context.textAlign = 'right'
      context.fillText(value, fillX + width - 18, trackY + 12)
      context.textAlign = 'left'
      drawStatus(fillX + 18, width - valueWidth - 60, '#070b22')
    }
  }
  drawLane('lakebase', 216)
  drawLane('competitor', 332)

  // The verdict banner: the precondition and the winner's exact margin on one
  // line, then the verdict as large as one line allows.
  context.fillStyle = '#e8482e'
  context.fillRect(47, 437, 1115, 78)
  context.fillStyle = '#f8d83b'
  context.fillRect(38, 428, 1115, 78)
  let asideWidth = 0
  if (bars.aside) {
    drawFittedCanvasText(context, bars.aside, {
      x: 1130, y: 441, maxWidth: 420, maxLines: 1, startSize: 11, minSize: 8, color: '#070b22', align: 'right',
    })
    asideWidth = context.measureText(bars.aside).width + 24
  }
  drawFittedCanvasText(context, receipt.verdictLabel, {
    x: 59, y: 441, maxWidth: 1071 - asideWidth, maxLines: 1, startSize: 9, minSize: 7, color: '#070b22',
  })
  drawFittedCanvasText(context, bars.verdict, {
    x: 59, y: 461, maxWidth: 1071, maxLines: 1, startSize: 32, minSize: 16, color: '#070b22',
  })

  // The stub: the disclaimer, the invitation, the audit line, and the stamp.
  context.fillStyle = '#f1ebd7'
  context.fillRect(38, 520, 1115, 78)
  context.fillStyle = '#070b22'
  for (let x = 52; x < 1136; x += 24) context.fillRect(x, 520, 12, 5)
  context.font = font(13)
  context.fillStyle = '#e8482e'
  context.fillText('ONE LIVE RUN · NOT A BENCHMARK', 58, 536)
  context.font = font(11)
  context.fillStyle = '#070b22'
  context.fillText("DON'T TRUST THIS POST. RING THE BELL YOURSELF.", 58, 558)
  drawFittedCanvasText(context, `${receiptAuditStart(session, kind)} · ${receipt.measuredAt}`, {
    x: 58, y: 580, maxWidth: 790, maxLines: 1, startSize: 7, minSize: 6, color: '#070b22',
  })
  context.fillStyle = '#0a2c22'
  context.fillRect(878, 530, 255, 58)
  context.strokeStyle = '#6bf39a'
  context.lineWidth = 4
  context.strokeRect(880, 532, 251, 54)
  drawFittedCanvasText(context, receipt.verifiedStamp, {
    x: 1005, y: 543, maxWidth: 235, maxLines: 1, startSize: 12, minSize: 8, color: '#6bf39a', align: 'center',
  })
  drawFittedCanvasText(context, `${receipt.receiptLabel} ${receiptId(session)}`, {
    x: 1005, y: 566, maxWidth: 235, maxLines: 1, startSize: 8, minSize: 6, color: '#fff4c2', align: 'center',
  })
}

/*
 * THE HALLOWEEN SKIN (v1.2.1). It follows Ryan's "Twelve Nights of Fright" design for the two
 * layouts above, without its series branding (no night count, no "twelve business nights")
 * and without its "Why pay more" line, because nothing a bout measures is a price.
 *
 * Every fact comes from the same receipt the classic layouts draw, under the same house rules:
 * - the hero carries the ledger's own qualifier;
 * - both exact clocks are printed, with the winner chipped in the scorecard's own word;
 * - an untimed challenger prints why, never an invented figure;
 * - "ONE LIVE RUN · NOT A BENCHMARK" and the receipt's identity keep their places.
 *
 * Treat and Trick follow the winner, not the brand: a round the opponent wins chips the
 * opponent TREAT.
 *
 * Coordinates are the design's, inside its frame: the night panel's content box starts at
 * (18, 18) and is 1164 px wide.
 */
const HALLOWEEN_X = 18
const HALLOWEEN_Y = 18
const HALLOWEEN_WIDTH = 1164

function halloweenFont(size: number): string {
  return `400 ${size}px "Press Start 2P", monospace`
}

/** The orange frame, the striped night panel and the logo every Halloween card shares. */
function drawHalloweenFrame(context: CanvasRenderingContext2D, height: number) {
  const width = 1200
  context.fillStyle = HALLOWEEN.frame
  context.fillRect(0, 0, width, height)
  context.fillStyle = HALLOWEEN.border
  context.fillRect(14, 14, width - 28, height - 28)
  context.fillStyle = HALLOWEEN.night
  context.fillRect(HALLOWEEN_X, HALLOWEEN_Y, HALLOWEEN_WIDTH, height - 36)
  context.fillStyle = HALLOWEEN.stripe
  for (let x = HALLOWEEN_X + 38; x < HALLOWEEN_X + HALLOWEEN_WIDTH; x += 76) {
    context.fillRect(x, HALLOWEEN_Y, Math.min(38, HALLOWEEN_X + HALLOWEEN_WIDTH - x), height - 36)
  }
  context.textBaseline = 'top'
  context.font = halloweenFont(38)
  context.fillStyle = HALLOWEEN.ink
  context.fillText('LAKEBASE', HALLOWEEN_X + 26, HALLOWEEN_Y + 20)
  context.fillStyle = HALLOWEEN.blood
  context.fillText('LAKEBASE', HALLOWEEN_X + 22, HALLOWEEN_Y + 16)
  context.font = halloweenFont(14)
  context.fillStyle = HALLOWEEN.pumpkin
  context.fillText('THE ANTI-DEMO', HALLOWEEN_X + 22, HALLOWEEN_Y + 64)
}

/** The round's number (or IDLE) and its Halloween name, and the opponent's colours. */
function halloweenRound(session: DemoSession, roundNumber: number, kind: ReceiptKind) {
  return {
    label: kind === 'idle' ? 'IDLE' : `ROUND ${String(roundNumber).padStart(2, '0')}`,
    name: (kind === 'idle'
      ? HALLOWEEN_IDLE_NAME
      : HALLOWEEN_ROUND_NAMES[roundNumber] ?? HALLOWEEN_ROUND_NAMES[1]).toUpperCase(),
    opponentTag: fighterLabel(session.competitor.id),
    opponentColor: HALLOWEEN[competitorKind(session.competitor.id)],
  }
}

/** The cream stub: the disclaimer box, the doorbell invitation and the receipt's identity. */
function drawHalloweenStub(
  context: CanvasRenderingContext2D,
  height: number,
  identity: { stamp: string; audit: string },
  layout: 'knockout' | 'health-bars',
) {
  const top = height - HALLOWEEN_Y - 88
  context.fillStyle = HALLOWEEN.bone
  context.fillRect(HALLOWEEN_X, top, HALLOWEEN_WIDTH, 88)
  context.fillStyle = HALLOWEEN.ink
  for (let x = HALLOWEEN_X; x < HALLOWEEN_X + HALLOWEEN_WIDTH; x += 16) context.fillRect(x, top, 8, 6)
  const left = HALLOWEEN_X + 22
  const right = HALLOWEEN_X + HALLOWEEN_WIDTH - 22
  if (layout === 'knockout') {
    context.strokeStyle = HALLOWEEN.blood
    context.lineWidth = 3
    context.strokeRect(left + 1.5, top + 21.5, 197, 48)
    context.textAlign = 'center'
    context.fillStyle = HALLOWEEN.blood
    context.font = halloweenFont(13)
    context.fillText('ONE LIVE RUN', left + 100, top + 32)
    context.fillStyle = HALLOWEEN.ink
    context.font = halloweenFont(9)
    context.fillText('NOT A BENCHMARK', left + 100, top + 52)
    context.textAlign = 'left'
    context.font = halloweenFont(16)
    context.fillStyle = HALLOWEEN.ink
    context.fillText("DON'T TRUST THIS POST.", left + 228, top + 29)
    context.fillStyle = HALLOWEEN.blood
    context.fillText('RING THE DOORBELL YOURSELF.', left + 228, top + 53)
    drawFittedCanvasText(context, identity.stamp, {
      x: right, y: top + 30, maxWidth: 330, maxLines: 1, startSize: 11, minSize: 7, color: HALLOWEEN.ink, align: 'right',
    })
    // 420px, not the stamp's 330: an idle card's line carries two full timestamps
    // (60 characters, 360px even at 6px) and used to wrap. The invitation to its left
    // ends at x 700, so the line still keeps 40px clear of it.
    drawFittedCanvasText(context, identity.audit, {
      x: right, y: top + 52, maxWidth: 420, maxLines: 1, startSize: 8, minSize: 6, color: HALLOWEEN.ink, align: 'right',
    })
    return
  }
  context.font = halloweenFont(13)
  context.fillStyle = HALLOWEEN.blood
  context.fillText('ONE LIVE RUN · NOT A BENCHMARK', left, top + 20)
  context.font = halloweenFont(13)
  context.fillStyle = HALLOWEEN.ink
  context.fillText("DON'T TRUST THIS POST. RING THE DOORBELL YOURSELF.", left, top + 41)
  drawFittedCanvasText(context, identity.audit, {
    x: left, y: top + 63, maxWidth: 780, maxLines: 1, startSize: 8, minSize: 6, color: HALLOWEEN.ink,
  })
  context.fillStyle = HALLOWEEN.crypt
  context.fillRect(right - 260, top + 16, 260, 60)
  context.strokeStyle = HALLOWEEN.slime
  context.lineWidth = 3
  context.strokeRect(right - 258.5, top + 17.5, 257, 57)
  const [stamp, receiptLine] = identity.stamp.split('\n')
  drawFittedCanvasText(context, stamp, {
    x: right - 130, y: top + 29, maxWidth: 240, maxLines: 1, startSize: 13, minSize: 8, color: HALLOWEEN.slime, align: 'center',
  })
  drawFittedCanvasText(context, receiptLine ?? '', {
    x: right - 130, y: top + 52, maxWidth: 240, maxLines: 1, startSize: 9, minSize: 6, color: HALLOWEEN.bone, align: 'center',
  })
}

/** The Halloween knockout card: the design's "Knockout" frame, from `receiptKnockout`. */
function drawHalloweenKnockoutReceipt(
  context: CanvasRenderingContext2D,
  height: number,
  session: DemoSession,
  roundNumber: number,
  kind: ReceiptKind,
  receipt: ReceiptPresentation,
  knockout: ReceiptKnockout,
) {
  const at = (x: number, y: number) => [HALLOWEEN_X + x, HALLOWEEN_Y + y] as const
  const round = halloweenRound(session, roundNumber, kind)
  const panel = height - 36

  // The night: the pumpkin glow, the moon, the bats and the graveyard.
  drawPixelGrid(context, glowSprite(), ...at(-4, 78), 10)
  drawPixelGrid(context, moonSprite(), ...at(HALLOWEEN_WIDTH - 16 - 220, 106), 10)
  drawPixelGrid(context, BAT_SPRITE, ...at(300, 340), 3)
  drawPixelGrid(context, BAT_SPRITE, ...at(575, 336), 4)
  drawPixelGrid(context, BAT_SPRITE, ...at(840, 330), 3)
  for (const [x, cell] of [[400, 5], [445, 4], [690, 4], [728, 6]] as const) {
    drawPixelGrid(context, TOMB_SPRITE, ...at(x, panel - 168 - 9 * cell), cell)
  }

  // Which round, and what it races.
  const right = HALLOWEEN_X + HALLOWEEN_WIDTH - 22
  drawFittedCanvasText(context, `${round.label} · ${round.name}`, {
    x: right, y: HALLOWEEN_Y + 18, maxWidth: 540, maxLines: 1, startSize: 12, minSize: 8, color: HALLOWEEN.pumpkin, align: 'right',
  })
  drawFittedCanvasText(context, knockout.setup, {
    x: right, y: HALLOWEEN_Y + 40, maxWidth: 540, maxLines: 1, startSize: 9, minSize: 7, color: HALLOWEEN.bone, align: 'right',
  })

  // The fighters: Lakebase is the pumpkin; the opponent is Frankenstein, in every round.
  const fighter = (sprite: ReturnType<typeof fighterSprite>, x: number, label: string) => {
    drawPixelGrid(context, sprite, ...at(x, 108), 10)
    context.textAlign = 'center'
    context.fillStyle = HALLOWEEN.bone
    context.font = halloweenFont(15)
    context.fillText(label, HALLOWEEN_X + x + 80, HALLOWEEN_Y + 108 + 172)
    context.textAlign = 'left'
  }
  fighter(fighterSprite('pumpkin', HALLOWEEN.blood), 46, 'LB')
  fighter(fighterSprite('frankenstein', round.opponentColor), HALLOWEEN_WIDTH - 46 - 160, round.opponentTag)

  // The hero, stepped down only as far as its column needs, with the ledger's qualifier.
  // Steps of 10 to 90px keep every hero's earlier size; below that, steps of 2 to a
  // 70px floor fit a seven-character margin ("100.30s", a race under 2×) at 78px, where
  // 90px ran 82px out of the 548px column toward the moon. Anything longer is condensed.
  const centre = HALLOWEEN_X + HALLOWEEN_WIDTH / 2
  let heroSize = 150
  context.font = halloweenFont(heroSize)
  while (heroSize > 70 && context.measureText(knockout.hero).width > 548) {
    heroSize -= heroSize > 90 ? 10 : 2
    context.font = halloweenFont(heroSize)
  }
  const heroY = HALLOWEEN_Y + 92 + (150 - heroSize) / 2
  const winnerColor = knockout.winner === 'lakebase' ? HALLOWEEN.blood : round.opponentColor
  context.textAlign = 'center'
  context.fillStyle = HALLOWEEN.bruise
  context.fillText(knockout.hero, centre + 12, heroY + 12, 548)
  context.fillStyle = winnerColor
  context.fillText(knockout.hero, centre + 6, heroY + 6, 548)
  context.fillStyle = HALLOWEEN.candy
  context.fillText(knockout.hero, centre, heroY, 548)
  context.textAlign = 'left'
  const afterQualifier = drawFittedCanvasText(context, knockout.qualifier, {
    x: centre, y: HALLOWEEN_Y + 264, maxWidth: 548, maxLines: 2, startSize: 22, minSize: 12,
    color: HALLOWEEN.bone, align: 'center', lineHeight: 28,
  })
  drawFittedCanvasText(context, `LAKEBASE VS ${session.competitor.short_name.toUpperCase()}`, {
    x: centre, y: afterQualifier + 8, maxWidth: 548, maxLines: 1, startSize: 11, minSize: 7,
    color: HALLOWEEN.lilac, align: 'center',
  })

  // Both lanes' exact clocks; the winner's chip is TREAT and the scorecard's own word.
  const lane = (home: boolean) => {
    const won = knockout.winner === (home ? 'lakebase' : 'competitor')
    const x = home ? HALLOWEEN_X + 22 : right
    const align: CanvasTextAlign = home ? 'left' : 'right'
    const chip = won ? `TREAT · ${knockout.chip}` : 'TRICK'
    context.font = halloweenFont(10)
    const chipWidth = context.measureText(chip).width + 20
    context.fillStyle = won ? HALLOWEEN.pumpkin : HALLOWEEN.ring
    context.fillRect(home ? x : x - chipWidth, HALLOWEEN_Y + 316, chipWidth, 20)
    context.fillStyle = won ? HALLOWEEN.ink : HALLOWEEN.bone
    context.textAlign = align
    context.fillText(chip, home ? x + 10 : x - 10, HALLOWEEN_Y + 321)
    context.textAlign = 'left'
    const name = receiptCardLaneName(session, receipt, home ? 'lakebase' : 'competitor')
    const nameColor = home ? HALLOWEEN.blood : round.opponentColor
    if (!home && knockout.capabilityGap) {
      // No clock to print: the lane fact, in full, where the clock would go.
      drawFittedCanvasText(context, receipt.competitorValue.toUpperCase(), {
        x, y: HALLOWEEN_Y + 344, maxWidth: 280, maxLines: 2, startSize: 14, minSize: 8, color: HALLOWEEN.bone, align, lineHeight: 17,
      })
      drawFittedCanvasText(context, receipt.competitorStatus.toUpperCase(), {
        x, y: HALLOWEEN_Y + 380, maxWidth: 280, maxLines: 1, startSize: 7, minSize: 6, color: HALLOWEEN.lilac, align,
      })
    } else {
      const value = home ? receipt.lakebaseValue : receipt.competitorValue
      // The design's 4 px ink drop under the clock, then the clock.
      drawFittedCanvasText(context, value, {
        x: x + 4, y: HALLOWEEN_Y + 348, maxWidth: 280, maxLines: 1, startSize: 40, minSize: 18, color: HALLOWEEN.ink, align,
      })
      drawFittedCanvasText(context, value, {
        x, y: HALLOWEEN_Y + 344, maxWidth: 280, maxLines: 1, startSize: 40, minSize: 18, color: HALLOWEEN.bone, align,
      })
    }
    // The lane's stack, under its clock, in a 280px slot. A name that won't sit on one
    // line at 8px or more ("AWS GLUE TO AURORA SERVERLESS V2 (COLD START)") takes two
    // lines of 9px or less, 10px apart, which still end 3px above the band.
    const nameSlot = { x, y: HALLOWEEN_Y + 394, maxWidth: 280, color: nameColor, align }
    if (fitCanvasText(context, name, { maxWidth: 280, maxLines: 1, startSize: 12, minSize: 8 }).fits) {
      drawFittedCanvasText(context, name, { ...nameSlot, maxLines: 1, startSize: 12, minSize: 8 })
    } else {
      drawFittedCanvasText(context, name, { ...nameSlot, maxLines: 2, startSize: 9, minSize: 7, lineHeight: 10 })
    }
  }
  lane(true)
  lane(false)

  // The verdict band: what was declared, in the scorecard's own label.
  const bandY = HALLOWEEN_Y + 416
  context.fillStyle = HALLOWEEN.blood
  context.fillRect(HALLOWEEN_X, bandY, HALLOWEEN_WIDTH, 76)
  context.fillStyle = HALLOWEEN.pumpkin
  context.fillRect(HALLOWEEN_X + 4, bandY + 4, HALLOWEEN_WIDTH - 8, 68)
  context.font = halloweenFont(10)
  const verdictBox = `VERDICT · ${round.label}`
  const boxWidth = context.measureText(verdictBox).width + 28
  context.fillStyle = HALLOWEEN.ink
  context.fillRect(right - boxWidth, bandY + 24, boxWidth, 30)
  context.fillStyle = HALLOWEEN.candy
  context.fillText(verdictBox, right - boxWidth + 14, bandY + 34)
  drawFittedCanvasText(context, 'THE RESULTS SPEAK FOR THEMSELVES.', {
    x: HALLOWEEN_X + 22, y: bandY + 18, maxWidth: HALLOWEEN_WIDTH - 88 - boxWidth, maxLines: 1, startSize: 20, minSize: 12, color: HALLOWEEN.ink,
  })
  drawFittedCanvasText(context, receipt.verdictLabel, {
    x: HALLOWEEN_X + 22, y: bandY + 48, maxWidth: HALLOWEEN_WIDTH - 88 - boxWidth, maxLines: 1, startSize: 10, minSize: 7, color: HALLOWEEN.ink,
  })

  drawHalloweenStub(context, height, {
    stamp: `${receipt.verifiedStamp} · RECEIPT ${receiptId(session)}`,
    audit: `${receiptAuditStart(session, kind)} · ${receipt.measuredAt}`,
  }, 'knockout')
}

/** The Halloween health-bar card: the design's "Health bars" frame, from `receiptHealthBars`. */
function drawHalloweenHealthBarReceipt(
  context: CanvasRenderingContext2D,
  height: number,
  session: DemoSession,
  roundNumber: number,
  kind: ReceiptKind,
  receipt: ReceiptPresentation,
  bars: ReceiptHealthBars,
) {
  const at = (x: number, y: number) => [HALLOWEEN_X + x, HALLOWEEN_Y + y] as const
  const round = halloweenRound(session, roundNumber, kind)

  drawPixelGrid(context, moonSprite(), ...at(770, 12), 6)
  drawPixelGrid(context, BAT_SPRITE, ...at(560, 30), 3)
  drawPixelGrid(context, BAT_SPRITE, ...at(690, 92), 4)

  // The round's Halloween name, then its number and what the bars measure.
  drawFittedCanvasText(context, round.name, {
    x: HALLOWEEN_X + 22, y: HALLOWEEN_Y + 96, maxWidth: 740, maxLines: 1, startSize: 34, minSize: 18, color: HALLOWEEN.bone,
  })
  drawFittedCanvasText(context, `${round.label} · ${bars.title} · ${receipt.focus.toUpperCase()}`, {
    x: HALLOWEEN_X + 22, y: HALLOWEEN_Y + 140, maxWidth: HALLOWEEN_WIDTH - 44, maxLines: 1, startSize: 12, minSize: 7, color: HALLOWEEN.pumpkin,
  })

  const trackX = HALLOWEEN_X + 132
  const trackWidth = HALLOWEEN_WIDTH - 132 - 22
  const fillX = trackX + 2
  const fillWidth = trackWidth - 4
  const lane = (laneId: LaneId, top: number) => {
    const home = laneId === 'lakebase'
    const color = home ? HALLOWEEN.blood : round.opponentColor
    const value = home ? receipt.lakebaseValue : receipt.competitorValue
    const status = (home ? receipt.lakebaseStatus : receipt.competitorStatus).toUpperCase()
    drawPixelGrid(
      context,
      home ? fighterSprite('pumpkin', HALLOWEEN.blood) : fighterSprite('frankenstein', round.opponentColor),
      HALLOWEEN_X + 34, HALLOWEEN_Y + top - 4, 5,
    )
    context.textAlign = 'center'
    context.fillStyle = HALLOWEEN.bone
    context.font = halloweenFont(8)
    context.fillText(home ? 'LB' : round.opponentTag, HALLOWEEN_X + 74, HALLOWEEN_Y + top + 82)
    context.textAlign = 'left'
    drawFittedCanvasText(context, receiptCardLaneName(session, receipt, laneId), {
      x: trackX, y: HALLOWEEN_Y + top, maxWidth: trackWidth, maxLines: 1, startSize: 14, minSize: 9, color,
    })
    const trackY = HALLOWEEN_Y + top + 24
    context.fillStyle = HALLOWEEN.track
    context.fillRect(trackX, trackY, trackWidth, 58)
    context.strokeStyle = HALLOWEEN.trackEdge
    context.lineWidth = 2
    context.strokeRect(trackX + 1, trackY + 1, trackWidth - 2, 56)

    // The status rides beside its clock, or inside its bar, only while it fits there on
    // one line; a bar of middling length leaves neither place room, and the status used
    // to wrap into two or three rows of 7px type over the bar. Under the track a whole
    // row is free, and at 8px it ends 4px above the verdict band.
    const drawStatus = (x: number, maxWidth: number) => {
      if (maxWidth > 0 && fitCanvasText(context, status, { maxWidth, maxLines: 1, startSize: 10, minSize: 7 }).fits) {
        drawFittedCanvasText(context, status, {
          x, y: trackY + 24, maxWidth, maxLines: 1, startSize: 10, minSize: 7, color: HALLOWEEN.bone,
        })
        return
      }
      drawFittedCanvasText(context, status, {
        x: trackX, y: trackY + 62, maxWidth: trackWidth, maxLines: 1, startSize: 8, minSize: 7, color: HALLOWEEN.bone,
      })
    }

    const share = bars.fill[laneId]
    if (share <= 0) {
      // No clock: the track stays empty and carries the lane fact in full.
      drawFittedCanvasText(context, value.toUpperCase(), {
        x: fillX + 18, y: trackY + 10, maxWidth: fillWidth - 36, maxLines: 1, startSize: 16, minSize: 10, color: HALLOWEEN.bone,
      })
      drawFittedCanvasText(context, status, {
        x: fillX + 18, y: trackY + 36, maxWidth: fillWidth - 36, maxLines: 1, startSize: 8, minSize: 6, color: HALLOWEEN.lilac,
      })
      return
    }
    // Never thinner than a visible stub, never past the track.
    const width = Math.max(12, Math.round(fillWidth * Math.min(1, share)))
    context.fillStyle = color
    context.fillRect(fillX, trackY + 2, width, 54)
    context.font = halloweenFont(34)
    const valueWidth = context.measureText(value).width
    if (fillX + width + 20 + valueWidth + 24 + 200 <= fillX + fillWidth) {
      // A short bar: the clock and its status follow the fill along the track.
      const valueX = fillX + width + 20
      context.fillStyle = HALLOWEEN.ink
      context.fillText(value, valueX + 3, trackY + 15)
      context.fillStyle = HALLOWEEN.bone
      context.fillText(value, valueX, trackY + 12)
      drawStatus(valueX + valueWidth + 24, fillX + fillWidth - 18 - (valueX + valueWidth + 24))
    } else {
      // A long bar: the clock sits at its end, the status inside it.
      context.textAlign = 'right'
      context.fillStyle = HALLOWEEN.ink
      context.fillText(value, fillX + width - 17, trackY + 15)
      context.fillStyle = HALLOWEEN.bone
      context.fillText(value, fillX + width - 20, trackY + 12)
      context.textAlign = 'left'
      drawStatus(fillX + 20, width - valueWidth - 64)
    }
  }
  lane('lakebase', 170)
  lane('competitor', 288)

  // The verdict band: the precondition and the exact margin, then the verdict in human units.
  const bandY = HALLOWEEN_Y + 386
  context.fillStyle = HALLOWEEN.blood
  context.fillRect(HALLOWEEN_X, bandY, HALLOWEEN_WIDTH, 102)
  context.fillStyle = HALLOWEEN.pumpkin
  context.fillRect(HALLOWEEN_X + 4, bandY + 4, HALLOWEEN_WIDTH - 8, 94)
  const right = HALLOWEEN_X + HALLOWEEN_WIDTH - 22
  let asideWidth = 0
  if (bars.aside) {
    drawFittedCanvasText(context, bars.aside, {
      x: right, y: bandY + 16, maxWidth: 420, maxLines: 1, startSize: 10, minSize: 7, color: HALLOWEEN.ink, align: 'right',
    })
    asideWidth = context.measureText(bars.aside).width + 24
  }
  drawFittedCanvasText(context, receipt.verdictLabel, {
    x: HALLOWEEN_X + 22, y: bandY + 16, maxWidth: HALLOWEEN_WIDTH - 44 - asideWidth, maxLines: 1, startSize: 10, minSize: 7, color: HALLOWEEN.ink,
  })
  drawFittedCanvasText(context, bars.verdict, {
    x: HALLOWEEN_X + 22, y: bandY + 38, maxWidth: HALLOWEEN_WIDTH - 44, maxLines: 1, startSize: 30, minSize: 14, color: HALLOWEEN.ink,
  })
  drawFittedCanvasText(context, 'THE RESULTS SPEAK FOR THEMSELVES.', {
    x: HALLOWEEN_X + 22, y: bandY + 78, maxWidth: HALLOWEEN_WIDTH - 44, maxLines: 1, startSize: 12, minSize: 8, color: HALLOWEEN.ink,
  })

  drawHalloweenStub(context, height, {
    stamp: `${receipt.verifiedStamp}\n${receipt.receiptLabel} ${receiptId(session)}`,
    audit: `${receiptAuditStart(session, kind)} · ${receipt.measuredAt}`,
  }, 'health-bars')
}

async function downloadReceiptCard(
  session: DemoSession,
  roundNumber: number,
  kind: ReceiptKind,
  style: ReceiptCardStyle = DEFAULT_RECEIPT_CARD_STYLE,
  theme: ReceiptCardTheme = 'classic',
  rendered?: Blob,
): Promise<void> {
  const blob = rendered ?? await renderReceiptCard(session, roundNumber, kind, style, theme)
  const url = URL.createObjectURL(blob)
  const link = document.createElement('a')
  link.href = url
  link.download = receiptCardFilename(session, roundNumber, kind, style, theme)
  link.click()
  window.setTimeout(() => URL.revokeObjectURL(url), 0)
}

function receiptCardFilename(
  session: DemoSession,
  roundNumber: number,
  kind: ReceiptKind,
  style: ReceiptCardStyle = DEFAULT_RECEIPT_CARD_STYLE,
  theme: ReceiptCardTheme = 'classic',
): string {
  const base = kind === 'idle'
    ? `lakebase-anti-demo-idle-receipt-${receiptId(session)}`
    : `lakebase-anti-demo-round-${roundNumber}-receipt-${receiptId(session)}`
  return `${base}-${style}${theme === 'halloween' ? '-halloween' : ''}.png`
}

/** A Round 6 lane's own clock, or that it has none: never an invented figure. */
function finaleLaneTime(session: DemoSession, laneId: LaneId): string {
  const lane = session.lanes[laneId]
  return lane.state === 'verified' && lane.elapsed_ms !== null
    ? preciseDuration(lane.elapsed_ms)
    : 'no exact read'
}

/**
 * The latest live proof as the room saw it: each lane's own clock, then the
 * server's one-line verdict. Nothing here decides who won.
 */
function finaleLatestProof(session: DemoSession): string {
  const clocks = [`Lakebase ${finaleLaneTime(session, 'lakebase')}`]
  if (session.lanes.competitor.state !== 'not_supported') {
    clocks.push(`${roundSixLaneLabel(session, 'competitor')} ${finaleLaneTime(session, 'competitor')}`)
  }
  const verdict = classifyOutcome(session).headline
  return verdict ? `${clocks.join(' · ')} · ${verdict}` : clocks.join(' · ')
}

const FINALE_ROUND_FIVE_LINE = '05 · Both pooled paths → exactly 10,000 held clients per lane, 30s hold, held-connection checks, multiplexing'

// eslint-disable-next-line react-refresh/only-export-components
export function finaleCaption(session: DemoSession): string {
  return [
    'Six proof contracts. One full data loop.',
    '',
    '01 · Wake from zero → exact application transaction',
    '02 · Branch safely → isolated schema change, source untouched',
    '03 · Recover exactly → deleted row restored, source deletion preserved',
    '04 · Analytics Delta → verified live application row',
    byCompetitor(session.competitor.id, {
      aurora: FINALE_ROUND_FIVE_LINE,
      rds: FINALE_ROUND_FIVE_LINE,
      azure: FINALE_ROUND_FIVE_LINE,
      alloydb: FINALE_ROUND_FIVE_LINE,
    }),
    byCompetitor(session.competitor.id, {
      aurora: '06 · Live checkout → exact Delta read, Lakebase’s built-in change feed against AWS DMS + Glue',
      rds: '06 · Live checkout → exact Delta read, Lakebase’s built-in change feed against AWS DMS + Glue',
      azure: '06 · Live checkout → exact Delta read, Lakebase’s built-in change feed against an Azure Data Factory data flow',
      alloydb: '06 · Live checkout → exact Delta read, Lakebase’s built-in change feed against a Datastream stream and a Spark batch',
    }),
    '',
    byCompetitor(session.competitor.id, {
      aurora: 'Round 4 races an AWS Glue job, with both integrations cold at the bell. Round 6 races AWS DMS and Glue, cold at the bell, against Lakebase’s built-in change feed, which is always on. Round 5 scores one server bell to exactly 10,000 held clients per lane. Direct AWS connections, existing pools, transaction throughput, and storm resilience were not tested.',
      rds: 'Round 4 races an AWS Glue job, with both integrations cold at the bell. Round 6 races AWS DMS and Glue, cold at the bell, against Lakebase’s built-in change feed, which is always on. Round 5 scores one server bell to exactly 10,000 held clients per lane. Direct AWS connections, existing pools, transaction throughput, and storm resilience were not tested.',
      azure: 'Round 4 races an Azure Data Factory data flow, with both integrations cold at the bell. Round 6 races a Data Factory data flow, cold at the bell, against Lakebase’s built-in change feed, which is always on. Round 5 scores one server bell to exactly 10,000 held clients per lane. Direct Azure connections, existing pools, transaction throughput, and storm resilience were not tested.',
      alloydb: 'Round 4 races a Serverless for Apache Spark batch, with both integrations cold at the bell. Round 6 races a Datastream stream and a Spark batch, cold at the bell, against Lakebase’s built-in change feed, which is always on. Round 5 scores one server bell to exactly 10,000 held clients per lane. Direct AlloyDB connections, existing pools, transaction throughput, and storm resilience were not tested.',
    }),
    '',
    `Latest live proof, Round 6: ${finaleLatestProof(session)}.`,
    'Each result is one observed run, not a benchmark. Ring the bell yourself. 🥊',
    '',
    '#Lakebase #Databricks #PostgreSQL',
  ].join('\n')
}

function finaleCardFilename(session: DemoSession): string {
  return `lakebase-anti-demo-six-round-finale-${receiptId(session)}.png`
}

/**
 * The two lanes of one round as bar fills: the slower lane fills the track and
 * the faster lane fills its share of it, so the gap is a shape rather than a
 * subtraction. A lane with no clock gets `share: null` and a short lane fact
 * instead -- never an invented length. A stopped opponent's figure is a floor,
 * so its fill is labelled LOWER BOUND, the ledger's own word for it.
 */
interface FinaleLane {
  share: number | null
  label: string
  lowerBound?: boolean
}
interface FinaleLaneBars { lakebase: FinaleLane; opponent: FinaleLane }

// eslint-disable-next-line react-refresh/only-export-components
export function finaleLaneBars(result: RoundResult | null): FinaleLaneBars {
  const empty = (label: string): FinaleLane => ({ share: null, label })
  // A round with no clocks says so once, in the tile's foot; its bars stay empty
  // rather than repeating the outcome beside an unlabelled blue bar.
  if (!result) return { lakebase: empty(''), opponent: empty('') }
  const lb = result.lakebaseMs
  const op = result.opponentMs
  // Where a toweled lane's clock stood, never a finish time: ">", as the proof screen
  // and the summary print it. "LOWER BOUND 0.78s" was cut to "LOWER BOUND…" on a
  // tile's narrow track, which hid the one number it was there to show.
  const floor = (ms: number): FinaleLane => (
    { share: null, label: `>${summaryDuration(ms)}`, lowerBound: true }
  )
  // One lane as text: its exact time, its floor, or `missing` when it has neither.
  const stated = (ms: number | null, lowerBound: boolean, missing: string): FinaleLane => (
    ms === null ? empty(missing) : lowerBound ? floor(ms) : empty(summaryDuration(ms))
  )
  switch (result.status) {
    case 'uncontested':
      return {
        lakebase: lb === null ? empty('UNCONTESTED') : { share: 1, label: summaryDuration(lb) },
        opponent: empty(racesAwsLane(result.roundId)
          ? `${result.opponentId ? competitorCloud(result.opponentId).toUpperCase() : 'AWS'} LANE NOT INSTALLED`
          : 'NO NATIVE PATH'),
      }
    case 'no_result':
      // Toweled with neither lane declared. Each clock that ran shows where it
      // stood: both run from the one bell, so a towel 3.09 s in reads >3.09s on
      // both tracks, and a lane whose clock never started shows nothing.
      return {
        lakebase: stated(lb, result.lakebaseIsLowerBound, ''),
        opponent: stated(op, result.opponentIsLowerBound, ''),
      }
    case 'lakebase_faster':
    case 'competitor_faster':
    case 'tie': {
      if (result.lakebaseIsLowerBound || result.opponentIsLowerBound || lb === null || op === null) {
        // A winner the towel stopped short: the other lane's floor has no exact
        // denominator, so neither track gets a proportional fill.
        return {
          lakebase: stated(lb, result.lakebaseIsLowerBound, 'UNVERIFIED'),
          opponent: stated(op, result.opponentIsLowerBound, 'UNVERIFIED'),
        }
      }
      const slower = Math.max(lb, op)
      return {
        lakebase: { share: slower > 0 ? lb / slower : 1, label: summaryDuration(lb) },
        opponent: { share: slower > 0 ? op / slower : 1, label: summaryDuration(op) },
      }
    }
    case 'lakebase_finished':
      // The opponent's clock is censored: it says only that the lane had not
      // finished by this point. With no exact denominator there is no honest
      // proportional bar for either lane, so retain the two figures as labelled
      // text and leave both tracks indeterminate.
      return {
        lakebase: empty(lb === null ? 'UNVERIFIED' : summaryDuration(lb)),
        opponent: op === null
          ? { share: null, label: 'UNVERIFIED', lowerBound: true }
          : floor(op),
      }
    default:
      return { lakebase: empty(''), opponent: empty('') }
  }
}

/** Which corner a tile belongs to, or null for a round nobody took. */
type FinaleCorner = 'red' | 'blue' | 'tie' | null
function finaleCorner(verdict: LedgerVerdict): FinaleCorner {
  if (verdict.winner) return verdict.winner.badge === 'LB' ? 'red' : 'blue'
  return verdict.outcome === 'TIE' ? 'tie' : null
}

/**
 * The tally, in words that never print a zero for a corner that never raced:
 * "3 OF 6 SCORED · 3 TO THE RED CORNER". A round the blue corner was not in is
 * not a round it lost, so it gets no line unless it took one.
 */
function finaleTallyLine(results: Map<RoundId, RoundResult>, recordRead: boolean): string {
  if (!recordRead) return 'RECORD UNREAD · NOTHING IS ASSERTED'
  let red = 0
  let blue = 0
  let ties = 0
  for (const result of results.values()) {
    const corner = finaleCorner(verdictFor(result, 'read'))
    if (corner === 'red') red += 1
    else if (corner === 'blue') blue += 1
    else if (corner === 'tie') ties += 1
  }
  const parts = [`${red + blue + ties} OF 6 SCORED`]
  if (red > 0) parts.push(`${red} TO THE RED CORNER`)
  if (blue > 0) parts.push(`${blue} TO THE BLUE CORNER`)
  if (ties > 0) parts.push(`${ties} ${ties === 1 ? 'TIE' : 'TIES'}`)
  return parts.join(' · ')
}

/**
 * The shareable card: a fight poster. The two corners face off in the header,
 * the six rounds sit across the middle as a judge's scorecard -- a tile takes
 * the color of the corner that took it, so the record is read by counting
 * red blocks before a single word is read -- and the latest live proof is the
 * verdict banner, in the server's own words.
 *
 * Every tile still carries the receipt card's two bars and the exact clocks;
 * a round nobody took stays dark and says why. The stub keeps NOT A BENCHMARK
 * because this image travels without the operator to say it.
 *
 * `results` is the record off disk, keyed by round. `recordRead` distinguishes
 * a record that says nothing from one that could not be read -- printing "not
 * run yet" against a round that did run because a fetch failed would be the
 * worst kind of wrong on an artifact that travels without a correction.
 */
async function renderFinaleCard(
  session: DemoSession,
  results: Map<RoundId, RoundResult>,
  recordRead: boolean,
): Promise<Blob> {
  if (document.fonts) await document.fonts.ready
  const canvas = document.createElement('canvas')
  canvas.width = 1200
  canvas.height = 627
  const context = canvas.getContext('2d')
  if (!context) throw new Error('This browser cannot create the final card.')
  const font = (size: number) => `400 ${size}px "Press Start 2P", monospace`
  const RED = '#e8482e'
  const BLUE = '#4a83e8'
  const YELLOW = '#f8d83b'
  const NAVY = '#070b22'
  const CREAM = '#fff4c2'
  const accents = { red: RED, blue: BLUE, yellow: YELLOW }
  const opponent = { badge: opponentBadge(session.competitor.id), name: session.competitor.short_name.toUpperCase() }

  context.imageSmoothingEnabled = false
  context.textBaseline = 'top'
  context.fillStyle = NAVY
  context.fillRect(0, 0, canvas.width, canvas.height)
  context.fillStyle = '#10183e'
  for (let x = 0; x < canvas.width; x += 32) {
    if ((x / 32) % 2 === 0) context.fillRect(x, 0, 16, canvas.height)
  }
  context.strokeStyle = YELLOW
  context.lineWidth = 12
  context.strokeRect(12, 12, 1176, 603)
  context.strokeStyle = RED
  context.lineWidth = 5
  context.strokeRect(29, 29, 1142, 569)

  // Header: the title with its red shadow, and the two corners facing off.
  drawFittedCanvasText(context, `FINAL BELL · LAKEBASE VS ${opponent.name}`, {
    x: 54, y: 46, maxWidth: 720, maxLines: 1, startSize: 9, minSize: 7, color: YELLOW,
  })
  context.font = font(44)
  context.fillStyle = RED
  context.fillText('SIX ROUNDS.', 58, 66)
  context.fillStyle = CREAM
  context.fillText('SIX ROUNDS.', 54, 62)
  drawFittedCanvasText(context, 'FROM LIVE APPLICATIONS TO THE LAKEHOUSE — AND BACK AGAIN.', {
    x: 54, y: 120, maxWidth: 720, maxLines: 1, startSize: 8, minSize: 6, color: '#b7c2e7',
  })
  drawPixelFighter(context, 816, 40, RED, 'LB', 0.9)
  drawPixelFighter(context, 1054, 40, BLUE, opponent.badge, 0.9)
  context.font = font(18)
  context.fillStyle = YELLOW
  context.textAlign = 'center'
  context.fillText('VS', 973, 84)
  context.textAlign = 'left'
  drawFittedCanvasText(context, 'LAKEBASE', {
    x: 852, y: 141, maxWidth: 120, maxLines: 1, startSize: 6, minSize: 6, color: '#b7c2e7', align: 'center',
  })
  drawFittedCanvasText(context, opponent.name, {
    x: 1090, y: 141, maxWidth: 130, maxLines: 1, startSize: 6, minSize: 6, color: '#b7c2e7', align: 'center',
  })

  // The scorecard: six tiles across, coloured by the corner that took the round.
  const tileWidth = 172
  const tileGap = 12
  const tileTop = 160
  const tileHeight = 290
  const plateHeight = 108
  const drawTrack = (
    lane: FinaleLane, laneColor: string, badge: string, x: number, y: number, width: number,
  ) => {
    context.fillStyle = laneColor
    context.fillRect(x, y, 22, 16)
    context.fillStyle = CREAM
    context.font = font(6)
    context.textAlign = 'center'
    context.fillText(badge, x + 11, y + 5)
    context.textAlign = 'left'
    const trackX = x + 26
    const trackWidth = width - 26
    context.fillStyle = '#111e48'
    context.fillRect(trackX, y, trackWidth, 16)
    context.strokeStyle = '#46527c'
    context.lineWidth = 1
    context.strokeRect(trackX + 0.5, y + 0.5, trackWidth - 1, 15)
    if (lane.share === null) {
      if (lane.label) {
        drawFittedCanvasText(context, lane.label, {
          x: trackX + 6, y: y + 5, maxWidth: trackWidth - 12, maxLines: 1, startSize: 6, minSize: 6, color: '#8f9dcb',
        })
      }
      return
    }
    const fill = Math.max(6, Math.round((trackWidth - 4) * Math.min(1, lane.share)))
    context.fillStyle = laneColor
    context.fillRect(trackX + 2, y + 2, fill, 12)
    context.font = font(6)
    const labelWidth = context.measureText(lane.label).width
    if (trackX + 2 + fill + 6 + labelWidth <= trackX + trackWidth - 4) {
      context.fillStyle = CREAM
      context.fillText(lane.label, trackX + 2 + fill + 6, y + 5)
    } else {
      context.fillStyle = NAVY
      context.textAlign = 'right'
      context.fillText(lane.label, trackX + 2 + fill - 5, y + 5)
      context.textAlign = 'left'
    }
  }

  FINALE_BEATS.forEach((beat, index) => {
    const x = 54 + index * (tileWidth + tileGap)
    const y = tileTop
    const inner = tileWidth - 24
    const result = results.get(beat.roundId) ?? null
    const verdict = verdictFor(result, recordRead ? 'read' : 'unread')
    const corner = finaleCorner(verdict)
    const cornerColor = corner === 'red' ? RED : corner === 'blue' ? BLUE : corner === 'tie' ? YELLOW : null
    const bars = finaleLaneBars(result)
    const day = recordRead && result ? ledgerDay(result) : null

    // Plate + panel. A taken round wears its corner's colour; an untaken one stays dark.
    context.fillStyle = cornerColor ?? '#151e48'
    context.fillRect(x, y, tileWidth, plateHeight)
    context.fillStyle = cornerColor ? NAVY : '#0b1230'
    context.fillRect(x, y + plateHeight, tileWidth, tileHeight - plateHeight)
    if (!cornerColor) {
      context.fillStyle = accents[beat.accent]
      context.fillRect(x, y, tileWidth, 6)
    }
    context.strokeStyle = cornerColor ?? '#46527c'
    context.lineWidth = 2
    context.strokeRect(x + 1, y + 1, tileWidth - 2, tileHeight - 2)

    const ink = cornerColor ? NAVY : accents[beat.accent]
    context.fillStyle = ink
    context.font = font(14)
    context.fillText(beat.number, x + 12, y + 16)
    drawFittedCanvasText(context, beat.title.toUpperCase(), {
      x: x + 12, y: y + 42, maxWidth: inner, maxLines: 2, startSize: 8, minSize: 7, lineHeight: 11,
      color: cornerColor ? NAVY : '#b7c2e7',
    })
    drawFittedCanvasText(context, beat.flow.toUpperCase(), {
      x: x + 12, y: y + 76, maxWidth: inner, maxLines: 2, startSize: 6, minSize: 6, lineHeight: 9,
      color: cornerColor ? '#3b1410' : '#8f9dcb',
    })

    if (cornerColor) {
      // The winner's figure, large; the qualifier that conditions it right under.
      drawFittedCanvasText(context, verdict.figure ?? '—', {
        x: x + 12, y: y + 122, maxWidth: inner, maxLines: 1, startSize: 26, minSize: 16, color: YELLOW,
      })
      if (verdict.qualifier) {
        drawFittedCanvasText(context, verdict.qualifier, {
          x: x + 12, y: y + 154, maxWidth: inner, maxLines: 1, startSize: 7, minSize: 6, color: CREAM,
        })
      }
    } else {
      drawFittedCanvasText(context, verdict.outcome ?? 'NOT RUN YET', {
        x: x + 12, y: y + 124, maxWidth: inner, maxLines: 2, startSize: 10, minSize: 7, lineHeight: 14, color: '#8f9dcb',
      })
      if (verdict.qualifier) {
        drawFittedCanvasText(context, verdict.qualifier, {
          x: x + 12, y: y + 154, maxWidth: inner, maxLines: 1, startSize: 7, minSize: 6, color: '#8f9dcb',
        })
      }
    }

    // The receipt card's two bars, red over blue, one track each; the blue one wears
    // the chip of the corner this round was actually against.
    drawTrack(bars.lakebase, RED, 'LB', x + 12, y + 236, inner)
    drawTrack(
      bars.opponent,
      BLUE,
      result?.opponentId ? opponentBadge(result.opponentId) : opponent.badge,
      x + 12,
      y + 258,
      inner,
    )

    // The lane fact in full, under the bars. The wording IS the disclosure.
    if (verdict.laneNote) {
      drawFittedCanvasText(context, verdict.laneNote, {
        x: x + 12, y: y + 170, maxWidth: inner, maxLines: 4, startSize: 6, minSize: 6, lineHeight: 9, color: '#8f9dcb',
      })
    }
    if (beat.roundId === session.round.id && result) {
      context.fillStyle = '#6bf39a'
      context.font = font(6)
      context.fillText('LIVE PROOF · THIS RUN', x + 12, y + 216)
    }
    if (day) {
      context.fillStyle = '#8f9dcb'
      context.font = font(6)
      context.textAlign = 'right'
      context.fillText(day, x + tileWidth - 12, y + 216)
      context.textAlign = 'left'
    }
  })

  // The verdict banner: the latest live proof, as the server declared it. Round 6
  // races two lanes now, so one lane's clock alone would be half the result.
  const verdict = classifyOutcome(session).headline
  context.fillStyle = RED
  context.fillRect(46, 470, 1108, 54)
  context.fillStyle = YELLOW
  context.fillRect(38, 462, 1108, 54)
  drawFittedCanvasText(context, 'LATEST LIVE PROOF · ROUND 06 · ONE OBSERVED RUN', {
    x: 58, y: 471, maxWidth: 520, maxLines: 1, startSize: 8, minSize: 7, color: NAVY,
  })
  drawFittedCanvasText(context, finaleTallyLine(results, recordRead), {
    x: 1126, y: 471, maxWidth: 540, maxLines: 1, startSize: 8, minSize: 7, color: NAVY, align: 'right',
  })
  drawFittedCanvasText(context, verdict
    ? `LIVE APP → DELTA · ${verdict}`
    : 'SIX PROOF CONTRACTS. ONE DATA LOOP.', {
    x: 58, y: 487, maxWidth: 1068, maxLines: 1, startSize: 20, minSize: 12, color: NAVY,
  })

  // The stub: the disclaimer, the invitation, and the stamp.
  context.fillStyle = '#f1ebd7'
  context.fillRect(38, 528, 1108, 70)
  context.fillStyle = NAVY
  for (let x = 52; x < 1130; x += 24) context.fillRect(x, 528, 12, 4)
  context.font = font(11)
  context.fillStyle = RED
  context.fillText('ONE LIVE RUN PER ROUND · NOT A BENCHMARK', 58, 546)
  context.font = font(8)
  context.fillStyle = NAVY
  context.fillText('CAPABILITY GAPS SAY NOT TIMED · RING THE BELL YOURSELF.', 58, 570)
  context.fillStyle = '#0a2c22'
  context.fillRect(872, 540, 260, 46)
  context.strokeStyle = '#6bf39a'
  context.lineWidth = 3
  context.strokeRect(873.5, 541.5, 257, 43)
  drawFittedCanvasText(context, 'LAKEBASE · THE ANTI-DEMO', {
    x: 1002, y: 550, maxWidth: 240, maxLines: 1, startSize: 10, minSize: 7, color: '#6bf39a', align: 'center',
  })
  drawFittedCanvasText(context, `FINALE ${receiptId(session)}`, {
    x: 1002, y: 569, maxWidth: 240, maxLines: 1, startSize: 7, minSize: 6, color: CREAM, align: 'center',
  })

  return new Promise<Blob>((resolve, reject) => {
    canvas.toBlob((value) => value ? resolve(value) : reject(new Error('The final card could not be encoded.')), 'image/png')
  })
}

/**
 * `rendered` is required rather than optional: the card now needs the record to
 * name its winners, and a convenience path that re-rendered without it would
 * quietly produce a scorecard reading "not run yet" against six rounds that ran.
 */
async function downloadFinaleCard(session: DemoSession, rendered: Blob): Promise<void> {
  const url = URL.createObjectURL(rendered)
  const link = document.createElement('a')
  link.href = url
  link.download = finaleCardFilename(session)
  link.click()
  window.setTimeout(() => URL.revokeObjectURL(url), 0)
}

function withCooldown(entry: ScorecardEntry, cooldown: CooldownSnapshot): ScorecardEntry {
  return {
    ...entry,
    cooldown: {
      mode: cooldown.mode,
      lakebase_ms: cooldown.lanes.lakebase.elapsed_ms,
      competitor_ms: cooldown.lanes.competitor.elapsed_ms,
      lakebase_state: cooldown.lanes.lakebase.state,
      competitor_state: cooldown.lanes.competitor.state,
    },
  }
}

function App() {
  const reducedMotion = useReducedMotion()
  const [initialProgress] = useState(loadSetupProgress)
  const uiReview = useMemo(() => {
    const localHost = window.location.hostname === '127.0.0.1' || window.location.hostname === 'localhost'
    return localHost && new URLSearchParams(window.location.search).get('review') === '1'
  }, [])
  const [initialActiveSession] = useState(() => uiReview ? null : loadActiveSessionPointer())
  const [catalog, setCatalog] = useState<CatalogResponse>(FALLBACK_CATALOG)
  const [apiStatus, setApiStatus] = useState<ApiStatus>('checking')
  const [stage, setStage] = useState<Stage>(initialProgress.stage)
  const [setupScene, setSetupScene] = useState<SetupScene>(initialProgress.setupScene)
  const [competitor, setCompetitor] = useState<CompetitorId>(initialProgress.competitor)
  const [corners, setCorners] = useState<CustomerCorner[]>(initialProgress.corners)
  const [primary, setPrimary] = useState<PersonaId>(initialProgress.primary)
  const [secondary, setSecondary] = useState<PersonaId[]>(initialProgress.secondary)
  const [roundOverride, setRoundOverride] = useState<RoundId | null>(initialProgress.roundOverride)
  // Whether the pin above came from rolling the opponent on the fight card (◀/▶) rather
  // than from a tile the presenter picked. Rolling the opponent must not swap the round
  // under the presenter, so it pins the round on screen; but nobody chose that round, so
  // a new lead voice or priority lets go of it and the card recommends again. A picked
  // tile stays picked. Not saved: after a reload every pin reads as picked, as before.
  const [roundPinImplicit, setRoundPinImplicit] = useState(false)
  const [session, setSession] = useState<DemoSession | null>(null)
  const [error, setError] = useState<string | null>(null)
  const [liveEvidenceConnected, setLiveEvidenceConnected] = useState(true)
  // How many events the play-by-play never got to show. The server reports this
  // on the first event of a resume it had to serve past its retention floor, and
  // the play-by-play would otherwise render the hole with no sign of it.
  const [missedCalls, setMissedCalls] = useState(0)
  const [armStatus, setArmStatusLine] = useState('Verifying the sealed start state…')
  // When the arming line last changed, for its timer: an arm can wait over a minute (an Aurora
  // writer resuming, a cold Round 4 Prepare), and a line that never moves reads as a hang. Set
  // where the line is, never in render; a repeated line keeps its timer.
  const [armStatusSince, setArmStatusSince] = useState(() => Date.now())
  const armStatusRef = useRef(armStatus)
  const setArmStatus = useCallback((line: string) => {
    if (armStatusRef.current !== line) {
      armStatusRef.current = line
      setArmStatusSince(Date.now())
    }
    setArmStatusLine(line)
  }, [])
  const [armLanes, setArmLanes] = useState<ArmLaneLine[]>([])
  const [activeBout, setActiveBout] = useState<BoutStatus | null>(null)
  const [boutBoard, setBoutBoard] = useState<AllBoutStatus | null>(null)
  const [boutBoardFresh, setBoutBoardFresh] = useState(false)
  const boutBoardRequestSequence = useRef(0)
  const boutBoardAppliedSequence = useRef(0)
  const boutBoardApplied = useRef<AllBoutStatus | null>(null)
  const [sound, setSound] = useState(initialProgress.sound)
  const [titleMusicPlaying, setTitleMusicPlaying] = useState(false)
  const [scorecard, setScorecard] = useState<ScorecardEntry[]>(loadScorecard)
  const recordProof = useCallback((snapshot: DemoSession) => {
    const entry = scorecardEntry(snapshot)
    if (!entry) return
    setScorecard((current) => [
      ...current.filter((candidate) => candidate.session_id !== entry.session_id),
      entry,
    ])
  }, [])
  const [commentaryOpen, setCommentaryOpen] = useState(true)
  const [roundFiveCleanupPending, setRoundFiveCleanupPending] = useState(false)
  const [armCancelPending, setArmCancelPending] = useState(false)
  const [sessionRestorePending, setSessionRestorePending] = useState(Boolean(initialActiveSession))
  const [sessionRestoreError, setSessionRestoreError] = useState<string | null>(null)
  const sessionRef = useRef<DemoSession | null>(null)
  const stageRef = useRef<Stage>(stage)
  const resumeStageRef = useRef<Stage>(initialActiveSession?.resumeStage ?? stage)
  const audioUnlockedRef = useRef(false)
  const titleMusicActiveRef = useRef(false)
  const transitionRef = useRef(0)
  const ringPendingRef = useRef(false)
  const prepareTransitionRef = useRef<number | null>(null)
  /* reconcileRunStart polls on a bare timer rather than inside an effect, so it
     has no cleanup of its own and would otherwise keep reading the session for
     up to twelve seconds after the app that started it is gone. */
  const mountedRef = useRef(true)
  // The token an unbroken run of browser history moves started from, and the token after the
  // latest one. Any other bump ends the run for good.
  const historyRunRef = useRef<{ from: number; to: number } | null>(null)
  const roundChangesRef = useRef(0)
  const [ringBlocked, setRingBlocked] = useState(false)

  const navigate = useCallback((
    nextStage: Stage,
    nextScene: SetupScene,
    mode: HistoryMode = 'push',
  ) => {
    writeBrowserView({ stage: nextStage, setupScene: nextScene }, mode)
    // Synchronously, so a continuation resuming before the render reads where the
    // operator is now (`mayContinuePrepare()` in runPrepareFight).
    stageRef.current = nextStage
    setStage(nextStage)
    setSetupScene(nextScene)
  }, [])

  /* The one mute setter, shared by the fight card and every arena screen, so
     "sound" means the same thing wherever it is pressed and persists the same
     way -- saveSetupProgress below is keyed on the flag, not on the control.
     Stable identity, so toggling re-renders the arena without ever giving
     React a reason to remount it. */
  const toggleSound = useCallback(() => setSound((current) => !current), [])

  const recommendation = useMemo(
    () => recommend(catalog, competitor, corners, primary),
    [catalog, competitor, corners, primary],
  )
  const selectedRoundId = roundOverride ?? recommendation.round_id
  const roundStatuses = boutBoard?.rounds ?? null
  const ringStatus = roundStatuses?.[selectedRoundId] ?? null
  const selectedCompetitor = catalog.competitors.find((item) => item.id === competitor) ?? FALLBACK_CATALOG.competitors[0]
  // Round 4's two destinations, Lakebase and this matchup's Aurora or RDS, stay awake while the
  // app is on screen, so Prepare never waits for a paused Aurora: that was 12 s of a 23 s
  // Prepare, and a Prepare right after "Next round" leaves no time to wake it (2026-09-29).
  // Once a minute, inside Aurora's five idle minutes, and never from a hidden tab. Only a head
  // start: nothing waits on it, both integrations stay parked, and nothing touches another
  // round's databases (Round 1's Aurora waking is its race).
  const [pageVisible, setPageVisible] = useState(() => document.visibilityState !== 'hidden')
  useEffect(() => {
    const onVisibility = () => setPageVisible(document.visibilityState !== 'hidden')
    document.addEventListener('visibilitychange', onVisibility)
    return () => document.removeEventListener('visibilitychange', onVisibility)
  }, [])
  const wakingRoundFour = !uiReview && pageVisible
  useEffect(() => {
    if (!wakingRoundFour) return
    const wake = () => {
      api.wakeRoundFour(competitor).catch(() => undefined)
    }
    wake()
    const timer = window.setInterval(wake, 60_000)
    return () => window.clearInterval(timer)
  }, [wakingRoundFour, competitor])
  const currentRoundIndex = session
    ? catalog.rounds.findIndex((round) => round.id === session.round.id)
    : -1
  const nextRound = currentRoundIndex >= 0
    ? catalog.rounds.find((round, index) => (
        index > currentRoundIndex
        && round.competitors.includes(session?.competitor.id ?? competitor)
        && round.availability === 'ready'
        && (uiReview || roundStatuses?.[round.id]?.can_start === true)
      ))
    : undefined
  const selectedPersonas = [primary, ...secondary]
    .map((id) => catalog.personas.find((persona) => persona.id === id))
    .filter((persona): persona is NonNullable<typeof persona> => Boolean(persona))
  const activePersonas = session
    ? [session.primary_persona.id, ...session.secondary_personas.map((persona) => persona.id)]
      .map((id) => catalog.personas.find((persona) => persona.id === id))
      .filter((persona): persona is NonNullable<typeof persona> => Boolean(persona))
    : selectedPersonas
  const sessionId = session?.id
  const terminalCommentary = session?.state === 'verified'
    && session.round.id === 'survive_connection_spike'

  useEffect(() => {
    sessionRef.current = session
  }, [session])

  useEffect(() => {
    if (!terminalCommentary) return
    let active = true
    queueMicrotask(() => {
      if (active) setCommentaryOpen(true)
    })
    return () => { active = false }
  }, [terminalCommentary, sessionId])

  useEffect(() => {
    stageRef.current = stage
    if (requiresSession(stage)) resumeStageRef.current = stage
  }, [stage])

  useEffect(() => {
    if (uiReview || sessionRestorePending) return
    if (session && (requiresSession(stage) || stage === 'title')) {
      saveActiveSessionPointer({
        id: session.id,
        stage,
        resumeStage: stage === 'title' ? resumeStageRef.current : stage,
      })
      return
    }
    saveActiveSessionPointer(null)
  }, [session, sessionRestorePending, stage, uiReview])

  /* `sound` is deliberately not a dependency here, and not part of the guard.
   * Leaving the title screen stops the attract loop; muting does not, because
   * a restart would drop it back to bar one. The title screen's own Music
   * button still stops it outright -- that button IS a transport control, and
   * it calls stopOriginalTitleTheme itself. */
  useEffect(() => {
    if (stage !== 'title') {
      stopOriginalTitleTheme()
      titleMusicActiveRef.current = false
      queueMicrotask(() => setTitleMusicPlaying(false))
      return
    }
    if (audioUnlockedRef.current && !titleMusicActiveRef.current) {
      let active = true
      const started = startOriginalTitleTheme()
      if (started) titleMusicActiveRef.current = true
      queueMicrotask(() => {
        if (active) setTitleMusicPlaying((current) => started || current)
      })
      return () => {
        active = false
        stopOriginalTitleTheme()
        titleMusicActiveRef.current = false
      }
    }
    return () => {
      stopOriginalTitleTheme()
      titleMusicActiveRef.current = false
    }
  }, [stage])

  /* Sound is a MUTE, not a transport control.
   *
   * It used to be both, and that is the bug this replaces: turning sound off
   * mid-bout stopped the round cue outright, and turning it back on could only
   * ever restart it from bar one, because the cues are start/stop with no
   * seek. A presenter muting to take a question lost their place in the score.
   *
   * Now the flag only moves a master gain, on a 40 ms ramp down and a 100 ms
   * ramp back. The cue underneath keeps running and keeps its position, so
   * unmuting resumes wherever the music actually got to. It cannot stop or
   * restart anything, which is precisely the property that matters over a live
   * bout. What sound still gates is STARTING audio -- the one-shot blips, and
   * whether ring() opens a cue at all -- so "sound off" remains a promise that
   * the app makes no noise. */
  useEffect(() => {
    setOriginalTitleThemeMuted(!sound)
    setOriginalRoundThemeMuted(!sound)
    setOriginalCreditsThemeMuted(!sound)
  }, [sound])

  useEffect(() => {
    const laneFailed = session?.lanes.lakebase.state === 'failed'
      || session?.lanes.competitor.state === 'failed'
    const roundFinished = session?.state === 'verified'
      || session?.state === 'towelled'
      || session?.state === 'failed'
    // `sound` is deliberately absent: a mute must not end the cue.
    if (stage !== 'proof' || !liveEvidenceConnected || laneFailed || roundFinished || session?.towel) {
      stopOriginalRoundTheme()
    }
  }, [stage, liveEvidenceConnected, session?.state, session?.towel, session?.lanes.lakebase.state, session?.lanes.competitor.state])

  useEffect(() => {
    // StrictMode re-runs this setup after a simulated unmount; Prepare needs it true again.
    mountedRef.current = true
    return () => {
      mountedRef.current = false
      transitionRef.current += 1
      stopOriginalRoundTheme()
      stopOriginalTitleTheme()
    }
  }, [])

  /* What the credits roll needs, assembled once for the two screens that can
     open it. See credits-entry.tsx; the roll reads all of this and writes none
     of it, and opening it changes no stage, session or audio state. */
  const credits = useMemo<CreditsEntry>(() => ({
    competitors: catalog.competitors,
    scorecard,
    sound,
    /* Only a running bout, not merely "a session exists". A verified, towelled
       or failed session is finished; the standing note and the suppressed bell
       are about an in-flight measurement. Not qualified by stage, because the
       title screen is one of the two ways in and a round can still be running
       underneath it -- the operator can leave the arena without cancelling. */
    boutInFlight: session?.state === 'running',
  }), [catalog.competitors, scorecard, session?.state, sound])

  useEffect(() => {
    writeBrowserView(
      { stage: initialProgress.stage, setupScene: initialProgress.setupScene },
      'replace',
    )
    const onPopState = (event: PopStateEvent) => {
      const requested = readBrowserView(event.state)
      if (!requested) return
      const before = transitionRef.current
      transitionRef.current += 1
      const run = historyRunRef.current
      historyRunRef.current = {
        from: run !== null && run.to === before ? run.from : before,
        to: transitionRef.current,
      }
      const view = requiresSession(requested.stage) && !sessionRef.current
        ? { stage: 'setup' as const, setupScene: 'card' as const }
        : requested
      if (view !== requested) writeBrowserView(view, 'replace')
      stageRef.current = view.stage
      setStage(view.stage)
      setSetupScene(view.setupScene)
    }
    window.addEventListener('popstate', onPopState)
    return () => window.removeEventListener('popstate', onPopState)
  }, [initialProgress])

  useEffect(() => {
    if (!initialActiveSession || uiReview) return
    let active = true
    let retryTimer: number | undefined
    let attempts = 0
    const restore = () => {
      attempts += 1
      api.getSession(initialActiveSession.id)
        .then((incoming) => {
          if (!active) return
          if (incoming.state === 'draft') {
            saveActiveSessionPointer(null)
            setSessionRestorePending(false)
            setError(null)
            navigate('setup', 'card', 'replace')
            return
          }
          sessionRef.current = incoming
          resumeStageRef.current = initialActiveSession.resumeStage
          setCompetitor(incoming.competitor.id)
          setCorners([...incoming.corners])
          setPrimary(incoming.primary_persona.id)
          setSecondary(incoming.secondary_personas.map((persona) => persona.id))
          setRoundOverride(incoming.round.id)
          setRoundPinImplicit(false)
          setCommentaryOpen(true)
          setSession(incoming)
          setSessionRestoreError(null)
          setError(null)
          const restoredStage = initialActiveSession.stage === 'title'
            ? 'title'
            : sessionStage(incoming, initialActiveSession.resumeStage)
          navigate(restoredStage, 'card', 'replace')
          recordProof(incoming)
          setSessionRestorePending(false)
        })
        .catch((cause) => {
          if (!active) return
          if (cause instanceof ApiError && cause.status === 404) {
            saveActiveSessionPointer(null)
            setSessionRestorePending(false)
            setError(null)
            if (initialActiveSession.stage !== 'title') navigate('setup', 'card', 'replace')
            return
          }
          if (attempts >= SESSION_RESTORE_ATTEMPTS) {
            setSessionRestoreError(
              'The saved bout could not be restored after four attempts. No new bout was started.',
            )
            return
          }
          setError('Reconnecting to the saved bout…')
          retryTimer = window.setTimeout(restore, SESSION_RESTORE_INTERVAL_MS)
        })
    }
    restore()
    return () => {
      active = false
      if (retryTimer !== undefined) window.clearTimeout(retryTimer)
    }
  }, [initialActiveSession, navigate, recordProof, uiReview])

  useEffect(() => {
    saveSetupProgress({
      stage,
      setupScene,
      competitor,
      corners,
      primary,
      secondary,
      roundOverride,
      sound,
    })
  }, [stage, setupScene, competitor, corners, primary, secondary, roundOverride, sound])

  useEffect(() => {
    saveScorecard(scorecard)
  }, [scorecard])

  const refreshBoutBoard = useCallback(async (): Promise<BoutBoardRefresh> => {
    const requestSequence = ++boutBoardRequestSequence.current
    try {
      const board = await api.allBoutStatuses()
      if (requestSequence >= boutBoardAppliedSequence.current) {
        boutBoardAppliedSequence.current = requestSequence
        boutBoardApplied.current = board
        setBoutBoard(board)
        setBoutBoardFresh(true)
        return { board, applied: true }
      }
      const authoritative = boutBoardApplied.current
      if (authoritative === null) {
        throw new Error('Discarded stale bout board without an authoritative state')
      }
      return { board: authoritative, applied: false }
    } catch (cause) {
      if (requestSequence >= boutBoardAppliedSequence.current) {
        boutBoardAppliedSequence.current = requestSequence
        setBoutBoardFresh(false)
      }
      throw cause
    }
  }, [])

  useEffect(() => {
    let active = true
    let inFlight = false
    let timer: number | undefined
    const schedule = (delay: number) => {
      if (!active) return
      if (timer !== undefined) window.clearTimeout(timer)
      timer = window.setTimeout(inspect, delay)
    }
    const inspect = () => {
      if (!active || inFlight) return
      inFlight = true
      api.catalog()
        .then((response) => {
          if (!active) return
          setCatalog(withBundledPortraits(response))
          // An installation offers its own cloud's competitors only. A remembered choice it
          // doesn't offer (an Aurora pick, on an Azure installation) becomes the first it does.
          setCompetitor((current) => (
            response.competitors.some((item) => item.id === current)
              ? current
              : response.competitors[0]?.id ?? current
          ))
          setApiStatus('online')
          schedule(30000)
        })
        .catch(() => {
          if (!active) return
          setApiStatus('offline')
          schedule(2500)
        })
        .finally(() => { inFlight = false })
    }
    const retryNow = () => {
      if (timer !== undefined) window.clearTimeout(timer)
      timer = undefined
      inspect()
    }
    inspect()
    window.addEventListener('online', retryNow)
    return () => {
      active = false
      window.removeEventListener('online', retryNow)
      if (timer !== undefined) window.clearTimeout(timer)
    }
  }, [])

  useEffect(() => {
    if (uiReview) return
    let active = true
    let inFlight = false
    let timer: number | undefined
    const inspect = () => {
      if (!active || inFlight) return
      inFlight = true
      refreshBoutBoard()
        .then((result) => {
          if (!active) return
          const blocked = Object.values(result.board.rounds).some((round) => !round.can_start)
          timer = window.setTimeout(
            inspect,
            blocked
              ? BOUT_BOARD_BLOCKED_POLL_MIN_MS
                + Math.random() * BOUT_BOARD_BLOCKED_POLL_JITTER_MS
              : BOUT_BOARD_READY_POLL_MIN_MS
                + Math.random() * BOUT_BOARD_READY_POLL_JITTER_MS,
          )
        })
        .catch(() => {
          if (!active) return
          // A failed observation is not evidence that six known states became
          // unknown. Keep the last board painted while retrying; clearing it
          // hides another viewer's active bout and makes a later tile press look
          // like the action that discovered it.
          timer = window.setTimeout(
            inspect,
            BOUT_BOARD_ERROR_RETRY_MIN_MS
              + Math.random() * BOUT_BOARD_ERROR_RETRY_JITTER_MS,
          )
        })
        .finally(() => { inFlight = false })
    }
    inspect()
    return () => {
      active = false
      if (timer !== undefined) window.clearTimeout(timer)
    }
  }, [refreshBoutBoard, uiReview])

  useEffect(() => {
    if (!sessionId || uiReview) return
    let lastSequence = 0
    let active = true
    queueMicrotask(() => {
      if (!active) return
      setMissedCalls(0)
      setLiveEvidenceConnected(true)
    })
    let streamInterrupted = false
    let reconciliation: Promise<void> | null = null
    let reconciliationTimer: number | undefined
    const scheduleReconciliation = () => {
      if (!active || !streamInterrupted || reconciliationTimer !== undefined) return
      reconciliationTimer = window.setTimeout(() => {
        reconciliationTimer = undefined
        reconcile()
      }, 2500)
    }
    const reconcile = () => {
      if (!active || reconciliation) return
      reconciliation = api.getSession(sessionId)
        .then((incoming) => {
          if (!active) return
          let accepted = false
          let reconciled = incoming
          setSession((current) => {
            if (!current) return current
            const selected = selectRound4Session(current, incoming)
            if (!selected || selected === current) return current
            accepted = true
            reconciled = selected
            sessionRef.current = reconciled
            return reconciled
          })
          queueMicrotask(() => {
            if (!active || !accepted) return
            const terminal = reconciled.state === 'verified'
              || reconciled.state === 'failed'
              || reconciled.state === 'towelled'
            if (terminal) {
              streamInterrupted = false
              setLiveEvidenceConnected(true)
              setError((current) => isStreamError(current) ? null : current)
            }
            recordProof(reconciled)
            if (
              (stageRef.current === 'matchup' || stageRef.current === 'ready')
              && reconciled.state === 'failed'
              && !reconciled.run_started_at
            ) {
              streamInterrupted = false
              sessionRef.current = null
              setSession(null)
              setError(reconciled.failure ?? 'The fight card could not be armed. No run started.')
              navigate('setup', 'card', 'replace')
            } else if (stageRef.current === 'matchup' && reconciled.state === 'armed') {
              navigate('ready', 'card', 'replace')
            } else if (
              (stageRef.current === 'matchup' || stageRef.current === 'ready')
              && (reconciled.state === 'running' || reconciled.run_started_at)
            ) {
              navigate('proof', 'card', 'replace')
            }
          })
        })
        .catch((cause) => {
          if (
            cause instanceof ApiError
            && cause.status === 404
            && active
            && sessionRef.current?.id === sessionId
          ) {
            streamInterrupted = false
            transitionRef.current += 1
            sessionRef.current = null
            setSession(null)
            setError(null)
            stopOriginalRoundTheme()
            navigate('setup', 'card', 'replace')
          }
        })
        .finally(() => {
          reconciliation = null
          scheduleReconciliation()
        })
    }
    const unsubscribe = subscribeToSession(
      sessionId,
      (event) => {
        if (event.sequence <= lastSequence) return
        const current = sessionRef.current
        const reconciliationResult = reconcileRunEventSession(current, event)
        const selected = reconciliationResult.session
        lastSequence = event.sequence
        if (!reconciliationResult.accepted) {
          reconcile()
          return
        }
        if (selected) {
          sessionRef.current = selected
          setSession(selected)
        }
        // Counted before the dedup would hide it and before anything else runs:
        // this arrives on the first event of a resume the server had to serve
        // past its retention floor, and it is the only notice there will be.
        // Accumulated rather than replaced, because a long bout can resume
        // across a hole more than once.
        if (typeof event.gap_before === 'number' && event.gap_before > 0) {
          const missed = event.gap_before
          setMissedCalls((current) => current + missed)
          // A visible gap is also a state-consistency fault. The first retained
          // event may be incremental and cannot reconstruct a terminal event
          // that was evicted, so reconcile from the authoritative snapshot even
          // though the replacement SSE connection itself is healthy.
          reconcile()
        }
        streamInterrupted = false
        setLiveEvidenceConnected(true)
        if (reconciliationTimer !== undefined) {
          window.clearTimeout(reconciliationTimer)
          reconciliationTimer = undefined
        }
        setError((current) => isStreamError(current) ? null : current)
        if (event.event === 'arm_started') {
          setArmStatus('Verifying the sealed start state…')
          setArmLanes([])
        }
        if (event.event === 'arm_waiting') {
          const { lane_id: laneId, lane_name: laneName, lane_status: laneStatus } = event.payload
          if (laneId && laneName && laneStatus) {
            const since = Date.now()
            setArmLanes((current) => withArmLane(current, { id: laneId, name: laneName, status: laneStatus, since }))
          } else {
            setArmStatus(armWaitingCopy(event.payload.status))
          }
        }
        if (event.event === 'session_failed') {
          setError(event.payload.message)
          if (stageRef.current === 'matchup' || stageRef.current === 'ready') {
            navigate(event.payload.session.run_started_at ? 'proof' : 'setup', 'card', 'replace')
          }
        }
        if (event.event === 'session_cancelled') {
          transitionRef.current += 1
          setSession(null)
          setError(null)
          setArmCancelPending(false)
          navigate('setup', 'card', 'replace')
          return
        }
        if (event.event === 'redo_failed') setError(event.payload.message)
        // Next can close this stream as soon as a towel freezes the clocks.
        // Refresh the same row on settlement; Round 5 settles on cleanup_update.
        if (
          event.event === 'run_finished' || event.event === 'towel_started'
          || event.event === 'towel_update' || event.event === 'towel_finished'
          || (event.event === 'cleanup_update' && event.payload.session.towel)
        ) {
          recordProof(event.payload.session)
        }
        if (event.event === 'cooldown_ready') {
          setScorecard((current) => current.map((entry) => (
            entry.session_id === sessionId ? withCooldown(entry, event.payload.cooldown) : entry
          )))
        }
        if (event.event === 'armed' && stageRef.current === 'matchup') {
          navigate('ready', 'card', 'replace')
        }
        if (
          (event.event === 'run_started' || event.event === 'run_finished')
          && (stageRef.current === 'matchup' || stageRef.current === 'ready')
        ) {
          navigate('proof', 'card', 'replace')
        }
        if (
          event.event === 'lane_update'
          && event.payload.session?.state === 'running'
          && stageRef.current === 'ready'
        ) {
          navigate('proof', 'card', 'replace')
        }
      },
      (failure) => {
        streamInterrupted = true
        setLiveEvidenceConnected(false)
        const message = failure.permanent ? STREAM_FAILURE_ERROR : STREAM_INTERRUPTION_ERROR
        setError((current) => isStreamError(current) || current === null ? message : current)
        reconcile()
      },
      () => {
        streamInterrupted = false
        setLiveEvidenceConnected(true)
        if (reconciliationTimer !== undefined) {
          window.clearTimeout(reconciliationTimer)
          reconciliationTimer = undefined
        }
        setError((current) => isStreamError(current) ? null : current)
      },
    )
    return () => {
      active = false
      if (reconciliationTimer !== undefined) window.clearTimeout(reconciliationTimer)
      unsubscribe()
    }
  }, [sessionId, uiReview, navigate, recordProof, setArmStatus])

  function changePrimary(id: PersonaId) {
    if (sound) playCursor()
    if (id !== primary) releaseImplicitRoundPin(recommend(catalog, competitor, corners, id).round_id)
    setPrimary(id)
    setSecondary((current) => current.filter((candidate) => candidate !== id))
  }

  function toggleSecondary(id: PersonaId) {
    if (id === primary) return
    if (sound) playCursor()
    setSecondary((current) => {
      if (current.includes(id)) return current.filter((candidate) => candidate !== id)
      if (current.length >= 2) return current
      return [...current, id]
    })
  }

  function toggleCorner(corner: CustomerCorner) {
    if (sound) playCursor()
    // The last priority cannot be switched off, so only a real change lets go of the pin.
    if (!corners.includes(corner) || corners.length > 1) {
      releaseImplicitRoundPin(recommendation.round_id)
    }
    setCorners((current) => {
      if (!current.includes(corner)) {
        return catalog.corners.filter((candidate) => current.includes(candidate) || candidate === corner)
      }
      return current.length === 1 ? current : current.filter((candidate) => candidate !== corner)
    })
  }

  function changeSetupScene(next: SetupScene) {
    if (sound) playConfirm()
    // Leaving the scene abandons whatever Prepare was still doing for it.
    transitionRef.current += 1
    navigate('setup', next)
  }

  function startGame() {
    if (sound) audioUnlockedRef.current = true
    const titleWasPlaying = stopOriginalTitleTheme()
    titleMusicActiveRef.current = false
    setTitleMusicPlaying(false)
    if (sound) playStart(titleWasPlaying ? 140 : 0)
    if (session) {
      const resumedStage = sessionStage(session, resumeStageRef.current)
      if (resumedStage === 'proof' && session.state === 'running') {
        // Unconditional: the cue opens silent when sound is off, so switching
        // sound on mid-bout finds it already in place at the right bar.
        startOriginalRoundTheme(session.round.id)
      }
      navigate(resumedStage, 'card')
      return
    }
    navigate('setup', 'opponent')
  }

  function toggleTitleMusic() {
    if (titleMusicPlaying) {
      stopOriginalTitleTheme()
      titleMusicActiveRef.current = false
      setTitleMusicPlaying(false)
      setSound(false)
      return
    }
    audioUnlockedRef.current = true
    if (!sound) setSound(true)
    // Clear the mute before the start rather than one effect later, so the
    // attract loop opens at full level instead of ramping up out of silence.
    setOriginalTitleThemeMuted(false)
    if (startOriginalTitleTheme()) {
      titleMusicActiveRef.current = true
      setTitleMusicPlaying(true)
    }
  }

  async function prepareFight(selection: FightSelection) {
    // transitionRef only discards a stale continuation; it does not stop a second
    // click from creating a second session. This ref is the actual mutex, held
    // only while its own transition is current, so leaving the scene frees it.
    const holder = prepareTransitionRef.current
    if (sessionRestorePending || (holder !== null && holder === transitionRef.current)) return
    // Taken at the click, so a Back pressed during the board read below wins.
    const transition = ++transitionRef.current
    prepareTransitionRef.current = transition
    try {
      await runPrepareFight(selection, transition)
    } finally {
      if (prepareTransitionRef.current === transition) prepareTransitionRef.current = null
    }
  }

  async function runPrepareFight(selection: FightSelection, transition: number) {
    const selectionRecommendation = recommend(
      catalog,
      selection.competitor,
      selection.corners,
      selection.primary,
    )
    const selectionRoundId = selection.roundOverride ?? selectionRecommendation.round_id
    if (!uiReview) {
      let selectionRingStatus: FightCardRoundStatus | null
      try {
        const result = await refreshBoutBoard()
        selectionRingStatus = result.board.rounds[selectionRoundId]
      } catch {
        if (transition !== transitionRef.current) return
        setError('Round status could not be refreshed. Prepare stays locked until the board answers.')
        return
      }
      if (transition !== transitionRef.current) return
      if (!roundCanStart(selectionRingStatus)) {
        setError(roundBoardMessage(selectionRoundId, selectionRingStatus, selection.competitor))
        return
      }
    }
    const selectionRound = catalog.rounds.find((round) => round.id === selectionRoundId)!
    const selectedRecommendation: LocalRecommendation = {
      ...selectionRecommendation,
      round_id: selectionRoundId,
      metric: metricForCorners(selectionRound, selection.corners),
      // The headline alone: this rides into the arena and onto the receipt, and
      // only ever describes a round that was allowed to start.
      reason: selectedRoundWhy(selectionRound, selectionRecommendation).headline,
    }
    setError(null)
    setActiveBout(null)
    setArmCancelPending(false)
    setArmStatus('Verifying the sealed start state…')
    setArmLanes([])
    if (uiReview) {
      setCommentaryOpen(true)
      setSession(buildReviewSession(
        catalog,
        selection.competitor,
        selection.corners,
        selection.primary,
        selection.secondary,
        selectionRoundId,
        selectedRecommendation,
      ))
      navigate('matchup', 'card')
      await wait(reducedMotion ? 0 : 1100)
      if (transition === transitionRef.current) navigate('ready', 'card', 'replace')
      return
    }
    let created: DemoSession | null = null
    // Whether this Prepare's continuation may still act: nothing newer has started, or only
    // browser history has moved since it began and has brought the operator back to this
    // same session's Matchup.
    const mayContinuePrepare = () => mountedRef.current && (
      transition === transitionRef.current
      || (created !== null
        && historyRunRef.current?.from === transition
        && historyRunRef.current.to === transitionRef.current
        && sessionRef.current?.id === created.id
        && stageRef.current === 'matchup')
    )
    try {
      created = await api.createSession({
        competitor: selection.competitor,
        primary_persona: selection.primary,
        secondary_personas: selection.secondary,
        corners: selection.corners,
        round_id: selection.roundOverride,
      })
      // An abandoned Prepare leaves its DRAFT unadopted and unarmed on the server.
      if (transition !== transitionRef.current) return
      sessionRef.current = created
      setCommentaryOpen(true)
      setSession(created)
      navigate('matchup', 'card')
      await wait(reducedMotion ? 0 : 1100)
      if (!mayContinuePrepare()) return
      const armed = await api.armSession(created.id)
      if (!mayContinuePrepare()) return
      setSession((current) => selectRound4Session(current, armed))
      if (armed.state === 'armed') navigate('ready', 'card', 'replace')
    } catch (cause) {
      if (
        cause instanceof ApiError
        && cause.status === 409
        && cause.message.includes('ROUND 5 NOT STARTABLE')
      ) {
        const mayContinue = mayContinuePrepare()
        // Once Back frees Prepare, a newer card may own the session pointer.
        if (created !== null && sessionRef.current?.id === created.id) {
          sessionRef.current = null
          saveActiveSessionPointer(null)
        }
        if (!mountedRef.current) return
        setSession((current) => current?.id === created?.id ? null : current)
        if (!mayContinue) return
        navigate('setup', 'card', 'replace')
        const refusedAt = transitionRef.current
        const roundChangesAt = roundChangesRef.current
        // The message is about this round, so another round chosen meanwhile silences it.
        const stillCurrent = () => (
          mountedRef.current
          && transitionRef.current === refusedAt
          && roundChangesRef.current === roundChangesAt
        )
        try {
          const result = await refreshBoutBoard()
          if (!stillCurrent()) return
          setError(roundBoardMessage(
            selectionRoundId,
            result.board.rounds[selectionRoundId],
            selection.competitor,
          ))
        } catch {
          if (!stillCurrent()) return
          setError(
            'Round 5 is resetting and will reopen automatically. Other rounds remain available.',
          )
        }
        return
      }
      if (!mayContinuePrepare()) return
      if (cause instanceof ApiError && cause.status === 409 && cause.message.includes('BOUT IN PROGRESS')) {
        // Keep the server's refusal verbatim. It names the round, the phase and,
        // when a towel's cleanup is what is holding the ring, why. Substituting
        // fixed copy here is what left the server log as the only place an
        // operator could find out which round was wedged.
        setArmStatus(cause.message)
        try {
          setActiveBout(await api.boutStatus(selectionRoundId))
        } catch {
          setActiveBout(null)
        }
        return
      }
      if (created && cause instanceof ApiError && cause.status === 0) {
        try {
          const recovered = await api.getSession(created.id)
          if (!mayContinuePrepare()) return
          // The stream may already have delivered a newer snapshot than this read.
          const selected = selectRound4Session(sessionRef.current, recovered) ?? recovered
          sessionRef.current = selected
          setSession(selected)
          if (selected.state !== 'draft') {
            if (selected.state === 'failed' && !selected.run_started_at) {
              setError(selected.failure ?? cause.message)
              setSession(null)
              navigate('setup', 'card', 'replace')
            } else {
              navigate(sessionStage(selected), 'card', 'replace')
            }
            return
          }
        } catch {
          // The normal setup error below remains actionable when reconciliation is unavailable.
        }
        if (!mayContinuePrepare()) return
      }
      sessionRef.current = null
      setSession(null)
      navigate('setup', 'card', 'replace')
      setError(cause instanceof Error ? cause.message : 'The fight card could not be prepared.')
    }
  }

  function prepare() {
    return prepareFight({ competitor, corners, primary, secondary, roundOverride })
  }

  function changeRoundOverride(id: RoundId | null, recommended: RoundId = recommendation.round_id) {
    const nextRoundId = id ?? recommended
    if (nextRoundId !== selectedRoundId) {
      roundChangesRef.current += 1
      // The last press's reason is about the round it was pressed for. Kept, it sits
      // in the pinned bar over the new round's PREPARE and reads as being about it.
      setError(null)
    }
    setRoundPinImplicit(false)
    setRoundOverride(id)
  }

  // The lead voice or the priorities changed: a pin that rolling the opponent made
  // (`roundPinImplicit`) lets go, and the card follows what the new choice recommends.
  // `recommended` is that new recommendation, since this runs before the state update.
  function releaseImplicitRoundPin(recommended: RoundId) {
    if (roundPinImplicit) changeRoundOverride(null, recommended)
  }

  function ringAgain() {
    if (!session || isRoundFive(session) || session.cooldown?.state !== 'ready') return
    const exactSelection: FightSelection = {
      competitor: session.competitor.id,
      corners: [...session.corners],
      primary: session.primary_persona.id,
      secondary: session.secondary_personas.map((persona) => persona.id),
      roundOverride: session.round.id,
    }
    setCompetitor(exactSelection.competitor)
    setCorners(exactSelection.corners)
    setPrimary(exactSelection.primary)
    setSecondary(exactSelection.secondary)
    setRoundOverride(exactSelection.roundOverride)
    setRoundPinImplicit(false)
    return prepareFight(exactSelection)
  }

  async function inspectActiveBout(): Promise<BoutStatus | null> {
    try {
      const current = await api.boutStatus(session?.round.id ?? selectedRoundId)
      setActiveBout(current)
      return current
    } catch {
      return activeBout
    }
  }

  function leaveBlockedMatchup() {
    transitionRef.current += 1
    setSession(null)
    setError(null)
    navigate('setup', 'card', 'replace')
  }

  async function cancelCheckingFight() {
    if (
      !session
      || session.state !== 'checking'
      || session.round.id !== 'wake_idle_app'
      || armCancelPending
    ) return
    transitionRef.current += 1
    setArmCancelPending(true)
    setError(null)
    try {
      await api.cancelArm(session.id)
      setSession(null)
      setArmStatus('Verifying the sealed start state…')
      navigate('setup', 'card', 'replace')
    } catch (cause) {
      setError(cause instanceof Error ? cause.message : 'The start-state check could not be cancelled.')
    } finally {
      setArmCancelPending(false)
    }
  }

  /** "Change the matchup": release an armed card before its bell, in any round. */
  async function cancelArmedFightCard() {
    if (
      !session
      || session.state !== 'armed'
      || armCancelPending
      || ringPendingRef.current
    ) return
    transitionRef.current += 1
    setArmCancelPending(true)
    setError(null)
    try {
      await api.cancelArm(session.id)
      sessionRef.current = null
      saveActiveSessionPointer(null)
      setSession(null)
      navigate('setup', 'card', 'replace')
    } catch (cause) {
      setError(cause instanceof Error ? cause.message : 'The fight card could not be released.')
    } finally {
      setArmCancelPending(false)
    }
  }

  function releaseRing() {
    ringPendingRef.current = false
    setRingBlocked(false)
  }

  /**
   * Called only after a bell request aborted client-side while the ring still reads
   * ARMED. The run may be preparing, so the control stays locked until the server
   * shows a run or a terminal state.
   */
  async function reconcileRunStart(sessionId: string) {
    for (let attempt = 0; attempt < RUN_START_RECONCILE_ATTEMPTS; attempt += 1) {
      await wait(RUN_START_RECONCILE_INTERVAL_MS)
      // Nothing left to unlock or report once the app is gone.
      if (!mountedRef.current) return
      if (sessionRef.current && sessionRef.current.id !== sessionId) {
        releaseRing()
        return
      }
      let latest: DemoSession
      try {
        latest = await api.getSession(sessionId)
      } catch {
        continue
      }
      sessionRef.current = latest
      setSession((current) => selectRound4Session(current, latest))
      if (latest.state === 'running' || latest.run_started_at) {
        // The bell is now confirmed to have landed, so this is the authoritative
        // point to sound the cue -- the aborted press produced none.
        if (sound) playOriginalBell()
        startOriginalRoundTheme(latest.round.id)
        setError(null)
        navigate('proof', 'card', 'replace')
        releaseRing()
        return
      }
      if (latest.state !== 'armed') {
        stopOriginalRoundTheme()
        setError(latest.failure ?? RUN_START_NOT_STARTED_ERROR)
        releaseRing()
        return
      }
    }
    stopOriginalRoundTheme()
    setError(RUN_START_NOT_STARTED_ERROR)
    releaseRing()
  }

  async function ring() {
    if (!session || (!uiReview && session.state !== 'armed')) return
    // Absorbed, and unchanged by this fix. Nothing is reported from here because
    // nothing can be: `ringBlocked` is set below in the same discrete event as
    // the press that got here first, so by the time a second press could reach
    // this line the screen is already saying a bell is in flight. See the notice
    // in <Ready> for what a double-tapper actually reads.
    if (ringPendingRef.current) return
    ringPendingRef.current = true
    setRingBlocked(true)
    let reconciling = false
    try {
      setError(null)
      // The audible bell cue and the round theme play only on an accepted,
      // authoritative server bell -- the moment `/run` is confirmed and a real
      // server T0 exists. A rejected or never-landed `/run` must produce no bell
      // cue, so nothing sounds on the press itself. The theme is idempotent and
      // still resumes for a presenter who unmutes mid-bout; it just starts from a
      // confirmed run rather than from the tap.
      const playAcceptedBellCue = () => {
        if (sound) playOriginalBell()
        startOriginalRoundTheme(session.round.id)
      }
      if (uiReview) {
        playAcceptedBellCue()
        navigate('proof', 'card')
        return
      }
      try {
        const running = await api.runSession(session.id)
        playAcceptedBellCue()
        setSession((current) => selectRound4Session(current, running))
        navigate('proof', 'card')
      } catch (cause) {
        // status 0 is an abort or a dead socket: the request may still have landed.
        const unresolvedByClient = cause instanceof ApiError && cause.status === 0
        try {
          const recovered = await api.getSession(session.id)
          sessionRef.current = recovered
          setSession((current) => selectRound4Session(current, recovered))
          if (recovered.state === 'running' || recovered.run_started_at) {
            // The bell landed despite the client-side abort: the run is real, so
            // the cue is honest here.
            playAcceptedBellCue()
            navigate('proof', 'card', 'replace')
            return
          }
          if (unresolvedByClient && recovered.state === 'armed') {
            reconciling = true
            setError(RUN_START_UNCONFIRMED_ERROR)
            void reconcileRunStart(session.id)
            return
          }
        } catch {
          // Preserve the original mutation error if the read-back is also unavailable.
        }
        // No cue was started on this rejected/failed path, so there is nothing to
        // stop; report the failure only.
        setError(cause instanceof Error ? cause.message : 'The run did not start. No result was recorded.')
      }
    } finally {
      if (!reconciling) releaseRing()
    }
  }

  function continueAfterProof() {
    if (!session || (
      session.state !== 'verified'
      && session.state !== 'towelled'
      && session.state !== 'failed'
    ) || !proofNavigationAllowsExit(session)) return
    const completed = session
    // Between-screen navigation abandons an in-flight "Ring again" Prepare.
    transitionRef.current += 1
    setError(null)
    if (isRoundSix(completed) && completed.state === 'verified') {
      navigate('finale', 'card')
      return
    }
    sessionRef.current = null
    setSession(null)
    setCompetitor(completed.competitor.id)
    setCorners([...completed.corners])
    setPrimary(completed.primary_persona.id)
    setSecondary(completed.secondary_personas.map((persona) => persona.id))
    setRoundOverride(nextRound?.id ?? completed.round.id)
    setRoundPinImplicit(false)
    navigate('setup', 'card')
  }

  function leaveFinale() {
    const completed = session
    sessionRef.current = null
    setSession(null)
    setError(null)
    if (completed) {
      setCompetitor(completed.competitor.id)
      setCorners([...completed.corners])
      setPrimary(completed.primary_persona.id)
      setSecondary(completed.secondary_personas.map((persona) => persona.id))
      setRoundOverride(completed.round.id)
      setRoundPinImplicit(false)
    }
    navigate('setup', 'card')
  }

  async function redoAfterProof() {
    const failedOwnedArtifactRound = session?.state === 'failed'
      && (session.round.id === 'make_schema_change_safely' || session.round.id === 'recover_deleted_order')
    const genericRedoAllowed = session?.round.redo?.policy === 'show'
      || session?.round.redo?.policy === 'optional'
    if (!session || (!failedOwnedArtifactRound && (session.state !== 'verified' || !genericRedoAllowed))) return
    setError(null)
    if ((!session.cooldown || session.cooldown.state === 'failed') && !uiReview) {
      try {
        const latest = await api.startReset(session.id)
        setSession((current) => selectRound4Session(current, latest))
        if (!latest.cooldown) {
          setError('The re-do clocks could not be started. Try RE-DO ROUND again.')
          return
        }
      } catch (cause) {
        setError(cause instanceof Error ? cause.message : 'The re-do clocks could not be started.')
        return
      }
    }
    navigate('between', 'card')
  }

  async function retryCleanup() {
    if (!session || session.cooldown?.state !== 'failed') return
    setError(null)
    try {
      const latest = await api.startReset(session.id)
      setSession((current) => selectRound4Session(current, latest))
    } catch (cause) {
      setError(cause instanceof Error ? cause.message : 'Cleanup could not be retried.')
    }
  }

  async function retryRoundFiveCleanup() {
    if (
      !session
      || !isRoundFive(session)
      || session.round5_setup?.cleanup_retryable !== true
      || roundFiveCleanupPending
    ) return
    const sessionId = session.id
    setRoundFiveCleanupPending(true)
    setError(null)
    try {
      const latest = await api.retryCleanup(sessionId)
      setSession((current) => selectRound4Session(current, latest))
    } catch {
      try {
        const latest = await api.getSession(sessionId)
        setSession((current) => selectRound4Session(current, latest))
        if (latest.round5_setup?.cleanup_retryable === true) {
          setError('Cleanup retry was not confirmed. Use Retry Cleanup to try again.')
        }
      } catch {
        setError('Cleanup status could not be refreshed. Use Retry Cleanup after live updates reconnect.')
      }
    } finally {
      setRoundFiveCleanupPending(false)
    }
  }

  async function throwInTowel() {
    if (!session) return
    const retryingNonRoundFiveCleanup = session.towel?.state === 'failed'
      && !isRoundFive(session)
    if (
      !retryingNonRoundFiveCleanup
      && (session.state !== 'running' || session.towel)
    ) return
    const sessionId = session.id
    // The response can beat the stream or arrive after it has already settled.
    const acceptResponse = (incoming: DemoSession) => {
      const current = sessionRef.current
      if (current?.id !== sessionId) return
      const selected = selectRound4Session(current, incoming)
      if (!selected || selected === current) return
      sessionRef.current = selected
      setSession(selected)
      recordProof(selected)
    }
    setError(null)
    try {
      acceptResponse(await api.throwTowel(sessionId))
    } catch (cause) {
      const refusal = cause instanceof Error ? cause.message : 'The towel request could not be accepted.'
      // A towel that loses the race with the finish is refused (409 "The bout
      // must be running"), and that refusal is not something a presenter can act
      // on: the bout they meant to stop has already stopped. Show where it is,
      // and say something only when the towel is still owed.
      try {
        const latest = await api.getSession(sessionId)
        acceptResponse(latest)
        const stillOwed = retryingNonRoundFiveCleanup
          ? latest.towel?.state === 'failed'
          : latest.state === 'running' && !latest.towel
        if (stillOwed) setError(refusal)
      } catch {
        setError(refusal)
      }
    }
  }

  function showScorecard() {
    // Leaving Between for the scorecard abandons an in-flight "Ring again" Prepare.
    transitionRef.current += 1
    navigate('scorecard', 'card')
  }

  function requestTitle() {
    if (session && !window.confirm(
      'Return to the title screen?\n\nThis changes screens only. It does not cancel the current bout or skip required cleanup.',
    )) return
    transitionRef.current += 1
    if (requiresSession(stageRef.current)) resumeStageRef.current = stageRef.current
    stopOriginalRoundTheme()
    setError(null)
    navigate('title', 'opponent')
  }

  function discardSavedSession() {
    saveActiveSessionPointer(null)
    sessionRef.current = null
    setSession(null)
    setSessionRestorePending(false)
    setSessionRestoreError(null)
    setError(null)
    navigate('setup', 'card', 'replace')
  }

  if (sessionRestoreError) {
    return (
      <main className="retro-screen restore-failure-screen" role="alert">
        <ApiIndicator status={apiStatus} />
        <p className="pixel-kicker">Saved session</p>
        <h1>Saved bout unavailable</h1>
        <p>{sessionRestoreError}</p>
        <button type="button" className="game-primary" onClick={discardSavedSession}>
          Discard saved bout
        </button>
      </main>
    )
  }

  if (stage === 'title') {
    return (
      <TitleScreen
        apiStatus={apiStatus}
        uiReview={uiReview}
        musicPlaying={titleMusicPlaying}
        hasSession={Boolean(session)}
        restoringSession={sessionRestorePending}
        credits={credits}
        onToggleMusic={toggleTitleMusic}
        onStart={startGame}
      />
    )
  }

  if (stage === 'matchup') {
    return (
      <Matchup
        competitor={opponentLabel(
          session?.round.id ?? selectedRoundId,
          session?.competitor.id ?? selectedCompetitor.id,
          session?.competitor.short_name ?? selectedCompetitor.short_name,
        )}
        personas={activePersonas}
        reducedMotion={reducedMotion}
        uiReview={uiReview}
        status={armStatus}
        statusSince={armStatusSince}
        lanes={armLanes}
        activeBout={activeBout}
        onInspectBout={inspectActiveBout}
        onLeave={leaveBlockedMatchup}
        canCancel={session?.state === 'checking' && session.round.id === 'wake_idle_app'}
        cancelPending={armCancelPending}
        onCancel={cancelCheckingFight}
      />
    )
  }
  if (stage === 'ready' && session) {
    return (
      <Ready
        competitor={opponentLabel(session.round.id, session.competitor.id, session.competitor.short_name)}
        roundTitle={isRoundFive(session) ? ROUND_FIVE_DISPLAY_TITLE : session.round.title}
        competitorLaneState={session.lanes.competitor.state}
        sessionState={session.state}
        armedExpiresAt={session.armed_expires_at}
        personas={activePersonas}
        sound={sound}
        onToggleSound={toggleSound}
        onRing={ring}
        ringBlocked={ringBlocked}
        onHome={requestTitle}
        error={error}
        uiReview={uiReview}
        canCancel={!uiReview && session.state === 'armed'}
        cancelPending={armCancelPending}
        onCancel={cancelArmedFightCard}
      />
    )
  }
  if (stage === 'proof' && session) {
    if (isRoundFive(session)) {
      return (
        <RoundFiveProof
          session={session}
          missedCalls={missedCalls}
          roundNumber={currentRoundIndex + 1}
          error={error}
          liveEvidenceConnected={liveEvidenceConnected}
          uiReview={uiReview}
          sound={sound}
          onToggleSound={toggleSound}
          hasNextRound={Boolean(nextRound)}
          commentaryOpen={commentaryOpen}
          onContinue={continueAfterProof}
          onTowel={throwInTowel}
          cleanupPending={roundFiveCleanupPending}
          onRetryCleanup={retryRoundFiveCleanup}
          onHome={requestTitle}
          onToggleCommentary={() => setCommentaryOpen((current) => !current)}
        />
      )
    }
    return (
      <Proof
        session={session}
        missedCalls={missedCalls}
        roundNumber={currentRoundIndex + 1}
        task={session.round.title}
        competitor={session.competitor.short_name}
        error={error}
        liveEvidenceConnected={liveEvidenceConnected}
        uiReview={uiReview}
        sound={sound}
        onToggleSound={toggleSound}
        hasNextRound={(session.state === 'verified' || session.state === 'towelled') && Boolean(nextRound)}
        onContinue={continueAfterProof}
        onRedo={redoAfterProof}
        onTowel={throwInTowel}
        onHome={requestTitle}
        commentaryOpen={commentaryOpen}
        onToggleCommentary={() => setCommentaryOpen((current) => !current)}
      />
    )
  }
  if (stage === 'between' && session) {
    return (
      <BetweenRounds
        session={session}
        missedCalls={missedCalls}
        competitor={session.competitor.short_name}
        error={error}
        onRingAgain={ringAgain}
        onRetryCleanup={retryCleanup}
        onNextRound={continueAfterProof}
        onScorecard={showScorecard}
        commentaryOpen={commentaryOpen}
        onToggleCommentary={() => setCommentaryOpen((current) => !current)}
      />
    )
  }
  if (stage === 'scorecard') {
    return <FinalScorecard entries={scorecard} credits={credits} onBack={() => navigate('setup', 'card')} />
  }
  if (stage === 'summary') {
    return (
      <Summary
        live={session && session.state === 'running'
          ? { roundId: session.round.id, running: true }
          : null}
        onBack={() => navigate('setup', 'card')}
      />
    )
  }
  if (stage === 'finale' && session && isRoundSix(session) && session.state === 'verified') {
    return <Finale session={session} onBack={leaveFinale} onSummary={() => navigate('summary', 'card')} />
  }
  return (
    <Setup
      scene={setupScene}
      apiStatus={apiStatus}
        boardFresh={boutBoardFresh}
      ringStatus={ringStatus}
      roundStatuses={roundStatuses}
      catalog={catalog}
      competitor={competitor}
      corners={corners}
      primary={primary}
      secondary={secondary}
      recommendation={recommendation}
      selectedRoundId={selectedRoundId}
      error={error}
      uiReview={uiReview}
      restoringSession={sessionRestorePending}
      onTitle={requestTitle}
      onScene={changeSetupScene}
      onCompetitor={(id) => {
        if (sound) playCursor()
        // The last refusal was about the old matchup; kept, it sits over the new
        // opponent's PREPARE and reads as being about it (as in `changeRoundOverride`).
        if (id !== competitor) setError(null)
        setCompetitor(id)
        // On the card the round on screen stays put (see `roundPinImplicit`); a pin the
        // presenter picked stays a picked one.
        const pinned = setupScene === 'card' ? selectedRoundId : null
        setRoundPinImplicit(pinned !== null && (roundOverride === null || roundPinImplicit))
        setRoundOverride(pinned)
      }}
      onCorner={toggleCorner}
      onPrimary={changePrimary}
      onSecondary={toggleSecondary}
      onRoundOverride={changeRoundOverride}
      onPrepare={prepare}
    />
  )
}

function TitleScreen({
  apiStatus,
  uiReview,
  musicPlaying,
  hasSession,
  restoringSession,
  credits,
  onToggleMusic,
  onStart,
}: {
  apiStatus: ApiStatus
  uiReview: boolean
  musicPlaying: boolean
  hasSession: boolean
  restoringSession: boolean
  credits: CreditsEntry
  onToggleMusic: () => void
  onStart: () => void
}) {
  return (
    <main className="game-viewport title-viewport">
      <section className="title-cartridge" aria-labelledby="title-heading">
        <h1 className="sr-only" id="title-heading">Lakebase: The Anti-Demo</h1>
        <img className="title-art" src={brandAssets.retroTitle} alt="" />
        {uiReview
          ? <p className="cartridge-status" data-status={apiStatus}>REVIEW MODE · NO DATABASES</p>
          : <ApiIndicator status={apiStatus} placement="title" />}
        <button
          className="title-music-toggle"
          type="button"
          aria-pressed={musicPlaying}
          onClick={onToggleMusic}
        >
          {musicPlaying ? '♪ Music on' : 'Music off'}
        </button>
        <button className="press-start" disabled={restoringSession} onClick={onStart}>
          ▶ {restoringSession ? 'Restoring bout…' : hasSession ? 'Resume bout' : 'Press start'}
        </button>
        {/* The attract screen is the conventional home for a credits entry, and
            it is the one screen every operator sees before anything else, so
            this is the discoverable way in. It sits in the grid slot the old
            production footer used to occupy, which is why the title screen's
            vertical rhythm is unchanged by that footer's removal. */}
        {/* "Staff roll", not "Credits": on an arcade bottom line CREDITS is the
            coin counter (CREDITS 00 / INSERT COIN), so the old wording read as a
            balance rather than a control. Staff roll is the era's own term for
            the sequence and cannot be misread here. */}
        {/* Which release is on the screen. Stencilled in the frame gutter
            opposite nothing, so it can never cover a control. */}
        <p className="title-version">{APP_VERSION_LABEL}</p>
        <CreditsButton entry={credits} className="credits-entry title-credits">
          Staff roll
        </CreditsButton>
      </section>
    </main>
  )
}

function moveRovingRadio(
  event: KeyboardEvent<HTMLButtonElement>,
  index: number,
  count: number,
  select: (index: number) => void,
): void {
  let next: number | null = null
  if (event.key === 'ArrowRight' || event.key === 'ArrowDown') next = (index + 1) % count
  if (event.key === 'ArrowLeft' || event.key === 'ArrowUp') next = (index - 1 + count) % count
  if (event.key === 'Home') next = 0
  if (event.key === 'End') next = count - 1
  if (next === null) return
  event.preventDefault()
  select(next)
  const radios = event.currentTarget.parentElement?.querySelectorAll<HTMLButtonElement>('[role="radio"]')
  radios?.[next]?.focus()
}

function HomeLogo({ onHome, className }: { onHome: () => void; className?: string }) {
  return (
    <button className={`home-logo-lockup${className ? ` ${className}` : ''}`} type="button" onClick={onHome} aria-label="Home" title="Return to title screen">
      <img className="home-logo-ring" src={brandAssets.headerRing} alt="" />
      <span className="home-logo-copy"><strong>Lakebase</strong><small>The Anti-Demo</small></span>
    </button>
  )
}

/**
 * The sound control, in one place so the fight card and the arenas cannot
 * drift apart in wording, in aria-pressed or in what pressing it does. Only
 * the spacing differs: the fight card stacks it below the bell, an arena
 * header sits it beside the round status, and `sound-button-arena` is a
 * modifier on the same class rather than a second look.
 *
 * It is a MUTE and nothing else. It calls the flag setter, the effect in App
 * maps the flag onto the three mute setters in audio.ts, and no transport
 * function is reachable from here -- so pressing it over a live bout cannot
 * end, restart or reposition the round cue.
 */
function SoundToggle({ sound, onToggle, arena = false }: { sound: boolean; onToggle: () => void; arena?: boolean }) {
  return (
    <button
      type="button"
      className={arena ? 'sound-button sound-button-arena' : 'sound-button'}
      aria-pressed={sound}
      onClick={onToggle}
    >
      {sound ? 'Sound on' : 'Sound off'}
    </button>
  )
}

function Setup(props: {
  scene: SetupScene
  apiStatus: ApiStatus
  boardFresh: boolean
  ringStatus: FightCardRoundStatus | null
  roundStatuses: Record<RoundId, FightCardRoundStatus> | null
  catalog: CatalogResponse
  competitor: CompetitorId
  corners: CustomerCorner[]
  primary: PersonaId
  secondary: PersonaId[]
  recommendation: LocalRecommendation
  selectedRoundId: RoundId
  error: string | null
  uiReview: boolean
  restoringSession: boolean
  onTitle: () => void
  onScene: (scene: SetupScene) => void
  onCompetitor: (id: CompetitorId) => void
  onCorner: (corner: CustomerCorner) => void
  onPrimary: (id: PersonaId) => void
  onSecondary: (id: PersonaId) => void
  onRoundOverride: (id: RoundId | null) => void
  onPrepare: () => void
}) {
  const recommendedRound = props.catalog.rounds.find((round) => round.id === props.recommendation.round_id)!
  const selectedRound = props.catalog.rounds.find((round) => round.id === props.selectedRoundId)!
  const roundNumber = props.catalog.rounds.findIndex((round) => round.id === selectedRound.id) + 1
  const selectedRoundState = roundCardState(selectedRound, props.ringStatus)
  const roundRefused = selectedRoundState === 'cleanup_in_progress'
    || selectedRoundState === 'temporarily_unavailable'
    || selectedRoundState === 'unavailable'
  const selectedWhy = selectedRoundState === 'cleanup_in_progress'
    ? {
        headline: roundBoardMessage(selectedRound.id, props.ringStatus, props.competitor),
        detail: null,
      }
    : (selectedRoundState === 'temporarily_unavailable'
      || selectedRoundState === 'unavailable') && props.ringStatus?.detail
      ? {
          headline: roundBoardMessage(selectedRound.id, props.ringStatus, props.competitor),
          detail: null,
        }
    : selectedRoundWhy(selectedRound, props.recommendation)
  const selectedCompetitor = props.catalog.competitors.find((item) => item.id === props.competitor)
    ?? props.catalog.competitors[0]
  const selectedOpponent = fightCardOpponentLabel(selectedRound.id, props.competitor, selectedCompetitor.short_name)
  const primaryPersona = props.catalog.personas.find((persona) => persona.id === props.primary)!
  const secondaryPersonas = props.secondary.map((id) => props.catalog.personas.find((persona) => persona.id === id)!).filter(Boolean)
  const selectedOpening = selectedRound.id === recommendedRound.id
    ? props.recommendation.presenter_opening
    : selectedRound.id === ROUND_FIVE_ID
      ? roundFiveFightCardOpening(primaryPersona.id, props.competitor)
      : `This round: ${selectedRound.title}. Read it through the ${primaryPersona.role} lens; stop only when the application verifies the outcome.`
  const startCondition = selectedRound.id === ROUND_FIVE_ID && selectedRound.round5_protocol === ROUND_FIVE_BELL_PROTOCOL
    ? byCompetitor(props.competitor, {
        aurora: null, rds: null, azure: null,
        alloydb: `${ROUND_FIVE_ALLOYDB_START} The bell starts AlloyDB’s pool switch and both clocks to 10,000 held clients. ${ROUND_FIVE_ALLOYDB_GATE}`,
      })
    : null
  const sceneNumber = { opponent: 1, lead: 2, lenses: 3, card: 4 }[props.scene]
  const sceneLabel = { opponent: 'Choose opponent', lead: 'Lead voice', lenses: 'Supporting lenses', card: 'Fight card' }[props.scene]
  const refusal = prepareRefusal({
    uiReview: props.uiReview,
    restoringSession: props.restoringSession,
    apiStatus: props.apiStatus,
    boardFresh: props.boardFresh,
    ringStatus: props.ringStatus,
    roundStatuses: props.roundStatuses,
    round: selectedRound,
    rounds: props.catalog.rounds,
    roundState: selectedRoundState,
    competitor: props.competitor,
  })
  const canPrepare = refusal === null

  return (
    <main className="game-viewport">
      <section className="game-screen" data-scene={props.scene}>
        <header className="game-topbar">
          <HomeLogo onHome={props.onTitle} />
          {/* The eyebrow names the flow and the strong names the step. On the
              last step both were "Fight card", which read as a stutter. */}
          <div>{sceneLabel !== 'Fight card' && <span>Fight card</span>}<strong>{sceneLabel}</strong></div>
          <p>{sceneNumber} / 4</p>
        </header>
        {props.uiReview
          ? <p className="game-mode">UI REVIEW · NO LIVE DATABASES · NO RESULT</p>
          : <ApiIndicator status={props.apiStatus} />}

        {props.scene === 'opponent' && (
          <div className="game-scene opponent-scene">
            <div className="scene-heading"><p>Blue corner</p><h1>Choose the opponent</h1></div>
            <div className="opponent-grid" role="radiogroup" aria-label="Competitor">
              {props.catalog.competitors.map((item, index) => (
                <button
                  className="opponent-card"
                  data-selected={props.competitor === item.id}
                  role="radio"
                  aria-checked={props.competitor === item.id}
                  tabIndex={props.competitor === item.id ? 0 : -1}
                  key={item.id}
                  onClick={() => props.onCompetitor(item.id)}
                  onKeyDown={(event) => moveRovingRadio(
                    event,
                    index,
                    props.catalog.competitors.length,
                    (next) => props.onCompetitor(props.catalog.competitors[next].id),
                  )}
                >
                  <span className="select-cursor" aria-hidden="true">▶</span>
                  <DatabaseFighter label={fighterLabel(item.id)} corner="blue" />
                  <strong>{item.short_name}</strong>
                  <small>{competitorEpithet[item.id].epithet}</small>
                  {competitorEpithet[item.id].tagline && <em>{competitorEpithet[item.id].tagline}</em>}
                </button>
              ))}
            </div>
            <div className="corner-picker" role="group" aria-label="Customer priorities">
              <p>What matters in their corner?</p>
              <span>Choose one or more</span>
              <div>{props.catalog.corners.map((item) => (
                <button
                  aria-pressed={props.corners.includes(item)}
                  data-selected={props.corners.includes(item)}
                  key={item}
                  onClick={() => props.onCorner(item)}
                >
                  <b aria-hidden="true">{props.corners.includes(item) ? '✓' : '+'}</b>
                  <strong>{item}</strong>
                  <small>{cornerCopy[item]}</small>
                </button>
              ))}</div>
              <small>TAILORS THE TALK TRACK. NEVER THE EVIDENCE.</small>
            </div>
            <GameNav back="Title screen" next="Choose the lead voice" onBack={props.onTitle} onNext={() => props.onScene('lead')} />
          </div>
        )}

        {props.scene === 'lead' && (
          <div className="game-scene roster-scene">
            <div className="scene-heading"><p>Who must believe the result?</p><h1>Choose the lead voice</h1><small>CHANGES THE QUESTION, INTERPRETATION &amp; ANSWER · NEVER THE TIMERS</small></div>
            <PersonaRoster personas={props.catalog.personas} primary={props.primary} secondary={props.secondary} mode="lead" onPrimary={props.onPrimary} onSecondary={props.onSecondary} />
            <div className="roster-confirm"><span>LEAD VOICE</span><img src={primaryPersona.portrait} alt="" /><strong>{primaryPersona.nickname}</strong><small>{primaryPersona.role}</small></div>
            <GameNav back="Change opponent" next="Add supporting lenses" onBack={() => props.onScene('opponent')} onNext={() => props.onScene('lenses')} />
          </div>
        )}

        {props.scene === 'lenses' && (
          <div className="game-scene roster-scene">
            <div className="scene-heading"><p>Read the room</p><h1>Add up to two lenses</h1><small>OPTIONAL · ONE TAILORED EXPLANATION PER STAKEHOLDER · SAME EVIDENCE</small></div>
            <PersonaRoster personas={props.catalog.personas} primary={props.primary} secondary={props.secondary} mode="lenses" onPrimary={props.onPrimary} onSecondary={props.onSecondary} />
            <div className="lens-score">
              <span>RINGSIDE TEAM</span>
              <strong>{primaryPersona.nickname}</strong>
              <small>{secondaryPersonas.length ? `+ ${secondaryPersonas.map((persona) => persona.nickname).join(' + ')}` : '+ NO SUPPORTING LENSES'}</small>
              <b>{props.secondary.length} / 2</b>
            </div>
            <GameNav back="Change lead" next="Reveal the fight card" onBack={() => props.onScene('lead')} onNext={() => props.onScene('card')} />
          </div>
        )}

        {props.scene === 'card' && (
          <div className="game-scene card-scene">
            <div className="ring-card">
              <p className="ring-rnum">Fight card <u>· Round {String(roundNumber).padStart(2, '0')} of six</u></p>
              <h1 className="ring-rtitle" id="recommendation-heading">{selectedRound.title}</h1>
            </div>
            <FightRing
              rounds={props.catalog.rounds}
              competitors={props.catalog.competitors}
              competitor={props.competitor}
              selectedRoundId={props.selectedRoundId}
              opponentLabel={selectedOpponent}
              recommendedRoundId={recommendedRound.id}
              roundStatuses={props.roundStatuses}
              statusRequired={!props.uiReview}
              onRound={(id) => props.onRoundOverride(id === recommendedRound.id ? null : id)}
              onCompetitor={props.onCompetitor}
            />
            {/* THE ANIMATION DOES THE EXPLAINING.
                The three panels that stood here -- THIS ROUND, BLUE CORNER and
                BEFORE THE BELL -- described in prose what the ring is already
                showing, so they are gone and the word FIGHT stands in their
                place. What is NOT prose is a refused round: a disabled button
                with no stated reason is the one thing this screen may not do,
                so when the selected round cannot arm, the WHY panel takes the
                same space instead. The per-round capability labels on the six
                tiles, which carry the honest lane facts, are untouched. */}
            {/* THE APRON IS THE WHY PANEL AND NOTHING ELSE, so it comes and
                goes with the round. It used to render unconditionally to carry
                a permanent staging caveat under it; the owner removed that
                paragraph as over-engineering, and an apron with no occupant is
                a bare yellow rule under the tiles. A refused round is the one
                thing this screen may not leave unexplained, so that is what is
                left. */}
            {roundRefused && (
              <div className="ring-apron">
                <section className="ring-cell ring-refusal">
                  <p className="sub">
                    {/* The board's state, not the catalog's: a round the board is
                        holding is still `ready` in the catalog, and "This round is
                        ready and cannot arm tonight" contradicts itself. */}
                    {selectedRoundState === 'cleanup_in_progress'
                      ? 'Cleanup in progress.'
                      : selectedRoundState === 'temporarily_unavailable'
                        ? 'This round is temporarily unavailable.'
                        : `This round is ${selectedRound.availability === 'ready' ? 'unavailable' : selectedRound.availability} and cannot arm tonight.`}
                  </p>
                  <dl className="scorecard-copy">
                    <div><dt>Why</dt><dd>
                      {selectedWhy.headline}
                      {selectedWhy.detail && (
                        <details className="round-why-detail">
                          <summary>Operator detail</summary>
                          <p>{selectedWhy.detail}</p>
                        </details>
                      )}
                    </dd></div>
                  </dl>
                </section>
              </div>
            )}
            <div className="persona-dialogue">
              <div className="dialogue-team" aria-label="People at ringside">{[primaryPersona, ...secondaryPersonas].map((persona) => <img src={persona.portrait} alt={persona.role} key={persona.id} />)}</div>
              <p>
                <span>{primaryPersona.nickname} says:</span>“{selectedOpening}”
                {startCondition && <><br />{startCondition}</>}
              </p>
            </div>
            <div className="card-actions">
              {/* Why the last press failed, as the bar's own first row. In the column
                  just above the bar, the bar pinned over it: at 1280x720 a refused
                  Prepare came back with PREPARE enabled and its reason underneath. */}
              {props.error && <p className="game-error" role="alert">{props.error}</p>}
              <button className="game-back" onClick={() => props.onScene('lenses')}>B · Back</button>
              {/* ONE STRIP, ONE SENTENCE, and it is the same value that greyed
                  the button out. Five separate notes stood here, each with its
                  own guard, and between them they left the ring's status-not-read
                  state with no occupant at all -- a dead PREPARE and a silent
                  screen. Rendering the refusal itself cannot reproduce that, and
                  it costs less room than the old set did: two of those guards
                  could be true at once, so the worst case here used to be two
                  stacked rows of 5px type rather than one.

                  Inside the pinned bar on purpose, between the two buttons: the
                  bar never leaves the screen, so neither does the reason, and
                  nothing it says can push either button toward the fold. */}
              {props.uiReview && <p className="game-lock-note">VISUAL REVIEW ONLY · NOTHING WILL CONNECT OR RUN</p>}
              {refusal && <p className="game-lock-note" role="status">{refusal}</p>}
              <button className="game-primary" disabled={!canPrepare} onClick={props.onPrepare}>{props.uiReview ? 'A · Preview fight card' : 'A · Prepare fight card'}</button>
            </div>
          </div>
        )}
        <div className="game-scanlines" aria-hidden="true" />
      </section>
    </main>
  )
}

function PersonaRoster(props: {
  personas: CatalogResponse['personas']
  primary: PersonaId
  secondary: PersonaId[]
  mode: 'lead' | 'lenses'
  onPrimary: (id: PersonaId) => void
  onSecondary: (id: PersonaId) => void
}) {
  return (
    <div className="persona-roster" role={props.mode === 'lead' ? 'radiogroup' : 'group'} aria-label={props.mode === 'lead' ? 'Primary persona' : 'Secondary personas'}>
      {props.personas.map((persona, index) => {
        const lead = persona.id === props.primary
        const lensIndex = props.secondary.indexOf(persona.id)
        const selected = props.mode === 'lead' ? lead : lensIndex >= 0
        const disabled = props.mode === 'lenses' && (lead || (lensIndex < 0 && props.secondary.length >= 2))
        return (
          <button
            className="persona-card"
            data-selected={selected}
            data-lead={lead}
            disabled={disabled}
            role={props.mode === 'lead' ? 'radio' : undefined}
            aria-checked={props.mode === 'lead' ? lead : undefined}
            aria-pressed={props.mode === 'lenses' ? lensIndex >= 0 : undefined}
            tabIndex={props.mode === 'lead' ? (lead ? 0 : -1) : undefined}
            key={persona.id}
            onClick={() => props.mode === 'lead' ? props.onPrimary(persona.id) : props.onSecondary(persona.id)}
            onKeyDown={props.mode === 'lead'
              ? (event) => moveRovingRadio(
                  event,
                  index,
                  props.personas.length,
                  (next) => props.onPrimary(props.personas[next].id),
                )
              : undefined}
          >
            <span className="roster-cursor" aria-hidden="true">▶</span>
            <img src={persona.portrait} alt="" />
            <strong>{persona.nickname}</strong>
            <small>{persona.role}</small>
            {persona.pain && <span className="persona-pain">{persona.pain}</span>}
            {lead && <b>LEAD</b>}
            {lensIndex >= 0 && <b>LENS {lensIndex + 1}</b>}
            {persona.source_status.startsWith('draft_') && <em>DRAFT</em>}
          </button>
        )
      })}
    </div>
  )
}

function GameNav({ back, next, onBack, onNext }: { back?: string; next: string; onBack?: () => void; onNext: () => void }) {
  return (
    <nav className="game-nav" aria-label="Setup navigation">
      {back ? <button className="game-back" onClick={onBack}>B · {back}</button> : <span />}
      <button className="game-primary" onClick={onNext}>A · {next}</button>
    </nav>
  )
}

function DatabaseFighter({ label, corner }: { label: string; corner: 'red' | 'blue' }) {
  return (
    <div className="database-fighter" data-corner={corner} data-costume={fighterCostume(corner)} aria-hidden="true">
      <div className="fighter-crown"><i /><i /><i /></div>
      <div className="fighter-face"><i /><i /></div>
      <div className="fighter-body"><span>{label}</span></div>
      <div className="fighter-glove left" /><div className="fighter-glove right" />
    </div>
  )
}

function ApiIndicator({ status, placement = 'setup' }: { status: ApiStatus; placement?: 'setup' | 'title' }) {
  const [detailsOpen, setDetailsOpen] = useState(false)
  const closeDetails = useCallback(() => setDetailsOpen(false), [])
  const detailsRef = useAccessibleDialog<HTMLElement>(detailsOpen, closeDetails)
  const dialogId = 'api-connection-details'
  // "Server", not "Demo server": this project is the anti-demo, and a label that
  // calls the thing under test a demo undercuts the only claim it makes.
  const copy = status === 'online'
    ? 'Server connected'
    : status === 'offline'
      ? 'Server offline'
      : 'Checking server'
  const headline = status === 'online'
    ? 'The local API answered'
    : status === 'offline'
      ? 'The local API did not answer'
      : 'The local API is being checked'
  const connectionCopy = status === 'online'
    ? 'Your browser can reach the local anti-demo server/API.'
    : status === 'offline'
      ? 'Your browser cannot currently reach the local anti-demo server/API, so no session event stream can open from this page.'
      : 'Your browser is checking whether it can reach the local anti-demo server/API. No connection result is available yet.'

  return (
    <div className="api-indicator-wrap" data-placement={placement}>
      <button
        className="api-indicator"
        data-status={status}
        type="button"
        aria-haspopup="dialog"
        aria-expanded={detailsOpen}
        aria-controls={dialogId}
        onClick={() => setDetailsOpen((open) => !open)}
      >
        <span className="api-status-dot" aria-hidden="true" />
        <span>{copy}</span>
        <span className="api-info-mark" aria-hidden="true">?</span>
      </button>
      {detailsOpen && (
        <section
          ref={detailsRef}
          className="api-context"
          id={dialogId}
          role="dialog"
          aria-modal="true"
          aria-labelledby={`${dialogId}-title`}
        >
          <header>
            <div>
              <p>Connection details</p>
              <h2 id={`${dialogId}-title`}>{headline}</h2>
            </div>
            <button type="button" onClick={closeDetails} aria-label="Close connection details">×</button>
          </header>
          <p>{connectionCopy}</p>
          <ul>
            <li>A session event stream opens only during an active bout.</li>
            <li>This badge does not prove either database is awake, reachable, or verified.</li>
            <li>Database proof begins only after you choose <strong>Ring the Bell</strong>.</li>
          </ul>
        </section>
      )}
    </div>
  )
}

function Matchup({
  competitor,
  personas,
  reducedMotion,
  uiReview,
  status,
  statusSince,
  lanes,
  activeBout,
  onInspectBout,
  onLeave,
  canCancel,
  cancelPending,
  onCancel,
}: {
  competitor: string
  personas: CatalogResponse['personas']
  reducedMotion: boolean
  uiReview: boolean
  status: string
  /** When `status` last changed (`Date.now()`), for its timer. */
  statusSince: number
  /** Each lane's own arming line, once the server names lanes (Rounds 2 and 3). */
  lanes: ArmLaneLine[]
  activeBout: BoutStatus | null
  onInspectBout: () => Promise<BoutStatus | null>
  onLeave: () => void
  canCancel: boolean
  cancelPending: boolean
  onCancel: () => void
}) {
  const boutInProgress = status.includes('BOUT IN PROGRESS')
  // A ring whose lease was lost while its work is still stopping has no owner to
  // name, so "Who's in the ring?" could only answer "The ring just cleared". It is
  // the hold the fight card shows as temporarily unavailable, and says so.
  const ringHeld = boutInProgress && status.includes('RING LEASE LOST')
  // The arming timers' clock. Nothing before the bell is timed, and the screen says so.
  const [now, setNow] = useState(() => Date.now())
  useEffect(() => {
    if (boutInProgress) return
    const ticker = window.setInterval(() => setNow(Date.now()), 500)
    return () => window.clearInterval(ticker)
  }, [boutInProgress])
  const auroraWaking = lanes.some((lane) => lane.status === AURORA_WAKING_STATUS)
  const [showOwner, setShowOwner] = useState(false)
  const [inspectedBout, setInspectedBout] = useState<BoutStatus | null>(null)
  const displayedBout = inspectedBout ?? activeBout
  const closeOwner = useCallback(() => setShowOwner(false), [])
  const ownerRef = useAccessibleDialog<HTMLElement>(showOwner, closeOwner)

  async function inspectBout() {
    setInspectedBout(await onInspectBout())
    setShowOwner(true)
  }

  return (
    <main className="retro-screen matchup-screen" aria-live="polite">
      {uiReview && <p className="retro-review">UI review · No live databases · No result</p>}
      <p className="pixel-kicker">Lakebase: The Anti-Demo</p>
      <div className="matchup-lockup">
        <div className="matchup-corner"><DatabaseFighter label="LB" corner="red" /><strong>LAKEBASE</strong><span>Red corner</span></div>
        <b>VS</b>
        <div className="matchup-corner"><DatabaseFighter label={fighterLabelForName(competitor)} corner="blue" /><strong>{competitor.toUpperCase()}</strong><span>Blue corner</span></div>
      </div>
      <div className="ringside-strip">
        <p>At ringside</p>
        <div>{personas.map((persona, index) => <img key={persona.id} src={persona.portrait} alt={`${index === 0 ? 'Primary' : 'Secondary'}: ${persona.role}`} />)}</div>
      </div>
      <div className="matchup-wait" role="status">
        <strong className={reducedMotion || boutInProgress ? '' : 'blink'}>{ringHeld ? 'Temporarily unavailable' : boutInProgress ? 'Bout in progress' : 'Checking both corners…'}</strong>
        {boutInProgress
          ? <span>{status}</span>
          : lanes.length > 0
            ? lanes.map((lane) => (
              <span key={lane.id}>
                {lane.name} · {lane.status}
                {!lane.status.startsWith(LANE_READY_PREFIX) && <span className="matchup-timer" aria-hidden="true"> · {elapsedClock(lane.since, now)}</span>}
              </span>
            ))
            : <span>{status}<span className="matchup-timer" aria-hidden="true"> · {elapsedClock(statusSince, now)}</span></span>}
        {!boutInProgress && auroraWaking && <small className="matchup-note">{AURORA_RESUME_NOTE}</small>}
        {!boutInProgress && <small className="matchup-note">Before the bell · Not timed</small>}
        {boutInProgress && (
          <div className="bout-wait-actions">
            <button onClick={onLeave}>B · Fight card</button>
            {!ringHeld && <button onClick={inspectBout}>Select · Who’s in the ring?</button>}
          </div>
        )}
        {!boutInProgress && canCancel && (
          <div className="bout-wait-actions">
            <button disabled={cancelPending} onClick={onCancel}>
              {cancelPending ? 'Cancelling…' : 'B · Choose another round'}
            </button>
          </div>
        )}
      </div>
      {showOwner && (
        <div className="bout-owner-overlay" role="presentation" onClick={closeOwner}>
          <section ref={ownerRef} className="bout-owner-card" role="dialog" aria-modal="true" aria-labelledby="bout-owner-heading" onClick={(event) => event.stopPropagation()}>
            <p>Current ring lease</p>
            {displayedBout?.active ? (
              <>
                <h2 id="bout-owner-heading">{displayedBout.operator?.display_name ?? 'Authenticated operator'}</h2>
                {displayedBout.operator?.email && <strong>{displayedBout.operator.email}</strong>}
                <dl>
                  <div><dt>Round</dt><dd>{displayedBout.round_title}</dd></div>
                  <div><dt>Opponent</dt><dd>{displayedBout.competitor}</dd></div>
                  <div><dt>Status</dt><dd>{displayedBout.state}</dd></div>
                  <div><dt>Lease phase</dt><dd>{boutPhaseLabel(displayedBout.phase)}</dd></div>
                  <div><dt>Started</dt><dd>{boutStartedLabel(displayedBout.started_at)}</dd></div>
                  <div><dt>Last heartbeat</dt><dd>{boutStartedLabel(displayedBout.updated_at)}</dd></div>
                  <div><dt>Auto-release</dt><dd>{boutExpiryLabel(displayedBout.expires_at)}</dd></div>
                </dl>
              </>
            ) : (
              <h2 id="bout-owner-heading">The ring just cleared</h2>
            )}
            <button onClick={closeOwner}>B · Close</button>
          </section>
        </div>
      )}
    </main>
  )
}

function boutStartedLabel(value: string | null | undefined): string {
  if (!value) return 'Unknown'
  const started = new Date(value)
  if (Number.isNaN(started.getTime())) return 'Unknown'
  return new Intl.DateTimeFormat(undefined, {
    hour: 'numeric', minute: '2-digit', second: '2-digit',
  }).format(started)
}

function boutExpiryLabel(value: string | null | undefined): string {
  if (!value) return 'After active work completes'
  const expiry = new Date(value)
  if (Number.isNaN(expiry.getTime())) return 'Unknown'
  return new Intl.DateTimeFormat(undefined, {
    hour: 'numeric', minute: '2-digit', second: '2-digit',
  }).format(expiry)
}

function boutPhaseLabel(value: string | null | undefined): string {
  return value ? value.replaceAll('_', ' ') : 'Unknown'
}

function Ready(props: {
  competitor: string
  roundTitle: string
  competitorLaneState: DemoSession['lanes']['competitor']['state']
  sessionState: DemoSession['state']
  armedExpiresAt: string | null | undefined
  personas: CatalogResponse['personas']
  sound: boolean
  onToggleSound: () => void
  onRing: () => void
  ringBlocked?: boolean
  onHome: () => void
  error: string | null
  uiReview: boolean
  canCancel?: boolean
  cancelPending?: boolean
  onCancel?: () => void
}) {
  const [now, setNow] = useState(() => Date.now())
  useEffect(() => {
    if (!props.armedExpiresAt || props.sessionState !== 'armed') return
    const ticker = window.setInterval(() => setNow(Date.now()), 250)
    return () => window.clearInterval(ticker)
  }, [props.armedExpiresAt, props.sessionState])
  const expiresAt = props.armedExpiresAt ? new Date(props.armedExpiresAt).getTime() : null
  const secondsRemaining = expiresAt === null || Number.isNaN(expiresAt)
    ? null
    : Math.max(0, Math.ceil((expiresAt - now) / 1000))
  // The countdown alone reads as decoration until it is nearly gone, which is
  // exactly when the operator is talking to the room rather than watching it.
  // Below this it announces itself instead.
  const windowClosing = secondsRemaining !== null && secondsRemaining <= ARMED_WINDOW_WARNING_SECONDS
  const capabilityGap = props.competitorLaneState === 'not_supported'
  const canRing = !props.ringBlocked
    && !props.cancelPending
    && (props.uiReview || (props.sessionState === 'armed' && secondsRemaining !== 0))
  const kicker = capabilityGap
    ? props.uiReview
      ? `Preview · ${props.competitor} capability gap · No live check`
      : `Armed · Lakebase sealed · ${props.competitor} capability gap confirmed`
    : 'Armed · Same task · Same verifier'
  return (
    <main className="retro-screen ready-screen">
      {props.uiReview && <p className="retro-review">UI review · No live databases · No result</p>}
      <HomeLogo className="ready-home-logo" onHome={props.onHome} />
      <p className="pixel-kicker">{kicker}</p>
      <h1>{props.roundTitle}</h1>
      <div className="ready-match"><span>Lakebase</span><b>VS</b><span>{props.competitor}</span></div>
      <div className="ready-ringside" aria-label="People at ringside">
        {props.personas.map((persona, index) => (
          <div key={persona.id}><img src={persona.portrait} alt="" /><span>{index === 0 ? 'Leads' : 'Lens'} · {persona.role}</span></div>
        ))}
      </div>
      {!props.uiReview && secondsRemaining !== null && <p className="armed-window" data-closing={windowClosing ? 'true' : undefined} role={windowClosing ? 'alert' : undefined}>Bell window · {String(Math.floor(secondsRemaining / 60)).padStart(2, '0')}:{String(secondsRemaining % 60).padStart(2, '0')} · {secondsRemaining === 0 ? 'Cleared · Prepare the fight card again' : windowClosing ? 'Closing · Ring now or it clears' : 'Auto-clears if abandoned'}</p>}
      {/* One slot, so the in-flight notice costs this fixed, overflow-hidden
          screen no height it did not already budget for an error. An error
          outranks it: the error is the newer fact, and the notice only ever
          describes a request that is still in flight. */}
      {props.error
        ? <p className="error retro-error" role="alert">{props.error}</p>
        : props.ringBlocked
          ? <p className="bell-notice" role="status">{BELL_IN_FLIGHT}</p>
          : null}
      <button className="bell-button" disabled={!canRing} onClick={props.onRing}>
        {canRing ? 'Ring the bell'
          : props.ringBlocked ? 'Confirming the bell…'
          : secondsRemaining === 0 ? 'Fight card expired'
          : props.sessionState === 'running' ? 'Round in progress'
          : 'Round already run'}
      </button>
      {props.canCancel && props.onCancel && (
        <button className="ready-cancel" disabled={props.cancelPending || props.ringBlocked} onClick={props.onCancel}>
          {props.cancelPending ? 'Releasing the ring…' : 'B · Change the matchup'}
        </button>
      )}
      <SoundToggle sound={props.sound} onToggle={props.onToggleSound} />
    </main>
  )
}

function roundFiveExactSetupStopPublished(
  session: DemoSession,
  laneId: LaneId,
): boolean {
  const result = roundFiveSetupLaneResult(session, laneId)
  if (result.stopGateExact) return true
  return session.state === 'towelled'
    && session.round5_setup?.lanes?.[laneId]?.state === 'verified'
    && result.setupElapsedMs !== null
    && classifyOutcome(session).evidence.exactLane === laneId
}

function roundFiveSetupStopEvidenceNote(
  session: DemoSession,
  laneId: LaneId,
): string {
  const result = roundFiveSetupLaneResult(session, laneId)
  if (result.stopGateExact) return 'Stop gate exact: every expected fact matched.'
  if (roundFiveExactSetupStopPublished(session, laneId)) {
    return 'Exact setup stop published before the towel; the final expected/observed gate matrix was not returned.'
  }
  return 'Stop gate not verified for this lane.'
}

function RoundFiveSetupCard({
  session,
  laneId,
  corner,
}: {
  session: DemoSession
  laneId: LaneId
  corner: 'red' | 'blue'
}) {
  const lane = session.lanes[laneId]
  const result = roundFiveSetupLaneResult(session, laneId)
  const exactStopPublished = roundFiveExactSetupStopPublished(session, laneId)
  return (
    <section className="round5-setup-lane" data-corner={corner} aria-label={`${lane.name} setup result`}>
      <header><strong>{lane.name}</strong><span>{exactStopPublished ? 'SETUP STOP ✓' : result.state}</span></header>
      <dl>
        <div><dt>Setup state</dt><dd>{result.state}</dd></div>
        <div>
          <dt>Stop gate</dt>
          <dd>{result.stopGateExact
            ? 'EXACT ✓'
            : exactStopPublished
              ? 'EXACT STOP ✓ · FINAL GATE MATRIX NOT RETURNED BEFORE TOWEL'
              : 'NOT VERIFIED'}</dd>
        </div>
      </dl>
    </section>
  )
}

function RoundFiveBurstCard({
  lane,
  corner,
  legacy,
}: {
  lane: DemoSession['lanes'][LaneId]
  corner: 'red' | 'blue'
  legacy: boolean
}) {
  const result = roundFiveLaneResult(lane)
  if (legacy) {
    return (
      <section className="round5-lane" data-corner={corner} aria-label={`${lane.name} legacy scorecard evidence`}>
        <header><strong>{lane.name}</strong><span>LEGACY SCORECARD</span></header>
        <p>Decoded successfully · current 10,000-client fan-in evidence was not recorded.</p>
      </section>
    )
  }
  const target = (10_000).toLocaleString('en-US')
  return (
    <section className="round5-lane" data-corner={corner} aria-label={`${lane.name} 10,000-client fan-in evidence`}>
      <header><strong>{lane.name}</strong><span>{result.contractVerified ? '10K GATE + HOLD ✓' : 'NOT VERIFIED'}</span></header>
      <dl>
        <div><dt>Initiated</dt><dd>{roundFiveCountDisplay(result.initiated)} / {target}</dd></div>
        <div><dt>Authenticated + held</dt><dd>{roundFiveCountDisplay(result.held)} / {target}</dd></div>
        <div><dt>30-second hold</dt><dd>{result.holdElapsedMs === null ? 'N/A' : `${(result.holdElapsedMs / 1000).toFixed(2)}s`}</dd></div>
        <div><dt>Held-connection checks</dt><dd>{roundFiveCountDisplay(result.sampledQueriesSucceeded)} / {ROUND_FIVE_SAMPLED_QUERIES}</dd></div>
        <div><dt>Failures / retries</dt><dd>{roundFiveCountDisplay(result.terminalFailures)} / {roundFiveCountDisplay(result.retries)}</dd></div>
        <div className="round5-p99"><dt>Connect p50 / p95 / p99</dt><dd>{[result.connectP50Ms, result.connectP95Ms, result.connectP99Ms].map((value) => value === null ? 'N/A' : `${value.toFixed(2)} ms`).join(' / ')}</dd><small>TLS + provider-selected native-password exchange; not transaction throughput</small></div>
        <div><dt>Password exchange</dt><dd>{result.authMethod === 'scram-sha-256' ? 'Challenge-response' : result.authMethod === 'tls-cleartext-password' ? 'TLS-protected password' : 'N/A'}</dd><small>Selected by the provider; included in connection timing</small></div>
        <div><dt>Backend witness</dt><dd>{roundFiveCountDisplay(result.uniqueBackendPids)} unique backends</dd><small>Direct observer proves multiplexing</small></div>
        <div><dt>Backend PIDs</dt><dd>{roundFiveCountDisplay(result.uniqueBackendPids)}</dd><small>Unique returned process IDs</small></div>
        <div><dt>Peak backend sessions</dt><dd>{roundFiveCountDisplay(result.peakBackendSessions)}</dd><small>Direct observer; fewer than clients proves multiplexing</small></div>
      </dl>
      {lane.error && <p role="alert">Exact fan-in evidence did not validate.</p>}
    </section>
  )
}

function RoundFiveRuntimeBurstCard({
  session,
  laneId,
  corner,
}: {
  session: DemoSession
  laneId: LaneId
  corner: 'red' | 'blue'
}) {
  const runtime = session.round5_runtime
  if (!runtime || runtime.protocol !== ROUND_FIVE_BELL_PROTOCOL) return null
  const lane = runtime.lanes[laneId]
  const name = session.round5_setup?.lanes?.[laneId]?.name
    ?? session.lanes[laneId].name
  return (
    <section className="round5-lane" data-corner={corner} aria-label={`${name} live fan-in evidence`}>
      <header><strong>{name}</strong><span>{lane.phase === 'verified' ? '10K GATE + HOLD ✓' : roundFivePhaseLabel(lane.phase, session.competitor.id)}</span></header>
      <dl>
        <div><dt>Initiated</dt><dd>{lane.clients_initiated.toLocaleString('en-US')} / 10,000 clients</dd></div>
        <div><dt>Authenticated</dt><dd>{lane.clients_authenticated.toLocaleString('en-US')} / 10,000 clients</dd></div>
        <div><dt>Currently held</dt><dd>{lane.held_clients.toLocaleString('en-US')} / 10,000 clients</dd></div>
        <div><dt>Peak held</dt><dd>{(lane.peak_held_clients ?? lane.held_clients).toLocaleString('en-US')} / 10,000 clients</dd></div>
        <div><dt>Held-connection checks</dt><dd>{lane.sampled_queries_succeeded} / {ROUND_FIVE_SAMPLED_QUERIES}</dd></div>
        <div><dt>Bell to exact 10K</dt><dd>{lane.bell_to_10000_observed_ms == null ? 'N/A' : preciseDuration(lane.bell_to_10000_observed_ms)}</dd></div>
      </dl>
    </section>
  )
}

function roundFiveMemoryDisplay(value: number | null): string {
  return value === null ? 'N/A' : `${(value / 1024 ** 3).toFixed(2)} GiB`
}

function roundFiveLoginRetryBudget(session: DemoSession): number {
  const budget = session.fairness.max_retries
  return budget === ROUND_FIVE_MAX_RETRIES ? budget : ROUND_FIVE_MAX_RETRIES
}

function RoundFiveEvidenceDetails({ session }: { session: DemoSession }) {
  const setupSkew = isRoundFiveSetupEvidence(session.round5_setup)
    ? session.round5_setup?.workflow_launch_skew_ms
    : null
  const burstSkew = session.fairness.launch_skew_ms
  const awsEngineName = session.competitor.short_name
  const complete = classifyOutcome(session).contractComplete
  const telemetry = roundFiveLaneResult(session.lanes.lakebase)
  const fanIn = roundFiveUsesFanIn(session)
  const legacy = roundFiveIsExplicitLegacy(session)
  const protocolUnavailable = !fanIn && !legacy
  const v4 = session.round5_runtime?.protocol === ROUND_FIVE_BELL_PROTOCOL
  return (
    <section className="round5-explain-proof" aria-label="Round 5 detailed proof">
      <header>
        <span>{complete ? 'Full verified proof' : 'Recorded proof status'}</span>
        <strong>{legacy
          ? 'Legacy scorecard decoded · current 10,000-client fan-in evidence not recorded'
          : protocolUnavailable
            ? 'Protocol evidence unavailable · no result inferred'
          : v4
            ? 'One server bell to observed exact 10,000 held is scored'
            : '10,000-client fan-in is scored · pooled-path setup is supporting'}</strong>
      </header>
      <section className="round5-explain-phase" aria-label="Pooled-path setup evidence">
        <h3>{v4 ? 'Bell pipeline readiness (supporting)' : 'Phase 1 · Pooled-path setup time (supporting)'} · workflow launch skew {typeof setupSkew === 'number' ? `${setupSkew.toFixed(3)} ms` : 'N/A'}</h3>
        <div className="round5-explain-grid">
          <RoundFiveSetupCard session={session} laneId="lakebase" corner="red" />
          <RoundFiveSetupCard session={session} laneId="competitor" corner="blue" />
        </div>
      </section>
      <section className="round5-explain-phase" aria-label={legacy ? 'legacy Round 5 evidence' : protocolUnavailable ? 'unavailable Round 5 protocol evidence' : '10,000-client fan-in evidence'}>
        <h3>{legacy
          ? 'Phase 2 · current 10,000-client fan-in evidence not recorded'
          : protocolUnavailable
            ? 'Protocol evidence unavailable · no scored phase inferred'
            : `${v4 ? 'One bell' : 'Phase 2'} · exactly 10,000 authenticated held clients / lane (scored) · 30s hold · ${ROUND_FIVE_SAMPLED_QUERIES} held-connection checks`} · launch skew {typeof burstSkew === 'number' ? `${burstSkew.toFixed(3)} ms` : 'N/A'}</h3>
        <div className="round5-explain-grid">
          {v4
            ? <>
              <RoundFiveRuntimeBurstCard session={session} laneId="lakebase" corner="red" />
              <RoundFiveRuntimeBurstCard session={session} laneId="competitor" corner="blue" />
            </>
            : <>
              <RoundFiveBurstCard lane={session.lanes.lakebase} corner="red" legacy={legacy} />
              <RoundFiveBurstCard lane={session.lanes.competitor} corner="blue" legacy={legacy} />
            </>}
        </div>
      </section>
      <div className="round5-fairness" aria-label="Round 5 fair proof contract">
        <strong>{v4 ? 'BELL FAIRNESS' : 'PHASE 2 FAIRNESS'}</strong>
        <span>{legacy ? 'Current 10,000-client target not recorded' : `${session.fairness.target_clients_per_lane?.toLocaleString('en-US') ?? 'N/A'} target clients / lane`}</span>
        <span>{legacy ? 'Legacy scorecard decoded' : `${session.fairness.hold_seconds ?? 'N/A'}s ${v4 ? 'hold per lane' : 'common hold'} · up to ${roundFiveLoginRetryBudget(session)} retried logins / lane`}</span>
        <span>{v4 ? 'Two isolated physical runners' : 'Identical neutral runner'} · {session.fairness.runner ?? 'N/A'}</span>
        <span>TLS {session.fairness.tls ?? 'N/A'} · timeout {session.fairness.timeout ?? 'N/A'}</span>
      </div>
      {!legacy && !v4 && <div className="round5-telemetry" aria-label="Generator telemetry evidence">
        <strong>GENERATOR TELEMETRY · HARD SAFETY {telemetry.hardSafetyVerified || (telemetry.safetyEvidenceVersion === null && telemetry.telemetryVerified) ? '✓' : 'NOT VERIFIED'}</strong>
        <span>Peak CPU capacity · {telemetry.telemetryPeakCpuCapacityFraction === null ? 'N/A' : `${(telemetry.telemetryPeakCpuCapacityFraction * 100).toFixed(1)}%`}</span>
        <span>Peak RSS · {roundFiveMemoryDisplay(telemetry.telemetryPeakRssBytes)} / {roundFiveMemoryDisplay(telemetry.telemetryPhysicalMemoryBytes)}</span>
        <span>Minimum available memory · {roundFiveMemoryDisplay(telemetry.telemetryMinAvailableMemoryBytes)}</span>
        <span>Peak FDs · {roundFiveCountDisplay(telemetry.telemetryPeakOpenFds)} / {roundFiveCountDisplay(telemetry.telemetryFdSoftLimit)}</span>
        <span>Generator-owned event-loop peak · {telemetry.telemetryPeakEventLoopP99Ms === null ? 'N/A' : `${telemetry.telemetryPeakEventLoopP99Ms.toFixed(2)} ms`}</span>
        <span>Raw event-loop wall-lag peak · {telemetry.telemetryPeakRawEventLoopP99Ms === null ? 'N/A' : `${telemetry.telemetryPeakRawEventLoopP99Ms.toFixed(2)} ms`}</span>
        <span>External scheduling-lag peak · {telemetry.telemetryPeakExternalEventLoopP99Ms === null ? 'N/A' : `${telemetry.telemetryPeakExternalEventLoopP99Ms.toFixed(2)} ms`}</span>
        <span>Ephemeral-port reserve / lane · {roundFiveCountDisplay(telemetry.telemetryMinEphemeralPortReserve)}</span>
        <span>Advisory pacing signals · {telemetry.telemetryAdvisories.length ? telemetry.telemetryAdvisories.join(', ') : 'none'}</span>
      </div>}
      <div className="round5-explain-components" aria-label="Managed component disclosure">
        <strong>COMPONENT DISCLOSURE</strong>
        <p>Lakebase · included pooled endpoint · 0 extra per-bout pooling components · 0 per-bout pooling infrastructure changes.</p>
        <PoolingDisclosure session={session} awsEngineName={awsEngineName} v4={v4} />
      </div>
    </section>
  )
}

function roundFiveArenaLane(
  session: DemoSession,
  laneId: LaneId,
): DemoSession['lanes'][LaneId] {
  const runtimeLane = session.round5_runtime?.protocol === ROUND_FIVE_BELL_PROTOCOL
    ? session.round5_runtime.lanes[laneId]
    : undefined
  const fallbackLane = session.lanes[laneId]
  if (runtimeLane) {
    const projectedElapsed = (
      session.round5_clock_projection?.protocol === 'round5-clock-projection-v1'
      && session.round5_clock_projection.bell_id === session.round5_runtime?.bell_id
    )
      ? session.round5_clock_projection.elapsed_ms[laneId]
      : runtimeLane.elapsed_at_snapshot_ms
    const terminal = session.round5_runtime?.state !== 'running'
      || runtimeLane.phase === 'verified'
      || runtimeLane.phase === 'failed'
      || runtimeLane.phase === 'cancelled'
    const state: DemoSession['lanes'][LaneId]['state'] = runtimeLane.phase === 'verified'
      ? 'verified'
      : runtimeLane.phase === 'failed' || session.round5_runtime?.state === 'failed'
        ? 'failed'
        : runtimeLane.phase === 'cancelled'
          ? 'towelled'
          : runtimeLane.phase === 'holding'
            ? 'verifying'
            : 'connecting'
    return {
      ...fallbackLane,
      state,
      // Once the server stamps the exact-10,000-client gate the timed result is final,
      // so the big clock freezes at that stamp and never moves again for this
      // bell -- through the whole hold-check phase and any post-10k failure.
      // (The server also forces `elapsed_at_snapshot_ms` equal to the stamp, so
      // the projection agrees; this just makes the freeze explicit.)
      elapsed_ms: runtimeLane.bell_to_10000_observed_ms
        ?? (terminal ? runtimeLane.elapsed_at_snapshot_ms : projectedElapsed),
      elapsed_at_snapshot_ms: projectedElapsed,
      attempts: runtimeLane.held_clients || runtimeLane.clients_authenticated,
      status: runtimeLane.status,
      activity: {
        phase: runtimeLane.phase,
        wire_call: null,
      },
    }
  }
  const setupLane = isRoundFiveSetupEvidence(session.round5_setup)
    ? session.round5_setup?.lanes?.[laneId]
    : undefined
  if (isRoundFiveFanInEvidence(fallbackLane.evidence)) {
    const result = roundFiveLaneResult(fallbackLane)
    const held = result.held ?? result.authenticated ?? fallbackLane.attempts
    if (result.bounded) {
      return {
        ...fallbackLane,
        attempts: 0,
        elapsed_ms: null,
        status: 'Legacy scorecard decoded · current 10,000-client fan-in evidence not recorded',
      }
    }
    return {
      ...fallbackLane,
      attempts: held,
      elapsed_ms: result.timeToTargetMs ?? fallbackLane.elapsed_ms,
      status: fallbackLane.activity?.phase === 'hold'
        ? `${held.toLocaleString('en-US')} / 10,000 clients held · ${result.sampledQueriesSucceeded ?? 0} of ${ROUND_FIVE_SAMPLED_QUERIES} held-connection checks so far`
        : `${held.toLocaleString('en-US')} / 10,000 clients authenticated + held`,
    }
  }
  const setupState = setupLane?.state ?? 'pending'
  const state: DemoSession['lanes'][LaneId]['state'] = setupState === 'running'
    ? 'connecting'
    : setupState === 'verified'
      ? 'verified'
      : setupState === 'failed' || setupState === 'cleanup_failed'
        ? 'failed'
        : setupState === 'towelled'
          ? 'towelled'
          : 'sealed'
  // Only a running lane consumes the projected floor. Once a lane reaches any
  // terminal state, the exact callback latch is the stopped measurement. This
  // keeps refresh recovery from rewinding a silent setup phase without letting
  // a stale projection leak past a stop gate, failure, or towel.
  const elapsedCandidate = setupState === 'running'
    ? setupLane?.elapsed_at_snapshot_ms ?? setupLane?.setup_elapsed_ms
    : setupLane?.setup_elapsed_ms
  const elapsedMs = typeof elapsedCandidate === 'number'
    && Number.isFinite(elapsedCandidate)
    && elapsedCandidate >= 0
    ? elapsedCandidate
    : null
  // Counted from the run, not from t0, and never scored. Preparation is minutes of real work
  // -- native login, ordinary role, runner credential -- and it is outside the setup clock on
  // purpose. Showing nothing at all made it indistinguishable from a hang, which is how a live
  // round came to be abandoned two and a half minutes in with nothing actually wrong.
  // Both stamps are the server's, so this is the server's own view of how long preparation has
  // been running and carries no browser clock skew. It advances as snapshots arrive, which is
  // exactly when the rest of this card advances.
  const preparingSeconds = state === 'sealed' && session.run_started_at && session.updated_at
    ? Math.max(
      0,
      Math.round((Date.parse(session.updated_at) - Date.parse(session.run_started_at)) / 1000),
    )
    : null
  const status = state === 'sealed'
    ? preparingSeconds === null
      ? 'Untimed preparation · Setup clock has not started'
      : `Untimed preparation · ${preparingSeconds}s · Setup clock starts at the bell`
    : setupLane?.status?.trim()
      || (state === 'verified'
        ? 'Exact setup stop gate verified'
        : state === 'failed'
          ? 'Setup stop gate did not verify'
          : state === 'towelled'
            ? 'Setup stopped before verification'
            : 'Setup clock live')

  return {
    id: laneId,
    name: setupLane?.name || fallbackLane.name,
    state,
    elapsed_ms: elapsedMs,
    attempts: 0,
    status,
    error: null,
    activity: {
      phase: `setup_${setupState}`,
      wire_call: null,
    },
  }
}

/** The frozen-number label for a lane's "Time to 10,000" client-connection clock region. */
function roundFiveTimerCaption(verification: RoundFiveLaneVerification): string {
  // A lane that reached exactly 10,000 clients keeps its locked clock whether it
  // then verified, failed the hold, or was towelled: the time-to-10,000-client
  // clock is real. These captions read as "Time to 10,000 [clients]".
  if (verification.reachedTenK) return 'Time to 10,000 — stopped' // 10,000 clients
  if (verification.phase === 'failed' || verification.phase === 'towelled') return 'Time to 10,000 (not reached)' // 10,000 clients
  return 'Time to 10,000 (in progress)' // 10,000 clients
}

/**
 * The lane's "Hold checks" region: the second of the two on-screen regions every
 * Round 5 lane always shows (its sibling is the big "Time to 10,000" client-connection
 * clock). It exists to answer the one question the live demo kept raising -- why work
 * continues after the clock has stopped -- in plain language, without inventing
 * a hold countdown the runtime does not expose.
 *
 * Both lanes render this region at all times so the two never look asymmetric:
 * a lane still racing shows a greyed "Waiting to reach 10,000 clients", not an empty
 * space that reads as a stall or a finish-line flourish.
 */
function RoundFiveHoldChecks({
  verification,
  awaitingOtherLane,
  serverResetNote = '',
}: {
  verification: RoundFiveLaneVerification
  awaitingOtherLane: boolean
  /** `roundFiveServerResetNote`: said under a verified lane whose server reset a held client. */
  serverResetNote?: string
}) {
  const { phase, reachedTenK, heldConnectionChecksDone: done, heldConnectionChecksTotal: total } = verification
  const waiting = phase === 'ramping' || ((phase === 'failed' || phase === 'towelled') && !reachedTenK)
  return (
    <div className="lane-hold-checks" data-phase={phase} data-waiting={waiting} role="status" aria-live="polite">
      <p className="lane-hold-checks-title">Hold checks</p>
      {phase === 'verifying' && (
        // The 10,000 held client connections stay open through the 30-second hold.
        <>
          <p className="lane-hold-checks-line">Now holding all 10,000 connections for 30 seconds</p>
          <p className="lane-hold-checks-line">During hold · {done} / {total} checks on held connections</p>
        </>
      )}
      {phase === 'verified' && (
        awaitingOtherLane
          ? <p className="lane-hold-checks-line">This lane verified · waiting for the other</p>
          : <p className="lane-hold-checks-line">This lane verified</p>
      )}
      {phase === 'verified' && serverResetNote && (
        <p className="lane-hold-checks-line" data-server-reset="true">{serverResetNote}</p>
      )}
      {phase === 'failed' && (
        reachedTenK
          ? <p className="lane-hold-checks-line" data-failed="true">Failed during the 30-second hold</p>
          : <p className="lane-hold-checks-line" data-failed="true">Stopped before reaching 10,000 clients</p>
      )}
      {phase === 'towelled' && (
        // A towel is not a failure. If the lane already reached 10,000 the hold
        // was simply cut short by the operator; if it had not, it never reached.
        reachedTenK
          ? <p className="lane-hold-checks-line" data-interrupted="true">Hold not completed · towel thrown</p>
          : <p className="lane-hold-checks-line" data-waiting="true">Stopped before reaching 10,000 clients</p>
      )}
      {phase === 'ramping' && (
        <p className="lane-hold-checks-line" data-waiting="true">Waiting to reach 10,000 clients</p>
      )}
    </div>
  )
}

function RoundFivePartialEvidence({ session }: { session: DemoSession }) {
  const runtime = session.round5_runtime?.protocol === ROUND_FIVE_BELL_PROTOCOL
    ? session.round5_runtime
    : null
  if (!runtime || runtime.state === 'verified') return null
  return (
    <section className="round5-partial-evidence" aria-label="Round 5 partial evidence">
      <header>
        <strong>Unscored partial evidence</strong>
        <span>Clocks frozen at the terminal snapshot · no winner or margin</span>
      </header>
      <div>
        {(['lakebase', 'competitor'] as const).map((laneId) => {
          const lane = runtime.lanes[laneId]
          const peakHeld = Math.max(lane.held_clients, lane.peak_held_clients ?? 0)
          const name = session.round5_setup?.lanes?.[laneId]?.name
            ?? session.lanes[laneId].name
          return (
            <article key={laneId} data-corner={laneId === 'lakebase' ? 'red' : 'blue'}>
              <strong>{name}</strong>
              <span>{lane.clients_initiated.toLocaleString('en-US')} initiated</span>
              <span>{lane.clients_authenticated.toLocaleString('en-US')} authenticated</span>
              <span>{lane.held_clients.toLocaleString('en-US')} currently held</span>
              <span>{peakHeld.toLocaleString('en-US')} peak held retained</span>
              <span>{lane.sampled_queries_succeeded} of {ROUND_FIVE_SAMPLED_QUERIES} held-connection checks completed</span>
              <span>Release published · {lane.release_published_observed_ms == null ? 'pending' : preciseDuration(lane.release_published_observed_ms)}</span>
              <span>Runner observed release · {lane.runner_release_observed_ms == null ? 'pending' : preciseDuration(lane.runner_release_observed_ms)}</span>
              <span>First socket initiated · {lane.first_socket_initiated_observed_ms == null ? 'pending' : preciseDuration(lane.first_socket_initiated_observed_ms)}</span>
              <span>First client authenticated · {lane.first_client_authenticated_observed_ms == null ? 'pending' : preciseDuration(lane.first_client_authenticated_observed_ms)}</span>
              <small>{lane.phase === 'verified'
                ? `Independently verified at ${preciseDuration(lane.bell_to_10000_observed_ms ?? lane.elapsed_at_snapshot_ms)}`
                : `Stopped at ${preciseDuration(lane.elapsed_at_snapshot_ms)} · target not verified`}</small>
            </article>
          )
        })}
      </div>
    </section>
  )
}

export function RoundFiveProof({
  session,
  roundNumber,
  error,
  liveEvidenceConnected,
  uiReview,
  sound = true,
  onToggleSound = () => {},
  hasNextRound,
  commentaryOpen,
  onContinue,
  onTowel = async () => {},
  cleanupPending = false,
  onRetryCleanup,
  onHome,
  onToggleCommentary,
  missedCalls = 0,
}: {
  session: DemoSession
  roundNumber: number
  error: string | null
  liveEvidenceConnected: boolean
  uiReview: boolean
  sound?: boolean
  onToggleSound?: () => void
  hasNextRound: boolean
  commentaryOpen: boolean
  onContinue: () => void
  onTowel?: () => Promise<void>
  cleanupPending?: boolean
  onRetryCleanup?: () => Promise<void> | void
  onHome: () => void
  onToggleCommentary: () => void
  /** Calls the play-by-play never got to make; see `RingsideCommentator`. */
  missedCalls?: number
}) {
  const [showRingsideTake, setShowRingsideTake] = useState(false)
  const [showShareReceipt, setShowShareReceipt] = useState(false)
  const [showInstantReplay, setShowInstantReplay] = useState(false)
  const [showCostRoom, setShowCostRoom] = useState(false)
  /* Backstage ring cleanup is fully decoupled from the end user. It now
     converges automatically (the server keeps reconciling the per-bout Proxy to
     confirmed-absent and rewarms without a human "Retry Cleanup"), so the
     end-user proof view never surfaces a cleanup/billing banner and never gates
     an action on it. The operator surface (`/readyz` `round5_cleanup_owed`)
     still carries the backstage state for ops. */
  const cleanupAbandoned: string | null = null
  const cleanupAllowsActions = cleanupAllowsTerminalActions(session)
  const v3Runtime = session.round5_runtime?.protocol === ROUND_FIVE_BELL_PROTOCOL
  const runtimeLanes = v3Runtime
    ? {
        lakebase: roundFiveArenaLane(session, 'lakebase'),
        competitor: roundFiveArenaLane(session, 'competitor'),
      }
    : null
  const presentationSession = runtimeLanes
    ? { ...session, lanes: runtimeLanes }
    : session
  const classified = classifyOutcome(presentationSession)
  const hasComparison = classified.contractComplete
  const shareable = classified.shareable
  const oneSidedSetupTowel = Boolean(session.towel)
    && classified.outcome.outcome_id === 'one_sided_setup_verified_towel'
  // A towel with a lane that finished its task before it landed: the only towel
  // with something to replay or post.
  const towelLaneFinished = classified.evidence.exactLane !== null
  const oneSidedExactLane = oneSidedSetupTowel ? classified.evidence.exactLane : null
  const oneSidedUnverifiedLane: LaneId | null = oneSidedExactLane === 'lakebase'
    ? 'competitor'
    : oneSidedExactLane === 'competitor' ? 'lakebase' : null
  const oneSidedLowerBound = oneSidedUnverifiedLane
    ? classified.evidence[oneSidedUnverifiedLane].lowerBoundMs
    : null
  const oneSidedSetupLead = oneSidedExactLane && oneSidedUnverifiedLane
    ? `${session.round5_setup?.lanes?.[oneSidedExactLane]?.name ?? session.lanes[oneSidedExactLane].name} verified first · ${session.round5_setup?.lanes?.[oneSidedUnverifiedLane]?.name ?? session.lanes[oneSidedUnverifiedLane].name} unverified${oneSidedLowerBound === null ? '' : ` beyond ${laneReceiptTime(oneSidedLowerBound)}`}`
    : 'Bout stopped · Setup clocks frozen'
  // No end-user "Retry cleanup" button: cleanup is automatic and never blocks.
  const showCleanupFallback = false
  if (uiReview || session.state !== 'failed' || v3Runtime) {
    const lakebaseSetupLane = runtimeLanes?.lakebase
      ?? roundFiveArenaLane(session, 'lakebase')
    const competitorSetupLane = runtimeLanes?.competitor
      ?? roundFiveArenaLane(session, 'competitor')
    // The bell runtime is the only path that drives the two-region live lane
    // (big "Time to 10,000" client-connection clock + "Hold checks"). Both lanes read their state
    // off it so they always share the same scaffold; a lane still racing shows a
    // greyed hold-checks region rather than a missing one.
    const bellRuntime = session.round5_runtime?.protocol === ROUND_FIVE_BELL_PROTOCOL
      ? session.round5_runtime
      : null
    const lakebaseVerification = bellRuntime ? roundFiveLaneVerification(bellRuntime.lanes.lakebase) : null
    const competitorVerification = bellRuntime ? roundFiveLaneVerification(bellRuntime.lanes.competitor) : null
    const lakebaseAwaitingOther = lakebaseVerification?.phase === 'verified'
      && competitorVerification?.phase !== 'verified'
    const competitorAwaitingOther = competitorVerification?.phase === 'verified'
      && lakebaseVerification?.phase !== 'verified'
    const verified = session.state === 'verified'
    const towelled = session.state === 'towelled'
    const failed = session.state === 'failed'
      || session.round5_runtime?.state === 'failed'
      || Boolean(session.round5_runtime && Object.values(session.round5_runtime.lanes).some(
        (lane) => lane.phase === 'failed',
      ))
    const liveEvidenceInterrupted = session.state === 'running' && !uiReview && !liveEvidenceConnected
    const verdict = roundFiveVerifiedVerdict(presentationSession)
    const recurringFanIn = roundFiveUsesFanIn(session)
    const explicitLegacy = roundFiveIsExplicitLegacy(session)
    return (
      <>
        <main className="proof-screen round5-arena" data-session-state={liveEvidenceInterrupted ? 'offline' : failed ? 'failed' : session.state}>
          <header className="proof-header">
            <HomeLogo className="home-logo-compact" onHome={onHome} />
            <div className="proof-title">
              <p>
                {recurringFanIn
                  ? session.round5_runtime?.protocol === ROUND_FIVE_BELL_PROTOCOL
                    ? `Round ${roundNumber} · One bell · Exact 10,000-client fan-in · 30s hold`
                    : `Round ${roundNumber} · Phase 1 setup supports · Phase 2 scores exact 10,000-client fan-in · 30s hold`
                  : explicitLegacy
                    ? `Round ${roundNumber} · Legacy scorecard · current 10,000-client fan-in evidence not recorded`
                    : `Round ${roundNumber} · Protocol evidence unavailable · no result inferred`}
              </p>
              <h1 style={titleFit(ROUND_FIVE_DISPLAY_TITLE)}>{ROUND_FIVE_DISPLAY_TITLE}</h1>
            </div>
            <div className="proof-state" data-state={liveEvidenceInterrupted ? 'offline' : failed ? 'failed' : session.state}>
              {uiReview ? 'UI review' : liveEvidenceInterrupted ? 'Live evidence reconnecting · clock live' : failed ? 'Failed' : stateLabel(session.state)}
            </div>
            <SoundToggle sound={sound} onToggle={onToggleSound} arena />
          </header>
          <div className="proof-lanes">
            <Lane
              lane={lakebaseSetupLane}
              fallbackLabel="Lakebase"
              fighterLabel="LB"
              corner="red"
              sessionState={session.state}
              liveEvidenceConnected={liveEvidenceConnected}
              uiReview={uiReview}
              animationFrameClock={session.round5_runtime?.protocol === ROUND_FIVE_BELL_PROTOCOL}
              sharedServerT0Clock
              clockFinal={session.round5_runtime?.lanes.lakebase.bell_to_10000_observed_ms != null}
              timerCaption={lakebaseVerification ? roundFiveTimerCaption(lakebaseVerification) : undefined}
              preserveTimerOnFailure={lakebaseVerification?.reachedTenK ?? false}
              holdChecks={lakebaseVerification
                ? (
                    <RoundFiveHoldChecks
                      verification={lakebaseVerification}
                      awaitingOtherLane={lakebaseAwaitingOther}
                      serverResetNote={roundFiveServerResetNote(session.lanes.lakebase)}
                    />
                  )
                : undefined}
              censoredMs={towelled ? roundFiveCensoredLowerBoundMilliseconds(session, 'lakebase') ?? undefined : undefined}
              notTimed={towelled
                // A lane that reached exactly 10,000 clients IS timed: its locked
                // time-to-10,000-client clock survives a towel thrown mid-hold. Only
                // a lane that never reached 10,000 clients and has no censored lower
                // bound is genuinely "not timed".
                && !(lakebaseVerification?.reachedTenK ?? false)
                && lakebaseSetupLane.state !== 'verified'
                && roundFiveCensoredLowerBoundMilliseconds(session, 'lakebase') === null}
            />
            <div className="lane-rule" aria-hidden="true"><span>VS</span></div>
            <Lane
              lane={competitorSetupLane}
              fallbackLabel={session.competitor.short_name}
              fighterLabel={fighterLabel(session.competitor.id)}
              corner="blue"
              sessionState={session.state}
              liveEvidenceConnected={liveEvidenceConnected}
              uiReview={uiReview}
              animationFrameClock={session.round5_runtime?.protocol === ROUND_FIVE_BELL_PROTOCOL}
              sharedServerT0Clock
              clockFinal={session.round5_runtime?.lanes.competitor.bell_to_10000_observed_ms != null}
              timerCaption={competitorVerification ? roundFiveTimerCaption(competitorVerification) : undefined}
              preserveTimerOnFailure={competitorVerification?.reachedTenK ?? false}
              holdChecks={competitorVerification
                ? (
                    <RoundFiveHoldChecks
                      verification={competitorVerification}
                      awaitingOtherLane={competitorAwaitingOther}
                      serverResetNote={roundFiveServerResetNote(session.lanes.competitor)}
                    />
                  )
                : undefined}
              censoredMs={towelled ? roundFiveCensoredLowerBoundMilliseconds(session, 'competitor') ?? undefined : undefined}
              notTimed={towelled
                // Same rule as the Lakebase lane: a locked 10,000 clients result is timed.
                && !(competitorVerification?.reachedTenK ?? false)
                && competitorSetupLane.state !== 'verified'
                && roundFiveCensoredLowerBoundMilliseconds(session, 'competitor') === null}
            />
          </div>
          {failed && <RoundFivePartialEvidence session={session} />}
          <footer className="proof-footer round5-arena-footer">
            {error && !verified && <p className="proof-error" role="alert">{error}</p>}
            {!uiReview && (
              <RingsideCommentator
                session={presentationSession}
                open={commentaryOpen}
                onToggle={onToggleCommentary}
                liveEvidenceConnected={verified || liveEvidenceConnected}
                missedCalls={missedCalls}
              />
            )}
            {verified ? (
              <>
                <div className="remembered" role="status" aria-atomic="true">
                  <span>{hasComparison ? recurringFanIn ? 'Verified exact 10,000-client fan-in comparison' : 'Legacy scorecard decoded · current fan-in not recorded' : 'Contract gate · no comparison'}</span>
                  <strong data-length={verdictLength(verdict)}>{verdict}</strong>
                </div>
                <p className="final-fairness">{recurringFanIn
                  ? session.round5_runtime?.protocol === ROUND_FIVE_BELL_PROTOCOL
                    ? 'One server bell to observed exact 10,000 held is scored · every lane holds for 30s · 64 held-connection checks per lane'
                    : 'Time to exactly 10,000 held clients is scored per lane on its own clock · setup is supporting · every lane holds its 10,000 for 30s · 64 held-connection checks per lane'
                  : explicitLegacy
                    ? 'Legacy scorecard decoded · current 10,000-client fan-in contract not recorded'
                    : 'Protocol evidence unavailable · no timing or fan-in claim inferred'}</p>
                {/* A verified Round 5 keeps its win. Backstage ring cleanup is
                    decoupled from the end user: it converges automatically and
                    is never surfaced here as a billing/attention banner, and it
                    never gates Share / Instant Replay / What it cost / Next. */}
                {!uiReview && !cleanupAllowsActions && (
                  <button className="proof-ringside" onClick={() => setShowRingsideTake(true)}>Select · Explain to the room</button>
                )}
                {!uiReview && cleanupAllowsActions && (
                  <div className="proof-actions">
                    {shareable && <button className="proof-replay" onClick={() => setShowInstantReplay(true)}>Select · Instant replay</button>}
                    <button className="proof-ringside" onClick={() => setShowRingsideTake(true)}>Select · Explain to the room</button>
                    {shareable && <button className="proof-cost" onClick={() => setShowCostRoom(true)}>Select · What it cost</button>}
                    <div className="proof-actions-primary">
                      {shareable && <button className="proof-share" onClick={() => setShowShareReceipt(true)}>Start · Share the receipt</button>}
                      <button className="proof-next" onClick={onContinue}>A · {hasNextRound ? 'Next round' : 'Fight card'}</button>
                    </div>
                  </div>
                )}
              </>
            ) : towelled ? (
              <>
                <div className="remembered" role="status" aria-label={bellRuntime ? 'Round 5 fan-in status' : 'Round 5 setup status'} aria-atomic="true">
                  <span>{bellRuntime ? 'Bout stopped · Clocks to 10,000 clients frozen' : oneSidedSetupLead}</span>
                  <strong data-length={verdictLength(oneSidedSetupTowel
                    ? 'No declared winner · comparison incomplete · margin N/A'
                    : classified.headline)}>{oneSidedSetupTowel
                    ? 'No declared winner · comparison incomplete · margin N/A'
                    : classified.headline}</strong>
                </div>
                <TowelControl
                  session={session}
                  uiReview={uiReview}
                  onTowel={onTowel}
                  onRetryCleanup={onRetryCleanup}
                />
                {/* A posted towel is terminal the instant it lands. The same
                    post-bout action row every other terminal outcome shows
                    appears immediately -- it does not wait for cleanup to
                    settle, for `ready`, or for a verified win. The ringside
                    explanation reads the towelled/comparison-incomplete evidence
                    and never presents it as a win; Next round returns to the
                    fight card. Instant replay and the shared receipt appear, as
                    in every other round, only when a lane finished: a receipt
                    of a towel nobody finished has nothing to post. Not
                    `shareable`, which a Round 5 towel never is -- it declares no
                    comparison even when one lane finished its hold. */}
                {!uiReview && (
                  <div className="proof-actions">
                    {towelLaneFinished && <button className="proof-replay" onClick={() => setShowInstantReplay(true)}>Select · Instant replay</button>}
                    <button className="proof-ringside" onClick={() => setShowRingsideTake(true)}>Select · Explain to the room</button>
                    <div className="proof-actions-primary">
                      {towelLaneFinished && <button className="proof-share" onClick={() => setShowShareReceipt(true)}>Start · Share the receipt</button>}
                      <button type="button" className="proof-next" onClick={onContinue}>A · {hasNextRound ? 'Next round' : 'Fight card'}</button>
                    </div>
                  </div>
                )}
              </>
            ) : failed ? (
              <>
                <div className="remembered" role="status" aria-label="Round 5 setup status" aria-atomic="true">
                  <span>Bout stopped · cleanup underway</span>
                  <strong data-length="long">Partial counters and elapsed time are unscored evidence · no winner or margin</strong>
                </div>
                {cleanupAbandoned && (
                  <div className="cleanup-abandoned" data-state="failed" role="alert">
                    <strong>{CLEANUP_ABANDONED_TITLE}</strong>
                    <span>{cleanupAbandoned}</span>
                  </div>
                )}
                {showCleanupFallback && (
                  <button
                    className="round5-retry-cleanup"
                    disabled={cleanupPending}
                    onClick={onRetryCleanup}
                  >
                    B · {cleanupPending ? 'Retrying cleanup…' : 'Retry cleanup'}
                  </button>
                )}
              </>
            ) : (
              <>
                {bellRuntime ? (
                  <div className="round5-live-explainer" role="status" aria-label="Round 5 live explainer">
                    <p className="round5-live-verdict">No winner until both lanes verify</p>
                    <p className="round5-live-copy">
                      Each lane holds all 10,000 client connections for 30 seconds while 64 checks run on the held connections.
                    </p>
                  </div>
                ) : (
                  <div className="fairness">
                    <span aria-hidden="true">◆</span>
                    {explicitLegacy
                      ? 'Legacy scorecard · current 10,000-client fan-in evidence not recorded'
                      : 'Protocol evidence unavailable · no result inferred'}
                    <span aria-hidden="true">◆</span>
                  </div>
                )}
                <TowelControl
                  session={session}
                  uiReview={uiReview}
                  onTowel={onTowel}
                  onRetryCleanup={onRetryCleanup}
                />
              </>
            )}
          </footer>
          <div className="proof-scanlines" aria-hidden="true" />
        </main>
        {showInstantReplay && <InstantReplay session={session} roundNumber={roundNumber} onClose={() => setShowInstantReplay(false)} />}
        {showRingsideTake && <RingsideTake session={session} onClose={() => setShowRingsideTake(false)} />}
        {showCostRoom && <CostRoom session={session} onClose={() => setShowCostRoom(false)} />}
        {showShareReceipt && <ShareReceipt session={session} roundNumber={roundNumber} kind="round" onClose={() => setShowShareReceipt(false)} />}
      </>
    )
  }
  const terminal = session.state === 'failed'
  const cleanupFailed = session.state === 'failed'
    && session.round5_setup?.state === 'cleanup_failed'
  const setupSkew = typeof session.round5_setup?.workflow_launch_skew_ms === 'number'
    && Number.isFinite(session.round5_setup.workflow_launch_skew_ms)
    ? `${session.round5_setup.workflow_launch_skew_ms.toFixed(3)} ms`
    : 'N/A'
  const awsEngineName = session.competitor.short_name
  const setupResults = {
    lakebase: roundFiveSetupLaneResult(session, 'lakebase'),
    competitor: roundFiveSetupLaneResult(session, 'competitor'),
  }
  const setupStateLabel = (result: typeof setupResults.lakebase) => (
    terminal && result.state === 'verified' && !result.stopGateExact
      ? 'progress reached · not finalized'
      : result.state
  )
  const setupValidated = Boolean(
    session.round5_setup?.setup_validated
    && setupResults.lakebase.verified
    && setupResults.competitor.verified,
  )
  const exactSetupLane: LaneId | null = setupResults.lakebase.verified
    !== setupResults.competitor.verified
    ? setupResults.lakebase.verified ? 'lakebase' : 'competitor'
    : null
  const unfinishedSetupLane: LaneId | null = exactSetupLane === 'lakebase'
    ? 'competitor'
    : exactSetupLane === 'competitor' ? 'lakebase' : null
  const recurringFanIn = roundFiveUsesFanIn(session)
  const compactResult = cleanupFailed
    ? 'BACKSTAGE RECOVERY'
    : session.state === 'failed'
      ? session.round5_runtime?.protocol === ROUND_FIVE_BELL_PROTOCOL
        ? 'BOUT STOPPED'
        : oneSidedSetupTowel || exactSetupLane
        ? 'ONE SETUP VERIFIED'
        : setupValidated
          ? recurringFanIn ? '10K FAN-IN NOT VERIFIED' : 'LEGACY SCORECARD'
          : 'SETUP NOT VERIFIED'
      : 'SETUP IN PROGRESS'
  /* Same order of preference the remembered result uses: the server's sentence
     if it sent one, ours only if it did not.

     The fallback stays as written, because it is still true of the case that
     reaches it. `cleanup_failed` is set both while retries are running and
     once they have been abandoned; only the abandoned one carries a
     diagnostic, so "retrying backstage" describes exactly the sessions that
     fall through to it. */
  const compactReason = cleanupFailed
    ? cleanupAbandoned ?? 'Automatic cleanup is retrying backstage. The ring stays protected until a clean baseline is verified.'
    : session.state === 'failed'
      ? session.round5_runtime?.protocol === ROUND_FIVE_BELL_PROTOCOL
        ? 'Bout stopped · cleanup underway. Partial counters remain visible as unscored evidence; no winner or margin was declared.'
        : oneSidedSetupTowel
        ? classified.headline
        : exactSetupLane && unfinishedSetupLane
          ? `${session.round5_setup?.lanes?.[exactSetupLane]?.name ?? session.lanes[exactSetupLane].name} setup verified ${roundFiveSetupElapsedDisplay(setupResults[exactSetupLane])}. ${session.round5_setup?.lanes?.[unfinishedSetupLane]?.name ?? session.lanes[unfinishedSetupLane].name} not verified. ${recurringFanIn ? 'The exact dual-10,000-client fan-in did not run' : 'The current 10,000-client fan-in was not recorded by this legacy scorecard'}; no declared winner, comparison incomplete, margin N/A.`
        : setupValidated
        ? recurringFanIn
          ? 'Pooled-path setup completed, but the exact dual-10,000-client fan-in did not pass every proof gate. No winner was declared.'
          : 'Legacy scorecard decoded, but the current 10,000-client fan-in result was not recorded. No fan-in winner was declared.'
        : 'Both lanes did not reach the exact setup stop gate. No timing comparison was declared.'
      : setupValidated
        ? recurringFanIn
          ? 'Both independent one-bell pipelines are running toward exact 10,000 held.'
          : 'Both pooled-path setup workflows verified in a legacy scorecard. Current 10,000-client fan-in evidence was not recorded.'
        : `Lakebase and ${awsEngineName} are completing their setup workflows. Timing stops only after each exact transaction verifies.`

  return (
    <>
      <main className="round5-screen" data-session-state={session.state} data-layout="compact">
        <header className="round5-header">
          <HomeLogo className="home-logo-compact" onHome={onHome} />
          <div>
            <p>Round {roundNumber} · Built-in pool · {byCompetitor(session.competitor.id, { aurora: 'Added RDS Proxy', rds: 'Added RDS Proxy', azure: 'Switched-on PgBouncer', alloydb: 'Switched-on managed pool' })}</p>
            <h1>{ROUND_FIVE_DISPLAY_TITLE}</h1>
            <p className="round5-matchup"><strong>Lakebase</strong><span>vs</span><strong>{session.lanes.competitor.name}</strong></p>
          </div>
          <strong>{uiReview ? 'UI REVIEW' : cleanupFailed ? 'Backstage recovery' : stateLabel(session.state)}</strong>
          <SoundToggle sound={sound} onToggle={onToggleSound} arena />
        </header>

        <div className="round5-compact-body">
            <RoundFivePartialEvidence session={session} />
            <section className="round5-result-card" aria-label="Round 5 setup status" role="status">
              <p>PRIMARY SETUP RESULT</p>
              <h2>{compactResult}</h2>
              <p className="round5-result-reason">{compactReason}</p>
              <details className="round5-technical-details">
                <summary>Technical details</summary>
                <dl>
                  <div><dt>Lakebase setup</dt><dd>{setupStateLabel(setupResults.lakebase)} · stop gate {setupResults.lakebase.stopGateExact ? 'exact' : 'not verified'}</dd></div>
                  <div><dt>{awsEngineName} setup</dt><dd>{setupStateLabel(setupResults.competitor)} · stop gate {setupResults.competitor.stopGateExact ? 'exact' : 'not verified'}</dd></div>
                  <div><dt>Workflow launch skew</dt><dd>{setupSkew}</dd></div>
                </dl>
                <p>{byCompetitor(session.competitor.id, {
                  aurora: ROUND_FIVE_SETUP_SENTENCE_AWS,
                  rds: ROUND_FIVE_SETUP_SENTENCE_AWS,
                  azure: 'Lakebase uses its included pooled endpoint. The selected Azure path switches on the server’s built-in PgBouncer and raises its client limit; the client credential is sealed before the clock.',
                  alloydb: 'Lakebase uses its included pooled endpoint. The selected GCP path switches on AlloyDB’s managed connection pool and raises its client limit in one instance update; the client credential is sealed before the clock.',
                })}</p>
              </details>
              <TowelControl session={session} uiReview={uiReview} onTowel={onTowel} />
              {!uiReview && (terminal || showCleanupFallback) && (
                <div className="round5-compact-actions">
                  {showCleanupFallback && (
                    <button
                      className="round5-retry-cleanup"
                      disabled={cleanupPending}
                      onClick={onRetryCleanup}
                    >
                      B · {cleanupPending ? 'Retrying cleanup…' : 'Retry cleanup'}
                    </button>
                  )}
                  <button className="proof-ringside" onClick={() => setShowRingsideTake(true)}>Select · Explain to the room</button>
                  {!cleanupFailed && terminal && cleanupAllowsActions && (
                    <button className="round5-next" onClick={onContinue}>A · {hasNextRound ? 'Next round' : 'Fight card'}</button>
                  )}
                </div>
              )}
            </section>
          </div>
        <div className="proof-scanlines" aria-hidden="true" />
      </main>
      {showRingsideTake && <RingsideTake session={session} onClose={() => setShowRingsideTake(false)} />}
    </>
  )
}

function scoreText(value: string): string {
  const numeric = Number(value)
  return Number.isFinite(numeric) ? numeric.toFixed(2) : value
}

export function Proof({
  session,
  roundNumber,
  task,
  competitor,
  error,
  liveEvidenceConnected,
  uiReview,
  sound,
  onToggleSound,
  hasNextRound,
  onContinue,
  onRedo,
  onTowel,
  onHome,
  commentaryOpen,
  onToggleCommentary,
  missedCalls = 0,
}: {
  session: DemoSession
  roundNumber: number
  task: string
  competitor: string
  error: string | null
  liveEvidenceConnected: boolean
  uiReview: boolean
  sound: boolean
  onToggleSound: () => void
  hasNextRound: boolean
  onContinue: () => void
  onRedo: () => void
  onTowel: () => Promise<void>
  onHome: () => void
  commentaryOpen: boolean
  onToggleCommentary: () => void
  /** Calls the play-by-play never got to make; see `RingsideCommentator`. */
  missedCalls?: number
}) {
  const complete = session.state === 'verified' || session.state === 'towelled' || session.state === 'failed'
  const failedOwnedArtifactRound = session.state === 'failed'
    && (session.round.id === 'make_schema_change_safely' || session.round.id === 'recover_deleted_order')
  const genericRedoAllowed = session.round.redo?.policy === 'show'
    || session.round.redo?.policy === 'optional'
  const roundOneIdleClockLive = session.round.id === 'wake_idle_app'
    && session.cooldown?.state === 'watching'
  const capabilityGap = session.lanes.competitor.state === 'not_supported'
  const liveEvidenceInterrupted = !uiReview
    && session.state === 'running'
    && !liveEvidenceConnected
  const cleanupAllowsActions = cleanupAllowsTerminalActions(session)
  const classified = classifyOutcome(session)
  const shareable = classified.shareable
  const [showRingsideTake, setShowRingsideTake] = useState(false)
  const [showShareReceipt, setShowShareReceipt] = useState(false)
  const [showInstantReplay, setShowInstantReplay] = useState(false)
  const [showCostRoom, setShowCostRoom] = useState(false)
  // A finished bout keeps the error that ended it, or a stream blip, out of the
  // footer: the verdict already says how it ended. The refusal of something
  // pressed here afterwards -- a re-do, a cleanup retry -- has nowhere else to
  // appear. Both handlers clear the error before they ask, so after such a press
  // `error` holds only that press's answer.
  const [pressedWhenFinished, setPressedWhenFinished] = useState<string | null>(null)
  const markFinishedPress = () => { if (complete) setPressedWhenFinished(session.id) }
  const actionsBar = !uiReview && complete && proofNavigationAllowsExit(session)
  const finishedPressError = complete && error !== null && pressedWhenFinished === session.id
  // Rounds 4 and 6 name their lanes by their databases, and the lanes differ by
  // the integration that moves the data, so each lane shows its stack. Without the
  // AWS lane the blue corner says so instead of borrowing Round 1's scale-to-zero
  // wording.
  const roundFour = isRoundFour(session)
  const roundSix = isRoundSix(session)
  const racesAwsLane = roundFour || roundSix
  const capabilityCopy: { title: string, detail: string } | undefined = racesAwsLane
    ? {
        title: `Lakebase measured live · Round ${roundFour ? '4' : '6'}’s ${cloudOf(session)} lane is not installed here`,
        detail: `Only Lakebase ran, so there is no ${cloudOf(session)} clock and no margin`,
      }
    // Round 1's note: RDS's words are the note's own defaults.
    : byCompetitor<{ title: string, detail: string } | undefined>(session.competitor.id, {
        aurora: undefined,
        rds: undefined,
        azure: {
          title: 'Lakebase measured live · Azure PostgreSQL capability checked before the bell',
          detail: 'Azure PostgreSQL has no automatic scale-to-zero wake, so there is no Azure PostgreSQL timer',
        },
        alloydb: {
          title: 'Lakebase measured live · AlloyDB capability checked before the bell',
          detail: 'AlloyDB has no automatic scale-to-zero wake, so there is no AlloyDB timer. An instance stopped by its activation policy came back in about seven minutes when measured once, and only an operator’s command brings it back',
        },
      })
  const stack = (laneId: LaneId) => roundFour
    ? roundFourLaneLabel(session, laneId)
    : roundSix
      ? roundSixLaneLabel(session, laneId)
      : undefined
  // Round 6 is the last round, and a verified one opens the six-round recap.
  const finalRecap = roundSix && session.state === 'verified'
  // A lane toweled before its clock started (Round 4 or 6 before its bell) has
  // no lower bound to show and is untimed, not zero.
  const untimed = (laneId: LaneId) => session.lanes[laneId].state === 'towelled'
    && classified.evidence[laneId].lowerBoundMs === null
  return (
    <main className="proof-screen" data-session-state={liveEvidenceInterrupted ? 'offline' : session.state}>
      <header className="proof-header">
        <HomeLogo className="home-logo-compact" onHome={onHome} />
        <div className="proof-title"><p>Round {roundNumber} · Live competitive proof</p><h1 style={titleFit(task)}>{task}</h1></div>
        <div className="proof-state" data-state={liveEvidenceInterrupted ? 'offline' : session.state}>
          {uiReview ? 'UI review' : liveEvidenceInterrupted ? 'Proof paused · reconnecting' : stateLabel(session.state)}
        </div>
        <SoundToggle sound={sound} onToggle={onToggleSound} arena />
      </header>
      <div className="proof-lanes">
        <Lane
          lane={roundSixDisplayLane(session, 'lakebase')}
          fallbackLabel="Lakebase"
          fighterLabel="LB"
          corner="red"
          sessionState={session.state}
          liveEvidenceConnected={liveEvidenceConnected}
          uiReview={uiReview}
          censoredMs={classified.evidence.lakebase.lowerBoundMs ?? undefined}
          notTimed={untimed('lakebase')}
          stack={stack('lakebase')}
        />
        <div className="lane-rule" aria-hidden="true"><span>VS</span></div>
        <Lane
          lane={roundSixDisplayLane(session, 'competitor')}
          fallbackLabel={competitor}
          fighterLabel={fighterLabelForName(competitor)}
          corner="blue"
          sessionState={session.state}
          liveEvidenceConnected={liveEvidenceConnected}
          uiReview={uiReview}
          censoredMs={classified.evidence.competitor.lowerBoundMs ?? undefined}
          notTimed={untimed('competitor')}
          stack={stack('competitor')}
          unsupportedLabel={racesAwsLane ? 'Not installed' : undefined}
        />
      </div>
      <footer className="proof-footer" data-capability={capabilityGap}>
        {error && (!complete || (finishedPressError && !actionsBar)) && <p className="proof-error" role="alert">{error}</p>}
        {uiReview ? (
          <div className="proof-review"><strong>No measurement recorded</strong><span>{capabilityGap && !racesAwsLane ? 'UI review · RDS capability not checked live · No result' : 'UI review · No database connections · No result'}</span></div>
        ) : complete ? (
          <div className="remembered" role="status" aria-atomic="true">
            <span>{classified.formalWinner === null ? 'Outcome incomplete' : 'Verified outcome'}</span>
            <strong data-length={verdictLength(verdictBandOutcome(session))}>{verdictBandOutcome(session)}</strong>
          </div>
        ) : capabilityGap ? (
          <CapabilityNote {...capabilityCopy} />
        ) : null /* No fair-start contract on this screen, armed, running or
            finished: as a strip it crowded the commentator, and under the verdict it
            was the same row again. Instant Replay's Fair start row and the receipt
            state it. */}
        {!uiReview && complete && capabilityGap && <CapabilityNote compact {...capabilityCopy} />}
        {/* A towel posts the terminal result immediately while auxiliary
            receipt actions remain cleanup-gated. The strip therefore keeps its
            own "Explain" route until cleanup settles; Next is independently
            available from the shared terminal-navigation rule below. */}
        {!uiReview && complete && (
          <RingsideMeanings
            session={session}
            onExplain={cleanupAllowsActions ? undefined : () => setShowRingsideTake(true)}
          />
        )}
        <TowelControl
          session={session}
          uiReview={uiReview}
          disabled={!liveEvidenceConnected}
          onTowel={async () => { markFinishedPress(); await onTowel() }}
        />
        {actionsBar && (
          <div className="proof-actions">
            {/* In the sticky bar, so it is on screen wherever the footer is
                scrolled: at 1280x720 the footer must scroll to reach Retry cleanup. */}
            {finishedPressError && <p className="proof-error" role="alert">{error}</p>}
            {cleanupAllowsActions && ((session.state === 'verified' && genericRedoAllowed) || failedOwnedArtifactRound) && (
              <div className="starred-redo-action">
                <button
                  className="proof-redo"
                  onClick={() => { markFinishedPress(); onRedo() }}
                  aria-label={roundOneIdleClockLive ? 'Re-do round — back to idle clock already live' : undefined}
                >
                  B · {failedOwnedArtifactRound
                    ? session.round.id === 'recover_deleted_order' ? 'Clear recovery corner' : 'Clear test corner'
                    : roundOneIdleClockLive
                      ? 'BACK TO IDLE · LIVE'
                    : `${session.round.redo?.badge ? `${session.round.redo.badge} · ` : ''}${session.round.redo?.label ?? 'RE-DO ROUND'}`}
                </button>
              </div>
            )}
            {cleanupAllowsActions && <button className="proof-replay" onClick={() => setShowInstantReplay(true)}>Select · Instant replay</button>}
            {cleanupAllowsActions && <button className="proof-ringside" onClick={() => setShowRingsideTake(true)}>Select · Explain to the room</button>}
            {cleanupAllowsActions && shareable && <button className="proof-cost" onClick={() => setShowCostRoom(true)}>Select · What it cost</button>}
            {/* The two that end a bout -- post it, or move on -- on their own row. */}
            <div className="proof-actions-primary">
              {cleanupAllowsActions && shareable && <button className="proof-share" onClick={() => setShowShareReceipt(true)}>Start · Share the receipt</button>}
              <button
                type="button"
                className="proof-next"
                title={finalRecap
                  ? 'Continue to the six-round recap'
                  : hasNextRound ? 'Continue to the next round' : 'Return to the fight card'}
                onClick={onContinue}
              >
                A · {finalRecap ? 'Next · Final recap' : 'Next round'}
              </button>
            </div>
          </div>
        )}
        {!uiReview && !complete && !session.towel && (
          <RingsideCommentator
            session={session}
            open={commentaryOpen}
            onToggle={onToggleCommentary}
            missedCalls={missedCalls}
          />
        )}
      </footer>
      {showInstantReplay && <InstantReplay session={session} roundNumber={roundNumber} onClose={() => setShowInstantReplay(false)} />}
      {showRingsideTake && <RingsideTake session={session} onClose={() => setShowRingsideTake(false)} />}
      {showCostRoom && <CostRoom session={session} onClose={() => setShowCostRoom(false)} />}
      {showShareReceipt && <ShareReceipt session={session} roundNumber={roundNumber} kind="round" onClose={() => setShowShareReceipt(false)} />}
      <div className="proof-scanlines" aria-hidden="true" />
    </main>
  )
}

function TowelControl({
  session,
  uiReview,
  disabled = false,
  onTowel,
  onRetryCleanup,
}: {
  session: DemoSession
  uiReview: boolean
  disabled?: boolean
  onTowel: () => Promise<void>
  onRetryCleanup?: () => Promise<void> | void
}) {
  const [submitting, setSubmitting] = useState(false)
  if (uiReview) return null
  if (session.towel) {
    const retry = isRoundFive(session) && onRetryCleanup
      ? async () => { await onRetryCleanup() }
      : onTowel
    return <TowelProgress session={session} onRetry={retry} />
  }
  if (session.state !== 'running') return null
  const submit = async () => {
    if (submitting) return
    setSubmitting(true)
    try {
      await onTowel()
    } finally {
      setSubmitting(false)
    }
  }
  return (
    <div className="towel-call">
      <button className="proof-towel" disabled={submitting || disabled} onClick={submit}>
        {disabled ? 'BACKEND OFFLINE · RECONNECTING' : submitting ? 'TOWEL IN...' : 'B · Throw in the Towel'}
      </button>
    </div>
  )
}

function TowelProgress({ session, onRetry }: { session: DemoSession; onRetry: () => Promise<void> }) {
  const towel = session.towel
  if (!towel) return null
  const failed = towel.state === 'failed'
  const recoveryRound = session.round.id === 'recover_deleted_order'
  const roundFive = isRoundFive(session)
  const title = towel.state === 'stopping'
    ? 'TOWEL IN...'
    : towel.state === 'cleaning'
      ? recoveryRound ? 'Cleaning owned recovery environments' : 'Result posted · Cleanup backstage'
      : towel.state === 'ready'
        ? 'Toweled · Result frozen'
        : CLEANUP_ABANDONED_TITLE
  const detail = failed
    ? towel.cleanup_failure ?? CLEANUP_ABANDONED_FALLBACK
    : roundFiveBellRuntime(session)
      ? 'Time to 10,000 held clients and hold checks preserved · No declared winner · Margin N/A'
    : roundFive
      ? towel.state === 'stopping'
        ? 'Freezing exact setup stops and censored post-T0 lower bounds · No declared winner · comparison incomplete · margin N/A'
        : towel.state === 'cleaning'
          ? 'Removing only run-owned setup artifacts · Exact setup evidence stays frozen · No declared winner · comparison incomplete · margin N/A'
          : 'Exact setup evidence frozen · No declared winner · comparison incomplete · margin N/A'
    : towel.state === 'stopping'
      ? `Server cutoff ${laneReceiptTime(towelCutoffMs(session))} · Freezing exact evidence`
      : recoveryRound
        ? 'Only run-owned recovery environments are being removed · Cleanup continues backstage under this round lease'
        : 'Verified results stay exact · Unfinished lanes stay lower bounds'
  return (
    <div className="towel-progress" data-state={towel.state} role={failed ? 'alert' : 'status'} aria-live="polite">
      <strong>{title}</strong>
      <span>{detail}</span>
      {towel.restore_started && <em>{competitorCloud(session.competitor.id).toUpperCase()} RESTORE ALREADY IN MOTION · SAFE CLEANUP MAY TAKE MINUTES</em>}
      {failed && <button className="proof-towel-retry" onClick={onRetry}>B · Retry cleanup</button>}
    </div>
  )
}

interface ReplayCall {
  label: string
  code: string
  note?: string
}

// Capability rounds publish their proof facts on the lane evidence map rather
// than as scored metrics. Anything absent stays an em dash instead of becoming
// an invented value.
function laneEvidenceText(lane: LaneSnapshot, key: string): string {
  const evidence = lane.evidence
  const value = evidence && typeof evidence === 'object'
    ? (evidence as Record<string, unknown>)[key]
    : undefined
  return value === null || value === undefined || value === '' ? '—' : String(value)
}

function replayMsText(lane: LaneSnapshot, key: string): string {
  const evidence = lane.evidence
  const raw = evidence && typeof evidence === 'object'
    ? (evidence as Record<string, unknown>)[key]
    : undefined
  const value = typeof raw === 'number' || typeof raw === 'string' ? Number(raw) : Number.NaN
  return Number.isFinite(value) && value >= 0 ? preciseDuration(value) : '—'
}

interface ReplayStep {
  summary: string
  lakebase: ReplayCall[]
  competitor: ReplayCall[]
  shared?: ReplayCall[]
}

function replaySteps(session: DemoSession): ReplayStep[] {
  if (session.round.id === 'wake_idle_app') {
    const competitorStart = session.lanes.competitor.state === 'not_supported'
      ? `${byCompetitor(session.competitor.id, { aurora: 'RDS', rds: 'RDS', azure: 'Azure PostgreSQL', alloydb: 'AlloyDB' })} capability checked: no automatic scale-to-zero or connection-triggered wake; no timer invented.`
      : 'Both control planes proved genuine scale zero before the bell.'
    const competitorStartCalls: ReplayCall[] = byCompetitor(session.competitor.id, {
      aurora: [
        { label: 'AWS topology', code: 'RDS.DescribeDBClusters(DBClusterIdentifier=<cluster>)' },
        { label: 'Writer check', code: 'RDS.DescribeDBInstances(DBInstanceIdentifier=<writer>)' },
        { label: 'Primary pause proof', code: 'RDS.DescribeEvents(SourceIdentifier=<cluster>, EventCategories=["serverless"])', note: 'Requires the exact “Successfully paused” writer event.' },
        { label: 'Fallback only', code: 'CloudWatch.GetMetricStatistics(MetricName="ServerlessDatabaseCapacity")', note: 'Used only when no qualifying pause event is available.' },
      ],
      rds: [
        { label: 'AWS capability check', code: 'RDS.DescribeDBInstances(DBInstanceIdentifier=<instance>)' },
        { label: 'No call by design', code: 'No PostgreSQL connection; no RDS timer started.', note: 'RDS PostgreSQL has no automatic scale-to-zero plus connection-triggered wake path.' },
      ],
      azure: [
        { label: 'No call by design', code: 'No PostgreSQL connection; no Azure PostgreSQL timer started.', note: 'Azure Database for PostgreSQL has no automatic scale-to-zero plus connection-triggered wake path.' },
      ],
      alloydb: [
        { label: 'No call by design', code: 'No PostgreSQL connection; no AlloyDB timer started.', note: 'AlloyDB has no automatic scale-to-zero plus connection-triggered wake path: an instance is stopped and started by its activation policy, and a start measured once took about seven minutes.' },
      ],
    })
    const competitorConnectCalls: ReplayCall[] = byCompetitor(session.competitor.id, {
      aurora: [
        { label: 'Credential lookup', code: 'SecretsManager.GetSecretValue(SecretId=<aurora-secret>)' },
        { label: 'PostgreSQL wire—not a cloud API', code: 'TLS connect → <aurora-writer>:5432' },
      ],
      rds: [{ label: 'No call by design', code: 'RDS lane is not eligible, so no connection or clock is started.' }],
      azure: [{ label: 'No call by design', code: 'Azure PostgreSQL lane is not eligible, so no connection or clock is started.' }],
      alloydb: [{ label: 'No call by design', code: 'AlloyDB lane is not eligible, so no connection or clock is started.' }],
    })
    const probeTransaction: ReplayCall[] = [
      { label: 'PostgreSQL wire—not a cloud API', code: 'INSERT INTO public.anti_demo_probe (probe_id, expected_value, created_at) VALUES (<nonce>, <value>, clock_timestamp())' },
      { label: 'PostgreSQL wire—not a cloud API', code: 'COMMIT' },
      { label: 'PostgreSQL wire—not a cloud API', code: 'SELECT expected_value FROM public.anti_demo_probe WHERE probe_id = <nonce>', note: 'The returned value must match the unique value generated for this run.' },
    ]
    const competitorProbe = byCompetitor(session.competitor.id, {
      aurora: probeTransaction,
      rds: [{ label: 'No call by design', code: 'RDS lane remains NOT TIMED.' }],
      azure: [{ label: 'No call by design', code: 'Azure PostgreSQL lane remains NOT TIMED.' }],
      alloydb: [{ label: 'No call by design', code: 'AlloyDB lane remains NOT TIMED.' }],
    })
    return [
      {
        summary: competitorStart,
        lakebase: [
          { label: 'Databricks control plane', code: 'databricks postgres get-endpoint <endpoint> -o json', note: 'Requires status.current_state = IDLE and disabled = false.' },
        ],
        competitor: competitorStartCalls,
      },
      {
        summary: 'One client released the same PostgreSQL transaction to both eligible lanes.',
        shared: [
          { label: 'Application API', code: 'POST /api/sessions/<session>/run' },
          { label: 'Live result stream', code: 'GET /api/sessions/<session>/events?after=<sequence>  (SSE)' },
          { label: 'Start barrier', code: 'time.monotonic_ns() → release both lane tasks', note: 'One in-process clock records the gap between lane start times.' },
        ],
        lakebase: [
          { label: 'Credential generation', code: 'databricks postgres generate-database-credential <endpoint> -o json' },
          { label: 'PostgreSQL wire—not a cloud API', code: 'TLS connect → <lakebase-host>:5432' },
        ],
        competitor: competitorConnectCalls,
      },
      {
        summary: 'Each lane committed a unique nonce, then read the same nonce back.',
        shared: [{ label: 'Same payload', code: 'probe_id=<same nonce> · expected_value=<same value>' }],
        lakebase: probeTransaction,
        competitor: competitorProbe,
      },
      {
        summary: 'Each clock stopped only when its own application transaction verified.',
        shared: [
          { label: 'Verified lane event', code: 'event: lane_update · state=verified · elapsed_ms=<monotonic elapsed>' },
          { label: 'Final receipt event', code: 'event: run_finished · state=verified' },
        ],
        lakebase: [{ label: 'Stop rule', code: 'Freeze Lakebase clock only after matching SELECT read-back.' }],
        competitor: byCompetitor(session.competitor.id, {
          aurora: [{ label: 'Stop rule', code: 'Freeze Aurora clock only after matching SELECT read-back.' }],
          rds: [{ label: 'Stop rule', code: 'No RDS clock exists for this capability gap.' }],
          azure: [{ label: 'Stop rule', code: 'No Azure PostgreSQL clock exists for this capability gap.' }],
          alloydb: [{ label: 'Stop rule', code: 'No AlloyDB clock exists for this capability gap.' }],
        }),
      },
    ]
  }
  if (session.round.id === 'make_schema_change_safely') {
    const competitorCopy = byCompetitor(session.competitor.id, {
      aurora: 'Aurora used a point-in-time copy-on-write clone and a new writer.',
      rds: 'RDS used a point-in-time restored instance.',
      azure: 'Azure PostgreSQL used a point-in-time restored server.',
      alloydb: 'AlloyDB used a point-in-time restore to a new cluster, then a new primary instance.',
    })
    const sourceChecks: ReplayCall[] = [
      { label: 'PostgreSQL wire—not a cloud API', code: 'SELECT customer_email, total_cents, status FROM public.orders WHERE order_id = <baseline-order>' },
      { label: 'PostgreSQL wire—not a cloud API', code: 'SELECT data_type, is_nullable FROM information_schema.columns WHERE table_name = \'orders\' AND column_name = \'delivery_instructions\'' },
    ]
    const competitorCreate: ReplayCall[] = byCompetitor(session.competitor.id, {
      aurora: [
        { label: 'AWS control plane', code: 'RDS.RestoreDBClusterToPointInTime(RestoreType="copy-on-write", UseLatestRestorableTime=true)' },
        { label: 'AWS control plane', code: 'RDS.CreateDBInstance(DBInstanceClass="db.serverless", Engine="aurora-postgresql")' },
        { label: 'Readiness polling', code: 'RDS.DescribeDBClusters(<clone>) + RDS.DescribeDBInstances(<writer>)' },
      ],
      rds: [
        { label: 'AWS control plane', code: 'RDS.RestoreDBInstanceToPointInTime(UseLatestRestorableTime=true)' },
        { label: 'Readiness polling', code: 'RDS.DescribeDBInstances(DBInstanceIdentifier=<restored-instance>)' },
      ],
      azure: [
        { label: 'Azure control plane', code: 'PUT flexibleServers/<copy> {createMode: "PointInTimeRestore", sourceServerResourceId: <source>, pointInTimeUTC: <now>}' },
        { label: 'Readiness polling', code: 'GET <Azure-AsyncOperation> until Succeeded' },
        { label: 'Azure control plane', code: 'PUT flexibleServers/<copy>/firewallRules/<rule>, one rule at a time', note: 'A restored server keeps none of its source’s firewall rules.' },
      ],
      alloydb: [
        { label: 'Google Cloud control plane', code: 'AlloyDB.clusters.restore(clusterId=<copy>, continuousBackupSource={cluster: <source>, pointInTime: <a few seconds before now>})', note: 'AlloyDB publishes no latest restorable time, so the restore request is the eligibility test; a point too new is refused and stepped back.' },
        { label: 'Google Cloud control plane', code: 'AlloyDB.instances.create(cluster=<copy>, instanceType=PRIMARY, machineConfig={cpuCount: 2}, authorizedExternalNetworks=<sealed networks>)', note: 'Flags and network settings do not ride a restore, so the copy’s primary is created with the round’s flags and the sealed networks in one call.' },
        { label: 'Readiness polling', code: 'AlloyDB.operations.get(<restore>), then AlloyDB.operations.get(<instance>), until done' },
      ],
    })
    const migration: ReplayCall[] = [
      { label: 'PostgreSQL wire—not a cloud API', code: 'ALTER TABLE public.orders ADD COLUMN delivery_instructions TEXT' },
      { label: 'PostgreSQL wire—not a cloud API', code: 'COMMIT' },
      { label: 'Schema verification', code: 'SELECT data_type, is_nullable FROM information_schema.columns WHERE column_name = \'delivery_instructions\'' },
    ]
    const appVerification: ReplayCall[] = [
      { label: 'PostgreSQL wire—not a cloud API', code: 'INSERT INTO public.orders (..., delivery_instructions) VALUES (<nonce>, ..., \'Leave at the front desk\')' },
      { label: 'PostgreSQL wire—not a cloud API', code: 'COMMIT' },
      { label: 'Application read-back', code: 'SELECT customer_email, total_cents, status, delivery_instructions FROM public.orders WHERE order_id = <nonce>' },
    ]
    const sourceIsolation: ReplayCall[] = [
      ...sourceChecks,
      { label: 'Leak check', code: 'SELECT count(*) FROM public.orders WHERE order_id = <nonce>', note: 'Must return 0 in the source.' },
    ]
    return [
      {
        summary: 'Both sources were checked against the same clean schema and baseline row.',
        shared: [{ label: 'Application API', code: 'POST /api/sessions/<session>/run' }],
        lakebase: sourceChecks,
        competitor: sourceChecks,
      },
      {
        summary: `Lakebase used a native branch. ${competitorCopy}`,
        lakebase: [
          { label: 'Databricks control plane', code: 'databricks postgres create-branch <project> <branch> --json <source-branch-spec>' },
          { label: 'Databricks control plane', code: 'databricks postgres create-endpoint <branch> <endpoint> --json <autoscaling-spec>' },
          { label: 'Readiness polling', code: 'databricks postgres get-endpoint <endpoint> -o json' },
        ],
        competitor: competitorCreate,
      },
      {
        summary: 'The same nullable ALTER TABLE ran only inside each isolated copy.',
        lakebase: migration,
        competitor: migration,
      },
      {
        summary: 'The same application write committed and read back in each copy.',
        shared: [{ label: 'Same payload', code: 'order_id=<same nonce> · delivery_instructions=<same value>' }],
        lakebase: appVerification,
        competitor: appVerification,
      },
      {
        summary: 'Each source was checked again to prove the schema and nonce never leaked.',
        shared: [{ label: 'Final result stream', code: 'event: lane_update → event: run_finished  (SSE)' }],
        lakebase: sourceIsolation,
        competitor: sourceIsolation,
      },
    ]
  }
  if (session.round.id === 'recover_deleted_order') {
    const competitorRestore: ReplayCall[] = byCompetitor(session.competitor.id, {
      aurora: [
        { label: 'Recovery request', code: 'RDS.RestoreDBClusterToPointInTime(RestoreToTime=<recovery_at>)  // full-copy default' },
        { label: 'Writer request', code: 'RDS.CreateDBInstance(DBClusterIdentifier=<recovery-cluster>, DBInstanceClass="db.serverless")' },
        { label: 'Recovery readiness', code: 'RDS.DescribeDBClusters + RDS.DescribeDBInstances' },
      ],
      rds: [
        { label: 'Recovery request', code: 'RDS.RestoreDBInstanceToPointInTime(RestoreToTime=<recovery_at>)' },
        { label: 'Recovery readiness', code: 'RDS.DescribeDBInstances' },
      ],
      azure: [
        { label: 'Recovery request', code: 'PUT flexibleServers/<recovery> {createMode: "PointInTimeRestore", pointInTimeUTC: <recovery_at>}' },
        { label: 'Recovery readiness', code: 'GET <Azure-AsyncOperation> until Succeeded' },
        { label: 'Recovery firewall', code: 'PUT flexibleServers/<recovery>/firewallRules/<rule>, one rule at a time' },
      ],
      alloydb: [
        { label: 'Recovery request', code: 'AlloyDB.clusters.restore(clusterId=<recovery>, continuousBackupSource={cluster: <source>, pointInTime: <recovery_at>})' },
        { label: 'Recovery primary', code: 'AlloyDB.instances.create(cluster=<recovery>, instanceType=PRIMARY, authorizedExternalNetworks=<sealed networks>)' },
        { label: 'Recovery readiness', code: 'AlloyDB.operations.get(<restore>), then AlloyDB.operations.get(<instance>), until done' },
      ],
    })
    const competitorEligibility: ReplayCall = byCompetitor(session.competitor.id, {
      aurora: { label: 'Recovery eligibility', code: 'RDS.DescribeDBClusters / RDS.DescribeDBInstances until recovery_at is restorable' },
      rds: { label: 'Recovery eligibility', code: 'RDS.DescribeDBClusters / RDS.DescribeDBInstances until recovery_at is restorable' },
      azure: { label: 'Recovery eligibility', code: 'No call: Azure waits for its own log inside the restore', note: 'Azure exposes no latest restorable time to wait on first.' },
      alloydb: { label: 'Recovery eligibility', code: 'No call: AlloyDB answers the restore request itself', note: 'AlloyDB exposes no latest restorable time to wait on first; a recovery point it refuses is asked for again, unchanged, because moving it would change what the round proves.' },
    })
    const exactRead: ReplayCall[] = [
      { label: 'Recovered TLS session', code: 'PostgreSQL TLS connect → <recovery-endpoint>:5432' },
      { label: 'Recovered order', code: 'SELECT customer_email, total_cents, status, created_at FROM public.orders WHERE order_id=<owned-order>' },
      { label: 'Fresh source session', code: 'PostgreSQL TLS reconnect → SELECT customer_email, total_cents, status, created_at FROM public.orders WHERE order_id=<owned-order>', note: 'Must return absent after the recovered row matches.' },
    ]
    return [
      {
        summary: 'Interactive arm committed and aged the same exact incident row, then confirmed that no recovery artifact existed.',
        shared: [
          { label: 'Exact incident', code: 'order_id=<run-owned UUID> · identical payload · identical created_at' },
          { label: 'Database clock', code: 'INSERT exact row → COMMIT → wait through floor(initial_clock)+2s' },
          { label: 'Honest precondition', code: 'Recovery artifact absent · eligibility not pre-waited' },
        ],
        lakebase: [],
        competitor: [],
      },
      {
        summary: 'The bell released one deletion barrier. Each timer includes exact deletion, recovery eligibility, restore readiness, TLS, and verified reads.',
        shared: [
          { label: 'Start barrier', code: 'time.monotonic_ns() → publish run_started → release both DELETE tasks' },
          { label: 'Timed boundary', code: 'DELETE exact owned row + clock_timestamp() → recovery_at=floor(observed_at)-1s → COMMIT' },
        ],
        lakebase: [
          { label: 'Recovery eligibility', code: 'Wait for the captured source recovery point inside the lane timer' },
          { label: 'Recovery branch', code: 'databricks postgres create-branch <project> <recovery-branch> --json {spec.source_branch_time:<recovery_at>}' },
          { label: 'Recovery endpoint', code: 'databricks postgres create-endpoint <recovery-branch> <endpoint>' },
        ],
        competitor: [competitorEligibility, ...competitorRestore],
      },
      {
        summary: 'Each clock stopped only after the recovered exact row matched and a fresh source session still proved it absent.',
        shared: [{ label: 'Stop rule', code: 'Exact recovered SELECT matches + source SELECT returns absent' }],
        lakebase: exactRead,
        competitor: exactRead,
      },
    ]
  }
  if (session.round.id === 'survive_connection_spike') {
    const lakebaseBurst = roundFiveLaneResult(session.lanes.lakebase)
    const competitorBurst = roundFiveLaneResult(session.lanes.competitor)
    const fanIn = roundFiveUsesFanIn(session)
    const legacy = roundFiveIsExplicitLegacy(session)
    const v4 = session.round5_runtime?.protocol === ROUND_FIVE_BELL_PROTOCOL
    const replayLane = (
      laneId: LaneId,
      evidence: ReturnType<typeof roundFiveLaneResult>,
    ) => {
      const runtime = v4 ? session.round5_runtime?.lanes[laneId] : null
      return {
        held: runtime ? runtime.held_clients : evidence.held,
        timeToTargetMs: runtime?.bell_to_10000_observed_ms
          ?? (runtime ? null : evidence.timeToTargetMs),
        samples: runtime
          ? runtime.sampled_queries_succeeded
          : evidence.sampledQueriesSucceeded,
        holdElapsedMs: runtime && runtime.phase !== 'verified'
          ? null
          : evidence.holdElapsedMs,
      }
    }
    const lakebaseReplay = replayLane('lakebase', lakebaseBurst)
    const competitorReplay = replayLane('competitor', competitorBurst)
    if (!fanIn && !legacy) {
      return [{
        summary: 'Round 5 protocol evidence is unavailable. No setup, fan-in, timing, or winner claim is inferred.',
        shared: [{ label: 'Evidence status', code: 'Protocol unavailable · no result inferred' }],
        lakebase: [],
        competitor: [],
      }]
    }
    const latencyTriplet = (result: ReturnType<typeof roundFiveLaneResult>) =>
      [result.connectP50Ms, result.connectP95Ms, result.connectP99Ms]
        .map((value) => value === null ? 'N/A' : `${value.toFixed(2)} ms`)
        .join(' / ')
    // Each kind decides whether its lane is a pool-switch shape or the Proxy-build shape, and
    // names its runner. Azure's switch is its built-in PgBouncer, on the server's own host (6432),
    // from two Standard_D8ls_v7 runners. GCP's is AlloyDB's managed connection pool, switched on
    // and sized in one instance update, on the instance's private address (6432), from two
    // c3-highcpu-8 runners; the pooled port is private, so the lane's runner checks it.
    const azureFive = byCompetitor(session.competitor.id, { aurora: false, rds: false, azure: true, alloydb: false })
    const alloydbFive = byCompetitor(session.competitor.id, { aurora: false, rds: false, azure: false, alloydb: true })
    const runnerShape = byCompetitor(session.competitor.id, { aurora: 'c7i.2xlarge', rds: 'c7i.2xlarge', azure: 'Standard_D8ls_v7', alloydb: 'c3-highcpu-8' })
    const retainedClients: ReplayCall = {
      label: 'run_lane_v3',
      code: 'Workers open pooled clients in waves → authenticate and retain exactly 10,000 clients',
      note: 'The server stops the clock at its observation of 10,000 held at once. Workers run 64 sampled queries during the 30-second hold.',
    }
    const burstContract: ReplayCall[] = legacy
      ? [
          { label: 'Legacy scorecard', code: 'Decoded successfully · current 10,000-client fan-in evidence not recorded', note: 'No current fan-in result is inferred from legacy fields.' },
        ]
      : [
          { label: 'Exact client fan-in', code: `10,000 authenticated held clients / lane · up to ${roundFiveLoginRetryBudget(session)} retried logins / lane` },
          { label: v4 ? 'Authoritative bell' : 'Shared release', code: v4 ? 'one server T0 → release both independent physical lane gates' : 'one monotonic T0 → alternating equal waves for both lanes', note: 'Every provider and ramp delay remains scored.' },
          { label: v4 ? 'Hold per lane' : 'Common hold', code: `10,000 clients / lane held for at least 30s · ${ROUND_FIVE_SAMPLED_QUERIES} held-connection checks / lane` },
          { label: 'Multiplexing check', code: 'separate direct observers count dedicated-role PostgreSQL backend PIDs', note: 'This is not a transaction-throughput test.' },
        ]
    return [
      {
        summary: legacy
          ? 'This stored scorecard predates the current 10,000-client fan-in contract. Its compatible fields decoded without being presented as current fan-in evidence.'
          : `${alloydbFive ? `${ROUND_FIVE_ALLOYDB_START} ` : ''}One sealed ${runnerShape} runner was prepared per physical 10,000-client lane before the bell.`,
        shared: [
          { label: 'Application API', code: 'POST /api/sessions/<session>/run' },
          { label: v4 ? 'Bell gate' : 'Setup start barrier', code: v4 ? 'durable bell transaction → one server T0 → release both lane tasks' : 'time.monotonic_ns() → release both setup workflows', note: alloydbFive
            ? `Evidence validity (the managed pool off before the bell, its switch the first timed post-bell GCP mutation, shared T0, exact 10,000 client connections) is what verifies a bout. Scheduling quality, launches within ${ROUND_FIVE_SETUP_MAX_LAUNCH_SKEW_MS} ms of each other and the switch within 100 ms of the bell, is advisory only; a miss is charged to that lane's own clock and never voids an exact result.`
            : azureFive
            ? `Evidence validity (PgBouncer off before the bell, its switch the first timed post-bell Azure mutation, shared T0, exact 10,000 client connections) is what verifies a bout. Scheduling quality — launches within ${ROUND_FIVE_SETUP_MAX_LAUNCH_SKEW_MS} ms of each other, the switch within 100 ms of the bell — is advisory only; a miss is charged to that lane's own clock and never voids an exact result.`
            : `Evidence validity (Proxy absent before the bell, CreateDBProxy the first timed post-bell AWS mutation, shared T0, exact 10,000 client connections) is what verifies a bout. Scheduling quality — launches within ${ROUND_FIVE_SETUP_MAX_LAUNCH_SKEW_MS} ms of each other, CreateDBProxy within 100 ms of the bell — is advisory only; a miss is charged to that lane's own clock and never voids an exact result.` },
          { label: 'Live result stream', code: 'GET /api/sessions/<session>/events?after=<sequence>  (SSE)' },
          { label: v4 ? 'Physical runners' : 'Neutral runner', code: legacy ? 'Legacy runner metadata decoded' : 'Python 3.12 event-driven TLS/native-password generator', note: legacy ? 'Current 10,000-client fan-in evidence was not recorded.' : v4 ? `One sealed ${runnerShape} per lane, which alone tracks, holds and can cancel that lane’s clients.` : 'One process, one mirrored micro-batch scheduler, and equal wave policy drive both lanes; each provider selects its supported password exchange.' },
        ],
        lakebase: [{ label: 'No new pool to provision', code: 'Connection pooling is built into the Lakebase endpoint.', note: 'No per-bout pooling resource is created, so no creation is journaled.' }],
        competitor: [alloydbFive
          ? { label: 'Journaled per-bout switch', code: 'The managed pool’s switch is written to the creation journal before Google Cloud is called.', note: 'The journal is what lets an interrupted bout be reset instead of leaving the pool on.' }
          : azureFive
          ? { label: 'Journaled per-bout switch', code: 'PgBouncer’s switch is written to the creation journal before Azure is called.', note: 'The journal is what lets an interrupted bout be reset instead of leaving PgBouncer on.' }
          : { label: 'Journaled per-bout build', code: 'Every RDS Proxy resource is written to the creation journal before AWS is called.', note: 'The journal is what lets an interrupted bout be cleaned up instead of leaking.' }],
      },
      {
        summary: alloydbFive
          ? 'Lakebase dispatched its runner at the bell. AlloyDB’s clock includes the pool switch, the runner’s separate probe and verification of the operation and instance settings.'
          : azureFive
          ? 'Lakebase dispatched its runner at the bell. Azure switched on its built-in PgBouncer, checked port 6432 and raised its client limit before releasing clients.'
          : v4 ? 'Lakebase dispatched its runner at the bell. AWS called CreateDBProxy first and released clients only after its exact control-plane gate.' : 'Lakebase validated its included pool. The selected AWS reference path needed nine journaled resource mutations, then drained and rebound its setup target before fan-in.',
        lakebase: v4 ? [
          alloydbFive
            ? { label: 'Untimed wake', code: 'Direct host → SELECT 1 every 15 seconds from arm through the ramp', note: 'Lakebase is fixed at 2 CU while awake. This connection is not one of the 10,000 pooled clients.' }
            : { label: 'Conditional wake', code: 'After 30s from arm, check the direct host before opening pooled clients', note: 'Rung 30 s or more after the fight card was prepared, the runner first has Lakebase answer one query on a direct connection, on Lakebase’s clock: its compute suspends a minute after its last query.' },
          retainedClients,
        ] : [
          { label: 'validating_host', code: 'Check the built-in Lakebase pooled endpoint' },
          { label: 'verifying_transaction', code: 'Fresh pooled connection → full application transaction' },
        ],
        competitor: alloydbFive ? [
          { label: 'switching_on_pool', code: 'journal intent → AlloyDB: instances.patch(connectionPoolConfig.enabled = true, max_client_connections = 10,100)', note: 'The pool was off before the bell. Its switch and client limit are one timed instance update.' },
          { label: 'waiting_for_pooled_port', code: 'Separate probe on 6432, from the lane’s runner: TLS (sslmode=require) + login + committed transaction → connection closed', note: 'The private port can answer before the update completes. The probe is not retained or counted among the 10,000 clients.' },
          { label: 'Release gate', code: 'AlloyDB.operations.get → operation succeeded + probe committed and closed → instances.get → pool enabled, client limit 10,100, no update in progress', note: 'All three checks must pass before the runner releases retained clients.' },
          retainedClients,
        ] : azureFive ? [
          { label: 'switching_on_pgbouncer', code: 'journal intent → ARM: pgbouncer.enabled = true', note: 'First timed Azure mutation.' },
          { label: 'waiting_for_pooled_port', code: 'Separate probe on 6432: TLS verify-full + login + committed transaction → connection closed' },
          { label: 'raising_client_limit', code: 'ARM: pgbouncer.max_client_conn = 10,100', note: 'Azure accepts it only once PgBouncer is on.' },
          retainedClients,
        ] : v4 ? [
          { label: 'creating_proxy', code: 'journal intent → RDS.CreateDBProxy', note: 'First timed AWS mutation.' },
          { label: 'freezing_proxy_settings', code: 'journal: proxy_target_group' },
          { label: 'registering_proxy_target', code: 'journal: proxy_target' },
          { label: 'verifying_proxy', code: 'Exact identity + target + role + auth + TLS + VPC + subnet + security-group gate' },
          retainedClients,
        ] : [
          { label: 'creating_proxy_network', code: 'journal: proxy_security_group' },
          { label: 'freezing_proxy_egress', code: 'journal: proxy_default_egress' },
          { label: 'authorizing_proxy_ingress', code: 'journal: proxy_ingress' },
          { label: 'authorizing_proxy_egress', code: 'journal: proxy_egress' },
          { label: 'authorizing_runner_egress', code: 'journal: runner_egress' },
          { label: 'authorizing_rds_ingress', code: 'journal: rds_ingress' },
          { label: 'creating_proxy', code: 'journal: rds_proxy', note: 'AWS creates a brand-new RDS Proxy for this bout only.' },
          { label: 'freezing_proxy_settings', code: 'journal: proxy_target_group' },
          { label: 'registering_proxy_target', code: 'journal: proxy_target' },
          { label: 'waiting_for_proxy_target', code: 'Poll until the Proxy and its database target both report AVAILABLE' },
          { label: 'verifying_topology', code: 'Confirm the exact Proxy and database bindings' },
          { label: 'verifying_transaction', code: 'Fresh pooled connection through the Proxy → full application transaction' },
          { label: 'draining_setup_connection', code: 'Deregister target → observe zero targets → re-register same target → AVAILABLE' },
        ],
      },
      {
        summary: alloydbFive
          ? 'Both clocks started at the bell. Lakebase never waited for the managed pool; the GCP lane dispatched at its own exact gate.'
          : azureFive
          ? 'Both clocks started at the bell. Lakebase never waited for PgBouncer; the Azure lane dispatched at its own exact gate.'
          : v4 ? 'Both clocks started at the bell. Lakebase never waited for Proxy readiness; the AWS lane dispatched at its own exact gate.' : 'Each supporting setup clock stopped at its own exact pooled-path gate. Only after both were ready could the primary shared fan-in clock start.',
        shared: [{ label: 'Supporting setup stop', code: 'event: lane_update · activity.phase=setup_stop · setup_elapsed_ms=<setup elapsed>' }],
        lakebase: [
          { label: v4 ? 'Gate lakebase_dispatch_eligibility' : 'Gate lakebase_fresh_pooled_transaction', code: v4 ? 'warm_launch_capsule_current=true · pooled_endpoint_binding_exact=true' : 'fresh_pooled_path_verified=true · runner_verify_full_transaction=true' },
          { label: 'Supporting clock boundary', code: 'Setup T0 → exact Lakebase setup stop gate', note: roundFiveSetupStopEvidenceNote(session, 'lakebase') },
        ],
        competitor: alloydbFive ? [
          { label: 'Gate: managed pool exact data plane', code: 'connectionPoolConfig.enabled=true · max_client_connections=10100 · pooled_port=6432 · pooled_transaction_committed=true' },
          { label: 'Supporting clock boundary', code: 'Setup T0 → exact managed-pool setup stop gate', note: roundFiveSetupStopEvidenceNote(session, 'competitor') },
        ] : azureFive ? [
          { label: 'Gate azure_pgbouncer_exact_data_plane', code: 'pgbouncer_enabled=true · max_client_conn=10100 · pooled_port=6432 · pooled_transaction_committed=true' },
          { label: 'Supporting clock boundary', code: 'Setup T0 → exact PgBouncer setup stop gate', note: roundFiveSetupStopEvidenceNote(session, 'competitor') },
        ] : [
          { label: v4 ? 'Gate rds_proxy_exact_control_plane' : 'Gate rds_proxy_topology_transaction', code: v4 ? 'identity + target + role + auth + TLS + VPC + subnet + network fixture exact' : 'sealed_proxy_auth_verified=true · proxy_target_state=AVAILABLE · max_connections_percent=90 · max_idle_connections_percent=0 · setup_backend_target_rebound=true · connection_borrow_timeout_seconds=120 · runner_verify_full_transaction=true' },
          { label: 'Supporting clock boundary', code: 'Setup T0 → exact RDS Proxy setup stop gate', note: roundFiveSetupStopEvidenceNote(session, 'competitor') },
        ],
      },
      {
        summary: legacy
          ? 'Legacy Round 5 evidence decoded, but the current exact 10,000-client fan-in contract was not recorded.'
          : v4
            ? 'One server bell released both independent physical lanes. Each exact 10,000-client gate, 30-second hold, held-connection checks, multiplexing, telemetry, fairness, and cleanup had to verify.'
            : 'The primary phase released both lanes from one monotonic T0. Each exact 10,000-client gate, 30-second hold, held-connection checks, multiplexing, telemetry, fairness, and cleanup had to verify.',
        shared: [
          ...burstContract,
          { label: 'PID witness', code: legacy ? 'Legacy multiplexing metadata decoded' : 'Direct observers → current/peak dedicated-role backend PIDs', note: legacy ? 'Not presented as current fan-in evidence.' : 'Backend sessions must be at least one and strictly fewer than 10,000 held clients.' },
          { label: 'Cleanup gate', code: alloydbFive
            ? 'Reset the managed pool (its flags back to their defaults, then off), then confirm the journal has no unresolved entry'
            : azureFive
            ? 'Reset PgBouncer (its limit back to 5,000, then off), then confirm the journal has no unresolved entry'
            : 'Delete every journaled per-bout resource, then confirm the journal has no unresolved entry' },
        ],
        lakebase: legacy
          ? [
              { label: 'Current fan-in', code: '10,000-client evidence not recorded' },
            ]
          : [
              { label: 'Exact held gate', code: `${roundFiveCountDisplay(lakebaseReplay.held)} / 10,000 clients at ${lakebaseReplay.timeToTargetMs === null ? 'N/A' : preciseDuration(lakebaseReplay.timeToTargetMs)}` },
              { label: 'Connection churn p50 / p95 / p99', code: latencyTriplet(lakebaseBurst), note: 'Secondary; not transaction capacity.' },
              { label: 'Hold + held-connection checks', code: `${lakebaseReplay.holdElapsedMs === null ? 'N/A' : `${(lakebaseReplay.holdElapsedMs / 1000).toFixed(2)}s`} · ${roundFiveCountDisplay(lakebaseReplay.samples)} / 64 held-connection checks` },
              { label: 'Multiplexing', code: `${roundFiveCountDisplay(lakebaseBurst.uniqueBackendPids)} unique backend PIDs · peak ${roundFiveCountDisplay(lakebaseBurst.peakBackendSessions)} backend sessions` },
            ],
        competitor: legacy
          ? [
              { label: 'Current fan-in', code: '10,000-client evidence not recorded' },
            ]
          : [
              { label: 'Exact held gate', code: `${roundFiveCountDisplay(competitorReplay.held)} / 10,000 clients at ${competitorReplay.timeToTargetMs === null ? 'N/A' : preciseDuration(competitorReplay.timeToTargetMs)}` },
              { label: 'Connection churn p50 / p95 / p99', code: latencyTriplet(competitorBurst), note: 'Secondary; not transaction capacity.' },
              { label: 'Hold + held-connection checks', code: `${competitorReplay.holdElapsedMs === null ? 'N/A' : `${(competitorReplay.holdElapsedMs / 1000).toFixed(2)}s`} · ${roundFiveCountDisplay(competitorReplay.samples)} / 64 held-connection checks` },
              { label: 'Multiplexing', code: `${roundFiveCountDisplay(competitorBurst.uniqueBackendPids)} unique backend PIDs · peak ${roundFiveCountDisplay(competitorBurst.peakBackendSessions)} backend sessions` },
            ],
      },
    ]
  }
  if (session.round.id === 'put_model_score_in_app') {
    const lakebase = session.lanes.lakebase
    const competitor = session.lanes.competitor
    const evidence = modelScoreEvidence(lakebase)
    const exactRead = (lane: LaneSnapshot): ReplayCall => ({
      label: lane.state === 'verified' ? 'Exact row read' : 'Exact row not read',
      code: `${evidence.primaryKey} · score ${evidence.score} · model ${evidence.modelVersion}`,
      note: `${laneEvidenceText(lane, 'reads')} reads · largest gap between reads ${replayMsText(lane, 'max_read_gap_ms')}`,
    })
    const untimedOpponent: ReplayCall[] = [
      {
        label: 'No call by design',
        code: `This installation has no ${cloudOf(session)} lane, so nothing was started or timed.`,
        note: roundFourUnsupportedReason(competitor),
      },
    ]
    const awsLane = competitor.state !== 'not_supported'
    // The Azure edition's lane: one Data Factory data flow, reading one Delta version from ADLS.
    // The GCP edition's lane: one Serverless for Apache Spark batch, reading one Delta version
    // straight from the installation's bucket and writing it into AlloyDB over its public address,
    // through the installation's Cloud NAT.
    const azure = byCompetitor(session.competitor.id, { aurora: false, rds: false, azure: true, alloydb: false })
    const gcp = byCompetitor(session.competitor.id, { aurora: false, rds: false, azure: false, alloydb: true })
    return [
      {
        summary: 'Before the bell both integrations were confirmed parked and both applications read the baseline row, so each clock could only measure this bout’s change.',
        shared: [
          { label: 'Application API', code: 'POST /api/sessions/<session>/run' },
          { label: 'Live result stream', code: 'GET /api/sessions/<session>/events?after=<sequence>  (SSE)' },
        ],
        lakebase: [
          { label: 'confirm_parked', code: 'Synced-table pipeline IDLE with no active update', note: 'A park still in progress is waited out here; nothing is started.' },
          { label: 'baseline', code: 'Lakebase application read returns the baseline row' },
        ],
        competitor: awsLane && gcp
          ? [
              { label: 'confirm_parked', code: 'Dataproc.batches.list(<Round 4 batch prefix>) → no batch running', note: 'A batch still running is cancelled and seen to end here; nothing is started.' },
              { label: 'baseline', code: `${session.competitor.short_name} application read returns the baseline row` },
            ]
          : awsLane && azure
          ? [
              { label: 'confirm_parked', code: 'DataFactory.queryPipelineRuns(<Round 4 pipeline>) → no run in progress', note: 'A run still in flight is cancelled and seen to end here; nothing is started.' },
              { label: 'baseline', code: `${session.competitor.short_name} application read returns the baseline row` },
            ]
          : awsLane
          ? [
              { label: 'confirm_parked', code: 'Glue.GetJobRuns(JobName=<writer job>) → no active run, run slot released', note: 'Glue refuses a new run for seconds after a stop, so Prepare waits 30 s after one; that wait is never on a clock.' },
              { label: 'baseline', code: `${session.competitor.short_name} application read returns the baseline row` },
            ]
          : untimedOpponent,
      },
      {
        summary: 'One bell cold started both integrations and committed one change to the shared Delta table. Both clocks start here.',
        shared: [
          { label: 'Bell', code: 'Start both integrations + MERGE one row into the Delta source' },
          { label: 'Gate · version advanced', code: `delta commit version = ${evidence.deltaVersion}`, note: 'The MERGE must land after the version Prepare verified every destination holds.' },
        ],
        lakebase: [
          { label: 'starting', code: 'Cold start the synced-table pipeline', note: `Pipeline update ${laneEvidenceText(lakebase, 'pipeline_update')}` },
        ],
        competitor: awsLane && gcp
          ? [
              { label: 'starting', code: 'Dataproc.batches.create(<Spark job file>, version=<version after Prepare>, table=<Delta table>)', note: `Batch ${laneEvidenceText(competitor, 'spark_batch')} reads Delta version ${laneEvidenceText(competitor, 'spark_starting_version')} straight from the installation’s bucket, on Serverless Spark it starts cold.` },
            ]
          : awsLane && azure
          ? [
              { label: 'starting', code: 'DataFactory.createRun(<Round 4 pipeline>, version=<version after Prepare>, table_id=<Delta table>)', note: `Run ${laneEvidenceText(competitor, 'adf_run')} reads Delta version ${laneEvidenceText(competitor, 'adf_version')} from the installation’s ADLS account, on a data flow cluster it starts cold.` },
            ]
          : awsLane
          ? [
              { label: 'starting', code: 'Glue.StartJobRun(JobName=<writer job>, --starting_version=<version after Prepare>)', note: `Run ${laneEvidenceText(competitor, 'glue_run')} reads the change feed from version ${laneEvidenceText(competitor, 'glue_starting_version')} on a fresh checkpoint.` },
            ]
          : untimedOpponent,
      },
      {
        summary: 'One verifier read both applications every 250 ms, over connections opened and woken before the bell. Each clock stopped at that lane’s first exact read.',
        shared: [
          { label: 'Stop rule', code: 'First read that returns the exact primary key, score, model version and proof nonce' },
        ],
        lakebase: [exactRead(lakebase)],
        competitor: awsLane ? [exactRead(competitor)] : untimedOpponent,
      },
      {
        summary: 'A lane wins only if its first exact read completed before the other lane’s last miss began. Anything closer is within the verifiers’ resolution.',
        shared: [
          { label: 'Verdict rule', code: 'winner first exact read ≤ loser last miss started', note: 'A lane still running 900 s after the bell leaves a lower bound, never a margin. A lane that errors measures nothing.' },
        ],
        lakebase: [
          { label: 'Reverse ETL sync (Lakebase’s own timestamps)', code: metricDisplay(session, 'managed_availability_ms'), note: `Sync end time minus the Delta commit time. Shown, never compared: the ${cloudOf(session)} lane has no service timestamp like it.` },
        ],
        competitor: awsLane && gcp
          ? [
              { label: 'Ledger applied', code: laneEvidenceText(competitor, 'ledger_applied_at'), note: `Delta version ${laneEvidenceText(competitor, 'ledger_delta_commit_version')} · Spark batch started ${laneEvidenceText(competitor, 'spark_batch_started_at')}` },
            ]
          : awsLane && azure
          ? [
              { label: 'Ledger applied', code: laneEvidenceText(competitor, 'ledger_applied_at'), note: `Delta version ${laneEvidenceText(competitor, 'ledger_delta_commit_version')} · Data Factory run started ${laneEvidenceText(competitor, 'adf_run_started_on')}` },
            ]
          : awsLane
          ? [
              { label: 'First batch applied', code: laneEvidenceText(competitor, 'glue_first_batch_applied_at'), note: `Glue stream started ${laneEvidenceText(competitor, 'glue_stream_started_at')}` },
            ]
          : untimedOpponent,
      },
    ]
  }
  if (session.round.id === 'analyze_live_orders_without_slowing_checkout') {
    const lakebase = session.lanes.lakebase
    const competitor = session.lanes.competitor
    const order = liveOrderEvidence(lakebase)
    const checkout = confirmedRoundSixCheckout(session)
    const exactRead = (lane: LaneSnapshot, history: string): ReplayCall => ({
      label: lane.state === 'verified' ? 'Exact order read' : 'Exact order not read',
      code: `${order.orderId} · ${order.totalDisplay} · nonce ${order.proofNonce}`,
      note: `${laneEvidenceText(lane, 'reads')} reads of ${history} · largest gap between reads ${replayMsText(lane, 'max_read_gap_ms')}`,
    })
    const guardrail = (lane: LaneSnapshot): ReplayCall => checkout ? {
      label: 'Separate checkout',
      code: `commit ${replayMsText(lane, 'checkout_guardrail_commit_ms')} · read back ${replayMsText(lane, 'checkout_guardrail_read_ms')}`,
      note: `Order ${checkout}, a second order the source had to commit and return exactly while the first was carried.`,
    } : {
      label: 'Separate checkout',
      code: 'Not confirmed across participating sources',
    }
    const untimedOpponent: ReplayCall[] = [
      {
        label: 'No call by design',
        code: `This installation has no ${cloudOf(session)} lane, so nothing was started or timed.`,
        note: roundSixUnsupportedReason(competitor),
      },
    ]
    const awsLane = competitor.state !== 'not_supported'
    // The Azure edition's lane: one Data Factory data flow, extracting by a watermark into Delta.
    // The GCP edition's lane: a standing Datastream stream, paused between bouts, that reads
    // AlloyDB's replication slot into the bucket, and a Spark batch that merges its files into Delta.
    const azure = byCompetitor(session.competitor.id, { aurora: false, rds: false, azure: true, alloydb: false })
    const gcp = byCompetitor(session.competitor.id, { aurora: false, rds: false, azure: false, alloydb: true })
    return [
      {
        summary: awsLane
          ? `Before the bell ${gcp ? 'the Datastream stream' : azure ? 'Azure’s data flow' : 'AWS’s pipeline'} was confirmed parked, Lakebase’s change feed was confirmed streaming, and both sources read the baseline order, so each clock could only measure this bout’s checkout.`
          : 'Before the bell Lakebase’s change feed was confirmed streaming and its source read the baseline order.',
        shared: [
          { label: 'Application API', code: 'POST /api/sessions/<session>/run' },
          { label: 'Live result stream', code: 'GET /api/sessions/<session>/events?after=<sequence>  (SSE)' },
        ],
        lakebase: [
          { label: 'confirm_parked', code: 'Change feed state == CDF_STATE_STREAMING, with the baseline order in its Delta history', note: 'Built into the database and always on, so Lakebase’s side has nothing to start or park.' },
          { label: 'baseline', code: 'Lakebase source reads the baseline order' },
        ],
        competitor: awsLane && gcp
          ? [
              { label: 'confirm_parked', code: 'Datastream.streams.get(<Round 6 stream>) → PAUSED · Dataproc.batches.list → no batch running', note: 'A stream still running is paused and seen to settle here; nothing is started.' },
              { label: 'baseline', code: `${session.competitor.short_name} source reads the baseline order` },
            ]
          : awsLane && azure
          ? [
              { label: 'confirm_parked', code: 'DataFactory.queryPipelineRuns(<Round 6 pipeline>) → no run in progress', note: 'A run still in flight is cancelled and seen to end here; nothing is started.' },
              { label: 'baseline', code: `${session.competitor.short_name} source reads the baseline order` },
            ]
          : awsLane
          ? [
              { label: 'confirm_parked', code: 'DMS.DescribeReplicationTasks → stopped · Glue.GetJobRuns → no active run', note: 'A park still in progress is waited out here; nothing is started.' },
              { label: 'baseline', code: `${session.competitor.short_name} source reads the baseline order` },
            ]
          : untimedOpponent,
      },
      {
        summary: !awsLane
          ? 'The bell committed the checkout on Lakebase. Only its clock started.'
          : gcp
          ? 'One bell committed the same checkout on both sources, requested a Datastream resume and immediately submitted the Spark batch. Both clocks start here.'
          : azure
          ? 'One bell committed the same checkout on both sources and cold started Azure’s Data Factory data flow. Both clocks start here.'
          : 'One bell committed the same checkout on both sources and cold started AWS’s DMS task and Glue job. Both clocks start here.',
        shared: awsLane ? [
          { label: 'Bell', code: gcp ? 'INSERT the checkout on every source + request Datastream resume, then immediately submit Spark' : azure ? 'INSERT the checkout on every source + start the Data Factory data flow' : 'INSERT the checkout on every source + start AWS DMS and Glue' },
          { label: 'Commit skew', code: metricDisplay(session, 'commit_skew_ms'), note: 'How far apart the sources acknowledged the checkout. Recorded, never scored: each clock contains its own commit.' },
        ] : [{ label: 'Bell', code: 'INSERT the checkout on Lakebase' }],
        lakebase: [
          { label: 'commit', code: `Commit order ${order.orderId} (${order.totalDisplay})`, note: `Acknowledged at ${replayMsText(lakebase, 'commit_ack_ms')}` },
        ],
        competitor: awsLane && gcp
          ? [
              { label: 'commit', code: `Commit order ${order.orderId} (${order.totalDisplay})`, note: `Acknowledged at ${replayMsText(competitor, 'commit_ack_ms')}` },
              { label: 'starting', code: 'Datastream.streams.patch(state=RUNNING) → Dataproc.batches.create(<merge job>)', note: `Spark batch ${laneEvidenceText(competitor, 'spark_batch')} is submitted immediately after the resume request, without waiting for a file. It merges the stream’s files into the lane’s Delta table.` },
            ]
          : awsLane && azure
          ? [
              { label: 'commit', code: `Commit order ${order.orderId} (${order.totalDisplay})`, note: `Acknowledged at ${replayMsText(competitor, 'commit_ack_ms')}` },
              { label: 'starting', code: 'DataFactory.createRun(<Round 6 pipeline>)', note: `Run ${laneEvidenceText(competitor, 'adf_run')} extracts every order committed after ${laneEvidenceText(competitor, 'watermark')} and appends it to the lane’s Delta table.` },
            ]
          : awsLane
          ? [
              { label: 'commit', code: `Commit order ${order.orderId} (${order.totalDisplay})`, note: `Acknowledged at ${replayMsText(competitor, 'commit_ack_ms')}` },
              { label: 'starting', code: 'DMS.StartReplicationTask(StartReplicationTaskType=resume-processing) + Glue.StartJobRun(JobName=<writer job>)', note: `Run ${laneEvidenceText(competitor, 'glue_run')} appends DMS’s change files to the lane’s Delta table.` },
            ]
          : untimedOpponent,
      },
      {
        summary: (awsLane
          ? 'One verifier read both Delta histories every second, on the same SQL warehouse. Each clock stopped at that lane’s first read of the exact order as one insert.'
          : 'Lakebase’s clock stopped at the first exact read of the order in Delta.')
          + (checkout ? ' Each participating source also committed a separate checkout.' : ''),
        shared: [
          { label: 'Stop rule', code: 'First read that returns the exact order id and proof nonce as exactly one insert' },
        ],
        lakebase: [exactRead(lakebase, 'its change-feed history'), guardrail(lakebase)],
        competitor: awsLane
          ? [exactRead(competitor, gcp ? 'its Datastream history' : azure ? 'its Data Factory history' : 'its DMS history'), guardrail(competitor)]
          : untimedOpponent,
      },
      {
        summary: 'A lane wins only if its first exact read completed before the other lane’s last miss began. Anything closer is within the verifiers’ resolution.',
        shared: [
          { label: 'Verdict rule', code: 'winner first exact read ≤ loser last miss started', note: 'A lane still running 900 s after the bell leaves a lower bound, never a margin. A lane that errors measures nothing.' },
        ],
        lakebase: [
          { label: 'Change feed LSN', code: laneEvidenceText(lakebase, 'history_lsn'), note: 'Lakebase’s feed records a change type and LSN for each change.' },
        ],
        competitor: awsLane && gcp
          ? [
              { label: 'Source commit time', code: laneEvidenceText(competitor, 'committed_at'), note: `Stream resume requested ${laneEvidenceText(competitor, 'stream_started_at')} · Spark batch applied it at ${laneEvidenceText(competitor, 'spark_applied_at')}` },
            ]
          : awsLane && azure
          ? [
              { label: 'Source commit time', code: laneEvidenceText(competitor, 'committed_at'), note: `Data Factory run started ${laneEvidenceText(competitor, 'adf_run_started_on')} · copies of the order in its history: ${laneEvidenceText(competitor, 'history_copies')}` },
            ]
          : awsLane
          ? [
              { label: 'DMS commit time', code: laneEvidenceText(competitor, 'dms_commit_ts'), note: `Glue applied it at ${laneEvidenceText(competitor, 'glue_applied_at')} · its run started ${laneEvidenceText(competitor, 'glue_run_started_on')}` },
            ]
          : untimedOpponent,
      },
    ]
  }
  return [
    {
      summary: `Both lanes followed the same ${session.round.capability.toLowerCase()} contract.`,
      lakebase: [{ label: 'Adapter status', code: 'Provider-specific calls will appear when this round adapter is executable.' }],
      competitor: [{ label: 'Adapter status', code: 'Provider-specific calls will appear when this round adapter is executable.' }],
    },
    {
      summary: 'One verifier recorded each lane independently.',
      shared: [{ label: 'Live result stream', code: 'GET /api/sessions/<session>/events?after=<sequence>  (SSE)' }],
      lakebase: [],
      competitor: [],
    },
    {
      summary: 'No result was inferred beyond the verified outcome shown here.',
      lakebase: [{ label: 'Receipt', code: 'Verified application outcome only.' }],
      competitor: [{ label: 'Receipt', code: 'Verified application outcome only.' }],
    },
  ]
}

function ReplayCallGroup({ title, corner, calls }: { title: string; corner: 'red' | 'blue' | 'shared'; calls: ReplayCall[] }) {
  if (calls.length === 0) return null
  return (
    <article className="replay-call-group" data-corner={corner}>
      <h3>{title}</h3>
      {calls.map((call, index) => (
        <div key={`${call.label}-${index}`}>
          <span>{call.label}</span>
          <code>{call.code}</code>
          {call.note && <p>{call.note}</p>}
        </div>
      ))}
    </article>
  )
}

/** The blue corner's heading in the replay: its stack, where the round races one. */
function replayCompetitorTitle(session: DemoSession): string {
  if (session.lanes.competitor.state === 'not_supported') return session.competitor.short_name
  if (isRoundFour(session)) return roundFourStackLabel(session, 'competitor')
  if (isRoundSix(session)) return roundSixStackLabel(session, 'competitor')
  return session.competitor.short_name
}

export function InstantReplay({ session, roundNumber, onClose }: { session: DemoSession; roundNumber: number; onClose: () => void }) {
  const skew = receiptStartSkewDisplay(session)
  const steps = replaySteps(session)
  const tape = replayTape(session)
  const sequence = tape.state === 'verified' ? 'Exact proof sequence' : 'Required proof sequence · Incomplete'
  // A capability round never releases a second lane, so there is no gap between
  // lane start times to report. Naming the untimed opponent is honest; printing
  // a start gap for a race that did not happen is not.
  const untimedOpponent = session.lanes.competitor.state === 'not_supported'
  const dialogRef = useAccessibleDialog<HTMLElement>(true, onClose)
  return (
    <div className="replay-overlay" role="presentation" onClick={onClose}>
      <section ref={dialogRef} className="replay-modal" role="dialog" aria-modal="true" aria-labelledby="replay-heading" onClick={(event) => event.stopPropagation()}>
        <header>
          <div>
            <p>Instant replay · Round {roundNumber}</p>
            <h2 id="replay-heading">{session.round.title}</h2>
          </div>
          <span data-state={tape.state}>{tape.status}</span>
        </header>
        {/* The replay is a tape, read top to bottom: the scoreboard figures, then
            every call in the order it happened with its clock reading, then the
            final call, which is the same sentence Explain to the Room opens with.
            The evidence that backs each call stays folded below. */}
        <section className="replay-story" aria-label="Play-by-play">
          {tape.metrics.length > 0 && (
            <div className="replay-primary-metric" aria-label="Primary measured result">
              {tape.metrics.map((metric) => (
                <div key={metric.laneId} data-corner={metric.laneId === 'lakebase' ? 'red' : 'blue'}>
                  <span>{metric.label}</span>
                  <strong data-width={metric.value.length >= 7 ? 'long' : 'standard'}>{metric.value}</strong>
                  <small>{metric.note}</small>
                </div>
              ))}
            </div>
          )}
          <ol className="replay-tape" aria-label="The calls, in order">
            {tape.calls.map((call, index) => (
              <li key={index} data-lane={call.lane}>
                <span className="replay-at">{call.atMs === null ? '' : `${(call.atMs / 1000).toFixed(2)}s`}</span>
                <b>{call.who}</b>
                <span className="replay-call">{call.text}</span>
              </li>
            ))}
          </ol>
          <p className="replay-final-call"><b>Final call</b><span>{highlightFigures(tape.finalCall)}</span></p>
        </section>
        <details className="replay-evidence">
          <summary data-dialog-initial-focus>
            <span>View full evidence</span>
            <small>Every call, gate, timestamp, and setting behind the tape</small>
          </summary>
          <div className="replay-evidence-body">
            <section className="replay-evidence-lanes" aria-label="Lane evidence status">
              {(['lakebase', 'competitor'] as LaneId[]).map((laneId) => {
                const lane = isRoundFive(session)
                  ? roundFiveArenaLane(session, laneId)
                  : roundSixDisplayLane(session, laneId)
                return (
                  <article key={laneId} data-corner={laneId === 'lakebase' ? 'red' : 'blue'} data-state={lane.state}>
                    <strong>{lane.name}</strong>
                    <span>{lane.status}</span>
                    <small>{lane.state === 'not_supported' ? 'Not built or timed' : lane.state.replace(/_/g, ' ')}</small>
                    {lane.error && <p>{lane.error}</p>}
                  </article>
                )
              })}
            </section>
            <section className="replay-proof-sequence" aria-label={sequence}>
              <header>
                <strong>{sequence}</strong>
                <span>Placeholders shown · No secrets</span>
              </header>
              {steps.map((step, index) => {
                const stepNumber = String(index + 1).padStart(2, '0')
                return (
                  <article key={step.summary} className="replay-evidence-step">
                    <h3>
                      <span>{stepNumber}</span>
                      {tape.state === 'verified'
                        ? step.summary
                        : `Required proof step ${stepNumber} · not all calls completed`}
                    </h3>
                    <div>
                      {step.shared && <ReplayCallGroup title="Shared verifier" corner="shared" calls={step.shared} />}
                      <ReplayCallGroup title="Lakebase" corner="red" calls={step.lakebase} />
                      <ReplayCallGroup title={replayCompetitorTitle(session)} corner="blue" calls={step.competitor} />
                    </div>
                  </article>
                )
              })}
            </section>
            {isRoundFive(session) && (
              <RoundFiveEvidenceDetails session={session} />
            )}
            <CapacityDisclosure session={session} embedded />
            <dl className="replay-facts">
              <div><dt>Fair start</dt><dd>{fairnessCopy(session)}</dd></div>
              {untimedOpponent
                ? (
                  <div><dt>Opponent lane</dt><dd>Not timed<small>{roundFourUnsupportedReason(session.lanes.competitor)}</small></dd></div>
                )
                : (
                  <div><dt>Start gap</dt><dd>{skew}<small>Difference between lane start times; lower is fairer.</small></dd></div>
                )}
              <div><dt>Receipt</dt><dd>{receiptId(session)} · {measuredAt(session)}</dd></div>
            </dl>
          </div>
        </details>
        <button className="replay-close" onClick={onClose}>B · Back to the ring</button>
      </section>
    </div>
  )
}

/**
 * Who is at ringside, as a scoreboard strip rather than a briefing note.
 *
 * The talk track belongs in <RingsideTake>; this strip only identifies who is
 * in the room and which priorities they selected. Keeping the receipt out of
 * the footer lets a presenter reveal it in the order they will actually speak:
 * role, takeaway, stakes, question, proof, then boundary.
 *
 * `onExplain` is the way into that overlay, and it is only passed when the
 * screen's own actions row is suppressed -- see the call site. Without it there
 * is a real window with no route to the detail.
 */
function RingsideMeanings({ session, onExplain }: { session: DemoSession; onExplain?: () => void }) {
  const personas = [session.primary_persona, ...session.secondary_personas]
  const priorities = priorityLabel(session.corners)
  return (
    <section className="ringside-meanings" data-count={personas.length} aria-label="What the result means at ringside">
      <header><span>Why this matters at ringside</span><small>Selected · {priorities}</small></header>
      {personas.map((persona) => (
        <article key={persona.id}>
          <img src={personaPortraits[persona.id] ?? persona.portrait} alt="" />
          <strong>{persona.nickname} · {persona.role}</strong>
        </article>
      ))}
      {onExplain && (
        <button type="button" className="ringside-meanings-explain" onClick={onExplain}>
          Select · Explain to the room
        </button>
      )}
    </section>
  )
}

/**
 * The measured times in a result line, set apart so they carry on a projector.
 * Matches the receipt's own figure shape ("1.23s", ">90.00s" is two tokens) and
 * leaves every other character exactly as authored; the text content is unchanged.
 */
function highlightFigures(text: string): React.ReactNode[] {
  return text.split(/(\d+\.\d{2}s)/).map((part, index) => (
    index % 2 === 1 ? <em key={index}>{part}</em> : part
  ))
}

/**
 * Explain to the room: the briefing a presenter reads to one person in it.
 *
 * It reads top to bottom in speaking order. What happened carries this bout's
 * numbers and its measured boundary in one sentence a person would say out loud.
 * Why it matters to you is written to the selected role about the stakes of the
 * round. Your priorities is one labeled row per priority the room picked, so the
 * chips in the header visibly produce content. Ask the room is the one question
 * that turns the proof into a conversation. Only the first block changes with the
 * outcome; the other three say nothing about who won, so a stopped bout reads them
 * without inheriting a result. Nothing here re-derives a figure or opens a
 * disclosure; the evidence lives in Instant Replay and What It Cost.
 */
export function RingsideTake({ session, onClose }: { session: DemoSession; onClose: () => void }) {
  const personas = [session.primary_persona, ...session.secondary_personas]
  const [selectedId, setSelectedId] = useState<PersonaId>(session.primary_persona.id)
  const selected = personas.find((persona) => persona.id === selectedId) ?? personas[0]
  const tabRefs = useRef<Array<HTMLButtonElement | null>>([])
  const surfaceRef = useAccessibleDialog<HTMLElement>(true, onClose)
  const briefing = buildRingsideBriefing(session, selected.id, session.corners)
  // The two clocks, as the replay scores them: the one source for every round's
  // figure, floors included, so the briefing and the tape can never disagree.
  const clocks = replayTape(session).metrics
  const selectedTabId = `ringside-persona-${selected.id}-tab`
  // One person in the room needs no tab strip; a single tab is noise on a projector.
  const tabbed = personas.length > 1

  const selectTabFromKeyboard = (event: React.KeyboardEvent<HTMLButtonElement>, index: number) => {
    let nextIndex: number | null = null
    if (event.key === 'ArrowRight' || event.key === 'ArrowDown') nextIndex = (index + 1) % personas.length
    if (event.key === 'ArrowLeft' || event.key === 'ArrowUp') nextIndex = (index - 1 + personas.length) % personas.length
    if (event.key === 'Home') nextIndex = 0
    if (event.key === 'End') nextIndex = personas.length - 1
    if (nextIndex === null) return
    event.preventDefault()
    setSelectedId(personas[nextIndex].id)
    tabRefs.current[nextIndex]?.focus()
  }
  return (
    <div className="ringside-overlay" role="presentation" onClick={onClose}>
      <section
        ref={surfaceRef}
        className="ringside-take"
        role="dialog"
        aria-modal="true"
        aria-labelledby="ringside-take-heading"
        onClick={(event) => event.stopPropagation()}
      >
        <header>
          <div className="ringside-persona-identity">
            <img src={personaPortraits[selected.id] ?? selected.portrait} alt="" />
            <div>
              <h2 id="ringside-take-heading">For the {selected.role}</h2>
              <small>AKA {selected.nickname}</small>
            </div>
          </div>
          <div className="ringside-priority-chips" aria-label="Room priorities">
            {session.corners.map((corner) => <span key={corner}>{corner}</span>)}
          </div>
        </header>
        {clocks.length > 0 && (
          <div className="ringside-scoreboard" aria-label="The clocks">
            {clocks.map((clock) => (
              <div key={clock.laneId} data-corner={clock.laneId === 'lakebase' ? 'red' : 'blue'} data-floor={clock.value.startsWith('>')}>
                <span>{clock.label}</span>
                <strong>{clock.value}</strong>
                {clock.value.startsWith('>') && <small>Still going when stopped. A floor, not a result.</small>}
              </div>
            ))}
          </div>
        )}
        {tabbed && (
          <nav role="tablist" aria-label="People in the room">
            {personas.map((persona, index) => (
              <button
                ref={(node) => { tabRefs.current[index] = node }}
                id={`ringside-persona-${persona.id}-tab`}
                role="tab"
                type="button"
                aria-selected={selected.id === persona.id}
                aria-controls="ringside-persona-panel"
                tabIndex={selected.id === persona.id ? 0 : -1}
                key={persona.id}
                onClick={() => setSelectedId(persona.id)}
                onKeyDown={(event) => selectTabFromKeyboard(event, index)}
              >
                {persona.role}
              </button>
            ))}
          </nav>
        )}
        <div
          id="ringside-persona-panel"
          className="ringside-persona-panel"
          role={tabbed ? 'tabpanel' : undefined}
          aria-labelledby={tabbed ? selectedTabId : undefined}
        >
          <section className="ringside-cue ringside-result" data-declared={briefing.declared}>
            <h3>What happened</h3>
            <p>{highlightFigures(briefing.result)}</p>
          </section>
          <section className="ringside-cue ringside-why">
            <h3>Why it matters to you</h3>
            <p>{briefing.why}</p>
          </section>
          <section className="ringside-cue ringside-lenses">
            <h3>Your priorities</h3>
            <ul aria-label="The round through each priority the room picked">
              {briefing.lenses.map((lens) => (
                <li key={lens.priority} data-priority={lens.priority}>
                  <b>{lens.priority}</b>
                  <span>{lens.text}</span>
                </li>
              ))}
            </ul>
          </section>
          <section className="ringside-cue ringside-ask">
            <h3>Ask the room</h3>
            <p>{briefing.ask}</p>
          </section>
        </div>
        <button type="button" className="ringside-close" onClick={onClose}>B · Back to the ring</button>
      </section>
    </div>
  )
}

/** One lane of the standing-cost payload, without importing its name. */
type StandingLane = NonNullable<DemoSession['standing_cost']>['lanes'][number]

/**
 * What kind of number a lane is, which is not the same as how big it is.
 *
 * `sealed_shape_only` is the one that matters most here: it is the RDS and
 * Aurora figures, and it is modelled from the sealed instance shape rather than
 * read off an invoice. It has to say so on the same element as the figure.
 */
const COST_ROOM_EVIDENCE: Record<StandingLane['evidence'], string> = {
  rate_card_derived: 'Modelled · from the published rate card',
  posted_actual: 'Measured · from the posted bill',
  posted_projection: 'Measured · projected from the posted bill',
  sealed_shape_only: 'Modelled · from the sealed shape, no bill yet',
  unpriced: 'Unpriced',
}

/**
 * The cost view behind "What it cost", composed rather than authored.
 *
 * Every panel below the strip has one evidence destination here. Explain to the
 * Room deliberately renders none of them: a question about money has a door
 * with money written on it, while the presenter cue stays SAY / ASK / SHOW.
 * Nothing here re-derives a figure.
 *
 * The idle strip is the only new rendering and it invents nothing. Each lane's
 * product, `idle_label`, figure and `evidence` come straight off
 * `session.standing_cost`, which is also what keeps a dollar literal out of
 * this source. It exists because the contrast is the whole finding: RDS
 * PostgreSQL has no idle floor to descend into, so it bills through rounds it
 * is not competing in at all, while Lakebase and Aurora descend to their 60s
 * and 300s floors. That is a fact the payload already carries in `idle_label`,
 * not a claim this component makes on its own.
 *
 * A lane whose figure is `unavailable` prints the word, never a number, and
 * never a zero -- the same rule the panels below it follow.
 *
 * The standing-cost panel is pinned to exactly one render site here, so its
 * six-lane table cannot drift across rounds. The strip and disclosure read the
 * same payload and share `NAMED_ENGINE_LANES`.
 */
export function CostRoom({ session, onClose }: { session: DemoSession; onClose: () => void }) {
  const standing = session.standing_cost
  const descent = session.descent_cost
  const bout = session.bout_cost
  const lanes = standing?.lanes ?? []
  const engines = NAMED_ENGINE_LANES
    .map((id) => lanes.find((lane) => lane.lane_id === id))
    .filter((lane): lane is StandingLane => lane !== undefined)
  // The bill in one breath: three plain questions, each answered with the
  // payload's own headline figure and the payload's own one-sentence summary.
  // Nothing is derived here; a row with no payload behind it is not rendered.
  const breath = [
    standing?.totals
      ? {
          id: 'standing',
          label: 'Right now, with nobody in the ring',
          figure: standing.totals.installation.display,
          note: standing.totals.installation.condition,
          says: 'What the installation bills every hour, bout or no bout. The three engines below are the part people recognize; the Standing cost door has all six lanes.',
        }
      : null,
    descent
      ? {
          id: 'descent',
          label: 'Every time a database winds down to idle',
          figure: descent.lanes.map((lane) => `${lane.product} ${lane.per_descent_headline}`).join(' · '),
          note: `Idle floors ${descent.floor_ratio_label} apart`,
          says: descent.summary,
        }
      : null,
    bout
      ? {
          id: 'bout',
          label: 'What six rounds cost on the other side',
          figure: bout.total_display,
          note: bout.summary,
          says: bout.dearest_claim,
        }
      : null,
  ].filter((row): row is NonNullable<typeof row> => row !== null)
  const dialogRef = useAccessibleDialog<HTMLElement>(true, onClose)
  return (
    <div className="cost-room-overlay" role="presentation" onClick={onClose}>
      <section
        ref={dialogRef}
        className="cost-room"
        role="dialog"
        aria-modal="true"
        aria-labelledby="cost-room-heading"
        onClick={(event) => event.stopPropagation()}
      >
        <header>
          <div>
            <p>What it cost</p>
            <h2 id="cost-room-heading">The bill does not stop with the bell.</h2>
          </div>
          <span>{session.competitor.short_name}</span>
        </header>
        {breath.length > 0 && (
          <section className="cost-room-breath" aria-label="The bill in one breath">
            <h3>The bill in one breath</h3>
            {breath.map((row) => (
              <article key={row.id} data-row={row.id}>
                <span>{row.label}</span>
                <b>{row.figure}</b>
                <small>{row.note}</small>
                <p>{row.says}</p>
              </article>
            ))}
          </section>
        )}
        {engines.length > 0 && (
          <p className="cost-room-strip-caption">What each engine bills while nobody is in the ring, and where each number comes from</p>
        )}
        {engines.length > 0 ? (
          <div className="cost-room-idle" aria-label="What each engine bills while no bout is running">
            {engines.map((lane) => (
              <article key={lane.lane_id} data-lane={lane.lane_id} data-evidence={lane.evidence}>
                <strong>{lane.product}</strong>
                <span>{lane.idle_label}</span>
                <b>{lane.figure.state === 'unavailable' ? 'Unavailable' : lane.figure.display}</b>
                <small>{COST_ROOM_EVIDENCE[lane.evidence]}</small>
              </article>
            ))}
          </div>
        ) : (
          <p className="cost-room-unavailable">
            Unavailable · this session carries no standing-cost payload
          </p>
        )}
        <DescentCostDisclosure session={session} />
        <BoutCostDisclosure session={session} />
        <StandingCostDisclosure session={session} />
        <CostReceiptDisclosure session={session} />
        <button className="cost-room-close" onClick={onClose}>B · Back to the ring</button>
      </section>
    </div>
  )
}

function ReceiptPoster({
  session,
  roundNumber,
  kind,
  fallbackOnly = false,
}: {
  session: DemoSession
  roundNumber: number
  kind: ReceiptKind
  /**
   * When the generated PNG is (or will be) the visible preview, the poster stays
   * in the DOM as a text mirror -- it is how a non-bitmap environment reads the
   * card -- but is visually removed so the modal shows only the one clean Fable
   * card. Only a genuine render failure promotes it back to a visible fallback.
   */
  fallbackOnly?: boolean
}) {
  const receipt = receiptPresentation(session, kind)
  const resultWidth = receipt.verdict.length > 52 ? 'long' : receipt.verdict.length > 36 ? 'medium' : 'short'
  const competitorFighter = fighterLabel(session.competitor.id)
  return (
    <article className={fallbackOnly ? 'receipt-poster receipt-poster--mirror' : 'receipt-poster'} aria-label={kind === 'idle' ? 'Verified back to idle poster preview' : session.towel ? 'Bout result poster preview' : 'Verified result poster preview'}>
      <header className="receipt-ticket-top">
        <div className="receipt-ticket-brand" aria-label="Lakebase: The Anti-Demo">
          <div><strong>Lakebase</strong><span>The Anti-Demo</span></div>
        </div>
        <div className="receipt-verified-stamp"><strong>{receipt.verifiedStamp}</strong><span>{receipt.receiptLabel} {receiptId(session)}</span></div>
      </header>
      <div className="receipt-round-strip">
        <strong>Round {String(roundNumber).padStart(2, '0')}</strong>
        <span>{receipt.title}</span>
        <small>Focus · {receipt.focus}</small>
      </div>
      <div className="receipt-preview-match">
        <section className="receipt-preview-lane" data-corner="red" data-winner={receipt.winner === 'lakebase' || receipt.winner === 'tie'} aria-label="Lakebase receipt result">
          <DatabaseFighter label="LB" corner="red" />
          <div><strong>{receipt.lakebaseLabel ?? 'Lakebase'}</strong><b>{receipt.lakebaseValue}</b><span>{receipt.lakebaseStatus}</span></div>
          {(receipt.winner === 'lakebase' || receipt.winner === 'tie') && <em>{isRoundFive(session) ? roundFiveWinnerChip(session, receipt.winner) : receipt.winner === 'tie' ? 'Verified' : 'Winner'}</em>}
        </section>
        <span className="receipt-preview-vs" aria-hidden="true">VS</span>
        <section className="receipt-preview-lane" data-corner="blue" data-winner={receipt.winner === 'competitor' || receipt.winner === 'tie'} data-capability={receipt.competitorCapabilityGap} aria-label={`${session.competitor.short_name} receipt result`}>
          <DatabaseFighter label={competitorFighter} corner="blue" />
          <div><strong>{receipt.competitorLabel ?? session.competitor.short_name}</strong><b>{receipt.competitorValue}</b><span>{receipt.competitorStatus}</span></div>
          {(receipt.winner === 'competitor' || receipt.winner === 'tie') && <em>{isRoundFive(session) ? roundFiveWinnerChip(session, receipt.winner) : receipt.winner === 'tie' ? 'Verified' : 'Winner'}</em>}
        </section>
      </div>
      <div className="receipt-verdict" data-width={resultWidth}>
        <span>{receipt.verdictLabel}</span>
        <strong>{receipt.verdict}</strong>
        {receipt.integrityDetail && <small>{receipt.integrityDetail}</small>}
      </div>
      <footer className="receipt-stub">
        <div>
          <strong>Fair-start contract</strong>
          <p>{receipt.fairness}</p>
          <small>{receiptAuditStart(session, kind, 'poster')} · {receipt.measuredAt} · Receipt {receiptId(session)}</small>
        </div>
        <b>One live run<span>Not a benchmark</span></b>
      </footer>
    </article>
  )
}

/**
 * The bitmap that actually posts, shown beside the text poster so the operator
 * sees what LinkedIn will receive. The object URL is minted at render time from
 * the blob and revoked when this element unmounts (the parent remounts it per
 * `cardKey`, so a new blob is a new URL). No effect writes state -- that keeps
 * `react-hooks/set-state-in-effect` clean. jsdom has no `createObjectURL`;
 * there this renders nothing and the poster stays the only preview.
 */
function ReceiptCardPreview({ blob, kind }: { blob: Blob; kind: ReceiptKind }) {
  const url = useMemo(
    () => (typeof URL.createObjectURL === 'function' ? URL.createObjectURL(blob) : null),
    [blob],
  )
  useEffect(
    () => () => { if (url && typeof URL.revokeObjectURL === 'function') URL.revokeObjectURL(url) },
    [url],
  )
  if (!url) return null
  return (
    <figure className="receipt-card-preview">
      <img src={url} width={1200} height={627} alt={kind === 'idle' ? 'The back-to-idle card exactly as it will post' : 'The result card exactly as it will post'} />
      <figcaption>8-bit card · exactly as it will post</figcaption>
    </figure>
  )
}

// Exported for the share dialog's redraw test.
export function ShareReceipt({
  session,
  roundNumber,
  kind,
  onClose,
}: {
  session: DemoSession
  roundNumber: number
  kind: ReceiptKind
  onClose: () => void
}) {
  const post = kind === 'idle' ? linkedInIdleReceipt(session) : linkedInReceipt(session, roundNumber)
  const [status, setStatus] = useState<string | null>(null)
  const dialogRef = useAccessibleDialog<HTMLElement>(true, onClose)

  // Which layouts this receipt can actually draw. Both health-bars (1b) and
  // knockout (1a) are present on any complete, untowelled, named-winner receipt;
  // a towel/tie/incomplete receipt has neither and only ever shows the
  // scorecard, so the selector is hidden. The preference is modal-local state,
  // so every fresh Share modal starts on the default (health-bars).
  const presentation = receiptPresentation(session, kind)
  const availableStyles: ReceiptCardStyle[] = []
  if (presentation.healthBars) availableStyles.push('health-bars')
  if (presentation.knockout) availableStyles.push('knockout')
  const [preferredStyle, setPreferredStyle] = useState<ReceiptCardStyle>(DEFAULT_RECEIPT_CARD_STYLE)
  const cardStyle = availableStyles.includes(preferredStyle)
    ? preferredStyle
    : availableStyles[0] ?? DEFAULT_RECEIPT_CARD_STYLE

  // Halloween (v1.2.1): in season, the layouts above can be drawn in the Halloween skin. It
  // is offered checked, and unchecking it gives the original card; the facts are the same.
  // Out of season, or for a scorecard-only receipt, the box isn't there at all.
  const halloweenOffered = availableStyles.length > 0 && isHalloweenSeason()
  const [halloweenChosen, setHalloweenChosen] = useState(true)
  const cardTheme: ReceiptCardTheme = halloweenOffered && halloweenChosen ? 'halloween' : 'classic'

  const cardKey = `${session.id}:${session.updated_at}:${roundNumber}:${kind}:${cardStyle}:${cardTheme}`
  const [renderedCard, setRenderedCard] = useState<{ key: string; blob: Blob } | null>(null)
  const [failedCardKey, setFailedCardKey] = useState<string | null>(null)
  const cardBlob = renderedCard?.key === cardKey ? renderedCard.blob : null
  const cardRenderFailed = failedCardKey === cardKey

  // The card is drawn from what the receipt says, not from the object that carried it.
  // A reconcile hands this dialog a new session object even when the server's snapshot
  // has not changed, and each one used to redraw and re-encode the PNG and swap its
  // object URL: five canvases in three seconds while the event stream was down.
  // `updated_at` cannot key the drawing either: a cooldown event changes what the idle
  // card draws and keeps `updated_at` (round4.ts, `applyRunEventSnapshot`).
  const sessionSignature = JSON.stringify(session)
  const cardSession = useMemo(() => JSON.parse(sessionSignature) as DemoSession, [sessionSignature])

  useEffect(() => {
    let current = true
    void renderReceiptCard(cardSession, roundNumber, kind, cardStyle, cardTheme)
      .then((blob) => { if (current) setRenderedCard({ key: cardKey, blob }) })
      .catch(() => { if (current) setFailedCardKey(cardKey) })
    return () => { current = false }
  }, [cardKey, cardStyle, cardTheme, kind, roundNumber, cardSession])

  async function copyPost(updateStatus = true): Promise<boolean> {
    try {
      if (navigator.clipboard?.writeText) {
        await navigator.clipboard.writeText(post)
      } else {
        const textarea = document.createElement('textarea')
        textarea.value = post
        textarea.style.position = 'fixed'
        textarea.style.opacity = '0'
        document.body.appendChild(textarea)
        textarea.select()
        const copied = document.execCommand('copy')
        textarea.remove()
        if (!copied) throw new Error('Copy was blocked')
      }
      if (updateStatus) setStatus('Caption copied')
      return true
    } catch {
      if (updateStatus) setStatus('Caption copy was blocked')
      return false
    }
  }

  async function prepareLinkedInPost() {
    if (!cardBlob) return
    const linkedinUrl = 'https://www.linkedin.com/feed/?shareActive=true'
    const filename = receiptCardFilename(session, roundNumber, kind, cardStyle, cardTheme)
    const file = new File([cardBlob], filename, { type: 'image/png' })
    const shareData: ShareData = {
      files: [file],
      title: 'Lakebase: The Anti-Demo',
      text: post,
    }
    const outcome = await offerNativeShare(shareData)
    if (outcome === 'shared') {
      setStatus('8-bit card sent to your share target')
      return
    }

    // A dismissed sheet lands here rather than returning: the operator still
    // wants the post, so they still get the tab, the PNG and the caption.
    const dismissed = shareDismissalPrefix(outcome)
    window.open(linkedinUrl, '_blank', 'noopener,noreferrer')
    const download = downloadReceiptCard(session, roundNumber, kind, cardStyle, cardTheme, cardBlob)
    const caption = copyPost(false)
    const [downloadResult, captionCopied] = await Promise.all([download.then(() => true).catch(() => false), caption])
    if (downloadResult && captionCopied) {
      setStatus(`${dismissed}Ready · Add media → choose the downloaded PNG → paste the caption`)
    } else if (downloadResult) {
      setStatus(`${dismissed}PNG downloaded · Add it with LinkedIn’s media button`)
    } else {
      // Not "use Download card": there is no such control on this screen, and
      // this branch is the one where the automatic download already failed.
      setStatus(`${dismissed}LinkedIn opened · Screenshot this card, then Add media`)
    }
  }

  return (
    <div className="receipt-overlay" role="presentation" onClick={onClose}>
      <section ref={dialogRef} className="receipt-modal" role="dialog" aria-modal="true" aria-labelledby="receipt-heading" onClick={(event) => event.stopPropagation()}>
        <header>
          <h2 id="receipt-heading">{kind === 'idle' ? 'Share idle proof' : 'Share the proof'}</h2>
        </header>
        <div className="receipt-previews">
          {cardBlob ? (
            <ReceiptCardPreview key={cardKey} blob={cardBlob} kind={kind} />
          ) : cardRenderFailed ? null : (
            <p className="receipt-card-loading" role="status">Rendering the 8-bit card…</p>
          )}
          {/* The PNG is the one visible card (the full Fable layout). The poster
              stays mounted as a text mirror -- read by tests and screen readers,
              promoted to a visible fallback only if the bitmap never rendered. */}
          <ReceiptPoster
            session={session}
            roundNumber={roundNumber}
            kind={kind}
            fallbackOnly={!cardRenderFailed}
          />
        </div>
        {availableStyles.length > 1 && (
          <div className="receipt-style-toggle" role="group" aria-label="Share card style">
            <span className="receipt-style-label">Card style</span>
            {availableStyles.map((styleOption) => {
              const optionLabel = styleOption === 'health-bars' ? 'Health Bars' : 'Knockout'
              const selected = cardStyle === styleOption
              return (
                <button
                  key={styleOption}
                  type="button"
                  className="receipt-style-option"
                  aria-pressed={selected}
                  data-selected={selected}
                  onClick={() => { setPreferredStyle(styleOption); setStatus(null) }}
                >
                  {optionLabel}
                </button>
              )
            })}
          </div>
        )}
        {halloweenOffered && (
          <label className="receipt-theme-toggle">
            <input
              type="checkbox"
              checked={halloweenChosen}
              onChange={(event) => { setHalloweenChosen(event.target.checked); setStatus(null) }}
            />
            Halloween card
          </label>
        )}
        <p className="receipt-share-note">LinkedIn desktop needs the PNG added as media; browser image paste is not reliable.</p>
        {status && <p className="receipt-status" role="status">{status}</p>}
        <div className="receipt-actions">
          <button className="game-back" onClick={onClose}>B · Back</button>
          <button className="receipt-download" onClick={() => { void copyPost() }}>Select · Copy caption</button>
          <button
            className="receipt-linkedin"
            disabled={!cardBlob}
            onClick={prepareLinkedInPost}
          >
            A · {cardBlob ? 'Prepare LinkedIn post' : cardRenderFailed ? 'Card unavailable' : 'Preparing 8-bit card…'}{/* gitleaks:allow (16-char state identifier, not a credential) */}
          </button>
        </div>
      </section>
    </div>
  )
}

/**
 * Why the return-to-idle clocks differ before either product does anything.
 *
 * Lakebase's shortest supported suspend timeout is 60s; Aurora's shortest
 * supported auto-pause delay is 300s and AWS rejects anything lower, so at
 * least 240s of any margin on this screen is a configuration floor rather than
 * a difference in how fast either engine settles. Naming that is the difference
 * between a disclosed measurement and an implied speed claim.
 *
 * The RDS variant is not a smaller number, it is no number: provisioned RDS has
 * no automatic idle pause, so `server/targets.py` reports the lane ineligible
 * and it is never timed.
 *
 * The second line adds the half the floor framing leaves out: that floor is
 * *billed*. It deliberately does not say Lakebase idles free, because it does
 * not -- Lakebase bills its 60s exactly as Aurora bills its 300s, and a customer
 * who knows that would take apart any copy implying otherwise. What survives the
 * challenge is the ratio, and the fact that a floor is charged per descent rather
 * than per day. Figures come from the server payload rather than being written
 * here, so a resize or a price change cannot leave this sentence behind; with no
 * payload the line is omitted rather than guessed.
 *
 * The one hard-written clause is the measured tail: a 15.31s Round 1 bout against
 * 420s of billed capacity, 97.2% of it after the bell. That reading is CloudWatch
 * out of band, not something the app samples, so there is no payload to take it
 * from. It states a ratio and a duration and no dollar total, because the model's
 * Aurora method is being corrected and a total would move.
 */
export function IdlePolicyFloor({
  competitorId,
  competitorCannotIdle,
  descentCost,
}: {
  competitorId: CompetitorId
  competitorCannotIdle: boolean
  descentCost?: DescentCostSnapshot | null
}) {
  const noIdleName = byCompetitor(competitorId, { aurora: 'Aurora', rds: 'Provisioned RDS', azure: 'Azure Database for PostgreSQL', alloydb: 'AlloyDB' })
  const lakebase = descentCost?.lanes.find((lane) => lane.lane_id === 'lakebase')
  const competitor = descentCost?.lanes.find((lane) => lane.lane_id === 'competitor')
  return (
    <>
      <p className="between-policy-floor">
        <span>Idle policy · not idle speed</span>
        {competitorCannotIdle
          ? `Lakebase is set to its shortest supported timeout, 60s. ${noIdleName} has no automatic idle pause at all, so its lane is not timed here.`
          : 'Each side is set to its shortest supported timeout — Lakebase 60s, Aurora 300s. AWS will not accept below 300s, so 240s of any gap is a product floor, not a setting we picked.'}
      </p>
      {lakebase && competitor && (
        <p className="between-floor-cost">
          <span>Floor is billed · not free on either side</span>
          {competitor.descends
            ? `Both engines bill that floor — up to ${competitor.per_descent_headline} a descent on ${competitor.product.split(' ')[0]}, ${lakebase.per_descent_headline} on Lakebase. You pay it on every descent, not once a day. Measured once on Round 1: a 15.31s bout, 420s of billed capacity, 97.2% of it after the bell.`
            : `Lakebase's 60s is billed too, about ${lakebase.per_descent_headline} a descent. That lane never descends at all — it bills ${competitor.per_descent_headline} a day per instance, idle or not.`}
        </p>
      )}
    </>
  )
}

function CooldownDetails({
  session,
  onClose,
}: {
  session: DemoSession
  onClose: () => void
}) {
  const cooldown = session.cooldown
  const dialogRef = useAccessibleDialog<HTMLElement>(true, onClose)
  if (!cooldown) return null
  const lakebase = cooldown.lanes.lakebase
  const competitor = cooldown.lanes.competitor
  const deleting = cooldown.mode !== 'return_to_idle'
  const recovery = cooldown.mode === 'delete_recovery_environment'
  const originOffset = cooldownOriginOffsetCopy(cooldown, session.competitor.short_name)
  return (
    <div className="replay-overlay" role="presentation" onClick={onClose}>
      <section ref={dialogRef} className="replay-modal cooldown-details" role="dialog" aria-modal="true" aria-labelledby="cooldown-details-heading" onClick={(event) => event.stopPropagation()}>
        <header>
          <div><p>Control-plane replay</p><h2 id="cooldown-details-heading">How the clocks stop</h2></div>
          <span>{deleting ? 'Owned artifacts only' : 'No SQL polling'}</span>
        </header>
        <div className="replay-lanes cooldown-detail-lanes">
          <article data-corner="red">
            <strong>Lakebase control plane</strong>
            <b>{deleting ? lakebase.state === 'confirmed_deleted' ? 'DELETED confirmed' : 'Deleting' : lakebase.state === 'confirmed_zero' ? 'IDLE confirmed' : 'Watching'}</b>
            <span>Call · <code>{deleting ? 'databricks postgres get-branch' : 'databricks postgres get-endpoint'}</code></span>
            <span>Read · <code>{deleting ? 'resource absent' : 'status.current_state'}</code></span>
            <span>Stop · <code>{deleting ? `${recovery ? 'recovery branch' : 'branch'} absent` : 'verified transaction + final connection close + current IDLE'}</code></span>
            {!deleting && <span>Fallback · repeated independent <code>IDLE</code> polls with monotonic dwell</span>}
            <p>Now · {lakebase.status}</p>
          </article>
          <article>
            <strong>{session.competitor.short_name} control plane</strong>
            <b>{deleting ? competitor.state === 'confirmed_deleted' ? 'DELETED confirmed' : 'Deleting' : competitor.state === 'confirmed_zero' ? 'PAUSED confirmed' : competitor.state === 'not_supported' ? 'Not supported' : 'Watching'}</b>
            {deleting ? (
              <>
                <span>Calls · <code>{byCompetitor(session.competitor.id, { aurora: 'RDS DescribeDBInstances + DescribeDBClusters', rds: 'RDS DescribeDBInstances', azure: 'Azure Resource Manager GET flexibleServers', alloydb: 'AlloyDB Admin API GET clusters/<copy>' })}</code></span>
                <span>Read · owned {recovery ? 'recovery' : 'isolated'} resources absent</span>
                <span>Stop · deletion confirmed</span>
              </>
            ) : byCompetitor(session.competitor.id, {
              aurora: (
                <>
                  <span>Calls · <code>RDS DescribeDBClusters + DescribeEvents</code></span>
                  <span>Fallback · <code>CloudWatch GetMetricStatistics</code></span>
                  <span>Stop · <code>Successfully paused</code> event; fallback: two fresh 0 ACU samples</span>
                </>
              ),
              rds: (
                <>
                  <span>Call · <code>RDS DescribeDBInstances</code></span>
                  <span>Read · engine, version, class, status</span>
                  <span>Stop · not timed; no automatic scale-to-zero</span>
                </>
              ),
              azure: (
                <>
                  <span>Call · none: Round 1 stands no Azure PostgreSQL server up</span>
                  <span>Stop · not timed; no automatic scale-to-zero</span>
                </>
              ),
              alloydb: (
                <>
                  <span>Call · none: Round 1 stands no AlloyDB instance up</span>
                  <span>Stop · not timed; no automatic scale-to-zero</span>
                </>
              ),
            })}
            <p>Now · {competitor.status}</p>
          </article>
        </div>
        {!deleting && (
          <section className="cooldown-provenance" aria-label="Timer evidence and arithmetic">
            <h3>Timer evidence and arithmetic</h3>
            <p>{originOffset}</p>
            <div>
              {([lakebase, competitor]).map((lane) => (
                <article key={lane.id}>
                  <strong>{lane.name}</strong>
                  <span>Last connection closed · <code>{lane.started_at}</code></span>
                  <span>Last control-plane check · <code>{lane.checked_at ?? 'not recorded'}</code></span>
                  <span>Provider <code>update_time</code> · <code>{lane.provider_updated_at ?? 'not available'}</code></span>
                  <span>Evidence class · <code>{cooldownEvidenceClass(lane)}</code></span>
                  <span>
                    Arithmetic · <code>{lane.elapsed_ms === null
                      ? `live: shared display tick - ${lane.started_at}`
                      : `${lane.confirmed_at ?? lane.checked_at ?? 'stop observation'} - ${lane.started_at} = ${lane.elapsed_ms.toFixed(3)} ms`}</code>
                  </span>
                </article>
              ))}
            </div>
            <p>Polling and delivery lag never extends a frozen result. The server’s first terminal lane snapshot owns the displayed stop value.</p>
            <IdlePolicyFloor competitorId={session.competitor.id} competitorCannotIdle={competitor.state === 'not_supported'} descentCost={session.descent_cost} />
          </section>
        )}
        <ol className="cooldown-proof-rules">
          <li><span>01</span><div><strong>Lane-owned starts</strong><small>Each final connection close</small></div></li>
          <li><span>02</span><div><strong>One display tick</strong><small>Both live clocks update together</small></div></li>
          <li><span>03</span><div><strong>Read-only watchers</strong><small>No SQL wake effect</small></div></li>
        </ol>
        <button className="replay-close" onClick={onClose}>B · Back to the clocks</button>
      </section>
    </div>
  )
}

export function BetweenRounds({
  session,
  competitor,
  error,
  onRingAgain,
  onRetryCleanup,
  onNextRound,
  onScorecard,
  commentaryOpen,
  onToggleCommentary,
  missedCalls = 0,
}: {
  session: DemoSession
  competitor: string
  /** Why a press did nothing, when the ring refused it. */
  error?: string | null
  onRingAgain: () => void
  onRetryCleanup: () => void
  onNextRound: () => void
  onScorecard: () => void
  commentaryOpen: boolean
  onToggleCommentary: () => void
  /** Calls the play-by-play never got to make; see `RingsideCommentator`. */
  missedCalls?: number
}) {
  const [showIdleReceipt, setShowIdleReceipt] = useState(false)
  const [showDetails, setShowDetails] = useState(false)
  const cooldown = session.cooldown
  const sharedNow = useSharedCooldownTick(cooldown)
  if (!cooldown) return null
  const ready = cooldown.state === 'ready'
  const failed = cooldown.state === 'failed'
  const deleting = cooldown.mode !== 'return_to_idle'
  const recoveryCleanup = cooldown.mode === 'delete_recovery_environment'
  const shareableIdleProof = isShareableIdleProof(session)
  const competitorCannotIdle = !deleting && cooldown.lanes.competitor.state === 'not_supported'
  const noIdleShortName = byCompetitor(session.competitor.id, { aurora: 'Aurora', rds: 'RDS', azure: 'Azure PostgreSQL', alloydb: 'AlloyDB' })
  const resetStatus = deleting
    ? failed
      // The server's own reason, as Round 1 shows it, e.g. that the cleanup lost its
      // ring fence; the fixed sentence stays for a failure that carries none.
      ? `Cleanup stopped · ${(cooldown.failure ?? `One or more ${recoveryCleanup ? 'recovery' : 'isolated'} environments could not be removed`).replace(/\.$/, '')} · Retry cleanup`
      : ready
        ? `Both ${recoveryCleanup ? 'recovery' : 'isolated'} environments removed · RING AGAIN is ready`
        : `Clocks are live · Removing only the owned ${recoveryCleanup ? 'recovery' : 'test'} environments`
    // The server's own reason. "Waiting for each database to become idle" beside
    // RETRY CLEANUP described a wait the server had already given up on.
    : failed
      ? `Reset stopped · ${(cooldown.failure ?? 'Return to idle was not confirmed').replace(/\.$/, '')} · Retry cleanup`
    : competitorCannotIdle
      ? ready
        ? `Lakebase IDLE · ${noIdleShortName} has no automatic scale-to-zero · RING AGAIN is ready`
        : `Lakebase clock is live · ${noIdleShortName} has no automatic scale-to-zero`
      : ready
        ? 'Both databases IDLE · RING AGAIN is ready'
        : 'Waiting for each database to become idle'
  const liveReferenceStartedAt = latestCooldownLaneStart(cooldown)
  const waitingLabel = deleting ? 'Waiting for cleanup' : 'Waiting for idle'
  return (
    <main className="retro-screen between-screen">
      <p className="pixel-kicker">{recoveryCleanup ? 'Round 3' : deleting ? 'Round 2' : 'Round 1'} · Re-do reset</p>
      <h1>{recoveryCleanup ? 'Clear the recovery corner' : deleting ? 'Clear the test corner' : 'Back to idle'}</h1>
      <p className="between-rule">
        {recoveryCleanup
          ? 'Both clocks started together at 0:00. Each stops only when its owned recovery environment is confirmed deleted.'
          : deleting
          ? 'Both clocks started together at 0:00. Each stops only when its isolated environment is confirmed deleted.'
          : "Each timer starts after that database's last connection closes."}
      </p>
      <div className="cooldown-match">
        <CooldownLane key={`lakebase:${cooldown.lanes.lakebase.started_at}`} lane={cooldown.lanes.lakebase} label="Lakebase" corner="red" mode={cooldown.mode} sharedNow={sharedNow} liveReferenceStartedAt={liveReferenceStartedAt} />
        <b>VS</b>
        <CooldownLane key={`competitor:${cooldown.lanes.competitor.started_at}`} lane={cooldown.lanes.competitor} label={competitor} corner="blue" mode={cooldown.mode} sharedNow={sharedNow} liveReferenceStartedAt={liveReferenceStartedAt} />
      </div>
      <p className="between-status" data-ready={ready}>{resetStatus}</p>
      {error && <p className="between-refusal" role="alert">{error}</p>}
      {!ready && !failed && (
        <RingsideCommentator
          session={session}
          open={commentaryOpen}
          onToggle={onToggleCommentary}
          cooldown
          missedCalls={missedCalls}
        />
      )}
      <div className="between-actions">
        <div className="between-tools">
          <button className="between-details" onClick={() => setShowDetails(true)}>Select · More details</button>
          <button className="between-scorecard" onClick={onScorecard}>Select · Scorecard</button>
          {shareableIdleProof && <button className="between-share" onClick={() => setShowIdleReceipt(true)}>Start · Share idle proof</button>}
        </div>
        <div className="between-main-actions">
          <button className="game-back" onClick={onNextRound}>B · Next round</button>
          <button
            className="game-primary"
            disabled={!ready && !failed}
            onClick={failed ? onRetryCleanup : onRingAgain}
          >
            A · {failed ? 'Retry cleanup' : ready ? 'Ring again' : waitingLabel}
          </button>
        </div>
      </div>
      {showDetails && <CooldownDetails session={session} onClose={() => setShowDetails(false)} />}
      {showIdleReceipt && <ShareReceipt session={session} roundNumber={1} kind="idle" onClose={() => setShowIdleReceipt(false)} />}
    </main>
  )
}

/**
 * One round of the ledger: what the round is, what it proves, and who took it.
 *
 * Four aligned fields, left to right, in the order a reader needs them: which
 * round, what it did, what the proof was, and the verdict. The verdict sits last
 * and right-aligned because it is the column somebody scans down -- the whole
 * complaint that produced this screen was a scorecard you could read top to
 * bottom without ever learning who won.
 */
function FinaleRow({ beat, result, record, latest, opponent, opponentId }: {
  beat: FinaleBeat
  /** Null when the record has been read and holds nothing for this round. */
  result: RoundResult | null
  /**
   * Whether the record has been read. Only a read record can assert an absence:
   * while it is being read, or after the read failed, no row says "not run yet".
   */
  record: RecordState
  /**
   * The round this operator just finished. Lit because it is the one row whose
   * figure was produced in front of the room, which is a fact about when it was
   * measured and not a claim that it is worth more than the other five.
   */
  latest: boolean
  /** The blue corner's chip, the fight card's own, for the lane badge. */
  opponent: { badge: string; name: string }
  /** The fight card's own competitor, for a row whose record names none. */
  opponentId?: CompetitorId
}) {
  const verdict: LedgerVerdict = verdictFor(result, record)
  // A result from an earlier day says so, or the ledger reads as one sitting.
  const day = record !== 'read' || !result ? null : ledgerDay(result)
  // The same two bars the share card draws, so the screen and the image agree.
  const bars = finaleLaneBars(result)
  // The corner this round was actually against: the ledger keeps each round's latest
  // bout whoever it faced, so after an RDS Round 6 an Aurora Round 1 still says AUR.
  const rowOpponent = result?.opponentId && result.opponent
    ? { badge: opponentBadge(result.opponentId), name: result.opponent }
    : opponent
  // Keep the finale scorecard concise; hold/check details remain on the Round 5 receipt.
  const proofOpponent = result?.opponentId ?? opponentId
  const proof = beat.roundId === 'survive_connection_spike'
    ? result?.status === 'no_result' || result?.status === 'abandoned'
      ? 'A 30s hold is required on each lane'
      : '10,000 clients held / lane · multiplexing proved'
    : proofOpponent
      ? byCompetitor(proofOpponent, {
          aurora: beat.proof,
          rds: beat.proof,
          azure: beat.azureProof ?? beat.proof,
          alloydb: beat.alloydbProof ?? beat.proof,
        })
      : beat.proof
  const lane = (side: FinaleLane, corner: 'red' | 'blue', badge: string) => (
    <div className="finale-lane" data-corner={corner} aria-hidden="true">
      <b>{badge}</b>
      <span
        className="finale-track"
        data-empty={side.share === null ? 'true' : undefined}
        data-lower-bound={side.lowerBound ? 'true' : undefined}
        data-inside={side.share !== null && side.share > 0.72 ? 'true' : undefined}
      >
        {side.share !== null && <i style={{ width: `${Math.max(1.5, Math.min(100, side.share * 100))}%` }} />}
        {side.label && <em>{side.label}</em>}
      </span>
    </div>
  )

  return (
    <article
      className="finale-beat"
      data-accent={beat.accent}
      data-status={record !== 'read' ? record : result?.status ?? 'unrun'}
      data-latest={latest ? 'true' : undefined}
    >
      <header><span>{beat.number}</span><strong>{beat.title}</strong></header>
      <h2>{beat.flow}</h2>
      <p>
        {proof}
        {/* The lane fact that qualifies the verdict, next to the evidence rather
            than next to our own number: the reason a corner has no figure is a
            statement about that corner. */}
        {verdict.laneNote && <em>{verdict.laneNote}</em>}
      </p>
      {/* One concise accessible summary owns both lane facts. The painted bars
          stay hidden below it so a screen reader hears each clock/state once,
          while still getting the losing lane a compact verdict can omit. */}
      <div
        className="finale-bars"
        role="group"
        aria-label={`Lane facts · Lakebase: ${bars.lakebase.label || 'no result'} · ${rowOpponent.name}: ${bars.opponent.label || 'no result'}`}
      >
        {lane(bars.lakebase, 'red', 'LB')}
        {lane(bars.opponent, 'blue', rowOpponent.badge)}
      </div>
      <div className="finale-win">
        {verdict.winner
          ? <b><span aria-hidden="true">{verdict.winner.badge}</span>{verdict.winner.name}</b>
          : <b>{verdict.outcome}</b>}
        {verdict.figure && <i>{verdict.figure}</i>}
        {verdict.qualifier && <u>{verdict.qualifier}</u>}
        {day && <u>{day}</u>}
      </div>
    </article>
  )
}

export function Finale({ session, onBack, onSummary }: {
  session: DemoSession
  onBack: () => void
  /**
   * Forward, to the record of what this operator actually ran. The beats above are
   * the same six every time -- they are the product's story, not this run's -- so
   * the run's own results live on their own screen rather than displacing them.
   */
  onSummary: () => void
}) {
  const [cardBlob, setCardBlob] = useState<Blob | null>(null)
  const [cardFailed, setCardFailed] = useState(false)
  const [shareStatus, setShareStatus] = useState<string | null>(null)
  /**
   * The record this installation has on disk, which is what the ledger scores.
   *
   * `null` while the read is outstanding and `[]` once it has failed, so the two
   * are never conflated: an empty record and an unread one produce different
   * rows, and printing "not run yet" against a round that did run because a
   * fetch failed would be the worst kind of wrong on a scorecard.
   */
  const [receipts, setReceipts] = useState<BoutReceipt[] | null>(null)
  const [recordFailed, setRecordFailed] = useState(false)

  useEffect(() => {
    let current = true
    api.receipts()
      .then((response) => {
        if (!current) return
        setReceipts(response.receipts)
        setRecordFailed(false)
      })
      .catch(() => {
        if (!current) return
        setReceipts([])
        setRecordFailed(true)
      })
    return () => { current = false }
  }, [session.id])

  /**
   * Memoised because the card effect depends on it: a fresh Map every render
   * would re-encode a 1200x627 PNG on every render.
   */
  const roundResults = useMemo(
    () => new Map(summariseRounds(receipts ?? []).map((result) => [result.roundId, result])),
    [receipts],
  )

  useEffect(() => {
    // The card names winners, so it waits for the record. Rendering before the
    // read lands would bake "NOT RUN YET" into the image for every round and
    // then quietly replace it, and whoever hit share first would have the wrong
    // one. `receipts` is null only while the read is outstanding.
    if (receipts === null) return
    let current = true
    void renderFinaleCard(session, roundResults, !recordFailed)
      .then((blob) => {
        if (!current) return
        setCardBlob(blob)
        setCardFailed(false)
      })
      .catch(() => {
        if (!current) return
        setCardFailed(true)
      })
    return () => { current = false }
  }, [session, receipts, roundResults, recordFailed])

  async function copyCaption(): Promise<boolean> {
    const caption = finaleCaption(session)
    try {
      if (navigator.clipboard?.writeText) {
        await navigator.clipboard.writeText(caption)
      } else {
        const textarea = document.createElement('textarea')
        textarea.value = caption
        textarea.style.position = 'fixed'
        textarea.style.opacity = '0'
        document.body.appendChild(textarea)
        textarea.select()
        const copied = document.execCommand('copy')
        textarea.remove()
        if (!copied) throw new Error('Copy was blocked')
      }
      return true
    } catch {
      return false
    }
  }

  async function shareFinale() {
    if (!cardBlob) return
    const filename = finaleCardFilename(session)
    const file = new File([cardBlob], filename, { type: 'image/png' })
    const shareData: ShareData = {
      files: [file],
      title: 'Lakebase: The Anti-Demo · Six-round finale',
      text: finaleCaption(session),
    }
    const outcome = await offerNativeShare(shareData)
    if (outcome === 'shared') {
      setShareStatus('Full fight card sent to your share target')
      return
    }

    // Same reason as the receipt card: dismissing the sheet is not abandoning
    // the post, so the download path runs either way.
    const dismissed = shareDismissalPrefix(outcome)
    window.open('https://www.linkedin.com/feed/?shareActive=true', '_blank', 'noopener,noreferrer')
    const [downloaded, copied] = await Promise.all([
      downloadFinaleCard(session, cardBlob).then(() => true).catch(() => false),
      copyCaption(),
    ])
    setShareStatus(dismissed + (downloaded && copied
      ? 'Ready · Add the downloaded PNG, then paste the copied caption'
      : downloaded
        ? 'PNG downloaded · Add it with LinkedIn’s media button'
        : copied
          ? 'Caption copied · Add this screen as media'
          : 'LinkedIn opened · Download or screenshot this final card'))
  }

  const results = roundResults

  return (
    <main className="retro-screen finale-screen" aria-label="Six-round final recap">
      <header className="finale-header">
        <div>
          <p>Final bell · The six-round story</p>
          <h1>Six rounds.</h1>
          <span>From live applications to the lakehouse—and back again.</span>
        </div>
        <div className="finale-bill">
          {/* The same two fighters as the fight card, named once with their own
              chips, so the ledger reads as the same production. Named here
              rather than on all six rows because each row's verdict belongs to
              the corner that actually took it -- printing both names on a row
              the blue corner was never in would imply it lost that round. */}
          <ul className="finale-corners" aria-label="Corners">
            <li data-corner="red"><b>LB</b><span>LAKEBASE</span></li>
            <li data-corner="blue">
              <b>{opponentBadge(session.competitor.id)}</b>
              <span>{session.competitor.short_name}</span>
            </li>
          </ul>
          <strong>SHARE READY</strong>
        </div>
      </header>

      <section className="finale-grid" aria-label="All six round summaries">
        {FINALE_BEATS.map((beat) => (
          <FinaleRow
            key={beat.number}
            beat={beat}
            result={results.get(beat.roundId) ?? null}
            record={receipts === null ? 'reading' : recordFailed ? 'unread' : 'read'}
            latest={beat.roundId === session.round.id}
            opponent={{
              badge: opponentBadge(session.competitor.id),
              name: session.competitor.short_name,
            }}
            opponentId={session.competitor.id}
          />
        ))}
      </section>

      <footer className="finale-footer">
        {recordFailed && (
          <p className="finale-share-status" role="status">
            The record on disk could not be read just now · every result above is unstated, not absent
          </p>
        )}
        {shareStatus && <p className="finale-share-status" role="status">{shareStatus}</p>}
        <div className="finale-actions">
          <button type="button" className="game-back" onClick={onBack}>B · Fight card</button>
          <button type="button" className="finale-summary" onClick={onSummary}>Next · The rounds you ran</button>
          <button
            type="button"
            className="finale-share"
            disabled={!cardBlob}
            onClick={() => { void shareFinale() }}
          >
            Start · {cardBlob ? 'Share the full card' : cardFailed ? 'Card unavailable' : 'Preparing full card…'}
          </button>
        </div>
      </footer>
    </main>
  )
}

export function FinalScorecard({ entries, credits, onBack }: { entries: ScorecardEntry[]; credits: CreditsEntry; onBack: () => void }) {
  const tally = creditsTally(entries)
  return (
    <main className="retro-screen scorecard-screen">
      <p className="pixel-kicker">Final bell</p>
      <h1>Scorecard</h1>
      {/* Raced and unraced rounds are counted apart. A round the opponent never
          entered is a capability gap, not a verified win, and folding it into the
          win count is the easiest number on this screen to challenge. The count
          comes from `creditsTally` so the staff roll cannot disagree with the
          card it says it is restating. */}
      <p className="scorecard-tally">
        Lakebase · {tally.lakebaseWins} verified win{tally.lakebaseWins === 1 ? '' : 's'}
        {tally.uncontested > 0 && ` · ${tally.uncontested} uncontested round${tally.uncontested === 1 ? '' : 's'} · no opponent time to compare`}
        {(tally.incomplete ?? 0) > 0 && ` · ${tally.incomplete} incomplete comparison${tally.incomplete === 1 ? '' : 's'} · no winner declared`}
        {tally.abandoned > 0 && ` · ${tally.abandoned} abandoned round${tally.abandoned === 1 ? '' : 's'} · no result declared`}
      </p>
      <div className="scorecard-list">
        {entries.length === 0 && <p className="scorecard-empty">No completed bouts yet.</p>}
        {entries.map((entry, index) => (
          <article
            className="scorecard-row"
            key={entry.session_id}
            data-comparison={scorecardComparison(entry)}
          >
            <div>
              <span>Round {scorecardRoundNumber(entry.round_id) ?? index + 1}</span>
              <strong>{entry.round_title}</strong>
              <small>{entry.competitor_capability_gap ? `${entry.competitor} · NO LANE BUILT` : `VS ${entry.competitor}`}</small>
            </div>
            <dl>
              <div><dt>{scorecardProofLabel(entry)}</dt><dd>{scorecardLakebaseValue(entry)} <span>{entry.lakebase_lower_bound_ms == null ? 'LB' : 'LB · LOWER BOUND'}</span> · {scorecardCompetitorValue(entry)} <span>{scorecardCompetitorLabel(entry)}</span></dd></div>
              {/* An abandoned round finished nothing, so it had nothing to reset,
                  and Rounds 4 to 6 have no reset at all. Printing the reset
                  contract's WATCHING placeholder beside either would claim a
                  cooldown that never started. */}
              {!scorecardIsAbandoned(entry) && scorecardResetLabel(entry) !== null && (
                <div><dt>{scorecardResetLabel(entry)}</dt><dd>{scorecardResetValue(entry.cooldown?.lakebase_state, entry.cooldown?.lakebase_ms)} <span>LB</span> · {scorecardResetValue(entry.cooldown?.competitor_state, entry.cooldown?.competitor_ms)} <span>OPP</span></dd></div>
              )}
            </dl>
            {entry.competitor_capability_gap && (
              <p className="scorecard-gap">
                Capability gap, not a race · no {cloudOfKind(kindForName(entry.competitor))} lane
                was built, so nothing was timed against it and there is no margin to report.
              </p>
            )}
            {(entry.contract_status === 'comparison_incomplete'
              || entry.contract_status === 'guardrail_failure'
              || (entry.contract_status === 'cleanup_failure' && entry.formal_winner === null)) && (
              <p className="scorecard-gap">
                Comparison incomplete · no formal winner or margin was declared.
              </p>
            )}
            {/* Verbatim from the ledger, not paraphrased: the finale screen
                describes the same stopped round, and a card that says it
                differently invites the reader to pick which one is the claim. */}
            {scorecardIsAbandoned(entry) && (
              <p className="scorecard-gap scorecard-abandoned">
                {ABANDONED_VERDICT.qualifier} · {ABANDONED_VERDICT.outcome}
              </p>
            )}
            <p>{entry.remembered_result}</p>
          </article>
        ))}
      </div>
      {/* The second way in, and the one somebody reaches for on purpose: the
          final bell is when a viewer asks who built this. It is also the only
          other screen whose own subject is the tally the roll restates. */}
      <div className="scorecard-actions">
        <button className="game-back scorecard-back" onClick={onBack}>B · Fight card</button>
        <CreditsButton entry={credits} className="credits-entry scorecard-credits">
          Select · Staff roll
        </CreditsButton>
      </div>
    </main>
  )
}

function scorecardRoundNumber(roundId: RoundId | undefined): number | null {
  if (roundId === undefined) return null
  const number = ROUND_NUMBERS.indexOf(roundId)
  return number === -1 ? null : number + 1
}

/**
 * Whether this row is a round somebody stopped before our own lane verified.
 *
 * The absent Lakebase figure IS the condition, not a proxy for it: the entry is
 * only written without one when nothing was proved. Kept as a named predicate so
 * every part of the row asks the same question.
 */
function scorecardIsAbandoned(entry: ScorecardEntry): boolean {
  return entry.contract_status === undefined
    ? entry.lakebase_ms === null
    : entry.contract_status === 'no_verified_evidence'
}

function scorecardComparison(entry: ScorecardEntry): string {
  if (scorecardIsAbandoned(entry)) return 'abandoned'
  if (entry.contract_status === 'comparison_incomplete') return 'incomplete'
  if (entry.contract_status === 'guardrail_failure') return 'guardrail_failure'
  if (entry.contract_status === 'cleanup_failure' && entry.formal_winner === null) {
    return 'cleanup_failure'
  }
  return entry.competitor_capability_gap ? 'capability_gap' : 'raced'
}

function scorecardProofLabel(entry: ScorecardEntry): string {
  // The round's proof contract is what it would have proved. It did not, so the
  // label states the stoppage instead of a verification that never happened.
  if (scorecardIsAbandoned(entry)) return ABANDONED_VERDICT.laneNote
  if (entry.round_id === 'recover_deleted_order' || entry.cooldown?.mode === 'delete_recovery_environment') return 'Deletion → verified recovery'
  if (entry.round_id === 'make_schema_change_safely' || entry.cooldown?.mode === 'delete_isolated_environment') return 'Copy + change → verified'
  if (entry.round_id === 'wake_idle_app') return 'Wake → verified'
  if (entry.round_id === 'put_model_score_in_app') return 'Delta score → exact app read'
  if (entry.round_id === 'survive_connection_spike') {
    if (entry.round5_protocol === ROUND_FIVE_BELL_PROTOCOL) {
      return 'One bell → 10,000 held clients'
    }
    if (
      entry.round5_protocol === ROUND_FIVE_FANIN_PROTOCOL
      || entry.round5_protocol === 'round5-fanin-v2'
    ) {
      return 'Setup evidence → earlier dual-10K fan-in'
    }
    if (entry.round5_protocol === 'connection-spike-v1') {
      return 'Pooled-path setup → earlier protocol'
    }
    return 'Round 5 protocol not recorded'
  }
  // Round 6 once landed here and read "Non-executable round · no proof". It runs,
  // and each lane's proof is the exact checkout read back out of its own Delta
  // history.
  if (entry.round_id === 'analyze_live_orders_without_slowing_checkout') return 'Live checkout → exact Delta read'
  return 'Non-executable round · no proof'
}

/** Null for a round with no reset to watch, which then gets no reset row at all. */
function scorecardResetLabel(entry: ScorecardEntry): string | null {
  if (entry.round_id === 'recover_deleted_order' || entry.cooldown?.mode === 'delete_recovery_environment') return 'Delete recovery environment'
  if (entry.round_id === 'make_schema_change_safely' || entry.cooldown?.mode === 'delete_isolated_environment') return 'Delete isolated copy'
  if (entry.round_id === 'wake_idle_app' || entry.cooldown?.mode === 'return_to_idle') return 'Return → confirmed zero'
  return null
}

function shortSeconds(milliseconds: number): string {
  return `${(milliseconds / 1000).toFixed(2)}s`
}

/** The same wording a lane carries mid-bout when it has produced no figure. */
const NOT_VERIFIED = 'NOT VERIFIED'

function scorecardLakebaseValue(entry: ScorecardEntry): string {
  if (entry.lakebase_lower_bound_ms != null) return `>${shortSeconds(entry.lakebase_lower_bound_ms)}`
  return entry.lakebase_ms === null ? NOT_VERIFIED : shortSeconds(entry.lakebase_ms)
}

function scorecardCompetitorValue(entry: ScorecardEntry): string {
  if (scorecardIsAbandoned(entry) && !entry.competitor_censored) return NOT_VERIFIED
  if (entry.competitor_capability_gap) return 'NOT TIMED'
  if (entry.competitor_ms === null) return NOT_VERIFIED
  return `${entry.competitor_censored ? '>' : ''}${shortSeconds(entry.competitor_ms)}`
}

/** What the figure beside the opponent's value actually is. */
function scorecardCompetitorLabel(entry: ScorecardEntry): string {
  if (scorecardIsAbandoned(entry) && !entry.competitor_censored) return `OPP · ${NOT_VERIFIED}`
  if (entry.competitor_capability_gap) return 'OPP · NO LANE TO TIME'
  if (entry.competitor_censored) return 'OPP · LOWER BOUND'
  if (entry.competitor_ms === null) return `${entry.competitor} · NO EXACT RESULT`
  return 'OPP'
}

function useSharedCooldownTick(cooldown: CooldownSnapshot | null | undefined): number {
  const ticking = Boolean(
    cooldown
    && Object.values(cooldown.lanes).some((lane) => lane.state === 'watching'),
  )
  const originKey = cooldown
    ? Object.values(cooldown.lanes).map((lane) => lane.started_at).join('|')
    : ''
  const [now, setNow] = useState(Date.now)
  useEffect(() => {
    if (!ticking) return
    const interval = window.setInterval(() => setNow(Date.now()), 250)
    return () => window.clearInterval(interval)
  }, [originKey, ticking])
  return now
}

function latestCooldownLaneStart(cooldown: CooldownSnapshot): string {
  const starts = Object.values(cooldown.lanes).map((lane) => Date.parse(lane.started_at))
  return new Date(Math.max(...starts)).toISOString()
}

function displayedOriginOffsetMs(
  startedAt: string,
  liveReferenceStartedAt: string,
): number {
  const differenceMs = Math.max(
    0,
    Date.parse(liveReferenceStartedAt) - Date.parse(startedAt),
  )
  return Math.round(differenceMs / 1000) * 1000
}

function liveCooldownElapsedMs(
  startedAt: string,
  liveReferenceStartedAt: string,
  sharedNow: number,
): number {
  const sharedElapsedMs = cooldownDisplayMilliseconds(
    Math.max(0, sharedNow - Date.parse(liveReferenceStartedAt)),
  )
  return sharedElapsedMs + displayedOriginOffsetMs(startedAt, liveReferenceStartedAt)
}

function cooldownOriginOffsetCopy(
  cooldown: CooldownSnapshot,
  competitor: string,
): string {
  const lakebaseStartedAt = Date.parse(cooldown.lanes.lakebase.started_at)
  const competitorStartedAt = Date.parse(cooldown.lanes.competitor.started_at)
  const differenceMs = Math.abs(lakebaseStartedAt - competitorStartedAt)
  const displayedDifference = cooldownTime(Math.round(differenceMs / 1000) * 1000)
  if (displayedDifference === '0:00') {
    return 'One UI tick drives both live timers · Final connections closed within the same displayed second.'
  }
  const earlier = lakebaseStartedAt < competitorStartedAt ? 'Lakebase' : competitor
  const later = lakebaseStartedAt < competitorStartedAt ? competitor : 'Lakebase'
  return `One UI tick drives both live timers · ${earlier} closed its final connection ${displayedDifference} before ${later}, so its live clock starts ${displayedDifference} ahead.`
}


function CooldownLane({
  lane,
  label,
  corner,
  mode,
  sharedNow,
  liveReferenceStartedAt,
}: {
  lane: NonNullable<DemoSession['cooldown']>['lanes'][LaneId]
  label: string
  corner: 'red' | 'blue'
  mode: CooldownSnapshot['mode']
  sharedNow: number
  liveReferenceStartedAt: string
}) {
  const active = lane.state === 'watching'
  const provisional = liveCooldownElapsedMs(
    lane.started_at,
    liveReferenceStartedAt,
    sharedNow,
  )
  const elapsedMs = lane.elapsed_ms ?? provisional
  const display = cooldownTime(elapsedMs)
  const unsupported = lane.state === 'not_supported'
  const deleted = lane.state === 'confirmed_deleted'
  const idleObserved = lane.observed_state === 'IDLE'
  const providerTransition = lane.confirmation_basis === 'provider_transition'
  const observedUpperBound = lane.state === 'confirmed_zero' && !providerTransition
  const statusTitle = unsupported
    ? 'NO AUTOMATIC IDLE'
    : deleted
      ? 'DELETED'
      : lane.state === 'confirmed_zero'
      ? 'IDLE CONFIRMED'
      : lane.state === 'failed'
        ? mode === 'return_to_idle' ? 'IDLE NOT VERIFIED' : 'DELETE NOT VERIFIED'
        : mode === 'return_to_idle'
          ? idleObserved
            ? 'CONFIRMING IDLE'
            : 'WAITING FOR IDLE'
          : 'RESETTING'
  const statusDetail = unsupported
    ? 'This database cannot pause automatically'
    : deleted
      ? `Removed in ${display}`
      : lane.state === 'confirmed_zero'
        ? observedUpperBound
          ? `Within ${display} of its last connection`
          : `Idle ${display} after its last connection`
        : lane.state === 'failed'
          ? mode === 'return_to_idle' ? 'The idle state could not be confirmed' : 'Deletion could not be confirmed'
          : mode === 'return_to_idle'
            ? `${display} since its last connection`
            : `${display} since reset began`
  const visibleClock = unsupported
    ? 'NO SCALE-TO-ZERO'
    : `${observedUpperBound ? '≤' : active && mode !== 'return_to_idle' ? '~' : ''}${display}`
  const clockAriaLabel = unsupported
    ? 'No automatic scale to zero'
    : observedUpperBound
      ? `Observed upper bound: IDLE confirmed within ${display} of its last connection`
      : providerTransition
        ? `Exact provider transition: IDLE ${display} after its last connection`
        : active && mode === 'return_to_idle'
          ? `${display} since its last connection; waiting for IDLE`
          : visibleClock
  return (
    <section
      className="cooldown-lane"
      data-corner={corner}
      data-state={lane.state}
      aria-label={`${label} ${mode === 'return_to_idle' ? 'return to idle' : mode === 'delete_recovery_environment' ? 'recovery environment reset' : 'isolated environment reset'}`}
    >
      <div className="cooldown-name"><DatabaseFighter label={corner === 'red' ? 'LB' : fighterLabelForName(label)} corner={corner} /><strong>{label}</strong></div>
      <div className="cooldown-time">
        <span aria-label={clockAriaLabel}>{visibleClock}</span>
      </div>
      <p className="cooldown-summary"><strong>{statusTitle}</strong><span>{statusDetail}</span></p>
    </section>
  )
}

function cooldownEvidenceClass(
  lane: CooldownSnapshot['lanes'][LaneId],
): string {
  if (lane.confirmation_basis === 'provider_transition') return 'exact provider transition'
  if (lane.confirmation_basis === 'provider_update_corroboration') {
    return 'observed upper bound; provider update_time corroborates current state'
  }
  if (lane.confirmation_basis === 'observed_idle_dwell') {
    return 'observed upper bound; repeated IDLE checks'
  }
  if (lane.confirmation_basis === 'cutoff_towel_settled_idle') {
    return 'observed upper bound; IDLE held without a break after a towel cut off the connection'
  }
  if (lane.confirmation_basis === 'observed_samples') {
    return 'observed upper bound; repeated zero-capacity samples'
  }
  return lane.state === 'watching' ? 'live elapsed since lane close' : 'not recorded'
}

function cooldownDisplayMilliseconds(milliseconds: number): number {
  return Math.max(0, Math.floor(milliseconds / 1000) * 1000)
}

function cooldownTime(milliseconds: number): string {
  const totalSeconds = Math.max(0, Math.floor(milliseconds / 1000))
  const minutes = Math.floor(totalSeconds / 60)
  const seconds = totalSeconds % 60
  return `${minutes}:${seconds.toString().padStart(2, '0')}`
}

function RingsideCommentator({
  session,
  open,
  onToggle,
  cooldown = false,
  liveEvidenceConnected = true,
  missedCalls = 0,
}: {
  session: DemoSession
  open: boolean
  onToggle: () => void
  cooldown?: boolean
  liveEvidenceConnected?: boolean
  /**
   * Calls the play-by-play never got to make, because the stream resumed past
   * the server's retention floor. Shown rather than left as a silent hole: the
   * list below is missing lines, and an operator reading it deserves to know
   * that rather than assume nothing happened.
   */
  missedCalls?: number
}) {
  const contentId = 'ringside-commentator-status'
  const conciseFlowRound = isRoundFour(session) || isRoundFive(session) || isRoundSix(session)
  // What the bar is, for someone seeing it for the first time: Ryan calling the
  // bout as it happens, then the final call once the server has declared it.
  const terminal = session.state === 'verified' || session.state === 'failed' || session.state === 'towelled'
  const subtitle = cooldown
    ? 'Between rounds'
    : terminal ? 'Final call' : 'Calling it live'
  const commentary = cooldown
    ? cooldownCommentary(session)
    : liveCommentary(session, liveEvidenceConnected)
  const wireCalls = (cooldown
    ? Object.values(session.cooldown?.lanes ?? {})
    : Object.values(session.lanes))
    .flatMap((lane) => lane.activity?.wire_call
      ? [`${lane.name}: ${lane.activity.wire_call}`]
      : [])
  return (
    <aside className="ringside-commentator" data-open={open} data-round-four={isRoundFour(session)} data-concise-flow={conciseFlowRound} aria-label="Ringside commentator">
      {open && <header>
        <span className="ringside-announcer">
          {/* Alt stays the bare name: the <strong> beside it already says
              "Ringside commentator", and repeating that here would read it out
              twice. */}
          <img src={brandAssets.ryanPixelSmall} alt="Ryan" />
        </span>
        <strong>Ringside commentator <em className="ringside-announcer-tag">Ryan</em></strong>
        {subtitle && <small>{subtitle}</small>}
      </header>}
      {!open && <strong className="ringside-hidden-status">Commentary hidden</strong>}
      <div id={contentId} className="ringside-commentary" role="status" aria-live="polite" aria-atomic="true" hidden={!open}>
        {open && (
          <>
          {/* The call first: where the bout stands, in one sentence. Then one
              line per fighter. The wire call stays last and small: it is the
              proof this is a real SQL transaction and not a cloud API, for the
              one person in the room who wants to see it. */}
          <p className="ringside-call">{commentary.headline}</p>
          <ul>
            {commentary.lanes.map((line, index) => <li key={index}>{line}</li>)}
          </ul>
          {missedCalls > 0 && (
            <code className="ringside-missed-calls" data-missed-calls={missedCalls}>
              Missed calls · {missedCalls} {missedCalls === 1 ? 'call' : 'calls'} never reached this screen · The commentary picked up after them
            </code>
          )}
          {wireCalls.length > 0 && !conciseFlowRound && !cooldown && <code>On the wire · {wireCalls.join(' · ')}</code>}
          </>
        )}
      </div>
      <button
        type="button"
        aria-pressed={open}
        aria-controls={contentId}
        onClick={onToggle}
      >
        {open ? 'Select · Hide commentary' : 'Select · Show commentary'}
      </button>
    </aside>
  )
}

function scorecardResetValue(
  state: CooldownLaneState | undefined,
  milliseconds: number | null | undefined,
): string {
  if (state === 'not_supported') return 'NO SCALE-TO-ZERO'
  if (state === 'failed') return 'FAILED'
  return milliseconds === null || milliseconds === undefined
    ? 'WATCHING'
    : cooldownTime(milliseconds)
}

function Lane({
  lane,
  fallbackLabel,
  fighterLabel,
  corner,
  sessionState,
  liveEvidenceConnected,
  uiReview,
  censoredMs,
  notTimed = false,
  animationFrameClock = false,
  clockFinal = false,
  sharedServerT0Clock = false,
  timerCaption,
  holdChecks,
  preserveTimerOnFailure = false,
  stack,
  unsupportedLabel = 'No scale-to-zero',
}: {
  lane: DemoSession['lanes'][LaneId]
  fallbackLabel: string
  fighterLabel: string
  corner: 'red' | 'blue'
  sessionState: DemoSession['state']
  liveEvidenceConnected: boolean
  uiReview: boolean
  censoredMs?: number
  notTimed?: boolean
  animationFrameClock?: boolean
  clockFinal?: boolean
  // Round 5 runs a single shared server-T0 clock that keeps advancing locally
  // through an SSE interruption (evidence goes stale; the clock does not stop
  // until the exact 10,000-client observed gate). Other rounds' clocks are
  // evidence-driven and correctly freeze when the stream drops.
  sharedServerT0Clock?: boolean
  /** Persistent label under the big number: the "Time to 10,000" client-connection clock caption. */
  timerCaption?: string
  /** The "Hold checks" region (Round 5). Rendered below the timer + caption. */
  holdChecks?: ReactNode
  /**
   * Keep showing the frozen number instead of "Could not verify" when a lane
   * fails after it already reached its exact 10,000 client connections. The time-to-10,000 is real
   * evidence and must survive a later verification failure.
   */
  preserveTimerOnFailure?: boolean
  /** What moves this lane's data, under its name (Round 4's integrations). */
  stack?: string
  /** The clock's words for a lane that cannot enter; Round 1's RDS reason by default. */
  unsupportedLabel?: string
}) {
  const failed = lane.state === 'failed'
  const unsupported = lane.state === 'not_supported'
  const censored = censoredMs !== undefined
  // A lane that reached 10k and then failed verification keeps its frozen clock.
  const showFrozenFailure = failed && preserveTimerOnFailure
    && typeof lane.elapsed_ms === 'number' && Number.isFinite(lane.elapsed_ms)
  // A lane stopped at its bound from the bell (Rounds 2 and 3) did not finish, and its
  // clock is the floor it ran to, as a towel's is.
  const showFailure = failed && !showFrozenFailure && !censored
  const couldBeActive = !clockFinal && !uiReview && sessionState === 'running' && (
    lane.state === 'connecting' || lane.state === 'verifying'
  )
  const snapshotFloor = lane.elapsed_at_snapshot_ms
  const elapsedMs = couldBeActive
    && typeof snapshotFloor === 'number'
    && Number.isFinite(snapshotFloor)
    && snapshotFloor >= 0
    ? Math.max(lane.elapsed_ms ?? 0, snapshotFloor)
    : lane.elapsed_ms
  // A shared server-T0 clock (Round 5) is monotonic wall time from one server T0:
  // an SSE interruption stops new evidence but not the passage of time, so it
  // keeps running locally through a disconnect and stops only at its exact
  // 10,000-client observed stop (`clockFinal`). The staleness of the *evidence*
  // is surfaced separately via `evidenceStale`. Every other round's clock is
  // evidence-driven with no monotonic server anchor to extrapolate from, so it
  // correctly freezes when the stream drops.
  const active = couldBeActive && (sharedServerT0Clock || liveEvidenceConnected)
  const evidenceStale = couldBeActive && !liveEvidenceConnected
  const status = censored
    ? 'UNVERIFIED WHEN STOPPED · LOWER BOUND'
    : notTimed
      ? 'UNFINISHED · NOT TIMED'
    : unsupported && uiReview
      ? 'Capability preview · no live check'
      : uiReview
        ? 'No live transaction'
        : evidenceStale
          ? sharedServerT0Clock
            // Sentence case on purpose: mid-demo this used to shout in all caps
            // ("LIVE EVIDENCE OFFLINE"), which read as a crash. The clock is
            // still trustworthy from the shared server T0, so keep it calm and
            // subordinate.
            ? `Live evidence catching up · clock still running · ${lane.status}`
            : `Live backend offline · display frozen · ${lane.status}`
          : lane.status
  return (
    <section className="proof-lane" data-state={lane.state} data-corner={corner} aria-label={`${lane.name || fallbackLabel} result`}>
      <div className="lane-intro">
        <div className="proof-fighter"><DatabaseFighter label={fighterLabel} corner={corner} /></div>
        <div>
          <p className="lane-corner">{corner} corner</p>
          <p className="lane-name">{lane.name || fallbackLabel}</p>
          {stack && <p className="lane-stack">{stack}</p>}
        </div>
      </div>
      <div className="lane-time" data-failed={showFailure} data-unsupported={unsupported} data-censored={censored} data-untimed={notTimed} data-live={active} data-evidence-stale={evidenceStale}>
        {unsupported
          ? unsupportedLabel
          : uiReview
            ? '—'
            : showFailure
              ? 'Could not verify'
              : notTimed
                ? 'Not timed'
              : censored
                ? <span className="timer-readout" data-width="long">&gt;{(censoredMs / 1000).toFixed(2)}<span className="timer-unit">s</span></span>
                : <TimerValue
                    elapsedMs={elapsedMs}
                    active={active}
                    animationFrameClock={animationFrameClock}
                  />}
      </div>
      {timerCaption && !unsupported && !uiReview && (
        <p className="lane-timer-caption" data-frozen={clockFinal || showFrozenFailure}>{timerCaption}</p>
      )}
      {holdChecks}
      <p className="lane-status" data-subordinate={holdChecks ? 'true' : undefined}><span aria-hidden="true">{lane.state === 'verified' ? '✓' : lane.state === 'failed' ? '!' : unsupported ? '—' : '•'}</span>{status}</p>
      {failed && lane.error && (
        <p className="lane-error" role="alert" title={lane.error}>{lane.error}</p>
      )}
    </section>
  )
}

function TimerValue({
  elapsedMs,
  active,
  animationFrameClock,
}: {
  elapsedMs: number | null
  active: boolean
  animationFrameClock: boolean
}) {
  const [timer, setTimer] = useState<{
    observedElapsedMs: number | null
    observedActive: boolean
    authoritativeMs: number | null
    displayMs: number
    lastTickAt: number | null
  }>(() => ({
    observedElapsedMs: elapsedMs,
    observedActive: active,
    authoritativeMs: elapsedMs ?? (active ? 0 : null),
    displayMs: elapsedMs ?? 0,
    lastTickAt: active && animationFrameClock ? window.performance.now() : null,
  }))

  if (elapsedMs !== timer.observedElapsedMs || active !== timer.observedActive) {
    const acceptsElapsed = elapsedMs !== null && (
      timer.authoritativeMs === null || elapsedMs >= timer.authoritativeMs
    )
    const authoritativeMs = acceptsElapsed
      ? elapsedMs
      : active && timer.authoritativeMs === null
        ? 0
        : timer.authoritativeMs
    setTimer({
      observedElapsedMs: elapsedMs,
      observedActive: active,
      authoritativeMs,
      // No disconnect freeze: while the bout is running the clock advances on the
      // local animation-frame/interval tick from the last authoritative floor, so
      // an SSE gap never stops elapsed time. A fresh server floor is reconciled by
      // Math.max when evidence resumes.
      displayMs: !active && elapsedMs !== null
        ? elapsedMs
        : acceptsElapsed
          ? Math.max(timer.displayMs, elapsedMs)
          : timer.displayMs,
      lastTickAt: active && animationFrameClock ? window.performance.now() : null,
    })
  }

  useEffect(() => {
    if (!active) return
    if (animationFrameClock) {
      let frame = 0
      const tick = (now: number) => {
        setTimer((current) => {
          if (!current.observedActive || current.authoritativeMs === null) return current
          if (current.lastTickAt === null) return { ...current, lastTickAt: now }
          return {
            ...current,
            displayMs: current.displayMs + now - current.lastTickAt,
            lastTickAt: now,
          }
        })
        frame = window.requestAnimationFrame(tick)
      }
      frame = window.requestAnimationFrame(tick)
      return () => window.cancelAnimationFrame(frame)
    }
    const interval = window.setInterval(() => {
      setTimer((current) => {
        if (!current.observedActive || current.authoritativeMs === null) return current
        const now = window.performance.now()
        if (current.lastTickAt === null) return { ...current, lastTickAt: now }
        return {
          ...current,
          displayMs: current.displayMs + now - current.lastTickAt,
          lastTickAt: now,
        }
      })
    }, 32)
    return () => window.clearInterval(interval)
  }, [active, animationFrameClock])
  const display = (timer.displayMs / 1000).toFixed(2)
  const width = display.length >= 6 ? 'long' : display.length >= 5 ? 'medium' : 'short'
  return <span className="timer-readout" data-width={width}>{display}<span className="timer-unit">s</span></span>
}

function CapabilityNote({
  compact = false,
  title = 'Lakebase measured live · RDS capability checked before the bell',
  detail = 'RDS has no automatic scale-to-zero wake, so there is no RDS timer',
}: {
  compact?: boolean
  title?: string
  detail?: string
}) {
  return (
    <div className="capability-note" data-compact={compact}>
      <strong>{title}</strong>
      <span>{detail}</span>
    </div>
  )
}

function buildReviewSession(
  catalog: CatalogResponse,
  competitorId: CompetitorId,
  corners: CustomerCorner[],
  primaryId: PersonaId,
  secondaryIds: PersonaId[],
  roundId: RoundId,
  recommendation: LocalRecommendation,
): DemoSession {
  const competitor = catalog.competitors.find((item) => item.id === competitorId)!
  const primary = catalog.personas.find((item) => item.id === primaryId)!
  const secondary = secondaryIds.map((id) => catalog.personas.find((item) => item.id === id)!).filter(Boolean)
  const round = catalog.rounds.find((item) => item.id === roundId)!
  const lens = (persona: typeof primary) => ({
    persona_id: persona.id,
    nickname: persona.nickname,
    role: persona.role,
    interpretation: persona.presenter.interpretation,
    objection: persona.presenter.objection,
    response: persona.presenter.response,
  })
  const now = new Date().toISOString()
  return {
    id: 'local-ui-review',
    state: 'armed',
    created_at: now,
    updated_at: now,
    competitor,
    primary_persona: primary,
    secondary_personas: secondary,
    corners,
    round,
    recommendation_reason: recommendation.reason,
    presenter_pack: {
      opening: primary.presenter.opening,
      discovery_question: primary.questions.why ?? Object.values(primary.questions)[0],
      risk: primary.presenter.risk,
      stop_condition: stopCondition(
        round.id,
        competitorId,
        round.round5_protocol === ROUND_FIVE_BELL_PROTOCOL,
      ),
      remembered_metric: recommendation.metric,
      primary: lens(primary),
      secondary: secondary.map(lens),
      closing: primary.presenter.closing,
    },
    lanes: {
      lakebase: { id: 'lakebase', name: 'Lakebase', state: 'sealed', elapsed_ms: null, attempts: 0, status: 'No live transaction', error: null },
      competitor: !scalesToZero(competitorId) && round.id === 'wake_idle_app'
        ? { id: 'competitor', name: competitor.short_name, state: 'not_supported', elapsed_ms: null, attempts: 0, status: 'No automatic scale-to-zero or connection-triggered wake', error: null }
        : { id: 'competitor', name: opponentLabel(round.id, competitor.id, competitor.short_name), state: 'sealed', elapsed_ms: null, attempts: 0, status: 'No live transaction', error: null },
    },
    fairness: { same_client: true, same_transaction: true, same_nonce: true, launch_skew_ms: null },
    remembered_result: null,
    failure: null,
  }
}

function stateLabel(state: DemoSession['state']): string {
  if (state === 'verified') return 'Verified live'
  if (state === 'towelled') return 'Toweled live'
  if (state === 'failed') return 'Verification failed'
  if (state === 'running') return 'Running'
  return state
}

function fairnessCopy(session: DemoSession): string {
  const roundId = session.round.id
  if (roundId === 'put_model_score_in_app') {
    return 'Both integrations cold start at the bell · One Delta change · Each clock stops at its own first exact app read'
  }
  if (roundId === 'analyze_live_orders_without_slowing_checkout') {
    if (session.lanes.competitor.state === 'not_supported') {
      return 'Lakebase built-in change feed · One source · First exact Delta read stops the clock'
    }
    const condition = roundSixCondition(session.competitor.id)
    return `${condition} · One checkout on both sources · Each clock stops at its own first exact Delta read`
  }
  if (roundId === 'wake_idle_app') {
    return 'Same DB region · Same data · Same client · Same transaction · Same verification'
  }
  if (roundId === 'make_schema_change_safely') {
    return 'Same source · Same schema change · Same app transaction · Source unchanged'
  }
  if (roundId === 'recover_deleted_order') {
    return 'Same exact row · One deletion barrier · Eligibility + recovery + verified read timed · Source remains deleted'
  }
  if (roundId === 'survive_connection_spike') {
    return roundFiveUsesFanIn(session)
      ? 'One server bell starts both independent physical lanes · exactly 10,000 authenticated clients each · 30-second hold, held-connection checks, multiplexing, fairness, telemetry, and cleanup are exact gates'
      : 'Legacy Round 5 scorecard decoded · current 10,000-client fan-in contract not recorded'
  }
  return 'Non-executable round · No live fairness or timing contract'
}

/**
 * Which lane is holding the arm up, read off the server's own refusal text.
 *
 * This is a string coupling to `server/targets.py` and it is load-bearing: the
 * `arm_waiting` payload is one joined line of whichever lanes refused, with no
 * lane id, so the phrases below are the only signal available. When Aurora's
 * wait stopped being narrated by the CloudWatch sampler -- the message it used
 * to send is a fallback that is not the gate -- matching only `zero-capacity`
 * silently stopped recognising the Aurora lane and printed raw server text.
 * Both replacement phrases are matched here, and pinned by App.test.tsx.
 */
/** One lane's own line on the arming screen, and when it last changed (`Date.now()`). */
type ArmLaneLine = { id: LaneId; name: string; status: string; since: number }

/** The server's words for an Aurora lane whose writer is resuming (server/safe_change.py). */
const AURORA_WAKING_STATUS = 'Aurora is waking from its automatic pause'
/** How a lane's last arming line starts once its own start state holds (server/safe_change.py).
 *  That lane's timer stops there. */
const LANE_READY_PREFIX = 'Ready for the bell'
/** AWS's own figures (Aurora User Guide, "Scaling to zero ACUs with automatic pause and
 *  resume"). A Round 3 arm waited 73.7 s on one live, with nothing on the screen saying why. */
const AURORA_RESUME_NOTE = 'AWS: an Aurora Serverless v2 writer resumes in about 15 s, or 30 s or longer after more than a day paused'

/** A lane's newest line into the lanes, in corner order. A line that hasn't changed keeps its
 *  timer. */
function withArmLane(lanes: ArmLaneLine[], line: ArmLaneLine): ArmLaneLine[] {
  if (lanes.some((lane) => lane.id === line.id && lane.status === line.status)) return lanes
  return [...lanes.filter((lane) => lane.id !== line.id), line]
    .sort((a, b) => Number(a.id !== 'lakebase') - Number(b.id !== 'lakebase'))
}

/** `m:ss` from `since` to `now`, for an arming line's timer. */
function elapsedClock(since: number, now: number): string {
  const seconds = Math.max(0, Math.floor((now - since) / 1000))
  return `${Math.floor(seconds / 60)}:${String(seconds % 60).padStart(2, '0')}`
}

function armWaitingCopy(status: string): string {
  const waitingForLakebase = status.includes('not IDLE')
  const waitingForAurora = status.includes('zero-capacity')
    || status.includes('cannot pause it before')
    || status.includes('successful-pause event')
  if (waitingForAurora) {
    const lakebase = waitingForLakebase ? 'Lakebase is still cooling · ' : ''
    return `${lakebase}Aurora auto-pauses after 5 idle minutes, AWS's documented minimum · AWS confirmation may add ~1–2 minutes · Bell not started`
  }
  if (waitingForLakebase) {
    return 'Lakebase is still returning to idle · Re-arming automatically when zero is verified'
  }
  return status
}

export default App
