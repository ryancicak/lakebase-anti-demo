import { readFileSync } from 'node:fs'
import { join } from 'node:path'
import { act, cleanup, fireEvent, render, screen, waitFor, within } from '@testing-library/react'
import userEvent from '@testing-library/user-event'
import { afterEach, beforeEach, describe, expect, it, onTestFinished, vi } from 'vitest'
import { StrictMode } from 'react'
import App, { BetweenRounds, Finale } from './App'
import { ApiError, api } from './api/client'
import { APP_VERSION_LABEL } from './version'
import { FALLBACK_CATALOG, metricForCorners, stopCondition } from './catalog'
import { loadScorecard } from './scorecard-storage'
import { halloweenClock } from './halloween'
import {
  getCanvasRecordings,
  resetCanvasRecordings,
  type CanvasOperation,
  type CanvasRecording,
} from './test/setup'

/**
 * Round selection goes through the six tiles on the fight card. The redundant
 * `SELECT · CHANGE ROUND` dropdown that used to sit under them was removed, so
 * these tests drive the control the room actually sees.
 */
async function pickRound(
  user: ReturnType<typeof userEvent.setup>,
  roundId: string,
): Promise<void> {
  const position = FALLBACK_CATALOG.rounds.findIndex((round) => round.id === roundId) + 1
  await user.click(await screen.findByRole('button', { name: new RegExp(`^Round ${position} · `, 'i') }))
}

/**
 * The fight card's one standing promise: a greyed-out PREPARE always carries a
 * reason, and a live one never carries a refusal.
 *
 * Read entirely off the rendered screen -- the button's own `disabled` and the
 * text that is actually painted -- so no flag a fake sets can satisfy it, and
 * deleting the strip fails the disabled branch rather than passing it.
 */
function refusalOnScreen(): string {
  const prepare = screen.getByRole('button', { name: /prepare fight card/i }) as HTMLButtonElement
  const words = Array.from(document.querySelectorAll('.game-lock-note'))
    .map((node) => node.textContent?.trim() ?? '')
    .filter((text) => text.length > 0)
    .join(' ')
  if (prepare.disabled) {
    expect(words, 'PREPARE is greyed out and the screen says nothing about why').not.toBe('')
  } else {
    expect(words, 'PREPARE is live but the screen is still refusing').not.toMatch(
      /bout in progress|checking the ring|unavailable tonight|offline|restoring/i,
    )
  }
  return words
}

/**
 * The six round tiles' lane lines, in card order, exactly as painted.
 *
 * Read out of the DOM rather than off a prop or a fake's own flag: the fault
 * this covers is a tile claiming a state nothing checked, and a guard that
 * trusted the value being passed in could not tell that apart from a tile that
 * renders it. One entry per tile whether or not it says anything, so a marking
 * on the WRONG round fails on position and not merely on presence.
 */
function laneLinesOnScreen(): string[] {
  return Array.from(document.querySelectorAll('.ring-key')).map((key) => (
    key.querySelector('.ring-key-l')?.textContent?.trim() ?? ''
  ))
}
import { compactDuration, preciseDuration } from './time'
import type { BoutReceipt } from './recap'
import type {
  AllBoutStatus,
  DemoSession,
  FightCardRoundStatus,
  RoundId,
  RunEvent,
} from './api/types'

vi.mock('./hooks/useReducedMotion', () => ({ useReducedMotion: () => true }))
const audioMocks = vi.hoisted(() => ({
  playConfirm: vi.fn(),
  playCursor: vi.fn(),
  playOriginalBell: vi.fn(),
  playStart: vi.fn(),
  setOriginalCreditsThemeMuted: vi.fn(),
  setOriginalRoundThemeMuted: vi.fn(),
  setOriginalTitleThemeMuted: vi.fn(),
  startOriginalCreditsTheme: vi.fn(),
  startOriginalRoundTheme: vi.fn(),
  startOriginalTitleTheme: vi.fn(),
  stopOriginalCreditsTheme: vi.fn(),
  stopOriginalRoundTheme: vi.fn(),
  stopOriginalTitleTheme: vi.fn(),
}))
vi.mock('./audio', () => audioMocks)

class FakeEventSource {
  static instances: FakeEventSource[] = []

  onmessage: ((event: MessageEvent) => void) | null = null
  onopen: (() => void) | null = null
  onerror: (() => void) | null = null
  private listeners = new Map<string, Set<EventListener>>()

  constructor() {
    FakeEventSource.instances.push(this)
  }

  addEventListener = vi.fn((name: string, listener: EventListener) => {
    const listeners = this.listeners.get(name) ?? new Set<EventListener>()
    listeners.add(listener)
    this.listeners.set(name, listeners)
  })

  removeEventListener = vi.fn((name: string, listener: EventListener) => {
    this.listeners.get(name)?.delete(listener)
  })

  close = vi.fn()

  open() {
    this.onopen?.()
  }

  emit(event: RunEvent) {
    const message = new MessageEvent(event.event, { data: JSON.stringify(event) })
    this.listeners.get(event.event)?.forEach((listener) => listener(message))
  }
}

function jsonResponse(value: unknown) {
  return { ok: true, json: async () => value }
}

function deferred<T>() {
  let resolve!: (value: T) => void
  let reject!: (reason?: unknown) => void
  const promise = new Promise<T>((onResolve, onReject) => {
    resolve = onResolve
    reject = onReject
  })
  return { promise, resolve, reject }
}

function stubReceiptCanvas() {
  resetCanvasRecordings()
}

function canvasTexts(recording: CanvasRecording): string[] {
  return recording.operations
    .filter((operation) => operation.kind === 'fillText')
    .map((operation) => operation.text)
}

function canvasRecordingWithText(pattern: RegExp): CanvasRecording | undefined {
  return [...getCanvasRecordings()]
    .reverse()
    .find((recording) => canvasTexts(recording).some((text) => pattern.test(text)))
}

function isFillRect(
  operation: CanvasOperation,
): operation is Extract<CanvasOperation, { kind: 'fillRect' }> {
  return operation.kind === 'fillRect'
}

/**
 * A record on disk covering every outcome the finale ledger has to print.
 *
 * One receipt per shape rather than a realistic history, because the ledger's
 * job is to render each of these differently and the only way to catch a
 * regression is to have all of them on screen at once:
 *
 *   Round 1  declared, both lanes verified          a clean win with a margin
 *   Round 2  stopped short, their lane censored     a win, no margin, lower bound
 *   Round 3  attempted, nothing measured            abandoned, not "never run"
 *   Round 4  declared, their lane not supported     uncontested: no AWS lane installed
 *   Round 5  absent                                 never run
 *   Round 6  declared, both lanes verified          a raced win, the live round
 */
function ledgerReceipts(): BoutReceipt[] {
  const now = Date.now()
  const day = 86_400_000
  const lane = (
    ms: number | null,
    state: BoutReceipt['lakebase']['state'],
    lowerBound = false,
  ) => ({ ms, state, lower_bound: lowerBound, reason: null })
  const base = {
    session_id: 'ledger-session',
    opponent: 'Aurora Serverless v2',
    opponent_id: 'aurora_serverless_v2' as const,
    sealing_event: 'verified',
    metric: 'bout_elapsed_ms' as const,
    start_skew_ms: 40,
    remembered_result: null,
    failure: null,
  }
  return [
    {
      // Against RDS while the session on screen is Aurora: the row keeps its own corner.
      ...base,
      opponent: 'RDS PostgreSQL',
      opponent_id: 'rds_postgres' as const,
      receipt: 'LEDGER-01',
      round_id: 'wake_idle_app',
      round_title: 'WAKE THIS IDLE APP',
      outcome: 'declared',
      has_measurements: true,
      lakebase: lane(2_324, 'verified'),
      opponent_lane: lane(13_417, 'verified'),
      margin_ms: 11_093,
      sealed_at: new Date(now).toISOString(),
    },
    {
      // Three days back, so the ledger has to date it rather than let it read
      // as part of today's sitting.
      ...base,
      receipt: 'LEDGER-02',
      round_id: 'make_schema_change_safely',
      round_title: 'MAKE A SCHEMA CHANGE SAFELY',
      outcome: 'stopped_short',
      sealing_event: 'towel_finished',
      has_measurements: true,
      lakebase: lane(10_000, 'verified'),
      opponent_lane: lane(90_000, 'incomplete', true),
      margin_ms: null,
      sealed_at: new Date(now - 3 * day).toISOString(),
    },
    {
      ...base,
      receipt: 'LEDGER-03',
      round_id: 'recover_deleted_order',
      round_title: 'RECOVER A DELETED ORDER',
      outcome: 'stopped_short',
      has_measurements: false,
      lakebase: lane(null, 'incomplete'),
      opponent_lane: lane(null, 'incomplete'),
      margin_ms: null,
      start_skew_ms: null,
      sealed_at: new Date(now).toISOString(),
    },
    {
      ...base,
      receipt: 'LEDGER-04',
      round_id: 'put_model_score_in_app',
      round_title: 'PUT A MODEL SCORE IN THE APP',
      outcome: 'declared',
      has_measurements: true,
      lakebase: lane(8_631, 'verified'),
      opponent_lane: lane(null, 'not_supported'),
      margin_ms: null,
      start_skew_ms: null,
      sealed_at: new Date(now).toISOString(),
    },
    {
      ...base,
      receipt: 'LEDGER-06',
      round_id: 'analyze_live_orders_without_slowing_checkout',
      round_title: 'ANALYZE LIVE ORDERS',
      outcome: 'declared',
      has_measurements: true,
      lakebase: lane(11_520, 'verified'),
      opponent_lane: lane(74_100, 'verified'),
      margin_ms: 62_580,
      start_skew_ms: null,
      remembered_result: 'LAKEBASE WINS · MARGIN 62.6s',
      sealed_at: new Date(now).toISOString(),
    },
  ]
}

function session(state: DemoSession['state']): DemoSession {
  const primary = FALLBACK_CATALOG.personas.find((persona) => persona.id === 'sre')!
  const competitor = FALLBACK_CATALOG.competitors[0]
  const round = FALLBACK_CATALOG.rounds[0]
  return {
    id: 'session-1', state, created_at: '2026-08-17T00:00:00Z', updated_at: '2026-08-17T00:00:00Z',
    competitor, primary_persona: primary, secondary_personas: [], corners: ['performance'], round,
    recommendation_reason: 'Recommended for SRE and executable for this matchup.',
    presenter_pack: {
      opening: primary.presenter.opening, discovery_question: 'What must recover?', risk: 'Available is not verified.',
      stop_condition: 'Both clocks stop only after verification.', remembered_metric: round.scorecard_by_corner.performance,
      primary: { persona_id: primary.id, nickname: primary.nickname, role: primary.role, interpretation: '', objection: '', response: '' },
      secondary: [], closing: 'Verified means the application works.',
    },
    lanes: {
      lakebase: { id: 'lakebase', name: 'Lakebase', state: state === 'running' ? 'connecting' : 'sealed', elapsed_ms: null, attempts: 0, status: state === 'running' ? 'Connecting' : 'Sealed', error: null },
      competitor: { id: 'competitor', name: competitor.short_name, state: state === 'running' ? 'connecting' : 'sealed', elapsed_ms: null, attempts: 0, status: state === 'running' ? 'Connecting' : 'Sealed', error: null },
    },
    fairness: { same_client: true, same_transaction: true, same_nonce: true, launch_skew_ms: null },
    remembered_result: null, failure: null,
  }
}

describe('receipt arithmetic', () => {
  it('keeps hundredths when an authoritative timer stops past ten seconds', () => {
    expect(preciseDuration(10_870)).toBe('10.87s')
  })

  it('never rounds a measured advantage up beyond the raw timestamps', () => {
    const proof: DemoSession = {
      ...session('verified'),
      cooldown: {
        mode: 'return_to_idle',
        state: 'ready',
        started_at: '2026-08-17T00:00:00Z',
        failure: null,
        lanes: {
          lakebase: {
            id: 'lakebase', name: 'Lakebase', state: 'confirmed_zero',
            started_at: '2026-08-17T00:00:00Z', confirmed_at: '2026-08-17T00:00:01.100Z',
            elapsed_ms: 1_100, status: 'Control plane confirmed zero',
          },
          competitor: {
            id: 'competitor', name: 'Aurora Serverless v2', state: 'confirmed_zero',
            started_at: '2026-08-17T00:00:00Z', confirmed_at: '2026-08-17T00:02:24.900Z',
            elapsed_ms: 144_900, status: 'Control plane confirmed zero',
          },
        },
      },
    }

    const difference = Math.abs(
      proof.cooldown!.lanes.lakebase.elapsed_ms! - proof.cooldown!.lanes.competitor.elapsed_ms!,
    )
    expect(compactDuration(difference)).toBe('2m 23s')
  })
})

function rdsSession(state: 'draft' | 'armed' | 'verified'): DemoSession {
  const base = session(state)
  const competitor = FALLBACK_CATALOG.competitors.find((item) => item.id === 'rds_postgres')!
  const verified = state === 'verified'
  return {
    ...base,
    state,
    competitor,
    recommendation_reason: 'RDS capability checked before the bell and only Lakebase is timed.',
    lanes: {
      lakebase: {
        ...base.lanes.lakebase,
        state: verified ? 'verified' : 'sealed',
        elapsed_ms: verified ? 842.6 : null,
        attempts: verified ? 1 : 0,
        status: verified ? 'Transaction verified' : 'Scale zero verified',
      },
      competitor: {
        id: 'competitor',
        name: competitor.short_name,
        state: state === 'draft' ? 'sealed' : 'not_supported',
        elapsed_ms: null,
        attempts: 0,
        status: state === 'draft' ? 'Sealed' : 'No automatic scale-to-zero or connection-triggered wake',
        error: null,
      },
    },
    remembered_result: verified ? 'LAKEBASE WINS — RDS CANNOT ENTER THE ROUND' : null,
  }
}

function safeChangeSession(state: DemoSession['state']): DemoSession {
  const base = session(state)
  const primary = FALLBACK_CATALOG.personas.find((persona) => persona.id === 'software_engineer')!
  const round = FALLBACK_CATALOG.rounds.find((candidate) => candidate.id === 'make_schema_change_safely')!
  const verified = state === 'verified'
  const running = state === 'running'
  return {
    ...base,
    state,
    primary_persona: primary,
    round,
    presenter_pack: {
      ...base.presenter_pack,
      opening: primary.presenter.opening,
      remembered_metric: round.scorecard_by_corner.simplicity,
      primary: { persona_id: primary.id, nickname: primary.nickname, role: primary.role, interpretation: '', objection: '', response: '' },
    },
    lanes: {
      lakebase: { ...base.lanes.lakebase, state: verified ? 'verified' : running ? 'connecting' : 'sealed', elapsed_ms: verified ? 1800 : null, status: verified ? 'Isolated migration verified' : running ? 'Creating isolated environment' : 'Sealed' },
      competitor: { ...base.lanes.competitor, state: verified ? 'verified' : running ? 'connecting' : 'sealed', elapsed_ms: verified ? 9800 : null, status: verified ? 'Isolated migration verified' : running ? 'Creating isolated environment' : 'Sealed' },
    },
    remembered_result: verified ? 'LAKEBASE — 8.00 SECONDS SOONER' : null,
  }
}

function safeChangeTowelCleanupSession(): DemoSession {
  const base = safeChangeSession('running')
  const requestedAt = '2026-08-25T23:51:43Z'
  return {
    ...base,
    state: 'towelled',
    updated_at: requestedAt,
    run_started_at: '2026-08-25T23:51:35Z',
    lanes: {
      lakebase: {
        ...base.lanes.lakebase,
        state: 'verified',
        elapsed_ms: 7_200,
        attempts: 1,
        status: 'Isolated schema migration verified',
      },
      competitor: {
        ...base.lanes.competitor,
        state: 'towelled',
        elapsed_ms: null,
        elapsed_at_snapshot_ms: 55_570,
        attempts: 8,
        status: 'Towel thrown · Clone still creating',
      },
    },
    towel: {
      state: 'cleaning',
      requested_at: requestedAt,
      censored_lower_bounds_ms: { competitor: 55_570 },
      restore_started: true,
      cleanup_failure: null,
    },
    cooldown: {
      mode: 'delete_isolated_environment',
      state: 'watching',
      started_at: requestedAt,
      failure: null,
      lanes: {
        lakebase: {
          id: 'lakebase', name: 'Lakebase', state: 'watching',
          started_at: requestedAt, confirmed_at: null, elapsed_ms: null,
          status: 'Deleting owned branch',
        },
        competitor: {
          id: 'competitor', name: 'Aurora Serverless v2', state: 'watching',
          started_at: requestedAt, confirmed_at: null, elapsed_ms: null,
          status: 'Deleting owned clone',
        },
      },
    },
    comparison: {
      kind: 'adjudicated_stoppage',
      winner_lane_id: 'lakebase',
      margin: null,
      detail: 'Lakebase verified before the towel; the unfinished opponent remains a lower bound.',
    },
    remembered_result: 'TOWELED LIVE · LAKEBASE 7.20s · AURORA LOWER BOUND >55.57s',
    failure: null,
  }
}

/**
 * A Round 4 bout on the two-lane protocol: both integrations parked until the bell,
 * each lane timed to its own first exact read of the row.
 *
 * `race` is Lakebase against AWS Glue → Aurora; `aws_errored` is the same bout with
 * the AWS lane failing (it measured nothing, so nobody wins); `without_aws_lane` is
 * an installation whose AWS lane is not installed, where Lakebase races alone.
 */
function modelScoreSession(
  state: DemoSession['state'],
  variant: 'race' | 'aws_errored' | 'without_aws_lane' = 'race',
): DemoSession {
  const base = session(state)
  const round = {
    ...FALLBACK_CATALOG.rounds.find((candidate) => candidate.id === 'put_model_score_in_app')!,
    availability: 'ready' as const,
  }
  const terminal = state === 'verified' || state === 'failed'
  const row = {
    primary_key: 'customer-42', score: 0.81, model_version: 'risk-v1',
    proof_nonce: 'round4-v1-full-proof-nonce-aaaaaaaaaaaaaaaa', delta_version: 11,
  }
  const lane = (laneId: 'lakebase' | 'competitor', elapsedMs: number, evidence: Record<string, unknown>) => {
    const failed = laneId === 'competitor' && variant === 'aws_errored' && terminal
    return {
      ...base.lanes[laneId],
      state: failed ? 'failed' as const : terminal ? 'verified' as const : 'sealed' as const,
      elapsed_ms: terminal && !failed ? elapsedMs : null,
      status: failed
        ? 'Could not be measured'
        : terminal
          ? 'The exact row is in the application'
          : state === 'running'
            ? "Opening the verifier's connection before the bell"
            : 'Parked, with the baseline verified in its destination',
      error: failed ? 'The Glue run ended FAILED: AccessDenied' : null,
      activity: { phase: failed ? 'failed' : terminal ? 'verified' : 'armed', wire_call: null },
      evidence: terminal ? { ...row, max_read_gap_ms: 251, ...evidence } : {},
    }
  }
  const competitor = variant === 'without_aws_lane'
    ? {
        ...base.lanes.competitor,
        state: 'not_supported' as const,
        elapsed_ms: null,
        status: 'AWS lane not installed on this installation',
        error: null,
        activity: { phase: 'not_supported', wire_call: null },
        evidence: { unsupported_reason: "Round 4's AWS lane is not installed on this installation, so only Lakebase ran." },
      }
    : lane('competitor', 77_800, { reads: 311, glue_run: 'jr_fixture', glue_starting_version: '11', glue_stream_started_at: '2026-08-18T00:01:20Z', glue_first_batch_applied_at: '2026-08-18T00:01:35Z' })
  const comparison = !terminal
    ? null
    : variant === 'without_aws_lane'
      ? {
          kind: 'capability_gap' as const,
          winner_lane_id: 'lakebase' as const,
          margin: null,
          detail: "Round 4's AWS lane is not installed on this installation, so only Lakebase ran.",
        }
      : variant === 'aws_errored'
        ? {
            kind: 'not_comparable' as const,
            winner_lane_id: null,
            margin: null,
            detail: 'No verdict: the other lane failed rather than finished: The Glue run ended FAILED: AccessDenied.',
          }
        : {
            kind: 'measured' as const,
            winner_lane_id: 'lakebase' as const,
            margin: { spec_id: 'bell_to_exact_read_ms', lane_id: 'lakebase', value: 46_300, display_value: '46.30 s' },
            detail: 'Lakebase put the exact row in the application 46.30 s sooner; both integrations cold start at the bell.',
          }
  return {
    ...base,
    state,
    updated_at: terminal ? '2026-08-18T00:00:02Z' : '2026-08-18T00:00:01Z',
    round,
    lanes: {
      lakebase: lane('lakebase', 31_500, { reads: 126, pipeline_update: 'update-1', managed_availability_ms: 27_550 }),
      competitor,
    },
    metrics: terminal ? [
      { spec_id: 'bell_to_exact_read_ms', lane_id: 'lakebase', value: 31_500, display_value: '31.50 s' },
      ...(variant === 'race'
        ? [{ spec_id: 'bell_to_exact_read_ms', lane_id: 'competitor', value: 77_800, display_value: '77.80 s' }]
        : []),
      { spec_id: 'managed_availability_ms', lane_id: 'lakebase', value: 27_550, display_value: '27.55 s' },
      { spec_id: 'delta_commit_version', value: 11, display_value: '11' },
    ] : [],
    comparison,
    remembered_result: state !== 'verified'
      ? null
      : variant === 'without_aws_lane'
        ? 'LAKEBASE 31.5s · AWS LANE NOT INSTALLED'
        : 'LAKEBASE WINS · MARGIN 46.3s',
    failure: state === 'failed' ? comparison?.detail ?? 'Round 4 could not be verified.' : null,
    redo: null,
  }
}

/**
 * A Round 6 bout on the two-lane protocol: AWS DMS and Glue parked until the bell,
 * Lakebase's change feed built in and streaming, and each lane timed to its own first
 * exact read of the order in its own Delta history.
 *
 * `race` is Lakebase against AWS DMS + Glue from Aurora; `aws_errored` is the same bout
 * with the AWS lane failing (it measured nothing, so nobody wins); `without_aws_lane` is
 * an installation whose AWS lane is not installed, where Lakebase races alone.
 */
function liveOrdersSession(
  state: DemoSession['state'],
  variant: 'race' | 'aws_errored' | 'without_aws_lane' = 'race',
): DemoSession {
  const base = session(state)
  const round = {
    ...FALLBACK_CATALOG.rounds.find((candidate) => candidate.id === 'analyze_live_orders_without_slowing_checkout')!,
    availability: 'ready' as const,
  }
  const terminal = state === 'verified' || state === 'failed'
  const order = {
    order_id: '00000000-0000-4000-8000-00000000009a',
    total_cents: 8_450,
    total_display: '$84.50',
    proof_nonce: 'r6-bout-0123456789abcdef',
    checkout_guardrail_order_id: '00000000-0000-4000-8000-00000000009b',
    checkout_guardrail_commit_ms: 38.25,
    checkout_guardrail_read_ms: 12.75,
    max_read_gap_ms: 1_004,
    protocol: 'round6-two-lane-v1',
  }
  const lane = (laneId: 'lakebase' | 'competitor', elapsedMs: number, evidence: Record<string, unknown>) => {
    const failed = laneId === 'competitor' && variant === 'aws_errored' && terminal
    return {
      ...base.lanes[laneId],
      state: failed ? 'failed' as const : terminal ? 'verified' as const : 'sealed' as const,
      elapsed_ms: terminal && !failed ? elapsedMs : null,
      status: failed
        ? 'Could not be measured'
        : terminal
          ? 'The exact order is in the lakehouse · separate checkout committed'
          : state === 'running'
            ? "Reading the source's baseline before the bell"
            : laneId === 'lakebase'
              ? 'Change feed streaming, with the baseline in its source'
              : 'Parked, with the baseline in its source',
      error: failed ? 'The Glue run ended FAILED: no error message' : null,
      activity: { phase: failed ? 'failed' : terminal ? 'verified' : 'armed', wire_call: null },
      evidence: terminal ? { ...order, ...evidence } : {},
    }
  }
  const competitor = variant === 'without_aws_lane'
    ? {
        ...base.lanes.competitor,
        state: 'not_supported' as const,
        elapsed_ms: null,
        status: 'AWS lane not installed on this installation',
        error: null,
        activity: { phase: 'not_supported', wire_call: null },
        evidence: { unsupported_reason: "Round 6's AWS lane is not installed on this installation, so only Lakebase ran." },
      }
    : lane('competitor', 74_100, {
        reads: 75,
        commit_ack_ms: 15.2,
        competitor: 'aurora',
        glue_run: 'jr_fixture',
        dms_commit_ts: '2026-08-18 00:00:01',
        glue_applied_at: '2026-08-18 00:01:14',
        glue_run_started_on: '2026-08-18T00:00:02+00:00',
      })
  const comparison = !terminal
    ? null
    : variant === 'without_aws_lane'
      ? {
          kind: 'capability_gap' as const,
          winner_lane_id: 'lakebase' as const,
          margin: null,
          detail: "Round 6's AWS lane is not installed on this installation, so only Lakebase ran.",
        }
      : variant === 'aws_errored'
        ? {
            kind: 'not_comparable' as const,
            winner_lane_id: null,
            margin: null,
            detail: 'No verdict: the other lane failed rather than finished: The Glue run ended FAILED: no error message.',
          }
        : {
            kind: 'measured' as const,
            winner_lane_id: 'lakebase' as const,
            margin: { spec_id: 'bell_to_exact_history_ms', lane_id: 'lakebase', value: 62_580, display_value: '62.58 s' },
            detail: 'Lakebase put the exact order in the lakehouse 62.58 s sooner; AWS DMS and Glue start cold at the bell; Lakebase’s change feed is built in and always on.',
          }
  return {
    ...base,
    state,
    updated_at: terminal ? '2026-08-18T00:00:02Z' : '2026-08-18T00:00:01Z',
    round,
    lanes: {
      lakebase: lane('lakebase', 11_520, { reads: 12, commit_ack_ms: 12.4, history_lsn: 42 }),
      competitor,
    },
    metrics: terminal ? [
      { spec_id: 'bell_to_exact_history_ms', lane_id: 'lakebase', value: 11_520, display_value: '11.52 s' },
      ...(variant === 'race'
        ? [{ spec_id: 'bell_to_exact_history_ms', lane_id: 'competitor', value: 74_100, display_value: '74.10 s' }]
        : []),
      { spec_id: 'exact_order_verified', lane_id: 'lakebase', value: true, display_value: 'Verified' },
      { spec_id: 'checkout_verified', lane_id: 'lakebase', value: true, display_value: 'SEPARATE CHECKOUT COMMITTED ✓' },
      ...(variant !== 'without_aws_lane'
        ? [{ spec_id: 'commit_skew_ms', value: 2.8, display_value: '3 ms' }]
        : []),
    ] : [],
    comparison,
    remembered_result: state !== 'verified'
      ? null
      : variant === 'without_aws_lane'
        ? 'LAKEBASE 11.5s · AWS LANE NOT INSTALLED'
        : 'LAKEBASE WINS · MARGIN 62.6s',
    failure: state === 'failed' ? comparison?.detail ?? 'Round 6 could not be verified.' : null,
    redo: null,
  }
}

type TowelFixtureState = 'eligible' | 'stopping' | 'cleaning' | 'failed' | 'ready'

function recoveryTowelSession(towelState: TowelFixtureState): DemoSession {
  const hasTowel = towelState !== 'eligible'
  const base = session(hasTowel ? 'towelled' : 'running')
  const round = FALLBACK_CATALOG.rounds.find((candidate) => candidate.id === 'recover_deleted_order')!
  const requestedAt = '2026-08-18T15:11:30Z'
  const snapshotTowelState = towelState === 'eligible' ? 'stopping' : towelState
  const cleanupState = towelState === 'failed' ? 'failed' : towelState === 'ready' ? 'ready' : 'watching'
  const cleanupLaneState = towelState === 'failed'
    ? 'failed'
    : towelState === 'ready'
      ? 'confirmed_deleted'
      : 'watching'
  return {
    ...base,
    state: hasTowel ? 'towelled' : 'running',
    updated_at: requestedAt,
    round,
    run_started_at: '2026-08-18T15:10:00Z',
    lanes: {
      lakebase: {
        ...base.lanes.lakebase,
        state: 'verified',
        elapsed_ms: 14_380,
        attempts: 1,
        status: 'Exact recovered order verified · Source deletion preserved',
        activity: { phase: 'verified', wire_call: null },
      },
      competitor: {
        ...base.lanes.competitor,
        state: hasTowel ? 'towelled' : 'connecting',
        elapsed_ms: null,
        attempts: 4,
        status: hasTowel
          ? 'Towel thrown · Opponent still recovering'
          : 'Aurora full-copy PITR recovery cluster is still restoring',
        activity: { phase: 'restoring', wire_call: 'RDS.RestoreDBClusterToPointInTime' },
      },
    },
    towel: hasTowel ? {
      state: snapshotTowelState,
      requested_at: requestedAt,
      active_lane: 'competitor',
      lower_bound_ms: 90_000,
      lakebase_verified_ms: 14_380,
      restore_started: true,
      cleanup_failure: towelState === 'failed' ? 'Recovery environments could not be safely removed.' : null,
    } : null,
    cooldown: towelState === 'eligible' || towelState === 'stopping' ? null : {
      mode: 'delete_recovery_environment',
      state: cleanupState,
      started_at: requestedAt,
      failure: towelState === 'failed' ? 'Recovery environments could not be safely removed.' : null,
      lanes: {
        lakebase: {
          id: 'lakebase', name: 'Lakebase', state: cleanupLaneState,
          started_at: requestedAt, confirmed_at: towelState === 'ready' ? requestedAt : null,
          elapsed_ms: towelState === 'ready' ? 2_000 : null,
          status: towelState === 'failed' ? 'Temporary cleanup failure' : 'Deleting owned recovery environment',
          activity: { phase: towelState === 'failed' ? 'failed' : 'resetting', wire_call: null },
        },
        competitor: {
          id: 'competitor', name: 'Aurora Serverless v2', state: cleanupLaneState,
          started_at: requestedAt, confirmed_at: towelState === 'ready' ? requestedAt : null,
          elapsed_ms: towelState === 'ready' ? 3_000 : null,
          status: towelState === 'failed'
            ? 'Temporary cleanup failure'
            : 'AWS RESTORE ALREADY IN MOTION · SAFE CLEANUP MAY TAKE MINUTES',
          activity: { phase: towelState === 'failed' ? 'failed' : 'resetting', wire_call: null },
        },
      },
    },
    remembered_result: hasTowel
      ? 'LAKEBASE WINS · TOWEL THROWN AT 90.00s · MARGIN IS A LOWER BOUND'
      : null,
    failure: null,
  }
}

function roundFiveTowelCleanupSession(): DemoSession {
  const base = session('towelled')
  const round = FALLBACK_CATALOG.rounds.find(
    (candidate) => candidate.id === 'survive_connection_spike',
  )!
  return {
    ...base,
    state: 'towelled',
    round,
    run_started_at: '2026-08-25T23:20:00Z',
    updated_at: '2026-08-25T23:21:10Z',
    lanes: {
      lakebase: {
        ...base.lanes.lakebase,
        state: 'verified',
        status: 'Built-in Lakebase pool verified',
      },
      competitor: {
        ...base.lanes.competitor,
        state: 'towelled',
        status: 'Toweled before the exact setup stop',
      },
    },
    towel: {
      state: 'cleaning',
      requested_at: '2026-08-25T23:21:10Z',
      censored_lower_bounds_ms: { competitor: 70_790 },
      restore_started: false,
      cleanup_failure: null,
    },
    round5_setup: {
      state: 'towelled',
      workflow_launch_skew_ms: 0.75,
      setup_validated: false,
      downstream_validated: false,
      cleanup_retryable: true,
      lanes: {
        lakebase: {
          id: 'lakebase',
          name: 'Lakebase',
          state: 'verified',
          setup_elapsed_ms: 3_150,
          status: 'Built-in Lakebase pool verified',
          stop_gate_evidence: {
            gate_id: 'native_transaction',
            expected: [{ key: 'transaction_verified', value: true }],
            observed: [{ key: 'transaction_verified', value: true }],
            exact: true,
          },
          verified: true,
        },
        competitor: {
          id: 'competitor',
          name: 'Aurora Serverless v2 + RDS Proxy',
          state: 'towelled',
          setup_elapsed_ms: 70_790,
          status: 'Toweled before the exact setup stop',
          stop_gate_evidence: null,
          verified: false,
        },
      },
    },
    comparison: null,
    remembered_result: 'TOWELED AT 70.79s · NO WINNER · MARGIN N/A',
    failure: null,
  }
}

/**
 * The same Round 3 towel, thrown before Lakebase itself verified.
 *
 * Both lanes are censored to lower bounds and neither produced a figure, so the
 * bout proved nothing. `recap.ts` calls this state `abandoned`.
 */
function earlyTowelSession(): DemoSession {
  const base = recoveryTowelSession('ready')
  const towel = base.towel!
  return {
    ...base,
    lanes: {
      lakebase: {
        ...base.lanes.lakebase,
        state: 'towelled',
        elapsed_ms: null,
        status: 'Towel thrown · Lakebase still recovering',
        activity: { phase: 'restoring', wire_call: null },
      },
      competitor: base.lanes.competitor,
    },
    towel: {
      ...towel,
      cutoff_ms: 45_000,
      censored_lower_bounds_ms: { lakebase: 45_000, competitor: 45_000 },
      active_lane: undefined,
      lower_bound_ms: undefined,
      lakebase_verified_ms: undefined,
    },
    cooldown: null,
    remembered_result: 'TOWELED AT 45.00s · NO WINNER · MARGIN N/A',
  }
}

function allReadyBoutBoard(
  updates: Partial<Record<RoundId, Partial<FightCardRoundStatus>>> = {},
): AllBoutStatus {
  return {
    rounds: Object.fromEntries(FALLBACK_CATALOG.rounds.map((round) => [
      round.id,
      {
        round_id: round.id,
        state: 'ready',
        can_start: true,
        active_phase: null,
        detail: null,
        updated_at: null,
        expires_at: null,
        ...updates[round.id],
      },
    ])) as Record<RoundId, FightCardRoundStatus>,
    updated_at: new Date(0).toISOString(),
  }
}

describe('backstage setup', () => {
  beforeEach(() => {
    vi.clearAllMocks()
    window.localStorage.clear()
    window.sessionStorage.clear()
    FakeEventSource.instances = []
    window.history.replaceState({}, '', '/')
    vi.spyOn(api, 'allBoutStatuses').mockResolvedValue(allReadyBoutBoard())
    vi.spyOn(api, 'boutStatus').mockResolvedValue({
      ring_ready: true,
      maintenance_state: 'ready',
      maintenance_detail: null,
      active: false,
      operator: null,
      started_at: null,
      updated_at: null,
      expires_at: null,
      phase: null,
      state: null,
      round_title: null,
      competitor: null,
    })
  })

  afterEach(() => {
    cleanup()
    vi.useRealTimers()
    vi.restoreAllMocks()
    vi.unstubAllGlobals()
    window.localStorage.clear()
    window.sessionStorage.clear()
    FakeEventSource.instances = []
    window.history.replaceState({}, '', '/')
  })

  it('keeps Round 4’s databases awake while the app is on screen, and never from a hidden tab', async () => {
    vi.useFakeTimers()
    const wake = vi.spyOn(api, 'wakeRoundFour').mockResolvedValue({ waking: true })
    vi.stubGlobal('fetch', vi.fn().mockResolvedValue(jsonResponse(FALLBACK_CATALOG)))
    let visibility: DocumentVisibilityState = 'visible'
    // jsdom defines this on Document.prototype, so the instance gets its own for the test.
    Object.defineProperty(document, 'visibilityState', {
      configurable: true,
      get: () => visibility,
    })
    onTestFinished(() => {
      Reflect.deleteProperty(document, 'visibilityState')
    })
    window.localStorage.setItem('lakebase-anti-demo:setup:v1', JSON.stringify({
      stage: 'setup',
      setupScene: 'card',
      competitor: 'aurora_serverless_v2',
      corners: ['performance'],
      primary: 'sre',
      secondary: [],
      // Any round: a Prepare straight after "Next round" into Round 4 has no time to wake it.
      roundOverride: 'wake_idle_app',
      sound: false,
    }))
    window.history.replaceState({}, '', '/#setup/card')
    const { unmount } = render(<App />)
    await act(async () => {
      await Promise.resolve()
    })
    // Only ever Round 4's own databases: the call names no round but Round 4's endpoint.
    expect(wake).toHaveBeenCalledTimes(1)
    expect(wake).toHaveBeenLastCalledWith('aurora_serverless_v2')
    // Again every minute, inside Aurora's five idle minutes.
    await act(async () => {
      await vi.advanceTimersByTimeAsync(60_000)
    })
    expect(wake).toHaveBeenCalledTimes(2)

    // A hidden tab keeps nothing awake. The change is committed before time moves on.
    visibility = 'hidden'
    await act(async () => {
      document.dispatchEvent(new Event('visibilitychange'))
      await Promise.resolve()
    })
    await act(async () => {
      await vi.advanceTimersByTimeAsync(180_000)
    })
    expect(wake).toHaveBeenCalledTimes(2)
    visibility = 'visible'
    await act(async () => {
      document.dispatchEvent(new Event('visibilitychange'))
      await Promise.resolve()
    })
    expect(wake).toHaveBeenCalledTimes(3)

    unmount()
    await act(async () => {
      await vi.advanceTimersByTimeAsync(120_000)
    })
    expect(wake).toHaveBeenCalledTimes(3)
  })

  it('uses one-tab-stop radio groups with complete arrow navigation', async () => {
    vi.stubGlobal('fetch', vi.fn().mockResolvedValue(jsonResponse(FALLBACK_CATALOG)))
    const user = userEvent.setup()
    render(<App />)

    await user.click(screen.getByRole('button', { name: /press start/i }))
    const competitorGroup = screen.getByRole('radiogroup', { name: 'Competitor' })
    const competitors = within(competitorGroup).getAllByRole('radio')
    expect(competitors.map((radio) => radio.tabIndex)).toEqual([0, -1])

    competitors[0].focus()
    await user.keyboard('{ArrowRight}')
    expect(competitors[1]).toHaveFocus()
    expect(competitors[1]).toHaveAttribute('aria-checked', 'true')
    await user.keyboard('{Home}')
    expect(competitors[0]).toHaveFocus()
    await user.keyboard('{End}')
    expect(competitors.at(-1)).toHaveFocus()

    await user.click(screen.getByRole('button', { name: /choose the lead voice/i }))
    const personaGroup = screen.getByRole('radiogroup', { name: 'Primary persona' })
    const personas = within(personaGroup).getAllByRole('radio')
    expect(personas.filter((radio) => radio.tabIndex === 0)).toHaveLength(1)
    personas.find((radio) => radio.tabIndex === 0)!.focus()
    await user.keyboard('{ArrowDown}')
    expect(personas.filter((radio) => radio.getAttribute('aria-checked') === 'true')).toEqual([
      document.activeElement,
    ])
    await user.keyboard('{End}')
    expect(personas.at(-1)).toHaveFocus()
    await user.keyboard('{Home}')
    expect(personas[0]).toHaveFocus()
  })

  it('starts Final Bell from its explicit title control and clears it before the Start chime', async () => {
    vi.stubGlobal('fetch', vi.fn().mockResolvedValue(jsonResponse(FALLBACK_CATALOG)))
    const user = userEvent.setup()
    render(<App />)

    expect(audioMocks.startOriginalTitleTheme).not.toHaveBeenCalled()
    audioMocks.startOriginalTitleTheme.mockReturnValueOnce(true).mockReturnValueOnce(true)
    const musicToggle = screen.getByRole('button', { name: /music off/i })
    expect(musicToggle).toBeEnabled()
    expect(musicToggle).toHaveAttribute('aria-pressed', 'false')
    await user.click(musicToggle)

    expect(audioMocks.startOriginalTitleTheme).toHaveBeenCalledTimes(1)
    expect(screen.getByRole('button', { name: /music on/i })).toHaveAttribute('aria-pressed', 'true')

    audioMocks.stopOriginalTitleTheme.mockReturnValueOnce(true)
    await user.click(screen.getByRole('button', { name: /press start/i }))

    expect(audioMocks.stopOriginalTitleTheme).toHaveBeenCalled()
    expect(audioMocks.playStart).toHaveBeenCalledWith(140)
    expect(screen.getByRole('heading', { name: /choose the opponent/i })).toBeInTheDocument()

    audioMocks.startOriginalTitleTheme.mockClear()
    await user.click(screen.getByRole('button', { name: /title screen/i }))
    await waitFor(() => expect(audioMocks.startOriginalTitleTheme).toHaveBeenCalledTimes(1))
    expect(screen.getByRole('button', { name: /music on/i })).toHaveAttribute('aria-pressed', 'true')
  })

  it('turns saved-off music on from the title screen click', async () => {
    window.localStorage.setItem('lakebase-anti-demo:setup:v1', JSON.stringify({ sound: false }))
    vi.stubGlobal('fetch', vi.fn().mockResolvedValue(jsonResponse(FALLBACK_CATALOG)))
    audioMocks.startOriginalTitleTheme.mockReturnValueOnce(true)
    const user = userEvent.setup()
    render(<App />)

    const musicToggle = screen.getByRole('button', { name: /music off/i })
    expect(musicToggle).toBeEnabled()
    await user.click(musicToggle)

    expect(audioMocks.startOriginalTitleTheme).toHaveBeenCalledTimes(1)
    expect(screen.getByRole('button', { name: /music on/i })).toHaveAttribute('aria-pressed', 'true')

    audioMocks.stopOriginalTitleTheme.mockReturnValueOnce(true)
    await user.click(screen.getByRole('button', { name: /music on/i }))
    expect(audioMocks.stopOriginalTitleTheme).toHaveBeenCalled()
    expect(screen.getByRole('button', { name: /music off/i })).toHaveAttribute('aria-pressed', 'false')
  })

  it('uses browser Back and Forward to restore the previous setup screen', async () => {
    vi.stubGlobal('fetch', vi.fn().mockResolvedValue(jsonResponse(FALLBACK_CATALOG)))
    const user = userEvent.setup()
    render(<App />)

    await user.click(screen.getByRole('button', { name: /press start/i }))
    await user.click(screen.getByRole('button', { name: /choose the lead voice/i }))
    expect(screen.getByRole('heading', { name: /choose the lead voice/i })).toBeInTheDocument()

    window.history.back()
    await waitFor(() => expect(screen.getByRole('heading', { name: /choose the opponent/i })).toBeInTheDocument())

    window.history.forward()
    await waitFor(() => expect(screen.getByRole('heading', { name: /choose the lead voice/i })).toBeInTheDocument())
  })

  it('keeps fight-card preparation locked while backstage maintenance runs', async () => {
    vi.mocked(api.allBoutStatuses).mockResolvedValue(allReadyBoutBoard({
      wake_idle_app: {
        state: 'cleanup_in_progress',
        can_start: false,
        detail: 'BACKSTAGE CLEANUP IN PROGRESS · SHOWTIME WILL UNLOCK AUTOMATICALLY',
      },
    }))
    vi.stubGlobal('fetch', vi.fn().mockResolvedValue(jsonResponse(FALLBACK_CATALOG)))
    const user = userEvent.setup()
    render(<App />)

    await user.click(screen.getByRole('button', { name: /press start/i }))
    await user.click(screen.getByRole('button', { name: /choose the lead voice/i }))
    await user.click(screen.getByRole('button', { name: /add supporting lenses/i }))
    await user.click(screen.getByRole('button', { name: /reveal the fight card/i }))

    expect(await screen.findByText(/backstage cleanup in progress.*unlock automatically/i)).toBeInTheDocument()
    expect(screen.getByRole('button', { name: /prepare fight card/i })).toBeDisabled()
  })

  it('keeps the title screen explicitly reachable without erasing saved selections', async () => {
    vi.stubGlobal('fetch', vi.fn().mockResolvedValue(jsonResponse(FALLBACK_CATALOG)))
    const user = userEvent.setup()
    const first = render(<App />)

    await user.click(screen.getByRole('button', { name: /press start/i }))
    await user.click(screen.getByRole('radio', { name: /rds postgresql/i }))
    await user.click(screen.getByRole('button', { name: /title screen/i }))
    expect(screen.getByRole('button', { name: /press start/i })).toBeInTheDocument()

    first.unmount()
    window.history.replaceState({}, '', '/#title')
    render(<App />)
    expect(screen.getByRole('button', { name: /press start/i })).toBeInTheDocument()
    await user.click(screen.getByRole('button', { name: /press start/i }))
    expect(screen.getByRole('radio', { name: /rds postgresql/i })).toHaveAttribute('aria-checked', 'true')
  })

  it('restores saved opponent, priorities, personas, and setup location after remount', async () => {
    vi.stubGlobal('fetch', vi.fn().mockResolvedValue(jsonResponse(FALLBACK_CATALOG)))
    const user = userEvent.setup()
    const first = render(<App />)

    await user.click(screen.getByRole('button', { name: /press start/i }))
    await user.click(screen.getByRole('radio', { name: /rds postgresql/i }))
    await user.click(screen.getByRole('button', { name: /cost.*published rates now.*billed usage later/i }))
    await user.click(screen.getByRole('button', { name: /choose the lead voice/i }))
    await user.click(screen.getByRole('radio', { name: /count query/i }))
    await user.click(screen.getByRole('button', { name: /add supporting lenses/i }))
    await user.click(screen.getByRole('button', { name: /backfill bill/i }))

    first.unmount()
    render(<App />)

    expect(screen.getByRole('heading', { name: /add up to two lenses/i })).toBeInTheDocument()
    expect(screen.getByRole('button', { name: /backfill bill/i })).toHaveAttribute('aria-pressed', 'true')
    await user.click(screen.getByRole('button', { name: /change lead/i }))
    expect(screen.getByRole('radio', { name: /count query/i })).toHaveAttribute('aria-checked', 'true')
    await user.click(screen.getByRole('button', { name: /change opponent/i }))
    expect(screen.getByRole('radio', { name: /rds postgresql/i })).toHaveAttribute('aria-checked', 'true')
    expect(screen.getByRole('button', { name: /cost.*published rates now.*billed usage later/i })).toHaveAttribute('aria-pressed', 'true')
  })

  it('returns a reloaded live-stage view to the saved fight card instead of reviving a stale session', async () => {
    window.history.replaceState({}, '', '/?review=1')
    vi.stubGlobal('fetch', vi.fn().mockRejectedValue(new Error('offline')))
    const user = userEvent.setup()
    const first = render(<App />)

    await user.click(screen.getByRole('button', { name: /press start/i }))
    await user.click(screen.getByRole('button', { name: /choose the lead voice/i }))
    await user.click(screen.getByRole('button', { name: /add supporting lenses/i }))
    await user.click(screen.getByRole('button', { name: /reveal the fight card/i }))
    await user.click(screen.getByRole('button', { name: /preview fight card/i }))
    await user.click(await screen.findByRole('button', { name: /sound on/i }))
    expect(screen.getByRole('button', { name: /sound off/i })).toHaveAttribute('aria-pressed', 'false')
    audioMocks.playOriginalBell.mockClear()
    audioMocks.startOriginalRoundTheme.mockClear()
    await user.click(await screen.findByRole('button', { name: /ring the bell/i }))
    // Sound off is a mute, not a transport control: the one-shot bell is
    // skipped outright, but the round cue still starts -- silent, and already
    // at the right bar if the presenter switches sound back on mid-bout.
    expect(audioMocks.playOriginalBell).not.toHaveBeenCalled()
    expect(audioMocks.startOriginalRoundTheme).toHaveBeenCalledTimes(1)
    expect(audioMocks.setOriginalRoundThemeMuted).toHaveBeenLastCalledWith(true)
    expect(await screen.findByRole('heading', { name: /wake this idle app/i })).toBeInTheDocument()

    first.unmount()
    render(<App />)

    expect(screen.getByText(/· round \d+ of six/i)).toBeInTheDocument()
    expect(screen.getByRole('button', { name: /preview fight card/i })).toBeInTheDocument()
    expect(screen.queryByLabelText(/lakebase result/i)).not.toBeInTheDocument()
  })

  it('restores an authoritative live session after a browser refresh', async () => {
    const running = session('running')
    window.sessionStorage.setItem('lakebase-anti-demo:active-session:v1', JSON.stringify({
      id: running.id,
      stage: 'proof',
      resumeStage: 'proof',
    }))
    const fetchMock = vi.fn().mockImplementation((input: string) => {
      if (input === '/api/catalog') return Promise.resolve(jsonResponse(FALLBACK_CATALOG))
      if (input === `/api/sessions/${running.id}`) return Promise.resolve(jsonResponse(running))
      throw new Error(`Unexpected request: ${input}`)
    })
    vi.stubGlobal('fetch', fetchMock)
    vi.stubGlobal('EventSource', FakeEventSource)

    render(<App />)

    expect(await screen.findByRole('heading', { name: /wake this idle app/i })).toBeInTheDocument()
    expect(screen.getByLabelText('Lakebase result')).toHaveAttribute('data-state', 'connecting')
    expect(fetchMock.mock.calls.some((call) => call[0] === '/api/sessions')).toBe(false)
  })

  it('bounds saved-session restore and offers an explicit discard without poisoning API state', async () => {
    const running = session('running')
    window.localStorage.setItem('lakebase-anti-demo:setup:v1', JSON.stringify({
      stage: 'proof',
      setupScene: 'card',
      competitor: 'aurora_serverless_v2',
      corners: ['performance'],
      primary: 'sre',
      secondary: [],
      roundOverride: 'wake_idle_app',
      sound: false,
    }))
    window.sessionStorage.setItem('lakebase-anti-demo:active-session:v1', JSON.stringify({
      id: running.id,
      stage: 'proof',
      resumeStage: 'proof',
    }))
    vi.useFakeTimers()
    const fetchMock = vi.fn().mockImplementation((input: string) => {
      if (input === '/api/catalog') return Promise.resolve(jsonResponse(FALLBACK_CATALOG))
      if (input === `/api/sessions/${running.id}`) return Promise.reject(new TypeError('offline'))
      throw new Error(`Unexpected request: ${input}`)
    })
    vi.stubGlobal('fetch', fetchMock)
    render(<App />)

    await act(async () => {
      await Promise.resolve()
      await Promise.resolve()
    })
    for (let attempt = 1; attempt < 4; attempt += 1) {
      await act(async () => {
        await vi.advanceTimersByTimeAsync(2_500)
        await Promise.resolve()
      })
    }
    expect(fetchMock.mock.calls.filter(([input]) => input === `/api/sessions/${running.id}`)).toHaveLength(4)
    expect(screen.getByRole('heading', { name: /saved bout unavailable/i })).toBeInTheDocument()
    expect(screen.getByText(/server connected/i)).toBeVisible()
    expect(screen.getByRole('button', { name: /discard saved bout/i })).toBeEnabled()

    await act(async () => {
      await vi.advanceTimersByTimeAsync(10_000)
    })
    expect(fetchMock.mock.calls.filter(([input]) => input === `/api/sessions/${running.id}`)).toHaveLength(4)
    fireEvent.click(screen.getByRole('button', { name: /discard saved bout/i }))
    expect(window.sessionStorage.getItem('lakebase-anti-demo:active-session:v1')).toBeNull()
    expect(screen.getByRole('button', { name: /prepare fight card/i })).toBeInTheDocument()
  })

  it('keeps a refreshed Round 2 timer and towel control live through stale pre-run replay', async () => {
    const running: DemoSession = {
      ...safeChangeSession('running'),
      id: 'round-2-current-session',
      updated_at: '2026-08-25T23:30:20Z',
      lanes: {
        lakebase: {
          ...safeChangeSession('running').lanes.lakebase,
          elapsed_ms: 1_930,
          elapsed_at_snapshot_ms: 21_250,
        },
        competitor: {
          ...safeChangeSession('running').lanes.competitor,
          elapsed_ms: 1_930,
          elapsed_at_snapshot_ms: 21_250,
          status: 'RDS.DescribeDBClusters',
        },
      },
    }
    const stopping: DemoSession = {
      ...running,
      state: 'towelled',
      updated_at: '2026-08-25T23:30:21Z',
      lanes: {
        lakebase: { ...running.lanes.lakebase, state: 'towelled' },
        competitor: { ...running.lanes.competitor, state: 'towelled' },
      },
      towel: {
        state: 'stopping',
        requested_at: '2026-08-25T23:30:21Z',
        censored_lower_bounds_ms: { lakebase: 21_250, competitor: 21_250 },
        restore_started: false,
        cleanup_failure: null,
      },
    }
    window.sessionStorage.setItem('lakebase-anti-demo:active-session:v1', JSON.stringify({
      id: running.id,
      stage: 'proof',
      resumeStage: 'proof',
    }))
    const fetchMock = vi.fn().mockImplementation((input: string, init?: RequestInit) => {
      if (input === '/api/catalog') return Promise.resolve(jsonResponse(FALLBACK_CATALOG))
      if (input === `/api/sessions/${running.id}`) return Promise.resolve(jsonResponse(running))
      if (input === `/api/sessions/${running.id}/towel` && init?.method === 'POST') {
        return Promise.resolve(jsonResponse(stopping))
      }
      throw new Error(`Unexpected request: ${input}`)
    })
    vi.stubGlobal('fetch', fetchMock)
    vi.stubGlobal('EventSource', FakeEventSource)
    const user = userEvent.setup()
    render(<App />)

    const competitorLane = await screen.findByLabelText('Aurora Serverless v2 result')
    // The lane can render before the effect that opens the stream has run.
    await waitFor(() => expect(FakeEventSource.instances.length).toBeGreaterThan(0))
    const source = FakeEventSource.instances.at(-1)!
    act(() => source.open())
    const displayedSeconds = () => Number(
      competitorLane.querySelector('.timer-readout')?.textContent?.replace('s', ''),
    )
    await waitFor(() => expect(displayedSeconds()).toBeGreaterThanOrEqual(21.25))
    const beforeReplay = displayedSeconds()

    // A new EventSource replays retained setup history. This event is real but
    // older than the authoritative GET and must not downgrade RUNNING to CHECKING.
    act(() => source.emit({
      sequence: 2,
      event: 'arm_started',
      occurred_at: '2026-08-25T23:30:00Z',
      payload: { state: 'checking' },
    }))

    const towel = screen.getByRole('button', { name: /throw in the towel/i })
    expect(towel).toBeEnabled()
    expect(screen.queryByText(/^CHECKING$/i)).not.toBeInTheDocument()
    await act(async () => {
      await new Promise((resolve) => window.setTimeout(resolve, 80))
    })
    expect(displayedSeconds()).toBeGreaterThan(beforeReplay)

    await user.click(towel)
    expect(fetchMock.mock.calls.some(([input, init]) => (
      input === `/api/sessions/${running.id}/towel` && init?.method === 'POST'
    ))).toBe(true)
    expect(await screen.findByText(/towel in/i)).toBeInTheDocument()
  })

  it('does not expose towel during a genuinely non-cancellable pre-arm check', async () => {
    const checking = safeChangeSession('checking')
    window.sessionStorage.setItem('lakebase-anti-demo:active-session:v1', JSON.stringify({
      id: checking.id,
      stage: 'proof',
      resumeStage: 'proof',
    }))
    vi.stubGlobal('fetch', vi.fn().mockImplementation((input: string) => {
      if (input === '/api/catalog') return Promise.resolve(jsonResponse(FALLBACK_CATALOG))
      if (input === `/api/sessions/${checking.id}`) return Promise.resolve(jsonResponse(checking))
      throw new Error(`Unexpected request: ${input}`)
    }))
    vi.stubGlobal('EventSource', FakeEventSource)

    render(<App />)

    expect(await screen.findByText(/checking both corners/i)).toBeInTheDocument()
    expect(screen.queryByRole('button', { name: /throw in the towel/i })).not.toBeInTheDocument()
  })

  it('keeps one working Next Round action after an early Round 1 towel while cleanup continues', async () => {
    const base = session('towelled')
    const requestedAt = '2026-09-03T13:51:48Z'
    const towelled: DemoSession = {
      ...base,
      updated_at: requestedAt,
      run_started_at: '2026-09-03T13:51:45Z',
      lanes: {
        lakebase: {
          ...base.lanes.lakebase,
          state: 'verified',
          elapsed_ms: 1_150,
          attempts: 1,
          status: 'Transaction verified',
        },
        competitor: {
          ...base.lanes.competitor,
          state: 'towelled',
          elapsed_ms: null,
          elapsed_at_snapshot_ms: 2_140,
          attempts: 1,
          status: 'Towel thrown · Transaction unverified',
        },
      },
      towel: {
        state: 'cleaning',
        requested_at: requestedAt,
        cutoff_ms: 2_140,
        censored_lower_bounds_ms: { competitor: 2_140 },
        lakebase_verified_ms: 1_150,
        restore_started: false,
        cleanup_failure: null,
      },
      comparison: {
        kind: 'adjudicated_stoppage',
        winner_lane_id: 'lakebase',
        margin: null,
        detail: 'Lakebase verified before the towel; Aurora remained unverified.',
      },
      remembered_result: 'TOWELED LIVE · LAKEBASE 1.15s · AURORA LOWER BOUND >2.14s',
    }
    window.sessionStorage.setItem('lakebase-anti-demo:active-session:v1', JSON.stringify({
      id: towelled.id,
      stage: 'proof',
      resumeStage: 'proof',
    }))
    vi.stubGlobal('fetch', vi.fn().mockImplementation((input: string) => {
      if (input === '/api/catalog') return Promise.resolve(jsonResponse(FALLBACK_CATALOG))
      if (input === `/api/sessions/${towelled.id}`) return Promise.resolve(jsonResponse(towelled))
      throw new Error(`Unexpected request: ${input}`)
    }))
    vi.stubGlobal('EventSource', FakeEventSource)
    const user = userEvent.setup()
    render(<App />)

    expect(await screen.findByText(/result posted · cleanup backstage/i)).toBeInTheDocument()
    expect(screen.queryByRole('button', { name: /throw in the towel/i })).not.toBeInTheDocument()
    const nextActions = screen.getAllByRole('button', { name: /^a · next round$/i })
    expect(nextActions).toHaveLength(1)
    expect(nextActions[0]).toBeEnabled()

    await user.click(nextActions[0])
    expect(await screen.findByRole('button', { name: /prepare fight card/i })).toBeInTheDocument()
    expect(window.location.hash).toBe('#setup/card')
  })

  it('returns from a Round 2 towel result immediately while its cleanup lease stays active', async () => {
    const towelled = safeChangeTowelCleanupSession()
    window.sessionStorage.setItem('lakebase-anti-demo:active-session:v1', JSON.stringify({
      id: towelled.id,
      stage: 'proof',
      resumeStage: 'proof',
    }))
    const fetchMock = vi.fn().mockImplementation((input: string) => {
      if (input === '/api/catalog') return Promise.resolve(jsonResponse(FALLBACK_CATALOG))
      if (input === `/api/sessions/${towelled.id}`) return Promise.resolve(jsonResponse(towelled))
      throw new Error(`Unexpected request: ${input}`)
    })
    vi.stubGlobal('fetch', fetchMock)
    vi.stubGlobal('EventSource', FakeEventSource)
    const user = userEvent.setup()
    render(<App />)

    expect(await screen.findByText(/result posted · cleanup backstage/i)).toBeInTheDocument()
    expect(screen.queryByRole('button', { name: /throw in the towel/i })).not.toBeInTheDocument()
    const next = screen.getByRole('button', { name: /^a · next round$/i })
    expect(next).toBeEnabled()
    expect(next).toHaveAttribute('type', 'button')
    expect(next).not.toHaveAttribute('tabindex')

    const snapshotBeforeNavigation = JSON.stringify(towelled)
    await user.click(next)

    expect(await screen.findByRole('button', { name: /prepare fight card/i })).toBeInTheDocument()
    expect(window.location.hash).toBe('#setup/card')
    expect(JSON.stringify(towelled)).toBe(snapshotBeforeNavigation)
    expect(towelled.towel?.state).toBe('cleaning')
    expect(towelled.cooldown?.state).toBe('watching')
    expect(loadScorecard()).toMatchObject([{
      session_id: towelled.id, lakebase_ms: 7_200, competitor_ms: 55_570,
      competitor_censored: true, formal_winner: 'lakebase', margin_ms: null,
    }])
    // No bout is mutated. Round 4's database wake is a POST that changes no bout.
    expect(fetchMock.mock.calls.some(([input, init]) => init?.method && init.method !== 'GET'
      && input !== '/api/rounds/put_model_score_in_app/wake')).toBe(false)
  })

  it('returns from a Round 5 towel result immediately while its cleanup lease stays active', async () => {
    const towelled = roundFiveTowelCleanupSession()
    window.sessionStorage.setItem('lakebase-anti-demo:active-session:v1', JSON.stringify({
      id: towelled.id,
      stage: 'proof',
      resumeStage: 'proof',
    }))
    const fetchMock = vi.fn().mockImplementation((input: string) => {
      if (input === '/api/catalog') return Promise.resolve(jsonResponse(FALLBACK_CATALOG))
      if (input === `/api/sessions/${towelled.id}`) return Promise.resolve(jsonResponse(towelled))
      throw new Error(`Unexpected request: ${input}`)
    })
    vi.stubGlobal('fetch', fetchMock)
    vi.stubGlobal('EventSource', FakeEventSource)
    const user = userEvent.setup()
    render(<App />)

    // The posted towel offers its full action row while cleanup is still backstage.
    expect(await screen.findByText(/result posted · cleanup backstage/i)).toBeInTheDocument()
    expect(screen.getByRole('button', { name: /instant replay/i })).toBeInTheDocument()
    expect(screen.getByRole('button', { name: /explain to the room/i })).toBeInTheDocument()
    expect(screen.getByRole('button', { name: /share the receipt/i })).toBeInTheDocument()
    const next = screen.getByRole('button', { name: /^a · (next round|fight card)$/i })
    expect(next).toBeEnabled()

    const snapshotBeforeNavigation = JSON.stringify(towelled)
    await user.click(next)

    // Leaving returns to the fight card and never mutates the backstage cleanup.
    expect(await screen.findByRole('button', { name: /prepare fight card/i })).toBeInTheDocument()
    expect(window.location.hash).toBe('#setup/card')
    expect(JSON.stringify(towelled)).toBe(snapshotBeforeNavigation)
    expect(towelled.towel?.state).toBe('cleaning')
    expect(towelled.round5_setup?.cleanup_retryable).toBe(true)
    // No bout is mutated. Round 4's database wake is a POST that changes no bout.
    expect(fetchMock.mock.calls.some(([input, init]) => init?.method && init.method !== 'GET'
      && input !== '/api/rounds/put_model_score_in_app/wake')).toBe(false)
  })

  it('navigates when a failed Round 4 result renders an enabled Fight card action', async () => {
    const failed: DemoSession = {
      ...modelScoreSession('failed', 'aws_errored'),
      failure: 'The model score could not be verified.',
      updated_at: '2026-08-26T00:00:30Z',
    }
    window.sessionStorage.setItem('lakebase-anti-demo:active-session:v1', JSON.stringify({
      id: failed.id,
      stage: 'proof',
      resumeStage: 'proof',
    }))
    vi.stubGlobal('fetch', vi.fn().mockImplementation((input: string) => {
      if (input === '/api/catalog') return Promise.resolve(jsonResponse(FALLBACK_CATALOG))
      if (input === `/api/sessions/${failed.id}`) return Promise.resolve(jsonResponse(failed))
      throw new Error(`Unexpected request: ${input}`)
    }))
    vi.stubGlobal('EventSource', FakeEventSource)
    const user = userEvent.setup()
    render(<App />)

    const exit = await screen.findByRole('button', { name: /a · next round/i })
    expect(exit).toBeEnabled()
    await user.click(exit)

    expect(await screen.findByRole('button', { name: /prepare fight card/i })).toBeInTheDocument()
    expect(window.location.hash).toBe('#setup/card')
  })

  function runningRoundFiveSession(): DemoSession {
    const base = {
      ...session('running'), run_started_at: '2026-08-25T23:20:00Z', updated_at: '2026-08-25T23:20:05Z',
    }
    const round = FALLBACK_CATALOG.rounds.find(
      (candidate) => candidate.id === 'survive_connection_spike',
    )!
    return {
      ...base,
      round,
      round5_runtime: {
        protocol: 'round5-bell-to-10k-v4',
        warm_generation: 9,
        bell_id: 'bell-reconcile',
        revision: 8,
        state: 'running',
        bell_at_utc: base.run_started_at,
        lanes: {
          lakebase: {
            id: 'lakebase',
            phase: 'ramping',
            elapsed_at_snapshot_ms: 5_000,
            bell_to_10000_observed_ms: null,
            observation_uncertainty_ms: null,
            pooled_path_ready_observed_ms: 1,
            ramp_started_observed_ms: 1,
            ramp_time_to_10000_ms: null,
            clients_initiated: 5_000,
            clients_authenticated: 4_990,
            held_clients: 4_990,
            peak_clients_authenticated: 4_990,
            peak_held_clients: 4_990,
            progress_revision: 1,
            sampled_queries_succeeded: 0,
            status: '4,990 / 10,000 clients held',
          },
          competitor: {
            id: 'competitor',
            phase: 'provisioning_proxy',
            elapsed_at_snapshot_ms: 5_000,
            bell_to_10000_observed_ms: null,
            observation_uncertainty_ms: null,
            pooled_path_ready_observed_ms: null,
            ramp_started_observed_ms: null,
            ramp_time_to_10000_ms: null,
            clients_initiated: 0,
            clients_authenticated: 0,
            held_clients: 0,
            peak_clients_authenticated: 0,
            peak_held_clients: 0,
            progress_revision: 0,
            sampled_queries_succeeded: 0,
            status: 'AWS is creating the per-bout RDS Proxy',
          },
        },
      },
    }
  }

  it('records the V4 towel at towel_started and refreshes the same row at cleanup_update', async () => {
    const running = runningRoundFiveSession()
    running.competitor = { id: 'alloydb_postgres', name: 'AlloyDB for PostgreSQL', short_name: 'AlloyDB', edition: 'GCP' }
    running.lanes.competitor.name = 'AlloyDB'
    const runtime = running.round5_runtime!
    runtime.lanes.competitor.status = 'Switching on the managed pool'
    const stopped = roundFiveTowelCleanupSession()
    stopped.competitor = running.competitor
    stopped.lanes.competitor.name = 'AlloyDB'
    stopped.lanes.lakebase.elapsed_ms = 14_620
    stopped.round5_setup!.protocol = 'round5-fanin-v4'
    stopped.round5_setup!.schema_version = 4
    stopped.round5_setup!.lanes.lakebase!.setup_elapsed_ms = 10
    stopped.round5_setup!.lanes.competitor!.name = 'AlloyDB + managed pool'
    stopped.towel!.state = 'stopping'
    stopped.round5_runtime = {
      ...runtime, state: 'towelled', revision: runtime.revision + 1,
      lanes: {
        lakebase: {
          ...runtime.lanes.lakebase, phase: 'verified', bell_to_10000_observed_ms: 14_620,
          elapsed_at_snapshot_ms: 14_620, held_clients: 10_000, clients_authenticated: 10_000,
          peak_clients_authenticated: 10_000, peak_held_clients: 10_000,
          clients_initiated: 10_000, sampled_queries_succeeded: 64, status: 'Exact lane result verified',
        },
        competitor: { ...runtime.lanes.competitor, phase: 'cancelled', elapsed_at_snapshot_ms: 70_790 },
      },
    }
    window.sessionStorage.setItem('lakebase-anti-demo:active-session:v1', JSON.stringify({
      id: running.id, stage: 'proof', resumeStage: 'proof',
    }))
    const response = deferred<DemoSession>()
    vi.spyOn(api, 'throwTowel').mockReturnValue(response.promise)
    vi.spyOn(api, 'getSession').mockResolvedValue(running)
    vi.stubGlobal('fetch', vi.fn().mockResolvedValue(jsonResponse(FALLBACK_CATALOG)))
    vi.stubGlobal('EventSource', FakeEventSource)
    render(<App />)
    await waitFor(() => expect(FakeEventSource.instances).toHaveLength(1))
    const source = FakeEventSource.instances[0]
    fireEvent.click(screen.getByRole('button', { name: /throw in the towel/i }))
    act(() => source.emit({ sequence: 1, event: 'towel_started', occurred_at: stopped.updated_at, payload: { session: stopped } }))
    const frozen = {
      session_id: stopped.id, round5_protocol: 'round5-bell-to-10k-v4',
      lakebase_ms: 14_620, competitor_ms: 70_790, competitor_censored: true,
      contract_status: 'comparison_incomplete', formal_winner: null, margin_ms: null,
    }
    expect(loadScorecard()).toMatchObject([frozen])
    const settle = (sequence: number, state: 'failed' | 'ready') => {
      const towel = { ...stopped.towel!, state, cleanup_failure: state === 'failed' ? 'Cleanup failed' : null }
      const snapshot = { ...stopped, towel, updated_at: `2026-08-25T23:22:0${sequence}Z` }
      act(() => source.emit({ sequence, event: 'cleanup_update', occurred_at: snapshot.updated_at, payload: { session: snapshot } }))
    }
    settle(2, 'failed')
    expect(loadScorecard()).toMatchObject([{ ...frozen, contract_status: 'cleanup_failure' }])
    settle(3, 'ready')
    await act(async () => response.resolve(stopped))
    expect(screen.getByText('Toweled · Result frozen')).toBeVisible()
    expect(loadScorecard()).toMatchObject([frozen])
  })

  it('rejected V3 SSE snapshots have no UI side effects and trigger authoritative GET', async () => {
    const running = runningRoundFiveSession()
    window.sessionStorage.setItem('lakebase-anti-demo:active-session:v1', JSON.stringify({
      id: running.id,
      stage: 'proof',
      resumeStage: 'proof',
    }))
    let sessionReads = 0
    const fetchMock = vi.fn().mockImplementation((input: string) => {
      if (input === '/api/catalog') return Promise.resolve(jsonResponse(FALLBACK_CATALOG))
      if (input === `/api/sessions/${running.id}`) {
        sessionReads += 1
        return Promise.resolve(jsonResponse(running))
      }
      throw new Error(`Unexpected request: ${input}`)
    })
    vi.stubGlobal('fetch', fetchMock)
    vi.stubGlobal('EventSource', FakeEventSource)
    render(<App />)
    const towel = await screen.findByRole('button', { name: /throw in the towel/i })
    const rejected = structuredClone(running)
    rejected.state = 'failed'
    rejected.failure = 'Rejected equal-revision terminal'
    rejected.round5_runtime!.state = 'failed'
    rejected.round5_runtime!.lanes.lakebase.phase = 'failed'

    // The live SSE stream is opened by a subscription effect that can settle a
    // tick after the towel button paints; wait for it before emitting so the
    // rejected snapshot lands on an established stream (not a race with connect()).
    await waitFor(() => expect(FakeEventSource.instances.length).toBeGreaterThan(0))
    FakeEventSource.instances.at(-1)!.emit({
      sequence: 1,
      event: 'session_failed',
      occurred_at: running.updated_at,
      payload: {
        state: 'failed',
        message: 'Rejected equal-revision terminal',
        session: rejected,
      },
    })

    await waitFor(() => expect(sessionReads).toBeGreaterThanOrEqual(2))
    expect(towel).toBeEnabled()
    expect(document.querySelector('.proof-screen')).toHaveAttribute(
      'data-session-state',
      'running',
    )
    expect(screen.queryByText(/Rejected equal-revision terminal/i)).not.toBeInTheDocument()
    expect(JSON.parse(
      window.localStorage.getItem('lakebase-anti-demo:scorecard:v2')!,
    ).entries).toEqual([])
  })

  it.each([
    ['generic proof', 'wake_idle_app'],
    ['Round 4', 'put_model_score_in_app'],
    ['Round 5', 'survive_connection_spike'],
    ['Round 6', 'analyze_live_orders_without_slowing_checkout'],
  ] as const)('shows one towel action only while the %s scene is running', async (_scene, roundId) => {
    const selectedRound = FALLBACK_CATALOG.rounds.find((round) => round.id === roundId)!
    const running = roundId === 'put_model_score_in_app'
      ? modelScoreSession('running')
      : { ...session('running'), round: selectedRound }
    window.sessionStorage.setItem('lakebase-anti-demo:active-session:v1', JSON.stringify({
      id: running.id,
      stage: 'proof',
      resumeStage: 'proof',
    }))
    vi.stubGlobal('fetch', vi.fn().mockImplementation((input: string) => {
      if (input === '/api/catalog') return Promise.resolve(jsonResponse(FALLBACK_CATALOG))
      if (input === `/api/sessions/${running.id}`) return Promise.resolve(jsonResponse(running))
      throw new Error(`Unexpected request: ${input}`)
    }))
    vi.stubGlobal('EventSource', FakeEventSource)

    const view = render(<App />)
    expect(await screen.findByRole('button', { name: /throw in the towel/i })).toBeEnabled()
    expect(screen.queryByRole('button', { name: /next round/i })).not.toBeInTheDocument()
    view.unmount()
    window.sessionStorage.clear()

    const terminal = roundId === 'put_model_score_in_app'
      ? modelScoreSession('verified')
      : { ...running, state: 'verified' as const }
    window.sessionStorage.setItem('lakebase-anti-demo:active-session:v1', JSON.stringify({
      id: terminal.id,
      stage: 'proof',
      resumeStage: 'proof',
    }))
    vi.stubGlobal('fetch', vi.fn().mockImplementation((input: string) => {
      if (input === '/api/catalog') return Promise.resolve(jsonResponse(FALLBACK_CATALOG))
      if (input === `/api/sessions/${terminal.id}`) return Promise.resolve(jsonResponse(terminal))
      throw new Error(`Unexpected request: ${input}`)
    }))
    render(<App />)
    await waitFor(() => expect(screen.queryByRole('button', { name: /throw in the towel/i })).not.toBeInTheDocument())
    if (roundId === 'survive_connection_spike') {
      expect(screen.queryByRole('button', { name: /ring again|re-do|replay/i })).not.toBeInTheDocument()
    }
  })

  it.each([
    ['generic proof', 'wake_idle_app'],
    ['Round 4', 'put_model_score_in_app'],
    ['Round 5 arena', 'survive_connection_spike'],
    ['Round 6', 'analyze_live_orders_without_slowing_checkout'],
  ] as const)('mutes a running bout from the %s screen without touching the transport', async (_scene, roundId) => {
    const selectedRound = FALLBACK_CATALOG.rounds.find((round) => round.id === roundId)!
    const running = roundId === 'put_model_score_in_app'
      ? modelScoreSession('running')
      : { ...session('running'), round: selectedRound }
    window.sessionStorage.setItem('lakebase-anti-demo:active-session:v1', JSON.stringify({
      id: running.id,
      stage: 'proof',
      resumeStage: 'proof',
    }))
    vi.stubGlobal('fetch', vi.fn().mockImplementation((input: string) => {
      if (input === '/api/catalog') return Promise.resolve(jsonResponse(FALLBACK_CATALOG))
      if (input === `/api/sessions/${running.id}`) return Promise.resolve(jsonResponse(running))
      throw new Error(`Unexpected request: ${input}`)
    }))
    vi.stubGlobal('EventSource', FakeEventSource)
    const user = userEvent.setup()
    render(<App />)

    const toggle = await screen.findByRole('button', { name: /sound on/i })
    expect(toggle).toHaveAttribute('aria-pressed', 'true')
    // Tab-reachable: a real button, enabled, with nothing removing it from the
    // tab order. The focus ring is the global button:focus-visible rule.
    expect(toggle).toBeEnabled()
    expect(toggle).not.toHaveAttribute('tabindex')
    /* Clear of the bell in the strongest sense available: the bell is not on
       this screen at all, and the mute sits in the header while every bout
       control on these screens lives in the body or the footer. */
    expect(screen.queryByRole('button', { name: /ring the bell|ring again/i })).not.toBeInTheDocument()
    expect(toggle.closest('header')).not.toBeNull()

    /* Restoring into the arena legitimately stops cues on the way through, so
       the transport assertions below start from a clean slate.

       Wait for the last of those stops before clearing, rather than assuming
       it has already happened. Finding the button proves only that the arena
       committed: the cue teardown is a passive effect of the stage change, and
       React flushes those after the DOM the button lives in. On a loaded
       machine the flush lands after this point, and a clear taken too early
       books the restore's two stopOriginalTitleTheme calls against the click
       below. Leaving the title screen tears down the attract loop, so that
       stop is the specific thing being waited on. */
    await waitFor(() => expect(audioMocks.stopOriginalTitleTheme).toHaveBeenCalled())
    audioMocks.startOriginalRoundTheme.mockClear()
    audioMocks.stopOriginalRoundTheme.mockClear()
    audioMocks.startOriginalTitleTheme.mockClear()
    audioMocks.stopOriginalTitleTheme.mockClear()
    audioMocks.stopOriginalCreditsTheme.mockClear()
    audioMocks.startOriginalCreditsTheme.mockClear()

    await user.click(toggle)

    expect(screen.getByRole('button', { name: /sound off/i })).toHaveAttribute('aria-pressed', 'false')
    expect(audioMocks.setOriginalTitleThemeMuted).toHaveBeenLastCalledWith(true)
    expect(audioMocks.setOriginalRoundThemeMuted).toHaveBeenLastCalledWith(true)
    expect(audioMocks.setOriginalCreditsThemeMuted).toHaveBeenLastCalledWith(true)
    // A mute reaches the mute setters and no transport function whatsoever.
    expect(audioMocks.startOriginalRoundTheme).not.toHaveBeenCalled()
    expect(audioMocks.stopOriginalRoundTheme).not.toHaveBeenCalled()
    expect(audioMocks.startOriginalTitleTheme).not.toHaveBeenCalled()
    expect(audioMocks.stopOriginalTitleTheme).not.toHaveBeenCalled()
    expect(audioMocks.startOriginalCreditsTheme).not.toHaveBeenCalled()
    expect(audioMocks.stopOriginalCreditsTheme).not.toHaveBeenCalled()
    // Persisted exactly the way the fight card's control persists it: one flag,
    // one saver, so a presenter who mutes in the arena stays muted next launch.
    expect(JSON.parse(window.localStorage.getItem('lakebase-anti-demo:setup:v1')!).sound).toBe(false)

    await user.click(screen.getByRole('button', { name: /sound off/i }))
    expect(screen.getByRole('button', { name: /sound on/i })).toHaveAttribute('aria-pressed', 'true')
    expect(audioMocks.setOriginalRoundThemeMuted).toHaveBeenLastCalledWith(false)
    expect(audioMocks.startOriginalRoundTheme).not.toHaveBeenCalled()
    expect(audioMocks.stopOriginalRoundTheme).not.toHaveBeenCalled()
  })

  it('labels browser connectivity as live updates rather than database verification', async () => {
    vi.stubGlobal('fetch', vi.fn().mockRejectedValue(new Error('offline')))
    const user = userEvent.setup()
    render(<App />)
    await user.click(screen.getByRole('button', { name: /press start/i }))
    const indicator = await screen.findByRole('button', { name: /server offline/i })
    expect(indicator).toHaveAttribute('aria-expanded', 'false')
    expect(screen.queryByText(/verifier offline/i)).not.toBeInTheDocument()
    await user.click(indicator)
    const details = screen.getByRole('dialog', { name: /local api did not answer/i })
    expect(details).toHaveTextContent(/cannot currently reach the local anti-demo server\/API/i)
    expect(details).toHaveTextContent(/does not prove either database is awake, reachable, or verified/i)
    await user.keyboard('{Escape}')
    expect(screen.queryByRole('dialog')).not.toBeInTheDocument()
    expect(indicator).toHaveFocus()
    expect(screen.getByRole('heading', { name: /choose the opponent/i })).toBeInTheDocument()
    await user.click(screen.getByRole('button', { name: /choose the lead voice/i }))
    await user.click(screen.getByRole('button', { name: /add supporting lenses/i }))
    await user.click(screen.getByRole('button', { name: /reveal the fight card/i }))
    await waitFor(() => expect(screen.getByRole('button', { name: /prepare fight card/i })).toBeDisabled())
    expect(screen.getByText(/live proof locked/i)).toBeInTheDocument()
  })

  it('explains the exact boundary of a connected server', async () => {
    vi.stubGlobal('fetch', vi.fn().mockResolvedValue(jsonResponse(FALLBACK_CATALOG)))
    const user = userEvent.setup()
    render(<App />)

    await user.click(screen.getByRole('button', { name: /press start/i }))
    const indicator = await screen.findByRole('button', { name: /server connected/i })
    await user.click(indicator)

    const details = screen.getByRole('dialog', { name: /local api answered/i })
    expect(details).toHaveTextContent(/browser can reach the local anti-demo server\/API/i)
    expect(details).toHaveTextContent(/session event stream opens only during an active bout/i)
    expect(details).toHaveTextContent(/does not prove either database is awake, reachable, or verified/i)
    expect(details).toHaveTextContent(/database proof begins only after you choose Ring the Bell/i)
    await user.click(within(details).getByRole('button', { name: /close connection details/i }))
    expect(screen.queryByRole('dialog')).not.toBeInTheDocument()
    expect(indicator).toHaveFocus()
  })

  it('enforces exactly one primary and no more than two secondary personas', async () => {
    vi.stubGlobal('fetch', vi.fn().mockResolvedValue(jsonResponse(FALLBACK_CATALOG)))
    vi.stubGlobal('EventSource', FakeEventSource)
    const user = userEvent.setup()
    render(<App />)

    await user.click(screen.getByRole('button', { name: /press start/i }))
    await user.click(screen.getByRole('button', { name: /choose the lead voice/i }))
    expect(screen.getByText(/changes the question.*never the timers/i)).toBeInTheDocument()
    expect(screen.getAllByRole('radio').filter((radio) => radio.getAttribute('aria-checked') === 'true')).toHaveLength(1)

    await user.click(screen.getByRole('button', { name: /add supporting lenses/i }))
    const bill = screen.getByRole('button', { name: /backfill bill/i })
    const jack = screen.getByRole('button', { name: /stacktrace jack/i })
    await user.click(bill)
    await user.click(jack)
    expect(bill).toHaveAttribute('aria-pressed', 'true')
    expect(jack).toHaveAttribute('aria-pressed', 'true')
    expect(screen.getByRole('button', { name: /count query/i })).toBeDisabled()

    await user.click(screen.getByRole('button', { name: /reveal the fight card/i }))
    await waitFor(() => expect(screen.getByRole('button', { name: /prepare fight card/i })).toBeEnabled())
    expect(screen.getByRole('button', { name: /^round 1 · wake this idle app/i })).toBeInTheDocument()
    expect(screen.getByRole('button', { name: /^round 2 · make this schema change safely/i })).toBeInTheDocument()
    expect(screen.getByRole('button', { name: /^round 3 · recover this deleted order/i })).toBeInTheDocument()
  })

  it('shows Round 5 for Aurora without changing the selected opponent', async () => {
    vi.stubGlobal('fetch', vi.fn().mockResolvedValue(jsonResponse(FALLBACK_CATALOG)))
    const user = userEvent.setup()
    render(<App />)

    await user.click(screen.getByRole('button', { name: /press start/i }))
    expect(screen.getByRole('radio', { name: /aurora serverless v2/i })).toHaveAttribute('aria-checked', 'true')
    await user.click(screen.getByRole('button', { name: /choose the lead voice/i }))
    await user.click(screen.getByRole('button', { name: /add supporting lenses/i }))
    await user.click(screen.getByRole('button', { name: /reveal the fight card/i }))

    const roundFive = await screen.findByRole('button', {
      name: /round 5 · ready a pooled application path.*ready/i,
    })
    expect(roundFive).toBeEnabled()
    await user.click(roundFive)

    expect(screen.getByRole('heading', { name: /ready a pooled application path/i })).toBeInTheDocument()
    expect(screen.getByText('Aurora + RDS Proxy reference path')).toBeInTheDocument()
    expect(screen.queryByText('RDS PostgreSQL')).not.toBeInTheDocument()
    // The fight card no longer prints the stop boundary in prose -- the owner
    // removed the explanatory panels -- but the boundary itself still governs
    // the round and rides onto the receipt, so it is pinned at its source.
    expect(stopCondition('survive_connection_spike', 'aurora_serverless_v2')).toMatch(
      /pooled-path setup clock.*database-only declared start.*included pool.*selected AWS managed pooling path.*new RDS Proxy.*128-attempt.*maximum-64-concurrent.*64-client witness/i,
    )
    expect(screen.getByRole('button', { name: /prepare fight card/i })).toBeEnabled()

    // NO STAGING PARAGRAPH ON THE FIGHT CARD. The strip that used to explain
    // the ring's pacing in full was removed by the owner: it cost five lines of
    // the viewport and pushed PREPARE FIGHT CARD off the fold. Its absence is
    // pinned rather than merely allowed, because "the screen carries no prose
    // block under the tiles" is the layout property the buttons depend on.
    const card = document.querySelector('.card-scene')
    expect(card).not.toBeNull()
    expect(card!.querySelector('.ring-staging')).toBeNull()
    expect(screen.queryByText(/the ring stages the task, not the score/i)).not.toBeInTheDocument()

    // WHAT REMOVAL MAY NOT BRING BACK. Two sentences this screen once carried
    // are false now and must stay off it, whatever else changes here.
    //
    // The first denied that any corner was drawn quicker than another, which
    // THIS round's own artwork contradicts on screen: `.gate-near` is a
    // finished gate that passes five clients from the top of every 1.9s cycle,
    // while `.gate-far` sits at .18 opacity for the first 52% of a 7.6s cycle,
    // assembles from nine bolts on staggered delays, and starts passing three
    // clients 62% of the way in. That asymmetry is a true depiction -- Round
    // 5's own receipts reach the setup gate in ~3.6s against ~590s -- so the
    // denial was the defect and the animation was not.
    //
    // The second claimed no live run of a round was on record. Real bouts are
    // recorded now, so any surface still saying it is lying. Asserted across
    // the whole scene, not one element, because the element it used to sit in
    // no longer exists.
    expect(card).not.toHaveTextContent(/no corner here is drawn quicker/i)
    expect(card).not.toHaveTextContent(/no live run of this one is on record/i)
  })

  it('discloses the warm GCP start and timed pool switch on the selected fight card', async () => {
    const catalog = {
      ...FALLBACK_CATALOG,
      competitors: [{ id: 'alloydb_postgres', name: 'AlloyDB for PostgreSQL', short_name: 'AlloyDB', edition: 'GCP' }],
      rounds: FALLBACK_CATALOG.rounds.map((round) => ({ ...round, competitors: ['alloydb_postgres'] })),
    }
    vi.stubGlobal('fetch', vi.fn().mockResolvedValue(jsonResponse(catalog)))
    const user = userEvent.setup()
    render(<App />)

    await user.click(screen.getByRole('button', { name: /press start/i }))
    await user.click(await screen.findByRole('radio', { name: /alloydb/i }))
    await user.click(screen.getByRole('button', { name: /choose the lead voice/i }))
    await user.click(screen.getByRole('button', { name: /add supporting lenses/i }))
    await user.click(screen.getByRole('button', { name: /reveal the fight card/i }))
    await pickRound(user, 'survive_connection_spike')
    const disclosure = screen.getByText(/both databases start warm/i)
    expect(disclosure).toBeVisible()
    expect(disclosure).toHaveTextContent(/from arm.*Lakebase awake.*direct host.*untimed.*fixed 2 CU/i)
    expect(disclosure).toHaveTextContent(/bell starts AlloyDB’s pool switch.*10,000 held clients/i)
    expect(disclosure).toHaveTextContent(/separate probe to commit and close.*update to succeed.*instance settings to match/i)
    await pickRound(user, 'recover_deleted_order')
    expect(screen.queryByText(/both databases start warm/i)).not.toBeInTheDocument()
  })

  it('lets the operator select multiple customer priorities while keeping at least one', async () => {
    vi.stubGlobal('fetch', vi.fn().mockResolvedValue(jsonResponse(FALLBACK_CATALOG)))
    const user = userEvent.setup()
    render(<App />)

    await user.click(screen.getByRole('button', { name: /press start/i }))
    const cost = screen.getByRole('button', { name: /cost.*published rates now.*billed usage later/i })
    const simplicity = screen.getByRole('button', { name: /simplicity.*observed workflow and manual steps/i })
    const performance = screen.getByRole('button', { name: /performance.*elapsed workflow time to verified outcome/i })

    await user.click(cost)
    await user.click(simplicity)
    expect(cost).toHaveAttribute('aria-pressed', 'true')
    expect(simplicity).toHaveAttribute('aria-pressed', 'true')
    expect(performance).toHaveAttribute('aria-pressed', 'true')

    await user.click(performance)
    await user.click(simplicity)
    await user.click(cost)
    expect(cost).toHaveAttribute('aria-pressed', 'true')
  })

  it('derives override evidence, stop boundary, and reason from the selected round', async () => {
    window.history.replaceState({}, '', '/?review=1')
    vi.stubGlobal('fetch', vi.fn().mockRejectedValue(new Error('offline')))
    const user = userEvent.setup()
    render(<App />)

    await user.click(screen.getByRole('button', { name: /press start/i }))
    await user.click(screen.getByRole('button', { name: /choose the lead voice/i }))
    await user.click(screen.getByRole('radio', { name: /doctor drift/i }))
    await user.click(screen.getByRole('button', { name: /add supporting lenses/i }))
    await user.click(screen.getByRole('button', { name: /reveal the fight card/i }))
    expect(screen.getByText('Doctor Drift says:').parentElement).toHaveTextContent(/model output become usable by the application/i)
    await pickRound(user, 'recover_deleted_order')

    // Evidence and stop boundary are no longer printed on the fight card, so
    // they are pinned where they are decided. Both still ride the selection
    // into the arena and onto the receipt.
    const recoverRound = FALLBACK_CATALOG.rounds.find((round) => round.id === 'recover_deleted_order')!
    expect(metricForCorners(recoverRound, ['performance'])).toBe('Verified application RTO at the agreed RPO')
    expect(stopCondition('recover_deleted_order', 'aurora_serverless_v2')).toBe(
      'Each clock stops after the exact order reads from recovery and remains absent at the final source check.',
    )
    expect(screen.getByText('Doctor Drift says:').parentElement).toHaveTextContent(/this round: Recover this deleted order.*Data Scientist \/ ML lens/i)
    expect(screen.getByText('Doctor Drift says:').parentElement).not.toHaveTextContent(/model output become usable by the application/i)
  })

  describe('Back while Prepare is still working (AF-4a, AF-4b, AF-4c)', () => {
    async function reachCard(user: ReturnType<typeof userEvent.setup>) {
      await user.click(screen.getByRole('button', { name: /press start/i }))
      await user.click(screen.getByRole('button', { name: /choose the lead voice/i }))
      await user.click(screen.getByRole('button', { name: /add supporting lenses/i }))
      await user.click(screen.getByRole('button', { name: /reveal the fight card/i }))
      return screen.findByRole('button', { name: /prepare fight card/i })
    }

    function stubPrepare(create?: Promise<ReturnType<typeof jsonResponse>>) {
      const fetchMock = vi.fn().mockImplementation((input: string, init?: RequestInit) => {
        if (input === '/api/catalog') return Promise.resolve(jsonResponse(FALLBACK_CATALOG))
        if (input === '/api/sessions' && init?.method === 'POST') {
          return create ?? Promise.resolve(jsonResponse(session('draft')))
        }
        if (input.endsWith('/arm')) return Promise.resolve(jsonResponse(session('armed')))
        throw new Error(`Unexpected request: ${input}`)
      })
      vi.stubGlobal('fetch', fetchMock)
      vi.stubGlobal('EventSource', FakeEventSource)
      const calls = (pattern: (url: string, init?: RequestInit) => boolean) => (
        fetchMock.mock.calls.filter(([url, init]) => pattern(String(url), init))
      )
      return {
        creates: () => calls((url, init) => url === '/api/sessions' && init?.method === 'POST'),
        arms: () => calls((url) => url.endsWith('/arm')),
      }
    }

    function stubBetween(create?: Promise<unknown>) {
      const startedAt = '2026-08-17T00:00:00Z'
      const finished: DemoSession = {
        ...session('verified'),
        id: 'finished-1',
        remembered_result: 'LAKEBASE WINS BY 0.45s',
        cooldown: {
          mode: 'return_to_idle',
          state: 'ready',
          started_at: startedAt,
          failure: null,
          lanes: {
            lakebase: {
              id: 'lakebase', name: 'Lakebase', state: 'confirmed_zero',
              started_at: startedAt, confirmed_at: startedAt, elapsed_ms: 1_000,
              status: 'Control plane confirmed zero',
            },
            competitor: {
              id: 'competitor', name: 'Aurora Serverless v2', state: 'confirmed_zero',
              started_at: startedAt, confirmed_at: startedAt, elapsed_ms: 1_000,
              status: 'Control plane confirmed zero',
            },
          },
        },
      }
      window.sessionStorage.setItem('lakebase-anti-demo:active-session:v1', JSON.stringify({
        id: finished.id, stage: 'between', resumeStage: 'between',
      }))
      const fetchMock = vi.fn().mockImplementation((input: string, init?: RequestInit) => {
        if (input === '/api/catalog') return Promise.resolve(jsonResponse(FALLBACK_CATALOG))
        if (input === `/api/sessions/${finished.id}`) return Promise.resolve(jsonResponse(finished))
        if (input === '/api/sessions' && init?.method === 'POST') {
          return create ?? Promise.resolve(jsonResponse({ ...session('draft'), id: 'again-1' }))
        }
        if (input.endsWith('/arm')) {
          return Promise.resolve(jsonResponse({ ...session('armed'), id: 'again-1' }))
        }
        throw new Error(`Unexpected request: ${input}`)
      })
      vi.stubGlobal('fetch', fetchMock)
      vi.stubGlobal('EventSource', FakeEventSource)
      return fetchMock
    }

    function holdNextBoardRead() {
      const board = deferred<AllBoutStatus>()
      let hold = false
      vi.mocked(api.allBoutStatuses).mockImplementation(() => (
        hold ? board.promise : Promise.resolve(allReadyBoutBoard())
      ))
      return {
        arm: () => { hold = true },
        stop: () => { hold = false },
        release: () => board.resolve(allReadyBoutBoard()),
      }
    }

    async function settle() {
      for (let step = 0; step < 5; step += 1) {
        await act(async () => { await Promise.resolve() })
      }
    }

    it('browser Back during the click-time board read cancels Prepare (FE-4a)', async () => {
      const requests = stubPrepare()
      const board = holdNextBoardRead()
      const user = userEvent.setup()
      render(<App />)
      const prepare = await reachCard(user)
      board.arm()
      await user.click(prepare)
      act(() => window.history.back())
      await waitFor(() => expect(window.location.hash).toBe('#setup/lenses'))
      board.release()
      await settle()
      expect(requests.creates()).toHaveLength(0)
      expect(requests.arms()).toHaveLength(0)
      expect(window.location.hash).toBe('#setup/lenses')
      expect(screen.queryByRole('button', { name: /ring the bell/i })).not.toBeInTheDocument()
    })

    it('in-app Back during the click-time board read cancels Prepare (FE-4b1)', async () => {
      const requests = stubPrepare()
      const board = holdNextBoardRead()
      const user = userEvent.setup()
      render(<App />)
      const prepare = await reachCard(user)
      board.arm()
      await user.click(prepare)
      await user.click(screen.getByRole('button', { name: /^B · Back$/ }))
      board.release()
      await settle()
      expect(requests.creates()).toHaveLength(0)
      expect(requests.arms()).toHaveLength(0)
      expect(window.location.hash).toBe('#setup/lenses')
      expect(screen.queryByRole('button', { name: /ring the bell/i })).not.toBeInTheDocument()
    })

    it('in-app Back while the session is being created never arms it (FE-4b2)', async () => {
      const create = deferred<ReturnType<typeof jsonResponse>>()
      const requests = stubPrepare(create.promise)
      const user = userEvent.setup()
      render(<App />)
      await user.click(await reachCard(user))
      await waitFor(() => expect(requests.creates()).toHaveLength(1))
      await user.click(screen.getByRole('button', { name: /^B · Back$/ }))
      create.resolve(jsonResponse(session('draft')))
      await settle()
      expect(requests.arms()).toHaveLength(0)
      expect(window.location.hash).toBe('#setup/lenses')
      expect(screen.queryByRole('button', { name: /ring the bell/i })).not.toBeInTheDocument()
    })

    it('browser Back while the session is being created stays where Back went (FE-4c)', async () => {
      const create = deferred<ReturnType<typeof jsonResponse>>()
      const requests = stubPrepare(create.promise)
      const user = userEvent.setup()
      render(<App />)
      await user.click(await reachCard(user))
      await waitFor(() => expect(requests.creates()).toHaveLength(1))
      act(() => window.history.back())
      await waitFor(() => expect(window.location.hash).toBe('#setup/lenses'))
      create.resolve(jsonResponse(session('draft')))
      await settle()
      expect(requests.arms()).toHaveLength(0)
      expect(window.location.hash).toBe('#setup/lenses')
    })

    it('Prepare after Back then Forward runs while the abandoned read is still out', async () => {
      const requests = stubPrepare()
      const board = holdNextBoardRead()
      const user = userEvent.setup()
      render(<App />)
      const prepare = await reachCard(user)
      board.arm()
      await user.click(prepare)
      act(() => window.history.back())
      await waitFor(() => expect(window.location.hash).toBe('#setup/lenses'))
      act(() => window.history.forward())
      await waitFor(() => expect(window.location.hash).toBe('#setup/card'))
      board.stop()
      await user.click(await screen.findByRole('button', { name: /prepare fight card/i }))
      expect(await screen.findByRole('button', { name: /ring the bell/i })).toBeInTheDocument()
      expect(requests.creates()).toHaveLength(1)
      board.release()
      await settle()
      expect(requests.creates()).toHaveLength(1)
      expect(requests.arms()).toHaveLength(1)
    })

    it('a second click while Prepare is still working creates nothing more', async () => {
      const requests = stubPrepare()
      const board = holdNextBoardRead()
      const user = userEvent.setup()
      render(<App />)
      const prepare = await reachCard(user)
      board.arm()
      await user.click(prepare)
      fireEvent.click(prepare)
      board.release()
      expect(await screen.findByRole('button', { name: /ring the bell/i })).toBeInTheDocument()
      await settle()
      expect(requests.creates()).toHaveLength(1)
    })

    it('a second click while the session is being created creates nothing more', async () => {
      const create = deferred<ReturnType<typeof jsonResponse>>()
      const requests = stubPrepare(create.promise)
      const user = userEvent.setup()
      render(<App />)
      const prepare = await reachCard(user)
      fireEvent.click(prepare)
      await waitFor(() => expect(requests.creates()).toHaveLength(1))
      fireEvent.click(prepare)
      await settle()
      expect(requests.creates()).toHaveLength(1)
      create.resolve(jsonResponse(session('draft')))
      expect(await screen.findByRole('button', { name: /ring the bell/i })).toBeInTheDocument()
      expect(requests.creates()).toHaveLength(1)
    })

    async function abandonFirstArmThenPrepareAgain(
      firstArm: Promise<unknown>,
      firstRead?: Promise<unknown>,
    ) {
      let creates = 0
      const fetchMock = vi.fn().mockImplementation((input: string, init?: RequestInit) => {
        if (input === '/api/catalog') return Promise.resolve(jsonResponse(FALLBACK_CATALOG))
        if (input === '/api/sessions' && init?.method === 'POST') {
          creates += 1
          return Promise.resolve(jsonResponse({ ...session('draft'), id: `session-${creates}` }))
        }
        if (input === '/api/sessions/session-1/arm') return firstArm
        if (input === '/api/sessions/session-1' && firstRead) return firstRead
        if (input === '/api/sessions/session-2/arm') {
          return Promise.resolve(jsonResponse({ ...session('armed'), id: 'session-2' }))
        }
        throw new Error(`Unexpected request: ${input}`)
      })
      vi.stubGlobal('fetch', fetchMock)
      vi.stubGlobal('EventSource', FakeEventSource)
      const user = userEvent.setup()
      render(<App />)
      fireEvent.click(await reachCard(user))
      await waitFor(() => expect(fetchMock).toHaveBeenCalledWith(
        '/api/sessions/session-1/arm',
        expect.objectContaining({ method: 'POST' }),
      ))
      act(() => window.history.back())
      await waitFor(() => expect(window.location.hash).toBe('#setup/card'))
      fireEvent.click(await screen.findByRole('button', { name: /prepare fight card/i }))
      expect(await screen.findByRole('button', { name: /ring the bell/i })).toBeInTheDocument()
      expect(activeSessionId()).toBe('session-2')
    }

    function activeSessionId() {
      const pointer = window.sessionStorage.getItem('lakebase-anti-demo:active-session:v1')
      return pointer === null ? null : JSON.parse(pointer).id
    }

    it('an abandoned Prepare whose arm answers late leaves the newer card alone', async () => {
      const firstArm = deferred<ReturnType<typeof jsonResponse>>()
      await abandonFirstArmThenPrepareAgain(firstArm.promise)
      firstArm.resolve(jsonResponse({ ...session('armed'), id: 'session-1' }))
      await settle()
      expect(activeSessionId()).toBe('session-2')
      expect(screen.getByRole('button', { name: /ring the bell/i })).toBeInTheDocument()
    })

    it('an abandoned Prepare refused late as Round 5 leaves the newer card alone', async () => {
      const firstArm = deferred<unknown>()
      await abandonFirstArmThenPrepareAgain(firstArm.promise)
      firstArm.resolve({
        ok: false,
        status: 409,
        statusText: 'Conflict',
        json: async () => ({ detail: 'ROUND 5 NOT STARTABLE · STAGE REWARMING' }),
      })
      await settle()
      expect(activeSessionId()).toBe('session-2')
      expect(screen.getByRole('button', { name: /ring the bell/i })).toBeInTheDocument()
    })

    it('a create refused late as Round 5 after Prepare again leaves the newer card alone', async () => {
      const firstCreate = deferred<unknown>()
      let creates = 0
      const fetchMock = vi.fn().mockImplementation((input: string, init?: RequestInit) => {
        if (input === '/api/catalog') return Promise.resolve(jsonResponse(FALLBACK_CATALOG))
        if (input === '/api/sessions' && init?.method === 'POST') {
          creates += 1
          return creates === 1
            ? firstCreate.promise
            : Promise.resolve(jsonResponse({ ...session('draft'), id: 'session-2' }))
        }
        if (input === '/api/sessions/session-2/arm') {
          return Promise.resolve(jsonResponse({ ...session('armed'), id: 'session-2' }))
        }
        throw new Error(`Unexpected request: ${input}`)
      })
      vi.stubGlobal('fetch', fetchMock)
      vi.stubGlobal('EventSource', FakeEventSource)
      const user = userEvent.setup()
      render(<App />)
      fireEvent.click(await reachCard(user))
      await waitFor(() => expect(creates).toBe(1))
      act(() => window.history.back())
      await waitFor(() => expect(window.location.hash).not.toBe('#setup/card'))
      act(() => window.history.forward())
      await waitFor(() => expect(window.location.hash).toBe('#setup/card'))
      fireEvent.click(await screen.findByRole('button', { name: /prepare fight card/i }))
      expect(await screen.findByRole('button', { name: /ring the bell/i })).toBeInTheDocument()
      expect(activeSessionId()).toBe('session-2')
      firstCreate.resolve({
        ok: false,
        status: 409,
        statusText: 'Conflict',
        json: async () => ({ detail: 'ROUND 5 NOT STARTABLE · STAGE REWARMING' }),
      })
      await settle()
      expect(activeSessionId()).toBe('session-2')
      expect(screen.getByRole('button', { name: /ring the bell/i })).toBeInTheDocument()
    })

    it('a stale lost-arm read does not erase the armed snapshot the stream delivered', async () => {
      const read = deferred<ReturnType<typeof jsonResponse>>()
      const fetchMock = vi.fn().mockImplementation((input: string, init?: RequestInit) => {
        if (input === '/api/catalog') return Promise.resolve(jsonResponse(FALLBACK_CATALOG))
        if (input === '/api/sessions' && init?.method === 'POST') {
          return Promise.resolve(jsonResponse(session('draft')))
        }
        if (input.endsWith('/arm')) return Promise.reject(new TypeError('connection reset'))
        if (input === `/api/sessions/${session('draft').id}`) return read.promise
        throw new Error(`Unexpected request: ${input}`)
      })
      vi.stubGlobal('fetch', fetchMock)
      vi.stubGlobal('EventSource', FakeEventSource)
      const user = userEvent.setup()
      render(<App />)
      fireEvent.click(await reachCard(user))
      await waitFor(() => expect(fetchMock).toHaveBeenCalledWith(
        `/api/sessions/${session('draft').id}`,
        expect.anything(),
      ))
      const armed = { ...session('armed'), updated_at: '2099-01-01T00:00:02Z' }
      act(() => FakeEventSource.instances.at(-1)!.emit({
        sequence: 1,
        event: 'armed',
        occurred_at: armed.updated_at,
        payload: { state: 'armed', evidence: {}, session: armed },
      }))
      expect(await screen.findByRole('button', { name: /ring the bell/i })).toBeInTheDocument()
      read.resolve(jsonResponse(session('draft')))
      await settle()
      expect(window.location.hash).toBe('#ready')
      expect(screen.getByRole('button', { name: /ring the bell/i })).toBeInTheDocument()
    })

    it('an abandoned Round 5 refusal reports nothing on the newer card', async () => {
      const board = deferred<ReturnType<typeof allReadyBoutBoard>>()
      let holdNextBoard = false
      let boardHeld = false
      vi.mocked(api.allBoutStatuses).mockImplementation(() => {
        if (!holdNextBoard) return Promise.resolve(allReadyBoutBoard())
        holdNextBoard = false
        boardHeld = true
        return board.promise
      })
      let creates = 0
      const fetchMock = vi.fn().mockImplementation((input: string, init?: RequestInit) => {
        if (input === '/api/catalog') return Promise.resolve(jsonResponse(FALLBACK_CATALOG))
        if (input === '/api/sessions' && init?.method === 'POST') {
          creates += 1
          return Promise.resolve(jsonResponse({ ...session('draft'), id: `session-${creates}` }))
        }
        if (input === '/api/sessions/session-1/arm') {
          holdNextBoard = true
          return Promise.resolve({
            ok: false,
            status: 409,
            statusText: 'Conflict',
            json: async () => ({ detail: 'ROUND 5 NOT STARTABLE · STAGE REWARMING' }),
          })
        }
        if (input === '/api/sessions/session-2/arm') {
          return Promise.resolve(jsonResponse({ ...session('armed'), id: 'session-2' }))
        }
        throw new Error(`Unexpected request: ${input}`)
      })
      vi.stubGlobal('fetch', fetchMock)
      vi.stubGlobal('EventSource', FakeEventSource)
      const user = userEvent.setup()
      render(<App />)
      fireEvent.click(await reachCard(user))
      await waitFor(() => expect(boardHeld).toBe(true))
      await waitFor(() => expect(window.location.hash).toBe('#setup/card'))
      const popped = new Promise<void>((resolve) => {
        window.addEventListener('popstate', () => resolve(), { once: true })
      })
      await act(async () => {
        window.history.back()
        await popped
      })
      fireEvent.click(await screen.findByRole('button', { name: /prepare fight card/i }))
      expect(await screen.findByRole('button', { name: /ring the bell/i })).toBeInTheDocument()
      board.resolve(allReadyBoutBoard())
      await settle()
      expect(screen.queryByRole('alert')).not.toBeInTheDocument()
      expect(screen.getByRole('button', { name: /ring the bell/i })).toBeInTheDocument()
    })

    it('a lost arm whose reconciliation fails after Prepare again leaves the newer card alone', async () => {
      const firstRead = deferred<unknown>()
      let arms = 0
      let creates = 0
      const fetchMock = vi.fn().mockImplementation((input: string, init?: RequestInit) => {
        if (input === '/api/catalog') return Promise.resolve(jsonResponse(FALLBACK_CATALOG))
        if (input === '/api/sessions' && init?.method === 'POST') {
          creates += 1
          return Promise.resolve(jsonResponse({ ...session('draft'), id: `session-${creates}` }))
        }
        if (input === '/api/sessions/session-1/arm') {
          arms += 1
          return Promise.reject(new TypeError('connection reset'))
        }
        if (input === '/api/sessions/session-1') return firstRead.promise
        if (input === '/api/sessions/session-2/arm') {
          return Promise.resolve(jsonResponse({ ...session('armed'), id: 'session-2' }))
        }
        throw new Error(`Unexpected request: ${input}`)
      })
      vi.stubGlobal('fetch', fetchMock)
      vi.stubGlobal('EventSource', FakeEventSource)
      const user = userEvent.setup()
      render(<App />)
      fireEvent.click(await reachCard(user))
      await waitFor(() => expect(fetchMock).toHaveBeenCalledWith('/api/sessions/session-1', expect.anything()))
      expect(arms).toBe(1)
      act(() => window.history.back())
      await waitFor(() => expect(window.location.hash).toBe('#setup/card'))
      fireEvent.click(await screen.findByRole('button', { name: /prepare fight card/i }))
      expect(await screen.findByRole('button', { name: /ring the bell/i })).toBeInTheDocument()
      firstRead.reject(new TypeError('still offline'))
      await settle()
      expect(activeSessionId()).toBe('session-2')
      expect(screen.getByRole('button', { name: /ring the bell/i })).toBeInTheDocument()
    })

    it('Back then Forward to the same Matchup while it arms still reaches the bell', async () => {
      const arm = deferred<ReturnType<typeof jsonResponse>>()
      const fetchMock = vi.fn().mockImplementation((input: string, init?: RequestInit) => {
        if (input === '/api/catalog') return Promise.resolve(jsonResponse(FALLBACK_CATALOG))
        if (input === '/api/sessions' && init?.method === 'POST') {
          return Promise.resolve(jsonResponse(session('draft')))
        }
        if (input.endsWith('/arm')) return arm.promise
        throw new Error(`Unexpected request: ${input}`)
      })
      vi.stubGlobal('fetch', fetchMock)
      vi.stubGlobal('EventSource', FakeEventSource)
      const user = userEvent.setup()
      render(<App />)
      fireEvent.click(await reachCard(user))
      await waitFor(() => expect(fetchMock).toHaveBeenCalledWith(
        expect.stringMatching(/\/arm$/),
        expect.objectContaining({ method: 'POST' }),
      ))
      act(() => window.history.back())
      await waitFor(() => expect(window.location.hash).toBe('#setup/card'))
      act(() => window.history.forward())
      await waitFor(() => expect(window.location.hash).toMatch(/^#matchup/))
      arm.resolve(jsonResponse(session('armed')))
      expect(await screen.findByRole('button', { name: /ring the bell/i })).toBeInTheDocument()
    })

    it('keeps the armed session opponent after editing the next card during Back/Forward', async () => {
      const arm = deferred<ReturnType<typeof jsonResponse>>()
      const fetchMock = vi.fn().mockImplementation((input: string, init?: RequestInit) => {
        if (input === '/api/catalog') return Promise.resolve(jsonResponse(FALLBACK_CATALOG))
        if (input === '/api/sessions' && init?.method === 'POST') {
          return Promise.resolve(jsonResponse(session('draft')))
        }
        if (input.endsWith('/arm')) return arm.promise
        throw new Error(`Unexpected request: ${input}`)
      })
      vi.stubGlobal('fetch', fetchMock)
      vi.stubGlobal('EventSource', FakeEventSource)
      const user = userEvent.setup()
      render(<App />)
      fireEvent.click(await reachCard(user))
      await waitFor(() => expect(fetchMock).toHaveBeenCalledWith(
        expect.stringMatching(/\/arm$/),
        expect.objectContaining({ method: 'POST' }),
      ))
      act(() => window.history.back())
      await waitFor(() => expect(window.location.hash).toBe('#setup/card'))
      fireEvent.click(screen.getByRole('button', { name: /next opponent/i }))
      act(() => window.history.forward())
      await waitFor(() => expect(window.location.hash).toMatch(/^#matchup/))
      expect(document.querySelector('.matchup-lockup')).toHaveTextContent(/aurora serverless v2/i)
      expect(document.querySelector('.matchup-lockup')).not.toHaveTextContent(/rds postgresql/i)
      arm.resolve(jsonResponse(session('armed')))
      expect(await screen.findByRole('button', { name: /ring the bell/i })).toBeInTheDocument()
      expect(document.querySelector('.ready-match')).toHaveTextContent(/aurora serverless v2/i)
      expect(document.querySelector('.ready-match')).not.toHaveTextContent(/rds postgresql/i)
      act(() => FakeEventSource.instances.at(-1)!.emit({
        sequence: 10,
        event: 'run_started',
        occurred_at: '2026-08-17T00:00:01Z',
        payload: {
          state: 'running',
          lanes: ['lakebase', 'competitor'],
          session: session('running'),
        },
      }))
      const opponentLane = await screen.findByLabelText(/aurora serverless v2 result/i)
      expect(opponentLane).toHaveTextContent('AUR')
      expect(opponentLane).not.toHaveTextContent('RDS')
    })

    it('keeps the armed session personas after editing lenses during Back/Forward', async () => {
      const arm = deferred<ReturnType<typeof jsonResponse>>()
      const dba = FALLBACK_CATALOG.personas.find((persona) => persona.id === 'dba')!
      const sessionWithLens = (state: DemoSession['state']): DemoSession => ({
        ...session(state),
        secondary_personas: [dba],
      })
      const fetchMock = vi.fn().mockImplementation((input: string, init?: RequestInit) => {
        if (input === '/api/catalog') return Promise.resolve(jsonResponse(FALLBACK_CATALOG))
        if (input === '/api/sessions' && init?.method === 'POST') {
          return Promise.resolve(jsonResponse(sessionWithLens('draft')))
        }
        if (input.endsWith('/arm')) return arm.promise
        throw new Error(`Unexpected request: ${input}`)
      })
      vi.stubGlobal('fetch', fetchMock)
      vi.stubGlobal('EventSource', FakeEventSource)
      const user = userEvent.setup()
      render(<App />)
      fireEvent.click(await reachCard(user))
      await waitFor(() => expect(fetchMock).toHaveBeenCalledWith(
        expect.stringMatching(/\/arm$/),
        expect.objectContaining({ method: 'POST' }),
      ))
      act(() => window.history.back())
      await waitFor(() => expect(window.location.hash).toBe('#setup/card'))
      act(() => window.history.back())
      await screen.findByRole('heading', { name: /add up to two lenses/i })
      await user.click(screen.getByRole('button', { name: /backfill bill/i }))
      act(() => window.history.forward())
      await waitFor(() => expect(window.location.hash).toBe('#setup/card'))
      act(() => window.history.forward())
      await waitFor(() => expect(window.location.hash).toMatch(/^#matchup/))
      expect(screen.getByAltText('Primary: SRE')).toBeInTheDocument()
      expect(screen.getByAltText('Secondary: DBA')).toBeInTheDocument()
      expect(screen.queryByAltText('Secondary: Data Engineer')).not.toBeInTheDocument()
      arm.resolve(jsonResponse(sessionWithLens('armed')))
      expect(await screen.findByRole('button', { name: /ring the bell/i })).toBeInTheDocument()
      expect(document.querySelector('.ready-ringside')).toHaveTextContent(/Leads · SRE/i)
      expect(document.querySelector('.ready-ringside')).toHaveTextContent(/Lens · DBA/i)
      expect(document.body).not.toHaveTextContent(/Lens · Data Engineer/i)
    })

    it('Next round during a Ring again board read abandons the old Prepare', async () => {
      const fetchMock = stubBetween()
      const user = userEvent.setup()
      render(<App />)
      const again = await screen.findByRole('button', { name: /ring again/i })
      await waitFor(() => expect(again).toBeEnabled())
      const board = deferred<AllBoutStatus>()
      vi.mocked(api.allBoutStatuses).mockImplementation(() => board.promise)
      await user.click(again)
      await user.click(screen.getByRole('button', { name: /B · Next round/i }))
      await waitFor(() => expect(window.location.hash).toBe('#setup/card'))
      board.resolve(allReadyBoutBoard())
      await settle()
      expect(fetchMock).not.toHaveBeenCalledWith(
        '/api/sessions',
        expect.objectContaining({ method: 'POST' }),
      )
      expect(window.location.hash).toBe('#setup/card')
    })

    it('Scorecard during a Ring again create does not arm the abandoned card', async () => {
      const create = deferred<unknown>()
      const fetchMock = stubBetween(create.promise)
      const user = userEvent.setup()
      render(<App />)
      const again = await screen.findByRole('button', { name: /ring again/i })
      await waitFor(() => expect(again).toBeEnabled())
      await user.click(again)
      await waitFor(() => expect(fetchMock).toHaveBeenCalledWith(
        '/api/sessions',
        expect.objectContaining({ method: 'POST' }),
      ))
      await user.click(screen.getByRole('button', { name: /Select · Scorecard/i }))
      await waitFor(() => expect(window.location.hash).toBe('#scorecard'))
      create.resolve(jsonResponse({ ...session('draft'), id: 'again-1' }))
      await settle()
      expect(fetchMock.mock.calls.some(([input]) => String(input).endsWith('/arm'))).toBe(false)
      expect(window.location.hash).toBe('#scorecard')
    })

    it('a Round 5 refusal after Back then Forward to the same Matchup still explains itself', async () => {
      const arm = deferred<unknown>()
      const fetchMock = vi.fn().mockImplementation((input: string, init?: RequestInit) => {
        if (input === '/api/catalog') return Promise.resolve(jsonResponse(FALLBACK_CATALOG))
        if (input === '/api/sessions' && init?.method === 'POST') {
          return Promise.resolve(jsonResponse(session('draft')))
        }
        if (input.endsWith('/arm')) return arm.promise
        throw new Error(`Unexpected request: ${input}`)
      })
      vi.stubGlobal('fetch', fetchMock)
      vi.stubGlobal('EventSource', FakeEventSource)
      const user = userEvent.setup()
      render(<App />)
      fireEvent.click(await reachCard(user))
      await waitFor(() => expect(fetchMock).toHaveBeenCalledWith(
        expect.stringMatching(/\/arm$/),
        expect.objectContaining({ method: 'POST' }),
      ))
      act(() => window.history.back())
      await waitFor(() => expect(window.location.hash).toBe('#setup/card'))
      act(() => window.history.forward())
      await waitFor(() => expect(window.location.hash).toMatch(/^#matchup/))
      vi.mocked(api.allBoutStatuses).mockResolvedValue(allReadyBoutBoard(Object.fromEntries(
        FALLBACK_CATALOG.rounds.map((round) => [
          round.id,
          { state: 'temporarily_unavailable', can_start: false },
        ]),
      )))
      arm.resolve({
        ok: false,
        status: 409,
        statusText: 'Conflict',
        json: async () => ({ detail: 'ROUND 5 NOT STARTABLE · STAGE REWARMING' }),
      })
      await waitFor(() => expect(window.location.hash).toBe('#setup/card'))
      expect(await screen.findByRole('alert')).toHaveTextContent(/round 5 is resetting/i)
    })

    it('a Round 5 refusal after Back then Forward whose board read fails still explains itself', async () => {
      const arm = deferred<unknown>()
      const fetchMock = vi.fn().mockImplementation((input: string, init?: RequestInit) => {
        if (input === '/api/catalog') return Promise.resolve(jsonResponse(FALLBACK_CATALOG))
        if (input === '/api/sessions' && init?.method === 'POST') {
          return Promise.resolve(jsonResponse(session('draft')))
        }
        if (input.endsWith('/arm')) return arm.promise
        throw new Error(`Unexpected request: ${input}`)
      })
      vi.stubGlobal('fetch', fetchMock)
      vi.stubGlobal('EventSource', FakeEventSource)
      const user = userEvent.setup()
      render(<App />)
      fireEvent.click(await reachCard(user))
      await waitFor(() => expect(fetchMock).toHaveBeenCalledWith(
        expect.stringMatching(/\/arm$/),
        expect.objectContaining({ method: 'POST' }),
      ))
      act(() => window.history.back())
      await waitFor(() => expect(window.location.hash).toBe('#setup/card'))
      act(() => window.history.forward())
      await waitFor(() => expect(window.location.hash).toMatch(/^#matchup/))
      vi.mocked(api.allBoutStatuses).mockRejectedValue(new Error('board unreachable'))
      arm.resolve({
        ok: false,
        status: 409,
        statusText: 'Conflict',
        json: async () => ({ detail: 'ROUND 5 NOT STARTABLE · STAGE REWARMING' }),
      })
      await waitFor(() => expect(window.location.hash).toBe('#setup/card'))
      expect(await screen.findByRole('alert')).toHaveTextContent(/round 5 is resetting/i)
    })

    it('a Round 5 refusal whose board read lands after another round is chosen stays quiet', async () => {
      const arm = deferred<unknown>()
      const fetchMock = vi.fn().mockImplementation((input: string, init?: RequestInit) => {
        if (input === '/api/catalog') return Promise.resolve(jsonResponse(FALLBACK_CATALOG))
        if (input === '/api/sessions' && init?.method === 'POST') {
          return Promise.resolve(jsonResponse(session('draft')))
        }
        if (input.endsWith('/arm')) return arm.promise
        throw new Error(`Unexpected request: ${input}`)
      })
      vi.stubGlobal('fetch', fetchMock)
      vi.stubGlobal('EventSource', FakeEventSource)
      const user = userEvent.setup()
      render(<App />)
      fireEvent.click(await reachCard(user))
      await waitFor(() => expect(fetchMock).toHaveBeenCalledWith(
        expect.stringMatching(/\/arm$/),
        expect.objectContaining({ method: 'POST' }),
      ))
      const board = deferred<AllBoutStatus>()
      vi.mocked(api.allBoutStatuses).mockImplementation(() => board.promise)
      arm.resolve({
        ok: false,
        status: 409,
        statusText: 'Conflict',
        json: async () => ({ detail: 'ROUND 5 NOT STARTABLE · STAGE REWARMING' }),
      })
      await waitFor(() => expect(window.location.hash).toBe('#setup/card'))
      fireEvent.click(await screen.findByRole('button', { name: /^Round 2 ·/i }))
      board.reject(new Error('board unreachable'))
      await settle()
      expect(screen.queryByRole('alert')).not.toBeInTheDocument()
    })

    it('a Round 5 refusal whose successful board read lands after another round stays quiet', async () => {
      const arm = deferred<unknown>()
      const fetchMock = vi.fn().mockImplementation((input: string, init?: RequestInit) => {
        if (input === '/api/catalog') return Promise.resolve(jsonResponse(FALLBACK_CATALOG))
        if (input === '/api/sessions' && init?.method === 'POST') {
          return Promise.resolve(jsonResponse(session('draft')))
        }
        if (input.endsWith('/arm')) return arm.promise
        throw new Error(`Unexpected request: ${input}`)
      })
      vi.stubGlobal('fetch', fetchMock)
      vi.stubGlobal('EventSource', FakeEventSource)
      const user = userEvent.setup()
      render(<App />)
      await user.click(await reachCard(user))
      await waitFor(() => expect(fetchMock).toHaveBeenCalledWith(
        expect.stringMatching(/\/arm$/),
        expect.objectContaining({ method: 'POST' }),
      ))
      const board = deferred<AllBoutStatus>()
      vi.mocked(api.allBoutStatuses).mockImplementation(() => board.promise)
      arm.resolve({
        ok: false,
        status: 409,
        statusText: 'Conflict',
        json: async () => ({ detail: 'ROUND 5 NOT STARTABLE · STAGE REWARMING' }),
      })
      await waitFor(() => expect(window.location.hash).toBe('#setup/card'))
      fireEvent.click(await screen.findByRole('button', { name: /^Round 2 ·/i }))
      board.resolve(allReadyBoutBoard({
        wake_idle_app: {
          state: 'temporarily_unavailable',
          can_start: false,
          detail: 'Old round is still resetting',
        },
      }))
      await settle()
      expect(screen.queryByRole('alert')).not.toBeInTheDocument()
    })

    it('a Round 5 refusal stays explained when its selected tile is clicked again', async () => {
      const arm = deferred<unknown>()
      const fetchMock = vi.fn().mockImplementation((input: string, init?: RequestInit) => {
        if (input === '/api/catalog') return Promise.resolve(jsonResponse(FALLBACK_CATALOG))
        if (input === '/api/sessions' && init?.method === 'POST') {
          return Promise.resolve(jsonResponse(session('draft')))
        }
        if (input.endsWith('/arm')) return arm.promise
        throw new Error(`Unexpected request: ${input}`)
      })
      vi.stubGlobal('fetch', fetchMock)
      vi.stubGlobal('EventSource', FakeEventSource)
      const user = userEvent.setup()
      render(<App />)
      await user.click(await reachCard(user))
      await waitFor(() => expect(fetchMock).toHaveBeenCalledWith(
        expect.stringMatching(/\/arm$/),
        expect.objectContaining({ method: 'POST' }),
      ))
      const board = deferred<AllBoutStatus>()
      vi.mocked(api.allBoutStatuses).mockImplementation(() => board.promise)
      arm.resolve({
        ok: false,
        status: 409,
        statusText: 'Conflict',
        json: async () => ({ detail: 'ROUND 5 NOT STARTABLE · STAGE REWARMING' }),
      })
      await waitFor(() => expect(window.location.hash).toBe('#setup/card'))
      fireEvent.click(await screen.findByRole('button', { name: /^Round 1 ·/i }))
      board.reject(new Error('board unreachable'))
      await settle()
      expect(screen.getByRole('alert')).toHaveTextContent(/round 5 is resetting/i)
    })

    it('a create refused as Round 5 while an armed card is still the session leaves that card', async () => {
      let creates = 0
      const fetchMock = vi.fn().mockImplementation((input: string, init?: RequestInit) => {
        if (input === '/api/catalog') return Promise.resolve(jsonResponse(FALLBACK_CATALOG))
        if (input === '/api/sessions' && init?.method === 'POST') {
          creates += 1
          if (creates === 1) return Promise.resolve(jsonResponse(session('draft')))
          return Promise.resolve({
            ok: false,
            status: 409,
            statusText: 'Conflict',
            json: async () => ({ detail: 'ROUND 5 NOT STARTABLE · STAGE REWARMING' }),
          })
        }
        if (input.endsWith('/arm')) return Promise.resolve(jsonResponse(session('armed')))
        throw new Error(`Unexpected request: ${input}`)
      })
      vi.stubGlobal('fetch', fetchMock)
      vi.stubGlobal('EventSource', FakeEventSource)
      const user = userEvent.setup()
      render(<App />)
      fireEvent.click(await reachCard(user))
      expect(await screen.findByRole('button', { name: /ring the bell/i })).toBeInTheDocument()
      const popped = new Promise<void>((resolve) => {
        window.addEventListener('popstate', () => resolve(), { once: true })
      })
      await act(async () => {
        window.history.back()
        await popped
      })
      await waitFor(() => expect(window.location.hash).toBe('#setup/card'))
      fireEvent.click(await screen.findByRole('button', { name: /prepare fight card/i }))
      await waitFor(() => expect(creates).toBe(2))
      await settle()
      act(() => window.history.forward())
      expect(await screen.findByRole('button', { name: /ring the bell/i })).toBeInTheDocument()
      expect(window.location.hash).toBe('#ready')
    })

    it('Choose another round revokes Forward\'s claim on Matchup while the cancel is out', async () => {
      const arm = deferred<ReturnType<typeof jsonResponse>>()
      const cancel = deferred<ReturnType<typeof jsonResponse>>()
      const fetchMock = vi.fn().mockImplementation((input: string, init?: RequestInit) => {
        if (input === '/api/catalog') return Promise.resolve(jsonResponse(FALLBACK_CATALOG))
        if (input === '/api/sessions' && init?.method === 'POST') {
          return Promise.resolve(jsonResponse(session('draft')))
        }
        if (input.endsWith('/arm')) return arm.promise
        if (input.endsWith('/cancel-arm')) return cancel.promise
        throw new Error(`Unexpected request: ${input}`)
      })
      vi.stubGlobal('fetch', fetchMock)
      vi.stubGlobal('EventSource', FakeEventSource)
      const user = userEvent.setup()
      render(<App />)
      fireEvent.click(await reachCard(user))
      await waitFor(() => expect(fetchMock).toHaveBeenCalledWith(
        expect.stringMatching(/\/arm$/),
        expect.objectContaining({ method: 'POST' }),
      ))
      act(() => window.history.back())
      await waitFor(() => expect(window.location.hash).toBe('#setup/card'))
      act(() => window.history.forward())
      await waitFor(() => expect(window.location.hash).toMatch(/^#matchup/))
      act(() => FakeEventSource.instances.at(-1)!.emit({
        sequence: 1,
        event: 'arm_started',
        occurred_at: '2099-01-01T00:00:01Z',
        payload: { state: 'checking' },
      }))
      fireEvent.click(await screen.findByRole('button', { name: /choose another round/i }))
      await waitFor(() => expect(fetchMock).toHaveBeenCalledWith(
        '/api/sessions/session-1/cancel-arm',
        expect.objectContaining({ method: 'POST' }),
      ))
      arm.resolve(jsonResponse({ ...session('armed'), updated_at: '2099-01-01T00:00:02Z' }))
      await settle()
      expect(window.location.hash).toMatch(/^#matchup/)
    })

    it('a later Forward does not hand Matchup back to a Prepare abandoned by Choose another round', async () => {
      const arm = deferred<ReturnType<typeof jsonResponse>>()
      const cancel = deferred<ReturnType<typeof jsonResponse>>()
      const fetchMock = vi.fn().mockImplementation((input: string, init?: RequestInit) => {
        if (input === '/api/catalog') return Promise.resolve(jsonResponse(FALLBACK_CATALOG))
        if (input === '/api/sessions' && init?.method === 'POST') {
          return Promise.resolve(jsonResponse(session('draft')))
        }
        if (input.endsWith('/arm')) return arm.promise
        if (input.endsWith('/cancel-arm')) return cancel.promise
        throw new Error(`Unexpected request: ${input}`)
      })
      vi.stubGlobal('fetch', fetchMock)
      vi.stubGlobal('EventSource', FakeEventSource)
      const user = userEvent.setup()
      render(<App />)
      fireEvent.click(await reachCard(user))
      await waitFor(() => expect(fetchMock).toHaveBeenCalledWith(
        expect.stringMatching(/\/arm$/),
        expect.objectContaining({ method: 'POST' }),
      ))
      act(() => window.history.back())
      await waitFor(() => expect(window.location.hash).toBe('#setup/card'))
      act(() => window.history.forward())
      await waitFor(() => expect(window.location.hash).toMatch(/^#matchup/))
      act(() => FakeEventSource.instances.at(-1)!.emit({
        sequence: 1,
        event: 'arm_started',
        occurred_at: '2099-01-01T00:00:01Z',
        payload: { state: 'checking' },
      }))
      fireEvent.click(await screen.findByRole('button', { name: /choose another round/i }))
      await waitFor(() => expect(fetchMock).toHaveBeenCalledWith(
        '/api/sessions/session-1/cancel-arm',
        expect.objectContaining({ method: 'POST' }),
      ))
      act(() => window.history.back())
      await waitFor(() => expect(window.location.hash).toBe('#setup/card'))
      act(() => window.history.forward())
      await waitFor(() => expect(window.location.hash).toMatch(/^#matchup/))
      arm.resolve(jsonResponse({ ...session('armed'), updated_at: '2099-01-01T00:00:02Z' }))
      await settle()
      expect(window.location.hash).toMatch(/^#matchup/)
    })

    it('a re-entered Prepare whose session the stream has failed does not resume', async () => {
      const arm = deferred<ReturnType<typeof jsonResponse>>()
      const fetchMock = vi.fn().mockImplementation((input: string, init?: RequestInit) => {
        if (input === '/api/catalog') return Promise.resolve(jsonResponse(FALLBACK_CATALOG))
        if (input === '/api/sessions' && init?.method === 'POST') {
          return Promise.resolve(jsonResponse(session('draft')))
        }
        if (input.endsWith('/arm')) return arm.promise
        throw new Error(`Unexpected request: ${input}`)
      })
      vi.stubGlobal('fetch', fetchMock)
      vi.stubGlobal('EventSource', FakeEventSource)
      const user = userEvent.setup()
      render(<App />)
      fireEvent.click(await reachCard(user))
      await waitFor(() => expect(fetchMock).toHaveBeenCalledWith(
        expect.stringMatching(/\/arm$/),
        expect.objectContaining({ method: 'POST' }),
      ))
      act(() => window.history.back())
      await waitFor(() => expect(window.location.hash).toBe('#setup/card'))
      act(() => window.history.forward())
      await waitFor(() => expect(window.location.hash).toMatch(/^#matchup/))
      const failed = {
        ...session('failed'),
        updated_at: '2099-01-01T00:00:01Z',
        failure: 'Start-state check failed.',
      }
      act(() => FakeEventSource.instances.at(-1)!.emit({
        sequence: 1,
        event: 'session_failed',
        occurred_at: failed.updated_at,
        payload: { state: 'failed', message: 'Start-state check failed.', session: failed },
      }))
      await waitFor(() => expect(window.location.hash).toBe('#setup/card'))
      arm.resolve(jsonResponse({ ...session('armed'), updated_at: '2099-01-01T00:00:02Z' }))
      await settle()
      expect(window.location.hash).toBe('#setup/card')
      expect(screen.queryByRole('button', { name: /ring the bell/i })).not.toBeInTheDocument()
    })

    it('an uninterrupted Prepare reaches the bell under StrictMode', async () => {
      const requests = stubPrepare()
      const user = userEvent.setup()
      render(<StrictMode><App /></StrictMode>)
      fireEvent.click(await reachCard(user))
      expect(await screen.findByRole('button', { name: /ring the bell/i })).toBeInTheDocument()
      expect(requests.arms()).toHaveLength(1)
    })

    it('a create answering after the app unmounts changes no history', async () => {
      const create = deferred<ReturnType<typeof jsonResponse>>()
      const requests = stubPrepare(create.promise)
      const user = userEvent.setup()
      const view = render(<App />)
      fireEvent.click(await reachCard(user))
      await waitFor(() => expect(requests.creates()).toHaveLength(1))
      const hash = window.location.hash
      const depth = window.history.length
      view.unmount()
      create.resolve(jsonResponse(session('draft')))
      await act(async () => { for (let step = 0; step < 5; step += 1) await Promise.resolve() })
      expect(window.location.hash).toBe(hash)
      expect(window.history.length).toBe(depth)
      expect(requests.arms()).toHaveLength(0)
    })

    it('an arm answering after the app unmounts changes no history', async () => {
      const arm = deferred<ReturnType<typeof jsonResponse>>()
      const fetchMock = vi.fn().mockImplementation((input: string, init?: RequestInit) => {
        if (input === '/api/catalog') return Promise.resolve(jsonResponse(FALLBACK_CATALOG))
        if (input === '/api/sessions' && init?.method === 'POST') {
          return Promise.resolve(jsonResponse(session('draft')))
        }
        if (input.endsWith('/arm')) return arm.promise
        throw new Error(`Unexpected request: ${input}`)
      })
      vi.stubGlobal('fetch', fetchMock)
      vi.stubGlobal('EventSource', FakeEventSource)
      const user = userEvent.setup()
      const view = render(<App />)
      fireEvent.click(await reachCard(user))
      await waitFor(() => expect(fetchMock).toHaveBeenCalledWith(
        expect.stringMatching(/\/arm$/),
        expect.objectContaining({ method: 'POST' }),
      ))
      const hash = window.location.hash
      const depth = window.history.length
      view.unmount()
      arm.resolve(jsonResponse(session('armed')))
      await settle()
      expect(window.location.hash).toBe(hash)
      expect(window.history.length).toBe(depth)
    })

    it('an uninterrupted Prepare still lands on the bell', async () => {
      const requests = stubPrepare()
      const user = userEvent.setup()
      render(<App />)
      await user.click(await reachCard(user))
      expect(await screen.findByRole('button', { name: /ring the bell/i })).toBeInTheDocument()
      expect(requests.creates()).toHaveLength(1)
      expect(requests.arms()).toHaveLength(1)
    })
  })

  it('rings one bell when the start control is double-clicked', async () => {
    const run = deferred<ReturnType<typeof jsonResponse>>()
    const fetchMock = vi.fn().mockImplementation((input: string, init?: RequestInit) => {
      if (input === '/api/catalog') return Promise.resolve(jsonResponse(FALLBACK_CATALOG))
      if (input === '/api/sessions' && init?.method === 'POST') return Promise.resolve(jsonResponse(session('draft')))
      if (input.endsWith('/arm')) return Promise.resolve(jsonResponse(session('armed')))
      if (input.endsWith('/run')) return run.promise
      throw new Error(`Unexpected request: ${input}`)
    })
    vi.stubGlobal('fetch', fetchMock)
    vi.stubGlobal('EventSource', FakeEventSource)
    const user = userEvent.setup()
    render(<App />)

    await user.click(screen.getByRole('button', { name: /press start/i }))
    await user.click(screen.getByRole('button', { name: /choose the lead voice/i }))
    await user.click(screen.getByRole('button', { name: /add supporting lenses/i }))
    await user.click(screen.getByRole('button', { name: /reveal the fight card/i }))
    await user.click(await screen.findByRole('button', { name: /prepare fight card/i }))
    audioMocks.playOriginalBell.mockClear()
    audioMocks.startOriginalRoundTheme.mockClear()

    const bell = await screen.findByRole('button', { name: /ring the bell/i })
    // Both clicks land before the first /run settles: the tight double-rung bell.
    expect(screen.queryByRole('status')).not.toBeInTheDocument()
    fireEvent.click(bell)
    // The second press has nowhere to land -- the control disables itself inside
    // the first press's own event -- so what a double-tapper reads has to be on
    // screen already, and it is: a bell is in flight, and a second press cannot
    // start a second bout. Without this the only thing that moved under a
    // double-tap was the button's own label, on a control the presenter has just
    // committed to and stopped reading.
    const notice = screen.getByRole('status')
    expect(notice).toHaveTextContent(/bell rung/i)
    expect(notice).toHaveTextContent(/cannot start a second bout/i)
    // And nothing failed, so nothing may be announced as a failure.
    expect(screen.queryByRole('alert')).not.toBeInTheDocument()
    fireEvent.click(bell)

    const runCalls = () => fetchMock.mock.calls.filter((call) => String(call[0]).endsWith('/run'))
    expect(runCalls()).toHaveLength(1)
    // The bell cue is authoritative: it fires only once /run is accepted. While
    // the request is still in flight nothing has sounded, so a rejected bell
    // produces no cue at all.
    expect(audioMocks.playOriginalBell).toHaveBeenCalledTimes(0)
    expect(audioMocks.startOriginalRoundTheme).toHaveBeenCalledTimes(0)
    // The control locks itself while the first bell is unresolved, which is the
    // mechanism that makes the second press unreportable in the first place.
    await waitFor(() => expect(screen.getByRole('button', { name: /confirming the bell/i })).toBeDisabled())
    expect(screen.getByRole('status')).toBe(notice)

    run.resolve(jsonResponse(session('running')))
    await act(async () => { await Promise.resolve() })

    expect(await screen.findByRole('heading', { name: 'Wake this idle app' })).toBeInTheDocument()
    expect(runCalls()).toHaveLength(1)
    // Exactly one accepted bell → exactly one cue.
    expect(audioMocks.playOriginalBell).toHaveBeenCalledTimes(1)
    expect(audioMocks.startOriginalRoundTheme).toHaveBeenCalledTimes(1)
    // The notice described a request in flight, and that request has landed.
    expect(screen.queryByText(/cannot start a second bout/i)).not.toBeInTheDocument()
  })

  it('gives the in-flight notice a ground it can be read against', () => {
    // The slot this notice sits in lands on the ring band drawn by
    // .ready-screen::after, whose top edge is var(--red). Yellow on that red is
    // 2.69:1 and cream is 3.19:1 -- both under AA at this size -- and which of
    // the band's three colours the text overlaps moves with the viewport. So
    // the notice may not inherit its ground from whatever is behind it.
    const css = readFileSync(join(import.meta.dirname, 'styles.css'), 'utf8')
    const rule = css.slice(css.indexOf('.bell-notice {'))
    const body = rule.slice(0, rule.indexOf('}'))
    expect(body).toMatch(/background:\s*#050817/)
    expect(body).toMatch(/color:\s*var\(--yellow\)/)
    // And it may not be the width of the viewport: this column is laid out
    // inside the screen's own padding, so `vw` and the column disagree.
    expect(body).toMatch(/max-width:\s*min\([^)]*100%\)/)
    expect(body).not.toMatch(/vw/)
  })

  it('keeps the ringside commentator inside the screen at a phone width', () => {
    // WHY THIS GUARD EXISTS, and why it is NOT the minmax(0, 1fr) fix the roll
    // and .cooldown-match needed. That pin was already on this bar's middle
    // track and was working: measured in Chromium at 390x844 it had collapsed
    // the play-by-play to 0px. The overflow came from the two OUTER tracks,
    // which are `auto` carrying hard pixel floors -- 185px on the header and
    // 190px on the toggle -- so the row demanded 375px of the 338px
    // .between-screen has to give, and a flexible track cannot absorb a
    // sibling's pixel floor however it is written. .retro-screen is
    // overflow: hidden, so the excess was clipped rather than scrolled and the
    // toggle became unreachable.
    //
    // Asserted on the stylesheet rather than on a rendered width for the reason
    // credits-layout.test.tsx gives: jsdom lays nothing out, so scrollWidth is
    // always 0 here and a width assertion would pass against a broken sheet.
    const css = readFileSync(join(import.meta.dirname, 'styles.css'), 'utf8')
      .replace(/\/\*[\s\S]*?\*\//g, '')

    /**
     * Every `@media` block's body, brace-matched, alongside the sheet with all
     * of them cut out. Both halves are needed: a media block holds the narrow
     * fix, and only the remainder tells you what desktop still gets.
     */
    const narrowBlocks: string[] = []
    let unconditional = ''
    let cursor = 0
    for (const opener of css.matchAll(/@media\s*([^{]*)\{/g)) {
      unconditional += css.slice(cursor, opener.index!)
      let depth = 1
      let i = opener.index! + opener[0].length
      const from = i
      while (i < css.length && depth > 0) {
        if (css[i] === '{') depth += 1
        else if (css[i] === '}') depth -= 1
        i += 1
      }
      const width = /max-width:\s*(\d+)px/.exec(opener[1])
      if (width && Number(width[1]) <= 760) narrowBlocks.push(css.slice(from, i - 1))
      cursor = i
    }
    unconditional += css.slice(cursor)
    const narrow = narrowBlocks.filter((block) => block.includes('.ringside-commentator'))
    // Sanity: if the bar stops being mentioned at a narrow width at all, every
    // assertion below would pass vacuously against the pre-fix stylesheet.
    expect(narrow.length).toBeGreaterThan(0)
    const stacked = narrow.join('\n')

    // One column, so the three parts stack instead of competing for 338px.
    expect(stacked).toMatch(/\.ringside-commentator[^{]*\{[^}]*grid-template-columns:\s*minmax\(\s*0\s*,\s*1fr\s*\)/)
    // And both pixel floors released, including the Round 4 cut's 165px pair --
    // stacking alone would not help while a 185px floor still applied.
    const floors = [...stacked.matchAll(/min-width:\s*([^;}]+)/g)].map(([, value]) => value.trim())
    expect(floors.length).toBeGreaterThanOrEqual(2)
    expect(floors.every((value) => /^0(?:px)?$/.test(value))).toBe(true)
    // The collapsed pill is left as a row on purpose, and this pins that. It is
    // the same element on a different display type -- display: flex,
    // width: fit-content -- so it looks like it should have the same problem,
    // and it does not: measured in Chromium at 390x844 with the pixel font
    // loaded, "Play-by-play hidden" plus "Select · Show commentator" comes to
    // 202px of the same 338px, clipping nothing. Stacking it would turn a 42px
    // pill into a 71px one and buy nothing.
    expect(stacked).not.toMatch(/flex-direction:\s*column/)

    // Desktop is untouched: the three-track row is still what the
    // unconditional rule declares. Matched as a whole selector, because
    // `.round4-body > .ringside-commentator` contains this class name too.
    const base = [...unconditional.matchAll(/([^{}]+)\{([^{}]*)\}/g)]
      .filter(([, selector]) => selector.split(',').some((one) => one.trim() === '.ringside-commentator'))
      .map(([, , body]) => body)
    expect(base).toHaveLength(1)
    expect(base[0]).toMatch(/grid-template-columns:\s*auto\s+minmax\(\s*0\s*,\s*1fr\s*\)\s+auto/)
  })

  it('gives portrait setup and every terminal arena one reachable scroll owner', () => {
    const css = readFileSync(join(import.meta.dirname, 'styles.css'), 'utf8')
      .replace(/\/\*[\s\S]*?\*\//g, '')
    const setupStart = css.indexOf('@media (orientation: portrait) and (max-width: 900px)')
    expect(setupStart).toBeGreaterThan(-1)
    const setup = css.slice(setupStart, css.indexOf('@media', setupStart + 1))
    expect(setup).toMatch(/\.game-screen:not\(\[data-scene="card"\]\)[^{]*\{[^}]*height:\s*100dvh[^}]*overflow-y:\s*auto/)
    expect(setup).toMatch(/\.game-screen:not\(\[data-scene="card"\]\) \.game-scene[^{]*\{[^}]*position:\s*static/)

    const arenaStart = css.indexOf('@media (max-width: 760px)')
    expect(arenaStart).toBeGreaterThan(-1)
    const arena = css.slice(arenaStart, css.indexOf('@media', arenaStart + 1))
    for (const selector of ['.proof-screen', '.round4-screen', '.round5-screen']) {
      expect(arena).toMatch(new RegExp(`${selector.replace('.', '\\.')}[^,{]*[,{][^}]*height:\\s*100dvh[^}]*overflow-y:\\s*auto`))
    }

  })

  it('docks terminal proof actions before scrollable detail at every viewport height', () => {
    const css = readFileSync(join(import.meta.dirname, 'styles.css'), 'utf8')
      .replace(/\/\*[\s\S]*?\*\//g, '')
    const terminalFooter = css.match(/\.proof-footer:has\(\.proof-actions\)\s*\{([^}]*)\}/)?.[1] ?? ''
    const terminalActions = css.match(/\.proof-footer:has\(\.proof-actions\) \.proof-actions\s*\{([^}]*)\}/)?.[1] ?? ''

    expect(terminalFooter).toMatch(/align-content:\s*start/)
    expect(terminalFooter).toMatch(/overflow-y:\s*auto/)
    expect(terminalActions).toMatch(/position:\s*sticky/)
    expect(terminalActions).toMatch(/top:\s*0/)
    expect(terminalActions).toMatch(/order:\s*-1/)
  })

  it('keeps the minimal Explain to the Room cue inside a narrow viewport', () => {
    // Browser geometry is covered by the visual-review fixture contract. This
    // non-vacuous stylesheet guard pins the overflow and mobile adaptations
    // that make those fixtures possible.
    const css = readFileSync(join(import.meta.dirname, 'styles.css'), 'utf8')
      .replace(/\/\*[\s\S]*?\*\//g, '')
    const overlayRule = css.match(/\.ringside-overlay\s*\{([^}]*)\}/)?.[1] ?? ''
    const dialogRule = css.match(/\.ringside-take\s*\{([^}]*)\}/)?.[1] ?? ''
    expect(overlayRule).toMatch(/max-width:\s*100%/)
    expect(overlayRule).toMatch(/overflow:\s*hidden/)
    expect(dialogRule).toMatch(/max-width:\s*100%/)
    expect(dialogRule).toMatch(/overflow-x:\s*hidden/)

    const mediaStart = css.indexOf('@media (max-width: 700px)', css.indexOf('.ringside-overlay'))
    expect(mediaStart).toBeGreaterThan(-1)
    let cursor = css.indexOf('{', mediaStart)
    let depth = 1
    while (depth > 0 && cursor < css.length - 1) {
      cursor += 1
      if (css[cursor] === '{') depth += 1
      if (css[cursor] === '}') depth -= 1
    }
    const narrow = css.slice(mediaStart, cursor + 1)
    expect(narrow).toMatch(/\.ringside-take\s*\{[^}]*width:\s*100%/)
    expect(narrow).toMatch(/\.ringside-take nav\s*\{[^}]*gap:\s*5px/)
    expect(narrow).toMatch(/\.ringside-cue\s*\{[^}]*grid-template-columns:\s*minmax\(\s*0,\s*1fr\)/)
    expect(narrow).toMatch(/\.ringside-cue h3\s*\{[^}]*margin-top:\s*0/)
    expect(css).toMatch(/\.ringside-close\s*\{[^}]*position:\s*sticky[^}]*bottom:\s*0/)
    expect(css).not.toMatch(/\.ringside-priority-grid\s*\{/)
  })

  it('rejects a disclosure stack or live region inside RingsideTake', () => {
    const source = readFileSync(join(import.meta.dirname, 'App.tsx'), 'utf8')
    const start = source.indexOf('function RingsideTake')
    const cue = source.slice(start, source.indexOf('/** One lane', start))
    const forbidden = /<(?:RoundFiveEvidenceDetails|CapacityDisclosure|DescentCostDisclosure|BoutCostDisclosure|StandingCostDisclosure|CostReceiptDisclosure)\b|<details\b|aria-live=/
    const assertMinimal = (value: string) => {
      if (forbidden.test(value)) throw new Error('RingsideTake contains displaced disclosure UI')
    }
    expect(() => assertMinimal(cue)).not.toThrow()
    expect(cue).toMatch(/<h2[^>]*>For the \{selected\.role\}<\/h2>/)
    // The four blocks, in the order a presenter speaks them.
    const blocks = ['What happened', 'Why it matters to you', 'Your priorities', 'Ask the room']
      .map((label) => cue.indexOf(`<h3>${label}</h3>`))
    expect(blocks.every((index) => index > -1)).toBe(true)
    expect([...blocks].sort((left, right) => left - right)).toEqual(blocks)
    expect(cue).toContain('aria-label="Room priorities"')
    expect(cue).not.toMatch(/<h3>(?:What this means|Question for the room|What we proved)<\/h3>/)
    expect(cue).not.toMatch(/<h3>(?:Say|Ask|Show)<\/h3>|Selected priorities|Explain to ·/)
    const mutant = `${cue}\n<CapacityDisclosure session={session} />`
    expect(() => assertMinimal(mutant)).toThrow(/displaced disclosure UI/i)
  })

  it('keeps the bell locked and does not claim a non-start when the run request aborts', async () => {
    const abort = deferred<ReturnType<typeof jsonResponse>>()
    let armedReads = 0
    const fetchMock = vi.fn().mockImplementation((input: string, init?: RequestInit) => {
      if (input === '/api/catalog') return Promise.resolve(jsonResponse(FALLBACK_CATALOG))
      if (input === '/api/sessions' && init?.method === 'POST') return Promise.resolve(jsonResponse(session('draft')))
      if (input.endsWith('/arm')) return Promise.resolve(jsonResponse(session('armed')))
      if (input.endsWith('/run')) return abort.promise
      if (input === '/api/sessions/session-1') {
        armedReads += 1
        // The ring still reports ARMED first, then shows the run that did land.
        return Promise.resolve(jsonResponse(session(armedReads === 1 ? 'armed' : 'running')))
      }
      throw new Error(`Unexpected request: ${input}`)
    })
    vi.stubGlobal('fetch', fetchMock)
    vi.stubGlobal('EventSource', FakeEventSource)
    const user = userEvent.setup()
    render(<App />)

    await user.click(screen.getByRole('button', { name: /press start/i }))
    await user.click(screen.getByRole('button', { name: /choose the lead voice/i }))
    await user.click(screen.getByRole('button', { name: /add supporting lenses/i }))
    await user.click(screen.getByRole('button', { name: /reveal the fight card/i }))
    await user.click(await screen.findByRole('button', { name: /prepare fight card/i }))

    fireEvent.click(await screen.findByRole('button', { name: /ring the bell/i }))
    // A client-side abort surfaces as ApiError with status 0.
    abort.reject(new ApiError('The request timed out.', 0))

    const alert = await screen.findByRole('alert')
    expect(alert).toHaveTextContent(/may still be starting/i)
    expect(alert).not.toHaveTextContent(/did not start/i)
    expect(screen.getByRole('button', { name: /confirming the bell/i })).toBeDisabled()

    // Re-polling finds the run that did land and moves to the proof.
    expect(await screen.findByRole('heading', { name: 'Wake this idle app' }, { timeout: 5000 })).toBeInTheDocument()
    expect(fetchMock.mock.calls.filter((call) => String(call[0]).endsWith('/run'))).toHaveLength(1)

    /* That re-poll is the one loop in the app that runs on a bare timer instead
       of inside an effect, so nothing unwinds it when the app goes away: it can
       still be mid-wait here, with up to ten reads left to make. Unmounting has
       to end it. Left running it reads a session nobody is showing, and in a
       suite it reads it through whatever fetch the next test installed. */
    const readsAtUnmount = fetchMock.mock.calls.filter((call) => call[0] === '/api/sessions/session-1').length
    cleanup()
    await new Promise((resolve) => { setTimeout(resolve, 1_800) })
    expect(fetchMock.mock.calls.filter((call) => call[0] === '/api/sessions/session-1')).toHaveLength(readsAtUnmount)
  })

  it('cuts from the armed ritual to the minimal proof only after the run is accepted', async () => {
    const fetchMock = vi.fn().mockImplementation((input: string, init?: RequestInit) => {
      if (input === '/api/catalog') return Promise.resolve(jsonResponse(FALLBACK_CATALOG))
      if (input === '/api/sessions' && init?.method === 'POST') return Promise.resolve(jsonResponse(session('draft')))
      if (input === '/api/sessions/session-1') return Promise.resolve(jsonResponse(session('running')))
      if (input.endsWith('/arm')) return Promise.resolve(jsonResponse(session('armed')))
      if (input.endsWith('/run')) return Promise.resolve(jsonResponse(session('running')))
      throw new Error(`Unexpected request: ${input}`)
    })
    vi.stubGlobal('fetch', fetchMock)
    vi.stubGlobal('EventSource', FakeEventSource)
    const user = userEvent.setup()
    const view = render(<App />)

    await user.click(screen.getByRole('button', { name: /press start/i }))
    await user.click(screen.getByRole('button', { name: /choose the lead voice/i }))
    await user.click(screen.getByRole('button', { name: /add supporting lenses/i }))
    await user.click(screen.getByRole('button', { name: /reveal the fight card/i }))
    await user.click(await screen.findByRole('button', { name: /prepare fight card/i }))
    await user.click(await screen.findByRole('button', { name: /sound on/i }))
    await user.click(screen.getByRole('button', { name: /sound off/i }))
    audioMocks.playOriginalBell.mockClear()
    audioMocks.startOriginalRoundTheme.mockClear()
    await user.click(await screen.findByRole('button', { name: /ring the bell/i }))

    expect(await screen.findByRole('heading', { name: 'Wake this idle app' })).toBeInTheDocument()
    expect(audioMocks.playOriginalBell).toHaveBeenCalledTimes(1)
    expect(audioMocks.startOriginalRoundTheme).toHaveBeenCalledTimes(1)
    expect(audioMocks.startOriginalRoundTheme).toHaveBeenCalledWith('wake_idle_app')
    expect(screen.getByLabelText('Lakebase result')).toBeInTheDocument()
    expect(screen.getByLabelText('Aurora Serverless v2 result')).toBeInTheDocument()
    const createBody = JSON.parse(fetchMock.mock.calls.find((call) => call[0] === '/api/sessions')![1].body)
    expect(createBody).toMatchObject({ primary_persona: 'sre', secondary_personas: [], corners: ['performance'], round_id: null })
    audioMocks.stopOriginalRoundTheme.mockClear()
    view.unmount()
    expect(audioMocks.stopOriginalRoundTheme).toHaveBeenCalledTimes(1)
  })

  it('mutes the cues from the sound toggle instead of stopping them', async () => {
    const fetchMock = vi.fn().mockImplementation((input: string, init?: RequestInit) => {
      if (input === '/api/catalog') return Promise.resolve(jsonResponse(FALLBACK_CATALOG))
      if (input === '/api/sessions' && init?.method === 'POST') return Promise.resolve(jsonResponse(session('draft')))
      if (input.endsWith('/arm')) return Promise.resolve(jsonResponse(session('armed')))
      if (input.endsWith('/run')) return Promise.resolve(jsonResponse(session('running')))
      throw new Error(`Unexpected request: ${input}`)
    })
    vi.stubGlobal('fetch', fetchMock)
    vi.stubGlobal('EventSource', FakeEventSource)
    const user = userEvent.setup()
    render(<App />)

    await user.click(screen.getByRole('button', { name: /press start/i }))
    await user.click(screen.getByRole('button', { name: /choose the lead voice/i }))
    await user.click(screen.getByRole('button', { name: /add supporting lenses/i }))
    await user.click(screen.getByRole('button', { name: /reveal the fight card/i }))
    await user.click(await screen.findByRole('button', { name: /prepare fight card/i }))
    // Let arming settle first: the stage effects that legitimately call stop
    // are keyed on session state, and this test is about the toggle alone.
    await screen.findByRole('button', { name: /ring the bell/i })
    const stops = () => audioMocks.stopOriginalRoundTheme.mock.calls.length
      + audioMocks.stopOriginalTitleTheme.mock.calls.length
      + audioMocks.stopOriginalCreditsTheme.mock.calls.length
    const stopsBefore = stops()

    // The label reports the current state, so "Sound on" is the button that
    // turns it off. Off, then back on: this is the regression. It used to be a
    // transport control, so a presenter who silenced the room lost their place
    // in the cue and got bar one again on the way back.
    await user.click(await screen.findByRole('button', { name: /sound on/i }))
    expect(audioMocks.setOriginalTitleThemeMuted).toHaveBeenLastCalledWith(true)
    expect(audioMocks.setOriginalRoundThemeMuted).toHaveBeenLastCalledWith(true)
    expect(audioMocks.setOriginalCreditsThemeMuted).toHaveBeenLastCalledWith(true)

    await user.click(await screen.findByRole('button', { name: /sound off/i }))
    expect(audioMocks.setOriginalTitleThemeMuted).toHaveBeenLastCalledWith(false)
    expect(audioMocks.setOriginalRoundThemeMuted).toHaveBeenLastCalledWith(false)
    expect(audioMocks.setOriginalCreditsThemeMuted).toHaveBeenLastCalledWith(false)

    // Nothing was torn down on the way through, so there is nothing to restart.
    expect(stops()).toBe(stopsBefore)
    expect(audioMocks.startOriginalRoundTheme).not.toHaveBeenCalled()
    expect(audioMocks.startOriginalTitleTheme).not.toHaveBeenCalled()
  })

  it('leaves the round cue running for the length of a live bout', async () => {
    const fetchMock = vi.fn().mockImplementation((input: string, init?: RequestInit) => {
      if (input === '/api/catalog') return Promise.resolve(jsonResponse(FALLBACK_CATALOG))
      if (input === '/api/sessions' && init?.method === 'POST') return Promise.resolve(jsonResponse(session('draft')))
      if (input.endsWith('/arm')) return Promise.resolve(jsonResponse(session('armed')))
      if (input.endsWith('/run')) return Promise.resolve(jsonResponse(session('running')))
      throw new Error(`Unexpected request: ${input}`)
    })
    vi.stubGlobal('fetch', fetchMock)
    vi.stubGlobal('EventSource', FakeEventSource)
    const user = userEvent.setup()
    render(<App />)

    await user.click(screen.getByRole('button', { name: /press start/i }))
    await user.click(screen.getByRole('button', { name: /choose the lead voice/i }))
    await user.click(screen.getByRole('button', { name: /add supporting lenses/i }))
    await user.click(screen.getByRole('button', { name: /reveal the fight card/i }))
    await user.click(await screen.findByRole('button', { name: /prepare fight card/i }))
    await user.click(await screen.findByRole('button', { name: /sound on/i }))
    await user.click(await screen.findByRole('button', { name: /ring the bell/i }))
    expect(await screen.findByRole('heading', { name: 'Wake this idle app' })).toBeInTheDocument()
    expect(audioMocks.startOriginalRoundTheme).toHaveBeenCalledTimes(1)

    /* The arena carries the mute, because muting is the thing a presenter
     * actually needs mid-bout. It is the only control on this screen that
     * touches audio, so a live bout can lose its cue in exactly two ways: an
     * effect firing underneath it, or this button doing more than it says.
     * Both are checked here -- the toggle over a running bout, then the event
     * beats that arrive during one. */
    audioMocks.startOriginalRoundTheme.mockClear()
    audioMocks.stopOriginalRoundTheme.mockClear()
    audioMocks.stopOriginalTitleTheme.mockClear()
    audioMocks.stopOriginalCreditsTheme.mockClear()

    // Sound went off on the fight card, so the arena reports the same flag.
    const arenaToggle = screen.getByRole('button', { name: /sound off/i })
    expect(arenaToggle).toHaveAttribute('aria-pressed', 'false')
    const laneBefore = screen.getByLabelText('Lakebase result')

    await user.click(arenaToggle)

    expect(screen.getByRole('button', { name: /sound on/i })).toHaveAttribute('aria-pressed', 'true')
    expect(audioMocks.setOriginalTitleThemeMuted).toHaveBeenLastCalledWith(false)
    expect(audioMocks.setOriginalRoundThemeMuted).toHaveBeenLastCalledWith(false)
    expect(audioMocks.setOriginalCreditsThemeMuted).toHaveBeenLastCalledWith(false)
    // Unmuting reached the mute setters and nothing else: no cue was started,
    // stopped or repositioned, so the score is still wherever it got to.
    expect(audioMocks.startOriginalRoundTheme).not.toHaveBeenCalled()
    expect(audioMocks.stopOriginalRoundTheme).not.toHaveBeenCalled()
    expect(audioMocks.startOriginalTitleTheme).not.toHaveBeenCalled()
    expect(audioMocks.stopOriginalTitleTheme).not.toHaveBeenCalled()
    expect(audioMocks.stopOriginalCreditsTheme).not.toHaveBeenCalled()
    // The same DOM node, so the arena was re-rendered and not remounted --
    // which is what keeps the running timers and animations off the floor.
    expect(screen.getByLabelText('Lakebase result')).toBe(laneBefore)

    const stream = FakeEventSource.instances.at(-1)!
    const beats: RunEvent[] = [1, 2, 3].map((sequence) => ({
      sequence,
      event: 'lane_update',
      occurred_at: '2026-08-17T00:00:00Z',
      payload: { session: session('running'), lane_id: 'lakebase', attempts: sequence },
    }))
    for (const beat of beats) act(() => { stream.emit(beat) })
    expect(audioMocks.stopOriginalRoundTheme).not.toHaveBeenCalled()
    expect(audioMocks.startOriginalRoundTheme).not.toHaveBeenCalled()
    expect(screen.getByLabelText('Lakebase result')).toBe(laneBefore)
  })

  it('tells the room how many calls the play-by-play missed', async () => {
    /* The server reports `gap_before` on the first event of a resume it had to
     * serve past its retention floor. The play-by-play used to render that hole
     * with nothing to show it: the dedup tolerates the jump, so no line was
     * wrong, but lines were simply absent and the screen implied nothing had
     * happened. Every event the stream skipped is counted and said out loud. */
    const fetchMock = vi.fn().mockImplementation((input: string, init?: RequestInit) => {
      if (input === '/api/catalog') return Promise.resolve(jsonResponse(FALLBACK_CATALOG))
      if (input === '/api/sessions' && init?.method === 'POST') return Promise.resolve(jsonResponse(session('draft')))
      if (input.endsWith('/arm')) return Promise.resolve(jsonResponse(session('armed')))
      if (input.endsWith('/run')) return Promise.resolve(jsonResponse(session('running')))
      throw new Error(`Unexpected request: ${input}`)
    })
    vi.stubGlobal('fetch', fetchMock)
    vi.stubGlobal('EventSource', FakeEventSource)
    const user = userEvent.setup()
    render(<App />)

    await user.click(screen.getByRole('button', { name: /press start/i }))
    await user.click(screen.getByRole('button', { name: /choose the lead voice/i }))
    await user.click(screen.getByRole('button', { name: /add supporting lenses/i }))
    await user.click(screen.getByRole('button', { name: /reveal the fight card/i }))
    await user.click(await screen.findByRole('button', { name: /prepare fight card/i }))
    await user.click(await screen.findByRole('button', { name: /ring the bell/i }))
    expect(await screen.findByRole('heading', { name: 'Wake this idle app' })).toBeInTheDocument()

    const stream = FakeEventSource.instances.at(-1)!
    const commentator = screen.getByLabelText('Ringside commentator')
    expect(commentator).not.toHaveTextContent(/MISSED CALLS/i)

    // A resume that had to skip sequences 1 through 4.
    act(() => {
      stream.emit({
        sequence: 5,
        gap_before: 4,
        event: 'lane_update',
        occurred_at: '2026-08-17T00:00:00Z',
        payload: { session: session('running'), lane_id: 'lakebase', attempts: 1 },
      })
    })

    expect(commentator).toHaveTextContent(
      /Missed calls · 4 calls never reached this screen · The commentary picked up after them/i,
    )
    await waitFor(() => {
      expect(fetchMock).toHaveBeenCalledWith(
        '/api/sessions/session-1',
        expect.objectContaining({ signal: expect.any(AbortSignal) }),
      )
    })

    // A second hole adds to the first rather than replacing it: a long bout can
    // resume across the floor more than once, and the total is what was missed.
    act(() => {
      stream.emit({
        sequence: 9,
        gap_before: 3,
        event: 'lane_update',
        occurred_at: '2026-08-17T00:00:00Z',
        payload: { session: session('running'), lane_id: 'lakebase', attempts: 2 },
      })
    })
    expect(commentator).toHaveTextContent(/MISSED CALLS · 7 calls/i)

    // And an ordinary beat leaves the count alone.
    act(() => {
      stream.emit({
        sequence: 10,
        event: 'lane_update',
        occurred_at: '2026-08-17T00:00:00Z',
        payload: { session: session('running'), lane_id: 'lakebase', attempts: 3 },
      })
    })
    expect(commentator).toHaveTextContent(/MISSED CALLS · 7 calls/i)
  })

  it('explains when a previous bout is still returning to scale zero', async () => {
    const fetchMock = vi.fn().mockImplementation((input: string, init?: RequestInit) => {
      if (input === '/api/catalog') return Promise.resolve(jsonResponse(FALLBACK_CATALOG))
      if (input === '/api/sessions' && init?.method === 'POST') return Promise.resolve(jsonResponse(session('draft')))
      if (input.endsWith('/arm')) return Promise.resolve(jsonResponse(session('checking')))
      throw new Error(`Unexpected request: ${input}`)
    })
    vi.stubGlobal('fetch', fetchMock)
    vi.stubGlobal('EventSource', FakeEventSource)
    const user = userEvent.setup()
    render(<App />)

    await user.click(screen.getByRole('button', { name: /press start/i }))
    await user.click(screen.getByRole('button', { name: /choose the lead voice/i }))
    await user.click(screen.getByRole('button', { name: /add supporting lenses/i }))
    await user.click(screen.getByRole('button', { name: /reveal the fight card/i }))
    await user.click(await screen.findByRole('button', { name: /prepare fight card/i }))
    expect(await screen.findByText(/checking both corners/i)).toBeInTheDocument()

    FakeEventSource.instances.at(-1)?.emit({
      sequence: 3,
      event: 'arm_waiting',
      occurred_at: '2026-08-17T00:00:00Z',
      payload: {
        state: 'checking',
        status: 'Lakebase endpoint is ACTIVE, not IDLE · Aurora writer has not produced two consecutive zero-capacity samples',
      },
    })

    expect(await screen.findByText(/lakebase is still cooling/i)).toBeInTheDocument()
    expect(screen.getByText(/aurora auto-pauses after 5 idle minutes.*aws confirmation may add ~1–2 minutes.*bell not started/i)).toBeInTheDocument()
  })

  async function armingScreen() {
    const fetchMock = vi.fn().mockImplementation((input: string, init?: RequestInit) => {
      if (input === '/api/catalog') return Promise.resolve(jsonResponse(FALLBACK_CATALOG))
      if (input === '/api/sessions' && init?.method === 'POST') return Promise.resolve(jsonResponse(session('draft')))
      if (input.endsWith('/arm')) return Promise.resolve(jsonResponse(session('checking')))
      throw new Error(`Unexpected request: ${input}`)
    })
    vi.stubGlobal('fetch', fetchMock)
    vi.stubGlobal('EventSource', FakeEventSource)
    const user = userEvent.setup()
    render(<App />)
    await user.click(screen.getByRole('button', { name: /press start/i }))
    await user.click(screen.getByRole('button', { name: /choose the lead voice/i }))
    await user.click(screen.getByRole('button', { name: /add supporting lenses/i }))
    await user.click(screen.getByRole('button', { name: /reveal the fight card/i }))
    await user.click(await screen.findByRole('button', { name: /prepare fight card/i }))
    expect(await screen.findByText(/checking both corners/i)).toBeInTheDocument()
    return FakeEventSource.instances.at(-1)!
  }

  it('names what each lane waits on while arming, with timers that are not the race clock', async () => {
    // A Round 3 arm sat 76 s on "Committing and aging the exact incident row" on the live app
    // (2026-10-16) while Aurora's writer resumed, and it read as a hang.
    const stream = await armingScreen()
    expect(screen.getByText(/before the bell · not timed/i)).toBeInTheDocument()
    const realNow = Date.now.bind(Date)
    let offset = 0
    const clock = vi.spyOn(Date, 'now').mockImplementation(() => realNow() + offset)
    const line = (sequence: number, laneId: 'lakebase' | 'competitor', name: string, status: string) => {
      stream.emit({
        sequence,
        event: 'arm_waiting',
        occurred_at: '2026-08-17T00:00:00Z',
        payload: { state: 'checking', status: `${name} · ${status}`, lane_id: laneId, lane_name: name, lane_status: status },
      })
    }
    try {
      act(() => {
        line(3, 'competitor', 'Aurora Serverless v2', 'Aurora is waking from its automatic pause')
        line(4, 'lakebase', 'Lakebase', 'Ready for the bell · Exact incident row committed and aged')
      })
      const waking = await screen.findByText(/aurora serverless v2 · aurora is waking from its automatic pause/i)
      const ready = screen.getByText(/lakebase · ready for the bell · exact incident row committed and aged/i)
      // Lakebase's corner first, and its timer stopped once it was ready.
      expect(ready.compareDocumentPosition(waking) & Node.DOCUMENT_POSITION_FOLLOWING).toBeTruthy()
      expect(ready).not.toHaveTextContent(/· \d+:\d\d/)
      expect(screen.getByText(
        /aws: an aurora serverless v2 writer resumes in about 15 s, or 30 s or longer after more than a day paused/i,
      )).toBeInTheDocument()
      offset = 75_000
      await waitFor(() => expect(waking).toHaveTextContent(/· 1:1[56]$/))
      // The same line again keeps its timer; a new one starts its own.
      act(() => line(5, 'competitor', 'Aurora Serverless v2', 'Aurora is waking from its automatic pause'))
      expect(waking).toHaveTextContent(/· 1:1[56]$/)
      act(() => line(6, 'competitor', 'Aurora Serverless v2', 'Aurora awake after 75.2 s'))
      expect(await screen.findByText(/aurora serverless v2 · aurora awake after 75\.2 s/i)).toHaveTextContent(/· 0:0\d$/)
      expect(screen.queryByText(/aws: an aurora serverless v2 writer resumes/i)).not.toBeInTheDocument()
    } finally {
      clock.mockRestore()
    }
  })

  it('times a whole-round arming line too, such as Round 4 putting the last row back', async () => {
    const stream = await armingScreen()
    act(() => {
      stream.emit({
        sequence: 3,
        event: 'arm_waiting',
        occurred_at: '2026-08-17T00:00:00Z',
        payload: { state: 'checking', status: "Putting the previous bout's row back and parking both lanes first" },
      })
    })
    expect(await screen.findByText(/putting the previous bout's row back and parking both lanes first/i))
      .toHaveTextContent(/· 0:0\d$/)
    expect(screen.getByText(/before the bell · not timed/i)).toBeInTheDocument()
  })

  it('returns a failed preflight to the fight card with audience-safe wording', async () => {
    const safeFailure = (
      'The native CDF start state could not be verified. '
      + 'Shared lakehouse storage is unavailable backstage. '
      + 'Rounds 4 and 6 are off the card; no run started.'
    )
    const failed = { ...session('failed'), failure: safeFailure }
    const fetchMock = vi.fn().mockImplementation((input: string, init?: RequestInit) => {
      if (input === '/api/catalog') return Promise.resolve(jsonResponse(FALLBACK_CATALOG))
      if (input === '/api/sessions' && init?.method === 'POST') {
        return Promise.resolve(jsonResponse(session('draft')))
      }
      if (input.endsWith('/arm')) return Promise.resolve(jsonResponse(session('checking')))
      throw new Error(`Unexpected request: ${input}`)
    })
    vi.stubGlobal('fetch', fetchMock)
    vi.stubGlobal('EventSource', FakeEventSource)
    const user = userEvent.setup()
    render(<App />)

    await user.click(screen.getByRole('button', { name: /press start/i }))
    await user.click(screen.getByRole('button', { name: /choose the lead voice/i }))
    await user.click(screen.getByRole('button', { name: /add supporting lenses/i }))
    await user.click(screen.getByRole('button', { name: /reveal the fight card/i }))
    await user.click(await screen.findByRole('button', { name: /prepare fight card/i }))

    act(() => {
      FakeEventSource.instances.at(-1)?.emit({
        sequence: 3,
        event: 'session_failed',
        occurred_at: '2026-08-17T00:00:00Z',
        payload: { state: 'failed', message: safeFailure, session: failed },
      })
    })

    expect(await screen.findByRole('button', { name: /prepare fight card/i })).toBeInTheDocument()
    expect(screen.getByRole('alert')).toHaveTextContent(safeFailure)
    expect(document.body).not.toHaveTextContent(/BAD_REQUEST|SQLSTATE|42000/)
    expect(window.location.hash).toBe('#setup/card')
  })

  it('lets the ring owner leave a long Round 1 start-state check', async () => {
    const cancelled = {
      ...session('failed'),
      failure: 'Fight-card check cancelled by the ring owner. No run started and no result was recorded.',
    }
    const fetchMock = vi.fn().mockImplementation((input: string, init?: RequestInit) => {
      if (input === '/api/catalog') return Promise.resolve(jsonResponse(FALLBACK_CATALOG))
      if (input === '/api/sessions' && init?.method === 'POST') return Promise.resolve(jsonResponse(session('draft')))
      if (input.endsWith('/arm')) return Promise.resolve(jsonResponse(session('checking')))
      if (input.endsWith('/cancel-arm')) return Promise.resolve(jsonResponse(cancelled))
      throw new Error(`Unexpected request: ${input}`)
    })
    vi.stubGlobal('fetch', fetchMock)
    vi.stubGlobal('EventSource', FakeEventSource)
    const user = userEvent.setup()
    render(<App />)

    await user.click(screen.getByRole('button', { name: /press start/i }))
    await user.click(screen.getByRole('button', { name: /choose the lead voice/i }))
    await user.click(screen.getByRole('button', { name: /add supporting lenses/i }))
    await user.click(screen.getByRole('button', { name: /reveal the fight card/i }))
    await user.click(await screen.findByRole('button', { name: /prepare fight card/i }))

    const leave = await screen.findByRole('button', { name: /choose another round/i })
    await user.click(leave)

    expect(await screen.findByText(/· round \d+ of six/i)).toBeInTheDocument()
    expect(fetchMock).toHaveBeenCalledWith(
      '/api/sessions/session-1/cancel-arm',
      expect.objectContaining({ method: 'POST' }),
    )
    expect(screen.queryByText(/checking both corners/i)).not.toBeInTheDocument()
  })

  it('shows why a wedged towel is holding the ring instead of fixed copy', async () => {
    const refusal =
      'BOUT IN PROGRESS · RECOVER THIS DELETED ORDER · TOWEL CLEANUP · DEMO OPERATOR · FENCE 1 · '
      + 'HEARTBEAT 0S AGO · RING UNLOCKS IN 90S · TOWEL CLEANUP FAILED · '
      + 'Recovery environments could not be safely removed.'
    const fetchMock = vi.fn().mockImplementation((input: string, init?: RequestInit) => {
      if (input === '/api/catalog') return Promise.resolve(jsonResponse(FALLBACK_CATALOG))
      if (input === '/api/sessions' && init?.method === 'POST') return Promise.resolve(jsonResponse(session('draft')))
      if (input.endsWith('/arm')) {
        return Promise.resolve({
          ok: false,
          status: 409,
          statusText: 'Conflict',
          json: async () => ({ detail: refusal }),
        })
      }
      throw new Error(`Unexpected request: ${input}`)
    })
    vi.stubGlobal('fetch', fetchMock)
    vi.stubGlobal('EventSource', FakeEventSource)
    const user = userEvent.setup()
    render(<App />)

    await user.click(screen.getByRole('button', { name: /press start/i }))
    await user.click(screen.getByRole('button', { name: /choose the lead voice/i }))
    await user.click(screen.getByRole('button', { name: /add supporting lenses/i }))
    await user.click(screen.getByRole('button', { name: /reveal the fight card/i }))
    await user.click(await screen.findByRole('button', { name: /prepare fight card/i }))

    expect(
      await screen.findByText(/towel cleanup failed.*recovery environments could not be safely removed/i),
    ).toBeInTheDocument()
    expect(screen.queryByText(/please wait · the current bout owns the ring/i)).not.toBeInTheDocument()
  })

  it('calls a lost ring still stopping a hold, not a bout with an owner to name', async () => {
    // No lease row is left to describe, so "Who's in the ring?" could only open
    // "The ring just cleared" over a refusal that says try again in a moment.
    const refusal = 'BOUT IN PROGRESS · RING LEASE LOST · ACTIVE WORK IS STILL STOPPING · '
      + 'TRY AGAIN IN A MOMENT · IF IT PERSISTS, RESTART THE APP'
    const fetchMock = vi.fn().mockImplementation((input: string, init?: RequestInit) => {
      if (input === '/api/catalog') return Promise.resolve(jsonResponse(FALLBACK_CATALOG))
      if (input === '/api/sessions' && init?.method === 'POST') return Promise.resolve(jsonResponse(session('draft')))
      if (input.endsWith('/arm')) {
        return Promise.resolve({
          ok: false,
          status: 409,
          statusText: 'Conflict',
          json: async () => ({ detail: refusal }),
        })
      }
      throw new Error(`Unexpected request: ${input}`)
    })
    vi.stubGlobal('fetch', fetchMock)
    vi.stubGlobal('EventSource', FakeEventSource)
    const user = userEvent.setup()
    render(<App />)

    await user.click(screen.getByRole('button', { name: /press start/i }))
    await user.click(screen.getByRole('button', { name: /choose the lead voice/i }))
    await user.click(screen.getByRole('button', { name: /add supporting lenses/i }))
    await user.click(screen.getByRole('button', { name: /reveal the fight card/i }))
    await user.click(await screen.findByRole('button', { name: /prepare fight card/i }))

    expect(await screen.findByText(refusal)).toBeInTheDocument()
    expect(screen.getByText('Temporarily unavailable')).toBeInTheDocument()
    expect(screen.queryByText('Bout in progress')).not.toBeInTheDocument()
    expect(screen.queryByRole('button', { name: /who’s in the ring/i })).not.toBeInTheDocument()
    expect(screen.getByRole('button', { name: /fight card/i })).toBeInTheDocument()
  })

  it('says why a refused Prepare came back from inside the pinned action bar', async () => {
    // The bar is pinned to the bottom of the screen. The reason sat in the column
    // just above it, and one line of it is enough to make the card taller than
    // 1280x720: the bar then pinned over the reason, beside an enabled PREPARE.
    const refusal = 'The fight card could not be prepared right now. Try again in a moment.'
    const fetchMock = vi.fn().mockImplementation((input: string, init?: RequestInit) => {
      if (input === '/api/catalog') return Promise.resolve(jsonResponse(FALLBACK_CATALOG))
      if (input === '/api/sessions' && init?.method === 'POST') {
        return Promise.resolve({
          ok: false,
          status: 503,
          statusText: 'Service Unavailable',
          json: async () => ({ detail: refusal }),
        })
      }
      throw new Error(`Unexpected request: ${input}`)
    })
    vi.stubGlobal('fetch', fetchMock)
    vi.stubGlobal('EventSource', FakeEventSource)
    const user = userEvent.setup()
    render(<App />)

    await user.click(screen.getByRole('button', { name: /press start/i }))
    await user.click(screen.getByRole('button', { name: /choose the lead voice/i }))
    await user.click(screen.getByRole('button', { name: /add supporting lenses/i }))
    await user.click(screen.getByRole('button', { name: /reveal the fight card/i }))
    await user.click(await screen.findByRole('button', { name: /prepare fight card/i }))

    expect(await screen.findByRole('alert')).toHaveTextContent(refusal)
    expect(document.querySelector('.card-actions > .game-error')).toHaveTextContent(refusal)
    expect(document.querySelectorAll('.game-error')).toHaveLength(1)
    expect(screen.getByRole('button', { name: /prepare fight card/i })).toBeEnabled()
  })

  it('drops a refused Prepare’s reason once another round is chosen', async () => {
    // The reason names "this round". Picking another round is what it tells the
    // operator to do, and left pinned in the bar it then sits over that round's
    // enabled PREPARE as if it were about it.
    const held = "THIS ROUND IS NOT ON TONIGHT'S CARD. Backstage is still checking this round's lakehouse storage, and it opens automatically once the check answers. The other rounds are unaffected."
    vi.stubGlobal('fetch', vi.fn().mockImplementation((input: string) => {
      if (input === '/api/catalog') return Promise.resolve(jsonResponse(FALLBACK_CATALOG))
      throw new Error(`Unexpected request: ${input}`)
    }))
    vi.stubGlobal('EventSource', FakeEventSource)
    const user = userEvent.setup()
    render(<App />)

    await user.click(screen.getByRole('button', { name: /press start/i }))
    await user.click(screen.getByRole('button', { name: /choose the lead voice/i }))
    await user.click(screen.getByRole('button', { name: /add supporting lenses/i }))
    await user.click(screen.getByRole('button', { name: /reveal the fight card/i }))
    await pickRound(user, 'make_schema_change_safely')
    // The board changes between the render and the press, so Prepare's own read refuses it.
    vi.mocked(api.allBoutStatuses).mockResolvedValue(allReadyBoutBoard({
      make_schema_change_safely: { state: 'temporarily_unavailable', can_start: false, detail: held },
    }))
    await user.click(await screen.findByRole('button', { name: /prepare fight card/i }))
    expect(await screen.findByRole('alert')).toHaveTextContent(held)

    // The same tile again is not another round, so the reason stays.
    await pickRound(user, 'make_schema_change_safely')
    expect(screen.getByRole('alert')).toHaveTextContent(held)

    await pickRound(user, 'wake_idle_app')
    expect(screen.getByRole('heading', { name: /wake this idle app/i })).toBeInTheDocument()
    expect(screen.queryByRole('alert')).not.toBeInTheDocument()
    expect(document.querySelector('.card-actions')).not.toHaveTextContent(/not on tonight/i)
    expect(screen.getByRole('button', { name: /prepare fight card/i })).toBeEnabled()
  })

  it('drops a refused Prepare’s reason once the opponent is rolled, and keeps the round', async () => {
    // The reason was about the old matchup. Left in the pinned bar it sits over the
    // new opponent's PREPARE as if it were about that one.
    const held = "THIS ROUND IS NOT ON TONIGHT'S CARD. Backstage is still checking this round's lakehouse storage, and it opens automatically once the check answers. The other rounds are unaffected."
    vi.stubGlobal('fetch', vi.fn().mockImplementation((input: string) => {
      if (input === '/api/catalog') return Promise.resolve(jsonResponse(FALLBACK_CATALOG))
      throw new Error(`Unexpected request: ${input}`)
    }))
    vi.stubGlobal('EventSource', FakeEventSource)
    const user = userEvent.setup()
    render(<App />)

    await user.click(screen.getByRole('button', { name: /press start/i }))
    await user.click(screen.getByRole('button', { name: /choose the lead voice/i }))
    await user.click(screen.getByRole('button', { name: /add supporting lenses/i }))
    await user.click(screen.getByRole('button', { name: /reveal the fight card/i }))
    await pickRound(user, 'make_schema_change_safely')
    vi.mocked(api.allBoutStatuses).mockResolvedValue(allReadyBoutBoard({
      make_schema_change_safely: { state: 'temporarily_unavailable', can_start: false, detail: held },
    }))
    await user.click(await screen.findByRole('button', { name: /prepare fight card/i }))
    expect(await screen.findByRole('alert')).toHaveTextContent(held)

    await user.click(screen.getByRole('button', { name: /next opponent/i }))
    expect(screen.queryByRole('alert')).not.toBeInTheDocument()
    expect(screen.getByRole('button', { name: /^Round 2 ·/i })).toHaveAttribute('aria-current', 'true')
  })

  it('lets go of the round the opponent arrows held once the lead voice changes, but keeps a picked tile', async () => {
    window.history.replaceState({}, '', '/?review=1')
    vi.stubGlobal('fetch', vi.fn().mockRejectedValue(new Error('offline')))
    const user = userEvent.setup()
    render(<App />)
    const currentRound = () => document.querySelector('.ring-key[aria-current="true"]')?.getAttribute('aria-label') ?? ''
    const backToLead = async () => {
      await user.click(screen.getByRole('button', { name: /^b · back$/i }))
      await user.click(screen.getByRole('button', { name: /change lead/i }))
    }
    const toCard = async () => {
      await user.click(screen.getByRole('button', { name: /add supporting lenses/i }))
      await user.click(screen.getByRole('button', { name: /reveal the fight card/i }))
    }

    await user.click(screen.getByRole('button', { name: /press start/i }))
    await user.click(screen.getByRole('button', { name: /choose the lead voice/i }))
    await toCard()
    // 3 A.M. Sam's card recommends Round 1.
    expect(currentRound()).toMatch(/^Round 1 · /)
    // Rolling the opponent keeps the round under the presenter...
    await user.click(screen.getByRole('button', { name: /next opponent/i }))
    expect(currentRound()).toMatch(/^Round 1 · /)
    // ...but nobody chose it, so a new lead voice is recommended again: Lockjaw Lucy's Round 3.
    await backToLead()
    await user.click(screen.getByRole('radio', { name: /lockjaw lucy/i }))
    await toCard()
    expect(currentRound()).toMatch(/^Round 3 · /)

    // A tile the presenter picks stays picked through the arrows and a new lead voice.
    await pickRound(user, 'make_schema_change_safely')
    expect(currentRound()).toMatch(/^Round 2 · /)
    await user.click(screen.getByRole('button', { name: /next opponent/i }))
    await backToLead()
    await user.click(screen.getByRole('radio', { name: /lockjaw lucy/i }))
    await toCard()
    expect(currentRound()).toMatch(/^Round 2 · /)
  })

  it('refreshes a transient Round 5 identity refusal back to backstage preparation', async () => {
    const warming = allReadyBoutBoard({
      survive_connection_spike: {
        state: 'unavailable',
        can_start: false,
        detail: 'Opaque compatibility sentence that must not drive Round 5 controls',
        round5_start: {
          stage: 'rewarming',
          generation: 13,
          recovery_scheduled: null,
          cleanup_scope: null,
        },
      },
    })
    vi.mocked(api.allBoutStatuses)
      .mockResolvedValueOnce(allReadyBoutBoard())
      .mockResolvedValueOnce(allReadyBoutBoard())
      .mockResolvedValue(warming)
    const fetchMock = vi.fn().mockImplementation((input: string, init?: RequestInit) => {
      if (input === '/api/catalog') return Promise.resolve(jsonResponse(FALLBACK_CATALOG))
      if (input === '/api/sessions' && init?.method === 'POST') {
        return Promise.resolve(jsonResponse(session('draft')))
      }
      if (input.endsWith('/arm')) {
        return Promise.resolve({
          ok: false,
          status: 409,
          statusText: 'Conflict',
          json: async () => ({
            detail: 'ROUND 5 NOT STARTABLE · STAGE REWARMING · GENERATION 13 · CAN_START FALSE · WAIT FOR READY / RING_READY TRUE',
          }),
        })
      }
      throw new Error(`Unexpected request: ${input}`)
    })
    vi.stubGlobal('fetch', fetchMock)
    vi.stubGlobal('EventSource', FakeEventSource)
    const user = userEvent.setup()
    render(<App />)

    await user.click(screen.getByRole('button', { name: /press start/i }))
    await user.click(screen.getByRole('button', { name: /choose the lead voice/i }))
    await user.click(screen.getByRole('button', { name: /add supporting lenses/i }))
    await user.click(screen.getByRole('button', { name: /reveal the fight card/i }))
    await pickRound(user, 'survive_connection_spike')
    await user.click(await screen.findByRole('button', { name: /prepare fight card/i }))

    expect((await screen.findAllByText(/Round 5 is warming its connection pool and will reopen automatically/i))[0]).toBeVisible()
    expect(screen.queryByText(/can_start|stage rewarming|generation 13/i)).not.toBeInTheDocument()
    expect(screen.queryByText(/opaque compatibility sentence/i)).not.toBeInTheDocument()
    expect(screen.getByRole('button', { name: /prepare fight card/i })).toBeDisabled()
    expect(screen.queryByText(/throwaway|fight card could not be prepared/i)).not.toBeInTheDocument()
    expect(api.allBoutStatuses).toHaveBeenCalledTimes(3)
  })

  it('lets the owner release an armed Round 5 card instead of waiting out its window', async () => {
    const roundFive = FALLBACK_CATALOG.rounds.find((round) => round.id === 'survive_connection_spike')!
    const roundFiveSession = (state: DemoSession['state']): DemoSession => ({
      ...session(state),
      round: roundFive,
      armed_expires_at: state === 'armed' ? new Date(Date.now() + 180_000).toISOString() : null,
    })
    const fetchMock = vi.fn().mockImplementation((input: string, init?: RequestInit) => {
      if (input === '/api/catalog') return Promise.resolve(jsonResponse(FALLBACK_CATALOG))
      if (input === '/api/sessions' && init?.method === 'POST') {
        return Promise.resolve(jsonResponse(roundFiveSession('draft')))
      }
      if (input.endsWith('/cancel-arm')) return Promise.resolve(jsonResponse(roundFiveSession('failed')))
      if (input.endsWith('/arm')) return Promise.resolve(jsonResponse(roundFiveSession('armed')))
      throw new Error(`Unexpected request: ${input}`)
    })
    vi.stubGlobal('fetch', fetchMock)
    vi.stubGlobal('EventSource', FakeEventSource)
    const user = userEvent.setup()
    render(<App />)

    await user.click(screen.getByRole('button', { name: /press start/i }))
    await user.click(screen.getByRole('button', { name: /choose the lead voice/i }))
    await user.click(screen.getByRole('button', { name: /add supporting lenses/i }))
    await user.click(screen.getByRole('button', { name: /reveal the fight card/i }))
    await pickRound(user, 'survive_connection_spike')
    await user.click(await screen.findByRole('button', { name: /prepare fight card/i }))
    await screen.findByRole('button', { name: /ring the bell/i })

    await user.click(screen.getByRole('button', { name: /change the matchup/i }))

    expect(fetchMock).toHaveBeenCalledWith(
      '/api/sessions/session-1/cancel-arm',
      expect.objectContaining({ method: 'POST' }),
    )
    expect(await screen.findByRole('button', { name: /prepare fight card/i })).toBeInTheDocument()
    expect(fetchMock.mock.calls.some(([url]) => String(url).endsWith('/run'))).toBe(false)
  })

  it('lets the owner change the matchup on an armed card in every round, Round 1 too', async () => {
    // It was Round 5's alone; Ryan asked for it on every round's Ring the bell page.
    const fetchMock = vi.fn().mockImplementation((input: string, init?: RequestInit) => {
      if (input === '/api/catalog') return Promise.resolve(jsonResponse(FALLBACK_CATALOG))
      if (input === '/api/sessions' && init?.method === 'POST') return Promise.resolve(jsonResponse(session('draft')))
      if (input.endsWith('/cancel-arm')) return Promise.resolve(jsonResponse(session('failed')))
      if (input.endsWith('/arm')) return Promise.resolve(jsonResponse(session('armed')))
      throw new Error(`Unexpected request: ${input}`)
    })
    vi.stubGlobal('fetch', fetchMock)
    vi.stubGlobal('EventSource', FakeEventSource)
    const user = userEvent.setup()
    render(<App />)

    await user.click(screen.getByRole('button', { name: /press start/i }))
    await user.click(screen.getByRole('button', { name: /choose the lead voice/i }))
    await user.click(screen.getByRole('button', { name: /add supporting lenses/i }))
    await user.click(screen.getByRole('button', { name: /reveal the fight card/i }))
    await user.click(await screen.findByRole('button', { name: /prepare fight card/i }))
    await screen.findByRole('button', { name: /ring the bell/i })

    await user.click(screen.getByRole('button', { name: /change the matchup/i }))

    expect(fetchMock).toHaveBeenCalledWith(
      '/api/sessions/session-1/cancel-arm',
      expect.objectContaining({ method: 'POST' }),
    )
    expect(await screen.findByRole('button', { name: /prepare fight card/i })).toBeInTheDocument()
    expect(fetchMock.mock.calls.some(([url]) => String(url).endsWith('/run'))).toBe(false)
  })

  it('uses newer WARMING state when a 409 refresh returns stale READY', async () => {
    window.localStorage.setItem('lakebase-anti-demo:setup:v1', JSON.stringify({
      stage: 'setup',
      setupScene: 'card',
      competitor: 'aurora_serverless_v2',
      corners: ['performance'],
      primary: 'sre',
      secondary: [],
      roundOverride: 'survive_connection_spike',
      sound: false,
    }))
    window.history.replaceState({}, '', '/#setup/card')
    vi.useFakeTimers()
    vi.spyOn(Math, 'random').mockReturnValue(0)
    let resolveConflictRefresh!: (board: AllBoutStatus) => void
    const stalledConflictRefresh = new Promise<AllBoutStatus>((resolve) => {
      resolveConflictRefresh = resolve
    })
    const warming = allReadyBoutBoard({
      survive_connection_spike: {
        state: 'unavailable',
        can_start: false,
        detail: 'ROUND 5 NOT STARTABLE · STAGE REWARMING · GENERATION 13 · CAN_START FALSE · wait for READY / RING_READY TRUE',
      },
    })
    vi.mocked(api.allBoutStatuses)
      .mockResolvedValueOnce(allReadyBoutBoard())
      .mockResolvedValueOnce(allReadyBoutBoard())
      .mockReturnValueOnce(stalledConflictRefresh)
      .mockResolvedValue(warming)
    const fetchMock = vi.fn().mockImplementation((input: string, init?: RequestInit) => {
      if (input === '/api/catalog') return Promise.resolve(jsonResponse(FALLBACK_CATALOG))
      if (input === '/api/sessions' && init?.method === 'POST') {
        return Promise.resolve(jsonResponse(session('draft')))
      }
      if (input.endsWith('/arm')) {
        return Promise.resolve({
          ok: false,
          status: 409,
          statusText: 'Conflict',
          json: async () => ({
            detail: 'ROUND 5 NOT STARTABLE · STAGE REWARMING · GENERATION 13 · CAN_START FALSE · WAIT FOR READY / RING_READY TRUE',
          }),
        })
      }
      throw new Error(`Unexpected request: ${input}`)
    })
    vi.stubGlobal('fetch', fetchMock)
    vi.stubGlobal('EventSource', FakeEventSource)
    render(<App />)
    await act(async () => {
      await Promise.resolve()
      await Promise.resolve()
    })

    fireEvent.click(screen.getByRole('button', { name: /prepare fight card/i }))
    await act(async () => {
      await Promise.resolve()
      await Promise.resolve()
      await vi.advanceTimersByTimeAsync(1_100)
    })
    expect(api.allBoutStatuses).toHaveBeenCalledTimes(3)

    await act(async () => {
      await vi.advanceTimersByTimeAsync(2_400)
    })
    expect(api.allBoutStatuses).toHaveBeenCalledTimes(4)
    await act(async () => {
      resolveConflictRefresh(allReadyBoutBoard())
      await Promise.resolve()
      await Promise.resolve()
    })

    expect(screen.getByRole('button', { name: /prepare fight card/i })).toBeDisabled()
    expect(screen.getAllByText(/not startable.*stage rewarming.*generation 13.*can_start false/i)[0]).toBeVisible()
    expect(window.sessionStorage.getItem('lakebase-anti-demo:active-session:v1')).toBeNull()
  })

  it('uses newer READY state when prepare refresh returns stale WARMING', async () => {
    window.localStorage.setItem('lakebase-anti-demo:setup:v1', JSON.stringify({
      stage: 'setup',
      setupScene: 'card',
      competitor: 'aurora_serverless_v2',
      corners: ['performance'],
      primary: 'sre',
      secondary: [],
      roundOverride: 'survive_connection_spike',
      sound: false,
    }))
    window.history.replaceState({}, '', '/#setup/card')
    vi.useFakeTimers()
    vi.spyOn(Math, 'random').mockReturnValue(0)
    let resolvePrepareRefresh!: (board: AllBoutStatus) => void
    const stalePrepareRefresh = new Promise<AllBoutStatus>((resolve) => {
      resolvePrepareRefresh = resolve
    })
    const warming = allReadyBoutBoard({
      survive_connection_spike: {
        state: 'temporarily_unavailable',
        can_start: false,
        detail: 'ROUND 5 NOT STARTABLE · STAGE REWARMING · GENERATION 13 · CAN_START FALSE',
      },
    })
    vi.mocked(api.allBoutStatuses)
      .mockResolvedValueOnce(allReadyBoutBoard())
      .mockReturnValueOnce(stalePrepareRefresh)
      .mockResolvedValue(allReadyBoutBoard())
    const fetchMock = vi.fn().mockImplementation((input: string, init?: RequestInit) => {
      if (input === '/api/catalog') return Promise.resolve(jsonResponse(FALLBACK_CATALOG))
      if (input === '/api/sessions' && init?.method === 'POST') {
        return Promise.resolve(jsonResponse(session('draft')))
      }
      if (input.endsWith('/arm')) return new Promise(() => {})
      throw new Error(`Unexpected request: ${input}`)
    })
    vi.stubGlobal('fetch', fetchMock)
    vi.stubGlobal('EventSource', FakeEventSource)
    render(<App />)
    await act(async () => {
      await Promise.resolve()
      await Promise.resolve()
    })

    fireEvent.click(screen.getByRole('button', { name: /prepare fight card/i }))
    await act(async () => {
      await Promise.resolve()
      await Promise.resolve()
      await vi.advanceTimersByTimeAsync(3_500)
    })
    expect(api.allBoutStatuses).toHaveBeenCalledTimes(3)

    await act(async () => {
      resolvePrepareRefresh(warming)
      await Promise.resolve()
      await Promise.resolve()
    })

    expect(fetchMock.mock.calls.filter(([input, init]) => (
      input === '/api/sessions' && init?.method === 'POST'
    ))).toHaveLength(1)
  })

  it('creates and arms at most one session on a rapid prepare double-click', async () => {
    const arm = deferred<ReturnType<typeof jsonResponse>>()
    const fetchMock = vi.fn().mockImplementation((input: string, init?: RequestInit) => {
      if (input === '/api/catalog') return Promise.resolve(jsonResponse(FALLBACK_CATALOG))
      if (input === '/api/sessions' && init?.method === 'POST') {
        return Promise.resolve(jsonResponse(session('draft')))
      }
      if (input.endsWith('/arm')) return arm.promise
      throw new Error(`Unexpected request: ${input}`)
    })
    vi.stubGlobal('fetch', fetchMock)
    vi.stubGlobal('EventSource', FakeEventSource)
    const user = userEvent.setup()
    render(<App />)

    await user.click(screen.getByRole('button', { name: /press start/i }))
    await user.click(screen.getByRole('button', { name: /choose the lead voice/i }))
    await user.click(screen.getByRole('button', { name: /add supporting lenses/i }))
    await user.click(screen.getByRole('button', { name: /reveal the fight card/i }))
    await pickRound(user, 'survive_connection_spike')
    const prepare = await screen.findByRole('button', { name: /prepare fight card/i })
    fireEvent.click(prepare)
    fireEvent.click(prepare)

    await waitFor(() => expect(
      fetchMock.mock.calls.filter(([input, init]) => (
        input === '/api/sessions' && init?.method === 'POST'
      )),
    ).toHaveLength(1))
    await waitFor(() => expect(
      fetchMock.mock.calls.filter(([input]) => String(input).endsWith('/arm')),
    ).toHaveLength(1), { timeout: 2_000 })

    arm.resolve(jsonResponse(session('armed')))
    await waitFor(() => expect(
      fetchMock.mock.calls.filter(([input, init]) => (
        input === '/api/sessions' && init?.method === 'POST'
      )),
    ).toHaveLength(1))
  })

  it('clears the saved draft when a transient arm refusal arrives after unmount', async () => {
    window.localStorage.setItem('lakebase-anti-demo:setup:v1', JSON.stringify({
      stage: 'setup',
      setupScene: 'card',
      competitor: 'aurora_serverless_v2',
      corners: ['performance'],
      primary: 'sre',
      secondary: [],
      roundOverride: 'survive_connection_spike',
      sound: false,
    }))
    window.history.replaceState({}, '', '/#setup/card')
    const arm = deferred<Response>()
    const fetchMock = vi.fn().mockImplementation((input: string, init?: RequestInit) => {
      if (input === '/api/catalog') return Promise.resolve(jsonResponse(FALLBACK_CATALOG))
      if (input === '/api/sessions' && init?.method === 'POST') {
        return Promise.resolve(jsonResponse(session('draft')))
      }
      if (input.endsWith('/arm')) return arm.promise
      throw new Error(`Unexpected request: ${input}`)
    })
    vi.stubGlobal('fetch', fetchMock)
    vi.stubGlobal('EventSource', FakeEventSource)
    const rendered = render(<App />)
    await waitFor(() => expect(
      screen.getByRole('button', { name: /prepare fight card/i }),
    ).toBeEnabled())
    fireEvent.click(screen.getByRole('button', { name: /prepare fight card/i }))
    await waitFor(() => expect(
      fetchMock.mock.calls.filter(([input]) => String(input).endsWith('/arm')),
    ).toHaveLength(1), { timeout: 2_000 })
    expect(window.sessionStorage.getItem('lakebase-anti-demo:active-session:v1')).not.toBeNull()

    rendered.unmount()
    arm.resolve(new Response(
      JSON.stringify({ detail: 'ROUND 5 NOT STARTABLE · STAGE REWARMING · GENERATION 13 · CAN_START FALSE · WAIT FOR READY / RING_READY TRUE' }),
      {
        status: 409,
        statusText: 'Conflict',
        headers: { 'Content-Type': 'application/json' },
      },
    ))
    await act(async () => {
      await Promise.resolve()
      await Promise.resolve()
    })

    expect(window.sessionStorage.getItem('lakebase-anti-demo:active-session:v1')).toBeNull()
    expect(fetchMock.mock.calls.filter(([input]) => String(input).endsWith('/arm'))).toHaveLength(1)
  })

  it('locks an active round before posting without exposing its owner', async () => {
    vi.mocked(api.allBoutStatuses).mockResolvedValue(allReadyBoutBoard({
      wake_idle_app: {
        state: 'bout_in_progress',
        can_start: false,
        active_phase: 'run_committed',
        detail: 'BOUT IN PROGRESS · This round is already in use. Other rounds remain available.',
      },
    }))
    const fetchMock = vi.fn().mockImplementation((input: string, init?: RequestInit) => {
      if (input === '/api/catalog') return Promise.resolve(jsonResponse(FALLBACK_CATALOG))
      if (input === '/api/sessions' && init?.method === 'POST') return Promise.resolve(jsonResponse(session('draft')))
      if (input.endsWith('/arm')) {
        return Promise.resolve({
          ok: false,
          status: 409,
          statusText: 'Conflict',
          json: async () => ({ detail: 'BOUT IN PROGRESS · PLEASE WAIT FOR THE CURRENT VERDICT' }),
        })
      }
      throw new Error(`Unexpected request: ${input}`)
    })
    vi.stubGlobal('fetch', fetchMock)
    vi.stubGlobal('EventSource', FakeEventSource)
    const user = userEvent.setup()
    render(<App />)

    await user.click(screen.getByRole('button', { name: /press start/i }))
    await user.click(screen.getByRole('button', { name: /choose the lead voice/i }))
    await user.click(screen.getByRole('button', { name: /add supporting lenses/i }))
    await user.click(screen.getByRole('button', { name: /reveal the fight card/i }))
    const prepare = await screen.findByRole('button', { name: /prepare fight card/i })
    expect(prepare).toBeDisabled()
    expect(await screen.findByText(/bout in progress.*already in use.*other rounds remain available/i)).toBeInTheDocument()
    expect(screen.queryByText(/demo operator|operator@example\.com/i)).not.toBeInTheDocument()
    expect(fetchMock.mock.calls.some((call) => call[0] === '/api/sessions')).toBe(false)
  })

  it('polls all rounds once and keeps an unselected active round marked', async () => {
    vi.mocked(api.allBoutStatuses).mockResolvedValue(allReadyBoutBoard({
      wake_idle_app: {
        state: 'bout_in_progress',
        can_start: false,
        active_phase: 'run_committed',
        detail: 'BOUT IN PROGRESS · This round is already in use. Other rounds remain available.',
      },
    }))
    const fetchMock = vi.fn().mockImplementation((input: string) => {
      if (input === '/api/catalog') return Promise.resolve(jsonResponse(FALLBACK_CATALOG))
      throw new Error(`Unexpected request: ${input}`)
    })
    vi.stubGlobal('fetch', fetchMock)
    const user = userEvent.setup()
    render(<App />)

    await user.click(screen.getByRole('button', { name: /press start/i }))
    await user.click(screen.getByRole('button', { name: /choose the lead voice/i }))
    await user.click(screen.getByRole('button', { name: /add supporting lenses/i }))
    await user.click(screen.getByRole('button', { name: /reveal the fight card/i }))

    expect(await screen.findByRole('button', { name: /prepare fight card/i })).toBeDisabled()
    await waitFor(() => expect(refusalOnScreen()).toMatch(/bout in progress/i))
    expect(api.allBoutStatuses).toHaveBeenCalledTimes(1)
    expect(api.boutStatus).not.toHaveBeenCalled()
    await waitFor(() => expect(laneLinesOnScreen()[0]).toBe('BOUT IN PROGRESS'))
    expect(laneLinesOnScreen()[0]).not.toMatch(/both corners timed/i)
    expect(laneLinesOnScreen().slice(1)).not.toContain('BOUT IN PROGRESS')
    expect('BOUT IN PROGRESS'.length).toBeLessThanOrEqual(
      Math.min(...laneLinesOnScreen().slice(1).map((line) => line.length)),
    )

    await pickRound(user, 'make_schema_change_safely')
    expect(screen.getByRole('button', { name: /prepare fight card/i })).toBeEnabled()
    expect(refusalOnScreen()).toBe('')
    expect(laneLinesOnScreen()[0]).toBe('BOUT IN PROGRESS')
  })

  it('marks an active Round 1 on initial mount while Round 5 is selected', async () => {
    window.localStorage.setItem('lakebase-anti-demo:setup:v1', JSON.stringify({
      stage: 'setup',
      setupScene: 'card',
      competitor: 'aurora_serverless_v2',
      corners: ['performance'],
      primary: 'sre',
      secondary: [],
      roundOverride: 'survive_connection_spike',
      sound: false,
    }))
    window.history.replaceState({}, '', '/#setup/card')
    vi.mocked(api.allBoutStatuses).mockResolvedValue(allReadyBoutBoard({
      wake_idle_app: {
        state: 'bout_in_progress',
        can_start: false,
        active_phase: 'run_committed',
        detail: 'BOUT IN PROGRESS · This round is already in use. Other rounds remain available.',
      },
    }))
    vi.stubGlobal('fetch', vi.fn().mockImplementation((input: string) => {
      if (input === '/api/catalog') return Promise.resolve(jsonResponse(FALLBACK_CATALOG))
      throw new Error(`Unexpected request: ${input}`)
    }))

    render(<App />)

    const roundOne = await screen.findByRole('button', { name: /^Round 1 ·/i })
    const roundFive = screen.getByRole('button', { name: /^Round 5 ·/i })
    expect(roundOne).toHaveAttribute('aria-current', 'false')
    expect(roundFive).toHaveAttribute('aria-current', 'true')
    expect(within(roundOne).getByText('BOUT IN PROGRESS')).toBeVisible()
    expect(api.allBoutStatuses).toHaveBeenCalledTimes(1)
    expect(api.boutStatus).not.toHaveBeenCalled()
  })

  it('broad-polls ready to active to cleanup to ready without selection', async () => {
    window.localStorage.setItem('lakebase-anti-demo:setup:v1', JSON.stringify({
      stage: 'setup',
      setupScene: 'card',
      competitor: 'aurora_serverless_v2',
      corners: ['performance'],
      primary: 'sre',
      secondary: [],
      roundOverride: 'survive_connection_spike',
      sound: false,
    }))
    window.history.replaceState({}, '', '/#setup/card')
    vi.useFakeTimers()
    vi.spyOn(Math, 'random').mockReturnValue(1)
    const boards = [
      allReadyBoutBoard(),
      allReadyBoutBoard({
        wake_idle_app: {
          state: 'bout_in_progress',
          can_start: false,
          active_phase: 'run_committed',
        },
        put_model_score_in_app: {
          state: 'bout_in_progress',
          can_start: false,
          active_phase: 'run_committed',
        },
      }),
      allReadyBoutBoard({
        wake_idle_app: {
          state: 'cleanup_in_progress',
          can_start: false,
          active_phase: 'cooldown',
        },
      }),
      allReadyBoutBoard(),
    ]
    let boardRead = 0
    vi.mocked(api.allBoutStatuses).mockImplementation(async () => (
      boards[Math.min(boardRead++, boards.length - 1)]
    ))
    vi.stubGlobal('fetch', vi.fn().mockImplementation((input: string) => {
      if (input === '/api/catalog') return Promise.resolve(jsonResponse(FALLBACK_CATALOG))
      throw new Error(`Unexpected request: ${input}`)
    }))

    render(<App />)
    await act(async () => {
      await Promise.resolve()
      await Promise.resolve()
    })
    expect(api.allBoutStatuses).toHaveBeenCalledTimes(1)
    expect(screen.getByRole('button', { name: /^Round 5 ·/i })).toHaveAttribute('aria-current', 'true')

    await act(async () => {
      await vi.advanceTimersByTimeAsync(4_500)
    })
    expect(api.allBoutStatuses).toHaveBeenCalledTimes(2)
    expect(laneLinesOnScreen()[0]).toBe('BOUT IN PROGRESS')
    expect(laneLinesOnScreen()[3]).toBe('BOUT IN PROGRESS')
    expect(screen.getByRole('button', { name: /^Round 5 ·/i })).toHaveAttribute('aria-current', 'true')

    fireEvent.click(screen.getByRole('button', { name: /^Round 2 ·/i }))
    expect(screen.getByRole('button', { name: /^Round 2 ·/i })).toHaveAttribute('aria-current', 'true')
    expect(laneLinesOnScreen()[0]).toBe('BOUT IN PROGRESS')
    expect(laneLinesOnScreen()[3]).toBe('BOUT IN PROGRESS')

    await act(async () => {
      await vi.advanceTimersByTimeAsync(3_500)
    })
    expect(api.allBoutStatuses).toHaveBeenCalledTimes(3)
    expect(within(screen.getByRole('button', { name: /^Round 1 ·/i })).getByText('CLEANUP IN PROGRESS')).toBeVisible()
    expect(screen.getByRole('button', { name: /^Round 2 ·/i })).toHaveAttribute('aria-current', 'true')

    await act(async () => {
      await vi.advanceTimersByTimeAsync(3_500)
    })
    expect(api.allBoutStatuses).toHaveBeenCalledTimes(4)
    expect(screen.queryByText('CLEANUP IN PROGRESS')).not.toBeInTheDocument()
    expect(laneLinesOnScreen()).not.toContain('BOUT IN PROGRESS')
    expect(api.boutStatus).not.toHaveBeenCalled()
  })

  it('does not let a stalled prepare READY authorize after a newer WARMING response', async () => {
    window.localStorage.setItem('lakebase-anti-demo:setup:v1', JSON.stringify({
      stage: 'setup',
      setupScene: 'card',
      competitor: 'aurora_serverless_v2',
      corners: ['performance'],
      primary: 'sre',
      secondary: [],
      roundOverride: 'survive_connection_spike',
      sound: false,
    }))
    window.history.replaceState({}, '', '/#setup/card')
    vi.useFakeTimers()
    vi.spyOn(Math, 'random').mockReturnValue(0)
    let resolvePrepare!: (board: AllBoutStatus) => void
    const stalledPrepare = new Promise<AllBoutStatus>((resolve) => { resolvePrepare = resolve })
    const warming = allReadyBoutBoard({
      survive_connection_spike: {
        state: 'unavailable',
        can_start: false,
        detail: 'ROUND 5 NOT STARTABLE · STAGE REWARMING · GENERATION 13 · CAN_START FALSE · wait for READY / RING_READY TRUE',
      },
    })
    vi.mocked(api.allBoutStatuses)
      .mockResolvedValueOnce(allReadyBoutBoard())
      .mockReturnValueOnce(stalledPrepare)
      .mockResolvedValue(warming)
    const fetchMock = vi.fn().mockImplementation((input: string) => {
      if (input === '/api/catalog') return Promise.resolve(jsonResponse(FALLBACK_CATALOG))
      throw new Error(`Unexpected request: ${input}`)
    })
    vi.stubGlobal('fetch', fetchMock)

    render(<App />)
    await act(async () => {
      await Promise.resolve()
      await Promise.resolve()
    })
    const prepare = screen.getByRole('button', { name: /prepare fight card/i })
    expect(prepare).toBeEnabled()
    fireEvent.click(prepare)
    await act(async () => {
      await Promise.resolve()
      await Promise.resolve()
    })
    expect(api.allBoutStatuses).toHaveBeenCalledTimes(2)

    await act(async () => {
      await vi.advanceTimersByTimeAsync(3_500)
    })
    expect(api.allBoutStatuses).toHaveBeenCalledTimes(3)
    expect(prepare).toBeDisabled()

    await act(async () => {
      resolvePrepare(allReadyBoutBoard())
      await Promise.resolve()
      await Promise.resolve()
    })
    expect(prepare).toBeDisabled()
    expect(screen.getAllByText(/not startable.*stage rewarming.*generation 13.*can_start false/i)[0]).toBeVisible()
    expect(
      fetchMock.mock.calls.some(([input, init]) => (
        input === '/api/sessions' && init?.method === 'POST'
      )),
    ).toBe(false)

    await act(async () => {
      await vi.advanceTimersByTimeAsync(2_499)
    })
    expect(api.allBoutStatuses).toHaveBeenCalledTimes(3)
    await act(async () => {
      await vi.advanceTimersByTimeAsync(1)
    })
    expect(api.allBoutStatuses).toHaveBeenCalledTimes(4)
  })

  it('preserves the last broad status through errors and retries safely', async () => {
    window.localStorage.setItem('lakebase-anti-demo:setup:v1', JSON.stringify({
      stage: 'setup',
      setupScene: 'card',
      competitor: 'aurora_serverless_v2',
      corners: ['performance'],
      primary: 'sre',
      secondary: [],
      roundOverride: 'survive_connection_spike',
      sound: false,
    }))
    window.history.replaceState({}, '', '/#setup/card')
    vi.useFakeTimers()
    vi.spyOn(Math, 'random').mockReturnValue(1)
    const active = allReadyBoutBoard({
      wake_idle_app: {
        state: 'bout_in_progress',
        can_start: false,
        active_phase: 'run_committed',
      },
    })
    let boardRead = 0
    vi.mocked(api.allBoutStatuses).mockImplementation(async () => {
      boardRead += 1
      if (boardRead === 1) return active
      if (boardRead === 2 || boardRead === 3) throw new Error('temporary status failure')
      return allReadyBoutBoard()
    })
    vi.stubGlobal('fetch', vi.fn().mockImplementation((input: string) => {
      if (input === '/api/catalog') return Promise.resolve(jsonResponse(FALLBACK_CATALOG))
      throw new Error(`Unexpected request: ${input}`)
    }))

    render(<App />)
    await act(async () => {
      await Promise.resolve()
      await Promise.resolve()
    })
    expect(laneLinesOnScreen()[0]).toBe('BOUT IN PROGRESS')

    await act(async () => {
      await vi.advanceTimersByTimeAsync(3_500)
    })
    expect(api.allBoutStatuses).toHaveBeenCalledTimes(2)
    expect(laneLinesOnScreen()[0]).toBe('BOUT IN PROGRESS')

    await act(async () => {
      await vi.advanceTimersByTimeAsync(4_000)
    })
    expect(api.allBoutStatuses).toHaveBeenCalledTimes(3)
    expect(laneLinesOnScreen()[0]).toBe('BOUT IN PROGRESS')
    expect(screen.getByText(/server connected/i)).toBeVisible()
    expect(screen.getByRole('button', { name: /prepare fight card/i })).toBeDisabled()
    expect(refusalOnScreen()).toMatch(/status stale/i)

    await act(async () => {
      await vi.advanceTimersByTimeAsync(4_000)
    })
    expect(api.allBoutStatuses).toHaveBeenCalledTimes(4)
    expect(laneLinesOnScreen()).not.toContain('BOUT IN PROGRESS')
    expect(api.boutStatus).not.toHaveBeenCalled()
  })

  it('keeps a stale board fail-closed after catalog refreshes succeed', async () => {
    window.localStorage.setItem('lakebase-anti-demo:setup:v1', JSON.stringify({
      stage: 'setup',
      setupScene: 'card',
      competitor: 'aurora_serverless_v2',
      corners: ['performance'],
      primary: 'sre',
      secondary: [],
      roundOverride: 'wake_idle_app',
      sound: false,
    }))
    window.history.replaceState({}, '', '/#setup/card')
    vi.useFakeTimers()
    vi.spyOn(Math, 'random').mockReturnValue(1)
    let reads = 0
    vi.mocked(api.allBoutStatuses).mockImplementation(async () => {
      reads += 1
      if (reads === 1) return allReadyBoutBoard()
      throw new ApiError('Board unavailable', 503)
    })
    vi.stubGlobal('fetch', vi.fn().mockImplementation((input: string) => {
      if (input === '/api/catalog') return Promise.resolve(jsonResponse(FALLBACK_CATALOG))
      throw new Error(`Unexpected request: ${input}`)
    }))

    render(<App />)
    await act(async () => {
      await Promise.resolve()
      await Promise.resolve()
    })
    expect(screen.getByRole('button', { name: /prepare fight card/i })).toBeEnabled()

    await act(async () => {
      await vi.advanceTimersByTimeAsync(4_500)
    })
    expect(screen.getByRole('button', { name: /prepare fight card/i })).toBeDisabled()
    expect(refusalOnScreen()).toMatch(/status stale|board answers/i)

    await act(async () => {
      await vi.advanceTimersByTimeAsync(25_500)
    })
    expect(screen.getByText(/server connected/i)).toBeVisible()
    expect(screen.getByRole('button', { name: /prepare fight card/i })).toBeDisabled()
  })

  it('shows another viewer the same active round with one broad request per mount', async () => {
    window.localStorage.setItem('lakebase-anti-demo:setup:v1', JSON.stringify({
      stage: 'setup',
      setupScene: 'card',
      competitor: 'aurora_serverless_v2',
      corners: ['performance'],
      primary: 'sre',
      secondary: [],
      roundOverride: 'survive_connection_spike',
      sound: false,
    }))
    window.history.replaceState({}, '', '/#setup/card')
    vi.mocked(api.allBoutStatuses).mockResolvedValue(allReadyBoutBoard({
      wake_idle_app: {
        state: 'bout_in_progress',
        can_start: false,
        active_phase: 'run_committed',
      },
    }))
    vi.stubGlobal('fetch', vi.fn().mockImplementation((input: string) => {
      if (input === '/api/catalog') return Promise.resolve(jsonResponse(FALLBACK_CATALOG))
      throw new Error(`Unexpected request: ${input}`)
    }))

    const firstViewer = render(<App />)
    const secondViewer = render(<App />)

    await waitFor(() => {
      expect(within(firstViewer.container).getByRole('button', { name: /^Round 1 ·/i })).toHaveTextContent('BOUT IN PROGRESS')
      expect(within(secondViewer.container).getByRole('button', { name: /^Round 1 ·/i })).toHaveTextContent('BOUT IN PROGRESS')
    })
    expect(api.allBoutStatuses).toHaveBeenCalledTimes(2)
    expect(api.boutStatus).not.toHaveBeenCalled()
  })

  it('ticks in the ring for presentation, then replaces both clocks with server-verified times', async () => {
    const running = session('running')
    const analyst = FALLBACK_CATALOG.personas.find((persona) => persona.id === 'data_analyst')!
    const executive = FALLBACK_CATALOG.personas.find((persona) => persona.id === 'executive')!
    const verified: DemoSession = {
      ...session('verified'),
      secondary_personas: [analyst, executive],
      corners: ['cost', 'simplicity', 'performance'],
      lanes: {
        lakebase: {
          ...running.lanes.lakebase,
          state: 'verified',
          elapsed_ms: 842.6,
          attempts: 1,
          status: 'Transaction verified',
        },
        competitor: {
          ...running.lanes.competitor,
          state: 'verified',
          elapsed_ms: 1288.3,
          attempts: 1,
          status: 'Transaction verified',
        },
      },
      remembered_result: 'LAKEBASE WINS BY 0.45s',
    }
    const fetchMock = vi.fn().mockImplementation((input: string, init?: RequestInit) => {
      if (input === '/api/catalog') return Promise.resolve(jsonResponse(FALLBACK_CATALOG))
      if (input === '/api/sessions' && init?.method === 'POST') return Promise.resolve(jsonResponse(session('draft')))
      if (input.endsWith('/arm')) return Promise.resolve(jsonResponse(session('armed')))
      if (input.endsWith('/run')) return Promise.resolve(jsonResponse(running))
      throw new Error(`Unexpected request: ${input}`)
    })
    vi.stubGlobal('fetch', fetchMock)
    vi.stubGlobal('EventSource', FakeEventSource)
    const user = userEvent.setup()
    render(<App />)

    await user.click(screen.getByRole('button', { name: /press start/i }))
    await user.click(screen.getByRole('button', { name: /choose the lead voice/i }))
    await user.click(screen.getByRole('button', { name: /add supporting lenses/i }))
    await user.click(screen.getByRole('button', { name: /reveal the fight card/i }))
    await user.click(await screen.findByRole('button', { name: /prepare fight card/i }))
    await user.click(await screen.findByRole('button', { name: /ring the bell/i }))

    const lakebaseLane = await screen.findByLabelText('Lakebase result')
    const liveClock = lakebaseLane.querySelector('.lane-time')
    expect(liveClock).toHaveTextContent('0.00s')
    await waitFor(() => expect(liveClock).not.toHaveTextContent('0.00s'))

    let source = FakeEventSource.instances.at(-1)!
    source.onerror?.()
    expect(await screen.findByRole('alert')).toHaveTextContent(/live evidence stream interrupted/i)
    await waitFor(() => expect(FakeEventSource.instances.length).toBeGreaterThan(1))
    source = FakeEventSource.instances.at(-1)!
    source.open()
    source.emit({
      sequence: 8,
      event: 'lane_update',
      occurred_at: '2026-08-17T00:00:00.842Z',
      payload: {
        lane_id: 'lakebase',
        state: 'verified',
        attempts: 1,
        elapsed_ms: 842.6,
        status: 'Transaction verified',
      },
    })

    await waitFor(() => expect(lakebaseLane.querySelector('.lane-time')).toHaveTextContent('0.84s'))
    expect(screen.queryByText(/live evidence stream interrupted/i)).not.toBeInTheDocument()
    source.emit({
      sequence: 7,
      event: 'lane_update',
      occurred_at: '2026-08-17T00:00:00.700Z',
      payload: {
        lane_id: 'lakebase', state: 'connecting', attempts: 1,
        elapsed_ms: 700, status: 'Stale event must be ignored', error: 'stale error',
      },
    })
    expect(lakebaseLane).toHaveAttribute('data-state', 'verified')
    expect(lakebaseLane).not.toHaveTextContent(/stale event|stale error/i)
    await new Promise((resolve) => window.setTimeout(resolve, 100))
    expect(lakebaseLane.querySelector('.lane-time')).toHaveTextContent('0.84s')
    expect(screen.getByLabelText('Aurora Serverless v2 result').querySelector('.lane-time')).not.toHaveTextContent('0.00s')

    audioMocks.stopOriginalRoundTheme.mockClear()
    source.emit({
      sequence: 9,
      event: 'run_finished',
      occurred_at: '2026-08-17T00:00:01Z',
      payload: { state: 'verified', session: verified },
    })

    expect(await screen.findByText('LAKEBASE WINS BY 0.45s')).toBeInTheDocument()
    await waitFor(() => expect(audioMocks.stopOriginalRoundTheme).toHaveBeenCalledTimes(1))
    const starredRedo = screen.getByRole('button', { name: /re-do round/i })
    expect(starredRedo).toHaveTextContent('★ SHOW · RE-DO ROUND')
    // The finished screen prints no fair-start contract under its verdict.
    expect(screen.queryByText(/same db region · same data · same client · same transaction · same verification/i)).not.toBeInTheDocument()
    // The strip is a roster, not a briefing: header, portraits, name and role.
    // The sentences it used to print are asserted below, on the overlay that
    // still carries them.
    const ringsideMeanings = screen.getByLabelText(/what the result means at ringside/i)
    expect(ringsideMeanings).toHaveTextContent(/why this matters at ringside/i)
    expect(ringsideMeanings).toHaveTextContent(/cost \+ simplicity \+ performance/i)
    expect(ringsideMeanings).toHaveTextContent(/3 a\.m\. sam · sre/i)
    expect(ringsideMeanings).toHaveTextContent(/count query · data analyst/i)
    expect(ringsideMeanings).toHaveTextContent(/the big why · executive/i)
    expect(ringsideMeanings.querySelectorAll('img')).toHaveLength(3)
    expect(ringsideMeanings.querySelector('p')).toBeNull()
    expect(ringsideMeanings).not.toHaveTextContent(/on-call gets a tested database-action recovery signal from the transaction itself/i)
    expect(ringsideMeanings).not.toHaveTextContent(/idle infrastructure returned to useful work without an operator in the loop/i)
    // The per-corner evidence row is gone outright, along with the yellow label
    // block that used to render illegibly inside it.
    expect(ringsideMeanings.querySelector('.ringside-priority-evidence')).toBeNull()
    expect(screen.queryByLabelText(/selected priority evidence/i)).not.toBeInTheDocument()
    expect(ringsideMeanings).not.toHaveTextContent(/commit \+ read-back/i)
    // Cleanup is clear here, so the actions row owns the way into the overlay
    // and the strip does not duplicate it.
    expect(ringsideMeanings.querySelector('.ringside-meanings-explain')).toBeNull()
    expect(lakebaseLane.querySelector('.lane-time')).toHaveTextContent('0.84s')
    expect(screen.getByLabelText('Aurora Serverless v2 result').querySelector('.lane-time')).toHaveTextContent('1.29s')
    expect(screen.getByRole('button', { name: /re-do round/i })).toBeInTheDocument()

    const replayTrigger = screen.getByRole('button', { name: /instant replay/i })
    await user.click(replayTrigger)
    const replay = await screen.findByRole('dialog', { name: /wake this idle app/i })
    const replayStory = within(replay).getByLabelText('Play-by-play')
    expect(replayStory).toHaveTextContent(/Bell\. Both databases are asleep, and the same connection goes in on both/i)
    expect(replayStory).toHaveTextContent(/0\.84s.*Lakebase.*Awake\. The same transaction committed and read back\. Clock stops/i)
    expect(replayStory).toHaveTextContent(/1\.29s.*Aurora Serverless v2.*Awake\. The same transaction committed and read back\. Clock stops/i)
    expect(replayStory).toHaveTextContent(/Final call.*Lakebase was awake and committing in 0\.84s/i)
    // Each figure appears on the scoreboard, in its call's gutter, and highlighted in the final call.
    expect(within(replayStory).getAllByText('0.84s')).toHaveLength(3)
    expect(within(replayStory).getAllByText('1.29s')).toHaveLength(3)
    expect(within(replay).getByText(/RDS\.DescribeDBClusters/i)).not.toBeVisible()
    await user.click(within(replay).getByText(/view full evidence/i))
    const startCalls = within(replay).getByText(/both control planes proved genuine scale zero/i).closest('.replay-evidence-step')!
    expect(startCalls).toHaveTextContent(/databricks postgres get-endpoint <endpoint> -o json/i)
    expect(startCalls).toHaveTextContent(/RDS\.DescribeDBClusters/i)
    expect(startCalls).toHaveTextContent(/CloudWatch\.GetMetricStatistics/i)
    const transactionCalls = within(replay).getByText(/committed a unique nonce/i).closest('.replay-evidence-step')!
    expect(transactionCalls).toHaveTextContent(/PostgreSQL wire—not a cloud API/i)
    expect(transactionCalls).toHaveTextContent(/INSERT INTO public\.anti_demo_probe/i)
    await user.keyboard('{Escape}')
    expect(screen.queryByRole('dialog', { name: /wake this idle app/i })).not.toBeInTheDocument()
    await waitFor(() => expect(replayTrigger).toHaveFocus())

    const explainTrigger = screen.getByRole('button', { name: /explain to the room/i })
    await user.click(explainTrigger)
    const ringsideTake = await screen.findByRole('dialog', { name: /for the sre/i })
    const priorities = within(ringsideTake).getByLabelText('Room priorities')
    expect(priorities.children).toHaveLength(3)
    expect(priorities).toHaveTextContent(/cost.*simplicity.*performance/i)
    expect(ringsideTake.querySelectorAll('.ringside-cue')).toHaveLength(4)
    expect(ringsideTake.querySelector('details')).toBeNull()
    expect(ringsideTake.querySelector('.ringside-priority-grid')).toBeNull()
    // The result leads, with the bout's numbers in a sentence a person would say.
    expect(ringsideTake).toHaveTextContent(
      /what happened.*both databases were asleep at the bell.*lakebase was awake and committing in 0\.84s.*aurora serverless v2 took 1\.29s.*the database alone/i,
    )
    expect(ringsideTake).toHaveTextContent(
      /why it matters to you.*first request after a quiet stretch is the one that trips a timeout alert/i,
    )
    // All three priorities were picked, so all three rows appear, cost first.
    const lensLabels = [...ringsideTake.querySelectorAll('.ringside-lenses li b')].map((label) => label.textContent)
    expect(lensLabels).toEqual(['cost', 'simplicity', 'performance'])
    expect(ringsideTake).toHaveTextContent(/aurora's floor is five times longer than lakebase's/i)
    expect(ringsideTake).toHaveTextContent(/ask the room.*what's your alert threshold on that first request/i)
    const sreTab = within(ringsideTake).getByRole('tab', { name: /^sre$/i })
    const close = within(ringsideTake).getByRole('button', { name: /back to the ring/i })
    expect(sreTab).toHaveFocus()
    await user.keyboard('{Shift>}{Tab}{/Shift}')
    expect(close).toHaveFocus()
    await user.keyboard('{Tab}')
    expect(sreTab).toHaveFocus()

    await user.click(within(ringsideTake).getByRole('tab', { name: /^data analyst$/i }))
    expect(ringsideTake).toHaveAccessibleName(/for the data analyst/i)
    expect(ringsideTake).toHaveTextContent(
      /why it matters to you.*dashboard that loads slow at 8 AM is usually waiting on a database that went to sleep overnight/i,
    )
    expect(ringsideTake).toHaveTextContent(/ask the room.*how long do people wait on the first query of the morning/i)
    // The result is the bout's, so it does not move when the person does.
    expect(ringsideTake).toHaveTextContent(/lakebase was awake and committing in 0\.84s/i)
    await user.click(within(ringsideTake).getByRole('tab', { name: /^executive$/i }))
    expect(ringsideTake).toHaveAccessibleName(/for the executive/i)
    expect(ringsideTake).toHaveTextContent(/why it matters to you.*databases that idle cost less, if they come back fast enough.*24-hour bill/i)
    expect(ringsideTake).toHaveTextContent(/ask the room.*what's a few seconds of wait worth against paying for an idle database all month\?/i)
    expect(ringsideTake).not.toHaveTextContent(
      /proof scope|success measure|point to the proof|they care about|pricing receipt|configured compute/i,
    )
    await user.keyboard('{Escape}')
    expect(screen.queryByRole('dialog', { name: /for the/i })).not.toBeInTheDocument()
    await waitFor(() => expect(explainTrigger).toHaveFocus())

    const costTrigger = screen.getByRole('button', { name: /what it cost/i })
    await user.click(costTrigger)
    expect(await screen.findByRole('dialog', { name: /bill does not stop/i })).toBeInTheDocument()
    await user.keyboard('{Escape}')
    expect(screen.queryByRole('dialog', { name: /bill does not stop/i })).not.toBeInTheDocument()
    await waitFor(() => expect(costTrigger).toHaveFocus())

    expect(screen.getByRole('button', { name: /share the receipt/i })).toBeInTheDocument()
    stubReceiptCanvas()
    const shareTrigger = screen.getByRole('button', { name: /share the receipt/i })
    await user.click(shareTrigger)
    const receipt = await screen.findByRole('dialog', { name: /share the proof/i })
    const poster = within(receipt).getByLabelText(/verified result poster preview/i)
    expect(within(poster).getByLabelText(/lakebase receipt result/i)).toHaveTextContent('0.84s')
    expect(within(poster).getByLabelText(/aurora serverless v2 receipt result/i)).toHaveTextContent('1.29s')
    expect(poster).toHaveTextContent(/one live run.*not a benchmark/i)
    expect(within(receipt).getByRole('button', { name: /copy caption/i })).toBeInTheDocument()
    expect(await within(receipt).findByRole('button', { name: /prepare linkedin post/i })).toBeInTheDocument()
    expect(receipt).not.toHaveTextContent(/caption copied with the post kit/i)
    expect(receipt).not.toHaveTextContent(/127\.0\.0\.1|localhost/i)
    expect(receipt).not.toHaveTextContent(/try the same round yourself/i)
    await user.keyboard('{Escape}')
    expect(screen.queryByRole('dialog', { name: /share the proof/i })).not.toBeInTheDocument()
    await waitFor(() => expect(shareTrigger).toHaveFocus())

    await user.click(screen.getByRole('button', { name: /next round/i }))
    expect(screen.getByText(/· round \d+ of six/i)).toBeInTheDocument()
    expect(screen.getByRole('heading', { name: /make this schema change safely/i })).toBeInTheDocument()
  })

  it('share modal: health-bars is the default, and the selector switches to knockout with no stale card', async () => {
    const running = session('running')
    const verified: DemoSession = {
      ...session('verified'),
      lanes: {
        lakebase: { ...running.lanes.lakebase, state: 'verified', elapsed_ms: 842.6, attempts: 1, status: 'Transaction verified' },
        competitor: { ...running.lanes.competitor, state: 'verified', elapsed_ms: 1288.3, attempts: 1, status: 'Transaction verified' },
      },
      remembered_result: 'LAKEBASE WINS BY 0.45s',
    }
    const fetchMock = vi.fn().mockImplementation((input: string, init?: RequestInit) => {
      if (input === '/api/catalog') return Promise.resolve(jsonResponse(FALLBACK_CATALOG))
      if (input === '/api/sessions' && init?.method === 'POST') return Promise.resolve(jsonResponse(session('draft')))
      if (input.endsWith('/arm')) return Promise.resolve(jsonResponse(session('armed')))
      if (input.endsWith('/run')) return Promise.resolve(jsonResponse(running))
      throw new Error(`Unexpected request: ${input}`)
    })
    vi.stubGlobal('fetch', fetchMock)
    vi.stubGlobal('EventSource', FakeEventSource)
    const user = userEvent.setup()

    // Distinct, ordered object URLs so a stale preview would be observable, and
    // the download/clipboard plumbing the Prepare button needs.
    let urlSeq = 0
    const createObjectURL = vi.fn(() => `blob:card-${++urlSeq}`)
    const revokeObjectURL = vi.fn()
    Object.defineProperty(URL, 'createObjectURL', { configurable: true, value: createObjectURL })
    Object.defineProperty(URL, 'revokeObjectURL', { configurable: true, value: revokeObjectURL })
    const writeText = vi.fn().mockResolvedValue(undefined)
    Object.defineProperty(navigator, 'clipboard', { configurable: true, value: { writeText } })
    const downloadClick = vi.spyOn(HTMLAnchorElement.prototype, 'click').mockImplementation(() => undefined)
    vi.spyOn(window, 'open').mockReturnValue(null)
    stubReceiptCanvas()

    render(<App />)
    await user.click(screen.getByRole('button', { name: /press start/i }))
    await user.click(screen.getByRole('button', { name: /choose the lead voice/i }))
    await user.click(screen.getByRole('button', { name: /add supporting lenses/i }))
    await user.click(screen.getByRole('button', { name: /reveal the fight card/i }))
    await user.click(await screen.findByRole('button', { name: /prepare fight card/i }))
    await user.click(await screen.findByRole('button', { name: /ring the bell/i }))
    const source = FakeEventSource.instances.at(-1)!
    source.open()
    source.emit({
      sequence: 9,
      event: 'run_finished',
      occurred_at: '2026-08-17T00:00:01Z',
      payload: { state: 'verified', session: verified },
    })
    expect(await screen.findByText('LAKEBASE WINS BY 0.45s')).toBeInTheDocument()

    const openShare = () => user.click(screen.getByRole('button', { name: /share the receipt/i }))
    await openShare()
    let receipt = await screen.findByRole('dialog', { name: /share the proof/i })

    // Outside the Halloween season (where the test setup keeps the clock) there is no
    // Halloween box at all.
    expect(within(receipt).queryByRole('checkbox', { name: /halloween/i })).not.toBeInTheDocument()

    // Default is Health Bars, with the PNG preview already rendered.
    const group = within(receipt).getByRole('group', { name: /share card style/i })
    const healthBtn = within(group).getByRole('button', { name: /health bars/i })
    const knockoutBtn = within(group).getByRole('button', { name: /knockout/i })
    expect(healthBtn).toHaveAttribute('aria-pressed', 'true')
    expect(knockoutBtn).toHaveAttribute('aria-pressed', 'false')
    await within(receipt).findByRole('img', { name: /result card exactly as it will post/i })
    const healthCanvas = canvasRecordingWithText(/^ONE LIVE RUN · NOT A BENCHMARK$/)
    expect(healthCanvas, 'health-bars canvas was not drawn').toBeDefined()
    expect(canvasTexts(healthCanvas!)).toEqual(expect.arrayContaining([
      'LAKEBASE',
      'ONE LIVE RUN · NOT A BENCHMARK',
      "DON'T TRUST THIS POST. RING THE BELL YOURSELF.",
    ]))
    const healthBarFills = healthCanvas!.operations
      .filter(isFillRect)
      .filter((operation) => operation.x === 163 && operation.height === 54)
      .map((operation) => ({
        corner: operation.fillStyle,
        y: operation.y,
        width: operation.width,
      }))
    // 842.6ms / 1288.3ms fills 637px of the 974px track. The slower
    // competitor fills the whole track; swapping these widths reverses the card.
    expect(healthBarFills).toEqual([
      { corner: '#e8482e', y: 219, width: 637 },
      { corner: '#4a83e8', y: 335, width: 974 },
    ])

    // A status set, then a style switch clears it and swaps the layout.
    await user.click(within(receipt).getByRole('button', { name: /copy caption/i }))
    expect(receipt).toHaveTextContent(/caption copied/i)
    const urlsBeforeSwitch = createObjectURL.mock.calls.length
    await user.click(knockoutBtn)
    expect(knockoutBtn).toHaveAttribute('aria-pressed', 'true')
    expect(healthBtn).toHaveAttribute('aria-pressed', 'false')
    expect(receipt).not.toHaveTextContent(/caption copied/i)
    // A fresh object URL is minted for the knockout PNG and the previous one is
    // revoked, so the preview never shows a stale image.
    await waitFor(() => expect(createObjectURL.mock.calls.length).toBeGreaterThan(urlsBeforeSwitch))
    await waitFor(() => expect(revokeObjectURL).toHaveBeenCalled())
    const knockoutCanvas = getCanvasRecordings().at(-1)
    expect(knockoutCanvas).not.toBe(healthCanvas)
    expect(canvasTexts(knockoutCanvas!)).toEqual(expect.arrayContaining([
      'ONE LIVE RUN',
      'NOT A BENCHMARK',
      "DON'T TRUST THIS POST.",
      'RING THE BELL YOURSELF.',
    ]))
    expect(knockoutCanvas!.operations.some(
      (operation) => operation.kind === 'fillText' && /1[0-9]{2}px/.test(operation.font),
    )).toBe(true)

    // The prepared download filename reflects the chosen style.
    const prepare = within(receipt).getByRole('button', { name: /prepare linkedin post/i })
    await waitFor(() => expect(prepare).toBeEnabled())
    await user.click(prepare)
    const knockoutAnchor = downloadClick.mock.instances.at(-1) as unknown as HTMLAnchorElement
    expect(knockoutAnchor.download).toMatch(/-knockout\.png$/)

    // Keyboard activation switches back to Health Bars (rapid re-switch is safe).
    healthBtn.focus()
    await user.keyboard('{Enter}')
    expect(healthBtn).toHaveAttribute('aria-pressed', 'true')
    await waitFor(() => expect(within(receipt).getByRole('button', { name: /prepare linkedin post/i })).toBeEnabled())
    await user.click(within(receipt).getByRole('button', { name: /prepare linkedin post/i }))
    const healthAnchor = downloadClick.mock.instances.at(-1) as unknown as HTMLAnchorElement
    expect(healthAnchor.download).toMatch(/-health-bars\.png$/)

    // Reopening the modal resets the default back to Health Bars.
    await user.keyboard('{Escape}')
    await waitFor(() => expect(screen.queryByRole('dialog', { name: /share the proof/i })).not.toBeInTheDocument())
    await openShare()
    receipt = await screen.findByRole('dialog', { name: /share the proof/i })
    expect(within(receipt).getByRole('button', { name: /health bars/i })).toHaveAttribute('aria-pressed', 'true')
    expect(within(receipt).getByRole('button', { name: /knockout/i })).toHaveAttribute('aria-pressed', 'false')
  })

  /**
   * Halloween (v1.2.1): a Round 1 bout against Aurora with both clocks verified, rung and
   * finished on October 13, inside the season (the test setup moves the clock back after),
   * with the Share dialog's download and clipboard plumbing stubbed.
   */
  async function finishABoutInSeason(lakebaseMs: number, competitorMs: number, rememberedResult: string) {
    halloweenClock.now = () => new Date(2026, 9, 13, 12, 0, 0)
    const running = session('running')
    const verified: DemoSession = {
      ...session('verified'),
      lanes: {
        lakebase: { ...running.lanes.lakebase, state: 'verified', elapsed_ms: lakebaseMs, attempts: 1, status: 'Transaction verified' },
        competitor: { ...running.lanes.competitor, state: 'verified', elapsed_ms: competitorMs, attempts: 1, status: 'Transaction verified' },
      },
      remembered_result: rememberedResult,
    }
    const fetchMock = vi.fn().mockImplementation((input: string, init?: RequestInit) => {
      if (input === '/api/catalog') return Promise.resolve(jsonResponse(FALLBACK_CATALOG))
      if (input === '/api/sessions' && init?.method === 'POST') return Promise.resolve(jsonResponse(session('draft')))
      if (input.endsWith('/arm')) return Promise.resolve(jsonResponse(session('armed')))
      if (input.endsWith('/run')) return Promise.resolve(jsonResponse(running))
      throw new Error(`Unexpected request: ${input}`)
    })
    vi.stubGlobal('fetch', fetchMock)
    vi.stubGlobal('EventSource', FakeEventSource)
    const user = userEvent.setup()
    let urlSeq = 0
    Object.defineProperty(URL, 'createObjectURL', { configurable: true, value: vi.fn(() => `blob:card-${++urlSeq}`) })
    Object.defineProperty(URL, 'revokeObjectURL', { configurable: true, value: vi.fn() })
    Object.defineProperty(navigator, 'clipboard', { configurable: true, value: { writeText: vi.fn().mockResolvedValue(undefined) } })
    const downloadClick = vi.spyOn(HTMLAnchorElement.prototype, 'click').mockImplementation(() => undefined)
    vi.spyOn(window, 'open').mockReturnValue(null)
    stubReceiptCanvas()

    render(<App />)
    await user.click(screen.getByRole('button', { name: /press start/i }))
    await user.click(screen.getByRole('button', { name: /choose the lead voice/i }))
    await user.click(screen.getByRole('button', { name: /add supporting lenses/i }))
    await user.click(screen.getByRole('button', { name: /reveal the fight card/i }))
    await user.click(await screen.findByRole('button', { name: /prepare fight card/i }))
    await user.click(await screen.findByRole('button', { name: /ring the bell/i }))
    const source = FakeEventSource.instances.at(-1)!
    source.open()
    source.emit({
      sequence: 9,
      event: 'run_finished',
      occurred_at: '2026-08-17T00:00:01Z',
      payload: { state: 'verified', session: verified },
    })
    expect(await screen.findByText(rememberedResult)).toBeInTheDocument()
    return { user, downloadClick }
  }

  it('share modal: in season the Halloween card is offered checked, keeps the facts, and unchecks to the original', async () => {
    const { user, downloadClick } = await finishABoutInSeason(842.6, 1288.3, 'LAKEBASE WINS BY 0.45s')

    const openShare = () => user.click(screen.getByRole('button', { name: /share the receipt/i }))
    await openShare()
    let receipt = await screen.findByRole('dialog', { name: /share the proof/i })
    const lastCardTexts = () => canvasTexts(getCanvasRecordings().at(-1)!)
    const preparedFilename = async () => {
      const prepare = within(receipt).getByRole('button', { name: /prepare linkedin post/i })
      await waitFor(() => expect(prepare).toBeEnabled())
      await user.click(prepare)
      return (downloadClick.mock.instances.at(-1) as unknown as HTMLAnchorElement).download
    }

    // Offered, and checked: the default Health Bars card in the Halloween skin, with the
    // same receipt -- both exact clocks and the house rule -- under the round's Halloween name.
    const halloween = within(receipt).getByRole('checkbox', { name: /halloween card/i })
    expect(halloween).toBeChecked()
    await within(receipt).findByRole('img', { name: /result card exactly as it will post/i })
    const spooky = canvasRecordingWithText(/^DON'T TRUST THIS POST\. RING THE DOORBELL YOURSELF\.$/)
    expect(spooky, 'Halloween health-bars canvas was not drawn').toBeDefined()
    expect(canvasTexts(spooky!)).toEqual(expect.arrayContaining([
      'WAKE THE DEAD',
      '0.84s',
      '1.29s',
      'ONE LIVE RUN · NOT A BENCHMARK',
      'THE RESULTS SPEAK FOR THEMSELVES.',
    ]))
    // The opponent is Frankenstein: its green is on the card.
    expect(spooky!.operations.some((operation) => isFillRect(operation) && operation.fillStyle === '#9ad46a')).toBe(true)
    expect(await preparedFilename()).toMatch(/-health-bars-halloween\.png$/)

    // The text mirror's boxers wear the same costumes as the live ones.
    const poster = within(receipt).getByLabelText(/lakebase receipt result/i).closest('.receipt-poster')!
    expect([...poster.querySelectorAll('.database-fighter')].map((fighter) => fighter.getAttribute('data-costume')))
      .toEqual(['pumpkin', 'frankenstein'])

    // Unchecked: the original card, drawn fresh, and the plain filename.
    await user.click(halloween)
    expect(halloween).not.toBeChecked()
    await waitFor(() => expect(lastCardTexts()).toContain("DON'T TRUST THIS POST. RING THE BELL YOURSELF."))
    expect(lastCardTexts()).not.toContain("DON'T TRUST THIS POST. RING THE DOORBELL YOURSELF.")
    expect(await preparedFilename()).toMatch(/-health-bars\.png$/)

    // Checked again, Knockout is re-skinned too: a treat for the winner, a trick for the other.
    await user.click(halloween)
    await user.click(within(receipt).getByRole('button', { name: /knockout/i }))
    await waitFor(() => expect(lastCardTexts()).toContain('RING THE DOORBELL YOURSELF.'))
    expect(lastCardTexts()).toEqual(expect.arrayContaining(['ONE LIVE RUN', 'NOT A BENCHMARK', 'TRICK']))
    expect(lastCardTexts().some((text) => text.startsWith('TREAT · '))).toBe(true)
    expect(await preparedFilename()).toMatch(/-knockout-halloween\.png$/)

    // A fresh Share modal offers it checked again.
    await user.keyboard('{Escape}')
    await waitFor(() => expect(screen.queryByRole('dialog', { name: /share the proof/i })).not.toBeInTheDocument())
    await openShare()
    receipt = await screen.findByRole('dialog', { name: /share the proof/i })
    expect(within(receipt).getByRole('checkbox', { name: /halloween card/i })).toBeChecked()
  })

  it('share modal: a round the opponent wins gives the opponent the Halloween treat', async () => {
    const { user } = await finishABoutInSeason(1288.3, 842.6, 'AURORA SERVERLESS V2 WINS BY 0.45s')
    await user.click(screen.getByRole('button', { name: /share the receipt/i }))
    const receipt = await screen.findByRole('dialog', { name: /share the proof/i })
    expect(within(receipt).getByRole('checkbox', { name: /halloween card/i })).toBeChecked()
    await user.click(within(receipt).getByRole('button', { name: /knockout/i }))
    await waitFor(() => expect(canvasTexts(getCanvasRecordings().at(-1)!)).toContain('RING THE DOORBELL YOURSELF.'))

    // Treat and Trick follow the winner, not the brand: Lakebase's chip is drawn on the left
    // (x 50) and the opponent's on the right (x 1150).
    const chips = getCanvasRecordings().at(-1)!.operations
      .filter((operation): operation is Extract<CanvasOperation, { kind: 'fillText' }> => operation.kind === 'fillText')
      .filter((operation) => operation.text === 'TRICK' || operation.text.startsWith('TREAT · '))
      .map((operation) => [operation.text === 'TRICK' ? 'TRICK' : 'TREAT', operation.x < 600 ? 'lakebase' : 'opponent'])
    expect(chips).toEqual([['TRICK', 'lakebase'], ['TREAT', 'opponent']])
    expect(canvasTexts(getCanvasRecordings().at(-1)!)).toEqual(expect.arrayContaining(['0.84s', '1.29s']))
  })

  // The deployed app's own words for Round 1, copied from
  // `server/round_availability.py` so the test is exercising the real thing.
  // Every clause of it is true and every clause of it is written for the person
  // who provisioned the install.
  const OPERATOR_REASON = 'THIS ROUND CANNOT RUN IN THE DEPLOYED APP, AND THIS IS NOT A FAULT TO WAIT OUT. '
    + 'It races a live Aurora or RDS opponent over TCP 5432, and every one of those database security groups '
    + 'admits a single operator CIDR: the laptop that provisioned the install. There is no ingress rule to add.'
  const AUDIENCE_HEADLINE = "THIS ROUND IS NOT ON TONIGHT'S CARD. It races a live AWS database that only "
    + "the operator's own machine is allowed to reach, and this is the hosted app."

  function refusedCatalog(
    refused: string[],
    reason: string,
    headline: string | null,
    reasonCode: 'cleanup_in_progress' | 'storage_checking' | 'round5_warming' | 'bout_in_progress' | null = null,
  ) {
    return {
      ...FALLBACK_CATALOG,
      rounds: FALLBACK_CATALOG.rounds.map((round) => (refused.includes(round.id)
        ? {
          ...round,
          availability: 'unavailable' as const,
          availability_reason: reason,
          ...(headline === null ? {} : { availability_headline: headline }),
          ...(reasonCode === null ? {} : { availability_reason_code: reasonCode }),
        }
        : round)),
    }
  }

  async function fightCardFor(
    catalog: ReturnType<typeof refusedCatalog>,
    roundId: RoundId,
    boardUpdates?: Partial<Record<RoundId, Partial<FightCardRoundStatus>>>,
    boardAnswers = true,
  ) {
    const catalogUpdates = Object.fromEntries(catalog.rounds
        .filter((round) => round.availability !== 'ready')
        .map((round) => [
          round.id,
          round.availability_reason_code === 'cleanup_in_progress'
            ? {
              state: 'cleanup_in_progress',
              can_start: false,
              detail: round.id === 'survive_connection_spike'
                ? 'Round 5 will reopen automatically when its Proxy and security group are confirmed deleted. Other rounds remain available.'
                : null,
            }
            : round.availability_reason_code === 'storage_checking'
              ? {
                state: 'temporarily_unavailable',
                can_start: false,
                detail: round.availability_headline ?? round.availability_reason ?? null,
              }
              : {
                state: 'unavailable',
                can_start: false,
                detail: round.availability_headline ?? round.availability_reason ?? null,
              },
        ])) as Partial<Record<RoundId, Partial<FightCardRoundStatus>>>
    if (boardAnswers) {
      vi.mocked(api.allBoutStatuses).mockResolvedValue(
        allReadyBoutBoard(boardUpdates ?? catalogUpdates),
      )
    } else {
      // The first board poll is still out: the card has only the catalog to go on.
      vi.mocked(api.allBoutStatuses).mockReturnValue(new Promise(() => undefined))
    }
    vi.stubGlobal('fetch', vi.fn().mockImplementation((input: string) => {
      if (input === '/api/catalog') return Promise.resolve(jsonResponse(catalog))
      throw new Error(`Unexpected request: ${input}`)
    }))
    window.localStorage.setItem('lakebase-anti-demo:setup:v1', JSON.stringify({
      stage: 'setup',
      setupScene: 'card',
      competitor: 'aurora_serverless_v2',
      corners: ['performance'],
      primary: 'sre',
      secondary: [],
      roundOverride: roundId,
      sound: true,
    }))
    window.history.replaceState({}, '', '/#setup/card')
    const user = userEvent.setup()
    render(<App />)
    await screen.findByRole('button', { name: /prepare fight card/i })
    await act(async () => {
      await Promise.resolve()
      await Promise.resolve()
    })
    return user
  }

  it('leads the fight card with the demo’s voice, not the operator’s paragraph', async () => {
    await fightCardFor(refusedCatalog(['wake_idle_app'], OPERATOR_REASON, AUDIENCE_HEADLINE), 'wake_idle_app')

    expect(screen.getByText(/not on tonight's card/i)).toBeVisible()
    expect(screen.getByText(/This round is unavailable and cannot arm tonight/i)).toBeVisible()
    expect(within(screen.getByRole('button', { name: /^Round 1 ·/i })).getByText(/unavailable/i)).toBeVisible()
    expect(document.querySelector('.game-lock-note')).toHaveTextContent(/unavailable tonight/i)
    expect(screen.queryByText(/cleanup in progress|will reopen automatically/i)).not.toBeInTheDocument()
    // None of the operator's vocabulary is on the screen unasked. Every clause
    // named here was being shown to a room, above the fold, in the same type as
    // the rest of the card.
    expect(screen.queryByText(/TCP 5432/)).not.toBeInTheDocument()
    expect(screen.queryByText(/security groups admits a single operator CIDR/i)).not.toBeInTheDocument()
    expect(screen.queryByText(/no ingress rule to add/i)).not.toBeInTheDocument()
  })

  it('keeps operator-only diagnostics out of the broad fight-card board', async () => {
    await fightCardFor(
      refusedCatalog(['wake_idle_app'], OPERATOR_REASON, AUDIENCE_HEADLINE),
      'wake_idle_app',
    )

    expect(screen.queryByText('Operator detail')).not.toBeInTheDocument()
    expect(screen.queryByText(/TCP 5432/)).not.toBeInTheDocument()
    expect(screen.queryByText(/security groups admits a single operator CIDR/i)).not.toBeInTheDocument()
  })

  it('never repeats the refusal in the strip under the buttons', async () => {
    // The regression: that strip is 5-8px type sized for a status token, and it
    // was being handed the whole paragraph. It rendered full-bleed with the
    // lines overstruck on each other, illegible, directly beneath a copy of the
    // same prose the WHY panel was already showing.
    await fightCardFor(refusedCatalog(['wake_idle_app'], OPERATOR_REASON, AUDIENCE_HEADLINE), 'wake_idle_app')

    const strip = document.querySelector('.game-lock-note')!
    expect(strip).toHaveTextContent(/unavailable tonight · change round to pick one that can run/i)
    expect(strip).not.toHaveTextContent(/TCP 5432/)
    expect(strip.textContent!.length).toBeLessThan(70)
  })

  it('calls a round the board is holding temporarily unavailable, not "ready and cannot arm"', async () => {
    // The hold the server now puts on a round whose lost ring is still stopping.
    // The catalog still says `ready`, which used to be printed straight into
    // "This round is ready and cannot arm tonight."
    const lostRing = 'BOUT IN PROGRESS · RING LEASE LOST · ACTIVE WORK IS STILL STOPPING · '
      + 'TRY AGAIN IN A MOMENT · IF IT PERSISTS, RESTART THE APP'
    await fightCardFor(refusedCatalog([], OPERATOR_REASON, null), 'make_schema_change_safely', {
      make_schema_change_safely: { state: 'temporarily_unavailable', can_start: false, detail: lostRing },
    })

    const apron = document.querySelector('.ring-refusal')!
    expect(apron).toHaveTextContent('This round is temporarily unavailable.')
    expect(apron).not.toHaveTextContent(/ready and cannot arm/i)
    expect(screen.getByText('Why').parentElement).toHaveTextContent(lostRing)
    expect(screen.getByRole('button', { name: /prepare fight card/i })).toBeDisabled()
    // The reason PREPARE is locked rides in the pinned bar beside the button.
    // Below the bar, the bar drew over it.
    expect(document.querySelector('.card-actions .game-lock-note')).toHaveTextContent(
      /opens automatically/i,
    )
  })

  it('does not call a ready round the board refuses "ready"', async () => {
    await fightCardFor(refusedCatalog([], OPERATOR_REASON, null), 'make_schema_change_safely', {
      make_schema_change_safely: { state: 'unavailable', can_start: false, detail: 'The ring is not ready.' },
    })

    expect(document.querySelector('.ring-refusal')).toHaveTextContent(
      'This round is unavailable and cannot arm tonight.',
    )
  })

  it('does not send the room to the round list when no round can run', async () => {
    const everyRound = FALLBACK_CATALOG.rounds.map((round) => round.id)
    await fightCardFor(refusedCatalog(everyRound, OPERATOR_REASON, AUDIENCE_HEADLINE), 'wake_idle_app')

    expect(document.querySelector('.game-lock-note')).toHaveTextContent(
      /unavailable tonight · no round can run right now/i,
    )
  })

  it('still says something when the server is older than the browser', async () => {
    // A cached bundle can outlive the server that answers it. With no headline
    // the card falls back to the reason, which is what it has always shown --
    // worse than the new copy, and much better than an empty WHY panel.
    await fightCardFor(refusedCatalog(['wake_idle_app'], OPERATOR_REASON, null), 'wake_idle_app')

    expect(screen.getByText('Why').parentElement).toHaveTextContent(/CANNOT RUN IN THE DEPLOYED APP/)
    expect(screen.queryByText(/operator detail/i)).not.toBeInTheDocument()
  })

  it('presents normal Round 5 cleanup as temporary while preserving the fence', async () => {
    const cleanupCatalog = refusedCatalog(
      ['survive_connection_spike'],
      'ROUND 5 CANNOT ARM: its own backstage cleanup has not reported ready.',
      "THIS ROUND IS NOT ON TONIGHT'S CARD. Round 5's own backstage cleanup has not finished.",
      'cleanup_in_progress',
    )
    const user = await fightCardFor(cleanupCatalog, 'survive_connection_spike')

    const roundFive = screen.getByRole('button', { name: /^Round 5 ·/i })
    expect(roundFive).toHaveAccessibleName(/cleanup in progress/i)
    expect(roundFive).not.toHaveAccessibleName(/unavailable/i)
    expect(within(roundFive).getByText('CLEANUP IN PROGRESS')).toBeVisible()
    expect(within(roundFive).queryByText(/unavailable/i)).not.toBeInTheDocument()
    expect(screen.getByRole('button', { name: /prepare fight card/i })).toBeDisabled()
    expect(screen.getByText(/Round 5 will reopen automatically when its Proxy and security group are confirmed deleted\. Other rounds remain available\./i)).toBeVisible()
    expect(document.querySelector('.game-lock-note')).toHaveTextContent(
      /cleanup in progress · other rounds remain available/i,
    )

    const card = document.querySelector('.card-scene')!
    expect(card).not.toHaveTextContent(/cannot arm tonight|not on tonight's card/i)
    expect(screen.getByRole('button', { name: /^Round 1 ·/i })).toBeEnabled()
    expect(screen.getByRole('button', { name: /^Round 2 ·/i })).toBeEnabled()

    await pickRound(user, 'wake_idle_app')
    const unselectedRoundFive = screen.getByRole('button', { name: /^Round 5 ·/i })
    expect(unselectedRoundFive).toHaveAccessibleName(/cleanup in progress/i)
    expect(unselectedRoundFive).not.toHaveAccessibleName(/unavailable/i)
    expect(within(unselectedRoundFive).getByText('CLEANUP IN PROGRESS')).toBeVisible()
  })

  it('reopens Round 5 automatically when the catalog confirms cleanup', async () => {
    window.localStorage.setItem('lakebase-anti-demo:setup:v1', JSON.stringify({
      stage: 'setup',
      setupScene: 'card',
      competitor: 'aurora_serverless_v2',
      corners: ['performance'],
      primary: 'sre',
      secondary: [],
      roundOverride: 'survive_connection_spike',
      sound: true,
    }))
    window.history.replaceState({}, '', '/#setup/card')
    vi.useFakeTimers()
    const cleanupCatalog = refusedCatalog(
      ['survive_connection_spike'],
      'ROUND 5 CANNOT ARM: its own backstage cleanup has not reported ready.',
      "THIS ROUND IS NOT ON TONIGHT'S CARD. Round 5's own backstage cleanup has not finished.",
      'cleanup_in_progress',
    )
    let boardReads = 0
    vi.mocked(api.allBoutStatuses).mockImplementation(async () => {
      boardReads += 1
      return boardReads === 1
        ? allReadyBoutBoard({
          survive_connection_spike: {
            state: 'cleanup_in_progress',
            can_start: false,
            detail: 'Round 5 will reopen automatically when its Proxy and security group are confirmed deleted. Other rounds remain available.',
          },
        })
        : allReadyBoutBoard()
    })
    vi.stubGlobal('fetch', vi.fn().mockImplementation((input: string) => {
      if (input !== '/api/catalog') throw new Error(`Unexpected request: ${input}`)
      return Promise.resolve(jsonResponse(cleanupCatalog))
    }))
    render(<App />)
    await act(async () => {
      await Promise.resolve()
      await Promise.resolve()
    })

    expect(screen.getByRole('button', { name: /prepare fight card/i })).toBeDisabled()
    expect(screen.getByRole('button', { name: /^Round 5 ·/i })).toHaveAccessibleName(/cleanup in progress/i)

    await act(async () => {
      await vi.advanceTimersByTimeAsync(30_000)
    })

    expect(boardReads).toBeGreaterThanOrEqual(2)
    expect(screen.getByRole('button', { name: /prepare fight card/i })).toBeEnabled()
    expect(screen.getByRole('button', { name: /^Round 5 ·/i })).toHaveAccessibleName(/ready/i)
    expect(screen.queryByText(/cleanup in progress/i)).not.toBeInTheDocument()
  })

  it('uses the terminal Round 5 cleanup lease phase before the catalog poll catches up', async () => {
    await fightCardFor(
      refusedCatalog([], 'unused', null),
      'survive_connection_spike',
      {
        survive_connection_spike: {
          state: 'cleanup_in_progress',
          can_start: false,
          active_phase: 'round5_cleanup',
          detail: 'Round 5 will reopen automatically when its Proxy and security group are confirmed deleted. Other rounds remain available.',
        },
      },
    )

    expect(screen.getByRole('button', { name: /prepare fight card/i })).toBeDisabled()
    expect(screen.getByRole('button', { name: /^Round 5 ·/i })).toHaveAccessibleName(/cleanup in progress/i)
    expect(screen.getByText(/Round 5 will reopen automatically/i)).toBeVisible()
  })

  it.each(FALLBACK_CATALOG.rounds.map((round, index) => [round.id, index + 1] as const))(
    'disables an unselected %s tile when the broad board reports cleanup',
    async (roundId, roundNumber) => {
      const selectedRound = FALLBACK_CATALOG.rounds.find((round) => round.id !== roundId)!.id
      await fightCardFor(
        refusedCatalog([], 'unused', null),
        selectedRound,
        {
          [roundId]: {
            state: 'cleanup_in_progress',
            can_start: false,
            active_phase: roundId === 'survive_connection_spike'
              ? 'round5_cleanup'
              : roundId === 'wake_idle_app'
                ? 'cooldown'
                : 'towel_cleanup',
            detail: 'Cleanup is still being verified. Other rounds remain available.',
          },
        },
      )

      const tile = screen.getByRole('button', { name: new RegExp(`^Round ${roundNumber} ·`, 'i') })
      expect(tile).toHaveAttribute('aria-current', 'false')
      expect(tile).toBeDisabled()
      expect(tile).toHaveAccessibleName(/cleanup in progress/i)
      expect(within(tile).getByText('CLEANUP IN PROGRESS')).toBeVisible()
      expect(screen.getByRole('button', { name: /prepare fight card/i })).toBeEnabled()
    },
  )

  it('presents storage_checking as temporary while keeping other rounds available', async () => {
    const storageCatalog = refusedCatalog(
      ['put_model_score_in_app'],
      'ROUND 4 CANNOT ARM: a shared storage check is still running.',
      'Backstage is still checking this round\'s lakehouse storage. It opens automatically once the check answers; the other rounds are unaffected.',
      'storage_checking',
    )
    const user = await fightCardFor(storageCatalog, 'put_model_score_in_app')

    const roundFour = screen.getByRole('button', { name: /^Round 4 ·/i })
    expect(roundFour).toHaveAccessibleName(/temporarily unavailable/i)
    expect(within(roundFour).getByText('TEMPORARILY UNAVAILABLE')).toBeVisible()
    expect(within(roundFour).queryByText(/^unavailable$/i)).not.toBeInTheDocument()
    expect(screen.getByRole('button', { name: /prepare fight card/i })).toBeDisabled()
    expect(screen.getByText(/Backstage is still checking this round's lakehouse storage\. It opens automatically once the check answers; the other rounds are unaffected\./i)).toBeVisible()
    expect(document.querySelector('.game-lock-note')).toHaveTextContent(
      /opens automatically · other rounds remain available/i,
    )

    const card = document.querySelector('.card-scene')!
    expect(card).not.toHaveTextContent(/cannot arm tonight|not on tonight's card/i)
    expect(screen.getByRole('button', { name: /^Round 1 ·/i })).toBeEnabled()
    expect(screen.getByRole('button', { name: /^Round 2 ·/i })).toBeEnabled()

    await pickRound(user, 'wake_idle_app')
    const unselectedRoundFour = screen.getByRole('button', { name: /^Round 4 ·/i })
    expect(unselectedRoundFour).toHaveAccessibleName(/temporarily unavailable/i)
    expect(within(unselectedRoundFour).getByText('TEMPORARILY UNAVAILABLE')).toBeVisible()
  })

  it.each([
    ['round5_warming', 'temporarily unavailable', 'TEMPORARILY UNAVAILABLE'],
    ['bout_in_progress', 'bout in progress', 'BOUT IN PROGRESS'],
  ] as const)(
    'before the first board poll answers, a %s Round 5 never reads as a red unavailable',
    async (code, accessibleState, badgeOrLine) => {
      // An independent review (2026-10-14): a fight card restored during a Round 5 bout, or while
      // it re-warmed, drew tile 5 UNAVAILABLE and "cannot arm tonight" until the board
      // answered, because the catalog carried no reason code for either.
      await fightCardFor(
        refusedCatalog(['survive_connection_spike'], 'ROUND 5 NOT STARTABLE · STAGE REWARMING', null, code),
        'wake_idle_app',
        undefined,
        false,
      )
      const tile = screen.getByRole('button', { name: /^Round 5 ·/i })
      expect(tile).toHaveAccessibleName(new RegExp(accessibleState, 'i'))
      expect(within(tile).getByText(badgeOrLine)).toBeVisible()
      expect(within(tile).queryByText(/^unavailable$/i)).not.toBeInTheDocument()
    },
  )

  it('keeps a live Round 5 bout distinct from backstage cleanup', async () => {
    await fightCardFor(
      refusedCatalog(
        ['survive_connection_spike'],
        'ROUND 5 CANNOT ARM: cleanup has not reported ready.',
        "THIS ROUND IS NOT ON TONIGHT'S CARD.",
        'cleanup_in_progress',
      ),
      'survive_connection_spike',
      {
        survive_connection_spike: {
          state: 'bout_in_progress',
          can_start: false,
          active_phase: 'run_committed',
          detail: 'BOUT IN PROGRESS · This round is already in use. Other rounds remain available.',
        },
      },
    )

    const roundFive = screen.getByRole('button', { name: /^Round 5 ·/i })
    expect(roundFive).toHaveAccessibleName(/bout in progress/i)
    expect(roundFive).not.toHaveAccessibleName(/cleanup|unavailable/i)
    expect(within(roundFive).getByText('BOUT IN PROGRESS')).toBeVisible()
    expect(screen.queryByText(/Round 5 will reopen automatically/i)).not.toBeInTheDocument()
    expect(document.querySelector('.game-lock-note')).toHaveTextContent(/bout in progress/i)
  })

  it('races Round 4 lane against lane with stack labels, both clocks and no re-do', async () => {
    const catalog = {
      ...FALLBACK_CATALOG,
      rounds: FALLBACK_CATALOG.rounds.map((round) => round.id === 'put_model_score_in_app'
        ? { ...round, availability: 'ready' as const }
        : round),
    }
    const fetchMock = vi.fn().mockImplementation((input: string, init?: RequestInit) => {
      if (input === '/api/catalog') return Promise.resolve(jsonResponse(catalog))
      if (input === '/api/sessions' && init?.method === 'POST') return Promise.resolve(jsonResponse(modelScoreSession('draft')))
      if (input.endsWith('/arm')) return Promise.resolve(jsonResponse(modelScoreSession('armed')))
      if (input.endsWith('/run')) return Promise.resolve(jsonResponse(modelScoreSession('running')))
      throw new Error(`Unexpected request: ${input}`)
    })
    vi.stubGlobal('fetch', fetchMock)
    vi.stubGlobal('EventSource', FakeEventSource)
    const user = userEvent.setup()
    render(<App />)

    await user.click(screen.getByRole('button', { name: /press start/i }))
    await user.click(screen.getByRole('button', { name: /choose the lead voice/i }))
    await user.click(screen.getByRole('button', { name: /add supporting lenses/i }))
    await user.click(screen.getByRole('button', { name: /reveal the fight card/i }))
    await pickRound(user, 'put_model_score_in_app')
    await user.click(screen.getByRole('button', { name: /prepare fight card/i }))
    await user.click(await screen.findByRole('button', { name: /ring the bell/i }))

    // The same two-lane arena as Rounds 1-3, each lane named by the integration it races.
    const lakebaseLane = await screen.findByLabelText('Lakebase result')
    const awsLane = screen.getByLabelText('Aurora Serverless v2 result')
    expect(document.querySelector('.proof-screen')).not.toBeNull()
    expect(document.querySelector('.round4-screen')).toBeNull()
    expect(screen.getByRole('heading', { name: 'Move lakehouse data into live applications' })).toBeInTheDocument()
    expect(screen.getByText(/Round 4 · Live competitive proof/i)).toBeInTheDocument()
    expect(within(lakebaseLane).getByText('Lakebase synced table (cold start)')).toBeInTheDocument()
    expect(within(awsLane).getByText('AWS Glue → Aurora Serverless v2 (cold start)')).toBeInTheDocument()
    // Before the bell the verifier is still opening its connections, and nothing is timed.
    expect(lakebaseLane).toHaveTextContent('0.00s')
    expect(awsLane).toHaveTextContent("Opening the verifier's connection before the bell")
    // No fair-start strip while the bout runs, and none under the verdict once it finishes.
    expect(screen.queryByText(/Both integrations cold start at the bell · One Delta change · Each clock stops at its own first exact app read/)).not.toBeInTheDocument()

    const source = FakeEventSource.instances.at(-1)!
    source.emit({
      sequence: 6, event: 'lane_update', occurred_at: '2026-08-18T00:00:01Z',
      payload: { lane_id: 'lakebase', state: 'connecting', elapsed_ms: 0, status: 'Starting Lakebase', activity: { phase: 'starting', wire_call: null } },
    })
    source.emit({
      sequence: 7, event: 'lane_update', occurred_at: '2026-08-18T00:00:01Z',
      payload: { lane_id: 'competitor', state: 'connecting', elapsed_ms: 0, status: 'Starting AWS Glue → Aurora Serverless v2', activity: { phase: 'starting', wire_call: null } },
    })
    const commentator = () => screen.getByLabelText(/ringside commentator/i)
    await waitFor(() => expect(commentator()).toHaveTextContent(/Lakebase synced table: starting cold\./))
    expect(commentator()).toHaveTextContent(/AWS Glue → Aurora Serverless v2: starting cold\./)
    expect(commentator()).toHaveTextContent(/Bell\. One new score just landed in the lakehouse\. Both pipelines start cold\./)
    source.emit({
      sequence: 8, event: 'lane_update', occurred_at: '2026-08-18T00:00:32Z',
      payload: { lane_id: 'lakebase', state: 'verified', elapsed_ms: 31_500, status: 'The exact row is in the application', activity: { phase: 'verified', wire_call: null } },
    })
    await waitFor(() => expect(lakebaseLane).toHaveTextContent('31.50s'))
    expect(commentator()).toHaveTextContent(/Lakebase synced table is done at 31\.50s\. AWS Glue → Aurora Serverless v2 is still carrying it\./)
    expect(commentator()).toHaveTextContent(/Lakebase synced table: the app read the new score at 31\.50s\./)

    source.emit({
      sequence: 9, event: 'run_finished', occurred_at: '2026-08-18T00:01:18Z',
      payload: { state: 'verified', session: modelScoreSession('verified') },
    })
    await waitFor(() => expect(screen.getByLabelText('Aurora Serverless v2 result')).toHaveTextContent('77.80s'))
    expect(screen.getByLabelText('Lakebase result')).toHaveTextContent('31.50s')
    expect(document.querySelector('.remembered')).toHaveTextContent(
      'LAKEBASE WINS · MARGIN 46.3s',
    )
    expect(screen.queryByText(/Both integrations cold start at the bell · One Delta change · Each clock stops at its own first exact app read/)).not.toBeInTheDocument()
    // No re-do: a second change could not start both integrations cold.
    expect(screen.queryByRole('button', { name: /re-do|change score/i })).not.toBeInTheDocument()
    expect(screen.getByRole('button', { name: /explain to the room/i })).toBeInTheDocument()
    expect(screen.getByRole('button', { name: /share the receipt/i })).toBeInTheDocument()
    expect(screen.getByRole('button', { name: /instant replay/i })).toBeInTheDocument()
    expect(document.body).not.toHaveTextContent(/not built or timed|separate reverse-ETL stack|capability win/i)

    await user.click(screen.getByRole('button', { name: /explain to the room/i }))
    const ringsideTake = screen.getByRole('dialog', { name: /for the sre/i })
    expect(ringsideTake).toHaveTextContent(
      /what happened.*One new score was written to the lakehouse at the bell, with both pipelines starting cold\. The app on Lakebase could read it in 31\.50s\. Through AWS Glue → Aurora Serverless v2: 77\.80s\. The clock is the hop from lakehouse to app\. The model itself wasn't run or timed\./i,
    )
    await user.click(within(ringsideTake).getByRole('button', { name: /back to the ring/i }))

    stubReceiptCanvas()
    await user.click(screen.getByRole('button', { name: /share the receipt/i }))
    const shareReceipt = await screen.findByRole('dialog', { name: /share the proof/i })
    const poster = within(shareReceipt).getByLabelText(/verified result poster preview/i)
    expect(within(poster).getByLabelText(/lakebase receipt result/i)).toHaveTextContent(/Lakebase synced table.*31\.50s/)
    expect(within(poster).getByLabelText(/aurora serverless v2 receipt result/i)).toHaveTextContent(/AWS Glue → Aurora Serverless v2.*77\.80s/)
    expect(poster).toHaveTextContent(/INTEGRITY.*CUSTOMER customer-42.*RISK 0\.81.*MODEL risk-v1.*NONCE round4-v1-full-proof-nonce/i)
    expect(shareReceipt).not.toHaveTextContent(/not built or timed|no auto scale-to-zero/i)
    const writeText = vi.fn().mockResolvedValue(undefined)
    Object.defineProperty(navigator, 'clipboard', { configurable: true, value: { writeText } })
    await user.click(within(shareReceipt).getByRole('button', { name: /copy caption/i }))
    expect(writeText).toHaveBeenCalledWith(expect.stringMatching(
      /^Lakebase put one Delta change into the live app 46\.30s before AWS Glue → Aurora Serverless v2, with both integrations starting cold at the bell\.[\s\S]*🔴 Lakebase synced table \(cold start\) · 31\.50s[\s\S]*🔵 AWS Glue → Aurora Serverless v2 \(cold start\) · 77\.80s[\s\S]*Both integrations cold start at the bell[\s\S]*Integrity · customer-42/,
    ))
  })

  it('offers an instant replay on a verified two-lane Round 4', async () => {
    const catalog = {
      ...FALLBACK_CATALOG,
      rounds: FALLBACK_CATALOG.rounds.map((round) => round.id === 'put_model_score_in_app'
        ? { ...round, availability: 'ready' as const }
        : round),
    }
    const fetchMock = vi.fn().mockImplementation((input: string, init?: RequestInit) => {
      if (input === '/api/catalog') return Promise.resolve(jsonResponse(catalog))
      if (input === '/api/sessions' && init?.method === 'POST') return Promise.resolve(jsonResponse(modelScoreSession('draft')))
      if (input.endsWith('/arm')) return Promise.resolve(jsonResponse(modelScoreSession('armed')))
      if (input.endsWith('/run')) return Promise.resolve(jsonResponse(modelScoreSession('verified')))
      throw new Error(`Unexpected request: ${input}`)
    })
    vi.stubGlobal('fetch', fetchMock)
    vi.stubGlobal('EventSource', FakeEventSource)
    const user = userEvent.setup()
    render(<App />)

    await user.click(screen.getByRole('button', { name: /press start/i }))
    await user.click(screen.getByRole('button', { name: /choose the lead voice/i }))
    await user.click(screen.getByRole('button', { name: /add supporting lenses/i }))
    await user.click(screen.getByRole('button', { name: /reveal the fight card/i }))
    await pickRound(user, 'put_model_score_in_app')
    await user.click(screen.getByRole('button', { name: /prepare fight card/i }))
    await user.click(await screen.findByRole('button', { name: /ring the bell/i }))

    await user.click(await screen.findByRole('button', { name: /instant replay/i }))
    const replay = screen.getByRole('dialog', { name: /move lakehouse data into live applications/i })
    expect(replay).toHaveTextContent(/instant replay · round 4/i)

    const replayStory = within(replay).getByLabelText('Play-by-play')
    expect(replayStory).toHaveTextContent(/Bell\. One new score lands in the lakehouse: 0\.81 for customer-42 at Delta version 11\. Both pipelines start cold\./i)
    expect(replayStory).toHaveTextContent(/31\.50s.*Lakebase synced table.*The app read the new score\. Clock stops/i)
    expect(replayStory).toHaveTextContent(/77\.80s.*AWS Glue → Aurora Serverless v2.*The app read the new score\. Clock stops/i)
    expect(within(replayStory).getAllByText('31.50s')).toHaveLength(3)
    expect(within(replayStory).getAllByText('77.80s')).toHaveLength(3)
    expect(replayStory).not.toHaveTextContent(/not built or timed|no AWS race/i)

    await user.click(within(replay).getByText(/view full evidence/i))
    // Both lanes started from one bell, so the start gap is a claim this replay makes.
    expect(replay).toHaveTextContent(/Start gap/i)
    expect(replay).not.toHaveTextContent(/Opponent lane/i)
    const bellStep = within(replay).getByText(/One bell cold started both integrations/i).closest('.replay-evidence-step')!
    expect(bellStep).toHaveTextContent(/delta commit version = 11/)
    expect(bellStep).toHaveTextContent(/Cold start the synced-table pipeline/)
    expect(bellStep).toHaveTextContent(/Glue\.StartJobRun.*--starting_version/)
    expect(bellStep).toHaveTextContent(/Run jr_fixture reads the change feed from version 11 on a fresh checkpoint/)
    const readStep = within(replay).getByText(/One verifier read both applications every 250 ms/i).closest('.replay-evidence-step')!
    expect(readStep).toHaveTextContent(/customer-42 · score 0\.81 · model risk-v1/)
    expect(readStep).toHaveTextContent(/126 reads/)
    expect(readStep).toHaveTextContent(/311 reads/)
    const verdictStep = within(replay).getByText(/A lane wins only if its first exact read completed/i).closest('.replay-evidence-step')!
    expect(verdictStep).toHaveTextContent(/Reverse ETL sync \(Lakebase’s own timestamps\)27\.55 s/)
    expect(verdictStep).toHaveTextContent(/Shown, never compared/)
  })

  it('declares no result and offers no re-do when Round 4’s AWS lane errors', async () => {
    const catalog = { ...FALLBACK_CATALOG, rounds: FALLBACK_CATALOG.rounds.map((round) => round.id === 'put_model_score_in_app' ? { ...round, availability: 'ready' as const } : round) }
    const fetchMock = vi.fn().mockImplementation((input: string, init?: RequestInit) => {
      if (input === '/api/catalog') return Promise.resolve(jsonResponse(catalog))
      if (input === '/api/sessions' && init?.method === 'POST') return Promise.resolve(jsonResponse(modelScoreSession('draft')))
      if (input.endsWith('/arm')) return Promise.resolve(jsonResponse(modelScoreSession('armed')))
      if (input.endsWith('/run')) return Promise.resolve(jsonResponse(modelScoreSession('failed', 'aws_errored')))
      throw new Error(`Unexpected request: ${input}`)
    })
    vi.stubGlobal('fetch', fetchMock)
    vi.stubGlobal('EventSource', FakeEventSource)
    const user = userEvent.setup()
    render(<App />)

    await user.click(screen.getByRole('button', { name: /press start/i }))
    await user.click(screen.getByRole('button', { name: /choose the lead voice/i }))
    await user.click(screen.getByRole('button', { name: /add supporting lenses/i }))
    await user.click(screen.getByRole('button', { name: /reveal the fight card/i }))
    await pickRound(user, 'put_model_score_in_app')
    await user.click(screen.getByRole('button', { name: /prepare fight card/i }))
    await user.click(await screen.findByRole('button', { name: /ring the bell/i }))

    // A lane that errored measured nothing, so Lakebase's read wins nothing over it.
    expect(await screen.findByText('NO DECLARED WINNER · COMPARISON INCOMPLETE · MARGIN N/A')).toBeInTheDocument()
    expect(screen.getByText('Outcome incomplete')).toBeInTheDocument()
    const awsLane = screen.getByLabelText('Aurora Serverless v2 result')
    expect(awsLane).toHaveTextContent('Could not verify')
    expect(awsLane).toHaveTextContent('The Glue run ended FAILED: AccessDenied')
    expect(screen.getByLabelText('Lakebase result')).toHaveTextContent('31.50s')
    expect(screen.queryByRole('button', { name: /re-do|change score/i })).not.toBeInTheDocument()
    expect(screen.queryByRole('button', { name: /share the receipt/i })).not.toBeInTheDocument()
  })

  it('shows a Round 4 AWS lane stopped at its bound as a floor, not as a lane that broke', async () => {
    // Ryan (2026-10-03): without the floor "it looks like the app crapped out and that's not
    // the case".
    const verified = modelScoreSession('verified')
    const stopped: DemoSession = {
      ...verified,
      lanes: {
        lakebase: verified.lanes.lakebase,
        competitor: {
          ...verified.lanes.competitor,
          state: 'failed',
          elapsed_ms: null,
          status: 'Did not deliver the row within its bound',
          error: null,
          activity: { phase: 'failed', wire_call: null },
          evidence: {
            ...verified.lanes.competitor.evidence,
            reads: 1680,
            censored: true,
            lower_bound_ms: 420_000,
            display_value: '>420.00s',
          },
        },
      },
      metrics: verified.metrics?.filter((metric) => metric.lane_id !== 'competitor'),
      comparison: {
        kind: 'adjudicated_stoppage',
        winner_lane_id: 'lakebase',
        margin: null,
        detail: 'Lakebase put the exact row in the application; AWS Glue did not within 420 s of the bell, so the margin is at least that and is not a measurement; both integrations cold start at the bell.',
      },
      remembered_result: 'LAKEBASE WINS · MARGIN IS A LOWER BOUND',
    }
    const catalog = { ...FALLBACK_CATALOG, rounds: FALLBACK_CATALOG.rounds.map((round) => round.id === 'put_model_score_in_app' ? { ...round, availability: 'ready' as const } : round) }
    const fetchMock = vi.fn().mockImplementation((input: string, init?: RequestInit) => {
      if (input === '/api/catalog') return Promise.resolve(jsonResponse(catalog))
      if (input === '/api/sessions' && init?.method === 'POST') return Promise.resolve(jsonResponse(modelScoreSession('draft')))
      if (input.endsWith('/arm')) return Promise.resolve(jsonResponse(modelScoreSession('armed')))
      if (input.endsWith('/run')) return Promise.resolve(jsonResponse(stopped))
      throw new Error(`Unexpected request: ${input}`)
    })
    vi.stubGlobal('fetch', fetchMock)
    vi.stubGlobal('EventSource', FakeEventSource)
    const user = userEvent.setup()
    render(<App />)

    await user.click(screen.getByRole('button', { name: /press start/i }))
    await user.click(screen.getByRole('button', { name: /choose the lead voice/i }))
    await user.click(screen.getByRole('button', { name: /add supporting lenses/i }))
    await user.click(screen.getByRole('button', { name: /reveal the fight card/i }))
    await pickRound(user, 'put_model_score_in_app')
    await user.click(screen.getByRole('button', { name: /prepare fight card/i }))
    await user.click(await screen.findByRole('button', { name: /ring the bell/i }))

    expect(await screen.findByText('LAKEBASE WINS · MARGIN IS A LOWER BOUND')).toBeInTheDocument()
    expect(screen.getByText('Verified outcome')).toBeInTheDocument()
    const awsLane = screen.getByLabelText('Aurora Serverless v2 result')
    expect(awsLane.querySelector('.lane-time')).toHaveTextContent('>420.00s')
    expect(awsLane).not.toHaveTextContent('Could not verify')
    expect(awsLane).toHaveTextContent(/unverified when stopped.*lower bound/i)
    expect(awsLane.querySelector('.lane-error')).toBeNull()
    expect(screen.getByLabelText('Lakebase result')).toHaveTextContent('31.50s')
  })

  it('shows Round 4 without its AWS lane as Lakebase alone, never as Round 1’s RDS gap', async () => {
    const catalog = { ...FALLBACK_CATALOG, rounds: FALLBACK_CATALOG.rounds.map((round) => round.id === 'put_model_score_in_app' ? { ...round, availability: 'ready' as const } : round) }
    const fetchMock = vi.fn().mockImplementation((input: string, init?: RequestInit) => {
      if (input === '/api/catalog') return Promise.resolve(jsonResponse(catalog))
      if (input === '/api/sessions' && init?.method === 'POST') return Promise.resolve(jsonResponse(modelScoreSession('draft', 'without_aws_lane')))
      if (input.endsWith('/arm')) return Promise.resolve(jsonResponse(modelScoreSession('armed', 'without_aws_lane')))
      if (input.endsWith('/run')) return Promise.resolve(jsonResponse(modelScoreSession('verified', 'without_aws_lane')))
      throw new Error(`Unexpected request: ${input}`)
    })
    vi.stubGlobal('fetch', fetchMock)
    vi.stubGlobal('EventSource', FakeEventSource)
    const user = userEvent.setup()
    render(<App />)

    await user.click(screen.getByRole('button', { name: /press start/i }))
    await user.click(screen.getByRole('button', { name: /choose the lead voice/i }))
    await user.click(screen.getByRole('button', { name: /add supporting lenses/i }))
    await user.click(screen.getByRole('button', { name: /reveal the fight card/i }))
    await pickRound(user, 'put_model_score_in_app')
    await user.click(screen.getByRole('button', { name: /prepare fight card/i }))
    await user.click(await screen.findByRole('button', { name: /ring the bell/i }))

    const awsLane = await screen.findByLabelText('Aurora Serverless v2 result')
    expect(awsLane).toHaveTextContent('Not installed')
    expect(awsLane).not.toHaveTextContent(/scale-to-zero/i)
    expect(screen.getAllByText(/Round 4’s AWS lane is not installed here/).length).toBeGreaterThan(0)
    expect(document.body).not.toHaveTextContent(/RDS has no automatic scale-to-zero wake/)
    expect(document.querySelector('.remembered')).toHaveTextContent(
      'LAKEBASE 31.5s · AWS LANE NOT INSTALLED',
    )
  })

  it('shows Round 4 lanes toweled before the bell as not timed, never as zero', async () => {
    const base = modelScoreSession('towelled')
    const stoppedLane = (lane: DemoSession['lanes']['lakebase']) => ({
      ...lane,
      state: 'towelled' as const,
      elapsed_ms: null,
      status: 'Toweled before the bell · not timed',
      activity: { phase: 'towelled', wire_call: null },
    })
    const towelled: DemoSession = {
      ...base,
      lanes: { lakebase: stoppedLane(base.lanes.lakebase), competitor: stoppedLane(base.lanes.competitor) },
      towel: {
        state: 'ready',
        requested_at: '2026-08-18T00:00:01Z',
        cutoff_ms: 0,
        censored_lower_bounds_ms: {},
        restore_started: false,
        cleanup_failure: null,
      },
      comparison: { kind: 'not_comparable', winner_lane_id: null, margin: null, detail: 'No lane had an exact verified result at the towel cutoff.' },
      remembered_result: 'Toweled at >0.00s · No exact result verified · No winner · Margin N/A',
    }
    window.sessionStorage.setItem('lakebase-anti-demo:active-session:v1', JSON.stringify({
      id: towelled.id,
      stage: 'proof',
      resumeStage: 'proof',
    }))
    vi.stubGlobal('fetch', vi.fn().mockImplementation((input: string) => {
      if (input === '/api/catalog') return Promise.resolve(jsonResponse(FALLBACK_CATALOG))
      if (input === `/api/sessions/${towelled.id}`) return Promise.resolve(jsonResponse(towelled))
      throw new Error(`Unexpected request: ${input}`)
    }))
    vi.stubGlobal('EventSource', FakeEventSource)
    render(<App />)

    const lakebaseLane = await screen.findByLabelText('Lakebase result')
    for (const lane of [lakebaseLane, screen.getByLabelText('Aurora Serverless v2 result')]) {
      expect(lane).toHaveTextContent('Not timed')
      expect(lane).toHaveTextContent('UNFINISHED · NOT TIMED')
      expect(lane).not.toHaveTextContent('0.00s')
    }
  })

  it('races Round 6 lane against lane: AWS cold at the bell, Lakebase’s feed built in', async () => {
    const catalog = {
      ...FALLBACK_CATALOG,
      rounds: FALLBACK_CATALOG.rounds.map((round) => round.id === 'analyze_live_orders_without_slowing_checkout'
        ? { ...round, availability: 'ready' as const }
        : round),
    }
    const fetchMock = vi.fn().mockImplementation((input: string, init?: RequestInit) => {
      if (input === '/api/catalog') return Promise.resolve(jsonResponse(catalog))
      if (input === '/api/sessions' && init?.method === 'POST') return Promise.resolve(jsonResponse(liveOrdersSession('draft')))
      if (input.endsWith('/arm')) return Promise.resolve(jsonResponse(liveOrdersSession('armed')))
      if (input.endsWith('/run')) return Promise.resolve(jsonResponse(liveOrdersSession('running')))
      throw new Error(`Unexpected request: ${input}`)
    })
    vi.stubGlobal('fetch', fetchMock)
    vi.stubGlobal('EventSource', FakeEventSource)
    const user = userEvent.setup()
    render(<App />)

    await user.click(screen.getByRole('button', { name: /press start/i }))
    await user.click(screen.getByRole('button', { name: /choose the lead voice/i }))
    await user.click(screen.getByRole('button', { name: /add supporting lenses/i }))
    await user.click(screen.getByRole('button', { name: /reveal the fight card/i }))
    await pickRound(user, 'analyze_live_orders_without_slowing_checkout')
    await user.click(screen.getByRole('button', { name: /prepare fight card/i }))
    await user.click(await screen.findByRole('button', { name: /ring the bell/i }))

    // The same two-lane arena as Rounds 1-4, each lane named by what carries its checkout.
    const lakebaseLane = await screen.findByLabelText('Lakebase result')
    const awsLane = screen.getByLabelText('Aurora Serverless v2 result')
    expect(document.querySelector('.proof-screen')).not.toBeNull()
    expect(document.querySelector('.round6-screen')).toBeNull()
    expect(screen.getByRole('heading', { name: 'Move live application data into the lakehouse' })).toBeInTheDocument()
    expect(screen.getByText(/Round 6 · Live competitive proof/i)).toBeInTheDocument()
    expect(within(lakebaseLane).getByText('Lakebase built-in change feed')).toBeInTheDocument()
    expect(within(awsLane).getByText('AWS DMS + Glue from Aurora Serverless v2 (cold start)')).toBeInTheDocument()
    // Only AWS cold starts: Lakebase's feed is built in and always on.
    expect(lakebaseLane).not.toHaveTextContent(/cold start/i)
    expect(awsLane).toHaveTextContent("Reading the source's baseline before the bell")
    // No fair-start strip while the bout runs, and none under the verdict once it finishes.
    expect(screen.queryByText(/Lakebase: built-in change feed · AWS: DMS \+ Glue \(cold start\) · One checkout on both sources · Each clock stops at its own first exact Delta read/)).not.toBeInTheDocument()

    const source = FakeEventSource.instances.at(-1)!
    source.emit({
      sequence: 6, event: 'lane_update', occurred_at: '2026-08-18T00:00:01Z',
      payload: { lane_id: 'lakebase', state: 'connecting', elapsed_ms: 0, status: 'Committing the checkout', activity: { phase: 'starting', wire_call: null } },
    })
    source.emit({
      sequence: 7, event: 'lane_update', occurred_at: '2026-08-18T00:00:01Z',
      payload: { lane_id: 'competitor', state: 'connecting', elapsed_ms: 0, status: 'Committing the checkout', activity: { phase: 'starting', wire_call: null } },
    })
    const commentator = () => screen.getByLabelText(/ringside commentator/i)
    await waitFor(() => expect(commentator()).toHaveTextContent(/Lakebase built-in change feed: committing the checkout\. The feed is already on\./))
    expect(commentator()).toHaveTextContent(/AWS DMS \+ Glue from Aurora Serverless v2: committing the checkout\. DMS and Glue are starting cold\./)
    expect(commentator()).toHaveTextContent(/Bell\. The same checkout just hit both databases\. Now they race to the lakehouse\./)
    source.emit({
      sequence: 8, event: 'lane_update', occurred_at: '2026-08-18T00:00:12Z',
      payload: { lane_id: 'competitor', state: 'verifying', elapsed_ms: 1_050, status: 'AWS DMS + Glue from Aurora Serverless v2 is carrying the order', activity: { phase: 'waiting', wire_call: null } },
    })
    await waitFor(() => expect(commentator()).toHaveTextContent(/AWS DMS \+ Glue from Aurora Serverless v2: carrying the order\. The lakehouse is checked every second\./))
    source.emit({
      sequence: 9, event: 'lane_update', occurred_at: '2026-08-18T00:00:12Z',
      payload: { lane_id: 'lakebase', state: 'verified', elapsed_ms: 11_520, status: 'The exact order is in the lakehouse', activity: { phase: 'verified', wire_call: null } },
    })
    await waitFor(() => expect(lakebaseLane).toHaveTextContent('11.52s'))
    expect(commentator()).toHaveTextContent(/Lakebase built-in change feed is done at 11\.52s\. AWS DMS \+ Glue from Aurora Serverless v2 is still carrying it\./)
    expect(commentator()).toHaveTextContent(/Lakebase built-in change feed: the order is in the lakehouse at 11\.52s\./)

    source.emit({
      sequence: 10, event: 'run_finished', occurred_at: '2026-08-18T00:01:15Z',
      payload: { state: 'verified', session: liveOrdersSession('verified') },
    })
    await waitFor(() => expect(screen.getByLabelText('Aurora Serverless v2 result')).toHaveTextContent('74.10s'))
    expect(screen.getByLabelText('Lakebase result')).toHaveTextContent('11.52s')
    expect(document.querySelector('.remembered')).toHaveTextContent('LAKEBASE WINS · MARGIN 62.6s')
    expect(screen.queryByText(/Lakebase: built-in change feed · AWS: DMS \+ Glue \(cold start\) · One checkout on both sources · Each clock stops at its own first exact Delta read/)).not.toBeInTheDocument()
    // No re-do: the bout's AWS pipeline is running afterward, so it could not start cold.
    expect(screen.queryByRole('button', { name: /re-do/i })).not.toBeInTheDocument()
    expect(screen.getByRole('button', { name: /explain to the room/i })).toBeInTheDocument()
    expect(screen.getByRole('button', { name: /share the receipt/i })).toBeInTheDocument()
    expect(screen.getByRole('button', { name: /instant replay/i })).toBeInTheDocument()
    // Round 6 is the last round, so a verified bout continues to the six-round recap.
    expect(screen.getByRole('button', { name: /next · final recap/i })).toBeInTheDocument()
    expect(document.body).not.toHaveTextContent(/not built or timed|separate CDC stack|capability win|warm/i)

    await user.click(screen.getByRole('button', { name: /explain to the room/i }))
    const ringsideTake = screen.getByRole('dialog', { name: /for the sre/i })
    expect(ringsideTake).toHaveTextContent(
      /what happened.*The same checkout hit both databases at the bell\. Lakebase's built-in change feed, which is always on, had it in the lakehouse in 11\.52s\. AWS DMS \+ Glue from Aurora Serverless v2, started cold at the bell, took 74\.10s\. A second checkout committed on each side meanwhile as a sanity check\./i,
    )
    await user.click(within(ringsideTake).getByRole('button', { name: /back to the ring/i }))

    stubReceiptCanvas()
    await user.click(screen.getByRole('button', { name: /share the receipt/i }))
    const shareReceipt = await screen.findByRole('dialog', { name: /share the proof/i })
    const poster = within(shareReceipt).getByLabelText(/verified result poster preview/i)
    expect(within(poster).getByLabelText(/lakebase receipt result/i)).toHaveTextContent(/Lakebase built-in change feed.*11\.52s/)
    expect(within(poster).getByLabelText(/aurora serverless v2 receipt result/i)).toHaveTextContent(/AWS DMS \+ Glue from Aurora Serverless v2 \(cold start\).*74\.10s/)
    expect(poster).toHaveTextContent(/INTEGRITY · ORDER 00000000-0000-4000-8000-00000000009a · \$84\.50 · NONCE r6-bout-0123456789abcdef · SEPARATE CHECKOUT 00000000-0000-4000-8000-00000000009b COMMITTED/)
    expect(shareReceipt).not.toHaveTextContent(/not built or timed|separate CDC stack|no auto scale-to-zero/i)
    const writeText = vi.fn().mockResolvedValue(undefined)
    Object.defineProperty(navigator, 'clipboard', { configurable: true, value: { writeText } })
    await user.click(within(shareReceipt).getByRole('button', { name: /copy caption/i }))
    expect(writeText).toHaveBeenCalledWith(expect.stringMatching(
      /^Lakebase's built-in change feed put one live checkout into Delta 62\.58s before AWS DMS \+ Glue from Aurora Serverless v2, which cold started at the bell\.[\s\S]*🔴 Lakebase built-in change feed · 11\.52s[\s\S]*🔵 AWS DMS \+ Glue from Aurora Serverless v2 \(cold start\) · 74\.10s[\s\S]*Lakebase: built-in change feed · AWS: DMS \+ Glue \(cold start\)[\s\S]*Integrity · order 00000000-0000-4000-8000-00000000009a · \$84\.50/,
    ))
  })

  it('offers an instant replay on a verified two-lane Round 6', async () => {
    const catalog = {
      ...FALLBACK_CATALOG,
      rounds: FALLBACK_CATALOG.rounds.map((round) => round.id === 'analyze_live_orders_without_slowing_checkout'
        ? { ...round, availability: 'ready' as const }
        : round),
    }
    const fetchMock = vi.fn().mockImplementation((input: string, init?: RequestInit) => {
      if (input === '/api/catalog') return Promise.resolve(jsonResponse(catalog))
      if (input === '/api/sessions' && init?.method === 'POST') return Promise.resolve(jsonResponse(liveOrdersSession('draft')))
      if (input.endsWith('/arm')) return Promise.resolve(jsonResponse(liveOrdersSession('armed')))
      if (input.endsWith('/run')) return Promise.resolve(jsonResponse(liveOrdersSession('verified')))
      throw new Error(`Unexpected request: ${input}`)
    })
    vi.stubGlobal('fetch', fetchMock)
    vi.stubGlobal('EventSource', FakeEventSource)
    const user = userEvent.setup()
    render(<App />)

    await user.click(screen.getByRole('button', { name: /press start/i }))
    await user.click(screen.getByRole('button', { name: /choose the lead voice/i }))
    await user.click(screen.getByRole('button', { name: /add supporting lenses/i }))
    await user.click(screen.getByRole('button', { name: /reveal the fight card/i }))
    await pickRound(user, 'analyze_live_orders_without_slowing_checkout')
    await user.click(screen.getByRole('button', { name: /prepare fight card/i }))
    await user.click(await screen.findByRole('button', { name: /ring the bell/i }))

    await user.click(await screen.findByRole('button', { name: /instant replay/i }))
    const replay = screen.getByRole('dialog', { name: /move live application data into the lakehouse/i })
    expect(replay).toHaveTextContent(/instant replay · round 6/i)

    const replayStory = within(replay).getByLabelText('Play-by-play')
    expect(replayStory).toHaveTextContent(/Bell\. The same \$84\.50 checkout commits on both databases\. DMS and Glue start cold; Lakebase's feed is already on\./i)
    expect(replayStory).toHaveTextContent(/11\.52s.*Lakebase built-in change feed.*The order shows up in the lakehouse\. Clock stops/i)
    expect(replayStory).toHaveTextContent(/74\.10s.*AWS DMS \+ Glue from Aurora Serverless v2.*The order shows up in the lakehouse\. Clock stops/i)
    expect(replayStory).toHaveTextContent(/Meanwhile.*A second checkout committed on each side as a sanity check/i)
    expect(within(replayStory).getAllByText('11.52s')).toHaveLength(3)
    expect(within(replayStory).getAllByText('74.10s')).toHaveLength(3)
    expect(replayStory).not.toHaveTextContent(/not built or timed|no AWS race|CDC stack/i)

    await user.click(within(replay).getByText(/view full evidence/i))
    expect(replay).not.toHaveTextContent(/Opponent lane/i)
    const prepareStep = within(replay).getByText(/Before the bell AWS’s pipeline was confirmed parked/i).closest('.replay-evidence-step')!
    expect(prepareStep).toHaveTextContent(/CDF_STATE_STREAMING/)
    expect(prepareStep).toHaveTextContent(/Built into the database and always on/)
    expect(prepareStep).toHaveTextContent(/DMS\.DescribeReplicationTasks → stopped · Glue\.GetJobRuns → no active run/)
    const bellStep = within(replay).getByText(/One bell committed the same checkout on both sources/i).closest('.replay-evidence-step')!
    expect(bellStep).toHaveTextContent(/Commit skew3 ms/)
    expect(bellStep).toHaveTextContent(/Recorded, never scored/)
    expect(bellStep).toHaveTextContent(/DMS\.StartReplicationTask\(StartReplicationTaskType=resume-processing\) \+ Glue\.StartJobRun/)
    expect(bellStep).toHaveTextContent(/Run jr_fixture appends DMS’s change files/)
    const readStep = within(replay).getByText(/One verifier read both Delta histories every second/i).closest('.replay-evidence-step')!
    expect(readStep).toHaveTextContent(/00000000-0000-4000-8000-00000000009a · \$84\.50 · nonce r6-bout-0123456789abcdef/)
    expect(readStep).toHaveTextContent(/12 reads of its change-feed history/)
    expect(readStep).toHaveTextContent(/75 reads of its DMS history/)
    expect(readStep).toHaveTextContent(/Order 00000000-0000-4000-8000-00000000009b, a second order/)
    const verdictStep = within(replay).getByText(/A lane wins only if its first exact read completed/i).closest('.replay-evidence-step')!
    expect(verdictStep).toHaveTextContent(/still running 900 s after the bell leaves a lower bound, never a margin/)
    expect(verdictStep).toHaveTextContent(/Change feed LSN42/)
    expect(verdictStep).toHaveTextContent(/DMS commit time2026-08-18 00:00:01/)
    // The blue corner's calls are headed by its stack, not the database alone.
    expect(within(replay).getAllByText('AWS DMS + Glue from Aurora Serverless v2').length).toBeGreaterThan(0)
  })

  it('declares no result and offers no share when Round 6’s AWS lane errors', async () => {
    const catalog = {
      ...FALLBACK_CATALOG,
      rounds: FALLBACK_CATALOG.rounds.map((round) => round.id === 'analyze_live_orders_without_slowing_checkout'
        ? { ...round, availability: 'ready' as const }
        : round),
    }
    const fetchMock = vi.fn().mockImplementation((input: string, init?: RequestInit) => {
      if (input === '/api/catalog') return Promise.resolve(jsonResponse(catalog))
      if (input === '/api/sessions' && init?.method === 'POST') return Promise.resolve(jsonResponse(liveOrdersSession('draft', 'aws_errored')))
      if (input.endsWith('/arm')) return Promise.resolve(jsonResponse(liveOrdersSession('armed', 'aws_errored')))
      if (input.endsWith('/run')) return Promise.resolve(jsonResponse(liveOrdersSession('failed', 'aws_errored')))
      throw new Error(`Unexpected request: ${input}`)
    })
    vi.stubGlobal('fetch', fetchMock)
    vi.stubGlobal('EventSource', FakeEventSource)
    const user = userEvent.setup()
    render(<App />)

    await user.click(screen.getByRole('button', { name: /press start/i }))
    await user.click(screen.getByRole('button', { name: /choose the lead voice/i }))
    await user.click(screen.getByRole('button', { name: /add supporting lenses/i }))
    await user.click(screen.getByRole('button', { name: /reveal the fight card/i }))
    await pickRound(user, 'analyze_live_orders_without_slowing_checkout')
    await user.click(screen.getByRole('button', { name: /prepare fight card/i }))
    await user.click(await screen.findByRole('button', { name: /ring the bell/i }))

    // A lane that errored measured nothing, so Lakebase's read wins nothing over it.
    expect(await screen.findByText('NO DECLARED WINNER · COMPARISON INCOMPLETE · MARGIN N/A')).toBeInTheDocument()
    expect(screen.getByText('Outcome incomplete')).toBeInTheDocument()
    const awsLane = screen.getByLabelText('Aurora Serverless v2 result')
    expect(awsLane).toHaveTextContent('Could not verify')
    expect(awsLane).toHaveTextContent('The Glue run ended FAILED: no error message')
    expect(screen.getByLabelText('Lakebase result')).toHaveTextContent('11.52s')
    expect(screen.queryByRole('button', { name: /re-do/i })).not.toBeInTheDocument()
    expect(screen.queryByRole('button', { name: /share the receipt/i })).not.toBeInTheDocument()
    // A failed bout is not a verified Round 6, so it does not open the six-round recap.
    expect(screen.queryByRole('button', { name: /final recap/i })).not.toBeInTheDocument()
  })

  it('shows Round 6 without its AWS lane as Lakebase alone, never as a missing AWS stack', async () => {
    const catalog = {
      ...FALLBACK_CATALOG,
      rounds: FALLBACK_CATALOG.rounds.map((round) => round.id === 'analyze_live_orders_without_slowing_checkout'
        ? { ...round, availability: 'ready' as const }
        : round),
    }
    const fetchMock = vi.fn().mockImplementation((input: string, init?: RequestInit) => {
      if (input === '/api/catalog') return Promise.resolve(jsonResponse(catalog))
      if (input === '/api/sessions' && init?.method === 'POST') return Promise.resolve(jsonResponse(liveOrdersSession('draft', 'without_aws_lane')))
      if (input.endsWith('/arm')) return Promise.resolve(jsonResponse(liveOrdersSession('armed', 'without_aws_lane')))
      if (input.endsWith('/run')) return Promise.resolve(jsonResponse(liveOrdersSession('verified', 'without_aws_lane')))
      throw new Error(`Unexpected request: ${input}`)
    })
    vi.stubGlobal('fetch', fetchMock)
    vi.stubGlobal('EventSource', FakeEventSource)
    const user = userEvent.setup()
    render(<App />)

    await user.click(screen.getByRole('button', { name: /press start/i }))
    await user.click(screen.getByRole('button', { name: /choose the lead voice/i }))
    await user.click(screen.getByRole('button', { name: /add supporting lenses/i }))
    await user.click(screen.getByRole('button', { name: /reveal the fight card/i }))
    await pickRound(user, 'analyze_live_orders_without_slowing_checkout')
    await user.click(screen.getByRole('button', { name: /prepare fight card/i }))
    await user.click(await screen.findByRole('button', { name: /ring the bell/i }))

    const awsLane = await screen.findByLabelText('Aurora Serverless v2 result')
    expect(awsLane).toHaveTextContent('Not installed')
    expect(awsLane).not.toHaveTextContent(/scale-to-zero/i)
    expect(screen.getAllByText(/Round 6’s AWS lane is not installed here/).length).toBeGreaterThan(0)
    expect(document.body).not.toHaveTextContent(/separate CDC stack|not built or timed|RDS has no automatic scale-to-zero wake/)
    expect(document.querySelector('.remembered')).toHaveTextContent('LAKEBASE 11.5s · AWS LANE NOT INSTALLED')
  })

  it('coalesces SSE error refreshes, replaces the failed stream, and recovers a missed terminal event', async () => {
    const refresh = deferred<ReturnType<typeof jsonResponse>>()
    const running = session('running')
    const terminal: DemoSession = {
      ...session('verified'),
      updated_at: '2026-08-17T00:00:03Z',
      lanes: {
        lakebase: { ...running.lanes.lakebase, state: 'verified', elapsed_ms: 900, status: 'Transaction verified' },
        competitor: { ...running.lanes.competitor, state: 'verified', elapsed_ms: 1200, status: 'Transaction verified' },
      },
      remembered_result: 'LAKEBASE WINS BY 0.30s',
    }
    const fetchMock = vi.fn().mockImplementation((input: string, init?: RequestInit) => {
      if (input === '/api/catalog') return Promise.resolve(jsonResponse(FALLBACK_CATALOG))
      if (input === '/api/sessions' && init?.method === 'POST') return Promise.resolve(jsonResponse(session('draft')))
      if (input.endsWith('/arm')) return Promise.resolve(jsonResponse(session('armed')))
      if (input.endsWith('/run')) return Promise.resolve(jsonResponse(running))
      if (input === '/api/sessions/session-1') return refresh.promise
      throw new Error(`Unexpected request: ${input}`)
    })
    vi.stubGlobal('fetch', fetchMock)
    vi.stubGlobal('EventSource', FakeEventSource)
    const user = userEvent.setup()
    render(<App />)

    await user.click(screen.getByRole('button', { name: /press start/i }))
    await user.click(screen.getByRole('button', { name: /choose the lead voice/i }))
    await user.click(screen.getByRole('button', { name: /add supporting lenses/i }))
    await user.click(screen.getByRole('button', { name: /reveal the fight card/i }))
    await user.click(await screen.findByRole('button', { name: /prepare fight card/i }))
    await user.click(await screen.findByRole('button', { name: /ring the bell/i }))

    const source = FakeEventSource.instances.at(-1)!
    source.onerror?.()
    source.onerror?.()
    expect(await screen.findByRole('alert')).toHaveTextContent(/live evidence stream interrupted/i)
    await waitFor(() => expect(fetchMock.mock.calls.filter((call) => call[0] === '/api/sessions/session-1')).toHaveLength(1))
    expect(source.close).toHaveBeenCalledTimes(1)

    refresh.resolve(jsonResponse(terminal))
    expect(await screen.findByText('LAKEBASE WINS BY 0.30s')).toBeInTheDocument()
    await waitFor(() => expect(screen.queryByText(/live evidence stream interrupted/i)).not.toBeInTheDocument())
    expect(source.close).toHaveBeenCalledTimes(1)
  })

  it('freezes Round 2 clocks while the live proof is offline, then resumes from the stream and accepts the terminal receipt', async () => {
    const running = safeChangeSession('running')
    const verified: DemoSession = {
      ...safeChangeSession('verified'),
      updated_at: '2026-08-17T00:00:10Z',
    }
    const fetchMock = vi.fn().mockImplementation((input: string, init?: RequestInit) => {
      if (input === '/api/catalog') return Promise.resolve(jsonResponse(FALLBACK_CATALOG))
      if (input === '/api/sessions' && init?.method === 'POST') return Promise.resolve(jsonResponse(safeChangeSession('draft')))
      if (input.endsWith('/arm')) return Promise.resolve(jsonResponse(safeChangeSession('armed')))
      if (input.endsWith('/run')) return Promise.resolve(jsonResponse(running))
      if (input === '/api/sessions/session-1') return Promise.reject(new TypeError('backend offline'))
      throw new Error(`Unexpected request: ${input}`)
    })
    vi.stubGlobal('fetch', fetchMock)
    vi.stubGlobal('EventSource', FakeEventSource)
    const user = userEvent.setup()
    render(<App />)

    await user.click(screen.getByRole('button', { name: /press start/i }))
    await user.click(screen.getByRole('button', { name: /choose the lead voice/i }))
    await user.click(screen.getByRole('radio', { name: /stacktrace jack/i }))
    await user.click(screen.getByRole('button', { name: /add supporting lenses/i }))
    await user.click(screen.getByRole('button', { name: /reveal the fight card/i }))
    await user.click(await screen.findByRole('button', { name: /prepare fight card/i }))
    await user.click(await screen.findByRole('button', { name: /ring the bell/i }))

    const source = FakeEventSource.instances.at(-1)!
    source.open()
    const lakebaseClock = (await screen.findByLabelText('Lakebase result')).querySelector('.lane-time')!
    const competitorClock = screen.getByLabelText('Aurora Serverless v2 result').querySelector('.lane-time')!
    await waitFor(() => expect(lakebaseClock).not.toHaveTextContent('0.00s'))

    source.onerror?.()

    expect(await screen.findByRole('alert')).toHaveTextContent(/reconnect/i)
    expect(screen.getByText(/proof paused.*reconnecting/i)).toBeInTheDocument()
    expect(lakebaseClock.closest('.proof-screen')).toHaveAttribute('data-session-state', 'offline')
    await waitFor(() => {
      expect(lakebaseClock).toHaveAttribute('data-live', 'false')
      expect(competitorClock).toHaveAttribute('data-live', 'false')
    })
    await waitFor(() => expect(fetchMock.mock.calls.some(
      (call) => call[0] === '/api/sessions/session-1',
    )).toBe(true))
    const frozenLakebase = lakebaseClock.textContent
    const frozenCompetitor = competitorClock.textContent
    await new Promise((resolve) => window.setTimeout(resolve, 120))
    expect(lakebaseClock).toHaveTextContent(frozenLakebase!)
    expect(competitorClock).toHaveTextContent(frozenCompetitor!)

    await waitFor(() => expect(FakeEventSource.instances.length).toBeGreaterThan(1))
    const reconnected = FakeEventSource.instances.at(-1)!
    reconnected.open()
    reconnected.emit({
      sequence: 1,
      event: 'lane_update',
      occurred_at: running.updated_at,
      payload: {
        lane_id: 'lakebase',
        state: 'connecting',
        elapsed_ms: running.lanes.lakebase.elapsed_ms,
        status: running.lanes.lakebase.status,
      },
    })

    await waitFor(() => {
      expect(lakebaseClock).toHaveAttribute('data-live', 'true')
      expect(competitorClock).toHaveAttribute('data-live', 'true')
      expect(lakebaseClock.closest('.proof-screen')).toHaveAttribute('data-session-state', 'running')
      expect(screen.queryByText(/live evidence stream interrupted/i)).not.toBeInTheDocument()
    })
    await waitFor(() => expect(lakebaseClock.textContent).not.toBe(frozenLakebase))

    reconnected.emit({
      sequence: 9,
      event: 'run_finished',
      occurred_at: verified.updated_at,
      payload: { state: 'verified', session: verified },
    })

    await waitFor(() => expect(lakebaseClock).toHaveTextContent('1.80s'))
    expect(competitorClock).toHaveTextContent('9.80s')
    expect(screen.getByText(/lakebase.*8\.00 seconds sooner/i)).toBeInTheDocument()
  })

  it('clears a stale live snapshot when authoritative session lookup returns 404', async () => {
    const fetchMock = vi.fn().mockImplementation((input: string, init?: RequestInit) => {
      if (input === '/api/catalog') return Promise.resolve(jsonResponse(FALLBACK_CATALOG))
      if (input === '/api/sessions' && init?.method === 'POST') return Promise.resolve(jsonResponse(session('draft')))
      if (input.endsWith('/arm')) return Promise.resolve(jsonResponse(session('armed')))
      if (input.endsWith('/run')) return Promise.resolve(jsonResponse(session('running')))
      if (input === '/api/sessions/session-1') {
        return Promise.resolve({
          ok: false,
          status: 404,
          statusText: 'Not Found',
          json: async () => ({ detail: 'Session not found' }),
        })
      }
      throw new Error(`Unexpected request: ${input}`)
    })
    vi.stubGlobal('fetch', fetchMock)
    vi.stubGlobal('EventSource', FakeEventSource)
    const user = userEvent.setup()
    render(<App />)

    await user.click(screen.getByRole('button', { name: /press start/i }))
    await user.click(screen.getByRole('button', { name: /choose the lead voice/i }))
    await user.click(screen.getByRole('button', { name: /add supporting lenses/i }))
    await user.click(screen.getByRole('button', { name: /reveal the fight card/i }))
    await user.click(await screen.findByRole('button', { name: /prepare fight card/i }))
    await user.click(await screen.findByRole('button', { name: /ring the bell/i }))

    FakeEventSource.instances.at(-1)!.onerror?.()

    expect(await screen.findByRole('button', { name: /prepare fight card/i })).toBeInTheDocument()
    expect(screen.queryByText(/live evidence stream interrupted/i)).not.toBeInTheDocument()
    expect(audioMocks.stopOriginalRoundTheme).toHaveBeenCalled()
  })

  it.each([
    'survive_connection_spike',
    'analyze_live_orders_without_slowing_checkout',
  ] as const)('never renders or executes generic redo for %s', async (roundId) => {
    const selectedRound = {
      ...FALLBACK_CATALOG.rounds.find((round) => round.id === roundId)!,
      availability: 'ready' as const,
      competitors: ['aurora_serverless_v2', 'rds_postgres'] as DemoSession['round']['competitors'],
    }
    const catalog = {
      ...FALLBACK_CATALOG,
      rounds: FALLBACK_CATALOG.rounds.map((round) => round.id === roundId ? selectedRound : round),
    }
    const withRound = (state: DemoSession['state']): DemoSession => {
      if (roundId === 'analyze_live_orders_without_slowing_checkout') {
        return { ...liveOrdersSession(state), round: selectedRound }
      }
      const base = session(state)
      return {
        ...base,
        round: selectedRound,
        remembered_result: state === 'verified' ? 'ROUND VERIFIED' : null,
      }
    }
    const fetchMock = vi.fn().mockImplementation((input: string, init?: RequestInit) => {
      if (input === '/api/catalog') return Promise.resolve(jsonResponse(catalog))
      if (input === '/api/receipts') return Promise.resolve(jsonResponse({ receipts: ledgerReceipts() }))
      if (input === '/api/sessions' && init?.method === 'POST') return Promise.resolve(jsonResponse(withRound('draft')))
      if (input.endsWith('/arm')) return Promise.resolve(jsonResponse(withRound('armed')))
      if (input.endsWith('/run')) return Promise.resolve(jsonResponse(withRound('verified')))
      throw new Error(`Unexpected request: ${input}`)
    })
    vi.stubGlobal('fetch', fetchMock)
    vi.stubGlobal('EventSource', FakeEventSource)
    const user = userEvent.setup()
    render(<App />)

    await user.click(screen.getByRole('button', { name: /press start/i }))
    await user.click(screen.getByRole('button', { name: /choose the lead voice/i }))
    await user.click(screen.getByRole('button', { name: /add supporting lenses/i }))
    await user.click(screen.getByRole('button', { name: /reveal the fight card/i }))
    await pickRound(user, roundId)
    await user.click(screen.getByRole('button', { name: /prepare fight card/i }))
    await user.click(await screen.findByRole('button', { name: /ring the bell/i }))

    const expectedHeading = roundId === 'analyze_live_orders_without_slowing_checkout'
      ? 'Move live application data into the lakehouse'
      : selectedRound.title
    expect(await screen.findByRole('heading', { name: expectedHeading })).toBeInTheDocument()
    expect(screen.queryByRole('button', { name: /re-do round/i })).not.toBeInTheDocument()
    expect(fetchMock.mock.calls.some((call) => String(call[0]).endsWith('/cooldown'))).toBe(false)
    if (roundId === 'analyze_live_orders_without_slowing_checkout') {
      // Round 6 races in the same arena as Rounds 1-4 now, and its verified bout
      // is still the one that opens the six-round recap.
      expect(document.querySelector('.proof-screen')).not.toBeNull()
      expect(screen.getByLabelText('Lakebase result')).toHaveTextContent('11.52s')
      expect(screen.getByLabelText('Aurora Serverless v2 result')).toHaveTextContent('74.10s')
      expect(document.querySelector('.remembered')).toHaveTextContent('LAKEBASE WINS · MARGIN 62.6s')
      expect(screen.getByRole('button', { name: /explain to the room/i })).toBeInTheDocument()
      expect(screen.getByRole('button', { name: /share the receipt/i })).toBeInTheDocument()
      const finalRecap = screen.getByRole('button', { name: /next.*final recap/i })
      expect(finalRecap).toBeInTheDocument()
      // Share and Next end the bout together, on their own row, as in every round:
      // the layout Ryan liked on Round 1, where it once fell out of wrapping.
      const endRow = document.querySelector('.proof-actions > .proof-actions-primary')
      expect(Array.from(endRow?.children ?? []).map((button) => button.textContent)).toEqual([
        'Start · Share the receipt',
        'A · Next · Final recap',
      ])

      await user.click(screen.getByRole('button', { name: /explain to the room/i }))
      expect(screen.getByRole('dialog', { name: /for the sre/i })).toHaveTextContent(
        /what happened.*Lakebase's built-in change feed, which is always on, had it in the lakehouse in 11\.52s\. AWS DMS \+ Glue from Aurora Serverless v2, started cold at the bell, took 74\.10s\. A second checkout committed on each side meanwhile as a sanity check\./i,
      )
      await user.click(within(screen.getByRole('dialog', { name: /for the sre/i })).getByRole('button', { name: /back to the ring/i }))
      stubReceiptCanvas()
      await user.click(finalRecap)
      const finale = screen.getByLabelText(/six-round final recap/i)
      expect(finale).toHaveTextContent(/six rounds/i)
      const rows = within(finale).getByLabelText(/all six round summaries/i)
      expect(rows.children).toHaveLength(6)
      // Round 5 is the fan-in protocol now: the summary row names the held-client
      // target and the hold, not the bounded protocol's attempt count.
      expect(finale).toHaveTextContent(
        /ready a pooled path.*10,000 clients held \/ lane.*multiplexing proved/i,
      )

      // The fight card's own fighters, named once with their own chips.
      const corners = within(finale).getByLabelText('Corners')
      expect(corners).toHaveTextContent(/LB.*LAKEBASE/)
      expect(corners).toHaveTextContent(/AUR.*Aurora Serverless v2/)

      /* The headline requirement: every round says who took it, and each of the
         five outcomes is worded for what actually happened rather than being
         flattened into one. */
      await waitFor(() => expect(rows.children[0]).toHaveTextContent(/LB.*LAKEBASE.*2\.32s/))
      const [clean, stopped, abandoned, uncontested, unrun, live] = Array.from(rows.children)
      expect(clean).toHaveAttribute('data-status', 'lakebase_faster')
      // The visual verdict repeats only the winner's figure. Assistive tech gets
      // one compact lane summary that includes the losing clock as well, while
      // the painted bars themselves stay out of the accessibility tree.
      const cleanLaneFacts = within(clean as HTMLElement).getByRole('group', {
        name: /lane facts.*lakebase: 2\.32s.*rds postgresql: 13\.42s/i,
      })
      expect(cleanLaneFacts).not.toHaveAttribute('aria-hidden')
      expect(cleanLaneFacts.querySelectorAll('.finale-lane[aria-hidden="true"]')).toHaveLength(2)
      // Each row wears the chip of the corner it was against, not the session's: this
      // Round 1 ran against RDS while the Round 6 just finished ran against Aurora.
      expect(clean.querySelector('.finale-lane[data-corner="blue"] > b')).toHaveTextContent('RDS')
      expect(stopped.querySelector('.finale-lane[data-corner="blue"] > b')).toHaveTextContent('AUR')

      // A stopped round keeps both figures, dates itself, and refuses a margin.
      expect(stopped).toHaveAttribute('data-status', 'lakebase_finished')
      expect(stopped).toHaveTextContent(/LAKEBASE.*10\.00s.*STOPPED SHORT/)
      // Their figure is a floor, printed in minutes because a minute-and-a-half
      // lane is clearer as 1m 30s than 90.00s, and with its units, because a bare
      // 1:30 beside 10.00s read as the faster lane.
      expect(stopped).toHaveTextContent(
        /AURORA SERVERLESS V2 · UNVERIFIED WHEN STOPPED · LOWER BOUND 1m 30s · MARGIN N\/A/,
      )
      // 10s versus >90s is censored evidence, not an exact 1:9 ratio. Neither
      // track gets a proportional fill, and the opponent track carries explicit
      // lower-bound semantics instead.
      expect(stopped.querySelectorAll('.finale-track > i')).toHaveLength(0)
      // The track says it with ">", which fits: "LOWER BOUND 1m 30s" was cut to
      // "LOWER BOUND…" on a tile's narrow track and hid the number.
      expect(stopped.querySelector('.finale-track[data-lower-bound="true"]')).toHaveTextContent(
        '>1m 30s',
      )
      // A result sealed on an earlier day says so, or the ledger reads as one
      // sitting.
      expect(stopped).toHaveTextContent(/\d+ [A-Z]{3}$/)

      // Attempted and stopped before either lane measured anything. Not "never
      // run", which is what this used to render as.
      expect(abandoned).toHaveAttribute('data-status', 'abandoned')
      expect(abandoned).toHaveTextContent(/NO RESULT DECLARED.*ABANDONED/)

      /* No opponent lane at all: a real Lakebase figure, a winner, and the
         absence attributed to the blue corner. Round 4 races AWS wherever its lane
         is installed, so the blue corner says the lane was not installed here, not
         that AWS has no path. No margin and no opponent name, because neither
         exists. */
      expect(uncontested).toHaveAttribute('data-status', 'uncontested')
      expect(uncontested).toHaveTextContent(/LB.*LAKEBASE.*8\.63s.*UNCONTESTED/)
      expect(uncontested).toHaveTextContent(/BLUE CORNER · AWS LANE NOT INSTALLED/)
      expect(uncontested).not.toHaveTextContent(/NO EQUIVALENT NATIVE PATH|MARGIN/)

      // Said once, in the tile's foot; its bars stay empty rather than repeat it.
      expect(unrun).toHaveAttribute('data-status', 'unrun')
      expect(unrun.textContent?.match(/NOT RUN YET/g)).toHaveLength(1)
      expect(unrun.querySelectorAll('.finale-track > em')).toHaveLength(0)

      // The round just run: a raced Round 6, with the figure this room watched,
      // and the AWS lane's minutes named as minutes.
      expect(live).toHaveAttribute('data-status', 'lakebase_faster')
      expect(live).toHaveAttribute('data-latest', 'true')
      expect(live).toHaveTextContent(/LAKEBASE.*11\.52s/)
      expect(live).toHaveTextContent(/AUR1m 14s/)

      // The claims strip is gone; the ledger shows results and nothing else.
      expect(finale).not.toHaveTextContent(/proof contracts name exact stop gates/i)
      expect(finale).not.toHaveTextContent(/not a benchmark/i)
      const shareFullCard = await within(finale).findByRole('button', { name: /share the full card/i })
      const finaleCanvas = canvasRecordingWithText(/^SIX ROUNDS\.$/)
      expect(finaleCanvas, 'finale canvas was not drawn').toBeDefined()
      expect(canvasTexts(finaleCanvas!)).toEqual(expect.arrayContaining([
        'SIX ROUNDS.',
        '01',
        '02',
        '03',
        '04',
        '05',
        '06',
        'ONE LIVE RUN PER ROUND · NOT A BENCHMARK',
      ]))
      const firstRoundBars = finaleCanvas!.operations
        .filter(isFillRect)
        .filter((operation) => (
          operation.x === 94
          && operation.height === 12
          && (operation.y === 398 || operation.y === 420)
        ))
        .map((operation) => ({
          corner: operation.fillStyle,
          y: operation.y,
          width: operation.width,
        }))
      // Round 1 is 2.324s vs 13.417s: red is the shorter 20px fill and blue
      // is the full 118px track. This catches blank and visually reversed cards.
      expect(firstRoundBars).toEqual([
        { corner: '#e8482e', y: 398, width: 20 },
        { corner: '#4a83e8', y: 420, width: 118 },
      ])
      const writeText = vi.fn().mockResolvedValue(undefined)
      Object.defineProperty(navigator, 'clipboard', { configurable: true, value: { writeText } })
      Object.defineProperty(URL, 'createObjectURL', { configurable: true, value: vi.fn(() => 'blob:finale') })
      Object.defineProperty(URL, 'revokeObjectURL', { configurable: true, value: vi.fn() })
      const downloadClick = vi.spyOn(HTMLAnchorElement.prototype, 'click').mockImplementation(() => undefined)
      const openLinkedIn = vi.spyOn(window, 'open').mockReturnValue(null)
      await user.click(shareFullCard)
      expect(openLinkedIn).toHaveBeenCalledWith(
        'https://www.linkedin.com/feed/?shareActive=true',
        '_blank',
        'noopener,noreferrer',
      )
      expect(downloadClick).toHaveBeenCalledTimes(1)
      expect(writeText).toHaveBeenCalledWith(expect.stringMatching(
        /Six proof contracts.*01 · Wake from zero.*05 · Both pooled paths.*06 · Live checkout → exact Delta read.*Latest live proof, Round 6: Lakebase 11\.52s · AWS DMS \+ Glue from Aurora Serverless v2 \(cold start\) 74\.10s · LAKEBASE WINS · MARGIN 62\.6s\..*not a benchmark/is,
      ))
      const caption = writeText.mock.calls[0][0] as string
      expect(caption).not.toMatch(/capability proofs|not built or timed/i)
      expect(finale).toHaveTextContent(/ready.*downloaded png.*copied caption/i)
      expect(fetchMock.mock.calls.some((call) => String(call[0]).endsWith('/cooldown'))).toBe(false)
    }
  })

  it('turns Analyst, DBA, and Architect tabs into materially different room talk tracks', async () => {
    const analyst = FALLBACK_CATALOG.personas.find((persona) => persona.id === 'data_analyst')!
    const dba = FALLBACK_CATALOG.personas.find((persona) => persona.id === 'dba')!
    const architect = FALLBACK_CATALOG.personas.find((persona) => persona.id === 'architect_it')!
    const verified: DemoSession = {
      ...safeChangeSession('verified'),
      corners: ['cost', 'simplicity', 'performance'],
      primary_persona: analyst,
      secondary_personas: [dba, architect],
    }
    const fetchMock = vi.fn().mockImplementation((input: string, init?: RequestInit) => {
      if (input === '/api/catalog') return Promise.resolve(jsonResponse(FALLBACK_CATALOG))
      if (input === '/api/sessions' && init?.method === 'POST') return Promise.resolve(jsonResponse(safeChangeSession('draft')))
      if (input.endsWith('/arm')) return Promise.resolve(jsonResponse(safeChangeSession('armed')))
      if (input.endsWith('/run')) return Promise.resolve(jsonResponse(verified))
      throw new Error(`Unexpected request: ${input}`)
    })
    vi.stubGlobal('fetch', fetchMock)
    vi.stubGlobal('EventSource', FakeEventSource)
    const user = userEvent.setup()
    render(<App />)

    await user.click(screen.getByRole('button', { name: /press start/i }))
    await user.click(screen.getByRole('button', { name: /choose the lead voice/i }))
    await user.click(screen.getByRole('radio', { name: /stacktrace jack/i }))
    await user.click(screen.getByRole('button', { name: /add supporting lenses/i }))
    await user.click(screen.getByRole('button', { name: /reveal the fight card/i }))
    await user.click(await screen.findByRole('button', { name: /prepare fight card/i }))
    await user.click(await screen.findByRole('button', { name: /ring the bell/i }))

    const ringside = await screen.findByLabelText(/what the result means at ringside/i)
    const optionalRedo = screen.getByRole('button', { name: /re-do round/i })
    expect(optionalRedo.parentElement).not.toHaveTextContent('★ proves a different product behavior')
    // The strip is a roster now. It names who is at ringside and which
    // priorities are selected, and carries no evidence sentences at all.
    expect(within(ringside).queryByLabelText(/selected priority evidence/i)).not.toBeInTheDocument()
    expect(ringside).toHaveTextContent(/selected · cost \+ simplicity \+ performance/i)
    expect(ringside).not.toHaveTextContent(/developer wait measured/i)
    expect(ringside).not.toHaveTextContent(/orchestrator ran create → migrate/i)
    within(ringside).getAllByRole('article').forEach((card) => {
      expect(card.querySelector('img')).not.toBeNull()
      expect(card.querySelector('p')).toBeNull()
    })

    // The dialog keeps the exact receipt, but its speaking order is the person
    // in the room rather than a generic benchmark report.
    await user.click(screen.getByRole('button', { name: /explain to the room/i }))
    const take = await screen.findByRole('dialog', { name: /for the data analyst/i })
    const identity = take.querySelector('.ringside-persona-identity')!
    expect(identity.querySelector('img')).not.toBeNull()
    expect(identity).toHaveTextContent(`AKA ${analyst.nickname}`)
    const panel = within(take).getByRole('tabpanel')
    expect([...panel.children].map((child) => child.className)).toEqual([
      'ringside-cue ringside-result',
      'ringside-cue ringside-why',
      'ringside-cue ringside-lenses',
      'ringside-cue ringside-ask',
    ])
    expect(panel.querySelector('details')).toBeNull()
    expect(panel.querySelector('article')).toBeNull()
    expect(panel.querySelector('img')).toBeNull()
    const fieldText = (label: RegExp) => within(take).getByRole('heading', { name: label }).closest('section')!.textContent!
    const analystFields = {
      result: fieldText(/^what happened$/i),
      why: fieldText(/^why it matters to you$/i),
      ask: fieldText(/^ask the room$/i),
    }
    expect(analystFields.result).toMatch(/same source, same schema change.*isolated copy.*proved the source untouched.*lakebase: 1\.80s.*aurora serverless v2: 9\.80s.*rollout and customer traffic weren't tested/i)
    expect(analystFields.why).toMatch(/column change that would break your reports gets caught here, on a copy/i)
    expect(analystFields.ask).toMatch(/when a schema change lands, who finds out first: you, or a failed pipeline\?/i)
    // Every priority the room picked is a labeled row, and nothing else is.
    const lensRows = [...panel.querySelectorAll('.ringside-lenses li')]
    expect(lensRows.length).toBeGreaterThan(0)
    for (const row of lensRows) {
      expect(row.querySelector('b')?.textContent).toMatch(/^(cost|simplicity|performance)$/)
      expect(row.querySelector('span')?.textContent?.trim().length).toBeGreaterThan(0)
    }
    expect(take).not.toHaveTextContent(
      /success measure|proof scope|point to the proof|they care about|shared exact proof|pricing receipt/i,
    )

    const analystTab = within(take).getByRole('tab', { name: /^data analyst$/i })
    const dbaTab = within(take).getByRole('tab', { name: /^dba$/i })
    expect(analystTab).toHaveAttribute('aria-selected', 'true')
    analystTab.focus()
    await user.keyboard('{ArrowRight}')
    expect(dbaTab).toHaveFocus()
    expect(dbaTab).toHaveAttribute('aria-selected', 'true')
    expect(take).toHaveAccessibleName(/for the dba/i)
    expect(identity).toHaveTextContent(`AKA ${dba.nickname}`)
    const dbaFields = {
      result: fieldText(/^what happened$/i),
      why: fieldText(/^why it matters to you$/i),
      ask: fieldText(/^ask the room$/i),
    }
    expect(dbaFields.why).toMatch(/copy took the migration and a real transaction while the source stayed exactly as it was, schema and data/i)
    expect(dbaFields.ask).toMatch(/what does it take you today to hand a team a safe copy of production/i)
    expect(dbaFields.why).not.toBe(analystFields.why)
    expect(dbaFields.ask).not.toBe(analystFields.ask)
    expect(dbaFields.result).toBe(analystFields.result)

    await user.keyboard('{ArrowRight}')
    const architectTab = within(take).getByRole('tab', { name: /^architect \/ it$/i })
    expect(architectTab).toHaveFocus()
    expect(architectTab).toHaveAttribute('aria-selected', 'true')
    expect(take).toHaveAccessibleName(/for the architect \/ it/i)
    expect(identity).toHaveTextContent(`AKA ${architect.nickname}`)
    expect(fieldText(/^why it matters to you$/i)).toMatch(/paved path for schema changes needs an isolated copy on demand.*the whole standard, timed/i)
    expect(fieldText(/^ask the room$/i)).toMatch(/which teams route around your change process because getting a test copy is slow/i)
    expect(fieldText(/^what happened$/i)).toBe(analystFields.result)
    await user.keyboard('{Home}')
    expect(analystTab).toHaveFocus()
    await user.keyboard('{End}')
    expect(architectTab).toHaveFocus()
  })

  it('shows a failed lane error immediately while the other lane is still running', async () => {
    const running = safeChangeSession('running')
    const fetchMock = vi.fn().mockImplementation((input: string, init?: RequestInit) => {
      if (input === '/api/catalog') return Promise.resolve(jsonResponse(FALLBACK_CATALOG))
      if (input === '/api/sessions' && init?.method === 'POST') return Promise.resolve(jsonResponse(safeChangeSession('draft')))
      if (input.endsWith('/arm')) return Promise.resolve(jsonResponse(safeChangeSession('armed')))
      if (input.endsWith('/run')) return Promise.resolve(jsonResponse(running))
      throw new Error(`Unexpected request: ${input}`)
    })
    vi.stubGlobal('fetch', fetchMock)
    vi.stubGlobal('EventSource', FakeEventSource)
    const user = userEvent.setup()
    render(<App />)

    await user.click(screen.getByRole('button', { name: /press start/i }))
    await user.click(screen.getByRole('button', { name: /choose the lead voice/i }))
    await user.click(screen.getByRole('radio', { name: /stacktrace jack/i }))
    await user.click(screen.getByRole('button', { name: /add supporting lenses/i }))
    await user.click(screen.getByRole('button', { name: /reveal the fight card/i }))
    await user.click(await screen.findByRole('button', { name: /prepare fight card/i }))
    await user.click(await screen.findByRole('button', { name: /ring the bell/i }))

    FakeEventSource.instances.at(-1)?.emit({
      sequence: 8,
      event: 'lane_update',
      occurred_at: '2026-08-17T00:00:06Z',
      payload: {
        lane_id: 'lakebase',
        state: 'failed',
        attempts: 1,
        elapsed_ms: 6651.7,
        status: 'The isolated schema change could not be verified',
        error: 'Lakebase isolated branch has no verified read-write endpoint',
      },
    })

    const lakebaseLane = await screen.findByLabelText('Lakebase result')
    expect(within(lakebaseLane).getByRole('alert')).toHaveTextContent(
      'Lakebase isolated branch has no verified read-write endpoint',
    )
    expect(screen.getByLabelText('Aurora Serverless v2 result')).toHaveAttribute('data-state', 'connecting')
    expect(screen.queryByText(/no winner declared/i)).not.toBeInTheDocument()
  })

  it('starts both re-do clocks at zero and freezes each at confirmed idle', async () => {
    const startedAt = new Date().toISOString()
    const transactionWireCall = 'PostgreSQL TLS connect → INSERT → COMMIT → SELECT'
    const running: DemoSession = {
      ...session('running'),
      lanes: {
        lakebase: { ...session('running').lanes.lakebase, activity: { phase: 'connecting', wire_call: transactionWireCall } },
        competitor: { ...session('running').lanes.competitor, activity: { phase: 'connecting', wire_call: transactionWireCall } },
      },
    }
    const verified: DemoSession = {
      ...session('verified'),
      updated_at: '2026-08-17T00:00:13Z',
      lanes: {
        lakebase: {
          ...session('running').lanes.lakebase,
          state: 'verified',
          elapsed_ms: 820,
          status: 'Exact transaction verified',
        },
        competitor: {
          ...session('running').lanes.competitor,
          state: 'verified',
          elapsed_ms: 12_000,
          status: 'Exact transaction verified',
        },
      },
      remembered_result: 'LAKEBASE — 11.18 SECONDS SOONER',
    }
    const cooldownStarted: DemoSession = {
      ...verified,
      cooldown: {
        mode: 'return_to_idle',
        state: 'watching',
        started_at: startedAt,
        failure: null,
        lanes: {
          lakebase: {
            id: 'lakebase', name: 'Lakebase', state: 'watching',
            started_at: startedAt, confirmed_at: null,
            elapsed_ms: null, status: 'Lakebase endpoint is ACTIVE, not IDLE',
            activity: { phase: 'watching', wire_call: 'databricks postgres get-endpoint' },
          },
          competitor: {
            id: 'competitor', name: 'Aurora Serverless v2', state: 'watching',
            started_at: startedAt, confirmed_at: null,
            elapsed_ms: null, status: 'Aurora writer has not produced two consecutive zero-capacity samples',
            activity: { phase: 'watching', wire_call: 'RDS DescribeDBClusters + DescribeDBInstances + DescribeEvents → CloudWatch GetMetricStatistics fallback' },
          },
        },
      },
    }
    const fetchMock = vi.fn().mockImplementation((input: string, init?: RequestInit) => {
      if (input === '/api/catalog') return Promise.resolve(jsonResponse(FALLBACK_CATALOG))
      if (input === '/api/sessions' && init?.method === 'POST') return Promise.resolve(jsonResponse(session('draft')))
      if (input.endsWith('/arm')) return Promise.resolve(jsonResponse(session('armed')))
      if (input.endsWith('/run')) return Promise.resolve(jsonResponse(running))
      if (input.endsWith('/cooldown')) return Promise.resolve(jsonResponse(cooldownStarted))
      throw new Error(`Unexpected request: ${input}`)
    })
    vi.stubGlobal('fetch', fetchMock)
    vi.stubGlobal('EventSource', FakeEventSource)
    const user = userEvent.setup()
    render(<App />)

    await user.click(screen.getByRole('button', { name: /press start/i }))
    await user.click(screen.getByRole('button', { name: /choose the lead voice/i }))
    await user.click(screen.getByRole('button', { name: /add supporting lenses/i }))
    await user.click(screen.getByRole('button', { name: /reveal the fight card/i }))
    await user.click(await screen.findByRole('button', { name: /prepare fight card/i }))
    await user.click(await screen.findByRole('button', { name: /ring the bell/i }))
    expect(await screen.findByText(/both databases are asleep, and the first connection is on its way/i)).toBeInTheDocument()
    expect(screen.getByText(/On the wire/)).toHaveTextContent(transactionWireCall)
    const commentaryToggle = screen.getByRole('button', { name: /hide commentary/i })
    expect(commentaryToggle).toHaveAttribute('aria-pressed', 'true')
    await user.click(commentaryToggle)
    expect(screen.queryByText(/both databases are asleep, and the first connection is on its way/i)).not.toBeInTheDocument()
    const hiddenCommentator = screen.getByLabelText(/ringside commentator/i)
    expect(within(hiddenCommentator).getByText(/commentary hidden/i)).toBeInTheDocument()
    expect(within(hiddenCommentator).queryByRole('img', { name: 'Ryan' })).not.toBeInTheDocument()
    expect(hiddenCommentator.querySelector('header')).toBeNull()
    const showCommentator = within(hiddenCommentator).getByRole('button', { name: /show commentary/i })
    expect(showCommentator).toHaveAttribute('aria-pressed', 'false')
    expect(showCommentator).toHaveAttribute('aria-controls', 'ringside-commentator-status')
    const source = FakeEventSource.instances.at(-1)!
    source.emit({
      sequence: 9,
      event: 'run_finished',
      occurred_at: '2026-08-17T00:00:13Z',
      payload: { state: 'verified', session: cooldownStarted },
    })

    const liveIdleClock = await screen.findByRole('button', { name: /re-do round/i })
    expect(liveIdleClock).toHaveTextContent(/back to idle.*live/i)
    await user.click(liveIdleClock)
    expect(screen.getByText(/commentary hidden/i)).toBeInTheDocument()
    expect(screen.getByRole('button', { name: /show commentary/i })).toHaveAttribute('aria-pressed', 'false')
    await user.click(screen.getByRole('button', { name: /show commentary/i }))
    expect(screen.getByText(/waiting for both databases to wind down to idle/i)).toBeInTheDocument()
    expect(screen.queryByText(/On the wire/)).not.toBeInTheDocument()
    expect(screen.getByRole('heading', { name: /back to idle/i })).toBeInTheDocument()
    expect(screen.getByText(/each timer starts after that database's last connection closes/i)).toBeInTheDocument()
    expect(screen.getByLabelText(/lakebase return to idle/i)).toHaveTextContent('0:00')
    expect(screen.getByLabelText(/aurora serverless v2 return to idle/i)).toHaveTextContent('0:00')
    expect(screen.getByRole('button', { name: /waiting for idle/i })).toBeDisabled()
    expect(screen.queryByRole('button', { name: /share idle proof/i })).not.toBeInTheDocument()
    const main = screen.getByRole('main')
    expect(main).not.toHaveTextContent(/provider|update_time|polling|delivery lag|not a floor|forecast|ui tick/i)

    const detailsTrigger = screen.getByRole('button', { name: /more details/i })
    await user.click(detailsTrigger)
    const details = await screen.findByRole('dialog', { name: /how the clocks stop/i })
    expect(details).toHaveTextContent(/databricks postgres get-endpoint/i)
    expect(details).toHaveTextContent(/status\.current_state/i)
    expect(details).toHaveTextContent(/rds describedbclusters \+ describeevents/i)
    expect(details).toHaveTextContent(/cloudwatch getmetricstatistics/i)
    expect(details).toHaveTextContent(/read-only watchers.*no sql wake effect/i)
    expect(details).toHaveTextContent(/provider.*update_time/i)
    expect(details).toHaveTextContent(/last control-plane check/i)
    expect(details).toHaveTextContent(/one ui tick drives both live timers/i)
    expect(details).toHaveTextContent(/polling and delivery lag/i)
    expect(details).toHaveTextContent(/idle policy.*not idle speed/i)
    await user.keyboard('{Escape}')
    expect(screen.queryByRole('dialog', { name: /how the clocks stop/i })).not.toBeInTheDocument()
    await waitFor(() => expect(detailsTrigger).toHaveFocus())
    await user.click(screen.getByRole('button', { name: /hide commentary/i }))
    expect(screen.getByText(/commentary hidden/i)).toBeInTheDocument()

    source.emit({
      sequence: 10,
      event: 'cooldown_ready',
      occurred_at: '2026-08-17T00:06:53Z',
      payload: {
        cooldown: {
          ...cooldownStarted.cooldown!,
          state: 'ready',
          lanes: {
            lakebase: {
              ...cooldownStarted.cooldown!.lanes.lakebase,
              state: 'confirmed_zero', confirmed_at: '2026-08-17T00:05:02Z',
              elapsed_ms: 301000, status: 'Control plane confirmed zero',
            },
            competitor: {
              ...cooldownStarted.cooldown!.lanes.competitor,
              state: 'confirmed_zero', confirmed_at: '2026-08-17T00:06:53Z',
              elapsed_ms: 401000, status: 'Control plane confirmed zero',
            },
          },
        },
      },
    })

    expect(await screen.findByLabelText(/lakebase return to idle/i)).toHaveTextContent('5:01')
    expect(screen.getByLabelText(/aurora serverless v2 return to idle/i)).toHaveTextContent('6:41')
    expect(screen.getByRole('button', { name: /ring again/i })).toBeEnabled()

    stubReceiptCanvas()
    const shareIdle = screen.getByRole('button', { name: /share idle proof/i })
    await user.click(shareIdle)
    const receipt = await screen.findByRole('dialog', { name: /share idle proof/i })
    const poster = within(receipt).getByLabelText(/verified back to idle poster preview/i)
    expect(within(poster).getByLabelText(/lakebase receipt result/i)).toHaveTextContent('5:01')
    expect(within(poster).getByLabelText(/aurora serverless v2 receipt result/i)).toHaveTextContent('6:41')
    expect(poster).toHaveTextContent(/lakebase returned to zero 1m 40s sooner/i)
    expect(poster).toHaveTextContent(/one live run.*not a benchmark/i)

    const writeText = vi.fn().mockResolvedValue(undefined)
    Object.defineProperty(navigator, 'clipboard', {
      configurable: true,
      value: { writeText },
    })
    Object.defineProperty(URL, 'createObjectURL', { configurable: true, value: vi.fn(() => 'blob:receipt') })
    Object.defineProperty(URL, 'revokeObjectURL', { configurable: true, value: vi.fn() })
    const downloadClick = vi.spyOn(HTMLAnchorElement.prototype, 'click').mockImplementation(() => undefined)
    const openLinkedIn = vi.spyOn(window, 'open').mockReturnValue(null)
    await user.click(within(receipt).getByRole('button', { name: /copy caption/i }))
    expect(writeText).toHaveBeenCalledWith(expect.stringMatching(
      /Lakebase returned to zero 1m 40s before Aurora Serverless v2\. Same reset bell\. Two real control planes\.[\s\S]*Lakebase · 5m 01s[\s\S]*Aurora Serverless v2 · 6m 41s[\s\S]*Don't trust this post\. Ring the bell yourself\.[\s\S]*One live run, not a benchmark\./,
    ))
    const cardButton = await within(receipt).findByRole('button', { name: /prepare linkedin post/i })
    await waitFor(() => expect(cardButton).toBeEnabled())
    await user.click(cardButton)
    expect(openLinkedIn).toHaveBeenCalledWith(
      'https://www.linkedin.com/feed/?shareActive=true',
      '_blank',
      'noopener,noreferrer',
    )
    expect(downloadClick).toHaveBeenCalledTimes(1)
    expect(writeText).toHaveBeenCalledTimes(2)
    expect(receipt).toHaveTextContent(/ready.*add media.*downloaded png.*paste the caption/i)
    await user.click(within(receipt).getByRole('button', { name: /^b · back$/i }))

    await user.click(screen.getByRole('button', { name: /ring again/i }))
    await user.click(await screen.findByRole('button', { name: /ring the bell/i }))
    expect(await screen.findByRole('button', { name: /hide commentary/i })).toHaveAttribute('aria-pressed', 'true')
    expect(screen.getByRole('img', { name: 'Ryan' })).toBeInTheDocument()
  })

  it('stops an observed-idle clock without inventing a provider transition time', async () => {
    vi.useFakeTimers()
    const startedAt = '2026-08-20T12:00:00.000Z'
    vi.setSystemTime(new Date(startedAt))
    const verified: DemoSession = {
      ...session('verified'),
      updated_at: '2026-08-20T11:59:59.000Z',
      lanes: {
        lakebase: {
          ...session('verified').lanes.lakebase,
          state: 'verified', elapsed_ms: 842.6, status: 'Transaction verified',
        },
        competitor: {
          ...session('verified').lanes.competitor,
          state: 'verified', elapsed_ms: 1288.3, status: 'Transaction verified',
        },
      },
      remembered_result: 'LAKEBASE WINS BY 0.45s',
    }
    const watching: DemoSession = {
      ...verified,
      cooldown: {
        mode: 'return_to_idle', state: 'watching', started_at: startedAt, failure: null,
        lanes: {
          lakebase: {
            id: 'lakebase', name: 'Lakebase', state: 'watching', started_at: startedAt,
            confirmed_at: null, elapsed_ms: null,
            status: 'IDLE observed after the lane connection closed; confirming monotonic dwell with another independent poll',
            observed_state: 'IDLE', observation_count: 1,
          },
          competitor: {
            id: 'competitor', name: 'Aurora Serverless v2', state: 'watching', started_at: startedAt,
            confirmed_at: null, elapsed_ms: null, status: 'Watching for confirmed zero',
          },
        },
      },
    }
    window.sessionStorage.setItem('lakebase-anti-demo:active-session:v1', JSON.stringify({
      id: watching.id,
      stage: 'between',
      resumeStage: 'between',
    }))
    vi.stubGlobal('fetch', vi.fn().mockImplementation((input: string) => {
      if (input === '/api/catalog') return Promise.resolve(jsonResponse(FALLBACK_CATALOG))
      if (input === `/api/sessions/${watching.id}`) return Promise.resolve(jsonResponse(watching))
      throw new Error(`Unexpected request: ${input}`)
    }))
    vi.stubGlobal('EventSource', FakeEventSource)
    render(<App />)

    await act(async () => { await vi.advanceTimersByTimeAsync(0) })
    expect(screen.getByRole('heading', { name: /back to idle/i })).toBeInTheDocument()

    await act(async () => { await vi.advanceTimersByTimeAsync(67_000) })
    const provisionalLane = screen.getByLabelText(/lakebase return to idle/i)
    expect(within(provisionalLane).getByText('1:07')).toBeInTheDocument()
    expect(provisionalLane).toHaveTextContent(/confirming idle.*1:07 since its last connection/i)
    expect(provisionalLane).not.toHaveTextContent(/active/i)

    const readyCooldown = {
      ...watching.cooldown!,
      state: 'ready' as const,
      lanes: {
        lakebase: {
          ...watching.cooldown!.lanes.lakebase,
          state: 'confirmed_zero' as const,
          confirmed_at: '2026-08-20T12:01:00.000Z',
          elapsed_ms: 60_000,
          status: 'Control plane confirmed zero',
          confirmation_basis: 'observed_idle_dwell',
          observation_count: 2,
        },
        competitor: {
          ...watching.cooldown!.lanes.competitor,
          state: 'confirmed_zero' as const,
          confirmed_at: '2026-08-20T12:01:05.000Z',
          elapsed_ms: 65_000,
          status: 'Control plane confirmed zero',
        },
      },
    }
    const source = FakeEventSource.instances.at(-1)!
    act(() => source.emit({
      sequence: 10,
      event: 'cooldown_ready',
      occurred_at: '2026-08-20T12:01:07.000Z',
      payload: { cooldown: readyCooldown },
    }))

    const authoritativeLane = screen.getByLabelText(/lakebase return to idle/i)
    expect(within(authoritativeLane).getByText('≤1:00')).toBeInTheDocument()
    expect(authoritativeLane).toHaveTextContent(/idle confirmed.*within 1:00 of its last connection/i)
    expect(within(authoritativeLane).getByLabelText(/observed upper bound.*within 1:00/i)).toBeInTheDocument()
    fireEvent.click(screen.getByRole('button', { name: /more details/i }))
    const details = screen.getByRole('dialog', { name: /how the clocks stop/i })
    expect(details).toHaveTextContent(/evidence class.*observed upper bound.*repeated idle checks/i)
    expect(details).toHaveTextContent(/arithmetic.*60000\.000 ms/i)
    fireEvent.click(within(details).getByRole('button', { name: /back to the clocks/i }))
    await act(async () => { await vi.advanceTimersByTimeAsync(10_000) })
    expect(within(authoritativeLane).getByText('≤1:00')).toBeInTheDocument()

    stubReceiptCanvas()
    fireEvent.click(screen.getByRole('button', { name: /share idle proof/i }))
    const receipt = screen.getByRole('dialog', { name: /share idle proof/i })
    const poster = within(receipt).getByLabelText(/verified back to idle poster preview/i)
    expect(within(poster).getByLabelText(/lakebase receipt result/i)).toHaveTextContent('1:00')
    expect(poster).not.toHaveTextContent(/polling\/delivery lag/i)
  })

  it('uses one tick for unequal lane-close origins and explains the fixed offset', async () => {
    vi.useFakeTimers()
    vi.setSystemTime(new Date('2026-08-20T12:01:07.000Z'))
    const lakebaseStartedAt = '2026-08-20T12:00:00.000Z'
    const competitorStartedAt = '2026-08-20T12:00:07.000Z'
    const base = session('verified')
    const watching: DemoSession = {
      ...base,
      cooldown: {
        mode: 'return_to_idle',
        state: 'watching',
        started_at: '2026-08-20T12:00:08.000Z',
        failure: null,
        lanes: {
          lakebase: {
            id: 'lakebase', name: 'Lakebase', state: 'watching',
            started_at: lakebaseStartedAt, confirmed_at: null, elapsed_ms: null,
            status: 'Lakebase endpoint is ACTIVE, not IDLE',
          },
          competitor: {
            id: 'competitor', name: 'Aurora Serverless v2', state: 'watching',
            started_at: competitorStartedAt, confirmed_at: null, elapsed_ms: null,
            status: 'Aurora is waiting for a successful pause event',
          },
        },
      },
    }
    window.sessionStorage.setItem('lakebase-anti-demo:active-session:v1', JSON.stringify({
      id: watching.id,
      stage: 'between',
      resumeStage: 'between',
    }))
    vi.stubGlobal('fetch', vi.fn().mockImplementation((input: string) => {
      if (input === '/api/catalog') return Promise.resolve(jsonResponse(FALLBACK_CATALOG))
      if (input === `/api/sessions/${watching.id}`) return Promise.resolve(jsonResponse(watching))
      throw new Error(`Unexpected request: ${input}`)
    }))
    vi.stubGlobal('EventSource', FakeEventSource)
    render(<App />)

    await act(async () => { await vi.advanceTimersByTimeAsync(0) })
    const lakebase = screen.getByLabelText(/lakebase return to idle/i)
    const aurora = screen.getByLabelText(/aurora serverless v2 return to idle/i)
    expect(within(lakebase).getByText('1:07')).toBeInTheDocument()
    expect(within(aurora).getByText('1:00')).toBeInTheDocument()
    expect(lakebase).toHaveTextContent(/waiting for idle.*1:07 since its last connection/i)
    expect(aurora).toHaveTextContent(/waiting for idle.*1:00 since its last connection/i)
    expect(screen.queryByText(/one ui tick drives both live timers/i)).not.toBeInTheDocument()
    fireEvent.click(screen.getByRole('button', { name: /more details/i }))
    const details = screen.getByRole('dialog', { name: /how the clocks stop/i })
    expect(details).toHaveTextContent(
      /one ui tick drives both live timers.*lakebase closed its final connection 0:07 before aurora serverless v2.*live clock starts 0:07 ahead/i,
    )
    fireEvent.click(within(details).getByRole('button', { name: /back to the clocks/i }))

    await act(async () => { await vi.advanceTimersByTimeAsync(5_000) })
    expect(within(lakebase).getByText('1:12')).toBeInTheDocument()
    expect(within(aurora).getByText('1:05')).toBeInTheDocument()

    const source = FakeEventSource.instances.at(-1)!
    act(() => source.emit({
      sequence: 10,
      event: 'cooldown_update',
      occurred_at: '2026-08-20T12:01:12.000Z',
      payload: {
        cooldown: {
          ...watching.cooldown!,
          lanes: {
            lakebase: {
              ...watching.cooldown!.lanes.lakebase,
              state: 'confirmed_zero',
              confirmed_at: '2026-08-20T12:01:07.000Z',
              elapsed_ms: 67_000,
              observed_state: 'IDLE',
              observation_count: 2,
              confirmation_basis: 'observed_idle_dwell',
            },
            competitor: watching.cooldown!.lanes.competitor,
          },
        },
      },
    }))
    expect(within(lakebase).getByText('≤1:07')).toBeInTheDocument()
    expect(lakebase).toHaveTextContent(/idle confirmed.*within 1:07 of its last connection/i)
    expect(within(aurora).getByText('1:05')).toBeInTheDocument()

    const repeatedConfirmation = {
      ...watching.cooldown!,
      lanes: {
        lakebase: {
          ...watching.cooldown!.lanes.lakebase,
          state: 'confirmed_zero' as const,
          confirmed_at: '2026-08-20T12:02:39.000Z',
          elapsed_ms: 159_000,
          observed_state: 'IDLE',
          observation_count: 18,
          confirmation_basis: 'observed_idle_dwell',
        },
        competitor: watching.cooldown!.lanes.competitor,
      },
    }
    act(() => source.emit({
      sequence: 11,
      event: 'cooldown_update',
      occurred_at: '2026-08-20T12:02:39.000Z',
      payload: { cooldown: repeatedConfirmation },
    }))
    expect(within(lakebase).getByText('≤1:07')).toBeInTheDocument()

    act(() => source.emit({
      sequence: 11,
      event: 'cooldown_update',
      occurred_at: '2026-08-20T12:02:40.000Z',
      payload: { cooldown: repeatedConfirmation },
    }))
    act(() => source.emit({
      sequence: 9,
      event: 'cooldown_update',
      occurred_at: '2026-08-20T12:01:06.000Z',
      payload: { cooldown: watching.cooldown! },
    }))
    await act(async () => { await vi.advanceTimersByTimeAsync(5_000) })
    expect(within(lakebase).getByText('≤1:07')).toBeInTheDocument()
    expect(within(aurora).getByText('1:10')).toBeInTheDocument()

    act(() => source.emit({
      sequence: 12,
      event: 'cooldown_ready',
      occurred_at: '2026-08-20T12:01:17.000Z',
      payload: {
        cooldown: {
          ...watching.cooldown!,
          state: 'ready',
          lanes: {
            lakebase: {
              ...watching.cooldown!.lanes.lakebase,
              state: 'confirmed_zero',
              confirmed_at: '2026-08-20T12:01:07.000Z',
              elapsed_ms: 67_000,
              observed_state: 'IDLE',
              observation_count: 2,
              confirmation_basis: 'observed_idle_dwell',
            },
            competitor: {
              ...watching.cooldown!.lanes.competitor,
              state: 'confirmed_zero',
              confirmed_at: '2026-08-20T12:01:17.000Z',
              elapsed_ms: 70_000,
              confirmation_basis: 'provider_transition',
            },
          },
        },
      },
    }))
    expect(within(lakebase).getByText('≤1:07')).toBeInTheDocument()
    expect(within(aurora).getByText('1:10')).toBeInTheDocument()
    expect(aurora).toHaveTextContent(/idle confirmed.*idle 1:10 after its last connection/i)
    expect(within(aurora).getByLabelText(/exact provider transition.*1:10/i)).toBeInTheDocument()
    await act(async () => { await vi.advanceTimersByTimeAsync(10_000) })
    expect(within(lakebase).getByText('≤1:07')).toBeInTheDocument()
    expect(within(aurora).getByText('1:10')).toBeInTheDocument()
  })

  it('closes SSE after cooldown completion and preserves frozen reset proof', async () => {
    const running = session('running')
    const verified: DemoSession = {
      ...session('verified'),
      updated_at: '2026-08-17T00:00:01Z',
      lanes: {
        lakebase: { ...running.lanes.lakebase, state: 'verified', elapsed_ms: 900, status: 'Transaction verified' },
        competitor: { ...running.lanes.competitor, state: 'verified', elapsed_ms: 1200, status: 'Transaction verified' },
      },
      remembered_result: 'LAKEBASE WINS BY 0.30s',
    }
    const startedAt = '2026-08-17T00:00:10Z'
    const watching: DemoSession = {
      ...verified,
      cooldown: {
        mode: 'return_to_idle', state: 'watching', started_at: startedAt, failure: null,
        lanes: {
          lakebase: { id: 'lakebase', name: 'Lakebase', state: 'watching', started_at: startedAt, confirmed_at: null, elapsed_ms: null, status: 'Watching' },
          competitor: { id: 'competitor', name: 'Aurora Serverless v2', state: 'watching', started_at: startedAt, confirmed_at: null, elapsed_ms: null, status: 'Watching' },
        },
      },
    }
    const readyCooldown = {
      ...watching.cooldown!,
      state: 'ready' as const,
      lanes: {
        lakebase: { ...watching.cooldown!.lanes.lakebase, state: 'confirmed_zero' as const, confirmed_at: '2026-08-17T00:05:11Z', elapsed_ms: 301000, status: 'Control plane confirmed zero' },
        competitor: { ...watching.cooldown!.lanes.competitor, state: 'confirmed_zero' as const, confirmed_at: '2026-08-17T00:06:51Z', elapsed_ms: 401000, status: 'Control plane confirmed zero' },
      },
    }
    const fetchMock = vi.fn().mockImplementation((input: string, init?: RequestInit) => {
      if (input === '/api/catalog') return Promise.resolve(jsonResponse(FALLBACK_CATALOG))
      if (input === '/api/sessions' && init?.method === 'POST') return Promise.resolve(jsonResponse(session('draft')))
      if (input.endsWith('/arm')) return Promise.resolve(jsonResponse(session('armed')))
      if (input.endsWith('/run')) return Promise.resolve(jsonResponse(running))
      if (input.endsWith('/cooldown')) return Promise.resolve(jsonResponse(watching))
      throw new Error(`Unexpected request: ${input}`)
    })
    vi.stubGlobal('fetch', fetchMock)
    vi.stubGlobal('EventSource', FakeEventSource)
    const user = userEvent.setup()
    render(<App />)

    await user.click(screen.getByRole('button', { name: /press start/i }))
    await user.click(screen.getByRole('button', { name: /choose the lead voice/i }))
    await user.click(screen.getByRole('button', { name: /add supporting lenses/i }))
    await user.click(screen.getByRole('button', { name: /reveal the fight card/i }))
    await user.click(await screen.findByRole('button', { name: /prepare fight card/i }))
    await user.click(await screen.findByRole('button', { name: /ring the bell/i }))
    const source = FakeEventSource.instances.at(-1)!
    source.emit({ sequence: 9, event: 'run_finished', occurred_at: verified.updated_at, payload: { state: 'verified', session: verified } })
    await user.click(await screen.findByRole('button', { name: /re-do round/i }))
    source.emit({ sequence: 10, event: 'cooldown_ready', occurred_at: '2026-08-17T00:06:51Z', payload: { cooldown: readyCooldown } })
    expect(await screen.findByLabelText(/lakebase return to idle/i)).toHaveTextContent('5:01')
    expect(screen.getByLabelText(/aurora serverless v2 return to idle/i)).toHaveTextContent('6:41')

    source.onerror?.()
    expect(fetchMock.mock.calls.some((call) => call[0] === '/api/sessions/session-1')).toBe(false)
    await waitFor(() => expect(screen.getByRole('button', { name: /ring again/i })).toBeEnabled())
    expect(screen.getByLabelText(/lakebase return to idle/i)).toHaveTextContent('5:01')
    expect(screen.getByLabelText(/aurora serverless v2 return to idle/i)).toHaveTextContent('6:41')

    await user.click(screen.getByRole('button', { name: /scorecard/i }))
    expect(screen.getByText(/return → confirmed zero/i).parentElement).toHaveTextContent('5:01 LB · 6:41 OPP')
  })

  it('shows a Round 2 lane stopped at its bound as a floor, and the finished lane winning', async () => {
    // Ryan's rule (2026-10-03): a lane still running at its bound from the bell loses to
    // the lane that finished, and its clock is the floor it ran to, as a towel's is.
    const verified = safeChangeSession('verified')
    const stopped: DemoSession = {
      ...verified,
      lanes: {
        lakebase: verified.lanes.lakebase,
        competitor: {
          ...verified.lanes.competitor,
          state: 'failed',
          elapsed_ms: 720_004,
          status: 'Still running at its bound from the bell · stopped there',
          error: null,
          evidence: { censored: true, lower_bound_ms: 720_004, display_value: '>720.00s' },
        },
      },
      comparison: {
        kind: 'adjudicated_stoppage',
        winner_lane_id: 'lakebase',
        margin: null,
        detail: 'Lakebase verified the isolated schema change; Aurora Serverless v2 was still running 720.00s after the bell, so the margin is a lower bound and not a measurement.',
      },
      remembered_result: 'LAKEBASE WINS · MARGIN IS A LOWER BOUND',
    }
    const fetchMock = vi.fn().mockImplementation((input: string, init?: RequestInit) => {
      if (input === '/api/catalog') return Promise.resolve(jsonResponse(FALLBACK_CATALOG))
      if (input === '/api/sessions' && init?.method === 'POST') return Promise.resolve(jsonResponse(safeChangeSession('draft')))
      if (input.endsWith('/arm')) return Promise.resolve(jsonResponse(safeChangeSession('armed')))
      if (input.endsWith('/run')) return Promise.resolve(jsonResponse(safeChangeSession('running')))
      throw new Error(`Unexpected request: ${input}`)
    })
    vi.stubGlobal('fetch', fetchMock)
    vi.stubGlobal('EventSource', FakeEventSource)
    const user = userEvent.setup()
    render(<App />)

    await user.click(screen.getByRole('button', { name: /press start/i }))
    await user.click(screen.getByRole('button', { name: /choose the lead voice/i }))
    await user.click(screen.getByRole('radio', { name: /stacktrace jack/i }))
    await user.click(screen.getByRole('button', { name: /add supporting lenses/i }))
    await user.click(screen.getByRole('button', { name: /reveal the fight card/i }))
    await user.click(await screen.findByRole('button', { name: /prepare fight card/i }))
    await user.click(await screen.findByRole('button', { name: /ring the bell/i }))
    FakeEventSource.instances.at(-1)!.emit({
      sequence: 8, event: 'lane_update', occurred_at: '2026-08-17T00:12:09Z',
      payload: { lane_id: 'competitor', state: 'failed', elapsed_ms: 720_005, error: 'Lane exceeded 720 seconds' },
    })
    FakeEventSource.instances.at(-1)!.emit({
      sequence: 9,
      event: 'run_finished',
      occurred_at: '2026-08-17T00:12:10Z',
      payload: { state: 'verified', session: stopped },
    })

    expect(await screen.findByText('LAKEBASE WINS · MARGIN IS A LOWER BOUND')).toBeInTheDocument()
    expect(screen.getByText('Verified outcome')).toBeInTheDocument()
    const awsLane = screen.getByLabelText('Aurora Serverless v2 result')
    expect(awsLane.querySelector('.lane-time')).toHaveTextContent('>720.00s')
    expect(awsLane).not.toHaveTextContent('Could not verify')
    expect(awsLane).toHaveTextContent(/unverified when stopped.*lower bound/i)
    expect(screen.getByLabelText('Lakebase result')).toHaveTextContent('1.80s')
    stubReceiptCanvas()
    await user.click(screen.getByRole('button', { name: /share the receipt/i }))
    const poster = screen.getByLabelText(/poster preview/i)
    expect(poster).toHaveTextContent('>720.00s')
    expect(poster).not.toHaveTextContent(/718\.20s|sooner|×/i)
    expect(screen.queryByRole('group', { name: /share card style/i })).not.toBeInTheDocument()
    await waitFor(() => expect(canvasRecordingWithText(/>720\.00s/)).toBeDefined())
    expect(canvasRecordingWithText(/718\.20s|sooner|×/i)).toBeUndefined()
  })

  it('uses deletion rather than idle as the round two re-do contract', async () => {
    const startedAt = new Date().toISOString()
    const verified = safeChangeSession('verified')
    const resetting: DemoSession = {
      ...verified,
      cooldown: {
        mode: 'delete_isolated_environment',
        state: 'watching',
        started_at: startedAt,
        failure: null,
        lanes: {
          lakebase: { id: 'lakebase', name: 'Lakebase', state: 'watching', started_at: startedAt, confirmed_at: null, elapsed_ms: null, status: 'Deleting branch' },
          competitor: { id: 'competitor', name: 'Aurora Serverless v2', state: 'watching', started_at: startedAt, confirmed_at: null, elapsed_ms: null, status: 'Deleting clone' },
        },
      },
    }
    const fetchMock = vi.fn().mockImplementation((input: string, init?: RequestInit) => {
      if (input === '/api/catalog') return Promise.resolve(jsonResponse(FALLBACK_CATALOG))
      if (input === '/api/sessions' && init?.method === 'POST') return Promise.resolve(jsonResponse(safeChangeSession('draft')))
      if (input.endsWith('/arm')) return Promise.resolve(jsonResponse(safeChangeSession('armed')))
      if (input.endsWith('/run')) return Promise.resolve(jsonResponse(safeChangeSession('running')))
      if (input.endsWith('/cooldown')) return Promise.resolve(jsonResponse(resetting))
      throw new Error(`Unexpected request: ${input}`)
    })
    vi.stubGlobal('fetch', fetchMock)
    vi.stubGlobal('EventSource', FakeEventSource)
    const user = userEvent.setup()
    render(<App />)

    await user.click(screen.getByRole('button', { name: /press start/i }))
    await user.click(screen.getByRole('button', { name: /choose the lead voice/i }))
    await user.click(screen.getByRole('radio', { name: /stacktrace jack/i }))
    await user.click(screen.getByRole('button', { name: /add supporting lenses/i }))
    await user.click(screen.getByRole('button', { name: /reveal the fight card/i }))
    await user.click(await screen.findByRole('button', { name: /prepare fight card/i }))
    await user.click(await screen.findByRole('button', { name: /ring the bell/i }))
    const source = FakeEventSource.instances.at(-1)!
    source.emit({
      sequence: 9,
      event: 'run_finished',
      occurred_at: '2026-08-17T00:00:10Z',
      payload: { state: 'verified', session: verified },
    })

    await user.click(await screen.findByRole('button', { name: /re-do round/i }))
    expect(screen.getByRole('heading', { name: /clear the test corner/i })).toBeInTheDocument()
    expect(screen.getByText(/isolated environment is confirmed deleted/i)).toBeInTheDocument()
    expect(screen.getByLabelText(/lakebase isolated environment reset/i)).toHaveTextContent('RESETTING')
    expect(screen.getByRole('button', { name: /waiting for cleanup/i })).toBeDisabled()

    source.emit({
      sequence: 10,
      event: 'cooldown_ready',
      occurred_at: '2026-08-17T00:00:20Z',
      payload: {
        cooldown: {
          ...resetting.cooldown!,
          state: 'ready',
          lanes: {
            lakebase: { ...resetting.cooldown!.lanes.lakebase, state: 'confirmed_deleted', confirmed_at: '2026-08-17T00:00:12Z', elapsed_ms: 2000 },
            competitor: { ...resetting.cooldown!.lanes.competitor, state: 'confirmed_deleted', confirmed_at: '2026-08-17T00:00:20Z', elapsed_ms: 10000 },
          },
        },
      },
    })

    expect(await screen.findByText(/both isolated environments removed/i)).toBeInTheDocument()
    expect(screen.getAllByText(/^deleted$/i)).toHaveLength(2)
    expect(screen.getByText(/removed in 0:02/i)).toBeInTheDocument()
    expect(screen.getByText(/removed in 0:10/i)).toBeInTheDocument()
    expect(screen.getByRole('button', { name: /ring again/i })).toBeEnabled()
  })

  it('lets a failed round two clear its corner and retry failed cleanup', async () => {
    const failed: DemoSession = {
      ...safeChangeSession('failed'),
      failure: 'One or more isolated schema changes could not be verified.',
      lanes: {
        lakebase: {
          ...safeChangeSession('failed').lanes.lakebase,
          state: 'failed', elapsed_ms: 6651.7,
          status: 'The isolated schema change could not be verified',
          error: 'isolated endpoint contract rejected',
        },
        competitor: {
          ...safeChangeSession('failed').lanes.competitor,
          state: 'verified', elapsed_ms: 480000,
          status: 'Isolated migration verified', error: null,
        },
      },
    }
    const startedAt = new Date().toISOString()
    const failedCleanup: DemoSession = {
      ...failed,
      cooldown: {
        mode: 'delete_isolated_environment', state: 'failed', started_at: startedAt,
        failure: 'Isolated environments could not be safely removed.',
        lanes: {
          lakebase: { id: 'lakebase', name: 'Lakebase', state: 'failed', started_at: startedAt, confirmed_at: null, elapsed_ms: null, status: 'temporary cleanup failure' },
          competitor: { id: 'competitor', name: 'Aurora Serverless v2', state: 'confirmed_deleted', started_at: startedAt, confirmed_at: startedAt, elapsed_ms: 1000, status: 'Deleted' },
        },
      },
    }
    const retrying: DemoSession = {
      ...failed,
      cooldown: {
        ...failedCleanup.cooldown!, state: 'watching', failure: null,
        lanes: {
          lakebase: { ...failedCleanup.cooldown!.lanes.lakebase, state: 'watching', status: 'Deleting owned isolated environment' },
          competitor: { ...failedCleanup.cooldown!.lanes.competitor, state: 'watching', confirmed_at: null, elapsed_ms: null, status: 'Deleting owned isolated environment' },
        },
      },
    }
    let cleanupCalls = 0
    const fetchMock = vi.fn().mockImplementation((input: string, init?: RequestInit) => {
      if (input === '/api/catalog') return Promise.resolve(jsonResponse(FALLBACK_CATALOG))
      if (input === '/api/sessions' && init?.method === 'POST') return Promise.resolve(jsonResponse(safeChangeSession('draft')))
      if (input.endsWith('/arm')) return Promise.resolve(jsonResponse(safeChangeSession('armed')))
      if (input.endsWith('/run')) return Promise.resolve(jsonResponse(failed))
      if (input.endsWith('/cooldown')) {
        cleanupCalls += 1
        return Promise.resolve(jsonResponse(cleanupCalls === 1 ? failedCleanup : retrying))
      }
      throw new Error(`Unexpected request: ${input}`)
    })
    vi.stubGlobal('fetch', fetchMock)
    vi.stubGlobal('EventSource', FakeEventSource)
    const user = userEvent.setup()
    render(<App />)

    await user.click(screen.getByRole('button', { name: /press start/i }))
    await user.click(screen.getByRole('button', { name: /choose the lead voice/i }))
    await user.click(screen.getByRole('radio', { name: /stacktrace jack/i }))
    await user.click(screen.getByRole('button', { name: /add supporting lenses/i }))
    await user.click(screen.getByRole('button', { name: /reveal the fight card/i }))
    await user.click(await screen.findByRole('button', { name: /prepare fight card/i }))
    await user.click(await screen.findByRole('button', { name: /ring the bell/i }))

    await user.click(await screen.findByRole('button', { name: /clear test corner/i }))
    const retry = await screen.findByRole('button', { name: /retry cleanup/i })
    expect(screen.getByText(/cleanup stopped.*retry cleanup/i)).toBeInTheDocument()
    expect(screen.queryByText(/clocks are live/i)).not.toBeInTheDocument()
    expect(retry).toBeEnabled()
    await user.click(retry)
    expect(await screen.findByRole('button', { name: /waiting for cleanup/i })).toBeDisabled()
    expect(cleanupCalls).toBe(2)
  })

  it('keeps a round two re-do bound to the completed session after setup history is mutated', async () => {
    const startedAt = new Date().toISOString()
    const verified = safeChangeSession('verified')
    const readyToRedo: DemoSession = {
      ...verified,
      cooldown: {
        mode: 'delete_isolated_environment',
        state: 'ready',
        started_at: startedAt,
        failure: null,
        lanes: {
          lakebase: {
            id: 'lakebase', name: 'Lakebase', state: 'confirmed_deleted',
            started_at: startedAt, confirmed_at: '2026-08-17T00:00:12Z',
            elapsed_ms: 2000, status: 'Branch deleted',
          },
          competitor: {
            id: 'competitor', name: 'Aurora Serverless v2', state: 'confirmed_deleted',
            started_at: startedAt, confirmed_at: '2026-08-17T00:00:20Z',
            elapsed_ms: 10000, status: 'Clone deleted',
          },
        },
      },
    }
    const fetchMock = vi.fn().mockImplementation((input: string, init?: RequestInit) => {
      if (input === '/api/catalog') return Promise.resolve(jsonResponse(FALLBACK_CATALOG))
      if (input === '/api/sessions' && init?.method === 'POST') return Promise.resolve(jsonResponse(safeChangeSession('draft')))
      if (input.endsWith('/arm')) return Promise.resolve(jsonResponse(safeChangeSession('armed')))
      if (input.endsWith('/run')) return Promise.resolve(jsonResponse(safeChangeSession('running')))
      if (input.endsWith('/cooldown')) return Promise.resolve(jsonResponse(readyToRedo))
      throw new Error(`Unexpected request: ${input}`)
    })
    vi.stubGlobal('fetch', fetchMock)
    vi.stubGlobal('EventSource', FakeEventSource)
    const user = userEvent.setup()
    render(<App />)

    await user.click(screen.getByRole('button', { name: /press start/i }))
    await user.click(screen.getByRole('button', { name: /choose the lead voice/i }))
    await user.click(screen.getByRole('radio', { name: /stacktrace jack/i }))
    await user.click(screen.getByRole('button', { name: /add supporting lenses/i }))
    await user.click(screen.getByRole('button', { name: /reveal the fight card/i }))
    await user.click(await screen.findByRole('button', { name: /prepare fight card/i }))
    await user.click(await screen.findByRole('button', { name: /ring the bell/i }))
    FakeEventSource.instances.at(-1)?.emit({
      sequence: 9,
      event: 'run_finished',
      occurred_at: '2026-08-17T00:00:10Z',
      payload: { state: 'verified', session: verified },
    })
    await user.click(await screen.findByRole('button', { name: /re-do round/i }))
    expect(await screen.findByRole('button', { name: /ring again/i })).toBeEnabled()

    window.history.back()
    await screen.findByRole('button', { name: /re-do round/i })
    window.history.back()
    await screen.findByRole('button', { name: /round already run/i })
    window.history.back()
    await screen.findByText(/· round \d+ of six/i)
    window.history.back()
    await screen.findByRole('heading', { name: /add up to two lenses/i })
    window.history.back()
    await screen.findByRole('heading', { name: /choose the lead voice/i })
    window.history.back()
    await screen.findByRole('heading', { name: /choose the opponent/i })

    await user.click(screen.getByRole('radio', { name: /rds postgresql/i }))
    await user.click(screen.getByRole('button', { name: /cost.*published rates now.*billed usage later/i }))
    await user.click(screen.getByRole('button', { name: /performance.*elapsed workflow time to verified outcome/i }))

    window.history.forward()
    await screen.findByRole('heading', { name: /choose the lead voice/i })
    await user.click(screen.getByRole('radio', { name: /3 a\.m\. sam/i }))
    window.history.forward()
    await screen.findByRole('heading', { name: /add up to two lenses/i })
    await user.click(screen.getByRole('button', { name: /backfill bill/i }))
    window.history.forward()
    await screen.findByText(/· round \d+ of six/i)
    expect(screen.getByRole('heading', { name: /wake this idle app/i })).toBeInTheDocument()
    window.history.forward()
    await screen.findByRole('button', { name: /round already run/i })
    window.history.forward()
    await screen.findByRole('button', { name: /re-do round/i })
    window.history.forward()
    await screen.findByRole('button', { name: /ring again/i })

    await user.click(screen.getByRole('button', { name: /ring again/i }))
    await waitFor(() => {
      const creates = fetchMock.mock.calls.filter((call) => call[0] === '/api/sessions')
      expect(creates).toHaveLength(2)
    })
    const creates = fetchMock.mock.calls.filter((call) => call[0] === '/api/sessions')
    const secondCreate = JSON.parse(creates[1][1].body)
    expect(secondCreate).toEqual({
      competitor: 'aurora_serverless_v2',
      primary_persona: 'software_engineer',
      secondary_personas: [],
      corners: ['performance'],
      round_id: 'make_schema_change_safely',
    })
  })

  it('allows a local visual review without inventing a measurement', async () => {
    window.history.replaceState({}, '', '/?review=1')
    vi.stubGlobal('fetch', vi.fn().mockRejectedValue(new Error('offline')))
    const user = userEvent.setup()
    render(<App />)

    await user.click(screen.getByRole('button', { name: /press start/i }))
    await user.click(screen.getByRole('button', { name: /choose the lead voice/i }))
    await user.click(screen.getByRole('button', { name: /add supporting lenses/i }))
    await user.click(screen.getByRole('button', { name: /reveal the fight card/i }))
    await user.click(screen.getByRole('button', { name: /preview fight card/i }))
    await user.click(await screen.findByRole('button', { name: /ring the bell/i }))

    expect(screen.getByText(/no measurement recorded/i)).toBeInTheDocument()
    expect(screen.getByText(/no database connections · no result/i)).toBeInTheDocument()
    expect(screen.queryByText(/seconds sooner/i)).not.toBeInTheDocument()
  })

  it('previews the RDS capability gap without manufacturing a timer', async () => {
    window.history.replaceState({}, '', '/?review=1')
    vi.stubGlobal('fetch', vi.fn().mockRejectedValue(new Error('offline')))
    const user = userEvent.setup()
    render(<App />)

    await user.click(screen.getByRole('button', { name: /press start/i }))
    await user.click(screen.getByRole('radio', { name: /rds postgresql/i }))
    await user.click(screen.getByRole('button', { name: /choose the lead voice/i }))
    await user.click(screen.getByRole('button', { name: /add supporting lenses/i }))
    await user.click(screen.getByRole('button', { name: /reveal the fight card/i }))
    expect(screen.getByRole('heading', { name: /wake this idle app/i })).toBeInTheDocument()
    await user.click(screen.getByRole('button', { name: /preview fight card/i }))
    await user.click(await screen.findByRole('button', { name: /ring the bell/i }))

    const rdsLane = screen.getByLabelText('RDS PostgreSQL result')
    expect(within(rdsLane).getByText(/no scale-to-zero/i)).toBeInTheDocument()
    expect(within(rdsLane).getByText(/capability preview · no live check/i)).toBeInTheDocument()
    expect(within(rdsLane).queryByText(/0\.00/)).not.toBeInTheDocument()
    expect(screen.getByText(/rds capability not checked live · no result/i)).toBeInTheDocument()
    expect(screen.getByText(/no measurement recorded/i)).toBeInTheDocument()
  })

  it('names Azure PostgreSQL, never RDS, when it cannot enter Round 1', async () => {
    // The Azure edition's first browser bout read "RDS CANNOT ENTER THE ROUND" and "no RDS
    // timer" under Azure's own lane (2026-10-19).
    const rds = FALLBACK_CATALOG.competitors.find((item) => item.id === 'rds_postgres')!
    const azure = { ...rds, id: 'azure_postgres' as const, name: 'Azure Database for PostgreSQL', short_name: 'Azure PostgreSQL' }
    const catalog = { ...FALLBACK_CATALOG, competitors: [azure] }
    const azureSession = (state: 'draft' | 'armed' | 'verified'): DemoSession => {
      const base = rdsSession(state)
      return {
        ...base,
        competitor: azure,
        lanes: { ...base.lanes, competitor: { ...base.lanes.competitor, name: azure.short_name } },
        remembered_result: state === 'verified' ? 'LAKEBASE WINS — AZURE POSTGRESQL CANNOT ENTER THE ROUND' : null,
      }
    }
    const fetchMock = vi.fn().mockImplementation((input: string, init?: RequestInit) => {
      if (input === '/api/catalog') return Promise.resolve(jsonResponse(catalog))
      if (input === '/api/sessions' && init?.method === 'POST') return Promise.resolve(jsonResponse(azureSession('draft')))
      if (input.endsWith('/arm')) return Promise.resolve(jsonResponse(azureSession('armed')))
      if (input.endsWith('/run')) return Promise.resolve(jsonResponse(azureSession('verified')))
      throw new Error(`Unexpected request: ${input}`)
    })
    vi.stubGlobal('fetch', fetchMock)
    vi.stubGlobal('EventSource', FakeEventSource)
    const user = userEvent.setup()
    render(<App />)

    await user.click(screen.getByRole('button', { name: /press start/i }))
    await user.click(await screen.findByRole('radio', { name: /azure/i }))
    await user.click(screen.getByRole('button', { name: /choose the lead voice/i }))
    await user.click(screen.getByRole('button', { name: /add supporting lenses/i }))
    await user.click(screen.getByRole('button', { name: /reveal the fight card/i }))
    await user.click(await screen.findByRole('button', { name: /prepare fight card/i }))
    await user.click(await screen.findByRole('button', { name: /ring the bell/i }))

    expect(await screen.findByText('LAKEBASE WINS — AZURE POSTGRESQL CANNOT ENTER THE ROUND')).toBeInTheDocument()
    expect(screen.getByText(/Azure PostgreSQL capability checked before the bell/i)).toBeInTheDocument()
    expect(screen.getByText(/so there is no Azure PostgreSQL timer/i)).toBeInTheDocument()
    expect(screen.queryByText(/RDS capability checked|no RDS timer/i)).not.toBeInTheDocument()
  })

  it('shows the verified RDS capability win without a fake RDS time', async () => {
    const fetchMock = vi.fn().mockImplementation((input: string, init?: RequestInit) => {
      if (input === '/api/catalog') return Promise.resolve(jsonResponse(FALLBACK_CATALOG))
      if (input === '/api/sessions' && init?.method === 'POST') return Promise.resolve(jsonResponse(rdsSession('draft')))
      if (input.endsWith('/arm')) return Promise.resolve(jsonResponse(rdsSession('armed')))
      if (input.endsWith('/run')) return Promise.resolve(jsonResponse(rdsSession('verified')))
      throw new Error(`Unexpected request: ${input}`)
    })
    vi.stubGlobal('fetch', fetchMock)
    vi.stubGlobal('EventSource', FakeEventSource)
    const user = userEvent.setup()
    render(<App />)

    await user.click(screen.getByRole('button', { name: /press start/i }))
    await user.click(screen.getByRole('radio', { name: /rds postgresql/i }))
    await user.click(screen.getByRole('button', { name: /choose the lead voice/i }))
    await user.click(screen.getByRole('button', { name: /add supporting lenses/i }))
    await user.click(screen.getByRole('button', { name: /reveal the fight card/i }))
    await user.click(await screen.findByRole('button', { name: /prepare fight card/i }))
    await user.click(await screen.findByRole('button', { name: /ring the bell/i }))

    expect(await screen.findByText('LAKEBASE WINS — RDS CANNOT ENTER THE ROUND')).toBeInTheDocument()
    const rdsLane = screen.getByLabelText('RDS PostgreSQL result')
    expect(within(rdsLane).getByText(/no scale-to-zero/i)).toBeInTheDocument()
    expect(within(rdsLane).queryByText(/0\.00/)).not.toBeInTheDocument()
    expect(screen.getByText(/RDS has no automatic scale-to-zero wake, so there is no RDS timer/i)).toBeInTheDocument()
    expect(screen.queryByText(/seconds sooner/i)).not.toBeInTheDocument()

    // Only Lakebase was released, so a start gap computed from a single lane
    // would read as a perfect 0.000ms fairness number that nothing earned.
    await user.click(screen.getByRole('button', { name: /instant replay/i }))
    const replay = await screen.findByRole('dialog', { name: /wake this idle app/i })
    const story = within(replay).getByLabelText('Play-by-play')
    expect(story).toHaveTextContent(/Bell\. Lakebase is asleep\. RDS PostgreSQL can't wake on its own, so it sits this one out, untimed\./i)
    expect(story).toHaveTextContent(/Lakebase.*Awake\. The same transaction committed and read back\. Clock stops\./i)
    expect(story).toHaveTextContent(/Final call.*RDS PostgreSQL has no automatic wake/i)
    await user.click(within(replay).getByText(/view full evidence/i))
    expect(replay).toHaveTextContent(/Opponent lane/i)
    expect(replay).toHaveTextContent(/no automatic scale-to-zero or connection-triggered wake/i)
    expect(replay).not.toHaveTextContent(/Start gap/i)
    expect(replay).not.toHaveTextContent(/0\.000ms/)
  })

  function towelRaceFetch(towelDetail: string, finishesFirst: boolean) {
    const running: DemoSession = { ...rdsSession('armed'), state: 'running' }
    let towelSent = false
    return vi.fn().mockImplementation((input: string, init?: RequestInit) => {
      if (input === '/api/catalog') return Promise.resolve(jsonResponse(FALLBACK_CATALOG))
      if (input === '/api/sessions' && init?.method === 'POST') return Promise.resolve(jsonResponse(rdsSession('draft')))
      if (input.endsWith('/arm')) return Promise.resolve(jsonResponse(rdsSession('armed')))
      if (input.endsWith('/run')) return Promise.resolve(jsonResponse(running))
      if (input.endsWith('/towel')) {
        towelSent = true
        return Promise.resolve({
          ok: false,
          status: 409,
          statusText: 'Conflict',
          json: async () => ({ detail: towelDetail }),
        })
      }
      if (input === '/api/sessions/session-1') {
        return Promise.resolve(jsonResponse(towelSent && finishesFirst ? rdsSession('verified') : running))
      }
      throw new Error(`Unexpected request: ${input}`)
    })
  }

  async function throwTowelInRoundOneAgainstRds() {
    const user = userEvent.setup()
    render(<App />)
    await user.click(screen.getByRole('button', { name: /press start/i }))
    await user.click(screen.getByRole('radio', { name: /rds postgresql/i }))
    await user.click(screen.getByRole('button', { name: /choose the lead voice/i }))
    await user.click(screen.getByRole('button', { name: /add supporting lenses/i }))
    await user.click(screen.getByRole('button', { name: /reveal the fight card/i }))
    await user.click(await screen.findByRole('button', { name: /prepare fight card/i }))
    await user.click(await screen.findByRole('button', { name: /ring the bell/i }))
    await user.click(await screen.findByRole('button', { name: /throw in the towel/i }))
  }

  it('lands a towel that lost the race with the finish on the result, not on an error', async () => {
    // Round 1 against RDS times Lakebase alone, so it can finish before a towel
    // thrown mid-bout arrives; the server refuses that towel with a 409. Found by
    // a chaos wave on 2026-09-26: the refusal used to be the presenter's banner.
    const detail = 'The bout must be running before throwing in the towel'
    vi.stubGlobal('fetch', towelRaceFetch(detail, true))
    vi.stubGlobal('EventSource', FakeEventSource)

    await throwTowelInRoundOneAgainstRds()

    expect(await screen.findByText('LAKEBASE WINS — RDS CANNOT ENTER THE ROUND')).toBeInTheDocument()
    expect(screen.queryByText(detail)).not.toBeInTheDocument()
  })

  it('still says so when a refused towel leaves the bout running', async () => {
    const detail = 'The towel could not be accepted yet'
    vi.stubGlobal('fetch', towelRaceFetch(detail, false))
    vi.stubGlobal('EventSource', FakeEventSource)

    await throwTowelInRoundOneAgainstRds()

    expect(await screen.findByText(detail)).toBeInTheDocument()
  })

  it('throws the Round 3 towel, exposes Next immediately, and cleanup-gates receipt actions', async () => {
    const eligible = recoveryTowelSession('eligible')
    const stopping = recoveryTowelSession('stopping')
    const cleaning = recoveryTowelSession('cleaning')
    const executive = FALLBACK_CATALOG.personas.find((persona) => persona.id === 'executive')!
    const towelled = { ...recoveryTowelSession('ready'), secondary_personas: [executive] }
    const fetchMock = vi.fn().mockImplementation((input: string, init?: RequestInit) => {
      if (input === '/api/catalog') return Promise.resolve(jsonResponse(FALLBACK_CATALOG))
      if (input === '/api/sessions' && init?.method === 'POST') {
        return Promise.resolve(jsonResponse({ ...session('draft'), round: eligible.round }))
      }
      if (input.endsWith('/arm')) return Promise.resolve(jsonResponse({ ...session('armed'), round: eligible.round }))
      if (input.endsWith('/run')) return Promise.resolve(jsonResponse(eligible))
      if (input.endsWith('/towel')) return Promise.resolve(jsonResponse(stopping))
      throw new Error(`Unexpected request: ${input}`)
    })
    vi.stubGlobal('fetch', fetchMock)
    vi.stubGlobal('EventSource', FakeEventSource)
    const user = userEvent.setup()
    render(<App />)

    await user.click(screen.getByRole('button', { name: /press start/i }))
    await user.click(screen.getByRole('button', { name: /choose the lead voice/i }))
    await user.click(screen.getByRole('radio', { name: /lockjaw lucy/i }))
    await user.click(screen.getByRole('button', { name: /add supporting lenses/i }))
    await user.click(screen.getByRole('button', { name: /reveal the fight card/i }))
    await user.click(await screen.findByRole('button', { name: /prepare fight card/i }))
    await user.click(await screen.findByRole('button', { name: /ring the bell/i }))

    const throwTowel = await screen.findByRole('button', { name: /throw in the towel/i })
    expect(screen.queryByRole('button', { name: /next round/i })).not.toBeInTheDocument()
    await user.click(throwTowel)

    const towelRequest = fetchMock.mock.calls.find((call) => call[0] === '/api/sessions/session-1/towel')
    expect(towelRequest?.[1]).toMatchObject({ method: 'POST' })
    const opponentLane = screen.getByLabelText('Aurora Serverless v2 result')
    await waitFor(() => expect(opponentLane.querySelector('.lane-time')).toHaveTextContent('>90.00s'))
    expect(screen.getByRole('button', { name: /next round/i })).toBeEnabled()
    // The POST alone must suffice if Next closes the stream before cleanup.
    expect(loadScorecard()).toMatchObject([{
      session_id: eligible.id, competitor_ms: 90_000, competitor_censored: true, cooldown: null,
    }])

    const source = FakeEventSource.instances.at(-1)!
    source.emit({
      sequence: 10,
      event: 'towel_update',
      occurred_at: '2026-08-18T15:11:31Z',
      payload: { session: cleaning },
    })
    expect(await screen.findByText(/cleaning owned recovery environments/i)).toBeInTheDocument()
    expect(await screen.findByText(/aws restore already in motion.*safe cleanup may take minutes/i)).toBeInTheDocument()
    expect(screen.getByRole('button', { name: /next round/i })).toBeEnabled()

    // Cleanup can sit here for minutes. The ringside strip is already up --
    // a towel lands in `towelled` with a remembered result -- but the actions
    // row is still withheld, so the strip has to carry its own way into the
    // overlay or the detail behind it is unreachable for the whole window.
    const cleaningStrip = screen.getByLabelText(/what the result means at ringside/i)
    expect(cleaningStrip).toBeInTheDocument()
    const strippedExplain = within(cleaningStrip).getByRole('button', { name: /explain to the room/i })
    await user.click(strippedExplain)
    const cleaningTake = await screen.findByRole('dialog', { name: /for the sre/i })
    expect(within(cleaningTake).getByLabelText('Room priorities')).toHaveTextContent(/^performance$/i)
    expect(cleaningTake).toHaveTextContent(
      /what happened.*same order was deleted from both databases at the same instant.*Lakebase had it back and readable in 14\.38s.*stopped waiting at 90\.00s.*Aurora Serverless v2 was still recovering, so its time is more than 90\.00s, not a measurement.*failover wasn't tested/i,
    )
    expect(cleaningTake.querySelector('details')).toBeNull()
    await user.click(within(cleaningTake).getByRole('button', { name: /back to the ring/i }))

    source.emit({
      sequence: 11,
      event: 'towel_finished',
      occurred_at: '2026-08-18T15:11:34Z',
      payload: { session: towelled },
    })
    // Lakebase finished and the towel stopped Aurora, so Lakebase wins (Ryan, 2026-10-03).
    expect(await screen.findByText(
      'LAKEBASE WINS · TOWEL THROWN AT 90.00s · MARGIN IS A LOWER BOUND',
    )).toBeInTheDocument()
    expect(screen.getByLabelText('Lakebase result')).toHaveTextContent('14.38s')
    expect(screen.getByRole('button', { name: /next round/i })).toBeInTheDocument()
    expect(opponentLane.querySelector('.lane-time')).toHaveTextContent('>90.00s')
    expect(opponentLane).toHaveTextContent(/unverified when stopped.*lower bound/i)

    await user.click(screen.getByRole('button', { name: /explain to the room/i }))
    const towelTake = await screen.findByRole('dialog', { name: /for the sre/i })
    const towelResult = within(towelTake).getByRole('heading', { name: /^what happened$/i }).closest('section')!.textContent
    expect(towelResult).toMatch(
      /same order was deleted from both databases at the same instant.*Lakebase had it back and readable in 14\.38s.*stopped waiting at 90\.00s.*Aurora Serverless v2 was still recovering, so its time is more than 90\.00s, not a measurement.*failover wasn't tested/i,
    )
    expect(towelResult).not.toMatch(/stopped at >/i)
    await user.click(within(towelTake).getByRole('tab', { name: /^executive$/i }))
    expect(towelTake).toHaveTextContent(/why it matters to you.*data loss is a business interruption clock/i)
    expect(within(towelTake).getByRole('heading', { name: /^what happened$/i }).closest('section')!.textContent).toBe(towelResult)
    await user.click(within(towelTake).getByRole('button', { name: /back to the ring/i }))

    stubReceiptCanvas()
    await user.click(screen.getByRole('button', { name: /share the receipt/i }))
    const receipt = await screen.findByRole('dialog', { name: /share the proof/i })
    expect(within(receipt).getByLabelText(/lakebase receipt result/i)).toHaveTextContent('14.38s')
    expect(within(receipt).getByLabelText(/aurora serverless v2 receipt result/i)).toHaveTextContent('>90.00s')
    expect(within(receipt).getByLabelText(/aurora serverless v2 receipt result/i)).toHaveTextContent(/unverified when stopped.*lower bound/i)
    // A towel draws the scorecard for both layouts, so the style selector is
    // withheld -- there is nothing to switch between.
    expect(within(receipt).queryByRole('group', { name: /share card style/i })).not.toBeInTheDocument()

    expect(loadScorecard()).toMatchObject([{
      session_id: eligible.id, competitor_ms: 90_000, competitor_censored: true,
      cooldown: { lakebase_state: 'confirmed_deleted', competitor_ms: 3_000 },
    }])

    const writeText = vi.fn().mockResolvedValue(undefined)
    Object.defineProperty(navigator, 'clipboard', {
      configurable: true,
      value: { writeText },
    })
    await user.click(within(receipt).getByRole('button', { name: /copy caption/i }))
    await waitFor(() => expect(writeText).toHaveBeenCalledWith(expect.stringMatching(
      /^I threw in the towel at 90\.00s[\s\S]*result is >90\.00s[\s\S]*Aurora Serverless v2 · >90\.00s/,
    )))
  })

  it('keeps a round toweled before Lakebase verified on the card, as abandoned', async () => {
    /* The vanishing round. `scorecardEntry` returned null whenever our own lane
       had no verified figure, so a towel thrown early left the scorecard with
       no row for that round at all -- indistinguishable from a round nobody
       selected, and on a card an absent row reads as data loss rather than as
       the decision the operator actually made.

       Nothing was proved here, so the row must carry no time and no win. It
       must simply be visible, in the words `recap.ts` already uses. */
    const eligible = recoveryTowelSession('eligible')
    const stopping = recoveryTowelSession('stopping')
    const abandoned = earlyTowelSession()
    const fetchMock = vi.fn().mockImplementation((input: string, init?: RequestInit) => {
      if (input === '/api/catalog') return Promise.resolve(jsonResponse(FALLBACK_CATALOG))
      if (input === '/api/sessions' && init?.method === 'POST') {
        return Promise.resolve(jsonResponse({ ...session('draft'), round: eligible.round }))
      }
      if (input.endsWith('/arm')) return Promise.resolve(jsonResponse({ ...session('armed'), round: eligible.round }))
      if (input.endsWith('/run')) return Promise.resolve(jsonResponse(eligible))
      if (input.endsWith('/towel')) return Promise.resolve(jsonResponse(stopping))
      throw new Error(`Unexpected request: ${input}`)
    })
    vi.stubGlobal('fetch', fetchMock)
    vi.stubGlobal('EventSource', FakeEventSource)
    const user = userEvent.setup()
    render(<App />)

    await user.click(screen.getByRole('button', { name: /press start/i }))
    await user.click(screen.getByRole('button', { name: /choose the lead voice/i }))
    await user.click(screen.getByRole('button', { name: /add supporting lenses/i }))
    await user.click(screen.getByRole('button', { name: /reveal the fight card/i }))
    await user.click(await screen.findByRole('button', { name: /prepare fight card/i }))
    await user.click(await screen.findByRole('button', { name: /ring the bell/i }))
    await user.click(await screen.findByRole('button', { name: /throw in the towel/i }))

    FakeEventSource.instances.at(-1)!.emit({
      sequence: 11,
      event: 'towel_finished',
      occurred_at: '2026-08-18T15:11:34Z',
      payload: { session: abandoned },
    })

    await waitFor(() => {
      const entries = JSON.parse(
        window.localStorage.getItem('lakebase-anti-demo:scorecard:v2') ?? '{"entries":[]}',
      ).entries
      expect(entries).toEqual([
        expect.objectContaining({
          session_id: 'session-1',
          round_id: 'recover_deleted_order',
          lakebase_ms: null,
          competitor_ms: null,
          competitor_censored: false,
        }),
      ])
    })
  })

  it('retries a failed towel cleanup while keeping terminal navigation available', async () => {
    const eligible = recoveryTowelSession('eligible')
    const stopping = recoveryTowelSession('stopping')
    const failed = recoveryTowelSession('failed')
    const cleaning = recoveryTowelSession('cleaning')
    let towelCalls = 0
    const fetchMock = vi.fn().mockImplementation((input: string, init?: RequestInit) => {
      if (input === '/api/catalog') return Promise.resolve(jsonResponse(FALLBACK_CATALOG))
      if (input === '/api/sessions' && init?.method === 'POST') {
        return Promise.resolve(jsonResponse({ ...session('draft'), round: eligible.round }))
      }
      if (input.endsWith('/arm')) return Promise.resolve(jsonResponse({ ...session('armed'), round: eligible.round }))
      if (input.endsWith('/run')) return Promise.resolve(jsonResponse(eligible))
      if (input.endsWith('/towel')) {
        towelCalls += 1
        return Promise.resolve(jsonResponse(towelCalls === 1 ? stopping : cleaning))
      }
      throw new Error(`Unexpected request: ${input}`)
    })
    vi.stubGlobal('fetch', fetchMock)
    vi.stubGlobal('EventSource', FakeEventSource)
    const user = userEvent.setup()
    render(<App />)

    await user.click(screen.getByRole('button', { name: /press start/i }))
    await user.click(screen.getByRole('button', { name: /choose the lead voice/i }))
    await user.click(screen.getByRole('radio', { name: /lockjaw lucy/i }))
    await user.click(screen.getByRole('button', { name: /add supporting lenses/i }))
    await user.click(screen.getByRole('button', { name: /reveal the fight card/i }))
    await user.click(await screen.findByRole('button', { name: /prepare fight card/i }))
    await user.click(await screen.findByRole('button', { name: /ring the bell/i }))
    await user.click(await screen.findByRole('button', { name: /throw in the towel/i }))

    FakeEventSource.instances.at(-1)!.emit({
      sequence: 10,
      event: 'towel_update',
      occurred_at: '2026-08-18T15:11:35Z',
      payload: { session: failed },
    })
    const retry = await screen.findByRole('button', { name: /retry/i })
    expect(screen.getByText(/recovery environments could not be safely removed/i)).toBeInTheDocument()
    expect(screen.getByRole('button', { name: /next round/i })).toBeEnabled()

    await user.click(retry)
    await waitFor(() => expect(towelCalls).toBe(2))
    expect(screen.getByRole('button', { name: /next round/i })).toBeEnabled()
    expect(await screen.findByText(/cleaning owned recovery environments/i)).toBeInTheDocument()
    expect(await screen.findByText(/aws restore already in motion.*safe cleanup may take minutes/i)).toBeInTheDocument()
  })

  it('says why a retry on a finished bout was refused, and only after the press', async () => {
    // The bout is over, so the footer hid every error and a refused Retry cleanup
    // looked like a button that did nothing.
    const eligible = recoveryTowelSession('eligible')
    const stopping = recoveryTowelSession('stopping')
    const failed = recoveryTowelSession('failed')
    const refusal = 'TOWEL CLEANUP LEASE WAS LOST · RETRY REFUSED'
    let towelCalls = 0
    const fetchMock = vi.fn().mockImplementation((input: string, init?: RequestInit) => {
      if (input === '/api/catalog') return Promise.resolve(jsonResponse(FALLBACK_CATALOG))
      if (input === '/api/sessions' && init?.method === 'POST') {
        return Promise.resolve(jsonResponse({ ...session('draft'), round: eligible.round }))
      }
      if (input.endsWith('/arm')) return Promise.resolve(jsonResponse({ ...session('armed'), round: eligible.round }))
      if (input.endsWith('/run')) return Promise.resolve(jsonResponse(eligible))
      if (input.endsWith('/towel')) {
        towelCalls += 1
        if (towelCalls === 1) return Promise.resolve(jsonResponse(stopping))
        return Promise.resolve({
          ok: false,
          status: 409,
          statusText: 'Conflict',
          json: async () => ({ detail: refusal }),
        })
      }
      if (input === '/api/sessions/session-1') return Promise.resolve(jsonResponse(failed))
      throw new Error(`Unexpected request: ${input}`)
    })
    vi.stubGlobal('fetch', fetchMock)
    vi.stubGlobal('EventSource', FakeEventSource)
    const user = userEvent.setup()
    render(<App />)

    await user.click(screen.getByRole('button', { name: /press start/i }))
    await user.click(screen.getByRole('button', { name: /choose the lead voice/i }))
    await user.click(screen.getByRole('radio', { name: /lockjaw lucy/i }))
    await user.click(screen.getByRole('button', { name: /add supporting lenses/i }))
    await user.click(screen.getByRole('button', { name: /reveal the fight card/i }))
    await user.click(await screen.findByRole('button', { name: /prepare fight card/i }))
    await user.click(await screen.findByRole('button', { name: /ring the bell/i }))
    await user.click(await screen.findByRole('button', { name: /throw in the towel/i }))
    const source = FakeEventSource.instances.at(-1)!
    source.emit({
      sequence: 10,
      event: 'towel_update',
      occurred_at: '2026-08-18T15:11:35Z',
      payload: { session: failed },
    })
    const retry = await screen.findByRole('button', { name: /retry/i })
    // A stream blip on a finished bout before any press stays behind the verdict.
    act(() => source.onerror?.())
    expect(document.querySelector('.proof-error')).toBeNull()

    await user.click(retry)
    await waitFor(() => expect(towelCalls).toBe(2))
    expect(await screen.findByText(refusal)).toBeInTheDocument()
    // In the footer's sticky action bar: Retry cleanup is reached by scrolling the
    // footer, which would carry a line at its top out of view.
    expect(document.querySelector('.proof-actions > .proof-error')).toHaveTextContent(refusal)
    expect(document.querySelectorAll('.proof-error')).toHaveLength(1)
    expect(screen.getByRole('button', { name: /next round/i })).toBeEnabled()
  })

  it('runs Round 3 through verified recovery and hides a successful redo', async () => {
    const recoveryRound = FALLBACK_CATALOG.rounds.find((round) => round.id === 'recover_deleted_order')!
    const base = session('running')
    const running: DemoSession = {
      ...base,
      round: recoveryRound,
      lanes: {
        lakebase: { ...base.lanes.lakebase, status: 'Lakebase point-in-time recovery branch request accepted', activity: { phase: 'restoring', wire_call: 'databricks postgres create-branch' } },
        competitor: { ...base.lanes.competitor, status: 'Aurora full-copy PITR recovery cluster request accepted', activity: { phase: 'restoring', wire_call: 'RDS.RestoreDBClusterToPointInTime' } },
      },
    }
    const verified: DemoSession = {
      ...running,
      state: 'verified',
      remembered_result: 'LAKEBASE — 12.00 SECONDS SOONER',
      lanes: {
        lakebase: { ...running.lanes.lakebase, state: 'verified', elapsed_ms: 18_000, status: 'Exact recovered order verified · Source deletion preserved', activity: { phase: 'verified', wire_call: null } },
        competitor: { ...running.lanes.competitor, state: 'verified', elapsed_ms: 30_000, status: 'Exact recovered order verified · Source deletion preserved', activity: { phase: 'verified', wire_call: null } },
      },
    }
    const startedAt = '2026-08-18T15:10:00Z'
    const fetchMock = vi.fn().mockImplementation((input: string, init?: RequestInit) => {
      if (input === '/api/catalog') return Promise.resolve(jsonResponse(FALLBACK_CATALOG))
      if (input === '/api/sessions' && init?.method === 'POST') return Promise.resolve(jsonResponse({ ...session('draft'), round: recoveryRound }))
      if (input.endsWith('/arm')) return Promise.resolve(jsonResponse({ ...session('armed'), round: recoveryRound }))
      if (input.endsWith('/run')) return Promise.resolve(jsonResponse(running))
      throw new Error(`Unexpected request: ${input}`)
    })
    vi.stubGlobal('fetch', fetchMock)
    vi.stubGlobal('EventSource', FakeEventSource)
    const user = userEvent.setup()
    render(<App />)

    await user.click(screen.getByRole('button', { name: /press start/i }))
    await user.click(screen.getByRole('button', { name: /choose the lead voice/i }))
    await user.click(screen.getByRole('radio', { name: /lockjaw lucy/i }))
    await user.click(screen.getByRole('button', { name: /add supporting lenses/i }))
    await user.click(screen.getByRole('button', { name: /reveal the fight card/i }))
    await user.click(await screen.findByRole('button', { name: /prepare fight card/i }))
    await user.click(await screen.findByRole('button', { name: /ring the bell/i }))
    expect(await screen.findByText(/the same order was just deleted on both sides/i)).toBeInTheDocument()
    expect(screen.getByText(/on the wire/i)).toHaveTextContent('Lakebase: databricks postgres create-branch')

    const source = FakeEventSource.instances.at(-1)!
    source.emit({ sequence: 9, event: 'run_finished', occurred_at: startedAt, payload: { state: 'verified', session: verified } })
    const replay = await screen.findByRole('button', { name: /instant replay/i })
    // The finished screen prints no fair-start contract; Instant Replay's Fair start row does.
    expect(screen.queryByText(/same exact row · one deletion barrier · eligibility \+ recovery \+ verified read timed/i)).not.toBeInTheDocument()
    await user.click(replay)
    expect(await screen.findByText(/bell released one deletion barrier/i)).toBeInTheDocument()
    expect(screen.getByText(/same exact row · one deletion barrier · eligibility \+ recovery \+ verified read timed/i)).toBeInTheDocument()
    expect(screen.getByText(/timer includes exact deletion, recovery eligibility, restore readiness, tls, and verified reads/i)).toBeInTheDocument()
    await user.click(screen.getByRole('button', { name: /back to the ring/i }))
    expect(screen.queryByRole('button', { name: /re-do round/i })).not.toBeInTheDocument()
    expect(screen.getByRole('button', { name: /next round/i })).toBeInTheDocument()
  })

  it('keeps RDS as no scale-to-zero on the Round 1 reset scorecard', async () => {
    const verified = rdsSession('verified')
    const startedAt = '2026-08-17T00:00:10Z'
    const ready: DemoSession = {
      ...verified,
      cooldown: {
        mode: 'return_to_idle',
        state: 'ready',
        started_at: startedAt,
        failure: null,
        lanes: {
          lakebase: {
            id: 'lakebase', name: 'Lakebase', state: 'confirmed_zero',
            started_at: startedAt, confirmed_at: '2026-08-17T00:01:11Z',
            elapsed_ms: 61000, status: 'Control plane confirmed zero',
          },
          competitor: {
            id: 'competitor', name: 'RDS PostgreSQL', state: 'not_supported',
            started_at: startedAt, confirmed_at: startedAt,
            elapsed_ms: null, status: 'No automatic scale-to-zero',
          },
        },
      },
    }
    const fetchMock = vi.fn().mockImplementation((input: string, init?: RequestInit) => {
      if (input === '/api/catalog') return Promise.resolve(jsonResponse(FALLBACK_CATALOG))
      if (input === '/api/sessions' && init?.method === 'POST') return Promise.resolve(jsonResponse(rdsSession('draft')))
      if (input.endsWith('/arm')) return Promise.resolve(jsonResponse(rdsSession('armed')))
      if (input.endsWith('/run')) return Promise.resolve(jsonResponse(verified))
      if (input.endsWith('/cooldown')) return Promise.resolve(jsonResponse(ready))
      throw new Error(`Unexpected request: ${input}`)
    })
    vi.stubGlobal('fetch', fetchMock)
    vi.stubGlobal('EventSource', FakeEventSource)
    const user = userEvent.setup()
    render(<App />)

    await user.click(screen.getByRole('button', { name: /press start/i }))
    await user.click(screen.getByRole('radio', { name: /rds postgresql/i }))
    await user.click(screen.getByRole('button', { name: /choose the lead voice/i }))
    await user.click(screen.getByRole('button', { name: /add supporting lenses/i }))
    await user.click(screen.getByRole('button', { name: /reveal the fight card/i }))
    await user.click(await screen.findByRole('button', { name: /prepare fight card/i }))
    await user.click(await screen.findByRole('button', { name: /ring the bell/i }))
    const source = FakeEventSource.instances.at(-1)!
    source.emit({
      sequence: 9,
      event: 'run_finished',
      occurred_at: '2026-08-17T00:00:09Z',
      payload: { state: 'verified', session: verified },
    })

    await user.click(await screen.findByRole('button', { name: /re-do round/i }))
    source.emit({
      sequence: 10,
      event: 'cooldown_ready',
      occurred_at: '2026-08-17T00:01:11Z',
      payload: { cooldown: ready.cooldown! },
    })
    await user.click(screen.getByRole('button', { name: /scorecard/i }))

    expect(screen.getByText(/return → confirmed zero/i).parentElement).toHaveTextContent(
      '1:01 LB · NO SCALE-TO-ZERO OPP',
    )
  })
})

describe('the staff roll entry points', () => {
  beforeEach(() => {
    vi.clearAllMocks()
    window.localStorage.clear()
    window.sessionStorage.clear()
    FakeEventSource.instances = []
    window.history.replaceState({}, '', '/')
    vi.spyOn(api, 'boutStatus').mockResolvedValue({
      ring_ready: true, maintenance_state: 'ready', maintenance_detail: null, active: false,
      operator: null, started_at: null, updated_at: null, expires_at: null,
      phase: null, state: null, round_title: null, competitor: null,
    })
    vi.stubGlobal('fetch', vi.fn().mockResolvedValue(jsonResponse(FALLBACK_CATALOG)))
  })

  afterEach(() => {
    cleanup()
    vi.restoreAllMocks()
    vi.unstubAllGlobals()
    window.localStorage.clear()
    window.history.replaceState({}, '', '/')
  })

  it('shows which release is running on the title screen', () => {
    const { container } = render(<App />)

    // The first screen anyone sees, so a running app always says what it is.
    const stamp = container.querySelector('.title-cartridge > .title-version')
    expect(stamp).toHaveTextContent(APP_VERSION_LABEL)
    expect(APP_VERSION_LABEL).toMatch(/^v\d+\.\d+\.\d+$/)
  })

  it('bills the title-screen entry as a staff roll, never as arcade credits', () => {
    render(<App />)

    const entry = screen.getByRole('button', { name: 'Staff roll' })
    expect(entry).toBeInTheDocument()
    // "CREDITS" on an arcade bottom line is the coin counter, so the old
    // wording must not survive anywhere on the attract screen.
    expect(screen.queryByRole('button', { name: /^▶? ?credits$/i })).not.toBeInTheDocument()
  })

  it('reads a stored abandoned round back off disk without billing it as a win', async () => {
    /* Two things at once, because they fail together. The stored row carries a
       null Lakebase time, so the load filter has to accept null as a value
       rather than treat it as a missing field -- otherwise the round vanishes
       on reload, which is the same disappearance by a slower route. And having
       survived the trip, it must not arrive in the roll as a verified win. */
    window.localStorage.setItem('lakebase-anti-demo:scorecard:v1', JSON.stringify([{
      session_id: 'session-1',
      round_id: 'recover_deleted_order',
      round_title: 'Recover this deleted order',
      competitor: 'Aurora Serverless v2',
      lakebase_ms: null,
      competitor_ms: null,
      competitor_censored: false,
      competitor_capability_gap: false,
      remembered_result: 'TOWELED AT 45.00s · NO WINNER · MARGIN N/A',
      completed_at: '2026-08-18T15:11:30Z',
      cooldown: null,
    }]))
    const user = userEvent.setup()
    render(<App />)

    await user.click(screen.getByRole('button', { name: 'Staff roll' }))
    const roll = await screen.findByRole('dialog', { name: 'Credits' })

    expect(roll).toHaveTextContent('1 bout · Lakebase 0 verified wins · 1 abandoned')
    expect(roll).not.toHaveTextContent('1 verified win')
    expect(roll).not.toHaveTextContent(/No bout completed on this card/)
  })

  it('keeps the entry keyboard reachable and opens the roll from the keyboard', async () => {
    const user = userEvent.setup()
    render(<App />)

    const entry = screen.getByRole('button', { name: 'Staff roll' })
    entry.focus()
    expect(entry).toHaveFocus()
    expect(entry).toHaveAttribute('aria-expanded', 'false')

    await user.keyboard('{Enter}')
    expect(await screen.findByRole('dialog', { name: 'Credits' })).toBeInTheDocument()
  })

  it('parks the menu cursor beside the entry without letting it move the label', () => {
    render(<App />)

    const entry = screen.getByRole('button', { name: 'Staff roll' })
    const cursor = entry.querySelector('.credits-entry-cursor')
    // Present in the box at all times so revealing it cannot reflow the label,
    // and silent to assistive tech, which already hears the label.
    expect(cursor).not.toBeNull()
    expect(cursor).toHaveTextContent('▶')
    expect(cursor).toHaveAttribute('aria-hidden', 'true')
    expect(entry).toHaveTextContent('Staff roll')
  })

  it('sits steady rather than blinking when reduced motion is asked for', () => {
    // useReducedMotion is mocked true for this suite, matching the roll's own
    // data-static convention.
    render(<App />)

    expect(screen.getByRole('button', { name: 'Staff roll' })).toHaveAttribute('data-static', 'true')
  })

  it('draws the commentator from the pixel sprite, not the old photograph', async () => {
    const user = userEvent.setup()
    render(<App />)

    await user.click(screen.getByRole('button', { name: 'Staff roll' }))
    const roll = await screen.findByRole('dialog', { name: 'Credits' })

    const portraits = [...roll.querySelectorAll('img')]
      .map((img) => img.getAttribute('src') ?? '')
      .filter((src) => src.includes('ryan'))
    expect(portraits.length).toBeGreaterThan(0)
    for (const src of portraits) {
      expect(src).toMatch(/ryan-pixel-portrait/)
      expect(src).not.toMatch(/ryan-ringside/)
    }
  })
})

describe('the ringside portrait asset', () => {
  it('exports both sprites and no longer exports the photograph', async () => {
    const { brandAssets } = await import('./assets')
    expect(brandAssets.ryanPixel).toMatch(/ryan-pixel-portrait/)
    expect(brandAssets.ryanPixelSmall).toMatch(/ryan-pixel-commentator/)
    expect(brandAssets).not.toHaveProperty('ryanRingside')
  })

  it('paints the commentator bar from the sprite cut to its own 48px box', async () => {
    // The bar's content box is fixed at 48px, so it must not be fed the 64px
    // sprite: at 0.75 scale the browser drops every fourth row and the cream
    // keyline breaks into dashes.
    const { brandAssets } = await import('./assets')
    expect(brandAssets.ryanPixelSmall).not.toEqual(brandAssets.ryanPixel)
  })

  it('ships both sprites with a real alpha channel', async () => {
    /* The frames were removed from both slots because the sprites are keyed
       transparent. If a future re-export flattens the alpha back onto navy,
       the CSS is no longer covering for it and the figure starts dragging a
       navy rectangle across the roll -- so the alpha channel is asserted from
       the real bytes rather than trusted. ?inline hands back the same file the
       build inlines, base64-encoded. */
    const sprites = await Promise.all([
      import('./ryan-pixel-commentator.png?inline').then((m) => [m.default, 48, 48] as const),
      import('./ryan-pixel-portrait.png?inline').then((m) => [m.default, 64, 64] as const),
    ])

    for (const [dataUri, width, height] of sprites) {
      expect(dataUri.startsWith('data:image/png;base64,')).toBe(true)
      const bytes = Uint8Array.from(
        atob(dataUri.slice('data:image/png;base64,'.length)),
        (char) => char.charCodeAt(0),
      )
      const be32 = (at: number) => new DataView(bytes.buffer).getUint32(at)

      expect([...bytes.subarray(0, 8)]).toEqual([137, 80, 78, 71, 13, 10, 26, 10])
      expect(String.fromCharCode(...bytes.subarray(12, 16))).toBe('IHDR')
      expect(be32(16)).toBe(width)
      expect(be32(20)).toBe(height)
      // PNG colour type 6 is truecolour WITH alpha. 2 would be a flattened
      // re-export, which is the regression this is here to catch.
      expect(bytes[25]).toBe(6)
      // Under Vite's 4096-byte assetsInlineLimit, so both stay data URIs and
      // the roll never waits on a request for a 2 kB portrait.
      expect(bytes.byteLength).toBeLessThan(4096)
    }
  })

  it('keeps no portrait in the folder but the two sprites', () => {
    // The photograph is gone from the tree, not merely unreferenced: a glob
    // over the folder is the only check that notices it coming back.
    const found = Object.keys(import.meta.glob('./ryan-*.png')).sort()
    expect(found).toEqual(['./ryan-pixel-commentator.png', './ryan-pixel-portrait.png'])
  })
})

describe('the six-round finale when the record cannot be read', () => {
  afterEach(() => {
    cleanup()
    vi.restoreAllMocks()
    vi.unstubAllGlobals()
  })

  it('says every row is unread rather than printing "not run yet" under the round just won', async () => {
    vi.stubGlobal('fetch', vi.fn().mockImplementation((input: string) => {
      if (input === '/api/receipts') {
        return Promise.resolve({
          ok: false,
          status: 503,
          statusText: 'Service Unavailable',
          json: async () => ({ detail: 'The receipt store is unavailable.' }),
        })
      }
      throw new Error(`Unexpected request: ${input}`)
    }))
    const roundSix = FALLBACK_CATALOG.rounds.find(
      (round) => round.id === 'analyze_live_orders_without_slowing_checkout',
    )!
    render(<Finale session={{ ...session('verified'), round: roundSix }} onBack={() => {}} onSummary={() => {}} />)

    expect(await screen.findByText(/could not be read just now/i)).toBeInTheDocument()
    const rows = screen.getByLabelText(/all six round summaries/i)
    expect(rows).not.toHaveTextContent(/NOT RUN YET/)
    expect(rows.textContent?.match(/RECORD UNREAD/g)).toHaveLength(6)
    for (const row of Array.from(rows.children)) {
      expect(row).toHaveAttribute('data-status', 'unread')
    }
  })
})

describe('a Round 1 reset the server gave up on', () => {
  afterEach(cleanup)

  function failedReset(
    failure: string | null,
    competitorState: 'watching' | 'not_supported' = 'watching',
  ): DemoSession {
    const startedAt = '2026-08-17T00:00:00Z'
    return {
      ...session('verified'),
      cooldown: {
        mode: 'return_to_idle',
        state: 'failed',
        started_at: startedAt,
        failure,
        lanes: {
          lakebase: {
            id: 'lakebase', name: 'Lakebase', state: 'confirmed_zero',
            started_at: startedAt, confirmed_at: '2026-08-17T00:05:00Z',
            elapsed_ms: 300_000, status: 'Control plane confirmed zero',
          },
          competitor: {
            id: 'competitor', name: 'Aurora Serverless v2', state: competitorState,
            started_at: startedAt, confirmed_at: null,
            elapsed_ms: null, status: 'Aurora writer has not produced two consecutive zero-capacity samples',
          },
        },
      },
    }
  }

  function between(current: DemoSession) {
    return render(
      <BetweenRounds
        session={current}
        competitor="Aurora Serverless v2"
        onRingAgain={() => {}}
        onRetryCleanup={() => {}}
        onNextRound={() => {}}
        onScorecard={() => {}}
        commentaryOpen
        onToggleCommentary={() => {}}
      />,
    )
  }

  it('says why it stopped, in the server’s words, beside Retry cleanup', () => {
    const { container } = between(failedReset('Timed out waiting for return to confirmed zero.'))

    const status = container.querySelector('.between-status')!
    expect(status).toHaveTextContent(
      'Reset stopped · Timed out waiting for return to confirmed zero · Retry cleanup',
    )
    expect(status).not.toHaveTextContent(/waiting for each database/i)
    expect(screen.getByRole('button', { name: /retry cleanup/i })).toBeEnabled()
  })

  it('still says it stopped when the server gave no reason, or the opponent cannot idle', () => {
    const { container, unmount } = between(failedReset(null))
    expect(container.querySelector('.between-status')).toHaveTextContent(
      'Reset stopped · Return to idle was not confirmed · Retry cleanup',
    )
    unmount()
    const rds = between(failedReset('Automatic return-to-idle cleanup lost its ring fence', 'not_supported'))
    expect(rds.container.querySelector('.between-status')).toHaveTextContent(
      'Reset stopped · Automatic return-to-idle cleanup lost its ring fence · Retry cleanup',
    )
  })

  it('gives a Round 2 or 3 cleanup the server stopped its reason too', () => {
    const deleting = (mode: 'delete_isolated_environment' | 'delete_recovery_environment', failure: string | null) => {
      const base = failedReset(failure)
      return { ...base, cooldown: { ...base.cooldown!, mode } }
    }
    const recovery = between(deleting('delete_recovery_environment', 'Automatic recovery cleanup lost its ring fence'))
    expect(recovery.container.querySelector('.between-status')).toHaveTextContent(
      'Cleanup stopped · Automatic recovery cleanup lost its ring fence · Retry cleanup',
    )
    recovery.unmount()
    // No reason from the server: the fixed sentence, as before.
    const isolated = between(deleting('delete_isolated_environment', null))
    expect(isolated.container.querySelector('.between-status')).toHaveTextContent(
      'Cleanup stopped · One or more isolated environments could not be removed · Retry cleanup',
    )
  })
})

describe('a Round 1 return to idle after a towel cut off the connection', () => {
  afterEach(cleanup)

  it('names the evidence that confirmed Lakebase idle, beside the server’s own words', () => {
    // A towel that cut off Lakebase's connection after the bell: IDLE proves rest only
    // once it has held without a break for the settle time, and the server says so.
    const startedAt = '2026-08-17T00:00:00Z'
    const status = 'IDLE confirmed: it held for 60 s without a break after the towel cut off the connection'
    const towelled: DemoSession = {
      ...session('towelled'),
      cooldown: {
        mode: 'return_to_idle',
        state: 'ready',
        started_at: startedAt,
        failure: null,
        lanes: {
          lakebase: {
            id: 'lakebase', name: 'Lakebase', state: 'confirmed_zero',
            started_at: startedAt, confirmed_at: '2026-08-17T00:01:02Z', elapsed_ms: 62_000,
            status, observed_state: 'IDLE', observation_count: 13,
            confirmation_basis: 'cutoff_towel_settled_idle', checked_at: '2026-08-17T00:01:02Z',
          },
          competitor: {
            id: 'competitor', name: 'Aurora Serverless v2', state: 'confirmed_zero',
            started_at: startedAt, confirmed_at: '2026-08-17T00:06:00Z', elapsed_ms: 360_000,
            status: 'Control plane confirmed zero', confirmation_basis: 'provider_transition',
            checked_at: '2026-08-17T00:06:10Z',
          },
        },
      },
    }
    render(
      <BetweenRounds
        session={towelled}
        competitor="Aurora Serverless v2"
        onRingAgain={() => {}}
        onRetryCleanup={() => {}}
        onNextRound={() => {}}
        onScorecard={() => {}}
        commentaryOpen
        onToggleCommentary={() => {}}
      />,
    )

    fireEvent.click(screen.getByRole('button', { name: /more details/i }))
    const details = screen.getByRole('dialog', { name: /how the clocks stop/i })
    expect(details).toHaveTextContent(`Now · ${status}`)
    expect(details).toHaveTextContent(
      'Evidence class · observed upper bound; IDLE held without a break after a towel cut off the connection',
    )
    // An unmapped basis read "not recorded", which a recorded one is not.
    expect(details).not.toHaveTextContent(/not recorded/i)
  })
})
