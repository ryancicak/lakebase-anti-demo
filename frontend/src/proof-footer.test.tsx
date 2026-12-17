import { readFileSync } from 'node:fs'
import { join } from 'node:path'

import { cleanup, fireEvent, render } from '@testing-library/react'
import { afterEach, describe, expect, it, vi } from 'vitest'

import { Proof, RoundFiveProof } from './App'
import type {
  CompetitorDefinition,
  DemoSession,
  LaneSnapshot,
  RoundFiveRuntimeLane,
  RoundId,
} from './api/types'
import { FALLBACK_CATALOG } from './catalog'
import { roundSixCondition } from './round6'

afterEach(cleanup)

/**
 * The proof footer under the ring. While a bout was armed or running it used to
 * open with a fair-start strip ("◆ SAME SOURCE · SAME SCHEMA CHANGE · ... ◆")
 * above the towel and the commentator, and a finished bout printed the same
 * contract again under its verdict. Both came off, in every round and every
 * edition: the bout screen states no fair-start contract in any state. Instant
 * Replay's Fair start row and the receipt still state it. Round 5's arena keeps
 * its own line under a verified verdict, which says what Round 5 scores.
 */
const aurora = FALLBACK_CATALOG.competitors.find((competitor) => competitor.id === 'aurora_serverless_v2')!
const azure: CompetitorDefinition = {
  id: 'azure_postgres',
  name: 'Azure Database for PostgreSQL',
  short_name: 'Azure PostgreSQL',
  edition: 'AZURE DATABASE FOR POSTGRESQL EDITION',
}
const alloydb: CompetitorDefinition = {
  id: 'alloydb_postgres',
  name: 'AlloyDB for PostgreSQL',
  short_name: 'AlloyDB',
  edition: 'ALLOYDB FOR POSTGRESQL EDITION',
}
const sre = FALLBACK_CATALOG.personas.find((persona) => persona.id === 'sre')!

/** The fair-start contract as each round states it, with no Round 5 fan-in evidence recorded. */
function fairStartCopy(roundId: RoundId, competitor: CompetitorDefinition): string {
  switch (roundId) {
    case 'wake_idle_app':
      return 'Same DB region · Same data · Same client · Same transaction · Same verification'
    case 'make_schema_change_safely':
      return 'Same source · Same schema change · Same app transaction · Source unchanged'
    case 'recover_deleted_order':
      return 'Same exact row · One deletion barrier · Eligibility + recovery + verified read timed · Source remains deleted'
    case 'put_model_score_in_app':
      return 'Both integrations cold start at the bell · One Delta change · Each clock stops at its own first exact app read'
    case 'survive_connection_spike':
      return 'Legacy Round 5 scorecard decoded · current 10,000-client fan-in contract not recorded'
    case 'analyze_live_orders_without_slowing_checkout':
      return `${roundSixCondition(competitor.id)} · One checkout on both sources · Each clock stops at its own first exact Delta read`
  }
}

function lane(id: 'lakebase' | 'competitor', name: string, state: DemoSession['state']): LaneSnapshot {
  if (state === 'verified') {
    return { id, name, state: 'verified', elapsed_ms: id === 'lakebase' ? 1_200 : 2_400, attempts: 1, status: 'Verified', error: null }
  }
  const running = state === 'running'
  return { id, name, state: running ? 'connecting' : 'sealed', elapsed_ms: null, attempts: 0, status: running ? 'Connecting' : 'Sealed', error: null }
}

function proofSession(roundId: RoundId, competitor: CompetitorDefinition, state: 'armed' | 'running' | 'verified'): DemoSession {
  return {
    id: `footer-${roundId}-${competitor.id}-${state}`,
    state,
    created_at: '2026-12-04T00:00:00Z',
    updated_at: '2026-12-04T00:00:00Z',
    competitor,
    primary_persona: sre,
    secondary_personas: [],
    corners: ['performance'],
    round: FALLBACK_CATALOG.rounds.find((round) => round.id === roundId)!,
    recommendation_reason: '',
    presenter_pack: {
      opening: '', discovery_question: '', risk: '', stop_condition: '', remembered_metric: '',
      primary: { persona_id: sre.id, nickname: sre.nickname, role: sre.role, interpretation: '', objection: '', response: '' },
      secondary: [], closing: '',
    },
    lanes: {
      lakebase: lane('lakebase', 'Lakebase', state),
      competitor: lane('competitor', competitor.short_name, state),
    },
    fairness: { same_client: true, same_transaction: true, same_nonce: true, launch_skew_ms: null },
    remembered_result: state === 'verified' ? 'LAKEBASE WINS · MARGIN 1.20s' : null,
    failure: null,
  }
}

function renderProof(session: DemoSession): HTMLElement {
  const { container } = render(
    <Proof
      session={session}
      roundNumber={FALLBACK_CATALOG.rounds.findIndex((round) => round.id === session.round.id) + 1}
      task={session.round.title}
      competitor={session.competitor.short_name}
      error={null}
      liveEvidenceConnected
      uiReview={false}
      sound={false}
      onToggleSound={vi.fn()}
      hasNextRound={false}
      onContinue={vi.fn()}
      onRedo={vi.fn()}
      onTowel={vi.fn(async () => {})}
      onHome={vi.fn()}
      commentaryOpen
      onToggleCommentary={vi.fn()}
    />,
  )
  return container.querySelector<HTMLElement>('footer.proof-footer')!
}

// Round 1 races only a competitor that scales to zero; every other one gets a
// capability note there instead. The app sends Round 5 to its own arena (below),
// but this footer must not print the strip whatever round it is handed.
const MATCHUPS = FALLBACK_CATALOG.rounds.flatMap((round) => (round.id === 'wake_idle_app' ? [aurora] : [aurora, azure, alloydb])
  .map((competitor) => ({ roundId: round.id, competitor, name: competitor.short_name })))

describe('the proof footer while a bout is armed or running', () => {
  it('covers all six rounds and a competitor from every cloud', () => {
    expect(new Set(MATCHUPS.map((matchup) => matchup.roundId)).size).toBe(6)
    expect(new Set(MATCHUPS.map((matchup) => matchup.competitor.id))).toEqual(new Set(['aurora_serverless_v2', 'azure_postgres', 'alloydb_postgres']))
  })

  for (const state of ['armed', 'running'] as const) {
    it.each(MATCHUPS)(`prints no fair-start strip in $roundId against $name while ${state}`, ({ roundId, competitor }) => {
      const footer = renderProof(proofSession(roundId, competitor, state))
      expect(footer.querySelector('.fairness')).toBeNull()
      expect(footer.textContent).not.toContain(fairStartCopy(roundId, competitor))
      expect(footer.textContent).not.toContain('◆')
      // What is left: the commentator, and the towel once the bout runs.
      expect(footer.querySelector('.ringside-commentator')).not.toBeNull()
      expect(footer.querySelector('.towel-call') !== null).toBe(state === 'running')
    })
  }
})

describe('the finished proof footer', () => {
  it.each(MATCHUPS.filter(({ roundId }) => roundId === 'make_schema_change_safely' || roundId === 'recover_deleted_order'))(
    'withholds Share for a $roundId lane error against $name even with both raw clocks',
    ({ roundId, competitor }) => {
      const session = proofSession(roundId, competitor, 'verified')
      session.state = 'failed'
      session.failure = 'One lane could not be verified.'
      session.remembered_result = null
      session.comparison = null
      session.lanes.competitor.state = 'failed'
      session.lanes.competitor.status = 'Could not verify'
      const footer = renderProof(session)
      expect(footer.querySelector('.remembered')).toHaveTextContent('NO DECLARED WINNER · COMPARISON INCOMPLETE · MARGIN N/A')
      expect(footer.querySelector('.proof-share')).toBeNull()
      fireEvent.click(footer.querySelector<HTMLButtonElement>('.proof-ringside')!)
      expect(document.querySelector('.ringside-result')).toHaveTextContent(/No result\..*1\.20s/)
      expect(document.querySelector('.ringside-scoreboard')).not.toHaveTextContent('2.40s')
    },
  )

  it('opens Explain without inventing recovery clocks when the towel stopped the recheck', () => {
    const session = proofSession('recover_deleted_order', alloydb, 'running')
    session.state = 'towelled'
    session.towel = {
      state: 'ready', requested_at: session.updated_at, cutoff_ms: 100, censored_lower_bounds_ms: {},
      restore_started: false, cleanup_failure: null,
    }
    session.comparison = { kind: 'not_comparable' }
    for (const lane of Object.values(session.lanes)) lane.state = 'towelled'
    const footer = renderProof(session)
    expect(footer.querySelector('.proof-share')).toBeNull()
    fireEvent.click(footer.querySelector<HTMLButtonElement>('.proof-ringside')!)
    expect(document.querySelector('.ringside-result')).toHaveTextContent(/No result\./)
    expect(document.querySelector('.ringside-scoreboard')).toBeNull()
  })

  it.each(MATCHUPS)('prints no fair-start contract under the verdict in $roundId against $name', ({ roundId, competitor }) => {
    const footer = renderProof(proofSession(roundId, competitor, 'verified'))
    expect(footer.querySelector('.remembered')).not.toBeNull()
    expect(footer.querySelector('.final-fairness')).toBeNull()
    expect(footer.querySelector('.fairness')).toBeNull()
    expect(footer.textContent).not.toContain(fairStartCopy(roundId, competitor))
    expect(footer.textContent).not.toContain('◆')
  })

  it.each([aurora, azure, alloydb])('leaves the contract to Instant Replay, whose Fair start row states it, against $short_name', (competitor) => {
    const footer = renderProof(proofSession('make_schema_change_safely', competitor, 'verified'))
    expect(footer.textContent).not.toContain(fairStartCopy('make_schema_change_safely', competitor))
    fireEvent.click(footer.querySelector<HTMLButtonElement>('.proof-replay')!)
    const fairStart = [...document.querySelectorAll('.replay-facts dt')].find((term) => term.textContent === 'Fair start')
    expect(fairStart?.nextElementSibling?.textContent).toBe(fairStartCopy('make_schema_change_safely', competitor))
  })
})

describe('the Round 5 arena footer', () => {
  function rampingLane(id: 'lakebase' | 'competitor'): RoundFiveRuntimeLane {
    return {
      id,
      phase: 'ramping',
      elapsed_at_snapshot_ms: 4_000,
      bell_to_10000_observed_ms: null,
      observation_uncertainty_ms: null,
      pooled_path_ready_observed_ms: 1_000,
      ramp_started_observed_ms: 1_200,
      ramp_time_to_10000_ms: null,
      clients_initiated: 4_000,
      clients_authenticated: 3_500,
      held_clients: 3_500,
      sampled_queries_succeeded: 0,
      status: 'Ramping toward 10,000 held clients',
    }
  }

  function renderRoundFive(session: DemoSession): HTMLElement {
    const { container } = render(
      <RoundFiveProof
        session={session}
        roundNumber={5}
        error={null}
        liveEvidenceConnected
        uiReview={false}
        hasNextRound
        commentaryOpen
        onContinue={vi.fn()}
        onToggleCommentary={vi.fn()}
        onHome={vi.fn()}
      />,
    )
    return container.querySelector<HTMLElement>('footer.round5-arena-footer')!
  }

  it.each([aurora, azure, alloydb])('never carried the strip: a running bell-to-10,000 bout against $short_name shows the live explainer', (competitor) => {
    const footer = renderRoundFive({
      ...proofSession('survive_connection_spike', competitor, 'running'),
      round5_runtime: {
        protocol: 'round5-bell-to-10k-v4',
        warm_generation: 1,
        bell_id: 'bell-footer',
        revision: 1,
        state: 'running',
        bell_at_utc: '2026-12-04T00:00:00Z',
        lanes: { lakebase: rampingLane('lakebase'), competitor: rampingLane('competitor') },
      },
    })
    expect(footer.querySelector('.fairness')).toBeNull()
    expect(footer.textContent).not.toContain('One server bell starts both independent physical lanes')
    expect(footer.querySelector('.round5-live-explainer')).toHaveTextContent('No winner until both lanes verify')
  })

  it('keeps its own notice for a bout with no current protocol evidence', () => {
    const footer = renderRoundFive(proofSession('survive_connection_spike', alloydb, 'running'))
    expect(footer.querySelector('.fairness')).toHaveTextContent('Protocol evidence unavailable · no result inferred')
  })
})

describe('proof footer layout', () => {
  const css = readFileSync(join(import.meta.dirname, 'styles.css'), 'utf8').replace(/\/\*[\s\S]*?\*\//g, '')
  const LEADS = [
    '.proof-footer > .towel-call:first-child',
    '.proof-footer > .towel-progress:first-child',
    '.proof-footer > .ringside-commentator:first-child',
  ]

  it('drops the leading margin of whatever opens an armed or running footer', () => {
    const selector = LEADS.map((lead) => lead.replace(/[.*+?^${}()|[\]\\]/g, '\\$&')).join(',\\s*')
    const body = new RegExp(`${selector}\\s*\\{([^}]*)\\}`).exec(css)?.[1] ?? ''
    expect(body).toMatch(/margin-top:\s*0\s*;/)
  })

  it('leads an armed footer with the commentator, a running one with the towel, and a finished one with the verdict', () => {
    const armed = renderProof(proofSession('make_schema_change_safely', alloydb, 'armed'))
    expect(armed.firstElementChild).toHaveClass('ringside-commentator')
    expect(armed.firstElementChild?.matches(LEADS.join(', '))).toBe(true)
    cleanup()

    const running = renderProof(proofSession('make_schema_change_safely', alloydb, 'running'))
    expect(running.firstElementChild).toHaveClass('towel-call')
    expect(running.firstElementChild?.matches(LEADS.join(', '))).toBe(true)
    cleanup()

    const towelIn = renderProof({
      ...proofSession('make_schema_change_safely', alloydb, 'running'),
      towel: { state: 'stopping', requested_at: '2026-12-04T00:00:04Z', restore_started: false, cleanup_failure: null },
    })
    expect(towelIn.firstElementChild).toHaveClass('towel-progress')
    expect(towelIn.firstElementChild?.matches(LEADS.join(', '))).toBe(true)
    cleanup()

    // The rule cannot reach a finished footer: its verdict always comes first.
    const finished = renderProof(proofSession('make_schema_change_safely', alloydb, 'verified'))
    expect(finished.firstElementChild).toHaveClass('remembered')
    expect(finished.querySelector(LEADS.join(', '))).toBeNull()
  })
})
