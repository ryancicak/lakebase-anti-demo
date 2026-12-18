import { cleanup, render, screen } from '@testing-library/react'
import { afterEach, describe, expect, it, vi } from 'vitest'

import { finaleCaption, InstantReplay, linkedInReceipt, receiptPresentation, RoundFiveProof } from './App'
import type {
  CompetitorDefinition,
  DemoSession,
  LaneSnapshot,
  RoundFiveRuntimeLane,
} from './api/types'
import { FALLBACK_CATALOG, stopCondition } from './catalog'
import { liveCommentary } from './commentary'
import { replayTape, replayTapeWordCount } from './instant-replay'
import { buildRingsideBriefing } from './ringside-cues'
import { PERSONA_IDS, PRIORITIES } from './ringside-cues/corpus'
import {
  ROUND_FIVE_ALLOYDB_CLEANUP_COPY,
  roundFivePhaseLabel,
  roundFiveSchedulingAdvisorySummary,
  roundFiveSetupDiagnosticSummary,
} from './round5'

afterEach(cleanup)

/**
 * The GCP edition's Round 5: AlloyDB's managed connection pool, switched on and sized in one
 * instance update at the bell, checked on its private port from the lane's runner, then exactly
 * 10,000 client connections held from two c3-highcpu-8 runners. Its screens must narrate that
 * switch, never AWS's Proxy build or Azure's PgBouncer switch. The fixture is the Azure edition's
 * bout 2 (2026-10-20) with the GCP competitor in its place.
 */
const AWS_WORDS = /\b(AWS|Amazon|Aurora|RDS|Glue|DMS|CloudWatch|IAM|Proxy|CreateDBProxy)\b/
const AZURE_WORDS = /\b(Azure|PgBouncer|Data Factory|ADLS|Flexible Server)\b/
const PHASE_WORDS = /\b(?:not installed|not executable|in this phase)\b/i

const alloydb: CompetitorDefinition = {
  id: 'alloydb_postgres',
  name: 'AlloyDB for PostgreSQL',
  short_name: 'AlloyDB',
  edition: 'ALLOYDB FOR POSTGRESQL EDITION',
}
const sre = FALLBACK_CATALOG.personas.find((persona) => persona.id === 'sre')!

function runtimeLane(id: 'lakebase' | 'competitor', bellToTenThousandMs: number, rampMs: number): RoundFiveRuntimeLane {
  return {
    id,
    phase: 'verified',
    elapsed_at_snapshot_ms: bellToTenThousandMs,
    bell_to_10000_observed_ms: bellToTenThousandMs,
    observation_uncertainty_ms: 90,
    pooled_path_ready_observed_ms: bellToTenThousandMs - rampMs,
    ramp_started_observed_ms: 2,
    ramp_time_to_10000_ms: rampMs,
    clients_initiated: 10_000,
    clients_authenticated: 10_000,
    held_clients: 10_000,
    peak_clients_authenticated: 10_000,
    peak_held_clients: 10_000,
    sampled_queries_succeeded: 64,
    status: 'Exact 10,000-client retained gate verified',
  }
}

function fanInEvidence(id: 'lakebase' | 'competitor', timeToTargetMs: number): Record<string, unknown> {
  return {
    schema_version: 4,
    protocol: 'round5-fanin-v4',
    safety_evidence_version: 5,
    hard_safety_verified: true,
    port_accounting_verified: true,
    telemetry_advisories: [],
    initiated_clients: 10_000,
    authenticated_clients: 10_000,
    held_clients_at_gate: 10_000,
    terminal_failures: 0,
    retries: 0,
    disconnected_during_hold: 0,
    time_to_target_ms: timeToTargetMs,
    launch_skew_ms: 2.1,
    hold_elapsed_ms: 30_000.5,
    sampled_queries_attempted: 64,
    sampled_queries_succeeded: 64,
    sampled_queries_failed: 0,
    preexisting_client_role_sessions: 0,
    observer_role: 'anti_demo_observer',
    client_role: 'anti_demo_burst',
    observer_direct: true,
    current_backend_sessions: id === 'lakebase' ? 7 : 11,
    unique_backend_pids: id === 'lakebase' ? 7 : 11,
    peak_backend_sessions: id === 'lakebase' ? 9 : 14,
    distinct_socket_fds: 10_000,
    distinct_local_endpoints: 10_000,
    connect_latency_p50_ms: 80,
    connect_latency_p95_ms: 150,
    connect_latency_p99_ms: 201,
    auth_method: id === 'lakebase' ? 'tls-cleartext-password' : 'scram-sha-256',
    telemetry_verified: true,
    telemetry_failures: [],
  }
}

function alloydbRoundFiveSession(): DemoSession {
  const name = 'AlloyDB'
  const lane = (id: 'lakebase' | 'competitor', laneName: string, ms: number): LaneSnapshot => ({
    id, name: laneName, state: 'verified', elapsed_ms: ms, attempts: 10_000,
    status: 'Exact 10,000-client fan-in verified', error: null, evidence: fanInEvidence(id, ms),
  })
  const facts = [
    { key: 'pooled_transaction_committed', value: true },
  ]
  return {
    id: 'c1c1a2c5d9e84c7fa3f1d2e3c4b5a697',
    state: 'verified',
    created_at: '2026-11-09T20:51:30Z',
    updated_at: '2026-11-09T20:52:50Z',
    competitor: alloydb,
    primary_persona: sre,
    secondary_personas: [],
    corners: ['performance'],
    round: FALLBACK_CATALOG.rounds.find((round) => round.id === 'survive_connection_spike')!,
    recommendation_reason: '',
    presenter_pack: {
      opening: '', discovery_question: '', risk: '', stop_condition: '', remembered_metric: '',
      primary: { persona_id: sre.id, nickname: sre.nickname, role: sre.role, interpretation: '', objection: '', response: '' },
      secondary: [], closing: '',
    },
    lanes: {
      lakebase: lane('lakebase', 'Lakebase', 19_829.4),
      competitor: lane('competitor', name, 23_415.4),
    },
    fairness: {
      same_client: true, same_transaction: true, same_nonce: true, launch_skew_ms: 2.1,
      warmup_connections: 0, concurrency: 10_000, runner: 'Python 3.12 event-driven TLS/native-password',
      // The server's words on GCP (server/manager.py): AlloyDB's lane connects `require`.
      tls: 'verify-full to Lakebase, require to AlloyDB', timeout: '20s connect · 600s run', protocol: 'round5-fanin-v4',
      target_clients_per_lane: 10_000, hold_seconds: 30, sampled_queries_per_lane: 64, max_retries: 100,
    },
    comparison: {
      kind: 'measured',
      winner_lane_id: 'lakebase',
      margin: { spec_id: 'bell_to_10000_observed_ms', lane_id: 'lakebase', value: 19_843.5, display_value: '19843.50 ms' },
      detail: 'Lakebase reached exactly 10,000 held clients sooner.',
    },
    round5_setup: {
      schema_version: 4,
      protocol: 'round5-fanin-v4',
      state: 'verified',
      workflow_launch_skew_ms: 0.016,
      lanes: {
        lakebase: {
          id: 'lakebase', name: 'Lakebase', state: 'verified', setup_elapsed_ms: 4.4,
          status: 'Setup stop gate verified', verified: true,
          stop_gate_evidence: {
            gate_id: 'lakebase_dispatch_eligibility', exact: true,
            expected: [{ key: 'warm_launch_capsule_current', value: true }],
            observed: [{ key: 'warm_launch_capsule_current', value: true }],
          },
        },
        competitor: {
          id: 'competitor', name, state: 'verified', setup_elapsed_ms: 16_232.4,
          status: 'Setup stop gate verified', verified: true,
          stop_gate_evidence: {
            gate_id: 'pooled_path_exact_data_plane', exact: true, expected: facts, observed: facts,
          },
        },
      },
      setup_validated: true,
      downstream_validated: true,
      cleanup_retryable: false,
    },
    round5_runtime: {
      protocol: 'round5-bell-to-10k-v4',
      warm_generation: 2,
      bell_id: 'bell-c1c1a2c5',
      revision: 40,
      state: 'verified',
      bell_at_utc: '2026-11-09T20:51:37.622843Z',
      lanes: {
        lakebase: runtimeLane('lakebase', 21_081.8, 19_829.4),
        competitor: runtimeLane('competitor', 40_925.3, 23_415.4),
      },
    },
    remembered_result: 'LAKEBASE REACHED 10,000 · 19.84s SOONER',
    failure: null,
  }
}

describe('the GCP edition’s Round 5 screens narrate AlloyDB’s managed pool', () => {
  it('share a receipt that names no other cloud’s product and says the pool was switched on', () => {
    const session = alloydbRoundFiveSession()
    const post = linkedInReceipt(session, 5)
    expect(post).not.toMatch(AWS_WORDS)
    expect(post).not.toMatch(AZURE_WORDS)
    expect(post).not.toMatch(PHASE_WORDS)
    expect(post).toContain('AlloyDB turned on its managed connection pool')
    expect(post).toContain('MANAGED POOL SWITCHED ON + CLIENT LIMIT RAISED')
    expect(post).toMatch(/both databases start warm.*from arm.*Lakebase awake.*direct host.*untimed.*fixed 2 CU/i)
    expect(post).toMatch(/separate probe to commit and close.*update to succeed.*instance settings to match/i)
    expect(post).toMatch(/in waves.*sampled queries during the hold/i)
    expect(post).not.toMatch(/client 1\b|first retained|database-only declared start/i)
    expect(post).toContain('a self-managed pooler')
    expect(post).toContain('#GCP')
    const poster = receiptPresentation(session, 'round')
    expect(poster.lakebaseValue).toBe('21.08s')
    expect(poster.competitorValue).toBe('40.93s')
    expect(poster.focus).toMatch(/both databases warm/i)
    expect(poster.lakebaseLabel).toMatch(/fixed 2 CU.*direct host awake from arm.*untimed/i)
    expect(poster.competitorLabel).toMatch(/AlloyDB.*pool switch at the bell/i)
    expect(poster.integrityDetail).toMatch(/probe committed and closed.*update complete.*instance settings verified/i)
  })

  it('show the result, its evidence and its live verdict without another cloud’s product', () => {
    const { container } = render(
      <RoundFiveProof
        session={alloydbRoundFiveSession()}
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
    const text = container.textContent ?? ''
    expect(text).not.toMatch(AWS_WORDS)
    expect(text).not.toMatch(AZURE_WORDS)
    expect(text).not.toMatch(PHASE_WORDS)
    // The bell-runtime layout's header is round-generic; the lanes and the commentator name AlloyDB.
    expect(text).toContain('AlloyDB: 10,000 clients held and checked.')
  })

  it('replay the bout as a pool switch, then the fan-in, without another cloud’s product', () => {
    const session = alloydbRoundFiveSession()
    const tape = replayTape(session)
    expect(tape.metrics.map((metric) => metric.value)).toEqual(['21.08s', '40.93s'])
    expect(replayTapeWordCount(tape)).toBeLessThanOrEqual(230)
    const calls = tape.calls.map((call) => call.text).join(' ')
    expect(calls).toMatch(/both databases start warm.*from arm.*direct host.*untimed.*fixed 2 CU/i)
    expect(calls).toContain('switch on AlloyDB’s managed connection pool and raise its client limit')
    expect(calls).toContain('The managed pool is on and answering on the private address.')
    expect(calls).toMatch(/probe committed and closed.*update succeeded.*instance settings matched before client release/i)
    for (const text of [tape.finalCall, ...tape.calls.map((call) => call.text)]) {
      expect(text).not.toMatch(AWS_WORDS)
      expect(text).not.toMatch(AZURE_WORDS)
      expect(text).not.toMatch(PHASE_WORDS)
    }
    // The final call is the alloydb result line: the setup sentence names the pool's switch.
    expect(tape.finalCall.split(/\s+/).length).toBeLessThanOrEqual(90)
    expect(tape.finalCall).toMatch(/time to exactly 10,000 held client connections, timed from one bell/i)
    expect(tape.finalCall).toContain('64 sampled queries during its 30-second hold')
    expect(tape.finalCall).toContain('switching on its managed connection pool and raising its client limit')
    expect(tape.finalCall).toContain('a managed pool switched on ahead of time')
    const { container } = render(<InstantReplay session={session} roundNumber={5} onClose={vi.fn()} />)
    expect(container).toBeTruthy()
    // The fair-proof row prints the fairness record's TLS as the server states it on GCP, and the
    // pool's gate names its own mode: AlloyDB's certificate verifies against nothing.
    expect(screen.getByLabelText('Round 5 fair proof contract')).toHaveTextContent(
      'TLS verify-full to Lakebase, require to AlloyDB · timeout 20s connect · 600s run')
    expect(document.body.textContent).toContain(
      'Separate probe on 6432, from the lane’s runner: TLS (sslmode=require) + login + committed transaction → connection closed')
    const spoken = document.body.textContent ?? ''
    expect(spoken).toContain('Direct host → SELECT 1 every 15 seconds from arm through the ramp')
    expect(spoken).toContain('operation succeeded + probe committed and closed → instances.get → pool enabled, client limit 10,100, no update in progress')
    expect(spoken).toContain('All three checks must pass before the runner releases retained clients.')
    expect(spoken.match(/Workers open pooled clients in waves/g)).toHaveLength(2)
    expect(spoken).not.toMatch(/client 1\b|retained first client|setup_elapsed_ms=<exact scored elapsed>/i)
    expect(spoken).not.toMatch(AWS_WORDS)
    expect(spoken).not.toMatch(AZURE_WORDS)
    expect(spoken).not.toMatch(PHASE_WORDS)
  })

  it('brief every persona and priority without another cloud’s product', () => {
    const session = alloydbRoundFiveSession()
    for (const personaId of PERSONA_IDS) {
      for (const priority of PRIORITIES) {
        const briefing = buildRingsideBriefing(session, personaId, [priority])
        expect(briefing.outcomeId, `${personaId}/${priority}`).toBe('verified_comparison')
        const spoken = [briefing.result, briefing.why, ...briefing.lenses.map((lens) => lens.text), briefing.ask].join(' ')
        expect(spoken, `${personaId}/${priority}`).not.toMatch(AWS_WORDS)
        expect(spoken, `${personaId}/${priority}`).not.toMatch(AZURE_WORDS)
        expect(spoken, `${personaId}/${priority}`).not.toMatch(PHASE_WORDS)
        expect(spoken, `${personaId}/${priority}`).not.toMatch(/<[A-Z0-9_]+>/)
      }
    }
  })

  it('call the bout, live, in GCP’s words', () => {
    const commentary = liveCommentary(alloydbRoundFiveSession())
    for (const line of [commentary.headline, ...commentary.lanes]) {
      expect(line).not.toMatch(AWS_WORDS)
      expect(line).not.toMatch(AZURE_WORDS)
      expect(line).not.toMatch(PHASE_WORDS)
    }
    expect(commentary.lanes).toHaveLength(2)
  })

  it('name the timed switch in GCP’s words when it is late or missing', () => {
    expect(roundFivePhaseLabel('provisioning_proxy', 'alloydb_postgres')).toBe('SWITCHING ON THE MANAGED POOL')
    expect(roundFivePhaseLabel('verifying_proxy', 'alloydb_postgres')).toBe('CHECKING THE MANAGED POOL')
    expect(roundFivePhaseLabel('ramping', 'alloydb_postgres')).toBe('RAMPING TO 10K')
    const session = alloydbRoundFiveSession()
    const competitorSetup = session.round5_setup!.lanes!.competitor!
    competitorSetup.scheduling_advisory = 'create_db_proxy_window'
    expect(roundFiveSchedulingAdvisorySummary(session)).toContain('the managed pool’s switch was requested more than 100 ms after the bell')
    competitorSetup.verified = false
    competitorSetup.setup_diagnostic = 'create_db_proxy_missing'
    expect(roundFiveSetupDiagnosticSummary(session)).toContain('no timed GCP mutation')
    expect(`${roundFiveSchedulingAdvisorySummary(session)} ${roundFiveSetupDiagnosticSummary(session)}`)
      .not.toMatch(AWS_WORDS)
    // The other editions' words are unchanged.
    session.competitor = FALLBACK_CATALOG.competitors.find((item) => item.id === 'rds_postgres')!
    expect(roundFiveSchedulingAdvisorySummary(session)).toContain('CreateDBProxy was requested more than 100 ms')
    expect(roundFivePhaseLabel('provisioning_proxy', 'azure_postgres')).toBe('SWITCHING ON PGBOUNCER')
    expect(roundFivePhaseLabel('provisioning_proxy', 'rds_postgres')).toBe('CREATING RDS PROXY')
  })

  it('end the six-round share with Rounds 4 to 6 raced against Google’s movers and pool, in no other cloud’s words', () => {
    const caption = finaleCaption(alloydbRoundFiveSession())
    expect(caption).toContain('Round 5 scores one server bell to exactly 10,000 held clients per lane.')
    expect(caption).toContain('Round 4 races a Serverless for Apache Spark batch')
    expect(caption).toContain('Round 6 races a Datastream stream and a Spark batch')
    expect(caption).toContain('Direct AlloyDB connections, existing pools')
    expect(caption).toContain('against a Datastream stream and a Spark batch')
    expect(caption).not.toMatch(AWS_WORDS)
    expect(caption).not.toMatch(AZURE_WORDS)
    expect(caption).not.toMatch(PHASE_WORDS)
    // The other editions' finales are their own.
    const azure = { ...alloydbRoundFiveSession(), competitor: { ...alloydb, id: 'azure_postgres' as const } }
    expect(finaleCaption(azure)).toContain('Direct Azure connections, existing pools')
  })

  it('word the stop condition and the cleanup copy as the pool’s switch', () => {
    expect(stopCondition('survive_connection_spike', 'alloydb_postgres', true)).toContain('switch on its managed connection pool and raise its client limit')
    expect(ROUND_FIVE_ALLOYDB_CLEANUP_COPY).toContain('AlloyDB managed connection pool back off')
    expect(ROUND_FIVE_ALLOYDB_CLEANUP_COPY).toContain('Other rounds remain available.')
    expect(ROUND_FIVE_ALLOYDB_CLEANUP_COPY).not.toMatch(AWS_WORDS)
    expect(ROUND_FIVE_ALLOYDB_CLEANUP_COPY).not.toMatch(AZURE_WORDS)
  })
})
