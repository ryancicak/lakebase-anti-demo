import { describe, expect, it } from 'vitest'

import type { CompetitorDefinition, CustomerCorner, DemoSession, PersonaId, RoundId } from './api/types'
import { FALLBACK_CATALOG } from './catalog'
import { liveCommentary } from './commentary'
import { replayTape } from './instant-replay'
import { buildRingsideBriefing } from './ringside-cues'
import {
  COMPETITOR_SCOPES,
  getLensLine,
  getResultLine,
  getRoleLine,
  LENS_LINE_RECORDS,
  PERSONA_IDS,
  PRIORITIES,
  RESULT_LINE_RECORDS,
  ROLE_LINE_RECORDS,
  ROUND_FIVE_PERSONA_MEANING,
  ROUND_FIVE_PERSONA_MEANING_ALLOYDB,
  ROUND_FIVE_PERSONA_MEANING_AZURE,
  ROUND_IDS,
} from './ringside-cues/corpus'
import { OUTCOME_IDS } from './ringside-cues/types'
import { roundFiveFightCardOpening } from './round5'

/** AWS's products, and the words Rounds 4 to 6 use for AWS's stack without naming AWS. */
const AWS_WORDS = /\b(AWS|Amazon|Aurora|RDS|Glue|DMS|Proxy|S3|IAM|CloudWatch|Secrets Manager|replication instance|capture task)\b/
/** Azure's products. */
const AZURE_WORDS = /\b(Azure|PgBouncer|Data Factory|data factory|data flow|ADLS|Flexible Server|General Purpose|Memory Optimized|watermark)\b/i
/** GCP's products, which no other edition's line may name. */
const GCP_WORDS = /\b(GCP|Google|AlloyDB|Datastream|Spark|Pub\/Sub)\b/
const DASHES = /[–—]/
const PLACEHOLDER = /<[A-Z0-9_]+>/
const PHASE_WORDS = /\b(?:not installed|not executable|in this phase|later phase|next phase)\b/i
const words = (text: string) => text.trim().split(/\s+/).length

/**
 * The lens lines whose shared text names another cloud's product or says what the other side's
 * stack is (Aurora's floor; AWS's job, Proxy, DMS and Glue), so a GCP bout needs its own: Round 1's
 * cost and simplicity, and all three priorities of Rounds 4, 5 and 6. Round 4's performance line
 * is shared: "both pipelines started cold at the bell" is true of the Spark batch too.
 */
const ALLOYDB_LENS_KEYS = [
  'wake_idle_app/cost',
  'wake_idle_app/simplicity',
  'put_model_score_in_app/cost',
  'put_model_score_in_app/simplicity',
  'survive_connection_spike/cost',
  'survive_connection_spike/simplicity',
  'survive_connection_spike/performance',
  'analyze_live_orders_without_slowing_checkout/cost',
  'analyze_live_orders_without_slowing_checkout/simplicity',
  'analyze_live_orders_without_slowing_checkout/performance',
]

/** The role lines whose shared text describes AWS's stack: the same fifteen keys Azure varies. */
const ALLOYDB_ROLE_KEYS = [
  'put_model_score_in_app/data_engineer',
  'put_model_score_in_app/architect_it',
  'put_model_score_in_app/sre',
  'survive_connection_spike/data_engineer',
  'survive_connection_spike/software_engineer',
  'survive_connection_spike/architect_it',
  'survive_connection_spike/dba',
  'survive_connection_spike/sre',
  'survive_connection_spike/executive',
  'survive_connection_spike/infosec',
  'analyze_live_orders_without_slowing_checkout/data_engineer',
  'analyze_live_orders_without_slowing_checkout/architect_it',
  'analyze_live_orders_without_slowing_checkout/dba',
  'analyze_live_orders_without_slowing_checkout/sre',
  'analyze_live_orders_without_slowing_checkout/infosec',
]

/** The one result line that names AWS's Proxy: Round 5's verified comparison, as Azure varies it. */
const ALLOYDB_RESULT_KEYS = ['survive_connection_spike/verified_comparison']

const alloydb: CompetitorDefinition = {
  id: 'alloydb_postgres',
  name: 'AlloyDB for PostgreSQL',
  short_name: 'AlloyDB',
  edition: 'ALLOYDB FOR POSTGRESQL EDITION',
}

/**
 * A GCP bout: Lakebase verified, and the AlloyDB lane untimed in Round 1 (no scale-to-zero) or
 * verified too in Rounds 4 and 6, where Google's movers race. The shape is the ringside suite's
 * verified fixture with the GCP competitor in place of Aurora.
 */
function gcpSession(roundId: RoundId): DemoSession {
  const round = FALLBACK_CATALOG.rounds.find((candidate) => candidate.id === roundId)!
  const primary = FALLBACK_CATALOG.personas.find((persona) => persona.id === 'software_engineer')!
  const session: DemoSession = {
    id: `gcp-fixture-${roundId}`,
    state: 'verified',
    created_at: '2026-11-09T20:00:00Z',
    updated_at: '2026-11-09T20:01:00Z',
    competitor: alloydb,
    primary_persona: primary,
    secondary_personas: [],
    corners: ['performance'],
    round,
    recommendation_reason: 'Fixture',
    presenter_pack: {
      opening: '',
      discovery_question: '',
      risk: '',
      stop_condition: '',
      remembered_metric: '',
      primary: {
        persona_id: primary.id,
        nickname: primary.nickname,
        role: primary.role,
        interpretation: '',
        objection: '',
        response: '',
      },
      secondary: [],
      closing: '',
    },
    lanes: {
      lakebase: { id: 'lakebase', name: 'Lakebase', state: 'verified', elapsed_ms: 1_234, attempts: 1, status: 'Verified', error: null },
      competitor: { id: 'competitor', name: alloydb.short_name, state: 'verified', elapsed_ms: 98_765, attempts: 1, status: 'Verified', error: null },
    },
    fairness: { same_client: true, same_transaction: true, same_nonce: true, launch_skew_ms: 2 },
    comparison: {
      kind: 'measured',
      winner_lane_id: 'lakebase',
      margin: { spec_id: 'bell_to_exact_read_ms', lane_id: 'lakebase', value: 97_531, display_value: '97.53s' },
      detail: 'fixture',
    },
    remembered_result: 'LAKEBASE 1.2s · ALLOYDB 98.8s',
    failure: null,
  }
  if (roundId === 'wake_idle_app') {
    session.lanes.competitor = { id: 'competitor', name: alloydb.short_name, state: 'not_supported', elapsed_ms: null, attempts: 0, status: 'AlloyDB has no automatic scale-to-zero; checked before the bell and not timed', error: null }
    session.comparison = { kind: 'capability_gap', winner_lane_id: 'lakebase', margin: null, detail: 'fixture' }
    session.remembered_result = 'LAKEBASE CAPABILITY WIN · ALLOYDB NOT TIMED · MARGIN N/A'
  }
  if (roundId === 'put_model_score_in_app') {
    const evidence = {
      primary_key: 'customer-42', score: 0.81, model_version: 'risk-v1', proof_nonce: 'round4-proof', delta_version: 11,
    }
    session.lanes.lakebase.evidence = { ...evidence, managed_availability_ms: 980 }
    session.lanes.competitor.evidence = { ...evidence }
    session.metrics = [
      { spec_id: 'bell_to_exact_read_ms', lane_id: 'lakebase', value: 1_234 },
      { spec_id: 'bell_to_exact_read_ms', lane_id: 'competitor', value: 98_765 },
      { spec_id: 'managed_availability_ms', lane_id: 'lakebase', value: 980 },
    ]
  }
  if (roundId === 'analyze_live_orders_without_slowing_checkout') {
    const evidence = {
      order_id: 'order-42', total_cents: 8_450, total_display: '$84.50', proof_nonce: 'r6-bout-0123456789abcdef',
      checkout_guardrail_order_id: 'order-43', checkout_guardrail_commit_ms: 10, checkout_guardrail_read_ms: 4,
    }
    session.lanes.lakebase.evidence = { ...evidence, history_lsn: 42 }
    session.lanes.competitor.evidence = { ...evidence }
    session.metrics = [
      { spec_id: 'bell_to_exact_history_ms', lane_id: 'lakebase', value: 1_234 },
      { spec_id: 'bell_to_exact_history_ms', lane_id: 'competitor', value: 98_765 },
      { spec_id: 'checkout_verified', lane_id: 'lakebase', value: true },
      { spec_id: 'checkout_verified', lane_id: 'competitor', value: true },
    ]
  }
  return session
}

describe('the GCP edition reads a briefing with no other cloud’s stack named', () => {
  const lines = [
    ...RESULT_LINE_RECORDS.map((record) => ({ scope: record.competitor, text: record.text, key: `${record.round_id}/${record.outcome_id}` })),
    ...ROLE_LINE_RECORDS.map((record) => ({ scope: record.competitor, text: `${record.why} ${record.ask}`, key: `${record.round_id}/${record.persona_id}` })),
    ...LENS_LINE_RECORDS.map((record) => ({ scope: record.competitor, text: record.text, key: `${record.round_id}/${record.priority}` })),
  ]

  it('has the alloydb scope, and no line of another scope names a GCP product', () => {
    expect(COMPETITOR_SCOPES).toContain('alloydb')
    for (const line of lines.filter((candidate) => candidate.scope !== 'alloydb')) {
      expect(line.text, line.key).not.toMatch(GCP_WORDS)
    }
  })

  it('has a variant only where the shared line is about another cloud’s stack, and the variant names none of it', () => {
    const shared = new Map(lines.filter((line) => line.scope === '*').map((line) => [line.key, line.text]))
    const variants = lines.filter((line) => line.scope === 'alloydb')
    expect(variants.map((line) => line.key).sort()).toEqual(
      [...ALLOYDB_LENS_KEYS, ...ALLOYDB_ROLE_KEYS, ...ALLOYDB_RESULT_KEYS].sort(),
    )
    for (const line of variants) {
      expect(shared.get(line.key), line.key).toBeDefined()
      expect(line.text, line.key).not.toBe(shared.get(line.key))
      expect(line.text, line.key).not.toMatch(AWS_WORDS)
      expect(line.text, line.key).not.toMatch(AZURE_WORDS)
      expect(line.text, line.key).not.toMatch(DASHES)
      // A variant is about what Google's side is, never about a phase of the edition's build.
      expect(line.text, line.key).not.toMatch(PHASE_WORDS)
    }
    for (const record of LENS_LINE_RECORDS.filter((candidate) => candidate.competitor === 'alloydb')) {
      const key = `${record.round_id}/${record.priority}`
      expect(record.text, key).not.toMatch(PLACEHOLDER)
      expect(words(record.text), key).toBeLessThanOrEqual(40)
      // A lens line is about the round, never this bout's verdict.
      expect(record.text, key).not.toMatch(/\b(?:won|wins|winner|beat|faster|slower|sooner|margin|will)\b/i)
      if (record.priority === 'cost') expect(record.text, key).toMatch(/\b(?:bill|bills|billed|billable|paid|cost|costs|expensive)\b/i)
      if (record.priority === 'performance') expect(record.text, key).toMatch(/\bclock\b/i)
      if (record.round_id === 'wake_idle_app') expect(record.text, key).toMatch(/activation policy/)
      else expect(record.text, key).toMatch(/Spark|Datastream|managed pool|stream/)
    }
    for (const record of ROLE_LINE_RECORDS.filter((candidate) => candidate.competitor === 'alloydb')) {
      const key = `${record.round_id}/${record.persona_id}`
      expect(record.ask.match(/\?/g), key).toHaveLength(1)
      expect(words(record.why), key).toBeLessThanOrEqual(36)
      expect(words(record.ask), key).toBeLessThanOrEqual(18)
    }
  })

  it('reaches the alloydb line where one exists, and the shared line everywhere else', () => {
    for (const roundId of ROUND_IDS) {
      for (const personaId of PERSONA_IDS as readonly PersonaId[]) {
        const role = getRoleLine(roundId, personaId, 'alloydb_postgres')
        const expected = ALLOYDB_ROLE_KEYS.includes(`${roundId}/${personaId}`) ? 'alloydb' : '*'
        expect(role.competitor, `${roundId}/${personaId}`).toBe(expected)
        if (expected === '*') expect(role).toEqual(getRoleLine(roundId, personaId))
        expect(getRoleLine(roundId, personaId, 'rds_postgres').competitor).not.toBe('alloydb')
        expect(getRoleLine(roundId, personaId, 'azure_postgres').competitor).not.toBe('alloydb')
      }
      for (const priority of PRIORITIES as readonly CustomerCorner[]) {
        const lens = getLensLine(roundId, priority, 'alloydb_postgres')
        const expected = ALLOYDB_LENS_KEYS.includes(`${roundId}/${priority}`) ? 'alloydb' : '*'
        expect(lens.competitor, `${roundId}/${priority}`).toBe(expected)
        if (expected === '*') expect(lens).toEqual(getLensLine(roundId, priority))
        // The other editions keep their own lines.
        expect(getLensLine(roundId, priority, 'rds_postgres').competitor).not.toBe('alloydb')
        expect(getLensLine(roundId, priority, 'azure_postgres').competitor).not.toBe('alloydb')
      }
      for (const outcomeId of OUTCOME_IDS) {
        const shared = RESULT_LINE_RECORDS.find(
          (record) => record.round_id === roundId && record.outcome_id === outcomeId && record.competitor === '*',
        )
        if (!shared) continue
        const result = getResultLine(roundId, outcomeId, 'alloydb_postgres')
        const expected = ALLOYDB_RESULT_KEYS.includes(`${roundId}/${outcomeId}`) ? 'alloydb' : '*'
        expect(result.competitor, `${roundId}/${outcomeId}`).toBe(expected)
        if (expected === '*') expect(result).toEqual(shared)
      }
    }
  })

  it('names no other cloud’s product in any line a GCP bout can be told, in any round', () => {
    for (const roundId of ROUND_IDS) {
      for (const personaId of PERSONA_IDS as readonly PersonaId[]) {
        const role = getRoleLine(roundId, personaId, 'alloydb_postgres')
        expect(`${role.why} ${role.ask}`, `${roundId}/${personaId}`).not.toMatch(AWS_WORDS)
        expect(`${role.why} ${role.ask}`, `${roundId}/${personaId}`).not.toMatch(AZURE_WORDS)
      }
      for (const priority of PRIORITIES as readonly CustomerCorner[]) {
        const lens = getLensLine(roundId, priority, 'alloydb_postgres').text
        expect(lens, `${roundId}/${priority}`).not.toMatch(AWS_WORDS)
        expect(lens, `${roundId}/${priority}`).not.toMatch(AZURE_WORDS)
      }
      for (const outcomeId of OUTCOME_IDS) {
        const shared = RESULT_LINE_RECORDS.find(
          (record) => record.round_id === roundId && record.outcome_id === outcomeId && record.competitor === '*',
        )
        if (!shared) continue
        const text = getResultLine(roundId, outcomeId, 'alloydb_postgres').text
        expect(text, `${roundId}/${outcomeId}`).not.toMatch(AWS_WORDS)
        expect(text, `${roundId}/${outcomeId}`).not.toMatch(AZURE_WORDS)
      }
    }
  })

  it('briefs, replays and calls a GCP bout in Rounds 1, 4 and 6 without another cloud’s product', () => {
    const expectedOutcome = {
      wake_idle_app: 'verified_rds_capability_gap',
      put_model_score_in_app: 'verified_comparison',
      analyze_live_orders_without_slowing_checkout: 'verified_comparison',
    } as const
    for (const roundId of Object.keys(expectedOutcome) as Array<keyof typeof expectedOutcome>) {
      const session = gcpSession(roundId)
      for (const personaId of PERSONA_IDS) {
        for (const priority of PRIORITIES) {
          const briefing = buildRingsideBriefing(session, personaId, [priority])
          expect(briefing.outcomeId, `${roundId}/${personaId}/${priority}`).toBe(expectedOutcome[roundId])
          const spoken = [briefing.result, briefing.why, ...briefing.lenses.map((lens) => lens.text), briefing.ask].join(' ')
          expect(spoken, `${roundId}/${personaId}/${priority}`).not.toMatch(AWS_WORDS)
          expect(spoken, `${roundId}/${personaId}/${priority}`).not.toMatch(AZURE_WORDS)
          expect(spoken, `${roundId}/${personaId}/${priority}`).not.toMatch(PLACEHOLDER)
          expect(spoken, `${roundId}/${personaId}/${priority}`).not.toMatch(PHASE_WORDS)
        }
      }
      const tape = replayTape(session)
      const taped = [tape.finalCall, ...tape.calls.map((call) => `${call.who} ${call.text}`)].join(' ')
      expect(taped, roundId).not.toMatch(AWS_WORDS)
      expect(taped, roundId).not.toMatch(AZURE_WORDS)
      expect(taped, roundId).not.toMatch(PLACEHOLDER)
      expect(taped, roundId).not.toMatch(PHASE_WORDS)
      const commentary = liveCommentary(session)
      const called = [commentary.headline, ...commentary.lanes].join(' ')
      expect(called, roundId).not.toMatch(AWS_WORDS)
      expect(called, roundId).not.toMatch(AZURE_WORDS)
      expect(called, roundId).not.toMatch(PHASE_WORDS)
    }
    // Both lanes raced, and the final call says so in the shared words.
    expect(replayTape(gcpSession('put_model_score_in_app')).finalCall).toContain('both pipelines starting cold')
    expect(replayTape(gcpSession('put_model_score_in_app')).finalCall).toContain('Through Serverless Spark → AlloyDB')
    const sixCall = replayTape(gcpSession('analyze_live_orders_without_slowing_checkout')).finalCall
    expect(sixCall).toContain('started cold at the bell')
    expect(sixCall).toContain('AlloyDB')
    expect(replayTape(gcpSession('wake_idle_app')).finalCall).toContain('AlloyDB has no automatic wake')
    // The tape names Google's movers, cold at the bell.
    const sixTape = replayTape(gcpSession('analyze_live_orders_without_slowing_checkout'))
    expect(sixTape.calls.map((call) => call.text).join(' ')).toContain('Datastream stream and its Spark batch start cold')
  })

  it('opens the GCP fight card’s Round 5 in GCP’s words, with the AWS edition’s shape', () => {
    const openings = PERSONA_IDS.map((personaId) => roundFiveFightCardOpening(personaId, 'alloydb_postgres'))
    expect(new Set(openings).size).toBe(PERSONA_IDS.length)
    for (const personaId of PERSONA_IDS) {
      const opening = roundFiveFightCardOpening(personaId, 'alloydb_postgres')
      expect(opening).toBe(ROUND_FIVE_PERSONA_MEANING_ALLOYDB[personaId] ?? ROUND_FIVE_PERSONA_MEANING[personaId])
      expect(opening).toMatch(/\bup to 10,000 client connections\b/)
      expect(opening).not.toMatch(AWS_WORDS)
      expect(opening).not.toMatch(AZURE_WORDS)
      expect(opening).not.toMatch(PHASE_WORDS)
      expect(opening).not.toMatch(
        /[–—]|\b(?:spike|survive|witness|scheduled clients?|terminal clients?|setup stop|contract|128 attempts?|maximum 64 concurrent)\b/i,
      )
      expect(words(opening)).toBeLessThanOrEqual(34)
    }
    // Every persona whose AWS line names AWS's path has its own GCP line, as on Azure.
    expect(Object.keys(ROUND_FIVE_PERSONA_MEANING_ALLOYDB).sort()).toEqual(Object.keys(ROUND_FIVE_PERSONA_MEANING_AZURE).sort())
    for (const opening of Object.values(ROUND_FIVE_PERSONA_MEANING_ALLOYDB)) {
      expect(opening).toMatch(/managed pool/)
    }
    // The other editions' openings are their own, untouched.
    for (const personaId of PERSONA_IDS) {
      expect(roundFiveFightCardOpening(personaId, 'rds_postgres')).toBe(ROUND_FIVE_PERSONA_MEANING[personaId])
      expect(roundFiveFightCardOpening(personaId, 'azure_postgres'))
        .toBe(ROUND_FIVE_PERSONA_MEANING_AZURE[personaId] ?? ROUND_FIVE_PERSONA_MEANING[personaId])
    }
  })
})
