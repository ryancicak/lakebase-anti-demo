import { describe, expect, it } from 'vitest'
import type { CatalogResponse, CompetitorDefinition, CompetitorId, RoundDefinition } from './api/types'
import { FALLBACK_CATALOG, metricForCorners, recommend, stopCondition, withBundledPortraits } from './catalog'
import { ROUND_FIVE_BELL_PROTOCOL, ROUND_FIVE_DISPLAY_TITLE, ROUND_FIVE_ID, ROUND_FIVE_MAX_RETRIES } from './round5'

describe('deterministic fight-card recommendation', () => {
  it('selects cold wake for Aurora without changing evidence by persona', () => {
    const sre = recommend(FALLBACK_CATALOG, 'aurora_serverless_v2', ['performance'], 'sre')
    const executive = recommend(FALLBACK_CATALOG, 'aurora_serverless_v2', ['performance'], 'executive')
    expect(sre.round_id).toBe('wake_idle_app')
    expect(executive.round_id).toBe(sre.round_id)
    expect(executive.presenter_opening).not.toBe(sre.presenter_opening)
  })

  it('recommends the executable safe-change round for an RDS developer audience', () => {
    const simple = recommend(FALLBACK_CATALOG, 'rds_postgres', ['simplicity'], 'software_engineer')
    const cost = recommend(FALLBACK_CATALOG, 'rds_postgres', ['cost'], 'software_engineer')
    expect(simple.round_id).toBe('make_schema_change_safely')
    expect(cost.round_id).toBe(simple.round_id)
    expect(cost.metric).not.toBe(simple.metric)
    expect(simple.reason).toContain('Recommended for Software Engineer')
  })

  it('combines multiple priorities without implying measured spend or generic steps', () => {
    const combined = recommend(
      FALLBACK_CATALOG,
      'aurora_serverless_v2',
      ['cost', 'simplicity', 'performance'],
      'sre',
    )
    expect(combined.metric).toBe(
      'Cost inputs, workflow simplicity, and elapsed workflow time to the same verified outcome',
    )
    expect(combined.metric.toLowerCase()).not.toContain('spend')
  })

  it('describes the executable Round 4, Round 5, and Round 6 stop gates', () => {
    expect(stopCondition('put_model_score_in_app')).toMatch(
      /bell cold starts both integrations.*one Delta change.*first application read of the exact row.*250 ms on both lanes/i,
    )
    expect(stopCondition('survive_connection_spike')).toMatch(
      /each pooled-path setup clock stops at an exact application transaction.*included pool.*selected AWS managed pooling path.*new RDS Proxy.*128-attempt, maximum-64-concurrent check.*64-client witness/i,
    )
    expect(stopCondition('analyze_live_orders_without_slowing_checkout')).toMatch(
      /same checkout on both sources.*cold starts AWS DMS and Glue.*first read of the exact order.*own Delta history.*every second on both lanes.*separate checkout/i,
    )
  })

  it('separates login retry budget from the 64-sample no-retry rule', () => {
    const copy = stopCondition('survive_connection_spike', 'aurora_serverless_v2', true)
    expect(copy).toContain(`up to ${ROUND_FIVE_MAX_RETRIES} retried logins`)
    expect(copy).toMatch(/all 64 (verification samples|sampled queries) must succeed with no sample retries/i)
    expect(copy).not.toMatch(/\bzero retries\b/)
    expect(copy).not.toMatch(/64 verification samples per lane with zero retries/)
  })

  it('words each stop condition for the GCP edition: AlloyDB untimed in Round 1, Google’s movers in 4 and 6, the managed pool in 5', () => {
    expect(stopCondition('wake_idle_app', 'alloydb_postgres'))
      .toBe('Lakebase stops after commit + read-back; AlloyDB eligibility is checked before the bell and not timed.')
    expect(stopCondition('make_schema_change_safely', 'alloydb_postgres')).toBe(stopCondition('make_schema_change_safely', 'rds_postgres'))
    expect(stopCondition('recover_deleted_order', 'alloydb_postgres')).toBe(stopCondition('recover_deleted_order', 'rds_postgres'))
    // Round 4's words are the shared ones: both integrations cold start, each lane's clock.
    expect(stopCondition('put_model_score_in_app', 'alloydb_postgres')).toBe(stopCondition('put_model_score_in_app', 'rds_postgres'))
    expect(stopCondition('survive_connection_spike', 'alloydb_postgres', true))
      .toContain('At the bell the AlloyDB path must first switch on its managed connection pool and raise its client limit.')
    expect(stopCondition('survive_connection_spike', 'alloydb_postgres')).toContain('the AlloyDB path switches on its managed connection pool')
    expect(stopCondition('analyze_live_orders_without_slowing_checkout', 'alloydb_postgres')).toContain('cold starts the Datastream stream and its Spark batch')
    for (const roundId of ['put_model_score_in_app', 'survive_connection_spike', 'analyze_live_orders_without_slowing_checkout'] as const) {
      expect(stopCondition(roundId, 'alloydb_postgres')).not.toMatch(/\b(AWS|Aurora|RDS|Glue|DMS|Proxy|Azure|PgBouncer|Data Factory|not installed|not executable)\b/)
      expect(stopCondition(roundId, 'alloydb_postgres', true)).not.toMatch(/\b(AWS|Aurora|RDS|Glue|DMS|Proxy|Azure|PgBouncer|Data Factory|not installed|not executable)\b/)
    }
    // The AWS Round 5 words are what they were; Azure's are its own (the next test).
    expect(stopCondition('survive_connection_spike', 'rds_postgres', true)).toContain('must first provision an RDS Proxy')
    expect(stopCondition('survive_connection_spike', 'azure_postgres')).not.toBe(stopCondition('survive_connection_spike', 'rds_postgres'))
    // Azure's Round 6 names its own mover; the AWS edition's words are what they were.
    expect(stopCondition('analyze_live_orders_without_slowing_checkout', 'azure_postgres')).toContain('cold starts Azure’s Data Factory data flow')
    expect(stopCondition('analyze_live_orders_without_slowing_checkout', 'rds_postgres')).toContain('cold starts AWS DMS and Glue')
    expect(stopCondition('analyze_live_orders_without_slowing_checkout', 'rds_postgres')).toBe(stopCondition('analyze_live_orders_without_slowing_checkout'))
    expect(stopCondition('put_model_score_in_app', 'azure_postgres')).toBe(stopCondition('put_model_score_in_app'))
  })

  it('words Round 5’s pooled-path setup for each competitor, so no edition’s card describes another cloud’s product', () => {
    const fanInTail = ` Each clock runs from the bell until the server observes exactly 10,000 authenticated client connections held at once. Workers launch clients in waves, with up to ${ROUND_FIVE_MAX_RETRIES} retried logins per lane. During the 30-second hold, all 64 sampled queries must succeed with no sample retries. 9,999 fails.`
    const head = 'Each pooled-path setup clock stops at an exact application transaction from the database-only declared start. '
    const tail = ' The 128-attempt, maximum-64-concurrent check and separate 64-client witness must then pass.'
    const setups = {
      aws: [
        'Lakebase verifies its included pool; the selected AWS path must first provision an RDS Proxy, which is most of its clock.',
        'Lakebase verifies its included pool; the selected AWS managed pooling path provisions a new RDS Proxy.',
      ],
      azure: [
        'Lakebase verifies its included pool; the Azure path must first switch on its built-in PgBouncer and raise its client limit in 2 timed server-parameter changes.',
        'Lakebase verifies its included pool; the Azure path switches on its built-in PgBouncer and raises its client limit in 2 timed server-parameter changes.',
      ],
      alloydb: [
        'Both databases start warm. From arm, the app keeps Lakebase awake on its direct host (untimed, fixed 2 CU). At the bell the AlloyDB path must first switch on its managed connection pool and raise its client limit. Before releasing its retained clients, the runner needs a separate probe to commit and close, the update to succeed and the instance settings to match.',
        'Lakebase verifies its included pool; the AlloyDB path switches on its managed connection pool.',
      ],
    }
    const byId = {
      aurora_serverless_v2: setups.aws,
      rds_postgres: setups.aws,
      azure_postgres: setups.azure,
      alloydb_postgres: setups.alloydb,
    } as const
    for (const [competitor, [fanInSetup, setup]] of Object.entries(byId) as Array<[keyof typeof byId, readonly string[]]>) {
      expect(stopCondition('survive_connection_spike', competitor, true)).toBe(`${fanInSetup}${fanInTail}`)
      expect(stopCondition('survive_connection_spike', competitor, false)).toBe(`${head}${setup}${tail}`)
    }
    // A stop condition asked for no competitor keeps AWS's words, byte for byte.
    expect(stopCondition('survive_connection_spike', undefined, true)).toBe(`${setups.aws[0]}${fanInTail}`)
    expect(stopCondition('survive_connection_spike')).toBe(`${head}${setups.aws[1]}${tail}`)
    // Azure's card says what its lane does, and neither Azure's nor AlloyDB's names an AWS product.
    expect(stopCondition('survive_connection_spike', 'azure_postgres', true)).toContain('built-in PgBouncer')
    for (const competitor of ['azure_postgres', 'alloydb_postgres'] as const) {
      for (const fanIn of [true, false]) {
        expect(stopCondition('survive_connection_spike', competitor, fanIn)).not.toMatch(/AWS|RDS|Aurora|Proxy/)
      }
    }
  })

  it('mirrors server/catalog.py for Round 6: a measured race, AWS cold at the bell', () => {
    const round = FALLBACK_CATALOG.rounds.find((item) => item.id === 'analyze_live_orders_without_slowing_checkout')!
    expect(round.comparison_kind).toBe('measured')
    expect(round.metric_specs?.map((spec) => spec.id)).toEqual([
      'bell_to_exact_history_ms',
      'commit_skew_ms',
      'exact_order_verified',
      'checkout_verified',
    ])
    expect(round.scorecard_by_corner.performance).toBe(
      'Bell to the exact order in the lakehouse, with AWS DMS and Glue cold starting at the bell',
    )
    const claims = round.non_claims?.join(' ') ?? ''
    expect(claims).toMatch(/AWS DMS and Glue cold start at the bell.*change feed is built into the database and always on/i)
    // Only AWS cold starts; nothing calls Lakebase's feed warm, and no AWS stack is "not built".
    expect(claims).not.toMatch(/warm|not built|remains unpriced/i)
  })

  it('keeps the bundled Round 5 catalog on the 10,000-client bell protocol the server runs', () => {
    // The bundle paints this catalog before /api/catalog answers, so it must
    // describe the only Round 5 protocol the server can run (server/catalog.py).
    const round = FALLBACK_CATALOG.rounds.find((item) => item.id === 'survive_connection_spike')!
    expect(round.round5_protocol).toBe(ROUND_FIVE_BELL_PROTOCOL)
    expect(round.metric_specs?.find((spec) => spec.role === 'primary')?.id).toBe('bell_to_10000_observed_ms')
    expect(round.scorecard_by_corner.simplicity).toContain(
      'Included Lakebase pooled endpoint versus 3 timed Proxy mutations on the selected AWS managed pooling path',
    )
    expect(round.non_claims).toEqual(expect.arrayContaining([
      // A bell 30 s or more after the arm first has Lakebase answer one query, on its own clock.
      expect.stringMatching(/^Lakebase dispatches its runner at the bell\. If the bell comes 30 seconds or more after the fight card was prepared, its runner first has Lakebase answer one query on a direct connection, on Lakebase’s clock, because its compute suspends a minute after its last query\./),
      expect.stringMatching(/RDS Proxy is the AWS managed pooling option selected.*not a universal Aurora or RDS requirement.*direct connections.*PgBouncer.*application pooling were not compared/i),
      expect.stringMatching(/each independent lane opens exactly 10,000 authenticated retained clients in waves.*holds them for 30 seconds.*64 sampled queries during the hold.*9,999 fails/i),
      expect.stringMatching(/PgBouncer product limit is up to 10,000 client connections.*holds exactly that many per lane/i),
    ]))
    expect(round.non_claims?.join(' ')).not.toMatch(
      /128 attempts|maximum 64 concurrent|64-client witness|(?:AWS|Aurora|RDS) (?:requires|required).*RDS Proxy|10,000 (?:backend|simultaneous transaction)|did not (?:load-)?test 10,000|did not exercise that limit/i,
    )
  })
})

type RoundFiveWords = Pick<RoundDefinition, 'scorecard_by_corner' | 'non_claims'>

/**
 * Round 5 as the Azure and the GCP editions' servers word it (server/catalog.py, the Round 5 of
 * `AZURE_ROUNDS` and `GCP_ROUNDS`): the scorecard in full, and the non-claims that name each
 * edition's own pooled path, between the first and last lines every edition shares.
 */
const SERVER_ROUND_FIVE: Record<'azure' | 'gcp', RoundFiveWords> = {
  azure: {
    scorecard_by_corner: {
      cost: "Published rates include the General Purpose server Azure's built-in PgBouncer needs",
      simplicity: "Included Lakebase pooled endpoint versus 2 timed server-parameter changes that turn on Azure's built-in PgBouncer",
      performance: 'One server bell to observed exact 10,000 held client connections per lane; runner-local ramp time and peak backend sessions are supporting evidence',
    },
    non_claims: [
      "Lakebase dispatches its runner at the bell. If the bell comes 30 seconds or more after the fight card was prepared, its runner first has Lakebase answer one query on a direct connection, on Lakebase's clock, because its compute suspends a minute after its last query. Native login, ordinary roles, capacity, credentials, and endpoint bindings are prepared automatically backstage.",
      'The Azure path performs 2 timed server-parameter changes: PgBouncer on, then its client limit raised to 10,100, which Azure accepts only once PgBouncer is on. The server stands warm, and its PgBouncer is proved off before the bell.',
      "Azure's built-in PgBouncer runs only on General Purpose and Memory Optimized servers, so Azure's lane runs on a D2ds_v5 with twice Lakebase's memory. Direct connections, a self-managed PgBouncer, and application pooling were not compared.",
      'This is one live proof session, not a benchmark.',
    ],
  },
  gcp: {
    scorecard_by_corner: {
      cost: "Published rates include the 2 vCPU primary AlloyDB's managed pool runs on",
      simplicity: "Included Lakebase pooled endpoint versus 1 timed instance update that turns on AlloyDB's managed connection pool",
      performance: 'One server bell to observed exact 10,000 held client connections per lane; runner-local ramp time and peak backend sessions are supporting evidence',
    },
    non_claims: [
      'Both databases start warm. During Prepare, the App wakes Lakebase and keeps it awake on a separate direct connection, outside the clock. The bell dispatches its runner to the included pooled endpoint.',
      "The AlloyDB path performs 1 timed instance update: its managed connection pool on, with its client limit raised to 10,100 in the same call. The cluster stands warm, and its pool is proved off before the bell. Its clock includes the runner's separate probe transaction and reply. The probe closes; retained clients start only after the probe commits, the update succeeds and the instance settings match.",
      "AlloyDB's managed pool answers on the instance's private address only, so its lane's pooled-path gate and bout clients run from the lane's runner. AlloyDB's smallest production primary has 16 GiB, four times Lakebase's memory. Direct connections, a self-managed PgBouncer, the AlloyDB Auth Proxy and application pooling were not compared.",
      'This is one live proof session, not a benchmark.',
    ],
  },
}

/** Words no bundle has, so a test can see the bundle's take their place. */
const WORDS_THE_BUNDLE_REPLACES: RoundFiveWords = {
  scorecard_by_corner: {
    cost: 'The server’s cost line',
    simplicity: 'The server’s simplicity line',
    performance: 'The server’s performance line',
  },
  non_claims: ['The server’s one non-claim.'],
}

const AZURE: CompetitorDefinition = {
  id: 'azure_postgres',
  name: 'Azure Database for PostgreSQL',
  short_name: 'Azure PostgreSQL',
  edition: 'AZURE DATABASE FOR POSTGRESQL EDITION',
}
const ALLOYDB: CompetitorDefinition = {
  id: 'alloydb_postgres',
  name: 'AlloyDB for PostgreSQL',
  short_name: 'AlloyDB',
  edition: 'ALLOYDB FOR POSTGRESQL EDITION',
}
const BUNDLED_ROUND_FIVE = FALLBACK_CATALOG.rounds.find((item) => item.id === ROUND_FIVE_ID)!

/**
 * A catalog as one edition's server sends it: that edition's competitors on every round, and
 * Round 5 in `words`, raced against `roundFive` (the edition's own competitors unless a test says
 * otherwise). Every server titles Round 5 as the bundle does, so this one is titled otherwise, to
 * show the bundle's title is the one set.
 */
function editionCatalog(
  competitors: CompetitorDefinition[],
  words: RoundFiveWords,
  roundFive: CompetitorId[] = competitors.map((item) => item.id),
): CatalogResponse {
  return {
    ...FALLBACK_CATALOG,
    competitors,
    rounds: FALLBACK_CATALOG.rounds.map((round) => round.id === ROUND_FIVE_ID
      ? { ...round, ...words, title: 'Round 5 as a server titled it', competitors: roundFive }
      : { ...round, competitors: competitors.map((item) => item.id) }),
  }
}

function roundFiveOf(catalog: CatalogResponse): RoundDefinition {
  return catalog.rounds.find((item) => item.id === ROUND_FIVE_ID)!
}

describe('Round 5 under the bundled title, in each edition’s own words', () => {
  // The bundled Round 5 words are the AWS edition's. Every catalog the App receives passes
  // through withBundledPortraits, and an Azure or a GCP Round 5 used to come out of it in AWS's
  // words: picked for Cost or Simplicity alone, its metric was AWS's Proxy line.
  const editions: Array<[CompetitorDefinition, RoundFiveWords]> = [
    [AZURE, SERVER_ROUND_FIVE.azure],
    [ALLOYDB, SERVER_ROUND_FIVE.gcp],
  ]

  it('keeps the Azure and the GCP servers’ own scorecard and non-claims, under the bundled title', () => {
    for (const [competitor, words] of editions) {
      const sent = editionCatalog([competitor], words)
      const shown = roundFiveOf(withBundledPortraits(sent))
      expect(shown).toEqual({ ...roundFiveOf(sent), title: ROUND_FIVE_DISPLAY_TITLE })
      // AlloyDB's own non-claims name the AlloyDB Auth Proxy, so the bare word is not the test.
      expect([...Object.values(shown.scorecard_by_corner), ...(shown.non_claims ?? [])].join(' '))
        .not.toMatch(/\b(AWS|Amazon|Aurora|RDS|CreateDBProxy)\b/)
    }
    // A Round 5 raced against any competitor outside AWS keeps the server's words, even beside an AWS one.
    const mixed = editionCatalog([ALLOYDB], SERVER_ROUND_FIVE.gcp, ['aurora_serverless_v2', 'alloydb_postgres'])
    expect(roundFiveOf(withBundledPortraits(mixed))).toEqual({ ...roundFiveOf(mixed), title: ROUND_FIVE_DISPLAY_TITLE })
  })

  it('gives an AWS Round 5, raced against Aurora, RDS or both, exactly the bundled title, scorecard and non-claims', () => {
    const bundled = {
      title: ROUND_FIVE_DISPLAY_TITLE,
      scorecard_by_corner: {
        cost: 'Published rates include the new RDS Proxy selected for the AWS reference path',
        simplicity: 'Included Lakebase pooled endpoint versus 3 timed Proxy mutations on the selected AWS managed pooling path',
        performance: 'One server bell to observed exact 10,000 held client connections per lane; runner-local ramp time and peak backend sessions are supporting evidence',
      },
      non_claims: BUNDLED_ROUND_FIVE.non_claims,
    }
    // The AWS server's own order, then each competitor alone.
    const matchups: CompetitorId[][] = [['rds_postgres', 'aurora_serverless_v2'], ['aurora_serverless_v2'], ['rds_postgres']]
    for (const roundFive of matchups) {
      const sent = editionCatalog(FALLBACK_CATALOG.competitors, WORDS_THE_BUNDLE_REPLACES, roundFive)
      const shown = withBundledPortraits(sent)
      expect(roundFiveOf(shown)).toEqual({ ...roundFiveOf(sent), ...bundled })
      // Every other round is the server's own.
      expect(shown.rounds.filter((item) => item.id !== ROUND_FIVE_ID))
        .toEqual(sent.rounds.filter((item) => item.id !== ROUND_FIVE_ID))
    }
  })

  it('gives a Round 5 that names no competitor the bundled words, as before, whatever the catalog offers', () => {
    for (const competitors of [FALLBACK_CATALOG.competitors, [AZURE], [ALLOYDB]]) {
      const sent = editionCatalog(competitors, WORDS_THE_BUNDLE_REPLACES, [])
      expect(roundFiveOf(withBundledPortraits(sent))).toEqual({
        ...roundFiveOf(sent),
        title: ROUND_FIVE_DISPLAY_TITLE,
        scorecard_by_corner: BUNDLED_ROUND_FIVE.scorecard_by_corner,
        non_claims: BUNDLED_ROUND_FIVE.non_claims,
      })
    }
  })

  it('words an Azure or an AlloyDB Round 5 picked for Cost or Simplicity alone in that edition’s own line', () => {
    for (const [competitor, words] of editions) {
      const catalog = withBundledPortraits(editionCatalog([competitor], words))
      // A lead voice whose round is Round 5, so the fight card's own recommendation picks it too.
      const lead = { ...catalog.personas[0], recommended_rounds: [ROUND_FIVE_ID] }
      for (const corner of ['cost', 'simplicity'] as const) {
        const metric = metricForCorners(roundFiveOf(catalog), [corner])
        expect(metric).toBe(words.scorecard_by_corner[corner])
        expect(metric).not.toMatch(/AWS|RDS|Aurora|Proxy/)
        const recommendation = recommend({ ...catalog, personas: [lead] }, competitor.id, [corner], lead.id)
        expect(recommendation.round_id).toBe(ROUND_FIVE_ID)
        expect(recommendation.metric).toBe(metric)
      }
    }
  })
})
