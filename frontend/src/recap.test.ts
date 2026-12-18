import { describe, expect, it } from 'vitest'

import { FALLBACK_CATALOG } from './catalog'
import {
  type BoutReceipt,
  ROUND_ORDER,
  SHARE_THRESHOLD_ROUNDS,
  boutView,
  canShare,
  groupByRound,
  headlineBout,
  ledgerDay,
  roundNumber,
  roundTitle,
  summariseRounds,
  tally,
  verdictFor,
} from './recap'

/**
 * Built from real captured sessions: Round 1 against Aurora on 2026-08-20 measured
 * 3.44s against 14.17s with a 0.252ms start gap.
 */
function receipt(overrides: Partial<BoutReceipt> = {}): BoutReceipt {
  return {
    receipt: '61316D86',
    session_id: '61316d86-832f-bc40-1ddc-4c8e0b854fdf',
    round_id: 'wake_idle_app',
    round_title: 'WAKE THIS IDLE APP',
    opponent: 'Aurora Serverless v2',
    opponent_id: 'aurora_serverless_v2',
    outcome: 'declared',
    sealing_event: 'run_finished',
    has_measurements: true,
    metric: 'bout_elapsed_ms',
    lakebase: { ms: 2400.0, state: 'verified', lower_bound: false, reason: null },
    opponent_lane: { ms: 14070.0, state: 'verified', lower_bound: false, reason: null },
    margin_ms: 11670.0,
    start_skew_ms: 0.252,
    sealed_at: '2026-08-15T19:14:32.951Z',
    remembered_result: 'LAKEBASE - 11.66 SECONDS SOONER',
    failure: null,
    ...overrides,
  }
}

describe('round titles', () => {
  it('names a round that has not run with the same words the fight card uses', () => {
    // A run row prints its receipt's title, which is the catalog's. The summary
    // listed "PUT A MODEL SCORE IN THE APP" under rows nobody had run yet, beside
    // "MOVE LAKEHOUSE DATA INTO LIVE APPLICATIONS" once someone had.
    for (const round of FALLBACK_CATALOG.rounds) {
      expect(roundTitle(round.id)).toBe(round.title.toUpperCase())
    }
    const unrun = summariseRounds([])
    expect(unrun.map((row) => row.roundTitle)).toEqual(
      FALLBACK_CATALOG.rounds.map((round) => round.title.toUpperCase()),
    )
  })
})

describe('ledger day', () => {
  it('uses UTC rather than host locale or timezone at a day boundary', () => {
    const result = summariseRounds([
      receipt({ sealed_at: '2030-09-01T00:30:00.000Z' }),
    ])[0]

    expect(ledgerDay(result, Date.parse('2030-09-01T23:30:00.000Z'))).toBeNull()
    expect(ledgerDay(result, Date.parse('2030-09-02T00:30:00.000Z'))).toBe('1 SEP')
  })
})

describe('boutView', () => {
  it('reads a two-verified-lane bout as timed and keeps its margin', () => {
    const view = boutView(receipt())

    expect(view.kind).toBe('timed')
    expect(view.marginMs).toBe(11670.0)
    expect(view.opponentIsLowerBound).toBe(false)
    expect(view.roundNumber).toBe('01')
    expect(view.startSkewMs).toBe(0.252)
    expect(view.scoreable).toBe(true)
  })

  it('keeps the unfinished clock but gives no win over an errored lane', () => {
    const view = boutView(
      receipt({
        outcome: 'stopped_short',
        lakebase: { ms: 15310.0, state: 'verified', lower_bound: false, reason: null },
        opponent_lane: {
          ms: 845602.45,
          state: 'failed',
          lower_bound: true,
          reason: 'Could not verify the recovered order',
        },
        margin_ms: null,
        remembered_result: null,
        failure: 'One or more recovered orders could not be verified.',
      }),
    )

    expect(view.kind).toBe('unproven')
    expect(view.contract.formalWinner).toBeNull()
    expect(view.opponentIsLowerBound).toBe(true)
    expect(view.marginMs).toBeNull()
  })

  it.each(['make_schema_change_safely', 'recover_deleted_order'] as const)(
    '%s distinguishes failures, towels and declared timeouts with the same two readings',
    (round_id) => {
      const exact = { ms: 5_000, state: 'verified' as const, lower_bound: false, reason: null }
      const floor = { ms: 90_000, state: 'failed' as const, lower_bound: true, reason: null }
      for (const home of [true, false]) {
        const winner = home ? 'lakebase' : 'competitor'
        const bout = receipt({
          round_id, outcome: 'stopped_short', margin_ms: null, remembered_result: null,
          lakebase: home ? exact : floor, opponent_lane: home ? floor : exact,
        })
        const row = (value: BoutReceipt) => summariseRounds([value])[ROUND_ORDER.indexOf(round_id)]
        for (const sealing_event of ['run_finished', 'session_failed', 'towel_finished', 'towel_update']) {
          const failed = { ...bout, sealing_event }
          expect(boutView(failed).contract).toMatchObject({
            formalWinner: null, marginMs: null, shareable: false, resultStatus: 'comparison_incomplete',
          })
          // Old receipts called the time until an error a lower bound. A
          // subsequent towel must not change that error into a loss.
          expect(row(failed)).toMatchObject({
            status: 'no_result', marginMs: null, towelThrown: sealing_event.startsWith('towel_'),
            lakebaseMs: home ? exact.ms : null, opponentMs: home ? null : exact.ms,
            lakebaseIsLowerBound: false, opponentIsLowerBound: false,
          })
          expect(verdictFor(row(failed), 'read').winner).toBeNull()
        }
        // The server records a running lane frozen by a towel as incomplete.
        const frozen = { ...floor, state: 'incomplete' as const }
        const towel = {
          ...bout, lakebase: home ? exact : frozen, opponent_lane: home ? frozen : exact,
        }
        const timedOut = { ...floor, timed_out: true }
        for (const stopped of [
          { ...bout, outcome: 'declared' as const },
          { ...towel, sealing_event: 'towel_finished' },
          { ...towel, sealing_event: 'towel_update', cleanup_failure: 'Cleanup failed' },
          receipt({
            ...bout, sealing_event: 'towel_finished', comparison_kind: 'adjudicated_stoppage',
            winner_lane_id: winner, lakebase: home ? exact : timedOut, opponent_lane: home ? timedOut : exact,
          }),
        ]) {
          expect(boutView(stopped).contract).toMatchObject({
            formalWinner: winner, marginMs: null, resultStatus: 'adjudicated_stoppage',
            shareable: !stopped.cleanup_failure,
          })
          const result = row(stopped)
          expect(result).toMatchObject({
            marginMs: null, towelThrown: stopped.outcome === 'stopped_short',
            lakebaseIsLowerBound: !home, opponentIsLowerBound: home,
          })
          const verdict = verdictFor(result, 'read')
          expect(verdict.winner?.badge).toBe(home ? 'LB' : 'OPP')
          expect(verdict.figure).toBe('5.00s')
          expect(verdict.laneNote).toContain('LOWER BOUND 1m 30s · MARGIN N/A')
        }
      }
    },
  )

  it.each(['make_schema_change_safely', 'recover_deleted_order'] as const)(
    'keeps independent %s timeout floors on the board without a winner',
    (round_id) => {
      const floor = { ms: 90_001, state: 'failed' as const, lower_bound: true, timed_out: true, reason: null }
      for (const sealing_event of ['run_finished', 'towel_finished']) {
        const bout = receipt({
          round_id, sealing_event, outcome: 'stopped_short', margin_ms: null, remembered_result: null,
          lakebase: floor, opponent_lane: { ...floor, ms: 90_013 },
        })
        expect(boutView(bout).contract).toMatchObject({
          formalWinner: null, marginMs: null, shareable: false, evidence: { laneShape: 'both_lower_bounds' },
        })
        expect(summariseRounds([bout])[ROUND_ORDER.indexOf(round_id)]).toMatchObject({
          status: 'no_result', lakebaseMs: 90_001, opponentMs: 90_013,
          lakebaseIsLowerBound: true, opponentIsLowerBound: true, marginMs: null,
        })
      }
    },
  )

  it.each(['wake_idle_app', 'make_schema_change_safely', 'recover_deleted_order'] as const)(
    '%s uses the strict five-millisecond rule on legacy clock pairs',
    (round_id) => {
      for (const gap of [-5, -4.99, 0, 4.99, 5]) {
        const tied = Math.abs(gap) < 5
        const bout = receipt({
          round_id, remembered_result: null, margin_ms: gap,
          opponent_lane: { ...receipt().opponent_lane, ms: 2400 + gap },
        })
        expect(boutView(bout).contract).toMatchObject({
          formalWinner: tied ? 'tie' : gap > 0 ? 'lakebase' : 'competitor',
          marginMs: tied ? null : 5, resultStatus: 'declared_comparison',
        })
      }
    },
  )

  it('retains the declared ruling at a late towel, but not on a failed pair', () => {
    const bout = receipt({
      round_id: 'recover_deleted_order', sealing_event: 'towel_finished',
      comparison_kind: 'measured', winner_lane_id: 'lakebase',
      remembered_result: 'Toweled after both exact lane proofs verified · Normal result retained',
    })
    expect(summariseRounds([bout])[2]).toMatchObject({
      status: 'lakebase_faster', marginMs: 11_670, towelThrown: true, stoppedShort: false,
    })
    const tie = receipt({
      ...bout, comparison_kind: 'tie', winner_lane_id: null, margin_ms: null,
      opponent_lane: { ...bout.opponent_lane, ms: 2403 },
    })
    expect(summariseRounds([tie])[2]).toMatchObject({ status: 'tie', marginMs: null })
    expect(tally([tie])).toMatchObject({ declared: 1, stoppedShort: 0 })
    for (const pair of [bout, tie]) {
      const failed = { ...pair, sealing_event: 'session_failed', outcome: 'stopped_short' as const }
      expect(boutView(failed).contract).toMatchObject({ formalWinner: null, marginMs: null, shareable: false })
    }
  })

  it('does not revive a refused comparison from two exact clocks', () => {
    expect(boutView(receipt({ outcome: 'stopped_short', margin_ms: null })).contract).toMatchObject({
      formalWinner: null, marginMs: null, shareable: false, resultStatus: 'comparison_incomplete',
    })
  })

  it('reads a Round 2 lane stopped at its bound as a declared Lakebase win over a floor', () => {
    // Ryan's rule (2026-10-03): a lane still running at its bound from the bell loses to
    // the lane that finished, so the server declares the bout and keeps no margin.
    const stoppage = receipt({
      round_id: 'make_schema_change_safely',
      round_title: 'MAKE A SCHEMA CHANGE SAFELY',
      lakebase: { ms: 7120.0, state: 'verified', lower_bound: false, reason: null },
      opponent_lane: {
        ms: 720004.0,
        state: 'failed',
        lower_bound: true,
        reason: 'Still running at its bound from the bell · stopped there',
      },
      margin_ms: null,
      remembered_result: 'LAKEBASE WINS · MARGIN IS A LOWER BOUND',
    })
    const view = boutView(stoppage)

    expect(view.kind).toBe('bounded')
    expect(view.opponentIsLowerBound).toBe(true)
    expect(view.marginMs).toBeNull()
    expect(view.scoreable).toBe(true)
    expect(summariseRounds([stoppage])[ROUND_ORDER.indexOf('make_schema_change_safely')].status)
      .toBe('lakebase_finished')
  })

  it('never lets a server-sent margin survive an unverified lane', () => {
    // Defence in depth. If the server ever regresses and sends a margin next to a
    // failed lane, the page must still not print it as measured.
    const view = boutView(
      receipt({
        opponent_lane: { ms: 845602.45, state: 'failed', lower_bound: true, reason: 'timed out' },
        margin_ms: 830292.45,
      }),
    )

    expect(view.kind).toBe('bounded')
    expect(view.marginMs).toBeNull()
  })

  it('reads a lane that was never launched as a capability result, not a timing', () => {
    const view = boutView(
      receipt({
        round_id: 'put_model_score_in_app',
        opponent_lane: {
          ms: null,
          state: 'not_supported',
          lower_bound: false,
          reason: 'AWS lane not timed for this Managed Sync proof',
        },
        margin_ms: null,
        start_skew_ms: null,
      }),
    )

    expect(view.kind).toBe('capability')
    expect(view.opponentIsLowerBound).toBe(false)
    expect(view.marginMs).toBeNull()
    // Null is meaningful here: there was no simultaneous start, not a zero one.
    expect(view.startSkewMs).toBeNull()
  })

  it('reads Round 4 receipts the way the server declared them', () => {
    const roundFour = (overrides: Partial<BoutReceipt>) => receipt({
      round_id: 'put_model_score_in_app',
      round_title: 'PUT A MODEL SCORE IN THE APP',
      lakebase: { ms: 31_500, state: 'verified', lower_bound: false, reason: null },
      opponent_lane: { ms: 77_800, state: 'verified', lower_bound: false, reason: null },
      margin_ms: 46_300,
      start_skew_ms: null,
      remembered_result: 'LAKEBASE WINS · MARGIN 46.3s',
      ...overrides,
    })

    // Both lanes read the row: a measured race, with the server's margin.
    const timed = boutView(roundFour({}))
    expect(timed.kind).toBe('timed')
    expect(timed.marginMs).toBe(46_300)

    // The AWS lane ran out its whole bound. The receipt keeps it as failed with no
    // time, and the declared outcome is what says it was a stoppage: a floor, never a margin.
    const stoppage = roundFour({
      opponent_lane: { ms: null, state: 'failed', lower_bound: false, reason: 'Did not deliver the row within its bound' },
      margin_ms: null,
    })
    const bounded = boutView(stoppage)
    expect(bounded.kind).toBe('bounded')
    expect(bounded.contract.resultStatus).toBe('adjudicated_stoppage')
    expect(bounded.marginMs).toBeNull()
    expect(summariseRounds([stoppage])[ROUND_ORDER.indexOf('put_model_score_in_app')].status).toBe('lakebase_finished')

    // Since 2026-10-03 the receipt carries the bound the lane ran out as its floor.
    const floored = roundFour({
      opponent_lane: { ms: 420_000, state: 'failed', lower_bound: true, reason: 'Did not deliver the row within its bound' },
      margin_ms: null,
      remembered_result: 'LAKEBASE WINS · MARGIN IS A LOWER BOUND',
    })
    const flooredView = boutView(floored)
    expect(flooredView.kind).toBe('bounded')
    expect(flooredView.opponentIsLowerBound).toBe(true)
    expect(flooredView.contract.resultStatus).toBe('adjudicated_stoppage')
    expect(flooredView.marginMs).toBeNull()
    expect(summariseRounds([floored])[ROUND_ORDER.indexOf('put_model_score_in_app')].status).toBe('lakebase_finished')

    // The AWS lane errored. The server declared nothing, so neither does the recap,
    // and it is not the old score-identity guardrail either.
    const errored = boutView(roundFour({
      outcome: 'stopped_short',
      opponent_lane: { ms: null, state: 'failed', lower_bound: false, reason: 'Could not be measured' },
      margin_ms: null,
      remembered_result: null,
    }))
    expect(errored.kind).toBe('unproven')
    expect(errored.contract.formalWinner).toBeNull()
    expect(errored.contract.resultStatus).toBe('comparison_incomplete')
  })

  it('reads Round 6 receipts the way the server declared them, as Round 4’s', () => {
    const roundSix = (overrides: Partial<BoutReceipt>) => receipt({
      round_id: 'analyze_live_orders_without_slowing_checkout',
      round_title: 'ANALYZE LIVE ORDERS',
      lakebase: { ms: 11_520, state: 'verified', lower_bound: false, reason: null },
      opponent_lane: { ms: 74_100, state: 'verified', lower_bound: false, reason: null },
      margin_ms: 62_580,
      start_skew_ms: null,
      remembered_result: 'LAKEBASE WINS · MARGIN 62.6s',
      ...overrides,
    })
    const roundSixIndex = ROUND_ORDER.indexOf('analyze_live_orders_without_slowing_checkout')

    // Both lanes read the order: a measured race, with the server's margin.
    const timed = boutView(roundSix({}))
    expect(timed.kind).toBe('timed')
    expect(timed.marginMs).toBe(62_580)
    expect(summariseRounds([roundSix({})])[roundSixIndex].status).toBe('lakebase_faster')

    // The AWS lane ran out its whole bound: a declared stoppage, a floor, never a margin.
    const stoppage = roundSix({
      opponent_lane: { ms: null, state: 'failed', lower_bound: false, reason: 'Did not deliver the order within its bound' },
      margin_ms: null,
      remembered_result: 'LAKEBASE WINS · MARGIN IS A LOWER BOUND',
    })
    expect(boutView(stoppage).kind).toBe('bounded')
    expect(boutView(stoppage).contract.resultStatus).toBe('adjudicated_stoppage')
    expect(summariseRounds([stoppage])[roundSixIndex].status).toBe('lakebase_finished')

    // Since 2026-10-03 the receipt carries the bound the lane ran out as its floor.
    const floored = roundSix({
      opponent_lane: { ms: 420_000, state: 'failed', lower_bound: true, reason: 'Did not deliver the order within its bound' },
      margin_ms: null,
      remembered_result: 'LAKEBASE WINS · MARGIN IS A LOWER BOUND',
    })
    expect(boutView(floored).kind).toBe('bounded')
    expect(boutView(floored).opponentIsLowerBound).toBe(true)
    expect(boutView(floored).marginMs).toBeNull()
    expect(summariseRounds([floored])[roundSixIndex].status).toBe('lakebase_finished')

    // The AWS lane errored. That is no result, and not v1's checkout-guardrail failure.
    const errored = boutView(roundSix({
      outcome: 'stopped_short',
      opponent_lane: { ms: null, state: 'failed', lower_bound: false, reason: 'Could not be measured' },
      margin_ms: null,
      remembered_result: null,
    }))
    expect(errored.kind).toBe('unproven')
    expect(errored.contract.formalWinner).toBeNull()
    expect(errored.contract.resultStatus).toBe('comparison_incomplete')

    // An installation without the AWS lane, and a v1 receipt before there was one, both
    // read as Lakebase uncontested, with the lane named as not installed.
    const alone = roundSix({
      opponent_lane: { ms: null, state: 'not_supported', lower_bound: false, reason: 'AWS lane not installed' },
      margin_ms: null,
      remembered_result: 'LAKEBASE 11.5s · AWS LANE NOT INSTALLED',
    })
    expect(boutView(alone).kind).toBe('capability')
    const aloneRow = summariseRounds([alone])[roundSixIndex]
    expect(aloneRow.status).toBe('uncontested')
    expect(verdictFor(aloneRow, 'read').laneNote).toBe('BLUE CORNER · AWS LANE NOT INSTALLED')
  })

  it('reads a raced round the server called a tie as a tie, whatever the two clocks say', () => {
    // Rounds 4 and 6 decide by the verifiers' evidence rule: two arrivals that overlap
    // within the reads are a tie even when one clock reads lower. The receipt keeps a
    // margin either way, so the server's own line is what says it was a tie.
    for (const roundId of ['put_model_score_in_app', 'analyze_live_orders_without_slowing_checkout'] as const) {
      const tie = receipt({
        round_id: roundId,
        lakebase: { ms: 11_520, state: 'verified', lower_bound: false, reason: null },
        opponent_lane: { ms: 11_900, state: 'verified', lower_bound: false, reason: null },
        margin_ms: 380,
        remembered_result: 'TIE · WITHIN MEASUREMENT RESOLUTION',
      })
      const view = boutView(tie)
      expect(view.contract.formalWinner).toBe('tie')
      expect(view.marginMs).toBeNull()
      expect(summariseRounds([tie])[ROUND_ORDER.indexOf(roundId)].status).toBe('tie')
    }
    // Rounds 1-3 keep reading their clocks: their own verdict is the clocks.
    const roundOne = boutView(receipt({ remembered_result: 'TIE · SOMETHING' }))
    expect(roundOne.contract.formalWinner).toBe('lakebase')
  })

  it('names an uncontested round’s empty corner in the words that are true of it', () => {
    const uncontested = (roundId: BoutReceipt['round_id']) => summariseRounds([receipt({
      round_id: roundId,
      opponent_lane: { ms: null, state: 'not_supported', lower_bound: false, reason: null },
      margin_ms: null,
      start_skew_ms: null,
    })])[ROUND_ORDER.indexOf(roundId)]
    // Round 1 against RDS has no native path to time; Rounds 4 and 6 race AWS wherever
    // their lane is installed, so theirs was not installed here.
    expect(verdictFor(uncontested('wake_idle_app'), 'read').laneNote).toBe(
      'BLUE CORNER · NO EQUIVALENT NATIVE PATH',
    )
    expect(verdictFor(uncontested('put_model_score_in_app'), 'read').laneNote).toBe(
      'BLUE CORNER · AWS LANE NOT INSTALLED',
    )
    expect(verdictFor(uncontested('analyze_live_orders_without_slowing_checkout'), 'read').laneNote).toBe(
      'BLUE CORNER · AWS LANE NOT INSTALLED',
    )
  })

  it('keeps our own unverified lane visible rather than hiding it', () => {
    const view = boutView(
      receipt({
        outcome: 'stopped_short',
        lakebase: { ms: 4210.0, state: 'failed', lower_bound: true, reason: 'Transaction did not verify' },
        margin_ms: null,
      }),
    )

    expect(view.kind).toBe('unproven')
    expect(view.marginMs).toBeNull()
    expect(view.scoreable).toBe(true)
  })

  it('keeps a thrown towel on the board with both lanes as floors', () => {
    // A towel censors both lanes into lower bounds. Reading only a verified time
    // would drop the bout entirely, which is the outcome the project is proudest
    // of admitting.
    const view = boutView(
      receipt({
        outcome: 'stopped_short',
        sealing_event: 'towel_finished',
        lakebase: { ms: 2110.0, state: 'incomplete', lower_bound: true, reason: 'Stopped' },
        opponent_lane: { ms: 2140.0, state: 'incomplete', lower_bound: true, reason: 'Stopped' },
        margin_ms: null,
        remembered_result: null,
      }),
    )

    expect(view.scoreable).toBe(true)
    expect(view.kind).toBe('unproven')
    expect(view.lakebaseIsLowerBound).toBe(true)
    expect(view.opponentIsLowerBound).toBe(true)
    // Two floors 30ms apart are not a 30ms margin.
    expect(view.marginMs).toBeNull()
  })

  it('marks an attempt that measured nothing as unscoreable', () => {
    const view = boutView(
      receipt({
        outcome: 'stopped_short',
        has_measurements: false,
        lakebase: { ms: null, state: 'failed', lower_bound: false, reason: 'Sealed start state not verified' },
        opponent_lane: { ms: null, state: 'failed', lower_bound: false, reason: null },
        margin_ms: null,
      }),
    )

    expect(view.scoreable).toBe(false)
  })

  it('survives an unparseable timestamp without producing NaN', () => {
    expect(boutView(receipt({ sealed_at: 'not a date' })).sealedAt).toBe(0)
  })
})

describe('groupByRound', () => {
  it('keeps all six rounds so the arc still reads with a partial session', () => {
    const groups = groupByRound([receipt()])

    expect(groups).toHaveLength(6)
    expect(groups.map((group) => group.roundId)).toEqual([...ROUND_ORDER])
    expect(groups[0].unrun).toBe(false)
    expect(groups[0].bouts).toHaveLength(1)
    // The five rounds not run are present and legibly empty, not missing.
    expect(groups.slice(1).every((group) => group.unrun)).toBe(true)
    expect(groups.slice(1).every((group) => group.bouts.length === 0)).toBe(true)
    // An unrun round still carries a title, so the row is not blank.
    expect(groups[1].roundTitle).toBe('MAKE THIS SCHEMA CHANGE SAFELY')
    expect(groups[1].roundNumber).toBe('02')
  })

  it('gives one row per bout when a round ran against two opponents', () => {
    // Today's session really did this: Round 1 against Aurora and against RDS.
    const groups = groupByRound([
      receipt({ receipt: 'AAAAAAAA', opponent_id: 'aurora_serverless_v2' }),
      receipt({
        receipt: '1847A71A',
        opponent: 'RDS PostgreSQL',
        opponent_id: 'rds_postgres',
        outcome: 'stopped_short',
        opponent_lane: {
          ms: null,
          state: 'not_supported',
          lower_bound: false,
          reason: 'No automatic connection-triggered wake.',
        },
        margin_ms: null,
        start_skew_ms: null,
        sealed_at: '2026-08-15T20:02:00.000Z',
      }),
    ])

    // Neither result is discarded and neither is merged into an invented average.
    expect(groups[0].bouts.map((bout) => bout.receipt.receipt)).toEqual([
      'AAAAAAAA',
      '1847A71A',
    ])
    expect(groups[0].bouts.map((bout) => bout.kind)).toEqual(['timed', 'capability'])
  })

  it('orders a re-run of the same round oldest first', () => {
    const groups = groupByRound([
      receipt({ receipt: 'NEWEST', sealed_at: '2026-08-15T21:00:00.000Z' }),
      receipt({ receipt: 'OLDEST', sealed_at: '2026-08-15T19:00:00.000Z' }),
      receipt({ receipt: 'MIDDLE', sealed_at: '2026-08-15T20:00:00.000Z' }),
    ])

    // A failed attempt followed by a success is a more honest story than only the
    // success, so both are kept and the newest reads as the last row.
    expect(groups[0].bouts.map((bout) => bout.receipt.receipt)).toEqual([
      'OLDEST',
      'MIDDLE',
      'NEWEST',
    ])
  })

  it('renders six empty rows for a session that has run nothing', () => {
    const groups = groupByRound([])

    expect(groups).toHaveLength(6)
    expect(groups.every((group) => group.unrun)).toBe(true)
    expect(groups.every((group) => group.roundTitle.length > 0)).toBe(true)
  })

  it.each(['run_finished', 'session_failed', 'towel_finished'])(
    'uses an unmeasured %s for the latest attempt without erasing scored history',
    (sealing_event) => {
      const prior = receipt({ round_id: 'recover_deleted_order' })
      const towel = sealing_event === 'towel_finished'
      const lane = { ms: null, state: towel ? 'incomplete' : 'failed', lower_bound: false, reason: null } as const
      const stopped = receipt({
        round_id: prior.round_id, receipt: 'STOPPED', sealing_event, outcome: 'stopped_short',
        has_measurements: false, lakebase: lane, opponent_lane: lane, margin_ms: null,
        remembered_result: null, sealed_at: '2026-08-15T20:00:00Z',
      })
      const pending = { ...stopped, outcome: 'pending' as const, sealed_at: '2026-08-15T21:00:00Z' }
      const history = [pending, stopped, prior]
      const group = groupByRound(history)[2]
      expect(group.bouts.map((view) => view.receipt)).toEqual([prior])
      expect(group.abandonedOnRecord).toBe(1)
      expect(tally(history).boutsRun).toBe(1)
      expect(summariseRounds(history)[2]).toMatchObject({
        status: 'abandoned', lakebaseMs: null, opponentMs: null, marginMs: null,
        boutsOnRecord: 1, towelThrown: towel, sealedAt: Date.parse(stopped.sealed_at),
      })
      expect(summariseRounds([prior, pending])[2].status).toBe('lakebase_faster')
      expect(summariseRounds([pending])[2].status).toBe('unrun')
      expect(summariseRounds(history, { roundId: prior.round_id, running: true })[2].status).toBe('running')
    },
  )

  it('never counts a pending attempt as an abandonment', () => {
    const groups = groupByRound([receipt({ has_measurements: false, outcome: 'pending' })])
    expect(groups[0]).toMatchObject({ unrun: true, abandonedOnRecord: 0, latestAttempt: null })
  })
})

describe('headlineBout', () => {
  it('has nothing to show for a round that was not run', () => {
    expect(headlineBout([])).toBeNull()
  })

  it('returns the only bout when a round ran once', () => {
    const groups = groupByRound([receipt()])
    expect(headlineBout(groups[0].bouts)?.receipt.receipt).toBe('61316D86')
  })

  it('prefers a bout that carries a real margin over a more recent one', () => {
    const groups = groupByRound([
      receipt({ receipt: 'TIMED', sealed_at: '2026-08-15T19:00:00.000Z' }),
      receipt({
        receipt: 'CAPABILITY',
        sealed_at: '2026-08-15T21:00:00.000Z',
        opponent_lane: { ms: null, state: 'not_supported', lower_bound: false, reason: 'no lane' },
        margin_ms: null,
        start_skew_ms: null,
      }),
    ])

    expect(headlineBout(groups[0].bouts)?.receipt.receipt).toBe('TIMED')
  })

  it('falls back to the most recent when no bout carries a margin', () => {
    const groups = groupByRound([
      receipt({
        receipt: 'EARLIER',
        sealed_at: '2026-08-15T19:00:00.000Z',
        opponent_lane: { ms: 900.0, state: 'failed', lower_bound: true, reason: 'timed out' },
        margin_ms: null,
      }),
      receipt({
        receipt: 'LATER',
        sealed_at: '2026-08-15T21:00:00.000Z',
        opponent_lane: { ms: 900.0, state: 'failed', lower_bound: true, reason: 'timed out' },
        margin_ms: null,
      }),
    ])

    expect(headlineBout(groups[0].bouts)?.receipt.receipt).toBe('LATER')
  })
})

describe('tally', () => {
  it('reports an empty session without poisoning the fairness line', () => {
    const summary = tally([])

    expect(summary.empty).toBe(true)
    expect(summary.boutsRun).toBe(0)
    expect(summary.roundsRun).toBe(0)
    expect(summary.roundsDeclared).toBe(0)
    expect(summary.roundsTotal).toBe(6)
    // The bug this pins: Math.max() over an empty list returns -Infinity, which
    // would render as "WORST START GAP -InfinityMS".
    expect(summary.worstSkewMs).toBeNull()
    expect(Number.isFinite(summary.worstSkewMs as number)).toBe(false)
    expect(summary.boutsWithoutSharedStart).toBe(0)
  })

  it('counts a single bout as a legitimate one-round session', () => {
    const summary = tally([receipt()])

    expect(summary.empty).toBe(false)
    expect(summary.boutsRun).toBe(1)
    expect(summary.roundsRun).toBe(1)
    expect(summary.declared).toBe(1)
    expect(summary.roundsDeclared).toBe(1)
    expect(summary.worstSkewMs).toBe(0.252)
  })

  it('counts bouts and rounds separately when a round ran twice', () => {
    const summary = tally([
      receipt({ receipt: 'A', start_skew_ms: 0.252 }),
      receipt({ receipt: 'B', start_skew_ms: 0.741, sealed_at: '2026-08-15T20:00:00.000Z' }),
    ])

    // Two bouts, one round. Reporting "2 of 6 rounds" here would be a miscount.
    expect(summary.boutsRun).toBe(2)
    expect(summary.roundsRun).toBe(1)
    expect(summary.roundsDeclared).toBe(1)
    expect(summary.worstSkewMs).toBe(0.741)
  })

  it('reports the worst skew across only the bouts that had a shared start', () => {
    const summary = tally([
      receipt({ receipt: 'TIMED', start_skew_ms: 0.318 }),
      receipt({
        receipt: 'CAPABILITY',
        round_id: 'put_model_score_in_app',
        opponent_lane: { ms: null, state: 'not_supported', lower_bound: false, reason: 'no lane' },
        margin_ms: null,
        start_skew_ms: null,
      }),
    ])

    expect(summary.worstSkewMs).toBe(0.318)
    expect(summary.boutsWithoutSharedStart).toBe(1)
    expect(summary.roundsRun).toBe(2)
  })

  it('ignores a start gap reported for a lane that never started', () => {
    // Observed from the harness: a bout against an ineligible opponent came back
    // with launch_skew_ms 0.0 and no opponent timing. Averaging that in would
    // advertise a perfect simultaneous start that never happened.
    const summary = tally([
      receipt({ receipt: 'TIMED', start_skew_ms: 0.318 }),
      receipt({
        receipt: 'NEVER_STARTED',
        round_id: 'make_schema_change_safely',
        start_skew_ms: 0.0,
        opponent_lane: {
          ms: null,
          state: 'not_supported',
          lower_bound: false,
          reason: 'No automatic connection-triggered wake.',
        },
        margin_ms: null,
      }),
    ])

    expect(summary.worstSkewMs).toBe(0.318)
    expect(summary.boutsWithoutSharedStart).toBe(1)
  })

  it('reports a null worst skew when no bout had a shared start at all', () => {
    const summary = tally([
      receipt({
        opponent_lane: { ms: null, state: 'not_supported', lower_bound: false, reason: 'no lane' },
        margin_ms: null,
        start_skew_ms: null,
      }),
    ])

    expect(summary.empty).toBe(false)
    expect(summary.worstSkewMs).toBeNull()
    expect(summary.boutsWithoutSharedStart).toBe(1)
  })

  it('separates declared from stopped short', () => {
    const summary = tally([
      receipt({ receipt: 'DECLARED' }),
      receipt({
        receipt: 'STOPPED',
        round_id: 'recover_deleted_order',
        outcome: 'stopped_short',
        opponent_lane: { ms: 310842.36, state: 'failed', lower_bound: true, reason: 'not verified' },
        margin_ms: null,
        remembered_result: null,
      }),
    ])

    expect(summary.declared).toBe(1)
    expect(summary.stoppedShort).toBe(1)
    expect(summary.roundsRun).toBe(2)
    // A stopped-short round is not a declared one, so the numerator stays honest.
    expect(summary.roundsDeclared).toBe(1)
  })

  it('excludes attempts that measured nothing from every count', () => {
    const summary = tally([receipt({ has_measurements: false, outcome: 'pending' })])

    expect(summary.empty).toBe(true)
    expect(summary.boutsRun).toBe(0)
  })
})

describe('canShare', () => {
  it('withholds the share action for an empty session', () => {
    expect(canShare(tally([]))).toBe(false)
  })

  it('withholds it for a thin session that would share badly', () => {
    // A legitimate page, but a card with four of six cells empty.
    const thin = tally([
      receipt({ receipt: 'A' }),
      receipt({ receipt: 'B', round_id: 'make_schema_change_safely' }),
    ])

    expect(thin.roundsDeclared).toBe(2)
    expect(canShare(thin)).toBe(false)
  })

  it('offers it once enough rounds have been declared', () => {
    const enough = tally(
      ROUND_ORDER.slice(0, SHARE_THRESHOLD_ROUNDS).map((round_id, index) =>
        receipt({ receipt: `R${index}`, round_id }),
      ),
    )

    expect(canShare(enough)).toBe(true)
  })
})

describe('roundNumber', () => {
  it('numbers every round in the catalog and refuses to guess at an unknown one', () => {
    expect(ROUND_ORDER.map(roundNumber)).toEqual(['01', '02', '03', '04', '05', '06'])
    // @ts-expect-error deliberately off-catalog: a future round id must not render as "01".
    expect(roundNumber('a_round_that_does_not_exist')).toBe('--')
  })
})
