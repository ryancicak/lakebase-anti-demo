/**
 * The installation banner: whether the infrastructure the rounds run on is
 * still there, and -- only for a local AWS installation -- the recovery button.
 *
 * The whole screen turns on one distinction. "The account was read and the
 * resources are gone" is a fact to act on. "The account could not be read" is
 * an absence of knowledge that looks identical from a distance and means
 * something completely different. This project has three incidents from
 * conflating them, and here the expensive direction of that mistake is one
 * click from re-creating infrastructure that may already be running.
 *
 * The inversion worth stating before reading the code: a *real* sandbox sweep
 * produces `unverified`, not `verified_missing`, because the sweep deletes the
 * IAM users along with the databases and the account then cannot be read at
 * all. So the commonest real trigger for recovery is the one state that must
 * refuse to recover, and this screen's job there is to name the credential as
 * the thing to fix rather than offer a button that would spend money on a guess.
 */

import { useCallback, useEffect, useRef, useState } from 'react'

import { ApiError, api } from './api/client'
import type { InstallationCloudName, InstallationStatus, RecoveryAttempt } from './api/types'
import './installation.css'

/** How often the banner re-asks. Cheap: the server answers from its own cache. */
const POLL_MS = 15_000
/** While a recovery is running, progress is worth more than politeness. */
const ATTEMPT_POLL_MS = 4_000

/**
 * The words that name the installation's cloud, one entry per cloud. The server says
 * which (`status.cloud`); a server from before the field is the AWS edition.
 */
interface CloudWords {
  /** "AWS account", as in "The AWS account was read". */
  account: string
  /** The banner's title when the sealed resources are gone. */
  gone: string
  /** The engines the rounds connect to. */
  engines: string
  /** How the operator refreshes what this app reads the account with. */
  refresh: string
  /** What a sweep deletes along with the databases, so the read fails rather than finds an absence. */
  principals: string
}

const CLOUD_WORDS: Record<InstallationCloudName, CloudWords> = {
  aws: {
    account: 'AWS account',
    gone: 'THE SEALED AWS INFRASTRUCTURE IS GONE',
    engines: 'Aurora or RDS',
    refresh: 'Refresh this installation’s AWS credentials; for an SSO session that is:\n\n    aws sso login\n',
    principals: 'the IAM users',
  },
  azure: {
    account: 'Azure subscription',
    gone: 'AZURE RESOURCES ARE MISSING',
    engines: 'Azure Database for PostgreSQL',
    refresh: 'Refresh this installation’s Azure sign-in; with the Azure CLI that is:\n\n    az login\n',
    principals: 'its identities',
  },
  gcp: {
    account: 'Google Cloud project',
    gone: 'GOOGLE CLOUD RESOURCES ARE MISSING',
    engines: 'AlloyDB',
    refresh: 'Refresh this installation’s Google sign-in; with the Google Cloud CLI that is:\n\n    gcloud auth login\n',
    principals: 'its service accounts',
  },
}

function cloudWords(status: InstallationStatus): CloudWords {
  return CLOUD_WORDS[status.cloud ?? 'aws']
}

function supportsAutomaticRecovery(status: InstallationStatus): boolean {
  // An older server can offer the AWS installer on Azure. Never show its terms or progress.
  return !status.deployed && (status.cloud ?? 'aws') === 'aws'
}

export interface BannerCopy {
  tone: 'gone' | 'blind' | 'unasked' | 'working'
  title: string
  /** The one sentence that must not be misread. */
  lede: string
  /** What to do instead, when there is nothing to press. */
  instead: string
  /**
   * True for the deployed app's operator note: one short line, in the demo's
   * own register, with `instead` folded behind a disclosure rather than spread
   * across the top third of the screen. See `bannerCopy`.
   */
  quiet?: boolean
}

/**
 * The four states as four different sentences.
 *
 * Pure, and exported, so the wording can be asserted without rendering: the
 * thing being protected is the words themselves, not the markup.
 *
 * Two audiences and two contexts, resolved here so the component below stays a
 * renderer:
 *
 * **A viewer gets nothing.** Not because the fault is unreal, but because none
 * of it is theirs: every remedy this surface names is a shell command on the
 * owner's machine, and this banner is fixed to the top of a screen a presenter
 * projects. The server has already emptied the prose; this is the second half
 * of the same decision. What a viewer actually needs -- which rounds can run
 * tonight -- is the round-select screen's answer, where it has always been.
 *
 * **The deployed operator gets it quietly.** Recovery is physically impossible
 * in the deployed app, so nothing here is one click from being acted on and
 * there is nothing to put in front of the title card. The diagnosis is not
 * deleted, it is folded: one line saying what was checked, and the server's own
 * words one click away.
 *
 * **A local operator is unchanged.** That is the machine that holds the
 * Terraform state, the only context where this advice can be followed, and the
 * path every bout to date has been run on.
 */
export function bannerCopy(status: InstallationStatus): BannerCopy | null {
  // `=== 'viewer'` and never `!== 'operator'`: an absent field is a server that
  // predates this distinction, and it must fall back to showing the panel.
  if (status.audience === 'viewer') return null
  const copy = presenceCopy(status)
  if (!copy || !status.deployed || copy.tone === 'working') return copy
  // The deployed app has no credentials to fix and no installer to run, so the
  // local advice below would send its reader to a shell that does not exist
  // here. It gets the physical reason instead, which is the server's own words.
  return {
    ...copy,
    title: 'BACKSTAGE · FOR THE OPERATOR',
    lede: inventoryLede(status),
    instead: status.recovery.refusal || copy.instead,
    quiet: true,
  }
}

/**
 * One line for the operator: what was checked, and where the audience's
 * question is answered.
 *
 * It reports this surface's own reading and stops. It deliberately does not say
 * which rounds can run -- that is `/api/catalog`'s verdict, rendered on the
 * round-select screen, and a second surface restating it is exactly how the two
 * come to disagree.
 */
function inventoryLede(status: InstallationStatus): string {
  const card = 'Which rounds can run tonight is decided on the round-select screen, not here.'
  switch (status.state) {
    case 'verified_missing':
      return `The ${cloudWords(status).account} was read and ${status.absent_resources} of `
        + `${status.sealed_resources} sealed resources are absent from it. ${card}`
    case 'unverified':
      return `This app could not read the ${cloudWords(status).account}, so it can say nothing either way `
        + `about the sealed infrastructure. ${card}`
    default:
      return `Nothing has read the ${cloudWords(status).account} in this process yet. ${card}`
  }
}

function presenceCopy(status: InstallationStatus): BannerCopy | null {
  const automatic = supportsAutomaticRecovery(status)
  const attempt = automatic ? status.attempt : null
  if (attempt && (attempt.phase === 'spawned' || attempt.phase === 'running')) {
    return {
      tone: 'working',
      title: 'RE-CREATING THE INFRASTRUCTURE',
      lede: attempt.detail,
      instead: 'Leave this open. It keeps polling, and it survives a reload.',
    }
  }
  switch (status.state) {
    case 'verified_missing':
      if (!automatic) {
        return {
          tone: 'gone',
          title: cloudWords(status).gone,
          lede: inventoryLede(status),
          instead: (status.recovery.code === 'manual_recovery' && status.recovery.refusal)
            || `Automatic recovery is unavailable here. Check the ${cloudWords(status).account} `
            + 'against the original installation manifest and Terraform state.',
        }
      }
      return {
        tone: 'gone',
        title: cloudWords(status).gone,
        lede:
          `The account was read and ${status.absent_resources} of `
          + `${status.sealed_resources} sealed resources are absent from it. `
          + `Every round that connects to ${cloudWords(status).engines} will fail until they are `
          + 're-created.',
        instead: status.recovery.offered
          ? 'Read what this would create, then confirm it below.'
          : status.recovery.refusal,
      }
    case 'unverified':
      return {
        tone: 'blind',
        title: 'THE ACCOUNT COULD NOT BE READ',
        // The sentence the whole feature exists for.
        lede:
          'This is NOT a report that anything is missing. '
          + `${status.reason || 'The sweep failed'}, so the `
          + `${status.sealed_resources} sealed resources are neither confirmed `
          + 'present nor confirmed gone.',
        instead:
          'Fix the read, not the infrastructure. '
          + cloudWords(status).refresh
          + '\n'
          + 'Automatic checks resume about 30 seconds after a failed read finishes. '
          + 'You can check again sooner without restarting.\n'
          + '\n'
          + 'One thing to know before reaching for a workaround: if this account has '
          + `automation that deletes idle resources, it deletes ${cloudWords(status).principals} as well `
          + 'as the databases, so a real reap also lands here rather than on a '
          + 'confirmed absence. Where such a sweep exists that makes this the '
          + 'likeliest way a genuine loss shows up — and it still is not proof of '
          + 'one. If the resources really are gone, the first sweep that succeeds '
          + (automatic ? 'will say so and the recovery control will appear.' : 'will say so. Recovery is manual.'),
      }
    case 'never_checked':
      return {
        tone: 'unasked',
        title: 'NOBODY HAS LOOKED YET',
        lede:
          'The account has not been read in this process, so nothing here knows '
          + 'whether the sealed resources exist. This is NOT a report that '
          + 'anything is missing, and it is NOT a report that anything is fine.',
        instead: 'Press “Check the account now”. It takes a few seconds.',
      }
    default:
      // Read, and everything is there. A healthy installation does not get a
      // banner over a demo that is being projected in front of customers.
      return null
  }
}

function Progress({ attempt }: { attempt: RecoveryAttempt }) {
  return (
    <div className="installation-progress">
      <p className="installation-phase" data-phase={attempt.phase}>
        {attempt.phase === 'succeeded' && 'The installer finished with exit 0.'}
        {attempt.phase === 'failed' && `The installer exited ${attempt.exit_code ?? '?'}.`}
        {attempt.phase === 'lost' && 'The installer is gone and never recorded an ending.'}
        {(attempt.phase === 'running' || attempt.phase === 'spawned') && 'Running…'}
      </p>
      <p className="installation-detail">{attempt.detail}</p>
      {attempt.log_tail.length > 0 && (
        <pre className="installation-log" aria-label="Recovery log">
          {attempt.log_tail.join('\n')}
        </pre>
      )}
    </div>
  )
}

/**
 * The confirmation. Two deliberate acts, not one click.
 *
 * The first press only reveals what would happen; the phrase that authorises
 * the spend is issued by the server, names the generation and states the daily
 * cost, and has to be typed. That is the same shape as
 * `cleanup --force-round6`, which makes an operator type the environment's own
 * token, and it is why this cannot be defaulted by a client that never showed
 * the operator either number.
 */
function Confirm({ status, onDone }: { status: InstallationStatus; onDone: () => void }) {
  const [open, setOpen] = useState(false)
  const [typed, setTyped] = useState('')
  const [pending, setPending] = useState(false)
  const [failure, setFailure] = useState<string | null>(null)
  const phrase = status.recovery.confirmation_phrase

  if (!open) {
    return (
      <button type="button" className="installation-reveal" onClick={() => setOpen(true)}>
        Show what recovery would do
      </button>
    )
  }

  return (
    <form
      className="installation-confirm"
      onSubmit={(event) => {
        event.preventDefault()
        if (typed.trim() !== phrase || pending) return
        setPending(true)
        setFailure(null)
        api.recoverInstallation(typed.trim())
          .then(onDone)
          .catch((cause: unknown) => {
            setFailure(cause instanceof ApiError
              ? cause.message
              : 'The recovery could not be started.')
          })
          .finally(() => setPending(false))
      }}
    >
      <p className="installation-plan">{status.recovery.plan}</p>
      <p className="installation-cost">
        Keeping this installation alive costs about ${status.recovery.usd_per_day} a day.
        <small>{status.recovery.usd_per_day_basis}</small>
      </p>
      <p className="installation-budget">
        {status.recovery.attempts_in_window} of {status.recovery.attempts_allowed} recoveries
        used in the last 24 hours. The limit is on disk, so restarting the server does not
        reset it.
      </p>
      <label htmlFor="installation-phrase">
        Type this exactly to confirm: <code>{phrase}</code>
      </label>
      <input
        id="installation-phrase"
        name="confirm"
        autoComplete="off"
        value={typed}
        onChange={(event) => setTyped(event.target.value)}
      />
      {failure && <p className="installation-failure" role="alert">{failure}</p>}
      <div className="installation-actions">
        <button type="button" onClick={() => { setOpen(false); setTyped('') }}>Cancel</button>
        <button type="submit" disabled={pending || typed.trim() !== phrase}>
          {pending ? 'Starting…' : 'Re-create the infrastructure'}
        </button>
      </div>
    </form>
  )
}

export function InstallationBanner() {
  const [status, setStatus] = useState<InstallationStatus | null>(null)
  const [checking, setChecking] = useState(false)
  const [readFailure, setReadFailure] = useState<string | null>(null)
  const mounted = useRef(true)

  const read = useCallback((recheck: boolean) => {
    if (recheck) setChecking(true)
    return api.installation(recheck)
      .then((next) => {
        if (!mounted.current) return
        setStatus(next)
        setReadFailure(null)
      })
      .catch((cause: unknown) => {
        if (!mounted.current) return
        // A banner that cannot read its own endpoint says so. It must not fall
        // back to silence, which would read as "everything is fine".
        setReadFailure(cause instanceof ApiError
          ? cause.message
          : 'The installation status could not be read.')
      })
      .finally(() => { if (mounted.current) setChecking(false) })
  }, [])

  useEffect(() => {
    mounted.current = true
    queueMicrotask(() => { if (mounted.current) void read(false) })
    return () => { mounted.current = false }
  }, [read])

  const automatic = status && supportsAutomaticRecovery(status)
  const attempt = automatic ? status.attempt : null
  const running = attempt?.phase === 'spawned' || attempt?.phase === 'running'

  useEffect(() => {
    const timer = window.setInterval(() => { void read(false) }, running ? ATTEMPT_POLL_MS : POLL_MS)
    return () => window.clearInterval(timer)
  }, [read, running])

  if (readFailure) {
    // Except to a viewer, who is shown no diagnosis in any state: silence is all
    // a viewer ever reads here, so it asserts nothing, while a failed poll would
    // put a yellow "502 Bad Gateway" over the projected screen until the next one.
    if (status?.audience === 'viewer') return null
    return (
      <aside className="installation-banner" data-tone="blind" role="status">
        <h2>THE INSTALLATION STATUS COULD NOT BE READ</h2>
        <p>{readFailure}</p>
      </aside>
    )
  }
  if (!status) return null
  const copy = bannerCopy(status)
  if (!copy) return null

  // Everything below the lede, as one piece, so the quiet variant folds exactly
  // the same content rather than a shortened copy of it that could drift.
  const diagnosis = (
    <>
      <p className="installation-instead">{copy.instead}</p>

      {status.transitional_recovery && (automatic || !status.recovery.offered) && (
        <p className="installation-transitional">{status.transitional_recovery}</p>
      )}
      {status.mutation_in_progress && (
        <p className="installation-holder">{status.mutation_holder}</p>
      )}

      {attempt && <Progress attempt={attempt} />}

      <div className="installation-controls">
        <button type="button" onClick={() => { void read(true) }} disabled={checking}>
          {checking ? 'Reading the account…' : 'Check the account now'}
        </button>
        {/* `running` is checked here as well as on the server. The server's
            single-flight guard is the real one; this stops the control being
            drawn at all while an installer is in flight, so nobody presses a
            button whose only outcome would be a refusal and a corpse in the log. */}
        {automatic && status.state === 'verified_missing' && status.recovery.offered && !running && (
          <Confirm status={status} onDone={() => { void read(false) }} />
        )}
      </div>

      {status.checked && (
        <p className="installation-age">
          Read {status.checked_seconds_ago}s ago.
          {status.deployed && ' This is the deployed app: it can report, and nothing else.'}
        </p>
      )}
    </>
  )

  return (
    <aside
      className="installation-banner"
      data-tone={copy.tone}
      data-quiet={copy.quiet ? 'true' : undefined}
      data-state={status.state}
      role="status"
    >
      <h2>{copy.title}</h2>
      <p className="installation-lede">{copy.lede}</p>
      {copy.quiet ? (
        <details className="installation-diagnosis">
          <summary>Show the operator diagnosis</summary>
          {diagnosis}
        </details>
      ) : diagnosis}
    </aside>
  )
}
