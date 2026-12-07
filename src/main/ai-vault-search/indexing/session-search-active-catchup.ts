import { withDeferredActiveOrcaJournalTurns } from '../../ai-vault/scanners/orca-journal/session-scanner-orca-journal-sources'
import type { SessionSearchClock } from './session-search-clock'
import type { SessionSearchReconcileOptions } from './session-search-indexer-options'
import {
  runSessionSearchPass,
  type SessionSearchPassArgs,
  type SessionSearchPassResult
} from './session-search-pass'

/** Track interactive active-turn catch-up across passes and outOfTime drain continuations. */
export class SessionSearchActiveCatchup {
  private inFlight: { full: boolean; includeActive: boolean } | null = null
  private includeActiveNext = false
  hasDeferredActiveSessions = false
  hasUnfinishedCatchup = false

  constructor(
    private readonly clock: SessionSearchClock,
    private readonly passDeadlineMs: number
  ) {}

  get isPassing(): boolean {
    return this.inFlight !== null
  }

  prepareReconcile(
    options: SessionSearchReconcileOptions,
    closed: boolean,
    started: boolean
  ): boolean {
    if (closed) {
      throw new Error('SessionSearchIndexer.reconcile: the indexer is closed')
    }
    if (!started) {
      throw new Error('SessionSearchIndexer.reconcile: start() first')
    }
    const includeActive = options.includeActive ?? true
    if (
      options.joinInFlightFull &&
      options.full === true &&
      this.inFlight?.full &&
      (!includeActive || this.inFlight.includeActive)
    ) {
      return true
    }
    this.includeActiveNext ||= includeActive
    return false
  }

  beginPass(full: boolean): boolean {
    const includeActive = this.includeActiveNext
    this.includeActiveNext = false
    this.inFlight = { full, includeActive }
    this.hasUnfinishedCatchup = true
    return includeActive
  }

  async runPass(
    includeActive: boolean,
    args: Omit<SessionSearchPassArgs, 'readDeadline'>
  ): Promise<SessionSearchPassResult> {
    const { result, deferredActive } = await withDeferredActiveOrcaJournalTurns(
      { nowMs: this.clock.now(), defer: !includeActive, store: args.store },
      () =>
        runSessionSearchPass({
          ...args,
          readDeadline: () => {
            const startedAt = this.clock.now()
            return () => this.clock.now() - startedAt >= this.passDeadlineMs
          }
        })
    )
    if (result.completed) {
      this.hasDeferredActiveSessions =
        deferredActive || (this.hasDeferredActiveSessions && result.outOfTime)
      if (result.outOfTime && includeActive) {
        this.includeActiveNext = true
      }
      this.hasUnfinishedCatchup = result.outOfTime
    }
    return result
  }

  retryPass(includeActive: boolean): void {
    this.includeActiveNext ||= includeActive
    this.hasUnfinishedCatchup = true
  }

  async catchUp(
    reconcile: () => Promise<void>,
    store: { flush(): Promise<void> }
  ): Promise<boolean> {
    await reconcile()
    await store.flush()
    return !this.hasUnfinishedCatchup
  }

  endPass(): void {
    this.inFlight = null
  }
}
