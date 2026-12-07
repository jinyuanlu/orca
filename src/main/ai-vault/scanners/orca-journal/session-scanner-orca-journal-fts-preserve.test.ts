import '../../../ai-vault-search/worker/session-search-worker.test-fixture'
import { createRequire } from 'node:module'
import { chmod, mkdtemp, rm } from 'node:fs/promises'
import { tmpdir } from 'node:os'
import { join, resolve } from 'node:path'
import { afterAll, afterEach, beforeEach, describe, expect, it, vi } from 'vitest'
import { spawnWorkerThread } from '../../../worker-threads/worker-thread-spawn'
import type * as OrcaJournalWorker from './session-scanner-orca-journal-worker'

const workerClientHolder = vi.hoisted(
  (): { current: OrcaJournalWorker.OrcaJournalSqliteWorkerClient | null } => ({ current: null })
)

vi.mock('./session-scanner-orca-journal-worker', async (importOriginal) => {
  const actual = await importOriginal<typeof OrcaJournalWorker>()
  const require = createRequire(import.meta.url)
  const loader = require.resolve('tsx/cjs')
  const entry = resolve('src/main/foreign-sqlite-readers/foreign-sqlite-reader-entry.ts')
  const client = () => {
    workerClientHolder.current ??= new actual.OrcaJournalSqliteWorkerClient({
      workerFactory: () =>
        spawnWorkerThread(`require(${JSON.stringify(loader)}); require(${JSON.stringify(entry)})`, {
          name: 'orca-foreign-sqlite-reader',
          eval: true,
          execArgv: ['--conditions=orca-source']
        })
    })
    return workerClientHolder.current
  }
  return {
    ...actual,
    getOrcaJournalSqliteClient: async () => client(),
    discoverOrcaJournalRowsViaWorker: (
      args: Parameters<typeof actual.discoverOrcaJournalRowsViaWorker>[0]
    ) => client().discover(args),
    parseOrcaJournalSessionViaWorker: (
      args: Parameters<typeof actual.parseOrcaJournalSessionViaWorker>[0]
    ) => client().parse(args),
    captureOrcaJournalSessionViaWorker: (
      args: Parameters<typeof actual.captureOrcaJournalSessionViaWorker>[0]
    ) => client().capture(args),
    hasUnsettledOrcaJournalTurnsViaWorker: (
      args: Parameters<typeof actual.hasUnsettledOrcaJournalTurnsViaWorker>[0]
    ) => client().hasUnsettledTurns(args)
  }
})

import { agentSessionRecordFixture } from '../../../../shared/agent-session/lifecycle/records/agent-session-record.test-fixture'
import type { AgentSessionRecord } from '../../../../shared/agent-session/lifecycle/agent-session-record'
import type { AgentSessionProviderHandle } from '../../../../shared/agent-session/lifecycle/provider-handles/agent-session-provider-handle'
import type { AiVaultScanIssue } from '../../../../shared/ai-vault/contracts/ai-vault-types'
import Database from '../../../sqlite/sync-database'
import { JOURNAL_DOMAIN_SCHEMA_001 } from '../../../native-chat/agent-session-journal/database/journal-domain-schema-001'
import { ensureJournalTextTailTable } from '../../../native-chat/agent-session-journal/database/journal-text-tail-schema'
import { SessionSearchDirectoryListings } from '../../../ai-vault-search/discovery/session-search-directory-listings'
import { sessionSearchEnumeratedContainers } from '../../../ai-vault-search/discovery/session-search-synthetic-sources'
import { FakeSessionSearchClock } from '../../../ai-vault-search/indexing/session-search-indexer-test-fixture'
import { registerSessionSearchIndexConsumer } from '../../../ai-vault-search/indexing/session-search-index-consumer'
import { runSessionSearchPass } from '../../../ai-vault-search/indexing/session-search-pass'
import { SessionSearchEngine } from '../../../ai-vault-search/query/session-search-engine'
import { readIndexContentRevision } from '../../../ai-vault-search/storage/session-search-index-generation'
import { SessionSearchInstance } from '../../../ai-vault-search/session-search-instance'
import { SessionSearchDirectStore } from '../../../ai-vault-search/storage/session-search-direct-store'
import { SessionSearchStore } from '../../../ai-vault-search/storage/session-search-store'
import { resetSessionParseCacheForTests } from '../../parse-cache/session-parse-cache-store'
import { isolatedScanRoots } from '../../scanner-fixtures/session-scanner-test-fixtures'
import { resetTranscriptConsumersForTests } from '../../transcripts/session-transcript-consumers'
import { orcaJournalDiscoveries } from './session-scanner-orca-journal-sources'
import {
  hasUnsettledOrcaJournalTurns,
  readOrcaJournalDiscoveryRows
} from './session-scanner-orca-journal-sqlite-dispatch'

function seedSingleDevinSession(dbPath: string, workspaceDir: string): void {
  const db = new Database(dbPath)
  try {
    if (
      !db
        .prepare(
          "SELECT 1 FROM sqlite_master WHERE type = 'table' AND name = 'agent_session_records'"
        )
        .get()
    ) {
      db.exec(JOURNAL_DOMAIN_SCHEMA_001)
      ensureJournalTextTailTable(db)
    }
    const base = agentSessionRecordFixture()
    const workspaceId = `repo-preserve::${workspaceDir}`
    const record = {
      ...base,
      sessionId: 'orca-preserve-fts-1',
      provider: 'devin' as const,
      location: {
        ...base.location,
        workspaceId,
        workspaceKind: 'git-worktree' as const
      },
      launchDirectory: workspaceDir,
      providerHandleChain: [
        {
          ...base.providerHandleChain[0]!,
          linkId: 'link-orca-preserve-fts-1',
          handle: {
            kind: 'acp' as const,
            provider: 'devin' as const,
            sessionId: 'devin-preserve-native-1'
          }
        }
      ]
    }
    db.prepare('INSERT INTO agent_session_records(session_id, record_json) VALUES (?, ?)').run(
      record.sessionId,
      JSON.stringify(record)
    )
    db.prepare(
      `INSERT INTO journal_chat_state(session_id, workspace_id, epoch, last_sequence, highest_fence, last_activity_at)
       VALUES (?, ?, 'epoch-1', 10, 1, 1775000600000)`
    ).run(record.sessionId, workspaceId)
    const insertItem = db.prepare(
      `INSERT INTO journal_items(
         session_id, epoch, item_id, ordinal, revision, sequence, sequence_index,
         owner_fence, hidden, root, kind, message_role, payload_json
       ) VALUES (?, 'epoch-1', ?, ?, 1, ?, 0, 1, 0, 1, 'message', ?, ?)`
    )
    for (const [itemId, ordinal, role, text] of [
      ['p1', 1, 'user', 'Preserve heliosphere beacon'],
      ['p2', 2, 'assistant', 'Retained across scan errors.']
    ] as const) {
      insertItem.run(
        record.sessionId,
        itemId,
        ordinal,
        ordinal,
        role,
        JSON.stringify({
          itemId,
          revision: 1,
          sequence: ordinal,
          observedAt: 1_775_000_600_000,
          body: { kind: 'message', role, blocks: [{ type: 'text', text }] }
        })
      )
    }
  } finally {
    db.close()
  }
}

type SeedMsg = {
  itemId: string
  ordinal: number
  role: 'user' | 'assistant'
  text: string
}

function makeDevinRecord(opts: {
  sessionId: string
  workspaceDir: string
  nativeId: string
  createdAt?: number
}): AgentSessionRecord {
  const base = agentSessionRecordFixture()
  const handle: AgentSessionProviderHandle = {
    transport: 'acp',
    agent: 'devin',
    nativeId: opts.nativeId
  }
  return {
    ...base,
    sessionId: opts.sessionId,
    provider: 'devin',
    createdAt: opts.createdAt ?? 1_775_000_000_000,
    location: {
      executionHostId: 'local',
      wslDistro: null,
      workspaceId: `repo::${opts.workspaceDir}`,
      workspaceKind: 'git-worktree'
    },
    launchDirectory: opts.workspaceDir,
    providerHandleChain: [
      { ...base.providerHandleChain[0]!, linkId: `link-${opts.sessionId}`, handle }
    ]
  }
}

function seedDevinJournalChat(
  dbPath: string,
  record: AgentSessionRecord,
  lastActivityAt: number,
  lastSequence: number,
  messages: readonly SeedMsg[]
): void {
  const db = new Database(dbPath)
  try {
    if (
      !db
        .prepare(
          "SELECT 1 FROM sqlite_master WHERE type = 'table' AND name = 'agent_session_records'"
        )
        .get()
    ) {
      db.exec(JOURNAL_DOMAIN_SCHEMA_001)
      ensureJournalTextTailTable(db)
    }
    db.prepare('INSERT INTO agent_session_records(session_id, record_json) VALUES (?, ?)').run(
      record.sessionId,
      JSON.stringify(record)
    )
    db.prepare(
      `INSERT INTO journal_chat_state(session_id, workspace_id, epoch, last_sequence, highest_fence, last_activity_at)
       VALUES (?, ?, 'epoch-1', ?, 1, ?)`
    ).run(record.sessionId, record.location.workspaceId, lastSequence, lastActivityAt)
    const insertItem = db.prepare(
      `INSERT INTO journal_items(
         session_id, epoch, item_id, ordinal, revision, sequence, sequence_index,
         owner_fence, hidden, root, kind, message_role, payload_json
       ) VALUES (?, 'epoch-1', ?, ?, 1, ?, 0, 1, 0, 1, 'message', ?, ?)`
    )
    for (const msg of messages) {
      insertItem.run(
        record.sessionId,
        msg.itemId,
        msg.ordinal,
        msg.ordinal,
        msg.role,
        JSON.stringify({
          itemId: msg.itemId,
          revision: 1,
          sequence: msg.ordinal,
          observedAt: lastActivityAt,
          body: { kind: 'message', role: msg.role, blocks: [{ type: 'text', text: msg.text }] }
        })
      )
    }
  } finally {
    db.close()
  }
}

function insertActiveAssistantMessage(opts: {
  dbPath: string
  sessionId: string
  itemId: string
  sequence: number
  text: string
  observedAt: number
}): void {
  const db = new Database(opts.dbPath)
  try {
    db.prepare(
      `INSERT INTO journal_items(
         session_id, epoch, item_id, ordinal, revision, sequence, sequence_index,
         owner_fence, hidden, root, kind, message_role, lifecycle_state, live_work, payload_json
       ) VALUES (?, 'epoch-1', ?, ?, 1, ?, 0, 1, 0, 1, 'message', 'assistant', 'running', 1, ?)`
    ).run(
      opts.sessionId,
      opts.itemId,
      opts.sequence,
      opts.sequence,
      JSON.stringify({
        itemId: opts.itemId,
        revision: 1,
        sequence: opts.sequence,
        observedAt: opts.observedAt,
        body: { kind: 'message', role: 'assistant', blocks: [{ type: 'text', text: opts.text }] }
      })
    )
    db.prepare(
      `UPDATE journal_chat_state SET last_sequence = ?, last_activity_at = ? WHERE session_id = ?`
    ).run(opts.sequence, opts.observedAt, opts.sessionId)
  } finally {
    db.close()
  }
}

describe('Orca journal FTS preservation on skipped or non-ENOENT discovery failures', () => {
  let root = ''

  beforeEach(async () => {
    root = await mkdtemp(join(tmpdir(), 'orca-journal-fts-preserve-'))
    resetSessionParseCacheForTests()
    resetTranscriptConsumersForTests()
  })

  afterEach(async () => {
    resetSessionParseCacheForTests()
    resetTranscriptConsumersForTests()
    await rm(root, { recursive: true, force: true })
  })

  afterAll(() => {
    workerClientHolder.current?.dispose()
    workerClientHolder.current = null
  })

  it('preserves indexed journal FTS rows when journal discovery is skipped or hits a non-ENOENT probe error', async () => {
    const roots = isolatedScanRoots(root)
    seedSingleDevinSession(roots.orcaJournalDbPath, join(root, 'ws-preserve'))

    // Skipped or unenumerated journal discovery must not seed an empty enumerated container.
    expect(sessionSearchEnumeratedContainers([], [], []).has(roots.orcaJournalDbPath)).toBe(false)
    expect(
      sessionSearchEnumeratedContainers(
        [],
        [],
        [
          {
            agent: 'devin',
            rootDir: root,
            orcaJournal: true,
            sqliteContainer: { path: roots.orcaJournalDbPath, fullyEnumerated: false },
            files: []
          }
        ]
      ).has(roots.orcaJournalDbPath)
    ).toBe(false)

    if (process.platform === 'win32' || process.getuid?.() === 0) {
      return
    }

    const indexDbPath = join(root, 'search-index-preserve.sqlite')
    const searchStore = new SessionSearchStore(indexDbPath)
    registerSessionSearchIndexConsumer(searchStore)
    try {
      await runSessionSearchPass({
        store: searchStore,
        roots,
        full: true,
        recentPerAgent: Number.POSITIVE_INFINITY,
        listings: new SessionSearchDirectoryListings()
      })

      await chmod(roots.orcaJournalDbPath, 0o000)
      try {
        const probeIssues: AiVaultScanIssue[] = []
        const probed = await orcaJournalDiscoveries(
          roots,
          Number.POSITIVE_INFINITY,
          probeIssues,
          []
        )
        expect(
          probeIssues.some(
            (issue) => issue.path === roots.orcaJournalDbPath && issue.kind !== 'notice'
          )
        ).toBe(true)
        expect(probed[0]?.sqliteContainer?.fullyEnumerated).toBe(false)

        const pass = await runSessionSearchPass({
          store: searchStore,
          roots,
          full: true,
          recentPerAgent: Number.POSITIVE_INFINITY,
          listings: new SessionSearchDirectoryListings()
        })
        expect(pass.degradedRoots.length).toBeGreaterThan(0)
      } finally {
        await chmod(roots.orcaJournalDbPath, 0o600)
      }

      const db = new Database(indexDbPath, { readonly: true })
      try {
        expect(
          new SessionSearchEngine(db)
            .search({ query: 'heliosphere' })
            .hits.map((hit) => hit.sessionId)
        ).toEqual(['devin-preserve-native-1'])
      } finally {
        db.close()
      }
    } finally {
      searchStore.close()
    }
  })

  it('defers active mid-turn journal sessions on periodic sweeps while preserving full-sweep FTS rows, search catch-up, settle catch-up, and stale safety valve', async () => {
    const roots = isolatedScanRoots(root)
    const clock = new FakeSessionSearchClock()
    const baseTime = clock.now()
    const chat = makeDevinRecord({
      sessionId: 'orca-active-turn-defer',
      workspaceDir: join(root, 'ws-active'),
      nativeId: 'devin-active-native-1',
      createdAt: baseTime - 60_000
    })
    seedDevinJournalChat(roots.orcaJournalDbPath, chat, baseTime, 2, [
      { itemId: 'm1', ordinal: 1, role: 'user', text: 'settledalphabeacon' },
      { itemId: 'm2', ordinal: 2, role: 'assistant', text: 'Completed turn 1.' }
    ])

    const indexDbPath = join(root, 'search-active-turn.sqlite')
    // Omit createStore so search() exercises real SessionSearchWorkerStore async write + flush().
    const instance = new SessionSearchInstance({
      databasePath: indexDbPath,
      roots,
      clock,
      reconcileIntervalMs: 10_000
    })
    const queryIndex = (query: string): string[] => {
      const db = new Database(indexDbPath, { readonly: true })
      try {
        return new SessionSearchEngine(db).search({ query }).hits.map((hit) => hit.sessionId)
      } finally {
        db.close()
      }
    }

    const contentRevision = (): number => {
      const db = new Database(indexDbPath, { readonly: true })
      try {
        return readIndexContentRevision(db)
      } finally {
        db.close()
      }
    }

    try {
      await instance.apply({ enabled: true, historyDays: null })
      await instance.settled()
      expect((await instance.status()).generation).toBe(2)
      expect(contentRevision()).toBe(2)

      // Cold Turn 1 starting before any periodic tick must still be caught on demand by search().
      insertActiveAssistantMessage({
        dbPath: roots.orcaJournalDbPath,
        sessionId: chat.sessionId,
        itemId: 'm2_cold',
        sequence: 3,
        text: 'coldturnonequasar',
        observedAt: clock.now()
      })
      const coldRes = await instance.search({ query: 'coldturnonequasar', limit: 10 })
      expect(coldRes.kind).toBe('results')
      if (coldRes.kind === 'results') {
        expect(coldRes.hits.map((hit) => hit.sessionId)).toEqual(['devin-active-native-1'])
        expect(coldRes.truncated.freshness).toBe(false)
      }
      expect(contentRevision()).toBe(4)

      // Back-to-back searches during one streaming turn must keep finding newly emitted tokens.
      clock.advance(1_000)
      insertActiveAssistantMessage({
        dbPath: roots.orcaJournalDbPath,
        sessionId: chat.sessionId,
        itemId: 'm2_stream',
        sequence: 4,
        text: 'backtobackstreamnova',
        observedAt: clock.now()
      })
      const backToBackRes = await instance.search({ query: 'backtobackstreamnova', limit: 10 })
      expect(backToBackRes.kind).toBe('results')
      if (backToBackRes.kind === 'results') {
        expect(backToBackRes.hits.map((hit) => hit.sessionId)).toEqual(['devin-active-native-1'])
        expect(backToBackRes.truncated.freshness).toBe(false)
      }
      expect(contentRevision()).toBe(6)

      insertActiveAssistantMessage({
        dbPath: roots.orcaJournalDbPath,
        sessionId: chat.sessionId,
        itemId: 'm3',
        sequence: 5,
        text: 'streamingbetapulsar',
        observedAt: clock.now() + 10_000
      })

      // Advance across recent passes and the 15-cycle full container sweep (160s < 300s stale limit).
      for (let tick = 0; tick < 16; tick += 1) {
        clock.advance(10_000)
        await instance.settled()
      }

      expect(await instance.status()).toMatchObject({
        phase: 'current',
        filesDue: 0,
        messagesIndexed: 4
      })
      expect(contentRevision()).toBe(6)
      expect(queryIndex('settledalphabeacon')).toEqual(['devin-active-native-1'])
      expect(queryIndex('streamingbetapulsar')).toEqual([])

      // Interactive search catches up deferred active sessions on demand.
      const liveRes = await instance.search({ query: 'streamingbetapulsar', limit: 10 })
      expect(liveRes.kind).toBe('results')
      if (liveRes.kind === 'results') {
        expect(liveRes.hits.map((hit) => hit.sessionId)).toEqual(['devin-active-native-1'])
      }

      // Subsequent mid-turn updates stay deferred until the turn settles.
      clock.advance(10_000)
      insertActiveAssistantMessage({
        dbPath: roots.orcaJournalDbPath,
        sessionId: chat.sessionId,
        itemId: 'm4',
        sequence: 6,
        text: 'settledgammamagnetar',
        observedAt: clock.now()
      })
      await instance.settled()
      expect(queryIndex('settledgammamagnetar')).toEqual([])

      const settleDb = new Database(roots.orcaJournalDbPath)
      try {
        settleDb
          .prepare(
            `UPDATE journal_items SET lifecycle_state = 'completed', live_work = 0
             WHERE session_id = ? AND epoch = 'epoch-1'`
          )
          .run(chat.sessionId)
        settleDb
          .prepare(
            `UPDATE journal_chat_state SET last_sequence = 7, last_activity_at = ? WHERE session_id = ?`
          )
          .run(clock.now() + 10_000, chat.sessionId)
      } finally {
        settleDb.close()
      }
      clock.advance(10_000)
      await instance.settled()
      expect(queryIndex('settledgammamagnetar')).toEqual(['devin-active-native-1'])

      // Stuck live_work = 1 stays deferred below 5 minutes (290s) and catches up at 300s.
      insertActiveAssistantMessage({
        dbPath: roots.orcaJournalDbPath,
        sessionId: chat.sessionId,
        itemId: 'm5',
        sequence: 8,
        text: 'staledeltaquasar',
        observedAt: clock.now()
      })
      for (let tick = 0; tick < 29; tick += 1) {
        clock.advance(10_000)
        await instance.settled()
      }
      expect(queryIndex('staledeltaquasar')).toEqual([])

      clock.advance(10_000)
      await instance.settled()
      expect(queryIndex('staledeltaquasar')).toEqual(['devin-active-native-1'])
      expect(hasUnsettledOrcaJournalTurns(roots.orcaJournalDbPath, clock.now())).toBe(false)

      // Unsettled rows in retired epochs must not trigger search catch-up on current chats.
      const staleEpochDb = new Database(roots.orcaJournalDbPath)
      try {
        staleEpochDb
          .prepare(
            `UPDATE journal_items SET lifecycle_state = 'completed', live_work = 0
             WHERE session_id = ? AND epoch = 'epoch-1'`
          )
          .run(chat.sessionId)
        staleEpochDb
          .prepare(`UPDATE journal_chat_state SET last_activity_at = ? WHERE session_id = ?`)
          .run(clock.now(), chat.sessionId)
        staleEpochDb
          .prepare(
            `INSERT INTO journal_items(
               session_id, epoch, item_id, ordinal, revision, sequence, sequence_index,
               owner_fence, hidden, root, kind, message_role, lifecycle_state, live_work, payload_json
             ) VALUES (?, 'epoch-0', 'retired-live', 99, 1, 99, 0, 1, 0, 1, 'message', 'assistant', 'running', 1, '{}')`
          )
          .run(chat.sessionId)
      } finally {
        staleEpochDb.close()
      }
      expect(hasUnsettledOrcaJournalTurns(roots.orcaJournalDbPath, clock.now())).toBe(false)
    } finally {
      await instance.close()
    }
  })

  it('marks freshness truncation on catch-up rejection or outOfTime, preserves includeActive across drain, and falls back if journal_items_unsettled predicate changes', async () => {
    const roots = isolatedScanRoots(root)
    const clock = new FakeSessionSearchClock()
    const baseTime = clock.now()
    const chatA = makeDevinRecord({
      sessionId: 'orca-catchup-chat-a',
      workspaceDir: join(root, 'ws-a'),
      nativeId: 'devin-catchup-a',
      createdAt: baseTime - 60_000
    })
    const chatB = makeDevinRecord({
      sessionId: 'orca-catchup-chat-b',
      workspaceDir: join(root, 'ws-b'),
      nativeId: 'devin-catchup-b',
      createdAt: baseTime - 50_000
    })
    seedDevinJournalChat(roots.orcaJournalDbPath, chatA, baseTime, 2, [
      { itemId: 'a1', ordinal: 1, role: 'user', text: 'basecatchuptokena' },
      { itemId: 'a2', ordinal: 2, role: 'assistant', text: 'Settled A.' }
    ])
    seedDevinJournalChat(roots.orcaJournalDbPath, chatB, baseTime - 1_000, 2, [
      { itemId: 'b1', ordinal: 1, role: 'user', text: 'basecatchuptokenb' },
      { itemId: 'b2', ordinal: 2, role: 'assistant', text: 'Settled B.' }
    ])

    const reportedErrors: unknown[] = []
    let failNextPrepare = false
    const indexDbPath = join(root, 'search-catchup-edge.sqlite')
    const instance = new SessionSearchInstance({
      databasePath: indexDbPath,
      roots,
      clock,
      reconcileIntervalMs: 10_000,
      onError: (error) => reportedErrors.push(error),
      createStore: ({ databasePath, onError, onInvalidated }) => {
        const store = new SessionSearchDirectStore(databasePath, onError, onInvalidated)
        const prepare = store.prepare.bind(store)
        store.prepare = async () => {
          if (failNextPrepare) {
            failNextPrepare = false
            throw new Error('transient writer sync failure')
          }
          await prepare()
        }
        return store
      }
    })

    try {
      await instance.apply({ enabled: true, historyDays: null })
      await instance.settled()

      // Failed catch-up pass must report the error and mark freshness truncation.
      insertActiveAssistantMessage({
        dbPath: roots.orcaJournalDbPath,
        sessionId: chatB.sessionId,
        itemId: 'b3',
        sequence: 3,
        text: 'rejectedcatchupomega',
        observedAt: clock.now()
      })
      failNextPrepare = true
      const failedRes = await instance.search({ query: 'basecatchuptokena', limit: 10 })
      expect(reportedErrors).toHaveLength(1)
      expect(failedRes.kind).toBe('results')
      if (failedRes.kind === 'results') {
        expect(failedRes.hits.map((hit) => hit.sessionId)).toEqual(['devin-catchup-a'])
        expect(failedRes.truncated.freshness).toBe(true)
      }

      // When includeActive catch-up hits outOfTime, search marks freshness truncation and the drain tick finishes active catch-up.
      const touchA = new Database(roots.orcaJournalDbPath)
      try {
        touchA
          .prepare(
            `UPDATE journal_items SET payload_json = ? WHERE session_id = ? AND epoch = 'epoch-1' AND item_id = 'a2'`
          )
          .run(
            JSON.stringify({
              itemId: 'a2',
              revision: 1,
              sequence: 2,
              observedAt: clock.now() + 2_000,
              body: {
                kind: 'message',
                role: 'assistant',
                blocks: [{ type: 'text', text: 'Updated A.' }]
              }
            }),
            chatA.sessionId
          )
        touchA
          .prepare(
            `UPDATE journal_chat_state SET last_sequence = 3, last_activity_at = ? WHERE session_id = ?`
          )
          .run(clock.now() + 2_000, chatA.sessionId)
      } finally {
        touchA.close()
      }
      insertActiveAssistantMessage({
        dbPath: roots.orcaJournalDbPath,
        sessionId: chatB.sessionId,
        itemId: 'b4',
        sequence: 4,
        text: 'drainactivequasar',
        observedAt: clock.now() + 1_000
      })

      clock.costPerNowMs = 3_000
      let outOfTimeRes
      try {
        outOfTimeRes = await instance.search({ query: 'basecatchuptokena', limit: 10 })
      } finally {
        clock.costPerNowMs = 0
      }
      expect(outOfTimeRes.kind).toBe('results')
      if (outOfTimeRes.kind === 'results') {
        expect(outOfTimeRes.truncated?.freshness).toBe(true)
      }

      clock.advance(10_000)
      await instance.settled()
      const indexDb = new Database(indexDbPath, { readonly: true })
      try {
        expect(
          new SessionSearchEngine(indexDb)
            .search({ query: 'drainactivequasar' })
            .hits.map((hit) => hit.sessionId)
        ).toEqual(['devin-catchup-b'])
      } finally {
        indexDb.close()
      }

      // Defensive fallback if journal_items_unsettled has an incompatible partial predicate.
      const schemaDb = new Database(roots.orcaJournalDbPath)
      try {
        schemaDb.exec(
          'DROP INDEX journal_items_unsettled; CREATE INDEX journal_items_unsettled ON journal_items(session_id) WHERE hidden = 0 AND live_work = 99;'
        )
      } finally {
        schemaDb.close()
      }
      expect(hasUnsettledOrcaJournalTurns(roots.orcaJournalDbPath, clock.now())).toBe(true)
      const fallbackRows = readOrcaJournalDiscoveryRows({ dbPath: roots.orcaJournalDbPath })
      expect(fallbackRows.rows.find((row) => row.sessionId === chatB.sessionId)?.activeTurn).toBe(
        true
      )
    } finally {
      await instance.close()
    }
  })
})
