// Active mid-turn orca-journal chats caused 8,231 background FTS commits over 69.6h and N+1
// journal_text_tail queries on every 20s periodic sweep. Capture must batch journal_text_tail
// into one executed query per session, and unsettled probes must use journal_items_unsettled.
import { mkdtempSync, rmSync } from 'node:fs'
import { tmpdir } from 'node:os'
import { join } from 'node:path'
import { expect, it, vi } from 'vitest'
import { agentSessionRecordFixture } from '../../../../shared/agent-session/lifecycle/records/agent-session-record.test-fixture'
import Database from '../../../sqlite/sync-database'
import { JOURNAL_DOMAIN_SCHEMA_001 } from '../../../native-chat/agent-session-journal/database/journal-domain-schema-001'
import { ensureJournalTextTailTable } from '../../../native-chat/agent-session-journal/database/journal-text-tail-schema'
import { asRecord } from '../../parsing/session-record-fields'
import {
  hasUnsettledOrcaJournalTurns,
  readOrcaJournalDiscoveryRows
} from './session-scanner-orca-journal-sqlite-dispatch'
import { captureOrcaJournalSqliteSession } from './session-scanner-orca-journal-sqlite-read'

function seedJournalPerfDb(dbPath: string, workspaceDir: string): void {
  const writer = new Database(dbPath)
  try {
    writer.exec(JOURNAL_DOMAIN_SCHEMA_001)
    ensureJournalTextTailTable(writer)
    const base = agentSessionRecordFixture()
    const workspaceId = `repo-perf::${workspaceDir}`
    const record = {
      ...base,
      sessionId: 'orca-journal-perf-1',
      provider: 'devin' as const,
      createdAt: 1_775_000_000_000,
      location: { ...base.location, workspaceId, workspaceKind: 'git-worktree' as const },
      launchDirectory: workspaceDir,
      providerHandleChain: [
        {
          ...base.providerHandleChain[0]!,
          linkId: 'link-orca-journal-perf-1',
          handle: { transport: 'acp' as const, agent: 'devin' as const, nativeId: 'devin-perf-1' }
        }
      ]
    }
    writer
      .prepare('INSERT INTO agent_session_records(session_id, record_json) VALUES (?, ?)')
      .run(record.sessionId, JSON.stringify(record))
    writer
      .prepare(
        `INSERT INTO journal_chat_state(session_id, workspace_id, epoch, last_sequence, highest_fence, last_activity_at)
         VALUES (?, ?, 'epoch-1', 10, 1, 1775000900000)`
      )
      .run(record.sessionId, workspaceId)

    const insertItem = writer.prepare(
      `INSERT INTO journal_items(
         session_id, epoch, item_id, ordinal, revision, sequence, sequence_index,
         owner_fence, hidden, root, kind, message_role, lifecycle_state, live_work, payload_json
       ) VALUES (?, 'epoch-1', ?, ?, 1, ?, 0, 1, 0, 1, 'message', ?, ?, ?, ?)`
    )
    const items = [
      ['u1', 1, 'user', 'completed', 0, 'Question'],
      ['a1', 2, 'assistant', 'completed', 0, 'Base1-'],
      ['a2', 3, 'assistant', 'completed', 0, 'Base2-'],
      ['a3', 4, 'assistant', 'running', 1, 'Base3'],
      ['u2', 5, 'user', 'completed', 0, 'Followup']
    ] as const
    for (const [itemId, seq, role, lifecycleState, liveWork, text] of items) {
      insertItem.run(
        record.sessionId,
        itemId,
        seq,
        seq,
        role,
        lifecycleState,
        liveWork,
        JSON.stringify({
          itemId,
          revision: 1,
          sequence: seq,
          observedAt: 1_775_000_900_000,
          body: { kind: 'message', role, blocks: [{ type: 'text', text }] }
        })
      )
    }

    writer
      .prepare(
        `INSERT INTO journal_text_tail(
           session_id, epoch, item_id, seq, text, saved_chars, folded_chars, saved_hash, skeleton
         ) VALUES
           (?, 'epoch-1', 'a1', 1, 'stale-', 0, 0, '', ''),
           (?, 'epoch-1', 'a1', 2, 'chunk2-', 0, 0, '', ''),
           (?, 'epoch-1', 'a1', 3, 'chunk3', 0, 0, '', ''),
           (?, 'epoch-1', 'a2', 4, 'second', 0, 0, '', ''),
           (?, 'epoch-1', 'u2', 2, '-ignored-user', 0, 0, '', '')`
      )
      .run(record.sessionId, record.sessionId, record.sessionId, record.sessionId, record.sessionId)
  } finally {
    writer.close()
  }
}

it('probes unsettled turns via journal_items_unsettled and batches journal_text_tail into one query per session', () => {
  const root = mkdtempSync(join(tmpdir(), 'orca-journal-perf-contract-'))
  const dbPath = join(root, 'agent-session-domain.db')
  seedJournalPerfDb(dbPath, join(root, 'ws-perf'))

  const originalPrepare = Database.prototype.prepare
  const wrappedStatements = new WeakSet<object>()
  const executedTailQueries: string[] = []
  const prepare = vi.spyOn(Database.prototype, 'prepare').mockImplementation(function (
    this: Database,
    sql: string
  ) {
    const statement = originalPrepare.call(this, sql)
    if (/\bFROM journal_text_tail\b/.test(sql) && !wrappedStatements.has(statement)) {
      wrappedStatements.add(statement)
      const originalAll = statement.all.bind(statement)
      const originalGet = statement.get.bind(statement)
      const originalIterate = statement.iterate.bind(statement)
      statement.all = (...params) => {
        executedTailQueries.push(sql)
        return originalAll(...params)
      }
      statement.get = (...params) => {
        executedTailQueries.push(sql)
        return originalGet(...params)
      }
      statement.iterate = (...params) => {
        executedTailQueries.push(sql)
        return originalIterate(...params)
      }
    }
    return statement
  })
  try {
    const discovered = readOrcaJournalDiscoveryRows({ dbPath })
    expect(discovered.rows).toHaveLength(1)
    expect(discovered.rows[0]?.activeTurn).toBe(true)

    expect(hasUnsettledOrcaJournalTurns(dbPath, 1_775_000_910_000)).toBe(true)

    const discoverySql = prepare.mock.calls
      .map(([sql]) => sql)
      .filter((sql) => /\bactive_turn\b[\s\S]*\bFROM agent_session_records\b/.test(sql))
    expect(discoverySql).toHaveLength(1)

    const unsettledProbeSql = prepare.mock.calls
      .map(([sql]) => sql)
      .filter((sql) => /\bAS unsettled\b/.test(sql))
    expect(unsettledProbeSql).toHaveLength(1)

    expect(hasUnsettledOrcaJournalTurns(dbPath, 1_775_000_900_000 + 5 * 60_000)).toBe(false)

    const reader = new Database(dbPath, { readonly: true })
    try {
      const discoveryPlan = reader
        .prepare(`EXPLAIN QUERY PLAN ${discoverySql[0]}`)
        .all()
        .map((row) => String(asRecord(row)?.detail ?? ''))
      expect(discoveryPlan.join('\n')).toMatch(
        /\bSEARCH u USING (?:COVERING )?INDEX journal_items_unsettled\b/
      )
      const unsettledPlan = reader
        .prepare(`EXPLAIN QUERY PLAN ${unsettledProbeSql[0]}`)
        .all()
        .map((row) => String(asRecord(row)?.detail ?? ''))
      expect(unsettledPlan.join('\n')).toMatch(
        /\bSCAN u USING (?:COVERING )?INDEX journal_items_unsettled\b[\s\S]*\bSEARCH c\b[\s\S]*\bSEARCH r\b/
      )
    } finally {
      reader.close()
    }

    prepare.mockClear()
    executedTailQueries.length = 0
    const captured = captureOrcaJournalSqliteSession({
      dbPath,
      orcaSessionId: 'orca-journal-perf-1',
      platform: 'darwin'
    })
    const tailSql = prepare.mock.calls
      .map(([sql]) => sql)
      .filter((sql) => /\bFROM journal_text_tail\b/.test(sql))
    expect(tailSql).toHaveLength(1)
    expect(executedTailQueries).toHaveLength(1)
    expect(captured.messages.map((m) => m.text)).toEqual([
      'Question',
      'Base1-chunk2-chunk3',
      'Base2-second',
      'Base3',
      'Followup'
    ])
  } finally {
    prepare.mockRestore()
    rmSync(root, { recursive: true, force: true })
  }
})
