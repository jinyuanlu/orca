import { existsSync } from 'node:fs'
import {
  isAiVaultAgent,
  type AiVaultScanIssue
} from '../../../../shared/ai-vault/contracts/ai-vault-types'
import { LOCAL_EXECUTION_HOST_ID } from '../../../../shared/execution-host/execution-host'
import { extractString } from '../../../../shared/text/trimmed-string'
import { hasJournalLookupIndex } from '../../../native-chat/agent-session-journal/journal-sql-index-presence'
import { tableExists } from '../../../opencode-usage/schema-helpers'
import { asRecord } from '../../parsing/session-record-fields'
import {
  openCodeDatabaseScanIssue,
  readOpenCodeDatabase
} from '../opencode/sqlite/session-scanner-opencode-sqlite-open'
import {
  ACTIVE_ORCA_JOURNAL_TURN_STALE_MS,
  resolveOrcaJournalRecordCwd,
  type OrcaJournalDiscoveryRow,
  type OrcaJournalDiscoverValue,
  type OrcaJournalSqliteRequest,
  type OrcaJournalSqliteResponse
} from './orca-journal-sqlite-protocol'
import {
  captureOrcaJournalSqliteSession,
  parseOrcaJournalSqliteSession
} from './session-scanner-orca-journal-sqlite-read'

const FORGOTTEN_CHAT_PREFIX = 'journal.forgotten-chat:'

type OpenCodeReadDb = Parameters<Parameters<typeof readOpenCodeDatabase>[0]['read']>[0]

function forgottenChatFilterSql(db: OpenCodeReadDb): string {
  return tableExists(db, 'agent_session_store_meta')
    ? `AND NOT EXISTS (SELECT 1 FROM agent_session_store_meta AS m WHERE m.key = '${FORGOTTEN_CHAT_PREFIX}' || r.session_id)`
    : ''
}

function contextClearFloorSql(sessionColumn: string): string {
  return `COALESCE((SELECT MAX(cc.sequence) FROM journal_items AS cc WHERE cc.session_id = ${sessionColumn} AND cc.epoch = c.epoch AND cc.hidden = 0 AND cc.context_clear = 1), -1)`
}

function journalItemActiveQueryParts(
  db: OpenCodeReadDb
): { conditions: string[]; hasUnsettledIndex: boolean; hasClearFloor: boolean } | null {
  const itemColumns = new Set(
    db
      .prepare("SELECT name FROM pragma_table_info('journal_items')")
      .all()
      .map((col) => extractString(asRecord(col)?.name))
      .filter((name): name is string => name !== null)
  )
  if (!itemColumns.has('hidden')) {
    return null
  }
  const conditions = [
    ...(itemColumns.has('lifecycle_state') ? ["u.lifecycle_state IN ('running', 'pending')"] : []),
    ...(itemColumns.has('live_work') ? ['u.live_work = 1'] : [])
  ]
  const hasUnsettledIndex =
    itemColumns.has('lifecycle_state') &&
    itemColumns.has('live_work') &&
    hasJournalLookupIndex(db, 'journal_items_unsettled')
  const hasClearFloor = itemColumns.has('sequence') && itemColumns.has('context_clear')
  return { conditions, hasUnsettledIndex, hasClearFloor }
}

function prepareWithUnsettledIndexFallback(
  db: OpenCodeReadDb,
  useUnsettledIndex: boolean,
  buildSql: (indexHint: string) => string
) {
  if (useUnsettledIndex) {
    try {
      return db.prepare(buildSql(' INDEXED BY journal_items_unsettled'))
    } catch {
      // Fall back if a future schema changes journal_items_unsettled's partial predicate.
    }
  }
  return db.prepare(buildSql(''))
}

export function hasUnsettledOrcaJournalTurns(
  dbPath: string | undefined,
  nowMs = Date.now()
): boolean {
  if (!dbPath || !Number.isFinite(nowMs) || !existsSync(dbPath)) {
    return false
  }
  try {
    return readOpenCodeDatabase({
      dbPath,
      read: (db) => {
        if (
          !tableExists(db, 'agent_session_records') ||
          !tableExists(db, 'journal_chat_state') ||
          !tableExists(db, 'journal_items')
        ) {
          return false
        }
        const active = journalItemActiveQueryParts(db)
        if (!active || active.conditions.length === 0) {
          return false
        }
        const forgottenFilter = forgottenChatFilterSql(db)
        const clearClause = active.hasClearFloor
          ? `AND u.sequence > ${contextClearFloorSql('c.session_id')}`
          : ''
        const mtimeSql =
          "MAX(COALESCE(c.last_activity_at, 0), COALESCE(CAST(json_extract(r.record_json, '$.updatedAt') AS REAL), 0), COALESCE(CAST(json_extract(r.record_json, '$.createdAt') AS REAL), 0))"
        const statement = prepareWithUnsettledIndexFallback(
          db,
          active.hasUnsettledIndex,
          (indexHint) => `
            SELECT EXISTS (
              SELECT 1 FROM journal_items AS u${indexHint}
              CROSS JOIN journal_chat_state AS c ON c.session_id = u.session_id AND c.epoch = u.epoch
              CROSS JOIN agent_session_records AS r ON r.session_id = u.session_id
              WHERE u.hidden = 0 AND (${active.conditions.join(' OR ')})
                AND c.last_sequence > 0 AND json_valid(r.record_json)
                AND json_extract(r.record_json, '$.location.executionHostId') = ?
                ${forgottenFilter} ${clearClause}
                AND ${mtimeSql} > ? AND ${mtimeSql} <= ?
              LIMIT 1
            ) AS unsettled
          `
        )
        const row = statement.get(
          LOCAL_EXECUTION_HOST_ID,
          nowMs - ACTIVE_ORCA_JOURNAL_TURN_STALE_MS,
          nowMs + ACTIVE_ORCA_JOURNAL_TURN_STALE_MS
        )
        return Number(asRecord(row)?.unsettled) === 1
      }
    })
  } catch {
    return false
  }
}

export function readOrcaJournalDiscoveryRows(args: {
  dbPath: string
  folderWorkspacePathsById?: Readonly<Record<string, string>>
}): OrcaJournalDiscoverValue {
  if (!existsSync(args.dbPath)) {
    return { rows: [], issues: [] }
  }
  const issues: AiVaultScanIssue[] = []
  try {
    const rows = readOpenCodeDatabase({
      dbPath: args.dbPath,
      read: (db) => {
        if (
          !tableExists(db, 'agent_session_records') ||
          !tableExists(db, 'journal_chat_state') ||
          !tableExists(db, 'journal_items')
        ) {
          return []
        }
        const forgottenFilter = forgottenChatFilterSql(db)
        const clearFloorSql = contextClearFloorSql('r.session_id')
        const active = journalItemActiveQueryParts(db)
        const statement = prepareWithUnsettledIndexFallback(
          db,
          Boolean(active && active.conditions.length > 0 && active.hasUnsettledIndex),
          (indexHint) => {
            const activeTurnSelect =
              active && active.conditions.length > 0
                ? `, EXISTS (
                    SELECT 1 FROM journal_items AS u${indexHint}
                    WHERE u.session_id = r.session_id
                      AND u.epoch = c.epoch
                      AND u.hidden = 0
                      AND (${active.conditions.join(' OR ')})
                      AND u.sequence > ${clearFloorSql}
                  ) AS active_turn`
                : ', 0 AS active_turn'
            return `
              SELECT
                r.session_id AS session_id,
                r.adopted_native_id AS native_id,
                json_extract(r.record_json, '$.provider') AS provider,
                json_extract(r.record_json, '$.location.executionHostId') AS execution_host_id,
                json_extract(r.record_json, '$.location.workspaceId') AS workspace_id,
                json_extract(r.record_json, '$.location.workspaceKind') AS workspace_kind,
                json_extract(r.record_json, '$.launchDirectory') AS launch_directory,
                json_extract(r.record_json, '$.updatedAt') AS record_updated_at,
                json_extract(r.record_json, '$.createdAt') AS record_created_at,
                c.last_sequence AS last_sequence,
                c.last_activity_at AS last_activity_at${activeTurnSelect}
              FROM agent_session_records AS r
              JOIN journal_chat_state AS c ON c.session_id = r.session_id
              WHERE c.epoch IS NOT NULL
                AND c.last_sequence > 0
                AND json_valid(r.record_json)
                ${forgottenFilter}
                AND EXISTS (
                  SELECT 1 FROM journal_items AS i
                  WHERE i.session_id = r.session_id
                    AND i.epoch = c.epoch
                    AND i.hidden = 0
                    AND i.root = 1
                    AND i.kind = 'message'
                    AND i.message_role IN ('user', 'assistant')
                    AND i.sequence > ${clearFloorSql}
                )
            `
          }
        )
        const found: OrcaJournalDiscoveryRow[] = []
        for (const raw of statement.all()) {
          const row = asRecord(raw)
          const sessionId = row ? extractString(row.session_id) : null
          const provider = row ? extractString(row.provider) : null
          const hostId = row ? extractString(row.execution_host_id) : null
          if (
            !row ||
            !sessionId ||
            !provider ||
            hostId !== LOCAL_EXECUTION_HOST_ID ||
            !isAiVaultAgent(provider)
          ) {
            continue
          }
          const cwd = resolveOrcaJournalRecordCwd(
            extractString(row.launch_directory),
            extractString(row.workspace_id),
            extractString(row.workspace_kind),
            args.folderWorkspacePathsById
          )
          const lastActivity = Number(row.last_activity_at ?? 0)
          const recordUpdated = Number(row.record_updated_at ?? 0)
          const recordCreated = Number(row.record_created_at ?? 0)
          const mtimeMs = Math.max(
            Number.isFinite(lastActivity) ? lastActivity : 0,
            Number.isFinite(recordUpdated) ? recordUpdated : 0,
            Number.isFinite(recordCreated) ? recordCreated : 0
          )
          found.push({
            sessionId,
            nativeId: extractString(row.native_id),
            agent: provider,
            cwd,
            mtimeMs,
            lastSequence: Math.max(0, Number(row.last_sequence ?? 0)),
            ...(Number(row.active_turn) === 1 ? { activeTurn: true } : {})
          })
        }
        return found
      }
    })
    return { rows, issues }
  } catch (error) {
    issues.push(openCodeDatabaseScanIssue(args.dbPath, error, 'devin'))
    return { rows: [], issues }
  }
}

export function handleOrcaJournalSqliteRequest(
  request: OrcaJournalSqliteRequest
): OrcaJournalSqliteResponse {
  try {
    switch (request.kind) {
      case 'orcaJournalDiscover':
        return {
          id: request.id,
          ok: true,
          kind: 'orcaJournalDiscover',
          value: readOrcaJournalDiscoveryRows({
            dbPath: request.dbPath,
            folderWorkspacePathsById: request.folderWorkspacePathsById
          })
        }
      case 'orcaJournalParse':
        return {
          id: request.id,
          ok: true,
          kind: 'orcaJournalParse',
          value: parseOrcaJournalSqliteSession({
            dbPath: request.dbPath,
            orcaSessionId: request.orcaSessionId,
            platform: request.platform,
            fullFirstUserPrompt: request.fullFirstUserPrompt,
            folderWorkspacePathsById: request.folderWorkspacePathsById
          })
        }
      case 'orcaJournalCapture':
        return {
          id: request.id,
          ok: true,
          kind: 'orcaJournalCapture',
          value: captureOrcaJournalSqliteSession({
            dbPath: request.dbPath,
            orcaSessionId: request.orcaSessionId,
            platform: request.platform,
            folderWorkspacePathsById: request.folderWorkspacePathsById
          })
        }
      case 'orcaJournalHasUnsettled':
        return {
          id: request.id,
          ok: true,
          kind: 'orcaJournalHasUnsettled',
          value: hasUnsettledOrcaJournalTurns(request.dbPath, request.nowMs)
        }
    }
  } catch (err) {
    return { id: request.id, ok: false, error: err instanceof Error ? err.message : String(err) }
  }
}
