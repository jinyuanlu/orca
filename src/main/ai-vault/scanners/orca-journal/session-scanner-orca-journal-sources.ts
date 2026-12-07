import { AsyncLocalStorage } from 'node:async_hooks'
import { access, constants } from 'node:fs/promises'
import { basename, dirname } from 'node:path'
import type {
  AiVaultAgent,
  AiVaultScanIssue
} from '../../../../shared/ai-vault/contracts/ai-vault-types'
import { createAiVaultScopeCwdMatcher } from '../../../../shared/ai-vault/scanning/ai-vault-scope-cwd-match'
import { isCursorAcpSessionStorePath } from '../../../../shared/ai-vault/session-display/cursor-acp-session-path'
import {
  buildOrcaJournalSessionPath,
  isOrcaJournalSessionPath
} from '../../../../shared/ai-vault/session-display/orca-journal-session-path'
import type {
  AiVaultScanOptions,
  FileWithMtime,
  SessionFileDiscovery
} from '../../session-scanner-types'
import { scopeOnlyScan } from '../../scope/session-scope-cwd'
import { isMissingTranscriptPathError } from '../../discovery/session-path-absence'
import { recordSessionScanIssue, scanIssueTextFromError } from '../../parsing/session-scan-issues'
import { throwIfAiVaultScanCancelled } from '../../scan-lifecycle/ai-vault-scan-cancellation'
import {
  ACTIVE_ORCA_JOURNAL_TURN_STALE_MS,
  type OrcaJournalDiscoveryRow
} from './orca-journal-sqlite-protocol'
import { discoverOrcaJournalRowsViaWorker } from './session-scanner-orca-journal-worker'

// Embedded ACP sessions for these providers do not write searchable external transcript files.
const JOURNAL_PRIMARY_AGENTS = new Set<AiVaultAgent>(['devin', 'cursor'])

type CommittedOrcaJournalFile = {
  mtimeMs: number
  revision: number | null
}

type OrcaJournalDeferralStore = {
  files(): readonly { path: string; state: string; mtimeMs: number; sizeBytes: number | null }[]
  indexedFile(path: string, identity: null): { byteOffset: number | null } | null
}

type ActiveOrcaJournalDeferralContext = {
  nowMs: number
  defer: boolean
  committedFile: (path: string) => CommittedOrcaJournalFile | undefined
  deferred: boolean
}

const activeOrcaJournalDeferral = new AsyncLocalStorage<ActiveOrcaJournalDeferralContext>()

/** Defer mid-turn journal reloads during background sweeps; interactive catch-up skips this scope. */
export async function withDeferredActiveOrcaJournalTurns<T>(
  options: { nowMs: number; defer?: boolean; store: OrcaJournalDeferralStore } | null,
  run: () => Promise<T>
): Promise<{ result: T; deferredActive: boolean }> {
  if (!options) {
    return { result: await run(), deferredActive: false }
  }
  let committed: Map<string, CommittedOrcaJournalFile> | null = null
  const context: ActiveOrcaJournalDeferralContext = {
    nowMs: options.nowMs,
    defer: options.defer ?? true,
    committedFile: (path) => {
      if (!committed) {
        committed = new Map()
        for (const row of options.store.files()) {
          if (row.state !== 'current' || !isOrcaJournalSessionPath(row.path)) {
            continue
          }
          const cursor = options.store.indexedFile(row.path, null)
          if (
            cursor !== null &&
            cursor.byteOffset !== null &&
            (row.sizeBytes === null || cursor.byteOffset <= row.sizeBytes)
          ) {
            committed.set(row.path, { mtimeMs: row.mtimeMs, revision: row.sizeBytes })
          }
        }
      }
      return committed.get(path)
    },
    deferred: false
  }
  const result = await activeOrcaJournalDeferral.run(context, run)
  return { result, deferredActive: context.deferred }
}

function isActivelyStreamingJournalRow(row: OrcaJournalDiscoveryRow, nowMs: number): boolean {
  if (!row.activeTurn) {
    return false
  }
  const ageMs = nowMs - row.mtimeMs
  return ageMs >= -ACTIVE_ORCA_JOURNAL_TURN_STALE_MS && ageMs < ACTIVE_ORCA_JOURNAL_TURN_STALE_MS
}

type NativePathIndex = {
  hashIds: Set<string>
  segments: Set<string>
  basenames: string[]
}

function nativeSearchableCoverage(
  nativeDiscoveries: readonly SessionFileDiscovery[],
  limitPerAgent: number
): {
  indexByAgent: Map<AiVaultAgent, NativePathIndex>
  exhaustiveByAgent: Map<AiVaultAgent, boolean>
} {
  const indexByAgent = new Map<AiVaultAgent, NativePathIndex>()
  const exhaustiveByAgent = new Map<AiVaultAgent, boolean>()
  const unlimited = !Number.isFinite(limitPerAgent)
  for (const discovery of nativeDiscoveries) {
    const index = indexByAgent.get(discovery.agent) ?? {
      hashIds: new Set<string>(),
      segments: new Set<string>(),
      basenames: []
    }
    for (const file of [...discovery.files, ...(discovery.scopeFiles ?? [])]) {
      // Cursor ACP store.db rows have no searchable text; Orca's journal supplies it.
      if (discovery.agent === 'cursor' && isCursorAcpSessionStorePath(file.path)) {
        continue
      }
      const hashAt = file.path.lastIndexOf('#')
      if (hashAt !== -1 && hashAt < file.path.length - 1) {
        index.hashIds.add(file.path.slice(hashAt + 1))
      } else {
        const name = basename(file.path)
        index.basenames.push(name)
        const dotAt = name.lastIndexOf('.')
        index.segments.add(dotAt > 0 ? name.slice(0, dotAt) : name)
        for (const segment of file.path.split(/[\\/]/)) {
          if (segment) {
            index.segments.add(segment)
          }
        }
      }
    }
    indexByAgent.set(discovery.agent, index)
    const exhausted =
      unlimited || (discovery.files.length < limitPerAgent && !discovery.scopeFiles?.length)
    exhaustiveByAgent.set(
      discovery.agent,
      (exhaustiveByAgent.get(discovery.agent) ?? true) && exhausted
    )
  }
  return { indexByAgent, exhaustiveByAgent }
}

function nativePathsCoverSession(
  index: NativePathIndex | undefined,
  nativeId: string | null
): boolean {
  if (!index || !nativeId) {
    return false
  }
  if (index.hashIds.has(nativeId) || index.segments.has(nativeId)) {
    return true
  }
  return index.basenames.some((name) => name.includes(nativeId))
}

/** Discover local journal-backed chats lacking a searchable native transcript, without reading bodies. */
export async function orcaJournalDiscoveries(
  options: AiVaultScanOptions,
  limitPerAgent: number,
  issues: AiVaultScanIssue[],
  nativeDiscoveries: readonly SessionFileDiscovery[]
): Promise<SessionFileDiscovery[]> {
  const dbPath = options.orcaJournalDbPath
  if (!dbPath) {
    return []
  }
  const rootDir = dirname(dbPath)
  const sqliteContainer = { path: dbPath, fullyEnumerated: false }
  try {
    await access(dbPath, constants.R_OK)
  } catch (error) {
    throwIfAiVaultScanCancelled(options.signal)
    if (!isMissingTranscriptPathError(error)) {
      recordSessionScanIssue(issues, {
        agent: 'devin',
        kind: 'scope',
        path: dbPath,
        ...scanIssueTextFromError(error)
      })
      return [{ agent: 'devin', rootDir, orcaJournal: true, sqliteContainer, files: [] }]
    }
    return []
  }
  const { indexByAgent, exhaustiveByAgent } = nativeSearchableCoverage(
    nativeDiscoveries,
    limitPerAgent
  )
  const scoped = (options.scopePaths?.length ?? 0) > 0
  const inScope = scoped ? createAiVaultScopeCwdMatcher(options.scopePaths ?? []) : null
  const scopeOnly = scopeOnlyScan(options)
  const dbIssues: AiVaultScanIssue[] = []
  const rawRows = await discoverOrcaJournalRowsViaWorker({
    dbPath,
    folderWorkspacePathsById: options.folderWorkspacePathsById,
    issues: dbIssues,
    signal: options.signal
  })
  for (const issue of dbIssues) {
    recordSessionScanIssue(issues, issue)
  }
  const limited = Number.isFinite(limitPerAgent)
  sqliteContainer.fullyEnumerated =
    !scopeOnly && !limited && dbIssues.every((issue) => issue.kind === 'notice')
  const rows = rawRows.filter((row) => {
    const matchesScope = inScope ? inScope(row.cwd, dbPath) : false
    if (scopeOnly && !matchesScope) {
      return false
    }
    const primary = JOURNAL_PRIMARY_AGENTS.has(row.agent)
    const exhausted = exhaustiveByAgent.get(row.agent) ?? true
    if (!primary && !exhausted && !matchesScope && row.nativeId) {
      return false
    }
    return !nativePathsCoverSession(indexByAgent.get(row.agent), row.nativeId)
  })

  const byAgent = new Map<AiVaultAgent, OrcaJournalDiscoveryRow[]>()
  for (const row of rows) {
    const list = byAgent.get(row.agent) ?? []
    list.push(row)
    byAgent.set(row.agent, list)
  }
  const deferral = activeOrcaJournalDeferral.getStore()
  const resolveFile = (row: OrcaJournalDiscoveryRow): FileWithMtime | null => {
    const path = buildOrcaJournalSessionPath(dbPath, row.sessionId)
    if (deferral && isActivelyStreamingJournalRow(row, deferral.nowMs)) {
      // Keep active streaming sessions flagged even on interactive catch-up so subsequent searches catch new tokens.
      deferral.deferred = true
      if (deferral.defer) {
        const committed = deferral.committedFile(path)
        if (!committed) {
          return null
        }
        // Keep the committed stamp so full container sweeps retain prior FTS rows without rereading mid-turn.
        return {
          path,
          mtimeMs: committed.mtimeMs,
          modifiedAt: new Date(committed.mtimeMs).toISOString(),
          ...(committed.revision !== null ? { revision: committed.revision } : {})
        }
      }
    }
    return {
      path,
      mtimeMs: row.mtimeMs,
      modifiedAt: new Date(row.mtimeMs).toISOString(),
      revision: row.lastSequence
    }
  }
  const toFiles = (selected: readonly OrcaJournalDiscoveryRow[]): FileWithMtime[] =>
    selected.flatMap((row) => {
      const file = resolveFile(row)
      return file ? [file] : []
    })
  const discoveries: SessionFileDiscovery[] = []
  for (const [agent, agentRows] of byAgent) {
    agentRows.sort((left, right) => right.mtimeMs - left.mtimeMs)
    const files = toFiles(limited ? agentRows.slice(0, limitPerAgent) : agentRows)
    const scopeFiles =
      limited && inScope
        ? toFiles(agentRows.slice(limitPerAgent).filter((row) => inScope(row.cwd, dbPath)))
        : undefined
    discoveries.push({
      agent,
      rootDir,
      orcaJournal: true,
      sqliteContainer,
      files,
      ...(scopeFiles && scopeFiles.length > 0 ? { scopeFiles } : {})
    })
  }
  if (discoveries.length === 0) {
    discoveries.push({ agent: 'devin', rootDir, orcaJournal: true, sqliteContainer, files: [] })
  }
  return discoveries
}
