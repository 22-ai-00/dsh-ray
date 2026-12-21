import { mkdirSync } from 'node:fs'
import { randomUUID } from 'node:crypto'
import { dirname } from 'node:path'
import { DatabaseSync } from 'node:sqlite'
import type { Context } from '@deepseek-ai/cordis'
import { installModelSelection, type Agent, type AgentHandle, type ModelSelection } from '@deepseek-ai/dsh-agent'
import type { AgentPresetRegistry as AgentPresets } from '@deepseek-ai/dsh-agent-preset-registry'
import { createUserMessage, ReasoningEffortId } from '@deepseek-ai/dsh-llm'
import { SessionId, type SessionEvent } from '@deepseek-ai/dsh-session'
import type {} from '@deepseek-ai/dsh-system-prompt'
import type { AssistantPolicyService } from '@dsh-ray/assistant-policy'
import { wrapQuarantinedData } from '@dsh-ray/assistant-growth-contract'
import { externalPrincipalId } from './canonical.js'
import { installAcpTransientRequestRetry } from './acp-request-retry.js'
import type { DeliveryStore } from './store.js'
import type { ConversationBinding, ConversationRef, DeliveryProgressUpdate, ModelRouteRef } from './types.js'

declare module '@deepseek-ai/dsh-llm' {
  interface MessageSourceMap {
    'ray-worker':
      | {
        kind: 'ray-worker'
        ticketId: string
        action: 'dispatch' | 'followup' | 'steer' | 'resume'
      }
      | {
        kind: 'ray-worker'
        form: 'notice'
        summary: string
        ticketIds?: readonly string[]
      }
    'ray-worker-handback': {
      kind: 'ray-worker-handback'
      ticketId: string
      tainted?: boolean
      taintSource?: import('@dsh-ray/assistant-growth-contract').TaintSourceKind
      trustTier?: import('@dsh-ray/assistant-growth-contract').TrustTier
    }
  }
}

export type RayWorkerTicketPriority = 'urgent' | 'normal' | 'low'

export type RayWorkerTicketStatus =
  | 'queued'
  | 'paused'
  | 'running'
  | 'completed'
  | 'handed_back'
  | 'failed'
  | 'cancelled'

export type RayWorkerTicketEventKind =
  | 'dispatched'
  | 'queued'
  | 'paused'
  | 'followup'
  | 'steer'
  | 'completed'
  | 'handed_back'
  | 'failed'
  | 'cancelled'
  | 'resumed'
  | 'narrated'
  | 'progress'
  | 'verification_continue'

export type RayWorkerCompletionVerdict = 'done' | 'continue' | 'blocked'

export interface RayWorkerCompletionJudgeInput {
  readonly ticketId: string
  readonly title: string
  readonly objective: string
  readonly scopeSummary: string
  readonly assistantText: string
  readonly turnEndKind?: string
  readonly errorMessage?: string
  readonly events: readonly SessionEvent[]
  readonly verificationRound: number
  readonly maxVerificationRounds: number
  readonly usedTokens: number
  readonly tokenBudget?: number
}

export interface RayWorkerCompletionJudgeResult {
  readonly verdict: RayWorkerCompletionVerdict
  readonly code: string
  readonly reason: string
  readonly followupGuidance?: string
}

export interface RayWorkerTicketSnapshot {
  readonly ticketId: string
  readonly sessionId: string
  readonly title: string
  readonly objective: string
  readonly scopeSummary: string
  readonly status: RayWorkerTicketStatus
  readonly priority: RayWorkerTicketPriority
  readonly queuePosition?: number
  readonly lane: 'owner' | 'free'
  readonly handbackCount: number
  readonly verificationRound: number
  readonly revision: number
  readonly sourceBindingId?: string
  readonly sourceChannel?: string
  readonly sourceAccount?: string
  readonly sourceChat?: string
  readonly principalId: string
  readonly workspace: string
  readonly frozenWritableRoots?: readonly string[]
  readonly agentPreset: string
  readonly provider: string
  readonly model: string
  readonly reasoningEffort?: string
  readonly tokenBudget?: number
  readonly usedTokens: number
  readonly progressSummary?: string
  readonly progressStep: number
  readonly lastProgressAt?: number
  readonly resultSummary?: string
  readonly handbackReason?: string
  readonly errorMessage?: string
  readonly narrationText?: string
  readonly narrationSent: boolean
  readonly frontNarrated: boolean
  readonly tainted: boolean
  readonly provenanceJson?: string
  readonly createdAt: number
  readonly updatedAt: number
  readonly completedAt?: number
}

interface RayWorkerTicketRow {
  ticket_id: string
  session_id: string
  title: string
  objective: string
  scope_summary: string
  status: string
  priority: string
  lane: string
  handback_count: number
  verification_round: number
  revision: number
  source_binding_id: string | null
  source_channel: string | null
  source_account: string | null
  source_chat: string | null
  principal_id: string
  workspace: string
  frozen_writable_roots_json: string | null
  agent_preset: string
  provider: string
  model: string
  reasoning_effort: string | null
  token_budget: number | null
  used_tokens: number
  progress_summary: string | null
  progress_step: number
  last_progress_at: number | null
  result_summary: string | null
  handback_reason: string | null
  error_message: string | null
  narration_text: string | null
  narration_sent: number
  front_narrated: number
  tainted: number
  provenance_json: string | null
  created_at: number
  updated_at: number
  completed_at: number | null
}

export interface RaySelfWorkerBridge {
  setSessionRole?(sessionId: string, role: 'front' | 'front-consciousness' | 'worker' | 'worker-free' | 'reflection'): void
  registerDatabase?(plugin: string, dbPath: string, migratedFrom?: string): void
  recordGrowthEvent?(input: {
    category: 'owner-task' | 'latency-ms'
    metricKey: string
    value?: number
    subjectId?: string
    detail?: Readonly<Record<string, unknown>>
  }): void
  energySnapshot?(): {
    dayKey: string
    dailyTokenCap: number
    freeEnergyRatioBp: number
    maxConcurrentWorkers?: number
    ownerTokensUsed: number
    freeTokensUsed: number
    remainingDailyTokens: number
    freeAllowanceTokens: number
    freeRemainingTokens: number
    windDown: boolean
  }
  checkOwnerEnergyBudget?(requestedTokens: number): {
    allowed: boolean
    reason: string
    lane: 'owner' | 'free'
    windDown: boolean
    freeRemainingTokens: number
    remainingDailyTokens: number
  }
  checkFreeEnergyBudget?(requestedTokens: number): {
    allowed: boolean
    reason: string
    lane: 'owner' | 'free'
    windDown: boolean
    freeRemainingTokens: number
    remainingDailyTokens: number
  }
}

export interface RayWorkerRuntimeOptions {
  readonly rayHome: string
  readonly policy: AssistantPolicyService
  readonly deliveryStore: DeliveryStore
  readonly defaultWorkspace: string
  readonly defaultAgentPreset: string
  readonly defaultProvider: string
  readonly defaultModel: string
  readonly workerDefaultProvider?: string
  readonly workerDefaultModel?: string
  readonly workerDefaultReasoningEffort?: string
  readonly maxOutputTokens: number
  readonly progressHeartbeatMs?: number
  readonly getAgentPresets: () => Pick<AgentPresets, 'mount' | 'resolve'> | undefined
  readonly getModelSelection: (conversation: ConversationRef) => ModelRouteRef | undefined
  readonly getWorkerModelSelection?: (conversation: ConversationRef) => ModelRouteRef | undefined
  readonly isOwnerSessionAgent: (agent: Agent | undefined) => boolean
  readonly getRaySelf: () => RaySelfWorkerBridge | undefined
  readonly resolveWritableRootsForDispatch?: (frontAgent: Agent, binding: Readonly<ConversationBinding>) => readonly string[]
  readonly publishNarration: (ticket: RayWorkerTicketSnapshot) => Promise<boolean> | boolean
  readonly notifyRestartRecovered?: (tickets: readonly RayWorkerTicketSnapshot[]) => Promise<boolean> | boolean
  readonly workerCompletionJudge?: {
    readonly enabled: boolean
    readonly maxRounds: number
    readonly evaluate: (input: RayWorkerCompletionJudgeInput) => RayWorkerCompletionJudgeResult | undefined
  }
  readonly onWorkerProgress?: (ticket: RayWorkerTicketSnapshot, update: DeliveryProgressUpdate) => Promise<void> | void
  readonly wakeFrontOnHandback?: (ticket: RayWorkerTicketSnapshot) => void
  readonly onTicketUpdated?: (ticket: RayWorkerTicketSnapshot) => void
  readonly warn?: (message: string) => void
}

interface TrackedWorker {
  readonly ticketId: string
  readonly handle: AgentHandle
  readonly stopHeartbeat: () => void
  readonly cleanup: () => void
  pendingFollowups: number
}

const MAX_SUMMARY_CHARS = 1200

function clipText(value: string, maxChars = MAX_SUMMARY_CHARS): string {
  const clean = value.trim()
  if (clean.length <= maxChars) return clean
  return `${clean.slice(0, maxChars - 1)}…`
}

function isSubagentHeader(
  header: { origin?: unknown; delegationDepth?: unknown } | undefined,
): boolean {
  if (header === undefined) return false
  if (header.origin === 'subagent') return true
  const depth = header.delegationDepth
  if (depth === undefined) return false
  return typeof depth !== 'number' || !Number.isSafeInteger(depth) || depth !== 0
}

function parseFrozenWritableRoots(raw: string | null | undefined): readonly string[] | undefined {
  if (typeof raw !== 'string' || raw.trim() === '') return undefined
  try {
    const parsed = JSON.parse(raw) as unknown
    if (!Array.isArray(parsed)) return undefined
    const valid = parsed.filter((item): item is string => typeof item === 'string' && item.trim() !== '')
    return Object.freeze([...new Set(valid)])
  } catch {
    return undefined
  }
}

function normalizePriority(value: unknown): RayWorkerTicketPriority {
  if (value === 'urgent' || value === 'low') return value
  return 'normal'
}

function rowToSnapshot(row: RayWorkerTicketRow, queuePosition?: number): RayWorkerTicketSnapshot {
  const frozenWritableRoots = parseFrozenWritableRoots(row.frozen_writable_roots_json)
  return Object.freeze({
    ticketId: row.ticket_id,
    sessionId: row.session_id,
    title: row.title,
    objective: row.objective,
    scopeSummary: row.scope_summary,
    status: row.status as RayWorkerTicketStatus,
    priority: normalizePriority(row.priority),
    ...(queuePosition === undefined ? {} : { queuePosition }),
    lane: row.lane === 'free' ? 'free' : 'owner',
    handbackCount: Number.isFinite(row.handback_count) ? Math.max(0, Math.trunc(row.handback_count)) : 0,
    verificationRound: Number.isFinite(row.verification_round) ? Math.max(0, Math.trunc(row.verification_round)) : 0,
    revision: Number.isFinite(row.revision) ? Math.max(1, Math.trunc(row.revision)) : 1,
    ...(row.source_binding_id === null ? {} : { sourceBindingId: row.source_binding_id }),
    ...(row.source_channel === null ? {} : { sourceChannel: row.source_channel }),
    ...(row.source_account === null ? {} : { sourceAccount: row.source_account }),
    ...(row.source_chat === null ? {} : { sourceChat: row.source_chat }),
    principalId: row.principal_id,
    workspace: row.workspace,
    ...(frozenWritableRoots === undefined ? {} : { frozenWritableRoots }),
    agentPreset: row.agent_preset,
    provider: row.provider,
    model: row.model,
    ...(row.reasoning_effort === null ? {} : { reasoningEffort: row.reasoning_effort }),
    ...(row.token_budget === null ? {} : { tokenBudget: row.token_budget }),
    usedTokens: row.used_tokens,
    ...(row.progress_summary === null || row.progress_summary === undefined ? {} : { progressSummary: row.progress_summary }),
    progressStep: Number.isFinite(row.progress_step) ? Math.max(0, Math.trunc(row.progress_step)) : 0,
    ...(row.last_progress_at === null || row.last_progress_at === undefined ? {} : { lastProgressAt: row.last_progress_at }),
    ...(row.result_summary === null ? {} : { resultSummary: row.result_summary }),
    ...(row.handback_reason === null ? {} : { handbackReason: row.handback_reason }),
    ...(row.error_message === null ? {} : { errorMessage: row.error_message }),
    ...(row.narration_text === null ? {} : { narrationText: row.narration_text }),
    narrationSent: row.narration_sent === 1,
    frontNarrated: row.front_narrated === 1,
    tainted: row.tainted === 1,
    ...(row.provenance_json === null ? {} : { provenanceJson: row.provenance_json }),
    createdAt: row.created_at,
    updatedAt: row.updated_at,
    ...(row.completed_at === null ? {} : { completedAt: row.completed_at }),
  })
}

function extractUsageTokens(events: readonly SessionEvent[]): number {
  let total = 0
  for (const event of events) {
    if (event.type !== 'assistant/message') continue
    const rawData = event.data as unknown
    if (rawData === null || rawData === undefined || typeof rawData !== 'object') continue
    const data = rawData as {
      usage?: { inputTokens?: unknown; outputTokens?: unknown; totalTokens?: unknown }
      message?: { usage?: { inputTokens?: unknown; outputTokens?: unknown; totalTokens?: unknown } }
    }
    const usage = data.usage ?? data.message?.usage
    if (usage === undefined || typeof usage !== 'object' || usage === null) continue
    if (typeof usage.totalTokens === 'number' && Number.isFinite(usage.totalTokens)) {
      total += Math.max(0, Math.floor(usage.totalTokens))
    } else {
      const inp = typeof usage.inputTokens === 'number' && Number.isFinite(usage.inputTokens) ? usage.inputTokens : 0
      const out = typeof usage.outputTokens === 'number' && Number.isFinite(usage.outputTokens) ? usage.outputTokens : 0
      total += Math.max(0, Math.floor(inp + out))
    }
  }
  return total
}

function extractLastAssistantText(agent: Agent): string {
  const messages = agent.session.deriveMessages()
  for (let i = messages.length - 1; i >= 0; i -= 1) {
    const msg = messages[i]
    if (msg?.role !== 'assistant') continue
    const text = msg.content
      .filter((block): block is { type: 'text'; text: string } => block.type === 'text' && typeof block.text === 'string')
      .map(block => block.text)
      .join('')
      .trim()
    if (text !== '') return text
  }
  return ''
}

function inspectTurnState(events: readonly SessionEvent[]): {
  settledCompleted: boolean
  turnEndKind?: string
  errorMessage?: string
} {
  let lastUserSeq = -1
  let lastTurnStartSeq = -1
  let lastTurnEnd: Extract<SessionEvent, { type: 'turn/end' }> | undefined
  for (const event of events) {
    if (event.type === 'user/message') lastUserSeq = Number(event.seq)
    if (event.type === 'turn/start') lastTurnStartSeq = Number(event.seq)
    if (event.type === 'turn/end') lastTurnEnd = event
  }
  if (lastTurnEnd === undefined || Number(lastTurnEnd.seq) < lastTurnStartSeq || Number(lastTurnEnd.seq) < lastUserSeq) {
    return { settledCompleted: false }
  }
  const reason = lastTurnEnd.data.reason as { kind?: unknown; error?: { message?: unknown } } | undefined
  const turnEndKind = typeof reason?.kind === 'string' ? reason.kind : undefined
  const errorMessage = typeof reason?.error?.message === 'string' ? reason.error.message : undefined
  return {
    settledCompleted: turnEndKind === 'completed' || turnEndKind === 'max-tokens',
    ...(turnEndKind === undefined ? {} : { turnEndKind }),
    ...(errorMessage === undefined ? {} : { errorMessage }),
  }
}

function formatElapsedLabel(createdAt: number, now = Date.now()): string {
  const elapsedMs = Math.max(0, now - createdAt)
  const mins = Math.floor(elapsedMs / 60_000)
  if (mins >= 60) {
    const hours = Math.floor(mins / 60)
    const rem = mins % 60
    return rem > 0 ? `${hours} 小时 ${rem} 分钟` : `${hours} 小时`
  }
  if (mins >= 1) return `${mins} 分钟`
  return `${Math.max(1, Math.round(elapsedMs / 1_000))} 秒`
}

function buildNaturalNarration(snapshot: RayWorkerTicketSnapshot): string {
  if (snapshot.status === 'completed') {
    const summary = snapshot.resultSummary?.trim()
    return summary && summary !== ''
      ? `后台任务「${snapshot.title}」已完成：${clipText(summary, 500)}`
      : `后台任务「${snapshot.title}」（${snapshot.ticketId}）已完成。`
  }
  if (snapshot.status === 'handed_back') {
    const reason = snapshot.handbackReason ?? '超出当前任务边界或需要你的进一步确认'
    const summary = snapshot.resultSummary ? `（进展：${clipText(snapshot.resultSummary, 300)}）` : ''
    return `后台任务「${snapshot.title}」已交回前台协调：${reason}${summary}`
  }
  if (snapshot.status === 'failed') {
    const detail = snapshot.errorMessage ? `（${clipText(snapshot.errorMessage, 240)}）` : ''
    return `后台任务「${snapshot.title}」未顺利完成${detail}，可以随时告诉我是否重试或调整目标。`
  }
  if (snapshot.status === 'cancelled') {
    return `后台任务「${snapshot.title}」已取消。`
  }
  if (snapshot.status === 'queued') {
    const pos = snapshot.queuePosition !== undefined ? `（当前排在第 ${snapshot.queuePosition} 位）` : ''
    return `后台任务「${snapshot.title}」已加入优先级队列${pos}，前序任务空出槽位后会自动开始。`
  }
  if (snapshot.status === 'paused') {
    return `后台任务「${snapshot.title}」已为高优先级任务暂时让位，稍后将自动续跑。`
  }
  return `后台任务「${snapshot.title}」正在进行中。`
}

function toModelSelection(route: { provider: string; model: string; reasoningEffort?: string }): ModelSelection {
  return {
    provider: route.provider,
    model: route.model,
    ...(route.reasoningEffort === undefined ? {} : { reasoningEffort: ReasoningEffortId(route.reasoningEffort) }),
  }
}

function errorHasCode(error: unknown, code: string): boolean {
  let current = error
  const visited = new Set<unknown>()
  while (typeof current === 'object' && current !== null && !visited.has(current)) {
    visited.add(current)
    if ('code' in current && (current as { code?: unknown }).code === code) return true
    current = current instanceof Error ? current.cause : undefined
  }
  return false
}

function waitWithAbort<T>(operation: Promise<T>, signal?: AbortSignal): Promise<T> {
  if (signal === undefined) return operation
  if (signal.aborted) {
    void operation.catch(() => undefined)
    return Promise.reject(signal.reason instanceof Error ? signal.reason : new Error('aborted'))
  }
  return new Promise<T>((resolve, reject) => {
    const onAbort = (): void => {
      reject(signal.reason instanceof Error ? signal.reason : new Error('aborted'))
    }
    signal.addEventListener('abort', onAbort, { once: true })
    void operation.then(
      value => {
        signal.removeEventListener('abort', onAbort)
        resolve(value)
      },
      error => {
        signal.removeEventListener('abort', onAbort)
        reject(error)
      },
    )
  })
}

export class RayWorkerTicketRuntime {
  readonly databasePath: string
  private db: DatabaseSync | undefined
  private runtimeCtx: Context | undefined
  private readonly runtimeDisposers: Array<() => void> = []
  private readonly parentSessionByChild = new Map<string, string>()
  private readonly activeWorkers = new Map<string, TrackedWorker>()
  private readonly revivingTickets = new Map<string, Promise<TrackedWorker>>()
  private readonly runtimeTaintedFrontSessions = new Set<string>()
  private recoveringPromise: Promise<number> | undefined
  private disposing = false
  private closed = false

  constructor(private readonly options: RayWorkerRuntimeOptions) {
    this.databasePath = `${options.rayHome.replace(/\/+$/u, '')}/state/tickets.sqlite`
    this.openDb()
    try {
      this.options.getRaySelf()?.registerDatabase?.('assistant-delivery/worker-tickets', this.databasePath)
    } catch {
      // Registration metadata is best-effort if Ray Home has not opened manifest yet.
    }
  }

  private openDb(): void {
    mkdirSync(dirname(this.databasePath), { recursive: true, mode: 0o700 })
    const db = new DatabaseSync(this.databasePath)
    db.exec('PRAGMA busy_timeout = 5000;')
    db.exec('PRAGMA journal_mode = WAL;')
    db.exec('PRAGMA synchronous = NORMAL;')
    db.exec(`
      CREATE TABLE IF NOT EXISTS ray_tickets (
        ticket_id TEXT PRIMARY KEY,
        session_id TEXT NOT NULL UNIQUE,
        title TEXT NOT NULL,
        objective TEXT NOT NULL,
        scope_summary TEXT NOT NULL,
        status TEXT NOT NULL,
        priority TEXT NOT NULL DEFAULT 'normal',
        lane TEXT NOT NULL DEFAULT 'owner',
        handback_count INTEGER NOT NULL DEFAULT 0,
        verification_round INTEGER NOT NULL DEFAULT 0,
        revision INTEGER NOT NULL DEFAULT 1,
        source_binding_id TEXT,
        source_channel TEXT,
        source_account TEXT,
        source_chat TEXT,
        principal_id TEXT NOT NULL,
        workspace TEXT NOT NULL,
        frozen_writable_roots_json TEXT,
        agent_preset TEXT NOT NULL,
        provider TEXT NOT NULL,
        model TEXT NOT NULL,
        reasoning_effort TEXT,
        token_budget INTEGER,
        used_tokens INTEGER NOT NULL DEFAULT 0,
        progress_summary TEXT,
        progress_step INTEGER NOT NULL DEFAULT 0,
        last_progress_at INTEGER,
        result_summary TEXT,
        handback_reason TEXT,
        error_message TEXT,
        narration_text TEXT,
        narration_sent INTEGER NOT NULL DEFAULT 0,
        front_narrated INTEGER NOT NULL DEFAULT 0,
        tainted INTEGER NOT NULL DEFAULT 0,
        provenance_json TEXT,
        created_at INTEGER NOT NULL,
        updated_at INTEGER NOT NULL,
        completed_at INTEGER
      );
      CREATE INDEX IF NOT EXISTS idx_ray_tickets_status ON ray_tickets(status, updated_at);
      CREATE INDEX IF NOT EXISTS idx_ray_tickets_updated ON ray_tickets(updated_at DESC, ticket_id DESC);
      CREATE TABLE IF NOT EXISTS ray_ticket_events (
        id INTEGER PRIMARY KEY AUTOINCREMENT,
        ticket_id TEXT NOT NULL,
        kind TEXT NOT NULL,
        payload_json TEXT NOT NULL,
        created_at INTEGER NOT NULL
      );
      CREATE INDEX IF NOT EXISTS idx_ray_ticket_events_ticket ON ray_ticket_events(ticket_id, id);
      CREATE TABLE IF NOT EXISTS ray_ticket_session_usage (
        ticket_id TEXT NOT NULL,
        session_id TEXT NOT NULL,
        used_tokens INTEGER NOT NULL DEFAULT 0,
        updated_at INTEGER NOT NULL,
        PRIMARY KEY (ticket_id, session_id)
      );
    `)
    const cols = db.prepare('PRAGMA table_info(ray_tickets)').all() as Array<{ name: string }>
    if (!cols.some(c => c.name === 'priority')) {
      db.exec("ALTER TABLE ray_tickets ADD COLUMN priority TEXT NOT NULL DEFAULT 'normal';")
    }
    if (!cols.some(c => c.name === 'lane')) {
      db.exec("ALTER TABLE ray_tickets ADD COLUMN lane TEXT NOT NULL DEFAULT 'owner';")
    }
    if (!cols.some(c => c.name === 'handback_count')) {
      db.exec('ALTER TABLE ray_tickets ADD COLUMN handback_count INTEGER NOT NULL DEFAULT 0;')
    }
    if (!cols.some(c => c.name === 'verification_round')) {
      db.exec('ALTER TABLE ray_tickets ADD COLUMN verification_round INTEGER NOT NULL DEFAULT 0;')
    }
    if (!cols.some(c => c.name === 'revision')) {
      db.exec('ALTER TABLE ray_tickets ADD COLUMN revision INTEGER NOT NULL DEFAULT 1;')
    }
    if (!cols.some(c => c.name === 'frozen_writable_roots_json')) {
      db.exec('ALTER TABLE ray_tickets ADD COLUMN frozen_writable_roots_json TEXT;')
    }
    if (!cols.some(c => c.name === 'tainted')) {
      db.exec('ALTER TABLE ray_tickets ADD COLUMN tainted INTEGER NOT NULL DEFAULT 0;')
    }
    if (!cols.some(c => c.name === 'provenance_json')) {
      db.exec('ALTER TABLE ray_tickets ADD COLUMN provenance_json TEXT;')
    }
    if (!cols.some(c => c.name === 'progress_summary')) {
      db.exec('ALTER TABLE ray_tickets ADD COLUMN progress_summary TEXT;')
    }
    if (!cols.some(c => c.name === 'progress_step')) {
      db.exec('ALTER TABLE ray_tickets ADD COLUMN progress_step INTEGER NOT NULL DEFAULT 0;')
    }
    if (!cols.some(c => c.name === 'last_progress_at')) {
      db.exec('ALTER TABLE ray_tickets ADD COLUMN last_progress_at INTEGER;')
    }
    this.db = db
    this.hydratePersistedSessionRoles()
    this.hydratePersistedPolicyTaint()
  }

  private hydratePersistedPolicyTaint(): void {
    if (this.closed || this.db === undefined) return
    const rows = this.db.prepare(
      'SELECT session_id, workspace, frozen_writable_roots_json, tainted FROM ray_tickets',
    ).all() as Array<{
      session_id: string
      workspace: string
      frozen_writable_roots_json: string | null
      tainted: number
    }>
    for (const row of rows) {
      const clean = typeof row.session_id === 'string' ? row.session_id.trim() : ''
      if (clean === '') continue
      const frozenWritableRoots = parseFrozenWritableRoots(row.frozen_writable_roots_json)
      this.options.policy.setSessionIsolationBinding?.(clean, {
        boundWorkspace: row.workspace,
        ...(frozenWritableRoots === undefined ? {} : { frozenWritableRoots }),
      })
      if (row.tainted === 1) {
        this.options.policy.markSessionTaint?.(clean, {
          source: 'worker-tainted',
          inherited: true,
        })
      }
    }
  }

  hydratePersistedSessionRoles(targetRaySelf?: Pick<RaySelfWorkerBridge, 'setSessionRole'>): number {
    if (this.closed || this.db === undefined) return 0
    const raySelf = targetRaySelf ?? this.options.getRaySelf()
    if (typeof raySelf?.setSessionRole !== 'function') return 0
    const rows = this.db.prepare('SELECT session_id, lane FROM ray_tickets').all() as Array<{
      session_id: string
      lane: string
    }>
    let hydrated = 0
    for (const row of rows) {
      const clean = typeof row.session_id === 'string' ? row.session_id.trim() : ''
      if (clean === '') continue
      raySelf.setSessionRole(clean, row.lane === 'free' ? 'worker-free' : 'worker')
      hydrated += 1
    }
    return hydrated
  }

  checkpoint(): void {
    if (this.closed || this.db === undefined) return
    try { this.db.exec('PRAGMA wal_checkpoint(TRUNCATE);') } catch {}
  }

  closeForReload(): void {
    if (this.closed) return
    const workers = [...this.activeWorkers.values()]
    this.activeWorkers.clear()
    this.runtimeTaintedFrontSessions.clear()
    for (const worker of workers) {
      worker.cleanup()
      try { void worker.handle.dispose() } catch {}
    }
    try { this.db?.close() } catch {}
    this.db = undefined
  }

  reopen(): void {
    if (this.closed) return
    this.closeForReload()
    this.openDb()
    if (this.runtimeCtx !== undefined) {
      void this.recoverUnfinishedTickets().catch(() => {})
    }
  }

  private clearRuntimeListeners(): void {
    while (this.runtimeDisposers.length > 0) {
      const fn = this.runtimeDisposers.pop()!
      try { fn() } catch {}
    }
  }

  private recordParentSession(childId: string, parentId: string): void {
    if (childId === '' || parentId === '' || childId === parentId) return
    if (this.parentSessionByChild.size >= 10_000 && !this.parentSessionByChild.has(childId)) {
      const oldest = this.parentSessionByChild.keys().next().value
      if (oldest !== undefined) this.parentSessionByChild.delete(oldest)
    }
    this.parentSessionByChild.set(childId, parentId)
  }

  private resolveTicketByDescendantSession(sessionId: string, directParent?: string): RayWorkerTicketRow | undefined {
    if (this.closed || this.db === undefined) return undefined
    const clean = sessionId.trim()
    if (clean === '') return undefined
    const direct = this.getTicketRowBySession(clean)
    if (direct !== undefined) return direct
    const visited = new Set<string>([clean])
    let current = directParent ?? this.parentSessionByChild.get(clean)
    for (let depth = 0; depth < 16 && current !== undefined && current !== ''; depth += 1) {
      if (visited.has(current)) break
      visited.add(current)
      const ticket = this.getTicketRowBySession(current)
      if (ticket !== undefined) return ticket
      current = this.parentSessionByChild.get(current)
    }
    return undefined
  }

  attachRuntime(ctx: Context): void {
    if (this.closed || this.disposing) return
    this.hydratePersistedSessionRoles()
    if (this.runtimeCtx === ctx) return
    this.clearRuntimeListeners()
    this.runtimeCtx = ctx
    const on = (ctx as unknown as {
      on?: (event: string, listener: (...args: unknown[]) => void) => (() => void) | undefined
    }).on
    if (typeof on !== 'function') return

    const currentInitiatorSessionId = (): string | undefined => {
      try {
        const sid = ctx.get('agents')?.currentInitiator?.()?.session?.id
        return typeof sid === 'string' && sid.trim() !== '' ? sid.trim() : undefined
      } catch {
        return undefined
      }
    }

    const unsubSessionCreated = on('session/created', rawSession => {
      if (this.closed || this.disposing) return
      const session = rawSession as { id?: unknown; header?: { parentSession?: unknown } } | undefined
      const childId = typeof session?.id === 'string' ? session.id.trim() : ''
      const parentId = typeof session?.header?.parentSession === 'string' && session.header.parentSession.trim() !== ''
        ? session.header.parentSession.trim()
        : (currentInitiatorSessionId() ?? '')
      this.recordParentSession(childId, parentId)
    })
    if (typeof unsubSessionCreated === 'function') this.runtimeDisposers.push(unsubSessionCreated)

    const unsubAgentCreated = on('agent/created', rawPayload => {
      if (this.closed || this.disposing) return
      const payload = rawPayload as { agent?: { session?: { id?: unknown; header?: { parentSession?: unknown } } } } | undefined
      const agent = payload?.agent
      const childId = typeof agent?.session?.id === 'string' ? agent.session.id.trim() : ''
      const parentId = typeof agent?.session?.header?.parentSession === 'string' && agent.session.header.parentSession.trim() !== ''
        ? agent.session.header.parentSession.trim()
        : (currentInitiatorSessionId() ?? '')
      this.recordParentSession(childId, parentId)
    })
    if (typeof unsubAgentCreated === 'function') this.runtimeDisposers.push(unsubAgentCreated)

    const unsubSubagentStart = on('subagent/start', rawInfo => {
      if (this.closed || this.disposing) return
      const info = rawInfo as { id?: unknown; parentSessionId?: unknown } | undefined
      const childId = typeof info?.id === 'string' ? info.id.trim() : ''
      const parentId = typeof info?.parentSessionId === 'string' ? info.parentSessionId.trim() : ''
      this.recordParentSession(childId, parentId)
    })
    if (typeof unsubSubagentStart === 'function') this.runtimeDisposers.push(unsubSubagentStart)

    const unsubSessionEvent = on('session/event', (rawSession, rawEvent) => {
      if (this.closed || this.disposing || this.db === undefined) return
      const ev = rawEvent as { type?: unknown } | undefined
      if (ev?.type === 'turn/start') {
        const session = rawSession as { id?: unknown } | undefined
        const sid = typeof session?.id === 'string' ? session.id.trim() : ''
        if (sid !== '' && this.runtimeTaintedFrontSessions.has(sid)) {
          this.runtimeTaintedFrontSessions.delete(sid)
          this.options.policy.setRuntimeContextTaint?.(sid, 'worker-tainted', false)
        }
        return
      }
      if (ev?.type !== 'assistant/message' && ev?.type !== 'turn/end') return
      const session = rawSession as {
        id?: unknown
        header?: { origin?: unknown; delegationDepth?: unknown; parentSession?: unknown }
        snapshotEvents?: () => readonly SessionEvent[]
      } | undefined
      if (typeof session?.id !== 'string' || typeof session.snapshotEvents !== 'function') return
      const isSubagent = isSubagentHeader(session.header)
      if (!isSubagent) return
      const directParent = typeof session.header?.parentSession === 'string' && session.header.parentSession.trim() !== ''
        ? session.header.parentSession.trim()
        : undefined
      const ticketRow = this.resolveTicketByDescendantSession(session.id, directParent)
      if (ticketRow === undefined) return
      this.syncSessionTokenUsage(ticketRow.ticket_id, session.id, session.snapshotEvents())
    })
    if (typeof unsubSessionEvent === 'function') this.runtimeDisposers.push(unsubSessionEvent)
  }

  detachRuntime(ctx: Context): void {
    if (this.runtimeCtx === ctx) {
      this.clearRuntimeListeners()
      this.runtimeCtx = undefined
    }
  }

  private assertOpen(): DatabaseSync {
    if (this.closed || this.db === undefined) {
      throw new Error('assistant-delivery: worker ticket runtime is closed')
    }
    return this.db
  }

  private withWriteTransaction<T>(operation: (db: DatabaseSync) => T): T {
    const db = this.assertOpen()
    db.exec('BEGIN IMMEDIATE;')
    try {
      const result = operation(db)
      db.exec('COMMIT;')
      return result
    } catch (error) {
      try { db.exec('ROLLBACK;') } catch {}
      throw error
    }
  }

  private getTicketRow(ticketId: string): RayWorkerTicketRow | undefined {
    const db = this.assertOpen()
    return db.prepare('SELECT * FROM ray_tickets WHERE ticket_id = ?').get(ticketId) as RayWorkerTicketRow | undefined
  }

  private getTicketRowBySession(sessionId: string): RayWorkerTicketRow | undefined {
    const db = this.assertOpen()
    return db.prepare('SELECT * FROM ray_tickets WHERE session_id = ?').get(sessionId) as RayWorkerTicketRow | undefined
  }

  private appendEvent(ticketId: string, kind: RayWorkerTicketEventKind, payload: Record<string, unknown>, now = Date.now()): void {
    const db = this.assertOpen()
    db.prepare('INSERT INTO ray_ticket_events (ticket_id, kind, payload_json, created_at) VALUES (?, ?, ?, ?)')
      .run(ticketId, kind, JSON.stringify(payload), now)
  }

  ownsWorkerSession(sessionId: string): boolean {
    if (this.closed || this.db === undefined) return false
    const clean = sessionId.trim()
    if (clean === '') return false
    return this.getTicketRowBySession(clean) !== undefined
  }

  ownsOwnerWorkerSession(sessionId: string): boolean {
    if (this.closed || this.db === undefined) return false
    const clean = sessionId.trim()
    if (clean === '') return false
    const row = this.getTicketRowBySession(clean)
    return row !== undefined && row.lane !== 'free'
  }

  getTicketBySession(sessionId: string): RayWorkerTicketSnapshot | undefined {
    if (this.closed || this.db === undefined) return undefined
    const clean = sessionId.trim()
    if (clean === '') return undefined
    const row = this.getTicketRowBySession(clean)
    return row === undefined ? undefined : rowToSnapshot(row)
  }

  hasTickets(): boolean {
    if (this.closed || this.db === undefined) return false
    const row = this.db.prepare('SELECT 1 AS found FROM ray_tickets LIMIT 1').get() as { found?: number } | undefined
    return row?.found === 1
  }

  private queueRankMap(): Map<string, number> {
    if (this.closed || this.db === undefined) return new Map()
    const rows = this.db.prepare(`
      SELECT ticket_id
      FROM ray_tickets
      WHERE status IN ('queued', 'paused')
      ORDER BY
        CASE WHEN lane = 'owner' THEN 1 ELSE 0 END DESC,
        CASE priority WHEN 'urgent' THEN 3 WHEN 'normal' THEN 2 ELSE 1 END DESC,
        CASE WHEN status = 'paused' THEN 1 ELSE 0 END DESC,
        created_at ASC,
        ticket_id ASC
    `).all() as unknown as Array<{ ticket_id: string }>
    const ranks = new Map<string, number>()
    rows.forEach((row, index) => ranks.set(row.ticket_id, index + 1))
    return ranks
  }

  listTickets(input: { status?: RayWorkerTicketStatus; limit?: number } = {}): readonly RayWorkerTicketSnapshot[] {
    if (this.closed || this.db === undefined) return []
    const limit = Math.max(1, Math.min(100, Math.floor(input.limit ?? 20)))
    const rows = input.status === undefined
      ? this.db.prepare('SELECT * FROM ray_tickets ORDER BY updated_at DESC LIMIT ?').all(limit) as unknown as RayWorkerTicketRow[]
      : this.db.prepare('SELECT * FROM ray_tickets WHERE status = ? ORDER BY updated_at DESC LIMIT ?').all(input.status, limit) as unknown as RayWorkerTicketRow[]
    const ranks = rows.some(row => row.status === 'queued' || row.status === 'paused')
      ? this.queueRankMap()
      : undefined
    return rows.map(row => rowToSnapshot(row, ranks?.get(row.ticket_id)))
  }

  *iterateTickets(batchSize = 200): IterableIterator<RayWorkerTicketSnapshot> {
    if (this.closed || this.db === undefined) return
    const limit = Math.max(1, Math.min(500, Math.floor(batchSize)))
    let cursorUpdatedAt: number | undefined
    let cursorTicketId: string | undefined
    while (!this.closed && this.db !== undefined) {
      const rows = cursorUpdatedAt === undefined
        ? (this.db.prepare('SELECT * FROM ray_tickets ORDER BY updated_at DESC, ticket_id DESC LIMIT ?')
            .all(limit) as unknown as RayWorkerTicketRow[])
        : (this.db.prepare(`
            SELECT * FROM ray_tickets
            WHERE updated_at < ? OR (updated_at = ? AND ticket_id < ?)
            ORDER BY updated_at DESC, ticket_id DESC LIMIT ?
          `).all(cursorUpdatedAt, cursorUpdatedAt, cursorTicketId!, limit) as unknown as RayWorkerTicketRow[])
      if (rows.length === 0) break
      for (const row of rows) yield rowToSnapshot(row)
      if (rows.length < limit) break
      const last = rows[rows.length - 1]!
      cursorUpdatedAt = last.updated_at
      cursorTicketId = last.ticket_id
    }
  }

  getTicket(ticketId: string): RayWorkerTicketSnapshot | undefined {
    if (this.closed || this.db === undefined) return undefined
    const row = this.getTicketRow(ticketId)
    if (row === undefined) return undefined
    const pos = (row.status === 'queued' || row.status === 'paused')
      ? this.queueRankMap().get(row.ticket_id)
      : undefined
    return rowToSnapshot(row, pos)
  }

  listTicketEvents(ticketId: string, limit = 50): readonly {
    readonly id: number
    readonly ticketId: string
    readonly kind: RayWorkerTicketEventKind
    readonly payload: Record<string, unknown>
    readonly createdAt: number
  }[] {
    const db = this.assertOpen()
    const rows = db.prepare('SELECT * FROM ray_ticket_events WHERE ticket_id = ? ORDER BY id DESC LIMIT ?')
      .all(ticketId, Math.max(1, Math.min(200, Math.floor(limit)))) as unknown as {
        id: number
        ticket_id: string
        kind: string
        payload_json: string
        created_at: number
      }[]
    return rows.map(row => ({
      id: row.id,
      ticketId: row.ticket_id,
      kind: row.kind as RayWorkerTicketEventKind,
      payload: JSON.parse(row.payload_json) as Record<string, unknown>,
      createdAt: row.created_at,
    }))
  }

  private resolveFrozenRoute(
    frontAgent: Agent,
    binding: Readonly<ConversationBinding>,
  ): ModelRouteRef {
    const workerOverride = this.options.getWorkerModelSelection?.(binding.conversation)
    if (workerOverride !== undefined) return workerOverride
    if (this.options.workerDefaultProvider !== undefined && this.options.workerDefaultModel !== undefined) {
      return {
        provider: this.options.workerDefaultProvider,
        model: this.options.workerDefaultModel,
        ...(this.options.workerDefaultReasoningEffort === undefined
          ? {}
          : { reasoningEffort: this.options.workerDefaultReasoningEffort }),
      }
    }
    const headerEvent = frontAgent.session.snapshotEvents().findLast(event => event.type === 'request/header')
    const headerConfig = headerEvent?.type === 'request/header' ? headerEvent.data.header.config : undefined
    if (headerConfig?.provider && headerConfig.model) {
      const effort = this.options.workerDefaultReasoningEffort
        ?? (headerConfig.reasoningEffort === undefined ? undefined : String(headerConfig.reasoningEffort))
      return {
        provider: headerConfig.provider,
        model: headerConfig.model,
        ...(effort === undefined ? {} : { reasoningEffort: effort }),
      }
    }
    const stored = this.options.getModelSelection(binding.conversation)
    if (stored !== undefined) return stored
    return {
      provider: this.options.defaultProvider,
      model: this.options.defaultModel,
      ...(this.options.workerDefaultReasoningEffort === undefined
        ? {}
        : { reasoningEffort: this.options.workerDefaultReasoningEffort }),
    }
  }

  private async resolveWorkerExecutionRoute(
    route: ModelRouteRef,
    signal?: AbortSignal,
  ): Promise<ModelRouteRef> {
    if (route.reasoningEffort === undefined) return route
    const llm = this.runtimeCtx?.get('llm')
    if (llm === undefined) return route
    const requestConfig = {
      provider: route.provider,
      model: route.model,
      reasoningEffort: ReasoningEffortId(route.reasoningEffort),
    }
    const isAborted = (): boolean => signal?.aborted === true
    try {
      await llm.resolveCallConfig(requestConfig, signal)
      return route
    } catch (error) {
      if (isAborted() || !errorHasCode(error, 'UNSUPPORTED_REASONING_EFFORT')) throw error
      // Dynamic-catalog adapters (such as local ACP providers) keep resolveModel process-free
      // and populate per-model reasoning metadata via prompt-free listModels(). Warm once before
      // treating a frozen worker reasoning effort as genuinely unsupported.
      let warmed = false
      try {
        await waitWithAbort(llm.listModels(route.provider), signal)
        warmed = true
      } catch (listError) {
        if (isAborted()) throw listError
      }
      if (warmed) {
        try {
          await llm.resolveCallConfig(requestConfig, signal)
          return route
        } catch (retryError) {
          if (isAborted() || !errorHasCode(retryError, 'UNSUPPORTED_REASONING_EFFORT')) {
            throw retryError
          }
        }
      }
      const fallback = { provider: route.provider, model: route.model }
      await llm.resolveCallConfig(fallback, signal)
      this.options.warn?.(
        `assistant-delivery: cleared stale reasoning effort "${route.reasoningEffort}" for worker route ${route.provider}/${route.model}`,
      )
      return fallback
    }
  }

  private async setupWorkerAgent(
    agentCtx: Context,
    preparedAgent: Agent | undefined,
    ticket: RayWorkerTicketSnapshot,
    presetId: string,
    agentPresets: Pick<AgentPresets, 'mount' | 'resolve'> | undefined,
  ): Promise<void> {
    if (preparedAgent === undefined) {
      throw new Error('assistant-delivery: worker Agent identity is missing')
    }
    const unbindInitiator = this.options.policy.bindInitiator(preparedAgent, 'background', ticket.principalId)
    agentCtx.effect(() => unbindInitiator, 'assistant-delivery.ray-worker-initiator')
    this.options.getRaySelf()?.setSessionRole?.(ticket.sessionId, ticket.lane === 'free' ? 'worker-free' : 'worker')
    installModelSelection(agentCtx)
    preparedAgent.model.select(toModelSelection({
      provider: ticket.provider,
      model: ticket.model,
      ...(ticket.reasoningEffort === undefined ? {} : { reasoningEffort: ticket.reasoningEffort }),
    }))
    installAcpTransientRequestRetry(agentCtx, { logger: this.runtimeCtx?.logger })
    agentCtx.on('agent/pre-step', async (payload, next) => {
      const decision = await next()
      if (decision.kind === 'reject' || payload.signal.aborted) return decision
      if (payload.step === 1 && decision.messages.length === 0) return decision
      const selection = payload.modelSelection ?? preparedAgent.model.current()
      if (selection?.reasoningEffort === undefined) return decision
      const llm = agentCtx.get('llm') ?? this.runtimeCtx?.get('llm')
      if (llm === undefined) return decision
      const requestConfig = {
        provider: selection.provider,
        model: selection.model,
        reasoningEffort: selection.reasoningEffort,
      }
      try {
        await llm.resolveCallConfig(requestConfig, payload.signal)
      } catch (error) {
        if (payload.signal.aborted || !errorHasCode(error, 'UNSUPPORTED_REASONING_EFFORT')) {
          return decision
        }
        try {
          await waitWithAbort(llm.listModels(selection.provider), payload.signal)
        } catch {
          // Best-effort mid-turn catalog warmup; let prepareCall surface any genuine failure.
        }
      }
      return decision
    })
    agentCtx.inject(['systemPrompt'], promptCtx => promptCtx.systemPrompt.context({
      name: 'ray:worker-ticket-scope',
      order: 245,
      text: () => {
        const latest = this.getTicket(ticket.ticketId) ?? ticket
        return [
          '[Ray Persistent Worker Ticket]',
          `- ticketId: ${latest.ticketId}`,
          `- title: ${latest.title}`,
          `- objective: ${latest.objective}`,
          `- scope: ${latest.scopeSummary}`,
          ...(latest.tokenBudget === undefined ? [] : [`- tokenBudget: ${latest.tokenBudget}`]),
          '- instructions: You are an independent persistent background worker for Ray running concurrently with the front consciousness. Focus strictly on your ticket objective and scope. If the owner sends a steering/follow-up note, adapt in place without discarding progress. If requirements grow out of scope or hit an unresolvable blocker requiring owner coordination, call `ticket_handback` with a clear `reason` and `summary`.',
        ].join('\n')
      },
    }))
    await agentPresets?.mount(agentCtx, presetId)
  }

  private drainingQueuePromise: Promise<void> | undefined

  private emitWorkerProgress(ticket: RayWorkerTicketSnapshot, update: DeliveryProgressUpdate): void {
    const callback = this.options.onWorkerProgress
    if (callback === undefined || this.closed || this.disposing) return
    try {
      void Promise.resolve(callback(ticket, update)).catch(error => {
        this.options.warn?.(`assistant-delivery: worker progress update failed for ${ticket.ticketId}: ${error instanceof Error ? error.message : String(error)}`)
      })
    } catch { /* best-effort presentation */ }
  }

  private formatWorkerProgressStepText(ticket: RayWorkerTicketSnapshot, step: number, milestone?: string): string {
    const elapsed = formatElapsedLabel(ticket.createdAt)
    const stepPart = step > 0 ? `第 ${step} 步` : '准备中'
    const detailPart = milestone && milestone.trim() !== '' ? ` · 当前：${clipText(milestone, 80)}` : ''
    return `后台任务「${clipText(ticket.title, 40)}」· 已推进 ${elapsed} · ${stepPart}${detailPart}`
  }

  private observeWorkerHandle(ticketId: string, handle: AgentHandle): TrackedWorker {
    const existing = this.activeWorkers.get(ticketId)
    if (existing !== undefined) {
      if (existing.handle === handle) return existing
      existing.cleanup()
    }
    const runtimeCtx = this.runtimeCtx
    const disposers: (() => void)[] = []
    let currentStep = this.getTicketRow(ticketId)?.progress_step ?? 0
    let lastMilestone = this.getTicketRow(ticketId)?.progress_summary ?? ''
    let lastMilestoneEmitAt = 0
    const MIN_MILESTONE_INTERVAL_MS = 15_000
    const heartbeatMs = this.options.progressHeartbeatMs ?? 180_000

    const recordProgress = (step: number, summary: string, forceEmit: boolean): void => {
      if (this.closed || this.disposing || this.db === undefined) return
      const now = Date.now()
      currentStep = Math.max(currentStep, step)
      const cleanSummary = summary.trim()
      if (cleanSummary !== '') lastMilestone = clipText(cleanSummary, 160)
      try {
        this.db.prepare(`
          UPDATE ray_tickets
          SET progress_step = ?, progress_summary = ?, last_progress_at = ?, updated_at = ?
          WHERE ticket_id = ? AND status = 'running'
        `).run(currentStep, lastMilestone || null, now, now, ticketId)
      } catch { /* best-effort */ }
      if (!forceEmit && now - lastMilestoneEmitAt < MIN_MILESTONE_INTERVAL_MS) return
      const snap = this.getTicket(ticketId)
      if (snap === undefined || snap.status !== 'running') return
      lastMilestoneEmitAt = now
      this.emitWorkerProgress(snap, {
        kind: 'step',
        text: this.formatWorkerProgressStepText(snap, currentStep, lastMilestone),
      })
    }

    if (runtimeCtx !== undefined) {
      disposers.push(runtimeCtx.on('session/event', (session, event) => {
        if (session !== handle.agent.session) return
        if (event.type === 'step/start') {
          const stepNum = Number(event.data.step)
          if (Number.isSafeInteger(stepNum) && stepNum > 0) {
            recordProgress(stepNum, lastMilestone, stepNum === 1)
          }
        } else if (event.type === 'tool/call') {
          const toolName = typeof event.data.name === 'string' ? event.data.name.trim() : ''
          if (toolName !== '') {
            recordProgress(Math.max(1, currentStep), `执行工具 ${toolName}`, false)
          }
        }
        if (event.type === 'turn/end' || event.type === 'assistant/message') {
          this.syncTokenUsage(ticketId, handle.agent)
        }
        if (event.type === 'turn/end') {
          void this.reconcileWorkerSettlement(ticketId, handle.agent)
        }
      }))
      disposers.push(runtimeCtx.on('agent/status', ({ agent, status }) => {
        if (agent !== handle.agent || status !== 'idle') return
        void this.reconcileWorkerSettlement(ticketId, handle.agent)
      }))
    }
    let heartbeatTimer: ReturnType<typeof setInterval> | undefined
    const stopHeartbeat = (): void => {
      if (heartbeatTimer !== undefined) {
        clearInterval(heartbeatTimer)
        heartbeatTimer = undefined
      }
    }
    if (heartbeatMs > 0) {
      heartbeatTimer = setInterval(() => {
        if (this.closed || this.disposing || this.db === undefined) return
        const snap = this.getTicket(ticketId)
        if (snap === undefined || snap.status !== 'running') {
          stopHeartbeat()
          return
        }
        const now = Date.now()
        lastMilestoneEmitAt = now
        try {
          this.db.prepare("UPDATE ray_tickets SET last_progress_at = ? WHERE ticket_id = ? AND status = 'running'")
            .run(now, ticketId)
          this.appendEvent(ticketId, 'progress', {
            step: currentStep,
            summary: lastMilestone || '推进中',
          }, now)
        } catch { /* best-effort */ }
        this.emitWorkerProgress(snap, {
          kind: 'step',
          text: this.formatWorkerProgressStepText(snap, currentStep, lastMilestone || '推进中'),
        })
      }, heartbeatMs)
      heartbeatTimer.unref?.()
      disposers.push(stopHeartbeat)
    }
    const tracked: TrackedWorker = {
      ticketId,
      handle,
      stopHeartbeat,
      pendingFollowups: 0,
      cleanup: () => {
        for (const dispose of disposers) {
          try { dispose() } catch {}
        }
      },
    }
    this.activeWorkers.set(ticketId, tracked)
    return tracked
  }

  private syncSessionTokenUsage(ticketId: string, sessionId: string, events: readonly SessionEvent[]): number {
    if (this.closed || this.db === undefined) return 0
    const sessionTokens = extractUsageTokens(events)
    if (sessionTokens <= 0) {
      const existing = this.getTicketRow(ticketId)
      return existing?.used_tokens ?? 0
    }
    const now = Date.now()
    this.db.prepare(`
      INSERT INTO ray_ticket_session_usage (ticket_id, session_id, used_tokens, updated_at)
      VALUES (?, ?, ?, ?)
      ON CONFLICT(ticket_id, session_id) DO UPDATE SET
        used_tokens = MAX(used_tokens, excluded.used_tokens),
        updated_at = excluded.updated_at
    `).run(ticketId, sessionId, sessionTokens, now)
    const sumRow = this.db.prepare('SELECT COALESCE(SUM(used_tokens), 0) AS total FROM ray_ticket_session_usage WHERE ticket_id = ?')
      .get(ticketId) as { total: number } | undefined
    const totalUsed = Math.max(0, Math.trunc(sumRow?.total ?? sessionTokens))
    this.db.prepare('UPDATE ray_tickets SET used_tokens = MAX(used_tokens, ?), updated_at = ? WHERE ticket_id = ?')
      .run(totalUsed, now, ticketId)
    return Math.max(totalUsed, this.getTicketRow(ticketId)?.used_tokens ?? 0)
  }

  private syncTokenUsage(ticketId: string, agent: Agent): void {
    this.syncSessionTokenUsage(ticketId, String(agent.session.id), agent.session.snapshotEvents())
  }

  private async reconcileWorkerSettlement(ticketId: string, agent: Agent): Promise<void> {
    if (this.closed || this.disposing || this.db === undefined) return
    const tracked = this.activeWorkers.get(ticketId)
    const row = this.getTicketRow(ticketId)
    if (row === undefined || row.status !== 'running') return
    if (tracked !== undefined && tracked.pendingFollowups > 0) return
    if (agent.status !== 'idle' || agent.inbox.nextTurn.length > 0 || agent.inbox.nextStep.length > 0) return

    const events = agent.session.snapshotEvents()
    const turnState = inspectTurnState(events)
    if (!turnState.settledCompleted && turnState.turnEndKind === undefined) return

    const now = Date.now()
    const usedTokens = Math.max(row.used_tokens, this.syncSessionTokenUsage(ticketId, String(agent.session.id), events))
    const assistantText = extractLastAssistantText(agent)
    const workerScope = this.options.policy.resolveTurnIsolationScope?.(String(agent.session.id))
    const finalTainted = row.tainted === 1 || workerScope?.tainted === true

    // Independent Body Kernel completion verifier (`done` / `continue` / `blocked`).
    const judge = this.options.workerCompletionJudge
    if (turnState.settledCompleted && judge?.enabled === true) {
      const judgeResult = judge.evaluate({
        ticketId: row.ticket_id,
        title: row.title,
        objective: row.objective,
        scopeSummary: row.scope_summary,
        assistantText,
        ...(turnState.turnEndKind === undefined ? {} : { turnEndKind: turnState.turnEndKind }),
        ...(turnState.errorMessage === undefined ? {} : { errorMessage: turnState.errorMessage }),
        events,
        verificationRound: Number.isFinite(row.verification_round) ? Math.max(0, Math.trunc(row.verification_round)) : 0,
        maxVerificationRounds: judge.maxRounds,
        usedTokens,
        ...(row.token_budget === null ? {} : { tokenBudget: row.token_budget }),
      })
      if (judgeResult !== undefined && judgeResult.verdict === 'continue') {
        const lane = row.lane === 'free' ? 'free' : 'owner'
        let budgetAllowed = true
        try {
          this.assertEnergyBudget(lane, 1)
        } catch {
          budgetAllowed = false
        }
        if (budgetAllowed && tracked !== undefined) {
          const nextRound = (Number.isFinite(row.verification_round) ? Math.max(0, Math.trunc(row.verification_round)) : 0) + 1
          const bumped = this.db.prepare(`
            UPDATE ray_tickets
            SET verification_round = ?, revision = revision + 1, used_tokens = ?, updated_at = ?
            WHERE ticket_id = ? AND status = 'running' AND verification_round = ?
          `).run(nextRound, usedTokens, now, ticketId, row.verification_round ?? 0)
          if (Number(bumped.changes) === 0) return
          this.appendEvent(ticketId, 'verification_continue', {
            round: nextRound,
            maxRounds: judge.maxRounds,
            code: judgeResult.code,
            reason: clipText(judgeResult.reason, 300),
          }, now)
          const continuingSnap = this.getTicket(ticketId)
          if (continuingSnap !== undefined) {
            this.emitWorkerProgress(continuingSnap, {
              kind: 'step',
              text: this.formatWorkerProgressStepText(
                continuingSnap,
                continuingSnap.progressStep,
                `独立验收补验（第 ${nextRound}/${judge.maxRounds} 轮）：${clipText(judgeResult.reason, 60)}`,
              ),
            })
            this.options.onTicketUpdated?.(continuingSnap)
          }
          const guidance = judgeResult.followupGuidance ?? judgeResult.reason
          tracked.pendingFollowups += 1
          try {
            agent.followup(createUserMessage({
              content: [{
                type: 'text',
                text: `[独立完成裁判反馈 第 ${nextRound}/${judge.maxRounds} 轮] 尚未通过完成校验（${judgeResult.code}）：${judgeResult.reason}\n${guidance}`,
              }],
              source: { kind: 'ray-worker', ticketId: row.ticket_id, action: 'followup' },
            }))
          } finally {
            tracked.pendingFollowups = Math.max(0, tracked.pendingFollowups - 1)
          }
          return
        }
        // Budget exhausted or worker handle missing -> escalate cleanly to owner handback (`blocked`).
        const blockerReason = budgetAllowed
          ? judgeResult.reason
          : `能量预算不足，无法继续自动补验（${judgeResult.reason}）`
        const draftBlocked = rowToSnapshot({
          ...row,
          status: 'handed_back',
          handback_count: row.handback_count + 1,
          revision: row.revision + 1,
          used_tokens: usedTokens,
          handback_reason: blockerReason,
          result_summary: assistantText !== '' ? clipText(assistantText) : (row.result_summary ?? blockerReason),
          error_message: null,
          tainted: finalTainted ? 1 : 0,
          updated_at: now,
          completed_at: now,
        })
        const blockedNarration = buildNaturalNarration(draftBlocked)
        const updatedBlocked = this.db.prepare(`
          UPDATE ray_tickets
          SET status = 'handed_back', handback_count = handback_count + 1, revision = revision + 1,
              used_tokens = ?, handback_reason = ?, result_summary = ?, error_message = NULL,
              narration_text = ?, narration_sent = 0, front_narrated = 0, tainted = ?,
              updated_at = ?, completed_at = ?
          WHERE ticket_id = ? AND status = 'running'
        `).run(usedTokens, blockerReason, draftBlocked.resultSummary ?? null, blockedNarration, finalTainted ? 1 : 0, now, now, ticketId)
        if (Number(updatedBlocked.changes) === 0) return
        this.appendEvent(ticketId, 'handed_back', {
          judgeCode: budgetAllowed ? judgeResult.code : 'energy-budget-exhausted',
          reason: clipText(blockerReason, 300),
        }, now)
        const activeBlocked = this.activeWorkers.get(ticketId)
        if (activeBlocked !== undefined) activeBlocked.stopHeartbeat()
        const finalizedBlocked = this.getTicket(ticketId)
        if (finalizedBlocked !== undefined) {
          this.emitWorkerProgress(finalizedBlocked, { kind: 'paused' })
          this.options.onTicketUpdated?.(finalizedBlocked)
          try { this.options.wakeFrontOnHandback?.(finalizedBlocked) } catch {}
          await this.tryPublishNarration(finalizedBlocked)
        }
        void this.drainQueuedWorkers().catch(() => {})
        return
      }
      if (judgeResult !== undefined && judgeResult.verdict === 'blocked') {
        const blockerReason = judgeResult.reason
        const draftBlocked = rowToSnapshot({
          ...row,
          status: 'handed_back',
          handback_count: row.handback_count + 1,
          revision: row.revision + 1,
          used_tokens: usedTokens,
          handback_reason: blockerReason,
          result_summary: assistantText !== '' ? clipText(assistantText) : (row.result_summary ?? blockerReason),
          error_message: null,
          tainted: finalTainted ? 1 : 0,
          updated_at: now,
          completed_at: now,
        })
        const blockedNarration = buildNaturalNarration(draftBlocked)
        const updatedBlocked = this.db.prepare(`
          UPDATE ray_tickets
          SET status = 'handed_back', handback_count = handback_count + 1, revision = revision + 1,
              used_tokens = ?, handback_reason = ?, result_summary = ?, error_message = NULL,
              narration_text = ?, narration_sent = 0, front_narrated = 0, tainted = ?,
              updated_at = ?, completed_at = ?
          WHERE ticket_id = ? AND status = 'running'
        `).run(usedTokens, blockerReason, draftBlocked.resultSummary ?? null, blockedNarration, finalTainted ? 1 : 0, now, now, ticketId)
        if (Number(updatedBlocked.changes) === 0) return
        this.appendEvent(ticketId, 'handed_back', {
          judgeCode: judgeResult.code,
          reason: clipText(blockerReason, 300),
        }, now)
        const activeBlocked = this.activeWorkers.get(ticketId)
        if (activeBlocked !== undefined) activeBlocked.stopHeartbeat()
        const finalizedBlocked = this.getTicket(ticketId)
        if (finalizedBlocked !== undefined) {
          this.emitWorkerProgress(finalizedBlocked, { kind: 'paused' })
          this.options.onTicketUpdated?.(finalizedBlocked)
          try { this.options.wakeFrontOnHandback?.(finalizedBlocked) } catch {}
          await this.tryPublishNarration(finalizedBlocked)
        }
        void this.drainQueuedWorkers().catch(() => {})
        return
      }
    }

    const nextStatus: RayWorkerTicketStatus = turnState.settledCompleted ? 'completed' : 'failed'
    const resultSummary = assistantText !== '' ? clipText(assistantText) : row.result_summary
    const errorMessage = nextStatus === 'failed'
      ? (turnState.errorMessage ?? `turn ended with ${turnState.turnEndKind ?? 'unknown'}`)
      : null

    const draft = rowToSnapshot({
      ...row,
      status: nextStatus,
      revision: row.revision + 1,
      used_tokens: usedTokens,
      result_summary: resultSummary ?? null,
      error_message: errorMessage,
      tainted: finalTainted ? 1 : 0,
      updated_at: now,
      completed_at: now,
    })
    const narration = buildNaturalNarration(draft)
    const updated = this.db.prepare(`
      UPDATE ray_tickets
      SET status = ?, revision = revision + 1, used_tokens = ?, result_summary = ?, error_message = ?, narration_text = ?, tainted = ?, updated_at = ?, completed_at = ?
      WHERE ticket_id = ? AND status = 'running'
    `).run(nextStatus, usedTokens, resultSummary ?? null, errorMessage, narration, finalTainted ? 1 : 0, now, now, ticketId)
    if (Number(updated.changes) === 0) return

    this.appendEvent(ticketId, nextStatus === 'completed' ? 'completed' : 'failed', {
      usedTokens,
      ...(turnState.turnEndKind === undefined ? {} : { turnEndKind: turnState.turnEndKind }),
      ...(errorMessage === null ? {} : { errorMessage }),
    }, now)

    const finalized = this.getTicket(ticketId)
    const active = this.activeWorkers.get(ticketId)
    if (active !== undefined) {
      active.stopHeartbeat()
    }
    if (finalized !== undefined) {
      try {
        const raySelf = this.options.getRaySelf()
        if (raySelf?.recordGrowthEvent) {
          const elapsedMs = Math.max(1, now - row.created_at)
          raySelf.recordGrowthEvent({
            category: 'owner-task',
            metricKey: 'worker-ticket',
            subjectId: ticketId,
            detail: { status: nextStatus },
          })
          raySelf.recordGrowthEvent({
            category: 'latency-ms',
            metricKey: 'worker-ticket',
            value: elapsedMs,
            subjectId: ticketId,
          })
        }
      } catch { /* ignore */ }
      this.emitWorkerProgress(
        finalized,
        nextStatus === 'completed' ? { kind: 'completed' } : { kind: 'failed', code: 'worker-failed' },
      )
      this.options.onTicketUpdated?.(finalized)
      await this.tryPublishNarration(finalized)
    }
    void this.drainQueuedWorkers().catch(() => {})
  }

  private async tryPublishNarration(ticket: RayWorkerTicketSnapshot): Promise<void> {
    if (this.closed || this.disposing || this.db === undefined || ticket.narrationSent || !ticket.narrationText) return
    let sent = false
    try {
      sent = await this.options.publishNarration(ticket)
    } catch {
      sent = false
    }
    if (sent && !this.closed && this.db !== undefined) {
      const now = Date.now()
      this.db.prepare('UPDATE ray_tickets SET narration_sent = 1, updated_at = ? WHERE ticket_id = ?')
        .run(now, ticket.ticketId)
      this.appendEvent(ticket.ticketId, 'narrated', { channel: ticket.sourceChannel ?? 'unknown' }, now)
      const latest = this.getTicket(ticket.ticketId)
      if (latest !== undefined) this.options.onTicketUpdated?.(latest)
    }
  }

  private maxConcurrentWorkers(): number {
    const snap = this.options.getRaySelf()?.energySnapshot?.()
    return Math.max(1, Math.trunc(snap?.maxConcurrentWorkers ?? 4))
  }

  private assertEnergyBudget(lane: 'owner' | 'free', tokenBudget: number | null): void {
    const raySelf = this.options.getRaySelf()
    const requestedTokens = Math.max(1, tokenBudget ?? 1)
    if (lane === 'free') {
      const freeCheck = raySelf?.checkFreeEnergyBudget?.(requestedTokens)
      if (freeCheck !== undefined && !freeCheck.allowed) {
        throw new Error(`assistant-delivery: free energy budget exhausted (${freeCheck.reason})`)
      }
      return
    }
    const ownerCheck = raySelf?.checkOwnerEnergyBudget?.(requestedTokens)
    if (ownerCheck !== undefined && !ownerCheck.allowed) {
      throw new Error(`assistant-delivery: owner energy budget exhausted (${ownerCheck.reason})`)
    }
  }

  private assertDispatchCapacityAndBudget(lane: 'owner' | 'free', tokenBudget: number | null): void {
    const db = this.assertOpen()
    const maxWorkers = this.maxConcurrentWorkers()
    const runningCount = (db.prepare("SELECT COUNT(*) AS c FROM ray_tickets WHERE status = 'running'").get() as { c: number }).c
    if (runningCount >= maxWorkers) {
      throw new Error(`assistant-delivery: maxConcurrentWorkers (${maxWorkers}) reached with ${runningCount} active workers`)
    }
    this.assertEnergyBudget(lane, tokenBudget)
  }

  private async pauseFreeWorkerForPreemption(freeRow: RayWorkerTicketRow, preemptedByTicketId: string): Promise<boolean> {
    if (this.closed || this.disposing || this.db === undefined) return false
    const now = Date.now()
    const changed = this.withWriteTransaction(txDb => {
      const res = txDb.prepare(`
        UPDATE ray_tickets
        SET status = 'paused', revision = revision + 1, updated_at = ?
        WHERE ticket_id = ? AND status = 'running' AND lane = 'free'
      `).run(now, freeRow.ticket_id)
      if (Number(res.changes) === 0) return false
      this.appendEvent(freeRow.ticket_id, 'paused', {
        reason: 'preempted-by-urgent-owner-ticket',
        preemptedByTicketId,
      }, now)
      return true
    })
    if (!changed) return false
    const tracked = this.activeWorkers.get(freeRow.ticket_id)
    if (tracked !== undefined) {
      this.activeWorkers.delete(freeRow.ticket_id)
      tracked.cleanup()
      try {
        tracked.handle.agent.cancel({ kind: 'hook', reason: 'ray-urgent-owner-preempt' })
      } catch { /* best-effort */ }
      try { await tracked.handle.dispose() } catch { /* best-effort */ }
    }
    const pausedSnap = this.getTicket(freeRow.ticket_id)
    if (pausedSnap !== undefined) {
      this.emitWorkerProgress(pausedSnap, { kind: 'paused' })
      this.options.onTicketUpdated?.(pausedSnap)
    }
    return true
  }

  private async startWorkerHandleForTicket(
    initial: RayWorkerTicketSnapshot,
    mode: 'dispatch' | 'resume-paused',
  ): Promise<RayWorkerTicketSnapshot> {
    const ctx = this.runtimeCtx
    const agents = ctx?.get('agents')
    const sessions = ctx?.get('sessions')
    if (ctx === undefined || agents === undefined || sessions === undefined) {
      throw new Error('assistant-delivery: agent runtime is unavailable for persistent worker dispatch')
    }
    const frozenWritableRoots = initial.frozenWritableRoots ?? [initial.workspace]
    this.options.policy.setSessionIsolationBinding?.(initial.sessionId, {
      boundWorkspace: initial.workspace,
      frozenWritableRoots,
    })
    if (initial.tainted) {
      this.options.policy.markSessionTaint?.(initial.sessionId, {
        source: 'worker-tainted',
        inherited: true,
      })
    }
    let current = initial
    const agentPresets = this.options.getAgentPresets()
    const presetId = agentPresets === undefined
      ? current.agentPreset
      : (await agentPresets.resolve(current.agentPreset)).id
    if (presetId !== current.agentPreset) {
      this.withWriteTransaction(txDb => {
        txDb.prepare('UPDATE ray_tickets SET agent_preset = ? WHERE ticket_id = ?').run(presetId, current.ticketId)
      })
      current = this.getTicket(current.ticketId) ?? current
    }
    const route = await this.resolveWorkerExecutionRoute({
      provider: current.provider,
      model: current.model,
      ...(current.reasoningEffort === undefined ? {} : { reasoningEffort: current.reasoningEffort }),
    })
    const handle = mode === 'resume-paused'
      ? await agents.resume({
          resumeSessionId: SessionId(current.sessionId),
          agentOptions: {
            provider: route.provider,
            model: route.model,
            maxTokens: this.options.maxOutputTokens,
          },
          setup: async (agentCtx, preparedAgent) => {
            await this.setupWorkerAgent(agentCtx, preparedAgent, current, presetId, agentPresets)
          },
        })
      : await agents.create({
          sessionId: SessionId(current.sessionId),
          meta: {
            cwd: current.workspace,
            agentPreset: presetId,
          },
          agentOptions: {
            provider: route.provider,
            model: route.model,
            maxTokens: this.options.maxOutputTokens,
          },
          setup: async (agentCtx, preparedAgent) => {
            await this.setupWorkerAgent(agentCtx, preparedAgent, current, presetId, agentPresets)
          },
        })
    const tracked = this.observeWorkerHandle(current.ticketId, handle)
    await sessions.flush(handle.agent.session)
    this.emitWorkerProgress(current, { kind: 'started' })
    this.emitWorkerProgress(current, {
      kind: 'step',
      text: this.formatWorkerProgressStepText(current, current.progressStep, mode === 'resume-paused' ? '已恢复执行' : '已启动'),
    })
    const promptObjective = current.tainted
      ? wrapQuarantinedData('untrusted', { kind: 'worker-dispatch', ticket_id: current.ticketId }, current.objective)
      : current.objective
    const promptScope = current.tainted
      ? wrapQuarantinedData('untrusted', { kind: 'worker-dispatch-scope', ticket_id: current.ticketId }, current.scopeSummary)
      : current.scopeSummary
    const promptText = mode === 'resume-paused'
      ? `高优先级任务已空出槽位，请从上次进度继续完成工单「${current.title}」（${current.ticketId}）；如已不再适用或超出边界，请调用 ticket_handback。`
      : [
          `请作为文鳐的持久后台 Worker 执行以下工单（${current.ticketId}）：`,
          `标题：${current.title}`,
          `目标：${promptObjective}`,
          `范围边界：${promptScope}`,
          '请独立完成并给出清晰可向主人转述的最终结论；如果发现范围明显超出或需主人重新决策，请调用 ticket_handback。',
        ].join('\n')
    tracked.pendingFollowups += 1
    try {
      handle.agent.followup(createUserMessage({
        content: [{ type: 'text', text: promptText }],
        source: { kind: 'ray-worker', ticketId: current.ticketId, action: mode === 'resume-paused' ? 'resume' : 'dispatch' },
      }))
    } finally {
      tracked.pendingFollowups = Math.max(0, tracked.pendingFollowups - 1)
    }
    this.options.onTicketUpdated?.(current)
    return current
  }

  async drainQueuedWorkers(): Promise<number> {
    if (this.closed || this.disposing || this.db === undefined || this.runtimeCtx === undefined) return 0
    if (this.drainingQueuePromise !== undefined) {
      await this.drainingQueuePromise
      return 0
    }
    let started = 0
    const flight = (async () => {
      while (!this.closed && !this.disposing && this.db !== undefined) {
        const maxWorkers = this.maxConcurrentWorkers()
        const runningCount = (this.db.prepare("SELECT COUNT(*) AS c FROM ray_tickets WHERE status = 'running'").get() as { c: number }).c
        if (runningCount >= maxWorkers) break
        const nextRow = this.db.prepare(`
          SELECT * FROM ray_tickets
          WHERE status IN ('queued', 'paused')
          ORDER BY
            CASE WHEN lane = 'owner' THEN 1 ELSE 0 END DESC,
            CASE priority WHEN 'urgent' THEN 3 WHEN 'normal' THEN 2 ELSE 1 END DESC,
            CASE WHEN status = 'paused' THEN 1 ELSE 0 END DESC,
            created_at ASC,
            ticket_id ASC
          LIMIT 1
        `).get() as RayWorkerTicketRow | undefined
        if (nextRow === undefined) break
        const lane = nextRow.lane === 'free' ? 'free' : 'owner'
        try {
          this.assertEnergyBudget(lane, nextRow.token_budget)
        } catch {
          break
        }
        const wasPaused = nextRow.status === 'paused'
        const now = Date.now()
        const claimed = this.withWriteTransaction(txDb => {
          const curRunning = (txDb.prepare("SELECT COUNT(*) AS c FROM ray_tickets WHERE status = 'running'").get() as { c: number }).c
          if (curRunning >= this.maxConcurrentWorkers()) return undefined
          const res = txDb.prepare(`
            UPDATE ray_tickets
            SET status = 'running', revision = revision + 1, updated_at = ?
            WHERE ticket_id = ? AND status IN ('queued', 'paused')
          `).run(now, nextRow.ticket_id)
          if (Number(res.changes) === 0) return undefined
          this.appendEvent(nextRow.ticket_id, wasPaused ? 'resumed' : 'dispatched', {
            fromStatus: nextRow.status,
            priority: normalizePriority(nextRow.priority),
            lane,
          }, now)
          return this.getTicket(nextRow.ticket_id)
        })
        if (claimed === undefined) break
        try {
          await this.startWorkerHandleForTicket(claimed, wasPaused ? 'resume-paused' : 'dispatch')
          started += 1
        } catch (error) {
          const failedAt = Date.now()
          const msg = error instanceof Error ? error.message : String(error)
          try {
            this.withWriteTransaction(txDb => {
              txDb.prepare(`
                UPDATE ray_tickets
                SET status = 'failed', revision = revision + 1, error_message = ?, updated_at = ?, completed_at = ?
                WHERE ticket_id = ? AND status = 'running'
              `).run(msg, failedAt, failedAt, claimed.ticketId)
              this.appendEvent(claimed.ticketId, 'failed', { errorMessage: msg }, failedAt)
            })
            const failedSnap = this.getTicket(claimed.ticketId)
            if (failedSnap !== undefined) {
              this.emitWorkerProgress(failedSnap, { kind: 'failed', code: 'worker-start-failed' })
              this.options.onTicketUpdated?.(failedSnap)
            }
          } catch { /* ignore */ }
        }
      }
    })().finally(() => {
      if (this.drainingQueuePromise === flight) this.drainingQueuePromise = undefined
    })
    this.drainingQueuePromise = flight
    await flight
    return started
  }

  async dispatchTicket(
    frontAgent: Agent | undefined,
    input: {
      title: string
      objective: string
      scopeSummary?: string
      tokenBudget?: number
      lane?: 'owner' | 'free'
      priority?: RayWorkerTicketPriority
    },
  ): Promise<RayWorkerTicketSnapshot> {
    this.assertOpen()
    if (!this.options.isOwnerSessionAgent(frontAgent) || frontAgent === undefined) {
      throw new Error('assistant-delivery: ticket_dispatch requires an authenticated owner front session')
    }
    if (this.disposing) {
      throw new Error('assistant-delivery: worker ticket runtime is stopping')
    }
    if (input.tokenBudget !== undefined && (!Number.isSafeInteger(input.tokenBudget) || input.tokenBudget <= 0)) {
      throw new Error('assistant-delivery: ticket tokenBudget must be a positive safe integer')
    }
    const title = clipText(input.title, 200)
    const objective = input.objective.trim()
    const scopeSummary = input.scopeSummary?.trim() || title
    if (title === '' || objective === '') {
      throw new Error('assistant-delivery: ticket title and objective are required')
    }
    const tokenBudget = input.tokenBudget ?? null
    const lane = input.lane === 'free' ? 'free' : 'owner'
    const priority: RayWorkerTicketPriority = lane === 'free' ? 'low' : normalizePriority(input.priority)

    const ctx = this.runtimeCtx
    const agents = ctx?.get('agents')
    const sessions = ctx?.get('sessions')
    if (ctx === undefined || agents === undefined || sessions === undefined) {
      throw new Error('assistant-delivery: agent runtime is unavailable for persistent worker dispatch')
    }
    const frontSessionId = String(frontAgent.session.id)
    const binding = this.options.deliveryStore.getBindingBySession(frontSessionId)
    if (binding === undefined || binding.status !== 'active') {
      throw new Error('assistant-delivery: active conversation binding not found for front session')
    }
    const frozenRoute = this.resolveFrozenRoute(frontAgent, binding)
    const route = await this.resolveWorkerExecutionRoute(frozenRoute)
    if (this.disposing) {
      throw new Error('assistant-delivery: worker ticket runtime is stopping')
    }
    const frontTaint = this.inspectFrontTaintInheritance(frontSessionId, title, objective, scopeSummary)
    const frontTainted = frontTaint.tainted
    const provenanceJson = frontTaint.hasDirectFrontTurnTaint && frontTaint.taintSources.length > 0
      ? JSON.stringify({ inheritedFromFront: frontTaint.taintSources })
      : frontTaint.payloadCarriesUntrusted
        ? JSON.stringify({ untrustedPayload: true })
        : null
    const rawFrozen = this.options.resolveWritableRootsForDispatch?.(frontAgent, binding)
      ?? [binding.workspace, ...(this.options.policy.getExtraWritableRoots?.() ?? [])]
    const frozenWritableRoots = Object.freeze([...new Set(rawFrozen.filter(p => typeof p === 'string' && p.trim() !== ''))])
    const frozenWritableRootsJson = JSON.stringify(frozenWritableRoots)
    const now = Date.now()
    const ticketId = `tkt_${randomUUID().replaceAll('-', '').slice(0, 12)}`
    const sessionId = `ray_worker_${randomUUID()}`

    // Preempt a running free-lane autonomous worker when an urgent owner ticket hits the concurrency cap.
    this.assertEnergyBudget(lane, tokenBudget)
    if (lane === 'owner' && priority === 'urgent' && this.db !== undefined) {
      const runningCount = (this.db.prepare("SELECT COUNT(*) AS c FROM ray_tickets WHERE status = 'running'").get() as { c: number }).c
      if (runningCount >= this.maxConcurrentWorkers()) {
        const freeRunning = this.db.prepare(
          "SELECT * FROM ray_tickets WHERE status = 'running' AND lane = 'free' ORDER BY created_at DESC LIMIT 1",
        ).get() as RayWorkerTicketRow | undefined
        if (freeRunning !== undefined) {
          await this.pauseFreeWorkerForPreemption(freeRunning, ticketId)
        }
      }
    }

    const inserted = this.withWriteTransaction(txDb => {
      this.assertEnergyBudget(lane, tokenBudget)
      const runningCount = (txDb.prepare("SELECT COUNT(*) AS c FROM ray_tickets WHERE status = 'running'").get() as { c: number }).c
      const shouldQueue = runningCount >= this.maxConcurrentWorkers()
      const initialStatus: RayWorkerTicketStatus = shouldQueue ? 'queued' : 'running'
      txDb.prepare(`
        INSERT INTO ray_tickets (
          ticket_id, session_id, title, objective, scope_summary, status, priority, lane,
          handback_count, revision, source_binding_id, source_channel, source_account, source_chat,
          principal_id, workspace, frozen_writable_roots_json, agent_preset, provider, model, reasoning_effort,
          token_budget, used_tokens, tainted, provenance_json, created_at, updated_at
        ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, 0, 1, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, 0, ?, ?, ?, ?)
      `).run(
        ticketId,
        sessionId,
        title,
        objective,
        scopeSummary,
        initialStatus,
        priority,
        lane,
        binding.id,
        binding.conversation.channel,
        binding.conversation.account,
        binding.conversation.chat,
        externalPrincipalId(binding.principal),
        binding.workspace,
        frozenWritableRootsJson,
        binding.agentPreset,
        route.provider,
        route.model,
        route.reasoningEffort ?? null,
        tokenBudget,
        frontTainted ? 1 : 0,
        provenanceJson,
        now,
        now,
      )
      this.appendEvent(ticketId, shouldQueue ? 'queued' : 'dispatched', {
        sourceBindingId: binding.id,
        sourceChannel: binding.conversation.channel,
        provider: route.provider,
        model: route.model,
        priority,
        lane,
        frozenWritableRoots,
        tainted: frontTainted,
      }, now)
      return { snapshot: this.getTicket(ticketId)!, shouldQueue }
    })

    if (inserted.shouldQueue) {
      this.options.onTicketUpdated?.(inserted.snapshot)
      return inserted.snapshot
    }

    try {
      return await this.startWorkerHandleForTicket(inserted.snapshot, 'dispatch')
    } catch (error) {
      const failedAt = Date.now()
      const msg = error instanceof Error ? error.message : String(error)
      try {
        this.withWriteTransaction(txDb => {
          txDb.prepare(`
            UPDATE ray_tickets
            SET status = 'failed', revision = revision + 1, error_message = ?, updated_at = ?, completed_at = ?
            WHERE ticket_id = ? AND status = 'running'
          `).run(msg, failedAt, failedAt, ticketId)
          this.appendEvent(ticketId, 'failed', { errorMessage: msg }, failedAt)
        })
      } catch {
        // Best-effort cleanup if runtime closed concurrently.
      }
      void this.drainQueuedWorkers().catch(() => {})
      throw error
    }
  }

  async cancelTicket(
    frontAgent: Agent | undefined,
    input: { ticketId: string; reason?: string },
  ): Promise<RayWorkerTicketSnapshot> {
    this.assertOpen()
    if (!this.options.isOwnerSessionAgent(frontAgent) || frontAgent === undefined) {
      throw new Error('assistant-delivery: ticket_cancel requires an authenticated owner front session')
    }
    const cleanTicketId = input.ticketId.trim()
    if (cleanTicketId === '') {
      throw new Error('assistant-delivery: ticketId is required to cancel a worker ticket')
    }
    const reason = input.reason?.trim() || '由主人主动取消'
    const now = Date.now()
    let previousStatus: RayWorkerTicketStatus | undefined
    const cancelledRow = this.withWriteTransaction(txDb => {
      const current = this.getTicketRow(cleanTicketId)
      if (current === undefined) {
        throw new Error(`assistant-delivery: unknown worker ticket ${cleanTicketId}`)
      }
      previousStatus = current.status as RayWorkerTicketStatus
      if (current.status === 'completed' || current.status === 'cancelled' || current.status === 'failed') {
        return current
      }
      const narration = `后台任务「${current.title}」已取消（${clipText(reason, 160)}）。`
      txDb.prepare(`
        UPDATE ray_tickets
        SET status = 'cancelled', revision = revision + 1, error_message = ?, narration_text = ?,
            narration_sent = 1, front_narrated = 1, updated_at = ?, completed_at = ?
        WHERE ticket_id = ?
      `).run(reason, narration, now, now, cleanTicketId)
      this.appendEvent(cleanTicketId, 'cancelled', { reason: clipText(reason, 200) }, now)
      return this.getTicketRow(cleanTicketId)!
    })
    const tracked = this.activeWorkers.get(cleanTicketId)
    if (tracked !== undefined) {
      this.activeWorkers.delete(cleanTicketId)
      tracked.cleanup()
      try {
        tracked.handle.agent.cancel({ kind: 'user' })
      } catch { /* best-effort */ }
      try { await tracked.handle.dispose() } catch { /* best-effort */ }
    }
    const snap = this.getTicket(cleanTicketId) ?? rowToSnapshot(cancelledRow)
    if (previousStatus === 'running' || previousStatus === 'paused') {
      this.emitWorkerProgress(snap, { kind: 'failed', code: 'user-stopped' })
    }
    this.options.onTicketUpdated?.(snap)
    void this.drainQueuedWorkers().catch(() => {})
    return snap
  }

  async followupTicket(
    frontAgent: Agent | undefined,
    input: {
      ticketId: string
      message: string
      mode?: 'steer' | 'followup'
    },
  ): Promise<{
    readonly ticket: RayWorkerTicketSnapshot
    readonly deliveryMode: 'steer' | 'followup'
  }> {
    this.assertOpen()
    if (!this.options.isOwnerSessionAgent(frontAgent) || frontAgent === undefined) {
      throw new Error('assistant-delivery: ticket_followup requires an authenticated owner front session')
    }
    const cleanTicketId = input.ticketId.trim()
    const messageText = input.message.trim()
    if (messageText === '') {
      throw new Error('assistant-delivery: follow-up message cannot be empty')
    }
    const ctx = this.runtimeCtx
    const agents = ctx?.get('agents')
    if (ctx === undefined || agents === undefined) {
      throw new Error('assistant-delivery: agent runtime is unavailable for worker follow-up')
    }

    while (this.activeWorkers.get(cleanTicketId) === undefined) {
      const inFlightRevival = this.revivingTickets.get(cleanTicketId)
      if (inFlightRevival === undefined) break
      await inFlightRevival.catch(() => {})
    }

    const now = Date.now()
    const frontBinding = this.options.deliveryStore.getBindingBySession(String(frontAgent.session.id))
    let row!: RayWorkerTicketRow
    let priorRow!: RayWorkerTicketRow
    let wasRunning = false
    let ticketLane: 'owner' | 'free' = 'owner'
    let tracked = this.activeWorkers.get(cleanTicketId)

    let queuedOnlyTicket: RayWorkerTicketSnapshot | undefined
    this.withWriteTransaction(txDb => {
      const current = this.getTicketRow(cleanTicketId)
      if (current === undefined) {
        throw new Error(`assistant-delivery: unknown worker ticket ${input.ticketId}`)
      }
      if (current.status === 'cancelled') {
        throw new Error(`assistant-delivery: worker ticket ${cleanTicketId} was cancelled and cannot accept follow-ups`)
      }
      if (current.status === 'queued') {
        const nextObjective = `${current.objective}\n\n[主人补充说明] ${messageText}`
        txDb.prepare(`
          UPDATE ray_tickets
          SET objective = ?, revision = revision + 1, updated_at = ?,
              source_binding_id = COALESCE(?, source_binding_id),
              source_channel = COALESCE(?, source_channel),
              source_account = COALESCE(?, source_account),
              source_chat = COALESCE(?, source_chat)
          WHERE ticket_id = ? AND status = 'queued'
        `).run(
          nextObjective,
          now,
          frontBinding?.id ?? null,
          frontBinding?.conversation.channel ?? null,
          frontBinding?.conversation.account ?? null,
          frontBinding?.conversation.chat ?? null,
          current.ticket_id,
        )
        this.appendEvent(current.ticket_id, 'followup', {
          mode: 'queued-append',
          message: clipText(messageText, 400),
        }, now)
        queuedOnlyTicket = this.getTicket(current.ticket_id)!
        return
      }
      row = current
      priorRow = { ...current }
      wasRunning = current.status === 'running'
      ticketLane = current.lane === 'free' ? 'free' : 'owner'
      if (!wasRunning) {
        this.assertDispatchCapacityAndBudget(ticketLane, current.token_budget)
        const updated = txDb.prepare(`
          UPDATE ray_tickets
          SET status = 'running', revision = revision + 1, handback_reason = NULL, error_message = NULL,
              narration_sent = 0, front_narrated = 0, completed_at = NULL, updated_at = ?,
              source_binding_id = COALESCE(?, source_binding_id),
              source_channel = COALESCE(?, source_channel),
              source_account = COALESCE(?, source_account),
              source_chat = COALESCE(?, source_chat)
          WHERE ticket_id = ? AND status != 'running'
        `).run(
          now,
          frontBinding?.id ?? null,
          frontBinding?.conversation.channel ?? null,
          frontBinding?.conversation.account ?? null,
          frontBinding?.conversation.chat ?? null,
          current.ticket_id,
        )
        if (Number(updated.changes) !== 1) {
          throw new Error(`assistant-delivery: concurrent worker state transition on ${current.ticket_id}`)
        }
      } else if (frontBinding !== undefined) {
        // Allow owner interruptions from any surface to also update the latest narration target.
        txDb.prepare(`
          UPDATE ray_tickets
          SET source_binding_id = ?, source_channel = ?, source_account = ?, source_chat = ?, updated_at = ?
          WHERE ticket_id = ?
        `).run(
          frontBinding.id,
          frontBinding.conversation.channel,
          frontBinding.conversation.account,
          frontBinding.conversation.chat,
          now,
          current.ticket_id,
        )
      }
      if (tracked === undefined) {
        const existingAgent = agents.get(SessionId(current.session_id))
        if (existingAgent !== undefined) {
          this.options.getRaySelf()?.setSessionRole?.(
            current.session_id,
            ticketLane === 'free' ? 'worker-free' : 'worker',
          )
          tracked = this.observeWorkerHandle(current.ticket_id, {
            agent: existingAgent,
            dispose: async () => {},
          })
        }
      }
    })
    if (queuedOnlyTicket !== undefined) {
      this.options.onTicketUpdated?.(queuedOnlyTicket)
      return { ticket: queuedOnlyTicket, deliveryMode: 'followup' }
    }

    if (tracked === undefined) {
      const revivePromise = (async (): Promise<TrackedWorker> => {
        const resolvedRoute = await this.resolveWorkerExecutionRoute({
          provider: row.provider,
          model: row.model,
          ...(row.reasoning_effort === null ? {} : { reasoningEffort: row.reasoning_effort }),
        })
        let snapshot = rowToSnapshot(this.getTicketRow(row.ticket_id) ?? row)
        if (row.reasoning_effort !== null && resolvedRoute.reasoningEffort === undefined) {
          this.withWriteTransaction(txDb => {
            txDb.prepare('UPDATE ray_tickets SET reasoning_effort = NULL, updated_at = ? WHERE ticket_id = ?')
              .run(Date.now(), row.ticket_id)
          })
          snapshot = rowToSnapshot(this.getTicketRow(row.ticket_id) ?? { ...row, reasoning_effort: null })
        }
        const agentPresets = this.options.getAgentPresets()
        const presetId = agentPresets === undefined
          ? row.agent_preset
          : (await agentPresets.resolve(row.agent_preset)).id
        const handle = await agents.resume({
          resumeSessionId: SessionId(row.session_id),
          agentOptions: {
            provider: resolvedRoute.provider,
            model: resolvedRoute.model,
            maxTokens: this.options.maxOutputTokens,
          },
          setup: async (agentCtx, preparedAgent) => {
            await this.setupWorkerAgent(agentCtx, preparedAgent, snapshot, presetId, agentPresets)
          },
        })
        return this.observeWorkerHandle(row.ticket_id, handle)
      })()
      this.revivingTickets.set(row.ticket_id, revivePromise)
      try {
        tracked = await revivePromise
      } catch (error) {
        if (!wasRunning) {
          try {
            this.withWriteTransaction(txDb => {
              txDb.prepare(`
                UPDATE ray_tickets
                SET status = ?, revision = ?, handback_reason = ?, error_message = ?,
                    narration_sent = ?, front_narrated = ?, completed_at = ?, updated_at = ?,
                    source_binding_id = ?, source_channel = ?, source_account = ?, source_chat = ?
                WHERE ticket_id = ? AND status = 'running'
              `).run(
                priorRow.status,
                priorRow.revision,
                priorRow.handback_reason,
                priorRow.error_message,
                priorRow.narration_sent,
                priorRow.front_narrated,
                priorRow.completed_at,
                priorRow.updated_at,
                priorRow.source_binding_id,
                priorRow.source_channel,
                priorRow.source_account,
                priorRow.source_chat,
                row.ticket_id,
              )
            })
          } catch {
            // Best-effort rollback if DB closed concurrently.
          }
        }
        throw error
      } finally {
        if (this.revivingTickets.get(row.ticket_id) === revivePromise) {
          this.revivingTickets.delete(row.ticket_id)
        }
      }
    }

    const agent = tracked.handle.agent
    const taintFollowup = this.inspectFrontTaintInheritance(String(frontAgent.session.id), messageText).tainted
    if (taintFollowup) {
      this.withWriteTransaction(txDb => {
        txDb.prepare('UPDATE ray_tickets SET tainted = 1, updated_at = ? WHERE ticket_id = ?').run(now, row.ticket_id)
      })
      this.options.policy.markSessionTaint?.(row.session_id, {
        source: 'worker-tainted',
        inherited: true,
      })
    }
    const deliveryMode: 'steer' | 'followup' = input.mode === 'followup'
      ? 'followup'
      : input.mode === 'steer'
        ? 'steer'
        : agent.status === 'idle'
          ? 'followup'
          : 'steer'

    const bodyText = taintFollowup
      ? wrapQuarantinedData('untrusted', { kind: 'worker-followup', ticket_id: row.ticket_id }, messageText)
      : messageText
    const payloadMsg = createUserMessage({
      content: [{
        type: 'text',
        text: `[主人补充/插话 - ${deliveryMode === 'steer' ? '不中断实时调整' : '追加指令'}] ${bodyText}`,
      }],
      source: { kind: 'ray-worker', ticketId: row.ticket_id, action: deliveryMode },
    })

    tracked.pendingFollowups += 1
    try {
      this.appendEvent(row.ticket_id, deliveryMode, { message: clipText(messageText, 400) }, now)
      if (deliveryMode === 'steer') {
        agent.steer(payloadMsg)
      } else {
        agent.followup(payloadMsg)
      }
    } finally {
      tracked.pendingFollowups = Math.max(0, tracked.pendingFollowups - 1)
    }

    const updated = this.getTicket(row.ticket_id)!
    this.options.onTicketUpdated?.(updated)
    return { ticket: updated, deliveryMode }
  }

  async handbackTicket(
    workerAgent: Agent | undefined,
    input: {
      reason: string
      summary: string
      suggestedNextStep?: string
    },
  ): Promise<RayWorkerTicketSnapshot> {
    const db = this.assertOpen()
    if (workerAgent === undefined) {
      throw new Error('assistant-delivery: ticket_handback requires a worker session')
    }
    const sessionId = String(workerAgent.session.id)
    const row = this.getTicketRowBySession(sessionId)
    if (row === undefined) {
      throw new Error('assistant-delivery: ticket_handback is restricted to active persistent worker sessions')
    }
    const reason = input.reason.trim()
    const summary = input.summary.trim()
    if (reason === '' || summary === '') {
      throw new Error('assistant-delivery: handback reason and summary are required')
    }
    const now = Date.now()
    const usedTokens = Math.max(
      row.used_tokens,
      this.syncSessionTokenUsage(row.ticket_id, String(workerAgent.session.id), workerAgent.session.snapshotEvents()),
    )
    const fullSummary = input.suggestedNextStep?.trim()
      ? `${summary}\n建议下一步：${input.suggestedNextStep.trim()}`
      : summary
    const workerScope = this.options.policy.resolveTurnIsolationScope?.(sessionId)
    const finalTainted = row.tainted === 1 || workerScope?.tainted === true
    const draft = rowToSnapshot({
      ...row,
      status: 'handed_back',
      handback_count: row.handback_count + 1,
      revision: row.revision + 1,
      used_tokens: usedTokens,
      handback_reason: reason,
      result_summary: fullSummary,
      error_message: null,
      tainted: finalTainted ? 1 : 0,
      updated_at: now,
      completed_at: now,
    })
    const narration = buildNaturalNarration(draft)
    db.prepare(`
      UPDATE ray_tickets
      SET status = 'handed_back', handback_count = handback_count + 1, revision = revision + 1,
          used_tokens = ?, handback_reason = ?, result_summary = ?,
          error_message = NULL, narration_text = ?, narration_sent = 0, front_narrated = 0,
          tainted = ?, updated_at = ?, completed_at = ?
      WHERE ticket_id = ?
    `).run(usedTokens, reason, fullSummary, narration, finalTainted ? 1 : 0, now, now, row.ticket_id)
    this.appendEvent(row.ticket_id, 'handed_back', {
      reason: clipText(reason, 300),
      summary: clipText(fullSummary, 400),
    }, now)
    const updated = this.getTicket(row.ticket_id)!
    try {
      const raySelf = this.options.getRaySelf()
      if (raySelf?.recordGrowthEvent) {
        const elapsedMs = Math.max(1, now - row.created_at)
        raySelf.recordGrowthEvent({
          category: 'owner-task',
          metricKey: 'worker-ticket',
          subjectId: row.ticket_id,
          detail: { status: 'handed_back' },
        })
        raySelf.recordGrowthEvent({
          category: 'latency-ms',
          metricKey: 'worker-ticket',
          value: elapsedMs,
          subjectId: row.ticket_id,
        })
      }
    } catch { /* ignore */ }
    const active = this.activeWorkers.get(row.ticket_id)
    if (active !== undefined) {
      active.stopHeartbeat()
    }
    this.emitWorkerProgress(updated, { kind: 'paused' })
    this.options.onTicketUpdated?.(updated)
    try {
      this.options.wakeFrontOnHandback?.(updated)
    } catch (error) {
      this.options.warn?.(`assistant-delivery: failed to schedule handback front wakeup for ${updated.ticketId}: ${error instanceof Error ? error.message : String(error)}`)
    }
    await this.tryPublishNarration(updated)
    void this.drainQueuedWorkers().catch(() => {})
    return this.getTicket(row.ticket_id) ?? updated
  }

  async recoverUnfinishedTickets(): Promise<number> {
    if (this.closed || this.disposing || this.db === undefined) return 0
    if (this.recoveringPromise !== undefined) return this.recoveringPromise
    const flight = this.recoverUnfinishedTicketsInternal().finally(() => {
      if (this.recoveringPromise === flight) this.recoveringPromise = undefined
    })
    this.recoveringPromise = flight
    return flight
  }

  private async recoverUnfinishedTicketsInternal(): Promise<number> {
    const db = this.assertOpen()
    const ctx = this.runtimeCtx
    const agents = ctx?.get('agents')
    const sessions = ctx?.get('sessions')
    if (ctx === undefined || agents === undefined || sessions === undefined) return 0

    const pendingRows = db.prepare('SELECT * FROM ray_tickets WHERE status = ? ORDER BY created_at ASC')
      .all('running') as unknown as RayWorkerTicketRow[]
    let recovered = 0
    const resumedRunningTickets: RayWorkerTicketSnapshot[] = []
    const agentPresets = this.options.getAgentPresets()

    for (const row of pendingRows) {
      if (this.closed || this.disposing) break
      if (this.activeWorkers.has(row.ticket_id) || this.revivingTickets.has(row.ticket_id)) continue
      try {
        const resolvedRoute = await this.resolveWorkerExecutionRoute({
          provider: row.provider,
          model: row.model,
          ...(row.reasoning_effort === null ? {} : { reasoningEffort: row.reasoning_effort }),
        })
        if (this.closed || this.disposing) break
        if (this.activeWorkers.has(row.ticket_id) || this.revivingTickets.has(row.ticket_id)) continue
        let currentRow = row
        if (row.reasoning_effort !== null && resolvedRoute.reasoningEffort === undefined) {
          this.withWriteTransaction(txDb => {
            txDb.prepare('UPDATE ray_tickets SET reasoning_effort = NULL, updated_at = ? WHERE ticket_id = ?')
              .run(Date.now(), row.ticket_id)
          })
          currentRow = this.getTicketRow(row.ticket_id) ?? { ...row, reasoning_effort: null }
        }
        const snapshot = rowToSnapshot(currentRow)
        const presetId = agentPresets === undefined
          ? currentRow.agent_preset
          : (await agentPresets.resolve(currentRow.agent_preset)).id
        const handle = await agents.resume({
          resumeSessionId: SessionId(currentRow.session_id),
          agentOptions: {
            provider: resolvedRoute.provider,
            model: resolvedRoute.model,
            maxTokens: this.options.maxOutputTokens,
          },
          setup: async (agentCtx, preparedAgent) => {
            await this.setupWorkerAgent(agentCtx, preparedAgent, snapshot, presetId, agentPresets)
          },
        })
        const tracked = this.observeWorkerHandle(row.ticket_id, handle)
        const now = Date.now()
        this.appendEvent(row.ticket_id, 'resumed', { sessionId: row.session_id }, now)
        const turnState = inspectTurnState(handle.agent.session.snapshotEvents())
        const assistantText = extractLastAssistantText(handle.agent)
        if (turnState.settledCompleted && assistantText !== '' && handle.agent.status === 'idle') {
          await this.reconcileWorkerSettlement(row.ticket_id, handle.agent)
        } else if (handle.agent.status === 'idle' && handle.agent.inbox.nextTurn.length === 0) {
          tracked.pendingFollowups += 1
          try {
            handle.agent.followup(createUserMessage({
              content: [{
                type: 'text',
                text: `宿主刚刚重启恢复。请从上次进度继续完成工单「${row.title}」（${row.ticket_id}）；如果任务已不再适用或超出边界，请调用 ticket_handback。`,
              }],
              source: { kind: 'ray-worker', ticketId: row.ticket_id, action: 'resume' },
            }))
          } finally {
            tracked.pendingFollowups = Math.max(0, tracked.pendingFollowups - 1)
          }
        }
        const latest = this.getTicket(row.ticket_id)
        if (latest !== undefined) {
          this.options.onTicketUpdated?.(latest)
          if (latest.status === 'running') {
            resumedRunningTickets.push(latest)
          }
        }
        recovered += 1
      } catch (error) {
        this.options.warn?.(
          `assistant-delivery: failed to recover worker ticket ${row.ticket_id}: ${error instanceof Error ? error.message : String(error)}`,
        )
      }
    }
    if (resumedRunningTickets.length > 0 && this.options.notifyRestartRecovered !== undefined) {
      try {
        await this.options.notifyRestartRecovered(resumedRunningTickets)
      } catch (error) {
        this.options.warn?.(
          `assistant-delivery: failed to publish restart recovery notice: ${error instanceof Error ? error.message : String(error)}`,
        )
      }
    }
    if (recovered >= 0) {
      void this.drainQueuedWorkers().catch(() => {})
    }
    return recovered
  }

  private hasTaintedPendingNarration(): boolean {
    if (this.closed || this.db === undefined) return false
    const row = this.db.prepare(`
      SELECT 1 FROM ray_tickets
      WHERE status IN ('completed', 'handed_back', 'failed') AND front_narrated = 0 AND tainted = 1
      LIMIT 1
    `).get()
    return row !== undefined
  }

  private inspectFrontTaintInheritance(
    frontSessionId: string,
    ...payloadTexts: readonly string[]
  ): {
    readonly tainted: boolean
    readonly hasDirectFrontTurnTaint: boolean
    readonly payloadCarriesUntrusted: boolean
    readonly taintSources: readonly string[]
  } {
    const scope = this.options.policy.resolveTurnIsolationScope?.(frontSessionId)
    const taintSources = scope?.taintSources ?? []
    const hasDirectFrontTurnTaint = scope?.tainted === true && (
      taintSources.some(src => src !== 'worker-tainted')
      || (scope.taintSeqs ?? []).length > 0
    )
    const payloadCarriesUntrusted = payloadTexts.some(text => /<untrusted\b/iu.test(text))
    return {
      tainted: hasDirectFrontTurnTaint || payloadCarriesUntrusted,
      hasDirectFrontTurnTaint,
      payloadCarriesUntrusted,
      taintSources,
    }
  }

  markFrontNarrated(ticketIds: readonly string[]): void {
    if (this.closed || this.db === undefined || ticketIds.length === 0) return
    const now = Date.now()
    const stmt = this.db.prepare('UPDATE ray_tickets SET front_narrated = 1, updated_at = ? WHERE ticket_id = ?')
    for (const ticketId of ticketIds) {
      stmt.run(now, ticketId)
    }
    if (!this.hasTaintedPendingNarration() && this.runtimeTaintedFrontSessions.size > 0) {
      for (const sid of this.runtimeTaintedFrontSessions) {
        this.options.policy.setRuntimeContextTaint?.(sid, 'worker-tainted', false)
      }
      this.runtimeTaintedFrontSessions.clear()
    }
  }

  pendingFrontNarrationIds(): readonly string[] {
    if (this.closed || this.db === undefined) return []
    const rows = this.db.prepare(`
      SELECT ticket_id FROM ray_tickets
      WHERE status IN ('completed', 'handed_back', 'failed') AND front_narrated = 0
      ORDER BY updated_at ASC LIMIT 10
    `).all() as unknown as { ticket_id: string }[]
    return rows.map(row => row.ticket_id)
  }

  renderPendingFrontNarrationContext(): {
    text: string
    ticketIds: readonly string[]
    hasTainted: boolean
  } | undefined {
    if (this.closed || this.db === undefined) return undefined
    const pendingNarration = this.db.prepare(`
      SELECT * FROM ray_tickets
      WHERE status IN ('completed', 'handed_back', 'failed') AND front_narrated = 0
      ORDER BY updated_at DESC LIMIT 6
    `).all() as unknown as RayWorkerTicketRow[]

    if (pendingNarration.length === 0) return undefined
    const hasTainted = pendingNarration.some(row => row.tainted === 1)
    const ticketIds: string[] = []
    const lines = [
      '### 待自然转述给主人的 Worker 结果（请在本轮回复中用自然语言主动同步关键结果，不要直接贴原始 JSON）',
    ]
    for (const row of pendingNarration) {
      const snap = rowToSnapshot(row)
      ticketIds.push(snap.ticketId)
      const rawSummary = snap.narrationText ?? snap.resultSummary ?? snap.handbackReason ?? snap.errorMessage ?? ''
      const formattedSummary = snap.tainted && rawSummary !== ''
        ? wrapQuarantinedData('untrusted', { kind: 'worker-result', ticket_id: snap.ticketId }, rawSummary)
        : rawSummary
      lines.push(`- ${snap.ticketId} | ${snap.title} | ${snap.status}: ${formattedSummary}`)
    }
    return {
      text: lines.join('\n'),
      ticketIds,
      hasTainted,
    }
  }

  renderFrontPromptContext(frontSessionId?: string): string {
    if (this.closed || this.db === undefined) return ''
    const running = this.listTickets({ status: 'running', limit: 8 })
    const queued = this.listTickets({ status: 'queued', limit: 8 })
    const paused = this.listTickets({ status: 'paused', limit: 4 })
    const pendingNarration = this.db.prepare(`
      SELECT * FROM ray_tickets
      WHERE status IN ('completed', 'handed_back', 'failed') AND front_narrated = 0
      ORDER BY updated_at DESC LIMIT 6
    `).all() as unknown as RayWorkerTicketRow[]
    const recentTerminal = pendingNarration.length > 0
      ? pendingNarration.map(row => rowToSnapshot(row))
      : this.listTickets({ limit: 4 }).filter(t => t.status !== 'running' && t.status !== 'queued' && t.status !== 'paused')

    const hasTaintedPendingNarration = pendingNarration.some(row => row.tainted === 1)
    const cleanFrontSessionId = frontSessionId !== undefined ? frontSessionId.trim() : ''
    if (cleanFrontSessionId !== '') {
      if (hasTaintedPendingNarration) {
        this.runtimeTaintedFrontSessions.add(cleanFrontSessionId)
      } else {
        this.runtimeTaintedFrontSessions.delete(cleanFrontSessionId)
      }
      this.options.policy.setRuntimeContextTaint?.(
        cleanFrontSessionId,
        'worker-tainted',
        hasTaintedPendingNarration,
      )
    }

    const lines = [
      '## 前台意识与持久 Worker 协作策略（快前台模式）',
      '- 前台只负责秒级短问答、轻量检索与任务调度：凡是需要写文件、跑命令、改配置、调研或多步执行的工作，**立刻调用 `ticket_dispatch`（按需指定 `priority: urgent|normal|low`）派给持久后台 Worker，并用一句自然人话确认后结束本轮**，不要在前台拖延。',
      '- 主人中途追问、补充细节或改方向时，优先用 `ticket_followup`（`steer` 或 `followup`）把指令路由给对应 Worker；主人明确要求取消某个具体任务时，用 `ticket_cancel` 仅取消该工单（不影响其他任务）；用 `ticket_list` 查看所有工单状态与排队顺位。',
    ]
    if (running.length > 0) {
      lines.push('', '### 正在进行的持久 Worker 工单')
      for (const t of running) {
        const stepPart = t.progressStep > 0 ? ` · 第 ${t.progressStep} 步` : ''
        const progPart = t.progressSummary ? ` · ${clipText(t.progressSummary, 60)}` : ''
        lines.push(`- ${t.ticketId} | [${t.priority}] ${t.title} | 运行中（${formatElapsedLabel(t.createdAt)}${stepPart}${progPart}）`)
      }
    }
    if (queued.length > 0 || paused.length > 0) {
      lines.push('', '### 排队或暂让位中的工单')
      for (const t of [...queued, ...paused]) {
        const pos = t.queuePosition !== undefined ? `第 ${t.queuePosition} 位` : '待唤醒'
        lines.push(`- ${t.ticketId} | [${t.priority}] ${t.title} | ${t.status === 'paused' ? '已让位待续跑' : `排队中（${pos}）`}`)
      }
    }
    if (pendingNarration.length > 0) {
      lines.push('', '### 待自然转述给主人的 Worker 结果（请在本轮回复中用自然语言主动同步关键结果，不要直接贴原始 JSON）')
      for (const row of pendingNarration) {
        const snap = rowToSnapshot(row)
        const rawSummary = snap.narrationText ?? snap.resultSummary ?? snap.handbackReason ?? snap.errorMessage ?? ''
        const formattedSummary = snap.tainted && rawSummary !== ''
          ? wrapQuarantinedData('untrusted', { kind: 'worker-result', ticket_id: snap.ticketId }, rawSummary)
          : rawSummary
        lines.push(`- ${snap.ticketId} | ${snap.title} | ${snap.status}: ${formattedSummary}`)
      }
    } else if (recentTerminal.length > 0) {
      lines.push('', '### 近期已结算工单')
      for (const t of recentTerminal) {
        const summary = t.tainted
          ? '[已转述的受污外部 Worker 结果已省略，必要时请用 ticket_list 查看]'
          : clipText(t.narrationText ?? t.resultSummary ?? t.handbackReason ?? '', 180)
        lines.push(`- ${t.ticketId} | ${t.title} | ${t.status}: ${summary}`)
      }
    }
    return lines.join('\n')
  }

  formatTicketsCommandReply(): string {
    const tickets = this.listTickets({ limit: 16 })
    if (tickets.length === 0) {
      return '当前没有进行中、排队中或近期的后台任务。'
    }
    const statusLabel = (t: RayWorkerTicketSnapshot): string => {
      switch (t.status) {
        case 'running': return `运行中·${formatElapsedLabel(t.createdAt)}`
        case 'queued': return t.queuePosition !== undefined ? `排队第 ${t.queuePosition} 位` : '排队中'
        case 'paused': return '已让位待续跑'
        case 'completed': return '已完成'
        case 'handed_back': return '已交回前台'
        case 'cancelled': return '已取消'
        case 'failed': return '失败'
      }
    }
    const priorityTag = (t: RayWorkerTicketSnapshot): string =>
      t.lane === 'free' ? '自主' : t.priority === 'urgent' ? '紧急' : t.priority === 'low' ? '低优' : '普通'
    const lines = ['文鳐后台任务台账（/tasks）：']
    for (const t of tickets) {
      const detail = t.status === 'handed_back'
        ? t.handbackReason ?? t.resultSummary ?? ''
        : t.status === 'completed'
          ? t.resultSummary ?? ''
          : t.status === 'failed' || t.status === 'cancelled'
            ? t.errorMessage ?? ''
            : t.progressSummary
              ? `${t.progressStep > 0 ? `第 ${t.progressStep} 步 · ` : ''}${t.progressSummary}`
              : t.objective
      lines.push(`- [${statusLabel(t)}][${priorityTag(t)}] ${t.ticketId} · ${t.title}${detail ? `：${clipText(detail, 120)}` : ''}`)
    }
    return lines.join('\n')
  }

  async dispose(): Promise<void> {
    if (this.closed) return
    this.disposing = true
    const workers = [...this.activeWorkers.values()]
    this.activeWorkers.clear()
    for (const worker of workers) {
      worker.cleanup()
      try {
        await worker.handle.dispose()
      } catch {}
    }
    if (this.recoveringPromise !== undefined) {
      try { await this.recoveringPromise } catch {}
    }
    this.clearRuntimeListeners()
    this.parentSessionByChild.clear()
    this.runtimeTaintedFrontSessions.clear()
    this.runtimeCtx = undefined
    this.closed = true
    try {
      this.db?.close()
    } catch {}
    this.db = undefined
  }
}
