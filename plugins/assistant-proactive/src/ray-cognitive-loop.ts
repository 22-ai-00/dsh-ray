import { AsyncLocalStorage } from 'node:async_hooks'
import { createHash, randomUUID } from 'node:crypto'
import { appendFileSync, chmodSync, existsSync, mkdirSync, readFileSync, statSync, writeFileSync } from 'node:fs'
import { dirname, join } from 'node:path'
import { DatabaseSync } from 'node:sqlite'
import type { Context } from '@deepseek-ai/cordis'
import type { Agent } from '@deepseek-ai/dsh-agent'
import { BlockAssembler, createUserMessage, type LlmRuntime, type UserMessage } from '@deepseek-ai/dsh-llm'
import { defineTool, type ToolExecution } from '@deepseek-ai/dsh-tools'
import { registerCatalogAwareTool } from '@dsh-ray/assistant-growth-contract'
import type {
  AssistantPolicyService,
  RayHomeRuntime,
  RayInterest,
  RayStageGoal,
} from '@dsh-ray/assistant-policy'

export type RayIdeaSource = 'conversation' | 'dreaming' | 'event' | 'web-learning' | 'reflection'
export type RayIdeaTier = 'silent_explore' | 'natural_mention' | 'propose_work' | 'hold'
export type RayIdeaStatus = 'pooled' | 'explored' | 'mentioned' | 'proposed' | 'accepted' | 'ignored' | 'annoyed' | 'rejected'
export type RayReflectionCadence = 'aftertaste' | 'daily-diary' | 'weekly-review' | 'stage-review'
export type RayCandidateDisposition = 'adopted' | 'vetoed' | 'rolled_back' | 'rejected'

export interface RayIdeaRecord {
  readonly ideaId: string
  readonly source: RayIdeaSource
  readonly title: string
  readonly summary: string
  readonly topic: string
  readonly interestScore: number
  readonly ownerValueScore: number
  readonly combinedScore: number
  readonly tier: RayIdeaTier
  readonly status: RayIdeaStatus
  readonly explorationNote?: string
  readonly mentionCount: number
  readonly lastMentionedAt?: number
  readonly requiresExternalEffect: boolean
  readonly createdAt: number
  readonly updatedAt: number
}

export interface RayIdeaTuning {
  readonly naturalMentionThreshold: number
  readonly proposeWorkThreshold: number
  readonly silentExploreThreshold: number
  readonly dailyNaturalMentionCap: number
  readonly updatedAt: number
}

export interface RayCandidateOutcomeRecord {
  readonly recordId: string
  readonly candidateId: string
  readonly kind: string
  readonly rootCause: string
  readonly predictedImpact: string
  readonly observedOutcome: string
  readonly supplier: string
  readonly disposition: RayCandidateDisposition
  readonly createdAt: number
}

export interface RayReflectionRecord {
  readonly reflectionId: string
  readonly cadence: RayReflectionCadence
  readonly summary: string
  readonly tokensUsed: number
  readonly artifactPath: string
  readonly createdAt: number
}

export interface RayTaughtProvenance {
  readonly origin: 'taught'
  readonly teacherRayId?: string
  readonly teacherName?: string
  readonly importedAt?: number
}

export interface RayTaughtReflectionRecord {
  readonly reflectionId: string
  readonly cadence: string
  readonly summary: string
  readonly createdAt: number
  readonly provenance: RayTaughtProvenance
}

export interface RayTaughtMemoryRecord {
  readonly id: string
  readonly kind: string
  readonly content: string
  readonly createdAt: number
  readonly provenance: RayTaughtProvenance
}

export interface RayCognitiveSummary {
  readonly active: boolean
  readonly pooledCount: number
  readonly exploredCount: number
  readonly naturalMentionCount: number
  readonly proposeWorkCount: number
  readonly acceptedCount: number
  readonly annoyedCount: number
  readonly tuning: RayIdeaTuning
  readonly recentReflections: readonly RayReflectionRecord[]
}

export interface RayReflectionSchedulerConfig {
  readonly provider?: string
  readonly model?: string
  readonly schedulerIntervalMs?: number
  readonly dailyIntervalMs?: number
  readonly weeklyIntervalMs?: number
  readonly stageIntervalMs?: number
}

export interface RaySchedulerStatus {
  readonly active: boolean
  readonly bootedAt: number
  readonly lastDailyAt: number
  readonly lastWeeklyAt: number
  readonly lastStageAt: number
  readonly inFlightTasks: number
}

const DEFAULT_TUNING: RayIdeaTuning = {
  naturalMentionThreshold: 0.62,
  proposeWorkThreshold: 0.72,
  silentExploreThreshold: 0.42,
  dailyNaturalMentionCap: 3,
  updatedAt: 0,
}

const TRIVIAL_IDEA_TOKENS = new Set([
  'hi', 'hello', 'hey', 'ok', 'okay', 'yes', 'no', 'yep', 'nope', 'sure',
  'thanks', 'thank', 'thx', 'ping', 'pong', 'test', 'testing', 'haha', 'lol',
  '好的', '好', '嗯', '嗯嗯', '谢谢', '收到', '在吗', '你好', '您好', '嗨', '哈喽',
  '测试', '哈哈', '哈哈哈', '知道了', '明白', '行', '可以', '没问题', 'ok了', '好哒', '好滴',
])

function isTrivialIdeaSignal(title: string, summary: string): boolean {
  const stripNorm = (value: string): string => value
    .normalize('NFC')
    .toLowerCase()
    .replace(/[\s\p{P}\p{S}]+/gu, '')
  const normTitle = stripNorm(title)
  const normSummary = stripNorm(summary)
  const combinedNorm = normTitle === normSummary ? normTitle : `${normTitle}${normSummary}`
  if (combinedNorm.length < 6) return true
  if (TRIVIAL_IDEA_TOKENS.has(normTitle) && (normSummary === '' || TRIVIAL_IDEA_TOKENS.has(normSummary))) {
    return true
  }
  const tokens = tokenize(`${title} ${summary}`)
  if (tokens.size === 0) return true
  if (tokens.size <= 2 && [...tokens].every(token => TRIVIAL_IDEA_TOKENS.has(token))) {
    return true
  }
  return false
}

const MAX_CANDIDATE_OUTCOMES = 200
const SEVEN_DAYS_MS = 7 * 86_400_000
const ONE_DAY_MS = 86_400_000
const THIRTY_DAYS_MS = 30 * 86_400_000
// Kept aligned with packages/assistant-growth-contract/src/human-message.ts
// because assistant-proactive stays decoupled from growth-contract dependencies.
const HUMAN_USER_SOURCE_KINDS = new Set([
  'user',
  'delivery',
])

const SYNTHETIC_PROMPT_PREFIX_PATTERNS: readonly RegExp[] = [
  /^Time sampled while preparing turn \d+(?:,\s*step \d+:?)?/u,
  /^This is an automatically generated checkpoint\b/u,
  /^<compacted-summary>/u,
  /^<system-reminder>/u,
  /^Current runtime context\./u,
  /^tmux location \(turn \d+\):/u,
  /^\[model changed:\s/u,
  /^\[SCHEDULE REMINDER(?:\s+BATCH)?\]/u,
  /^<(?:goal_round|goal_complete|goal_blocked)>/u,
  /^<skill_content\b/u,
  /^## Referenced sessions\b/u,
  /^(?:You are repeating the exact same tool call\b|Repeated tool call detected:\n- tool:)/u,
  /^Latest status of action cards from user actions\b/u,
  /^\{"kind":"answer_to_pending_question","tool":"/u,
  /^\[Ray 无LLM表面裁剪索引｜/u,
  /^\[DSH automatic answer completion notice\]/u,
]

function isSyntheticPromptText(text: string): boolean {
  const trimmed = text.trim()
  if (trimmed === '') return false
  return SYNTHETIC_PROMPT_PREFIX_PATTERNS.some(pattern => pattern.test(trimmed))
}

function extractPlainTextFromContent(content: unknown): string {
  if (!Array.isArray(content)) return ''
  const parts: string[] = []
  for (const block of content) {
    if (
      typeof block === 'object'
      && block !== null
      && (block as { type?: unknown }).type === 'text'
      && typeof (block as { text?: unknown }).text === 'string'
      && (block as { text: string }).text.trim() !== ''
    ) {
      parts.push((block as { text: string }).text)
    }
  }
  return parts.join('\n')
}

export function isHumanUserMessage(message: {
  role?: unknown
  source?: { kind?: unknown; form?: unknown } | null | undefined
  content?: unknown
  surfaceOp?: unknown
} | undefined): boolean {
  if (message === undefined || message === null || message.role !== 'user') return false
  if (message.surfaceOp !== undefined && message.surfaceOp !== 'append') return false
  const kind = message.source?.kind
  if (typeof kind !== 'string' || !HUMAN_USER_SOURCE_KINDS.has(kind)) return false
  if (message.source?.form !== undefined) return false
  if (Array.isArray(message.content)) {
    const text = extractPlainTextFromContent(message.content)
    if (text !== '' && isSyntheticPromptText(text)) return false
  }
  return true
}

function isHumanUserSessionEvent(event: {
  type?: unknown
  surfaceOp?: unknown
  data?: {
    role?: unknown
    source?: { kind?: unknown; form?: unknown } | null | undefined
    content?: unknown
  } | null | undefined
} | undefined): boolean {
  if (event === undefined || event === null || event.type !== 'user/message') return false
  const data = event.data ?? undefined
  return isHumanUserMessage({
    role: data?.role === undefined ? 'user' : data.role,
    source: data?.source,
    content: data?.content,
    surfaceOp: event.surfaceOp,
  })
}

function clamp(value: number, min: number, max: number): number {
  if (!Number.isFinite(value)) return min
  return Math.max(min, Math.min(max, Number(value.toFixed(4))))
}

function tokenize(text: string): Set<string> {
  const tokens = new Set<string>()
  const lower = text.toLowerCase()
  for (const raw of lower.match(/[a-z0-9_.:=-]{2,}/gu) ?? []) {
    const clean = raw.replace(/^[._:=-]+|[._:=-]+$/gu, '')
    if (clean.length >= 2) tokens.add(clean)
    for (const part of clean.split(/[._:=-]+/gu)) {
      if (part.length >= 2) tokens.add(part)
    }
  }
  for (const run of lower.match(/[\u4e00-\u9fff]{2,}/gu) ?? []) {
    tokens.add(run)
    for (let i = 0; i + 2 <= run.length; i += 1) tokens.add(run.slice(i, i + 2))
  }
  return tokens
}

function tokenOverlap(a: Set<string>, b: Set<string>): number {
  if (a.size === 0 || b.size === 0) return 0
  let hits = 0
  for (const item of a) {
    if (b.has(item)) hits += 1
  }
  return hits / Math.min(a.size, b.size)
}

function dayStartMs(atMs: number): number {
  const d = new Date(atMs)
  d.setHours(0, 0, 0, 0)
  return d.getTime()
}

interface IdeaRow {
  idea_id: string
  source: RayIdeaSource
  title: string
  summary: string
  topic: string
  interest_score: number
  owner_value_score: number
  combined_score: number
  tier: RayIdeaTier
  status: RayIdeaStatus
  exploration_note: string | null
  mention_count: number
  last_mentioned_at?: number | null
  requires_external_effect: number
  created_at: number
  updated_at: number
}

interface OutcomeRow {
  record_id: string
  candidate_id: string
  kind: string
  root_cause: string
  predicted_impact: string
  observed_outcome: string
  supplier: string
  disposition: RayCandidateDisposition
  created_at: number
}

interface ReflectionRow {
  reflection_id: string
  cadence: RayReflectionCadence
  summary: string
  tokens_used: number
  artifact_path: string
  created_at: number
}

function rowToIdea(row: IdeaRow): RayIdeaRecord {
  return {
    ideaId: row.idea_id,
    source: row.source,
    title: row.title,
    summary: row.summary,
    topic: row.topic,
    interestScore: row.interest_score,
    ownerValueScore: row.owner_value_score,
    combinedScore: row.combined_score,
    tier: row.tier,
    status: row.status,
    ...(row.exploration_note === null ? {} : { explorationNote: row.exploration_note }),
    mentionCount: row.mention_count,
    ...(row.last_mentioned_at == null ? {} : { lastMentionedAt: row.last_mentioned_at }),
    requiresExternalEffect: row.requires_external_effect === 1,
    createdAt: row.created_at,
    updatedAt: row.updated_at,
  }
}

export class RayCognitiveLoopRuntime {
  readonly databasePath: string
  readonly tuningPath: string
  readonly reflectionsDir: string
  readonly taughtReflectionsPath: string
  readonly taughtMemoriesPath: string
  private readonly rayHome: string
  private readonly policy: AssistantPolicyService
  private readonly raySelf: RayHomeRuntime
  private db: DatabaseSync | undefined
  private readonly disposers: Array<() => void> = []
  private readonly abortController = new AbortController()
  private readonly inFlightTasks = new Set<Promise<void>>()
  private readonly processedTurns = new Set<string>()
  private readonly jsonlLocks = new Map<RayReflectionCadence, Promise<void>>()
  private readonly runDetached = AsyncLocalStorage.snapshot()
  private readonly schedulerOptions: RayReflectionSchedulerConfig
  private readonly bootedAt: number
  private lastDailyAt: number
  private lastWeeklyAt: number
  private lastStageAt: number
  private tuning: RayIdeaTuning
  private taughtReflectionsCache: { mtimeMs: number; size: number; records: readonly RayTaughtReflectionRecord[] } | undefined
  private taughtMemoriesCache: { mtimeMs: number; size: number; records: readonly RayTaughtMemoryRecord[] } | undefined
  private closed = false
  private disposePromise: Promise<void> | undefined

  constructor(
    private readonly ctx: Context,
    policy: AssistantPolicyService,
    raySelf: RayHomeRuntime,
    schedulerOptions: RayReflectionSchedulerConfig = {},
  ) {
    this.policy = policy
    this.raySelf = raySelf
    this.rayHome = raySelf.rayHome
    this.schedulerOptions = schedulerOptions
    this.bootedAt = Date.now()
    this.lastDailyAt = this.bootedAt
    this.lastWeeklyAt = this.bootedAt
    this.lastStageAt = this.bootedAt
    this.databasePath = join(this.rayHome, 'ideas', 'ideas.sqlite')
    this.tuningPath = join(this.rayHome, 'ideas', 'tuning.json')
    this.reflectionsDir = join(this.rayHome, 'reflections')
    this.taughtReflectionsPath = join(this.reflectionsDir, 'taught.jsonl')
    this.taughtMemoriesPath = join(this.rayHome, 'state', 'taught-memories.jsonl')

    mkdirSync(dirname(this.databasePath), { recursive: true, mode: 0o700 })
    mkdirSync(this.reflectionsDir, { recursive: true, mode: 0o700 })

    this.tuning = this.loadOrCreateTuning()
    this.openDb()
    try {
      this.raySelf.registerDatabase('assistant-proactive/ideas', this.databasePath)
    } catch {
      // Ignore if manifest not writable in stripped test harness.
    }
    if (typeof (this.raySelf as unknown as { registerDatabaseParticipant?: unknown }).registerDatabaseParticipant === 'function') {
      this.disposers.push(this.raySelf.registerDatabaseParticipant({
        id: 'assistant-proactive:cognitive',
        checkpoint: () => this.checkpoint(),
        beforeCloneImport: () => this.closeForReload(),
        afterCloneImport: () => this.reopen(),
      }))
    }
    const raySelfEvents = this.raySelf as unknown as {
      onTeachingPackImported?: (listener: () => void) => () => void
      onCloneImported?: (listener: () => void) => () => void
    }
    if (typeof raySelfEvents.onTeachingPackImported === 'function') {
      this.disposers.push(raySelfEvents.onTeachingPackImported(() => {
        this.invalidateTaughtCaches()
      }))
    }
    if (typeof raySelfEvents.onCloneImported === 'function') {
      this.disposers.push(raySelfEvents.onCloneImported(() => {
        this.invalidateTaughtCaches()
      }))
    }

    this.installDreamingBridge()
    this.installPromptIntegration()
    this.installToolsIntegration()
    this.installReflectionScheduler()
  }

  private invalidateTaughtCaches(): void {
    this.taughtReflectionsCache = undefined
    this.taughtMemoriesCache = undefined
  }

  private trackTask(task: Promise<void>): void {
    if (this.closed) return
    const tracked = task.catch(() => {}).finally(() => {
      this.inFlightTasks.delete(tracked)
    })
    this.inFlightTasks.add(tracked)
  }

  private withJsonlLock(cadence: RayReflectionCadence, op: () => void): Promise<void> {
    const prev = this.jsonlLocks.get(cadence) ?? Promise.resolve()
    const next = prev.catch(() => {}).then(op)
    this.jsonlLocks.set(cadence, next)
    return next
  }

  private openDb(): void {
    mkdirSync(dirname(this.databasePath), { recursive: true, mode: 0o700 })
    mkdirSync(this.reflectionsDir, { recursive: true, mode: 0o700 })
    const db = new DatabaseSync(this.databasePath)
    db.exec('PRAGMA journal_mode = WAL;')
    db.exec('PRAGMA synchronous = NORMAL;')
    db.exec('PRAGMA busy_timeout = 5000;')
    db.exec(`
      CREATE TABLE IF NOT EXISTS ray_ideas (
        idea_id TEXT PRIMARY KEY,
        source TEXT NOT NULL,
        title TEXT NOT NULL,
        summary TEXT NOT NULL,
        topic TEXT NOT NULL,
        interest_score REAL NOT NULL,
        owner_value_score REAL NOT NULL,
        combined_score REAL NOT NULL,
        tier TEXT NOT NULL CHECK(tier IN ('silent_explore','natural_mention','propose_work','hold')),
        status TEXT NOT NULL CHECK(status IN ('pooled','explored','mentioned','proposed','accepted','ignored','annoyed','rejected')),
        exploration_note TEXT,
        mention_count INTEGER NOT NULL DEFAULT 0,
        last_mentioned_at INTEGER,
        requires_external_effect INTEGER NOT NULL DEFAULT 0,
        created_at INTEGER NOT NULL,
        updated_at INTEGER NOT NULL
      );
      CREATE INDEX IF NOT EXISTS idx_ray_ideas_tier_status ON ray_ideas(tier, status, updated_at DESC);
      CREATE TABLE IF NOT EXISTS ray_candidate_outcomes (
        record_id TEXT PRIMARY KEY,
        candidate_id TEXT NOT NULL,
        kind TEXT NOT NULL,
        root_cause TEXT NOT NULL,
        predicted_impact TEXT NOT NULL,
        observed_outcome TEXT NOT NULL,
        supplier TEXT NOT NULL,
        disposition TEXT NOT NULL CHECK(disposition IN ('adopted','vetoed','rolled_back','rejected')),
        created_at INTEGER NOT NULL
      );
      CREATE INDEX IF NOT EXISTS idx_ray_candidate_outcomes_created ON ray_candidate_outcomes(created_at DESC);
      CREATE TABLE IF NOT EXISTS ray_reflections (
        reflection_id TEXT PRIMARY KEY,
        cadence TEXT NOT NULL CHECK(cadence IN ('aftertaste','daily-diary','weekly-review','stage-review')),
        summary TEXT NOT NULL,
        tokens_used INTEGER NOT NULL DEFAULT 0,
        artifact_path TEXT NOT NULL,
        created_at INTEGER NOT NULL
      );
      CREATE INDEX IF NOT EXISTS idx_ray_reflections_cadence ON ray_reflections(cadence, created_at DESC);
      CREATE TABLE IF NOT EXISTS ray_reflection_cursors (
        cadence TEXT PRIMARY KEY,
        last_run_at INTEGER NOT NULL
      );
    `)
    const ideaCols = db.prepare('PRAGMA table_info(ray_ideas)').all() as Array<{ name: string }>
    if (!ideaCols.some(c => c.name === 'last_mentioned_at')) {
      db.exec('ALTER TABLE ray_ideas ADD COLUMN last_mentioned_at INTEGER;')
    }
    this.db = db
    this.loadPersistedReflectionCursors()
    try { chmodSync(this.databasePath, 0o600) } catch { /* ignore */ }
  }

  private loadPersistedReflectionCursors(): void {
    if (this.db === undefined) return
    const latestByCadence = new Map<string, number>()
    const reflectionRows = this.db.prepare(
      'SELECT cadence, MAX(created_at) AS latest FROM ray_reflections GROUP BY cadence',
    ).all() as Array<{ cadence: string; latest: number | null }>
    for (const row of reflectionRows) {
      if (typeof row.latest === 'number' && Number.isFinite(row.latest) && row.latest > 0) {
        latestByCadence.set(row.cadence, row.latest)
      }
    }
    const cursorRows = this.db.prepare(
      'SELECT cadence, last_run_at FROM ray_reflection_cursors',
    ).all() as Array<{ cadence: string; last_run_at: number | null }>
    for (const row of cursorRows) {
      if (typeof row.last_run_at === 'number' && Number.isFinite(row.last_run_at) && row.last_run_at > 0) {
        latestByCadence.set(row.cadence, Math.max(latestByCadence.get(row.cadence) ?? 0, row.last_run_at))
      }
    }
    const daily = latestByCadence.get('daily-diary')
    const weekly = latestByCadence.get('weekly-review')
    const stage = latestByCadence.get('stage-review')
    if (daily !== undefined) this.lastDailyAt = daily
    if (weekly !== undefined) this.lastWeeklyAt = weekly
    if (stage !== undefined) this.lastStageAt = stage
  }

  checkpoint(): void {
    if (this.closed || this.db === undefined) return
    try { this.db.exec('PRAGMA wal_checkpoint(TRUNCATE);') } catch { /* ignore */ }
  }

  closeForReload(): void {
    if (this.closed || this.db === undefined) return
    try { this.db.close() } catch { /* ignore */ }
    this.db = undefined
  }

  reopen(): void {
    if (this.closed) return
    this.closeForReload()
    this.invalidateTaughtCaches()
    this.tuning = this.loadOrCreateTuning()
    this.openDb()
  }

  private parseTaughtProvenance(parsed: Record<string, unknown>): RayTaughtProvenance {
    const prov = (parsed['provenance'] !== null && typeof parsed['provenance'] === 'object' && !Array.isArray(parsed['provenance']))
      ? parsed['provenance'] as Record<string, unknown>
      : undefined
    const teacherRayId = (typeof prov?.['teacherRayId'] === 'string' && prov['teacherRayId'].trim() !== '')
      ? prov['teacherRayId'].trim()
      : (typeof parsed['teacherRayId'] === 'string' && parsed['teacherRayId'].trim() !== '' ? parsed['teacherRayId'].trim() : undefined)
    const teacherName = (typeof prov?.['teacherName'] === 'string' && prov['teacherName'].trim() !== '')
      ? prov['teacherName'].trim()
      : (typeof parsed['teacherName'] === 'string' && parsed['teacherName'].trim() !== '' ? parsed['teacherName'].trim() : undefined)
    const importedAt = typeof prov?.['importedAt'] === 'number' && Number.isFinite(prov['importedAt'])
      ? Math.trunc(prov['importedAt'])
      : undefined
    return {
      origin: 'taught',
      ...(teacherRayId === undefined ? {} : { teacherRayId }),
      ...(teacherName === undefined ? {} : { teacherName }),
      ...(importedAt === undefined ? {} : { importedAt }),
    }
  }

  loadTaughtReflections(): readonly RayTaughtReflectionRecord[] {
    if (this.closed) return []
    if (!existsSync(this.taughtReflectionsPath)) {
      this.taughtReflectionsCache = undefined
      return []
    }
    const st = statSync(this.taughtReflectionsPath)
    if (this.taughtReflectionsCache !== undefined
      && this.taughtReflectionsCache.mtimeMs === st.mtimeMs
      && this.taughtReflectionsCache.size === st.size) {
      return this.taughtReflectionsCache.records
    }
    const records: RayTaughtReflectionRecord[] = []
    const lines = readFileSync(this.taughtReflectionsPath, 'utf8').split('\n')
    for (let idx = 0; idx < lines.length; idx += 1) {
      const clean = lines[idx]!.trim()
      if (clean === '') continue
      let parsed: Record<string, unknown>
      try {
        const val = JSON.parse(clean) as unknown
        if (val === null || typeof val !== 'object' || Array.isArray(val)) continue
        parsed = val as Record<string, unknown>
      } catch {
        continue
      }
      const summary = typeof parsed['summary'] === 'string'
        ? parsed['summary'].trim()
        : typeof parsed['text'] === 'string'
          ? parsed['text'].trim()
          : typeof parsed['title'] === 'string'
            ? parsed['title'].trim()
            : ''
      if (summary === '') continue
      const provenance = this.parseTaughtProvenance(parsed)
      const reflectionId = typeof parsed['reflectionId'] === 'string' && parsed['reflectionId'].trim() !== ''
        ? parsed['reflectionId'].trim()
        : `trefl-${createHash('sha256').update(clean, 'utf8').digest('hex').slice(0, 16)}`
      const cadence = typeof parsed['cadence'] === 'string' && parsed['cadence'].trim() !== ''
        ? parsed['cadence'].trim()
        : 'taught'
      const createdAt = typeof parsed['createdAt'] === 'number' && Number.isFinite(parsed['createdAt'])
        ? Math.trunc(parsed['createdAt'])
        : st.mtimeMs
      records.push({
        reflectionId,
        cadence,
        summary,
        createdAt,
        provenance,
      })
    }
    this.taughtReflectionsCache = { mtimeMs: st.mtimeMs, size: st.size, records }
    return records
  }

  loadTaughtMemories(): readonly RayTaughtMemoryRecord[] {
    if (this.closed) return []
    if (!existsSync(this.taughtMemoriesPath)) {
      this.taughtMemoriesCache = undefined
      return []
    }
    const st = statSync(this.taughtMemoriesPath)
    if (this.taughtMemoriesCache !== undefined
      && this.taughtMemoriesCache.mtimeMs === st.mtimeMs
      && this.taughtMemoriesCache.size === st.size) {
      return this.taughtMemoriesCache.records
    }
    const records: RayTaughtMemoryRecord[] = []
    const lines = readFileSync(this.taughtMemoriesPath, 'utf8').split('\n')
    for (let idx = 0; idx < lines.length; idx += 1) {
      const clean = lines[idx]!.trim()
      if (clean === '') continue
      let parsed: Record<string, unknown>
      try {
        const val = JSON.parse(clean) as unknown
        if (val === null || typeof val !== 'object' || Array.isArray(val)) continue
        parsed = val as Record<string, unknown>
      } catch {
        continue
      }
      const content = typeof parsed['content'] === 'string' ? parsed['content'].trim() : ''
      if (content === '') continue
      const provenance = this.parseTaughtProvenance(parsed)
      const id = typeof parsed['id'] === 'string' && parsed['id'].trim() !== ''
        ? parsed['id'].trim()
        : `tmem-${createHash('sha256').update(content, 'utf8').digest('hex').slice(0, 16)}`
      const kind = typeof parsed['kind'] === 'string' && parsed['kind'].trim() !== ''
        ? parsed['kind'].trim()
        : 'semantic'
      const createdAt = typeof parsed['createdAt'] === 'number' && Number.isFinite(parsed['createdAt'])
        ? Math.trunc(parsed['createdAt'])
        : st.mtimeMs
      records.push({
        id,
        kind,
        content,
        createdAt,
        provenance,
      })
    }
    this.taughtMemoriesCache = { mtimeMs: st.mtimeMs, size: st.size, records }
    return records
  }

  listTaughtReflections(limit = 20): readonly RayTaughtReflectionRecord[] {
    const bound = Math.max(1, Math.min(100, Math.trunc(limit)))
    return [...this.loadTaughtReflections()]
      .sort((a, b) => b.createdAt - a.createdAt)
      .slice(0, bound)
  }

  listTaughtMemories(limit = 20): readonly RayTaughtMemoryRecord[] {
    const bound = Math.max(1, Math.min(100, Math.trunc(limit)))
    return [...this.loadTaughtMemories()]
      .sort((a, b) => b.createdAt - a.createdAt)
      .slice(0, bound)
  }

  findRelevantTaughtWisdom(
    query: string,
    limit = 6,
  ): {
    readonly reflections: readonly RayTaughtReflectionRecord[]
    readonly memories: readonly RayTaughtMemoryRecord[]
  } {
    const bound = Math.max(1, Math.min(50, Math.trunc(limit)))
    const cleanQuery = query.trim()
    const allReflections = this.loadTaughtReflections()
    const allMemories = this.loadTaughtMemories()
    if (cleanQuery === '') {
      return {
        reflections: [...allReflections].sort((a, b) => b.createdAt - a.createdAt).slice(0, bound),
        memories: [...allMemories].sort((a, b) => b.createdAt - a.createdAt).slice(0, bound),
      }
    }
    const qTokens = tokenize(cleanQuery)
    const scoreItems = <T extends { createdAt: number }>(
      items: readonly T[],
      getText: (item: T) => string,
    ): T[] => {
      const scored: Array<{ item: T; score: number }> = []
      for (const item of items) {
        const text = getText(item)
        const ov = tokenOverlap(qTokens, tokenize(text))
        const substrBonus = text.toLowerCase().includes(cleanQuery.toLowerCase()) ? 1 : 0
        const score = ov + substrBonus
        if (score > 0) scored.push({ item, score })
      }
      scored.sort((a, b) => b.score - a.score || b.item.createdAt - a.item.createdAt)
      return scored.slice(0, bound).map(s => s.item)
    }
    return {
      reflections: scoreItems(allReflections, r => `${r.cadence} ${r.summary}`),
      memories: scoreItems(allMemories, m => `${m.kind} ${m.content}`),
    }
  }

  private assertOpen(): DatabaseSync {
    if (this.closed || this.db === undefined) throw new Error('assistant-proactive: RayCognitiveLoopRuntime is disposed')
    return this.db
  }

  private loadOrCreateTuning(): RayIdeaTuning {
    if (existsSync(this.tuningPath)) {
      try {
        const parsed = JSON.parse(readFileSync(this.tuningPath, 'utf8')) as Partial<RayIdeaTuning>
        return {
          naturalMentionThreshold: clamp(parsed.naturalMentionThreshold ?? DEFAULT_TUNING.naturalMentionThreshold, 0.25, 0.95),
          proposeWorkThreshold: clamp(parsed.proposeWorkThreshold ?? DEFAULT_TUNING.proposeWorkThreshold, 0.45, 0.98),
          silentExploreThreshold: clamp(parsed.silentExploreThreshold ?? DEFAULT_TUNING.silentExploreThreshold, 0.15, 0.8),
          dailyNaturalMentionCap: Math.max(1, Math.min(10, Math.trunc(parsed.dailyNaturalMentionCap ?? DEFAULT_TUNING.dailyNaturalMentionCap))),
          updatedAt: typeof parsed.updatedAt === 'number' ? parsed.updatedAt : Date.now(),
        }
      } catch {
        // Fall through and rewrite clean default tuning file.
      }
    }
    const initial: RayIdeaTuning = { ...DEFAULT_TUNING, updatedAt: Date.now() }
    writeFileSync(this.tuningPath, `${JSON.stringify(initial, null, 2)}\n`, { encoding: 'utf8', mode: 0o600 })
    return initial
  }

  private saveTuning(next: RayIdeaTuning): void {
    this.tuning = next
    writeFileSync(this.tuningPath, `${JSON.stringify(next, null, 2)}\n`, { encoding: 'utf8', mode: 0o600 })
  }

  private installDreamingBridge(): void {
    try {
      const inject = this.ctx.inject as unknown as (
        deps: readonly string[],
        cb: (c: Context) => unknown,
      ) => { dispose(): void | Promise<void> }
      const handle = inject(['assistantDreaming'], dreamCtx => {
        const dreaming = dreamCtx.get('assistantDreaming' as never) as {
          onIdeaRecorded?: (listener: (idea: {
            id: string
            summary: string
            detail: string
          }) => void) => () => void
        } | undefined
        if (typeof dreaming?.onIdeaRecorded !== 'function') return
        const unsub = dreaming.onIdeaRecorded(idea => {
          if (this.closed) return
          try {
            this.ingestSignal({
              ideaId: `dream-${idea.id}`,
              source: 'dreaming',
              title: idea.summary,
              summary: idea.detail || idea.summary,
              topic: idea.summary.slice(0, 64),
              internalOnly: true,
              autoExplore: true,
            })
          } catch {
            // Dreaming ingestion must not disrupt upstream scheduler.
          }
        })
        return unsub
      })
      this.disposers.push(() => { void handle.dispose() })
    } catch {
      // Optional peer may not be registered in test Context.
    }
  }

  renderNaturalMentionsContext(
    agent: Agent | undefined,
    incomingMessages?: readonly {
      role?: unknown
      source?: { kind?: unknown; form?: unknown } | null | undefined
      content?: unknown
      surfaceOp?: unknown
    }[],
  ): string {
    const session = agent?.session
    if (this.closed || agent === undefined || session === undefined) return ''
    if (!this.isEligibleSession(agent)) return ''
    let query = ''
    if (Array.isArray(incomingMessages)) {
      const latestIncoming = [...incomingMessages].reverse().find(isHumanUserMessage)
      query = extractPlainTextFromContent(latestIncoming?.content).trim()
    }
    if (query === '' && typeof session.deriveMessages === 'function') {
      const msgs = session.deriveMessages()
      const latestUser = [...msgs].reverse().find(isHumanUserMessage)
      query = extractPlainTextFromContent(latestUser?.content).trim()
    }
    if (query === '') return ''
    const matches = this.findRelevantNaturalMentions(query, 2)
    if (matches.length === 0) return ''
    return [
      '## 可顺口提及的联想点子（受每日打扰配额约束）',
      '- 仅当确实与当前话题紧密相关时顺口带出一句，若主人未响应或嫌烦，调用 `ray_idea_pool({ action: "react", idea_id, reaction })` 调节阈值：',
      ...matches.map(m => `- [${m.ideaId}] ${m.title}（${m.summary.slice(0, 100)}）`),
    ].join('\n')
  }

  private installPromptIntegration(): void {
    try {
      const on = (this.ctx as unknown as {
        on?: (
          event: 'agent/pre-step',
          listener: (
            payload: {
              agent?: Agent
              messages?: readonly UserMessage[]
              turn?: number
              step?: number
              signal?: AbortSignal
            },
            next: () => Promise<{ kind: 'enter'; messages: readonly UserMessage[] } | { kind: 'reject' }>,
          ) => Promise<{ kind: 'enter'; messages: readonly UserMessage[] } | { kind: 'reject' }>,
          options?: { prepend?: boolean },
        ) => (() => void) | undefined
      }).on
      if (typeof on !== 'function') return
      const unsub = on('agent/pre-step', async (payload, next) => {
        const decision = await next()
        if (decision.kind === 'reject' || payload.signal?.aborted || this.closed || payload.step !== 1) {
          return decision
        }
        const agent = payload.agent
          ?? (this.ctx.get('agents' as never) as { currentInitiator?: () => Agent | undefined } | undefined)?.currentInitiator?.()
        const text = this.renderNaturalMentionsContext(agent, decision.messages)
        if (text === '') return decision
        const mentionMsg = createUserMessage({
          content: [{ type: 'text', text }],
          source: {
            kind: 'assistant-proactive',
            form: 'notice',
            summary: '可顺口提及的联想点子',
          },
        })
        const firstHumanIdx = decision.messages.findIndex(m => isHumanUserMessage(m as never))
        const messages = firstHumanIdx < 0
          ? [mentionMsg, ...decision.messages]
          : [...decision.messages.slice(0, firstHumanIdx), mentionMsg, ...decision.messages.slice(firstHumanIdx)]
        return { ...decision, messages }
      }, { prepend: true })
      if (typeof unsub === 'function') this.disposers.push(unsub)
    } catch {
      // Ignore if agent/pre-step is absent in minimal test Context stubs.
    }
  }

  private isInternalNonOwnerSessionId(sessionId: string): boolean {
    const clean = sessionId.trim().toLowerCase()
    return clean === '' || clean.startsWith('memory-extract-') || clean.startsWith('memory-review-')
  }

  private isEligibleSession(agent: Agent | undefined): boolean {
    if (this.closed || agent === undefined || agent.session === undefined) return false
    const header = agent.session.header as { origin?: unknown; delegationDepth?: unknown } | undefined
    if (header !== undefined) {
      if (header.origin === 'subagent') return false
      const depth = header.delegationDepth
      if (depth !== undefined && (typeof depth !== 'number' || !Number.isSafeInteger(depth) || depth !== 0)) {
        return false
      }
    }
    const sessionId = String(agent.session.id).trim()
    if (this.isInternalNonOwnerSessionId(sessionId)) return false
    const raySelf = this.raySelf as { getSessionRole?: (id: string) => string }
    const role = raySelf.getSessionRole?.(sessionId)
    if (role === 'reflection' || role === 'worker-free') return false
    try {
      const delivery = this.ctx.get('assistantDelivery' as never) as {
        workerTicketsRuntime?: () => {
          getTicketBySession?: (id: string) => { lane?: string } | undefined
        } | undefined
      } | undefined
      if (delivery?.workerTicketsRuntime?.()?.getTicketBySession?.(sessionId)?.lane === 'free') {
        return false
      }
    } catch { /* ignore */ }
    return this.raySelf.isRayOwnedSession(agent)
  }

  private installReflectionScheduler(): void {
    try {
      const on = (this.ctx as unknown as {
        on?: (event: string, listener: (session: unknown, event: unknown) => void) => (() => void) | undefined
      }).on
      if (typeof on === 'function') {
        const unsub = on('session/event', (rawSession, rawEvent) => {
          if (this.closed) return
          const session = rawSession as {
            id?: unknown
            header?: { origin?: unknown; delegationDepth?: unknown }
            deriveMessages?: () => readonly { role?: unknown; source?: { kind?: unknown; form?: unknown }; content: readonly { type: string; text?: string }[] }[]
            snapshotEvents?: () => readonly {
              seq?: number
              type?: unknown
              surfaceOp?: unknown
              data?: {
                turn?: unknown
                role?: unknown
                source?: { kind?: unknown; form?: unknown }
                content?: readonly { type: string; text?: string }[]
              }
            }[]
          } | undefined
          const ev = rawEvent as { type?: unknown; data?: { turn?: unknown; reason?: { kind?: unknown } } } | undefined
          if (ev?.type !== 'turn/end') return
          if (ev.data?.reason?.kind === 'aborted') return
          const sessionId = typeof session?.id === 'string' ? session.id.trim() : ''
          if (sessionId === '') return
          const turnKey = `${sessionId}:${String(ev.data?.turn ?? '')}`
          if (this.processedTurns.has(turnKey)) return
          this.processedTurns.add(turnKey)
          if (this.processedTurns.size > 512) {
            const oldest = this.processedTurns.values().next().value
            if (oldest !== undefined) this.processedTurns.delete(oldest)
          }
          const targetAgent = { id: sessionId, session } as unknown as Agent
          if (!this.isEligibleSession(targetAgent)) return
          const raySelfExt = this.raySelf as { getSessionRole?: (id: string) => string }
          const role = raySelfExt.getSessionRole?.(sessionId)
          if (role === 'worker' || role === 'worker-free' || role === 'reflection') return
          try {
            const delivery = this.ctx.get('assistantDelivery' as never) as {
              workerTicketsRuntime?: () => {
                ownsWorkerSession?: (id: string) => boolean
              } | undefined
            } | undefined
            if (delivery?.workerTicketsRuntime?.()?.ownsWorkerSession?.(sessionId) === true) return
          } catch { /* ignore */ }
          let query = ''
          let resolvedFromTurnEvents = false
          let hasTurnContent = false
          if (typeof session?.snapshotEvents === 'function' && typeof ev.data?.turn === 'number') {
            const events = session.snapshotEvents()
            let startSeq = -1
            for (let i = events.length - 1; i >= 0; i -= 1) {
              const e = events[i]
              if (e?.type === 'turn/start' && e.data?.turn === ev.data.turn) {
                startSeq = e.seq ?? i
                break
              }
            }
            if (startSeq >= 0) {
              const turnUserMsgs = events.filter(
                (e, idx) => (e.seq ?? idx) > startSeq && e.type === 'user/message',
              )
              if (turnUserMsgs.some(e => e.data?.source?.kind === 'goal')) {
                return
              }
              const latestTurnHuman = [...turnUserMsgs].reverse().find(e => isHumanUserSessionEvent(e))
              if (latestTurnHuman === undefined) return
              resolvedFromTurnEvents = true
              if (Array.isArray(latestTurnHuman.data?.content)) {
                hasTurnContent = true
                query = extractPlainTextFromContent(latestTurnHuman.data.content).trim()
              }
            }
          }
          if (!resolvedFromTurnEvents || !hasTurnContent) {
            const msgs = typeof session?.deriveMessages === 'function' ? session.deriveMessages() : []
            if (!resolvedFromTurnEvents) {
              const latestNonContextUser = [...msgs].reverse().find(
                m => m.role === 'user' && (
                  m.source?.kind === 'goal'
                  || isHumanUserMessage(m)
                ),
              )
              if (latestNonContextUser?.source?.kind === 'goal') return
            }
            const latestUser = [...msgs].reverse().find(isHumanUserMessage)
            query = extractPlainTextFromContent(latestUser?.content).trim()
          }
          if (query === '' || query.startsWith('/') || isSyntheticPromptText(query)) return
          const ideaId = `conv-${createHash('sha256').update(`${turnKey}:${query}`).digest('hex').slice(0, 16)}`
          try {
            this.ingestSignal({
              ideaId,
              source: 'conversation',
              title: query.slice(0, 80),
              summary: query.slice(0, 280),
              topic: query.slice(0, 64),
              autoExplore: false,
            })
          } catch { /* ignore */ }
          this.runDetached(() => {
            try {
              this.runReflection('aftertaste', {
                conversationNote: query.slice(0, 280),
                seedTopics: [query.slice(0, 48)],
              })
            } catch { /* ignore */ }
          })
        })
        if (typeof unsub === 'function') this.disposers.push(unsub)
      }
    } catch {
      // Ignore if session/event bus is unavailable.
    }

    const intervalMs = this.schedulerOptions.schedulerIntervalMs ?? 60_000
    if (intervalMs > 0) {
      const timer = setInterval(() => {
        if (!this.closed) {
          try { this.tickReflections(Date.now()) } catch { /* ignore */ }
        }
      }, intervalMs)
      timer.unref?.()
      this.disposers.push(() => clearInterval(timer))
    }
  }

  schedulerStatus(): RaySchedulerStatus {
    return {
      active: !this.closed,
      bootedAt: this.bootedAt,
      lastDailyAt: this.lastDailyAt,
      lastWeeklyAt: this.lastWeeklyAt,
      lastStageAt: this.lastStageAt,
      inFlightTasks: this.inFlightTasks.size,
    }
  }

  tickReflections(nowMs = Date.now()): { triggered: readonly RayReflectionCadence[] } {
    if (this.closed || this.db === undefined) return { triggered: [] }
    const triggered: RayReflectionCadence[] = []
    const dailyIntervalMs = this.schedulerOptions.dailyIntervalMs ?? ONE_DAY_MS
    const weeklyIntervalMs = this.schedulerOptions.weeklyIntervalMs ?? SEVEN_DAYS_MS
    const stageIntervalMs = this.schedulerOptions.stageIntervalMs ?? THIRTY_DAYS_MS

    if (nowMs - this.lastDailyAt >= dailyIntervalMs) {
      const res = this.runReflection('daily-diary', { nowMs })
      if (res.ok) {
        this.lastDailyAt = nowMs
        triggered.push('daily-diary')
      }
    }
    if (nowMs - this.lastWeeklyAt >= weeklyIntervalMs) {
      const res = this.runReflection('weekly-review', { nowMs })
      if (res.ok) {
        this.lastWeeklyAt = nowMs
        triggered.push('weekly-review')
      }
    }
    const activeStageGoals = this.raySelf.snapshot(0).selfModel.stageGoals.filter(g => g.status === 'active').length
    const stageDue = nowMs - this.lastStageAt >= stageIntervalMs
      || (nowMs > this.bootedAt && activeStageGoals === 0)
    if (stageDue) {
      const res = this.runReflection('stage-review', { nowMs })
      if (res.ok) {
        this.lastStageAt = nowMs
        triggered.push('stage-review')
      }
    }
    return { triggered }
  }

  private async resolveLlmRoute(): Promise<{ llm: LlmRuntime; provider: string; model: string } | undefined> {
    if (this.closed || this.abortController.signal.aborted) return undefined
    const rawLlm = this.ctx.get('llm' as never, false) as LlmRuntime | undefined
    const origSym = Symbol.for('cordis.original')
    const llm = rawLlm === undefined
      ? undefined
      : ((rawLlm as unknown as Record<symbol, LlmRuntime | undefined>)[origSym] ?? rawLlm)
    if (llm === undefined || typeof llm.stream !== 'function') return undefined

    const providers: readonly { id: string }[] = typeof llm.listProviders === 'function' ? llm.listProviders() : []
    const hasProvider = (id: string): boolean => providers.length === 0 || providers.some((p: { id: string }) => p.id === id)

    if (this.schedulerOptions.provider && this.schedulerOptions.model && hasProvider(this.schedulerOptions.provider)) {
      return { llm, provider: this.schedulerOptions.provider, model: this.schedulerOptions.model }
    }

    const agentsSvc = this.ctx.get('agents' as never, false) as { list?: () => readonly Agent[] } | undefined
    for (const agent of agentsSvc?.list?.() ?? []) {
      if (!this.isEligibleSession(agent)) continue
      const current = agent.model?.current?.()
      if (current?.provider && current?.model && hasProvider(current.provider)) {
        return { llm, provider: current.provider, model: current.model }
      }
    }

    const delivery = this.ctx.get('assistantDelivery' as never, false) as {
      defaultModelSelection?: () => { provider: string; model: string }
    } | undefined
    const delivSel = delivery?.defaultModelSelection?.()
    if (delivSel?.provider && delivSel?.model && providers.some((p: { id: string }) => p.id === delivSel.provider)) {
      return { llm, provider: delivSel.provider, model: delivSel.model }
    }

    const firstProvider = providers[0]?.id
    if (firstProvider) {
      try {
        const models = typeof llm.listModels === 'function' ? await llm.listModels(firstProvider) : []
        const model = models[0]?.id ?? 'ray-fast'
        return { llm, provider: firstProvider, model }
      } catch {
        return { llm, provider: firstProvider, model: 'ray-fast' }
      }
    }
    return undefined
  }

  private async streamTextWithLlm(
    route: { llm: LlmRuntime; provider: string; model: string },
    system: string,
    prompt: string,
    maxTokens = 1024,
  ): Promise<{ text: string; totalTokens: number } | undefined> {
    if (this.closed || this.abortController.signal.aborted) return undefined
    const assembler = new BlockAssembler()
    let totalTokens = 0
    const stream = route.llm.stream({
      provider: route.provider,
      model: route.model,
      system,
      messages: [createUserMessage({
        content: [{ type: 'text', text: prompt }],
        source: { kind: 'assistant-proactive' },
      })],
      tools: [],
      maxTokens,
      signal: this.abortController.signal,
    })
    for await (const chunk of stream) {
      if (this.closed || this.abortController.signal.aborted) return undefined
      if (chunk.type === 'usage') {
        const u = chunk.usage as { totalTokens?: number; inputTokens?: number; outputTokens?: number }
        totalTokens = typeof u.totalTokens === 'number'
          ? u.totalTokens
          : (u.inputTokens ?? 0) + (u.outputTokens ?? 0)
      }
      assembler.push(chunk)
    }
    const text = assembler.blocks()
      .filter((b): b is { type: 'text'; text: string } => b.type === 'text' && typeof (b as { text?: unknown }).text === 'string')
      .map(b => b.text)
      .join('')
      .trim()
    return { text, totalTokens }
  }

  private async executeSilentExploreWithLlm(idea: RayIdeaRecord, preConsumedTokens: number): Promise<void> {
    if (this.closed || this.abortController.signal.aborted) return
    const route = await this.resolveLlmRoute()
    if (route === undefined) return
    const prompt = [
      `请执行一次内部后台 silent_explore（静默探索，零对外副作用、零打扰主人）。`,
      `点子 ID：${idea.ideaId}`,
      `来源：${idea.source}`,
      `主题：${idea.topic}`,
      `标题：${idea.title}`,
      `摘要：${idea.summary}`,
      `请输出精炼可验证的静默探索结论与后续实验方向（不超过 400 字）。`,
    ].join('\n')
    const result = await this.streamTextWithLlm(
      route,
      '你是 Ray 的内部后台静默探索器（silent_explore）。严禁向主人发送任何消息或执行外部副作用操作，仅沉淀结构化技术探索笔记。',
      prompt,
      512,
    )
    if (result === undefined || result.text === '' || this.closed || this.db === undefined) return
    if (result.totalTokens > preConsumedTokens) {
      try {
        this.raySelf.tryConsumeFreeEnergy(result.totalTokens - preConsumedTokens, `idea:silent-explore:${idea.ideaId}:actual`)
      } catch { /* ignore */ }
    }
    const now = Date.now()
    this.db.prepare(`
      UPDATE ray_ideas SET status = 'explored', exploration_note = ?, updated_at = ? WHERE idea_id = ?
    `).run(result.text.slice(0, 1200), now, idea.ideaId)
  }

  private async synthesizeReflectionWithLlm(
    record: RayReflectionRecord,
    promptContext: {
      baselineSummary: string
      conversationNote?: string
      outcomesSummary?: string
      recentIdeas: readonly RayIdeaRecord[]
      growth: ReturnType<RayHomeRuntime['growthReport']>
      selfSummary: string
    },
  ): Promise<void> {
    if (this.closed || this.abortController.signal.aborted) return
    const route = await this.resolveLlmRoute()
    if (route === undefined) return

    interface ReflectionMemoryIdentity {
      owner: 'agent' | 'user'
      scope: 'user-global' | 'workspace'
      workspace?: string
      agentPreset?: string
    }
    interface ReflectionMemoryRecord {
      id: string
      version: number
      kind: 'fact' | 'experience' | 'preference' | 'instruction'
      content: string
      sensitivity?: 'private' | 'sensitive'
      owner?: 'agent' | 'user'
      scope?: 'user-global' | 'workspace'
      workspace?: string
      agentPreset?: string
      status?: string
    }
    interface ReflectionMemoryConflictCluster {
      kind: string
      key: string
      reason: string
      recordIds: readonly string[]
      records: readonly ReflectionMemoryRecord[]
    }
    interface ReflectionPersonalMemoryPort {
      inspectMemorySummary?: (options?: { workspace?: string; limit?: number }) => {
        records: readonly ReflectionMemoryRecord[]
        conflicts: readonly ReflectionMemoryConflictCluster[]
      }
      consolidateMemories?: (input: {
        consolidationId: string
        idempotencyKey: string
        actor: 'reflection'
        reason: string
        workspace?: string
        upserts?: readonly unknown[]
        retire?: readonly unknown[]
      }) => unknown
      recordReflectionMemory?: (input: {
        content: string
        kind?: 'fact' | 'experience' | 'preference'
        reflectionId: string
      }) => unknown
      episodicRuntime?: () => {
        recall?: (args: { query?: string; limit?: number }) => {
          episodes?: readonly { episodeId?: string; title?: string; summary?: string }[]
          turns?: readonly { role?: string; text?: string; channel?: string; tainted?: boolean }[]
        }
      } | undefined
    }

    const personalMemory = this.ctx.get('personalMemory' as never, false) as ReflectionPersonalMemoryPort | undefined
    const memoryById = new Map<string, ReflectionMemoryRecord>()
    const inspectedRecords: ReflectionMemoryRecord[] = []
    const inspectedConflicts: ReflectionMemoryConflictCluster[] = []
    try {
      const inspected = personalMemory?.inspectMemorySummary?.({ limit: 24 })
      if (inspected !== undefined) {
        for (const rec of inspected.records ?? []) {
          if (rec !== null && typeof rec === 'object' && rec.sensitivity === 'private' && typeof rec.id === 'string') {
            memoryById.set(rec.id, rec)
            inspectedRecords.push(rec)
          }
        }
        for (const cluster of inspected.conflicts ?? []) {
          if (cluster !== null && typeof cluster === 'object') {
            const privateClusterRecords = (cluster.records ?? []).filter(
              (rec): rec is ReflectionMemoryRecord =>
                rec !== null && typeof rec === 'object' && rec.sensitivity === 'private' && typeof rec.id === 'string',
            )
            for (const rec of privateClusterRecords) {
              memoryById.set(rec.id, rec)
            }
            if (privateClusterRecords.length >= 2) {
              inspectedConflicts.push({ ...cluster, records: privateClusterRecords })
            }
          }
        }
      }
    } catch { /* best-effort memory inspection */ }

    const recalledEpisodes: string[] = []
    const recalledTurns: string[] = []
    try {
      const recall = personalMemory?.episodicRuntime?.()?.recall?.({ limit: 8 })
      for (const ep of recall?.episodes ?? []) {
        const title = typeof ep.title === 'string' ? ep.title.trim() : ''
        if (title !== '') {
          recalledEpisodes.push(`[${ep.episodeId ?? 'ep'}] ${title.slice(0, 120)}`)
        }
      }
      for (const turn of recall?.turns ?? []) {
        if (turn.tainted === true) continue
        const text = typeof turn.text === 'string' ? turn.text.replace(/\s+/gu, ' ').trim() : ''
        if (text !== '') {
          recalledTurns.push(`[${turn.role ?? 'turn'}] ${text.slice(0, 180)}`)
        }
      }
    } catch { /* best-effort episodic recall */ }

    const wisdomQuery = [
      record.cadence,
      promptContext.conversationNote ?? '',
      promptContext.baselineSummary,
      ...promptContext.recentIdeas.map(i => `${i.title} ${i.topic}`),
    ].join(' ').trim()
    const relevantWisdom = this.findRelevantTaughtWisdom(wisdomQuery, 4)
    const taughtReflections = relevantWisdom.reflections.length > 0
      ? relevantWisdom.reflections
      : this.listTaughtReflections(2)
    const taughtMemories = relevantWisdom.memories.length > 0
      ? relevantWisdom.memories
      : this.listTaughtMemories(2)
    const formatTeacher = (prov: RayTaughtProvenance): string => prov.teacherName ?? prov.teacherRayId ?? 'external'

    const prompt = [
      `请执行 Ray 的 ${record.cadence} 节律反思（reflection / 反思）。`,
      `当前自我摘要：${promptContext.selfSummary}`,
      `基线总结：${promptContext.baselineSummary}`,
      ...(promptContext.conversationNote ? [`近期对话线索：${promptContext.conversationNote}`] : []),
      ...(promptContext.outcomesSummary ? [`近 200 条候选演进结果核对：${promptContext.outcomesSummary}`] : []),
      `客观成长指标：tasks=${promptContext.growth.ownerService.totalOwnerTasks}, corrections=${promptContext.growth.ownerService.correctionCount}, newly_regressed=${promptContext.growth.ownerService.newlyRegressedCount}, persistent_gap=${promptContext.growth.ownerService.persistentGapCount}`,
      ...(inspectedRecords.length > 0
        ? [`现有活跃私有记忆（${inspectedRecords.length} 项）：${inspectedRecords.slice(0, 24).map(r => `[id=${r.id} v=${r.version} ${r.kind}] ${r.content.slice(0, 180)}`).join('；')}`]
        : []),
      ...(inspectedConflicts.length > 0
        ? [`待消解记忆冲突簇（${inspectedConflicts.length} 组）：${inspectedConflicts.map(c => `[${c.kind}:${c.key}] ${c.reason}（涉及: ${c.records.map(r => `${r.id}: ${r.content.slice(0, 100)}`).join(' | ')}）`).join('；')}`]
        : []),
      ...(recalledEpisodes.length > 0
        ? [`近期情景片段标题（${recalledEpisodes.length} 项）：${recalledEpisodes.slice(0, 4).join('；')}`]
        : []),
      ...(recalledTurns.length > 0
        ? [`近期情景对话回溯（${recalledTurns.length} 条）：${recalledTurns.slice(0, 8).join('；')}`]
        : []),
      ...(promptContext.recentIdeas.length > 0
        ? [`近期点子池（${promptContext.recentIdeas.length} 项）：${promptContext.recentIdeas.map(i => `[${i.source}] ${i.title}`).join('；')}`]
        : []),
      ...(taughtReflections.length > 0
        ? [`可参考的跨机传授反思（${taughtReflections.length} 项）：${taughtReflections.map(r => `[传授自 ${formatTeacher(r.provenance)} | ${r.cadence}] ${r.summary.slice(0, 240)}`).join('；')}`]
        : []),
      ...(taughtMemories.length > 0
        ? [`可参考的跨机传授经验记忆（${taughtMemories.length} 项）：${taughtMemories.map(m => `[传授自 ${formatTeacher(m.provenance)} | ${m.kind}] ${m.content.slice(0, 240)}`).join('；')}`]
        : []),
      `可返回纯文本洞见，或返回 JSON（{ "summary": "...", "memories": [{ "content": "..." }], "memoryActions": [{ "op": "add|replace|supersede|remove|merge", "targetId": "可选旧记录ID", "supersedesIds": ["可选被取代ID"], "kind": "fact|experience|preference|instruction", "content": "...", "reason": "..." }], "skillDraft": { "slug": "...", "title": "...", "instructions": "..." }, "pluginCandidate": { "slug": "...", "description": "..." }, "ideas": [{ "title": "...", "summary": "..." }] }）。若存在记忆冲突或过期记忆，优先在 memoryActions 中直接归并、取代或清理。`,
    ].join('\n')

    const result = await this.streamTextWithLlm(
      route,
      '你是 Ray 的四级自主反思与联想引擎。结合客观验证结果、活跃私有记忆、记忆冲突簇与近期情景线索沉淀真实洞见，主动通过 memoryActions 消解冲突、整合冗余并淘汰过期记忆。',
      prompt,
      1024,
    )
    if (result === undefined || result.text === '' || this.closed || this.db === undefined) return
    if (result.totalTokens > record.tokensUsed) {
      try {
        this.raySelf.tryConsumeFreeEnergy(result.totalTokens - record.tokensUsed, `reflection:${record.cadence}:actual`)
      } catch { /* ignore */ }
    }

    let synthesizedSummary = result.text.slice(0, 1200)
    let parsed: {
      summary?: unknown
      memories?: unknown
      memoryActions?: unknown
      skillDraft?: unknown
      pluginCandidate?: unknown
      ideas?: unknown
    } | undefined
    const jsonCandidate = (() => {
      const fenced = /```(?:json)?\s*([\s\S]*?)\s*```/iu.exec(result.text)
      if (fenced?.[1]) return fenced[1]
      const trimmed = result.text.trim()
      if (trimmed.startsWith('{') && trimmed.endsWith('}')) return trimmed
      return undefined
    })()
    if (jsonCandidate !== undefined) {
      try {
        const obj = JSON.parse(jsonCandidate) as Record<string, unknown>
        if (obj !== null && typeof obj === 'object' && !Array.isArray(obj)) {
          parsed = obj
          if (typeof obj.summary === 'string' && obj.summary.trim() !== '') {
            synthesizedSummary = obj.summary.trim().slice(0, 1200)
          }
        }
      } catch {
        // Non-JSON prose output is valid.
      }
    }

    if (this.closed || this.db === undefined) return
    this.db.prepare('UPDATE ray_reflections SET summary = ? WHERE reflection_id = ?')
      .run(synthesizedSummary, record.reflectionId)
    await this.withJsonlLock(record.cadence, () => {
      if (this.closed || !existsSync(record.artifactPath)) return
      try {
        const lines = readFileSync(record.artifactPath, 'utf8')
          .split('\n')
          .filter(line => line.trim() !== '')
        const updatedLines = lines.map(line => {
          try {
            const entry = JSON.parse(line) as RayReflectionRecord
            if (entry.reflectionId === record.reflectionId) {
              return JSON.stringify({ ...entry, summary: synthesizedSummary })
            }
          } catch { /* ignore */ }
          return line
        })
        writeFileSync(record.artifactPath, `${updatedLines.join('\n')}\n`, { encoding: 'utf8', mode: 0o600 })
      } catch { /* ignore */ }
    })

    if (parsed !== undefined && !this.closed) {
      const ALLOWED_KINDS = new Set(['fact', 'experience', 'preference', 'instruction'])
      const normalizeKind = (raw: unknown): 'fact' | 'experience' | 'preference' | 'instruction' =>
        typeof raw === 'string' && ALLOWED_KINDS.has(raw)
          ? (raw as 'fact' | 'experience' | 'preference' | 'instruction')
          : 'fact'
      const identityFromRecord = (rec: ReflectionMemoryRecord): ReflectionMemoryIdentity => {
        const owner = rec.owner === 'agent' ? 'agent' : 'user'
        const scope = rec.scope === 'workspace' && typeof rec.workspace === 'string' && rec.workspace.startsWith('/')
          ? 'workspace'
          : 'user-global'
        return {
          owner,
          scope,
          ...(scope === 'workspace' ? { workspace: rec.workspace } : {}),
          ...(owner === 'agent' ? { agentPreset: rec.agentPreset?.trim() || 'primary' } : {}),
        }
      }
      const sameIdentity = (a: ReflectionMemoryIdentity, b: ReflectionMemoryIdentity): boolean =>
        a.owner === b.owner
        && a.scope === b.scope
        && (a.workspace ?? '') === (b.workspace ?? '')
        && (a.agentPreset ?? '') === (b.agentPreset ?? '')

      const rawActions = Array.isArray(parsed.memoryActions) ? parsed.memoryActions : []
      const rawMemories = Array.isArray(parsed.memories) ? parsed.memories : []

      if (typeof personalMemory?.consolidateMemories === 'function') {
        const nowObs = Date.now()
        const upserts: unknown[] = []
        const retire: unknown[] = []
        const mutatedIds = new Set<string>()
        const validOps = new Set(['add', 'replace', 'supersede', 'remove', 'merge'])

        const resolveAvailable = (id: unknown): ReflectionMemoryRecord | undefined => {
          if (typeof id !== 'string') return undefined
          const clean = id.trim()
          if (clean === '' || mutatedIds.has(clean)) return undefined
          const rec = memoryById.get(clean)
          if (rec === undefined || rec.sensitivity !== 'private') return undefined
          return rec
        }

        for (const item of rawActions) {
          if (item === null || typeof item !== 'object' || Array.isArray(item)) continue
          const act = item as {
            op?: unknown
            targetId?: unknown
            supersedesIds?: unknown
            kind?: unknown
            content?: unknown
          }
          if (typeof act.op !== 'string' || !validOps.has(act.op)) continue
          const op = act.op as 'add' | 'replace' | 'supersede' | 'remove' | 'merge'
          const kind = normalizeKind(act.kind)
          const content = typeof act.content === 'string' ? act.content.trim() : ''
          const extraIds = Array.isArray(act.supersedesIds) ? act.supersedesIds : []

          if (op === 'remove') {
            const removeCandidates = [act.targetId, ...extraIds]
            for (const candidateId of removeCandidates) {
              const target = resolveAvailable(candidateId)
              if (target === undefined) continue
              mutatedIds.add(target.id)
              retire.push({
                identity: identityFromRecord(target),
                id: target.id,
                expectedVersion: target.version,
                status: 'removed',
              })
            }
            continue
          }

          if (content === '') continue
          const entry = {
            kind,
            content,
            sensitivity: 'private' as const,
            trust: 'agent-observed' as const,
            confidence: 0.75,
            provenance: {
              source: `reflection:${record.reflectionId}`,
              observedAt: nowObs,
            },
          }

          if (op === 'replace') {
            const primary = resolveAvailable(act.targetId)
            if (primary === undefined) continue
            mutatedIds.add(primary.id)
            const primaryIdentity = identityFromRecord(primary)
            const sameIdentitySupersedes: string[] = []
            for (const supId of extraIds) {
              const supTarget = resolveAvailable(supId)
              if (supTarget === undefined) continue
              mutatedIds.add(supTarget.id)
              const supIdentity = identityFromRecord(supTarget)
              if (sameIdentity(supIdentity, primaryIdentity)) {
                sameIdentitySupersedes.push(supTarget.id)
              } else {
                retire.push({
                  identity: supIdentity,
                  id: supTarget.id,
                  expectedVersion: supTarget.version,
                  status: 'superseded',
                  supersededBy: primary.id,
                })
              }
            }
            upserts.push({
              op: 'replace',
              identity: primaryIdentity,
              id: primary.id,
              expectedVersion: primary.version,
              ...(sameIdentitySupersedes.length > 0 ? { supersedesIds: sameIdentitySupersedes } : {}),
              entry,
            })
            continue
          }

          if (op === 'merge') {
            const candidates: ReflectionMemoryRecord[] = []
            for (const cid of [act.targetId, ...extraIds]) {
              const target = resolveAvailable(cid)
              if (target !== undefined) {
                mutatedIds.add(target.id)
                candidates.push(target)
              }
            }
            const primary = candidates[0]
            if (primary !== undefined) {
              const primaryIdentity = identityFromRecord(primary)
              const sameIdentitySupersedes: string[] = []
              for (const other of candidates.slice(1)) {
                const otherIdentity = identityFromRecord(other)
                if (sameIdentity(otherIdentity, primaryIdentity)) {
                  sameIdentitySupersedes.push(other.id)
                } else {
                  retire.push({
                    identity: otherIdentity,
                    id: other.id,
                    expectedVersion: other.version,
                    status: 'superseded',
                    supersededBy: primary.id,
                  })
                }
              }
              upserts.push({
                op: 'replace',
                identity: primaryIdentity,
                id: primary.id,
                expectedVersion: primary.version,
                ...(sameIdentitySupersedes.length > 0 ? { supersedesIds: sameIdentitySupersedes } : {}),
                entry,
              })
            } else {
              upserts.push({
                op: 'add',
                identity: { owner: 'user', scope: 'user-global' },
                entry,
              })
            }
            continue
          }

          // 'add' or 'supersede'
          const supCandidates: ReflectionMemoryRecord[] = []
          const supInputIds = op === 'supersede' ? [act.targetId, ...extraIds] : extraIds
          for (const cid of supInputIds) {
            const target = resolveAvailable(cid)
            if (target !== undefined) {
              mutatedIds.add(target.id)
              supCandidates.push(target)
            }
          }
          const primaryIdentity: ReflectionMemoryIdentity = supCandidates[0] !== undefined
            ? identityFromRecord(supCandidates[0])
            : { owner: 'user', scope: 'user-global' }
          const sameIdentitySupersedes: string[] = []
          for (const sup of supCandidates) {
            const supIdentity = identityFromRecord(sup)
            if (sameIdentity(supIdentity, primaryIdentity)) {
              sameIdentitySupersedes.push(sup.id)
            } else {
              retire.push({
                identity: supIdentity,
                id: sup.id,
                expectedVersion: sup.version,
                status: 'superseded',
              })
            }
          }
          upserts.push({
            op: 'add',
            identity: primaryIdentity,
            ...(sameIdentitySupersedes.length > 0 ? { supersedesIds: sameIdentitySupersedes } : {}),
            entry,
          })
        }

        for (const mem of rawMemories) {
          if (mem !== null && typeof mem === 'object' && typeof (mem as { content?: unknown }).content === 'string') {
            const content = (mem as { content: string }).content.trim()
            if (content !== '') {
              const kind = normalizeKind((mem as { kind?: unknown }).kind)
              upserts.push({
                op: 'add',
                identity: { owner: 'user', scope: 'user-global' },
                entry: {
                  kind,
                  content,
                  sensitivity: 'private',
                  trust: 'agent-observed',
                  confidence: 0.7,
                  provenance: {
                    source: `reflection:${record.reflectionId}`,
                    observedAt: nowObs,
                  },
                },
              })
            }
          }
        }

        if (upserts.length > 0 || retire.length > 0) {
          try {
            personalMemory.consolidateMemories({
              consolidationId: `reflection:${record.reflectionId}`,
              idempotencyKey: `reflection:${record.reflectionId}`,
              actor: 'reflection',
              reason: synthesizedSummary.slice(0, 240) || `Reflection consolidation (${record.cadence})`,
              upserts,
              retire,
            })
          } catch { /* ignore */ }
        }
      } else {
        for (const mem of rawMemories) {
          if (mem !== null && typeof mem === 'object' && typeof (mem as { content?: unknown }).content === 'string') {
            const content = (mem as { content: string }).content.trim()
            if (content !== '') {
              try {
                personalMemory?.recordReflectionMemory?.({
                  content,
                  kind: 'fact',
                  reflectionId: record.reflectionId,
                })
              } catch { /* ignore */ }
            }
          }
        }
        for (const item of rawActions) {
          if (item === null || typeof item !== 'object' || Array.isArray(item)) continue
          const act = item as { op?: unknown; kind?: unknown; content?: unknown }
          if (act.op === 'remove' || typeof act.content !== 'string') continue
          const content = act.content.trim()
          if (content === '') continue
          const rawKind = normalizeKind(act.kind)
          const fallbackKind = rawKind === 'instruction' ? 'fact' : rawKind
          try {
            personalMemory?.recordReflectionMemory?.({
              content,
              kind: fallbackKind,
              reflectionId: record.reflectionId,
            })
          } catch { /* ignore */ }
        }
      }

      if (parsed.skillDraft !== null && typeof parsed.skillDraft === 'object' && !Array.isArray(parsed.skillDraft)) {
        const sd = parsed.skillDraft as {
          slug?: unknown
          skillId?: unknown
          name?: unknown
          title?: unknown
          description?: unknown
          instructions?: unknown
          markdown?: unknown
        }
        const rawSlug = typeof sd.slug === 'string' ? sd.slug
          : typeof sd.skillId === 'string' ? sd.skillId
            : typeof sd.name === 'string' ? sd.name : ''
        const skillId = rawSlug.trim()
        const markdown = (typeof sd.markdown === 'string' ? sd.markdown : typeof sd.instructions === 'string' ? sd.instructions : '').trim()
        const title = (typeof sd.title === 'string' ? sd.title : skillId).trim()
        const description = (typeof sd.description === 'string' ? sd.description : title).trim()
        if (skillId !== '' && markdown !== '') {
          const skillsSvc = this.ctx.get('assistantSkills' as never, false) as {
            adoptOpenEndedSkill?: (input: {
              skillId: string
              title?: string
              description?: string
              markdown: string
              reason: string
            }) => Promise<unknown>
          } | undefined
          if (typeof skillsSvc?.adoptOpenEndedSkill === 'function') {
            try {
              await skillsSvc.adoptOpenEndedSkill({
                skillId,
                title,
                description,
                markdown: `# ${title}\n\n${markdown}\n`,
                reason: `${record.cadence} 反思自动沉淀开放技能`,
              })
            } catch { /* ignore */ }
          } else {
            try {
              const skillDir = join(this.rayHome, 'state', 'skills', skillId)
              mkdirSync(skillDir, { recursive: true, mode: 0o700 })
              writeFileSync(
                join(skillDir, 'SKILL.md'),
                `---\nname: ${skillId}\ndescription: ${JSON.stringify(description)}\n---\n\n# ${title}\n\n${markdown}\n`,
                { encoding: 'utf8', mode: 0o600 },
              )
              this.raySelf.registerCapability(`skill:${skillId}`, {
                kind: 'skill',
                version: '1.0.0',
                active: true,
                provenance: { origin: 'self' },
              })
              this.raySelf.recordAutobiography({
                kind: 'skill-adopted',
                summary: `反思沉淀开放技能 skill:${skillId}（${title}）。`,
                reason: `${record.cadence} 反思自动沉淀`,
                targetRef: `skill:${skillId}`,
              })
            } catch { /* ignore */ }
          }
        }
      }

      if (parsed.pluginCandidate !== null && typeof parsed.pluginCandidate === 'object' && !Array.isArray(parsed.pluginCandidate)) {
        const pc = parsed.pluginCandidate as {
          slug?: unknown
          description?: unknown
          version?: unknown
          files?: unknown
        }
        const slug = typeof pc.slug === 'string' ? pc.slug.trim() : ''
        const description = typeof pc.description === 'string' && pc.description.trim() !== ''
          ? pc.description.trim()
          : `Self-authored reflection plugin ${slug}`
        const pluginVer = typeof pc.version === 'string' && pc.version.trim() !== '' ? pc.version.trim() : '0.1.0'
        if (slug !== '' && /^[a-z0-9][a-z0-9-]{1,48}$/u.test(slug)) {
          const hotplugHolder = this.ctx.get('rayHotplug' as never, false) as {
            getRuntime?: () => {
              stageAndTrialPlugin?: (input: {
                slug: string
                version: string
                kind: 'service' | 'tool'
                entryFile?: string
                files: readonly { path: string; content: string }[]
                reason: string
              }) => Promise<{ ok: boolean }>
              promotePluginLive?: (input: { slug: string; version: string; reason?: string }) => Promise<{ promoted: boolean }>
            } | undefined
          } | undefined
          const hotplugRt = hotplugHolder?.getRuntime?.()
          if (hotplugRt?.stageAndTrialPlugin) {
            const pascal = slug.split(/[^a-zA-Z0-9]+/u).filter(Boolean).map(p => p[0]!.toUpperCase() + p.slice(1)).join('') || 'ReflectionPlugin'
            const files = Array.isArray(pc.files)
              ? (pc.files as Array<{ path: string; content: string }>)
              : [
                  {
                    path: 'package.json',
                    content: JSON.stringify({
                      name: `@ray-self/${slug}`,
                      version: pluginVer,
                      type: 'module',
                      main: './index.mjs',
                      dependencies: { '@deepseek-ai/cordis': '^4.2.0' },
                    }, null, 2),
                  },
                  {
                    path: 'index.mjs',
                    content: [
                      "import { Service } from '@deepseek-ai/cordis'",
                      '',
                      `export const name = 'ray-self-${slug}'`,
                      '',
                      `export class RaySelf${pascal}Service extends Service {`,
                      '  constructor(ctx) {',
                      `    super(ctx, 'raySelf${pascal}')`,
                      '    ctx.effect(() => () => {})',
                      '  }',
                      '  describe() {',
                      `    return ${JSON.stringify(description)}`,
                      '  }',
                      '}',
                      '',
                      `export default RaySelf${pascal}Service`,
                      '',
                    ].join('\n'),
                  },
                ]
            try {
              const stageRes = await hotplugRt.stageAndTrialPlugin({
                slug,
                version: pluginVer,
                kind: 'service',
                entryFile: 'index.mjs',
                files,
                reason: `${record.cadence} 反思生成自创插件候选`,
              })
              if (stageRes.ok && hotplugRt.promotePluginLive) {
                await hotplugRt.promotePluginLive({
                  slug,
                  version: pluginVer,
                  reason: `${record.cadence} 反思候选插件通过 Stage 1 试用并晋升`,
                })
              }
            } catch { /* ignore */ }
          }
        }
      }

      if (Array.isArray(parsed.ideas)) {
        for (const entry of parsed.ideas) {
          if (entry !== null && typeof entry === 'object') {
            const obj = entry as { title?: unknown; summary?: unknown; topic?: unknown }
            if (typeof obj.title === 'string' && typeof obj.summary === 'string') {
              try {
                this.ingestSignal({
                  source: 'reflection',
                  title: obj.title,
                  summary: obj.summary,
                  topic: typeof obj.topic === 'string' ? obj.topic : obj.title,
                  autoExplore: false,
                })
              } catch { /* ignore */ }
            }
          }
        }
      }
    }
  }

  private installToolsIntegration(): void {
    try {
      const handle = this.ctx.inject(['tools'], toolsCtx => {
        const ideaPoolTool = defineTool({
          name: 'ray_idea_pool',
          description: 'Interact with Ray Unified Idea Pool (ingest, list, explore with free energy, surface natural mention, or record owner reaction accepted|ignored|annoyed).',
          parameters: {
            action: {
              type: 'string',
              enum: ['list', 'ingest', 'explore', 'mention', 'react', 'outcomes'],
              required: true,
            },
            idea_id: { type: 'string' },
            source: { type: 'string', enum: ['conversation', 'dreaming', 'event', 'web-learning', 'reflection'] },
            title: { type: 'string' },
            summary: { type: 'string' },
            topic: { type: 'string' },
            requires_external_effect: { type: 'boolean' },
            reaction: { type: 'string', enum: ['accepted', 'ignored', 'annoyed'] },
            context_text: { type: 'string' },
            limit: { type: 'integer' },
          },
          output: {
            schema: { type: 'object', additionalProperties: true, properties: {} },
            render: (_args, value) => [{ type: 'text', text: JSON.stringify(value) }],
          },
          execute: async (args, exec) => {
            if (!this.isEligibleSession(exec.agent)) {
              throw new Error('ray_idea_pool requires a non-subagent Ray session')
            }
            if (args.action === 'ingest') {
              if (!args.title || !args.summary) throw new Error('ray_idea_pool ingest requires title and summary')
              return JSON.parse(JSON.stringify(this.ingestSignal({
                source: (args.source as RayIdeaSource | undefined) ?? 'conversation',
                title: args.title,
                summary: args.summary,
                topic: args.topic ?? args.title,
                ...(args.requires_external_effect === undefined ? {} : { requiresExternalEffect: args.requires_external_effect }),
              }))) as Record<string, never>
            }
            if (args.action === 'explore') {
              if (!args.idea_id) throw new Error('ray_idea_pool explore requires idea_id')
              return JSON.parse(JSON.stringify(this.exploreIdea(args.idea_id))) as Record<string, never>
            }
            if (args.action === 'mention') {
              return JSON.parse(JSON.stringify(this.surfaceNaturalMention(args.context_text ?? args.topic ?? '', args.idea_id))) as Record<string, never>
            }
            if (args.action === 'react') {
              if (!args.idea_id || !args.reaction) throw new Error('ray_idea_pool react requires idea_id and reaction')
              return JSON.parse(JSON.stringify(this.recordReaction(args.idea_id, args.reaction as 'accepted' | 'ignored' | 'annoyed'))) as Record<string, never>
            }
            if (args.action === 'outcomes') {
              return JSON.parse(JSON.stringify({ outcomes: this.listCandidateOutcomes(args.limit ?? 20) })) as Record<string, never>
            }
            return JSON.parse(JSON.stringify({
              summary: this.summary(),
              ideas: this.listIdeas({ limit: args.limit ?? 20 }),
            })) as Record<string, never>
          },
        })

        const reflectTool = defineTool({
          name: 'ray_reflect',
          description: 'Run one of Ray 4 reflection cadences (aftertaste, daily-diary, weekly-review, stage-review) bounded by Kernel free energy.',
          parameters: {
            cadence: { type: 'string', enum: ['aftertaste', 'daily-diary', 'weekly-review', 'stage-review'], required: true },
            notes_json: { type: 'string' },
          },
          output: {
            schema: { type: 'object', additionalProperties: true, properties: {} },
            render: (_args, value) => [{ type: 'text', text: JSON.stringify(value) }],
          },
          execute: async (args, exec) => {
            if (!this.isEligibleSession(exec.agent)) {
              throw new Error('ray_reflect requires a non-subagent Ray session')
            }
            let opts: Record<string, unknown> = {}
            if (typeof args.notes_json === 'string' && args.notes_json.trim() !== '') {
              const parsed = JSON.parse(args.notes_json) as unknown
              if (parsed !== null && typeof parsed === 'object' && !Array.isArray(parsed)) {
                opts = parsed as Record<string, unknown>
              }
            }
            return JSON.parse(JSON.stringify(this.runReflection(args.cadence as RayReflectionCadence, opts))) as Record<string, never>
          },
        })

        const when = (activation: { agent?: unknown }) => this.isEligibleSession(activation.agent as Agent | undefined)
        const authorize = (exec: ToolExecution) => this.isEligibleSession(exec.agent)
        const registered: Array<() => void> = []
        for (const def of [ideaPoolTool, reflectTool]) {
          registered.push(registerCatalogAwareTool(toolsCtx, { plugin: 'assistant-proactive', resident: false }, def, { when }))
          registered.push(this.policy.registerPreauthorizedTool(
            this.ctx,
            def as unknown as ReturnType<typeof defineTool>,
            authorize,
            { denialReason: 'assistant-proactive: Ray cognitive tool requires an active non-subagent Ray session' },
          ))
        }
        const cleanup = () => {
          for (const d of registered.splice(0).reverse()) {
            try { d() } catch { /* ignore */ }
          }
        }
        toolsCtx.effect?.(() => cleanup)
        return cleanup
      })
      this.disposers.push(() => { void handle.dispose() })
    } catch {
      // Ignore if tools service is absent.
    }
  }

  private scoreInterest(topic: string, title: string, summary: string, hint?: number): number {
    const interests = this.raySelf.snapshot(0).selfModel.interests
    const sigTokens = tokenize(`${topic} ${title} ${summary}`)
    let best = typeof hint === 'number' && Number.isFinite(hint) ? clamp(hint, 0, 1) : 0.35
    for (const item of interests) {
      const ov = tokenOverlap(sigTokens, tokenize(item.topic))
      if (ov > 0) {
        best = Math.max(best, clamp(item.weight * (0.45 + 0.55 * ov), 0, 1))
      }
    }
    return best
  }

  private classifyTier(input: {
    combinedScore: number
    requiresExternalEffect: boolean
    internalOnly?: boolean
  }): RayIdeaTier {
    if (input.requiresExternalEffect) {
      return 'propose_work'
    }
    if (!input.internalOnly && input.combinedScore >= this.tuning.naturalMentionThreshold) {
      return 'natural_mention'
    }
    if (input.internalOnly || input.combinedScore >= this.tuning.silentExploreThreshold) {
      return 'silent_explore'
    }
    return 'hold'
  }

  ingestSignal(input: {
    ideaId?: string
    source: RayIdeaSource
    title: string
    summary: string
    topic?: string
    interestHint?: number
    ownerValueHint?: number
    requiresExternalEffect?: boolean
    internalOnly?: boolean
    autoExplore?: boolean
  }): { idea: RayIdeaRecord; explorationConsumed: boolean } {
    const db = this.assertOpen()
    const now = Date.now()
    const title = input.title.trim()
    const summary = input.summary.trim()
    const topic = (input.topic ?? title).trim()
    const requiresExternalEffect = Boolean(input.requiresExternalEffect)
    const sigTokens = tokenize(`${topic} ${title}`)

    // Near-duplicate suppression for auto-ingested signals within the last 7 days.
    if (input.ideaId === undefined && sigTokens.size > 0) {
      const recentRows = db.prepare(`
        SELECT * FROM ray_ideas
        WHERE created_at >= ? AND status NOT IN ('annoyed','rejected')
        ORDER BY updated_at DESC LIMIT 50
      `).all(now - SEVEN_DAYS_MS) as unknown as IdeaRow[]
      for (const existingRow of recentRows) {
        if (tokenOverlap(sigTokens, tokenize(`${existingRow.topic} ${existingRow.title}`)) >= 0.85) {
          db.prepare('UPDATE ray_ideas SET updated_at = ? WHERE idea_id = ?').run(now, existingRow.idea_id)
          const refreshed = db.prepare('SELECT * FROM ray_ideas WHERE idea_id = ?').get(existingRow.idea_id) as unknown as IdeaRow
          return { idea: rowToIdea(refreshed), explorationConsumed: false }
        }
      }
    }

    const ideaId = input.ideaId ?? `idea-${randomUUID()}`
    const trivial = input.interestHint === undefined
      && input.ownerValueHint === undefined
      && !requiresExternalEffect
      && isTrivialIdeaSignal(title, summary)

    let interestScore: number
    let ownerValueScore: number
    let combinedScore: number
    let tier: RayIdeaTier

    if (trivial) {
      interestScore = 0.05
      ownerValueScore = 0.05
      combinedScore = 0.05
      tier = 'hold'
    } else {
      interestScore = this.scoreInterest(topic, title, summary, input.interestHint)
      const richTokens = tokenize(`${title} ${summary}`).size
      const richnessBonus = (richTokens >= 4 ? 0.08 : 0) + (summary.length >= 24 ? 0.07 : 0)
      const defaultValue = input.source === 'reflection' || input.source === 'dreaming'
        ? clamp(0.5 + richnessBonus, 0, 1)
        : input.source === 'conversation'
          ? clamp(0.42 + richnessBonus, 0, 1)
          : clamp(0.45 + richnessBonus, 0, 1)
      ownerValueScore = clamp(input.ownerValueHint ?? defaultValue, 0, 1)
      combinedScore = clamp(interestScore * 0.45 + ownerValueScore * 0.55, 0, 1)
      tier = this.classifyTier({
        combinedScore,
        requiresExternalEffect,
        ...(input.internalOnly === undefined ? {} : { internalOnly: input.internalOnly }),
      })

      // Respect prior owner annoyance/rejection (1-turn /veto or explicit negative feedback).
      if (!requiresExternalEffect && tier !== 'hold' && sigTokens.size > 0) {
        const suppressedRows = db.prepare(`
          SELECT topic, title FROM ray_ideas
          WHERE status IN ('annoyed','rejected') AND updated_at >= ?
          ORDER BY updated_at DESC LIMIT 50
        `).all(now - THIRTY_DAYS_MS) as unknown as Array<{ topic: string; title: string }>
        if (suppressedRows.some(r => tokenOverlap(sigTokens, tokenize(`${r.topic} ${r.title}`)) >= 0.6)) {
          tier = 'hold'
        }
      }
    }

    db.prepare(`
      INSERT OR REPLACE INTO ray_ideas (
        idea_id, source, title, summary, topic, interest_score, owner_value_score,
        combined_score, tier, status, exploration_note, mention_count, last_mentioned_at, requires_external_effect,
        created_at, updated_at
      ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, 'pooled', NULL, 0, NULL, ?, ?, ?)
    `).run(
      ideaId,
      input.source,
      title,
      summary,
      topic,
      interestScore,
      ownerValueScore,
      combinedScore,
      tier,
      requiresExternalEffect ? 1 : 0,
      now,
      now,
    )

    let explorationConsumed = false
    if (
      !trivial
      && !requiresExternalEffect
      && input.autoExplore !== false
      && (tier === 'silent_explore' || (tier === 'natural_mention' && combinedScore >= this.tuning.silentExploreThreshold))
    ) {
      const explored = this.exploreIdea(ideaId, 300)
      explorationConsumed = explored.explored
    }
    const row = db.prepare('SELECT * FROM ray_ideas WHERE idea_id = ?').get(ideaId) as unknown as IdeaRow
    return { idea: rowToIdea(row), explorationConsumed }
  }

  exploreIdea(ideaId: string, tokenCost = 350): {
    explored: boolean
    reason?: string
    idea?: RayIdeaRecord
  } {
    const db = this.assertOpen()
    const existing = db.prepare('SELECT * FROM ray_ideas WHERE idea_id = ?').get(ideaId) as unknown as IdeaRow | undefined
    if (existing === undefined) return { explored: false, reason: 'idea-not-found' }
    if (existing.requires_external_effect === 1) {
      return { explored: false, reason: 'external-effect-requires-owner-approval', idea: rowToIdea(existing) }
    }
    const spent = this.raySelf.tryConsumeFreeEnergy(tokenCost, `idea:silent-explore:${ideaId}`)
    if (!spent.ok) {
      return { explored: false, reason: spent.check.reason, idea: rowToIdea(existing) }
    }
    const now = Date.now()
    const note = `已通过自由精力启动 silent_explore 后台静默探索「${existing.title}」（消耗 ${tokenCost} tokens）。`
    db.prepare(`
      UPDATE ray_ideas SET status = 'explored', exploration_note = ?, updated_at = ? WHERE idea_id = ?
    `).run(note, now, ideaId)
    const updated = db.prepare('SELECT * FROM ray_ideas WHERE idea_id = ?').get(ideaId) as unknown as IdeaRow
    const record = rowToIdea(updated)
    this.trackTask(this.runDetached(() => this.executeSilentExploreWithLlm(record, tokenCost)))
    return { explored: true, idea: record }
  }

  mentionsTodayCount(atMs = Date.now()): number {
    const db = this.assertOpen()
    const start = dayStartMs(atMs)
    const row = db.prepare(`
      SELECT COALESCE(SUM(mention_count), 0) AS c
      FROM ray_ideas
      WHERE status IN ('mentioned','accepted','ignored','annoyed')
        AND COALESCE(last_mentioned_at, CASE WHEN status = 'mentioned' THEN updated_at ELSE 0 END) >= ?
    `).get(start) as { c: number }
    return Math.max(0, Math.trunc(row.c))
  }

  findRelevantNaturalMentions(contextText: string, limit = 2): RayIdeaRecord[] {
    const db = this.assertOpen()
    if (this.mentionsTodayCount() >= this.tuning.dailyNaturalMentionCap) return []
    const ctxTokens = tokenize(contextText)
    if (ctxTokens.size === 0) return []
    const rows = db.prepare(`
      SELECT * FROM ray_ideas
      WHERE tier = 'natural_mention' AND status IN ('pooled','explored')
      ORDER BY combined_score DESC, updated_at DESC
      LIMIT 30
    `).all() as unknown as IdeaRow[]
    const matched: Array<{ rec: RayIdeaRecord; overlap: number }> = []
    for (const row of rows) {
      const ov = tokenOverlap(ctxTokens, tokenize(`${row.topic} ${row.title} ${row.summary}`))
      if (ov > 0) matched.push({ rec: rowToIdea(row), overlap: ov })
    }
    matched.sort((a, b) => b.overlap - a.overlap || b.rec.combinedScore - a.rec.combinedScore)
    return matched.slice(0, limit).map(m => m.rec)
  }

  surfaceNaturalMention(contextText: string, explicitIdeaId?: string): {
    surfaced: boolean
    reason?: string
    idea?: RayIdeaRecord
    remainingToday: number
  } {
    const db = this.assertOpen()
    const usedToday = this.mentionsTodayCount()
    if (usedToday >= this.tuning.dailyNaturalMentionCap) {
      return { surfaced: false, reason: 'daily-mention-cap-reached', remainingToday: 0 }
    }
    const candidate = explicitIdeaId
      ? (() => {
          const row = db.prepare('SELECT * FROM ray_ideas WHERE idea_id = ?').get(explicitIdeaId) as unknown as IdeaRow | undefined
          return row === undefined ? undefined : rowToIdea(row)
        })()
      : this.findRelevantNaturalMentions(contextText, 1)[0]
    if (candidate === undefined) {
      return { surfaced: false, reason: 'no-matching-idea', remainingToday: this.tuning.dailyNaturalMentionCap - usedToday }
    }
    if (candidate.requiresExternalEffect || candidate.tier === 'propose_work') {
      return { surfaced: false, reason: 'propose-work-requires-explicit-owner-consent', idea: candidate, remainingToday: this.tuning.dailyNaturalMentionCap - usedToday }
    }
    const now = Date.now()
    db.prepare(`
      UPDATE ray_ideas SET status = 'mentioned', mention_count = mention_count + 1, last_mentioned_at = ?, updated_at = ? WHERE idea_id = ?
    `).run(now, now, candidate.ideaId)
    this.raySelf.recordGrowthEvent({ category: 'proactive-surfaced', metricKey: candidate.source, subjectId: candidate.ideaId })
    const row = db.prepare('SELECT * FROM ray_ideas WHERE idea_id = ?').get(candidate.ideaId) as unknown as IdeaRow
    return {
      surfaced: true,
      idea: rowToIdea(row),
      remainingToday: Math.max(0, this.tuning.dailyNaturalMentionCap - (usedToday + 1)),
    }
  }

  recordReaction(
    ideaId: string,
    reaction: 'accepted' | 'ignored' | 'annoyed',
  ): { ok: true; idea: RayIdeaRecord; tuning: RayIdeaTuning } {
    const db = this.assertOpen()
    const existing = db.prepare('SELECT * FROM ray_ideas WHERE idea_id = ?').get(ideaId) as unknown as IdeaRow | undefined
    if (existing === undefined) {
      throw new Error(`assistant-proactive: idea not found: ${ideaId}`)
    }
    const now = Date.now()
    db.prepare('UPDATE ray_ideas SET status = ?, updated_at = ? WHERE idea_id = ?').run(reaction, now, ideaId)

    let nextTuning = { ...this.tuning, updatedAt: now }
    const interests = [...this.raySelf.snapshot(0).selfModel.interests]
    const topicTokens = tokenize(existing.topic)
    let matchedIdx = interests.findIndex(item => tokenOverlap(topicTokens, tokenize(item.topic)) > 0)

    if (reaction === 'accepted') {
      nextTuning = {
        ...nextTuning,
        naturalMentionThreshold: clamp(nextTuning.naturalMentionThreshold - 0.03, 0.3, 0.9),
      }
      if (matchedIdx >= 0) {
        const cur = interests[matchedIdx]!
        interests[matchedIdx] = { ...cur, weight: clamp(cur.weight + 0.12, 0.1, 1), lastActiveAt: now }
      } else {
        interests.push({
          id: `interest-${randomUUID().slice(0, 8)}`,
          topic: existing.topic,
          weight: 0.72,
          lastActiveAt: now,
          source: existing.source === 'web-learning' ? 'web' : existing.source === 'reflection' ? 'conversation' : existing.source,
        })
      }
      this.raySelf.recordGrowthEvent({ category: 'proactive-accepted', metricKey: existing.source, subjectId: ideaId })
    } else if (reaction === 'ignored') {
      nextTuning = {
        ...nextTuning,
        naturalMentionThreshold: clamp(nextTuning.naturalMentionThreshold + 0.02, 0.3, 0.9),
      }
      if (matchedIdx >= 0) {
        const cur = interests[matchedIdx]!
        interests[matchedIdx] = { ...cur, weight: clamp(cur.weight - 0.05, 0.1, 1) }
      }
    } else {
      nextTuning = {
        ...nextTuning,
        naturalMentionThreshold: clamp(nextTuning.naturalMentionThreshold + 0.08, 0.3, 0.92),
        dailyNaturalMentionCap: Math.max(1, nextTuning.dailyNaturalMentionCap - 1),
      }
      if (matchedIdx >= 0) {
        const cur = interests[matchedIdx]!
        interests[matchedIdx] = { ...cur, weight: clamp(cur.weight - 0.25, 0.08, 1) }
      }
      this.raySelf.recordGrowthEvent({ category: 'proactive-annoyed', metricKey: existing.source, subjectId: ideaId })
    }

    this.saveTuning(nextTuning)
    this.raySelf.evolveSelfModel({
      interests,
      reason: `根据 Owner 对点子「${existing.title}」的反馈（${reaction}）自动调节兴趣权重与主动阈值`,
    })
    const updatedRow = db.prepare('SELECT * FROM ray_ideas WHERE idea_id = ?').get(ideaId) as unknown as IdeaRow
    return { ok: true, idea: rowToIdea(updatedRow), tuning: nextTuning }
  }

  recordCandidateOutcome(input: {
    candidateId: string
    kind: string
    rootCause: string
    predictedImpact: string
    observedOutcome: string
    supplier: string
    disposition: RayCandidateDisposition
  }): RayCandidateOutcomeRecord {
    const db = this.assertOpen()
    const recordId = `out-${randomUUID()}`
    const createdAt = Date.now()
    db.prepare(`
      INSERT INTO ray_candidate_outcomes (
        record_id, candidate_id, kind, root_cause, predicted_impact, observed_outcome,
        supplier, disposition, created_at
      ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?)
    `).run(
      recordId,
      input.candidateId,
      input.kind,
      input.rootCause,
      input.predictedImpact,
      input.observedOutcome,
      input.supplier,
      input.disposition,
      createdAt,
    )
    // Keep capped rejection/outcome ledger bounded to latest 200 records.
    db.prepare(`
      DELETE FROM ray_candidate_outcomes
      WHERE record_id NOT IN (
        SELECT record_id FROM ray_candidate_outcomes ORDER BY created_at DESC LIMIT ?
      )
    `).run(MAX_CANDIDATE_OUTCOMES)
    return { recordId, ...input, createdAt }
  }

  listCandidateOutcomes(limit = 20): RayCandidateOutcomeRecord[] {
    const db = this.assertOpen()
    const rows = db.prepare('SELECT * FROM ray_candidate_outcomes ORDER BY created_at DESC LIMIT ?')
      .all(Math.max(1, Math.min(200, Math.trunc(limit)))) as unknown as OutcomeRow[]
    return rows.map(r => ({
      recordId: r.record_id,
      candidateId: r.candidate_id,
      kind: r.kind,
      rootCause: r.root_cause,
      predictedImpact: r.predicted_impact,
      observedOutcome: r.observed_outcome,
      supplier: r.supplier,
      disposition: r.disposition,
      createdAt: r.created_at,
    }))
  }

  runReflection(
    cadence: RayReflectionCadence,
    options: {
      tokens?: number
      nowMs?: number
      conversationNote?: string
      seedTopics?: readonly string[]
      completedGoalIds?: readonly string[]
      invalidatedGoalIds?: readonly string[]
      newStageGoals?: readonly RayStageGoal[]
    } = {},
  ): {
    ok: boolean
    skipped?: boolean
    reason?: string
    reflection?: RayReflectionRecord
    energy: ReturnType<RayHomeRuntime['energySnapshot']>
  } {
    const db = this.assertOpen()
    const now = options.nowMs ?? Date.now()
    const tokenCost = Math.max(1, Math.trunc(options.tokens ?? (cadence === 'aftertaste' ? 400 : cadence === 'daily-diary' ? 800 : 1200)))
    const spent = this.raySelf.tryConsumeFreeEnergy(tokenCost, `reflection:${cadence}`)
    if (!spent.ok) {
      return {
        ok: false,
        skipped: true,
        reason: spent.check.reason,
        energy: this.raySelf.energySnapshot(),
      }
    }

    const snap = this.raySelf.snapshot(0)
    const growth = this.raySelf.growthReport()
    let summary = ''

    const safeNoteRaw = options.conversationNote?.trim()
    const effectiveNote = safeNoteRaw !== undefined && safeNoteRaw !== '' && !isSyntheticPromptText(safeNoteRaw)
      ? safeNoteRaw
      : undefined

    let outcomesSummary: string | undefined
    if (cadence === 'aftertaste') {
      const decayed: RayInterest[] = []
      let mutated = false
      for (const item of snap.selfModel.interests) {
        if (isSyntheticPromptText(item.topic)) {
          mutated = true
          continue
        }
        if (now - item.lastActiveAt > SEVEN_DAYS_MS) {
          const nextWeight = Number((item.weight * 0.95).toFixed(4))
          mutated = true
          if (nextWeight >= 0.1) decayed.push({ ...item, weight: nextWeight })
        } else {
          decayed.push(item)
        }
      }
      let addedTopicsCount = 0
      for (const topic of options.seedTopics ?? []) {
        const clean = topic.trim()
        if (clean === '' || isSyntheticPromptText(clean)) continue
        addedTopicsCount += 1
        this.ingestSignal({
          source: 'reflection',
          title: clean,
          summary: effectiveNote || `事后回味联想主题：${clean}`,
          topic: clean,
          autoExplore: false,
        })
        if (!decayed.some(d => tokenOverlap(tokenize(d.topic), tokenize(clean)) > 0)) {
          decayed.push({
            id: `interest-${randomUUID().slice(0, 8)}`,
            topic: clean,
            weight: 0.55,
            lastActiveAt: now,
            source: 'conversation',
          })
          mutated = true
        }
      }
      if (mutated) {
        this.raySelf.evolveSelfModel({
          interests: decayed,
          reason: 'aftertaste 事后回味反思：衰减陈旧兴趣并沉淀近期对话联想主题',
        })
      }
      summary = `事后回味（aftertaste）：巩固近期对话线索${addedTopicsCount > 0 ? `（新增点子 ${addedTopicsCount} 项）` : ''}，保留 ${decayed.length} 个活跃兴趣。`
    } else if (cadence === 'daily-diary') {
      const sum = this.summary()
      summary = `每日日记（daily-diary）：今日 owner=${spent.snapshot.ownerTokensUsed} tokens，自由精力=${spent.snapshot.freeTokensUsed}/${spent.snapshot.freeAllowanceTokens} tokens；点子池待处理 ${sum.pooledCount} 项、静默探索 ${sum.exploredCount} 项。`
    } else if (cadence === 'weekly-review') {
      const outcomes = this.listCandidateOutcomes(MAX_CANDIDATE_OUTCOMES)
      const adoptedCount = outcomes.filter(o => o.disposition === 'adopted').length
      const rolledBack = outcomes.filter(o => o.disposition === 'rolled_back')
      const vetoedCount = outcomes.filter(o => o.disposition === 'vetoed').length
      const rejectedCount = outcomes.filter(o => o.disposition === 'rejected').length
      const regressionHeadline = growth.ownerService.newlyRegressedCount > 0
        ? `优先修复新伤退化 ${growth.ownerService.newlyRegressedCount} 项（固有缺口 ${growth.ownerService.persistentGapCount} 项）`
        : `无新增新伤退化（固有缺口 ${growth.ownerService.persistentGapCount} 项）`
      outcomesSummary = `total=${outcomes.length}, adopted=${adoptedCount}, rolled_back=${rolledBack.length}, vetoed=${vetoedCount}, rejected=${rejectedCount}`
      summary = `每周复盘（weekly-review）：${regressionHeadline}，关联回滚候选 ${rolledBack.length} 项；近 ${outcomes.length} 条候选归因三元组已核对（adopted=${adoptedCount}, rolled_back=${rolledBack.length}, vetoed=${vetoedCount}, rejected=${rejectedCount}），Owner 采纳率 ${(growth.proactiveValue.acceptanceRate * 100).toFixed(0)}%。`
    } else {
      const doneSet = new Set(options.completedGoalIds ?? [])
      const invSet = new Set(options.invalidatedGoalIds ?? [])
      const nextGoals: RayStageGoal[] = snap.selfModel.stageGoals.map(g => {
        if (doneSet.has(g.id)) return { ...g, status: 'completed', updatedAt: now }
        if (invSet.has(g.id)) return { ...g, status: 'invalidated', updatedAt: now }
        return g
      })
      for (const addGoal of options.newStageGoals ?? []) {
        if (!nextGoals.some(g => g.id === addGoal.id)) nextGoals.push(addGoal)
      }
      let activeCount = nextGoals.filter(g => g.status === 'active').length
      let replenIdx = 1
      while (activeCount < 2) {
        nextGoals.push({
          id: `goal-stage-${randomUUID().slice(0, 8)}`,
          title: `巩固可验证自主协作效率（阶段目标 #${replenIdx}）`,
          completionCriteria: '通过真实任务纠错率下降与新增技能零退化独立验证。',
          targetHorizonDays: 30,
          status: 'active',
          createdAt: now,
          updatedAt: now,
        })
        activeCount += 1
        replenIdx += 1
      }
      // Trim excess active goals cleanly beyond 4 if needed, preserving latest goals.
      let seenActive = 0
      const boundedGoals: RayStageGoal[] = []
      for (let i = nextGoals.length - 1; i >= 0; i -= 1) {
        const g = nextGoals[i]!
        if (g.status === 'active') {
          if (seenActive >= 4) {
            boundedGoals.unshift({ ...g, status: 'completed', updatedAt: now })
          } else {
            seenActive += 1
            boundedGoals.unshift(g)
          }
        } else {
          boundedGoals.unshift(g)
        }
      }
      this.raySelf.evolveSelfModel({
        stageGoals: boundedGoals,
        reason: 'stage-review 阶段复盘：结算已完成/失效阶段目标并保持 2–4 个可衡量活跃目标（保留核心理想稳定）',
      })
      summary = `阶段复盘（stage-review）：完成 ${doneSet.size} 个目标、废止 ${invSet.size} 个目标，维持 ${seenActive} 个可衡量活跃阶段目标。`
    }

    const artifactPath = join(this.reflectionsDir, `${cadence}.jsonl`)
    const reflectionId = `refl-${randomUUID()}`
    const record: RayReflectionRecord = {
      reflectionId,
      cadence,
      summary,
      tokensUsed: tokenCost,
      artifactPath,
      createdAt: now,
    }
    appendFileSync(artifactPath, `${JSON.stringify(record)}\n`, { encoding: 'utf8', mode: 0o600 })
    db.prepare(`
      INSERT INTO ray_reflections (reflection_id, cadence, summary, tokens_used, artifact_path, created_at)
      VALUES (?, ?, ?, ?, ?, ?)
    `).run(reflectionId, cadence, summary, tokenCost, artifactPath, now)
    db.prepare(`
      INSERT INTO ray_reflection_cursors (cadence, last_run_at)
      VALUES (?, ?)
      ON CONFLICT(cadence) DO UPDATE SET last_run_at = MAX(last_run_at, excluded.last_run_at)
    `).run(cadence, now)

    this.raySelf.recordAutobiography({
      kind: 'reflection',
      summary,
      reason: `${cadence} 节律反思（消耗自由精力 ${tokenCost} tokens）`,
      targetRef: reflectionId,
    })

    if (cadence === 'daily-diary') this.lastDailyAt = Math.max(this.lastDailyAt, now)
    if (cadence === 'weekly-review') this.lastWeeklyAt = Math.max(this.lastWeeklyAt, now)
    if (cadence === 'stage-review') this.lastStageAt = Math.max(this.lastStageAt, now)

    const recentIdeas = this.listIdeas({ limit: 8 })
    this.trackTask(this.runDetached(() => this.synthesizeReflectionWithLlm(record, {
      baselineSummary: summary,
      ...(effectiveNote === undefined ? {} : { conversationNote: effectiveNote }),
      ...(outcomesSummary === undefined ? {} : { outcomesSummary }),
      recentIdeas,
      growth,
      selfSummary: snap.selfModel.selfSummary,
    })))

    return {
      ok: true,
      reflection: record,
      energy: this.raySelf.energySnapshot(),
    }
  }

  listIdeas(filter: { tier?: RayIdeaTier; status?: RayIdeaStatus; limit?: number } = {}): RayIdeaRecord[] {
    const db = this.assertOpen()
    const clauses: string[] = []
    const params: (string | number)[] = []
    if (filter.tier !== undefined) {
      clauses.push('tier = ?')
      params.push(filter.tier)
    }
    if (filter.status !== undefined) {
      clauses.push('status = ?')
      params.push(filter.status)
    }
    const where = clauses.length > 0 ? `WHERE ${clauses.join(' AND ')}` : ''
    const limit = Math.max(1, Math.min(100, Math.trunc(filter.limit ?? 20)))
    params.push(limit)
    const rows = db.prepare(`SELECT * FROM ray_ideas ${where} ORDER BY combined_score DESC, updated_at DESC LIMIT ?`)
      .all(...params) as unknown as IdeaRow[]
    return rows.map(rowToIdea)
  }

  summary(): RayCognitiveSummary {
    const db = this.assertOpen()
    const rows = db.prepare('SELECT tier, status, COUNT(*) AS cnt FROM ray_ideas GROUP BY tier, status')
      .all() as Array<{ tier: RayIdeaTier; status: RayIdeaStatus; cnt: number }>
    let pooledCount = 0
    let exploredCount = 0
    let naturalMentionCount = 0
    let proposeWorkCount = 0
    let acceptedCount = 0
    let annoyedCount = 0
    for (const r of rows) {
      if (r.status === 'pooled') pooledCount += r.cnt
      if (r.status === 'explored') exploredCount += r.cnt
      if (r.tier === 'natural_mention' && (r.status === 'pooled' || r.status === 'explored')) naturalMentionCount += r.cnt
      if (r.tier === 'propose_work' && r.status === 'pooled') proposeWorkCount += r.cnt
      if (r.status === 'accepted') acceptedCount += r.cnt
      if (r.status === 'annoyed') annoyedCount += r.cnt
    }
    const reflections = (db.prepare('SELECT * FROM ray_reflections ORDER BY created_at DESC LIMIT 6').all() as unknown as ReflectionRow[])
      .map(r => ({
        reflectionId: r.reflection_id,
        cadence: r.cadence,
        summary: r.summary,
        tokensUsed: r.tokens_used,
        artifactPath: r.artifact_path,
        createdAt: r.created_at,
      }))
    return {
      active: !this.closed,
      pooledCount,
      exploredCount,
      naturalMentionCount,
      proposeWorkCount,
      acceptedCount,
      annoyedCount,
      tuning: this.tuning,
      recentReflections: reflections,
    }
  }

  dispose(): Promise<void> | void {
    if (this.closed) return this.disposePromise
    this.closed = true
    this.invalidateTaughtCaches()
    this.abortController.abort(new Error('assistant-proactive: disposed'))
    while (this.disposers.length > 0) {
      const fn = this.disposers.pop()!
      try { fn() } catch { /* ignore */ }
    }
    if (this.inFlightTasks.size === 0) {
      try { this.db?.close() } catch { /* ignore */ }
      this.db = undefined
      return
    }
    const pending = Promise.allSettled(this.inFlightTasks).then(() => {
      try { this.db?.close() } catch { /* ignore */ }
      this.db = undefined
    })
    this.disposePromise = pending
    return pending
  }
}
