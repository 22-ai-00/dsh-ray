import { randomUUID } from 'node:crypto'
import { chmodSync, existsSync, lstatSync, mkdirSync } from 'node:fs'
import { dirname, join } from 'node:path'
import { DatabaseSync } from 'node:sqlite'
import type { Context } from '@deepseek-ai/cordis'
import {
  RAY_DEFAULT_MAX_CONCURRENT_WORKERS,
  RAY_DEFAULT_WIND_DOWN_UTILIZATION_RATIO,
  type RayIdeal,
  type RayKernelEnergyConfig,
  type RaySelfModel,
  type RaySessionRole,
  type RayStageGoal,
} from '@dsh-ray/assistant-growth-contract'

export type RayEnergyLane = 'owner' | 'free'

export type RayGrowthEventCategory =
  | 'owner-task'
  | 'owner-correction'
  | 'repeat-request'
  | 'verified-pass'
  | 'latency-ms'
  | 'newly-regressed'
  | 'persistent-gap'
  | 'proactive-surfaced'
  | 'proactive-accepted'
  | 'proactive-annoyed'
  | 'capability-invocation'

export interface RayEnergyDailySnapshot {
  readonly dayKey: string
  readonly dailyTokenCap: number
  readonly freeEnergyRatioBp: number
  readonly maxConcurrentWorkers: number
  readonly ownerTokensUsed: number
  readonly freeTokensUsed: number
  readonly totalTokensUsed: number
  readonly remainingDailyTokens: number
  readonly freeAllowanceTokens: number
  readonly freeRemainingTokens: number
  readonly turnCount: number
  readonly windDown: boolean
}

export interface RayEnergyTotalsSnapshot {
  readonly ownerTokensTotal: number
  readonly freeTokensTotal: number
  readonly totalTokens: number
  readonly activeDays: number
}

export interface RayEnergyBudgetCheck {
  readonly allowed: boolean
  readonly reason: string
  readonly lane: RayEnergyLane
  readonly windDown: boolean
  readonly freeRemainingTokens: number
  readonly remainingDailyTokens: number
}

export interface RayGrowthEventInput {
  readonly category: RayGrowthEventCategory
  readonly metricKey: string
  readonly value?: number
  readonly subjectId?: string
  readonly detail?: Readonly<Record<string, unknown>>
}

export interface RayKernelGrowthReport {
  readonly rayHome: string
  readonly generatedAt: number
  readonly energy: RayEnergyDailySnapshot
  readonly ownerService: {
    readonly totalOwnerTasks: number
    readonly correctionCount: number
    readonly correctionRate: number
    readonly repeatRequestCount: number
    readonly repeatRequestRate: number
    readonly verifiedPassCount: number
    readonly totalTokens: number
    readonly avgLatencyMs: number
    readonly newlyRegressedCount: number
    readonly persistentGapCount: number
  }
  readonly proactiveValue: {
    readonly surfacedCount: number
    readonly acceptedCount: number
    readonly acceptanceRate: number
    readonly annoyedCount: number
    readonly annoyanceRate: number
    readonly selfCapabilityInvocations: number
  }
  readonly selfGoals: {
    readonly trustLevel: 'low-self-reported'
    readonly note: string
    readonly ideals: readonly RayIdeal[]
    readonly stageGoals: readonly RayStageGoal[]
  }
}

export interface RayEnergyRuntimeOptions {
  readonly rayHome: string
  readonly now: () => number
  readonly getKernelEnergy: () => RayKernelEnergyConfig
  readonly getSessionRole: (sessionId: string) => RaySessionRole
  readonly getSelfModel: () => RaySelfModel
  readonly registerDatabase?: (plugin: string, dbPath: string) => void
  readonly context?: Context
}

function resolveWindDownRatio(kernelEnergy: RayKernelEnergyConfig): number {
  const ratioValue = kernelEnergy.windDownUtilizationRatio
  if (typeof ratioValue === 'number' && Number.isFinite(ratioValue) && ratioValue > 0 && ratioValue < 1) {
    return ratioValue
  }
  return RAY_DEFAULT_WIND_DOWN_UTILIZATION_RATIO
}

function computeFreeAllowanceTokens(dailyTokenCap: number, freeEnergyRatioBp: number): number {
  return Math.floor(dailyTokenCap * (freeEnergyRatioBp / 10_000))
}

function isFreeLaneWindDown(
  freeAllowanceTokens: number,
  freeTokensUsed: number,
  kernelEnergy: RayKernelEnergyConfig,
): boolean {
  if (freeAllowanceTokens <= 0) return false
  const freeWindDownThreshold = Math.max(1, Math.floor(freeAllowanceTokens * resolveWindDownRatio(kernelEnergy)))
  return freeTokensUsed >= freeWindDownThreshold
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

function formatLocalDayKey(timestampMs: number): string {
  const d = new Date(timestampMs)
  const y = d.getFullYear()
  const m = String(d.getMonth() + 1).padStart(2, '0')
  const day = String(d.getDate()).padStart(2, '0')
  return `${y}-${m}-${day}`
}

function ratio(num: number, denom: number): number {
  if (denom <= 0) return 0
  return Number((num / denom).toFixed(4))
}

interface DailyRow {
  day_key: string
  owner_tokens: number
  free_tokens: number
  turn_count: number
  wind_down: number
  updated_at: number
}

export class RayEnergyRuntime {
  readonly databasePath: string
  private readonly rayHome: string
  private readonly now: () => number
  private readonly options: RayEnergyRuntimeOptions
  private db: DatabaseSync | undefined
  private readonly disposers: Array<() => void> = []
  private readonly parentSessionByChild = new Map<string, string>()
  private closed = false

  constructor(options: RayEnergyRuntimeOptions) {
    this.options = options
    this.rayHome = options.rayHome
    this.now = options.now
    this.databasePath = join(this.rayHome, 'energy', 'energy.sqlite')
    this.openDb()
    try {
      this.options.registerDatabase?.('assistant-policy/energy', this.databasePath)
    } catch {
      // Ignore if manifest is not ready yet during early construction.
    }

    const ctx = this.options.context as unknown as {
      on?: (event: string, listener: (...args: unknown[]) => void) => (() => void) | undefined
      get?: (name: string) => unknown
    } | undefined
    const on = ctx?.on
    if (typeof on === 'function') {
      const currentInitiatorSessionId = (): string | undefined => {
        try {
          const agents = ctx?.get?.('agents') as { currentInitiator?: () => { session?: { id?: unknown } } | undefined } | undefined
          const sid = agents?.currentInitiator?.()?.session?.id
          return typeof sid === 'string' && sid.trim() !== '' ? sid.trim() : undefined
        } catch {
          return undefined
        }
      }
      const unsubSessionCreated = on('session/created', rawSession => {
        if (this.closed) return
        const session = rawSession as { id?: unknown; header?: { parentSession?: unknown } } | undefined
        const childId = typeof session?.id === 'string' ? session.id.trim() : ''
        const parentId = typeof session?.header?.parentSession === 'string' && session.header.parentSession.trim() !== ''
          ? session.header.parentSession.trim()
          : (currentInitiatorSessionId() ?? '')
        this.recordParentSession(childId, parentId)
      })
      if (typeof unsubSessionCreated === 'function') this.disposers.push(unsubSessionCreated)

      const unsubAgentCreated = on('agent/created', rawPayload => {
        if (this.closed) return
        const payload = rawPayload as { agent?: { session?: { id?: unknown; header?: { parentSession?: unknown } } } } | undefined
        const agent = payload?.agent
        const childId = typeof agent?.session?.id === 'string' ? agent.session.id.trim() : ''
        const parentId = typeof agent?.session?.header?.parentSession === 'string' && agent.session.header.parentSession.trim() !== ''
          ? agent.session.header.parentSession.trim()
          : (currentInitiatorSessionId() ?? '')
        this.recordParentSession(childId, parentId)
      })
      if (typeof unsubAgentCreated === 'function') this.disposers.push(unsubAgentCreated)

      const unsubSubagentStart = on('subagent/start', rawInfo => {
        if (this.closed) return
        const info = rawInfo as { id?: unknown; parentSessionId?: unknown } | undefined
        const childId = typeof info?.id === 'string' ? info.id.trim() : ''
        const parentId = typeof info?.parentSessionId === 'string' ? info.parentSessionId.trim() : ''
        this.recordParentSession(childId, parentId)
      })
      if (typeof unsubSubagentStart === 'function') this.disposers.push(unsubSubagentStart)

      const unsub = on('session/event', (rawSession, rawEvent) => {
        if (this.closed) return
        const session = rawSession as {
          id?: unknown
          header?: { origin?: unknown; delegationDepth?: unknown; parentSession?: unknown }
        } | undefined
        const ev = rawEvent as {
          type?: unknown
          data?: {
            usage?: { totalTokens?: unknown; inputTokens?: unknown; outputTokens?: unknown }
            message?: { usage?: { totalTokens?: unknown; inputTokens?: unknown; outputTokens?: unknown } }
          }
        } | undefined
        if (ev?.type !== 'assistant/message') return
        const data = ev.data
        if (data === null || typeof data !== 'object') return
        const usage = data.usage ?? data.message?.usage
        if (usage === undefined || usage === null || typeof usage !== 'object') return
        const totalRaw = typeof usage.totalTokens === 'number' && Number.isFinite(usage.totalTokens)
          ? usage.totalTokens
          : (typeof usage.inputTokens === 'number' && Number.isFinite(usage.inputTokens) ? usage.inputTokens : 0)
            + (typeof usage.outputTokens === 'number' && Number.isFinite(usage.outputTokens) ? usage.outputTokens : 0)
        const tokens = Math.max(0, Math.trunc(totalRaw))
        if (tokens === 0) return
        const sessionId = typeof session?.id === 'string' ? session.id : ''
        const isSubagent = isSubagentHeader(session?.header)
        if (isSubagent) {
          const directParent = typeof session?.header?.parentSession === 'string' && session.header.parentSession.trim() !== ''
            ? session.header.parentSession.trim()
            : undefined
          const ancestorId = this.resolveRootNonSubagentSession(sessionId, directParent)
          const ancestorRole = ancestorId ? this.options.getSessionRole(ancestorId) : 'front-consciousness'
          if (ancestorRole === 'reflection' || ancestorRole === 'worker-free') {
            this.recordFreeEnergyUsage(
              tokens,
              ancestorRole === 'reflection' ? 'session:subagent:reflection' : 'session:subagent:worker-free',
              sessionId,
            )
          } else {
            this.consumeOwnerEnergy(tokens, 'session:subagent', sessionId)
          }
          return
        }
        const role = sessionId ? this.options.getSessionRole(sessionId) : 'front-consciousness'
        if (role === 'reflection' || role === 'worker-free') {
          this.recordFreeEnergyUsage(tokens, `session:${role}`, sessionId)
        } else {
          this.consumeOwnerEnergy(tokens, `session:${role}`, sessionId)
        }
      })
      if (typeof unsub === 'function') this.disposers.push(unsub)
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

  private resolveRootNonSubagentSession(sessionId: string, directParent?: string): string | undefined {
    const visited = new Set<string>()
    if (sessionId !== '') visited.add(sessionId)
    let current = directParent ?? (sessionId !== '' ? this.parentSessionByChild.get(sessionId) : undefined)
    let lastValid: string | undefined
    for (let depth = 0; depth < 16 && current !== undefined && current !== ''; depth += 1) {
      if (visited.has(current)) break
      visited.add(current)
      lastValid = current
      const next = this.parentSessionByChild.get(current)
      if (next === undefined || next === '') break
      current = next
    }
    return lastValid
  }

  private openDb(): void {
    const dbDir = dirname(this.databasePath)
    mkdirSync(dbDir, { recursive: true, mode: 0o700 })
    const dirStat = lstatSync(dbDir)
    if (dirStat.isSymbolicLink() || !dirStat.isDirectory()) {
      throw new Error(`assistant-policy: energy database directory path is unsafe: ${dbDir}`)
    }
    chmodSync(dbDir, 0o700)
    for (const path of [this.databasePath, `${this.databasePath}-wal`, `${this.databasePath}-shm`, `${this.databasePath}-journal`]) {
      try {
        const st = lstatSync(path)
        if (st.isSymbolicLink() || !st.isFile()) {
          throw new Error(`assistant-policy: energy database file path is unsafe: ${path}`)
        }
      } catch (err) {
        if ((err as NodeJS.ErrnoException)?.code !== 'ENOENT') throw err
      }
    }
    const db = new DatabaseSync(this.databasePath)
    db.exec('PRAGMA busy_timeout = 5000;')
    db.exec('PRAGMA journal_mode = WAL;')
    db.exec('PRAGMA synchronous = NORMAL;')
    db.exec(`
      CREATE TABLE IF NOT EXISTS ray_energy_daily (
        day_key TEXT PRIMARY KEY,
        owner_tokens INTEGER NOT NULL DEFAULT 0,
        free_tokens INTEGER NOT NULL DEFAULT 0,
        turn_count INTEGER NOT NULL DEFAULT 0,
        wind_down INTEGER NOT NULL DEFAULT 0,
        updated_at INTEGER NOT NULL
      );
      CREATE TABLE IF NOT EXISTS ray_energy_events (
        event_id TEXT PRIMARY KEY,
        day_key TEXT NOT NULL,
        lane TEXT NOT NULL CHECK(lane IN ('owner','free')),
        source TEXT NOT NULL,
        tokens INTEGER NOT NULL,
        session_id TEXT,
        allowed INTEGER NOT NULL,
        reason TEXT,
        created_at INTEGER NOT NULL
      );
      CREATE INDEX IF NOT EXISTS idx_ray_energy_events_day ON ray_energy_events(day_key, created_at DESC);
      CREATE TABLE IF NOT EXISTS ray_growth_events (
        event_id TEXT PRIMARY KEY,
        category TEXT NOT NULL,
        metric_key TEXT NOT NULL,
        value_num REAL NOT NULL DEFAULT 1,
        subject_id TEXT,
        detail_json TEXT,
        created_at INTEGER NOT NULL
      );
      CREATE INDEX IF NOT EXISTS idx_ray_growth_events_cat ON ray_growth_events(category, created_at DESC);
    `)
    this.db = db
    for (const path of [this.databasePath, `${this.databasePath}-wal`, `${this.databasePath}-shm`, `${this.databasePath}-journal`]) {
      if (existsSync(path)) {
        try { chmodSync(path, 0o600) } catch { /* ignore */ }
      }
    }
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
    this.openDb()
  }

  private assertOpen(): DatabaseSync {
    if (this.closed || this.db === undefined) throw new Error('assistant-policy: RayEnergyRuntime is disposed')
    return this.db
  }

  private readDailyRow(dayKey: string): DailyRow {
    const db = this.assertOpen()
    const row = db.prepare('SELECT * FROM ray_energy_daily WHERE day_key = ?').get(dayKey) as unknown as DailyRow | undefined
    if (row !== undefined) return row
    const now = this.now()
    db.prepare(`
      INSERT OR IGNORE INTO ray_energy_daily (day_key, owner_tokens, free_tokens, turn_count, wind_down, updated_at)
      VALUES (?, 0, 0, 0, 0, ?)
    `).run(dayKey, now)
    return { day_key: dayKey, owner_tokens: 0, free_tokens: 0, turn_count: 0, wind_down: 0, updated_at: now }
  }

  snapshot(atMs = this.now()): RayEnergyDailySnapshot {
    const safeAtMs = typeof atMs === 'number' && Number.isFinite(atMs) ? atMs : this.now()
    const dayKey = formatLocalDayKey(safeAtMs)
    const kernelEnergy = this.options.getKernelEnergy()
    const row = this.readDailyRow(dayKey)
    const dailyTokenCap = Math.max(1, Math.trunc(kernelEnergy.dailyTokenCap))
    const freeEnergyRatioBp = Math.max(0, Math.min(10_000, Math.trunc(kernelEnergy.freeEnergyRatioBp)))
    const maxConcurrentWorkers = Math.max(1, Math.trunc(kernelEnergy.maxConcurrentWorkers ?? RAY_DEFAULT_MAX_CONCURRENT_WORKERS))
    const ownerTokensUsed = Math.max(0, Math.trunc(row.owner_tokens))
    const freeTokensUsed = Math.max(0, Math.trunc(row.free_tokens))
    const totalTokensUsed = ownerTokensUsed + freeTokensUsed
    const freeAllowanceTokens = computeFreeAllowanceTokens(dailyTokenCap, freeEnergyRatioBp)
    const freeRemainingTokens = Math.max(0, freeAllowanceTokens - freeTokensUsed)
    const remainingDailyTokens = freeRemainingTokens
    const windDown = isFreeLaneWindDown(freeAllowanceTokens, freeTokensUsed, kernelEnergy)
    return {
      dayKey,
      dailyTokenCap,
      freeEnergyRatioBp,
      maxConcurrentWorkers,
      ownerTokensUsed,
      freeTokensUsed,
      totalTokensUsed,
      remainingDailyTokens,
      freeAllowanceTokens,
      freeRemainingTokens,
      turnCount: Math.max(0, Math.trunc(row.turn_count)),
      windDown,
    }
  }

  totals(): RayEnergyTotalsSnapshot {
    const db = this.assertOpen()
    const row = db.prepare(`
      SELECT
        COALESCE(SUM(owner_tokens), 0) AS owner_total,
        COALESCE(SUM(free_tokens), 0) AS free_total,
        COUNT(*) AS active_days
      FROM ray_energy_daily
    `).get() as { owner_total: number; free_total: number; active_days: number }
    const ownerTokensTotal = Math.max(0, Math.trunc(row.owner_total))
    const freeTokensTotal = Math.max(0, Math.trunc(row.free_total))
    return {
      ownerTokensTotal,
      freeTokensTotal,
      totalTokens: ownerTokensTotal + freeTokensTotal,
      activeDays: Math.max(0, Math.trunc(row.active_days)),
    }
  }

  checkFreeEnergyBudget(requestedTokens: number, atMs = this.now()): RayEnergyBudgetCheck {
    const safeAtMs = typeof atMs === 'number' && Number.isFinite(atMs) ? atMs : this.now()
    const snap = this.snapshot(safeAtMs)
    if (typeof requestedTokens !== 'number' || !Number.isFinite(requestedTokens) || requestedTokens <= 0) {
      return {
        allowed: false,
        reason: 'invalid-token-request',
        lane: 'free',
        windDown: snap.windDown,
        freeRemainingTokens: snap.freeRemainingTokens,
        remainingDailyTokens: snap.remainingDailyTokens,
      }
    }
    const req = Math.max(1, Math.trunc(requestedTokens))
    if (snap.windDown) {
      return {
        allowed: false,
        reason: 'daily-energy-wind-down',
        lane: 'free',
        windDown: true,
        freeRemainingTokens: snap.freeRemainingTokens,
        remainingDailyTokens: snap.remainingDailyTokens,
      }
    }
    if (snap.freeRemainingTokens < req) {
      return {
        allowed: false,
        reason: 'free-energy-exhausted',
        lane: 'free',
        windDown: snap.windDown,
        freeRemainingTokens: snap.freeRemainingTokens,
        remainingDailyTokens: snap.remainingDailyTokens,
      }
    }
    return {
      allowed: true,
      reason: 'ok',
      lane: 'free',
      windDown: false,
      freeRemainingTokens: snap.freeRemainingTokens,
      remainingDailyTokens: snap.remainingDailyTokens,
    }
  }

  checkOwnerEnergyBudget(requestedTokens: number, atMs = this.now()): RayEnergyBudgetCheck {
    const safeAtMs = typeof atMs === 'number' && Number.isFinite(atMs) ? atMs : this.now()
    const snap = this.snapshot(safeAtMs)
    if (typeof requestedTokens !== 'number' || !Number.isFinite(requestedTokens) || requestedTokens <= 0) {
      return {
        allowed: false,
        reason: 'invalid-token-request',
        lane: 'owner',
        windDown: snap.windDown,
        freeRemainingTokens: snap.freeRemainingTokens,
        remainingDailyTokens: snap.remainingDailyTokens,
      }
    }
    // Normal owner conversations and owner-dispatched tasks are never capped by dailyTokenCap;
    // only autonomous free-energy work (dreaming/reflection/self-exploration) is budget-capped.
    return {
      allowed: true,
      reason: 'owner-priority',
      lane: 'owner',
      windDown: snap.windDown,
      freeRemainingTokens: snap.freeRemainingTokens,
      remainingDailyTokens: snap.remainingDailyTokens,
    }
  }

  tryConsumeFreeEnergy(
    tokens: number,
    source: string,
    sessionId?: string,
    atMs = this.now(),
  ): { ok: true; snapshot: RayEnergyDailySnapshot } | { ok: false; check: RayEnergyBudgetCheck } {
    const safeAtMs = typeof atMs === 'number' && Number.isFinite(atMs) ? atMs : this.now()
    const check = this.checkFreeEnergyBudget(tokens, safeAtMs)
    const db = this.assertOpen()
    const dayKey = formatLocalDayKey(safeAtMs)
    const loggedTokens = typeof tokens === 'number' && Number.isFinite(tokens) && tokens > 0
      ? Math.max(1, Math.trunc(tokens))
      : 0
    if (!check.allowed) {
      db.prepare(`
        INSERT INTO ray_energy_events (event_id, day_key, lane, source, tokens, session_id, allowed, reason, created_at)
        VALUES (?, ?, 'free', ?, ?, ?, 0, ?, ?)
      `).run(`en-${randomUUID()}`, dayKey, source, loggedTokens, sessionId ?? null, check.reason, safeAtMs)
      return { ok: false, check }
    }
    return {
      ok: true,
      snapshot: this.recordFreeEnergyUsage(loggedTokens, source, sessionId, safeAtMs),
    }
  }

  private recordFreeEnergyUsage(
    tokens: number,
    source: string,
    sessionId?: string,
    atMs = this.now(),
  ): RayEnergyDailySnapshot {
    const safeAtMs = typeof atMs === 'number' && Number.isFinite(atMs) ? atMs : this.now()
    const db = this.assertOpen()
    const dayKey = formatLocalDayKey(safeAtMs)
    this.readDailyRow(dayKey)
    const amount = typeof tokens === 'number' && Number.isFinite(tokens) ? Math.max(0, Math.trunc(tokens)) : 0
    if (amount === 0) return this.snapshot(safeAtMs)
    const before = this.snapshot(safeAtMs)
    const nextFree = before.freeTokensUsed + amount
    const windDown = isFreeLaneWindDown(before.freeAllowanceTokens, nextFree, this.options.getKernelEnergy()) ? 1 : 0
    db.prepare(`
      UPDATE ray_energy_daily
      SET free_tokens = free_tokens + ?, turn_count = turn_count + 1,
          wind_down = ?, updated_at = ?
      WHERE day_key = ?
    `).run(amount, windDown, safeAtMs, dayKey)
    db.prepare(`
      INSERT INTO ray_energy_events (event_id, day_key, lane, source, tokens, session_id, allowed, reason, created_at)
      VALUES (?, ?, 'free', ?, ?, ?, 1, 'ok', ?)
    `).run(`en-${randomUUID()}`, dayKey, source, amount, sessionId ?? null, safeAtMs)
    return this.snapshot(safeAtMs)
  }

  consumeOwnerEnergy(
    tokens: number,
    source: string,
    sessionId?: string,
    atMs = this.now(),
  ): RayEnergyDailySnapshot {
    const safeAtMs = typeof atMs === 'number' && Number.isFinite(atMs) ? atMs : this.now()
    const db = this.assertOpen()
    const dayKey = formatLocalDayKey(safeAtMs)
    this.readDailyRow(dayKey)
    const amount = typeof tokens === 'number' && Number.isFinite(tokens) ? Math.max(0, Math.trunc(tokens)) : 0
    if (amount === 0) return this.snapshot(safeAtMs)
    db.prepare(`
      UPDATE ray_energy_daily
      SET owner_tokens = owner_tokens + ?, turn_count = turn_count + 1, updated_at = ?
      WHERE day_key = ?
    `).run(amount, safeAtMs, dayKey)
    db.prepare(`
      INSERT INTO ray_energy_events (event_id, day_key, lane, source, tokens, session_id, allowed, reason, created_at)
      VALUES (?, ?, 'owner', ?, ?, ?, 1, 'owner-priority', ?)
    `).run(`en-${randomUUID()}`, dayKey, source, amount, sessionId ?? null, safeAtMs)
    return this.snapshot(safeAtMs)
  }

  recordGrowthEvent(input: RayGrowthEventInput, atMs = this.now()): string {
    const db = this.assertOpen()
    const eventId = `gr-${randomUUID()}`
    const val = typeof input.value === 'number' && Number.isFinite(input.value) ? input.value : 1
    db.prepare(`
      INSERT INTO ray_growth_events (event_id, category, metric_key, value_num, subject_id, detail_json, created_at)
      VALUES (?, ?, ?, ?, ?, ?, ?)
    `).run(
      eventId,
      input.category,
      input.metricKey,
      val,
      input.subjectId ?? null,
      input.detail === undefined ? null : JSON.stringify(input.detail),
      atMs,
    )
    return eventId
  }

  growthReport(atMs = this.now()): RayKernelGrowthReport {
    const db = this.assertOpen()
    const energy = this.snapshot(atMs)
    const rows = db.prepare(`
      SELECT category, COUNT(*) AS cnt, COALESCE(SUM(value_num), 0) AS sum_val, COALESCE(AVG(value_num), 0) AS avg_val
      FROM ray_growth_events
      GROUP BY category
    `).all() as Array<{ category: string; cnt: number; sum_val: number; avg_val: number }>
    const byCat = new Map(rows.map(r => [r.category, r]))
    const sumOf = (cat: RayGrowthEventCategory) => Math.max(0, Math.round(byCat.get(cat)?.sum_val ?? 0))

    const totalOwnerTasks = sumOf('owner-task')
    const correctionCount = sumOf('owner-correction')
    const repeatRequestCount = sumOf('repeat-request')
    const verifiedPassCount = sumOf('verified-pass')
    const newlyRegressedCount = sumOf('newly-regressed')
    const persistentGapCount = sumOf('persistent-gap')
    const latencyAvg = byCat.get('latency-ms')?.avg_val ?? 0

    const surfacedCount = sumOf('proactive-surfaced')
    const acceptedCount = sumOf('proactive-accepted')
    const annoyedCount = sumOf('proactive-annoyed')
    const selfCapabilityInvocations = sumOf('capability-invocation')

    const totalTokensAllDays = (db.prepare(`
      SELECT COALESCE(SUM(owner_tokens + free_tokens), 0) AS total FROM ray_energy_daily
    `).get() as { total: number }).total

    const selfModel = this.options.getSelfModel()
    return {
      rayHome: this.rayHome,
      generatedAt: atMs,
      energy,
      ownerService: {
        totalOwnerTasks,
        correctionCount,
        correctionRate: ratio(correctionCount, Math.max(1, totalOwnerTasks)),
        repeatRequestCount,
        repeatRequestRate: ratio(repeatRequestCount, Math.max(1, totalOwnerTasks)),
        verifiedPassCount,
        totalTokens: Math.max(0, Math.trunc(totalTokensAllDays)),
        avgLatencyMs: Math.round(latencyAvg),
        newlyRegressedCount,
        persistentGapCount,
      },
      proactiveValue: {
        surfacedCount,
        acceptedCount,
        acceptanceRate: ratio(acceptedCount, Math.max(1, surfacedCount)),
        annoyedCount,
        annoyanceRate: ratio(annoyedCount, Math.max(1, surfacedCount)),
        selfCapabilityInvocations,
      },
      selfGoals: {
        trustLevel: 'low-self-reported',
        note: 'Ray 阶段目标与理想进展自评属于低信任信号，不等同身体内核计算的客观成长证明。',
        ideals: [...selfModel.ideals],
        stageGoals: [...selfModel.stageGoals],
      },
    }
  }

  dispose(): void {
    if (this.closed) return
    this.closed = true
    this.parentSessionByChild.clear()
    while (this.disposers.length > 0) {
      const fn = this.disposers.pop()!
      try { fn() } catch { /* ignore */ }
    }
    try { this.db?.close() } catch { /* ignore */ }
    this.db = undefined
  }
}
