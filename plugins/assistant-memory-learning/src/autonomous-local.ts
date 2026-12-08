import { isAbsolute } from 'node:path'
import type { Context } from '@deepseek-ai/cordis'
import type { Agent } from '@deepseek-ai/dsh-agent'
import type { AssistantAutomationsService } from '@dsh-ray/assistant-automations'
import type {
  AssistantDeliveryService,
  OwnerForegroundTaskSourceCursor,
  OwnerForegroundTaskSourceScope,
  OwnerWorkItemLearningTask,
} from '@dsh-ray/assistant-delivery'
import type { AssistantEvaluationService } from '@dsh-ray/assistant-evaluation'
import { growthObjectDigest, hasWorkItemLearningFeedbackText } from '@dsh-ray/assistant-growth-contract'
import type { AssistantPolicyService } from '@dsh-ray/assistant-policy'
import type {
  MemoryConsolidationInput,
  MemoryConsolidationPort,
  MemoryConsolidationRetire,
  MemoryConsolidationUpsert,
  MemoryIdentity,
  MemoryRecord,
} from '@dsh-ray/personal-memory'
import { AutonomousLocalStore, type AutonomousLocalJob } from './autonomous-local-store.js'
import { validateLearningModel } from './config.js'
import { runAutonomousMemoryExtraction } from './extractor.js'
import type {
  AutonomousExtractionIdentity,
  AutonomousLocalLearningConfig,
  AutonomousMemorySource,
  LearningModel,
  LearningState,
  WorkItemPresentationFlags,
} from './types.js'

const LANE = 'autonomous-local'
const POLICY_SUBJECT_ID = 'assistant-memory-learning'
const RESOURCE_ID = 'learning:autonomous-local'
const ESTIMATED_EXTRACTION_TOKENS = 2048

function unwrapService<T>(value: T): T {
  if (value !== null && typeof value === 'object') {
    const orig = (value as Record<symbol, unknown>)[Symbol.for('cordis.original')]
    if (orig !== undefined) return orig as T
  }
  return value
}

function reasonText(value: unknown): string {
  const message = value instanceof Error ? value.message : String(value)
  return Array.from(message.normalize('NFC').replaceAll('\0', '').trim()).slice(0, 120).join('') || 'learning-incomplete'
}

function extractPlainTextFromContent(content: unknown): string {
  if (!Array.isArray(content)) return ''
  return content
    .filter((block): block is { type?: unknown; text?: unknown } => Boolean(block && typeof block === 'object'))
    .filter(block => block.type === 'text' && typeof block.text === 'string')
    .map(block => block.text as string)
    .join('\n')
}

function isHumanUserSourceKind(kind: unknown): boolean {
  return kind === undefined || kind === 'user' || kind === 'delivery' || kind === 'web' || kind === 'lark' || kind === 'desktop'
}

function isSyntheticPromptText(text: string): boolean {
  return text.startsWith('<system-reminder>') || text.startsWith('[Autonomous ')
}

function identityOfRecord(rec: MemoryRecord): MemoryIdentity {
  return {
    owner: rec.owner,
    scope: rec.scope,
    ...(rec.scope === 'workspace' && rec.workspace ? { workspace: rec.workspace } : {}),
    ...(rec.owner === 'agent' && rec.agentPreset ? { agentPreset: rec.agentPreset } : {}),
  }
}

function sameIdentity(a: MemoryIdentity, b: MemoryIdentity): boolean {
  return a.owner === b.owner
    && a.scope === b.scope
    && (a.workspace ?? '') === (b.workspace ?? '')
    && (a.agentPreset ?? '') === (b.agentPreset ?? '')
}

function presentationFlags(task: Readonly<OwnerWorkItemLearningTask>): WorkItemPresentationFlags {
  return {
    brief: { truncated: task.presentation.brief.truncated, redacted: task.presentation.brief.redacted },
    report: { truncated: task.presentation.report.truncated, redacted: task.presentation.report.redacted },
    feedback: { truncated: task.presentation.feedback.truncated, redacted: task.presentation.feedback.redacted },
  }
}

type PolicyLike = Pick<AssistantPolicyService, 'evaluate' | 'authorize'> & {
  getEmergencyStop?: AssistantPolicyService['getEmergencyStop']
  resolveTurnIsolationScope?: AssistantPolicyService['resolveTurnIsolationScope']
  raySelf?: {
    rayHome?: string
    registerDatabase?: (plugin: string, dbPath: string) => void
    registerDatabaseParticipant?: (participant: {
      id: string
      checkpoint?: () => void
      beforeCloneImport: () => void
      afterCloneImport: () => void
    }) => () => void
    isRayOwnedSession?: (agent: unknown) => boolean
    getSessionRole?: (sessionId: string) => string
    checkFreeEnergyBudget?: (requestedTokens: number) => { allowed: boolean; reason?: string }
    tryConsumeFreeEnergy?: (tokens: number, source: string, sessionId?: string) => { ok: boolean }
    energy?: {
      checkFreeEnergyBudget?: (requestedTokens: number) => { allowed: boolean; reason?: string }
      tryConsumeFreeEnergy?: (tokens: number, source: string, sessionId?: string) => { ok: boolean }
    }
  }
}

type DeliveryLike = Partial<Pick<
  AssistantDeliveryService,
  | 'onForegroundTaskCompletion'
  | 'listActiveOwnerRouteScopes'
  | 'listOwnerForegroundTaskSources'
  | 'inspectOwnerForegroundTaskSource'
  | 'readOwnerForegroundTaskSource'
  | 'inspectOwnerForegroundLearningTask'
  | 'inspectOwnerWorkItemLearningTask'
  | 'defaultModelSelection'
>> & {
  defaultDreamingScopeHint?: () => { workspace?: string; agentPreset?: string } | undefined
  workerTicketsRuntime?: () => { ownsWorkerSession?: (id: string) => boolean } | undefined
}

type EvaluationLike = Partial<Pick<
  AssistantEvaluationService,
  | 'onTrustedTaskChange'
  | 'canonicalHostScope'
  | 'listTrustedTaskLearningProjections'
  | 'getTrustedForegroundLearningProjection'
  | 'inspectTrustedTaskOwnerRevision'
  | 'getTrustedWorkItemLearningProjection'
>>

type AutomationsLike = Partial<Pick<AssistantAutomationsService, 'onSchedulerWake'>>
type LlmLike = { listProviders?: () => readonly { id: string; models?: readonly { id: string }[] }[] }

export class AutonomousLocalLearningRuntime {
  private readonly store: AutonomousLocalStore
  private readonly abort = new AbortController()
  private readonly unsubscribes: Array<() => void> = []
  private readonly processedSessionTurns = new Set<string>()
  private readonly recentTurnTaint = new Map<string, boolean>()
  private scanTimer: ReturnType<typeof setTimeout> | undefined
  private currentCycle: Promise<void> | undefined
  private rescanPending = false
  private active = false
  private closing: Promise<void> | undefined
  private lastScanAt: number | null = null
  private lastError: string | null = null

  constructor(
    private readonly ctx: Context,
    private readonly config: AutonomousLocalLearningConfig,
  ) {
    this.store = new AutonomousLocalStore(this.config.databasePath)
  }

  private getPolicy(): PolicyLike | undefined {
    return unwrapService(this.ctx.get('assistantPolicy' as never, false)) as PolicyLike | undefined
  }

  private getDelivery(): DeliveryLike | undefined {
    return unwrapService(this.ctx.get('assistantDelivery' as never, false)) as DeliveryLike | undefined
  }

  private getEvaluation(): EvaluationLike | undefined {
    return unwrapService(this.ctx.get('assistantEvaluation' as never, false)) as EvaluationLike | undefined
  }

  private getAutomations(): AutomationsLike | undefined {
    return unwrapService(this.ctx.get('assistantAutomations' as never, false)) as AutomationsLike | undefined
  }

  private getMemory(): (MemoryConsolidationPort & Record<string, unknown>) | undefined {
    return unwrapService(this.ctx.get('personalMemory' as never, false)) as (MemoryConsolidationPort & Record<string, unknown>) | undefined
  }

  private getLlm(): LlmLike | undefined {
    return unwrapService(this.ctx.get('llm' as never, false)) as LlmLike | undefined
  }

  private remainingExtractions(): number {
    return Math.max(0, this.config.maxExtractions - this.store.totalConsumed(LANE))
  }

  private isPolicyAllowed(action: 'extract' | 'consolidate', workspace?: string, principal?: string, consumeKey?: string): boolean {
    const policy = this.getPolicy()
    if (!policy) return false
    if (policy.getEmergencyStop?.()?.enabled === true) return false
    const request = {
      subject: {
        kind: 'background' as const,
        id: POLICY_SUBJECT_ID,
        ...(workspace ? { workspace } : {}),
        ...(principal ? { principal } : {}),
      },
      action,
      resource: { kind: 'memory' as const, id: RESOURCE_ID },
      context: { initiator: 'background' as const },
    }
    const decision = consumeKey !== undefined && typeof policy.authorize === 'function'
      ? policy.authorize(request, { idempotencyKey: consumeKey })
      : typeof policy.evaluate === 'function'
        ? policy.evaluate(request)
        : { effect: 'allow' as const }
    return decision.effect === 'allow'
  }

  private checkFreeEnergy(): boolean {
    const raySelf = this.getPolicy()?.raySelf
    if (!raySelf) return true
    const checkFn = raySelf.checkFreeEnergyBudget?.bind(raySelf)
      ?? raySelf.energy?.checkFreeEnergyBudget?.bind(raySelf.energy)
    if (!checkFn) return true
    try {
      return checkFn(ESTIMATED_EXTRACTION_TOKENS).allowed
    } catch {
      return true
    }
  }

  private consumeFreeEnergy(tokens: number, sessionId: string): void {
    if (tokens <= 0) return
    const raySelf = this.getPolicy()?.raySelf
    if (!raySelf) return
    const consumeFn = raySelf.tryConsumeFreeEnergy?.bind(raySelf)
      ?? raySelf.energy?.tryConsumeFreeEnergy?.bind(raySelf.energy)
    if (!consumeFn) return
    try {
      consumeFn(tokens, 'assistant-memory-learning:extract', sessionId)
    } catch {
      // Best-effort energy metering.
    }
  }

  private isAvailable(): boolean {
    if (!this.active || this.closing || this.abort.signal.aborted) return false
    if (this.remainingExtractions() <= 0) return false
    const policy = this.getPolicy()
    if (!policy) return false
    if (policy.getEmergencyStop?.()?.enabled === true) return false
    if (!this.isPolicyAllowed('extract', this.config.workspace)) return false
    const memory = this.getMemory()
    if (typeof memory?.inspectMemorySummary !== 'function' || typeof memory?.consolidateMemories !== 'function') {
      return false
    }
    return true
  }

  health = (): {
    enabled: boolean
    connected: boolean
    lastScanAt: number | null
    lastError: string | null
    counts: Record<LearningState, number>
    remainingExtractions: number
    available: boolean
  } => ({
    enabled: true,
    connected: this.active,
    lastScanAt: this.lastScanAt,
    lastError: this.lastError,
    counts: this.store.counts(LANE),
    remainingExtractions: this.remainingExtractions(),
    available: this.isAvailable(),
  })

  start(): void {
    if (this.active || this.closing) {
      throw new Error('autonomous-local memory learning runtime cannot be started twice')
    }
    this.store.interruptRunning(LANE)
    this.active = true

    const policy = this.getPolicy()
    try {
      policy?.raySelf?.registerDatabase?.('assistant-memory-learning', this.config.databasePath)
      const unregParticipant = policy?.raySelf?.registerDatabaseParticipant?.({
        id: 'assistant-memory-learning',
        checkpoint: () => this.store.checkpoint(),
        beforeCloneImport: () => this.store.closeForReload(),
        afterCloneImport: () => this.store.reopen(),
      })
      if (typeof unregParticipant === 'function') this.unsubscribes.push(unregParticipant)
    } catch {
      // Ignore if RayHome registry rejects duplicate or :memory: path.
    }

    const delivery = this.getDelivery()
    if (typeof delivery?.onForegroundTaskCompletion === 'function') {
      this.unsubscribes.push(delivery.onForegroundTaskCompletion(() => { this.scheduleScan() }))
    }
    const evaluation = this.getEvaluation()
    if (typeof evaluation?.onTrustedTaskChange === 'function') {
      this.unsubscribes.push(evaluation.onTrustedTaskChange(() => { this.scheduleScan() }))
    }
    const automations = this.getAutomations()
    if (typeof automations?.onSchedulerWake === 'function') {
      this.unsubscribes.push(automations.onSchedulerWake(() => { this.scheduleScan() }))
    }

    try {
      const bus = this.ctx as unknown as {
        on?: (event: string, listener: (session: unknown, event: unknown) => void) => (() => void) | undefined
      }
      if (typeof bus.on === 'function') {
        const unsub = bus.on('session/event', (rawSession, rawEvent) => {
          this.handleSessionEvent(rawSession, rawEvent)
        })
        if (typeof unsub === 'function') this.unsubscribes.push(unsub)
      }
    } catch {
      // Ignore if session/event bus is unavailable.
    }

    this.scheduleScan()
  }

  close(): Promise<void> {
    return this.closing ??= (async () => {
      this.active = false
      if (this.scanTimer !== undefined) {
        clearTimeout(this.scanTimer)
        this.scanTimer = undefined
      }
      for (const unsub of this.unsubscribes.splice(0)) {
        try { unsub() } catch { /* Best-effort cleanup. */ }
      }
      this.abort.abort(new Error('autonomous-local memory learning disposed'))
      if (this.currentCycle) {
        await Promise.race([
          this.currentCycle.catch(() => {}),
          new Promise<void>(resolve => setTimeout(resolve, 5000).unref?.()),
        ])
      }
      this.store.close()
    })()
  }

  private scheduleScan(): void {
    if (!this.active || this.closing || this.abort.signal.aborted) return
    if (this.currentCycle) {
      this.rescanPending = true
      return
    }
    if (this.scanTimer !== undefined) return
    this.scanTimer = setTimeout(() => {
      this.scanTimer = undefined
      if (!this.active || this.closing || this.abort.signal.aborted) return
      const cycle = this.runCycle()
      this.currentCycle = cycle
      void cycle.finally(() => {
        if (this.currentCycle === cycle) this.currentCycle = undefined
        if (this.rescanPending && this.active && !this.closing && !this.abort.signal.aborted) {
          this.rescanPending = false
          this.scheduleScan()
        }
      })
    }, 0)
    this.scanTimer.unref?.()
  }

  private recordTurnTaint(sessionId: string, ownerStatement: string, tainted: boolean): void {
    const key = `${sessionId}:${growthObjectDigest(ownerStatement)}`
    this.recentTurnTaint.delete(key)
    this.recentTurnTaint.set(key, tainted)
    if (this.recentTurnTaint.size > 256) {
      const oldest = this.recentTurnTaint.keys().next().value
      if (oldest !== undefined) this.recentTurnTaint.delete(oldest)
    }
  }

  private consumeTurnTaint(sessionId: string, ownerStatement: string): boolean {
    const key = `${sessionId}:${growthObjectDigest(ownerStatement)}`
    const recorded = this.recentTurnTaint.get(key)
    if (recorded !== undefined) return recorded
    return this.getPolicy()?.resolveTurnIsolationScope?.(sessionId)?.tainted === true
  }

  private resolveDefaultModel(candidate?: Partial<LearningModel>): LearningModel | undefined {
    if (this.config.model) return this.config.model
    if (candidate?.provider && candidate?.model) {
      try {
        return validateLearningModel(candidate)
      } catch {
        // Fall through to Delivery / LLM defaults.
      }
    }
    const delivery = this.getDelivery()
    const delivSel = delivery?.defaultModelSelection?.()
    const providers = this.getLlm()?.listProviders?.() ?? []
    if (delivSel?.provider && delivSel?.model
      && (providers.length === 0 || providers.some(p => p.id === delivSel.provider))) {
      return { provider: delivSel.provider, model: delivSel.model }
    }
    const first = providers.find(p => typeof p?.id === 'string' && p.id !== '')
    if (first) {
      const firstModel = first.models?.[0]?.id ?? delivSel?.model ?? 'default'
      return { provider: first.id, model: firstModel }
    }
    return undefined
  }

  private handleSessionEvent(rawSession: unknown, rawEvent: unknown): void {
    if (!this.active || this.closing) return
    const ev = rawEvent as { type?: unknown; data?: { turn?: unknown; reason?: { kind?: unknown } } } | undefined
    if (ev?.type !== 'turn/end') return
    if (ev.data?.reason?.kind === 'aborted') return

    const session = rawSession as {
      id?: unknown
      header?: { cwd?: unknown; agentPreset?: unknown; origin?: unknown; delegationDepth?: unknown }
      snapshotEvents?: () => readonly {
        seq?: number
        type?: unknown
        data?: {
          turn?: unknown
          source?: { kind?: unknown; tainted?: unknown }
          content?: unknown
          message?: { content?: unknown }
          provider?: unknown
          model?: unknown
          reasoningEffort?: unknown
        }
      }[]
    } | undefined

    const sessionId = typeof session?.id === 'string' ? session.id.trim() : ''
    if (!sessionId) return
    if (sessionId.startsWith('memory-extract-') || sessionId.startsWith('memory-review-')) return

    const turnKey = `${sessionId}:${String(ev.data?.turn ?? '')}`
    if (this.processedSessionTurns.has(turnKey)) return
    this.processedSessionTurns.add(turnKey)
    if (this.processedSessionTurns.size > 512) {
      const oldest = this.processedSessionTurns.values().next().value
      if (oldest !== undefined) this.processedSessionTurns.delete(oldest)
    }

    const policy = this.getPolicy()
    const delivery = this.getDelivery()
    const targetAgent = { id: sessionId, session } as unknown as Agent
    if (typeof policy?.raySelf?.isRayOwnedSession === 'function' && !policy.raySelf.isRayOwnedSession(targetAgent)) {
      return
    }
    const role = policy?.raySelf?.getSessionRole?.(sessionId)
    if (role === 'worker' || role === 'worker-free' || role === 'reflection') return
    try {
      if (delivery?.workerTicketsRuntime?.()?.ownsWorkerSession?.(sessionId) === true) return
    } catch {
      // Ignore worker check failure.
    }

    const events = typeof session?.snapshotEvents === 'function' ? session.snapshotEvents() : []
    let startSeq = -1
    if (typeof ev.data?.turn === 'number') {
      for (let i = events.length - 1; i >= 0; i -= 1) {
        const e = events[i]
        if (e?.type === 'turn/start' && e.data?.turn === ev.data.turn) {
          startSeq = e.seq ?? i
          break
        }
      }
    }
    const turnEvents = startSeq >= 0
      ? events.filter((e, idx) => (e.seq ?? idx) > startSeq)
      : events
    const userEvents = turnEvents.filter(e => e.type === 'user/message')
    if (userEvents.some(e => e.data?.source?.kind === 'goal')) return
    const latestHuman = [...userEvents].reverse().find(e => isHumanUserSourceKind(e.data?.source?.kind))
    if (!latestHuman) return

    const ownerStatement = extractPlainTextFromContent(latestHuman.data?.content).trim()
    if (!ownerStatement || ownerStatement.startsWith('/') || isSyntheticPromptText(ownerStatement)) return

    // Synchronously capture taint before turn/start of any subsequent clean turn.
    const tainted = policy?.resolveTurnIsolationScope?.(sessionId)?.tainted === true
      || latestHuman.data?.source?.tainted === true
    this.recordTurnTaint(sessionId, ownerStatement, tainted)

    // Delivery turns are processed via listOwnerForegroundTaskSources when owner routes are active.
    const activeRoutes = delivery?.listActiveOwnerRouteScopes?.() ?? []
    if (latestHuman.data?.source?.kind === 'delivery' && activeRoutes.length > 0) {
      return
    }

    const assistantMsgs = turnEvents.filter(e => e.type === 'assistant/message')
    const lastAssistant = assistantMsgs[assistantMsgs.length - 1]
    const assistantReply = extractPlainTextFromContent(lastAssistant?.data?.message?.content).trim() || '(no assistant reply)'

    const rawCwd = typeof session?.header?.cwd === 'string' && isAbsolute(session.header.cwd)
      ? session.header.cwd
      : (this.config.workspace ?? delivery?.defaultDreamingScopeHint?.()?.workspace ?? process.cwd())
    const agentPreset = typeof session?.header?.agentPreset === 'string' && session.header.agentPreset.trim()
      ? session.header.agentPreset.trim()
      : (this.config.agentPreset ?? 'primary')

    const model = this.resolveDefaultModel({
      ...(typeof lastAssistant?.data?.provider === 'string' ? { provider: lastAssistant.data.provider } : {}),
      ...(typeof lastAssistant?.data?.model === 'string' ? { model: lastAssistant.data.model } : {}),
      ...(typeof lastAssistant?.data?.reasoningEffort === 'string' ? { reasoningEffort: lastAssistant.data.reasoningEffort } : {}),
    })
    if (!model) return

    const sourceKey = `session:${sessionId}:turn:${String(ev.data?.turn ?? growthObjectDigest(ownerStatement))}`
    const jobId = `ml-${growthObjectDigest(sourceKey).slice(0, 32)}`
    const payload: AutonomousMemorySource = {
      sourceKind: 'foreground',
      sourceId: sourceKey,
      workspace: rawCwd,
      agentPreset,
      sessionId,
      ownerStatement,
      assistantReply,
      model,
      tainted,
      createdAt: Date.now(),
    }
    this.store.stageJob({
      id: jobId,
      lane: LANE,
      sourceKey,
      payload,
      maxPending: this.config.maxPending,
    })
    this.scheduleScan()
  }

  private stageFromDeliveryAndEvaluation(): void {
    const delivery = this.getDelivery()
    const evaluation = this.getEvaluation()
    const routes = delivery?.listActiveOwnerRouteScopes?.() ?? []
    if (routes.length === 0) return

    for (const route of routes) {
      const scope: OwnerForegroundTaskSourceScope = {
        authorityId: route.authorityId,
        principalId: route.principalId,
        workspace: route.workspace,
        agentPreset: route.agentPreset,
        expectedOwner: {
          authorityHash: route.authorityHash,
          principalRecordId: route.principalRecordId,
          principalVersion: route.principalVersion,
        },
      }
      const scopeSuffix = growthObjectDigest({ workspace: route.workspace, agentPreset: route.agentPreset }).slice(0, 16)
      const deliveryFeed = `delivery:${route.authorityId}:${route.principalId}:${scopeSuffix}`
      if (typeof delivery?.listOwnerForegroundTaskSources === 'function'
        && typeof delivery?.readOwnerForegroundTaskSource === 'function') {
        try {
          let stopped = false
          for (let pageIndex = 0; pageIndex < 10 && !stopped; pageIndex += 1) {
            const after = this.store.cursor<OwnerForegroundTaskSourceCursor>(LANE, deliveryFeed)
            const page = delivery.listOwnerForegroundTaskSources({ ...scope, ...(after ? { after } : {}), limit: 100 })
            for (const source of page.items) {
              const now = Date.now()
              const completedAt = source.execution.completedAt ?? 0
              const eligible = source.execution.status === 'succeeded'
                && source.execution.quiescent
                && completedAt <= now
                && now - completedAt <= this.config.lookbackMs
                && source.execution.modelSelectionState === 'frozen'
                && source.execution.modelSelection !== undefined
              if (eligible) {
                const content = delivery.readOwnerForegroundTaskSource({
                  ...scope,
                  inboxId: source.inboxId,
                  expectedSourceDigest: source.sourceDigest,
                })
                if (content && !content.input.truncated && !content.reply.truncated) {
                  let withdrawn = false
                  let outcomeId: string | undefined
                  let feedbackText: string | undefined
                  let objectiveStatus: 'achieved' | 'not-achieved' | undefined
                  if (typeof evaluation?.canonicalHostScope === 'function'
                    && typeof evaluation?.getTrustedForegroundLearningProjection === 'function') {
                    const evalScope = evaluation.canonicalHostScope({ workspace: route.workspace, preset: route.agentPreset })
                    const canonical = evaluation.getTrustedForegroundLearningProjection({ scope: evalScope, inboxId: source.inboxId })
                    outcomeId = canonical?.triggerOutcomeId
                    if (canonical !== undefined && typeof evaluation?.inspectTrustedTaskOwnerRevision === 'function') {
                      const rev = evaluation.inspectTrustedTaskOwnerRevision({
                        scope: evalScope,
                        outcomeId: canonical.triggerOutcomeId,
                        principalRecordId: route.principalRecordId,
                        principalVersion: route.principalVersion,
                      })
                      if (rev?.action === 'withdraw') withdrawn = true
                    }
                    if (!withdrawn && canonical?.projection.disposition === 'upsert'
                      && (canonical.objective?.status === 'achieved' || canonical.objective?.status === 'not-achieved')
                      && typeof delivery?.inspectOwnerForegroundLearningTask === 'function') {
                      const task = delivery.inspectOwnerForegroundLearningTask({
                        authorityId: route.authorityId,
                        principalId: route.principalId,
                        workspace: route.workspace,
                        agentPreset: route.agentPreset,
                        outcomeId: canonical.triggerOutcomeId,
                      })
                      if (task?.ownerRevision?.action === 'withdraw') withdrawn = true
                      else if (task && !task.feedback?.truncated) {
                        feedbackText = task.feedback?.text
                        objectiveStatus = canonical.objective.status
                      }
                    }
                  }
                  if (!withdrawn) {
                    const model = this.resolveDefaultModel(source.execution.modelSelection)
                    if (model) {
                      const tainted = this.consumeTurnTaint(source.binding.sessionId, content.input.text)
                      const sourceKey = `delivery:${source.inboxId}`
                      const staged = this.store.stageJob({
                        id: `ml-${growthObjectDigest(sourceKey).slice(0, 32)}`,
                        lane: LANE,
                        sourceKey,
                        payload: {
                          sourceKind: 'foreground',
                          sourceId: sourceKey,
                          workspace: route.workspace,
                          agentPreset: route.agentPreset,
                          sessionId: source.binding.sessionId,
                          inboxId: source.inboxId,
                          ...(outcomeId !== undefined ? { outcomeId } : {}),
                          principalId: route.principalId,
                          principalRecordId: route.principalRecordId,
                          principalVersion: route.principalVersion,
                          ownerStatement: content.input.text,
                          assistantReply: content.reply.text,
                          ...(feedbackText !== undefined ? { ownerFeedback: feedbackText } : {}),
                          ...(objectiveStatus !== undefined ? { objectiveStatus } : {}),
                          model,
                          tainted,
                          createdAt: completedAt || now,
                        },
                        maxPending: this.config.maxPending,
                      })
                      if (!staged) {
                        stopped = true
                        break
                      }
                    }
                  }
                }
              }
              this.store.setCursor(LANE, deliveryFeed, { ...page.nextCursor, sequence: source.completionSequence }, source.completionSequence)
            }
            if (!stopped && page.items.length === 0) {
              this.store.setCursor(LANE, deliveryFeed, page.nextCursor, page.nextCursor.sequence)
            }
            if (!page.hasMore) break
          }
        } catch (error) {
          this.lastError = reasonText(error)
        }
      }

      if (typeof evaluation?.canonicalHostScope === 'function'
        && typeof evaluation?.listTrustedTaskLearningProjections === 'function') {
        const evalFeed = `evaluation:${route.authorityId}:${route.principalId}:${scopeSuffix}`
        const evalScope = evaluation.canonicalHostScope({ workspace: route.workspace, preset: route.agentPreset })
        try {
          let stopped = false
          for (let pageIndex = 0; pageIndex < 10 && !stopped; pageIndex += 1) {
            const after = this.store.cursor<{ scopeKey: string; watermark: number }>(LANE, evalFeed)
            const page = evaluation.listTrustedTaskLearningProjections({ scope: evalScope, ...(after ? { after } : {}), limit: 100 })
            for (const item of page.items) {
              const canonical = item.receipt
              const now = Date.now()
              const occurredAt = canonical.objective?.occurredAt ?? 0
              const status = canonical.objective?.status
              const withinWindow = occurredAt <= now && now - occurredAt <= this.config.lookbackMs
              if (withinWindow && canonical.projection.disposition === 'upsert'
                && (status === 'achieved' || status === 'not-achieved')) {
                if (canonical.projection.subjectKind === 'foreground-turn'
                  && typeof delivery?.inspectOwnerForegroundLearningTask === 'function'
                  && typeof delivery?.readOwnerForegroundTaskSource === 'function') {
                  const fgRev = typeof evaluation?.inspectTrustedTaskOwnerRevision === 'function'
                    ? evaluation.inspectTrustedTaskOwnerRevision({
                      scope: evalScope,
                      outcomeId: canonical.triggerOutcomeId,
                      principalRecordId: route.principalRecordId,
                      principalVersion: route.principalVersion,
                    })
                    : undefined
                  const task = fgRev?.action === 'withdraw'
                    ? undefined
                    : delivery.inspectOwnerForegroundLearningTask({
                      authorityId: route.authorityId,
                      principalId: route.principalId,
                      workspace: route.workspace,
                      agentPreset: route.agentPreset,
                      outcomeId: canonical.triggerOutcomeId,
                    })
                  if (task && task.judgement !== 'unresolved' && task.ownerRevision?.action !== 'withdraw'
                    && !task.source.truncated && !task.feedback?.truncated
                    && (task.feedback?.text?.trim() || status === 'not-achieved')) {
                    const meta = typeof delivery?.inspectOwnerForegroundTaskSource === 'function'
                      ? delivery.inspectOwnerForegroundTaskSource({ ...scope, inboxId: task.source.inboxId })
                      : undefined
                    const content = meta
                      ? delivery.readOwnerForegroundTaskSource({
                        ...scope,
                        inboxId: task.source.inboxId,
                        expectedSourceDigest: meta.sourceDigest,
                      })
                      : undefined
                    const model = content ? this.resolveDefaultModel(content.source.execution.modelSelection) : undefined
                    if (content && model && !content.input.truncated && !content.reply.truncated) {
                      const tainted = this.consumeTurnTaint(content.source.binding.sessionId, content.input.text)
                      const sourceKey = `fg-outcome:${canonical.triggerOutcomeId}:v${canonical.projection.version}`
                      const staged = this.store.stageJob({
                        id: `ml-${growthObjectDigest(sourceKey).slice(0, 32)}`,
                        lane: LANE,
                        sourceKey,
                        payload: {
                          sourceKind: 'foreground',
                          sourceId: sourceKey,
                          workspace: route.workspace,
                          agentPreset: route.agentPreset,
                          sessionId: content.source.binding.sessionId,
                          inboxId: task.source.inboxId,
                          outcomeId: canonical.triggerOutcomeId,
                          principalId: route.principalId,
                          principalRecordId: route.principalRecordId,
                          principalVersion: route.principalVersion,
                          ownerStatement: content.input.text,
                          assistantReply: content.reply.text,
                          ...(task.feedback?.text !== undefined ? { ownerFeedback: task.feedback.text } : {}),
                          objectiveStatus: status,
                          model,
                          tainted,
                          createdAt: occurredAt || now,
                        },
                        maxPending: this.config.maxPending,
                      })
                      if (!staged) {
                        stopped = true
                        break
                      }
                    }
                  }
                } else if (this.config.workItemExperiences
                  && canonical.projection.subjectKind === 'work-item'
                  && canonical.objective?.outcomeId
                  && typeof delivery?.inspectOwnerWorkItemLearningTask === 'function') {
                  const workItemRev = typeof evaluation?.inspectTrustedTaskOwnerRevision === 'function'
                    ? evaluation.inspectTrustedTaskOwnerRevision({
                      scope: evalScope,
                      outcomeId: canonical.objective.outcomeId,
                      principalRecordId: route.principalRecordId,
                      principalVersion: route.principalVersion,
                    })
                    : undefined
                  const task = workItemRev?.action === 'withdraw'
                    ? undefined
                    : delivery.inspectOwnerWorkItemLearningTask({
                      authorityId: route.authorityId,
                      principalId: route.principalId,
                      workspace: route.workspace,
                      agentPreset: route.agentPreset,
                      outcomeId: canonical.objective.outcomeId,
                    })
                  const taskWithdrawn = (task?.ownerRevision?.action as string | undefined) === 'withdraw'
                  const model = task && !taskWithdrawn ? this.resolveDefaultModel(task.proofIdentity.supplier) : undefined
                  if (task && !taskWithdrawn && model && !Object.values(task.presentation).some(part => part.truncated)
                    && hasWorkItemLearningFeedbackText(task.presentation.feedback.text)) {
                    const sourceKey = `wi-outcome:${canonical.projection.subjectRef}:v${canonical.projection.version}`
                    const staged = this.store.stageJob({
                      id: `ml-${growthObjectDigest(sourceKey).slice(0, 32)}`,
                      lane: LANE,
                      sourceKey,
                      payload: {
                        sourceKind: 'work-item',
                        sourceId: sourceKey,
                        itemId: canonical.projection.subjectRef,
                        outcomeId: canonical.objective.outcomeId,
                        workspace: route.workspace,
                        agentPreset: route.agentPreset,
                        principalId: route.principalId,
                        principalRecordId: route.principalRecordId,
                        principalVersion: route.principalVersion,
                        taskBrief: task.presentation.brief.text,
                        workerReport: task.presentation.report.text,
                        ownerFeedback: task.presentation.feedback.text,
                        objectiveStatus: status,
                        presentationFlags: presentationFlags(task),
                        model,
                        tainted: false,
                        createdAt: occurredAt || now,
                      },
                      maxPending: this.config.maxPending,
                    })
                    if (!staged) {
                      stopped = true
                      break
                    }
                  }
                }
              }
              this.store.setCursor(LANE, evalFeed, { scopeKey: page.nextCursor.scopeKey, watermark: item.watermark }, item.watermark)
            }
            if (!stopped && page.items.length === 0) {
              this.store.setCursor(LANE, evalFeed, page.nextCursor, page.nextCursor.watermark)
            }
            if (!page.hasMore) break
          }
        } catch (error) {
          this.lastError = reasonText(error)
        }
      }
    }
  }

  private isSourceWithdrawn(source: AutonomousMemorySource): boolean {
    if (source.sourceKind === 'foreground' && !source.inboxId && !source.outcomeId) return false
    const evaluation = this.getEvaluation()
    const delivery = this.getDelivery()
    const evalScope = typeof evaluation?.canonicalHostScope === 'function'
      ? evaluation.canonicalHostScope({ workspace: source.workspace, preset: source.agentPreset })
      : undefined
    const route = delivery?.listActiveOwnerRouteScopes?.()?.find(
      r => r.principalId === source.principalId
        && r.workspace === source.workspace
        && r.agentPreset === source.agentPreset,
    )
    const principalRecordId = route?.principalRecordId ?? source.principalRecordId
    const principalVersion = route?.principalVersion ?? source.principalVersion

    if (source.sourceKind === 'foreground') {
      const canonical = evalScope && source.inboxId
        ? evaluation?.getTrustedForegroundLearningProjection?.({ scope: evalScope, inboxId: source.inboxId })
        : undefined
      const outcomeId = canonical?.triggerOutcomeId ?? source.outcomeId
      if (evalScope && outcomeId && principalRecordId && principalVersion !== undefined
        && typeof evaluation?.inspectTrustedTaskOwnerRevision === 'function') {
        const rev = evaluation.inspectTrustedTaskOwnerRevision({
          scope: evalScope,
          outcomeId,
          principalRecordId,
          principalVersion,
        })
        if (rev?.action === 'withdraw') return true
      }
      if (outcomeId && route && typeof delivery?.inspectOwnerForegroundLearningTask === 'function') {
        try {
          const task = delivery.inspectOwnerForegroundLearningTask({
            authorityId: route.authorityId,
            principalId: route.principalId,
            workspace: route.workspace,
            agentPreset: route.agentPreset,
            outcomeId,
          })
          if (task?.ownerRevision?.action === 'withdraw') return true
        } catch {
          // Ignore transient route/task validation errors during withdrawal checks.
        }
      }
      return false
    }

    const canonical = evalScope
      ? evaluation?.getTrustedWorkItemLearningProjection?.({ scope: evalScope, itemId: source.itemId })
      : undefined
    const outcomeId = canonical?.objective?.outcomeId ?? canonical?.triggerOutcomeId ?? source.outcomeId
    if (evalScope && outcomeId && principalRecordId && principalVersion !== undefined
      && typeof evaluation?.inspectTrustedTaskOwnerRevision === 'function') {
      const rev = evaluation.inspectTrustedTaskOwnerRevision({
        scope: evalScope,
        outcomeId,
        principalRecordId,
        principalVersion,
      })
      if (rev?.action === 'withdraw') return true
    }
    if (outcomeId && route && typeof delivery?.inspectOwnerWorkItemLearningTask === 'function') {
      try {
        const task = delivery.inspectOwnerWorkItemLearningTask({
          authorityId: route.authorityId,
          principalId: route.principalId,
          workspace: route.workspace,
          agentPreset: route.agentPreset,
          outcomeId,
        })
        if ((task?.ownerRevision?.action as string | undefined) === 'withdraw') return true
      } catch {
        // Ignore transient route/task validation errors during withdrawal checks.
      }
    }
    return false
  }

  private buildConsolidationInput(input: {
    job: AutonomousLocalJob
    source: AutonomousMemorySource
    activeMemories: readonly MemoryRecord[]
    reason: string
    operations: readonly import('./types.js').AutonomousExtractionOperation[]
  }): MemoryConsolidationInput | null {
    const { job, source, activeMemories, reason, operations } = input
    const activeById = new Map<string, MemoryRecord>(activeMemories.map(rec => [rec.id, rec]))
    const replacedTargets = new Set<string>()
    for (const op of operations) {
      if (op.op === 'replace' && activeById.has(op.id)) {
        replacedTargets.add(op.id)
      }
    }

    const upserts: MemoryConsolidationUpsert[] = []
    const retireMap = new Map<string, MemoryConsolidationRetire>()

    const normalizeUpsertIdentity = (raw?: AutonomousExtractionIdentity): MemoryIdentity => {
      const owner = raw?.owner === 'agent' ? 'agent' : 'user'
      const scope = raw?.scope === 'user-global' ? 'user-global' : 'workspace'
      if (scope === 'user-global' && raw?.workspace !== undefined) {
        throw new Error('memory extraction user-global workspace forbidden')
      }
      if (raw?.workspace !== undefined && (!source.workspace || raw.workspace !== source.workspace)) {
        throw new Error('memory extraction workspace mismatch')
      }
      if (scope === 'workspace' && (!source.workspace || !isAbsolute(source.workspace))) {
        throw new Error('memory extraction workspace invalid')
      }
      const expectedPreset = source.agentPreset || 'primary'
      if (owner !== 'agent' && raw?.agentPreset !== undefined) {
        throw new Error('memory extraction agentPreset mismatch')
      }
      if (owner === 'agent' && raw?.agentPreset !== undefined && raw.agentPreset.trim() !== expectedPreset) {
        throw new Error('memory extraction agentPreset mismatch')
      }
      const workspace = scope === 'workspace' ? source.workspace : undefined
      const agentPreset = owner === 'agent' ? expectedPreset : undefined
      return {
        owner,
        scope,
        ...(workspace !== undefined ? { workspace } : {}),
        ...(agentPreset !== undefined ? { agentPreset } : {}),
      }
    }

    const splitSupersedes = (
      upsertIdentity: MemoryIdentity,
      rawIds: readonly string[] | undefined,
      selfId?: string,
    ): string[] => {
      const sameScope: string[] = []
      for (const sid of rawIds ?? []) {
        if (sid === selfId || replacedTargets.has(sid)) continue
        const target = activeById.get(sid)
        if (!target) continue
        const targetIdentity = identityOfRecord(target)
        if (sameIdentity(upsertIdentity, targetIdentity)) {
          sameScope.push(sid)
        } else {
          retireMap.set(sid, {
            identity: targetIdentity,
            id: sid,
            expectedVersion: target.version,
            status: 'superseded',
            ...(selfId !== undefined ? { supersededBy: selfId } : {}),
          })
        }
      }
      return [...new Set(sameScope)]
    }

    for (const op of operations) {
      if (op.op === 'add') {
        const identity = normalizeUpsertIdentity(op.identity)
        const supersedesIds = splitSupersedes(identity, op.supersedesIds)
        const defaultTrust = identity.owner === 'agent' ? 'agent-observed' : 'user-confirmed'
        const defaultConfidence = identity.owner === 'agent' ? 0.8 : 0.9
        upserts.push({
          op: 'add',
          identity,
          ...(supersedesIds.length > 0 ? { supersedesIds } : {}),
          entry: {
            kind: op.entry.kind,
            content: op.entry.content,
            sensitivity: 'private',
            trust: op.entry.trust ?? defaultTrust,
            confidence: op.entry.confidence ?? defaultConfidence,
            provenance: { source: source.sourceId, observedAt: source.createdAt },
            ...(op.entry.expiresAt !== undefined ? { expiresAt: op.entry.expiresAt } : {}),
            ...(op.entry.knowledge !== undefined ? { knowledge: op.entry.knowledge } : {}),
          },
        })
      } else if (op.op === 'replace') {
        const target = activeById.get(op.id)
        if (!target) continue
        const identity = identityOfRecord(target)
        const supersedesIds = splitSupersedes(identity, op.supersedesIds, target.id)
        upserts.push({
          op: 'replace',
          identity,
          id: target.id,
          expectedVersion: op.expectedVersion ?? target.version,
          ...(supersedesIds.length > 0 ? { supersedesIds } : {}),
          entry: {
            kind: op.entry.kind,
            content: op.entry.content,
            sensitivity: 'private',
            trust: op.entry.trust ?? target.trust,
            confidence: op.entry.confidence ?? target.confidence,
            provenance: { source: source.sourceId, observedAt: source.createdAt },
            ...(op.entry.expiresAt !== undefined ? { expiresAt: op.entry.expiresAt } : {}),
            ...(op.entry.knowledge !== undefined ? { knowledge: op.entry.knowledge } : {}),
          },
        })
      } else {
        if (replacedTargets.has(op.id)) continue
        const target = activeById.get(op.id)
        if (!target) continue
        const status = op.op === 'supersede' ? 'superseded' : (op.status ?? 'removed')
        retireMap.set(op.id, {
          identity: identityOfRecord(target),
          id: target.id,
          expectedVersion: op.expectedVersion ?? target.version,
          status,
          ...(status === 'superseded' && op.supersededBy ? { supersededBy: op.supersededBy } : {}),
        })
      }
    }

    // Ensure no ID in retireMap is also duplicated in any upsert.supersedesIds.
    for (const upsert of upserts) {
      if (upsert.supersedesIds && upsert.supersedesIds.length > 0) {
        const filtered = upsert.supersedesIds.filter(id => !retireMap.has(id))
        if (filtered.length === 0) delete upsert.supersedesIds
        else upsert.supersedesIds = filtered
      }
    }

    if (upserts.length === 0 && retireMap.size === 0) return null
    const consolidationId = `ml-${job.id}`
    return {
      consolidationId,
      idempotencyKey: consolidationId,
      actor: 'memory-learning',
      reason,
      workspace: source.workspace,
      ...(upserts.length > 0 ? { upserts } : {}),
      ...(retireMap.size > 0 ? { retire: [...retireMap.values()] } : {}),
    }
  }

  private async runCycle(): Promise<void> {
    if (!this.active || this.closing || this.abort.signal.aborted) return
    this.lastScanAt = Date.now()
    this.lastError = null
    try {
      const policy = this.getPolicy()
      if (policy?.getEmergencyStop?.()?.enabled === true) return

      this.stageFromDeliveryAndEvaluation()

      for (const job of this.store.pendingJobs(LANE)) {
        if (!this.active || this.closing || this.abort.signal.aborted) break
        if (policy?.getEmergencyStop?.()?.enabled === true) break
        if (this.remainingExtractions() <= 0) break

        const source = job.payload
        const currentlyTainted = source.tainted
          || (source.sourceKind === 'foreground' && source.sessionId !== undefined
            && policy?.resolveTurnIsolationScope?.(source.sessionId)?.tainted === true)
        if (currentlyTainted) {
          if (this.store.claimJob(job.id)) {
            this.store.settleJob(job.id, 'noop', 'tainted-turn-skipped')
          }
          continue
        }

        if (this.isSourceWithdrawn(source)) {
          this.store.settleJob(job.id, 'superseded', 'owner-withdrew-source')
          continue
        }

        if (!this.checkFreeEnergy()) {
          break
        }

        const memory = this.getMemory()
        if (typeof memory?.inspectMemorySummary !== 'function' || typeof memory?.consolidateMemories !== 'function') {
          break
        }

        if (!this.isPolicyAllowed('extract', source.workspace, source.principalId, `memory-extract:autonomous-local:${job.id}`)) {
          this.lastError = 'memory-learning-policy-denied'
          break
        }

        if (!this.store.claimJob(job.id)) continue

        try {
          const summary = memory.inspectMemorySummary({ workspace: source.workspace, limit: 50 })
          const activeMemories = summary.records.filter(rec => rec.status === 'active' && rec.sensitivity === 'private')
          const conflicts = summary.conflicts

          const assertCurrent = () => {
            this.abort.signal.throwIfAborted()
            if (!this.active || this.closing) throw new Error('autonomous-local memory learning stopped')
            if (this.getPolicy()?.getEmergencyStop?.()?.enabled === true) throw new Error('emergency-stop active')
            if (this.isSourceWithdrawn(source)) throw new Error('owner withdrew source')
          }

          const extraction = await runAutonomousMemoryExtraction(this.ctx, {
            config: this.config,
            source,
            activeMemories,
            conflicts,
            model: source.model,
            signal: this.abort.signal,
            assertCurrent,
          })

          this.consumeFreeEnergy(extraction.tokensUsed, extraction.sessionId)
          assertCurrent()

          if (extraction.operations.length === 0) {
            this.store.settleJob(job.id, 'noop', reasonText(extraction.reason), { resultDigest: extraction.outputDigest })
            continue
          }

          if (!this.isPolicyAllowed('consolidate', source.workspace, source.principalId, `memory-consolidate:autonomous-local:${job.id}`)) {
            this.store.settleJob(job.id, 'failed', 'consolidate-policy-denied', { resultDigest: extraction.outputDigest })
            continue
          }

          const consolidation = this.buildConsolidationInput({
            job,
            source,
            activeMemories,
            reason: extraction.reason,
            operations: extraction.operations,
          })
          if (!consolidation) {
            this.store.settleJob(job.id, 'noop', 'no-valid-target-operations', { resultDigest: extraction.outputDigest })
            continue
          }

          memory.consolidateMemories(consolidation)
          this.store.settleJob(job.id, 'adopted', reasonText(extraction.reason), {
            consolidationId: consolidation.consolidationId,
            resultDigest: extraction.outputDigest,
          })
        } catch (error) {
          if (!this.active || this.closing || this.abort.signal.aborted) {
            this.store.settleJob(job.id, 'failed', 'interrupted-during-shutdown')
            break
          }
          const code = (error as { code?: unknown } | undefined)?.code
          if (code === 'duplicate-content') {
            this.store.settleJob(job.id, 'noop', 'duplicate-content')
          } else {
            this.store.settleJob(job.id, 'failed', reasonText(error))
          }
        }
      }
    } catch (error) {
      this.lastError = reasonText(error)
    }
  }
}
