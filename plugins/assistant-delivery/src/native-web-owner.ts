import { createHash, randomUUID } from 'node:crypto'
import { isAbsolute } from 'node:path'
import type { Context } from '@deepseek-ai/cordis'
import type { Agent, AgentHandle, CreateAgentOptions, ResumeAgentOptions } from '@deepseek-ai/dsh-agent'
import { SessionId } from '@deepseek-ai/dsh-session'
import type { AssistantPolicyService } from '@dsh-ray/assistant-policy'
import type { AcceptanceHandle } from './acceptance.js'
import type { ForegroundTerminationObservation } from './foreground-termination.js'
import { observeNativeTermination, type NativeTerminationCause } from './native-termination.js'
import {
  summarizeTurnToolMutations,
  type InterruptedTurnMutationSummary,
  type ReloadInterruptionFailureCode,
} from './interrupted-notices.js'
import { externalPrincipalId, canonicalPrincipal } from './canonical.js'
import type { DeliveryStore } from './store.js'
import { DeliverySessionLeases, SessionLeaseUnavailable, type SessionExecutionLease, type CompatibleAgentSetup } from './session-lease-runtime.js'
import { parseDeliveryCommand, type ParsedDeliveryCommand } from './session-commands.js'
import type { ConversationBinding, DeliveryOwnerLineage, ExternalPrincipalKey, InboundEnvelope, OutboundTextAttachment } from './types.js'

export interface NativeWebOwnerConfig {
  principal: ExternalPrincipalKey
  workspace: string
  preset: string
  maxExecutionMs?: number
}
export type NativeWebNoticeStatus = 'accepted' | 'delivered'
export type NativeWebNoticeAckStatus = 'delivered' | 'read'
export interface NativeWebNotice {
  readonly id: string
  readonly text: string
  readonly createdAt: number
  readonly status?: NativeWebNoticeStatus
  readonly attachment?: Readonly<OutboundTextAttachment>
}
export interface NativeWebOwnerAccess {
  create(options: CreateAgentOptions): Promise<AgentHandle>
  resume(options: ResumeAgentOptions): Promise<AgentHandle>
  get(sessionId: string): Agent | undefined
  assertSession(sessionId: string): void
  ownsSession(sessionId: string): boolean
  prompt<T>(input: { sessionId: string; requestId: string; text: string; content: readonly unknown[] },
    invoke: () => Promise<T>, signal: AbortSignal): Promise<T>
  notifications(sessionId: string): readonly NativeWebNotice[]
  /** Acknowledge only visible native notices of this exact owner session/binding. */
  acknowledgeNotices(sessionId: string, ids: readonly string[], status: NativeWebNoticeAckStatus): Readonly<{ acknowledged: number }>
  dispose(): Promise<void>
}
interface OwnerPort {
  assertActive(): void
  policyRef: string
  leaseMs: number
  shutdownGraceMs?: number
  getReloadInterruptionCode?: () => ReloadInterruptionFailureCode
  recordInterruptedTurnSummary?: (inboxId: string, failureCode: string, summary: InterruptedTurnMutationSummary) => void
  prepare(binding: ConversationBinding, envelope: InboundEnvelope): AcceptanceHandle | undefined
  complete(handle: AcceptanceHandle, input: { status: 'succeeded' | 'failed' | 'cancelled' | 'unknown'; quiescent: boolean }): Promise<void>
  beginExecution(binding: ConversationBinding, envelope: InboundEnvelope): string | undefined
  completeExecution(inboxId: string, input: { status: 'succeeded' | 'failed' | 'cancelled' | 'unknown'; quiescent: boolean; termination?: Readonly<ForegroundTerminationObservation> }): void
  recordExecutionModelSelection(inboxId: string, input: { provider: string; model: string; reasoningEffort?: string }): void
  claimed(agent: Agent, envelope: InboundEnvelope, turn: number): void
  released(): void
  notifications(binding: ConversationBinding): readonly NativeWebNotice[]
  acknowledgeNotices(binding: ConversationBinding, ids: readonly string[], status: NativeWebNoticeAckStatus): Readonly<{ acknowledged: number }>
  executeOwnerVeto?(binding: ConversationBinding, envelope: InboundEnvelope, command: ParsedDeliveryCommand): Promise<{ ok: boolean; replyText: string }>
  onCanonicalSessionCreated?(sessionId: string): void
  onSessionClosedIdle?(sessionId: string): void
}
interface ExecutionInput {
  requestId: string
  inboxId: string
  fencingToken: number
  envelope: InboundEnvelope
  acceptance?: AcceptanceHandle
  executionInboxId?: string
  permit: { inserted(): boolean; dispose(): void }
  turn?: number
  completed?: boolean
  completedBeforeDisposeAbort?: boolean
  settled?: boolean
  admitting: boolean
  terminationCause?: NativeTerminationCause
}
interface ExecutionHolder {
  lease: SessionExecutionLease
  handle: AgentHandle
  deadlineAt: number
  deadlineSignal: AbortSignal
  closed: boolean
}
interface Execution {
  agent: Agent
  holders: Set<ExecutionHolder>
  idleTicks: number
  closing?: Promise<void>
  removeModelObservation?: () => void
  terminationCause?: NativeTerminationCause
  completedTurnsBeforeAbort: Set<number>
  inputs: Map<string, ExecutionInput>
}
type NativeGoalLookup = {
  get(agent: Agent): { phase: string, activation: string } | undefined
}
type AssistantGoalsLifecycleLookup = { hasPendingExecutionSettlement?(agent: Agent): boolean }

function isInternalOrWorkerSessionId(sessionId: string): boolean {
  return sessionId === 'undefined'
    || sessionId === ''
    || sessionId.startsWith('ray_worker_')
    || sessionId.startsWith('memory-extract-')
    || sessionId.startsWith('memory-review-')
}

/** Fixed single-owner Host capability. No RPC payload may choose its principal or scope. */
export class NativeWebOwner implements NativeWebOwnerAccess {
  readonly #config: Readonly<NativeWebOwnerConfig>
  readonly #lineage: DeliveryOwnerLineage
  readonly #rootOwnerId: string
  readonly #controller = new AbortController()
  readonly #entries = new Map<string, Execution>()
  readonly #boundAgents = new WeakSet<Agent>()
  readonly #ownerId = `native-web-${randomUUID()}`
  readonly #timer: ReturnType<typeof setInterval>
  readonly #drainListeners = new Set<() => void>()
  #disposed = false
  #disposing: Promise<void> | undefined
  constructor(private readonly ownerCtx: Context,
    private readonly store: DeliveryStore, private readonly leases: DeliverySessionLeases,
    private readonly policy: AssistantPolicyService, private readonly port: OwnerPort, config: NativeWebOwnerConfig) {
    const principal = canonicalPrincipal(config.principal)
    if (principal.channel !== 'web' || !isAbsolute(config.workspace) || !config.preset.trim()
      || !Number.isSafeInteger(config.maxExecutionMs ?? 300_000) || (config.maxExecutionMs ?? 300_000) < 1 || (config.maxExecutionMs ?? 300_000) > 300_000) {
      throw new Error('assistant-delivery: Web owner requires an explicit Web identity and absolute scope')
    }
    this.#config = Object.freeze({ principal: Object.freeze(principal), workspace: config.workspace, preset: config.preset, maxExecutionMs: config.maxExecutionMs ?? 300_000 })
    const owner = store.getPrincipal(principal)
    const rootOwnerId = owner?.status === 'active'
      && (owner.role === 'owner' || (owner.principal.channel === 'web' && owner.role === 'linked'))
      ? store.resolveCanonicalOwnerRoot(owner)
      : undefined
    if (owner === undefined || rootOwnerId === undefined) {
      throw new Error('assistant-delivery: pair this Web owner locally before enabling its Controller')
    }
    this.#lineage = { principalRecordId: owner.id, principalVersion: owner.version }
    this.#rootOwnerId = rootOwnerId
    // Idle Agents yield the durable lane to Automations/Delivery. Active input
    // claims renew alongside their Session lease; neither timer dispatches work.
    const pollMs = Math.max(1, Math.min(100, Math.floor(port.leaseMs / 3)))
    this.#timer = setInterval(() => {
      for (const [id, entry] of this.#entries) {
        if (entry.closing !== undefined) continue
        try {
          const now = Date.now()
          const activeHolders: ExecutionHolder[] = []
          const nonClosedHolders: ExecutionHolder[] = []
          const expiredHolders: ExecutionHolder[] = []
          for (const holder of entry.holders) {
            if (holder.closed) continue
            nonClosedHolders.push(holder)
            if (this.#isHolderActive(holder, now)) {
              activeHolders.push(holder)
              continue
            }
            if (holder.deadlineSignal.aborted || now >= holder.deadlineAt) {
              expiredHolders.push(holder)
            }
          }
          if (activeHolders.length === 0) {
            if (nonClosedHolders.length > 0 && expiredHolders.length >= nonClosedHolders.length) {
              entry.terminationCause = 'execution-timeout'
            }
            throw new SessionLeaseUnavailable('denied')
          }
          this.assertSession(id)
          let activeLeaseHolder: ExecutionHolder | undefined
          for (const holder of activeHolders) {
            try {
              holder.lease.assertAgent(entry.agent)
              activeLeaseHolder ??= holder
            } catch {
              // Ignore individual co-holder assertion failure if another co-holder remains valid;
              // root lease failures abort all co-holders synchronously inside assertAgent().
            }
          }
          if (activeLeaseHolder === undefined || !this.#isHolderActive(activeLeaseHolder, now)) {
            throw new SessionLeaseUnavailable('denied')
          }
          let hasAdmitting = false
          for (const execInput of entry.inputs.values()) {
            if (execInput.settled) continue
            if (execInput.admitting) hasAdmitting = true
            if (!store.renewInboxClaim({ inboxId: execInput.inboxId,
              ownerId: this.#ownerId, fencingToken: execInput.fencingToken, leaseMs: port.leaseMs })) {
              throw new SessionLeaseUnavailable('denied')
            }
          }
          for (const stale of nonClosedHolders) {
            if (!activeHolders.includes(stale)) {
              void this.#releaseHolder(id, entry, stale)
            }
          }
          const isIdle = !hasAdmitting
            && entry.agent.status === 'idle'
            && !(entry.agent.inbox.nextTurn.length > 0 || entry.agent.inbox.nextStep.length > 0)
            && !this.#awaitingNativeGoal(entry.agent)
          if (!isIdle) {
            entry.idleTicks = 0
          } else {
            entry.idleTicks += 1
            if (entry.idleTicks >= 2) void this.#close(id, entry)
          }
        } catch {
          this.#reconcileCompletedTurnsBeforeAbort(entry)
          entry.terminationCause ??= 'lease-or-authority-lost'
          for (const holder of entry.holders) holder.lease.cancel()
          void this.#close(id, entry)
        }
      }
    }, pollMs)
    this.#timer.unref?.()
    ownerCtx.on('session/event', (session, event) => {
      if (event.type === 'turn/end' && event.data.reason.kind === 'completed') {
        const now = Date.now()
        for (const entry of this.#entries.values()) {
          if (entry.agent.session !== session || entry.closing !== undefined) continue
          const hasActiveHolder = [...entry.holders].some(holder => this.#isHolderActive(holder, now))
          if (hasActiveHolder) {
            entry.completedTurnsBeforeAbort.add(event.data.turn)
            for (const execInput of entry.inputs.values()) {
              if (!execInput.settled && execInput.turn === event.data.turn) {
                execInput.completed = true
                execInput.completedBeforeDisposeAbort = true
              }
            }
          }
        }
      }
      for (const listener of this.#drainListeners) listener()
    })
    ownerCtx.on('agent/status', () => {
      for (const listener of this.#drainListeners) listener()
    })
    ownerCtx.effect(() => () => this.dispose(), 'assistant-delivery.native-web-owner')
  }
  #isHolderActive(holder: ExecutionHolder, now = Date.now()): boolean {
    return !holder.closed
      && !holder.lease.signal.aborted
      && !holder.deadlineSignal.aborted
      && now < holder.deadlineAt
  }
  #assertAnyActiveHolder(entry: Execution, requireAgent = false, now = Date.now()): ExecutionHolder {
    let lastError: unknown
    for (const holder of entry.holders) {
      if (!this.#isHolderActive(holder, now)) continue
      try {
        if (requireAgent) holder.lease.assertAgent(entry.agent)
        else holder.lease.assert()
        return holder
      } catch (error) {
        lastError = error
      }
    }
    if (lastError !== undefined) throw lastError
    const hasNonClosed = [...entry.holders].some(holder => !holder.closed)
    throw new SessionLeaseUnavailable(hasNonClosed ? 'denied' : 'busy')
  }
  #assertOwner(): string {
    this.port.assertActive()
    this.#controller.signal.throwIfAborted()
    const owner = this.store.getPrincipal(this.#config.principal)
    const rootOwnerId = owner?.id === this.#lineage.principalRecordId
      && owner.version === this.#lineage.principalVersion
      && owner.status === 'active'
      && (owner.role === 'owner' || (owner.principal.channel === 'web' && owner.role === 'linked'))
      ? this.store.resolveCanonicalOwnerRoot(owner)
      : undefined
    if (rootOwnerId === undefined || rootOwnerId !== this.#rootOwnerId) throw new SessionLeaseUnavailable('denied')
    return rootOwnerId
  }
  #binding(sessionId: string): ConversationBinding {
    const rootOwnerId = this.#assertOwner()
    if (isInternalOrWorkerSessionId(sessionId)) throw new SessionLeaseUnavailable('denied')
    const bindings = this.store.listBindingsBySession(sessionId).filter(binding => binding.status === 'active')
    const exactWeb = bindings.find(binding =>
      binding.workspace === this.#config.workspace
      && binding.agentPreset === this.#config.preset
      && externalPrincipalId(binding.principal) === externalPrincipalId(this.#config.principal),
    )
    if (exactWeb !== undefined) return exactWeb
    const ownerBinding = bindings.find(binding => {
      if (binding.workspace !== this.#config.workspace || binding.agentPreset !== this.#config.preset) return false
      const principal = this.store.getPrincipal(binding.principal)
      return this.store.resolveCanonicalOwnerRoot(principal) === rootOwnerId
    })
    if (ownerBinding !== undefined) return ownerBinding
    throw new SessionLeaseUnavailable('denied')
  }
  #ensureWebBinding(sessionId: string): ConversationBinding {
    const existing = this.store.listBindingsBySession(sessionId).find(binding =>
      binding.status === 'active'
      && binding.workspace === this.#config.workspace
      && binding.agentPreset === this.#config.preset
      && externalPrincipalId(binding.principal) === externalPrincipalId(this.#config.principal),
    )
    if (existing !== undefined) return existing
    return this.store.createBinding({
      conversation: {
        channel: 'web',
        account: this.#config.principal.account,
        tenant: this.#config.principal.tenant,
        kind: 'dm',
        chat: sessionId,
      },
      principal: this.#config.principal,
      workspace: this.#config.workspace,
      agentPreset: this.#config.preset,
      sessionId,
      policyRef: this.port.policyRef,
    })
  }
  /** An armed active Goal is owned by the native round driver after this turn's idle edge. */
  #awaitingNativeGoal(agent: Agent): boolean {
    const goals = this.ownerCtx.get('goals' as never) as unknown as NativeGoalLookup | undefined
    if (goals === undefined) return false
    const goal = goals.get(agent)
    return goal?.phase === 'active' && goal.activation === 'armed'
      || (this.ownerCtx.get('assistantGoals' as never) as unknown as AssistantGoalsLifecycleLookup | undefined)
        ?.hasPendingExecutionSettlement?.(agent) === true
  }
  assertSession(sessionId: string): void { this.#binding(sessionId) }
  ownsSession(sessionId: string): boolean { try { this.assertSession(sessionId); return true } catch { return false } }
  notifications(sessionId: string): readonly NativeWebNotice[] {
    return this.port.notifications(this.#binding(sessionId))
  }
  acknowledgeNotices(sessionId: string, ids: readonly string[], status: NativeWebNoticeAckStatus): Readonly<{ acknowledged: number }> {
    if (status !== 'delivered' && status !== 'read') throw new Error('assistant-delivery: native notice ack status is invalid')
    if (!Array.isArray(ids) || ids.length === 0 || ids.length > 100
      || !ids.every(id => typeof id === 'string' && /^[A-Za-z0-9][A-Za-z0-9._:-]{0,255}$/u.test(id))) {
      throw new Error('assistant-delivery: native notice ack ids are invalid')
    }
    const binding = this.#binding(sessionId)
    return this.port.acknowledgeNotices(binding, Object.freeze([...new Set(ids)]), status)
  }
  get(sessionId: string): Agent | undefined {
    this.#assertOwner()
    const entry = this.#entries.get(sessionId)
    if (entry === undefined) return undefined
    this.assertSession(sessionId)
    if (entry.closing !== undefined) throw new SessionLeaseUnavailable('busy')
    this.#assertAnyActiveHolder(entry, true)
    return entry.agent
  }
  async create(options: CreateAgentOptions): Promise<AgentHandle> {
    if (this.#disposed) throw new SessionLeaseUnavailable('denied')
    const rootOwnerId = this.#assertOwner()
    const sessionId = String(options.sessionId)
    if (options.meta?.cwd !== this.#config.workspace || options.meta?.agentPreset !== this.#config.preset
      || isInternalOrWorkerSessionId(sessionId)) {
      throw new SessionLeaseUnavailable('denied')
    }
    const existingBySession = this.store.listBindingsBySession(sessionId)
    for (const existing of existingBySession) {
      if (existing.status !== 'active'
        || existing.workspace !== this.#config.workspace
        || existing.agentPreset !== this.#config.preset
        || this.store.resolveCanonicalOwnerRoot(this.store.getPrincipal(existing.principal)) !== rootOwnerId) {
        throw new SessionLeaseUnavailable('denied')
      }
    }
    const canonical = this.store.getCanonicalOwnerSession({
      rootOwnerId,
      workspace: this.#config.workspace,
      agentPreset: this.#config.preset,
    })
    if (canonical !== undefined) {
      this.#ensureWebBinding(canonical.canonicalSessionId)
      return await this.resume({ ...options, resumeSessionId: SessionId(canonical.canonicalSessionId) })
    }
    if (existingBySession.length > 0) throw new SessionLeaseUnavailable('denied')
    const conversation = { channel: 'web', account: this.#config.principal.account,
      tenant: this.#config.principal.tenant, kind: 'dm' as const, chat: sessionId }
    const deadlineAt = Date.now() + this.#config.maxExecutionMs!
    const deadlineSignal = AbortSignal.timeout(this.#config.maxExecutionMs!)
    const lease = this.leases.open({ kind: 'construction', sessionId, conversation,
      principal: this.#config.principal, workspace: this.#config.workspace, agentPreset: this.#config.preset, generation: 1 },
    AbortSignal.any([this.#controller.signal, deadlineSignal]), { promotableToCoHolder: true })
    let handle: AgentHandle | undefined
    try {
      lease.dispatch()
      handle = await this.leases.create(this.ownerCtx, { ...options, setup: this.#setup(options.setup) })
      if (!await this.ownerCtx.sessions.flush(handle.agent.session)) throw new Error('assistant-delivery: Web Session was not durable')
      this.#assertOwner()
      const created = this.store.createBinding({ conversation, principal: this.#config.principal, workspace: this.#config.workspace,
        agentPreset: this.#config.preset, sessionId, policyRef: this.port.policyRef, expectedGeneration: 1, constructionLease: lease.token })
      const canonicalRecord = this.store.ensureCanonicalOwnerSession({
        rootOwnerId,
        workspace: this.#config.workspace,
        agentPreset: this.#config.preset,
        canonicalSessionId: sessionId,
        primaryBindingId: created.id,
      })
      if (canonicalRecord.canonicalSessionId !== sessionId) {
        this.store.convergeBindingSessionId(created.id, canonicalRecord.canonicalSessionId)
        lease.cancel(); lease.close()
        await Promise.resolve(handle.dispose()).catch(() => {})
        handle = undefined
        this.port.onCanonicalSessionCreated?.(canonicalRecord.canonicalSessionId)
        return await this.resume({ ...options, resumeSessionId: SessionId(canonicalRecord.canonicalSessionId) })
      }
      if (!this.leases.promoteToCoHolders(sessionId)) throw new SessionLeaseUnavailable('denied')
      this.port.onCanonicalSessionCreated?.(canonicalRecord.canonicalSessionId)
      return await this.#track(sessionId, lease, handle, deadlineAt, deadlineSignal)
    } catch (error) {
      lease.cancel(); lease.close()
      if (handle !== undefined) void Promise.resolve(handle.dispose()).catch(() => {})
      throw error
    }
  }
  async resume(options: ResumeAgentOptions): Promise<AgentHandle> {
    if (this.#disposed) throw new SessionLeaseUnavailable('denied')
    const binding = this.#binding(String(options.resumeSessionId))
    const prev = this.#entries.get(binding.sessionId)
    if (prev?.closing !== undefined) await prev.closing.catch(() => {})
    const webBinding = this.#ensureWebBinding(binding.sessionId)
    const deadlineAt = Date.now() + this.#config.maxExecutionMs!
    const deadlineSignal = AbortSignal.timeout(this.#config.maxExecutionMs!)
    const lease = this.leases.open(
      { kind: 'bound', binding: webBinding },
      AbortSignal.any([this.#controller.signal, deadlineSignal]),
      { allowConcurrentOwner: true },
    )
    let handle: AgentHandle | undefined
    try {
      lease.dispatch()
      handle = await this.leases.resume(this.ownerCtx, { ...options, setup: this.#setup(options.setup) })
      this.#binding(webBinding.sessionId)
      return await this.#track(webBinding.sessionId, lease, handle, deadlineAt, deadlineSignal)
    } catch (error) {
      lease.cancel(); lease.close()
      if (handle !== undefined) void Promise.resolve(handle.dispose()).catch(() => {})
      throw error
    }
  }
  #setup(original: CreateAgentOptions['setup']): NonNullable<CreateAgentOptions['setup']> {
    return async (ctx, preparedAgent?: Agent) => {
      this.#assertOwner()
      const agent = preparedAgent
      if (agent === undefined || agent.session.header.cwd !== this.#config.workspace
        || agent.session.header.agentPreset !== this.#config.preset) throw new SessionLeaseUnavailable('denied')
      if (!this.#boundAgents.has(agent)) {
        this.#boundAgents.add(agent)
        ctx.effect(() => this.policy.bindInitiator(agent, 'external', externalPrincipalId(this.#config.principal)))
      }
      const prepared = await (original as CompatibleAgentSetup | undefined)?.(ctx, agent)
      return { commit: () => { this.#assertOwner(); prepared?.commit?.(); this.#assertOwner() } }
    }
  }
  async #track(id: string, lease: SessionExecutionLease, handle: AgentHandle, deadlineAt: number, deadlineSignal: AbortSignal): Promise<AgentHandle> {
    let existing = this.#entries.get(id)
    if (existing?.closing !== undefined) {
      await existing.closing.catch(() => {})
      existing = this.#entries.get(id)
    }
    if (existing !== undefined && existing.agent !== handle.agent) {
      await this.#close(id, existing).catch(() => {})
      existing = this.#entries.get(id)
    }
    const holder: ExecutionHolder = { lease, handle, deadlineAt, deadlineSignal, closed: false }
    if (existing !== undefined) {
      existing.idleTicks = 0
      existing.holders.add(holder)
      return { agent: existing.agent, dispose: () => this.#releaseHolder(id, existing, holder) }
    }
    const entry: Execution = { agent: handle.agent, holders: new Set([holder]), idleTicks: 0, completedTurnsBeforeAbort: new Set(), inputs: new Map() }
    this.#entries.set(id, entry)
    // The native header is emitted after adapter defaults resolve the actual
    // paid route. Never substitute the current UI/preset selection for it.
    entry.removeModelObservation = this.ownerCtx.on('session/event', (session, event) => {
      if (session !== entry.agent.session || event.type !== 'request/header') return
      const eventTurn = (event.data as { turn?: number }).turn
      for (const execInput of entry.inputs.values()) {
        if (execInput.settled || execInput.executionInboxId === undefined) continue
        if (eventTurn !== undefined && execInput.turn !== undefined && execInput.turn !== eventTurn) continue
        this.port.recordExecutionModelSelection(execInput.executionInboxId, event.data.header.config)
      }
    })
    return { agent: entry.agent, dispose: () => this.#releaseHolder(id, entry, holder) }
  }
  async #releaseHolder(id: string, entry: Execution, holder: ExecutionHolder): Promise<void> {
    if (holder.closed) return
    if (entry.closing !== undefined) {
      await entry.closing
      return
    }
    const now = Date.now()
    const hasOtherActiveHolder = [...entry.holders].some(
      other => other !== holder && this.#isHolderActive(other, now),
    )
    if (hasOtherActiveHolder) {
      holder.closed = true
      entry.holders.delete(holder)
      holder.lease.cancel()
      await Promise.resolve(holder.handle.dispose()).catch(() => {})
      holder.lease.close()
      return
    }
    await this.#close(id, entry)
  }
  async prompt<T>(input: { sessionId: string; requestId: string; text: string; content: readonly unknown[] },
    invoke: () => Promise<T>, signal: AbortSignal): Promise<T> {
    if (this.#disposed) throw new SessionLeaseUnavailable('denied')
    signal.throwIfAborted()
    if (!input.content.length || input.content.some((part) => {
      if (typeof part !== 'object' || part === null) return true
      const p = part as { type?: unknown; text?: unknown }
      if (p.type === 'text') return typeof p.text !== 'string'
      return p.type !== 'file' && p.type !== 'image'
    })) {
      throw new Error('assistant-delivery: native Web owner accepts text, file, or image parts only')
    }
    const hasNonTextParts = input.content.some(part => (part as { type?: unknown }).type !== 'text')
    const joinedText = input.content
      .filter((part): part is { type: 'text'; text: string } => (part as { type?: unknown }).type === 'text')
      .map(part => part.text)
      .join('')
    if (input.text !== joinedText) throw new Error('assistant-delivery: native input text does not match its content')
    const resolvedBinding = this.#binding(input.sessionId)
    const trimmedText = input.text.trimStart()
    const isPlainTextBody = !hasNonTextParts
      && !trimmedText.startsWith('>')
      && !/^<(?:untrusted|data)\b/iu.test(trimmedText)
    const parsedVeto = isPlainTextBody ? parseDeliveryCommand({ kind: 'command', text: trimmedText }) : undefined
    if (parsedVeto?.name === 'veto' && typeof this.port.executeOwnerVeto === 'function') {
      const binding = this.#ensureWebBinding(resolvedBinding.sessionId)
      const vetoEnvelope: InboundEnvelope = {
        channel: 'web',
        account: this.#config.principal.account,
        eventId: input.requestId,
        occurredAt: Date.now(),
        principal: binding.principal,
        conversation: binding.conversation,
        kind: 'command',
        text: trimmedText,
        metadata: { 'native.content.sha256': createHash('sha256').update(JSON.stringify(input.content)).digest('hex') },
      }
      const accepted = this.store.claimNativeInbox({
        envelope: vetoEnvelope,
        binding,
        ownerLineage: this.#lineage,
        ownerId: this.#ownerId,
        leaseMs: this.port.leaseMs,
      })
      if (accepted.duplicate || accepted.fencingToken === undefined) {
        throw new Error('assistant-delivery: native input already admitted; inspect its Session')
      }
      const claim = { inboxId: accepted.record.id, ownerId: this.#ownerId, fencingToken: accepted.fencingToken }
      try {
        const decision = this.policy.authorize({
          subject: { kind: 'external', id: externalPrincipalId(binding.principal) },
          action: 'ingest',
          resource: { kind: 'message', id: `inbound:web/${vetoEnvelope.account}` },
          context: { initiator: 'external' },
        }, { idempotencyKey: `message-inbound:${claim.inboxId}` })
        if (decision.effect !== 'allow') throw new SessionLeaseUnavailable('denied')
        this.#assertOwner()
        signal.throwIfAborted()
        this.store.markInboxDispatching({ ...claim, binding })
        await this.port.executeOwnerVeto(binding, vetoEnvelope, parsedVeto)
        this.store.finishInbox({ ...claim, outcome: 'processed' })
        return { accepted: true } as unknown as T
      } catch (error) {
        this.store.finishInbox({
          ...claim,
          outcome: 'dead_letter',
          failureCode: error instanceof Error ? error.message : 'native-veto-failed',
        })
        throw error
      }
    }
    const entry = this.#entries.get(input.sessionId)
    if (entry === undefined || entry.closing !== undefined) throw new SessionLeaseUnavailable('busy')
    entry.idleTicks = 0
    const now = Date.now()
    let activeHolder = this.#assertAnyActiveHolder(entry, false, now)
    const staleHolders: ExecutionHolder[] = []
    for (const holder of entry.holders) {
      if (holder !== activeHolder && !holder.closed && !this.#isHolderActive(holder, now)) {
        staleHolders.push(holder)
      }
    }
    for (const holder of staleHolders) {
      void this.#releaseHolder(input.sessionId, entry, holder)
    }
    const binding = this.#ensureWebBinding(resolvedBinding.sessionId)
    const envelope: InboundEnvelope = { channel: 'web', account: this.#config.principal.account,
      eventId: input.requestId, occurredAt: Date.now(), principal: binding.principal,
      conversation: binding.conversation, kind: 'text', text: input.text,
      metadata: { 'native.content.sha256': createHash('sha256').update(JSON.stringify(input.content)).digest('hex') } }
    const accepted = this.store.claimNativeInbox({ envelope, binding, ownerLineage: this.#lineage, ownerId: this.#ownerId, leaseMs: this.port.leaseMs })
    if (accepted.duplicate || accepted.fencingToken === undefined) throw new Error('assistant-delivery: native input already admitted; inspect its Session')
    const claim = { inboxId: accepted.record.id, ownerId: this.#ownerId, fencingToken: accepted.fencingToken }
    let acceptance: AcceptanceHandle | undefined
    let execInput: ExecutionInput | undefined
    try {
      const decision = this.policy.authorize({ subject: { kind: 'external', id: externalPrincipalId(binding.principal) },
        action: 'ingest', resource: { kind: 'message', id: `inbound:web/${envelope.account}` },
        context: { initiator: 'external' } }, { idempotencyKey: `message-inbound:${claim.inboxId}` })
      if (decision.effect !== 'allow') throw new SessionLeaseUnavailable('denied')
      acceptance = this.port.prepare(binding, envelope)
      this.#assertOwner()
      signal.throwIfAborted()
      const currentExecInput: ExecutionInput = {
        requestId: input.requestId,
        ...claim,
        envelope,
        ...(acceptance === undefined ? {} : { acceptance }),
        permit: { inserted: () => false, dispose: () => {} },
        admitting: true,
      }
      const permit = this.leases.admitNativeInput(entry.agent, { requestId: input.requestId, content: input.content,
        onClaimed: turn => {
          this.#binding(input.sessionId)
          if (currentExecInput.settled) throw new SessionLeaseUnavailable('denied')
          currentExecInput.turn = turn
          if (entry.completedTurnsBeforeAbort.has(turn)) {
            currentExecInput.completed = true
            currentExecInput.completedBeforeDisposeAbort = true
          }
          this.port.claimed(entry.agent, envelope, turn)
        } })
      currentExecInput.permit = permit
      execInput = currentExecInput
      entry.inputs.set(input.requestId, currentExecInput)
      const executionInboxId = this.port.beginExecution(binding, envelope)
      if (executionInboxId !== undefined) currentExecInput.executionInboxId = executionInboxId
      this.store.markInboxDispatching({ ...claim, binding })
      activeHolder = this.#assertAnyActiveHolder(entry)
      const result = await invoke()
      currentExecInput.admitting = false
      if (currentExecInput.settled || entry.closing !== undefined) {
        if (entry.closing !== undefined) await entry.closing
        throw new SessionLeaseUnavailable('denied')
      }
      if (!permit.inserted()) throw new Error('assistant-delivery: native prompt did not insert its exact admitted message')
      activeHolder = this.#assertAnyActiveHolder(entry, true)
      return result
    } catch (error) {
      const catchNow = Date.now()
      const hasOtherActiveHolder = [...entry.holders].some(
        holder => holder !== activeHolder && this.#isHolderActive(holder, catchNow),
      )
      const activeTimedOut = activeHolder.deadlineSignal.aborted || catchNow >= activeHolder.deadlineAt
      if (execInput !== undefined) {
        if (execInput.settled) throw error
        if (entry.closing !== undefined) {
          await entry.closing
          throw error
        }
        const nonClosedHolders = [...entry.holders].filter(holder => !holder.closed)
        const allDeadlinesExpired = nonClosedHolders.length > 0
          && nonClosedHolders.every(holder => holder.deadlineSignal.aborted || catchNow >= holder.deadlineAt)
        const timedOut = activeTimedOut || allDeadlinesExpired
        if (entry.inputs.size <= 1 && !hasOtherActiveHolder) {
          entry.terminationCause ??= timedOut ? 'execution-timeout' : 'runtime-error'
          for (const holder of entry.holders) holder.lease.cancel()
          await this.#close(input.sessionId, entry)
        } else {
          execInput.settled = true
          execInput.admitting = false
          execInput.permit.dispose()
          entry.inputs.delete(input.requestId)
          if (execInput.executionInboxId !== undefined) {
            this.port.completeExecution(execInput.executionInboxId, {
              status: 'failed',
              quiescent: false,
              termination: observeNativeTermination({
                producer: 'native-web',
                reason: undefined,
                cause: timedOut ? 'execution-timeout' : 'runtime-error',
                handleDisposed: false,
                completed: false,
              }),
            })
          }
          if (execInput.acceptance !== undefined) await this.port.complete(execInput.acceptance, { status: 'failed', quiescent: true })
          this.store.finishInbox({ ...claim, outcome: 'dead_letter', failureCode: 'native-input-rejected' })
          if (!this.#isHolderActive(activeHolder, catchNow)) {
            await this.#releaseHolder(input.sessionId, entry, activeHolder)
          }
        }
      }
      else {
        if (acceptance !== undefined) await this.port.complete(acceptance, { status: 'failed', quiescent: true })
        this.store.finishInbox({ ...claim, outcome: 'dead_letter', failureCode: 'native-input-rejected' })
      }
      throw error
    }
  }
  #close(id: string, entry: Execution): Promise<void> {
    return entry.closing ??= this.#drain(id, entry).catch(() => {
      // A Store or sink outage retains its fenced claim for recovery, never replay.
      for (const holder of entry.holders) {
        holder.closed = true
        holder.lease.cancel()
        holder.lease.close()
      }
    }).finally(() => {
      entry.removeModelObservation?.()
      entry.completedTurnsBeforeAbort.clear()
    })
  }
  #reconcileCompletedTurnsBeforeAbort(entry: Execution): void {
    for (const execInput of entry.inputs.values()) {
      if (!execInput.settled && execInput.turn !== undefined && entry.completedTurnsBeforeAbort.has(execInput.turn)) {
        execInput.completed = true
        execInput.completedBeforeDisposeAbort = true
      }
    }
  }
  hasActiveInputs(): boolean {
    return this.#hasActiveInputs()
  }
  hasPendingDrain(): boolean {
    for (const entry of this.#entries.values()) {
      if (entry.closing === undefined) return true
      for (const execInput of entry.inputs.values()) {
        if (!execInput.settled) return true
      }
    }
    return false
  }
  #entryHasActiveInputs(entry: Execution): boolean {
    if (entry.closing !== undefined) return false
    const events = entry.agent.session.snapshotEvents()
    let hasActive = false
    for (const execInput of entry.inputs.values()) {
      if (execInput.settled) continue
      if (execInput.turn !== undefined) {
        const terminal = events.findLast(event =>
          event.type === 'turn/end' && event.data.turn === execInput.turn)
        if (terminal?.type === 'turn/end') {
          execInput.completed = terminal.data.reason.kind === 'completed'
          if (execInput.completed && entry.completedTurnsBeforeAbort.has(execInput.turn)) {
            execInput.completedBeforeDisposeAbort = true
          }
          continue
        }
      }
      hasActive = true
    }
    return hasActive
  }
  #hasActiveInputs(): boolean {
    for (const entry of this.#entries.values()) {
      if (this.#entryHasActiveInputs(entry)) return true
    }
    return false
  }
  async #waitForActiveInputs(graceMs: number): Promise<void> {
    const closeCompletedEntries = (): Promise<void>[] => {
      const closing: Promise<void>[] = []
      for (const [id, entry] of this.#entries) {
        if (entry.closing !== undefined) continue
        const events = entry.agent.session.snapshotEvents()
        let allSettledOrCompleted = true
        for (const execInput of entry.inputs.values()) {
          if (execInput.settled) continue
          if (execInput.turn === undefined) {
            allSettledOrCompleted = false
            continue
          }
          const terminal = events.findLast(event =>
            event.type === 'turn/end' && event.data.turn === execInput.turn)
          if (terminal?.type === 'turn/end') {
            execInput.completed = terminal.data.reason.kind === 'completed'
            if (execInput.completed && entry.completedTurnsBeforeAbort.has(execInput.turn)) {
              execInput.completedBeforeDisposeAbort = true
            }
            if (!execInput.completed) allSettledOrCompleted = false
            continue
          }
          allSettledOrCompleted = false
        }
        if (
          allSettledOrCompleted
          && entry.agent.status === 'idle'
          && entry.agent.inbox.nextTurn.length === 0
          && entry.agent.inbox.nextStep.length === 0
          && !this.#awaitingNativeGoal(entry.agent)
        ) {
          closing.push(this.#close(id, entry))
        }
      }
      return closing
    }
    await new Promise<void>(resolve => {
      let finished = false
      let timeout: ReturnType<typeof setTimeout> | undefined
      let poll: ReturnType<typeof setInterval> | undefined
      const done = (): void => {
        if (finished) return
        finished = true
        if (timeout !== undefined) clearTimeout(timeout)
        if (poll !== undefined) clearInterval(poll)
        this.#drainListeners.delete(check)
        this.#controller.signal.removeEventListener('abort', onAbort)
        resolve()
      }
      const onAbort = (): void => done()
      const check = (): void => {
        if (this.#controller.signal.aborted) {
          done()
          return
        }
        const closing = closeCompletedEntries()
        if (!this.#hasActiveInputs()) {
          if (closing.length > 0) {
            void Promise.allSettled(closing).then(() => done())
          } else {
            done()
          }
        }
      }
      this.#controller.signal.addEventListener('abort', onAbort, { once: true })
      this.#drainListeners.add(check)
      poll = setInterval(check, 20)
      poll.unref?.()
      timeout = setTimeout(done, graceMs)
      timeout.unref?.()
      check()
    })
  }
  async #drain(id: string, entry: Execution): Promise<void> {
    // Reuse the exact deadline that fenced construction; slow create/flush
    // must not turn its earlier timeout into an apparent lease revocation.
    const now = Date.now()
    const holders = [...entry.holders]
    const nonClosedHolders = holders.filter(holder => !holder.closed)
    const hasActiveHolder = holders.some(holder => this.#isHolderActive(holder, now))
    if (nonClosedHolders.length > 0
      && nonClosedHolders.every(holder => holder.deadlineSignal.aborted || now >= holder.deadlineAt)) {
      entry.terminationCause ??= 'execution-timeout'
    }
    const events = entry.agent.session.snapshotEvents()
    for (const execInput of entry.inputs.values()) {
      if (execInput.settled || execInput.turn === undefined) continue
      const terminal = events.findLast(event =>
        event.type === 'turn/end' && event.data.turn === execInput.turn)
      if (terminal?.type === 'turn/end') {
        execInput.completed = terminal.data.reason.kind === 'completed'
        if (execInput.completed && entry.completedTurnsBeforeAbort.has(execInput.turn)) {
          execInput.completedBeforeDisposeAbort = true
        }
      }
    }
    const leaseAborted = !hasActiveHolder && holders.some(holder => holder.lease.signal.aborted)
    for (const holder of holders) {
      holder.closed = true
      holder.lease.cancel()
    }
    let timeout: ReturnType<typeof setTimeout> | undefined
    const quiescent = await Promise.race([
      Promise.all(holders.map(holder => holder.handle.dispose())).then(() => true, () => false),
      new Promise<boolean>(resolve => { timeout = setTimeout(() => resolve(false), 5_000) }),
    ])
    clearTimeout(timeout)
    for (const holder of holders) {
      holder.lease.close()
    }
    const reloadFailureCode = entry.terminationCause === 'host-disposed'
      ? (this.port.getReloadInterruptionCode?.() ?? 'service-reload-interrupted')
      : undefined
    for (const execInput of entry.inputs.values()) {
      if (execInput.settled) continue
      execInput.settled = true
      execInput.permit.dispose()
      const succeeded = execInput.completed === true && (!leaseAborted || execInput.completedBeforeDisposeAbort === true)
      const status = !quiescent ? 'unknown' : succeeded ? 'succeeded' : execInput.completed === false ? 'failed' : 'cancelled'
      const terminal = execInput.turn === undefined ? undefined : events.findLast(event =>
        event.type === 'turn/end' && event.data.turn === execInput.turn)
      if (execInput.executionInboxId !== undefined) this.port.completeExecution(execInput.executionInboxId, { status, quiescent,
        termination: observeNativeTermination({ producer: 'native-web',
          reason: terminal?.type === 'turn/end' ? terminal.data.reason : undefined,
          cause: entry.terminationCause, handleDisposed: quiescent, completed: status === 'succeeded' }),
      })
      if (execInput.acceptance !== undefined) await this.port.complete(execInput.acceptance, { status, quiescent })
      const failedReloadCode = !(succeeded && quiescent) ? reloadFailureCode : undefined
      if (failedReloadCode !== undefined) {
        const summary = summarizeTurnToolMutations(events, 0, execInput.turn)
        try {
          this.port.recordInterruptedTurnSummary?.(execInput.inboxId, failedReloadCode, summary)
        } catch {}
      }
      this.store.finishInbox({ inboxId: execInput.inboxId, ownerId: this.#ownerId, fencingToken: execInput.fencingToken,
        outcome: succeeded && quiescent ? 'processed' : 'dead_letter',
        ...(succeeded && quiescent
          ? {}
          : { failureCode: failedReloadCode ?? (quiescent ? 'native-input-failed' : 'processor-ambiguous') }) })
    }
    if (this.#entries.get(id) === entry) this.#entries.delete(id)
    if (quiescent && !this.#disposed) {
      try { this.port.onSessionClosedIdle?.(id) } catch {}
    }
  }
  async evictIdleSession(sessionId: string): Promise<boolean> {
    if (this.#disposed) return false
    const entry = this.#entries.get(sessionId)
    if (entry === undefined) return false
    if (entry.closing !== undefined) {
      await entry.closing.catch(() => {})
      return true
    }
    if (this.#entryHasActiveInputs(entry)) return false
    if (entry.agent.status !== 'idle') return false
    if (entry.agent.inbox.nextTurn.length > 0 || entry.agent.inbox.nextStep.length > 0) return false
    if (this.#awaitingNativeGoal(entry.agent)) return false
    await this.#close(sessionId, entry)
    return true
  }
  async dispose(): Promise<void> {
    return await (this.#disposing ??= this.#dispose())
  }
  async #dispose(): Promise<void> {
    if (this.#disposed) return
    this.#disposed = true
    clearInterval(this.#timer)
    const graceMs = Math.min(
      this.port.shutdownGraceMs ?? 0,
      Math.max(0, Math.floor(this.port.leaseMs / 2)),
    )
    if (graceMs > 0 && this.#hasActiveInputs()) {
      await this.#waitForActiveInputs(graceMs)
    }
    // Start closing entries whose Web inputs are already completed (e.g. when a
    // co-holder still keeps the shared Agent non-idle) before aborting
    // #controller, and preserve pre-abort completions on mixed entries.
    const closes: Promise<void>[] = []
    for (const [id, entry] of this.#entries) {
      if (entry.closing !== undefined) {
        closes.push(entry.closing)
        continue
      }
      this.#reconcileCompletedTurnsBeforeAbort(entry)
      if (!this.#entryHasActiveInputs(entry)) {
        closes.push(this.#close(id, entry))
        continue
      }
      const disposeNow = Date.now()
      const hasActiveHolder = [...entry.holders].some(holder => this.#isHolderActive(holder, disposeNow))
      if (hasActiveHolder) {
        for (const execInput of entry.inputs.values()) {
          if (!execInput.settled && execInput.completed === true) {
            execInput.completedBeforeDisposeAbort = true
          }
        }
      }
    }
    this.#controller.abort()
    try {
      const now = Date.now()
      for (const [id, entry] of this.#entries) {
        if (entry.closing !== undefined) continue
        const nonClosedHolders = [...entry.holders].filter(holder => !holder.closed)
        if (nonClosedHolders.length > 0
          && nonClosedHolders.every(holder => holder.deadlineSignal.aborted || now >= holder.deadlineAt)) {
          entry.terminationCause ??= 'execution-timeout'
        }
        entry.terminationCause ??= 'host-disposed'
        closes.push(this.#close(id, entry))
      }
      await Promise.all(closes)
    } finally { this.port.released() }
  }
}
