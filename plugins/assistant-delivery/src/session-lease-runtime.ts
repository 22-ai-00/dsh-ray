import { Context, type Fiber, type FiberState } from '@deepseek-ai/cordis'
import type { Agent, AgentHandle, AgentSetup, CreateAgentOptions, ResumeAgentOptions } from '@deepseek-ai/dsh-agent'
import type { GenerateOptions, StreamChunk, UserMessage } from '@deepseek-ai/dsh-llm'
import { createLocalSessionLeaseHolderId } from './local-lease-holder.js'
import type { SessionLease, SessionLeaseClaim, SessionLeaseTarget } from './session-lease-types.js'

// Cordis publishes this as an erased const enum. Keep the value type-checked
// against its exact member without requiring a nonexistent runtime export.
const activeFiberState: FiberState.ACTIVE = 2

// 0.1.5 supplies the unpublished Agent explicitly; 0.1.2 supplies it on Context.
export type CompatibleAgentSetup = (ctx: Context, agent?: Agent) => ReturnType<AgentSetup>

export interface SessionLeasePort {
  leaseMs: number
  /** Whether this durable Session is Delivery-owned and must have a local execution lease. */
  requiresLease(sessionId: string): boolean
  /** Whether this durable Session is currently bound as an active canonical/primary owner session. */
  isActiveOwnerSession?(sessionId: string): boolean
  /**
   * Whether the local Desktop owner console is currently mounted and explicitly
   * owns this active canonical owner Session on the Host's native SessionController
   * (without `assistant-web-owner` wrapping `agents`). Never true for headless
   * servers or non-owner/revoked/worker sessions.
   */
  isDesktopOwnerSession?(sessionId: string): boolean
  claim(target: SessionLeaseTarget, holderId: string, leaseMs: number): SessionLeaseClaim
  dispatch(lease: SessionLease): boolean
  valid(lease: SessionLease): boolean
  renew(lease: SessionLease, leaseMs: number): boolean
  finish(lease: SessionLease, input: { quiescent: boolean }): boolean
  warn?(message: string): void
  serviceFiber?: Fiber
  hasActiveInboundDrain?(): boolean
  onInboundDisposeDrain?(): Promise<void>
  hasActiveNativeDrain?(): boolean
  onNativeDisposeDrain?(): Promise<void>
}
export class SessionLeaseUnavailable extends Error {
  constructor(readonly kind: 'busy' | 'unknown' | 'denied') {
    super(`assistant-delivery: session execution ${kind}`)
  }
}

const RESERVED_NON_NATIVE_INPUT_SOURCES = new Set([
  'delivery',
  'assistant-delivery',
  'goal',
  'assistant-goals',
  'subagent',
  'agent-message',
  'subagent-settled',
  'memory',
  'personal-memory',
  'ray-episodic',
  'ray-status-meter',
  'ray-worker',
  'ray-worker-handback',
  'ray-dreaming',
  'assistant-dreaming',
  'assistant-proactive',
  'assistant-growth-driver',
  'assistant-automations',
  'assistant-memory-learning',
  'assistant-verifier',
  'assistant-evaluation',
  'assistant-policy',
  'assistant-evolution',
  'system',
  'runtime-context',
  'model-selection',
  'skill-catalog',
  'skill-invocation',
  'compact-checkpoint',
  'ptc-mode',
  'user-approval',
  'retry',
])

interface NativeInputPermit {
  requestId: string
  content: string
  message: UserMessage | undefined
  claimed: boolean
  onClaimed(turn: number): void
}

interface SharedAgentEntry {
  readonly sessionId: string
  readonly root: SessionExecutionLease
  refs: number
  disposed: boolean
  agentCtx?: Context
  handle?: AgentHandle
  disposeScope?: (() => Promise<void>) | undefined
  drainPromise?: Promise<void> | undefined
  constructing?: Promise<void> | undefined
}

/** One process-local owner of a durable token. Unknown is never a takeover grant. */
export class SessionExecutionLease {
  readonly controller = new AbortController()
  readonly agents = new Map<Agent, boolean>()
  readonly #coHolders = new Set<SessionExecutionLease>()
  #allowsCoHolders: boolean
  #closed = false
  #released = false
  #dispatched = false
  #pending = 0
  #unobservedCleanup = false
  #timer: ReturnType<typeof setInterval> | undefined
  #removeAbort: () => void
  #removeRootAbort: (() => void) | undefined
  constructor(readonly token: SessionLease, private readonly port: SessionLeasePort,
    outer: AbortSignal, private readonly released: () => void,
    allowsCoHolders = false, private readonly root?: SessionExecutionLease,
    readonly promotableToCoHolder = false) {
    this.#allowsCoHolders = allowsCoHolders
    if (root !== undefined) {
      const abortOuter = () => this.cancel(outer.reason)
      outer.addEventListener('abort', abortOuter, { once: true })
      this.#removeAbort = () => outer.removeEventListener('abort', abortOuter)
      const abortRoot = () => { if (!this.signal.aborted) this.controller.abort(root.signal.reason) }
      root.signal.addEventListener('abort', abortRoot, { once: true })
      this.#removeRootAbort = () => root.signal.removeEventListener('abort', abortRoot)
      if (root.signal.aborted) abortRoot()
      if (outer.aborted) abortOuter()
      return
    }
    const abort = () => this.cancel(outer.reason)
    outer.addEventListener('abort', abort, { once: true })
    this.#removeAbort = () => outer.removeEventListener('abort', abort)
    const heartbeatIntervalMs = Math.max(1, Math.floor(port.leaseMs / 3))
    let lastHeartbeatAt = Date.now()
    this.#timer = setInterval(() => {
      const now = Date.now()
      const elapsed = now - lastHeartbeatAt
      lastHeartbeatAt = now
      if (elapsed >= Math.max(5_000, heartbeatIntervalMs * 2)) {
        port.warn?.(
          `assistant-delivery: session lease heartbeat experienced severe lag (${elapsed}ms vs ${heartbeatIntervalMs}ms interval; session=${token.sessionId}, holder=${token.holderId}, fence=${token.fencingToken})`,
        )
      }
      try {
        if (port.renew(token, port.leaseMs)) return
        port.warn?.(
          `assistant-delivery: session lease heartbeat renewal returned false (session=${token.sessionId}, holder=${token.holderId}, fence=${token.fencingToken}); cancelling active session`,
        )
      } catch (error) {
        port.warn?.(
          `assistant-delivery: session lease heartbeat renewal threw (session=${token.sessionId}, holder=${token.holderId}, fence=${token.fencingToken}): ${String(error)}`,
        )
      }
      this.cancel()
    }, heartbeatIntervalMs)
    this.#timer.unref?.()
    if (outer.aborted) abort()
  }
  get signal(): AbortSignal { return this.controller.signal }
  get allowsCoHolders(): boolean { return this.#allowsCoHolders }
  renewNow(): boolean {
    if (this.root !== undefined) return this.root.renewNow()
    if (this.#closed || this.#released || this.signal.aborted) return false
    try {
      if (this.port.renew(this.token, this.port.leaseMs)) return true
      this.port.warn?.(
        `assistant-delivery: session lease proactive renewal returned false (session=${this.token.sessionId}, holder=${this.token.holderId}, fence=${this.token.fencingToken}); cancelling active session`,
      )
    } catch (error) {
      this.port.warn?.(
        `assistant-delivery: session lease proactive renewal threw (session=${this.token.sessionId}, holder=${this.token.holderId}, fence=${this.token.fencingToken}): ${String(error)}`,
      )
    }
    this.cancel()
    return false
  }
  promoteToCoHolders(): void {
    if (this.root !== undefined) {
      this.root.promoteToCoHolders()
      return
    }
    if (this.promotableToCoHolder && !this.#closed && !this.#released && !this.signal.aborted) {
      this.#allowsCoHolders = true
    }
  }
  canAddCoHolder(): boolean {
    if (this.root !== undefined) return this.root.canAddCoHolder()
    return this.#allowsCoHolders && !this.#closed && !this.#released && !this.signal.aborted
  }
  addCoHolder(outer: AbortSignal, initialConstruction = false): SessionExecutionLease {
    if (this.root !== undefined) return this.root.addCoHolder(outer, initialConstruction)
    if (initialConstruction) {
      if (!this.promotableToCoHolder || this.#closed || this.#released || this.signal.aborted) {
        throw new SessionLeaseUnavailable('denied')
      }
    } else if (!this.canAddCoHolder()) {
      throw new SessionLeaseUnavailable('denied')
    }
    const holder = new SessionExecutionLease(this.token, this.port, outer, () => {}, true, this)
    this.#coHolders.add(holder)
    return holder
  }
  #activeCoHolderCount(): number {
    let count = 0
    for (const holder of this.#coHolders) if (!holder.#closed && !holder.signal.aborted) count += 1
    return count
  }
  assert(): void {
    if (this.root !== undefined) {
      if (this.#closed || this.signal.aborted) throw new SessionLeaseUnavailable('denied')
      this.root.assert()
      return
    }
    if (this.#closed || this.#released || this.signal.aborted) throw new SessionLeaseUnavailable('denied')
    try {
      if (this.port.valid(this.token)) return
      this.port.warn?.(
        `assistant-delivery: session lease validation returned false (session=${this.token.sessionId}, holder=${this.token.holderId}, fence=${this.token.fencingToken}); cancelling active session`,
      )
    } catch (error) {
      this.port.warn?.(
        `assistant-delivery: session lease validation threw (session=${this.token.sessionId}, holder=${this.token.holderId}, fence=${this.token.fencingToken}): ${String(error)}`,
      )
    }
    this.cancel()
    throw new SessionLeaseUnavailable('denied')
  }
  assertAgent(agent: Agent): void {
    if (this.root !== undefined) {
      this.assert()
      this.root.assertAgent(agent)
      return
    }
    this.assert()
    if (this.agents.get(agent) !== false) throw new SessionLeaseUnavailable('denied')
  }
  dispatch(): void {
    if (this.root !== undefined) {
      this.assert()
      if (!this.root.#dispatched) this.root.dispatch()
      return
    }
    this.assert()
    if (this.#dispatched) return
    if (!this.port.dispatch(this.token)) { this.cancel(); throw new SessionLeaseUnavailable('denied') }
    this.#dispatched = true
  }
  attach(agent: Agent): void {
    if (this.root !== undefined) {
      this.assert()
      this.root.attach(agent)
      return
    }
    this.assert()
    this.agents.set(agent, false)
  }
  disposed(agent: Agent): void {
    if (this.root !== undefined) {
      this.root.disposed(agent)
      return
    }
    if (this.agents.has(agent)) this.agents.set(agent, true)
    this.#settle()
  }
  enter(): () => void {
    if (this.root !== undefined) {
      this.assert()
      return this.root.enter()
    }
    this.assert()
    this.#pending += 1
    let done = false
    return () => { if (done) return; done = true; this.#pending -= 1; this.#settle() }
  }
  cancel(reason: unknown = new SessionLeaseUnavailable('denied')): void {
    if (this.root !== undefined) {
      if (!this.signal.aborted) this.controller.abort(reason)
      if (this.root.#activeCoHolderCount() === 0) this.root.cancel(reason)
      return
    }
    if (!this.signal.aborted) this.controller.abort(reason)
    for (const holder of this.#coHolders) {
      if (!holder.signal.aborted) holder.controller.abort(reason)
    }
    for (const [agent, disposed] of this.agents) if (!disposed) {
      try { agent.cancel({ kind: 'hook', reason: 'assistant-delivery-session-lease-lost' }) } catch {}
    }
  }
  close(): void {
    if (this.root !== undefined) {
      if (this.#closed) return
      this.#closed = true
      this.#removeAbort()
      this.#removeRootAbort?.()
      this.root.#coHolders.delete(this)
      if (this.root.#coHolders.size === 0) this.root.close()
      return
    }
    if (this.#closed) return
    this.#closed = true
    if (this.#timer !== undefined) clearInterval(this.#timer)
    this.#removeAbort()
    this.#settle()
  }
  /** A rejected cold resume can leave an unobservable, abort-raced load behind. */
  abandonConstruction(): void {
    if (this.root !== undefined) {
      const hasOtherActiveCoHolder = [...this.root.#coHolders].some(
        holder => holder !== this && !holder.#closed && !holder.signal.aborted,
      )
      if (!hasOtherActiveCoHolder) this.root.abandonConstruction()
      else { this.cancel(); this.close() }
      return
    }
    this.#unobservedCleanup = true
    this.cancel()
    this.close()
  }
  #settle(): void {
    if (!this.#closed || this.#released) return
    const quiescent = !this.#unobservedCleanup && this.#pending === 0 && [...this.agents.values()].every(Boolean)
    try {
      if (this.port.finish(this.token, { quiescent }) && quiescent) {
        this.#released = true
        this.released()
      }
    } catch { /* Store outage keeps the durable dispatched/unknown fence occupied. */ }
  }
}

/** Shared by bound foreground work and unbound Session construction; wake must use this same port. */
export class DeliverySessionLeases {
  readonly #active = new Map<string, SessionExecutionLease>()
  readonly #sharedHandles = new Map<string, SharedAgentEntry>()
  readonly #drainingHandles = new Map<string, Promise<void>>()
  readonly #pendingDrains = new Set<Promise<void>>()
  readonly #agents = new WeakMap<Agent, SessionExecutionLease>()
  readonly #nativeInputs = new WeakMap<Agent, Set<NativeInputPermit>>()
  #factoryGeneration = 0
  #live = true
  #teardownFinished = false
  #teardownPromise: Promise<void> | undefined
  constructor(private readonly ctx: Context, private readonly port: SessionLeasePort) {
    // Cordis synchronously notifies availability transitions and replacement.
    // A new live provider must not make an old factory's abort look settled.
    ctx.on('internal/service', name => {
      if (name === 'agentLoop') this.#factoryGeneration += 1
    })
    const nativeInput = (agent: Agent, message: UserMessage, turn?: number): void => {
      const source = message.source as { kind?: string; rpcId?: string } | undefined
      const permits = this.#nativeInputs.get(agent)
      const lease = this.#agents.get(agent)
      if (source !== undefined && source.kind !== 'user') {
        if (RESERVED_NON_NATIVE_INPUT_SOURCES.has(String(source.kind ?? ''))) return
        if (permits === undefined || permits.size === 0) return
        const serialized = JSON.stringify(message.content)
        try {
          lease?.assertAgent(agent)
          for (const permit of permits) {
            if (permit.content !== serialized) continue
            if (turn === undefined && permit.message === undefined) { permit.message = message; return }
            if (turn !== undefined && permit.message === message && !permit.claimed) {
              permit.claimed = true
              permit.onClaimed(turn)
              return
            }
          }
        } catch {
          lease?.cancel()
        }
        return
      }
      if (source?.kind === 'user' && this.#isDesktopOwnerAgent(agent)) {
        // Desktop owner-console shares the live canonical owner Agent with
        // Delivery co-holders without wrapping SessionController via NativeWebOwner.
        // Do not cancel an active Delivery co-holder lease when the owner sends a
        // message from Desktop.
        return
      }
      try {
        lease?.assertAgent(agent)
        if (permits !== undefined && source?.kind === 'user' && typeof source.rpcId === 'string') {
          const serialized = JSON.stringify(message.content)
          for (const permit of permits) {
            if (source.rpcId === permit.requestId && serialized === permit.content) {
              if (turn === undefined && permit.message === undefined) { permit.message = message; return }
              if (turn !== undefined && permit.message === message && !permit.claimed) {
                permit.claimed = true
                permit.onClaimed(turn)
                return
              }
            }
          }
        }
      } catch { /* A stale or invalid exact admission cancels the whole lane. */ }
      lease?.cancel()
    }
    ctx.on('agent/inbox/inserted', ({ agent, message }) => nativeInput(agent, message), { prepend: true })
    ctx.on('agent/inbox/claimed', ({ agent, message, turn }) => nativeInput(agent, message, turn), { prepend: true })
    ctx.on('agent/request', async ({ agent }, next) => {
      this.#assertAgent(agent)
      const result = await next()
      this.#assertAgent(agent)
      return result
    }, { prepend: true })
    ctx.on('tools/pre-execute', async ({ agent }, next) => {
      this.#assertAgent(agent)
      const result = await next()
      this.#assertAgent(agent)
      return result
    }, { prepend: true })
    ctx.on('tools/execute', async ({ agent }, next) => {
      const lease = this.#assertAgent(agent)
      const done = lease?.enter()
      try {
        const result = await next()
        this.#assertAgent(agent)
        return result
      } finally { done?.() }
    }, { prepend: true })
    ctx.inject(['tools'], runtime => runtime.tools.guard(({ agent }) => {
      try { this.#assertAgent(agent); return undefined }
      catch { return 'assistant-delivery: session lease no longer authorizes this tool' }
    }))
    ctx.on('llm/stream', this.#stream.bind(this), { prepend: true })
    ctx.effect(() => () => {
      this.#live = false
      const drainInbound = this.port.hasActiveInboundDrain?.() === true && this.port.onInboundDisposeDrain !== undefined
      const drainNative = this.port.hasActiveNativeDrain?.() === true && this.port.onNativeDisposeDrain !== undefined
      if (!drainInbound && !drainNative) {
        for (const lease of this.#active.values()) { lease.cancel(); lease.close() }
        return
      }
      const teardown = (this.#teardownPromise ??= Promise.all([
        drainInbound ? this.port.onInboundDisposeDrain!().catch(() => {}) : undefined,
        drainNative ? this.port.onNativeDisposeDrain!().catch(() => {}) : undefined,
      ]).then(() => {
        for (const lease of this.#active.values()) { lease.cancel(); lease.close() }
      }))
      return teardown
    }, 'assistant-delivery.session-leases')
  }

  #waitOwnerDrain(owner: Context): Promise<void> | undefined {
    if (owner === this.ctx) {
      if (this.port.hasActiveInboundDrain?.() === true && this.port.onInboundDisposeDrain !== undefined) {
        return this.port.onInboundDisposeDrain().catch(() => {})
      }
      return undefined
    }
    if (this.port.hasActiveNativeDrain?.() === true && this.port.onNativeDisposeDrain !== undefined) {
      return this.port.onNativeDisposeDrain().catch(() => {})
    }
    return undefined
  }

  beginShutdown(): void {
    this.#live = false
  }

  #trackDrain(drainPromise: Promise<void>): Promise<void> {
    const tracked = drainPromise.catch(() => {}).finally(() => {
      this.#pendingDrains.delete(tracked)
    })
    this.#pendingDrains.add(tracked)
    return drainPromise
  }

  async finishTeardown(): Promise<void> {
    this.#live = false
    this.#teardownFinished = true
    if (this.#teardownPromise !== undefined) {
      await this.#teardownPromise
    }
    for (const lease of this.#active.values()) {
      lease.cancel()
      lease.close()
    }
    if (this.#pendingDrains.size > 0) {
      let timeout: ReturnType<typeof setTimeout> | undefined
      try {
        await Promise.race([
          Promise.allSettled(this.#pendingDrains),
          new Promise<void>(resolve => {
            timeout = setTimeout(resolve, 1_500)
            timeout.unref?.()
          }),
        ])
      } finally {
        if (timeout !== undefined) clearTimeout(timeout)
      }
    }
  }
  /** Host-only, one occurrence per permit: a client source tag alone never grants owner authority. */
  admitNativeInput(agent: Agent, input: { requestId: string; content: readonly unknown[]; onClaimed(turn: number): void }):
    { inserted(): boolean; dispose(): void } {
    const lease = this.#agents.get(agent)
    if (lease === undefined) throw new SessionLeaseUnavailable('denied')
    lease.assertAgent(agent)
    const sessionId = String(agent.session.id)
    let permits = this.#nativeInputs.get(agent)
    if (permits !== undefined && permits.size > 0) {
      if (this.port.isActiveOwnerSession?.(sessionId) !== true) throw new SessionLeaseUnavailable('denied')
      for (const existing of permits) {
        if (existing.requestId === input.requestId) throw new SessionLeaseUnavailable('denied')
      }
    }
    if (permits === undefined) {
      permits = new Set()
      this.#nativeInputs.set(agent, permits)
    }
    const permit: NativeInputPermit = {
      requestId: input.requestId,
      content: JSON.stringify(input.content),
      claimed: false,
      onClaimed: input.onClaimed,
      message: undefined,
    }
    permits.add(permit)
    return {
      inserted: () => permit.message !== undefined,
      dispose: () => {
        const current = this.#nativeInputs.get(agent)
        if (current === undefined) return
        current.delete(permit)
        if (current.size === 0) this.#nativeInputs.delete(agent)
      },
    }
  }

  get leaseMs(): number { return this.port.leaseMs }

  /** Proactively renew all active root session leases (e.g. in lockstep with coordinator tick). */
  renewActive(): void {
    for (const lease of Array.from(this.#active.values())) {
      lease.renewNow()
    }
  }

  async waitForDrain(sessionId: string): Promise<void> {
    const draining = this.#drainingHandles.get(sessionId)
    if (draining !== undefined) await draining.catch(() => {})
  }

  hasActiveHolder(sessionId: string): boolean {
    return this.#active.has(sessionId)
      || this.#sharedHandles.has(sessionId)
      || this.#drainingHandles.has(sessionId)
  }

  #resolveAgentOwnerScopeHost(owner: Context): Context | undefined {
    let host: Context | undefined = owner
    while (
      host !== undefined
      && host.fiber !== undefined
      && host.fiber.uid !== 0
      && (
        host.fiber === owner.fiber
        || host.fiber === this.ctx.fiber
        || host.fiber === this.port.serviceFiber
        || host.fiber.uid === null
        || host.fiber.state !== activeFiberState
      )
    ) {
      const parent = host.fiber.parent as Context | undefined
      if (parent === undefined || parent === host) break
      host = parent
    }
    if (
      host === undefined
      || host === owner
      || host.fiber === undefined
      || host.fiber.uid === null
      || host.fiber.state !== activeFiberState
    ) return undefined
    const hostIsolate = (host as unknown as Record<symbol, Record<string, symbol> | undefined>)[Context.isolate]
    const ownerIsolate = (owner as unknown as Record<symbol, Record<string, symbol> | undefined>)[Context.isolate]
    if (hostIsolate === undefined || ownerIsolate === undefined) return undefined
    if (hostIsolate['agents'] !== ownerIsolate['agents'] || hostIsolate['sessions'] !== ownerIsolate['sessions']) {
      return undefined
    }
    return host
  }

  #rawAgents(): Context['agents'] | undefined {
    const rawAgents = (this.ctx.agents as unknown as Record<symbol, unknown> | undefined)?.[Symbol.for('cordis.original')] as Context['agents'] | undefined
    return rawAgents ?? this.ctx.agents
  }

  #traceAgentsFor(agentOwner: Context): Context['agents'] {
    return agentOwner.reflect.trace(this.#rawAgents()!)
  }

  #isDesktopOwnerSession(sessionId: string): boolean {
    try {
      return this.port.isActiveOwnerSession?.(sessionId) === true
        && this.port.isDesktopOwnerSession?.(sessionId) === true
    } catch {
      return false
    }
  }

  #isDesktopOwnerAgent(agent: Agent): boolean {
    const header = (agent.session as { header?: { origin?: unknown; delegationDepth?: unknown } } | undefined)?.header
    if (header?.origin === 'subagent') return false
    if (header?.delegationDepth !== undefined && header.delegationDepth !== 0) return false
    return this.#isDesktopOwnerSession(String(agent.session.id))
  }

  /**
   * Use the host's one factory and the caller's ownership scope. These methods
   * only consume an already admitted lease; they do not authorize Web input.
   */
  create(owner: Context, options: CreateAgentOptions,
    internalOptions?: { allowDuringDrain?: boolean }): Promise<AgentHandle> {
    return this.#construct(owner, 'create', String(options.sessionId), options, (agentOwner, setup, signal) =>
      this.#traceAgentsFor(agentOwner).create({ ...options, setup, signal }), internalOptions)
  }
  resume(owner: Context, options: ResumeAgentOptions,
    internalOptions?: { allowDuringDrain?: boolean }): Promise<AgentHandle> {
    return this.#construct(owner, 'resume', String(options.resumeSessionId), options, (agentOwner, setup, signal) =>
      this.#traceAgentsFor(agentOwner).resume({ ...options, setup, signal }), internalOptions)
  }

  #wrapSharedHandle(owner: Context, root: SessionExecutionLease, shared: SharedAgentEntry): AgentHandle {
    const drain = (): Promise<void> => {
      if (shared.drainPromise !== undefined) return shared.drainPromise
      shared.drainPromise = this.#trackDrain(
        Promise.resolve()
          .then(() => shared.handle!.dispose())
          .then(() => root.disposed(shared.handle!.agent))
          .finally(() => shared.disposeScope?.()),
      )
      return shared.drainPromise
    }
    let released = false
    let detached = false
    const releaseCoHolder = async (): Promise<void> => {
      if (released) return
      released = true
      shared.refs -= 1
      if (shared.refs > 0) return
      shared.disposed = true
      if (this.#sharedHandles.get(shared.sessionId) === shared) this.#sharedHandles.delete(shared.sessionId)
      const draining = drain().finally(() => {
        if (this.#drainingHandles.get(shared.sessionId) === draining) this.#drainingHandles.delete(shared.sessionId)
      })
      this.#drainingHandles.set(shared.sessionId, draining)
      await draining
    }
    const detachOwner = owner.effect(() => async () => {
      if (detached) return
      detached = true
      const ownerDrain = this.#waitOwnerDrain(owner)
      if (ownerDrain !== undefined) await ownerDrain
      if (!released && shared.refs <= 1 && !shared.disposed) {
        root.cancel()
      }
      await releaseCoHolder()
      if (shared.refs <= 0) {
        root.close()
      }
    }, 'assistant-delivery.owned-agent')
    return {
      agent: shared.handle!.agent,
      dispose: async () => {
        await releaseCoHolder()
        if (!detached) { detached = true; await detachOwner() }
      },
    }
  }

  async #construct(owner: Context, kind: 'create' | 'resume', sessionId: string, options: { setup?: AgentSetup; signal?: AbortSignal },
    factory: (agentOwner: Context, setup: AgentSetup, signal: AbortSignal) => Promise<AgentHandle>,
    internalOptions?: { allowDuringDrain?: boolean }): Promise<AgentHandle> {
    const lease = this.#active.get(sessionId)
    if (lease === undefined) throw new SessionLeaseUnavailable('denied')
    if (kind === 'resume' && lease.allowsCoHolders) {
      while (true) {
        const draining = this.#drainingHandles.get(sessionId)
        if (draining !== undefined) {
          await draining.catch(() => {})
          continue
        }
        const existing = this.#sharedHandles.get(sessionId)
        if (existing === undefined || existing.root !== lease || existing.disposed) break
        if (existing.constructing !== undefined) {
          await existing.constructing.catch(() => {})
          continue
        }
        if (existing.handle !== undefined && existing.agentCtx !== undefined) {
          lease.assert()
          options.signal?.throwIfAborted()
          const finishJoin = lease.enter()
          existing.refs += 1
          try {
            const setup = await (options.setup as CompatibleAgentSetup | undefined)?.(existing.agentCtx, existing.handle.agent)
            lease.assertAgent(existing.handle.agent)
            setup?.commit?.()
            lease.assertAgent(existing.handle.agent)
            return this.#wrapSharedHandle(owner, lease, existing)
          } catch (error) {
            existing.refs -= 1
            if (existing.refs <= 0 && !existing.disposed) {
              existing.disposed = true
              if (this.#sharedHandles.get(sessionId) === existing) this.#sharedHandles.delete(sessionId)
              const draining = (existing.drainPromise ??= this.#trackDrain(
                Promise.resolve()
                  .then(() => existing.handle!.dispose())
                  .then(() => existing.root.disposed(existing.handle!.agent))
                  .finally(() => existing.disposeScope?.()),
              )).finally(() => {
                if (this.#drainingHandles.get(sessionId) === draining) this.#drainingHandles.delete(sessionId)
              })
              this.#drainingHandles.set(sessionId, draining)
              await draining.catch(() => {})
            }
            throw error
          } finally {
            finishJoin()
          }
        }
        break
      }
      // Desktop owner-console may already have promoted this active canonical owner
      // Session onto the Host's native `agents` registry via SessionController.
      // Adopt that existing live Agent for Delivery's co-holder turn instead of
      // calling `agents.resume()` again (which fails with "agent is already registered"
      // or SessionAlreadyOwnedError on `session.lock`). Never dispose the Host's
      // native Agent when this co-holder finishes.
      if (this.#isDesktopOwnerSession(sessionId)) {
        const rawAgents = this.#rawAgents()
        const existingAgent = rawAgents?.get?.(sessionId as never)
        if (existingAgent !== undefined
          && String(existingAgent.session.id) === sessionId
          && this.#isDesktopOwnerAgent(existingAgent)) {
          lease.assert()
          options.signal?.throwIfAborted()
          const finishJoin = lease.enter()
          let resolveAdopted!: () => void
          const constructingAdopted = new Promise<void>(r => { resolveAdopted = r })
          const adopted: SharedAgentEntry = {
            sessionId,
            root: lease,
            refs: 1,
            disposed: false,
            agentCtx: existingAgent.ctx,
            constructing: constructingAdopted,
            handle: {
              agent: existingAgent,
              dispose: async () => {
                if (this.#agents.get(existingAgent) === lease) {
                  this.#agents.delete(existingAgent)
                }
              },
            },
          }
          this.#sharedHandles.set(sessionId, adopted)
          lease.attach(existingAgent)
          this.#agents.set(existingAgent, lease)
          try {
            const setup = await (options.setup as CompatibleAgentSetup | undefined)?.(existingAgent.ctx, existingAgent)
            lease.assertAgent(existingAgent)
            setup?.commit?.()
            lease.assertAgent(existingAgent)
            adopted.constructing = undefined
            resolveAdopted()
            return this.#wrapSharedHandle(owner, lease, adopted)
          } catch (error) {
            adopted.disposed = true
            adopted.constructing = undefined
            if (this.#sharedHandles.get(sessionId) === adopted) this.#sharedHandles.delete(sessionId)
            lease.disposed(existingAgent)
            if (this.#agents.get(existingAgent) === lease) {
              this.#agents.delete(existingAgent)
            }
            resolveAdopted()
            throw error
          } finally {
            finishJoin()
          }
        }
      }
    }
    lease.assert()
    options.signal?.throwIfAborted()
    const scopeHost = this.#resolveAgentOwnerScopeHost(owner)
    const ownerUnloading = owner.fiber !== undefined && (owner.fiber.uid === null || owner.fiber.state !== activeFiberState)
    const effectOwner = internalOptions?.allowDuringDrain === true && ownerUnloading && scopeHost !== undefined
      ? scopeHost
      : owner
    const ownerAbort = new AbortController()
    let constructing = true
    const unwatchOwner = effectOwner.effect(() => () => {
      if (constructing) ownerAbort.abort(new SessionLeaseUnavailable('denied'))
    }, 'assistant-delivery.agent-construction')
    const signal = (lease.allowsCoHolders || lease.promotableToCoHolder)
      ? AbortSignal.any([lease.signal, ownerAbort.signal])
      : AbortSignal.any([lease.signal, ownerAbort.signal, ...(options.signal === undefined ? [] : [options.signal])])
    const factoryGeneration = this.#factoryGeneration
    const nativeFactory = this.ctx.get('agentLoop' as never) !== undefined
    // A cold persistence load may not have produced an Agent yet. It still
    // occupies the lease until the factory settles and native rollback drains.
    let finishConstruction: (() => void) | undefined
    let prepared: Agent | undefined
    let preparedCtx: Context | undefined
    let native: AgentHandle | undefined
    let sharedEntry: SharedAgentEntry | undefined
    let resolveSharedConstruction: (() => void) | undefined
    let disposeScope: (() => Promise<void>) | undefined
    let agentOwner = owner
    if ((kind === 'resume' && lease.allowsCoHolders) || (kind === 'create' && lease.promotableToCoHolder)) {
      let resolve!: () => void
      const constructingPromise = new Promise<void>(r => { resolve = r })
      resolveSharedConstruction = resolve
      sharedEntry = { sessionId, root: lease, refs: 1, disposed: false, constructing: constructingPromise }
      this.#sharedHandles.set(sessionId, sharedEntry)
    }
    try {
      finishConstruction = lease.enter()
      if (scopeHost !== undefined) {
        let scopedCtx: Context | undefined
        const entryKey = Symbol.for('cordis.entry')
        const pluginHost = (scopeHost as unknown as Record<symbol, unknown>)[entryKey] !== undefined
          ? scopeHost.extend({ [entryKey]: undefined } as Record<PropertyKey, unknown>)
          : scopeHost
        const scopeFiber = pluginHost.plugin({
          name: 'assistant-delivery-agent-lease-scope',
          apply: ctx => { scopedCtx = ctx },
        })
        disposeScope = async () => {
          if (scopeFiber.uid !== null) await Promise.resolve(scopeFiber.dispose()).catch(() => {})
        }
        await scopeFiber
        if (ownerAbort.signal.aborted) throw ownerAbort.signal.reason
        if (scopedCtx === undefined || scopedCtx.fiber.uid === null || scopedCtx.fiber.state !== activeFiberState) {
          throw new SessionLeaseUnavailable('denied')
        }
        agentOwner = scopedCtx
        if (sharedEntry !== undefined) sharedEntry.disposeScope = disposeScope
      }
      native = await factory(agentOwner, async (agentCtx, preparedAgent?: Agent) => {
        const agent = preparedAgent
        if (agent === undefined || String(agent.session.id) !== sessionId) throw new SessionLeaseUnavailable('denied')
        lease.attach(agent)
        this.#agents.set(agent, lease)
        prepared = agent
        preparedCtx = agentCtx
        const setup = await (options.setup as CompatibleAgentSetup | undefined)?.(agentCtx, agent)
        lease.assertAgent(agent)
        // Preserve the native setup commit and revalidate at publication, not
        // just before the last async setup operation returns.
        return { commit: () => {
          lease.assertAgent(agent)
          setup?.commit()
          lease.assertAgent(agent)
        } }
      }, signal)
      if (native.agent !== prepared) throw new SessionLeaseUnavailable('denied')
      lease.assertAgent(native.agent)
      const handle = native
      if (sharedEntry !== undefined && preparedCtx !== undefined) {
        sharedEntry.handle = handle
        sharedEntry.agentCtx = preparedCtx
        sharedEntry.constructing = undefined
        resolveSharedConstruction?.()
        return this.#wrapSharedHandle(owner, lease, sharedEntry)
      }
      let disposal: Promise<void> | undefined
      const drain = (): Promise<void> => disposal ??= this.#trackDrain(
        Promise.resolve().then(() => handle.dispose())
          .then(() => lease.disposed(handle.agent))
          .finally(() => disposeScope?.()),
      )
      let detached = false
      // Controller consumers may retain only the Agent. The owner's fiber
      // must still await the native memoized disposer, not merely observe an
      // idle status or a registry notification. This also covers concurrent
      // teardown by the upstream factory's own owner effect.
      const detachOwner = effectOwner.effect(() => async () => {
        if (detached) return
        detached = true
        const ownerDrain = this.#waitOwnerDrain(owner)
        if (ownerDrain !== undefined) await ownerDrain
        lease.cancel()
        lease.close()
        await drain()
      }, 'assistant-delivery.owned-agent')
      return { agent: handle.agent, dispose: async () => {
        await drain()
        if (!detached) { detached = true; await detachOwner() }
      } }
    } catch (error) {
      if (sharedEntry !== undefined) {
        sharedEntry.disposed = true
        sharedEntry.constructing = undefined
        if (this.#sharedHandles.get(sessionId) === sharedEntry) this.#sharedHandles.delete(sessionId)
        resolveSharedConstruction?.()
      }
      // rc.1 races prepare against caller, owner and factory cancellation.
      // Only an unchanged live native factory + live owner + non-aborted
      // caller rules out all three abort branches. Otherwise the rejected
      // public Promise says nothing about late preparation cleanup. Error
      // names/text are deliberately not a settlement or release capability.
      const loadSettled = nativeFactory && this.#live && !signal.aborted
        && owner.fiber.state === activeFiberState
        && factoryGeneration === this.#factoryGeneration
        && this.ctx.get('agentLoop' as never) !== undefined
      if (kind === 'resume' && prepared === undefined && !loadSettled) lease.abandonConstruction()
      // Once setup has received an Agent, rc.1 awaits its native rollback.
      // Unpublished setup has no agent/disposed event: remember its exact
      // object rather than marking every Agent with the same Session disposed.
      if (native !== undefined) await native.dispose()
      if (prepared !== undefined) lease.disposed(prepared)
      await disposeScope?.()
      throw error
    } finally {
      constructing = false
      try { await unwatchOwner() } finally { finishConstruction?.() }
    }
  }
  open(target: SessionLeaseTarget, signal: AbortSignal,
    options?: { allowConcurrentOwner?: boolean; promotableToCoHolder?: boolean; allowDuringDrain?: boolean }): SessionExecutionLease {
    const allowDrainConstruction = options?.allowDuringDrain === true
      && target.kind === 'construction'
      && !this.#teardownFinished
    if (!this.#live && !allowDrainConstruction) throw new SessionLeaseUnavailable('denied')
    signal.throwIfAborted()
    const sessionId = target.kind === 'bound' ? target.binding.sessionId : target.sessionId
    const allowConcurrent = options?.allowConcurrentOwner === true
      && target.kind === 'bound'
      && this.port.isActiveOwnerSession?.(sessionId) === true
    const existingRoot = this.#active.get(sessionId)
    if (allowConcurrent && existingRoot !== undefined && existingRoot.canAddCoHolder()) {
      return existingRoot.addCoHolder(signal)
    }
    const claim = this.port.claim(target, createLocalSessionLeaseHolderId(), this.port.leaseMs)
    if (claim.kind !== 'claimed') throw new SessionLeaseUnavailable(claim.kind)
    if (options?.promotableToCoHolder === true) {
      const rootAbort = new AbortController()
      const root = new SessionExecutionLease(claim.lease, this.port, rootAbort.signal, () => {
        if (this.#active.get(claim.lease.sessionId) === root) this.#active.delete(claim.lease.sessionId)
      }, false, undefined, true)
      this.#active.set(claim.lease.sessionId, root)
      return root.addCoHolder(signal, true)
    }
    if (allowConcurrent) {
      const rootAbort = new AbortController()
      const root = new SessionExecutionLease(claim.lease, this.port, rootAbort.signal, () => {
        if (this.#active.get(claim.lease.sessionId) === root) this.#active.delete(claim.lease.sessionId)
      }, true)
      this.#active.set(claim.lease.sessionId, root)
      return root.addCoHolder(signal)
    }
    const lease = new SessionExecutionLease(claim.lease, this.port, signal, () => {
      if (this.#active.get(claim.lease.sessionId) === lease) this.#active.delete(claim.lease.sessionId)
    })
    this.#active.set(claim.lease.sessionId, lease)
    return lease
  }
  promoteToCoHolders(sessionId: string): boolean {
    if (!this.#live) return false
    if (this.port.isActiveOwnerSession?.(sessionId) !== true) return false
    const root = this.#active.get(sessionId)
    if (root === undefined || !root.promotableToCoHolder) return false
    root.promoteToCoHolders()
    return root.canAddCoHolder()
  }
  attach(agent: Agent): void {
    const lease = this.#active.get(String(agent.session.id))
    if (lease === undefined) throw new SessionLeaseUnavailable('denied')
    lease.attach(agent)
    this.#agents.set(agent, lease)
  }
  assert(sessionId: string): void {
    const lease = this.#active.get(sessionId)
    if (lease === undefined) throw new SessionLeaseUnavailable('denied')
    lease.assert()
  }
  cancel(sessionId: string, reason: unknown): void { this.#active.get(sessionId)?.cancel(reason) }
  disposed(agent: Agent): void { this.#agents.get(agent)?.disposed(agent) }
  async *#stream(_options: GenerateOptions, next: () => AsyncIterable<StreamChunk>): AsyncIterable<StreamChunk> {
    const agent = this.ctx.get('agents')?.currentInitiator()
    const lease = this.#assertAgent(agent)
    const done = lease?.enter()
    try {
      for await (const chunk of next()) { this.#assertAgent(agent); yield chunk }
      this.#assertAgent(agent)
    } finally { done?.() }
  }
  #assertAgent(agent: Agent | undefined): SessionExecutionLease | undefined {
    if (agent === undefined) return undefined
    const lease = this.#agents.get(agent)
    if (lease !== undefined) {
      lease.assertAgent(agent)
      return lease
    }
    try {
      const sessionId = String(agent.session.id)
      if (!this.port.requiresLease(sessionId)) return undefined
      if (this.#isDesktopOwnerAgent(agent)) return undefined
    } catch {
      // A failed ownership lookup must not grant native/Web execution.
    }
    try { agent.cancel({ kind: 'hook', reason: 'assistant-delivery-session-lease-required' }) } catch {}
    throw new SessionLeaseUnavailable('denied')
  }
}
