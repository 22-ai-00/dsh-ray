import type { ImageAttachmentRef } from '@deepseek-ai/dsh-attachment'
import {
  isClassifiedAgentTurnFailureCode,
  isReloadInterruptionFailureCode,
  type ReloadInterruptionFailureCode,
} from './interrupted-notices.js'
import {
  isFeedbackDispatchRecoveryCode,
  isFeedbackRetryableFailureCode,
  isLearningDispatchRecoveryCode,
  isLearningRetryableFailureCode,
  isWorkflowDispatchRecoveryCode,
  permissionDispatchRecoveryFromFailureCode,
  type PermissionDispatchRecovery,
} from './session-commands.js'
import {
  DeliveryStoreError,
  type DeliveryStore,
  type OwnerRouteDispatchGuard,
} from './store.js'
import type {
  AdapterReconcileResult,
  AdapterSendResult,
  DeliveryAdapter,
  DeliveryAdapterContext,
  ConversationBinding,
  InboundEnvelope,
  ModelRouteRef,
  OutboxRecord,
} from './types.js'

function adapterKey(channel: string, account: string): string {
  return JSON.stringify([channel, account])
}

function samePrincipal(
  left: Readonly<ConversationBinding['principal']>,
  right: Readonly<ConversationBinding['principal']>,
): boolean {
  return left.channel === right.channel
    && left.account === right.account
    && left.tenant === right.tenant
    && left.user === right.user
}

function sameConversation(
  left: Readonly<ConversationBinding['conversation']>,
  right: Readonly<ConversationBinding['conversation']>,
): boolean {
  return left.channel === right.channel
    && left.account === right.account
    && left.tenant === right.tenant
    && left.kind === right.kind
    && left.chat === right.chat
    && left.thread === right.thread
}

function bindingChangedBeforeDispatch(
  claimed: Readonly<ConversationBinding>,
  current: Readonly<ConversationBinding>,
  envelope: Readonly<InboundEnvelope>,
): boolean {
  return current.id !== claimed.id
    || current.version !== claimed.version
    || current.sessionId !== claimed.sessionId
    || current.generation !== claimed.generation
    || !samePrincipal(current.principal, claimed.principal)
    || !samePrincipal(current.principal, envelope.principal)
    || !sameConversation(current.conversation, claimed.conversation)
    || !sameConversation(current.conversation, envelope.conversation)
}

function dispatchAuthorizationFailure(error: unknown):
  | 'authorization-revoked-before-dispatch'
  | 'binding-changed-before-dispatch'
  | undefined {
  if (!(error instanceof DeliveryStoreError)) return undefined
  if (error.code === 'unauthorized-principal') return 'authorization-revoked-before-dispatch'
  if (error.code === 'invalid-binding') return 'binding-changed-before-dispatch'
  return undefined
}

const adapterDisposeGraceMs = 5_000

// A registry that is (or becomes) stopped rejects registration with this typed
// error. It means the whole plugin tree is tearing down — often because an
// earlier plugin failed to load (e.g. the web server hit EADDRINUSE) — so a
// channel adapter that was mid-registration must not surface it as its own
// fatal cause and mask the real one.
export class DeliveryAdapterRegistryStoppedError extends Error {
  constructor() {
    super('assistant-delivery adapter registry is stopped')
    this.name = 'DeliveryAdapterRegistryStoppedError'
  }
}

export class ReloadInterruptedError extends Error {
  constructor(readonly code: ReloadInterruptionFailureCode) {
    super(`assistant-delivery interrupted by reload (${code})`)
    this.name = 'ReloadInterruptedError'
  }
}

export function isReloadInterruptionSignal(signal: AbortSignal): signal is AbortSignal & { readonly reason: ReloadInterruptedError } {
  return signal.aborted && signal.reason instanceof ReloadInterruptedError
}

type AdapterDisposer = () => void | Promise<void>

type AdapterStartOutcome =
  | { status: 'started'; dispose?: AdapterDisposer }
  | { status: 'failed'; error: unknown }

interface StartingAdapter {
  result: Promise<AdapterStartOutcome>
  cleanup?: Promise<void>
}

async function boundedWait<T>(operation: Promise<T>, graceMs: number): Promise<T | undefined> {
  let timeout: ReturnType<typeof setTimeout> | undefined
  try {
    return await Promise.race([
      operation,
      new Promise<undefined>(resolve => { timeout = setTimeout(() => resolve(undefined), graceMs) }),
    ])
  } finally {
    if (timeout !== undefined) clearTimeout(timeout)
  }
}

interface ActiveOperationState {
  readonly inboxId: string
  readonly fencingToken: number
  dispatched: boolean
  settled: boolean
  settledOutcome?: 'processed' | 'dead_letter' | 'retry_wait' | 'session-format-recovered'
}

interface ActiveOutboxOperationState {
  readonly outboxId: string
  readonly fencingToken: number
  settled: boolean
}

interface ActiveOperation {
  abort: AbortController
  promise: Promise<void>
  state?: ActiveOperationState
  outboxState?: ActiveOutboxOperationState
}

async function abortAndBoundedDrain(
  active: Map<string, ActiveOperation>,
  leaseMs: number,
  reason: Error,
  options?: {
    shutdownGraceMs?: number
    reloadCode?: ReloadInterruptionFailureCode
    beforeAbort?: (remaining: ReadonlyArray<[string, ActiveOperation]>, cleanupGraceMs: number) => void
  },
): Promise<Array<[string, ActiveOperation]>> {
  const initialSnapshot = [...active.entries()]
  if (initialSnapshot.length === 0) return []

  const graceMs = options?.reloadCode !== undefined && (options.shutdownGraceMs ?? 0) > 0
    ? Math.min(options.shutdownGraceMs!, Math.max(1, Math.floor(leaseMs / 2)))
    : 0
  if (graceMs > 0) {
    let graceTimer: ReturnType<typeof setTimeout> | undefined
    try {
      await Promise.race([
        Promise.all(initialSnapshot.map(([, entry]) => entry.promise)),
        new Promise<void>(resolve => {
          graceTimer = setTimeout(resolve, graceMs)
          graceTimer.unref?.()
        }),
      ])
    } finally {
      if (graceTimer !== undefined) clearTimeout(graceTimer)
    }
  }

  const remaining = [...active.entries()]
  if (remaining.length === 0) return []

  // Abort stops lease renewal immediately. Give cooperative adapters a bounded
  // unwind window without allowing an uncooperative one to hold service
  // disposal (and the SQLite handle) forever.
  const rawCleanupGraceMs = Math.max(1, Math.floor(leaseMs / 3))
  const cleanupGraceMs = options?.reloadCode !== undefined
    ? Math.max(rawCleanupGraceMs, 2_500)
    : rawCleanupGraceMs
  options?.beforeAbort?.(remaining, cleanupGraceMs)

  for (const [, entry] of remaining) entry.abort.abort(reason)
  let timeout: ReturnType<typeof setTimeout> | undefined
  try {
    await Promise.race([
      Promise.all(remaining.map(([, entry]) => entry.promise)),
      new Promise<void>(resolve => {
        timeout = setTimeout(resolve, cleanupGraceMs)
        timeout.unref?.()
      }),
    ])
  } finally {
    if (timeout !== undefined) clearTimeout(timeout)
    for (const [id, entry] of remaining) {
      if (active.get(id) === entry) active.delete(id)
    }
  }
  return remaining
}

export class DeliveryAdapterRegistry {
  private readonly adapters = new Map<string, { adapter: DeliveryAdapter; dispose?: AdapterDisposer }>()
  private readonly starting = new Map<string, StartingAdapter>()
  private readonly stopSignal: Promise<void>
  private resolveStop!: () => void
  private stopped = false

  constructor(private readonly context: DeliveryAdapterContext) {
    this.stopSignal = new Promise(resolve => { this.resolveStop = resolve })
  }

  async register(adapter: DeliveryAdapter): Promise<() => Promise<void>> {
    if (this.stopped) throw new DeliveryAdapterRegistryStoppedError()
    const key = adapterKey(adapter.channel, adapter.account)
    if (this.adapters.has(key) || this.starting.has(key)) {
      throw new Error(`delivery adapter ${adapter.channel}/${adapter.account} is already registered`)
    }
    const result = Promise.resolve()
      .then(() => adapter.start(this.context))
      .then<AdapterStartOutcome, AdapterStartOutcome>(
        dispose => ({ status: 'started', ...(dispose === undefined ? {} : { dispose }) }),
        error => ({ status: 'failed', error }),
      )
    const entry: StartingAdapter = { result }
    this.starting.set(key, entry)
    let dispose: AdapterDisposer | undefined
    try {
      const outcome = await Promise.race([
        result,
        this.stopSignal.then(() => ({ status: 'stopped' as const })),
      ])
      if (outcome.status === 'stopped') {
        void this.cleanupStarting(entry)
        throw new DeliveryAdapterRegistryStoppedError()
      }
      if (outcome.status === 'failed') throw outcome.error
      dispose = outcome.dispose
      if (this.stopped) {
        await this.cleanupStarting(entry)
        throw new DeliveryAdapterRegistryStoppedError()
      }
      if (this.starting.get(key) === entry) this.starting.delete(key)
      this.adapters.set(key, { adapter, ...(dispose === undefined ? {} : { dispose }) })
    } finally {
      if (this.starting.get(key) === entry) this.starting.delete(key)
    }
    let active = true
    return async () => {
      if (!active) return
      active = false
      const current = this.adapters.get(key)
      if (current?.adapter !== adapter) return
      this.adapters.delete(key)
      await boundedWait(Promise.resolve().then(() => current.dispose?.()), adapterDisposeGraceMs)
    }
  }

  get(channel: string, account: string): DeliveryAdapter | undefined {
    return this.adapters.get(adapterKey(channel, account))?.adapter
  }

  isStarting(channel: string, account: string): boolean {
    return this.starting.has(adapterKey(channel, account))
  }

  isStopped(): boolean {
    return this.stopped
  }

  reconcilableUnknownRoutes(): ReadonlyArray<{ channel: string; account: string }> {
    const routes: Array<{ channel: string; account: string }> = []
    for (const { adapter } of this.adapters.values()) {
      if (adapter.capabilities.reconcileUnknownSend === true && adapter.reconcileUnknownSend !== undefined) {
        routes.push({ channel: adapter.channel, account: adapter.account })
      }
    }
    return routes
  }

  size(): number { return this.adapters.size }

  async stop(): Promise<void> {
    if (this.stopped) return
    this.stopped = true
    this.resolveStop()
    const current = [...this.adapters.values()]
    const pending = [...this.starting.values()]
    this.adapters.clear()
    await boundedWait(Promise.allSettled([
      ...current.map(entry => Promise.resolve().then(() => entry.dispose?.())),
      ...pending.map(entry => this.cleanupStarting(entry)),
    ]), adapterDisposeGraceMs)
  }

  private cleanupStarting(entry: StartingAdapter): Promise<void> {
    entry.cleanup ??= entry.result.then(async outcome => {
      if (outcome.status !== 'started') return
      const dispose = outcome.dispose
      if (dispose === undefined) return
      await boundedWait(Promise.resolve().then(() => dispose()), adapterDisposeGraceMs)
        .catch(() => undefined)
    })
    return entry.cleanup
  }
}

interface DeliveryCoordinatorOptions {
  store: DeliveryStore
  registry: DeliveryAdapterRegistry
  ownerId: string
  leaseMs: number
  maxAttempts: number
  maxConcurrency: number
  retryBaseMs: number
  retryMaxMs: number
  /** Host-owned route authority and exact Policy recheck used at claim and immediately before send. */
  ownerRouteGuard?: Readonly<OwnerRouteDispatchGuard>
  notificationGuard?: (record: Readonly<OutboxRecord>) => Extract<AdapterSendResult, { outcome: 'not-sent' }> | undefined
  tickIntervalMs?: number
  now?: () => number
  random?: () => number
  warn?: (message: string) => void
  onOutboxSettled?: (record: Readonly<OutboxRecord>) => void
}

export class DeliveryCoordinator {
  private readonly active = new Map<string, ActiveOperation>()
  private readonly now: () => number
  private readonly random: () => number
  private readonly tickIntervalMs: number
  private lastTickAt: number | undefined
  private timer: ReturnType<typeof setInterval> | undefined
  private stopping = false

  constructor(private readonly options: DeliveryCoordinatorOptions) {
    this.now = options.now ?? Date.now
    this.random = options.random ?? Math.random
    this.tickIntervalMs = options.tickIntervalMs ?? 1_000
  }

  async tick(): Promise<void> {
    if (this.stopping) return
    const tickNow = this.now()
    if (this.lastTickAt !== undefined) {
      const elapsed = tickNow - this.lastTickAt
      const stallThresholdMs = Math.max(5_000, this.tickIntervalMs * 5)
      if (elapsed >= stallThresholdMs && (this.active.size > 0 || elapsed >= 10_000)) {
        this.options.warn?.(
          `assistant-delivery: outbox coordinator detected scheduler/event-loop stall (${elapsed}ms since previous tick; activeClaims=${this.active.size})`,
        )
      }
    }
    this.lastTickAt = tickNow
    for (const entry of Array.from(this.active.values())) {
      if (entry.outboxState === undefined || entry.outboxState.settled || entry.abort.signal.aborted) continue
      const { outboxId, fencingToken } = entry.outboxState
      try {
        if (!this.options.store.renewOutboxClaim({
          outboxId,
          ownerId: this.options.ownerId,
          fencingToken,
          leaseMs: this.options.leaseMs,
        })) {
          this.options.warn?.(
            `assistant-delivery: outbox lease renewal in tick() returned false (outboxId=${outboxId}, fence=${fencingToken}, owner=${this.options.ownerId}); aborting active delivery`,
          )
          entry.abort.abort(new Error('assistant-delivery outbox lease was lost'))
        }
      } catch (error) {
        this.options.warn?.(
          `assistant-delivery: outbox lease renewal in tick() threw (outboxId=${outboxId}, fence=${fencingToken}, owner=${this.options.ownerId}): ${String(error)}`,
        )
        entry.abort.abort(error)
      }
    }
    const recovered = this.options.store.recoverOutbox({ maxAttempts: this.options.maxAttempts })
    if (recovered.length > 0) {
      const summary = recovered
        .slice(0, 8)
        .map(r => `${r.id}:${r.status}/${r.failureCode ?? 'none'}(inProcess=${this.active.has(r.id)})`)
        .join(', ')
      this.options.warn?.(
        `assistant-delivery: recoverOutbox reclaimed ${recovered.length} expired outbox claim(s): ${summary}`,
      )
    }
    const available = this.options.maxConcurrency - this.active.size
    if (available <= 0) return
    const claims = this.options.store.claimOutbox({
      ownerId: this.options.ownerId,
      leaseMs: this.options.leaseMs,
      limit: available,
      maxAttempts: this.options.maxAttempts,
      unknownReconcileRoutes: this.options.registry.reconcilableUnknownRoutes(),
      excludeIds: [...this.active.keys()],
      ...(this.options.ownerRouteGuard === undefined ? {} : { ownerRouteGuard: this.options.ownerRouteGuard }),
    })
    for (const claim of claims) {
      const abort = new AbortController()
      const stopHeartbeat = this.startLeaseHeartbeat(claim.record.id, claim.fencingToken, abort)
      const outboxState: ActiveOutboxOperationState = {
        outboxId: claim.record.id,
        fencingToken: claim.fencingToken,
        settled: false,
      }
      let entry!: ActiveOperation
      const promise = this.process(claim.record, claim.fencingToken, claim.mode, abort.signal, outboxState)
        .catch(() => {})
        .finally(() => {
          stopHeartbeat()
          if (this.active.get(claim.record.id) === entry) this.active.delete(claim.record.id)
          if (!this.stopping) {
            try {
              this.options.onOutboxSettled?.(claim.record)
            } catch {}
          }
        })
      entry = { abort, promise, outboxState }
      this.active.set(claim.record.id, entry)
    }
  }

  start(): void {
    if (this.timer !== undefined) return
    this.stopping = false
    const interval = this.tickIntervalMs
    this.timer = setInterval(() => void this.tick().catch(() => {}), interval)
    this.timer.unref?.()
    void this.tick().catch(() => {})
  }

  async stop(): Promise<void> {
    this.stopping = true
    this.lastTickAt = undefined
    if (this.timer !== undefined) clearInterval(this.timer)
    this.timer = undefined
    await abortAndBoundedDrain(this.active, this.options.leaseMs, new Error('assistant-delivery is stopping'))
  }

  async whenIdle(): Promise<void> {
    while (this.active.size > 0) await Promise.all([...this.active.values()].map(entry => entry.promise))
  }

  private startLeaseHeartbeat(outboxId: string, fencingToken: number, abort: AbortController): () => void {
    let active = true
    const interval = Math.max(1, Math.floor(this.options.leaseMs / 3))
    let lastBeatAt = this.now()
    const heartbeat = setInterval(() => {
      if (!active || abort.signal.aborted) return
      const beatNow = this.now()
      const elapsed = beatNow - lastBeatAt
      lastBeatAt = beatNow
      if (elapsed >= Math.max(5_000, interval * 2)) {
        this.options.warn?.(
          `assistant-delivery: outbox lease heartbeat experienced severe lag (${elapsed}ms vs ${interval}ms interval; outboxId=${outboxId}, fence=${fencingToken})`,
        )
      }
      try {
        if (this.options.store.renewOutboxClaim({ outboxId, ownerId: this.options.ownerId, fencingToken,
          leaseMs: this.options.leaseMs })) return
        this.options.warn?.(
          `assistant-delivery: outbox lease heartbeat renewal returned false (outboxId=${outboxId}, fence=${fencingToken}, owner=${this.options.ownerId}); aborting active delivery`,
        )
        abort.abort(new Error('assistant-delivery outbox lease was lost'))
      } catch (error) {
        this.options.warn?.(
          `assistant-delivery: outbox lease heartbeat renewal threw (outboxId=${outboxId}, fence=${fencingToken}, owner=${this.options.ownerId}): ${String(error)}`,
        )
        abort.abort(error)
      }
    }, interval)
    heartbeat.unref?.()
    const stop = () => {
      if (!active) return
      active = false
      clearInterval(heartbeat)
      abort.signal.removeEventListener('abort', stop)
    }
    abort.signal.addEventListener('abort', stop, { once: true })
    return stop
  }

  private async process(
    record: OutboxRecord,
    fencingToken: number,
    mode: 'reconcile' | 'send',
    signal: AbortSignal,
    state: ActiveOutboxOperationState,
  ): Promise<void> {
    const adapter = this.options.registry.get(record.intent.target.conversation.channel, record.intent.target.conversation.account)
    if (adapter === undefined) {
      this.finish(record, fencingToken, mode === 'reconcile'
        ? { outcome: 'unknown', failureCode: 'adapter-unavailable' }
        : { outcome: 'not-sent', failureCode: 'adapter-unavailable', retryable: true }, state)
      return
    }
    if (!adapter.capabilities.formats.includes(record.intent.format ?? 'plain')) {
      this.finish(record, fencingToken, { outcome: 'not-sent', failureCode: 'unsupported-format', retryable: false }, state)
      return
    }
    // WP19 stage 2b: the inline body of a converted notice is only a summary; never send it without its attachment.
    // Reconcile never resends, so an unknown send is still reconciled; a reconciled not-sent row lands here next.
    if (mode === 'send' && record.intent.attachment !== undefined && adapter.capabilities.textAttachments !== true) {
      this.finish(record, fencingToken, { outcome: 'not-sent', failureCode: 'attachment-unsupported', retryable: false }, state)
      return
    }
    if (mode === 'reconcile') {
      if (!adapter.capabilities.reconcileUnknownSend || adapter.reconcileUnknownSend === undefined) {
        this.finish(record, fencingToken, { outcome: 'unknown', failureCode: 'reconcile-unsupported' }, state)
        return
      }
      try {
        const result = await adapter.reconcileUnknownSend(record, signal)
        if (signal.aborted) return
        this.finishReconcile(record, fencingToken, result, state)
      } catch {
        if (signal.aborted) return
        this.finish(record, fencingToken, { outcome: 'unknown', failureCode: 'reconcile-threw' }, state)
      }
      return
    }
    const ownerRoute = this.options.ownerRouteGuard === undefined
      ? { kind: 'not-route' as const }
      : this.options.store.validateClaimedOwnerRoute(record, this.options.ownerRouteGuard)
    if (ownerRoute.kind === 'denied') {
      this.finish(record, fencingToken, {
        outcome: 'not-sent', failureCode: ownerRoute.failureCode, retryable: false,
      }, state)
      return
    }
    if (ownerRoute.kind === 'deferred') {
      this.finish(record, fencingToken, {
        outcome: 'not-sent', failureCode: ownerRoute.failureCode, retryable: true,
      }, state)
      return
    }
    if (ownerRoute.kind === 'not-route') {
      const binding = this.options.store.getBinding(record.intent.bindingId)
      if (binding?.status !== 'active') {
        this.finish(record, fencingToken, { outcome: 'not-sent', failureCode: 'binding-revoked', retryable: false }, state)
        return
      }
      if (!sameConversation(binding.conversation, record.intent.target.conversation)
        || !samePrincipal(binding.principal, record.intent.target.principal)) {
        this.finish(record, fencingToken, {
          outcome: 'not-sent', failureCode: 'binding-target-mismatch', retryable: false,
        }, state)
        return
      }
      let authorized: boolean
      try {
        authorized = this.options.store.isAuthorizedPrincipal(binding.principal)
      } catch {
        this.finish(record, fencingToken, {
          outcome: 'not-sent', failureCode: 'principal-authorization-check-failed', retryable: true,
        }, state)
        return
      }
      if (!authorized) {
        this.finish(record, fencingToken, { outcome: 'not-sent', failureCode: 'principal-revoked', retryable: false }, state)
        return
      }
    }
    const notice = this.options.notificationGuard?.(record)
    if (notice !== undefined) { this.finish(record, fencingToken, notice, state); return }
    try {
      const result = await adapter.send(record.intent, signal)
      if (signal.aborted) return
      this.finish(record, fencingToken, result, state)
    } catch {
      if (signal.aborted) return
      this.finish(record, fencingToken, { outcome: 'unknown', failureCode: 'adapter-threw' }, state)
    }
  }

  private finish(
    record: OutboxRecord,
    fencingToken: number,
    result: AdapterSendResult,
    state: ActiveOutboxOperationState,
  ): void {
    if (state.settled) return
    state.settled = true
    if (result.outcome === 'accepted') {
      this.options.store.finishOutbox({ outboxId: record.id, ownerId: this.options.ownerId, fencingToken,
        outcome: 'accepted', providerMessageId: result.providerMessageId })
      return
    }
    if (result.outcome === 'unknown') {
      this.options.store.finishOutbox({ outboxId: record.id, ownerId: this.options.ownerId, fencingToken,
        outcome: 'unknown_after_send', failureCode: result.failureCode,
        ...(result.providerMessageId === undefined ? {} : { providerMessageId: result.providerMessageId }) })
      return
    }
    if (!result.retryable) {
      this.options.store.finishOutbox({ outboxId: record.id, ownerId: this.options.ownerId, fencingToken,
        outcome: 'dead', failureCode: result.failureCode })
      return
    }
    const exponential = Math.min(
      this.options.retryMaxMs,
      this.options.retryBaseMs * (2 ** Math.max(0, record.attemptCount - 1)) * (1 + this.random()),
    )
    const delay = Math.max(exponential, result.retryAfterMs ?? 0)
    this.options.store.finishOutbox({ outboxId: record.id, ownerId: this.options.ownerId, fencingToken,
      outcome: 'retry_wait', failureCode: result.failureCode, retryAt: this.now() + Math.ceil(delay) })
  }

  private finishReconcile(
    record: OutboxRecord,
    fencingToken: number,
    result: AdapterReconcileResult,
    state: ActiveOutboxOperationState,
  ): void {
    if (result.outcome === 'unknown') {
      this.finish(record, fencingToken, { outcome: 'unknown', failureCode: 'reconcile-inconclusive' }, state)
      return
    }
    if (result.outcome === 'not-sent') {
      const ownerRoute = record.intent.metadata?.['dsh.route.authority'] !== undefined
      this.finish(record, fencingToken, {
        outcome: 'not-sent',
        failureCode: ownerRoute ? 'owner-route-reconciled-not-sent' : 'reconciled-not-sent',
        retryable: !ownerRoute,
      }, state)
      return
    }
    if (state.settled) return
    state.settled = true
    this.options.store.finishOutbox({ outboxId: record.id, ownerId: this.options.ownerId, fencingToken,
      outcome: 'accepted', providerMessageId: result.providerMessageId })
    if (result.outcome !== 'accepted') {
      this.options.store.recordReceipt({
        channel: record.intent.target.conversation.channel,
        account: record.intent.target.conversation.account,
        providerMessageId: result.providerMessageId,
        status: result.outcome,
        occurredAt: this.now(),
      })
    }
  }
}

export type InboundProcessResult =
  | { outcome: 'processed' }
  | { outcome: 'not-processed'; failureCode: string; retryable: boolean; retryAfterMs?: number }

export type InboundNotProcessedResult = Extract<InboundProcessResult, { outcome: 'not-processed' }>

/** Durable inputs admitted before an Agent turn becomes dispatch-ambiguous. */
export interface PreparedInboundMessage {
  inboxId?: string
  imageAttachments: readonly ImageAttachmentRef[]
  /** Exact route admitted for this claimed turn; runtimes may omit it when they do no LLM dispatch. */
  modelRoute?: Readonly<ModelRouteRef>
  /** Durable reconciliation mode for a permission command interrupted after its dispatch fence. */
  permissionDispatchRecovery?: PermissionDispatchRecovery
}

/** Identifies the live inbox claim that owns preparation side effects. */
export interface InboundPrepareContext {
  inboxId: string
  ownerId: string
  fencingToken: number
  /** Present only when the Inbox itself proves an interrupted permission dispatch. */
  permissionDispatchRecovery?: PermissionDispatchRecovery
}

export type InboundPrepareResult =
  | { outcome: 'prepared'; message: Readonly<PreparedInboundMessage> }
  | InboundNotProcessedResult

export type MarkInboundDispatching = () => void

export interface InboundMessageProcessor {
  /**
   * Lets the processor place the durable marker immediately before its first external dispatch.
   * Explicit processors must let gate errors abort dispatch and must never dispatch after a gate error.
   */
  readonly dispatchControl?: 'explicit'
  /** Prepare durable inputs without dispatching the turn to the external Agent runtime. */
  prepare?(
    binding: Readonly<ConversationBinding>,
    envelope: Readonly<InboundEnvelope>,
    signal: AbortSignal,
    context: Readonly<InboundPrepareContext>,
  ): Promise<InboundPrepareResult>
  process(
    binding: Readonly<ConversationBinding>,
    envelope: Readonly<InboundEnvelope>,
    signal: AbortSignal,
    prepared?: Readonly<PreparedInboundMessage>,
    markDispatching?: MarkInboundDispatching,
  ): Promise<InboundProcessResult>
}

interface InboundCoordinatorOptions {
  store: DeliveryStore
  processor: () => InboundMessageProcessor | undefined
  ownerId: string
  leaseMs: number
  shutdownGraceMs?: number
  maxAttempts: number
  maxConcurrency: number
  retryBaseMs: number
  retryMaxMs: number
  blockedSessions?: () => ReadonlySet<string>
  onBeforeRecover?: () => void
  onInboxSettled?: (input: {
    inboxId: string
    bindingId: string | undefined
    outcome: 'processed' | 'dead_letter' | 'retry_wait' | 'session-format-recovered'
  }) => void
  tickIntervalMs?: number
  now?: () => number
  random?: () => number
  warn?: (message: string) => void
}

export class InboundCoordinator {
  private readonly active = new Map<string, ActiveOperation>()
  private readonly now: () => number
  private readonly random: () => number
  private readonly tickIntervalMs: number
  private lastTickAt: number | undefined
  private stopping = false
  private stopPromise: Promise<void> | undefined
  private pendingReloadCode: ReloadInterruptionFailureCode | undefined
  private pendingStopEntries: ReadonlyArray<[string, ActiveOperation]> | undefined

  constructor(private readonly options: InboundCoordinatorOptions) {
    this.now = options.now ?? Date.now
    this.random = options.random ?? Math.random
    this.tickIntervalMs = options.tickIntervalMs ?? 1_000
  }

  async tick(): Promise<void> {
    if (this.stopping) return
    const tickNow = this.now()
    if (this.lastTickAt !== undefined) {
      const elapsed = tickNow - this.lastTickAt
      const stallThresholdMs = Math.max(5_000, this.tickIntervalMs * 5)
      if (elapsed >= stallThresholdMs && (this.active.size > 0 || elapsed >= 10_000)) {
        this.options.warn?.(
          `assistant-delivery: inbound coordinator detected scheduler/event-loop stall (${elapsed}ms since previous tick; activeClaims=${this.active.size})`,
        )
      }
    }
    this.lastTickAt = tickNow
    for (const entry of Array.from(this.active.values())) {
      if (entry.state === undefined || entry.state.settled || entry.abort.signal.aborted) continue
      const { inboxId, fencingToken, dispatched } = entry.state
      try {
        if (!this.options.store.renewInboxClaim({
          inboxId,
          ownerId: this.options.ownerId,
          fencingToken,
          leaseMs: this.options.leaseMs,
        })) {
          this.options.warn?.(
            `assistant-delivery: inbox lease renewal in tick() returned false (inboxId=${inboxId}, fence=${fencingToken}, dispatched=${dispatched}, owner=${this.options.ownerId}); aborting active turn`,
          )
          entry.abort.abort(new Error('assistant-delivery inbox lease was lost'))
        }
      } catch (error) {
        this.options.warn?.(
          `assistant-delivery: inbox lease renewal in tick() threw (inboxId=${inboxId}, fence=${fencingToken}, dispatched=${dispatched}, owner=${this.options.ownerId}): ${String(error)}`,
        )
        entry.abort.abort(error)
      }
    }
    try {
      this.options.onBeforeRecover?.()
    } catch (error) {
      this.options.warn?.(`assistant-delivery: inbound coordinator onBeforeRecover hook threw: ${String(error)}`)
    }
    const recovered = this.options.store.recoverInbox({ maxAttempts: this.options.maxAttempts })
    if (recovered.length > 0) {
      const summary = recovered
        .slice(0, 8)
        .map(r => `${r.id}:${r.status}/${r.failureCode ?? 'none'}(attempts=${r.attemptCount},inProcess=${this.active.has(r.id)})`)
        .join(', ')
      this.options.warn?.(
        `assistant-delivery: recoverInbox reclaimed ${recovered.length} expired inbox claim(s): ${summary}`,
      )
    }
    const available = this.options.maxConcurrency - this.active.size
    if (available <= 0) return
    const excludeSessionIds = this.options.blockedSessions?.()
    const claims = this.options.store.claimInbox({ ownerId: this.options.ownerId, leaseMs: this.options.leaseMs,
      limit: available, maxAttempts: this.options.maxAttempts,
      ...(excludeSessionIds !== undefined && excludeSessionIds.size > 0 ? { excludeSessionIds } : {}) })
    for (const claim of claims) {
      const abort = new AbortController()
      const stopHeartbeat = this.startLeaseHeartbeat(claim.record.id, claim.fencingToken, abort)
      const state: ActiveOperationState = {
        inboxId: claim.record.id,
        fencingToken: claim.fencingToken,
        dispatched: false,
        settled: false,
      }
      let entry!: ActiveOperation
      const promise = this.process(
        claim.record.id,
        claim.record.bindingId,
        claim.record.envelope,
        claim.fencingToken,
        abort.signal,
        state,
        permissionDispatchRecoveryFromFailureCode(claim.record.failureCode),
      )
        .catch(() => {})
        .finally(() => {
          stopHeartbeat()
          if (this.active.get(claim.record.id) === entry) this.active.delete(claim.record.id)
          if (state.settledOutcome !== undefined) {
            try {
              this.options.onInboxSettled?.({
                inboxId: claim.record.id,
                bindingId: claim.record.bindingId,
                outcome: state.settledOutcome,
              })
            } catch {}
          }
        })
      entry = { abort, promise, state }
      this.active.set(claim.record.id, entry)
    }
  }

  hasActive(): boolean {
    return this.active.size > 0
  }

  resume(): void {
    this.stopping = false
    this.lastTickAt = undefined
  }

  private settleInbox(
    state: ActiveOperationState,
    params:
      | { outcome: 'processed' }
      | { outcome: 'dead_letter'; failureCode: string }
      | { outcome: 'retry_wait'; failureCode: string; retryAt: number },
  ): void {
    if (state.settled) return
    state.settled = true
    state.settledOutcome = params.outcome
    try {
      this.options.store.finishInbox({
        inboxId: state.inboxId,
        ownerId: this.options.ownerId,
        fencingToken: state.fencingToken,
        ...params,
      })
    } catch {
      // Store may already be closed if a late background unwind resolves past teardown.
    }
  }

  private renewUnsettledClaims(
    entries: ReadonlyArray<[string, ActiveOperation]>,
    cleanupGraceMs: number,
  ): void {
    const extendLeaseMs = Math.max(this.options.leaseMs, cleanupGraceMs + 2_000)
    for (const [, entry] of entries) {
      if (entry.state === undefined || entry.state.settled) continue
      try {
        this.options.store.renewInboxClaim({
          inboxId: entry.state.inboxId,
          ownerId: this.options.ownerId,
          fencingToken: entry.state.fencingToken,
          leaseMs: extendLeaseMs,
        })
      } catch {
        // Store outage or lost fence will be reconciled on recovery.
      }
    }
  }

  async stop(
    reloadCode?: ReloadInterruptionFailureCode,
    options?: { immediate?: boolean },
  ): Promise<void> {
    this.stopping = true
    this.lastTickAt = undefined
    if (this.stopPromise !== undefined) {
      if (reloadCode !== undefined && this.pendingReloadCode === undefined) {
        this.pendingReloadCode = reloadCode
        this.renewUnsettledClaims(
          this.pendingStopEntries ?? [...this.active.entries()],
          Math.max(Math.floor(this.options.leaseMs / 3), 2_500),
        )
      }
      return await this.stopPromise
    }
    this.pendingReloadCode = reloadCode
    const reason = reloadCode !== undefined
      ? new ReloadInterruptedError(reloadCode)
      : new Error('assistant-delivery is stopping')
    const shutdownGraceMs = options?.immediate === true ? 0 : this.options.shutdownGraceMs
    const stopping = (async () => {
      const remaining = await abortAndBoundedDrain(this.active, this.options.leaseMs, reason, {
        ...(shutdownGraceMs === undefined ? {} : { shutdownGraceMs }),
        ...(reloadCode === undefined ? {} : { reloadCode }),
        beforeAbort: (unsettled, cleanupGraceMs) => {
          this.pendingStopEntries = unsettled
          if (this.pendingReloadCode === undefined) return
          this.renewUnsettledClaims(unsettled, cleanupGraceMs)
        },
      })
      const effectiveReloadCode = this.pendingReloadCode
      if (effectiveReloadCode !== undefined) {
        for (const [, entry] of remaining) {
          if (entry.state === undefined || entry.state.settled) continue
          this.settleInbox(
            entry.state,
            entry.state.dispatched
              ? { outcome: 'dead_letter', failureCode: effectiveReloadCode }
              : { outcome: 'retry_wait', failureCode: effectiveReloadCode, retryAt: this.now() + this.options.retryBaseMs },
          )
        }
      }
    })().finally(() => {
      if (this.stopPromise === stopping) {
        this.stopPromise = undefined
        this.pendingReloadCode = undefined
        this.pendingStopEntries = undefined
      }
    })
    this.stopPromise = stopping
    await stopping
  }

  /** Abort and drain exact claims that a durable command fence made terminal. */
  async cancelUndispatchedClaims(inboxIds: readonly string[], command: 'new' | 'stop'): Promise<void> {
    const operations = [...new Set(inboxIds)]
      .map(inboxId => this.active.get(inboxId))
      .filter((entry): entry is ActiveOperation => entry !== undefined)
    if (operations.length === 0) return
    const reason = new Error(`assistant-delivery: inbox preparation cancelled by /${command}`)
    for (const operation of operations) {
      if (!operation.abort.signal.aborted) operation.abort.abort(reason)
    }
    await Promise.all(operations.map(operation => operation.promise))
  }

  async whenIdle(): Promise<void> {
    while (this.active.size > 0) await Promise.all([...this.active.values()].map(entry => entry.promise))
  }

  private startLeaseHeartbeat(inboxId: string, fencingToken: number, abort: AbortController): () => void {
    let active = true
    const interval = Math.max(1, Math.floor(this.options.leaseMs / 3))
    let lastBeatAt = this.now()
    const heartbeat = setInterval(() => {
      if (!active || abort.signal.aborted) return
      const beatNow = this.now()
      const elapsed = beatNow - lastBeatAt
      lastBeatAt = beatNow
      if (elapsed >= Math.max(5_000, interval * 2)) {
        this.options.warn?.(
          `assistant-delivery: inbox lease heartbeat experienced severe lag (${elapsed}ms vs ${interval}ms interval; inboxId=${inboxId}, fence=${fencingToken})`,
        )
      }
      try {
        if (this.options.store.renewInboxClaim({ inboxId, ownerId: this.options.ownerId, fencingToken,
          leaseMs: this.options.leaseMs })) return
        this.options.warn?.(
          `assistant-delivery: inbox lease heartbeat renewal returned false (inboxId=${inboxId}, fence=${fencingToken}, owner=${this.options.ownerId}); aborting active turn`,
        )
        abort.abort(new Error('assistant-delivery inbox lease was lost'))
      } catch (error) {
        this.options.warn?.(
          `assistant-delivery: inbox lease heartbeat renewal threw (inboxId=${inboxId}, fence=${fencingToken}, owner=${this.options.ownerId}): ${String(error)}`,
        )
        abort.abort(error)
      }
    }, interval)
    heartbeat.unref?.()
    const stop = () => {
      if (!active) return
      active = false
      clearInterval(heartbeat)
      abort.signal.removeEventListener('abort', stop)
    }
    abort.signal.addEventListener('abort', stop, { once: true })
    return stop
  }

  private async process(
    inboxId: string,
    bindingId: string | undefined,
    envelope: InboundEnvelope,
    fencingToken: number,
    signal: AbortSignal,
    state: ActiveOperationState,
    permissionDispatchRecovery?: PermissionDispatchRecovery,
  ): Promise<void> {
    const binding = bindingId === undefined ? undefined : this.options.store.getBinding(bindingId)
    if (binding?.status === 'revoked') {
      this.settleInbox(state, { outcome: 'dead_letter', failureCode: 'binding-revoked' })
      return
    }
    if (binding === undefined) {
      this.settleInbox(state, {
        outcome: 'retry_wait', failureCode: 'binding-unavailable',
        retryAt: this.now() + this.options.retryBaseMs,
      })
      return
    }
    const processor = this.options.processor()
    if (processor === undefined) {
      this.settleInbox(state, {
        outcome: 'retry_wait', failureCode: 'processor-unavailable',
        retryAt: this.now() + this.options.retryBaseMs,
      })
      return
    }
    let prepared: Readonly<PreparedInboundMessage> | undefined
    if (processor.prepare !== undefined) {
      let preparation: InboundPrepareResult
      try {
        preparation = await processor.prepare(binding, envelope, signal, {
          inboxId,
          ownerId: this.options.ownerId,
          fencingToken,
          ...(permissionDispatchRecovery === undefined ? {} : { permissionDispatchRecovery }),
        })
      } catch {
        if (signal.aborted) {
          if (isReloadInterruptionSignal(signal)) {
            this.settleInbox(state, {
              outcome: 'retry_wait',
              failureCode: signal.reason.code,
              retryAt: this.now() + this.options.retryBaseMs,
            })
          }
          return
        }
        this.finishInbound(state, {
          outcome: 'not-processed', failureCode: 'prepare-threw', retryable: true,
        })
        return
      }
      if (signal.aborted) {
        if (isReloadInterruptionSignal(signal)) {
          this.settleInbox(state, {
            outcome: 'retry_wait',
            failureCode: signal.reason.code,
            retryAt: this.now() + this.options.retryBaseMs,
          })
        }
        return
      }
      if (preparation.outcome !== 'prepared') {
        this.finishInbound(state, preparation)
        return
      }
      prepared = preparation.message
    }
    if (signal.aborted) {
      if (isReloadInterruptionSignal(signal)) {
        this.settleInbox(state, {
          outcome: 'retry_wait',
          failureCode: signal.reason.code,
          retryAt: this.now() + this.options.retryBaseMs,
        })
      }
      return
    }
    const currentBinding = this.options.store.getBinding(binding.id)
    if (currentBinding === undefined || currentBinding.status !== 'active') {
      this.settleInbox(state, { outcome: 'dead_letter', failureCode: 'binding-revoked' })
      return
    }
    if (bindingChangedBeforeDispatch(binding, currentBinding, envelope)) {
      this.settleInbox(state, { outcome: 'dead_letter', failureCode: 'binding-changed-before-dispatch' })
      return
    }
    if (!this.options.store.isAuthorizedPrincipal(currentBinding.principal)) {
      this.settleInbox(state, { outcome: 'dead_letter', failureCode: 'authorization-revoked-before-dispatch' })
      return
    }
    const explicitDispatch = processor.dispatchControl === 'explicit'
    const dispatchBinding = {
      id: currentBinding.id,
      version: currentBinding.version,
      sessionId: currentBinding.sessionId,
      generation: currentBinding.generation,
      conversation: { ...currentBinding.conversation },
      principal: { ...currentBinding.principal },
    }
    let dispatchMarked = false
    let dispatchGateFailed = false
    let dispatchGateBindingFailure:
      | 'authorization-revoked-before-dispatch'
      | 'binding-changed-before-dispatch'
      | 'binding-revoked'
      | undefined
    let dispatchGateOpen = explicitDispatch
    const markDispatching: MarkInboundDispatching | undefined = explicitDispatch
      ? () => {
          if (!dispatchGateOpen || dispatchGateFailed) {
            throw new Error('assistant-delivery inbound dispatch gate is closed')
          }
          if (signal.aborted) throw signal.reason
          if (dispatchMarked) return
          let latestBinding: ConversationBinding | undefined
          try {
            latestBinding = this.options.store.getBinding(currentBinding.id)
          } catch (error) {
            dispatchGateFailed = true
            throw error
          }
          let authorized: boolean
          try {
            authorized = this.options.store.isAuthorizedPrincipal(dispatchBinding.principal)
          } catch (error) {
            dispatchGateFailed = true
            throw error
          }
          if (!authorized) {
            dispatchGateFailed = true
            dispatchGateBindingFailure = 'authorization-revoked-before-dispatch'
            throw new Error('assistant-delivery inbound authorization was revoked before dispatch')
          }
          if (latestBinding === undefined || latestBinding.status !== 'active') {
            dispatchGateFailed = true
            dispatchGateBindingFailure = 'binding-revoked'
            throw new Error('assistant-delivery inbound binding was revoked before dispatch')
          }
          if (bindingChangedBeforeDispatch(currentBinding, latestBinding, envelope)) {
            dispatchGateFailed = true
            dispatchGateBindingFailure = 'binding-changed-before-dispatch'
            throw new Error('assistant-delivery inbound binding changed before dispatch')
          }
          try {
            this.options.store.markInboxDispatching({
              inboxId, ownerId: this.options.ownerId, fencingToken, binding: dispatchBinding,
            })
          } catch (error) {
            dispatchGateFailed = true
            dispatchGateBindingFailure = dispatchAuthorizationFailure(error) ?? dispatchGateBindingFailure
            throw error
          }
          dispatchMarked = true
          state.dispatched = true
        }
      : undefined
    if (!explicitDispatch) {
      try {
        this.options.store.markInboxDispatching({
          inboxId, ownerId: this.options.ownerId, fencingToken, binding: dispatchBinding,
        })
        dispatchMarked = true
        state.dispatched = true
      } catch (error) {
        const failureCode = dispatchAuthorizationFailure(error)
        if (failureCode !== undefined) {
          this.settleInbox(state, { outcome: 'dead_letter', failureCode })
        }
        // No processor call happened, so lease recovery remains the authority on
        // whether a stale or failed marker is safe to retry.
        return
      }
    }
    let result: InboundProcessResult
    try {
      result = await processor.process(currentBinding, envelope, signal, prepared, markDispatching)
    } catch {
      dispatchGateOpen = false
      if (signal.aborted) {
        if (isReloadInterruptionSignal(signal)) {
          if (dispatchMarked) {
            this.settleInbox(state, { outcome: 'dead_letter', failureCode: signal.reason.code })
          } else {
            this.settleInbox(state, {
              outcome: 'retry_wait',
              failureCode: signal.reason.code,
              retryAt: this.now() + this.options.retryBaseMs,
            })
          }
        }
        return
      }
      if (explicitDispatch && !dispatchMarked) {
        if (dispatchGateBindingFailure !== undefined) {
          this.settleInbox(state, { outcome: 'dead_letter', failureCode: dispatchGateBindingFailure })
          return
        }
        this.finishInbound(state, {
          outcome: 'not-processed', failureCode: 'processor-threw-before-dispatch', retryable: true,
        })
        return
      }
      this.settleInbox(state, { outcome: 'dead_letter', failureCode: 'processor-ambiguous' })
      return
    }
    dispatchGateOpen = false
    if (signal.aborted) {
      if (isReloadInterruptionSignal(signal)) {
        if (dispatchMarked) {
          const failureCode = result.outcome !== 'processed' && isReloadInterruptionFailureCode(result.failureCode)
            ? result.failureCode
            : signal.reason.code
          this.settleInbox(state, { outcome: 'dead_letter', failureCode })
        } else {
          this.settleInbox(state, {
            outcome: 'retry_wait',
            failureCode: signal.reason.code,
            retryAt: this.now() + this.options.retryBaseMs,
          })
        }
      }
      return
    }
    if (dispatchGateBindingFailure !== undefined) {
      this.settleInbox(state, { outcome: 'dead_letter', failureCode: dispatchGateBindingFailure })
      return
    }
    if (dispatchGateFailed) {
      this.finishInbound(state, {
        outcome: 'not-processed', failureCode: 'processor-threw-before-dispatch', retryable: true,
      })
      return
    }
    if (dispatchMarked && result.outcome !== 'processed') {
      if (result.failureCode === 'agent-task-timeout'
        || isClassifiedAgentTurnFailureCode(result.failureCode)
        || isReloadInterruptionFailureCode(result.failureCode)) {
        this.settleInbox(state, { outcome: 'dead_letter', failureCode: result.failureCode })
        return
      }
      if (permissionDispatchRecoveryFromFailureCode(result.failureCode) !== undefined
        || isFeedbackDispatchRecoveryCode(result.failureCode)
        || isFeedbackRetryableFailureCode(result.failureCode)
        || isLearningDispatchRecoveryCode(result.failureCode)
        || isLearningRetryableFailureCode(result.failureCode)
        || isWorkflowDispatchRecoveryCode(result.failureCode)) {
        this.finishInbound(state, result)
        return
      }
      this.settleInbox(state, { outcome: 'dead_letter', failureCode: 'processor-ambiguous' })
      return
    }
    this.finishInbound(state, result)
  }

  private finishInbound(state: ActiveOperationState, result: InboundProcessResult): void {
    if (state.settled) return
    if (result.outcome === 'processed') {
      this.settleInbox(state, { outcome: 'processed' })
      return
    }
    if (result.failureCode === 'agent-task-timeout'
      || isClassifiedAgentTurnFailureCode(result.failureCode)
      || isReloadInterruptionFailureCode(result.failureCode)) {
      this.settleInbox(state, { outcome: 'dead_letter', failureCode: result.failureCode })
      return
    }
    if (result.failureCode === 'session-format-recovered') {
      state.settled = true
      state.settledOutcome = 'session-format-recovered'
      return
    }
    if (result.failureCode === 'session-lease-busy'
      && this.options.store.deferInboxForSessionLease({ inboxId: state.inboxId, ownerId: this.options.ownerId,
        fencingToken: state.fencingToken, retryAt: this.now() + Math.max(this.options.retryBaseMs, result.retryAfterMs ?? 0) })) {
      state.settled = true
      return
    }
    if (!result.retryable) {
      this.settleInbox(state, { outcome: 'dead_letter', failureCode: result.failureCode })
      return
    }
    const current = this.options.store.getInbox(state.inboxId)!
    const exponential = Math.min(this.options.retryMaxMs,
      this.options.retryBaseMs * (2 ** Math.max(0, current.attemptCount - 1)) * (1 + this.random()))
    this.settleInbox(state, {
      outcome: 'retry_wait',
      failureCode: result.failureCode,
      retryAt: this.now() + Math.ceil(Math.max(exponential, result.retryAfterMs ?? 0)),
    })
  }
}
