import { createHash } from 'node:crypto'
import { chmod, mkdir } from 'node:fs/promises'
import { join } from 'node:path'
import { pathToFileURL } from 'node:url'
import { Context } from '@deepseek-ai/cordis'
import Loader from '@deepseek-ai/cordis-plugin-loader'
import type { Agent } from '@deepseek-ai/dsh-agent'
import AgentLoop from '@deepseek-ai/dsh-agent-loop'
import { mountAgentLoopTestDependencies } from '@deepseek-ai/dsh-agent-loop-testkit'
import {
  LlmAdapter,
  ReasoningEffortId,
  type GenerateOptions,
  type LlmModelInfo,
  type LlmProviderInfo,
  type LlmResolvedModelInfo,
  type StreamChunk,
} from '@deepseek-ai/dsh-llm'
import {
  KNOWN_SESSION_EVENT_TYPES,
  SessionId,
  SessionLogOffset,
  type SessionEvent,
  type SessionHeader,
} from '@deepseek-ai/dsh-session'
import {
  SessionAlreadyExistsError,
  SessionAlreadyOwnedError,
  SessionHandleClosedError,
  SessionPersistence,
  SessionPersistenceNotFoundError,
  SessionPersistenceRevision,
  SessionReadOnlyError,
  type SessionAccess,
  type SessionHandle,
  type SessionHandleAppendOptions,
  type SessionHandleFlushOptions,
  type SessionHandleReadOptions,
  type SessionHandleReadResult,
  type SessionPersistenceCreateOptions,
  type SessionPersistenceListOptions,
  type SessionPersistenceOpenOptions,
  type SessionPersistenceSnapshot,
  type SessionPersistenceStatOptions,
} from '@deepseek-ai/dsh-session-persistence'
import TypertRegistry from '@deepseek-ai/dsh-typert-registry'
import ApprovalService, { type ApprovalOutcome, type ApprovalRequest } from '@deepseek-ai/dsh-user-approval'
import type {
  AssistantDeliveryService,
  Config as AssistantDeliveryConfig,
  DeliveryAdapter,
  InboundEnvelope,
  OutboundIntent,
} from '@dsh-ray/assistant-delivery'
import type {
  AssistantPolicyService,
  Config as AssistantPolicyConfig,
  PolicyRule,
  RayHomeRuntime,
} from '@dsh-ray/assistant-policy'
import type {
  AssistantProactiveService,
  Config as AssistantProactiveConfig,
} from '../../../plugins/assistant-proactive/lib/index.js'
import type { OwnerConsoleConfig } from '../../../plugins/owner-console/lib/index.js'
import type {
  PersonalMemoryService,
  Config as PersonalMemoryConfig,
} from '@dsh-ray/personal-memory'
import type {
  RayStatefulHotplugRuntime,
  RayStatefulHotplugService,
} from '../../../plugins/plugin-control-plane/lib/index.js'
import { loadWorkspacePackage } from './packages.ts'
import { createRayWorkspaceTracker, type RayTempWorkspace, type RayWorkspaceTracker } from './workspace.ts'

/** Opaque structural interface for the mounted `ownerConsole` Cordis service. */
export interface OwnerConsoleHandle extends Record<string, unknown> {
  ownsAssistantSession?(sessionId: string): boolean
}

export type {
  AssistantDeliveryConfig,
  AssistantDeliveryService,
  AssistantPolicyConfig,
  AssistantPolicyService,
  AssistantProactiveConfig,
  AssistantProactiveService,
  DeliveryAdapter,
  InboundEnvelope,
  OutboundIntent,
  OwnerConsoleConfig,
  PersonalMemoryConfig,
  PersonalMemoryService,
  PolicyRule,
  RayHomeRuntime,
  RayStatefulHotplugRuntime,
  RayStatefulHotplugService,
}

/**
 * In-memory persisted session snapshot managed by the harness's `SessionPersistence`.
 *
 * Note: `sessionPersistence.stat()` and `sessionPersistence.list()` reflect **flushed** state
 * (`SavedSession.events`). Call `await ctx.sessionPersistence.flush()` or `await restartHarness()`
 * before asserting on `stat()`/`list()` after an `AgentLoop` turn.
 */
export interface SavedSession {
  readonly header: SessionHeader
  readonly events: SessionEvent[]
  readonly inheritedEventCount: SessionLogOffset
}

export type ScriptedStreamHandler = (
  options: GenerateOptions,
  context: Readonly<{ callIndex: number; phase: number }>,
) => AsyncIterable<StreamChunk>

export interface DreamingMockController {
  emitIdea(idea: { id: string; summary: string; detail: string }): void
  listenerCount(): number
}

export interface RayCordisHarnessOptions {
  /** Reuse an existing workspace (used internally by restartHarness or caller-managed workspaces). */
  workspace?: RayTempWorkspace
  profileName?: string
  workingDirectory?: boolean
  personaPrefix?: string
  toolsMode?: 'native' | 'ptc'
  approvalPolicy?: 'ask' | 'never'
  approvalAnswerer?: false | ((req: ApprovalRequest) => Promise<ApprovalOutcome> | ApprovalOutcome)
  typert?: 'real' | 'stub'
  dreaming?: 'none' | 'mock'
  providers?: readonly string[]
  llmStream?: ScriptedStreamHandler
  policy?:
    | false
    | (Partial<Omit<AssistantPolicyConfig, 'databasePath' | 'rayHome'>> & {
        databasePath?: string
        rayHome?: string
      })
  delivery?: boolean | (Partial<AssistantDeliveryConfig> & { registerLarkStub?: boolean })
  personalMemory?: boolean | Partial<PersonalMemoryConfig>
  proactive?: boolean | Partial<AssistantProactiveConfig>
  verifier?: boolean | Record<string, unknown>
  hotplug?: boolean
  ownerConsole?: boolean | Partial<OwnerConsoleConfig>
  beforeAgentLoop?: (boot: RayHarnessBootContext) => Promise<void> | void
}

export interface RayHarnessBootContext {
  readonly phase: number
  readonly ctx: Context
  readonly workspace: RayTempWorkspace
  readonly profileDir: string
  readonly savedSessions: Map<string, SavedSession>
  readonly sends: OutboundIntent[]
  readonly dreamingMock?: DreamingMockController
  readonly policy?: AssistantPolicyService
  readonly delivery?: AssistantDeliveryService
  readonly personalMemory?: PersonalMemoryService
  readonly proactive?: AssistantProactiveService
  readonly hotplug?: RayStatefulHotplugRuntime
  readonly ownerConsole?: OwnerConsoleHandle
}

export interface RayCordisHarness extends RayHarnessBootContext {
  restartHarness(overrides?: Partial<RayCordisHarnessOptions>): Promise<RayCordisHarness>
  disposeAll(): Promise<void>
}

export function deferred<T = void>() {
  let resolve!: (value: T) => void
  let reject!: (reason?: unknown) => void
  const promise = new Promise<T>((res, rej) => {
    resolve = res
    reject = rej
  })
  return { promise, resolve, reject }
}

export function raceAbort<T>(promise: Promise<T>, signal?: AbortSignal): Promise<T> {
  if (signal === undefined) return promise
  if (signal.aborted) return Promise.reject(signal.reason ?? new Error('aborted'))
  return new Promise<T>((resolve, reject) => {
    const onAbort = () => reject(signal.reason ?? new Error('aborted'))
    signal.addEventListener('abort', onAbort, { once: true })
    promise.then(
      value => {
        signal.removeEventListener('abort', onAbort)
        resolve(value)
      },
      err => {
        signal.removeEventListener('abort', onAbort)
        reject(err)
      },
    )
  })
}

export function flattenMessagesText(messages: GenerateOptions['messages']): string {
  return messages
    .map(message =>
      message.content.flatMap(block => (block.type === 'text' ? [block.text] : [])).join('\n'),
    )
    .join('\n')
}

export function countToolResults(messages: GenerateOptions['messages'], toolName?: string): number {
  const callIds = new Set<string>()
  for (const message of messages) {
    if (message.role !== 'assistant') continue
    for (const block of message.content) {
      if (block.type === 'tool-call' && (toolName === undefined || block.name === toolName)) {
        callIds.add(String(block.id))
      }
    }
  }
  return messages.filter(
    message => message.role === 'tool' && callIds.has(String(message.toolCallId)),
  ).length
}

export function hasToolResult(messages: GenerateOptions['messages'], toolName: string): boolean {
  return countToolResults(messages, toolName) > 0
}

export async function waitUntil(
  stage: string,
  predicate: () => boolean | Promise<boolean>,
  debugInfo?: () => string,
  timeoutMs = 5_000,
  intervalMs = 20,
): Promise<void> {
  const deadline = Date.now() + timeoutMs
  while (Date.now() < deadline) {
    if (await predicate()) return
    await new Promise(resolve => setTimeout(resolve, intervalMs))
  }
  if (await predicate()) return
  const detail = debugInfo === undefined ? '' : ` | ${debugInfo()}`
  throw new Error(`waitUntil(${stage}) timed out after ${timeoutMs}ms${detail}`)
}

export async function withDeadline<T>(
  stage: string,
  promise: Promise<T>,
  debugInfo?: () => string,
  timeoutMs = 5_000,
): Promise<T> {
  let timer: NodeJS.Timeout | undefined
  try {
    return await Promise.race([
      promise,
      new Promise<never>((_, reject) => {
        timer = setTimeout(() => {
          const detail = debugInfo === undefined ? '' : ` | ${debugInfo()}`
          reject(new Error(`withDeadline(${stage}) timed out after ${timeoutMs}ms${detail}`))
        }, timeoutMs)
      }),
    ])
  } finally {
    if (timer !== undefined) clearTimeout(timer)
  }
}

export class ScriptedRayLlmAdapter extends LlmAdapter {
  private callSeq = 0
  private readonly phase: number
  private readonly handler: ScriptedStreamHandler | undefined

  constructor(handler?: ScriptedStreamHandler, phase = 1) {
    super()
    this.handler = handler
    this.phase = phase
  }

  override providerInfo(provider: string): LlmProviderInfo {
    return { id: provider, name: 'Mock Ray Provider' }
  }

  override async listModels(provider: string): Promise<readonly LlmModelInfo[]> {
    return [{ provider, id: 'ray-fast', name: 'ray-fast', inputModalities: ['text'] }]
  }

  override async resolveModel(
    provider: string,
    model: string,
    _signal?: AbortSignal,
  ): Promise<LlmResolvedModelInfo> {
    return {
      provider,
      id: model,
      name: model,
      inputModalities: ['text'],
      reasoning: {
        efforts: [{ id: ReasoningEffortId('low'), name: 'Low' }],
        defaultEffort: ReasoningEffortId('low'),
      },
    }
  }

  override async * stream(options: GenerateOptions): AsyncIterable<StreamChunk> {
    const callIndex = ++this.callSeq
    if (this.handler !== undefined) {
      yield* this.handler(options, { callIndex, phase: this.phase })
      return
    }
    const text = 'ok'
    yield { type: 'block-start', index: 0, blockType: 'text' }
    yield { type: 'text-delta', index: 0, text }
    yield { type: 'block-end', index: 0, block: { type: 'text', text } }
    yield { type: 'usage', usage: { inputTokens: 8, outputTokens: 4, totalTokens: 12 } }
    yield { type: 'finish', reason: { kind: 'stop' } }
  }
}

export function createScriptedLlmAdapter(
  handler?: ScriptedStreamHandler,
  phase = 1,
): LlmAdapter {
  return new ScriptedRayLlmAdapter(handler, phase)
}

function createInMemorySessionPersistenceClass(
  savedSessions: Map<string, SavedSession>,
  activeWriters: Map<string, SessionHandle>,
) {
  function makeHandle(id: SessionId, access: SessionAccess): SessionHandle {
    const key = String(id)
    const entry = savedSessions.get(key)
    if (entry === undefined) {
      throw new SessionPersistenceNotFoundError(id)
    }
    const pending: SessionEvent[] = []
    let closed = false
    let closingPromise: Promise<void> | undefined

    const handle: SessionHandle = {
      id,
      access,
      header: structuredClone(entry.header),
      inheritedEventCount: entry.inheritedEventCount,

      async read(
        offset = 0,
        length?: number,
        options?: SessionHandleReadOptions,
      ): Promise<SessionHandleReadResult> {
        if (closed) throw new SessionHandleClosedError(id, 'read')
        if (options?.signal?.aborted) {
          throw options.signal.reason ?? new Error('aborted')
        }
        const current = savedSessions.get(key)
        const combined = current === undefined ? [...pending] : [...current.events, ...pending]
        const slice = combined.slice(offset, length === undefined ? undefined : offset + length)
        return {
          eventState: 'detached',
          events: structuredClone(slice),
        }
      },

      async append(
        events: readonly SessionEvent[],
        options?: SessionHandleAppendOptions,
      ): Promise<void> {
        if (closed) throw new SessionHandleClosedError(id, 'append')
        if (access !== 'write') throw new SessionReadOnlyError(id, 'append')
        if (options?.signal?.aborted) {
          throw options.signal.reason ?? new Error('aborted')
        }
        pending.push(...structuredClone(events))
      },

      async flush(options?: SessionHandleFlushOptions): Promise<void> {
        if (closed) throw new SessionHandleClosedError(id, 'flush')
        if (access !== 'write') throw new SessionReadOnlyError(id, 'flush')
        if (options?.signal?.aborted) {
          throw options.signal.reason ?? new Error('aborted')
        }
        const current = savedSessions.get(key)
        if (current !== undefined && pending.length > 0) {
          savedSessions.set(key, {
            ...current,
            events: [...current.events, ...pending.splice(0)],
          })
        }
      },

      async close(): Promise<void> {
        if (closingPromise !== undefined) return closingPromise
        closingPromise = (async () => {
          if (closed) return
          if (access === 'write') {
            const current = savedSessions.get(key)
            if (current !== undefined && pending.length > 0) {
              savedSessions.set(key, {
                ...current,
                events: [...current.events, ...pending.splice(0)],
              })
            }
            activeWriters.delete(key)
          }
          closed = true
        })()
        return closingPromise
      },

      async [Symbol.asyncDispose](): Promise<void> {
        await handle.close()
      },
    }

    if (access === 'write') {
      activeWriters.set(key, handle)
    }
    return handle
  }

  return class InMemorySessionPersistence extends SessionPersistence {
    readonly coordinator = {
      assertEventsSupported(_meta: SessionHeader, events: readonly SessionEvent[]) {
        for (const event of events) {
          if (!KNOWN_SESSION_EVENT_TYPES.has(event.type) && event.ignorable !== true) {
            throw new Error(`Unsupported session event type: ${event.type}`)
          }
        }
      },
    }

    constructor(ctx: Context) {
      super(ctx)
      ctx.on('session/event', (session, event) => {
        const writer = activeWriters.get(String(session.id))
        if (writer !== undefined) {
          void writer.append([event])
        }
      })
      ctx.on('session/flush', session => activeWriters.get(String(session.id))?.flush())
      ctx.on('session/disposed', session => {
        void activeWriters.get(String(session.id))?.close()
      })
    }

    override async create(
      header: SessionHeader,
      options?: SessionPersistenceCreateOptions,
    ): Promise<SessionHandle> {
      if (options?.signal?.aborted) {
        throw options.signal.reason ?? new Error('aborted')
      }
      const key = String(header.id)
      if (savedSessions.has(key)) {
        throw new SessionAlreadyExistsError(header.id)
      }
      if (activeWriters.has(key)) {
        throw new SessionAlreadyOwnedError(header.id)
      }
      savedSessions.set(key, {
        header: structuredClone(header),
        events: [],
        inheritedEventCount: options?.inheritedEventCount ?? SessionLogOffset(0),
      })
      return makeHandle(header.id, 'write')
    }

    override async open(
      id: SessionId,
      access: SessionAccess,
      options?: SessionPersistenceOpenOptions,
    ): Promise<SessionHandle> {
      if (options?.signal?.aborted) {
        throw options.signal.reason ?? new Error('aborted')
      }
      const key = String(id)
      if (!savedSessions.has(key)) {
        throw new SessionPersistenceNotFoundError(id)
      }
      if (access === 'write' && activeWriters.has(key)) {
        throw new SessionAlreadyOwnedError(id)
      }
      return makeHandle(id, access)
    }

    override async flush(): Promise<void> {
      const writers = [...activeWriters.values()]
      const results = await Promise.allSettled(writers.map(writer => writer.flush()))
      const failures = results
        .filter((result): result is PromiseRejectedResult => result.status === 'rejected')
        .map(result => result.reason)
      if (failures.length > 0) {
        throw new AggregateError(failures, 'InMemorySessionPersistence: flush failed')
      }
    }

    override async stat(
      id: SessionId,
      options?: SessionPersistenceStatOptions,
    ): Promise<SessionPersistenceSnapshot | undefined> {
      if (options?.signal?.aborted) {
        throw options.signal.reason ?? new Error('aborted')
      }
      const value = savedSessions.get(String(id))
      if (value === undefined) return undefined
      return {
        header: structuredClone(value.header),
        revision: SessionPersistenceRevision(
          createHash('sha256').update(JSON.stringify(value)).digest('hex'),
        ),
        eventCount: value.events.length,
      }
    }

    override async list(
      options?: SessionPersistenceListOptions,
    ): Promise<readonly SessionPersistenceSnapshot[]> {
      if (options?.signal?.aborted) {
        throw options.signal.reason ?? new Error('aborted')
      }
      return [...savedSessions.values()].map(value => ({
        header: structuredClone(value.header),
        revision: SessionPersistenceRevision(
          createHash('sha256').update(JSON.stringify(value)).digest('hex'),
        ),
        eventCount: value.events.length,
      }))
    }
  }
}

/**
 * Boots an isolated Cordis + `AgentLoop` + Ray plugin test harness backed by a temporary workspace
 * and in-memory `SessionPersistence`.
 *
 * Note: `ctx.sessionPersistence.stat()` and `ctx.sessionPersistence.list()` reflect **flushed**
 * `SavedSession` state; call `await ctx.sessionPersistence.flush()` or `await restartHarness()`
 * before inspecting persisted snapshots immediately after a turn.
 */
export async function createRayCordisHarness(
  initialOptions: RayCordisHarnessOptions = {},
): Promise<RayCordisHarness> {
  let ownedTracker: RayWorkspaceTracker | undefined
  let sharedWorkspace: RayTempWorkspace
  if (initialOptions.workspace !== undefined) {
    sharedWorkspace = initialOptions.workspace
  } else {
    ownedTracker = createRayWorkspaceTracker()
    sharedWorkspace = await ownedTracker.create('ray-harness-')
  }

  const savedSessions = new Map<string, SavedSession>()
  const activeContexts = new Set<Context>()
  let currentOptions: RayCordisHarnessOptions = { ...initialOptions }
  let currentPhase = 0
  let currentHotplug: RayStatefulHotplugRuntime | undefined
  let currentCtx: Context | undefined
  let disposedAll = false

  async function disposeActivePhase(): Promise<void> {
    if (currentCtx === undefined) return
    const ctx = currentCtx
    currentCtx = undefined
    const hotplug = currentHotplug
    currentHotplug = undefined

    try {
      const persistence = ctx.get('sessionPersistence')
      await persistence?.flush()
    } catch {
      // best-effort flush on teardown
    }
    try {
      await hotplug?.close()
    } catch {
      // best-effort close on teardown
    }
    try {
      await ctx.fiber.dispose()
    } finally {
      activeContexts.delete(ctx)
    }
  }

  async function disposeAll(): Promise<void> {
    if (disposedAll) return
    disposedAll = true
    const errors: unknown[] = []
    try {
      await disposeActivePhase()
    } catch (error) {
      errors.push(error)
    }
    const remaining = [...activeContexts]
    activeContexts.clear()
    for (const leftoverCtx of remaining) {
      try {
        await leftoverCtx.fiber.dispose()
      } catch (error) {
        errors.push(error)
      }
    }
    if (ownedTracker !== undefined) {
      try {
        await ownedTracker.cleanupAll()
      } catch (error) {
        errors.push(error)
      }
    }
    if (errors.length > 0) {
      throw new AggregateError(errors, 'createRayCordisHarness: disposeAll failed')
    }
  }

  async function bootPhase(phaseNumber: number, options: RayCordisHarnessOptions): Promise<RayCordisHarness> {
    const profileName = options.profileName ?? 'desktop'
    const profileDir = join(sharedWorkspace.dshHome, 'profiles', profileName)
    await mkdir(profileDir, { recursive: true, mode: 0o700 })
    await chmod(profileDir, 0o700)

    const ctx = new Context()
    ctx.baseUrl = pathToFileURL(`${sharedWorkspace.root}/`).href
    activeContexts.add(ctx)
    currentCtx = ctx

    await ctx.plugin(Loader, { baseUrl: import.meta.url })
    await mountAgentLoopTestDependencies(ctx, {
      ...(options.workingDirectory !== undefined ? { workingDirectory: options.workingDirectory } : {}),
      systemPrompt: { personaPrefix: options.personaPrefix ?? '' },
      tools: { mode: options.toolsMode ?? 'native' },
    })

    await ctx.plugin(ApprovalService, { policy: options.approvalPolicy ?? 'ask' })
    if (options.approvalAnswerer !== false) {
      const answerer = options.approvalAnswerer
      ctx.on(
        'approval/request',
        async request => (answerer !== undefined ? answerer(request) : 'allowed-once'),
        { prepend: true },
      )
    }

    if (options.typert !== 'stub') {
      await ctx.plugin(TypertRegistry)
    } else {
      ctx.provide('typert' as never, { register: () => () => {} } as never)
    }

    ctx.provide('profileContext' as never, {
      home: sharedWorkspace.dshHome,
      name: profileName,
      dir: profileDir,
    } as never)

    ctx.provide('fileUploads' as never, {
      registerAgentResolver: () => () => {},
      resolve: () => undefined,
      bindPrompt: () => ({ commit() {}, [Symbol.dispose]() {} }),
      retirePrompt: () => {},
    } as never)

    ctx.provide('agentPresets' as never, {
      resolve: async (id = 'standard') => ({ id }),
      mount: async (_agentCtx: Context, id = 'standard') => ({ id }),
      presetForSession: () => 'standard',
      select: async (_agent: Agent, id: string) => id,
    } as never)

    const activeWriters = new Map<string, SessionHandle>()
    const PersistencePlugin = createInMemorySessionPersistenceClass(savedSessions, activeWriters)
    await ctx.plugin(PersistencePlugin)

    let dreamingMock: DreamingMockController | undefined
    if (options.dreaming === 'mock') {
      const listeners = new Set<(idea: { id: string; summary: string; detail: string }) => void>()
      ctx.provide('assistantDreaming' as never, {
        onIdeaRecorded(listener: (idea: { id: string; summary: string; detail: string }) => void) {
          listeners.add(listener)
          return () => {
            listeners.delete(listener)
          }
        },
      } as never)
      dreamingMock = {
        emitIdea(idea) {
          for (const listener of listeners) {
            listener(idea)
          }
        },
        listenerCount() {
          return listeners.size
        },
      }
    }

    let policy: AssistantPolicyService | undefined
    if (options.policy !== false) {
      const policyModule = await loadWorkspacePackage<{
        AssistantPolicyService: new (ctx: Context, config: AssistantPolicyConfig) => AssistantPolicyService
      }>('assistant-policy')
      const policyConfigOverrides = typeof options.policy === 'object' ? options.policy : {}
      const policyConfig: AssistantPolicyConfig = {
        databasePath: policyConfigOverrides.databasePath ?? join(sharedWorkspace.rayHome, 'state', 'policy.sqlite'),
        rayHome: policyConfigOverrides.rayHome ?? sharedWorkspace.rayHome,
        toolDefaultEffect: policyConfigOverrides.toolDefaultEffect ?? 'deny',
        proposalMaintenanceIntervalMs: policyConfigOverrides.proposalMaintenanceIntervalMs ?? 0,
        ...(policyConfigOverrides.autoReview === undefined ? {} : { autoReview: policyConfigOverrides.autoReview }),
        ...(policyConfigOverrides.rules === undefined ? {} : { rules: policyConfigOverrides.rules }),
        ...(policyConfigOverrides.budgets === undefined ? {} : { budgets: policyConfigOverrides.budgets }),
      }
      await ctx.plugin(policyModule.AssistantPolicyService as never, policyConfig as never)
      policy = ctx.get('assistantPolicy' as never) as AssistantPolicyService | undefined
      await policy?.raySelf?.whenReady()
    }

    let personalMemory: PersonalMemoryService | undefined
    if (options.personalMemory) {
      const memoryModule = await loadWorkspacePackage<{
        PersonalMemoryService: new (ctx: Context, config: PersonalMemoryConfig) => PersonalMemoryService
      }>('personal-memory')
      const memOverrides = typeof options.personalMemory === 'object' ? options.personalMemory : {}
      const memConfig: PersonalMemoryConfig = {
        ...memOverrides,
        databasePath: memOverrides.databasePath ?? join(sharedWorkspace.rayHome, 'state', 'memory.sqlite'),
      }
      await ctx.plugin(memoryModule.PersonalMemoryService as never, memConfig as never)
      personalMemory = ctx.get('personalMemory' as never) as PersonalMemoryService | undefined
    }

    let proactive: AssistantProactiveService | undefined
    if (options.proactive) {
      const proactiveModule = await loadWorkspacePackage<{
        AssistantProactiveService: new (ctx: Context, config: AssistantProactiveConfig) => AssistantProactiveService
      }>('assistant-proactive')
      const proactiveOverrides = typeof options.proactive === 'object' ? options.proactive : {}
      const proactiveConfig: AssistantProactiveConfig = {
        ...proactiveOverrides,
        databasePath: proactiveOverrides.databasePath ?? join(sharedWorkspace.rayHome, 'state', 'proactive.sqlite'),
        profiles: proactiveOverrides.profiles ?? [],
      }
      await ctx.plugin(proactiveModule.AssistantProactiveService as never, proactiveConfig as never)
      proactive = ctx.get('assistantProactive' as never) as AssistantProactiveService | undefined
    }

    if (options.hotplug && options.verifier !== false) {
      const verifierModule = await loadWorkspacePackage<{
        AssistantVerifierService: new (ctx: Context, cfg: Record<string, unknown>) => { whenReady?: () => Promise<void> }
      }>('assistant-verifier')
      await ctx.plugin(verifierModule.AssistantVerifierService as never, {
        databasePath: join(sharedWorkspace.rayHome, 'state', 'assistant-verifier', 'verification.sqlite'),
        tickIntervalMs: 0,
        authorities: [],
        profiles: [],
        requireAcceptance: false,
        ...(typeof options.verifier === 'object' ? options.verifier : {}),
      } as never)
      const verifierSvc = ctx.get('assistantVerifier' as never) as { whenReady?: () => Promise<void> } | undefined
      await verifierSvc?.whenReady?.()
    }

    let hotplug: RayStatefulHotplugRuntime | undefined
    if (options.hotplug) {
      const controlPlaneModule = await loadWorkspacePackage<{
        RayStatefulHotplugService: new (ctx: Context) => RayStatefulHotplugService
      }>('plugin-control-plane')
      await ctx.plugin(controlPlaneModule.RayStatefulHotplugService as never, undefined as never)
      const hotplugService = ctx.get('rayHotplug' as never) as RayStatefulHotplugService | undefined
      await hotplugService?.whenReady()
      hotplug = hotplugService?.getRuntime()
      currentHotplug = hotplug
    }

    const providers = options.providers ?? ['mock']
    const sends: OutboundIntent[] = []
    let delivery: AssistantDeliveryService | undefined
    if (options.delivery) {
      const deliveryModule = await loadWorkspacePackage<{
        AssistantDeliveryService: new (ctx: Context, config: AssistantDeliveryConfig) => AssistantDeliveryService
      }>('assistant-delivery')
      const rawDeliveryOverrides = typeof options.delivery === 'object' ? options.delivery : {}
      const { registerLarkStub, ...deliveryOverrides } = rawDeliveryOverrides
      const deliveryConfig: AssistantDeliveryConfig = {
        ...deliveryOverrides,
        databasePath: deliveryOverrides.databasePath ?? join(sharedWorkspace.stateDir, 'delivery.sqlite'),
        spoolPath: deliveryOverrides.spoolPath ?? join(sharedWorkspace.stateDir, 'spool'),
        schedulerEnabled: deliveryOverrides.schedulerEnabled ?? false,
        defaultWorkspace: deliveryOverrides.defaultWorkspace ?? sharedWorkspace.workspace,
        defaultAgentPreset: deliveryOverrides.defaultAgentPreset ?? 'standard',
        agentProvider: deliveryOverrides.agentProvider ?? providers[0] ?? 'mock',
        agentModel: deliveryOverrides.agentModel ?? 'ray-fast',
      }
      await ctx.plugin(deliveryModule.AssistantDeliveryService as never, deliveryConfig as never)
      delivery = ctx.get('assistantDelivery' as never) as AssistantDeliveryService | undefined
      if (delivery !== undefined && registerLarkStub !== false) {
        const larkAdapter: DeliveryAdapter = {
          channel: 'lark',
          account: 'bot-1',
          capabilities: {
            reconcileUnknownSend: false,
            receipts: [],
            formats: ['plain', 'markdown'],
            textAttachments: true,
          },
          start: async () => {},
          send: async intent => {
            sends.push(intent)
            return {
              outcome: 'accepted',
              providerMessageId: `om_${createHash('sha256').update(intent.idempotencyKey).digest('hex').slice(0, 24)}`,
            }
          },
        }
        await delivery.registerAdapter(larkAdapter)
      }
    }

    let ownerConsole: OwnerConsoleHandle | undefined
    if (options.ownerConsole) {
      const consoleModule = await loadWorkspacePackage<{
        apply: (ctx: Context, input: OwnerConsoleConfig) => void
        inject?: readonly string[]
        Config?: unknown
      }>('owner-console')
      const consoleOverrides = typeof options.ownerConsole === 'object' ? options.ownerConsole : {}
      await ctx.plugin(consoleModule as never, {
        feishuAppId: consoleOverrides.feishuAppId ?? '',
      } as never)
      ownerConsole = ctx.get('ownerConsole' as never) as OwnerConsoleHandle | undefined
    }

    const bootContext: RayHarnessBootContext = {
      phase: phaseNumber,
      ctx,
      workspace: sharedWorkspace,
      profileDir,
      savedSessions,
      sends,
      ...(dreamingMock === undefined ? {} : { dreamingMock }),
      ...(policy === undefined ? {} : { policy }),
      ...(delivery === undefined ? {} : { delivery }),
      ...(personalMemory === undefined ? {} : { personalMemory }),
      ...(proactive === undefined ? {} : { proactive }),
      ...(hotplug === undefined ? {} : { hotplug }),
      ...(ownerConsole === undefined ? {} : { ownerConsole }),
    }

    if (options.beforeAgentLoop !== undefined) {
      await options.beforeAgentLoop(bootContext)
    }

    ctx.llm.registerAdapter([...providers], createScriptedLlmAdapter(options.llmStream, phaseNumber))
    await ctx.plugin(AgentLoop, { agents: [] })

    return {
      ...bootContext,

      async restartHarness(overrides?: Partial<RayCordisHarnessOptions>): Promise<RayCordisHarness> {
        if (disposedAll) {
          throw new Error('createRayCordisHarness: cannot restart after disposeAll()')
        }
        await disposeActivePhase()
        currentOptions = { ...currentOptions, ...overrides }
        currentPhase += 1
        return bootPhase(currentPhase, currentOptions)
      },

      disposeAll,
    }
  }

  currentPhase = 1
  try {
    return await bootPhase(currentPhase, currentOptions)
  } catch (error) {
    await disposeAll().catch(() => {})
    throw error
  }
}
