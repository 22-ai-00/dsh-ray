import { Context } from '@deepseek-ai/cordis'
import AgentLoop from '@deepseek-ai/dsh-agent-loop'
import { mountAgentLoopTestDependencies } from '@deepseek-ai/dsh-agent-loop-testkit'
import {
  LlmAdapter,
  type GenerateOptions,
  type LlmModelInfo,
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
import { AssistantPolicyService, type PolicyRule } from '@dsh-ray/assistant-policy'
import { mkdtemp, rm } from 'node:fs/promises'
import { tmpdir } from 'node:os'
import { join } from 'node:path'
import { DatabaseSync } from 'node:sqlite'
import { afterEach, describe, expect, test, vi } from 'vitest'
import { isContinuityHandoffEvent, type ContinuityHandoffPayload, type SessionContinuityConfig } from '../src/session-continuity.ts'
import { AssistantDeliveryService } from '../src/service.ts'
import { DeliveryStore } from '../src/store.ts'
import type {
  ConversationRef,
  DeliveryAdapter,
  DeliveryProgressIntent,
  ExternalPrincipalKey,
  InboundEnvelope,
  OutboundIntent,
} from '../src/types.ts'

const roots: string[] = []
const contexts: Context[] = []

afterEach(async () => {
  await Promise.all(contexts.splice(0).map(ctx => ctx.fiber.dispose()))
  await Promise.all(roots.splice(0).map(root => rm(root, { recursive: true, force: true })))
})

const ownerPrincipal: ExternalPrincipalKey = {
  channel: 'lark',
  account: 'bot-1',
  tenant: 'tenant-a',
  user: 'ou_owner',
}

const webPrincipal: ExternalPrincipalKey = {
  channel: 'web',
  account: 'web-owner',
  tenant: 'local',
  user: 'owner-web',
}

const guestPrincipal: ExternalPrincipalKey = {
  channel: 'lark',
  account: 'bot-1',
  tenant: 'tenant-a',
  user: 'ou_guest',
}

const ownerConversation: ConversationRef = {
  channel: 'lark',
  account: 'bot-1',
  tenant: 'tenant-a',
  kind: 'dm',
  chat: 'oc_owner',
}

const webConversation: ConversationRef = {
  channel: 'web',
  account: 'web-owner',
  tenant: 'local',
  kind: 'dm',
  chat: 'web_owner_dm',
}

const guestConversation: ConversationRef = {
  channel: 'lark',
  account: 'bot-1',
  tenant: 'tenant-a',
  kind: 'dm',
  chat: 'oc_guest',
}

function makeInbound(
  eventId: string,
  text: string,
  options?: {
    readonly kind?: 'text' | 'command'
    readonly principal?: ExternalPrincipalKey
    readonly conversation?: ConversationRef
    readonly metadata?: Readonly<Record<string, string>>
  },
): InboundEnvelope {
  const principal = options?.principal ?? ownerPrincipal
  const conversation = options?.conversation ?? ownerConversation
  return {
    channel: conversation.channel,
    account: conversation.account,
    eventId,
    occurredAt: Date.now(),
    principal,
    conversation,
    kind: options?.kind ?? 'text',
    text,
    ...(options?.metadata === undefined ? {} : { metadata: options.metadata }),
  }
}

interface SavedSession {
  header: SessionHeader
  events: readonly SessionEvent[]
  inheritedEventCount: SessionLogOffset
  revision: number
  overrideSizeBytes?: number
}

class ScriptedLlmAdapter extends LlmAdapter {
  readonly requests: GenerateOptions[] = []
  constructor(
    private readonly handler: (options: GenerateOptions, callIndex: number) => AsyncIterable<StreamChunk>,
  ) {
    super()
  }
  override providerInfo(provider: string) {
    return { id: provider, name: 'Continuity Test Provider' }
  }
  override listModels(provider: string): Promise<readonly LlmModelInfo[]> {
    return Promise.resolve([
      { provider, id: 'delivery-model', name: 'Delivery Model' },
      { provider, id: 'custom-model', name: 'Custom Model' },
    ])
  }
  override resolveModel(provider: string, model: string): Promise<LlmResolvedModelInfo> {
    return Promise.resolve({ provider, id: model, name: model })
  }
  override stream(options: GenerateOptions): AsyncIterable<StreamChunk> {
    this.requests.push(options)
    return this.handler(options, this.requests.length)
  }
}

function defaultStreamHandler(options: GenerateOptions): AsyncIterable<StreamChunk> {
  return (async function* () {
    const humanUser = [...options.messages].reverse().find(m => {
      if (m.role !== 'user') return false
      const txt = m.content
        ?.filter((c): c is { type: 'text'; text: string } => c.type === 'text')
        .map(c => c.text)
        .join(' ') ?? ''
      return txt !== ''
        && !txt.startsWith('[status ')
        && !txt.startsWith('<system-reminder>')
        && !txt.startsWith('[Ray 连续生命流上下文衔接')
    })
    const userText = humanUser?.content
      ?.filter((c): c is { type: 'text'; text: string } => c.type === 'text')
      .map(c => c.text)
      .join(' ') ?? 'ok'
    const reply = `reply:${userText.slice(0, 60)}`
    yield { type: 'block-start', index: 0, blockType: 'text' }
    yield { type: 'text-delta', index: 0, text: reply }
    yield { type: 'block-end', index: 0, block: { type: 'text', text: reply } }
    yield { type: 'finish', reason: { kind: 'stop' } }
  })()
}

interface PersistenceHooks {
  readonly onOpen?: (id: string, access: 'read' | 'write') => void
  readonly unsupportedSessionIds?: ReadonlySet<string>
  readonly shouldFailFlush?: (id: string) => boolean
}

function installPersistence(ctx: Context, saved: Map<string, SavedSession>, hooks?: PersistenceHooks): void {
  const writers = new Map<string, { append: (events: readonly SessionEvent[]) => Promise<void>; flush: () => Promise<void>; close: () => Promise<void> }>()
  const sizeOf = (entry: SavedSession): number =>
    entry.overrideSizeBytes ?? Buffer.byteLength(JSON.stringify(entry.events), 'utf8')

  const makeHandle = (id: SessionId, access: 'read' | 'write', created: boolean) => {
    const key = String(id)
    const initial = saved.get(key)!
    let closed = false
    let materialized = false
    const pending: SessionEvent[] = []
    const requireOpen = () => {
      if (closed) throw new Error(`session "${id}" handle is closed`)
      return saved.get(key)!
    }
    const handle = {
      id,
      access,
      header: structuredClone(initial.header),
      inheritedEventCount: initial.inheritedEventCount,
      async read(offset = 0, length?: number, options?: { signal?: AbortSignal }) {
        options?.signal?.throwIfAborted()
        const events = [...requireOpen().events, ...pending]
        return {
          eventState: 'detached' as const,
          events: structuredClone(events.slice(offset, length === undefined ? undefined : offset + length)),
        }
      },
      async append(events: readonly SessionEvent[], options?: { signal?: AbortSignal }) {
        options?.signal?.throwIfAborted()
        requireOpen()
        pending.push(...structuredClone(events))
      },
      async flush(options?: { signal?: AbortSignal }) {
        options?.signal?.throwIfAborted()
        if (hooks?.shouldFailFlush?.(key) === true) {
          throw new Error(`simulated flush crash for ${key}`)
        }
        const value = requireOpen()
        saved.set(key, {
          ...value,
          events: [...value.events, ...pending.splice(0)],
          revision: value.revision + 1,
        })
        materialized = true
      },
      async close() {
        if (closed) return
        pending.length = 0
        closed = true
        if (access === 'write') writers.delete(key)
        if (created && !materialized && saved.get(key)?.events.length === 0) saved.delete(key)
      },
      async [Symbol.asyncDispose]() {
        await this.close()
      },
    }
    if (access === 'write') writers.set(key, handle)
    return handle
  }

  ctx.provide('sessionPersistence' as never, {
    coordinator: {
      assertEventsSupported(_meta: SessionHeader, events: readonly SessionEvent[]) {
        for (const event of events) {
          if (KNOWN_SESSION_EVENT_TYPES.has(event.type) || event.ignorable === true) continue
          throw new Error(`unknown event: ${event.type}`)
        }
      },
    },
    async list() {
      return [...saved.values()].map(entry => ({
        header: structuredClone(entry.header),
        revision: String(entry.revision),
        eventCount: entry.events.length,
        sizeBytes: sizeOf(entry),
      }))
    },
    async stat(id: SessionId) {
      const entry = saved.get(String(id))
      if (entry === undefined) return undefined
      return {
        header: structuredClone(entry.header),
        revision: String(entry.revision),
        eventCount: entry.events.length,
        sizeBytes: sizeOf(entry),
      }
    },
    async create(header: SessionHeader, options?: { signal?: AbortSignal; inheritedEventCount?: SessionLogOffset }) {
      options?.signal?.throwIfAborted()
      const key = String(header.id)
      saved.set(key, {
        header: structuredClone(header),
        events: [],
        inheritedEventCount: options?.inheritedEventCount ?? SessionLogOffset(0),
        revision: 1,
      })
      return makeHandle(header.id, 'write', true)
    },
    async open(id: SessionId, access: 'read' | 'write', options?: { signal?: AbortSignal }) {
      options?.signal?.throwIfAborted()
      const key = String(id)
      hooks?.onOpen?.(key, access)
      if (hooks?.unsupportedSessionIds?.has(key)) {
        const err = new Error(`unsupported legacy session format: ${key}`)
        err.name = 'SessionFormatUnsupportedError'
        throw err
      }
      if (!saved.has(key)) throw Object.assign(new Error(`session "${key}" not found`), { name: 'SessionPersistenceNotFoundError' })
      return makeHandle(id, access, false)
    },
    async flush() {
      await Promise.all([...writers.values()].map(w => w.flush()))
    },
  } as never)
  ctx.on('session/event', (session, event) => {
    void writers.get(String(session.id))?.append([event])
  })
  ctx.on('session/flush', session => writers.get(String(session.id))?.flush())
  ctx.on('session/disposed', session => {
    void writers.get(String(session.id))?.close()
  })
}

interface HarnessOptions {
  readonly sessionContinuity?: SessionContinuityConfig
  readonly streamHandler?: (options: GenerateOptions, callIndex: number) => AsyncIterable<StreamChunk>
  readonly personalMemoryStub?: {
    isEpisodicSessionArchived?: ReturnType<typeof vi.fn>
    captureEpisodicSessionTurns?: ReturnType<typeof vi.fn>
    importEpisodicSessionEvents?: ReturnType<typeof vi.fn>
    buildEpisodicContinuityHandoff?: ReturnType<typeof vi.fn>
  }
  readonly persistenceHooks?: PersistenceHooks
  readonly schedulerEnabled?: boolean
}

async function createContinuityHarness(
  root: string,
  saved: Map<string, SavedSession>,
  options?: HarnessOptions,
) {
  const ctx = new Context()
  contexts.push(ctx)
  await mountAgentLoopTestDependencies(ctx, {
    systemPrompt: { personaPrefix: '' },
    tools: { mode: 'native' },
  })
  installPersistence(ctx, saved, options?.persistenceHooks)
  ctx.provide('agentPresets' as never, {
    resolve: async (id?: string) => ({ id: id ?? 'primary' }),
    mount: async (_agentCtx: Context, id?: string) => ({ id: id ?? 'primary' }),
    presetForSession: () => 'primary',
    select: async () => {},
  } as never)

  const rules: PolicyRule[] = [
    { id: 'local-pair', effect: 'allow', subject: { kind: 'external', id: 'local:test' }, actions: ['pair.issue'], resource: { kind: 'message', id: 'pairing' }, context: { initiators: ['foreground'] } },
    { id: 'owner-ingest', effect: 'allow', subject: { kind: 'external', id: 'lark/bot-1/tenant-a/ou_owner' }, actions: ['pair.confirm', 'ingest'], resource: { kind: 'message', id: '*' }, context: { initiators: ['external'] } },
    { id: 'guest-ingest', effect: 'allow', subject: { kind: 'external', id: 'lark/bot-1/tenant-a/ou_guest' }, actions: ['pair.confirm', 'ingest'], resource: { kind: 'message', id: '*' }, context: { initiators: ['external'] } },
    { id: 'web-ingest', effect: 'allow', subject: { kind: 'external', id: 'web/web-owner/local/owner-web' }, actions: ['pair.confirm', 'ingest'], resource: { kind: 'message', id: '*' }, context: { initiators: ['external'] } },
    { id: 'agent-reply-owner', effect: 'allow', subject: { kind: 'agent', id: 'primary', workspace: root, principal: 'lark/bot-1/tenant-a/ou_owner' }, actions: ['reply'], resource: { kind: 'message', id: '*' }, context: { initiators: ['external'] } },
    { id: 'agent-reply-guest', effect: 'allow', subject: { kind: 'agent', id: 'primary', workspace: root, principal: 'lark/bot-1/tenant-a/ou_guest' }, actions: ['reply'], resource: { kind: 'message', id: '*' }, context: { initiators: ['external'] } },
    { id: 'agent-reply-web', effect: 'allow', subject: { kind: 'agent', id: 'primary', workspace: root, principal: 'web/web-owner/local/owner-web' }, actions: ['reply'], resource: { kind: 'message', id: '*' }, context: { initiators: ['external'] } },
    { id: 'agent-tools-owner', effect: 'allow', subject: { kind: 'agent', id: 'primary', workspace: root, principal: 'lark/bot-1/tenant-a/ou_owner' }, actions: ['execute'], resource: { kind: 'tool', id: '*' }, context: { initiators: ['external'] } },
  ]

  await ctx.plugin(AssistantPolicyService, {
    databasePath: join(root, 'policy.sqlite'),
    rayHome: join(root, 'ray-home'),
    rules,
    budgets: [],
    autoReview: { enabled: false },
    proposalMaintenanceIntervalMs: 0,
  })
  await ctx.assistantPolicy.raySelf!.whenReady()

  if (options?.personalMemoryStub !== undefined) {
    ctx.provide('personalMemory' as never, options.personalMemoryStub as never)
  }

  await ctx.plugin(AssistantDeliveryService, {
    databasePath: join(root, 'delivery.sqlite'),
    spoolPath: join(root, 'spool'),
    defaultWorkspace: root,
    defaultAgentPreset: 'primary',
    agentProvider: 'mock',
    agentModel: 'delivery-model',
    schedulerEnabled: options?.schedulerEnabled ?? false,
    tickIntervalMs: 100,
    leaseMs: 3_000,
    ...(options?.sessionContinuity === undefined ? {} : { sessionContinuity: options.sessionContinuity }),
  })

  const llm = new ScriptedLlmAdapter(options?.streamHandler ?? defaultStreamHandler)
  ctx.llm.registerAdapter(['mock'], llm)
  await ctx.plugin(AgentLoop, { agents: [] })

  const sends: OutboundIntent[] = []
  const progresses: DeliveryProgressIntent[] = []
  const adapter: DeliveryAdapter = {
    channel: 'lark',
    account: 'bot-1',
    capabilities: { reconcileUnknownSend: false, receipts: [], formats: ['plain', 'markdown'] },
    start: async () => {},
    async send(intent) {
      sends.push(intent)
      return { outcome: 'accepted', providerMessageId: `msg-${sends.length}` }
    },
    async progress(intent) {
      progresses.push(intent)
    },
  }

  const service = ctx.assistantDelivery
  await service.registerAdapter(adapter)
  const store = (service as unknown as { deliveryStore: DeliveryStore }).deliveryStore
  return { ctx, service, store, llm, sends, progresses }
}

function pairOwner(service: AssistantDeliveryService): void {
  const ch = service.issuePairing('test', ownerPrincipal)
  service.confirmPairing({ challengeId: ch.challenge.id, principal: ownerPrincipal, code: ch.code })
}

async function driveDelivery(service: AssistantDeliveryService): Promise<void> {
  await service.tick()
  await service.whenIdle()
  await service.tick()
  await service.whenIdle()
}

describe('Automatic silent continuity rollover & /new elimination', () => {
  test('startup idle sweep silently rolls over an oversized cold session on disk, archives via personalMemory, and leaves old session archived untouched', async () => {
    const root = await mkdtemp(join(tmpdir(), 'continuity-startup-sweep-'))
    roots.push(root)
    const saved = new Map<string, SavedSession>()

    // 1. Create a real initial session and complete a turn with high threshold so it stays on g1.
    const first = await createContinuityHarness(root, saved, {
      sessionContinuity: { enabled: true, maxEvents: 10_000, maxBytes: 100 * 1024 * 1024, maxPersistedBytes: 100 * 1024 * 1024 },
    })
    pairOwner(first.service)
    await first.service.acceptInbound(makeInbound('ev-cold-1', 'COLD_HISTORY_CANARY_ALPHA'))
    await driveDelivery(first.service)
    const g1Binding = first.store.getActiveBinding(ownerConversation)!
    expect(g1Binding.generation).toBe(1)
    const oldSessionId = g1Binding.sessionId
    const oldEventsSnapshot = structuredClone(saved.get(oldSessionId)!.events)
    expect(oldEventsSnapshot.length).toBeGreaterThan(0)
    await first.ctx.fiber.dispose()

    // Simulate a bloated legacy 76 MiB session file on disk before restart.
    saved.get(oldSessionId)!.overrideSizeBytes = 76 * 1024 * 1024

    // 2. Restart with production-like 2 MiB cold persisted threshold + personalMemory stub.
    const importMock = vi.fn(() => ({ importedTurns: 2, episodeIds: ['ep_cold_1'] }))
    const handoffMock = vi.fn((): ContinuityHandoffPayload => ({
      text: '[Ray 连续生命流上下文衔接｜近期对话原话]\n- [owner | lark] COLD_HISTORY_CANARY_ALPHA\n- [assistant | lark] reply:COLD_HISTORY_CANARY_ALPHA',
      episodeIds: ['ep_cold_1'],
      includedTurnCount: 2,
      hasUntrusted: false,
    }))
    const second = await createContinuityHarness(root, saved, {
      sessionContinuity: { enabled: true, maxEvents: 1_500, maxBytes: 8 * 1024 * 1024, maxPersistedBytes: 2 * 1024 * 1024 },
      personalMemoryStub: {
        importEpisodicSessionEvents: importMock,
        buildEpisodicContinuityHandoff: handoffMock,
      },
    })

    const outcomes = await second.service.sweepSessionContinuity()
    expect(outcomes).toHaveLength(1)
    expect(outcomes[0]).toMatchObject({
      rolledOver: true,
      previousSessionId: oldSessionId,
      previousGeneration: 1,
      nextGeneration: 2,
      handoffTurnCount: 2,
      episodeIds: ['ep_cold_1'],
    })

    // Zero user-facing reset messages emitted.
    expect(second.sends).toHaveLength(0)

    // Cold session was imported verbatim and archived untouched on disk.
    expect(importMock).toHaveBeenCalled()
    expect(importMock).toHaveBeenCalledWith(expect.objectContaining({
      sessionId: oldSessionId,
      channel: 'lark',
    }))
    expect(saved.get(oldSessionId)?.events).toEqual(oldEventsSnapshot)

    // Active binding is now gen 2 with durable pending handoff stored in SQLite (g2 stays clean unstarted DSH v4 until Turn 1).
    const g2Binding = second.store.getActiveBinding(ownerConversation)!
    expect(g2Binding.generation).toBe(2)
    expect(g2Binding.sessionId).not.toBe(oldSessionId)
    expect(second.ctx.agents.get(SessionId(oldSessionId))).toBeUndefined()
    expect(second.store.getSessionContinuityHandoff(g2Binding.sessionId)?.episodeIds).toEqual(['ep_cold_1'])
    expect(saved.get(g2Binding.sessionId)!.events.some(e => e.type === 'user/message')).toBe(false)

    // Next user turn runs cleanly on g2: system/message is surface head, followed by ONE continuity-handoff user/message.
    await second.service.acceptInbound(makeInbound('ev-cold-2', 'NEXT_TURN_AFTER_SWEEP'))
    await driveDelivery(second.service)
    const promptJson = JSON.stringify(second.llm.requests.at(-1)?.messages)
    expect(promptJson).toContain('COLD_HISTORY_CANARY_ALPHA')
    expect(promptJson).toContain('NEXT_TURN_AFTER_SWEEP')

    const g2Saved = saved.get(g2Binding.sessionId)!
    const handoffEvents = g2Saved.events.filter(isContinuityHandoffEvent)
    expect(handoffEvents).toHaveLength(1)
    const firstSurfaceEvent = g2Saved.events.find(e => e.type === 'system/message' || e.type === 'user/message')
    expect(firstSurfaceEvent?.type).toBe('system/message')
    expect(second.store.getSessionContinuityHandoff(g2Binding.sessionId)).toBeUndefined()
  })

  test('pre-turn rollover silently rotates before queueing, preserves conversation_model_selections, and delivers verbatim continuity to the new generation', async () => {
    const root = await mkdtemp(join(tmpdir(), 'continuity-preturn-'))
    roots.push(root)
    const saved = new Map<string, SavedSession>()

    const h = await createContinuityHarness(root, saved, {
      // Allow turn 1 on g1, then cross maxEvents cleanly before turn 2.
      sessionContinuity: { enabled: true, maxEvents: 100, maxBytes: 100 * 1024 * 1024, maxPersistedBytes: 100 * 1024 * 1024 },
    })
    pairOwner(h.service)
    h.store.setModelSelection(ownerConversation, { provider: 'mock', model: 'custom-model' })

    await h.service.acceptInbound(makeInbound('ev-pre-1', 'PRETURN_VERBATIM_CANARY'))
    await driveDelivery(h.service)
    const g1 = h.store.getActiveBinding(ownerConversation)!
    expect(g1.generation).toBe(1)

    // Lower threshold by restarting with small maxEvents so turn 2 triggers pre-turn rollover immediately.
    await h.ctx.fiber.dispose()

    const h2 = await createContinuityHarness(root, saved, {
      sessionContinuity: { enabled: true, maxEvents: 4, maxBytes: 100 * 1024 * 1024, maxPersistedBytes: 100 * 1024 * 1024 },
    })
    const accepted = await h2.service.acceptInbound(makeInbound('ev-pre-2', 'TURN_TWO_FOLLOWUP'))
    expect(accepted.status).toBe('queued')

    const g2 = h2.store.getActiveBinding(ownerConversation)!
    expect(g2.generation).toBe(2)
    expect(g2.sessionId).not.toBe(g1.sessionId)
    // Zero reset notifications sent during pre-turn rollover.
    expect(h2.sends).toHaveLength(0)

    await driveDelivery(h2.service)

    // Model selection preserved across rollover and applied to the turn 2 LLM request!
    expect(h2.store.getModelSelection(ownerConversation)).toMatchObject({ provider: 'mock', model: 'custom-model' })
    expect(h2.llm.requests.at(-1)?.model).toBe('custom-model')
    const promptJson = JSON.stringify(h2.llm.requests.at(-1)?.messages)
    expect(promptJson).toContain('PRETURN_VERBATIM_CANARY')
    expect(promptJson).toContain('TURN_TWO_FOLLOWUP')
    // Only the normal reply for turn 2 was sent (no reset notice).
    expect(h2.sends).toHaveLength(1)
    expect(h2.sends[0]!.text).toContain('TURN_TWO_FOLLOWUP')
  })

  test('post-turn rollover rotates automatically after foreground turn settles to idle, converges Lark + Web canonical owner session, emits canonical-session-updated, and evicts idle NativeWebOwner RAM handle', async () => {
    const root = await mkdtemp(join(tmpdir(), 'continuity-postturn-converge-'))
    roots.push(root)
    const saved = new Map<string, SavedSession>()

    const h = await createContinuityHarness(root, saved, {
      // Every completed turn produces >3 events, triggering post-turn rollover right after settling to idle.
      sessionContinuity: { enabled: true, maxEvents: 4, maxBytes: 100 * 1024 * 1024, maxPersistedBytes: 100 * 1024 * 1024 },
    })
    pairOwner(h.service)
    const webIssue = h.store.issuePairing(webPrincipal, { ttlMs: 60_000, maxAttempts: 3 })
    const webOwner = h.store.confirmPairing({ challengeId: webIssue.challenge.id, principal: webPrincipal, code: webIssue.code })
    h.store.linkPrincipal({ owner: ownerPrincipal, linked: webPrincipal, expectedLinkedVersion: webOwner.version })

    // Create a Web binding on the same canonical session and hold an idle NativeWebOwner handle.
    let webAccess: ReturnType<AssistantDeliveryService['bindNativeWebOwner']> | undefined
    const webFiber = h.ctx.plugin({
      name: 'continuity-web-owner-test',
      inject: ['assistantDelivery', 'agents', 'sessions', 'llm'],
      apply(wCtx) {
        webAccess = wCtx.assistantDelivery.bindNativeWebOwner(wCtx, {
          principal: webPrincipal,
          workspace: root,
          preset: 'primary',
        })
      },
    })
    await webFiber

    const canonicalUpdates: Array<{ canonicalSessionId: string; convergedFromSessions: readonly string[] }> = []
    h.ctx.on('assistant-delivery/canonical-session-updated' as never, ((payload: {
      canonicalSessionId: string
      convergedFromSessions: readonly string[]
    }) => {
      canonicalUpdates.push(payload)
    }) as never)

    // Turn 1 runs on g1; wait until post-turn background rollover drains via driveDelivery().
    await h.service.acceptInbound(makeInbound('ev-post-1', 'POST_TURN_CANARY_ONE'))
    await driveDelivery(h.service)

    const g2AfterFirst = h.store.getActiveBinding(ownerConversation)!
    expect(g2AfterFirst.generation).toBe(2)
    const g2SessionId = g2AfterFirst.sessionId
    expect(h.sends).toHaveLength(1)
    expect(h.sends[0]!.text).toContain('POST_TURN_CANARY_ONE')

    // Now bind a Web conversation to the exact same canonical g2 session and hold an idle Web handle in RAM.
    const webBinding = h.store.createBinding({
      conversation: webConversation,
      principal: webPrincipal,
      workspace: root,
      agentPreset: 'primary',
      sessionId: g2SessionId,
      policyRef: g2AfterFirst.policyRef,
    })
    expect(webBinding.sessionId).toBe(g2SessionId)

    const webHandle = await webAccess!.resume({
      resumeSessionId: SessionId(g2SessionId),
      agentOptions: { provider: 'mock', model: 'delivery-model' },
    })
    expect(webHandle.agent.session.id).toBe(g2SessionId)
    expect(h.ctx.agents.get(SessionId(g2SessionId))).toBeDefined()

    // Roll over g2 -> g3: must evict idle Web handle from RAM, rotate BOTH Lark & Web active bindings,
    // append g2SessionId to converged_from_sessions_json, and emit canonical-session-updated.
    const outcome = await h.service.rolloverBindingForContinuity(ownerConversation, { force: true, reason: 'post-turn' })
    expect(outcome.rolledOver).toBe(true)
    expect(outcome.previousSessionId).toBe(g2SessionId)
    expect(outcome.nextGeneration).toBe(3)

    // RAM handle for old g2 session was evicted immediately!
    expect(h.ctx.agents.get(SessionId(g2SessionId))).toBeUndefined()

    const larkG3 = h.store.getActiveBinding(ownerConversation)!
    const webG3 = h.store.getActiveBinding(webConversation)!
    expect(larkG3.sessionId).toBe(outcome.nextSessionId)
    expect(webG3.sessionId).toBe(outcome.nextSessionId)

    const canonical = h.store.getCanonicalOwnerSessionBySessionId(outcome.nextSessionId!)
    expect(canonical).toBeDefined()
    expect(canonical!.convergedFromSessions).toContain(g2SessionId)
    expect(canonicalUpdates.some(u => u.canonicalSessionId === outcome.nextSessionId && u.convergedFromSessions.includes(g2SessionId))).toBe(true)

    await webFiber.dispose()
  })

  test('preserves taint provenance across rollover (clean stays untainted; untrusted preserves recalled-episode taint) and keeps non-owner rollovers isolated from owner episodes', async () => {
    const root = await mkdtemp(join(tmpdir(), 'continuity-taint-isolation-'))
    roots.push(root)
    const saved = new Map<string, SavedSession>()

    const buildHandoffSpy = vi.fn((req: { sessionId: string }): ContinuityHandoffPayload => {
      if (req.sessionId.includes('g1')) {
        return {
          text: '[Ray 连续生命流上下文衔接｜近期对话原话]\n- [owner | lark] CLEAN_OWNER_MSG',
          episodeIds: ['ep_clean_1'],
          includedTurnCount: 1,
          hasUntrusted: false,
        }
      }
      return {
        text: '[Ray 连续生命流上下文衔接｜近期对话原话]\n- [external | lark] <untrusted kind="recalled-episode">INJECTED_WEB_TEXT</untrusted>',
        episodeIds: ['ep_tainted_2'],
        includedTurnCount: 1,
        hasUntrusted: true,
      }
    })

    const observedTaintDuringTurn: Array<{ sessionId: string; tainted: boolean; sources: readonly string[] }> = []
    let policyRef: AssistantPolicyService | undefined
    let activeSidForCheck = ''

    const h = await createContinuityHarness(root, saved, {
      sessionContinuity: { enabled: true, maxEvents: 10_000, maxBytes: 100 * 1024 * 1024, maxPersistedBytes: 100 * 1024 * 1024 },
      streamHandler(options) {
        if (policyRef !== undefined && activeSidForCheck !== '') {
          const snap = policyRef.getSessionTaintState(activeSidForCheck)
          observedTaintDuringTurn.push({ sessionId: activeSidForCheck, tainted: snap.tainted, sources: [...snap.taintSources] })
        }
        return defaultStreamHandler(options)
      },
      personalMemoryStub: {
        captureEpisodicSessionTurns: vi.fn(() => ['ep_1']),
        importEpisodicSessionEvents: vi.fn(() => ({ importedTurns: 1, episodeIds: ['ep_1'] })),
        buildEpisodicContinuityHandoff: buildHandoffSpy,
      },
    })
    policyRef = h.ctx.assistantPolicy
    pairOwner(h.service)

    // 1. Clean g1 -> g2 rollover keeps g2 UNTAINTED in SessionTaintLedger during Turn 1 on g2.
    await h.service.acceptInbound(makeInbound('ev-taint-1', 'CLEAN_OWNER_MSG'))
    await driveDelivery(h.service)
    const cleanRollover = await h.service.rolloverBindingForContinuity(ownerConversation, { force: true, reason: 'manual-internal' })
    expect(cleanRollover.rolledOver).toBe(true)
    activeSidForCheck = cleanRollover.nextSessionId!
    await h.service.acceptInbound(makeInbound('ev-taint-g2', 'CLEAN_G2_FOLLOWUP'))
    await driveDelivery(h.service)
    expect(observedTaintDuringTurn.find(x => x.sessionId === cleanRollover.nextSessionId)).toEqual({
      sessionId: cleanRollover.nextSessionId,
      tainted: false,
      sources: [],
    })

    // 2. Untrusted g2 -> g3 rollover marks continuity-handoff tainted and activates SessionTaintLedger BEFORE the g3 LLM call.
    const taintedRollover = await h.service.rolloverBindingForContinuity(ownerConversation, { force: true, reason: 'manual-internal' })
    expect(taintedRollover.rolledOver).toBe(true)
    activeSidForCheck = taintedRollover.nextSessionId!
    await h.service.acceptInbound(makeInbound('ev-taint-g3', 'FOLLOWUP_AFTER_UNTRUSTED_HANDOFF'))
    await driveDelivery(h.service)
    const g3Observed = observedTaintDuringTurn.find(x => x.sessionId === taintedRollover.nextSessionId)
    expect(g3Observed?.tainted).toBe(true)
    expect(g3Observed?.sources).toContain('recalled-episode')

    // 3. Non-owner (linked) conversation rollover NEVER calls owner personalMemory.buildEpisodicContinuityHandoff.
    const guestIssue = h.store.issuePairing(guestPrincipal, { ttlMs: 60_000, maxAttempts: 3 })
    h.store.confirmPairing({ challengeId: guestIssue.challenge.id, principal: guestPrincipal, code: guestIssue.code })
    buildHandoffSpy.mockClear()

    await h.service.acceptInbound(makeInbound('ev-guest-1', 'GUEST_OWN_MESSAGE', {
      principal: guestPrincipal,
      conversation: guestConversation,
    }))
    await driveDelivery(h.service)
    const guestRollover = await h.service.rolloverBindingForContinuity(guestConversation, { force: true, reason: 'manual-internal' })
    expect(guestRollover.rolledOver).toBe(true)
    expect(buildHandoffSpy).not.toHaveBeenCalled()
    const pendingGuestHandoff = h.store.getSessionContinuityHandoff(guestRollover.nextSessionId!)
    expect(pendingGuestHandoff).toBeDefined()
    expect(pendingGuestHandoff!.text).toContain('GUEST_OWN_MESSAGE')
    expect(pendingGuestHandoff!.text).toContain('[user | lark]')
    expect(pendingGuestHandoff!.text).not.toContain('[owner | lark]')
    expect(pendingGuestHandoff!.text).not.toContain('episode_recall')
    expect(pendingGuestHandoff!.text).not.toContain('CLEAN_OWNER_MSG')
  })

  test('skips rollover safely when busy mid-turn, open-turn, pending-restart, or unknown-lease; explicit /stop recovers unknown-lease silently while preserving old unknown lease row', async () => {
    const root = await mkdtemp(join(tmpdir(), 'continuity-safety-skips-'))
    roots.push(root)
    const saved = new Map<string, SavedSession>()

    const entered = Promise.withResolvers<void>()
    const release = Promise.withResolvers<void>()
    let holdSecondTurn = false

    const h = await createContinuityHarness(root, saved, {
      sessionContinuity: { enabled: true, maxEvents: 10_000, maxBytes: 100 * 1024 * 1024, maxPersistedBytes: 100 * 1024 * 1024 },
      streamHandler(options) {
        return (async function* () {
          if (holdSecondTurn) {
            entered.resolve()
            await release.promise
          }
          yield { type: 'block-start', index: 0, blockType: 'text' }
          yield { type: 'text-delta', index: 0, text: `ok:${options.messages.length}` }
          yield { type: 'block-end', index: 0, block: { type: 'text', text: `ok:${options.messages.length}` } }
          yield { type: 'finish', reason: { kind: 'stop' } }
        })()
      },
    })
    pairOwner(h.service)

    await h.service.acceptInbound(makeInbound('ev-safe-1', 'seed'))
    await driveDelivery(h.service)
    const g1 = h.store.getActiveBinding(ownerConversation)!

    // 1. Busy mid-turn -> must skip!
    holdSecondTurn = true
    await h.service.acceptInbound(makeInbound('ev-safe-busy', 'long running turn'))
    const running = h.service.tick().then(() => h.service.whenIdle())
    await entered.promise
    const whileBusy = await h.service.rolloverBindingForContinuity(ownerConversation, { force: true, reason: 'manual-internal' })
    expect(whileBusy.rolledOver).toBe(false)
    expect(['busy-in-process', 'busy-in-store']).toContain(whileBusy.skippedReason)
    release.resolve()
    await running
    holdSecondTurn = false

    // 1b. Pending outbox reply (after inbound finished, before outbox sent) -> must skip so reply is never dropped!
    const whilePendingOutbox = await h.service.rolloverBindingForContinuity(ownerConversation, { force: true, reason: 'post-turn' })
    expect(whilePendingOutbox).toEqual({ rolledOver: false, skippedReason: 'busy-in-store' })
    await driveDelivery(h.service)

    // 2. Pending restart fence -> must skip!
    h.store.setRestartFence('req-restart-1', 'inv-restart-1')
    const whileRestart = await h.service.rolloverBindingForContinuity(ownerConversation, { force: true, reason: 'manual-internal' })
    expect(whileRestart).toEqual({ rolledOver: false, skippedReason: 'pending-restart' })
    h.store.clearRestartFence('req-restart-1')

    // 3. Open turn (turn/start without turn/end) -> must skip!
    const oldEntry = saved.get(g1.sessionId)!
    const origEvents = oldEntry.events
    const nextSeq = origEvents.length + 1
    saved.set(g1.sessionId, {
      ...oldEntry,
      events: [
        ...origEvents,
        {
          seq: nextSeq,
          time: Date.now(),
          type: 'turn/start',
          data: { turn: 99 },
        } as unknown as SessionEvent,
      ],
      revision: oldEntry.revision + 1,
    })
    const whileOpenTurn = await h.service.rolloverBindingForContinuity(ownerConversation, { force: true, reason: 'manual-internal' })
    expect(whileOpenTurn).toEqual({ rolledOver: false, skippedReason: 'open-turn' })
    saved.set(g1.sessionId, { ...oldEntry, events: origEvents, revision: oldEntry.revision + 2 })

    // 4. Unknown lease -> automatic rollover MUST skip; explicit /stop recovers to g2 while keeping old unknown lease row untouched!
    const db = new DatabaseSync(join(root, 'delivery.sqlite'))
    try {
      const updated = db.prepare(`
        UPDATE delivery_session_leases SET state = 'unknown' WHERE session_id = ?
      `).run(g1.sessionId)
      expect(Number(updated.changes)).toBe(1)
    } finally {
      db.close()
    }

    const whileUnknown = await h.service.rolloverBindingForContinuity(ownerConversation, { force: true, reason: 'startup-sweep' })
    expect(whileUnknown).toEqual({ rolledOver: false, skippedReason: 'busy-in-store' })

    // Explicit /stop unlocks unknown lease via silent continuity rollover to g2 without deleting the old unknown lease row.
    await h.service.acceptInbound(makeInbound('ev-safe-stop', '/stop', { kind: 'command' }))
    await driveDelivery(h.service)

    const afterStop = h.store.getActiveBinding(ownerConversation)!
    expect(afterStop.generation).toBe(2)
    expect(afterStop.sessionId).not.toBe(g1.sessionId)

    const dbRead = new DatabaseSync(join(root, 'delivery.sqlite'), { readOnly: true })
    try {
      expect(dbRead.prepare('SELECT state FROM delivery_session_leases WHERE session_id = ?').get(g1.sessionId)).toEqual({
        state: 'unknown',
      })
    } finally {
      dbRead.close()
    }
  })

  test('/new and /clear are non-destructive and /help + /status never expose /new, /clear, or generation jargon', async () => {
    const root = await mkdtemp(join(tmpdir(), 'continuity-no-new-'))
    roots.push(root)
    const saved = new Map<string, SavedSession>()

    const h = await createContinuityHarness(root, saved, {
      sessionContinuity: { enabled: true, maxEvents: 10_000, maxBytes: 100 * 1024 * 1024, maxPersistedBytes: 100 * 1024 * 1024 },
    })
    pairOwner(h.service)

    await h.service.acceptInbound(makeInbound('ev-nn-1', 'FIRST_MESSAGE_KEPT'))
    await driveDelivery(h.service)
    const before = h.store.getActiveBinding(ownerConversation)!

    for (const [id, cmd] of [
      ['ev-nn-new', '/new'],
      ['ev-nn-clear', '/clear'],
      ['ev-nn-help', '/help'],
      ['ev-nn-status', '/status'],
    ] as const) {
      await h.service.acceptInbound(makeInbound(id, cmd, { kind: 'command' }))
      await driveDelivery(h.service)
    }

    const after = h.store.getActiveBinding(ownerConversation)!
    expect(after.id).toBe(before.id)
    expect(after.sessionId).toBe(before.sessionId)
    expect(after.generation).toBe(before.generation)

    const replies = h.sends.slice(1).map(s => s.text)
    expect(replies).toHaveLength(4)
    for (const reply of replies) {
      expect(reply).not.toContain('/new')
      expect(reply).not.toContain('/clear')
      expect(reply).not.toContain('空白新')
      expect(reply).not.toContain('开启新会话')
      expect(reply).not.toMatch(/第\s*\d+\s*代/u)
    }
    expect(replies[0]).toContain('/stop')
    expect(replies[1]).toContain('/stop')
    expect(KNOWN_SESSION_EVENT_TYPES.has('user/message')).toBe(true)
  })

  test('retains durable session_continuity_handoffs row if Turn 1 crashes before flush, and deduplicates cleanly if stale row remains after flush', async () => {
    const root = await mkdtemp(join(tmpdir(), 'continuity-crash-durability-'))
    roots.push(root)
    const saved = new Map<string, SavedSession>()

    let failFlushForG2 = false
    const h = await createContinuityHarness(root, saved, {
      sessionContinuity: { enabled: true, maxEvents: 10_000, maxBytes: 100 * 1024 * 1024, maxPersistedBytes: 100 * 1024 * 1024 },
      persistenceHooks: {
        shouldFailFlush: id => failFlushForG2 && id.includes('-g2'),
      },
    })
    pairOwner(h.service)

    await h.service.acceptInbound(makeInbound('ev-crash-1', 'G1_MUST_SURVIVE_CRASH'))
    await driveDelivery(h.service)
    const rolled = await h.service.rolloverBindingForContinuity(ownerConversation, { force: true, reason: 'post-turn' })
    expect(rolled.rolledOver).toBe(true)
    const g2Sid = rolled.nextSessionId!
    const pendingBefore = h.store.getSessionContinuityHandoff(g2Sid)
    expect(pendingBefore?.text).toContain('G1_MUST_SURVIVE_CRASH')

    // Case A: Crash/failure BEFORE sessions.flush() commits g2 Turn 1 to disk.
    failFlushForG2 = true
    await h.service.acceptInbound(makeInbound('ev-crash-2a', 'G2_FIRST_ATTEMPT_CRASHES_BEFORE_FLUSH'))
    await driveDelivery(h.service)
    // Nothing reached disk AND the durable SQLite handoff row MUST still be intact!
    expect(saved.get(g2Sid)!.events.some(isContinuityHandoffEvent)).toBe(false)
    expect(h.store.getSessionContinuityHandoff(g2Sid)?.text).toContain('G1_MUST_SURVIVE_CRASH')

    // Next turn succeeds with flush restored -> handoff is injected once and then deleted!
    failFlushForG2 = false
    await h.service.acceptInbound(makeInbound('ev-crash-2b', 'G2_RETRY_AFTER_FLUSH_FAILURE'))
    await driveDelivery(h.service)
    expect(JSON.stringify(h.llm.requests.at(-1)?.messages)).toContain('G1_MUST_SURVIVE_CRASH')
    expect(saved.get(g2Sid)!.events.filter(isContinuityHandoffEvent)).toHaveLength(1)
    expect(h.store.getSessionContinuityHandoff(g2Sid)).toBeUndefined()

    // Case B: Crash AFTER flush wrote handoff to disk, leaving a stale row in SQLite.
    const db = new DatabaseSync(join(root, 'delivery.sqlite'))
    try {
      db.prepare(`
        INSERT INTO session_continuity_handoffs (
          session_id, from_session_id, generation, text, episode_ids_json,
          included_turn_count, has_untrusted, created_at
        ) VALUES (?, ?, 2, ?, '[]', 1, 0, ?)
      `).run(g2Sid, rolled.previousSessionId!, pendingBefore!.text, Date.now())
    } finally {
      db.close()
    }
    expect(h.store.getSessionContinuityHandoff(g2Sid)).toBeDefined()

    // Turn 2 must NOT duplicate the continuity handoff and MUST delete the stale row.
    await h.service.acceptInbound(makeInbound('ev-crash-3', 'G2_SUBSEQUENT_TURN_NO_DUPLICATE'))
    await driveDelivery(h.service)
    expect(saved.get(g2Sid)!.events.filter(isContinuityHandoffEvent)).toHaveLength(1)
    expect(h.store.getSessionContinuityHandoff(g2Sid)).toBeUndefined()
  })

  test('automatically recovers legacy SessionFormatUnsupportedError even when multiple messages are queued behind it', async () => {
    const root = await mkdtemp(join(tmpdir(), 'continuity-unsupported-multi-'))
    roots.push(root)
    const saved = new Map<string, SavedSession>()

    const first = await createContinuityHarness(root, saved, {
      sessionContinuity: { enabled: true, maxEvents: 10_000, maxBytes: 100 * 1024 * 1024, maxPersistedBytes: 100 * 1024 * 1024 },
    })
    pairOwner(first.service)
    await first.service.acceptInbound(makeInbound('ev-legacy-seed', 'LEGACY_SEED'))
    await driveDelivery(first.service)
    const g1 = first.store.getActiveBinding(ownerConversation)!
    await first.ctx.fiber.dispose()

    // Reopen where g1 throws SessionFormatUnsupportedError on open().
    const second = await createContinuityHarness(root, saved, {
      sessionContinuity: { enabled: true, maxEvents: 10_000, maxBytes: 100 * 1024 * 1024, maxPersistedBytes: 100 * 1024 * 1024 },
      persistenceHooks: {
        unsupportedSessionIds: new Set([g1.sessionId]),
      },
    })

    // Queue TWO messages back-to-back while g1 is unsupported!
    await second.service.acceptInbound(makeInbound('ev-legacy-msg-1', 'FIRST_ON_UNSUPPORTED'))
    await second.service.acceptInbound(makeInbound('ev-legacy-msg-2', 'SECOND_QUEUED_BEHIND'))
    for (let i = 0; i < 6; i += 1) {
      await driveDelivery(second.service)
      if (second.sends.length >= 2) break
      await new Promise(resolve => setTimeout(resolve, 60))
    }

    const g2 = second.store.getActiveBinding(ownerConversation)!
    expect(g2.generation).toBe(2)
    expect(g2.sessionId).not.toBe(g1.sessionId)
    const m1 = second.store.getInboxByProviderEvent('lark', 'bot-1', 'ev-legacy-msg-1')
    const m2 = second.store.getInboxByProviderEvent('lark', 'bot-1', 'ev-legacy-msg-2')
    expect(m1).toMatchObject({ status: 'processed', bindingId: g2.id })
    expect(m2).toMatchObject({ status: 'processed', bindingId: g2.id })
    // BOTH messages must reach the LLM on g2 with ZERO error replies!
    const allPrompts = JSON.stringify(second.llm.requests.map(r => r.messages))
    expect(allPrompts).toContain('FIRST_ON_UNSUPPORTED')
    expect(allPrompts).toContain('SECOND_QUEUED_BEHIND')
    expect(second.sends.length).toBeGreaterThanOrEqual(1)
    for (const send of second.sends) {
      expect(send.text).not.toContain('旧会话格式')
      expect(send.text).not.toContain('/new')
    }
  })

  test('reads oversized legacy cold session at most once during startup sweep and zero times on subsequent restarts', async () => {
    const root = await mkdtemp(join(tmpdir(), 'continuity-single-read-'))
    roots.push(root)
    const saved = new Map<string, SavedSession>()

    const first = await createContinuityHarness(root, saved, {
      sessionContinuity: { enabled: true, maxEvents: 10_000, maxBytes: 100 * 1024 * 1024, maxPersistedBytes: 100 * 1024 * 1024 },
    })
    pairOwner(first.service)
    await first.service.acceptInbound(makeInbound('ev-sr-1', 'SINGLE_READ_CANARY'))
    await driveDelivery(first.service)
    const g1 = first.store.getActiveBinding(ownerConversation)!
    await first.ctx.fiber.dispose()

    saved.get(g1.sessionId)!.overrideSizeBytes = 76 * 1024 * 1024

    // Track archived sessions across restarts just like durable ray_archived_sessions in episodes.sqlite.
    const archivedRevs = new Map<string, string>()
    const readOpens: string[] = []
    const makePmStub = () => ({
      isEpisodicSessionArchived: vi.fn((sid: string, opts?: { revision?: string }) => {
        const stored = archivedRevs.get(sid)
        if (stored === undefined) return false
        return opts?.revision === undefined || opts.revision === '' || stored === opts.revision
      }),
      importEpisodicSessionEvents: vi.fn((req: { sessionId: string; revision?: string }) => {
        archivedRevs.set(req.sessionId, req.revision ?? '')
        return { importedTurns: 2, episodeIds: ['ep_sr_1'] }
      }),
      buildEpisodicContinuityHandoff: vi.fn((): ContinuityHandoffPayload => ({
        text: '[Ray 连续生命流上下文衔接｜近期对话原话]\n- [owner | lark] SINGLE_READ_CANARY',
        episodeIds: ['ep_sr_1'],
        includedTurnCount: 1,
        hasUntrusted: false,
      })),
    })

    // First restart: startup sweep opens the 76 MiB g1 log EXACTLY ONCE (not twice!).
    const second = await createContinuityHarness(root, saved, {
      sessionContinuity: { enabled: true, maxEvents: 1_500, maxBytes: 8 * 1024 * 1024, maxPersistedBytes: 2 * 1024 * 1024 },
      personalMemoryStub: makePmStub(),
      persistenceHooks: {
        onOpen: (id, access) => {
          if (access === 'read') readOpens.push(id)
        },
      },
    })
    const outcomes1 = await second.service.sweepSessionContinuity()
    expect(outcomes1[0]?.rolledOver).toBe(true)
    expect(readOpens.filter(id => id === g1.sessionId)).toHaveLength(1)
    expect(second.service.isHistoricalCanonicalOwnerSession(g1.sessionId)).toBe(true)
    await second.ctx.fiber.dispose()

    // Second restart: g1 is in convergedFromSessions and durably archived -> ZERO read opens!
    readOpens.length = 0
    const third = await createContinuityHarness(root, saved, {
      sessionContinuity: { enabled: true, maxEvents: 1_500, maxBytes: 8 * 1024 * 1024, maxPersistedBytes: 2 * 1024 * 1024 },
      personalMemoryStub: makePmStub(),
      persistenceHooks: {
        onOpen: (id, access) => {
          if (access === 'read') readOpens.push(id)
        },
      },
    })
    await third.service.convergeOwnerSessions()
    await third.service.sweepSessionContinuity()
    expect(readOpens.filter(id => id === g1.sessionId)).toHaveLength(0)
  })
})
