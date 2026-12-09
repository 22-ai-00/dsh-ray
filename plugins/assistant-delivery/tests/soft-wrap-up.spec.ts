import { Context } from '@deepseek-ai/cordis'
import AgentLoop from '@deepseek-ai/dsh-agent-loop'
import { mountAgentLoopTestDependencies } from '@deepseek-ai/dsh-agent-loop-testkit'
import {
  LlmAdapter,
  ToolCallId,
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
import { defineTool } from '@deepseek-ai/dsh-tools'
import { AssistantPolicyService, type PolicyRule } from '@dsh-ray/assistant-policy'
import { createHash } from 'node:crypto'
import { mkdtemp, rm } from 'node:fs/promises'
import { tmpdir } from 'node:os'
import { join } from 'node:path'
import { pathToFileURL } from 'node:url'
import { afterEach, describe, expect, test, vi } from 'vitest'
import { AssistantDeliveryService } from '../src/service.ts'
import type { ConversationRef, DeliveryAdapter, ExternalPrincipalKey, InboundEnvelope, OutboundIntent } from '../src/types.ts'

const roots: string[] = []
afterEach(async () => {
  vi.restoreAllMocks()
  await Promise.all(roots.splice(0).map(root => rm(root, { recursive: true, force: true })))
})

const principal: ExternalPrincipalKey = {
  channel: 'lark',
  account: 'bot-1',
  tenant: 'tenant-a',
  user: 'ou_owner',
}

const conversation: ConversationRef = {
  channel: 'lark',
  account: 'bot-1',
  tenant: 'tenant-a',
  kind: 'dm',
  chat: 'oc_wrap_up',
}

function inbound(eventId: string, text: string): InboundEnvelope {
  return {
    channel: 'lark',
    account: 'bot-1',
    eventId,
    occurredAt: Date.now(),
    principal,
    conversation,
    kind: 'text',
    text,
  }
}

interface SavedSession {
  header: SessionHeader
  events: readonly SessionEvent[]
  inheritedEventCount: SessionLogOffset
}

class ScriptedLlmAdapter extends LlmAdapter {
  readonly requests: GenerateOptions[] = []
  constructor(
    private readonly handler: (options: GenerateOptions, callIndex: number) => AsyncIterable<StreamChunk>,
  ) {
    super()
  }
  override providerInfo(provider: string) {
    return { id: provider, name: 'WrapUp Test Provider' }
  }
  override listModels(provider: string): Promise<readonly LlmModelInfo[]> {
    return Promise.resolve([{ provider, id: 'delivery-model', name: 'Delivery Model' }])
  }
  override resolveModel(provider: string, model: string): Promise<LlmResolvedModelInfo> {
    return Promise.resolve({ provider, id: model, name: model })
  }
  override stream(options: GenerateOptions): AsyncIterable<StreamChunk> {
    this.requests.push(structuredClone(options))
    return this.handler(options, this.requests.length)
  }
}

function installInMemoryPersistence(ctx: Context, saved: Map<string, SavedSession>): void {
  const writers = new Map<string, { append: (events: readonly SessionEvent[]) => Promise<void>; flush: () => Promise<void>; close: () => Promise<void> }>()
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
        return { eventState: 'detached' as const, events: structuredClone(events.slice(offset, length === undefined ? undefined : offset + length)) }
      },
      async append(events: readonly SessionEvent[], options?: { signal?: AbortSignal }) {
        options?.signal?.throwIfAborted()
        requireOpen()
        pending.push(...structuredClone(events))
      },
      async flush(options?: { signal?: AbortSignal }) {
        options?.signal?.throwIfAborted()
        const value = requireOpen()
        saved.set(key, { ...value, events: [...value.events, ...pending.splice(0)] })
        materialized = true
      },
      async close() {
        if (closed) return
        pending.length = 0
        closed = true
        if (access === 'write') writers.delete(key)
        if (created && !materialized && saved.get(key)?.events.length === 0) saved.delete(key)
      },
      async [Symbol.asyncDispose]() { await this.close() },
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
    create: async (header: SessionHeader, options?: { signal?: AbortSignal; inheritedEventCount?: SessionLogOffset }) => {
      options?.signal?.throwIfAborted()
      saved.set(String(header.id), { header: structuredClone(header), events: [], inheritedEventCount: options?.inheritedEventCount ?? SessionLogOffset(0) })
      return makeHandle(header.id, 'write', true)
    },
    open: async (id: SessionId, access: 'read' | 'write', options?: { signal?: AbortSignal }) => {
      options?.signal?.throwIfAborted()
      if (!saved.has(String(id))) throw Object.assign(new Error('not found'), { name: 'SessionPersistenceNotFoundError' })
      return makeHandle(id, access, false)
    },
    flush: async () => { await Promise.all([...writers.values()].map(w => w.flush())) },
    stat: async (id: SessionId) => {
      const value = saved.get(String(id))
      return value === undefined ? undefined : { header: structuredClone(value.header), revision: 'r1' }
    },
    list: async () => [...saved.values()].map(value => ({ header: structuredClone(value.header), revision: 'r1' })),
  } as never)
  ctx.on('session/event', (session, event) => {
    void writers.get(String(session.id))?.append([event])
  })
  ctx.on('session/flush', session => writers.get(String(session.id))?.flush())
  ctx.on('session/disposed', session => { void writers.get(String(session.id))?.close() })
}

async function createHarness(
  root: string,
  saved: Map<string, SavedSession>,
  streamHandler: (options: GenerateOptions, callIndex: number) => AsyncIterable<StreamChunk>,
  options: { agentTaskTimeoutMs: number; leaseMs?: number },
) {
  const ctx = new Context()
  ctx.baseUrl = pathToFileURL(`${root}/`).href
  await mountAgentLoopTestDependencies(ctx, { systemPrompt: { personaPrefix: '' }, tools: { mode: 'native' } })
  installInMemoryPersistence(ctx, saved)
  ctx.provide('agentPresets' as never, {
    resolve: async (id?: string) => ({ id: id ?? 'primary' }),
    mount: async (_agentCtx: Context, id?: string) => ({ id: id ?? 'primary' }),
    presetForSession: () => 'primary',
    select: async () => {},
  } as never)

  const policyRules: PolicyRule[] = [
    { id: 'local-pair', effect: 'allow', subject: { kind: 'external', id: 'local:test' }, actions: ['pair.issue'], resource: { kind: 'message', id: 'pairing' }, context: { initiators: ['foreground'] } },
    { id: 'owner-ingest', effect: 'allow', subject: { kind: 'external', id: 'lark/bot-1/tenant-a/ou_owner' }, actions: ['pair.confirm', 'ingest'], resource: { kind: 'message', id: '*' }, context: { initiators: ['external'] } },
    { id: 'agent-reply', effect: 'allow', subject: { kind: 'agent', id: 'primary', workspace: root, principal: 'lark/bot-1/tenant-a/ou_owner' }, actions: ['reply'], resource: { kind: 'message', id: '*' }, context: { initiators: ['external'] } },
    { id: 'agent-tools', effect: 'allow', subject: { kind: 'agent', id: 'primary', workspace: root, principal: 'lark/bot-1/tenant-a/ou_owner' }, actions: ['execute'], resource: { kind: 'tool', id: '*' }, context: { initiators: ['external'] } },
  ]
  await ctx.plugin(AssistantPolicyService, {
    rayHome: false as const,
    databasePath: join(root, 'policy.sqlite'),
    rules: policyRules,
    budgets: [],
    autoReview: { enabled: false },
  })
  await ctx.plugin(AssistantDeliveryService, {
    databasePath: join(root, 'delivery.sqlite'),
    spoolPath: join(root, 'spool'),
    schedulerEnabled: false,
    defaultWorkspace: root,
    defaultAgentPreset: 'primary',
    agentProvider: 'mock',
    agentModel: 'delivery-model',
    agentTaskTimeoutMs: options.agentTaskTimeoutMs,
    leaseMs: options.leaseMs ?? 120_000,
    shutdownGraceMs: 1_500,
  })

  const llm = new ScriptedLlmAdapter(streamHandler)
  ctx.llm.registerAdapter(['mock'], llm)
  await ctx.plugin(AgentLoop, { agents: [] })
  ctx.tools.register(defineTool({
    name: 'probe_step',
    description: 'Read-only probe step tool for wrap-up tests.',
    parameters: { n: { type: 'number' } },
    output: { schema: { type: 'object', additionalProperties: false, properties: {} }, render: () => [{ type: 'text', text: 'probe-ok' }] },
    execute: async () => ({}),
  }))

  const sends: OutboundIntent[] = []
  const adapter: DeliveryAdapter = {
    channel: 'lark',
    account: 'bot-1',
    capabilities: { reconcileUnknownSend: false, receipts: [], formats: ['plain', 'markdown'] },
    start: async () => {},
    send: async intent => {
      sends.push(intent)
      return { outcome: 'accepted', providerMessageId: `om_${createHash('sha256').update(intent.idempotencyKey).digest('hex').slice(0, 16)}` }
    },
  }
  await ctx.assistantDelivery.registerAdapter(adapter)
  return { ctx, llm, sends, service: ctx.assistantDelivery }
}

describe('Foreground task soft wrap-up notice', () => {
  test('appends one tail wrap-up notice once elapsed crosses 80% of agentTaskTimeoutMs without busting prefix', async () => {
    const root = await mkdtemp(join(tmpdir(), 'delivery-soft-wrapup-'))
    roots.push(root)
    const saved = new Map<string, SavedSession>()
    let fakeNow = 1_700_000_000_000
    vi.spyOn(Date, 'now').mockImplementation(() => fakeNow)

    const h = await createHarness(root, saved, async function* (_options, callIndex) {
      if (callIndex === 1) {
        // Step 1: emit tool call, then advance wall clock past 80% of 60_000ms (48_000ms)
        fakeNow += 50_000
        const call = { type: 'tool-call' as const, id: ToolCallId('call-1'), name: 'probe_step', arguments: '{"n":1}' }
        yield { type: 'block-start', index: 0, blockType: 'tool-call' }
        yield { type: 'block-end', index: 0, block: call }
        yield { type: 'finish', reason: { kind: 'tool-calls' } }
        return
      }
      if (callIndex === 2) {
        // Step 2: should see the wrap-up notice at the tail; emit one more tool call to verify non-repetition on step 3
        fakeNow += 2_000
        const call = { type: 'tool-call' as const, id: ToolCallId('call-2'), name: 'probe_step', arguments: '{"n":2}' }
        yield { type: 'block-start', index: 0, blockType: 'tool-call' }
        yield { type: 'block-end', index: 0, block: call }
        yield { type: 'finish', reason: { kind: 'tool-calls' } }
        return
      }
      yield { type: 'block-start', index: 0, blockType: 'text' }
      yield { type: 'text-delta', index: 0, text: '已收敛并总结最终结论。' }
      yield { type: 'block-end', index: 0, block: { type: 'text', text: '已收敛并总结最终结论。' } }
      yield { type: 'finish', reason: { kind: 'stop' } }
    }, { agentTaskTimeoutMs: 60_000, leaseMs: 120_000 })

    try {
      const pairing = h.service.issuePairing('test', principal)
      h.service.confirmPairing({ challengeId: pairing.challenge.id, principal, code: pairing.code })
      await h.service.acceptInbound(inbound('evt-wrapup-1', '请深入排查系统问题'))
      await h.service.tick()
      await h.service.whenIdle()
      await h.service.tick()
      await h.service.whenIdle()

      expect(h.llm.requests).toHaveLength(3)
      const countWrapUpNotices = (req: GenerateOptions) => req.messages.filter(m =>
        m.role === 'user'
        && (m.source as { kind?: string; summary?: string } | undefined)?.kind === 'assistant-delivery'
        && (m.source as { summary?: string } | undefined)?.summary === 'Foreground task timeout wrap-up notice',
      ).length

      expect(countWrapUpNotices(h.llm.requests[0]!)).toBe(0)
      expect(countWrapUpNotices(h.llm.requests[1]!)).toBe(1)
      // Must be appended at tail of step 2, not replacing earlier messages (KV-cache friendly)
      const lastStep2 = h.llm.requests[1]!.messages.at(-1)!
      expect(lastStep2.role).toBe('user')
      expect((lastStep2.source as { kind?: string } | undefined)?.kind).toBe('assistant-delivery')
      // Prefix before the wrap-up notice matches step 1 messages verbatim
      expect(h.llm.requests[1]!.messages.slice(0, h.llm.requests[0]!.messages.length)).toEqual(h.llm.requests[0]!.messages)
      // Must NOT inject a second duplicate notice on step 3
      expect(countWrapUpNotices(h.llm.requests[2]!)).toBe(1)

      // No surfaceOp: 'replace' emitted in persisted session
      const session = [...saved.values()][0]!
      const replaceEvents = session.events.filter(e =>
        e.type === 'user/message' && e.surfaceOp !== 'append',
      )
      expect(replaceEvents).toHaveLength(0)
      expect(h.sends.some(s => s.text.includes('已收敛并总结最终结论'))).toBe(true)
    } finally {
      await h.ctx.fiber.dispose()
    }
  })

  test('does not inject default soft wrap-up notice for short-timeout tasks (< 60s)', async () => {
    const root = await mkdtemp(join(tmpdir(), 'delivery-short-timeout-'))
    roots.push(root)
    const saved = new Map<string, SavedSession>()
    let fakeNow = 1_700_000_000_000
    vi.spyOn(Date, 'now').mockImplementation(() => fakeNow)

    const h = await createHarness(root, saved, async function* (_options, callIndex) {
      if (callIndex === 1) {
        fakeNow += 4_500
        const call = { type: 'tool-call' as const, id: ToolCallId('call-short-1'), name: 'probe_step', arguments: '{"n":1}' }
        yield { type: 'block-start', index: 0, blockType: 'tool-call' }
        yield { type: 'block-end', index: 0, block: call }
        yield { type: 'finish', reason: { kind: 'tool-calls' } }
        return
      }
      yield { type: 'block-start', index: 0, blockType: 'text' }
      yield { type: 'text-delta', index: 0, text: '短超时完成。' }
      yield { type: 'block-end', index: 0, block: { type: 'text', text: '短超时完成。' } }
      yield { type: 'finish', reason: { kind: 'stop' } }
    }, { agentTaskTimeoutMs: 5_000, leaseMs: 120_000 })

    try {
      const pairing = h.service.issuePairing('test', principal)
      h.service.confirmPairing({ challengeId: pairing.challenge.id, principal, code: pairing.code })
      await h.service.acceptInbound(inbound('evt-short-1', '快速查询'))
      await h.service.tick()
      await h.service.whenIdle()

      expect(h.llm.requests).toHaveLength(2)
      const notices = h.llm.requests[1]!.messages.filter(m =>
        m.role === 'user'
        && (m.source as { kind?: string } | undefined)?.kind === 'assistant-delivery',
      )
      expect(notices).toHaveLength(0)
    } finally {
      await h.ctx.fiber.dispose()
    }
  })
})
