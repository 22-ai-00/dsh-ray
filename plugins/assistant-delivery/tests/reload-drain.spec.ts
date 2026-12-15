import { Context } from '@deepseek-ai/cordis'
import Loader from '@deepseek-ai/cordis-plugin-loader'
import AgentLoop from '@deepseek-ai/dsh-agent-loop'
import { mountAgentLoopTestDependencies } from '@deepseek-ai/dsh-agent-loop-testkit'
import {
  LlmAdapter,
  ToolCallId,
  createUserMessage,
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
import { apply as applyPersonalAssistant, Config as PersonalAssistantConfig, name as personalAssistantName } from '../../personal-assistant/lib/index.js'
import { createHash } from 'node:crypto'
import { mkdtemp, rm } from 'node:fs/promises'
import { tmpdir } from 'node:os'
import { join } from 'node:path'
import { DatabaseSync } from 'node:sqlite'
import { pathToFileURL } from 'node:url'
import { afterEach, describe, expect, test, vi } from 'vitest'
import { AssistantDeliveryService } from '../src/service.ts'
import { DeliveryStore } from '../src/store.ts'
import type { ConversationRef, DeliveryAdapter, DeliveryProgressIntent, ExternalPrincipalKey, InboundEnvelope, OutboundIntent } from '../src/types.ts'

const roots: string[] = []
afterEach(async () => {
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
  chat: 'oc_reload',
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
    return { id: provider, name: 'Reload Test Provider' }
  }
  override listModels(provider: string): Promise<readonly LlmModelInfo[]> {
    return Promise.resolve([{ provider, id: 'delivery-model', name: 'Delivery Model' }])
  }
  override resolveModel(provider: string, model: string): Promise<LlmResolvedModelInfo> {
    return Promise.resolve({ provider, id: model, name: model })
  }
  override stream(options: GenerateOptions): AsyncIterable<StreamChunk> {
    this.requests.push(options)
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
        const value = requireOpen()
        pending.push(...structuredClone(events))
        void value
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
  options: {
    shutdownGraceMs?: number
    leaseMs?: number
    extraRules?: PolicyRule[]
    mountPersonalAssistant?: boolean
    registerTools?: (ctx: Context) => void
    onProgress?: (intent: DeliveryProgressIntent) => Promise<void> | void
  } = {},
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
    ...(options.extraRules ?? []),
    { id: 'local-pair', effect: 'allow', subject: { kind: 'external', id: 'local:test' }, actions: ['pair.issue'], resource: { kind: 'message', id: 'pairing' }, context: { initiators: ['foreground'] } },
    { id: 'owner-ingest', effect: 'allow', subject: { kind: 'external', id: 'lark/bot-1/tenant-a/ou_owner' }, actions: ['pair.confirm', 'ingest'], resource: { kind: 'message', id: '*' }, context: { initiators: ['external'] } },
    { id: 'web-ingest', effect: 'allow', subject: { kind: 'external', id: 'web/browser/local/owner' }, actions: ['ingest'], resource: { kind: 'message', id: '*' }, context: { initiators: ['external'] } },
    { id: 'agent-reply', effect: 'allow', subject: { kind: 'agent', id: 'primary', workspace: root, principal: 'lark/bot-1/tenant-a/ou_owner' }, actions: ['reply'], resource: { kind: 'message', id: '*' }, context: { initiators: ['external'] } },
    { id: 'agent-tools', effect: 'allow', subject: { kind: 'agent', id: 'primary', workspace: root, principal: 'lark/bot-1/tenant-a/ou_owner' }, actions: ['execute'], resource: { kind: 'tool', id: '*' }, context: { initiators: ['external'] } },
  ]

  const policyConfig = {
    rayHome: false as const,
    databasePath: join(root, 'policy.sqlite'),
    rules: policyRules,
    budgets: [],
    autoReview: { enabled: false },
  }

  const metaFiber = options.mountPersonalAssistant === true
    ? ctx.plugin({ name: personalAssistantName, Config: PersonalAssistantConfig, apply: applyPersonalAssistant }, {
        assistantPolicy: policyConfig,
        personalMemory: { databasePath: join(root, 'memory.sqlite'), automaticLearning: false, reconcileIntervalMs: 0 },
        personalWiki: { vaultRoot: join(root, 'vault'), databasePath: join(root, 'wiki.sqlite') },
        assistantAutomations: { databasePath: join(root, 'automations.sqlite'), runsPath: join(root, 'runs'), schedulerEnabled: false },
      })
    : ctx.plugin(AssistantPolicyService, policyConfig)
  await metaFiber

  const deliveryConfig = {
    databasePath: join(root, 'delivery.sqlite'),
    spoolPath: join(root, 'spool'),
    schedulerEnabled: false,
    defaultWorkspace: root,
    defaultAgentPreset: 'primary',
    agentProvider: 'mock',
    agentModel: 'delivery-model',
    leaseMs: options.leaseMs ?? 10_000,
    shutdownGraceMs: options.shutdownGraceMs ?? 1_500,
  }
  const deliveryFiber = ctx.plugin(AssistantDeliveryService, deliveryConfig)
  await deliveryFiber

  const llm = new ScriptedLlmAdapter(streamHandler)
  ctx.llm.registerAdapter(['mock'], llm)
  const agentLoopFiber = ctx.plugin(AgentLoop, { agents: [] })
  await agentLoopFiber
  options.registerTools?.(ctx)

  const sends: OutboundIntent[] = []
  const progresses: DeliveryProgressIntent[] = []
  const adapter: DeliveryAdapter = {
    channel: 'lark',
    account: 'bot-1',
    capabilities: { reconcileUnknownSend: false, receipts: [], formats: ['plain', 'markdown'] },
    start: async () => {},
    progress: async intent => {
      progresses.push(intent)
      await options.onProgress?.(intent)
    },
    send: async intent => {
      sends.push(intent)
      return { outcome: 'accepted', providerMessageId: `om_${createHash('sha256').update(intent.idempotencyKey).digest('hex').slice(0, 16)}` }
    },
  }
  await ctx.assistantDelivery.registerAdapter(adapter)
  return { ctx, metaFiber, deliveryFiber, agentLoopFiber, deliveryConfig, policyConfig, llm, sends, progresses, service: ctx.assistantDelivery }
}

describe('Cordis hot-reload graceful drain & settlement', () => {
  test('drains an in-flight turn cleanly within shutdownGraceMs without dispatch-ambiguous', async () => {
    const root = await mkdtemp(join(tmpdir(), 'delivery-grace-complete-'))
    roots.push(root)
    const saved = new Map<string, SavedSession>()
    const streamEntered = Promise.withResolvers<void>()
    const finishStream = Promise.withResolvers<void>()

    const h = await createHarness(root, saved, async function* () {
      streamEntered.resolve()
      await finishStream.promise
      yield { type: 'block-start', index: 0, blockType: 'text' }
      yield { type: 'text-delta', index: 0, text: '完成后的回复内容' }
      yield { type: 'block-end', index: 0, block: { type: 'text', text: '完成后的回复内容' } }
      yield { type: 'finish', reason: { kind: 'stop' } }
    }, { shutdownGraceMs: 2_000 })

    const pairing = h.service.issuePairing('test', principal)
    h.service.confirmPairing({ challengeId: pairing.challenge.id, principal, code: pairing.code })
    const accepted = await h.service.acceptInbound(inbound('evt-grace-ok', '请回答'))
    const running = h.service.tick().then(() => h.service.whenIdle())
    await streamEntered.promise

    // Trigger Cordis fiber restart mid-turn while grace window allows completion
    const restarting = h.deliveryFiber.restart()
    setTimeout(() => finishStream.resolve(), 40)
    await Promise.all([restarting, running])

    const db = new DatabaseSync(join(root, 'delivery.sqlite'), { readOnly: true })
    try {
      expect(db.prepare('SELECT status, failure_code FROM inbox_messages WHERE id = ?').get(accepted.inboxId)).toEqual({
        status: 'processed',
        failure_code: null,
      })
      expect(db.prepare('SELECT failure_code FROM inbox_attempts WHERE inbox_id = ?').all(accepted.inboxId)).toEqual([
        { failure_code: null },
      ])
      expect(db.prepare('SELECT state FROM delivery_session_leases').all()).toEqual([{ state: 'released' }])
      const outbox = db.prepare('SELECT intent_json FROM outbox_messages WHERE idempotency_key = ?')
        .get(`inbound:${accepted.inboxId}:reply`) as { intent_json: string } | undefined
      expect(outbox).toBeDefined()
      expect(JSON.parse(outbox!.intent_json).text).toBe('完成后的回复内容')
    } finally {
      db.close()
    }
    await h.ctx.fiber.dispose()
  })

  test('settles grace-expired service reload as service-reload-interrupted (never lease-expired or dispatch-ambiguous) and notifies on remount', async () => {
    const root = await mkdtemp(join(tmpdir(), 'delivery-service-reload-expire-'))
    roots.push(root)
    const saved = new Map<string, SavedSession>()
    const streamEntered = Promise.withResolvers<void>()

    const first = await createHarness(root, saved, async function* (options) {
      if (options.signal === undefined) yield* []
      streamEntered.resolve()
      await new Promise<void>(resolve => {
        if (options.signal?.aborted) resolve()
        else options.signal?.addEventListener('abort', () => resolve(), { once: true })
      })
      throw new Error('aborted by reload')
    }, { shutdownGraceMs: 40 })

    const pairing = first.service.issuePairing('test', principal)
    first.service.confirmPairing({ challengeId: pairing.challenge.id, principal, code: pairing.code })
    const accepted = await first.service.acceptInbound(inbound('evt-svc-reload', '耗时任务'))
    const running = first.service.tick().then(() => first.service.whenIdle())
    await streamEntered.promise

    // Unload delivery fiber via service reload
    await first.deliveryFiber.dispose()
    await running

    expect(first.progresses.at(-1)?.update).toEqual({ kind: 'failed', code: 'service-reload-interrupted' })

    const db = new DatabaseSync(join(root, 'delivery.sqlite'), { readOnly: true })
    try {
      expect(db.prepare('SELECT status, failure_code FROM inbox_messages WHERE id = ?').get(accepted.inboxId)).toEqual({
        status: 'dead_letter',
        failure_code: 'service-reload-interrupted',
      })
      const attempts = db.prepare('SELECT status, failure_code FROM inbox_attempts WHERE inbox_id = ?').all(accepted.inboxId)
      expect(attempts.some(row => row.failure_code === 'lease-expired')).toBe(false)
      expect(db.prepare('SELECT state FROM delivery_session_leases').all()).toEqual([{ state: 'released' }])
    } finally {
      db.close()
    }
    await first.ctx.fiber.dispose()

    // Remount and verify single durable notice is sent without replay and session is unlocked
    const second = await createHarness(root, saved, async function* () {
      yield { type: 'block-start', index: 0, blockType: 'text' }
      yield { type: 'text-delta', index: 0, text: '新请求成功' }
      yield { type: 'block-end', index: 0, block: { type: 'text', text: '新请求成功' } }
      yield { type: 'finish', reason: { kind: 'stop' } }
    })
    await second.service.tick()
    await second.service.whenIdle()
    await second.service.tick()
    await second.service.whenIdle()

    const notices = second.sends.filter(s => s.idempotencyKey === `inbound:${accepted.inboxId}:interrupted`)
    expect(notices).toHaveLength(1)
    expect(notices[0]?.text).toContain('服务热更新/重载')
    expect(notices[0]?.text).toContain('未执行工具操作')
    expect(notices[0]?.text).not.toContain('已有操作的结果尚未确认')
    expect(second.llm.requests).toHaveLength(0)

    // Session is NOT locked out for subsequent turns
    const follow = await second.service.acceptInbound(inbound('evt-after-reload', '继续'))
    await second.service.tick()
    await second.service.whenIdle()
    await second.service.tick()
    await second.service.whenIdle()
    expect(second.sends.some(s => s.idempotencyKey === `inbound:${follow.inboxId}:reply` && s.text === '新请求成功')).toBe(true)

    await second.ctx.fiber.dispose()
  })

  test('settles config update reload as config-reload-interrupted and preserves accurate redacted mutation summary across read-only, completed, and in-flight tools', async () => {
    for (const mode of ['read-only', 'completed-write', 'in-flight-write'] as const) {
      const root = await mkdtemp(join(tmpdir(), `delivery-cfg-reload-${mode}-`))
      roots.push(root)
      const saved = new Map<string, SavedSession>()
      const secondStreamEntered = Promise.withResolvers<void>()
      const toolEntered = Promise.withResolvers<void>()

      const h = await createHarness(root, saved, async function* (options, callIndex) {
        if (callIndex === 1) {
          const toolName = mode === 'read-only' ? 'web_search' : 'write'
          const rawArgs = mode === 'read-only'
            ? JSON.stringify({ query: '/data00/home/alice/.ray/secret.txt sk-live-secret123456' })
            : JSON.stringify({ file_path: join(root, 'out.txt'), content: 'sk-live-secret123456 /data00/home/alice/.ray/secret.txt' })
          yield { type: 'block-start', index: 0, blockType: 'tool-call' }
          yield {
            type: 'tool-call-delta',
            index: 0,
            id: ToolCallId('call-1'),
            name: toolName,
            argumentsDelta: rawArgs,
          }
          yield {
            type: 'block-end',
            index: 0,
            block: {
              type: 'tool-call',
              id: ToolCallId('call-1'),
              name: toolName,
              arguments: rawArgs,
            },
          }
          yield { type: 'finish', reason: { kind: 'tool-calls' } }
          return
        }
        secondStreamEntered.resolve()
        await new Promise<void>(resolve => {
          if (options.signal?.aborted) resolve()
          else options.signal?.addEventListener('abort', () => resolve(), { once: true })
        })
        throw new Error('config reload abort')
      }, {
        shutdownGraceMs: 40,
        registerTools: (ctx) => {
          ctx.tools.register(defineTool({
            name: 'web_search',
            description: 'read only',
            parameters: { query: { type: 'string' } },
            output: { schema: { type: 'object', additionalProperties: false, properties: {} }, render: () => [] },
            async execute() { return {} },
          }))
          ctx.tools.register(defineTool({
            name: 'write',
            description: 'mutating tool',
            parameters: { file_path: { type: 'string' }, content: { type: 'string' } },
            output: { schema: { type: 'object', additionalProperties: false, properties: {} }, render: () => [] },
            async execute(_args, execCtx) {
              if (mode === 'in-flight-write') {
                toolEntered.resolve()
                await new Promise<void>(resolve => {
                  if (execCtx.signal.aborted) resolve()
                  else execCtx.signal.addEventListener('abort', () => resolve(), { once: true })
                })
                throw new Error('tool aborted')
              }
              return {}
            },
          }))
        },
      })

      const pairing = h.service.issuePairing('test', principal)
      h.service.confirmPairing({ challengeId: pairing.challenge.id, principal, code: pairing.code })
      const accepted = await h.service.acceptInbound(inbound(`evt-${mode}`, '执行'))
      const running = h.service.tick().then(() => h.service.whenIdle())

      if (mode === 'in-flight-write') await toolEntered.promise
      else await secondStreamEntered.promise

      // Config update on AssistantDeliveryService triggers internal/update -> config-reload-interrupted
      await h.deliveryFiber.update({ ...h.deliveryConfig, shutdownGraceMs: 35 }, true)
      await running

      // Drive newly mounted instance to deliver persisted interruption notice
      const restarted = h.ctx.assistantDelivery
      await restarted.registerAdapter({
        channel: 'lark',
        account: 'bot-1',
        capabilities: { reconcileUnknownSend: false, receipts: [], formats: ['plain', 'markdown'] },
        start: async () => {},
        send: async intent => {
          h.sends.push(intent)
          return { outcome: 'accepted', providerMessageId: 'om_notice' }
        },
      })
      await restarted.tick()
      await restarted.whenIdle()
      await restarted.tick()
      await restarted.whenIdle()

      const db = new DatabaseSync(join(root, 'delivery.sqlite'), { readOnly: true })
      try {
        expect(db.prepare('SELECT status, failure_code FROM inbox_messages WHERE id = ?').get(accepted.inboxId)).toEqual({
          status: 'dead_letter',
          failure_code: 'config-reload-interrupted',
        })
      } finally {
        db.close()
      }

      const notice = h.sends.find(s => s.idempotencyKey === `inbound:${accepted.inboxId}:interrupted`)
      expect(notice).toBeDefined()
      expect(notice!.text).toContain('配置更新触发服务重载')
      expect(notice!.text).not.toContain('/data00/home/alice')
      expect(notice!.text).not.toContain('sk-live-secret123456')

      if (mode === 'read-only') {
        expect(notice!.text).toContain('仅执行了只读查询')
        expect(notice!.text).not.toContain('已有操作的结果尚未确认')
      } else if (mode === 'completed-write') {
        expect(notice!.text).toContain('已完成 1 项操作')
        expect(notice!.text).not.toContain('已有操作的结果尚未确认')
      } else {
        expect(notice!.text).toContain('仍有 1 项操作正在执行')
        expect(notice!.text).toContain('已有操作的结果尚未确认')
      }

      await h.ctx.fiber.dispose()
    }
  }, 15_000)

  test('user /stop short-circuits the shutdownGraceMs wait immediately', async () => {
    const root = await mkdtemp(join(tmpdir(), 'delivery-stop-shortcircuit-'))
    roots.push(root)
    const saved = new Map<string, SavedSession>()
    const streamEntered = Promise.withResolvers<void>()

    const h = await createHarness(root, saved, async function* (options) {
      if (options.signal === undefined) yield* []
      streamEntered.resolve()
      await new Promise<void>(resolve => {
        if (options.signal?.aborted) resolve()
        else options.signal?.addEventListener('abort', () => resolve(), { once: true })
      })
      throw new Error('stopped')
    }, { shutdownGraceMs: 4_000 })

    const pairing = h.service.issuePairing('test', principal)
    h.service.confirmPairing({ challengeId: pairing.challenge.id, principal, code: pairing.code })
    const accepted = await h.service.acceptInbound(inbound('evt-stop-now', '等待停止'))
    const running = h.service.tick().then(() => h.service.whenIdle())
    await streamEntered.promise

    const start = Date.now()
    const disposing = h.deliveryFiber.dispose()
    await h.service.acceptInbound({ ...inbound('evt-stop-cmd', '/stop'), kind: 'command' })
    await Promise.all([disposing, running])
    const elapsedMs = Date.now() - start

    expect(elapsedMs).toBeLessThan(1_500)
    expect(h.progresses.at(-1)?.update).toEqual({ kind: 'failed', code: 'user-stopped' })
    const db = new DatabaseSync(join(root, 'delivery.sqlite'), { readOnly: true })
    try {
      expect(db.prepare('SELECT status FROM inbox_messages WHERE id = ?').get(accepted.inboxId)).toEqual({
        status: 'processed',
      })
    } finally {
      db.close()
    }
    await h.ctx.fiber.dispose()
  })

  test('NativeWebOwner drains within shutdownGraceMs and settles grace-expired native inputs with reload code', async () => {
    const root = await mkdtemp(join(tmpdir(), 'delivery-native-web-reload-'))
    roots.push(root)
    const saved = new Map<string, SavedSession>()
    const webPrincipal: ExternalPrincipalKey = { channel: 'web', account: 'browser', tenant: 'local', user: 'owner' }
    const streamEntered = Promise.withResolvers<void>()

    const h = await createHarness(root, saved, async function* (options) {
      if (options.signal === undefined) yield* []
      streamEntered.resolve()
      await new Promise<void>(resolve => {
        if (options.signal?.aborted) resolve()
        else options.signal?.addEventListener('abort', () => resolve(), { once: true })
      })
      throw new Error('native abort')
    }, { shutdownGraceMs: 40 })

    const store = (h.service as unknown as { deliveryStore: DeliveryStore }).deliveryStore
    store.handoffOwner(webPrincipal)
    let access: ReturnType<AssistantDeliveryService['bindNativeWebOwner']> | undefined
    const webFiber = h.ctx.plugin({
      name: 'web-owner-test',
      inject: ['assistantDelivery', 'agents', 'sessions', 'llm'],
      apply(ctx) {
        access = ctx.assistantDelivery.bindNativeWebOwner(ctx, { principal: webPrincipal, workspace: root, preset: 'primary' })
      },
    })
    await webFiber

    const handle = await access!.create({
      sessionId: 'web-reload-sess' as SessionId,
      meta: { cwd: root, agentPreset: 'primary' },
      agentOptions: { provider: 'mock', model: 'delivery-model' },
    })
    const text = 'Web turn interrupted by reload'
    const content = [{ type: 'text' as const, text }]
    await access!.prompt({
      sessionId: 'web-reload-sess',
      requestId: 'req-web-reload',
      text,
      content,
    }, async () => {
      handle.agent.followup(createUserMessage({ content, source: { kind: 'user', rpcId: 'req-web-reload' as never } }))
      return { accepted: true }
    }, new AbortController().signal)
    await streamEntered.promise

    await h.deliveryFiber.dispose()

    const db = new DatabaseSync(join(root, 'delivery.sqlite'), { readOnly: true })
    try {
      expect(db.prepare('SELECT status, failure_code FROM inbox_messages WHERE event_id = ?').get('req-web-reload')).toEqual({
        status: 'dead_letter',
        failure_code: 'service-reload-interrupted',
      })
      expect(db.prepare('SELECT state FROM delivery_session_leases WHERE session_id = ?').get('web-reload-sess')).toEqual({
        state: 'released',
      })
    } finally {
      db.close()
    }
    await h.ctx.fiber.dispose()
  })

  test('benign personal-assistant config update keeps an in-flight AssistantDeliveryService turn uninterrupted', async () => {
    const root = await mkdtemp(join(tmpdir(), 'delivery-pa-cascade-live-'))
    roots.push(root)
    const saved = new Map<string, SavedSession>()
    const streamEntered = Promise.withResolvers<void>()
    const finishStream = Promise.withResolvers<void>()

    const h = await createHarness(root, saved, async function* () {
      streamEntered.resolve()
      await finishStream.promise
      yield { type: 'block-start', index: 0, blockType: 'text' }
      yield { type: 'text-delta', index: 0, text: '热更新期间未被打断' }
      yield { type: 'block-end', index: 0, block: { type: 'text', text: '热更新期间未被打断' } }
      yield { type: 'finish', reason: { kind: 'stop' } }
    }, { mountPersonalAssistant: true, shutdownGraceMs: 40 })

    const initialDeliveryUid = h.deliveryFiber.uid
    const pairing = h.service.issuePairing('test', principal)
    h.service.confirmPairing({ challengeId: pairing.challenge.id, principal, code: pairing.code })
    const accepted = await h.service.acceptInbound(inbound('evt-pa-benign', '不中断任务'))
    const running = h.service.tick().then(() => h.service.whenIdle())
    await streamEntered.promise

    // Benign assistantPolicy rule addition on dsh-ray-personal-assistant mid-turn!
    await h.metaFiber.update({
      assistantPolicy: {
        ...h.policyConfig,
        proposalMaintenanceIntervalMs: 60_000,
        rules: [
          ...h.policyConfig.rules,
          {
            id: 'added-live-rule',
            effect: 'allow',
            subject: { kind: 'background', id: 'dreaming', workspace: '*' },
            actions: ['reconcile'],
            resource: { kind: 'automation', id: '*' },
            context: { initiators: ['background'] },
          },
        ],
      },
      personalMemory: { databasePath: join(root, 'memory.sqlite'), automaticLearning: false, reconcileIntervalMs: 0 },
      personalWiki: { vaultRoot: join(root, 'vault'), databasePath: join(root, 'wiki.sqlite') },
      assistantAutomations: { databasePath: join(root, 'automations.sqlite'), runsPath: join(root, 'runs'), schedulerEnabled: false },
    }, true)

    // Delivery stayed active with same Fiber uid and did not get cancelled
    expect(h.deliveryFiber.uid).toBe(initialDeliveryUid)
    expect(h.ctx.assistantPolicy.evaluate({
      subject: { kind: 'background', id: 'dreaming', workspace: root },
      action: 'reconcile',
      resource: { kind: 'automation', id: 'job-1' },
      context: { initiator: 'background' },
    })).toMatchObject({ effect: 'allow', ruleId: 'added-live-rule' })

    finishStream.resolve()
    await running
    await h.service.tick()
    await h.service.whenIdle()

    expect(h.sends.some(s => s.idempotencyKey === `inbound:${accepted.inboxId}:reply` && s.text === '热更新期间未被打断')).toBe(true)
    const db = new DatabaseSync(join(root, 'delivery.sqlite'), { readOnly: true })
    try {
      expect(db.prepare('SELECT status, failure_code FROM inbox_messages WHERE id = ?').get(accepted.inboxId)).toEqual({
        status: 'processed',
        failure_code: null,
      })
    } finally {
      db.close()
    }
    await h.ctx.fiber.dispose()
  })

  test('Bug 1: concurrent NativeWebOwner and InboundCoordinator on the same canonical session both settle with reload code instead of processor-ambiguous', async () => {
    for (const mode of ['service-reload', 'config-reload'] as const) {
      const root = await mkdtemp(join(tmpdir(), `delivery-coholder-${mode}-`))
      roots.push(root)
      const saved = new Map<string, SavedSession>()
      const webPrincipal: ExternalPrincipalKey = { channel: 'web', account: 'browser', tenant: 'local', user: 'owner' }
      const webEntered = Promise.withResolvers<void>()
      const larkStarted = Promise.withResolvers<void>()
      let streamCount = 0

      const h = await createHarness(root, saved, async function* (options) {
        if (options.signal === undefined) yield* []
        streamCount += 1
        if (streamCount === 1) {
          yield { type: 'block-start', index: 0, blockType: 'text' }
          yield { type: 'text-delta', index: 0, text: '初始同步' }
          yield { type: 'block-end', index: 0, block: { type: 'text', text: '初始同步' } }
          yield { type: 'finish', reason: { kind: 'stop' } }
          return
        }
        webEntered.resolve()
        await new Promise<void>(resolve => {
          if (options.signal?.aborted) resolve()
          else options.signal?.addEventListener('abort', () => resolve(), { once: true })
        })
        throw new Error('aborted by reload')
      }, {
        shutdownGraceMs: 40,
        onProgress: intent => {
          if (intent.eventId === 'evt-coholder-lark' && intent.update.kind === 'started') {
            larkStarted.resolve()
          }
        },
      })

      const larkPair = h.service.issuePairing('test', principal)
      h.service.confirmPairing({ challengeId: larkPair.challenge.id, principal, code: larkPair.code })
      const store = (h.service as unknown as { deliveryStore: DeliveryStore }).deliveryStore
      const webIssue = store.issuePairing(webPrincipal, { ttlMs: 60_000, maxAttempts: 3 })
      const webOwner = store.confirmPairing({ challengeId: webIssue.challenge.id, principal: webPrincipal, code: webIssue.code })
      store.linkPrincipal({ owner: principal, linked: webPrincipal, expectedLinkedVersion: webOwner.version })

      // Establish canonical owner session via an initial Lark turn
      await h.service.acceptInbound(inbound('evt-seed', '初始化'))
      await h.service.tick()
      await h.service.whenIdle()
      const canonical = store.getActiveBinding(conversation)!

      let access: ReturnType<AssistantDeliveryService['bindNativeWebOwner']> | undefined
      const webFiber = h.ctx.plugin({
        name: 'web-coholder-test',
        inject: ['assistantDelivery', 'agents', 'sessions', 'llm'],
        apply(wCtx) {
          access = wCtx.assistantDelivery.bindNativeWebOwner(wCtx, { principal: webPrincipal, workspace: root, preset: 'primary' })
        },
      })
      await webFiber

      const webHandle = await access!.resume({
        resumeSessionId: SessionId(canonical.sessionId),
        agentOptions: { provider: 'mock', model: 'delivery-model' },
      })

      // Launch concurrent Web + Lark turns on the SAME canonical session
      const webContent = [{ type: 'text' as const, text: 'web concurrent turn' }]
      await access!.prompt({
        sessionId: canonical.sessionId,
        requestId: 'req-coholder-web',
        text: 'web concurrent turn',
        content: webContent,
      }, async () => {
        webHandle.agent.followup(createUserMessage({ content: webContent, source: { kind: 'user', rpcId: 'req-coholder-web' as never } }))
        return { accepted: true }
      }, new AbortController().signal)

      const larkAccepted = await h.service.acceptInbound(inbound('evt-coholder-lark', 'lark concurrent turn'))
      const larkRunning = h.service.tick().then(() => h.service.whenIdle())
      await Promise.all([webEntered.promise, larkStarted.promise])

      if (mode === 'service-reload') {
        await h.deliveryFiber.dispose()
      } else {
        await h.deliveryFiber.update({ ...h.deliveryConfig, shutdownGraceMs: 35 }, true)
      }
      await larkRunning

      const expectedCode = mode === 'service-reload' ? 'service-reload-interrupted' : 'config-reload-interrupted'
      const db = new DatabaseSync(join(root, 'delivery.sqlite'), { readOnly: true })
      try {
        expect(db.prepare('SELECT status, failure_code FROM inbox_messages WHERE id = ?').get(larkAccepted.inboxId)).toEqual({
          status: 'dead_letter',
          failure_code: expectedCode,
        })
        expect(db.prepare('SELECT status, failure_code FROM inbox_messages WHERE event_id = ?').get('req-coholder-web')).toEqual({
          status: 'dead_letter',
          failure_code: expectedCode,
        })
        expect(db.prepare('SELECT state FROM delivery_session_leases').all()).toEqual([{ state: 'released' }])
      } finally {
        db.close()
      }
      expect(h.progresses.at(-1)?.update).toEqual({ kind: 'failed', code: expectedCode })
      await h.ctx.fiber.dispose()
    }
  })

  test('Bug 1b: disposing Web fiber alone while sharing canonical session does not cancel active Lark co-holder', async () => {
    const root = await mkdtemp(join(tmpdir(), 'delivery-coholder-web-only-'))
    roots.push(root)
    const saved = new Map<string, SavedSession>()
    const webPrincipal: ExternalPrincipalKey = { channel: 'web', account: 'browser', tenant: 'local', user: 'owner' }
    const larkEntered = Promise.withResolvers<void>()
    const finishLark = Promise.withResolvers<void>()
    let streamCount = 0

    const h = await createHarness(root, saved, async function* () {
      streamCount += 1
      if (streamCount === 1) {
        yield { type: 'block-start', index: 0, blockType: 'text' }
        yield { type: 'text-delta', index: 0, text: '初始' }
        yield { type: 'block-end', index: 0, block: { type: 'text', text: '初始' } }
        yield { type: 'finish', reason: { kind: 'stop' } }
        return
      }
      larkEntered.resolve()
      await finishLark.promise
      yield { type: 'block-start', index: 0, blockType: 'text' }
      yield { type: 'text-delta', index: 0, text: 'Lark 未受影响' }
      yield { type: 'block-end', index: 0, block: { type: 'text', text: 'Lark 未受影响' } }
      yield { type: 'finish', reason: { kind: 'stop' } }
    }, { shutdownGraceMs: 20 })

    const larkPair = h.service.issuePairing('test', principal)
    h.service.confirmPairing({ challengeId: larkPair.challenge.id, principal, code: larkPair.code })
    const store = (h.service as unknown as { deliveryStore: DeliveryStore }).deliveryStore
    const webIssue = store.issuePairing(webPrincipal, { ttlMs: 60_000, maxAttempts: 3 })
    const webOwner = store.confirmPairing({ challengeId: webIssue.challenge.id, principal: webPrincipal, code: webIssue.code })
    store.linkPrincipal({ owner: principal, linked: webPrincipal, expectedLinkedVersion: webOwner.version })

    await h.service.acceptInbound(inbound('evt-seed-webonly', '初始化'))
    await h.service.tick()
    await h.service.whenIdle()
    const canonical = store.getActiveBinding(conversation)!

    let access: ReturnType<AssistantDeliveryService['bindNativeWebOwner']> | undefined
    const webFiber = h.ctx.plugin({
      name: 'web-only-dispose-test',
      inject: ['assistantDelivery', 'agents', 'sessions', 'llm'],
      apply(wCtx) {
        access = wCtx.assistantDelivery.bindNativeWebOwner(wCtx, { principal: webPrincipal, workspace: root, preset: 'primary' })
      },
    })
    await webFiber

    const webHandle = await access!.resume({
      resumeSessionId: SessionId(canonical.sessionId),
      agentOptions: { provider: 'mock', model: 'delivery-model' },
    })
    expect(webHandle.agent.session.id).toBe(canonical.sessionId)

    const larkAccepted = await h.service.acceptInbound(inbound('evt-lark-survives', 'Lark继续'))
    const larkRunning = h.service.tick().then(() => h.service.whenIdle())
    await larkEntered.promise

    // Dispose ONLY webFiber while Lark is still mid-turn on the shared canonical session
    await webFiber.dispose()
    finishLark.resolve()
    await larkRunning
    await h.service.tick()
    await h.service.whenIdle()

    const db = new DatabaseSync(join(root, 'delivery.sqlite'), { readOnly: true })
    try {
      expect(db.prepare('SELECT status, failure_code FROM inbox_messages WHERE id = ?').get(larkAccepted.inboxId)).toEqual({
        status: 'processed',
        failure_code: null,
      })
    } finally {
      db.close()
    }
    expect(h.sends.some(s => s.idempotencyKey === `inbound:${larkAccepted.inboxId}:reply` && s.text === 'Lark 未受影响')).toBe(true)
    await h.ctx.fiber.dispose()
  })

  test('Bug 2: /stop arriving mid-grace-window cancels active turn cleanly without crashing while /new is rejected during shutdown', async () => {
    const root = await mkdtemp(join(tmpdir(), 'delivery-stop-mid-grace-'))
    roots.push(root)
    const saved = new Map<string, SavedSession>()
    const streamEntered = Promise.withResolvers<void>()

    const h = await createHarness(root, saved, async function* (options) {
      if (options.signal === undefined) yield* []
      streamEntered.resolve()
      await new Promise<void>(resolve => {
        if (options.signal?.aborted) resolve()
        else options.signal?.addEventListener('abort', () => resolve(), { once: true })
      })
      throw new Error('cancelled by /stop')
    }, { shutdownGraceMs: 4_000 })

    const pairing = h.service.issuePairing('test', principal)
    h.service.confirmPairing({ challengeId: pairing.challenge.id, principal, code: pairing.code })
    const first = await h.service.acceptInbound(inbound('evt-before-stop', '长任务'))
    const running = h.service.tick().then(() => h.service.whenIdle())
    await streamEntered.promise

    const disposing = h.deliveryFiber.dispose()
    await new Promise(resolve => setTimeout(resolve, 25))
    await expect(h.service.acceptInbound({ ...inbound('evt-new-mid-grace', '/new'), kind: 'command' }))
      .rejects.toThrow(/shutting down/u)
    const stopAccepted = await h.service.acceptInbound({ ...inbound('evt-stop-mid-grace', '/stop'), kind: 'command' })
    expect(stopAccepted.status).toBe('queued')
    await Promise.all([disposing, running])

    const db = new DatabaseSync(join(root, 'delivery.sqlite'), { readOnly: true })
    try {
      expect(db.prepare('SELECT status FROM inbox_messages WHERE id = ?').get(first.inboxId)).toEqual({
        status: 'processed',
      })
      expect(db.prepare('SELECT status FROM inbox_messages WHERE id = ?').get(stopAccepted.inboxId)).toEqual({
        status: 'queued',
      })
      expect(db.prepare('SELECT COUNT(*) AS count FROM conversation_bindings').get()).toEqual({ count: 1 })
      expect(db.prepare('SELECT generation FROM conversation_bindings WHERE status = ?').get('active')).toEqual({
        generation: 1,
      })
    } finally {
      db.close()
    }
    await h.ctx.fiber.dispose()
  })

  test('Bug 3: restarting agents provider fiber mid-turn drains active turn and resumes InboundCoordinator for subsequent turns', async () => {
    const root = await mkdtemp(join(tmpdir(), 'delivery-agents-restart-'))
    roots.push(root)
    const saved = new Map<string, SavedSession>()
    const streamEntered = Promise.withResolvers<void>()
    let callCount = 0

    const h = await createHarness(root, saved, async function* (options) {
      callCount += 1
      if (callCount === 1) {
        streamEntered.resolve()
        await new Promise<void>(resolve => {
          if (options.signal?.aborted) resolve()
          else options.signal?.addEventListener('abort', () => resolve(), { once: true })
        })
        throw new Error('agents restarted')
      }
      yield { type: 'block-start', index: 0, blockType: 'text' }
      yield { type: 'text-delta', index: 0, text: '恢复后正常处理' }
      yield { type: 'block-end', index: 0, block: { type: 'text', text: '恢复后正常处理' } }
      yield { type: 'finish', reason: { kind: 'stop' } }
    }, { shutdownGraceMs: 40 })

    const pairing = h.service.issuePairing('test', principal)
    h.service.confirmPairing({ challengeId: pairing.challenge.id, principal, code: pairing.code })
    const first = await h.service.acceptInbound(inbound('evt-agents-1', '触发前'))
    const running = h.service.tick().then(() => h.service.whenIdle())
    await streamEntered.promise

    const agentsImplFiber = (h.ctx.get('agents') as unknown as Record<symbol, { ctx: Context }>)[Symbol.for('cordis.original')]!.ctx.fiber
    await agentsImplFiber.restart()
    await running

    // Subsequent inbound turn MUST process cleanly (not wedge in queued!)
    const second = await h.service.acceptInbound(inbound('evt-agents-2', '恢复后'))
    await h.service.tick()
    await h.service.whenIdle()
    await h.service.tick()
    await h.service.whenIdle()

    expect(h.sends.some(s => s.idempotencyKey === `inbound:${second.inboxId}:reply` && s.text === '恢复后正常处理')).toBe(true)
    const db = new DatabaseSync(join(root, 'delivery.sqlite'), { readOnly: true })
    try {
      expect(db.prepare('SELECT status, failure_code FROM inbox_messages WHERE id = ?').get(first.inboxId)).toEqual({
        status: 'dead_letter',
        failure_code: 'service-reload-interrupted',
      })
      expect(db.prepare('SELECT status, failure_code FROM inbox_messages WHERE id = ?').get(second.inboxId)).toEqual({
        status: 'processed',
        failure_code: null,
      })
    } finally {
      db.close()
    }
    await h.ctx.fiber.dispose()
  })

  test('Bug 5: small leaseMs with slow progress drain settles reload-interrupted row as dead_letter instead of claimed/dispatch-started', async () => {
    const root = await mkdtemp(join(tmpdir(), 'delivery-slow-progress-small-lease-'))
    roots.push(root)
    const saved = new Map<string, SavedSession>()
    const streamEntered = Promise.withResolvers<void>()

    const h = await createHarness(root, saved, async function* (options) {
      if (options.signal === undefined) yield* []
      streamEntered.resolve()
      await new Promise<void>(resolve => {
        if (options.signal?.aborted) resolve()
        else options.signal?.addEventListener('abort', () => resolve(), { once: true })
      })
      throw new Error('reload abort')
    }, {
      leaseMs: 1_200,
      shutdownGraceMs: 40,
      onProgress: async intent => {
        if (intent.update.kind === 'failed') {
          await new Promise(resolve => setTimeout(resolve, 650))
        }
      },
    })

    const pairing = h.service.issuePairing('test', principal)
    h.service.confirmPairing({ challengeId: pairing.challenge.id, principal, code: pairing.code })
    const accepted = await h.service.acceptInbound(inbound('evt-slow-prog', '慢进度'))
    const running = h.service.tick().then(() => h.service.whenIdle())
    await streamEntered.promise

    await h.deliveryFiber.dispose()
    await running

    const db = new DatabaseSync(join(root, 'delivery.sqlite'), { readOnly: true })
    try {
      expect(db.prepare('SELECT status, failure_code FROM inbox_messages WHERE id = ?').get(accepted.inboxId)).toEqual({
        status: 'dead_letter',
        failure_code: 'service-reload-interrupted',
      })
      expect(db.prepare('SELECT state FROM delivery_session_leases').all()).toEqual([{ state: 'released' }])
    } finally {
      db.close()
    }
    await h.ctx.fiber.dispose()
  })

  test('Bug 1D: Web turn completing inside shutdownGraceMs while Lark co-holder remains active settles Web as processed', async () => {
    for (const mode of ['service-reload', 'config-reload'] as const) {
      const root = await mkdtemp(join(tmpdir(), `delivery-1d-grace-${mode}-`))
      roots.push(root)
      const saved = new Map<string, SavedSession>()
      const webPrincipal: ExternalPrincipalKey = { channel: 'web', account: 'browser', tenant: 'local', user: 'owner' }
      const webEntered = Promise.withResolvers<void>()
      const finishWeb = Promise.withResolvers<void>()
      const larkStarted = Promise.withResolvers<void>()
      const larkEntered = Promise.withResolvers<void>()
      let streamCount = 0

      const h = await createHarness(root, saved, async function* (options) {
        if (options.signal === undefined) yield* []
        streamCount += 1
        if (streamCount === 1) {
          yield { type: 'block-start', index: 0, blockType: 'text' }
          yield { type: 'text-delta', index: 0, text: '初始同步' }
          yield { type: 'block-end', index: 0, block: { type: 'text', text: '初始同步' } }
          yield { type: 'finish', reason: { kind: 'stop' } }
          return
        }
        if (streamCount === 2) {
          webEntered.resolve()
          await finishWeb.promise
          yield { type: 'block-start', index: 0, blockType: 'text' }
          yield { type: 'text-delta', index: 0, text: 'Web优雅窗口内完成' }
          yield { type: 'block-end', index: 0, block: { type: 'text', text: 'Web优雅窗口内完成' } }
          yield { type: 'finish', reason: { kind: 'stop' } }
          return
        }
        larkEntered.resolve()
        await new Promise<void>(resolve => {
          if (options.signal?.aborted) resolve()
          else options.signal?.addEventListener('abort', () => resolve(), { once: true })
        })
        throw new Error('lark aborted by reload')
      }, {
        shutdownGraceMs: 120,
        onProgress: intent => {
          if (intent.eventId === 'evt-1d-lark' && intent.update.kind === 'started') {
            larkStarted.resolve()
          }
        },
      })

      const larkPair = h.service.issuePairing('test', principal)
      h.service.confirmPairing({ challengeId: larkPair.challenge.id, principal, code: larkPair.code })
      const store = (h.service as unknown as { deliveryStore: DeliveryStore }).deliveryStore
      const webIssue = store.issuePairing(webPrincipal, { ttlMs: 60_000, maxAttempts: 3 })
      const webOwner = store.confirmPairing({ challengeId: webIssue.challenge.id, principal: webPrincipal, code: webIssue.code })
      store.linkPrincipal({ owner: principal, linked: webPrincipal, expectedLinkedVersion: webOwner.version })

      await h.service.acceptInbound(inbound('evt-1d-seed', '初始化'))
      await h.service.tick()
      await h.service.whenIdle()
      const canonical = store.getActiveBinding(conversation)!

      let access: ReturnType<AssistantDeliveryService['bindNativeWebOwner']> | undefined
      const webFiber = h.ctx.plugin({
        name: 'web-1d-test',
        inject: ['assistantDelivery', 'agents', 'sessions', 'llm'],
        apply(wCtx) {
          access = wCtx.assistantDelivery.bindNativeWebOwner(wCtx, { principal: webPrincipal, workspace: root, preset: 'primary' })
        },
      })
      await webFiber

      const webHandle = await access!.resume({
        resumeSessionId: SessionId(canonical.sessionId),
        agentOptions: { provider: 'mock', model: 'delivery-model' },
      })

      const webContent = [{ type: 'text' as const, text: 'web finishes in grace' }]
      await access!.prompt({
        sessionId: canonical.sessionId,
        requestId: 'req-1d-web',
        text: 'web finishes in grace',
        content: webContent,
      }, async () => {
        webHandle.agent.followup(createUserMessage({ content: webContent, source: { kind: 'user', rpcId: 'req-1d-web' as never } }))
        return { accepted: true }
      }, new AbortController().signal)

      const larkAccepted = await h.service.acceptInbound(inbound('evt-1d-lark', 'lark blocks past grace'))
      const larkRunning = h.service.tick().then(() => h.service.whenIdle())
      await Promise.all([webEntered.promise, larkStarted.promise])

      const reloading = mode === 'service-reload'
        ? h.deliveryFiber.dispose()
        : h.deliveryFiber.update({ ...h.deliveryConfig, shutdownGraceMs: 120 }, true)
      finishWeb.resolve()
      await larkEntered.promise
      await Promise.all([reloading, larkRunning])

      const expectedCode = mode === 'service-reload' ? 'service-reload-interrupted' : 'config-reload-interrupted'
      const db = new DatabaseSync(join(root, 'delivery.sqlite'), { readOnly: true })
      try {
        expect(db.prepare('SELECT status, failure_code FROM inbox_messages WHERE event_id = ?').get('req-1d-web')).toEqual({
          status: 'processed',
          failure_code: null,
        })
        expect(db.prepare('SELECT status, failure_code FROM inbox_messages WHERE id = ?').get(larkAccepted.inboxId)).toEqual({
          status: 'dead_letter',
          failure_code: expectedCode,
        })
        expect(db.prepare('SELECT state FROM delivery_session_leases').all()).toEqual([{ state: 'released' }])
      } finally {
        db.close()
      }
      await h.ctx.fiber.dispose()
    }
  })

  test('Bug 1E: Web turn completed prior to reload while Lark co-holder keeps shared Agent non-idle stays processed', async () => {
    for (const mode of ['service-reload', 'config-reload'] as const) {
      const root = await mkdtemp(join(tmpdir(), `delivery-1e-pre-${mode}-`))
      roots.push(root)
      const saved = new Map<string, SavedSession>()
      const webPrincipal: ExternalPrincipalKey = { channel: 'web', account: 'browser', tenant: 'local', user: 'owner' }
      const webEntered = Promise.withResolvers<void>()
      const finishWeb = Promise.withResolvers<void>()
      const webCompleted = Promise.withResolvers<void>()
      const larkStarted = Promise.withResolvers<void>()
      const larkEntered = Promise.withResolvers<void>()
      let streamCount = 0

      const h = await createHarness(root, saved, async function* (options) {
        if (options.signal === undefined) yield* []
        streamCount += 1
        if (streamCount === 1) {
          yield { type: 'block-start', index: 0, blockType: 'text' }
          yield { type: 'text-delta', index: 0, text: '初始同步' }
          yield { type: 'block-end', index: 0, block: { type: 'text', text: '初始同步' } }
          yield { type: 'finish', reason: { kind: 'stop' } }
          return
        }
        if (streamCount === 2) {
          webEntered.resolve()
          await finishWeb.promise
          yield { type: 'block-start', index: 0, blockType: 'text' }
          yield { type: 'text-delta', index: 0, text: 'Web热更新前已完成' }
          yield { type: 'block-end', index: 0, block: { type: 'text', text: 'Web热更新前已完成' } }
          yield { type: 'finish', reason: { kind: 'stop' } }
          return
        }
        larkEntered.resolve()
        await new Promise<void>(resolve => {
          if (options.signal?.aborted) resolve()
          else options.signal?.addEventListener('abort', () => resolve(), { once: true })
        })
        throw new Error('lark aborted by reload')
      }, {
        shutdownGraceMs: 40,
        onProgress: intent => {
          if (intent.eventId === 'evt-1e-lark' && intent.update.kind === 'started') {
            larkStarted.resolve()
          }
        },
      })

      const larkPair = h.service.issuePairing('test', principal)
      h.service.confirmPairing({ challengeId: larkPair.challenge.id, principal, code: larkPair.code })
      const store = (h.service as unknown as { deliveryStore: DeliveryStore }).deliveryStore
      const webIssue = store.issuePairing(webPrincipal, { ttlMs: 60_000, maxAttempts: 3 })
      const webOwner = store.confirmPairing({ challengeId: webIssue.challenge.id, principal: webPrincipal, code: webIssue.code })
      store.linkPrincipal({ owner: principal, linked: webPrincipal, expectedLinkedVersion: webOwner.version })

      await h.service.acceptInbound(inbound('evt-1e-seed', '初始化'))
      await h.service.tick()
      await h.service.whenIdle()
      const canonical = store.getActiveBinding(conversation)!

      let access: ReturnType<AssistantDeliveryService['bindNativeWebOwner']> | undefined
      const webFiber = h.ctx.plugin({
        name: 'web-1e-test',
        inject: ['assistantDelivery', 'agents', 'sessions', 'llm'],
        apply(wCtx) {
          access = wCtx.assistantDelivery.bindNativeWebOwner(wCtx, { principal: webPrincipal, workspace: root, preset: 'primary' })
        },
      })
      await webFiber

      const webHandle = await access!.resume({
        resumeSessionId: SessionId(canonical.sessionId),
        agentOptions: { provider: 'mock', model: 'delivery-model' },
      })
      h.ctx.on('session/event', (session, event) => {
        if (session === webHandle.agent.session && event.type === 'turn/end' && event.data.turn === 2 && event.data.reason.kind === 'completed') {
          webCompleted.resolve()
        }
      })

      const webContent = [{ type: 'text' as const, text: 'web already finished before reload' }]
      await access!.prompt({
        sessionId: canonical.sessionId,
        requestId: 'req-1e-web',
        text: 'web already finished before reload',
        content: webContent,
      }, async () => {
        webHandle.agent.followup(createUserMessage({ content: webContent, source: { kind: 'user', rpcId: 'req-1e-web' as never } }))
        return { accepted: true }
      }, new AbortController().signal)

      // Start Lark co-holder before Web finishes so shared Agent stays non-idle across Web turn/end
      const larkAccepted = await h.service.acceptInbound(inbound('evt-1e-lark', 'lark keeps agent busy'))
      const larkRunning = h.service.tick().then(() => h.service.whenIdle())
      await Promise.all([webEntered.promise, larkStarted.promise])
      finishWeb.resolve()
      await Promise.all([webCompleted.promise, larkEntered.promise])
      // Prove NativeWebOwner entry stayed open due to active Lark co-holder
      expect(access!.get(canonical.sessionId) === webHandle.agent).toBe(true)

      if (mode === 'service-reload') {
        await h.deliveryFiber.dispose()
      } else {
        await h.deliveryFiber.update({ ...h.deliveryConfig, shutdownGraceMs: 35 }, true)
      }
      await larkRunning

      const expectedCode = mode === 'service-reload' ? 'service-reload-interrupted' : 'config-reload-interrupted'
      const db = new DatabaseSync(join(root, 'delivery.sqlite'), { readOnly: true })
      try {
        expect(db.prepare('SELECT status, failure_code FROM inbox_messages WHERE event_id = ?').get('req-1e-web')).toEqual({
          status: 'processed',
          failure_code: null,
        })
        expect(db.prepare('SELECT status, failure_code FROM inbox_messages WHERE id = ?').get(larkAccepted.inboxId)).toEqual({
          status: 'dead_letter',
          failure_code: expectedCode,
        })
        expect(db.prepare('SELECT state FROM delivery_session_leases').all()).toEqual([{ state: 'released' }])
      } finally {
        db.close()
      }
      await h.ctx.fiber.dispose()
    }
  })

  test('Bug 1F-2: out-of-order mixed entry.inputs preserves completed later Web turn across graceMs=0 and graceMs>0 dispose', async () => {
    for (const shutdownGraceMs of [0, 30] as const) {
      const root = await mkdtemp(join(tmpdir(), `delivery-1f2-grace-${shutdownGraceMs}-`))
      roots.push(root)
      const saved = new Map<string, SavedSession>()
      const webPrincipal: ExternalPrincipalKey = { channel: 'web', account: 'browser', tenant: 'local', user: 'owner' }
      const slowEntered = Promise.withResolvers<void>()
      const releaseSlowInvoke = Promise.withResolvers<void>()
      const fastCompleted = Promise.withResolvers<void>()
      let streamCount = 0

      const h = await createHarness(root, saved, async function* (options) {
        if (options.signal === undefined) yield* []
        streamCount += 1
        if (streamCount === 1) {
          yield { type: 'block-start', index: 0, blockType: 'text' }
          yield { type: 'text-delta', index: 0, text: '初始同步' }
          yield { type: 'block-end', index: 0, block: { type: 'text', text: '初始同步' } }
          yield { type: 'finish', reason: { kind: 'stop' } }
          return
        }
        yield { type: 'block-start', index: 0, blockType: 'text' }
        yield { type: 'text-delta', index: 0, text: '后发先至完成' }
        yield { type: 'block-end', index: 0, block: { type: 'text', text: '后发先至完成' } }
        yield { type: 'finish', reason: { kind: 'stop' } }
      }, { shutdownGraceMs })

      const larkPair = h.service.issuePairing('test', principal)
      h.service.confirmPairing({ challengeId: larkPair.challenge.id, principal, code: larkPair.code })
      const store = (h.service as unknown as { deliveryStore: DeliveryStore }).deliveryStore
      const webIssue = store.issuePairing(webPrincipal, { ttlMs: 60_000, maxAttempts: 3 })
      const webOwner = store.confirmPairing({ challengeId: webIssue.challenge.id, principal: webPrincipal, code: webIssue.code })
      store.linkPrincipal({ owner: principal, linked: webPrincipal, expectedLinkedVersion: webOwner.version })

      await h.service.acceptInbound(inbound(`evt-1f2-seed-${shutdownGraceMs}`, '初始化'))
      await h.service.tick()
      await h.service.whenIdle()
      const canonical = store.getActiveBinding(conversation)!

      let access: ReturnType<AssistantDeliveryService['bindNativeWebOwner']> | undefined
      const webFiber = h.ctx.plugin({
        name: `web-1f2-test-${shutdownGraceMs}`,
        inject: ['assistantDelivery', 'agents', 'sessions', 'llm'],
        apply(wCtx) {
          access = wCtx.assistantDelivery.bindNativeWebOwner(wCtx, { principal: webPrincipal, workspace: root, preset: 'primary' })
        },
      })
      await webFiber

      const webHandle = await access!.resume({
        resumeSessionId: SessionId(canonical.sessionId),
        agentOptions: { provider: 'mock', model: 'delivery-model' },
      })
      h.ctx.on('session/event', (session, event) => {
        if (session === webHandle.agent.session && event.type === 'turn/end' && event.data.turn === 2 && event.data.reason.kind === 'completed') {
          fastCompleted.resolve()
        }
      })

      const slowContent = [{ type: 'text' as const, text: 'slow first input' }]
      const slowPrompt = access!.prompt({
        sessionId: canonical.sessionId,
        requestId: 'req-slow-first',
        text: 'slow first input',
        content: slowContent,
      }, async () => {
        slowEntered.resolve()
        await releaseSlowInvoke.promise
        return { accepted: true }
      }, new AbortController().signal)
      await slowEntered.promise

      const fastContent = [{ type: 'text' as const, text: 'fast second input' }]
      await access!.prompt({
        sessionId: canonical.sessionId,
        requestId: 'req-fast-second',
        text: 'fast second input',
        content: fastContent,
      }, async () => {
        webHandle.agent.followup(createUserMessage({ content: fastContent, source: { kind: 'user', rpcId: 'req-fast-second' as never } }))
        return { accepted: true }
      }, new AbortController().signal)
      await fastCompleted.promise

      await h.deliveryFiber.dispose()

      const db = new DatabaseSync(join(root, 'delivery.sqlite'), { readOnly: true })
      try {
        expect(db.prepare('SELECT status, failure_code FROM inbox_messages WHERE event_id = ?').get('req-fast-second')).toEqual({
          status: 'processed',
          failure_code: null,
        })
        expect(db.prepare('SELECT status, failure_code FROM inbox_messages WHERE event_id = ?').get('req-slow-first')).toEqual({
          status: 'dead_letter',
          failure_code: 'service-reload-interrupted',
        })
        expect(db.prepare('SELECT state FROM delivery_session_leases').all()).toEqual([{ state: 'released' }])
      } finally {
        db.close()
      }

      releaseSlowInvoke.resolve()
      await expect(slowPrompt).rejects.toThrow()

      const dbAfterSlowSettles = new DatabaseSync(join(root, 'delivery.sqlite'), { readOnly: true })
      try {
        expect(dbAfterSlowSettles.prepare('SELECT status, failure_code FROM inbox_messages WHERE event_id = ?').get('req-slow-first')).toEqual({
          status: 'dead_letter',
          failure_code: 'service-reload-interrupted',
        })
      } finally {
        dbAfterSlowSettles.close()
      }
      await h.ctx.fiber.dispose()
    }
  })

  test('Single Web turn completed right before teardown without Lark co-holder stays processed across service-reload, config-reload, and webFiber.dispose()', async () => {
    for (const mode of ['service-reload', 'config-reload', 'web-fiber-dispose'] as const) {
      const root = await mkdtemp(join(tmpdir(), `delivery-single-web-${mode}-`))
      roots.push(root)
      const saved = new Map<string, SavedSession>()
      const webPrincipal: ExternalPrincipalKey = { channel: 'web', account: 'browser', tenant: 'local', user: 'owner' }
      const completed = Promise.withResolvers<void>()

      const h = await createHarness(root, saved, async function* (options) {
        if (options.signal === undefined) yield* []
        yield { type: 'block-start', index: 0, blockType: 'text' }
        yield { type: 'text-delta', index: 0, text: '单端Web已完成' }
        yield { type: 'block-end', index: 0, block: { type: 'text', text: '单端Web已完成' } }
        yield { type: 'finish', reason: { kind: 'stop' } }
      }, { shutdownGraceMs: 40, leaseMs: 10_000 })

      const store = (h.service as unknown as { deliveryStore: DeliveryStore }).deliveryStore
      store.handoffOwner(webPrincipal)
      let access: ReturnType<AssistantDeliveryService['bindNativeWebOwner']> | undefined
      const webFiber = h.ctx.plugin({
        name: `web-single-${mode}`,
        inject: ['assistantDelivery', 'agents', 'sessions', 'llm'],
        apply(wCtx) {
          access = wCtx.assistantDelivery.bindNativeWebOwner(wCtx, { principal: webPrincipal, workspace: root, preset: 'primary' })
        },
      })
      await webFiber

      const sessionId = `single-web-sess-${mode}`
      const handle = await access!.create({
        sessionId: sessionId as SessionId,
        meta: { cwd: root, agentPreset: 'primary' },
        agentOptions: { provider: 'mock', model: 'delivery-model' },
      })
      h.ctx.on('session/event', (session, event) => {
        if (session === handle.agent.session && event.type === 'turn/end' && event.data.turn === 1 && event.data.reason.kind === 'completed') {
          completed.resolve()
        }
      })

      const requestId = `req-single-web-${mode}`
      const content = [{ type: 'text' as const, text: 'single web turn completed' }]
      await access!.prompt({
        sessionId,
        requestId,
        text: 'single web turn completed',
        content,
      }, async () => {
        handle.agent.followup(createUserMessage({ content, source: { kind: 'user', rpcId: requestId as never } }))
        return { accepted: true }
      }, new AbortController().signal)
      await completed.promise

      // Entry must still be open before the 100ms idle timer closes it
      expect(access!.get(sessionId)).toBe(handle.agent)

      if (mode === 'service-reload') {
        await h.deliveryFiber.dispose()
      } else if (mode === 'config-reload') {
        await h.deliveryFiber.update({ ...h.deliveryConfig, shutdownGraceMs: 35 }, true)
      } else {
        await webFiber.dispose()
      }

      const db = new DatabaseSync(join(root, 'delivery.sqlite'), { readOnly: true })
      try {
        expect(db.prepare('SELECT status, failure_code FROM inbox_messages WHERE event_id = ?').get(requestId)).toEqual({
          status: 'processed',
          failure_code: null,
        })
        expect(db.prepare('SELECT state FROM delivery_session_leases WHERE session_id = ?').get(sessionId)).toEqual({
          state: 'released',
        })
      } finally {
        db.close()
      }
      await h.ctx.fiber.dispose()
    }
  })

  test('followup-completed-normal-return: completed Web turn whose invoke() returns normally after dispose settles once as processed', async () => {
    const root = await mkdtemp(join(tmpdir(), 'delivery-followup-completed-normal-'))
    roots.push(root)
    const saved = new Map<string, SavedSession>()
    const webPrincipal: ExternalPrincipalKey = { channel: 'web', account: 'browser', tenant: 'local', user: 'owner' }
    const completed = Promise.withResolvers<void>()
    const releaseSlowInvoke = Promise.withResolvers<void>()
    const finishInboxSpy = vi.spyOn(DeliveryStore.prototype, 'finishInbox')

    try {
      const h = await createHarness(root, saved, async function* (options) {
        if (options.signal === undefined) yield* []
        yield { type: 'block-start', index: 0, blockType: 'text' }
        yield { type: 'text-delta', index: 0, text: '跟进完成但invoke仍在等' }
        yield { type: 'block-end', index: 0, block: { type: 'text', text: '跟进完成但invoke仍在等' } }
        yield { type: 'finish', reason: { kind: 'stop' } }
      }, { shutdownGraceMs: 40, leaseMs: 10_000 })

      const store = (h.service as unknown as { deliveryStore: DeliveryStore }).deliveryStore
      store.handoffOwner(webPrincipal)
      let access: ReturnType<AssistantDeliveryService['bindNativeWebOwner']> | undefined
      const webFiber = h.ctx.plugin({
        name: 'web-followup-completed-normal-return',
        inject: ['assistantDelivery', 'agents', 'sessions', 'llm'],
        apply(wCtx) {
          access = wCtx.assistantDelivery.bindNativeWebOwner(wCtx, { principal: webPrincipal, workspace: root, preset: 'primary' })
        },
      })
      await webFiber

      const sessionId = 'followup-completed-sess'
      const handle = await access!.create({
        sessionId: sessionId as SessionId,
        meta: { cwd: root, agentPreset: 'primary' },
        agentOptions: { provider: 'mock', model: 'delivery-model' },
      })
      h.ctx.on('session/event', (session, event) => {
        if (session === handle.agent.session && event.type === 'turn/end' && event.data.turn === 1 && event.data.reason.kind === 'completed') {
          completed.resolve()
        }
      })

      const content = [{ type: 'text' as const, text: 'slow invoke after completed followup' }]
      const slowPrompt = access!.prompt({
        sessionId,
        requestId: 'req-slow-first',
        text: 'slow invoke after completed followup',
        content,
      }, async () => {
        handle.agent.followup(createUserMessage({ content, source: { kind: 'user', rpcId: 'req-slow-first' as never } }))
        await releaseSlowInvoke.promise
        return { accepted: true }
      }, new AbortController().signal)
      await completed.promise

      expect(access!.get(sessionId)).toBe(handle.agent)
      await h.deliveryFiber.dispose()

      expect(finishInboxSpy).toHaveBeenCalledTimes(1)
      const db = new DatabaseSync(join(root, 'delivery.sqlite'), { readOnly: true })
      try {
        expect(db.prepare('SELECT status, failure_code FROM inbox_messages WHERE event_id = ?').get('req-slow-first')).toEqual({
          status: 'processed',
          failure_code: null,
        })
        expect(db.prepare('SELECT state FROM delivery_session_leases WHERE session_id = ?').get(sessionId)).toEqual({
          state: 'released',
        })
      } finally {
        db.close()
      }

      releaseSlowInvoke.resolve()
      await expect(slowPrompt).rejects.toThrow()
      expect(finishInboxSpy).toHaveBeenCalledTimes(1)

      const dbAfter = new DatabaseSync(join(root, 'delivery.sqlite'), { readOnly: true })
      try {
        expect(dbAfter.prepare('SELECT status, failure_code FROM inbox_messages WHERE event_id = ?').get('req-slow-first')).toEqual({
          status: 'processed',
          failure_code: null,
        })
      } finally {
        dbAfter.close()
      }
      await h.ctx.fiber.dispose()
    } finally {
      releaseSlowInvoke.resolve()
      finishInboxSpy.mockRestore()
    }
  })

  test('1F-3b: multi-turn maxExecutionMs timeout preserves earlier completed turn and dead-letters timed-out turn', async () => {
    const root = await mkdtemp(join(tmpdir(), 'delivery-1f3b-timeout-'))
    roots.push(root)
    const saved = new Map<string, SavedSession>()
    const webPrincipal: ExternalPrincipalKey = { channel: 'web', account: 'browser', tenant: 'local', user: 'owner' }
    const turn1Completed = Promise.withResolvers<void>()
    const turn2Entered = Promise.withResolvers<void>()
    let streamCount = 0

    const h = await createHarness(root, saved, async function* (options) {
      if (options.signal === undefined) yield* []
      streamCount += 1
      if (streamCount === 1) {
        yield { type: 'block-start', index: 0, blockType: 'text' }
        yield { type: 'text-delta', index: 0, text: '第一轮已完成' }
        yield { type: 'block-end', index: 0, block: { type: 'text', text: '第一轮已完成' } }
        yield { type: 'finish', reason: { kind: 'stop' } }
        return
      }
      turn2Entered.resolve()
      await new Promise<void>(resolve => {
        if (options.signal?.aborted) resolve()
        else options.signal?.addEventListener('abort', () => resolve(), { once: true })
      })
      throw new Error('turn 2 execution timeout')
    }, { shutdownGraceMs: 40, leaseMs: 10_000 })

    const store = (h.service as unknown as { deliveryStore: DeliveryStore }).deliveryStore
    store.handoffOwner(webPrincipal)
    let access: ReturnType<AssistantDeliveryService['bindNativeWebOwner']> | undefined
    const webFiber = h.ctx.plugin({
      name: 'web-1f3b-test',
      inject: ['assistantDelivery', 'agents', 'sessions', 'llm'],
      apply(wCtx) {
        access = wCtx.assistantDelivery.bindNativeWebOwner(wCtx, {
          principal: webPrincipal,
          workspace: root,
          preset: 'primary',
          maxExecutionMs: 250,
        })
      },
    })
    await webFiber

    const sessionId = 'multi-turn-timeout-sess'
    const handle = await access!.create({
      sessionId: sessionId as SessionId,
      meta: { cwd: root, agentPreset: 'primary' },
      agentOptions: { provider: 'mock', model: 'delivery-model' },
    })
    h.ctx.on('session/event', (session, event) => {
      if (session === handle.agent.session && event.type === 'turn/end' && event.data.turn === 1 && event.data.reason.kind === 'completed') {
        turn1Completed.resolve()
      }
    })

    const content1 = [{ type: 'text' as const, text: 'turn 1 completes before timeout' }]
    await access!.prompt({
      sessionId,
      requestId: 'req-t1',
      text: content1[0]!.text,
      content: content1,
    }, async () => {
      handle.agent.followup(createUserMessage({ content: content1, source: { kind: 'user', rpcId: 'req-t1' as never } }))
      return { accepted: true }
    }, new AbortController().signal)
    await turn1Completed.promise
    await handle.agent.whenIdle()

    // Ensure req-t2 shares the exact same open NativeWebOwner entry
    expect(access!.get(sessionId)).toBe(handle.agent)
    const content2 = [{ type: 'text' as const, text: 'turn 2 exceeds maxExecutionMs' }]
    await access!.prompt({
      sessionId,
      requestId: 'req-t2',
      text: content2[0]!.text,
      content: content2,
    }, async () => {
      handle.agent.followup(createUserMessage({ content: content2, source: { kind: 'user', rpcId: 'req-t2' as never } }))
      return { accepted: true }
    }, new AbortController().signal)
    await turn2Entered.promise

    await vi.waitFor(() => {
      expect(store.getInboxByProviderEvent('web', 'browser', 'req-t2')?.status).toBe('dead_letter')
      expect(store.getInboxByProviderEvent('web', 'browser', 'req-t1')?.status).toBe('processed')
    }, { timeout: 3_000 })

    const db = new DatabaseSync(join(root, 'delivery.sqlite'), { readOnly: true })
    try {
      expect(db.prepare('SELECT status, failure_code FROM inbox_messages WHERE event_id = ?').get('req-t1')).toEqual({
        status: 'processed',
        failure_code: null,
      })
      expect(db.prepare('SELECT status, failure_code FROM inbox_messages WHERE event_id = ?').get('req-t2')).toEqual({
        status: 'dead_letter',
        failure_code: 'native-input-failed',
      })
      expect(db.prepare('SELECT state FROM delivery_session_leases WHERE session_id = ?').get(sessionId)).toEqual({
        state: 'released',
      })
    } finally {
      db.close()
    }
    await h.ctx.fiber.dispose()
  })

  test('1F-3b-variant2: post-deadline dispose() preserves earlier completed turn and dead-letters timed-out turn', async () => {
    const root = await mkdtemp(join(tmpdir(), 'delivery-1f3b-v2-'))
    roots.push(root)
    const saved = new Map<string, SavedSession>()
    const webPrincipal: ExternalPrincipalKey = { channel: 'web', account: 'browser', tenant: 'local', user: 'owner' }
    const turn1Completed = Promise.withResolvers<void>()
    const turn2Entered = Promise.withResolvers<void>()
    const nativeTimeout = AbortSignal.timeout.bind(AbortSignal).bind(AbortSignal)
    let deadlineSignal: AbortSignal | undefined
    const timeoutSpy = vi.spyOn(AbortSignal, 'timeout').mockImplementation(ms => {
      const signal = nativeTimeout(ms)
      if (ms === 400 && deadlineSignal === undefined) deadlineSignal = signal
      return signal
    })
    let streamCount = 0

    try {
      const h = await createHarness(root, saved, async function* (options) {
        if (options.signal === undefined) yield* []
        streamCount += 1
        if (streamCount === 1) {
          yield { type: 'block-start', index: 0, blockType: 'text' }
          yield { type: 'text-delta', index: 0, text: '第一轮已完成' }
          yield { type: 'block-end', index: 0, block: { type: 'text', text: '第一轮已完成' } }
          yield { type: 'finish', reason: { kind: 'stop' } }
          return
        }
        turn2Entered.resolve()
        await new Promise<void>(resolve => {
          if (options.signal?.aborted) resolve()
          else options.signal?.addEventListener('abort', () => resolve(), { once: true })
        })
        throw new Error('turn 2 aborted after deadline')
      }, { shutdownGraceMs: 40, leaseMs: 10_000 })

      const store = (h.service as unknown as { deliveryStore: DeliveryStore }).deliveryStore
      store.handoffOwner(webPrincipal)
      let access: ReturnType<AssistantDeliveryService['bindNativeWebOwner']> | undefined
      const webFiber = h.ctx.plugin({
        name: 'web-1f3b-v2-test',
        inject: ['assistantDelivery', 'agents', 'sessions', 'llm'],
        apply(wCtx) {
          access = wCtx.assistantDelivery.bindNativeWebOwner(wCtx, {
            principal: webPrincipal,
            workspace: root,
            preset: 'primary',
            maxExecutionMs: 400,
          })
        },
      })
      await webFiber

      const sessionId = 'multi-turn-post-deadline-dispose'
      const handle = await access!.create({
        sessionId: sessionId as SessionId,
        meta: { cwd: root, agentPreset: 'primary' },
        agentOptions: { provider: 'mock', model: 'delivery-model' },
      })
      expect(deadlineSignal).toBeDefined()
      h.ctx.on('session/event', (session, event) => {
        if (session === handle.agent.session && event.type === 'turn/end' && event.data.turn === 1 && event.data.reason.kind === 'completed') {
          turn1Completed.resolve()
        }
      })

      const content1 = [{ type: 'text' as const, text: 'turn 1 completes prior to deadline' }]
      await access!.prompt({
        sessionId,
        requestId: 'req-t1',
        text: content1[0]!.text,
        content: content1,
      }, async () => {
        handle.agent.followup(createUserMessage({ content: content1, source: { kind: 'user', rpcId: 'req-t1' as never } }))
        return { accepted: true }
      }, new AbortController().signal)
      await turn1Completed.promise
      await handle.agent.whenIdle()

      const content2 = [{ type: 'text' as const, text: 'turn 2 crosses deadline then dispose' }]
      await access!.prompt({
        sessionId,
        requestId: 'req-t2',
        text: content2[0]!.text,
        content: content2,
      }, async () => {
        handle.agent.followup(createUserMessage({ content: content2, source: { kind: 'user', rpcId: 'req-t2' as never } }))
        return { accepted: true }
      }, new AbortController().signal)
      await turn2Entered.promise

      await new Promise<void>(resolve => {
        if (deadlineSignal!.aborted) resolve()
        else deadlineSignal!.addEventListener('abort', () => resolve(), { once: true })
      })
      expect(deadlineSignal!.aborted).toBe(true)

      await h.deliveryFiber.dispose()

      const db = new DatabaseSync(join(root, 'delivery.sqlite'), { readOnly: true })
      try {
        expect(db.prepare('SELECT status, failure_code FROM inbox_messages WHERE event_id = ?').get('req-t1')).toEqual({
          status: 'processed',
          failure_code: null,
        })
        expect(db.prepare('SELECT status, failure_code FROM inbox_messages WHERE event_id = ?').get('req-t2')).toEqual({
          status: 'dead_letter',
          failure_code: 'native-input-failed',
        })
        expect(db.prepare('SELECT state FROM delivery_session_leases WHERE session_id = ?').get(sessionId)).toEqual({
          state: 'released',
        })
      } finally {
        db.close()
      }
      await h.ctx.fiber.dispose()
    } finally {
      timeoutSpy.mockRestore()
    }
  })

  test('1F-3: single turn whose deadline aborts before turn/end settles as dead_letter native-input-failed', async () => {
    const root = await mkdtemp(join(tmpdir(), 'delivery-1f3-single-deadline-'))
    roots.push(root)
    const saved = new Map<string, SavedSession>()
    const webPrincipal: ExternalPrincipalKey = { channel: 'web', account: 'browser', tenant: 'local', user: 'owner' }
    const deadlineAborted = Promise.withResolvers<void>()
    const turnEnded = Promise.withResolvers<void>()
    const nativeTimeout = AbortSignal.timeout.bind(AbortSignal).bind(AbortSignal)
    let deadlineSignal: AbortSignal | undefined
    const timeoutSpy = vi.spyOn(AbortSignal, 'timeout').mockImplementation(ms => {
      const signal = nativeTimeout(ms)
      if (ms === 400 && deadlineSignal === undefined) {
        deadlineSignal = signal
        signal.addEventListener('abort', () => deadlineAborted.resolve(), { once: true })
      }
      return signal
    })

    try {
      const h = await createHarness(root, saved, async function* () {
        // Ignore request.signal until maxExecutionMs aborts deadlineSignal, then emit finish
        await deadlineAborted.promise
        yield { type: 'block-start', index: 0, blockType: 'text' }
        yield { type: 'text-delta', index: 0, text: '超时后才结束' }
        yield { type: 'block-end', index: 0, block: { type: 'text', text: '超时后才结束' } }
        yield { type: 'finish', reason: { kind: 'stop' } }
      }, { shutdownGraceMs: 40, leaseMs: 10_000 })

      const store = (h.service as unknown as { deliveryStore: DeliveryStore }).deliveryStore
      store.handoffOwner(webPrincipal)
      let access: ReturnType<AssistantDeliveryService['bindNativeWebOwner']> | undefined
      const webFiber = h.ctx.plugin({
        name: 'web-1f3-test',
        inject: ['assistantDelivery', 'agents', 'sessions', 'llm'],
        apply(wCtx) {
          access = wCtx.assistantDelivery.bindNativeWebOwner(wCtx, {
            principal: webPrincipal,
            workspace: root,
            preset: 'primary',
            maxExecutionMs: 400,
          })
        },
      })
      await webFiber

      const sessionId = 'single-turn-post-deadline'
      const handle = await access!.create({
        sessionId: sessionId as SessionId,
        meta: { cwd: root, agentPreset: 'primary' },
        agentOptions: { provider: 'mock', model: 'delivery-model' },
      })
      expect(deadlineSignal).toBeDefined()
      h.ctx.on('session/event', (session, event) => {
        if (session === handle.agent.session && event.type === 'turn/end' && event.data.turn === 1) {
          turnEnded.resolve()
        }
      })

      const content = [{ type: 'text' as const, text: 'single turn finishes after deadline abort' }]
      await access!.prompt({
        sessionId,
        requestId: 'req-t1',
        text: content[0]!.text,
        content,
      }, async () => {
        handle.agent.followup(createUserMessage({ content, source: { kind: 'user', rpcId: 'req-t1' as never } }))
        return { accepted: true }
      }, new AbortController().signal)

      await turnEnded.promise
      expect(deadlineSignal!.aborted).toBe(true)

      await vi.waitFor(() => {
        expect(store.getInboxByProviderEvent('web', 'browser', 'req-t1')?.status).toBe('dead_letter')
      }, { timeout: 3_000 })

      const db = new DatabaseSync(join(root, 'delivery.sqlite'), { readOnly: true })
      try {
        expect(db.prepare('SELECT status, failure_code FROM inbox_messages WHERE event_id = ?').get('req-t1')).toEqual({
          status: 'dead_letter',
          failure_code: 'native-input-failed',
        })
        expect(db.prepare('SELECT state FROM delivery_session_leases WHERE session_id = ?').get(sessionId)).toEqual({
          state: 'released',
        })
      } finally {
        db.close()
      }
      await h.ctx.fiber.dispose()
    } finally {
      timeoutSpy.mockRestore()
    }
  })

  test('co-holder partial expiry Subcase 1: holder1 expires while holder2 remains active -> get() and prompt() succeed on holder2', async () => {
    const root = await mkdtemp(join(tmpdir(), 'delivery-coholder-subcase1-'))
    roots.push(root)
    const saved = new Map<string, SavedSession>()
    const webPrincipal: ExternalPrincipalKey = { channel: 'web', account: 'browser', tenant: 'local', user: 'owner' }
    const turn1Completed = Promise.withResolvers<void>()
    const turn2Completed = Promise.withResolvers<void>()
    const holder1Deadline = new AbortController()
    const holder2Deadline = new AbortController()
    const nativeTimeout = AbortSignal.timeout.bind(AbortSignal)
    let timeoutCalls = 0
    const timeoutSpy = vi.spyOn(AbortSignal, 'timeout').mockImplementation(ms => {
      if (ms === 2_000) {
        timeoutCalls += 1
        if (timeoutCalls === 1) return holder1Deadline.signal
        if (timeoutCalls === 2) return holder2Deadline.signal
      }
      return nativeTimeout(ms)
    })

    try {
      const h = await createHarness(root, saved, async function* (options, callIndex) {
        if (options.signal === undefined) yield* []
        yield { type: 'block-start', index: 0, blockType: 'text' }
        yield { type: 'text-delta', index: 0, text: `第${callIndex}轮完成` }
        yield { type: 'block-end', index: 0, block: { type: 'text', text: `第${callIndex}轮完成` } }
        yield { type: 'finish', reason: { kind: 'stop' } }
      }, { shutdownGraceMs: 40, leaseMs: 10_000 })

      const store = (h.service as unknown as { deliveryStore: DeliveryStore }).deliveryStore
      store.handoffOwner(webPrincipal)
      let access: ReturnType<AssistantDeliveryService['bindNativeWebOwner']> | undefined
      const webFiber = h.ctx.plugin({
        name: 'web-coholder-subcase1',
        inject: ['assistantDelivery', 'agents', 'sessions', 'llm'],
        apply(wCtx) {
          access = wCtx.assistantDelivery.bindNativeWebOwner(wCtx, {
            principal: webPrincipal,
            workspace: root,
            preset: 'primary',
            maxExecutionMs: 2_000,
          })
        },
      })
      await webFiber

      const sessionId = 'coholder-partial-expiry-sub1'
      const handle1 = await access!.create({
        sessionId: sessionId as SessionId,
        meta: { cwd: root, agentPreset: 'primary' },
        agentOptions: { provider: 'mock', model: 'delivery-model' },
      })
      const handle2 = await access!.resume({
        resumeSessionId: sessionId as SessionId,
        agentOptions: { provider: 'mock', model: 'delivery-model' },
      })
      expect(handle2.agent).toBe(handle1.agent)

      h.ctx.on('session/event', (session, event) => {
        if (session !== handle2.agent.session || event.type !== 'turn/end' || event.data.reason.kind !== 'completed') return
        if (event.data.turn === 1) turn1Completed.resolve()
        if (event.data.turn === 2) turn2Completed.resolve()
      })

      const content1 = [{ type: 'text' as const, text: 'turn 1 on coholders' }]
      await access!.prompt({
        sessionId,
        requestId: 'req-t1',
        text: content1[0]!.text,
        content: content1,
      }, async () => {
        handle1.agent.followup(createUserMessage({ content: content1, source: { kind: 'user', rpcId: 'req-t1' as never } }))
        return { accepted: true }
      }, new AbortController().signal)
      await turn1Completed.promise
      await handle1.agent.whenIdle()

      // Expire holder1 while holder2 remains active
      holder1Deadline.abort(new DOMException('holder1 expired', 'TimeoutError'))
      expect(holder1Deadline.signal.aborted).toBe(true)
      expect(holder2Deadline.signal.aborted).toBe(false)

      // get(sessionId) must skip expired holder1 and succeed via active holder2
      expect(access!.get(sessionId)).toBe(handle2.agent)

      // Subsequent prompt() must skip expired holder1 and succeed on active holder2
      const content2 = [{ type: 'text' as const, text: 'turn 2 after holder1 expired' }]
      await expect(access!.prompt({
        sessionId,
        requestId: 'req-t2',
        text: content2[0]!.text,
        content: content2,
      }, async () => {
        handle2.agent.followup(createUserMessage({ content: content2, source: { kind: 'user', rpcId: 'req-t2' as never } }))
        return { accepted: true }
      }, new AbortController().signal)).resolves.toEqual({ accepted: true })

      await turn2Completed.promise
      await handle2.agent.whenIdle()

      await vi.waitFor(() => {
        expect(store.getInboxByProviderEvent('web', 'browser', 'req-t2')?.status).toBe('processed')
        expect(store.getInboxByProviderEvent('web', 'browser', 'req-t1')?.status).toBe('processed')
      }, { timeout: 3_000 })

      const db = new DatabaseSync(join(root, 'delivery.sqlite'), { readOnly: true })
      try {
        expect(db.prepare('SELECT status, failure_code FROM inbox_messages WHERE event_id = ?').get('req-t1')).toEqual({
          status: 'processed',
          failure_code: null,
        })
        expect(db.prepare('SELECT status, failure_code FROM inbox_messages WHERE event_id = ?').get('req-t2')).toEqual({
          status: 'processed',
          failure_code: null,
        })
        expect(db.prepare('SELECT state FROM delivery_session_leases WHERE session_id = ?').get(sessionId)).toEqual({
          state: 'released',
        })
      } finally {
        db.close()
      }
      await h.ctx.fiber.dispose()
    } finally {
      timeoutSpy.mockRestore()
    }
  })

  test('co-holder partial expiry Subcase 2: in-flight turn under active holder2 completes after holder1 expired, then dispose() preserves processed', async () => {
    const root = await mkdtemp(join(tmpdir(), 'delivery-coholder-subcase2-'))
    roots.push(root)
    const saved = new Map<string, SavedSession>()
    const webPrincipal: ExternalPrincipalKey = { channel: 'web', account: 'browser', tenant: 'local', user: 'owner' }
    const turn1Completed = Promise.withResolvers<void>()
    const turn2Entered = Promise.withResolvers<void>()
    const turn2Gate = Promise.withResolvers<void>()
    const turn2Completed = Promise.withResolvers<void>()
    const holder1Deadline = new AbortController()
    const holder2Deadline = new AbortController()
    const nativeTimeout = AbortSignal.timeout.bind(AbortSignal)
    let timeoutCalls = 0
    const timeoutSpy = vi.spyOn(AbortSignal, 'timeout').mockImplementation(ms => {
      if (ms === 2_000) {
        timeoutCalls += 1
        if (timeoutCalls === 1) return holder1Deadline.signal
        if (timeoutCalls === 2) return holder2Deadline.signal
      }
      return nativeTimeout(ms)
    })

    try {
      const h = await createHarness(root, saved, async function* (options, callIndex) {
        if (options.signal === undefined) yield* []
        if (callIndex === 2) {
          turn2Entered.resolve()
          await turn2Gate.promise
        }
        yield { type: 'block-start', index: 0, blockType: 'text' }
        yield { type: 'text-delta', index: 0, text: `第${callIndex}轮完成` }
        yield { type: 'block-end', index: 0, block: { type: 'text', text: `第${callIndex}轮完成` } }
        yield { type: 'finish', reason: { kind: 'stop' } }
      }, { shutdownGraceMs: 40, leaseMs: 10_000 })

      const store = (h.service as unknown as { deliveryStore: DeliveryStore }).deliveryStore
      store.handoffOwner(webPrincipal)
      let access: ReturnType<AssistantDeliveryService['bindNativeWebOwner']> | undefined
      const webFiber = h.ctx.plugin({
        name: 'web-coholder-subcase2',
        inject: ['assistantDelivery', 'agents', 'sessions', 'llm'],
        apply(wCtx) {
          access = wCtx.assistantDelivery.bindNativeWebOwner(wCtx, {
            principal: webPrincipal,
            workspace: root,
            preset: 'primary',
            maxExecutionMs: 2_000,
          })
        },
      })
      await webFiber

      const sessionId = 'coholder-partial-expiry-sub2'
      const handle1 = await access!.create({
        sessionId: sessionId as SessionId,
        meta: { cwd: root, agentPreset: 'primary' },
        agentOptions: { provider: 'mock', model: 'delivery-model' },
      })
      const handle2 = await access!.resume({
        resumeSessionId: sessionId as SessionId,
        agentOptions: { provider: 'mock', model: 'delivery-model' },
      })

      h.ctx.on('session/event', (session, event) => {
        if (session !== handle2.agent.session || event.type !== 'turn/end' || event.data.reason.kind !== 'completed') return
        if (event.data.turn === 1) turn1Completed.resolve()
        if (event.data.turn === 2) turn2Completed.resolve()
      })

      const content1 = [{ type: 'text' as const, text: 'turn 1 completes' }]
      await access!.prompt({
        sessionId,
        requestId: 'req-t1',
        text: content1[0]!.text,
        content: content1,
      }, async () => {
        handle1.agent.followup(createUserMessage({ content: content1, source: { kind: 'user', rpcId: 'req-t1' as never } }))
        return { accepted: true }
      }, new AbortController().signal)
      await turn1Completed.promise
      await handle1.agent.whenIdle()

      const content2 = [{ type: 'text' as const, text: 'turn 2 completes under holder2 after holder1 expires' }]
      await access!.prompt({
        sessionId,
        requestId: 'req-t2',
        text: content2[0]!.text,
        content: content2,
      }, async () => {
        handle2.agent.followup(createUserMessage({ content: content2, source: { kind: 'user', rpcId: 'req-t2' as never } }))
        return { accepted: true }
      }, new AbortController().signal)
      await turn2Entered.promise

      // Expire holder1 while turn 2 is in-flight under active holder2, then immediately finish turn 2 and dispose
      holder1Deadline.abort(new DOMException('holder1 expired', 'TimeoutError'))
      expect(access!.get(sessionId)).toBe(handle2.agent)
      turn2Gate.resolve()
      await turn2Completed.promise
      await handle2.agent.whenIdle()

      await h.deliveryFiber.dispose()

      const db = new DatabaseSync(join(root, 'delivery.sqlite'), { readOnly: true })
      try {
        expect(db.prepare('SELECT status, failure_code FROM inbox_messages WHERE event_id = ?').get('req-t1')).toEqual({
          status: 'processed',
          failure_code: null,
        })
        expect(db.prepare('SELECT status, failure_code FROM inbox_messages WHERE event_id = ?').get('req-t2')).toEqual({
          status: 'processed',
          failure_code: null,
        })
        expect(db.prepare('SELECT state FROM delivery_session_leases WHERE session_id = ?').get(sessionId)).toEqual({
          state: 'released',
        })
      } finally {
        db.close()
      }
      await h.ctx.fiber.dispose()
    } finally {
      turn2Gate.resolve()
      timeoutSpy.mockRestore()
    }
  })

  test('co-holder partial expiry during admitting prompt: #timer releases expired holder1 without blocking on hasAdmitting and holder2 finishes cleanly', async () => {
    const root = await mkdtemp(join(tmpdir(), 'delivery-coholder-admitting-'))
    roots.push(root)
    const saved = new Map<string, SavedSession>()
    const webPrincipal: ExternalPrincipalKey = { channel: 'web', account: 'browser', tenant: 'local', user: 'owner' }
    const turn2Completed = Promise.withResolvers<void>()
    const invokeEntered = Promise.withResolvers<void>()
    const invokeGate = Promise.withResolvers<void>()
    const holder1Deadline = new AbortController()
    const holder2Deadline = new AbortController()
    const nativeTimeout = AbortSignal.timeout.bind(AbortSignal)
    let timeoutCalls = 0
    const timeoutSpy = vi.spyOn(AbortSignal, 'timeout').mockImplementation(ms => {
      if (ms === 2_000) {
        timeoutCalls += 1
        if (timeoutCalls === 1) return holder1Deadline.signal
        if (timeoutCalls === 2) return holder2Deadline.signal
      }
      return nativeTimeout(ms)
    })

    try {
      const h = await createHarness(root, saved, async function* (options) {
        if (options.signal === undefined) yield* []
        yield { type: 'block-start', index: 0, blockType: 'text' }
        yield { type: 'text-delta', index: 0, text: 'coholder admitting ok' }
        yield { type: 'block-end', index: 0, block: { type: 'text', text: 'coholder admitting ok' } }
        yield { type: 'finish', reason: { kind: 'stop' } }
      }, { shutdownGraceMs: 40, leaseMs: 10_000 })

      const store = (h.service as unknown as { deliveryStore: DeliveryStore }).deliveryStore
      store.handoffOwner(webPrincipal)
      let access: ReturnType<AssistantDeliveryService['bindNativeWebOwner']> | undefined
      const webFiber = h.ctx.plugin({
        name: 'web-coholder-admitting',
        inject: ['assistantDelivery', 'agents', 'sessions', 'llm'],
        apply(wCtx) {
          access = wCtx.assistantDelivery.bindNativeWebOwner(wCtx, {
            principal: webPrincipal,
            workspace: root,
            preset: 'primary',
            maxExecutionMs: 2_000,
          })
        },
      })
      await webFiber

      const sessionId = 'coholder-admitting-sess'
      const handle1 = await access!.create({
        sessionId: sessionId as SessionId,
        meta: { cwd: root, agentPreset: 'primary' },
        agentOptions: { provider: 'mock', model: 'delivery-model' },
      })
      const handle2 = await access!.resume({
        resumeSessionId: sessionId as SessionId,
        agentOptions: { provider: 'mock', model: 'delivery-model' },
      })

      h.ctx.on('session/event', (session, event) => {
        if (session === handle2.agent.session && event.type === 'turn/end' && event.data.reason.kind === 'completed') {
          turn2Completed.resolve()
        }
      })

      const content = [{ type: 'text' as const, text: 'admitting while coholder expires' }]
      const prompting = access!.prompt({
        sessionId,
        requestId: 'req-admit',
        text: content[0]!.text,
        content,
      }, async () => {
        invokeEntered.resolve()
        await invokeGate.promise
        handle2.agent.followup(createUserMessage({ content, source: { kind: 'user', rpcId: 'req-admit' as never } }))
        return { accepted: true }
      }, new AbortController().signal)

      await invokeEntered.promise
      // Expire holder1 while holder2 is admitting (hasAdmitting === true) and allow #timer (>=100ms) to tick
      holder1Deadline.abort(new DOMException('holder1 expired', 'TimeoutError'))
      await new Promise(resolve => setTimeout(resolve, 160))
      expect(access!.get(sessionId)).toBe(handle2.agent)

      invokeGate.resolve()
      await expect(prompting).resolves.toEqual({ accepted: true })
      await turn2Completed.promise
      await handle1.agent.whenIdle()

      await vi.waitFor(() => {
        expect(store.getInboxByProviderEvent('web', 'browser', 'req-admit')?.status).toBe('processed')
      }, { timeout: 3_000 })

      const db = new DatabaseSync(join(root, 'delivery.sqlite'), { readOnly: true })
      try {
        expect(db.prepare('SELECT status, failure_code FROM inbox_messages WHERE event_id = ?').get('req-admit')).toEqual({
          status: 'processed',
          failure_code: null,
        })
        expect(db.prepare('SELECT state FROM delivery_session_leases WHERE session_id = ?').get(sessionId)).toEqual({
          state: 'released',
        })
      } finally {
        db.close()
      }
      await h.ctx.fiber.dispose()
    } finally {
      invokeGate.resolve()
      timeoutSpy.mockRestore()
    }
  })

  test('Loader Entry.ctx mounting AssistantDeliveryService never commits disabled: true on turn completion', async () => {
    const root = await mkdtemp(join(tmpdir(), 'delivery-loader-entry-'))
    roots.push(root)
    const saved = new Map<string, SavedSession>()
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

    const commits: Array<{ id: string; disabled?: unknown }> = []
    class RecordingLoader extends Loader {
      override commit(change: { id: string; options?: { disabled?: unknown } }) {
        commits.push({ id: change.id, disabled: change.options?.disabled })
      }
    }
    await ctx.plugin(RecordingLoader)
    const llm = new ScriptedLlmAdapter(async function* () {
      yield { type: 'block-start', index: 0, blockType: 'text' }
      yield { type: 'text-delta', index: 0, text: 'loader-ok' }
      yield { type: 'block-end', index: 0, block: { type: 'text', text: 'loader-ok' } }
      yield { type: 'finish', reason: { kind: 'stop' } }
    })
    ctx.llm.registerAdapter(['mock'], llm)
    await ctx.plugin(AgentLoop, { agents: [] })

    const deliveryConfig = {
      databasePath: join(root, 'delivery.sqlite'),
      spoolPath: join(root, 'spool'),
      schedulerEnabled: false,
      defaultWorkspace: root,
      defaultAgentPreset: 'primary',
      agentProvider: 'mock',
      agentModel: 'delivery-model',
      leaseMs: 10_000,
      shutdownGraceMs: 200,
    }
    const loader = ctx.loader
    await loader.create({
      id: 'dsh-ray-assistant-delivery',
      name: pathToFileURL(join(import.meta.dirname, '..', 'lib', 'index.js')).href,
      config: deliveryConfig,
    } as never)
    await loader.await()
    const entry = loader.resolve('dsh-ray-assistant-delivery')
    expect(entry.disabled).toBe(false)

    const service = ctx.get('assistantDelivery') as AssistantDeliveryService
    const sends: OutboundIntent[] = []
    await service.registerAdapter({
      channel: 'lark',
      account: 'bot-1',
      capabilities: { reconcileUnknownSend: false, receipts: [], formats: ['plain', 'markdown'] },
      start: async () => {},
      send: async intent => {
        sends.push(intent)
        return { outcome: 'accepted', providerMessageId: 'om_loader_1' }
      },
    })

    const pairing = service.issuePairing('test', principal)
    service.confirmPairing({ challengeId: pairing.challenge.id, principal, code: pairing.code })
    const accepted = await service.acceptInbound(inbound('evt-loader-entry-1', '你好'))
    await service.tick()
    await service.whenIdle()
    await service.tick()
    await service.whenIdle()

    expect(sends.some(s => s.text === 'loader-ok')).toBe(true)
    expect(entry.options.disabled).toBeUndefined()
    expect(entry.disabled).toBe(false)
    expect(commits.filter(c => c.id === 'dsh-ray-assistant-delivery' && c.disabled === true)).toEqual([])
    const db = new DatabaseSync(join(root, 'delivery.sqlite'), { readOnly: true })
    try {
      expect(db.prepare('SELECT status, failure_code FROM inbox_messages WHERE id = ?').get(accepted.inboxId)).toEqual({
        status: 'processed',
        failure_code: null,
      })
    } finally {
      db.close()
    }

    await ctx.fiber.dispose()
  })

  test('DeliveryStore.recoverProgress preserves classified/reload dead_letter failureCode while keeping dispatch-ambiguous unknown', async () => {
    const root = await mkdtemp(join(tmpdir(), 'delivery-recover-progress-code-'))
    roots.push(root)
    const store = new DeliveryStore({ path: join(root, 'delivery.sqlite'), codeGenerator: () => 'PAIR1234' })
    try {
      const pairing = store.issuePairing(principal, { ttlMs: 60_000, maxAttempts: 3 })
      store.confirmPairing({ challengeId: pairing.challenge.id, principal, code: pairing.code })
      const binding = store.createBinding({
        principal, conversation, workspace: root, agentPreset: 'primary', sessionId: 'sess-recover-code', policyRef: 'owner-dm',
      })
      const fingerprint = createHash('sha256').update('cred-fp').digest('hex')
      const cases = [
        { eventId: 'evt-rec-svc', failureCode: 'service-reload-interrupted', expectedTerminalCode: 'service-reload-interrupted' },
        { eventId: 'evt-rec-cfg', failureCode: 'config-reload-interrupted', expectedTerminalCode: 'config-reload-interrupted' },
        { eventId: 'evt-rec-acp', failureCode: 'agent-turn-provider-aborted', expectedTerminalCode: 'agent-turn-provider-aborted' },
        { eventId: 'evt-rec-amb', failureCode: 'dispatch-ambiguous', expectedTerminalCode: 'INTERRUPTED_RESULT_UNKNOWN' },
      ] as const

      for (let i = 0; i < cases.length; i += 1) {
        const c = cases[i]!
        const accepted = store.acceptInbound(inbound(c.eventId, c.eventId)).record
        store.queueInbox(accepted.id, binding.id)
        const claim = store.claimInbox({ ownerId: 'w1', leaseMs: 10_000, limit: 1, maxAttempts: 3 })[0]!
        const intent = {
          bindingId: binding.id,
          eventId: c.eventId,
          target: { conversation, principal },
          update: { kind: 'started' as const },
        }
        store.beginProgress(intent, fingerprint, i + 1, true)
        store.attachProgressHandle(intent, fingerprint, JSON.stringify({ cotId: `cot-${i}`, messageId: `msg-${i}` }))
        store.markInboxDispatching({ inboxId: claim.record.id, ownerId: 'w1', fencingToken: claim.fencingToken, binding })
        store.finishInbox({ inboxId: claim.record.id, ownerId: 'w1', fencingToken: claim.fencingToken, outcome: 'dead_letter', failureCode: c.failureCode })
      }

      const recoveredCodes = new Map<string, string | undefined>()
      for (let i = 0; i < cases.length; i += 1) {
        const batch = store.recoverProgress('lark', 'bot-1', fingerprint, 10)
        expect(batch).toHaveLength(1)
        const rec = batch[0]!
        recoveredCodes.set(rec.eventId, rec.terminal?.kind === 'failed' ? rec.terminal.code : undefined)
      }
      for (const c of cases) {
        expect(recoveredCodes.get(c.eventId)).toBe(c.expectedTerminalCode)
      }
    } finally {
      store.close()
    }
  })

  test('NativeWebOwner.#timer does not call renewInboxClaim when root lease is cancelled mid-co-holder check', async () => {
    const root = await mkdtemp(join(tmpdir(), 'delivery-web-timer-race-'))
    roots.push(root)
    const saved = new Map<string, SavedSession>()
    const webPrincipal: ExternalPrincipalKey = { channel: 'web', account: 'browser', tenant: 'local', user: 'owner' }
    const turn1Done = Promise.withResolvers<void>()
    const turn2Entered = Promise.withResolvers<void>()
    const turn2Gate = Promise.withResolvers<void>()

    const h = await createHarness(root, saved, async function* (options, callIndex) {
      if (options.signal === undefined) yield* []
      if (callIndex === 2) {
        turn2Entered.resolve()
        await Promise.race([
          turn2Gate.promise,
          new Promise<void>(resolve => {
            if (options.signal?.aborted) resolve()
            else options.signal?.addEventListener('abort', () => resolve(), { once: true })
          }),
        ])
        if (options.signal?.aborted) throw new Error('aborted')
      }
      yield { type: 'block-start', index: 0, blockType: 'text' }
      yield { type: 'text-delta', index: 0, text: `turn-${callIndex}` }
      yield { type: 'block-end', index: 0, block: { type: 'text', text: `turn-${callIndex}` } }
      yield { type: 'finish', reason: { kind: 'stop' } }
    }, { shutdownGraceMs: 40, leaseMs: 1_000 })

    try {
      const store = (h.service as unknown as { deliveryStore: DeliveryStore }).deliveryStore
      store.handoffOwner(webPrincipal)
      let access: ReturnType<AssistantDeliveryService['bindNativeWebOwner']> | undefined
      const webFiber = h.ctx.plugin({
        name: 'web-timer-race',
        inject: ['assistantDelivery', 'agents', 'sessions', 'llm'],
        apply(wCtx) {
          access = wCtx.assistantDelivery.bindNativeWebOwner(wCtx, {
            principal: webPrincipal,
            workspace: root,
            preset: 'primary',
            maxExecutionMs: 5_000,
          })
        },
      })
      await webFiber

      const sessionId = 'web-timer-race-sess'
      const handle1 = await access!.create({
        sessionId: sessionId as SessionId,
        meta: { cwd: root, agentPreset: 'primary' },
        agentOptions: { provider: 'mock', model: 'delivery-model' },
      })
      const handle2 = await access!.resume({
        resumeSessionId: sessionId as SessionId,
        agentOptions: { provider: 'mock', model: 'delivery-model' },
      })

      h.ctx.on('session/event', (session, event) => {
        if (session === handle1.agent.session && event.type === 'turn/end' && event.data.turn === 1) {
          turn1Done.resolve()
        }
      })

      const c1 = [{ type: 'text' as const, text: 'first' }]
      await access!.prompt({
        sessionId,
        requestId: 'req-race-1',
        text: 'first',
        content: c1,
      }, async () => {
        handle1.agent.followup(createUserMessage({ content: c1, source: { kind: 'user', rpcId: 'req-race-1' as never } }))
        return { accepted: true }
      }, new AbortController().signal)
      await turn1Done.promise
      await handle1.agent.whenIdle()

      const c2 = [{ type: 'text' as const, text: 'second' }]
      await access!.prompt({
        sessionId,
        requestId: 'req-race-2',
        text: 'second',
        content: c2,
      }, async () => {
        handle2.agent.followup(createUserMessage({ content: c2, source: { kind: 'user', rpcId: 'req-race-2' as never } }))
        return { accepted: true }
      }, new AbortController().signal)
      await turn2Entered.promise

      // Simulate hasSessionLease flipping false right after holder1 passes assertAgent,
      // so holder2's assertAgent calls root.cancel() inside the same #timer tick.
      let validChecks = 0
      const origValid = store.hasSessionLease.bind(store)
      vi.spyOn(store, 'hasSessionLease').mockImplementation(lease => {
        validChecks += 1
        if (validChecks >= 2) return false
        return origValid(lease)
      })
      const renewSpy = vi.spyOn(store, 'renewInboxClaim')

      await vi.waitFor(() => {
        expect(store.getInboxByProviderEvent('web', 'browser', 'req-race-2')?.status).toBe('dead_letter')
      }, { timeout: 3_000 })

      // In the tick where validSessionLease flipped false on holder2, renewInboxClaim must NOT run.
      expect(renewSpy).not.toHaveBeenCalled()
      await h.ctx.fiber.dispose()
    } finally {
      turn2Gate.resolve()
      vi.restoreAllMocks()
    }
  })

  test('drains slow-aborting in-flight tool on reload without locking session-lease-unknown and continues in the same generation', async () => {
    const root = await mkdtemp(join(tmpdir(), 'delivery-reload-slow-tool-'))
    roots.push(root)
    const saved = new Map<string, SavedSession>()
    const toolEntered = Promise.withResolvers<void>()
    let streamCalls = 0

    const first = await createHarness(root, saved, async function* (options) {
      streamCalls += 1
      if (streamCalls === 1) {
        const rawArgs = JSON.stringify({ file_path: join(root, 'note.txt'), content: 'draft' })
        yield { type: 'block-start', index: 0, blockType: 'tool-call' }
        yield { type: 'tool-call-delta', index: 0, id: ToolCallId('call-slow'), name: 'write', argumentsDelta: rawArgs }
        yield { type: 'block-end', index: 0, block: { type: 'tool-call', id: ToolCallId('call-slow'), name: 'write', arguments: rawArgs } }
        yield { type: 'finish', reason: { kind: 'tool-calls' } }
        return
      }
      await new Promise<void>(resolve => {
        if (options.signal?.aborted) resolve()
        else options.signal?.addEventListener('abort', () => resolve(), { once: true })
      })
      throw new Error('aborted by reload')
    }, {
      shutdownGraceMs: 40,
      registerTools: (ctx) => {
        ctx.tools.register(defineTool({
          name: 'write',
          description: 'slow mutating tool',
          parameters: { file_path: { type: 'string' }, content: { type: 'string' } },
          output: { schema: { type: 'object', additionalProperties: false, properties: {} }, render: () => [] },
          async execute(_args, execCtx) {
            toolEntered.resolve()
            await new Promise<void>(resolve => {
              if (execCtx.signal.aborted) resolve()
              else execCtx.signal.addEventListener('abort', () => resolve(), { once: true })
            })
            // Simulate subprocess cleanup taking tens of ms after abort before throwing
            await new Promise(resolve => setTimeout(resolve, 60))
            throw new Error('tool aborted after unwind')
          },
        }))
      },
    })

    const pairing = first.service.issuePairing('test', principal)
    first.service.confirmPairing({ challengeId: pairing.challenge.id, principal, code: pairing.code })
    const interrupted = await first.service.acceptInbound(inbound('evt-slow-tool-reload', '执行慢清理写入'))
    const running = first.service.tick().then(() => first.service.whenIdle())
    await toolEntered.promise

    await first.deliveryFiber.dispose()
    await running

    const dbBeforeRemount = new DatabaseSync(join(root, 'delivery.sqlite'), { readOnly: true })
    try {
      expect(dbBeforeRemount.prepare('SELECT status, failure_code FROM inbox_messages WHERE id = ?').get(interrupted.inboxId)).toEqual({
        status: 'dead_letter',
        failure_code: 'service-reload-interrupted',
      })
      expect(dbBeforeRemount.prepare('SELECT state FROM delivery_session_leases').all()).toEqual([{ state: 'released' }])
      const summaryRow = dbBeforeRemount.prepare('SELECT summary_json FROM delivery_interrupted_turn_summaries WHERE inbox_id = ?')
        .get(interrupted.inboxId) as { summary_json: string } | undefined
      expect(summaryRow).toBeDefined()
      expect(JSON.parse(summaryRow!.summary_json)).toMatchObject({ pendingMutations: 1 })
    } finally {
      dbBeforeRemount.close()
    }
    await first.ctx.fiber.dispose()

    // Verify AssistantDeliveryService cold-startup reconciles an expired legacy v0.3.7 host-disposed unknown lease
    const initialBinding = new DatabaseSync(join(root, 'delivery.sqlite'))
    let bindingRow: { id: string; session_id: string; generation: number }
    try {
      bindingRow = initialBinding.prepare('SELECT id, session_id, generation FROM conversation_bindings WHERE status = ?')
        .get('active') as { id: string; session_id: string; generation: number }
      initialBinding.prepare(`
        UPDATE delivery_session_leases
        SET holder_id = 'delivery-session-3897a626-609c-4a2c-b4e1-f019081f2b90',
            state = 'unknown',
            lease_until = 0
        WHERE session_id = ?
      `).run(bindingRow.session_id)
    } finally {
      initialBinding.close()
    }

    const second = await createHarness(root, saved, async function* () {
      yield { type: 'block-start', index: 0, blockType: 'text' }
      yield { type: 'text-delta', index: 0, text: '同会话继续成功' }
      yield { type: 'block-end', index: 0, block: { type: 'text', text: '同会话继续成功' } }
      yield { type: 'finish', reason: { kind: 'stop' } }
    })
    const followUp = await second.service.acceptInbound(inbound('evt-after-slow-tool', '你以后用中文跟我同步所有信息'))
    await second.service.tick()
    await second.service.whenIdle()
    await second.service.tick()
    await second.service.whenIdle()

    const dbAfterFollowUp = new DatabaseSync(join(root, 'delivery.sqlite'), { readOnly: true })
    try {
      expect(dbAfterFollowUp.prepare('SELECT status, failure_code FROM inbox_messages WHERE id = ?').get(followUp.inboxId)).toEqual({
        status: 'processed',
        failure_code: null,
      })
      expect(dbAfterFollowUp.prepare('SELECT generation, session_id FROM conversation_bindings WHERE id = ?').get(bindingRow.id)).toEqual({
        generation: 1,
        session_id: bindingRow.session_id,
      })
    } finally {
      dbAfterFollowUp.close()
    }
    expect(second.sends.some(s => s.text === '同会话继续成功')).toBe(true)
    expect(second.sends.some(s => s.text.includes('上一次执行是否已经停止还无法确认'))).toBe(false)
    await second.ctx.fiber.dispose()
  })
})
