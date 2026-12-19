import { Context } from '@deepseek-ai/cordis'
import Loader from '@deepseek-ai/cordis-plugin-loader'
import AgentLoop from '@deepseek-ai/dsh-agent-loop'
import { mountAgentLoopTestDependencies } from '@deepseek-ai/dsh-agent-loop-testkit'
import {
  LlmAdapter,
  ReasoningEffortId,
  ToolCallId,
  type GenerateOptions,
  type LlmModelInfo,
  type LlmProviderInfo,
  type LlmResolvedModelInfo,
  type StreamChunk,
} from '@deepseek-ai/dsh-llm'
import { defineTool } from '@deepseek-ai/dsh-tools'
import { AssistantPolicyService } from '@dsh-ray/assistant-policy'
import { createRequire } from 'node:module'
import { mkdir, mkdtemp, readFile, rm, writeFile } from 'node:fs/promises'
import { tmpdir } from 'node:os'
import { dirname, join } from 'node:path'
import { DatabaseSync } from 'node:sqlite'
import { pathToFileURL } from 'node:url'
import { afterEach, describe, expect, test } from 'vitest'
import { externalPrincipalId } from '../src/canonical.js'
import type { RayWorkerTicketRuntime } from '../src/ray-worker-runtime.js'
import { AssistantDeliveryService, type Config as DeliveryConfig } from '../src/service.js'
import type { DeliveryStore } from '../src/store.js'
import type {
  ConversationRef,
  DeliveryAdapter,
  DeliveryProgressIntent,
  ExternalPrincipalKey,
  OutboundIntent,
} from '../src/types.js'

const roots: string[] = []
const contexts: Context[] = []

afterEach(async () => {
  for (const ctx of contexts.splice(0).reverse()) {
    await ctx.fiber.restart()
  }
  await Promise.all(roots.splice(0).map(root => rm(root, { recursive: true, force: true })))
})

const ownerPrincipal: ExternalPrincipalKey = { channel: 'lark', account: 'bot-1', tenant: 't1', user: 'ou_owner' }
const ownerConv: ConversationRef = { channel: 'lark', account: 'bot-1', tenant: 't1', kind: 'dm', chat: 'oc_owner' }

class ScriptedLlm extends LlmAdapter {
  readonly requests: GenerateOptions[] = []
  handler: ((options: GenerateOptions, callIndex: number) => AsyncIterable<StreamChunk>) | undefined

  override providerInfo(provider: string): LlmProviderInfo {
    return { id: provider, name: `Provider ${provider}` }
  }

  override async listModels(provider: string): Promise<readonly LlmModelInfo[]> {
    return [
      { provider, id: 'fast-model', name: 'fast-model', inputModalities: ['text'] },
      { provider, id: 'strong-model', name: 'strong-model', inputModalities: ['text'] },
    ]
  }

  override async resolveModel(provider: string, model: string): Promise<LlmResolvedModelInfo> {
    return {
      provider,
      id: model,
      name: model,
      inputModalities: ['text'],
      reasoning: {
        efforts: [
          { id: ReasoningEffortId('low'), name: 'Low' },
          { id: ReasoningEffortId('high'), name: 'High' },
        ],
        defaultEffort: ReasoningEffortId('low'),
      },
    }
  }

  override async * stream(options: GenerateOptions): AsyncIterable<StreamChunk> {
    const idx = this.requests.length
    this.requests.push(options)
    if (this.handler !== undefined) {
      yield* this.handler(options, idx)
      return
    }
    const text = `ok-${idx + 1}`
    yield { type: 'block-start', index: 0, blockType: 'text' }
    yield { type: 'text-delta', index: 0, text }
    yield { type: 'block-end', index: 0, block: { type: 'text', text } }
    yield { type: 'usage', usage: { inputTokens: 10, outputTokens: 5 } }
    yield { type: 'finish', reason: { kind: 'stop' } }
  }
}

async function seedKernelMaxWorkers(rayHome: string, maxConcurrentWorkers: number): Promise<void> {
  const seedCtx = new Context()
  await seedCtx.plugin(AssistantPolicyService, {
    databasePath: join(rayHome, 'seed-policy.sqlite'),
    rayHome,
    toolDefaultEffect: 'allow',
    proposalMaintenanceIntervalMs: 0,
  })
  await seedCtx.assistantPolicy.raySelf!.whenReady()
  const kernelPath = join(rayHome, 'kernel', 'kernel.json')
  const kernel = JSON.parse(await readFile(kernelPath, 'utf8')) as {
    energy: { maxConcurrentWorkers: number; dailyTokenCap: number; freeEnergyRatioBp: number }
  }
  kernel.energy.maxConcurrentWorkers = maxConcurrentWorkers
  await writeFile(kernelPath, `${JSON.stringify(kernel, null, 2)}\n`, 'utf8')
  await seedCtx.fiber.dispose()
}

async function createSlice1Stack(
  root: string,
  options: {
    rayHome?: string
    deliveryConfig?: Partial<DeliveryConfig>
    registerSampleTools?: boolean
  } = {},
) {
  const ctx = new Context()
  contexts.push(ctx)
  ctx.baseUrl = pathToFileURL(`${root}/`).href
  await ctx.plugin(Loader, { baseUrl: import.meta.url })
  await mountAgentLoopTestDependencies(ctx, { systemPrompt: { personaPrefix: '' }, tools: { mode: 'native' } })
  const req = createRequire(import.meta.url)
  const loopDir = dirname(req.resolve('@deepseek-ai/dsh-agent-loop/package.json'))
  const persistenceEntry = req.resolve('@deepseek-ai/dsh-session-persistence-jsonl', { paths: [loopDir] })
  await ctx.loader.create({
    name: persistenceEntry,
    config: { root: join(root, 'session-logs'), compression: 'none' },
  })
  await ctx.loader.await()
  ctx.provide('agentPresets' as never, {
    resolve: async (id?: string) => ({ id: id ?? 'standard' }),
    mount: async (_agentCtx: Context, id?: string) => ({ id: id ?? 'standard' }),
  } as never)
  await ctx.plugin(AgentLoop, { agents: [] })

  if (options.registerSampleTools) {
    for (const toolName of ['bash', 'edit', 'write', 'read']) {
      ctx.tools.register(defineTool({
        name: toolName,
        description: `test tool ${toolName}`,
        parameters: { arg: { type: 'string' } },
        output: {
          schema: { type: 'object', additionalProperties: false, properties: { ok: { type: 'boolean', required: true } } },
          render: (_a, v) => [{ type: 'text', text: JSON.stringify(v) }],
        },
        async execute() {
          return { ok: true }
        },
      }))
    }
  }

  const llm = new ScriptedLlm()
  ctx.llm.registerAdapter(['http-fast', 'agy-strong'], llm)

  const rayHome = options.rayHome ?? join(root, 'ray-home')
  await ctx.plugin(AssistantPolicyService, {
    databasePath: join(root, 'policy.sqlite'),
    rayHome,
    toolDefaultEffect: 'allow',
    proposalMaintenanceIntervalMs: 0,
    rules: [
      {
        id: 'allow-owner-all',
        effect: 'allow',
        subject: { kind: 'agent', id: '*', workspace: '*', principal: externalPrincipalId(ownerPrincipal) },
        actions: ['*'],
        resource: { kind: '*', id: '*' },
        context: { initiators: ['external', 'foreground', 'background'] },
      },
      {
        id: 'allow-owner-ingress',
        effect: 'allow',
        subject: { kind: 'external', id: externalPrincipalId(ownerPrincipal) },
        actions: ['*'],
        resource: { kind: '*', id: '*' },
        context: { initiators: ['external'] },
      },
      {
        id: 'allow-owner-route',
        effect: 'allow',
        subject: { kind: 'agent', id: '*', workspace: '*', principal: externalPrincipalId(ownerPrincipal) },
        actions: ['send', 'reply'],
        resource: { kind: 'message', id: '*' },
        context: { initiators: ['background', 'external', 'foreground'] },
      },
    ],
  })
  await ctx.assistantPolicy.raySelf!.whenReady()

  await ctx.plugin(AssistantDeliveryService, {
    databasePath: join(root, 'delivery.sqlite'),
    spoolPath: join(root, 'spool'),
    schedulerEnabled: false,
    tickIntervalMs: 1_000,
    defaultWorkspace: root,
    defaultAgentPreset: 'standard',
    agentProvider: 'http-fast',
    agentModel: 'fast-model',
    frontAgentProvider: 'http-fast',
    frontAgentModel: 'fast-model',
    frontAgentReasoningEffort: 'low',
    workerAgentProvider: 'agy-strong',
    workerAgentModel: 'strong-model',
    workerAgentReasoningEffort: 'high',
    ownerRoutes: [{ id: 'owner-lark', workspace: root, agentPreset: 'standard', policyRef: 'owner-dm', minimumGeneration: 1, conversation: ownerConv, principal: ownerPrincipal }],
    ...options.deliveryConfig,
  })

  const service = ctx.assistantDelivery
  const store = (service as unknown as { deliveryStore: DeliveryStore }).deliveryStore
  const workers = service.workerTicketsRuntime() as RayWorkerTicketRuntime

  const sent: OutboundIntent[] = []
  const progressEvents: DeliveryProgressIntent[] = []
  let outSeq = 0
  const adapter: DeliveryAdapter = {
    channel: 'lark',
    account: 'bot-1',
    capabilities: { reconcileUnknownSend: false, receipts: [], readReceipts: 'none', formats: ['plain', 'markdown'] },
    async start() { return () => {} },
    async send(intent) {
      sent.push(intent)
      return { outcome: 'accepted', providerMessageId: `om_out_${++outSeq}` }
    },
    async progress(intent) {
      progressEvents.push(intent)
    },
  }
  await service.registerAdapter(adapter)

  const issued = service.issuePairing('lark-owner', ownerPrincipal)
  store.confirmPairing({ challengeId: issued.challenge.id, principal: ownerPrincipal, code: issued.code })

  async function acceptOwnerText(eventId: string, text: string, metadata?: Record<string, string>) {
    await service.acceptInbound({
      channel: 'lark',
      account: 'bot-1',
      eventId,
      occurredAt: Date.now(),
      conversation: ownerConv,
      principal: ownerPrincipal,
      kind: text.startsWith('/') ? 'command' : 'text',
      text,
      ...(metadata === undefined ? {} : { metadata }),
    })
  }

  return { ctx, llm, service, store, workers, sent, progressEvents, rayHome, acceptOwnerText }
}

describe('Slice 1: fast front, worker priority queue, coalescing, and busy steer', () => {
  test('dual-tier model selection, /model front|worker|status commands, reload persistence, and frozen worker route', async () => {
    const root = await mkdtemp(join(tmpdir(), 'slice1-model-'))
    roots.push(root)
    const { ctx, service, store, llm, workers, sent, acceptOwnerText } = await createSlice1Stack(root)

    // 1. /model status reports both front and worker defaults
    await acceptOwnerText('evt-m-1', '/model status')
    await service.tick()
    await service.whenIdle()
    expect(sent.at(-1)!.text).toContain('http-fast/fast-model')
    expect(sent.at(-1)!.text).toContain('agy-strong/strong-model')

    // 2. /model worker override persists across store closeForReload/reopen
    await acceptOwnerText('evt-m-2', '/model worker agy-strong/strong-model high')
    await service.tick()
    await service.whenIdle()
    expect(sent.at(-1)!.text).toContain('已将后台 Worker 模型切换为 agy-strong/strong-model')
    expect(service.getWorkerModelSelection(ownerConv)).toMatchObject({
      provider: 'agy-strong',
      model: 'strong-model',
      reasoningEffort: 'high',
    })
    store.closeForReload()
    store.reopen()
    expect(service.getWorkerModelSelection(ownerConv)).toMatchObject({
      provider: 'agy-strong',
      model: 'strong-model',
      reasoningEffort: 'high',
    })

    // 3. Front turn uses fast front model with low reasoning effort
    await acceptOwnerText('evt-m-3', '你好')
    await service.tick()
    await service.whenIdle()
    const frontReq = llm.requests.at(-1)!
    expect(frontReq.provider).toBe('http-fast')
    expect(frontReq.model).toBe('fast-model')

    // 4. Dispatched worker freezes the worker route (agy-strong/strong-model high) even after /model worker reset
    const binding = store.getActiveBinding(ownerConv)!
    const frontAgent = ctx.agents.get(binding.sessionId as never)
    const handle = frontAgent === undefined
      ? await ctx.agents.resume({
          resumeSessionId: binding.sessionId as never,
          agentOptions: { provider: 'http-fast', model: 'fast-model' },
        })
      : { agent: frontAgent, dispose: async () => {} }
    try {
      const ticket = await workers.dispatchTicket(handle.agent, {
        title: '冻结路由验证',
        objective: '测试 Worker 冻结路由',
      })
      expect(ticket.provider).toBe('agy-strong')
      expect(ticket.model).toBe('strong-model')
      expect(ticket.reasoningEffort).toBe('high')

      await acceptOwnerText('evt-m-4', '/model worker reset')
      await service.tick()
      await service.whenIdle()
      expect(service.getWorkerModelSelection(ownerConv)).toBeUndefined()
      // Existing ticket remains frozen to original route
      expect(workers.getTicket(ticket.ticketId)!.provider).toBe('agy-strong')
      expect(workers.getTicket(ticket.ticketId)!.model).toBe('strong-model')
    } finally {
      await handle.dispose()
    }
  })

  test('fast-lane front prunes bash/edit/write from visible tools and auto-dispatches when maxSteps is exceeded', async () => {
    const root = await mkdtemp(join(tmpdir(), 'slice1-fastlane-'))
    roots.push(root)
    const { service, llm, workers, sent, acceptOwnerText } = await createSlice1Stack(root, {
      registerSampleTools: true,
      deliveryConfig: {
        frontFastLane: { enabled: true, maxSteps: 2, maxElapsedMs: 60_000 },
      },
    })

    let frontToolNames: string[] = []
    let frontSteps = 0
    llm.handler = async function* (options) {
      const toolNames = (options.tools ?? []).map(t => t.name)
      const isFront = toolNames.includes('ticket_dispatch')
      if (isFront) {
        frontSteps += 1
        if (frontSteps === 1) frontToolNames = toolNames
        // Keep calling read repeatedly across steps 1, 2, 3 to trigger wrap-up + forced auto-dispatch
        const callId = ToolCallId(`call_read_${frontSteps}`)
        const argsJson = JSON.stringify({ arg: `step-${frontSteps}` })
        const block = { type: 'tool-call' as const, id: callId, name: 'read', arguments: argsJson }
        yield { type: 'block-start', index: 0, blockType: 'tool-call' }
        yield { type: 'tool-call-delta', index: 0, id: callId, name: 'read', argumentsDelta: argsJson }
        yield { type: 'block-end', index: 0, block }
        yield { type: 'usage', usage: { inputTokens: 10, outputTokens: 5 } }
        yield { type: 'finish', reason: { kind: 'tool-calls' } }
        return
      }
      // Worker call: assert worker keeps bash/edit/write
      expect(toolNames).toContain('bash')
      expect(toolNames).toContain('edit')
      expect(toolNames).toContain('write')
      const text = '后台 Worker 已完成任务'
      yield { type: 'block-start', index: 0, blockType: 'text' }
      yield { type: 'text-delta', index: 0, text }
      yield { type: 'block-end', index: 0, block: { type: 'text', text } }
      yield { type: 'usage', usage: { inputTokens: 10, outputTokens: 5 } }
      yield { type: 'finish', reason: { kind: 'stop' } }
    }

    await acceptOwnerText('evt-fl-1', '请帮我深入排查整个仓库并修复全部问题')
    await service.tick()
    await service.whenIdle()
    await service.tick()
    await service.whenIdle()
    await service.tick()
    await service.whenIdle()

    // Front tool schemas excluded heavy write/exec tools while keeping lightweight read + ticket tools
    expect(frontToolNames).toContain('ticket_dispatch')
    expect(frontToolNames).toContain('ticket_cancel')
    expect(frontToolNames).toContain('read')
    expect(frontToolNames).not.toContain('bash')
    expect(frontToolNames).not.toContain('edit')
    expect(frontToolNames).not.toContain('write')

    // Forced auto-dispatch created a persistent worker ticket and sent a natural human confirmation
    const allTickets = workers.listTickets({ limit: 10 })
    expect(allTickets.length).toBeGreaterThanOrEqual(1)
    expect(sent.some(m => m.text.includes('已自动转交后台任务') && m.text.includes(allTickets[0]!.ticketId))).toBe(true)
  })

  test('ray_tickets legacy migration, priority queue, urgent free-lane preemption (never owner), queued followup, ticket_cancel, /tasks, and progress heartbeat', async () => {
    const root = await mkdtemp(join(tmpdir(), 'slice1-queue-'))
    roots.push(root)
    const rayHome = join(root, 'ray-home')

    // 1. Pre-seed a legacy tickets.sqlite WITHOUT priority / progress columns to verify idempotent migration
    await mkdir(join(rayHome, 'state'), { recursive: true })
    const legacyDb = new DatabaseSync(join(rayHome, 'state', 'tickets.sqlite'))
    legacyDb.exec(`
      CREATE TABLE ray_tickets (
        ticket_id TEXT PRIMARY KEY,
        session_id TEXT NOT NULL UNIQUE,
        title TEXT NOT NULL,
        objective TEXT NOT NULL,
        scope_summary TEXT NOT NULL,
        status TEXT NOT NULL,
        lane TEXT NOT NULL DEFAULT 'owner',
        handback_count INTEGER NOT NULL DEFAULT 0,
        revision INTEGER NOT NULL DEFAULT 1,
        source_binding_id TEXT,
        source_channel TEXT,
        source_account TEXT,
        source_chat TEXT,
        principal_id TEXT NOT NULL,
        workspace TEXT NOT NULL,
        frozen_writable_roots_json TEXT,
        agent_preset TEXT NOT NULL,
        provider TEXT NOT NULL,
        model TEXT NOT NULL,
        reasoning_effort TEXT,
        token_budget INTEGER,
        used_tokens INTEGER NOT NULL DEFAULT 0,
        result_summary TEXT,
        handback_reason TEXT,
        error_message TEXT,
        narration_text TEXT,
        narration_sent INTEGER NOT NULL DEFAULT 0,
        front_narrated INTEGER NOT NULL DEFAULT 0,
        tainted INTEGER NOT NULL DEFAULT 0,
        provenance_json TEXT,
        created_at INTEGER NOT NULL,
        updated_at INTEGER NOT NULL,
        completed_at INTEGER
      );
    `)
    legacyDb.close()

    await seedKernelMaxWorkers(rayHome, 1)
    const { ctx, service, store, llm, workers, sent, progressEvents, acceptOwnerText } = await createSlice1Stack(root, {
      rayHome,
      deliveryConfig: { workerProgressIntervalMs: 50 },
    })

    // Hold worker streams open until released
    const releaseGates: Array<() => void> = []
    llm.handler = async function* (options) {
      const isWorker = (options.tools ?? []).some(t => t.name === 'ticket_handback')
      if (isWorker) {
        await new Promise<void>(resolve => {
          const done = () => resolve()
          releaseGates.push(done)
          options.signal?.addEventListener('abort', done, { once: true })
        })
      }
      const text = 'done'
      yield { type: 'block-start', index: 0, blockType: 'text' }
      yield { type: 'text-delta', index: 0, text }
      yield { type: 'block-end', index: 0, block: { type: 'text', text } }
      yield { type: 'usage', usage: { inputTokens: 5, outputTokens: 3 } }
      yield { type: 'finish', reason: { kind: 'stop' } }
    }

    // Create active front binding via one quick turn
    await acceptOwnerText('evt-q-init', '你好')
    await service.tick()
    await service.whenIdle()
    const binding = store.getActiveBinding(ownerConv)!
    const frontHandle = await ctx.agents.resume({
      resumeSessionId: binding.sessionId as never,
      agentOptions: { provider: 'http-fast', model: 'fast-model' },
    })

    try {
      // 2. Start 1 free-lane autonomous worker -> urgent owner ticket preempts it into paused!
      const freeTicket = await workers.dispatchTicket(frontHandle.agent, {
        title: '自主探索任务',
        objective: '探索资料',
        lane: 'free',
        tokenBudget: 100,
      })
      expect(freeTicket.status).toBe('running')

      // Wait briefly for at least one worker progress heartbeat (50ms interval)
      await new Promise(r => setTimeout(r, 90))
      expect(progressEvents.some(p => p.origin === 'worker' && p.eventId === `worker:${freeTicket.ticketId}`)).toBe(true)

      const urgentOwner = await workers.dispatchTicket(frontHandle.agent, {
        title: '紧急主人任务',
        objective: '立刻处理线上问题',
        priority: 'urgent',
      })
      expect(urgentOwner.status).toBe('running')
      expect(workers.getTicket(freeTicket.ticketId)!.status).toBe('paused')

      // 3. Another urgent owner ticket MUST NOT preempt the running owner worker; it queues instead!
      const lowQueued = await workers.dispatchTicket(frontHandle.agent, {
        title: '低优任务',
        objective: '稍后整理文档',
        priority: 'low',
      })
      const urgentQueued = await workers.dispatchTicket(frontHandle.agent, {
        title: '第二紧急任务',
        objective: '紧随其后处理',
        priority: 'urgent',
      })
      expect(workers.getTicket(urgentOwner.ticketId)!.status).toBe('running')
      expect(lowQueued.status).toBe('queued')
      expect(urgentQueued.status).toBe('queued')
      // Priority ordering: urgentQueued is #1, lowQueued is #2, paused freeTicket is #3
      expect(workers.getTicket(urgentQueued.ticketId)!.queuePosition).toBe(1)
      expect(workers.getTicket(lowQueued.ticketId)!.queuePosition).toBe(2)

      // 4. ticket_followup on queued ticket appends note without trying to resume a non-existent session
      const followed = await workers.followupTicket(frontHandle.agent, {
        ticketId: lowQueued.ticketId,
        message: '记得补充目录',
      })
      expect(followed.ticket.status).toBe('queued')
      expect(followed.ticket.objective).toContain('记得补充目录')

      // 5. /tasks command lists running, queued, and paused tickets cleanly
      await acceptOwnerText('evt-q-tasks', '/tasks')
      await service.tick()
      await service.whenIdle()
      await service.tick()
      await service.whenIdle()
      const tasksReply = sent.at(-1)!.text
      expect(tasksReply).toContain('文鳐后台任务台账（/tasks）')
      expect(tasksReply).toContain(urgentOwner.ticketId)
      expect(tasksReply).toContain(urgentQueued.ticketId)
      expect(tasksReply).toContain('排队第 1 位')

      // 6. ticket_cancel cancels ONLY lowQueued without touching urgentOwner or urgentQueued
      const cancelled = await workers.cancelTicket(frontHandle.agent, {
        ticketId: lowQueued.ticketId,
        reason: '不需要了',
      })
      expect(cancelled.status).toBe('cancelled')
      expect(workers.getTicket(urgentOwner.ticketId)!.status).toBe('running')
      expect(workers.getTicket(urgentQueued.ticketId)!.status).toBe('queued')

      // 7. Cancel urgentOwner -> urgentQueued automatically drains to running!
      await workers.cancelTicket(frontHandle.agent, { ticketId: urgentOwner.ticketId, reason: '完成切换' })
      await workers.drainQueuedWorkers()
      expect(workers.getTicket(urgentQueued.ticketId)!.status).toBe('running')

      // Release all open worker gates so teardown is instant
      for (const r of releaseGates.splice(0)) r()
      await workers.cancelTicket(frontHandle.agent, { ticketId: urgentQueued.ticketId, reason: 'cleanup' })
      await workers.cancelTicket(frontHandle.agent, { ticketId: freeTicket.ticketId, reason: 'cleanup' })
    } finally {
      for (const r of releaseGates.splice(0)) r()
      await frontHandle.dispose()
    }
  })

  test('inboundCoalesce merges 3 rapid owner texts into 1 turn anchored to last eventId, while commands and tainted messages never merge', async () => {
    const root = await mkdtemp(join(tmpdir(), 'slice1-coalesce-'))
    roots.push(root)
    const { service, store, llm, sent, acceptOwnerText } = await createSlice1Stack(root, {
      deliveryConfig: {
        schedulerEnabled: true,
        tickIntervalMs: 5_000, // large poll interval proves kickTick() wakes immediately
        inboundCoalesce: { enabled: true, quietWindowMs: 80, maxWaitMs: 300 },
      },
    })

    // Fire 3 consecutive owner plain-text messages within 20ms
    await acceptOwnerText('evt-c-1', '第一句：帮我看看日志')
    await new Promise(r => setTimeout(r, 15))
    await acceptOwnerText('evt-c-2', '第二句：顺便看下配置')
    await new Promise(r => setTimeout(r, 15))
    await acceptOwnerText('evt-c-3', '第三句：别改线上')

    // Wait for quiet window (80ms) + kickTick immediate claim (<500ms total, well below 5000ms poll interval!)
    const deadline = Date.now() + 2_000
    while (sent.length === 0 && Date.now() < deadline) {
      await new Promise(r => setTimeout(r, 25))
    }
    await service.whenIdle()

    expect(llm.requests).toHaveLength(1)
    const userPromptTexts = llm.requests[0]!.messages
      .filter(m => m.role === 'user')
      .flatMap(m => m.content.filter((b): b is { type: 'text'; text: string } => b.type === 'text').map(b => b.text))
      .join('\n')
    expect(userPromptTexts).toContain('第一句：帮我看看日志\n---\n第二句：顺便看下配置\n---\n第三句：别改线上')
    expect(sent).toHaveLength(1)
    expect(sent[0]!.replyToEventId).toBe('evt-c-3')

    // All 3 durable inbox records are marked processed
    const allInbox = store.listInbox({ limit: 10 })
    expect(allInbox.filter(r => r.status === 'processed')).toHaveLength(3)

    // Tainted forwarded message bypasses coalescing immediately via kickTick
    const beforeReqs = llm.requests.length
    await acceptOwnerText('evt-c-fwd', '外部转发内容', { 'lark.isForwarded': 'true' })
    const fwdDeadline = Date.now() + 1_500
    while (llm.requests.length === beforeReqs && Date.now() < fwdDeadline) {
      await new Promise(r => setTimeout(r, 20))
    }
    await service.whenIdle()
    expect(llm.requests.length).toBe(beforeReqs + 1)
  })

  test('busyFrontSteer absorbs a clean owner follow-up into the running foreground turn at the next step boundary, while tainted messages do not steer', async () => {
    const root = await mkdtemp(join(tmpdir(), 'slice1-steer-'))
    roots.push(root)
    const { service, store, llm, sent, acceptOwnerText } = await createSlice1Stack(root, {
      registerSampleTools: true,
      deliveryConfig: {
        schedulerEnabled: true,
        tickIntervalMs: 5_000,
        inboundCoalesce: { enabled: false, quietWindowMs: 0, maxWaitMs: 0 },
        busyFrontSteer: { enabled: true },
        frontFastLane: { enabled: true, maxSteps: 5, maxElapsedMs: 60_000 },
      },
    })

    let releaseStep1: (() => void) | undefined
    const step1Started = new Promise<void>(resolve => {
      let step1Notified = false
      llm.handler = async function* (_options, callIndex) {
        if (callIndex === 0) {
          if (!step1Notified) {
            step1Notified = true
            resolve()
          }
          // Wait until the owner sends the mid-turn steering message, then return a lightweight read tool call
          // so DSH crosses a step boundary and consumes the steered message in step 2 of the SAME turn!
          await new Promise<void>(r => { releaseStep1 = r })
          const callId = ToolCallId('call_steer_read')
          const argsJson = JSON.stringify({ arg: 'a' })
          const block = { type: 'tool-call' as const, id: callId, name: 'read', arguments: argsJson }
          yield { type: 'block-start', index: 0, blockType: 'tool-call' }
          yield { type: 'tool-call-delta', index: 0, id: callId, name: 'read', argumentsDelta: argsJson }
          yield { type: 'block-end', index: 0, block }
          yield { type: 'usage', usage: { inputTokens: 10, outputTokens: 5 } }
          yield { type: 'finish', reason: { kind: 'tool-calls' } }
          return
        }
        const text = `steered-combined-reply-${callIndex}`
        yield { type: 'block-start', index: 0, blockType: 'text' }
        yield { type: 'text-delta', index: 0, text }
        yield { type: 'block-end', index: 0, block: { type: 'text', text } }
        yield { type: 'usage', usage: { inputTokens: 10, outputTokens: 5 } }
        yield { type: 'finish', reason: { kind: 'stop' } }
      }
    })

    await acceptOwnerText('evt-s-1', '先查一下第一件事')
    await step1Started
    // Send a second clean owner text while step 1 is still active, plus a tainted forwarded message
    await acceptOwnerText('evt-s-2', '对了顺便把第二件事也一起答了')
    await acceptOwnerText('evt-s-tainted', '外部转发不可混入当前轮次', { 'lark.isForwarded': 'true' })
    // Give inject() a brief moment to land before releasing step 1
    await new Promise(r => setTimeout(r, 80))
    releaseStep1?.()

    const deadline = Date.now() + 3_000
    while (sent.length < 2 && Date.now() < deadline) {
      await new Promise(r => setTimeout(r, 25))
    }
    await service.whenIdle()

    // Steered message was absorbed into step 2 of turn 1 (reply anchored to evt-s-2);
    // tainted forwarded message was NOT steered into turn 1 and ran as its own separate turn 2!
    expect(llm.requests).toHaveLength(3)
    const step2UserText = llm.requests[1]!.messages
      .filter(m => m.role === 'user')
      .flatMap(m => m.content.filter((b): b is { type: 'text'; text: string } => b.type === 'text').map(b => b.text))
      .join('\n')
    expect(step2UserText).toContain('对了顺便把第二件事也一起答了')
    expect(step2UserText).not.toContain('外部转发不可混入当前轮次')
    expect(sent).toHaveLength(2)
    expect(sent[0]!.replyToEventId).toBe('evt-s-2')
    expect(sent[1]!.replyToEventId).toBe('evt-s-tainted')
    const allInbox = store.listInbox({ limit: 10 })
    expect(allInbox.filter(r => r.status === 'processed')).toHaveLength(3)
  })
})
