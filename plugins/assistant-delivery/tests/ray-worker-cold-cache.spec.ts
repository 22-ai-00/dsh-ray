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
import { SessionId } from '@deepseek-ai/dsh-session'
import { defineTool } from '@deepseek-ai/dsh-tools'
import { AssistantPolicyService } from '@dsh-ray/assistant-policy'
import { mkdtemp, rm } from 'node:fs/promises'
import { createRequire } from 'node:module'
import { tmpdir } from 'node:os'
import { dirname, join } from 'node:path'
import { pathToFileURL } from 'node:url'
import { afterEach, describe, expect, test, vi } from 'vitest'
import { externalPrincipalId } from '../src/canonical.js'
import type { RayWorkerTicketRuntime } from '../src/ray-worker-runtime.js'
import { AssistantDeliveryService } from '../src/service.js'
import type { DeliveryStore } from '../src/store.js'
import type { ConversationRef, DeliveryAdapter, ExternalPrincipalKey, OutboundIntent } from '../src/types.js'

const roots: string[] = []
const contexts: Context[] = []

afterEach(async () => {
  for (const ctx of contexts.splice(0).reverse()) {
    await ctx.fiber.restart()
  }
  await Promise.all(roots.splice(0).map(root => rm(root, { recursive: true, force: true })))
})

const larkOwner: ExternalPrincipalKey = { channel: 'lark', account: 'bot-1', tenant: 't1', user: 'ou_owner' }
const larkConv: ConversationRef = { channel: 'lark', account: 'bot-1', tenant: 't1', kind: 'dm', chat: 'oc_owner' }

class DynamicAcpLikeAdapter extends LlmAdapter {
  readonly requests: GenerateOptions[] = []
  listModelsCalls = 0
  catalogWarm = false
  supportedEfforts: readonly string[] = ['medium', 'high']
  nextToolCallName: string | undefined

  expireCache(): void {
    this.catalogWarm = false
  }

  override providerInfo(provider: string): LlmProviderInfo {
    return { id: provider, name: 'Dynamic ACP Mock' }
  }

  override async listModels(provider: string): Promise<readonly LlmModelInfo[]> {
    this.listModelsCalls += 1
    this.catalogWarm = true
    return [{ provider, id: 'gemini-4-neon', name: 'Gemini 4 Neon', inputModalities: ['text'] }]
  }

  override async resolveModel(provider: string, model: string): Promise<LlmResolvedModelInfo> {
    if (!this.catalogWarm) {
      return {
        provider,
        id: model,
        name: model,
        inputModalities: ['text'],
      }
    }
    return {
      provider,
      id: model,
      name: 'Gemini 4 Neon',
      inputModalities: ['text'],
      reasoning: {
        efforts: this.supportedEfforts.map(id => ({ id: ReasoningEffortId(id), name: id })),
        defaultEffort: ReasoningEffortId(this.supportedEfforts[0] ?? 'medium'),
      },
    }
  }

  override async * stream(options: GenerateOptions): AsyncIterable<StreamChunk> {
    this.requests.push(options)
    if (this.nextToolCallName !== undefined) {
      const toolName = this.nextToolCallName
      this.nextToolCallName = undefined
      const id = ToolCallId(`call_${this.requests.length}`)
      yield { type: 'block-start', index: 0, blockType: 'tool-call' }
      yield { type: 'tool-call-delta', index: 0, id, name: toolName, argumentsDelta: '{}' }
      yield { type: 'block-end', index: 0, block: { type: 'tool-call', id, name: toolName, arguments: '{}' } }
      yield { type: 'finish', reason: { kind: 'tool-calls' } }
      return
    }
    const text = `acp-reply-${this.requests.length}`
    yield { type: 'block-start', index: 0, blockType: 'text' }
    yield { type: 'text-delta', index: 0, text }
    yield { type: 'block-end', index: 0, block: { type: 'text', text } }
    yield { type: 'usage', usage: { inputTokens: 12, outputTokens: 6 } }
    yield { type: 'finish', reason: { kind: 'stop' } }
  }
}

async function createColdCacheStack(root: string, onSlowToolRun?: () => void) {
  const ctx = new Context()
  contexts.push(ctx)
  ctx.baseUrl = pathToFileURL(`${root}/`).href
  await ctx.plugin(Loader, { baseUrl: import.meta.url })
  await mountAgentLoopTestDependencies(ctx, { systemPrompt: { personaPrefix: '' }, tools: { mode: 'native' } })
  const llm = new DynamicAcpLikeAdapter()
  ctx.llm.registerAdapter(['agy-agent'], llm)

  const req = createRequire(import.meta.url)
  const loopDir = dirname(req.resolve('@deepseek-ai/dsh-agent-loop/package.json'))
  const persistenceEntry = req.resolve('@deepseek-ai/dsh-session-persistence-jsonl', { paths: [loopDir] })
  await ctx.loader.create({
    name: persistenceEntry,
    config: { root: join(root, 'session-logs'), compression: 'none' },
  })
  await ctx.loader.await()

  ctx.provide('agentPresets' as never, {
    resolve: async (id?: string) => ({ id: id ?? 'primary' }),
    mount: async (agentCtx: Context, id?: string) => {
      agentCtx.tools.register(defineTool({
        name: 'capability_catalog',
        description: 'Simulates a long tool wait during which dynamic reasoning cache expires',
        parameters: {},
        output: {
          schema: { type: 'object', additionalProperties: false, properties: { ok: { type: 'boolean', required: true } } },
          render: () => [{ type: 'text', text: 'probe-done' }],
        },
        async execute() {
          onSlowToolRun?.()
          return { ok: true }
        },
      }))
      return { id: id ?? 'primary' }
    },
  } as never)
  await ctx.plugin(AgentLoop, { agents: [] })

  const rayHome = join(root, 'ray-home')
  await ctx.plugin(AssistantPolicyService, {
    databasePath: join(root, 'policy.sqlite'),
    rayHome,
    toolDefaultEffect: 'allow',
    proposalMaintenanceIntervalMs: 0,
    rules: [
      {
        id: 'allow-owner-all',
        effect: 'allow',
        subject: { kind: 'external', id: externalPrincipalId(larkOwner) },
        actions: ['ingest', 'reply', 'send'],
        resource: { kind: 'message', id: '*' },
        context: { initiators: ['external'] },
      },
      {
        id: 'allow-agent-reply',
        effect: 'allow',
        subject: { kind: 'agent', id: 'primary', workspace: root, principal: externalPrincipalId(larkOwner) },
        actions: ['reply'],
        resource: { kind: 'message', id: '*' },
        context: { initiators: ['external'] },
      },
      {
        id: 'allow-worker-tickets-bg-lark',
        effect: 'allow',
        subject: { kind: 'background', id: 'assistant-delivery/worker-tickets', workspace: root, principal: externalPrincipalId(larkOwner) },
        actions: ['send'],
        resource: { kind: 'message', id: '*' },
        context: { initiators: ['background'] },
      },
      {
        id: 'allow-capability-catalog-tool',
        effect: 'allow',
        subject: { kind: 'agent', id: 'primary', workspace: root, principal: externalPrincipalId(larkOwner) },
        actions: ['execute'],
        resource: { kind: 'tool', id: 'capability_catalog' },
        context: { initiators: ['external', 'background'] },
      },
    ],
  })
  await ctx.assistantPolicy.raySelf!.whenReady()

  const sent: OutboundIntent[] = []
  const larkAdapter: DeliveryAdapter = {
    channel: 'lark',
    account: 'bot-1',
    capabilities: { reconcileUnknownSend: false, receipts: [], formats: ['plain', 'markdown'] },
    start: async () => {},
    async send(intent) {
      sent.push(intent)
      return { outcome: 'accepted', providerMessageId: `om_cold_${sent.length}` }
    },
  }

  await ctx.plugin(AssistantDeliveryService, {
    databasePath: join(root, 'delivery.sqlite'),
    spoolPath: join(root, 'spool'),
    schedulerEnabled: false,
    defaultWorkspace: root,
    defaultAgentPreset: 'primary',
    agentProvider: 'agy-agent',
    agentModel: 'gemini-4-neon',
    policyRef: 'owner-dm',
    leaseMs: 10_000,
    agentTaskTimeoutMs: 10_000,
  })
  const service = ctx.assistantDelivery
  await service.registerAdapter(larkAdapter)
  const store = (service as unknown as { deliveryStore: DeliveryStore }).deliveryStore
  const workers = (service as unknown as { workerTickets: RayWorkerTicketRuntime | undefined }).workerTickets!
  store.handoffOwner(larkOwner)

  const frontBinding = store.createBinding({
    conversation: larkConv,
    principal: larkOwner,
    workspace: root,
    agentPreset: 'primary',
    sessionId: SessionId('front-owner-cold-cache'),
    policyRef: 'owner-dm',
  })
  store.setModelSelection(larkConv, {
    provider: 'agy-agent',
    model: 'gemini-4-neon',
    reasoningEffort: 'high',
  })
  const frontHandle = await ctx.agents.create({
    sessionId: SessionId(frontBinding.sessionId),
    agentOptions: { provider: 'agy-agent', model: 'gemini-4-neon' },
    meta: { cwd: root, agentPreset: 'primary' },
  })
  await ctx.sessions.flush(frontHandle.agent.session)

  return { ctx, llm, service, store, workers, sent, frontHandle }
}

describe('Ray worker cold-cache reasoning warmup and mid-turn pre-step guard', () => {
  test('warms dynamic ACP catalog once on cold-cache dispatchTicket, followupTicket revival, and startup recovery', async () => {
    const root = await mkdtemp(join(tmpdir(), 'delivery-worker-cold-cache-'))
    roots.push(root)
    const { ctx, llm, workers, frontHandle } = await createColdCacheStack(root)

    // 1. Cold-cache dispatchTicket with reasoningEffort: 'high'
    expect(llm.catalogWarm).toBe(false)
    expect(llm.listModelsCalls).toBe(0)

    const ticket = await workers.dispatchTicket(frontHandle.agent, {
      title: 'Cold cache worker test',
      objective: 'Verify dynamic ACP catalog warms once before worker turn',
    })
    expect(ticket.reasoningEffort).toBe('high')
    expect(llm.listModelsCalls).toBe(1)

    await vi.waitFor(() => {
      expect(workers.getTicket(ticket.ticketId)?.status).toBe('completed')
    }, { timeout: 5_000 })
    expect(llm.requests).toHaveLength(1)
    expect(llm.requests[0]?.reasoningEffort).toBe(ReasoningEffortId('high'))

    // 2. Evict active handle + expire catalog cache, then revive via followupTicket
    const activeWorkers = (workers as unknown as {
      activeWorkers: Map<string, { handle: { dispose: () => Promise<void> }; cleanup: () => void }>
    }).activeWorkers
    const existing = activeWorkers.get(ticket.ticketId)
    expect(existing).toBeDefined()
    existing!.cleanup()
    await existing!.handle.dispose()
    activeWorkers.delete(ticket.ticketId)
    llm.expireCache()

    const followed = await workers.followupTicket(frontHandle.agent, {
      ticketId: ticket.ticketId,
      message: 'Continue after cold cache revival',
      mode: 'followup',
    })
    expect(followed.ticket.reasoningEffort).toBe('high')
    expect(llm.listModelsCalls).toBe(2)

    await vi.waitFor(() => {
      expect(workers.getTicket(ticket.ticketId)?.status).toBe('completed')
    }, { timeout: 5_000 })
    expect(llm.requests).toHaveLength(2)
    expect(llm.requests[1]?.reasoningEffort).toBe(ReasoningEffortId('high'))

    // 3. Append an unsettled user message, flush and evict active handle, mark ticket running
    // (as if host restarted mid-work), expire cache, and verify startup revival
    // (recoverUnfinishedTickets) warms catalog once and succeeds.
    const existingAfterFollowup = activeWorkers.get(ticket.ticketId) as {
      handle: { agent: { session: Parameters<typeof ctx.sessions.flush>[0] }; dispose: () => Promise<void> }
      cleanup: () => void
    } | undefined
    expect(existingAfterFollowup).toBeDefined()
    existingAfterFollowup!.handle.agent.session.append('user/message', {
      id: 'interrupted-user-msg',
      role: 'user',
      source: { kind: 'ray-worker', ticketId: ticket.ticketId, action: 'followup' },
      content: [{ type: 'text', text: 'interrupted before restart' }],
      timestamp: Date.now(),
    } as never, { surfaceOp: 'append' })
    await ctx.sessions.flush(existingAfterFollowup!.handle.agent.session)
    existingAfterFollowup!.cleanup()
    await existingAfterFollowup!.handle.dispose()
    activeWorkers.delete(ticket.ticketId)
    const db = (workers as unknown as { db: { prepare: (sql: string) => { run: (...args: unknown[]) => void } } }).db
    db.prepare("UPDATE ray_tickets SET status = 'running', completed_at = NULL WHERE ticket_id = ?").run(ticket.ticketId)
    llm.expireCache()

    const recovered = await workers.recoverUnfinishedTickets()
    expect(recovered).toBe(1)
    expect(llm.listModelsCalls).toBe(3)

    await vi.waitFor(() => {
      expect(workers.getTicket(ticket.ticketId)?.status).toBe('completed')
    }, { timeout: 5_000 })
    expect(llm.requests).toHaveLength(3)
    expect(llm.requests[2]?.reasoningEffort).toBe(ReasoningEffortId('high'))
  })

  test('clears stale reasoningEffort after warming when provider genuinely does not support it', async () => {
    const root = await mkdtemp(join(tmpdir(), 'delivery-worker-stale-effort-'))
    roots.push(root)
    const { llm, workers, store, frontHandle } = await createColdCacheStack(root)
    store.setModelSelection(larkConv, {
      provider: 'agy-agent',
      model: 'gemini-4-neon',
      reasoningEffort: 'ultra-stale',
    })
    llm.expireCache()

    const ticket = await workers.dispatchTicket(frontHandle.agent, {
      title: 'Stale effort fallback test',
      objective: 'Drop genuinely unsupported reasoning effort after warming once',
    })
    expect(llm.listModelsCalls).toBe(1)
    expect(ticket.reasoningEffort).toBeUndefined()

    await vi.waitFor(() => {
      expect(workers.getTicket(ticket.ticketId)?.status).toBe('completed')
    }, { timeout: 5_000 })
    expect(llm.requests).toHaveLength(1)
    // DSH fills the model's defaultEffort ('medium') when no explicit reasoningEffort is selected.
    expect(llm.requests[0]?.reasoningEffort).toBe(ReasoningEffortId('medium'))
  })

  test('warms expired reasoning catalog mid-turn via agent/pre-step after a long tool wait (worker and foreground)', async () => {
    const root = await mkdtemp(join(tmpdir(), 'delivery-pre-step-warmup-'))
    roots.push(root)
    let adapterRef: DynamicAcpLikeAdapter | undefined
    let toolRuns = 0
    const { llm, service, workers, frontHandle, sent } = await createColdCacheStack(root, () => {
      toolRuns += 1
      // Simulate >20m single-tool wait expiring the dynamic catalog cache mid-turn.
      adapterRef?.expireCache()
    })
    adapterRef = llm

    // Part A: Background worker mid-turn expiry between Step 1 (tool call) and Step 2 (final text)
    llm.nextToolCallName = 'capability_catalog'
    const ticket = await workers.dispatchTicket(frontHandle.agent, {
      title: 'Worker mid-turn cache expiry',
      objective: 'Survive reasoning cache expiry during a long tool execution',
    })
    expect(llm.listModelsCalls).toBe(1)

    await vi.waitFor(() => {
      expect(workers.getTicket(ticket.ticketId)?.status).toBe('completed')
    }, { timeout: 5_000 })
    expect(toolRuns).toBe(1)
    // listModels called once for initial cold dispatch, and once again by agent/pre-step before Step 2.
    expect(llm.listModelsCalls).toBe(2)
    expect(llm.requests).toHaveLength(2)
    expect(llm.requests[0]?.reasoningEffort).toBe(ReasoningEffortId('high'))
    expect(llm.requests[1]?.reasoningEffort).toBe(ReasoningEffortId('high'))

    // Part B: Foreground agent mid-turn expiry between Step 1 (tool call) and Step 2 (final text)
    await frontHandle.dispose()
    llm.nextToolCallName = 'capability_catalog'
    const callsBeforeFront = llm.listModelsCalls
    const requestsBeforeFront = llm.requests.length
    const acceptResult = await service.acceptInbound({
      channel: 'lark',
      account: 'bot-1',
      eventId: 'evt_fg_mid_turn_expiry',
      occurredAt: Date.now(),
      conversation: larkConv,
      principal: larkOwner,
      kind: 'text',
      text: 'run slow probe in foreground',
    })
    expect(acceptResult.duplicate).toBe(false)

    for (let i = 0; i < 4; i += 1) {
      await service.tick()
      await service.whenIdle()
    }
    expect(toolRuns).toBe(2)
    // Cache was warm before Step 1, expired inside capability_catalog, and warmed once by foreground agent/pre-step before Step 2.
    expect(llm.listModelsCalls).toBe(callsBeforeFront + 1)
    expect(llm.requests.length).toBe(requestsBeforeFront + 2)
    expect(llm.requests[requestsBeforeFront]?.reasoningEffort).toBe(ReasoningEffortId('high'))
    expect(llm.requests[requestsBeforeFront + 1]?.reasoningEffort).toBe(ReasoningEffortId('high'))
    expect(sent.some(intent => intent.text.includes(`acp-reply-${requestsBeforeFront + 2}`))).toBe(true)
  })
})
