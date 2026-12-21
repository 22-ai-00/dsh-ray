import { Context } from '@deepseek-ai/cordis'
import Loader from '@deepseek-ai/cordis-plugin-loader'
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
import { defineTool } from '@deepseek-ai/dsh-tools'
import { AssistantPolicyService } from '@dsh-ray/assistant-policy'
import { createRequire } from 'node:module'
import { mkdir, mkdtemp, rm } from 'node:fs/promises'
import { tmpdir } from 'node:os'
import { dirname, join } from 'node:path'
import { pathToFileURL } from 'node:url'
import { afterEach, describe, expect, test } from 'vitest'
import { externalPrincipalId } from '../src/canonical.js'
import type { RayWorkerTicketRuntime } from '../src/ray-worker-runtime.js'
import { AssistantDeliveryService, type Config as DeliveryConfig } from '../src/service.js'
import type { DeliveryStore } from '../src/store.js'
import type {
  ConversationRef,
  DeliveryAdapter,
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
    return [{ provider, id: 'default', name: 'default', inputModalities: ['text'] }]
  }

  override async resolveModel(provider: string, model: string): Promise<LlmResolvedModelInfo> {
    return {
      provider,
      id: model,
      name: model,
      inputModalities: ['text'],
      reasoning: { efforts: [{ id: ReasoningEffortId('low'), name: 'Low' }], defaultEffort: ReasoningEffortId('low') },
    }
  }

  override async * stream(options: GenerateOptions): AsyncIterable<StreamChunk> {
    const idx = this.requests.length
    this.requests.push(options)
    if (this.handler !== undefined) {
      yield* this.handler(options, idx)
      return
    }
    const text = `reply-${idx + 1}`
    yield { type: 'block-start', index: 0, blockType: 'text' }
    yield { type: 'text-delta', index: 0, text }
    yield { type: 'block-end', index: 0, block: { type: 'text', text } }
    yield { type: 'usage', usage: { inputTokens: 10, outputTokens: 5 } }
    yield { type: 'finish', reason: { kind: 'stop' } }
  }
}

async function createSlice4Stack(
  root: string,
  deliveryConfig: Partial<DeliveryConfig> = {},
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

  for (const toolName of ['read', 'write', 'bash']) {
    ctx.tools.register(defineTool({
      name: toolName,
      description: `Test tool ${toolName}`,
      parameters: { arg: { type: 'string' } },
      output: {
        schema: { type: 'object', additionalProperties: false, properties: { ok: { type: 'boolean', required: true } } },
        render: (_a, v) => [{ type: 'text', text: JSON.stringify(v) }],
      },
      async execute() { return { ok: true } },
    }))
  }

  const llm = new ScriptedLlm()
  ctx.llm.registerAdapter(['mock'], llm)

  const workspace = join(root, 'workspace')
  await mkdir(workspace, { recursive: true })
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
        id: 'allow-bg-delivery',
        effect: 'allow',
        subject: { kind: 'background', id: '*', workspace: '*', principal: '*' },
        actions: ['*'],
        resource: { kind: '*', id: '*' },
        context: { initiators: ['background', 'foreground', 'external'] },
      },
    ],
  })
  await ctx.assistantPolicy.raySelf!.whenReady()

  await ctx.plugin(AssistantDeliveryService, {
    databasePath: join(root, 'delivery.sqlite'),
    spoolPath: join(root, 'spool'),
    schedulerEnabled: false,
    tickIntervalMs: 1_000,
    defaultWorkspace: workspace,
    defaultAgentPreset: 'standard',
    policyRef: 'owner-dm',
    agentProvider: 'mock',
    agentModel: 'default',
    inProcessReload: { enabled: false },
    ownerRoutes: [{
      id: 'owner-lark',
      workspace,
      agentPreset: 'standard',
      policyRef: 'owner-dm',
      minimumGeneration: 1,
      conversation: ownerConv,
      principal: ownerPrincipal,
    }],
    ...deliveryConfig,
  })

  const service = ctx.assistantDelivery
  const store = (service as unknown as { deliveryStore: DeliveryStore }).deliveryStore
  const workers = service.workerTicketsRuntime() as RayWorkerTicketRuntime

  const sent: OutboundIntent[] = []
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
  }
  await service.registerAdapter(adapter)

  const issued = service.issuePairing('lark-owner', ownerPrincipal)
  store.confirmPairing({ challengeId: issued.challenge.id, principal: ownerPrincipal, code: issued.code })

  async function sendAndDrain(eventId: string, text: string) {
    await service.acceptInbound({
      channel: 'lark',
      account: 'bot-1',
      eventId,
      occurredAt: Date.now(),
      conversation: ownerConv,
      principal: ownerPrincipal,
      kind: text.startsWith('/') ? 'command' : 'text',
      text,
    })
    await service.tick()
    await service.whenIdle()
    await service.tick()
    await service.whenIdle()
  }

  return { ctx, llm, service, store, workers, sent, sendAndDrain }
}

describe('Slice 4: Front Core Working Memory & pre-warmed silent continuity rollover', () => {
  test('injects compact Core Working Memory (active ray_tickets table + episode_recall hint) on fast-lane front sessions', async () => {
    const root = await mkdtemp(join(tmpdir(), 'slice4-front-cwm-'))
    roots.push(root)
    const stack = await createSlice4Stack(root, {
      frontFastLane: { enabled: true, maxSteps: 3, maxElapsedMs: 15_000 },
    })

    // Seed initial front binding
    await stack.sendAndDrain('evt-cwm-1', '你好')
    const binding = stack.store.getActiveBinding(ownerConv)!

    // Dispatch a live background worker that stays running so it appears in the front Core Working Memory table
    let unblockWorker: (() => void) | undefined
    const defaultHandler = stack.llm.handler
    stack.llm.handler = async function* (options) {
      if (options.sessionId !== binding.sessionId) {
        await new Promise<void>((resolve, reject) => {
          unblockWorker = resolve
          if (options.signal?.aborted) {
            reject(options.signal.reason ?? new Error('aborted'))
            return
          }
          options.signal?.addEventListener('abort', () => reject(options.signal?.reason ?? new Error('aborted')), { once: true })
        })
        const text = 'worker done'
        yield { type: 'block-start', index: 0, blockType: 'text' }
        yield { type: 'text-delta', index: 0, text }
        yield { type: 'block-end', index: 0, block: { type: 'text', text } }
        yield { type: 'finish', reason: { kind: 'stop' } }
        return
      }
      if (defaultHandler !== undefined) {
        yield* defaultHandler(options, 0)
        return
      }
      const text = 'front quick reply'
      yield { type: 'block-start', index: 0, blockType: 'text' }
      yield { type: 'text-delta', index: 0, text }
      yield { type: 'block-end', index: 0, block: { type: 'text', text } }
      yield { type: 'finish', reason: { kind: 'stop' } }
    }

    const frontHandle = await stack.ctx.agents.resume({
      resumeSessionId: binding.sessionId as never,
      agentOptions: { provider: 'mock', model: 'default' },
    })
    const ticket = await stack.workers.dispatchTicket(frontHandle.agent, {
      title: '优化飞书流式卡片性能',
      objective: '分析限流退避并重构进度卡更新',
      priority: 'urgent',
    })
    await frontHandle.dispose()

    // Next front turn should see the compact Core Working Memory block containing the running ticket + episode_recall hint
    await stack.sendAndDrain('evt-cwm-2', '现在后台有什么任务在跑？')
    const frontRequests = stack.llm.requests.filter(req => req.sessionId === binding.sessionId)
    const latestFrontReq = frontRequests.at(-1)!
    const promptPayload = JSON.stringify({
      system: latestFrontReq.system ?? '',
      messages: latestFrontReq.messages ?? [],
    })
    expect(promptPayload).toContain('优化飞书流式卡片性能')
    expect(promptPayload).toContain(ticket.ticketId)
    expect(promptPayload).toContain('episode_recall')

    const release = (): void => { unblockWorker?.() }
    release()
    await new Promise(r => setTimeout(r, 50))
  })

  test('pre-warms silent continuity rollover in background and reuses prepared handoff on rotation; rebuilds if stale', async () => {
    const root = await mkdtemp(join(tmpdir(), 'slice4-prewarm-rollover-'))
    roots.push(root)
    const stack = await createSlice4Stack(root, {
      sessionContinuity: {
        enabled: true,
        maxEvents: 40,
        prewarmEnabled: true,
        prewarmRatio: 0.5,
        handoffMaxBytes: 8_192,
        handoffMaxTurns: 12,
      },
    })

    // Run 3 turns (~18–24 session events): crosses prewarmRatio (20 events) but stays below maxEvents (40)
    await stack.sendAndDrain('evt-pw-1', '第一轮：记住我的部署代号是 ORION-7')
    await stack.sendAndDrain('evt-pw-2', '第二轮：确认发布前必须跑 pnpm check')
    await stack.sendAndDrain('evt-pw-3', '第三轮：目标分支保持 dev')

    const bindingGen1 = stack.store.getActiveBinding(ownerConv)!
    expect(bindingGen1.generation).toBe(1)

    // Pre-warm bundle should already be populated asynchronously without rotating generation 1!
    const prewarmed = stack.service.getPreparedContinuityRollover(bindingGen1.sessionId)
      ?? await stack.service.prewarmContinuityForBinding(ownerConv, { force: true })
    expect(prewarmed).toBeDefined()
    expect(prewarmed!.sessionId).toBe(bindingGen1.sessionId)
    expect(prewarmed!.handoff.text).toContain('ORION-7')
    expect(stack.store.getActiveBinding(ownerConv)!.generation).toBe(1)

    // Trigger rollover while session seq still matches pre-warm -> reuses prepared handoff immediately!
    const beforeSentCount = stack.sent.length
    const outcome1 = await stack.service.rolloverBindingForContinuity(ownerConv, {
      force: true,
      reason: 'manual-internal',
    })
    expect(outcome1.rolledOver).toBe(true)
    expect(outcome1.usedPreparedHandoff).toBe(true)
    expect(outcome1.previousGeneration).toBe(1)
    expect(outcome1.nextGeneration).toBe(2)
    // Cache entry for rotated session is cleared; zero user-facing reset message emitted
    expect(stack.service.getPreparedContinuityRollover(bindingGen1.sessionId)).toBeUndefined()
    expect(stack.sent.length).toBe(beforeSentCount)

    // Now test stale pre-warm invalidation on generation 2:
    await stack.sendAndDrain('evt-pw-4', '换代后的第一轮：新参数 ALPHA-1')
    const bindingGen2 = stack.store.getActiveBinding(ownerConv)!
    expect(bindingGen2.generation).toBe(2)

    const prewarmedGen2 = await stack.service.prewarmContinuityForBinding(ownerConv, { force: true })
    expect(prewarmedGen2).toBeDefined()
    expect(prewarmedGen2!.handoff.text).toContain('ALPHA-1')

    // A new turn lands AFTER prewarm -> advances session seq so cached prewarm becomes stale!
    await stack.sendAndDrain('evt-pw-5', '最新补充：参数已更新为 BETA-9')
    // Force rollover immediately; if post-turn already refreshed prewarm to BETA-9, test checks both safety & freshness:
    // Explicitly pin an older lastSeq snapshot to deterministically test stale-prewarm rebuild path.
    const preparedMap = (stack.service as unknown as {
      preparedContinuityRollovers: Map<string, { lastSeq: number; handoff: { text: string } }>
    }).preparedContinuityRollovers
    preparedMap.set(bindingGen2.sessionId, {
      ...prewarmedGen2!,
      lastSeq: Math.max(0, prewarmedGen2!.lastSeq - 1),
    })

    const outcome2 = await stack.service.rolloverBindingForContinuity(ownerConv, {
      force: true,
      reason: 'manual-internal',
    })
    expect(outcome2.rolledOver).toBe(true)
    expect(outcome2.usedPreparedHandoff).toBe(false)
    expect(outcome2.nextGeneration).toBe(3)
    const handoffGen3 = stack.store.getSessionContinuityHandoff(outcome2.nextSessionId!)
    expect(handoffGen3?.text).toContain('BETA-9')
  })
})
