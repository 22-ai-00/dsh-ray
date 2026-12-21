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
import { mkdir, mkdtemp, rm } from 'node:fs/promises'
import { tmpdir } from 'node:os'
import { dirname, join } from 'node:path'
import { pathToFileURL } from 'node:url'
import { afterEach, describe, expect, test } from 'vitest'
import { externalPrincipalId } from '../src/canonical.js'
import type {
  RayWorkerCompletionJudgeInput,
  RayWorkerCompletionJudgeResult,
  RayWorkerTicketRuntime,
} from '../src/ray-worker-runtime.js'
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
    const text = `ok-${idx + 1}`
    yield { type: 'block-start', index: 0, blockType: 'text' }
    yield { type: 'text-delta', index: 0, text }
    yield { type: 'block-end', index: 0, block: { type: 'text', text } }
    yield { type: 'usage', usage: { inputTokens: 10, outputTokens: 5 } }
    yield { type: 'finish', reason: { kind: 'stop' } }
  }
}

async function createSlice3Stack(
  root: string,
  options: {
    rayHome?: string
    deliveryConfig?: Partial<DeliveryConfig>
    verifierJudge?: (input: RayWorkerCompletionJudgeInput) => RayWorkerCompletionJudgeResult
    healthDigest?: () => { fingerprint: string; text: string } | undefined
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

  for (const toolName of ['write', 'bash']) {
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

  if (options.verifierJudge !== undefined) {
    ctx.provide('assistantVerifier' as never, {
      evaluateWorkerCompletion: options.verifierJudge,
    } as never)
  }
  if (options.healthDigest !== undefined) {
    ctx.provide('assistantHealth' as never, {
      collectBackgroundFailureDigest: options.healthDigest,
    } as never)
  }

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
    ...options.deliveryConfig,
  })

  const service = ctx.assistantDelivery
  const store = (service as unknown as { deliveryStore: DeliveryStore }).deliveryStore
  const workers = service.workerTicketsRuntime() as RayWorkerTicketRuntime

  const sent: OutboundIntent[] = []
  const progresses: DeliveryProgressIntent[] = []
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
      progresses.push(intent)
    },
  }
  await service.registerAdapter(adapter)

  const issued = service.issuePairing('lark-owner', ownerPrincipal)
  store.confirmPairing({ challengeId: issued.challenge.id, principal: ownerPrincipal, code: issued.code })

  async function acceptOwnerText(eventId: string, text: string) {
    return service.acceptInbound({
      channel: 'lark',
      account: 'bot-1',
      eventId,
      occurredAt: Date.now(),
      conversation: ownerConv,
      principal: ownerPrincipal,
      kind: text.startsWith('/') ? 'command' : 'text',
      text,
    })
  }

  return { ctx, llm, service, store, workers, sent, progresses, rayHome, workspace, acceptOwnerText }
}

async function waitUntil(pred: () => boolean, timeoutMs = 4_000): Promise<void> {
  const deadline = Date.now() + timeoutMs
  while (Date.now() < deadline) {
    if (pred()) return
    await new Promise(r => setTimeout(r, 20))
  }
  throw new Error('waitUntil timed out')
}

describe('Slice 3: end-to-end completion & proactivity closure', () => {
  test('hands off timed-out foreground owner turn to a continuation worker ticket instead of dead-lettering', async () => {
    const root = await mkdtemp(join(tmpdir(), 'slice3-timeout-handoff-'))
    roots.push(root)
    const stack = await createSlice3Stack(root, {
      deliveryConfig: {
        agentTaskTimeoutMs: 1_000,
        timeoutHandoffToWorker: true,
      },
    })

    let frontSessionId: string | undefined
    let frontCalls = 0
    stack.llm.handler = async function* (options) {
      if (frontSessionId === undefined || options.sessionId === frontSessionId) {
        frontSessionId = options.sessionId
        frontCalls += 1
        // Stall foreground turn beyond agentTaskTimeoutMs (1000ms)
        await new Promise((_resolve, reject) => {
          options.signal?.addEventListener('abort', () => reject(options.signal?.reason ?? new Error('aborted')), { once: true })
        })
        return
      }
      // Worker continuation finishes cleanly!
      const text = '后台续跑已完成全部排查并验证通过。'
      yield { type: 'block-start', index: 0, blockType: 'text' }
      yield { type: 'text-delta', index: 0, text }
      yield { type: 'block-end', index: 0, block: { type: 'text', text } }
      yield { type: 'usage', usage: { inputTokens: 20, outputTokens: 10 } }
      yield { type: 'finish', reason: { kind: 'stop' } }
    }

    const accepted = await stack.acceptOwnerText('evt-timeout-1', '帮我彻底排查并修复整个仓库的慢查询问题')
    await stack.service.tick()
    await stack.service.whenIdle()
    await stack.service.tick()

    expect(frontCalls).toBe(1)
    const inbox = stack.store.getInbox(accepted.inboxId)
    // Processed cleanly — NEVER dead_letter!
    expect(inbox?.status).toBe('processed')
    expect(stack.sent.some(msg => msg.text.includes('自动转交给后台任务'))).toBe(true)

    const tickets = stack.workers.listTickets({ limit: 10 })
    expect(tickets).toHaveLength(1)
    expect(tickets[0]!.objective).toContain('帮我彻底排查并修复整个仓库的慢查询问题')

    // Wait for the continuation worker to finish and narrate completion
    await waitUntil(() => stack.workers.getTicket(tickets[0]!.ticketId)?.status === 'completed')
    await stack.service.tick()
    await stack.service.whenIdle()
    expect(stack.sent.some(msg => msg.text.includes('后台续跑已完成全部排查并验证通过'))).toBe(true)
  })

  test('runs independent completion verifier (continue -> done, and continue -> blocked/handed_back on round exhaustion)', async () => {
    const root = await mkdtemp(join(tmpdir(), 'slice3-completion-judge-'))
    roots.push(root)
    const judgeCalls: RayWorkerCompletionJudgeInput[] = []
    const stack = await createSlice3Stack(root, {
      deliveryConfig: {
        workerCompletionJudge: { enabled: true, maxRounds: 2 },
      },
      verifierJudge: input => {
        judgeCalls.push(input)
        if (input.title === 'Needs one fix') {
          if (input.verificationRound === 0) {
            return {
              verdict: 'continue',
              code: 'unverified-mutation',
              reason: '修改文件后尚未运行验证命令',
              followupGuidance: '请运行 bash 验证测试通过后再收口。',
            }
          }
          return { verdict: 'done', code: 'verified-complete', reason: '验证通过' }
        }
        // Always incomplete -> exhausts maxRounds=2 and escalates to blocked!
        if (input.verificationRound < input.maxVerificationRounds) {
          return {
            verdict: 'continue',
            code: 'placeholder-promise',
            reason: '仍是占位回复，未实际完成',
            followupGuidance: '请实际执行并交付结果。',
          }
        }
        return {
          verdict: 'blocked',
          code: 'verification-rounds-exhausted',
          reason: '达到独立验收补救上限仍未闭环，需要主人介入',
        }
      },
    })

    // Seed an active owner front binding by processing one quick turn
    await stack.acceptOwnerText('evt-seed-front', 'hi')
    await stack.service.tick()
    await stack.service.whenIdle()
    const frontBinding = stack.store.getActiveBinding(ownerConv)!

    let workerStep = 0
    stack.llm.handler = async function* () {
      workerStep += 1
      if (workerStep === 1) {
        const id = ToolCallId('call-write-1')
        yield { type: 'block-start', index: 0, blockType: 'tool-call' }
        yield { type: 'tool-call-delta', index: 0, id, name: 'write', argumentsDelta: '{"arg":"a.ts"}' }
        yield { type: 'block-end', index: 0, block: { type: 'tool-call', id, name: 'write', arguments: '{"arg":"a.ts"}' } }
        yield { type: 'finish', reason: { kind: 'tool-calls' } }
        return
      }
      const text = workerStep === 2 ? '已修改 a.ts' : '已运行 bash 确认测试全部通过。'
      yield { type: 'block-start', index: 0, blockType: 'text' }
      yield { type: 'text-delta', index: 0, text }
      yield { type: 'block-end', index: 0, block: { type: 'text', text } }
      yield { type: 'finish', reason: { kind: 'stop' } }
    }

    const frontHandle = await stack.ctx.agents.resume({
      resumeSessionId: frontBinding.sessionId as never,
      agentOptions: { provider: 'mock', model: 'default', maxTokens: 1024 },
    })

    const t1 = await stack.workers.dispatchTicket(frontHandle.agent, {
      title: 'Needs one fix',
      objective: 'Edit a.ts and verify',
    })
    await waitUntil(() => stack.workers.getTicket(t1.ticketId)?.status === 'completed')
    const settled1 = stack.workers.getTicket(t1.ticketId)!
    expect(settled1.verificationRound).toBe(1)
    expect(settled1.resultSummary).toContain('测试全部通过')

    // Case 2: Exhaust maxRounds -> escalates cleanly to handed_back (`blocked`)
    const t2 = await stack.workers.dispatchTicket(frontHandle.agent, {
      title: 'Never finishes',
      objective: 'Always placeholder',
    })
    await waitUntil(() => stack.workers.getTicket(t2.ticketId)?.status === 'handed_back')
    const settled2 = stack.workers.getTicket(t2.ticketId)!
    expect(settled2.verificationRound).toBe(2)
    expect(settled2.handbackReason).toContain('达到独立验收补救上限')
    expect(judgeCalls.length).toBeGreaterThanOrEqual(5)
    await frontHandle.dispose()
  })

  test('proactively notifies owner on restart recovery of in-flight worker tickets and sends cooldown-deduplicated background failure digests', async () => {
    const root = await mkdtemp(join(tmpdir(), 'slice3-restart-and-digest-'))
    roots.push(root)
    let currentDigest: { fingerprint: string; text: string } | undefined = {
      fingerprint: 'fp-circuit-open-1',
      text: '后台巡检发现 1 项持续异常：\n- 自动化调度存在 1 个连续失败熔断（circuit-open）',
    }
    const stack = await createSlice3Stack(root, {
      deliveryConfig: {
        backgroundFailureDigest: { enabled: false, checkIntervalMs: 60_000, cooldownMs: 3_600_000 },
      },
      healthDigest: () => currentDigest,
    })

    // Seed active owner binding via one normal owner message and flush its reply outbox row
    await stack.acceptOwnerText('evt-seed-digest', 'hello')
    await stack.service.tick()
    await stack.service.whenIdle()
    await stack.service.tick()
    await stack.service.whenIdle()
    const frontBinding = stack.store.getActiveBinding(ownerConv)!

    // 1) Background failure digest: notifies once, suppresses within cooldown, re-notifies on new fingerprint, resets on recovery
    const r1 = await stack.service.runBackgroundFailureDigestCheck(10_000)
    expect(r1).toEqual({ notified: true, reason: 'notified', fingerprint: 'fp-circuit-open-1' })
    await stack.service.tick()
    await stack.service.whenIdle()
    expect(stack.sent.filter(m => m.text.includes('circuit-open'))).toHaveLength(1)

    const r2 = await stack.service.runBackgroundFailureDigestCheck(20_000)
    expect(r2).toEqual({ notified: false, reason: 'cooldown', fingerprint: 'fp-circuit-open-1' })

    // New failure fingerprint notifies immediately
    currentDigest = {
      fingerprint: 'fp-dreaming-down',
      text: '后台巡检发现 1 项持续异常：\n- 后台做梦/联想反思调度器（dreaming）不可用',
    }
    const r3 = await stack.service.runBackgroundFailureDigestCheck(25_000)
    expect(r3).toEqual({ notified: true, reason: 'notified', fingerprint: 'fp-dreaming-down' })
    await stack.service.tick()
    await stack.service.whenIdle()

    // Healthy resets fingerprint so a later recurrence notifies again
    currentDigest = undefined
    const r4 = await stack.service.runBackgroundFailureDigestCheck(30_000)
    expect(r4).toEqual({ notified: false, reason: 'healthy' })
    currentDigest = { fingerprint: 'fp-dreaming-down', text: '后台巡检发现 1 项持续异常：dreaming' }
    const r5 = await stack.service.runBackgroundFailureDigestCheck(35_000)
    expect(r5).toEqual({ notified: true, reason: 'notified', fingerprint: 'fp-dreaming-down' })
    await stack.service.tick()
    await stack.service.whenIdle()

    // 2) Restart recovery owner notification: create a persisted running worker ticket whose turn hasn't settled,
    //    close active handle to simulate host restart, then call recoverWorkerTickets()!
    let unblockWorker: (() => void) | undefined
    stack.llm.handler = async function* (options) {
      await new Promise<void>((resolve, reject) => {
        unblockWorker = resolve
        if (options.signal?.aborted) {
          reject(options.signal.reason ?? new Error('aborted'))
          return
        }
        options.signal?.addEventListener('abort', () => reject(options.signal?.reason ?? new Error('aborted')), { once: true })
      })
      const text = 'recovered-worker-done'
      yield { type: 'block-start', index: 0, blockType: 'text' }
      yield { type: 'text-delta', index: 0, text }
      yield { type: 'block-end', index: 0, block: { type: 'text', text } }
      yield { type: 'finish', reason: { kind: 'stop' } }
    }

    const frontHandle = await stack.ctx.agents.resume({
      resumeSessionId: frontBinding.sessionId as never,
      agentOptions: { provider: 'mock', model: 'default', maxTokens: 1024 },
    })
    const dispatched = await stack.workers.dispatchTicket(frontHandle.agent, {
      title: 'Long migration job',
      objective: 'Run long migration',
    })
    await waitUntil(() => unblockWorker !== undefined)

    // Simulate restart by closing active handle without settling the ticket
    const beforeRecoveryOutboxCount = stack.sent.length
    const activeMap = (stack.workers as unknown as {
      activeWorkers: Map<string, { cleanup(): void; handle: { dispose(): Promise<void> } }>
    }).activeWorkers
    for (const [id, w] of activeMap.entries()) {
      w.cleanup()
      activeMap.delete(id)
      await w.handle.dispose()
    }
    unblockWorker = undefined

    const recoveredCount = await stack.service.recoverRayWorkerTickets()
    expect(recoveredCount).toBe(1)
    await stack.service.tick()
    await stack.service.whenIdle()

    const restartNotices = stack.sent
      .slice(beforeRecoveryOutboxCount)
      .filter(m => m.text.includes('重启') && m.text.includes(dispatched.ticketId))
    expect(restartNotices).toHaveLength(1)

    const releaseWorker = (): void => {
      unblockWorker?.()
    }
    releaseWorker()
    await waitUntil(() => stack.workers.getTicket(dispatched.ticketId)?.status === 'completed')
    await frontHandle.dispose()
  })
})
