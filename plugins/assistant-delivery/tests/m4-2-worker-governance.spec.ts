import { Context } from '@deepseek-ai/cordis'
import Loader from '@deepseek-ai/cordis-plugin-loader'
import type { AgentHandle } from '@deepseek-ai/dsh-agent'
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
import { createUserMessage } from '@deepseek-ai/dsh-llm'
import { SessionId } from '@deepseek-ai/dsh-session'
import { AssistantPolicyService } from '@dsh-ray/assistant-policy'
import { execFile } from 'node:child_process'
import { mkdir, mkdtemp, readFile, rm, writeFile } from 'node:fs/promises'
import { createRequire } from 'node:module'
import { tmpdir } from 'node:os'
import { dirname, join } from 'node:path'
import { DatabaseSync } from 'node:sqlite'
import { pathToFileURL } from 'node:url'
import { promisify } from 'node:util'
import { afterEach, describe, expect, test, vi } from 'vitest'
import { externalPrincipalId } from '../src/canonical.js'
import type { RayWorkerTicketRuntime, RayWorkerTicketSnapshot } from '../src/ray-worker-runtime.js'
import { AssistantDeliveryService } from '../src/service.js'
import { SessionLeaseUnavailable } from '../src/session-lease-runtime.js'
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
const webPrincipal: ExternalPrincipalKey = { channel: 'web', account: 'browser', tenant: 'local', user: 'operator' }

class ControllableGovernanceLlm extends LlmAdapter {
  readonly requests: GenerateOptions[] = []
  replyPrefix = 'gov-reply'
  nextStreamGate: (() => Promise<void>) | undefined

  override providerInfo(provider: string): LlmProviderInfo {
    return { id: provider, name: 'Mock' }
  }

  override async listModels(provider: string): Promise<readonly LlmModelInfo[]> {
    return [{ provider, id: 'delivery-model', name: 'delivery-model', inputModalities: ['text'] }]
  }

  override async resolveModel(provider: string, model: string): Promise<LlmResolvedModelInfo> {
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
    this.requests.push(options)
    if (this.nextStreamGate !== undefined) {
      const gate = this.nextStreamGate
      this.nextStreamGate = undefined
      await gate()
    }
    const text = `${this.replyPrefix}-${this.requests.length}`
    yield { type: 'block-start', index: 0, blockType: 'text' }
    yield { type: 'text-delta', index: 0, text }
    yield { type: 'block-end', index: 0, block: { type: 'text', text } }
    yield { type: 'usage', usage: { inputTokens: 10, outputTokens: 5 } }
    yield { type: 'finish', reason: { kind: 'stop' } }
  }
}

async function createGovernanceStack(root: string) {
  const ctx = new Context()
  contexts.push(ctx)
  ctx.baseUrl = pathToFileURL(`${root}/`).href
  await ctx.plugin(Loader, { baseUrl: import.meta.url })
  await mountAgentLoopTestDependencies(ctx, { systemPrompt: { personaPrefix: '' }, tools: { mode: 'native' } })
  const llm = new ControllableGovernanceLlm()
  ctx.llm.registerAdapter(['mock'], llm)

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
    mount: async (_agentCtx: Context, id?: string) => ({ id: id ?? 'primary' }),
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
        id: 'allow-web-ingest',
        effect: 'allow',
        subject: { kind: 'external', id: externalPrincipalId(webPrincipal) },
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
        id: 'allow-worker-tickets-bg-web',
        effect: 'allow',
        subject: { kind: 'background', id: 'assistant-delivery/worker-tickets', workspace: root, principal: externalPrincipalId(webPrincipal) },
        actions: ['send'],
        resource: { kind: 'message', id: '*' },
        context: { initiators: ['background'] },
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
      return { outcome: 'accepted', providerMessageId: `om_gov_${sent.length}` }
    },
  }

  await ctx.plugin(AssistantDeliveryService, {
    databasePath: join(root, 'delivery.sqlite'),
    spoolPath: join(root, 'spool'),
    schedulerEnabled: false,
    defaultWorkspace: root,
    defaultAgentPreset: 'primary',
    agentProvider: 'mock',
    agentModel: 'delivery-model',
    policyRef: 'owner-dm',
    leaseMs: 10_000,
    agentTaskTimeoutMs: 10_000,
  })
  const service = ctx.assistantDelivery
  await service.registerAdapter(larkAdapter)
  const store = (service as unknown as { deliveryStore: DeliveryStore }).deliveryStore
  const workers = (service as unknown as { workerTickets: RayWorkerTicketRuntime | undefined }).workerTickets!

  store.handoffOwner(larkOwner)
  const webIssued = store.issuePairing(webPrincipal, { ttlMs: 10_000, maxAttempts: 3 })
  const webPaired = store.confirmPairing({
    challengeId: webIssued.challenge.id,
    principal: webPrincipal,
    code: webIssued.code,
  })
  store.linkPrincipal({
    owner: larkOwner,
    linked: webPrincipal,
    expectedLinkedVersion: webPaired.version,
  })

  return { ctx, llm, service, store, workers, sent, rayHome }
}

describe('M4.2 persistent worker governance, rollup, wakeup and sync mirrors', () => {
  test('enforces tokenBudget validation, maxConcurrentWorkers, energy budgets, and followupTicket revival cap', async () => {
    const root = await mkdtemp(join(tmpdir(), 'delivery-m42-caps-'))
    roots.push(root)

    // Pre-seed rayHome kernel with maxConcurrentWorkers = 1, dailyTokenCap = 500, freeEnergyRatioBp = 1000
    const rayHome = join(root, 'ray-home')
    const seedCtx = new Context()
    seedCtx.baseUrl = pathToFileURL(`${root}/`).href
    await seedCtx.plugin(AssistantPolicyService, {
      databasePath: join(root, 'policy.sqlite'),
      rayHome,
      toolDefaultEffect: 'allow',
      proposalMaintenanceIntervalMs: 0,
    })
    await seedCtx.assistantPolicy.raySelf!.whenReady()
    const kernelPath = join(rayHome, 'kernel', 'kernel.json')
    const kernel = JSON.parse(await readFile(kernelPath, 'utf8')) as {
      energy: { maxConcurrentWorkers: number; dailyTokenCap: number; freeEnergyRatioBp: number }
    }
    kernel.energy.maxConcurrentWorkers = 1
    kernel.energy.dailyTokenCap = 500
    kernel.energy.freeEnergyRatioBp = 1000 // 50 free tokens max
    await writeFile(kernelPath, `${JSON.stringify(kernel, null, 2)}\n`, 'utf8')
    await seedCtx.fiber.dispose()

    const { ctx, service, workers, store } = await createGovernanceStack(root)
    const getWorkerHandle = (ticketId: string): AgentHandle | undefined =>
      (workers as unknown as { activeWorkers: Map<string, { handle: AgentHandle }> }).activeWorkers.get(ticketId)?.handle
    const frontBinding = store.createBinding({
      conversation: larkConv,
      principal: larkOwner,
      workspace: root,
      agentPreset: 'primary',
      sessionId: SessionId('front-owner-session'),
      policyRef: 'owner-dm',
    })
    const frontHandle = await ctx.agents.create({
      sessionId: SessionId(frontBinding.sessionId),
      agentOptions: { provider: 'mock', model: 'delivery-model' },
      meta: { cwd: root, agentPreset: 'primary' },
    })

    // 1. Invalid tokenBudget values must throw explicitly
    await expect(workers.dispatchTicket(frontHandle.agent, {
      title: 'Zero budget',
      objective: 'Should reject zero',
      tokenBudget: 0,
    })).rejects.toThrow(/tokenBudget/)
    await expect(workers.dispatchTicket(frontHandle.agent, {
      title: 'Negative budget',
      objective: 'Should reject negative',
      tokenBudget: -10,
    })).rejects.toThrow(/tokenBudget/)
    await expect(workers.dispatchTicket(frontHandle.agent, {
      title: 'Float budget',
      objective: 'Should reject non-integer',
      tokenBudget: 12.5,
    })).rejects.toThrow(/tokenBudget/)

    // 2. Free lane budget exceeded (> 50 free tokens allowance) must reject
    await expect(workers.dispatchTicket(frontHandle.agent, {
      title: 'Free lane overload',
      objective: 'Exceed free energy budget',
      lane: 'free',
      tokenBudget: 100,
    })).rejects.toThrow()

    // 3. Owner lane budget (> 500 dailyTokenCap) MUST NOT reject normal owner tasks; maxConcurrentWorkers = 1 still enforces concurrency
    const first = await workers.dispatchTicket(frontHandle.agent, {
      title: 'Worker One',
      objective: 'Run owner work without dailyTokenCap rejection while still respecting maxConcurrentWorkers=1',
      scopeSummary: 'tests',
      tokenBudget: 999,
    })
    expect(first.status).toBe('running')

    // Second concurrent dispatch exceeds maxConcurrentWorkers = 1 -> safely queues instead of throwing,
    // while keeping running worker count strictly <= maxConcurrentWorkers (1)
    const queuedSecond = await workers.dispatchTicket(frontHandle.agent, {
      title: 'Worker Two',
      objective: 'Queued by maxConcurrentWorkers=1',
      tokenBudget: 100,
    })
    expect(queuedSecond.status).toBe('queued')
    expect(queuedSecond.queuePosition).toBe(1)
    expect(workers.listTickets({ status: 'running' })).toHaveLength(1)

    // Hand back first worker so runningCount drops to 0 -> queued Worker Two auto-drains to running
    const firstHandle = getWorkerHandle(first.ticketId)
    expect(firstHandle).toBeDefined()
    await workers.handbackTicket(firstHandle!.agent, {
      reason: 'waiting on decision',
      summary: 'paused cleanly',
    })
    await workers.drainQueuedWorkers()
    const second = workers.getTicket(queuedSecond.ticketId)!
    expect(second.status).toBe('running')

    // Reviving handed-back Worker One via followupTicket while Worker Two is running -> MUST reject on maxConcurrentWorkers
    await expect(workers.followupTicket(frontHandle.agent, {
      ticketId: first.ticketId,
      message: 'Resume now',
    })).rejects.toThrow(/concurrent/i)

    // Hand back Worker Two, exceed dailyTokenCap (500) via owner session/event accounting -> free lane MUST stay unstarved and windDown === false;
    // then exceed free-lane 85% windDown via real worker-free session/event accounting -> free lane rejects under windDown while owner revival still succeeds
    const secondHandle = getWorkerHandle(second.ticketId)!
    await workers.handbackTicket(secondHandle.agent, {
      reason: 'done enough',
      summary: 'handed back',
    })
    frontHandle.agent.session.append('assistant/message', {
      turn: 1,
      step: 1,
      message: {
        role: 'assistant',
        content: [{ type: 'text', text: 'exhaust daily cap on owner lane' }],
        source: { provider: 'mock', model: 'delivery-model' },
        usage: { inputTokens: 500, outputTokens: 0 },
      },
      stream: [],
    } as never, { surfaceOp: 'append' })
    const raySelf = (ctx.get('assistantPolicy' as never) as {
      raySelf?: {
        energySnapshot: () => {
          ownerTokensUsed: number
          freeAllowanceTokens: number
          freeRemainingTokens: number
          windDown: boolean
        }
      }
    } | undefined)?.raySelf
    const snapAfterOwner = raySelf?.energySnapshot()
    expect(snapAfterOwner?.ownerTokensUsed).toBeGreaterThanOrEqual(500)
    expect(snapAfterOwner?.windDown).toBe(false)
    expect(snapAfterOwner?.freeAllowanceTokens).toBe(50)
    expect(snapAfterOwner?.freeRemainingTokens).toBe(50)

    const freeWorker = await workers.dispatchTicket(frontHandle.agent, {
      title: 'Free Worker After Owner Cap',
      objective: 'Owner usage past dailyTokenCap does not starve free lane',
      lane: 'free',
      tokenBudget: 10,
    })
    expect(freeWorker.status).toBe('running')
    const freeWorkerHandle = getWorkerHandle(freeWorker.ticketId)!
    freeWorkerHandle.agent.session.append('assistant/message', {
      turn: 1,
      step: 1,
      message: {
        role: 'assistant',
        content: [{ type: 'text', text: 'cross 85% free-lane windDown' }],
        source: { provider: 'mock', model: 'delivery-model' },
        usage: { inputTokens: 43, outputTokens: 0 },
      },
      stream: [],
    } as never, { surfaceOp: 'append' })
    if (workers.getTicket(freeWorker.ticketId)?.status === 'running') {
      await workers.handbackTicket(freeWorkerHandle.agent, {
        reason: 'free lane crossed windDown',
        summary: 'handed back after free windDown',
      })
    }
    expect(raySelf?.energySnapshot().windDown).toBe(true)

    await expect(workers.dispatchTicket(frontHandle.agent, {
      title: 'Free Worker After WindDown',
      objective: 'Autonomous free exploration still stops at windDown',
      lane: 'free',
      tokenBudget: 10,
    })).rejects.toThrow(/free energy budget exhausted \(daily-energy-wind-down\)/i)
    const revived = await workers.followupTicket(frontHandle.agent, {
      ticketId: first.ticketId,
      message: 'Resume owner work past dailyTokenCap',
    })
    expect(revived.ticket.status).toBe('running')

    await service.whenIdle()
    await frontHandle.dispose()
  })

  test('rolls up worker and multi-hop descendant subagent tokens cleanly via ray_ticket_session_usage', async () => {
    const root = await mkdtemp(join(tmpdir(), 'delivery-m42-rollup-'))
    roots.push(root)
    const { ctx, service, workers, store } = await createGovernanceStack(root)
    const getWorkerHandle = (ticketId: string): AgentHandle | undefined =>
      (workers as unknown as { activeWorkers: Map<string, { handle: AgentHandle }> }).activeWorkers.get(ticketId)?.handle
    const frontBinding = store.createBinding({
      conversation: larkConv,
      principal: larkOwner,
      workspace: root,
      agentPreset: 'primary',
      sessionId: SessionId('front-rollup-session'),
      policyRef: 'owner-dm',
    })
    const frontHandle = await ctx.agents.create({
      sessionId: SessionId(frontBinding.sessionId),
      agentOptions: { provider: 'mock', model: 'delivery-model' },
      meta: { cwd: root, agentPreset: 'primary' },
    })

    const ticket = await workers.dispatchTicket(frontHandle.agent, {
      title: 'Rollup Worker',
      objective: 'Verify worker + descendant subagent usage rollup',
      tokenBudget: 10_000,
    })
    const workerHandle = getWorkerHandle(ticket.ticketId)!
    const workerSession = workerHandle.agent.session

    // Worker emits data.message.usage
    const emit = ctx.emit as (event: string, ...args: unknown[]) => void
    workerSession.append('assistant/message', {
      turn: 1,
      step: 1,
      message: {
        role: 'assistant',
        content: [{ type: 'text', text: 'worker progress' }],
        source: { provider: 'mock', model: 'delivery-model' },
        usage: { inputTokens: 100, outputTokens: 50 },
      },
      stream: [],
    } as never, { surfaceOp: 'append' })

    // Child subagent & grandchild subagent linked across session/created + subagent/start
    const childSessionId = 'subagent-child-1'
    const grandchildSessionId = 'subagent-grandchild-1'
    const childSession = {
      id: childSessionId,
      header: { origin: 'subagent', parentSession: workerSession.id, delegationDepth: 1 },
      readonlyView() { return this },
      snapshotEvents: () => [{
        seq: 1,
        type: 'assistant/message',
        data: { usage: { inputTokens: 40, outputTokens: 10 } },
      }],
    }
    const grandchildSession = {
      id: grandchildSessionId,
      header: { origin: 'subagent', delegationDepth: 2 },
      readonlyView() { return this },
      snapshotEvents: () => [{
        seq: 1,
        type: 'assistant/message',
        data: { message: { usage: { inputTokens: 20, outputTokens: 5 } } },
      }],
    }

    emit('session/created', childSession)
    emit('subagent/start', { id: grandchildSessionId, parentSessionId: childSessionId })
    emit('session/event', childSession, {
      seq: 1,
      ts: Date.now(),
      type: 'assistant/message',
      data: { usage: { inputTokens: 40, outputTokens: 10 } },
    })
    emit('session/event', grandchildSession, {
      seq: 1,
      ts: Date.now(),
      type: 'assistant/message',
      data: { message: { usage: { inputTokens: 20, outputTokens: 5 } } },
    })

    const refreshed = workers.getTicket(ticket.ticketId)!
    expect(refreshed.usedTokens).toBeGreaterThanOrEqual(225)

    // Verify per-session rows stay distinct and never overwrite worker session usage
    const db = new DatabaseSync(join(root, 'ray-home', 'state', 'tickets.sqlite'), { readOnly: true })
    try {
      const rows = db.prepare('SELECT session_id, used_tokens FROM ray_ticket_session_usage WHERE ticket_id = ? ORDER BY session_id ASC').all(ticket.ticketId) as Array<{
        session_id: string
        used_tokens: number
      }>
      expect(rows.some(r => r.session_id === ticket.sessionId && r.used_tokens >= 150)).toBe(true)
      expect(rows.some(r => r.session_id === childSessionId && r.used_tokens === 50)).toBe(true)
      expect(rows.some(r => r.session_id === grandchildSessionId && r.used_tokens === 25)).toBe(true)
    } finally {
      db.close()
    }

    await service.whenIdle()
    await frontHandle.dispose()
  })

  test('ticket_handback wakes front consciousness with open Web co-holder, dedups, and backfills + updates WorkItems & Goals mirrors', async () => {
    const root = await mkdtemp(join(tmpdir(), 'delivery-m42-handback-'))
    roots.push(root)
    const { ctx, llm, service, store, workers, sent } = await createGovernanceStack(root)
    const getWorkerHandle = (ticketId: string): AgentHandle | undefined =>
      (workers as unknown as { activeWorkers: Map<string, { handle: AgentHandle }> }).activeWorkers.get(ticketId)?.handle

    const workItemSyncs: RayWorkerTicketSnapshot[] = []
    const goalSyncs: RayWorkerTicketSnapshot[] = []
    ctx.provide('assistantWorkItems' as never, {
      syncRayWorkerTicket: (t: RayWorkerTicketSnapshot) => { workItemSyncs.push(t) },
    } as never)

    const canonSid = SessionId('canon-handback-1')
    const webAccess = service.bindNativeWebOwner(ctx, {
      principal: webPrincipal,
      workspace: root,
      preset: 'primary',
    })
    const frontHandle = await webAccess.create({
      sessionId: canonSid,
      agentOptions: { provider: 'mock', model: 'delivery-model' },
      meta: { cwd: root, agentPreset: 'primary' },
    } as never)
    const larkBinding = store.createBinding({
      conversation: larkConv,
      principal: larkOwner,
      workspace: root,
      agentPreset: 'primary',
      sessionId: canonSid,
      policyRef: 'owner-dm',
    })

    const ticket = await workers.dispatchTicket(frontHandle.agent, {
      title: 'Handback Wake Target',
      objective: 'Implement feature and hand back when decision needed',
      scopeSummary: 'src/feature.ts',
      tokenBudget: 5000,
    })

    // Initial live sync fired into assistantWorkItems
    expect(workItemSyncs.some(t => t.ticketId === ticket.ticketId && t.status === 'running')).toBe(true)

    // Inject assistantGoals AFTER dispatch -> verifies ctx.inject initial backfill
    ctx.provide('assistantGoals' as never, {
      syncRayWorkerTicket: (t: RayWorkerTicketSnapshot) => { goalSyncs.push(t) },
    } as never)
    await new Promise(resolve => setTimeout(resolve, 20))
    expect(goalSyncs.some(t => t.ticketId === ticket.ticketId)).toBe(true)

    // Hold Web co-holder open while worker hands back!
    let releaseWebTurn: (() => void) | undefined
    const webStarted = new Promise<void>(resolve => {
      llm.nextStreamGate = () => new Promise<void>(done => {
        resolve()
        releaseWebTurn = done
      })
    })
    const requestsBeforeHandback = llm.requests.length

    const activeWebHandle = await webAccess.resume({
      resumeSessionId: canonSid,
      agentOptions: { provider: 'mock', model: 'delivery-model' },
    })
    const webPromptPromise = webAccess.prompt({
      sessionId: canonSid,
      requestId: 'web-open-holder',
      text: 'keep web session open',
      content: [{ type: 'text', text: 'keep web session open' }],
    }, async () => {
      activeWebHandle.agent.followup({
        role: 'user',
        content: [{ type: 'text', text: 'keep web session open' }],
        source: { kind: 'user', rpcId: 'web-open-holder' },
      } as never)
      await activeWebHandle.agent.whenIdle()
      return { accepted: true }
    }, new AbortController().signal)
    try {
      await Promise.race([
        webStarted,
        webPromptPromise.then(() => {
          throw new Error('webAccess.prompt resolved before llm stream started')
        }),
      ])

      const workerHandle = getWorkerHandle(ticket.ticketId)!
      llm.replyPrefix = 'front-handback-summary'
      await workers.handbackTicket(workerHandle.agent, {
        reason: 'Scope clarification required for deploy flag',
        summary: 'Implemented core changes; awaiting deploy preference',
      })

      releaseWebTurn!()
      const webResult = await webPromptPromise
      expect(webResult).toEqual({ accepted: true })

      await service.whenIdle()
      await service.tick()

      // Front consciousness received a wakeup turn containing ticketId, title, handed_back, reason, summary without worker header
      const wakeupRequests = llm.requests.slice(requestsBeforeHandback).filter(reqOpt =>
        reqOpt.messages.some(m =>
          m.role === 'user'
          && Array.isArray(m.content)
          && m.content.some(b => b.type === 'text' && b.text.includes(ticket.ticketId)),
        ),
      )
      expect(wakeupRequests.length).toBeGreaterThanOrEqual(1)
      const wakeupUserText = wakeupRequests[0]!.messages
        .filter(m => m.role === 'user')
        .flatMap(m => (Array.isArray(m.content) ? m.content : []))
        .filter((b): b is { type: 'text'; text: string } => b.type === 'text')
        .map(b => b.text)
        .join('\n')
      expect(wakeupUserText).toContain(ticket.ticketId)
      expect(wakeupUserText).toContain('Handback Wake Target')
      expect(wakeupUserText).toContain('handed_back')
      expect(wakeupUserText).toContain('Scope clarification required for deploy flag')
      expect(wakeupUserText).toContain('Implemented core changes; awaiting deploy preference')
      expect(wakeupUserText).not.toContain('[Ray Persistent Worker Ticket]')

      // Handback reply settled into canonical outbox/Lark cleanly
      expect(sent.length).toBeGreaterThanOrEqual(1)
      expect(larkBinding.id).toBeTruthy()

      // Both mirrors received the handed_back update
      expect(workItemSyncs.some(t => t.ticketId === ticket.ticketId && t.status === 'handed_back')).toBe(true)
      expect(goalSyncs.some(t => t.ticketId === ticket.ticketId && t.status === 'handed_back')).toBe(true)

      // Duplicate handback wakeup trigger at same updatedAt must dedup
      const countAfterFirst = llm.requests.length
      const handedTicket = workers.getTicket(ticket.ticketId)!
      ;(service as unknown as {
        scheduleHandbackFrontWake: (t: typeof handedTicket) => void
      }).scheduleHandbackFrontWake(handedTicket)
      await service.whenIdle()
      expect(llm.requests.length).toBe(countAfterFirst)
    } finally {
      releaseWebTurn?.()
      await webPromptPromise.catch(() => {})
      await activeWebHandle.dispose()
      await frontHandle.dispose()
    }
  })

  test('BUG-1: preserves isOwnerSessionAgent, ownsWorkerSessionAgent, and convergeOwnerSessions across cold sessions.flush + agents.resume (delegationDepth: 0)', async () => {
    const root = await mkdtemp(join(tmpdir(), 'delivery-m42-bug1-'))
    roots.push(root)
    const stack1 = await createGovernanceStack(root)

    const frontBinding = stack1.store.createBinding({
      conversation: larkConv,
      principal: larkOwner,
      workspace: root,
      agentPreset: 'primary',
      sessionId: SessionId('front-bug1-cold'),
      policyRef: 'owner-dm',
    })
    const frontHandle1 = await stack1.ctx.agents.create({
      sessionId: SessionId(frontBinding.sessionId),
      agentOptions: { provider: 'mock', model: 'delivery-model' },
      meta: { cwd: root, agentPreset: 'primary' },
    })
    frontHandle1.agent.followup(createUserMessage({
      content: [{ type: 'text', text: 'persisted root turn' }],
      source: { kind: 'user', rpcId: 'ev-bug1-1' },
    }))
    await frontHandle1.agent.whenIdle()
    await stack1.ctx.sessions.flush(frontHandle1.agent.session)

    const ticket = await stack1.workers.dispatchTicket(frontHandle1.agent, {
      title: 'Cold Resumed Worker',
      objective: 'Verify resumed worker ownsWorkerSessionAgent',
      tokenBudget: 2_000,
    })
    const workerHandle1 = (stack1.workers as unknown as {
      activeWorkers: Map<string, { handle: AgentHandle }>
    }).activeWorkers.get(ticket.ticketId)!.handle
    await stack1.ctx.sessions.flush(workerHandle1.agent.session)
    await frontHandle1.dispose()
    await stack1.ctx.fiber.restart()
    contexts.splice(contexts.indexOf(stack1.ctx), 1)

    // Cold-restart in a brand-new Context pointing at the same root/DBs
    const stack2 = await createGovernanceStack(root)
    const importedCalls: Array<{ sessionId: string; delegationDepth?: number }> = []
    stack2.ctx.provide('personalMemory' as never, {
      importEpisodicSessionEvents: (input: { sessionId: string; delegationDepth?: number }) => {
        importedCalls.push({
          sessionId: input.sessionId,
          ...(input.delegationDepth === undefined ? {} : { delegationDepth: input.delegationDepth }),
        })
        return { importedTurns: 1, episodeIds: ['ep-1'] }
      },
    } as never)

    const resumedFront = await stack2.ctx.agents.resume({
      resumeSessionId: SessionId(frontBinding.sessionId),
      agentOptions: { provider: 'mock', model: 'delivery-model' },
    })
    const resumedWorker = await stack2.ctx.agents.resume({
      resumeSessionId: SessionId(ticket.sessionId),
      agentOptions: { provider: 'mock', model: 'delivery-model' },
    })
    expect(resumedFront.agent.session.header.delegationDepth).toBe(0)
    expect(resumedWorker.agent.session.header.delegationDepth).toBe(0)
    expect(stack2.service.isOwnerSessionAgent(resumedFront.agent)).toBe(true)
    expect(stack2.service.ownsWorkerSessionAgent(resumedWorker.agent)).toBe(true)
    expect(stack2.ctx.assistantPolicy.raySelf!.isRayOwnedSession(resumedFront.agent)).toBe(true)

    await stack2.service.convergeOwnerSessions({ workspace: root, agentPreset: 'primary' })
    expect(importedCalls.some(c => c.sessionId === frontBinding.sessionId && c.delegationDepth === 0)).toBe(true)

    await resumedWorker.dispose()
    await resumedFront.dispose()
  })

  test('BUG-3: enforces maxConcurrentWorkers atomically across concurrent dispatchTicket, concurrent cold followupTicket, resume failure rollback, and two OS processes', async () => {
    const root = await mkdtemp(join(tmpdir(), 'delivery-m42-bug3-'))
    roots.push(root)

    // Pre-seed kernel with maxConcurrentWorkers = 1
    const rayHome = join(root, 'ray-home')
    const seedCtx = new Context()
    seedCtx.baseUrl = pathToFileURL(`${root}/`).href
    await seedCtx.plugin(AssistantPolicyService, {
      databasePath: join(root, 'policy.sqlite'),
      rayHome,
      toolDefaultEffect: 'allow',
      proposalMaintenanceIntervalMs: 0,
    })
    await seedCtx.assistantPolicy.raySelf!.whenReady()
    const kernelPath = join(rayHome, 'kernel', 'kernel.json')
    const kernel = JSON.parse(await readFile(kernelPath, 'utf8')) as {
      energy: { maxConcurrentWorkers: number }
    }
    kernel.energy.maxConcurrentWorkers = 1
    await writeFile(kernelPath, `${JSON.stringify(kernel, null, 2)}\n`, 'utf8')
    await seedCtx.fiber.dispose()

    const { ctx, service, workers, store } = await createGovernanceStack(root)
    const getWorkerHandle = (ticketId: string): AgentHandle | undefined =>
      (workers as unknown as { activeWorkers: Map<string, { handle: AgentHandle }> }).activeWorkers.get(ticketId)?.handle
    const frontBinding = store.createBinding({
      conversation: larkConv,
      principal: larkOwner,
      workspace: root,
      agentPreset: 'primary',
      sessionId: SessionId('front-bug3-race'),
      policyRef: 'owner-dm',
    })
    const frontHandle = await ctx.agents.create({
      sessionId: SessionId(frontBinding.sessionId),
      agentOptions: { provider: 'mock', model: 'delivery-model' },
      meta: { cwd: root, agentPreset: 'primary' },
    })

    // 1. 3 concurrent dispatchTicket calls at cap = 1 -> strictly 1 fulfilled
    const dispatchResults = await Promise.allSettled([
      workers.dispatchTicket(frontHandle.agent, { title: 'Race 1', objective: 'obj 1', tokenBudget: 100 }),
      workers.dispatchTicket(frontHandle.agent, { title: 'Race 2', objective: 'obj 2', tokenBudget: 100 }),
      workers.dispatchTicket(frontHandle.agent, { title: 'Race 3', objective: 'obj 3', tokenBudget: 100 }),
    ])
    const fulfilledDispatches = dispatchResults.filter((r): r is PromiseFulfilledResult<RayWorkerTicketSnapshot> => r.status === 'fulfilled')
    expect(fulfilledDispatches).toHaveLength(3)
    const runningDispatches = fulfilledDispatches.filter(r => r.value.status === 'running')
    const queuedDispatches = fulfilledDispatches.filter(r => r.value.status === 'queued')
    expect(runningDispatches).toHaveLength(1)
    expect(queuedDispatches).toHaveLength(2)
    expect(workers.listTickets({ status: 'running' })).toHaveLength(1)
    for (const q of queuedDispatches) {
      await workers.cancelTicket(frontHandle.agent, { ticketId: q.value.ticketId, reason: 'cleanup queued race item' })
    }

    const winner1 = fulfilledDispatches[0]!.value
    await workers.handbackTicket(getWorkerHandle(winner1.ticketId)!.agent, { reason: 'pause 1', summary: 'done 1' })

    // Create and hand back a second ticket
    const second = await workers.dispatchTicket(frontHandle.agent, { title: 'Cold 2', objective: 'obj cold 2', tokenBudget: 100 })
    await workers.handbackTicket(getWorkerHandle(second.ticketId)!.agent, { reason: 'pause 2', summary: 'done 2' })

    // Clear activeWorkers to force cold agents.resume path in followupTicket
    const activeMap = (workers as unknown as { activeWorkers: Map<string, { handle: AgentHandle; cleanup: () => void }> }).activeWorkers
    for (const entry of activeMap.values()) {
      entry.cleanup()
      await entry.handle.dispose()
    }
    activeMap.clear()

    // 2. Two concurrent cold followupTicket revivals on different tickets at cap = 1 -> strictly 1 fulfilled
    const reviveResults = await Promise.allSettled([
      workers.followupTicket(frontHandle.agent, { ticketId: winner1.ticketId, message: 'revive A' }),
      workers.followupTicket(frontHandle.agent, { ticketId: second.ticketId, message: 'revive B' }),
    ])
    const fulfilledRevivals = reviveResults.filter(r => r.status === 'fulfilled')
    expect(fulfilledRevivals).toHaveLength(1)
    expect(workers.listTickets({ status: 'running' })).toHaveLength(1)

    // Hand back whichever succeeded so cap opens again
    const runningNow = workers.listTickets({ status: 'running' })[0]!
    await workers.handbackTicket(getWorkerHandle(runningNow.ticketId)!.agent, { reason: 'pause 3', summary: 'done 3' })
    for (const entry of activeMap.values()) {
      entry.cleanup()
      await entry.handle.dispose()
    }
    activeMap.clear()

    // 3. Concurrent followupTicket on the SAME cold ticket deduplicates revival (1 resume) and delivers both
    const origResume = ctx.agents.resume.bind(ctx.agents)
    let resumeCount = 0
    const resumeSpy = vi.spyOn(ctx.agents, 'resume').mockImplementation(async opts => {
      resumeCount += 1
      await new Promise(r => setTimeout(r, 20))
      return origResume(opts)
    })
    const sameTicketFollowups = await Promise.all([
      workers.followupTicket(frontHandle.agent, { ticketId: winner1.ticketId, message: 'same 1' }),
      workers.followupTicket(frontHandle.agent, { ticketId: winner1.ticketId, message: 'same 2' }),
    ])
    expect(sameTicketFollowups).toHaveLength(2)
    expect(resumeCount).toBe(1)
    resumeSpy.mockRestore()

    // 4. Failed agents.resume rolls back status so concurrency slot is NOT leaked
    await workers.handbackTicket(getWorkerHandle(winner1.ticketId)!.agent, { reason: 'pause 4', summary: 'done 4' })
    for (const entry of activeMap.values()) {
      entry.cleanup()
      await entry.handle.dispose()
    }
    activeMap.clear()

    const failSpy = vi.spyOn(ctx.agents, 'resume').mockRejectedValueOnce(new Error('synthetic-resume-failure'))
    await expect(workers.followupTicket(frontHandle.agent, {
      ticketId: winner1.ticketId,
      message: 'should fail and rollback',
    })).rejects.toThrow(/synthetic-resume-failure/)
    failSpy.mockRestore()
    expect(workers.getTicket(winner1.ticketId)!.status).toBe('handed_back')
    expect(workers.listTickets({ status: 'running' })).toHaveLength(0)

    // Slot is free: a subsequent dispatchTicket succeeds
    const afterRollback = await workers.dispatchTicket(frontHandle.agent, { title: 'After Rollback', objective: 'slot free', tokenBudget: 100 })
    expect(afterRollback.status).toBe('running')
    await workers.handbackTicket(getWorkerHandle(afterRollback.ticketId)!.agent, { reason: 'done', summary: 'ok' })

    // 5. Multi-process SQLite BEGIN IMMEDIATE concurrency across two real Node child processes
    const req = createRequire(import.meta.url)
    const runtimeLibUrl = new URL('../lib/ray-worker-runtime.js', import.meta.url).href
    const sessionPkgUrl = pathToFileURL(req.resolve('@deepseek-ai/dsh-session')).href
    const childScriptPath = join(root, 'multiprocess-worker-probe.mjs')
    await writeFile(childScriptPath, `
import { RayWorkerTicketRuntime } from ${JSON.stringify(runtimeLibUrl)};
import { SessionId } from ${JSON.stringify(sessionPkgUrl)};
const [rayHome, workspace, bindingId, sessionId, startAtStr] = process.argv.slice(2);
const fakeAgent = { id: sessionId, session: { id: SessionId(sessionId), header: { origin: 'interactive', delegationDepth: 0 }, snapshotEvents: () => [] } };
const rt = new RayWorkerTicketRuntime({
  rayHome,
  policy: { bindInitiator: () => () => {} },
  deliveryStore: {
    getBindingBySession: () => ({
      id: bindingId,
      status: 'active',
      workspace,
      agentPreset: 'primary',
      principal: { channel: 'lark', account: 'bot-1', tenant: 't1', user: 'ou_owner' },
      conversation: { channel: 'lark', account: 'bot-1', tenant: 't1', kind: 'dm', chat: 'oc_owner' },
    }),
  },
  defaultWorkspace: workspace,
  defaultAgentPreset: 'primary',
  defaultProvider: 'mock',
  defaultModel: 'delivery-model',
  maxOutputTokens: 1024,
  getAgentPresets: () => undefined,
  getModelSelection: () => undefined,
  isOwnerSessionAgent: () => true,
  getRaySelf: () => ({
    energySnapshot: () => ({ maxConcurrentWorkers: 1 }),
    checkOwnerEnergyBudget: () => ({ allowed: true, reason: 'owner-priority', lane: 'owner', windDown: false, freeRemainingTokens: 100, remainingDailyTokens: 100 }),
  }),
  publishNarration: () => true,
});
rt.attachRuntime({
  get: (key) => {
    if (key === 'agents') {
      return {
        create: async () => {
          await new Promise(r => setTimeout(r, 80));
          return { agent: { session: { id: SessionId('w'), snapshotEvents: () => [] }, followup: () => {}, status: 'idle', inbox: { nextTurn: [], nextStep: [] } }, dispose: async () => {} };
        },
      };
    }
    if (key === 'sessions') return { flush: async () => true };
    return undefined;
  },
  on: () => () => {},
});
const waitMs = Math.max(0, Number(startAtStr) - Date.now());
if (waitMs > 0) await new Promise(r => setTimeout(r, waitMs));
try {
  const t = await rt.dispatchTicket(fakeAgent, { title: 'MP', objective: 'multiprocess race', tokenBudget: 50 });
  console.log(JSON.stringify({ ok: true, ticketId: t.ticketId, status: t.status }));
} catch (err) {
  console.log(JSON.stringify({ ok: false, error: err instanceof Error ? err.message : String(err) }));
} finally {
  await rt.dispose();
}
`, 'utf8')

    const execFileAsync = promisify(execFile)
    const startAt = Date.now() + 250
    const [p1, p2] = await Promise.all([
      execFileAsync(process.execPath, [childScriptPath, rayHome, root, frontBinding.id, frontBinding.sessionId, String(startAt)]),
      execFileAsync(process.execPath, [childScriptPath, rayHome, root, frontBinding.id, frontBinding.sessionId, String(startAt)]),
    ])
    const res1 = JSON.parse(p1.stdout.trim()) as { ok: boolean; status?: string; error?: string }
    const res2 = JSON.parse(p2.stdout.trim()) as { ok: boolean; status?: string; error?: string }
    const mpSucceeded = [res1, res2].filter(r => r.ok)
    expect(mpSucceeded).toHaveLength(2)
    expect(mpSucceeded.filter(r => r.status === 'running')).toHaveLength(1)
    expect(mpSucceeded.filter(r => r.status === 'queued')).toHaveLength(1)

    await service.whenIdle()
    await frontHandle.dispose()
  })

  test('BUG-4: dispatchTicket({ lane: "free" }) migrates legacy DB, bills worker + subagent + revived runs to freeTokensUsed, preserves handback, and isolates from owner surface', async () => {
    const root = await mkdtemp(join(tmpdir(), 'delivery-m42-bug4-'))
    roots.push(root)
    const rayHome = join(root, 'ray-home')

    // Pre-create legacy tickets.sqlite WITHOUT lane, handback_count, revision columns
    const stateDir = join(rayHome, 'state')
    await import('node:fs/promises').then(fs => fs.mkdir(stateDir, { recursive: true }))
    const legacyDb = new DatabaseSync(join(stateDir, 'tickets.sqlite'))
    legacyDb.exec(`
      CREATE TABLE ray_tickets (
        ticket_id TEXT PRIMARY KEY,
        session_id TEXT NOT NULL UNIQUE,
        title TEXT NOT NULL,
        objective TEXT NOT NULL,
        scope_summary TEXT NOT NULL,
        status TEXT NOT NULL,
        source_binding_id TEXT,
        source_channel TEXT,
        source_account TEXT,
        source_chat TEXT,
        principal_id TEXT NOT NULL,
        workspace TEXT NOT NULL,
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
        created_at INTEGER NOT NULL,
        updated_at INTEGER NOT NULL,
        completed_at INTEGER
      );
      INSERT INTO ray_tickets (
        ticket_id, session_id, title, objective, scope_summary, status,
        principal_id, workspace, agent_preset, provider, model, created_at, updated_at
      ) VALUES ('tkt_legacy_1', 'ray_worker_legacy_1', 'Legacy', 'Migrate', 'db', 'completed', 'owner:1', '/tmp', 'primary', 'mock', 'delivery-model', 1000, 1000);
    `)
    legacyDb.close()

    const { ctx, service, workers, store } = await createGovernanceStack(root)
    const legacyTicket = workers.getTicket('tkt_legacy_1')!
    expect(legacyTicket.lane).toBe('owner')
    expect(legacyTicket.handbackCount).toBe(0)
    expect(legacyTicket.revision).toBe(1)

    const frontBinding = store.createBinding({
      conversation: larkConv,
      principal: larkOwner,
      workspace: root,
      agentPreset: 'primary',
      sessionId: SessionId('front-bug4-free'),
      policyRef: 'owner-dm',
    })
    const frontHandle = await ctx.agents.create({
      sessionId: SessionId(frontBinding.sessionId),
      agentOptions: { provider: 'mock', model: 'delivery-model' },
      meta: { cwd: root, agentPreset: 'primary' },
    })

    const freeTicket = await workers.dispatchTicket(frontHandle.agent, {
      title: 'Free Lane Worker',
      objective: 'Run on free energy lane',
      lane: 'free',
      tokenBudget: 500,
    })
    expect(freeTicket.lane).toBe('free')
    const workerHandle = (workers as unknown as {
      activeWorkers: Map<string, { handle: AgentHandle }>
    }).activeWorkers.get(freeTicket.ticketId)!.handle
    expect(service.ownsWorkerSessionAgent(workerHandle.agent)).toBe(true)
    expect(ctx.assistantPolicy.raySelf!.getSessionRole(freeTicket.sessionId)).toBe('worker-free')
    expect(ctx.assistantPolicy.raySelf!.isRayOwnedSession(workerHandle.agent)).toBe(false)

    // Worker + child subagent events bill to freeTokensUsed (ownerTokensUsed stays 0)
    const emit = ctx.emit as (ev: string, ...args: unknown[]) => void
    workerHandle.agent.session.append('assistant/message', {
      turn: 1,
      step: 1,
      message: {
        role: 'assistant',
        content: [{ type: 'text', text: 'free worker msg' }],
        source: { provider: 'mock', model: 'delivery-model' },
        usage: { inputTokens: 30, outputTokens: 20 },
      },
      stream: [],
    } as never, { surfaceOp: 'append' })

    const freeChild = {
      id: 'free-worker-sub-1',
      header: { origin: 'subagent', parentSession: freeTicket.sessionId, delegationDepth: 1 },
      readonlyView() { return this },
      snapshotEvents: () => [{ seq: 1, type: 'assistant/message', data: { usage: { inputTokens: 15, outputTokens: 5 } } }],
    }
    emit('session/created', freeChild)
    emit('session/event', freeChild, {
      seq: 1,
      ts: Date.now(),
      type: 'assistant/message',
      data: { usage: { inputTokens: 15, outputTokens: 5 } },
    })

    const snap = ctx.assistantPolicy.raySelf!.energySnapshot()
    expect(snap.freeTokensUsed).toBeGreaterThanOrEqual(70)
    expect(snap.ownerTokensUsed).toBe(0)

    await workers.handbackTicket(workerHandle.agent, {
      reason: 'free lane check',
      summary: 'handed back on free lane',
    })
    await service.whenIdle()
    await frontHandle.dispose()
  })

  test('BUG-4-POST-RESTART: hydrates persisted worker sessionRoles on cold restart and keeps settled lane: free workers billed to freeTokensUsed and isolated from owner surfaces', async () => {
    const root = await mkdtemp(join(tmpdir(), 'delivery-m42-bug4-restart-'))
    roots.push(root)
    const stack1 = await createGovernanceStack(root)
    const frontBinding = stack1.store.createBinding({
      conversation: larkConv,
      principal: larkOwner,
      workspace: root,
      agentPreset: 'primary',
      sessionId: SessionId('front-bug4-restart'),
      policyRef: 'owner-dm',
    })
    const frontHandle = await stack1.ctx.agents.create({
      sessionId: SessionId(frontBinding.sessionId),
      agentOptions: { provider: 'mock', model: 'delivery-model' },
      meta: { cwd: root, agentPreset: 'primary' },
    })

    const freeHbTicket = await stack1.workers.dispatchTicket(frontHandle.agent, {
      title: 'Free Lane Handback Worker',
      objective: 'Run and handback on free lane before restart',
      lane: 'free',
      tokenBudget: 500,
    })
    const hbHandle = (stack1.workers as unknown as {
      activeWorkers: Map<string, { handle: AgentHandle }>
    }).activeWorkers.get(freeHbTicket.ticketId)!.handle
    await hbHandle.agent.whenIdle()
    await stack1.workers.handbackTicket(hbHandle.agent, {
      reason: 'post-restart free hb check',
      summary: 'handed back before restart',
    })
    await stack1.service.whenIdle()

    const freeDoneTicket = await stack1.workers.dispatchTicket(frontHandle.agent, {
      title: 'Free Lane Completed Worker',
      objective: 'Run and complete on free lane before restart',
      lane: 'free',
      tokenBudget: 500,
    })
    const doneHandle = (stack1.workers as unknown as {
      activeWorkers: Map<string, { handle: AgentHandle }>
    }).activeWorkers.get(freeDoneTicket.ticketId)!.handle
    await doneHandle.agent.whenIdle()

    await stack1.ctx.sessions.flush(hbHandle.agent.session)
    await stack1.ctx.sessions.flush(doneHandle.agent.session)
    await frontHandle.dispose()
    await stack1.ctx.fiber.restart()
    contexts.splice(contexts.indexOf(stack1.ctx), 1)

    // Cold-restart in a fresh Context and resume BOTH settled lane:'free' workers directly (WITHOUT followupTicket)
    const stack2 = await createGovernanceStack(root)
    expect(stack2.ctx.assistantPolicy.raySelf!.getSessionRole(freeHbTicket.sessionId)).toBe('worker-free')
    expect(stack2.ctx.assistantPolicy.raySelf!.getSessionRole(freeDoneTicket.sessionId)).toBe('worker-free')
    expect(stack2.workers.getTicketBySession(freeHbTicket.sessionId)?.lane).toBe('free')
    expect(stack2.workers.getTicketBySession(freeDoneTicket.sessionId)?.lane).toBe('free')
    expect(stack2.workers.ownsOwnerWorkerSession(freeHbTicket.sessionId)).toBe(false)
    expect(stack2.workers.ownsOwnerWorkerSession(freeDoneTicket.sessionId)).toBe(false)

    const resumedHb = await stack2.ctx.agents.resume({
      resumeSessionId: SessionId(freeHbTicket.sessionId),
      agentOptions: { provider: 'mock', model: 'delivery-model' },
    })
    const resumedDone = await stack2.ctx.agents.resume({
      resumeSessionId: SessionId(freeDoneTicket.sessionId),
      agentOptions: { provider: 'mock', model: 'delivery-model' },
    })
    try {
      expect(stack2.service.ownsWorkerSessionAgent(resumedHb.agent)).toBe(true)
      expect(stack2.service.ownsWorkerSessionAgent(resumedDone.agent)).toBe(true)
      expect(stack2.service.isOwnerSessionAgent(resumedHb.agent)).toBe(false)
      expect(stack2.service.isOwnerSessionAgent(resumedDone.agent)).toBe(false)
      expect(stack2.ctx.assistantPolicy.raySelf!.isRayOwnedSession(resumedHb.agent)).toBe(false)
      expect(stack2.ctx.assistantPolicy.raySelf!.isRayOwnedSession(resumedDone.agent)).toBe(false)

      // convergeOwnerSessions must skip both settled free workers
      const convergedImports: string[] = []
      stack2.ctx.provide('personalMemory' as never, {
        importEpisodicSessionEvents: (input: { sessionId: string }) => {
          convergedImports.push(input.sessionId)
          return { importedTurns: 1, episodeIds: ['ep-unexpected'] }
        },
      } as never)
      await stack2.service.convergeOwnerSessions({
        workspace: root,
        agentPreset: 'primary',
        extraSessionIds: [freeHbTicket.sessionId, freeDoneTicket.sessionId],
      })
      expect(convergedImports).not.toContain(freeHbTicket.sessionId)
      expect(convergedImports).not.toContain(freeDoneTicket.sessionId)

      // Real turns on resumed settled lane:'free' workers (without followupTicket) bill freeTokensUsed (ownerTokensUsed unchanged)
      const beforeSnap = stack2.ctx.assistantPolicy.raySelf!.energySnapshot()
      resumedHb.agent.followup(createUserMessage({
        content: [{ type: 'text', text: 'post-restart direct resume hb turn' }],
        source: { kind: 'user', rpcId: 'ev-post-free-hb' },
      }))
      resumedDone.agent.followup(createUserMessage({
        content: [{ type: 'text', text: 'post-restart direct resume done turn' }],
        source: { kind: 'user', rpcId: 'ev-post-free-done' },
      }))
      await resumedHb.agent.whenIdle()
      await resumedDone.agent.whenIdle()
      const afterSnap = stack2.ctx.assistantPolicy.raySelf!.energySnapshot()
      expect(afterSnap.freeTokensUsed - beforeSnap.freeTokensUsed).toBe(30)
      expect(afterSnap.ownerTokensUsed).toBe(beforeSnap.ownerTokensUsed)
    } finally {
      await resumedHb.dispose()
      await resumedDone.dispose()
    }
  })

  test('BUG-5, BUG-6 & >100 backfill: NativeWebOwner.#drain race, transient retry + denied termination, same-ms handback dedup, and >100 paginated backfill', async () => {
    const root = await mkdtemp(join(tmpdir(), 'delivery-m42-bug5-bug6-'))
    roots.push(root)
    const { ctx, llm, service, store, workers, sent } = await createGovernanceStack(root)
    const getWorkerHandle = (ticketId: string): AgentHandle | undefined =>
      (workers as unknown as { activeWorkers: Map<string, { handle: AgentHandle }> }).activeWorkers.get(ticketId)?.handle

    const canonSid = SessionId('canon-bug5-1')
    const webAccess = service.bindNativeWebOwner(ctx, {
      principal: webPrincipal,
      workspace: root,
      preset: 'primary',
    })
    const frontHandle = await webAccess.create({
      sessionId: canonSid,
      agentOptions: { provider: 'mock', model: 'delivery-model' },
      meta: { cwd: root, agentPreset: 'primary' },
    } as never)
    store.createBinding({
      conversation: larkConv,
      principal: larkOwner,
      workspace: root,
      agentPreset: 'primary',
      sessionId: canonSid,
      policyRef: 'owner-dm',
    })

    // BUG-5: handbackTicket immediately followed by activeFrontHandle.dispose() (NativeWebOwner.#drain)
    const ticket = await workers.dispatchTicket(frontHandle.agent, {
      title: 'Drain Race Worker',
      objective: 'Hand back while Web handle disposes immediately',
      tokenBudget: 5000,
    })
    await frontHandle.dispose()
    const activeFrontHandle = await webAccess.resume({
      resumeSessionId: canonSid,
      agentOptions: { provider: 'mock', model: 'delivery-model' },
    })
    const workerHandle = getWorkerHandle(ticket.ticketId)!
    const reqsBefore = llm.requests.length
    llm.replyPrefix = 'drain-race-wake'
    await workers.handbackTicket(workerHandle.agent, {
      reason: 'immediate-drain-test',
      summary: 'testing Web drain vs wakeup race',
    })
    await activeFrontHandle.dispose()
    await service.whenIdle()

    // Verify front woke cleanly and delivery_session_leases settled to 'released' (not stuck in 'unknown')
    const wakeReqs = llm.requests.slice(reqsBefore).filter(r =>
      r.messages.some(m => m.role === 'user' && Array.isArray(m.content) && m.content.some(b => b.type === 'text' && b.text.includes('immediate-drain-test'))),
    )
    expect(wakeReqs.length).toBeGreaterThanOrEqual(1)
    const delDb = new DatabaseSync(join(root, 'delivery.sqlite'), { readOnly: true })
    try {
      const leaseRows = delDb.prepare('SELECT state FROM delivery_session_leases WHERE session_id = ?').all(canonSid) as Array<{ state: string }>
      expect(leaseRows.some(r => r.state === 'unknown')).toBe(false)
      expect(leaseRows.some(r => r.state === 'released')).toBe(true)
    } finally {
      delDb.close()
    }

    // BUG-6: Same-millisecond handback -> followup -> handback with frozen Date.now() fires BOTH wakeups and BOTH outbox narrations
    const freshFront = await webAccess.resume({
      resumeSessionId: canonSid,
      agentOptions: { provider: 'mock', model: 'delivery-model' },
    })
    const t2 = await workers.dispatchTicket(freshFront.agent, {
      title: 'Same-MS Handback',
      objective: 'Verify monotonic handback_count & revision',
      tokenBudget: 5000,
    })
    const w2 = getWorkerHandle(t2.ticketId)!
    const frozenNow = Date.now()
    const nowSpy = vi.spyOn(Date, 'now').mockReturnValue(frozenNow)
    try {
      await workers.handbackTicket(w2.agent, {
        reason: 'same-ms-first',
        summary: 'first handback at frozen ts',
      })
      await workers.followupTicket(freshFront.agent, {
        ticketId: t2.ticketId,
        message: 'continue after first handback',
      })
      await workers.handbackTicket(w2.agent, {
        reason: 'same-ms-second',
        summary: 'second handback at exact same ms',
      })
    } finally {
      nowSpy.mockRestore()
    }
    await freshFront.dispose()
    for (let i = 0; i < 6; i += 1) {
      await service.tick()
      await service.whenIdle()
    }

    const t2After = workers.getTicket(t2.ticketId)!
    expect(t2After.handbackCount).toBe(2)
    expect(t2After.revision).toBeGreaterThanOrEqual(4)
    const seenReasons = llm.requests.flatMap(r =>
      r.messages.flatMap(m => (Array.isArray(m.content) ? m.content : [])).filter((b): b is { type: 'text'; text: string } => b.type === 'text').map(b => b.text),
    )
    expect(seenReasons.some(txt => txt.includes('same-ms-first'))).toBe(true)
    expect(seenReasons.some(txt => txt.includes('same-ms-second'))).toBe(true)
    const outboxDb = new DatabaseSync(join(root, 'delivery.sqlite'), { readOnly: true })
    try {
      const outboxRows = outboxDb.prepare('SELECT idempotency_key, status, intent_json FROM outbox_messages WHERE idempotency_key LIKE ? ORDER BY created_at ASC')
        .all(`ray-worker:${t2.ticketId}:handed_back:%`) as Array<{ idempotency_key: string; status: string; intent_json: string }>
      expect(outboxRows.some(r => r.intent_json.includes('same-ms-first'))).toBe(true)
      expect(outboxRows.some(r => r.intent_json.includes('same-ms-second'))).toBe(true)
      expect(new Set(outboxRows.map(r => r.idempotency_key)).size).toBeGreaterThanOrEqual(2)
    } finally {
      outboxDb.close()
    }
    expect(sent.filter(item => item.text.includes('same-ms-first')).length).toBeGreaterThanOrEqual(1)
    expect(sent.filter(item => item.text.includes('same-ms-second')).length).toBeGreaterThanOrEqual(1)

    // BUG-5 retry/termination check: transient 'busy' retries then succeeds; non-retryable 'denied' terminates whenIdle()
    const svcAny = service as unknown as {
      runtime?: { wakeFrontForHandback?: (...args: unknown[]) => Promise<void> }
      scheduleHandbackFrontWake: (t: RayWorkerTicketSnapshot) => void
    }
    const origWake = svcAny.runtime!.wakeFrontForHandback!.bind(svcAny.runtime)
    let failOnce = true
    const spyWake = vi.spyOn(svcAny.runtime!, 'wakeFrontForHandback').mockImplementation(async (...args: unknown[]) => {
      if (failOnce) {
        failOnce = false
        throw new SessionLeaseUnavailable('busy')
      }
      return origWake(...(args as [never, never, never]))
    })
    svcAny.scheduleHandbackFrontWake({ ...t2After, handbackCount: 99 })
    await service.whenIdle()
    expect(spyWake).toHaveBeenCalledTimes(2)
    spyWake.mockRestore()

    const spyDenied = vi.spyOn(svcAny.runtime!, 'wakeFrontForHandback').mockRejectedValue(new SessionLeaseUnavailable('denied'))
    svcAny.scheduleHandbackFrontWake({ ...t2After, handbackCount: 100 })
    await service.whenIdle()
    expect(spyDenied).toHaveBeenCalledTimes(1)
    spyDenied.mockRestore()

    // >100 Ticket Backfill via keyset-paginated iterateTickets
    const tDb = new DatabaseSync(join(root, 'ray-home', 'state', 'tickets.sqlite'))
    try {
      const stmt = tDb.prepare(`
        INSERT INTO ray_tickets (
          ticket_id, session_id, title, objective, scope_summary, status, lane,
          handback_count, revision, principal_id, workspace, agent_preset, provider, model,
          used_tokens, created_at, updated_at
        ) VALUES (?, ?, ?, ?, ?, 'completed', 'owner', 0, 1, 'owner:1', ?, 'primary', 'mock', 'delivery-model', 0, ?, ?)
      `)
      for (let i = 0; i < 150; i += 1) {
        const ts = 10_000 + Math.floor(i / 3) // include ties on updated_at to test tie-breaker!
        stmt.run(`tkt_bulk_${String(i).padStart(3, '0')}`, `ray_worker_bulk_${i}`, `Bulk ${i}`, `Obj ${i}`, 'bulk', root, ts, ts)
      }
    } finally {
      tDb.close()
    }
    const syncedBulkIds = new Set<string>()
    ctx.provide('assistantWorkItems' as never, {
      syncRayWorkerTicket: (t: RayWorkerTicketSnapshot) => { syncedBulkIds.add(t.ticketId) },
    } as never)
    await new Promise(r => setTimeout(r, 20))
    for (let i = 0; i < 150; i += 1) {
      expect(syncedBulkIds.has(`tkt_bulk_${String(i).padStart(3, '0')}`)).toBe(true)
    }
  })

  test('SM1a: dispatchTicket freezes writable roots at dispatch time and followup does not expand scope', async () => {
    const root = await mkdtemp(join(tmpdir(), 'm42-worker-freeze-'))
    roots.push(root)
    const ws1 = join(root, 'ws1')
    const ws2 = join(root, 'ws2')
    const ws3Later = join(root, 'ws3-added-later')
    await mkdir(ws1, { recursive: true })
    await mkdir(ws2, { recursive: true })
    await mkdir(ws3Later, { recursive: true })

    const { ctx, workers, store } = await createGovernanceStack(root)
    const registeredWorkspaces = [ws1, ws2]
    ctx.provide('workspaceRegistry' as never, {
      list: () => registeredWorkspaces.map((p, idx) => ({ id: `ws-${idx}`, path: p, title: p })),
    } as never)

    const frontBinding = store.createBinding({
      conversation: larkConv,
      principal: larkOwner,
      workspace: ws1,
      agentPreset: 'primary',
      sessionId: SessionId('front-freeze-session'),
      policyRef: 'owner-dm',
    })
    const frontHandle = await ctx.agents.create({
      sessionId: SessionId(frontBinding.sessionId),
      agentOptions: { provider: 'mock', model: 'delivery-model' },
      meta: { cwd: ws1, agentPreset: 'primary' },
    })

    const ticket = await workers.dispatchTicket(frontHandle.agent, {
      title: 'Frozen Scope Worker',
      objective: 'Check frozenWritableRoots snapshot at dispatch time',
    })
    expect(ticket.frozenWritableRoots).toContain(ws1)
    expect(ticket.frozenWritableRoots).toContain(ws2)
    expect(ticket.frozenWritableRoots).not.toContain(ws3Later)

    // Adding a new workspace AFTER dispatch must NOT expand the worker's frozen snapshot on follow-up
    registeredWorkspaces.push(ws3Later)
    await workers.followupTicket(frontHandle.agent, {
      ticketId: ticket.ticketId,
      message: 'follow up after workspaceRegistry added ws3',
    })
    const afterFollowup = workers.getTicketBySession(ticket.sessionId)!
    expect(afterFollowup.frozenWritableRoots).toEqual(ticket.frozenWritableRoots)
    expect(afterFollowup.frozenWritableRoots).not.toContain(ws3Later)
  })

  test('Contract 1: persistent worker binds background initiator and resolves ray-baseline:bg-agent-* under toolDefaultEffect deny + rayHome', async () => {
    const root = await mkdtemp(join(tmpdir(), 'm42-worker-bg-initiator-'))
    roots.push(root)

    const ctx = new Context()
    contexts.push(ctx)
    ctx.baseUrl = pathToFileURL(`${root}/`).href
    await ctx.plugin(Loader, { baseUrl: import.meta.url })
    await mountAgentLoopTestDependencies(ctx, { systemPrompt: { personaPrefix: '' }, tools: { mode: 'native' } })
    const llm = new ControllableGovernanceLlm()
    ctx.llm.registerAdapter(['mock'], llm)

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
      mount: async (_agentCtx: Context, id?: string) => ({ id: id ?? 'primary' }),
    } as never)
    await ctx.plugin(AgentLoop, { agents: [] })

    const rayHome = join(root, 'ray-home')
    await ctx.plugin(AssistantPolicyService, {
      databasePath: join(root, 'policy.sqlite'),
      rayHome,
      toolDefaultEffect: 'deny',
      proposalMaintenanceIntervalMs: 0,
      rules: [],
    })
    await ctx.assistantPolicy.raySelf!.whenReady()

    const larkAdapter: DeliveryAdapter = {
      channel: 'lark',
      account: 'bot-1',
      capabilities: { reconcileUnknownSend: false, receipts: [], formats: ['plain'] },
      start: async () => {},
      async send() {
        return { outcome: 'accepted', providerMessageId: 'om_bg_1' }
      },
    }
    await ctx.plugin(AssistantDeliveryService, {
      databasePath: join(root, 'delivery.sqlite'),
      spoolPath: join(root, 'spool'),
      schedulerEnabled: false,
      defaultWorkspace: root,
      defaultAgentPreset: 'primary',
      agentProvider: 'mock',
      agentModel: 'delivery-model',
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
      sessionId: SessionId('front-bg-initiator-session'),
      policyRef: 'owner-dm',
    })
    const frontHandle = await ctx.agents.create({
      sessionId: SessionId(frontBinding.sessionId),
      agentOptions: { provider: 'mock', model: 'delivery-model' },
      meta: { cwd: root, agentPreset: 'primary' },
    })

    const ticket = await workers.dispatchTicket(frontHandle.agent, {
      title: 'Background Initiator Check',
      objective: 'Verify worker binds background initiator',
    })
    const workerHandle = (workers as unknown as { activeWorkers: Map<string, { handle: AgentHandle }> }).activeWorkers.get(ticket.ticketId)!.handle
    const workerAgent = workerHandle.agent

    const toolsDecision = ctx.assistantPolicy.authorizeAgent(workerAgent, 'execute', { kind: 'tool', id: 'read' })
    expect(toolsDecision.effect).toBe('allow')
    expect(toolsDecision.ruleId).toBe('ray-baseline:bg-agent-tools')

    const memoryDecision = ctx.assistantPolicy.authorizeAgent(workerAgent, 'write', { kind: 'memory', id: 'private' })
    expect(memoryDecision.effect).toBe('allow')
    expect(memoryDecision.ruleId).toBe('ray-baseline:bg-agent-memory')

    await workerHandle.agent.whenIdle()
    await service.whenIdle()
    await frontHandle.dispose()
  })
})
