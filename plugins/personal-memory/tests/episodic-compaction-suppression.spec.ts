import { createInboxStub, MemorySessionDataService } from '@deepseek-ai/dsh-agent-loop-testkit'
import { Context, Service } from '@deepseek-ai/cordis'
import type { Agent } from '@deepseek-ai/dsh-agent'
import { AttachmentId } from '@deepseek-ai/dsh-attachment'
import {
  CONTEXT_WINDOW_EXCEEDED_CODE,
  ToolCallId,
  createAssistantMessage,
  createSystemMessage,
  createToolResultMessage,
  createUserMessage,
} from '@deepseek-ai/dsh-llm'
import { SessionId, SessionLogOffset, SESSION_FORMAT_VERSION, type SessionSeq } from '@deepseek-ai/dsh-session'
import SessionProjections from '@deepseek-ai/dsh-session-projection'
import { Session } from '@deepseek-ai/dsh-session-store'
import SystemPrompt from '@deepseek-ai/dsh-system-prompt'
import TokenMeter from '@deepseek-ai/dsh-token-meter'
import Tools from '@deepseek-ai/dsh-tools'
import * as NativeToolRegistry from '@deepseek-ai/dsh-tool-registry-native'
import { AssistantPolicyService } from '@dsh-ray/assistant-policy'
import { mkdtemp, rm } from 'node:fs/promises'
import { tmpdir } from 'node:os'
import { join } from 'node:path'
import { afterEach, describe, expect, test } from 'vitest'
import { PersonalMemoryService } from '../src/service.ts'

const roots: string[] = []
const contexts: Context[] = []

afterEach(async () => {
  await Promise.all(contexts.splice(0).map(ctx => ctx.fiber.dispose()))
  await Promise.all(roots.splice(0).map(root => rm(root, { recursive: true, force: true })))
})

function makeAgent(
  id: string,
  workspace: string,
  meta: Readonly<{ origin?: 'subagent'; delegationDepth?: number }> = {},
  model: { provider: string; model: string } = { provider: 'mock', model: 'ray-fast' },
) {
  const sid = SessionId(id)
  const session = Session.fromData(new MemorySessionDataService(new Context()).replayDecodedLog({
    header: {
      version: SESSION_FORMAT_VERSION,
      id: sid,
      createdAt: 1,
      isSeeded: false,
      cwd: workspace,
      agentPreset: 'standard',
      ...meta,
    },
    events: [],
    inheritedEventCount: SessionLogOffset(0),
    eventState: 'detached',
  }), { mode: 'create' })
  const agent: Agent = {
    id: sid,
    options: { provider: model.provider, model: model.model },
    session,
    inbox: createInboxStub(),
    ctx: new Context(),
    status: 'idle',
    model: { current: () => model, select: () => {} },
    cancel() {},
    whenIdle: async () => {},
    runMaintenance: task => task(new AbortController().signal),
    send() {},
    followup() {},
    steer() {},
    inject() {},
  }
  return { session, agent }
}

function appendTurn(session: Session, turn: number, userText: string, assistantText: string): void {
  const s = session as unknown as { append(type: string, data: unknown, opts?: unknown): void }
  s.append('turn/start', { turn })
  s.append('user/message', createUserMessage({
    content: [{ type: 'text', text: userText }],
    source: { kind: 'user' },
  }), { surfaceOp: 'append' })
  s.append('assistant/message', {
    turn,
    step: 1,
    attemptId: `att-${turn}`,
    revision: 1,
    message: createAssistantMessage({
      content: assistantText === '' ? [] : [{ type: 'text', text: assistantText }],
      source: { provider: 'mock', model: 'ray-fast' },
    }),
  }, { surfaceOp: 'append' })
  s.append('turn/end', { turn, reason: { kind: 'completed' } })
}

class MockCompactionService extends Service {
  readonly config = {
    thresholdRatio: 0.5,
    headroomTokens: 256,
    maxTokens: 256,
    maxOverflowRetries: 1,
    auto: true,
    modelPolicies: [] as const,
  }
  readonly calls: string[] = []

  constructor(ctx: Context) {
    super(ctx, 'compaction' as never)
  }

  async compactIfNeeded(agent: Agent, trigger: 'pressure' | 'context-overflow', _signal: AbortSignal) {
    this.calls.push(`compactIfNeeded:${String(agent.session.id)}:${trigger}`)
    return { marker: 'original-compaction' }
  }

  async compactPressure(agent: Agent, _header: unknown, _signal: AbortSignal, _req: boolean) {
    this.calls.push(`compactPressure:${String(agent.session.id)}`)
    return { marker: 'original-pressure' }
  }

  async compactRegion(_start: SessionSeq, _end: SessionSeq, agent: Agent, _signal?: AbortSignal) {
    this.calls.push(`compactRegion:${String(agent.session.id)}`)
    return { marker: 'original-region' }
  }

  async compactNow(agent: Agent, _signal: AbortSignal) {
    this.calls.push(`compactNow:${String(agent.session.id)}`)
    return { marker: 'original-now' }
  }

  async summarize(_input: unknown, agent: Agent, _signal?: AbortSignal) {
    this.calls.push(`summarize:${String(agent.session.id)}`)
    return { summary: 'original-summary' }
  }
}

function provideTokenMeterAndLlm(ctx: Context, windows: Record<string, number>): void {
  const estimateMessage = (msg: { content?: readonly { text?: string }[] }): number => {
    const chars = (msg.content ?? []).reduce((sum, b) => sum + (typeof b.text === 'string' ? b.text.length : 0), 0)
    return Math.max(1, Math.ceil(chars / 2))
  }
  ctx.provide('tokenMeter' as never, {
    estimateMessage,
    measure(session: Session) {
      let total = 0
      for (const seq of session.surface.nodes) {
        const ev = session.eventAt(seq)
        if (!ev) continue
        const derived = session.deriveEventMessage(ev)
        if (derived === null) continue
        total += estimateMessage(derived as { content?: readonly { text?: string }[] })
      }
      return { totalTokens: total, surfaceTokens: total, nodes: [] }
    },
  } as never)

  ctx.provide('llm' as never, {
    async resolveModelInfo(provider: string, model: string) {
      const cw = windows[`${provider}/${model}`] ?? 4096
      return { context: { contextWindow: cw }, defaultMaxTokens: 256 }
    },
  } as never)
}

describe('RayEpisodicRuntime Feature 17 compaction suppression & coordination', () => {
  test('coordinates ctx.compaction in both mount orders, suppresses owner, preserves subagent/worker-free/reflection, and restores on dispose', async () => {
    for (const mountOrder of ['pm-first', 'comp-first'] as const) {
      const root = await mkdtemp(join(tmpdir(), `pm-comp-${mountOrder}-`))
      roots.push(root)
      const rayHome = join(root, 'ray-home')
      const workspace = join(root, 'ws')
      const ctx = new Context()
      contexts.push(ctx)

      await ctx.plugin(MemorySessionDataService)
      await ctx.plugin(SessionProjections)
      await ctx.plugin(SystemPrompt)
      await ctx.plugin(Tools)
      await ctx.plugin(NativeToolRegistry)
      provideTokenMeterAndLlm(ctx, { 'mock/ray-fast': 4096 })

      await ctx.plugin(AssistantPolicyService, {
        databasePath: join(root, 'policy.sqlite'),
        rayHome,
        proposalMaintenanceIntervalMs: 0,
      })
      await ctx.assistantPolicy.raySelf!.whenReady()
      ctx.assistantPolicy.raySelf!.setSessionRole('worker-free-1', 'worker-free')
      ctx.assistantPolicy.raySelf!.setSessionRole('reflection-1', 'reflection')

      let compService!: MockCompactionService
      if (mountOrder === 'comp-first') {
        await ctx.plugin(MockCompactionService)
        compService = ((ctx.get('compaction' as never) as unknown as Record<PropertyKey, unknown>)[Symbol.for('cordis.original')] ?? ctx.get('compaction' as never)) as unknown as MockCompactionService
      }

      const pmFiber = await ctx.plugin(PersonalMemoryService, {
        databasePath: join(root, 'memory.sqlite'),
        approvalMode: 'delivery-or-headless',
        episodicMaxSurfaceNodes: 64,
        episodicRetainRecentNodes: 2,
      })

      if (mountOrder === 'pm-first') {
        await ctx.plugin(MockCompactionService)
        compService = ((ctx.get('compaction' as never) as unknown as Record<PropertyKey, unknown>)[Symbol.for('cordis.original')] ?? ctx.get('compaction' as never)) as unknown as MockCompactionService
      }

      const owner = makeAgent('owner-comp', workspace)
      for (let i = 1; i <= 8; i += 1) {
        appendTurn(owner.session, i, `User_${i}_${'A'.repeat(400)}`, `Asst_${i}_${'B'.repeat(400)}`)
      }

      const subagent = makeAgent('sub-comp', workspace, { origin: 'subagent' })
      const delegated = makeAgent('del-comp', workspace, { delegationDepth: 1 })
      const workerFree = makeAgent('worker-free-1', workspace)
      const reflection = makeAgent('reflection-1', workspace)

      // Owner compaction methods are suppressed / replaced with zero-LLM pruning
      const ac = new AbortController()
      const resIfNeeded = await compService.compactIfNeeded(owner.agent, 'pressure', ac.signal)
      expect(resIfNeeded).toBeNull()
      expect(owner.session.snapshotEvents().some(e => e.type === 'compaction/prune')).toBe(true)

      await expect(compService.compactRegion(0 as SessionSeq, 1 as SessionSeq, owner.agent, ac.signal)).rejects.toThrow(/suppressed/i)
      await expect(compService.summarize({}, owner.agent, ac.signal)).rejects.toThrow(/suppressed/i)
      expect(await compService.compactNow(owner.agent, ac.signal)).toBeNull()
      expect(compService.calls).toHaveLength(0)

      // Non-Ray sessions delegate verbatim to original MockCompactionService
      for (const nonRay of [subagent, delegated, workerFree, reflection]) {
        await compService.compactIfNeeded(nonRay.agent, 'pressure', ac.signal)
        await compService.compactPressure(nonRay.agent, {}, ac.signal, false)
        await compService.compactRegion(0 as SessionSeq, 1 as SessionSeq, nonRay.agent, ac.signal)
        await compService.compactNow(nonRay.agent, ac.signal)
        await compService.summarize({}, nonRay.agent, ac.signal)
      }
      expect(compService.calls).toHaveLength(20)

      // Dispose PersonalMemoryService -> original descriptors cleanly restored
      await pmFiber.dispose()
      const prevLen = compService.calls.length
      await compService.compactIfNeeded(owner.agent, 'pressure', ac.signal)
      await compService.summarize({}, owner.agent, ac.signal)
      expect(compService.calls.length).toBe(prevLen + 2)
    }
  })

  test('agent/pre-step prunes on token pressure + modelSwitch and agent/request-error handles overflow retry & un-prunable suppression', async () => {
    const root = await mkdtemp(join(tmpdir(), 'pm-comp-hooks-'))
    roots.push(root)
    const rayHome = join(root, 'ray-home')
    const workspace = join(root, 'ws')
    const ctx = new Context()
    contexts.push(ctx)

    await ctx.plugin(MemorySessionDataService)
    await ctx.plugin(SessionProjections)
    await ctx.plugin(SystemPrompt)
    await ctx.plugin(Tools)
    await ctx.plugin(NativeToolRegistry)
    provideTokenMeterAndLlm(ctx, { 'mock/ray-large': 8192, 'mock/ray-small': 2048 })

    await ctx.plugin(MockCompactionService)
    // Register a downstream agent/request-error fallback simulating BasicCompactionEngine
    let downstreamErrorFallbackCalls = 0
    ctx.on('agent/request-error', async (_payload, _next) => {
      downstreamErrorFallbackCalls += 1
      return { kind: 'retry' }
    })

    await ctx.plugin(AssistantPolicyService, {
      databasePath: join(root, 'policy.sqlite'),
      rayHome,
      proposalMaintenanceIntervalMs: 0,
    })
    await ctx.assistantPolicy.raySelf!.whenReady()
    await ctx.plugin(PersonalMemoryService, {
      databasePath: join(root, 'memory.sqlite'),
      approvalMode: 'delivery-or-headless',
      episodicMaxSurfaceNodes: 64,
      episodicRetainRecentNodes: 4,
    })

    const { agent, session } = makeAgent('owner-hooks', workspace, {}, { provider: 'mock', model: 'ray-large' })
    for (let i = 1; i <= 5; i += 1) {
      appendTurn(session, i, `Warm_${i}_${'W'.repeat(600)}`, `Rep_${i}_${'R'.repeat(600)}`)
    }
    expect(session.surface.nodes.length).toBe(10)

    // Pre-step with modelSelection switched to ray-small (2048 window -> threshold 1024)
    const preStepDecision = await (ctx.waterfall as (ev: string, p: unknown, fn: () => unknown) => Promise<unknown>)(
      'agent/pre-step',
      {
        agent,
        messages: [createUserMessage({ content: [{ type: 'text', text: 'switch' }], source: { kind: 'user' } })],
        turn: 6,
        step: 1,
        signal: new AbortController().signal,
        modelSelection: { provider: 'mock', model: 'ray-small' },
      },
      () => ({ kind: 'enter', messages: [] }),
    )
    expect(preStepDecision).toEqual({ kind: 'enter', messages: [] })
    expect(session.snapshotEvents().some(e => e.type === 'compaction/prune')).toBe(true)

    // Append another turn then simulate CONTEXT_WINDOW_EXCEEDED -> zero-LLM overflow prune & retry
    appendTurn(session, 6, `Turn6_${'T'.repeat(500)}`, `Ans6_${'A'.repeat(500)}`)
    const overflowAction = await (ctx.waterfall as (ev: string, p: unknown, fn: () => unknown) => Promise<unknown>)(
      'agent/request-error',
      {
        agent,
        turn: 7,
        step: 1,
        provider: 'mock',
        failure: { code: CONTEXT_WINDOW_EXCEEDED_CODE, message: 'overflow' },
        retryPolicy: undefined,
        signal: new AbortController().signal,
      },
      () => undefined,
    )
    expect(overflowAction).toEqual({ kind: 'retry' })
    expect(downstreamErrorFallbackCalls).toBe(0)

    // Reset overflow retry counter via assistant/message and test un-prunable single-message tail
    const s = session as unknown as { append(type: string, data: unknown, opts?: unknown): void }
    s.append('assistant/message', {
      turn: 7,
      step: 1,
      attemptId: 'att-reset',
      revision: 1,
      message: createAssistantMessage({ content: [{ type: 'text', text: 'ok' }], source: { provider: 'mock', model: 'ray-small' } }),
    }, { surfaceOp: 'append' })

    const tiny = makeAgent('owner-unprunable', workspace, {}, { provider: 'mock', model: 'ray-small' })
    const tinyS = tiny.session as unknown as { append(type: string, data: unknown, opts?: unknown): void }
    tinyS.append('system/message', createSystemMessage('sys'), { surfaceOp: 'append' })
    tinyS.append('turn/start', { turn: 1 })
    tinyS.append('user/message', createUserMessage({
      content: [{ type: 'text', text: 'HUGE_OPEN_TURN_'.repeat(300) }],
      source: { kind: 'user' },
    }), { surfaceOp: 'append' })

    const unprunableAction = await (ctx.waterfall as (ev: string, p: unknown, fn: () => unknown) => Promise<unknown>)(
      'agent/request-error',
      {
        agent: tiny.agent,
        turn: 1,
        step: 1,
        provider: 'mock',
        failure: { code: CONTEXT_WINDOW_EXCEEDED_CODE, message: 'overflow' },
        retryPolicy: undefined,
        signal: new AbortController().signal,
      },
      () => undefined,
    )
    expect(unprunableAction).toBeUndefined()
    expect(downstreamErrorFallbackCalls).toBe(0)
  })

  test('shadowedTokenCount scores null-derived surface nodes as 0 (matching dsh-token-meter)', async () => {
    const root = await mkdtemp(join(tmpdir(), 'pm-comp-shadow-zero-'))
    roots.push(root)
    const rayHome = join(root, 'ray-home')
    const workspace = join(root, 'ws')
    const ctx = new Context()
    contexts.push(ctx)

    await ctx.plugin(MemorySessionDataService)
    await ctx.plugin(SessionProjections)
    await ctx.plugin(SystemPrompt)
    await ctx.plugin(Tools)
    await ctx.plugin(NativeToolRegistry)
    provideTokenMeterAndLlm(ctx, { 'mock/ray-fast': 4096 })

    await ctx.plugin(AssistantPolicyService, {
      databasePath: join(root, 'policy.sqlite'),
      rayHome,
      proposalMaintenanceIntervalMs: 0,
    })
    await ctx.assistantPolicy.raySelf!.whenReady()
    await ctx.plugin(PersonalMemoryService, {
      databasePath: join(root, 'memory.sqlite'),
      approvalMode: 'delivery-or-headless',
    })

    const { session } = makeAgent('owner-shadow', workspace)
    appendTurn(session, 1, `Alpha_${'X'.repeat(300)}`, '')
    appendTurn(session, 2, `Beta_${'Y'.repeat(300)}`, `BetaReply_${'Z'.repeat(300)}`)
    appendTurn(session, 3, 'Gamma message', 'Gamma reply')
    appendTurn(session, 4, 'Delta message', 'Delta reply')

    // Verify node 1 (assistant with empty content) derives to null
    const emptySeq = session.surface.nodes[1]!
    expect(session.deriveEventMessage(session.eventAt(emptySeq)!)).toBeNull()

    const pruneRes = ctx.personalMemory.pruneEpisodicSession(session, {
      retainRecentNodes: 2,
      minPruneNodes: 4,
    })
    expect(pruneRes.pruned).toBe(true)

    // Sum derived non-null message estimates manually and verify exact match with shadowedTokenCount
    const meter = ctx.get('tokenMeter' as never) as unknown as { estimateMessage: (m: unknown) => number }
    const pruneEv = session.snapshotEvents().find(e => e.type === 'compaction/prune')!
    const shadowedSeqs = (pruneEv.data as { shadowedSeqs: SessionSeq[] }).shadowedSeqs
    let expectedTokens = 0
    for (const seq of shadowedSeqs) {
      const derived = session.deriveEventMessage(session.eventAt(seq)!)
      if (derived !== null) expectedTokens += meter.estimateMessage(derived)
    }
    expect(pruneRes.shadowedTokenCount).toBe(expectedTokens)
  })

  test('shrink gate honors route-priced shadowedRouteTokenCount for < 8 attachment nodes while keeping shadowedTokenCount fixed-heuristic', async () => {
    const root = await mkdtemp(join(tmpdir(), 'pm-comp-route-attach-'))
    roots.push(root)
    const rayHome = join(root, 'ray-home')
    const workspace = join(root, 'ws')
    const ctx = new Context()
    contexts.push(ctx)

    await ctx.plugin(MemorySessionDataService)
    await ctx.plugin(SessionProjections)
    await ctx.plugin(SystemPrompt)
    await ctx.plugin(Tools)
    await ctx.plugin(NativeToolRegistry)
    ctx.provide('llm' as never, {
      async resolveModelInfo() {
        return { context: { contextWindow: 2048 }, defaultMaxTokens: 256 }
      },
      imageRequestPricing() {
        return {
          priceImages: (images: readonly unknown[]) => images.map(() => ({
            visualTokens: 1200,
            text: '[img]',
          })),
        }
      },
      fileRequestText(ref: { name: string }) {
        return `[attached file ${ref.name}]`
      },
    } as never)
    await ctx.plugin(TokenMeter)
    await ctx.plugin(MockCompactionService)

    await ctx.plugin(AssistantPolicyService, {
      databasePath: join(root, 'policy.sqlite'),
      rayHome,
      proposalMaintenanceIntervalMs: 0,
    })
    await ctx.assistantPolicy.raySelf!.whenReady()
    await ctx.plugin(PersonalMemoryService, {
      databasePath: join(root, 'memory.sqlite'),
      approvalMode: 'delivery-or-headless',
      episodicRetainRecentNodes: 2,
    })

    const { agent, session } = makeAgent('owner-img-prune', workspace, {}, { provider: 'mock', model: 'ray-fast' })
    const s = session as unknown as { append(type: string, data: unknown, opts?: unknown): void }
    s.append('request/header', {
      epoch: 1,
      header: { config: { provider: 'mock', model: 'ray-fast' } },
    })

    // Turn 1: tiny user image message (< 8 nodes total on surface; heuristic ~35 tokens < pointer ~80 tokens, route-priced ~835 tokens)
    s.append('turn/start', { turn: 1 })
    s.append('user/message', createUserMessage({
      content: [
        {
          type: 'image',
          attachment: {
            attachmentId: AttachmentId('att-img-1'),
            mediaType: 'image/png',
            bytes: 1024,
            width: 512,
            height: 512,
          },
        },
      ],
      source: { kind: 'user' },
    }), { surfaceOp: 'append' })
    s.append('step/start', { turn: 1, step: 1 })
    s.append('assistant/message', {
      turn: 1,
      step: 1,
      attemptId: 'att-1',
      revision: 1,
      message: createAssistantMessage({ content: [{ type: 'text', text: 'ok' }], source: { provider: 'mock', model: 'ray-fast' } }),
    }, { surfaceOp: 'append' })
    s.append('step/end', { turn: 1, step: 1, reason: { kind: 'completed' } })
    s.append('turn/end', { turn: 1, reason: { kind: 'completed' } })

    // Turn 2: recent turn retained verbatim
    s.append('turn/start', { turn: 2 })
    s.append('user/message', createUserMessage({
      content: [{ type: 'text', text: 'follow up' }],
      source: { kind: 'user' },
    }), { surfaceOp: 'append' })
    s.append('step/start', { turn: 2, step: 1 })
    s.append('assistant/message', {
      turn: 2,
      step: 1,
      attemptId: 'att-2',
      revision: 1,
      message: createAssistantMessage({ content: [{ type: 'text', text: 'done' }], source: { provider: 'mock', model: 'ray-fast' } }),
    }, { surfaceOp: 'append' })
    s.append('step/end', { turn: 2, step: 1, reason: { kind: 'completed' } })
    s.append('turn/end', { turn: 2, reason: { kind: 'completed' } })

    // Surface has 4 nodes total; pruning Turn 1 spans only 2 nodes (< 8)
    expect(session.surface.nodes).toHaveLength(4)

    const meter = ctx.get('tokenMeter' as never) as unknown as TokenMeter
    const beforeHeuristic = meter.estimateMessage(session.deriveEventMessage(session.eventAt(session.surface.nodes[0]!)!)!)
      + meter.estimateMessage(session.deriveEventMessage(session.eventAt(session.surface.nodes[1]!)!)!)
    expect(beforeHeuristic).toBeLessThan(90)
    expect(meter.measure(session).totalTokens).toBeGreaterThan(1024)

    const compService = ctx.get('compaction' as never) as unknown as MockCompactionService
    await compService.compactIfNeeded(agent, 'pressure', new AbortController().signal)

    const pruneEv = session.snapshotEvents().find(e => e.type === 'compaction/prune')
    expect(pruneEv).toBeDefined()
    // shadowedTokenCount must stay fixed-heuristic so dsh-token-meter projection stays exact
    expect((pruneEv!.data as { shadowedTokenCount: number }).shadowedTokenCount).toBe(beforeHeuristic)
    expect((pruneEv!.data as { shadowedSeqs: SessionSeq[] }).shadowedSeqs).toHaveLength(2)
    // Verify surface measurement after prune dropped the 800+ visual tokens and replaced with pointer
    expect(meter.measure(session).totalTokens).toBeLessThan(200)
  })

  test('compactNow throws ManualCompactionError with code busy/cancelled/persistence matching BasicCompactionEngine', async () => {
    const root = await mkdtemp(join(tmpdir(), 'pm-comp-manual-err-'))
    roots.push(root)
    const rayHome = join(root, 'ray-home')
    const workspace = join(root, 'ws')
    const ctx = new Context()
    contexts.push(ctx)

    await ctx.plugin(MemorySessionDataService)
    await ctx.plugin(SessionProjections)
    await ctx.plugin(SystemPrompt)
    await ctx.plugin(Tools)
    await ctx.plugin(NativeToolRegistry)
    provideTokenMeterAndLlm(ctx, { 'mock/ray-fast': 4096 })
    await ctx.plugin(MockCompactionService)

    let flushMode: 'ok' | 'reject' | 'hang-abort' = 'ok'
    ctx.provide('sessions' as never, {
      list: () => [],
      async flush() {
        if (flushMode === 'reject') throw new Error('disk full')
        if (flushMode === 'hang-abort') throw new Error('aborted during flush')
      },
    } as never)

    await ctx.plugin(AssistantPolicyService, {
      databasePath: join(root, 'policy.sqlite'),
      rayHome,
      proposalMaintenanceIntervalMs: 0,
    })
    await ctx.assistantPolicy.raySelf!.whenReady()
    await ctx.plugin(PersonalMemoryService, {
      databasePath: join(root, 'memory.sqlite'),
      approvalMode: 'delivery-or-headless',
    })

    const compService = ctx.get('compaction' as never) as unknown as MockCompactionService
    const ac = new AbortController()

    // 1. Agent with active work (runMaintenance throws synchronously before entry)
    const busyAgent = makeAgent('owner-busy-rm', workspace)
    ;(busyAgent.agent as { status: string }).status = 'running'
    busyAgent.agent.runMaintenance = () => {
      throw new Error('agent "owner-busy-rm" already has active work')
    }
    await expect(compService.compactNow(busyAgent.agent, ac.signal)).rejects.toMatchObject({
      name: 'ManualCompactionError',
      code: 'busy',
    })

    // 2. Minimal stub without runMaintenance and status === 'running'
    const stubBusy = makeAgent('owner-busy-stub', workspace)
    ;(stubBusy.agent as { status: string }).status = 'running'
    ;(stubBusy.agent as { runMaintenance?: unknown }).runMaintenance = undefined
    await expect(compService.compactNow(stubBusy.agent, ac.signal)).rejects.toMatchObject({
      name: 'ManualCompactionError',
      code: 'busy',
    })

    // 3. Idle agent with an open turn in session log -> busy
    const openTurnAgent = makeAgent('owner-open-turn', workspace)
    ;(openTurnAgent.session as unknown as { append(t: string, d: unknown): void }).append('turn/start', { turn: 1 })
    await expect(compService.compactNow(openTurnAgent.agent, ac.signal)).rejects.toMatchObject({
      name: 'ManualCompactionError',
      code: 'busy',
    })

    // 4. Idle agent with unmatched compaction/start lock -> busy
    const lockAgent = makeAgent('owner-comp-lock', workspace)
    ;(lockAgent.session as unknown as { append(t: string, d: unknown): void }).append('compaction/start', {
      compactionId: 'cmp-1',
      turn: null,
    })
    await expect(compService.compactNow(lockAgent.agent, ac.signal)).rejects.toMatchObject({
      name: 'ManualCompactionError',
      code: 'busy',
    })

    // 5. agentSignal abort inside runMaintenance -> cancelled
    const cancelAgent = makeAgent('owner-agent-cancel', workspace)
    cancelAgent.agent.runMaintenance = async (task) => {
      const agentAc = new AbortController()
      agentAc.abort(new Error('agent disposed'))
      return await task(agentAc.signal)
    }
    await expect(compService.compactNow(cancelAgent.agent, ac.signal)).rejects.toMatchObject({
      name: 'ManualCompactionError',
      code: 'cancelled',
    })

    // 6. sessions.flush rejection without abort -> persistence
    const persistAgent = makeAgent('owner-flush-fail', workspace)
    flushMode = 'reject'
    await expect(compService.compactNow(persistAgent.agent, ac.signal)).rejects.toMatchObject({
      name: 'ManualCompactionError',
      code: 'persistence',
    })
  })

  test('coordinates preset-scoped agent.ctx compaction & toolResultPruner (dsh-web-app layout) and skips mid-turn node-count thrashing on step > 1', async () => {
    const root = await mkdtemp(join(tmpdir(), 'pm-comp-agent-preset-'))
    roots.push(root)
    const rayHome = join(root, 'ray-home')
    const workspace = join(root, 'ws')
    const ctx = new Context()
    contexts.push(ctx)

    await ctx.plugin(MemorySessionDataService)
    await ctx.plugin(SessionProjections)
    await ctx.plugin(SystemPrompt)
    await ctx.plugin(Tools)
    await ctx.plugin(NativeToolRegistry)
    provideTokenMeterAndLlm(ctx, { 'mock/ray-fast': 4096, 'mock/ray-huge': 200_000 })

    // Notice: NO compaction and NO toolResultPruner on root `ctx` (matches dsh-web-app preset layout!).
    await ctx.plugin(AssistantPolicyService, {
      databasePath: join(root, 'policy.sqlite'),
      rayHome,
      proposalMaintenanceIntervalMs: 0,
    })
    await ctx.assistantPolicy.raySelf!.whenReady()
    const pmFiber = await ctx.plugin(PersonalMemoryService, {
      databasePath: join(root, 'memory.sqlite'),
      approvalMode: 'delivery-or-headless',
      episodicMaxSurfaceNodes: 10,
      episodicRetainRecentNodes: 2,
    })

    const { agent, session } = makeAgent('owner-preset-scope', workspace)
    // Emit agent/created FIRST, then mount compaction + toolResultPruner onto agent.ctx asynchronously (preset mount order).
    ctx.emit('agent/created' as never, { agent } as never)
    let prunerCalls = 0
    agent.ctx.provide('toolResultPruner' as never, {
      pruneSession() {
        prunerCalls += 1
      },
    } as never)
    await agent.ctx.plugin(MockCompactionService)
    const compService = (
      (agent.ctx.get('compaction' as never) as unknown as Record<PropertyKey, unknown>)[Symbol.for('cordis.original')]
      ?? agent.ctx.get('compaction' as never)
    ) as unknown as MockCompactionService

    for (let i = 1; i <= 6; i += 1) {
      appendTurn(session, i, `PresetUser_${i}_${'A'.repeat(350)}`, `PresetAsst_${i}_${'B'.repeat(350)}`)
    }
    expect(session.surface.nodes.length).toBe(12)

    // 1. Mid-turn step > 1 under token threshold must NOT fire node-count pruning (preserves KV cache).
    // Give huge context window so token-pressure doesn't fire, only node-count (>10) would have fired before.
    const smallSession = makeAgent('owner-midturn-no-thrash', workspace, {}, { provider: 'mock', model: 'ray-huge' })
    for (let i = 1; i <= 6; i += 1) {
      appendTurn(smallSession.session, i, `Short_${i}`, `Rep_${i}`)
    }
    expect(smallSession.session.surface.nodes.length).toBe(12)
    await (ctx.waterfall as (ev: string, p: unknown, fn: () => unknown) => Promise<unknown>)(
      'agent/pre-step',
      {
        agent: smallSession.agent,
        messages: [],
        turn: 7,
        step: 2,
        signal: new AbortController().signal,
      },
      () => ({ kind: 'enter', messages: [] }),
    )
    expect(smallSession.session.snapshotEvents().some(e => e.type === 'compaction/prune')).toBe(false)

    // Step 1 (turn boundary) DOES apply node-count pruning.
    await (ctx.waterfall as (ev: string, p: unknown, fn: () => unknown) => Promise<unknown>)(
      'agent/pre-step',
      {
        agent: smallSession.agent,
        messages: [createUserMessage({ content: [{ type: 'text', text: 'next turn' }], source: { kind: 'user' } })],
        turn: 7,
        step: 1,
        signal: new AbortController().signal,
      },
      () => ({ kind: 'enter', messages: [] }),
    )
    expect(smallSession.session.snapshotEvents().some(e => e.type === 'compaction/prune')).toBe(true)

    // 2. Preset-scoped agent.ctx compaction IS intercepted: zero LLM compaction, agent.ctx toolResultPruner invoked!
    const ac = new AbortController()
    const res = await compService.compactIfNeeded(agent, 'pressure', ac.signal)
    expect(res).toBeNull()
    expect(compService.calls).toHaveLength(0)
    expect(prunerCalls).toBeGreaterThan(0)
    expect(session.snapshotEvents().some(e => e.type === 'compaction/prune')).toBe(true)
    await expect(compService.summarize({}, agent, ac.signal)).rejects.toThrow(/suppressed/i)

    // 3. Disposing PersonalMemoryService restores the preset-scoped compaction engine cleanly.
    await pmFiber.dispose()
    await compService.compactIfNeeded(agent, 'pressure', ac.signal)
    expect(compService.calls).toHaveLength(1)
  })

  test('prunes earlier balanced tool-step pairs inside a long single open turn on token pressure and context-overflow while preserving opening prompt, tail steps, and tool pairing', async () => {
    const root = await mkdtemp(join(tmpdir(), 'pm-comp-open-turn-steps-'))
    roots.push(root)
    const rayHome = join(root, 'ray-home')
    const workspace = join(root, 'ws')
    const ctx = new Context()
    contexts.push(ctx)

    await ctx.plugin(MemorySessionDataService)
    await ctx.plugin(SessionProjections)
    await ctx.plugin(SystemPrompt)
    await ctx.plugin(Tools)
    await ctx.plugin(NativeToolRegistry)
    // Context window 4096, default threshold ratio 0.5 -> threshold = 2048 tokens (~4096 chars in test meter).
    provideTokenMeterAndLlm(ctx, { 'mock/ray-fast': 4096 })

    let downstreamErrorFallbackCalls = 0
    ctx.on('agent/request-error', async (_payload, _next) => {
      downstreamErrorFallbackCalls += 1
      return { kind: 'retry' }
    })

    await ctx.plugin(AssistantPolicyService, {
      databasePath: join(root, 'policy.sqlite'),
      rayHome,
      proposalMaintenanceIntervalMs: 0,
    })
    await ctx.assistantPolicy.raySelf!.whenReady()
    await ctx.plugin(PersonalMemoryService, {
      databasePath: join(root, 'memory.sqlite'),
      approvalMode: 'delivery-or-headless',
      episodicMaxSurfaceNodes: 64,
      episodicRetainRecentNodes: 4,
    })

    const { agent, session } = makeAgent('owner-long-single-turn', workspace)
    ctx.emit('agent/created' as never, { agent } as never)
    await agent.ctx.plugin(MockCompactionService)
    const compService = (
      (agent.ctx.get('compaction' as never) as unknown as Record<PropertyKey, unknown>)[Symbol.for('cordis.original')]
      ?? agent.ctx.get('compaction' as never)
    ) as unknown as MockCompactionService

    const s = session as unknown as { append(type: string, data: unknown, opts?: unknown): void }
    const appendToolStep = (turn: number, step: number, toolName: string, note: string, payload: string): void => {
      const callId = ToolCallId(`call-t${turn}-s${step}`)
      s.append('assistant/message', {
        turn,
        step,
        attemptId: `att-${turn}-${step}`,
        revision: 1,
        message: createAssistantMessage({
          content: [
            { type: 'text', text: note },
            { type: 'tool-call', id: callId, name: toolName, arguments: '{"cmd":"inspect"}' },
          ],
          source: { provider: 'mock', model: 'ray-fast' },
        }),
      }, { surfaceOp: 'append' })
      s.append('tool/result', {
        turn,
        step,
        message: createToolResultMessage({
          callId,
          content: [{ type: 'text', text: payload }],
          isError: false,
        }),
      }, { surfaceOp: 'append' })
    }

    // Build a long single open turn (Turn 1, NO turn/end!) with 6 balanced tool steps exceeding threshold.
    s.append('system/message', { turn: 1, step: 1, message: createSystemMessage('sys') }, { surfaceOp: 'append' })
    s.append('turn/start', { turn: 1 })
    s.append('user/message', createUserMessage({
      content: [{ type: 'text', text: 'OWNER_OPEN_TURN_REQUEST: investigate incident logs' }],
      source: { kind: 'user' },
    }), { surfaceOp: 'append' })
    for (let step = 1; step <= 6; step += 1) {
      appendToolStep(1, step, step % 2 === 0 ? 'grep' : 'bash', `Step ${step} note UNIQUE_STEP_NOTE_${step}`, `OUTPUT_${step}_${'X'.repeat(800)}`)
    }

    const meter = ctx.get('tokenMeter' as never) as unknown as { measure(s: Session): { totalTokens: number } }
    expect(meter.measure(session).totalTokens).toBeGreaterThan(2048)

    // 1. Token-pressure pruning in agent/pre-step (step 7 inside the SAME open turn) prunes earlier balanced steps.
    await (ctx.waterfall as (ev: string, p: unknown, fn: () => unknown) => Promise<unknown>)(
      'agent/pre-step',
      {
        agent,
        messages: [],
        turn: 1,
        step: 7,
        signal: new AbortController().signal,
      },
      () => ({ kind: 'enter', messages: [] }),
    )
    expect(compService.calls).toHaveLength(0)
    expect(meter.measure(session).totalTokens).toBeLessThan(2048)

    // Verify invariants after first open-turn prune:
    // - system message and opening user prompt preserved verbatim
    // - open-turn-checkpoint emitted
    // - recent tail step(s) preserved and tool-call / tool-result pairing stays strictly balanced
    const msgsAfterFirst = session.deriveMessages()
    expect(JSON.stringify(msgsAfterFirst)).toContain('OWNER_OPEN_TURN_REQUEST: investigate incident logs')
    const checkpoints1 = msgsAfterFirst.filter(
      m => m.role === 'user' && (m.source as { kind?: string; form?: string })?.kind === 'ray-episodic'
        && (m.source as { form?: string })?.form === 'open-turn-checkpoint',
    )
    expect(checkpoints1).toHaveLength(1)
    expect(JSON.stringify(msgsAfterFirst)).toContain('OUTPUT_6_')
    // Verify archived assistant note from pruned step 1 is recallable verbatim from episodic memory!
    const recalled = ctx.personalMemory.episodicRecall(agent, { query: 'UNIQUE_STEP_NOTE_1', limit: 5 })
    expect(recalled.turns.some(t => t.text.includes('UNIQUE_STEP_NOTE_1'))).toBe(true)

    // Verify strictly balanced tool-call / tool-result pairing on the surviving surface
    const assertBalancedSurface = (target: Session): void => {
      const pending = new Set<string>()
      for (const seq of target.surface.nodes) {
        const ev = target.eventAt(seq)
        if (ev?.type === 'assistant/message') {
          for (const b of ev.data.message.content) {
            if (b.type === 'tool-call') pending.add(String(b.id))
          }
        } else if (ev?.type === 'tool/result') {
          const cid = String(ev.data.message.toolCallId)
          expect(pending.has(cid)).toBe(true)
          pending.delete(cid)
        }
      }
      expect(pending.size).toBe(0)
    }
    assertBalancedSurface(session)

    // 2. Append 5 more heavy steps in the SAME open turn -> second prune folds prior checkpoint into ONE checkpoint.
    for (let step = 7; step <= 11; step += 1) {
      appendToolStep(1, step, 'bash', `Step ${step} note`, `OUTPUT_${step}_${'Y'.repeat(900)}`)
    }
    expect(meter.measure(session).totalTokens).toBeGreaterThan(2048)
    await (ctx.waterfall as (ev: string, p: unknown, fn: () => unknown) => Promise<unknown>)(
      'agent/pre-step',
      {
        agent,
        messages: [],
        turn: 1,
        step: 12,
        signal: new AbortController().signal,
      },
      () => ({ kind: 'enter', messages: [] }),
    )
    const msgsAfterSecond = session.deriveMessages()
    const checkpoints2 = msgsAfterSecond.filter(
      m => m.role === 'user' && (m.source as { kind?: string; form?: string })?.kind === 'ray-episodic'
        && (m.source as { form?: string })?.form === 'open-turn-checkpoint',
    )
    expect(checkpoints2).toHaveLength(1)
    expect(JSON.stringify(msgsAfterSecond)).toContain('OWNER_OPEN_TURN_REQUEST: investigate incident logs')
    expect(JSON.stringify(msgsAfterSecond)).toContain('OUTPUT_11_')
    assertBalancedSurface(session)

    // 3. Simulate CONTEXT_WINDOW_EXCEEDED in agent/request-error inside the open turn -> prunes & retries without BasicCompactionEngine.
    appendToolStep(1, 12, 'read', 'Step 12 note', `OUTPUT_12_${'Z'.repeat(1200)}`)
    const overflowAction = await (ctx.waterfall as (ev: string, p: unknown, fn: () => unknown) => Promise<unknown>)(
      'agent/request-error',
      {
        agent,
        turn: 1,
        step: 13,
        provider: 'mock',
        failure: { code: CONTEXT_WINDOW_EXCEEDED_CODE, message: 'context window exceeded' },
        retryPolicy: undefined,
        signal: new AbortController().signal,
      },
      () => undefined,
    )
    expect(overflowAction).toEqual({ kind: 'retry' })
    expect(downstreamErrorFallbackCalls).toBe(0)
    expect(compService.calls).toHaveLength(0)
    expect(JSON.stringify(session.deriveMessages())).toContain('OWNER_OPEN_TURN_REQUEST: investigate incident logs')
    expect(JSON.stringify(session.deriveMessages())).toContain('OUTPUT_12_')
    assertBalancedSurface(session)

    // 4. Unclosed tool-call inside an open turn must NEVER be split even when allowOpenTurnStepPrune is true.
    const unclosed = makeAgent('owner-open-turn-unclosed', workspace)
    const us = unclosed.session as unknown as { append(type: string, data: unknown, opts?: unknown): void }
    us.append('system/message', { turn: 1, step: 1, message: createSystemMessage('sys') }, { surfaceOp: 'append' })
    us.append('turn/start', { turn: 1 })
    us.append('user/message', createUserMessage({
      content: [{ type: 'text', text: 'user prompt' }],
      source: { kind: 'user' },
    }), { surfaceOp: 'append' })
    us.append('assistant/message', {
      turn: 1,
      step: 1,
      attemptId: 'att-unclosed',
      revision: 1,
      message: createAssistantMessage({
        content: [{ type: 'tool-call', id: ToolCallId('dangling-call'), name: 'bash', arguments: '{}' }],
        source: { provider: 'mock', model: 'ray-fast' },
      }),
    }, { surfaceOp: 'append' })
    const unclosedRes = ctx.personalMemory.pruneEpisodicSession(unclosed.session, {
      retainRecentNodes: 0,
      minPruneNodes: 1,
      allowOpenTurnStepPrune: true,
    })
    expect(unclosedRes.pruned).toBe(false)

    // 5. Prior turns pruned mid-turn (high-seq prior pointer at index 1) + trailing unanswered human steer
    //    inside the open turn: compactIfNeeded('context-overflow') preserves prior pointer, opening user prompt,
    //    AND trailing unanswered human steer while pruning completed balanced steps in between.
    const mixed = makeAgent('owner-mixed-open-turn', workspace)
    ctx.emit('agent/created' as never, { agent: mixed.agent } as never)
    await mixed.agent.ctx.plugin(MockCompactionService)
    const mixedComp = (
      (mixed.agent.ctx.get('compaction' as never) as unknown as Record<PropertyKey, unknown>)[Symbol.for('cordis.original')]
      ?? mixed.agent.ctx.get('compaction' as never)
    ) as unknown as MockCompactionService
    const ms = mixed.session as unknown as { append(type: string, data: unknown, opts?: unknown): void }
    ms.append('system/message', { turn: 1, step: 1, message: createSystemMessage('sys') }, { surfaceOp: 'append' })
    appendTurn(mixed.session, 1, `PriorUser_${'P'.repeat(400)}`, `PriorAsst_${'Q'.repeat(400)}`)
    ms.append('turn/start', { turn: 2 })
    ms.append('user/message', createUserMessage({
      content: [{ type: 'text', text: 'MIXED_OPEN_USER_PROMPT' }],
      source: { kind: 'user' },
    }), { surfaceOp: 'append' })
    // Prune prior Turn 1 mid-Turn-2 (prior pointer gets seq > openTurnStartSeq!)
    const priorOnlyRes = ctx.personalMemory.pruneEpisodicSession(mixed.session, { retainRecentNodes: 0, minPruneNodes: 1 })
    expect(priorOnlyRes.pruned).toBe(true)
    const appendMixedStep = (step: number, payload: string): void => {
      const cid = ToolCallId(`mixed-call-${step}`)
      ms.append('assistant/message', {
        turn: 2,
        step,
        attemptId: `mixed-att-${step}`,
        revision: 1,
        message: createAssistantMessage({
          content: [{ type: 'tool-call', id: cid, name: 'read', arguments: '{}' }],
          source: { provider: 'mock', model: 'ray-fast' },
        }),
      }, { surfaceOp: 'append' })
      ms.append('tool/result', {
        turn: 2,
        step,
        message: createToolResultMessage({ callId: cid, content: [{ type: 'text', text: payload }], isError: false }),
      }, { surfaceOp: 'append' })
    }
    appendMixedStep(1, `MIXED_STEP_1_${'M'.repeat(900)}`)
    appendMixedStep(2, `MIXED_STEP_2_${'N'.repeat(900)}`)
    ms.append('user/message', createUserMessage({
      content: [{ type: 'text', text: 'UNANSWERED_HUMAN_STEER' }],
      source: { kind: 'user' },
    }), { surfaceOp: 'append' })

    const genBeforeMixed = mixed.session.surface.replaceGeneration
    await mixedComp.compactIfNeeded(mixed.agent, 'context-overflow', new AbortController().signal)
    expect(mixedComp.calls).toHaveLength(0)
    expect(mixed.session.surface.replaceGeneration).toBeGreaterThan(genBeforeMixed)
    const mixedDerived = JSON.stringify(mixed.session.deriveMessages())
    expect(mixedDerived).toContain('MIXED_OPEN_USER_PROMPT')
    expect(mixedDerived).toContain('UNANSWERED_HUMAN_STEER')
    expect(mixedDerived).toContain('Ray 无LLM单轮步骤裁剪检查点')
    assertBalancedSurface(mixed.session)

    // 6. Interior mid-turn human steer inside a long open turn MUST NEVER be pruned:
    //    both opening prompt AND interior human steer survive verbatim while heavy steps after
    //    (and/or before) the steer are folded into an open-turn checkpoint with balanced pairing.
    const steered = makeAgent('owner-interior-steer', workspace)
    const ss = steered.session as unknown as { append(type: string, data: unknown, opts?: unknown): void }
    const appendSteeredStep = (step: number, payload: string): void => {
      const cid = ToolCallId(`steer-call-${step}`)
      ss.append('assistant/message', {
        turn: 1,
        step,
        attemptId: `steer-att-${step}`,
        revision: 1,
        message: createAssistantMessage({
          content: [{ type: 'tool-call', id: cid, name: 'bash', arguments: '{}' }],
          source: { provider: 'mock', model: 'ray-fast' },
        }),
      }, { surfaceOp: 'append' })
      ss.append('tool/result', {
        turn: 1,
        step,
        message: createToolResultMessage({ callId: cid, content: [{ type: 'text', text: payload }], isError: false }),
      }, { surfaceOp: 'append' })
    }
    ss.append('system/message', { turn: 1, step: 1, message: createSystemMessage('sys') }, { surfaceOp: 'append' })
    ss.append('turn/start', { turn: 1 })
    ss.append('user/message', createUserMessage({
      content: [{ type: 'text', text: 'OPENING_OWNER_GOAL' }],
      source: { kind: 'user' },
    }), { surfaceOp: 'append' })
    appendSteeredStep(1, `BEFORE_STEER_STEP_${'A'.repeat(200)}`)
    ss.append('user/message', createUserMessage({
      content: [{ type: 'text', text: 'MID_TURN_OWNER_STEER_MUST_SURVIVE' }],
      source: { kind: 'user' },
    }), { surfaceOp: 'append' })
    appendSteeredStep(2, `AFTER_STEER_HEAVY_2_${'B'.repeat(1400)}`)
    appendSteeredStep(3, `AFTER_STEER_HEAVY_3_${'C'.repeat(1400)}`)
    appendSteeredStep(4, `AFTER_STEER_TAIL_4_${'D'.repeat(400)}`)

    const steerPruneRes = ctx.personalMemory.pruneEpisodicSession(steered.session, {
      retainRecentNodes: 2,
      minPruneNodes: 1,
      allowOpenTurnStepPrune: true,
    })
    expect(steerPruneRes.pruned).toBe(true)
    const steeredDerived = JSON.stringify(steered.session.deriveMessages())
    expect(steeredDerived).toContain('OPENING_OWNER_GOAL')
    expect(steeredDerived).toContain('MID_TURN_OWNER_STEER_MUST_SURVIVE')
    expect(steeredDerived).toContain('AFTER_STEER_TAIL_4_')
    expect(steeredDerived).not.toContain('AFTER_STEER_HEAVY_2_')
    expect(steeredDerived).toContain('Ray 无LLM单轮步骤裁剪检查点')
    assertBalancedSurface(steered.session)

    // 7. Tiny prior turn + massive open turn hitting CONTEXT_WINDOW_EXCEEDED in agent/request-error
    //    (with default maxOverflowRetries = 1): prior-turn pruning frees <15% and pressure persists,
    //    so open-turn step pruning MUST ALSO run in the SAME overflow pass instead of wasting retry #1.
    const tinyPrior = makeAgent('owner-tiny-prior-overflow', workspace)
    ctx.emit('agent/created' as never, { agent: tinyPrior.agent } as never)
    await tinyPrior.agent.ctx.plugin(MockCompactionService)
    const ts = tinyPrior.session as unknown as { append(type: string, data: unknown, opts?: unknown): void }
    ts.append('system/message', { turn: 1, step: 1, message: createSystemMessage('sys') }, { surfaceOp: 'append' })
    appendTurn(tinyPrior.session, 1, `Hi_${'h'.repeat(180)}`, `Hello_${'e'.repeat(180)}`)
    ts.append('turn/start', { turn: 2 })
    ts.append('user/message', createUserMessage({
      content: [{ type: 'text', text: 'TINY_PRIOR_OPEN_PROMPT' }],
      source: { kind: 'user' },
    }), { surfaceOp: 'append' })
    for (let step = 1; step <= 6; step += 1) {
      const cid = ToolCallId(`tp-call-${step}`)
      ts.append('assistant/message', {
        turn: 2,
        step,
        attemptId: `tp-att-${step}`,
        revision: 1,
        message: createAssistantMessage({
          content: [{ type: 'tool-call', id: cid, name: 'bash', arguments: '{}' }],
          source: { provider: 'mock', model: 'ray-fast' },
        }),
      }, { surfaceOp: 'append' })
      ts.append('tool/result', {
        turn: 2,
        step,
        message: createToolResultMessage({
          callId: cid,
          content: [{ type: 'text', text: `TP_STEP_${step}_${'Q'.repeat(900)}` }],
          isError: false,
        }),
      }, { surfaceOp: 'append' })
    }
    expect(meter.measure(tinyPrior.session).totalTokens).toBeGreaterThan(2048)
    const tpAction = await (ctx.waterfall as (ev: string, p: unknown, fn: () => unknown) => Promise<unknown>)(
      'agent/request-error',
      {
        agent: tinyPrior.agent,
        turn: 2,
        step: 7,
        provider: 'mock',
        failure: { code: CONTEXT_WINDOW_EXCEEDED_CODE, message: 'context window exceeded' },
        retryPolicy: undefined,
        signal: new AbortController().signal,
      },
      () => undefined,
    )
    expect(tpAction).toEqual({ kind: 'retry' })
    expect(meter.measure(tinyPrior.session).totalTokens).toBeLessThan(2048)
    const tpDerived = JSON.stringify(tinyPrior.session.deriveMessages())
    expect(tpDerived).toContain('TINY_PRIOR_OPEN_PROMPT')
    expect(tpDerived).toContain('TP_STEP_6_')
    expect(tpDerived).toContain('Ray 无LLM单轮步骤裁剪检查点')
    assertBalancedSurface(tinyPrior.session)
  })
})
