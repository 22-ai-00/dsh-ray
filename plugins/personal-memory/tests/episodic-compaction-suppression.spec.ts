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
import SessionStore, { Session } from '@deepseek-ai/dsh-session-store'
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

  test('coordinates DSH 0.3 isolated agentPresets.serviceFor compaction/toolResultPruner, preserves shared preset across single-agent disposal, and restores on service dispose', async () => {
    const root = await mkdtemp(join(tmpdir(), 'pm-comp-agent-presets-'))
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

    // Mount MockCompactionService inside an ISOLATED preset context (neither root ctx nor agent.ctx has it!).
    const presetCtx = new Context()
    contexts.push(presetCtx)
    await presetCtx.plugin(MockCompactionService)
    const isolatedComp = ((presetCtx.get('compaction' as never) as unknown as Record<PropertyKey, unknown>)[Symbol.for('cordis.original')] ?? presetCtx.get('compaction' as never)) as unknown as MockCompactionService

    let prunerCalls = 0
    const isolatedPruner = {
      pruneSession(session: Session) {
        prunerCalls += 1
        return { sessionId: session.id, prunedCount: 0 }
      },
    }

    const owner1 = makeAgent('owner-preset-1', workspace)
    const owner2 = makeAgent('owner-preset-2', workspace)
    for (const target of [owner1, owner2]) {
      for (let i = 1; i <= 5; i += 1) {
        appendTurn(target.session, i, `PresetUser_${i}_${'U'.repeat(500)}`, `PresetAsst_${i}_${'A'.repeat(500)}`)
      }
    }

    ctx.provide('agentPresets' as never, {
      serviceFor(agent: Agent, name: string) {
        if (agent !== owner1.agent && agent !== owner2.agent) return undefined
        if (name === 'compaction') return isolatedComp
        if (name === 'toolResultPruner') return isolatedPruner
        return undefined
      },
    } as never)

    await ctx.plugin(AssistantPolicyService, {
      databasePath: join(root, 'policy.sqlite'),
      rayHome,
      proposalMaintenanceIntervalMs: 0,
    })
    await ctx.assistantPolicy.raySelf!.whenReady()

    const pmFiber = await ctx.plugin(PersonalMemoryService, {
      databasePath: join(root, 'memory.sqlite'),
      approvalMode: 'delivery-or-headless',
      episodicMaxSurfaceNodes: 64,
      episodicRetainRecentNodes: 2,
    })

    // Confirm root ctx and agent.ctx truly do NOT provide compaction or toolResultPruner.
    expect(ctx.get('compaction' as never, false)).toBeUndefined()
    expect(owner1.agent.ctx.get('compaction' as never, false)).toBeUndefined()

    ctx.emit('agent/created' as never, { agent: owner1.agent } as never)
    ctx.emit('agent/created' as never, { agent: owner2.agent } as never)

    const ac = new AbortController()
    const res1 = await isolatedComp.compactIfNeeded(owner1.agent, 'pressure', ac.signal)
    expect(res1).toBeNull()
    expect(isolatedComp.calls).toHaveLength(0)
    expect(prunerCalls).toBeGreaterThan(0)
    expect(owner1.session.snapshotEvents().some(e => e.type === 'compaction/prune')).toBe(true)

    // Disposing owner1 must NOT unwrap the shared preset compaction instance for owner2!
    ctx.emit('agent/disposed' as never, { agent: owner1.agent } as never)
    const res2 = await isolatedComp.compactIfNeeded(owner2.agent, 'pressure', ac.signal)
    expect(res2).toBeNull()
    expect(isolatedComp.calls).toHaveLength(0)
    expect(owner2.session.snapshotEvents().some(e => e.type === 'compaction/prune')).toBe(true)

    // Disposing PersonalMemoryService cleanly restores the shared preset compaction instance.
    await pmFiber.dispose()
    await isolatedComp.compactIfNeeded(owner2.agent, 'pressure', ac.signal)
    expect(isolatedComp.calls).toHaveLength(1)
  })

  test('recovers from agy-agent byte-limit overflow despite phantom savings from omitted reasoning & superseded snapshots, and proactively prunes agy-agent without busting non-agy KV cache', async () => {
    const root = await mkdtemp(join(tmpdir(), 'pm-comp-agy-byte-budget-'))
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
    provideTokenMeterAndLlm(ctx, {
      'agy-agent/gemini-pro': 200_000,
      'mock/ray-large': 200_000,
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
      episodicRetainRecentNodes: 2,
    })

    const populateHeavySession = (session: Session, provider: string, model: string): void => {
      const s = session as unknown as { append(type: string, data: unknown, opts?: unknown): void }
      s.append('system/message', { turn: 1, step: 1, message: createSystemMessage('sys') }, { surfaceOp: 'append' })

      // Prior turn with huge omitted reasoning + superseded runtime-context + superseded skill-catalog (phantom token savings!)
      s.append('turn/start', { turn: 1 })
      s.append('user/message', createUserMessage({
        content: [{ type: 'text', text: `<system-reminder>stale-runtime-${'R'.repeat(20_000)}</system-reminder>` }],
        source: { kind: 'runtime-context', form: 'snapshot', sections: [] } as never,
      }), { surfaceOp: 'append' })
      s.append('user/message', createUserMessage({
        content: [{ type: 'text', text: `<system-reminder>stale-skill-${'K'.repeat(20_000)}</system-reminder>` }],
        source: { kind: 'skill-catalog', form: 'catalog', update: false } as never,
      }), { surfaceOp: 'append' })
      s.append('user/message', createUserMessage({
        content: [{ type: 'text', text: 'Earlier question' }],
        source: { kind: 'user' },
      }), { surfaceOp: 'append' })
      s.append('assistant/message', {
        turn: 1,
        step: 1,
        attemptId: 'p-att-1',
        revision: 1,
        message: createAssistantMessage({
          content: [
            { type: 'reasoning', text: 'T'.repeat(60_000) } as never,
            { type: 'text', text: 'Earlier short answer.' },
          ],
          source: { provider, model },
        }),
      }, { surfaceOp: 'append' })
      s.append('turn/end', { turn: 1, reason: { kind: 'completed' } })

      // Current open turn with fresh snapshots + oversized bash tool results
      s.append('turn/start', { turn: 2 })
      s.append('user/message', createUserMessage({
        content: [{ type: 'text', text: `<system-reminder>fresh-runtime-${'r'.repeat(4_000)}</system-reminder>` }],
        source: { kind: 'runtime-context', form: 'snapshot', sections: [] } as never,
      }), { surfaceOp: 'append' })
      s.append('user/message', createUserMessage({
        content: [{ type: 'text', text: `<system-reminder>fresh-skill-${'k'.repeat(4_000)}</system-reminder>` }],
        source: { kind: 'skill-catalog', form: 'catalog', update: true } as never,
      }), { surfaceOp: 'append' })
      s.append('user/message', createUserMessage({
        content: [{ type: 'text', text: 'Check orca upgrade and Lark pairing' }],
        source: { kind: 'user' },
      }), { surfaceOp: 'append' })

      for (const [step, size] of [[1, 35_000], [2, 35_000], [3, 55_000], [4, 55_000]] as const) {
        const cid = ToolCallId(`agy-call-${step}`)
        s.append('assistant/message', {
          turn: 2,
          step,
          attemptId: `agy-att-${step}`,
          revision: 1,
          message: createAssistantMessage({
            content: [{ type: 'tool-call', id: cid, name: 'bash', arguments: JSON.stringify({ command: `step-${step}` }) }],
            source: { provider, model },
          }),
        }, { surfaceOp: 'append' })
        s.append('tool/result', {
          turn: 2,
          step,
          message: createToolResultMessage({
            callId: cid,
            content: [{ type: 'text', text: `STEP_${step}_HEAD_${'X'.repeat(size)}_STEP_${step}_TAIL` }],
            isError: false,
          }),
        }, { surfaceOp: 'append' })
      }
    }

    // 1. Reactive overflow recovery with agy-agent prompt-limit message
    const reactive = makeAgent('owner-agy-reactive', workspace, {}, { provider: 'agy-agent', model: 'gemini-pro' })
    populateHeavySession(reactive.session, 'agy-agent', 'gemini-pro')
    const action = await (ctx.waterfall as (ev: string, p: unknown, fn: () => unknown) => Promise<unknown>)(
      'agent/request-error',
      {
        agent: reactive.agent,
        turn: 2,
        step: 5,
        provider: 'agy-agent',
        failure: {
          code: CONTEXT_WINDOW_EXCEEDED_CODE,
          message: 'serialized DSH request is 318623 bytes; configured limit is 184320. Raise `maxPromptBytes`.',
        },
        signal: new AbortController().signal,
      },
      () => undefined,
    )
    expect(action).toEqual({ kind: 'retry' })
    const reactiveDerived = JSON.stringify(reactive.session.deriveMessages())
    expect(Buffer.byteLength(reactiveDerived, 'utf8')).toBeLessThan(80_000)
    expect(reactiveDerived).toContain('episode_recall({ event_seq:')
    expect(reactiveDerived).toContain('STEP_4_HEAD_')
    expect(reactiveDerived).toContain('STEP_4_TAIL')

    // 2. Proactive agy-agent byte-budget pruning in agent/pre-step:
    //    (a) When trimming earlier tool outputs suffices, the fresh trailing tool output stays verbatim!
    const proactiveAgy = makeAgent('owner-agy-proactive', workspace, {}, { provider: 'agy-agent', model: 'gemini-pro' })
    populateHeavySession(proactiveAgy.session, 'agy-agent', 'gemini-pro')
    await (ctx.waterfall as (ev: string, p: unknown, fn: () => unknown) => Promise<unknown>)(
      'agent/pre-step',
      {
        agent: proactiveAgy.agent,
        messages: [],
        turn: 2,
        step: 5,
        modelSelection: { provider: 'agy-agent', model: 'gemini-pro' },
        signal: new AbortController().signal,
      },
      () => ({ kind: 'enter', messages: [] }),
    )
    expect(proactiveAgy.session.snapshotEvents().some(e => e.type === 'compaction/prune')).toBe(true)
    const proactiveDerived = JSON.stringify(proactiveAgy.session.deriveMessages())
    // Earlier steps 1..3 were trimmed (saving >100KB), while fresh trailing step 4 stayed 100% verbatim!
    expect(proactiveDerived).toContain('STEP_1_HEAD_')
    expect(proactiveDerived).toContain('episode_recall({ event_seq:')
    expect(proactiveDerived).toContain(`STEP_4_HEAD_${'X'.repeat(55_000)}_STEP_4_TAIL`)
    expect(proactiveDerived).not.toContain('Ray 无LLM单轮步骤裁剪检查点')

    //    (b) When the trailing batch ITSELF exceeds 115KB (two 65KB bash outputs in the same step),
    //        proactive pruning trims the oversized trailing dumps BEFORE folding open-turn steps!
    const proactiveBigTail = makeAgent('owner-agy-proactive-big-tail', workspace, {}, { provider: 'agy-agent', model: 'gemini-pro' })
    populateHeavySession(proactiveBigTail.session, 'agy-agent', 'gemini-pro')
    const bts = proactiveBigTail.session as unknown as { append(type: string, data: unknown, opts?: unknown): void }
    const tailCallA = ToolCallId('agy-tail-a')
    const tailCallB = ToolCallId('agy-tail-b')
    bts.append('assistant/message', {
      turn: 2,
      step: 5,
      attemptId: 'agy-att-5',
      revision: 1,
      message: createAssistantMessage({
        content: [
          { type: 'tool-call', id: tailCallA, name: 'bash', arguments: '{"command":"dump-a"}' },
          { type: 'tool-call', id: tailCallB, name: 'bash', arguments: '{"command":"dump-b"}' },
        ],
        source: { provider: 'agy-agent', model: 'gemini-pro' },
      }),
    }, { surfaceOp: 'append' })
    bts.append('tool/result', {
      turn: 2,
      step: 5,
      message: createToolResultMessage({ callId: tailCallA, content: [{ type: 'text', text: `TAIL_A_HEAD_${'Y'.repeat(65_000)}_TAIL_A_END` }], isError: false }),
    }, { surfaceOp: 'append' })
    bts.append('tool/result', {
      turn: 2,
      step: 5,
      message: createToolResultMessage({ callId: tailCallB, content: [{ type: 'text', text: `TAIL_B_HEAD_${'Z'.repeat(65_000)}_TAIL_B_END` }], isError: false }),
    }, { surfaceOp: 'append' })
    await (ctx.waterfall as (ev: string, p: unknown, fn: () => unknown) => Promise<unknown>)(
      'agent/pre-step',
      {
        agent: proactiveBigTail.agent,
        messages: [],
        turn: 2,
        step: 6,
        modelSelection: { provider: 'agy-agent', model: 'gemini-pro' },
        signal: new AbortController().signal,
      },
      () => ({ kind: 'enter', messages: [] }),
    )
    const bigTailDerived = JSON.stringify(proactiveBigTail.session.deriveMessages())
    expect(Buffer.byteLength(bigTailDerived, 'utf8')).toBeLessThan(80_000)
    expect(bigTailDerived).toContain('STEP_1_HEAD_')
    expect(bigTailDerived).toContain('TAIL_A_HEAD_')
    expect(bigTailDerived).toContain('TAIL_B_END')
    expect(bigTailDerived).not.toContain('Ray 无LLM单轮步骤裁剪检查点')

    // 3. Non-agy-agent session well below its 200K token threshold is NOT proactively pruned mid-turn (KV cache preserved)
    const nonAgy = makeAgent('owner-non-agy-kv', workspace, {}, { provider: 'mock', model: 'ray-large' })
    populateHeavySession(nonAgy.session, 'mock', 'ray-large')
    await (ctx.waterfall as (ev: string, p: unknown, fn: () => unknown) => Promise<unknown>)(
      'agent/pre-step',
      {
        agent: nonAgy.agent,
        messages: [],
        turn: 2,
        step: 5,
        modelSelection: { provider: 'mock', model: 'ray-large' },
        signal: new AbortController().signal,
      },
      () => ({ kind: 'enter', messages: [] }),
    )
    expect(nonAgy.session.snapshotEvents().some(e => e.type === 'compaction/prune')).toBe(false)
  })

  test('episode_recall({ event_seq }) recalls trimmed session tool outputs with bounded paging, query search, surrogate-pair safety, taint propagation, and subagent isolation', async () => {
    const root = await mkdtemp(join(tmpdir(), 'pm-tool-output-recall-'))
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
    provideTokenMeterAndLlm(ctx, { 'agy-agent/gemini-pro': 200_000 })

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
      episodicRetainRecentNodes: 2,
    })

    const owner = makeAgent('owner-tool-recall', workspace, {}, { provider: 'agy-agent', model: 'gemini-pro' })
    const s = owner.session as unknown as { append(type: string, data: unknown, opts?: unknown): { seq: SessionSeq } }
    s.append('system/message', { turn: 1, step: 1, message: createSystemMessage('sys') }, { surfaceOp: 'append' })
    s.append('turn/start', { turn: 1 })
    s.append('user/message', createUserMessage({
      content: [{ type: 'text', text: 'Inspect big output' }],
      source: { kind: 'user' },
    }), { surfaceOp: 'append' })
    const cid = ToolCallId('call-big-bash')
    s.append('assistant/message', {
      turn: 1,
      step: 1,
      attemptId: 'att-big-1',
      revision: 1,
      message: createAssistantMessage({
        content: [{ type: 'tool-call', id: cid, name: 'bash', arguments: '{"command":"orca status"}' }],
        source: { provider: 'agy-agent', model: 'gemini-pro' },
      }),
    }, { surfaceOp: 'append' })
    const fullOutput = `${'😀'.repeat(60)}${'A'.repeat(12_000)}ORCA_PAIR_TOKEN_98765${'B'.repeat(12_000)}\n[full output saved to /tmp/orca-spill.log]`
    const origEvent = s.append('tool/result', {
      turn: 1,
      step: 1,
      message: createToolResultMessage({
        callId: cid,
        content: [{ type: 'text', text: fullOutput }],
        isError: false,
      }),
    }, { surfaceOp: 'append' })

    // Trigger byte-limit overflow to prune the oversized tool output with episode_recall pointer
    await (ctx.waterfall as (ev: string, p: unknown, fn: () => unknown) => Promise<unknown>)(
      'agent/request-error',
      {
        agent: owner.agent,
        turn: 1,
        step: 2,
        provider: 'agy-agent',
        failure: {
          code: CONTEXT_WINDOW_EXCEEDED_CODE,
          message: 'serialized DSH request is 240000 bytes; configured limit is 184320.',
        },
        signal: new AbortController().signal,
      },
      () => undefined,
    )

    const replacementEvent = owner.session.snapshotEvents().findLast(e => e.type === 'tool/result')!
    expect(Number(replacementEvent.seq)).toBeGreaterThan(Number(origEvent.seq))
    const replacementText = JSON.stringify(replacementEvent.data)
    expect(replacementText).toContain(`episode_recall({ event_seq: ${Number(origEvent.seq)}`)
    expect(replacementText).toContain('/tmp/orca-spill.log')

    // 1. Bounded paging at surrogate-pair boundary (offset 1 lands on low surrogate of 😀 -> snaps cleanly)
    const paged = ctx.personalMemory.episodicRecallToolOutput(owner.agent, {
      eventSeq: Number(origEvent.seq),
      offset: 1,
      maxChars: 121,
    })
    expect(paged.status).toBe('available')
    if (paged.status === 'available') {
      expect(paged.eventSeq).toBe(Number(origEvent.seq))
      expect(paged.toolName).toBe('bash')
      expect(paged.tainted).toBe(true)
      expect(paged.offset).toBe(0)
      expect(paged.nextOffset).not.toBeNull()
      expect(paged.text).not.toMatch(/^[\udc00-\udfff]|[\ud800-\udbff]$/u)
    }

    // 2. Passing replacement seq transparently resolves back to original verbatim event
    const viaReplacement = ctx.personalMemory.episodicRecallToolOutput(owner.agent, {
      eventSeq: Number(replacementEvent.seq),
      query: 'ORCA_PAIR_TOKEN_98765',
      maxChars: 512,
    })
    expect(viaReplacement.status).toBe('available')
    if (viaReplacement.status === 'available') {
      expect(viaReplacement.eventSeq).toBe(Number(origEvent.seq))
      expect(viaReplacement.matchFound).toBe(true)
      expect(viaReplacement.text).toContain('ORCA_PAIR_TOKEN_98765')
    }

    // 3. Tool invocation marks untrusted-tool taint on the calling session/call
    const taintCalls: Array<{ sessionId: string; callId: string; source: string }> = []
    const origMarkCallTaint = ctx.assistantPolicy.markCallTaint.bind(ctx.assistantPolicy)
    ctx.assistantPolicy.markCallTaint = (sessionId, callId, source) => {
      taintCalls.push({ sessionId, callId, source })
      origMarkCallTaint(sessionId, callId, source)
    }
    const tool = ctx.tools.get('episode_recall')
    expect(tool).toBeDefined()
    const toolRes = await tool!.execute(
      { event_seq: Number(origEvent.seq), query: 'ORCA_PAIR_TOKEN_98765', max_chars: 256 },
      { agent: owner.agent, session: owner.session, callId: ToolCallId('recall-call-1'), signal: new AbortController().signal } as never,
    )
    const toolText = typeof toolRes === 'string' ? toolRes : JSON.stringify(toolRes)
    expect(toolText).toContain('ORCA_PAIR_TOKEN_98765')
    expect(taintCalls).toEqual([
      { sessionId: String(owner.session.id), callId: 'recall-call-1', source: 'untrusted-tool' },
    ])

    // 4. Non-tool seq / out-of-range seq returns unavailable; query + offset throws
    expect(ctx.personalMemory.episodicRecallToolOutput(owner.agent, { eventSeq: 0 })).toEqual({
      status: 'unavailable',
      eventSeq: 0,
    })
    expect(ctx.personalMemory.episodicRecallToolOutput(owner.agent, { eventSeq: 99999 })).toEqual({
      status: 'unavailable',
      eventSeq: 99999,
    })
    expect(() => ctx.personalMemory.episodicRecallToolOutput(owner.agent, {
      eventSeq: Number(origEvent.seq),
      query: 'ORCA',
      offset: 10,
    })).toThrow(/cannot be combined/i)

    // 5. Subagent session is fail-closed denied
    const sub = makeAgent('subagent-recall-denied', workspace, { origin: 'subagent', delegationDepth: 1 })
    expect(() => ctx.personalMemory.episodicRecallToolOutput(sub.agent, { eventSeq: 0 })).toThrow(/eligible non-subagent Ray session/i)
  })

  test('preserves trailing parallel tool outputs via progressive byte-aware tightening, keeps episode_recall + spill-path hints alongside DSH ToolResultPruner, embeds folded tool seqs in open-turn checkpoints, and respects visual token reductions', async () => {
    const root = await mkdtemp(join(tmpdir(), 'pm-comp-review-hardening-'))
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
      async resolveModelInfo(_p: string, model: string) {
        return {
          context: { contextWindow: model === 'vision' ? 8_192 : 200_000 },
          defaultMaxTokens: model === 'vision' ? 256 : 8_192,
        }
      },
      imageRequestPricing() {
        return {
          priceImages: (images: readonly unknown[]) => images.map(() => ({
            visualTokens: 2_000,
            text: '[img]',
          })),
        }
      },
    } as never)
    await ctx.plugin(TokenMeter)

    // Mount a faithful DSH ToolResultPruner-compatible service inside isolated agentPresets:
    // if Ray's pruner had NOT already trimmed oversized outputs below thresholdChars, this
    // downstream pruner would overwrite them with DSH's opaque marker without event_seq!
    let isolatedPrunerCalls = 0
    const isolatedPruner = {
      config: { thresholdChars: 8_192, headChars: 4_096, tailChars: 1_024 },
      pruneSession(session: Session) {
        isolatedPrunerCalls += 1
        for (const seq of Array.from(session.surface.nodes)) {
          const ev = session.eventAt(seq)
          if (ev?.type !== 'tool/result') continue
          const derived = session.deriveEventMessage(ev)
          if (derived === null || derived.role !== 'tool') continue
          const total = derived.content.reduce((sum, b) => sum + (b.type === 'text' ? Array.from(b.text).length : 0), 0)
          if (total <= 8_192) continue
          ;(session as unknown as { append(t: string, d: unknown, o?: unknown): void }).append('tool/result', {
            ...ev.data,
            message: createToolResultMessage({
              callId: ev.data.message.toolCallId,
              content: [{ type: 'text', text: '[... tool result middle pruned ...]' }],
              isError: false,
            }),
          }, { surfaceOp: { op: 'replace', startSeq: seq, endSeq: seq }, sourceEventSeqs: [seq] })
        }
      },
    }
    ctx.provide('agentPresets' as never, {
      serviceFor(_agent: Agent, name: string) {
        return name === 'toolResultPruner' ? isolatedPruner : undefined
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
      episodicMaxSurfaceNodes: 64,
      episodicRetainRecentNodes: 2,
    })

    // 1. Overflow with heavy Step 1 + 25x 7.5KB trailing parallel outputs in Step 2:
    //    Step 1 folds with recallable seq=...(bash) in open-turn-checkpoint, while ALL 25
    //    brand-new Step 2 results survive via progressive tightening with episode_recall pointers!
    const batch = makeAgent('owner-trailing-batch', workspace, {}, { provider: 'agy-agent', model: 'gemini-pro' })
    const bs = batch.session as unknown as { append(type: string, data: unknown, opts?: unknown): { seq: SessionSeq } }
    bs.append('system/message', { turn: 1, step: 1, message: createSystemMessage('sys') }, { surfaceOp: 'append' })
    bs.append('turn/start', { turn: 1 })
    bs.append('user/message', createUserMessage({ content: [{ type: 'text', text: 'Inspect 25 targets' }], source: { kind: 'user' } }), { surfaceOp: 'append' })
    bs.append('step/start', { turn: 1, step: 1 })
    const step1Call = ToolCallId('batch-step1')
    bs.append('assistant/message', {
      turn: 1,
      step: 1,
      attemptId: 'b1',
      revision: 1,
      message: createAssistantMessage({
        content: [{ type: 'tool-call', id: step1Call, name: 'bash', arguments: '{"cmd":"probe"}' }],
        source: { provider: 'agy-agent', model: 'gemini-pro' },
      }),
    }, { surfaceOp: 'append' })
    const step1Result = bs.append('tool/result', {
      turn: 1,
      step: 1,
      message: createToolResultMessage({ callId: step1Call, content: [{ type: 'text', text: `STEP1_DATA_${'S'.repeat(3_000)}` }], isError: false }),
    }, { surfaceOp: 'append' })
    bs.append('step/end', { turn: 1, step: 1, reason: { kind: 'completed' } })
    bs.append('step/start', { turn: 1, step: 2 })
    const tailCalls = Array.from({ length: 25 }, (_, i) => ({
      type: 'tool-call' as const,
      id: ToolCallId(`batch-tail-${i}`),
      name: 'bash',
      arguments: `{"i":${i}}`,
    }))
    bs.append('assistant/message', {
      turn: 1,
      step: 2,
      attemptId: 'b2',
      revision: 1,
      message: createAssistantMessage({ content: tailCalls, source: { provider: 'agy-agent', model: 'gemini-pro' } }),
    }, { surfaceOp: 'append' })
    for (let i = 0; i < 25; i += 1) {
      bs.append('tool/result', {
        turn: 1,
        step: 2,
        message: createToolResultMessage({
          callId: ToolCallId(`batch-tail-${i}`),
          content: [{ type: 'text', text: `TAIL_RES_${i}_${'X'.repeat(7_400)}_END_${i}` }],
          isError: false,
        }),
      }, { surfaceOp: 'append' })
    }
    bs.append('step/end', { turn: 1, step: 2, reason: { kind: 'completed' } })

    const batchAction = await (ctx.waterfall as (ev: string, p: unknown, fn: () => unknown) => Promise<unknown>)(
      'agent/request-error',
      {
        agent: batch.agent,
        turn: 1,
        step: 3,
        provider: 'agy-agent',
        failure: { code: CONTEXT_WINDOW_EXCEEDED_CODE, message: 'serialized DSH request is 240000 bytes; configured limit is 184320.' },
        signal: new AbortController().signal,
      },
      () => undefined,
    )
    expect(batchAction).toEqual({ kind: 'retry' })
    const batchDerived = JSON.stringify(batch.session.deriveMessages())
    expect(batchDerived).toContain('TAIL_RES_0_')
    expect(batchDerived).toContain('TAIL_RES_24_')
    expect(batchDerived).toContain('episode_recall({ event_seq:')
    expect(batchDerived).toContain(`seq=${Number(step1Result.seq)}(bash)`)

    // 2. Real DSH ToolResultPruner mounted + middle spill path survives BOTH Stage 1 AND Stage 3 tightening
    //    (both colon and colon-less spill-path formats) without losing episode_recall({ event_seq }).
    const spillAgent = makeAgent('owner-spill-preserve', workspace, {}, { provider: 'agy-agent', model: 'gemini-pro' })
    const ss = spillAgent.session as unknown as { append(type: string, data: unknown, opts?: unknown): { seq: SessionSeq } }
    ss.append('system/message', { turn: 1, step: 1, message: createSystemMessage('sys') }, { surfaceOp: 'append' })
    ss.append('turn/start', { turn: 1 })
    ss.append('user/message', createUserMessage({ content: [{ type: 'text', text: 'Check spill' }], source: { kind: 'user' } }), { surfaceOp: 'append' })
    ss.append('step/start', { turn: 1, step: 1 })
    const spillCall1 = ToolCallId('spill-c1')
    const spillCall2 = ToolCallId('spill-c2')
    ss.append('assistant/message', {
      turn: 1,
      step: 1,
      attemptId: 'sp1',
      revision: 1,
      message: createAssistantMessage({
        content: [
          { type: 'tool-call', id: spillCall1, name: 'bash', arguments: '{}' },
          { type: 'tool-call', id: spillCall2, name: 'bash', arguments: '{}' },
        ],
        source: { provider: 'agy-agent', model: 'gemini-pro' },
      }),
    }, { surfaceOp: 'append' })
    const spEv1 = ss.append('tool/result', {
      turn: 1,
      step: 1,
      message: createToolResultMessage({
        callId: spillCall1,
        content: [{ type: 'text', text: `${'A'.repeat(16_000)}\n... [output truncated; full output: /tmp/dsh-middle-1.log] ...\n${'B'.repeat(32_000)}` }],
        isError: false,
      }),
    }, { surfaceOp: 'append' })
    const spEv2 = ss.append('tool/result', {
      turn: 1,
      step: 1,
      message: createToolResultMessage({
        callId: spillCall2,
        content: [{ type: 'text', text: `${'C'.repeat(6_000)}\n[full output saved to /tmp/dsh-no-colon-2.log]\n${'D'.repeat(6_000)}` }],
        isError: false,
      }),
    }, { surfaceOp: 'append' })
    ss.append('step/end', { turn: 1, step: 1, reason: { kind: 'completed' } })

    const spillAction = await (ctx.waterfall as (ev: string, p: unknown, fn: () => unknown) => Promise<unknown>)(
      'agent/request-error',
      {
        agent: spillAgent.agent,
        turn: 1,
        step: 2,
        provider: 'agy-agent',
        failure: { code: CONTEXT_WINDOW_EXCEEDED_CODE, message: 'serialized DSH request is 220000 bytes; configured limit is 184320.' },
        signal: new AbortController().signal,
      },
      () => undefined,
    )
    expect(spillAction).toEqual({ kind: 'retry' })
    const spillDerived = JSON.stringify(spillAgent.session.deriveMessages())
    expect(spillDerived).toContain(`episode_recall({ event_seq: ${Number(spEv1.seq)}`)
    expect(spillDerived).toContain(`episode_recall({ event_seq: ${Number(spEv2.seq)}`)
    expect(spillDerived).toContain('/tmp/dsh-middle-1.log')
    expect(spillDerived).toContain('/tmp/dsh-no-colon-2.log')
    expect(spillDerived).not.toContain('[... tool result middle pruned ...]')
    expect(spillDerived).not.toContain('Ray 无LLM单轮步骤裁剪检查点')
    expect(isolatedPrunerCalls).toBeGreaterThan(0)

    // 3. Multi-byte CJK batch (65 x 950 CJK chars = 185KB UTF-8, each <= 1024 code points)
    //    is trimmed proactively by UTF-8 byte-aware tiers under agy-agent without dropping any tool node.
    const cjkAgent = makeAgent('owner-cjk-bytes', workspace, {}, { provider: 'agy-agent', model: 'gemini-pro' })
    const cs = cjkAgent.session as unknown as { append(type: string, data: unknown, opts?: unknown): { seq: SessionSeq } }
    cs.append('system/message', { turn: 1, step: 1, message: createSystemMessage('sys') }, { surfaceOp: 'append' })
    cs.append('turn/start', { turn: 1 })
    cs.append('user/message', createUserMessage({ content: [{ type: 'text', text: '读取中文批量配置' }], source: { kind: 'user' } }), { surfaceOp: 'append' })
    cs.append('step/start', { turn: 1, step: 1 })
    const cjkCalls = Array.from({ length: 65 }, (_, i) => ({
      type: 'tool-call' as const,
      id: ToolCallId(`cjk-call-${i}`),
      name: 'read',
      arguments: `{"path":"f${i}.md"}`,
    }))
    cs.append('assistant/message', {
      turn: 1,
      step: 1,
      attemptId: 'cjk1',
      revision: 1,
      message: createAssistantMessage({ content: cjkCalls, source: { provider: 'agy-agent', model: 'gemini-pro' } }),
    }, { surfaceOp: 'append' })
    for (let i = 0; i < 65; i += 1) {
      cs.append('tool/result', {
        turn: 1,
        step: 1,
        message: createToolResultMessage({
          callId: ToolCallId(`cjk-call-${i}`),
          content: [{ type: 'text', text: `第${i}段：${'中文配置数据记录'.repeat(118)}` }],
          isError: false,
        }),
      }, { surfaceOp: 'append' })
    }
    cs.append('step/end', { turn: 1, step: 1, reason: { kind: 'completed' } })
    await (ctx.waterfall as (ev: string, p: unknown, fn: () => unknown) => Promise<unknown>)(
      'agent/pre-step',
      {
        agent: cjkAgent.agent,
        messages: [],
        turn: 1,
        step: 2,
        modelSelection: { provider: 'agy-agent', model: 'gemini-pro' },
        signal: new AbortController().signal,
      },
      () => ({ kind: 'enter', messages: [] }),
    )
    const cjkMsgs = cjkAgent.session.deriveMessages()
    expect(cjkMsgs.filter(m => m.role === 'tool')).toHaveLength(65)
    expect(ctx.personalMemory.episodicRuntime()!.measureEffectiveSurfaceBytes(cjkAgent.session)).toBeLessThan(120_000)

    // 4. Non-byte-limit vision/image overflow stops after Stage 1 (visual token drop)
    //    without unnecessarily folding Turn 2's fresh tool output.
    const vision = makeAgent('owner-vision-overflow', workspace, {}, { provider: 'mock', model: 'vision' })
    const vs = vision.session as unknown as { append(type: string, data: unknown, opts?: unknown): void }
    vs.append('request/header', { epoch: 1, header: { config: { provider: 'mock', model: 'vision' } } })
    vs.append('system/message', { turn: 1, step: 1, message: createSystemMessage('sys') }, { surfaceOp: 'append' })
    vs.append('turn/start', { turn: 1 })
    vs.append('user/message', createUserMessage({
      content: [
        { type: 'image', attachment: { attachmentId: AttachmentId('v-img-1'), mediaType: 'image/png', bytes: 500_000, width: 1024, height: 1024 } },
        { type: 'image', attachment: { attachmentId: AttachmentId('v-img-2'), mediaType: 'image/png', bytes: 500_000, width: 1024, height: 1024 } },
        { type: 'image', attachment: { attachmentId: AttachmentId('v-img-3'), mediaType: 'image/png', bytes: 500_000, width: 1024, height: 1024 } },
        { type: 'image', attachment: { attachmentId: AttachmentId('v-img-4'), mediaType: 'image/png', bytes: 500_000, width: 1024, height: 1024 } },
      ],
      source: { kind: 'user' },
    }), { surfaceOp: 'append' })
    vs.append('step/start', { turn: 1, step: 1 })
    vs.append('assistant/message', {
      turn: 1,
      step: 1,
      attemptId: 'v1',
      revision: 1,
      message: createAssistantMessage({ content: [{ type: 'text', text: 'Analyzed 4 images.' }], source: { provider: 'mock', model: 'vision' } }),
    }, { surfaceOp: 'append' })
    vs.append('step/end', { turn: 1, step: 1, reason: { kind: 'completed' } })
    vs.append('turn/end', { turn: 1, reason: { kind: 'completed' } })
    vs.append('turn/start', { turn: 2 })
    vs.append('user/message', createUserMessage({ content: [{ type: 'text', text: `Follow-up ${'Q'.repeat(4_500)}` }], source: { kind: 'user' } }), { surfaceOp: 'append' })
    vs.append('step/start', { turn: 2, step: 1 })
    const vCall = ToolCallId('v-step-1')
    vs.append('assistant/message', {
      turn: 2,
      step: 1,
      attemptId: 'v2',
      revision: 1,
      message: createAssistantMessage({ content: [{ type: 'tool-call', id: vCall, name: 'bash', arguments: '{}' }], source: { provider: 'mock', model: 'vision' } }),
    }, { surfaceOp: 'append' })
    vs.append('tool/result', {
      turn: 2,
      step: 1,
      message: createToolResultMessage({ callId: vCall, content: [{ type: 'text', text: `VISION_FRESH_OUTPUT_${'V'.repeat(1_500)}` }], isError: false }),
    }, { surfaceOp: 'append' })
    vs.append('step/end', { turn: 2, step: 1, reason: { kind: 'completed' } })

    const visionAction = await (ctx.waterfall as (ev: string, p: unknown, fn: () => unknown) => Promise<unknown>)(
      'agent/request-error',
      {
        agent: vision.agent,
        turn: 2,
        step: 2,
        provider: 'mock',
        failure: { code: CONTEXT_WINDOW_EXCEEDED_CODE, message: 'context length exceeded' },
        signal: new AbortController().signal,
      },
      () => undefined,
    )
    expect(visionAction).toEqual({ kind: 'retry' })
    const visionDerived = JSON.stringify(vision.session.deriveMessages())
    expect(visionDerived).toContain('VISION_FRESH_OUTPUT_')
    expect(visionDerived).not.toContain('Ray 无LLM单轮步骤裁剪检查点')
  })

  test('non-byte-limit CONTEXT_WINDOW_EXCEEDED with tiny Stage-1 savings or stateless-ACP reasoning-only drop proceeds to Stage 2/3 while <4KiB no-meter fallback stops at Stage 1', async () => {
    const root = await mkdtemp(join(tmpdir(), 'pm-comp-non-byte-meaningful-'))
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
    provideTokenMeterAndLlm(ctx, {
      'mock/ray-large': 200_000,
      'agy-agent/gemini-pro': 200_000,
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
      episodicRetainRecentNodes: 2,
    })
    const runtime = ctx.personalMemory.episodicRuntime()!

    const appendBalancedStep = (
      session: Session,
      turn: number,
      step: number,
      provider: string,
      model: string,
      callPrefix: string,
      output: string,
    ): void => {
      const s = session as unknown as { append(type: string, data: unknown, opts?: unknown): void }
      const cid = ToolCallId(`${callPrefix}-${step}`)
      s.append('step/start', { turn, step })
      s.append('assistant/message', {
        turn,
        step,
        attemptId: `${callPrefix}-att-${step}`,
        revision: 1,
        message: createAssistantMessage({
          content: [{ type: 'tool-call', id: cid, name: 'bash', arguments: JSON.stringify({ step }) }],
          source: { provider, model },
        }),
      }, { surfaceOp: 'append' })
      s.append('tool/result', {
        turn,
        step,
        message: createToolResultMessage({
          callId: cid,
          content: [{ type: 'text', text: output }],
          isError: false,
        }),
      }, { surfaceOp: 'append' })
      s.append('step/end', { turn, step, reason: { kind: 'completed' } })
    }

    // 1. Non-ACP provider well below token threshold: tiny Stage-1 prior-turn drop (~400B out of ~44KB)
    //    must NOT stop at Stage 1 and MUST proceed to Stage 2 open-turn folding for >=15% savings.
    const stage2Agent = makeAgent('owner-non-byte-stage2', workspace, {}, { provider: 'mock', model: 'ray-large' })
    const s2 = stage2Agent.session as unknown as { append(type: string, data: unknown, opts?: unknown): void }
    s2.append('system/message', { turn: 1, step: 1, message: createSystemMessage('sys') }, { surfaceOp: 'append' })
    appendTurn(stage2Agent.session, 1, `PriorTiny_${'p'.repeat(300)}`, `ReplyTiny_${'r'.repeat(300)}`)
    s2.append('turn/start', { turn: 2 })
    s2.append('user/message', createUserMessage({
      content: [{ type: 'text', text: 'NON_BYTE_OVERFLOW_STAGE2_GOAL' }],
      source: { kind: 'user' },
    }), { surfaceOp: 'append' })
    for (let step = 1; step <= 6; step += 1) {
      appendBalancedStep(
        stage2Agent.session,
        2,
        step,
        'mock',
        'ray-large',
        'nb-s2',
        `NB_S2_STEP_${step}_HEAD_${'M'.repeat(7_000)}_END`,
      )
    }
    const s2BytesBefore = runtime.measureEffectiveSurfaceBytes(stage2Agent.session)
    expect(s2BytesBefore).toBeGreaterThan(40_000)
    const s2Action = await (ctx.waterfall as (ev: string, p: unknown, fn: () => unknown) => Promise<unknown>)(
      'agent/request-error',
      {
        agent: stage2Agent.agent,
        turn: 2,
        step: 7,
        provider: 'mock',
        failure: { code: CONTEXT_WINDOW_EXCEEDED_CODE, message: 'context length exceeded' },
        signal: new AbortController().signal,
      },
      () => undefined,
    )
    expect(s2Action).toEqual({ kind: 'retry' })
    const s2BytesAfter = runtime.measureEffectiveSurfaceBytes(stage2Agent.session)
    expect(s2BytesBefore - s2BytesAfter).toBeGreaterThanOrEqual(Math.floor(s2BytesBefore * 0.15))
    const s2Derived = JSON.stringify(stage2Agent.session.deriveMessages())
    expect(s2Derived).toContain('NON_BYTE_OVERFLOW_STAGE2_GOAL')
    expect(s2Derived).toContain('NB_S2_STEP_6_HEAD_')
    expect(s2Derived).toContain('Ray 无LLM单轮步骤裁剪检查点')
    expect(s2Derived).not.toContain('NB_S2_STEP_1_HEAD_')

    // 2. Single-step open turn with a 7.5KB tool output (below Stage-1 8KB threshold, above Stage-3 4KB tier):
    //    tiny Stage-1 prior-turn drop must fall through Stage 2 (only 1 step) into Stage 3 progressive tightening.
    const stage3Agent = makeAgent('owner-non-byte-stage3', workspace, {}, { provider: 'mock', model: 'ray-large' })
    const s3 = stage3Agent.session as unknown as { append(type: string, data: unknown, opts?: unknown): void }
    s3.append('system/message', { turn: 1, step: 1, message: createSystemMessage('sys') }, { surfaceOp: 'append' })
    appendTurn(stage3Agent.session, 1, `SmallPrior_${'a'.repeat(300)}`, `SmallReply_${'b'.repeat(300)}`)
    s3.append('turn/start', { turn: 2 })
    s3.append('user/message', createUserMessage({
      content: [{ type: 'text', text: 'NON_BYTE_OVERFLOW_STAGE3_GOAL' }],
      source: { kind: 'user' },
    }), { surfaceOp: 'append' })
    appendBalancedStep(
      stage3Agent.session,
      2,
      1,
      'mock',
      'ray-large',
      'nb-s3',
      `SINGLE_STEP_HEAD_${'Z'.repeat(7_500)}_SINGLE_STEP_TAIL`,
    )
    const s3BytesBefore = runtime.measureEffectiveSurfaceBytes(stage3Agent.session)
    expect(s3BytesBefore).toBeGreaterThan(8_000)
    const s3Action = await (ctx.waterfall as (ev: string, p: unknown, fn: () => unknown) => Promise<unknown>)(
      'agent/request-error',
      {
        agent: stage3Agent.agent,
        turn: 2,
        step: 2,
        provider: 'mock',
        failure: { code: CONTEXT_WINDOW_EXCEEDED_CODE, message: 'prompt is too long' },
        signal: new AbortController().signal,
      },
      () => undefined,
    )
    expect(s3Action).toEqual({ kind: 'retry' })
    const s3BytesAfter = runtime.measureEffectiveSurfaceBytes(stage3Agent.session)
    expect(s3BytesBefore - s3BytesAfter).toBeGreaterThanOrEqual(2_048)
    const s3Derived = JSON.stringify(stage3Agent.session.deriveMessages())
    expect(s3Derived).toContain('NON_BYTE_OVERFLOW_STAGE3_GOAL')
    expect(s3Derived).toContain('SINGLE_STEP_HEAD_')
    expect(s3Derived).toContain('SINGLE_STEP_TAIL')
    expect(s3Derived).toContain('episode_recall({ event_seq:')
    expect(s3Derived).not.toContain('Ray 无LLM单轮步骤裁剪检查点')

    // 3. Stateless ACP provider (`agy-agent`) hitting non-byte-limit CONTEXT_WINDOW_EXCEEDED:
    //    Stage 1 drops 60KB of omitted reasoning (huge phantom token drop) plus a tiny ~300B wire-byte drop.
    //    Must NOT treat that as meaningful savings; MUST proceed to Stage 2 for real wire-byte savings.
    const acpAgent = makeAgent('owner-acp-reasoning-loophole', workspace, {}, { provider: 'agy-agent', model: 'gemini-pro' })
    const sa = acpAgent.session as unknown as { append(type: string, data: unknown, opts?: unknown): void }
    sa.append('system/message', { turn: 1, step: 1, message: createSystemMessage('sys') }, { surfaceOp: 'append' })
    sa.append('turn/start', { turn: 1 })
    sa.append('user/message', createUserMessage({
      content: [{ type: 'text', text: `PriorAcp_${'u'.repeat(250)}` }],
      source: { kind: 'user' },
    }), { surfaceOp: 'append' })
    sa.append('assistant/message', {
      turn: 1,
      step: 1,
      attemptId: 'acp-r-1',
      revision: 1,
      message: createAssistantMessage({
        content: [
          { type: 'reasoning', text: 'T'.repeat(60_000) } as never,
          { type: 'text', text: `BriefAcp_${'v'.repeat(250)}` },
        ],
        source: { provider: 'agy-agent', model: 'gemini-pro' },
      }),
    }, { surfaceOp: 'append' })
    sa.append('turn/end', { turn: 1, reason: { kind: 'completed' } })
    sa.append('turn/start', { turn: 2 })
    sa.append('user/message', createUserMessage({
      content: [{ type: 'text', text: 'ACP_NON_BYTE_OVERFLOW_GOAL' }],
      source: { kind: 'user' },
    }), { surfaceOp: 'append' })
    for (let step = 1; step <= 6; step += 1) {
      appendBalancedStep(
        acpAgent.session,
        2,
        step,
        'agy-agent',
        'gemini-pro',
        'acp-nb',
        `ACP_NB_STEP_${step}_HEAD_${'K'.repeat(7_000)}_END`,
      )
    }
    const acpBytesBefore = runtime.measureEffectiveSurfaceBytes(acpAgent.session)
    const acpMeter = ctx.get('tokenMeter' as never) as unknown as { measure(s: Session): { totalTokens: number } }
    expect(acpBytesBefore).toBeGreaterThan(40_000)
    expect(acpMeter.measure(acpAgent.session).totalTokens).toBeGreaterThan(45_000)
    const acpAction = await (ctx.waterfall as (ev: string, p: unknown, fn: () => unknown) => Promise<unknown>)(
      'agent/request-error',
      {
        agent: acpAgent.agent,
        turn: 2,
        step: 7,
        provider: 'agy-agent',
        failure: { code: CONTEXT_WINDOW_EXCEEDED_CODE, message: 'context window exceeded' },
        signal: new AbortController().signal,
      },
      () => undefined,
    )
    expect(acpAction).toEqual({ kind: 'retry' })
    const acpBytesAfter = runtime.measureEffectiveSurfaceBytes(acpAgent.session)
    expect(acpBytesBefore - acpBytesAfter).toBeGreaterThanOrEqual(Math.floor(acpBytesBefore * 0.15))
    const acpDerived = JSON.stringify(acpAgent.session.deriveMessages())
    expect(acpDerived).toContain('ACP_NON_BYTE_OVERFLOW_GOAL')
    expect(acpDerived).toContain('ACP_NB_STEP_6_HEAD_')
    expect(acpDerived).toContain('Ray 无LLM单轮步骤裁剪检查点')
    expect(acpDerived).not.toContain('ACP_NB_STEP_1_HEAD_')

    // 4. Tiny (<4 KiB) surface WITHOUT tokenMeter still treats Stage-1 byte reduction as meaningful
    //    and stops at Stage 1 without folding the trailing open-turn step in Stage 5.
    const noMeterCtx = new Context()
    contexts.push(noMeterCtx)
    await noMeterCtx.plugin(MemorySessionDataService)
    await noMeterCtx.plugin(SessionProjections)
    await noMeterCtx.plugin(SystemPrompt)
    await noMeterCtx.plugin(Tools)
    await noMeterCtx.plugin(NativeToolRegistry)
    await noMeterCtx.plugin(AssistantPolicyService, {
      databasePath: join(root, 'policy-nometer.sqlite'),
      rayHome: join(root, 'ray-home-nometer'),
      proposalMaintenanceIntervalMs: 0,
    })
    await noMeterCtx.assistantPolicy.raySelf!.whenReady()
    await noMeterCtx.plugin(PersonalMemoryService, {
      databasePath: join(root, 'memory-nometer.sqlite'),
      approvalMode: 'delivery-or-headless',
      episodicMaxSurfaceNodes: 64,
      episodicRetainRecentNodes: 2,
    })
    const noMeterRuntime = noMeterCtx.personalMemory.episodicRuntime()!
    const tinyAgent = makeAgent('owner-nometer-tiny', workspace, {}, { provider: 'mock', model: 'ray-large' })
    const st = tinyAgent.session as unknown as { append(type: string, data: unknown, opts?: unknown): void }
    st.append('system/message', { turn: 1, step: 1, message: createSystemMessage('sys') }, { surfaceOp: 'append' })
    appendTurn(tinyAgent.session, 1, `TinyPrior_${'x'.repeat(400)}`, `TinyReply_${'y'.repeat(400)}`)
    st.append('turn/start', { turn: 2 })
    st.append('user/message', createUserMessage({
      content: [{ type: 'text', text: 'TINY_NOMETER_GOAL' }],
      source: { kind: 'user' },
    }), { surfaceOp: 'append' })
    appendBalancedStep(
      tinyAgent.session,
      2,
      1,
      'mock',
      'ray-large',
      'tiny-nm',
      `TINY_TAIL_STEP_${'w'.repeat(900)}_END`,
    )
    const tinyBytesBefore = noMeterRuntime.measureEffectiveSurfaceBytes(tinyAgent.session)
    expect(tinyBytesBefore).toBeLessThan(4_096)
    const tinyAction = await (noMeterCtx.waterfall as (ev: string, p: unknown, fn: () => unknown) => Promise<unknown>)(
      'agent/request-error',
      {
        agent: tinyAgent.agent,
        turn: 2,
        step: 2,
        provider: 'mock',
        failure: { code: CONTEXT_WINDOW_EXCEEDED_CODE, message: 'context window exceeded' },
        signal: new AbortController().signal,
      },
      () => undefined,
    )
    expect(tinyAction).toEqual({ kind: 'retry' })
    const tinyBytesAfter = noMeterRuntime.measureEffectiveSurfaceBytes(tinyAgent.session)
    expect(tinyBytesAfter).toBeLessThan(tinyBytesBefore)
    const tinyDerived = JSON.stringify(tinyAgent.session.deriveMessages())
    expect(tinyDerived).toContain('TINY_NOMETER_GOAL')
    expect(tinyDerived).toContain('TINY_TAIL_STEP_')
    expect(tinyDerived).not.toContain('Ray 无LLM单轮步骤裁剪检查点')
  })

  test('overflow recovery enforces comfortByteTarget <= hardByteTarget, <4KiB metered/ACP savings, switched provider detection, real-progress guard, and recall form preservation', async () => {
    const root = await mkdtemp(join(tmpdir(), 'pm-comp-edge-hardening-'))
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
    provideTokenMeterAndLlm(ctx, {
      'mock/ray-large': 200_000,
      'cli-proxy/auto-all': 200_000,
      'agy-agent/gemini-pro': 200_000,
    })

    const stubCompaction = {
      config: { thresholdRatio: 0.8, headroomTokens: 65_536, maxOverflowRetries: 1, auto: true },
      compactIfNeeded: async () => {
        throw new Error('stub compaction must be coordinated by RayEpisodicRuntime')
      },
      compactPressure: async () => null,
      compactNow: async () => null,
      compactRegion: async () => {
        throw new Error('stub compactRegion must be suppressed')
      },
      summarize: async () => {
        throw new Error('stub summarize must be suppressed')
      },
    }
    ctx.provide('compaction' as never, stubCompaction as never)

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
      episodicRetainRecentNodes: 2,
    })
    const runtime = ctx.personalMemory.episodicRuntime()!

    const appendBalancedStep = (
      session: Session,
      turn: number,
      step: number,
      provider: string,
      model: string,
      callPrefix: string,
      output: string,
    ): void => {
      const s = session as unknown as { append(type: string, data: unknown, opts?: unknown): void }
      const cid = ToolCallId(`${callPrefix}-${step}`)
      s.append('step/start', { turn, step })
      s.append('assistant/message', {
        turn,
        step,
        attemptId: `${callPrefix}-att-${step}`,
        revision: 1,
        message: createAssistantMessage({
          content: [{ type: 'tool-call', id: cid, name: 'bash', arguments: JSON.stringify({ step }) }],
          source: { provider, model },
        }),
      }, { surfaceOp: 'append' })
      s.append('tool/result', {
        turn,
        step,
        message: createToolResultMessage({
          callId: cid,
          content: [{ type: 'text', text: output }],
          isError: false,
        }),
      }, { surfaceOp: 'append' })
      s.append('step/end', { turn, step, reason: { kind: 'completed' } })
    }

    // 1. Byte-limit overflow where hardByteTarget < 4 KiB:
    //    comfortByteTarget MUST stay <= hardByteTarget so Stage 1 dropping from ~10 KB to ~3.7 KB
    //    does NOT exit early while still above hardByteTarget.
    const hardTight = makeAgent('owner-hard-below-4k', workspace, {}, { provider: 'agy-agent', model: 'gemini-pro' })
    const sh = hardTight.session as unknown as { append(type: string, data: unknown, opts?: unknown): void }
    sh.append('system/message', { turn: 1, step: 1, message: createSystemMessage('sys') }, { surfaceOp: 'append' })
    appendTurn(hardTight.session, 1, `PriorBig_${'P'.repeat(3_200)}`, `ReplyBig_${'R'.repeat(3_200)}`)
    sh.append('turn/start', { turn: 2 })
    sh.append('user/message', createUserMessage({
      content: [{ type: 'text', text: 'HARD_TIGHT_GOAL' }],
      source: { kind: 'user' },
    }), { surfaceOp: 'append' })
    appendBalancedStep(hardTight.session, 2, 1, 'agy-agent', 'gemini-pro', 'ht', `HT_STEP_1_${'A'.repeat(1_500)}_END`)
    appendBalancedStep(hardTight.session, 2, 2, 'agy-agent', 'gemini-pro', 'ht', `HT_STEP_2_${'B'.repeat(1_500)}_END`)
    const htBefore = runtime.measureEffectiveSurfaceBytes(hardTight.session)
    expect(htBefore).toBeGreaterThan(9_000)
    expect(htBefore).toBeLessThan(12_000)
    // Make requiredByteCut = (191000 - 184320) + 2048 = 8728, so hardByteTarget < 2500 (< 4096)!
    const htAction = await (ctx.waterfall as (ev: string, p: unknown, fn: () => unknown) => Promise<unknown>)(
      'agent/request-error',
      {
        agent: hardTight.agent,
        turn: 2,
        step: 3,
        provider: 'agy-agent',
        failure: {
          code: CONTEXT_WINDOW_EXCEEDED_CODE,
          message: 'serialized DSH request is 191000 bytes; configured limit is 184320.',
        },
        signal: new AbortController().signal,
      },
      () => undefined,
    )
    expect(htAction).toEqual({ kind: 'retry' })
    const htAfter = runtime.measureEffectiveSurfaceBytes(hardTight.session)
    // Must not stop around ~3.7 KB after Stage 1; must cut down well below 3 KB via Stages 2-5.
    expect(htAfter).toBeLessThan(2_500)
    const htDerived = JSON.stringify(hardTight.session.deriveMessages())
    expect(htDerived).toContain('HARD_TIGHT_GOAL')
    expect(htDerived).toContain('Ray 无LLM单轮步骤裁剪检查点')

    // 2. Small (<4 KiB) metered stateless ACP surface with 0 images:
    //    Stage 1 freeing >60% of wire bytes stops cleanly at Stage 1 without folding the trailing step.
    const smallAcp = makeAgent('owner-small-acp-metered', workspace, {}, { provider: 'agy-agent', model: 'gemini-pro' })
    const ssa = smallAcp.session as unknown as { append(type: string, data: unknown, opts?: unknown): void }
    ssa.append('system/message', { turn: 1, step: 1, message: createSystemMessage('sys') }, { surfaceOp: 'append' })
    appendTurn(smallAcp.session, 1, `SmallAcpPrior_${'x'.repeat(900)}`, `SmallAcpReply_${'y'.repeat(900)}`)
    ssa.append('turn/start', { turn: 2 })
    ssa.append('user/message', createUserMessage({
      content: [{ type: 'text', text: 'SMALL_ACP_GOAL' }],
      source: { kind: 'user' },
    }), { surfaceOp: 'append' })
    appendBalancedStep(smallAcp.session, 2, 1, 'agy-agent', 'gemini-pro', 'sa', `SMALL_ACP_TAIL_${'t'.repeat(500)}_END`)
    const smallAcpBefore = runtime.measureEffectiveSurfaceBytes(smallAcp.session)
    expect(smallAcpBefore).toBeLessThan(4_096)
    const smallAcpAction = await (ctx.waterfall as (ev: string, p: unknown, fn: () => unknown) => Promise<unknown>)(
      'agent/request-error',
      {
        agent: smallAcp.agent,
        turn: 2,
        step: 2,
        provider: 'agy-agent',
        failure: { code: CONTEXT_WINDOW_EXCEEDED_CODE, message: 'context window exceeded' },
        signal: new AbortController().signal,
      },
      () => undefined,
    )
    expect(smallAcpAction).toEqual({ kind: 'retry' })
    const smallAcpDerived = JSON.stringify(smallAcp.session.deriveMessages())
    expect(smallAcpDerived).toContain('SMALL_ACP_GOAL')
    expect(smallAcpDerived).toContain('SMALL_ACP_TAIL_')
    expect(smallAcpDerived).not.toContain('Ray 无LLM单轮步骤裁剪检查点')

    // 3. Small (<4 KiB) non-ACP surface with tokensBefore < 512:
    //    Stage 1 freeing >50% of bytes/tokens stops at Stage 1 without over-pruning into Stage 5.
    const lowTok = makeAgent('owner-low-token-non-acp', workspace, {}, { provider: 'mock', model: 'ray-large' })
    const slt = lowTok.session as unknown as { append(type: string, data: unknown, opts?: unknown): void }
    slt.append('system/message', { turn: 1, step: 1, message: createSystemMessage('sys') }, { surfaceOp: 'append' })
    appendTurn(lowTok.session, 1, `LowTokP_${'p'.repeat(300)}`, `LowTokR_${'r'.repeat(300)}`)
    slt.append('turn/start', { turn: 2 })
    slt.append('user/message', createUserMessage({
      content: [{ type: 'text', text: 'LOW_TOK_GOAL' }],
      source: { kind: 'user' },
    }), { surfaceOp: 'append' })
    appendBalancedStep(lowTok.session, 2, 1, 'mock', 'ray-large', 'lt', `LOW_TOK_TAIL_${'w'.repeat(150)}_END`)
    const ltMeter = ctx.get('tokenMeter' as never) as unknown as { measure(s: Session): { totalTokens: number } }
    expect(ltMeter.measure(lowTok.session).totalTokens).toBeLessThan(512)
    expect(runtime.measureEffectiveSurfaceBytes(lowTok.session)).toBeLessThan(4_096)
    const ltAction = await (ctx.waterfall as (ev: string, p: unknown, fn: () => unknown) => Promise<unknown>)(
      'agent/request-error',
      {
        agent: lowTok.agent,
        turn: 2,
        step: 2,
        provider: 'mock',
        failure: { code: CONTEXT_WINDOW_EXCEEDED_CODE, message: 'context length exceeded' },
        signal: new AbortController().signal,
      },
      () => undefined,
    )
    expect(ltAction).toEqual({ kind: 'retry' })
    const ltDerived = JSON.stringify(lowTok.session.deriveMessages())
    expect(ltDerived).toContain('LOW_TOK_GOAL')
    expect(ltDerived).toContain('LOW_TOK_TAIL_')
    expect(ltDerived).not.toContain('Ray 无LLM单轮步骤裁剪检查点')

    // 4. Switched provider (`payload.provider === 'agy-agent'` when stale `requestHeader` & `agent.options`
    //    are still `'cli-proxy'`): must recognize stateless ACP and NOT stop at Stage 1 on a 60 KB
    //    omitted reasoning drop + tiny wire text.
    const switchedReqErr = makeAgent('owner-switched-req-err', workspace, {}, { provider: 'cli-proxy', model: 'auto-all' })
    const ssw = switchedReqErr.session as unknown as { append(type: string, data: unknown, opts?: unknown): void }
    ssw.append('request/header', { epoch: 1, header: { config: { provider: 'cli-proxy', model: 'auto-all' } } })
    ssw.append('system/message', { turn: 1, step: 1, message: createSystemMessage('sys') }, { surfaceOp: 'append' })
    ssw.append('turn/start', { turn: 1 })
    ssw.append('user/message', createUserMessage({ content: [{ type: 'text', text: `SwP_${'a'.repeat(200)}` }], source: { kind: 'user' } }), { surfaceOp: 'append' })
    ssw.append('assistant/message', {
      turn: 1,
      step: 1,
      attemptId: 'sw-r-1',
      revision: 1,
      message: createAssistantMessage({
        content: [
          { type: 'reasoning', text: 'R'.repeat(60_000) } as never,
          { type: 'text', text: `SwR_${'b'.repeat(200)}` },
        ],
        source: { provider: 'cli-proxy', model: 'auto-all' },
      }),
    }, { surfaceOp: 'append' })
    ssw.append('turn/end', { turn: 1, reason: { kind: 'completed' } })
    ssw.append('turn/start', { turn: 2 })
    ssw.append('user/message', createUserMessage({ content: [{ type: 'text', text: 'SWITCHED_PROVIDER_GOAL' }], source: { kind: 'user' } }), { surfaceOp: 'append' })
    for (let step = 1; step <= 6; step += 1) {
      appendBalancedStep(switchedReqErr.session, 2, step, 'agy-agent', 'gemini-pro', 'sw', `SW_STEP_${step}_${'Q'.repeat(7_000)}_END`)
    }
    const swBefore = runtime.measureEffectiveSurfaceBytes(switchedReqErr.session)
    const swAction = await (ctx.waterfall as (ev: string, p: unknown, fn: () => unknown) => Promise<unknown>)(
      'agent/request-error',
      {
        agent: switchedReqErr.agent,
        turn: 2,
        step: 7,
        provider: 'agy-agent',
        failure: { code: CONTEXT_WINDOW_EXCEEDED_CODE, message: 'context window exceeded' },
        signal: new AbortController().signal,
      },
      () => undefined,
    )
    expect(swAction).toEqual({ kind: 'retry' })
    const swAfter = runtime.measureEffectiveSurfaceBytes(switchedReqErr.session)
    expect(swBefore - swAfter).toBeGreaterThanOrEqual(Math.floor(swBefore * 0.15))
    expect(JSON.stringify(switchedReqErr.session.deriveMessages())).toContain('Ray 无LLM单轮步骤裁剪检查点')

    // 5. Direct `compactIfNeeded('context-overflow')` after `/model` switch (`agent.model.current()` -> agy-agent,
    //    stale `requestHeader` -> cli-proxy): also rejects phantom reasoning drop and proceeds to Stage 2.
    const switchedDirect = makeAgent('owner-switched-direct', workspace, {}, { provider: 'cli-proxy', model: 'auto-all' })
    ;(switchedDirect.agent as unknown as { model: { current(): { provider: string; model: string } } }).model = {
      current: () => ({ provider: 'agy-agent', model: 'gemini-pro' }),
    }
    const ssd = switchedDirect.session as unknown as { append(type: string, data: unknown, opts?: unknown): void }
    ssd.append('request/header', { epoch: 1, header: { config: { provider: 'cli-proxy', model: 'auto-all' } } })
    ssd.append('system/message', { turn: 1, step: 1, message: createSystemMessage('sys') }, { surfaceOp: 'append' })
    ssd.append('turn/start', { turn: 1 })
    ssd.append('user/message', createUserMessage({ content: [{ type: 'text', text: `SdP_${'a'.repeat(200)}` }], source: { kind: 'user' } }), { surfaceOp: 'append' })
    ssd.append('assistant/message', {
      turn: 1,
      step: 1,
      attemptId: 'sd-r-1',
      revision: 1,
      message: createAssistantMessage({
        content: [
          { type: 'reasoning', text: 'R'.repeat(60_000) } as never,
          { type: 'text', text: `SdR_${'b'.repeat(200)}` },
        ],
        source: { provider: 'cli-proxy', model: 'auto-all' },
      }),
    }, { surfaceOp: 'append' })
    ssd.append('turn/end', { turn: 1, reason: { kind: 'completed' } })
    ssd.append('turn/start', { turn: 2 })
    ssd.append('user/message', createUserMessage({ content: [{ type: 'text', text: 'DIRECT_COMPACT_GOAL' }], source: { kind: 'user' } }), { surfaceOp: 'append' })
    for (let step = 1; step <= 6; step += 1) {
      appendBalancedStep(switchedDirect.session, 2, step, 'agy-agent', 'gemini-pro', 'sd', `SD_STEP_${step}_${'W'.repeat(7_000)}_END`)
    }
    const sdBefore = runtime.measureEffectiveSurfaceBytes(switchedDirect.session)
    const comp = ctx.get('compaction' as never) as unknown as {
      compactIfNeeded(agent: Agent, trigger: 'pressure' | 'context-overflow', signal: AbortSignal): Promise<unknown>
    }
    await comp.compactIfNeeded(switchedDirect.agent, 'context-overflow', new AbortController().signal)
    const sdAfter = runtime.measureEffectiveSurfaceBytes(switchedDirect.session)
    expect(sdBefore - sdAfter).toBeGreaterThanOrEqual(Math.floor(sdBefore * 0.15))
    expect(JSON.stringify(switchedDirect.session.deriveMessages())).toContain('Ray 无LLM单轮步骤裁剪检查点')

    // 6. `madeRealProgress` in `agent/request-error` does NOT burn a retry on stateless ACP
    //    when only omitted reasoning was dropped (wire bytes did not shrink, 0 images removed).
    const phantomOnly = makeAgent('owner-acp-phantom-no-retry', workspace, {}, { provider: 'agy-agent', model: 'gemini-pro' })
    const sp = phantomOnly.session as unknown as { append(type: string, data: unknown, opts?: unknown): void }
    sp.append('system/message', { turn: 1, step: 1, message: createSystemMessage('sys') }, { surfaceOp: 'append' })
    sp.append('turn/start', { turn: 1 })
    sp.append('user/message', createUserMessage({ content: [{ type: 'text', text: 'hi' }], source: { kind: 'user' } }), { surfaceOp: 'append' })
    sp.append('assistant/message', {
      turn: 1,
      step: 1,
      attemptId: 'ph-1',
      revision: 1,
      message: createAssistantMessage({
        content: [{ type: 'reasoning', text: 'T'.repeat(60_000) } as never],
        source: { provider: 'cli-proxy', model: 'auto-all' },
      }),
    }, { surfaceOp: 'append' })
    sp.append('turn/end', { turn: 1, reason: { kind: 'completed' } })
    sp.append('turn/start', { turn: 2 })
    sp.append('user/message', createUserMessage({ content: [{ type: 'text', text: 'still short' }], source: { kind: 'user' } }), { surfaceOp: 'append' })
    const phBytesBefore = runtime.measureEffectiveSurfaceBytes(phantomOnly.session)
    const phAction = await (ctx.waterfall as (ev: string, p: unknown, fn: () => unknown) => Promise<unknown>)(
      'agent/request-error',
      {
        agent: phantomOnly.agent,
        turn: 2,
        step: 1,
        provider: 'agy-agent',
        failure: { code: CONTEXT_WINDOW_EXCEEDED_CODE, message: 'context window exceeded' },
        signal: new AbortController().signal,
      },
      () => undefined,
    )
    expect(runtime.measureEffectiveSurfaceBytes(phantomOnly.session)).toBeGreaterThanOrEqual(phBytesBefore)
    expect(phAction).toBeUndefined()

    // 7. No-tokenMeter image-only drop still counts as real progress and retries without folding trailing step.
    const noMeterCtx = new Context()
    contexts.push(noMeterCtx)
    await noMeterCtx.plugin(MemorySessionDataService)
    await noMeterCtx.plugin(SessionProjections)
    await noMeterCtx.plugin(SystemPrompt)
    await noMeterCtx.plugin(Tools)
    await noMeterCtx.plugin(NativeToolRegistry)
    await noMeterCtx.plugin(AssistantPolicyService, {
      databasePath: join(root, 'policy-nometer-img.sqlite'),
      rayHome: join(root, 'ray-home-nometer-img'),
      proposalMaintenanceIntervalMs: 0,
    })
    await noMeterCtx.assistantPolicy.raySelf!.whenReady()
    await noMeterCtx.plugin(PersonalMemoryService, {
      databasePath: join(root, 'memory-nometer-img.sqlite'),
      approvalMode: 'delivery-or-headless',
      episodicMaxSurfaceNodes: 64,
      episodicRetainRecentNodes: 2,
    })
    const imgOnly = makeAgent('owner-nometer-img-only', workspace, {}, { provider: 'agy-agent', model: 'gemini-pro' })
    const si = imgOnly.session as unknown as { append(type: string, data: unknown, opts?: unknown): void }
    si.append('system/message', { turn: 1, step: 1, message: createSystemMessage('sys') }, { surfaceOp: 'append' })
    si.append('turn/start', { turn: 1 })
    si.append('user/message', createUserMessage({
      content: [{ type: 'image', attachment: { attachmentId: AttachmentId('nm-img-1'), mediaType: 'image/png', bytes: 250_000, width: 1024, height: 1024 } }],
      source: { kind: 'user' },
    }), { surfaceOp: 'append' })
    si.append('assistant/message', {
      turn: 1,
      step: 1,
      attemptId: 'nm-img-a1',
      revision: 1,
      message: createAssistantMessage({ content: [{ type: 'text', text: 'ok' }], source: { provider: 'agy-agent', model: 'gemini-pro' } }),
    }, { surfaceOp: 'append' })
    si.append('turn/end', { turn: 1, reason: { kind: 'completed' } })
    si.append('turn/start', { turn: 2 })
    si.append('user/message', createUserMessage({ content: [{ type: 'text', text: 'IMG_NOMETER_GOAL' }], source: { kind: 'user' } }), { surfaceOp: 'append' })
    appendBalancedStep(imgOnly.session, 2, 1, 'agy-agent', 'gemini-pro', 'nmi', `IMG_NOMETER_TAIL_${'V'.repeat(1_200)}_END`)
    const imgAction = await (noMeterCtx.waterfall as (ev: string, p: unknown, fn: () => unknown) => Promise<unknown>)(
      'agent/request-error',
      {
        agent: imgOnly.agent,
        turn: 2,
        step: 2,
        provider: 'agy-agent',
        failure: { code: CONTEXT_WINDOW_EXCEEDED_CODE, message: 'context window exceeded' },
        signal: new AbortController().signal,
      },
      () => undefined,
    )
    expect(imgAction).toEqual({ kind: 'retry' })
    const imgDerived = JSON.stringify(imgOnly.session.deriveMessages())
    expect(imgDerived).toContain('IMG_NOMETER_GOAL')
    expect(imgDerived).toContain('IMG_NOMETER_TAIL_')
    expect(imgDerived).not.toContain('Ray 无LLM单轮步骤裁剪检查点')

    // 8. Collapsing a superseded `ray-episodic` (`form: 'recall'`) message preserves `form: 'recall'`
    //    (without `tainted: true`) so `measureEffectiveSurfaceBytes` does NOT inflate by +180B.
    const recallAgent = makeAgent('owner-recall-collapse-form', workspace, {}, { provider: 'agy-agent', model: 'gemini-pro' })
    const sr = recallAgent.session as unknown as { append(type: string, data: unknown, opts?: unknown): void }
    sr.append('system/message', { turn: 1, step: 1, message: createSystemMessage('sys') }, { surfaceOp: 'append' })
    sr.append('turn/start', { turn: 1 })
    sr.append('user/message', createUserMessage({
      content: [{ type: 'text', text: `OLD_RECALL_${'X'.repeat(3_000)}` }],
      source: { kind: 'ray-episodic', form: 'recall', episodeIds: ['ep-old'], tainted: true, taintSource: 'recalled-episode' },
    }), { surfaceOp: 'append' })
    sr.append('user/message', createUserMessage({ content: [{ type: 'text', text: 'Turn 1' }], source: { kind: 'user' } }), { surfaceOp: 'append' })
    sr.append('assistant/message', {
      turn: 1,
      step: 1,
      attemptId: 'rc-1',
      revision: 1,
      message: createAssistantMessage({ content: [{ type: 'text', text: 'Ack 1' }], source: { provider: 'agy-agent', model: 'gemini-pro' } }),
    }, { surfaceOp: 'append' })
    sr.append('turn/end', { turn: 1, reason: { kind: 'completed' } })
    sr.append('turn/start', { turn: 2 })
    sr.append('user/message', createUserMessage({
      content: [{ type: 'text', text: `NEW_RECALL_${'Y'.repeat(3_000)}` }],
      source: { kind: 'ray-episodic', form: 'recall', episodeIds: ['ep-new'] },
    }), { surfaceOp: 'append' })
    sr.append('user/message', createUserMessage({ content: [{ type: 'text', text: 'Turn 2' }], source: { kind: 'user' } }), { surfaceOp: 'append' })
    sr.append('assistant/message', {
      turn: 2,
      step: 1,
      attemptId: 'rc-2',
      revision: 1,
      message: createAssistantMessage({ content: [{ type: 'text', text: 'Ack 2' }], source: { provider: 'agy-agent', model: 'gemini-pro' } }),
    }, { surfaceOp: 'append' })
    sr.append('turn/end', { turn: 2, reason: { kind: 'completed' } })
    const bytesBeforeCollapse = runtime.measureEffectiveSurfaceBytes(recallAgent.session)
    await (ctx.waterfall as (ev: string, p: unknown, fn: () => unknown) => Promise<unknown>)(
      'agent/pre-step',
      {
        agent: recallAgent.agent,
        messages: [createUserMessage({ content: [{ type: 'text', text: 'Turn 3' }], source: { kind: 'user' } })],
        turn: 3,
        step: 1,
        modelSelection: { provider: 'agy-agent', model: 'gemini-pro' },
        signal: new AbortController().signal,
      },
      () => ({ kind: 'enter', messages: [] }),
    )
    const bytesAfterCollapse = runtime.measureEffectiveSurfaceBytes(recallAgent.session)
    expect(bytesAfterCollapse).toBeLessThanOrEqual(bytesBeforeCollapse)
    const recallMsgs = recallAgent.session.deriveMessages().filter(
      m => m.role === 'user' && (m.source as { kind?: unknown } | undefined)?.kind === 'ray-episodic',
    )
    expect(recallMsgs).toHaveLength(2)
    expect((recallMsgs[0]!.source as { form?: unknown; tainted?: unknown }).form).toBe('recall')
    expect((recallMsgs[0]!.source as { form?: unknown; tainted?: unknown }).tainted).toBeUndefined()
    expect(JSON.stringify(recallMsgs[0]!.content)).toContain('Ray 情景记忆召回已折叠')
  })

  test('cooperates with agy-agent non-lossy compaction, avoids step-amnesia & pre-view truncation, protects newest runtime-context, enriches checkpoints without meta-recall, unwraps meta-recall chains, and exposes max_chars cap metadata', async () => {
    const root = await mkdtemp(join(tmpdir(), 'pm-comp-turn11-regression-'))
    roots.push(root)
    const rayHome = join(root, 'ray-home')
    const workspace = join(root, 'ws')
    const ctx = new Context()
    contexts.push(ctx)

    await ctx.plugin(MemorySessionDataService)
    await ctx.plugin(SessionProjections)
    await ctx.plugin(SessionStore)
    await ctx.plugin(SystemPrompt)
    await ctx.plugin(Tools)
    await ctx.plugin(NativeToolRegistry)
    provideTokenMeterAndLlm(ctx, { 'agy-agent/gemini-4-hydrogen': 200_000 })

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
      episodicRetainRecentNodes: 16,
    })
    const runtime = ctx.personalMemory.episodicRuntime()!
    const sessionData = ctx.get('sessionData' as never) as unknown as MemorySessionDataService

    const makeSessionWithStore = (id: string) => {
      const sid = SessionId(id)
      const session = Session.fromData(sessionData.replayDecodedLog({
        header: {
          version: SESSION_FORMAT_VERSION,
          id: sid,
          createdAt: 1,
          isSeeded: false,
          cwd: workspace,
          agentPreset: 'standard',
        },
        events: [],
        inheritedEventCount: SessionLogOffset(0),
        eventState: 'detached',
      }), { mode: 'create' })
      const agent: Agent = {
        id: sid,
        options: { provider: 'agy-agent', model: 'gemini-4-hydrogen' },
        session,
        inbox: createInboxStub(),
        ctx: new Context(),
        status: 'idle',
        model: { current: () => ({ provider: 'agy-agent', model: 'gemini-4-hydrogen' }), select: () => {} },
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

    const realisticTools = Array.from({ length: 122 }, (_, i) => ({
      name: `tool_${String(i).padStart(3, '0')}`,
      description: `Detailed tool ${i} description explaining when and how to invoke it safely across workspaces.`,
      parameters: {
        $schema: 'https://json-schema.org/draft/2020-12/schema',
        type: 'object',
        required: ['target'],
        properties: {
          target: { type: 'string', description: `Target path or query for tool ${i}` },
          mode: { type: 'string', enum: ['read', 'inspect'], description: 'Execution mode' },
        },
      },
    }))
    const skillEntries = Array.from({ length: 56 }, (_, i) => ({
      name: `skill-${String(i).padStart(2, '0')}`,
      description: `Detailed operational guide for skill ${i} including examples and safety rules. ${'Details. '.repeat(35)}`,
    }))
    const skillCatalogText = [
      '<system-reminder>',
      'A skill is a reusable set of task-specific instructions. The following skills are available in this session:',
      '',
      '<available_skills>',
      ...skillEntries.map(e => `- \`${e.name}\`: ${e.description}`),
      '</available_skills>',
      '</system-reminder>',
    ].join('\n')

    // 1. Calibrated agy-agent budget with 122 tools + 56-entry skill catalog unlocks >150 KB
    //    (cooperating with traex-acp-provider skill-catalog & tool compaction) AND mid-turn
    //    pruning collapses Step-1 unsolicited recall + tightens older tool results in a single
    //    pass BEFORE trimming fresh trailing outputs or folding steps!
    const multiStep = makeSessionWithStore('owner-turn11-multistep')
    const ms = multiStep.session as unknown as { append(type: string, data: unknown, opts?: unknown): { seq: SessionSeq } }
    ms.append('request/header', {
      header: { config: { provider: 'agy-agent', model: 'gemini-4-hydrogen' }, tools: realisticTools },
      reason: 'initial',
    })
    ms.append('system/message', { turn: 1, step: 1, message: createSystemMessage('S'.repeat(8_500)) }, { surfaceOp: 'append' })
    ms.append('turn/start', { turn: 1 })
    ms.append('user/message', createUserMessage({
      content: [{ type: 'text', text: skillCatalogText }],
      source: { kind: 'skill-catalog', form: 'catalog', update: true, entries: skillEntries } as never,
    }), { surfaceOp: 'append' })
    ms.append('user/message', createUserMessage({
      content: [{ type: 'text', text: `<system-reminder>${'R'.repeat(11_000)}</system-reminder>` }],
      source: { kind: 'runtime-context', form: 'snapshot', sections: [{ name: 'ctx', text: 'R'.repeat(11_000) }] } as never,
    }), { surfaceOp: 'append' })
    ms.append('user/message', createUserMessage({
      content: [{ type: 'text', text: `UNSOLICITED_STEP1_RECALL_${'U'.repeat(4_500)}` }],
      source: { kind: 'ray-episodic', form: 'recall', episodeIds: ['ep-prev'] },
    }), { surfaceOp: 'append' })
    ms.append('user/message', createUserMessage({
      content: [{ type: 'text', text: 'Inspect orca upgrade and Lark bot setup' }],
      source: { kind: 'user' },
    }), { surfaceOp: 'append' })

    // Append 4 earlier steps with 5.5 KB outputs (total eff ~140 KB: ABOVE old ~125 KB cap,
    // BELOW calibrated ~155+ KB budget -> MUST trigger ZERO Ray pruning!).
    for (let step = 1; step <= 4; step += 1) {
      ms.append('step/start', { turn: 1, step })
      const calls = Array.from({ length: 4 }, (_, k) => ({
        type: 'tool-call' as const,
        id: ToolCallId(`ms-s${step}-c${k}`),
        name: 'read',
        arguments: JSON.stringify({ file_path: `/workspace/file-${step}-${k}.log`, offset: k * 100 + 1, limit: 100 }),
      }))
      ms.append('assistant/message', {
        turn: 1,
        step,
        attemptId: `ms-a-${step}`,
        revision: 1,
        message: createAssistantMessage({ content: calls, source: { provider: 'agy-agent', model: 'gemini-4-hydrogen' } }),
      }, { surfaceOp: 'append' })
      for (let k = 0; k < 4; k += 1) {
        ms.append('tool/result', {
          turn: 1,
          step,
          message: createToolResultMessage({
            callId: ToolCallId(`ms-s${step}-c${k}`),
            content: [{ type: 'text', text: `OLDER_S${step}_C${k}_${'O'.repeat(5_500)}_TAIL` }],
            isError: false,
          }),
          // Include tool-private meta to verify DSH assertToolResultRewrite stays valid!
          meta: { filePath: `/workspace/file-${step}-${k}.log`, lineCount: 100 },
        }, { surfaceOp: 'append' })
      }
      ms.append('step/end', { turn: 1, step, reason: { kind: 'completed' } })
    }
    const effWithinCalibratedBudget = runtime.measureEffectiveSurfaceBytes(multiStep.session)
    expect(effWithinCalibratedBudget).toBeGreaterThan(135_000)
    expect(effWithinCalibratedBudget).toBeLessThan(155_000)
    await (ctx.waterfall as (ev: string, p: unknown, fn: () => unknown) => Promise<unknown>)(
      'agent/pre-step',
      {
        agent: multiStep.agent,
        messages: [],
        turn: 1,
        step: 5,
        modelSelection: { provider: 'agy-agent', model: 'gemini-4-hydrogen' },
        signal: new AbortController().signal,
      },
      () => ({ kind: 'enter', messages: [] }),
    )
    // Calibrated budget cooperates with traex-acp-provider compaction: 0 Ray prunes at ~140 KB!
    expect(multiStep.session.snapshotEvents().some(e => e.type === 'compaction/prune')).toBe(false)

    // Now append Step 5 (pushing past calibrated budget) + Step 6 fresh 18 KB read output
    for (const step of [5]) {
      ms.append('step/start', { turn: 1, step })
      const calls = Array.from({ length: 4 }, (_, k) => ({
        type: 'tool-call' as const,
        id: ToolCallId(`ms-s${step}-c${k}`),
        name: 'read',
        arguments: JSON.stringify({ file_path: `/workspace/file-${step}-${k}.log`, offset: k * 100 + 1, limit: 100 }),
      }))
      ms.append('assistant/message', {
        turn: 1,
        step,
        attemptId: `ms-a-${step}`,
        revision: 1,
        message: createAssistantMessage({ content: calls, source: { provider: 'agy-agent', model: 'gemini-4-hydrogen' } }),
      }, { surfaceOp: 'append' })
      for (let k = 0; k < 4; k += 1) {
        ms.append('tool/result', {
          turn: 1,
          step,
          message: createToolResultMessage({
            callId: ToolCallId(`ms-s${step}-c${k}`),
            content: [{ type: 'text', text: `OLDER_S${step}_C${k}_${'O'.repeat(5_500)}_TAIL` }],
            isError: false,
          }),
          meta: { filePath: `/workspace/file-${step}-${k}.log`, lineCount: 100 },
        }, { surfaceOp: 'append' })
      }
      ms.append('step/end', { turn: 1, step, reason: { kind: 'completed' } })
    }
    // Step 6 fresh trailing read output (18 KB) — MUST survive 100% verbatim!
    ms.append('step/start', { turn: 1, step: 6 })
    const freshCallId = ToolCallId('ms-s6-fresh')
    ms.append('assistant/message', {
      turn: 1,
      step: 6,
      attemptId: 'ms-a-6',
      revision: 1,
      message: createAssistantMessage({
        content: [{ type: 'tool-call', id: freshCallId, name: 'read', arguments: JSON.stringify({ file_path: '/tmp/fresh.log', offset: 1, limit: 400 }) }],
        source: { provider: 'agy-agent', model: 'gemini-4-hydrogen' },
      }),
    }, { surfaceOp: 'append' })
    const freshOutput = `FRESH_STEP6_START_${'F'.repeat(18_000)}_FRESH_STEP6_END`
    ms.append('tool/result', {
      turn: 1,
      step: 6,
      message: createToolResultMessage({
        callId: freshCallId,
        content: [{ type: 'text', text: freshOutput }],
        isError: false,
      }),
      meta: { filePath: '/tmp/fresh.log', lineCount: 400 },
    }, { surfaceOp: 'append' })
    ms.append('step/end', { turn: 1, step: 6, reason: { kind: 'completed' } })

    const effBeforeMs = runtime.measureEffectiveSurfaceBytes(multiStep.session)
    expect(effBeforeMs).toBeGreaterThan(175_000)

    await (ctx.waterfall as (ev: string, p: unknown, fn: () => unknown) => Promise<unknown>)(
      'agent/pre-step',
      {
        agent: multiStep.agent,
        messages: [],
        turn: 1,
        step: 7,
        modelSelection: { provider: 'agy-agent', model: 'gemini-4-hydrogen' },
        signal: new AbortController().signal,
      },
      () => ({ kind: 'enter', messages: [] }),
    )

    const effAfterMs = runtime.measureEffectiveSurfaceBytes(multiStep.session)
    expect(effAfterMs).toBeLessThanOrEqual(162_000)

    const msDerived = JSON.stringify(multiStep.session.deriveMessages())
    // (a) Unsolicited Step-1 recall collapsed mid-turn
    expect(msDerived).toContain('Ray 情景记忆召回已折叠')
    expect(msDerived).not.toContain('UNSOLICITED_STEP1_RECALL_')
    // (b) Fresh Step 6 output stayed 100% verbatim (zero pre-view truncation!)
    expect(msDerived).toContain(freshOutput)
    // (c) ALL 6 assistant steps stayed visible (zero open-turn checkpoint amnesia!)
    const visibleAssistantSteps = multiStep.session.surface.nodes.filter(
      s => multiStep.session.eventAt(s)?.type === 'assistant/message',
    )
    expect(visibleAssistantSteps).toHaveLength(6)
    expect(msDerived).not.toContain('Ray 无LLM单轮步骤裁剪检查点')
    // (d) Single-shot tier selection: each older pruned tool result replaced AT MOST ONCE (not 4-5 cascades!)
    const replaceCounts = new Map<number, number>()
    for (const ev of multiStep.session.snapshotEvents()) {
      if (ev.type === 'tool/result' && typeof ev.surfaceOp === 'object' && ev.surfaceOp.op === 'replace') {
        const orig = Number(ev.surfaceOp.startSeq)
        replaceCounts.set(orig, (replaceCounts.get(orig) ?? 0) + 1)
      }
    }
    expect(replaceCounts.size).toBeGreaterThan(0)
    for (const count of replaceCounts.values()) {
      expect(count).toBe(1)
    }

    // 2. Open-turn folding protects multiple recent assistant steps by step count (even with
    //    10 parallel tool calls per step!), preserves the newest runtime-context snapshot,
    //    excludes episode_recall / memory_read_evidence from checkpoints, and attaches compact
    //    sanitized target hints to recallable tool entries.
    const foldAgent = makeSessionWithStore('owner-turn11-fold-hints')
    const fsSess = foldAgent.session as unknown as { append(type: string, data: unknown, opts?: unknown): { seq: SessionSeq } }
    fsSess.append('system/message', { turn: 1, step: 1, message: createSystemMessage('sys') }, { surfaceOp: 'append' })
    fsSess.append('turn/start', { turn: 1 })
    fsSess.append('user/message', createUserMessage({
      content: [{ type: 'text', text: 'OPEN_TURN_FOLD_GOAL' }],
      source: { kind: 'user' },
    }), { surfaceOp: 'append' })
    // Legacy prior checkpoint carrying meta-recall entries that MUST be filtered on merge!
    fsSess.append('user/message', createUserMessage({
      content: [{ type: 'text', text: '[Ray 无LLM单轮步骤裁剪检查点｜legacy]' }],
      source: {
        kind: 'ray-episodic',
        form: 'open-turn-checkpoint',
        episodeIds: [],
        prunedSteps: 1,
        prunedToolCalls: 2,
        prunedToolSeqs: ['seq=1(episode_recall)', 'seq=2(memory_read_evidence)', 'seq=3(read) legacy.json'],
      },
    }), { surfaceOp: 'append' })
    // Superseded runtime-context before Step 1
    fsSess.append('user/message', createUserMessage({
      content: [{ type: 'text', text: '<system-reminder>STALE_RC</system-reminder>' }],
      source: { kind: 'runtime-context', form: 'snapshot', sections: [{ name: 's', text: 'stale' }] } as never,
    }), { surfaceOp: 'append' })

    // Step 1: read (with offset/limit), bash (with unsafe chars), glob, grep, episode_recall, memory_read_evidence
    fsSess.append('step/start', { turn: 1, step: 1 })
    const cRead = ToolCallId('fh-read')
    const cBash = ToolCallId('fh-bash')
    const cGlob = ToolCallId('fh-glob')
    const cGrep = ToolCallId('fh-grep')
    const cMetaEr = ToolCallId('fh-meta-er')
    const cMetaEv = ToolCallId('fh-meta-ev')
    fsSess.append('assistant/message', {
      turn: 1,
      step: 1,
      attemptId: 'fh-1',
      revision: 1,
      message: createAssistantMessage({
        content: [
          { type: 'tool-call', id: cRead, name: 'read', arguments: JSON.stringify({ file_path: '/data00/orca/orcad-active.json', offset: 401, limit: 400 }) },
          { type: 'tool-call', id: cBash, name: 'bash', arguments: JSON.stringify({ description: 'Check <orca>\nstatus (active)', command: 'orca status' }) },
          { type: 'tool-call', id: cGlob, name: 'glob', arguments: JSON.stringify({ path: '/data00/orca-server', pattern: '*.json' }) },
          { type: 'tool-call', id: cGrep, name: 'grep', arguments: JSON.stringify({ path: '/data00/orcad', pattern: 'feishu|lark' }) },
          { type: 'tool-call', id: cMetaEr, name: 'episode_recall', arguments: JSON.stringify({ event_seq: 99 }) },
          { type: 'tool-call', id: cMetaEv, name: 'memory_read_evidence', arguments: JSON.stringify({ reference: 'dsh-evidence:v1:abc' }) },
        ],
        source: { provider: 'agy-agent', model: 'gemini-4-hydrogen' },
      }),
    }, { surfaceOp: 'append' })
    const evRead = fsSess.append('tool/result', {
      turn: 1,
      step: 1,
      message: createToolResultMessage({ callId: cRead, content: [{ type: 'text', text: `READ_BODY_${'R'.repeat(3_000)}` }], isError: false }),
    }, { surfaceOp: 'append' })
    const evBash = fsSess.append('tool/result', {
      turn: 1,
      step: 1,
      message: createToolResultMessage({ callId: cBash, content: [{ type: 'text', text: `BASH_BODY_${'B'.repeat(3_000)}` }], isError: false }),
    }, { surfaceOp: 'append' })
    const evGlob = fsSess.append('tool/result', {
      turn: 1,
      step: 1,
      message: createToolResultMessage({ callId: cGlob, content: [{ type: 'text', text: 'a.json\nb.json' }], isError: false }),
    }, { surfaceOp: 'append' })
    const evGrep = fsSess.append('tool/result', {
      turn: 1,
      step: 1,
      message: createToolResultMessage({ callId: cGrep, content: [{ type: 'text', text: 'hit: feishu' }], isError: false }),
    }, { surfaceOp: 'append' })
    const evMetaEr = fsSess.append('tool/result', {
      turn: 1,
      step: 1,
      message: createToolResultMessage({ callId: cMetaEr, content: [{ type: 'text', text: '{"toolOutput":{"status":"available"}}' }], isError: false }),
    }, { surfaceOp: 'append' })
    const evMetaEv = fsSess.append('tool/result', {
      turn: 1,
      step: 1,
      message: createToolResultMessage({ callId: cMetaEv, content: [{ type: 'text', text: '{"status":"available"}' }], isError: false }),
    }, { surfaceOp: 'append' })
    fsSess.append('step/end', { turn: 1, step: 1, reason: { kind: 'completed' } })

    // Newest mid-turn runtime-context snapshot between Step 1 and Step 2 -> MUST NOT BE FOLDED!
    const newestRcEv = fsSess.append('user/message', createUserMessage({
      content: [{ type: 'text', text: '<system-reminder>NEWEST_MIDTURN_RC_MUST_SURVIVE</system-reminder>' }],
      source: { kind: 'runtime-context', form: 'snapshot', sections: [{ name: 's', text: 'fresh' }] } as never,
    }), { surfaceOp: 'append' })

    // Steps 2 & 3: each has 8 parallel tool calls (9 surface nodes per step -> 18 surface nodes total!)
    for (const step of [2, 3]) {
      fsSess.append('step/start', { turn: 1, step })
      const calls = Array.from({ length: 8 }, (_, k) => ({
        type: 'tool-call' as const,
        id: ToolCallId(`fh-s${step}-c${k}`),
        name: 'read',
        arguments: JSON.stringify({ file_path: `/workspace/recent-${step}-${k}.ts` }),
      }))
      fsSess.append('assistant/message', {
        turn: 1,
        step,
        attemptId: `fh-${step}`,
        revision: 1,
        message: createAssistantMessage({ content: calls, source: { provider: 'agy-agent', model: 'gemini-4-hydrogen' } }),
      }, { surfaceOp: 'append' })
      for (let k = 0; k < 8; k += 1) {
        fsSess.append('tool/result', {
          turn: 1,
          step,
          message: createToolResultMessage({ callId: ToolCallId(`fh-s${step}-c${k}`), content: [{ type: 'text', text: `RECENT_S${step}_C${k}` }], isError: false }),
        }, { surfaceOp: 'append' })
      }
      fsSess.append('step/end', { turn: 1, step, reason: { kind: 'completed' } })
    }

    const foldRes = ctx.personalMemory.pruneEpisodicSession(foldAgent.session, {
      retainRecentSteps: 2,
      minPruneNodes: 1,
      allowOpenTurnStepPrune: true,
    })
    expect(foldRes.pruned).toBe(true)
    // Both Step 2 AND Step 3 (18 surface nodes!) survived because retainRecentSteps counts assistant steps!
    expect(foldAgent.session.surface.nodes.filter(s => foldAgent.session.eventAt(s)?.type === 'assistant/message')).toHaveLength(2)
    // Newest runtime-context snapshot survived intact on the surface!
    expect(foldAgent.session.surface.nodes).toContain(newestRcEv.seq)
    const foldDerived = JSON.stringify(foldAgent.session.deriveMessages())
    expect(foldDerived).toContain('NEWEST_MIDTURN_RC_MUST_SURVIVE')
    expect(foldDerived).toContain('RECENT_S2_C0')
    expect(foldDerived).toContain('RECENT_S3_C7')
    // Checkpoint carries exact seq=...(toolName) + sanitized compact hints, and ZERO meta-recall entries!
    expect(foldDerived).toContain(`seq=${Number(evRead.seq)}(read) orcad-active.json:L401+400`)
    expect(foldDerived).toContain(`seq=${Number(evBash.seq)}(bash) Check orca status active`)
    expect(foldDerived).toContain(`seq=${Number(evGlob.seq)}(glob) orca-server/*.json`)
    expect(foldDerived).toContain(`seq=${Number(evGrep.seq)}(grep) feishu|lark@orcad`)
    expect(foldDerived).toContain('seq=3(read) legacy.json')
    expect(foldDerived).not.toContain('(episode_recall)')
    expect(foldDerived).not.toContain('(memory_read_evidence)')
    expect(foldDerived).not.toContain(`seq=${Number(evMetaEr.seq)}`)
    expect(foldDerived).not.toContain(`seq=${Number(evMetaEv.seq)}`)

    // 3. Transparent meta-recall chain unwrapping + cycle safety + max_chars cap (8,192) & clamp metadata
    const unwrapAgent = makeSessionWithStore('owner-meta-recall-unwrap')
    const us = unwrapAgent.session as unknown as { append(type: string, data: unknown, opts?: unknown): { seq: SessionSeq } }
    us.append('system/message', { turn: 1, step: 1, message: createSystemMessage('sys') }, { surfaceOp: 'append' })
    us.append('turn/start', { turn: 1 })
    us.append('user/message', createUserMessage({ content: [{ type: 'text', text: 'Check logs' }], source: { kind: 'user' } }), { surfaceOp: 'append' })

    const origReadCall = ToolCallId('uw-orig-read')
    us.append('assistant/message', {
      turn: 1,
      step: 1,
      attemptId: 'uw-1',
      revision: 1,
      message: createAssistantMessage({
        content: [{ type: 'tool-call', id: origReadCall, name: 'read', arguments: '{"file_path":"/tmp/big.log"}' }],
        source: { provider: 'agy-agent', model: 'gemini-4-hydrogen' },
      }),
    }, { surfaceOp: 'append' })
    const bigPayload = `${'A'.repeat(6_000)}MID_MARKER_6000_${'B'.repeat(6_000)}`
    const seqA = us.append('tool/result', {
      turn: 1,
      step: 1,
      message: createToolResultMessage({ callId: origReadCall, content: [{ type: 'text', text: bigPayload }], isError: false }),
    }, { surfaceOp: 'append' })

    // Depth-3 meta-recall chain: seqD -> seqC -> seqB -> seqA
    const appendMetaRecall = (step: number, callId: string, argsObj: Record<string, unknown>, text: string) => {
      const cid = ToolCallId(callId)
      us.append('assistant/message', {
        turn: 1,
        step,
        attemptId: `uw-${step}`,
        revision: 1,
        message: createAssistantMessage({
          content: [{ type: 'tool-call', id: cid, name: 'episode_recall', arguments: JSON.stringify(argsObj) }],
          source: { provider: 'agy-agent', model: 'gemini-4-hydrogen' },
        }),
      }, { surfaceOp: 'append' })
      return us.append('tool/result', {
        turn: 1,
        step,
        message: createToolResultMessage({ callId: cid, content: [{ type: 'text', text }], isError: false }),
      }, { surfaceOp: 'append' })
    }
    const seqB = appendMetaRecall(2, 'uw-er-b', { event_seq: Number(seqA.seq) }, '<untrusted>wrapped B</untrusted>')
    const seqC = appendMetaRecall(3, 'uw-er-c', { event_seq: Number(seqB.seq) }, '<untrusted>wrapped C</untrusted>')
    const seqD = appendMetaRecall(4, 'uw-er-d', { event_seq: Number(seqC.seq) }, '<untrusted>wrapped D</untrusted>')
    const seqQueryOnly = appendMetaRecall(5, 'uw-er-q', { query: 'orca' }, 'ARCHIVE_QUERY_OUTPUT')
    // Self-cycle pointing to its own seq (computed next seq: current seq + 2 because assistant + tool/result)
    const selfSeqNum = Number(unwrapAgent.session.seq) + 1
    const seqCycle = appendMetaRecall(6, 'uw-er-cyc', { event_seq: selfSeqNum }, 'cycle')
    expect(Number(seqCycle.seq)).toBe(selfSeqNum)

    // Unwraps depth-3 chain directly to seqA with max_chars=6000 (no silent gap at 4096!)
    const unwrapped = ctx.personalMemory.episodicRecallToolOutput(unwrapAgent.agent, {
      eventSeq: Number(seqD.seq),
      offset: 0,
      maxChars: 6_000,
    })
    expect(unwrapped.status).toBe('available')
    if (unwrapped.status === 'available') {
      expect(unwrapped.eventSeq).toBe(Number(seqA.seq))
      expect(unwrapped.toolName).toBe('read')
      expect(unwrapped.tainted).toBe(true)
      expect(unwrapped.returnedChars).toBe(6_000)
      expect(unwrapped.nextOffset).toBe(6_000)
      expect(unwrapped.maxCharsLimit).toBe(8_192)
      expect(unwrapped.clamped).toBeUndefined()
      expect(unwrapped.text).toBe('A'.repeat(6_000))
    }

    // Requesting >8,192 clamps to 8,192 and surfaces explicit clamped: true + returnedChars + maxCharsLimit
    const clampedRes = ctx.personalMemory.episodicRecallToolOutput(unwrapAgent.agent, {
      eventSeq: Number(seqA.seq),
      offset: 0,
      maxChars: 15_000,
    })
    expect(clampedRes.status).toBe('available')
    if (clampedRes.status === 'available') {
      expect(clampedRes.returnedChars).toBe(8_192)
      expect(clampedRes.nextOffset).toBe(8_192)
      expect(clampedRes.maxCharsLimit).toBe(8_192)
      expect(clampedRes.clamped).toBe(true)
      expect(clampedRes.text).toContain('MID_MARKER_6000_')
    }

    // Omitting max_chars preserves 4,096 default without setting clamped
    const defaultRes = ctx.personalMemory.episodicRecallToolOutput(unwrapAgent.agent, {
      eventSeq: Number(seqA.seq),
      offset: 0,
    })
    expect(defaultRes.status).toBe('available')
    if (defaultRes.status === 'available') {
      expect(defaultRes.returnedChars).toBe(4_096)
      expect(defaultRes.nextOffset).toBe(4_096)
      expect(defaultRes.maxCharsLimit).toBe(8_192)
      expect(defaultRes.clamped).toBeUndefined()
    }

    // Query-only episode_recall result (no event_seq arg) returns its text cleanly; cycle returns unavailable
    const queryOnlyRes = ctx.personalMemory.episodicRecallToolOutput(unwrapAgent.agent, { eventSeq: Number(seqQueryOnly.seq) })
    expect(queryOnlyRes.status).toBe('available')
    if (queryOnlyRes.status === 'available') {
      expect(queryOnlyRes.text).toBe('ARCHIVE_QUERY_OUTPUT')
    }
    expect(ctx.personalMemory.episodicRecallToolOutput(unwrapAgent.agent, { eventSeq: Number(seqCycle.seq) })).toEqual({
      status: 'unavailable',
      eventSeq: selfSeqNum,
    })

    // Tool schema documents max_chars<=8192 within first 80 chars (surviving TIGHT compaction) and tool execute exposes clamp metadata
    const recallTool = ctx.tools.get('episode_recall')
    expect(recallTool).toBeDefined()
    expect(recallTool!.description.slice(0, 80)).toContain('max_chars<=8192')
    const maxCharsParam = (recallTool!.parameters as { properties?: Record<string, { description?: string; default?: unknown }> }).properties?.max_chars
    expect(maxCharsParam?.default).toBe(4_096)
    expect(maxCharsParam?.description).toContain('8192')
    const execClamped = await recallTool!.execute(
      { event_seq: Number(seqD.seq), offset: 0, max_chars: 12_000 },
      { agent: unwrapAgent.agent, session: unwrapAgent.session, callId: ToolCallId('er-clamp-tool'), signal: new AbortController().signal } as never,
    )
    const execText = typeof execClamped === 'string' ? execClamped : JSON.stringify(execClamped)
    expect(execText).toContain('"returnedChars":8192')
    expect(execText).toContain('"maxCharsLimit":8192')
    expect(execText).toContain('"clamped":true')
    expect(execText).toContain(`"eventSeq":${Number(seqA.seq)}`)

    // memory_read_evidence also documents max_chars<=4096 within first 80 chars (surviving TIGHT compaction)
    const evidenceTool = ctx.tools.get('memory_read_evidence')
    expect(evidenceTool).toBeDefined()
    expect(evidenceTool!.description.slice(0, 80)).toContain('max_chars<=4096')
  })

  test('preserves TIGHT tool-schema property keys, protects trailing batch behind synthetic nodes, avoids nuking compact older steps or double-writing, and unwraps empty tool/call arguments', async () => {
    const root = await mkdtemp(join(tmpdir(), 'pm-comp-review-regressions-'))
    roots.push(root)
    const rayHome = join(root, 'ray-home')
    const workspace = join(root, 'ws')
    const ctx = new Context()
    contexts.push(ctx)

    await ctx.plugin(MemorySessionDataService)
    await ctx.plugin(SessionProjections)
    await ctx.plugin(SessionStore)
    await ctx.plugin(SystemPrompt)
    await ctx.plugin(Tools)
    await ctx.plugin(NativeToolRegistry)
    provideTokenMeterAndLlm(ctx, { 'agy-agent/gemini-4-hydrogen': 200_000 })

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
      episodicRetainRecentNodes: 16,
    })
    const runtime = ctx.personalMemory.episodicRuntime()!
    const sessionData = ctx.get('sessionData' as never) as unknown as MemorySessionDataService

    const makeAgent = (id: string) => {
      const sid = SessionId(id)
      const session = Session.fromData(sessionData.replayDecodedLog({
        header: {
          version: SESSION_FORMAT_VERSION,
          id: sid,
          createdAt: 1,
          isSeeded: false,
          cwd: workspace,
          agentPreset: 'standard',
        },
        events: [],
        inheritedEventCount: SessionLogOffset(0),
        eventState: 'detached',
      }), { mode: 'create' })
      const agent: Agent = {
        id: sid,
        options: { provider: 'agy-agent', model: 'gemini-4-hydrogen' },
        session,
        inbox: createInboxStub(),
        ctx: new Context(),
        status: 'idle',
        model: { current: () => ({ provider: 'agy-agent', model: 'gemini-4-hydrogen' }), select: () => {} },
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

    // 1. Tool-schema byte accounting keeps TIGHT descriptions AND parameter properties literally
    //    named `description`, `title`, `examples`, `$id` (never deleting real parameter schemas!).
    const schemaAgent = makeAgent('review-tight-schema')
    const ss = schemaAgent.session as unknown as { append(type: string, data: unknown, opts?: unknown): { seq: SessionSeq } }
    const toolsWithMetaNames = Array.from({ length: 140 }, (_, i) => ({
      name: `tool_${String(i).padStart(3, '0')}`,
      description: `Detailed operational description for tool ${i} with safety rules and usage guidance across files.`,
      parameters: {
        $schema: 'https://json-schema.org/draft/2020-12/schema',
        type: 'object',
        required: ['description', 'title'],
        properties: {
          description: { type: 'string', description: 'Task description parameter' },
          title: { type: 'string', description: 'Title parameter' },
          examples: { type: 'array', items: { type: 'string' }, description: 'Examples list' },
          $id: { type: 'string', description: 'Identifier parameter' },
        },
      },
    }))
    ss.append('request/header', {
      header: { config: { provider: 'agy-agent', model: 'gemini-4-hydrogen' }, tools: toolsWithMetaNames },
      reason: 'initial',
    })
    const budgetWithMetaProps = (runtime as unknown as {
      resolveProactiveByteBudget(agent: Agent, provider: string): number
    }).resolveProactiveByteBudget(schemaAgent.agent, 'agy-agent')
    // Must account for TIGHT 80-char descriptions + preserved description/title/examples/$id properties
    // (~50 KB tool payload -> budget ~126 KB, NOT the broken ~153 KB that overflowed 184,320 B!).
    expect(budgetWithMetaProps).toBeLessThan(135_000)
    expect(budgetWithMetaProps).toBeGreaterThan(110_000)

    // 2. `skipTrailingToolBatch: true` MUST protect unseen trailing tool results even when a
    //    synthetic `ray-status-meter` / `runtime-context` user/message sits at the end of the surface.
    const trailAgent = makeAgent('review-trailing-behind-synthetic')
    const ts = trailAgent.session as unknown as { append(type: string, data: unknown, opts?: unknown): { seq: SessionSeq } }
    ts.append('system/message', { turn: 1, step: 1, message: createSystemMessage('sys') }, { surfaceOp: 'append' })
    ts.append('turn/start', { turn: 1 })
    ts.append('user/message', createUserMessage({ content: [{ type: 'text', text: 'Inspect' }], source: { kind: 'user' } }), { surfaceOp: 'append' })
    const oldCid = ToolCallId('tb-old-1')
    ts.append('assistant/message', {
      turn: 1,
      step: 1,
      attemptId: 'tb-a1',
      revision: 1,
      message: createAssistantMessage({
        content: [{ type: 'tool-call', id: oldCid, name: 'read', arguments: '{"file_path":"/ws/old.log"}' }],
        source: { provider: 'agy-agent', model: 'gemini-4-hydrogen' },
      }),
    }, { surfaceOp: 'append' })
    ts.append('tool/result', {
      turn: 1,
      step: 1,
      message: createToolResultMessage({ callId: oldCid, content: [{ type: 'text', text: `OLD_OUT_${'O'.repeat(15_000)}_END` }], isError: false }),
    }, { surfaceOp: 'append' })
    const freshCid = ToolCallId('tb-fresh-2')
    ts.append('assistant/message', {
      turn: 1,
      step: 2,
      attemptId: 'tb-a2',
      revision: 1,
      message: createAssistantMessage({
        content: [{ type: 'tool-call', id: freshCid, name: 'read', arguments: '{"file_path":"/ws/fresh.log"}' }],
        source: { provider: 'agy-agent', model: 'gemini-4-hydrogen' },
      }),
    }, { surfaceOp: 'append' })
    const freshText = `FRESH_BEHIND_STATUS_${'F'.repeat(15_000)}_END`
    const freshSeq = ts.append('tool/result', {
      turn: 1,
      step: 2,
      message: createToolResultMessage({ callId: freshCid, content: [{ type: 'text', text: freshText }], isError: false }),
    }, { surfaceOp: 'append' })
    // Append synthetic ray-status-meter AFTER the trailing tool/result batch!
    ts.append('user/message', createUserMessage({
      content: [{ type: 'text', text: '[status ctx=20% free=160000t]' }],
      source: { kind: 'ray-status-meter', form: 'snapshot', sections: [{ name: 'ray:status-meter', text: '[status]' }] } as never,
    }), { surfaceOp: 'append' })

    const skipRes = runtime.pruneOversizedToolResults(trailAgent.session, {
      thresholdChars: 2_048,
      headChars: 512,
      tailChars: 256,
      skipTrailingToolBatch: true,
    })
    expect(skipRes.prunedCount).toBe(1)
    expect(trailAgent.session.surface.nodes).toContain(freshSeq.seq)
    const trailDerived = JSON.stringify(trailAgent.session.deriveMessages())
    expect(trailDerived).toContain(freshText)
    expect(trailDerived).toContain('episode_recall({ event_seq:')

    // 3. When a single huge fresh trailing output (160 KB) overflows budget far beyond what
    //    older steps can cover, pruneForByteBudget trims the >8 KB trailing output FIRST so
    //    compact older steps (3.8 KB each) stay 100% intact instead of getting nuked to 256 chars!
    const hugeTailAgent = makeAgent('review-huge-tail-preserves-older')
    const hs = hugeTailAgent.session as unknown as { append(type: string, data: unknown, opts?: unknown): { seq: SessionSeq } }
    const hundredTools = Array.from({ length: 100 }, (_, i) => ({
      name: `t_${i}`,
      description: 'Short tool description.',
      parameters: { type: 'object', properties: { p: { type: 'string' } } },
    }))
    hs.append('request/header', {
      header: { config: { provider: 'agy-agent', model: 'gemini-4-hydrogen' }, tools: hundredTools },
      reason: 'initial',
    })
    hs.append('system/message', { turn: 1, step: 1, message: createSystemMessage('S'.repeat(30_000)) }, { surfaceOp: 'append' })
    hs.append('turn/start', { turn: 1 })
    hs.append('user/message', createUserMessage({ content: [{ type: 'text', text: 'Analyze logs' }], source: { kind: 'user' } }), { surfaceOp: 'append' })
    const olderPayloads: string[] = []
    for (let step = 1; step <= 4; step += 1) {
      const cid = ToolCallId(`ht-old-${step}`)
      hs.append('assistant/message', {
        turn: 1,
        step,
        attemptId: `ht-a-${step}`,
        revision: 1,
        message: createAssistantMessage({
          content: [{ type: 'tool-call', id: cid, name: 'read', arguments: JSON.stringify({ file_path: `/ws/s${step}.ts` }) }],
          source: { provider: 'agy-agent', model: 'gemini-4-hydrogen' },
        }),
      }, { surfaceOp: 'append' })
      const payload = `COMPACT_OLDER_${step}_${'K'.repeat(3_800)}_END`
      olderPayloads.push(payload)
      hs.append('tool/result', {
        turn: 1,
        step,
        message: createToolResultMessage({ callId: cid, content: [{ type: 'text', text: payload }], isError: false }),
      }, { surfaceOp: 'append' })
    }
    const hugeCid = ToolCallId('ht-huge-5')
    hs.append('assistant/message', {
      turn: 1,
      step: 5,
      attemptId: 'ht-a-5',
      revision: 1,
      message: createAssistantMessage({
        content: [{ type: 'tool-call', id: hugeCid, name: 'read', arguments: '{"file_path":"/ws/huge.log"}' }],
        source: { provider: 'agy-agent', model: 'gemini-4-hydrogen' },
      }),
    }, { surfaceOp: 'append' })
    hs.append('tool/result', {
      turn: 1,
      step: 5,
      message: createToolResultMessage({ callId: hugeCid, content: [{ type: 'text', text: `HUGE_${'L'.repeat(160_000)}_TAIL` }], isError: false }),
    }, { surfaceOp: 'append' })

    await (ctx.waterfall as (ev: string, p: unknown, fn: () => unknown) => Promise<unknown>)(
      'agent/pre-step',
      {
        agent: hugeTailAgent.agent,
        messages: [],
        turn: 1,
        step: 6,
        modelSelection: { provider: 'agy-agent', model: 'gemini-4-hydrogen' },
        signal: new AbortController().signal,
      },
      () => ({ kind: 'enter', messages: [] }),
    )
    const hugeDerived = JSON.stringify(hugeTailAgent.session.deriveMessages())
    for (const payload of olderPayloads) {
      expect(hugeDerived).toContain(payload)
    }
    expect(hugeDerived).toContain('episode_recall({ event_seq:')

    // 4. Zero double-writes in a single pruneForByteBudget call when older outputs exceed 8,192 chars
    //    and require a tighter progressive tier (e.g. 2,048 chars) while preserving fresh trailing output.
    const singleWriteAgent = makeAgent('review-zero-double-write')
    const sw = singleWriteAgent.session as unknown as { append(type: string, data: unknown, opts?: unknown): { seq: SessionSeq } }
    sw.append('request/header', {
      header: { config: { provider: 'agy-agent', model: 'gemini-4-hydrogen' }, tools: hundredTools },
      reason: 'initial',
    })
    sw.append('system/message', { turn: 1, step: 1, message: createSystemMessage('S'.repeat(100_000)) }, { surfaceOp: 'append' })
    sw.append('turn/start', { turn: 1 })
    sw.append('user/message', createUserMessage({ content: [{ type: 'text', text: 'Inspect files' }], source: { kind: 'user' } }), { surfaceOp: 'append' })
    for (let step = 1; step <= 4; step += 1) {
      const cid = ToolCallId(`sw-old-${step}`)
      sw.append('assistant/message', {
        turn: 1,
        step,
        attemptId: `sw-a-${step}`,
        revision: 1,
        message: createAssistantMessage({
          content: [{ type: 'tool-call', id: cid, name: 'read', arguments: JSON.stringify({ file_path: `/ws/f${step}.ts` }) }],
          source: { provider: 'agy-agent', model: 'gemini-4-hydrogen' },
        }),
      }, { surfaceOp: 'append' })
      sw.append('tool/result', {
        turn: 1,
        step,
        message: createToolResultMessage({ callId: cid, content: [{ type: 'text', text: `SW_OLD_${step}_${'B'.repeat(25_000)}_END` }], isError: false }),
      }, { surfaceOp: 'append' })
    }
    const swFreshCid = ToolCallId('sw-fresh-5')
    const swFreshText = `SW_FRESH_VERBATIM_${'V'.repeat(25_000)}_END`
    sw.append('assistant/message', {
      turn: 1,
      step: 5,
      attemptId: 'sw-a-5',
      revision: 1,
      message: createAssistantMessage({
        content: [{ type: 'tool-call', id: swFreshCid, name: 'read', arguments: '{"file_path":"/ws/fresh.ts"}' }],
        source: { provider: 'agy-agent', model: 'gemini-4-hydrogen' },
      }),
    }, { surfaceOp: 'append' })
    sw.append('tool/result', {
      turn: 1,
      step: 5,
      message: createToolResultMessage({ callId: swFreshCid, content: [{ type: 'text', text: swFreshText }], isError: false }),
    }, { surfaceOp: 'append' })

    const swEventsBefore = singleWriteAgent.session.snapshotEvents().length
    await (ctx.waterfall as (ev: string, p: unknown, fn: () => unknown) => Promise<unknown>)(
      'agent/pre-step',
      {
        agent: singleWriteAgent.agent,
        messages: [],
        turn: 1,
        step: 6,
        modelSelection: { provider: 'agy-agent', model: 'gemini-4-hydrogen' },
        signal: new AbortController().signal,
      },
      () => ({ kind: 'enter', messages: [] }),
    )
    const swAdded = singleWriteAgent.session.snapshotEvents().slice(swEventsBefore)
    const swReplByCall = new Map<string, number>()
    for (const ev of swAdded) {
      if (ev.type === 'tool/result') {
        const cid = String(ev.data.message.toolCallId)
        swReplByCall.set(cid, (swReplByCall.get(cid) ?? 0) + 1)
      }
    }
    expect(swReplByCall.size).toBe(4)
    for (const count of swReplByCall.values()) {
      expect(count).toBe(1)
    }
    expect(JSON.stringify(singleWriteAgent.session.deriveMessages())).toContain(swFreshText)

    // 5. Meta-recall unwrapping resolves replacement seqs AND falls through to assistant/message
    //    when a preceding tool/call event carries empty arguments.
    const unwrapAgent = makeAgent('review-unwrap-repl-empty-call')
    const us = unwrapAgent.session as unknown as { append(type: string, data: unknown, opts?: unknown): { seq: SessionSeq } }
    us.append('turn/start', { turn: 1 })
    us.append('user/message', createUserMessage({ content: [{ type: 'text', text: 'Check' }], source: { kind: 'user' } }), { surfaceOp: 'append' })
    const uCidA = ToolCallId('ur-read-a')
    us.append('assistant/message', {
      turn: 1,
      step: 1,
      attemptId: 'ur-a1',
      revision: 1,
      message: createAssistantMessage({
        content: [{ type: 'tool-call', id: uCidA, name: 'read', arguments: '{"file_path":"/ws/a.txt"}' }],
        source: { provider: 'agy-agent', model: 'gemini-4-hydrogen' },
      }),
    }, { surfaceOp: 'append' })
    const origA = us.append('tool/result', {
      turn: 1,
      step: 1,
      message: createToolResultMessage({ callId: uCidA, content: [{ type: 'text', text: `ORIG_UNWRAP_TARGET_${'Z'.repeat(5_000)}` }], isError: false }),
    }, { surfaceOp: 'append' })
    runtime.pruneOversizedToolResults(unwrapAgent.session, { thresholdChars: 512, headChars: 128, tailChars: 64 })
    const replA = unwrapAgent.session.surface.nodes.at(-1)!
    const uCidB = ToolCallId('ur-er-b')
    us.append('assistant/message', {
      turn: 1,
      step: 2,
      attemptId: 'ur-a2',
      revision: 1,
      message: createAssistantMessage({
        content: [{ type: 'tool-call', id: uCidB, name: 'episode_recall', arguments: JSON.stringify({ event_seq: Number(replA) }) }],
        source: { provider: 'agy-agent', model: 'gemini-4-hydrogen' },
      }),
    }, { surfaceOp: 'append' })
    us.append('tool/call', { turn: 1, step: 2, callId: uCidB, name: 'episode_recall', arguments: '' })
    us.append('tool/result', {
      turn: 1,
      step: 2,
      message: createToolResultMessage({ callId: uCidB, content: [{ type: 'text', text: `WRAPPED_${'W'.repeat(5_000)}` }], isError: false }),
    }, { surfaceOp: 'append' })
    runtime.pruneOversizedToolResults(unwrapAgent.session, { thresholdChars: 512, headChars: 128, tailChars: 64 })
    const replB = unwrapAgent.session.surface.nodes.at(-1)!

    const unwrapped = ctx.personalMemory.episodicRecallToolOutput(unwrapAgent.agent, {
      eventSeq: Number(replB),
      offset: 0,
      maxChars: 100,
    })
    expect(unwrapped.status).toBe('available')
    if (unwrapped.status === 'available') {
      expect(unwrapped.eventSeq).toBe(Number(origA.seq))
      expect(unwrapped.toolName).toBe('read')
      expect(unwrapped.text.startsWith('ORIG_UNWRAP_TARGET_')).toBe(true)
    }
  })
})
