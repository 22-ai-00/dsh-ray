import { Context } from '@deepseek-ai/cordis'
import type { Agent } from '@deepseek-ai/dsh-agent'
import type { StreamChunk } from '@deepseek-ai/dsh-llm'
import { AssistantPolicyService } from '@dsh-ray/assistant-policy'
import { existsSync, readFileSync, writeFileSync } from 'node:fs'
import { mkdir, mkdtemp, rm } from 'node:fs/promises'
import { tmpdir } from 'node:os'
import { join } from 'node:path'
import { DatabaseSync } from 'node:sqlite'
import { afterEach, describe, expect, test } from 'vitest'
import { AssistantProactiveService, Config as ProactiveConfig } from '../src/index.ts'
import { isHumanUserMessage } from '../src/ray-cognitive-loop.ts'

const roots: string[] = []
const contexts: Context[] = []

afterEach(async () => {
  await Promise.all(contexts.splice(0).map(ctx => ctx.fiber.dispose()))
  await Promise.all(roots.splice(0).map(root => rm(root, { recursive: true, force: true })))
})

function makeTextStream(text: string, tokens = 24): AsyncIterable<StreamChunk> {
  return (async function* () {
    yield { type: 'block-start', index: 0, blockType: 'text' }
    yield { type: 'text-delta', index: 0, text }
    yield { type: 'block-end', index: 0, block: { type: 'text', text } }
    yield { type: 'usage', usage: { inputTokens: Math.floor(tokens / 2), outputTokens: tokens - Math.floor(tokens / 2), totalTokens: tokens } }
    yield { type: 'finish', reason: { kind: 'stop' } }
  })()
}

describe('RayCognitiveLoopRuntime M3.2 scheduler, human-message filter, LLM exploration & tuning', () => {
  test('isHumanUserMessage filters out synthetic runtime-context user messages on Turn 2+', async () => {
    expect(isHumanUserMessage({ role: 'user', source: { kind: 'user' } })).toBe(true)
    expect(isHumanUserMessage({ role: 'user', source: { kind: 'delivery' } })).toBe(true)
    expect(isHumanUserMessage({ role: 'user' })).toBe(false)
    expect(isHumanUserMessage({ role: 'user', source: { kind: 'runtime-context' } })).toBe(false)
    expect(isHumanUserMessage({ role: 'user', source: { kind: 'time-context', form: 'snapshot' } })).toBe(false)
    expect(isHumanUserMessage({
      role: 'user',
      source: { kind: 'compact-checkpoint' },
      surfaceOp: { op: 'replace', startSeq: 1, endSeq: 10 },
    })).toBe(false)
    expect(isHumanUserMessage({ role: 'user', source: { kind: 'skill-catalog' } })).toBe(false)
    expect(isHumanUserMessage({ role: 'user', source: { kind: 'model-selection' } })).toBe(false)
    expect(isHumanUserMessage({ role: 'user', source: { kind: 'assistant-delivery' } })).toBe(false)
    expect(isHumanUserMessage({ role: 'user', source: { kind: 'assistant-evolution' } })).toBe(false)
    expect(isHumanUserMessage({ role: 'user', source: { kind: 'system-prompt' } })).toBe(false)
    expect(isHumanUserMessage({ role: 'user', source: { kind: 'ray-episodic' } })).toBe(false)
    expect(isHumanUserMessage({ role: 'user', source: { kind: 'goal' } })).toBe(false)
    expect(isHumanUserMessage({ role: 'assistant', source: { kind: 'user' } })).toBe(false)
    expect(isHumanUserMessage({
      role: 'user',
      source: { kind: 'delivery' },
      content: [{ type: 'text', text: '核查发现系统注入了 Time sampled while preparing turn 18, step 1: 20 的提示' }],
    })).toBe(true)

    const root = await mkdtemp(join(tmpdir(), 'proactive-human-filter-'))
    roots.push(root)
    const rayHome = join(root, 'ray-home')
    const workspace = join(root, 'ws')
    const ctx = new Context()
    contexts.push(ctx)

    const promptContexts: Array<{
      name: string
      text: (input: { agent?: Agent }) => string
    }> = []
    ctx.provide('systemPrompt' as never, {
      context: (opts: { name: string; text: (input: { agent?: Agent }) => string }) => {
        promptContexts.push(opts)
        return () => {}
      },
    } as never)
    ctx.provide('tools' as never, { register: () => () => {} } as never)
    ctx.provide('assistantDelivery' as never, {
      ownsSession: (id: string) => id === 'owner-turn2',
      isOwnerSessionAgent: (a: { session?: { id?: unknown } }) => String(a?.session?.id ?? '') === 'owner-turn2',
    } as never)

    await ctx.plugin(AssistantPolicyService, {
      databasePath: join(root, 'policy.sqlite'),
      rayHome,
      proposalMaintenanceIntervalMs: 0,
    })
    await ctx.assistantPolicy.raySelf!.whenReady()

    await ctx.plugin(AssistantProactiveService, {
      databasePath: join(root, 'proactive.sqlite'),
      profiles: [],
    })
    const loop = ctx.assistantProactive.rayCognitiveRuntime()!
    loop.ingestSignal({
      ideaId: 'idea-rust-uring',
      source: 'conversation',
      title: 'rust-io-uring 注册缓冲对比',
      summary: '探讨零拷贝注册缓冲的异步测试方法',
      topic: 'rust-io-uring',
      interestHint: 0.65,
      ownerValueHint: 0.65,
      autoExplore: false,
    })

    const agent = {
      id: 'lead',
      session: {
        id: 'owner-turn2',
        header: { cwd: workspace, agentPreset: 'standard' },
        deriveMessages: () => [
          {
            role: 'user',
            source: { kind: 'user' },
            content: [{ type: 'text', text: '继续分析 rust-io-uring 注册缓冲' }],
          },
          {
            role: 'user',
            source: { kind: 'runtime-context' },
            content: [{ type: 'text', text: '<system-reminder>unrelated snapshot</system-reminder>' }],
          },
          {
            role: 'user',
            source: { kind: 'goal' },
            content: [{ type: 'text', text: '<goal_round>unrelated autonomous round</goal_round>' }],
          },
        ],
      },
    } as unknown as Agent

    const injected = loop.renderNaturalMentionsContext(agent)
    expect(injected).toContain('rust-io-uring 注册缓冲对比')
    const decision = await (ctx.waterfall as (ev: string, p: unknown, fn: () => unknown) => Promise<{
      messages: Array<{ source?: { kind?: string; form?: string }; content: Array<{ type: string; text?: string }> }>
    }>)(
      'agent/pre-step',
      {
        agent,
        messages: [],
        turn: 1,
        step: 1,
        signal: new AbortController().signal,
      },
      () => ({ kind: 'enter', messages: [] }),
    )
    const proactiveMsg = decision.messages.find(m => m.source?.kind === 'assistant-proactive' && m.source?.form === 'notice')
    expect(proactiveMsg).toBeDefined()
    expect(proactiveMsg!.content.map(b => b.text ?? '').join('\n')).toContain('rust-io-uring 注册缓冲对比')
  })

  test('scheduler anchors on bootedAt (no t=0 catchup), runs turn/end aftertaste, drains LLM tasks, reconciles weekly outcomes, and skips on windDown', async () => {
    const root = await mkdtemp(join(tmpdir(), 'proactive-scheduler-'))
    roots.push(root)
    const rayHome = join(root, 'ray-home')
    const workspace = join(root, 'ws')
    const ctx = new Context()
    contexts.push(ctx)

    const llmCalls: string[] = []
    const recordedMemories: Array<{ content: string; reflectionId: string }> = []
    let releaseLlmGate: (() => void) | undefined
    const llmGate = new Promise<void>(resolve => { releaseLlmGate = resolve })
    let resolveExploreStarted: (() => void) | undefined
    const exploreStarted = new Promise<void>(resolve => { resolveExploreStarted = resolve })

    ctx.provide('systemPrompt' as never, { context: () => () => {} } as never)
    ctx.provide('tools' as never, { register: () => () => {} } as never)
    ctx.provide('assistantDelivery' as never, {
      ownsSession: (id: string) => id === 'owner-main',
      isOwnerSessionAgent: (a: { session?: { id?: unknown } }) => String(a?.session?.id ?? '') === 'owner-main',
    } as never)
    ctx.provide('personalMemory' as never, {
      recordReflectionMemory: (input: { content: string; reflectionId: string }) => {
        recordedMemories.push(input)
      },
    } as never)
    ctx.provide('llm' as never, {
      listProviders: () => [{ id: 'mock' }],
      listModels: async () => [{ id: 'ray-fast' }],
      stream: (opts: { messages?: Array<{ content?: Array<{ text?: string }> }> }) => {
        const text = (opts.messages ?? [])
          .flatMap(m => m.content ?? [])
          .map(b => b.text ?? '')
          .join('\n')
        llmCalls.push(text)
        if (text.includes('silent_explore')) {
          resolveExploreStarted?.()
          return (async function* () {
            await llmGate
            yield* makeTextStream('Real exploration insight for internal topic', 30)
          })()
        }
        return makeTextStream(JSON.stringify({
          summary: 'LLM synthesized reflection insight',
          memories: [{ content: 'Prefer explicit idempotency checks' }],
          ideas: [{ title: 'Reflection derived follow-up', summary: 'Check cache invalidation timing', topic: 'cache-invalidation' }],
        }), 24)
      },
    } as never)

    await ctx.plugin(AssistantPolicyService, {
      databasePath: join(root, 'policy.sqlite'),
      rayHome,
      proposalMaintenanceIntervalMs: 0,
    })
    const raySelf = ctx.assistantPolicy.raySelf!
    await raySelf.whenReady()

    // Seed stale (>7d) and fresh interests plus stage goals before proactive boots
    raySelf.evolveSelfModel({
      interests: [
        { id: 'stale-1', topic: 'old-topic', weight: 0.5, lastActiveAt: Date.now() - 8 * 86_400_000, source: 'conversation' },
        { id: 'stale-drop', topic: 'floor-topic', weight: 0.1, lastActiveAt: Date.now() - 8 * 86_400_000, source: 'conversation' },
        { id: 'fresh-1', topic: 'active-topic', weight: 0.8, lastActiveAt: Date.now(), source: 'conversation' },
      ],
      reason: 'seed interests for scheduler decay check',
    })
    const initialIdeals = [...raySelf.snapshot(0).selfModel.ideals]

    await ctx.plugin(AssistantProactiveService, {
      databasePath: join(root, 'proactive.sqlite'),
      profiles: [],
    })
    const loop = ctx.assistantProactive.rayCognitiveRuntime()!
    const status = loop.schedulerStatus()
    expect(status.active).toBe(true)

    // No immediate catch-up tick at t = bootedAt
    expect(loop.tickReflections(status.bootedAt).triggered).toEqual([])

    // Record candidate outcomes and regression telemetry for weekly-review reconciliation
    raySelf.recordGrowthEvent({ category: 'newly-regressed', metricKey: 'plugin-a', value: 1 })
    raySelf.recordGrowthEvent({ category: 'persistent-gap', metricKey: 'gap-b', value: 2 })
    loop.recordCandidateOutcome({
      candidateId: 'cand-1',
      kind: 'plugin',
      rootCause: 'stale cache',
      predictedImpact: 'reduce latency',
      observedOutcome: 'rolled back on regression',
      supplier: 'mock/ray-fast',
      disposition: 'rolled_back',
    })

    // Advance beyond 30d to trigger daily-diary, weekly-review, and stage-review
    const futureRes = loop.tickReflections(status.bootedAt + 31 * 86_400_000)
    expect(futureRes.triggered).toEqual(['daily-diary', 'weekly-review', 'stage-review'])

    // Trigger automatic post-turn aftertaste via session/event
    const ownerSession = {
      id: 'owner-main',
      header: { cwd: workspace, agentPreset: 'standard' },
      snapshotEvents: () => [
        { seq: 1, type: 'turn/start', data: { turn: 1 } },
        { seq: 2, type: 'user/message', data: { source: { kind: 'user' } } },
      ],
      deriveMessages: () => [
        { role: 'user', source: { kind: 'user' }, content: [{ type: 'text', text: '优化 SQLite WAL 检查点策略' }] },
      ],
    }
    ;(ctx.emit as (ev: string, ...args: unknown[]) => void)('session/event', ownerSession, {
      type: 'turn/end',
      data: { turn: 1, reason: { kind: 'completed' } },
    })

    // Trigger real silent_explore backed by gated llm stream
    const exploreRes = loop.ingestSignal({
      ideaId: 'idea-wal-explore',
      source: 'dreaming',
      title: 'SQLite WAL checkpoint frequency',
      summary: 'Analyze WAL autocheckpoint tradeoffs internally',
      internalOnly: true,
      autoExplore: true,
    })
    expect(exploreRes.idea.tier).toBe('silent_explore')
    expect(exploreRes.explorationConsumed).toBe(true)
    expect(loop.schedulerStatus().inFlightTasks).toBeGreaterThanOrEqual(1)

    await exploreStarted
    releaseLlmGate!()
    // Allow async streams and JSONL writes to finish before calling dispose() (which aborts in-flight tasks).
    for (let i = 0; i < 40 && loop.schedulerStatus().inFlightTasks > 0; i += 1) {
      await new Promise(resolve => setTimeout(resolve, 10))
    }
    // Dispose is idempotent and awaits all in-flight tasks + JSONL locks cleanly
    await Promise.all([loop.dispose(), loop.dispose()])

    expect(llmCalls.length).toBeGreaterThanOrEqual(2)
    expect(recordedMemories.length).toBeGreaterThanOrEqual(1)

    const weeklyJsonl = readFileSync(join(rayHome, 'reflections', 'weekly-review.jsonl'), 'utf8')
    expect(weeklyJsonl).toContain('LLM synthesized reflection insight')

    const afterSnap = raySelf.snapshot(0).selfModel
    expect(afterSnap.ideals).toEqual(initialIdeals)
    const activeGoals = afterSnap.stageGoals.filter(g => g.status === 'active')
    expect(activeGoals.length).toBeGreaterThanOrEqual(2)
    expect(activeGoals.length).toBeLessThanOrEqual(4)
    expect(afterSnap.interests.find(i => i.id === 'stale-1')!.weight).toBeLessThan(0.5)
    expect(afterSnap.interests.find(i => i.id === 'stale-drop')).toBeUndefined()
    expect(afterSnap.interests.find(i => i.id === 'fresh-1')!.weight).toBe(0.8)

    // Verify exploration_note & tuning persistence by reopening runtime in a fresh Context
    const ctx2 = new Context()
    contexts.push(ctx2)
    ctx2.provide('systemPrompt' as never, { context: () => () => {} } as never)
    ctx2.provide('tools' as never, { register: () => () => {} } as never)
    await ctx2.plugin(AssistantPolicyService, {
      databasePath: join(root, 'policy2.sqlite'),
      rayHome,
      proposalMaintenanceIntervalMs: 0,
    })
    await ctx2.assistantPolicy.raySelf!.whenReady()
    await ctx2.plugin(AssistantProactiveService, {
      databasePath: join(root, 'proactive2.sqlite'),
      profiles: [],
    })
    const loop2 = ctx2.assistantProactive.rayCognitiveRuntime()!
    const exploredIdea = loop2.listIdeas({ limit: 20 }).find(i => i.ideaId === 'idea-wal-explore')
    expect(exploredIdea?.status).toBe('explored')
    expect(exploredIdea?.explorationNote).toContain('Real exploration insight')
    expect(loop2.listIdeas({ limit: 30 }).some(i => i.source === 'conversation')).toBe(true)
    expect(loop2.listIdeas({ limit: 30 }).some(i => i.source === 'reflection')).toBe(true)

    // Dynamic tuning.json feedback loop
    const mentionIdea = loop2.ingestSignal({
      ideaId: 'idea-tune',
      source: 'event',
      title: 'Tunable mention',
      summary: 'Check threshold update',
      interestHint: 0.7,
      ownerValueHint: 0.7,
      autoExplore: false,
    })
    const reactAnnoyed = loop2.recordReaction(mentionIdea.idea.ideaId, 'annoyed')
    expect(reactAnnoyed.tuning.naturalMentionThreshold).toBeGreaterThan(0.55)
    expect(existsSync(loop2.tuningPath)).toBe(true)

    // Heavy owner usage does NOT shrink free energy or trigger windDown
    const snapBeforeOwner = ctx2.assistantPolicy.raySelf!.energySnapshot()
    ctx2.assistantPolicy.raySelf!.energy.consumeOwnerEnergy(snapBeforeOwner.dailyTokenCap * 3, 'heavy-turn')
    expect(ctx2.assistantPolicy.raySelf!.energySnapshot().windDown).toBe(false)
    expect(ctx2.assistantPolicy.raySelf!.energySnapshot().freeAllowanceTokens).toBe(snapBeforeOwner.freeAllowanceTokens)
    expect(loop2.runReflection('aftertaste', { tokens: 50 })).toMatchObject({ ok: true })

    // Free-lane windDown blocks new reflections while owner work remains unaffected
    const snapBeforeFree = ctx2.assistantPolicy.raySelf!.energySnapshot()
    const freeThreshold = Math.max(1, Math.floor(snapBeforeFree.freeAllowanceTokens * 0.85))
    const neededFree = Math.max(0, freeThreshold - snapBeforeFree.freeTokensUsed)
    if (neededFree > 0) expect(ctx2.assistantPolicy.raySelf!.tryConsumeFreeEnergy(neededFree, 'free-winddown').ok).toBe(true)
    expect(ctx2.assistantPolicy.raySelf!.energySnapshot().windDown).toBe(true)
    const skipped = loop2.runReflection('daily-diary', { tokens: 100 })
    expect(skipped).toMatchObject({ ok: false, skipped: true, reason: 'daily-energy-wind-down' })
  })

  test('turn/end skips <goal_round> (source.kind === goal), prunes all >7d interests when decayed is empty, triggers stage-review on empty stageGoals, tracks last_mentioned_at, and validates Config.reflection', async () => {
    const validatedConfig = ProactiveConfig({
      databasePath: ':memory:',
      profiles: [],
      reflection: {
        provider: 'mock',
        model: 'ray-fast',
        schedulerIntervalMs: 0,
        dailyIntervalMs: 100,
        weeklyIntervalMs: 200,
        stageIntervalMs: 300,
      },
    })
    expect(validatedConfig.reflection).toEqual({
      provider: 'mock',
      model: 'ray-fast',
      schedulerIntervalMs: 0,
      dailyIntervalMs: 100,
      weeklyIntervalMs: 200,
      stageIntervalMs: 300,
    })
    expect(() => ProactiveConfig({
      databasePath: ':memory:',
      profiles: [],
      reflection: { dailyIntervalMs: 0 },
    })).toThrow()

    const root = await mkdtemp(join(tmpdir(), 'proactive-r2-fixes-'))
    roots.push(root)
    const rayHome = join(root, 'ray-home')
    const workspace = join(root, 'ws')
    const ctx = new Context()
    contexts.push(ctx)

    let llmCalls = 0
    ctx.provide('systemPrompt' as never, { context: () => () => {} } as never)
    ctx.provide('tools' as never, { register: () => () => {} } as never)
    ctx.provide('assistantDelivery' as never, {
      ownsSession: (id: string) => id === 'owner-goal-skip',
      isOwnerSessionAgent: (a: { session?: { id?: unknown } }) => String(a?.session?.id ?? '') === 'owner-goal-skip',
    } as never)
    ctx.provide('llm' as never, {
      listProviders: () => [{ id: 'mock' }],
      listModels: async () => [{ id: 'ray-fast' }],
      stream: () => {
        llmCalls += 1
        return makeTextStream('unexpected reflection call', 16)
      },
    } as never)

    // Seed single stale interest at weight 0.10 (decays to 0.095 < 0.1 -> total prune to []) and empty stageGoals on disk
    const initCtx = new Context()
    await initCtx.plugin(AssistantPolicyService, {
      databasePath: join(root, 'policy-init.sqlite'),
      rayHome,
      proposalMaintenanceIntervalMs: 0,
    })
    await initCtx.assistantPolicy.raySelf!.whenReady()
    await initCtx.fiber.dispose()
    const selfModelPath = join(rayHome, 'self', 'self-model.json')
    const rawModel = JSON.parse(readFileSync(selfModelPath, 'utf8')) as Record<string, unknown>
    rawModel['interests'] = [
      { id: 'stale-only', topic: 'obsolete-topic', weight: 0.1, lastActiveAt: Date.now() - 8 * 86_400_000, source: 'conversation' },
    ]
    rawModel['stageGoals'] = []
    writeFileSync(selfModelPath, `${JSON.stringify(rawModel, null, 2)}\n`, 'utf8')

    await ctx.plugin(AssistantPolicyService, {
      databasePath: join(root, 'policy.sqlite'),
      rayHome,
      proposalMaintenanceIntervalMs: 0,
    })
    const raySelf = ctx.assistantPolicy.raySelf!
    await raySelf.whenReady()
    expect(raySelf.snapshot(0).selfModel.stageGoals).toEqual([])

    await ctx.plugin(AssistantProactiveService, {
      databasePath: join(root, 'proactive.sqlite'),
      profiles: [],
      reflection: { schedulerIntervalMs: 0 },
    })
    const loop = ctx.assistantProactive.rayCognitiveRuntime()!

    // 1. turn/end on <goal_round> (source.kind === 'goal') must skip idea ingestion and aftertaste free-energy spend
    const freeBefore = raySelf.energySnapshot().freeTokensUsed
    const goalSession = {
      id: 'owner-goal-skip',
      header: { cwd: workspace, agentPreset: 'standard' },
      snapshotEvents: () => [
        { seq: 1, type: 'turn/start', data: { turn: 1 } },
        { seq: 2, type: 'user/message', data: { source: { kind: 'goal', goalId: 'g-1', revision: 1, round: 1 } } },
      ],
      deriveMessages: () => [
        { role: 'user', source: { kind: 'goal' }, content: [{ type: 'text', text: '<goal_round>Objective: check</goal_round>' }] },
      ],
    }
    ;(ctx.emit as (ev: string, ...args: unknown[]) => void)('session/event', goalSession, {
      type: 'turn/end',
      data: { turn: 1, reason: { kind: 'completed' } },
    })
    await new Promise(resolve => setTimeout(resolve, 30))
    expect(raySelf.energySnapshot().freeTokensUsed).toBe(freeBefore)
    expect(loop.listIdeas({ limit: 20 })).toHaveLength(0)
    expect(llmCalls).toBe(0)

    // 2. Total >7d interest pruning persists empty interests list ([])
    const pruneRes = loop.runReflection('aftertaste', { tokens: 50, nowMs: Date.now() })
    expect(pruneRes.ok).toBe(true)
    expect(raySelf.snapshot(0).selfModel.interests).toEqual([])
    await new Promise(resolve => setTimeout(resolve, 30))

    // 3. Empty stageGoals triggers stage-review on tickReflections(bootedAt + 1000), not at t=bootedAt, and not twice
    const bootedAt = loop.schedulerStatus().bootedAt
    expect(loop.tickReflections(bootedAt).triggered).toEqual([])
    expect(loop.tickReflections(bootedAt + 1000).triggered).toEqual(['stage-review'])
    expect(raySelf.snapshot(0).selfModel.stageGoals.filter(g => g.status === 'active').length).toBeGreaterThanOrEqual(2)
    expect(loop.tickReflections(bootedAt + 2000).triggered).toEqual([])
    await new Promise(resolve => setTimeout(resolve, 30))

    // 4. mentionsTodayCount does NOT count today's reaction to an earlier day's mention, while counting today's mention even after reaction
    const oldMention = loop.ingestSignal({
      ideaId: 'idea-old-mention',
      source: 'event',
      title: 'Two-day-old mention',
      summary: 'Old mention surfaced two days ago',
      topic: 'old-mention',
      interestHint: 0.65,
      ownerValueHint: 0.65,
      autoExplore: false,
    })
    expect(oldMention.idea.tier).toBe('natural_mention')
    expect(loop.surfaceNaturalMention('old-mention', 'idea-old-mention').surfaced).toBe(true)
    expect(loop.mentionsTodayCount()).toBe(1)

    const twoDaysAgo = Date.now() - 2 * 86_400_000
    const ideasDb = new DatabaseSync(loop.databasePath)
    try {
      ideasDb.prepare('UPDATE ray_ideas SET last_mentioned_at = ?, updated_at = ? WHERE idea_id = ?')
        .run(twoDaysAgo, twoDaysAgo, 'idea-old-mention')
    } finally {
      ideasDb.close()
    }
    expect(loop.mentionsTodayCount()).toBe(0)
    loop.recordReaction('idea-old-mention', 'ignored')
    expect(loop.mentionsTodayCount()).toBe(0)

    const todayMention = loop.ingestSignal({
      ideaId: 'idea-today-mention',
      source: 'event',
      title: 'Today mention',
      summary: 'Mention surfaced today',
      topic: 'today-mention',
      interestHint: 0.65,
      ownerValueHint: 0.65,
      autoExplore: false,
    })
    expect(todayMention.idea.tier).toBe('natural_mention')
    expect(loop.surfaceNaturalMention('today-mention', 'idea-today-mention').surfaced).toBe(true)
    expect(loop.mentionsTodayCount()).toBe(1)
    loop.recordReaction('idea-today-mention', 'accepted')
    expect(loop.mentionsTodayCount()).toBe(1)
  })

  test('turn/end capture ignores time-context and compact-checkpoint, preserves real delivery query, and prunes legacy synthetic interests', async () => {
    const root = await mkdtemp(join(tmpdir(), 'proactive-synthetic-guard-'))
    roots.push(root)
    const rayHome = join(root, 'ray-home')
    const workspace = join(root, 'ws')
    const ctx = new Context()
    contexts.push(ctx)

    ctx.provide('systemPrompt' as never, { context: () => () => {} } as never)
    ctx.provide('tools' as never, { register: () => () => {} } as never)
    ctx.provide('assistantDelivery' as never, {
      ownsSession: (id: string) => id.startsWith('owner-'),
      isOwnerSessionAgent: (a: { session?: { id?: unknown } }) => String(a?.session?.id ?? '').startsWith('owner-'),
    } as never)

    await ctx.plugin(AssistantPolicyService, {
      databasePath: join(root, 'policy.sqlite'),
      rayHome,
      proposalMaintenanceIntervalMs: 0,
    })
    const raySelf = ctx.assistantPolicy.raySelf!
    await raySelf.whenReady()
    // Seed a polluted synthetic interest simulating an existing Ray Home before upgrade
    raySelf.evolveSelfModel({
      interests: [
        {
          id: 'interest-polluted',
          topic: 'Time sampled while preparing turn 18, step 1: 20',
          weight: 0.55,
          lastActiveAt: Date.now(),
          source: 'conversation',
        },
        {
          id: 'interest-real',
          topic: '理解并贴合 Owner 的日常协作节奏',
          weight: 0.75,
          lastActiveAt: Date.now(),
          source: 'conversation',
        },
      ],
      reason: 'seed pre-fix synthetic interest',
    })

    await ctx.plugin(AssistantProactiveService, {
      databasePath: join(root, 'proactive.sqlite'),
      profiles: [],
    })
    const loop = ctx.assistantProactive.rayCognitiveRuntime()!

    const realText = '帮我看看这个异步任务编排方案的可靠性'
    const timeText = 'Time sampled while preparing turn 18, step 1: 2026-12-02T01:21:27+00:00[UTC]\nBrowser time zone for this request: unavailable.'
    const checkpointText = 'This is an automatically generated checkpoint condensing an earlier span of the conversation to free up context.\n\n<compacted-summary>summary</compacted-summary>'

    // 1. Real delivery message followed by time-context AND compacted off deriveMessages() surface by compact-checkpoint
    const compactedSession = {
      id: 'owner-compacted',
      header: { cwd: workspace, agentPreset: 'standard' },
      snapshotEvents: () => [
        { seq: 1, type: 'turn/start', data: { turn: 18 } },
        {
          seq: 2,
          type: 'user/message',
          surfaceOp: 'append',
          data: { role: 'user', source: { kind: 'delivery' }, content: [{ type: 'text', text: realText }] },
        },
        {
          seq: 3,
          type: 'user/message',
          surfaceOp: 'append',
          data: { role: 'user', source: { kind: 'time-context', form: 'snapshot' }, content: [{ type: 'text', text: timeText }] },
        },
        {
          seq: 4,
          type: 'user/message',
          surfaceOp: { op: 'replace', startSeq: 2, endSeq: 3 },
          data: { role: 'user', source: { kind: 'compact-checkpoint' }, content: [{ type: 'text', text: checkpointText }] },
        },
      ],
      deriveMessages: () => [
        { role: 'user', source: { kind: 'compact-checkpoint' }, content: [{ type: 'text', text: checkpointText }] },
      ],
    }
    ;(ctx.emit as (ev: string, ...args: unknown[]) => void)('session/event', compactedSession, {
      type: 'turn/end',
      data: { turn: 18, reason: { kind: 'completed' } },
    })
    await new Promise(resolve => setTimeout(resolve, 40))

    // 2. Turn with ONLY time-context + compact-checkpoint must produce zero ideas or interests
    const syntheticOnlySession = {
      id: 'owner-synthetic-only',
      header: { cwd: workspace, agentPreset: 'standard' },
      snapshotEvents: () => [
        { seq: 1, type: 'turn/start', data: { turn: 19 } },
        {
          seq: 2,
          type: 'user/message',
          surfaceOp: 'append',
          data: { role: 'user', source: { kind: 'time-context', form: 'snapshot' }, content: [{ type: 'text', text: timeText }] },
        },
        {
          seq: 3,
          type: 'user/message',
          surfaceOp: { op: 'replace', startSeq: 1, endSeq: 2 },
          data: { role: 'user', source: { kind: 'compact-checkpoint' }, content: [{ type: 'text', text: checkpointText }] },
        },
      ],
      deriveMessages: () => [
        { role: 'user', source: { kind: 'delivery' }, content: [{ type: 'text', text: '不应该回退到上一轮消息' }] },
      ],
    }
    ;(ctx.emit as (ev: string, ...args: unknown[]) => void)('session/event', syntheticOnlySession, {
      type: 'turn/end',
      data: { turn: 19, reason: { kind: 'completed' } },
    })
    await new Promise(resolve => setTimeout(resolve, 40))

    // 3. Direct runReflection('aftertaste') with synthetic seedTopics/conversationNote ignores them and cleans polluted interests
    const directRes = loop.runReflection('aftertaste', {
      conversationNote: timeText,
      seedTopics: ['Time sampled while preparing turn 20, step 1: 20', checkpointText.slice(0, 48)],
    })
    expect(directRes.ok).toBe(true)

    const ideas = loop.listIdeas({ limit: 20 })
    expect(ideas.length).toBeGreaterThanOrEqual(1)
    expect(ideas.some(i => i.title.includes('异步任务编排方案'))).toBe(true)
    for (const idea of ideas) {
      expect(idea.title).not.toContain('Time sampled while preparing turn')
      expect(idea.title).not.toContain('automatically generated checkpoint')
      expect(idea.topic).not.toContain('Time sampled while preparing turn')
      expect(idea.title).not.toContain('不应该回退到上一轮消息')
    }

    const topics = raySelf.snapshot(0).selfModel.interests.map(i => i.topic)
    expect(topics).toContain('理解并贴合 Owner 的日常协作节奏')
    expect(topics).toContain(realText)
    expect(topics.some(t => t.includes('Time sampled while preparing turn'))).toBe(false)
    expect(topics.some(t => t.includes('automatically generated checkpoint'))).toBe(false)
  })

  test('classifyTier routes high-score internal ideas to natural_mention + silent_explore and gates only requiresExternalEffect to propose_work', async () => {
    const root = await mkdtemp(join(tmpdir(), 'proactive-classify-tier-'))
    roots.push(root)
    const rayHome = join(root, 'ray-home')
    const ctx = new Context()
    contexts.push(ctx)

    ctx.provide('systemPrompt' as never, { context: () => () => {} } as never)
    ctx.provide('tools' as never, { register: () => () => {} } as never)
    await ctx.plugin(AssistantPolicyService, {
      databasePath: join(root, 'policy.sqlite'),
      rayHome,
      proposalMaintenanceIntervalMs: 0,
    })
    await ctx.assistantPolicy.raySelf!.whenReady()
    await ctx.plugin(AssistantProactiveService, {
      databasePath: join(root, 'proactive.sqlite'),
      profiles: [],
    })
    const loop = ctx.assistantProactive.rayCognitiveRuntime()!

    // High-scoring internal idea (combinedScore = 0.9 >= proposeWorkThreshold 0.72) -> natural_mention + silent explore
    const internalHigh = loop.ingestSignal({
      ideaId: 'idea-internal-high',
      source: 'dreaming',
      title: 'Memory compaction cleanup heuristic',
      summary: 'Deduplicate redundant workspace preference notes automatically',
      topic: 'memory-compaction',
      interestHint: 0.9,
      ownerValueHint: 0.9,
      requiresExternalEffect: false,
      autoExplore: true,
    })
    expect(internalHigh.idea.tier).toBe('natural_mention')
    expect(internalHigh.explorationConsumed).toBe(true)
    expect(internalHigh.idea.status).toBe('explored')

    const surfaced = loop.surfaceNaturalMention('memory-compaction', 'idea-internal-high')
    expect(surfaced.surfaced).toBe(true)
    expect(surfaced.idea?.status).toBe('mentioned')

    // internalOnly stays silent_explore
    const internalOnly = loop.ingestSignal({
      ideaId: 'idea-internal-only',
      source: 'reflection',
      title: 'Internal index tuning',
      summary: 'Tune index bucket cache size',
      interestHint: 0.95,
      ownerValueHint: 0.95,
      internalOnly: true,
      autoExplore: false,
    })
    expect(internalOnly.idea.tier).toBe('silent_explore')

    // External effect routes to propose_work and stays blocked from natural mention
    const externalWork = loop.ingestSignal({
      ideaId: 'idea-external-work',
      source: 'conversation',
      title: 'Send external deployment alert',
      summary: 'Post notification to external webhook',
      topic: 'external-webhook',
      interestHint: 0.95,
      ownerValueHint: 0.95,
      requiresExternalEffect: true,
      autoExplore: true,
    })
    expect(externalWork.idea.tier).toBe('propose_work')
    expect(externalWork.explorationConsumed).toBe(false)
    const blockedSurface = loop.surfaceNaturalMention('external-webhook', 'idea-external-work')
    expect(blockedSurface.surfaced).toBe(false)
    expect(blockedSurface.reason).toBe('propose-work-requires-explicit-owner-consent')
  })

  test('synthesizeReflectionWithLlm resolves cross-identity conflict cluster + episodic recall without pending approvals', async () => {
    const root = await mkdtemp(join(tmpdir(), 'proactive-refl-e2e-'))
    roots.push(root)
    const rayHome = join(root, 'ray-home')
    const workspace = join(root, 'ws')
    const ctx = new Context()
    contexts.push(ctx)

    const targetUserId = 'mem-user-indent-1'
    const targetAgentId = 'mem-agent-indent-2'
    const targetRemoveId = 'mem-obsolete-3'
    const capturedPrompts: string[] = []
    const consolidationCalls: Array<{
      consolidationId: string
      idempotencyKey: string
      actor: string
      upserts?: readonly Record<string, unknown>[]
      retire?: readonly Record<string, unknown>[]
    }> = []

    interface MockRecord {
      id: string
      version: number
      kind: 'fact' | 'experience' | 'preference' | 'instruction'
      content: string
      sensitivity: 'private' | 'sensitive'
      owner: 'agent' | 'user'
      scope: 'user-global' | 'workspace'
      workspace?: string
      agentPreset?: string
      status: 'active' | 'removed' | 'superseded'
    }
    const records = new Map<string, MockRecord>([
      [targetUserId, {
        id: targetUserId,
        version: 1,
        kind: 'preference',
        content: 'Use 2-space indentation in TypeScript',
        sensitivity: 'private',
        owner: 'user',
        scope: 'workspace',
        workspace,
        status: 'active',
      }],
      [targetAgentId, {
        id: targetAgentId,
        version: 1,
        kind: 'preference',
        content: 'Use 4-space indentation in TypeScript',
        sensitivity: 'private',
        owner: 'agent',
        scope: 'workspace',
        workspace,
        agentPreset: 'primary',
        status: 'active',
      }],
      [targetRemoveId, {
        id: targetRemoveId,
        version: 1,
        kind: 'fact',
        content: 'OBSOLETE_TEMP_REMINDER_XYZ',
        sensitivity: 'private',
        owner: 'user',
        scope: 'user-global',
        status: 'active',
      }],
    ])

    const validateIdentity = (identity: {
      owner?: string
      scope?: string
      workspace?: string
      agentPreset?: string
    }): void => {
      if (identity.owner === 'user' && identity.agentPreset !== undefined) {
        throw new Error('user-owned memory must not carry an agent preset')
      }
      if (identity.owner === 'agent' && (!identity.agentPreset || identity.agentPreset.trim() === '')) {
        throw new Error('agent memory requires a non-empty agent preset')
      }
      if (identity.scope === 'workspace' && (!identity.workspace || !identity.workspace.startsWith('/'))) {
        throw new Error('workspace memory requires an absolute workspace')
      }
      if (identity.scope === 'user-global' && identity.workspace !== undefined) {
        throw new Error('user-global memory must not carry a workspace')
      }
    }

    ctx.provide('systemPrompt' as never, { context: () => () => {} } as never)
    ctx.provide('tools' as never, { register: () => () => {} } as never)
    ctx.provide('llm' as never, {
      listProviders: () => [{ id: 'mock' }],
      listModels: async () => [{ id: 'ray-fast' }],
      stream: (opts: { messages?: Array<{ content?: Array<{ text?: string }> }> }) => {
        const text = (opts.messages ?? [])
          .flatMap(m => m.content ?? [])
          .map(b => b.text ?? '')
          .join('\n')
        capturedPrompts.push(text)
        return makeTextStream(JSON.stringify({
          summary: 'Resolved indent conflict via 4-level reflection',
          memoryActions: [
            {
              op: 'merge',
              targetId: targetUserId,
              supersedesIds: [targetAgentId],
              kind: 'preference',
              content: 'Owner confirmed 2-space indentation for TypeScript',
              reason: 'User confirmed preference supersedes old agent observation',
            },
            {
              op: 'remove',
              targetId: targetRemoveId,
              reason: 'Obsolete temporary reminder',
            },
          ],
          memories: [
            { content: 'Run oxlint with --deny-warnings before delivery' },
          ],
        }), 32)
      },
    } as never)

    await ctx.plugin(AssistantPolicyService, {
      databasePath: join(root, 'policy.sqlite'),
      rayHome,
      proposalMaintenanceIntervalMs: 0,
    })
    const raySelf = ctx.assistantPolicy.raySelf!
    await raySelf.whenReady()

    ctx.provide('personalMemory' as never, {
      inspectMemorySummary: () => {
        const active = [...records.values()].filter(r => r.status === 'active')
        const c1 = records.get(targetUserId)
        const c2 = records.get(targetAgentId)
        const conflicts = c1?.status === 'active' && c2?.status === 'active'
          ? [{
              kind: 'claim-key',
              key: 'ts.indent',
              reason: 'Conflicting claim values for ts.indent',
              recordIds: [c1.id, c2.id],
              records: [c1, c2],
            }]
          : []
        return { records: active, conflicts }
      },
      episodicRuntime: () => ({
        recall: () => ({
          episodes: [{ episodeId: 'ep-1', title: 'TS formatting discussion' }],
          turns: [{ role: 'user', text: 'EPISODIC_RECALL_CANARY: please stick to 2 spaces', tainted: false }],
        }),
      }),
      consolidateMemories: (input: {
        consolidationId: string
        idempotencyKey: string
        actor: string
        reason: string
        upserts?: readonly {
          op: 'add' | 'replace'
          identity: { owner: 'agent' | 'user'; scope: 'user-global' | 'workspace'; workspace?: string; agentPreset?: string }
          id?: string
          expectedVersion?: number
          supersedesIds?: readonly string[]
          entry: { kind: MockRecord['kind']; content: string; sensitivity: 'private' }
        }[]
        retire?: readonly {
          identity: { owner: 'agent' | 'user'; scope: 'user-global' | 'workspace'; workspace?: string; agentPreset?: string }
          id: string
          expectedVersion: number
          status?: 'removed' | 'superseded'
        }[]
      }) => {
        expect(input.actor).toBe('reflection')
        consolidationCalls.push(input as never)
        for (const u of input.upserts ?? []) {
          validateIdentity(u.identity)
          if (u.op === 'replace') {
            const existing = records.get(u.id!)
            expect(existing).toBeDefined()
            expect(existing!.version).toBe(u.expectedVersion)
            records.set(u.id!, {
              ...existing!,
              content: u.entry.content,
              kind: u.entry.kind,
              version: existing!.version + 1,
            })
          } else {
            const newId = `mem-added-${records.size + 1}`
            records.set(newId, {
              id: newId,
              version: 1,
              kind: u.entry.kind,
              content: u.entry.content,
              sensitivity: 'private',
              owner: u.identity.owner,
              scope: u.identity.scope,
              ...(u.identity.workspace === undefined ? {} : { workspace: u.identity.workspace }),
              ...(u.identity.agentPreset === undefined ? {} : { agentPreset: u.identity.agentPreset }),
              status: 'active',
            })
          }
          for (const supId of u.supersedesIds ?? []) {
            const target = records.get(supId)
            expect(target).toBeDefined()
            // Enforce identity scoping invariant for supersedesIds
            expect(target!.owner).toBe(u.identity.owner)
            expect(target!.scope).toBe(u.identity.scope)
            target!.status = 'superseded'
          }
        }
        for (const r of input.retire ?? []) {
          validateIdentity(r.identity)
          const existing = records.get(r.id)
          expect(existing).toBeDefined()
          expect(existing!.version).toBe(r.expectedVersion)
          existing!.status = r.status ?? 'removed'
        }
        raySelf.recordAutobiography({
          kind: 'reflection',
          summary: input.reason,
          reason: input.reason,
          targetRef: `memory-consolidation:${input.consolidationId}`,
        })
        return { consolidationId: input.consolidationId, upserted: [], retired: [], supersededIds: [], replayed: false }
      },
    } as never)

    await ctx.plugin(AssistantProactiveService, {
      databasePath: join(root, 'proactive.sqlite'),
      profiles: [],
    })
    const loop = ctx.assistantProactive.rayCognitiveRuntime()!
    const reflRes = loop.runReflection('daily-diary', { tokens: 100 })
    expect(reflRes.ok).toBe(true)

    for (let i = 0; i < 60 && loop.schedulerStatus().inFlightTasks > 0; i += 1) {
      await new Promise(resolve => setTimeout(resolve, 10))
    }
    await loop.dispose()

    expect(capturedPrompts.length).toBeGreaterThanOrEqual(1)
    expect(capturedPrompts[0]).toContain(targetUserId)
    expect(capturedPrompts[0]).toContain('ts.indent')
    expect(capturedPrompts[0]).toContain('EPISODIC_RECALL_CANARY')

    expect(consolidationCalls).toHaveLength(1)
    const active = [...records.values()].filter(r => r.status === 'active')
    expect(active.some(r => r.content.includes('Owner confirmed 2-space indentation'))).toBe(true)
    expect(active.some(r => r.content.includes('Run oxlint with --deny-warnings'))).toBe(true)
    // Cross-identity agent target must have been retired (not skipped in supersedesIds)
    expect(records.get(targetAgentId)!.status).toBe('superseded')
    expect(records.get(targetRemoveId)!.status).toBe('removed')

    const bio = raySelf.snapshot(20).recentAutobiography
    expect(bio.some(e => e.targetRef === `memory-consolidation:reflection:${reflRes.reflection!.reflectionId}`)).toBe(true)
  })

  test('persists lastDailyAt/lastWeeklyAt across restarts and filters trivial, duplicate, and annoyed/vetoed ideas', async () => {
    const root = await mkdtemp(join(tmpdir(), 'ray-cog-slice3-'))
    roots.push(root)
    const rayHome = join(root, 'ray-home')
    const workspace = join(root, 'workspace')
    await mkdir(workspace, { recursive: true })

    // 1) Boot #1: run daily-diary and weekly-review at an old timestamp (26 hours ago)
    const ctx1 = new Context()
    contexts.push(ctx1)
    await ctx1.plugin(AssistantPolicyService, {
      databasePath: join(root, 'policy1.sqlite'),
      rayHome,
      toolDefaultEffect: 'allow',
    })
    await ctx1.assistantPolicy.raySelf!.whenReady()
    await ctx1.plugin(AssistantProactiveService, {
      databasePath: join(root, 'proactive1.sqlite'),
      profiles: [],
    })
    const loop1 = ctx1.assistantProactive.rayCognitiveRuntime()!
    const oldTs = Date.now() - 26 * 3_600_000
    expect(loop1.runReflection('daily-diary', { nowMs: oldTs }).ok).toBe(true)
    expect(loop1.runReflection('weekly-review', { nowMs: oldTs }).ok).toBe(true)

    // Trivial greetings/chitchat stay on 'hold' with zero free-energy exploration
    const trivialHi = loop1.ingestSignal({
      source: 'conversation',
      title: 'hi',
      summary: 'hi',
      autoExplore: true,
    })
    expect(trivialHi.idea.tier).toBe('hold')
    expect(trivialHi.explorationConsumed).toBe(false)

    const trivialOk = loop1.ingestSignal({
      source: 'conversation',
      title: '好的！',
      summary: '收到，谢谢',
      autoExplore: true,
    })
    expect(trivialOk.idea.tier).toBe('hold')
    expect(trivialOk.explorationConsumed).toBe(false)

    // Near-duplicate auto-ingested signal is deduplicated instead of re-spending free energy
    const firstSubstantive = loop1.ingestSignal({
      source: 'dreaming',
      title: 'Optimize Ray episodic recall cache eviction policy',
      summary: 'Evaluate LRU cache eviction thresholds for episodic recall blocks across long sessions',
      topic: 'episodic-recall-cache',
      autoExplore: false,
    })
    const duplicateSignal = loop1.ingestSignal({
      source: 'dreaming',
      title: 'Optimize Ray episodic recall cache eviction policy',
      summary: 'Evaluate LRU cache eviction thresholds for episodic recall blocks across long sessions',
      topic: 'episodic-recall-cache',
      autoExplore: true,
    })
    expect(duplicateSignal.idea.ideaId).toBe(firstSubstantive.idea.ideaId)
    expect(duplicateSignal.explorationConsumed).toBe(false)

    // Annoyed/vetoed topic downgrades future related ideas to 'hold'
    const annoyedSeed = loop1.ingestSignal({
      ideaId: 'idea-annoy-seed',
      source: 'event',
      title: 'Daily stock price push reminder',
      summary: 'Send stock price notifications every morning automatically',
      topic: 'stock-price-reminder',
      interestHint: 0.85,
      ownerValueHint: 0.85,
      autoExplore: false,
    })
    loop1.recordReaction(annoyedSeed.idea.ideaId, 'annoyed')
    const afterAnnoy = loop1.ingestSignal({
      ideaId: 'idea-annoy-follow',
      source: 'event',
      title: 'Daily stock price push reminder update',
      summary: 'Another stock price notification idea',
      topic: 'stock-price-reminder',
      interestHint: 0.85,
      ownerValueHint: 0.85,
      autoExplore: true,
    })
    expect(afterAnnoy.idea.tier).toBe('hold')
    expect(afterAnnoy.explorationConsumed).toBe(false)

    await loop1.dispose()
    await ctx1.fiber.dispose()

    // 2) Boot #2 on the SAME rayHome: persisted lastDailyAt/lastWeeklyAt survive restart!
    const ctx2 = new Context()
    contexts.push(ctx2)
    await ctx2.plugin(AssistantPolicyService, {
      databasePath: join(root, 'policy2.sqlite'),
      rayHome,
      toolDefaultEffect: 'allow',
    })
    await ctx2.assistantPolicy.raySelf!.whenReady()
    await ctx2.plugin(AssistantProactiveService, {
      databasePath: join(root, 'proactive2.sqlite'),
      profiles: [],
    })
    const loop2 = ctx2.assistantProactive.rayCognitiveRuntime()!
    const status2 = loop2.schedulerStatus()
    expect(status2.lastDailyAt).toBe(oldTs)
    expect(status2.lastWeeklyAt).toBe(oldTs)

    // Because lastDailyAt was 26h ago (> 24h), daily-diary triggers on tick without resetting to bootedAt,
    // while weekly-review (26h < 7d) does NOT re-trigger prematurely!
    const tick = loop2.tickReflections(Date.now())
    expect(tick.triggered).toContain('daily-diary')
    expect(tick.triggered).not.toContain('weekly-review')
  })
})
