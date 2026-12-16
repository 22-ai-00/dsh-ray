import { createInboxStub, MemorySessionDataService } from '@deepseek-ai/dsh-agent-loop-testkit'
import { Context } from '@deepseek-ai/cordis'
import type { Agent } from '@deepseek-ai/dsh-agent'
import { createAssistantMessage, createUserMessage } from '@deepseek-ai/dsh-llm'
import { SessionId, SessionLogOffset, SESSION_FORMAT_VERSION } from '@deepseek-ai/dsh-session'
import SessionProjectionRegistry from '@deepseek-ai/dsh-session-projection'
import { Session } from '@deepseek-ai/dsh-session-store'
import SystemPrompt, { renderContextSections } from '@deepseek-ai/dsh-system-prompt'
import Tools from '@deepseek-ai/dsh-tools'
import * as NativeToolRegistry from '@deepseek-ai/dsh-tool-registry-native'
import { AssistantPolicyService } from '@dsh-ray/assistant-policy'
import { createHash } from 'node:crypto'
import { mkdirSync, readFileSync, writeFileSync } from 'node:fs'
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
    options: {},
    session,
    inbox: createInboxStub(),
    ctx: new Context(),
    status: 'idle',
    model: { current: () => ({ provider: 'mock', model: 'ray-fast' }), select: () => {} },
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

function appendTurn(session: Session, turn: number, userText: string, assistantText: string, time = 1_700_000_000_000 + turn * 1000): void {
  const s = session as unknown as { append(type: string, data: unknown, opts?: unknown): void }
  s.append('turn/start', { turn }, { time })
  s.append('user/message', createUserMessage({
    content: [{ type: 'text', text: userText }],
    source: { kind: 'user' },
  }), { surfaceOp: 'append', time })
  s.append('assistant/message', {
    turn,
    step: 1,
    attemptId: `att-${turn}`,
    revision: 1,
    message: createAssistantMessage({
      content: [{ type: 'text', text: assistantText }],
      source: { provider: 'mock', model: 'ray-fast' },
    }),
  }, { surfaceOp: 'append', time })
  s.append('turn/end', { turn, reason: { kind: 'completed' } }, { time })
}

function sha256File(path: string): string {
  return createHash('sha256').update(readFileSync(path)).digest('hex')
}

describe('RayEpisodicRuntime Feature 18 semantic auto-recall & taught artifact sync', () => {
  test('ranks rare CJK/identifier hits above noisy common terms beyond recent-8, escapes LIKE wildcards, and survives FTS5 metachars', async () => {
    const root = await mkdtemp(join(tmpdir(), 'pm-f18-rank-'))
    roots.push(root)
    const rayHome = join(root, 'ray-home')
    const workspace = join(root, 'ws')
    const ctx = new Context()
    contexts.push(ctx)

    await ctx.plugin(MemorySessionDataService)
    await ctx.plugin(SessionProjectionRegistry)
    await ctx.plugin(SystemPrompt)
    await ctx.plugin(Tools)
    await ctx.plugin(NativeToolRegistry)
    await ctx.plugin(AssistantPolicyService, {
      databasePath: join(root, 'policy.sqlite'),
      rayHome,
      proposalMaintenanceIntervalMs: 0,
    })
    await ctx.assistantPolicy.raySelf!.whenReady()
    await ctx.plugin(PersonalMemoryService, {
      databasePath: join(root, 'memory.sqlite'),
      approvalMode: 'delivery-or-headless',
      episodicIdleSplitMs: 100,
    })

    const { session } = makeAgent('owner-rank', workspace)
    // Episode 1 contains rare targets + literal % and _ + {{var}} template syntax
    appendTurn(
      session,
      1,
      '归档参数：暗礁坐标-X47，Sentinel 端口 26379，Kafka session.timeout.ms=45000，模板 {{not_a_variable}}',
      '已原话记录 AZURE_KEY_741 -> vault-west-09 与 100%_exact_match',
      1_700_000_001_000,
    )
    // Add 14 newer episodes that all mention common word "节点" & "参数" to push Episode 1 out of recent-8
    for (let ep = 2; ep <= 15; ep += 1) {
      appendTurn(
        session,
        ep,
        `常规巡检第 ${ep} 轮：节点状态正常，参数核验完成`,
        `第 ${ep} 轮节点参数全部正常`,
        1_700_000_000_000 + ep * 10_000,
      )
    }

    const epRt = ctx.personalMemory.episodicRuntime()!
    epRt.captureSessionTurns(session)
    const reefRecall = epRt.recall({ query: '之前提过的暗礁坐标和 Sentinel 端口是多少？', limit: 3 })
    expect(reefRecall.turns.some(t => t.text.includes('暗礁坐标-X47') && t.text.includes('26379'))).toBe(true)

    const kafkaRecall = epRt.recall({ query: 'Kafka 防抖参数 session.timeout.ms 是多少', limit: 3 })
    expect(kafkaRecall.turns.some(t => t.text.includes('session.timeout.ms=45000'))).toBe(true)

    // LIKE wildcard escaping: querying 100%_exact must match literal % and _, and %%%% must not match arbitrary rows
    const escapedHit = epRt.recall({ query: '100%_exact_match', limit: 3 })
    expect(escapedHit.turns.some(t => t.text.includes('100%_exact_match'))).toBe(true)
    const wildcardNonMatch = epRt.recall({ query: '%%%%', limit: 3 })
    expect(wildcardNonMatch.turns).toHaveLength(0)

    // FTS5 / SQL special characters must never throw
    const evilRes = epRt.recall({ query: '"unclosed OR 1=1; -- \' * ( ) [ ]' })
    expect(Array.isArray(evilRes.turns)).toBe(true)

    // Verify separate-channel ray:episodic-recall via agent/pre-step (offloaded from runtime-context) with {{not_a_variable}} literal preserved
    const active = makeAgent('owner-query-live', workspace)
    const userMsg = createUserMessage({
      content: [{ type: 'text', text: '帮我确认一下之前的 AZURE_KEY_741 和 {{not_a_variable}}' }],
      source: { kind: 'user' },
    })
    const step1Decision = await (ctx.waterfall as (ev: string, p: unknown, fn: () => unknown) => Promise<{
      kind: string
      messages: Array<{ source?: { kind?: string; form?: string }; content: Array<{ type: string; text?: string }> }>
    }>)(
      'agent/pre-step',
      {
        agent: active.agent,
        messages: [userMsg],
        turn: 1,
        step: 1,
        signal: new AbortController().signal,
        modelSelection: { provider: 'mock', model: 'ray-fast' },
      },
      () => ({ kind: 'enter', messages: [userMsg] }),
    )
    expect(step1Decision.kind).toBe('enter')
    const recallInjected = step1Decision.messages.find(m => m.source?.kind === 'ray-episodic' && m.source?.form === 'recall')
    expect(recallInjected).toBeDefined()
    const rendered = recallInjected!.content.map(b => b.text ?? '').join('\n')
    expect(rendered).toContain('AZURE_KEY_741 -> vault-west-09')
    expect(rendered).toContain('{{not_a_variable}}')
    // Self-echo exclusion: active query itself is not duplicated when historical matches exist
    expect(rendered).not.toContain('帮我确认一下之前的 AZURE_KEY_741 和 {{not_a_variable}}')
    // Base runtime-context no longer carries episodic-recall payload
    const assembled = await ctx.systemPrompt.assemble({
      scope: active.agent as never,
      agent: active.agent,
    } as never)
    expect(renderContextSections(assembled).map(s => s.text).join('\n')).not.toContain('vault-west-09')

    // Step 2 of tool loop (pre-step with empty messages) preserves activeTurnQueries until turn/end clears it
    const step2Decision = await (ctx.waterfall as (ev: string, p: unknown, fn: () => unknown) => Promise<{
      kind: string
      messages: Array<{ source?: { kind?: string }; content: Array<{ type: string; text?: string }> }>
    }>)(
      'agent/pre-step',
      {
        agent: active.agent,
        messages: [],
        turn: 1,
        step: 2,
        signal: new AbortController().signal,
        modelSelection: { provider: 'mock', model: 'ray-fast' },
      },
      () => ({ kind: 'enter', messages: [] }),
    )
    expect(step2Decision.messages.some(m => m.source?.kind === 'ray-episodic')).toBe(false)
    expect(epRt.renderTopicRecallPrompt({
      query: 'AZURE_KEY_741',
      agent: active.agent,
      session: active.agent.session,
    })?.text).toContain('vault-west-09')

    // Non-owner / subagent / memory-extract isolation on agent/pre-step
    const sub = makeAgent('sub-rec', workspace, { origin: 'subagent' })
    const subDecision = await (ctx.waterfall as (ev: string, p: unknown, fn: () => unknown) => Promise<{
      messages: Array<{ content: Array<{ text?: string }> }>
    }>)(
      'agent/pre-step',
      {
        agent: sub.agent,
        messages: [userMsg],
        turn: 1,
        step: 1,
        signal: new AbortController().signal,
        modelSelection: { provider: 'mock', model: 'ray-fast' },
      },
      () => ({ kind: 'enter', messages: [userMsg] }),
    )
    expect(subDecision.messages.flatMap(m => m.content.map(b => b.text ?? '')).join('\n')).not.toContain('vault-west-09')

    const memExt = makeAgent('memory-extract-99', workspace)
    const memExtDecision = await (ctx.waterfall as (ev: string, p: unknown, fn: () => unknown) => Promise<{
      messages: Array<{ content: Array<{ text?: string }> }>
    }>)(
      'agent/pre-step',
      {
        agent: memExt.agent,
        messages: [userMsg],
        turn: 1,
        step: 1,
        signal: new AbortController().signal,
        modelSelection: { provider: 'mock', model: 'ray-fast' },
      },
      () => ({ kind: 'enter', messages: [userMsg] }),
    )
    expect(memExtDecision.messages.flatMap(m => m.content.map(b => b.text ?? '')).join('\n')).not.toContain('vault-west-09')
  })

  test('syncTaughtArtifacts is a strict no-op without taught JSONL files and skips corrupt lines when present', async () => {
    const root = await mkdtemp(join(tmpdir(), 'pm-f18-taught-sync-'))
    roots.push(root)
    const rayHome = join(root, 'ray-home')
    const workspace = join(root, 'ws')
    const ctx = new Context()
    contexts.push(ctx)

    await ctx.plugin(MemorySessionDataService)
    await ctx.plugin(SessionProjectionRegistry)
    await ctx.plugin(SystemPrompt)
    await ctx.plugin(Tools)
    await ctx.plugin(NativeToolRegistry)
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

    const epRt = ctx.personalMemory.episodicRuntime()!
    const digestBefore = sha256File(epRt.databasePath)
    // Repeated recall/render without taught files must not mutate episodes.sqlite
    expect(epRt.recall({ query: 'anything' }).turns).toEqual([])
    expect(epRt.renderPromptContext({ query: 'anything' })).toBe('')
    expect(sha256File(epRt.databasePath)).toBe(digestBefore)

    // Write pre-seeded taught-memories.jsonl & reflections/taught.jsonl with corrupt lines
    mkdirSync(join(rayHome, 'state'), { recursive: true })
    mkdirSync(join(rayHome, 'reflections'), { recursive: true })
    writeFileSync(
      join(rayHome, 'state', 'taught-memories.jsonl'),
      [
        '{corrupt json',
        JSON.stringify({
          id: 'tm-1',
          kind: 'semantic',
          content: 'TAUGHT_MEM_TOKEN_777 传授内存条调优',
          provenance: { origin: 'taught', teacherRayId: 'teacher-alpha', teacherName: '老师Alpha' },
          createdAt: Date.now(),
        }),
      ].join('\n') + '\n',
      'utf8',
    )
    writeFileSync(
      join(rayHome, 'reflections', 'taught.jsonl'),
      [
        'not valid json',
        JSON.stringify({
          reflectionId: 'tr-1',
          cadence: 'weekly-review',
          summary: 'TAUGHT_REFL_TOKEN_888 传授复盘结论',
          teacherRayId: 'teacher-alpha',
        }),
      ].join('\n') + '\n',
      'utf8',
    )

    const memHit = epRt.recall({ query: 'TAUGHT_MEM_TOKEN_777' })
    expect(memHit.turns.some(t => t.text.includes('TAUGHT_MEM_TOKEN_777') && t.channel === 'taught:teacher-alpha')).toBe(true)

    const reflHit = epRt.recall({ query: 'TAUGHT_REFL_TOKEN_888' })
    expect(reflHit.turns.some(t => t.text.includes('TAUGHT_REFL_TOKEN_888') && t.channel === 'taught:teacher-alpha')).toBe(true)

    const { agent } = makeAgent('owner-taught-prompt', workspace)
    const promptRendered = epRt.renderPromptContext({ query: 'TAUGHT_REFL_TOKEN_888', agent })
    expect(promptRendered).toContain('TAUGHT_REFL_TOKEN_888')
    expect(promptRendered).toContain('传授来源: teacher-alpha')
  })

  test('ranks CJK particle-split compounds (主从/对称/向量) on long queries above high-DF distractors and matches literal punctuation-only queries', async () => {
    const root = await mkdtemp(join(tmpdir(), 'pm-f18-cjk-long-'))
    roots.push(root)
    const rayHome = join(root, 'ray-home')
    const workspace = join(root, 'ws')
    const ctx = new Context()
    contexts.push(ctx)

    await ctx.plugin(MemorySessionDataService)
    await ctx.plugin(SessionProjectionRegistry)
    await ctx.plugin(SystemPrompt)
    await ctx.plugin(Tools)
    await ctx.plugin(NativeToolRegistry)
    await ctx.plugin(AssistantPolicyService, {
      databasePath: join(root, 'policy.sqlite'),
      rayHome,
      proposalMaintenanceIntervalMs: 0,
    })
    await ctx.assistantPolicy.raySelf!.whenReady()
    await ctx.plugin(PersonalMemoryService, {
      databasePath: join(root, 'memory.sqlite'),
      approvalMode: 'delivery-or-headless',
      episodicIdleSplitMs: 100,
    })

    const { session } = makeAgent('owner-cjk-long', workspace)
    // Episode 1: rare compound "主从" (severed by CJK_PARTICLE_SPLIT_RE on 从)
    appendTurn(
      session,
      1,
      '热备切换：主从切换协议V9',
      '主从切换采用双心跳机制',
      1_700_000_001_000,
    )
    // Episode 2: rare compounds "对称" / "向量"
    appendTurn(
      session,
      2,
      '检索内核：采用对称向量量化索引结构V4',
      '对称向量检索支持低延迟余弦召回',
      1_700_000_005_000,
    )
    // Episodes 3..16: 14 distractor episodes matching common terms "数据库", "配置", "方案", "细节", "系统", "索引"
    for (let ep = 3; ep <= 16; ep += 1) {
      appendTurn(
        session,
        ep,
        `常规数据库配置方案细节第${ep}条：系统索引策略常规说明`,
        `已记录数据库配置方案细节${ep}`,
        1_700_000_000_000 + ep * 10_000,
      )
    }
    // Episode 17: literal punctuation-only anchor
    appendTurn(
      session,
      17,
      '保留字面符号 %%%% 校验锚点',
      '已确认 %%%% 符号原样存档',
      1_700_000_200_000,
    )

    const epRt = ctx.personalMemory.episodicRuntime()!
    epRt.captureSessionTurns(session)

    // Challenger reproduction: "主从" must rank #1 above 14 common distractor episodes
    const masterSlaveTop1 = epRt.recall({
      query: '请帮忙确认一下之前提过的数据库主从配置方案和细节',
      limit: 1,
    })
    expect(masterSlaveTop1.turns).toHaveLength(1)
    expect(masterSlaveTop1.turns[0]!.text).toContain('主从')

    const masterSlaveTop3 = epRt.recall({
      query: '请帮忙确认一下之前提过的数据库主从配置方案和细节',
      limit: 3,
    })
    expect(masterSlaveTop3.turns.some(t => t.text.includes('热备切换：主从切换协议V9'))).toBe(true)
    expect(masterSlaveTop3.turns.some(t => t.text.includes('主从切换采用双心跳机制'))).toBe(true)

    // 45+ char CJK query with tail compounds "对称" and "向量"
    const longCjkQuery = '麻烦帮忙认真核对一下刚才我们在系统架构讨论会上详细整理过的关于对称向量索引策略的完整配置方案细节'
    expect(longCjkQuery.length).toBeGreaterThanOrEqual(45)
    const longCjkHit = epRt.recall({ query: longCjkQuery, limit: 3 })
    expect(longCjkHit.turns.some(t => t.text.includes('对称向量'))).toBe(true)

    // Punctuation-only query matches literal '%%%%' when stored, and returns [] when absent
    const punctHit = epRt.recall({ query: '%%%%', limit: 3 })
    expect(punctHit.turns.some(t => t.text.includes('%%%%'))).toBe(true)
    const punctMiss = epRt.recall({ query: '####', limit: 3 })
    expect(punctMiss.turns).toHaveLength(0)
  })

  test('self-echo filter uses session/turn identity rather than global text equality', async () => {
    const root = await mkdtemp(join(tmpdir(), 'pm-f18-self-echo-'))
    roots.push(root)
    const rayHome = join(root, 'ray-home')
    const workspace = join(root, 'ws')
    const ctx = new Context()
    contexts.push(ctx)

    await ctx.plugin(MemorySessionDataService)
    await ctx.plugin(SessionProjectionRegistry)
    await ctx.plugin(SystemPrompt)
    await ctx.plugin(Tools)
    await ctx.plugin(NativeToolRegistry)
    await ctx.plugin(AssistantPolicyService, {
      databasePath: join(root, 'policy.sqlite'),
      rayHome,
      proposalMaintenanceIntervalMs: 0,
    })
    await ctx.assistantPolicy.raySelf!.whenReady()
    await ctx.plugin(PersonalMemoryService, {
      databasePath: join(root, 'memory.sqlite'),
      approvalMode: 'delivery-or-headless',
      episodicIdleSplitMs: 100,
    })

    const hist = makeAgent('owner-hist-echo', workspace)
    appendTurn(hist.session, 1, '短暗语：ALPHA_ECHO_ONLY', '收到，已保存 ALPHA_ECHO_ONLY。', 1_700_000_001_000)
    for (let ep = 2; ep <= 11; ep += 1) {
      appendTurn(hist.session, ep, `无关话题 ${ep}`, `无关回复 ${ep}`, 1_700_000_000_000 + ep * 10_000)
    }

    const epRt = ctx.personalMemory.episodicRuntime()!
    epRt.captureSessionTurns(hist.session)

    // Direct renderPromptContext without an active persisted self turn preserves the historical user turn
    const directRendered = epRt.renderPromptContext({ query: '短暗语：ALPHA_ECHO_ONLY' })
    expect(directRendered).toContain('- [session | user | 短暗语：ALPHA_ECHO_ONLY] 短暗语：ALPHA_ECHO_ONLY')

    // Post-turn/end recall on a live session excludes ONLY the current session's just-persisted turnId,
    // preserving historical turns with identical text from earlier sessions or episodes
    const live = makeAgent('owner-live-echo', workspace)
    appendTurn(live.session, 1, '短暗语：ALPHA_ECHO_ONLY', '当前会话确认收到。', 1_700_000_500_000)
    epRt.captureSessionTurns(live.session)

    const assembled = await ctx.systemPrompt.assemble({
      scope: live.agent as never,
      agent: live.agent,
    } as never)
    expect(renderContextSections(assembled).map(s => s.text).join('\n')).not.toContain('<episodic_recall>')
    const rendered = epRt.renderTopicRecallPrompt({
      query: '短暗语：ALPHA_ECHO_ONLY',
      agent: live.agent,
    })?.text ?? ''
    // Historical turn from hist.session is still surfaced despite identical text
    expect(rendered).toContain('- [session | user | 短暗语：ALPHA_ECHO_ONLY] 短暗语：ALPHA_ECHO_ONLY')
    // Post-turn/end self-echo from live.session is excluded when unique to current turn
    const liveOnly = makeAgent('owner-live-unique', workspace)
    appendTurn(liveOnly.session, 1, '独特自回声：UNIQUE_CURRENT_TURN_99', '对应历史关键词：AZURE_KEY_741', 1_700_000_600_000)
    epRt.captureSessionTurns(liveOnly.session)
    const liveOnlyRendered = epRt.renderTopicRecallPrompt({
      query: '独特自回声：UNIQUE_CURRENT_TURN_99',
      agent: liveOnly.agent,
    })?.text ?? ''
    expect(liveOnlyRendered).toContain('对应历史关键词：AZURE_KEY_741')
    expect(liveOnlyRendered).not.toContain('- [session | user |')
  })

  test('ranks rare 2-char CJK targets above high-DF English/CJK boilerplate phrases (case1C/1G/1H)', async () => {
    const root = await mkdtemp(join(tmpdir(), 'pm-f18-idf-mixed-'))
    roots.push(root)
    const rayHome = join(root, 'ray-home')
    const workspace = join(root, 'ws')
    const ctx = new Context()
    contexts.push(ctx)

    await ctx.plugin(MemorySessionDataService)
    await ctx.plugin(SessionProjectionRegistry)
    await ctx.plugin(SystemPrompt)
    await ctx.plugin(Tools)
    await ctx.plugin(NativeToolRegistry)
    await ctx.plugin(AssistantPolicyService, {
      databasePath: join(root, 'policy.sqlite'),
      rayHome,
      proposalMaintenanceIntervalMs: 0,
    })
    await ctx.assistantPolicy.raySelf!.whenReady()
    await ctx.plugin(PersonalMemoryService, {
      databasePath: join(root, 'memory.sqlite'),
      approvalMode: 'delivery-or-headless',
      episodicIdleSplitMs: 100,
    })

    // Mixed high-DF underscore English identifiers (case1C), plain >=6-char English words (case1G),
    // and high-DF 6+ char CJK boilerplate phrases (case1H) vs rare 2-char CJK compound "主从"
    const sMixed = makeAgent('owner-idf-mixed', workspace)
    appendTurn(sMixed.session, 1, '核心切换：主从容灾协议V9', '主从容灾采用双心跳机制', 1_700_000_001_000)
    for (let ep = 2; ep <= 15; ep += 1) {
      appendTurn(
        sMixed.session,
        ep,
        `database_config protocol_v2 cluster_status service_detail item_${ep}`,
        `ack database_config protocol_v2 cluster_status service_detail ${ep}`,
        1_700_000_000_000 + ep * 10_000,
      )
    }
    for (let ep = 16; ep <= 30; ep += 1) {
      appendTurn(
        sMixed.session,
        ep,
        `database configuration protocol details service cluster ${ep}`,
        `ack database configuration protocol details service cluster ${ep}`,
        1_700_000_000_000 + ep * 10_000,
      )
    }
    for (let ep = 31; ep <= 45; ep += 1) {
      appendTurn(
        sMixed.session,
        ep,
        `常规数据库高可用集群配置与监控告警参数细节第${ep}条`,
        `已归档常规数据库高可用集群配置与监控告警参数细节${ep}`,
        1_700_000_000_000 + ep * 10_000,
      )
    }

    const epRt = ctx.personalMemory.episodicRuntime()!
    epRt.captureSessionTurns(sMixed.session)

    const mixedUnderscoreHit = epRt.recall({
      query: '请确认 database_config protocol_v2 cluster_status service_detail 中的主从策略',
      limit: 3,
    })
    expect(mixedUnderscoreHit.turns.length).toBeGreaterThan(0)
    expect(mixedUnderscoreHit.turns[0]!.text).toContain('主从')
    expect(mixedUnderscoreHit.turns.some(t => t.text.includes('核心切换：主从容灾协议V9'))).toBe(true)

    const plainEnglishHit = epRt.recall({
      query: '请确认 database configuration protocol details service cluster 中的主从策略',
      limit: 3,
    })
    expect(plainEnglishHit.turns.length).toBeGreaterThan(0)
    expect(plainEnglishHit.turns[0]!.text).toContain('主从')
    expect(plainEnglishHit.turns.some(t => t.text.includes('核心切换：主从容灾协议V9'))).toBe(true)

    const cjkBoilerplateHit = epRt.recall({
      query: '请帮忙确认一下之前提过的常规数据库高可用集群配置与监控告警参数细节中的主从策略',
      limit: 3,
    })
    expect(cjkBoilerplateHit.turns.length).toBeGreaterThan(0)
    expect(cjkBoilerplateHit.turns[0]!.text).toContain('主从')
    expect(cjkBoilerplateHit.turns.some(t => t.text.includes('核心切换：主从容灾协议V9'))).toBe(true)
  })

  test('retains tail CJK bigrams on 70+ and 200+ char queries and ranks target #1 (case1F)', async () => {
    const root = await mkdtemp(join(tmpdir(), 'pm-f18-tail-cjk-'))
    roots.push(root)
    const rayHome = join(root, 'ray-home')
    const workspace = join(root, 'ws')
    const ctx = new Context()
    contexts.push(ctx)

    await ctx.plugin(MemorySessionDataService)
    await ctx.plugin(SessionProjectionRegistry)
    await ctx.plugin(SystemPrompt)
    await ctx.plugin(Tools)
    await ctx.plugin(NativeToolRegistry)
    await ctx.plugin(AssistantPolicyService, {
      databasePath: join(root, 'policy.sqlite'),
      rayHome,
      proposalMaintenanceIntervalMs: 0,
    })
    await ctx.assistantPolicy.raySelf!.whenReady()
    await ctx.plugin(PersonalMemoryService, {
      databasePath: join(root, 'memory.sqlite'),
      approvalMode: 'delivery-or-headless',
      episodicIdleSplitMs: 100,
    })

    const sTail = makeAgent('owner-tail-cjk', workspace)
    appendTurn(sTail.session, 1, '绝密算法：向量校验策略', '在位对称向量把控完成', 1_700_001_001_000)
    for (let ep = 2; ep <= 18; ep += 1) {
      appendTurn(
        sTail.session,
        ep,
        `常规分布式微服务集群多活架构治理方案评审会议纪要内容第${ep}条`,
        `已归档常规分布式微服务集群多活架构治理方案评审会议纪要${ep}`,
        1_700_001_000_000 + ep * 10_000,
      )
    }

    const epRt = ctx.personalMemory.episodicRuntime()!
    epRt.captureSessionTurns(sTail.session)

    const query70 = '请帮忙确认一下我们之前在讨论与评审常规分布式微服务集群多活架构治理方案和系统运行细节和会议纪要与历史记录的时候给核心网关设定过的那个最终向量'
    expect(query70.length).toBeGreaterThanOrEqual(70)
    const hit70Top1 = epRt.recall({ query: query70, limit: 1 })
    expect(hit70Top1.turns).toHaveLength(1)
    expect(hit70Top1.turns[0]!.text).toContain('向量')

    const hit70 = epRt.recall({ query: query70, limit: 3 })
    expect(hit70.turns.some(t => t.text.includes('绝密算法：向量校验策略'))).toBe(true)
    expect(hit70.turns[0]!.text).toContain('向量')

    const filler200 = '甲乙丙丁戊己庚辛壬癸子丑寅卯辰巳午未申酉戌亥金木水火土东西南北中春夏秋冬风花雪月诗书礼乐琴棋书画山川湖海云雾雷电霜雪冰露松竹梅兰菊荷莲桂'
    const query200 = `${filler200}${filler200}与${query70}`
    expect(query200.length).toBeGreaterThanOrEqual(200)
    const hit200 = epRt.recall({ query: query200, limit: 3 })
    expect(hit200.turns.some(t => t.text.includes('绝密算法：向量校验策略'))).toBe(true)
  })

  test('retrieves particle-bounded and non-particle 2-char CJK compounds at any position on 46–225+ char queries', async () => {
    const root = await mkdtemp(join(tmpdir(), 'pm-f18-cjk-positions-'))
    roots.push(root)
    const rayHome = join(root, 'ray-home')
    const workspace = join(root, 'ws')

    // Part A: 1-episode DB + 46-char particle-bounded query (>= 13 particle-split subRuns)
    const ctxSolo = new Context()
    contexts.push(ctxSolo)
    await ctxSolo.plugin(MemorySessionDataService)
    await ctxSolo.plugin(SessionProjectionRegistry)
    await ctxSolo.plugin(SystemPrompt)
    await ctxSolo.plugin(Tools)
    await ctxSolo.plugin(NativeToolRegistry)
    await ctxSolo.plugin(AssistantPolicyService, {
      databasePath: join(root, 'policy-solo.sqlite'),
      rayHome: join(rayHome, 'solo'),
      proposalMaintenanceIntervalMs: 0,
    })
    await ctxSolo.assistantPolicy.raySelf!.whenReady()
    await ctxSolo.plugin(PersonalMemoryService, {
      databasePath: join(root, 'memory-solo.sqlite'),
      approvalMode: 'delivery-or-headless',
      episodicIdleSplitMs: 100,
    })

    const soloAgent = makeAgent('owner-solo-46', workspace)
    appendTurn(soloAgent.session, 1, '绝密暗礁坐标-X47', '暗礁坐标已归档', 1_700_002_001_000)
    const epSolo = ctxSolo.personalMemory.episodicRuntime()!
    epSolo.captureSessionTurns(soloAgent.session)

    const q46 = '关于数据库和网关和集群和配置和监控和日志和报警和链路和灰度和容灾和限流和降级和暗礁的具体规则'
    expect(q46.length).toBe(46)
    const soloHit = epSolo.recall({ query: q46, limit: 3 })
    expect(soloHit.turns.length).toBeGreaterThan(0)
    expect(soloHit.turns[0]!.text).toContain('暗礁')

    // Part B: Multi-episode DB across 40%-80% positions on 138-char particle query + 140/225-char non-particle queries
    const ctxMulti = new Context()
    contexts.push(ctxMulti)
    await ctxMulti.plugin(MemorySessionDataService)
    await ctxMulti.plugin(SessionProjectionRegistry)
    await ctxMulti.plugin(SystemPrompt)
    await ctxMulti.plugin(Tools)
    await ctxMulti.plugin(NativeToolRegistry)
    await ctxMulti.plugin(AssistantPolicyService, {
      databasePath: join(root, 'policy-multi.sqlite'),
      rayHome: join(rayHome, 'multi'),
      proposalMaintenanceIntervalMs: 0,
    })
    await ctxMulti.assistantPolicy.raySelf!.whenReady()
    await ctxMulti.plugin(PersonalMemoryService, {
      databasePath: join(root, 'memory-multi.sqlite'),
      approvalMode: 'delivery-or-headless',
      episodicIdleSplitMs: 100,
    })

    const multiAgent = makeAgent('owner-multi-pos', workspace)
    appendTurn(multiAgent.session, 1, '绝密暗礁坐标-X47', '暗礁坐标已归档', 1_700_003_001_000)
    for (let ep = 2; ep <= 18; ep += 1) {
      appendTurn(
        multiAgent.session,
        ep,
        `常规分布式微服务集群多活架构治理方案评审会议纪要内容第${ep}条`,
        `已归档常规分布式微服务集群多活架构治理方案评审会议纪要${ep}`,
        1_700_003_000_000 + ep * 10_000,
      )
    }
    const epMulti = ctxMulti.personalMemory.episodicRuntime()!
    epMulti.captureSessionTurns(multiAgent.session)

    const particleFiller = '网关和集群和配置和监控和日志和报警和链路和灰度和容灾和限流和降级和路由和鉴权和熔断和审计和调度和缓存和索引和存储和队列和编排和治理和演练和巡检和'
    for (const frac of [0.4, 0.5, 0.6, 0.7, 0.75, 0.8]) {
      const totalPrefixLen = Math.floor(132 * frac)
      const prefix = particleFiller.slice(0, totalPrefixLen)
      const suffix = particleFiller.slice(totalPrefixLen, 132)
      const query138 = `${prefix}与暗礁和${suffix}`
      const res = epMulti.recall({ query: query138, limit: 3 })
      expect(res.turns.length).toBeGreaterThan(0)
      expect(res.turns[0]!.text).toContain('暗礁')
    }

    const fillerA = '甲乙丙丁戊己庚辛壬癸子丑寅卯辰巳午未申酉戌亥金木水火土东西南北中春夏秋冬风花雪月诗书礼乐琴棋书画山川湖海云雾雷电霜雪冰露松竹梅兰菊荷莲桂'.repeat(2)
    const fillerB = '紫微天府太阳武曲天同廉贞太阴贪狼巨门天相天梁七杀破军文昌文曲左辅右弼天魁天钺禄存天马擎羊陀罗火星铃星天空地劫红鸾天喜孤辰寡宿三台八座'.repeat(2)
    // 140-char non-particle query with "关于暗礁" at ~50%
    const q140Mid = `${fillerA.slice(0, 68)}关于暗礁${fillerB.slice(0, 68)}`
    expect(q140Mid.length).toBe(140)
    const hit140 = epMulti.recall({ query: q140Mid, limit: 3 })
    expect(hit140.turns.length).toBeGreaterThan(0)
    expect(hit140.turns[0]!.text).toContain('暗礁')

    // 225-char non-particle query with "关于暗礁" at ~70%
    const q225At70 = `${fillerA}${fillerB.slice(0, 26)}关于暗礁${fillerB.slice(26, 26 + 59)}`
    expect(q225At70.length).toBe(225)
    expect(q225At70.indexOf('暗礁')).toBeGreaterThanOrEqual(150)
    const hit225 = epMulti.recall({ query: q225At70, limit: 3 })
    expect(hit225.turns.length).toBeGreaterThan(0)
    expect(hit225.turns[0]!.text).toContain('暗礁')

    // 320-char non-particle query with "关于暗礁" at tail/mid (all unique bigrams <= 512 retained)
    const q320 = `${fillerA}${fillerB}关于暗礁${fillerA.slice(0, 44)}`
    expect(q320.length).toBeGreaterThanOrEqual(310)
    const hit320 = epMulti.recall({ query: q320, limit: 3 })
    expect(hit320.turns.length).toBeGreaterThan(0)
    expect(hit320.turns[0]!.text).toContain('暗礁')
  })

  test('does not let longer high-DF terms suppress rare 2-char CJK compounds at shared word boundaries', async () => {
    const root = await mkdtemp(join(tmpdir(), 'pm-f18-cjk-boundary-'))
    roots.push(root)
    const rayHome = join(root, 'ray-home')
    const workspace = join(root, 'ws')
    const ctx = new Context()
    contexts.push(ctx)

    await ctx.plugin(MemorySessionDataService)
    await ctx.plugin(SessionProjectionRegistry)
    await ctx.plugin(SystemPrompt)
    await ctx.plugin(Tools)
    await ctx.plugin(NativeToolRegistry)
    await ctx.plugin(AssistantPolicyService, {
      databasePath: join(root, 'policy.sqlite'),
      rayHome,
      proposalMaintenanceIntervalMs: 0,
    })
    await ctx.assistantPolicy.raySelf!.whenReady()
    await ctx.plugin(PersonalMemoryService, {
      databasePath: join(root, 'memory.sqlite'),
      approvalMode: 'delivery-or-headless',
      episodicIdleSplitMs: 100,
    })

    // DB corpus: "数据库" (len 3 high-DF) shares boundary char "库" with rare "库容"
    const sDb = makeAgent('owner-boundary-db', workspace)
    appendTurn(sDb.session, 1, '检查数据库容量上限为100GB', '确认数据库容量上限100GB', 1_700_004_001_000)
    for (let ep = 2; ep <= 16; ep += 1) {
      appendTurn(
        sDb.session,
        ep,
        `数据库的节点配置与高可用参数细节第${ep}条`,
        `已归档数据库的节点配置与高可用参数细节第${ep}条`,
        1_700_004_000_000 + ep * 10_000,
      )
    }

    // OS corpus: "操作系统" (len 4 high-DF) shares boundary char "统" with rare "统一"
    appendTurn(sDb.session, 17, '操作系统一致性校验通过', '操作系统一致性规则已生效', 1_700_005_001_000)
    for (let ep = 18; ep <= 32; ep += 1) {
      appendTurn(
        sDb.session,
        ep,
        `操作系统的节点配置与监控参数详情第${ep}条`,
        `已归档操作系统的节点配置与监控参数详情第${ep}条`,
        1_700_005_000_000 + ep * 10_000,
      )
    }

    const epRt = ctx.personalMemory.episodicRuntime()!
    epRt.captureSessionTurns(sDb.session)

    const dbRes = epRt.recall({ query: '在数据库的高可用参数细节和库容', limit: 3 })
    expect(dbRes.turns.length).toBeGreaterThan(0)
    expect(dbRes.turns[0]!.text).toBe('检查数据库容量上限为100GB')

    // Even when flanked by two longer matched terms ("数据库" + "容量上限"), "库容" at the seam is not suppressed
    const dbPinchedRes = epRt.recall({ query: '在数据库和高可用参数细节和容量上限和库容', limit: 3 })
    expect(dbPinchedRes.turns.length).toBeGreaterThan(0)
    expect(dbPinchedRes.turns[0]!.text).toBe('检查数据库容量上限为100GB')

    const osRes = epRt.recall({ query: '在操作系统的监控参数详情和统一', limit: 3 })
    expect(osRes.turns.length).toBeGreaterThan(0)
    expect(osRes.turns[0]!.text).toBe('操作系统一致性校验通过')
  })

  test('filters legacy synthetic <system-reminder> skill-catalog user rows out of auto-recall and prompt context', async () => {
    const root = await mkdtemp(join(tmpdir(), 'pm-f18-legacy-synthetic-'))
    roots.push(root)
    const rayHome = join(root, 'ray-home')
    const workspace = join(root, 'ws')
    const ctx = new Context()
    contexts.push(ctx)

    await ctx.plugin(MemorySessionDataService)
    await ctx.plugin(SessionProjectionRegistry)
    await ctx.plugin(SystemPrompt)
    await ctx.plugin(Tools)
    await ctx.plugin(NativeToolRegistry)
    await ctx.plugin(AssistantPolicyService, {
      databasePath: join(root, 'policy.sqlite'),
      rayHome,
      proposalMaintenanceIntervalMs: 0,
    })
    await ctx.assistantPolicy.raySelf!.whenReady()
    await ctx.plugin(PersonalMemoryService, {
      databasePath: join(root, 'memory.sqlite'),
      approvalMode: 'delivery-or-headless',
      episodicIdleSplitMs: 100,
    })

    const agentWrap = makeAgent('owner-legacy-synthetic', workspace)
    appendTurn(agentWrap.session, 1, '本机 orca 升级到最新版并配置飞书配对', '已确认 orca 当前版本并开始检查升级路径', 1_700_006_001_000)
    const epRt = ctx.personalMemory.episodicRuntime()!
    epRt.captureSessionTurns(agentWrap.session)

    // Inject 15 legacy synthetic <system-reminder> skill-catalog rows stored as role='user' directly
    // in episodes.sqlite (exceeding recall limit=12 so FTS/LIKE would be starved if not filtered in SQL).
    const { DatabaseSync } = await import('node:sqlite')
    const db = new DatabaseSync(join(rayHome, 'episodes', 'episodes.sqlite'))
    try {
      const existingEp = db.prepare('SELECT episode_id FROM ray_episodes LIMIT 1').get() as { episode_id: string }
      for (let i = 0; i < 15; i += 1) {
        const legacyText = `<system-reminder>\nA skill is a reusable set of task-specific instructions.\n<available_skills>\n- \`orca-feishu-pairing-${i}\`: legacy polluted skill catalog mentioning orca 升级 飞书配对\n</available_skills>\n</system-reminder>`
        db.prepare(`
          INSERT INTO ray_episode_turns (
            turn_id, episode_id, session_id, channel, turn_number, seq_start, seq_end, role, text, created_at
          ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
        `).run(
          `legacy-synthetic-turn-${i}`,
          existingEp.episode_id,
          String(agentWrap.session.id),
          'lark',
          99 + i,
          100 + i,
          100 + i,
          'user',
          legacyText,
          1_700_006_002_000 + i,
        )
        db.prepare(`
          INSERT INTO ray_episode_turns_fts (turn_id, episode_id, text)
          VALUES (?, ?, ?)
        `).run(`legacy-synthetic-turn-${i}`, existingEp.episode_id, legacyText)
      }
    } finally {
      db.close()
    }

    const directRecall = epRt.recall({ query: 'orca 升级 飞书配对', limit: 8 })
    expect(directRecall.turns.some(t => t.text.includes('本机 orca 升级到最新版并配置飞书配对'))).toBe(true)
    expect(directRecall.turns.some(t => t.text.includes('<available_skills>'))).toBe(false)

    const handoff = epRt.buildContinuityHandoff({ sessionId: String(agentWrap.session.id), maxTurns: 10 })
    expect(handoff?.text).toContain('本机 orca 升级到最新版并配置飞书配对')
    expect(handoff?.text).not.toContain('<available_skills>')

    const topicRecall = epRt.renderTopicRecallPrompt({ query: 'orca 升级 飞书配对' })?.text ?? ''
    expect(topicRecall).toContain('本机 orca 升级到最新版并配置飞书配对')
    expect(topicRecall).not.toContain('<available_skills>')
    expect(topicRecall).not.toContain('legacy polluted skill catalog')

    const promptCtx = epRt.renderPromptContext({ query: 'orca 升级 飞书配对' })
    expect(promptCtx).toContain('本机 orca 升级到最新版并配置飞书配对')
    expect(promptCtx).not.toContain('<available_skills>')
    expect(promptCtx).not.toContain('legacy polluted skill catalog')
  })
})
