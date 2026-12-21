import { createInboxStub, MemorySessionDataService } from '@deepseek-ai/dsh-agent-loop-testkit'
import { Context } from '@deepseek-ai/cordis'
import type { Agent } from '@deepseek-ai/dsh-agent'
import { createUserMessage, ToolCallId, type UserMessage } from '@deepseek-ai/dsh-llm'
import SessionProjectionRegistry from '@deepseek-ai/dsh-session-projection'
import { Session } from '@deepseek-ai/dsh-session-store'
import SystemPrompt, { renderContextSnapshot } from '@deepseek-ai/dsh-system-prompt'
import { SessionId, SessionLogOffset, SESSION_FORMAT_VERSION } from '@deepseek-ai/dsh-session'
import { AssistantPolicyService } from '@dsh-ray/assistant-policy'
import { mkdtemp, rm } from 'node:fs/promises'
import { tmpdir } from 'node:os'
import { join } from 'node:path'
import { afterEach, describe, expect, test } from 'vitest'
import { PersonalMemoryService } from '../src/service.js'
import {
  planWorkerCompactionWindow,
  WorkerPreparedCompactionManager,
} from '../src/worker-prepared-compaction.js'

const roots: string[] = []
const contexts: Context[] = []

afterEach(async () => {
  for (const ctx of contexts.splice(0).reverse()) {
    await ctx.fiber.dispose()
  }
  await Promise.all(roots.splice(0).map(root => rm(root, { recursive: true, force: true })))
})

function createWorkerStubAgent(sessionId = `ray_worker_test_${Math.random().toString(16).slice(2)}`) {
  const id = SessionId(sessionId)
  const session = Session.fromData(new MemorySessionDataService(new Context()).replayDecodedLog({
    header: {
      version: SESSION_FORMAT_VERSION,
      id,
      createdAt: 1,
      isSeeded: false,
      cwd: '/work/alpha',
      agentPreset: 'standard',
    },
    events: [],
    inheritedEventCount: SessionLogOffset(0),
    eventState: 'detached',
  }), { mode: 'create' })
  const agentCtx = new Context()
  const agent: Agent = {
    id,
    options: { provider: 'mock', model: 'default' },
    session,
    inbox: createInboxStub(),
    ctx: agentCtx,
    status: 'idle',
    model: { current: () => ({ provider: 'mock', model: 'default' }), select: () => {} },
    cancel() {},
    whenIdle: async () => {},
    runMaintenance: (task: (signal: AbortSignal) => Promise<unknown>) => task(new AbortController().signal),
    send() {},
    followup() {},
    steer() {},
    inject() {},
  } as unknown as Agent
  return { agent, session }
}

function appendUser(session: Session, text: string, extraSource?: Record<string, unknown>) {
  return session.append(
    'user/message',
    createUserMessage({
      content: [{ type: 'text', text }],
      source: { kind: 'user', ...extraSource } as unknown as UserMessage['source'],
    }),
    { surfaceOp: 'append' },
  )
}

function appendAssistantText(session: Session, text: string) {
  return session.append(
    'assistant/message',
    {
      turn: 1,
      step: 1,
      message: {
        role: 'assistant',
        content: [{ type: 'text', text }],
      },
    } as never,
    { surfaceOp: 'append' },
  )
}

function appendToolBatch(session: Session, callIdStr: string, toolName: string, args: Record<string, unknown>, outputText: string) {
  const callId = ToolCallId(callIdStr)
  const callEv = session.append(
    'assistant/message',
    {
      turn: 1,
      step: 1,
      message: {
        role: 'assistant',
        content: [{ type: 'tool-call', id: callId, name: toolName, arguments: JSON.stringify(args) }],
      },
    } as never,
    { surfaceOp: 'append' },
  )
  const resEv = session.append(
    'tool/result',
    {
      turn: 1,
      step: 1,
      callId,
      message: {
        role: 'tool',
        toolCallId: callId,
        toolName,
        content: [{ type: 'text', text: outputText }],
        isError: false,
        source: { kind: 'tool', callId },
      },
    } as never,
    { surfaceOp: 'append' },
  )
  return { callEv, resEv }
}

async function waitUntil(pred: () => boolean, timeoutMs = 2_000): Promise<void> {
  const deadline = Date.now() + timeoutMs
  while (Date.now() < deadline) {
    if (pred()) return
    await new Promise(r => setTimeout(r, 10))
  }
  throw new Error('waitUntil timed out')
}

describe('Slice 4: WorkerPreparedCompactionManager (Hermes-style prepare_ahead)', () => {
  test('prepares in background without mutating live surface, then splices O(1) preserving newly arrived tail nodes', async () => {
    const ctx = new Context()
    contexts.push(ctx)
    const { agent, session } = createWorkerStubAgent('ray_worker_001')

    // Populate a rich multi-step Worker transcript (10 nodes)
    appendUser(session, '请全面排查并修复订单服务的慢 SQL 和索引缺失问题，补充回归测试并跑通。')
    appendToolBatch(session, 'c1', 'read', { path: 'src/orders/query.ts' }, 'A'.repeat(2_000))
    appendAssistantText(session, '已定位 orders.created_at 缺少复合索引，准备修改迁移脚本。')
    appendToolBatch(session, 'c2', 'edit', { path: 'migrations/004_idx.sql' }, 'B'.repeat(2_000))
    appendToolBatch(session, 'c3', 'bash', { command: 'pnpm test orders' }, 'C'.repeat(2_000))
    appendAssistantText(session, '迁移脚本已写完，测试全部通过。')
    appendUser(session, '请再检查一下缓存失效逻辑')
    appendAssistantText(session, '正在查看 cache.ts 失效路径。')

    const manager = new WorkerPreparedCompactionManager(ctx, {
      config: {
        enabled: true,
        prepareRatio: 0.75,
        retainTailNodes: 4,
        minPrefixNodes: 4,
        summaryStrategy: 'structured',
      },
    })

    const nodesBeforePrepare = Array.from(session.surface.nodes)
    // Below prepare band -> does not start
    expect(manager.maybeStartBackgroundPrepare(agent, { totalTokens: 700, thresholdTokens: 1_000 }, {
      allowEpisodeRecall: true,
    })).toBe(false)

    // Enter prepare band (>= 750) -> starts background pass without mutating live surface!
    expect(manager.maybeStartBackgroundPrepare(agent, { totalTokens: 800, thresholdTokens: 1_000 }, {
      allowEpisodeRecall: true,
    })).toBe(true)

    await waitUntil(() => manager.getState(String(session.id))?.ready !== undefined)
    // Live surface is 100% untouched during background prepare (prompt cache stays warm)
    expect(Array.from(session.surface.nodes)).toEqual(nodesBeforePrepare)

    // New tail turns arrive AFTER prepare completed — splice must preserve them verbatim!
    const lateUser = appendUser(session, '最新追加：顺便加上监控指标')
    const lateAssistant = appendAssistantText(session, '收到，正在补充 metrics。')

    let capturedCalled = 0
    const splice = await manager.takeOrWaitForPreparedSplice(agent, undefined, {
      allowEpisodeRecall: true,
      captureTurns: () => { capturedCalled += 1 },
    })
    expect(splice.spliced).toBe(true)
    expect(splice.waitedMs).toBe(0)
    expect(splice.prunedNodeCount).toBeGreaterThanOrEqual(4)
    expect(splice.replacementTokens).toBeLessThan(splice.shadowedTokenCount)
    expect(capturedCalled).toBe(1)

    // Verify compaction/prune + replacement user/message landed and new tail nodes survived verbatim
    const surfaceNodes = Array.from(session.surface.nodes)
    expect(surfaceNodes[0]).toBe(splice.pointerSeq)
    expect(surfaceNodes).toContain(lateUser.seq)
    expect(surfaceNodes).toContain(lateAssistant.seq)
    const replacementEv = session.eventAt(splice.pointerSeq!)
    expect(replacementEv?.type).toBe('user/message')
    const replacementText = (replacementEv!.data as { content: Array<{ text: string }> }).content[0]!.text
    expect(replacementText).toContain('[Ray Worker 预备压缩检查点')
    expect(replacementText).toContain('episode_recall({ event_seq })')
    expect(session.snapshotEvents().some(ev => ev.type === 'compaction/prune')).toBe(true)

    manager.dispose()
  })

  test('never splits an assistant tool-call from its matching tool-result across the cut boundary', () => {
    const { session } = createWorkerStubAgent('ray_worker_toolpair')
    appendUser(session, '开始重构')
    appendAssistantText(session, '第一步分析完成')
    appendToolBatch(session, 'tc_1', 'read', { path: 'a.ts' }, 'content-a'.repeat(50))
    const { callEv, resEv } = appendToolBatch(session, 'tc_2', 'bash', { command: 'pnpm build' }, 'ok'.repeat(50))
    appendAssistantText(session, '构建通过')
    // Total 7 nodes; retainTailNodes=2 would naively cut at index 5 (right on resEv, splitting callEv/resEv!)
    const win = planWorkerCompactionWindow(session, { retainTailNodes: 2, minPrefixNodes: 3 })
    expect(win).toBeDefined()
    // Neither callEv nor resEv should be orphaned across the boundary
    const inPrefixCall = win!.shadowedSeqs.includes(callEv.seq)
    const inPrefixRes = win!.shadowedSeqs.includes(resEv.seq)
    expect(inPrefixCall).toBe(inPrefixRes)
  })

  test('waits boundedly for an in-flight prepare pass instead of duplicating work, and splices on completion', async () => {
    const ctx = new Context()
    contexts.push(ctx)
    const { agent, session } = createWorkerStubAgent('ray_worker_wait')
    appendUser(session, '执行长任务')
    appendToolBatch(session, 'w1', 'read', { path: 'x.ts' }, 'X'.repeat(2_000))
    appendToolBatch(session, 'w2', 'edit', { path: 'x.ts' }, 'Y'.repeat(2_000))
    appendAssistantText(session, '已完成前半部分')
    appendUser(session, '继续')
    appendAssistantText(session, '继续中')

    let releaseSummary: ((text: string) => void) | undefined
    const manager = new WorkerPreparedCompactionManager(ctx, {
      config: {
        enabled: true,
        prepareRatio: 0.75,
        retainTailNodes: 2,
        minPrefixNodes: 4,
        waitTimeoutMs: 2_000,
      },
      summarizer: async (_input, signal) => {
        return await new Promise<string>((resolve, reject) => {
          releaseSummary = resolve
          signal.addEventListener('abort', () => reject(signal.reason ?? new Error('aborted')), { once: true })
        })
      },
    })

    expect(manager.maybeStartBackgroundPrepare(agent, { totalTokens: 800, thresholdTokens: 1_000 }, {
      allowEpisodeRecall: true,
    })).toBe(true)
    await waitUntil(() => releaseSummary !== undefined)

    // Trigger compaction while background pass is STILL running
    const splicePromise = manager.takeOrWaitForPreparedSplice(agent, undefined, { allowEpisodeRecall: true })
    setTimeout(() => releaseSummary?.('[Ray Worker 预备压缩检查点] 已修改 x.ts，接下来继续验证。'), 30)

    const result = await splicePromise
    expect(result.spliced).toBe(true)
    expect(result.strategyUsed).toBe('llm')
    expect(manager.getStats().started).toBe(1)
    expect(manager.getStats().waited).toBe(1)
    expect(manager.getStats().spliced).toBe(1)
    manager.dispose()
  })

  test('rejects structural mismatch and non-shrinking summaries, propagates taint, isolates worker-free, and cancels cleanly on dispose', async () => {
    const ctx = new Context()
    contexts.push(ctx)
    const { agent, session } = createWorkerStubAgent('ray_worker_guards')
    appendUser(session, '检查外部页面', { tainted: true, trustTier: 'untrusted-external' })
    appendToolBatch(session, 't1', 'read', { path: 'ext.txt' }, '<untrusted>external body</untrusted>' + 'Z'.repeat(2_000))
    appendAssistantText(session, '提取外部摘要完毕')
    appendUser(session, '继续')
    appendAssistantText(session, '推进中')

    // 1) Non-shrinking guard: summary larger than shadowed prefix is rejected cleanly
    const oversizedMgr = new WorkerPreparedCompactionManager(ctx, {
      config: { enabled: true, prepareRatio: 0.7, retainTailNodes: 2, minPrefixNodes: 3 },
      summarizer: async () => 'O'.repeat(20_000),
    })
    oversizedMgr.maybeStartBackgroundPrepare(agent, { totalTokens: 800, thresholdTokens: 1_000 }, {
      allowEpisodeRecall: false,
    })
    await waitUntil(() => oversizedMgr.getStats().activePasses === 0)
    expect(oversizedMgr.getState(String(session.id))?.ready).toBeUndefined()
    expect(oversizedMgr.getStats().failed).toBe(1)
    oversizedMgr.dispose()

    // 2) Taint propagation + worker-free isolation (no episode_recall pointer when allowEpisodeRecall=false)
    const freeMgr = new WorkerPreparedCompactionManager(ctx, {
      config: { enabled: true, prepareRatio: 0.7, retainTailNodes: 2, minPrefixNodes: 3 },
    })
    freeMgr.maybeStartBackgroundPrepare(agent, { totalTokens: 800, thresholdTokens: 1_000 }, {
      allowEpisodeRecall: false,
    })
    await waitUntil(() => freeMgr.getState(String(session.id))?.ready !== undefined)
    const ready = freeMgr.getState(String(session.id))!.ready!
    expect(ready.window.hasUntrusted).toBe(true)
    expect(ready.text).not.toContain('episode_recall')
    expect(ready.text).toContain('<untrusted')

    // Structural mismatch: replace first node in surface -> prepared splice must miss cleanly!
    const firstSeq = session.surface.nodes[0]!
    session.append(
      'user/message',
      createUserMessage({ content: [{ type: 'text', text: 'mutated prefix' }], source: { kind: 'user' } }),
      { surfaceOp: { op: 'replace', startSeq: firstSeq, endSeq: firstSeq }, sourceEventSeqs: [firstSeq] },
    )
    const miss = await freeMgr.takeOrWaitForPreparedSplice(agent, undefined, { allowEpisodeRecall: false })
    expect(miss.spliced).toBe(false)
    expect(miss.reason).toBe('structural-mismatch')
    freeMgr.dispose()

    // 3) Dispose cancels in-flight passes cleanly
    let aborted = false
    const cancelMgr = new WorkerPreparedCompactionManager(ctx, {
      config: { enabled: true, prepareRatio: 0.7, retainTailNodes: 2, minPrefixNodes: 3 },
      summarizer: async (_input, signal) => await new Promise<string>((_resolve, reject) => {
        signal.addEventListener('abort', () => {
          aborted = true
          reject(signal.reason ?? new Error('aborted'))
        }, { once: true })
      }),
    })
    cancelMgr.maybeStartBackgroundPrepare(agent, { totalTokens: 800, thresholdTokens: 1_000 }, {
      allowEpisodeRecall: true,
    })
    await waitUntil(() => cancelMgr.getStats().activePasses === 1)
    cancelMgr.dispose()
    await waitUntil(() => aborted && cancelMgr.getStats().activePasses === 0)
  })
})

describe('Slice 4: PersonalMemoryService compact front working memory caps', () => {
  test('applies tighter frontSnapshotMaxBytes on fast-lane front agents while keeping full caps for Workers', async () => {
    const root = await mkdtemp(join(tmpdir(), 'slice4-pm-front-caps-'))
    roots.push(root)
    const ctx = new Context()
    contexts.push(ctx)

    await ctx.plugin(MemorySessionDataService)
    await ctx.plugin(SessionProjectionRegistry)
    await ctx.plugin(SystemPrompt, { personaPrefix: '' })
    await ctx.plugin(AssistantPolicyService, {
      databasePath: join(root, 'policy.sqlite'),
      rayHome: join(root, 'ray-home'),
      toolDefaultEffect: 'allow',
      proposalMaintenanceIntervalMs: 0,
      rules: [{
        id: 'allow-all',
        effect: 'allow',
        subject: { kind: 'agent', id: '*', workspace: '/work/alpha' },
        actions: ['*'],
        resource: { kind: '*', id: '*' },
        context: { initiators: ['foreground', 'background', 'external'] },
      }],
    })
    await ctx.plugin(PersonalMemoryService, {
      databasePath: join(root, 'memory.sqlite'),
      approvalMode: 'autonomous',
      snapshotLimit: 20,
      snapshotMaxBytes: 8_192,
      snapshotMaxTokens: 2_048,
      frontSnapshotLimit: 2,
      frontSnapshotMaxBytes: 600,
      frontSnapshotMaxTokens: 256,
      reconcileIntervalMs: 0,
      sweepIntervalMs: 0,
    })

    const memory = ctx.personalMemory
    const { agent: workerAgent } = createWorkerStubAgent('ray_worker_caps_1')
    ;(workerAgent.ctx as unknown as { tools: { getAll: () => Array<{ name: string }> } }).tools = {
      getAll: () => [{ name: 'read' }, { name: 'bash' }, { name: 'write' }, { name: 'edit' }],
    }
    const { agent: frontAgent } = createWorkerStubAgent('front_caps_1')
    ;(frontAgent.ctx as unknown as { tools: { getAll: () => Array<{ name: string }> } }).tools = {
      getAll: () => [{ name: 'ticket_dispatch' }, { name: 'episode_recall' }, { name: 'read' }],
    }

    // Seed 6 distinct standing preference memories
    for (let i = 1; i <= 6; i += 1) {
      const prop = memory.propose(workerAgent, {
        idempotencyKey: `pref-${i}`,
        mutation: {
          op: 'add',
          identity: { owner: 'user', scope: 'user-global' },
          entry: {
            kind: 'preference',
            sensitivity: 'private',
            trust: 'user-confirmed',
            confidence: 1,
            provenance: { source: 'user', observedAt: 10_000 + i },
            content: `Owner preference #${i}: always keep deployment summaries structured and concise (${'detail '.repeat(12)})`,
          },
        },
      })
      memory.decideProposal({
        proposalId: prop.proposalId,
        principal: 'ray-self',
        expectedVersion: 1,
        decision: 'approved',
        reason: 'confirmed',
      })
    }

    const frontRendered = renderContextSnapshot(await ctx.systemPrompt.assemble({ agent: frontAgent }))
    const workerRendered = renderContextSnapshot(await ctx.systemPrompt.assemble({ agent: workerAgent }))
    expect(Buffer.byteLength(frontRendered, 'utf8')).toBeLessThan(Buffer.byteLength(workerRendered, 'utf8'))
    expect(Buffer.byteLength(frontRendered, 'utf8')).toBeLessThanOrEqual(900)
    expect(workerRendered).toContain('Owner preference #6')
  })
})
