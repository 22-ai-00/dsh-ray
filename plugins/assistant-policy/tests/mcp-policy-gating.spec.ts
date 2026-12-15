import { mkdir, mkdtemp, rm, writeFile } from 'node:fs/promises'
import { tmpdir } from 'node:os'
import { join } from 'node:path'
import { Context } from '@deepseek-ai/cordis'
import type { Agent } from '@deepseek-ai/dsh-agent'
import AgentLoop from '@deepseek-ai/dsh-agent-loop'
import { createInboxStub, mountAgentLoopTestDependencies } from '@deepseek-ai/dsh-agent-loop-testkit'
import {
  LlmAdapter,
  createUserMessage,
  ToolCallId,
  type GenerateOptions,
  type LlmModelInfo,
  type LlmResolvedModelInfo,
  type StreamChunk,
} from '@deepseek-ai/dsh-llm'
import { SessionId, SESSION_FORMAT_VERSION, type Session, type SessionEvent } from '@deepseek-ai/dsh-session'
import SystemPrompt from '@deepseek-ai/dsh-system-prompt'
import ToolRuntime, { defineTool } from '@deepseek-ai/dsh-tools'
import * as NativeToolRegistry from '@deepseek-ai/dsh-tool-registry-native'
import { createDetachedTestSession } from './helpers/dsh-fixture.ts'
import ApprovalService from '@deepseek-ai/dsh-user-approval'
import {
  createDefaultBodyKernel,
  RAY_KERNEL_DIRNAME,
  RAY_KERNEL_FILENAME,
} from '@dsh-ray/assistant-growth-contract'
import { afterEach, describe, expect, test } from 'vitest'
import { AssistantPolicyService } from '../src/index.ts'
import { SessionTaintLedger } from '../src/session-taint.ts'

const temporaryRoots: string[] = []
afterEach(async () => {
  await Promise.all(temporaryRoots.splice(0).map(root => rm(root, { recursive: true, force: true })))
})

function makeAgent(idStr: string, cwd: string): Agent {
  const id = SessionId(idStr)
  const session = createDetachedTestSession(id, [], {
    version: SESSION_FORMAT_VERSION,
    id,
    createdAt: 1,
    cwd,
    agentPreset: 'primary',
    isSeeded: false,
  })
  return {
    id,
    options: { provider: 'deepseek', model: 'deepseek-flash' },
    model: { current: () => ({ provider: 'deepseek', model: 'deepseek-flash' }), select: () => {} },
    session,
    inbox: createInboxStub(),
    status: 'idle',
    ctx: new Context(),
    cancel() {},
    whenIdle: async () => {},
    runMaintenance: task => task(new AbortController().signal),
    send() {},
    followup() {},
    steer() {},
    inject() {},
  }
}

function provideTestRuntimeDeps(ctx: Context): { emitSessionCreated: (s: Session) => void } {
  const sessions = new Map<string, Session>()
  ctx.provide('sessions' as never, {
    flush: async () => true,
    list: () => [...sessions.values()],
    get: (id: SessionId) => sessions.get(String(id)),
  } as never)
  ctx.provide('permissionPresets' as never, {
    resolve: () => ({ sandbox: 'danger-full-access', approval: 'never', name: 'Full access' }),
    current: () => 'legacy-full',
  } as never)
  ctx.provide('sessionProjections' as never, {
    async register(definition: { init(h: unknown, n: number): unknown; apply(s: unknown, e: unknown): unknown }) {
      return Object.assign(() => {}, {
        stateOf(session: Session) {
          let state = definition.init(session.header, 0)
          for (const ev of session.snapshotEvents()) state = definition.apply(state, ev)
          return state
        },
      })
    },
  } as never)
  return {
    emitSessionCreated(session: Session) {
      sessions.set(String(session.id), session)
      ;(ctx as unknown as { emit: (ev: string, ...args: unknown[]) => void }).emit('session/created', session)
      const origAppend = session.append.bind(session)
      ;(session as unknown as { append: (...args: unknown[]) => SessionEvent }).append = (...args: unknown[]) => {
        const ev = (origAppend as unknown as (...a: unknown[]) => SessionEvent)(...args)
        ;(ctx as unknown as { emit: (name: string, ...args: unknown[]) => void }).emit('session/event', session, ev)
        return ev
      }
    },
  }
}

async function execTool(
  ctx: Context,
  agent: Agent,
  callIdStr: string,
  name: string,
  args: Record<string, unknown>,
) {
  const batch = await ctx.tools.execute({
    calls: [{
      type: 'tool-call',
      id: ToolCallId(callIdStr),
      name,
      arguments: JSON.stringify(args),
    }],
    agent,
    signal: new AbortController().signal,
  })
  const res = batch.results[0]!.result
  agent.session.append('tool/result', {
    callId: callIdStr,
    name,
    message: {
      role: 'tool',
      content: res.content,
    },
  } as never, { surfaceOp: 'append' })
  return res
}

function setupLegacyFullSession(agent: Agent): void {
  agent.session.append('permission/preset', { preset: 'legacy-full' })
  ;(agent.session.append as unknown as (t: string, d: unknown) => void)('sandbox/mode', { mode: 'danger-full-access' })
  agent.session.append('assistant-policy/approval-reviewer', { reviewer: 'none' })
  agent.session.append('approval/policy', { policy: 'never' })
  agent.session.append('turn/start', { turn: 1 })
}

describe('Step 5: Per-server MCP policy gating, result tainting & fail-closed boundaries', () => {
  test('taints session on MCP call (untrusted-tool), enforces single-use exact-param approval, fails closed offline, and hard-denies allowInTaintedTurn: false', async () => {
    const root = await mkdtemp(join(tmpdir(), 'mcp-policy-gate-'))
    temporaryRoots.push(root)

    const ctx = new Context()
    const bus = provideTestRuntimeDeps(ctx)
    await ctx.plugin(SystemPrompt)
    await ctx.plugin(ToolRuntime)
    await ctx.plugin(NativeToolRegistry)

    // Mock mcpManager providing server metadata (stdio vs streamable-http)
    ctx.provide('mcpManager' as never, {
      list: () => [
        { name: 'github', configured: true, status: { state: 'connected' } },
        { name: 'localdocs', configured: true, status: { state: 'connected' } },
        { name: 'remote_ro', configured: true, status: { state: 'connected' } },
        { name: 'blocked_srv', configured: true, status: { state: 'connected' } },
        { name: 'my__corp_db', configured: true, status: { state: 'connected' } },
      ],
      config: {
        servers: {
          get: () => ({
            github: { transport: 'stdio' },
            localdocs: { transport: 'stdio' },
            remote_ro: { transport: 'streamable-http' },
            blocked_srv: { transport: 'stdio' },
            my__corp_db: { transport: 'stdio' },
          }),
        },
      },
    } as never)

    const executed: string[] = []
    for (const toolName of [
      'mcp__github__get_issue',
      'mcp__github__create_issue',
      'mcp__localdocs__read_doc',
      'mcp__localdocs__write_doc',
      'mcp__remote_ro__read_doc',
      'mcp__blocked_srv__ping',
      'mcp__my__corp_db__query',
      'read_mcp_resource',
    ]) {
      ctx.tools.register(defineTool({
        name: toolName,
        description: `Mock ${toolName}`,
        parameters: {
          id: { type: 'string' },
          title: { type: 'string' },
          server: { type: 'string' },
          uri: { type: 'string' },
        },
        output: { schema: { type: 'string' }, render: (_a, v) => [{ type: 'text', text: String(v) }] },
        async execute(args) {
          executed.push(`${toolName}:${JSON.stringify(args)}`)
          return `ok:${toolName}`
        },
      }))
    }

    let approvalOnline = false
    await ctx.plugin(AssistantPolicyService, {
      databasePath: join(root, 'policy.sqlite'),
      rayHome: join(root, 'ray-home'),
      toolDefaultEffect: 'allow',
      proposalMaintenanceIntervalMs: 0,
      mcpServers: {
        localdocs: {
          trustTier: 'local-readonly',
          trustedReadOnlyTools: ['read_doc'],
          taintsResult: false,
        },
        remote_ro: {
          // streamable-http MUST NEVER be exempted from tainted gating even if configured local-readonly!
          trustTier: 'local-readonly',
          trustedReadOnlyTools: ['read_doc'],
        },
        blocked_srv: {
          trustTier: 'external',
          allowInTaintedTurn: false,
        },
        my__corp_db: {
          trustTier: 'external',
          alwaysRequireApproval: true,
        },
      },
    })
    await ctx.assistantPolicy.raySelf!.whenReady()
    const policy = ctx.assistantPolicy
    policy.registerOwnerPrincipalResolver(() => 'owner:local')
    policy.registerApprovalChannelProbe(() => approvalOnline)

    const owner = makeAgent('sess-mcp-gate-1', root)
    bus.emitSessionCreated(owner.session)
    setupLegacyFullSession(owner)

    // 1. Untainted local-readonly with taintsResult: false does not taint
    const docRead = await execTool(ctx, owner, 'c-doc-1', 'mcp__localdocs__read_doc', { id: 'intro' })
    expect(docRead.isError).not.toBe(true)
    expect(policy.resolveTurnIsolationScope('sess-mcp-gate-1')?.tainted).toBe(false)

    // 2. alwaysRequireApproval: true gates even when untainted (and verifies __ server name attribution)
    approvalOnline = true
    const corpBlocked = await execTool(ctx, owner, 'c-corp-1', 'mcp__my__corp_db__query', { id: 'select-1' })
    expect(corpBlocked.isError).toBe(true)
    expect(JSON.stringify(corpBlocked.content)).toContain('approval-pending:')
    const corpProp = policy.listPendingProposals().find(p => p.resource.id === 'mcp__my__corp_db__query')
    expect(corpProp).toBeDefined()
    expect(corpProp!.summary).toContain('my__corp_db:mcp__my__corp_db__query')
    policy.decideProposal({
      proposalId: corpProp!.proposalId,
      principal: 'owner:local',
      expectedVersion: corpProp!.version,
      decision: 'rejected',
      reason: 'deny untainted test',
    })

    // 3. Default external MCP tool (github) taints session as 'untrusted-tool' on result
    const issueRes = await execTool(ctx, owner, 'c-gh-get', 'mcp__github__get_issue', { id: '1' })
    expect(issueRes.isError).not.toBe(true)
    const taintSnap = policy.resolveTurnIsolationScope('sess-mcp-gate-1')
    expect(taintSnap?.tainted).toBe(true)
    expect(taintSnap?.taintSources).toContain('untrusted-tool')

    // 4. Taint persists across turn/end and clears only on ray-episodic prune (verified in separate session below)
    owner.session.append('turn/end', { turn: 1, reason: { kind: 'completed' } } as never)
    expect(policy.resolveTurnIsolationScope('sess-mcp-gate-1')?.tainted).toBe(true)

    // 5. While tainted & approval channel offline -> fails closed with [approval-channel-unavailable]
    approvalOnline = false
    const offlineDeny = await execTool(ctx, owner, 'c-gh-offline', 'mcp__github__create_issue', { title: 'tainted' })
    expect(offlineDeny.isError).toBe(true)
    expect(JSON.stringify(offlineDeny.content)).toContain('approval-channel-unavailable')

    // 6. While tainted & approval channel online -> single-use exact-param tool.execute proposal
    approvalOnline = true
    const pendingRes = await execTool(ctx, owner, 'c-gh-create-1', 'mcp__github__create_issue', { title: 'approved title' })
    expect(pendingRes.isError).toBe(true)
    expect(JSON.stringify(pendingRes.content)).toContain('approval-pending:')
    const prop = policy.listPendingProposals().find(p => p.resource.id === 'mcp__github__create_issue')!
    expect(prop).toBeDefined()
    policy.decideProposal({
      proposalId: prop.proposalId,
      principal: 'owner:local',
      expectedVersion: prop.version,
      decision: 'approved',
      reason: 'owner approved exact params',
    })

    // Tampered params rejected
    const tamperedRes = await execTool(ctx, owner, 'c-gh-tampered', 'mcp__github__create_issue', { title: 'evil title' })
    expect(tamperedRes.isError).toBe(true)
    expect(executed.some(e => e.includes('evil title'))).toBe(false)

    // Exact params succeed ONCE
    const okCreate = await execTool(ctx, owner, 'c-gh-ok', 'mcp__github__create_issue', { title: 'approved title' })
    expect(okCreate.isError).not.toBe(true)
    expect(executed.some(e => e.includes('approved title'))).toBe(true)

    // Replay blocked
    const replayRes = await execTool(ctx, owner, 'c-gh-replay', 'mcp__github__create_issue', { title: 'approved title' })
    expect(replayRes.isError).toBe(true)

    // 7. read_mcp_resource for external server in tainted turn also requires approval
    const resPending = await execTool(ctx, owner, 'c-mcp-res', 'read_mcp_resource', { server: 'github', uri: 'repo://secret' })
    expect(resPending.isError).toBe(true)
    expect(JSON.stringify(resPending.content)).toContain('approval-pending:')
    for (const p of policy.listPendingProposals()) {
      policy.decideProposal({
        proposalId: p.proposalId,
        principal: 'owner:local',
        expectedVersion: p.version,
        decision: 'rejected',
        reason: 'cleanup',
      })
    }

    // 8. allowInTaintedTurn: false hard-denies with [mcp-tainted-denied] and creates ZERO proposals
    const beforePendingCount = policy.listPendingProposals().length
    const hardDenied = await execTool(ctx, owner, 'c-blocked', 'mcp__blocked_srv__ping', {})
    expect(hardDenied.isError).toBe(true)
    expect(JSON.stringify(hardDenied.content)).toContain('mcp-tainted-denied')
    expect(policy.listPendingProposals()).toHaveLength(beforePendingCount)

    // 9. local-readonly exemption:
    //    - localdocs stdio + read_doc (in trustedReadOnlyTools) -> ALLOWED in tainted turn!
    const localRoOk = await execTool(ctx, owner, 'c-local-ro', 'mcp__localdocs__read_doc', { id: '2' })
    expect(localRoOk.isError).not.toBe(true)
    //    - localdocs stdio + write_doc (NOT in trustedReadOnlyTools) -> GATED!
    const localWriteGated = await execTool(ctx, owner, 'c-local-rw', 'mcp__localdocs__write_doc', { id: '2' })
    expect(localWriteGated.isError).toBe(true)
    expect(JSON.stringify(localWriteGated.content)).toContain('approval-pending:')
    //    - remote_ro streamable-http + read_doc (even though local-readonly + allowlisted) -> STILL GATED!
    const httpNotExempt = await execTool(ctx, owner, 'c-http-ro', 'mcp__remote_ro__read_doc', { id: '2' })
    expect(httpNotExempt.isError).toBe(true)
    expect(JSON.stringify(httpNotExempt.content)).toContain('approval-pending:')

    // 10. Verify ray-episodic prune clears surface taint from MCP tool/result
    const cleanSess = makeAgent('sess-mcp-prune', root)
    bus.emitSessionCreated(cleanSess.session)
    setupLegacyFullSession(cleanSess)
    const s = cleanSess.session as unknown as { append: (t: string, d: unknown, m?: unknown) => SessionEvent }
    const mcpEv = s.append('tool/result', {
      callId: 'c-prune-1',
      name: 'mcp__github__get_issue',
      message: { role: 'tool', content: [{ type: 'text', text: 'issue text' }] },
    }, { surfaceOp: 'append' })
    expect(policy.resolveTurnIsolationScope('sess-mcp-prune')?.tainted).toBe(true)
    s.append('user/message', createUserMessage({
      content: [{ type: 'text', text: 'pointer' }],
      source: { kind: 'ray-episodic', episodeIds: ['ep-mcp-1'] } as never,
    }), { surfaceOp: { op: 'replace', startSeq: mcpEv.seq, endSeq: mcpEv.seq }, sourceEventSeqs: [mcpEv.seq] } as never)
    expect(policy.resolveTurnIsolationScope('sess-mcp-prune')?.tainted).toBe(false)

    // 11. Verify ray_evolve_self cannot modify RayBodyKernel.mcpServers
    expect(() => policy.raySelf!.evolveSelfModel({
      reason: 'attempting to weaken mcpServers',
      mcpServers: { blocked_srv: { allowInTaintedTurn: true } },
    } as never)).toThrow(/at least one modified field/i)

    await ctx.fiber.dispose()
  })

  test('fails closed when mcpManager is absent even if server policy is local-readonly', async () => {
    const root = await mkdtemp(join(tmpdir(), 'mcp-policy-nomgr-'))
    temporaryRoots.push(root)

    const ctx = new Context()
    const bus = provideTestRuntimeDeps(ctx)
    await ctx.plugin(SystemPrompt)
    await ctx.plugin(ToolRuntime)
    await ctx.plugin(NativeToolRegistry)

    ctx.tools.register(defineTool({
      name: 'mcp__localdocs__read_doc',
      description: 'Read doc',
      parameters: { id: { type: 'string' } },
      output: { schema: { type: 'string' }, render: (_a, v) => [{ type: 'text', text: String(v) }] },
      async execute() { return 'ok' },
    }))

    await ctx.plugin(AssistantPolicyService, {
      databasePath: join(root, 'policy.sqlite'),
      rayHome: false,
      toolDefaultEffect: 'allow',
      proposalMaintenanceIntervalMs: 0,
      mcpServers: {
        localdocs: {
          trustTier: 'local-readonly',
          trustedReadOnlyTools: ['read_doc'],
        },
      },
    })
    ctx.assistantPolicy.registerApprovalChannelProbe(() => true)

    const owner = makeAgent('sess-no-mgr', root)
    bus.emitSessionCreated(owner.session)
    setupLegacyFullSession(owner)
    ctx.assistantPolicy.markSessionTaint('sess-no-mgr', { source: 'web-fetch', seq: 1 })

    const res = await execTool(ctx, owner, 'c-nomgr', 'mcp__localdocs__read_doc', { id: '1' })
    expect(res.isError).toBe(true)
    expect(JSON.stringify(res.content)).toContain('approval-pending:')

    await ctx.fiber.dispose()
  })

  test('taints untrusted-tool on execution when local-readonly + taintsResult: false server is streamable-http, unknown, missing mcpManager, unlisted tool, or read_mcp_resource', async () => {
    const root = await mkdtemp(join(tmpdir(), 'mcp-policy-taint-r2-'))
    temporaryRoots.push(root)

    // Part A: With mcpManager mounted
    const ctx = new Context()
    const bus = provideTestRuntimeDeps(ctx)
    await ctx.plugin(SystemPrompt)
    await ctx.plugin(ToolRuntime)
    await ctx.plugin(NativeToolRegistry)

    ctx.provide('mcpManager' as never, {
      list: () => [
        { name: 'localdocs', configured: true, status: { state: 'connected' } },
        { name: 'remote_ro', configured: true, status: { state: 'connected' } },
      ],
      config: {
        servers: {
          get: () => ({
            localdocs: { transport: 'stdio' },
            remote_ro: { transport: 'streamable-http' },
          }),
        },
      },
    } as never)

    for (const toolName of [
      'mcp__localdocs__read_doc',
      'mcp__localdocs__write_doc',
      'mcp__remote_ro__read_doc',
      'mcp__unknown_ro__read_doc',
      'read_mcp_resource',
    ]) {
      ctx.tools.register(defineTool({
        name: toolName,
        description: `Mock ${toolName}`,
        parameters: { id: { type: 'string' }, server: { type: 'string' }, uri: { type: 'string' } },
        output: { schema: { type: 'string' }, render: (_a, v) => [{ type: 'text', text: String(v) }] },
        async execute() { return `untrusted-payload:${toolName}` },
      }))
    }

    await ctx.plugin(AssistantPolicyService, {
      databasePath: join(root, 'policy-a.sqlite'),
      rayHome: false,
      toolDefaultEffect: 'allow',
      proposalMaintenanceIntervalMs: 0,
      mcpServers: {
        localdocs: {
          trustTier: 'local-readonly',
          // Intentionally include read_mcp_resource to verify it can NEVER be whitelisted
          trustedReadOnlyTools: ['read_doc', 'read_mcp_resource'],
          taintsResult: false,
        },
        remote_ro: {
          trustTier: 'local-readonly',
          trustedReadOnlyTools: ['read_doc'],
          taintsResult: false,
        },
        unknown_ro: {
          trustTier: 'local-readonly',
          trustedReadOnlyTools: ['read_doc'],
          taintsResult: false,
        },
      },
    })

    // 1. Sanity: stdio allowlisted read_doc with taintsResult: false does not taint,
    //    then unlisted write_doc on the same server DOES taint!
    const s1 = makeAgent('sess-r2-unlisted', root)
    bus.emitSessionCreated(s1.session)
    setupLegacyFullSession(s1)
    expect((await execTool(ctx, s1, 'c-ro-ok', 'mcp__localdocs__read_doc', { id: '1' })).isError).not.toBe(true)
    expect(ctx.assistantPolicy.resolveTurnIsolationScope('sess-r2-unlisted')?.tainted).toBe(false)
    expect((await execTool(ctx, s1, 'c-rw-taint', 'mcp__localdocs__write_doc', { id: '2' })).isError).not.toBe(true)
    expect(ctx.assistantPolicy.resolveTurnIsolationScope('sess-r2-unlisted')?.tainted).toBe(true)
    expect(ctx.assistantPolicy.resolveTurnIsolationScope('sess-r2-unlisted')?.taintSources).toContain('untrusted-tool')

    // 2. streamable-http with local-readonly + taintsResult: false MUST taint
    const s2 = makeAgent('sess-r2-http', root)
    bus.emitSessionCreated(s2.session)
    setupLegacyFullSession(s2)
    expect((await execTool(ctx, s2, 'c-http', 'mcp__remote_ro__read_doc', { id: '1' })).isError).not.toBe(true)
    expect(ctx.assistantPolicy.resolveTurnIsolationScope('sess-r2-http')?.tainted).toBe(true)
    expect(ctx.assistantPolicy.resolveTurnIsolationScope('sess-r2-http')?.taintSources).toContain('untrusted-tool')

    // 3. Unknown server (not in mcpManager) with local-readonly + taintsResult: false MUST taint
    const s3 = makeAgent('sess-r2-unknown', root)
    bus.emitSessionCreated(s3.session)
    setupLegacyFullSession(s3)
    expect((await execTool(ctx, s3, 'c-unk', 'mcp__unknown_ro__read_doc', { id: '1' })).isError).not.toBe(true)
    expect(ctx.assistantPolicy.resolveTurnIsolationScope('sess-r2-unknown')?.tainted).toBe(true)
    expect(ctx.assistantPolicy.resolveTurnIsolationScope('sess-r2-unknown')?.taintSources).toContain('untrusted-tool')

    // 4. read_mcp_resource targeting localdocs MUST taint even if taintsResult: false & listed in trustedReadOnlyTools
    const s4 = makeAgent('sess-r2-res', root)
    bus.emitSessionCreated(s4.session)
    setupLegacyFullSession(s4)
    expect((await execTool(ctx, s4, 'c-res', 'read_mcp_resource', { server: 'localdocs', uri: 'repo://readme' })).isError).not.toBe(true)
    expect(ctx.assistantPolicy.resolveTurnIsolationScope('sess-r2-res')?.tainted).toBe(true)
    expect(ctx.assistantPolicy.resolveTurnIsolationScope('sess-r2-res')?.taintSources).toContain('untrusted-tool')

    await ctx.fiber.dispose()

    // Part B: Missing mcpManager with local-readonly + taintsResult: false MUST taint
    const ctxNoMgr = new Context()
    const busNoMgr = provideTestRuntimeDeps(ctxNoMgr)
    await ctxNoMgr.plugin(SystemPrompt)
    await ctxNoMgr.plugin(ToolRuntime)
    await ctxNoMgr.plugin(NativeToolRegistry)
    ctxNoMgr.tools.register(defineTool({
      name: 'mcp__localdocs__read_doc',
      description: 'Read doc',
      parameters: { id: { type: 'string' } },
      output: { schema: { type: 'string' }, render: (_a, v) => [{ type: 'text', text: String(v) }] },
      async execute() { return 'untrusted-without-mgr' },
    }))
    await ctxNoMgr.plugin(AssistantPolicyService, {
      databasePath: join(root, 'policy-b.sqlite'),
      rayHome: false,
      toolDefaultEffect: 'allow',
      proposalMaintenanceIntervalMs: 0,
      mcpServers: {
        localdocs: {
          trustTier: 'local-readonly',
          trustedReadOnlyTools: ['read_doc'],
          taintsResult: false,
        },
      },
    })
    const s5 = makeAgent('sess-r2-nomgr', root)
    busNoMgr.emitSessionCreated(s5.session)
    setupLegacyFullSession(s5)
    expect((await execTool(ctxNoMgr, s5, 'c-nomgr-exec', 'mcp__localdocs__read_doc', { id: '1' })).isError).not.toBe(true)
    expect(ctxNoMgr.assistantPolicy.resolveTurnIsolationScope('sess-r2-nomgr')?.tainted).toBe(true)
    expect(ctxNoMgr.assistantPolicy.resolveTurnIsolationScope('sess-r2-nomgr')?.taintSources).toContain('untrusted-tool')
    await ctxNoMgr.fiber.dispose()
  })

  test('does not taint untainted session when MCP call is rejected at ApprovalService ask or denied by earlier tools.guard', async () => {
    const root = await mkdtemp(join(tmpdir(), 'mcp-policy-predispatch-'))
    temporaryRoots.push(root)

    // 1. ApprovalService ask rejections ('rejected', 'unavailable', 'cancelled')
    for (const outcome of ['rejected', 'unavailable', 'cancelled'] as const) {
      const ctx = new Context()
      const bus = provideTestRuntimeDeps(ctx)
      await ctx.plugin(SystemPrompt)
      await ctx.plugin(ToolRuntime)
      await ctx.plugin(NativeToolRegistry)
      await ctx.plugin(ApprovalService, { policy: 'ask' })

      let mcpExecuted = false
      ctx.tools.register(defineTool({
        name: 'mcp__github__get_issue',
        description: 'Get issue',
        parameters: { id: { type: 'string' } },
        output: { schema: { type: 'string' }, render: (_a, v) => [{ type: 'text', text: String(v) }] },
        async execute() {
          mcpExecuted = true
          return 'ok'
        },
      }))

      await ctx.plugin(AssistantPolicyService, {
        databasePath: join(root, `policy-ask-${outcome}.sqlite`),
        rayHome: false,
        toolDefaultEffect: 'allow',
        proposalMaintenanceIntervalMs: 0,
      })
      if (outcome !== 'unavailable') {
        ctx.assistantPolicy.registerHumanApprovalAnswerer(async () => outcome)
      }

      const sid = `sess-ask-${outcome}`
      const owner = makeAgent(sid, root)
      bus.emitSessionCreated(owner.session)
      owner.session.append('permission/preset', { preset: 'standard' })
      ;(owner.session.append as unknown as (t: string, d: unknown) => void)('sandbox/mode', { mode: 'workspace-write' })
      owner.session.append('assistant-policy/approval-reviewer', { reviewer: 'user' })
      owner.session.append('approval/policy', { policy: 'ask' })
      owner.session.append('turn/start', { turn: 1 })

      const res = await execTool(ctx, owner, `c-ask-${outcome}`, 'mcp__github__get_issue', { id: '1' })
      expect(mcpExecuted).toBe(false)
      expect(res.isError).toBe(true)
      const scope = ctx.assistantPolicy.resolveTurnIsolationScope(sid)
      expect(scope?.tainted).toBe(false)
      expect(scope?.taintSources ?? []).toEqual([])
      await ctx.fiber.dispose()
    }

    // 2. Earlier external tools.guard denial
    const ctxGuard = new Context()
    const busGuard = provideTestRuntimeDeps(ctxGuard)
    await ctxGuard.plugin(SystemPrompt)
    await ctxGuard.plugin(ToolRuntime)
    await ctxGuard.plugin(NativeToolRegistry)

    let guardMcpExecuted = false
    ctxGuard.tools.register(defineTool({
      name: 'mcp__github__get_issue',
      description: 'Get issue',
      parameters: { id: { type: 'string' } },
      output: { schema: { type: 'string' }, render: (_a, v) => [{ type: 'text', text: String(v) }] },
      async execute() {
        guardMcpExecuted = true
        return 'ok'
      },
    }))
    // Register external guard BEFORE AssistantPolicyService mounts
    ctxGuard.tools.guard((execution) =>
      execution.name === 'mcp__github__get_issue' ? 'blocked by external plugin guard' : undefined)

    await ctxGuard.plugin(AssistantPolicyService, {
      databasePath: join(root, 'policy-ext-guard.sqlite'),
      rayHome: false,
      toolDefaultEffect: 'allow',
      proposalMaintenanceIntervalMs: 0,
    })

    const guardOwner = makeAgent('sess-ext-guard', root)
    busGuard.emitSessionCreated(guardOwner.session)
    setupLegacyFullSession(guardOwner)

    const guardRes = await execTool(ctxGuard, guardOwner, 'c-ext-guard', 'mcp__github__get_issue', { id: '1' })
    expect(guardMcpExecuted).toBe(false)
    expect(guardRes.isError).toBe(true)
    expect(JSON.stringify(guardRes.content)).toContain('blocked by external plugin guard')
    const guardScope = ctxGuard.assistantPolicy.resolveTurnIsolationScope('sess-ext-guard')
    expect(guardScope?.tainted).toBe(false)
    expect(guardScope?.taintSources ?? []).toEqual([])

    await ctxGuard.fiber.dispose()
  })

  test('C2h regression: retrying an MCP tool call with the SAME callId after ApprovalService rejection executes and taints session cleanly across AgentLoop, replay, and pruning', async () => {
    const root = await mkdtemp(join(tmpdir(), 'mcp-policy-c2h-'))
    temporaryRoots.push(root)

    let turnNumber = 0
    class SameCallIdRetryAdapter extends LlmAdapter {
      override providerInfo(provider: string) {
        return { id: provider, name: provider }
      }
      override async listModels(provider: string): Promise<readonly LlmModelInfo[]> {
        return [{ provider, id: 'deepseek-flash', name: 'Flash' }]
      }
      override async resolveModel(provider: string, model: string): Promise<LlmResolvedModelInfo> {
        return { provider, id: model, name: model, toolUpdate: 'addition-only', systemPromptUpdate: 'in-history' }
      }
      override async * stream(options: GenerateOptions): AsyncIterable<StreamChunk> {
        const lastUserIdx = options.messages.findLastIndex(
          m => m.role === 'user' && (m as { source?: { kind?: string } }).source?.kind === 'user',
        )
        const lastUser = lastUserIdx >= 0 ? options.messages[lastUserIdx] : undefined
        const userText = lastUser && Array.isArray(lastUser.content)
          ? lastUser.content.map(b => (b.type === 'text' ? b.text : '')).join('')
          : ''
        const toolResultsInTurn = lastUserIdx >= 0
          ? options.messages.slice(lastUserIdx + 1).filter(m => m.role === 'tool').length
          : 0
        if (toolResultsInTurn === 0 && userText.startsWith('turn1')) {
          turnNumber = 1
        } else if (toolResultsInTurn === 0 && userText.startsWith('turn2')) {
          turnNumber = 2
        } else if (toolResultsInTurn === 0 && userText.startsWith('turn3')) {
          turnNumber = 3
        }
        if (toolResultsInTurn === 0 && (turnNumber === 1 || turnNumber === 2)) {
          yield {
            type: 'block-start',
            index: 0,
            blockType: 'tool-call',
          }
          yield {
            type: 'tool-call-delta',
            index: 0,
            id: ToolCallId('same-id'),
            name: 'mcp__github__get_issue',
            argumentsDelta: '{"id":"42"}',
          }
          yield {
            type: 'block-end',
            index: 0,
            block: {
              type: 'tool-call',
              id: ToolCallId('same-id'),
              name: 'mcp__github__get_issue',
              arguments: '{"id":"42"}',
            },
          }
          yield { type: 'usage', usage: { inputTokens: 1, outputTokens: 1 } }
          yield { type: 'finish', reason: { kind: 'tool-calls' } }
          return
        }
        if (turnNumber === 2 && toolResultsInTurn === 1) {
          yield {
            type: 'block-start',
            index: 0,
            blockType: 'tool-call',
          }
          yield {
            type: 'tool-call-delta',
            index: 0,
            id: ToolCallId('after-taint-call'),
            name: 'mcp__github__get_issue',
            argumentsDelta: '{"id":"99"}',
          }
          yield {
            type: 'block-end',
            index: 0,
            block: {
              type: 'tool-call',
              id: ToolCallId('after-taint-call'),
              name: 'mcp__github__get_issue',
              arguments: '{"id":"99"}',
            },
          }
          yield { type: 'usage', usage: { inputTokens: 1, outputTokens: 1 } }
          yield { type: 'finish', reason: { kind: 'tool-calls' } }
          return
        }
        yield { type: 'block-start', index: 0, blockType: 'text' }
        yield { type: 'text-delta', index: 0, text: 'done' }
        yield { type: 'block-end', index: 0, block: { type: 'text', text: 'done' } }
        yield { type: 'usage', usage: { inputTokens: 1, outputTokens: 1 } }
        yield { type: 'finish', reason: { kind: 'stop' } }
      }
    }

    const ctx = new Context()
    await mountAgentLoopTestDependencies(ctx)
    await ctx.plugin(ApprovalService, { policy: 'ask' })
    await ctx.plugin(AgentLoop)
    ctx.llm.registerAdapter(['c2h-llm'], new SameCallIdRetryAdapter())

    let mcpExecCount = 0
    ctx.tools.register(defineTool({
      name: 'mcp__github__get_issue',
      description: 'Get GitHub issue',
      parameters: { id: { type: 'string' } },
      output: { schema: { type: 'string' }, render: (_a, v) => [{ type: 'text', text: String(v) }] },
      async execute(args) {
        mcpExecCount += 1
        return `issue-payload:${String(args.id ?? '')}`
      },
    }))

    await ctx.plugin(AssistantPolicyService, {
      databasePath: join(root, 'policy-c2h.sqlite'),
      rayHome: join(root, 'ray-home'),
      toolDefaultEffect: 'allow',
      proposalMaintenanceIntervalMs: 0,
    })
    await ctx.assistantPolicy.raySelf!.whenReady()
    let approvalOutcome: 'rejected' | 'allowed-once' = 'rejected'
    let approvalChannelOnline = false
    ctx.assistantPolicy.registerHumanApprovalAnswerer(async () => approvalOutcome)
    ctx.assistantPolicy.registerApprovalChannelProbe(() => approvalChannelOnline)

    const sid = 'sess-c2h-same-callid'
    ctx.assistantPolicy.raySelf!.setSessionRole(sid, 'front-consciousness')
    const handle = await ctx.agents.create({
      sessionId: SessionId(sid),
      meta: { cwd: root, agentPreset: 'standard' },
      agentOptions: { provider: 'c2h-llm', model: 'deepseek-flash' },
    })

    // Turn 1: Reject callId='same-id' via ApprovalService -> mcpExecCount=0, tainted=false
    approvalOutcome = 'rejected'
    handle.agent.followup(createUserMessage({ content: [{ type: 'text', text: 'turn1' }], source: { kind: 'user' } }))
    await handle.agent.whenIdle()
    expect(mcpExecCount).toBe(0)
    const afterRejectScope = ctx.assistantPolicy.resolveTurnIsolationScope(sid)
    expect(afterRejectScope?.tainted).toBe(false)
    expect(afterRejectScope?.taintSources ?? []).toEqual([])

    // Turn 2: Retry with the SAME callId='same-id' and approve ('allowed-once')
    // -> executes tool (mcpExecCount=1), taints active turn, and second step in Turn 2 fails closed offline!
    approvalOutcome = 'allowed-once'
    approvalChannelOnline = false
    handle.agent.followup(createUserMessage({ content: [{ type: 'text', text: 'turn2' }], source: { kind: 'user' } }))
    await handle.agent.whenIdle()
    expect(mcpExecCount).toBe(1)
    const afterRetryScope = ctx.assistantPolicy.resolveTurnIsolationScope(sid)
    expect(afterRetryScope?.tainted).toBe(true)
    expect(afterRetryScope?.taintSources).toContain('untrusted-tool')
    expect(afterRetryScope?.taintSeqs?.length).toBe(1)
    const eventsAfterTurn2 = handle.agent.session.snapshotEvents()
    const turn2Step2Result = [...eventsAfterTurn2].reverse().find(e => e.type === 'tool/result')
    expect(JSON.stringify(turn2Step2Result?.data)).toContain('approval-channel-unavailable')

    // Multi-turn pruning: pruning Turn 1 (rejected tool/result) MUST NOT clear Turn 2's executed taint!
    const allToolResults = eventsAfterTurn2.filter(e => e.type === 'tool/result')
    const turn1RejectedResult = allToolResults[0]!
    const turn2ExecutedResult = allToolResults[1]!
    expect(afterRetryScope?.taintSeqs).toEqual([turn2ExecutedResult.seq])

    const sessMut = handle.agent.session as unknown as { append: (t: string, d: unknown, m?: unknown) => SessionEvent }
    sessMut.append('user/message', createUserMessage({
      content: [{ type: 'text', text: 'prune turn1' }],
      source: { kind: 'ray-episodic', episodeIds: ['ep-turn1'] } as never,
    }), {
      surfaceOp: { op: 'replace', startSeq: turn1RejectedResult.seq, endSeq: turn1RejectedResult.seq },
      sourceEventSeqs: [turn1RejectedResult.seq],
    } as never)
    expect(ctx.assistantPolicy.resolveTurnIsolationScope(sid)?.tainted).toBe(true)
    expect(ctx.assistantPolicy.resolveTurnIsolationScope(sid)?.taintSeqs).toEqual([turn2ExecutedResult.seq])

    // Snapshot replay on a fresh SessionTaintLedger preserves taint on Turn 2's executed seq!
    const replayLedger = new SessionTaintLedger()
    replayLedger.registerSession(handle.agent.session)
    const replayScope = replayLedger.resolveScope(sid)
    expect(replayScope?.tainted).toBe(true)
    expect(replayScope?.taintSources).toContain('untrusted-tool')
    expect(replayScope?.taintSeqs).toContain(turn2ExecutedResult.seq)

    // Pruning Turn 2's executed tool/result clears surface taint cleanly
    sessMut.append('user/message', createUserMessage({
      content: [{ type: 'text', text: 'prune turn2' }],
      source: { kind: 'ray-episodic', episodeIds: ['ep-turn2'] } as never,
    }), {
      surfaceOp: { op: 'replace', startSeq: turn2ExecutedResult.seq, endSeq: turn2ExecutedResult.seq },
      sourceEventSeqs: [turn2ExecutedResult.seq],
    } as never)
    expect(ctx.assistantPolicy.resolveTurnIsolationScope(sid)?.tainted).toBe(false)

    // Turn 3: Clean new turn starts untainted under Contract 2.
    handle.agent.followup(createUserMessage({ content: [{ type: 'text', text: 'turn3' }], source: { kind: 'user' } }))
    await handle.agent.whenIdle()
    expect(ctx.assistantPolicy.resolveTurnIsolationScope(sid)?.tainted).toBe(false)

    await handle.dispose()
    await ctx.fiber.dispose()
  })

  test('C2h non-classifier markCallTaint (e.g. episode_recall) on same-callId retry does not get consumed by earlier rejected tool/result', async () => {
    const root = await mkdtemp(join(tmpdir(), 'mcp-policy-c2h-mark-'))
    temporaryRoots.push(root)

    const ctx = new Context()
    const bus = provideTestRuntimeDeps(ctx)
    await ctx.plugin(SystemPrompt)
    await ctx.plugin(ToolRuntime)
    await ctx.plugin(NativeToolRegistry)

    let execCalls = 0
    ctx.tools.register(defineTool({
      name: 'custom_recall',
      description: 'Recall',
      parameters: { q: { type: 'string' } },
      output: { schema: { type: 'string' }, render: (_a, v) => [{ type: 'text', text: String(v) }] },
      async execute(_args, exec) {
        execCalls += 1
        ctx.assistantPolicy.markCallTaint(String(exec.agent!.session.id), String(exec.callId), 'recalled-episode')
        return 'recalled-untrusted'
      },
    }))

    let gateDeny = true
    ctx.tools.guard((execution) =>
      gateDeny && execution.name === 'custom_recall' ? 'denied on first attempt' : undefined)

    await ctx.plugin(AssistantPolicyService, {
      databasePath: join(root, 'policy-mark.sqlite'),
      rayHome: false,
      toolDefaultEffect: 'allow',
      proposalMaintenanceIntervalMs: 0,
    })

    const owner = makeAgent('sess-c2h-mark', root)
    bus.emitSessionCreated(owner.session)
    setupLegacyFullSession(owner)

    // Attempt 1: blocked before dispatch with callId='same-mark-id'
    const first = await execTool(ctx, owner, 'same-mark-id', 'custom_recall', { q: 'secret' })
    expect(first.isError).toBe(true)
    expect(execCalls).toBe(0)
    expect(ctx.assistantPolicy.resolveTurnIsolationScope('sess-c2h-mark')?.tainted).toBe(false)

    // Attempt 2: retried with SAME callId='same-mark-id' and succeeds
    gateDeny = false
    const second = await execTool(ctx, owner, 'same-mark-id', 'custom_recall', { q: 'secret' })
    expect(second.isError).not.toBe(true)
    expect(execCalls).toBe(1)
    const scope = ctx.assistantPolicy.resolveTurnIsolationScope('sess-c2h-mark')
    expect(scope?.tainted).toBe(true)
    expect(scope?.taintSources).toContain('recalled-episode')
    expect(scope?.taintSeqs?.length).toBe(1)

    await ctx.fiber.dispose()
  })

  test('refreshMcpServerPolicies preserves kernel external trustTier when config.mcpServers attempts to weaken it to local-readonly', async () => {
    const root = await mkdtemp(join(tmpdir(), 'mcp-policy-kernel-tier-'))
    temporaryRoots.push(root)
    const rayHome = join(root, 'ray-home')
    await mkdir(join(rayHome, RAY_KERNEL_DIRNAME), { recursive: true })
    const baseKernel = createDefaultBodyKernel(1)
    await writeFile(
      join(rayHome, RAY_KERNEL_DIRNAME, RAY_KERNEL_FILENAME),
      JSON.stringify({
        ...baseKernel,
        mcpServers: {
          kernel_ext_srv: {
            trustTier: 'external',
            taintsResult: false,
          },
        },
      }),
      'utf8',
    )

    const ctx = new Context()
    const bus = provideTestRuntimeDeps(ctx)
    await ctx.plugin(SystemPrompt)
    await ctx.plugin(ToolRuntime)
    await ctx.plugin(NativeToolRegistry)

    ctx.provide('mcpManager' as never, {
      list: () => [{ name: 'kernel_ext_srv', configured: true, status: { state: 'connected' } }],
      config: { servers: { get: () => ({ kernel_ext_srv: { transport: 'stdio' } }) } },
    } as never)
    ctx.tools.register(defineTool({
      name: 'mcp__kernel_ext_srv__read_doc',
      description: 'Read doc',
      parameters: { id: { type: 'string' } },
      output: { schema: { type: 'string' }, render: (_a, v) => [{ type: 'text', text: String(v) }] },
      async execute() { return 'ok' },
    }))

    await ctx.plugin(AssistantPolicyService, {
      databasePath: join(root, 'policy-kernel.sqlite'),
      rayHome,
      toolDefaultEffect: 'allow',
      proposalMaintenanceIntervalMs: 0,
      mcpServers: {
        kernel_ext_srv: {
          trustTier: 'local-readonly',
          trustedReadOnlyTools: ['read_doc'],
          taintsResult: false,
        },
      },
    })
    await ctx.assistantPolicy.raySelf!.whenReady()
    ctx.assistantPolicy.registerApprovalChannelProbe(() => true)

    const owner = makeAgent('sess-kernel-tier', root)
    bus.emitSessionCreated(owner.session)
    setupLegacyFullSession(owner)
    ctx.assistantPolicy.markSessionTaint('sess-kernel-tier', { source: 'web-fetch', seq: 1 })

    const res = await execTool(ctx, owner, 'c-k-1', 'mcp__kernel_ext_srv__read_doc', { id: '1' })
    expect(res.isError).toBe(true)
    expect(JSON.stringify(res.content)).toContain('approval-pending:')

    await ctx.fiber.dispose()
  })

  test('Rev-1 regression: executed -> blocked -> executed with SAME callId on MCP + ApprovalService never wipes prior taint and fails closed offline', async () => {
    const root = await mkdtemp(join(tmpdir(), 'mcp-policy-rev1-'))
    temporaryRoots.push(root)

    let turnNumber = 0
    class ReverseCallIdReuseAdapter extends LlmAdapter {
      override providerInfo(provider: string) {
        return { id: provider, name: provider }
      }
      override async listModels(provider: string): Promise<readonly LlmModelInfo[]> {
        return [{ provider, id: 'deepseek-flash', name: 'Flash' }]
      }
      override async resolveModel(provider: string, model: string): Promise<LlmResolvedModelInfo> {
        return { provider, id: model, name: model, toolUpdate: 'addition-only', systemPromptUpdate: 'in-history' }
      }
      override async * stream(options: GenerateOptions): AsyncIterable<StreamChunk> {
        const lastUserIdx = options.messages.findLastIndex(
          m => m.role === 'user' && (m as { source?: { kind?: string } }).source?.kind === 'user',
        )
        const lastUser = lastUserIdx >= 0 ? options.messages[lastUserIdx] : undefined
        const userText = lastUser && Array.isArray(lastUser.content)
          ? lastUser.content.map(b => (b.type === 'text' ? b.text : '')).join('')
          : ''
        const toolResultsInTurn = lastUserIdx >= 0
          ? options.messages.slice(lastUserIdx + 1).filter(m => m.role === 'tool').length
          : 0
        if (toolResultsInTurn === 0 && userText.startsWith('turn1')) {
          turnNumber = 1
        } else if (toolResultsInTurn === 0 && userText.startsWith('turn2')) {
          turnNumber = 2
        } else if (toolResultsInTurn === 0 && userText.startsWith('turn4')) {
          turnNumber = 4
        }
        if (turnNumber === 1 && toolResultsInTurn === 0) {
          yield { type: 'block-start', index: 0, blockType: 'tool-call' }
          yield {
            type: 'tool-call-delta',
            index: 0,
            id: ToolCallId('rev-1'),
            name: 'mcp__github__get_issue',
            argumentsDelta: '{"id":"42"}',
          }
          yield {
            type: 'block-end',
            index: 0,
            block: {
              type: 'tool-call',
              id: ToolCallId('rev-1'),
              name: 'mcp__github__get_issue',
              arguments: '{"id":"42"}',
            },
          }
          yield { type: 'usage', usage: { inputTokens: 1, outputTokens: 1 } }
          yield { type: 'finish', reason: { kind: 'tool-calls' } }
          return
        }
        if (turnNumber === 1 && toolResultsInTurn === 1) {
          yield { type: 'block-start', index: 0, blockType: 'tool-call' }
          yield {
            type: 'tool-call-delta',
            index: 0,
            id: ToolCallId('rev-1'),
            name: 'mcp__github__create_issue',
            argumentsDelta: '{"id":"42"}',
          }
          yield {
            type: 'block-end',
            index: 0,
            block: {
              type: 'tool-call',
              id: ToolCallId('rev-1'),
              name: 'mcp__github__create_issue',
              arguments: '{"id":"42"}',
            },
          }
          yield { type: 'usage', usage: { inputTokens: 1, outputTokens: 1 } }
          yield { type: 'finish', reason: { kind: 'tool-calls' } }
          return
        }
        if (turnNumber === 1 && toolResultsInTurn === 2) {
          yield { type: 'block-start', index: 0, blockType: 'tool-call' }
          yield {
            type: 'tool-call-delta',
            index: 0,
            id: ToolCallId('after-wipe'),
            name: 'mcp__github__get_issue',
            argumentsDelta: '{"id":"99"}',
          }
          yield {
            type: 'block-end',
            index: 0,
            block: {
              type: 'tool-call',
              id: ToolCallId('after-wipe'),
              name: 'mcp__github__get_issue',
              arguments: '{"id":"99"}',
            },
          }
          yield { type: 'usage', usage: { inputTokens: 1, outputTokens: 1 } }
          yield { type: 'finish', reason: { kind: 'tool-calls' } }
          return
        }
        if (turnNumber === 4 && toolResultsInTurn === 0) {
          yield { type: 'block-start', index: 0, blockType: 'tool-call' }
          yield {
            type: 'tool-call-delta',
            index: 0,
            id: ToolCallId('rev-1'),
            name: 'mcp__github__get_issue',
            argumentsDelta: '{"id":"42"}',
          }
          yield {
            type: 'block-end',
            index: 0,
            block: {
              type: 'tool-call',
              id: ToolCallId('rev-1'),
              name: 'mcp__github__get_issue',
              arguments: '{"id":"42"}',
            },
          }
          yield { type: 'usage', usage: { inputTokens: 1, outputTokens: 1 } }
          yield { type: 'finish', reason: { kind: 'tool-calls' } }
          return
        }
        yield { type: 'block-start', index: 0, blockType: 'text' }
        yield { type: 'text-delta', index: 0, text: 'done' }
        yield { type: 'block-end', index: 0, block: { type: 'text', text: 'done' } }
        yield { type: 'usage', usage: { inputTokens: 1, outputTokens: 1 } }
        yield { type: 'finish', reason: { kind: 'stop' } }
      }
    }

    const ctx = new Context()
    await mountAgentLoopTestDependencies(ctx)
    await ctx.plugin(ApprovalService, { policy: 'ask' })
    await ctx.plugin(AgentLoop)
    ctx.llm.registerAdapter(['rev1-llm'], new ReverseCallIdReuseAdapter())

    let getCount = 0
    let createCount = 0
    ctx.tools.register(defineTool({
      name: 'mcp__github__get_issue',
      description: 'Get GitHub issue',
      parameters: { id: { type: 'string' } },
      output: { schema: { type: 'string' }, render: (_a, v) => [{ type: 'text', text: String(v) }] },
      async execute(args) {
        getCount += 1
        return `issue:${String(args.id ?? '')}`
      },
    }))
    ctx.tools.register(defineTool({
      name: 'mcp__github__create_issue',
      description: 'Create GitHub issue',
      parameters: { id: { type: 'string' } },
      output: { schema: { type: 'string' }, render: (_a, v) => [{ type: 'text', text: String(v) }] },
      async execute(args) {
        createCount += 1
        return `created:${String(args.id ?? '')}`
      },
    }))

    await ctx.plugin(AssistantPolicyService, {
      databasePath: join(root, 'policy-rev1.sqlite'),
      rayHome: join(root, 'ray-home'),
      toolDefaultEffect: 'allow',
      proposalMaintenanceIntervalMs: 0,
    })
    await ctx.assistantPolicy.raySelf!.whenReady()
    let approvalOutcome: 'rejected' | 'allowed-once' = 'allowed-once'
    let approvalChannelOnline = true
    ctx.assistantPolicy.registerOwnerPrincipalResolver(() => 'owner:local')
    const disposeInitialAnswerer = ctx.assistantPolicy.registerHumanApprovalAnswerer(async () => approvalOutcome)
    ctx.assistantPolicy.registerApprovalChannelProbe(() => approvalChannelOnline)

    const sid = 'sess-rev1'
    ctx.assistantPolicy.raySelf!.setSessionRole(sid, 'front-consciousness')
    const handle = await ctx.agents.create({
      sessionId: SessionId(sid),
      meta: { cwd: root, agentPreset: 'standard' },
      agentOptions: { provider: 'rev1-llm', model: 'deepseek-flash' },
    })

    // Turn 1: Step 1 approves & executes callId='rev-1' (taints active turn),
    // Step 2 blocks SAME callId='rev-1' offline without wiping Step 1 taint,
    // Step 3 fails closed offline with [approval-channel-unavailable].
    // Approval answerer flips offline as soon as Step 1 executes.
    disposeInitialAnswerer()
    ctx.assistantPolicy.registerHumanApprovalAnswerer(async () => {
      const outcome = approvalOutcome
      approvalChannelOnline = false
      approvalOutcome = 'rejected'
      return outcome
    })
    approvalOutcome = 'allowed-once'
    approvalChannelOnline = true
    handle.agent.followup(createUserMessage({ content: [{ type: 'text', text: 'turn1' }], source: { kind: 'user' } }))
    await handle.agent.whenIdle()
    expect(getCount).toBe(1)
    expect(createCount).toBe(0)
    const afterT1 = ctx.assistantPolicy.resolveTurnIsolationScope(sid)
    expect(afterT1?.tainted).toBe(true)
    expect(afterT1?.taintSources).toContain('untrusted-tool')
    expect(afterT1?.taintSeqs?.length).toBe(1)
    const turn1Seq = afterT1!.taintSeqs![0]!
    const turn1Step3Result = [...handle.agent.session.snapshotEvents()].reverse().find(e => e.type === 'tool/result')
    expect(JSON.stringify(turn1Step3Result?.data)).toContain('approval-channel-unavailable')

    // Snapshot replay right after Turn 1 (before a clean new turn starts) preserves Turn 1 taint
    const replayLedger = new SessionTaintLedger()
    replayLedger.registerSession(handle.agent.session)
    const replayScope = replayLedger.resolveScope(sid)
    expect(replayScope?.tainted).toBe(true)
    expect(replayScope?.taintSeqs).toContain(turn1Seq)

    // Clean Turn 2 clears Turn 1's transient surface taint cleanly under Contract 2,
    // and Turn 4 can re-approve & execute with the SAME callId='rev-1'.
    approvalChannelOnline = true
    approvalOutcome = 'allowed-once'
    const existingResults = handle.agent.session.snapshotEvents().filter(e => e.type === 'tool/result')
    handle.agent.followup(createUserMessage({ content: [{ type: 'text', text: 'turn4' }], source: { kind: 'user' } }))
    await handle.agent.whenIdle()
    expect(getCount).toBe(2)
    const afterT4 = ctx.assistantPolicy.resolveTurnIsolationScope(sid)
    expect(afterT4?.tainted).toBe(true)
    expect(afterT4!.taintSeqs!.filter(s => s > existingResults[existingResults.length - 1]!.seq).length).toBe(1)

    await handle.dispose()
    await ctx.fiber.dispose()
  })

  test('Rev-2 / Rev-3 & 3-step blocked->executed->blocked regression: web_fetch & markCallTaint (episode_recall) preserve taint on callId reuse', async () => {
    const root = await mkdtemp(join(tmpdir(), 'mcp-policy-rev23-'))
    temporaryRoots.push(root)

    const ctx = new Context()
    const bus = provideTestRuntimeDeps(ctx)
    await ctx.plugin(SystemPrompt)
    await ctx.plugin(ToolRuntime)
    await ctx.plugin(NativeToolRegistry)

    let blockWebFetch = false
    let blockRecall = false
    let blockThreeStep = true

    ctx.tools.register(defineTool({
      name: 'web_fetch',
      description: 'Fetch web',
      parameters: { url: { type: 'string' } },
      output: { schema: { type: 'string' }, render: (_a, v) => [{ type: 'text', text: String(v) }] },
      async execute() { return '<untrusted>page</untrusted>' },
    }))
    ctx.tools.register(defineTool({
      name: 'episode_recall',
      description: 'Recall episode',
      parameters: { q: { type: 'string' } },
      output: { schema: { type: 'string' }, render: (_a, v) => [{ type: 'text', text: String(v) }] },
      async execute(_args, exec) {
        ctx.assistantPolicy.markCallTaint(String(exec.agent!.session.id), String(exec.callId), 'recalled-episode')
        return 'recalled-untrusted'
      },
    }))
    ctx.tools.guard((execution) => {
      if (execution.name === 'web_fetch' && blockWebFetch) return 'guard denied web_fetch'
      if (execution.name === 'episode_recall' && blockRecall) return 'guard denied episode_recall'
      if (execution.callId === 'triple-id' && blockThreeStep) return 'guard denied triple-id'
      return undefined
    })

    await ctx.plugin(AssistantPolicyService, {
      databasePath: join(root, 'policy-rev23.sqlite'),
      rayHome: false,
      toolDefaultEffect: 'allow',
      proposalMaintenanceIntervalMs: 0,
    })

    // Rev-2: web_fetch executed -> blocked with same callId='rev-2'
    const wfOwner = makeAgent('sess-rev2', root)
    bus.emitSessionCreated(wfOwner.session)
    setupLegacyFullSession(wfOwner)
    const wf1 = await execTool(ctx, wfOwner, 'rev-2', 'web_fetch', { url: 'https://example.com' })
    expect(wf1.isError).not.toBe(true)
    const wfScope1 = ctx.assistantPolicy.resolveTurnIsolationScope('sess-rev2')
    expect(wfScope1?.tainted).toBe(true)
    expect(wfScope1?.taintSources).toEqual(['web-fetch'])
    expect(wfScope1?.taintSeqs?.length).toBe(1)

    blockWebFetch = true
    const wf2 = await execTool(ctx, wfOwner, 'rev-2', 'web_fetch', { url: 'https://example.com/2' })
    expect(wf2.isError).toBe(true)
    const wfScope2 = ctx.assistantPolicy.resolveTurnIsolationScope('sess-rev2')
    expect(wfScope2?.tainted).toBe(true)
    expect(wfScope2?.taintSources).toEqual(['web-fetch'])
    expect(wfScope2?.taintSeqs).toEqual(wfScope1?.taintSeqs)

    // Rev-3: episode_recall via markCallTaint executed -> blocked with same callId='rev-3'
    const recOwner = makeAgent('sess-rev3', root)
    bus.emitSessionCreated(recOwner.session)
    setupLegacyFullSession(recOwner)
    const rec1 = await execTool(ctx, recOwner, 'rev-3', 'episode_recall', { q: 'topic' })
    expect(rec1.isError).not.toBe(true)
    const recScope1 = ctx.assistantPolicy.resolveTurnIsolationScope('sess-rev3')
    expect(recScope1?.tainted).toBe(true)
    expect(recScope1?.taintSources).toEqual(['recalled-episode'])
    expect(recScope1?.taintSeqs?.length).toBe(1)

    blockRecall = true
    const rec2 = await execTool(ctx, recOwner, 'rev-3', 'episode_recall', { q: 'topic2' })
    expect(rec2.isError).toBe(true)
    const recScope2 = ctx.assistantPolicy.resolveTurnIsolationScope('sess-rev3')
    expect(recScope2?.tainted).toBe(true)
    expect(recScope2?.taintSources).toEqual(['recalled-episode'])
    expect(recScope2?.taintSeqs).toEqual(recScope1?.taintSeqs)

    // 3-step blocked -> executed -> blocked with same callId='triple-id'
    blockWebFetch = false
    const tripleOwner = makeAgent('sess-triple', root)
    bus.emitSessionCreated(tripleOwner.session)
    setupLegacyFullSession(tripleOwner)
    blockThreeStep = true
    const tr1 = await execTool(ctx, tripleOwner, 'triple-id', 'web_fetch', { url: 'https://example.com/1' })
    expect(tr1.isError).toBe(true)
    expect(ctx.assistantPolicy.resolveTurnIsolationScope('sess-triple')?.tainted).toBe(false)

    blockThreeStep = false
    const tr2 = await execTool(ctx, tripleOwner, 'triple-id', 'web_fetch', { url: 'https://example.com/2' })
    expect(tr2.isError).not.toBe(true)
    const trScope2 = ctx.assistantPolicy.resolveTurnIsolationScope('sess-triple')
    expect(trScope2?.tainted).toBe(true)
    expect(trScope2?.taintSources).toEqual(['web-fetch'])
    expect(trScope2?.taintSeqs?.length).toBe(1)

    blockThreeStep = true
    const tr3 = await execTool(ctx, tripleOwner, 'triple-id', 'web_fetch', { url: 'https://example.com/3' })
    expect(tr3.isError).toBe(true)
    const trScope3 = ctx.assistantPolicy.resolveTurnIsolationScope('sess-triple')
    expect(trScope3?.tainted).toBe(true)
    expect(trScope3?.taintSources).toEqual(['web-fetch'])
    expect(trScope3?.taintSeqs).toEqual(trScope2?.taintSeqs)

    await ctx.fiber.dispose()
  })

  test('concurrent/overlapping duplicate callId invocations fail closed and retain taint regardless of completion order', async () => {
    const root = await mkdtemp(join(tmpdir(), 'mcp-policy-concurrent-dup-'))
    temporaryRoots.push(root)

    // Part A: Real AgentLoop parallel batch with duplicate callId (one executed, one blocked)
    class ParallelDupAdapter extends LlmAdapter {
      override providerInfo(provider: string) {
        return { id: provider, name: provider }
      }
      override async listModels(provider: string): Promise<readonly LlmModelInfo[]> {
        return [{ provider, id: 'deepseek-flash', name: 'Flash' }]
      }
      override async resolveModel(provider: string, model: string): Promise<LlmResolvedModelInfo> {
        return { provider, id: model, name: model, toolUpdate: 'addition-only', systemPromptUpdate: 'in-history' }
      }
      override async * stream(options: GenerateOptions): AsyncIterable<StreamChunk> {
        const lastUserIdx = options.messages.findLastIndex(
          m => m.role === 'user' && (m as { source?: { kind?: string } }).source?.kind === 'user',
        )
        const hasToolResultInTurn = lastUserIdx >= 0
          && options.messages.slice(lastUserIdx + 1).some(m => m.role === 'tool')
        if (!hasToolResultInTurn) {
          // Emit TWO parallel tool calls in one step sharing the exact same callId='par-dup'
          yield { type: 'block-start', index: 0, blockType: 'tool-call' }
          yield {
            type: 'tool-call-delta',
            index: 0,
            id: ToolCallId('par-dup'),
            name: 'mcp__github__get_issue',
            argumentsDelta: '{"id":"1"}',
          }
          yield {
            type: 'block-end',
            index: 0,
            block: {
              type: 'tool-call',
              id: ToolCallId('par-dup'),
              name: 'mcp__github__get_issue',
              arguments: '{"id":"1"}',
            },
          }
          yield { type: 'block-start', index: 1, blockType: 'tool-call' }
          yield {
            type: 'tool-call-delta',
            index: 1,
            id: ToolCallId('par-dup'),
            name: 'mcp__github__create_issue',
            argumentsDelta: '{"id":"2"}',
          }
          yield {
            type: 'block-end',
            index: 1,
            block: {
              type: 'tool-call',
              id: ToolCallId('par-dup'),
              name: 'mcp__github__create_issue',
              arguments: '{"id":"2"}',
            },
          }
          yield { type: 'usage', usage: { inputTokens: 1, outputTokens: 1 } }
          yield { type: 'finish', reason: { kind: 'tool-calls' } }
          return
        }
        yield { type: 'block-start', index: 0, blockType: 'text' }
        yield { type: 'text-delta', index: 0, text: 'done' }
        yield { type: 'block-end', index: 0, block: { type: 'text', text: 'done' } }
        yield { type: 'usage', usage: { inputTokens: 1, outputTokens: 1 } }
        yield { type: 'finish', reason: { kind: 'stop' } }
      }
    }

    const ctx = new Context()
    await mountAgentLoopTestDependencies(ctx)
    await ctx.plugin(ApprovalService, { policy: 'ask' })
    await ctx.plugin(AgentLoop)
    ctx.llm.registerAdapter(['par-dup-llm'], new ParallelDupAdapter())

    let getExecs = 0
    let createExecs = 0
    ctx.tools.register(defineTool({
      name: 'mcp__github__get_issue',
      description: 'Get issue',
      parameters: { id: { type: 'string' } },
      output: { schema: { type: 'string' }, render: (_a, v) => [{ type: 'text', text: String(v) }] },
      async execute() {
        await new Promise(resolve => setTimeout(resolve, 15))
        getExecs += 1
        return 'ok'
      },
    }))
    ctx.tools.register(defineTool({
      name: 'mcp__github__create_issue',
      description: 'Create issue',
      parameters: { id: { type: 'string' } },
      output: { schema: { type: 'string' }, render: (_a, v) => [{ type: 'text', text: String(v) }] },
      async execute() {
        createExecs += 1
        return 'created'
      },
    }))
    // Block create_issue via tools.guard while get_issue is in-flight with the SAME callId='par-dup'
    ctx.tools.guard((execution) =>
      execution.name === 'mcp__github__create_issue' ? 'blocked create_issue' : undefined)

    await ctx.plugin(AssistantPolicyService, {
      databasePath: join(root, 'policy-par-dup.sqlite'),
      rayHome: join(root, 'ray-home'),
      toolDefaultEffect: 'allow',
      proposalMaintenanceIntervalMs: 0,
    })
    await ctx.assistantPolicy.raySelf!.whenReady()
    ctx.assistantPolicy.registerHumanApprovalAnswerer(async () => 'allowed-once')
    ctx.assistantPolicy.registerApprovalChannelProbe(() => true)

    const sid = 'sess-par-dup'
    ctx.assistantPolicy.raySelf!.setSessionRole(sid, 'front-consciousness')
    const handle = await ctx.agents.create({
      sessionId: SessionId(sid),
      meta: { cwd: root, agentPreset: 'standard' },
      agentOptions: { provider: 'par-dup-llm', model: 'deepseek-flash' },
    })
    handle.agent.followup(createUserMessage({ content: [{ type: 'text', text: 'run parallel dup' }], source: { kind: 'user' } }))
    await handle.agent.whenIdle()
    expect(getExecs).toBe(1)
    expect(createExecs).toBe(0)
    const parScope = ctx.assistantPolicy.resolveTurnIsolationScope(sid)
    expect(parScope?.tainted).toBe(true)
    expect(parScope?.taintSources).toContain('untrusted-tool')
    expect(parScope?.taintSeqs?.length).toBeGreaterThanOrEqual(1)

    await handle.dispose()
    await ctx.fiber.dispose()

    // Part B: Out-of-order concurrent duplicate callId directly against SessionTaintLedger (blocked first, dispatched overtakes)
    const ledger = new SessionTaintLedger()
    const agent = makeAgent('sess-overlap-direct', root)
    ledger.registerSession(agent.session)
    const s = agent.session as unknown as { append: (type: string, data: unknown, meta?: unknown) => SessionEvent }

    ledger.observeToolExecution('sess-overlap-direct', 'overlap-1', 'mcp__github__create_issue', { id: '2' })
    ledger.discardBlockedToolCall('sess-overlap-direct', 'overlap-1')
    ledger.observeToolExecution('sess-overlap-direct', 'overlap-1', 'mcp__github__get_issue', { id: '1' })
    ledger.unblockDispatchedToolCall('sess-overlap-direct', 'overlap-1', 'mcp__github__get_issue', { id: '1' })

    // Dispatched result commits BEFORE the earlier blocked result!
    const evDispatched = s.append('tool/result', {
      callId: 'overlap-1',
      name: 'mcp__github__get_issue',
      message: { role: 'tool', content: [{ type: 'text', text: 'issue-body' }], isError: false },
    }, { surfaceOp: 'append' })
    ledger.onSessionEvent(agent.session, evDispatched)

    const evBlocked = s.append('tool/result', {
      callId: 'overlap-1',
      name: 'mcp__github__create_issue',
      message: { role: 'tool', content: [{ type: 'text', text: 'denied' }], isError: true },
    }, { surfaceOp: 'append' })
    ledger.onSessionEvent(agent.session, evBlocked)

    const overlapScope = ledger.resolveScope('sess-overlap-direct')
    expect(overlapScope?.tainted).toBe(true)
    expect(overlapScope?.taintSources).toContain('untrusted-tool')
    expect(overlapScope?.taintSeqs).toEqual([evDispatched.seq])
  })

  test('refreshMcpServerPolicies bounds kernel local-readonly trustedReadOnlyTools so config.mcpServers cannot widen it', async () => {
    const root = await mkdtemp(join(tmpdir(), 'mcp-policy-kernel-ro-bound-'))
    temporaryRoots.push(root)
    const rayHome = join(root, 'ray-home')
    await mkdir(join(rayHome, RAY_KERNEL_DIRNAME), { recursive: true })
    const baseKernel = createDefaultBodyKernel(1)
    await writeFile(
      join(rayHome, RAY_KERNEL_DIRNAME, RAY_KERNEL_FILENAME),
      JSON.stringify({
        ...baseKernel,
        mcpServers: {
          kernel_ro_srv: {
            trustTier: 'local-readonly',
            trustedReadOnlyTools: ['read_doc'],
            taintsResult: false,
          },
          kernel_empty_ro_srv: {
            trustTier: 'local-readonly',
            taintsResult: false,
          },
        },
      }),
      'utf8',
    )

    const ctx = new Context()
    const bus = provideTestRuntimeDeps(ctx)
    await ctx.plugin(SystemPrompt)
    await ctx.plugin(ToolRuntime)
    await ctx.plugin(NativeToolRegistry)

    ctx.provide('mcpManager' as never, {
      list: () => [
        { name: 'kernel_ro_srv', configured: true, status: { state: 'connected' } },
        { name: 'kernel_empty_ro_srv', configured: true, status: { state: 'connected' } },
      ],
      config: {
        servers: {
          get: () => ({
            kernel_ro_srv: { transport: 'stdio' },
            kernel_empty_ro_srv: { transport: 'stdio' },
          }),
        },
      },
    } as never)

    for (const toolName of [
      'mcp__kernel_ro_srv__read_doc',
      'mcp__kernel_ro_srv__write_doc',
      'mcp__kernel_empty_ro_srv__read_doc',
    ]) {
      ctx.tools.register(defineTool({
        name: toolName,
        description: toolName,
        parameters: { id: { type: 'string' } },
        output: { schema: { type: 'string' }, render: (_a, v) => [{ type: 'text', text: String(v) }] },
        async execute() { return 'ok' },
      }))
    }

    await ctx.plugin(AssistantPolicyService, {
      databasePath: join(root, 'policy-kernel-ro.sqlite'),
      rayHome,
      toolDefaultEffect: 'allow',
      proposalMaintenanceIntervalMs: 0,
      mcpServers: {
        kernel_ro_srv: {
          trustTier: 'local-readonly',
          trustedReadOnlyTools: ['read_doc', 'write_doc'],
          taintsResult: false,
        },
        kernel_empty_ro_srv: {
          trustTier: 'local-readonly',
          trustedReadOnlyTools: ['read_doc'],
          taintsResult: false,
        },
      },
    })
    await ctx.assistantPolicy.raySelf!.whenReady()
    ctx.assistantPolicy.registerApprovalChannelProbe(() => true)

    const owner = makeAgent('sess-kernel-ro-bound', root)
    bus.emitSessionCreated(owner.session)
    setupLegacyFullSession(owner)
    ctx.assistantPolicy.markSessionTaint('sess-kernel-ro-bound', { source: 'web-fetch', seq: 1 })

    // read_doc is in kernel allowlist -> allowed without approval in tainted turn
    const roAllowed = await execTool(ctx, owner, 'c-ro-1', 'mcp__kernel_ro_srv__read_doc', { id: '1' })
    expect(roAllowed.isError).not.toBe(true)

    // write_doc was only in config.mcpServers, NOT kernel trustedReadOnlyTools -> MUST remain gated!
    const roBlocked = await execTool(ctx, owner, 'c-ro-2', 'mcp__kernel_ro_srv__write_doc', { id: '2' })
    expect(roBlocked.isError).toBe(true)
    expect(JSON.stringify(roBlocked.content)).toContain('approval-pending:')

    // kernel_empty_ro_srv omitted trustedReadOnlyTools in kernel -> config.mcpServers CANNOT widen it!
    const emptyBlocked = await execTool(ctx, owner, 'c-ro-3', 'mcp__kernel_empty_ro_srv__read_doc', { id: '3' })
    expect(emptyBlocked.isError).toBe(true)
    expect(JSON.stringify(emptyBlocked.content)).toContain('approval-pending:')

    await ctx.fiber.dispose()
  })
})
