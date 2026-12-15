import { createInboxStub, MemorySessionDataService } from '@deepseek-ai/dsh-agent-loop-testkit'
import { Context } from '@deepseek-ai/cordis'
import type { Agent } from '@deepseek-ai/dsh-agent'
import { createAssistantMessage, createUserMessage } from '@deepseek-ai/dsh-llm'
import { SessionId, SessionLogOffset, SESSION_FORMAT_VERSION } from '@deepseek-ai/dsh-session'
import SessionProjectionRegistry from '@deepseek-ai/dsh-session-projection'
import { Session } from '@deepseek-ai/dsh-session-store'
import SystemPrompt, { renderContextSections } from '@deepseek-ai/dsh-system-prompt'
import * as NativeToolRegistry from '@deepseek-ai/dsh-tool-registry-native'
import Tools from '@deepseek-ai/dsh-tools'
import { ToolStep } from '@deepseek-ai/dsh-tools/pipeline'
import { AssistantPolicyService } from '@dsh-ray/assistant-policy'
import { AssistantDeliveryService } from '@dsh-ray/assistant-delivery'
import { DatabaseSync } from 'node:sqlite'
import { existsSync, readFileSync } from 'node:fs'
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

function makeSessionAndAgent(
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
    model: { current: () => ({ provider: 'mock', model: 'mock' }), select: () => {} },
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

function appendTurn(session: Session, text: string): void {
  const s = session as unknown as { append(type: string, data: unknown, opts?: unknown): void }
  s.append('turn/start', { turn: 1 })
  s.append('user/message', createUserMessage({
    content: [{ type: 'text', text }],
    source: { kind: 'user' },
  }), { surfaceOp: 'append' })
  s.append('assistant/message', {
    turn: 1,
    step: 1,
    attemptId: `att-${text}`,
    revision: 1,
    message: createAssistantMessage({
      content: [{ type: 'text', text: `reply:${text}` }],
      source: { provider: 'mock', model: 'mock' },
    }),
  }, { surfaceOp: 'append' })
  s.append('turn/end', { turn: 1, reason: { kind: 'completed' } })
}

describe('RayEpisodicRuntime owner isolation', () => {
  test('enforces Delivery active owner when assistantDelivery is mounted and blocks internal/subagent/delegated/reflection sessions', async () => {
    const root = await mkdtemp(join(tmpdir(), 'pm-owner-iso-with-del-'))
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
    ctx.provide('assistantDelivery' as never, {
      ownsSession: (id: string) => id === 'owner-main',
      isOwnerSessionAgent: (a: { session?: { id?: unknown } }) => String(a?.session?.id ?? '') === 'owner-main',
      hasNonOwnerOrRevokedBinding: (id: string) => id === 'linked-side' || id === 'revoked-old',
      workerTicketsRuntime: () => ({ ownsWorkerSession: (id: string) => id === 'ray_worker_1' }),
    } as never)

    await ctx.plugin(AssistantPolicyService, {
      databasePath: join(root, 'policy.sqlite'),
      rayHome,
      proposalMaintenanceIntervalMs: 0,
    })
    await ctx.assistantPolicy.raySelf!.whenReady()
    ctx.assistantPolicy.raySelf!.setSessionRole('reflection-1', 'reflection')

    await ctx.plugin(PersonalMemoryService, {
      databasePath: join(root, 'memory.sqlite'),
      approvalMode: 'delivery-or-headless',
    })

    const pm = ctx.personalMemory
    const ep = pm.episodicRuntime()!
    const owner = makeSessionAndAgent('owner-main', workspace)
    appendTurn(owner.session, 'OWNER_EPISODE_SECRET_XYZ')
    expect(ep.captureSessionTurns(owner.session).length).toBeGreaterThan(0)

    const worker = makeSessionAndAgent('ray_worker_1', workspace)
    expect(ep.isSessionEligible(worker.agent)).toBe(true)

    // Persisted root owner session carries delegationDepth: 0 and remains eligible; worker-free and subagent with depth 0 are blocked
    const persistedOwner = makeSessionAndAgent('owner-main', workspace, { delegationDepth: 0 })
    expect(ep.isSessionEligible(persistedOwner.agent)).toBe(true)
    ctx.assistantPolicy.raySelf!.setSessionRole('ray_worker_free_1', 'worker-free')

    const blockedCases = [
      makeSessionAndAgent('linked-side', workspace),
      makeSessionAndAgent('revoked-old', workspace),
      makeSessionAndAgent('sub-1', workspace, { origin: 'subagent' }),
      makeSessionAndAgent('sub-depth0', workspace, { origin: 'subagent', delegationDepth: 0 }),
      makeSessionAndAgent('del-1', workspace, { delegationDepth: 1 }),
      makeSessionAndAgent('ray_worker_free_1', workspace, { delegationDepth: 0 }),
      makeSessionAndAgent('memory-extract-1', workspace),
      makeSessionAndAgent('memory-review-1', workspace),
      makeSessionAndAgent(' Memory-Extract-1 ', workspace),
      makeSessionAndAgent('MEMORY-REVIEW-1', workspace),
      makeSessionAndAgent('reflection-1', workspace),
    ]

    for (const blocked of blockedCases) {
      expect(ep.isSessionEligible(blocked.agent)).toBe(false)
      expect(pm.isRayEpisodicAuthorized(blocked.agent)).toBe(false)
      expect(() => pm.episodicRecall(blocked.agent, { query: 'OWNER_EPISODE_SECRET_XYZ' })).toThrow()
      appendTurn(blocked.session, `LEAK_${String(blocked.session.id)}`)
      expect(ep.captureSessionTurns(blocked.session)).toEqual([])

      const assembled = await ctx.systemPrompt.assemble({ scope: { id: blocked.session.id, session: blocked.session } as never })
      expect(renderContextSections(assembled).map(s => s.text).join('\n')).not.toContain('OWNER_EPISODE_SECRET_XYZ')

      const blockedToolStep = ToolStep.capture(ctx.tools, blocked.agent)
      expect(blockedToolStep.declarations.some(tool => tool.name === 'episode_recall')).toBe(false)
    }

    const ownerToolStep = ToolStep.capture(ctx.tools, owner.agent)
    expect(ownerToolStep.declarations.some(tool => tool.name === 'episode_recall')).toBe(true)

    const turnsContent = existsSync(ep.turnsFilePath) ? readFileSync(ep.turnsFilePath, 'utf8') : ''
    expect(turnsContent).toContain('OWNER_EPISODE_SECRET_XYZ')
    for (const blocked of blockedCases) {
      expect(turnsContent).not.toContain(`LEAK_${String(blocked.session.id)}`)
    }
  })

  test('preserves standalone headless mode without assistantDelivery while still blocking subagent, delegationDepth, internal, and reflection sessions', async () => {
    const root = await mkdtemp(join(tmpdir(), 'pm-owner-iso-standalone-'))
    roots.push(root)
    const rayHome = join(root, 'ray-home')
    const workspace = join(root, 'ws')
    const ctx = new Context()
    contexts.push(ctx)

    await ctx.plugin(MemorySessionDataService)
    await ctx.plugin(SessionProjectionRegistry)
    await ctx.plugin(SystemPrompt)
    await ctx.plugin(AssistantPolicyService, {
      databasePath: join(root, 'policy.sqlite'),
      rayHome,
      proposalMaintenanceIntervalMs: 0,
    })
    await ctx.assistantPolicy.raySelf!.whenReady()
    ctx.assistantPolicy.raySelf!.setSessionRole('reflection-standalone', 'reflection')

    await ctx.plugin(PersonalMemoryService, {
      databasePath: join(root, 'memory.sqlite'),
      approvalMode: 'delivery-or-headless',
    })

    const pm = ctx.personalMemory
    const ep = pm.episodicRuntime()!
    const headlessOwner = makeSessionAndAgent('headless-owner', workspace)
    expect(ep.isSessionEligible(headlessOwner.agent)).toBe(true)
    expect(pm.isRayEpisodicAuthorized(headlessOwner.agent)).toBe(true)

    for (const id of ['memory-extract-s', 'memory-review-s', ' Memory-Extract-1 ', 'MEMORY-REVIEW-1', 'reflection-standalone']) {
      const blocked = makeSessionAndAgent(id, workspace)
      expect(ep.isSessionEligible(blocked.agent)).toBe(false)
      expect(pm.isRayEpisodicAuthorized(blocked.agent)).toBe(false)
    }
    expect(ep.isSessionEligible(makeSessionAndAgent('sub', workspace, { origin: 'subagent' }).agent)).toBe(false)
    expect(ep.isSessionEligible(makeSessionAndAgent('del', workspace, { delegationDepth: 1 }).agent)).toBe(false)
  })

  test('enforces ownerConsole and explicit raySelf session roles when assistantDelivery is absent', async () => {
    const root = await mkdtemp(join(tmpdir(), 'pm-owner-iso-no-del-auth-'))
    roots.push(root)
    const rayHome = join(root, 'ray-home')
    const workspace = join(root, 'ws')

    // Case A: ownerConsole mounted without assistantDelivery -> blocks unauth-session-1, allows registered session
    const ctxOc = new Context()
    contexts.push(ctxOc)
    ctxOc.provide('ownerConsole' as never, {
      ownsAssistantSession: (id: string) => id === 'desktop-registered',
    } as never)
    await ctxOc.plugin(AssistantPolicyService, {
      databasePath: join(root, 'policy-oc.sqlite'),
      rayHome: join(rayHome, 'oc'),
      proposalMaintenanceIntervalMs: 0,
    })
    await ctxOc.assistantPolicy.raySelf!.whenReady()
    await ctxOc.plugin(PersonalMemoryService, {
      databasePath: join(root, 'memory-oc.sqlite'),
      approvalMode: 'delivery-or-headless',
    })
    const epOc = ctxOc.personalMemory.episodicRuntime()!
    expect(epOc.isSessionEligible(makeSessionAndAgent('desktop-registered', workspace).agent)).toBe(true)
    expect(epOc.isSessionEligible(makeSessionAndAgent('unauth-session-1', workspace).agent)).toBe(false)
    expect(epOc.isSessionEligible(makeSessionAndAgent(' Memory-Extract-1 ', workspace).agent)).toBe(false)
    expect(epOc.isSessionEligible(makeSessionAndAgent('MEMORY-REVIEW-1', workspace).agent)).toBe(false)

    // Case B: ownerConsole and assistantDelivery absent, but raySelf.setSessionRole('owner-explicit', 'front-consciousness') called -> blocks unauth-session-1
    const ctxExplicit = new Context()
    contexts.push(ctxExplicit)
    await ctxExplicit.plugin(AssistantPolicyService, {
      databasePath: join(root, 'policy-exp.sqlite'),
      rayHome: join(rayHome, 'exp'),
      proposalMaintenanceIntervalMs: 0,
    })
    await ctxExplicit.assistantPolicy.raySelf!.whenReady()
    ctxExplicit.assistantPolicy.raySelf!.setSessionRole('owner-explicit', 'front-consciousness')
    await ctxExplicit.plugin(PersonalMemoryService, {
      databasePath: join(root, 'memory-exp.sqlite'),
      approvalMode: 'delivery-or-headless',
    })
    const epExplicit = ctxExplicit.personalMemory.episodicRuntime()!
    expect(epExplicit.isSessionEligible(makeSessionAndAgent('owner-explicit', workspace).agent)).toBe(true)
    expect(epExplicit.isSessionEligible(makeSessionAndAgent('unauth-session-1', workspace).agent)).toBe(false)
    expect(epExplicit.isSessionEligible(makeSessionAndAgent(' Memory-Extract-1 ', workspace).agent)).toBe(false)
    expect(epExplicit.isSessionEligible(makeSessionAndAgent('MEMORY-REVIEW-1', workspace).agent)).toBe(false)
  })

  test('importSessionEvents imports legacy turns idempotently into turns.jsonl while blocking worker/subagent/reflection/internal sessions', async () => {
    const root = await mkdtemp(join(tmpdir(), 'pm-import-hist-'))
    roots.push(root)
    const rayHome = join(root, 'ray-home')
    const workspace = join(root, 'ws')
    const ctx = new Context()
    contexts.push(ctx)

    await ctx.plugin(AssistantPolicyService, {
      databasePath: join(root, 'policy.sqlite'),
      rayHome,
      proposalMaintenanceIntervalMs: 0,
    })
    await ctx.assistantPolicy.raySelf!.whenReady()
    ctx.assistantPolicy.raySelf!.setSessionRole('reflection-hist-1', 'reflection')

    await ctx.plugin(PersonalMemoryService, {
      databasePath: join(root, 'memory.sqlite'),
      approvalMode: 'delivery-or-headless',
    })

    const pm = ctx.personalMemory
    const sampleEvents = makeSessionAndAgent('hist-web-1', workspace).session
    appendTurn(sampleEvents, 'HISTORICAL_IMPORT_CANARY_1')
    const rawEvents = sampleEvents.snapshotEvents()

    // Rejected non-owner/internal sessions produce 0 imported turns
    ctx.assistantPolicy.raySelf!.setSessionRole('worker-free-hist', 'worker-free')
    expect(pm.importEpisodicSessionEvents({ sessionId: 'ray_worker_99', channel: 'worker', events: rawEvents }).importedTurns).toBe(0)
    expect(pm.importEpisodicSessionEvents({ sessionId: 'worker-free-hist', channel: 'worker', events: rawEvents, delegationDepth: 0 }).importedTurns).toBe(0)
    expect(pm.importEpisodicSessionEvents({ sessionId: 'memory-extract-hist', channel: 'web', events: rawEvents }).importedTurns).toBe(0)
    expect(pm.importEpisodicSessionEvents({ sessionId: 'reflection-hist-1', channel: 'web', events: rawEvents }).importedTurns).toBe(0)
    expect(pm.importEpisodicSessionEvents({ sessionId: 'subagent-hist', channel: 'web', events: rawEvents, origin: 'subagent', delegationDepth: 0 }).importedTurns).toBe(0)
    expect(pm.importEpisodicSessionEvents({ sessionId: 'deleg-hist', channel: 'web', events: rawEvents, delegationDepth: 1 }).importedTurns).toBe(0)

    // Eligible owner session with persisted delegationDepth: 0 imports once and replays idempotently
    const first = pm.importEpisodicSessionEvents({ sessionId: 'hist-web-1', channel: 'web', events: rawEvents, delegationDepth: 0 })
    expect(first.importedTurns).toBe(2)
    const second = pm.importEpisodicSessionEvents({ sessionId: 'hist-web-1', channel: 'web', events: rawEvents })
    expect(second.importedTurns).toBe(0)

    const turnsPath = join(rayHome, 'life-stream', 'turns.jsonl')
    expect(existsSync(turnsPath)).toBe(true)
    const turns = readFileSync(turnsPath, 'utf8').trim().split('\n').filter(Boolean)
    expect(turns.filter(line => line.includes('HISTORICAL_IMPORT_CANARY_1'))).toHaveLength(2)
  })

  test('BUG-4-POST-RESTART-EPISODIC-LEAK: blocks handed_back and completed lane: free workers after restart and even when sessionRoles is unhydrated', async () => {
    const root = await mkdtemp(join(tmpdir(), 'pm-bug4-post-restart-'))
    roots.push(root)
    const rayHome = join(root, 'ray-home')
    const workspace = join(root, 'ws')

    // Case A: Direct ticket lane lookup blocks lane: 'free' worker even when raySelf.sessionRoles is unhydrated
    const ctxDirect = new Context()
    contexts.push(ctxDirect)
    await ctxDirect.plugin(MemorySessionDataService)
    await ctxDirect.plugin(SessionProjectionRegistry)
    await ctxDirect.plugin(SystemPrompt)
    await ctxDirect.plugin(Tools)
    await ctxDirect.plugin(NativeToolRegistry)
    ctxDirect.provide('assistantDelivery' as never, {
      ownsSession: (id: string) => id === 'owner-main',
      isOwnerSessionAgent: (a: { session?: { id?: unknown } }) => String(a?.session?.id ?? '') === 'owner-main',
      hasNonOwnerOrRevokedBinding: () => false,
      workerTicketsRuntime: () => ({
        ownsWorkerSession: (id: string) => id === 'ray_worker_free_unhydrated' || id === 'ray_worker_owner_unhydrated',
        getTicketBySession: (id: string) => (
          id === 'ray_worker_free_unhydrated'
            ? { lane: 'free' }
            : id === 'ray_worker_owner_unhydrated'
              ? { lane: 'owner' }
              : undefined
        ),
      }),
    } as never)
    await ctxDirect.plugin(AssistantPolicyService, {
      databasePath: join(root, 'policy-direct.sqlite'),
      rayHome: join(rayHome, 'direct'),
      proposalMaintenanceIntervalMs: 0,
    })
    await ctxDirect.assistantPolicy.raySelf!.whenReady()
    await ctxDirect.plugin(PersonalMemoryService, {
      databasePath: join(root, 'memory-direct.sqlite'),
      approvalMode: 'delivery-or-headless',
    })
    const pmDirect = ctxDirect.personalMemory
    const epDirect = pmDirect.episodicRuntime()!
    const freeUnhydrated = makeSessionAndAgent('ray_worker_free_unhydrated', workspace, { delegationDepth: 0 })
    const ownerUnhydrated = makeSessionAndAgent('ray_worker_owner_unhydrated', workspace, { delegationDepth: 0 })
    expect(epDirect.isSessionEligible(freeUnhydrated.agent)).toBe(false)
    expect(pmDirect.isRayEpisodicAuthorized(freeUnhydrated.agent)).toBe(false)
    expect(ctxDirect.assistantPolicy.raySelf!.isRayOwnedSession(freeUnhydrated.agent)).toBe(false)
    appendTurn(freeUnhydrated.session, 'FREE_UNHYDRATED_LEAK_CANARY')
    expect(epDirect.captureSessionTurns(freeUnhydrated.session)).toEqual([])
    expect(pmDirect.importEpisodicSessionEvents({
      sessionId: 'ray_worker_free_unhydrated',
      channel: 'worker',
      events: freeUnhydrated.session.snapshotEvents(),
      delegationDepth: 0,
    }).importedTurns).toBe(0)
    expect(epDirect.isSessionEligible(ownerUnhydrated.agent)).toBe(true)

    // Case B: Real AssistantPolicyService + AssistantDeliveryService + PersonalMemoryService across cold restart
    const restartRayHome = join(root, 'restart-ray-home')
    const ctx1 = new Context()
    contexts.push(ctx1)
    await ctx1.plugin(AssistantPolicyService, {
      databasePath: join(root, 'policy-restart.sqlite'),
      rayHome: restartRayHome,
      proposalMaintenanceIntervalMs: 0,
    })
    await ctx1.assistantPolicy.raySelf!.whenReady()
    await ctx1.plugin(AssistantDeliveryService, {
      databasePath: join(root, 'delivery-restart.sqlite'),
      spoolPath: join(root, 'spool-restart'),
      defaultWorkspace: workspace,
      schedulerEnabled: false,
    })
    await ctx1.plugin(PersonalMemoryService, {
      databasePath: join(root, 'memory-restart.sqlite'),
      approvalMode: 'delivery-or-headless',
    })
    // Seed persisted handed_back and completed lane='free' tickets in tickets.sqlite (as created before Host restart)
    const ticketsDbPath = ctx1.assistantDelivery.workerTicketsRuntime()!.databasePath
    const ticketsDb = new DatabaseSync(ticketsDbPath)
    try {
      const insertStmt = ticketsDb.prepare(`
        INSERT INTO ray_tickets (
          ticket_id, session_id, title, objective, scope_summary, status, lane,
          handback_count, revision, principal_id, workspace, agent_preset, provider, model,
          used_tokens, created_at, updated_at
        ) VALUES (?, ?, ?, ?, ?, ?, 'free', ?, 1, 'owner:1', ?, 'standard', 'mock', 'delivery-model', 10, 1000, 1000)
      `)
      insertStmt.run('tkt_free_hb', 'ray_worker_free_hb_1', 'Free HB', 'obj', 'scope', 'handed_back', 1, workspace)
      insertStmt.run('tkt_free_done', 'ray_worker_free_done_1', 'Free Done', 'obj', 'scope', 'completed', 0, workspace)
    } finally {
      ticketsDb.close()
    }
    await ctx1.fiber.dispose()
    contexts.splice(contexts.indexOf(ctx1), 1)

    // Boot fresh Context WITHOUT attachRuntime (no agents/sessions/llm) or followupTicket
    const ctx2 = new Context()
    contexts.push(ctx2)
    await ctx2.plugin(MemorySessionDataService)
    await ctx2.plugin(SessionProjectionRegistry)
    await ctx2.plugin(SystemPrompt)
    await ctx2.plugin(Tools)
    await ctx2.plugin(NativeToolRegistry)
    await ctx2.plugin(AssistantPolicyService, {
      databasePath: join(root, 'policy-restart.sqlite'),
      rayHome: restartRayHome,
      proposalMaintenanceIntervalMs: 0,
    })
    await ctx2.assistantPolicy.raySelf!.whenReady()
    await ctx2.plugin(AssistantDeliveryService, {
      databasePath: join(root, 'delivery-restart.sqlite'),
      spoolPath: join(root, 'spool-restart'),
      defaultWorkspace: workspace,
      schedulerEnabled: false,
    })
    await ctx2.plugin(PersonalMemoryService, {
      databasePath: join(root, 'memory-restart.sqlite'),
      approvalMode: 'delivery-or-headless',
    })

    const pm2 = ctx2.personalMemory
    const ep2 = pm2.episodicRuntime()!
    expect(ctx2.assistantPolicy.raySelf!.getSessionRole('ray_worker_free_hb_1')).toBe('worker-free')
    expect(ctx2.assistantPolicy.raySelf!.getSessionRole('ray_worker_free_done_1')).toBe('worker-free')

    for (const sid of ['ray_worker_free_hb_1', 'ray_worker_free_done_1']) {
      const resumedLike = makeSessionAndAgent(sid, workspace, { delegationDepth: 0 })
      expect(ep2.isSessionEligible(resumedLike.agent)).toBe(false)
      expect(pm2.isRayEpisodicAuthorized(resumedLike.agent)).toBe(false)
      expect(ctx2.assistantPolicy.raySelf!.isRayOwnedSession(resumedLike.agent)).toBe(false)
      expect(ctx2.assistantDelivery.ownsWorkerSessionAgent(resumedLike.agent)).toBe(true)
      appendTurn(resumedLike.session, `POST_RESTART_LEAK_${sid}`)
      expect(ep2.captureSessionTurns(resumedLike.session)).toEqual([])
      expect(pm2.importEpisodicSessionEvents({
        sessionId: sid,
        channel: 'worker',
        events: resumedLike.session.snapshotEvents(),
        delegationDepth: 0,
      }).importedTurns).toBe(0)
      const assembled = await ctx2.systemPrompt.assemble({ scope: { id: resumedLike.session.id, session: resumedLike.session } as never })
      expect(renderContextSections(assembled).map(s => s.text).join('\n')).not.toContain('ray:episodic-recall')
      const probeMsg = createUserMessage({
        content: [{ type: 'text', text: `POST_RESTART_LEAK_${sid}` }],
        source: { kind: 'user' },
      })
      const preStepRes = await (ctx2.waterfall as (ev: string, p: unknown, fn: () => unknown) => Promise<{
        messages: Array<{ source?: { kind?: string } }>
      }>)(
        'agent/pre-step',
        {
          agent: resumedLike.agent,
          messages: [probeMsg],
          turn: 1,
          step: 1,
          signal: new AbortController().signal,
          modelSelection: { provider: 'mock', model: 'ray-fast' },
        },
        () => ({ kind: 'enter', messages: [probeMsg] }),
      )
      expect(preStepRes.messages.some(m => m.source?.kind === 'ray-episodic')).toBe(false)
    }
    const postRestartTurns = existsSync(ep2.turnsFilePath) ? readFileSync(ep2.turnsFilePath, 'utf8') : ''
    expect(postRestartTurns).not.toContain('POST_RESTART_LEAK_')
    const epDb = new DatabaseSync(ep2.databasePath, { readOnly: true })
    try {
      const countRow = epDb.prepare('SELECT COUNT(*) AS c FROM ray_episode_turns').get() as { c: number }
      expect(countRow.c).toBe(0)
    } finally {
      epDb.close()
    }
  })

  test('captureSessionTurns and importSessionEvents filter out time-context, skill-catalog, model-selection, and compact-checkpoint while preserving user and delivery turns', async () => {
    const root = await mkdtemp(join(tmpdir(), 'pm-synthetic-filter-'))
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

    const ep = ctx.personalMemory.episodicRuntime()!
    const live = makeSessionAndAgent('owner-main', workspace)
    const s = live.session as unknown as { append(type: string, data: unknown, opts?: unknown): void }
    s.append('turn/start', { turn: 1 })
    s.append('user/message', createUserMessage({
      content: [{ type: 'text', text: 'LIVE_DELIVERY_TURN_ONLY' }],
      source: { kind: 'delivery', channel: 'lark', account: 'primary', eventId: 'evt-1', trust: 'untrusted' } as never,
    }), { surfaceOp: 'append' })
    s.append('user/message', createUserMessage({
      content: [{ type: 'text', text: 'Time sampled while preparing turn 1, step 1: 2026-12-02T01:21:27+00:00[UTC]' }],
      source: { kind: 'time-context', form: 'snapshot', sections: [] } as never,
    }), { surfaceOp: 'append' })
    s.append('user/message', createUserMessage({
      content: [{ type: 'text', text: '<system-reminder>\nA skill is a reusable set of task-specific instructions\n</system-reminder>' }],
      source: { kind: 'skill-catalog', form: 'catalog', entries: [] } as never,
    }), { surfaceOp: 'append' })
    s.append('user/message', createUserMessage({
      content: [{ type: 'text', text: '[model changed: assistant turns above this point were generated by a; the session continues with b]' }],
      source: { kind: 'model-selection', form: 'notice', summary: 'a -> b' } as never,
    }), { surfaceOp: 'append' })
    s.append('user/message', createUserMessage({
      content: [{ type: 'text', text: 'This is an automatically generated checkpoint condensing an earlier span\n\n<compacted-summary>x</compacted-summary>' }],
      source: { kind: 'compact-checkpoint', compactionId: 'c-1' } as never,
    }), { surfaceOp: { op: 'replace', startSeq: 2, endSeq: 3 }, sourceEventSeqs: [2, 3] })
    s.append('assistant/message', {
      turn: 1,
      step: 1,
      attemptId: 'att-live-1',
      revision: 1,
      message: createAssistantMessage({
        content: [{ type: 'text', text: 'LIVE_ASSISTANT_REPLY' }],
        source: { provider: 'mock', model: 'mock' },
      }),
    }, { surfaceOp: 'append' })
    s.append('turn/end', { turn: 1, reason: { kind: 'completed' } })

    expect(ep.captureSessionTurns(live.session).length).toBe(1)

    const imported = ep.importSessionEvents({
      sessionId: 'owner-import',
      channel: 'web',
      events: [
        { seq: 1, type: 'turn/start', time: 100, data: { turn: 1 } } as never,
        {
          seq: 2,
          type: 'user/message',
          time: 101,
          surfaceOp: 'append',
          data: createUserMessage({ content: [{ type: 'text', text: 'IMPORT_REAL_USER_TURN' }], source: { kind: 'user' } }),
        } as never,
        {
          seq: 3,
          type: 'user/message',
          time: 102,
          surfaceOp: 'append',
          data: createUserMessage({
            content: [{ type: 'text', text: 'Time sampled while preparing turn 1, step 1: 2026-12-02T01:21:27+00:00[UTC]' }],
            source: { kind: 'time-context', form: 'snapshot', sections: [] } as never,
          }),
        } as never,
        {
          seq: 4,
          type: 'user/message',
          time: 103,
          surfaceOp: 'append',
          data: createUserMessage({
            content: [{ type: 'text', text: '<system-reminder>skill catalog</system-reminder>' }],
            source: { kind: 'skill-catalog', form: 'catalog', entries: [] } as never,
          }),
        } as never,
        {
          seq: 5,
          type: 'user/message',
          time: 104,
          surfaceOp: { op: 'replace', startSeq: 2, endSeq: 4 },
          data: createUserMessage({
            content: [{ type: 'text', text: 'This is an automatically generated checkpoint condensing an earlier span' }],
            source: { kind: 'compact-checkpoint', compactionId: 'c-2' } as never,
          }),
        } as never,
      ],
    })
    expect(imported.importedTurns).toBe(1)

    const turnsText = readFileSync(ep.turnsFilePath, 'utf8')
    expect(turnsText).toContain('LIVE_DELIVERY_TURN_ONLY')
    expect(turnsText).toContain('LIVE_ASSISTANT_REPLY')
    expect(turnsText).toContain('IMPORT_REAL_USER_TURN')
    expect(turnsText).not.toContain('Time sampled while preparing turn')
    expect(turnsText).not.toContain('reusable set of task-specific instructions')
    expect(turnsText).not.toContain('[model changed:')
    expect(turnsText).not.toContain('automatically generated checkpoint')
  })
})
