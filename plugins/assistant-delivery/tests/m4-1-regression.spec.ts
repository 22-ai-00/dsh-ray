import { Context } from '@deepseek-ai/cordis'
import Loader from '@deepseek-ai/cordis-plugin-loader'
import type { Agent, AgentHandle } from '@deepseek-ai/dsh-agent'
import AgentLoop from '@deepseek-ai/dsh-agent-loop'
import { mountAgentLoopTestDependencies } from '@deepseek-ai/dsh-agent-loop-testkit'
import {
  LlmAdapter,
  ReasoningEffortId,
  createAssistantMessage,
  createUserMessage,
  type GenerateOptions,
  type LlmModelInfo,
  type LlmProviderInfo,
  type LlmResolvedModelInfo,
  type StreamChunk,
} from '@deepseek-ai/dsh-llm'
import {
  SESSION_FORMAT_VERSION,
  SessionId,
} from '@deepseek-ai/dsh-session'
import { createDetachedTestSession } from './helpers/dsh-fixture.ts'
import { AssistantPolicyService } from '@dsh-ray/assistant-policy'
import { existsSync } from 'node:fs'
import { mkdtemp, rm } from 'node:fs/promises'
import { createRequire } from 'node:module'
import { tmpdir } from 'node:os'
import { dirname, join } from 'node:path'
import { DatabaseSync } from 'node:sqlite'
import { pathToFileURL } from 'node:url'
import { afterEach, describe, expect, test, vi } from 'vitest'
import { externalPrincipalId } from '../src/canonical.js'
import { AssistantDeliveryService } from '../src/service.js'
import { DeliverySessionLeases, type SessionLeasePort } from '../src/session-lease-runtime.js'
import { DeliveryStore } from '../src/store.js'
import type { ConversationRef, DeliveryAdapter, ExternalPrincipalKey, InboundEnvelope, OutboundIntent } from '../src/types.js'

const roots: string[] = []
const contexts: Context[] = []

afterEach(async () => {
  await Promise.all(contexts.splice(0).map(ctx => ctx.fiber.restart()))
  await Promise.all(roots.splice(0).map(root => rm(root, { recursive: true, force: true })))
})

const larkOwner: ExternalPrincipalKey = { channel: 'lark', account: 'bot-1', tenant: 't1', user: 'ou_owner' }
const larkConv: ConversationRef = { channel: 'lark', account: 'bot-1', tenant: 't1', kind: 'dm', chat: 'oc_owner' }
const webPrincipal: ExternalPrincipalKey = { channel: 'web', account: 'browser', tenant: 'local', user: 'operator' }
const otherOwner: ExternalPrincipalKey = { channel: 'lark', account: 'bot-1', tenant: 't1', user: 'ou_owner_b' }

class ControllableLlmAdapter extends LlmAdapter {
  readonly requests: GenerateOptions[] = []
  nextStreamGate: (() => Promise<void>) | undefined
  includeReasoning = false
  replyPrefix = 'reply'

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
    let index = 0
    if (this.includeReasoning) {
      yield { type: 'block-start', index, blockType: 'reasoning' }
      yield { type: 'reasoning-delta', index, text: 'hidden-chain-of-thought' }
      yield { type: 'block-end', index, block: { type: 'reasoning', text: 'hidden-chain-of-thought' } }
      index += 1
    }
    yield { type: 'block-start', index, blockType: 'text' }
    yield { type: 'text-delta', index, text }
    yield { type: 'block-end', index, block: { type: 'text', text } }
    yield { type: 'usage', usage: { inputTokens: 8, outputTokens: 4 } }
    yield { type: 'finish', reason: { kind: 'stop' } }
  }
}

async function createRealAgentStack(root: string, options: { includeReasoning?: boolean } = {}) {
  const ctx = new Context()
  contexts.push(ctx)
  ctx.baseUrl = pathToFileURL(`${root}/`).href
  await ctx.plugin(Loader, { baseUrl: import.meta.url })
  await mountAgentLoopTestDependencies(ctx, { systemPrompt: { personaPrefix: '' }, tools: { mode: 'native' } })
  const llm = new ControllableLlmAdapter()
  llm.includeReasoning = options.includeReasoning === true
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
      return { outcome: 'accepted', providerMessageId: `om_sent_${sent.length}` }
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

  return { ctx, llm, service, store, sent, policy: ctx.assistantPolicy }
}

describe('M4.1 regression suite', () => {
  test('mirrors real AgentLoop data.message.content (filtering reasoning) and skips double-mirror when personal-memory precedes delivery', async () => {
    const root = await mkdtemp(join(tmpdir(), 'delivery-m41-mirror-'))
    roots.push(root)
    const { ctx, llm, service, store, sent } = await createRealAgentStack(root, { includeReasoning: true })

    const webAccess = service.bindNativeWebOwner(ctx, {
      principal: webPrincipal,
      workspace: root,
      preset: 'primary',
    })
    const canonSid = SessionId('canon-real-mirror-1')
    const handle = await webAccess.create({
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

    // 1. Real AgentLoop Web turn: emits assistant/message with data.message.content (reasoning + text)
    llm.replyPrefix = 'real-web-reply'
    await webAccess.prompt({
      sessionId: canonSid,
      requestId: 'web-real-1',
      text: 'hello from web',
      content: [{ type: 'text', text: 'hello from web' }],
    }, async () => {
      handle.agent.followup(createUserMessage({
        content: [{ type: 'text', text: 'hello from web' }],
        source: { kind: 'user', rpcId: 'web-real-1' } as never,
      }))
      await handle.agent.whenIdle()
      return { accepted: true }
    }, new AbortController().signal)

    await service.tick()
    expect(sent.map(item => item.text)).toEqual(['real-web-reply-1'])
    expect(sent[0]!.text).not.toContain('hidden-chain-of-thought')
    expect(store.getOutboxByIdempotencyKey(`canonical-reply:${canonSid}:1:${larkBinding.id}`)).toBeDefined()
    if (ctx.sessions.get(canonSid) !== undefined) {
      await ctx.sessions.flush(handle.agent.session)
    }
    await handle.dispose()
    await ctx.sessionPersistence.flush()

    // 2. Context injection (personal-memory) + replace surfaceOp before Lark 'delivery' turn -> MUST NOT double-mirror
    const leases = (service as unknown as { nativeWebRuntime: { leases: DeliverySessionLeases } }).nativeWebRuntime.leases
    const replayAbort = new AbortController()
    const replayLease = leases.open({ kind: 'bound', binding: larkBinding }, replayAbort.signal, { allowConcurrentOwner: true })
    replayLease.dispatch()
    let replayHandle: AgentHandle | undefined
    const replayCtx = ctx.isolate('agents')
    await replayCtx.plugin(async childCtx => {
      replayHandle = await leases.resume(childCtx, { resumeSessionId: canonSid })
    })
    try {
      const sentCountBeforeLark = sent.length
      const session = replayHandle!.agent.session
      const firstUserSeq = session.snapshotEvents().find(e => e.type === 'user/message')!.seq
      const turn2 = 2
      session.append('turn/start', { turn: turn2 })
      session.append('user/message', createUserMessage({
        content: [{ type: 'text', text: 'old compacted copy' }],
        source: { kind: 'user' },
      }), { surfaceOp: { op: 'replace', startSeq: firstUserSeq, endSeq: firstUserSeq }, sourceEventSeqs: [firstUserSeq] })
      session.append('user/message', createUserMessage({
        content: [{ type: 'text', text: 'recalled episodic memory' }],
        source: { kind: 'personal-memory' } as never,
      }), { surfaceOp: 'append' })
      session.append('user/message', createUserMessage({
        content: [{ type: 'text', text: 'hello from lark' }],
        source: { kind: 'delivery', channel: 'lark', account: 'bot-1', eventId: 'evt-lark-2' } as never,
      }), { surfaceOp: 'append' })
      session.append('assistant/message', {
        turn: turn2,
        step: 1,
        message: createAssistantMessage({
          content: [{ type: 'text', text: 'lark-reply-should-not-double-mirror' }],
          source: { provider: 'mock', model: 'delivery-model' },
        }),
        stream: [],
      }, { surfaceOp: 'append' })
      session.append('turn/end', { turn: turn2, reason: { kind: 'completed' } })
      await service.tick()
      expect(sent).toHaveLength(sentCountBeforeLark)
      expect(store.getOutboxByIdempotencyKey(`canonical-reply:${canonSid}:${turn2}:${larkBinding.id}`)).toBeUndefined()

      // 3. Context injection (personal-memory) before Web 'user' turn -> MUST mirror
      const turn3 = 3
      session.append('turn/start', { turn: turn3 })
      session.append('user/message', createUserMessage({
        content: [{ type: 'text', text: 'recalled episodic memory' }],
        source: { kind: 'personal-memory' } as never,
      }), { surfaceOp: 'append' })
      session.append('user/message', createUserMessage({
        content: [{ type: 'text', text: 'second web prompt' }],
        source: { kind: 'user', rpcId: 'web-real-3' } as never,
      }), { surfaceOp: 'append' })
      session.append('assistant/message', {
        turn: turn3,
        step: 1,
        message: createAssistantMessage({
          content: [
            { type: 'reasoning', text: 'secret-reasoning' },
            { type: 'text', text: 'web-reply-after-memory-injection' },
          ],
          source: { provider: 'mock', model: 'delivery-model' },
        }),
        stream: [],
      }, { surfaceOp: 'append' })
      session.append('turn/end', { turn: turn3, reason: { kind: 'completed' } })
      await service.tick()
      expect(sent).toHaveLength(sentCountBeforeLark + 1)
      expect(sent.at(-1)!.text).toBe('web-reply-after-memory-injection')
    } finally {
      await replayHandle?.dispose()
      replayLease.close()
    }
  })

  test('executes /veto latest <reason> concurrently on both Web and Lark while a slow Lark turn is active', async () => {
    const root = await mkdtemp(join(tmpdir(), 'delivery-m41-veto-args-'))
    roots.push(root)
    const { ctx, llm, service, store, policy } = await createRealAgentStack(root)
    const webAccess = service.bindNativeWebOwner(ctx, {
      principal: webPrincipal,
      workspace: root,
      preset: 'primary',
    })

    let releaseSlowLark: (() => void) | undefined
    const slowStarted = new Promise<void>(resolve => {
      llm.nextStreamGate = () => new Promise<void>(done => {
        resolve()
        releaseSlowLark = done
      })
    })

    const slowInbound: InboundEnvelope = {
      channel: 'lark',
      account: 'bot-1',
      eventId: 'evt-slow-lark',
      occurredAt: Date.now(),
      principal: larkOwner,
      conversation: larkConv,
      kind: 'text',
      text: 'slow task',
    }
    await service.acceptInbound(slowInbound)
    const slowTick = service.tick()
    await slowStarted

    const canonical = store.getCanonicalOwnerSession({
      rootOwnerId: store.getPrincipal(larkOwner)!.id,
      workspace: root,
      agentPreset: 'primary',
    })!

    policy.raySelf!.evolveSelfModel({ name: '凌虚', reason: 'evo 1 before concurrent veto' })

    const webVeto = await webAccess.prompt({
      sessionId: SessionId(canonical.canonicalSessionId),
      requestId: 'req-web-veto-args',
      text: '/veto latest bad-edit-from-web',
      content: [{ type: 'text', text: '/veto latest bad-edit-from-web' }],
    }, async () => ({ shouldNotCall: true }), new AbortController().signal)
    expect(webVeto).toEqual({ accepted: true })
    expect(policy.raySelf!.snapshot().selfModel.name).toBe('文鳐')

    const larkVeto: InboundEnvelope = {
      channel: 'lark',
      account: 'bot-1',
      eventId: 'evt-lark-veto-args',
      occurredAt: Date.now(),
      principal: larkOwner,
      conversation: larkConv,
      kind: 'command',
      text: '/veto latest bad-edit-from-lark',
    }
    const larkAccepted = await service.acceptInbound(larkVeto)
    await service.tick()
    const larkVetoInbox = store.getInbox(larkAccepted.inboxId)!
    expect(larkVetoInbox.status).toBe('processed')
    expect(larkVetoInbox.failureCode).not.toBe('session-lease-busy')

    releaseSlowLark?.()
    await slowTick
  })

  test('prevents identical-text delivery messages from hijacking pending Web NativeInputPermits', async () => {
    const root = await mkdtemp(join(tmpdir(), 'delivery-m41-permit-'))
    roots.push(root)
    const ctx = new Context()
    contexts.push(ctx)
    const hooks = new Map<string, (...args: unknown[]) => unknown>()
    const hookCtx = {
      on: (event: string, fn: (...args: unknown[]) => unknown) => {
        hooks.set(event, fn)
        return () => hooks.delete(event)
      },
      inject: () => () => {},
      effect: () => () => {},
    } as unknown as Context

    let leaseState: 'released' | 'dispatched' | 'unknown' = 'released'
    const port: SessionLeasePort = {
      leaseMs: 5_000,
      requiresLease: () => true,
      isActiveOwnerSession: () => true,
      claim: target => {
        leaseState = 'dispatched'
        return {
          kind: 'claimed',
          lease: {
            sessionId: target.kind === 'bound' ? target.binding.sessionId : target.sessionId,
            holderId: 'h1',
            fencingToken: 1,
            leaseUntil: Date.now() + 5_000,
          },
        }
      },
      dispatch: () => true,
      valid: () => leaseState === 'dispatched',
      renew: () => leaseState === 'dispatched',
      finish: (_lease, { quiescent }) => {
        leaseState = quiescent ? 'released' : 'unknown'
        return true
      },
    }
    const leases = new DeliverySessionLeases(hookCtx, port)
    const session = createDetachedTestSession(SessionId('canon-permit-1'), [], {
      version: SESSION_FORMAT_VERSION,
      id: SessionId('canon-permit-1'),
      createdAt: 1,
      cwd: root,
      agentPreset: 'primary',
      isSeeded: false,
    })
    const cancelSpy = vi.fn()
    const agent = {
      id: SessionId('canon-permit-1'),
      session,
      cancel: cancelSpy,
    } as unknown as Agent

    const rootLease = leases.open({ kind: 'bound', binding: { sessionId: 'canon-permit-1' } as never }, new AbortController().signal, { allowConcurrentOwner: true })
    leases.attach(agent)

    const claimedTurns: number[] = []
    const permit = leases.admitNativeInput(agent, {
      requestId: 'web-rpc-1',
      content: [{ type: 'text', text: 'identical-text' }],
      onClaimed: turn => claimedTurns.push(turn),
    })

    const onInserted = hooks.get('agent/inbox/inserted') as (p: { agent: Agent; message: unknown }) => void
    const onClaimed = hooks.get('agent/inbox/claimed') as (p: { agent: Agent; message: unknown; turn: number }) => void

    // Interleaved Lark delivery message with identical text must NOT hijack the Web permit or cancel the lease.
    const larkMsg = createUserMessage({
      content: [{ type: 'text', text: 'identical-text' }],
      source: { kind: 'delivery', channel: 'lark', account: 'bot-1', eventId: 'evt-same' } as never,
    })
    onInserted({ agent, message: larkMsg })
    onClaimed({ agent, message: larkMsg, turn: 1 })
    expect(permit.inserted()).toBe(false)
    expect(cancelSpy).not.toHaveBeenCalled()
    expect(rootLease.signal.aborted).toBe(false)
    expect(leaseState).toBe('dispatched')

    // Now the real Web user message arrives and claims the exact permit cleanly.
    const webMsg = createUserMessage({
      content: [{ type: 'text', text: 'identical-text' }],
      source: { kind: 'user', rpcId: 'web-rpc-1' } as never,
    })
    onInserted({ agent, message: webMsg })
    onClaimed({ agent, message: webMsg, turn: 2 })
    expect(permit.inserted()).toBe(true)
    expect(claimedTurns).toEqual([2])
    expect(cancelSpy).not.toHaveBeenCalled()

    permit.dispose()
    leases.disposed(agent)
    rootLease.close()
    expect(leaseState).toBe('released')
  })

  test('promotes Web-first NativeWebOwner.create to co-holders + sharedHandles and ref-counts concurrent resumes without premature drain', async () => {
    const root = await mkdtemp(join(tmpdir(), 'delivery-m41-web-create-coholder-'))
    roots.push(root)
    const { ctx, service, store } = await createRealAgentStack(root)
    const webAccess = service.bindNativeWebOwner(ctx, {
      principal: webPrincipal,
      workspace: root,
      preset: 'primary',
    })
    const canonSid = SessionId('canon-web-first-1')

    ctx.provide('goals' as never, { get: () => undefined } as never)
    ctx.provide('assistantGoals' as never, { hasPendingExecutionSettlement: () => true } as never)

    // 1. Web creates first (no canonical session existed yet)
    const webHandle1 = await webAccess.create({
      sessionId: canonSid,
      agentOptions: { provider: 'mock', model: 'delivery-model' },
      meta: { cwd: root, agentPreset: 'primary' },
    } as never)
    const canonical = store.getCanonicalOwnerSession({
      rootOwnerId: store.getPrincipal(larkOwner)!.id,
      workspace: root,
      agentPreset: 'primary',
    })!
    expect(canonical.canonicalSessionId).toBe(canonSid)

    // 2. Concurrent Lark co-holder joins on the exact same canonical session without 'busy' or 'already registered'
    const larkBinding = store.createBinding({
      conversation: larkConv,
      principal: larkOwner,
      workspace: root,
      agentPreset: 'primary',
      sessionId: canonSid,
      policyRef: 'owner-dm',
    })
    const leases = (service as unknown as { nativeWebRuntime: { leases: DeliverySessionLeases } }).nativeWebRuntime.leases
    const larkAbort = new AbortController()
    const larkLease = leases.open({ kind: 'bound', binding: larkBinding }, larkAbort.signal, { allowConcurrentOwner: true })
    let larkHandle: AgentHandle | undefined
    const larkCtx = ctx.isolate('agents')
    await larkCtx.plugin(async childCtx => {
      larkHandle = await leases.resume(childCtx, { resumeSessionId: canonSid })
    })
    expect(larkHandle).toBeDefined()
    expect(larkHandle!.agent).toBe(webHandle1.agent)

    // 3. Concurrent second NativeWebOwner.resume attaches a second holder without overwriting #entries
    const webHandle2 = await webAccess.resume({ resumeSessionId: canonSid })
    expect(webHandle2.agent).toBe(webHandle1.agent)

    // Releasing first Web handle keeps second Web handle + Lark co-holder live
    await webHandle1.dispose()
    expect(webAccess.get(canonSid)).toBe(webHandle2.agent)
    larkLease.assertAgent(larkHandle!.agent)

    // Releasing second Web handle (Web idle close) keeps Lark co-holder + underlying Agent live
    await webHandle2.dispose()
    expect(webAccess.get(canonSid)).toBeUndefined()
    larkLease.assertAgent(larkHandle!.agent)
    const midDb = new DatabaseSync(join(root, 'delivery.sqlite'), { readOnly: true })
    try {
      expect(midDb.prepare('SELECT state FROM delivery_session_leases WHERE session_id = ?').get(canonSid))
        .toMatchObject({ state: 'dispatched' })
    } finally { midDb.close() }

    // Releasing final Lark co-holder drains the shared AgentHandle and settles SQLite lease
    await larkHandle!.dispose()
    larkLease.close()
    const endDb = new DatabaseSync(join(root, 'delivery.sqlite'), { readOnly: true })
    try {
      expect(endDb.prepare('SELECT state FROM delivery_session_leases WHERE session_id = ?').get(canonSid))
        .toMatchObject({ state: 'released' })
    } finally { endDb.close() }
  })

  test('clears owner_canonical_sessions on handoffOwner (A -> B -> A) and fences cross-principal /permission without blocking /stop or /new', async () => {
    const root = await mkdtemp(join(tmpdir(), 'delivery-m41-store-fencing-'))
    roots.push(root)
    const dbPath = join(root, 'delivery.sqlite')
    const store = new DeliveryStore({ path: dbPath, codeGenerator: () => 'PAIR1234' })

    // 1. handoffOwner A -> B -> A must not resurrect A's pre-handoff canonicalSessionId
    const ownerA = store.handoffOwner(larkOwner)
    const larkBindingA = store.createBinding({
      conversation: larkConv,
      principal: larkOwner,
      workspace: root,
      agentPreset: 'primary',
      sessionId: 'sid-A-epoch1',
      policyRef: 'owner-dm',
    })
    store.ensureCanonicalOwnerSession({
      rootOwnerId: ownerA.id,
      workspace: root,
      agentPreset: 'primary',
      canonicalSessionId: 'sid-A-epoch1',
      primaryBindingId: larkBindingA.id,
    })
    expect(store.listCanonicalOwnerSessions()).toHaveLength(1)

    store.handoffOwner(otherOwner)
    expect(store.listCanonicalOwnerSessions()).toEqual([])

    const ownerAReturned = store.handoffOwner(larkOwner)
    expect(store.getCanonicalOwnerSession({
      rootOwnerId: ownerAReturned.id,
      workspace: root,
      agentPreset: 'primary',
    })).toBeUndefined()

    // 2. claimInbox cross-principal fencing: streaming Web text does NOT block Lark /stop, /new, or text, but DOES block /permission
    const webIssued = store.issuePairing(webPrincipal, { ttlMs: 10_000, maxAttempts: 3 })
    const webRec = store.confirmPairing({
      challengeId: webIssued.challenge.id,
      principal: webPrincipal,
      code: webIssued.code,
    })
    const linkedWebRec = store.linkPrincipal({
      owner: larkOwner,
      linked: webPrincipal,
      expectedLinkedVersion: webRec.version,
    })
    const canonSid = 'canon-fence-1'
    const larkBind = store.createBinding({
      conversation: larkConv,
      principal: larkOwner,
      workspace: root,
      agentPreset: 'primary',
      sessionId: canonSid,
      policyRef: 'owner-dm',
    })
    const webBind = store.createBinding({
      conversation: { channel: 'web', account: 'browser', tenant: 'local', kind: 'dm', chat: canonSid },
      principal: webPrincipal,
      workspace: root,
      agentPreset: 'primary',
      sessionId: canonSid,
      policyRef: 'owner-dm',
    })
    store.ensureCanonicalOwnerSession({
      rootOwnerId: ownerAReturned.id,
      workspace: root,
      agentPreset: 'primary',
      canonicalSessionId: canonSid,
      primaryBindingId: larkBind.id,
    })

    const webClaimed = store.claimNativeInbox({
      envelope: {
        channel: 'web',
        account: 'browser',
        eventId: 'web-stream-1',
        occurredAt: Date.now(),
        principal: webPrincipal,
        conversation: webBind.conversation,
        kind: 'text',
        text: 'streaming from web',
      },
      binding: webBind,
      ownerLineage: { principalRecordId: linkedWebRec.id, principalVersion: linkedWebRec.version },
      ownerId: 'web-owner-1',
      leaseMs: 10_000,
    })

    const larkStop = store.acceptInbound({
      channel: 'lark', account: 'bot-1', eventId: 'lark-stop-1', occurredAt: Date.now(),
      principal: larkOwner, conversation: larkConv, kind: 'command', text: '/stop',
    }).record
    const larkText = store.acceptInbound({
      channel: 'lark', account: 'bot-1', eventId: 'lark-text-1', occurredAt: Date.now(),
      principal: larkOwner, conversation: larkConv, kind: 'text', text: 'concurrent lark text',
    }).record
    const larkPerm = store.acceptInbound({
      channel: 'lark', account: 'bot-1', eventId: 'lark-perm-1', occurredAt: Date.now(),
      principal: larkOwner, conversation: larkConv, kind: 'command', text: '/permission',
    }).record
    store.queueInbox(larkStop.id, larkBind.id)
    store.queueInbox(larkText.id, larkBind.id)
    store.queueInbox(larkPerm.id, larkBind.id)

    const stopClaims = store.claimInbox({ ownerId: 'lark-worker', leaseMs: 10_000, limit: 10, maxAttempts: 3 })
    expect(stopClaims.map(c => c.record.id)).toEqual([larkStop.id])
    store.finishInbox({ inboxId: larkStop.id, ownerId: 'lark-worker', fencingToken: stopClaims[0]!.fencingToken, outcome: 'processed' })

    // Now larkText is claimed concurrently with streaming Web text, while larkPerm stays fenced behind Web text
    const textClaims = store.claimInbox({ ownerId: 'lark-worker', leaseMs: 10_000, limit: 10, maxAttempts: 3 })
    expect(textClaims.map(c => c.record.id)).toEqual([larkText.id])
    store.finishInbox({ inboxId: larkText.id, ownerId: 'lark-worker', fencingToken: textClaims[0]!.fencingToken, outcome: 'processed' })

    store.finishInbox({ inboxId: webClaimed.record.id, ownerId: 'web-owner-1', fencingToken: webClaimed.fencingToken!, outcome: 'processed' })
    const permClaims = store.claimInbox({ ownerId: 'lark-worker', leaseMs: 10_000, limit: 10, maxAttempts: 3 })
    expect(permClaims.map(c => c.record.id)).toEqual([larkPerm.id])
    store.finishInbox({ inboxId: larkPerm.id, ownerId: 'lark-worker', fencingToken: permClaims[0]!.fencingToken, outcome: 'processed' })

    // Now Web has an active non-/veto command (/permission) -> Lark text MUST stay fenced behind it
    const webPerm = store.claimNativeInbox({
      envelope: {
        channel: 'web',
        account: 'browser',
        eventId: 'web-perm-1',
        occurredAt: Date.now(),
        principal: webPrincipal,
        conversation: webBind.conversation,
        kind: 'command',
        text: '/permission',
      },
      binding: webBind,
      ownerLineage: { principalRecordId: linkedWebRec.id, principalVersion: linkedWebRec.version },
      ownerId: 'web-owner-1',
      leaseMs: 10_000,
    })
    const larkBlockedText = store.acceptInbound({
      channel: 'lark', account: 'bot-1', eventId: 'lark-text-2', occurredAt: Date.now(),
      principal: larkOwner, conversation: larkConv, kind: 'text', text: 'must wait for web permission',
    }).record
    store.queueInbox(larkBlockedText.id, larkBind.id)
    expect(store.claimInbox({ ownerId: 'lark-worker', leaseMs: 10_000, limit: 10, maxAttempts: 3 }).map(c => c.record.id))
      .not.toContain(larkBlockedText.id)

    store.finishInbox({ inboxId: webPerm.record.id, ownerId: 'web-owner-1', fencingToken: webPerm.fencingToken!, outcome: 'processed' })
    expect(store.claimInbox({ ownerId: 'lark-worker', leaseMs: 10_000, limit: 10, maxAttempts: 3 }).map(c => c.record.id))
      .toContain(larkBlockedText.id)

    store.close()
  })

  test('convergeOwnerSessions opens persisted sessions with read access (no session.lock) and aborts/drains in-flight convergence on dispose', async () => {
    // (a) Real dsh-session-persistence-jsonl: convergeOwnerSessions must pass 'read' (never 'readonly'/'write') and never create session.lock
    const rootA = await mkdtemp(join(tmpdir(), 'delivery-m41-converge-read-'))
    roots.push(rootA)
    const stackA = await createRealAgentStack(rootA)
    await stackA.service.acceptInbound({
      channel: 'lark',
      account: 'bot-1',
      eventId: 'evt-converge-read-1',
      occurredAt: Date.now(),
      principal: larkOwner,
      conversation: larkConv,
      kind: 'text',
      text: 'persist one turn before converge',
    })
    await stackA.service.tick()
    await stackA.service.whenIdle()
    await stackA.ctx.sessionPersistence.flush()

    const canonicalA = stackA.store.getCanonicalOwnerSession({
      rootOwnerId: stackA.store.getPrincipal(larkOwner)!.id,
      workspace: rootA,
      agentPreset: 'primary',
    })!
    const listedA = await stackA.ctx.sessionPersistence.list()
    const snapA = listedA.find(s => String(s.header.id) === canonicalA.canonicalSessionId)!
    expect(snapA).toBeDefined()
    const locatedA = (stackA.ctx.sessionPersistence as unknown as {
      locate: (header: unknown) => { path: string } | undefined
    }).locate(snapA.header)!
    const sessionDirA = dirname(locatedA.path)
    const lockPathA = join(sessionDirA, 'session.lock')
    await rm(lockPathA, { force: true })
    expect(existsSync(lockPathA)).toBe(false)

    const openSpyA = vi.spyOn(stackA.ctx.sessionPersistence, 'open')
    const importedIds: string[] = []
    stackA.ctx.provide('personalMemory' as never, {
      importEpisodicSessionEvents: (input: { sessionId: string }) => {
        importedIds.push(input.sessionId)
        return { importedTurns: 1, episodeIds: ['ep-read-1'] }
      },
    } as never)

    await stackA.service.whenIdle()
    await stackA.service.convergeOwnerSessions({ workspace: rootA, agentPreset: 'primary' })
    expect(importedIds).toContain(canonicalA.canonicalSessionId)
    expect(openSpyA).toHaveBeenCalled()
    for (const call of openSpyA.mock.calls) {
      expect(call[1]).toBe('read')
      expect(call[2]).toEqual(expect.objectContaining({ signal: expect.any(AbortSignal) }))
    }
    expect(existsSync(lockPathA)).toBe(false)

    // (b) In-flight convergeOwnerSessions gated in persistence.list: ctx.fiber.dispose() aborts signal and awaits settle
    const rootB = await mkdtemp(join(tmpdir(), 'delivery-m41-converge-drain-'))
    roots.push(rootB)
    const stackB = await createRealAgentStack(rootB)
    await stackB.service.acceptInbound({
      channel: 'lark',
      account: 'bot-1',
      eventId: 'evt-converge-drain-1',
      occurredAt: Date.now(),
      principal: larkOwner,
      conversation: larkConv,
      kind: 'text',
      text: 'persist one turn before gated converge',
    })
    await stackB.service.tick()
    await stackB.service.whenIdle()

    let listEntered!: () => void
    const listEnteredPromise = new Promise<void>(resolve => { listEntered = resolve })
    let releaseList!: () => void
    const listGate = new Promise<void>(resolve => { releaseList = resolve })
    let capturedSignal: AbortSignal | undefined
    const origList = stackB.ctx.sessionPersistence.list.bind(stackB.ctx.sessionPersistence)
    vi.spyOn(stackB.ctx.sessionPersistence, 'list').mockImplementation(async options => {
      capturedSignal = options?.signal
      listEntered()
      await listGate
      return origList(options)
    })
    const openSpyB = vi.spyOn(stackB.ctx.sessionPersistence, 'open')

    stackB.ctx.provide('personalMemory' as never, {
      importEpisodicSessionEvents: () => ({ importedTurns: 1, episodeIds: ['ep-drain-1'] }),
    } as never)
    await listEnteredPromise

    contexts.splice(contexts.indexOf(stackB.ctx), 1)
    let disposed = false
    const disposing = stackB.ctx.fiber.dispose().then(() => { disposed = true })
    await Promise.resolve()
    await new Promise<void>(resolve => setTimeout(resolve, 25))

    expect(capturedSignal?.aborted).toBe(true)
    expect(disposed).toBe(false)

    releaseList()
    await disposing
    expect(disposed).toBe(true)
    expect(openSpyB).not.toHaveBeenCalled()
  })

  test('allows Desktop owner-console canonical owner session to run natively and share live Agent with Lark inbound turns', async () => {
    const root = await mkdtemp(join(tmpdir(), 'delivery-m41-desktop-owner-'))
    roots.push(root)
    const stack = await createRealAgentStack(root)
    await stack.service.acceptInbound({
      channel: 'lark',
      account: 'bot-1',
      eventId: 'evt-desktop-seed-1',
      occurredAt: Date.now(),
      principal: larkOwner,
      conversation: larkConv,
      kind: 'text',
      text: 'seed canonical owner session from lark',
    })
    await stack.service.tick()
    await stack.service.whenIdle()
    await stack.ctx.sessionPersistence.flush()

    const canonical = stack.store.getCanonicalOwnerSession({
      rootOwnerId: stack.store.getPrincipal(larkOwner)!.id,
      workspace: root,
      agentPreset: 'primary',
    })!
    expect(canonical).toBeDefined()

    // Register Desktop ownerConsole service (no assistant-web-owner wrapper).
    stack.ctx.provide('ownerConsole' as never, {
      ownsAssistantSession: (id: string) => id === canonical.canonicalSessionId,
    } as never)

    // Desktop SessionController promotes the canonical session via native agents.resume().
    const desktopHandle = await stack.ctx.agents.resume({
      resumeSessionId: SessionId(canonical.canonicalSessionId),
      agentOptions: { provider: 'mock', model: 'delivery-model' },
    })
    try {
      // 1. Desktop user sends a prompt directly on the promoted Agent — must NOT be cancelled by lease hook.
      const beforeEvents = desktopHandle.agent.session.snapshotEvents().length
      desktopHandle.agent.followup(createUserMessage({
        content: [{ type: 'text', text: 'hello from desktop owner console' }],
        source: { kind: 'user', rpcId: 'desktop-rpc-turn-1' } as never,
      }))
      await desktopHandle.agent.whenIdle()
      const desktopTurnEvents = desktopHandle.agent.session.snapshotEvents().slice(beforeEvents)
      const desktopTurnEnd = desktopTurnEvents.find(ev => ev.type === 'turn/end')
      expect(desktopTurnEnd).toMatchObject({ type: 'turn/end', data: { reason: { kind: 'completed' } } })
      expect(desktopTurnEvents.some(ev => ev.type === 'assistant/message')).toBe(true)

      // 2. While Desktop still holds the live canonical Agent, Lark sends a message —
      // Delivery must adopt the live Agent instead of failing with agent-resume-failed!
      const larkBefore = desktopHandle.agent.session.snapshotEvents().length
      await stack.service.acceptInbound({
        channel: 'lark',
        account: 'bot-1',
        eventId: 'evt-desktop-shared-lark-2',
        occurredAt: Date.now(),
        principal: larkOwner,
        conversation: larkConv,
        kind: 'text',
        text: 'hello from lark while desktop holds canonical agent',
      })
      await stack.service.tick()
      await stack.service.whenIdle()

      const larkInbox = stack.store.listInbox({ limit: 10 }).find(r => r.eventId === 'evt-desktop-shared-lark-2')
      expect(larkInbox?.status).toBe('processed')
      const larkEvents = desktopHandle.agent.session.snapshotEvents().slice(larkBefore)
      expect(larkEvents.some(ev => ev.type === 'user/message')).toBe(true)
      expect(larkEvents.some(ev => ev.type === 'assistant/message')).toBe(true)
      // Desktop's live Agent must remain alive and registered after Lark finishes!
      expect(stack.ctx.agents.get(SessionId(canonical.canonicalSessionId))).toBe(desktopHandle.agent)

      // 3. Desktop can send another message right after Lark completes.
      const desktop2Before = desktopHandle.agent.session.snapshotEvents().length
      desktopHandle.agent.followup(createUserMessage({
        content: [{ type: 'text', text: 'follow up from desktop after lark' }],
        source: { kind: 'user', rpcId: 'desktop-rpc-turn-2' } as never,
      }))
      await desktopHandle.agent.whenIdle()
      const desktop2End = desktopHandle.agent.session.snapshotEvents().slice(desktop2Before).find(ev => ev.type === 'turn/end')
      expect(desktop2End).toMatchObject({ type: 'turn/end', data: { reason: { kind: 'completed' } } })
    } finally {
      await desktopHandle.dispose()
    }
  })

  test('retains NativeWebOwner handle across 1 idle timer tick before evicting on 2nd consecutive idle tick', async () => {
    const root = await mkdtemp(join(tmpdir(), 'delivery-m41-idle-grace-'))
    roots.push(root)
    const { ctx, service } = await createRealAgentStack(root)
    vi.useFakeTimers({ toFake: ['setInterval', 'clearInterval'] })
    try {
      const webAccess = service.bindNativeWebOwner(ctx, {
        principal: webPrincipal,
        workspace: root,
        preset: 'primary',
      })
      const canonSid = SessionId('canon-idle-grace-1')
      const handle = await webAccess.create({
        sessionId: canonSid,
        agentOptions: { provider: 'mock', model: 'delivery-model' },
        meta: { cwd: root, agentPreset: 'primary' },
      } as never)

      // 1st idle tick after create() keeps the handle alive rather than racing an immediate prompt().
      await vi.advanceTimersByTimeAsync(100)
      expect(webAccess.get(canonSid)).toBe(handle.agent)

      const content = [{ type: 'text' as const, text: 'hello within idle grace' }]
      await webAccess.prompt({
        sessionId: canonSid,
        requestId: 'web-idle-grace-1',
        text: content[0]!.text,
        content,
      }, async () => {
        handle.agent.followup(createUserMessage({
          content,
          source: { kind: 'user', rpcId: 'web-idle-grace-1' } as never,
        }))
        await handle.agent.whenIdle()
        return { accepted: true }
      }, new AbortController().signal)

      // 1st idle tick after prompt() retains the session; 2nd consecutive idle tick evicts it.
      await vi.advanceTimersByTimeAsync(100)
      expect(webAccess.get(canonSid)).toBe(handle.agent)

      await vi.advanceTimersByTimeAsync(100)
      await vi.waitFor(() => expect(webAccess.get(canonSid)).toBeUndefined(), { timeout: 2_000 })

      const db = new DatabaseSync(join(root, 'delivery.sqlite'), { readOnly: true })
      try {
        expect(db.prepare('SELECT state FROM delivery_session_leases WHERE session_id = ?').get(canonSid))
          .toMatchObject({ state: 'released' })
      } finally {
        db.close()
      }
    } finally {
      vi.useRealTimers()
    }
  })

  test('/status includes today and cumulative token usage breakdowns while explicitly noting unlimited normal chat', async () => {
    const root = await mkdtemp(join(tmpdir(), 'delivery-m41-status-tokens-'))
    roots.push(root)
    const { ctx, service, store, sent, policy } = await createRealAgentStack(root)
    const raySelf = policy.raySelf!

    await service.acceptInbound({
      channel: 'lark',
      account: 'bot-1',
      eventId: 'evt-status-tokens-seed',
      occurredAt: Date.now(),
      principal: larkOwner,
      conversation: larkConv,
      kind: 'text',
      text: 'seed turn',
    })
    await service.tick()
    await service.whenIdle()
    await service.tick()
    await service.whenIdle()
    await ctx.sessionPersistence.flush()

    const canonical = store.getCanonicalOwnerSession({
      rootOwnerId: store.getPrincipal(larkOwner)!.id,
      workspace: root,
      agentPreset: 'primary',
    })!
    expect(canonical).toBeDefined()
    const canonSid = SessionId(canonical.canonicalSessionId)

    const dayKey = raySelf.energySnapshot().dayKey
    raySelf.consumeOwnerEnergy(12_345, 'owner:test-chat', canonSid)
    const freeRes = raySelf.tryConsumeFreeEnergy(678, 'dreaming:test', canonSid)
    expect(freeRes.ok).toBe(true)

    const afterTurnSnap = raySelf.energySnapshot()
    const afterTurnTotals = raySelf.energyTotals()
    const fmt = (n: number) => Math.max(0, Math.trunc(n)).toLocaleString('en-US')

    const sendsBeforeStatus = sent.length
    await service.acceptInbound({
      channel: 'lark',
      account: 'bot-1',
      eventId: 'evt-status-tokens-cmd',
      occurredAt: Date.now(),
      principal: larkOwner,
      conversation: larkConv,
      kind: 'command',
      text: '/status',
    })
    await service.tick()
    await service.whenIdle()
    await service.tick()
    await service.whenIdle()

    expect(sent.length).toBeGreaterThan(sendsBeforeStatus)
    const statusText = sent.at(-1)!.text
    expect(statusText).toContain('Token 消耗')
    expect(statusText).toContain(
      `当天消耗（${dayKey}）：${fmt(afterTurnSnap.totalTokensUsed)} tokens（对话 ${fmt(afterTurnSnap.ownerTokensUsed)} · 做梦/自主思考 ${fmt(afterTurnSnap.freeTokensUsed)}）`,
    )
    expect(statusText).toContain(
      `累计总消耗：${fmt(afterTurnTotals.totalTokens)} tokens（对话 ${fmt(afterTurnTotals.ownerTokensTotal)} · 做梦/自主思考 ${fmt(afterTurnTotals.freeTokensTotal)}）`,
    )
    expect(statusText).toContain('正常对话不限额')
    expect(statusText).toContain(`${fmt(afterTurnSnap.freeRemainingTokens)} / ${fmt(afterTurnSnap.freeAllowanceTokens)} tokens`)

    // Exceeding dailyTokenCap via owner tokens keeps free lane active and non-windDown
    const overCapOwner = raySelf.consumeOwnerEnergy(2_000_000, 'owner:over-cap', canonSid)
    expect(overCapOwner.windDown).toBe(false)
    expect(overCapOwner.freeAllowanceTokens).toBe(afterTurnSnap.freeAllowanceTokens)
    expect(overCapOwner.freeRemainingTokens).toBe(afterTurnSnap.freeRemainingTokens)

    // Pushing free lane past 85% windDown updates /status and /learning growth while keeping owner chat uncapped
    const freeWindDownRes = raySelf.tryConsumeFreeEnergy(overCapOwner.freeRemainingTokens - 10_000, 'dreaming:winddown', canonSid)
    expect(freeWindDownRes.ok).toBe(true)
    expect(raySelf.energySnapshot().windDown).toBe(true)

    const sendsBeforeWindDownStatus = sent.length
    await service.acceptInbound({
      channel: 'lark',
      account: 'bot-1',
      eventId: 'evt-status-winddown-cmd',
      occurredAt: Date.now(),
      principal: larkOwner,
      conversation: larkConv,
      kind: 'command',
      text: '/status',
    })
    await service.tick()
    await service.whenIdle()
    await service.tick()
    await service.whenIdle()
    expect(sent.length).toBeGreaterThan(sendsBeforeWindDownStatus)
    expect(sent.at(-1)!.text).toContain('正常对话不限额；今日自由精力剩余')
    expect(sent.at(-1)!.text).toContain('自由思考已降噪休眠，正常对话不受影响')

    const sendsBeforeGrowth = sent.length
    await service.acceptInbound({
      channel: 'lark',
      account: 'bot-1',
      eventId: 'evt-learning-growth-cmd',
      occurredAt: Date.now(),
      principal: larkOwner,
      conversation: larkConv,
      kind: 'command',
      text: '/learning growth',
    })
    await service.tick()
    await service.whenIdle()
    await service.tick()
    await service.whenIdle()
    expect(sent.length).toBeGreaterThan(sendsBeforeGrowth)
    const growthText = sent.at(-1)!.text
    expect(growthText).toContain('（不限额）｜自由精力=')
    expect(growthText).toContain('（自由精力已进入休眠降噪 wind-down）')
    expect(growthText).not.toContain('每日上限=')
  })
})
