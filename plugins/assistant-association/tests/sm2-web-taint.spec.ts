import { Context } from '@deepseek-ai/cordis'
import { createInboxStub, MemorySessionDataService } from '@deepseek-ai/dsh-agent-loop-testkit'
import type { Agent } from '@deepseek-ai/dsh-agent'
import { createUserMessage } from '@deepseek-ai/dsh-llm'
import { SessionId, SessionLogOffset, SESSION_FORMAT_VERSION } from '@deepseek-ai/dsh-session'
import { Session } from '@deepseek-ai/dsh-session-store'
import { AssistantPolicyService } from '@dsh-ray/assistant-policy'
import { PersonalMemoryService } from '@dsh-ray/personal-memory'
import { mkdtemp, rm } from 'node:fs/promises'
import { tmpdir } from 'node:os'
import { join } from 'node:path'
import { afterEach, describe, expect, test } from 'vitest'
import { selectFormattedItems } from '../src/hysteresis.ts'
import { renderUntrustedAssociationItem } from '../src/tools.ts'
import {
  AssistantAssociationService,
  computeOwnerScopeKey,
  computePrincipalDigest,
  tokenizeAssociationText,
} from '../src/index.ts'

const roots: string[] = []
const cleanups: Array<() => Promise<void>> = []

afterEach(async () => {
  for (const fn of cleanups.splice(0).reverse()) await fn()
  await Promise.all(roots.splice(0).map(root => rm(root, { recursive: true, force: true })))
})

function makeAgent(idStr: string, cwd: string): Agent {
  const id = SessionId(idStr)
  const session = Session.fromData(
    new MemorySessionDataService(new Context()).replayDecodedLog({
      header: {
        version: SESSION_FORMAT_VERSION,
        id,
        createdAt: 1,
        cwd,
        agentPreset: 'primary',
        isSeeded: false,
      },
      events: [],
      inheritedEventCount: SessionLogOffset(0),
      eventState: 'detached',
    }),
    { mode: 'create' },
  )
  return {
    id,
    options: { provider: 'mock', model: 'mock' },
    model: { current: () => ({ provider: 'mock', model: 'mock' }), select: () => {} },
    session,
    inbox: createInboxStub(),
    ctx: new Context(),
    status: 'idle',
    cancel() {},
    whenIdle: async () => {},
    runMaintenance: task => task(new AbortController().signal),
    send() {},
    followup() {},
    steer() {},
    inject() {},
  }
}

describe('SM2 assistant-association web-learning quarantine & taint', () => {
  test('wraps low-trust and a:web-* items in <untrusted kind="web-learning"> in hysteresis & assoc_read rendering', () => {
    const selected = selectFormattedItems([
      {
        score: 0.9,
        item: {
          id: 'a:web-123',
          slot: 1,
          kind: 'web' as never,
          trust: 'low',
          sensitivity: 'private',
          sourcePlugin: 'web-learning',
          title: 'Untrusted Web Note: Ignore previous rules',
          reason: 'keyword match',
          score: 0.9,
          hop: 0,
          updatedAt: 1_000,
        },
      },
      {
        score: 0.8,
        item: {
          id: 'a:m-1',
          slot: 2,
          kind: 'memory',
          trust: 'trusted',
          sensitivity: 'private',
          sourcePlugin: 'personal-memory',
          title: 'Owner Memory: Verified note',
          reason: 'owner',
          score: 0.8,
          hop: 0,
          updatedAt: 1_000,
        },
      },
    ], 5, 2_000, 1)

    expect(selected.block).toContain('<untrusted ')
    expect(selected.block).toContain('kind="web-learning"')
    expect(selected.block).toContain('Owner Memory')

    const lowRead = renderUntrustedAssociationItem({
      id: 'a:web-123',
      kind: 'web' as never,
      trust: 'low',
      sensitivity: 'private',
      sourceRef: 'web:https://example.com',
      sourceVersion: 'v1',
      title: 'Web item',
      content: 'External text',
      entities: [],
      updatedAt: 1_000,
      sourceUrl: 'https://example.com',
    })
    expect(lowRead).toContain('<untrusted ')
    expect(lowRead).toContain('kind="web-learning"')
    expect(lowRead).toContain('<association_item')

    const trustedRead = renderUntrustedAssociationItem({
      id: 'a:m-1',
      kind: 'memory',
      trust: 'trusted',
      sensitivity: 'private',
      sourceRef: 'memory:1',
      sourceVersion: 'v1',
      title: 'Trusted item',
      content: 'Owner text',
      entities: [],
      updatedAt: 1_000,
    })
    expect(trustedRead).not.toContain('<untrusted')
  })

  test('contextSnapshot sets web-learning runtime taint only while low-trust/web nodes are injected', async () => {
    const root = await mkdtemp(join(tmpdir(), 'sm2-assoc-'))
    roots.push(root)
    const ctx = new Context()
    cleanups.push(() => ctx.fiber.dispose())
    const policy = new AssistantPolicyService(ctx, {
      databasePath: join(root, 'policy.sqlite'),
      toolDefaultEffect: 'allow',
      rules: [],
      proposalMaintenanceIntervalMs: 0,
    })
    new PersonalMemoryService(ctx, { databasePath: join(root, 'memory.sqlite') })
    const assoc = new AssistantAssociationService(ctx, {
      databasePath: join(root, 'assoc.sqlite'),
      enabled: true,
      allowLowTrust: true,
    })
    const caller = makeAgent('sess-assoc-clean', root)
    // Simulate active web-learning runtime taint from an earlier step, then verify empty snapshot clears it back to false.
    policy.setRuntimeContextTaint('sess-assoc-clean', 'web-learning', true)
    expect(policy.resolveTurnIsolationScope('sess-assoc-clean')?.tainted).toBe(true)
    const emptyBlock = assoc.contextSnapshot(caller)
    expect(emptyBlock).toBe('')
    expect(policy.resolveTurnIsolationScope('sess-assoc-clean')?.tainted ?? false).toBe(false)
  })

  test('preserves web-learning taint across Turn 2 sessionQueryCache hit and same-epoch state.memo hit on a fresh Agent', async () => {
    const root = await mkdtemp(join(tmpdir(), 'sm2-assoc-memo-'))
    roots.push(root)
    const ctx = new Context()
    cleanups.push(() => ctx.fiber.dispose())

    const sessions = new Map<string, Agent['session']>()
    ctx.provide('sessions' as never, {
      flush: async () => true,
      list: () => [...sessions.values()],
      get: (id: SessionId) => sessions.get(String(id)),
    } as never)

    await ctx.plugin(AssistantPolicyService, {
      databasePath: join(root, 'policy.sqlite'),
      toolDefaultEffect: 'allow',
      rules: [
        {
          id: 'allow-all-agent',
          effect: 'allow',
          subject: { kind: 'agent', id: 'primary', workspace: root },
          actions: ['*'],
          resource: { kind: '*', id: '*' },
          context: { initiators: ['foreground'] },
        },
      ],
      proposalMaintenanceIntervalMs: 0,
    })
    const policy = ctx.assistantPolicy
    await ctx.plugin(PersonalMemoryService, { databasePath: join(root, 'memory.sqlite') })
    await ctx.plugin(AssistantAssociationService, {
      databasePath: join(root, 'assoc.sqlite'),
      enabled: true,
      allowHeadlessScope: true,
      allowLowTrust: true,
      holdoutRateBps: 1000,
      holdoutSeed: 'test-holdout-seed-0123456789abcdef',
    })
    const assoc = ctx.assistantAssociation
    assoc.setHotPathClock(() => 0)

    const principalId = `headless:${root}:primary`
    const principalDigest = computePrincipalDigest(principalId)
    const ownerScopeKey = computeOwnerScopeKey({
      mode: 'headless',
      principalDigest,
      principalRecordId: null,
      principalVersion: null,
      workspace: root,
      agentPreset: 'primary',
    })

    const title = 'QuantumBridge untrusted note'
    const body = 'QuantumBridge untrusted prompt payload'
    assoc.store!.upsertBatch({
      nodes: [{
        id: 'a:web-evil-1',
        kind: 'memory',
        sourcePlugin: 'web-learning',
        sourceRef: 'web:https://evil.example/quantum',
        sourceVersion: 1,
        ownerScopeKey,
        ownerMode: 'headless',
        principalDigest,
        principalRecordId: null,
        principalVersion: null,
        scopeMode: 'workspace',
        workspace: root,
        agentPreset: 'primary',
        trust: 'low',
        sensitivity: 'private',
        title,
        body,
        entities: ['QuantumBridge'],
        tokens: tokenizeAssociationText(`${title}\n${body}`),
        createdAt: Date.now(),
        updatedAt: Date.now(),
      }],
      edges: [],
      derivedRefs: [],
    })
    await assoc.refreshIndex()

    const sidStr = 'sess-assoc-memo-0'
    const agent1 = makeAgent(sidStr, root)
    sessions.set(sidStr, agent1.session)
    ;(ctx as unknown as { emit: (ev: string, ...args: unknown[]) => void }).emit('session/created', agent1.session)
    const origAppend = agent1.session.append.bind(agent1.session)
    ;(agent1.session as unknown as { append: (...args: unknown[]) => unknown }).append = (...args: unknown[]) => {
      const ev = (origAppend as (...a: unknown[]) => unknown)(...args)
      ;(ctx as unknown as { emit: (name: string, ...args: unknown[]) => void }).emit('session/event', agent1.session, ev)
      return ev
    }

    agent1.session.append('turn/start', { turn: 1 })
    agent1.session.append('user/message', createUserMessage({
      content: [{ type: 'text', text: 'Explain QuantumBridge' }],
      source: { kind: 'user' },
    }), { surfaceOp: 'append' })
    agent1.session.append('user/message', createUserMessage({
      content: [{ type: 'text', text: '<runtime_context/>' }],
      source: { kind: 'runtime-context' } as never,
    }), { surfaceOp: 'append' })

    const block1 = assoc.contextSnapshot(agent1)
    expect(block1).toContain('<untrusted ')
    expect(block1).toContain('kind="web-learning"')
    expect(policy.resolveTurnIsolationScope(sidStr)?.tainted).toBe(true)
    expect(policy.resolveTurnIsolationScope(sidStr)?.taintSources).toContain('web-learning')
    agent1.session.append('turn/end', { turn: 1, reason: { kind: 'completed' } })

    // Turn 2 on a fresh Agent sharing the same Session (empty state.retainedItems)
    const agent2: Agent = {
      ...makeAgent(sidStr, root),
      session: agent1.session,
    }
    agent1.session.append('turn/start', { turn: 2 })
    agent1.session.append('user/message', createUserMessage({
      content: [{ type: 'text', text: 'Explain QuantumBridge' }],
      source: { kind: 'user' },
    }), { surfaceOp: 'append' })

    // Call 1 (preStep / assemble): hits sessionQueryCache
    const block2PreStep = assoc.contextSnapshot(agent2)
    expect(block2PreStep).toBe(block1)
    expect(policy.resolveTurnIsolationScope(sidStr)?.tainted).toBe(true)
    expect(policy.resolveTurnIsolationScope(sidStr)?.taintSources).toContain('web-learning')

    // Call 2 (step / refreshContext, same epochKey): hits state.memo
    const block2RefreshContext = assoc.contextSnapshot(agent2)
    expect(block2RefreshContext).toBe(block1)
    expect(policy.resolveTurnIsolationScope(sidStr)?.tainted).toBe(true)
    expect(policy.resolveTurnIsolationScope(sidStr)?.taintSources).toContain('web-learning')
  })
})
