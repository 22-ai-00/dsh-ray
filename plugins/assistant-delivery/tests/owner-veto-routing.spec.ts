import { mkdtemp, rm } from 'node:fs/promises'
import { tmpdir } from 'node:os'
import { join } from 'node:path'
import { Context } from '@deepseek-ai/cordis'
import { createInboxStub } from '@deepseek-ai/dsh-agent-loop-testkit'
import type { Agent } from '@deepseek-ai/dsh-agent'
import { SessionId, SESSION_FORMAT_VERSION } from '@deepseek-ai/dsh-session'
import { createDetachedTestSession } from './helpers/dsh-fixture.ts'
import { AssistantPolicyService } from '@dsh-ray/assistant-policy'
import { afterEach, describe, expect, test, vi } from 'vitest'
import { parseOwnerVetoArgs } from '../src/session-commands.ts'
import { AssistantDeliveryService, type NativeWebOwnerAccess, type OwnerRouteAuthority } from '../src/index.ts'
import { DeliveryStore } from '../src/store.ts'

const roots: string[] = []
const contexts = new Set<Context>()

const webPrincipal = { channel: 'web', account: 'browser', tenant: 'local', user: 'operator' }
const webConversation = { channel: 'web', account: 'browser', tenant: 'local', kind: 'dm' as const, chat: 'owner-chat' }

afterEach(async () => {
  await Promise.all([...contexts].map(async ctx => {
    await ctx.fiber.restart()
    contexts.delete(ctx)
  }))
  await Promise.all(roots.splice(0).map(root => rm(root, { recursive: true, force: true })))
})

describe('M3.1: /veto target parsing and Web/Desktop NativeWebOwner 1-turn routing', () => {
  test('parseOwnerVetoArgs recognizes latest, entry prefixes, capability/evolution prefixes, and reason-only arguments', () => {
    const entryTokens = [
      'latest',
      'self-123',
      'entry-abc',
      'plugin-xyz',
      'skill-99',
      'teach-in-42',
      'kprop-7',
      'import-8',
      'evo-1',
      'boot-2',
      'autobiography-3',
    ]
    for (const token of entryTokens) {
      expect(parseOwnerVetoArgs(`${token} undo this change`), token).toEqual({
        targetEntryId: token,
        reason: 'undo this change',
      })
      expect(parseOwnerVetoArgs(token), `${token}-only`).toEqual({
        targetEntryId: token,
      })
    }

    const capTokens = [
      'rule:r1',
      'evolution:rule-abc',
      'cap:c1',
      'skill:my-skill',
      'tool:t1',
      'plugin:stateful-notes',
      'memory-consolidation:mc-1',
      'wiki:page-1:rev-2',
    ]
    for (const token of capTokens) {
      expect(parseOwnerVetoArgs(`${token} undo this change`), token).toEqual({
        targetCapabilityId: token,
        reason: 'undo this change',
      })
      expect(parseOwnerVetoArgs(token), `${token}-only`).toEqual({
        targetCapabilityId: token,
      })
    }

    expect(parseOwnerVetoArgs('keep original name please')).toEqual({
      reason: 'keep original name please',
    })
    expect(parseOwnerVetoArgs('   ')).toEqual({})
  })

  test('NativeWebOwner.prompt executes /veto in 1 deterministic turn without calling LLM invoke()', async () => {
    const root = await mkdtemp(join(tmpdir(), 'delivery-web-veto-'))
    roots.push(root)
    const rayHome = join(root, 'ray-home')

    const authority: OwnerRouteAuthority = {
      id: 'web-owner-veto-route',
      conversation: webConversation,
      principal: webPrincipal,
      workspace: root,
      agentPreset: 'primary',
      policyRef: 'web-owner',
      minimumGeneration: 1,
    }

    const sessionId = SessionId('web-owner-veto-session')
    const session = createDetachedTestSession(sessionId, [], {
      version: SESSION_FORMAT_VERSION,
      id: sessionId,
      createdAt: 1,
      cwd: root,
      agentPreset: 'primary',
      isSeeded: false,
    })
    const fakeAgent: Agent = {
      id: sessionId,
      options: { provider: 'mock', model: 'ray-fast' },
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

    const ctx = new Context()
    contexts.add(ctx)
    ctx.provide('agents' as never, {
      list: () => [fakeAgent],
      get: (id: string) => (id === sessionId ? fakeAgent : undefined),
      create: async (opts: { setup?: (c: Context, a: Agent) => Promise<{ commit: () => void }> }) => {
        const res = await opts.setup?.(ctx, fakeAgent)
        res?.commit()
        return { agent: fakeAgent, dispose: async () => {} }
      },
    } as never)
    ctx.provide('sessions' as never, {
      list: () => [session],
      get: (id: string) => (id === sessionId ? session : undefined),
      flush: async () => true,
    } as never)
    ctx.provide('llm' as never, {} as never)

    const policy = new AssistantPolicyService(ctx, {
      databasePath: join(root, 'policy.sqlite'),
      rayHome,
      toolDefaultEffect: 'allow',
      proposalMaintenanceIntervalMs: 0,
      rules: [{
        id: 'allow-web-ingest',
        effect: 'allow',
        subject: { kind: 'external', id: 'web/browser/local/operator' },
        actions: ['ingest'],
        resource: { kind: 'message', id: '*' },
        context: { initiators: ['external'] },
      }],
    })
    await policy.raySelf!.whenReady()

    await ctx.plugin(AssistantDeliveryService, {
      databasePath: join(root, 'delivery.sqlite'),
      spoolPath: join(root, 'spool'),
      schedulerEnabled: false,
      ownerRoutes: [authority],
    })
    const service = ctx.assistantDelivery
    const store = (service as unknown as { deliveryStore: DeliveryStore }).deliveryStore
    store.handoffOwner(webPrincipal)

    const access: NativeWebOwnerAccess = service.bindNativeWebOwner(ctx, {
      principal: webPrincipal,
      workspace: root,
      preset: 'primary',
    })
    await access.create({ sessionId, meta: { cwd: root, agentPreset: 'primary' } } as never)

    // Ray evolves name away from default
    const evolved = policy.raySelf!.evolveSelfModel({
      name: '凌虚',
      reason: 'test rename before web veto',
    })
    expect(policy.raySelf!.snapshot().selfModel.name).toBe('凌虚')

    const vetoText = `/veto ${evolved.entry.entryId} 保留文鳐`
    const llmInvokeSpy = vi.fn(async () => 'should-not-be-called')
    const result = await access.prompt({
      sessionId: SessionId('web-owner-veto-session'),
      requestId: 'req-web-veto-1',
      text: vetoText,
      content: [{ type: 'text', text: vetoText }],
    }, llmInvokeSpy, new AbortController().signal)

    expect(llmInvokeSpy).not.toHaveBeenCalled()
    expect(result).toEqual({ accepted: true })
    expect(policy.raySelf!.snapshot().selfModel.name).toBe('文鳐')
    expect(policy.raySelf!.readAutobiography(10).some(e => e.kind === 'owner-veto')).toBe(true)

    // memory-consolidation: and wiki: capability targets route through /veto in 1 turn without LLM
    const revertedTargets: string[] = []
    policy.raySelf!.registerVetoHandler(async vetoInput => {
      const ref = vetoInput.targetCapabilityId ?? vetoInput.targetRef
      if (ref === 'memory-consolidation:mc-42' || ref === 'wiki:arch-note:3') {
        revertedTargets.push(ref)
        return true
      }
      return false
    })
    const mcEntry = policy.raySelf!.recordAutobiography({
      kind: 'memory-consolidation',
      summary: 'consolidated conflicting facts',
      reason: 'autonomous memory consolidation test',
      targetRef: 'memory-consolidation:mc-42',
    })
    const wikiEntry = policy.raySelf!.recordAutobiography({
      kind: 'wiki-update',
      summary: 'updated arch-note rev 3',
      reason: 'autonomous wiki update test',
      targetRef: 'wiki:arch-note:3',
    })
    expect(mcEntry.targetRef).toBe('memory-consolidation:mc-42')
    expect(wikiEntry.targetRef).toBe('wiki:arch-note:3')

    const mcVeto = await access.prompt({
      sessionId: SessionId('web-owner-veto-session'),
      requestId: 'req-web-veto-mc',
      text: '/veto memory-consolidation:mc-42 revert merge',
      content: [{ type: 'text', text: '/veto memory-consolidation:mc-42 revert merge' }],
    }, llmInvokeSpy, new AbortController().signal)
    expect(mcVeto).toEqual({ accepted: true })
    expect(revertedTargets).toContain('memory-consolidation:mc-42')

    const wikiVeto = await access.prompt({
      sessionId: SessionId('web-owner-veto-session'),
      requestId: 'req-web-veto-wiki',
      text: '/veto wiki:arch-note:3 restore previous revision',
      content: [{ type: 'text', text: '/veto wiki:arch-note:3 restore previous revision' }],
    }, llmInvokeSpy, new AbortController().signal)
    expect(wikiVeto).toEqual({ accepted: true })
    expect(revertedTargets).toContain('wiki:arch-note:3')
    expect(llmInvokeSpy).not.toHaveBeenCalled()
  })

  test('I10: remote channel rejects unauthorized stranger inbound and non-owner /veto even when rayHome baseline rules are active', async () => {
    const root = await mkdtemp(join(tmpdir(), 'delivery-i10-rayhome-'))
    roots.push(root)
    const rayHome = join(root, 'ray-home')

    const ctx = new Context()
    contexts.add(ctx)
    ctx.provide('agents' as never, {
      list: () => [],
      get: () => undefined,
      create: async () => {
        throw new Error('should not create agent for unauthorized inbound')
      },
    } as never)
    ctx.provide('sessions' as never, {
      list: () => [],
      get: () => undefined,
      flush: async () => true,
    } as never)
    ctx.provide('llm' as never, {} as never)

    const policy = new AssistantPolicyService(ctx, {
      databasePath: join(root, 'policy.sqlite'),
      rayHome,
      toolDefaultEffect: 'deny',
      proposalMaintenanceIntervalMs: 0,
      rules: [],
    })
    await policy.raySelf!.whenReady()

    await ctx.plugin(AssistantDeliveryService, {
      databasePath: join(root, 'delivery.sqlite'),
      spoolPath: join(root, 'spool'),
      schedulerEnabled: false,
    })
    const service = ctx.assistantDelivery
    const store = (service as unknown as { deliveryStore: DeliveryStore }).deliveryStore
    const larkOwner = { channel: 'lark', account: 'bot-1', tenant: 't1', user: 'ou_owner' }
    const stranger = { channel: 'lark', account: 'bot-1', tenant: 't1', user: 'ou_stranger' }
    const larkGroup = { channel: 'lark', account: 'bot-1', tenant: 't1', kind: 'group' as const, chat: 'oc_group', thread: 'om_thread_1' }
    store.handoffOwner(larkOwner)

    const strangerInbound = await service.acceptInbound({
      channel: 'lark',
      account: 'bot-1',
      eventId: 'ev-stranger-group-1',
      occurredAt: Date.now(),
      principal: stranger,
      conversation: larkGroup,
      kind: 'command',
      text: '/veto latest hijack',
    })
    expect(strangerInbound.status).toBe('dead_letter')
    expect(store.getInboxByProviderEvent('lark', 'bot-1', 'ev-stranger-group-1')?.failureCode).toBe('unauthorized-principal')

    // Linked non-owner principal is still blocked from /veto and /permission even with rayHome baseline rules
    const linkedNonOwner = { channel: 'lark', account: 'bot-1', tenant: 't1', user: 'ou_linked_guest' }
    const issued = store.issuePairing(linkedNonOwner, { ttlMs: 10_000, maxAttempts: 3 })
    store.confirmPairing({ challengeId: issued.challenge.id, principal: linkedNonOwner, code: issued.code })
    const guestBinding = store.createBinding({
      conversation: { channel: 'lark', account: 'bot-1', tenant: 't1', kind: 'dm', chat: 'oc_guest_dm' },
      principal: linkedNonOwner,
      workspace: root,
      agentPreset: 'primary',
      sessionId: SessionId('guest-dm-session'),
      policyRef: 'linked',
    })
    expect(store.getPrincipal(linkedNonOwner)?.role).toBe('linked')
    const guestEnv = {
      channel: 'lark' as const,
      account: 'bot-1',
      eventId: 'ev-guest-veto-1',
      occurredAt: Date.now(),
      principal: linkedNonOwner,
      conversation: guestBinding.conversation,
      kind: 'command' as const,
      text: '/veto latest unauthorized',
    }
    const guestInbound = await service.acceptInbound(guestEnv)
    expect(guestInbound.status).toBe('queued')
    const svcAuth = service as unknown as {
      isPermissionController: (b: unknown, e: unknown) => boolean
      isOwnerFeedbackController: (b: unknown, e: unknown) => boolean
    }
    expect(svcAuth.isPermissionController(guestBinding, guestEnv)).toBe(false)
    expect(svcAuth.isOwnerFeedbackController(guestBinding, guestEnv)).toBe(false)
  })
})
