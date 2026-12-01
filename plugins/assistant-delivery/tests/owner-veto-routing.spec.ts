import { mkdtemp, rm } from 'node:fs/promises'
import { tmpdir } from 'node:os'
import { join } from 'node:path'
import { Context } from '@deepseek-ai/cordis'
import { createInboxStub } from '@deepseek-ai/dsh-agent-loop-testkit'
import type { Agent } from '@deepseek-ai/dsh-agent'
import { Session, SessionId, SESSION_FORMAT_VERSION } from '@deepseek-ai/dsh-session'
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
    const session = Session.create(sessionId, [], {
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
  })
})
