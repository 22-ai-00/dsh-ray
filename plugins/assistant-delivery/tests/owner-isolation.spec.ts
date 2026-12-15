import { MemorySessionDataService, createInboxStub, createLiveSession } from '@deepseek-ai/dsh-agent-loop-testkit'
import { Context } from '@deepseek-ai/cordis'
import AgentRegistry, { type Agent } from '@deepseek-ai/dsh-agent'
import SessionProjectionRegistry from '@deepseek-ai/dsh-session-projection'
import { SessionId } from '@deepseek-ai/dsh-session'
import SessionStore from '@deepseek-ai/dsh-session-store'
import SystemPrompt from '@deepseek-ai/dsh-system-prompt'
import * as NativeToolRegistry from '@deepseek-ai/dsh-tool-registry-native'
import Tools from '@deepseek-ai/dsh-tools'
import ApprovalService from '@deepseek-ai/dsh-user-approval'
import { AssistantPolicyService } from '@dsh-ray/assistant-policy'
import { mkdtemp, rm } from 'node:fs/promises'
import { tmpdir } from 'node:os'
import { join } from 'node:path'
import { afterEach, describe, expect, test } from 'vitest'
import { AssistantDeliveryService } from '../src/service.ts'
import { DeliveryStore } from '../src/store.ts'
import type { ConversationRef, ExternalPrincipalKey } from '../src/types.ts'

const roots: string[] = []
const contexts: Context[] = []

afterEach(async () => {
  await Promise.all(contexts.splice(0).map(ctx => ctx.fiber.restart()))
  await Promise.all(roots.splice(0).map(root => rm(root, { recursive: true, force: true })))
})

describe('strict single-owner isolation (role === owner)', () => {
  test('ownsSession, isOwnerSessionAgent, hasNonOwnerOrRevokedBinding, and Ray tool { when } enforce active role === owner', async () => {
    const root = await mkdtemp(join(tmpdir(), 'delivery-owner-isolation-'))
    roots.push(root)
    const rayHome = join(root, 'ray-home')
    const workspace = join(root, 'workspace')
    const ctx = new Context()
    contexts.push(ctx)

    await ctx.plugin(MemorySessionDataService)
    await ctx.plugin(SessionProjectionRegistry)
    await ctx.plugin(SessionStore)
    await ctx.plugin(AgentRegistry)
    await ctx.plugin(SystemPrompt)
    await ctx.plugin(Tools)
    await ctx.plugin(NativeToolRegistry)
    await ctx.plugin(ApprovalService, { policy: 'ask' })

    const ownerKey: ExternalPrincipalKey = { channel: 'lark', account: 'bot', tenant: 't', user: 'owner-u' }
    const linkedKey: ExternalPrincipalKey = { channel: 'lark', account: 'bot', tenant: 't', user: 'linked-u' }
    const ownerConv: ConversationRef = { channel: 'lark', account: 'bot', tenant: 't', kind: 'dm', chat: 'owner-c' }
    const linkedConv: ConversationRef = { channel: 'lark', account: 'bot', tenant: 't', kind: 'dm', chat: 'linked-c' }

    await ctx.plugin(AssistantPolicyService, {
      databasePath: join(root, 'policy.sqlite'),
      rayHome,
      toolDefaultEffect: 'allow',
      rules: [
        {
          id: 'issue',
          effect: 'allow',
          subject: { kind: 'external', id: 'local:test' },
          actions: ['pair.issue'],
          resource: { kind: 'message', id: 'pairing' },
          context: { initiators: ['foreground'] },
        },
        ...[ownerKey, linkedKey].map(key => ({
          id: `confirm-${key.user}`,
          effect: 'allow' as const,
          subject: { kind: 'external' as const, id: `${key.channel}/${key.account}/${key.tenant}/${key.user}` },
          actions: ['pair.confirm', 'ingest'],
          resource: { kind: 'message' as const, id: '*' },
          context: { initiators: ['external' as const] },
        })),
      ],
    })
    await ctx.assistantPolicy.raySelf!.whenReady()
    await ctx.plugin(AssistantDeliveryService, {
      databasePath: join(root, 'delivery.sqlite'),
      spoolPath: join(root, 'spool'),
      schedulerEnabled: false,
      defaultWorkspace: workspace,
      defaultAgentPreset: 'standard',
      ownerRoutes: [{
        id: 'owner-route',
        conversation: ownerConv,
        principal: ownerKey,
        workspace,
        agentPreset: 'standard',
        policyRef: 'owner-dm',
        minimumGeneration: 1,
      }],
    })

    const service = ctx.assistantDelivery
    const store = (service as unknown as { deliveryStore: DeliveryStore }).deliveryStore

    const c1 = service.issuePairing('test', ownerKey)
    service.confirmPairing({ challengeId: c1.challenge.id, principal: ownerKey, code: c1.code })
    const c2 = service.issuePairing('test', linkedKey)
    service.confirmPairing({ challengeId: c2.challenge.id, principal: linkedKey, code: c2.code })

    const ownerBinding = store.createBinding({
      conversation: ownerConv,
      principal: ownerKey,
      workspace,
      agentPreset: 'standard',
      sessionId: 'owner-sess-1',
      policyRef: 'owner-dm',
    })
    const linkedBinding = store.createBinding({
      conversation: linkedConv,
      principal: linkedKey,
      workspace,
      agentPreset: 'standard',
      sessionId: 'linked-sess-1',
      policyRef: 'owner-dm',
    })

    expect(service.ownsSession(ownerBinding.sessionId)).toBe(true)
    expect(service.hasNonOwnerOrRevokedBinding(ownerBinding.sessionId)).toBe(false)

    expect(service.ownsSession(linkedBinding.sessionId)).toBe(false)
    expect(service.hasNonOwnerOrRevokedBinding(linkedBinding.sessionId)).toBe(true)

    expect(service.ownsSession('memory-extract-1')).toBe(false)
    expect(service.ownsSession('memory-review-1')).toBe(false)
    expect(service.ownsSession(' Memory-Extract-1 ')).toBe(false)
    expect(service.ownsSession('MEMORY-REVIEW-1')).toBe(false)
    expect(service.hasNonOwnerOrRevokedBinding('unbound-desktop-session')).toBe(false)

    const makeAgent = async (id: string, extraMeta: Record<string, unknown> = {}): Promise<Agent> => {
      const sid = SessionId(id)
      const session = await createLiveSession(ctx, {
        id: sid,
        meta: { cwd: workspace, agentPreset: 'standard', ...extraMeta },
      })
      return {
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
    }

    const ownerAgent = await makeAgent(ownerBinding.sessionId)
    const linkedAgent = await makeAgent(linkedBinding.sessionId)
    const subAgent = await makeAgent('sub-owner-1', { origin: 'subagent' })
    const delegatedAgent = await makeAgent('del-owner-1', { delegationDepth: 1 })
    const memExtractAgent = await makeAgent('memory-extract-abc')
    const memExtractMixedAgent = await makeAgent(' Memory-Extract-1 ')
    const memReviewUpperAgent = await makeAgent('MEMORY-REVIEW-1')

    expect(service.isOwnerSessionAgent(ownerAgent)).toBe(true)
    expect(service.isOwnerSessionAgent(linkedAgent)).toBe(false)
    expect(service.isOwnerSessionAgent(subAgent)).toBe(false)
    expect(service.isOwnerSessionAgent(delegatedAgent)).toBe(false)
    expect(service.isOwnerSessionAgent(memExtractAgent)).toBe(false)
    expect(service.isOwnerSessionAgent(memExtractMixedAgent)).toBe(false)
    expect(service.isOwnerSessionAgent(memReviewUpperAgent)).toBe(false)

    // Tool visibility via { when }
    const ownerTools = new Set(ctx.tools.getAll(ownerAgent).map(tool => tool.name))
    expect(ownerTools.has('ray_owner_veto')).toBe(true)
    expect(ownerTools.has('ticket_dispatch')).toBe(true)

    const linkedTools = new Set(ctx.tools.getAll(linkedAgent).map(tool => tool.name))
    expect(linkedTools.has('ray_owner_veto')).toBe(false)
    expect(linkedTools.has('ray_home_import')).toBe(false)
    expect(linkedTools.has('ticket_dispatch')).toBe(false)
    expect(linkedTools.has('ticket_list')).toBe(false)

    // Rotate owner binding -> old session becomes revoked and must fail ownsSession & isOwnerSessionAgent
    const rotated = store.rotateBinding({
      bindingId: ownerBinding.id,
      expectedVersion: ownerBinding.version,
      sessionId: 'owner-sess-2',
    })
    expect(service.ownsSession(ownerBinding.sessionId)).toBe(false)
    expect(service.hasNonOwnerOrRevokedBinding(ownerBinding.sessionId)).toBe(true)
    expect(service.isOwnerSessionAgent(ownerAgent)).toBe(false)
    expect(service.ownsSession(rotated.sessionId)).toBe(true)
  })
})
