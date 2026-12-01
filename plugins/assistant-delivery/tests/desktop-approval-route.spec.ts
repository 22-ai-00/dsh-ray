import { createHash } from 'node:crypto'
import { mkdtemp, rm } from 'node:fs/promises'
import { tmpdir } from 'node:os'
import { join } from 'node:path'
import { Context } from '@deepseek-ai/cordis'
import type { Agent } from '@deepseek-ai/dsh-agent'
import { AssistantPolicyService } from '@dsh-ray/assistant-policy'
import { afterEach, describe, expect, test, vi } from 'vitest'
import {
  AssistantDeliveryService,
  type NativeWebOwnerAccess,
  type OwnerRouteAuthority,
} from '../src/index.ts'
import { DeliveryStore } from '../src/store.ts'

const roots: string[] = []
const contexts = new Set<Context>()
const webPrincipal = { channel: 'web', account: 'browser', tenant: 'local', user: 'owner' }
const webConversation = { channel: 'web', account: 'browser', tenant: 'local', kind: 'dm' as const, chat: 'owner-chat' }
const webOwnerId = 'web/browser/local/owner'
const linkedPrincipal = { channel: 'web', account: 'browser', tenant: 'local', user: 'linked-user' }
const linkedConversation = { channel: 'web', account: 'browser', tenant: 'local', kind: 'dm' as const, chat: 'linked-chat' }
const sha256 = (text: string) => createHash('sha256').update(text).digest('hex')

afterEach(async () => {
  vi.useRealTimers()
  await Promise.all([...contexts].map(async ctx => {
    await ctx.fiber.restart()
    contexts.delete(ctx)
  }))
  await Promise.all(roots.splice(0).map(root => rm(root, { recursive: true, force: true })))
})

function stubAgent(sessionId: string, cwd: string, agentPreset = 'primary'): Agent {
  return {
    id: sessionId,
    session: {
      id: sessionId,
      header: { cwd, agentPreset, origin: 'foreground', delegationDepth: 0 },
      snapshotEvents: () => [],
    },
  } as unknown as Agent
}

async function setupFixture() {
  const root = await mkdtemp(join(tmpdir(), 'assistant-delivery-desktop-approval-'))
  roots.push(root)
  const dbPath = join(root, 'delivery.sqlite')
  const authority: OwnerRouteAuthority = {
    id: 'web-owner-approval',
    conversation: webConversation,
    principal: webPrincipal,
    workspace: root,
    agentPreset: 'primary',
    policyRef: 'web-owner',
    minimumGeneration: 1,
  }
  const ctx = new Context()
  contexts.add(ctx)
  ctx.provide('agents' as never, { list: () => [], get: () => undefined } as never)
  ctx.provide('sessions' as never, { list: () => [] } as never)
  ctx.provide('llm' as never, {} as never)
  await ctx.plugin(AssistantPolicyService, {
    databasePath: join(root, 'policy.sqlite'),
    rules: [
      {
        id: 'allow-agent-propose-send',
        effect: 'allow',
        subject: { kind: 'agent', id: 'primary', workspace: root, principal: webOwnerId },
        actions: ['send', 'reply'],
        resource: { kind: 'message', id: '*' },
        context: { initiators: ['foreground', 'background'] },
      },
      {
        id: 'allow-automation-send',
        effect: 'allow',
        subject: { kind: 'background', id: 'dsh-ray-personal-memory', workspace: root },
        actions: ['approval.send', 'send'],
        resource: { kind: 'message', id: '*' },
        context: { initiators: ['background'] },
      },
      {
        id: 'allow-external-decide',
        effect: 'allow',
        subject: { kind: 'external', id: webOwnerId },
        actions: ['approval.decide', 'pair.confirm', 'ingest'],
        resource: { kind: 'message', id: '*' },
        context: { initiators: ['external'] },
      },
      {
        id: 'allow-operator-pairing',
        effect: 'allow',
        subject: { kind: 'external', id: 'local:test' },
        actions: ['pair.issue', 'pair.link'],
        resource: { kind: 'message', id: '*' },
        context: { initiators: ['foreground'] },
      },
      {
        id: 'allow-linked-pair-confirm',
        effect: 'allow',
        subject: { kind: 'external', id: 'web/browser/local/linked-user' },
        actions: ['pair.confirm'],
        resource: { kind: 'message', id: '*' },
        context: { initiators: ['external'] },
      },
    ],
  })
  await ctx.plugin(AssistantDeliveryService, {
    databasePath: dbPath,
    spoolPath: join(root, 'spool'),
    schedulerEnabled: false,
    retryBaseMs: 1,
    retryMaxMs: 1,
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
  const ownerBinding = store.createBinding({
    conversation: webConversation,
    principal: webPrincipal,
    workspace: root,
    agentPreset: 'primary',
    sessionId: 'web-owner-session',
    policyRef: 'web-owner',
  })
  const drain = async () => {
    await service.tick()
    await service.whenIdle()
    await service.tick()
    await service.whenIdle()
  }
  return { root, ctx, service, store, access, ownerBinding, drain }
}

describe('Desktop owner approval routing & Web approval adapter', () => {
  test('bindDesktopOwnerApprovalRoute delegates unbound Desktop sessions, accepts web approvals, and settles via inspectPendingApprovalIntent', async () => {
    const f = await setupFixture()
    expect(f.access).toBeDefined()

    const desktopAgent = stubAgent('desktop-wenyao-session-1', f.root, 'primary')
    const release = f.service.bindDesktopOwnerApprovalRoute(desktopAgent)
    expect(typeof release).toBe('function')

    const dispatch = f.service.prepareAgentApproval(desktopAgent, { sourceId: 'dsh-ray-personal-memory' })
    expect(dispatch.bindingId).toBe(f.ownerBinding.id)
    expect(dispatch.principal).toBe(webOwnerId)

    const diff = 'Remember preference: concise answers first.'
    const proposal = f.ctx.assistantPolicy.propose({
      idempotencyKey: 'desktop-mem-1',
      requester: 'personal-memory',
      principal: webOwnerId,
      action: 'memory.remember',
      resource: { kind: 'memory', id: 'pref-concise' },
      diff,
      summary: '记住回答偏好：简明优先',
      ttlMs: 60_000,
      dispatch,
    })

    // Delivery drain picks up pending approval dispatch -> enqueues approval card -> noticeAdapter accepts it with web-approval:<sha256>
    await f.drain()

    const inspected = f.service.inspectPendingApprovalIntent(proposal.proposalId)
    expect(inspected).toBeDefined()
    expect(inspected?.bindingId).toBe(f.ownerBinding.id)
    expect(inspected?.callbackChatId).toBe(webConversation.chat)
    expect(inspected?.principal).toEqual(webPrincipal)
    expect(inspected?.text).toBe(diff)
    expect(inspected?.approval.proposalId).toBe(proposal.proposalId)

    const outbox = f.store.findApprovalOutboxByProposal(proposal.proposalId)
    expect(outbox?.status).toBe('accepted')
    expect(outbox?.providerMessageId).toMatch(/^web-approval:[0-9a-f]{64}$/u)

    const settled = f.service.settleApproval({
      operationId: inspected!.operationId,
      callbackEventId: 'desktop-evt-1',
      callbackChatId: inspected!.callbackChatId,
      bindingId: inspected!.bindingId,
      principal: inspected!.principal,
      proposalId: proposal.proposalId,
      expectedVersion: inspected!.approval.expectedVersion,
      diffHash: inspected!.approval.diffHash,
      decision: 'approved',
      reason: 'owner approved on desktop',
    })
    expect(settled.status).toBe('approved')

    release?.()
    expect(() => f.service.prepareAgentApproval(desktopAgent, { sourceId: 'dsh-ray-personal-memory' })).toThrow()
  })

  test('bindDesktopOwnerApprovalRoute preserves direct linked/revoked session boundaries', async () => {
    const f = await setupFixture()
    const linkedChallenge = f.service.issuePairing('test', linkedPrincipal)
    f.service.confirmPairing({ challengeId: linkedChallenge.challenge.id, principal: linkedPrincipal, code: linkedChallenge.code })
    const linked = f.store.getPrincipal(linkedPrincipal)!
    f.service.linkPrincipal({
      operatorId: 'test',
      owner: webPrincipal,
      linked: linkedPrincipal,
      expectedLinkedVersion: linked.version,
    })
    f.store.createBinding({
      conversation: linkedConversation,
      principal: linkedPrincipal,
      workspace: f.root,
      agentPreset: 'primary',
      sessionId: 'linked-direct-session',
      policyRef: 'web-linked',
    })

    const linkedAgent = stubAgent('linked-direct-session', f.root, 'primary')
    expect(f.service.bindDesktopOwnerApprovalRoute(linkedAgent)).toBeUndefined()
    expect(() => f.service.prepareAgentApproval(linkedAgent, { sourceId: 'dsh-ray-personal-memory' })).toThrow()
  })

  test('noticeAdapter rejects tampered or expired approval intents without fabricating acceptance', async () => {
    const f = await setupFixture()
    await f.drain()
    const expiredAt = Date.now() - 10
    const text = 'stale diff'
    const adapter = (f.service as unknown as {
      nativeWebNoticeAdapter?: { send(intent: unknown): Promise<{ outcome: string; failureCode?: string; retryable?: boolean }> }
      registry?: { get(channel: string, account: string): { send(intent: unknown): Promise<{ outcome: string; failureCode?: string; retryable?: boolean }> } | undefined }
    }).nativeWebNoticeAdapter
      ?? (f.service as unknown as {
        registry: { get(channel: string, account: string): { send(intent: unknown): Promise<{ outcome: string; failureCode?: string; retryable?: boolean }> } | undefined }
      }).registry.get('web', webPrincipal.account)
    expect(adapter).toBeDefined()

    const res = await adapter!.send({
      idempotencyKey: 'tampered-approval',
      bindingId: f.ownerBinding.id,
      target: { conversation: webConversation, principal: webPrincipal },
      format: 'approval',
      text,
      approval: {
        operationId: 'op-expired',
        proposalId: 'prop-missing',
        expectedVersion: 1,
        expiresAt: expiredAt,
        title: 'Stale approval',
        diffHash: sha256(text),
      },
    })
    expect(res).toEqual({
      outcome: 'not-sent',
      failureCode: 'approval-authority-expired',
      retryable: false,
    })
  })
})
