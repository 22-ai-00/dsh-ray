import { Context } from '@deepseek-ai/cordis'
import TypertRegistry from '@deepseek-ai/dsh-typert-registry'
import { describe, expect, it, vi } from 'vitest'
import { OwnerConsoleService } from '../src/service.ts'

function fakeAgent(sessionId: string, origin = 'foreground') {
  return {
    id: sessionId,
    session: {
      id: sessionId,
      header: { origin, delegationDepth: 0 },
    },
  }
}

describe('OwnerConsoleService Desktop interactive approvals & route binding', () => {
  it('binds Desktop owner approval routes on Wenyao agents and prevents subagent/non-owner binding', async () => {
    const ctx = new Context()
    await ctx.plugin(TypertRegistry)
    const assistantChat = {
      hasSession: vi.fn((id: string) => id === 'wenyao-session-1'),
      syncCanonicalSession: vi.fn(),
    }
    const releaseMock = vi.fn()
    const bindDesktopOwnerApprovalRoute = vi.fn(() => releaseMock)
    const wenyaoAgent = fakeAgent('wenyao-session-1')
    const subagent = {
      id: 'subagent-1',
      session: { id: 'subagent-1', header: { origin: 'subagent', delegationDepth: 1 } },
    }
    const agents = { list: () => [wenyaoAgent, subagent] }
    ctx.provide('assistantDelivery' as never, { bindDesktopOwnerApprovalRoute } as never)
    ctx.provide('agents' as never, agents as never)

    const consoleSvc = new OwnerConsoleService(ctx, { feishuAppId: '' }, undefined, undefined, undefined, assistantChat as never)
    try {
      await vi.waitFor(() => expect(bindDesktopOwnerApprovalRoute).toHaveBeenCalledExactlyOnceWith(wenyaoAgent))

      // Late created Wenyao agent gets bound on agent/created and released on agent/disposed
      const lateAgent = fakeAgent('wenyao-session-2')
      assistantChat.hasSession.mockImplementation(id => id === 'wenyao-session-1' || id === 'wenyao-session-2')
      ctx.emit('agent/created' as never, { agent: lateAgent } as never)
      expect(bindDesktopOwnerApprovalRoute).toHaveBeenCalledTimes(2)
      expect(bindDesktopOwnerApprovalRoute).toHaveBeenLastCalledWith(lateAgent)

      ctx.emit('agent/disposed' as never, { agent: lateAgent } as never)
      expect(releaseMock).toHaveBeenCalledOnce()
    } finally {
      await ctx.fiber.dispose()
    }
    expect(releaseMock).toHaveBeenCalledTimes(2)
    void consoleSvc
  })

  it('lists Policy + Ray Kernel pending approvals, settles via delivery.settleApproval, and reconciles Memory/Wiki', async () => {
    const ctx = new Context()
    await ctx.plugin(TypertRegistry)

    const now = 1_700_000_000_000
    const pendingProposals = [
      {
        id: 'prop-mem-1',
        requester: 'personal-memory',
        principal: 'web/browser/local/owner',
        action: 'memory.remember',
        resource: 'memory:team-roster',
        summary: '保存团队架构记忆',
        reason: '主人明确要求记住团队分工',
        status: 'pending',
        version: 1,
        diffHash: 'a'.repeat(64),
        diffText: '+ team_lead: Alice',
        createdAt: now + 200,
        expiresAt: Date.now() + 60_000,
      },
    ]

    const getProposal = vi.fn((id: string) =>
      id === 'prop-mem-1'
        ? {
            proposalId: 'prop-mem-1',
            principal: 'web/browser/local/owner',
            status: 'pending',
            version: 1,
            expiresAt: Date.now() + 60_000,
            diffHash: 'a'.repeat(64),
            summary: '保存团队架构记忆',
          }
        : undefined)
    const decideProposal = vi.fn()
    const applyOwnerKernelDecision = vi.fn(() => ({
      proposal: { proposalId: 'kernel-1', summary: '更新自我简介', status: 'rejected' },
    }))
    const raySelf = {
      snapshot: vi.fn(() => ({
        rayHome: '/home/owner/.ray',
        selfModel: { rayId: 'ray-1', version: 1, name: '文鳐', aliases: ['小鳐'], selfSummary: 'ok', values: [], ideals: [], stageGoals: [], interests: [] },
        recentAutobiography: [],
        pendingProposals: [
          {
            proposalId: 'kernel-1',
            section: 'values',
            summary: '新增核心价值：先验证后陈述',
            reason: '长期经验总结',
            proposedAt: now + 100,
            status: 'pending',
          },
        ],
        missingCredentials: [],
      })),
      applyOwnerKernelDecision,
    }

    ctx.provide('assistantPolicy' as never, {
      listPendingProposals: () => pendingProposals,
      getProposal,
      decideProposal,
      raySelf,
    } as never)

    const settleApproval = vi.fn(() => ({ status: 'approved', version: 2 }))
    ctx.provide('assistantDelivery' as never, {
      inspectPendingApprovalIntent: (id: string) => id === 'prop-mem-1'
        ? {
            operationId: 'approval:prop-mem-1',
            bindingId: 'binding-web-1',
            callbackChatId: 'owner-chat',
            principal: { channel: 'web', account: 'browser', tenant: 'local', user: 'owner' },
            text: '+ team_lead: Alice',
            approval: { expectedVersion: 1, diffHash: 'a'.repeat(64) },
          }
        : undefined,
      settleApproval,
    } as never)

    const reconcileMemory = vi.fn(() => ({ applied: 1 }))
    const reconcileWiki = vi.fn(async () => ({ applied: 0 }))
    ctx.provide('personalMemory' as never, { reconcileProposals: reconcileMemory } as never)
    ctx.provide('personalWiki' as never, { reconcileProposals: reconcileWiki } as never)

    const consoleSvc = new OwnerConsoleService(ctx, { feishuAppId: '' })
    try {
      const pending = await consoleSvc.pendingApprovals()
      expect(pending.items).toHaveLength(2)
      expect(pending.items[0]).toMatchObject({
        id: 'prop-mem-1',
        source: 'policy',
        category: '个人记忆',
        title: '保存团队架构记忆',
        detail: expect.stringContaining('+ team_lead: Alice'),
      })
      expect(pending.items[1]).toMatchObject({
        id: 'kernel-1',
        source: 'ray-kernel',
        category: '核心准则与目标',
        title: '新增核心价值：先验证后陈述',
      })

      const policyRes = await consoleSvc.decideApproval('policy', 'prop-mem-1', 'approved', '')
      expect(policyRes).toEqual({ applied: true, entry: 'approval', note: '已批准该请求。' })
      expect(settleApproval).toHaveBeenCalledWith(expect.objectContaining({
        operationId: 'approval:prop-mem-1',
        bindingId: 'binding-web-1',
        proposalId: 'prop-mem-1',
        expectedVersion: 1,
        decision: 'approved',
        reason: 'owner approved in desktop console',
      }))
      expect(decideProposal).not.toHaveBeenCalled()
      expect(reconcileMemory).toHaveBeenCalledWith(30)
      expect(reconcileWiki).toHaveBeenCalledWith(30)

      const kernelRes = await consoleSvc.decideApproval('ray-kernel', 'kernel-1', 'rejected', '')
      expect(kernelRes.applied).toBe(true)
      expect(applyOwnerKernelDecision).toHaveBeenCalledWith('kernel-1', 'rejected', 'owner:desktop:console')

      const missingRes = await consoleSvc.decideApproval('policy', 'non-existent', 'approved', '')
      expect(missingRes.applied).toBe(false)
    } finally {
      await ctx.fiber.dispose()
    }
  })

  it('falls back to assistantPolicy.decideProposal when Delivery outbox has not enqueued the card yet', async () => {
    const ctx = new Context()
    await ctx.plugin(TypertRegistry)
    const decideProposal = vi.fn(() => ({ status: 'rejected', version: 2 }))
    ctx.provide('assistantPolicy' as never, {
      listPendingProposals: () => [],
      getProposal: () => ({
        proposalId: 'prop-wiki-1',
        principal: 'web/browser/local/owner',
        status: 'pending',
        version: 1,
        expiresAt: Date.now() + 60_000,
        diffHash: 'b'.repeat(64),
        summary: '更新 Wiki 页面',
      }),
      decideProposal,
    } as never)

    const consoleSvc = new OwnerConsoleService(ctx, { feishuAppId: '' })
    try {
      const res = await consoleSvc.decideApproval('policy', 'prop-wiki-1', 'rejected', '暂无必要写入')
      expect(res).toEqual({ applied: true, entry: 'approval', note: '已拒绝该请求。' })
      expect(decideProposal).toHaveBeenCalledWith({
        proposalId: 'prop-wiki-1',
        principal: 'web/browser/local/owner',
        expectedVersion: 1,
        decision: 'rejected',
        reason: '暂无必要写入',
      })
    } finally {
      await ctx.fiber.dispose()
    }
  })
})
