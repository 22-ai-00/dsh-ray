// @vitest-environment jsdom
import { Context } from '@deepseek-ai/cordis'
import { createUnpublishedSession, MemorySessionDataService } from '@deepseek-ai/dsh-agent-loop-testkit'
import SessionProjectionRegistry from '@deepseek-ai/dsh-session-projection'
import SystemPrompt, { renderPrompt } from '@deepseek-ai/dsh-system-prompt'
import { SessionId, SESSION_FORMAT_VERSION } from '@deepseek-ai/dsh-session'
import { act, createElement } from 'react'
import { createRoot } from 'react-dom/client'
import { afterEach, describe, expect, it } from 'vitest'
import { mkdtempSync, mkdirSync, rmSync } from 'node:fs'
import { tmpdir } from 'node:os'
import { join } from 'node:path'
import { checkScopedDbPath } from '../src/autonomy-setup.ts'
import { OwnerConsoleService } from '../src/service.ts'
import { RaySelfPanelCard, type ConsoleController, type ConsoleRemote } from '../src/settings-cards.ts'
import { TYPERT } from '../src/typert.ts'

const tempDirs: string[] = []

afterEach(() => {
  while (tempDirs.length > 0) {
    const dir = tempDirs.pop()!
    rmSync(dir, { recursive: true, force: true })
  }
})

describe('owner-console Ray Self integration & path fences', () => {
  it('registers typert descriptors and delegates Desktop prompt injection when assistantPolicy.raySelf is active', async () => {
    const names = TYPERT.invocations.map(m => m.method)
    expect(names).toContain('raySelfSnapshot')
    expect(names).toContain('vetoRaySelf')
    expect(names).toContain('decideRayKernelProposal')
    expect(names).toContain('importRayHome')
    expect(names).toContain('rayWorkerTickets')

    const dshHome = mkdtempSync(join(tmpdir(), 'oc-ray-dsh-'))
    const rayHome = mkdtempSync(join(tmpdir(), 'oc-ray-home-'))
    tempDirs.push(dshHome, rayHome)

    const ctx = new Context()
    await ctx.plugin(MemorySessionDataService)
    await ctx.plugin(SessionProjectionRegistry)
    await ctx.plugin(SystemPrompt)
    ctx.provide('typert' as never, { register: () => () => {} } as never)
    ctx.provide('profileContext' as never, { home: dshHome, name: 'desktop', dir: join(dshHome, 'profiles', 'desktop') } as never)
    ctx.provide('assistantPolicy' as never, {
      rayHomeDir: () => rayHome,
      raySelf: {
        snapshot: () => ({
          rayHome,
          kernel: { energy: { dailyTokenCap: 500_000, freeEnergyRatioBp: 2000 } },
          proposals: [],
          selfModel: {
            rayId: 'ray-1',
            version: 1,
            name: '文鳐',
            aliases: ['Ray', '小鳐'],
            selfSummary: '首次启动的自述',
            values: ['owner优先'],
            ideals: [{ id: 'ideal-1', title: '诚实', narrative: '永远向 owner 呈报真实证据' }],
            stageGoals: [{ id: 'g1', title: '建家', completionCriteria: '完成 P1', status: 'active' as const }],
            interests: [{ id: 'i1', topic: '架构', weight: 0.8, lastActiveAt: 1 }],
          },
          recentAutobiography: [{
            entryId: 'e1',
            timestamp: 1,
            kind: 'bootstrap',
            summary: '首次苏醒',
            reason: 'first-boot',
          }],
          missingCredentials: [],
        }),
        vetoByOwner: async () => ({
          ok: true,
          vetoedEntryId: 'e2',
          selfModel: { name: '文鳐' },
          autobiographyEntry: { summary: 'Owner 否决生效' },
        }),
        applyOwnerKernelDecision: (proposalId: string, decision: 'approved' | 'rejected') => ({
          proposal: { proposalId, summary: '调整自由精力', status: decision },
        }),
        importClone: (_sourceDir: string) => ({
          ok: true as const,
          name: '文鳐',
          importedFiles: 4,
          missingCredentials: [{ id: 'feishu-secret', service: 'feishu', label: '飞书密钥', required: true }],
        }),
      },
    } as never)

    const svc = new OwnerConsoleService(ctx, { feishuAppId: '' })
    await svc.registerAssistantSession('desktop-session-1', true)
    expect(svc.ownsAssistantSession('desktop-session-1')).toBe(true)
    expect(svc.ownsAssistantSession('other-session')).toBe(false)

    // When raySelf is active, owner-console suppresses its duplicate wenyao persona section
    await new Promise(resolve => setTimeout(resolve, 10))
    const session = await createUnpublishedSession(ctx, {
      id: SessionId('desktop-session-1'),
      header: {
        version: SESSION_FORMAT_VERSION,
        id: SessionId('desktop-session-1'),
        createdAt: 1,
        isSeeded: false,
        cwd: dshHome,
        agentPreset: 'standard',
      },
    })
    const assembly = await ctx.systemPrompt.assemble({ scope: { id: session.id, session } as never })
    expect(renderPrompt(assembly)).not.toContain('owner-console:wenyao-persona')

    const snap = await svc.raySelfSnapshot()
    expect(snap.active).toBe(true)
    expect(snap.selfModel?.name).toBe('文鳐')
    expect(snap.selfModel?.ideals).toHaveLength(1)

    const vetoRes = await svc.vetoRaySelf('', '', '恢复原名')
    expect(vetoRes.applied).toBe(true)

    const proposalRes = await svc.decideRayKernelProposal('prop-1', 'approved')
    expect(proposalRes.applied).toBe(true)

    const importRes = await svc.importRayHome(rayHome)
    expect(importRes.applied).toBe(true)
    expect(importRes.note).toContain('飞书密钥')

    await ctx.fiber.restart()
  })

  it('allows configured Ray Home DB paths while blocking unconfigured external DB escapes', () => {
    const root = mkdtempSync(join(tmpdir(), 'oc-fence-'))
    tempDirs.push(root)
    const dshHome = join(root, 'dsh')
    const rayHome = join(root, 'external-disk', 'ray')
    const rogueDir = join(root, 'rogue')
    mkdirSync(join(dshHome, 'profiles', 'desktop'), { recursive: true })
    mkdirSync(join(rayHome, 'state'), { recursive: true })
    mkdirSync(rogueDir, { recursive: true })

    const insideRay = checkScopedDbPath(join(rayHome, 'state', 'memory.sqlite'), dshHome, rayHome)
    expect(insideRay.scoped).toBe(true)

    const outsideBoth = checkScopedDbPath(join(rogueDir, 'leak.sqlite'), dshHome, rayHome)
    expect(outsideBoth.scoped).toBe(false)
  })

  it('renders RaySelfPanelCard with ideals, stage goals, proposals, and veto controls', async () => {
    ;(globalThis as unknown as { IS_REACT_ACT_ENVIRONMENT?: boolean }).IS_REACT_ACT_ENVIRONMENT = true
    const vetoCalls: string[] = []
    const remote: ConsoleRemote = {
      status: async () => ({ ok: false }),
      trendSnapshots: async () => ({ ok: false }),
      intakeAgreement: async () => ({ ok: false }),
      intakeAgreementHistory: async () => ({ ok: false }),
      configureFeishu: async () => ({ ok: false }),
      configureTraex: async () => ({ ok: false }),
      configureBundle: async () => ({ ok: false }),
      setBundleEnabled: async () => ({ ok: false }),
      setPluginEnabled: async () => ({ ok: false }),
      installProjectBundle: async () => ({ ok: false }),
      removeProjectBundle: async () => ({ ok: false }),
      raySelfSnapshot: async () => ({
        ok: true,
        value: {
          active: true,
          rayHome: '/Volumes/External/ray',
          selfModel: {
            rayId: 'ray-ui-1',
            version: 2,
            name: '文鳐',
            aliases: ['Ray'],
            selfSummary: '一个独立自主的个人助手',
            values: ['owner优先'],
            ideals: [{ id: 'id-1', title: '助人自强', narrative: '持续帮主人省心' }],
            stageGoals: [{ id: 'g-1', title: '完成记忆沉淀', completionCriteria: '0 丢失', status: 'active' }],
            interests: [],
          },
          recentAutobiography: [{
            entryId: 'auto-1',
            timestamp: 1000,
            kind: 'bootstrap',
            summary: '初次在 /Volumes/External/ray 启动',
            reason: 'init',
          }],
          pendingProposals: [{
            proposalId: 'prop-99',
            section: 'energy',
            summary: '调整自由时间占比',
            reason: '更多探索时间',
            proposedAt: 1000,
            status: 'pending',
          }],
          missingCredentials: [],
          energy: { dailyTokenCap: 100_000, freeEnergyRatioBp: 2000 },
        },
      }),
      vetoRaySelf: async (_e, _c, reason) => {
        vetoCalls.push(reason)
        return { ok: true, value: { applied: true, entry: 'assistant-policy', note: 'vetoed' } }
      },
      rayWorkerTickets: async () => ({
        ok: true,
        value: {
          active: true,
          tickets: [{
            ticketId: 'tkt_demo_1',
            sessionId: 'ray_worker_1',
            title: '并发调研架构',
            status: 'running',
            sourceChannel: 'lark',
            usedTokens: 420,
            updatedAt: 1000,
          }],
        },
      }),
      rayGrowthReport: async () => ({
        ok: true,
        value: {
          active: true,
          energy: {
            dayKey: '2026-11-28',
            dailyTokenCap: 100_000,
            freeEnergyRatioBp: 2000,
            ownerTokensUsed: 12_000,
            freeTokensUsed: 800,
            freeAllowanceTokens: 20_000,
            freeRemainingTokens: 19_200,
            windDown: false,
          },
          ownerService: {
            totalOwnerTasks: 15,
            correctionCount: 1,
            correctionRate: 0.0667,
            repeatRequestCount: 0,
            repeatRequestRate: 0,
            verifiedPassCount: 14,
            totalTokens: 12_800,
            avgLatencyMs: 920,
            newlyRegressedCount: 0,
            persistentGapCount: 2,
          },
          proactiveValue: {
            surfacedCount: 3,
            acceptedCount: 2,
            acceptanceRate: 0.6667,
            annoyedCount: 0,
            annoyanceRate: 0,
            selfCapabilityInvocations: 4,
          },
          ideaPool: {
            pooledCount: 2,
            exploredCount: 1,
            naturalMentionCount: 1,
            proposeWorkCount: 0,
            acceptedCount: 2,
            annoyedCount: 0,
            dailyNaturalMentionCap: 3,
          },
          selfGoals: {
            trustLevel: 'low-self-reported',
            note: '低信任自评，不等同客观成长证明',
            activeGoalsCount: 2,
            idealsCount: 2,
          },
        },
      }),
    }
    const ctrl = {
      remote,
      busy: false,
      run: async (action: () => Promise<unknown>) => { await action() },
    } as unknown as ConsoleController

    const container = document.createElement('div')
    document.body.appendChild(container)
    const root = createRoot(container)
    await act(async () => {
      root.render(createElement(RaySelfPanelCard, { ctrl, remote }))
    })
    await act(async () => {
      await new Promise(resolve => setTimeout(resolve, 10))
    })

    expect(container.textContent).toContain('文鳐自我模型与 Ray Home')
    expect(container.textContent).toContain('/Volumes/External/ray')
    expect(container.textContent).toContain('助人自强')
    expect(container.textContent).toContain('完成记忆沉淀')
    expect(container.textContent).toContain('prop-99')
    expect(container.textContent).toContain('并发调研架构')
    expect(container.textContent).toContain('内核成长度量与精力账本')
    expect(container.textContent).toContain('Owner 对话不限额 · 自主自由精力每日 20000 tokens（基准 100000 × 20%）')
    expect(container.textContent).toContain('Owner 12000（不限额） · 自由精力 800/20000 tokens')
    expect(container.textContent).toContain('low-self-reported')
    expect(container.textContent).toContain('newly_regressed')

    const buttons = [...container.querySelectorAll('button')]
    const vetoBtn = buttons.find(b => b.textContent?.includes('1 轮推翻最近演化'))
    expect(vetoBtn).toBeDefined()
    await act(async () => { vetoBtn!.click() })
    expect(vetoCalls).toHaveLength(1)

    await act(async () => { root.unmount() })
    container.remove()
  })

  it('rejects subagent, delegationDepth, internal memory sessions, and non-owner/revoked Delivery bindings in ownsAssistantSession and isAuthorizedOwnerAgent', async () => {
    const dshHome = mkdtempSync(join(tmpdir(), 'oc-owner-iso-dsh-'))
    tempDirs.push(dshHome)
    const ctx = new Context()
    ctx.provide('typert' as never, { register: () => () => {} } as never)
    ctx.provide('profileContext' as never, { home: dshHome, name: 'desktop', dir: join(dshHome, 'profiles', 'desktop') } as never)
    ctx.provide('assistantDelivery' as never, {
      hasNonOwnerOrRevokedBinding: (id: string) => id === 'linked-desktop' || id === 'revoked-desktop',
      canRequestRestart: () => false,
    } as never)

    const svc = new OwnerConsoleService(ctx, { feishuAppId: '' })
    await svc.registerAssistantSession('desktop-valid', true)
    await svc.registerAssistantSession('linked-desktop', true)
    await svc.registerAssistantSession('revoked-desktop', true)
    await svc.registerAssistantSession('memory-extract-oc', true)
    await svc.registerAssistantSession('memory-review-oc', true)
    await svc.registerAssistantSession(' Memory-Extract-1 ', true)
    await svc.registerAssistantSession('MEMORY-REVIEW-1', true)

    expect(svc.ownsAssistantSession('desktop-valid')).toBe(true)
    expect(svc.ownsAssistantSession('linked-desktop')).toBe(false)
    expect(svc.ownsAssistantSession('revoked-desktop')).toBe(false)
    expect(svc.ownsAssistantSession('memory-extract-oc')).toBe(false)
    expect(svc.ownsAssistantSession('memory-review-oc')).toBe(false)
    expect(svc.ownsAssistantSession(' Memory-Extract-1 ')).toBe(false)
    expect(svc.ownsAssistantSession('MEMORY-REVIEW-1')).toBe(false)

    const isAuth = (svc as unknown as { isAuthorizedOwnerAgent: (a: unknown) => boolean }).isAuthorizedOwnerAgent.bind(svc)
    expect(isAuth({ id: 'desktop-valid', session: { id: 'desktop-valid', header: {} } })).toBe(true)
    expect(isAuth({ id: 'desktop-valid', session: { id: 'desktop-valid', header: { delegationDepth: 0 } } })).toBe(true)
    expect(isAuth({ id: 'desktop-valid', session: { id: 'desktop-valid', header: { origin: 'subagent' } } })).toBe(false)
    expect(isAuth({ id: 'desktop-valid', session: { id: 'desktop-valid', header: { origin: 'subagent', delegationDepth: 0 } } })).toBe(false)
    expect(isAuth({ id: 'desktop-valid', session: { id: 'desktop-valid', header: { delegationDepth: 1 } } })).toBe(false)
    expect(isAuth({ id: 'linked-desktop', session: { id: 'linked-desktop', header: {} } })).toBe(false)
    expect(isAuth({ id: 'memory-extract-oc', session: { id: 'memory-extract-oc', header: {} } })).toBe(false)
    expect(isAuth({ id: ' Memory-Extract-1 ', session: { id: ' Memory-Extract-1 ', header: {} } })).toBe(false)
    expect(isAuth({ id: 'MEMORY-REVIEW-1', session: { id: 'MEMORY-REVIEW-1', header: {} } })).toBe(false)

    await ctx.fiber.restart()
  })

  it('prefers Delivery canonical owner session in assistantChatContext, excludes ray_worker_* sessions, and syncs rotation updates', async () => {
    const dshHome = mkdtempSync(join(tmpdir(), 'oc-canonical-dsh-'))
    tempDirs.push(dshHome)
    let currentCanonical = 'canon-gen-1'
    const ctx = new Context()
    ctx.provide('typert' as never, { register: () => () => {} } as never)
    ctx.provide('profileContext' as never, { home: dshHome, name: 'desktop', dir: join(dshHome, 'profiles', 'desktop') } as never)
    ctx.provide('assistantDelivery' as never, {
      ownsSession: (id: string) => id === currentCanonical,
      hasNonOwnerOrRevokedBinding: (id: string) => id === 'linked-bad' || id === 'revoked-bad',
      workerTicketsRuntime: () => ({ ownsWorkerSession: (id: string) => id === 'worker-owned-1' }),
      canonicalOwnerSession: () => ({ canonicalSessionId: currentCanonical }),
      convergeOwnerSessions: async () => ({ canonicalSessionId: currentCanonical }),
      canRequestRestart: () => false,
    } as never)

    const svc = new OwnerConsoleService(ctx, { feishuAppId: '' })
    await svc.registerAssistantSession('manual-desktop-compat', false)
    const rejectedWorker = await svc.registerAssistantSession('ray_worker_leak', true)
    expect(rejectedWorker.applied).toBe(false)
    expect(svc.ownsAssistantSession('ray_worker_leak')).toBe(false)
    expect(svc.ownsAssistantSession('worker-owned-1')).toBe(false)
    expect(svc.ownsAssistantSession('linked-bad')).toBe(false)
    expect(svc.ownsAssistantSession('canon-gen-1')).toBe(true)

    const snap1 = await svc.assistantChatContext()
    expect(snap1.activeSessionId).toBe('canon-gen-1')
    expect(snap1.knownSessionIds).toContain('canon-gen-1')
    expect(snap1.knownSessionIds).toContain('manual-desktop-compat')

    currentCanonical = 'canon-gen-2'
    ctx.emit('assistant-delivery/canonical-session-updated' as never, { canonicalSessionId: 'canon-gen-2' } as never)
    const snap2 = await svc.assistantChatContext()
    expect(snap2.activeSessionId).toBe('canon-gen-2')
    expect(svc.ownsAssistantSession('canon-gen-2')).toBe(true)

    await ctx.fiber.restart()
  })
})
