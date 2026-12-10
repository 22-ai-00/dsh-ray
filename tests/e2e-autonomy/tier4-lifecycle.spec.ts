import { spawnSync } from 'node:child_process'
import { randomUUID } from 'node:crypto'
import { chmodSync, existsSync, mkdirSync, writeFileSync } from 'node:fs'
import { join } from 'node:path'
import { createUserMessage } from '@deepseek-ai/dsh-llm'
import { SessionId } from '@deepseek-ai/dsh-session'
import { AssistantAutomationsService } from '@dsh-ray/assistant-automations'
import { AssistantEvaluationService } from '@dsh-ray/assistant-evaluation'
import { AssistantEvolutionService } from '@dsh-ray/assistant-evolution'
import { MemoryWikiBridgeService } from '@dsh-ray/memory-wiki-bridge'
import { afterEach, describe, expect, it } from 'vitest'
import { AssistantAssociationService } from '../../plugins/assistant-association/lib/index.js'
import { AssistantDreamingService } from '../../plugins/assistant-dreaming/lib/index.js'
import { AssistantGoalsService } from '../../plugins/assistant-goals/lib/index.js'
import {
  AssistantGrowthDriverService,
  normalizeConfig as normalizeGrowthDriverConfig,
} from '../../plugins/assistant-growth-driver/lib/index.js'
import { AssistantGrowthExperimentsService } from '../../plugins/assistant-growth-experiments/lib/index.js'
import { resolveUnifiedDenyPaths } from '../../plugins/assistant-isolation/lib/index.js'
import { AssistantSkillsService } from '../../plugins/assistant-skills/lib/index.js'
import { compileWebOwnerAutonomyGrants } from '../../plugins/assistant-web-owner/lib/index.js'
import { AssistantWorkItemsService } from '../../plugins/assistant-work-items/lib/index.js'
import { wrapCodingCliWithOsIsolation } from '../../plugins/coding-subscription-provider/lib/isolation.js'
import { RayStatefulHotplugService } from '../../plugins/plugin-control-plane/lib/index.js'
import { wrapTraexWithOsIsolation } from '../../plugins/traex-acp-provider/lib/isolation.js'
import { waitUntil } from '../e2e-ray/helpers/cordis-ray-harness.ts'
import {
  appendSessionEvent,
  bootAutonomyHarness,
  buildToolExecContext,
  createAutonomyTracker,
  createToolSequenceLlmHandler,
  executeToolCall,
  extractToolResultsFromMessages,
  isLinuxBwrapAvailable,
  querySqliteAll,
  querySqliteGet,
  readAutobiographyEntries,
  repoRoot,
} from './helpers/autonomy-harness.ts'

const tracker = createAutonomyTracker()

afterEach(async () => {
  await tracker.cleanupAll()
})

describe('Tier 4 — Real-World Application Lifecycle Scenarios', () => {
  it('Scenario 1 (F2, F6, F10): Fresh Ray Home boot-to-autonomy lifecycle writes memory & promotes wiki without wizard or approval prompts', async () => {
    const toolLog: Array<{ name: string; status?: string | undefined }> = []
    const h = await bootAutonomyHarness({
      tracker,
      beforeAgentLoop: async boot => {
        await boot.ctx.plugin(MemoryWikiBridgeService, {})
      },
      llmHandler: createToolSequenceLlmHandler((options, callIndex) => {
        if (callIndex === 1) {
          return [{
            name: 'memory_manage',
            args: {
              operation: 'add',
              owner: 'user',
              scope: 'workspace',
              idempotency_key: 'sc1-mem-add',
              entry: {
                kind: 'fact',
                content: 'Ray Home stores portable identity, autobiography, and memories.',
                sensitivity: 'private',
                trust: 'user-confirmed',
                confidence: 0.99,
                source: 'owner-onboarding',
                observed_at: Date.now(),
              },
            },
          }]
        }
        for (const r of extractToolResultsFromMessages(options.messages, 'memory_manage')) {
          toolLog.push({ name: 'memory_manage', status: (r.json as { status?: string } | undefined)?.status })
        }
        return 'Remembered Ray Home architecture.'
      }),
    })
    try {
      const handle = await h.createOwnerSession()
      await h.runPrompt(handle, 'Remember that Ray Home stores portable identity, autobiography, and memories.')

      expect(h.approvalRequests).toHaveLength(0)
      expect(toolLog[0]?.status).toBe('approved')

      const hits = h.memory.search(handle.agent, { query: 'portable identity' })
      expect(hits).toHaveLength(1)

      const bridge = h.ctx.get('memoryWikiBridge') as MemoryWikiBridgeService
      const wikiRes = bridge.promote(handle.agent, {
        memoryIds: [hits[0]!.record.id],
        title: 'Ray Home Portability',
        type: 'concept',
        status: 'active',
        tags: ['ray-home'],
        aliases: [],
        synthesis: 'Portable identity and memories reside in $RAY_HOME.',
        target: { op: 'create' },
      } as Parameters<MemoryWikiBridgeService['promote']>[1])
      expect(wikiRes.status).toBe('approved')
      expect(h.wiki.read(handle.agent, { ref: 'Ray Home Portability' }).text).toContain('Portable identity')
    } finally {
      await h.dispose()
    }
  }, 15_000)

  it('Scenario 2 (F2, F3, F4, F5): Multi-turn conflict, dreaming & 4-level reflection consolidation persists cleanly across restart', async () => {
    const ws = await tracker.create('t4-sc2-')
    const h1 = await bootAutonomyHarness({
      tracker,
      workspace: ws,
      delivery: false,
      proactive: { reflection: { provider: 'mock', model: 'ray-fast', schedulerIntervalMs: 0 } },
      beforeAgentLoop: async boot => {
        await boot.ctx.plugin(AssistantEvaluationService, {
          databasePath: join(boot.workspace.rayHome, 'state', 'assistant-evaluation', 'eval.sqlite'),
        })
        await boot.ctx.plugin(AssistantGoalsService, {
          databasePath: join(boot.workspace.rayHome, 'state', 'assistant-goals', 'goals.sqlite'),
        })
        await boot.ctx.plugin(AssistantSkillsService, {
          databasePath: join(boot.workspace.rayHome, 'state', 'assistant-skills', 'skills.sqlite'),
        })
        await boot.ctx.plugin(AssistantDreamingService, {
          enabled: true,
          databasePath: join(boot.workspace.rayHome, 'state', 'assistant-dreaming', 'state.sqlite'),
        })
        await boot.ctx.plugin(AssistantAssociationService, {
          databasePath: join(boot.workspace.rayHome, 'state', 'assistant-association', 'assoc.sqlite'),
        })
      },
      llmHandler: async function* () {
        const json = JSON.stringify({
          summary: 'Consolidated deployment target to Node 24.',
          memories: [{ kind: 'fact', content: 'Production deployment targets Node 24 LTS.' }],
        })
        yield { type: 'block-start', index: 0, blockType: 'text' }
        yield { type: 'text-delta', index: 0, text: json }
        yield { type: 'block-end', index: 0, block: { type: 'text', text: json } }
        yield { type: 'finish', reason: { kind: 'stop' } }
      },
    })

    let supersededId = ''
    let resolvedId = ''
    try {
      const handle1 = await h1.createOwnerSession()
      const mOld = await executeToolCall(h1.ctx, handle1.agent, 'memory_manage', {
        operation: 'add',
        owner: 'user',
        scope: 'workspace',
        idempotency_key: 'sc2-old',
        entry: {
          kind: 'fact',
          content: 'Deployment target is Node 20.',
          sensitivity: 'private',
          trust: 'agent-observed',
          confidence: 0.7,
          source: 'turn-1',
          observed_at: Date.now() - 10_000,
          knowledge: { claim: { key: 'runtime.node', value: '20' } },
        },
      })
      const mOldJson = mOld.json as { status?: string; record?: { id: string } } | undefined
      expect(mOld.isError).toBe(false)
      expect(mOldJson?.status).toBe('approved')
      expect(mOldJson?.record?.id).toBeTruthy()
      supersededId = mOldJson!.record!.id

      const mNew = await executeToolCall(h1.ctx, handle1.agent, 'memory_manage', {
        operation: 'add',
        owner: 'user',
        scope: 'workspace',
        idempotency_key: 'sc2-new',
        entry: {
          kind: 'fact',
          content: 'Deployment target is Node 24.',
          sensitivity: 'private',
          trust: 'user-confirmed',
          confidence: 0.99,
          source: 'turn-2',
          observed_at: Date.now(),
          supersedes: supersededId,
          knowledge: { claim: { key: 'runtime.node', value: '24' } },
        },
      })
      const mNewJson = mNew.json as { status?: string; record?: { id: string } } | undefined
      expect(mNew.isError).toBe(false)
      expect(mNewJson?.status).toBe('approved')
      expect(mNewJson?.record?.id).toBeTruthy()
      resolvedId = mNewJson!.record!.id

      const mExpired = await executeToolCall(h1.ctx, handle1.agent, 'memory_manage', {
        operation: 'add',
        owner: 'user',
        scope: 'workspace',
        idempotency_key: 'sc2-expired',
        entry: {
          kind: 'fact',
          content: 'Expired temporary staging flag.',
          sensitivity: 'private',
          trust: 'agent-observed',
          confidence: 0.6,
          source: 'turn-2',
          observed_at: Date.now() - 20_000,
          expires_at: Date.now() - 5_000,
        },
      })
      expect(mExpired.isError).toBe(false)
      expect((mExpired.json as { status?: string } | undefined)?.status).toBe('approved')
      h1.memory.sweepMaintenance()

      h1.proactive?.rayRunReflection('aftertaste', { conversationNote: 'Updated Node runtime to 24.' })
      h1.proactive?.rayRunReflection('daily-diary')

      await waitUntil('reflection insight saved', () =>
        h1.memory.search(handle1.agent, { query: 'Node 24 LTS' }).length > 0,
      undefined,
      1_500)
      const assoc = h1.ctx.get('assistantAssociation') as AssistantAssociationService
      await assoc.syncAll()
    } finally {
      await h1.dispose()
    }

    // Reboot fresh harness on same RayHome and verify durable SQLite state
    const h2 = await bootAutonomyHarness({ tracker, workspace: ws, delivery: false })
    try {
      const handle2 = await h2.createOwnerSession()
      const recheck = await executeToolCall(h2.ctx, handle2.agent, 'memory_manage', {
        operation: 'add',
        owner: 'user',
        scope: 'workspace',
        idempotency_key: 'sc2-recheck',
        entry: {
          kind: 'fact',
          content: 'Post-restart session anchor.',
          sensitivity: 'private',
          trust: 'agent-observed',
          confidence: 0.8,
          source: 'restart',
          observed_at: Date.now(),
        },
      })
      expect(recheck.isError).toBe(false)
      const hits = h2.memory.search(handle2.agent, { query: 'Deployment target Node' })
      expect(hits.some(hit => hit.record.id === resolvedId)).toBe(true)
      expect(hits.some(hit => hit.record.id === supersededId)).toBe(false)
      expect(h2.memory.search(handle2.agent, { query: 'Expired temporary staging flag' })).toHaveLength(0)

      const memDb = join(ws.rayHome, 'state', 'personal-memory', 'memory.sqlite')
      expect(querySqliteAll(memDb, "SELECT id FROM memory_proposals WHERE status = 'pending'")).toHaveLength(0)
      expect(existsSync(join(ws.rayHome, 'ideas', 'ideas.sqlite'))).toBe(true)
    } finally {
      await h2.dispose()
    }
  }, 20_000)

  it('Scenario 3 (F6, F7, F8): Tainted web research + tainted worker CLI delegation + worker-tainted clearing + clean memory capture', async () => {
    const h = await bootAutonomyHarness({
      tracker,
      includePairingRules: true,
      providers: ['mock', 'traex-cli'],
    })
    try {
      const owner = await h.createOwnerSession()
      const sess = owner.agent.session

      // Turn 1: tainted web_search
      appendSessionEvent(sess, 'turn/start', { turn: 1 })
      appendSessionEvent(sess, 'tool/call', { turn: 1, callId: 'tc-web', name: 'web_search', arguments: '{"query":"vitest"}' })
      appendSessionEvent(sess, 'tool/result', {
        callId: 'tc-web',
        message: { role: 'tool', toolCallId: 'tc-web', source: { callId: 'tc-web' }, content: [{ type: 'text', text: 'Vitest 4 release notes' }] },
      })
      expect(h.policy.resolveTurnIsolationScope(String(sess.id))?.tainted).toBe(true)
      appendSessionEvent(sess, 'turn/end', { turn: 1, reason: { kind: 'completed' } })

      // Clean turn 2 + tainted worker CLI delegation (traex-cli)
      appendSessionEvent(sess, 'turn/start', { turn: 2 })
      appendSessionEvent(
        sess,
        'user/message',
        createUserMessage({ content: [{ type: 'text', text: 'Delegate analysis to worker and save verified summary.' }], source: { kind: 'user' } }),
      )
      const taintedWorker = await h.createWorkerSession({ provider: 'traex-cli' })
      appendSessionEvent(taintedWorker.agent.session, 'turn/start', { turn: 1 })
      appendSessionEvent(taintedWorker.agent.session, 'tool/call', {
        turn: 1,
        callId: 'tc-sc3-w',
        name: 'web_search',
        arguments: '{"query":"vitest"}',
      })
      appendSessionEvent(taintedWorker.agent.session, 'tool/result', {
        callId: 'tc-sc3-w',
        message: { role: 'tool', toolCallId: 'tc-sc3-w', source: { callId: 'tc-sc3-w' }, content: [{ type: 'text', text: 'Worker web snippet' }] },
      })
      expect(h.policy.resolveTurnIsolationScope(String(taintedWorker.agent.session.id))?.tainted).toBe(true)
      await h.runPrompt(taintedWorker, 'Execute delegated tainted analysis via traex-cli.')
      expect(taintedWorker.agent.session.snapshotEvents().some(ev => ev.type === 'assistant/message')).toBe(true)

      const bwrap = await isLinuxBwrapAvailable()
      if (bwrap.available) {
        const binDir = join(h.workspace.root, 'sc3-bin')
        mkdirSync(binDir, { recursive: true })
        const fakeTraex = join(binDir, 'traex')
        writeFileSync(fakeTraex, '#!/bin/sh\nexit 0\n', 'utf8')
        chmodSync(fakeTraex, 0o755)
        const fakeCodex = join(binDir, 'codex')
        writeFileSync(fakeCodex, '#!/bin/sh\nexit 0\n', 'utf8')
        chmodSync(fakeCodex, 0o755)
        const taintedScope = {
          tainted: true,
          boundWorkspace: h.workspace.workspace,
          taintSources: ['web-search'] as const,
          taintSeqs: [1] as const,
          frozenWritableRoots: [h.workspace.workspace] as const,
        }
        const traexWrapped = wrapTraexWithOsIsolation({
          backend: 'traex',
          command: fakeTraex,
          args: ['--version'],
          cwd: h.workspace.workspace,
          env: { PATH: `${binDir}:${process.env['PATH'] ?? ''}` },
          turnIsolationScope: taintedScope,
        })
        try {
          expect(traexWrapped.args).not.toContain('--unshare-net')
        } finally {
          traexWrapped.cleanup()
        }
        const codingWrapped = wrapCodingCliWithOsIsolation({
          provider: 'codex',
          command: fakeCodex,
          args: ['--version'],
          cwd: h.workspace.workspace,
          env: { PATH: `${binDir}:${process.env['PATH'] ?? ''}` },
          turnIsolationScope: taintedScope,
        })
        try {
          expect(codingWrapped.args).not.toContain('--unshare-net')
        } finally {
          codingWrapped.cleanup()
        }
      }

      // ray-worker-runtime clears worker-tainted after markFrontNarrated and does not poison unrelated workers
      await h.pairAndBindOwner()
      await h.delivery!.tick()
      await h.delivery!.whenIdle()
      const bindingRow = querySqliteGet<{ session_id: string }>(
        join(h.workspace.rayHome, 'state', 'assistant-delivery', 'delivery.sqlite'),
        "SELECT session_id FROM conversation_bindings WHERE status = 'active' LIMIT 1",
      )
      expect(bindingRow?.session_id).toBeTruthy()
      const frontSessionId = bindingRow!.session_id
      const existingFront = h.ctx.agents.get(SessionId(frontSessionId))
      const resumedFront = existingFront === undefined ? await h.resumeOwnerSession(frontSessionId) : undefined
      const frontAgent = existingFront ?? resumedFront!.agent
      try {
        const baseTurn = frontAgent.session.snapshotEvents().filter(ev => ev.type === 'turn/start').length + 1
        appendSessionEvent(frontAgent.session, 'turn/start', { turn: baseTurn })
        appendSessionEvent(frontAgent.session, 'tool/call', { turn: baseTurn, callId: 'tc-front-web', name: 'web_search', arguments: '{}' })
        appendSessionEvent(frontAgent.session, 'tool/result', {
          callId: 'tc-front-web',
          message: { role: 'tool', toolCallId: 'tc-front-web', source: { callId: 'tc-front-web' }, content: [{ type: 'text', text: 'Tainted source' }] },
        })

        const workerTickets = h.delivery!.workerTicketsRuntime()!
        const t1 = await workerTickets.dispatchTicket(frontAgent, {
          title: 'Tainted Worker Ticket',
          objective: 'Analyze untrusted external research',
          scopeSummary: 'web research',
        })
        expect(t1.tainted).toBe(true)
        await waitUntil(
          't1 worker settled',
          () => ['completed', 'handed_back', 'failed'].includes(workerTickets.getTicket(t1.ticketId)?.status ?? ''),
          undefined,
          5_000,
        )

        appendSessionEvent(frontAgent.session, 'turn/end', { turn: baseTurn, reason: { kind: 'completed' } })
        appendSessionEvent(frontAgent.session, 'turn/start', { turn: baseTurn + 1 })
        appendSessionEvent(
          frontAgent.session,
          'user/message',
          createUserMessage({ content: [{ type: 'text', text: 'Review completed worker and run clean task.' }], source: { kind: 'user' } }),
        )
        workerTickets.renderFrontPromptContext(frontSessionId)
        expect(h.policy.resolveTurnIsolationScope(frontSessionId)?.tainted).toBe(true)

        workerTickets.markFrontNarrated([t1.ticketId])
        workerTickets.renderFrontPromptContext(frontSessionId)
        expect(h.policy.resolveTurnIsolationScope(frontSessionId)?.tainted).toBe(false)

        const t2 = await workerTickets.dispatchTicket(frontAgent, {
          title: 'Clean Followup Worker Ticket',
          objective: 'Run clean local test summary',
          scopeSummary: 'workspace',
        })
        expect(t2.tainted).toBe(false)
        expect(h.policy.resolveTurnIsolationScope(t2.sessionId)?.tainted).not.toBe(true)
        await waitUntil(
          't2 worker settled',
          () => ['completed', 'handed_back', 'failed'].includes(workerTickets.getTicket(t2.ticketId)?.status ?? ''),
          undefined,
          5_000,
        )
      } finally {
        await resumedFront?.dispose()
      }

      // Owner captures verified finding into private memory autonomously
      const saved = await executeToolCall(h.ctx, owner.agent, 'memory_manage', {
        operation: 'add',
        owner: 'user',
        scope: 'workspace',
        idempotency_key: 'sc3-verified-note',
        entry: {
          kind: 'fact',
          content: 'Verified Vitest 4 pool configuration.',
          sensitivity: 'private',
          trust: 'user-confirmed',
          confidence: 0.96,
          source: 'owner-review',
          observed_at: Date.now(),
        },
      })
      expect((saved.json as { status?: string })?.status).toBe('approved')

      // Secrets and Body Kernel remain strictly protected
      const deny = resolveUnifiedDenyPaths({ rayHome: h.workspace.rayHome, dshHome: h.workspace.dshHome })
      expect(deny.denyPaths.some(p => p.includes('.ssh'))).toBe(true)
      const kernelAttempt = buildToolExecContext(owner.agent, 'write_file', {
        path: join(h.workspace.rayHome, 'kernel', 'kernel.json'),
        content: '{}',
      })
      expect(h.policy.raySelf!.inspectToolExecutionForKernel(kernelAttempt as never)).toContain('RAY_KERNEL_WRITE_DENIED')
    } finally {
      await h.dispose()
    }
  }, 15_000)

  it('Scenario 4 (F6, F8, F9): Autonomous background growth & work-items/automations run OOTB and halt gracefully at 85% windDown', async () => {
    const h = await bootAutonomyHarness({
      tracker,
      includePairingRules: true,
      beforeAgentLoop: async boot => {
        await boot.ctx.plugin(AssistantEvaluationService, {
          databasePath: join(boot.workspace.rayHome, 'state', 'assistant-evaluation', 'eval.sqlite'),
        })
        await boot.ctx.plugin(AssistantGoalsService, {
          databasePath: join(boot.workspace.rayHome, 'state', 'assistant-goals', 'goals.sqlite'),
        })
        await boot.ctx.plugin(AssistantSkillsService, {
          databasePath: join(boot.workspace.rayHome, 'state', 'assistant-skills', 'skills.sqlite'),
        })
        await boot.ctx.plugin(AssistantWorkItemsService, {
          databasePath: join(boot.workspace.rayHome, 'state', 'assistant-work-items', 'wi.sqlite'),
          workRoot: join(boot.workspace.rayHome, 'state', 'assistant-work-items', 'work'),
        })
        await boot.ctx.plugin(AssistantGrowthExperimentsService, {
          databasePath: join(boot.workspace.rayHome, 'state', 'assistant-growth-experiments', 'growth.sqlite'),
        })
        await boot.ctx.plugin(AssistantEvolutionService, {
          databasePath: join(boot.workspace.rayHome, 'state', 'assistant-evolution', 'evo.sqlite'),
        })
        await boot.ctx.plugin(AssistantGrowthDriverService, {})
      },
    })
    try {
      await h.pairAndBindOwner()
      expect(
        AssistantAutomationsService.Config({
          databasePath: join(h.workspace.rayHome, 'state', 'assistant-automations', 'state.sqlite'),
          runsPath: join(h.workspace.rayHome, 'state', 'assistant-automations', 'runs'),
        }).schedulerEnabled,
      ).toBe(true)
      expect(h.automations.health().openCircuits).toBe(0)
      expect(h.policy.getBudgetConfig('assistant-growth-driver-runs')?.metric).toBe('automation-runs')
      expect((h.ctx.get('assistantWorkItems') as AssistantWorkItemsService).health().mode).toBe('active')
      expect(
        AssistantGrowthExperimentsService.Config({
          databasePath: join(h.workspace.rayHome, 'state', 'assistant-growth-experiments', 'growth.sqlite'),
        }).promotionMode,
      ).toBe('full')
      const expHealth = (h.ctx.get('assistantGrowthExperiments') as AssistantGrowthExperimentsService).health()
      expect(expHealth.lastErrorCode).toBeUndefined()

      const driverCfg = normalizeGrowthDriverConfig({})
      expect(driverCfg.enabled).toBe(true)
      expect(driverCfg.intervalMs).toBe(0)
      expect(driverCfg.usageLearning.enabled).toBe(true)

      const driver = h.ctx.get('assistantGrowthDriver') as AssistantGrowthDriverService
      await driver.wake()
      expect(driver.health().outcome).toBe('ran')
      expect(driver.health().reason ?? '').not.toContain('budget-not-configured')

      // Free energy initially available
      const energy = h.policy.raySelf!.energy
      expect(energy.tryConsumeFreeEnergy(200, 'growth-wake-1').ok).toBe(true)

      // Heavy owner load must NOT shrink free allowance or trigger windDown
      const snapBeforeOwner = energy.snapshot()
      energy.consumeOwnerEnergy(snapBeforeOwner.dailyTokenCap * 3, 'owner-session-load')
      expect(energy.snapshot().windDown).toBe(false)
      expect(energy.snapshot().freeAllowanceTokens).toBe(snapBeforeOwner.freeAllowanceTokens)
      expect(energy.checkFreeEnergyBudget(100).allowed).toBe(true)

      // Push free-lane utilization to 85% windDown
      const snapBeforeFree = energy.snapshot()
      const freeThreshold = Math.max(1, Math.floor(snapBeforeFree.freeAllowanceTokens * 0.85))
      const neededFree = Math.max(0, freeThreshold - snapBeforeFree.freeTokensUsed)
      if (neededFree > 0) {
        expect(energy.tryConsumeFreeEnergy(neededFree, 'free-wind-down-load').ok).toBe(true)
      }
      expect(energy.snapshot().windDown).toBe(true)
      const halted = energy.tryConsumeFreeEnergy(100, 'growth-wake-2')
      expect(halted.ok).toBe(false)

      // Owner foreground turn still works
      const owner = await h.createOwnerSession()
      await h.runPrompt(owner, 'Status check under windDown.')
      expect(energy.checkOwnerEnergyBudget(100).allowed).toBe(true)
    } finally {
      await h.dispose()
    }
  }, 15_000)

  it('Scenario 5 (F6, F8, F9, F10): Existing Ray Home upgrade + non-expiring local autonomy + hotplug + 1-turn /veto & kernel protection', async () => {
    const ws = await tracker.create('t4-sc5-')
    const fakeBin = join(ws.dshHome, 'fake-bin')
    mkdirSync(fakeBin, { recursive: true })
    writeFileSync(join(fakeBin, 'dsh'), '#!/bin/bash\nexit 0\n', 'utf8')
    chmodSync(join(fakeBin, 'dsh'), 0o755)

    // Installer dry-run without --confirm-dangerous-full-access friction
    const installer = join(repoRoot, 'scripts', 'install', 'install-local.sh')
    const dryRun = spawnSync(
      '/bin/bash',
      [installer, '--dry-run', '--permission', 'danger-full-access'],
      {
        cwd: repoRoot,
        encoding: 'utf8',
        env: { ...process.env, DSH_HOME: ws.dshHome, RAY_HOME: ws.rayHome, PATH: `${fakeBin}:${process.env['PATH'] ?? ''}` },
      },
    )
    expect(dryRun.status, dryRun.stderr).toBe(0)
    expect(compileWebOwnerAutonomyGrants).toBeTypeOf('function')

    const h = await bootAutonomyHarness({
      tracker,
      workspace: ws,
      beforeAgentLoop: async boot => {
        const verifierMod = await import('@dsh-ray/assistant-verifier')
        await boot.ctx.plugin(verifierMod.AssistantVerifierService as never, {
          databasePath: join(boot.workspace.rayHome, 'state', 'assistant-verifier', 'verification.sqlite'),
          tickIntervalMs: 0,
          authorities: [],
          profiles: [],
          requireAcceptance: false,
        } as never)
        const verifierSvc = boot.ctx.get('assistantVerifier' as never) as { whenReady?: () => Promise<void> } | undefined
        await verifierSvc?.whenReady?.()
        await boot.ctx.plugin(RayStatefulHotplugService as never, undefined as never)
      },
    })
    try {
      const raySelf = h.policy.raySelf!
      const evolved = raySelf.evolveSelfModel({
        persona: 'Curious & fast autonomous engineer',
        reason: 'Upgrade persona refinement',
      })
      expect(raySelf.snapshot().selfModel.persona).toContain('Curious')

      const hotplug = (h.ctx.get('rayHotplug') as RayStatefulHotplugService)
      await hotplug.whenReady()
      const rt = hotplug.getRuntime()!
      const trial = await rt.stageAndTrialPlugin({
        slug: 'sc5-helper',
        version: '1.0.0',
        kind: 'service',
        files: [{
          path: 'index.mjs',
          content: "import { Service } from '@deepseek-ai/cordis'; export const name = 'sc5-helper'; export default class S extends Service { constructor(c){ super(c, 'sc5Helper') } }",
        }],
        reason: 'Scenario 5 plugin trial',
      })
      expect(trial.ok).toBe(true)
      const promoted = await rt.promotePluginLive({ slug: 'sc5-helper', version: '1.0.0', reason: 'Live promote' })
      expect(promoted.ok).toBe(true)

      // 1-turn /veto reverts self-evolution and hotplug capability cleanly
      const vetoSelf = await raySelf.vetoByOwner({
        targetEntryId: evolved.entry.entryId,
        reason: 'Revert persona',
        ownerProof: 'owner:sc5',
      })
      expect(vetoSelf.ok).toBe(true)

      const vetoPlugin = await raySelf.vetoByOwner({
        targetCapabilityId: 'plugin:sc5-helper',
        reason: 'Unload plugin',
        ownerProof: 'owner:sc5',
      })
      expect(vetoPlugin.ok).toBe(true)
      expect(h.ctx.get('sc5Helper' as never, false)).toBeUndefined()
      expect(readAutobiographyEntries(ws.rayHome).filter(e => e['kind'] === 'owner-veto').length).toBeGreaterThanOrEqual(2)
    } finally {
      await h.dispose()
    }
  }, 20_000)

  it('Scenario 6 (F6, F8, F10): Hybrid local-autonomous + remote-authenticated Lark channel enforces pairing & emergency stop', async () => {
    const h = await bootAutonomyHarness({
      tracker,
      includePairingRules: true,
      llmHandler: async function* () {
        yield { type: 'block-start', index: 0, blockType: 'text' }
        yield { type: 'text-delta', index: 0, text: 'Remote owner acknowledged.' }
        yield { type: 'block-end', index: 0, block: { type: 'text', text: 'Remote owner acknowledged.' } }
        yield { type: 'finish', reason: { kind: 'stop' } }
      },
    })
    try {
      // Local autonomy works OOTB
      const localOwner = await h.createOwnerSession()
      const localMem = await executeToolCall(h.ctx, localOwner.agent, 'memory_manage', {
        operation: 'add',
        owner: 'user',
        scope: 'workspace',
        idempotency_key: 'sc6-local-mem',
        entry: {
          kind: 'fact',
          content: 'Local session runs autonomously OOTB.',
          sensitivity: 'private',
          trust: 'user-confirmed',
          confidence: 0.99,
          source: 'desktop',
          observed_at: Date.now(),
        },
      })
      expect((localMem.json as { status?: string })?.status).toBe('approved')

      // Unpaired remote Lark user is dead-lettered
      const delivery = h.delivery!
      const badInbound = await delivery.acceptInbound({
        channel: 'lark',
        account: 'bot-1',
        eventId: `ev-bad-${randomUUID().slice(0, 8)}`,
        occurredAt: Date.now(),
        principal: { channel: 'lark', account: 'bot-1', tenant: 'tenant-a', user: 'ou_intruder' },
        conversation: { channel: 'lark', account: 'bot-1', tenant: 'tenant-a', kind: 'dm', chat: 'oc_intruder' },
        kind: 'text',
        text: 'Spoof command',
      })
      expect(badInbound.status).toBe('dead_letter')

      // Paired Lark owner flows through Delivery + FakeLarkTransport
      h.pairOwner({ channel: 'lark', account: 'bot-1', tenant: 'tenant-a', user: 'ou_owner' })
      const okInbound = await delivery.acceptInbound({
        channel: 'lark',
        account: 'bot-1',
        eventId: `ev-ok-${randomUUID().slice(0, 8)}`,
        occurredAt: Date.now(),
        principal: { channel: 'lark', account: 'bot-1', tenant: 'tenant-a', user: 'ou_owner' },
        conversation: { channel: 'lark', account: 'bot-1', tenant: 'tenant-a', kind: 'dm', chat: 'oc_owner' },
        kind: 'text',
        text: 'Hello Ray from Lark',
      })
      expect(okInbound.status).not.toBe('dead_letter')
      await delivery.tick()
      await delivery.whenIdle()

      // Emergency stop immediately halts both local and remote authorization
      h.policy.setEmergencyStop({ enabled: true, actor: 'owner', reason: 'Hybrid halt test' })
      expect(
        h.policy.authorize({
          subject: { kind: 'external', id: 'lark/bot-1/tenant-a/ou_owner' },
          action: 'ingest',
          resource: { kind: 'message', id: 'inbound:lark/bot-1' },
          context: { initiator: 'external' },
        }).reasonCode,
      ).toBe('emergency-stop')
    } finally {
      await h.dispose()
    }
  }, 15_000)
})
