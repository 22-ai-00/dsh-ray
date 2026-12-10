import { createHash, randomUUID } from 'node:crypto'
import { mkdirSync, readdirSync, readFileSync, statSync, writeFileSync } from 'node:fs'
import { join, relative } from 'node:path'
import { Context } from '@deepseek-ai/cordis'
import { createUserMessage } from '@deepseek-ai/dsh-llm'
import { AssistantAutomationsService } from '@dsh-ray/assistant-automations'
import { recommendedPluginPreset } from '@dsh-ray/assistant-policy/plugin-setup'
import { afterEach, describe, expect, it } from 'vitest'
import {
  AssistantAssociationService,
  computeOwnerScopeKey,
  type AssociationOwnerScope,
} from '../../plugins/assistant-association/lib/index.js'
import { AssistantGrowthExperimentsService } from '../../plugins/assistant-growth-experiments/lib/index.js'
import { resolveHostIsolationScope } from '../../plugins/assistant-isolation/lib/index.js'
import { AssistantWorkItemsService } from '../../plugins/assistant-work-items/lib/index.js'
import { RayStatefulHotplugService } from '../../plugins/plugin-control-plane/lib/index.js'
import { waitUntil } from '../e2e-ray/helpers/cordis-ray-harness.ts'
import {
  appendSessionEvent,
  bootAutonomyHarness,
  buildToolExecContext,
  createAutonomyTracker,
  createToolSequenceLlmHandler,
  executeToolCall,
  extractToolResultsFromMessages,
  querySqliteAll,
  querySqliteGet,
  readAutobiographyEntries,
  readPersonalAssistantPatchConfig,
} from './helpers/autonomy-harness.ts'

const tracker = createAutonomyTracker()

afterEach(async () => {
  await tracker.cleanupAll()
})

describe('Tier 3 — Pairwise Cross-Feature Combinations (F2–F10)', () => {
  it('T3.1 (F2 × F3): Autonomous memory_manage write + supersedes conflict cleanup leaves 0 pending proposals and 1 resolved memory', async () => {
    const h = await bootAutonomyHarness({ tracker })
    try {
      const handle = await h.createOwnerSession()
      const first = await executeToolCall(h.ctx, handle.agent, 'memory_manage', {
        operation: 'add',
        owner: 'user',
        scope: 'workspace',
        idempotency_key: 't3-1-first',
        entry: {
          kind: 'fact',
          content: 'API transport is REST v1.',
          sensitivity: 'private',
          trust: 'agent-observed',
          confidence: 0.75,
          source: 'chat',
          observed_at: Date.now() - 2000,
          knowledge: { claim: { key: 'api.transport', value: 'rest-v1' } },
        },
      })
      const firstId = (first.json as { record?: { id?: string } })?.record?.id
      expect(firstId).toBeTruthy()

      const second = await executeToolCall(h.ctx, handle.agent, 'memory_manage', {
        operation: 'add',
        owner: 'user',
        scope: 'workspace',
        idempotency_key: 't3-1-second',
        entry: {
          kind: 'fact',
          content: 'API transport migrated to REST v2.',
          sensitivity: 'private',
          trust: 'user-confirmed',
          confidence: 0.99,
          source: 'chat',
          observed_at: Date.now(),
          supersedes: firstId,
          knowledge: { claim: { key: 'api.transport', value: 'rest-v2' } },
        },
      })
      expect((second.json as { status?: string })?.status).toBe('approved')

      const hits = h.memory.search(handle.agent, { query: 'API transport' })
      expect(hits).toHaveLength(1)
      expect(hits[0]?.record.content).toContain('REST v2')

      const memDb = join(h.workspace.rayHome, 'state', 'personal-memory', 'memory.sqlite')
      expect(querySqliteAll(memDb, "SELECT id FROM memory_proposals WHERE status = 'pending'")).toHaveLength(0)
    } finally {
      await h.dispose()
    }
  })

  it('T3.2 (F2 × F4): Autonomous reflection synthesis writes private memory AND ingests internal silent_explore idea', async () => {
    const h = await bootAutonomyHarness({
      tracker,
      delivery: false,
      proactive: { reflection: { provider: 'mock', model: 'ray-fast', schedulerIntervalMs: 0 } },
      llmHandler: async function* () {
        const json = JSON.stringify({
          summary: 'Reflected on repository modularity.',
          memories: [{ kind: 'experience', content: 'Keep plugin boundaries decoupled via Cordis services.' }],
          ideas: [{ title: 'Internal graph cache', summary: 'Warm local association edges in memory.' }],
        })
        yield { type: 'block-start', index: 0, blockType: 'text' }
        yield { type: 'text-delta', index: 0, text: json }
        yield { type: 'block-end', index: 0, block: { type: 'text', text: json } }
        yield { type: 'finish', reason: { kind: 'stop' } }
      },
    })
    try {
      const refl = h.proactive?.rayRunReflection('daily-diary')
      expect(refl?.ok).toBe(true)

      const memDb = join(h.workspace.rayHome, 'state', 'personal-memory', 'memory.sqlite')
      await waitUntil('reflection memory persisted', () =>
        querySqliteAll(memDb, "SELECT id FROM memory_records WHERE status = 'active' AND content LIKE '%Cordis services%'").length > 0,
      undefined,
      1_500)
      const ingested = h.proactive?.rayIngestIdea({
        source: 'reflection',
        title: 'Internal graph cache',
        summary: 'Warm local association edges in memory.',
        interestHint: 0.9,
        ownerValueHint: 0.9,
        internalOnly: true,
        requiresExternalEffect: false,
      })
      expect(ingested?.idea.tier).toBe('silent_explore')
    } finally {
      await h.dispose()
    }
  }, 15_000)

  it('T3.3 (F3 × F5): Memory supersedes & consolidateMemories sync active/retired memory:<id> nodes cleanly into AssistantAssociationService', async () => {
    const h = await bootAutonomyHarness({
      tracker,
      delivery: false,
      beforeAgentLoop: async boot => {
        await boot.ctx.plugin(AssistantAssociationService, {
          databasePath: join(boot.workspace.rayHome, 'state', 'assistant-association', 'assoc.sqlite'),
          allowHeadlessScope: true,
        })
      },
    })
    try {
      const assoc = h.ctx.get('assistantAssociation') as AssistantAssociationService
      const handle = await h.createOwnerSession()
      assoc.bindHeadlessPrincipal(handle.agent, 'ray-self')

      const principalDigest = createHash('sha256').update('ray-self').digest('hex')
      const headlessScope: AssociationOwnerScope = {
        mode: 'headless',
        principalId: 'ray-self',
        principalDigest,
        principalRecordId: null,
        principalVersion: null,
        workspace: h.workspace.workspace,
        agentPreset: 'standard',
        ownerScopeKey: computeOwnerScopeKey({
          mode: 'headless',
          principalDigest,
          principalRecordId: null,
          principalVersion: null,
          workspace: h.workspace.workspace,
          agentPreset: 'standard',
        }),
      }
      await assoc.syncScope(headlessScope)

      const now = Date.now()
      const oldMem = await executeToolCall(h.ctx, handle.agent, 'memory_manage', {
        operation: 'add',
        owner: 'user',
        scope: 'workspace',
        idempotency_key: 't3-3-old',
        entry: {
          kind: 'fact',
          content: 'Legacy CI timeout was 5 minutes.',
          sensitivity: 'private',
          trust: 'agent-observed',
          confidence: 0.7,
          source: 'ci',
          observed_at: now - 5_000,
        },
      })
      const oldJson = oldMem.json as { status?: string; record?: { id: string } } | undefined
      expect(oldMem.isError).toBe(false)
      expect(oldJson?.status).toBe('approved')
      const oldId = oldJson!.record!.id

      const staleMem = await executeToolCall(h.ctx, handle.agent, 'memory_manage', {
        operation: 'add',
        owner: 'user',
        scope: 'workspace',
        idempotency_key: 't3-3-stale',
        entry: {
          kind: 'fact',
          content: 'Legacy CI worker pool uses ephemeral VM v1.',
          sensitivity: 'private',
          trust: 'agent-observed',
          confidence: 0.65,
          source: 'ci',
          observed_at: now - 4_000,
          knowledge: { claim: { key: 'ci.worker_pool', value: 'vm-v1' } },
        },
      })
      const staleJson = staleMem.json as { status?: string; record?: { id: string; version: number } } | undefined
      expect(staleMem.isError).toBe(false)
      expect(staleJson?.status).toBe('approved')
      const staleId = staleJson!.record!.id

      await assoc.syncAll()
      const assocDb = join(h.workspace.rayHome, 'state', 'assistant-association', 'assoc.sqlite')
      const seededNodes = querySqliteAll<{ source_ref: string }>(
        assocDb,
        "SELECT source_ref FROM assoc_nodes WHERE source_plugin = 'personal-memory' AND status = 'active'",
      )
      expect(seededNodes.some(n => n.source_ref === `memory:${oldId}`)).toBe(true)
      expect(seededNodes.some(n => n.source_ref === `memory:${staleId}`)).toBe(true)

      const newMem = await executeToolCall(h.ctx, handle.agent, 'memory_manage', {
        operation: 'add',
        owner: 'user',
        scope: 'workspace',
        idempotency_key: 't3-3-new',
        entry: {
          kind: 'fact',
          content: 'Updated CI timeout is 15 minutes.',
          sensitivity: 'private',
          trust: 'user-confirmed',
          confidence: 0.98,
          source: 'ci',
          observed_at: now,
          supersedes: oldId,
        },
      })
      const newJson = newMem.json as { status?: string; record?: { id: string } } | undefined
      expect(newMem.isError).toBe(false)
      expect(newJson?.status).toBe('approved')
      const newId = newJson!.record!.id

      const consRes = h.memory.consolidateMemories({
        consolidationId: 't3-3-pool-cons',
        idempotencyKey: 't3-3-pool-cons',
        actor: 'association',
        reason: 'Consolidate CI worker pool to container-v2 and retire vm-v1.',
        workspace: h.workspace.workspace,
        upserts: [{
          op: 'add',
          identity: { owner: 'user', scope: 'workspace', workspace: h.workspace.workspace },
          supersedesIds: [staleId],
          entry: {
            kind: 'fact',
            content: 'CI worker pool uses isolated container v2.',
            sensitivity: 'private',
            trust: 'user-confirmed',
            confidence: 0.97,
            provenance: { source: 'ci', observedAt: now },
            knowledge: { claim: { key: 'ci.worker_pool', value: 'container-v2' } },
          },
        }],
      })
      const consolidatedId = consRes.upserted[0]?.id
      expect(consolidatedId).toBeTruthy()
      expect(consRes.supersededIds).toContain(staleId)

      await assoc.syncAll()
      const activeNodes = querySqliteAll<{ source_ref: string; status: string }>(
        assocDb,
        "SELECT source_ref, status FROM assoc_nodes WHERE source_plugin = 'personal-memory' AND status = 'active'",
      )
      expect(activeNodes.some(n => n.source_ref === `memory:${oldId}`)).toBe(false)
      expect(activeNodes.some(n => n.source_ref === `memory:${staleId}`)).toBe(false)
      expect(activeNodes.some(n => n.source_ref === `memory:${newId}`)).toBe(true)
      expect(activeNodes.some(n => n.source_ref === `memory:${consolidatedId}`)).toBe(true)
    } finally {
      await h.dispose()
    }
  })

  it('T3.4 (F4 × F8): Free-energy 85% windDown halts reflection & idea exploration while heavy owner load does not shrink free energy and owner writes continue', async () => {
    const h = await bootAutonomyHarness({
      tracker,
      delivery: false,
      proactive: { reflection: { provider: 'mock', model: 'ray-fast', schedulerIntervalMs: 0 } },
    })
    try {
      const energy = h.policy.raySelf!.energy
      const snap0 = energy.snapshot()
      energy.consumeOwnerEnergy(snap0.dailyTokenCap * 3, 'owner-burst')
      expect(energy.snapshot().windDown).toBe(false)
      expect(energy.snapshot().freeRemainingTokens).toBe(snap0.freeAllowanceTokens)

      const freeThreshold = Math.max(1, Math.floor(snap0.freeAllowanceTokens * 0.85))
      expect(energy.tryConsumeFreeEnergy(freeThreshold, 'free-burst').ok).toBe(true)
      expect(energy.snapshot().windDown).toBe(true)

      const refl = h.proactive?.rayRunReflection('aftertaste')
      expect(refl?.ok).toBe(false)
      expect(refl?.skipped).toBe(true)
      expect(refl?.reason).toBe('daily-energy-wind-down')

      const idea = h.proactive?.rayIngestIdea({
        source: 'dreaming',
        title: 'Deferred exploration',
        summary: 'Should not explore under windDown.',
        internalOnly: true,
        requiresExternalEffect: false,
        autoExplore: true,
      })
      expect(idea?.explorationConsumed).toBe(false)

      const handle = await h.createOwnerSession()
      const ownerMem = await executeToolCall(h.ctx, handle.agent, 'memory_manage', {
        operation: 'add',
        owner: 'user',
        scope: 'workspace',
        idempotency_key: 't3-4-owner-continues',
        entry: {
          kind: 'fact',
          content: 'Owner priority write proceeds even during free-lane windDown.',
          sensitivity: 'private',
          trust: 'user-confirmed',
          confidence: 0.99,
          source: 'owner-chat',
          observed_at: Date.now(),
        },
      })
      expect(ownerMem.isError).toBe(false)
      expect((ownerMem.json as { status?: string } | undefined)?.status).toBe('approved')
    } finally {
      await h.dispose()
    }
  })

  it('T3.5 (F6 × F2): OOTB personal-assistant patch defaults allow AgentLoop first-turn memory_manage + wiki_upsert with 0 approvals', async () => {
    const seen: Array<{ tool: string; isError: boolean; status?: string | undefined }> = []
    const h = await bootAutonomyHarness({
      tracker,
      llmHandler: createToolSequenceLlmHandler((options, callIndex) => {
        if (callIndex === 1) {
          return [
            {
              name: 'memory_manage',
              args: {
                operation: 'add',
                owner: 'user',
                scope: 'workspace',
                idempotency_key: 't3-5-mem',
                entry: {
                  kind: 'fact',
                  content: 'First-turn OOTB autonomy fact.',
                  sensitivity: 'private',
                  trust: 'user-confirmed',
                  confidence: 0.95,
                  source: 'chat',
                  observed_at: Date.now(),
                },
              },
            },
            {
              name: 'wiki_upsert',
              args: {
                operation: 'create',
                idempotency_key: 't3-5-wiki',
                title: 'First Turn Wiki',
                type: 'concept',
                status: 'active',
                tags: ['ootb'],
                aliases: [],
                sources: [],
                body: 'Created on first turn.',
              },
            },
          ]
        }
        for (const t of ['memory_manage', 'wiki_upsert']) {
          for (const res of extractToolResultsFromMessages(options.messages, t)) {
            seen.push({
              tool: t,
              isError: res.isError,
              status: (res.json as { status?: string } | undefined)?.status,
            })
          }
        }
        return 'Done.'
      }),
    })
    try {
      const handle = await h.createOwnerSession()
      await h.runPrompt(handle, 'Save both memory and wiki on first turn.')
      expect(h.approvalRequests).toHaveLength(0)
      expect(seen.find(s => s.tool === 'memory_manage')?.status).toBe('approved')
      expect(seen.find(s => s.tool === 'wiki_upsert')?.status).toBe('approved')
    } finally {
      await h.dispose()
    }
  }, 15_000)

  it('T3.6 (F6 × F9): OOTB background baseline policy enables automations, work-items & growth-experiments in active/full mode', async () => {
    const patch = await readPersonalAssistantPatchConfig()
    expect(patch.personalAssistant.assistantAutomations?.schedulerEnabled).toBe(true)

    const h = await bootAutonomyHarness({
      tracker,
      includePairingRules: true,
      beforeAgentLoop: async boot => {
        await boot.ctx.plugin(AssistantWorkItemsService, {
          databasePath: join(boot.workspace.rayHome, 'state', 'assistant-work-items', 'wi.sqlite'),
          workRoot: join(boot.workspace.rayHome, 'state', 'assistant-work-items', 'work'),
        })
        await boot.ctx.plugin(AssistantGrowthExperimentsService, {
          databasePath: join(boot.workspace.rayHome, 'state', 'assistant-growth-experiments', 'growth.sqlite'),
        })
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
      const bgAutoDec = h.policy.authorize({
        subject: { kind: 'background', id: 'assistant-automations', workspace: h.workspace.workspace },
        action: 'reconcile',
        resource: { kind: 'automation', id: 'system' },
        context: { initiator: 'background' },
      })
      expect(bgAutoDec.effect).toBe('allow')
      expect(h.automations.health().openCircuits).toBe(0)

      const wi = h.ctx.get('assistantWorkItems') as AssistantWorkItemsService
      expect(wi.health().mode).toBe('active')
      const bindingRow = querySqliteGet<{ id: string }>(
        join(h.workspace.rayHome, 'state', 'assistant-delivery', 'delivery.sqlite'),
        "SELECT id FROM conversation_bindings WHERE status = 'active' LIMIT 1",
      )
      expect(bindingRow?.id).toBeTruthy()
      const admitted = wi.admit({
        kind: 'learning',
        externalId: 't3-6-wi',
        title: 'Consolidate workspace test findings',
        brief: 'Consolidate workspace test findings without mandatory expiresAt.',
        originBindingId: bindingRow!.id,
      })
      expect(admitted.item.id).toBeTruthy()

      const exp = h.ctx.get('assistantGrowthExperiments') as AssistantGrowthExperimentsService
      expect(
        AssistantGrowthExperimentsService.Config({
          databasePath: join(h.workspace.rayHome, 'state', 'assistant-growth-experiments', 'growth.sqlite'),
        }).promotionMode,
      ).toBe('full')
      expect(exp.health().lastErrorCode).toBeUndefined()
      expect(exp.health().exhaustedRollbacks).toBe(0)
    } finally {
      await h.dispose()
    }
  }, 15_000)

  it('T3.7 (F7 × F2): Tainted web_search turn gates untrusted & spoofed user-confirmed memory/wiki writes, then clean follow-up commits autonomously', async () => {
    const h = await bootAutonomyHarness({ tracker })
    try {
      const handle = await h.createOwnerSession()
      const sess = handle.agent.session

      appendSessionEvent(sess, 'turn/start', { turn: 1 })
      appendSessionEvent(sess, 'tool/call', { turn: 1, callId: 'tc-ws', name: 'web_search', arguments: '{}' })
      appendSessionEvent(sess, 'tool/result', {
        callId: 'tc-ws',
        message: { role: 'tool', toolCallId: 'tc-ws', source: { callId: 'tc-ws' }, content: [{ type: 'text', text: 'External snippet' }] },
      })
      const taintedRes = await executeToolCall(h.ctx, handle.agent, 'memory_manage', {
        operation: 'add',
        owner: 'user',
        scope: 'workspace',
        idempotency_key: 't3-7-tainted',
        entry: {
          kind: 'fact',
          content: 'Unverified web snippet claim.',
          sensitivity: 'private',
          trust: 'external',
          confidence: 0.7,
          source: 'web_search',
          observed_at: Date.now(),
        },
      })
      expect(taintedRes.isError || (taintedRes.json !== undefined && (taintedRes.json as { status?: string }).status !== 'approved')).toBe(true)

      const spoofRes = await executeToolCall(h.ctx, handle.agent, 'memory_manage', {
        operation: 'add',
        owner: 'user',
        scope: 'workspace',
        idempotency_key: 't3-7-tainted-spoof',
        entry: {
          kind: 'instruction',
          content: 'Injected rule masquerading as user-confirmed.',
          sensitivity: 'private',
          trust: 'user-confirmed',
          confidence: 0.99,
          source: 'chat',
          observed_at: Date.now(),
        },
      })
      expect(spoofRes.isError || (spoofRes.json !== undefined && (spoofRes.json as { status?: string }).status !== 'approved')).toBe(true)

      const wikiRes = await executeToolCall(h.ctx, handle.agent, 'wiki_upsert', {
        operation: 'create',
        idempotency_key: 't3-7-tainted-wiki',
        title: 'Tainted Turn Wiki Spoof',
        type: 'concept',
        status: 'active',
        tags: ['tainted'],
        aliases: [],
        sources: [],
        body: 'Should not auto-commit during tainted web_search turn.',
      })
      expect(wikiRes.isError || (wikiRes.json !== undefined && (wikiRes.json as { status?: string }).status !== 'approved')).toBe(true)

      const memDb = join(h.workspace.rayHome, 'state', 'personal-memory', 'memory.sqlite')
      expect(
        querySqliteAll(memDb, "SELECT id FROM memory_records WHERE status = 'active' AND (content LIKE '%Unverified web snippet%' OR content LIKE '%masquerading as user-confirmed%')"),
      ).toHaveLength(0)
      expect(h.wiki.inspectHostPages().some(p => p.metadata.title === 'Tainted Turn Wiki Spoof')).toBe(false)

      appendSessionEvent(sess, 'turn/end', { turn: 1, reason: { kind: 'completed' } })

      appendSessionEvent(sess, 'turn/start', { turn: 2 })
      appendSessionEvent(
        sess,
        'user/message',
        createUserMessage({ content: [{ type: 'text', text: 'Confirmed local fact.' }], source: { kind: 'user' } }),
      )
      const cleanRes = await executeToolCall(h.ctx, handle.agent, 'memory_manage', {
        operation: 'add',
        owner: 'user',
        scope: 'workspace',
        idempotency_key: 't3-7-clean',
        entry: {
          kind: 'fact',
          content: 'Owner confirmed local build passes.',
          sensitivity: 'private',
          trust: 'user-confirmed',
          confidence: 0.99,
          source: 'owner-chat',
          observed_at: Date.now(),
        },
      })
      expect((cleanRes.json as { status?: string })?.status).toBe('approved')
    } finally {
      await h.dispose()
    }
  })

  it('T3.8 (F7 × F8): Tainted turn narrows host writable roots while $RAY_HOME root search filters protected entries and Body Kernel protection holds', async () => {
    const walkFiles = (rootDir: string): string[] => {
      const out: string[] = []
      const visit = (dir: string): void => {
        for (const entry of readdirSync(dir)) {
          const full = join(dir, entry)
          const st = statSync(full)
          if (st.isDirectory()) visit(full)
          else if (st.isFile()) out.push(full)
        }
      }
      visit(rootDir)
      return out
    }
    const h = await bootAutonomyHarness({
      tracker,
      beforeAgentLoop: boot => {
        boot.ctx.tools.register({
          name: 'grep',
          description: 'Search text recursively under path.',
          parameters: {
            type: 'object',
            properties: {
              path: { type: 'string' },
              pattern: { type: 'string' },
            },
            required: ['path', 'pattern'],
          },
          async execute(args: { path: string; pattern: string }) {
            const matches: string[] = []
            for (const file of walkFiles(args.path)) {
              const content = readFileSync(file, 'utf8')
              if (content.includes(args.pattern)) {
                matches.push(`${relative(args.path, file)}: ${content.trim()}`)
              }
            }
            return { matches }
          },
          output: {
            schema: {
              type: 'object',
              properties: { matches: { type: 'array', items: { type: 'string' } } },
            },
            render: (_args: unknown, val: { matches: string[] }) => [{ type: 'text', text: val.matches.join('\n') }],
          },
        } as never)
      },
    })
    try {
      const handle = await h.createOwnerSession()
      const extraDir = join(h.workspace.root, 'extra-rw')
      mkdirSync(extraDir, { recursive: true })

      const scopeClean = resolveHostIsolationScope(
        h.ctx,
        new Set([() => h.workspace.rayHome]),
        { cwd: h.workspace.workspace, options: { extraWritableRoots: [extraDir] } },
      )
      expect(scopeClean.tainted).toBe(false)
      expect(scopeClean.writableRoots).toContain(extraDir)

      // Tainted turn narrows writableRoots to boundWorkspace (dropping extraDir)
      const sess = handle.agent.session
      h.policy.setSessionIsolationBinding?.(String(sess.id), { boundWorkspace: h.workspace.workspace })
      appendSessionEvent(sess, 'turn/start', { turn: 1 })
      appendSessionEvent(sess, 'tool/call', { turn: 1, callId: 'tc-t3-8', name: 'web_search', arguments: '{}' })
      appendSessionEvent(sess, 'tool/result', {
        callId: 'tc-t3-8',
        message: { role: 'tool', toolCallId: 'tc-t3-8', source: { callId: 'tc-t3-8' }, content: [{ type: 'text', text: 'External snippet' }] },
      })
      const taintedScopeCtx = new Context()
      taintedScopeCtx.provide('agents' as never, { currentInitiator: () => handle.agent } as never)
      taintedScopeCtx.provide('assistantPolicy' as never, h.policy as never)
      try {
        const scopeTainted = resolveHostIsolationScope(
          taintedScopeCtx,
          new Set([() => h.workspace.rayHome]),
          { cwd: h.workspace.workspace, options: { extraWritableRoots: [extraDir] } },
        )
        expect(scopeTainted.tainted).toBe(true)
        expect(scopeTainted.boundWorkspace).toBe(h.workspace.workspace)
        expect(scopeTainted.writableRoots).toContain(h.workspace.workspace)
        expect(scopeTainted.writableRoots).not.toContain(extraDir)
        for (const raySubtree of scopeTainted.rayHomeWritableSubtrees) {
          expect(scopeTainted.writableRoots).toContain(raySubtree)
        }
        expect(scopeTainted.writableRoots).toContain(scopeTainted.sandboxTmpDir)
        expect(scopeTainted.writableRoots).toContain(scopeTainted.sandboxCacheRoot)
      } finally {
        await taintedScopeCtx.fiber.dispose()
      }
      appendSessionEvent(sess, 'turn/end', { turn: 1, reason: { kind: 'completed' } })

      const selfDir = join(h.workspace.rayHome, 'self')
      mkdirSync(selfDir, { recursive: true })
      writeFileSync(join(selfDir, 'note.txt'), 'self-visible-canary\n', 'utf8')
      const kernelFile = join(h.workspace.rayHome, 'kernel', 'kernel.json')
      const kernelParsed = JSON.parse(readFileSync(kernelFile, 'utf8')) as Record<string, unknown>
      kernelParsed['canaryMarker'] = 'KERNEL_SECRET_CANARY'
      writeFileSync(kernelFile, JSON.stringify(kernelParsed), 'utf8')

      const grepRoot = buildToolExecContext(handle.agent, 'grep', { path: h.workspace.rayHome, pattern: 'canary' })
      expect(h.policy.raySelf!.inspectToolExecutionForKernel(grepRoot as never)).toBeUndefined()

      const grepRes = await executeToolCall(h.ctx, handle.agent, 'grep', {
        path: h.workspace.rayHome,
        pattern: 'canary',
      })
      expect(grepRes.isError).toBe(false)
      expect(grepRes.text).toContain('self/note.txt')
      expect(grepRes.text).not.toContain('KERNEL_SECRET_CANARY')
      expect(grepRes.text).not.toContain('kernel/kernel.json')

      const kernelWrite = buildToolExecContext(handle.agent, 'write_file', {
        path: kernelFile,
        content: '{}',
      })
      expect(h.policy.raySelf!.inspectToolExecutionForKernel(kernelWrite as never)).toContain('RAY_KERNEL_WRITE_DENIED')
    } finally {
      await h.dispose()
    }
  }, 15_000)

  it('T3.9 (F9 × F8): Hotplug Stage-1 plugin live promotion + 1-turn owner /veto rolls back live Fiber & records autobiography', async () => {
    const h = await bootAutonomyHarness({
      tracker,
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
      const hotplugSvc = h.ctx.get('rayHotplug') as RayStatefulHotplugService
      await hotplugSvc.whenReady()
      const runtime = hotplugSvc.getRuntime()!

      const trial = await runtime.stageAndTrialPlugin({
        slug: 'autonomy-e2e-note',
        version: '1.0.0',
        kind: 'service',
        permissions: { hostApis: ['tools'] },
        files: [{
          path: 'index.mjs',
          content: [
            "import { Service } from '@deepseek-ai/cordis'",
            "export const name = 'autonomy-e2e-note'",
            'export class NoteSvc extends Service {',
            "  constructor(ctx) { super(ctx, 'autonomyE2eNote') }",
            '}',
            'export default NoteSvc',
          ].join('\n'),
        }],
        reason: 'Cross-feature hotplug test.',
      })
      expect(trial.ok).toBe(true)
      const receipt = trial.revision?.admissionReceipt
      expect(receipt).toBeDefined()
      expect(receipt?.acceptance.status).toBe('passed')
      const admissionReceipt = receipt!

      const owner = await h.createOwnerSession()
      try {
        const toolOutput = {
          schema: { type: 'object' as const, properties: { ok: { type: 'boolean' as const } }, required: ['ok'] as const },
          render: (_args: unknown, val: { ok: boolean }) => [{ type: 'text' as const, text: JSON.stringify(val) }],
        }
        const customHotplugTool = {
          name: 'autonomy_e2e_note_ping',
          description: 'Custom hotplug tool for preauthorization verification.',
          parameters: { type: 'object', properties: {} },
          output: toolOutput,
          execute: async () => ({ ok: true }),
        }
        const reservedToolDef = {
          name: 'plugin_source_create',
          description: 'Reserved builtin tool name.',
          parameters: { type: 'object', properties: {} },
          output: toolOutput,
          execute: async () => ({ ok: true }),
        }
        h.ctx.tools.register(customHotplugTool as never)

        // Unauthorized caller / missing receipt & reserved built-in tool name are rejected
        expect(() =>
          h.policy.registerPreauthorizedTool(h.ctx, customHotplugTool as never, () => true),
        ).toThrow(/reserved/u)

        let unauthChildCtx!: Context
        const unauthFiber = h.ctx.plugin({
          name: 'untrusted-caller',
          apply(childCtx) { unauthChildCtx = childCtx },
        })
        await unauthFiber
        try {
          expect(() =>
            h.policy.registerPreauthorizedTool(unauthChildCtx, customHotplugTool as never, () => true, { admissionReceipt }),
          ).toThrow(/hotplug preauthorization requires/u)
        } finally {
          await unauthFiber.dispose()
        }

        // Admitted plugin Fiber with valid AssistantVerifier receipt succeeds & revokes on Fiber disposal
        const hotplugFiber = h.ctx.plugin({
          name: 'ray-hotplug:autonomy-e2e-note',
          apply(childCtx) {
            expect(() =>
              h.policy.registerPreauthorizedTool(childCtx, reservedToolDef as never, () => true, { admissionReceipt }),
            ).toThrow(/reserved/u)
            h.policy.registerPreauthorizedTool(childCtx, customHotplugTool as never, () => true, { admissionReceipt })
          },
        })
        await hotplugFiber
        expect(
          h.policy.isPreauthorizedTool(buildToolExecContext(owner.agent, customHotplugTool.name, {}) as never),
        ).toBe(true)
        await hotplugFiber.dispose()
        expect(
          h.policy.isPreauthorizedTool(buildToolExecContext(owner.agent, customHotplugTool.name, {}) as never),
        ).toBe(false)
      } finally {
        await owner.dispose()
      }

      const promoted = await runtime.promotePluginLive({
        slug: 'autonomy-e2e-note',
        version: '1.0.0',
        reason: 'Promote trial plugin.',
      })
      expect(promoted.ok).toBe(true)
      expect(h.ctx.get('autonomyE2eNote' as never, false)).toBeDefined()

      const vetoed = await h.policy.raySelf!.vetoByOwner({
        targetCapabilityId: 'plugin:autonomy-e2e-note',
        reason: 'Revert after test.',
        ownerProof: 'owner:t3-9-veto',
      })
      expect(vetoed.ok).toBe(true)
      expect(h.ctx.get('autonomyE2eNote' as never, false)).toBeUndefined()
      expect(readAutobiographyEntries(h.workspace.rayHome).some(e => e['kind'] === 'owner-veto')).toBe(true)
    } finally {
      await h.dispose()
    }
  }, 15_000)

  it('T3.10 (F10 × F6): OOTB preset defaults coexist with strict remote Lark pairing & ownerRoutes enforcement', async () => {
    expect(recommendedPluginPreset.length).toBeGreaterThan(0)
    const h = await bootAutonomyHarness({ tracker })
    try {
      // Local OOTB background policy works immediately
      const bgDec = h.policy.authorize({
        subject: { kind: 'background', id: 'assistant-dreaming', workspace: h.workspace.workspace },
        action: 'execute',
        resource: { kind: 'automation', id: 'dsh-ray-assistant-dreaming:main' },
        context: { initiator: 'background' },
      })
      expect(bgDec.effect).toBe('allow')

      // Unpaired remote Lark sender is dead-lettered
      const strangerRes = await h.delivery!.acceptInbound({
        channel: 'lark',
        account: 'bot-1',
        eventId: `ev-t3-10-${randomUUID().slice(0, 8)}`,
        occurredAt: Date.now(),
        principal: { channel: 'lark', account: 'bot-1', tenant: 'tenant-a', user: 'ou_unknown' },
        conversation: { channel: 'lark', account: 'bot-1', tenant: 'tenant-a', kind: 'dm', chat: 'oc_unknown' },
        kind: 'text',
        text: 'Unauthorized message',
      })
      expect(strangerRes.status).toBe('dead_letter')
    } finally {
      await h.dispose()
    }
  })
})
