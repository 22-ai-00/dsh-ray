import { createHash, randomUUID } from 'node:crypto'
import { existsSync, readFileSync } from 'node:fs'
import { join } from 'node:path'
import { AssistantEvaluationService } from '@dsh-ray/assistant-evaluation'
import type { MemoryLearningOwner } from '@dsh-ray/assistant-growth-contract'
import { MemoryWikiBridgeService } from '@dsh-ray/memory-wiki-bridge'
import { PersonalMemoryService } from '@dsh-ray/personal-memory'
import { PreferenceLearningService } from '@dsh-ray/preference-learning'
import { afterEach, describe, expect, it } from 'vitest'
import {
  AssistantAssociationService,
  computeOwnerScopeKey,
  normalizeAssociationDreamingConfig,
  normalizeConfig as normalizeAssociationConfig,
  type AssociationOwnerScope,
} from '../../plugins/assistant-association/lib/index.js'
import {
  AssistantDreamingService,
  buildDreamMaterial,
  normalizeConfig as normalizeDreamingConfig,
  runDreamAgent,
} from '../../plugins/assistant-dreaming/lib/index.js'
import { AssistantGoalsService } from '../../plugins/assistant-goals/lib/index.js'
import { AssistantMemoryLearningService } from '../../plugins/assistant-memory-learning/lib/index.js'
import { resolveServiceIntakeEvaluation } from '../../plugins/assistant-proactive/lib/index.js'
import { AssistantSkillsService } from '../../plugins/assistant-skills/lib/index.js'
import { MemoryReviewRuntime } from '../../plugins/assistant-verifier/lib/memory-review.js'
import { AssistantWorkItemsService } from '../../plugins/assistant-work-items/lib/index.js'
import { waitUntil } from '../e2e-ray/helpers/cordis-ray-harness.ts'
import {
  bootAutonomyHarness,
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

describe('Tier 1 — F2: Approval-Free Trusted Memory, Wiki & Preference Writes', () => {
  it('F2.1 ships personal-assistant cordis.patch.yml and PersonalMemory Config with autonomous approvalMode default (not delivery-required)', async () => {
    const patch = await readPersonalAssistantPatchConfig()
    expect(patch.personalAssistant.personalMemory?.approvalMode).not.toBe('delivery-required')

    const parsed = PersonalMemoryService.Config({})
    expect(parsed.approvalMode).not.toBe('delivery-required')
  })

  it('F2.2 commits untainted foreground private memory_manage add immediately with 0 pending proposals and 0 approval prompts', async () => {
    const toolResults: Array<{ isError: boolean; json: unknown }> = []
    const h = await bootAutonomyHarness({
      tracker,
      llmHandler: createToolSequenceLlmHandler((options, callIndex) => {
        if (callIndex === 1) {
          return [{
            name: 'memory_manage',
            args: {
              operation: 'add',
              owner: 'user',
              scope: 'workspace',
              idempotency_key: 'f2-2-add-fact',
              entry: {
                kind: 'fact',
                content: 'Project uses pnpm workspace with strict ESM exports.',
                sensitivity: 'private',
                trust: 'user-confirmed',
                confidence: 0.95,
                source: 'owner-chat',
                observed_at: Date.now(),
              },
            },
          }]
        }
        toolResults.push(...extractToolResultsFromMessages(options.messages, 'memory_manage'))
        return 'Saved memory directly.'
      }),
    })
    try {
      const handle = await h.createOwnerSession()
      await h.runPrompt(handle, 'Please remember that this project uses pnpm workspace with strict ESM exports.')

      expect(h.approvalRequests).toHaveLength(0)
      expect(toolResults.length).toBeGreaterThanOrEqual(1)
      expect(toolResults[0]?.isError).toBe(false)
      const result = toolResults[0]?.json as { status?: string; record?: { id?: string; content?: string } } | undefined
      expect(result?.status).toBe('approved')
      expect(result?.record?.id).toBeTruthy()

      const memDb = join(h.workspace.rayHome, 'state', 'personal-memory', 'memory.sqlite')
      const pending = querySqliteAll<{ id: string }>(
        memDb,
        "SELECT id FROM memory_proposals WHERE status = 'pending'",
      )
      expect(pending).toHaveLength(0)

      const hits = h.memory.search(handle.agent, { query: 'pnpm workspace strict ESM' })
      expect(hits.some(hit => hit.record.content.includes('pnpm workspace'))).toBe(true)
    } finally {
      await h.dispose()
    }
  })

  it('F2.3 commits untainted private memory_manage replace and remove directly without pending approval cards', async () => {
    const h = await bootAutonomyHarness({ tracker, delivery: false })
    try {
      const handle = await h.createOwnerSession()
      const now = Date.now()
      const addRes = await executeToolCall(h.ctx, handle.agent, 'memory_manage', {
        operation: 'add',
        owner: 'user',
        scope: 'workspace',
        idempotency_key: 'f2-3-seed',
        entry: {
          kind: 'fact',
          content: 'Build runner uses Node 22.',
          sensitivity: 'private',
          trust: 'agent-observed',
          confidence: 0.9,
          source: 'session',
          observed_at: now - 1000,
        },
      })
      const addJson = addRes.json as { status?: string; record?: { id: string; version: number } } | undefined
      expect(addRes.isError).toBe(false)
      expect(addJson?.status).toBe('approved')
      const memId = addJson!.record!.id
      const v1 = addJson!.record!.version

      const repRes = await executeToolCall(h.ctx, handle.agent, 'memory_manage', {
        operation: 'replace',
        owner: 'user',
        scope: 'workspace',
        idempotency_key: 'f2-3-replace',
        memory_id: memId,
        expected_version: v1,
        entry: {
          kind: 'fact',
          content: 'Build runner upgraded to Node 24.',
          sensitivity: 'private',
          trust: 'user-confirmed',
          confidence: 0.98,
          source: 'session',
          observed_at: now,
        },
      })
      const repJson = repRes.json as { status?: string; record?: { id: string; version: number; content: string } } | undefined
      expect(repRes.isError).toBe(false)
      expect(repJson?.status).toBe('approved')
      expect(repJson?.record?.content).toContain('Node 24')

      const remRes = await executeToolCall(h.ctx, handle.agent, 'memory_manage', {
        operation: 'remove',
        owner: 'user',
        scope: 'workspace',
        idempotency_key: 'f2-3-remove',
        memory_id: memId,
        expected_version: repJson!.record!.version,
      })
      const remJson = remRes.json as { status?: string } | undefined
      expect(remRes.isError).toBe(false)
      expect(remJson?.status).toBe('approved')

      const memDb = join(h.workspace.rayHome, 'state', 'personal-memory', 'memory.sqlite')
      const pending = querySqliteAll<{ id: string }>(
        memDb,
        "SELECT id FROM memory_proposals WHERE status = 'pending'",
      )
      expect(pending).toHaveLength(0)
      expect(h.memory.search(handle.agent, { query: 'Node 24' })).toHaveLength(0)
    } finally {
      await h.dispose()
    }
  })

  it('F2.4 commits untainted wiki_upsert and memory-wiki-bridge promote/pin autonomously without approval blocking', async () => {
    const toolResults: Array<{ isError: boolean; json: unknown }> = []
    const h = await bootAutonomyHarness({
      tracker,
      beforeAgentLoop: async boot => {
        await boot.ctx.plugin(MemoryWikiBridgeService, {})
      },
      llmHandler: createToolSequenceLlmHandler((options, callIndex) => {
        if (callIndex === 1) {
          return [{
            name: 'wiki_upsert',
            args: {
              operation: 'create',
              idempotency_key: 'f2-4-wiki-create',
              title: 'Autonomous Architecture Note',
              type: 'concept',
              status: 'active',
              tags: ['autonomy', 'architecture'],
              aliases: ['Auto Arch'],
              sources: [],
              body: 'Private knowledge writes commit cleanly without manual approval.',
            },
          }]
        }
        toolResults.push(...extractToolResultsFromMessages(options.messages, 'wiki_upsert'))
        return 'Wiki created.'
      }),
    })
    try {
      const handle = await h.createOwnerSession()
      await h.runPrompt(handle, 'Create a wiki page for Autonomous Architecture Note.')

      expect(h.approvalRequests).toHaveLength(0)
      const upsertJson = toolResults[0]?.json as { status?: string; page?: { metadata?: { id?: string } } } | undefined
      expect(upsertJson?.status).toBe('approved')
      const pageId = upsertJson?.page?.metadata?.id
      expect(pageId).toBeTruthy()

      const memAdd = await executeToolCall(h.ctx, handle.agent, 'memory_manage', {
        operation: 'add',
        owner: 'user',
        scope: 'workspace',
        idempotency_key: 'f2-4-mem-source',
        entry: {
          kind: 'fact',
          content: 'Monorepo enforces oxlint zero-warning checks.',
          sensitivity: 'private',
          trust: 'user-confirmed',
          confidence: 0.95,
          source: 'chat',
          observed_at: Date.now(),
        },
      })
      const memAddJson = memAdd.json as { status?: string; record?: { id: string } } | undefined
      expect(memAdd.isError).toBe(false)
      expect(memAddJson?.status).toBe('approved')

      const bridge = h.ctx.get('memoryWikiBridge') as MemoryWikiBridgeService
      const promoteRes = bridge.promote(handle.agent, {
        memoryIds: [memAddJson!.record!.id],
        principal: 'ray-self',
        title: 'Lint Contract',
        type: 'decision',
        status: 'active',
        tags: ['lint'],
        aliases: [],
        synthesis: 'All code must pass oxlint with zero warnings.',
        target: { op: 'create' },
      })
      expect(promoteRes.status).toBe('approved')

      const pinRes = bridge.pin(handle.agent, {
        wikiRef: pageId!,
        summary: 'Pinned autonomous architecture summary',
        identity: { owner: 'user', scope: 'workspace', workspace: h.workspace.workspace },
        kind: 'fact',
      } as Parameters<MemoryWikiBridgeService['pin']>[1])
      expect(pinRes.status).toBe('approved')
    } finally {
      await h.dispose()
    }
  })

  it('F2.5 exercises Delivery /feedback + multi-call preference_activate/rollback on same Agent and T2 memory.retention promotion into memory_records', async () => {
    let adjustStep = 0
    let observedReview: { hypotheses?: Array<{ hypothesisId: string; preferenceKey: string; version: number }> } | undefined
    let observedActivate: { isError: boolean; json: unknown; text: string } | undefined
    let observedRollback: { isError: boolean; json: unknown; text: string } | undefined

    const h = await bootAutonomyHarness({
      tracker,
      includePairingRules: true,
      beforeAgentLoop: async boot => {
        await boot.ctx.plugin(PreferenceLearningService, {
          databasePath: join(boot.workspace.rayHome, 'state', 'preference-learning', 'pref.sqlite'),
          minSignalsForActivation: 2,
          autonomousT1Enabled: false,
        })
      },
      llmHandler: createToolSequenceLlmHandler(options => {
        const lastRealUserText = [...options.messages]
          .reverse()
          .filter(m => m.role === 'user')
          .map(m => m.content.flatMap(b => (b.type === 'text' ? [b.text] : [])).join('\n'))
          .find(text => {
            const trimmed = text.trimStart()
            return trimmed !== '' && !trimmed.startsWith('[status ') && !trimmed.startsWith('<system-reminder>')
          }) ?? ''
        if (!lastRealUserText.includes('Adjust preferences')) {
          return 'Owner turn acknowledged.'
        }
        adjustStep += 1
        if (adjustStep === 1) {
          return [{ name: 'preference_review', args: {} }]
        }
        if (adjustStep === 2) {
          const rev = extractToolResultsFromMessages(options.messages, 'preference_review').at(-1)
          const match = rev?.text ? /\{[\s\S]*\}/u.exec(rev.text) : null
          observedReview = (rev?.json ?? (match ? JSON.parse(match[0]) : undefined)) as typeof observedReview
          const cand = observedReview?.hypotheses?.find(item => item.preferenceKey === 'response.verbosity')
          if (cand === undefined) {
            return 'No preference candidate found.'
          }
          return [{
            name: 'preference_activate',
            args: { hypothesis_id: cand.hypothesisId, expected_version: cand.version },
          }]
        }
        if (adjustStep === 3) {
          observedActivate = extractToolResultsFromMessages(options.messages, 'preference_activate').at(-1)
          const act = observedActivate?.json as { hypothesisId?: string; version?: number } | undefined
          if (!act?.hypothesisId || typeof act.version !== 'number') {
            return 'Activation did not return hypothesis.'
          }
          return [{
            name: 'preference_rollback',
            args: { hypothesis_id: act.hypothesisId, expected_version: act.version },
          }]
        }
        observedRollback = extractToolResultsFromMessages(options.messages, 'preference_rollback').at(-1)
        return 'Adjusted preferences.'
      }),
    })
    try {
      // Part A: Delivery /feedback -> T1 preference_review -> preference_activate -> preference_rollback on the SAME Agent
      await h.pairAndBindOwner()
      await h.delivery!.tick()
      await h.delivery!.whenIdle()

      const principal = { channel: 'lark', account: 'bot-1', tenant: 'tenant-a', user: 'ou_owner' } as const
      const conversation = { channel: 'lark', account: 'bot-1', tenant: 'tenant-a', kind: 'dm', chat: 'oc_owner' } as const
      for (const [idx, text] of ['/feedback too-long', '/feedback verbosity concise'].entries()) {
        await h.delivery!.acceptInbound({
          channel: 'lark',
          account: 'bot-1',
          eventId: `ev-f2-5-fb-${idx}-${randomUUID().slice(0, 6)}`,
          occurredAt: Date.now() + idx,
          principal,
          conversation,
          kind: 'command',
          text,
        })
        await h.delivery!.tick()
        await h.delivery!.whenIdle()
      }
      await h.delivery!.acceptInbound({
        channel: 'lark',
        account: 'bot-1',
        eventId: `ev-f2-5-turn-${randomUUID().slice(0, 6)}`,
        occurredAt: Date.now() + 10,
        principal,
        conversation,
        kind: 'text',
        text: 'Adjust preferences.',
      })
      await h.delivery!.tick()
      await h.delivery!.whenIdle()

      expect(observedReview).toBeDefined()
      expect(observedActivate?.isError).toBe(false)
      expect((observedActivate?.json as { effectState?: string } | undefined)?.effectState).toBe('active')
      expect(observedRollback?.isError).toBe(false)
      expect((observedRollback?.json as { effectState?: string } | undefined)?.effectState).toBe('rolled-back')

      // Part B: T2 memory.retention: 'long-term' promotion (>= 3 signals across >= 2 channels) -> memory_records directly
      const pref = h.ctx.get('assistantPreferenceLearning') as PreferenceLearningService
      const route = h.delivery!.listActiveOwnerRouteScopes()[0]!
      const sourceScope = {
        authorityId: route.authorityId,
        principalId: route.principalId,
        workspace: route.workspace,
        agentPreset: route.agentPreset,
        expectedOwner: {
          authorityHash: route.authorityHash,
          principalRecordId: route.principalRecordId,
          principalVersion: route.principalVersion,
        },
      }
      const sources = h.delivery!.listOwnerForegroundTaskSources({ ...sourceScope, limit: 20 })
      expect(sources.items.length).toBeGreaterThan(0)
      const epoch = sources.items[0]!.admissionCursor.epoch
      const baseSeq = Math.max(...sources.items.map(item => item.admissionCursor.sequence))

      const sinkReg = (h.delivery as unknown as {
        preferenceFeedbackSink?: { registration: { append(events: readonly unknown[]): unknown } }
      }).preferenceFeedbackSink?.registration
      expect(sinkReg).toBeDefined()

      const now = Date.now()
      const t2Events = (['typed-feedback', 'explicit-selection', 'typed-feedback'] as const).map((trust, idx) => ({
        scope: { workspace: h.workspace.workspace, preset: 'standard' },
        principalId: route.principalId,
        principalLineage: {
          principalRecordId: route.principalRecordId,
          principalVersion: route.principalVersion,
        },
        admissionCursor: { epoch, sequence: baseSeq + idx + 1 },
        preferenceKey: 'memory.retention',
        candidateValue: 'long-term',
        stance: 'support',
        actorTrust: 'owner-authenticated',
        interpretationTrust: trust,
        source: 'direct-owner-feedback',
        occurredAt: now + idx,
        idempotencyKey: `f2-5-t2-retention-${idx}-${randomUUID().slice(0, 6)}`,
      }))
      for (const ev of t2Events) {
        sinkReg!.append([ev])
      }

      const rec1 = pref.reconcileMemoryPromotions()
      const rec2 = pref.reconcileMemoryPromotions()
      expect(rec1.submitted + rec2.submitted).toBe(1)
      expect(rec1.projected + rec2.projected).toBe(1)

      expect(h.approvalRequests).toHaveLength(0)
      const memDb = join(h.workspace.rayHome, 'state', 'personal-memory', 'memory.sqlite')
      expect(querySqliteAll<{ id: string }>(memDb, "SELECT id FROM memory_proposals WHERE status = 'pending'")).toHaveLength(0)
      const promotedRows = querySqliteAll<{ id: string; content: string }>(
        memDb,
        "SELECT id, content FROM memory_records WHERE status = 'active' AND content LIKE '%Retain information the owner explicitly confirms for long-term memory%'",
      )
      expect(promotedRows).toHaveLength(1)
    } finally {
      await h.dispose()
    }
  }, 15_000)

  it('F2.6 rolls back personal-wiki edits in 1 turn via owner /veto (wiki:<pageId>:<rev>) and logs autobiography', async () => {
    const h = await bootAutonomyHarness({ tracker, delivery: false })
    try {
      const handle = await h.createOwnerSession()
      const created = await executeToolCall(h.ctx, handle.agent, 'wiki_upsert', {
        operation: 'create',
        idempotency_key: 'f2-6-create',
        title: 'Veto Wiki Target',
        type: 'concept',
        status: 'active',
        tags: ['veto'],
        aliases: [],
        sources: [],
        body: 'Original v1 wiki body content.',
      })
      const createdJson = created.json as { status?: string; page?: { metadata: { id: string }; revision: string } } | undefined
      expect(created.isError).toBe(false)
      expect(createdJson?.status).toBe('approved')
      const pageId = createdJson!.page!.metadata.id
      const rev1 = createdJson!.page!.revision

      const updated = await executeToolCall(h.ctx, handle.agent, 'wiki_upsert', {
        operation: 'update',
        idempotency_key: 'f2-6-update',
        page_id: pageId,
        expected_revision: rev1,
        title: 'Veto Wiki Target',
        type: 'concept',
        status: 'active',
        tags: ['veto'],
        aliases: [],
        sources: [],
        body: 'Mutated v2 wiki body content that should be reverted.',
      })
      const updatedJson = updated.json as { status?: string; page?: { revision: string } } | undefined
      expect(updated.isError).toBe(false)
      expect(updatedJson?.status).toBe('approved')
      const rev2 = updatedJson!.page!.revision
      expect(h.wiki.read(handle.agent, { ref: pageId }).text).toContain('Mutated v2 wiki body content')

      const vetoRes = await h.policy.raySelf!.vetoByOwner({
        targetCapabilityId: `wiki:${pageId}:${rev2}`,
        reason: 'Revert wiki edit',
        ownerProof: 'owner:wiki-veto',
      })
      expect(vetoRes.ok).toBe(true)

      const reverted = h.wiki.read(handle.agent, { ref: pageId }).text
      expect(reverted).toContain('Original v1 wiki body content.')
      expect(reverted).not.toContain('Mutated v2 wiki body content')
      expect(readAutobiographyEntries(h.workspace.rayHome).some(e => e['kind'] === 'owner-veto')).toBe(true)
    } finally {
      await h.dispose()
    }
  })
})

describe('Tier 1 — F3: Autonomous Memory Conflict Inference, Consolidation & Cleanup', () => {
  it('F3.1 atomically retires the superseded record when memory_manage add specifies entry.supersedes', async () => {
    const h = await bootAutonomyHarness({ tracker, delivery: false })
    try {
      const handle = await h.createOwnerSession()
      const now = Date.now()
      const first = await executeToolCall(h.ctx, handle.agent, 'memory_manage', {
        operation: 'add',
        owner: 'user',
        scope: 'workspace',
        idempotency_key: 'f3-1-old',
        entry: {
          kind: 'fact',
          content: 'Preferred package manager is npm.',
          sensitivity: 'private',
          trust: 'agent-observed',
          confidence: 0.8,
          source: 'session-1',
          observed_at: now - 10_000,
          knowledge: { claim: { key: 'pkg.manager', value: 'npm' } },
        },
      })
      const firstJson = first.json as { status?: string; record?: { id: string } } | undefined
      expect(first.isError).toBe(false)
      expect(firstJson?.status).toBe('approved')
      const oldId = firstJson!.record!.id

      const second = await executeToolCall(h.ctx, handle.agent, 'memory_manage', {
        operation: 'add',
        owner: 'user',
        scope: 'workspace',
        idempotency_key: 'f3-1-new',
        entry: {
          kind: 'fact',
          content: 'Preferred package manager is pnpm.',
          sensitivity: 'private',
          trust: 'user-confirmed',
          confidence: 0.98,
          source: 'session-2',
          observed_at: now,
          supersedes: oldId,
          knowledge: { claim: { key: 'pkg.manager', value: 'pnpm' } },
        },
      })
      const secondJson = second.json as { status?: string; record?: { id: string } } | undefined
      expect(second.isError).toBe(false)
      expect(secondJson?.status).toBe('approved')

      const memDb = join(h.workspace.rayHome, 'state', 'personal-memory', 'memory.sqlite')
      const oldRow = querySqliteAll<{ status: string }>(
        memDb,
        'SELECT status FROM memory_records WHERE id = ?',
        oldId,
      )[0]
      expect(oldRow?.status).not.toBe('active')

      const hits = h.memory.search(handle.agent, { query: 'package manager' })
      expect(hits.some(hit => hit.record.id === oldId)).toBe(false)
      expect(hits.some(hit => hit.record.id === secondJson!.record!.id)).toBe(true)
    } finally {
      await h.dispose()
    }
  })

  it('F3.2 surfaces claim disagreement and resolves conflicting claims via MemoryConsolidationPort without leaving contradictory active guidance', async () => {
    const h = await bootAutonomyHarness({ tracker, delivery: false })
    try {
      const handle = await h.createOwnerSession()
      const now = Date.now()
      const id1 = await executeToolCall(h.ctx, handle.agent, 'memory_manage', {
        operation: 'add',
        owner: 'user',
        scope: 'workspace',
        idempotency_key: 'f3-2-claim-a',
        entry: {
          kind: 'preference',
          content: 'User editor theme is light mode.',
          sensitivity: 'private',
          trust: 'agent-observed',
          confidence: 0.65,
          source: 'session-1',
          observed_at: now - 5000,
          knowledge: { claim: { key: 'editor.theme', value: 'light' } },
        },
      })
      const id1Json = id1.json as { status?: string; record?: { id: string; version: number } } | undefined
      expect(id1.isError).toBe(false)
      expect(id1Json?.status).toBe('approved')

      const id2 = await executeToolCall(h.ctx, handle.agent, 'memory_manage', {
        operation: 'add',
        owner: 'user',
        scope: 'workspace',
        idempotency_key: 'f3-2-claim-b',
        entry: {
          kind: 'preference',
          content: 'User editor theme is dark mode.',
          sensitivity: 'private',
          trust: 'user-confirmed',
          confidence: 0.98,
          source: 'session-2',
          observed_at: now,
          knowledge: { claim: { key: 'editor.theme', value: 'dark' } },
        },
      })
      const id2Json = id2.json as { status?: string; record?: { id: string; version: number } } | undefined
      expect(id2.isError).toBe(false)
      expect(id2Json?.status).toBe('approved')

      const hitsBefore = h.memory.search(handle.agent, { query: 'editor theme' })
      expect(hitsBefore.some(hit =>
        hit.disagreement?.key === 'editor.theme' && hit.disagreement.recordCount === 2,
      )).toBe(true)

      const consolidateTool = h.ctx.tools.get('memory_consolidate', handle.agent)
      expect(consolidateTool).toBeDefined()

      type ConsolidationPort = {
        inspectMemorySummary(opts?: { workspace?: string; limit?: number }): {
          records: readonly { id: string }[]
          conflicts: readonly { kind: string }[]
        }
        consolidateMemories(input: {
          consolidationId: string
          idempotencyKey: string
          actor: 'agent-tool'
          reason: string
          workspace?: string
          retire?: readonly {
            identity: { owner: 'user'; scope: 'workspace'; workspace: string }
            id: string
            expectedVersion: number
            status?: 'removed' | 'superseded'
            supersededBy?: string
          }[]
        }): unknown
      }
      const memPort = h.memory as unknown as Partial<ConsolidationPort>
      expect(typeof memPort.inspectMemorySummary).toBe('function')
      expect(typeof memPort.consolidateMemories).toBe('function')

      const summary = memPort.inspectMemorySummary!({ workspace: h.workspace.workspace, limit: 20 })
      expect(summary.conflicts.some(c =>
        c.kind === 'claim-key'
        && JSON.stringify(c).includes(id1Json!.record!.id)
        && JSON.stringify(c).includes(id2Json!.record!.id),
      )).toBe(true)

      const consolidateRes = await executeToolCall(h.ctx, handle.agent, 'memory_consolidate', {
        consolidation_id: 'f3-2-resolve-theme',
        idempotency_key: 'f3-2-resolve-theme',
        reason: 'Resolve conflicting editor.theme claims in favor of user-confirmed dark mode.',
        retire: [{
          owner: 'user',
          scope: 'workspace',
          memory_id: id1Json!.record!.id,
          expected_version: id1Json!.record!.version,
          status: 'superseded',
          superseded_by: id2Json!.record!.id,
        }],
      })
      const consolidateJson = consolidateRes.json as {
        consolidationId?: string
        retired?: Array<{ id: string; status: string }>
      } | undefined
      expect(consolidateRes.isError).toBe(false)
      expect(consolidateJson?.consolidationId).toBe('f3-2-resolve-theme')
      expect(consolidateJson?.retired?.[0]?.status).toBe('superseded')

      const hits = h.memory.search(handle.agent, { query: 'editor theme' })
      const activeThemeHits = hits.filter(hit => hit.record.knowledge?.claim?.key === 'editor.theme')
      expect(activeThemeHits).toHaveLength(1)
      expect(activeThemeHits[0]?.record.knowledge?.claim?.value).toBe('dark')
      expect(activeThemeHits[0]?.disagreement).toBeUndefined()
    } finally {
      await h.dispose()
    }
  })

  it('F3.3 atomically updates content and increments version on memory_manage replace', async () => {
    const h = await bootAutonomyHarness({ tracker, delivery: false })
    try {
      const handle = await h.createOwnerSession()
      const now = Date.now()
      const seed = await executeToolCall(h.ctx, handle.agent, 'memory_manage', {
        operation: 'add',
        owner: 'user',
        scope: 'workspace',
        idempotency_key: 'f3-3-seed',
        entry: {
          kind: 'fact',
          content: 'Database engine is SQLite WAL.',
          sensitivity: 'private',
          trust: 'agent-observed',
          confidence: 0.85,
          source: 'initial',
          observed_at: now - 1000,
        },
      })
      const seedJson = seed.json as { status?: string; record?: { id: string; version: number } } | undefined
      expect(seed.isError).toBe(false)
      expect(seedJson?.status).toBe('approved')

      const replaced = await executeToolCall(h.ctx, handle.agent, 'memory_manage', {
        operation: 'replace',
        owner: 'user',
        scope: 'workspace',
        idempotency_key: 'f3-3-replace',
        memory_id: seedJson!.record!.id,
        expected_version: seedJson!.record!.version,
        entry: {
          kind: 'fact',
          content: 'Database engine is SQLite WAL with busy_timeout=5000.',
          sensitivity: 'private',
          trust: 'user-confirmed',
          confidence: 0.99,
          source: 'refined',
          observed_at: now,
        },
      })
      const replacedJson = replaced.json as { status?: string; record?: { id: string; version: number } } | undefined
      expect(replaced.isError).toBe(false)
      expect(replacedJson?.status).toBe('approved')
      expect(replacedJson?.record?.version).toBeGreaterThan(seedJson!.record!.version)
      const hits = h.memory.search(handle.agent, { query: 'busy_timeout' })
      expect(hits).toHaveLength(1)
      expect(hits[0]?.record.id).toBe(seedJson!.record!.id)
    } finally {
      await h.dispose()
    }
  })

  it('F3.4 sweeps expired memory records on maintenance/reconcile so expired memories leave active search', async () => {
    const h = await bootAutonomyHarness({ tracker, delivery: false })
    try {
      const handle = await h.createOwnerSession()
      const now = Date.now()
      const expRes = await executeToolCall(h.ctx, handle.agent, 'memory_manage', {
        operation: 'add',
        owner: 'user',
        scope: 'workspace',
        idempotency_key: 'f3-4-expiring',
        entry: {
          kind: 'fact',
          content: 'Temporary sprint freeze ends shortly.',
          sensitivity: 'private',
          trust: 'agent-observed',
          confidence: 0.7,
          source: 'sprint-note',
          observed_at: now - 10_000,
          expires_at: now + 40,
        },
      })
      const expJson = expRes.json as { status?: string; record?: { id: string } } | undefined
      expect(expRes.isError).toBe(false)
      expect(expJson?.status).toBe('approved')
      const expId = expJson!.record!.id

      const memDb = join(h.workspace.rayHome, 'state', 'personal-memory', 'memory.sqlite')
      const beforeRows = querySqliteAll<{ status: string }>(
        memDb,
        'SELECT status FROM memory_records WHERE id = ?',
        expId,
      )
      expect(beforeRows[0]?.status).toBe('active')

      await new Promise(resolve => setTimeout(resolve, 60))
      const sweep = h.memory.sweepMaintenance()
      expect(sweep.expiredCount).toBeGreaterThanOrEqual(1)

      const hits = h.memory.search(handle.agent, { query: 'Temporary sprint freeze' })
      expect(hits).toHaveLength(0)

      const afterRows = querySqliteAll<{ status: string }>(
        memDb,
        'SELECT status FROM memory_records WHERE id = ?',
        expId,
      )
      expect(afterRows[0]?.status).not.toBe('active')
    } finally {
      await h.dispose()
    }
  })

  it('F3.5 recordReflectionMemory persists non-duplicate reflection insights and deduplicates identical content', async () => {
    const h = await bootAutonomyHarness({ tracker, delivery: false })
    try {
      const first = h.memory.recordReflectionMemory({
        content: 'Owner prefers concise root-cause diffs without extra prose.',
        kind: 'preference',
        reflectionId: 'refl-1',
      })
      expect(first).toBeDefined()
      expect(first?.kind).toBe('preference')

      const dup = h.memory.recordReflectionMemory({
        content: 'Owner prefers concise root-cause diffs without extra prose.',
        kind: 'preference',
        reflectionId: 'refl-2',
      })
      expect(dup).toBeUndefined()

      const memDb = join(h.workspace.rayHome, 'state', 'personal-memory', 'memory.sqlite')
      const rows = querySqliteAll<{ id: string }>(
        memDb,
        "SELECT id FROM memory_records WHERE status = 'active' AND content LIKE '%concise root-cause diffs%'",
      )
      expect(rows).toHaveLength(1)
    } finally {
      await h.dispose()
    }
  })

  it('F3.6 detects semantic-overlap conflict clusters without claim.key, consolidates via memory_consolidate, and rolls back via /veto', async () => {
    const h = await bootAutonomyHarness({ tracker, delivery: false })
    try {
      const handle = await h.createOwnerSession()
      const now = Date.now()
      const pg15 = await executeToolCall(h.ctx, handle.agent, 'memory_manage', {
        operation: 'add',
        owner: 'user',
        scope: 'workspace',
        idempotency_key: 'f3-6-pg15',
        entry: {
          kind: 'fact',
          content: 'Deployment database uses PostgreSQL 15 primary cluster.',
          sensitivity: 'private',
          trust: 'agent-observed',
          confidence: 0.75,
          source: 'session-1',
          observed_at: now - 5000,
        },
      })
      const pg15Json = pg15.json as { status?: string; record?: { id: string; version: number } } | undefined
      expect(pg15.isError).toBe(false)
      expect(pg15Json?.status).toBe('approved')

      const pg17 = await executeToolCall(h.ctx, handle.agent, 'memory_manage', {
        operation: 'add',
        owner: 'user',
        scope: 'workspace',
        idempotency_key: 'f3-6-pg17',
        entry: {
          kind: 'fact',
          content: 'Deployment database uses PostgreSQL 17 primary cluster.',
          sensitivity: 'private',
          trust: 'user-confirmed',
          confidence: 0.98,
          source: 'session-2',
          observed_at: now,
        },
      })
      const pg17Json = pg17.json as { status?: string; record?: { id: string; version: number } } | undefined
      expect(pg17.isError).toBe(false)
      expect(pg17Json?.status).toBe('approved')

      expect(h.ctx.tools.get('memory_consolidate', handle.agent)).toBeDefined()
      type ConsolidationPort = {
        inspectMemorySummary(opts?: { workspace?: string; limit?: number }): {
          records: readonly { id: string }[]
          conflicts: readonly { kind: string }[]
        }
        consolidateMemories(input: {
          consolidationId: string
          idempotencyKey: string
          actor: 'agent-tool'
          reason: string
          workspace?: string
          retire?: readonly {
            identity: { owner: 'user'; scope: 'workspace'; workspace: string }
            id: string
            expectedVersion: number
            status?: 'removed' | 'superseded'
            supersededBy?: string
          }[]
        }): unknown
      }
      const memPort = h.memory as unknown as Partial<ConsolidationPort>
      expect(typeof memPort.inspectMemorySummary).toBe('function')
      expect(typeof memPort.consolidateMemories).toBe('function')

      const summary = memPort.inspectMemorySummary!({ workspace: h.workspace.workspace, limit: 20 })
      expect(summary.conflicts.some(c => c.kind === 'semantic-overlap')).toBe(true)

      memPort.consolidateMemories!({
        consolidationId: 'f3-6-sem-cons',
        idempotencyKey: 'f3-6-sem-cons',
        actor: 'agent-tool',
        reason: 'Retire outdated PostgreSQL 15 primary cluster memory.',
        workspace: h.workspace.workspace,
        retire: [{
          identity: { owner: 'user', scope: 'workspace', workspace: h.workspace.workspace },
          id: pg15Json!.record!.id,
          expectedVersion: pg15Json!.record!.version,
          status: 'superseded',
          supersededBy: pg17Json!.record!.id,
        }],
      })
      const hitsAfter = h.memory.search(handle.agent, { query: 'PostgreSQL 15' })
      expect(hitsAfter.some(hit => hit.record.id === pg15Json!.record!.id)).toBe(false)

      const vetoCons = await h.policy.raySelf!.vetoByOwner({
        targetCapabilityId: 'memory-consolidation:f3-6-sem-cons',
        reason: 'Revert consolidation',
        ownerProof: 'owner:cons-veto',
      })
      expect(vetoCons.ok).toBe(true)

      const memDb = join(h.workspace.rayHome, 'state', 'personal-memory', 'memory.sqlite')
      const restored = querySqliteAll<{ status: string }>(
        memDb,
        'SELECT status FROM memory_records WHERE id = ?',
        pg15Json!.record!.id,
      )
      expect(restored[0]?.status).toBe('active')
    } finally {
      await h.dispose()
    }
  })

  it('F3.7 sweepMaintenance physically prunes tombstones and terminal proposals older than tombstoneRetentionMs/proposalRetentionMs', async () => {
    const h = await bootAutonomyHarness({
      tracker,
      delivery: false,
      memoryOverrides: { tombstoneRetentionMs: 20, proposalRetentionMs: 20 },
    })
    try {
      const handle = await h.createOwnerSession()
      const added = await executeToolCall(h.ctx, handle.agent, 'memory_manage', {
        operation: 'add',
        owner: 'user',
        scope: 'workspace',
        idempotency_key: 'f3-7-tomb-seed',
        entry: {
          kind: 'fact',
          content: 'Temporary tombstone pruning target.',
          sensitivity: 'private',
          trust: 'user-confirmed',
          confidence: 0.9,
          source: 'chat',
          observed_at: Date.now() - 1000,
        },
      })
      const addedJson = added.json as { record?: { id: string; version: number } } | undefined
      expect(addedJson?.record?.id).toBeTruthy()

      const removed = await executeToolCall(h.ctx, handle.agent, 'memory_manage', {
        operation: 'remove',
        owner: 'user',
        scope: 'workspace',
        idempotency_key: 'f3-7-tomb-remove',
        memory_id: addedJson!.record!.id,
        expected_version: addedJson!.record!.version,
      })
      expect((removed.json as { status?: string } | undefined)?.status).toBe('approved')

      // Create a terminal proposal via explicit proposal-queue API and reject it
      const prop = h.memory.propose(handle.agent, {
        idempotencyKey: 'f3-7-rejected-prop',
        principal: 'owner:local',
        mutation: {
          op: 'add',
          identity: { owner: 'user', scope: 'workspace', workspace: h.workspace.workspace },
          entry: {
            kind: 'fact',
            content: 'Rejected proposal pruning target.',
            sensitivity: 'sensitive',
            trust: 'user-confirmed',
            confidence: 0.9,
            provenance: { source: 'chat', observedAt: Date.now() },
          },
        },
      })
      expect(prop.status).toBe('pending')
      h.memory.decideProposal({
        proposalId: prop.proposalId,
        principal: 'owner:local',
        expectedVersion: prop.version,
        decision: 'rejected',
        reason: 'Test terminal proposal pruning',
      })

      await new Promise(resolve => setTimeout(resolve, 45))
      const sweep = h.memory.sweepMaintenance()
      expect(sweep.prunedTombstones).toBeGreaterThanOrEqual(1)
      expect(sweep.prunedProposals).toBeGreaterThanOrEqual(1)

      const memDb = join(h.workspace.rayHome, 'state', 'personal-memory', 'memory.sqlite')
      expect(querySqliteAll(memDb, 'SELECT id FROM memory_records WHERE id = ?', addedJson!.record!.id)).toHaveLength(0)
      expect(querySqliteAll(memDb, 'SELECT id FROM memory_proposals WHERE id = ?', prop.proposalId)).toHaveLength(0)
    } finally {
      await h.dispose()
    }
  })
})

describe('Tier 1 — F4: Dreaming & 4-Level Reflection Integration + Idea Tier Fix', () => {
  it('F4.1 runs aftertaste and daily-diary reflections under free energy and persists reflections/*.jsonl', async () => {
    const h = await bootAutonomyHarness({
      tracker,
      proactive: { reflection: { provider: 'mock', model: 'ray-fast', schedulerIntervalMs: 0 } },
    })
    try {
      const aftertaste = h.proactive?.rayRunReflection('aftertaste', {
        conversationNote: 'Discussed improving pnpm build speed.',
      })
      expect(aftertaste).toBeDefined()
      expect(aftertaste?.ok).toBe(true)

      const diary = h.proactive?.rayRunReflection('daily-diary')
      expect(diary?.ok).toBe(true)

      const aftertasteFile = join(h.workspace.rayHome, 'reflections', 'aftertaste.jsonl')
      const diaryFile = join(h.workspace.rayHome, 'reflections', 'daily-diary.jsonl')
      expect(existsSync(aftertasteFile)).toBe(true)
      expect(existsSync(diaryFile)).toBe(true)
      expect(readFileSync(aftertasteFile, 'utf8')).toContain('aftertaste')
    } finally {
      await h.dispose()
    }
  })

  it('F4.2 reflection LLM synthesis persists multi-kind memory insights autonomously without pending approvals', async () => {
    const h = await bootAutonomyHarness({
      tracker,
      delivery: false,
      proactive: { reflection: { provider: 'mock', model: 'ray-fast', schedulerIntervalMs: 0 } },
      llmHandler: async function* () {
        const json = JSON.stringify({
          summary: 'Daily reflection consolidated build workflow preference.',
          memories: [
            { kind: 'preference', content: 'Always run oxlint --deny-warnings before committing.' },
            { kind: 'experience', content: 'Keeping TMPDIR on /data00 avoids rootfs space exhaustion.' },
          ],
        })
        yield { type: 'block-start', index: 0, blockType: 'text' }
        yield { type: 'text-delta', index: 0, text: json }
        yield { type: 'block-end', index: 0, block: { type: 'text', text: json } }
        yield { type: 'usage', usage: { inputTokens: 30, outputTokens: 25, totalTokens: 55 } }
        yield { type: 'finish', reason: { kind: 'stop' } }
      },
    })
    try {
      const res = h.proactive?.rayRunReflection('daily-diary')
      expect(res?.ok).toBe(true)

      const memDb = join(h.workspace.rayHome, 'state', 'personal-memory', 'memory.sqlite')
      await waitUntil('reflection memory persisted', () => {
        const rows = querySqliteAll<{ kind: string; content: string }>(
          memDb,
          "SELECT kind, content FROM memory_records WHERE status = 'active' AND content LIKE '%oxlint --deny-warnings%'",
        )
        return rows.length > 0
      }, undefined, 1_500)

      const rows = querySqliteAll<{ kind: string; content: string }>(
        memDb,
        "SELECT kind, content FROM memory_records WHERE status = 'active' AND content LIKE '%oxlint --deny-warnings%'",
      )
      expect(rows[0]?.kind).toBe('preference')

      const pending = querySqliteAll<{ id: string }>(
        memDb,
        "SELECT id FROM memory_proposals WHERE status = 'pending'",
      )
      expect(pending).toHaveLength(0)
    } finally {
      await h.dispose()
    }
  }, 15_000)

  it('F4.2b reflection memoryActions resolves and retires an existing conflicting record via consolidateMemories', async () => {
    let staleId = ''
    let activeId = ''
    let sawConflictInPrompt = false

    const h = await bootAutonomyHarness({
      tracker,
      delivery: false,
      proactive: { reflection: { provider: 'mock', model: 'ray-fast', schedulerIntervalMs: 0 } },
      llmHandler: async function* (options) {
        const promptText = options.messages
          .flatMap(m => m.content.filter(b => b.type === 'text').map(b => b.text))
          .join('\n')
        sawConflictInPrompt = promptText.includes('local-tmp') || promptText.includes(staleId)
        const json = JSON.stringify({
          summary: 'Retired stale local-tmp build cache claim in favor of data00-cache.',
          memoryActions: [
            {
              op: 'replace',
              targetId: activeId,
              supersedesIds: [staleId],
              kind: 'fact',
              content: 'Build cache directory uses /data00/cache.',
              reason: 'User confirmed /data00/cache replaces legacy local-tmp.',
            },
          ],
        })
        yield { type: 'block-start', index: 0, blockType: 'text' }
        yield { type: 'text-delta', index: 0, text: json }
        yield { type: 'block-end', index: 0, block: { type: 'text', text: json } }
        yield { type: 'usage', usage: { inputTokens: 32, outputTokens: 28, totalTokens: 60 } }
        yield { type: 'finish', reason: { kind: 'stop' } }
      },
    })
    try {
      const handle = await h.createOwnerSession()
      const now = Date.now()
      const staleRes = await executeToolCall(h.ctx, handle.agent, 'memory_manage', {
        operation: 'add',
        owner: 'user',
        scope: 'user-global',
        idempotency_key: 'f4-2b-stale',
        entry: {
          kind: 'fact',
          content: 'Build cache directory uses legacy local-tmp.',
          sensitivity: 'private',
          trust: 'agent-observed',
          confidence: 0.7,
          source: 'session-1',
          observed_at: now - 5_000,
          knowledge: { claim: { key: 'build.cache_dir', value: 'local-tmp' } },
        },
      })
      const staleJson = staleRes.json as { record?: { id: string } } | undefined
      staleId = staleJson!.record!.id

      const activeRes = await executeToolCall(h.ctx, handle.agent, 'memory_manage', {
        operation: 'add',
        owner: 'user',
        scope: 'user-global',
        idempotency_key: 'f4-2b-active',
        entry: {
          kind: 'fact',
          content: 'Build cache directory uses /data00/cache.',
          sensitivity: 'private',
          trust: 'user-confirmed',
          confidence: 0.98,
          source: 'session-2',
          observed_at: now,
          knowledge: { claim: { key: 'build.cache_dir', value: 'data00-cache' } },
        },
      })
      activeId = (activeRes.json as { record?: { id: string } } | undefined)!.record!.id

      const refl = h.proactive?.rayRunReflection('daily-diary')
      expect(refl?.ok).toBe(true)

      const memDb = join(h.workspace.rayHome, 'state', 'personal-memory', 'memory.sqlite')
      await waitUntil(
        'F4.2b reflection memoryActions retired conflicting record',
        () => {
          const row = querySqliteGet<{ status: string }>(memDb, 'SELECT status FROM memory_records WHERE id = ?', staleId)
          return row?.status === 'superseded' || row?.status === 'removed'
        },
        undefined,
        2_000,
      )
      expect(sawConflictInPrompt).toBe(true)
      expect(querySqliteGet<{ status: string }>(memDb, 'SELECT status FROM memory_records WHERE id = ?', activeId)?.status).toBe('active')
      expect(querySqliteAll(memDb, "SELECT id FROM memory_proposals WHERE status = 'pending'")).toHaveLength(0)
    } finally {
      await h.dispose()
    }
  }, 15_000)

  it('F4.3 boots AssistantDreamingService into active state with minimal OOTB config (no 9-field wizard lock)', async () => {
    const h = await bootAutonomyHarness({
      tracker,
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
      },
    })
    try {
      const dreaming = h.ctx.get('assistantDreaming') as AssistantDreamingService | undefined
      expect(dreaming).toBeDefined()
      const health = dreaming!.health()
      expect(health.enabled).toBe(true)
      expect(health.scheduler).toBe('active')
    } finally {
      await h.dispose()
    }
  })

  it('F4.4 buildDreamMaterial reads personalMemory targets without requiring a signed adoption grant', async () => {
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
      },
    })
    try {
      await h.pairAndBindOwner()
      h.memory.recordReflectionMemory({
        content: 'Dreaming material should observe recent architectural insights.',
        kind: 'fact',
        reflectionId: 'f4-4-refl',
      })

      const routes = h.delivery!.listActiveOwnerRouteScopes()
      expect(routes.length).toBeGreaterThan(0)
      const route = routes[0]!
      const material = buildDreamMaterial({
        evaluation: h.ctx.get('assistantEvaluation') as never,
        delivery: h.delivery as never,
        goals: h.ctx.get('assistantGoals') as never,
        skills: h.ctx.get('assistantSkills') as never,
        personalMemory: h.memory as never,
        scope: {
          workspace: h.workspace.workspace,
          preset: 'standard',
          principalId: route.principalId,
          ownerRouteId: route.authorityId,
        },
        maxInputBytes: 32_768,
      })
      expect(material.items.some(item => item.kind === 'memory-summary')).toBe(true)
    } finally {
      await h.dispose()
    }
  })

  it('F4.5 routes internal ideas without external side effects to natural_mention/silent_explore instead of propose_work', async () => {
    const h = await bootAutonomyHarness({
      tracker,
      proactive: true,
    })
    try {
      const res = h.proactive?.rayIngestIdea({
        source: 'dreaming',
        title: 'Internal memory index compaction heuristic',
        summary: 'Reorganize private memory tags for faster recall without external side effects.',
        topic: 'memory optimization',
        interestHint: 0.95,
        ownerValueHint: 0.95,
        requiresExternalEffect: false,
        autoExplore: true,
      })
      expect(res).toBeDefined()
      expect(res?.idea.tier).not.toBe('propose_work')
      expect(['silent_explore', 'natural_mention']).toContain(res?.idea.tier)
      expect(res?.explorationConsumed).toBe(true)

      const mid = h.proactive?.rayIngestIdea({
        source: 'dreaming',
        title: 'Mid-score silent exploration heuristic',
        summary: 'Compact stale episodic pointers internally.',
        interestHint: 0.45,
        ownerValueHint: 0.45,
        requiresExternalEffect: false,
        autoExplore: true,
      })
      expect(mid?.idea.tier).toBe('silent_explore')
      expect(mid?.explorationConsumed).toBe(true)
    } finally {
      await h.dispose()
    }
  })

  it('F4.6 projects memory-conflict items in buildDreamMaterial and exposes dream_consolidate_memories to runDreamAgent', async () => {
    const capturedToolNames: string[] = []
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
      },
      llmHandler: async function* (options) {
        const names = options.tools?.map(t => t.name) ?? []
        for (const n of names) {
          if (!capturedToolNames.includes(n)) capturedToolNames.push(n)
        }
        const text = 'Dream cycle complete.'
        yield { type: 'block-start', index: 0, blockType: 'text' }
        yield { type: 'text-delta', index: 0, text }
        yield { type: 'block-end', index: 0, block: { type: 'text', text } }
        yield { type: 'usage', usage: { inputTokens: 15, outputTokens: 8, totalTokens: 23 } }
        yield { type: 'finish', reason: { kind: 'stop' } }
      },
    })
    try {
      await h.pairAndBindOwner()
      await h.delivery!.tick()
      await h.delivery!.whenIdle()

      const route = h.delivery!.listActiveOwnerRouteScopes()[0]!
      const handle = await h.createOwnerSession()
      const bindingRow = querySqliteGet<{ id: string }>(
        join(h.workspace.rayHome, 'state', 'assistant-delivery', 'delivery.sqlite'),
        "SELECT id FROM conversation_bindings WHERE status = 'active' LIMIT 1",
      )
      expect(bindingRow?.id).toBeTruthy()
      const unbindApproval = h.delivery!.bindAgentApprovalRoute(handle.agent, { bindingId: bindingRow!.id })
      try {
        const now = Date.now()
        const ci22 = await executeToolCall(h.ctx, handle.agent, 'memory_manage', {
          operation: 'add',
          owner: 'user',
          scope: 'workspace',
          idempotency_key: 'f4-6-ci-22',
          entry: {
            kind: 'fact',
            content: 'CI runner image uses ubuntu-22.',
            sensitivity: 'private',
            trust: 'agent-observed',
            confidence: 0.7,
            source: 'session-1',
            observed_at: now - 5000,
            knowledge: { claim: { key: 'ci.runner', value: 'ubuntu-22' } },
          },
        })
        expect(ci22.isError).toBe(false)
        expect((ci22.json as { status?: string } | undefined)?.status).toBe('approved')

        const ci24 = await executeToolCall(h.ctx, handle.agent, 'memory_manage', {
          operation: 'add',
          owner: 'user',
          scope: 'workspace',
          idempotency_key: 'f4-6-ci-24',
          entry: {
            kind: 'fact',
            content: 'CI runner image uses ubuntu-24.',
            sensitivity: 'private',
            trust: 'user-confirmed',
            confidence: 0.96,
            source: 'session-2',
            observed_at: now,
            knowledge: { claim: { key: 'ci.runner', value: 'ubuntu-24' } },
          },
        })
        expect(ci24.isError).toBe(false)
        expect((ci24.json as { status?: string } | undefined)?.status).toBe('approved')
      } finally {
        unbindApproval()
      }

      const scope = {
        workspace: h.workspace.workspace,
        preset: 'standard',
        principalId: route.principalId,
        ownerRouteId: route.authorityId,
      }
      const material = buildDreamMaterial({
        evaluation: h.ctx.get('assistantEvaluation') as never,
        delivery: h.delivery as never,
        goals: h.ctx.get('assistantGoals') as never,
        skills: h.ctx.get('assistantSkills') as never,
        personalMemory: h.memory as never,
        scope,
        maxInputBytes: 32_768,
      })
      expect(material.items.some(item => (item.kind as string) === 'memory-conflict')).toBe(true)

      const dreamCfg = normalizeDreamingConfig({
        enabled: true,
        scope,
        databasePath: join(h.workspace.rayHome, 'state', 'assistant-dreaming', 'dream-f4-6.sqlite'),
        provider: 'mock',
        model: 'ray-fast',
        budgetId: 'assistant-dreaming-runs',
        budgetAmount: 1,
      })
      await runDreamAgent({
        ctx: h.ctx,
        wakeId: `wake-f4-6-${randomUUID().slice(0, 8)}`,
        config: dreamCfg,
        model: { provider: 'mock', model: 'ray-fast', reasoningEffort: 'low' },
        scope,
        material,
        deadlineAt: Date.now() + 10_000,
        signal: new AbortController().signal,
        onSubmit: () => 0,
        onConsolidate: () => ({ consolidated: 0 }),
      })
      expect(capturedToolNames).toContain('dream_consolidate_memories')
    } finally {
      await h.dispose()
    }
  }, 15_000)

  it('F4.7 AssistantDreamingService({}) boots active with maxToolCalls=2 and end-to-end dreaming wake consolidates conflicts via evidence_refs', async () => {
    expect(AssistantDreamingService.Config({}).maxToolCalls).toBe(2)

    const ootb = await bootAutonomyHarness({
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
        await boot.ctx.plugin(AssistantDreamingService, {})
      },
    })
    try {
      const ootbDreaming = ootb.ctx.get('assistantDreaming') as AssistantDreamingService | undefined
      expect(ootbDreaming).toBeDefined()
      expect(ootbDreaming!.health().enabled).toBe(true)
      expect(ootbDreaming!.health().scheduler).toBe('active')
    } finally {
      await ootb.dispose()
    }

    const slotAnchor = Math.floor(Date.now() / 900_000) * 900_000 + 1_000
    let fakeNow = slotAnchor
    const realDateNow = Date.now
    Date.now = () => fakeNow

    let ci22Id = ''
    let ci24Id = ''
    let calledDreamConsolidate = false
    let sawEvidenceRefsSchema = false
    let sawConflictItem = false

    try {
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
          await boot.ctx.plugin(AssistantDreamingService, {
            baseIntervalMs: 900_000,
            idleMinMs: 300_000,
            runProbabilityPpm: 1_000_000,
            lotteryWindow: 500_000,
          })
        },
        llmHandler: createToolSequenceLlmHandler(options => {
          const tool = options.tools?.find(t => t.name === 'dream_consolidate_memories')
          if (tool && !calledDreamConsolidate) {
            calledDreamConsolidate = true
            const userText = options.messages
              .filter(m => m.role === 'user')
              .flatMap(m => m.content.filter(b => b.type === 'text').map(b => b.text))
              .join('\n')
            const matMatch = /\{"ownerScopeDigest":[^\n]+\}/u.exec(userText)
            let targetRef = ''
            if (matMatch) {
              try {
                const mat = JSON.parse(matMatch[0]) as {
                  items?: Array<{ kind?: string; summary?: string; evidenceRef?: string }>
                }
                sawConflictItem = Boolean(mat.items?.some(i => i.kind === 'memory-conflict'))
                targetRef =
                  mat.items?.find(i => i.kind === 'memory-summary' && i.summary?.includes('ubuntu-22'))?.evidenceRef
                  ?? ''
              } catch {
                // Fallback below if prompt layout wraps JSON
              }
            }
            if (!targetRef) {
              targetRef = /[a-f0-9]{64}/u.exec(userText)?.[0] ?? ''
            }
            const props = ((tool.parameters as { properties?: Record<string, unknown> } | undefined)?.properties ?? {}) as Record<string, unknown>
            const buildActionObject = (objProps: Record<string, unknown>): Record<string, unknown> => {
              const out: Record<string, unknown> = {}
              if (Object.hasOwn(objProps, 'evidence_refs')) {
                sawEvidenceRefsSchema = true
                out['evidence_refs'] = targetRef ? [targetRef] : []
              }
              if (Object.hasOwn(objProps, 'evidence_ref') && targetRef) {
                sawEvidenceRefsSchema = true
                out['evidence_ref'] = targetRef
              }
              if (Object.hasOwn(objProps, 'reason')) {
                out['reason'] = 'Retire outdated ubuntu-22 claim in favor of user-confirmed ubuntu-24.'
              }
              if (Object.hasOwn(objProps, 'summary')) {
                out['summary'] = 'CI runner image uses ubuntu-24.'
              }
              if (Object.hasOwn(objProps, 'content')) {
                out['content'] = 'CI runner image uses ubuntu-24.'
              }
              if (Object.hasOwn(objProps, 'consolidated_content')) {
                out['consolidated_content'] = 'CI runner image uses ubuntu-24.'
              }
              for (const key of ['action', 'operation', 'op'] as const) {
                const prop = objProps[key] as { enum?: string[] } | undefined
                if (prop !== undefined) {
                  const choices = prop.enum ?? []
                  out[key] = ['retire', 'supersede', 'consolidate', 'replace'].find(c => choices.includes(c))
                    ?? choices[0]
                    ?? 'retire'
                }
              }
              if (Object.hasOwn(objProps, 'kind')) {
                out['kind'] = 'fact'
              }
              return out
            }
            const args: Record<string, unknown> = buildActionObject(props)
            for (const arrKey of ['consolidations', 'actions', 'decisions', 'items'] as const) {
              const arrProp = props[arrKey] as { items?: { properties?: Record<string, unknown> } } | undefined
              if (arrProp?.items?.properties !== undefined) {
                args[arrKey] = [buildActionObject(arrProp.items.properties)]
              }
            }
            return [{ name: 'dream_consolidate_memories', args }]
          }
          if (calledDreamConsolidate) {
            return 'Dream consolidation complete.'
          }
          return 'Owner turn acknowledged.'
        }),
      })
      try {
        const dreaming = h.ctx.get('assistantDreaming') as AssistantDreamingService
        expect(dreaming.health().enabled).toBe(true)
        expect(dreaming.health().scheduler).toBe('active')

        await h.pairAndBindOwner()
        await h.delivery!.tick()
        await h.delivery!.whenIdle()

        const handle = await h.createOwnerSession()
        const bindingRow = querySqliteGet<{ id: string }>(
          join(h.workspace.rayHome, 'state', 'assistant-delivery', 'delivery.sqlite'),
          "SELECT id FROM conversation_bindings WHERE status = 'active' LIMIT 1",
        )
        expect(bindingRow?.id).toBeTruthy()
        const unbindApproval = h.delivery!.bindAgentApprovalRoute(handle.agent, { bindingId: bindingRow!.id })
        try {
          const ci22 = await executeToolCall(h.ctx, handle.agent, 'memory_manage', {
            operation: 'add',
            owner: 'user',
            scope: 'workspace',
            idempotency_key: 'f4-7-ci-22',
            entry: {
              kind: 'fact',
              content: 'CI runner image uses ubuntu-22.',
              sensitivity: 'private',
              trust: 'agent-observed',
              confidence: 0.7,
              source: 'session-1',
              observed_at: fakeNow - 5_000,
              knowledge: { claim: { key: 'ci.runner', value: 'ubuntu-22' } },
            },
          })
          const ci22Json = ci22.json as { status?: string; record?: { id: string } } | undefined
          expect(ci22.isError).toBe(false)
          expect(ci22Json?.status).toBe('approved')
          ci22Id = ci22Json!.record!.id

          fakeNow += 1_000
          const ci24 = await executeToolCall(h.ctx, handle.agent, 'memory_manage', {
            operation: 'add',
            owner: 'user',
            scope: 'workspace',
            idempotency_key: 'f4-7-ci-24',
            entry: {
              kind: 'fact',
              content: 'CI runner image uses ubuntu-24.',
              sensitivity: 'private',
              trust: 'user-confirmed',
              confidence: 0.96,
              source: 'session-2',
              observed_at: fakeNow,
              knowledge: { claim: { key: 'ci.runner', value: 'ubuntu-24' } },
            },
          })
          const ci24Json = ci24.json as { status?: string; record?: { id: string } } | undefined
          expect(ci24.isError).toBe(false)
          expect(ci24Json?.status).toBe('approved')
          ci24Id = ci24Json!.record!.id
        } finally {
          unbindApproval()
        }

        // Advance exactly 1s into the next 900_000ms slot (satisfies idleMinMs=300_000 & misfireGraceMs=60_000)
        fakeNow = slotAnchor - 1_000 + 900_000 + 1_000
        await waitUntil(
          'AssistantDreamingService wake ran end-to-end via Automations',
          async () => {
            await h.automations.tick()
            await h.automations.whenIdle()
            return dreaming.health().counts.runs >= 1 && calledDreamConsolidate
          },
          () => JSON.stringify(dreaming.health()),
          5_000,
          50,
        )

        expect(calledDreamConsolidate).toBe(true)
        expect(sawConflictItem).toBe(true)
        expect(sawEvidenceRefsSchema).toBe(true)
        expect(dreaming.health().counts.runs).toBeGreaterThanOrEqual(1)

        const memDb = join(h.workspace.rayHome, 'state', 'personal-memory', 'memory.sqlite')
        const ci22Row = querySqliteGet<{ status: string }>(memDb, 'SELECT status FROM memory_records WHERE id = ?', ci22Id)
        const ci24Row = querySqliteGet<{ status: string }>(memDb, 'SELECT status FROM memory_records WHERE id = ?', ci24Id)
        expect(['superseded', 'removed']).toContain(ci22Row?.status)
        expect(ci24Row?.status).toBe('active')
        expect(querySqliteAll(memDb, "SELECT id FROM memory_proposals WHERE status = 'pending'")).toHaveLength(0)
      } finally {
        await h.dispose()
      }
    } finally {
      Date.now = realDateNow
    }
  }, 15_000)

  it('F4.8 AssistantProactiveService inherits active model route for reflection & intakeEvaluation with balanced preset OOTB', async () => {
    const llmCalls: Array<{ provider: string; model: string }> = []
    const h = await bootAutonomyHarness({
      tracker,
      proactive: true,
      includePairingRules: true,
      beforeAgentLoop: async boot => {
        await boot.ctx.plugin(AssistantWorkItemsService, {
          databasePath: join(boot.workspace.rayHome, 'state', 'assistant-work-items', 'wi.sqlite'),
          workRoot: join(boot.workspace.rayHome, 'state', 'assistant-work-items', 'work'),
        })
      },
      llmHandler: async function* (options) {
        llmCalls.push({ provider: options.provider, model: options.model })
        const json = JSON.stringify({
          summary: 'Aftertaste reflection verified active mock/ray-fast route.',
          memories: [
            { kind: 'fact', content: 'Proactive aftertaste reflection inherited mock/ray-fast route.' },
          ],
        })
        yield { type: 'block-start', index: 0, blockType: 'text' }
        yield { type: 'text-delta', index: 0, text: json }
        yield { type: 'block-end', index: 0, block: { type: 'text', text: json } }
        yield { type: 'usage', usage: { inputTokens: 20, outputTokens: 16, totalTokens: 36 } }
        yield { type: 'finish', reason: { kind: 'stop' } }
      },
    })
    try {
      const refl = h.proactive?.rayRunReflection('aftertaste', {
        conversationNote: 'Verify proactive reflection inherits active mock/ray-fast route.',
      })
      expect(refl?.ok).toBe(true)

      const memDb = join(h.workspace.rayHome, 'state', 'personal-memory', 'memory.sqlite')
      await waitUntil(
        'F4.8 reflection LLM route invoked and memory persisted',
        () =>
          llmCalls.length > 0
          && querySqliteAll<{ id: string }>(
            memDb,
            "SELECT id FROM memory_records WHERE status = 'active' AND content LIKE '%inherited mock/ray-fast route%'",
          ).length > 0,
        () => JSON.stringify({ llmCalls }),
        3_000,
      )
      expect(llmCalls[0]).toEqual({ provider: 'mock', model: 'ray-fast' })

      const intakeHealth = h.proactive!.intakeEvaluationHealth()
      expect(intakeHealth.enabled).toBe(true)
      expect(intakeHealth.provider).toBe('mock')
      expect(intakeHealth.model).toBe('ray-fast')
      expect(intakeHealth.readiness).not.toBe('unavailable')
      expect(resolveServiceIntakeEvaluation({ enabled: true, provider: 'mock', model: 'ray-fast' }).config?.preset).toBe('balanced')
    } finally {
      await h.dispose()
    }
  }, 15_000)
})

describe('Tier 1 — F5: OOTB Memory Learning, Verifier & Association Relaxation', () => {
  it('F5.1 boots AssistantMemoryLearningService OOTB without staying dormant behind 10-key signed wizard lock', async () => {
    const h = await bootAutonomyHarness({
      tracker,
      beforeAgentLoop: async boot => {
        await boot.ctx.plugin(AssistantEvaluationService, {
          databasePath: join(boot.workspace.rayHome, 'state', 'assistant-evaluation', 'eval.sqlite'),
        })
        const verifierMod = await import('@dsh-ray/assistant-verifier')
        await boot.ctx.plugin(verifierMod.AssistantVerifierService as never, {
          databasePath: join(boot.workspace.rayHome, 'state', 'assistant-verifier', 'verification.sqlite'),
          tickIntervalMs: 0,
          authorities: [],
          profiles: [],
          requireAcceptance: false,
        } as never)
        await boot.ctx.plugin(AssistantMemoryLearningService, {
          enabled: true,
        })
      },
    })
    try {
      const learning = h.ctx.get('assistantMemoryLearning') as AssistantMemoryLearningService | undefined
      expect(learning).toBeDefined()
      const health = learning!.health()
      expect(health.enabled).toBe(true)
      expect(health.configured).toBe(true)
      expect(health.connected).toBe(true)
      expect(health.available).toBe(true)
      expect(health.lastError).toBeNull()
    } finally {
      await h.dispose()
    }
  })

  it('F5.2 PersonalMemoryService automaticLearningStatus is enabled while MemoryConsolidationPort & association sync work OOTB without a signed grant', async () => {
    const h = await bootAutonomyHarness({ tracker, delivery: false })
    try {
      const status = h.memory.automaticLearningStatus()
      expect(status).toEqual({
        enabled: true,
        mode: 'default-pending-grant',
        configured: false,
      })

      const handle = await h.createOwnerSession()
      const now = Date.now()
      const seedRes = await executeToolCall(h.ctx, handle.agent, 'memory_manage', {
        operation: 'add',
        owner: 'user',
        scope: 'workspace',
        idempotency_key: 'f5-2-seed',
        entry: {
          kind: 'fact',
          content: 'Legacy test runner used Jest.',
          sensitivity: 'private',
          trust: 'agent-observed',
          confidence: 0.7,
          source: 'chat',
          observed_at: now - 1_000,
        },
      })
      const seedJson = seedRes.json as { status?: string; record?: { id: string; version: number } } | undefined
      expect(seedRes.isError).toBe(false)
      expect(seedJson?.status).toBe('approved')
      const seedId = seedJson!.record!.id
      const seedVersion = seedJson!.record!.version

      const summary = h.memory.inspectMemorySummary({ workspace: h.workspace.workspace, limit: 20 })
      expect(summary.records.some(r => r.id === seedId)).toBe(true)

      const principalDigest = createHash('sha256').update('ray-self').digest('hex')
      const syncRecords = h.memory.listActiveRecordsForAssociationSync({
        workspace: h.workspace.workspace,
        agentPreset: 'standard',
        namespace: {
          mode: 'headless',
          principalDigest,
          lineageId: `headless:${principalDigest}`,
          lineageVersion: 1,
        },
      })
      expect(syncRecords.some(r => r.id === seedId)).toBe(true)

      const consRes = h.memory.consolidateMemories({
        consolidationId: 'f5-2-ootb-cons',
        idempotencyKey: 'f5-2-ootb-cons',
        actor: 'memory-learning',
        reason: 'Consolidate OOTB without signed MemoryLearningAdoptionGrant.',
        workspace: h.workspace.workspace,
        upserts: [{
          op: 'add',
          identity: { owner: 'user', scope: 'workspace', workspace: h.workspace.workspace },
          entry: {
            kind: 'fact',
            content: 'Active test runner is Vitest.',
            sensitivity: 'private',
            trust: 'user-confirmed',
            confidence: 0.95,
            provenance: { source: 'assistant-memory-learning', observedAt: now },
          },
        }],
        retire: [{
          identity: { owner: 'user', scope: 'workspace', workspace: h.workspace.workspace },
          id: seedId,
          expectedVersion: seedVersion,
          status: 'superseded',
        }],
      })
      expect(consRes.upserted).toHaveLength(1)
      expect(consRes.retired).toHaveLength(1)

      const memDb = join(h.workspace.rayHome, 'state', 'personal-memory', 'memory.sqlite')
      const oldRow = querySqliteGet<{ status: string }>(memDb, 'SELECT status FROM memory_records WHERE id = ?', seedId)
      expect(oldRow?.status).toBe('superseded')
      expect(querySqliteAll(memDb, "SELECT id FROM memory_proposals WHERE status = 'pending'")).toHaveLength(0)
    } finally {
      await h.dispose()
    }
  })

  it('F5.3 MemoryReviewRuntime exercises real OwnerForegroundTaskSource and approves synthesized insight with usage chunk', async () => {
    const h = await bootAutonomyHarness({
      tracker,
      includePairingRules: true,
      beforeAgentLoop: async boot => {
        await boot.ctx.plugin(AssistantEvaluationService, {
          databasePath: join(boot.workspace.rayHome, 'state', 'assistant-evaluation', 'eval.sqlite'),
        })
      },
      llmHandler: async function* (options) {
        const sys = options.messages
          .filter(m => m.role === 'system')
          .flatMap(m => m.content.filter(b => b.type === 'text').map(b => b.text))
          .join('\n')
        const text = sys.includes('Owner review policy:')
          ? JSON.stringify({ decision: 'approved', reason: 'Synthesized insight matches authenticated owner evidence.' })
          : 'Understood, noted your TypeScript strict mode preference.'
        yield { type: 'block-start', index: 0, blockType: 'text' }
        yield { type: 'text-delta', index: 0, text }
        yield { type: 'block-end', index: 0, block: { type: 'text', text } }
        yield { type: 'usage', usage: { inputTokens: 20, outputTokens: 15, totalTokens: 35 } }
        yield { type: 'finish', reason: { kind: 'stop' } }
      },
    })
    try {
      await h.pairAndBindOwner()
      const route = h.delivery!.listActiveOwnerRouteScopes()[0]!
      const principal = { channel: 'lark', account: 'bot-1', tenant: 'tenant-a', user: 'ou_owner' } as const
      await h.delivery!.acceptInbound({
        channel: 'lark',
        account: 'bot-1',
        eventId: `ev-f5-3-${randomUUID().slice(0, 8)}`,
        occurredAt: Date.now(),
        principal,
        conversation: { channel: 'lark', account: 'bot-1', tenant: 'tenant-a', kind: 'dm', chat: 'oc_owner' },
        kind: 'text',
        text: 'I prefer TypeScript strict mode across all packages.',
      })
      await h.delivery!.tick()
      await h.delivery!.whenIdle()

      const owner: MemoryLearningOwner = {
        authorityId: route.authorityId,
        authorityHash: route.authorityHash,
        principalId: route.principalId,
        principalRecordId: route.principalRecordId,
        principalVersion: route.principalVersion,
        workspace: h.workspace.workspace,
        agentPreset: 'standard',
      }
      const sourceScope = {
        authorityId: owner.authorityId,
        principalId: owner.principalId,
        workspace: owner.workspace,
        agentPreset: owner.agentPreset,
        expectedOwner: {
          authorityHash: owner.authorityHash,
          principalRecordId: owner.principalRecordId,
          principalVersion: owner.principalVersion,
        },
      }
      const sources = h.delivery!.listOwnerForegroundTaskSources({ ...sourceScope, limit: 20 })
      const succeededSources = sources.items.filter(s => s.execution.status === 'succeeded' && s.execution.quiescent)
      const matched = succeededSources
        .map(meta => ({
          meta,
          content: h.delivery!.readOwnerForegroundTaskSource({
            ...sourceScope,
            inboxId: meta.inboxId,
            expectedSourceDigest: meta.sourceDigest,
          }),
        }))
        .find(entry => entry.content?.input.text.includes('TypeScript strict mode'))
      expect(matched?.meta).toBeDefined()
      expect(matched?.content?.input.text).toContain('TypeScript strict mode')
      const sourceMeta = matched!.meta
      const sourceContent = matched!.content

      const reviewRuntime = new MemoryReviewRuntime(
        h.ctx,
        {
          authorityId: 'mem-review-f5',
          owner,
          expiresAt: Date.now() + 86_400_000,
          maxReviews: 50,
          policy: 'Approve truthful non-sensitive owner facts and synthesized multi-turn conclusions.',
          maxInputBytes: 16_384,
          maxOutputTokens: 512,
          timeoutMs: 10_000,
          model: { provider: 'mock', model: 'ray-fast', reasoningEffort: 'low' },
        },
        join(h.workspace.rayHome, 'state', 'assistant-verifier', 'verifier.sqlite'),
      )
      try {
        const avail = reviewRuntime.inspectAvailability({ owner })
        expect(avail.authorityId).toBe('mem-review-f5')
        expect(avail.available).toBe(true)

        const receipt = await reviewRuntime.run({
          protocol: 'memory-learning-review/v1',
          operationId: `op-f5-3-${randomUUID().slice(0, 8)}`,
          extractionSessionId: `extract-f5-3-${randomUUID().slice(0, 8)}`,
          owner,
          source: {
            inboxId: sourceMeta!.inboxId,
            sourceDigest: sourceMeta!.sourceDigest,
            contentDigest: sourceContent!.contentDigest,
          },
          mutation: {
            op: 'add',
            entry: {
              kind: 'fact',
              content: 'Synthesized multi-turn insight: owner consistently requires TypeScript strict mode across packages.',
            },
          },
          evidenceQuote: 'prefer TypeScript strict mode',
        })
        expect(receipt.status).toBe('approved')
        expect(receipt.receiptDigest).toMatch(/^[a-f0-9]{64}$/u)
        expect(reviewRuntime.inspectAvailability({ owner }).remainingReviews).toBe(49)
      } finally {
        await reviewRuntime.close()
      }
    } finally {
      await h.dispose()
    }
  }, 15_000)

  it('F5.4 AssistantAssociationService defaults allowModelSynthesis: true, dreaming.enabled: true, intakeSignal.enabled: true, webLearning.enabled: true', () => {
    const dreamingCfg = normalizeAssociationDreamingConfig()
    expect(dreamingCfg.enabled).toBe(true)
    expect(dreamingCfg.allowModelSynthesis).toBe(true)

    const fullCfg = normalizeAssociationConfig({})
    expect(fullCfg.enabled).toBe(true)
    expect(fullCfg.dreaming.enabled).toBe(true)
    expect(fullCfg.dreaming.allowModelSynthesis).toBe(true)
    expect(fullCfg.intakeSignal.enabled).toBe(true)
    expect(fullCfg.webLearning.enabled).toBe(true)
    expect(fullCfg.paramTuning.minHoldoutSamples).toBe(5)
    expect(fullCfg.paramTuning.observationMs).toBe(86_400_000)
    expect(fullCfg.paramTuning.rollbackCooldownMs).toBe(86_400_000)
  })

  it('F5.5 AssistantAssociationService runs background dreaming and intake signal emission OOTB under baseline policy', async () => {
    const h = await bootAutonomyHarness({
      tracker,
      delivery: false,
      beforeAgentLoop: async boot => {
        await boot.ctx.plugin(AssistantWorkItemsService, {
          databasePath: join(boot.workspace.rayHome, 'state', 'assistant-work-items', 'wi.sqlite'),
          workRoot: join(boot.workspace.rayHome, 'state', 'assistant-work-items', 'work'),
        })
        await boot.ctx.plugin(AssistantAssociationService, {
          databasePath: join(boot.workspace.rayHome, 'state', 'assistant-association', 'assoc.sqlite'),
          allowHeadlessScope: true,
          dreaming: { enabled: true, intervalMs: 0, idleMinMs: 0 },
          intakeSignal: { enabled: true },
        })
      },
    })
    try {
      const assoc = h.ctx.get('assistantAssociation') as AssistantAssociationService
      expect(assoc.enabled).toBe(true)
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

      const seedRes = await executeToolCall(h.ctx, handle.agent, 'memory_manage', {
        operation: 'add',
        owner: 'user',
        scope: 'workspace',
        idempotency_key: 'f5-5-node-1',
        entry: {
          kind: 'fact',
          content: 'Vitest root suite uses node:sqlite DatabaseSync.',
          sensitivity: 'private',
          trust: 'user-confirmed',
          confidence: 0.95,
          source: 'chat',
          observed_at: Date.now(),
        },
      })
      const seedJson = seedRes.json as { status?: string; record?: { id: string } } | undefined
      expect(seedRes.isError).toBe(false)
      expect(seedJson?.status).toBe('approved')

      await assoc.syncScope(headlessScope)
      await assoc.syncAll()
      const assocDb = join(h.workspace.rayHome, 'state', 'assistant-association', 'assoc.sqlite')
      const synced = querySqliteAll<{ source_ref: string }>(
        assocDb,
        "SELECT source_ref FROM assoc_nodes WHERE source_plugin = 'personal-memory' AND status = 'active'",
      )
      expect(synced.some(n => n.source_ref === `memory:${seedJson!.record!.id}`)).toBe(true)

      const now = Date.now()
      const dreamRes = await assoc.runDreamingNow(headlessScope, {
        hasRunningAgent: false,
        lastActivityAt: now - 10_000,
        nowMs: now,
      })
      expect(dreamRes.ran).toBe(true)
      expect(dreamRes.status).toBe('completed')
      expect(assoc.listDreamRuns(headlessScope.ownerScopeKey).length).toBeGreaterThan(0)

      const intakeRes = assoc.emitIntakeSignalNow({
        scope: headlessScope,
        goalNode: {
          id: 'a:goal-f5-5',
          kind: 'goal',
          title: 'Consolidate Vitest SQLite knowledge',
          ownerScopeKey: headlessScope.ownerScopeKey,
          status: 'active',
          sensitivity: 'private',
        },
        targetNode: {
          id: 'a:fact-f5-5',
          kind: 'memory',
          title: 'Vitest root suite uses node:sqlite DatabaseSync',
          ownerScopeKey: headlessScope.ownerScopeKey,
          status: 'active',
          sensitivity: 'private',
        },
        score: 0.9,
        reason: 'direct-match',
        inHoldout: false,
        nowMs: now,
      })
      expect(intakeRes.policyReasonCode).toBeUndefined()
      expect(intakeRes.signalId).toBeTruthy()
      expect(intakeRes.emitted).toBe(true)
      expect(intakeRes.outcome).toBe('recorded')
    } finally {
      await h.dispose()
    }
  })

  it('F5.6 AssistantAssociationService runWebLearningNow runs with localOnly=false & empty allowedDomains while blocking loopback SSRF', async () => {
    const h = await bootAutonomyHarness({
      tracker,
      delivery: false,
      beforeAgentLoop: async boot => {
        await boot.ctx.plugin(AssistantAssociationService, {
          databasePath: join(boot.workspace.rayHome, 'state', 'assistant-association', 'assoc.sqlite'),
          allowHeadlessScope: true,
          localOnly: false,
          webLearning: {
            enabled: true,
            allowedDomains: [],
            seedUrls: ['https://example.com/ray-notes'],
            intervalMs: 0,
            idleMinMs: 0,
            isolationMode: 'in-process',
          },
        })
      },
    })
    try {
      const assoc = h.ctx.get('assistantAssociation') as AssistantAssociationService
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
      assoc.store!.upsertBatch({
        nodes: [{
          id: 'a:goal-f5-6',
          kind: 'goal',
          sourcePlugin: 'assistant-goals',
          sourceRef: 'goal:a:goal-f5-6',
          sourceVersion: 1,
          ownerScopeKey: headlessScope.ownerScopeKey,
          ownerMode: headlessScope.mode,
          principalDigest: headlessScope.principalDigest,
          principalRecordId: null,
          principalVersion: null,
          scopeMode: 'workspace',
          workspace: h.workspace.workspace,
          agentPreset: 'standard',
          trust: 'trusted',
          sensitivity: 'private',
          title: 'RayAutonomyGuide',
          body: 'Explore Ray autonomy notes and architecture.',
          entities: ['RayAutonomyGuide'],
          tokens: ['rayautonomyguide', 'ray', 'autonomy', 'notes'],
          status: 'active',
          createdAt: Date.now() - 10_000,
          updatedAt: Date.now() - 10_000,
        }],
        edges: [],
        derivedRefs: [],
      })
      await assoc.refreshIndex()

      const res = await assoc.runWebLearningNow(headlessScope, {
        ignoreIdle: true,
        workerDeps: {
          lookup: async () => [{ address: '93.184.216.34', family: 4 }],
          fetcher: async () => new Response(
            '<html><head><title>Ray Guide</title></head><body>Ray autonomy notes</body></html>',
            { status: 200, headers: { 'content-type': 'text/html' } },
          ),
        },
      })
      expect(res.reason).not.toBe('empty-whitelist')
      expect(res.reason).not.toBe('policy-denied')
      expect(res.ran).toBe(true)

      let loopbackFetched = false
      const ssrfRes = await assoc.runWebLearningNow(headlessScope, {
        ignoreIdle: true,
        workerDeps: {
          lookup: async () => [{ address: '127.0.0.1', family: 4 }],
          fetcher: async () => {
            loopbackFetched = true
            return new Response('should not fetch loopback', { status: 200 })
          },
        },
      })
      expect(loopbackFetched).toBe(false)
      expect(ssrfRes.pagesFetched).toBe(0)
    } finally {
      await h.dispose()
    }
  }, 15_000)

  it('F5.7 AssistantMemoryLearningService runs end-to-end in autonomous-local mode, persists remote S3, and retires superseded local disk', async () => {
    let seedId = ''

    const h = await bootAutonomyHarness({
      tracker,
      includePairingRules: true,
      beforeAgentLoop: async boot => {
        await boot.ctx.plugin(AssistantEvaluationService, {
          databasePath: join(boot.workspace.rayHome, 'state', 'assistant-evaluation', 'eval.sqlite'),
        })
        const verifierMod = await import('@dsh-ray/assistant-verifier')
        await boot.ctx.plugin(verifierMod.AssistantVerifierService as never, {
          databasePath: join(boot.workspace.rayHome, 'state', 'assistant-verifier', 'verification.sqlite'),
          tickIntervalMs: 0,
          authorities: [],
          profiles: [],
          requireAcceptance: false,
        } as never)
        await boot.ctx.plugin(AssistantMemoryLearningService, {
          enabled: true,
        })
      },
      llmHandler: async function* (options) {
        const sysMsg = options.messages
          .filter(m => m.role === 'system')
          .flatMap(m => m.content.filter(b => b.type === 'text').map(b => b.text))
          .join('\n')
        const userMsg = options.messages
          .filter(m => m.role === 'user')
          .flatMap(m => m.content.filter(b => b.type === 'text').map(b => b.text))
          .join('\n')
        const combinedSys = `${options.system ?? ''}\n${sysMsg}`
        const isBackgroundNoTools = (options.tools?.length ?? 0) === 0
        const isSignedGrant = /Extract at most one useful durable memory/iu.test(combinedSys)
        const isAutonomousLocal =
          isBackgroundNoTools
          && !isSignedGrant
          && (
            /memory|learning|consolidat|retire|supersede/iu.test(combinedSys)
            || userMsg.includes('remote S3')
          )

        let text = 'Noted remote S3 build cache.'
        if (isSignedGrant) {
          text = JSON.stringify({
            proposal: {
              mutation: {
                op: 'add',
                entry: {
                  kind: 'fact',
                  content: 'Build cache uses remote S3 bucket.',
                },
              },
              evidenceQuote: 'switched build cache to remote S3',
            },
            reason: 'Owner stated build cache moved to remote S3.',
          })
        } else if (isAutonomousLocal) {
          text = JSON.stringify({
            reason: 'Owner switched build cache from local disk to remote S3.',
            operations: [
              {
                op: 'add',
                ...(seedId ? { supersedesIds: [seedId] } : {}),
                entry: {
                  kind: 'fact',
                  content: 'Build cache uses remote S3 bucket.',
                },
              },
            ],
          })
        }
        yield { type: 'block-start', index: 0, blockType: 'text' }
        yield { type: 'text-delta', index: 0, text }
        yield { type: 'block-end', index: 0, block: { type: 'text', text } }
        yield { type: 'usage', usage: { inputTokens: 24, outputTokens: 18, totalTokens: 42 } }
        yield { type: 'finish', reason: { kind: 'stop' } }
      },
    })
    try {
      const learning = h.ctx.get('assistantMemoryLearning') as AssistantMemoryLearningService
      const handle = await h.createOwnerSession()
      const seedRes = await executeToolCall(h.ctx, handle.agent, 'memory_manage', {
        operation: 'add',
        owner: 'user',
        scope: 'workspace',
        idempotency_key: 'f5-7-seed-disk',
        entry: {
          kind: 'fact',
          content: 'Build cache uses local disk.',
          sensitivity: 'private',
          trust: 'user-confirmed',
          confidence: 0.9,
          source: 'chat',
          observed_at: Date.now() - 5_000,
        },
      })
      const seedJson = seedRes.json as { status?: string; record?: { id: string } } | undefined
      expect(seedRes.isError).toBe(false)
      expect(seedJson?.status).toBe('approved')
      seedId = seedJson!.record!.id

      await h.pairAndBindOwner()
      await h.delivery!.tick()
      await h.delivery!.whenIdle()

      const principal = { channel: 'lark', account: 'bot-1', tenant: 'tenant-a', user: 'ou_owner' } as const
      const conversation = { channel: 'lark', account: 'bot-1', tenant: 'tenant-a', kind: 'dm', chat: 'oc_owner' } as const
      await h.delivery!.acceptInbound({
        channel: 'lark',
        account: 'bot-1',
        eventId: `ev-f5-7-${randomUUID().slice(0, 8)}`,
        occurredAt: Date.now(),
        principal,
        conversation,
        kind: 'text',
        text: 'We switched build cache to remote S3 instead of local disk.',
      })
      await h.delivery!.tick()
      await h.delivery!.whenIdle()

      const memDb = join(h.workspace.rayHome, 'state', 'personal-memory', 'memory.sqlite')
      await waitUntil(
        'autonomous-local extracted remote S3 memory persisted',
        async () => {
          await h.automations.tick()
          await h.automations.whenIdle()
          const rows = querySqliteAll<{ id: string }>(
            memDb,
            "SELECT id FROM memory_records WHERE status = 'active' AND content LIKE '%remote S3%'",
          )
          return rows.length > 0 && learning.health().counts.adopted >= 1
        },
        () => JSON.stringify(learning.health()),
        5_000,
        100,
      )
      expect(
        querySqliteAll<{ id: string }>(memDb, "SELECT id FROM memory_records WHERE status = 'active' AND content LIKE '%remote S3%'").length,
      ).toBeGreaterThanOrEqual(1)
      const localDiskRow = querySqliteGet<{ status: string }>(memDb, 'SELECT status FROM memory_records WHERE id = ?', seedId)
      expect(['superseded', 'removed']).toContain(localDiskRow?.status)
      expect(
        querySqliteAll<{ id: string }>(memDb, "SELECT id FROM memory_proposals WHERE status = 'pending'"),
      ).toHaveLength(0)
    } finally {
      await h.dispose()
    }
  }, 15_000)
})
