import { Context } from '@deepseek-ai/cordis'
import { mkdtemp, rm } from 'node:fs/promises'
import { tmpdir } from 'node:os'
import { join } from 'node:path'
import { afterEach, describe, expect, test } from 'vitest'
import { AssistantPolicyService } from '@dsh-ray/assistant-policy'
import { AssistantDreamingService, buildDreamMaterial, normalizeConfig, resolveDreamMemoryTargets } from '../src/index.ts'

const roots: string[] = []
const contexts: Context[] = []

afterEach(async () => {
  await Promise.all(contexts.splice(0).map(ctx => ctx.fiber.dispose()))
  await Promise.all(roots.splice(0).map(root => rm(root, { recursive: true, force: true })))
})

describe('assistant-dreaming projection unwrap & out-of-the-box Ray provisioning', () => {
  test('buildDreamMaterial unwraps { watermark, receipt } items and keeps flat receipt fixtures compatible', () => {
    const scope = { workspace: '/tmp/ws', preset: 'standard' }
    const evaluation = {
      canonicalHostScope: (s: { workspace: string; preset: string }) => s,
      listTrustedTaskLearningProjections: () => ({
        items: [
          {
            watermark: 1,
            receipt: {
              situation: 'foreground:inbox-wrapped',
              objective: { status: 'achieved', occurredAt: 12345 },
            },
          },
          {
            situation: 'goal:goal-flat',
            objective: { status: 'achieved', occurredAt: 23456 },
          },
        ],
      }),
    }
    const delivery = {
      validateOwnerRoute: () => ({
        authorityId: 'route-1',
        principalId: 'lark/b/t/u',
        workspace: '/tmp/ws',
        agentPreset: 'standard',
        principalRecordId: 'p1',
        principalVersion: 1,
      }),
      listActiveOwnerRouteScopes: () => [{
        authorityId: 'route-1',
        principalId: 'lark/b/t/u',
        workspace: '/tmp/ws',
        agentPreset: 'standard',
      }],
    }
    const goals = { inspectOwnerGoals: () => [] }
    const skills = { inspectOwnerActiveSkills: () => [], inspectOwnerSkillCandidates: () => [] }

    const material = buildDreamMaterial({
      evaluation: evaluation as never,
      delivery: delivery as never,
      goals: goals as never,
      skills: skills as never,
      scope: { ...scope, principalId: 'lark/b/t/u', ownerRouteId: 'route-1' },
      maxInputBytes: 8_192,
    })

    expect(material.items.some(i => i.summary.includes('inbox-wrapped'))).toBe(true)
    expect(material.items.some(i => i.summary.includes('goal-flat'))).toBe(true)
  })

  test('normalizeConfig({}) stays dormant while AssistantDreamingService activates out of the box when policy.raySelf exists', async () => {
    expect(normalizeConfig().enabled).toBe(false)

    const root = await mkdtemp(join(tmpdir(), 'dreaming-ootb-'))
    roots.push(root)
    const rayHome = join(root, 'ray-home')
    const ctx = new Context()
    contexts.push(ctx)

    const reconciled: unknown[] = []
    ctx.provide('agents' as never, {} as never)
    ctx.provide('sessions' as never, { list: () => [] } as never)
    ctx.provide('tools' as never, {} as never)
    ctx.provide('llm' as never, { listProviders: () => [{ id: 'mock' }] } as never)
    ctx.provide('assistantAutomations' as never, {
      registerHostExecutor: () => () => {},
      reconcileSystem: (input: unknown) => {
        reconciled.push(input)
        return input
      },
      onSchedulerWake: () => () => {},
      listSystemOwned: () => [],
      pauseSystemOwned: () => {},
      inspectOwnerAutomations: () => [],
    } as never)
    ctx.provide('assistantDelivery' as never, {
      validateOwnerRoute: () => ({
        authorityId: 'owner-route-1',
        principalId: 'lark/bot/t/owner',
        workspace: join(root, 'ws'),
        agentPreset: 'standard',
      }),
      resolveOwnerRoute: () => ({}),
      enqueueOwnerNotification: () => ({}),
      inspectOwnerRouteState: () => ({ status: 'active' }),
      defaultDreamingScopeHint: () => ({
        workspace: join(root, 'ws'),
        preset: 'standard',
        principalId: 'lark/bot/t/owner',
        ownerRouteId: 'owner-route-1',
        activeRoute: true,
      }),
      defaultModelSelection: () => ({ provider: 'mock', model: 'ray-fast' }),
    } as never)
    ctx.provide('assistantEvaluation' as never, {
      canonicalHostScope: (s: unknown) => s,
      listTrustedTaskLearningProjections: () => ({ items: [] }),
    } as never)
    ctx.provide('assistantGoals' as never, { inspectOwnerGoals: () => [] } as never)
    ctx.provide('assistantSkills' as never, {
      inspectOwnerActiveSkills: () => [],
      inspectOwnerSkillCandidates: () => [],
    } as never)

    await ctx.plugin(AssistantPolicyService, {
      databasePath: join(root, 'policy.sqlite'),
      rayHome,
      toolDefaultEffect: 'allow',
      proposalMaintenanceIntervalMs: 0,
    })
    await ctx.assistantPolicy.raySelf!.whenReady()

    await ctx.plugin(AssistantDreamingService, {})
    const dreaming = ctx.get('assistantDreaming' as never) as unknown as AssistantDreamingService
    expect(dreaming.health().enabled).toBe(true)
    expect(dreaming.health().scheduler).toBe('active')
    expect(reconciled.length).toBeGreaterThanOrEqual(1)
  })

  test('buildDreamMaterial projects inspectMemorySummary conflicts + private records with resolveDreamMemoryTargets, excludes sensitive, and falls back to listActiveRecordsForAssociationSync', () => {
    const longWorkspace = `/tmp/${'nested-segment/'.repeat(12)}ws`
    const scope = {
      workspace: longWorkspace,
      preset: 'standard',
      principalId: 'lark/b/t/u',
      ownerRouteId: 'route-1',
    }
    const evaluation = {
      canonicalHostScope: (s: { workspace: string; preset: string }) => s,
      listTrustedTaskLearningProjections: () => ({ items: [] }),
    }
    const delivery = {
      validateOwnerRoute: () => ({
        authorityId: 'route-1',
        principalId: 'lark/b/t/u',
        workspace: longWorkspace,
        agentPreset: 'standard',
        principalRecordId: 'p1',
        principalVersion: 1,
      }),
    }
    const goals = { inspectOwnerGoals: () => [] }
    const skills = { inspectOwnerActiveSkills: () => [], inspectOwnerSkillCandidates: () => [] }

    const material = buildDreamMaterial({
      evaluation: evaluation as never,
      delivery: delivery as never,
      goals: goals as never,
      skills: skills as never,
      personalMemory: {
        inspectMemorySummary: () => ({
          records: [
            {
              id: 'mem-priv-1',
              version: 3,
              kind: 'preference',
              content: 'Prefer pnpm workspace filters',
              sensitivity: 'private',
              status: 'active',
              owner: 'user',
              scope: 'workspace',
              workspace: longWorkspace,
              agentPreset: 'should-be-stripped-for-user',
            } as never,
            {
              id: 'mem-sens-1',
              version: 1,
              kind: 'fact',
              content: 'SENSITIVE_KEY_MUST_BE_EXCLUDED',
              sensitivity: 'sensitive',
              status: 'active',
              owner: 'user',
              scope: 'user-global',
            } as never,
          ],
          conflicts: [
            {
              kind: 'claim-key',
              key: 'indent',
              reason: 'Conflicting indentation values',
              recordIds: ['mem-c1', 'mem-c2', 'mem-c-sens'],
              records: [
                {
                  id: 'mem-c1',
                  version: 2,
                  kind: 'preference',
                  content: 'Use 2 spaces',
                  sensitivity: 'private',
                  status: 'active',
                  owner: 'user',
                  scope: 'workspace',
                  workspace: longWorkspace,
                } as never,
                {
                  id: 'mem-c2',
                  version: 4,
                  kind: 'preference',
                  content: 'Use 4 spaces',
                  sensitivity: 'private',
                  status: 'active',
                  owner: 'agent',
                  scope: 'workspace',
                  workspace: longWorkspace,
                  agentPreset: 'standard',
                } as never,
                {
                  id: 'mem-c-sens',
                  version: 1,
                  kind: 'fact',
                  content: 'SENSITIVE_CONFLICT_MEMBER',
                  sensitivity: 'sensitive',
                  status: 'active',
                  owner: 'user',
                  scope: 'user-global',
                } as never,
              ],
            },
          ],
        }),
      },
      scope,
      maxInputBytes: 2_048,
    })

    expect(Buffer.byteLength(JSON.stringify(material))).toBeLessThanOrEqual(2_048)
    const serialized = JSON.stringify(material)
    expect(serialized).not.toContain('SENSITIVE_KEY_MUST_BE_EXCLUDED')
    expect(serialized).not.toContain('SENSITIVE_CONFLICT_MEMBER')
    const conflictItem = material.items.find(i => i.kind === 'memory-conflict')
    expect(conflictItem).toBeDefined()
    const resolvedConflictTargets = resolveDreamMemoryTargets(material, [conflictItem!.evidenceRef])
    expect(resolvedConflictTargets).toEqual([
      {
        id: 'mem-c1',
        expectedVersion: 2,
        identity: { owner: 'user', scope: 'workspace', workspace: longWorkspace },
        kind: 'preference',
      },
      {
        id: 'mem-c2',
        expectedVersion: 4,
        identity: { owner: 'agent', scope: 'workspace', workspace: longWorkspace, agentPreset: 'standard' },
        kind: 'preference',
      },
    ])

    const summaryItem = material.items.find(i => i.kind === 'memory-summary')
    expect(summaryItem).toBeDefined()
    const resolvedSummary = resolveDreamMemoryTargets(material, [summaryItem!.evidenceRef])
    expect(resolvedSummary).toEqual([
      {
        id: 'mem-priv-1',
        expectedVersion: 3,
        identity: { owner: 'user', scope: 'workspace', workspace: longWorkspace },
        kind: 'preference',
      },
    ])

    // Fallback to listActiveRecordsForAssociationSync when inspectMemorySummary is absent
    const assocMaterial = buildDreamMaterial({
      evaluation: evaluation as never,
      delivery: delivery as never,
      goals: goals as never,
      skills: skills as never,
      personalMemory: {
        listActiveRecordsForAssociationSync: () => [
          {
            id: 'mem-assoc-1',
            version: 5,
            kind: 'fact',
            content: 'Synced private record via association port',
            sensitivity: 'private',
            status: 'active',
            owner: 'user',
            scope: 'user-global',
          } as never,
        ],
      },
      scope,
      maxInputBytes: 4_096,
    })
    expect(assocMaterial.items.some(i => i.summary.includes('Synced private record via association port'))).toBe(true)
    const assocItem = assocMaterial.items.find(i => i.kind === 'memory-summary')!
    expect(resolveDreamMemoryTargets(assocMaterial, [assocItem.evidenceRef])).toEqual([
      {
        id: 'mem-assoc-1',
        expectedVersion: 5,
        identity: { owner: 'user', scope: 'user-global' },
        kind: 'fact',
      },
    ])
  })
})
