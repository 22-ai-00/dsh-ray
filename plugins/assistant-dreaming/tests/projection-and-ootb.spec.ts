import { Context } from '@deepseek-ai/cordis'
import { mkdtemp, rm } from 'node:fs/promises'
import { tmpdir } from 'node:os'
import { join } from 'node:path'
import { afterEach, describe, expect, test } from 'vitest'
import { AssistantPolicyService } from '@dsh-ray/assistant-policy'
import { AssistantDreamingService, buildDreamMaterial, normalizeConfig } from '../src/index.ts'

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
})
