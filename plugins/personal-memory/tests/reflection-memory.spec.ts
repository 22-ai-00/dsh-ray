import { Context } from '@deepseek-ai/cordis'
import { AssistantPolicyService } from '@dsh-ray/assistant-policy'
import { mkdtemp, rm } from 'node:fs/promises'
import { tmpdir } from 'node:os'
import { join } from 'node:path'
import { afterEach, describe, expect, test } from 'vitest'
import { PersonalMemoryService } from '../src/service.ts'

const roots: string[] = []
const contexts: Context[] = []

afterEach(async () => {
  await Promise.all(contexts.splice(0).map(ctx => ctx.fiber.dispose()))
  await Promise.all(roots.splice(0).map(root => rm(root, { recursive: true, force: true })))
})

describe('personal-memory recordReflectionMemory', () => {
  test('persists reflection insights into active owner route or binding scope and deduplicates repeated content', async () => {
    const root = await mkdtemp(join(tmpdir(), 'pm-reflection-'))
    roots.push(root)
    const ctx = new Context()
    contexts.push(ctx)

    ctx.provide('assistantDelivery' as never, {
      listActiveOwnerRouteScopes: () => [],
      listActiveOwnerBindingScopes: () => [{
        authorityId: 'default-owner-route',
        principalId: 'lark/bot/tenant/ou_owner',
        principalRecordId: 'principal-row-1',
        principalVersion: 1,
        workspace: root,
        agentPreset: 'standard',
      }],
    } as never)

    await ctx.plugin(AssistantPolicyService, {
      databasePath: join(root, 'policy.sqlite'),
      rayHome: join(root, 'ray-home'),
      proposalMaintenanceIntervalMs: 0,
    })
    await ctx.plugin(PersonalMemoryService, {
      databasePath: join(root, 'memory.sqlite'),
      approvalMode: 'delivery-or-headless',
    })
    const memory = ctx.get('personalMemory' as never) as unknown as PersonalMemoryService

    const rec = memory.recordReflectionMemory({
      content: 'Owner prefers terse bullet summaries for SQLite benchmark runs',
      kind: 'preference',
      reflectionId: 'refl-1',
    })
    expect(rec).toBeDefined()
    expect(rec?.kind).toBe('preference')

    const dup = memory.recordReflectionMemory({
      content: 'Owner prefers terse bullet summaries for SQLite benchmark runs',
      kind: 'preference',
      reflectionId: 'refl-2',
    })
    expect(dup).toBeUndefined()
  })

  test('supports headless fallback when assistantDelivery is absent and approvalMode allows headless', async () => {
    const root = await mkdtemp(join(tmpdir(), 'pm-reflection-headless-'))
    roots.push(root)
    const ctx = new Context()
    contexts.push(ctx)

    await ctx.plugin(AssistantPolicyService, {
      databasePath: join(root, 'policy.sqlite'),
      rayHome: join(root, 'ray-home'),
      proposalMaintenanceIntervalMs: 0,
    })
    await ctx.plugin(PersonalMemoryService, {
      databasePath: join(root, 'memory.sqlite'),
      approvalMode: 'delivery-or-headless',
    })
    const memory = ctx.get('personalMemory' as never) as unknown as PersonalMemoryService

    const rec = memory.recordReflectionMemory({
      content: 'Headless reflection fact verified',
      reflectionId: 'refl-headless-1',
    })
    expect(rec).toBeDefined()
    expect(rec?.content).toBe('Headless reflection fact verified')
  })

  test('defaults to autonomous mode and falls back to ray-self via consolidateMemories when Delivery has no active routes', async () => {
    const root = await mkdtemp(join(tmpdir(), 'pm-reflection-autonomous-'))
    roots.push(root)
    const ctx = new Context()
    contexts.push(ctx)

    ctx.provide('assistantDelivery' as never, {
      listActiveOwnerRouteScopes: () => [],
      listActiveOwnerBindingScopes: () => [],
    } as never)

    const policy = new AssistantPolicyService(ctx, {
      databasePath: join(root, 'policy.sqlite'),
      rayHome: join(root, 'ray-home'),
      proposalMaintenanceIntervalMs: 0,
    })
    await ctx.plugin(PersonalMemoryService, {
      databasePath: join(root, 'memory.sqlite'),
    })
    const memory = ctx.get('personalMemory' as never) as unknown as PersonalMemoryService

    const rec = memory.recordReflectionMemory({
      content: 'Autonomous reflection insight consolidated without active route',
      kind: 'experience',
      reflectionId: 'refl-auto-1',
    })
    expect(rec).toBeDefined()
    expect(rec?.content).toBe('Autonomous reflection insight consolidated without active route')
    const entries = policy.raySelf!.readAutobiography(10)
    expect(entries.some(e => (e.kind as string) === 'memory-consolidation' && e.targetRef?.startsWith('memory-consolidation:'))).toBe(true)
  })
})
