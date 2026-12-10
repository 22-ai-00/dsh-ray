import { Context } from '@deepseek-ai/cordis'
import { mkdtemp, readFile, rm, writeFile } from 'node:fs/promises'
import { tmpdir } from 'node:os'
import { join } from 'node:path'
import { DatabaseSync } from 'node:sqlite'
import { afterEach, describe, expect, test } from 'vitest'
import { AssistantPolicyService } from '../src/service.ts'

const roots: string[] = []
const contexts: Context[] = []

afterEach(async () => {
  await Promise.all(contexts.splice(0).map(ctx => ctx.fiber.dispose()))
  await Promise.all(roots.splice(0).map(root => rm(root, { recursive: true, force: true })))
})

describe('assistant-policy Ray energy accounting & assistant-dreaming auto-provisioning', () => {
  test('counts usage from both ev.data.usage and ev.data.message.usage including subagent sessions while keeping subagents unowned', async () => {
    const root = await mkdtemp(join(tmpdir(), 'policy-energy-usage-'))
    roots.push(root)
    const rayHome = join(root, 'ray-home')
    const ctx = new Context()
    contexts.push(ctx)

    ctx.provide('assistantDelivery' as never, {
      ownsSession: (id: string) => id === 'owner-sess',
    } as never)

    await ctx.plugin(AssistantPolicyService, {
      databasePath: join(root, 'policy.sqlite'),
      rayHome,
      proposalMaintenanceIntervalMs: 0,
    })
    await ctx.assistantPolicy.raySelf!.whenReady()

    const emit = ctx.emit as (ev: string, ...args: unknown[]) => void
    // Shape 1: DSH native ev.data.usage
    emit('session/event', { id: 'owner-sess', header: { origin: 'interactive' } }, {
      type: 'assistant/message',
      data: { usage: { inputTokens: 100, outputTokens: 50, totalTokens: 150 } },
    })
    // Shape 2: legacy ev.data.message.usage
    emit('session/event', { id: 'owner-sess', header: { origin: 'interactive' } }, {
      type: 'assistant/message',
      data: { message: { usage: { inputTokens: 40, outputTokens: 10, totalTokens: 50 } } },
    })
    // Subagent session accounted in owner lane (M4.2) and never marked Ray-owned
    emit('session/event', { id: 'sub-sess', header: { origin: 'subagent' } }, {
      type: 'assistant/message',
      data: { usage: { inputTokens: 900, outputTokens: 100, totalTokens: 1000 } },
    })

    const raySelf = ctx.assistantPolicy.raySelf!
    const snap = raySelf.energySnapshot()
    expect(snap.ownerTokensUsed).toBe(1200)
    expect(raySelf.isRayOwnedSession({ id: 'sub-sess', session: { id: 'sub-sess', header: { origin: 'subagent' } } })).toBe(false)
    expect(raySelf.isRayOwnedSession({ id: 'sub-sess', session: { id: 'sub-sess', header: { delegationDepth: 1 } } })).toBe(false)
    expect(raySelf.checkOwnerEnergyBudget(100).allowed).toBe(true)

    const edb = new DatabaseSync(join(rayHome, 'energy', 'energy.sqlite'), { readOnly: true })
    try {
      const rows = edb.prepare('SELECT lane, source, tokens, session_id FROM ray_energy_events WHERE session_id = ?').all('sub-sess') as Array<{
        lane: string
        source: string
        tokens: number
        session_id: string
      }>
      expect(rows).toHaveLength(1)
      expect(rows[0]).toEqual({ lane: 'owner', source: 'session:subagent', tokens: 1000, session_id: 'sub-sess' })
    } finally {
      edb.close()
    }
  })

  test('routes reflection-parented subagents (direct and multi-hop) to free lane and preserves subagent non-ownership', async () => {
    const root = await mkdtemp(join(tmpdir(), 'policy-subagent-refl-'))
    roots.push(root)
    const rayHome = join(root, 'ray-home')
    const ctx = new Context()
    contexts.push(ctx)

    await ctx.plugin(AssistantPolicyService, {
      databasePath: join(root, 'policy.sqlite'),
      rayHome,
      proposalMaintenanceIntervalMs: 0,
    })
    const raySelf = ctx.assistantPolicy.raySelf!
    await raySelf.whenReady()

    raySelf.setSessionRole('refl-root', 'reflection')
    raySelf.setSessionRole('worker-root', 'worker')

    const emit = ctx.emit as (ev: string, ...args: unknown[]) => void
    // Multi-hop reflection subagent via session/created + subagent/start
    emit('session/created', { id: 'refl-child-1', header: { parentSession: 'refl-root', origin: 'subagent', delegationDepth: 1 } })
    emit('subagent/start', { id: 'refl-grandchild-2', parentSessionId: 'refl-child-1' })
    emit('session/event', { id: 'refl-grandchild-2', header: { origin: 'subagent', delegationDepth: 2 } }, {
      type: 'assistant/message',
      data: { usage: { inputTokens: 120, outputTokens: 80, totalTokens: 200 } },
    })

    // Worker-parented subagent via agent/created -> owner lane
    emit('agent/created', { agent: { session: { id: 'worker-child-1', header: { parentSession: 'worker-root', origin: 'subagent', delegationDepth: 1 } } } })
    emit('session/event', { id: 'worker-child-1', header: { origin: 'subagent', delegationDepth: 1 } }, {
      type: 'assistant/message',
      data: { usage: { inputTokens: 150, outputTokens: 50, totalTokens: 200 } },
    })

    const snap = raySelf.energySnapshot()
    expect(snap.freeTokensUsed).toBe(200)
    expect(snap.ownerTokensUsed).toBe(200)
    expect(raySelf.isRayOwnedSession({ id: 'refl-grandchild-2', session: { id: 'refl-grandchild-2', header: { origin: 'subagent' } } })).toBe(false)
    expect(raySelf.isRayOwnedSession({ id: 'worker-child-1', session: { id: 'worker-child-1', header: { origin: 'subagent' } } })).toBe(false)

    // Verify checkOwnerEnergyBudget never caps normal owner work, while energyTotals sums across active days and free energy stays capped
    const nearCap = snap.dailyTokenCap - snap.ownerTokensUsed
    expect(raySelf.checkOwnerEnergyBudget(nearCap)).toMatchObject({ allowed: true, reason: 'owner-priority', lane: 'owner' })
    expect(raySelf.checkOwnerEnergyBudget(nearCap + 1)).toMatchObject({ allowed: true, reason: 'owner-priority', lane: 'owner' })
    expect(raySelf.energyTotals()).toEqual({
      ownerTokensTotal: 200,
      freeTokensTotal: 200,
      totalTokens: 400,
      activeDays: 1,
    })
    expect(raySelf.checkFreeEnergyBudget(snap.freeRemainingTokens + 1).allowed).toBe(false)
  })

  test('auto-provisions assistant-dreaming-runs budget and honors toolDefaultEffect deny vs allow', async () => {
    const root = await mkdtemp(join(tmpdir(), 'policy-dream-ootb-'))
    roots.push(root)

    // 1. toolDefaultEffect: 'allow' -> budget + dreaming background allow rule provisioned
    const allowCtx = new Context()
    contexts.push(allowCtx)
    await allowCtx.plugin(AssistantPolicyService, {
      databasePath: join(root, 'policy-allow.sqlite'),
      rayHome: join(root, 'ray-allow'),
      toolDefaultEffect: 'allow',
      proposalMaintenanceIntervalMs: 0,
    })
    await allowCtx.assistantPolicy.raySelf!.whenReady()

    expect(allowCtx.assistantPolicy.getBudgetConfig('assistant-dreaming-runs')).toMatchObject({
      metric: 'automation-runs',
      limit: 24,
    })
    const allowDecision = allowCtx.assistantPolicy.evaluate({
      subject: { kind: 'background', id: 'dsh-ray-assistant-dreaming:lane1', workspace: root, principal: 'owner:default' },
      action: 'execute',
      resource: { kind: 'automation', id: 'dsh-ray-assistant-dreaming:lane1' },
      context: { initiator: 'background' },
    })
    expect(allowDecision.effect).toBe('allow')

    // 2. toolDefaultEffect: 'deny' with active rayHome -> baseline background rules and all 4 baseline budgets are active
    const denyCtx = new Context()
    contexts.push(denyCtx)
    await denyCtx.plugin(AssistantPolicyService, {
      databasePath: join(root, 'policy-deny.sqlite'),
      rayHome: join(root, 'ray-deny'),
      toolDefaultEffect: 'deny',
      proposalMaintenanceIntervalMs: 0,
    })
    await denyCtx.assistantPolicy.raySelf!.whenReady()

    for (const budgetId of [
      'assistant-dreaming-runs',
      'assistant-work-items-continuation',
      'assistant-growth-driver-runs',
      'assistant-growth-driver-scan',
    ]) {
      expect(denyCtx.assistantPolicy.getBudgetConfig(budgetId)).toMatchObject({
        id: budgetId,
        metric: 'automation-runs',
      })
    }
    const baselineAllowDecision = denyCtx.assistantPolicy.evaluate({
      subject: { kind: 'background', id: 'dsh-ray-assistant-dreaming:lane1', workspace: root, principal: 'owner:default' },
      action: 'execute',
      resource: { kind: 'automation', id: 'dsh-ray-assistant-dreaming:lane1' },
      context: { initiator: 'background' },
    })
    expect(baselineAllowDecision).toMatchObject({ effect: 'allow', ruleId: 'ray-baseline:bg-automation' })

    // 3. Explicit rayHome: false + toolDefaultEffect: 'deny' -> preserves strict default-deny without baseline rules/budgets
    const noRayCtx = new Context()
    contexts.push(noRayCtx)
    await noRayCtx.plugin(AssistantPolicyService, {
      databasePath: join(root, 'policy-noray.sqlite'),
      rayHome: false,
      toolDefaultEffect: 'deny',
      proposalMaintenanceIntervalMs: 0,
    })
    expect(noRayCtx.assistantPolicy.getBudgetConfig('assistant-dreaming-runs')).toBeUndefined()
    expect(noRayCtx.assistantPolicy.evaluate({
      subject: { kind: 'background', id: 'dsh-ray-assistant-dreaming:lane1', workspace: root, principal: 'owner:default' },
      action: 'execute',
      resource: { kind: 'automation', id: 'dsh-ray-assistant-dreaming:lane1' },
      context: { initiator: 'background' },
    })).toMatchObject({ effect: 'deny', reasonCode: 'default-deny' })
  })

  test('BUG-1 & BUG-2: handles delegationDepth: 0 on resumed reflection sessions, guards null/non-object usage, and rejects NaN/non-finite/non-positive budget requests', async () => {
    const root = await mkdtemp(join(tmpdir(), 'policy-bug1-bug2-'))
    roots.push(root)
    const rayHome = join(root, 'ray-home')

    // Pre-seed rayHome kernel with freeEnergyRatioBp = 0 to reproduce freeRemainingTokens === 0 boundary
    const seedCtx = new Context()
    await seedCtx.plugin(AssistantPolicyService, {
      databasePath: join(root, 'seed-policy.sqlite'),
      rayHome,
      proposalMaintenanceIntervalMs: 0,
    })
    await seedCtx.assistantPolicy.raySelf!.whenReady()
    const kernelPath = join(rayHome, 'kernel', 'kernel.json')
    const kernel = JSON.parse(await readFile(kernelPath, 'utf8')) as {
      energy: { dailyTokenCap: number; freeEnergyRatioBp: number }
    }
    kernel.energy.dailyTokenCap = 1_000
    kernel.energy.freeEnergyRatioBp = 0
    await writeFile(kernelPath, `${JSON.stringify(kernel, null, 2)}\n`, 'utf8')
    await seedCtx.fiber.dispose()

    const ctx = new Context()
    contexts.push(ctx)
    await ctx.plugin(AssistantPolicyService, {
      databasePath: join(root, 'policy.sqlite'),
      rayHome,
      proposalMaintenanceIntervalMs: 0,
    })
    const raySelf = ctx.assistantPolicy.raySelf!
    await raySelf.whenReady()
    expect(raySelf.energySnapshot().freeRemainingTokens).toBe(0)

    // BUG-1: Resumed reflection session carries delegationDepth: 0 from dsh-session-persistence-jsonl
    raySelf.setSessionRole('resumed-refl-0', 'reflection')
    raySelf.setSessionRole('resumed-free-worker-0', 'worker-free')
    const emit = ctx.emit as (ev: string, ...args: unknown[]) => void
    emit('session/event', { id: 'resumed-refl-0', header: { origin: 'interactive', delegationDepth: 0 } }, {
      type: 'assistant/message',
      data: { usage: { inputTokens: 20, outputTokens: 5, totalTokens: 25 } },
    })
    emit('session/event', { id: 'resumed-free-worker-0', header: { origin: 'interactive', delegationDepth: 0 } }, {
      type: 'assistant/message',
      data: { usage: { inputTokens: 30, outputTokens: 10, totalTokens: 40 } },
    })
    // origin: 'subagent' even with delegationDepth: 0 MUST still resolve as subagent
    emit('session/event', { id: 'sub-depth-0', header: { origin: 'subagent', delegationDepth: 0 } }, {
      type: 'assistant/message',
      data: { usage: { inputTokens: 10, outputTokens: 5, totalTokens: 15 } },
    })
    const snap1 = raySelf.energySnapshot()
    expect(snap1.freeTokensUsed).toBe(65)
    expect(snap1.ownerTokensUsed).toBe(15)

    // BUG-2: null / non-object usage payloads must not throw
    expect(() => emit('session/event', { id: 'resumed-refl-0', header: { delegationDepth: 0 } }, {
      type: 'assistant/message',
      data: null,
    })).not.toThrow()
    expect(() => emit('session/event', { id: 'resumed-refl-0', header: { delegationDepth: 0 } }, {
      type: 'assistant/message',
      data: { message: { usage: null } },
    })).not.toThrow()
    expect(() => emit('session/event', { id: 'resumed-refl-0', header: { delegationDepth: 0 } }, {
      type: 'assistant/message',
      data: { usage: 'invalid' },
    })).not.toThrow()

    // BUG-2: NaN, Infinity, -Infinity, 0, -10 rejected explicitly even with 0 free allowance
    for (const invalid of [Number.NaN, Number.POSITIVE_INFINITY, Number.NEGATIVE_INFINITY, 0, -10]) {
      const freeCheck = raySelf.energy.checkFreeEnergyBudget(invalid)
      expect(freeCheck.allowed).toBe(false)
      expect(freeCheck.reason).toBe('invalid-token-request')

      const ownerCheck = raySelf.energy.checkOwnerEnergyBudget(invalid)
      expect(ownerCheck.allowed).toBe(false)
      expect(ownerCheck.reason).toBe('invalid-token-request')

      const consumed = raySelf.tryConsumeFreeEnergy(invalid, 'bug2:invalid', 'resumed-refl-0')
      expect(consumed.ok).toBe(false)
      if (!consumed.ok) {
        expect(consumed.check.reason).toBe('invalid-token-request')
      }
    }

    const edb = new DatabaseSync(join(rayHome, 'energy', 'energy.sqlite'), { readOnly: true })
    try {
      const invalidRows = edb.prepare("SELECT tokens, allowed, reason FROM ray_energy_events WHERE reason = 'invalid-token-request'").all() as Array<{
        tokens: number
        allowed: number
        reason: string
      }>
      expect(invalidRows).toHaveLength(5)
      for (const row of invalidRows) {
        expect(row.tokens).toBe(0)
        expect(row.allowed).toBe(0)
      }
    } finally {
      edb.close()
    }
  })
})
