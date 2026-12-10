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

  test('decouples free lane from owner tokens, heals legacy wind_down=1 rows, and enforces free-only windDown and boundary math', async () => {
    const root = await mkdtemp(join(tmpdir(), 'policy-energy-decoupled-'))
    roots.push(root)

    // 1. Heavy consumeOwnerEnergy (5 * dailyTokenCap) leaves freeAllowanceTokens, freeRemainingTokens, windDown, DB wind_down, and checkFreeEnergyBudget unaffected
    const rayHome1 = join(root, 'ray-heavy-owner')
    const ctx1 = new Context()
    contexts.push(ctx1)
    await ctx1.plugin(AssistantPolicyService, {
      databasePath: join(root, 'policy-1.sqlite'),
      rayHome: rayHome1,
      proposalMaintenanceIntervalMs: 0,
    })
    const ray1 = ctx1.assistantPolicy.raySelf!
    await ray1.whenReady()
    const snap0 = ray1.energySnapshot()
    expect(snap0.freeAllowanceTokens).toBe(200_000)
    expect(snap0.freeRemainingTokens).toBe(200_000)
    expect(snap0.remainingDailyTokens).toBe(200_000)
    expect(snap0.windDown).toBe(false)

    const afterHeavyOwner = ray1.consumeOwnerEnergy(5 * snap0.dailyTokenCap, 'owner:heavy-burst', 'owner-sess-1')
    expect(afterHeavyOwner.ownerTokensUsed).toBe(5 * snap0.dailyTokenCap)
    expect(afterHeavyOwner.freeAllowanceTokens).toBe(200_000)
    expect(afterHeavyOwner.freeRemainingTokens).toBe(200_000)
    expect(afterHeavyOwner.remainingDailyTokens).toBe(200_000)
    expect(afterHeavyOwner.windDown).toBe(false)
    expect(ray1.checkFreeEnergyBudget(10_000)).toMatchObject({
      allowed: true,
      reason: 'ok',
      lane: 'free',
      windDown: false,
      freeRemainingTokens: 200_000,
      remainingDailyTokens: 200_000,
    })
    expect(ray1.tryConsumeFreeEnergy(1_000, 'free:after-heavy-owner', 'refl-1').ok).toBe(true)
    const db1 = new DatabaseSync(join(rayHome1, 'energy', 'energy.sqlite'), { readOnly: true })
    try {
      const row = db1.prepare('SELECT owner_tokens, free_tokens, wind_down FROM ray_energy_daily WHERE day_key = ?')
        .get(snap0.dayKey) as { owner_tokens: number; free_tokens: number; wind_down: number }
      expect(row).toEqual({
        owner_tokens: 5 * snap0.dailyTokenCap,
        free_tokens: 1_000,
        wind_down: 0,
      })
    } finally {
      db1.close()
    }

    // 2. Pre-existing DB row (owner_tokens=3_000_000, free_tokens=0, wind_down=1) recovers immediately and self-heals on next free write
    const rayHome2 = join(root, 'ray-legacy-row')
    const seedCtx = new Context()
    await seedCtx.plugin(AssistantPolicyService, {
      databasePath: join(root, 'seed-2.sqlite'),
      rayHome: rayHome2,
      proposalMaintenanceIntervalMs: 0,
    })
    await seedCtx.assistantPolicy.raySelf!.whenReady()
    const dayKey2 = seedCtx.assistantPolicy.raySelf!.energySnapshot().dayKey
    await seedCtx.fiber.dispose()

    const seedDb = new DatabaseSync(join(rayHome2, 'energy', 'energy.sqlite'))
    try {
      seedDb.prepare(`
        INSERT INTO ray_energy_daily (day_key, owner_tokens, free_tokens, turn_count, wind_down, updated_at)
        VALUES (?, 3000000, 0, 42, 1, ?)
        ON CONFLICT(day_key) DO UPDATE SET owner_tokens = 3000000, free_tokens = 0, turn_count = 42, wind_down = 1
      `).run(dayKey2, Date.now())
    } finally {
      seedDb.close()
    }

    const ctx2 = new Context()
    contexts.push(ctx2)
    await ctx2.plugin(AssistantPolicyService, {
      databasePath: join(root, 'policy-2.sqlite'),
      rayHome: rayHome2,
      proposalMaintenanceIntervalMs: 0,
    })
    const ray2 = ctx2.assistantPolicy.raySelf!
    await ray2.whenReady()
    const recoveredSnap = ray2.energySnapshot()
    expect(recoveredSnap.ownerTokensUsed).toBe(3_000_000)
    expect(recoveredSnap.freeTokensUsed).toBe(0)
    expect(recoveredSnap.freeAllowanceTokens).toBe(200_000)
    expect(recoveredSnap.freeRemainingTokens).toBe(200_000)
    expect(recoveredSnap.remainingDailyTokens).toBe(200_000)
    expect(recoveredSnap.windDown).toBe(false)
    expect(ray2.checkFreeEnergyBudget(500)).toMatchObject({
      allowed: true,
      reason: 'ok',
      windDown: false,
      freeRemainingTokens: 200_000,
    })
    // consumeOwnerEnergy must NOT touch wind_down; next free usage self-heals wind_down to 0 in SQLite
    ray2.consumeOwnerEnergy(25_000, 'owner:post-upgrade')
    const db2BeforeFree = new DatabaseSync(join(rayHome2, 'energy', 'energy.sqlite'), { readOnly: true })
    try {
      const row = db2BeforeFree.prepare('SELECT wind_down FROM ray_energy_daily WHERE day_key = ?')
        .get(dayKey2) as { wind_down: number }
      expect(row.wind_down).toBe(1)
    } finally {
      db2BeforeFree.close()
    }
    const afterFreeHeal = ray2.tryConsumeFreeEnergy(1_000, 'free:self-heal')
    expect(afterFreeHeal.ok).toBe(true)
    const db2AfterFree = new DatabaseSync(join(rayHome2, 'energy', 'energy.sqlite'), { readOnly: true })
    try {
      const row = db2AfterFree.prepare('SELECT owner_tokens, free_tokens, wind_down FROM ray_energy_daily WHERE day_key = ?')
        .get(dayKey2) as { owner_tokens: number; free_tokens: number; wind_down: number }
      expect(row).toEqual({ owner_tokens: 3_025_000, free_tokens: 1_000, wind_down: 0 })
    } finally {
      db2AfterFree.close()
    }

    // 3. Free usage crossing Math.floor(freeAllowanceTokens * 0.85) triggers windDown and blocks free while owner remains allowed
    const rayHome3 = join(root, 'ray-free-winddown')
    const seedCtx3 = new Context()
    await seedCtx3.plugin(AssistantPolicyService, {
      databasePath: join(root, 'seed-3.sqlite'),
      rayHome: rayHome3,
      proposalMaintenanceIntervalMs: 0,
    })
    await seedCtx3.assistantPolicy.raySelf!.whenReady()
    const kernel3Path = join(rayHome3, 'kernel', 'kernel.json')
    const kernel3 = JSON.parse(await readFile(kernel3Path, 'utf8')) as {
      energy: { dailyTokenCap: number; freeEnergyRatioBp: number }
    }
    kernel3.energy.dailyTokenCap = 10_000
    kernel3.energy.freeEnergyRatioBp = 2_000 // freeAllowanceTokens = 2_000, threshold = 1_700
    await writeFile(kernel3Path, `${JSON.stringify(kernel3, null, 2)}\n`, 'utf8')
    await seedCtx3.fiber.dispose()

    const ctx3 = new Context()
    contexts.push(ctx3)
    await ctx3.plugin(AssistantPolicyService, {
      databasePath: join(root, 'policy-3.sqlite'),
      rayHome: rayHome3,
      proposalMaintenanceIntervalMs: 0,
    })
    const ray3 = ctx3.assistantPolicy.raySelf!
    await ray3.whenReady()
    ray3.consumeOwnerEnergy(20_000, 'owner:prior-heavy')
    const justBelow = ray3.tryConsumeFreeEnergy(1_699, 'free:below-threshold')
    expect(justBelow.ok).toBe(true)
    if (justBelow.ok) {
      expect(justBelow.snapshot.windDown).toBe(false)
      expect(justBelow.snapshot.freeRemainingTokens).toBe(301)
    }
    const crossesThreshold = ray3.tryConsumeFreeEnergy(1, 'free:at-threshold')
    expect(crossesThreshold.ok).toBe(true)
    if (crossesThreshold.ok) {
      expect(crossesThreshold.snapshot.freeTokensUsed).toBe(1_700)
      expect(crossesThreshold.snapshot.windDown).toBe(true)
      expect(crossesThreshold.snapshot.freeRemainingTokens).toBe(300)
    }
    expect(ray3.checkFreeEnergyBudget(1)).toMatchObject({
      allowed: false,
      reason: 'daily-energy-wind-down',
      lane: 'free',
      windDown: true,
      freeRemainingTokens: 300,
    })
    expect(ray3.checkOwnerEnergyBudget(100_000)).toMatchObject({
      allowed: true,
      reason: 'owner-priority',
      lane: 'owner',
      windDown: true,
    })

    // 4. Boundaries: freeAllowanceTokens === 0 and freeAllowanceTokens === 1
    const rayHomeZero = join(root, 'ray-free-zero')
    const seedZero = new Context()
    await seedZero.plugin(AssistantPolicyService, {
      databasePath: join(root, 'seed-zero.sqlite'),
      rayHome: rayHomeZero,
      proposalMaintenanceIntervalMs: 0,
    })
    await seedZero.assistantPolicy.raySelf!.whenReady()
    const kernelZeroPath = join(rayHomeZero, 'kernel', 'kernel.json')
    const kernelZero = JSON.parse(await readFile(kernelZeroPath, 'utf8')) as {
      energy: { dailyTokenCap: number; freeEnergyRatioBp: number }
    }
    kernelZero.energy.dailyTokenCap = 1_000
    kernelZero.energy.freeEnergyRatioBp = 0
    await writeFile(kernelZeroPath, `${JSON.stringify(kernelZero, null, 2)}\n`, 'utf8')
    await seedZero.fiber.dispose()

    const ctxZero = new Context()
    contexts.push(ctxZero)
    await ctxZero.plugin(AssistantPolicyService, {
      databasePath: join(root, 'policy-zero.sqlite'),
      rayHome: rayHomeZero,
      proposalMaintenanceIntervalMs: 0,
    })
    const rayZero = ctxZero.assistantPolicy.raySelf!
    await rayZero.whenReady()
    expect(rayZero.energySnapshot()).toMatchObject({
      freeAllowanceTokens: 0,
      freeRemainingTokens: 0,
      remainingDailyTokens: 0,
      windDown: false,
    })
    expect(rayZero.checkFreeEnergyBudget(1)).toMatchObject({
      allowed: false,
      reason: 'free-energy-exhausted',
      windDown: false,
      freeRemainingTokens: 0,
    })

    const rayHomeOne = join(root, 'ray-free-one')
    const seedOne = new Context()
    await seedOne.plugin(AssistantPolicyService, {
      databasePath: join(root, 'seed-one.sqlite'),
      rayHome: rayHomeOne,
      proposalMaintenanceIntervalMs: 0,
    })
    await seedOne.assistantPolicy.raySelf!.whenReady()
    const kernelOnePath = join(rayHomeOne, 'kernel', 'kernel.json')
    const kernelOne = JSON.parse(await readFile(kernelOnePath, 'utf8')) as {
      energy: { dailyTokenCap: number; freeEnergyRatioBp: number }
    }
    kernelOne.energy.dailyTokenCap = 1_000
    kernelOne.energy.freeEnergyRatioBp = 10 // Math.floor(1_000 * 0.001) = 1
    await writeFile(kernelOnePath, `${JSON.stringify(kernelOne, null, 2)}\n`, 'utf8')
    await seedOne.fiber.dispose()

    const ctxOne = new Context()
    contexts.push(ctxOne)
    await ctxOne.plugin(AssistantPolicyService, {
      databasePath: join(root, 'policy-one.sqlite'),
      rayHome: rayHomeOne,
      proposalMaintenanceIntervalMs: 0,
    })
    const rayOne = ctxOne.assistantPolicy.raySelf!
    await rayOne.whenReady()
    expect(rayOne.energySnapshot()).toMatchObject({
      freeAllowanceTokens: 1,
      freeRemainingTokens: 1,
      remainingDailyTokens: 1,
      windDown: false,
    })
    expect(rayOne.checkFreeEnergyBudget(1)).toMatchObject({
      allowed: true,
      reason: 'ok',
      windDown: false,
      freeRemainingTokens: 1,
    })
    const spendOne = rayOne.tryConsumeFreeEnergy(1, 'free:one-boundary')
    expect(spendOne.ok).toBe(true)
    if (spendOne.ok) {
      expect(spendOne.snapshot.windDown).toBe(true)
      expect(spendOne.snapshot.freeRemainingTokens).toBe(0)
    }
    expect(rayOne.checkFreeEnergyBudget(1)).toMatchObject({
      allowed: false,
      reason: 'daily-energy-wind-down',
      windDown: true,
      freeRemainingTokens: 0,
    })
  })
})
