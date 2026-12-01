import { Context } from '@deepseek-ai/cordis'
import { mkdtemp, rm } from 'node:fs/promises'
import { tmpdir } from 'node:os'
import { join } from 'node:path'
import { DatabaseSync } from 'node:sqlite'
import { afterEach, describe, expect, test, vi } from 'vitest'
import { AssistantPolicyService, requiresAssistantPolicyRestart, type Config } from '../src/index.js'

const roots: string[] = []
afterEach(async () => Promise.all(roots.splice(0).map(root => rm(root, { recursive: true, force: true }))))

describe('AssistantPolicyService internal/update cascade minimization', () => {
  test('reconciles rules, budgets, and proposalMaintenanceIntervalMs in place without tearing down dependents', async () => {
    const root = await mkdtemp(join(tmpdir(), 'assistant-policy-in-place-'))
    roots.push(root)
    const rayHome = join(root, 'ray-home')
    const ctx = new Context()
    const policyFiber = ctx.plugin(AssistantPolicyService, {
      rayHome,
      databasePath: join(root, 'policy.sqlite'),
      toolDefaultEffect: 'allow',
      proposalMaintenanceIntervalMs: 50,
      rules: [],
      budgets: [],
    })
    await policyFiber

    let dependentDisposals = 0
    const dependentFiber = ctx.plugin({
      name: 'downstream-dependent',
      inject: ['assistantPolicy'],
      apply(depCtx) {
        depCtx.effect(() => () => {
          dependentDisposals += 1
        })
      },
    })
    await dependentFiber

    const unwrap = (v: unknown) => (v as Record<symbol, unknown>)[Symbol.for('cordis.original')] ?? v
    const initialFiberUid = policyFiber.uid
    const initialDependentUid = dependentFiber.uid
    const initialPolicyService = unwrap(ctx.get('assistantPolicy'))

    expect(ctx.assistantPolicy.inspectHostConfiguration().toolDefaultEffect).toBe('allow')
    expect(ctx.assistantPolicy.evaluate({
      subject: { kind: 'agent', id: 'standard', workspace: '/work/a' },
      action: 'execute',
      resource: { kind: 'tool', id: 'write' },
      context: { initiator: 'foreground' },
    })).toMatchObject({ effect: 'deny', reasonCode: 'default-deny' })
    // Default rayHome auto-dreaming rules and budget are present initially
    expect(ctx.assistantPolicy.evaluate({
      subject: { kind: 'background', id: 'assistant-dreaming', workspace: '*', principal: '*' },
      action: 'reconcile',
      resource: { kind: 'automation', id: 'dsh-ray-assistant-dreaming:nightly' },
      context: { initiator: 'background' },
    })).toMatchObject({ effect: 'allow', ruleId: 'ray-auto:assistant-dreaming:reconcile' })

    const nextConfig: Config = {
      rayHome,
      databasePath: join(root, 'policy.sqlite'),
      toolDefaultEffect: 'allow',
      proposalMaintenanceIntervalMs: 250,
      rules: [
        {
          id: 'deny-bash',
          effect: 'deny',
          subject: { kind: 'agent', id: '*', workspace: '*' },
          actions: ['execute'],
          resource: { kind: 'tool', id: 'bash' },
          context: { initiators: ['foreground'] },
        },
      ],
      budgets: [
        {
          id: 'custom-runs',
          metric: 'runs',
          limit: 5,
          periodMs: 60_000,
          scope: 'global',
        },
      ],
    }

    await policyFiber.update(nextConfig, true)

    // Same Fiber uid, same Service instance, zero dependent disposals!
    expect(policyFiber.uid).toBe(initialFiberUid)
    expect(dependentFiber.uid).toBe(initialDependentUid)
    expect(dependentDisposals).toBe(0)
    expect(unwrap(ctx.get('assistantPolicy'))).toBe(initialPolicyService)

    // New rules & budgets take effect immediately
    expect(ctx.assistantPolicy.evaluate({
      subject: { kind: 'agent', id: 'standard', workspace: '/work/a' },
      action: 'execute',
      resource: { kind: 'tool', id: 'bash' },
      context: { initiator: 'foreground' },
    })).toMatchObject({ effect: 'deny', ruleId: 'deny-bash' })

    // Auto-dreaming rules and default budget survive benign rule/budget updates
    expect(ctx.assistantPolicy.evaluate({
      subject: { kind: 'background', id: 'assistant-dreaming', workspace: '*', principal: '*' },
      action: 'reconcile',
      resource: { kind: 'automation', id: 'dsh-ray-assistant-dreaming:nightly' },
      context: { initiator: 'background' },
    })).toMatchObject({ effect: 'allow', ruleId: 'ray-auto:assistant-dreaming:reconcile' })
    const dreamingReservation = ctx.assistantPolicy.reserve({
      budgetId: 'assistant-dreaming-runs',
      subject: { kind: 'background', id: 'assistant-dreaming' },
      amount: 1,
      idempotencyKey: 'dreaming-after-update-1',
    })
    expect(dreamingReservation.remaining).toBe(23)

    // Audit trail records the in-place config update
    const db = new DatabaseSync(join(root, 'policy.sqlite'), { readOnly: true })
    try {
      const events = db.prepare('SELECT action, reason_code FROM audit_events').all() as Array<{
        action: string
        reason_code: string
      }>
      expect(events.some(event => event.action === 'policy.config.update' && event.reason_code === 'internal-update')).toBe(true)
    } finally {
      db.close()
    }

    await ctx.fiber.dispose()
  })

  test('rejects invalid duplicate budget atomically without mutating live rules or budgets', async () => {
    const root = await mkdtemp(join(tmpdir(), 'assistant-policy-atomic-'))
    roots.push(root)
    const ctx = new Context()
    const policyFiber = ctx.plugin(AssistantPolicyService, {
      rayHome: false,
      databasePath: join(root, 'policy.sqlite'),
      toolDefaultEffect: 'deny',
      rules: [
        {
          id: 'allow-read',
          effect: 'allow',
          subject: { kind: 'agent', id: '*', workspace: '*' },
          actions: ['execute'],
          resource: { kind: 'tool', id: 'read' },
          context: { initiators: ['foreground'] },
        },
      ],
      budgets: [
        { id: 'b1', metric: 'calls', limit: 3, periodMs: 60_000, scope: 'global' },
      ],
    })
    await policyFiber

    await expect(Promise.resolve().then(() => policyFiber.update({
      rayHome: false,
      databasePath: join(root, 'policy.sqlite'),
      toolDefaultEffect: 'deny',
      rules: [],
      budgets: [
        { id: 'dup', metric: 'calls', limit: 1, periodMs: 60_000, scope: 'global' },
        { id: 'dup', metric: 'calls', limit: 2, periodMs: 60_000, scope: 'global' },
      ],
    }, true))).rejects.toThrow(/duplicate budget id/)

    // Original rules & budgets remain intact
    expect(ctx.assistantPolicy.evaluate({
      subject: { kind: 'agent', id: 'standard', workspace: '/work/a' },
      action: 'execute',
      resource: { kind: 'tool', id: 'read' },
      context: { initiator: 'foreground' },
    })).toMatchObject({ effect: 'allow', ruleId: 'allow-read' })
    expect(ctx.assistantPolicy.inspectHostConfiguration().budgets.map(b => b.id)).toEqual(['b1'])

    await ctx.fiber.dispose()
  })

  test('requiresAssistantPolicyRestart flags structural and M2 security boundary changes and triggers restart', async () => {
    const root = await mkdtemp(join(tmpdir(), 'assistant-policy-restart-'))
    roots.push(root)
    const base: Config = {
      rayHome: join(root, 'ray-1'),
      databasePath: join(root, 'policy-1.sqlite'),
      toolDefaultEffect: 'deny',
      autoReview: { enabled: true, timeoutMs: 30_000, maxTokens: 512 },
      rules: [],
      budgets: [],
      proposalMaintenanceIntervalMs: 15_000,
    }

    expect(requiresAssistantPolicyRestart(base, {
      ...base,
      rules: [{ id: 'r1', effect: 'allow', actions: ['execute'] }],
      budgets: [{ id: 'b1', metric: 'runs', limit: 2, periodMs: 60_000, scope: 'global' }],
      proposalMaintenanceIntervalMs: 5_000,
    })).toBe(false)

    expect(requiresAssistantPolicyRestart(base, { ...base, rayHome: join(root, 'ray-2') })).toBe(true)
    expect(requiresAssistantPolicyRestart(base, { ...base, databasePath: join(root, 'policy-2.sqlite') })).toBe(true)
    expect(requiresAssistantPolicyRestart(base, { ...base, toolDefaultEffect: 'allow' })).toBe(true)
    expect(requiresAssistantPolicyRestart(base, {
      ...base,
      autoReview: { enabled: false, timeoutMs: 30_000, maxTokens: 512 },
    })).toBe(true)

    const ctx = new Context()
    const policyFiber = ctx.plugin(AssistantPolicyService, base)
    await policyFiber
    const onDispose = vi.fn()
    const dependentFiber = ctx.plugin({
      name: 'dep-restart-check',
      inject: ['assistantPolicy'],
      apply(depCtx) {
        depCtx.effect(() => () => { onDispose() })
      },
    })
    await dependentFiber

    await policyFiber.update({ ...base, toolDefaultEffect: 'allow' }, true)
    expect(onDispose).toHaveBeenCalledTimes(1)
    expect(ctx.assistantPolicy.inspectHostConfiguration().toolDefaultEffect).toBe('allow')

    await ctx.fiber.dispose()
  })
})
