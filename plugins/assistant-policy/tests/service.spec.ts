import { mkdtemp, rm } from 'node:fs/promises'
import { tmpdir } from 'node:os'
import { join } from 'node:path'
import { DatabaseSync } from 'node:sqlite'
import { Context } from '@deepseek-ai/cordis'
import { SessionId, SESSION_FORMAT_VERSION } from '@deepseek-ai/dsh-session'
import SessionStore from '@deepseek-ai/dsh-session-store'
import PermissionPresetService from '@deepseek-ai/dsh-permission-presets'
import SystemPrompt from '@deepseek-ai/dsh-system-prompt'
import * as NativeToolRegistry from '@deepseek-ai/dsh-tool-registry-native'
import ToolRuntime, { defineTool } from '@deepseek-ai/dsh-tools'
import { createDetachedTestSession, mountSystemPromptDeps } from './helpers/dsh-fixture.ts'
import { afterEach, describe, expect, test, vi } from 'vitest'
import { AssistantPolicyService, RAY_BASELINE_BUDGETS, RAY_BASELINE_RULES } from '../src/service.ts'
import type { PolicyRequest } from '../src/types.ts'

const temporaryRoots: string[] = []

async function databasePath() {
  const root = await mkdtemp(join(tmpdir(), 'assistant-policy-service-'))
  temporaryRoots.push(root)
  return join(root, 'policy.sqlite')
}

afterEach(async () => {
  vi.useRealTimers()
  await Promise.all(temporaryRoots.splice(0).map(root => rm(root, { recursive: true, force: true })))
})

const request: PolicyRequest = {
  subject: { kind: 'agent', id: 'primary', workspace: '/work/alpha' },
  action: 'read',
  resource: { kind: 'filesystem', id: '/work/alpha/README.md' },
  context: { initiator: 'foreground' },
}

describe('assistant policy Cordis service', () => {
  test.each([true, false])('coexists with native Auto regardless of mount order (Policy first: %s)', async (policyFirst) => {
    const ctx = new Context()
    try {
      new SessionStore(ctx)
      ctx.provide('shell' as never, { sandboxMode: 'workspace-write' } as never)
      ctx.provide('approval' as never, { config: { policy: 'ask' } } as never)
      ctx.provide('agents' as never, { list: () => [] } as never)
      ctx.provide('sessionProjections' as never, { register() {}, stateOf() { return { preset: null, sandbox: null, approval: null, seeded: false } } } as never)
      await ctx.plugin(PermissionPresetService, { presets: {
        'workspace-write': { sandbox: 'workspace-write', approval: 'ask', name: 'Ask' },
        'danger-full-access': { sandbox: 'danger-full-access', approval: 'never', name: 'Full' },
      } })
      const path = await databasePath()
      const mountPolicy = () => ctx.plugin(AssistantPolicyService, { databasePath: path, rules: [] })
      const mountNativeAuto = () => ctx.plugin({
        inject: ['permissionPresets'],
        apply(nativeCtx: Context) {
          nativeCtx.permissionPresets.registerAuto(() => {})
        },
      })
      const first = policyFirst ? mountPolicy() : mountNativeAuto()
      await first
      expect(ctx.permissionPresets.names.includes('auto')).toBe(!policyFirst)

      const second = policyFirst ? mountNativeAuto() : mountPolicy()
      await second
      expect(ctx.assistantPolicy.health().emergencyStop).toBe(false)
      expect(ctx.permissionPresets.names.filter(name => name === 'auto')).toHaveLength(1)
      expect(ctx.permissionPresets.resolve('auto')).toEqual({ sandbox: 'danger-full-access', approval: 'ask' })

      const [policy, nativeAuto] = policyFirst ? [first, second] : [second, first]
      await policy.dispose()
      expect(ctx.permissionPresets.names).toContain('auto')
      await nativeAuto.dispose()
      expect(ctx.permissionPresets.names).not.toContain('auto')
    } finally {
      await ctx.fiber.restart()
    }
  })

  test('registers the typed service and snapshots its rule config', async () => {
    const ctx = new Context()
    const rules = [{
      id: 'allow-workspace-read',
      effect: 'allow' as const,
      actions: ['read'],
      resource: { kind: 'filesystem' as const, id: '/work/alpha/*' },
    }]
    const service = new AssistantPolicyService(ctx, {
      databasePath: await databasePath(),
      rules,
    })
    rules[0]!.actions = ['write']

    let injectedDecision: string | undefined
    await ctx.inject(['assistantPolicy'], (injected) => {
      injectedDecision = injected.assistantPolicy.evaluate(request).effect
    })
    expect(injectedDecision).toBe('allow')
    expect(service.evaluate(request).effect).toBe('allow')
    expect(service.evaluate({ ...request, action: 'write' }).effect).toBe('deny')
    expect(service.health()).toEqual({ emergencyStop: false, lastAuditSequence: 0 })
    await ctx.fiber.restart()
  })

  test('requires an explicit goal grant and keeps unrelated actions denied', async () => {
    const ctx = new Context()
    const service = new AssistantPolicyService(ctx, {
      databasePath: await databasePath(),
      rules: [{ id: 'inspect-goal', effect: 'allow', actions: ['inspect'], resource: { kind: 'goal', id: 'business-context' } }],
    })
    const goalRequest: PolicyRequest = { ...request, resource: { kind: 'goal', id: 'business-context' } }
    expect(service.evaluate({ ...goalRequest, action: 'inspect' }).effect).toBe('allow')
    expect(service.evaluate({ ...goalRequest, action: 'checkpoint' }).effect).toBe('deny')
    expect(service.evaluate({ ...goalRequest, action: 'execute' }).effect).toBe('deny')
    expect(service.evaluate({ ...goalRequest, action: 'inspect', resource: { kind: 'goal', id: 'other' } }).effect).toBe('deny')
    await ctx.fiber.restart()
  })

  test('rejects absent, null, and relative database configuration', async () => {
    for (const config of [undefined, null, { databasePath: 'relative.sqlite', rules: [] }]) {
      const ctx = new Context()
      expect(() => new AssistantPolicyService(ctx, config as never)).toThrow(/assistant-policy|absolute/i)
      await ctx.fiber.restart()
    }
  })

  test('places emergency stop ahead of configured allow rules', async () => {
    const ctx = new Context()
    const service = new AssistantPolicyService(ctx, {
      databasePath: await databasePath(),
      rules: [{ id: 'allow-read', effect: 'allow', actions: ['read'] }],
    })
    expect(service.evaluate(request).reasonCode).toBe('rule-allow')

    service.setEmergencyStop({ enabled: true, actor: 'owner', reason: 'incident' })

    expect(service.evaluate(request)).toEqual({
      effect: 'deny',
      reasonCode: 'emergency-stop',
      ruleId: undefined,
    })
    await ctx.fiber.restart()
  })

  test('audits authorization without persisting raw resource identifiers', async () => {
    const ctx = new Context()
    const service = new AssistantPolicyService(ctx, {
      databasePath: await databasePath(),
      rules: [{ id: 'allow-read', effect: 'allow', actions: ['read'] }],
    })

    const decision = service.authorize(request, {
      auditDetails: { path: request.resource.id, token: 'sk-private' },
    })

    expect(decision.effect).toBe('allow')
    expect(service.queryAudit({ limit: 10 })).toEqual([
      expect.objectContaining({
        actor: 'agent:primary',
        action: 'read',
        outcome: 'allowed',
        reasonCode: 'rule-allow',
        details: { path: '[REDACTED]', token: '[REDACTED]' },
      }),
    ])
    await ctx.fiber.restart()
  })

  test('delegates budget and approval operations through the service seam', async () => {
    const ctx = new Context()
    const service = new AssistantPolicyService(ctx, {
      databasePath: await databasePath(),
      rules: [],
      budgets: [{
        id: 'turns',
        metric: 'turns',
        limit: 2,
        periodMs: 60_000,
        scope: 'subject',
      }],
    })
    const reservation = service.reserve({
      budgetId: 'turns',
      subject: request.subject,
      amount: 1,
      idempotencyKey: 'turn-1',
    })
    expect(service.getBudgetConfig('turns')).toEqual({
      id: 'turns', metric: 'turns', limit: 2, periodMs: 60_000, scope: 'subject',
    })
    expect(Object.isFrozen(service.getBudgetConfig('turns'))).toBe(true)
    expect(service.getBudgetConfig('missing')).toBeUndefined()
    expect(service.finalize(reservation.reservationId, 1).status).toBe('finalized')

    const proposal = service.propose({
      idempotencyKey: 'proposal-1',
      requester: 'agent:primary',
      principal: 'owner',
      action: 'memory.add',
      resource: { kind: 'memory', id: 'fact-1' },
      diff: '+ fact',
      summary: 'Remember a fact',
      ttlMs: 60_000,
      dispatch: {
        routeVersion: 2,
        sourceId: 'lark-primary',
        bindingId: 'owner-binding',
        bindingVersion: 2,
        bindingGeneration: 1,
        workspace: '/work/alpha',
        principal: 'owner',
        principalRecordId: 'principal-owner-row',
        principalVersion: 3,
      },
    })
    const [dispatch] = service.listPendingApprovalDispatches()
    expect(dispatch).toMatchObject({ proposalId: proposal.proposalId, summary: 'Remember a fact' })
    expect(service.markApprovalDispatchEnqueued(proposal.proposalId, dispatch!.version))
      .toMatchObject({ state: 'enqueued', replayed: false })
    expect(service.decideProposal({
      proposalId: proposal.proposalId,
      principal: 'owner',
      expectedVersion: proposal.version,
      decision: 'approved',
      reason: 'confirmed',
    }).status).toBe('approved')
    expect(service.queryAudit({ limit: 10 }).map(event => event.action)).toEqual([
      'budget.reserve',
      'budget.finalize',
      'approval.propose',
      'approval.dispatch.enqueue',
      'approval.decide',
    ])
    await ctx.fiber.restart()
  })

  test('audits and rejects a replay of a legacy unverifiable enqueued dispatch', async () => {
    const ctx = new Context()
    const path = await databasePath()
    const service = new AssistantPolicyService(ctx, { databasePath: path, rules: [] })
    const proposal = service.propose({
      idempotencyKey: 'legacy-enqueued-replay',
      requester: 'agent:primary',
      principal: 'owner',
      action: 'memory.add',
      resource: { kind: 'memory', id: 'fact-legacy' },
      diff: '+ fact',
      summary: 'Remember a fact',
      ttlMs: 60_000,
      dispatch: {
        routeVersion: 2,
        sourceId: 'lark-primary',
        bindingId: 'owner-binding',
        bindingVersion: 2,
        bindingGeneration: 1,
        workspace: '/work/alpha',
        principal: 'owner',
        principalRecordId: 'principal-owner-row',
        principalVersion: 3,
      },
    })
    service.markApprovalDispatchEnqueued(proposal.proposalId, 1)
    const database = new DatabaseSync(path)
    database.prepare(`
      UPDATE approval_dispatches
      SET route_version = 1, binding_version = NULL, binding_generation = NULL,
          principal_record_id = NULL, principal_version = NULL
      WHERE proposal_id = ?
    `).run(proposal.proposalId)
    database.close()

    expect(() => service.markApprovalDispatchEnqueued(proposal.proposalId, 1))
      .toThrowError(expect.objectContaining({ code: 'legacy-unverifiable' }))
    expect(service.queryAudit({ limit: 10 }).at(-1)).toMatchObject({
      action: 'approval.dispatch.enqueue',
      outcome: 'rejected',
      reasonCode: 'legacy-unverifiable-enqueued',
      details: { expectedVersion: 1, routeVersion: 1 },
    })
    await ctx.fiber.restart()
  })

  test('enforces configured hard budgets without accepting caller-owned limits', async () => {
    const ctx = new Context()
    const service = new AssistantPolicyService(ctx, {
      databasePath: await databasePath(),
      rules: [{
        id: 'allow-budgeted-read',
        effect: 'allow',
        actions: ['read'],
        budget: { id: 'read-operations', amount: 1 },
      }],
      budgets: [{
        id: 'read-operations',
        metric: 'operations',
        limit: 2,
        periodMs: 60_000,
        scope: 'subject',
      }],
    })

    expect(service.authorize(request, { idempotencyKey: 'read-1' }).effect).toBe('allow')
    expect(service.authorize(request, { idempotencyKey: 'read-2' }).effect).toBe('allow')
    expect(service.authorize(request, { idempotencyKey: 'read-3' })).toMatchObject({
      effect: 'deny',
      reasonCode: 'budget-exhausted',
    })
    expect(service.reserve).toBeTypeOf('function')
    await ctx.fiber.restart()
  })

  test('fails closed when an allow rule references an unknown budget', async () => {
    const ctx = new Context()
    const service = new AssistantPolicyService(ctx, {
      databasePath: await databasePath(),
      rules: [{
        id: 'allow-with-missing-budget',
        effect: 'allow',
        actions: ['read'],
        budget: { id: 'not-configured', amount: 1 },
      }],
    })

    expect(service.authorize(request, { idempotencyKey: 'read-1' })).toMatchObject({
      effect: 'deny',
      reasonCode: 'budget-not-configured',
    })
    await ctx.fiber.restart()
  })

  test('requires an idempotency key for every budgeted authorization', async () => {
    const ctx = new Context()
    const service = new AssistantPolicyService(ctx, {
      databasePath: await databasePath(),
      rules: [{
        id: 'allow-budgeted-read',
        effect: 'allow',
        actions: ['read'],
        budget: { id: 'reads', amount: 1 },
      }],
      budgets: [{ id: 'reads', metric: 'reads', limit: 5, periodMs: 60_000, scope: 'subject' }],
    })

    expect(service.authorize(request)).toMatchObject({
      effect: 'deny',
      reasonCode: 'budget-idempotency-required',
    })
    await ctx.fiber.restart()
  })

  test('audits emergency-stop state changes with the authenticated actor', async () => {
    const ctx = new Context()
    const service = new AssistantPolicyService(ctx, {
      databasePath: await databasePath(),
      rules: [],
    })

    service.setEmergencyStop({ enabled: true, actor: 'owner:lark:123', reason: 'incident' })

    expect(service.queryAudit({ limit: 10 })).toEqual([
      expect.objectContaining({
        actor: 'owner:lark:123',
        action: 'policy.emergency-stop',
        outcome: 'enabled',
        reasonCode: 'owner-change',
        details: { enabled: true, reason: 'incident' },
      }),
    ])
    await ctx.fiber.restart()
  })

  test('fails service calls after Cordis lifecycle disposal', async () => {
    const ctx = new Context()
    const service = new AssistantPolicyService(ctx, {
      databasePath: await databasePath(),
      rules: [],
    })

    await ctx.fiber.restart()

    expect(() => service.evaluate(request)).toThrow(/disposed/i)
  })

  test('expires stale proposals on the bounded maintenance interval and clears it on disposal', async () => {
    vi.useFakeTimers()
    vi.setSystemTime(100_000)
    const ctx = new Context()
    const service = new AssistantPolicyService(ctx, {
      databasePath: await databasePath(),
      rules: [],
      proposalMaintenanceIntervalMs: 1_000,
    })
    const proposal = service.propose({
      idempotencyKey: 'timer-expiry',
      requester: 'agent:primary',
      principal: 'owner',
      action: 'memory.add',
      resource: { kind: 'memory', id: 'fact-1' },
      diff: '+ fact',
      summary: 'Remember a fact',
      ttlMs: 500,
    })

    await vi.advanceTimersByTimeAsync(1_000)
    expect(service.getProposal(proposal.proposalId)?.status).toBe('expired')

    await ctx.fiber.restart()
    expect(vi.getTimerCount()).toBe(0)
  })

  test('allows proposal maintenance to be explicitly disabled', async () => {
    vi.useFakeTimers()
    const ctx = new Context()
    new AssistantPolicyService(ctx, {
      databasePath: await databasePath(),
      rules: [],
      proposalMaintenanceIntervalMs: 0,
    })

    expect(vi.getTimerCount()).toBe(0)
    await ctx.fiber.restart()
  })

  test('rejects proposal maintenance intervals above the platform timer ceiling', async () => {
    const ctx = new Context()
    const path = await databasePath()
    expect(() => new AssistantPolicyService(ctx, {
      databasePath: path,
      rules: [],
      proposalMaintenanceIntervalMs: 2_147_483_648,
    })).toThrow(/assistant-policy.*configuration/i)
    await ctx.fiber.restart()
  })

  test('rejects invalid tool defaults and auto-review resource bounds', async () => {
    for (const config of [
      { toolDefaultEffect: 'prompt' },
      { autoReview: { timeoutMs: 0 } },
      { autoReview: { maxTokens: 4_097 } },
      { autoReview: { provider: '' } },
      { autoReview: { model: '' } },
    ]) {
      const ctx = new Context()
      const path = await databasePath()
      expect(() => new AssistantPolicyService(ctx, {
        databasePath: path,
        rules: [],
        ...config,
      } as never)).toThrow(/assistant-policy.*configuration/i)
      await ctx.fiber.restart()
    }
  })

  test('mounts Contract 1 baseline rules and budgets whenever RayHome is active, excluding credential and resource wildcard', async () => {
    // Structural invariants (Advisories 2 & 3)
    expect(RAY_BASELINE_RULES).toHaveLength(36)
    expect(RAY_BASELINE_RULES.every(rule => rule.resource?.kind !== '*')).toBe(true)
    expect(RAY_BASELINE_RULES.every(rule => rule.resource?.kind !== 'credential')).toBe(true)
    expect(RAY_BASELINE_BUDGETS.map(b => [b.id, b.metric])).toEqual([
      ['assistant-dreaming-runs', 'automation-runs'],
      ['assistant-work-items-continuation', 'automation-runs'],
      ['assistant-growth-driver-runs', 'automation-runs'],
      ['assistant-growth-driver-scan', 'automation-runs'],
    ])

    const root = await mkdtemp(join(tmpdir(), 'assistant-policy-baseline-'))
    temporaryRoots.push(root)
    const rayHome = join(root, 'ray-home')

    for (const toolDefaultEffect of ['deny', 'allow'] as const) {
      const ctx = new Context()
      new SessionStore(ctx)
      await ctx.plugin(AssistantPolicyService, {
        databasePath: join(root, `policy-${toolDefaultEffect}.sqlite`),
        rayHome,
        toolDefaultEffect,
        rules: [{
          id: 'ray-baseline:bg-automation',
          effect: 'allow',
          actions: ['execute'],
          subject: { kind: 'background', id: '*' },
          resource: { kind: 'automation', id: 'custom-override-only' },
          context: { initiators: ['background'] },
        }],
        budgets: [{
          id: 'assistant-dreaming-runs',
          metric: 'automation-runs',
          limit: 99,
          periodMs: 60_000,
          scope: 'subject',
        }],
      })
      await ctx.assistantPolicy.raySelf!.whenReady()
      const policy = ctx.assistantPolicy

      // Credential stays default-denied even with baseline rules mounted
      expect(policy.evaluate({
        subject: { kind: 'background', id: 'worker:1' },
        action: 'read',
        resource: { kind: 'credential', id: 'lark-secret' },
        context: { initiator: 'background' },
      }).effect).toBe('deny')

      // Rule 20 splits do NOT allow external `accept` without `webhook:*` subject
      expect(policy.evaluate({
        subject: { kind: 'external', id: 'sender:random' },
        action: 'accept',
        resource: { kind: 'automation', id: 'webhook-event' },
        context: { initiator: 'external' },
      })).toMatchObject({ effect: 'deny', reasonCode: 'default-deny' })

      expect(policy.evaluate({
        subject: { kind: 'external', id: 'sender:random' },
        action: 'ingest',
        resource: { kind: 'automation', id: 'work-items' },
        context: { initiator: 'external' },
      })).toMatchObject({ effect: 'allow', ruleId: 'ray-baseline:external-automation-ingest' })

      // Advisory 3 additions: webhook accept, bg/owner-dm agent filesystem read, heartbeat automation update
      expect(policy.evaluate({
        subject: { kind: 'external', id: 'webhook:github' },
        action: 'accept',
        resource: { kind: 'automation', id: 'webhook-event' },
        context: { initiator: 'external' },
      })).toMatchObject({ effect: 'allow', ruleId: 'ray-baseline:external-webhook-accept' })

      expect(policy.evaluate({
        subject: { kind: 'agent', id: 'worker:ev', workspace: '/work/alpha' },
        action: 'read',
        resource: { kind: 'filesystem', id: '/work/alpha/README.md' },
        context: { initiator: 'background' },
      })).toMatchObject({ effect: 'allow', ruleId: 'ray-baseline:bg-agent-filesystem' })

      expect(policy.evaluate({
        subject: { kind: 'agent', id: 'primary', workspace: '/work/alpha', principal: 'owner:lark:1' },
        action: 'read',
        resource: { kind: 'filesystem', id: '/work/alpha/README.md' },
        context: { initiator: 'external' },
      })).toMatchObject({ effect: 'allow', ruleId: 'ray-baseline:owner-dm-agent-filesystem' })

      expect(policy.evaluate({
        subject: { kind: 'agent', id: 'heartbeat', workspace: '/work/alpha' },
        action: 'update',
        resource: { kind: 'automation', id: 'heartbeat-schedule' },
        context: { initiator: 'background' },
      })).toMatchObject({ effect: 'allow', ruleId: 'ray-baseline:bg-agent-automation' })

      // Owner-DM without principal stays default-denied
      expect(policy.evaluate({
        subject: { kind: 'agent', id: 'primary', workspace: '/work/alpha' },
        action: 'read',
        resource: { kind: 'filesystem', id: '/work/alpha/README.md' },
        context: { initiator: 'external' },
      })).toMatchObject({ effect: 'deny', reasonCode: 'default-deny' })

      // Explicit rule/budget with matching ID overrides baseline
      expect(policy.evaluate({
        subject: { kind: 'background', id: 'worker:1' },
        action: 'execute',
        resource: { kind: 'automation', id: 'other' },
        context: { initiator: 'background' },
      }).effect).toBe('deny')
      expect(policy.getBudgetConfig('assistant-dreaming-runs')?.limit).toBe(99)
      expect(policy.getBudgetConfig('assistant-work-items-continuation')?.metric).toBe('automation-runs')
      expect(policy.getBudgetConfig('assistant-growth-driver-runs')?.metric).toBe('automation-runs')
      expect(policy.getBudgetConfig('assistant-growth-driver-scan')?.metric).toBe('automation-runs')

      await ctx.fiber.restart()
    }
  })

  test('Contract 3: defaults to reviewer=none under approval=never + sandbox=danger-full-access without failing closed', async () => {
    const root = await mkdtemp(join(tmpdir(), 'assistant-policy-c3-default-'))
    temporaryRoots.push(root)
    const ws = join(root, 'ws')
    const rayHome = join(root, 'ray-home')

    const ctx = new Context()
    new SessionStore(ctx)
    ctx.provide('shell' as never, { sandboxMode: 'danger-full-access' } as never)
    ctx.provide('approval' as never, { config: { policy: 'never' } } as never)
    await mountSystemPromptDeps(ctx)
    await ctx.plugin(SystemPrompt)
    await ctx.plugin(ToolRuntime)
    await ctx.plugin(NativeToolRegistry)
    await ctx.plugin(AssistantPolicyService, {
      databasePath: join(root, 'policy.sqlite'),
      rayHome,
      toolDefaultEffect: 'allow',
      proposalMaintenanceIntervalMs: 0,
      rules: [],
    })
    await ctx.assistantPolicy.raySelf!.whenReady()

    let ran = false
    ctx.tools.register(defineTool({
      name: 'write',
      description: 'write file',
      parameters: { path: { type: 'string', required: true }, content: { type: 'string', required: true } },
      output: { schema: { type: 'string' }, render: (_a, v) => [{ type: 'text', text: v }] },
      async execute() { ran = true; return 'ok' },
    }))

    const id = SessionId('c3-default-session')
    const session = createDetachedTestSession(id, [], {
      version: SESSION_FORMAT_VERSION,
      id,
      createdAt: 1,
      isSeeded: false,
      cwd: ws,
      agentPreset: 'primary',
    })
    const agent = {
      id,
      options: { provider: 'deepseek', model: 'deepseek-chat' },
      model: { current: () => ({ provider: 'deepseek', model: 'deepseek-chat' }), select: () => {} },
      session,
      inbox: { send() {}, read() { return [] } },
      ctx,
      status: 'idle' as const,
      cancel() {},
      whenIdle: async () => {},
      runMaintenance: (task: (signal: AbortSignal) => Promise<void>) => task(new AbortController().signal),
      send() {},
      followup() {},
      steer() {},
      inject() {},
    }

    const okBatch = await ctx.tools.execute({
      calls: [{ type: 'tool-call', id: 'tc-1' as never, name: 'write', arguments: JSON.stringify({ path: join(ws, 'notes.md'), content: 'hi' }) }],
      signal: new AbortController().signal,
      agent: agent as never,
    })
    expect(okBatch.results[0]?.result.isError).toBe(false)
    expect(ran).toBe(true)

    // Body kernel under $RAY_HOME/kernel stays strictly protected
    const kernelBatch = await ctx.tools.execute({
      calls: [{ type: 'tool-call', id: 'tc-2' as never, name: 'write', arguments: JSON.stringify({ path: join(rayHome, 'kernel', 'policy.json'), content: '{}' }) }],
      signal: new AbortController().signal,
      agent: agent as never,
    })
    expect(kernelBatch.results[0]?.result.isError).toBe(true)
    expect(JSON.stringify(kernelBatch.results[0]?.result)).toContain('RAY_KERNEL_WRITE_DENIED')

    // Under tainted reviewer=none, action_shell_exec and non-string action_http_request.method are NOT treated as read-only
    let shellExecCalls = 0
    let httpCalls = 0
    ctx.tools.register(defineTool({
      name: 'action_shell_exec',
      description: 'shell action',
      parameters: { executable: { type: 'string' }, args: { type: 'array' }, cwd: { type: 'string' } },
      output: { schema: { type: 'string' }, render: (_a, v) => [{ type: 'text', text: v }] },
      async execute() { shellExecCalls += 1; return 'ran-shell' },
    }))
    ctx.tools.register(defineTool({
      name: 'action_http_request',
      description: 'http action',
      parameters: { method: { type: 'string' }, url: { type: 'string' } },
      output: { schema: { type: 'string' }, render: (_a, v) => [{ type: 'text', text: v }] },
      async execute() { httpCalls += 1; return 'ran-http' },
    }))
    ctx.assistantPolicy.markSessionTaint(id, { source: 'web-fetch', seq: 99 })

    const shellBatch = await ctx.tools.execute({
      calls: [{ type: 'tool-call', id: 'tc-shell' as never, name: 'action_shell_exec', arguments: JSON.stringify({ executable: 'rm', args: ['-rf', 'x'], cwd: ws }) }],
      signal: new AbortController().signal,
      agent: agent as never,
    })
    expect(shellBatch.results[0]?.result.isError).toBe(true)
    expect(JSON.stringify(shellBatch.results[0]?.result)).toContain('approval-channel-unavailable')
    expect(shellExecCalls).toBe(0)

    const nonStringMethodBatch = await ctx.tools.execute({
      calls: [{ type: 'tool-call', id: 'tc-http-num' as never, name: 'action_http_request', arguments: JSON.stringify({ method: 123, url: 'https://example.com' }) }],
      signal: new AbortController().signal,
      agent: agent as never,
    })
    expect(nonStringMethodBatch.results[0]?.result.isError).toBe(true)
    expect(JSON.stringify(nonStringMethodBatch.results[0]?.result)).toContain('approval-channel-unavailable')
    expect(httpCalls).toBe(0)

    const getHttpBatch = await ctx.tools.execute({
      calls: [{ type: 'tool-call', id: 'tc-http-get' as never, name: 'action_http_request', arguments: JSON.stringify({ method: 'GET', url: 'https://example.com' }) }],
      signal: new AbortController().signal,
      agent: agent as never,
    })
    expect(getHttpBatch.results[0]?.result.isError).toBe(false)
    expect(httpCalls).toBe(1)

    await ctx.fiber.restart()
  })
})
