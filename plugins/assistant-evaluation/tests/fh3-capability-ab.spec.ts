import { Context } from '@deepseek-ai/cordis'
import type { Agent } from '@deepseek-ai/dsh-agent'
import { createInboxStub, MemorySessionDataService } from '@deepseek-ai/dsh-agent-loop-testkit'
import { ToolCallId } from '@deepseek-ai/dsh-llm'
import SkillRegistry from '@deepseek-ai/dsh-skill'
import { SessionId, SessionLogOffset, SESSION_FORMAT_VERSION } from '@deepseek-ai/dsh-session'
import { SessionProjectionRegistry } from '@deepseek-ai/dsh-session-projection'
import { Session } from '@deepseek-ai/dsh-session-store'
import SystemPrompt from '@deepseek-ai/dsh-system-prompt'
import * as NativeToolRegistry from '@deepseek-ai/dsh-tool-registry-native'
import ToolRuntime, { type ToolBatchInput } from '@deepseek-ai/dsh-tools'
import { AssistantPolicyService, setApprovalReviewer, type Config as PolicyConfig } from '@dsh-ray/assistant-policy'
import { acceptanceDigest } from '@dsh-ray/task-acceptance-contract'
import { mkdtempSync, readFileSync } from 'node:fs'
import { rm } from 'node:fs/promises'
import { tmpdir } from 'node:os'
import { dirname, join, resolve } from 'node:path'
import { fileURLToPath } from 'node:url'
import { afterEach, describe, expect, test } from 'vitest'
import { AssistantEvaluationService } from '../src/service.js'
import type { CapabilityCatalogAbCellRequest } from '../src/capability-ab.js'
import type { BenchmarkObservation } from '../src/benchmark/types.js'

const contexts: Context[] = []
const roots: string[] = []

afterEach(async () => {
  await Promise.all(contexts.splice(0).map(async ctx => {
    try { await ctx.fiber.dispose() } catch { /* ignore */ }
  }))
  await Promise.all(roots.splice(0).map(root => rm(root, { recursive: true, force: true })))
})

function makeRayAgent(
  suffix: string,
  cwd: string,
  opts?: {
    sessionId?: string
    provider?: string
    model?: string
    reasoningEffort?: string
    origin?: 'subagent'
    delegationDepth?: number
  },
): Agent {
  const id = SessionId(opts?.sessionId ?? `eval-ab-${suffix}`)
  const session = Session.fromData(
    new MemorySessionDataService(new Context()).replayDecodedLog({
      header: {
        version: SESSION_FORMAT_VERSION,
        id,
        createdAt: 1,
        cwd,
        agentPreset: 'standard',
        isSeeded: false,
        ...(opts?.origin !== undefined ? { origin: opts.origin } : {}),
        ...(opts?.delegationDepth !== undefined ? { delegationDepth: opts.delegationDepth } : {}),
      },
      events: [],
      inheritedEventCount: SessionLogOffset(0),
      eventState: 'detached',
    }),
    { mode: 'create' },
  )
  const provider = opts?.provider ?? 'deepseek'
  const model = opts?.model ?? 'deepseek-v4-lite'
  return {
    id,
    options: { provider, model, ...(opts?.reasoningEffort ? { reasoningEffort: opts.reasoningEffort } : {}) } as never,
    session,
    inbox: createInboxStub(),
    ctx: new Context(),
    status: 'idle',
    model: {
      current: () => ({ provider, model }),
      select: () => {},
    },
    cancel() {},
    whenIdle: async () => {},
    runMaintenance: task => task(new AbortController().signal),
    send() {},
    followup() {},
    steer() {},
    inject() {},
  }
}

function callTool(name: string, args: Record<string, unknown>, agent?: Agent): ToolBatchInput {
  return {
    calls: [{
      type: 'tool-call',
      id: ToolCallId(`ab-call-${Math.random().toString(36).slice(2)}`),
      name,
      arguments: JSON.stringify(args),
    }],
    signal: new AbortController().signal,
    ...(agent === undefined ? {} : { agent }),
  }
}

async function createAbHarness(options?: {
  routeSupport?: Record<string, { toolUpdate?: 'addition-only' | 'in-history' }>
  policyRules?: PolicyConfig['rules']
  policyBudgets?: PolicyConfig['budgets']
}) {
  const root = mkdtempSync(join(tmpdir(), 'fh3-eval-ab-'))
  roots.push(root)
  const rayHome = join(root, 'ray-home')
  const ws = join(root, 'ws')
  const { mkdirSync } = await import('node:fs')
  mkdirSync(ws, { recursive: true })

  const routes = new Map<string, { toolUpdate?: 'addition-only' | 'in-history' }>(
    Object.entries(options?.routeSupport ?? {
      'deepseek:deepseek-v4-lite': { toolUpdate: 'addition-only' },
      'openai:gpt-4.1': { toolUpdate: 'in-history' },
      'deepseek:deepseek-v4-pro': {},
      'codex-direct:gpt-5.4': {},
    }),
  )

  const ctx = new Context()
  contexts.push(ctx)
  ctx.provide('llm' as never, {
    resolveModelInfo: async (provider: string, model: string) => routes.get(`${provider}:${model}`),
  } as never)
  await ctx.plugin(MemorySessionDataService)
  await ctx.plugin(SessionProjectionRegistry)
  await ctx.plugin(SystemPrompt)
  await ctx.plugin(SkillRegistry)
  await ctx.plugin(ToolRuntime)
  await ctx.plugin(NativeToolRegistry)
  await ctx.plugin(AssistantPolicyService, {
    rayHome,
    databasePath: join(root, 'policy.sqlite'),
    toolDefaultEffect: 'allow',
    proposalMaintenanceIntervalMs: 0,
    rules: options?.policyRules ?? [
      {
        id: 'allow-fh3-ab-eval',
        effect: 'allow',
        subject: { kind: 'agent', id: 'standard', workspace: ws },
        actions: ['execute'],
        resource: { kind: 'tool', id: 'evaluation_capability_ab' },
        context: { initiators: ['foreground'] },
      },
    ],
    budgets: options?.policyBudgets ?? [],
  })
  await ctx.assistantPolicy.raySelf!.whenReady()
  await ctx.plugin(AssistantEvaluationService, {
    databasePath: join(root, 'evaluation.sqlite'),
  })

  return {
    root,
    ws,
    rayHome,
    ctx,
    policy: ctx.assistantPolicy,
    evaluation: ctx.assistantEvaluation,
  }
}

function makeHealthyObservation(req: CapabilityCatalogAbCellRequest, overrides?: {
  inputTokens?: number
  outputTokens?: number
  costUsdMicros?: number | null
  toolCalls?: number
  latencyMs?: number
  verdict?: 'achieved' | 'not-achieved' | 'unknown'
}): BenchmarkObservation {
  const on = req.capabilityCatalogEnabled
  return {
    versions: req.variant.versions,
    inputDigest: req.task.inputDigest,
    acceptanceDigest: req.task.acceptanceDigest,
    verdict: overrides?.verdict ?? 'achieved',
    metrics: {
      inputTokens: overrides?.inputTokens ?? (on ? 4_000 : 12_000),
      outputTokens: overrides?.outputTokens ?? (on ? 350 : 300),
      costUsdMicros: overrides?.costUsdMicros !== undefined ? overrides.costUsdMicros : (on ? 1_100 : 3_200),
      toolCalls: overrides?.toolCalls ?? (on ? 3 : 2),
      rework: 0,
      interventions: 0,
      latencyMs: overrides?.latencyMs ?? (on ? 950 : 900),
    },
    evidenceDigest: acceptanceDigest({ cellId: req.cell.id, on }),
    quiescent: true,
  }
}

describe('FH3 Ray-Callable Online A/B Eval (evaluation_capability_ab)', () => {
  test('fails closed on missing owner authorization, forged/missing attestation, subagent, background worker, tainted session, policy rule deny/default-deny, and unsupported routes', async () => {
    const hDefaultDeny = await createAbHarness({ policyRules: [] })
    const ownerDefaultDeny = makeRayAgent('owner-default-deny', hDefaultDeny.ws)
    hDefaultDeny.policy.raySelf!.setSessionRole(String(ownerDefaultDeny.session.id), 'front-consciousness')
    const defaultDenyAttest = hDefaultDeny.evaluation.issueCapabilityAbOwnerAttestation({ principal: 'owner-test' })
    const defaultDenyRes = await hDefaultDeny.evaluation.evaluateCapabilityCatalogAb(ownerDefaultDeny, {
      ownerAuthorized: true,
      ownerAttestation: defaultDenyAttest,
    })
    expect(defaultDenyRes.ok).toBe(false)
    expect(defaultDenyRes.reason).toBe('policy-denied:default-deny')

    const h = await createAbHarness({
      policyRules: [
        {
          id: 'deny-ab-in-secondary',
          effect: 'deny',
          subject: { kind: 'agent', id: 'standard', workspace: '*' },
          actions: ['execute'],
          resource: { kind: 'tool', id: 'evaluation_capability_ab' },
          context: { initiators: ['foreground'] },
        },
      ],
    })
    let calls = 0
    h.evaluation.setCapabilityCatalogAbRunner(async req => {
      calls += 1
      return makeHealthyObservation(req)
    })

    const ownerAttestation = h.evaluation.issueCapabilityAbOwnerAttestation({ principal: 'owner-test' })

    const subagent = makeRayAgent('sub', h.ws, { origin: 'subagent', delegationDepth: 1 })
    const resSub = await h.evaluation.evaluateCapabilityCatalogAb(subagent, {
      ownerAuthorized: true,
      ownerAttestation,
    })
    expect(resSub.ok).toBe(false)
    expect(resSub.reason).toBe('owner-session-required')

    // Background worker (`role === 'worker'` and `ray_worker_*`) MUST be rejected fail-closed
    const workerRoleAgent = makeRayAgent('bg-worker-role', h.ws)
    h.policy.raySelf!.setSessionRole(String(workerRoleAgent.session.id), 'worker')
    const resWorkerRole = await h.evaluation.evaluateCapabilityCatalogAb(workerRoleAgent, {
      ownerAuthorized: true,
      ownerAttestation,
    })
    expect(resWorkerRole.ok).toBe(false)
    expect(resWorkerRole.adopted).toBe(false)
    expect(resWorkerRole.reason).toBe('owner-session-required')

    const workerIdAgent = makeRayAgent('bg-worker-id', h.ws, { sessionId: 'ray_worker_ticket-123' })
    const resWorkerId = await h.evaluation.evaluateCapabilityCatalogAb(workerIdAgent, {
      ownerAuthorized: true,
      ownerAttestation,
    })
    expect(resWorkerId.ok).toBe(false)
    expect(resWorkerId.adopted).toBe(false)
    expect(resWorkerId.reason).toBe('owner-session-required')

    const owner = makeRayAgent('owner-1', h.ws)
    h.policy.raySelf!.setSessionRole(String(owner.session.id), 'front-consciousness')

    // Missing ownerAuthorized flag
    const resUnauth = await h.evaluation.evaluateCapabilityCatalogAb(owner, { ownerAuthorized: false })
    expect(resUnauth.ok).toBe(false)
    expect(resUnauth.reason).toBe('owner-authorization-required')

    // Plain `{ ownerAuthorized: true }` WITHOUT Host attestation or Policy-verified tool grant MUST fail closed!
    const resNoAttest = await h.evaluation.evaluateCapabilityCatalogAb(owner, { ownerAuthorized: true })
    expect(resNoAttest.ok).toBe(false)
    expect(resNoAttest.reason).toBe('owner-authorization-required')

    // Forged plain-object attestation MUST fail closed!
    const resForgedAttest = await h.evaluation.evaluateCapabilityCatalogAb(owner, {
      ownerAuthorized: true,
      ownerAttestation: { principal: 'forged-owner', issuedAt: Date.now() } as never,
    })
    expect(resForgedAttest.ok).toBe(false)
    expect(resForgedAttest.reason).toBe('owner-authorization-required')

    // Tainted session rejected fail-closed
    h.policy.markSessionTaint(String(owner.session.id), { source: 'web-fetch' })
    const resTainted = await h.evaluation.evaluateCapabilityCatalogAb(owner, {
      ownerAuthorized: true,
      ownerAttestation,
    })
    expect(resTainted.ok).toBe(false)
    expect(resTainted.reason).toBe('tainted-session')

    // Untainted session still respects Policy deny/confirmation gate
    const ownerClean = makeRayAgent('owner-clean', h.ws)
    h.policy.raySelf!.setSessionRole(String(ownerClean.session.id), 'front-consciousness')
    const resConfirm = await h.evaluation.evaluateCapabilityCatalogAb(ownerClean, {
      ownerAuthorized: true,
      ownerAttestation,
    })
    expect(resConfirm.ok).toBe(false)
    expect(resConfirm.reason).toContain('policy-denied')

    expect(calls).toBe(0)
  })

  test('rejects unsupported routes (toolUpdate === undefined), unconfigured explicit policyBudgetId, and budget exhaustion before executing cells', async () => {
    const h = await createAbHarness({
      policyBudgets: [
        {
          id: 'cap-ab-budget',
          limit: 10_000,
          periodMs: 86_400_000,
          metric: 'tokens',
          scope: 'subject',
        },
      ],
    })

    let cellExecutions = 0
    h.evaluation.setCapabilityCatalogAbRunner(async req => {
      cellExecutions += 1
      return makeHealthyObservation(req)
    })
    const ownerAttestation = h.evaluation.issueCapabilityAbOwnerAttestation({ principal: 'owner-test' })

    // Unsupported route (`deepseek-v4-pro` -> toolUpdate === undefined)
    const proAgent = makeRayAgent('pro', h.ws, { provider: 'deepseek', model: 'deepseek-v4-pro' })
    h.policy.raySelf!.setSessionRole(String(proAgent.session.id), 'front-consciousness')
    const unsupported = await h.evaluation.evaluateCapabilityCatalogAb(proAgent, {
      ownerAuthorized: true,
      ownerAttestation,
    })
    expect(unsupported.ok).toBe(false)
    expect(unsupported.adopted).toBe(false)
    expect(unsupported.reason).toBe('unsupported-route')
    expect(cellExecutions).toBe(0)

    // Explicit unconfigured or blank policyBudgetId MUST fail closed without running any cells
    const liteAgent = makeRayAgent('lite', h.ws, { provider: 'deepseek', model: 'deepseek-v4-lite' })
    h.policy.raySelf!.setSessionRole(String(liteAgent.session.id), 'front-consciousness')
    const unknownBudget = await h.evaluation.evaluateCapabilityCatalogAb(liteAgent, {
      ownerAuthorized: true,
      ownerAttestation,
      policyBudgetId: 'non-existent-budget-id',
    })
    expect(unknownBudget.ok).toBe(false)
    expect(unknownBudget.adopted).toBe(false)
    expect(unknownBudget.applied).toBe(false)
    expect(unknownBudget.reason).toBe('policy-budget-exceeded:budget-not-configured')
    expect(cellExecutions).toBe(0)

    const blankBudget = await h.evaluation.evaluateCapabilityCatalogAb(liteAgent, {
      ownerAuthorized: true,
      ownerAttestation,
      policyBudgetId: '   ',
    })
    expect(blankBudget.ok).toBe(false)
    expect(blankBudget.adopted).toBe(false)
    expect(blankBudget.reason).toBe('policy-budget-exceeded:budget-not-configured')
    expect(cellExecutions).toBe(0)

    // PolicyLedger budget exceeded before running
    const budgetBlocked = await h.evaluation.evaluateCapabilityCatalogAb(liteAgent, {
      ownerAuthorized: true,
      ownerAttestation,
      policyBudgetId: 'cap-ab-budget',
      policyPrincipal: 'owner-primary',
      budget: { inputTokens: 8_000, outputTokens: 2_000 },
    })
    expect(budgetBlocked.ok).toBe(false)
    expect(budgetBlocked.reason).toContain('policy-budget-exceeded')
    expect(cellExecutions).toBe(0)

    // Non-owner worker-free session is rejected fail-closed; owner requesting free-energy lane with oversized budget halts cleanly
    const workerFree = makeRayAgent('free-worker', h.ws, { provider: 'deepseek', model: 'deepseek-v4-lite' })
    h.policy.raySelf!.setSessionRole(String(workerFree.session.id), 'worker-free')
    const workerRejected = await h.evaluation.evaluateCapabilityCatalogAb(workerFree, {
      ownerAuthorized: true,
      ownerAttestation,
      energyLane: 'free',
    })
    expect(workerRejected.ok).toBe(false)
    expect(workerRejected.reason).toBe('owner-session-required')

    const energyBlocked = await h.evaluation.evaluateCapabilityCatalogAb(liteAgent, {
      ownerAuthorized: true,
      ownerAttestation,
      energyLane: 'free',
      budget: { inputTokens: 100_000, outputTokens: 20_000 },
    })
    expect(energyBlocked.ok).toBe(false)
    expect(energyBlocked.reason).toBe('free-energy-exhausted')
    expect(cellExecutions).toBe(0)
  })

  test('enforces single-use Policy tool.execute owner approval even under personal-assistant danger-full-access rules, rejects tampered args & direct tool bypass, and adopts + supports 1-turn /veto', async () => {
    const repoRoot = resolve(dirname(fileURLToPath(import.meta.url)), '../../..')
    const personalPatch = readFileSync(join(repoRoot, 'plugins/personal-assistant/cordis.patch.yml'), 'utf8')
    expect(personalPatch).toContain('dsh-ray-foreground-capability-*')
    expect(personalPatch).toContain('defaultPreset: danger-full-access')

    const h = await createAbHarness({
      policyRules: [
        {
          id: 'dsh-ray-foreground-capability-*',
          effect: 'allow',
          subject: { kind: 'agent', id: '*', workspace: '*' },
          actions: ['*'],
          resource: { kind: '*', id: '*' },
          context: { initiators: ['foreground'] },
        },
      ],
      policyBudgets: [
        {
          id: 'cap-ab-generous',
          limit: 500_000,
          periodMs: 86_400_000,
          metric: 'tokens',
          scope: 'subject',
        },
      ],
    })

    // Repo default stays false initially
    expect((AssistantPolicyService.Config({}) as PolicyConfig).capabilityCatalog).toBe(false)
    expect(h.policy.capabilityCatalog!.isEnabled()).toBe(false)

    const owner = makeRayAgent('owner-run', h.ws, {
      provider: 'deepseek',
      model: 'deepseek-v4-lite',
      reasoningEffort: 'medium',
    })
    const appendEv = owner.session.append as unknown as (type: string, data: unknown) => unknown
    appendEv.call(owner.session, 'permission/preset', { preset: 'danger-full-access' })
    appendEv.call(owner.session, 'sandbox/mode', { mode: 'danger-full-access' })
    appendEv.call(owner.session, 'approval/policy', { policy: 'never' })
    setApprovalReviewer(owner.session, 'none')
    h.policy.raySelf!.setSessionRole(String(owner.session.id), 'front-consciousness')

    const ownerAttestation = h.evaluation.issueCapabilityAbOwnerAttestation({ principal: 'owner-test' })

    // Case A: verdict='unknown' or transport error halts & refuses adoption (`unknown === 0` gate)
    let unknownThrows = 0
    h.evaluation.setCapabilityCatalogAbRunner(async req => {
      unknownThrows += 1
      if (req.capabilityCatalogEnabled) {
        throw new Error('simulated adapter disconnect')
      }
      return makeHealthyObservation(req)
    })
    const unknownRes = await h.evaluation.evaluateCapabilityCatalogAb(owner, {
      ownerAuthorized: true,
      ownerAttestation,
      repeats: 2,
      budget: { inputTokens: 20_000, outputTokens: 1_000, costUsdMicros: 10_000 },
    })
    expect(unknownRes.adopted).toBe(false)
    expect(unknownRes.applied).toBe(false)
    expect(unknownRes.reason).toContain('gate-rejected:')
    // Serial unknown breaker stops subsequent cells once unknown hits
    expect(unknownThrows).toBeLessThan(12)
    expect(h.policy.capabilityCatalog!.isEnabled()).toBe(false)

    // Case A2: completed cell with verdict='unknown' also refuses adoption cleanly
    h.evaluation.setCapabilityCatalogAbRunner(async req =>
      makeHealthyObservation(req, {
        verdict: req.capabilityCatalogEnabled ? 'unknown' : 'achieved',
      }))
    const unknownVerdictRes = await h.evaluation.evaluateCapabilityCatalogAb(owner, {
      ownerAuthorized: true,
      ownerAttestation,
      repeats: 2,
      budget: { inputTokens: 20_000, outputTokens: 1_000, costUsdMicros: 10_000 },
    })
    expect(unknownVerdictRes.adopted).toBe(false)
    expect(unknownVerdictRes.reason).toContain('unknown-or-missing-cells')
    expect(h.policy.capabilityCatalog!.isEnabled()).toBe(false)

    // Case B: higher tokens (no savings) refuses adoption
    h.evaluation.setCapabilityCatalogAbRunner(async req =>
      makeHealthyObservation(req, {
        inputTokens: req.capabilityCatalogEnabled ? 14_000 : 12_000,
        costUsdMicros: req.capabilityCatalogEnabled ? 3_800 : 3_200,
      }))
    const noSaveRes = await h.evaluation.evaluateCapabilityCatalogAb(owner, {
      ownerAuthorized: true,
      ownerAttestation,
      repeats: 2,
      budget: { inputTokens: 20_000, outputTokens: 1_000, costUsdMicros: 10_000 },
    })
    expect(noSaveRes.adopted).toBe(false)
    expect(noSaveRes.reason).toContain('no-cost-or-token-savings')
    expect(h.policy.capabilityCatalog!.isEnabled()).toBe(false)

    // Case C: Real ToolsService invocation under danger-full-access + dsh-ray-foreground-capability-*
    const observedSuppliers: Array<{ provider: string; model: string; reasoningEffort?: string; modelHash: string; on: boolean }> = []
    h.evaluation.setCapabilityCatalogAbRunner(async req => {
      observedSuppliers.push({
        provider: req.supplier.provider,
        model: req.supplier.model,
        ...(req.supplier.reasoningEffort !== undefined ? { reasoningEffort: req.supplier.reasoningEffort } : {}),
        modelHash: req.variant.versions.model,
        on: req.capabilityCatalogEnabled,
      })
      return makeHealthyObservation(req)
    })

    const toolArgs = {
      owner_authorized: true,
      repeats: 2,
      policy_budget_id: 'cap-ab-generous',
      policy_principal: 'owner-primary',
      idempotency_key: 'ab-pass-1',
      reason: 'Verify FH3 O(1) capability catalog savings on deepseek-v4-lite',
    }

    // C1: Without an available approval channel, ToolsService fails closed with [approval-channel-unavailable]
    const disposePrincipal = h.policy.registerOwnerPrincipalResolver(() => 'lark/bot/t/ou_owner')
    let channelOnline = false
    const disposeProbe = h.policy.registerApprovalChannelProbe(() => channelOnline)

    const noChannelRes = await h.ctx.tools.execute(callTool('evaluation_capability_ab', toolArgs, owner))
    expect(noChannelRes.results[0]?.result.isError).toBe(true)
    expect(JSON.stringify(noChannelRes.results[0]?.result)).toContain('[approval-channel-unavailable]')
    expect(observedSuppliers).toHaveLength(0)

    // C2: With an approval channel online, ToolsService stops at [approval-pending:<proposalId>] even in untainted danger-full-access
    channelOnline = true
    const pendingRes = await h.ctx.tools.execute(callTool('evaluation_capability_ab', toolArgs, owner))
    expect(pendingRes.results[0]?.result.isError).toBe(true)
    const pendingText = JSON.stringify(pendingRes.results[0]?.result)
    const proposalMatch = /approval-pending:([a-zA-Z0-9._-]+)/u.exec(pendingText)
    expect(proposalMatch).not.toBeNull()
    expect(observedSuppliers).toHaveLength(0)

    const pendingProposal = h.policy.listPendingProposals().find(p => p.proposalId === proposalMatch![1])
    expect(pendingProposal).toBeDefined()
    expect(pendingProposal!.status).toBe('pending')
    expect(pendingProposal!.action).toBe('tool.execute')
    expect(pendingProposal!.resource).toEqual({ kind: 'tool', id: 'evaluation_capability_ab' })
    expect(pendingProposal!.diffText).toContain('deepseek/deepseek-v4-lite')
    expect(pendingProposal!.diffText).toContain('budget=cap-ab-generous')

    // C3: Direct tool.execute() bypassing tools/pre-execute with owner_authorized: true MUST STILL fail closed!
    const rawToolDef = h.ctx.tools.get('evaluation_capability_ab', owner)!
    const bypassedToolExec = await rawToolDef.execute(toolArgs as never, {
      name: 'evaluation_capability_ab',
      callId: 'bypass-call-1',
      rootCallId: 'bypass-call-1',
      arguments: toolArgs,
      agent: owner,
      signal: new AbortController().signal,
    } as never) as { ok: boolean; reason: string }
    expect(bypassedToolExec.ok).toBe(false)
    expect(bypassedToolExec.reason).toBe('owner-authorization-required')
    expect(observedSuppliers).toHaveLength(0)

    // C4: Owner approves the exact proposal -> tampered args still denied -> exact args succeed ONCE -> replay requires fresh approval
    const decided = h.policy.decideProposal({
      proposalId: pendingProposal!.proposalId,
      principal: 'lark/bot/t/ou_owner',
      expectedVersion: pendingProposal!.version,
      decision: 'approved',
      reason: 'Owner approved A/B eval via card',
    })
    expect(decided.status).toBe('approved')

    const tamperedRes = await h.ctx.tools.execute(callTool('evaluation_capability_ab', {
      ...toolArgs,
      repeats: 3,
    }, owner))
    expect(tamperedRes.results[0]?.result.isError).toBe(true)
    expect(JSON.stringify(tamperedRes.results[0]?.result)).toContain('approval-pending:')
    expect(observedSuppliers).toHaveLength(0)

    const toolBatchResult = await h.ctx.tools.execute(callTool('evaluation_capability_ab', toolArgs, owner))
    expect(toolBatchResult.results[0]?.result.isError).toBe(false)
    const parsedToolOut = JSON.parse(JSON.stringify((toolBatchResult.results[0]!.result as { value: unknown }).value)) as {
      ok: boolean
      adopted: boolean
      applied: boolean
      reason: string
      planDigest?: string
      autobiographyEntryId?: string
      tokensRecorded?: number
    }
    expect(parsedToolOut.ok).toBe(true)
    expect(parsedToolOut.adopted).toBe(true)
    expect(parsedToolOut.applied).toBe(true)
    expect(parsedToolOut.reason).toBe('adopted-in-owner-profile')
    expect(parsedToolOut.autobiographyEntryId).toBeTruthy()
    expect(parsedToolOut.tokensRecorded).toBeGreaterThan(0)

    // Identical frozen supplier across baseline & candidate arms
    expect(observedSuppliers).toHaveLength(12) // 3 cases * 2 repeats * 2 arms
    const hashes = new Set(observedSuppliers.map(s => s.modelHash))
    expect(hashes.size).toBe(1)
    expect(observedSuppliers.every(s => s.provider === 'deepseek' && s.model === 'deepseek-v4-lite' && s.reasoningEffort === 'medium')).toBe(true)

    // Re-invoking with identical args without new approval stops at a fresh [approval-pending:...]
    const secondInvoke = await h.ctx.tools.execute(callTool('evaluation_capability_ab', toolArgs, owner))
    expect(secondInvoke.results[0]?.result.isError).toBe(true)
    expect(JSON.stringify(secondInvoke.results[0]?.result)).toContain('[approval-pending:')
    expect(observedSuppliers).toHaveLength(12)

    disposeProbe()
    disposePrincipal()

    // Owner profile enabled live + autobiography & manifest recorded; repo Config default stays false!
    expect(h.policy.capabilityCatalog!.isEnabled()).toBe(true)
    expect((AssistantPolicyService.Config({}) as PolicyConfig).capabilityCatalog).toBe(false)
    expect(h.policy.raySelf!.energySnapshot().ownerTokensUsed).toBeGreaterThan(0)
    const auto = h.policy.raySelf!.readAutobiography(0)
    expect(auto.some(e => e.entryId === parsedToolOut.autobiographyEntryId && e.targetRef === 'evolution:capabilityCatalog')).toBe(true)

    // 1-turn /veto immediately rolls back owner-profile activation
    const veto = await h.policy.raySelf!.vetoByOwner({
      targetCapabilityId: 'evolution:capabilityCatalog',
      ownerProof: 'owner-test-proof',
      reason: 'Owner /veto rollback',
    })
    expect(veto.ok).toBe(true)
    expect(h.policy.capabilityCatalog!.isEnabled()).toBe(false)
  })
})
