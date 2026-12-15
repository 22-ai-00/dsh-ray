import { Context } from '@deepseek-ai/cordis'
import { createInboxStub, MemorySessionDataService } from '@deepseek-ai/dsh-agent-loop-testkit'
import type { Agent } from '@deepseek-ai/dsh-agent'
import { SessionId, SessionLogOffset, SESSION_FORMAT_VERSION } from '@deepseek-ai/dsh-session'
import { SessionProjectionRegistry } from '@deepseek-ai/dsh-session-projection'
import { Session } from '@deepseek-ai/dsh-session-store'
import SystemPrompt, { renderContextSections, renderPrompt } from '@deepseek-ai/dsh-system-prompt'
import {
  AssistantEvaluationService,
  TRUSTED_EVALUATION_PRODUCER_PROTOCOL,
  type StoredOutcome,
  type TrustedAutomationEvaluationClaims,
  type TrustedAutomationEvaluationRegistration,
} from '@dsh-ray/assistant-evaluation'
import { AssistantPolicyService, setApprovalReviewer } from '@dsh-ray/assistant-policy'
import { agentEvents } from '@deepseek-ai/dsh-agent'
import { mkdtemp, rm } from 'node:fs/promises'
import { tmpdir } from 'node:os'
import { join } from 'node:path'
import { DatabaseSync } from 'node:sqlite'
import { afterEach, describe, expect, test } from 'vitest'
import {
  AssistantEvolutionError,
  AssistantEvolutionService,
  canonicalEvolutionHostScope,
  SUPERVISED_GROWTH_ANALYST_AUTOMATION_ID,
} from '../src/service.ts'

const temporaryRoots: string[] = []
const cleanupContexts: Context[] = []

afterEach(async () => {
  while (cleanupContexts.length > 0) {
    const ctx = cleanupContexts.pop()!
    try { await ctx.fiber.dispose() } catch { /* ignore */ }
  }
  await Promise.all(temporaryRoots.splice(0).map(root => rm(root, { recursive: true, force: true })))
})

class FakeAutomationQualityResolver {
  private readonly receipts = new Map<string, Readonly<Record<string, unknown>>>()
  private readonly evaluationGeneration = `evo-m31-automations:${crypto.randomUUID()}`
  private evaluationRegistration: Readonly<TrustedAutomationEvaluationRegistration> | undefined

  constructor(ctx: Context) { ctx.provide('assistantAutomations' as never, this as never) }
  trustedEvaluationProducerGeneration(): string { return this.evaluationGeneration }
  registerTrustedAutomationEvaluationSink(registration: Readonly<TrustedAutomationEvaluationRegistration>): () => void {
    if (registration.protocol !== TRUSTED_EVALUATION_PRODUCER_PROTOCOL || this.evaluationRegistration !== undefined) {
      throw new Error('invalid registration')
    }
    this.evaluationRegistration = registration
    return () => { if (this.evaluationRegistration === registration) this.evaluationRegistration = undefined }
  }
  appendTrustedEvaluation(claims: TrustedAutomationEvaluationClaims): StoredOutcome {
    const registration = this.evaluationRegistration
    if (registration === undefined) throw new Error('automations registration missing')
    const capabilityReceipt = registration.issueCapability(claims)
    return registration.append({
      capabilityReceipt,
      automationId: claims.automationId,
      runId: claims.runId,
      idempotencyKey: claims.idempotencyKey,
    })
  }
  register(input: { automationId: string; runId: string; workspace: string; preset: string; situation: string; occurredAt: number; status: 'succeeded' | 'failed'; sessionId?: string; ruleId?: string; guidanceVersion?: number }) {
    this.receipts.set(input.runId, Object.freeze({
      schemaVersion: 1,
      source: 'assistant-automations',
      executionKind: 'agent',
      automationId: input.automationId,
      runId: input.runId,
      definitionHash: `definition:${input.automationId}`,
      status: input.status,
      scope: Object.freeze({ workspace: input.workspace, preset: input.preset }),
      situation: input.situation,
      occurredAt: input.occurredAt,
      ...(input.sessionId === undefined ? {} : { sessionId: input.sessionId }),
      ...(input.ruleId === undefined ? {} : { ruleId: input.ruleId }),
      ...(input.guidanceVersion === undefined ? {} : { guidanceVersion: input.guidanceVersion }),
      evidenceRef: Object.freeze({ kind: 'automation-run', ref: input.runId }),
      proofDigest: `proof:${input.runId}`,
    }))
  }
  resolveQualityEvidence(input: { automationId: string; runId: string }) {
    return this.receipts.get(input.runId)
  }
  validateQualityEvidence(receipt: { runId: string }) {
    return this.receipts.get(receipt.runId) === receipt
  }
}

function makeAgent(workspace: string, preset = 'primary'): Agent {
  const id = SessionId(`evo-m31-agent-${crypto.randomUUID()}`)
  const session = Session.fromData(
    new MemorySessionDataService(new Context()).replayDecodedLog({
      header: {
        version: SESSION_FORMAT_VERSION,
        id,
        createdAt: 1,
        cwd: workspace,
        agentPreset: preset,
        isSeeded: false,
      },
      events: [],
      inheritedEventCount: SessionLogOffset(0),
      eventState: 'detached',
    }),
    { mode: 'create' },
  )
  return {
    id,
    options: { provider: 'mock', model: 'ray-fast' },
    session,
    inbox: createInboxStub(),
    ctx: new Context(),
    status: 'idle',
    model: { current: () => ({ provider: 'mock', model: 'ray-fast' }), select: () => {} },
    cancel() {},
    whenIdle: async () => {},
    runMaintenance: task => task(new AbortController().signal),
    send() {},
    followup() {},
    steer() {},
    inject() {},
  }
}

async function seedObjectiveFailures(
  evaluation: AssistantEvaluationService,
  evolution: AssistantEvolutionService,
  resolver: FakeAutomationQualityResolver,
  workspace: string,
  situation: string,
  count: number,
) {
  const evoScope = canonicalEvolutionHostScope({ workspace, preset: 'primary' })
  const automationId = situation.slice('automation:'.length)
  for (let i = 0; i < count; i += 1) {
    const occurredAt = 2_000 + i
    const runId = `run:${situation}:${i}`
    resolver.register({ automationId, runId, workspace, preset: 'primary', situation, occurredAt, status: 'failed' })
    const out = resolver.appendTrustedEvaluation({
      scope: { workspace, preset: 'primary' },
      automationId,
      situation,
      runId,
      executionMode: 'production',
      executionStatus: 'failed',
      objectiveStatus: 'not-achieved',
      deliveryStatus: 'not-required',
      metrics: {},
      occurredAt,
      idempotencyKey: `idem:${situation}:${i}`,
      evaluatorVersion: 'terminal-v1',
    })
    await evaluation.reconcileProjections()
    await evaluation.whenProjectionIdle()
    evolution.projectEvaluationOutcome({ scope: evoScope, evaluationId: out.id })
  }
}

describe('M3.1: Ray Home autonomous behavioral evolution & 1-turn /veto', () => {
  test('propose() adopts autonomously outside Body Kernel, registers systemPrompt.context, logs evolution-adopted, and retires across restart on /veto', async () => {
    const root = await mkdtemp(join(tmpdir(), 'ray-evo-m31-'))
    temporaryRoots.push(root)
    const rayHome = join(root, 'ray-home')
    const workspace = join(root, 'workspace')

    const ctx1 = new Context()
    cleanupContexts.push(ctx1)
    await ctx1.plugin(MemorySessionDataService)
    await ctx1.plugin(SessionProjectionRegistry)
    await ctx1.plugin(SystemPrompt)
    const policy1 = new AssistantPolicyService(ctx1, {
      databasePath: join(root, 'policy.sqlite'),
      rayHome,
      proposalMaintenanceIntervalMs: 0,
      rules: [{
        id: 'allow-evo-all',
        effect: 'allow',
        subject: { kind: 'agent', id: 'primary', workspace },
        actions: ['*'],
        resource: { kind: 'evolution', id: '*' },
        context: { initiators: ['foreground'] },
      }],
    })
    await policy1.raySelf!.whenReady()
    const resolver1 = new FakeAutomationQualityResolver(ctx1)
    const eval1 = new AssistantEvaluationService(ctx1, { databasePath: join(root, 'evaluation.sqlite') })
    const evo1 = new AssistantEvolutionService(ctx1, {
      databasePath: join(root, 'evolution.sqlite'),
      minSample: 3,
      evaluationWindow: 10,
      reconcileIntervalMs: 0,
    })

    const agent = makeAgent(workspace)
    const situation = 'automation:verify-output'
    await seedObjectiveFailures(eval1, evo1, resolver1, workspace, situation, 3)

    const guidance = 'Always run final output verification before responding.'
    const proposed = evo1.propose(agent, {
      mutation: { op: 'adopt', input: { situation, guidance } },
    })
    expect(proposed.status).toBe('approved')
    expect(proposed.rule?.status).toBe('active')
    expect(proposed.rule?.guidance).toBe(guidance)

    const autoEntries = policy1.raySelf!.readAutobiography(20)
    const evoEntry = autoEntries.find(e => e.kind === 'evolution-adopted' && e.targetRef === `evolution:${proposed.rule!.id}`)
    expect(evoEntry).toBeDefined()

    // Live systemPrompt.assemble includes guidance
    const assembledBefore = await ctx1.systemPrompt.assemble({
      scope: agent as never,
      agent: agent as never,
      modelSelection: { provider: 'mock', model: 'ray-fast' },
    } as never)
    const beforeText = [
      renderPrompt(assembledBefore),
      ...renderContextSections(assembledBefore).map(s => s.text),
    ].join('\n')
    expect(beforeText).toContain(guidance)

    // Restart process/Context so in-memory veto map is cleared; veto must resolve via readAutobiography(0)
    await ctx1.fiber.dispose()
    cleanupContexts.pop()

    const ctx2 = new Context()
    cleanupContexts.push(ctx2)
    await ctx2.plugin(MemorySessionDataService)
    await ctx2.plugin(SessionProjectionRegistry)
    await ctx2.plugin(SystemPrompt)
    const policy2 = new AssistantPolicyService(ctx2, {
      databasePath: join(root, 'policy.sqlite'),
      rayHome,
      proposalMaintenanceIntervalMs: 0,
      rules: [{
        id: 'allow-evo-all',
        effect: 'allow',
        subject: { kind: 'agent', id: 'primary', workspace },
        actions: ['*'],
        resource: { kind: 'evolution', id: '*' },
        context: { initiators: ['foreground'] },
      }],
    })
    await policy2.raySelf!.whenReady()
    new FakeAutomationQualityResolver(ctx2)
    new AssistantEvaluationService(ctx2, { databasePath: join(root, 'evaluation.sqlite') })
    const evo2 = new AssistantEvolutionService(ctx2, {
      databasePath: join(root, 'evolution.sqlite'),
      minSample: 3,
      evaluationWindow: 10,
      reconcileIntervalMs: 0,
    })

    const vetoed = await policy2.raySelf!.vetoByOwner({
      targetEntryId: evoEntry!.entryId,
      ownerProof: 'owner:m31:evo-restart',
      reason: 'Withdraw evolved guidance after restart',
    })
    expect(vetoed.ok).toBe(true)
    expect(evo2.listRules(agent, 'active')).toHaveLength(0)

    const repeatCapVeto = await policy2.raySelf!.vetoByOwner({
      targetCapabilityId: evoEntry!.targetRef!,
      ownerProof: 'owner:m31:evo-repeat',
      reason: 'Repeat veto on already-retired evolution rule must return ok=false',
    })
    expect(repeatCapVeto.ok).toBe(false)

    const assembledAfter = await ctx2.systemPrompt.assemble({
      scope: agent as never,
      agent: agent as never,
      modelSelection: { provider: 'mock', model: 'ray-fast' },
    } as never)
    const afterText = [
      renderPrompt(assembledAfter),
      ...renderContextSections(assembledAfter).map(s => s.text),
    ].join('\n')
    expect(afterText).not.toContain(guidance)
  })

  test('vetoByOwner normalizes rule:/evolution: prefixes and skips op:retire entries on bare /veto', async () => {
    const root = await mkdtemp(join(tmpdir(), 'ray-evo-m31-alias-retire-'))
    temporaryRoots.push(root)
    const rayHome = join(root, 'ray-home')
    const workspace = join(root, 'workspace')

    const ctx = new Context()
    cleanupContexts.push(ctx)
    await ctx.plugin(MemorySessionDataService)
    await ctx.plugin(SessionProjectionRegistry)
    await ctx.plugin(SystemPrompt)
    const policy = new AssistantPolicyService(ctx, {
      databasePath: join(root, 'policy.sqlite'),
      rayHome,
      proposalMaintenanceIntervalMs: 0,
      rules: [{
        id: 'allow-evo-all',
        effect: 'allow',
        subject: { kind: 'agent', id: 'primary', workspace },
        actions: ['*'],
        resource: { kind: 'evolution', id: '*' },
        context: { initiators: ['foreground'] },
      }],
    })
    const raySelf = policy.raySelf!
    await raySelf.whenReady()
    const resolver = new FakeAutomationQualityResolver(ctx)
    const evalSvc = new AssistantEvaluationService(ctx, { databasePath: join(root, 'evaluation.sqlite') })
    const evoSvc = new AssistantEvolutionService(ctx, {
      databasePath: join(root, 'evolution.sqlite'),
      minSample: 3,
      evaluationWindow: 10,
      reconcileIntervalMs: 0,
    })

    const initialName = raySelf.snapshot().selfModel.name
    raySelf.evolveSelfModel({ name: 'RayBeforeEvo', reason: 'Seed prior self-model update' })

    // Case 1: adopt -> /veto rule:<id> -> /veto evolution:<id> (ok: false) -> bare /veto reverts evolveSelfModel
    const agent = makeAgent(workspace)
    const sit1 = 'automation:alias-veto'
    await seedObjectiveFailures(evalSvc, evoSvc, resolver, workspace, sit1, 3)
    const adopted1 = evoSvc.propose(agent, {
      mutation: { op: 'adopt', input: { situation: sit1, guidance: 'Always summarize alias checks.' } },
    })
    expect(adopted1.status).toBe('approved')
    const rule1Id = adopted1.rule!.id

    const ruleVeto = await raySelf.vetoByOwner({
      targetCapabilityId: `rule:${rule1Id}`,
      ownerProof: 'owner:m31:rule-prefix',
      reason: 'Veto via rule: prefix',
    })
    expect(ruleVeto.ok).toBe(true)
    expect(evoSvc.listRules(agent, 'active')).toHaveLength(0)
    const evo1Entry = raySelf.readAutobiography(50).find(
      e => e.kind === 'evolution-adopted' && e.targetRef === `evolution:${rule1Id}`,
    )
    expect(evo1Entry?.vetoed).toBe(true)

    const repeatEvoVeto = await raySelf.vetoByOwner({
      targetCapabilityId: `evolution:${rule1Id}`,
      ownerProof: 'owner:m31:evo-prefix-repeat',
      reason: 'Repeat veto via evolution: prefix must return ok=false',
    })
    expect(repeatEvoVeto.ok).toBe(false)

    const bareAfterRuleVeto = await raySelf.vetoByOwner({
      ownerProof: 'owner:m31:bare-after-rule-veto',
      reason: 'Bare veto skips vetoed rule and reverts earlier self-model change',
    })
    expect(bareAfterRuleVeto.ok).toBe(true)
    expect(bareAfterRuleVeto.selfModel.name).toBe(initialName)

    // Case 2: seed another self-model update, then adopt -> op: 'retire' -> /veto evolution:<id> (false) -> /veto rule:<id> (false) -> bare /veto
    raySelf.evolveSelfModel({ name: 'RayBeforeRetire', reason: 'Seed second self-model update' })
    const sit2 = 'automation:retire-veto'
    await seedObjectiveFailures(evalSvc, evoSvc, resolver, workspace, sit2, 3)
    const adopted2 = evoSvc.propose(agent, {
      mutation: { op: 'adopt', input: { situation: sit2, guidance: 'Verify retirement handling.' } },
    })
    expect(adopted2.status).toBe('approved')
    const rule2 = adopted2.rule!

    const evoScope = canonicalEvolutionHostScope({ workspace, preset: 'primary' })
    for (let i = 0; i < 3; i += 1) {
      const runAgent = makeAgent(workspace)
      await agentEvents(ctx, runAgent).serial('agent/created', { source: 'startup' })
      const exposure = await evoSvc.captureAutomationExposure({
        workspace,
        agentPreset: 'primary',
        automationId: 'retire-veto',
        sessionId: String(runAgent.session.id),
      })
      const occurredAt = Date.now() + 10_000 + i
      const runId = `run:${sit2}:retire:${i}`
      resolver.register({
        automationId: 'retire-veto',
        runId,
        workspace,
        preset: 'primary',
        situation: sit2,
        occurredAt,
        status: 'failed',
        sessionId: String(runAgent.session.id),
        ruleId: exposure!.ruleId,
        guidanceVersion: exposure!.guidanceVersion,
      })
      const out = resolver.appendTrustedEvaluation({
        scope: { workspace, preset: 'primary' },
        automationId: 'retire-veto',
        situation: sit2,
        runId,
        executionMode: 'production',
        executionStatus: 'failed',
        objectiveStatus: 'not-achieved',
        deliveryStatus: 'not-required',
        metrics: {},
        occurredAt,
        idempotencyKey: `idem:${sit2}:retire:${i}`,
        evaluatorVersion: 'terminal-v1',
      })
      await evalSvc.reconcileProjections()
      await evalSvc.whenProjectionIdle()
      evoSvc.projectEvaluationOutcome({ scope: evoScope, evaluationId: out.id })
    }

    const retired = evoSvc.propose(agent, {
      mutation: {
        op: 'retire',
        ruleId: rule2.id,
        expectedVersion: rule2.version,
        reason: 'Rule did not improve reliability',
      },
    })
    expect(retired.status).toBe('approved')
    expect(retired.rule?.status).toBe('retired')

    const vetoRetiredEvo = await raySelf.vetoByOwner({
      targetCapabilityId: `evolution:${rule2.id}`,
      ownerProof: 'owner:m31:veto-retired-evo',
      reason: 'Veto already-retired rule via evolution:',
    })
    expect(vetoRetiredEvo.ok).toBe(false)

    const vetoRetiredRule = await raySelf.vetoByOwner({
      targetCapabilityId: `rule:${rule2.id}`,
      ownerProof: 'owner:m31:veto-retired-rule',
      reason: 'Veto already-retired rule via rule:',
    })
    expect(vetoRetiredRule.ok).toBe(false)

    const bareAfterRetire = await raySelf.vetoByOwner({
      ownerProof: 'owner:m31:bare-after-retire',
      reason: 'Bare veto must skip retired rule entries and revert RayBeforeRetire',
    })
    expect(bareAfterRetire.ok).toBe(true)
    expect(bareAfterRetire.selfModel.name).toBe(initialName)
  })

  test('M3.3b: headless reviewSupervisedGrowthAdoption + proposeSupervisedGrowthAdoption succeeds with RaySelf fallback, logs evolution-adopted, supports 1-turn /veto, and enforces emergencyStop / opt-out / missing-binding', async () => {
    const root = await mkdtemp(join(tmpdir(), 'ray-evo-m33b-analyst-'))
    temporaryRoots.push(root)
    const rayHome = join(root, 'ray-home')
    const workspace = join(root, 'workspace')

    const ctx = new Context()
    cleanupContexts.push(ctx)
    await ctx.plugin(MemorySessionDataService)
    await ctx.plugin(SessionProjectionRegistry)
    await ctx.plugin(SystemPrompt)
    const policy = new AssistantPolicyService(ctx, {
      databasePath: join(root, 'policy.sqlite'),
      rayHome,
      proposalMaintenanceIntervalMs: 0,
      rules: [
        {
          id: 'analyst-inspect',
          effect: 'allow',
          subject: { kind: 'agent', id: 'primary', workspace },
          actions: ['inspect'],
          resource: { kind: 'evolution', id: 'analyst-adoption' },
          context: { initiators: ['background'] },
        },
        {
          id: 'analyst-propose',
          effect: 'allow',
          subject: { kind: 'agent', id: 'primary', workspace },
          actions: ['propose'],
          resource: { kind: 'evolution', id: 'proposals' },
          context: { initiators: ['background'] },
        },
        {
          id: 'fg-rules',
          effect: 'allow',
          subject: { kind: 'agent', id: 'primary', workspace },
          actions: ['inspect'],
          resource: { kind: 'evolution', id: 'rules' },
          context: { initiators: ['foreground'] },
        },
      ],
    })
    const raySelf = policy.raySelf!
    await raySelf.whenReady()
    const resolver = new FakeAutomationQualityResolver(ctx)
    const evalSvc = new AssistantEvaluationService(ctx, { databasePath: join(root, 'evaluation.sqlite') })
    const evoSvc = new AssistantEvolutionService(ctx, {
      databasePath: join(root, 'evolution.sqlite'),
      minSample: 3,
      evaluationWindow: 10,
      reconcileIntervalMs: 0,
    })

    const agent = makeAgent(workspace)
    setApprovalReviewer(agent.session, 'none')
    agent.session.append('approval/policy', { policy: 'never' })
    agent.ctx.provide('assistantAutomationExecution' as never, Object.freeze({
      mode: 'production',
      automationId: SUPERVISED_GROWTH_ANALYST_AUTOMATION_ID,
      occurrenceId: 'occ-m33b-1',
    }) as never)

    const situation = 'automation:analyst-headless'
    await seedObjectiveFailures(evalSvc, evoSvc, resolver, workspace, situation, 3)

    // 1. Headless (no Delivery): review + propose adopt autonomously and record evolution-adopted
    const unbindBg = policy.bindInitiator(agent, 'background')
    let adoptedRuleId = ''
    try {
      const review = evoSvc.reviewSupervisedGrowthAdoption(agent)
      expect(review.contractVersion).toBe('supervised-growth-analyst/v1')
      expect(review.candidate).toBeDefined()

      const guidance = 'Always run clean verification before closing analyst tasks.'
      const proposed = evoSvc.proposeSupervisedGrowthAdoption(agent, {
        reviewToken: review.candidate!.reviewToken,
        guidance,
      })
      expect(proposed.status).toBe('approved')
      const db1 = new DatabaseSync(join(root, 'evolution.sqlite'))
      try {
        expect(db1.prepare('SELECT principal FROM evolution_proposals WHERE id = ?').get(proposed.proposalId)).toEqual({ principal: 'ray-self' })
      } finally { db1.close() }
      expect(proposed.rule?.status).toBe('active')
      expect(proposed.rule?.guidance).toBe(guidance)
      adoptedRuleId = proposed.rule!.id

      const autoEntry = raySelf.readAutobiography(20).find(
        e => e.kind === 'evolution-adopted' && e.targetRef === `evolution:${adoptedRuleId}`,
      )
      expect(autoEntry).toBeDefined()

      // Emergency stop blocks reviewSupervisedGrowthAdoption, proposeSupervisedGrowthAdoption, and propose
      policy.setEmergencyStop({ enabled: true, actor: 'owner:test', reason: 'halt analyst' })
      expect(() => evoSvc.reviewSupervisedGrowthAdoption(agent)).toThrow(/policy denied evolution inspect/)
      expect(() => evoSvc.proposeSupervisedGrowthAdoption(agent, {
        reviewToken: review.candidate!.reviewToken,
        guidance,
      })).toThrow(/policy denied evolution propose/)
      policy.setEmergencyStop({ enabled: false, actor: 'owner:test', reason: 'resume analyst' })
    } finally {
      unbindBg()
    }

    // Emergency stop also blocks propose()
    policy.setEmergencyStop({ enabled: true, actor: 'owner:test', reason: 'halt propose' })
    expect(() => evoSvc.propose(agent, {
      mutation: { op: 'adopt', input: { situation, guidance: 'blocked' } },
    })).toThrow(/policy denied evolution propose/)
    policy.setEmergencyStop({ enabled: false, actor: 'owner:test', reason: 'resume propose' })

    // 1-turn /veto retires the analyst-adopted rule
    const vetoed = await raySelf.vetoByOwner({
      targetCapabilityId: `evolution:${adoptedRuleId}`,
      ownerProof: 'owner:m33b:analyst-veto',
      reason: 'Veto analyst-adopted rule',
    })
    expect(vetoed.ok).toBe(true)
    expect(evoSvc.listRules(agent, 'active')).toHaveLength(0)

    // 2. Unpaired Delivery (missing-binding) with RaySelf active falls back to 'ray-self'
    const unboundCtx = new Context()
    cleanupContexts.push(unboundCtx)
    const unboundPolicy = new AssistantPolicyService(unboundCtx, {
      databasePath: join(root, 'policy-unbound.sqlite'),
      rayHome,
      proposalMaintenanceIntervalMs: 0,
      rules: [
        {
          id: 'analyst-inspect-2',
          effect: 'allow',
          subject: { kind: 'agent', id: 'primary', workspace },
          actions: ['inspect'],
          resource: { kind: 'evolution', id: 'analyst-adoption' },
          context: { initiators: ['background'] },
        },
        {
          id: 'analyst-propose-2',
          effect: 'allow',
          subject: { kind: 'agent', id: 'primary', workspace },
          actions: ['propose'],
          resource: { kind: 'evolution', id: 'proposals' },
          context: { initiators: ['background'] },
        },
      ],
    })
    await unboundPolicy.raySelf!.whenReady()
    unboundCtx.provide('assistantDelivery' as never, {
      prepareAgentApproval: () => {
        const err = new Error('no active owner binding') as Error & { code?: string }
        err.code = 'missing-binding'
        throw err
      },
    } as never)
    const unboundResolver = new FakeAutomationQualityResolver(unboundCtx)
    const unboundEval = new AssistantEvaluationService(unboundCtx, { databasePath: join(root, 'eval-unbound.sqlite') })
    const unboundEvo = new AssistantEvolutionService(unboundCtx, {
      databasePath: join(root, 'evo-unbound.sqlite'),
      minSample: 3,
      evaluationWindow: 10,
      reconcileIntervalMs: 0,
    })
    const sitUnbound = 'automation:analyst-unbound'
    await seedObjectiveFailures(unboundEval, unboundEvo, unboundResolver, workspace, sitUnbound, 3)
    const unboundAgent = makeAgent(workspace)
    setApprovalReviewer(unboundAgent.session, 'none')
    unboundAgent.session.append('approval/policy', { policy: 'never' })
    unboundAgent.ctx.provide('assistantAutomationExecution' as never, Object.freeze({
      mode: 'production',
      automationId: SUPERVISED_GROWTH_ANALYST_AUTOMATION_ID,
      occurrenceId: 'occ-m33b-2',
    }) as never)
    const unbind2 = unboundPolicy.bindInitiator(unboundAgent, 'background')
    try {
      const review = unboundEvo.reviewSupervisedGrowthAdoption(unboundAgent)
      expect(review.candidate).toBeDefined()
      const proposed = unboundEvo.proposeSupervisedGrowthAdoption(unboundAgent, {
        reviewToken: review.candidate!.reviewToken,
        guidance: 'Handle unbound Delivery cleanly.',
      })
      expect(proposed.status).toBe('approved')
      const db2 = new DatabaseSync(join(root, 'evo-unbound.sqlite'))
      try {
        expect(db2.prepare('SELECT principal FROM evolution_proposals WHERE id = ?').get(proposed.proposalId)).toEqual({ principal: 'ray-self' })
      } finally { db2.close() }
    } finally {
      unbind2()
    }

    // 3. Explicit autonomousAdoption: false without Delivery still fails closed on missing-identity
    const optOutCtx = new Context()
    cleanupContexts.push(optOutCtx)
    const optOutPolicy = new AssistantPolicyService(optOutCtx, {
      databasePath: join(root, 'policy-optout.sqlite'),
      rayHome,
      proposalMaintenanceIntervalMs: 0,
      rules: [{
        id: 'analyst-inspect-3',
        effect: 'allow',
        subject: { kind: 'agent', id: 'primary', workspace },
        actions: ['inspect'],
        resource: { kind: 'evolution', id: 'analyst-adoption' },
        context: { initiators: ['background'] },
      }],
    })
    await optOutPolicy.raySelf!.whenReady()
    new FakeAutomationQualityResolver(optOutCtx)
    new AssistantEvaluationService(optOutCtx, { databasePath: join(root, 'eval-optout.sqlite') })
    const optOutEvo = new AssistantEvolutionService(optOutCtx, {
      databasePath: join(root, 'evo-optout.sqlite'),
      minSample: 3,
      evaluationWindow: 10,
      reconcileIntervalMs: 0,
      autonomousAdoption: false,
    })
    const optOutAgent = makeAgent(workspace)
    setApprovalReviewer(optOutAgent.session, 'none')
    optOutAgent.session.append('approval/policy', { policy: 'never' })
    optOutAgent.ctx.provide('assistantAutomationExecution' as never, Object.freeze({
      mode: 'production',
      automationId: SUPERVISED_GROWTH_ANALYST_AUTOMATION_ID,
      occurrenceId: 'occ-m33b-3',
    }) as never)
    const unbind3 = optOutPolicy.bindInitiator(optOutAgent, 'background')
    try {
      expect(() => optOutEvo.reviewSupervisedGrowthAdoption(optOutAgent)).toThrow(AssistantEvolutionError)
    } finally {
      unbind3()
    }
  })
})
