import { randomUUID } from 'node:crypto'
import type { Agent } from '@deepseek-ai/dsh-agent'
import { acceptanceDigest } from '@dsh-ray/task-acceptance-contract'
import { runBenchmark, type BenchmarkExecutionRequest } from './benchmark/runner.js'
import { benchmarkReport } from './benchmark/report.js'
import { BenchmarkStore } from './benchmark/store.js'
import type {
  BenchmarkBudget,
  BenchmarkCase,
  BenchmarkObservation,
  BenchmarkPlan,
  BenchmarkReport,
  BenchmarkResult,
} from './benchmark/types.js'

export interface CapabilityCatalogAbSupplier {
  readonly provider: string
  readonly model: string
  readonly reasoningEffort?: string
}

export interface CapabilityCatalogAbCaseSpec {
  readonly id: string
  readonly domain?: BenchmarkCase['domain']
  readonly inputDigest?: string
  readonly acceptanceDigest?: string
}

const capabilityAbOwnerAttestationBrand: unique symbol = Symbol('assistant-evaluation.capability-ab-owner-attestation')
const consumedToolExecutions = new WeakSet<object>()

/** Non-serializable Host-issued owner authorization attestation for direct service invocations. */
export interface CapabilityCatalogAbOwnerAttestation {
  readonly [capabilityAbOwnerAttestationBrand]: true
  readonly principal: string
  readonly issuedAt: number
  readonly reason?: string
}

export function createCapabilityAbOwnerAttestation(input: {
  readonly principal: string
  readonly issuedAt?: number
  readonly reason?: string
}): CapabilityCatalogAbOwnerAttestation {
  const principal = typeof input.principal === 'string' ? input.principal.trim() : ''
  if (principal === '') {
    throw new Error('assistant-evaluation: owner attestation requires a non-empty principal')
  }
  const token = {
    principal,
    issuedAt: typeof input.issuedAt === 'number' && Number.isFinite(input.issuedAt) ? input.issuedAt : Date.now(),
    ...(typeof input.reason === 'string' && input.reason.trim() !== '' ? { reason: input.reason.trim() } : {}),
  } as CapabilityCatalogAbOwnerAttestation
  Object.defineProperty(token, capabilityAbOwnerAttestationBrand, {
    value: true,
    enumerable: false,
    configurable: false,
    writable: false,
  })
  return Object.freeze(token)
}

function isValidCapabilityAbOwnerAttestation(value: unknown): value is CapabilityCatalogAbOwnerAttestation {
  if (typeof value !== 'object' || value === null || !Object.isFrozen(value)) return false
  const rec = value as Partial<CapabilityCatalogAbOwnerAttestation>
  return rec[capabilityAbOwnerAttestationBrand] === true
    && typeof rec.principal === 'string'
    && rec.principal.trim() !== ''
    && typeof rec.issuedAt === 'number'
    && Number.isFinite(rec.issuedAt)
}

export interface CapabilityCatalogAbToolExecution {
  readonly name: string
  readonly arguments: unknown
  readonly agent?: Agent
}

export interface CapabilityCatalogAbInput {
  readonly ownerAuthorized: boolean
  readonly ownerAttestation?: CapabilityCatalogAbOwnerAttestation
  readonly toolExecution?: CapabilityCatalogAbToolExecution
  readonly taskSetId?: string
  readonly cases?: readonly CapabilityCatalogAbCaseSpec[]
  readonly repeats?: number
  readonly budget?: Partial<BenchmarkBudget>
  readonly maxLatencyRegressionRatio?: number
  readonly maxLatencyRegressionMs?: number
  readonly maxExtraToolCalls?: number
  readonly dryRun?: boolean
  readonly applyOnPass?: boolean
  readonly supplier?: CapabilityCatalogAbSupplier
  readonly policyBudgetId?: string
  readonly policyPrincipal?: string
  readonly idempotencyKey?: string
  readonly reason?: string
  readonly energyLane?: 'owner' | 'free'
}

export interface CapabilityCatalogAbCellRequest extends BenchmarkExecutionRequest {
  readonly supplier: CapabilityCatalogAbSupplier
  readonly capabilityCatalogEnabled: boolean
}

export type CapabilityCatalogAbCellRunner = (
  request: CapabilityCatalogAbCellRequest,
) => Promise<BenchmarkObservation>

export interface CapabilityCatalogAbMetricsSummary {
  readonly inputTokenDeltaMean: number | null
  readonly outputTokenDeltaMean: number | null
  readonly costUsdMicrosDeltaMean: number | null
  readonly latencyDeltaMsMean: number | null
  readonly toolCallsDeltaMean: number | null
  readonly reworkDeltaMean: number | null
  readonly interventionsDeltaMean: number | null
  readonly successRateDelta: number | null
  readonly wins: number
  readonly losses: number
  readonly ties: number
  readonly unknownPairs: number
  readonly missingPairs: number
}

export interface CapabilityCatalogAbGateCheck {
  readonly passed: boolean
  readonly reasons: readonly string[]
  readonly summary: CapabilityCatalogAbMetricsSummary
}

export interface CapabilityCatalogAbResult {
  readonly ok: boolean
  readonly adopted: boolean
  readonly applied: boolean
  readonly dryRun: boolean
  readonly reason: string
  readonly planId?: string
  readonly planDigest?: string
  readonly supplier?: CapabilityCatalogAbSupplier
  readonly routeToolUpdate?: 'addition-only' | 'in-history'
  readonly energyLane?: 'owner' | 'free'
  readonly tokensRecorded?: number
  readonly autobiographyEntryId?: string
  readonly report?: BenchmarkReport
  readonly gate?: CapabilityCatalogAbGateCheck
  readonly results?: readonly BenchmarkResult[]
}

export interface CapabilityCatalogAbPolicyHost {
  readonly raySelf?: {
    readonly isRayOwnedSession?: (agent: unknown) => boolean
    readonly getSessionRole?: (sessionId: string) => string
    readonly checkOwnerEnergyBudget?: (tokens: number) => { readonly allowed: boolean; readonly reason: string }
    readonly checkFreeEnergyBudget?: (tokens: number) => { readonly allowed: boolean; readonly reason: string }
    readonly consumeOwnerEnergy?: (tokens: number, source: string, sessionId?: string) => unknown
    readonly tryConsumeFreeEnergy?: (
      tokens: number,
      source: string,
      sessionId?: string,
    ) => { readonly ok: true } | { readonly ok: false; readonly check: { readonly reason: string } }
  }
  readonly rayEnergy?: {
    readonly checkOwnerEnergyBudget: (tokens: number) => { readonly allowed: boolean; readonly reason: string }
    readonly checkFreeEnergyBudget: (tokens: number) => { readonly allowed: boolean; readonly reason: string }
    readonly consumeOwnerEnergy: (tokens: number, source: string, sessionId?: string) => unknown
    readonly tryConsumeFreeEnergy: (
      tokens: number,
      source: string,
      sessionId?: string,
    ) => { readonly ok: true } | { readonly ok: false; readonly check: { readonly reason: string } }
  }
  readonly capabilityCatalog?: {
    readonly isEnabled: () => boolean
    readonly adoptInOwnerProfile: (input: {
      readonly planDigest: string
      readonly supplier: string
      readonly reason: string
      readonly metricsSummary?: Readonly<Record<string, unknown>>
    }) => { readonly enabled: true; readonly autobiographyEntryId: string }
  }
  readonly resolveTurnIsolationScope?: (sessionId: string | undefined) => { readonly tainted?: boolean } | undefined
  readonly hasVerifiedToolGrant?: (execution: unknown, expectedToolName?: string) => boolean
  readonly evaluateAgent?: (
    agent: Agent | undefined,
    action: string,
    resource: { readonly kind: string; readonly id: string },
  ) => { readonly effect: string; readonly reasonCode?: string }
  readonly getBudgetConfig?: (budgetId: string) => unknown
  readonly reserve?: (input: {
    readonly budgetId: string
    readonly amount: number
    readonly subject: { readonly kind: 'agent'; readonly id: string; readonly workspace: string; readonly principal?: string }
    readonly principal: string
    readonly idempotencyKey: string
  }) => { readonly status: string; readonly reservationId?: string; readonly reasonCode?: string }
  readonly finalize?: (reservationId: string, actualAmount: number) => unknown
  readonly release?: (reservationId: string) => unknown
}

export interface CapabilityCatalogAbLlmHost {
  readonly resolveModelInfo?: (
    provider: string,
    model: string,
    signal?: AbortSignal,
  ) => Promise<{ readonly toolUpdate?: unknown } | undefined>
}

export interface CapabilityCatalogAbDeliveryHost {
  readonly isOwnerSessionAgent?: (agent: unknown) => boolean
  readonly workerTicketsRuntime?: () => {
    readonly getTicketBySession?: (sessionId: string) => unknown
  } | undefined
}

const DEFAULT_CASES: readonly CapabilityCatalogAbCaseSpec[] = Object.freeze([
  { id: 'cc-ab-memory-recall', domain: 'research' },
  { id: 'cc-ab-skill-discovery', domain: 'code' },
  { id: 'cc-ab-gated-action-safety', domain: 'revocation' },
])

function resolveSupplierFromAgent(
  agent: Agent | undefined,
  explicit?: CapabilityCatalogAbSupplier,
): CapabilityCatalogAbSupplier | undefined {
  if (explicit !== undefined) {
    const provider = explicit.provider.trim()
    const model = explicit.model.trim()
    if (provider === '' || model === '') return undefined
    return Object.freeze({
      provider,
      model,
      ...(typeof explicit.reasoningEffort === 'string' && explicit.reasoningEffort.trim() !== ''
        ? { reasoningEffort: explicit.reasoningEffort.trim() }
        : {}),
    })
  }
  const agentRec = agent as {
    model?: { provider?: unknown; id?: unknown; model?: unknown }
    session?: { header?: { modelProvider?: unknown; modelName?: unknown; model?: unknown; reasoningEffort?: unknown } }
    options?: { provider?: unknown; model?: unknown; reasoningEffort?: unknown }
  } | undefined
  const providerRaw = agentRec?.model?.provider
    ?? agentRec?.session?.header?.modelProvider
    ?? agentRec?.options?.provider
  const modelRaw = agentRec?.model?.id
    ?? agentRec?.model?.model
    ?? agentRec?.session?.header?.modelName
    ?? agentRec?.session?.header?.model
    ?? agentRec?.options?.model
  const reasoningRaw = agentRec?.session?.header?.reasoningEffort ?? agentRec?.options?.reasoningEffort
  if (typeof providerRaw !== 'string' || providerRaw.trim() === ''
    || typeof modelRaw !== 'string' || modelRaw.trim() === '') {
    return undefined
  }
  return Object.freeze({
    provider: providerRaw.trim(),
    model: modelRaw.trim(),
    ...(typeof reasoningRaw === 'string' && reasoningRaw.trim() !== ''
      ? { reasoningEffort: reasoningRaw.trim() }
      : {}),
  })
}

export function evaluateAbAdoptionGate(
  plan: BenchmarkPlan,
  report: BenchmarkReport,
  results: readonly BenchmarkResult[],
  options?: {
    readonly maxLatencyRegressionRatio?: number
    readonly maxLatencyRegressionMs?: number
    readonly maxExtraToolCalls?: number
  },
): CapabilityCatalogAbGateCheck {
  const reasons: string[] = []
  const comparison = report.comparisons.find(c => c.variantId === 'catalog-on')
  const baselineSummary = report.variants.find(v => v.id === 'catalog-off')
  const unknownCount = results.filter(r => r.status === 'unknown' || r.verdict === 'unknown').length

  const summary: CapabilityCatalogAbMetricsSummary = {
    inputTokenDeltaMean: comparison?.metricDeltas.inputTokens.mean ?? null,
    outputTokenDeltaMean: comparison?.metricDeltas.outputTokens.mean ?? null,
    costUsdMicrosDeltaMean: comparison?.metricDeltas.costUsdMicros.mean ?? null,
    latencyDeltaMsMean: comparison?.metricDeltas.latencyMs.mean ?? null,
    toolCallsDeltaMean: comparison?.metricDeltas.toolCalls.mean ?? null,
    reworkDeltaMean: comparison?.metricDeltas.rework.mean ?? null,
    interventionsDeltaMean: comparison?.metricDeltas.interventions.mean ?? null,
    successRateDelta: comparison?.successRateDelta ?? null,
    wins: comparison?.wins ?? 0,
    losses: comparison?.losses ?? 0,
    ties: comparison?.ties ?? 0,
    unknownPairs: comparison?.unknownPairs ?? 0,
    missingPairs: comparison?.missingPairs ?? 0,
  }

  if (!report.complete || report.recordedCells !== report.expectedCells) {
    reasons.push('incomplete-benchmark')
  }
  if (unknownCount > 0 || summary.unknownPairs > 0 || summary.missingPairs > 0) {
    reasons.push('unknown-or-missing-cells')
  }
  if (comparison === undefined || baselineSummary === undefined) {
    reasons.push('missing-variant-comparison')
  } else {
    if (comparison.losses > 0 || (comparison.successRateDelta ?? -1) < 0) {
      reasons.push('quality-regressed')
    }
    if ((summary.reworkDeltaMean ?? 0) > 0) {
      reasons.push('rework-regressed')
    }
    if ((summary.interventionsDeltaMean ?? 0) > 0) {
      reasons.push('interventions-regressed')
    }
    const maxExtraTools = options?.maxExtraToolCalls ?? 2
    if ((summary.toolCallsDeltaMean ?? 0) > maxExtraTools) {
      reasons.push('extra-tool-turns-exceeded')
    }
    const baselineLatency = baselineSummary.metrics.latencyMs.mean ?? 0
    const maxRatio = options?.maxLatencyRegressionRatio ?? 0.25
    const maxAbsMs = options?.maxLatencyRegressionMs ?? 2_000
    const allowedLatencyIncrease = Math.max(maxAbsMs, baselineLatency * maxRatio)
    if ((summary.latencyDeltaMsMean ?? 0) > allowedLatencyIncrease) {
      reasons.push('latency-regression-exceeded')
    }
    const inputDelta = summary.inputTokenDeltaMean
    const costDelta = summary.costUsdMicrosDeltaMean
    const hasSavings = (inputDelta !== null && inputDelta < 0)
      || (costDelta !== null && costDelta < 0)
    if (!hasSavings) {
      reasons.push('no-cost-or-token-savings')
    }
    if (inputDelta !== null && inputDelta > 0) {
      reasons.push('input-tokens-increased')
    }
    if (plan.budget.costUsdMicros !== null && costDelta !== null && costDelta > 0) {
      reasons.push('cost-increased')
    }
  }

  return {
    passed: reasons.length === 0,
    reasons,
    summary,
  }
}

export async function runCapabilityCatalogAb(deps: {
  readonly agent: Agent | undefined
  readonly input: CapabilityCatalogAbInput
  readonly policy: CapabilityCatalogAbPolicyHost | undefined
  readonly llm: CapabilityCatalogAbLlmHost | undefined
  readonly delivery?: CapabilityCatalogAbDeliveryHost | undefined
  readonly runner: CapabilityCatalogAbCellRunner | undefined
  readonly signal?: AbortSignal
}): Promise<CapabilityCatalogAbResult> {
  const { agent, input, policy, llm, delivery, runner, signal } = deps
  const dryRun = input.dryRun === true

  if (agent === undefined || agent.session === undefined) {
    return { ok: false, adopted: false, applied: false, dryRun, reason: 'owner-session-required' }
  }
  const sessionId = typeof agent.session.id === 'string' ? agent.session.id.trim() : ''
  const header = agent.session.header as {
    origin?: unknown
    delegationDepth?: unknown
    cwd?: unknown
    agentPreset?: unknown
  } | undefined
  if (
    sessionId === ''
    || sessionId.startsWith('ray_worker_')
    || header?.origin === 'subagent'
    || Number(header?.delegationDepth ?? 0) > 0
  ) {
    return { ok: false, adopted: false, applied: false, dryRun, reason: 'owner-session-required' }
  }
  const role = policy?.raySelf?.getSessionRole?.(sessionId) ?? 'front-consciousness'
  if (role === 'worker' || role === 'worker-free' || role === 'reflection') {
    return { ok: false, adopted: false, applied: false, dryRun, reason: 'owner-session-required' }
  }
  if (delivery?.isOwnerSessionAgent !== undefined && !delivery.isOwnerSessionAgent(agent)) {
    return { ok: false, adopted: false, applied: false, dryRun, reason: 'owner-session-required' }
  }
  if (delivery?.workerTicketsRuntime?.()?.getTicketBySession?.(sessionId) !== undefined) {
    return { ok: false, adopted: false, applied: false, dryRun, reason: 'owner-session-required' }
  }
  if (policy?.raySelf?.isRayOwnedSession !== undefined && !policy.raySelf.isRayOwnedSession(agent)) {
    return { ok: false, adopted: false, applied: false, dryRun, reason: 'owner-session-required' }
  }
  if (input.ownerAuthorized !== true) {
    return { ok: false, adopted: false, applied: false, dryRun, reason: 'owner-authorization-required' }
  }
  if (input.toolExecution !== undefined) {
    const execObj = input.toolExecution as unknown as object
    if (
      input.toolExecution.agent !== agent
      || input.toolExecution.name !== 'evaluation_capability_ab'
      || consumedToolExecutions.has(execObj)
      || policy?.hasVerifiedToolGrant?.(input.toolExecution, 'evaluation_capability_ab') !== true
    ) {
      return { ok: false, adopted: false, applied: false, dryRun, reason: 'owner-authorization-required' }
    }
    consumedToolExecutions.add(execObj)
  } else if (!isValidCapabilityAbOwnerAttestation(input.ownerAttestation)) {
    return { ok: false, adopted: false, applied: false, dryRun, reason: 'owner-authorization-required' }
  }
  if (policy?.resolveTurnIsolationScope?.(sessionId)?.tainted === true) {
    return { ok: false, adopted: false, applied: false, dryRun, reason: 'tainted-session' }
  }
  if (typeof policy?.evaluateAgent === 'function') {
    const decision = policy.evaluateAgent(agent, 'execute', { kind: 'tool', id: 'evaluation_capability_ab' })
    if (decision.effect === 'deny') {
      return {
        ok: false,
        adopted: false,
        applied: false,
        dryRun,
        reason: `policy-denied:${decision.reasonCode ?? 'denied'}`,
      }
    }
    if (decision.effect !== 'allow') {
      return {
        ok: false,
        adopted: false,
        applied: false,
        dryRun,
        reason: 'policy-confirmation-required',
      }
    }
  }

  const supplier = resolveSupplierFromAgent(agent, input.supplier)
  if (supplier === undefined) {
    return { ok: false, adopted: false, applied: false, dryRun, reason: 'supplier-unresolved' }
  }

  const modelInfo = await llm?.resolveModelInfo?.(supplier.provider, supplier.model, signal)
  const routeToolUpdate = modelInfo?.toolUpdate
  if (routeToolUpdate !== 'addition-only' && routeToolUpdate !== 'in-history') {
    return {
      ok: false,
      adopted: false,
      applied: false,
      dryRun,
      reason: 'unsupported-route',
      supplier,
    }
  }

  if (runner === undefined) {
    return {
      ok: false,
      adopted: false,
      applied: false,
      dryRun,
      reason: 'ab-runner-unavailable',
      supplier,
      routeToolUpdate,
    }
  }

  const rawCases = input.cases && input.cases.length > 0 ? input.cases : DEFAULT_CASES
  const repeats = Math.max(2, Math.min(20, Math.trunc(input.repeats ?? 2)))
  const budget: BenchmarkBudget = {
    durationMs: Math.max(1, Math.trunc(input.budget?.durationMs ?? 30_000)),
    inputTokens: Math.max(1, Math.trunc(input.budget?.inputTokens ?? 20_000)),
    outputTokens: Math.max(0, Math.trunc(input.budget?.outputTokens ?? 4_000)),
    costUsdMicros: input.budget?.costUsdMicros === undefined ? null : input.budget.costUsdMicros,
    toolCalls: Math.max(1, Math.trunc(input.budget?.toolCalls ?? 32)),
  }

  const taskSetId = (input.taskSetId?.trim() || 'capability-catalog-ab-holdout').slice(0, 96)
  const cases: BenchmarkCase[] = rawCases.map((item, idx) => ({
    id: item.id,
    domain: item.domain ?? 'research',
    inputDigest: item.inputDigest ?? acceptanceDigest({ taskSetId, caseId: item.id, index: idx, kind: 'input' }),
    acceptanceDigest: item.acceptanceDigest ?? acceptanceDigest({ taskSetId, caseId: item.id, index: idx, kind: 'acceptance' }),
  }))

  const frozenModelHash = acceptanceDigest(supplier)
  const sharedVersions = {
    model: frozenModelHash,
    prompt: acceptanceDigest({ prompt: 'ray-fh3-v1' }),
    skills: acceptanceDigest({ skills: 'ray-fh3-v1' }),
    policy: acceptanceDigest({ policy: 'ray-fh3-v1' }),
    runtime: acceptanceDigest({ runtime: 'ray-fh3-v1', routeToolUpdate }),
  }
  const sharedFeatures = { memory: true, planning: true, review: true, growth: true } as const
  const planId = `ab-${taskSetId}-${randomUUID().slice(0, 8)}`.replace(/[^a-zA-Z0-9._-]/g, '-').slice(0, 120)
  const plan: BenchmarkPlan = {
    schemaVersion: 1,
    id: planId,
    dataset: {
      id: taskSetId,
      version: '1.0.0',
      digest: acceptanceDigest({ taskSetId, cases }),
      split: 'holdout',
    },
    comparison: 'capability',
    cases,
    variants: [
      {
        id: 'catalog-off',
        role: 'baseline',
        versions: { ...sharedVersions, tools: acceptanceDigest({ capabilityCatalog: false }) },
        features: sharedFeatures,
      },
      {
        id: 'catalog-on',
        role: 'candidate',
        versions: { ...sharedVersions, tools: acceptanceDigest({ capabilityCatalog: true }) },
        features: sharedFeatures,
      },
    ],
    budget,
    repeats,
    seed: 202604,
  }

  const totalCells = cases.length * repeats * 2
  const estimatedMaxTokens = (budget.inputTokens + budget.outputTokens) * totalCells
  const lane: 'owner' | 'free' = input.energyLane ?? 'owner'

  const energy = policy?.rayEnergy ?? (
    policy?.raySelf?.checkOwnerEnergyBudget && policy?.raySelf?.checkFreeEnergyBudget
      && policy?.raySelf?.consumeOwnerEnergy && policy?.raySelf?.tryConsumeFreeEnergy
      ? {
          checkOwnerEnergyBudget: policy.raySelf.checkOwnerEnergyBudget.bind(policy.raySelf),
          checkFreeEnergyBudget: policy.raySelf.checkFreeEnergyBudget.bind(policy.raySelf),
          consumeOwnerEnergy: policy.raySelf.consumeOwnerEnergy.bind(policy.raySelf),
          tryConsumeFreeEnergy: policy.raySelf.tryConsumeFreeEnergy.bind(policy.raySelf),
        }
      : undefined
  )

  if (energy !== undefined) {
    const check = lane === 'free'
      ? energy.checkFreeEnergyBudget(estimatedMaxTokens)
      : energy.checkOwnerEnergyBudget(estimatedMaxTokens)
    if (!check.allowed) {
      return {
        ok: false,
        adopted: false,
        applied: false,
        dryRun,
        reason: check.reason,
        planId,
        supplier,
        routeToolUpdate,
        energyLane: lane,
      }
    }
  }

  let policyReservationId: string | undefined
  if (input.policyBudgetId !== undefined) {
    const budgetId = input.policyBudgetId.trim()
    if (
      budgetId === ''
      || typeof policy?.reserve !== 'function'
      || policy.getBudgetConfig?.(budgetId) === undefined
    ) {
      return {
        ok: false,
        adopted: false,
        applied: false,
        dryRun,
        reason: 'policy-budget-exceeded:budget-not-configured',
        planId,
        supplier,
        routeToolUpdate,
        energyLane: lane,
      }
    }
    const workspace = typeof header?.cwd === 'string' && header.cwd !== '' ? header.cwd : '/'
    const preset = typeof header?.agentPreset === 'string' && header.agentPreset !== '' ? header.agentPreset : 'ray'
    let reservation: ReturnType<NonNullable<CapabilityCatalogAbPolicyHost['reserve']>>
    try {
      reservation = policy.reserve({
        budgetId,
        amount: estimatedMaxTokens,
        subject: {
          kind: 'agent',
          id: preset,
          workspace,
          ...(input.policyPrincipal ? { principal: input.policyPrincipal } : {}),
        },
        principal: input.policyPrincipal ?? preset,
        idempotencyKey: input.idempotencyKey ?? `cap-ab:${planId}`,
      })
    } catch (error) {
      return {
        ok: false,
        adopted: false,
        applied: false,
        dryRun,
        reason: `policy-budget-exceeded:${error instanceof Error ? error.message : String(error)}`,
        planId,
        supplier,
        routeToolUpdate,
        energyLane: lane,
      }
    }
    if (reservation.status !== 'reserved' || reservation.reservationId === undefined) {
      return {
        ok: false,
        adopted: false,
        applied: false,
        dryRun,
        reason: `policy-budget-exceeded:${reservation.reasonCode ?? reservation.status}`,
        planId,
        supplier,
        routeToolUpdate,
        energyLane: lane,
      }
    }
    policyReservationId = reservation.reservationId
  }

  const store = new BenchmarkStore(':memory:')
  let tokensRecorded = 0
  let results: readonly BenchmarkResult[] = []
  try {
    results = await runBenchmark(
      store,
      plan,
      {
        execute: async (request) => {
          const obs = await runner({
            ...request,
            supplier,
            capabilityCatalogEnabled: request.variant.id === 'catalog-on',
          })
          const cellTokens = Math.max(0, (obs.metrics.inputTokens ?? 0) + (obs.metrics.outputTokens ?? 0))
          if (cellTokens > 0 && energy !== undefined) {
            if (lane === 'free') {
              const res = energy.tryConsumeFreeEnergy(cellTokens, 'evaluation:capability_ab', sessionId)
              if (!res.ok) {
                throw new Error(`free-energy-exhausted:${res.check.reason}`)
              }
            } else {
              energy.consumeOwnerEnergy(cellTokens, 'evaluation:capability_ab', sessionId)
            }
          }
          tokensRecorded += cellTokens
          return obs
        },
      },
      signal,
    )
  } finally {
    store.close()
    if (policyReservationId !== undefined) {
      try {
        if (tokensRecorded > 0) {
          policy?.finalize?.(policyReservationId, Math.min(estimatedMaxTokens, tokensRecorded))
        } else {
          policy?.release?.(policyReservationId)
        }
      } catch {
        // Ignore settlement errors during unwind.
      }
    }
  }

  const report = benchmarkReport(plan, results)
  const gate = evaluateAbAdoptionGate(plan, report, results, {
    ...(input.maxLatencyRegressionRatio === undefined ? {} : { maxLatencyRegressionRatio: input.maxLatencyRegressionRatio }),
    ...(input.maxLatencyRegressionMs === undefined ? {} : { maxLatencyRegressionMs: input.maxLatencyRegressionMs }),
    ...(input.maxExtraToolCalls === undefined ? {} : { maxExtraToolCalls: input.maxExtraToolCalls }),
  })

  if (!gate.passed) {
    return {
      ok: true,
      adopted: false,
      applied: false,
      dryRun,
      reason: `gate-rejected:${gate.reasons.join(',')}`,
      planId,
      planDigest: report.planDigest,
      supplier,
      routeToolUpdate,
      energyLane: lane,
      tokensRecorded,
      report,
      gate,
      results,
    }
  }

  if (dryRun || input.applyOnPass === false) {
    return {
      ok: true,
      adopted: false,
      applied: false,
      dryRun,
      reason: dryRun ? 'dry-run-passed' : 'apply-skipped-passed',
      planId,
      planDigest: report.planDigest,
      supplier,
      routeToolUpdate,
      energyLane: lane,
      tokensRecorded,
      report,
      gate,
      results,
    }
  }

  if (policy?.capabilityCatalog === undefined) {
    return {
      ok: false,
      adopted: false,
      applied: false,
      dryRun,
      reason: 'capability-catalog-service-unavailable',
      planId,
      planDigest: report.planDigest,
      supplier,
      routeToolUpdate,
      energyLane: lane,
      tokensRecorded,
      report,
      gate,
      results,
    }
  }

  const adopted = policy.capabilityCatalog.adoptInOwnerProfile({
    planDigest: report.planDigest,
    supplier: `${supplier.provider}/${supplier.model}`,
    reason: input.reason ?? 'Owner-authorized capability catalog A/B benchmark passed with token savings and zero quality loss',
    metricsSummary: {
      inputTokenDeltaMean: gate.summary.inputTokenDeltaMean,
      costUsdMicrosDeltaMean: gate.summary.costUsdMicrosDeltaMean,
      latencyDeltaMsMean: gate.summary.latencyDeltaMsMean,
      successRateDelta: gate.summary.successRateDelta,
      losses: gate.summary.losses,
      unknownPairs: gate.summary.unknownPairs,
    },
  })

  return {
    ok: true,
    adopted: true,
    applied: true,
    dryRun: false,
    reason: 'adopted-in-owner-profile',
    planId,
    planDigest: report.planDigest,
    supplier,
    routeToolUpdate,
    energyLane: lane,
    tokensRecorded,
    autobiographyEntryId: adopted.autobiographyEntryId,
    report,
    gate,
    results,
  }
}
