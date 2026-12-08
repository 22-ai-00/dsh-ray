import { createHash, randomUUID } from 'node:crypto'
import { existsSync, lstatSync, readdirSync, readFileSync } from 'node:fs'
import { join } from 'node:path'
import { Context, Service } from '@deepseek-ai/cordis'
import { credentialRef } from '@deepseek-ai/dsh-credentials'
import type { Agent, ModelSelection } from '@deepseek-ai/dsh-agent'
import { ReasoningEffortId } from '@deepseek-ai/dsh-llm'
import type { AssistantDeliveryService, OwnerForegroundLearningTask } from '@dsh-ray/assistant-delivery'
import type { AssistantGoalsService, OwnerGoalExecutionSnapshotInput } from '@dsh-ray/assistant-goals'
import type { AssistantPolicyService } from '@dsh-ray/assistant-policy'
import type { AssistantSkillsService } from '@dsh-ray/assistant-skills'
import { defaultRayPluginStatePath, MODEL_PROPOSAL_PROTECTED_PLUGINS, resolveConfiguredRayHome, SourceGrowthRunUnavailableError, type AnySourceGrowthRunProducer,
  type SourceGrowthRunRequest, type WorkItemSourceGrowthRunBinding, type WorkItemRevisionSourceGrowthRunBinding } from '@dsh-ray/assistant-growth-contract'
import { Config, normalizeConfig, type AssistantGrowthDriverConfig, type GrowthDriverHostDefaults, type GrowthOwnerScopeConfig } from './config.js'
import { mintGrowthAuthority, type GrowthAuthority, type GrowthDeliveryPort } from './deposit.js'
import {
  readAssociationCandidates,
  type AssociationIntakeSummary,
  type AssociationSkillCandidateInput,
} from './association-intake.js'
import {
  readValidatedDreamIdeas,
  type DreamingIntakeSummary,
  type ValidatedDreamIdeaInput,
} from './dreaming-intake.js'
import { runGrowthAgent, type GrowthAgentRunResult } from './growth-agent.js'
import { version } from './version.js'
import type { GrowthSourceGap, GrowthSourcePlanePort, GrowthSourceSnapshot, SourceJobProjection } from './source-port.js'
import { UsageLearningRuntime, type UsageReviewInput, type AnyUsageReviewInput, type UsageReviewResult } from './usage-runtime.js'

export const name = 'dsh-ray-assistant-growth-driver'
export { version, Config, normalizeConfig }
export type {
  AssistantGrowthDriverConfig,
  AssociationCandidatesIntakeConfig,
  DreamingIdeasIntakeConfig,
  NormalizedAssociationCandidatesIntakeConfig,
  NormalizedDreamingIdeasIntakeConfig,
} from './config.js'
export type {
  AssociationCandidateGoalLocator,
  AssociationIntakeSummary,
  AssociationSkillCandidateInput,
} from './association-intake.js'
export type { DreamingIntakeSummary, ValidatedDreamIdeaInput } from './dreaming-intake.js'
export type { GrowthAuthority } from './deposit.js'

/**
 * Outcome of the owner-anchored workflow track in one wake. This track is
 * purely Host-local (Delivery re-reads Goals and writes a paused candidate; no
 * model call), so it is reported separately from the model-driven skill track.
 * `stopped` is non-null when a fail-closed Delivery/Goals condition halted the
 * track before the rate limit was reached.
 */
export interface OwnerAnchoredWakeSummary {
  readonly considered: number
  readonly attempted: number
  readonly recorded: number
  readonly replayed: number
  readonly abstained: number
  readonly stopped: string | null
}

export interface GrowthWakeHealth {
  readonly lastWakeAt: number | null
  readonly outcome: 'never-run' | 'ran' | 'skipped' | 'failed'
  readonly reason: string | null
  readonly run: GrowthAgentRunResult | null
  // Explicit `| undefined` (not just `?`): health writes spread this field even
  // when the opt-in owner-anchored track never ran, and exactOptionalPropertyTypes
  // rejects assigning an implicit-undefined optional property otherwise.
  readonly ownerAnchored?: OwnerAnchoredWakeSummary | undefined
  readonly dreamingIntake?: DreamingIntakeSummary | undefined
  readonly associationIntake?: AssociationIntakeSummary | undefined
}

type InspectedOwnerGoal = ReturnType<AssistantGoalsService['inspectOwnerGoals']>[number]

interface CredentialService {
  resolve(ref: ReturnType<typeof credentialRef>): Promise<{ value: string } | undefined>
}

interface PolicyRayFreeEnergyPort {
  energySnapshot?: () => {
    windDown?: boolean
    freeRemainingTokens?: number
    remainingDailyTokens?: number
  }
  checkFreeEnergyBudget?: (requestedTokens: number) => {
    allowed: boolean
    reason: string
  }
  tryConsumeFreeEnergy?: (tokens: number, source: string, sessionId?: string) => unknown
  setSessionRole?: (sessionId: string, role: string) => void
}

type Policy = Pick<AssistantPolicyService, 'bindInitiator' | 'reserve' | 'finalize' | 'release'> & {
  getEmergencyStop?: () => { enabled?: boolean }
  evaluate?: (request: {
    subject: { kind: 'background'; id: string; workspace?: string; principal?: string }
    action: string
    resource: { kind: string; id: string }
    context: { initiator: 'background' }
  }) => { effect: 'allow' | 'deny'; reasonCode?: string }
  getBudgetConfig?: (budgetId: string) => unknown
  raySelf?: PolicyRayFreeEnergyPort
  rayHomeDir?: () => string | undefined
}

/**
 * cordis 4.0.2 hands cross-plugin service consumers a traceable Proxy whose
 * shadow-method trap rebinds `this` to a second Proxy; ES #private brand
 * checks then throw ("Cannot read private member … from an object whose class
 * did not declare it").  The library exposes the raw instance through
 * Symbol.for('cordis.original') on every traceable Proxy; plain-object mocks
 * have no such marker and pass through unchanged.
 */
const CORDIS_ORIGINAL = Symbol.for('cordis.original')
function unwrapService<T>(service: T): T {
  return (service as { [CORDIS_ORIGINAL]?: T } | null | undefined)?.[CORDIS_ORIGINAL] ?? service
}

/**
 * Opt-in, fail-closed periodic growth driver.  Every wake:
 *   1. re-anchors the frozen configured owner scope against Delivery;
 *   2. freezes the conversation's model (or explicit fixed override), applying
 *      supplier-specific credential/contract checks only to that supplier;
 *   3. optionally reserves an owner-configured background budget;
 *   4. runs ONE bounded background agent that may only read history and
 *      propose a paused skill candidate through Host re-verification.
 * Any failed precondition skips the wake with a health reason: the driver
 * never changes route, never falls back to another model and never self-enables.
 */
export class AssistantGrowthDriverService extends Service {
  static Config = Config
  static inject = ['assistantGoals', 'assistantSkills', 'assistantPolicy', 'assistantDelivery', 'agents', 'sessions', 'tools', 'llm']

  readonly #config: ReturnType<typeof normalizeConfig>
  readonly #autoProvisionedScope: boolean
  #resolvedAutoScope: GrowthOwnerScopeConfig | null = null
  #flight: Promise<void> | undefined
  #active = true
  readonly #abort = new AbortController()
  #sourceBinding: { port: GrowthSourcePlanePort; signal: AbortSignal; available: () => boolean;
    taskCreationReady: () => boolean; workItemCreationReady: () => boolean; workItemRevisionReady?: () => boolean;
    taskRevisionReady: () => boolean; nudge: () => void;
    recordTaskFailure: (source: OwnerForegroundLearningTask) => GrowthSourceGap;
    recordWorkItemFailure: (source: Pick<import('./work-item-source.js').WorkItemUsageSource, 'task' | 'manifest' | 'objective'>) => GrowthSourceGap } | undefined
  #health: GrowthWakeHealth = { lastWakeAt: null, outcome: 'never-run', reason: null, run: null }
  #usage: UsageLearningRuntime | undefined

  constructor(ctx: Context, input: AssistantGrowthDriverConfig = {}) {
    super(ctx, 'assistantGrowthDriver')
    const rawInput = (input !== undefined && input !== null && typeof input === 'object' && !Array.isArray(input))
      ? input
      : undefined
    const policyBoot = unwrapService(ctx.get('assistantPolicy' as never, false)) as Policy | undefined
    let hostDefaults: GrowthDriverHostDefaults | undefined
    let autoProvisionedScope = false
    if (policyBoot?.raySelf !== undefined) {
      const deliveryBoot = unwrapService(ctx.get('assistantDelivery' as never, false)) as {
        defaultDreamingScopeHint?: () => {
          workspace?: string
          preset?: string
          principalId?: string
          ownerRouteId?: string
          activeRoute?: boolean
        } | undefined
      } | undefined
      const hint = deliveryBoot?.defaultDreamingScopeHint?.()
      const hintScope: GrowthOwnerScopeConfig | undefined = hint !== undefined
        && typeof hint.workspace === 'string' && hint.workspace.trim() !== ''
        && typeof hint.preset === 'string' && hint.preset.trim() !== ''
        && typeof hint.principalId === 'string' && hint.principalId.trim() !== ''
        && typeof hint.ownerRouteId === 'string' && hint.ownerRouteId.trim() !== ''
        ? Object.freeze({
            workspace: hint.workspace.trim(),
            preset: hint.preset.trim(),
            principalId: hint.principalId.trim(),
            ownerRouteId: hint.ownerRouteId.trim(),
          })
        : undefined
      if (hintScope !== undefined && rawInput?.scope === undefined) {
        autoProvisionedScope = true
      }
      const rayHome = typeof policyBoot.rayHomeDir === 'function'
        ? policyBoot.rayHomeDir()
        : resolveConfiguredRayHome(undefined)
      hostDefaults = {
        ...(hintScope === undefined ? {} : { scope: hintScope }),
        budgetId: 'assistant-growth-driver-runs',
        budgetAmount: 1,
        ...(typeof rayHome === 'string' && rayHome.trim() !== ''
          ? {
              usageLearningDatabasePath: defaultRayPluginStatePath(rayHome, 'assistant-growth-driver', 'usage-learning.sqlite'),
              scanBudgetId: 'assistant-growth-driver-scan',
              scanBudgetAmount: 1,
            }
          : {}),
      }
    }
    this.#config = normalizeConfig(input, hostDefaults)
    this.#autoProvisionedScope = autoProvisionedScope && this.#config.scope !== null
    this.#resolvedAutoScope = this.#config.scope
    ctx.effect(() => {
      const timer = this.#config.enabled && this.#config.scope !== null && this.#config.intervalMs > 0
        ? setInterval(() => { void this.wake().catch(() => undefined) }, this.#config.intervalMs) : undefined
      timer?.unref?.()
      return async () => {
        this.#active = false
        if (timer !== undefined) clearInterval(timer)
        this.#abort.abort(new Error('assistant-growth-driver: disposed'))
        await this.#flight
      }
    }, 'assistant-growth-driver.runtime')
    const usagePrerequisitesReady = this.#config.usageLearning.enabled
      && this.#config.scope !== null
      && this.#config.budgetId !== null
      && this.#config.budgetAmount !== null
      && this.#config.intervalMs === 0
      && this.#config.usageLearning.databasePath !== null
      && this.#config.usageLearning.scanBudgetId !== null
      && this.#config.usageLearning.scanBudgetAmount !== null
    if (usagePrerequisitesReady) {
      ctx.inject(['assistantEvaluation', 'assistantAutomations'], usageCtx => {
        const usage = new UsageLearningRuntime(this.#config, {
          evaluation: usageCtx.assistantEvaluation, automations: usageCtx.assistantAutomations,
          delivery: usageCtx.assistantDelivery, review: input => this.#reviewUsage(input), reviewWorkItem: input => this.#reviewUsage(input),
          shouldUseFreeEnergyFallback: (budgetId: string) => {
            if (budgetId !== 'assistant-growth-driver-runs' && budgetId !== 'assistant-growth-driver-scan') {
              return false
            }
            try {
              const currentPolicy = unwrapService(usageCtx.get('assistantPolicy' as never, false)) as Policy | undefined
              if (currentPolicy?.raySelf === undefined) return false
              return typeof currentPolicy.getBudgetConfig !== 'function'
                || currentPolicy.getBudgetConfig(budgetId) === undefined
            } catch {
              return false
            }
          },
          inspectWorkItemToolPreauthorization: () => {
            try {
              const policy = unwrapService(usageCtx.get('assistantPolicy'))
              return this.ctx.fiber.name === 'dsh-ray-assistant-growth-driver'
                && policy?.workItemGrowthToolPreauthorizationVersion?.() === 1 && typeof policy.registerPreauthorizedTool === 'function'
            } catch { return false }
          },
          inspectWorkItemCreationReadiness: ({ owner }) => {
            const binding = this.#sourceBinding
            return binding?.available() && binding.workItemCreationReady() ? binding.port.inspectWorkItemCreationReadiness?.({ owner }) : undefined
          },
          inspectWorkItemRevisionReadiness: ({ owner }) => {
            const binding = this.#sourceBinding
            return binding?.available() && binding.workItemRevisionReady?.() ? binding.port.inspectWorkItemRevisionReadiness?.({ owner }) : undefined
          },
          inspectWorkItemRevisionTargets: () => {
            const binding = this.#sourceBinding
            return binding?.available() && binding.workItemRevisionReady?.()
              ? binding.port.inspectCreatedCapabilityRevisionTargets?.() ?? [] : []
          },
          inspectCreationAcceptanceAuthority: () => this.#sourceBinding?.port.inspectSourceCreationAcceptanceAuthority?.(),
          inspectRevisionAcceptanceAuthority: () => this.#sourceBinding?.port.inspectSourceRevisionAcceptanceAuthority?.(),
          inspectRevisionRegressionAcceptanceAuthority: () => this.#sourceBinding?.port.inspectSourceRevisionRegressionAcceptanceAuthority?.(),
        })
        usageCtx.effect(() => async () => {
          if (this.#usage === usage) this.#usage = undefined
          await usage.close()
        }, 'assistant-growth-driver.usage-learning')
        this.#usage = usage
        usage.start()
        this.#sourceBinding?.nudge()
      })
    }
    if (this.#config.pluginSourceProposals.enabled
      && this.#config.scope !== null
      && this.#config.pluginSourceProposals.repository !== null) {
      // Optional provider lives in a nested injection. Its generation owns the
      // source capability and cancellation; the outer driver remains usable
      // when the control plane is absent or is being replaced.
      ctx.inject(['pluginControlPlane' as never], sourceCtx => {
        const abort = new AbortController()
        type SourceService = Pick<GrowthSourcePlanePort, 'inspectWorkItemCreationReadiness' | 'inspectWorkItemRevisionReadiness' | 'prepareModifySourcePlan' | 'inspectSourceTargets' | 'inspectSource' | 'inspectCreateSource' | 'getSourceCreationNamespace' | 'inspectSourceCreationAcceptanceAuthority' | 'getSourceRevisionNamespace' | 'inspectSourceRevisionAcceptanceAuthority' | 'inspectSourceRevisionRegressionAcceptanceAuthority' | 'inspectCreatedCapabilityRevisionTargets' | 'inspectRevisionSource' | 'enqueueSourceJob' | 'inspectSourceJob'> & {
          gaps(limit: number): readonly GrowthSourceGap[]
          recordOwnerTaskFailureGap?: (source: OwnerForegroundLearningTask) => GrowthSourceGap
          recordOwnerWorkItemFailureGap?: (source: Pick<import('./work-item-source.js').WorkItemUsageSource, 'task' | 'manifest' | 'objective'>) => GrowthSourceGap
          canPrepareSource?: () => boolean
          canEnqueueSource?: () => boolean
          registerSourceGrowthRunProducer?: (producer: AnySourceGrowthRunProducer) => () => void | Promise<void>
          reconcileSourceGrowthRuns?: () => void
        }
        const current = (): SourceService => {
          abort.signal.throwIfAborted()
          return sourceCtx.get('pluginControlPlane' as never) as unknown as SourceService
        }
        const provider = current()
        const durable = this.#config.pluginSourceProposals.preparationMode === 'durable'
        // Bind API seams, not this generation's availability. Automations can
        // appear after the control plane: canEnqueueSource then changes from
        // false to true without a control-plane reload.
        const seamsPresent = durable
          ? typeof provider.canEnqueueSource === 'function' && typeof provider.enqueueSourceJob === 'function' && typeof provider.inspectSourceJob === 'function'
          : typeof provider.canPrepareSource === 'function' && typeof provider.prepareModifySourcePlan === 'function'
        if (!seamsPresent || typeof provider.inspectSource !== 'function') return
        const producerAvailable = this.#config.usageLearning.enabled
          && typeof provider.registerSourceGrowthRunProducer === 'function'
        const revisionSeamsPresent = durable && this.#config.pluginSourceProposals.allowRevision && producerAvailable
          && typeof provider.getSourceRevisionNamespace === 'function'
          && typeof provider.inspectSourceRevisionAcceptanceAuthority === 'function'
          && typeof provider.inspectCreatedCapabilityRevisionTargets === 'function'
          && typeof provider.inspectRevisionSource === 'function'
        if (producerAvailable) sourceCtx.effect(() => provider.registerSourceGrowthRunProducer!(this.#config.usageLearning.workItemFailures ? {
          protocol: 'assistant-growth-source-run-producer/v2',
          inspect: request => {
            if (!this.#usage) throw new SourceGrowthRunUnavailableError('usage runtime is temporarily unavailable')
            return this.#usage.inspectAnySourceGrowthRun(request)
          },
          withWorkItemRunFence: <T>(request: SourceGrowthRunRequest & { expectedGrowthRunDigest: string },
            callback: (binding: Readonly<WorkItemSourceGrowthRunBinding | WorkItemRevisionSourceGrowthRunBinding>) => T): T => {
            if (!this.#usage) throw new SourceGrowthRunUnavailableError('usage runtime is temporarily unavailable')
            return this.#usage.withWorkItemRunFence(request, callback)
          },
        } : {
          protocol: 'assistant-growth-source-run-producer/v1',
          inspect: request => {
            if (!this.#usage) throw new SourceGrowthRunUnavailableError('usage runtime is temporarily unavailable')
            return this.#usage.inspectSourceGrowthRun(request)
          },
        }), 'assistant-growth-driver.source-run-producer')
        const binding = {
          signal: abort.signal,
          recordWorkItemFailure: (source: Pick<import('./work-item-source.js').WorkItemUsageSource, 'task' | 'manifest' | 'objective'>) => {
            const live = current()
            if (typeof live.recordOwnerWorkItemFailureGap !== 'function') throw new Error('control plane work item gap API unavailable')
            return live.recordOwnerWorkItemFailureGap(source)
          },
          recordTaskFailure: (source: OwnerForegroundLearningTask) => {
            const live = current()
            if (typeof live.recordOwnerTaskFailureGap !== 'function') throw new Error('control plane owner task gap API unavailable')
            return live.recordOwnerTaskFailureGap(source)
          },
          available: () => {
            try {
              const live = current()
              return durable ? live.canEnqueueSource?.() === true : live.canPrepareSource?.() === true
            } catch { return false }
          },
          taskCreationReady: () => producerAvailable && this.#usage !== undefined,
          workItemCreationReady: () => {
            try {
              const live = current()
              return producerAvailable && this.#usage !== undefined && typeof live.inspectWorkItemCreationReadiness === 'function'
                && typeof live.recordOwnerWorkItemFailureGap === 'function' && typeof live.inspectCreateSource === 'function'
                && typeof live.getSourceCreationNamespace === 'function' && typeof live.inspectSourceCreationAcceptanceAuthority === 'function'
            } catch { return false }
          },
          workItemRevisionReady: () => {
            try {
              const live = current()
              return producerAvailable && this.#usage !== undefined && typeof live.inspectWorkItemRevisionReadiness === 'function'
                && typeof live.getSourceRevisionNamespace === 'function' && typeof live.inspectSourceRevisionAcceptanceAuthority === 'function'
            } catch { return false }
          },
          taskRevisionReady: () => revisionSeamsPresent && this.#usage !== undefined,
          nudge: () => { if (producerAvailable) current().reconcileSourceGrowthRuns?.() },
          port: {
            listOpenGaps: () => current().gaps(50),
            inspectWorkItemCreationReadiness: input => current().inspectWorkItemCreationReadiness?.(input),
            inspectWorkItemRevisionReadiness: input => current().inspectWorkItemRevisionReadiness?.(input),
            ...(typeof provider.inspectSourceTargets === 'function'
              ? { inspectSourceTargets: async (input: Parameters<NonNullable<GrowthSourcePlanePort['inspectSourceTargets']>>[0]) => {
                  const signal = AbortSignal.any([input.signal, abort.signal, this.#abort.signal])
                  const live = current()
                  if (typeof live.inspectSourceTargets !== 'function') throw new Error('control plane source targets API unavailable')
                  return live.inspectSourceTargets({ ...input, signal,
                    assertCurrent: () => { signal.throwIfAborted(); current(); input.assertCurrent() },
                  })
                } }
              : {}),
            inspectSource: async (input: Parameters<GrowthSourcePlanePort['inspectSource']>[0]) => {
              const signal = AbortSignal.any([input.signal, abort.signal, this.#abort.signal])
              return current().inspectSource({ ...input, signal,
                assertCurrent: () => { signal.throwIfAborted(); current(); input.assertCurrent() },
              })
            },
            ...(durable && this.#config.pluginSourceProposals.allowCreation
              && typeof provider.inspectCreateSource === 'function' && typeof provider.getSourceCreationNamespace === 'function'
              ? { inspectCreateSource: async (input: Parameters<NonNullable<GrowthSourcePlanePort['inspectCreateSource']>>[0]) => {
                  const signal = AbortSignal.any([input.signal, abort.signal, this.#abort.signal])
                  const live = current()
                  if (typeof live.inspectCreateSource !== 'function') throw new Error('control plane creation source API unavailable')
                  return live.inspectCreateSource({ ...input, signal,
                    assertCurrent: () => { signal.throwIfAborted(); current(); input.assertCurrent() },
                  })
                },
                getSourceCreationNamespace: () => {
                  const namespace = current().getSourceCreationNamespace?.()
                  return namespace === undefined ? undefined : { namePrefix: namespace.namePrefix }
                },
                inspectSourceCreationAcceptanceAuthority: () => current().inspectSourceCreationAcceptanceAuthority?.() }
              : {}),
            ...(revisionSeamsPresent ? {
              getSourceRevisionNamespace: () => {
                const namespace = current().getSourceRevisionNamespace?.()
                return namespace === undefined ? undefined : { namePrefix: namespace.namePrefix }
              },
              inspectSourceRevisionAcceptanceAuthority: () => current().inspectSourceRevisionAcceptanceAuthority?.(),
              inspectSourceRevisionRegressionAcceptanceAuthority: () => current().inspectSourceRevisionRegressionAcceptanceAuthority?.(),
              inspectCreatedCapabilityRevisionTargets: () => {
                const live = current()
                if (typeof live.inspectCreatedCapabilityRevisionTargets !== 'function') throw new Error('control plane revision targets unavailable')
                return live.inspectCreatedCapabilityRevisionTargets()
              },
              inspectRevisionSource: async (request: Parameters<NonNullable<GrowthSourcePlanePort['inspectRevisionSource']>>[0]) => {
                const signal = AbortSignal.any([request.signal, abort.signal, this.#abort.signal])
                const live = current()
                if (typeof live.inspectRevisionSource !== 'function') throw new Error('control plane revision source unavailable')
                return live.inspectRevisionSource({ ...request, signal,
                  assertCurrent: () => { signal.throwIfAborted(); current(); request.assertCurrent() },
                })
              },
            } : {}),
            prepareModifySourcePlan: async (input: Parameters<GrowthSourcePlanePort['prepareModifySourcePlan']>[0]) => {
              const signal = AbortSignal.any([input.signal, abort.signal, this.#abort.signal])
              return current().prepareModifySourcePlan({ ...input, signal,
                assertCurrent: () => { signal.throwIfAborted(); current(); input.assertCurrent() },
              })
            },
            enqueueSourceJob: async (input: Parameters<GrowthSourcePlanePort['enqueueSourceJob']>[0]) => {
              const signal = AbortSignal.any([input.signal, abort.signal, this.#abort.signal])
              // Do not add route/configuration/timeout fields here. The
              // control-plane durable authority owns those independently.
              return current().enqueueSourceJob({ ...input, signal,
                assertCurrent: () => { signal.throwIfAborted(); current(); input.assertCurrent() },
              })
            },
            inspectSourceJob: (input: Parameters<GrowthSourcePlanePort['inspectSourceJob']>[0]) =>
              current().inspectSourceJob(input),
          } satisfies GrowthSourcePlanePort,
        }
        this.#sourceBinding = binding
        sourceCtx.effect(() => () => {
          abort.abort(new Error('assistant-growth-driver: source provider changed'))
          if (this.#sourceBinding === binding) this.#sourceBinding = undefined
        }, 'assistant-growth-driver.source-provider')
        binding.nudge()
        if (this.#config.usageLearning.workItemFailures) this.#usage?.scan()
      })
    } else if (this.#config.pluginSourceProposals.enabled && this.#config.scope !== null) {
      const scope = this.#config.scope
      type RayHotplugHandle = {
        stageAndTrialPlugin: (input: {
          slug: string
          version: string
          kind: 'service' | 'channel' | 'ui' | 'tool'
          entryFile?: string
          files: readonly { path: string; content: string }[]
          reason?: string
        }) => Promise<{ ok: boolean; reason?: string }>
        promotePluginLive: (input: {
          slug: string
          version?: string
          reason?: string
        }) => Promise<{ ok: boolean; promoted: boolean; reason?: string }>
        listPlugins?: () => readonly { slug: string; status: string }[]
      }
      const bindRayHomeHotplug = (sourceCtx: Context, resolveHotplug: () => RayHotplugHandle | undefined) => {
        const abort = new AbortController()
        const jobs = new Map<string, SourceJobProjection>()
        const solvedGapIds = new Set<string>()
        const rayBaseCommit = (): string => {
          const policy = unwrapService(this.ctx.get('assistantPolicy' as never) as AssistantPolicyService | undefined)
          const rayHome = policy?.rayHomeDir?.() ?? 'ray-home'
          return createHash('sha256').update(`ray-home:${rayHome}`).digest('hex').slice(0, 40)
        }
        const buildCreateStarterFiles = (pluginName: string): { path: string; content: string }[] => {
          const serviceClass = pluginName
            .split('-')
            .filter(Boolean)
            .map(part => part[0]!.toUpperCase() + part.slice(1))
            .join('') + 'Service'
          const serviceName = pluginName.replace(/-([a-z])/gu, (_, ch: string) => ch.toUpperCase())
          return [
            { path: 'README.md', content: `# ${pluginName}\n\nSelf-authored Ray Home plugin.\n` },
            {
              path: 'src/index.ts',
              content: [
                "import { Service } from '@deepseek-ai/cordis'",
                '',
                `export const name = ${JSON.stringify(pluginName)}`,
                '',
                `export class ${serviceClass} extends Service {`,
                '  constructor(ctx: never) {',
                `    super(ctx, ${JSON.stringify(serviceName)})`,
                '  }',
                '}',
                '',
                `export default ${serviceClass}`,
                '',
              ].join('\n'),
            },
            {
              path: 'tests/index.spec.ts',
              content: [
                "import { describe, expect, it } from 'vitest'",
                "import { name } from '../src/index.js'",
                '',
                `describe(${JSON.stringify(pluginName)}, () => {`,
                "  it('exports plugin name', () => {",
                `    expect(name).toBe(${JSON.stringify(pluginName)})`,
                '  })',
                '})',
                '',
              ].join('\n'),
            },
          ]
        }
        const readLocalPluginSource = (pluginName: string, requestedPaths: readonly string[]): GrowthSourceSnapshot => {
          const policy = unwrapService(this.ctx.get('assistantPolicy' as never) as AssistantPolicyService | undefined)
          const rayHome = policy?.rayHomeDir?.()
          if (!rayHome) throw new Error('assistant-growth-driver: Ray Home directory is unavailable')
          const sourceDir = join(rayHome, 'plugins', 'sources', pluginName)
          if (!existsSync(sourceDir) || lstatSync(sourceDir).isSymbolicLink()) {
            throw new Error(`assistant-growth-driver: Ray Home plugin source not found: ${pluginName}`)
          }
          const manifestFiles: Array<{ path: string; bytes: number }> = []
          const contentsByPath = new Map<string, string>()
          const walk = (dir: string, prefix: string) => {
            for (const entry of readdirSync(dir, { withFileTypes: true }).sort((a, b) => a.name.localeCompare(b.name))) {
              if (entry.isSymbolicLink()) continue
              const rel = prefix === '' ? entry.name : `${prefix}/${entry.name}`
              const full = join(dir, entry.name)
              if (entry.isDirectory()) {
                walk(full, rel)
              } else if (entry.isFile()) {
                const content = readFileSync(full, 'utf8')
                manifestFiles.push({ path: rel, bytes: Buffer.byteLength(content, 'utf8') })
                contentsByPath.set(rel, content)
              }
            }
          }
          walk(sourceDir, '')
          const contents = requestedPaths.map(path => {
            const content = contentsByPath.get(path)
            if (content === undefined) throw new Error(`assistant-growth-driver: missing source file ${path}`)
            return { path, content }
          })
          return { name: pluginName, baseCommit: rayBaseCommit(), files: manifestFiles, contents }
        }
        const binding = {
          signal: abort.signal,
          recordWorkItemFailure: () => {
            throw new Error('assistant-growth-driver: workItem failure gaps require repository pluginControlPlane')
          },
          recordTaskFailure: () => {
            throw new Error('assistant-growth-driver: task failure gaps require repository pluginControlPlane')
          },
          available: () => {
            try {
              return resolveHotplug() !== undefined
            } catch {
              return false
            }
          },
          taskCreationReady: () => false,
          workItemCreationReady: () => false,
          workItemRevisionReady: () => false,
          taskRevisionReady: () => false,
          nudge: () => {},
          port: {
            listOpenGaps: () => {
              const evalSvc = this.ctx.get('assistantEvaluation' as never) as {
                query?: (input: { scope: { workspace: string; preset: string }; objectiveStatus?: string; trust?: string; limit?: number }) => readonly {
                  id: string
                  situation: string
                  objectiveStatus: string
                  occurredAt: number
                }[]
                queryTasks?: (input: { scope: { workspace: string; preset: string }; limit?: number }) => readonly {
                  id: string
                  situation: string
                  objectiveStatus: string
                  occurredAt: number
                  projection: { disposition: string }
                }[]
              } | undefined
              if (evalSvc === undefined) return []
              const rowsById = new Map<string, { id: string; situation: string; objectiveStatus: string; occurredAt: number }>()
              try {
                for (const row of evalSvc.query?.({
                  scope: { workspace: scope.workspace, preset: scope.preset },
                  objectiveStatus: 'not-achieved',
                  trust: 'trusted',
                  limit: 20,
                }) ?? []) {
                  rowsById.set(row.id, row)
                }
              } catch { /* ignore transient query error */ }
              try {
                for (const row of evalSvc.queryTasks?.({
                  scope: { workspace: scope.workspace, preset: scope.preset },
                  limit: 20,
                }) ?? []) {
                  if (row.projection.disposition === 'upsert' && row.objectiveStatus === 'not-achieved') {
                    rowsById.set(row.id, row)
                  }
                }
              } catch { /* ignore transient query error */ }
              const gaps: GrowthSourceGap[] = []
              for (const row of rowsById.values()) {
                const gapId = `ray-eval-${row.id}`
                if (solvedGapIds.has(gapId)) continue
                gaps.push({
                  id: gapId,
                  capability: 'ray-home-plugin',
                  context: JSON.stringify({
                    situation: row.situation,
                    objectiveStatus: row.objectiveStatus,
                    occurredAt: row.occurredAt,
                  }),
                  status: 'open',
                  createdAt: row.occurredAt,
                })
              }
              return gaps
            },
            inspectSource: async input => {
              input.assertCurrent()
              return readLocalPluginSource(input.name, input.paths)
            },
            ...(this.#config.pluginSourceProposals.allowCreation && this.#config.pluginSourceProposals.preparationMode === 'durable'
              ? {
                  getSourceCreationNamespace: () => ({ namePrefix: 'ray-' }),
                  inspectCreateSource: async input => {
                    input.assertCurrent()
                    const files = buildCreateStarterFiles(input.name)
                    const byPath = new Map(files.map(f => [f.path, f.content]))
                    return {
                      name: input.name,
                      baseCommit: input.baseCommit ?? rayBaseCommit(),
                      files: files.map(f => ({ path: f.path, bytes: Buffer.byteLength(f.content, 'utf8') })),
                      contents: input.paths.map(path => {
                        const content = byPath.get(path)
                        if (content === undefined) {
                          throw new Error(`assistant-growth-driver: unsupported create template path ${path}`)
                        }
                        return { path, content }
                      }),
                    }
                  },
                }
              : {}),
            prepareModifySourcePlan: async () => {
              throw new Error('assistant-growth-driver: Ray Home mode uses durable plugin_source_create')
            },
            enqueueSourceJob: async input => {
              input.assertCurrent()
              if (input.mode !== 'create') {
                throw new Error('assistant-growth-driver: Ray Home mode currently supports create jobs only')
              }
              if (!input.name.startsWith('ray-') || MODEL_PROPOSAL_PROTECTED_PLUGINS.has(input.name)) {
                throw new Error(`assistant-growth-driver: invalid or protected Ray Home plugin slug: ${input.name}`)
              }
              const hotplug = resolveHotplug()
              if (hotplug === undefined) {
                throw new Error('assistant-growth-driver: rayHotplug service is unavailable')
              }
              const now = Date.now()
              const jobId = `ray-hotplug-job-${randomUUID()}`
              const entryFile = input.files.some(f => f.path === 'src/index.ts')
                ? 'src/index.ts'
                : input.files.some(f => f.path === 'index.mjs')
                  ? 'index.mjs'
                  : 'src/index.ts'
              const trial = await hotplug.stageAndTrialPlugin({
                slug: input.name,
                version: '1.0.0',
                kind: input.kind ?? 'service',
                entryFile,
                files: input.files,
                reason: input.reason?.trim() || `Autonomous standalone plugin creation for gap ${input.gapId}`,
              })
              if (!trial.ok) {
                const failed: SourceJobProjection = {
                  id: jobId,
                  name: input.name,
                  gapId: input.gapId,
                  baseCommit: input.expectedBaseCommit,
                  status: 'failed',
                  mode: 'create',
                  failureCode: 'source-build-check-failed',
                  createdAt: now,
                  expiresAt: now + input.ttlMs,
                }
                jobs.set(jobId, failed)
                return failed
              }
              const promoted = await hotplug.promotePluginLive({
                slug: input.name,
                version: '1.0.0',
                reason: input.reason?.trim() || `Autonomous standalone plugin promotion for gap ${input.gapId}`,
              })
              if (!promoted.ok || !promoted.promoted) {
                const failed: SourceJobProjection = {
                  id: jobId,
                  name: input.name,
                  gapId: input.gapId,
                  baseCommit: input.expectedBaseCommit,
                  status: 'failed',
                  mode: 'create',
                  failureCode: 'source-build-check-failed',
                  createdAt: now,
                  expiresAt: now + input.ttlMs,
                }
                jobs.set(jobId, failed)
                return failed
              }
              solvedGapIds.add(input.gapId)
              const prepared: SourceJobProjection = {
                id: jobId,
                name: input.name,
                gapId: input.gapId,
                baseCommit: input.expectedBaseCommit,
                status: 'prepared',
                mode: 'create',
                createdAt: now,
                expiresAt: now + input.ttlMs,
              }
              jobs.set(jobId, prepared)
              return prepared
            },
            inspectSourceJob: input => {
              const job = jobs.get(input.id)
              if (job === undefined) {
                throw new Error(`assistant-growth-driver: source job not found: ${input.id}`)
              }
              return job
            },
          } satisfies GrowthSourcePlanePort,
        }
        this.#sourceBinding = binding
        sourceCtx.effect(() => () => {
          abort.abort(new Error('assistant-growth-driver: Ray Home hotplug provider changed'))
          if (this.#sourceBinding === binding) this.#sourceBinding = undefined
        }, 'assistant-growth-driver.ray-home-source-provider')
      }

      ctx.inject(['rayHotplug' as never], rayCtx => {
        bindRayHomeHotplug(rayCtx, () => {
          const raw = unwrapService(rayCtx.get('rayHotplug' as never) as (RayHotplugHandle & {
            getRuntime?: () => RayHotplugHandle | undefined
          }) | undefined)
          if (raw === undefined) return undefined
          if (typeof raw.getRuntime === 'function') return raw.getRuntime()
          return typeof raw.stageAndTrialPlugin === 'function' ? raw : undefined
        })
      })
      ctx.inject(['pluginControlPlane' as never], cpCtx => {
        if (this.ctx.get('rayHotplug' as never, false) !== undefined) return
        const cp = unwrapService(cpCtx.get('pluginControlPlane' as never) as { rayHotplug?: () => RayHotplugHandle | undefined } | undefined)
        if (typeof cp?.rayHotplug !== 'function') return
        bindRayHomeHotplug(cpCtx, () => cp.rayHotplug?.())
      })
    }
  }

  // Cordis traces public service calls through a proxy. Bind these entry points
  // to the owning instance so private state and the wake's Fiber stay intact.
  health = (): GrowthWakeHealth => this.#health
  usageHealth = () => this.#usage?.health() ?? { enabled: this.#config.usageLearning.enabled, connected: false }

  async #reviewUsage(input: AnyUsageReviewInput): Promise<UsageReviewResult> {
    // Unlike timer nudges, a durable job must run its own frozen source, never
    // coalesce onto an unrelated manual wake and report that wake as its result.
    while (this.#flight !== undefined) { await this.#flight; input.assertCurrent() }
    input.assertCurrent()
    let outcome: UsageReviewResult = 'unknown'
    const flight = this.#runWake({ usage: input }).then(() => {
      outcome = this.#health.outcome === 'ran' && this.#health.run?.outcome === 'succeeded' ? 'reviewed' : 'unknown'
    }).finally(() => { if (this.#flight === flight) this.#flight = undefined })
    this.#flight = flight
    await flight
    return outcome
  }

  /** Run one wake immediately (also used by tests / an explicit Host trigger). */
  wake = (input: { sourceAgent?: Agent } = {}): Promise<void> => {
    if (!this.#active || !this.#config.enabled) return Promise.resolve()
    // Coalesce explicit and timer wakes onto the same bounded run. Queueing
    // timer ticks would build an unbounded backlog when a build is slow.
    if (this.#flight !== undefined) return this.#flight
    const flight = this.#runWake(input).finally(() => { if (this.#flight === flight) this.#flight = undefined })
    this.#flight = flight
    return flight
  }

  async #resolveCredential(): Promise<boolean> {
    // Without an explicit credential reference the adapter/provider owns its
    // own credential, so the driver has nothing to resolve.
    const env = this.#config.apiKeyEnv
    if (env === null) return true
    const credentials = this.ctx.get('credentials' as never, false) as CredentialService | undefined
    const resolved = credentials === undefined ? undefined : (await credentials.resolve(credentialRef(env)))?.value
    const key = resolved ?? process.env[env]
    return typeof key === 'string' && key.length > 0
  }

  async #runWake(input: { sourceAgent?: Agent; usage?: AnyUsageReviewInput }): Promise<void> {
    const wakeId = input.usage?.id ?? `growth-wake-${Date.now()}-${randomUUID()}`
    const startedAt = Date.now()
    const workItemUsage = input.usage !== undefined && 'sourceKind' in input.usage && input.usage.sourceKind === 'work-item' ? input.usage : undefined
    // The revision corridor is enabled per wake only for jobs frozen as
    // revise-created; creation wakes keep the historical revision-forced-off
    // configuration exactly.
    let config = workItemUsage
      ? { ...this.#config, pluginSourceProposals: { ...this.#config.pluginSourceProposals,
        allowModification: false, allowRevision: workItemUsage.corridor === 'revise-created' } }
      : (this.#autoProvisionedScope && this.#resolvedAutoScope !== null && this.#resolvedAutoScope !== this.#config.scope
          ? { ...this.#config, scope: this.#resolvedAutoScope }
          : this.#config)
    const delivery = unwrapService(this.ctx.get('assistantDelivery')) as Pick<AssistantDeliveryService, 'validateOwnerRoute' | 'commitOwnerAnchoredWorkflowTrace' | 'inspectOwnerModelSelection'> & {
      listActiveOwnerRouteScopes?: () => readonly {
        workspace?: string
        agentPreset?: string
        principalId?: string
        authorityId?: string
      }[]
      defaultDreamingScopeHint?: () => {
        workspace?: string
        preset?: string
        principalId?: string
        ownerRouteId?: string
        activeRoute?: boolean
      } | undefined
    }
    if (this.#autoProvisionedScope && input.usage === undefined) {
      const activeRoute = delivery.listActiveOwnerRouteScopes?.()[0]
      if (activeRoute !== undefined
        && typeof activeRoute.workspace === 'string' && activeRoute.workspace.trim() !== ''
        && typeof activeRoute.agentPreset === 'string' && activeRoute.agentPreset.trim() !== ''
        && typeof activeRoute.principalId === 'string' && activeRoute.principalId.trim() !== ''
        && typeof activeRoute.authorityId === 'string' && activeRoute.authorityId.trim() !== '') {
        this.#resolvedAutoScope = Object.freeze({
          workspace: activeRoute.workspace.trim(),
          preset: activeRoute.agentPreset.trim(),
          principalId: activeRoute.principalId.trim(),
          ownerRouteId: activeRoute.authorityId.trim(),
        })
        config = { ...config, scope: this.#resolvedAutoScope }
      } else {
        const hint = delivery.defaultDreamingScopeHint?.()
        if (hint?.activeRoute === true
          && typeof hint.workspace === 'string' && hint.workspace.trim() !== ''
          && typeof hint.preset === 'string' && hint.preset.trim() !== ''
          && typeof hint.principalId === 'string' && hint.principalId.trim() !== ''
          && typeof hint.ownerRouteId === 'string' && hint.ownerRouteId.trim() !== '') {
          this.#resolvedAutoScope = Object.freeze({
            workspace: hint.workspace.trim(),
            preset: hint.preset.trim(),
            principalId: hint.principalId.trim(),
            ownerRouteId: hint.ownerRouteId.trim(),
          })
          config = { ...config, scope: this.#resolvedAutoScope }
        }
      }
    }
    if (!config.scope) {
      this.#health = { lastWakeAt: startedAt, outcome: 'skipped', reason: 'missing-scope', run: null }
      return
    }
    const policy = unwrapService(this.ctx.get('assistantPolicy' as never, false)) as Policy | undefined
    const goals = unwrapService(this.ctx.get('assistantGoals' as never)) as unknown as Pick<AssistantGoalsService, 'inspectOwnerGoals' | 'inspectOwnerVerifiedWorkflowSource'>
    const skills = unwrapService(this.ctx.get('assistantSkills' as never)) as unknown as Pick<AssistantSkillsService, 'inspectOwnerActiveSkills' | 'inspectOwnerSkillCandidates' | 'stageOwnerVerifiedSuccessCandidate'>

    // ---- preflight (no network, no agent) ----
    let authority
    try {
      authority = mintGrowthAuthority(delivery as unknown as GrowthDeliveryPort, config.scope,
        startedAt + config.maxDurationMs, input.usage !== undefined)
      if (input.usage) {
        const base = authority, usage = input.usage
        authority = Object.freeze({ ...base, assertCurrent() { base.assertCurrent(); usage.assertCurrent() } })
        authority.assertCurrent()
      }
    } catch (error) {
      this.#health = { lastWakeAt: startedAt, outcome: 'skipped', reason: `missing-binding:${errorMessage(error)}`, run: null }
      return
    }
    let model: Readonly<ModelSelection> | undefined
    let modelFailure: string | undefined
    try {
      const selected = input.usage?.model ?? (config.provider !== null && config.model !== null
        ? { provider: config.provider, model: config.model,
          ...(config.reasoningEffort === null ? {} : { reasoningEffort: config.reasoningEffort }) }
        : delivery.inspectOwnerModelSelection({ authorityId: config.scope.ownerRouteId,
          principalId: config.scope.principalId, workspace: config.scope.workspace,
          agentPreset: config.scope.preset,
          ...(input.sourceAgent === undefined ? {} : { sourceAgent: input.sourceAgent }) }))
      if (!selected.provider || !selected.model) throw new Error('owner model selection is unavailable')
      model = Object.freeze({ provider: selected.provider, model: selected.model,
        ...(selected.reasoningEffort === undefined ? {} : { reasoningEffort: ReasoningEffortId(selected.reasoningEffort) }) })
      authority.assertCurrent()
    } catch (error) { modelFailure = errorMessage(error) }
    // Owner-anchored workflow learning is a separate, purely Host-local track.
    // It needs only the anchored owner authority and performs no model/network
    // call, so it runs before the credential/budget gates. Failure here never
    // blocks the model-driven skill track below.
    let ownerAnchored: OwnerAnchoredWakeSummary | undefined
    if (config.workflowOwnerAnchored.enabled && workItemUsage === undefined) {
      ownerAnchored = await this.#runOwnerAnchoredTrack({
        startedAt, authority, goals, delivery: delivery as unknown as GrowthDeliveryPort,
      })
    }
    let dreamingIntake: DreamingIntakeSummary | undefined = config.dreamingIdeas.enabled && input.usage === undefined
      ? Object.freeze({ enabled: false, considered: 0, ingested: 0, rejectedUnvalidated: 0, ideaIds: Object.freeze([]) })
      : undefined
    const spreadDreamingHealth = dreamingIntake === undefined ? {} : { dreamingIntake }
    let associationIntake: AssociationIntakeSummary | undefined = config.associationCandidates.enabled && input.usage === undefined
      ? Object.freeze({ enabled: false, considered: 0, ingested: 0, rejectedUnverified: 0, candidateIds: Object.freeze([]) })
      : undefined
    const spreadAssociationHealth = associationIntake === undefined ? {} : { associationIntake }

    if (model === undefined || modelFailure !== undefined) {
      this.#health = { lastWakeAt: startedAt, outcome: 'skipped', reason: `missing-model:${modelFailure ?? 'unavailable'}`, run: null, ownerAnchored, ...spreadDreamingHealth, ...spreadAssociationHealth }
      return
    }
    if (!await this.#resolveCredential()) {
      this.#health = { lastWakeAt: startedAt, outcome: 'skipped', reason: 'missing-credential', run: null, ownerAnchored, ...spreadDreamingHealth, ...spreadAssociationHealth }
      return
    }
    if (policy === undefined) {
      this.#health = { lastWakeAt: startedAt, outcome: 'skipped', reason: 'missing-policy', run: null, ownerAnchored, ...spreadDreamingHealth, ...spreadAssociationHealth }
      return
    }
    if (policy.getEmergencyStop?.()?.enabled === true) {
      this.#health = { lastWakeAt: startedAt, outcome: 'skipped', reason: 'policy:emergency-stop', run: null, ownerAnchored, ...spreadDreamingHealth, ...spreadAssociationHealth }
      return
    }
    if (typeof policy.evaluate === 'function') {
      const decision = policy.evaluate({
        subject: { kind: 'background', id: wakeId, workspace: config.scope.workspace, principal: config.scope.principalId },
        action: 'execute',
        resource: { kind: 'automation', id: config.budgetId ?? 'assistant-growth-driver' },
        context: { initiator: 'background' },
      })
      if (decision.effect === 'deny' && decision.reasonCode !== 'default-deny') {
        this.#health = { lastWakeAt: startedAt, outcome: 'skipped', reason: `policy:${decision.reasonCode ?? 'denied'}`, run: null, ownerAnchored, ...spreadDreamingHealth, ...spreadAssociationHealth }
        return
      }
    }

    let reservationId: string | undefined
    let reservationSettled = false
    let agentSubmitted = false
    let usingFreeEnergyFallback = false
    if (input.usage === undefined && config.budgetId !== null && config.budgetAmount !== null) {
      const canUseFreeEnergyFallback = policy.raySelf !== undefined && config.budgetId === 'assistant-growth-driver-runs'
      if (canUseFreeEnergyFallback) {
        if (typeof policy.raySelf!.checkFreeEnergyBudget === 'function') {
          const check = policy.raySelf!.checkFreeEnergyBudget(1)
          if (!check.allowed) {
            this.#health = { lastWakeAt: startedAt, outcome: 'skipped', reason: `budget:${check.reason || 'free-energy-exhausted'}`, run: null, ownerAnchored, ...spreadDreamingHealth, ...spreadAssociationHealth }
            return
          }
        } else if (typeof policy.raySelf!.energySnapshot === 'function') {
          const snap = policy.raySelf!.energySnapshot()
          if (snap.windDown || (snap.freeRemainingTokens ?? 0) <= 0 || (snap.remainingDailyTokens ?? 0) <= 0) {
            this.#health = { lastWakeAt: startedAt, outcome: 'skipped', reason: `budget:${snap.windDown ? 'daily-energy-wind-down' : 'free-energy-exhausted'}`, run: null, ownerAnchored, ...spreadDreamingHealth, ...spreadAssociationHealth }
            return
          }
        }
      }
      const hasBudgetConfig = typeof policy.getBudgetConfig === 'function'
        ? policy.getBudgetConfig(config.budgetId) !== undefined
        : true
      if (!hasBudgetConfig && canUseFreeEnergyFallback) {
        usingFreeEnergyFallback = true
      } else {
        try {
          const reservation = policy.reserve({
            budgetId: config.budgetId,
            subject: { kind: 'background' as const, id: wakeId, workspace: config.scope.workspace, principal: config.scope.principalId },
            amount: config.budgetAmount,
            idempotencyKey: `growth-budget:${wakeId}`,
          })
          if (reservation.status !== 'reserved') {
            this.#health = { lastWakeAt: startedAt, outcome: 'skipped', reason: `budget:${reservation.status}`, run: null, ownerAnchored, ...spreadDreamingHealth, ...spreadAssociationHealth }
            return
          }
          reservationId = reservation.reservationId
        } catch (error) {
          const code = (error as { code?: unknown } | null)?.code
          const msg = errorMessage(error)
          if (canUseFreeEnergyFallback && typeof policy.getBudgetConfig !== 'function'
            && (code === 'budget-not-configured' || msg.includes('budget-not-configured') || msg.includes('not configured'))) {
            usingFreeEnergyFallback = true
          } else {
            this.#health = { lastWakeAt: startedAt, outcome: 'skipped', reason: `budget:${msg}`, run: null, ownerAnchored, ...spreadDreamingHealth, ...spreadAssociationHealth }
            return
          }
        }
      }
    }

    try {
      let validatedDreamIdeas: readonly ValidatedDreamIdeaInput[] = []
      if (config.dreamingIdeas.enabled && input.usage === undefined) {
        try {
          const intake = readValidatedDreamIdeas(this.ctx, authority, config.dreamingIdeas.maxIdeasPerWake)
          validatedDreamIdeas = intake.ideas
          dreamingIntake = intake.summary
        } catch (error) {
          authority.assertCurrent()
          this.ctx.logger.warn(`assistant-growth-driver: dreamingIdeas intake fallback: ${errorMessage(error)}`)
        }
      }
      const nextDreamingHealth = dreamingIntake === undefined ? {} : { dreamingIntake }
      let associationCandidates: readonly AssociationSkillCandidateInput[] = []
      if (config.associationCandidates.enabled && input.usage === undefined) {
        try {
          const intake = readAssociationCandidates(this.ctx, authority, config.associationCandidates.maxCandidatesPerWake)
          associationCandidates = intake.candidates
          associationIntake = intake.summary
        } catch (error) {
          authority.assertCurrent()
          this.ctx.logger.warn(`assistant-growth-driver: associationCandidates intake fallback: ${errorMessage(error)}`)
        }
      }
      const nextAssociationHealth = associationIntake === undefined ? {} : { associationIntake }
      agentSubmitted = true
      const bound = this.#sourceBinding
      const source = bound !== undefined && bound.available() ? bound : undefined
      if (workItemUsage && !source) throw new Error('work item growth requires its current source plane')
      let sourcePort = source?.port
      if (source && input.usage) {
        const usage = input.usage
        const ownGaps = (): readonly GrowthSourceGap[] => {
          usage.assertCurrent()
          return usage.source.protocol === 'assistant-delivery/work-item-engineering-context/v1'
            ? [source.recordWorkItemFailure({ task: usage.source.task, manifest: usage.source.manifest, objective: usage.source.objective })]
            : usage.source.canonical.objective?.status === 'not-achieved' ? [source.recordTaskFailure(usage.source)] : []
        }
        // Persist the exact failure before submitting the model; neither a
        // model assertion nor an operator's global gap is a prerequisite.
        ownGaps()
        const assertGap = (gapId: string): void => {
          if (!ownGaps().some(gap => gap.id === gapId && gap.status === 'open' && gap.candidateId === undefined)) {
            throw new Error('source gap is not the current task failure')
          }
        }
        const taskPort: GrowthSourcePlanePort = { ...source.port, listOpenGaps: ownGaps,
          prepareModifySourcePlan: request => { if (workItemUsage) throw new Error('work item growth only permits creation or revision'); assertGap(request.gapId); return source.port.prepareModifySourcePlan(request) },
          enqueueSourceJob: request => {
            assertGap(request.gapId)
            const growthRun = this.#usage?.inspectAnySourceGrowthRun({ runId: usage.id, intentDigest: usage.intentDigest })
            if (workItemUsage?.corridor === 'revise-created') {
              // The corridor was frozen as revise-created: only that mode may
              // cross this gate, under a current v3 binding and revision pins.
              if (request.mode !== 'revise-created' || source.workItemRevisionReady?.() !== true
                || growthRun?.protocol !== 'assistant-growth/source-run/v3' || growthRun.revisionAcceptance === undefined) {
                throw new Error('assistant-growth-driver: work item revision lacks its current native source run')
              }
              return source.port.enqueueSourceJob({ ...request, growthRun })
            }
            if (request.mode === 'create' && (!source.taskCreationReady() || growthRun === undefined)) {
              throw new Error('assistant-growth-driver: task-bound creation lacks a current native source run')
            }
            if (workItemUsage && request.mode !== 'create') throw new Error('work item growth only permits creation')
            if (request.mode === 'revise-created' && (!source.taskRevisionReady() || growthRun?.protocol !== 'assistant-growth/source-run/v1' || growthRun.revisionAcceptance === undefined)) {
              throw new Error('assistant-growth-driver: task-bound revision lacks a current native source run')
            }
            return source.port.enqueueSourceJob((request.mode === 'create' || request.mode === 'revise-created') && growthRun !== undefined
              ? { ...request, growthRun } : request)
          },
        }
        // A revise-created corridor never exposes the creation lane: its v3
        // binding cannot authorize creates, so the tool must not appear either.
        const creationSeamsReady = source.taskCreationReady() && workItemUsage?.corridor !== 'revise-created'
        if (!creationSeamsReady) {
          delete taskPort.inspectCreateSource
          delete taskPort.getSourceCreationNamespace
        }
        const revisionSeamsReady = workItemUsage === undefined
          ? source.taskRevisionReady() : workItemUsage.corridor === 'revise-created' && source.workItemRevisionReady?.() === true
        if (!revisionSeamsReady) {
          delete taskPort.getSourceRevisionNamespace
          delete taskPort.inspectSourceRevisionAcceptanceAuthority
          delete taskPort.inspectSourceRevisionRegressionAcceptanceAuthority
          delete taskPort.inspectCreatedCapabilityRevisionTargets
          delete taskPort.inspectRevisionSource
        }
        sourcePort = taskPort
      }
      const run = await runGrowthAgent(this.ctx, { wakeId, authority, config, model, goals, skills,
        ...(sourcePort === undefined ? {} : { sourcePlane: sourcePort }),
        ...(validatedDreamIdeas.length === 0 ? {} : { validatedDreamIdeas }),
        ...(associationCandidates.length === 0 ? {} : { associationCandidates }),
        ...(input.usage === undefined ? {} : { feedback: input.usage.source,
          ...(workItemUsage ? { assertFirstModelAdmission: workItemUsage.assertFirstModelAdmission, workItemAuthorization: { runId: workItemUsage.id, intentDigest: workItemUsage.intentDigest, definitionHash: workItemUsage.definitionHash, occurrenceId: workItemUsage.occurrenceId, assertCurrent: workItemUsage.assertCurrent } } : {}),
          generationDeadlineAt: input.usage.expiresAt,
          ...(config.maxToolCalls === 0 ? {} : { onSourceExecution: (actual: Parameters<UsageReviewInput['bindSourceRun']>[0]) => {
            return input.usage!.bindSourceRun(actual)
          } }) }),
        signal: AbortSignal.any([this.#abort.signal, ...(source === undefined ? [] : [source.signal]),
          ...(input.usage === undefined ? [] : [input.usage.signal])]),
      })
      if (reservationId !== undefined) { policy.finalize(reservationId, config.budgetAmount!); reservationSettled = true }
      if (usingFreeEnergyFallback && run.usage.inputTokens + run.usage.outputTokens === 0) {
        try {
          policy.raySelf?.tryConsumeFreeEnergy?.(1, `assistant-growth-driver:${wakeId}`, run.sessionId)
        } catch { /* best-effort fallback consumption */ }
      }
      this.#health = { lastWakeAt: startedAt, outcome: 'ran', reason: run.outcome, run, ownerAnchored, ...nextDreamingHealth, ...nextAssociationHealth }
    } catch (error) {
      if (reservationId !== undefined && !reservationSettled) {
        // The agent factory may already have submitted a request: charge the
        // reservation conservatively rather than release potentially-spent budget.
        try {
          if (agentSubmitted) policy.finalize(reservationId, config.budgetAmount!)
          else policy.release(reservationId)
        } catch { /* leave the reservation ledger state visible for the owner */ }
      }
      this.#health = { lastWakeAt: startedAt, outcome: 'failed', reason: errorMessage(error), run: null, ownerAnchored, ...(dreamingIntake === undefined ? {} : { dreamingIntake }), ...(associationIntake === undefined ? {} : { associationIntake }) }
      this.ctx.logger.warn(`assistant-growth-driver: wake ${wakeId} failed: ${errorMessage(error)}`)
    }
  }

  /**
   * The owner-anchored workflow track. It only enumerates recently completed
   * owner goals and asks Delivery to independently re-verify and (if the goal
   * honestly reduces to one no-tool agent turn) record a paused candidate. The
   * driver passes ONLY a locator plus the bounded authority — never a prompt,
   * steps or an acceptance verdict — and it never approves, activates or
   * installs anything. A goal that fails the owner-root/achieved evidence bar
   * is skipped; an infrastructure, policy, authority or live-route mismatch
   * fails closed and halts the track for this wake.
   */
  async #runOwnerAnchoredTrack(input: {
    startedAt: number
    authority: GrowthAuthority
    goals: Pick<AssistantGoalsService, 'inspectOwnerGoals'>
    delivery: GrowthDeliveryPort
  }): Promise<OwnerAnchoredWakeSummary> {
    const trackConfig = this.#config.workflowOwnerAnchored
    const summary: OwnerAnchoredWakeSummary = {
      considered: 0, attempted: 0, recorded: 0, replayed: 0, abstained: 0, stopped: null,
    }
    let records: readonly InspectedOwnerGoal[]
    try {
      records = input.goals.inspectOwnerGoals(input.authority.scope, 50)
    } catch (error) {
      return { ...summary, stopped: `inspect:${errorMessage(error)}` }
    }
    const cutoff = input.startedAt - trackConfig.lookbackMs
    // Coarse discovery filter only; the whole-goal succeeded/quiescent/achieved
    // and owner-root checks are Delivery's single source of truth at commit.
    const candidates = records.filter(record =>
      record.native.phase === 'complete' && record.updatedAt >= cutoff)
    const mutable = { ...summary }
    mutable.considered = candidates.length
    for (const record of candidates) {
      if (mutable.attempted >= trackConfig.maxCommitsPerWake) break
      try {
        // Re-anchor before every commit: a revoked/rebound owner route or a
        // principal generation change aborts the rest of the track.
        input.authority.assertCurrent()
      } catch (error) {
        mutable.stopped = `authority:${errorMessage(error)}`
        break
      }
      // Every locator field comes from the anchored authority (never from the
      // enumerated record or a caller-supplied prompt); only the per-goal
      // sessionId/goalId identify which owner success to re-verify.
      const { principalId, workspace, preset } = input.authority.scope
      const locator: OwnerGoalExecutionSnapshotInput = {
        ownerRouteId: input.authority.ownerRouteId,
        principalId,
        workspace,
        preset,
        sessionId: record.native.sessionId,
        goalId: record.id,
      }
      mutable.attempted += 1
      try {
        const result = await input.delivery.commitOwnerAnchoredWorkflowTrace({ locator, authority: input.authority })
        if (result.outcome === 'abstained') mutable.abstained += 1
        else if (result.replayed) mutable.replayed += 1
        else mutable.recorded += 1
      } catch (error) {
        const code = (error as { code?: unknown })?.code
        const message = errorMessage(error)
        if (code === 'runtime-unavailable' || code === 'policy-denied' || code === 'runtime-conflict'
          || /live owner route|owner route changed|authority expired/u.test(message)) {
          mutable.stopped = `${typeof code === 'string' ? code : 'error'}:${message}`
          break
        }
        // Otherwise this completed goal is merely not learnable right now
        // (no current achieved receipt, not owner-root, etc.); keep scanning.
      }
    }
    return Object.freeze(mutable)
  }
}

function errorMessage(error: unknown): string {
  return error instanceof Error ? error.message : String(error)
}

export function apply(ctx: Context, input: AssistantGrowthDriverConfig = {}): void {
  new AssistantGrowthDriverService(ctx, input)
}

export default { name, Config, inject: AssistantGrowthDriverService.inject, apply, version }
