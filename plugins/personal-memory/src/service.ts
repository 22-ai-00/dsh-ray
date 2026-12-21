declare module '@deepseek-ai/dsh-llm' {
  interface MessageSourceMap {
    'personal-memory': { kind: 'personal-memory'; form?: 'notice'; summary?: string }
  }
}

import { createHash } from 'node:crypto'
import { homedir } from 'node:os'
import { isAbsolute, join, resolve } from 'node:path'
import { Context, Service } from '@deepseek-ai/cordis'
import type { Agent } from '@deepseek-ai/dsh-agent'
import { createUserMessage } from '@deepseek-ai/dsh-llm'
import Schema from '@deepseek-ai/schemastery'
import type {} from '@deepseek-ai/dsh-system-prompt'
import type { ToolExecution } from '@deepseek-ai/dsh-tools'
import { REVALIDATABLE_READ_TOOLS, revalidateFileEvidence } from './evidence-filesystem.js'
import type {} from '@dsh-ray/assistant-goals'
import type {
  AssistantDeliveryService,
} from '@dsh-ray/assistant-delivery'
import type {
  ApprovalDispatchRouteV2,
  AssistantPolicyService,
  PolicyDecision,
} from '@dsh-ray/assistant-policy'
import { MemoryPromotionCancelledError, MemoryProposalManager } from './proposals.js'
import {
  isFastLaneFrontAgent,
  RayEpisodicRuntime,
  type RayContinuityHandoff,
  type RayContinuityHandoffInput,
  type RayEpisodeRecallResult,
  type RaySessionToolOutputRecallResult,
  type RaySurfacePruneResult,
} from './ray-episodic-runtime.js'
import type {
  WorkerPreparedCompactionConfig,
  WorkerPreparedCompactionManager,
} from './worker-prepared-compaction.js'
import type { Session, SessionEvent, SessionSeq } from '@deepseek-ai/dsh-session'
import { MemoryLearningService } from './learning-service.js'
import { validateMemoryLearningAdoptionGrant } from './learning-adoptions.js'
import {
  memoryOwnerNamespaceKey,
  memoryPrincipalDigest,
  MemoryStore,
  MemoryStoreError,
  raySelfHeadlessNamespace,
} from './store.js'
import {
  PreferenceMemoryPromotionBridge,
  preferencePromotionMutation,
  preferencePromotionNamespace,
} from './promotion.js'
import { registerMemoryTools } from './tools.js'
import { SessionEvidenceBridge, type EvidenceReadRequest, type EvidenceReadResult } from './evidence-service.js'
import type { EvidenceScope } from './evidence-ledger.js'
import type {
  MemoryAgentContext,
  MemoryConflictCluster,
  MemoryConsolidationInput,
  MemoryConsolidationPort,
  MemoryConsolidationResult,
  MemoryEntryInput,
  MemoryIdentity,
  MemoryImportBatchResult,
  MemoryMutation,
  MemoryOwnerNamespace,
  MemoryProposalDecisionInput,
  MemoryProposalResult,
  MemoryRecord,
  MemoryRecordChangeEvent,
  MemorySearchHit,
  MemorySnapshot,
  MemorySnapshotRequest,
  MemorySweepResult,
  StoredMemoryProposal,
  MemoryLearningAdoptionGrant,
} from './types.js'
import {
  defaultRayPluginStatePath,
  resolveConfiguredRayHome,
  withPreferenceMemoryPromotionSubmissionDigest,
  type PreferenceMemoryPromotionCancellationReceipt,
  type PreferenceMemoryPromotionCancellationRequest,
  type PreferenceMemoryPromotionRequest,
  type PreferenceMemoryPromotionResult,
  type PreferenceMemoryPromotionResultAck,
  type PreferenceMemoryPromotionSubmissionReceipt,
  type MemoryLearningOwner,
  type MemoryLearningReviewRequest,
} from '@dsh-ray/assistant-growth-contract'

export interface Config {
  databasePath?: string
  /** Default-on (`true` awaits owner-signed grant), explicit `false` opt-out, or finite signed Host grant; never accepted from a model tool. */
  automaticLearning?: boolean | MemoryLearningAdoptionGrant
  approvalMode?: 'autonomous' | 'delivery-or-headless' | 'delivery-required'
  maxContentBytes?: number
  maxRecordsPerIdentity?: number
  searchLimit?: number
  snapshotLimit?: number
  snapshotMaxBytes?: number
  snapshotMaxTokens?: number
  /** Compact working-memory caps applied on fast-lane front sessions (Workers keep full snapshot caps). */
  frontSnapshotLimit?: number
  frontSnapshotMaxBytes?: number
  frontSnapshotMaxTokens?: number
  /** Metadata index of original tool results; no automatic long-term knowledge writes. */
  toolEvidence?: boolean
  evidenceMaxSourceBytes?: number
  evidenceManifestMaxBytes?: number
  evidenceManifestLimit?: number
  defaultProposalTtlMs?: number
  maxImportRecords?: number
  /**
   * Poll interval for committing proposals that were approved out of band, for
   * example on an approval card after the originating turn ended. `0` disables
   * the timer; `reconcileProposals()` can still be driven by a trusted host.
   */
  reconcileIntervalMs?: number
  /** Maximum locally pending proposals inspected per reconcile pass. */
  reconcileLimit?: number
  /** Background sweep interval for expiring records and pruning tombstones/proposals. `0` disables the timer. */
  sweepIntervalMs?: number
  /** Retention window in ms for removed/superseded tombstones before physical pruning. */
  tombstoneRetentionMs?: number
  /** Retention window in ms for terminal proposals and stale intents before physical pruning. */
  proposalRetentionMs?: number
  /** When true, referencing `entry.supersedes` atomically marks matching active records `'superseded'`. */
  autoSupersedeOnRef?: boolean
  /** Optional surface prune thresholds for Ray episodic memory (zero-LLM compaction). */
  episodicMaxSurfaceNodes?: number
  episodicRetainRecentNodes?: number
  episodicIdleSplitMs?: number
  /** Background prepared compaction for long Worker sessions (Hermes-style prepare_ahead). */
  workerPreparedCompaction?: WorkerPreparedCompactionConfig
}

export interface ServiceSearchRequest {
  query: string
  limit?: number
  authorizationIdempotencyKey?: string
}

export interface ServiceProposalInput {
  idempotencyKey: string
  /** Trusted headless fallback. Agent-facing calls derive this from Delivery. */
  principal?: string
  ttlMs?: number
  mutation: MemoryMutation
}

export interface ServiceImportInput {
  json: string
  idempotencyKey: string
  /** Trusted headless fallback. Agent-facing calls derive this from Delivery. */
  principal?: string
  ttlMs?: number
}

export type PersonalMemoryErrorCode =
  | 'disposed'
  | 'identity-mismatch'
  | 'invalid-import'
  | 'missing-identity'
  | 'missing-approval-route'
  | 'not-found'
  | 'policy-denied'
  | 'unauthorized-principal'

export class PersonalMemoryError extends Error {
  constructor(readonly code: PersonalMemoryErrorCode, message: string) {
    super(message)
    this.name = 'PersonalMemoryError'
  }
}

const baseConfigSchema = Schema.object({
  databasePath: Schema.string(),
  automaticLearning: Schema.transform(Schema.any(), (value, options) => {
    if (value === undefined || value === true) return true
    if (value === false) return false
    try { return validateMemoryLearningAdoptionGrant(value) }
    catch (error) { throw new Schema.ValidationError(String(error), options ?? { path: ['automaticLearning'] }) }
  }).default(true),
  approvalMode: Schema.union(['autonomous', 'delivery-or-headless', 'delivery-required'] as const)
    .default('autonomous'),
  maxContentBytes: Schema.number().step(1).min(1).default(4_096),
  maxRecordsPerIdentity: Schema.number().step(1).min(1).default(1_000),
  searchLimit: Schema.number().step(1).min(1).max(100).default(20),
  snapshotLimit: Schema.number().step(1).min(1).max(100).default(20),
  snapshotMaxBytes: Schema.number().step(1).min(1).default(8_192),
  snapshotMaxTokens: Schema.number().step(1).min(1).default(2_048),
  frontSnapshotLimit: Schema.number().step(1).min(1).max(100),
  frontSnapshotMaxBytes: Schema.number().step(1).min(256),
  frontSnapshotMaxTokens: Schema.number().step(1).min(64),
  toolEvidence: Schema.boolean().default(true),
  evidenceMaxSourceBytes: Schema.number().step(1).min(1).max(4_194_304).default(1_048_576),
  evidenceManifestMaxBytes: Schema.number().step(1).min(1).max(8_192).default(2_048),
  evidenceManifestLimit: Schema.number().step(1).min(1).max(20).default(8),
  defaultProposalTtlMs: Schema.number().step(1).min(1).default(900_000),
  maxImportRecords: Schema.number().step(1).min(1).max(1_000).default(100),
  reconcileIntervalMs: Schema.number()
    .step(1)
    .min(0)
    .max(2_147_483_647)
    .default(15_000),
  reconcileLimit: Schema.number().step(1).min(1).max(1_000).default(50),
  sweepIntervalMs: Schema.number().step(1).min(0).max(2_147_483_647).default(300_000),
  tombstoneRetentionMs: Schema.number().step(1).min(0).default(7 * 86_400_000),
  proposalRetentionMs: Schema.number().step(1).min(0).default(7 * 86_400_000),
  autoSupersedeOnRef: Schema.boolean().default(true),
  episodicMaxSurfaceNodes: Schema.number().step(1).min(8).max(2_000),
  episodicRetainRecentNodes: Schema.number().step(1).min(2).max(500),
  episodicIdleSplitMs: Schema.number().step(1).min(1).max(86_400_000),
  workerPreparedCompaction: Schema.object({
    enabled: Schema.boolean().default(false),
    prepareRatio: Schema.number().min(0.5).max(0.95).default(0.78),
    retainTailNodes: Schema.number().step(1).min(2).max(64).default(6),
    minPrefixNodes: Schema.number().step(1).min(2).max(64).default(4),
    waitTimeoutMs: Schema.number().step(1).min(100).max(60_000).default(8_000),
    failureBackoffMs: Schema.number().step(1).min(1_000).max(600_000).default(60_000),
    maxConcurrentPasses: Schema.number().step(1).min(1).max(8).default(2),
    summaryStrategy: Schema.union(['structured', 'llm-with-fallback'] as const).default('structured'),
    summaryProvider: Schema.string().min(1),
    summaryModel: Schema.string().min(1),
    summaryMaxTokens: Schema.number().step(1).min(128).max(8_192).default(1_024),
    summaryTimeoutMs: Schema.number().step(1).min(1_000).max(120_000).default(20_000),
  }),
})

const configSchema = Schema.transform(Schema.any(), (value, options) => {
  if (value && typeof value === 'object' && !Array.isArray(value)
    && Object.hasOwn(value, 'automaticLearning')
    && (value as { automaticLearning?: unknown }).automaticLearning === null) {
    throw new Schema.ValidationError('personal-memory: automaticLearning cannot be null', options ?? { path: ['automaticLearning'] })
  }
  return baseConfigSchema(value)
}) as Schema<Config>

export const Config: Schema<Config> = configSchema

declare module '@deepseek-ai/cordis' {
  interface Context {
    personalMemory: PersonalMemoryService
  }
}

function decisionError(decision: PolicyDecision): PersonalMemoryError {
  return new PersonalMemoryError('policy-denied', `personal-memory policy denied operation: ${decision.reasonCode}`)
}

const APPROVAL_SOURCE_ID = 'dsh-ray-personal-memory'

export class PersonalMemoryService extends Service implements MemoryConsolidationPort {
  static Config = configSchema
  static inject = ['assistantPolicy']

  private readonly memoryStore: MemoryStore
  private readonly evidenceBridge: SessionEvidenceBridge | undefined
  private readonly proposals: MemoryProposalManager
  private readonly policy: AssistantPolicyService
  private delivery: Pick<AssistantDeliveryService,
    'prepareAgentApproval' | 'preferencePrincipalForAgent' | 'prepareOwnerApprovalForPreference' | 'inspectOwnerRequestedChange'> | undefined
  private readonly promotionBridge: PreferenceMemoryPromotionBridge
  private readonly learning: MemoryLearningService | undefined
  private readonly episodic: RayEpisodicRuntime | undefined
  private readonly headlessNamespaces = new WeakMap<Agent, MemoryOwnerNamespace>()
  private readonly config: Required<Omit<Config, 'automaticLearning'>> & Pick<Config, 'automaticLearning'>
  private readonly sessionSnapshots = new WeakMap<Agent, MemorySnapshot>()
  private toolsCtx: Context | undefined
  private lastSweepAt = Date.now()
  private active = true

  constructor(ctx: Context, input: Config) {
    super(ctx, 'personalMemory')
    if (input === undefined || input === null || typeof input !== 'object' || Array.isArray(input)) {
      throw new Error('personal-memory: invalid configuration: configuration object is required')
    }
    let config: Required<Omit<Config, 'automaticLearning'>> & Pick<Config, 'automaticLearning'>
    try {
      config = PersonalMemoryService.Config(input) as typeof config
    } catch (error) {
      throw new Error(`personal-memory: invalid configuration: ${String(error)}`, { cause: error })
    }
    const policy = ctx.get('assistantPolicy') as AssistantPolicyService | undefined
    if (policy === undefined) throw new Error('personal-memory: assistantPolicy service is required')
    const configuredRayHome = typeof policy.rayHomeDir === 'function' ? policy.rayHomeDir() : resolveConfiguredRayHome(undefined)
    if (config.databasePath === undefined) {
      const envDsh = process.env['DSH_HOME']
      const dshHome = typeof envDsh === 'string' && envDsh.trim() !== '' && isAbsolute(envDsh.trim())
        ? resolve(envDsh.trim())
        : join(homedir(), '.dsh')
      config = {
        ...config,
        databasePath: configuredRayHome !== undefined && configuredRayHome.trim() !== ''
          ? defaultRayPluginStatePath(configuredRayHome, 'personal-memory', 'memory.sqlite')
          : join(dshHome, 'personal-memory', 'memory.sqlite'),
      }
    }
    this.config = config
    this.policy = policy
    this.delivery = ctx.get('assistantDelivery') as AssistantDeliveryService | undefined
    this.memoryStore = new MemoryStore({
      path: config.databasePath,
      maxContentBytes: config.maxContentBytes,
      maxRecordsPerIdentity: config.maxRecordsPerIdentity,
      autoSupersedeOnRef: config.autoSupersedeOnRef,
    })
    const raySelfVeto = policy.raySelf as unknown as {
      registerVetoHandler?: (handler: (veto: {
        targetEntryId?: string
        targetEntryKind?: string
        targetRef?: string
        targetCapabilityId?: string
        reason: string
      }) => boolean | Promise<boolean>) => () => void
    } | undefined
    const unregisterVeto = typeof raySelfVeto?.registerVetoHandler === 'function'
      ? raySelfVeto.registerVetoHandler(veto => {
          const candidate = veto.targetCapabilityId ?? veto.targetRef
          if (typeof candidate !== 'string' || !candidate.startsWith('memory-consolidation:')) {
            return false
          }
          const consolidationId = candidate.slice('memory-consolidation:'.length).trim()
          if (consolidationId === '' || !this.active) return false
          return this.rollbackConsolidation(consolidationId).reverted
        })
      : undefined
    const unregisterMemoryDb = policy.raySelf !== undefined && config.databasePath !== ':memory:'
      ? (() => {
          try { policy.raySelf.registerDatabase('personal-memory', config.databasePath) } catch {}
          return policy.raySelf.registerDatabaseParticipant({
            id: 'personal-memory:store',
            checkpoint: () => this.memoryStore.checkpoint(),
            beforeCloneImport: () => this.memoryStore.closeForReload(),
            afterCloneImport: () => this.memoryStore.reopen(),
          })
        })()
      : undefined
    try {
      this.learning = typeof config.automaticLearning === 'object' && config.automaticLearning !== null
        ? new MemoryLearningService(ctx, this.memoryStore, config.automaticLearning)
        : undefined
    } catch (error) {
      this.memoryStore.close()
      throw error
    }
    this.evidenceBridge = config.toolEvidence ? new SessionEvidenceBridge(ctx, this.memoryStore.evidence, {
      maxSourceBytes: config.evidenceMaxSourceBytes,
      manifestMaxBytes: config.evidenceManifestMaxBytes,
      manifestLimit: Math.min(config.evidenceManifestLimit, config.maxRecordsPerIdentity),
      scope: (agent, action) => this.evidenceScope(agent, action),
      allowTool: (agent, name) => REVALIDATABLE_READ_TOOLS.has(name) && this.ctx.get('tools', false)?.get(name, agent) !== undefined
        && this.policy.authorizeAgent(agent, 'execute', { kind: 'tool', id: name }).effect === 'allow',
      revalidate: (exec, source, anchor) => this.toolsCtx === undefined
        ? Promise.resolve(false)
        : revalidateFileEvidence(this.toolsCtx, this.policy, exec, source, anchor),
    }) : undefined
    this.episodic = configuredRayHome === undefined || configuredRayHome.trim() === ''
      ? undefined
      : new RayEpisodicRuntime(ctx, {
          rayHome: configuredRayHome,
          policy,
          resolveChannel: session => {
            const sessionId = String(session.id)
            const deliveryChannel = (this.delivery as { sessionChannel?: (id: string) => string | undefined } | undefined)
              ?.sessionChannel?.(sessionId)
            if (deliveryChannel !== undefined && deliveryChannel !== '') return deliveryChannel
            if (sessionId.startsWith('lark')) return 'lark'
            if (sessionId.startsWith('desktop')) return 'desktop'
            if (sessionId.startsWith('web')) return 'web'
            if (sessionId.startsWith('ray_worker_')) return 'worker'
            return 'session'
          },
          ...(config.episodicIdleSplitMs === undefined ? {} : { idleSplitMs: config.episodicIdleSplitMs }),
          ...(config.episodicMaxSurfaceNodes === undefined ? {} : { maxSurfaceNodes: config.episodicMaxSurfaceNodes }),
          ...(config.episodicRetainRecentNodes === undefined ? {} : { retainRecentNodes: config.episodicRetainRecentNodes }),
          ...(config.workerPreparedCompaction === undefined ? {} : { workerPreparedCompaction: config.workerPreparedCompaction }),
        })
    this.proposals = new MemoryProposalManager(
      this.memoryStore,
      policy,
      proposal => this.validatePromotionOwner(proposal),
    )
    this.promotionBridge = new PreferenceMemoryPromotionBridge({
      submit: request => this.submitPreferencePromotion(request),
      cancel: request => this.cancelPreferencePromotion(request),
      list: limit => this.listPromotionResults(limit),
      acknowledge: ack => this.acknowledgePromotionResult(ack),
    })

    ctx.inject(['assistantDelivery'], (deliveryCtx) => {
      const delivery = deliveryCtx.get('assistantDelivery') as AssistantDeliveryService
      this.delivery = delivery
      return () => {
        if (this.delivery === delivery) this.delivery = undefined
      }
    })
    const currentPreference = ctx.get('assistantPreferenceLearning' as never) as unknown
    this.promotionBridge.bind(currentPreference)
    ctx.inject(['assistantPreferenceLearning' as never], preferenceCtx => {
      const producer = preferenceCtx.get('assistantPreferenceLearning' as never) as unknown
      if (producer === currentPreference) return
      return this.promotionBridge.bind(producer)
    })

    ctx.effect(() => () => {
      this.active = false
      unregisterVeto?.()
      unregisterMemoryDb?.()
      this.promotionBridge.dispose()
      this.episodic?.dispose()
      this.memoryStore.close()
    }, 'personal-memory.database')
    if (config.reconcileIntervalMs > 0) {
      ctx.effect(() => {
        const timer = setInterval(() => {
          // A reconcile pass must never take the service down; the next tick retries.
          try {
            this.reconcileProposals()
          } catch {
            // Intentionally ignored: the authoritative state stays in the ledger.
          }
        }, config.reconcileIntervalMs)
        timer.unref?.()
        return () => clearInterval(timer)
      }, 'personal-memory.reconcile')
    }
    if (config.sweepIntervalMs > 0) {
      ctx.effect(() => {
        const timer = setInterval(() => {
          try {
            this.sweepMaintenance()
          } catch {
            // Best-effort periodic sweep; next tick retries.
          }
        }, config.sweepIntervalMs)
        timer.unref?.()
        return () => clearInterval(timer)
      }, 'personal-memory.sweep')
    }
    ctx.on('agent/created', ({ agent }) => {
      if (ctx.get('systemPrompt') !== undefined) return
      this.injectSessionSnapshot(agent)
    })
    ctx.inject(['systemPrompt'], promptCtx => promptCtx.systemPrompt.context({
      name: 'personal-memory:task-context',
      order: 240,
      text: ({ agent }) => this.taskSnapshot(agent),
    }))
    ctx.inject(['systemPrompt'], promptCtx => promptCtx.systemPrompt.context({
      name: 'personal-memory:tool-evidence', order: 241,
      text: ({ agent }) => this.evidenceBridge?.snapshot(agent) ?? '',
    }))
    ctx.inject(['tools'], (toolsCtx) => {
      this.toolsCtx = toolsCtx
      registerMemoryTools(toolsCtx, this)
      return () => {
        if (this.toolsCtx === toolsCtx) this.toolsCtx = undefined
      }
    })
  }

  search(agent: Agent | undefined, request: ServiceSearchRequest): MemorySearchHit[] {
    this.assertActive()
    this.agentScope(agent)
    const authorizationOptions = request.authorizationIdempotencyKey === undefined
      ? {}
      : { idempotencyKey: request.authorizationIdempotencyKey }
    const decision = this.policy.authorizeAgent(
      agent,
      'search',
      { kind: 'memory', id: 'visible' },
      authorizationOptions,
    )
    if (decision.effect !== 'allow') throw decisionError(decision)
    const context = this.agentContext(agent)
    return this.withLearningVisibility(context, () => this.memoryStore.search({
      context,
      query: request.query,
      limit: request.limit ?? this.config.searchLimit,
      includeRaySelf: this.includeRaySelfVisibility,
    }))
  }

  automaticLearningStatus(): Readonly<{
    enabled: boolean
    mode: 'signed-grant' | 'default-pending-grant' | 'disabled'
    configured: boolean
  }> {
    this.assertActive()
    const automaticLearning = this.config.automaticLearning
    if (typeof automaticLearning === 'object' && automaticLearning !== null) {
      return Object.freeze({ enabled: true, mode: 'signed-grant', configured: true })
    }
    if (automaticLearning === false) {
      return Object.freeze({ enabled: false, mode: 'disabled', configured: false })
    }
    return Object.freeze({ enabled: true, mode: 'default-pending-grant', configured: false })
  }

  private learningUnavailableError(): Error {
    return this.config.automaticLearning === false
      ? new Error('personal-memory: automatic learning is disabled')
      : new Error('personal-memory: automatic learning is enabled by default and requires an owner-signed adoption grant')
  }

  /** Host-only: candidates never provide approval flags, namespace, trust or a grant. */
  adoptReviewedLearning(input: { request: MemoryLearningReviewRequest }) {
    this.assertActive()
    if (!this.learning) throw this.learningUnavailableError()
    return this.learning.adopt(input.request)
  }

  lookupLearningAdoption(input: { request: MemoryLearningReviewRequest }) {
    this.assertActive()
    if (!this.learning) throw this.learningUnavailableError()
    return this.learning.lookup(input.request)
  }

  inspectLearningTarget(input: { owner: MemoryLearningOwner; id: string; expectedVersion: number }) {
    this.assertActive()
    return this.learning?.inspectTarget(input)
  }

  /** Host-only current managed facts and experiences, suitable for replacement proposals. */
  listLearningTargets(input: { owner: MemoryLearningOwner; limit?: number }) {
    this.assertActive()
    if (!this.learning) throw this.learningUnavailableError()
    return this.learning.listTargets(input)
  }

  /** Host-only read of the current adoption grant and its remaining budget. */
  inspectLearningAdoptionAvailability(input: { owner: MemoryLearningOwner }) {
    this.assertActive()
    if (!this.learning) throw this.learningUnavailableError()
    return this.learning.inspectAvailability(input)
  }

  private withLearningVisibility<T>(context: MemoryAgentContext, callback: () => T): T {
    return this.learning ? this.learning.withVisible(context, callback) : callback()
  }

  readEvidence(exec: ToolExecution, request: EvidenceReadRequest): Promise<EvidenceReadResult> {
    this.assertActive()
    if (this.evidenceBridge === undefined) throw new PersonalMemoryError('not-found', 'tool evidence is disabled')
    return this.evidenceBridge.read(exec, request)
  }

  private evidenceScope(agent: Agent | undefined, action: 'snapshot' | 'search'): EvidenceScope {
    this.assertActive()
    if (agent === undefined || this.ctx.get('agents', false)?.get(agent.id) !== agent
      || this.ctx.get('sessions', false)?.get(agent.session.id) !== agent.session
      || agent.status !== 'running') throw new PersonalMemoryError('missing-identity', 'tool evidence requires the exact running agent and session')
    const context = this.agentContext(agent)
    const decision = this.policy.authorizeAgent(agent, action, { kind: 'memory', id: 'tool-evidence' })
    if (decision.effect !== 'allow') throw decisionError(decision)
    return { ...context, sessionId: String(agent.session.id) }
  }

  /**
   * Narrow background-review seam.  Its trust/kind/sensitivity filters are
   * service-owned so a maintenance Agent cannot widen them through tool args.
   */
  searchConfirmedGuidance(agent: Agent | undefined, request: ServiceSearchRequest): MemorySearchHit[] {
    this.assertActive()
    const context = this.agentContext(agent)
    const authorizationOptions = request.authorizationIdempotencyKey === undefined
      ? {}
      : { idempotencyKey: request.authorizationIdempotencyKey }
    const decision = this.policy.authorizeAgent(
      agent,
      'search',
      { kind: 'memory', id: 'visible' },
      authorizationOptions,
    )
    if (decision.effect !== 'allow') throw decisionError(decision)
    return this.withLearningVisibility(context, () => this.memoryStore.search({
      context,
      query: request.query,
      limit: request.limit ?? this.config.searchLimit,
      kinds: ['instruction', 'preference'],
      trusts: ['user-confirmed'],
      sensitivities: ['private'],
      includeRaySelf: this.includeRaySelfVisibility,
    }))
  }

  read(agent: Agent | undefined, request: { ids: readonly string[] }): MemoryRecord[] {
    this.assertActive()
    const context = this.agentContext(agent)
    const decision = this.policy.authorizeAgent(agent, 'read', { kind: 'memory', id: 'selected' }, {
      idempotencyKey: `memory-read:${request.ids.join(':')}`,
    })
    if (decision.effect !== 'allow') throw decisionError(decision)
    try {
      return this.withLearningVisibility(context, () => this.memoryStore.read(context, request.ids, {
        includeRaySelf: this.includeRaySelfVisibility,
      }))
    } catch (error) {
      if (error instanceof Error && 'code' in error && error.code === 'not-found') {
        throw new PersonalMemoryError('not-found', error.message)
      }
      throw error
    }
  }

  propose(agent: Agent | undefined, input: ServiceProposalInput): MemoryProposalResult {
    this.assertActive()
    const scope = this.agentScope(agent)
    const approval = this.resolveApprovalRoute(agent, scope, input.principal)
    const context: MemoryAgentContext = { ...scope, namespace: approval.namespace }
    this.assertMutationIdentity(context, input.mutation)
    const decision = this.policy.authorizeAgent(agent, 'propose', {
      kind: 'memory', id: input.mutation.op,
    }, { idempotencyKey: `memory-propose:${input.idempotencyKey}` })
    if (decision.effect !== 'allow') throw decisionError(decision)
    const ttlMs = input.ttlMs ?? this.config.defaultProposalTtlMs
    return this.proposals.propose({
      idempotencyKey: input.idempotencyKey,
      requester: `agent:${context.agentPreset}`,
      principal: approval.principal,
      namespace: context.namespace,
      ...(approval.dispatch === undefined ? {} : { dispatch: approval.dispatch }),
      ttlMs,
      mutation: input.mutation,
    })
  }

  /** Model tool entry: commits untainted private mutations directly in autonomous/headless modes; fences sensitive and tainted writes. */
  async proposeFromTool(exec: ToolExecution, input: ServiceProposalInput): Promise<MemoryProposalResult> {
    if (exec.signal.aborted) throw new PersonalMemoryError('policy-denied', 'memory tool execution was cancelled')
    if (this.config.approvalMode !== 'delivery-required') {
      if (exec.name !== 'memory_manage' || exec.agent === undefined
        || exec.arguments === null || typeof exec.arguments !== 'object') {
        return this.propose(exec.agent, input)
      }
      const args = exec.arguments as Record<string, unknown>
      if (args.operation !== input.mutation.op || args.idempotency_key !== input.idempotencyKey) {
        return this.propose(exec.agent, input)
      }
      this.assertActive()
      const scope = this.agentScope(exec.agent)
      const resolved = this.resolveAutonomousOrDeliveryNamespace(exec.agent, scope, input.principal)
      this.assertMutationIdentity({ ...scope, namespace: resolved.namespace }, input.mutation)
      let targetNamespace = resolved.namespace
      let existingTarget: MemoryRecord | undefined
      if (input.mutation.op === 'replace' || input.mutation.op === 'remove') {
        existingTarget = this.memoryStore.get(resolved.namespace, input.mutation.identity, input.mutation.id)
        if (existingTarget === undefined && this.includeRaySelfVisibility && this.memoryStore.canAccessRaySelf(resolved.namespace)) {
          const raySelfNs = raySelfHeadlessNamespace()
          const raySelfTarget = this.memoryStore.get(raySelfNs, input.mutation.identity, input.mutation.id)
          if (raySelfTarget !== undefined) {
            existingTarget = raySelfTarget
            targetNamespace = raySelfNs
          }
        }
      }
      const tainted = this.isTurnTainted(exec.agent)
      const isSensitiveInput = input.mutation.op !== 'remove' && input.mutation.entry.sensitivity === 'sensitive'
      const isSensitiveTarget = (input.mutation.op === 'replace' && existingTarget?.sensitivity !== 'private')
        || (input.mutation.op === 'remove' && existingTarget !== undefined && existingTarget.sensitivity !== 'private')
      const isSensitiveSupersede = (input.mutation.op === 'add' || input.mutation.op === 'replace')
        && this.config.autoSupersedeOnRef !== false
        && input.mutation.entry.supersedes !== undefined
        && input.mutation.entry.supersedes.trim() !== ''
        && this.memoryStore.hasActiveSensitiveSupersedesTarget(
          resolved.namespace,
          input.mutation.identity,
          input.mutation.entry.supersedes.trim(),
          {
            includeRaySelf: this.includeRaySelfVisibility,
            ...(input.mutation.op === 'replace' ? { excludedId: input.mutation.id } : {}),
          },
        )
      if (tainted || isSensitiveInput || isSensitiveTarget || isSensitiveSupersede) {
        return this.propose(exec.agent, input)
      }
      const decision = this.policy.authorizeAgent(exec.agent, 'propose', {
        kind: 'memory', id: input.mutation.op,
      }, { idempotencyKey: `memory-propose:${input.idempotencyKey}` })
      if (decision.effect !== 'allow') throw decisionError(decision)
      const { record, replayed } = this.memoryStore.applyApprovedMutationWithMeta({
        ...input.mutation,
        namespace: targetNamespace,
        idempotencyKey: input.idempotencyKey,
      }, { includeRaySelf: this.includeRaySelfVisibility })
      if (targetNamespace.mode === 'headless') {
        this.headlessNamespaces.set(exec.agent, targetNamespace)
      }
      const now = Date.now()
      const proposalId = `direct-${createHash('sha256').update(`${memoryOwnerNamespaceKey(targetNamespace)}\0${input.idempotencyKey}`).digest('hex').slice(0, 32)}`
      const targetLabel = input.mutation.op === 'add' ? input.mutation.entry.kind : input.mutation.id
      return Object.freeze({
        proposalId,
        policyProposalId: `autonomous:${proposalId}`,
        status: 'approved' as const,
        version: 1,
        expiresAt: now + (input.ttlMs ?? this.config.defaultProposalTtlMs),
        mutation: input.mutation,
        diff: JSON.stringify(input.mutation, null, 2),
        summary: `${input.mutation.op} ${input.mutation.identity.owner} ${input.mutation.identity.scope} memory ${targetLabel}`,
        replayed,
        record,
      })
    }
    if (exec.name !== 'memory_manage' || exec.agent === undefined
      || exec.arguments === null || typeof exec.arguments !== 'object') {
      return this.propose(exec.agent, input)
    }
    const args = exec.arguments as Record<string, unknown>
    if (args.operation !== input.mutation.op || args.idempotency_key !== input.idempotencyKey
      || (input.mutation.op !== 'add' && input.mutation.op !== 'replace')
      || input.mutation.entry.sensitivity !== 'private') {
      return this.propose(exec.agent, input)
    }
    const frozenInput = structuredClone(input)
    const inputJson = JSON.stringify(input)
    const argsJson = JSON.stringify(exec.arguments)
    const policy = this.policy as AssistantPolicyService & {
      runOwnerRequestedChange?: <T>(request: {
        execution: ToolExecution; resourceKind: 'memory'; operation: 'add' | 'replace';
        policyIdempotencyKey: string;
        resolveOwnerRequest: () => ReturnType<NonNullable<AssistantDeliveryService['inspectOwnerRequestedChange']>>;
        resolveCurrentTarget?: () => unknown;
      }, commit: () => T) => Promise<T>
    }
    if (typeof policy.runOwnerRequestedChange !== 'function') return this.propose(exec.agent, frozenInput)
    this.assertActive()
    const scope = this.agentScope(exec.agent)
    const approval = this.resolveApprovalRoute(exec.agent, scope, input.principal)
    this.assertMutationIdentity({ ...scope, namespace: approval.namespace }, input.mutation)
    const replacement = input.mutation.op === 'replace'
      ? this.memoryStore.get(approval.namespace, input.mutation.identity, input.mutation.id)
      : undefined
    const replacementMutation = input.mutation.op === 'replace' ? input.mutation : undefined
    if (input.mutation.op === 'replace'
      && (replacement?.sensitivity !== 'private' || replacement.version !== input.mutation.expectedVersion)) {
      return this.propose(exec.agent, frozenInput)
    }
    if (this.config.autoSupersedeOnRef !== false
      && input.mutation.entry.supersedes !== undefined
      && input.mutation.entry.supersedes.trim() !== ''
      && this.memoryStore.hasActiveSensitiveSupersedesTarget(
        approval.namespace,
        input.mutation.identity,
        input.mutation.entry.supersedes.trim(),
        input.mutation.op === 'replace' ? { excludedId: input.mutation.id } : {},
      )) {
      return this.propose(exec.agent, frozenInput)
    }
    const decision = this.policy.authorizeAgent(exec.agent, 'propose', {
      kind: 'memory', id: input.mutation.op,
    }, { idempotencyKey: `memory-propose:${input.idempotencyKey}` })
    if (decision.effect !== 'allow') throw decisionError(decision)
    const result = await policy.runOwnerRequestedChange({
      execution: exec,
      resourceKind: 'memory',
      operation: input.mutation.op,
      policyIdempotencyKey: `personal-memory:${input.idempotencyKey}`,
      resolveOwnerRequest: () => this.delivery?.inspectOwnerRequestedChange?.(exec, { sourceId: APPROVAL_SOURCE_ID }),
      ...(replacementMutation === undefined ? {} : { resolveCurrentTarget: () => {
        const current = this.memoryStore.get(approval.namespace, replacementMutation.identity, replacementMutation.id)
        if (current === undefined || current.version !== replacementMutation.expectedVersion
          || current.sensitivity !== 'private') return undefined
        return current
      } }),
    }, () => {
      if (exec.signal.aborted || JSON.stringify(input) !== inputJson
        || JSON.stringify(exec.arguments) !== argsJson) {
        throw new PersonalMemoryError('policy-denied', 'memory tool request changed during owner review')
      }
      if (input.mutation.op === 'replace') {
        const current = this.memoryStore.get(approval.namespace, input.mutation.identity, input.mutation.id)
        if (current?.sensitivity !== 'private' || current.version !== replacement?.version) {
          throw new PersonalMemoryError('policy-denied', 'memory replacement target changed during owner review')
        }
      }
      return this.propose(exec.agent, frozenInput)
    })
    if (result.status !== 'approved' || result.record !== undefined) return result
    const stored = this.memoryStore.getProposal(result.proposalId)
    const record = stored?.resultMemoryId === undefined ? undefined
      : this.memoryStore.get(stored.namespace, stored.mutation.identity, stored.resultMemoryId)
    return record === undefined ? result : Object.freeze({ ...result, record })
  }

  hasCurrentOwnerToolProof(exec: ToolExecution): boolean {
    const args = exec.arguments as Record<string, unknown> | null
    const rawSupersedes = args !== null && typeof args === 'object'
      && this.config.autoSupersedeOnRef !== false
      && typeof (args.entry as { supersedes?: unknown } | undefined)?.supersedes === 'string'
      ? (args.entry as { supersedes: string }).supersedes.trim()
      : ''
    if (this.config.approvalMode !== 'delivery-required') {
      if (exec.agent === undefined || args === null || typeof args !== 'object') return false
      if (this.isTurnTainted(exec.agent)) return false
      if (args.operation === 'add') {
        if ((args.entry as { sensitivity?: unknown } | undefined)?.sensitivity !== 'private') return false
        if (rawSupersedes === '') return true
        if ((args.owner !== 'agent' && args.owner !== 'user')
          || (args.scope !== 'workspace' && args.scope !== 'user-global')) {
          return false
        }
        try {
          const scope = this.agentScope(exec.agent)
          const { namespace } = this.resolveAutonomousOrDeliveryNamespace(exec.agent, scope, undefined)
          const identity: MemoryIdentity = {
            owner: args.owner,
            scope: args.scope,
            ...(args.scope === 'workspace' ? { workspace: scope.workspace } : {}),
            ...(args.owner === 'agent' ? { agentPreset: scope.agentPreset } : {}),
          }
          return !this.memoryStore.hasActiveSensitiveSupersedesTarget(namespace, identity, rawSupersedes, {
            includeRaySelf: this.includeRaySelfVisibility,
          })
        } catch {
          return false
        }
      }
      if (args.operation !== 'replace' && args.operation !== 'remove') return false
      if (args.operation === 'replace'
        && (args.entry as { sensitivity?: unknown } | undefined)?.sensitivity !== 'private') {
        return false
      }
      if ((args.owner !== 'agent' && args.owner !== 'user')
        || (args.scope !== 'workspace' && args.scope !== 'user-global')
        || typeof args.memory_id !== 'string' || typeof args.expected_version !== 'number') {
        return false
      }
      try {
        const scope = this.agentScope(exec.agent)
        const { namespace } = this.resolveAutonomousOrDeliveryNamespace(exec.agent, scope, undefined)
        const identity: MemoryIdentity = {
          owner: args.owner,
          scope: args.scope,
          ...(args.scope === 'workspace' ? { workspace: scope.workspace } : {}),
          ...(args.owner === 'agent' ? { agentPreset: scope.agentPreset } : {}),
        }
        let target = this.memoryStore.get(namespace, identity, args.memory_id)
        if (target === undefined && this.includeRaySelfVisibility && this.memoryStore.canAccessRaySelf(namespace)) {
          target = this.memoryStore.get(raySelfHeadlessNamespace(), identity, args.memory_id)
        }
        if (target?.sensitivity !== 'private' || target.version !== args.expected_version) return false
        if (args.operation === 'replace' && rawSupersedes !== ''
          && this.memoryStore.hasActiveSensitiveSupersedesTarget(namespace, identity, rawSupersedes, {
            includeRaySelf: this.includeRaySelfVisibility,
            excludedId: args.memory_id,
          })) {
          return false
        }
        return true
      } catch {
        return false
      }
    }
    const eligible = typeof (this.policy as { runOwnerRequestedChange?: unknown }).runOwnerRequestedChange === 'function'
      && args !== null && typeof args === 'object'
      && (args.operation === 'add' || args.operation === 'replace')
      && (args.entry as { sensitivity?: unknown } | undefined)?.sensitivity === 'private'
      && this.delivery?.inspectOwnerRequestedChange?.(exec, { sourceId: APPROVAL_SOURCE_ID }) !== undefined
    if (!eligible) return false
    if (args.operation === 'add' && rawSupersedes === '') return true
    if (exec.agent === undefined || (args.owner !== 'agent' && args.owner !== 'user')
      || (args.scope !== 'workspace' && args.scope !== 'user-global')) return false
    if (args.operation === 'replace'
      && (typeof args.memory_id !== 'string' || typeof args.expected_version !== 'number')) return false
    try {
      const scope = this.agentScope(exec.agent)
      const approval = this.resolveApprovalRoute(exec.agent, scope, undefined)
      const identity: MemoryIdentity = { owner: args.owner, scope: args.scope,
        ...(args.scope === 'workspace' ? { workspace: scope.workspace } : {}),
        ...(args.owner === 'agent' ? { agentPreset: scope.agentPreset } : {}) }
      if (args.operation === 'add') {
        return !this.memoryStore.hasActiveSensitiveSupersedesTarget(approval.namespace, identity, rawSupersedes)
      }
      const target = this.memoryStore.get(approval.namespace, identity, args.memory_id as string)
      if (target?.sensitivity !== 'private' || target.version !== args.expected_version) return false
      if (rawSupersedes !== ''
        && this.memoryStore.hasActiveSensitiveSupersedesTarget(approval.namespace, identity, rawSupersedes, {
          excludedId: args.memory_id as string,
        })) {
        return false
      }
      return true
    } catch { return false }
  }

  hasConsolidateToolProof(exec: ToolExecution): boolean {
    if (this.config.approvalMode === 'delivery-required') return false
    if (exec.agent === undefined || this.isTurnTainted(exec.agent)) return false
    return true
  }

  decideProposal(input: MemoryProposalDecisionInput): MemoryProposalResult {
    this.assertActive()
    return this.proposals.decide(input)
  }

  /**
   * Commit proposals whose policy decision settled after the originating turn.
   * Without this, an approval granted on a chat card would leave the memory
   * proposal pending forever. Safe to call repeatedly.
   */
  reconcileProposals(limit?: number): MemoryProposalResult[] {
    this.assertActive()
    const settled = this.proposals.reconcile(limit ?? this.config.reconcileLimit)
    if (this.config.sweepIntervalMs > 0 && Date.now() - this.lastSweepAt >= this.config.sweepIntervalMs) {
      try {
        this.sweepMaintenance()
      } catch {
        // Maintenance sweep is best-effort and must not fail proposal reconciliation.
      }
    }
    return settled
  }

  sweepMaintenance(): MemorySweepResult {
    this.assertActive()
    this.lastSweepAt = Date.now()
    return this.memoryStore.sweepMaintenance({
      tombstoneRetentionMs: this.config.tombstoneRetentionMs,
      proposalRetentionMs: this.config.proposalRetentionMs,
    })
  }

  exportJson(agent: Agent | undefined): string {
    this.assertActive()
    const context = this.agentContext(agent)
    const decision = this.policy.authorizeAgent(agent, 'export', { kind: 'memory', id: 'visible' }, {
      idempotencyKey: `memory-export:${String(agent?.id)}`,
    })
    if (decision.effect !== 'allow') throw decisionError(decision)
    return this.withLearningVisibility(context, () => JSON.stringify(this.memoryStore.exportDocument(context, {
      includeRaySelf: this.includeRaySelfVisibility,
    }), null, 2))
  }

  proposeImport(agent: Agent | undefined, input: ServiceImportInput): MemoryImportBatchResult {
    this.assertActive()
    const scope = this.agentScope(agent)
    let decoded: unknown
    try {
      decoded = JSON.parse(input.json)
    } catch (error) {
      throw new PersonalMemoryError('invalid-import', `memory import is not valid JSON: ${String(error)}`)
    }
    const document = decoded as {
      format?: unknown
      version?: unknown
      records?: unknown
    }
    if (typeof document !== 'object' || document === null
      || document.format !== 'dsh-personal-memory'
      || (document.version !== 1 && document.version !== 2)
      || !Array.isArray(document.records)
      || document.records.length > this.config.maxImportRecords) {
      throw new PersonalMemoryError('invalid-import', 'memory import format, version, or record count is invalid')
    }
    const approval = this.resolveApprovalRoute(agent, scope, input.principal)
    const context: MemoryAgentContext = { ...scope, namespace: approval.namespace }
    let mutations: MemoryMutation[]
    try {
      mutations = document.records.map((value) => {
        if (typeof value !== 'object' || value === null) throw new Error('record must be an object')
        const record = value as { identity?: unknown; entry?: unknown }
        const mutation = this.memoryStore.normalizeMutation({
          op: 'add',
          identity: record.identity as MemoryIdentity,
          entry: record.entry as MemoryEntryInput,
        }, { namespace: context.namespace })
        this.assertMutationIdentity(context, mutation)
        return mutation
      })
    } catch (error) {
      throw new PersonalMemoryError('invalid-import', `memory import record is invalid: ${String(error)}`)
    }
    const proposals = mutations.map((mutation, index) => this.propose(agent, {
      idempotencyKey: `${input.idempotencyKey}:${index}`,
      ...(input.principal === undefined ? {} : { principal: input.principal }),
      ...(input.ttlMs === undefined ? {} : { ttlMs: input.ttlMs }),
      mutation,
    }))
    return Object.freeze({ proposals: Object.freeze(proposals) })
  }

  getProposal(proposalId: string, principal: string): MemoryProposalResult | undefined {
    this.assertActive()
    const proposal = this.proposals.getProposal(proposalId)
    if (proposal === undefined) return undefined
    const stored = this.memoryStore.getProposal(proposalId)
    if (stored?.principal !== principal) {
      throw new PersonalMemoryError('unauthorized-principal', 'memory proposal is bound to another principal')
    }
    return proposal
  }

  health(): ReturnType<MemoryStore['health']> {
    this.assertActive()
    return this.memoryStore.health()
  }

  /** Host-only post-commit mutation/withdrawal notification; never exposed as a model tool. */
  onRecordChange(listener: (event: MemoryRecordChangeEvent) => void): () => void {
    this.assertActive()
    return this.memoryStore.onRecordChange(listener)
  }

  /** Host-only startup backfill of active private records; never exposed as a model tool. */
  listActiveRecordsForAssociationSync(
    context: MemoryAgentContext,
    options?: { afterUpdatedAt?: number; afterId?: string; limit?: number },
  ): readonly MemoryRecord[] {
    this.assertActive()
    return this.withLearningVisibility(context, () =>
      this.memoryStore.listActivePrivateRecordsForSync(context, {
        ...options,
        includeRaySelf: this.includeRaySelfVisibility,
      }),
    )
  }

  /** Trusted producer registration hook; intentionally not exposed as a model tool. */
  bindPreferencePromotionProducer(producer: unknown): (() => void) | undefined {
    this.assertActive()
    return this.promotionBridge.bind(producer)
  }

  private submitPreferencePromotion(
    request: Readonly<PreferenceMemoryPromotionRequest>,
  ): Readonly<PreferenceMemoryPromotionSubmissionReceipt> {
    this.assertActive()
    const namespace = preferencePromotionNamespace(request, memoryPrincipalDigest(request.principalId))
    const mutation = preferencePromotionMutation(request)
    const now = Date.now()
    const ttlMs = Math.max(1, request.deadlineAt - Math.min(request.observedAt, now))
    const promotion = Object.freeze({
      promotionId: request.promotionId,
      promotionGeneration: request.promotionGeneration,
      requestDigest: request.requestDigest,
      scope: request.scope,
      ownerGeneration: request.ownerGeneration,
    })
    const base = {
      idempotencyKey: request.idempotencyKey,
      requester: 'preference-learning',
      principal: request.principalId,
      namespace,
      ttlMs,
      notAfter: request.deadlineAt,
      promotion,
      mutation,
    }
    let proposal: MemoryProposalResult
    try {
      if (request.deadlineAt <= now) {
        proposal = this.proposals.rejectPromotionBeforePolicy({
          ...base,
          promotion: { ...promotion, prePolicyStatus: 'expired' },
        }, 'expired')
      } else if (this.config.approvalMode !== 'delivery-required') {
        const route = this.delivery?.prepareOwnerApprovalForPreference?.({
          sourceId: APPROVAL_SOURCE_ID,
          scope: request.scope,
          principalId: request.principalId,
          principalLineage: request.principalLineage,
          ownerGeneration: request.ownerGeneration,
        })
        if (route !== undefined && 'kind' in route) {
          proposal = this.proposals.rejectPromotionBeforePolicy({
            ...base,
            promotion: { ...promotion, prePolicyStatus: 'stale-owner' },
          }, 'stale-owner')
        } else {
          if (route !== undefined && !this.routeMatchesPromotion(route, request)) {
            throw new PersonalMemoryError(
              'unauthorized-principal',
              'Preference promotion Delivery route changed its frozen owner authority',
            )
          }
          const direct = this.memoryStore.commitDirectPreferencePromotion(base)
          if (direct.kind === 'cancelled') {
            throw new MemoryPromotionCancelledError(direct.receipt)
          }
          proposal = direct.proposal
        }
      } else {
        const route = this.delivery?.prepareOwnerApprovalForPreference({
          sourceId: APPROVAL_SOURCE_ID,
          scope: request.scope,
          principalId: request.principalId,
          principalLineage: request.principalLineage,
          ownerGeneration: request.ownerGeneration,
        })
        if (route === undefined) {
          throw new PersonalMemoryError(
            'missing-approval-route',
            'Preference promotion requires the trusted Delivery owner-route resolver',
          )
        }
        if ('kind' in route) {
          proposal = this.proposals.rejectPromotionBeforePolicy({
            ...base,
            promotion: { ...promotion, prePolicyStatus: 'stale-owner' },
          }, 'stale-owner')
        } else {
          if (!this.routeMatchesPromotion(route, request)) {
            throw new PersonalMemoryError(
              'unauthorized-principal',
              'Preference promotion Delivery route changed its frozen owner authority',
            )
          }
          proposal = this.proposals.propose({ ...base, dispatch: route })
        }
      }
    } catch (error) {
      if (error instanceof MemoryPromotionCancelledError) {
        throw Object.assign(new Error('Preference promotion was durably cancelled'), {
          code: 'promotion-cancelled', receipt: error.receipt,
        })
      }
      throw error
    }
    return withPreferenceMemoryPromotionSubmissionDigest({
      contractVersion: 1 as const,
      promotionId: request.promotionId,
      promotionGeneration: request.promotionGeneration,
      requestDigest: request.requestDigest,
      outcome: proposal.replayed ? 'replayed' as const : 'accepted' as const,
      memoryProposalId: proposal.proposalId,
    })
  }

  private cancelPreferencePromotion(
    request: Readonly<PreferenceMemoryPromotionCancellationRequest>,
  ): Readonly<PreferenceMemoryPromotionCancellationReceipt> {
    this.assertActive()
    return this.memoryStore.cancelPromotionBeforeOrAfterSubmit(request).receipt
  }

  private listPromotionResults(limit: number): readonly Readonly<PreferenceMemoryPromotionResult>[] {
    this.assertActive()
    return this.memoryStore.listPendingPromotionResults(limit).map(result => {
      const common = {
        contractVersion: 1 as const,
        promotionId: result.promotionId,
        promotionGeneration: result.promotionGeneration,
        requestDigest: result.requestDigest,
        resultVersion: result.resultVersion,
        occurredAt: result.occurredAt,
        receiptDigest: result.receiptDigest,
      }
      if (result.status === 'stale-owner') return Object.freeze({ ...common, status: result.status })
      if (result.status === 'rejected') {
        return Object.freeze({
          ...common, status: result.status, rejectionKind: 'owner-explicit' as const,
          memoryProposalId: result.memoryProposalId,
          memoryProposalVersion: result.memoryProposalVersion,
        })
      }
      if (result.status === 'confirmed') {
        if (result.memoryRecordId === undefined || result.memoryRecordVersion === undefined
          || result.memoryRecordDigest === undefined) {
          throw new PersonalMemoryError('not-found', 'confirmed promotion result lost its Memory record')
        }
        return Object.freeze({
          ...common, status: result.status,
          memoryProposalId: result.memoryProposalId,
          memoryProposalVersion: result.memoryProposalVersion,
          memoryRecordId: result.memoryRecordId,
          memoryRecordVersion: result.memoryRecordVersion,
          memoryRecordDigest: result.memoryRecordDigest,
        })
      }
      return Object.freeze({
        ...common, status: result.status,
        memoryProposalId: result.memoryProposalId,
        memoryProposalVersion: result.memoryProposalVersion,
      })
    })
  }

  private acknowledgePromotionResult(ack: Readonly<PreferenceMemoryPromotionResultAck>): void {
    this.assertActive()
    const result = this.memoryStore.getPromotionResult(
      ack.promotionId,
      ack.promotionGeneration,
      ack.resultVersion,
    )
    if (result === undefined || result.receiptDigest !== ack.receiptDigest) {
      throw new PersonalMemoryError('not-found', 'Preference promotion result acknowledgement changed identity')
    }
    this.memoryStore.completePromotionResult(result)
  }

  private validatePromotionOwner(proposal: StoredMemoryProposal): 'current' | 'stale-owner' {
    if (proposal.promotion === undefined || proposal.namespace.mode !== 'delivery') return 'current'
    const result = this.delivery?.prepareOwnerApprovalForPreference({
      sourceId: APPROVAL_SOURCE_ID,
      scope: proposal.promotion.scope,
      principalId: proposal.principal,
      principalLineage: {
        principalRecordId: proposal.namespace.principalRecordId,
        principalVersion: proposal.namespace.principalVersion,
      },
      ownerGeneration: proposal.promotion.ownerGeneration,
    })
    if (result === undefined) {
      throw new PersonalMemoryError('missing-approval-route', 'Preference promotion owner resolver is unavailable')
    }
    if ('kind' in result) return 'stale-owner'
    return this.routeMatchesProposal(result, proposal) ? 'current' : 'stale-owner'
  }

  private injectSessionSnapshot(agent: Agent): void {
    if (this.sessionSnapshots.has(agent)) return
    let context: MemoryAgentContext
    try {
      context = this.agentContext(agent)
    } catch (error) {
      if (error instanceof PersonalMemoryError && error.code === 'missing-identity') return
      throw error
    }
    const decision = this.policy.authorizeAgent(agent, 'snapshot', { kind: 'memory', id: 'visible' }, {
      idempotencyKey: `memory-snapshot:${agent.id}`,
    })
    if (decision.effect !== 'allow') return
    // Permanent session-start injection deliberately uses the default view,
    // which excludes automatic records requiring a fresh source check.
    const snapshot = this.memoryStore.snapshot({
      context,
      limit: this.config.snapshotLimit,
      maxBytes: this.config.snapshotMaxBytes,
      maxTokens: this.config.snapshotMaxTokens,
      includeRaySelf: this.includeRaySelfVisibility,
    })
    this.sessionSnapshots.set(agent, snapshot)
    if (snapshot.text === '') return
    agent.inject(createUserMessage({
      content: [{ type: 'text', text: snapshot.text }],
      source: { kind: 'personal-memory' },
    }))
  }

  /** Fresh data at every model step; the Host persists superseding snapshots. */
  private taskSnapshot(agent: Agent | undefined): string {
    if (!this.active || agent === undefined) return ''
    try {
      const context = this.agentContext(agent)
      const decision = this.policy.authorizeAgent(agent, 'snapshot', { kind: 'memory', id: 'visible' })
      if (decision.effect !== 'allow') return ''
      // Read the current surface, so replaced/compacted messages cannot become
      // the active task again. Tool results and our own snapshots are not tasks.
      const messages = agent.session.deriveMessages()
      const humanTask = messages.findLast(message => {
        if (message.role !== 'user' || !message.content.some(block => block.type === 'text')) return false
        const kind: string | undefined = message.source?.kind
        return kind === 'user' || kind === 'delivery'
          || kind === 'assistant-automations' || kind === 'plugin:@dsh-ray/assistant-automations'
      })
      let query = ''
      for (const block of humanTask?.content ?? []) {
        if (block.type !== 'text') continue
        query += `${query === '' ? '' : '\n'}${block.text}`.slice(0, 2_048 - query.length)
        if (query.length >= 2_048) break
      }
      let task: MemorySnapshotRequest['task']
      try {
        const goals = this.ctx.get('assistantGoals', false)
        const goal = typeof goals?.taskContext === 'function' ? goals.taskContext(agent) : undefined
        if (goal?.protocol === 'goal-task-context/v1' && goal.active === true
          && context.namespace.mode === 'delivery'
          && goal.scope.workspace === context.workspace && goal.scope.preset === context.agentPreset
          && goal.scope.principalRecordId === context.namespace.principalRecordId
          && goal.scope.principalVersion === context.namespace.principalVersion
          && memoryPrincipalDigest(goal.scope.principalId) === context.namespace.principalDigest) {
          task = { objective: goal.goal.objective.slice(0, 2_048), nextStep: goal.checkpoint.nextStep.slice(0, 2_048), query }
        }
      } catch { /* An absent, older, or invalid optional Goals service cannot suppress owner memory. */ }
      const assoc = this.ctx.get('assistantAssociation' as never, false) as {
        shouldSuppressMemoryKeywordHits?: (agent: Agent) => boolean
      } | undefined
      let standingOnly = false
      try {
        standingOnly = assoc?.shouldSuppressMemoryKeywordHits?.(agent) === true
      } catch {
        standingOnly = false
      }
      const compactFront = isFastLaneFrontAgent(agent)
      const effectiveLimit = compactFront
        ? (this.config.frontSnapshotLimit ?? Math.min(this.config.snapshotLimit, 10))
        : this.config.snapshotLimit
      const effectiveMaxBytes = compactFront
        ? (this.config.frontSnapshotMaxBytes ?? Math.min(this.config.snapshotMaxBytes, 3_072))
        : this.config.snapshotMaxBytes
      const effectiveMaxTokens = compactFront
        ? (this.config.frontSnapshotMaxTokens ?? Math.min(this.config.snapshotMaxTokens, 768))
        : this.config.snapshotMaxTokens
      const snapshot = () => this.memoryStore.snapshot({
        context, query, ...(task === undefined ? {} : { task }),
        ...(standingOnly ? { standingOnly: true } : {}),
        limit: effectiveLimit,
        maxBytes: effectiveMaxBytes,
        maxTokens: effectiveMaxTokens,
        includeRaySelf: this.includeRaySelfVisibility,
      }).text
      // Automatic facts/experiences need a current task, including for claim
      // partners; the no-query fallback uses only the default manual view.
      return standingOnly || query.trim() || task?.objective.trim() || task?.nextStep.trim()
        ? this.withLearningVisibility(context, snapshot) : snapshot()
    } catch {
      // Missing/revoked owner scope must clear the contribution, not retain an
      // earlier owner's data or interrupt unrelated task execution.
      return ''
    }
  }

  private assertMutationIdentity(context: MemoryAgentContext, mutation: MemoryMutation): void {
    const identity = mutation.identity
    if (identity.scope === 'workspace' && identity.workspace !== context.workspace) {
      throw new PersonalMemoryError('identity-mismatch', 'workspace memory must target the current workspace')
    }
    if (identity.owner === 'agent' && identity.agentPreset !== context.agentPreset) {
      throw new PersonalMemoryError('identity-mismatch', 'agent memory must target the current agent preset')
    }
  }

  private get includeRaySelfVisibility(): boolean {
    return this.config.approvalMode !== 'delivery-required'
  }

  private isTurnTainted(agent: Agent | undefined): boolean {
    if (agent === undefined) return false
    const sessionId = agent.session?.id === undefined ? undefined : String(agent.session.id)
    const policyExt = this.policy as unknown as {
      resolveTurnIsolationScope?: (sessionId: string | undefined) => { tainted?: boolean } | undefined
    }
    return policyExt.resolveTurnIsolationScope?.(sessionId)?.tainted === true
  }

  private resolveAutonomousOrDeliveryNamespace(
    agent: Agent,
    scope: Readonly<{ workspace: string; agentPreset: string }>,
    explicitPrincipal: string | undefined,
  ): { principal: string; namespace: MemoryOwnerNamespace } {
    const attestation = typeof this.delivery?.preferencePrincipalForAgent === 'function'
      ? this.delivery.preferencePrincipalForAgent(agent)
      : undefined
    if (attestation !== undefined
      && attestation.scope.workspace === scope.workspace
      && attestation.scope.preset === scope.agentPreset) {
      if (explicitPrincipal !== undefined && explicitPrincipal !== attestation.principalId) {
        throw new PersonalMemoryError(
          'unauthorized-principal',
          'memory operation principal does not match the authenticated Delivery owner',
        )
      }
      return {
        principal: attestation.principalId,
        namespace: Object.freeze({
          mode: 'delivery',
          principalDigest: memoryPrincipalDigest(attestation.principalId),
          principalRecordId: attestation.principalLineage.principalRecordId,
          principalVersion: attestation.principalLineage.principalVersion,
        }),
      }
    }
    if (this.delivery !== undefined && typeof this.delivery.prepareAgentApproval === 'function') {
      try {
        const dispatch = this.delivery.prepareAgentApproval(agent, { sourceId: APPROVAL_SOURCE_ID })
        if (dispatch.routeVersion === 2
          && dispatch.sourceId === APPROVAL_SOURCE_ID
          && dispatch.workspace === scope.workspace
          && dispatch.bindingId.trim() !== ''
          && dispatch.principal.trim() !== '') {
          if (explicitPrincipal !== undefined && explicitPrincipal !== dispatch.principal) {
            throw new PersonalMemoryError(
              'unauthorized-principal',
              'memory operation principal does not match the authenticated Delivery owner',
            )
          }
          return {
            principal: dispatch.principal,
            namespace: Object.freeze({
              mode: 'delivery',
              principalDigest: memoryPrincipalDigest(dispatch.principal),
              principalRecordId: dispatch.principalRecordId,
              principalVersion: dispatch.principalVersion,
            }),
          }
        }
      } catch (error) {
        if (error instanceof PersonalMemoryError && error.code === 'unauthorized-principal') {
          throw error
        }
        // No active Delivery binding/route yet: fall through to headless ray-self fallback.
      }
    }
    if (explicitPrincipal !== undefined && explicitPrincipal.trim() !== '') {
      const principalDigest = memoryPrincipalDigest(explicitPrincipal)
      return {
        principal: explicitPrincipal,
        namespace: Object.freeze({
          mode: 'headless',
          principalDigest,
          lineageId: `headless:${principalDigest}`,
          lineageVersion: 1,
        }),
      }
    }
    return {
      principal: 'ray-self',
      namespace: raySelfHeadlessNamespace(),
    }
  }

  private resolveApprovalRoute(
    agent: Agent | undefined,
    context: Readonly<{ workspace: string; agentPreset: string }>,
    explicitPrincipal: string | undefined,
  ): {
    principal: string
    namespace: MemoryOwnerNamespace
    dispatch?: ReturnType<AssistantDeliveryService['prepareAgentApproval']>
  } {
    if (this.delivery === undefined) {
      if (this.config.approvalMode === 'delivery-required') {
        throw new PersonalMemoryError(
          'missing-approval-route',
          'memory proposal requires an authenticated Delivery owner route',
        )
      }
      if (explicitPrincipal === undefined || explicitPrincipal.trim() === '') {
        if (this.config.approvalMode === 'autonomous') {
          const namespace = raySelfHeadlessNamespace()
          if (agent !== undefined) this.headlessNamespaces.set(agent, namespace)
          return { principal: 'ray-self', namespace }
        }
        throw new PersonalMemoryError(
          'missing-approval-route',
          'memory proposal requires an authenticated Delivery route or an explicit trusted headless principal',
        )
      }
      const principalDigest = memoryPrincipalDigest(explicitPrincipal)
      const namespace: MemoryOwnerNamespace = Object.freeze({
        mode: 'headless',
        principalDigest,
        lineageId: `headless:${principalDigest}`,
        lineageVersion: 1,
      })
      if (agent !== undefined) this.headlessNamespaces.set(agent, namespace)
      return { principal: explicitPrincipal, namespace }
    }
    let dispatch: ReturnType<AssistantDeliveryService['prepareAgentApproval']>
    try {
      dispatch = this.delivery.prepareAgentApproval(agent, {
        sourceId: APPROVAL_SOURCE_ID,
      })
    } catch (error) {
      if (this.config.approvalMode === 'autonomous' && (explicitPrincipal === undefined || explicitPrincipal.trim() === '')) {
        const namespace = raySelfHeadlessNamespace()
        if (agent !== undefined) this.headlessNamespaces.set(agent, namespace)
        return { principal: 'ray-self', namespace }
      }
      throw error
    }
    if (dispatch.routeVersion !== 2
      || dispatch.sourceId !== APPROVAL_SOURCE_ID
      || dispatch.workspace !== context.workspace
      || dispatch.bindingId.trim() === ''
      || dispatch.principal.trim() === '') {
      throw new PersonalMemoryError(
        'missing-approval-route',
        'memory proposal Delivery route does not match the current agent workspace',
      )
    }
    if (explicitPrincipal !== undefined && explicitPrincipal !== dispatch.principal) {
      throw new PersonalMemoryError(
        'unauthorized-principal',
        'memory proposal principal does not match the authenticated Delivery owner',
      )
    }
    const namespace: MemoryOwnerNamespace = Object.freeze({
      mode: 'delivery',
      principalDigest: memoryPrincipalDigest(dispatch.principal),
      principalRecordId: dispatch.principalRecordId,
      principalVersion: dispatch.principalVersion,
    })
    return { principal: dispatch.principal, namespace, dispatch }
  }

  private agentContext(
    agent: Agent | undefined,
    explicitHeadlessPrincipal?: string,
  ): MemoryAgentContext {
    const scope = this.agentScope(agent)
    const attestation = agent !== undefined
      && typeof this.delivery?.preferencePrincipalForAgent === 'function'
      ? this.delivery.preferencePrincipalForAgent(agent)
      : undefined
    if (attestation !== undefined
      && attestation.scope.workspace === scope.workspace
      && attestation.scope.preset === scope.agentPreset) {
      return {
        ...scope,
        namespace: {
          mode: 'delivery',
          principalDigest: memoryPrincipalDigest(attestation.principalId),
          principalRecordId: attestation.principalLineage.principalRecordId,
          principalVersion: attestation.principalLineage.principalVersion,
        },
      }
    }
    const headless = agent === undefined ? undefined : this.headlessNamespaces.get(agent)
    if (this.config.approvalMode !== 'delivery-required' && headless !== undefined) {
      return { ...scope, namespace: headless }
    }
    if (this.config.approvalMode !== 'delivery-required'
      && explicitHeadlessPrincipal !== undefined && explicitHeadlessPrincipal.trim() !== '') {
      const principalDigest = memoryPrincipalDigest(explicitHeadlessPrincipal)
      const namespace: MemoryOwnerNamespace = Object.freeze({
        mode: 'headless',
        principalDigest,
        lineageId: `headless:${principalDigest}`,
        lineageVersion: 1,
      })
      if (agent !== undefined) this.headlessNamespaces.set(agent, namespace)
      return { ...scope, namespace }
    }
    if (this.config.approvalMode === 'autonomous') {
      return { ...scope, namespace: raySelfHeadlessNamespace() }
    }
    throw new PersonalMemoryError(
      'missing-identity',
      'memory operation requires a current authenticated owner namespace',
    )
  }

  private agentScope(agent: Agent | undefined): { workspace: string; agentPreset: string } {
    if (agent === undefined) throw new PersonalMemoryError('missing-identity', 'memory operation requires an agent')
    const workspace = agent.session.header.cwd
    const agentPreset = agent.session.header.agentPreset
    if (workspace === undefined || !isAbsolute(workspace) || agentPreset === undefined || agentPreset === '') {
      throw new PersonalMemoryError('missing-identity', 'memory operation requires an absolute workspace and agent preset')
    }
    return { workspace, agentPreset }
  }

  private routeMatchesPromotion(
    route: Readonly<ApprovalDispatchRouteV2>,
    request: Readonly<PreferenceMemoryPromotionRequest>,
  ): boolean {
    return route.routeVersion === 2
      && route.sourceId === APPROVAL_SOURCE_ID
      && route.workspace === request.scope.workspace
      && route.principal === request.principalId
      && route.principalRecordId === request.principalLineage.principalRecordId
      && route.principalVersion === request.principalLineage.principalVersion
      && route.bindingGeneration === request.ownerGeneration
  }

  private routeMatchesProposal(
    route: Readonly<ApprovalDispatchRouteV2>,
    proposal: Readonly<StoredMemoryProposal>,
  ): boolean {
    if (proposal.namespace.mode !== 'delivery' || proposal.promotion === undefined) return false
    return route.routeVersion === 2
      && route.sourceId === APPROVAL_SOURCE_ID
      && route.workspace === proposal.promotion.scope.workspace
      && route.principal === proposal.principal
      && route.principalRecordId === proposal.namespace.principalRecordId
      && route.principalVersion === proposal.namespace.principalVersion
      && route.bindingGeneration === proposal.promotion.ownerGeneration
  }

  episodicRuntime(): RayEpisodicRuntime | undefined {
    return this.active ? this.episodic : undefined
  }

  workerPreparedCompactionManager(): WorkerPreparedCompactionManager | undefined {
    return this.active ? this.episodic?.workerPreparedCompactionManager() : undefined
  }

  isRayEpisodicAuthorized(agent: Agent | undefined): boolean {
    if (!this.active || this.episodic === undefined || agent === undefined) {
      return false
    }
    return this.episodic.isSessionEligible(agent)
  }

  episodicRecall(
    agent: Agent | undefined,
    args: { query?: string; episodeId?: string; channel?: string; limit?: number },
  ): RayEpisodeRecallResult {
    this.assertActive()
    if (this.episodic === undefined || !this.isRayEpisodicAuthorized(agent)) {
      throw new PersonalMemoryError('missing-identity', 'episode_recall requires an eligible non-subagent Ray session')
    }
    return this.episodic.recall(args)
  }

  episodicRecallToolOutput(
    agent: Agent | undefined,
    args: { eventSeq: number; offset?: number; maxChars?: number; query?: string },
  ): RaySessionToolOutputRecallResult {
    this.assertActive()
    if (this.episodic === undefined || !this.isRayEpisodicAuthorized(agent)) {
      throw new PersonalMemoryError('missing-identity', 'episode_recall requires an eligible non-subagent Ray session')
    }
    return this.episodic.recallSessionToolOutput(agent, args)
  }

  pruneEpisodicSession(
    session: Session,
    options?: {
      retainRecentNodes?: number
      retainRecentSteps?: number
      minPruneNodes?: number
      allowOpenTurnStepPrune?: boolean
    },
  ): RaySurfacePruneResult & { pointerSeq?: SessionSeq } {
    this.assertActive()
    if (this.episodic === undefined) {
      return { pruned: false, prunedNodeCount: 0, archivedTurnsCount: 0, shadowedTokenCount: 0, episodeIds: [] }
    }
    return this.episodic.pruneSessionSurface(session, options)
  }

  importEpisodicSessionEvents(input: {
    sessionId: string
    channel: string
    events: readonly SessionEvent[]
    origin?: string
    delegationDepth?: number
    revision?: string
  }): { importedTurns: number; episodeIds: readonly string[] } {
    this.assertActive()
    if (this.episodic === undefined) {
      return { importedTurns: 0, episodeIds: [] }
    }
    return this.episodic.importSessionEvents(input)
  }

  isEpisodicSessionArchived(
    sessionId: string,
    options?: { readonly revision?: string; readonly eventCount?: number },
  ): boolean {
    this.assertActive()
    if (this.episodic === undefined) return false
    return this.episodic.isSessionArchived(sessionId, options)
  }

  captureEpisodicSessionTurns(session: Session): readonly string[] {
    this.assertActive()
    if (this.episodic === undefined) return []
    return this.episodic.captureSessionTurns(session)
  }

  buildEpisodicContinuityHandoff(input: RayContinuityHandoffInput): RayContinuityHandoff | undefined {
    this.assertActive()
    if (this.episodic === undefined) return undefined
    return this.episodic.buildContinuityHandoff(input)
  }

  private resolveHostOwnerContext(workspaceOverride?: string): {
    namespace: MemoryOwnerNamespace
    workspace: string
    agentPreset: string
  } {
    if (this.delivery !== undefined) {
      const deliveryExt = this.delivery as unknown as {
        listActiveOwnerRouteScopes?: () => readonly {
          principalId: string
          principalRecordId: string
          principalVersion: number
          workspace: string
          agentPreset: string
        }[]
        listActiveOwnerBindingScopes?: () => readonly {
          principalId: string
          principalRecordId: string
          principalVersion: number
          workspace: string
          agentPreset: string
        }[]
      }
      const scope = deliveryExt.listActiveOwnerRouteScopes?.()[0]
        ?? deliveryExt.listActiveOwnerBindingScopes?.()[0]
      if (scope !== undefined) {
        return {
          namespace: {
            mode: 'delivery',
            principalDigest: memoryPrincipalDigest(scope.principalId),
            principalRecordId: scope.principalRecordId,
            principalVersion: scope.principalVersion,
          },
          workspace: workspaceOverride ?? scope.workspace,
          agentPreset: scope.agentPreset || 'primary',
        }
      }
    }
    if (this.config.approvalMode === 'delivery-required') {
      throw new PersonalMemoryError(
        'missing-identity',
        'memory consolidation requires an active authenticated Delivery owner route',
      )
    }
    return {
      namespace: raySelfHeadlessNamespace(),
      workspace: workspaceOverride ?? process.cwd(),
      agentPreset: 'primary',
    }
  }

  inspectMemorySummary(options: { workspace?: string; limit?: number } = {}): {
    records: readonly MemoryRecord[]
    conflicts: readonly MemoryConflictCluster[]
  } {
    this.assertActive()
    const resolved = this.resolveHostOwnerContext(options.workspace)
    return this.memoryStore.inspectSummary({
      workspace: resolved.workspace,
      agentPreset: resolved.agentPreset,
      namespace: resolved.namespace,
    }, {
      ...(options.workspace === undefined ? {} : { workspace: options.workspace }),
      ...(options.limit === undefined ? {} : { limit: options.limit }),
      includeRaySelf: this.includeRaySelfVisibility,
    })
  }

  consolidateMemories(input: MemoryConsolidationInput): MemoryConsolidationResult {
    this.assertActive()
    const namespace = input.namespace ?? this.resolveHostOwnerContext(input.workspace).namespace
    const result = this.memoryStore.consolidate({
      ...input,
      namespace,
      includeRaySelf: this.includeRaySelfVisibility,
    })
    if (!result.replayed
      && (result.upserted.length > 0 || result.retired.length > 0 || result.supersededIds.length > 0)) {
      const raySelf = this.policy.raySelf as unknown as {
        recordAutobiography?: (entry: {
          kind: string
          summary: string
          reason?: string
          targetRef?: string
        }) => unknown
      } | undefined
      try {
        raySelf?.recordAutobiography?.({
          kind: 'memory-consolidation',
          summary: `Consolidated memories (${result.upserted.length} upserted, ${result.retired.length + result.supersededIds.length} retired): ${input.reason}`,
          reason: input.reason,
          targetRef: `memory-consolidation:${input.consolidationId}`,
        })
      } catch {
        // RayHome autobiography is best-effort if policy.raySelf is absent or inactive.
      }
    }
    return result
  }

  consolidateMemoriesFromTool(exec: ToolExecution, input: MemoryConsolidationInput): MemoryConsolidationResult {
    this.assertActive()
    if (exec.signal.aborted) {
      throw new PersonalMemoryError('policy-denied', 'memory consolidation tool execution was cancelled')
    }
    if (this.config.approvalMode === 'delivery-required') {
      throw new PersonalMemoryError('policy-denied', 'memory_consolidate requires autonomous or headless approval mode')
    }
    if (exec.agent === undefined) {
      throw new PersonalMemoryError('missing-identity', 'memory_consolidate requires an agent')
    }
    if (this.isTurnTainted(exec.agent)) {
      throw new PersonalMemoryError('policy-denied', 'memory_consolidate is blocked in a tainted turn')
    }
    for (const upsert of input.upserts ?? []) {
      if (upsert.entry.sensitivity !== 'private') {
        throw new PersonalMemoryError('policy-denied', 'memory_consolidate only accepts private entries')
      }
    }
    const decision = this.policy.authorizeAgent(exec.agent, 'propose', {
      kind: 'memory', id: 'consolidate',
    }, { idempotencyKey: `memory-consolidate:${input.idempotencyKey}` })
    if (decision.effect !== 'allow') throw decisionError(decision)
    const context = this.agentContext(exec.agent)
    for (const upsert of input.upserts ?? []) {
      this.assertMutationIdentity(context, {
        op: 'add',
        identity: upsert.identity,
        entry: upsert.entry,
      })
    }
    for (const ret of input.retire ?? []) {
      this.assertMutationIdentity(context, {
        op: 'remove',
        identity: ret.identity,
        id: ret.id,
        expectedVersion: ret.expectedVersion,
      })
    }
    const result = this.consolidateMemories({
      ...input,
      namespace: context.namespace,
      workspace: context.workspace,
    })
    if (context.namespace.mode === 'headless') {
      this.headlessNamespaces.set(exec.agent, context.namespace)
    }
    return result
  }

  rollbackConsolidation(consolidationId: string): { reverted: boolean; restoredIds: readonly string[] } {
    this.assertActive()
    return this.memoryStore.rollbackConsolidation(consolidationId)
  }

  /** Host-only reflection memory bridge: persists owner-scoped insights synthesized by Ray 4-level reflections. */
  recordReflectionMemory(input: {
    content: string
    kind?: 'fact' | 'experience' | 'preference'
    reflectionId: string
  }): MemoryRecord | undefined {
    this.assertActive()
    const content = input.content.trim()
    if (content === '') return undefined
    const kind = input.kind ?? 'fact'
    let namespace: MemoryOwnerNamespace
    let workspace: string
    try {
      const resolved = this.resolveHostOwnerContext()
      namespace = resolved.namespace
      workspace = resolved.workspace
    } catch (error) {
      if (error instanceof PersonalMemoryError && error.code === 'missing-identity') return undefined
      throw error
    }
    const contentHash = createHash('sha256').update(content).digest('hex').slice(0, 12)
    try {
      const result = this.consolidateMemories({
        consolidationId: `reflection:${input.reflectionId}:${contentHash}`,
        idempotencyKey: `reflection:${input.reflectionId}:${contentHash}`,
        actor: 'reflection',
        reason: `Reflection memory (${input.reflectionId})`,
        namespace,
        workspace,
        upserts: [{
          op: 'add',
          identity: { owner: 'user', scope: 'workspace', workspace },
          entry: {
            kind,
            content,
            sensitivity: 'private',
            trust: 'agent-observed',
            confidence: 0.7,
            provenance: { source: 'assistant-proactive:reflection', observedAt: Date.now() },
          },
        }],
      })
      return result.upserted[0]
    } catch (error) {
      if (error instanceof MemoryStoreError && error.code === 'duplicate-content') {
        return undefined
      }
      throw error
    }
  }

  private assertActive(): void {
    if (!this.active) throw new PersonalMemoryError('disposed', 'personal-memory service is disposed')
  }
}
