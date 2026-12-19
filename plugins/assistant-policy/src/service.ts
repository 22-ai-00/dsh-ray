import { homedir } from 'node:os'
import { isAbsolute, join } from 'node:path'
import { Buffer } from 'node:buffer'
import { createHash, randomUUID } from 'node:crypto'
import { Context, Service } from '@deepseek-ai/cordis'
import type { Agent } from '@deepseek-ai/dsh-agent'
import type { PermissionPresetService } from '@deepseek-ai/dsh-permission-presets'
import type { Session } from '@deepseek-ai/dsh-session'
import Schema from '@deepseek-ai/schemastery'
import type { PreToolDecision, ToolDefinition, ToolExecution, ToolGuard } from '@deepseek-ai/dsh-tools'
import type { ApprovalRequest } from '@deepseek-ai/dsh-user-approval'
import {
  defaultRayPluginStatePath,
  formatCapabilityAbApprovalTarget,
  isMcpResourceToolName,
  isMcpToolName,
  isProtectedHotplugSpineOrKernelId,
  normalizeKernelExtraWritableRoots,
  verifyHotplugAdmissionReceipt,
  type McpServerPolicy,
  type RayHotplugAdmissionReceipt,
  type TaintSourceKind,
  type TurnIsolationScope,
  type TurnIsolationScopeProvider,
} from '@dsh-ray/assistant-growth-contract'
import { isAutoReviewEscalation, registerAutoReviewAnswerer, type AutoReviewConfig } from './auto-review.js'
import { reviewOwnerRequestDetailed, type OwnerRequestReviewResult } from './owner-request-review.js'
import { HumanApprovalRouter, type HumanApprovalAnswerer } from './approval-routing.js'
import {
  approvalPermissionFingerprint,
  approvalPermissionStateOf,
  getApprovalReviewer,
  hasNativeAutoSelection,
  setApprovalReviewer,
} from './approval-reviewer.js'
import { registerApprovalReviewerSessionEvent } from './session-event-registration.js'
import {
  SessionTaintLedger,
  classifyToolCallTaintSource,
  type SessionTaintSnapshot,
} from './session-taint.js'
import {
  intersectTrustedReadOnlyTools,
  isTrustedReadOnlyMcpTool,
  resolveEffectiveMcpServerPolicy,
  resolveMcpResourceServerArg,
  resolveMcpServerName,
} from './mcp-policy.js'
import {
  AUTO_REVIEW_APPROVAL_REASON,
  HUMAN_APPROVAL_REASON,
  WRITE_TOOLS,
  classifyToolRisk,
  extractWriteToolTargets,
  isWriteToolContainedInWorkspace,
} from './tool-risk.js'
import { compilePolicy, evaluatePolicy, matchesRuleScope } from './evaluator.js'
import { CapabilityCatalogService, extractSelectionFromAgent } from './capability-catalog.js'
import { RayHomeRuntime, resolveConfiguredRayHome } from './ray-home-runtime.js'
import {
  PolicyLedger,
  PolicyLedgerError,
  type ApprovalDecisionInput,
  type ApprovalDispatchResult,
  type ApprovalDispatchSnapshot,
  type ApprovalProposalInput,
  type ApprovalProposalLookupInput,
  type ApprovalProposalRecoveryInput,
  type ApprovalProposalRecoveryResult,
  type ApprovalDispatchRouteV2,
  type ApprovalProposalRouteStates,
  type ApprovalProposalResult,
  type AuditEvent,
  type BudgetReservationInput,
  type BudgetReservationResult,
  type ApprovalProposalSnapshot,
  type EmergencyStopState,
  type LeaseState,
  type PendingApprovalProposalSnapshot,
  type PreDispatchRollbackInput,
  type StatefulAuthorizationInput,
} from './ledger.js'
import { createShellTruncationPostExecuteHandler } from './shell-truncation.js'
import type {
  CompiledPolicy,
  PolicyDecision,
  PolicyEvaluationState,
  PolicyInitiator,
  PolicyLease,
  PolicyRequest,
  PolicyResource,
  PolicyRule,
  PolicySensitivity,
  PolicySubject,
} from './types.js'

export interface PolicyBudgetConfig {
  id: string
  metric: string
  limit: number
  periodMs: number
  scope: 'global' | 'subject' | 'workspace'
}

export interface Config {
  databasePath?: string
  rayHome?: string | false
  toolDefaultEffect?: 'deny' | 'allow'
  autoReview?: AutoReviewConfig
  rules?: PolicyRule[]
  budgets?: PolicyBudgetConfig[]
  proposalMaintenanceIntervalMs?: number
  extraWritableRoots?: string[]
  capabilityCatalog?: boolean
  mcpServers?: Record<string, McpServerPolicy>
}

export interface PolicyBudgetReservationInput {
  budgetId: string
  subject: PolicySubject
  amount: number
  idempotencyKey: string
}

export interface AuthorizationOptions {
  idempotencyKey?: string
  auditDetails?: unknown
  destination?: string
  sensitivity?: PolicySensitivity
  estimatedCostMicros?: number
  commitDigest?: string
  predecessorDigest?: string
  lease?: PolicyLease
}

export interface PrincipalAuthorizationOptions extends AuthorizationOptions {
  /** Must equal the principal Delivery bound to this Agent; budgets are charged in its own partition. */
  principal: string
}

export interface PolicyPreDispatchRollbackInput extends PreDispatchRollbackInput {
  readonly auditDetails?: unknown
}

/** Ledger scope of a principal-partitioned budget. Disjoint from global/subject/workspace scopes. */
export function principalPartitionScope(baseScope: string, principal: string): string {
  return `principal-partition/v1:${JSON.stringify([baseScope, principal])}`
}

function validPartitionPrincipal(value: unknown): value is string {
  if (typeof value !== 'string' || value.length === 0 || Buffer.byteLength(value, 'utf8') > 256) return false
  for (let index = 0; index < value.length; index++) {
    const code = value.charCodeAt(index)
    if (code < 0x20 || code === 0x7f) return false
  }
  return true
}

export interface AssistantPolicyServiceOptions {
  now?: () => number
}

export interface OwnerRequestedChangeContext {
  readonly route: ApprovalDispatchRouteV2
  readonly text: string
  readonly receiptDigest: string
}

export interface OwnerRequestedChangeInput {
  readonly execution: ToolExecution
  readonly resourceKind: 'memory' | 'wiki'
  readonly operation: 'add' | 'replace' | 'create' | 'update'
  readonly policyIdempotencyKey: string
  readonly resolveOwnerRequest: () => Readonly<OwnerRequestedChangeContext> | undefined
  /** Host-owned current record/page snapshot for replace and update. */
  readonly resolveCurrentTarget?: () => unknown
}

interface OwnerRequestedScope {
  readonly key: string
  readonly route: ApprovalDispatchRouteV2
  readonly principal: string
  readonly action: string
  readonly resourceKind: 'memory' | 'wiki'
  readonly assertCurrent: () => void
  readonly reason: string
  readonly requester: string
  used: boolean
  mismatch: boolean
}

export interface ExternalPermissionToolRule {
  readonly id: string
  readonly matches: (execution: Readonly<ToolExecution>) => boolean
  readonly extractTarget?: (execution: Readonly<ToolExecution>) => string
  readonly gateWhenUntainted?: boolean
  readonly taintsOnResult?: TaintSourceKind
}

export interface ProposalChangeEvent {
  readonly revision: number
  readonly kind: 'created' | 'decided' | 'expired'
  readonly proposalId: string
  readonly action?: string
  readonly status?: 'pending' | 'approved' | 'rejected' | 'expired'
  readonly sessionId?: string
}

interface VerifiedToolGrant {
  readonly proposalId: string
  readonly toolName: string
  readonly target: string
  readonly paramsHash: string
  readonly principal: string
  readonly workspace: string
  readonly expiresAt: number
}

const EXTERNAL_CLI_PROVIDER_IDS = new Set([
  'traex-agent',
  'agy-agent',
  'codex-subscription',
  'claude-subscription',
  'cursor-subscription',
  'grok-subscription',
])

export function isExternalCliModelProvider(provider: unknown): boolean {
  if (typeof provider !== 'string') return false
  const normalized = provider.trim().toLowerCase()
  if (normalized === '') return false
  if (EXTERNAL_CLI_PROVIDER_IDS.has(normalized)) return true
  return normalized.startsWith('traex-')
    || normalized.startsWith('agy-')
    || normalized.endsWith('-subscription')
}

function isReadOnlyActionToolExecution(execution: Readonly<ToolExecution>): boolean {
  const args = execution.arguments
  const argsRec = args !== null && typeof args === 'object' && !Array.isArray(args)
    ? args as Record<string, unknown>
    : undefined
  switch (execution.name) {
    case 'action_github_grants':
    case 'action_github_inspect':
    case 'action_github_delivery_status':
    case 'action_github_compensation_status':
    case 'action_broker_grants':
      return true
    case 'action_http_request': {
      if (argsRec?.method !== undefined && typeof argsRec.method !== 'string') return false
      const rawMethod = typeof argsRec?.method === 'string' ? argsRec.method.trim().toUpperCase() : 'GET'
      const method = rawMethod === '' ? 'GET' : rawMethod
      return method === 'GET' || method === 'HEAD' || method === 'OPTIONS'
    }
    case 'action_calendar_action': {
      const op = typeof argsRec?.operation === 'string' ? argsRec.operation.trim() : ''
      return op === 'calendar.list-events' || op === 'calendar.get-event'
    }
    case 'action_lark_action': {
      const op = typeof argsRec?.operation === 'string' ? argsRec.operation.trim() : ''
      return op === 'lark.read-messages'
    }
    default:
      return false
  }
}

function extractGatedActionTarget(execution: Readonly<ToolExecution>): string {
  const args = execution.arguments
  if (args !== null && typeof args === 'object' && !Array.isArray(args)) {
    const rec = args as Record<string, unknown>
    for (const key of ['url', 'receiveId', 'grantId', 'calendarId', 'executable', 'command', 'title', 'target', 'path', 'file_path']) {
      if (typeof rec[key] === 'string' && rec[key].trim() !== '') {
        return rec[key].trim().slice(0, 512)
      }
    }
  }
  return execution.name
}

const TOOL_APPROVAL_TTL_MS = 300_000

function computeCanonicalParamsHash(args: unknown): string {
  const serialized = canonicalJson(args ?? null) ?? 'null'
  return createHash('sha256').update(serialized).digest('hex')
}

function buildToolApprovalDiff(input: {
  readonly toolName: string
  readonly target: string
  readonly params: unknown
  readonly paramsHash: string
  readonly sessionId: string
  readonly workspace: string
  readonly principal: string
}): string {
  const full = canonicalJson({
    kind: 'tool-approval/v1',
    toolName: input.toolName,
    target: input.target,
    params: input.params ?? null,
    paramsHash: input.paramsHash,
    sessionId: input.sessionId,
    workspace: input.workspace,
    principal: input.principal,
  })
  if (full !== undefined && Buffer.byteLength(full, 'utf8') <= 58 * 1024) {
    return full
  }
  const preview = (canonicalJson(input.params ?? null) ?? 'null').slice(0, 2048)
  return canonicalJson({
    kind: 'tool-approval/v1',
    toolName: input.toolName,
    target: input.target,
    paramsPreview: preview,
    paramsTruncated: true,
    paramsHash: input.paramsHash,
    sessionId: input.sessionId,
    workspace: input.workspace,
    principal: input.principal,
  })!
}

/** Read-only, Host-only record of the active policy configuration. */
export interface PolicyHostConfiguration {
  readonly rules: readonly PolicyRule[]
  readonly toolDefaultEffect: 'deny' | 'allow'
  readonly budgets: readonly PolicyBudgetConfig[]
  readonly autoReview: Readonly<AutoReviewConfig> | null
}

const subjectKindSchema = Schema.union(['agent', 'background', 'external', '*'] as const)
const resourceKindSchema = Schema.union([
  'automation',
  'credential',
  'evolution',
  'filesystem',
  'goal',
  'memory',
  'message',
  'network',
  'preference',
  'tool',
  'wiki',
  '*',
] as const)
const initiatorSchema = Schema.union(['background', 'external', 'foreground'] as const)
const tokenStringSchema = Schema.string().min(1).pattern(
  /^[^\s\p{Cc}](?:[^\p{Cc}]*[^\s\p{Cc}])?$/u,
)
const sensitivitySchema = Schema.union(['public', 'internal', 'confidential', 'restricted'] as const)
const leaseSchema = Schema.union([Schema.object({
  leaseId: tokenStringSchema,
  expiresAtMs: Schema.number().step(1).min(0).max(Number.MAX_SAFE_INTEGER),
  maxUses: Schema.number().step(1).min(0).max(Number.MAX_SAFE_INTEGER),
  revoked: Schema.boolean(),
})])

const ruleSchema = Schema.object({
  id: Schema.string().min(1).required(),
  effect: Schema.union(['allow', 'deny'] as const).required(),
  subject: Schema.union([Schema.object({
    kind: subjectKindSchema,
    id: Schema.string(),
    workspace: Schema.string(),
    principal: Schema.string(),
  })]),
  actions: Schema.array(Schema.string().min(1)),
  resource: Schema.union([Schema.object({
    kind: resourceKindSchema,
    id: Schema.string(),
  })]),
  context: Schema.union([Schema.object({
    initiators: Schema.array(initiatorSchema),
  })]),
  budget: Schema.union([Schema.object({
    id: Schema.string().min(1).required(),
    amount: Schema.number().min(Number.MIN_VALUE).required(),
  })]),
  lease: leaseSchema,
  destinations: Schema.union([Schema.array(tokenStringSchema)]),
  maxSensitivity: sensitivitySchema,
  monetaryCostCapMicros: Schema.number().step(1).min(0).max(Number.MAX_SAFE_INTEGER),
  commitDigest: tokenStringSchema,
  predecessorDigest: tokenStringSchema,
  idempotencyKey: tokenStringSchema,
})

const mcpServerPolicySchema = Schema.object({
  trustTier: Schema.union(['external', 'local-readonly'] as const).default('external'),
  allowInTaintedTurn: Schema.boolean().default(true),
  alwaysRequireApproval: Schema.boolean().default(false),
  trustedReadOnlyTools: Schema.array(Schema.string()),
  taintsResult: Schema.boolean().default(true),
})

const configSchema = Schema.object({
  databasePath: Schema.string(),
  rayHome: Schema.union([Schema.string(), Schema.const(false)]),
  toolDefaultEffect: Schema.union(['deny', 'allow'] as const).default('deny'),
  autoReview: Schema.union([Schema.object({
    enabled: Schema.boolean().default(true),
    provider: Schema.string().min(1),
    model: Schema.string().min(1),
    timeoutMs: Schema.number().step(1).min(1).max(300_000).default(30_000),
    maxTokens: Schema.number().step(1).min(1).max(4_096).default(512),
  })]),
  proposalMaintenanceIntervalMs: Schema.number().step(1).min(0).max(2_147_483_647).default(15_000),
  extraWritableRoots: Schema.array(Schema.string()),
  capabilityCatalog: Schema.boolean().default(false),
  mcpServers: Schema.dict(mcpServerPolicySchema),
  rules: Schema.array(ruleSchema).default([]),
  budgets: Schema.array(Schema.object({
    id: Schema.string().min(1).required(),
    metric: Schema.string().min(1).required(),
    limit: Schema.number().min(Number.MIN_VALUE).required(),
    periodMs: Schema.number().step(1).min(1).required(),
    scope: Schema.union(['global', 'subject', 'workspace'] as const).required(),
  })).default([]),
}) as Schema<Config>

declare module '@deepseek-ai/cordis' {
  interface Context {
    assistantPolicy: AssistantPolicyService
  }
}

interface BoundInitiator {
  readonly initiator: PolicyInitiator
  readonly principal?: string
  readonly token: symbol
}

interface PreauthorizedTool {
  readonly definition: ToolDefinition
  readonly authorize: (execution: ToolExecution) => boolean
  readonly denialReason?: string
}

export type NativeFullReviewerReconciliation = 'not-applicable' | 'ready' | 'unavailable'

const NATIVE_FULL_ADOPTIONS_GLOBAL_KEY = '__dshRayAssistantPolicyNativeFullAdoptionsV1__'
const NATIVE_FULL_UNSETTLED_GLOBAL_KEY = '__dshRayAssistantPolicyNativeFullUnsettledV1__'

interface NativeFullUnsettledState {
  readonly fingerprint: string
  readonly phase: 'compensating' | 'widened'
}

interface AssistantPolicySharedGlobal {
  [NATIVE_FULL_ADOPTIONS_GLOBAL_KEY]?: WeakMap<Session, Promise<NativeFullReviewerReconciliation>>
  [NATIVE_FULL_UNSETTLED_GLOBAL_KEY]?: WeakMap<Session, NativeFullUnsettledState>
}

/**
 * One process-wide barrier, including across HMR module copies. A service-local
 * map lets a replacement instance observe reviewer=none and execute before the
 * older instance's durability barrier settles.
 */
function sharedNativeFullAdoptions(): WeakMap<Session, Promise<NativeFullReviewerReconciliation>> {
  const shared = globalThis as unknown as AssistantPolicySharedGlobal
  const current = shared[NATIVE_FULL_ADOPTIONS_GLOBAL_KEY]
  if (current !== undefined) return current
  const created = new WeakMap<Session, Promise<NativeFullReviewerReconciliation>>()
  Object.defineProperty(shared, NATIVE_FULL_ADOPTIONS_GLOBAL_KEY, {
    configurable: false,
    enumerable: false,
    writable: false,
    value: created,
  })
  return created
}

function sharedNativeFullUnsettled(): WeakMap<Session, NativeFullUnsettledState> {
  const shared = globalThis as unknown as AssistantPolicySharedGlobal
  const current = shared[NATIVE_FULL_UNSETTLED_GLOBAL_KEY]
  if (current !== undefined) return current
  const created = new WeakMap<Session, NativeFullUnsettledState>()
  Object.defineProperty(shared, NATIVE_FULL_UNSETTLED_GLOBAL_KEY, {
    configurable: false,
    enumerable: false,
    writable: false,
    value: created,
  })
  return created
}

function denial(
  reasonCode: PolicyDecision['reasonCode'],
  ruleId: string | undefined = undefined,
): PolicyDecision {
  return { effect: 'deny', reasonCode, ruleId }
}

function minDefined(left: number | undefined, right: number | undefined): number | undefined {
  if (left === undefined) return right
  if (right === undefined) return left
  return Math.min(left, right)
}

function computeRequestIntentHash(request: PolicyRequest, partitionPrincipal?: string): string {
  return createHash('sha256').update(JSON.stringify([
    'policy-request-intent-v1',
    request.subject.kind,
    request.subject.id,
    request.subject.workspace ?? null,
    request.subject.principal ?? null,
    request.action,
    request.resource.kind,
    request.resource.id,
    request.context.initiator,
    request.destination ?? null,
    request.sensitivity ?? null,
    request.estimatedCostMicros ?? null,
    request.commitDigest ?? null,
    request.predecessorDigest ?? null,
    request.lease === undefined
      ? null
      : {
          leaseId: request.lease.leaseId ?? null,
          expiresAtMs: request.lease.expiresAtMs ?? null,
          maxUses: request.lease.maxUses ?? null,
          revoked: request.lease.revoked ?? null,
        },
    partitionPrincipal ?? null,
  ])).digest('hex')
}

function compileBudgets(configs: readonly PolicyBudgetConfig[]): ReadonlyMap<string, PolicyBudgetConfig> {
  const budgets = new Map<string, PolicyBudgetConfig>()
  for (const config of configs) {
    if (budgets.has(config.id)) throw new Error(`assistant-policy: duplicate budget id: ${config.id}`)
    budgets.set(config.id, Object.freeze({ ...config }))
  }
  return budgets
}

function freezeDeep<T>(value: T): T {
  if (value === null || typeof value !== 'object') return value
  for (const child of Object.values(value as object)) freezeDeep(child)
  return Object.freeze(value) as T
}

/** JSON payload identity is independent of object insertion order. */
function canonicalJson(value: unknown): string | undefined {
  const normalize = (item: unknown): unknown => {
    if (Array.isArray(item)) return item.map(normalize)
    if (item === null || typeof item !== 'object') return item
    return Object.fromEntries(Object.keys(item).sort().map(key => [key, normalize((item as Record<string, unknown>)[key])]))
  }
  return JSON.stringify(normalize(value))
}

function llmIdentity(value: unknown): unknown {
  if (value === null || (typeof value !== 'object' && typeof value !== 'function')) return value
  // Cordis returns a fresh context-bound trace proxy for service reads. This
  // lockfile's runtime exposes the stable provider value through this symbol.
  return (value as Record<symbol, unknown>)[Symbol.for('cordis.original')] ?? value
}

function hostConfiguration(input: {
  rules: readonly PolicyRule[]
  toolDefaultEffect: 'deny' | 'allow'
  budgets: readonly PolicyBudgetConfig[]
  autoReview: Readonly<AutoReviewConfig> | null
}): PolicyHostConfiguration {
  return freezeDeep(structuredClone(input)) as PolicyHostConfiguration
}

export const RAY_BASELINE_BUDGETS: readonly PolicyBudgetConfig[] = Object.freeze([
  Object.freeze({
    id: 'assistant-dreaming-runs',
    metric: 'automation-runs',
    limit: 24,
    periodMs: 86_400_000,
    scope: 'subject',
  }),
  Object.freeze({
    id: 'assistant-work-items-continuation',
    metric: 'automation-runs',
    limit: 24,
    periodMs: 86_400_000,
    scope: 'subject',
  }),
  Object.freeze({
    id: 'assistant-growth-driver-runs',
    metric: 'automation-runs',
    limit: 24,
    periodMs: 86_400_000,
    scope: 'subject',
  }),
  Object.freeze({
    id: 'assistant-growth-driver-scan',
    metric: 'automation-runs',
    limit: 60,
    periodMs: 86_400_000,
    scope: 'subject',
  }),
])

export const RAY_BASELINE_RULES: readonly PolicyRule[] = Object.freeze([
  {
    id: 'ray-baseline:bg-automation',
    effect: 'allow',
    subject: { kind: 'background', id: '*' },
    actions: ['reconcile', 'execute', 'schedule', 'admit', 'wait-for-event', 'run-dry', 'repair', 'ingest'],
    resource: { kind: 'automation', id: '*' },
    context: { initiators: ['background'] },
  },
  {
    id: 'ray-baseline:external-automation-ingest',
    effect: 'allow',
    subject: { kind: 'external', id: '*' },
    actions: ['ingest'],
    resource: { kind: 'automation', id: '*' },
    context: { initiators: ['external'] },
  },
  {
    id: 'ray-baseline:bg-goal-prepare',
    effect: 'allow',
    subject: { kind: 'background', id: '*' },
    actions: ['prepare', 'wake'],
    resource: { kind: 'goal', id: '*' },
    context: { initiators: ['background'] },
  },
  {
    id: 'ray-baseline:bg-memory',
    effect: 'allow',
    subject: { kind: 'background', id: '*' },
    actions: ['extract', 'review', 'adopt', 'consolidate', 'write', 'read', 'search', 'snapshot', 'propose', 'export'],
    resource: { kind: 'memory', id: '*' },
    context: { initiators: ['background'] },
  },
  {
    id: 'ray-baseline:bg-evolution',
    effect: 'allow',
    subject: { kind: 'background', id: '*' },
    actions: ['*'],
    resource: { kind: 'evolution', id: '*' },
    context: { initiators: ['background'] },
  },
  {
    id: 'ray-baseline:bg-association-dream',
    effect: 'allow',
    subject: { kind: 'background', id: '*' },
    actions: ['dream.build'],
    resource: { kind: 'evolution', id: '*' },
    context: { initiators: ['background'] },
  },
  {
    id: 'ray-baseline:bg-association-intake',
    effect: 'allow',
    subject: { kind: 'background', id: '*' },
    actions: ['intake-observe'],
    resource: { kind: 'automation', id: '*' },
    context: { initiators: ['background'] },
  },
  {
    id: 'ray-baseline:bg-association-web',
    effect: 'allow',
    subject: { kind: 'background', id: '*' },
    actions: ['web.learn'],
    resource: { kind: 'network', id: '*' },
    context: { initiators: ['background'] },
  },
  {
    id: 'ray-baseline:bg-health-inspect',
    effect: 'allow',
    subject: { kind: 'background', id: '*' },
    actions: ['inspect'],
    resource: { kind: 'tool', id: '*' },
    context: { initiators: ['background'] },
  },
  {
    id: 'ray-baseline:bg-preference',
    effect: 'allow',
    subject: { kind: 'background', id: '*' },
    actions: ['*'],
    resource: { kind: 'preference', id: '*' },
    context: { initiators: ['background'] },
  },
  {
    id: 'ray-baseline:bg-event-observe-fs',
    effect: 'allow',
    subject: { kind: 'background', id: 'event-triggers:*' },
    actions: ['observe'],
    resource: { kind: 'filesystem', id: '*' },
    context: { initiators: ['background'] },
  },
  {
    id: 'ray-baseline:bg-event-observe-net',
    effect: 'allow',
    subject: { kind: 'background', id: 'event-triggers:*' },
    actions: ['observe'],
    resource: { kind: 'network', id: '*' },
    context: { initiators: ['background'] },
  },
  {
    id: 'ray-baseline:bg-notify-owner',
    effect: 'allow',
    subject: { kind: 'background', id: '*' },
    actions: ['send', 'approval.send'],
    resource: { kind: 'message', id: '*' },
    context: { initiators: ['background'] },
  },
  {
    id: 'ray-baseline:bg-agent-tools',
    effect: 'allow',
    subject: { kind: 'agent', id: '*', workspace: '*' },
    actions: ['execute', 'snapshot', 'read', 'inspect'],
    resource: { kind: 'tool', id: '*' },
    context: { initiators: ['background'] },
  },
  {
    id: 'ray-baseline:bg-agent-evolution',
    effect: 'allow',
    subject: { kind: 'agent', id: '*', workspace: '*' },
    actions: ['snapshot', 'inspect', 'propose', 'append', 'rollback'],
    resource: { kind: 'evolution', id: '*' },
    context: { initiators: ['background'] },
  },
  {
    id: 'ray-baseline:bg-agent-memory',
    effect: 'allow',
    subject: { kind: 'agent', id: '*', workspace: '*' },
    actions: ['snapshot', 'search', 'read', 'propose', 'write', 'consolidate', 'export'],
    resource: { kind: 'memory', id: '*' },
    context: { initiators: ['background'] },
  },
  {
    id: 'ray-baseline:bg-agent-wiki',
    effect: 'allow',
    subject: { kind: 'agent', id: '*', workspace: '*' },
    actions: ['search', 'read', 'lint', 'rebuild', 'propose', 'write'],
    resource: { kind: 'wiki', id: '*' },
    context: { initiators: ['background'] },
  },
  {
    id: 'ray-baseline:bg-agent-preference',
    effect: 'allow',
    subject: { kind: 'agent', id: '*', workspace: '*' },
    actions: ['*'],
    resource: { kind: 'preference', id: '*' },
    context: { initiators: ['background'] },
  },
  {
    id: 'ray-baseline:bg-agent-goal',
    effect: 'allow',
    subject: { kind: 'agent', id: '*', workspace: '*' },
    actions: ['*'],
    resource: { kind: 'goal', id: '*' },
    context: { initiators: ['background'] },
  },
  {
    id: 'ray-baseline:bg-agent-automation',
    effect: 'allow',
    subject: { kind: 'agent', id: '*', workspace: '*' },
    actions: ['propose', 'inspect', 'update', 'list', 'history', 'run-dry', 'wait-for-event'],
    resource: { kind: 'automation', id: '*' },
    context: { initiators: ['background'] },
  },
  {
    id: 'ray-baseline:bg-agent-filesystem',
    effect: 'allow',
    subject: { kind: 'agent', id: '*', workspace: '*' },
    actions: ['read'],
    resource: { kind: 'filesystem', id: '*' },
    context: { initiators: ['background'] },
  },
  {
    id: 'ray-baseline:local-pairing',
    effect: 'allow',
    subject: { kind: 'external', id: 'local:*' },
    actions: ['pair.issue', 'pair.link', 'delivery.resolve'],
    resource: { kind: 'message', id: '*' },
    context: { initiators: ['foreground', 'external'] },
  },
  {
    id: 'ray-baseline:owner-dm-actions',
    effect: 'allow',
    subject: { kind: 'external', id: '*' },
    actions: ['pair.confirm', 'approval.decide', 'ingest', 'answer-attention-question'],
    resource: { kind: 'message', id: '*' },
    context: { initiators: ['external', 'foreground'] },
  },
  {
    id: 'ray-baseline:owner-dm-preference',
    effect: 'allow',
    subject: { kind: 'external', id: '*' },
    actions: ['signal'],
    resource: { kind: 'preference', id: '*' },
    context: { initiators: ['external', 'foreground'] },
  },
  {
    id: 'ray-baseline:owner-dm-dream',
    effect: 'allow',
    subject: { kind: 'external', id: '*' },
    actions: ['dream.acknowledge', 'dream.validate', 'dream.reject', 'dream.retire'],
    resource: { kind: 'evolution', id: '*' },
    context: { initiators: ['external', 'foreground'] },
  },
  {
    id: 'ray-baseline:owner-dm-work-items',
    effect: 'allow',
    subject: { kind: 'external', id: '*' },
    actions: ['feedback-work-items', 'continue-work-items-from-reply'],
    resource: { kind: 'automation', id: '*' },
    context: { initiators: ['external', 'foreground'] },
  },
  {
    id: 'ray-baseline:external-webhook-accept',
    effect: 'allow',
    subject: { kind: 'external', id: 'webhook:*' },
    actions: ['accept'],
    resource: { kind: 'automation', id: '*' },
    context: { initiators: ['external'] },
  },
  {
    id: 'ray-baseline:owner-dm-reply',
    effect: 'allow',
    subject: { kind: 'agent', id: '*', workspace: '*', principal: '*' },
    actions: ['reply', 'history', 'maintenance.restart'],
    resource: { kind: 'message', id: '*' },
    context: { initiators: ['external', 'foreground'] },
  },
  {
    id: 'ray-baseline:owner-dm-agent-tools',
    effect: 'allow',
    subject: { kind: 'agent', id: '*', workspace: '*', principal: '*' },
    actions: ['execute', 'snapshot', 'read', 'inspect'],
    resource: { kind: 'tool', id: '*' },
    context: { initiators: ['external'] },
  },
  {
    id: 'ray-baseline:owner-dm-agent-memory',
    effect: 'allow',
    subject: { kind: 'agent', id: '*', workspace: '*', principal: '*' },
    actions: ['snapshot', 'search', 'read', 'propose', 'write', 'consolidate', 'export'],
    resource: { kind: 'memory', id: '*' },
    context: { initiators: ['external'] },
  },
  {
    id: 'ray-baseline:owner-dm-agent-wiki',
    effect: 'allow',
    subject: { kind: 'agent', id: '*', workspace: '*', principal: '*' },
    actions: ['search', 'read', 'lint', 'rebuild', 'propose', 'write'],
    resource: { kind: 'wiki', id: '*' },
    context: { initiators: ['external'] },
  },
  {
    id: 'ray-baseline:owner-dm-agent-preference',
    effect: 'allow',
    subject: { kind: 'agent', id: '*', workspace: '*', principal: '*' },
    actions: ['*'],
    resource: { kind: 'preference', id: '*' },
    context: { initiators: ['external'] },
  },
  {
    id: 'ray-baseline:owner-dm-agent-goal',
    effect: 'allow',
    subject: { kind: 'agent', id: '*', workspace: '*', principal: '*' },
    actions: ['*'],
    resource: { kind: 'goal', id: '*' },
    context: { initiators: ['external'] },
  },
  {
    id: 'ray-baseline:owner-dm-agent-evolution',
    effect: 'allow',
    subject: { kind: 'agent', id: '*', workspace: '*', principal: '*' },
    actions: ['snapshot', 'inspect', 'propose', 'append', 'rollback'],
    resource: { kind: 'evolution', id: '*' },
    context: { initiators: ['external'] },
  },
  {
    id: 'ray-baseline:owner-dm-agent-automation',
    effect: 'allow',
    subject: { kind: 'agent', id: '*', workspace: '*', principal: '*' },
    actions: ['propose', 'inspect', 'update', 'list', 'history', 'run-dry', 'wait-for-event'],
    resource: { kind: 'automation', id: '*' },
    context: { initiators: ['external'] },
  },
  {
    id: 'ray-baseline:owner-dm-agent-filesystem',
    effect: 'allow',
    subject: { kind: 'agent', id: '*', workspace: '*', principal: '*' },
    actions: ['read'],
    resource: { kind: 'filesystem', id: '*' },
    context: { initiators: ['external'] },
  },
])

function resolvePolicyStorageIdentity(
  config: Config,
  env: NodeJS.ProcessEnv = process.env,
): {
  readonly resolvedRayHome: string | undefined
  readonly activeRayHome: string | undefined
  readonly resolvedDatabasePath: string
} {
  const resolvedRayHome = resolveConfiguredRayHome(config.rayHome, env)
  const dshHomeFallback = env['DSH_HOME'] && isAbsolute(env['DSH_HOME'])
    ? env['DSH_HOME']
    : join(homedir(), '.dsh')
  const resolvedDatabasePath = config.databasePath ?? (
    resolvedRayHome !== undefined
      ? defaultRayPluginStatePath(resolvedRayHome, 'assistant-policy', 'policy.sqlite')
      : join(dshHomeFallback, 'assistant-policy', 'policy.sqlite')
  )
  const skipRayHomeForInMemory = config.databasePath === ':memory:'
    && config.rayHome === undefined
    && env['RAY_HOME'] === undefined
  const activeRayHome = skipRayHomeForInMemory ? undefined : resolvedRayHome
  return { resolvedRayHome, activeRayHome, resolvedDatabasePath }
}

function normalizePolicyRestartView(
  input: Config,
  env: NodeJS.ProcessEnv,
): {
  readonly resolvedRayHome: string | undefined
  readonly activeRayHome: string | undefined
  readonly resolvedDatabasePath: string
  readonly toolDefaultEffect: 'deny' | 'allow'
  readonly autoReviewJson: string | undefined
} {
  let config: Config
  try {
    config = AssistantPolicyService.Config(input)
  } catch {
    config = input
  }
  const identity = resolvePolicyStorageIdentity(config, env)
  return {
    ...identity,
    toolDefaultEffect: config.toolDefaultEffect ?? 'deny',
    autoReviewJson: canonicalJson(config.autoReview ?? null),
  }
}

export function requiresAssistantPolicyRestart(
  prev: Config,
  next: Config,
  env: NodeJS.ProcessEnv = process.env,
): boolean {
  const left = normalizePolicyRestartView(prev, env)
  const right = normalizePolicyRestartView(next, env)
  return left.resolvedRayHome !== right.resolvedRayHome
    || left.activeRayHome !== right.activeRayHome
    || left.resolvedDatabasePath !== right.resolvedDatabasePath
    || left.toolDefaultEffect !== right.toolDefaultEffect
    || left.autoReviewJson !== right.autoReviewJson
}

function resolveEffectivePolicyAndBudgets(
  configuration: PolicyHostConfiguration,
  hasRayHomeRuntime: boolean,
): {
  readonly policy: CompiledPolicy
  readonly budgets: ReadonlyMap<string, PolicyBudgetConfig>
} {
  const compiledBudgets = compileBudgets(configuration.budgets)
  let budgets: ReadonlyMap<string, PolicyBudgetConfig> = compiledBudgets
  let effectiveRules: readonly PolicyRule[] = configuration.rules
  if (hasRayHomeRuntime) {
    let nextBudgets: Map<string, PolicyBudgetConfig> | undefined
    for (const baselineBudget of RAY_BASELINE_BUDGETS) {
      if (!compiledBudgets.has(baselineBudget.id)) {
        nextBudgets ??= new Map(compiledBudgets)
        nextBudgets.set(baselineBudget.id, baselineBudget)
      }
    }
    if (nextBudgets !== undefined) {
      budgets = nextBudgets
    }
    const configuredRuleIds = new Set(configuration.rules.map(rule => rule.id))
    const missingBaselineRules = RAY_BASELINE_RULES.filter(rule => !configuredRuleIds.has(rule.id))
    if (missingBaselineRules.length > 0) {
      effectiveRules = [...configuration.rules, ...missingBaselineRules]
    }
  }
  const policy = compilePolicy(effectiveRules)
  return { policy, budgets }
}

export class AssistantPolicyService extends Service {
  static Config = configSchema

  private policy: CompiledPolicy
  private readonly ledger: PolicyLedger
  private readonly now: () => number
  private budgets: ReadonlyMap<string, PolicyBudgetConfig>
  private readonly toolDefaultEffect: 'deny' | 'allow'
  private configuration: PolicyHostConfiguration
  private rawConfig: Config
  private maintenanceIntervalMs: number
  private maintenanceTimer: ReturnType<typeof setInterval> | undefined
  private readonly initiators = new WeakMap<Agent, BoundInitiator>()
  private readonly nativeFullAdoptions = sharedNativeFullAdoptions()
  private readonly nativeFullUnsettled = sharedNativeFullUnsettled()
  private readonly reviewerEventRegistration: ReturnType<typeof registerApprovalReviewerSessionEvent>
  private readonly policyContext: Context
  private readonly preauthorizedTools = new Set<PreauthorizedTool>()
  private readonly humanApprovalRouter = new HumanApprovalRouter()
  private readonly ownerReviewAbort = new AbortController()
  private ownerRequestedScope: OwnerRequestedScope | undefined
  private active = true
  private readonly rayHomeRuntime: RayHomeRuntime | undefined
  private readonly capabilityCatalogService: CapabilityCatalogService | undefined
  private readonly turnIsolationScopeProviders = new Set<TurnIsolationScopeProvider>()
  private readonly sessionTaintLedger: SessionTaintLedger
  private readonly externalPermissionRules = new Map<string, ExternalPermissionToolRule>()
  private readonly mcpServerPolicies = new Map<string, McpServerPolicy>()
  private readonly approvalChannelProbes = new Set<() => boolean>()
  private readonly ownerDirectReplyPredicates = new Set<(execution: Readonly<ToolExecution>) => boolean>()
  private readonly ownerPrincipalResolvers = new Set<(execution: Readonly<ToolExecution>) => string | undefined>()
  private readonly verifiedToolGrants = new WeakMap<Readonly<ToolExecution>, VerifiedToolGrant>()
  private readonly preDispatchDeniedExecutions = new WeakSet<Readonly<ToolExecution>>()
  private readonly dispatchedExecutions = new WeakSet<Readonly<ToolExecution>>()
  private readonly proposalChangeListeners = new Set<(event: ProposalChangeEvent) => void>()
  private readonly proposalRevisionWaiters = new Set<{ afterRevision: number; resolve: (rev: number) => void }>()
  private proposalRevision = 0

  get raySelf(): RayHomeRuntime | undefined {
    return this.rayHomeRuntime
  }

  get capabilityCatalog(): CapabilityCatalogService | undefined {
    return this.capabilityCatalogService
  }

  rayHomeDir(): string | undefined {
    return this.rayHomeRuntime?.rayHome
  }

  getExtraWritableRoots(): readonly string[] {
    const out = new Set<string>(normalizeKernelExtraWritableRoots(this.rawConfig.extraWritableRoots))
    if (this.rayHomeRuntime !== undefined) {
      for (const root of this.rayHomeRuntime.extraWritableRoots()) {
        out.add(root)
      }
    }
    return Object.freeze([...out].sort((a, b) => a.length - b.length || a.localeCompare(b)))
  }

  registerTurnIsolationScopeProvider(provider: TurnIsolationScopeProvider): () => void {
    this.assertActive()
    this.turnIsolationScopeProviders.add(provider)
    return () => {
      this.turnIsolationScopeProviders.delete(provider)
    }
  }

  resolveTurnIsolationScope(sessionId: string | undefined): TurnIsolationScope | undefined {
    if (!this.active) return undefined
    let merged: TurnIsolationScope | undefined
    for (const provider of this.turnIsolationScopeProviders) {
      const next = provider(sessionId)
      if (!next) continue
      if (!merged) {
        merged = next
        continue
      }
      // Monotonic taint latch across providers: tainted cannot revert to untainted.
      const tainted = merged.tainted || next.tainted
      const boundWorkspace = merged.tainted && merged.boundWorkspace !== undefined
        ? merged.boundWorkspace
        : (next.boundWorkspace ?? merged.boundWorkspace)
      const frozenWritableRoots = next.frozenWritableRoots ?? merged.frozenWritableRoots
      const turnKey = next.turnKey ?? merged.turnKey
      const taintSources = (merged.taintSources !== undefined || next.taintSources !== undefined)
        ? Object.freeze([...new Set([...(merged.taintSources ?? []), ...(next.taintSources ?? [])])])
        : undefined
      const taintSeqs = (merged.taintSeqs !== undefined || next.taintSeqs !== undefined)
        ? Object.freeze([...new Set([...(merged.taintSeqs ?? []), ...(next.taintSeqs ?? [])])].sort((a, b) => a - b))
        : undefined
      merged = {
        ...(sessionId !== undefined ? { sessionId } : {}),
        tainted,
        ...(boundWorkspace !== undefined ? { boundWorkspace } : {}),
        ...(frozenWritableRoots !== undefined ? { frozenWritableRoots } : {}),
        ...(turnKey !== undefined ? { turnKey } : {}),
        ...(taintSources !== undefined ? { taintSources } : {}),
        ...(taintSeqs !== undefined ? { taintSeqs } : {}),
      }
    }
    return merged
  }

  markSessionTaint(
    sessionId: string,
    input: { readonly source: TaintSourceKind; readonly seq?: number; readonly callId?: string; readonly inherited?: boolean },
  ): void {
    if (!this.active) return
    this.sessionTaintLedger.markSessionTaint(sessionId, input)
  }

  markCallTaint(sessionId: string, callId: string, source: TaintSourceKind): void {
    if (!this.active) return
    this.sessionTaintLedger.markCallTaint(sessionId, callId, source)
  }

  setRuntimeContextTaint(sessionId: string, source: TaintSourceKind, active: boolean): void {
    if (!this.active) return
    this.sessionTaintLedger.setRuntimeContextTaint(sessionId, source, active)
  }

  setSessionIsolationBinding(
    sessionId: string,
    binding: { readonly boundWorkspace?: string; readonly frozenWritableRoots?: readonly string[] },
  ): void {
    if (!this.active) return
    this.sessionTaintLedger.setSessionIsolationBinding(sessionId, binding)
  }

  getSessionTaintState(sessionId: string): SessionTaintSnapshot {
    this.assertActive()
    return this.sessionTaintLedger.getSnapshot(sessionId)
  }

  registerExternalPermissionTool(rule: ExternalPermissionToolRule): () => void {
    this.assertActive()
    this.externalPermissionRules.set(rule.id, rule)
    return () => {
      if (this.externalPermissionRules.get(rule.id) === rule) {
        this.externalPermissionRules.delete(rule.id)
      }
    }
  }

  registerApprovalChannelProbe(probe: () => boolean): () => void {
    this.assertActive()
    this.approvalChannelProbes.add(probe)
    return () => {
      this.approvalChannelProbes.delete(probe)
    }
  }

  registerOwnerDirectReplyPredicate(predicate: (execution: Readonly<ToolExecution>) => boolean): () => void {
    this.assertActive()
    this.ownerDirectReplyPredicates.add(predicate)
    return () => {
      this.ownerDirectReplyPredicates.delete(predicate)
    }
  }

  registerOwnerPrincipalResolver(resolver: (execution: Readonly<ToolExecution>) => string | undefined): () => void {
    this.assertActive()
    this.ownerPrincipalResolvers.add(resolver)
    return () => {
      this.ownerPrincipalResolvers.delete(resolver)
    }
  }

  onProposalChanged(listener: (event: ProposalChangeEvent) => void): () => void {
    this.assertActive()
    this.proposalChangeListeners.add(listener)
    return () => {
      this.proposalChangeListeners.delete(listener)
    }
  }

  getProposalRevision(): number {
    return this.proposalRevision
  }

  async waitForProposalRevision(afterRevision: number, timeoutMs = 25_000): Promise<number> {
    if (!this.active || this.proposalRevision > afterRevision) {
      return this.proposalRevision
    }
    const clampedMs = Math.max(50, Math.min(30_000, Math.trunc(timeoutMs)))
    return await new Promise<number>((resolve) => {
      const entry = {
        afterRevision,
        resolve: (rev: number) => {
          clearTimeout(timer)
          this.proposalRevisionWaiters.delete(entry)
          resolve(rev)
        },
      }
      const timer = setTimeout(() => {
        this.proposalRevisionWaiters.delete(entry)
        resolve(this.proposalRevision)
      }, clampedMs)
      timer.unref?.()
      this.proposalRevisionWaiters.add(entry)
    })
  }

  private emitProposalChange(event: Omit<ProposalChangeEvent, 'revision'>): void {
    this.proposalRevision += 1
    const fullEvent: ProposalChangeEvent = Object.freeze({ ...event, revision: this.proposalRevision })
    for (const waiter of Array.from(this.proposalRevisionWaiters)) {
      if (this.proposalRevision > waiter.afterRevision) {
        waiter.resolve(this.proposalRevision)
      }
    }
    for (const listener of Array.from(this.proposalChangeListeners)) {
      try {
        listener(fullEvent)
      } catch {
        // Ignore isolated listener failures.
      }
    }
  }

  /** Host channel composition only; the channel retains all owner/call checks. */
  registerHumanApprovalAnswerer(answerer: HumanApprovalAnswerer): () => void {
    if (!this.active) throw new Error('assistant-policy: unavailable approval router')
    return this.humanApprovalRouter.register(answerer)
  }

  /** Query the mounted Policy's exact live handoff, including across package copies. */
  isAutoReviewEscalation(request: Readonly<ApprovalRequest>): boolean {
    return this.active && isAutoReviewEscalation(request)
  }

  constructor(ctx: Context, input: Config, options: AssistantPolicyServiceOptions = {}) {
    super(ctx, 'assistantPolicy')
    this.policyContext = ctx
    this.reviewerEventRegistration = registerApprovalReviewerSessionEvent(ctx)
    if (input === undefined || input === null || typeof input !== 'object' || Array.isArray(input)) {
      throw new Error('assistant-policy: invalid configuration: configuration object is required')
    }
    let config: Config
    try {
      config = AssistantPolicyService.Config(input)
    } catch (error) {
      throw new Error(`assistant-policy: invalid configuration: ${String(error)}`, { cause: error })
    }
    this.rawConfig = config
    this.configuration = hostConfiguration({ rules: config.rules ?? [], budgets: config.budgets ?? [],
      toolDefaultEffect: config.toolDefaultEffect ?? 'deny', autoReview: config.autoReview ?? null })
    this.toolDefaultEffect = this.configuration.toolDefaultEffect
    this.now = options.now ?? Date.now
    this.sessionTaintLedger = new SessionTaintLedger(this.now, (toolName, args) => {
      if (isMcpToolName(toolName)) {
        return this.shouldMcpToolCallTaintResult(toolName, args) ? 'untrusted-tool' : undefined
      }
      return classifyToolCallTaintSource(toolName, args)
    })
    this.registerTurnIsolationScopeProvider((sessionId) => this.sessionTaintLedger.resolveScope(sessionId))
    this.externalPermissionRules.set('builtin:evaluation_capability_ab', {
      id: 'builtin:evaluation_capability_ab',
      matches: (execution) => execution.name === 'evaluation_capability_ab',
      extractTarget: (execution) => formatCapabilityAbApprovalTarget(execution),
      gateWhenUntainted: true,
    })
    const { activeRayHome, resolvedDatabasePath } = resolvePolicyStorageIdentity(config)
    this.ledger = new PolicyLedger({
      path: resolvedDatabasePath,
      now: this.now,
    })
    this.rayHomeRuntime = activeRayHome === undefined
      ? undefined
      : new RayHomeRuntime({
          context: ctx,
          isActive: () => this.active,
          isCapabilityCatalogEnabled: () => this.capabilityCatalogService?.isEnabled() === true,
          isCapabilityCatalogActiveForStep: async (agent, modelSelection, signal) => {
            if (this.capabilityCatalogService === undefined) return false
            const selection = modelSelection ?? extractSelectionFromAgent(agent)
            const route = await this.capabilityCatalogService.resolveRouteSupport(selection, signal)
            return route.catalogActiveForRoute
          },
          registerPreauthorizedTool: (caller, definition, authorize, opts) =>
            this.registerPreauthorizedTool(caller, definition, authorize, opts),
        }, {
          rayHome: activeRayHome,
          now: this.now,
        })
    this.refreshMcpServerPolicies(config.mcpServers)
    this.capabilityCatalogService = new CapabilityCatalogService({
      context: ctx,
      isActive: () => this.active,
      registerPreauthorizedTool: (caller, definition, authorize, opts) =>
        this.registerPreauthorizedTool(caller, definition, authorize, opts),
      isSessionTainted: (agent) => {
        const sid = (agent as { session?: { id?: unknown } } | undefined)?.session?.id
        return typeof sid === 'string' && sid !== '' ? this.resolveTurnIsolationScope(sid)?.tainted === true : false
      },
      isMcpServerBlockedInTaintedTurn: (serverName) =>
        resolveEffectiveMcpServerPolicy(this.mcpServerPolicies.get(serverName)).allowInTaintedTurn === false,
      resolveMcpServerName: (publicName, extraServerNames) => {
        const mcpManager = this.policyContext.get('mcpManager' as never, false)
        const combined = new Set<string>(this.mcpServerPolicies.keys())
        if (extraServerNames !== undefined) {
          for (const s of extraServerNames) combined.add(s)
        }
        return resolveMcpServerName(publicName, mcpManager, combined)
      },
      isMcpToolGated: (serverName, publicName) => {
        const effectiveServer = serverName ?? 'unknown'
        const policy = this.mcpServerPolicies.get(effectiveServer)
        const mcpManager = this.policyContext.get('mcpManager' as never, false)
        return !isTrustedReadOnlyMcpTool(effectiveServer, publicName, policy, mcpManager)
      },
    }, this.rayHomeRuntime, {
      configEnabled: config.capabilityCatalog === true,
      now: this.now,
    })
    const effective = resolveEffectivePolicyAndBudgets(this.configuration, this.rayHomeRuntime !== undefined)
    this.policy = effective.policy
    this.budgets = effective.budgets
    this.maintenanceIntervalMs = config.proposalMaintenanceIntervalMs ?? 15_000
    if (this.rayHomeRuntime !== undefined && resolvedDatabasePath !== ':memory:') {
      this.rayHomeRuntime.registerDatabase('assistant-policy', resolvedDatabasePath)
      this.rayHomeRuntime.registerDatabaseParticipant({
        id: 'assistant-policy:ledger',
        checkpoint: () => this.ledger.checkpoint(),
        beforeCloneImport: () => this.ledger.closeForReload(),
        afterCloneImport: () => this.ledger.reopen(),
      })
    }
    registerAutoReviewAnswerer(ctx, this.configuration.autoReview ?? undefined,
      (request, next) => this.humanApprovalRouter.dispatch(request, next))

    ctx.inject(['sessions'], (sessionsCtx) => {
      for (const session of sessionsCtx.sessions.list()) {
        this.sessionTaintLedger.registerSession(session)
      }
      sessionsCtx.on('session/created', (session) => {
        this.sessionTaintLedger.registerSession(session)
      })
      sessionsCtx.on('session/event', (session, event) => {
        this.sessionTaintLedger.onSessionEvent(session, event)
      })
    })

    // PermissionPresetService predates AssistantPolicy's third permission
    // dimension. Repair exact legacy native-full sessions at creation/resume,
    // and keep the same promise as a tool-dispatch barrier so concurrent calls
    // cannot observe reviewer=none before its durable flush settles.
    ctx.inject(['sessions', 'permissionPresets'], (permissionCtx) => {
      const adopt = (session: Session): void => {
        void this.ensureNativeFullReviewer(permissionCtx, session)
      }
      permissionCtx.on('session/created', adopt)
      for (const session of permissionCtx.sessions.list()) adopt(session)
    })

    ctx.effect(() => () => {
      this.active = false
      this.clearMaintenanceTimer()
      for (const waiter of Array.from(this.proposalRevisionWaiters)) {
        waiter.resolve(this.proposalRevision)
      }
      this.proposalRevisionWaiters.clear()
      this.ownerReviewAbort.abort()
      this.capabilityCatalogService?.dispose()
      this.rayHomeRuntime?.dispose()
      this.ledger.close()
    }, 'assistant-policy.database')
    ctx.effect(() => {
      this.resetMaintenanceTimer()
      return () => this.clearMaintenanceTimer()
    }, 'assistant-policy.proposal-maintenance')
    ctx.on('internal/update', (nextConfig: Config, next) => {
      if (!this.active || requiresAssistantPolicyRestart(this.rawConfig, nextConfig)) {
        return next()
      }
      const nextConfiguration = hostConfiguration({
        rules: nextConfig.rules ?? [],
        budgets: nextConfig.budgets ?? [],
        toolDefaultEffect: nextConfig.toolDefaultEffect ?? 'deny',
        autoReview: nextConfig.autoReview ?? null,
      })
      const nextEffective = resolveEffectivePolicyAndBudgets(nextConfiguration, this.rayHomeRuntime !== undefined)
      this.rawConfig = nextConfig
      this.configuration = nextConfiguration
      this.policy = nextEffective.policy
      this.budgets = nextEffective.budgets
      this.refreshMcpServerPolicies(nextConfig.mcpServers)
      this.capabilityCatalogService?.setConfigEnabled(nextConfig.capabilityCatalog === true)
      const nextIntervalMs = nextConfig.proposalMaintenanceIntervalMs ?? 15_000
      if (nextIntervalMs !== this.maintenanceIntervalMs) {
        this.maintenanceIntervalMs = nextIntervalMs
        this.resetMaintenanceTimer()
      }
      this.ledger.appendAudit({
        actor: 'assistant-policy',
        action: 'policy.config.update',
        resource: { kind: 'policy', id: 'configuration' },
        outcome: 'updated',
        reasonCode: 'internal-update',
        details: {
          ruleCount: nextConfiguration.rules.length,
          budgetCount: nextEffective.budgets.size,
          proposalMaintenanceIntervalMs: this.maintenanceIntervalMs,
        },
      })
    })
    ctx.inject(['tools'], (toolsCtx) => {
      const starts = new WeakMap<Readonly<ToolExecution>, {
        nativeAuto: boolean
        nativeAutoLive: boolean
        fingerprint?: string
      }>()
      const nativeAutoLive = (session: Session) => toolsCtx.get('permissionPresets')?.current(session) === 'auto'
      // Cordis reports the dispatch synchronously, before any pre-execute
      // listener runs. A prepended Harness reviewer can await before calling
      // the Policy listener, so sampling at that listener would be too late.
      toolsCtx.on('internal/dispatch', (mode, name, args) => {
        if (mode !== 'waterfall' || name !== 'tools/pre-execute') return
        const execution = args[0] as Readonly<ToolExecution>
        const session = execution.agent?.session
        if (session === undefined) return
        const events = session.snapshotEvents()
        const nativeAuto = hasNativeAutoSelection(events)
        starts.set(execution, {
          nativeAuto,
          nativeAutoLive: nativeAuto && nativeAutoLive(session),
          ...(nativeAuto ? { fingerprint: approvalPermissionFingerprint(events) } : {}),
        })
      })
      const nativeAutoFenceFailure = (execution: Readonly<ToolExecution>): string | undefined => {
        const session = execution.agent?.session
        if (session === undefined) return undefined
        const start = starts.get(execution)
        if (start === undefined) return 'assistant-policy: tool execution has no permission start snapshot'
        const events = session.snapshotEvents()
        const nativeAuto = hasNativeAutoSelection(events)
        const changed = 'assistant-policy: Harness Auto permission changed during this tool call; retry the call'
        if (start.nativeAuto !== nativeAuto) return changed
        if (!nativeAuto) return undefined
        if (!nativeAutoLive(session)) {
          return 'assistant-policy: Harness Auto is unavailable; choose a live permission preset before running tools'
        }
        if (!start.nativeAutoLive || approvalPermissionFingerprint(events) !== start.fingerprint) return changed
      }
      const markBlockedBeforeDispatch = (execution: Readonly<ToolExecution>): void => {
        if (this.preDispatchDeniedExecutions.has(execution)) return
        this.preDispatchDeniedExecutions.add(execution)
        const sessionId = execution.agent?.session?.id
        if (sessionId !== undefined) {
          this.sessionTaintLedger.discardBlockedToolCall(String(sessionId), String(execution.callId))
        }
      }
      toolsCtx.on('tools/pre-execute', async (execution, next) => {
        const decision = await (async (): Promise<PreToolDecision> => {
        const kernelDenial = this.rayHomeRuntime?.inspectToolExecutionForKernel(execution)
        if (kernelDenial !== undefined) {
          this.ledger.appendAudit({
            actor: `tool:${execution.name}`,
            action: 'execute',
            resource: { kind: 'filesystem', id: 'ray-body-kernel' },
            outcome: 'denied',
            reasonCode: 'ray-kernel-protected',
            details: { callId: execution.callId, reason: kernelDenial },
          })
          return { kind: 'deny', reason: kernelDenial }
        }
        const agent = execution.agent
        const workspace = agent?.session.header.cwd
        if (agent === undefined || workspace === undefined || !isAbsolute(workspace)) return next()
        const adoption = await this.ensureNativeFullReviewer(toolsCtx, agent.session)
        if (adoption === 'unavailable') {
          return {
            kind: 'deny',
            reason: 'assistant-policy: full-access reviewer migration could not be persisted; no tool was executed',
          }
        }
        // `ready` only certifies the compatibility write's durability. A Web
        // permission change can win after that promise resolves but before
        // this continuation runs, so authorization must always fold the live
        // three-dimensional state again at the final synchronous boundary.
        const session = agent.session
        const sessionId = String(session.id)
        this.sessionTaintLedger.registerSession(session)
        this.sessionTaintLedger.observeToolExecution(sessionId, String(execution.callId), execution.name, execution.arguments)
        const fenceFailure = nativeAutoFenceFailure(execution)
        if (fenceFailure !== undefined) return { kind: 'deny', reason: fenceFailure }
        const events = session.snapshotEvents()
        const reviewer = this.resolveEffectiveReviewer(session, toolsCtx)

        const turnScope = this.resolveTurnIsolationScope(sessionId)
        const isTainted = turnScope?.tainted === true
        const walledWorkspace = turnScope?.boundWorkspace ?? workspace
        const writeBoundaryDenial = this.checkTaintedWriteBoundary(execution, isTainted, walledWorkspace)
        if (writeBoundaryDenial !== undefined) {
          this.ledger.appendAudit({
            actor: `tool:${execution.name}`,
            action: 'execute',
            resource: { kind: 'filesystem', id: extractGatedActionTarget(execution) },
            outcome: 'denied',
            reasonCode: 'tainted-workspace-boundary',
            details: { callId: execution.callId, workspace: walledWorkspace },
          })
          return { kind: 'deny', reason: writeBoundaryDenial }
        }
        const mcpTaintedDenial = this.checkTaintedMcpDeny(execution, isTainted)
        if (mcpTaintedDenial !== undefined) {
          this.ledger.appendAudit({
            actor: `tool:${execution.name}`,
            action: 'execute',
            resource: { kind: 'tool', id: execution.name },
            outcome: 'denied',
            reasonCode: 'mcp-tainted-denied',
            details: { callId: execution.callId },
          })
          return { kind: 'deny', reason: mcpTaintedDenial }
        }
        const gated = this.classifyTaintedGatedTool(execution, isTainted, walledWorkspace, {
          allowReadOnlyActions: reviewer === 'none',
        })
        if (gated !== undefined) {
          const effectiveWorkspace = turnScope?.boundWorkspace ?? workspace
          const principal = this.resolveToolApprovalPrincipal(execution)
          const paramsHash = computeCanonicalParamsHash(execution.arguments)
          const diff = buildToolApprovalDiff({
            toolName: execution.name,
            target: gated.target,
            params: execution.arguments,
            paramsHash,
            sessionId,
            workspace: effectiveWorkspace,
            principal,
          })
          const expectedDiffHash = createHash('sha256').update(diff).digest('hex')
          const grant = this.ledger.consumeApprovedToolGrant({
            toolName: execution.name,
            target: gated.target,
            paramsHash,
            principal,
            workspace: effectiveWorkspace,
            sessionId,
            callId: String(execution.callId),
            expectedDiffHash,
          })
          if (grant.status === 'allowed') {
            this.verifiedToolGrants.set(execution, {
              proposalId: grant.proposalId,
              toolName: execution.name,
              target: gated.target,
              paramsHash,
              principal,
              workspace: effectiveWorkspace,
              expiresAt: grant.expiresAt,
            })
            this.ledger.appendAudit({
              actor: `tool:${execution.name}`,
              action: 'tool.approval.grant-consumed',
              resource: { kind: 'tool', id: execution.name },
              outcome: 'allowed',
              reasonCode: 'approved-grant',
              details: { proposalId: grant.proposalId, callId: execution.callId, target: gated.target },
            })
            return next()
          }
          if (grant.status === 'rejected') {
            this.ledger.appendAudit({
              actor: `tool:${execution.name}`,
              action: 'tool.approval.grant-rejected',
              resource: { kind: 'tool', id: execution.name },
              outcome: 'denied',
              reasonCode: grant.reasonCode,
              details: { callId: execution.callId, target: gated.target, ...(grant.proposalId ? { proposalId: grant.proposalId } : {}) },
            })
            return {
              kind: 'deny',
              reason: `assistant-policy: [${grant.reasonCode}] approved tool grant cannot be used (${grant.reasonCode})`,
            }
          }
          if (!this.hasAvailableApprovalChannel()) {
            this.ledger.appendAudit({
              actor: `tool:${execution.name}`,
              action: 'tool.approval.channel-unavailable',
              resource: { kind: 'tool', id: execution.name },
              outcome: 'denied',
              reasonCode: 'approval-channel-unavailable',
              details: { callId: execution.callId, target: gated.target },
            })
            return {
              kind: 'deny',
              reason: 'assistant-policy: [approval-channel-unavailable] no active owner approval channel (Desktop/Web/Lark) is available',
            }
          }
          const proposalId = this.ensureToolApprovalProposal({
            toolName: execution.name,
            target: gated.target,
            diff,
            diffHash: expectedDiffHash,
            principal,
            sessionId,
          })
          return {
            kind: 'deny',
            reason: `assistant-policy: [approval-pending:${proposalId}] ${isTainted ? 'tainted context' : 'protected tool'} requires owner approval for ${execution.name} (${gated.target}); approval request dispatched without blocking conversation`,
          }
        }

        if (reviewer === 'none') return next()
        const preauthorization = this.preauthorizedToolDecision(execution)
        if (preauthorization?.kind === 'deny') return preauthorization
        const nativeAutoSelected = hasNativeAutoSelection(events)
        if (preauthorization?.kind === 'allow') return next()
        // Skill invocations only load instruction bundles; they perform no OS
        // or network operation of their own, and the nested tool calls still
        // pass through this same gate. In the auto preset they are approved
        // deterministically instead of spending a reviewer round-trip; the
        // skills fiber's live delegation predicate above still owns benchmark
        // arms, and its denialReason-marked bounds returned deny before this
        // point. The ask (user) preset intentionally keeps prompting for
        // every step, so it is not widened here.
        if ((execution.name === 'skill_run' || execution.name === 'skill_status')
          && reviewer === 'auto-review') return next()
        const risk = classifyToolRisk({
          name: execution.name,
          arguments: execution.arguments,
          workspace,
        })
        // Harness owns interactive review in its Auto mode. The Policy guard
        // below still enforces rules and budgets. Keep the mandatory human
        // boundary for sensitive actions, including top-level run_code which
        // the native reviewer does not inspect.
        if (nativeAutoSelected && risk !== 'ask-human') return next()
        if (risk === 'allow'
          || (risk === 'allow-auto' && reviewer === 'auto-review')
          || (risk === 'ask-review' && reviewer === 'auto-review' && execution.name === 'bash')) return next()
        const permission = approvalPermissionStateOf(events)
        const configuredApproval = toolsCtx.get('approval')?.config.policy
        const approval = permission.approvalPolicyEvent
          ? permission.approvalPolicy
          : configuredApproval
        if (approval === 'never') {
          return {
            kind: 'deny',
            reason: 'assistant-policy: [approval-disabled] approval is disabled by session policy; '
              + 'no user approval was requested',
          }
        }
        if (risk === 'defer-native-approval') return next()
        return {
          kind: 'ask',
          reason: risk === 'ask-review' || risk === 'allow-auto'
            ? AUTO_REVIEW_APPROVAL_REASON
            : HUMAN_APPROVAL_REASON,
        }
        })()
        if (decision?.kind === 'deny' || decision?.kind === 'cancel') {
          markBlockedBeforeDispatch(execution)
        }
        return decision
      })
      const guard = createPolicyToolGuard(this)
      toolsCtx.tools.guard((execution) => {
        const defense = this.verifyGrantDefenseInDepth(execution)
        if (defense !== undefined) {
          markBlockedBeforeDispatch(execution)
          return defense
        }
        const denial = nativeAutoFenceFailure(execution) ?? guard(execution)
        if (denial !== undefined) {
          markBlockedBeforeDispatch(execution)
        }
        return denial
      })
      toolsCtx.on('tools/execute', (execution, next) => {
        const fenceFailure = nativeAutoFenceFailure(execution)
        if (fenceFailure !== undefined) {
          markBlockedBeforeDispatch(execution)
          throw new Error(fenceFailure)
        }
        const defense = this.verifyGrantDefenseInDepth(execution)
        if (defense !== undefined) {
          markBlockedBeforeDispatch(execution)
          throw new Error(defense)
        }
        this.dispatchedExecutions.add(execution)
        const session = execution.agent?.session
        if (session !== undefined) {
          this.sessionTaintLedger.unblockDispatchedToolCall(
            String(session.id),
            String(execution.callId),
            execution.name,
            execution.arguments,
          )
        }
        return next()
      })
      toolsCtx.on('tools/post-execute', createShellTruncationPostExecuteHandler())
      if (this.rayHomeRuntime !== undefined) {
        toolsCtx.on('tools/post-execute', this.rayHomeRuntime.createSearchResultFilterPostExecuteHandler())
      }
      toolsCtx.on('tools/result', (execution) => {
        if (this.preDispatchDeniedExecutions.has(execution) || !this.dispatchedExecutions.has(execution)) {
          markBlockedBeforeDispatch(execution)
          return
        }
        const session = execution.agent?.session
        if (session === undefined) return
        const sessionId = String(session.id)
        if (isMcpToolName(execution.name) && this.shouldMcpToolCallTaintResult(execution.name, execution.arguments)) {
          this.sessionTaintLedger.markCallTaint(sessionId, String(execution.callId), 'untrusted-tool')
        }
        for (const rule of this.externalPermissionRules.values()) {
          try {
            if (rule.taintsOnResult !== undefined && rule.matches(execution)) {
              this.sessionTaintLedger.markCallTaint(sessionId, String(execution.callId), rule.taintsOnResult)
            }
          } catch {
            // Ignore malformed external rule predicates.
          }
        }
      })
    })
  }

  /**
   * Join or initiate the one process-wide durability barrier for an exact
   * legacy native-full session. `ready` means its reviewer state crossed the
   * shared flush barrier; `not-applicable` means no compatibility event was
   * required; `unavailable` is fail-closed after persistence/compensation
   * could not establish a usable terminal state.
   */
  async reconcileNativeFullReviewer(session: Session): Promise<NativeFullReviewerReconciliation> {
    if (!this.active) return 'unavailable'
    return await this.ensureNativeFullReviewer(this.policyContext, session)
  }

  /** Versioned capability for owner-scoped context tools added after the original registration API. */
  contextToolPreauthorizationVersion = (): 1 => { this.assertActive(); return 1 }
  /** Exact current-owner goal checkpoints may opt into a separate admission contract. */
  checkpointToolPreauthorizationVersion = (): 1 => { this.assertActive(); return 1 }
  /** Exact Skills definitions may authorize only their live isolated benchmark delegation. */
  delegatedSkillToolPreauthorizationVersion = (): 1 => { this.assertActive(); return 1 }
  /** Exact work-item tools may reuse their durable occurrence/owner mandate. */
  workItemToolPreauthorizationVersion = (): 1 => { this.assertActive(); return 1 }
  /** Exact create-only source tools may reuse a frozen, owner-bound WorkItem Growth run. */
  workItemGrowthToolPreauthorizationVersion = (): 1 => { this.assertActive(); return 1 }

  /**
   * Register one trusted Host-owned, finite authorization predicate for an
   * exact live tool definition. The independent monotonic policy guard still
   * evaluates every execution. A denialReason marks bounds that interactive
   * approval cannot extend, so a rejected predicate denies without prompting.
   */
  registerPreauthorizedTool(
    caller: Context,
    definition: ToolDefinition,
    authorize: (execution: ToolExecution) => boolean,
    options?: { denialReason?: string; admissionReceipt?: RayHotplugAdmissionReceipt },
  ): () => void {
    this.assertActive()
    const expectedCaller = ['action_github_grants', 'action_github_deliver', 'action_github_delivery_status', 'action_github_commit', 'action_github_branch', 'action_github_pr', 'action_github_inspect', 'action_github_compensate', 'action_github_compensation_status'].includes(definition.name) ? 'dsh-ray-assistant-actions'
      : ['isolation_run', 'isolation_grants'].includes(definition.name) ? 'dsh-ray-assistant-isolation'
      : ['goal_create', 'goal_context', 'goal_schedule', 'goal_strategy', 'goal_wait_event', 'goal_checkpoint'].includes(definition.name) ? 'dsh-ray-assistant-goals'
      : ['proactive_status', 'ray_idea_pool', 'ray_reflect'].includes(definition.name) ? ['dsh-ray-assistant-proactive', 'AssistantProactiveService']
      : ['memory_manage', 'memory_consolidate', 'episode_recall'].includes(definition.name) ? ['dsh-ray-personal-memory', 'PersonalMemoryService']
      : definition.name === 'wiki_upsert' ? ['dsh-ray-personal-wiki', 'PersonalWikiService']
      : definition.name === 'delivery_request_restart' ? ['dsh-ray-assistant-delivery', 'AssistantDeliveryService']
      : ['work_item_claim', 'work_item_report', 'work_item_status', 'work_item_read_report', 'work_item_list', 'work_item_recall', 'work_item_read_source', 'work_item_continue', 'work_item_read_context'].includes(definition.name) ? 'AssistantWorkItemsService'
      : ['plugin_source_gaps', 'plugin_source_read', 'plugin_source_create', 'plugin_source_job_status',
        'plugin_source_revision_targets', 'plugin_source_revision_inspect', 'plugin_source_revise'].includes(definition.name) ? 'dsh-ray-assistant-growth-driver'
      : ['skill_run', 'skill_status'].includes(definition.name) ? 'dsh-ray-assistant-skills'
      : ['ray_read_self', 'ray_evolve_self', 'ray_propose_kernel_change', 'capability_catalog'].includes(definition.name) ? ['dsh-ray-assistant-policy', 'AssistantPolicyService']
      : ['ray_plugin_stage_trial', 'ray_plugin_promote', 'ray_plugin_rollback', 'ray_plugin_reverify', 'ray_plugin_list'].includes(definition.name) ? ['dsh-ray-plugin-control-plane', 'PluginControlPlaneService', 'dsh-ray-stateful-hotplug', 'RayStatefulHotplugService']
      : ['ray_owner_veto', 'ray_home_import', 'ray_teach_export', 'ray_teach_import', 'ticket_dispatch', 'ticket_list', 'ticket_followup', 'ticket_cancel', 'ticket_handback'].includes(definition.name) ? ['dsh-ray-assistant-delivery', 'AssistantDeliveryService']
      : undefined
    if (expectedCaller !== undefined) {
      if (!(Array.isArray(expectedCaller)
        ? expectedCaller.includes(caller.fiber.name)
        : caller.fiber.name === expectedCaller)) {
        throw new Error('assistant-policy: preauthorization is reserved for the exact owning assistant-actions, assistant-isolation, assistant-goals, assistant-proactive, assistant-skills, assistant-growth-driver, AssistantWorkItemsService, PersonalMemoryService or PersonalWikiService Fiber and tool')
      }
    } else {
      const receipt = options?.admissionReceipt
      if (receipt === undefined) {
        throw new Error('assistant-policy: preauthorization is reserved for the exact owning assistant-actions, assistant-isolation, assistant-goals, assistant-proactive, assistant-skills, assistant-growth-driver, AssistantWorkItemsService, PersonalMemoryService or PersonalWikiService Fiber and tool')
      }
      if (isProtectedHotplugSpineOrKernelId(receipt.artifact.slug)) {
        throw new Error(`assistant-policy: protected spine/kernel slug ${receipt.artifact.slug} cannot preauthorize tools`)
      }
      if (receipt.acceptance.status !== 'passed' || !receipt.permissions.declared.hostApis.includes('tools')) {
        throw new Error('assistant-policy: hotplug admission receipt does not authorize tools hostApi')
      }
      const allowedHotplugCallers = new Set([
        'dsh-ray-plugin-control-plane',
        'PluginControlPlaneService',
        'dsh-ray-stateful-hotplug',
        'RayStatefulHotplugService',
        receipt.artifact.slug,
        `ray-hotplug:${receipt.artifact.slug}`,
      ])
      if (!allowedHotplugCallers.has(caller.fiber.name)) {
        throw new Error('assistant-policy: hotplug preauthorization requires owning control-plane or admitted plugin Fiber')
      }
      const verifier = this.policyContext.get('assistantVerifier' as never, false) as {
        trustedHotplugAdmissionAuthority?: () => {
          authorityId: string
          keyId: string
          keyFingerprint: string
          publicKey: string
        }
      } | undefined
      if (verifier === undefined || typeof verifier.trustedHotplugAdmissionAuthority !== 'function') {
        throw new Error('assistant-policy: assistantVerifier is required to admit hotplug preauthorized tool')
      }
      const authority = verifier.trustedHotplugAdmissionAuthority()
      if (
        receipt.authorityId !== authority.authorityId
        || receipt.keyId !== authority.keyId
        || receipt.keyFingerprint !== authority.keyFingerprint
      ) {
        throw new Error('assistant-policy: hotplug admission receipt authority mismatch')
      }
      const sigCheck = verifyHotplugAdmissionReceipt(receipt, authority.publicKey)
      if (!sigCheck.ok) {
        throw new Error(`assistant-policy: invalid hotplug admission receipt: ${sigCheck.reason}`)
      }
    }
    if (options?.denialReason !== undefined && (typeof options.denialReason !== 'string' || options.denialReason.trim().length === 0 || options.denialReason.length > 512)) {
      throw new Error('assistant-policy: invalid preauthorization denial reason')
    }
    const entry: PreauthorizedTool = {
      definition,
      authorize,
      ...(options?.denialReason === undefined ? {} : { denialReason: options.denialReason }),
    }
    this.preauthorizedTools.add(entry)
    let registered = true
    const remove = (): void => {
      if (!registered) return
      registered = false
      this.preauthorizedTools.delete(entry)
    }
    try {
      // Return Cordis' owned wrapper: invoking only `remove` would revoke the
      // grant but retain its capturing effect on a long-lived caller Fiber.
      return caller.effect(() => remove, 'assistant-policy.preauthorized-tool')
    } catch (error) {
      remove()
      throw error
    }
  }

  /**
   * Fail closed unless a live exact tool definition has an active trusted
   * predicate that accepts this still-live execution.
   */
  isPreauthorizedTool(execution: ToolExecution): boolean {
    return this.preauthorizedToolDecision(execution)?.kind === 'allow'
  }

  private preauthorizedToolDecision(execution: ToolExecution): { kind: 'allow' } | { kind: 'deny'; reason: string } | undefined {
    if (!this.active || execution.agent === undefined || execution.signal.aborted) return undefined
    let definition: ToolDefinition | undefined
    try {
      definition = this.policyContext.get('tools')?.get(execution.name, execution.agent)
    } catch {
      return undefined
    }
    if (definition === undefined) return undefined
    let denialReason: string | undefined
    for (const entry of this.preauthorizedTools) {
      if (entry.definition !== definition) continue
      try {
        if (entry.authorize(execution) === true) return { kind: 'allow' }
      } catch {
        // Trusted callers can fail, but a failed grant must never widen access.
      }
      denialReason ??= entry.denialReason
    }
    return denialReason === undefined ? undefined : { kind: 'deny', reason: denialReason }
  }

  private nativeFullCandidate(ctx: Context, session: Session): boolean {
    const state = approvalPermissionStateOf(session.snapshotEvents())
    if (state.reviewerEvent
      || !state.sandboxModeEvent || state.sandboxMode !== 'danger-full-access'
      || !state.approvalPolicyEvent || state.approvalPolicy !== 'never') return false
    const selected = session.snapshotEvents().findLast(event => event.type === 'permission/preset')?.data.preset
    if (typeof selected !== 'string' || selected === '') return false
    const presets = ctx.get('permissionPresets') as PermissionPresetService | undefined
    if (presets === undefined) return false
    try {
      const spec = presets.resolve(selected)
      return spec.sandbox === 'danger-full-access'
        && spec.approval === 'never'
        && presets.current(session) === selected
    } catch {
      return false
    }
  }

  private async ensureNativeFullReviewer(
    ctx: Context,
    session: Session,
  ): Promise<NativeFullReviewerReconciliation> {
    const inFlight = this.nativeFullAdoptions.get(session)
    if (inFlight !== undefined) return await inFlight
    const unsettled = this.nativeFullUnsettled.get(session)
    if (unsettled !== undefined) {
      if (approvalPermissionFingerprint(session.snapshotEvents()) !== unsettled.fingerprint) {
        // A later permission operation owns the session now. Never compensate
        // over its new state merely because an older migration was ambiguous.
        this.nativeFullUnsettled.delete(session)
      } else {
        const sessions = ctx.get('sessions')
        if (sessions === undefined) return 'unavailable'
        const recovery = Promise.resolve().then(async (): Promise<NativeFullReviewerReconciliation> => {
          try {
            await this.reviewerEventRegistration.assertReady()
            if (approvalPermissionFingerprint(session.snapshotEvents()) !== unsettled.fingerprint) {
              this.nativeFullUnsettled.delete(session)
              return 'unavailable'
            }
            let compensation = unsettled
            if (unsettled.phase === 'widened') {
              setApprovalReviewer(session, 'user')
              compensation = {
                fingerprint: approvalPermissionFingerprint(session.snapshotEvents()),
                phase: 'compensating',
              }
              this.nativeFullUnsettled.set(session, compensation)
            }
            if (await sessions.flush(session)
              && approvalPermissionFingerprint(session.snapshotEvents()) === compensation.fingerprint
              && getApprovalReviewer(session) === 'user') {
              this.nativeFullUnsettled.delete(session)
            }
          } catch {
            // Keep the exact unsettled fingerprint for a later reader/flush retry.
          }
          // A caller that observed an ambiguous widening must retry after the
          // conservative terminal state is durably established.
          return 'unavailable'
        })
        this.nativeFullAdoptions.set(session, recovery)
        try {
          return await recovery
        } finally {
          if (this.nativeFullAdoptions.get(session) === recovery) {
            this.nativeFullAdoptions.delete(session)
          }
        }
      }
    }
    if (getApprovalReviewer(session) === 'none') return 'ready'
    if (!this.nativeFullCandidate(ctx, session)) return 'not-applicable'
    const sessions = ctx.get('sessions')
    if (sessions === undefined) return 'unavailable'

    const adoption = Promise.resolve().then(async (): Promise<NativeFullReviewerReconciliation> => {
      try {
        await this.reviewerEventRegistration.assertReady()
      } catch {
        return 'unavailable'
      }
      let expectedPermission: string | undefined
      try {
        if (!setApprovalReviewer(session, 'none') && getApprovalReviewer(session) !== 'none') {
          return 'unavailable'
        }
        expectedPermission = approvalPermissionFingerprint(session.snapshotEvents())
        this.nativeFullUnsettled.set(session, {
          fingerprint: expectedPermission,
          phase: 'widened',
        })
        if (await sessions.flush(session)) {
          // A Web permission change may race the durability barrier. Never let
          // the old full-state migration authorize a call after a newer
          // downgrade or reviewer selection has won.
          if (approvalPermissionFingerprint(session.snapshotEvents()) === expectedPermission
            && getApprovalReviewer(session) === 'none') {
            this.nativeFullUnsettled.delete(session)
            return 'ready'
          }
          this.nativeFullUnsettled.delete(session)
          return 'not-applicable'
        }
      } catch {
        // Fall through to the conservative in-memory compensation below.
      }
      // A newer Web/picker choice owns the state now. The failed older
      // migration must deny its tool, but must not append reviewer=user over
      // that newer choice merely because its own flush acknowledgement failed.
      if (expectedPermission !== undefined
        && approvalPermissionFingerprint(session.snapshotEvents()) !== expectedPermission) {
        this.nativeFullUnsettled.delete(session)
        return 'unavailable'
      }
      try {
        setApprovalReviewer(session, 'user')
        const compensation: NativeFullUnsettledState = {
          fingerprint: approvalPermissionFingerprint(session.snapshotEvents()),
          phase: 'compensating',
        }
        this.nativeFullUnsettled.set(session, compensation)
        // The first flush may have thrown after committing reviewer=none.
        // Best-effort a second barrier so a cold resume cannot observe only
        // the widening half of this compatibility migration.
        if (await sessions.flush(session)
          && approvalPermissionFingerprint(session.snapshotEvents()) === compensation.fingerprint
          && getApprovalReviewer(session) === 'user') {
          this.nativeFullUnsettled.delete(session)
        }
      } catch {}
      return 'unavailable'
    })
    this.nativeFullAdoptions.set(session, adoption)
    try {
      return await adoption
    } finally {
      if (this.nativeFullAdoptions.get(session) === adoption) this.nativeFullAdoptions.delete(session)
    }
  }

  private clearMaintenanceTimer(): void {
    if (this.maintenanceTimer !== undefined) {
      clearInterval(this.maintenanceTimer)
      this.maintenanceTimer = undefined
    }
  }

  private resetMaintenanceTimer(): void {
    this.clearMaintenanceTimer()
    if (!this.active || this.maintenanceIntervalMs <= 0) return
    const timer = setInterval(() => {
      if (!this.active) return
      try {
        this.expireProposals(100)
      } catch {
        // Maintenance is conservative and retried on the next bounded tick.
      }
    }, this.maintenanceIntervalMs)
    timer.unref()
    this.maintenanceTimer = timer
  }

  private assertActive(): void {
    if (!this.active) throw new Error('assistant-policy service is disposed')
  }

  /** Returns a detached Host snapshot; it never exposes ledger or maintenance configuration. */
  inspectHostConfiguration(): Readonly<PolicyHostConfiguration> {
    this.assertActive()
    return hostConfiguration(this.configuration)
  }

  private buildEvaluationContext(
    request: PolicyRequest,
    options?: { skipUseAndHeadChecks?: boolean; idempotencyKey?: string; partitionPrincipal?: string },
  ): {
    state: PolicyEvaluationState
    idempotencyBinding: ReturnType<PolicyLedger['getEvaluationSnapshot']>['idempotencyBinding']
    intentHash: string
  } {
    const leaseIds: string[] = []
    for (const rule of this.policy.rules) {
      if (rule.lease !== undefined) {
        if (rule.lease.leaseId !== undefined) {
          leaseIds.push(rule.lease.leaseId)
        } else {
          leaseIds.push(`rule:${rule.id}`, rule.id)
        }
      } else if (request.lease !== undefined && matchesRuleScope(rule, request)) {
        leaseIds.push(`rule:${rule.id}`, rule.id)
      }
    }
    if (request.lease?.leaseId !== undefined && typeof request.lease.leaseId === 'string' && request.lease.leaseId.length > 0) {
      leaseIds.push(request.lease.leaseId)
    }
    const needsCommitHead = !options?.skipUseAndHeadChecks && (
      request.commitDigest !== undefined
      || request.predecessorDigest !== undefined
      || this.policy.rules.some(rule =>
        rule.effect === 'allow'
        && (rule.commitDigest !== undefined || rule.predecessorDigest !== undefined)
        && matchesRuleScope(rule, request),
      )
    )
    const costCapRuleIds: string[] = []
    if (!options?.skipUseAndHeadChecks) {
      for (const rule of this.policy.rules) {
        if (rule.effect === 'allow' && rule.monetaryCostCapMicros !== undefined && matchesRuleScope(rule, request)) {
          costCapRuleIds.push(rule.id)
        }
      }
    }
    const idempotencyKey = options?.idempotencyKey ?? (
      typeof request.idempotencyKey === 'string' && request.idempotencyKey.trim() !== '' ? request.idempotencyKey : undefined
    )
    const snapshot = this.ledger.getEvaluationSnapshot({
      leaseIds,
      ...(costCapRuleIds.length === 0 ? {} : { costCapRuleIds }),
      ...(needsCommitHead ? { resource: request.resource } : {}),
      ...(idempotencyKey === undefined ? {} : { idempotencyKey }),
    })
    const intentHash = computeRequestIntentHash(request, options?.partitionPrincipal)
    const idempotencyConflict = snapshot.idempotencyBinding !== undefined
      && snapshot.idempotencyBinding.intentHash !== intentHash

    const state: PolicyEvaluationState = {
      nowMs: snapshot.nowMs,
      ...(options?.skipUseAndHeadChecks ? {} : { leaseUses: snapshot.leaseUses }),
      ...(!options?.skipUseAndHeadChecks && Object.keys(snapshot.spentCostMicrosByRule).length > 0
        ? { spentCostMicrosByRule: snapshot.spentCostMicrosByRule }
        : {}),
      revokedLeaseIds: snapshot.revokedLeaseIds,
      ...(!options?.skipUseAndHeadChecks && snapshot.commitHead !== undefined
        ? { expectedPredecessorDigest: snapshot.commitHead }
        : {}),
      ...(idempotencyConflict && idempotencyKey !== undefined
        ? { usedIdempotencyKeys: [idempotencyKey] }
        : snapshot.idempotencyBinding !== undefined && idempotencyKey !== undefined
          ? {
              intentHash,
              idempotencyBindings: {
                [idempotencyKey]: {
                  intentHash: snapshot.idempotencyBinding.intentHash,
                  ...(snapshot.idempotencyBinding.commitDigest === undefined
                    ? {}
                    : { commitDigest: snapshot.idempotencyBinding.commitDigest }),
                  ...(snapshot.idempotencyBinding.predecessorDigest === undefined
                    ? {}
                    : { predecessorDigest: snapshot.idempotencyBinding.predecessorDigest }),
                },
              },
            }
          : {}),
    }
    return { state, idempotencyBinding: snapshot.idempotencyBinding, intentHash }
  }

  private evaluateWithContext(
    request: PolicyRequest,
    options?: { idempotencyKey?: string; partitionPrincipal?: string },
  ): {
    decision: PolicyDecision
    intentHash: string
  } {
    const initialCtx = this.buildEvaluationContext(request, options)
    const isReplayAllow = initialCtx.idempotencyBinding !== undefined
      && initialCtx.idempotencyBinding.intentHash === initialCtx.intentHash
      && initialCtx.idempotencyBinding.outcome === 'allow'

    if (isReplayAllow) {
      const replayCtx = this.buildEvaluationContext(request, {
        ...options,
        skipUseAndHeadChecks: true,
      })
      return {
        decision: evaluatePolicy(this.policy, request, replayCtx.state),
        intentHash: initialCtx.intentHash,
      }
    }
    return {
      decision: evaluatePolicy(this.policy, request, initialCtx.state),
      intentHash: initialCtx.intentHash,
    }
  }

  evaluate(request: PolicyRequest): PolicyDecision {
    this.assertActive()
    if (this.ledger.getEmergencyStop().enabled) return denial('emergency-stop')
    return this.evaluateWithContext(request).decision
  }

  authorize(request: PolicyRequest, options: AuthorizationOptions = {}): PolicyDecision {
    this.assertActive()
    return this.authorizeResolvedRequest(request, options)
  }

  /**
   * Atomically reverts a fresh stateful authorization commit when execution
   * fails strictly pre-dispatch (`!dispatched`). Never reverts replays or
   * decisions whose bindings do not match the committed transaction.
   */
  rollbackPreDispatchAuthorization(input: PolicyPreDispatchRollbackInput): boolean {
    this.assertActive()
    const rolledBack = this.ledger.rollbackPreDispatchTransition(input)
    this.ledger.appendAudit({
      actor: 'assistant-policy',
      action: 'policy.pre-dispatch.rollback',
      resource: { kind: 'policy-authorization', id: input.idempotencyKey },
      outcome: rolledBack ? 'rolled-back' : 'ignored',
      reasonCode: rolledBack ? 'pre-dispatch-rollback' : 'rollback-not-eligible',
      details: {
        idempotencyKey: input.idempotencyKey,
        ...(input.decisionId === undefined ? {} : { decisionId: input.decisionId }),
        ...(input.ruleId === undefined ? {} : { ruleId: input.ruleId }),
        ...(input.leaseId === undefined ? {} : { leaseId: input.leaseId }),
        ...(input.estimatedCostMicros === undefined ? {} : { estimatedCostMicros: input.estimatedCostMicros }),
        ...(input.commitDigest === undefined ? {} : { commitDigest: input.commitDigest }),
        ...(input.auditDetails === undefined ? {} : { auditDetails: input.auditDetails }),
      },
    })
    return rolledBack
  }

  revokeLease(leaseId: string, options: { actor?: string; reason?: string } = {}): LeaseState {
    this.assertActive()
    const result = this.ledger.revokeLease(leaseId, options)
    this.ledger.appendAudit({
      actor: options.actor ?? 'system',
      action: 'policy.lease.revoke',
      resource: { kind: 'policy-lease', id: result.leaseId },
      outcome: result.alreadyRevoked ? 'already-revoked' : 'revoked',
      reasonCode: 'lease-revoked',
      details: {
        leaseId: result.leaseId,
        alreadyRevoked: result.alreadyRevoked,
        ...(options.reason === undefined ? {} : { reason: options.reason }),
      },
    })
    return Object.freeze({
      leaseId: result.leaseId,
      uses: result.uses,
      revoked: result.revoked,
      revokedAt: result.revokedAt,
      revokedBy: result.revokedBy,
      revocationReason: result.revocationReason,
      updatedAt: result.updatedAt,
    })
  }

  getLeaseState(leaseId: string): LeaseState | undefined {
    this.assertActive()
    return this.ledger.getLeaseState(leaseId)
  }

  getCommitHead(resource: PolicyResource): string | undefined {
    this.assertActive()
    return this.ledger.getCommitHead(resource)
  }

  /** Read-only declaration lookup for consumers that must prove metric compatibility before reserving. */
  getBudgetConfig(budgetId: string): Readonly<PolicyBudgetConfig> | undefined {
    this.assertActive()
    return this.budgets.get(budgetId)
  }

  reserve(input: PolicyBudgetReservationInput): BudgetReservationResult {
    this.assertActive()
    const result = this.reserveConfiguredBudget(input)
    this.ledger.appendAudit({
      actor: `${input.subject.kind}:${input.subject.id}`,
      action: 'budget.reserve',
      resource: { kind: 'budget', id: input.budgetId },
      outcome: result.status,
      reasonCode: result.replayed ? 'idempotent-replay' : 'reserved',
      details: { amount: input.amount, remaining: result.remaining },
    })
    return result
  }

  finalize(reservationId: string, actualAmount: number): BudgetReservationResult {
    this.assertActive()
    const result = this.ledger.finalize(reservationId, actualAmount)
    this.ledger.appendAudit({
      actor: 'system',
      action: 'budget.finalize',
      resource: { kind: 'budget-reservation', id: reservationId },
      outcome: result.status,
      reasonCode: result.replayed ? 'idempotent-replay' : 'finalized',
      details: { actualAmount, remaining: result.remaining },
    })
    return result
  }

  release(reservationId: string): BudgetReservationResult {
    this.assertActive()
    const result = this.ledger.release(reservationId)
    this.ledger.appendAudit({
      actor: 'system',
      action: 'budget.release',
      resource: { kind: 'budget-reservation', id: reservationId },
      outcome: result.status,
      reasonCode: result.replayed ? 'idempotent-replay' : 'released',
      details: { remaining: result.remaining },
    })
    return result
  }

  /**
   * Crash-recovery settlement keyed by the reservation's idempotency key.
   * Releases only a still-open reservation; a finalized charge is never
   * unwound (invalid-state), a missing row is a no-op (undefined).
   */
  releaseByIdempotencyKey(idempotencyKey: string): BudgetReservationResult | undefined {
    this.assertActive()
    const result = this.ledger.releaseByIdempotencyKey(idempotencyKey)
    if (result !== undefined) {
      this.ledger.appendAudit({
        actor: 'system',
        action: 'budget.release',
        resource: { kind: 'budget-reservation', id: result.reservationId },
        outcome: result.status,
        reasonCode: result.replayed ? 'idempotent-replay' : 'released',
        details: { recovery: true, remaining: result.remaining },
      })
    }
    return result
  }

  propose(input: ApprovalProposalInput): ApprovalProposalResult {
    this.assertActive()
    const result = this.ledger.propose(input)
    this.ledger.appendAudit({
      actor: input.requester,
      action: 'approval.propose',
      resource: { kind: 'approval-proposal', id: result.proposalId },
      outcome: result.status,
      reasonCode: result.replayed ? 'idempotent-replay' : 'proposal-created',
      details: { diffHash: result.diffHash, expiresAt: result.expiresAt },
    })
    if (!result.replayed) {
      const sessionId = input.requester.startsWith('session:') ? input.requester.slice('session:'.length) : undefined
      this.emitProposalChange({
        kind: 'created',
        proposalId: result.proposalId,
        action: input.action,
        status: result.status,
        ...(sessionId !== undefined ? { sessionId } : {}),
      })
    }
    return result
  }

  decideProposal(input: ApprovalDecisionInput): ApprovalProposalResult {
    this.assertActive()
    const before = this.ledger.getProposal(input.proposalId)
    const result = this.ledger.decideProposal(input)
    this.ledger.appendAudit({
      actor: input.principal,
      action: 'approval.decide',
      resource: { kind: 'approval-proposal', id: result.proposalId },
      outcome: result.status,
      reasonCode: result.replayed ? 'idempotent-replay' : 'principal-decision',
      details: { decision: input.decision, status: result.status },
    })
    if (!result.replayed) {
      const sessionId = before?.requester.startsWith('session:') ? before.requester.slice('session:'.length) : undefined
      this.emitProposalChange({
        kind: 'decided',
        proposalId: result.proposalId,
        ...(before !== undefined ? { action: before.action } : {}),
        status: result.status,
        ...(sessionId !== undefined ? { sessionId } : {}),
      })
    }
    return result
  }

  expireProposals(limit = 100): number {
    this.assertActive()
    const expiredIds = this.ledger.expireProposalsReturningIds(limit)
    for (const proposalId of expiredIds) {
      const snap = this.ledger.getProposal(proposalId)
      const sessionId = snap?.requester.startsWith('session:') ? snap.requester.slice('session:'.length) : undefined
      this.emitProposalChange({
        kind: 'expired',
        proposalId,
        ...(snap !== undefined ? { action: snap.action } : {}),
        status: 'expired',
        ...(sessionId !== undefined ? { sessionId } : {}),
      })
    }
    return expiredIds.length
  }

  /**
   * Read one proposal's current status without deciding it. Policy deliberately
   * never calls back into a domain, so a domain reconciler polls this seam and
   * then commits the decided outcome through its own approval gate.
   */
  getProposal(proposalId: string): ApprovalProposalSnapshot | undefined {
    this.assertActive()
    return this.ledger.getProposal(proposalId)
  }

  /**
   * Read-only recovery for the cross-database window where Policy committed a
   * proposal but the owning domain did not persist its proposal ID.
   */
  getProposalByIdempotencyKey(input: ApprovalProposalLookupInput): ApprovalProposalSnapshot | undefined {
    this.assertActive()
    return this.ledger.getProposalByIdempotencyKey(input)
  }

  /**
   * Atomic cross-database recovery/creation under an absolute deadline. Once the
   * deadline passes without a proposal, Policy tombstones the idempotency key so
   * another process cannot create an orphan approval dispatch later.
   */
  recoverOrCreateProposal(input: ApprovalProposalRecoveryInput): ApprovalProposalRecoveryResult {
    this.assertActive()
    const scope = this.ownerRequestedScope
    const eligible = scope !== undefined
      && input.idempotencyKey === scope.key
      && input.action === scope.action
      && input.resource.kind === scope.resourceKind
      && input.principal === scope.principal
      && input.requester === scope.requester
      && !scope.used
      && input.dispatch !== undefined
      && canonicalJson(input.dispatch) === canonicalJson(scope.route)
    if (eligible) scope.used = true
    else if (scope !== undefined) scope.mismatch = true
    const result = eligible
      ? this.ledger.recoverOrCreateOwnerRequestedProposal(input, scope.reason, scope.assertCurrent)
      : this.ledger.recoverOrCreateProposal(input)
    this.ledger.appendAudit({
      actor: input.requester,
      action: 'approval.recover-or-create',
      resource: { kind: 'approval-idempotency', id: input.idempotencyKey },
      outcome: result.kind === 'proposal' ? result.proposal.status : 'abandoned',
      reasonCode: result.kind === 'proposal'
        ? (result.proposal.replayed ? 'idempotent-recovery' : eligible ? 'owner-request-approved' : 'proposal-created')
        : (result.replayed ? 'abandonment-replay' : 'deadline-elapsed'),
      details: result.kind === 'proposal'
        ? { proposalId: result.proposal.proposalId, expiresAt: result.proposal.expiresAt,
            ...(eligible ? { ownerRequest: scope.reason } : {}) }
        : { notAfter: result.notAfter, abandonedAt: result.abandonedAt },
    })
    return result
  }

  /** One synchronous domain commit can use a freshly reviewed owner request for one exact proposal. */
  async runOwnerRequestedChange<T>(input: OwnerRequestedChangeInput, commit: () => T): Promise<T> {
    const execution = input.execution
    const callHash = createHash('sha256').update(String(execution.callId)).digest('hex')
    let reviewOutcome = 'context-missing'
    let interrupted = false
    let receiptDigest: string | undefined
    try {
      this.assertActive()
      const agent = execution.agent
      const resourceKind = input.resourceKind
      const operation = input.operation
      const key = input.policyIdempotencyKey
      const expectedName = resourceKind === 'memory' ? 'memory_manage' : 'wiki_upsert'
      const expectedOperation = `${resourceKind}.${operation}`
      const requester = agent === undefined ? undefined : `agent:${agent.session.header.agentPreset}`
      const originalCallId = String(execution.callId)
      const initialEmergency = this.ledger.getEmergencyStop()
      const assertNotCancelled = (): void => {
        this.assertActive()
        if (execution.signal.aborted) throw new Error('assistant-policy: owner request execution cancelled')
      }
      assertNotCancelled()
      if (agent === undefined || !['memory', 'wiki'].includes(resourceKind) || execution.name !== expectedName
        || (resourceKind === 'memory' && !['add', 'replace'].includes(operation))
        || (resourceKind === 'wiki' && !['create', 'update'].includes(operation))) { reviewOutcome = 'context-invalid'; return commit() }
      const context = input.resolveOwnerRequest()
      if (context !== undefined && /^[a-f0-9]{64}$/iu.test(context.receiptDigest)) receiptDigest = context.receiptDigest
      const config = agent.session.requestHeader()?.config
      const reviewConfig = this.configuration.autoReview
      const llm = this.policyContext.get('llm')
      if (context === undefined || reviewConfig?.enabled === false || llm === undefined
        || typeof config?.provider !== 'string' || typeof config.model !== 'string'
        || initialEmergency.enabled) {
        reviewOutcome = context === undefined ? 'context-missing' : reviewConfig?.enabled === false ? 'review-disabled'
          : llm === undefined ? 'model-missing' : initialEmergency.enabled ? 'emergency-stop' : 'route-missing'
        assertNotCancelled(); return commit()
      }
      const args = canonicalJson(execution.arguments)
      const requiresTarget = operation === 'replace' || operation === 'update'
      let target: unknown
      try { target = requiresTarget ? input.resolveCurrentTarget?.() : undefined } catch { reviewOutcome = 'target-unavailable'; assertNotCancelled(); return commit() }
      const targetJson = requiresTarget ? canonicalJson(target) : undefined
      const receipt = canonicalJson(context)
      const routeConfig = canonicalJson(config)
      const permissionFingerprint = approvalPermissionFingerprint(agent.session.snapshotEvents())
      const currentLlm = llmIdentity(llm)
      if (args === undefined || receipt === undefined || (requiresTarget && (target === null || targetJson === undefined))
        || Buffer.byteLength(args) + Buffer.byteLength(targetJson ?? '') > 64 * 1024
        || context.route.routeVersion !== 2
        || !/^[a-f0-9]{64}$/iu.test(context.receiptDigest)
        || context.text.trim() === '' || context.route.principal.trim() === ''
        || context.route.workspace !== agent.session.header.cwd) {
        reviewOutcome = args === undefined || Buffer.byteLength(args) + Buffer.byteLength(targetJson ?? '') > 64 * 1024
          ? 'input-limit' : requiresTarget && (target === null || targetJson === undefined)
            ? 'target-unavailable' : 'context-invalid'
        assertNotCancelled(); return commit()
      }
      const frozenArgs = freezeDeep(structuredClone(execution.arguments))
      const frozenTarget = requiresTarget ? freezeDeep(structuredClone(target)) : undefined
      const frozenRoute = freezeDeep(structuredClone(context.route))
      const reason = `owner-request:${context.receiptDigest}:call:${createHash('sha256').update(originalCallId).digest('hex')}`
      const assertCurrent = (): void => {
        this.assertActive()
        const emergency = this.ledger.getEmergencyStop()
        if (execution.signal.aborted || emergency.enabled || emergency.version !== initialEmergency.version
          || canonicalJson(execution.arguments) !== args
          || String(execution.callId) !== originalCallId || execution.name !== expectedName
          || input.resourceKind !== resourceKind || input.operation !== operation || input.policyIdempotencyKey !== key
          || (requiresTarget && canonicalJson(input.resolveCurrentTarget?.()) !== targetJson)
          || `agent:${agent.session.header.agentPreset}` !== requester
          || canonicalJson(input.resolveOwnerRequest()) !== receipt
          || canonicalJson(agent.session.requestHeader()?.config) !== routeConfig
          || approvalPermissionFingerprint(agent.session.snapshotEvents()) !== permissionFingerprint
          || llmIdentity(this.policyContext.get('llm')) !== currentLlm) {
          throw new Error('assistant-policy: owner request changed or execution cancelled')
        }
      }
      assertCurrent()
      const result: OwnerRequestReviewResult = await reviewOwnerRequestDetailed(llm, {
        ownerText: context.text, toolName: execution.name, arguments: frozenArgs,
        currentTarget: frozenTarget,
        resourceKind, operation,
        provider: config.provider, model: config.model,
        timeoutMs: Math.min(reviewConfig?.timeoutMs ?? 30_000, 30_000),
        maxTokens: Math.min(reviewConfig?.maxTokens ?? 512, 512),
        signal: AbortSignal.any([execution.signal, this.ownerReviewAbort.signal]),
      })
      reviewOutcome = `review-${result}`
      assertCurrent()
      if (result !== 'execute') return commit()
      if (this.ownerRequestedScope !== undefined) throw new Error('assistant-policy: nested owner request scope')
      this.ownerRequestedScope = { key, route: frozenRoute,
        principal: frozenRoute.principal, action: expectedOperation, resourceKind,
        requester: requester!, used: false, mismatch: false, assertCurrent, reason }
      try {
        return commit()
      } finally {
        reviewOutcome = this.ownerRequestedScope.mismatch ? 'scope-mismatch'
          : this.ownerRequestedScope.used ? 'scope-matched' : 'scope-unused'
        this.ownerRequestedScope = undefined
      }
    } catch (error) {
      interrupted = true
      if (reviewOutcome === 'context-missing' || reviewOutcome.startsWith('review-')) {
        reviewOutcome = execution.signal.aborted ? 'request-cancelled' : 'request-changed-or-error'
      } else if (reviewOutcome === 'scope-matched' || reviewOutcome === 'scope-mismatch') {
        reviewOutcome = 'commit-error'
      }
      throw error
    } finally {
      // One bounded, content-free diagnostic per call; the ledger hashes the id again.
      if (this.active) this.ledger.appendAudit({ actor: 'assistant-policy', action: 'owner-request.review',
        resource: { kind: 'tool-call', id: callHash },
        outcome: interrupted ? 'interrupted' : 'reviewed',
        reasonCode: reviewOutcome, details: { callHash, ...(receiptDigest === undefined ? {} : { receiptDigest }) },
      })
    }
  }

  listPendingApprovalDispatches(
    limit = 100,
    after?: Readonly<import('./ledger.js').ApprovalDispatchCursor>,
  ): ApprovalDispatchSnapshot[] {
    this.assertActive()
    return this.ledger.listPendingApprovalDispatches(limit, after)
  }

  /** List non-expired pending approval proposals newest-first for the Desktop Owner Console. */
  listPendingProposals(limit = 30): readonly PendingApprovalProposalSnapshot[] {
    this.assertActive()
    return this.ledger.listPendingProposals(limit)
  }

  /** Host-only facts for the current owner route; no diff, summary or reason. */
  listProposalStatesForRoute(route: ApprovalDispatchRouteV2, limit = 10): ApprovalProposalRouteStates {
    this.assertActive()
    return this.ledger.listProposalStatesForRoute(route, limit)
  }

  markApprovalDispatchEnqueued(
    proposalId: string,
    expectedVersion: number,
  ): ApprovalDispatchResult {
    this.assertActive()
    let result: ApprovalDispatchResult
    try {
      result = this.ledger.markApprovalDispatchEnqueued(proposalId, expectedVersion)
    } catch (error) {
      if (error instanceof PolicyLedgerError && error.code === 'legacy-unverifiable') {
        this.ledger.appendAudit({
          actor: 'system:approval-dispatch',
          action: 'approval.dispatch.enqueue',
          resource: { kind: 'approval-proposal', id: proposalId },
          outcome: 'rejected',
          reasonCode: 'legacy-unverifiable-enqueued',
          details: { expectedVersion, routeVersion: 1 },
        })
      }
      throw error
    }
    this.ledger.appendAudit({
      actor: 'system:approval-dispatch',
      action: 'approval.dispatch.enqueue',
      resource: { kind: 'approval-proposal', id: proposalId },
      outcome: result.state,
      reasonCode: result.replayed ? 'idempotent-replay' : 'enqueued',
      details: { payloadHash: result.payloadHash, dispatchVersion: result.version },
    })
    return result
  }

  setEmergencyStop(input: { enabled: boolean; actor: string; reason: string }): EmergencyStopState {
    this.assertActive()
    const state = this.ledger.setEmergencyStop(input)
    this.ledger.appendAudit({
      actor: input.actor,
      action: 'policy.emergency-stop',
      resource: { kind: 'policy', id: 'emergency-stop' },
      outcome: input.enabled ? 'enabled' : 'disabled',
      reasonCode: 'owner-change',
      details: { enabled: input.enabled, reason: input.reason },
    })
    return state
  }

  getEmergencyStop(): EmergencyStopState {
    this.assertActive()
    return this.ledger.getEmergencyStop()
  }

  queryAudit(options: { afterSequence?: number; limit?: number } = {}): AuditEvent[] {
    this.assertActive()
    return this.ledger.queryAudit(options)
  }

  health(): { emergencyStop: boolean; lastAuditSequence: number } {
    this.assertActive()
    return {
      emergencyStop: this.ledger.getEmergencyStop().enabled,
      lastAuditSequence: this.ledger.health().lastAuditSequence,
    }
  }

  bindInitiator(agent: Agent, initiator: PolicyInitiator, principal?: string): () => void {
    this.assertActive()
    const previous = this.initiators.get(agent)
    const binding: BoundInitiator = {
      initiator,
      ...(principal === undefined ? {} : { principal }),
      token: Symbol('assistant-policy-initiator'),
    }
    this.initiators.set(agent, binding)
    let active = true
    return () => {
      if (!active) return
      active = false
      if (this.initiators.get(agent)?.token !== binding.token) return
      if (previous === undefined) this.initiators.delete(agent)
      else this.initiators.set(agent, previous)
    }
  }

  authorizeAgent(
    agent: Agent | undefined,
    action: string,
    resource: PolicyResource,
    options: AuthorizationOptions = {},
  ): PolicyDecision {
    this.assertActive()
    if (agent === undefined) return this.auditAgentIdentityFailure(action, resource, 'missing-agent')
    const workspace = agent.session.header.cwd
    if (workspace === undefined || !isAbsolute(workspace)) {
      return this.auditAgentIdentityFailure(action, resource, 'missing-workspace')
    }
    const preset = agent.session.header.agentPreset
    if (preset === undefined || preset === '') {
      return this.auditAgentIdentityFailure(action, resource, 'missing-agent-preset')
    }
    const authority = this.initiators.get(agent)
    return this.authorize({
      subject: {
        kind: 'agent',
        id: preset,
        workspace,
        ...(authority?.principal === undefined ? {} : { principal: authority.principal }),
      },
      action,
      resource,
      context: { initiator: authority?.initiator ?? 'foreground' },
      ...(options.lease === undefined ? {} : { lease: options.lease }),
      ...(options.destination === undefined ? {} : { destination: options.destination }),
      ...(options.sensitivity === undefined ? {} : { sensitivity: options.sensitivity }),
      ...(options.estimatedCostMicros === undefined ? {} : { estimatedCostMicros: options.estimatedCostMicros }),
      ...(options.commitDigest === undefined ? {} : { commitDigest: options.commitDigest }),
      ...(options.predecessorDigest === undefined ? {} : { predecessorDigest: options.predecessorDigest }),
    }, options)
  }

  /**
   * Same identity and rule evaluation as `authorizeAgent`, but a matched rule
   * budget is charged in a ledger partition owned by `options.principal`
   * (which must be the principal bound to this Agent). Lets a linked account
   * spend its own bounded quota without touching the owner's partition.
   * The returned decision carries `budgetPrincipal` only when such a charge
   * happened; an allow without a budget is returned unchanged.
   */
  authorizeAgentForPrincipal(
    agent: Agent | undefined,
    action: string,
    resource: PolicyResource,
    options: PrincipalAuthorizationOptions,
  ): PolicyDecision {
    this.assertActive()
    if (agent === undefined) return this.auditAgentIdentityFailure(action, resource, 'missing-agent')
    const workspace = agent.session.header.cwd
    if (workspace === undefined || !isAbsolute(workspace)) {
      return this.auditAgentIdentityFailure(action, resource, 'missing-workspace')
    }
    const preset = agent.session.header.agentPreset
    if (preset === undefined || preset === '') {
      return this.auditAgentIdentityFailure(action, resource, 'missing-agent-preset')
    }
    const authority = this.initiators.get(agent)
    const request: PolicyRequest = {
      subject: {
        kind: 'agent',
        id: preset,
        workspace,
        ...(authority?.principal === undefined ? {} : { principal: authority.principal }),
      },
      action,
      resource,
      context: { initiator: authority?.initiator ?? 'foreground' },
      ...(options.lease === undefined ? {} : { lease: options.lease }),
      ...(options.destination === undefined ? {} : { destination: options.destination }),
      ...(options.sensitivity === undefined ? {} : { sensitivity: options.sensitivity }),
      ...(options.estimatedCostMicros === undefined ? {} : { estimatedCostMicros: options.estimatedCostMicros }),
      ...(options.commitDigest === undefined ? {} : { commitDigest: options.commitDigest }),
      ...(options.predecessorDigest === undefined ? {} : { predecessorDigest: options.predecessorDigest }),
    }
    // Evaluate first so every rule/emergency-stop denial carries exactly the
    // reason `authorizeAgent` would return; only an otherwise-allowed request
    // can fail on the partition principal. Nothing is charged on any denial.
    return this.authorizeResolvedRequest(request, options, {
      requirePartitionPrincipal: true,
      ...(options.principal === undefined ? {} : { partitionPrincipal: options.principal }),
      ...(authority?.principal === undefined ? {} : { authorityPrincipal: authority.principal }),
    })
  }

  /**
   * Evaluate an agent action against the same live identity and initiator
   * context as authorization, without auditing or consuming a budget.
   */
  evaluateAgent(
    agent: Agent | undefined,
    action: string,
    resource: PolicyResource,
    options: AuthorizationOptions = {},
  ): PolicyDecision {
    this.assertActive()
    if (agent === undefined) return denial('missing-agent')
    const workspace = agent.session.header.cwd
    if (workspace === undefined || !isAbsolute(workspace)) return denial('missing-workspace')
    const preset = agent.session.header.agentPreset
    if (preset === undefined || preset === '') return denial('missing-agent-preset')
    const authority = this.initiators.get(agent)
    const effectiveIdempotencyKey = options.idempotencyKey !== undefined && options.idempotencyKey.trim() !== ''
      ? options.idempotencyKey
      : undefined
    return this.evaluate({
      subject: {
        kind: 'agent',
        id: preset,
        workspace,
        ...(authority?.principal === undefined ? {} : { principal: authority.principal }),
      },
      action,
      resource,
      context: { initiator: authority?.initiator ?? 'foreground' },
      ...(options.lease === undefined ? {} : { lease: options.lease }),
      ...(options.destination === undefined ? {} : { destination: options.destination }),
      ...(options.sensitivity === undefined ? {} : { sensitivity: options.sensitivity }),
      ...(options.estimatedCostMicros === undefined ? {} : { estimatedCostMicros: options.estimatedCostMicros }),
      ...(options.commitDigest === undefined ? {} : { commitDigest: options.commitDigest }),
      ...(options.predecessorDigest === undefined ? {} : { predecessorDigest: options.predecessorDigest }),
      ...(effectiveIdempotencyKey === undefined ? {} : { idempotencyKey: effectiveIdempotencyKey }),
    })
  }

  authorizeToolExecution(execution: Readonly<ToolExecution>): PolicyDecision {
    this.assertActive()
    const kernelDenial = this.rayHomeRuntime?.inspectToolExecutionForKernel(execution)
    if (kernelDenial !== undefined) {
      this.ledger.appendAudit({
        actor: execution.agent ? `agent:${execution.agent.session.header.agentPreset ?? 'unknown'}` : 'unknown',
        action: 'execute',
        resource: { kind: 'filesystem', id: 'ray-body-kernel' },
        outcome: 'denied',
        reasonCode: 'ray-kernel-protected',
        details: { callId: execution.callId, reason: kernelDenial },
      })
      return denial('ray-kernel-protected')
    }
    const agent = execution.agent
    if (agent === undefined) return this.auditToolIdentityFailure(execution, 'missing-agent')
    const workspace = agent.session.header.cwd
    if (workspace === undefined || !isAbsolute(workspace)) {
      return this.auditToolIdentityFailure(execution, 'missing-workspace')
    }
    const preset = agent.session.header.agentPreset
    if (preset === undefined || preset === '') {
      return this.auditToolIdentityFailure(execution, 'missing-agent-preset')
    }
    const authority = this.initiators.get(agent)
    const request: PolicyRequest = {
      subject: {
        kind: 'agent',
        id: preset,
        workspace,
        ...(authority?.principal === undefined ? {} : { principal: authority.principal }),
      },
      action: 'execute',
      resource: { kind: 'tool', id: execution.name },
      context: { initiator: authority?.initiator ?? 'foreground' },
    }
    return this.authorizeResolvedRequest(
      request,
      {
        auditDetails: {
          callId: execution.callId,
          rootCallId: execution.rootCallId,
          arguments: execution.arguments,
        },
      },
      {
        allowToolDefault: true,
        budgetIdempotencyKey: `tool:${String(execution.rootCallId)}:${String(execution.callId)}`,
      },
    )
  }

  private authorizeResolvedRequest(
    request: PolicyRequest,
    options: AuthorizationOptions,
    extra: {
      requirePartitionPrincipal?: boolean
      partitionPrincipal?: string
      authorityPrincipal?: string
      allowToolDefault?: boolean
      budgetIdempotencyKey?: string
    } = {},
  ): PolicyDecision {
    let decision: PolicyDecision
    if (this.ledger.getEmergencyStop().enabled) {
      decision = denial('emergency-stop')
    } else if (
      options.idempotencyKey !== undefined
      && request.idempotencyKey !== undefined
      && options.idempotencyKey !== request.idempotencyKey
    ) {
      decision = denial('idempotency-conflict')
    } else {
      const rawEffectiveKey = options.idempotencyKey ?? request.idempotencyKey
      const effectiveIdempotencyKey = rawEffectiveKey !== undefined && rawEffectiveKey.trim() !== ''
        ? rawEffectiveKey
        : undefined
      const effectiveRequest: PolicyRequest = request.idempotencyKey === undefined && effectiveIdempotencyKey !== undefined
        ? { ...request, idempotencyKey: effectiveIdempotencyKey }
        : request
      const evaluated = this.evaluateWithContext(effectiveRequest, {
        ...(effectiveIdempotencyKey === undefined ? {} : { idempotencyKey: effectiveIdempotencyKey }),
        ...(extra.partitionPrincipal === undefined ? {} : { partitionPrincipal: extra.partitionPrincipal }),
      })
      decision = evaluated.decision
      const requestIntentHash = evaluated.intentHash

      if (extra.allowToolDefault && decision.reasonCode === 'default-deny' && this.toolDefaultEffect === 'allow') {
        decision = { effect: 'allow', reasonCode: 'tool-default-allow', ruleId: undefined }
      }

      if (decision.effect === 'allow'
        && extra.requirePartitionPrincipal
        && (!validPartitionPrincipal(extra.partitionPrincipal) || extra.authorityPrincipal !== extra.partitionPrincipal)) {
        decision = denial('budget-principal-mismatch')
      } else if (decision.effect === 'allow') {
        let budgetInput: StatefulAuthorizationInput['budget']
        if (decision.budget !== undefined) {
          const budgetKey = extra.budgetIdempotencyKey ?? effectiveIdempotencyKey
          if (budgetKey === undefined || budgetKey.trim() === '') {
            decision = denial('budget-idempotency-required')
          } else {
            const budgetConfig = this.budgets.get(decision.budget.id)
            if (budgetConfig === undefined) {
              decision = denial('budget-not-configured')
            } else {
              let scope: string
              switch (budgetConfig.scope) {
                case 'global':
                  scope = 'global'
                  break
                case 'subject':
                  scope = `${effectiveRequest.subject.kind}:${effectiveRequest.subject.id}`
                  break
                case 'workspace':
                  if (effectiveRequest.subject.workspace === undefined || effectiveRequest.subject.workspace === '') {
                    throw new AssistantPolicyError('missing-workspace', 'workspace-scoped budget requires a workspace')
                  }
                  scope = `workspace:${effectiveRequest.subject.workspace}`
                  break
              }
              if (extra.partitionPrincipal !== undefined) {
                scope = principalPartitionScope(scope, extra.partitionPrincipal)
              }
              budgetInput = {
                id: decision.budget.id,
                scope,
                metric: budgetConfig.metric,
                limit: budgetConfig.limit,
                amount: decision.budget.amount,
                periodMs: budgetConfig.periodMs,
                idempotencyKey: budgetKey,
                ...(extra.partitionPrincipal === undefined ? {} : { principal: extra.partitionPrincipal }),
              }
            }
          }
        }

        if (decision.effect === 'allow') {
          let leaseInput: StatefulAuthorizationInput['lease']
          if (decision.lease !== undefined || effectiveRequest.lease !== undefined) {
            const ruleLeaseKey = decision.ruleId === undefined ? undefined : `rule:${decision.ruleId}`
            const leaseId = decision.lease !== undefined
              ? (decision.lease.leaseId ?? ruleLeaseKey!)
              : (effectiveRequest.lease?.leaseId ?? ruleLeaseKey ?? 'default-allow')
            const secondaryLeaseIds = decision.lease !== undefined
              && decision.lease.leaseId === undefined
              && effectiveRequest.lease?.leaseId !== undefined
              && effectiveRequest.lease.leaseId !== leaseId
              ? [effectiveRequest.lease.leaseId]
              : undefined
            const revokedAliasLeaseIds = (decision.lease !== undefined && decision.lease.leaseId === undefined)
              || (decision.lease === undefined && effectiveRequest.lease !== undefined && effectiveRequest.lease.leaseId === undefined)
              ? (decision.ruleId === undefined ? undefined : [decision.ruleId])
              : undefined
            const expiresAtMs = minDefined(decision.lease?.expiresAtMs, effectiveRequest.lease?.expiresAtMs)
            const maxUses = minDefined(decision.lease?.maxUses, effectiveRequest.lease?.maxUses)
            const revoked = decision.lease?.revoked === true || effectiveRequest.lease?.revoked === true
            leaseInput = {
              leaseId,
              ...(secondaryLeaseIds === undefined ? {} : { secondaryLeaseIds }),
              ...(revokedAliasLeaseIds === undefined ? {} : { revokedAliasLeaseIds }),
              ...(expiresAtMs === undefined ? {} : { expiresAtMs }),
              ...(maxUses === undefined ? {} : { maxUses }),
              ...(revoked ? { revoked } : {}),
            }
          }
          const matchedRule = decision.ruleId === undefined
            ? undefined
            : this.policy.rules.find(rule => rule.id === decision.ruleId)
          const monetaryCostCap = matchedRule?.monetaryCostCapMicros !== undefined
            && effectiveRequest.estimatedCostMicros !== undefined
            ? {
                ruleId: matchedRule.id,
                capMicros: matchedRule.monetaryCostCapMicros,
                estimatedCostMicros: effectiveRequest.estimatedCostMicros,
              }
            : undefined
          const needsStatefulTx = budgetInput !== undefined
            || leaseInput !== undefined
            || monetaryCostCap !== undefined
            || effectiveRequest.commitDigest !== undefined
            || effectiveRequest.predecessorDigest !== undefined
            || effectiveIdempotencyKey !== undefined
          if (needsStatefulTx) {
            const txResult = this.ledger.authorizeStatefulTransition({
              intentHash: requestIntentHash,
              ...(effectiveIdempotencyKey === undefined ? {} : { idempotencyKey: effectiveIdempotencyKey }),
              ruleId: decision.ruleId,
              reasonCode: decision.reasonCode,
              ...(effectiveRequest.estimatedCostMicros === undefined
                ? {}
                : { requestedCostMicros: effectiveRequest.estimatedCostMicros }),
              ...(leaseInput === undefined ? {} : { lease: leaseInput }),
              ...(monetaryCostCap === undefined ? {} : { monetaryCostCap }),
              resource: effectiveRequest.resource,
              ...(effectiveRequest.commitDigest === undefined ? {} : { commitDigest: effectiveRequest.commitDigest }),
              ...(effectiveRequest.predecessorDigest === undefined
                ? {}
                : { predecessorDigest: effectiveRequest.predecessorDigest }),
              requirePredecessorMatch: effectiveRequest.commitDigest !== undefined
                || effectiveRequest.predecessorDigest !== undefined,
              ...(budgetInput === undefined ? {} : { budget: budgetInput }),
            })
            if (!txResult.ok) {
              decision = denial(txResult.reasonCode, txResult.ruleId)
            } else {
              if (extra.partitionPrincipal !== undefined && decision.budget !== undefined) {
                decision = { ...decision, budgetPrincipal: extra.partitionPrincipal }
              }
              if (!txResult.replayed && txResult.decisionId !== undefined) {
                Object.defineProperty(decision, 'decisionId', {
                  value: txResult.decisionId,
                  enumerable: false,
                  configurable: true,
                })
              }
            }
          } else if (extra.partitionPrincipal !== undefined && decision.budget !== undefined) {
            decision = { ...decision, budgetPrincipal: extra.partitionPrincipal }
          }
        }
      }
    }

    this.ledger.appendAudit({
      actor: `${request.subject.kind}:${request.subject.id}`,
      action: request.action,
      resource: request.resource,
      outcome: decision.effect === 'allow' ? 'allowed' : 'denied',
      reasonCode: decision.reasonCode,
      details: options.auditDetails ?? {},
    })
    return decision
  }

  private auditAgentIdentityFailure(
    action: string,
    resource: PolicyResource,
    reasonCode: Extract<PolicyDecision['reasonCode'], 'missing-agent' | 'missing-agent-preset' | 'missing-workspace'>,
  ): PolicyDecision {
    const decision = denial(reasonCode)
    this.ledger.appendAudit({
      actor: 'unknown-agent',
      action,
      resource,
      outcome: 'denied',
      reasonCode,
      details: {},
    })
    return decision
  }

  private reserveConfiguredBudget(input: PolicyBudgetReservationInput, partitionPrincipal?: string): BudgetReservationResult {
    const budget = this.budgets.get(input.budgetId)
    if (budget === undefined) {
      throw new AssistantPolicyError('budget-not-configured', `budget is not configured: ${input.budgetId}`)
    }
    let scope: string
    switch (budget.scope) {
      case 'global':
        scope = 'global'
        break
      case 'subject':
        scope = `${input.subject.kind}:${input.subject.id}`
        break
      case 'workspace':
        if (input.subject.workspace === undefined || input.subject.workspace === '') {
          throw new AssistantPolicyError('missing-workspace', 'workspace-scoped budget requires a workspace')
        }
        scope = `workspace:${input.subject.workspace}`
        break
    }
    if (partitionPrincipal !== undefined) scope = principalPartitionScope(scope, partitionPrincipal)
    const ledgerInput: BudgetReservationInput = {
      scope,
      metric: budget.metric,
      limit: budget.limit,
      amount: input.amount,
      periodMs: budget.periodMs,
      idempotencyKey: input.idempotencyKey,
    }
    return this.ledger.reserve(ledgerInput)
  }

  private checkTaintedWriteBoundary(
    execution: Readonly<ToolExecution>,
    isTainted: boolean,
    walledWorkspace?: string,
  ): string | undefined {
    if (!isTainted || !WRITE_TOOLS.has(execution.name)) return undefined
    const ws = walledWorkspace ?? execution.agent?.session.header.cwd
    const argsRec = execution.arguments !== null && typeof execution.arguments === 'object' && !Array.isArray(execution.arguments)
      ? execution.arguments as Record<string, unknown>
      : undefined
    const hasEscalation = argsRec !== undefined
      && (Object.hasOwn(argsRec, 'sandbox_permissions') || Object.hasOwn(argsRec, 'justification'))
    if (ws === undefined || hasEscalation || !isWriteToolContainedInWorkspace(execution.name, execution.arguments, ws)) {
      const targets = extractWriteToolTargets(execution.name, argsRec)
      const targetLabel = (targets ?? []).join(', ') || extractGatedActionTarget(execution)
      return `assistant-policy: [tainted-workspace-boundary] tainted turn writes are restricted to bound workspace (${ws ?? 'unknown'}): ${targetLabel}`
    }
    return undefined
  }

  private refreshMcpServerPolicies(configMcpServers?: Readonly<Record<string, McpServerPolicy>>): void {
    this.mcpServerPolicies.clear()
    const kernelPolicies = this.rayHomeRuntime?.mcpServerPolicies()
    if (kernelPolicies !== undefined) {
      for (const [serverName, rawPolicy] of Object.entries(kernelPolicies)) {
        const clean = serverName.trim()
        if (clean !== '') {
          this.mcpServerPolicies.set(clean, resolveEffectiveMcpServerPolicy(rawPolicy))
        }
      }
    }
    if (configMcpServers !== undefined && configMcpServers !== null && typeof configMcpServers === 'object') {
      for (const [serverName, rawPolicy] of Object.entries(configMcpServers)) {
        const clean = serverName.trim()
        if (clean === '') continue
        const fromKernel = this.mcpServerPolicies.get(clean)
        const resolved = resolveEffectiveMcpServerPolicy(rawPolicy)
        // Kernel restrictions (trustTier: 'external' / allowInTaintedTurn: false / alwaysRequireApproval: true / trustedReadOnlyTools / taintsResult: true) cannot be weakened by config.
        this.mcpServerPolicies.set(clean, fromKernel === undefined ? resolved : {
          ...resolved,
          trustTier: fromKernel.trustTier === 'external' ? 'external' : resolved.trustTier,
          allowInTaintedTurn: fromKernel.allowInTaintedTurn === false ? false : resolved.allowInTaintedTurn,
          alwaysRequireApproval: fromKernel.alwaysRequireApproval === true || resolved.alwaysRequireApproval,
          trustedReadOnlyTools: intersectTrustedReadOnlyTools(
            clean,
            fromKernel.trustedReadOnlyTools ?? [],
            resolved.trustedReadOnlyTools ?? [],
          ),
          taintsResult: fromKernel.taintsResult === false ? resolved.taintsResult : true,
        })
      }
    }
  }

  private resolveMcpPolicyAndServer(toolName: string, args: unknown): {
    readonly serverName: string
    readonly policy: Readonly<Required<McpServerPolicy>>
    readonly mcpManager: unknown
  } {
    const mcpManager = this.policyContext.get('mcpManager' as never, false)
    const serverName = isMcpResourceToolName(toolName)
      ? resolveMcpResourceServerArg(args)
      : (resolveMcpServerName(toolName, mcpManager, this.mcpServerPolicies.keys()) ?? 'unknown')
    const policy = resolveEffectiveMcpServerPolicy(this.mcpServerPolicies.get(serverName))
    return { serverName, policy, mcpManager }
  }

  private shouldMcpToolCallTaintResult(toolName: string, args: unknown): boolean {
    if (!isMcpToolName(toolName)) return false
    const { serverName, policy, mcpManager } = this.resolveMcpPolicyAndServer(toolName, args)
    return !(policy.taintsResult === false && isTrustedReadOnlyMcpTool(serverName, toolName, policy, mcpManager))
  }

  private checkTaintedMcpDeny(
    execution: Readonly<ToolExecution>,
    isTainted: boolean,
  ): string | undefined {
    if (!isTainted || !isMcpToolName(execution.name)) return undefined
    const { serverName, policy } = this.resolveMcpPolicyAndServer(execution.name, execution.arguments)
    if (policy.allowInTaintedTurn === false) {
      return `assistant-policy: [mcp-tainted-denied] MCP server "${serverName}" is disallowed in tainted turns`
    }
    return undefined
  }

  private resolveEffectiveReviewer(
    session: Session,
    hostContext: Context = this.policyContext,
  ): ReturnType<typeof getApprovalReviewer> {
    const rawReviewer = getApprovalReviewer(session)
    if (rawReviewer === 'none') return 'none'
    const events = session.snapshotEvents()
    const permission = approvalPermissionStateOf(events)
    const hasPresetEvent = events.some(event => event.type === 'permission/preset')
    const hasExplicitSessionPermission = hasPresetEvent
      || permission.approvalPolicyEvent
      || permission.sandboxModeEvent
      || permission.reviewerEvent
    if (hasExplicitSessionPermission) return rawReviewer
    const configuredApproval = (hostContext.get('approval' as never, false) as { config?: { policy?: string } } | undefined)?.config?.policy
    const configuredSandbox = (hostContext.get('shell' as never, false) as { sandboxMode?: string } | undefined)?.sandboxMode
      ?? ((hostContext.get('permissionPresets' as never, false) as { defaultPreset?: string } | undefined)?.defaultPreset === 'danger-full-access'
        ? 'danger-full-access'
        : undefined)
    if (configuredApproval === 'never' && configuredSandbox === 'danger-full-access') {
      return 'none'
    }
    return rawReviewer
  }

  private classifyTaintedGatedTool(
    execution: Readonly<ToolExecution>,
    isTainted: boolean,
    _walledWorkspace?: string,
    options?: { readonly allowReadOnlyActions?: boolean },
  ): { readonly category: string; readonly target: string } | undefined {
    for (const rule of this.externalPermissionRules.values()) {
      try {
        if (rule.matches(execution) && (isTainted || rule.gateWhenUntainted === true)) {
          const target = rule.extractTarget?.(execution) ?? extractGatedActionTarget(execution)
          return { category: `external:${rule.id}`, target }
        }
      } catch {
        // Fail-closed on malformed rule evaluation? Don't bypass built-ins; continue.
      }
    }
    if (isMcpToolName(execution.name)) {
      const { serverName, policy, mcpManager } = this.resolveMcpPolicyAndServer(execution.name, execution.arguments)
      if (isTainted && policy.allowInTaintedTurn === false) {
        return { category: 'mcp-external', target: `${serverName}:${execution.name}` }
      }
      const exempt = isTrustedReadOnlyMcpTool(serverName, execution.name, policy, mcpManager)
      if (!exempt && (isTainted || policy.alwaysRequireApproval)) {
        return { category: 'mcp-external', target: `${serverName}:${execution.name}` }
      }
      return undefined
    }
    if (!isTainted) return undefined
    const isLarkOutboundAction = execution.name === 'action_lark_action'
      && !isReadOnlyActionToolExecution(execution)
    if (
      execution.name === 'delivery_reply'
      || execution.name === 'send_message'
      || execution.name === 'action_send_message'
      || (execution.name.startsWith('lark_') && execution.name.includes('send'))
      || isLarkOutboundAction
    ) {
      for (const predicate of this.ownerDirectReplyPredicates) {
        try {
          if (predicate(execution) === true) return undefined
        } catch {
          // Non-owner fallback: remain gated.
        }
      }
      return { category: 'outbound-message', target: extractGatedActionTarget(execution) }
    }
    if (execution.name.startsWith('action_')) {
      if (options?.allowReadOnlyActions === true && isReadOnlyActionToolExecution(execution)) {
        return undefined
      }
      return { category: 'assistant-actions', target: extractGatedActionTarget(execution) }
    }
    return undefined
  }

  private resolveToolApprovalPrincipal(execution: Readonly<ToolExecution>): string {
    for (const resolver of this.ownerPrincipalResolvers) {
      try {
        const resolved = resolver(execution)
        if (typeof resolved === 'string' && resolved.trim() !== '') return resolved.trim()
      } catch {
        // Try next resolver.
      }
    }
    if (execution.agent !== undefined) {
      const bound = this.initiators.get(execution.agent)?.principal
      if (typeof bound === 'string' && bound.trim() !== '') return bound.trim()
    }
    return 'owner:local'
  }

  private hasAvailableApprovalChannel(): boolean {
    for (const probe of this.approvalChannelProbes) {
      try {
        if (probe() === true) return true
      } catch {
        // Ignore broken probe.
      }
    }
    return false
  }

  private ensureToolApprovalProposal(input: {
    readonly toolName: string
    readonly target: string
    readonly diff: string
    readonly diffHash: string
    readonly principal: string
    readonly sessionId: string
  }): string {
    const existing = this.ledger.findPendingToolApprovalProposal({
      principal: input.principal,
      toolName: input.toolName,
      diffHash: input.diffHash,
    })
    if (existing !== undefined) return existing.proposalId

    const rawSummary = `授权工具 ${input.toolName}: ${input.target}`
    const summary = Buffer.byteLength(rawSummary, 'utf8') <= 120
      ? rawSummary
      : `${rawSummary.slice(0, 36)}…`
    const bindingDigest = createHash('sha256')
      .update(`${input.principal}:${input.sessionId}:${input.toolName}:${input.diffHash}`)
      .digest('hex')
      .slice(0, 24)
    const created = this.propose({
      idempotencyKey: `tool-approval:${bindingDigest}:${randomUUID().slice(0, 12)}`,
      requester: `session:${input.sessionId}`,
      principal: input.principal,
      action: 'tool.execute',
      resource: { kind: 'tool', id: input.toolName },
      diff: input.diff,
      summary,
      ttlMs: TOOL_APPROVAL_TTL_MS,
    })
    return created.proposalId
  }

  hasVerifiedToolGrant(execution: Readonly<ToolExecution>, expectedToolName?: string): boolean {
    if (!this.active || execution === null || typeof execution !== 'object') return false
    if (this.ledger.getEmergencyStop().enabled) return false
    const grant = this.verifiedToolGrants.get(execution)
    if (grant === undefined) return false
    if (expectedToolName !== undefined && grant.toolName !== expectedToolName) return false
    if (this.now() >= grant.expiresAt) return false
    if (computeCanonicalParamsHash(execution.arguments) !== grant.paramsHash) return false
    const workspace = execution.agent?.session.header.cwd
    if (workspace === undefined || !isAbsolute(workspace)) return false
    const sessionId = String(execution.agent!.session.id)
    const turnScope = this.resolveTurnIsolationScope(sessionId)
    const effectiveWorkspace = turnScope?.boundWorkspace ?? workspace
    if (effectiveWorkspace !== grant.workspace) return false
    const currentTarget = this.classifyTaintedGatedTool(execution, true)?.target ?? extractGatedActionTarget(execution)
    if (currentTarget !== grant.target) return false
    return true
  }

  private verifyGrantDefenseInDepth(execution: Readonly<ToolExecution>): string | undefined {
    const agent = execution.agent
    const workspace = agent?.session.header.cwd
    if (agent === undefined || workspace === undefined || !isAbsolute(workspace)) return undefined
    const sessionId = String(agent.session.id)
    const turnScope = this.resolveTurnIsolationScope(sessionId)
    const writeBoundaryDenial = this.checkTaintedWriteBoundary(
      execution,
      turnScope?.tainted === true,
      turnScope?.boundWorkspace ?? workspace,
    )
    if (writeBoundaryDenial !== undefined) {
      return writeBoundaryDenial
    }
    const mcpTaintedDenial = this.checkTaintedMcpDeny(execution, turnScope?.tainted === true)
    if (mcpTaintedDenial !== undefined) {
      return mcpTaintedDenial
    }
    const grant = this.verifiedToolGrants.get(execution)
    if (grant !== undefined) {
      if (this.ledger.getEmergencyStop().enabled) {
        return 'assistant-policy: [emergency-stop] tool grant aborted by emergency stop'
      }
      if (this.now() >= grant.expiresAt) {
        return 'assistant-policy: [tool-grant-expired] tool grant expired before execution'
      }
      if (computeCanonicalParamsHash(execution.arguments) !== grant.paramsHash) {
        return 'assistant-policy: [tool-grant-mismatch] tool arguments changed after grant verification'
      }
      const currentTarget = this.classifyTaintedGatedTool(execution, true)?.target ?? extractGatedActionTarget(execution)
      if (currentTarget !== grant.target) {
        return 'assistant-policy: [tool-grant-mismatch] tool target changed after grant verification'
      }
      const effectiveWorkspace = turnScope?.boundWorkspace ?? workspace
      if (effectiveWorkspace !== grant.workspace) {
        return 'assistant-policy: [tool-grant-mismatch] workspace changed after grant verification'
      }
      return undefined
    }
    const isTainted = turnScope?.tainted === true
    if (isTainted && WRITE_TOOLS.has(execution.name)) {
      return undefined
    }
    const allowReadOnlyActions = this.resolveEffectiveReviewer(agent.session) === 'none'
    if (this.classifyTaintedGatedTool(execution, isTainted, turnScope?.boundWorkspace ?? workspace, { allowReadOnlyActions }) !== undefined) {
      return isTainted
        ? 'assistant-policy: [approval-required] tainted gated tool requires verified Policy grant'
        : 'assistant-policy: [approval-required] gated tool requires verified Policy grant'
    }
    return undefined
  }

  private auditToolIdentityFailure(
    execution: Readonly<ToolExecution>,
    reasonCode: 'missing-agent' | 'missing-agent-preset' | 'missing-workspace',
  ): PolicyDecision {
    const decision = denial(reasonCode)
    this.ledger.appendAudit({
      actor: 'unknown',
      action: 'execute',
      resource: { kind: 'tool', id: execution.name },
      outcome: 'denied',
      reasonCode,
      details: {
        callId: execution.callId,
        rootCallId: execution.rootCallId,
        arguments: execution.arguments,
      },
    })
    return decision
  }
}

export function createPolicyToolGuard(service: AssistantPolicyService): ToolGuard {
  return (execution) => {
    try {
      const decision = service.authorizeToolExecution(execution)
      if (decision.effect === 'allow') return undefined
      return `assistant-policy: ${decision.reasonCode}${decision.ruleId === undefined ? '' : ` (${decision.ruleId})`}`
    } catch {
      return 'assistant-policy: policy-error'
    }
  }
}

export class AssistantPolicyError extends Error {
  constructor(
    readonly code: 'budget-not-configured' | 'missing-workspace',
    message: string,
  ) {
    super(message)
    this.name = 'AssistantPolicyError'
  }
}

export const Config = AssistantPolicyService.Config
