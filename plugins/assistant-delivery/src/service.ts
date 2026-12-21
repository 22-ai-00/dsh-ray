import { engineeringContextData, validateWorkItemEngineeringMaterial, frameWorkItemEngineeringContext, pageWorkItemEngineeringContext,
  type WorkItemEngineeringMaterial, type EngineeringRootInput, type OwnerWorkItemEngineeringContextLocator,
  type OwnerWorkItemEngineeringContextExpectation, type OwnerWorkItemEngineeringContextReadInput, type OwnerWorkItemEngineeringContextPage,
  type OwnerWorkItemEngineeringContext, type OwnerWorkItemEngineeringContextSource } from './work-item-engineering-context.js'
import type { WorkItemFeedbackIntent, WorkItemFeedbackSource, WorkItemFeedbackSelection, OwnerWorkItemLearningTask, OwnerLearningSourceExpectation, OwnerLearningSourceSnapshot, OwnerWorkItemLearningTaskFenceInput } from './work-item-feedback.js'
import type { TrustedWorkItemOwnerFeedbackProof } from '@dsh-ray/assistant-evaluation'
import { workItemReplyCanonical, workItemReplyDigest, type WorkItemReportTarget, type WorkItemReplySource, type WorkItemReplyConsumerRegistration, type WorkItemReplyReadInput, type WorkItemReplyListInput } from './work-item-replies.js'
import type { StoredWorkItemReport } from './work-item-replies-store.js'
import { chmodSync, mkdirSync, readFileSync } from 'node:fs'
import { homedir } from 'node:os'
import { isAbsolute, join, resolve } from 'node:path'
import { isProxy } from 'node:util/types'
import { createHash, randomBytes, randomUUID } from 'node:crypto'
import { Context, Service, symbols } from '@deepseek-ai/cordis'
import type { Agent } from '@deepseek-ai/dsh-agent'
import { createUserMessage, type GenerateOptions, type StreamChunk, type UserMessage } from '@deepseek-ai/dsh-llm'
import type { ToolDefinition, ToolExecution } from '@deepseek-ai/dsh-tools'
import type {} from '@deepseek-ai/dsh-tool-registry-ptc/types'
import { SessionId, type SessionEvent } from '@deepseek-ai/dsh-session'
import type { ApprovalOutcome, ApprovalRequest } from '@deepseek-ai/dsh-user-approval'
import type { AskUserQuestionAnswer, AskUserQuestionRequest } from '@deepseek-ai/dsh-user-questions'
import Schema from '@deepseek-ai/schemastery'
import { RestartStore, type RestartRecord } from './restart-store.js'
import { restartDigest, type RestartConfig } from './restart-runtime.js'
import { installDiagnosticStderrExporter } from './stderr-logger.js'
import { version } from './version.js'
import { acceptanceCanonicalJson, goalDefinitionSituation } from '@dsh-ray/task-acceptance-contract'
import {
  approvalReviewerOf,
  type ApprovalProposalSnapshot,
  type ApprovalReviewer,
  type ApprovalDispatchRouteV2,
  type AssistantPolicyService,
  type PolicyDecision,
  type ProposalChangeEvent,
} from '@dsh-ray/assistant-policy'
import type {
  AssistantEvaluationService,
  TrustedTaskLearningProjectionReceipt,
  TrustedDeliveryEvaluationClaims,
  TrustedDeliveryEvaluationRegistration,
} from '@dsh-ray/assistant-evaluation'

// Cross-package wire literal, kept locally so this bundle can load without the
// optional assistant-evaluation peer installed (a value import would defeat
// peerDependenciesMeta.optional at module link time).  Must stay identical to
// TRUSTED_EVALUATION_PRODUCER_PROTOCOL in assistant-evaluation.
const TRUSTED_EVALUATION_PRODUCER_PROTOCOL = 'assistant-evaluation/trusted-producer/v1' as const

import {
  ASSISTANT_GROWTH_CONTRACT_VERSION,
  defaultRayPluginStatePath,
  growthObjectDigest,
  isSourceOwnerContinuation,
  resolveConfiguredRayHome,
  validateResolvedWorkflowAutomationTemplate,
  validateWorkflowAutomationTemplate,
  validateWorkflowScope,
  validateWorkflowTraceProjectionReceipt,
  workflowArgumentShapeDigest,
  type GrowthWorkflowTraceSourceRegistration,
  type ResolvedWorkflowAutomationTemplate,
  type WorkflowAutomationTemplate,
  type WorkflowScope,
  type WorkflowTraceSink,
} from '@dsh-ray/assistant-growth-contract'
import {
  DeliveryAdapterRegistry,
  DeliveryCoordinator,
  InboundCoordinator,
  type InboundMessageProcessor,
} from './coordinator.js'
import {
  DeliveryStore,
  DeliveryStoreError,
  type CommitOwnerAnchoredWorkflowTraceResult,
  type OwnerCanonicalSession,
  type OwnerRouteDispatchGuard,
} from './store.js'
import { DshDeliveryRuntime, redactOwnerLearningReply } from './agent-runtime.js'
import { listLarkSlashCommandSpecs, type LarkSlashCommandDescriptor } from './command-catalog.js'
import {
  buildFallbackContinuityHandoff,
  isContinuityHandoffEvent,
  DEFAULT_CONTINUITY_HANDOFF_MAX_BYTES,
  DEFAULT_CONTINUITY_HANDOFF_MAX_TURNS,
  DEFAULT_CONTINUITY_MAX_BYTES,
  DEFAULT_CONTINUITY_MAX_EVENTS,
  DEFAULT_CONTINUITY_MAX_PERSISTED_BYTES,
  DEFAULT_CONTINUITY_PREWARM_RATIO,
  estimateSessionEventsBytes,
  hasOpenTurnInSessionEvents,
  resolveSessionContinuityConfig,
  type ContinuityHandoffPayload,
  type ContinuityRolloverOutcome,
  type ContinuityRolloverReason,
  type PreparedContinuityRollover,
  type ResolvedSessionContinuityConfig,
  type SessionContinuityConfig,
} from './session-continuity.js'
import { parseOwnerVetoArgs } from './session-commands.js'
import {
  RayWorkerTicketRuntime,
  type RayWorkerCompletionJudgeInput,
  type RayWorkerCompletionJudgeResult,
  type RayWorkerTicketSnapshot,
} from './ray-worker-runtime.js'
import type { OwnerApprovalStatusRead } from './approval-status-context.js'
import { DeliverySessionLeases, SessionLeaseUnavailable } from './session-lease-runtime.js'
import { NativeWebOwner, type NativeWebOwnerConfig, type NativeWebOwnerAccess } from './native-web-owner.js'
import {
  validateOwnerGoalOutcomeFeedbackLocator,
  validateOwnerGoalOutcomeFeedbackProof,
  type DeliveryGoalWakeInput,
  type DeliveryGoalWakeResult,
  type OwnerGoalOutcomeFeedbackLocator,
  type OwnerGoalOutcomeFeedbackProof,
} from './goal-wake-types.js'
import type { AcceptanceContract, AcceptanceHandle, ForegroundExecution, TaskAcceptanceRegistration } from './acceptance.js'
import {
  IN_PROCESS_RELOAD_DENYLIST,
  createInProcessReloadRuntime,
  type InProcessReloadRuntime,
} from './in-process-reload-runtime.js'
import type { ForegroundTerminationObservation } from './foreground-termination.js'
import { isSynchronousForegroundObservationHandle, validForegroundObservationRegistration,
  type ForegroundTaskIdentity, type ForegroundTaskObservationRegistration,
  type ForegroundToolCallAttestation, type OwnerForegroundToolInput } from './foreground-observation.js'
import { InboundImageMaterializer } from './inbound-images.js'
import { assessAttention, assessAttentionSplit, attentionOverCap, attentionSplitWindowMs, convertOverCapAttention, NOTIFICATION_OUTCOME_FACTS_PROTOCOL,
  type AttentionAuditEntry, type AttentionEnvelope, type AttentionLane, type AttentionPurpose, type NotificationOutcomeFact, linkedReportKeyPrefix, linkedReportMetadataPrefix } from './attention.js'
import { ProgressAttentionAudit, type ProgressAttentionAuditPage } from './progress-attention.js'
import { AttentionRejectionLog, attentionEnforcementReasons, type AttentionRejectionEntry, type AttentionRejectionPage,
  type AttentionRejectionReason } from './attention-enforcement.js'
import { registerDeliveryTools } from './tools.js'
import {
  bindingMatchesOwnerRoute,
  canonicalBackgroundSourceId as canonicalHostBackgroundSourceId,
  canonicalConversation,
  canonicalLocalOperatorId,
  canonicalOwnerRouteAuthority,
  externalPrincipalId,
  ownerRouteAuthorityHash,
  ownerRouteBindingSnapshot,
} from './canonical.js'
import {
  isExactDeliveryCommand,
  parseDeliveryCommand,
  type OwnerSelfIterationAction,
  type ParsedOwnerSelfIterationCommand,
  type ParsedOwnerVersionQuery,
} from './session-commands.js'
import {
  interruptedTurnNoticeForFailureCode,
  isNotifiableInterruptedFailureCode,
  type ReloadInterruptionFailureCode,
} from './interrupted-notices.js'
import {
  collectDeliveryVersionReport,
  type AssistantVersionReport,
} from './version-query.js'
import { deliveryT1PreferenceKeys, deliveryT1PreferenceValues } from './learning-command.js'
import {
  assertReplyReplayAllowed,
  blockAgentRepliesForReplay as createReplyReplayBlock,
  type ReplyReplayBlockConfig,
  type ReplyReplayBlockHandle,
} from './reply-replay.js'
import {
  feedbackSignalInput,
  naturalOwnerReplyWithoutQuotes,
  parseFeedbackCommand,
  parseNaturalObjectiveFeedback,
  parseNaturalOwnerReply,
  objectiveStateMessage,
  classifyNaturalPreferenceDirective,
  observedResponseLanguage,
  type FeedbackSignalSelection,
} from './feedback-command.js'
import type { WorkflowCommand } from './workflow-command.js'
import {
  applyNonPreferenceConfigMutation,
  applyOwnerConsoleConversationMutation,
  buildConfigPickerSnapshot,
  OWNER_CONSOLE_PROCESS_LOGS_KEY,
  parseT1ConversationSelections,
  readOwnerConsoleShowProcessLogs,
  redactConfigSecret,
  T1_TEXT_KEY_ALIASES,
  validateOwnerConsoleConversationMutation,
  type AgentDefaultModelLike,
  type CredentialsLike,
  type PreferenceLearningLike,
  type SettingsFormsLike,
} from './config-control.js'
import type { LlmRuntime } from '@deepseek-ai/dsh-llm'
import type { ConfigCommandCategory } from './session-commands.js'
import {
  DELIVERY_PREFERENCE_PROJECTION_PROTOCOL,
  TRUSTED_DELIVERY_PRESENTATION_PRODUCER_PROTOCOL,
} from './types.js'
import type {
  ActiveOwnerDmTarget,
  BusyFrontSteerConfig,
  ConfigCategoryId,
  ConfigPickerActionInput,
  ConfigPickerActionResult,
  ConfigPickerIntent,
  ConversationBinding,
  ConversationModelSelection,
  ConversationRef,
  DeliveryAdapter,
  DeadLetterResolutionResult,
  DeliveryLearningControlAction,
  DeliveryLearningControlReceipt,
  DeliveryLearningControlRequest,
  DeliveryOwnerLineage,
  DeliveryPreferenceEvent,
  DeliveryPreferenceCompletion,
  DeliveryPreferenceFeedbackReceipt,
  DeliveryPreferenceObservation,
  DeliveryPreferenceRegistration,
  DeliveryPreferenceProducer,
  DeliveryPreferencePrincipalAttestation,
  DeliveryPreferenceTurnAttestation,
  DeliveryProgressIntent,
  DeliveryProgressUpdate,
  DeliveryPresentationUpdate,
  DeliveryToolApprovalRequest,
  FrontFastLaneConfig,
  InboundCoalesceConfig,
  DeliveryUserQuestionOutcome,
  DeliveryUserQuestionRequest,
  DeliveryInboundIntakeObserver,
  DeliveryInboundIntakeSignal,
  DeliveryInboundObservation,
  ExternalPrincipalKey,
  ConversationKind,
  InboundEnvelope,
  InboxRecord,
  ModelPickerIntent,
  ModelPickerSlotsSnapshot,
  ModelPickerState,
  ModelPickerTarget,
  ModelRouteRef,
  ModelSelectionResult,
  ModelSelectionSettlementInput,
  ModelSelectionTerminalResult,
  OwnerRouteAuthority,
  OwnerRouteScopeSummary,
  OwnerForegroundTaskSourceScope,
  OwnerForegroundTaskSource,
  OwnerForegroundTaskSourceCursor,
  OwnerForegroundTaskSourcePage,
  OwnerForegroundTaskSourceContent,
  OwnerForegroundTaskInput,
  OwnerForegroundTaskSourceRef,
  OwnerApprovalForPreferenceInput,
  OwnerApprovalForPreferenceResult,
  OwnerAliasForegroundToolCallAttestation,
  OwnerAliasReceipt,
  OwnerRouteStateInspection,
  OwnerRouteValidationReceipt,
  OwnerRouteBindingReceipt,
  OutboundIntent,
  OutboxRecord,
  PairingChallenge,
  PermissionPickerIntent,
  ResolvedOwnerRoute,
  StoredDeliveryPresentation,
  TrustedDeliveryPresentationProducer,
  TrustedDeliveryPresentationRegistration,
} from './types.js'

const trustedDeliveryPreferenceProducers = new WeakSet<object>()
const deliveryPreferenceProducerProbe = Symbol('assistant-delivery.preference-producer-probe')

/** A wake finalizes an already-flushed native Web reply, or creates one external outbox intent. */
export type DeliveryGoalWakeResultPublication = OutboxRecord | Readonly<{ kind: 'native-session'; sessionId: string }>

/**
 * Process-local authenticity against accidental service-slot collisions. The
 * private symbol is never exported, so copying the public method shape is not
 * enough to solicit a genuine registration. This is not an OS/process sandbox
 * boundary against code already executing inside the trusted Host process.
 */
export function isTrustedDeliveryPreferenceProducer(
  value: unknown,
): value is DeliveryPreferenceProducer {
  if (typeof value !== 'object' || value === null) return false
  try {
    const probe = (value as Record<PropertyKey, unknown>)[deliveryPreferenceProducerProbe]
    if (typeof probe !== 'function') return false
    const exact = (probe as () => unknown)()
    return typeof exact === 'object' && exact !== null
      && trustedDeliveryPreferenceProducers.has(exact)
  } catch {
    return false
  }
}

const learningMetadataPrefix = 'dsh.learning.'
const automationObjectiveFeedbackFooter = [
  '',
  '---',
  '任务结果反馈：直接回复本消息并发送 `/feedback achieved`、`/feedback partial` 或 `/feedback not-achieved`。',
  '`helpful` 等只记录偏好，不会被当成任务成败。',
].join('\n')
const goalOutcomeFeedbackFooter = [
  '',
  '---',
  '目标结果反馈：直接回复本消息并发送 `/feedback achieved`、`/feedback partial` 或 `/feedback not-achieved`。',
  '`helpful` 等只记录偏好，不会被当成目标成败。',
].join('\n')
const goalWakeCompletionNotice = '目标已通过独立验收并完成。'

interface GoalOutcomeFeedbackAuthority {
  issueOwnerGoalOutcomeFeedbackTarget(locator: Readonly<OwnerGoalOutcomeFeedbackLocator>): unknown
  resolveOwnerGoalOutcomeFeedbackTarget(capability: unknown): Readonly<OwnerGoalOutcomeFeedbackProof>
}

function isGoalOutcomeFeedbackAuthority(value: unknown): value is GoalOutcomeFeedbackAuthority {
  return typeof value === 'object' && value !== null
    && typeof (value as Partial<GoalOutcomeFeedbackAuthority>).issueOwnerGoalOutcomeFeedbackTarget === 'function'
    && typeof (value as Partial<GoalOutcomeFeedbackAuthority>).resolveOwnerGoalOutcomeFeedbackTarget === 'function'
}

interface AutomationDeliveryEvidenceResolver {
  resolveDeliveryEvidence(input: {
    automationId: string
    runId: string
    expectedWorkspace: string
    expectedBindingId: string
    expectedOutputDigest: string
  }): Readonly<{
    schemaVersion: 1
    source: 'assistant-automations'
    executionKind: 'agent'
    automationId: string
    runId: string
    occurrenceId: string
    workspace: string
    agentPreset: string
    bindingId: string
    situation: string
    occurredAt: number
    executionStatus: 'succeeded'
    outputDigest: string
    proofDigest: string
  }> | undefined
}

function isAutomationDeliveryEvidenceResolver(value: unknown): value is AutomationDeliveryEvidenceResolver {
  return typeof value === 'object' && value !== null
    && typeof (value as Partial<AutomationDeliveryEvidenceResolver>).resolveDeliveryEvidence === 'function'
}

function registrationOwnedByEvaluation(
  registration: Readonly<TrustedDeliveryEvaluationRegistration>,
): boolean {
  const candidate = registration as Readonly<TrustedDeliveryEvaluationRegistration> & Readonly<{
    owner?: Readonly<{
      ownsTrustedDeliveryEvaluationRegistration(
        value: Readonly<TrustedDeliveryEvaluationRegistration>,
      ): boolean
    }>
  }>
  try {
    return typeof candidate.owner === 'object' && candidate.owner !== null
      && typeof candidate.owner.ownsTrustedDeliveryEvaluationRegistration === 'function'
      && candidate.owner.ownsTrustedDeliveryEvaluationRegistration(registration)
  } catch {
    return false
  }
}

function registrationOwnedByPreference(
  registration: Readonly<DeliveryPreferenceRegistration>,
): boolean {
  try {
    return typeof registration.owner === 'object' && registration.owner !== null
      && typeof registration.owner.ownsDeliveryPreferenceRegistration === 'function'
      && registration.owner.ownsDeliveryPreferenceRegistration(registration)
  } catch {
    return false
  }
}

function isTrustedDeliveryPresentationProducer(
  value: unknown,
): value is TrustedDeliveryPresentationProducer {
  return typeof value === 'object' && value !== null
    && typeof (value as Partial<TrustedDeliveryPresentationProducer>)
      .trustedDeliveryPresentationProducerGeneration === 'function'
    && typeof (value as Partial<TrustedDeliveryPresentationProducer>)
      .registerTrustedDeliveryPresentationSink === 'function'
}

function validatePreferenceProjectionReceipts(
  receipts: unknown,
  events: readonly Readonly<DeliveryPreferenceEvent>[],
): void {
  if (!Array.isArray(receipts) || receipts.length !== events.length) {
    throw Object.assign(new Error('preference projection receipt batch is invalid'), {
      code: 'invalid-receipt',
    })
  }
  const expected = new Set(events.map(event => event.idempotencyKey))
  const received = new Set<string>()
  for (const receipt of receipts as readonly Readonly<DeliveryPreferenceFeedbackReceipt>[]) {
    if (receipt?.status !== 'recorded' || typeof receipt.idempotencyKey !== 'string'
      || !expected.has(receipt.idempotencyKey) || received.has(receipt.idempotencyKey)) {
      throw Object.assign(new Error('preference projection receipt is invalid'), {
        code: 'invalid-receipt',
      })
    }
    received.add(receipt.idempotencyKey)
  }
}

function validateLearningControlReceipt(
  value: unknown,
  request: Readonly<DeliveryLearningControlRequest>,
): asserts value is Readonly<DeliveryLearningControlReceipt> {
  if (typeof value !== 'object' || value === null || Array.isArray(value)
    || Object.getPrototypeOf(value) !== Object.prototype) {
    throw new Error('learning control receipt is invalid')
  }
  const receipt = value as Partial<DeliveryLearningControlReceipt>
  if (receipt.action !== request.action || receipt.idempotencyKey !== request.idempotencyKey) {
    throw new Error('learning control receipt identity is invalid')
  }
  if (receipt.outcome === 'stale') {
    if (Object.keys(receipt).sort().join(',') !== 'action,idempotencyKey,outcome') {
      throw new Error('learning stale receipt contains untrusted fields')
    }
    return
  }
  if (receipt.outcome !== 'applied' || typeof receipt.replayed !== 'boolean'
    || typeof receipt.state !== 'object' || receipt.state === null) {
    throw new Error('learning control receipt outcome is invalid')
  }
  const expectedReceiptKeys = ['action', 'idempotencyKey', 'outcome', 'replayed', 'state']
  if (request.action === 'forget') expectedReceiptKeys.push('deletedHypotheses', 'deletedSignals')
  if (request.action === 'explain') expectedReceiptKeys.push('explanation')
  if (request.action === 'export') expectedReceiptKeys.push('exportDocument')
  if (request.action === 'rollback') {
    expectedReceiptKeys.push('rolledBack')
    if (receipt.rolledBack === true) expectedReceiptKeys.push('rolledBackVersion')
  }
  if (Object.keys(receipt).sort().join(',') !== expectedReceiptKeys.sort().join(',')) {
    throw new Error('learning control receipt contains untrusted fields')
  }
  const state = receipt.state
  if (Array.isArray(state) || Object.getPrototypeOf(state) !== Object.prototype
    || Object.keys(state).sort().join(',') !== [
      'activeOverlays', 'administrativelyEnabled', 'collectionMode',
      'effectiveActiveOverlays', 'hypotheses', 'mode', 'shadowHypotheses',
      'signals', 'storedActiveOverlays',
    ].join(',')
    || !['active', 'disabled', 'paused'].includes(state.mode as string)
    || typeof state.administrativelyEnabled !== 'boolean'
    || !['active', 'paused'].includes(state.collectionMode as string)
    || [state.signals, state.hypotheses, state.storedActiveOverlays,
      state.effectiveActiveOverlays, state.activeOverlays, state.shadowHypotheses]
      .some(count => !Number.isSafeInteger(count) || count < 0)) {
    throw new Error('learning control receipt state is invalid')
  }
  const expectedMode = state.administrativelyEnabled ? state.collectionMode : 'disabled'
  const expectedEffective = state.administrativelyEnabled && state.collectionMode === 'active'
    ? state.storedActiveOverlays
    : 0
  if (state.mode !== expectedMode || state.effectiveActiveOverlays !== expectedEffective
    || state.activeOverlays !== expectedEffective) {
    throw new Error('learning control receipt state gates are inconsistent')
  }
  if (request.action === 'forget'
    && (!Number.isSafeInteger(receipt.deletedSignals) || receipt.deletedSignals! < 0
      || !Number.isSafeInteger(receipt.deletedHypotheses) || receipt.deletedHypotheses! < 0)) {
    throw new Error('learning forget receipt is invalid')
  }
  if (request.action === 'explain') {
    if (!Array.isArray(receipt.explanation)) throw new Error('learning explain receipt is invalid')
    for (const item of receipt.explanation) {
      if (typeof item !== 'object' || item === null
        || typeof item.key !== 'string' || typeof item.value !== 'string'
        || !['active', 'inactive', 'rolled-back', 'shadow', 'suppressed'].includes(item.state)
        || !Number.isSafeInteger(item.version) || item.version < 1
        || [item.supportingSignals, item.contradictingSignals, item.evidenceMass]
          .some(count => !Number.isSafeInteger(count) || count < 0)) {
        throw new Error('learning explain receipt is invalid')
      }
    }
  }
  if (request.action === 'export') {
    const document = receipt.exportDocument
    if (typeof document !== 'object' || document === null || Array.isArray(document)
      || Object.getPrototypeOf(document) !== Object.prototype
      || Object.keys(document).sort().join(',') !== 'format,records,version'
      || document.format !== 'dsh-preference-learning' || document.version !== 1
      || !Array.isArray(document.records)
      || document.records.length > Object.values(deliveryT1PreferenceValues)
        .reduce((total, values) => total + values.length, 0)) {
      throw new Error('learning export receipt is invalid')
    }
    let previousIdentity: string | undefined
    for (const item of document.records) {
      if (typeof item !== 'object' || item === null || Array.isArray(item)
        || Object.getPrototypeOf(item) !== Object.prototype
        || Object.keys(item).sort().join(',') !== [
          'contradictingSignals', 'evidenceMass', 'key', 'state',
          'supportingSignals', 'value', 'version',
        ].join(',')
        || !(deliveryT1PreferenceKeys as readonly string[]).includes(item.key)
        || !(deliveryT1PreferenceValues as Readonly<Record<string, readonly string[]>>)[item.key]
          ?.includes(item.value)
        || !['active', 'inactive', 'rolled-back', 'shadow', 'suppressed'].includes(item.state)
        || !Number.isSafeInteger(item.version) || item.version < 1
        || [item.supportingSignals, item.contradictingSignals, item.evidenceMass]
          .some(count => !Number.isSafeInteger(count) || count < 0)) {
        throw new Error('learning export receipt is invalid')
      }
      const identity = `${item.key}\0${item.value}`
      if (previousIdentity !== undefined && identity <= previousIdentity) {
        throw new Error('learning export receipt is not canonically ordered')
      }
      previousIdentity = identity
    }
  }
  if (request.action === 'rollback'
    && (typeof receipt.rolledBack !== 'boolean'
      || (receipt.rolledBack
        ? !Number.isSafeInteger(receipt.rolledBackVersion) || receipt.rolledBackVersion! < 2
        : receipt.rolledBackVersion !== undefined))) {
    throw new Error('learning rollback receipt is invalid')
  }
}

function workItemPeerIdentity(value:unknown):unknown {
  if(value===null || (typeof value!=='object' && typeof value!=='function'))return value
  try {return Reflect.get(value,symbols.original) ?? value}catch{return value}
}

/** Cordis service slot names that may own an owner-notice withdrawal check. */
const ownerNotificationAuthorityPattern = /^[A-Za-z][A-Za-z0-9]{0,63}$/u
function ownerNotificationWithdrawalKey(authority: string, sourceId: string): string { return `${authority}\u0000${sourceId}` }

function containsReservedLearningMetadata(metadata: Readonly<Record<string, string>> | undefined): boolean {
  return metadata !== undefined && Object.keys(metadata).some(key => key.startsWith(learningMetadataPrefix))
}

/** Owner-bound discovery evidence, not permission to execute or adopt a repair. */
export interface OwnerForegroundLearningTask {
  readonly protocol: 'assistant-delivery/owner-foreground-learning/v1'
  /** Current owner authority with the original task's immutable execution binding. */
  readonly owner: Readonly<OwnerRouteValidationReceipt>
  readonly canonical: TrustedTaskLearningProjectionReceipt
  readonly judgement: 'independent-verifier' | 'owner-feedback' | 'unresolved'
  readonly ownerRevision?: Readonly<{ version: number; action: 'initial' | 'correct' | 'withdraw' }>
  readonly feedback?: Readonly<{ inboxId: string; text: string; truncated: boolean }>
  readonly source: Readonly<{ sessionId: string; inboxId: string; objective: string; truncated: boolean; quiescent: boolean; modelSelectionState: 'missing' | 'frozen' | 'inconsistent'; modelSelection?: Readonly<{ provider: string; model: string; reasoningEffort?: string }>; reply?: Readonly<Pick<OwnerForegroundTaskSourceContent['reply'], 'outboxId' | 'intentDigest' | 'fullTextDigest'> & { text: string; truncated: boolean; redacted: boolean }> }>
}

/**
 * One explicitly allowlisted provider bot. The exact channel/account/tenant/user
 * tuple is the trust anchor; `senderIsBot` only labels the provider's declaration.
 * A peer keeps its own Policy subject and conversation binding, so it never
 * inherits the owner's tools, memory, work-item feedback or continuation lanes.
 */
export interface PeerAgentAuthority {
  readonly channel: string
  readonly account: string
  readonly tenant: string
  readonly user: string
}

export interface Config {
  databasePath?: string
  spoolPath?: string
  /** Explicit owner-scoped, finite same-code maintenance authority. Disabled when absent. */
  restart?: RestartConfig
  schedulerEnabled?: boolean
  tickIntervalMs?: number
  /** Upper bound for one ordinary foreground task, including silent model/tool waits. */
  agentTaskTimeoutMs?: number
  /** Bounded grace window (ms) for in-flight turns to finish on non-user-cancelled Cordis reload/dispose. */
  shutdownGraceMs?: number
  leaseMs?: number
  maxAttempts?: number
  maxConcurrency?: number
  maxTextBytes?: number
  retryBaseMs?: number
  retryMaxMs?: number
  pairingTtlMs?: number
  pairingMaxAttempts?: number
  defaultWorkspace?: string
  defaultAgentPreset?: string
  policyRef?: string
  agentProvider?: string
  agentModel?: string
  frontAgentProvider?: string
  frontAgentModel?: string
  frontAgentReasoningEffort?: string
  workerAgentProvider?: string
  workerAgentModel?: string
  workerAgentReasoningEffort?: string
  agentMaxOutputTokens?: number
  agentMaxAutoContinuationTurns?: number
  /** Opt-in foreground wait for an armed native goal round driver. Zero disables it. */
  agentGoalContinuationTimeoutMs?: number
  workerProgressIntervalMs?: number
  frontFastLane?: Partial<FrontFastLaneConfig>
  inboundCoalesce?: Partial<InboundCoalesceConfig>
  busyFrontSteer?: Partial<BusyFrontSteerConfig>
  /** When enabled, timed-out foreground owner turns hand off to a continuation worker ticket instead of dead-lettering. */
  timeoutHandoffToWorker?: boolean
  /** Independent Body Kernel completion judge settings for persistent worker settlement. */
  workerCompletionJudge?: {
    enabled?: boolean
    maxRounds?: number
  }
  /** Periodic cooldown-deduplicated owner digest for recurring background failures (`circuit-open` / `dreaming`). */
  backgroundFailureDigest?: {
    enabled?: boolean
    checkIntervalMs?: number
    cooldownMs?: number
  }
  modelPickerTtlMs?: number
  permissionPickerTtlMs?: number
  configPickerTtlMs?: number
  toolApprovalTtlMs?: number
  /** Bound durability preparation separately from the time given to the human. */
  toolApprovalPreparationTimeoutMs?: number
  /** Host-owned stable routes. They are never exposed as Agent tools or prompt input. */
  ownerRoutes?: readonly OwnerRouteAuthority[]
  /**
   * WP19 stage 2b (default on): over-cap background/owner notices are
   * queued as a short body plus a text attachment, and a burst of inline
   * notices that together exceed the cap is rejected as split evasion.
   */
  attentionAttachOverCap?: boolean
  /**
   * WP19 stage 3 (default on): background/owner notices whose purpose
   * is missing or fails the Host checks are rejected before they are queued,
   * as are over-cap notices unless `attentionAttachOverCap` attaches them.
   */
  attentionEnforce?: boolean
  /**
   * Default on: `routeWorkItemReport` keeps a report on the route of
   * the same item's earlier still-unsettled report, so one lane orders both.
   */
  ownerReportRouting?: { orderAcrossLanes?: boolean }
  /**
   * Default on: widen the deterministic grammar for authenticated
   * owner replies to one exact result. Explicit `false` preserves the legacy
   * exact-phrase parser and its admission fences.
   * - `coverage`: accept synonym/multilingual result assertions plus an
   *   untrusted trailing reason/evidence clause. Questions, hypotheticals,
   *   quoted prose, negated reports, contradictions, hedges and withdrawal
   *   commands still abstain.
   * - `mixedIntent`: when one authenticated work-item report reply carries a
   *   result assertion and an explicit continuation request, record the
   *   canonical result and admit the continuation as two independent decisions
   *   (each with its own permission, idempotency, budget fence and target). If
   *   one lane is not permitted the other still proceeds and the partial
   *   admission is recorded. Ignored unless `coverage` is also on.
   */
  naturalFeedback?: { coverage?: boolean; mixedIntent?: boolean }
  /**
   * Host-side Cordis in-process reload runtime registration (default on).
   * Set `inProcessReload: { enabled: false }` to opt out. When `profilePath` is
   * omitted, the runtime resolves it dynamically from the mounted Cordis `include` root.
   */
  inProcessReload?: InProcessReloadServiceConfig
  /**
   * Opt-in peer-agent allowlist (default empty). A group message whose provider
   * envelope carries `senderIsBot=true` and whose exact principal tuple is
   * listed here is admitted into its own linked-principal lane. The peer keeps a
   * distinct Policy subject and never inherits owner tools, memory, work-item
   * feedback or continuation lanes. No peer is trusted by default.
   */
  peerAgents?: readonly PeerAgentAuthority[]
  /**
   * Automatic silent continuity rollover policy for oversized physical backing
   * sessions (triggers only at safe idle boundaries; never user-facing).
   */
  sessionContinuity?: SessionContinuityConfig
}

export interface InProcessReloadServiceConfig {
  enabled?: boolean
  profilePath?: string
  entryId?: string
  package?: string
  stagingDir?: string
  hostGeneration?: number
  timeoutMs?: number
}

export interface DeliveryInboundRuntime extends InboundMessageProcessor {
  canRequestRestart?(agent: Agent): boolean
  requestRestart?(agent: Agent, reason: string): { id: string; status: string }
  resumeRestart?(record: RestartRecord, binding: Readonly<ConversationBinding>, envelope: Readonly<InboundEnvelope>, signal: AbortSignal): Promise<unknown>
  wakeFrontForHandback?(
    binding: Readonly<ConversationBinding>,
    ticket: Readonly<RayWorkerTicketSnapshot>,
    signal: AbortSignal,
  ): Promise<void>
  wakeSessionForApprovedTool?(
    binding: Readonly<ConversationBinding>,
    input: Readonly<{ proposalId: string; summary: string }>,
    signal: AbortSignal,
  ): Promise<void>
  createSession(input: {
    envelope: Readonly<InboundEnvelope>
    generation: number
    previous?: Readonly<ConversationBinding>
    signal: AbortSignal
  }): Promise<{ sessionId: string; workspace: string; agentPreset: string; policyRef: string }>
  hasActiveSessionControl?(sessionId: string): boolean
  /** Immediate, process-local control path; it must never wait behind the binding's Inbox lane. */
  cancelActive?(
    binding: Readonly<ConversationBinding>,
    cause: 'new' | 'stop',
  ): boolean | Promise<boolean>
}

export type AssistantDeliveryErrorCode =
  | 'disposed'
  | 'missing-binding'
  | 'policy-denied'
  | 'runtime-conflict'
  | 'runtime-unavailable'

/**
 * Send-time withdrawal check for owner notices queued with `withdrawable`.
 * `isWithdrawn` must be synchronous, side-effect free and keyed only by the
 * notice's idempotency key. A withdrawable notice is never sent while no
 * check is registered for its authority and source, or while the check
 * throws; it is withdrawn (dead, never sent) once the check returns true.
 *
 * `authority` names the Cordis service slot that owns the check. Delivery
 * accepts the registration only when the service currently in that slot
 * vouches for this exact object through `ownsOwnerNotificationWithdrawal`
 * (the same slot-anchored ownership proof the task-acceptance sink uses), so
 * a plugin that does not occupy the slot cannot register for it.
 */
export interface OwnerNotificationWithdrawal {
  readonly protocol: typeof ownerNotificationWithdrawalProtocol
  readonly authority: string
  readonly sourceId: string
  isWithdrawn(idempotencyKey: string): boolean
}

export const ownerNotificationWithdrawalProtocol = 'assistant-delivery/owner-notification-withdrawal/v1' as const

/** Service that may own a withdrawal check; looked up by slot name, never taken from the caller. */
interface OwnerNotificationWithdrawalAuthority {
  ownsOwnerNotificationWithdrawal(registration: Readonly<OwnerNotificationWithdrawal>): boolean
}

/**
 * Live registration returned to the owner. `handle` is an unguessable
 * process-local capability: enqueueing a `withdrawable` notice and inspecting
 * notices both require it. Notices are bound to the stable
 * (authority, source) pair, not to the handle, so a restart or a later
 * registration by the same authority takes over notices already queued.
 */
export interface OwnerNotificationWithdrawalBinding {
  readonly handle: string
  unregister(): void
}

/** Read-only view of an owner notice found by its idempotency key; carries no text. */
export interface OwnerNotificationRecordView {
  readonly outboxId: string
  readonly status: OutboxRecord['status']
}

export const ownerNotificationReplyProtocol = 'assistant-delivery/owner-notification-reply/v1' as const

/**
 * Slice 5: authenticated owner reply handed to the consumer registered for
 * the owner-notice source that produced the quoted message. Delivery has
 * already matched the unique accepted/delivered/read Outbox by provider
 * message id, the notice source, its authority, the frozen owner lineage,
 * the registration's idempotency-key prefix and an `allow` Policy decision.
 */
export interface OwnerNotificationReplyInput {
  readonly inboxId: string
  readonly envelopeHash: string
  readonly outboxId: string
  readonly providerMessageId: string
  readonly idempotencyKey: string
  readonly sourceId: string
  readonly principalId: string
  readonly text: string
  readonly receivedAt: number
}

/**
 * `applied`: the consumer durably applied the reply; Delivery marks the Inbox
 * processed. `ignored`: fall through to ordinary inbound handling. `transient`:
 * the Inbox stays pending so the same reply is retried on provider redelivery
 * or the next pending-inbound recovery.
 */
export type OwnerNotificationReplyOutcome = 'applied' | 'ignored' | 'transient'

export interface OwnerNotificationReply {
  readonly protocol: typeof ownerNotificationReplyProtocol
  /** Cordis slot that owns the consumer; Delivery vouches the exact object there. */
  readonly authority: string
  readonly sourceId: string
  /** Only notices whose idempotency key starts with this prefix are matched. */
  readonly idempotencyKeyPrefix: string
  consume(input: Readonly<OwnerNotificationReplyInput>): OwnerNotificationReplyOutcome
}

export interface OwnerNotificationReplyBinding {
  unregister(): void
}

interface OwnerNotificationReplyAuthority {
  ownsOwnerNotificationReply(registration: Readonly<OwnerNotificationReply>): boolean
}

export class AssistantDeliveryError extends Error {
  constructor(readonly code: AssistantDeliveryErrorCode, message: string) {
    super(message)
    this.name = 'AssistantDeliveryError'
  }
}

/** WP19 stage 3 rejection: `policy-denied` with structured reason codes; nothing was queued. */
export class AttentionRejectedError extends AssistantDeliveryError {
  readonly reasons: readonly AttentionRejectionReason[]
  constructor(readonly rejection: Readonly<AttentionRejectionEntry>, message = `attention rejected: ${rejection.reasons.join(', ')}`) {
    super('policy-denied', message)
    this.name = 'AttentionRejectedError'
    this.reasons = rejection.reasons
  }
}

/**
 * Structural mirrors of the Goals Host-only evidence shapes. Delivery must not
 * import `@dsh-ray/assistant-goals` types for this seam: goals' public
 * type surface re-exports Delivery types (its types.ts re-exports from
 * `@dsh-ray/assistant-delivery`), which pulls Delivery's own emitted
 * lib/*.d.ts back into its build program and fails emit (TS5055). The local
 * goal-wake-types.ts mirror sets the precedent. These are structural only:
 * the live Goals service is obtained through ctx.get and runtime-checked, and
 * Delivery re-fetches every trusted value itself.
 */
interface GoalScope {
  principalId: string
  principalRecordId: string
  principalVersion: number
  workspace: string
  preset: string
}

/** Structural mirror of goals' OwnerGoalExecutionSnapshotInput (six keys). */
interface OwnerGoalExecutionSnapshotInput {
  ownerRouteId: string
  principalId: string
  workspace: string
  preset: string
  sessionId: string
  goalId: string
}

/** Structural mirror of goals' OwnerGoalRunProofInput (locator plus runId). */
interface OwnerGoalRunProofInput extends OwnerGoalExecutionSnapshotInput {
  runId: string
}

/** Structural mirror of goals' VerifiedWorkflowSource (verified-workflow.ts). */
interface VerifiedWorkflowSource {
  protocol: 'assistant-goals/verified-workflow-source/v1'
  scope: GoalScope
  goal: {
    id: string
    definition: { version: number; digest: string; objective: string }
    sessionId: string
    nativeGoalId: string
  }
  runId: string
  turn: number
  acceptance: {
    contractId: string
    contractDigest: string
    receiptDigest: string
    verifiedAt: number
    validUntil: number
  }
  steps: readonly { id: string; toolName: string; arguments: unknown }[]
  failedObservations?: readonly { id: string; toolName: string; arguments: unknown; outcome: 'failed' }[]
}

/** Structural mirror of goals' OwnerGoalRunProof (types.ts). */
interface OwnerGoalRunProof {
  protocol: 'assistant-goals/owner-run-trace/v1'
  runId: string
  turn: number
  nativeRevision: number
  definitionDigest: string
  outcomeProfile: { id: string; version: number; digest: string }
  steps: readonly { id: string; name: string; arguments: unknown; outcome: 'succeeded' | 'failed' }[]
  traceDigest: string
}

/**
 * Structural view of the Goals Host-only evidence capabilities the owner-
 * anchored workflow bridge needs. Delivery re-fetches every verified value
 * itself; the growth driver only ever passes a locator.
 */
interface OwnerAnchoredGoalsCapability {
  inspectOwnerVerifiedWorkflowSource(
    input: Readonly<OwnerGoalExecutionSnapshotInput>,
    signal?: AbortSignal,
  ): Promise<VerifiedWorkflowSource>
  inspectOwnerGoalRunProof(
    input: Readonly<OwnerGoalRunProofInput>,
    signal?: AbortSignal,
  ): Promise<OwnerGoalRunProof>
}

/**
 * Structural authority minted by the growth driver for one bounded wake.
 * Delivery never mints it: the object is only accepted after assertCurrent()
 * re-anchors the live owner route, and its scope must exactly match the
 * locator the driver asked to learn from.
 */
export interface OwnerAnchoredWorkflowAuthority {
  readonly id: string
  readonly scope: Readonly<GoalScope>
  readonly ownerRouteId: string
  readonly expiresAt: number
  assertCurrent(): void
}

/** Result of one Host-only owner-anchored learning commit. */
export type CommitOwnerAnchoredWorkflowTraceServiceResult = CommitOwnerAnchoredWorkflowTraceResult

export interface OwnerSelfIterationControlRequest {
  readonly action: OwnerSelfIterationAction
  readonly sourceText: string
  readonly bindingId: string
  readonly principalId: string
  readonly workspace: string
  readonly agentPreset: string
  readonly eventId: string
  readonly channel?: string
  readonly account?: string
  readonly chatId?: string
  readonly conversation?: Readonly<{ kind: ConversationKind; chat: string }>
  readonly principal?: Readonly<ExternalPrincipalKey>
}

export interface OwnerSelfIterationControlResult {
  readonly ok: boolean
  readonly state?: 'enabled' | 'disabled' | 'upgraded'
  readonly message?: string
  readonly error?: string
  readonly reason?: string
}

export type OwnerSelfIterationControlHandler = (
  request: Readonly<OwnerSelfIterationControlRequest>,
) => Promise<OwnerSelfIterationControlResult>

function isOwnerAnchoredGoalsCapability(value: unknown): value is OwnerAnchoredGoalsCapability {
  return typeof value === 'object' && value !== null
    && typeof (value as { inspectOwnerVerifiedWorkflowSource?: unknown }).inspectOwnerVerifiedWorkflowSource === 'function'
    && typeof (value as { inspectOwnerGoalRunProof?: unknown }).inspectOwnerGoalRunProof === 'function'
}

function isOwnerGoalSnapshotLocator(value: unknown): value is OwnerGoalExecutionSnapshotInput {
  if (typeof value !== 'object' || value === null) return false
  const locator = value as Record<string, unknown>
  return Object.keys(locator).sort().join(',') === 'goalId,ownerRouteId,preset,principalId,sessionId,workspace'
    && typeof locator['ownerRouteId'] === 'string' && locator['ownerRouteId'] !== ''
    && typeof locator['principalId'] === 'string' && locator['principalId'] !== ''
    && typeof locator['workspace'] === 'string' && locator['workspace'] !== ''
    && typeof locator['preset'] === 'string' && locator['preset'] !== ''
    && typeof locator['sessionId'] === 'string' && locator['sessionId'] !== ''
    && typeof locator['goalId'] === 'string' && locator['goalId'] !== ''
}

const configSchema = Schema.object({
  databasePath: Schema.string(),
  spoolPath: Schema.string(),
  inProcessReload: Schema.object({
    enabled: Schema.boolean().default(true),
    profilePath: Schema.string().min(1),
    entryId: Schema.string().min(1),
    package: Schema.string().min(1),
    stagingDir: Schema.string().min(1),
    hostGeneration: Schema.number().step(1).min(1),
    timeoutMs: Schema.number().step(1).min(1_000).max(120_000),
  }),
  restart: Schema.union([Schema.object({
    databasePath: Schema.string().required(),
    ownerRouteId: Schema.string().min(1).required(),
    maxModelRequests: Schema.number().step(1).min(1).max(256).required(),
    maxToolCalls: Schema.number().step(1).min(1).max(1024).required(),
    taskTimeoutMs: Schema.number().step(1).min(60_000).max(3_600_000).required(),
    allowedTools: Schema.array(Schema.string().min(1)).required(),
  })]),
  schedulerEnabled: Schema.boolean().default(true),
  tickIntervalMs: Schema.number().step(1).min(100).default(1_000),
  agentTaskTimeoutMs: Schema.number().step(1).min(1_000).max(86_400_000).default(1_800_000),
  shutdownGraceMs: Schema.number().step(1).min(0).max(10_000).default(1_500),
  leaseMs: Schema.number().step(1).min(1_000).default(30_000),
  maxAttempts: Schema.number().step(1).min(1).max(100).default(5),
  maxConcurrency: Schema.number().step(1).min(1).max(100).default(4),
  maxTextBytes: Schema.number().step(1).min(1).max(16 * 1024 * 1024).default(65_536),
  retryBaseMs: Schema.number().step(1).min(1).default(1_000),
  retryMaxMs: Schema.number().step(1).min(1).default(300_000),
  pairingTtlMs: Schema.number().step(1).min(1).max(86_400_000).default(600_000),
  pairingMaxAttempts: Schema.number().step(1).min(1).max(10).default(5),
  defaultWorkspace: Schema.string().default(process.cwd()),
  defaultAgentPreset: Schema.string().min(1).default('standard'),
  policyRef: Schema.string().min(1).default('owner-dm'),
  agentProvider: Schema.string().min(1).default('deepseek-official'),
  agentModel: Schema.string().min(1).default('deepseek-v4-flash'),
  frontAgentProvider: Schema.string().min(1),
  frontAgentModel: Schema.string().min(1),
  frontAgentReasoningEffort: Schema.string().min(1),
  workerAgentProvider: Schema.string().min(1),
  workerAgentModel: Schema.string().min(1),
  workerAgentReasoningEffort: Schema.string().min(1),
  agentMaxOutputTokens: Schema.number().step(1).min(1).default(8_192),
  agentMaxAutoContinuationTurns: Schema.number().step(1).min(0).max(8).default(2),
  agentGoalContinuationTimeoutMs: Schema.number().step(1).min(0).max(300_000).default(0),
  workerProgressIntervalMs: Schema.number().step(1).min(0).max(3_600_000).default(180_000),
  frontFastLane: Schema.object({
    enabled: Schema.boolean().default(false),
    maxSteps: Schema.number().step(1).min(1).max(64).default(3),
    maxElapsedMs: Schema.number().step(1).min(1_000).max(600_000).default(15_000),
    allowedTools: Schema.array(Schema.string().min(1)),
    deniedTools: Schema.array(Schema.string().min(1)),
  }),
  inboundCoalesce: Schema.object({
    enabled: Schema.boolean().default(false),
    quietWindowMs: Schema.number().step(1).min(0).max(10_000).default(600),
    maxWaitMs: Schema.number().step(1).min(0).max(30_000).default(2_000),
  }),
  busyFrontSteer: Schema.object({
    enabled: Schema.boolean().default(false),
  }),
  timeoutHandoffToWorker: Schema.boolean().default(false),
  workerCompletionJudge: Schema.object({
    enabled: Schema.boolean().default(false),
    maxRounds: Schema.number().step(1).min(1).max(5).default(2),
  }),
  backgroundFailureDigest: Schema.object({
    enabled: Schema.boolean().default(false),
    checkIntervalMs: Schema.number().step(1).min(1_000).max(86_400_000).default(15 * 60_000),
    cooldownMs: Schema.number().step(1).min(1_000).max(7 * 86_400_000).default(6 * 60 * 60_000),
  }),
  modelPickerTtlMs: Schema.number().step(1).min(60_000).max(86_400_000).default(900_000),
  permissionPickerTtlMs: Schema.number().step(1).min(60_000).max(86_400_000).default(900_000),
  configPickerTtlMs: Schema.number().step(1).min(60_000).max(86_400_000).default(900_000),
  toolApprovalTtlMs: Schema.number().step(1).min(1_000).max(300_000).default(300_000),
  toolApprovalPreparationTimeoutMs: Schema.number().step(1).min(100).max(30_000).default(10_000),
  attentionAttachOverCap: Schema.boolean().default(true),
  attentionEnforce: Schema.boolean().default(true),
  ownerReportRouting: Schema.object({ orderAcrossLanes: Schema.boolean().default(true) }),
  naturalFeedback: Schema.object({
    coverage: Schema.boolean().default(true),
    mixedIntent: Schema.boolean().default(true),
  }),
  sessionContinuity: Schema.object({
    enabled: Schema.boolean().default(true),
    maxEvents: Schema.number().step(1).min(4).max(1_000_000).default(DEFAULT_CONTINUITY_MAX_EVENTS),
    maxBytes: Schema.number().step(1).min(1_024).max(512 * 1024 * 1024).default(DEFAULT_CONTINUITY_MAX_BYTES),
    maxPersistedBytes: Schema.number().step(1).min(1_024).max(512 * 1024 * 1024).default(DEFAULT_CONTINUITY_MAX_PERSISTED_BYTES),
    handoffMaxBytes: Schema.number().step(1).min(512).max(128 * 1024).default(DEFAULT_CONTINUITY_HANDOFF_MAX_BYTES),
    handoffMaxTurns: Schema.number().step(1).min(1).max(64).default(DEFAULT_CONTINUITY_HANDOFF_MAX_TURNS),
    prewarmEnabled: Schema.boolean().default(true),
    prewarmRatio: Schema.number().min(0.5).max(0.95).default(DEFAULT_CONTINUITY_PREWARM_RATIO),
  }),
  peerAgents: Schema.array(Schema.object({
    channel: Schema.string().min(1).required(),
    account: Schema.string().min(1).required(),
    tenant: Schema.string().min(1).required(),
    user: Schema.string().min(1).required(),
  })).default([]),
  ownerRoutes: Schema.array(Schema.object({
    id: Schema.string().min(1).required(),
    conversation: Schema.object({
      channel: Schema.string().min(1).required(),
      account: Schema.string().min(1).required(),
      tenant: Schema.string().min(1).required(),
      kind: Schema.union(['dm', 'group'] as const).required(),
      chat: Schema.string().min(1).required(),
      thread: Schema.string(),
    }).required(),
    principal: Schema.object({
      channel: Schema.string().min(1).required(),
      account: Schema.string().min(1).required(),
      tenant: Schema.string().min(1).required(),
      user: Schema.string().min(1).required(),
    }).required(),
    workspace: Schema.string().min(1).required(),
    agentPreset: Schema.string().min(1).required(),
    policyRef: Schema.string().min(1).required(),
    minimumGeneration: Schema.number().step(1).min(1).max(Number.MAX_SAFE_INTEGER).required(),
  })).default([]),
}) as Schema<Config>

export type CanonicalOwnerSession = OwnerCanonicalSession

declare module '@deepseek-ai/cordis' {
  interface Context {
    assistantDelivery: AssistantDeliveryService
    inProcessReload?: InProcessReloadRuntime
  }
  interface Events {
    'assistant-delivery/canonical-session-updated'(session: CanonicalOwnerSession): void
  }
}

/**
 * Narrow structural interface for mirroring worker ticket lifecycle into optional
 * `@dsh-ray/assistant-work-items` and `@dsh-ray/assistant-goals` without importing
 * their public type surfaces (avoiding TS5055 circular emit).
 */
function isSubagentHeader(
  header: { origin?: unknown; delegationDepth?: unknown } | undefined,
): boolean {
  if (header === undefined) return false
  if (header.origin === 'subagent') return true
  const depth = header.delegationDepth
  if (depth === undefined) return false
  return typeof depth !== 'number' || !Number.isSafeInteger(depth) || depth !== 0
}

interface WorkerTicketSyncMirror {
  syncRayWorkerTicket?: (ticket: RayWorkerTicketSnapshot) => void
}

const NON_MIRROR_SOURCE_KINDS = new Set([
  'delivery',
  'goal',
  'assistant-goals',
  'assistant-delivery',
  'assistant-delivery-test',
  'assistant-dreaming',
  'assistant-proactive',
  'assistant-growth-driver',
  'assistant-automations',
  'assistant-memory-learning',
  'assistant-verifier',
  'assistant-evaluation',
  'assistant-policy',
  'assistant-evolution',
  'ray-worker',
  'ray-worker-handback',
  'ray-dreaming',
  'memory',
  'personal-memory',
  'ray-episodic',
  'subagent',
  'system',
  'runtime-context',
  'retry',
])

const CONTEXT_INJECTION_SOURCE_KINDS = new Set([
  'personal-memory',
  'ray-episodic',
  'model-selection',
  'user-approval',
  'skill-catalog',
  'skill-invocation',
  'compact-checkpoint',
  'ptc-mode',
  'runtime-context',
])

function extractSessionMessageText(data: unknown): string {
  if (typeof data !== 'object' || data === null) return ''
  const record = data as { content?: unknown; message?: unknown }
  const nested = typeof record.message === 'object' && record.message !== null
    ? (record.message as { content?: unknown }).content
    : undefined
  const content = nested !== undefined ? nested : record.content
  if (typeof content === 'string') return content.trim()
  if (!Array.isArray(content)) return ''
  return content
    .map(part => {
      if (typeof part !== 'object' || part === null) return ''
      if ((part as { type?: unknown }).type === 'text' && typeof (part as { text?: unknown }).text === 'string') {
        return (part as { text: string }).text
      }
      return ''
    })
    .join('')
    .trim()
}

function policyDenied(decision: PolicyDecision): AssistantDeliveryError {
  return new AssistantDeliveryError('policy-denied', `assistant-delivery policy denied operation: ${decision.reasonCode}`)
}

function canonicalBackgroundSourceId(input: unknown): string {
  try {
    return canonicalHostBackgroundSourceId(input)
  } catch {
    throw new AssistantDeliveryError('runtime-conflict', 'background source identity is invalid')
  }
}

function canonicalOwnerRouteId(input: unknown): string {
  const id = canonicalBackgroundSourceId(input)
  if (!/^[A-Za-z0-9][A-Za-z0-9._/-]{0,127}$/u.test(id)) {
    throw new AssistantDeliveryError('missing-binding', 'owner route authority id is invalid')
  }
  return id
}

function canonicalRouteIdempotencyKey(input: unknown): string {
  if (typeof input !== 'string') {
    throw new AssistantDeliveryError('runtime-conflict', 'owner route idempotency key is invalid')
  }
  const normalized = input.trim()
  const hasControl = [...normalized].some(character => {
    const code = character.codePointAt(0)!
    return code <= 0x1f || code === 0x7f
  })
  if (normalized === '' || normalized.length > 512 || hasControl) {
    throw new AssistantDeliveryError('runtime-conflict', 'owner route idempotency key is invalid')
  }
  return normalized
}

interface DeliveryEvaluationSinkRegistration {
  token: symbol
  registration: Readonly<TrustedDeliveryEvaluationRegistration>
}

interface WorkflowTraceSinkRegistration {
  token: symbol
  sink: WorkflowTraceSink
}

type DeliveryPresentationProducerId = 'assistant-automations' | 'assistant-evolution'

interface DeliveryPresentationProducerBinding {
  readonly producerId: DeliveryPresentationProducerId
  readonly producer: TrustedDeliveryPresentationProducer
  readonly generation: string
  readonly registration: Readonly<TrustedDeliveryPresentationRegistration>
  readonly dispose: () => void
}

/** One exact Policy identity shared by enqueue admission and dispatch rechecks. */
function authorizeOwnerRoute(
  policy: AssistantPolicyService,
  authority: Readonly<OwnerRouteAuthority>,
  sourceId: string,
  idempotencyKey: string,
): PolicyDecision {
  const operationDigest = createHash('sha256').update(JSON.stringify([
    sourceId, authority.id, ownerRouteAuthorityHash(authority as OwnerRouteAuthority), idempotencyKey,
  ])).digest('hex')
  return policy.authorize({ subject: { kind: 'background', id: sourceId,
    workspace: authority.workspace, principal: externalPrincipalId(authority.principal) }, action: 'send',
  resource: { kind: 'message', id: `route:${authority.id}` },
  context: { initiator: 'background' } }, { idempotencyKey: `message-route-send:${operationDigest}` })
}

function pickerIncludesRoute(picker: Readonly<ModelPickerIntent>, route: Readonly<ModelRouteRef>): boolean {
  const model = picker.models.find(candidate => candidate.provider === route.provider && candidate.id === route.model)
  return model !== undefined && (route.reasoningEffort === undefined || model.effortIds.includes(route.reasoningEffort))
}

interface ModelSelectionPayload {
  target?: ModelPickerTarget
  callbackEventId: string
  callbackChatId: string
  cardMessageId: string
  bindingId: string
  principal: ExternalPrincipalKey
  provider: string
  modelProvider: string
  model: string
  reasoningEffort: string | null
  expectedRevision: number
}

function modelPickerSlotOperationId(operationId: string, target: ModelPickerTarget = 'front'): string {
  return target === 'worker' ? `${operationId}:worker` : operationId
}

interface ModelSelectionWaiter {
  readonly resolve: (result: ModelSelectionTerminalResult | undefined) => void
  readonly abort: () => void
  pollTimer?: ReturnType<typeof setTimeout>
  deadlineTimer?: ReturnType<typeof setTimeout>
}

/** UTF-16 bound on transient inbound text forwarded to an opted-in intake observer. */
const MAX_INBOUND_INTAKE_TEXT = 65_536
const MAX_INBOUND_INTAKE_OBJECTIVE_BYTES = 2_048
const MODEL_SELECTION_WAIT_POLL_MS = 500
const MODEL_SELECTION_WAIT_TIMEOUT_MS = 120_000

interface IntakeObserverWithObjective extends DeliveryInboundIntakeObserver {
  readonly acceptsIntakeObjective?: unknown
  readonly acceptanceObjective?: unknown
  readonly originBindingId?: unknown
  readonly maxObjectiveBytes?: unknown
}

interface IntakeSignalBuildOptions {
  readonly withText: boolean
  readonly withObjective?: boolean
  readonly acceptanceObjective?: string | undefined
  readonly originBindingId?: string | undefined
  readonly maxObjectiveBytes?: number | undefined
}

interface ApprovalSettlementInput {
  operationId: string
  callbackEventId: string
  callbackChatId: string
  bindingId: string
  principal: ExternalPrincipalKey
  proposalId: string
  expectedVersion: number
  diffHash: string
  decision: 'approved' | 'rejected'
  reason: string
}

function isModelSelectionPayload(value: unknown): value is ModelSelectionPayload {
  if (value === null || typeof value !== 'object') return false
  const payload = value as Partial<ModelSelectionPayload>
  const principal = payload.principal as Partial<ExternalPrincipalKey> | undefined
  return (payload.target === undefined || payload.target === 'front' || payload.target === 'worker')
    && typeof payload.callbackEventId === 'string'
    && typeof payload.callbackChatId === 'string'
    && typeof payload.cardMessageId === 'string'
    && typeof payload.bindingId === 'string'
    && principal !== undefined
    && typeof principal.channel === 'string'
    && typeof principal.account === 'string'
    && typeof principal.tenant === 'string'
    && typeof principal.user === 'string'
    && typeof payload.provider === 'string'
    && typeof payload.modelProvider === 'string'
    && typeof payload.model === 'string'
    && (payload.reasoningEffort === null || typeof payload.reasoningEffort === 'string')
    && Number.isSafeInteger(payload.expectedRevision)
}

const toolApprovalArgumentBytes = 16 * 1024
const ownerRequestedChangeArgumentBytes = 64 * 1024
const toolApprovalIdentityBytes = 512
/** Bounded owner-ordered linked fallback list for one report route. */
const maxLinkedReportFallback = 8

/**
 * Host-native tool arguments normalized exactly as Delivery attests them:
 * JSON.parse then JSON.stringify, preserving key order and rejecting any
 * non-object payload. Other components must hash this exact text instead of
 * re-canonicalizing it, otherwise a foreground witness cannot be matched.
 */
export function normalizeForegroundToolArguments(raw: string): string | undefined {
  try {
    const parsed: unknown = JSON.parse(raw)
    if (parsed === null || typeof parsed !== 'object' || Array.isArray(parsed)) return undefined
    return JSON.stringify(parsed)
  } catch { return undefined }
}

function inspectUnsettledNativeCall(
  events: readonly SessionEvent[], turn: number, callId: string,
  toolName: string, argumentsJson: string, argumentBytes = toolApprovalArgumentBytes,
): Readonly<{ id: string; toolName: string; eventSeq: number; eventDigest: string; argumentsDigest: string }> | undefined {
  if (!callId || !toolName || Buffer.byteLength(callId) > toolApprovalIdentityBytes
    || Buffer.byteLength(toolName) > toolApprovalIdentityBytes
    || Buffer.byteLength(argumentsJson) > argumentBytes) return undefined
  const openTurn = events.findLast(event => event.type === 'turn/start' || event.type === 'turn/end')
  if (openTurn?.type !== 'turn/start' || openTurn.data.turn !== turn) return undefined
  const nativeCalls = events.filter((event): event is SessionEvent<'tool/call'> => event.type === 'tool/call' && event.seq > openTurn.seq
    && event.data.turn === turn && String(event.data.callId) === callId)
  const unresolved = nativeCalls.filter(call => !events.some(event => event.type === 'tool/result'
    && event.seq > call.seq && String(event.data.message.source.callId) === String(call.data.callId)))
  if (unresolved.length !== 1) return undefined
  const call = unresolved[0]!
  const currentStep = events.findLast(event => (event.type === 'step/start' || event.type === 'step/end')
    && event.data.turn === turn)
  if (call.data.name !== toolName || !Number.isSafeInteger(call.seq) || !Number.isSafeInteger(call.data.step)
    || typeof call.data.arguments !== 'string'
    || Buffer.byteLength(call.data.arguments) > argumentBytes
    || events.some(event => event !== call && ((event.type === 'tool/call'
      && String(event.data.callId) === callId)
      || (event.type === 'tool/ptc-dispatch-start' && String(event.data.subCallId) === callId)))
    || currentStep?.type !== 'step/start' || currentStep.seq <= openTurn.seq
    || currentStep.seq >= call.seq || currentStep.data.step !== call.data.step
    || events.filter(event => event.type === 'step/start' && event.data.turn === turn
      && event.data.step === call.data.step).length !== 1) return undefined
  const normalizedArguments = normalizeForegroundToolArguments(call.data.arguments)
  if (normalizedArguments === undefined) return undefined
  const argumentsDigest = createHash('sha256').update(normalizedArguments).digest('hex')
  if (argumentsDigest !== createHash('sha256').update(argumentsJson).digest('hex')) return undefined
  const eventDigest = createHash('sha256').update(JSON.stringify(['tool/call', call.seq,
    call.data.turn, call.data.step, callId, toolName, call.data.arguments])).digest('hex')
  return Object.freeze({ id: callId, toolName, eventSeq: call.seq, eventDigest, argumentsDigest })
}
const toolApprovalReasonBytes = 2 * 1024
const permissionEventTypes = [
  'permission/preset',
  'sandbox/mode',
  'approval/policy',
  'assistant-policy/approval-reviewer',
] as const
const approvalOutcomes = ['allowed-once', 'rejected', 'cancelled', 'unavailable'] as const

function currentPermissionEvents(agent: Agent): ReadonlyArray<unknown> {
  const latest = new Map<string, unknown>()
  for (const event of agent.session.snapshotEvents()) {
    const type = String(event.type)
    if (!(permissionEventTypes as readonly string[]).includes(type)) continue
    latest.set(type, { seq: event.seq, type, data: event.data })
  }
  return permissionEventTypes.map(type => latest.get(type) ?? null)
}

function signalAborted(signal: AbortSignal | undefined): boolean {
  return signal?.aborted === true
}

interface ToolApprovalAuthority {
  adapter: DeliveryAdapter
  binding: ConversationBinding
  presentationBinding: ConversationBinding
  policyEmergencyVersion: number
  reviewRoute: 'auto-escalation' | 'user'
  routeKind: 'delegated' | 'direct'
  routeToken?: symbol
  actionHash: string
  arguments: string
  callId: string
}

interface ToolApprovalCallFact {
  seq: number
  name: string
  arguments: string
  hashIdentity: readonly unknown[]
}

interface UserQuestionAuthority {
  adapter: DeliveryAdapter
  binding: ConversationBinding
  ownerId: string
  ownerVersion: number
}

type UserQuestionRoute =
  | { state: 'deferred' }
  | { state: 'invalid' }
  | { state: 'ready'; authority: UserQuestionAuthority }

interface ActiveUserQuestionAttempt {
  readonly controller: AbortController
  readonly authority: UserQuestionAuthority
  readonly detachRequestAbort: () => void
}

function sameUserQuestionAuthority(
  left: Readonly<UserQuestionAuthority>,
  right: Readonly<UserQuestionAuthority> | undefined,
): boolean {
  return right !== undefined
    && right.adapter === left.adapter
    && right.binding.id === left.binding.id
    && right.binding.version === left.binding.version
    && right.binding.generation === left.binding.generation
    && right.binding.sessionId === left.binding.sessionId
    && right.ownerId === left.ownerId
    && right.ownerVersion === left.ownerVersion
    && JSON.stringify(right.binding.conversation) === JSON.stringify(left.binding.conversation)
    && JSON.stringify(right.binding.principal) === JSON.stringify(left.binding.principal)
}

function isRecord(value: unknown): value is Record<string, unknown> {
  return value !== null && typeof value === 'object' && !Array.isArray(value)
}

const nativeNoticeAttachmentKeys = new Set(['kind', 'name', 'mediaType', 'text', 'sha256'])
function validNativeNoticeAttachment(attachment: unknown, format: OutboundIntent['format']): boolean {
  if ((format ?? 'plain') !== 'plain' || !isRecord(attachment)) return false
  const keys = Object.keys(attachment)
  if (keys.length !== 5 || keys.some(key => !nativeNoticeAttachmentKeys.has(key))) return false
  return attachment.kind === 'text'
    && typeof attachment.name === 'string' && /^[A-Za-z0-9][A-Za-z0-9._-]{0,127}$/u.test(attachment.name)
    && (attachment.mediaType === 'text/plain' || attachment.mediaType === 'text/markdown')
    && typeof attachment.text === 'string' && attachment.text.length > 0
    && Buffer.byteLength(attachment.text, 'utf8') <= 16 * 1024 * 1024
    && typeof attachment.sha256 === 'string'
    && attachment.sha256 === createHash('sha256').update(attachment.text).digest('hex')
}

function validUserQuestionAnswer(
  questions: AskUserQuestionRequest['questions'],
  value: unknown,
): value is AskUserQuestionAnswer {
  if (!isRecord(value) || Object.getPrototypeOf(value) !== Object.prototype
    || Object.keys(value).some(key => key !== 'answers')
    || !Array.isArray(value.answers) || value.answers.length !== questions.length) return false
  return value.answers.every((answer, index) => {
    const question = questions[index]
    if (question === undefined || !isRecord(answer) || Object.getPrototypeOf(answer) !== Object.prototype
      || Object.keys(answer).some(key => !['id', 'selected', 'custom'].includes(key))
      || answer.id !== question.id || !Array.isArray(answer.selected)
      || answer.selected.some(item => typeof item !== 'string')
      || new Set(answer.selected).size !== answer.selected.length) return false
    const optionLabels = new Set((question.options ?? []).map(option => option.label))
    if (answer.selected.some(item => !optionLabels.has(item))) return false
    const custom = answer.custom
    if (custom !== undefined && (typeof custom !== 'string' || custom.trim() === '')) return false
    if (question.multiSelect !== true && (answer.selected.length > 1
      || (answer.selected.length !== 0 && custom !== undefined))) return false
    return true
  })
}

function userQuestionError(message: string, code: 'ASK_ABORTED' | 'ASK_CANCELLED', cause?: unknown): Error {
  return Object.assign(new Error(message, cause === undefined ? undefined : { cause }), {
    name: 'UserQuestionError',
    code,
  })
}

type ToolApprovalRoute =
  | { state: 'none' | 'invalid' }
  | { state: 'bound'; binding: ConversationBinding; kind: 'delegated' | 'direct'; token?: symbol }

function sameToolApprovalAuthority(
  left: Readonly<ToolApprovalAuthority>,
  right: Readonly<ToolApprovalAuthority> | undefined,
): boolean {
  return right !== undefined
    && right.adapter === left.adapter
    && right.binding.id === left.binding.id
    && right.binding.version === left.binding.version
    && right.binding.generation === left.binding.generation
    && right.presentationBinding.id === left.presentationBinding.id
    && right.presentationBinding.version === left.presentationBinding.version
    && right.presentationBinding.generation === left.presentationBinding.generation
    && JSON.stringify(right.presentationBinding.conversation) === JSON.stringify(left.presentationBinding.conversation)
    && right.policyEmergencyVersion === left.policyEmergencyVersion
    && right.reviewRoute === left.reviewRoute
    && right.routeKind === left.routeKind
    && right.routeToken === left.routeToken
    && right.actionHash === left.actionHash
}

function serializeCodeDispatchArguments(value: unknown): string | undefined {
  try {
    const serialized = JSON.stringify(value)
    return typeof serialized === 'string' ? serialized : undefined
  } catch {
    return undefined
  }
}

function exactToolApprovalCall(
  events: readonly SessionEvent[],
  openTurn: SessionEvent<'turn/start'>,
  callId: string,
  toolName: string,
): ToolApprovalCallFact | undefined {
  const matches: ToolApprovalCallFact[] = []
  let settled = false
  for (const event of events) {
    if (event.seq <= openTurn.seq) continue
    if (event.type === 'tool/call'
      && event.data.turn === openTurn.data.turn
      && String(event.data.callId) === callId) {
      matches.push({
        seq: event.seq,
        name: event.data.name,
        arguments: event.data.arguments,
        hashIdentity: ['tool/call', event.seq, event.data.turn, event.data.step,
          callId, event.data.name, event.data.arguments],
      })
    }
    if (event.type === 'tool/ptc-dispatch-start' && String(event.data.subCallId) === callId) {
      const rootCallId = String(event.data.rootCallId)
      const parentCallId = String(event.data.parentCallId)
      const argumentsJson = serializeCodeDispatchArguments(event.data.arguments)
      if (argumentsJson === undefined
        || Buffer.byteLength(rootCallId) > toolApprovalIdentityBytes
        || Buffer.byteLength(parentCallId) > toolApprovalIdentityBytes) return undefined
      matches.push({
        seq: event.seq,
        name: event.data.name,
        arguments: argumentsJson,
        hashIdentity: ['tool/ptc-dispatch-start', event.seq, rootCallId, parentCallId,
          callId, event.data.name, argumentsJson],
      })
    }
    if (event.type === 'tool/result'
      && String(event.data.message.source.callId) === callId) settled = true
    if (event.type === 'tool/ptc-dispatch'
      && String(event.data.subCallId) === callId) settled = true
  }
  const exact = matches.length === 1 ? matches[0] : undefined
  if (exact === undefined || settled || exact.name !== toolName
    || Buffer.byteLength(exact.arguments) > toolApprovalArgumentBytes) return undefined
  return exact
}

/** Reject peer/caller accessors before any source locks or final local comparisons. */
function learningSourceData<T>(value:T):T {
  const ancestors=new Set<object>()
  let nodes=0
  const visit=(part:unknown,depth:number):void=>{
    if(part===undefined || part===null || typeof part==='string' || typeof part==='boolean' || typeof part==='number' && Number.isFinite(part))return
    if(!part || typeof part!=='object' || isProxy(part) || depth>24 || ancestors.has(part) || ++nodes>100_000)throw new AssistantDeliveryError('runtime-conflict','invalid learning source data')
    const array=Array.isArray(part),prototype=Object.getPrototypeOf(part)
    if(prototype!==(array?Array.prototype:Object.prototype) && prototype!==null)throw new AssistantDeliveryError('runtime-conflict','invalid learning source prototype')
    ancestors.add(part)
    for(const key of Reflect.ownKeys(part)){
      const descriptor=Object.getOwnPropertyDescriptor(part,key)!
      if(array && key==='length')continue
      if(typeof key!=='string' || !descriptor.enumerable || !Object.hasOwn(descriptor,'value'))throw new AssistantDeliveryError('runtime-conflict','learning source accessors are not accepted')
      visit(descriptor.value,depth+1)
    }
    ancestors.delete(part)
  }
  visit(value,0)
  const freeze=(part:unknown):void=>{if(part && typeof part==='object'){for(const child of Object.values(part))freeze(child);Object.freeze(part)}}
  const copy=structuredClone(value)
  freeze(copy)
  return copy
}

export class AssistantDeliveryService extends Service {
  static Config = configSchema

  private readonly deliveryStore: DeliveryStore
  private readonly restartStore: RestartStore | undefined
  private readonly restartInvocationId = process.env.INVOCATION_ID ?? `standalone-${randomUUID()}`
  private restartCodeDigest = ''
  private restartNoticeCursor: { createdAt: number; id: string } | undefined
  private restartFlight: Promise<void> | undefined
  private readonly restartController = new AbortController()
  private readonly restartSafeDefinitions = new Set<Readonly<{ caller: Context; definition: ToolDefinition }>>()
  private readonly context: Context
  private readonly policy: AssistantPolicyService
  private readonly registry: DeliveryAdapterRegistry
  private readonly outbound: DeliveryCoordinator
  private readonly inbound: InboundCoordinator
  private readonly config: Required<Config>
  private readonly continuityConfig: ResolvedSessionContinuityConfig
  private readonly ownerRoutes: ReadonlyMap<string, Readonly<OwnerRouteAuthority>>
  private readonly ownerRouteGuard: Readonly<OwnerRouteDispatchGuard>
  private nativeWebBound = false
  private nativeWebOwner: NativeWebOwnerAccess | undefined
  private nativeWebNoticeAdapter: DeliveryAdapter | undefined
  private nativeWebRuntime: { ctx: Context; leases: DeliverySessionLeases } | undefined
  private readonly ownerId = `assistant-delivery-${randomUUID()}`
  private readonly bindingFlights = new Map<string, Promise<ConversationBinding>>()
  private readonly convergeFlights = new Map<string, Promise<CanonicalOwnerSession | undefined>>()
  private convergeController = new AbortController()
  private readonly convergedEpisodicImports = new WeakMap<object, Set<string>>()
  private readonly continuityRolloverFlights = new Map<string, Promise<ContinuityRolloverOutcome>>()
  private readonly continuityPrewarmFlights = new Map<string, Promise<PreparedContinuityRollover | undefined>>()
  private readonly preparedContinuityRollovers = new Map<string, PreparedContinuityRollover>()
  private readonly continuityBackgroundFlights = new Set<Promise<void>>()
  private readonly coldContinuityRevisionCache = new Map<string, { revision: string; needsRollover: boolean }>()
  private readonly pendingHandoffFlushSessions = new Set<string>()
  private readonly pendingCoalesceBatches = new Map<string, {
    bindingId: string
    sessionId: string
    firstAt: number
    deadlineAt: number
    timer: ReturnType<typeof setTimeout>
    inboxIds: string[]
  }>()
  private readonly steerFlights = new Set<Promise<void>>()
  private readonly steeringSessions = new Map<string, number>()
  private kickTickTimer: ReturnType<typeof setTimeout> | undefined
  private tickPending = false
  private activeDeliveryRuntime: DshDeliveryRuntime | undefined
  private continuityController = new AbortController()
  private startupContinuitySweepScheduled = false
  private startupContinuitySweepDone = false
  private startupContinuitySweepDeferredOnce = false
  private readonly conversationTransitions = new Map<string, Promise<void>>()
  private readonly agentApprovalBindings = new WeakMap<Agent, { bindingId: string; token: symbol }>()
  private readonly toolApprovalControllers = new Set<AbortController>()
  private readonly drainingUserQuestionAdapters = new WeakSet<DeliveryAdapter>()
  private readonly userQuestionAttempts = new Set<ActiveUserQuestionAttempt>()
  private readonly modelSelectionWaiters = new Map<string, Set<ModelSelectionWaiter>>()
  private preferenceFeedbackSink:
    | Readonly<{
      token: symbol
      registration: Readonly<DeliveryPreferenceRegistration>
      dispose: () => void
    }>
    | undefined
  private evaluationSink: DeliveryEvaluationSinkRegistration | undefined
  private workflowTraceSink: WorkflowTraceSinkRegistration | undefined
  private automationPresentationBinding: DeliveryPresentationProducerBinding | undefined
  private evolutionPresentationBinding: DeliveryPresentationProducerBinding | undefined
  private readonly activePresentationRegistrations = new WeakSet<object>()
  private readonly evaluationProducerGeneration = `assistant-delivery:${randomUUID()}`
  private readonly preferenceProducerGeneration = `assistant-delivery-preference:${randomUUID()}`
  private readonly acceptanceProducerGeneration = `assistant-delivery-acceptance:${randomUUID()}`
  private acceptanceSink: Readonly<{ token: symbol; registration: TaskAcceptanceRegistration }> | undefined
  private workItemReplyConsumer: WorkItemReplyConsumerRegistration | undefined
  private inboundIntakeObserver: DeliveryInboundIntakeObserver | undefined
  private ownerSelfIterationHandler:
    | Readonly<{ token: symbol; handler: OwnerSelfIterationControlHandler; dispose: () => void }>
    | undefined
  private readonly foregroundTaskCompletionListeners = new Set<() => void>()
  /** Send-time withdrawal checks for `withdrawable` owner notices, one per (authority, canonical source id). */
  private readonly ownerNotificationWithdrawals = new Map<string, Readonly<{ handle: string; authority: string; sourceId: string; registration: OwnerNotificationWithdrawal }>>()
  /** Live handles issued by `registerOwnerNotificationWithdrawal`, mapped to their (authority, source) key. */
  private readonly ownerNotificationWithdrawalHandles = new Map<string, string>()
  /** Slice-5 reply consumers, one per (authority, canonical owner-notice source id). */
  private readonly ownerNotificationReplies = new Map<string, Readonly<{ authority: string; sourceId: string; registration: OwnerNotificationReply }>>()
  private foregroundObserver: Readonly<{ token: symbol; generation: string; registration: ForegroundTaskObservationRegistration; handles: Map<string, { task: ForegroundTaskIdentity; handle: unknown }> }> | undefined
  /** Once a live verifier required acceptance, loss of that verifier must not silently bypass it. */
  private acceptanceRequired = false
  private readonly preferenceTurns = new WeakMap<Agent, Readonly<DeliveryPreferenceTurnAttestation>>()
  /** Claimed human turns of linked owner aliases; read-only alias inspection only. */
  // Alias turns pin the alias principal row version and link target observed at
  // claim time; a re-link (which bumps the principal version) invalidates them.
  private readonly aliasTurns = new WeakMap<Agent, Readonly<{ sessionId: string; bindingId: string;
    bindingVersion: number; principalRecordId: string; principalVersion: number; linkedToId: string;
    sourceEventId: string; sourceInboxId: string; turn: number }>>()
  private readonly goalWakeResults = new WeakMap<DeliveryGoalWakeInput, () => DeliveryGoalWakeResultPublication>()
  private tickFlight: Promise<void> | undefined
  private modelSelectionFlight: Promise<void> | undefined
  private presentationFlight: Promise<void> | undefined
  private workflowTraceFlight: Promise<void> | undefined
  private workItemFeedbackFlight: Promise<void> | undefined
  private workItemFeedbackCursor = 0
  private workItemFeedbackAckCursor = 0
  /** WP19 stage 1: audit writes never affect delivery; failures are counted in this process only (reset on restart). */
  private attentionAuditWriteFailures = 0
  /** WP19 stage 2c: process-local progress attention audit (no Delivery schema change). */
  private readonly progressAttentionAudit = new ProgressAttentionAudit()
  private progressAttentionAuditFailures = 0
  /** WP19 stage 3: process-local rejection log (rejected notices have no Outbox row). */
  private readonly attentionRejections = new AttentionRejectionLog()
  private naturalObjectiveFlight: Promise<void> | undefined
  private preferenceProjectionFlight: Promise<void> | undefined
  private inboundAdmissionRecoveryFlight: Promise<void> | undefined
  private inboundAdmissionRecoveryAfterSequence = 0
  private interruptedInboxNoticeFlight: Promise<void> | undefined
  private interruptedInboxNoticeAfterSequence = 0
  private readonly inboundAdmissionRecoveryController = new AbortController()
  private workflowTraceRetryTimer: ReturnType<typeof setTimeout> | undefined
  private preferenceProjectionRetryTimer: ReturnType<typeof setTimeout> | undefined
  private modelSelectionRetryTimer: ReturnType<typeof setTimeout> | undefined
  private runtime: DeliveryInboundRuntime | undefined
  private drainingRuntime: DeliveryInboundRuntime | undefined
  private readonly workerTickets: RayWorkerTicketRuntime | undefined
  private backgroundFailureDigestTimer: ReturnType<typeof setInterval> | undefined
  private lastFailureDigestFingerprint: string | undefined
  private failureDigestEpoch = 0
  private lastFailureDigestNotifiedAt = 0
  private workItemsMirror: WorkerTicketSyncMirror | undefined
  private goalsMirror: WorkerTicketSyncMirror | undefined
  private readonly dispatchedHandbackKeys = new Set<string>()
  private readonly inFlightHandbackKeys = new Set<string>()
  private readonly handbackRetryCounts = new Map<string, number>()
  private readonly pendingHandbackWakes = new Map<string, RayWorkerTicketSnapshot>()
  private readonly handbackWakeFlights = new Set<Promise<void>>()
  private readonly handbackWakeController = new AbortController()
  private timer: ReturnType<typeof setInterval> | undefined
  private active = true
  private acceptingAdmissions = true
  private readonly midShutdownCommandTransitions = new Set<Promise<void>>()
  private readonly activeBindingRotations = new Set<Promise<unknown>>()
  private reloadInterruptionCode: ReloadInterruptionFailureCode | undefined
  private readonly runtimeDrainPromise: Promise<void>
  private resolveRuntimeDrain: (() => void) | undefined
  private sessionLeases: DeliverySessionLeases | undefined

  constructor(ctx: Context, input: Config) {
    super(ctx, 'assistantDelivery')
    this.runtimeDrainPromise = new Promise<void>(resolve => {
      this.resolveRuntimeDrain = resolve
    })
    trustedDeliveryPreferenceProducers.add(this)
    Object.defineProperty(this, deliveryPreferenceProducerProbe, {
      value: () => this,
      enumerable: false,
      configurable: false,
      writable: false,
    })
    this.context = ctx
    if (input === undefined || input === null || typeof input !== 'object' || Array.isArray(input)) {
      throw new Error('assistant-delivery: invalid configuration: configuration object is required')
    }
    let config: Required<Config>
    try {
      config = AssistantDeliveryService.Config(input) as Required<Config>
    } catch (error) {
      throw new Error(`assistant-delivery: invalid configuration: ${String(error)}`, { cause: error })
    }
    const policy = ctx.get('assistantPolicy') as AssistantPolicyService | undefined
    if (policy === undefined) throw new Error('assistant-delivery: assistantPolicy service is required')
    const configuredRayHome = typeof policy.rayHomeDir === 'function' ? policy.rayHomeDir() : resolveConfiguredRayHome(undefined)
    const envDsh = process.env['DSH_HOME']
    const dshHome = typeof envDsh === 'string' && envDsh.trim() !== '' && isAbsolute(envDsh.trim())
      ? resolve(envDsh.trim())
      : join(homedir(), '.dsh')
    if (config.databasePath === undefined || config.spoolPath === undefined) {
      config = {
        ...config,
        databasePath: config.databasePath ?? (
          configuredRayHome !== undefined && configuredRayHome.trim() !== ''
            ? defaultRayPluginStatePath(configuredRayHome, 'assistant-delivery', 'state.sqlite')
            : join(dshHome, 'assistant-delivery', 'state.sqlite')
        ),
        spoolPath: config.spoolPath ?? (
          configuredRayHome !== undefined && configuredRayHome.trim() !== ''
            ? defaultRayPluginStatePath(configuredRayHome, 'assistant-delivery', 'spool')
            : join(dshHome, 'assistant-delivery', 'spool')
        ),
      }
    }
    if (!isAbsolute(config.databasePath) || !isAbsolute(config.spoolPath) || !isAbsolute(config.defaultWorkspace)) {
      throw new Error('assistant-delivery: databasePath, spoolPath, and defaultWorkspace must be absolute paths')
    }
    mkdirSync(config.spoolPath, { recursive: true, mode: 0o700 })
    chmodSync(config.spoolPath, 0o700)
    installDiagnosticStderrExporter(ctx)
    let ownerRoutes: OwnerRouteAuthority[]
    try {
      ownerRoutes = config.ownerRoutes.map(route => canonicalOwnerRouteAuthority(route))
    } catch (error) {
      throw new Error(`assistant-delivery: invalid owner route authority: ${String(error)}`, { cause: error })
    }
    if (new Set(ownerRoutes.map(route => route.id)).size !== ownerRoutes.length) {
      throw new Error('assistant-delivery: invalid owner route authority: duplicate id')
    }
    const frozenOwnerRoutes = Object.freeze(ownerRoutes.map(route => Object.freeze({
      ...route,
      conversation: Object.freeze({ ...route.conversation }),
      principal: Object.freeze({ ...route.principal }),
    })))
    this.config = { ...config, ownerRoutes: frozenOwnerRoutes }
    this.continuityConfig = resolveSessionContinuityConfig(config.sessionContinuity)
    this.ownerRoutes = new Map(frozenOwnerRoutes.map(route => [route.id, route]))
    this.policy = policy
    const ownerRouteGuard: OwnerRouteDispatchGuard = {
      ownerRoutes: [...this.ownerRoutes.values()],
      authorize: ({ authority, sourceId, idempotencyKey }) =>
        authorizeOwnerRoute(this.policy, authority, sourceId, idempotencyKey).effect === 'allow',
    }
    this.ownerRouteGuard = Object.freeze(ownerRouteGuard)
    this.deliveryStore = new DeliveryStore({ path: config.databasePath, maxTextBytes: config.maxTextBytes })
    const deliveryDbParticipants: Array<() => void> = []
    if (policy.raySelf !== undefined && config.databasePath !== ':memory:' && typeof policy.raySelf.registerDatabaseParticipant === 'function') {
      try { policy.raySelf.registerDatabase('assistant-delivery', config.databasePath) } catch {}
      deliveryDbParticipants.push(policy.raySelf.registerDatabaseParticipant({
        id: 'assistant-delivery:store',
        checkpoint: () => this.deliveryStore.checkpoint(),
        beforeCloneImport: () => this.deliveryStore.closeForReload(),
        afterCloneImport: () => this.deliveryStore.reopen(),
      }))
    }
    this.workerTickets = configuredRayHome === undefined || configuredRayHome.trim() === ''
      ? undefined
      : new RayWorkerTicketRuntime({
          rayHome: configuredRayHome,
          policy,
          deliveryStore: this.deliveryStore,
          defaultWorkspace: config.defaultWorkspace,
          defaultAgentPreset: config.defaultAgentPreset,
          defaultProvider: config.agentProvider,
          defaultModel: config.agentModel,
          ...(config.workerAgentProvider === undefined ? {} : { workerDefaultProvider: config.workerAgentProvider }),
          ...(config.workerAgentModel === undefined ? {} : { workerDefaultModel: config.workerAgentModel }),
          ...(config.workerAgentReasoningEffort === undefined ? {} : { workerDefaultReasoningEffort: config.workerAgentReasoningEffort }),
          maxOutputTokens: config.agentMaxOutputTokens,
          progressHeartbeatMs: config.workerProgressIntervalMs,
          getAgentPresets: () => this.context.get('agentPresets'),
          getModelSelection: conversation => this.deliveryStore.getModelSelection(conversation),
          getWorkerModelSelection: conversation => this.deliveryStore.getWorkerModelSelection(conversation),
          isOwnerSessionAgent: agent => this.isOwnerSessionAgent(agent),
          getRaySelf: () => this.raySelfRuntime(),
          resolveWritableRootsForDispatch: (frontAgent, binding) => {
            const scope = policy.resolveTurnIsolationScope?.(String(frontAgent.session.id))
            if (scope?.tainted) {
              return [scope.boundWorkspace ?? binding.workspace]
            }
            const registryWorkspaces = (() => {
              try {
                const reg = (this.context as { get?: (key: string) => unknown }).get?.('workspaceRegistry') as {
                  list?: () => ReadonlyArray<{ path?: unknown }>
                } | undefined
                return (reg?.list?.() ?? [])
                  .map(w => (typeof w?.path === 'string' ? w.path : ''))
                  .filter(Boolean)
              } catch {
                return [] as string[]
              }
            })()
            const extraRoots = policy.getExtraWritableRoots?.() ?? []
            return [...new Set([
              binding.workspace,
              config.defaultWorkspace,
              ...registryWorkspaces,
              ...extraRoots,
            ])]
          },
          publishNarration: ticket => this.publishWorkerTicketNarration(ticket),
          notifyRestartRecovered: tickets => this.publishWorkerRestartRecoveryNotice(tickets),
          workerCompletionJudge: {
            enabled: config.workerCompletionJudge?.enabled === true,
            maxRounds: config.workerCompletionJudge?.maxRounds ?? 2,
            evaluate: (input: RayWorkerCompletionJudgeInput): RayWorkerCompletionJudgeResult | undefined => {
              const verifier = this.context.get('assistantVerifier' as never, false) as {
                evaluateWorkerCompletion?: (req: RayWorkerCompletionJudgeInput) => RayWorkerCompletionJudgeResult
              } | undefined
              if (typeof verifier?.evaluateWorkerCompletion !== 'function') return undefined
              return verifier.evaluateWorkerCompletion(input)
            },
          },
          onWorkerProgress: (ticket, update) => this.publishWorkerTicketProgress(ticket, update),
          wakeFrontOnHandback: ticket => this.scheduleHandbackFrontWake(ticket),
          onTicketUpdated: ticket => this.syncWorkerTicketToMirrors(ticket),
          warn: message => this.context.logger.warn(message),
        })
    if (this.workerTickets !== undefined) {
      const ticketsRuntime = this.workerTickets
      ctx.inject(['assistantPolicy'], policyCtx => {
        if (!this.active) return
        const injectedPolicy = policyCtx.get('assistantPolicy') as AssistantPolicyService | undefined
        ticketsRuntime.hydratePersistedSessionRoles(injectedPolicy?.raySelf)
      })
    }
    if (this.workerTickets !== undefined && policy.raySelf !== undefined && typeof policy.raySelf.registerDatabaseParticipant === 'function') {
      const ticketsRuntime = this.workerTickets
      deliveryDbParticipants.push(policy.raySelf.registerDatabaseParticipant({
        id: 'assistant-delivery:worker-tickets',
        checkpoint: () => ticketsRuntime.checkpoint(),
        beforeCloneImport: () => ticketsRuntime.closeForReload(),
        afterCloneImport: () => ticketsRuntime.reopen(),
      }))
    }
    if (config.restart !== undefined && (!isAbsolute(config.restart.databasePath)
      || config.restart.databasePath === config.databasePath || !this.ownerRoutes.has(config.restart.ownerRouteId))) {
      throw new Error('assistant-delivery: restart requires a separate absolute journal and an exact configured owner route')
    }
    const reloadConfig = config.inProcessReload
    if (reloadConfig?.profilePath !== undefined && !isAbsolute(reloadConfig.profilePath)) {
      throw new Error('assistant-delivery: inProcessReload requires absolute profilePath and stagingDir paths')
    }
    if (reloadConfig?.stagingDir !== undefined && !isAbsolute(reloadConfig.stagingDir)) {
      throw new Error('assistant-delivery: inProcessReload requires absolute profilePath and stagingDir paths')
    }
    if (reloadConfig?.enabled !== false) {
      if (reloadConfig?.package !== undefined && IN_PROCESS_RELOAD_DENYLIST.includes(reloadConfig.package)) {
        throw new Error(`assistant-delivery: inProcessReload package ${reloadConfig.package} is denied`)
      }
      const runtime = createInProcessReloadRuntime(ctx, {
        ...(reloadConfig?.profilePath === undefined ? {} : { profilePath: reloadConfig.profilePath }),
        ...(reloadConfig?.entryId === undefined ? {} : { entryId: reloadConfig.entryId }),
        ...(reloadConfig?.package === undefined ? {} : { package: reloadConfig.package }),
        ...(reloadConfig?.stagingDir === undefined ? {} : { stagingDir: reloadConfig.stagingDir }),
        hostGeneration: () => reloadConfig?.hostGeneration ?? 1,
        isActive: () => this.active,
        ...(reloadConfig?.timeoutMs === undefined ? {} : { timeoutMs: reloadConfig.timeoutMs }),
      })
      ctx.reflect.provide('inProcessReload', runtime, () => this.active)
    }
    try { this.restartStore = config.restart === undefined ? undefined : new RestartStore({ path: config.restart.databasePath }) }
    catch (error) {
      this.restartStore = undefined
      ctx.logger.warn(`assistant-delivery: planned restart disabled; journal unavailable: ${String(error)}`)
    }
    if (this.restartStore !== undefined) {
      const extension = import.meta.url.endsWith('.ts') ? 'ts' : 'js'
      this.restartCodeDigest = restartDigest(['service', 'agent-runtime', 'restart-runtime', 'restart-native', 'restart-store', 'tools']
        .map(name => createHash('sha256').update(readFileSync(new URL(`./${name}.${extension}`, import.meta.url))).digest('hex')))
    }
    if (this.restartStore !== undefined) {
      const permitted = (): boolean => this.restartDispatchPermitted(ctx.get('agents')?.currentInitiator())
      ctx.on('agent/pre-step', async (_payload, next) => permitted() ? await next() : { kind: 'reject' as const }, { prepend: true })
      ctx.on('llm/stream', async function* (_options: GenerateOptions, next: () => AsyncIterable<StreamChunk>) {
        if (!permitted()) throw new Error('assistant-delivery: Host is draining for planned maintenance')
        yield* next()
      }, { prepend: true })
      ctx.on('tools/execute', async (execution, next) => {
        if (!this.restartDispatchPermitted(execution.agent)) throw new Error('assistant-delivery: Host is draining for planned maintenance')
        return await next()
      }, { prepend: true })
    }
    ctx.on('agent/inbox/claimed', ({ agent, message, turn }) => {
      this.capturePreferenceTurn(agent, message.source, turn)
      this.captureAliasTurn(agent, message.source, turn)
    })
    ctx.on('agent/inbox/discarded', ({ agent }) => {
      this.preferenceTurns.delete(agent)
      this.aliasTurns.delete(agent)
    })
    ctx.on('agent/status', ({ agent, status }) => {
      if (status === 'idle') {
        this.preferenceTurns.delete(agent)
        this.aliasTurns.delete(agent)
      }
    })
    ctx.on('session/event', (session, event) => {
      if (this.active && isContinuityHandoffEvent(event)) {
        // Defer deleting the durable SQLite row until `sessions.flush(session)`
        // persists this event to disk, so a crash before flush never loses the handoff.
        this.pendingHandoffFlushSessions.add(String(session.id))
      }
      if (event.type !== 'turn/end') return
      const sid = String(session.id)
      if (this.active && this.pendingHandoffFlushSessions.has(sid)) {
        this.trackContinuityBackground(async () => {
          if (!this.active || !this.pendingHandoffFlushSessions.has(sid)) return
          const sessions = this.context.get('sessions')
          const live = sessions?.get(SessionId(sid))
          if (live === undefined) return
          const flushed = await sessions?.flush(live).catch(() => false)
          if (flushed) {
            this.markContinuityHandoffFlushed(sid)
          }
        })
      }
      this.mirrorCanonicalTurnEndReply(session, event)
    })
    ctx.on('session/disposed', session => {
      const sid = String(session.id)
      this.pendingHandoffFlushSessions.delete(sid)
      this.preparedContinuityRollovers.delete(sid)
    })
    ctx.on('agent/pre-step', async (payload, next) => {
      const decision = await next()
      if (!this.active || decision.kind !== 'enter' || payload.signal.aborted || payload.step !== 1) return decision
      if (decision.messages.some(message => (message.source as { kind?: unknown } | undefined)?.kind === 'goal')) {
        return decision
      }
      const agent = payload.agent ?? ctx.get('agents')?.currentInitiator?.()
      if (agent === undefined) return decision
      const sid = String(agent.session.id)
      const pending = this.deliveryStore.getSessionContinuityHandoff(sid)
      if (pending === undefined) return decision
      if (agent.session.snapshotEvents().some(isContinuityHandoffEvent)) {
        // Only delete the durable SQLite row if this session wasn't freshly injected
        // in memory awaiting flush (i.e. it was already loaded durably from disk).
        if (!this.pendingHandoffFlushSessions.has(sid)) {
          try { this.deliveryStore.deleteSessionContinuityHandoff(sid) } catch {}
        }
        return decision
      }
      const handoffSource = {
        kind: 'ray-episodic',
        form: 'continuity-handoff',
        episodeIds: [...pending.episodeIds],
        fromSessionId: pending.fromSessionId,
        generation: pending.generation,
        ...(pending.hasUntrusted
          ? {
              tainted: true,
              taintSource: 'recalled-episode',
              trustTier: 'untrusted-external',
            }
          : {}),
      } as unknown as UserMessage['source']
      const handoffMessage = createUserMessage({
        content: [{ type: 'text', text: pending.text }],
        source: handoffSource,
      })
      return {
        ...decision,
        messages: [handoffMessage, ...decision.messages],
      }
    })
    ctx.inject(['personalMemory' as never], () => {
      if (!this.active || !this.acceptingAdmissions || this.convergeController.signal.aborted) return
      if (
        this.config.schedulerEnabled
        && this.continuityConfig.enabled
        && this.runtime !== undefined
        && !this.startupContinuitySweepScheduled
      ) {
        this.scheduleStartupContinuitySweep()
        return
      }
      void this.convergeOwnerSessions().catch(() => {})
    })
    ctx.inject(['sessionPersistence' as never], () => {
      if (!this.active || !this.acceptingAdmissions || this.convergeController.signal.aborted) return
      if (
        this.context.get('personalMemory' as never) !== undefined
        && this.config.schedulerEnabled
        && this.continuityConfig.enabled
        && this.runtime !== undefined
        && !this.startupContinuitySweepScheduled
      ) {
        this.scheduleStartupContinuitySweep()
        return
      }
      void this.convergeOwnerSessions().catch(() => {})
    })
    ctx.inject(['assistantWorkItems' as never], wiCtx => {
      const mirror = wiCtx.get('assistantWorkItems' as never) as WorkerTicketSyncMirror | undefined
      if (mirror === undefined || typeof mirror.syncRayWorkerTicket !== 'function') return
      this.workItemsMirror = mirror
      this.backfillWorkerTicketsToMirror(mirror)
      return () => {
        if (this.workItemsMirror === mirror) this.workItemsMirror = undefined
      }
    })
    ctx.inject(['assistantGoals' as never], goalsCtx => {
      const mirror = goalsCtx.get('assistantGoals' as never) as WorkerTicketSyncMirror | undefined
      if (mirror === undefined || typeof mirror.syncRayWorkerTicket !== 'function') return
      this.goalsMirror = mirror
      this.backfillWorkerTicketsToMirror(mirror)
      return () => {
        if (this.goalsMirror === mirror) this.goalsMirror = undefined
      }
    })
    this.registry = new DeliveryAdapterRegistry({
      accept: async envelope => {
        const result = await this.acceptInbound(envelope)
        return { duplicate: result.duplicate, inboxId: result.inboxId, status: result.status }
      },
      observe: observation => this.observeInbound(observation),
      receipt: async receipt => {
        if (!this.active) return
        this.deliveryStore.recordReceipt(receipt)
      },
      progressJournal: {
        begin: async (intent, fingerprint, sequence, showDetails) => this.progressAuthorized(intent)
          ? this.deliveryStore.beginProgress(intent, fingerprint, sequence, showDetails) : undefined,
        get: async (intent, fingerprint) => this.progressAuthorized(intent)
          ? this.deliveryStore.getProgress(intent, fingerprint) : undefined,
        created: async (intent, fingerprint, handle) => this.progressAuthorized(intent)
          ? this.deliveryStore.attachProgressHandle(intent, fingerprint, handle) : undefined,
        advance: async (intent, fingerprint) => this.progressAuthorized(intent)
          ? this.deliveryStore.advanceProgress(intent, fingerprint) : undefined,
        stageTerminal: async (intent, fingerprint) => this.progressAuthorized(intent)
          ? this.deliveryStore.stageProgressTerminal(intent, fingerprint) : undefined,
        delivered: async (intent, fingerprint) => {
          if (this.progressAuthorized(intent)) this.deliveryStore.confirmProgressTerminal(intent, fingerprint)
        },
        recover: async (channel, account, fingerprint, limit) => this.active
          ? this.deliveryStore.recoverProgress(channel, account, fingerprint, limit,
            (binding, inbox) => this.isInboundAuthorized(binding, inbox.envelope)) : [],
      },
    })
    const imageMaterializer = new InboundImageMaterializer({
      store: this.deliveryStore,
      registry: this.registry,
      getAttachments: () => ctx.get('attachments'),
      isAuthorized: (binding, envelope) => this.isInboundAuthorized(binding, envelope),
    })
    this.outbound = new DeliveryCoordinator({ store: this.deliveryStore, registry: this.registry,
      ownerId: this.ownerId, leaseMs: config.leaseMs, maxAttempts: config.maxAttempts,
      maxConcurrency: config.maxConcurrency, retryBaseMs: config.retryBaseMs, retryMaxMs: config.retryMaxMs,
      tickIntervalMs: config.tickIntervalMs,
      warn: message => ctx.logger.warn(message),
      ownerRouteGuard: this.ownerRouteGuard,
      notificationGuard: record => this.#notificationGuard(record),
      onOutboxSettled: record => {
        if (!this.active || !this.acceptingAdmissions) return
        if (record.intent.bindingId) {
          this.schedulePostTurnContinuityCheck(record.intent.bindingId)
        }
      },
    })
    this.inbound = new InboundCoordinator({ store: this.deliveryStore, processor: () => this.runtime,
      ownerId: this.ownerId, leaseMs: config.leaseMs, shutdownGraceMs: config.shutdownGraceMs,
      maxAttempts: config.maxAttempts, maxConcurrency: config.maxConcurrency,
      retryBaseMs: config.retryBaseMs, retryMaxMs: config.retryMaxMs,
      tickIntervalMs: config.tickIntervalMs,
      warn: message => ctx.logger.warn(message),
      onBeforeRecover: () => this.sessionLeases?.renewActive(),
      onInboxSettled: settled => {
        if (!this.active || !this.acceptingAdmissions) return
        if (settled.outcome === 'session-format-recovered') {
          if (this.config.schedulerEnabled) void this.tick().catch(() => {})
          return
        }
        if (settled.outcome === 'processed') {
          if (settled.bindingId !== undefined) {
            this.schedulePostTurnContinuityCheck(settled.bindingId)
          }
          this.kickTick()
        }
      },
      blockedSessions: () => {
        const blocked = new Set<string>()
        for (const batch of this.pendingCoalesceBatches.values()) {
          blocked.add(batch.sessionId)
        }
        for (const sessionId of this.steeringSessions.keys()) {
          blocked.add(sessionId)
        }
        if (this.restartStore === undefined) return blocked
        for (const req of this.restartStore.listRequests({ statuses: ['resuming'], limit: 100 })) {
          const task = this.restartStore.getTask(req.inboxId)
          if (task?.binding.sessionId) blocked.add(task.binding.sessionId)
        }
        return blocked
      } })
    ctx.on('internal/update', (_nextConfig, next) => {
      this.reloadInterruptionCode = 'config-reload-interrupted'
      return next()
    })
    ctx.inject(['agents', 'sessions', 'llm'], runtimeCtx => {
      let deliveryRuntime: DshDeliveryRuntime | undefined
      const sessionLeases = new DeliverySessionLeases(runtimeCtx, {
        requiresLease: sessionId => this.deliveryStore.requiresSessionLease(sessionId),
        isActiveOwnerSession: sessionId => this.deliveryStore.isActiveOwnerSession(sessionId),
        isDesktopOwnerSession: sessionId => this.isDesktopOwnerConsoleSession(sessionId),
        leaseMs: Math.min(config.leaseMs, 300_000),
        claim: (target, holderId, leaseMs) => this.deliveryStore.claimSessionLease(target, holderId, leaseMs),
        dispatch: lease => this.deliveryStore.markSessionLeaseDispatched(lease),
        valid: lease => this.deliveryStore.hasSessionLease(lease),
        renew: (lease, leaseMs) => this.deliveryStore.renewSessionLease(lease, leaseMs),
        finish: (lease, input) => this.deliveryStore.finishSessionLease(lease, input),
        warn: message => runtimeCtx.logger.warn(message),
        serviceFiber: ctx.fiber,
        hasActiveInboundDrain: () => this.inbound.hasActive(),
        onInboundDisposeDrain: async () => {
          if (!this.acceptingAdmissions) {
            await this.runtimeDrainPromise
            return
          }
          const reloadCode = this.reloadInterruptionCode ?? 'service-reload-interrupted'
          deliveryRuntime?.markDisposing(reloadCode)
          await this.inbound.stop(reloadCode, { immediate: true })
        },
        hasActiveNativeDrain: () => {
          const owner = this.nativeWebOwner as { hasPendingDrain?: () => boolean; hasActiveInputs?: () => boolean } | undefined
          return owner?.hasPendingDrain?.() ?? owner?.hasActiveInputs?.() ?? false
        },
        onNativeDisposeDrain: async () => {
          await this.nativeWebOwner?.dispose()
        },
      })
      this.sessionLeases = sessionLeases
      const webRuntime = { ctx: runtimeCtx, leases: sessionLeases }
      this.nativeWebRuntime = webRuntime
      this.workerTickets?.attachRuntime(runtimeCtx)
      runtimeCtx.effect(() => () => {
        deliveryRuntime?.markDisposing(this.reloadInterruptionCode ?? 'service-reload-interrupted')
        if (this.nativeWebRuntime === webRuntime) this.nativeWebRuntime = undefined
        if (this.sessionLeases === sessionLeases) this.sessionLeases = undefined
        this.workerTickets?.detachRuntime(runtimeCtx)
      })
      deliveryRuntime = new DshDeliveryRuntime(runtimeCtx, policy, {
        ...(this.restartStore === undefined ? {} : { restart: { store: this.restartStore, config: config.restart,
          invocationId: this.restartInvocationId,
          authorize: (record: RestartRecord) => this.restartAuthorized(record),
          authorizeTask: (inboxId: string) => this.restartAuthorized({ inboxId }),
          onContinuationAdmitted: (record: RestartRecord, sessionId: string) =>
            this.releaseRestartFenceOnAdmission(record, sessionId),
          isRestartSafeTool: (agent: Agent, name: string) => this.isRestartSafeTool(agent, name),
        } }),
        sessionLeases,
        sessionNamespace: this.deliveryStore.instanceId(),
        workspace: config.defaultWorkspace, agentPreset: config.defaultAgentPreset, policyRef: config.policyRef,
        getAgentPresets: () => runtimeCtx.get('agentPresets'),
        getWorkerTickets: () => this.workerTickets,
        ownsSession: sessionId => this.ownsSession(sessionId),
        isOwnerSessionAgent: agent => this.isOwnerSessionAgent(agent),
        readOwnerApprovalStatus: agent => this.readOwnerApprovalStatus(agent),
        provider: config.agentProvider, model: config.agentModel, maxOutputTokens: config.agentMaxOutputTokens,
        ...(config.frontAgentProvider === undefined ? {} : { frontProvider: config.frontAgentProvider }),
        ...(config.frontAgentModel === undefined ? {} : { frontModel: config.frontAgentModel }),
        ...(config.frontAgentReasoningEffort === undefined ? {} : { frontReasoningEffort: config.frontAgentReasoningEffort }),
        ...(config.workerAgentProvider === undefined ? {} : { workerDefaultProvider: config.workerAgentProvider }),
        ...(config.workerAgentModel === undefined ? {} : { workerDefaultModel: config.workerAgentModel }),
        ...(config.workerAgentReasoningEffort === undefined ? {} : { workerDefaultReasoningEffort: config.workerAgentReasoningEffort }),
        frontFastLane: config.frontFastLane as FrontFastLaneConfig,
        busyFrontSteer: config.busyFrontSteer as BusyFrontSteerConfig,
        timeoutHandoffToWorker: config.timeoutHandoffToWorker === true,
        getWorkerModelSelection: conversation => this.deliveryStore.getWorkerModelSelection(conversation),
        setWorkerModelSelection: (conversation, route) => this.deliveryStore.setWorkerModelSelection(conversation, route),
        clearWorkerModelSelection: conversation => this.deliveryStore.clearWorkerModelSelection(conversation),
        maxAutoContinuationTurns: config.agentMaxAutoContinuationTurns,
        taskTimeoutMs: config.agentTaskTimeoutMs,
        goalContinuationTimeoutMs: config.agentGoalContinuationTimeoutMs,
        maxTextBytes: config.maxTextBytes,
        prepareForegroundTaskAcceptance: (binding, envelope) => this.prepareForegroundTaskAcceptance(binding, envelope),
        completeForegroundTaskAcceptance: (handle, input) => this.completeForegroundTaskAcceptance(handle, input),
        recordForegroundTaskModelSelection: (handle, input) => this.deliveryStore.recordForegroundTaskModelSelection({ contractId: handle.contractId, ...input }),
        beginForegroundTaskExecution: (binding, envelope) => this.beginForegroundTaskExecution(binding, envelope),
        recordForegroundExecutionModelSelection: (inboxId, input) => {
          this.deliveryStore.recordForegroundExecutionModelSelection({ inboxId, ...input })
          if (this.restartStore?.getTask(inboxId) !== undefined) {
            if (this.restartStore.getRequestForTask(inboxId) === undefined) {
              try { this.restartStore.observeModel(inboxId, input) }
              catch (error) { this.context.logger.warn(`assistant-delivery: restart model observation unavailable: ${String(error)}`) }
            } else this.restartStore.captureModel(inboxId, input)
          }
        },
        completeForegroundTaskExecution: (inboxId, input) => this.completeForegroundTaskExecution(inboxId, input),
        recordInterruptedTurnSummary: (inboxId, failureCode, summary) =>
          this.deliveryStore.recordInterruptedTurnSummary({ inboxId, failureCode, summary }),
        recoverUnsupportedSessionFormat: (binding, inboxId, signal) =>
          this.recoverUnsupportedSessionFormat(binding, inboxId, signal),
        onSessionFlushed: sessionId => this.markContinuityHandoffFlushed(sessionId),
        modelPickerTtlMs: config.modelPickerTtlMs,
        permissionPickerTtlMs: config.permissionPickerTtlMs,
        configPickerTtlMs: config.configPickerTtlMs,
        buildConfigPicker: (binding, envelope, activeCategory) =>
          this.buildConfigPickerForCommand(binding, envelope, activeCategory),
        applyConversationPreferenceMutation: (binding, envelope, pairs) =>
          this.applyConversationPreferenceMutation(binding, envelope, pairs),
        getModelSelection: conversation => this.deliveryStore.getModelSelection(conversation),
        clearStaleModelReasoningEffort: (conversation, expected) =>
          this.deliveryStore.clearStaleModelReasoningEffort({ conversation, expected }),
        imageMaterializer,
        isInboundAuthorized: (binding, envelope) => this.isInboundAuthorized(binding, envelope),
        isPermissionController: (binding, envelope) => this.isPermissionController(binding, envelope),
        isOwnerFeedbackController: (binding, envelope) =>
          this.isOwnerFeedbackController(binding, envelope),
        authorizeOwnerPreferenceFeedback: (binding, envelope, selections) =>
          this.authorizeOwnerPreferenceFeedback(binding, envelope, selections),
        dispatchPreferenceFeedback: events => this.dispatchPreferenceFeedback(events),
        replyCompletedPreferenceTurn: (agent, binding, envelope, reply) =>
          this.replyCompletedPreferenceTurn(agent, binding, envelope, {
            text: reply.text,
            ...(reply.format === undefined ? {} : { format: reply.format === 'config-picker' ? 'plain' : reply.format }),
            ...(reply.modelPicker === undefined ? {} : { modelPicker: reply.modelPicker }),
            ...(reply.permissionPicker === undefined ? {} : { permissionPicker: reply.permissionPicker }),
          }),
        dispatchObjectiveFeedback: (binding, envelope, objectiveStatus) =>
          this.dispatchObjectiveFeedback(binding, envelope, objectiveStatus),
        dispatchNaturalObjectiveFeedback: (binding, envelope) =>
          this.dispatchNaturalObjectiveFeedback(binding, envelope),
        dispatchWorkflowCommand: (binding, envelope, command) =>
          this.dispatchWorkflowCommand(binding, envelope, command),
        dispatchLearningCommand: (binding, envelope, action, preferenceKey) =>
          this.dispatchLearningCommand(binding, envelope, action, preferenceKey),
        raySelfGrowthReport: () => this.raySelfRuntime()?.growthReport?.(),
        rayCognitiveSummary: () => this.rayCognitiveSummary(),
        dispatchOwnerSelfIterationCommand: (binding, envelope, command) =>
          this.dispatchOwnerSelfIterationCommand(binding, envelope, command),
        dispatchVersionQuery: (binding, envelope, query) =>
          this.dispatchVersionQuery(binding, envelope, query),
        authorizePermissionReply: (binding, envelope) => this.authorizePermissionReply(binding, envelope),
        beginModelCommand: (conversation, target) => this.deliveryStore.beginModelCommand(conversation, target),
        commitModelCommand: input => this.deliveryStore.commitModelCommand(input),
        progress: async (binding, eventId, update, origin) => {
          // WP19 stage 2c: audit only; the send path below is unchanged.
          try { this.progressAttentionAudit.record({ bindingId: binding.id, eventId, origin, update }) }
          catch { this.progressAttentionAuditFailures += 1 }
          const adapter = this.registry.get(binding.conversation.channel, binding.conversation.account)
          await adapter?.progress?.({
            bindingId: binding.id,
            target: { conversation: binding.conversation, principal: binding.principal },
            eventId,
            update,
            origin,
          })
        },
        replyCommand: (binding, eventId, reply, idempotencyKey) => { this.replyCommand(binding, {
          idempotencyKey: idempotencyKey ?? this.inboundReplyIdempotencyKey(binding, eventId),
          text: reply.text,
          replyToEventId: eventId,
          ...(reply.format === undefined ? {} : { format: reply.format }),
          ...(reply.configPicker === undefined ? {} : { configPicker: reply.configPicker }),
          ...(reply.modelPicker === undefined ? {} : { modelPicker: reply.modelPicker }),
          ...(reply.permissionPicker === undefined ? {} : { permissionPicker: reply.permissionPicker }),
        }) },
      })
      this.activeDeliveryRuntime = deliveryRuntime
      const unregister = this.registerInboundRuntime(deliveryRuntime)
      void this.drainModelSelectionSettlements().catch(() => {})
      void this.workerTickets?.recoverUnfinishedTickets().catch(error => {
        this.context.logger.warn(`assistant-delivery: worker ticket recovery failed: ${String(error)}`)
      })
      return () => {
        if (this.activeDeliveryRuntime === deliveryRuntime) this.activeDeliveryRuntime = undefined
        unregister()
      }
    })
    // Register behind Policy's risk reviewer, but before the generic Web remote.
    // A plain approval/request listener can be starved by an earlier remote
    // waterfall (notably a Web-enabled Host with a headless Lark conversation).
    ctx.inject(['approval', 'assistantPolicy'], approvalCtx => approvalCtx.effect(() => {
      if (typeof approvalCtx.assistantPolicy.registerHumanApprovalAnswerer !== 'function'
        || typeof approvalCtx.assistantPolicy.isAutoReviewEscalation !== 'function') {
        throw new Error('assistant-delivery: upgrade assistant-policy with Delivery; human approval routing is unavailable')
      }
      return approvalCtx.assistantPolicy.registerHumanApprovalAnswerer((request, next) =>
        this.requestToolApproval(approvalCtx, request, next))
    }, 'assistant-delivery.tool-approval-route'))
    ctx.effect(() => {
      const policy = this.policy
      const cleanups: Array<() => void> = []
      if (typeof policy.registerApprovalChannelProbe === 'function') {
        cleanups.push(policy.registerApprovalChannelProbe(() => this.hasActiveApprovalChannel()))
      }
      if (typeof policy.registerOwnerDirectReplyPredicate === 'function') {
        cleanups.push(policy.registerOwnerDirectReplyPredicate(execution =>
          this.isOwnerDirectReplyExecution(execution)))
      }
      if (typeof policy.registerOwnerPrincipalResolver === 'function') {
        cleanups.push(policy.registerOwnerPrincipalResolver(() =>
          this.resolveOwnerApprovalPrincipalId()))
      }
      if (typeof policy.onProposalChanged === 'function') {
        cleanups.push(policy.onProposalChanged(event => {
          this.handleToolProposalChanged(event)
        }))
      }
      return () => {
        for (const cleanup of cleanups.splice(0).reverse()) {
          try { cleanup() } catch {}
        }
      }
    }, 'assistant-delivery.sm2-policy-hooks')
    ctx.inject(['tools', 'assistantPolicy'], toolsCtx => registerDeliveryTools(toolsCtx, this))
    // rc.1 exposes questions as an Agent-scoped waterfall. Delivery is one
    // answerer in that chain, so Web and other frontends may call `next()` and
    // coexist without a competing service provider or a private ApiProxy seam.
    ctx.inject(['userQuestions'], questionCtx => questionCtx.on(
      'user-questions/request',
      (request, next) => this.answerUserQuestion(request, next),
      { prepend: true },
    ))
    // Presentation writes are intentionally reverse-bound. Delivery creates
    // the publisher closure and hands it only to the exact live domain service;
    // a public service-slot caller can no longer forge a terminal projection.
    const currentAutomations = ctx.get('assistantAutomations' as never) as unknown
    if (isTrustedDeliveryPresentationProducer(currentAutomations)) {
      this.bindPresentationProducer('assistant-automations', currentAutomations)
    }
    ctx.inject(['assistantAutomations' as never], automationsCtx => {
      const producer = automationsCtx.get('assistantAutomations' as never) as unknown
      if (!isTrustedDeliveryPresentationProducer(producer)) return
      return this.bindPresentationProducer('assistant-automations', producer)
    })
    const currentEvolution = ctx.get('assistantEvolution' as never) as unknown
    if (isTrustedDeliveryPresentationProducer(currentEvolution)) {
      this.bindPresentationProducer('assistant-evolution', currentEvolution)
    }
    ctx.inject(['assistantEvolution' as never], evolutionCtx => {
      const producer = evolutionCtx.get('assistantEvolution' as never) as unknown
      if (!isTrustedDeliveryPresentationProducer(producer)) return
      return this.bindPresentationProducer('assistant-evolution', producer)
    })
    try {
      this.deliveryStore.reconcileColdReloadSessionLeases()
    } catch (error) {
      ctx.logger.warn(`assistant-delivery: failed to reconcile stale session leases on startup: ${String(error)}`)
    }
    if (config.schedulerEnabled) this.start()
    if (config.backgroundFailureDigest?.enabled === true) {
      const checkIntervalMs = Math.max(1_000, config.backgroundFailureDigest.checkIntervalMs ?? 15 * 60_000)
      this.backgroundFailureDigestTimer = setInterval(() => {
        if (!this.active) return
        void this.runBackgroundFailureDigestCheck(Date.now()).catch(() => {})
      }, checkIntervalMs)
      this.backgroundFailureDigestTimer.unref?.()
    }
    ctx.effect(() => async () => {
      if (this.backgroundFailureDigestTimer !== undefined) {
        clearInterval(this.backgroundFailureDigestTimer)
        this.backgroundFailureDigestTimer = undefined
      }
      const leases = this.sessionLeases
      this.acceptingAdmissions = false
      this.drainingRuntime ??= this.runtime
      leases?.beginShutdown()
      // Disarm the scheduler before the first await: the Web owner drain can
      // take seconds, and an armed tick must not run against a disposed service.
      this.clearSchedulerTimers()
      try {
        // The isolated Web owner may already be unwinding concurrently. Await
        // its memoized drain while the delivery Store is still available so a
        // successfully disposed Agent can record its quiescent lease release.
        await this.nativeWebOwner?.dispose()
        await this.stopInternal()
        await Promise.resolve()
        const pendingCommandWork = [
          ...this.midShutdownCommandTransitions,
          ...this.activeBindingRotations,
        ]
        if (pendingCommandWork.length > 0) {
          let transitionTimeout: ReturnType<typeof setTimeout> | undefined
          try {
            await Promise.race([
              Promise.allSettled(pendingCommandWork),
              new Promise<void>(resolve => {
                transitionTimeout = setTimeout(resolve, 2_500)
                transitionTimeout.unref?.()
              }),
            ])
          } finally {
            if (transitionTimeout !== undefined) clearTimeout(transitionTimeout)
          }
        }
      } finally {
        this.active = false
        this.drainingRuntime = undefined
        this.resolveRuntimeDrain?.()
      }
      trustedDeliveryPreferenceProducers.delete(this)
      this.preferenceFeedbackSink = undefined
      this.acceptanceSink = undefined
      this.foregroundObserver = undefined
      this.foregroundTaskCompletionListeners.clear()
      this.workItemReplyConsumer = undefined
      this.evaluationSink = undefined
      this.workflowTraceSink = undefined
      this.ownerSelfIterationHandler = undefined
      this.automationPresentationBinding?.dispose()
      this.evolutionPresentationBinding?.dispose()
      this.cancelModelSelectionWaiters()
      this.abortUserQuestionAttempts(new Error('assistant-delivery is stopping'))
      for (const controller of this.toolApprovalControllers) {
        controller.abort(new Error('assistant-delivery is stopping'))
      }
      await leases?.finishTeardown()
      for (const unreg of deliveryDbParticipants.splice(0).reverse()) {
        try { unreg() } catch {}
      }
      await this.workerTickets?.dispose()
      this.preparedContinuityRollovers.clear()
      await this.registry.stop()
      this.restartStore?.close()
      this.deliveryStore.close()
    }, 'assistant-delivery.runtime')
  }

  issuePairing(operatorId: string, principal: ExternalPrincipalKey): { challenge: PairingChallenge; code: string } {
    this.assertActive()
    const decision = this.policy.authorize({ subject: { kind: 'external', id: `local:${operatorId}` },
      action: 'pair.issue', resource: { kind: 'message', id: 'pairing' }, context: { initiator: 'foreground' } })
    if (decision.effect !== 'allow') throw policyDenied(decision)
    return this.deliveryStore.issuePairing(principal, { ttlMs: this.config.pairingTtlMs,
      maxAttempts: this.config.pairingMaxAttempts })
  }

  confirmPairing(input: { challengeId: string; principal: ExternalPrincipalKey; code: string }) {
    this.assertActive()
    const decision = this.policy.authorize({ subject: { kind: 'external', id: externalPrincipalId(input.principal) },
      action: 'pair.confirm', resource: { kind: 'message', id: 'pairing' }, context: { initiator: 'external' } })
    if (decision.effect !== 'allow') throw policyDenied(decision)
    return this.deliveryStore.confirmPairing(input)
  }

  linkPrincipal(input: {
    operatorId: string
    owner: ExternalPrincipalKey
    linked: ExternalPrincipalKey
    expectedLinkedVersion: number
  }) {
    this.assertActive()
    const decision = this.policy.authorize({ subject: { kind: 'external', id: `local:${input.operatorId}` },
      action: 'pair.link', resource: { kind: 'message', id: 'principal-link' }, context: { initiator: 'foreground' } })
    if (decision.effect !== 'allow') throw policyDenied(decision)
    return this.deliveryStore.linkPrincipal(input)
  }

  private validateApprovalSettlement(input: ApprovalSettlementInput): {
    approval: NonNullable<OutboxRecord['intent']['approval']>
    payload: Omit<ApprovalSettlementInput, 'operationId'>
    principal: string
  } {
    const binding = this.deliveryStore.getBinding(input.bindingId)
    const current = this.deliveryStore.getPrincipal(input.principal)
    if (binding?.status !== 'active' || current?.status !== 'active' || current.role !== 'owner'
      || binding.conversation.chat !== input.callbackChatId
      || JSON.stringify(binding.principal) !== JSON.stringify(current.principal)
      || JSON.stringify(binding.principal) !== JSON.stringify(input.principal)) {
      throw new AssistantDeliveryError('missing-binding', 'approval callback principal or chat does not own the active binding')
    }
    const approval = this.deliveryStore.getApprovalIntent(input.operationId, input.bindingId)
    if (approval === undefined
      || approval.proposalId !== input.proposalId
      || approval.expectedVersion !== input.expectedVersion
      || approval.diffHash !== input.diffHash) {
      throw new AssistantDeliveryError('missing-binding', 'approval callback does not match a persisted approval operation')
    }
    return {
      approval,
      principal: externalPrincipalId(current.principal),
      payload: { callbackEventId: input.callbackEventId, callbackChatId: input.callbackChatId,
        bindingId: input.bindingId, principal: current.principal, proposalId: input.proposalId,
        expectedVersion: input.expectedVersion, diffHash: input.diffHash,
        decision: input.decision, reason: input.reason },
    }
  }

  settleApproval(input: ApprovalSettlementInput): ReturnType<AssistantPolicyService['decideProposal']> {
    this.assertActive()
    const { approval, payload, principal } = this.validateApprovalSettlement(input)
    if (Date.now() >= approval.expiresAt) {
      throw new AssistantDeliveryError('missing-binding', 'approval callback expired before settlement')
    }
    let settlement: ReturnType<DeliveryStore['beginApprovalSettlement']> | undefined
    try {
      settlement = this.deliveryStore.beginApprovalSettlement({ operationId: input.operationId, payload,
        createIfMissing: false })
    } catch (error) {
      if (!(error instanceof DeliveryStoreError) || error.code !== 'not-found') throw error
    }
    const proposal = this.policy.getProposal(input.proposalId)
    const immutableProposalMatches = (candidate: ReturnType<AssistantPolicyService['getProposal']>) =>
      candidate !== undefined
        && candidate.principal === principal
        && candidate.expiresAt === approval.expiresAt
        && candidate.diffHash === approval.diffHash
        && candidate.summary === approval.title
    const pendingDecision = proposal !== undefined
      && immutableProposalMatches(proposal)
      && proposal.status === 'pending'
      && Date.now() < proposal.expiresAt
      && proposal.version === approval.expectedVersion
    const terminalReplay = (candidate: ReturnType<AssistantPolicyService['getProposal']>) =>
      candidate !== undefined
        && immutableProposalMatches(candidate)
        && approval.expectedVersion < Number.MAX_SAFE_INTEGER
        && candidate.version === approval.expectedVersion + 1
        && candidate.status === input.decision
        && candidate.decidedBy === principal
        && candidate.decisionReason === input.reason
    const terminalDecision = terminalReplay(proposal)
    if (!pendingDecision && !terminalDecision) {
      throw new AssistantDeliveryError('missing-binding', 'approval proposal no longer matches the persisted operation')
    }
    if (settlement === undefined) {
      if (!pendingDecision) {
        throw new AssistantDeliveryError('missing-binding', 'terminal approval has no prior durable settlement')
      }
      settlement = this.deliveryStore.beginApprovalSettlement({ operationId: input.operationId, payload })
    }
    if (settlement.result !== undefined) {
      if (!terminalReplay(this.policy.getProposal(input.proposalId))) {
        throw new AssistantDeliveryError('missing-binding', 'completed approval no longer matches Policy')
      }
      return settlement.result as ReturnType<AssistantPolicyService['decideProposal']>
    }
    if (pendingDecision) {
      const authorization = this.policy.authorize({ subject: { kind: 'external', id: principal },
        action: 'approval.decide', resource: { kind: 'message', id: input.bindingId },
        context: { initiator: 'external' } }, { idempotencyKey: `approval-callback:${input.operationId}` })
      if (authorization.effect !== 'allow') throw policyDenied(authorization)
    }
    const result = this.policy.decideProposal({ proposalId: input.proposalId, principal,
      expectedVersion: input.expectedVersion, decision: input.decision, reason: input.reason })
    return this.deliveryStore.completeApprovalSettlement({ operationId: input.operationId,
      payloadHash: settlement.payloadHash, result }) as ReturnType<AssistantPolicyService['decideProposal']>
  }

  recoverApprovalSettlement(input: ApprovalSettlementInput): ReturnType<AssistantPolicyService['decideProposal']> | undefined {
    this.assertActive()
    const { approval, payload, principal } = this.validateApprovalSettlement(input)
    let settlement: ReturnType<DeliveryStore['beginApprovalSettlement']>
    try {
      settlement = this.deliveryStore.beginApprovalSettlement({ operationId: input.operationId, payload,
        createIfMissing: false })
    } catch (error) {
      if (error instanceof DeliveryStoreError && error.code === 'not-found') return undefined
      throw error
    }
    const proposal = this.policy.getProposal(input.proposalId)
    const exactTerminal = proposal !== undefined
      && proposal.principal === principal
      && proposal.expiresAt === approval.expiresAt
      && proposal.diffHash === approval.diffHash
      && proposal.summary === approval.title
      && approval.expectedVersion < Number.MAX_SAFE_INTEGER
      && proposal.version === approval.expectedVersion + 1
      && proposal.status === input.decision
      && proposal.decidedBy === principal
      && proposal.decisionReason === input.reason
    if (!exactTerminal) return undefined
    if (settlement.result !== undefined) {
      return settlement.result as ReturnType<AssistantPolicyService['decideProposal']>
    }
    const result = this.policy.decideProposal({ proposalId: input.proposalId, principal,
      expectedVersion: input.expectedVersion, decision: input.decision, reason: input.reason })
    return this.deliveryStore.completeApprovalSettlement({ operationId: input.operationId,
      payloadHash: settlement.payloadHash, result }) as ReturnType<AssistantPolicyService['decideProposal']>
  }

  settleModelSelection(input: ModelSelectionSettlementInput): ModelSelectionResult {
    this.assertActive()
    const target: ModelPickerTarget = input.target ?? 'front'
    const binding = this.deliveryStore.getBinding(input.bindingId)
    const current = this.deliveryStore.getPrincipal(input.principal)
    if (binding?.status !== 'active' || current?.status !== 'active'
      || binding.conversation.chat !== input.callbackChatId
      || JSON.stringify(binding.principal) !== JSON.stringify(current.principal)) {
      throw new AssistantDeliveryError('missing-binding', 'model callback principal or chat does not own the active binding')
    }
    const record = this.deliveryStore.getModelPickerRecord(input.operationId, input.bindingId)
    const expected: ModelPickerState = {
      revision: input.expectedRevision,
      provider: input.modelProvider,
      model: input.model,
      ...(input.reasoningEffort === undefined ? {} : { reasoningEffort: input.reasoningEffort }),
    }
    if (record === undefined || !['accepted', 'delivered', 'read'].includes(record.status)
      || record.providerMessageId !== input.cardMessageId) {
      throw new AssistantDeliveryError('missing-binding', 'model picker confirmation is unavailable or invalid')
    }
    const picker = record.intent.modelPicker
    if (picker === undefined || !pickerIncludesRoute(picker, expected)) {
      throw new AssistantDeliveryError('missing-binding', 'model picker confirmation is unavailable or invalid')
    }
    const authorization = this.policy.authorize({ subject: { kind: 'external', id: externalPrincipalId(current.principal) },
      action: 'ingest', resource: { kind: 'message', id: `model-selection:${binding.id}` },
      context: { initiator: 'external' } },
    { idempotencyKey: target === 'worker'
      ? `model-selection:${input.operationId}:worker:${input.callbackEventId}`
      : `model-selection:${input.operationId}:${input.callbackEventId}` })
    if (authorization.effect !== 'allow') throw policyDenied(authorization)
    const payload: ModelSelectionPayload = {
      ...(input.target === undefined ? {} : { target: input.target }),
      callbackEventId: input.callbackEventId,
      callbackChatId: input.callbackChatId,
      cardMessageId: input.cardMessageId,
      bindingId: input.bindingId,
      principal: current.principal,
      provider: input.provider,
      modelProvider: input.modelProvider,
      model: input.model,
      reasoningEffort: input.reasoningEffort ?? null,
      expectedRevision: input.expectedRevision,
    }
    const settlement = this.deliveryStore.beginModelSelectionSettlement({
      operationId: input.operationId,
      ...(input.target === undefined ? {} : { target: input.target }),
      bindingId: input.bindingId,
      expected,
      payload,
      createIfMissing: Date.now() < picker.expiresAt,
    })
    if (settlement.result !== undefined) return settlement.result as ModelSelectionResult
    void this.drainModelSelectionSettlements().catch(() => {})
    return { status: 'pending' }
  }

  async awaitModelSelection(
    input: ModelSelectionSettlementInput,
    signal: AbortSignal,
  ): Promise<ModelSelectionTerminalResult | undefined> {
    this.assertActive()
    const target: ModelPickerTarget = input.target ?? 'front'
    const waiterKey = modelPickerSlotOperationId(input.operationId, target)
    const expected: ModelPickerState = {
      revision: input.expectedRevision,
      provider: input.modelProvider,
      model: input.model,
      ...(input.reasoningEffort === undefined ? {} : { reasoningEffort: input.reasoningEffort }),
    }
    const payload: ModelSelectionPayload = {
      ...(input.target === undefined ? {} : { target: input.target }),
      callbackEventId: input.callbackEventId,
      callbackChatId: input.callbackChatId,
      cardMessageId: input.cardMessageId,
      bindingId: input.bindingId,
      principal: input.principal,
      provider: input.provider,
      modelProvider: input.modelProvider,
      model: input.model,
      reasoningEffort: input.reasoningEffort ?? null,
      expectedRevision: input.expectedRevision,
    }
    const read = () => this.deliveryStore.getModelSelectionSettlement({
      operationId: input.operationId,
      ...(input.target === undefined ? {} : { target: input.target }),
      bindingId: input.bindingId,
      expected,
      payload,
    })
    const current = read()
    if (current?.result !== undefined) return current.result as ModelSelectionTerminalResult
    if (current === undefined) {
      throw new AssistantDeliveryError('missing-binding', 'model selection settlement does not exist')
    }
    if (signal.aborted) return undefined
    return await new Promise<ModelSelectionTerminalResult | undefined>((resolve, reject) => {
      let settled = false
      const finish = (result: ModelSelectionTerminalResult | undefined) => {
        if (settled) return
        settled = true
        if (waiter.pollTimer !== undefined) clearTimeout(waiter.pollTimer)
        if (waiter.deadlineTimer !== undefined) clearTimeout(waiter.deadlineTimer)
        signal.removeEventListener('abort', waiter.abort)
        const waiters = this.modelSelectionWaiters.get(waiterKey)
        waiters?.delete(waiter)
        if (waiters?.size === 0) this.modelSelectionWaiters.delete(waiterKey)
        resolve(result)
      }
      const waiter: ModelSelectionWaiter = { abort: () => finish(undefined), resolve: finish }
      const fail = (error: unknown) => {
        if (settled) return
        settled = true
        if (waiter.pollTimer !== undefined) clearTimeout(waiter.pollTimer)
        if (waiter.deadlineTimer !== undefined) clearTimeout(waiter.deadlineTimer)
        signal.removeEventListener('abort', waiter.abort)
        const currentWaiters = this.modelSelectionWaiters.get(waiterKey)
        currentWaiters?.delete(waiter)
        if (currentWaiters?.size === 0) this.modelSelectionWaiters.delete(waiterKey)
        reject(error)
      }
      const poll = () => {
        if (settled) return
        if (signal.aborted || !this.active) {
          finish(undefined)
          return
        }
        try {
          const latest = read()
          if (latest?.result !== undefined) {
            finish(latest.result as ModelSelectionTerminalResult)
            return
          }
          waiter.pollTimer = setTimeout(poll, MODEL_SELECTION_WAIT_POLL_MS)
          waiter.pollTimer.unref?.()
        } catch (error) {
          fail(error)
        }
      }
      const waiters = this.modelSelectionWaiters.get(waiterKey) ?? new Set<ModelSelectionWaiter>()
      waiters.add(waiter)
      this.modelSelectionWaiters.set(waiterKey, waiters)
      signal.addEventListener('abort', waiter.abort, { once: true })
      waiter.deadlineTimer = setTimeout(() => finish(undefined), MODEL_SELECTION_WAIT_TIMEOUT_MS)
      waiter.deadlineTimer.unref?.()
      try {
        const raced = read()
        if (raced?.result !== undefined) finish(raced.result as ModelSelectionTerminalResult)
        else if (signal.aborted || !this.active) finish(undefined)
        else {
          waiter.pollTimer = setTimeout(poll, MODEL_SELECTION_WAIT_POLL_MS)
          waiter.pollTimer.unref?.()
        }
      } catch (error) {
        fail(error)
      }
    })
  }

  advanceModelPickerForCallback(input: {
    operationId: string
    target?: ModelPickerTarget
    callbackChatId: string
    cardMessageId: string
    bindingId: string
    principal: ExternalPrincipalKey
    expected: ModelPickerState
    next: ModelRouteRef
  }): { applied: boolean; state: ModelPickerState } {
    this.assertActive()
    const binding = this.deliveryStore.getBinding(input.bindingId)
    const current = this.deliveryStore.getPrincipal(input.principal)
    if (binding?.status !== 'active' || current?.status !== 'active'
      || binding.conversation.chat !== input.callbackChatId
      || JSON.stringify(binding.principal) !== JSON.stringify(current.principal)) {
      throw new AssistantDeliveryError('missing-binding', 'model callback principal or chat does not own the active binding')
    }
    const record = this.deliveryStore.getModelPickerRecord(input.operationId, input.bindingId)
    if (record === undefined || !['accepted', 'delivered', 'read'].includes(record.status)
      || record.providerMessageId !== input.cardMessageId) {
      throw new AssistantDeliveryError('missing-binding', 'model picker catalog or route is unavailable')
    }
    const picker = record.intent.modelPicker
    if (picker === undefined || Date.now() >= picker.expiresAt
      || !pickerIncludesRoute(picker, input.expected) || !pickerIncludesRoute(picker, input.next)) {
      throw new AssistantDeliveryError('missing-binding', 'model picker catalog or route is unavailable')
    }
    return this.deliveryStore.advanceModelPicker({
      operationId: input.operationId,
      ...(input.target === undefined ? {} : { target: input.target }),
      bindingId: input.bindingId,
      expected: input.expected,
      next: input.next,
    })
  }

  getModelPickerForCallback(input: {
    operationId: string
    callbackChatId: string
    cardMessageId: string
    bindingId: string
    principal: ExternalPrincipalKey
  }): ModelPickerIntent | undefined {
    this.assertActive()
    const binding = this.deliveryStore.getBinding(input.bindingId)
    const current = this.deliveryStore.getPrincipal(input.principal)
    if (binding?.status !== 'active' || current?.status !== 'active'
      || binding.conversation.chat !== input.callbackChatId
      || JSON.stringify(binding.principal) !== JSON.stringify(current.principal)) {
      throw new AssistantDeliveryError('missing-binding', 'model callback principal or chat does not own the active binding')
    }
    const record = this.deliveryStore.getModelPickerRecord(input.operationId, input.bindingId)
    if (record === undefined || !['accepted', 'delivered', 'read'].includes(record.status)
      || record.providerMessageId !== input.cardMessageId) return undefined
    const picker = record.intent.modelPicker
    return picker === undefined || Date.now() >= picker.expiresAt ? undefined : picker
  }

  getModelPickerSlotsForCallback(input: {
    operationId: string
    callbackChatId: string
    cardMessageId: string
    bindingId: string
    principal: ExternalPrincipalKey
  }): ModelPickerSlotsSnapshot | undefined {
    this.assertActive()
    const binding = this.deliveryStore.getBinding(input.bindingId)
    const current = this.deliveryStore.getPrincipal(input.principal)
    if (binding?.status !== 'active' || current?.status !== 'active'
      || binding.conversation.chat !== input.callbackChatId
      || JSON.stringify(binding.principal) !== JSON.stringify(current.principal)) {
      throw new AssistantDeliveryError('missing-binding', 'model callback principal or chat does not own the active binding')
    }
    const record = this.deliveryStore.getModelPickerRecord(input.operationId, input.bindingId)
    if (record === undefined || !['accepted', 'delivered', 'read'].includes(record.status)
      || record.providerMessageId !== input.cardMessageId
      || record.intent.modelPicker === undefined) return undefined
    const readSlot = (target: ModelPickerTarget) => {
      const draft = this.deliveryStore.getModelPickerState(input.operationId, input.bindingId, target)
      const settlement = this.deliveryStore.getModelPickerSettlementStatus(input.operationId, input.bindingId, target)
      return {
        ...(draft === undefined ? {} : { draft }),
        ...(settlement === undefined ? {} : { settlement }),
      }
    }
    return { front: readSlot('front'), worker: readSlot('worker') }
  }

  private configOperationId(conversation: Readonly<ConversationRef>, eventId: string): string {
    return `cfg:${createHash('sha256').update(JSON.stringify([conversation, eventId])).digest('hex').slice(0, 24)}`
  }

  private async readExplainReceiptForCallback(
    binding: Readonly<ConversationBinding>,
    operationId: string,
  ): Promise<import('./types.js').DeliveryLearningControlReceipt | undefined> {
    const sink = this.preferenceFeedbackSink
    if (sink === undefined
      || sink.registration.generation !== this.preferenceProducerGeneration
      || !registrationOwnedByPreference(sink.registration)
      || typeof sink.registration.control !== 'function') {
      return undefined
    }
    const principalLineage = this.ownerLineageForBinding(binding)
    const admissionCursor = this.deliveryStore.latestAdmissionCursor()
    if (principalLineage === undefined || admissionCursor === undefined) return undefined
    const request: Readonly<import('./types.js').DeliveryLearningControlRequest> = Object.freeze({
      scope: Object.freeze({ workspace: binding.workspace, preset: binding.agentPreset }),
      principalId: externalPrincipalId(binding.principal),
      principalLineage,
      admissionCursor,
      action: 'explain',
      occurredAt: Date.now(),
      idempotencyKey: `config-explain:${createHash('sha256').update(JSON.stringify([
        binding.id, binding.version, operationId, admissionCursor.epoch, admissionCursor.sequence,
      ])).digest('hex')}`,
    })
    try {
      await this.drainPreferenceProjections()
      if (this.deliveryStore.hasBlockingPreferenceProjectionBefore(request)) return undefined
      const receipt = await sink.registration.control(request)
      validateLearningControlReceipt(receipt, request)
      return receipt
    } catch {
      return undefined
    }
  }

  private async buildConfigPickerSnapshotForBinding(input: {
    readonly binding: Readonly<ConversationBinding>
    readonly operationId: string
    readonly issuedAt: number
    readonly expiresAt: number
    readonly activeCategory: ConfigCategoryId
    readonly activeProviderId?: string
    readonly learningExplainReceipt?: import('./types.js').DeliveryLearningControlReceipt
    readonly categoryNotices?: Partial<Record<ConfigCategoryId, string>>
  }): Promise<ConfigPickerIntent> {
    const ctxAny = this.context as { get?: (key: string) => unknown }
    const principalLineage = this.ownerLineageForBinding(input.binding)
    const settingsSvc = ctxAny.get?.('settings') as SettingsFormsLike | undefined
    const credentialsSvc = ctxAny.get?.('credentials') as CredentialsLike | undefined
    const defaultModelSvc = ctxAny.get?.('agentDefaultModel') as AgentDefaultModelLike | undefined
    const llmSvc = ctxAny.get?.('llm') as LlmRuntime | undefined
    const prefSvc = ctxAny.get?.('assistantPreferenceLearning') as PreferenceLearningLike | undefined
    return await buildConfigPickerSnapshot({
      operationId: input.operationId,
      issuedAt: input.issuedAt,
      expiresAt: input.expiresAt,
      bindingVersion: input.binding.version,
      sessionId: input.binding.sessionId,
      conversationKind: input.binding.conversation.kind,
      activeCategory: input.activeCategory,
      ...(input.activeProviderId === undefined ? {} : { activeProviderId: input.activeProviderId }),
      workspace: input.binding.workspace,
      preset: input.binding.agentPreset,
      principalId: externalPrincipalId(input.binding.principal),
      ...(principalLineage === undefined ? {} : { principalLineage }),
      ...(settingsSvc === undefined ? {} : { settings: settingsSvc }),
      ...(credentialsSvc === undefined ? {} : { credentials: credentialsSvc }),
      ...(defaultModelSvc === undefined ? {} : { agentDefaultModel: defaultModelSvc }),
      ...(llmSvc === undefined ? {} : { llm: llmSvc }),
      ...(prefSvc === undefined ? {} : { preferenceLearning: prefSvc }),
      ...(input.learningExplainReceipt === undefined ? {} : { learningExplainReceipt: input.learningExplainReceipt }),
      ...(input.categoryNotices === undefined ? {} : { categoryNotices: input.categoryNotices }),
    })
  }

  private async buildConfigPickerForCommand(
    binding: Readonly<ConversationBinding>,
    envelope: Readonly<InboundEnvelope>,
    activeCategory: ConfigCommandCategory,
  ): Promise<ConfigPickerIntent> {
    const issuedAt = Date.now()
    const explainResult = await this.dispatchLearningCommand(binding, envelope, 'explain')
    const learningExplainReceipt = typeof explainResult === 'object' ? explainResult : undefined
    return await this.buildConfigPickerSnapshotForBinding({
      binding,
      operationId: this.configOperationId(binding.conversation, envelope.eventId),
      issuedAt,
      expiresAt: issuedAt + this.config.configPickerTtlMs,
      activeCategory,
      ...(learningExplainReceipt === undefined ? {} : { learningExplainReceipt }),
    })
  }

  private async applyConversationPreferenceMutation(
    binding: Readonly<ConversationBinding>,
    envelope: Readonly<InboundEnvelope>,
    pairs: Readonly<Record<string, string>>,
  ): Promise<{ ok: boolean; message: string; explainReceipt?: import('./types.js').DeliveryLearningControlReceipt }> {
    const parsed = parseT1ConversationSelections(pairs)
    if (!parsed.ok) {
      return { ok: false, message: parsed.message }
    }
    const selections: FeedbackSignalSelection[] = parsed.selections.map(sel => ({
      preferenceKey: sel.preferenceKey,
      candidateValue: sel.candidateValue,
      interpretationTrust: 'explicit-selection',
    } as FeedbackSignalSelection))
    const attestation = this.authorizeOwnerPreferenceFeedback(binding, envelope, selections)
    if (attestation === undefined) {
      return { ok: false, message: '偏好修改授权未通过（owner 或策略限制）' }
    }
    const events = selections.map(selection => feedbackSignalInput(binding, envelope, selection, attestation))
    const dispatchResult = await this.dispatchPreferenceFeedback(Object.freeze(events))
    if (dispatchResult === 'unavailable') {
      return { ok: false, message: '偏好学习服务（preference-learning）尚未挂载，本次偏好未写入' }
    }
    if (dispatchResult === 'unknown') {
      return { ok: false, message: '偏好写入状态未确认，请稍后重试' }
    }
    const explainResult = await this.dispatchLearningCommand(binding, envelope, 'explain')
    if (typeof explainResult === 'object') {
      if (explainResult.outcome === 'stale') {
        return {
          ok: false,
          explainReceipt: explainResult,
          message: '检测到更新的偏好控制操作，本次偏好状态未覆盖',
        }
      }
      if (!explainResult.state.administrativelyEnabled) {
        return {
          ok: false,
          explainReceipt: explainResult,
          message: '偏好学习服务当前已禁用（enabled=false），已记录但暂不会激活生效',
        }
      }
      if (explainResult.state.collectionMode === 'paused') {
        return {
          ok: true,
          explainReceipt: explainResult,
          message: '偏好学习当前处于暂停状态（/learning resume 可恢复）；选择已记录，恢复后激活',
        }
      }
      const activePairs = new Set(
        (explainResult.explanation ?? [])
          .filter(item => item.state === 'active')
          .map(item => `${item.key}\0${item.value}`),
      )
      const allActive = selections.every(sel => activePairs.has(`${sel.preferenceKey}\0${sel.candidateValue}`))
      if (allActive) {
        return {
          ok: true,
          explainReceipt: explainResult,
          message: `对话偏好已更新并立即激活（${selections.map(s => `${s.preferenceKey}=${s.candidateValue}`).join('，')}）`,
        }
      }
      return {
        ok: true,
        explainReceipt: explainResult,
        message: '已记录偏好选择；当前未立即激活（可能受 autonomousT1Enabled=false 或激活上限限制）',
      }
    }
    return { ok: true, message: '已提交对话偏好选择' }
  }

  async settleConfigAction(input: ConfigPickerActionInput): Promise<ConfigPickerActionResult> {
    this.assertActive()
    if (!/^[A-Za-z0-9][A-Za-z0-9._@:-]{0,255}$/u.test(input.operationId)
      || !/^[A-Za-z0-9][A-Za-z0-9._@:-]{0,255}$/u.test(input.callbackEventId)
      || !/^[A-Za-z0-9][A-Za-z0-9._@/-]{0,511}$/u.test(input.cardMessageId)
      || !/^[A-Za-z0-9][A-Za-z0-9._@:-]{0,255}$/u.test(input.bindingId)
      || !/^[a-f0-9]{64}$/u.test(input.expectedStateHash)
      || !Number.isSafeInteger(input.bindingVersion) || input.bindingVersion < 1
      || !Number.isSafeInteger(input.issuedAt) || input.issuedAt < 1
      || !Number.isSafeInteger(input.expiresAt) || input.expiresAt <= input.issuedAt) {
      throw new AssistantDeliveryError('missing-binding', 'config picker callback shape is invalid')
    }

    const binding = this.deliveryStore.getBinding(input.bindingId)
    const active = binding === undefined ? undefined : this.deliveryStore.getActiveBinding(binding.conversation)
    const principal = this.deliveryStore.getPrincipal(input.principal)
    if (binding?.status !== 'active' || active?.id !== binding.id
      || principal?.status !== 'active' || principal.role !== 'owner'
      || !this.ownsSession(binding.sessionId)
      || binding.version !== input.bindingVersion
      || binding.sessionId !== input.sessionId
      || binding.conversation.kind !== input.conversationKind
      || binding.conversation.chat !== input.callbackChatId
      || externalPrincipalId(binding.principal) !== externalPrincipalId(input.principal)) {
      throw new AssistantDeliveryError('missing-binding', 'config picker callback principal or chat does not own the active binding')
    }

    const record = this.deliveryStore.getConfigPickerRecord(input.operationId, input.bindingId)
    const picker = record?.intent.configPicker
    if (record === undefined || picker === undefined
      || !['accepted', 'delivered', 'read'].includes(record.status)
      || record.providerMessageId !== input.cardMessageId
      || picker.operationId !== input.operationId
      || picker.issuedAt !== input.issuedAt
      || picker.expiresAt !== input.expiresAt
      || Date.now() >= picker.expiresAt) {
      throw new AssistantDeliveryError('missing-binding', 'config picker card is expired or unavailable')
    }

    const accessDecision = this.policy.evaluate({
      subject: { kind: 'external', id: externalPrincipalId(principal.principal) },
      action: 'ingest',
      resource: { kind: 'message', id: `config:${binding.id}` },
      context: { initiator: 'external' },
    })
    if (accessDecision.effect !== 'allow') {
      throw policyDenied(accessDecision)
    }

    if ((input.category === 'providers' || input.action === 'switch_provider' || input.ephemeralSecret !== undefined)
      && binding.conversation.kind !== 'dm') {
      return {
        ok: false,
        toastType: 'warning',
        toastMessage: '安全限制：模型 Provider 与 API Key 配置仅限在机器人私聊（DM）中操作',
      }
    }

    if (input.action === 'close') {
      return {
        ok: true,
        toastType: 'info',
        toastMessage: '配置面板已关闭',
        closed: true,
      }
    }

    if (input.action === 'switch_category' || input.action === 'switch_provider') {
      const explainReceipt = await this.readExplainReceiptForCallback(binding, input.operationId)
      const nextSnapshot = await this.buildConfigPickerSnapshotForBinding({
        binding,
        operationId: picker.operationId,
        issuedAt: picker.issuedAt,
        expiresAt: picker.expiresAt,
        activeCategory: input.category,
        ...(input.providerId === undefined ? {} : { activeProviderId: input.providerId }),
        ...(explainReceipt === undefined ? {} : { learningExplainReceipt: explainReceipt }),
      })
      return {
        ok: true,
        toastType: 'info',
        toastMessage: `已切换至「${nextSnapshot.categories.find(c => c.id === input.category)?.label ?? input.category}」`,
        configPicker: nextSnapshot,
      }
    }

    const currentExplain = input.category === 'conversation'
      ? await this.readExplainReceiptForCallback(binding, input.operationId)
      : undefined
    const currentSnapshot = await this.buildConfigPickerSnapshotForBinding({
      binding,
      operationId: picker.operationId,
      issuedAt: picker.issuedAt,
      expiresAt: picker.expiresAt,
      activeCategory: input.category,
      ...(input.providerId === undefined ? {} : { activeProviderId: input.providerId }),
      ...(currentExplain === undefined ? {} : { learningExplainReceipt: currentExplain }),
    })

    if (currentSnapshot.stateHash !== input.expectedStateHash) {
      return {
        ok: false,
        toastType: 'warning',
        toastMessage: '配置状态已变化，已为您刷新最新视图，请核对后再提交',
        configPicker: currentSnapshot,
        notice: '检测到配置在卡片打开期间已更新，已刷新最新值；本次未写入。',
      }
    }

    const mutateDecision = this.policy.authorize({
      subject: { kind: 'external', id: externalPrincipalId(principal.principal) },
      action: 'ingest',
      resource: { kind: 'message', id: `config-mutate:${binding.id}:${input.category}` },
      context: { initiator: 'external' },
    }, { idempotencyKey: `config-mutate:${input.operationId}:${input.callbackEventId}` })
    if (mutateDecision.effect !== 'allow') {
      throw policyDenied(mutateDecision)
    }

    if (input.category === 'conversation') {
      const safeValues = input.formValues ?? {}
      const textParts = Object.entries(safeValues).map(([k, v]) => `${k}=${v}`)
      const syntheticCommandText = `/config conversation set ${textParts.join(' ')}`.trim()
      return await this.runConversationTransition(binding.conversation, async () => {
        const envelope: InboundEnvelope = {
          channel: binding.conversation.channel,
          account: binding.conversation.account,
          eventId: input.callbackEventId,
          occurredAt: Date.now(),
          principal: { ...principal.principal },
          conversation: { ...binding.conversation },
          kind: 'command',
          text: syntheticCommandText,
          metadata: {
            'config-picker-operation': picker.operationId,
          },
        }
        const claimed = this.deliveryStore.claimConfigCallbackInbox({
          envelope,
          bindingId: binding.id,
          ownerId: this.ownerId,
          leaseMs: this.config.leaseMs,
        })
        if (claimed.duplicate) {
          const explainReceipt = await this.readExplainReceiptForCallback(binding, input.operationId)
          const refreshed = await this.buildConfigPickerSnapshotForBinding({
            binding,
            operationId: picker.operationId,
            issuedAt: picker.issuedAt,
            expiresAt: picker.expiresAt,
            activeCategory: 'conversation',
            ...(explainReceipt === undefined ? {} : { learningExplainReceipt: explainReceipt }),
          })
          return {
            ok: true,
            toastType: 'info',
            toastMessage: '该偏好提交已处理',
            configPicker: refreshed,
          }
        }
        let outcome: { ok: boolean; message: string; explainReceipt?: import('./types.js').DeliveryLearningControlReceipt }
        try {
          const t1Values: Record<string, string> = {}
          let showProcessLogsVal: string | undefined
          let unknownKey: string | undefined
          for (const [key, val] of Object.entries(safeValues)) {
            if (Object.hasOwn(T1_TEXT_KEY_ALIASES, key)) {
              t1Values[key] = val
            } else if (key === OWNER_CONSOLE_PROCESS_LOGS_KEY) {
              showProcessLogsVal = val
            } else {
              unknownKey = key
              break
            }
          }
          if (unknownKey !== undefined) {
            outcome = { ok: false, message: `不支持的对话偏好字段：${unknownKey}` }
          } else {
            const ctxAny = this.context as { get?: (key: string) => unknown }
            const settingsSvc = ctxAny.get?.('settings') as SettingsFormsLike | undefined
            const currentShowProcessLogs = readOwnerConsoleShowProcessLogs(settingsSvc)
            const hasT1Edits = Object.keys(t1Values).length > 0
            const normalizedShowVal = showProcessLogsVal?.trim().toLowerCase()
            const showUnchanged = currentShowProcessLogs !== undefined
              && (normalizedShowVal === String(currentShowProcessLogs)
                || (currentShowProcessLogs && (normalizedShowVal === '1' || normalizedShowVal === 'on' || normalizedShowVal === 'yes'))
                || (!currentShowProcessLogs && (normalizedShowVal === '0' || normalizedShowVal === 'off' || normalizedShowVal === 'no')))
            const shouldMutateShow = showProcessLogsVal !== undefined && (!hasT1Edits || !showUnchanged)
            if (!hasT1Edits && !shouldMutateShow) {
              outcome = { ok: false, message: '未检测到可修改的对话偏好字段' }
            } else {
              const convCat = currentSnapshot.categories.find(cat => cat.id === 'conversation')
              const expectedRevisions = convCat?.namespace !== undefined && convCat?.revision !== undefined
                ? { [convCat.namespace]: convCat.revision }
                : undefined
              let preValidationError: string | undefined
              if (hasT1Edits) {
                const t1Validation = parseT1ConversationSelections(t1Values)
                if (!t1Validation.ok) preValidationError = t1Validation.message
              }
              if (preValidationError === undefined && shouldMutateShow && showProcessLogsVal !== undefined) {
                const showValidation = validateOwnerConsoleConversationMutation({
                  values: { [OWNER_CONSOLE_PROCESS_LOGS_KEY]: showProcessLogsVal },
                  ...(expectedRevisions === undefined ? {} : { expectedRevisions }),
                  ...(settingsSvc === undefined ? {} : { settings: settingsSvc }),
                })
                if (!showValidation.ok) preValidationError = showValidation.message
              }
              if (preValidationError !== undefined) {
                outcome = { ok: false, message: preValidationError }
              } else {
                const messages: string[] = []
                let allOk = true
                let explainReceipt: import('./types.js').DeliveryLearningControlReceipt | undefined
                if (hasT1Edits) {
                  const t1Res = await this.applyConversationPreferenceMutation(binding, envelope, t1Values)
                  allOk = allOk && t1Res.ok
                  messages.push(t1Res.message)
                  explainReceipt = t1Res.explainReceipt
                }
                if (allOk && shouldMutateShow && showProcessLogsVal !== undefined) {
                  const showRes = await applyOwnerConsoleConversationMutation({
                    values: { [OWNER_CONSOLE_PROCESS_LOGS_KEY]: showProcessLogsVal },
                    ...(expectedRevisions === undefined ? {} : { expectedRevisions }),
                    ...(settingsSvc === undefined ? {} : { settings: settingsSvc }),
                  })
                  allOk = allOk && showRes.ok
                  messages.push(showRes.message)
                }
                outcome = {
                  ok: allOk,
                  message: messages.join('；'),
                  ...(explainReceipt === undefined ? {} : { explainReceipt }),
                }
              }
            }
          }
          this.deliveryStore.finishInbox({
            inboxId: claimed.record.id,
            ownerId: this.ownerId,
            fencingToken: claimed.fencingToken,
            outcome: 'processed',
          })
        } catch (error) {
          try {
            this.deliveryStore.finishInbox({
              inboxId: claimed.record.id,
              ownerId: this.ownerId,
              fencingToken: claimed.fencingToken,
              outcome: 'dead_letter',
              failureCode: 'config-callback-failed',
            })
          } catch {}
          throw error
        }
        const refreshed = await this.buildConfigPickerSnapshotForBinding({
          binding,
          operationId: picker.operationId,
          issuedAt: picker.issuedAt,
          expiresAt: picker.expiresAt,
          activeCategory: 'conversation',
          ...(outcome.explainReceipt === undefined ? {} : { learningExplainReceipt: outcome.explainReceipt }),
          categoryNotices: { conversation: outcome.message },
        })
        return {
          ok: outcome.ok,
          toastType: outcome.ok ? 'success' : 'warning',
          toastMessage: outcome.message,
          configPicker: refreshed,
          notice: outcome.message,
        }
      })
    }

    const ctxAny = this.context as { get?: (key: string) => unknown }
    const settingsSvc = ctxAny.get?.('settings') as SettingsFormsLike | undefined
    const credentialsSvc = ctxAny.get?.('credentials') as CredentialsLike | undefined
    const defaultModelSvc = ctxAny.get?.('agentDefaultModel') as AgentDefaultModelLike | undefined
    const outcome = await applyNonPreferenceConfigMutation({
      category: input.category,
      conversationKind: binding.conversation.kind,
      values: input.formValues ?? {},
      ...(input.ephemeralSecret === undefined ? {} : { ephemeralSecret: input.ephemeralSecret }),
      ...(input.providerId === undefined ? {} : { targetProviderId: input.providerId }),
      ...(settingsSvc === undefined ? {} : { settings: settingsSvc }),
      ...(credentialsSvc === undefined ? {} : { credentials: credentialsSvc }),
      ...(defaultModelSvc === undefined ? {} : { agentDefaultModel: defaultModelSvc }),
    })
    const safeMessage = redactConfigSecret(outcome.message, input.ephemeralSecret)
    const nextProviderId = outcome.activeProviderId ?? input.providerId
    const refreshed = await this.buildConfigPickerSnapshotForBinding({
      binding,
      operationId: picker.operationId,
      issuedAt: picker.issuedAt,
      expiresAt: picker.expiresAt,
      activeCategory: input.category,
      ...(nextProviderId === undefined ? {} : { activeProviderId: nextProviderId }),
      categoryNotices: { [input.category]: safeMessage },
    })
    return {
      ok: outcome.ok,
      toastType: outcome.ok ? 'success' : 'warning',
      toastMessage: safeMessage,
      configPicker: refreshed,
      notice: safeMessage,
    }
  }

  async settlePermissionSelection(input: {
    operationId: string
    callbackEventId: string
    callbackChatId: string
    cardMessageId: string
    bindingId: string
    bindingVersion: number
    sessionId: string
    principal: ExternalPrincipalKey
    issuedAt: number
    expiresAt: number
    expectedStateHash: string
    emergencyStopVersion: number
    targetLevel: 'ask' | 'auto' | 'full'
  }): Promise<{ duplicate: boolean; inboxId: string; status: InboxRecord['status'] }> {
    this.assertActive()
    if (!/^[A-Za-z0-9][A-Za-z0-9._@:-]{0,255}$/u.test(input.callbackEventId)
      || !/^[A-Za-z0-9][A-Za-z0-9._@/-]{0,511}$/u.test(input.cardMessageId)
      || !/^[a-f0-9]{64}$/u.test(input.expectedStateHash)
      || !Number.isSafeInteger(input.bindingVersion) || input.bindingVersion < 1
      || !Number.isSafeInteger(input.emergencyStopVersion) || input.emergencyStopVersion < 0
      || !Number.isSafeInteger(input.issuedAt) || input.issuedAt < 1
      || !Number.isSafeInteger(input.expiresAt) || input.expiresAt <= input.issuedAt
      || (input.targetLevel !== 'ask' && input.targetLevel !== 'auto' && input.targetLevel !== 'full')) {
      throw new AssistantDeliveryError('missing-binding', 'permission picker callback shape is invalid')
    }
    const resolveController = () => {
      const emergencyStop = this.policy.getEmergencyStop()
      const binding = this.deliveryStore.getBinding(input.bindingId)
      const principal = this.deliveryStore.getPrincipal(input.principal)
      const active = binding === undefined ? undefined : this.deliveryStore.getActiveBinding(binding.conversation)
      if (binding?.status !== 'active' || active?.id !== binding.id
        || principal?.status !== 'active' || principal.role !== 'owner') return undefined
      const record = this.deliveryStore.getPermissionPickerRecord(input.operationId, input.bindingId)
      const picker = record?.intent.permissionPicker
      if (record === undefined || picker === undefined
        || binding.version !== input.bindingVersion || picker.bindingVersion !== input.bindingVersion
        || binding.sessionId !== input.sessionId || picker.sessionId !== input.sessionId
        || binding.conversation.kind !== 'dm' || binding.conversation.chat !== input.callbackChatId
        || externalPrincipalId(binding.principal) !== externalPrincipalId(input.principal)
        || externalPrincipalId(record.intent.target.principal) !== externalPrincipalId(input.principal)
        || JSON.stringify(record.intent.target.conversation) !== JSON.stringify(binding.conversation)
        || picker.operationId !== input.operationId
        || picker.issuedAt !== input.issuedAt || picker.expiresAt !== input.expiresAt
        || picker.expectedStateHash !== input.expectedStateHash
        || picker.emergencyStopVersion !== input.emergencyStopVersion
        || emergencyStop.enabled || emergencyStop.version !== picker.emergencyStopVersion
        || Date.now() >= picker.expiresAt
        || !['accepted', 'delivered', 'read'].includes(record.status)
        || record.providerMessageId !== input.cardMessageId) return undefined
      return { binding, picker, principal }
    }
    const controller = resolveController()
    if (controller === undefined) {
      throw new AssistantDeliveryError('missing-binding', 'permission picker no longer owns the active session')
    }
    const { binding, picker, principal } = controller
    const command = input.targetLevel === 'full'
      ? '/permission full confirm'
      : `/permission ${input.targetLevel}`
    const envelope: InboundEnvelope = {
      channel: binding.conversation.channel,
      account: binding.conversation.account,
      eventId: input.cardMessageId,
      occurredAt: picker.issuedAt,
      principal: { ...principal.principal },
      conversation: { ...binding.conversation },
      kind: 'command',
      text: command,
      metadata: {
        'permission-picker-operation': picker.operationId,
        'permission-picker-state': picker.expectedStateHash,
        'permission-picker-expires-at': String(picker.expiresAt),
        'permission-picker-emergency-version': String(picker.emergencyStopVersion),
        'permission-picker-callback': input.callbackEventId,
      },
    }
    if (!this.isPermissionController(binding, envelope)) {
      throw new AssistantDeliveryError('missing-binding', 'permission picker owner authorization was revoked')
    }
    const accepted = this.deliveryStore.acceptInbound(envelope)
    let inbox = accepted.record
    if (inbox.status === 'dead_letter') {
      throw new AssistantDeliveryError('runtime-conflict', 'permission picker selection previously failed')
    }
    if (!['received', 'authorized'].includes(inbox.status)) {
      return { duplicate: accepted.duplicate, inboxId: inbox.id, status: inbox.status }
    }
    return await this.runConversationTransition(binding.conversation, async () => {
      await this.recoverPendingInbound(envelope, inbox.id)
      inbox = this.deliveryStore.getInbox(inbox.id)!
      if (inbox.status === 'dead_letter') {
        throw new AssistantDeliveryError('runtime-conflict', 'permission picker selection previously failed')
      }
      if (!['received', 'authorized'].includes(inbox.status)) {
        return { duplicate: accepted.duplicate, inboxId: inbox.id, status: inbox.status }
      }
      const current = resolveController()
      if (current === undefined || !this.isPermissionController(current.binding, envelope)) {
        inbox = this.deliveryStore.deadLetterInbox(inbox.id, 'permission-session-superseded')
        throw new AssistantDeliveryError('missing-binding', 'permission picker no longer owns the active session')
      }
      if (!this.authorizePermissionReply(current.binding, envelope)) {
        inbox = this.deliveryStore.deadLetterInbox(inbox.id, 'permission-reply-authorization-denied')
        throw new AssistantDeliveryError('policy-denied', 'permission picker terminal reply authorization was denied')
      }
      const decision = this.policy.authorize({
        subject: { kind: 'external', id: externalPrincipalId(input.principal) },
        action: 'ingest',
        resource: { kind: 'message', id: `inbound:${envelope.channel}/${envelope.account}` },
        context: { initiator: 'external' },
      }, { idempotencyKey: `message-inbound:${inbox.id}` })
      if (decision.effect !== 'allow' || !this.isPermissionController(current.binding, envelope)) {
        inbox = this.deliveryStore.deadLetterInbox(inbox.id,
          decision.effect !== 'allow' ? `policy-${decision.reasonCode}` : 'permission-authorization-revoked')
        throw new AssistantDeliveryError('policy-denied', 'permission picker owner authorization was revoked')
      }
      inbox = this.deliveryStore.queueInbox(inbox.id, current.binding.id)
      return { duplicate: accepted.duplicate, inboxId: inbox.id, status: inbox.status }
    })
  }

  resolveDeadLetter(input: {
    operatorId: string
    kind: 'inbox' | 'outbox'
    id: string
    expectedAttemptCount: number
    resolution: 'cancel' | 'retry'
  }): DeadLetterResolutionResult<InboxRecord> | DeadLetterResolutionResult<OutboxRecord> {
    this.assertActive()
    let operatorId: string
    try {
      operatorId = canonicalLocalOperatorId(input.operatorId)
    } catch {
      throw new AssistantDeliveryError('runtime-conflict', 'dead-letter operator identity is invalid')
    }
    const operationDigest = createHash('sha256').update(JSON.stringify([
      operatorId, input.kind, input.id, input.expectedAttemptCount, input.resolution,
    ])).digest('hex')
    const decision = this.policy.authorize({ subject: { kind: 'external', id: `local:${operatorId}` },
      action: 'delivery.resolve', resource: { kind: 'message', id: `${input.kind}:${input.id}` },
      context: { initiator: 'foreground' } }, { idempotencyKey: `delivery-resolve:${operationDigest}` })
    if (decision.effect !== 'allow') throw policyDenied(decision)
    return input.kind === 'inbox'
      ? this.deliveryStore.resolveInbox({ inboxId: input.id, expectedAttemptCount: input.expectedAttemptCount,
        resolution: input.resolution, operatorId })
      : this.deliveryStore.resolveOutbox({ outboxId: input.id, expectedAttemptCount: input.expectedAttemptCount,
        resolution: input.resolution, operatorId })
  }

  registerInboundRuntime(runtime: DeliveryInboundRuntime): () => void {
    this.assertActive()
    if (this.runtime !== undefined) throw new AssistantDeliveryError('runtime-conflict', 'inbound runtime is already registered')
    this.runtime = runtime
    this.drainingRuntime = undefined
    if (this.acceptingAdmissions) {
      this.inbound.resume()
      if (this.config.schedulerEnabled) {
        void this.tick().catch(() => {})
        if (this.context.get('personalMemory' as never) !== undefined) {
          this.scheduleStartupContinuitySweep()
        }
      }
    }
    let active = true
    return () => {
      if (!active) return
      active = false
      if (this.runtime === runtime) {
        this.drainingRuntime = runtime
        this.runtime = undefined
      }
    }
  }

  /** Versioned capability: idle wake Agents remain alive through exact goal settlement. */
  goalWakeSettlementVersion = (): 1 => { this.assertActive(); return 1 }
  goalWakeResultVersion = (): 1 => { this.assertActive(); return 1 }

  /** Only the live Goals service can mint this process-local wake capability. */
  async resumeScheduledGoal(input: DeliveryGoalWakeInput): Promise<DeliveryGoalWakeResult> {
    this.assertActive()
    const runtime = this.runtime
    const denied = (): never => { throw new AssistantDeliveryError('policy-denied', 'scheduled goal authority is no longer current') }
    const current = (): ConversationBinding => {
      this.assertActive()
      // Cordis creates contextual service proxies on read; proxy identity is
      // not a generation proof. The currently installed service must own the
      // exact process-local capability on every boundary.
      const producer = this.ctx.get('assistantGoals' as never, false) as unknown as
        { ownsWakeExecution?(value: DeliveryGoalWakeInput): boolean } | undefined
      if (this.runtime !== runtime || !(runtime instanceof DshDeliveryRuntime)
        || producer?.ownsWakeExecution?.(input) !== true) return denied()
      input.signal.throwIfAborted()
      if (!Number.isSafeInteger(input.deadlineAt) || Date.now() >= input.deadlineAt) return denied()
      const expected = input.attestation
      const resolved = this.deliveryStore.getPreferencePrincipalForSession({ sessionId: expected.sessionId,
        workspace: expected.scope.workspace, preset: expected.scope.preset })
      if (resolved === undefined) return denied()
      const { binding, principal } = resolved
      if (binding.id !== expected.bindingId || binding.version !== expected.bindingVersion
        || binding.generation !== expected.bindingGeneration || binding.sessionId !== expected.sessionId
        || externalPrincipalId(binding.principal) !== expected.principalId
        || principal.id !== expected.principalLineage.principalRecordId
        || principal.version !== expected.principalLineage.principalVersion) return denied()
      const decision = this.policy.authorize({ subject: { kind: 'background', id: 'assistant-goals-wake/v1',
        workspace: binding.workspace, principal: expected.principalId }, action: 'wake',
      resource: { kind: 'goal', id: 'business-context' }, context: { initiator: 'background' } })
      if (decision.effect !== 'allow') return denied()
      return binding
    }
    const binding = current()
    if (typeof input.settle !== 'function') return denied()
    const result = await (runtime as DshDeliveryRuntime).resumeScheduledGoal(binding, Object.freeze({ ...input,
      assertCurrent: (agent: Agent, phase: 'before-resume' | 'running' | 'terminal') => {
        current()
        if (String(agent.session.id) !== binding.sessionId || agent.session.header.cwd !== binding.workspace
          || agent.session.header.agentPreset !== binding.agentPreset) return denied()
        input.assertCurrent(agent, phase)
        current()
      },
      beforeResume: (agent: Agent) => { current(); input.beforeResume(agent); current() },
      settle: async (agent: Agent, signal: AbortSignal) => { current(); signal.throwIfAborted(); await input.settle(agent, signal); signal.throwIfAborted(); current() },
    }))
    if (result.outcome === 'succeeded') {
      current()
      if (input.includeOutput === true && result.quiescent) {
        const text = result.output
        this.goalWakeResults.set(input, () => {
          // Re-read the exact owner, binding generation and Session at enqueue,
          // after the caller has rechecked its Goal/source authority.
          const target = current()
          if (target.conversation.channel === 'web') {
            const owner = this.nativeWebOwner
            if (!this.nativeWebBound || owner === undefined) return denied()
            try { owner.assertSession(target.sessionId) } catch { return denied() }
            if (typeof text !== 'string' || text.trim().length === 0) {
              return this.publishScheduledGoalCompletionNotice(input, current, denied)
            }
            // This finalizes the existing, flushed native Session reply. It does
            // not create a second send or claim that the reply was read.
            return Object.freeze({ kind: 'native-session' as const, sessionId: target.sessionId })
          }
          if (typeof text !== 'string' || text.trim().length === 0) return denied()
          return this.publishScheduledGoalResult(input, text, current, denied)
        })
      }
    }
    return result
  }

  /** Finalize the captured native reply, or publish it only for a still-owned external channel. */
  enqueueScheduledGoalResult(input: DeliveryGoalWakeInput): DeliveryGoalWakeResultPublication {
    this.assertActive()
    const publish = this.goalWakeResults.get(input)
    if (publish === undefined) throw new AssistantDeliveryError('policy-denied', 'scheduled goal result is unavailable')
    return publish()
  }

  private publishScheduledGoalResult(
    input: DeliveryGoalWakeInput,
    text: string,
    current: () => ConversationBinding,
    denied: () => never,
  ): OutboxRecord {
    const { locator, proof, binding: finalBinding } = this.resolveScheduledGoalOutcome(input, current, denied)
    const decision = this.policy.authorize({
      subject: { kind: 'background', id: 'assistant-goals-wake/v1',
        workspace: finalBinding.workspace, principal: locator.principalId },
      action: 'send', resource: { kind: 'message', id: finalBinding.id }, context: { initiator: 'background' },
    }, { idempotencyKey: `message-send:goal-outcome:${proof.proofDigest}:${finalBinding.id}` })
    if (decision.effect !== 'allow') throw policyDenied(decision)
    const rendered = `${text}${goalOutcomeFeedbackFooter}`
    if (Buffer.byteLength(rendered, 'utf8') > this.config.maxTextBytes) {
      throw new AssistantDeliveryError('runtime-conflict', 'scheduled goal result exceeds the delivery text limit')
    }
    const situation = goalDefinitionSituation(proof.goal.definitionDigest)
    return this.auditAttention('scheduled-goal-result', 'assistant-goals-wake/v1', { lanePurpose: { purpose: 'result' } }, this.deliveryStore.enqueueGoalOutcomeTarget({
      locator, proof,
      intent: {
        idempotencyKey: `goal-outcome:${proof.proofDigest}:${finalBinding.id}`,
        bindingId: finalBinding.id,
        target: { conversation: finalBinding.conversation, principal: finalBinding.principal },
        text: rendered, format: 'markdown',
        metadata: Object.freeze({
          'dsh.learning.schemaVersion': '4', 'dsh.learning.kind': 'goal-outcome',
          'dsh.learning.goalId': locator.goalId, 'dsh.learning.assessmentId': locator.assessmentId,
          'dsh.learning.runId': proof.runId, 'dsh.learning.situation': situation,
          'dsh.learning.occurredAt': String(proof.receipt.completedAt),
          'dsh.learning.objectiveStatus': proof.receipt.objectiveStatus,
          'dsh.learning.proofDigest': proof.proofDigest,
        }),
      },
    }))
  }

  /** A textless terminal Web wake may notify its original owner, never impersonate a reply. */
  private publishScheduledGoalCompletionNotice(
    input: DeliveryGoalWakeInput,
    current: () => ConversationBinding,
    denied: () => never,
  ): OutboxRecord {
    const { locator, proof, binding } = this.resolveScheduledGoalOutcome(input, current, denied)
    if (proof.goal.phase !== 'complete' || proof.receipt.objectiveStatus !== 'achieved') return denied()
    const idempotencyKey = `goal-wake-completion-notice:${proof.proofDigest}:${binding.id}`
    return this.enqueueOwnerNotification({
      sourceId: 'assistant-goals-wake/v1', ownerRouteId: locator.ownerRouteId,
      scope: { principalId: locator.principalId, principalRecordId: locator.principalRecordId,
        principalVersion: locator.principalVersion, workspace: locator.workspace, preset: locator.preset },
      sessionId: locator.sessionId, idempotencyKey, text: goalWakeCompletionNotice,
      expiresAt: Math.min(input.deadlineAt, proof.receipt.validUntil),
      // Host-authored result notice: the Host always declares its purpose (WP19).
      attention: { purpose: 'result' },
    })
  }

  private resolveScheduledGoalOutcome(
    input: DeliveryGoalWakeInput,
    current: () => ConversationBinding,
    denied: () => never,
  ): Readonly<{ locator: Readonly<OwnerGoalOutcomeFeedbackLocator>; proof: Readonly<OwnerGoalOutcomeFeedbackProof>; binding: ConversationBinding }> {
    current()
    let resolved: ReturnType<DeliveryGoalWakeInput['resolveOutcomeFeedbackTarget']>
    try { resolved = input.resolveOutcomeFeedbackTarget() } catch { return denied() }
    const afterResolve = current()
    let locator: Readonly<OwnerGoalOutcomeFeedbackLocator>
    let proof: Readonly<OwnerGoalOutcomeFeedbackProof>
    try {
      locator = validateOwnerGoalOutcomeFeedbackLocator(resolved.locator)
      proof = validateOwnerGoalOutcomeFeedbackProof(resolved.proof)
    } catch { return denied() }
    const goals = this.ctx.get('assistantGoals' as never, false) as unknown
    if (!isGoalOutcomeFeedbackAuthority(goals)) return denied()
    let capabilityProof: Readonly<OwnerGoalOutcomeFeedbackProof>
    try { capabilityProof = validateOwnerGoalOutcomeFeedbackProof(
      goals.resolveOwnerGoalOutcomeFeedbackTarget(resolved.capability),
    ) } catch { return denied() }
    const finalBinding = current()
    const owner = this.deliveryStore.getPrincipal(finalBinding.principal)
    if (acceptanceCanonicalJson(locator) !== acceptanceCanonicalJson(proof.locator)
      || acceptanceCanonicalJson(proof) !== acceptanceCanonicalJson(capabilityProof)
      || finalBinding.id !== afterResolve.id || locator.bindingId !== finalBinding.id
      || locator.bindingVersion !== finalBinding.version
      || locator.bindingGeneration !== finalBinding.generation
      || locator.sessionId !== finalBinding.sessionId || locator.workspace !== finalBinding.workspace
      || locator.preset !== finalBinding.agentPreset
      || locator.principalId !== externalPrincipalId(finalBinding.principal)
      || owner?.status !== 'active' || owner.role !== 'owner'
      || locator.principalRecordId !== owner.id || locator.principalVersion !== owner.version
      || proof.goal.nativeGoalId !== input.native.goalId
      || proof.receipt.completedAt > Date.now() || proof.receipt.validUntil <= Date.now()) return denied()
    let route: ResolvedOwnerRoute
    try { route = this.resolveOwnerRoute(locator.ownerRouteId) } catch { return denied() }
    if (route.binding.id !== finalBinding.id || route.binding.version !== finalBinding.version
      || route.binding.generation !== finalBinding.generation
      || route.binding.sessionId !== finalBinding.sessionId) return denied()
    return Object.freeze({ locator, proof, binding: finalBinding })
  }

  /** Private verifier producer generation; invalidated with this service. */
  trustedAcceptanceProducerGeneration = (): string => {
    this.assertActive()
    return this.acceptanceProducerGeneration
  }

  registerTaskAcceptanceSink = (registration: TaskAcceptanceRegistration): (() => void) => {
    this.assertActive()
    const verifier = this.ctx.get('assistantVerifier' as never, false) as unknown as
      { ownsTaskAcceptanceRegistration?(value: TaskAcceptanceRegistration): boolean } | undefined
    if (registration.protocol !== 'assistant-verifier/host-producer/v1'
      || registration.generation !== this.acceptanceProducerGeneration
      || typeof registration.prepare !== 'function' || typeof registration.completed !== 'function'
      || typeof registration.requiresAcceptance !== 'boolean'
      || typeof verifier?.ownsTaskAcceptanceRegistration !== 'function'
      || verifier.ownsTaskAcceptanceRegistration(registration) !== true) {
      throw new AssistantDeliveryError('runtime-conflict', 'task acceptance registration is invalid')
    }
    if (this.acceptanceSink !== undefined) {
      if (this.acceptanceSink.registration === registration) return this.removeTaskAcceptanceSink(this.acceptanceSink.token)
      throw new AssistantDeliveryError('runtime-conflict', 'task acceptance sink is already registered')
    }
    const token = Symbol('assistant-delivery.task-acceptance')
    if (registration.requiresAcceptance) this.acceptanceRequired = true
    this.acceptanceSink = Object.freeze({ token, registration })
    return this.removeTaskAcceptanceSink(token)
  }

  inspectAcceptedExecution = async (contract: AcceptanceContract) => {
    this.assertActive()
    return this.deliveryStore.inspectForegroundAcceptedExecution(contract)
  }

  private removeTaskAcceptanceSink(token: symbol): () => void {
    let live = true
    return () => {
      if (!live) return
      live = false
      if (this.acceptanceSink?.token === token) this.acceptanceSink = undefined
    }
  }

  private beginForegroundTaskExecution(
    binding: Readonly<ConversationBinding>,
    envelope: Readonly<InboundEnvelope>,
  ): string | undefined {
    const owner = this.ownerLineageForBinding(binding)
    if (owner === undefined) return undefined
    const inbox = this.deliveryStore.getInboxByProviderEvent(envelope.channel, envelope.account, envelope.eventId)
    if (!inbox || inbox.status !== 'claimed' || inbox.bindingId !== binding.id
      || JSON.stringify(inbox.envelope) !== JSON.stringify(envelope)) {
      throw new AssistantDeliveryError('missing-binding', 'foreground execution lacks an authenticated owner inbox')
    }
    const dispatchedAt = Date.now()
    this.deliveryStore.bindForegroundTaskExecution({ inboxId: inbox.id,
      scope: { workspace: binding.workspace, preset: binding.agentPreset }, owner, binding, dispatchedAt })
    try {
    if (this.restartStore !== undefined) {
      const route = this.resolveOwnerRoute(this.config.restart.ownerRouteId)
      if (route.binding.id === binding.id) this.restartStore.beginTask({
        inboxId: inbox.id, eventId: inbox.eventId, owner,
        binding: { id: binding.id, version: binding.version, generation: binding.generation,
          sessionId: binding.sessionId, workspace: binding.workspace, preset: binding.agentPreset,
          conversation: binding.conversation, principal: binding.principal, policyRef: binding.policyRef,
          authorityHash: route.snapshot.authorityHash },
        sourceInvocationId: this.restartInvocationId,
        maxModelRequests: this.config.restart.maxModelRequests,
        maxToolCalls: this.config.restart.maxToolCalls,
        maxOutputTokens: this.config.agentMaxOutputTokens,
        deadline: dispatchedAt + this.config.restart.taskTimeoutMs,
        capabilityDigest: this.restartCapabilityDigest(),
      })
    }
    } catch (error) {
      this.context.logger.warn(`assistant-delivery: restart eligibility observation unavailable: ${String(error)}`)
    }
    this.observeForegroundBegin(Object.freeze({ protocol: 'assistant-delivery/foreground-task/v1' as const, inboxId: inbox.id,
      sessionId: binding.sessionId, scope: Object.freeze({ workspace: binding.workspace, preset: binding.agentPreset }),
      owner: Object.freeze({ principalRecordId: owner.principalRecordId, principalVersion: owner.principalVersion }),
      binding: Object.freeze({ id: binding.id, version: binding.version, generation: binding.generation }), dispatchedAt }))
    this.recordInboundOwnerSignals(binding, envelope, inbox.id)
    return inbox.id
  }

  private recordInboundOwnerSignals(
    binding: Readonly<ConversationBinding>,
    envelope: Readonly<InboundEnvelope>,
    inboxId: string,
  ): void {
    if (envelope.kind !== 'text') return
    const trimmed = envelope.text.trim()
    if (trimmed === '' || trimmed.startsWith('/')) return
    const raySelf = this.raySelfRuntime()
    if (!raySelf?.recordGrowthEvent) return
    try {
      const normalized = trimmed
        .normalize('NFC')
        .toLowerCase()
        .replace(/\s+/gu, ' ')
        .replace(/[。？！?!.,，；;：:]+$/gu, '')
        .trim()
      if (normalized.length > 2 && !['ok', 'yes', 'no', '好的', '收到', '谢谢'].includes(normalized)) {
        const recent = this.deliveryStore.listRecentOwnerInboxTexts({ binding, beforeInboxId: inboxId, limit: 20 })
        const matchedRepeat = recent.some(item => {
          const prevNorm = item.text
            .normalize('NFC')
            .toLowerCase()
            .replace(/\s+/gu, ' ')
            .replace(/[。？！?!.,，；;：:]+$/gu, '')
            .trim()
          return prevNorm === normalized
        })
        if (matchedRepeat && this.deliveryStore.markGrowthEventEmitted(inboxId, 'repeat-request')) {
          raySelf.recordGrowthEvent({
            category: 'repeat-request',
            metricKey: 'owner-inbound',
            subjectId: inboxId,
          })
        }
      }
      const unquoted = naturalOwnerReplyWithoutQuotes(trimmed).trim()
      const looksLikeNaturalCorrection = (
        /^(?:不对|错了|不是这样|你理解错了|你搞错了|理解错了|搞错了|我说的是|我让你|我刚才让你|不是让你|重来|重新)|(?:不对[，,。！!]|理解错了|搞错了|不是[^。！!？?]{1,20}而是)/iu.test(unquoted)
        || /(?:^|\b)(?:that'?s\s+wrong|you\s+misunderstood|no,\s*i\s*(?:meant|asked)|not\s+what\s+i\s+asked)\b/iu.test(unquoted)
      ) && !/[?？]\s*$/u.test(unquoted)
      if (looksLikeNaturalCorrection && this.deliveryStore.markGrowthEventEmitted(inboxId, 'owner-correction')) {
        raySelf.recordGrowthEvent({
          category: 'owner-correction',
          metricKey: 'natural-correction',
          subjectId: inboxId,
        })
      }
    } catch {
      // Best-effort growth telemetry must never block foreground execution.
    }
  }

  registerForegroundTaskObserver(registration: ForegroundTaskObservationRegistration): () => void {
    this.assertActive()
    const control = this.context.get('pluginControlPlane' as never, false) as unknown as { ownsForegroundTaskObservationRegistration?(value: ForegroundTaskObservationRegistration): boolean } | undefined
    if (!validForegroundObservationRegistration(registration) || control === undefined
      || control.ownsForegroundTaskObservationRegistration?.(registration) !== true) {
      throw new AssistantDeliveryError('runtime-conflict', 'foreground observation registration is invalid')
    }
    if (this.foregroundObserver !== undefined) throw new AssistantDeliveryError('runtime-conflict', 'foreground observer is already registered')
    const token = Symbol('assistant-delivery.foreground-observer')
    const sink = Object.freeze({ token, generation: registration.generation, registration,
      handles: new Map<string, { task: ForegroundTaskIdentity; handle: unknown }>() })
    this.foregroundObserver = sink
    let live = true
    return () => { if (live) { live = false; if (this.foregroundObserver?.token === token) this.foregroundObserver = undefined } }
  }

  private observerCurrent(sink: NonNullable<AssistantDeliveryService['foregroundObserver']>): boolean {
    const control = this.context.get('pluginControlPlane' as never, false) as unknown as { ownsForegroundTaskObservationRegistration?(value: ForegroundTaskObservationRegistration): boolean } | undefined
    return this.active && this.foregroundObserver?.token === sink.token
      && control?.ownsForegroundTaskObservationRegistration?.(sink.registration) === true
      && sink.generation === sink.registration.generation
  }

  private observeForegroundBegin(task: ForegroundTaskIdentity): void {
    const sink = this.foregroundObserver
    if (sink === undefined || !this.observerCurrent(sink) || sink.handles.size >= Math.max(16, this.config.maxConcurrency * 4)) return
    try {
      const handle = sink.registration.begin(task)
      if (!isSynchronousForegroundObservationHandle(handle)) {
        void Promise.resolve(handle).catch(error => this.context.logger.warn(`assistant-delivery: foreground observer begin must be synchronous: ${String(error)}`))
        return
      }
      if (handle === undefined) return
      if (!this.observerCurrent(sink)) return
      sink.handles.set(task.inboxId, { task, handle })
    } catch (error) { this.context.logger.warn(`assistant-delivery: foreground observer begin failed: ${String(error)}`) }
  }

  private completeForegroundTaskExecution(inboxId: string, input: { status: ForegroundExecution['status']; quiescent: boolean; termination?: Readonly<ForegroundTerminationObservation> }): void {
    this.deliveryStore.finishForegroundTaskExecution({ inboxId, ...input, completedAt: Date.now() })
    try {
      const raySelf = this.raySelfRuntime()
      const timing = raySelf?.recordGrowthEvent ? this.deliveryStore.getForegroundExecutionTiming(inboxId) : undefined
      if (raySelf?.recordGrowthEvent && timing !== undefined) {
        const elapsedMs = Math.max(1, timing.completedAt - timing.dispatchedAt)
        if (this.deliveryStore.markGrowthEventEmitted(inboxId, 'owner-task')) {
          raySelf.recordGrowthEvent({
            category: 'owner-task',
            metricKey: 'foreground-turn',
            subjectId: inboxId,
            detail: { status: timing.status },
          })
        }
        if (this.deliveryStore.markGrowthEventEmitted(inboxId, 'latency-ms')) {
          raySelf.recordGrowthEvent({
            category: 'latency-ms',
            metricKey: 'foreground-turn',
            value: elapsedMs,
            subjectId: inboxId,
          })
        }
      }
    } catch {
      // Telemetry must not break foreground completion.
    }
    try {
      const sink = this.foregroundObserver; const observed = sink?.handles.get(inboxId)
      if (sink === undefined || observed === undefined) return
      sink.handles.delete(inboxId)
      if (!this.observerCurrent(sink)) return
      const actual = this.deliveryStore.inspectForegroundExecutionForOwner({ inboxId, scope: observed.task.scope, owner: observed.task.owner,
        bindingId: observed.task.binding.id, bindingVersion: observed.task.binding.version, bindingGeneration: observed.task.binding.generation })
      if (actual === null) return
      try {
        const result: unknown = sink.registration.completed(observed.handle, observed.task, actual)
        if (!isSynchronousForegroundObservationHandle(result)) {
          void Promise.resolve(result).catch(error => this.context.logger.warn(`assistant-delivery: foreground observer completion must be synchronous: ${String(error)}`))
        }
      }
      catch (error) { this.context.logger.warn(`assistant-delivery: foreground observer completion failed: ${String(error)}`) }
    } finally {
      this.notifyForegroundTaskCompletion()
    }
  }

  private prepareForegroundTaskAcceptance(
    binding: Readonly<ConversationBinding>,
    envelope: Readonly<InboundEnvelope>,
  ): AcceptanceHandle | undefined {
    const sink = this.acceptanceSink
    if (sink === undefined) {
      if (this.acceptanceRequired) {
        throw new AssistantDeliveryError('runtime-conflict', 'required task acceptance verifier is unavailable')
      }
      return undefined
    }
    const owner = this.ownerLineageForBinding(binding)
    const inbox = this.deliveryStore.getInboxByProviderEvent(envelope.channel, envelope.account, envelope.eventId)
    const exactInbox = inbox !== undefined && inbox.status === 'claimed' && inbox.bindingId === binding.id
      && JSON.stringify(inbox.envelope) === JSON.stringify(envelope)
    if (owner === undefined || !exactInbox) {
      if (this.acceptanceRequired) {
        throw new AssistantDeliveryError('missing-binding', 'required task acceptance lacks an authenticated owner inbox')
      }
      return undefined
    }
    const task = Object.freeze({ kind: 'foreground-turn' as const, ref: inbox.id })
    const prepared = sink.registration.prepare(Object.freeze({
      scope: Object.freeze({ workspace: binding.workspace, preset: binding.agentPreset }),
      owner: Object.freeze({ principalRecordId: owner.principalRecordId, principalVersion: owner.principalVersion }),
      task,
      // Preserve the original inbound objective byte-for-byte.
      objective: envelope.text,
    }))
    if (prepared === null) {
      if (this.acceptanceRequired) {
        throw new AssistantDeliveryError('runtime-conflict', 'required task acceptance profile did not produce a contract')
      }
      return undefined
    }
    this.deliveryStore.bindForegroundTaskAcceptance({ inboxId: inbox.id, contractId: prepared.contractId,
      contractDigest: prepared.contractDigest, scope: { workspace: binding.workspace, preset: binding.agentPreset },
      owner, binding, dispatchedAt: Date.now() })
    return prepared
  }

  private async completeForegroundTaskAcceptance(
    handle: AcceptanceHandle,
    input: { status: 'succeeded' | 'failed' | 'timed-out' | 'cancelled' | 'unknown'; quiescent: boolean },
  ): Promise<void> {
    const sink = this.acceptanceSink
    this.deliveryStore.finishForegroundTaskAcceptance({ contractId: handle.contractId, ...input, completedAt: Date.now() })
    if (sink === undefined && this.acceptanceRequired) {
      throw new AssistantDeliveryError('runtime-conflict', 'required task acceptance verifier is unavailable after Host completion')
    }
    if (sink !== undefined) await sink.registration.completed(handle)
  }

  listSlashCommands(): readonly LarkSlashCommandDescriptor[] {
    let activeNativeCommandNames: string[] | undefined
    try {
      const commands = this.ctx.get('commands' as never) as { list?: (agent?: unknown) => readonly { name: string }[] } | undefined
      if (typeof commands?.list === 'function') {
        activeNativeCommandNames = commands.list(undefined).map(entry => entry.name)
      }
    } catch {
      activeNativeCommandNames = undefined
    }
    return listLarkSlashCommandSpecs(
      activeNativeCommandNames === undefined ? undefined : { activeNativeCommandNames },
    )
  }

  registerAdapter(adapter: DeliveryAdapter): Promise<() => Promise<void>> {
    this.assertActive()
    return this.registry.register(adapter).then(unregister => {
      this.drainingUserQuestionAdapters.delete(adapter)
      let registered = true
      return async () => {
        if (!registered) return
        registered = false
        this.drainingUserQuestionAdapters.add(adapter)
        this.abortUserQuestionAttemptsForAdapter(adapter, new Error('delivery adapter is unregistering'))
        await unregister()
      }
    })
  }

  private abortUserQuestionAttemptsForAdapter(adapter: DeliveryAdapter, reason: Error): void {
    for (const attempt of this.userQuestionAttempts) {
      if (attempt.authority.adapter === adapter) attempt.controller.abort(reason)
    }
  }

  private abortUserQuestionAttempts(reason: Error): void {
    for (const attempt of this.userQuestionAttempts) attempt.controller.abort(reason)
  }

  private async answerUserQuestion(
    request: AskUserQuestionRequest,
    next: () => Promise<AskUserQuestionAnswer>,
  ): Promise<AskUserQuestionAnswer> {
    const agent = request.agent
    if (!this.active || agent === undefined) return next()
    const route = this.resolveUserQuestionRoute(String(agent.session.id), agent)
    if (route.state === 'deferred') return next()
    if (route.state === 'invalid') {
      throw userQuestionError('delivery user-question authority is no longer valid', 'ASK_ABORTED')
    }
    const controller = new AbortController()
    const abortForRequest = () => controller.abort(request.signal?.reason)
    if (request.signal?.aborted) abortForRequest()
    else request.signal?.addEventListener('abort', abortForRequest, { once: true })
    const attempt: ActiveUserQuestionAttempt = {
      controller,
      authority: route.authority,
      detachRequestAbort: () => request.signal?.removeEventListener('abort', abortForRequest),
    }
    this.userQuestionAttempts.add(attempt)
    const input: DeliveryUserQuestionRequest = Object.freeze({
      operationId: randomUUID(),
      bindingId: route.authority.binding.id,
      bindingVersion: route.authority.binding.version,
      bindingGeneration: route.authority.binding.generation,
      sessionId: String(agent.session.id),
      target: Object.freeze({
        conversation: Object.freeze({ ...route.authority.binding.conversation }),
        principal: Object.freeze({ ...route.authority.binding.principal }),
      }),
      questions: Object.freeze([...request.questions]),
    })
    try {
      let outcome: DeliveryUserQuestionOutcome
      try {
        outcome = await route.authority.adapter.requestUserQuestion!(input, controller.signal)
      } catch (error) {
        if (!controller.signal.aborted) return next()
        throw userQuestionError(
          'ask_user_question was aborted before the user answered',
          'ASK_ABORTED',
          controller.signal.reason ?? error,
        )
      }
      if (controller.signal.aborted) {
        throw userQuestionError(
          'ask_user_question was aborted before the user answered',
          'ASK_ABORTED',
          controller.signal.reason,
        )
      }
      const current = this.resolveUserQuestionRoute(String(agent.session.id), agent)
      if (current.state !== 'ready' || !sameUserQuestionAuthority(route.authority, current.authority)) {
        throw userQuestionError('delivery user-question authority changed before the answer returned', 'ASK_ABORTED')
      }
      if (isRecord(outcome) && outcome.outcome === 'answered') {
        return validUserQuestionAnswer(request.questions, outcome.answer) ? outcome.answer : next()
      }
      if (isRecord(outcome) && outcome.outcome === 'unavailable') return next()
      if (!isRecord(outcome) || outcome.outcome !== 'cancelled') return next()
      throw userQuestionError('the user cancelled ask_user_question', 'ASK_CANCELLED')
    } finally {
      this.userQuestionAttempts.delete(attempt)
      attempt.detachRequestAbort()
    }
  }

  private resolveUserQuestionRoute(sessionId: string, agent?: Agent): UserQuestionRoute {
    try {
      return this.resolveUserQuestionRouteFromStore(sessionId, agent)
    } catch {
      // A transient local store failure is not proof that the owner or binding
      // was revoked. Decline this answerer and let the waterfall continue.
      return { state: 'deferred' }
    }
  }

  private resolveUserQuestionRouteFromStore(sessionId: string, agent?: Agent): UserQuestionRoute {
    if (agent !== undefined) {
      const agents = this.context.get('agents')
      if (agents === undefined) return { state: 'invalid' }
      const live = agents.get(agent.id)
      if (live !== agent || live.session !== agent.session || String(agent.session.id) !== sessionId) {
        return { state: 'invalid' }
      }
      // 0.2.2 removed AgentRegistry.roots(): creation ownership is implicit in the
      // creating fiber, so a subagent child is identified by its durable session
      // lineage instead of a registry ownership query.
      if (isSubagentHeader(agent.session.header)) {
        return { state: 'invalid' }
      }
    }
    const binding = this.deliveryStore.getBindingBySession(sessionId)
    // Absence from Delivery means this question may belong to another UI
    // answerer; decline without converting it into a cancellation.
    if (binding === undefined) return { state: 'deferred' }
    const active = this.deliveryStore.getActiveBinding(binding.conversation)
    const owner = this.deliveryStore.getPrincipal(binding.principal)
    if (binding?.status !== 'active' || binding.sessionId !== sessionId
      || active?.id !== binding.id || active.version !== binding.version
      || active.generation !== binding.generation || active.sessionId !== binding.sessionId
      || JSON.stringify(active.principal) !== JSON.stringify(binding.principal)
      || JSON.stringify(active.conversation) !== JSON.stringify(binding.conversation)
      || owner?.status !== 'active' || owner.role !== 'owner'
      || JSON.stringify(owner.principal) !== JSON.stringify(binding.principal)) {
      return { state: 'invalid' }
    }
    const adapter = this.registry.get(binding.conversation.channel, binding.conversation.account)
    if (adapter === undefined || this.drainingUserQuestionAdapters.has(adapter)
      || adapter.capabilities.userQuestions !== true || adapter.requestUserQuestion === undefined) {
      return { state: 'deferred' }
    }
    return { state: 'ready', authority: {
      adapter,
      binding,
      ownerId: owner.id,
      ownerVersion: owner.version,
    } }
  }

  /** Trusted Host configuration only; the returned capability fixes a pre-paired Web owner and scope. */
  bindNativeWebOwner = (ctx: Context, config: NativeWebOwnerConfig): NativeWebOwnerAccess => {
    this.assertActive()
    const runtime = this.nativeWebRuntime
    if (runtime === undefined) throw new AssistantDeliveryError('runtime-conflict', 'native Web runtime is unavailable')
    if (this.nativeWebBound) throw new AssistantDeliveryError('runtime-conflict', 'native Web owner Controller is already bound')
    let access: NativeWebOwnerAccess | undefined
    access = new NativeWebOwner(ctx, this.deliveryStore, runtime.leases, this.policy, {
      assertActive: () => {
        this.assertActive()
        if (this.nativeWebRuntime !== runtime) throw new AssistantDeliveryError('runtime-conflict', 'native Web runtime changed')
      },
      released: () => { if (this.nativeWebOwner === access) { this.nativeWebOwner = undefined; this.nativeWebNoticeAdapter = undefined; this.nativeWebBound = false } },
      policyRef: this.config.policyRef,
      leaseMs: this.config.leaseMs,
      shutdownGraceMs: this.config.shutdownGraceMs,
      getReloadInterruptionCode: () => this.reloadInterruptionCode ?? 'service-reload-interrupted',
      recordInterruptedTurnSummary: (inboxId, failureCode, summary) =>
        this.deliveryStore.recordInterruptedTurnSummary({ inboxId, failureCode, summary }),
      prepare: (binding, envelope) => this.prepareForegroundTaskAcceptance(binding, envelope),
      complete: (handle, input) => this.completeForegroundTaskAcceptance(handle, input),
      beginExecution: (binding, envelope) => this.beginForegroundTaskExecution(binding, envelope),
      completeExecution: (inboxId, input) => this.completeForegroundTaskExecution(inboxId, input),
      recordExecutionModelSelection: (inboxId, input) => this.deliveryStore.recordForegroundExecutionModelSelection({ inboxId, ...input }),
      claimed: (agent, envelope, turn) => this.capturePreferenceTurn(agent,
        { kind: 'delivery', channel: envelope.channel, account: envelope.account, eventId: envelope.eventId }, turn),
      executeOwnerVeto: async (binding, envelope, command) => {
        const principalRecord = this.deliveryStore.getPrincipal(binding.principal)
        const ownerRootId = this.deliveryStore.resolveCanonicalOwnerRoot(principalRecord)
        if (principalRecord?.status !== 'active' || ownerRootId === undefined) {
          throw new AssistantDeliveryError('policy-denied', 'only active owner principal may execute /veto')
        }
        const policyExt = this.policy as unknown as {
          raySelf?: {
            vetoByOwner?: (input: {
              targetEntryId?: string
              targetCapabilityId?: string
              reason?: string
              ownerProof: string
            }) => Promise<{
              ok: boolean
              vetoedEntryId?: string
              revertedCapabilityId?: string
              autobiographyEntry: { summary: string }
              selfModel: { name: string; version: number }
            }>
          }
        }
        if (policyExt.raySelf?.vetoByOwner === undefined) {
          throw new AssistantDeliveryError('runtime-conflict', 'Ray Home self runtime is unavailable for /veto')
        }
        const parsed = parseOwnerVetoArgs(command.rawInput)
        const vetoResult = await policyExt.raySelf.vetoByOwner({
          ...(parsed.targetEntryId === undefined ? {} : { targetEntryId: parsed.targetEntryId }),
          ...(parsed.targetCapabilityId === undefined ? {} : { targetCapabilityId: parsed.targetCapabilityId }),
          ...(parsed.reason === undefined ? {} : { reason: parsed.reason }),
          ownerProof: `owner:${envelope.conversation.channel}:${externalPrincipalId(binding.principal)}`,
        })
        const replyText = vetoResult.ok
          ? [
              '✅ Owner 否决已在当前轮次生效（下一轮即按新状态执行）：',
              `- 回滚记录：${vetoResult.autobiographyEntry.summary}`,
              `- 当前自我模型：${vetoResult.selfModel.name}（v${vetoResult.selfModel.version}）`,
              ...(vetoResult.revertedCapabilityId ? [`- 已回退能力：${vetoResult.revertedCapabilityId}`] : []),
            ].join('\n')
          : '⚠️ 未找到匹配的近期自主演化或能力记录；已在自传中记录本次 owner 反对意见。'
        const ownerRoute = this.config.ownerRoutes?.find(r =>
          r.workspace === binding.workspace
          && r.agentPreset === binding.agentPreset
          && externalPrincipalId(r.principal) === externalPrincipalId(binding.principal))
        if (ownerRoute !== undefined) {
          try {
            this.enqueueOwnerNotification({
              sourceId: 'proactive-engine',
              ownerRouteId: ownerRoute.id,
              scope: {
                principalId: externalPrincipalId(binding.principal),
                principalRecordId: principalRecord.id,
                principalVersion: principalRecord.version,
                workspace: binding.workspace,
                preset: binding.agentPreset,
              },
              sessionId: binding.sessionId,
              idempotencyKey: `native-veto:${envelope.eventId}`,
              text: replyText,
              expiresAt: Date.now() + 300_000,
              attention: { purpose: 'result' },
            })
          } catch {
            // Best-effort notice emission when proactive send rule is not configured.
          }
        }
        return { ok: vetoResult.ok, replyText }
      },
      onCanonicalSessionCreated: sessionId => {
        this.pinCanonicalFrontConsciousness(sessionId)
        const canonical = this.deliveryStore.getCanonicalOwnerSessionBySessionId(sessionId)
        if (canonical !== undefined) {
          this.emitCanonicalSessionUpdated(canonical)
        }
      },
      onSessionClosedIdle: sessionId => {
        if (!this.active) return
        this.markContinuityHandoffFlushed(sessionId)
        if (!this.acceptingAdmissions) return
        this.schedulePostTurnContinuityCheckBySession(sessionId)
      },
      notifications: binding => {
        const seenIds = new Set<string>()
        const records = []
        for (const candidate of this.webBindingsForSession(binding)) {
          for (const record of this.deliveryStore.listOutbox({ bindingId: candidate.id, limit: 50 })) {
            if (seenIds.has(record.id)) continue
            seenIds.add(record.id)
            if ((record.status === 'accepted' || record.status === 'delivered')
              // Acknowledged notices stay listed until read; withdrawal only gates the send attempt.
              && record.intent.metadata?.['dsh.native-notice'] === 'v1'
              && this.#notificationGuard(record, { withdrawal: false }) === undefined) {
              records.push(record)
            }
          }
        }
        return records.map(record => ({
          id: record.id,
          text: record.intent.text,
          createdAt: record.createdAt,
          status: record.status === 'delivered' ? 'delivered' as const : 'accepted' as const,
          ...(record.intent.attachment === undefined ? {} : {
            attachment: Object.freeze({
              kind: record.intent.attachment.kind,
              name: record.intent.attachment.name,
              mediaType: record.intent.attachment.mediaType,
              text: record.intent.attachment.text,
              sha256: record.intent.attachment.sha256,
            }),
          }),
        }))
      },
      acknowledgeNotices: (binding, ids, status) => {
        // Validate the whole batch against this binding and the exact send-path
        // guard before writing anything: one foreign/forged/expired id, drifted
        // owner/binding/route/policy or withdrawn notice rejects the batch with
        // zero receipts.
        const byId = new Map<string, OutboxRecord>()
        for (const candidate of this.webBindingsForSession(binding)) {
          for (const record of this.deliveryStore.listOutbox({ bindingId: candidate.id, limit: 100 })) {
            byId.set(record.id, record)
          }
        }
        const targets = ids.map(id => {
          const record = byId.get(id)
          if (record === undefined || record.intent.metadata?.['dsh.native-notice'] !== 'v1'
            || (record.status !== 'accepted' && record.status !== 'delivered' && record.status !== 'read')
            || record.providerMessageId === undefined) {
            throw new Error('assistant-delivery: native notice acknowledgement is invalid')
          }
          // Re-run the exact send-path guard: expiry, owner/binding version or
          // generation drift, route/policy change and withdrawal all fail closed
          // before any receipt is written. withdrawal:true is required so a
          // withdrawn notice cannot be acknowledged after it was sent.
          const refused = this.#nativeNoticeGuard(record.intent, { withdrawal: true })
          if (refused !== undefined) throw new Error(`assistant-delivery: native notice acknowledgement is ${refused.failureCode}`)
          return record
        })
        const rank = { accepted: 1, delivered: 2, read: 3 } as const
        for (const record of targets) {
          // A late lower-rank ack is a no-op: it must not append a stale receipt
          // after read/delivered nor downgrade the outbox state.
          if (rank[status] <= rank[record.status as keyof typeof rank]) continue
          try {
            this.deliveryStore.recordReceipt({ channel: record.intent.target.conversation.channel, account: record.intent.target.conversation.account,
              providerMessageId: record.providerMessageId!, status, occurredAt: Date.now() })
          } catch (error) {
            // The web client re-acks every rendered notice. A repeat with a new
            // timestamp is an idempotent no-op, not a client error; other
            // storage failures still propagate.
            if (!(error instanceof DeliveryStoreError) || error.code !== 'idempotency-conflict') throw error
          }
        }
        return Object.freeze({ acknowledged: targets.length })
      },
    }, config)
    this.nativeWebOwner = access
    this.nativeWebBound = true
    const noticeAdapter: DeliveryAdapter = {
      channel: 'web', account: config.principal.account,
      capabilities: Object.freeze({ reconcileUnknownSend: true, receipts: [], formats: ['plain', 'approval'] as const, textAttachments: true }),
      async start() {},
      send: async (intent) => {
        if (intent.format === 'approval') {
          const refused = this.#webApprovalGuard(intent)
          if (refused !== undefined) return refused
          return { outcome: 'accepted', providerMessageId: this.#webApprovalProviderId(intent) }
        }
        // Pass the guard verdict through: a withdrawal-unavailable hold must stay retryable.
        const refused = this.#nativeNoticeGuard(intent)
        if (refused !== undefined) return refused
        return { outcome: 'accepted', providerMessageId: this.#notificationProviderId(intent) }
      },
      reconcileUnknownSend: async (record) => {
        if (record.intent.format === 'approval') {
          return this.#webApprovalGuard(record.intent)
            ?? { outcome: 'accepted', providerMessageId: this.#webApprovalProviderId(record.intent) }
        }
        if (record.intent.metadata?.['dsh.native-notice'] !== 'v1') return { outcome: 'not-sent', failureCode: 'native-notice-invalid', retryable: false }
        return this.#notificationGuard(record) ?? { outcome: 'accepted', providerMessageId: this.#notificationProviderId(record.intent) }
      },
    }
    ctx.effect(() => {
      const canTrackPending = !this.registry.isStopped()
        && this.registry.get(noticeAdapter.channel, noticeAdapter.account) === undefined
        && !this.registry.isStarting(noticeAdapter.channel, noticeAdapter.account)
      if (canTrackPending) this.nativeWebNoticeAdapter = noticeAdapter
      const registration = this.registry.register(noticeAdapter)
      void registration.catch(() => {
        if (this.nativeWebNoticeAdapter === noticeAdapter) this.nativeWebNoticeAdapter = undefined
        ctx.logger.warn('assistant-delivery: native Web notification adapter registration failed')
      })
      return async () => {
        if (this.nativeWebNoticeAdapter === noticeAdapter) this.nativeWebNoticeAdapter = undefined
        try { const remove = await registration; await remove() } catch { /* Registration failure is already reported; there is no adapter to remove. */ }
      }
    }, 'assistant-delivery.native-web-notices')
    runtime.ctx.effect(() => () => access.dispose(), 'assistant-delivery.native-web-runtime')
    return access
  }

  /** Host-only proof of a single live native tool call in the exact claimed owner Inbox. */
  inspectOwnerForegroundToolCall(input: Readonly<{
    agent: Agent; authorityId: string; callId: string; toolName: string; argumentsJson: string
  }>): Readonly<ForegroundToolCallAttestation> | undefined {
    if (!input || typeof input !== 'object'
      || typeof input.authorityId !== 'string' || input.authorityId.length === 0
      || typeof input.callId !== 'string' || input.callId.length === 0
      || typeof input.toolName !== 'string' || input.toolName.length === 0
      || typeof input.argumentsJson !== 'string'
      || Buffer.byteLength(input.authorityId) > toolApprovalIdentityBytes
      || Buffer.byteLength(input.callId) > toolApprovalIdentityBytes
      || Buffer.byteLength(input.toolName) > toolApprovalIdentityBytes
      || Buffer.byteLength(input.argumentsJson) > toolApprovalArgumentBytes) return undefined
    const route = this.validateOwnerAgentForRoute(input.agent, input.authorityId)
    if (route === undefined) return undefined
    const turn = this.currentPreferenceTurn(input.agent)
    if (turn === undefined || turn.principalId !== route.principalId
      || turn.principalLineage.principalRecordId !== route.principalRecordId
      || turn.principalLineage.principalVersion !== route.principalVersion
      || turn.scope.workspace !== route.workspace || turn.scope.preset !== route.agentPreset
      || turn.bindingVersion !== route.bindingVersion
      || turn.sessionId !== String(input.agent.session.id)) return undefined
    const task = this.deliveryStore.inspectPendingForegroundToolTask({
      inboxId: turn.sourceInboxId, sessionId: turn.sessionId, scope: turn.scope,
      owner: turn.principalLineage,
      binding: { id: turn.bindingId, version: turn.bindingVersion, generation: route.generation },
    })
    if (task === undefined) return undefined
    const call = inspectUnsettledNativeCall(input.agent.session.snapshotEvents(), turn.turn,
      input.callId, input.toolName, input.argumentsJson)
    if (call === undefined || this.deliveryStore.inspectPendingForegroundToolTask({ inboxId: task.inboxId,
      sessionId: task.sessionId, scope: task.scope, owner: task.owner, binding: task.binding }) === undefined) return undefined
    return Object.freeze({ protocol: 'assistant-delivery/foreground-tool-call/v1' as const, task,
      turn: turn.turn, call })
  }

  /** Read-only pages of this exact live owner's persisted human input. Callers
   * cannot select an Inbox, path, owner, or replacement text through this API. */
  readOwnerForegroundToolInput(input: Readonly<{
    agent: Agent; authorityId: string; callId: string; toolName: string; argumentsJson: string
    offset?: number; maxBytes?: number
  }>): Readonly<OwnerForegroundToolInput> | undefined {
    if (!input || typeof input !== 'object' || Reflect.ownKeys(input).some(key => typeof key !== 'string'
      || !['agent', 'authorityId', 'callId', 'toolName', 'argumentsJson', 'offset', 'maxBytes'].includes(key))) return undefined
    const attestation = this.inspectOwnerForegroundToolCall(input)
    if (attestation === undefined) return undefined
    const page = this.deliveryStore.readPendingForegroundToolInput({ task: attestation.task,
      ...(input.offset === undefined ? {} : { offset: input.offset }), ...(input.maxBytes === undefined ? {} : { maxBytes: input.maxBytes }) })
    if (page === undefined) return undefined
    const current = this.inspectOwnerForegroundToolCall(input)
    if (current === undefined || acceptanceCanonicalJson(current) !== acceptanceCanonicalJson(attestation)) return undefined
    return Object.freeze({ protocol: 'assistant-delivery/foreground-tool-input/v1' as const,
      attestation, ...page })
  }

  /**
   * The live caller's unique configured owner route. A caller never names a
   * route here: zero matching routes (anonymous, unconfigured, or failed
   * revalidation) and more than one matching route (ambiguous owner authority)
   * both fail closed.
   */
  private ownerRouteForAgent(agent: Agent): string | undefined {
    if (!this.active || typeof agent !== 'object' || agent === null || agent.session === undefined) return undefined
    let resolved: string | undefined
    try {
      for (const authorityId of this.ownerRoutes.keys()) {
        if (this.validateOwnerAgentForRoute(agent, authorityId) === undefined) continue
        if (resolved !== undefined) return undefined
        resolved = authorityId
      }
    } catch { return undefined }
    return resolved
  }

  /** Host-only proof resolved from the caller Agent's unique live owner route. */
  inspectOwnerForegroundToolCallForAgent(agent: Agent, input: Readonly<{
    callId: string; toolName: string; argumentsJson: string
  }>): Readonly<ForegroundToolCallAttestation> | undefined {
    if (!input || typeof input !== 'object' || Reflect.ownKeys(input).some(key => typeof key !== 'string'
      || !['callId', 'toolName', 'argumentsJson'].includes(key))) return undefined
    const authorityId = this.ownerRouteForAgent(agent)
    if (authorityId === undefined) return undefined
    return this.inspectOwnerForegroundToolCall({ agent, authorityId, callId: input.callId,
      toolName: input.toolName, argumentsJson: input.argumentsJson })
  }

  /** Read-only human-input pages resolved from the caller Agent's unique live
   * owner route; the caller cannot select an Inbox, route, owner or replacement text. */
  readOwnerForegroundToolInputForAgent(agent: Agent, input: Readonly<{
    callId: string; toolName: string; argumentsJson: string; offset?: number; maxBytes?: number
  }>): Readonly<OwnerForegroundToolInput> | undefined {
    if (!input || typeof input !== 'object' || Reflect.ownKeys(input).some(key => typeof key !== 'string'
      || !['callId', 'toolName', 'argumentsJson', 'offset', 'maxBytes'].includes(key))) return undefined
    const authorityId = this.ownerRouteForAgent(agent)
    if (authorityId === undefined) return undefined
    return this.readOwnerForegroundToolInput({ agent, authorityId, callId: input.callId,
      toolName: input.toolName, argumentsJson: input.argumentsJson,
      ...(input.offset === undefined ? {} : { offset: input.offset }),
      ...(input.maxBytes === undefined ? {} : { maxBytes: input.maxBytes }) })
  }

  /** Host-only, read-only source proof for an owner's live memory or wiki tool call. */
  inspectOwnerRequestedChange(
    execution: ToolExecution,
    input: { sourceId: string },
  ): Readonly<{ route: ApprovalDispatchRouteV2; text: string; receiptDigest: string }> | undefined {
    if (!this.active || !execution || typeof execution !== 'object'
      || !input || typeof input.sourceId !== 'string'
      || !/^[A-Za-z0-9][A-Za-z0-9._:-]{0,255}$/u.test(input.sourceId)
      || (execution.name !== 'memory_manage' && execution.name !== 'wiki_upsert')
      || typeof execution.callId !== 'string' || typeof execution.rootCallId !== 'string'
      || execution.agent === undefined || typeof execution.signal?.aborted !== 'boolean'
      || execution.signal.aborted
      || execution.parent !== undefined
      || String(execution.rootCallId) !== String(execution.callId)) return undefined
    const argumentsJson = serializeCodeDispatchArguments(execution.arguments)
    if (argumentsJson === undefined) return undefined
    const agent = execution.agent
    const agents = this.context.get('agents')
    const sessions = this.context.get('sessions')
    if (agents === undefined || sessions === undefined
      || typeof agent.session !== 'object' || agent.session === null
      || String(agent.id) !== String(agent.session.id)
      || agents.get(agent.id) !== agent || sessions.get(agent.id) !== agent.session) return undefined
    const turn = this.currentPreferenceTurn(agent)
    if (turn === undefined) return undefined
    const binding = this.deliveryStore.getBinding(turn.bindingId)
    if (binding?.status !== 'active' || binding.sessionId !== turn.sessionId
      || binding.version !== turn.bindingVersion) return undefined
    const task = this.deliveryStore.inspectPendingForegroundToolTask({
      inboxId: turn.sourceInboxId, sessionId: turn.sessionId, scope: turn.scope,
      owner: turn.principalLineage,
      binding: { id: turn.bindingId, version: turn.bindingVersion, generation: binding.generation },
    })
    if (task === undefined) return undefined
    const call = inspectUnsettledNativeCall(agent.session.snapshotEvents(), turn.turn,
      String(execution.callId), execution.name, argumentsJson, ownerRequestedChangeArgumentBytes)
    if (call === undefined) return undefined
    const inbox = this.deliveryStore.getInbox(task.inboxId)
    if (inbox?.status !== 'claimed' || inbox.bindingId !== task.binding.id
      || inbox.envelope.kind !== 'text' || inbox.envelope.text.trim().length === 0
      || inbox.envelope.eventId !== turn.sourceEventId) return undefined
    let route: ApprovalDispatchRouteV2
    try { route = this.prepareAgentApproval(agent, input) }
    catch (error) {
      if (error instanceof AssistantDeliveryError && error.code === 'missing-binding') return undefined
      throw error
    }
    if (route.bindingId !== task.binding.id
      || route.bindingVersion !== task.binding.version
      || route.bindingGeneration !== task.binding.generation
      || route.principalRecordId !== task.owner.principalRecordId
      || route.principalVersion !== task.owner.principalVersion
      || route.principal !== turn.principalId
      || route.workspace !== turn.scope.workspace
      || agents.get(agent.id) !== agent || sessions.get(agent.id) !== agent.session
      || this.currentPreferenceTurn(agent) !== turn
      || this.deliveryStore.inspectPendingForegroundToolTask({ inboxId: task.inboxId,
        sessionId: task.sessionId, scope: task.scope, owner: task.owner,
        binding: task.binding }) === undefined
      || inspectUnsettledNativeCall(agent.session.snapshotEvents(), turn.turn,
        String(execution.callId), execution.name, argumentsJson,
        ownerRequestedChangeArgumentBytes) === undefined) return undefined
    const receiptDigest = createHash('sha256').update(JSON.stringify([
      'assistant-delivery/owner-requested-change/v1', route.principalRecordId,
      route.principalVersion, route.bindingId, route.bindingVersion,
      route.bindingGeneration, route.sourceId, inbox.id, inbox.envelopeHash, task.sessionId,
      turn.turn, call.eventSeq, call.eventDigest, call.id, call.toolName, call.argumentsDigest,
    ])).digest('hex')
    return Object.freeze({ route, text: inbox.envelope.text, receiptDigest })
  }

  currentPreferenceTurn(agent: Agent): Readonly<DeliveryPreferenceTurnAttestation> | undefined {
    this.assertActive()
    const attestation = this.preferenceTurns.get(agent)
    if (attestation === undefined
      || String(agent.session.id) !== attestation.sessionId
      || agent.session.header.cwd !== attestation.scope.workspace
      || agent.session.header.agentPreset !== attestation.scope.preset) return undefined
    const binding = this.deliveryStore.getBinding(attestation.bindingId)
    const inbox = this.deliveryStore.getInbox(attestation.sourceInboxId)
    const lineage = binding === undefined ? undefined : this.ownerLineageForBinding(binding)
    if (binding?.status !== 'active' || binding.version !== attestation.bindingVersion
      || binding.sessionId !== attestation.sessionId
      || inbox?.status !== 'claimed' || inbox.bindingId !== binding.id
      || inbox.envelope.eventId !== attestation.sourceEventId
      || lineage?.principalRecordId !== attestation.principalLineage.principalRecordId
      || lineage?.principalVersion !== attestation.principalLineage.principalVersion
      || !this.isOwnerFeedbackController(binding, inbox.envelope)) return undefined
    const started = agent.session.snapshotEvents().some(event =>
      event.type === 'turn/start' && event.data.turn === attestation.turn)
    const ended = agent.session.snapshotEvents().some(event =>
      event.type === 'turn/end' && event.data.turn === attestation.turn)
    return started && !ended ? attestation : undefined
  }

  preferencePrincipalForAgent(
    agent: Agent,
  ): Readonly<DeliveryPreferencePrincipalAttestation> | undefined {
    this.assertActive()
    const sessionId = String(agent.session.id)
    const resolved = this.deliveryStore.getPreferencePrincipalForSession({
      sessionId, workspace: agent.session.header.cwd, preset: agent.session.header.agentPreset,
    })
    if (resolved === undefined) return undefined
    const { binding, principal } = resolved
    return Object.freeze({
      scope: Object.freeze({ workspace: binding.workspace, preset: binding.agentPreset }),
      principalId: externalPrincipalId(binding.principal),
      principalLineage: Object.freeze({
        principalRecordId: principal.id,
        principalVersion: principal.version,
      }),
      bindingId: binding.id,
      bindingVersion: binding.version,
      bindingGeneration: binding.generation,
      sessionId,
    })
  }

  private capturePreferenceTurn(agent: Agent, sourceInput: unknown, turnInput: unknown): void {
    if (!this.active || typeof sourceInput !== 'object' || sourceInput === null
      || !Number.isSafeInteger(turnInput) || (turnInput as number) < 0) return
    const source = sourceInput as { kind?: unknown; channel?: unknown; account?: unknown; eventId?: unknown }
    if (source.kind !== 'delivery' || typeof source.channel !== 'string'
      || typeof source.account !== 'string' || typeof source.eventId !== 'string') return
    const sessionId = String(agent.session.id)
    const binding = this.deliveryStore.getBindingBySession(sessionId)
    const inbox = this.deliveryStore.getInboxByProviderEvent(source.channel, source.account, source.eventId)
    const lineage = binding === undefined ? undefined : this.ownerLineageForBinding(binding)
    if (binding?.status !== 'active' || inbox?.status !== 'claimed' || inbox.bindingId !== binding.id
      || binding.sessionId !== sessionId || binding.workspace !== agent.session.header.cwd
      || binding.agentPreset !== agent.session.header.agentPreset
      || lineage === undefined
      || !this.isOwnerFeedbackController(binding, inbox.envelope)) return
    this.preferenceTurns.set(agent, Object.freeze({
      scope: Object.freeze({ workspace: binding.workspace, preset: binding.agentPreset }),
      principalId: externalPrincipalId(binding.principal),
      principalLineage: lineage,
      bindingId: binding.id,
      bindingVersion: binding.version,
      sessionId,
      sourceEventId: source.eventId,
      sourceInboxId: inbox.id,
      turn: turnInput as number,
    }))
  }

  trustedPreferenceProducerGeneration(): string {
    this.assertActive()
    return this.preferenceProducerGeneration
  }

  /** Exact process-local Preference owner registration; copied or self-asserted sinks fail. */
  registerTrustedPreferenceSink(
    registration: Readonly<DeliveryPreferenceRegistration>,
  ): () => void {
    this.assertActive()
    if (registration.protocol !== DELIVERY_PREFERENCE_PROJECTION_PROTOCOL
      || registration.producer !== 'preference-learning'
      || registration.generation !== this.preferenceProducerGeneration
      || typeof registration.append !== 'function'
      || (registration.appendSynchronously !== undefined
        && typeof registration.appendSynchronously !== 'function')
      || !registrationOwnedByPreference(registration)) {
      throw new AssistantDeliveryError('runtime-conflict', 'trusted Preference registration is invalid')
    }
    if (this.preferenceFeedbackSink !== undefined) {
      if (this.preferenceFeedbackSink.registration === registration) {
        return this.preferenceFeedbackSink.dispose
      }
      throw new AssistantDeliveryError('runtime-conflict', 'trusted Preference sink is already registered')
    }
    const token = Symbol('assistant-delivery.trusted-preference')
    let active = true
    const dispose = () => {
      if (!active) return
      active = false
      if (this.preferenceFeedbackSink?.token === token) this.preferenceFeedbackSink = undefined
    }
    this.preferenceFeedbackSink = Object.freeze({ token, registration, dispose })
    this.deliveryStore.requeuePreferenceProjections()
    void this.drainPreferenceProjections()
    return dispose
  }

  trustedEvaluationProducerGeneration(): string {
    this.assertActive()
    return this.evaluationProducerGeneration
  }

  registerTrustedDeliveryEvaluationSink(
    registration: Readonly<TrustedDeliveryEvaluationRegistration>,
  ): () => void {
    this.assertActive()
    if (registration.protocol !== TRUSTED_EVALUATION_PRODUCER_PROTOCOL
      || registration.producer !== 'assistant-delivery'
      || registration.generation !== this.evaluationProducerGeneration
      || typeof registration.issueCapability !== 'function'
      || typeof registration.append !== 'function'
      || !registrationOwnedByEvaluation(registration)) {
      throw new AssistantDeliveryError('runtime-conflict', 'trusted Evaluation registration is invalid')
    }
    if (this.evaluationSink !== undefined) {
      throw new AssistantDeliveryError('runtime-conflict', 'trusted Evaluation sink is already registered')
    }
    const token = Symbol('assistant-delivery.trusted-evaluation')
    this.evaluationSink = Object.freeze({ token, registration })
    void this.drainNaturalObjectiveIntents()
    void this.drainWorkItemFeedback().catch(() => { /* durable feedback retries */ })
    let active = true
    return () => {
      if (!active) return
      active = false
      if (this.evaluationSink?.token === token) this.evaluationSink = undefined
    }
  }

  /**
   * Register Growth's exact private sink. Replaying current is deliberately
   * queued after this method returns so a registration receipt can never be
   * confused with synchronous projection success.
   */
  registerWorkflowTraceSink(input: Readonly<{
    contractVersion: 1
    sink: WorkflowTraceSink
  }>): GrowthWorkflowTraceSourceRegistration {
    this.assertActive()
    if (typeof input !== 'object' || input === null
      || Object.keys(input).sort().join(',') !== 'contractVersion,sink'
      || input.contractVersion !== ASSISTANT_GROWTH_CONTRACT_VERSION
      || typeof input.sink !== 'object' || input.sink === null
      || typeof input.sink.projectWorkflowTraceRevision !== 'function') {
      throw new AssistantDeliveryError('runtime-conflict', 'workflow trace sink registration is invalid')
    }
    if (this.workflowTraceSink !== undefined) {
      throw new AssistantDeliveryError('runtime-conflict', 'workflow trace sink is already registered')
    }
    const token = Symbol('assistant-delivery.workflow-trace')
    this.workflowTraceSink = Object.freeze({ token, sink: input.sink })
    const source = this.deliveryStore.workflowTraceSourceAttestation()
    let registered = true
    const receipt = Object.freeze({
      contractVersion: ASSISTANT_GROWTH_CONTRACT_VERSION,
      ...source,
      dispose: () => {
        if (!registered) return
        registered = false
        if (this.workflowTraceSink?.token === token) this.workflowTraceSink = undefined
      },
    }) satisfies GrowthWorkflowTraceSourceRegistration
    queueMicrotask(() => {
      if (!this.active || this.workflowTraceSink?.token !== token) return
      this.deliveryStore.requeueCurrentWorkflowTraces()
      void this.drainWorkflowTraces()
    })
    return receipt
  }

  registerOwnerSelfIterationHandler(
    handler: OwnerSelfIterationControlHandler,
  ): () => void {
    this.assertActive()
    if (typeof handler !== 'function') {
      throw new AssistantDeliveryError('runtime-conflict', 'owner self-iteration control handler is invalid')
    }
    if (this.ownerSelfIterationHandler !== undefined) {
      if (this.ownerSelfIterationHandler.handler === handler) {
        return this.ownerSelfIterationHandler.dispose
      }
      throw new AssistantDeliveryError('runtime-conflict', 'owner self-iteration control handler is already registered')
    }
    const token = Symbol('assistant-delivery.owner-self-iteration')
    let active = true
    const dispose = () => {
      if (!active) return
      active = false
      if (this.ownerSelfIterationHandler?.token === token) this.ownerSelfIterationHandler = undefined
    }
    this.ownerSelfIterationHandler = Object.freeze({ token, handler, dispose })
    return dispose
  }

  resolveWorkflowAutomationTemplate(input: Readonly<{
    contractVersion: 1
    template: Readonly<WorkflowAutomationTemplate>
    scope: Readonly<WorkflowScope>
    ownerBindingId: string
  }>): Readonly<ResolvedWorkflowAutomationTemplate> {
    this.assertActive()
    if (typeof input !== 'object' || input === null
      || Object.keys(input).sort().join(',') !== 'contractVersion,ownerBindingId,scope,template'
      || input.contractVersion !== ASSISTANT_GROWTH_CONTRACT_VERSION
      || typeof input.ownerBindingId !== 'string') {
      throw new AssistantDeliveryError('runtime-conflict', 'workflow template resolution request is invalid')
    }
    const template = validateWorkflowAutomationTemplate(input.template)
    const scope = validateWorkflowScope(input.scope)
    const stored = this.deliveryStore.getWorkflowAutomationTemplate(template)
    const binding = this.deliveryStore.getBinding(input.ownerBindingId)
    const owner = binding === undefined ? undefined : this.deliveryStore.getPrincipal(binding.principal)
    const principalId = binding === undefined ? undefined : externalPrincipalId(binding.principal)
    if (stored === undefined || stored.status !== 'active'
      || stored.resolved.ownerBindingId !== input.ownerBindingId
      || stored.resolved.scope.workspace !== scope.workspace
      || stored.resolved.scope.preset !== scope.preset
      || binding?.status !== 'active' || binding.workspace !== scope.workspace
      || binding.agentPreset !== scope.preset || owner?.status !== 'active' || owner.role !== 'owner'
      || stored.review.bindingId !== binding.id
      || stored.review.bindingVersion !== binding.version
      || stored.review.bindingGeneration !== binding.generation
      || stored.review.principalId !== owner.id
      || stored.resolved.principalId !== principalId) {
      throw new AssistantDeliveryError('missing-binding', 'workflow template owner review is stale')
    }
    const decision = this.policy.authorize({
      subject: { kind: 'background', id: 'assistant-growth-experiments',
        workspace: scope.workspace, principal: externalPrincipalId(binding.principal) },
      action: 'inspect',
      resource: { kind: 'evolution', id: `workflow-template:${template.templateRef}` },
      context: { initiator: 'background' },
    }, { idempotencyKey: `workflow-template-resolve:${template.templateDigest}:${binding.version}` })
    if (decision.effect !== 'allow') throw policyDenied(decision)
    // Policy evaluation is not a lock. Re-read the mutable route immediately
    // before returning private prompt material.
    const currentBinding = this.deliveryStore.getBinding(binding.id)
    const currentOwner = currentBinding === undefined
      ? undefined
      : this.deliveryStore.getPrincipal(currentBinding.principal)
    const currentTemplate = this.deliveryStore.getWorkflowAutomationTemplate(template)
    if (currentBinding?.status !== 'active' || currentBinding.version !== binding.version
      || currentBinding.generation !== binding.generation
      || currentOwner?.status !== 'active' || currentOwner.role !== 'owner'
      || currentTemplate?.status !== 'active' || currentTemplate.version !== stored.version
      || currentTemplate.review.bindingId !== currentBinding.id
      || currentTemplate.review.bindingVersion !== currentBinding.version
      || currentTemplate.review.bindingGeneration !== currentBinding.generation
      || currentTemplate.review.principalId !== currentOwner.id
      || currentTemplate.resolved.principalId !== externalPrincipalId(currentBinding.principal)) {
      throw new AssistantDeliveryError('missing-binding', 'workflow template authority changed during resolution')
    }
    return validateResolvedWorkflowAutomationTemplate(currentTemplate.resolved)
  }

  /**
   * Host-only bridge from one exact reviewed workflow template to a v2 Policy
   * approval route. This method is not registered as an Agent tool.
   */
  prepareWorkflowApproval(input: Readonly<{
    sourceId: string
    contractVersion: 1
    template: Readonly<WorkflowAutomationTemplate>
    scope: Readonly<WorkflowScope>
    ownerBindingId: string
  }>): ApprovalDispatchRouteV2 {
    this.assertActive()
    if (typeof input !== 'object' || input === null
      || Object.keys(input).sort().join(',') !== 'contractVersion,ownerBindingId,scope,sourceId,template') {
      throw new AssistantDeliveryError('runtime-conflict', 'workflow approval route request is invalid')
    }
    const sourceId = canonicalBackgroundSourceId(input.sourceId)
    const resolved = this.resolveWorkflowAutomationTemplate({
      contractVersion: input.contractVersion,
      template: input.template,
      scope: input.scope,
      ownerBindingId: input.ownerBindingId,
    })
    const route = this.deliveryStore.resolveApprovalRouteByBinding({
      sourceId,
      bindingId: resolved.ownerBindingId,
      scope: resolved.scope,
      principalId: resolved.principalId,
    })
    if (route === undefined) {
      throw new AssistantDeliveryError('missing-binding', 'workflow approval owner route changed')
    }
    return route
  }

  /**
   * Host-only owner-anchored workflow learning bridge. This method is not
   * registered as an Agent tool (same Host seam as prepareWorkflowApproval):
   * only the opt-in growth driver invokes it, and only with a locator plus one
   * bounded-wake authority. Delivery itself re-fetches both the verified Goals
   * source and the owner-run-trace proof, so the caller can never supply the
   * objective, steps, acceptance verdict or proof digest — a spoofed driver
   * learns nothing. A goal that does not honestly reduce to the single
   * no-tool `assistant.agent-turn` step is returned as `abstained` with zero
   * writes; the trace is projected through the existing outbox/drain chain.
   */
  async commitOwnerAnchoredWorkflowTrace(input: Readonly<{
    locator: OwnerGoalExecutionSnapshotInput
    authority: OwnerAnchoredWorkflowAuthority
  }>): Promise<CommitOwnerAnchoredWorkflowTraceServiceResult> {
    this.assertActive()
    if (typeof input !== 'object' || input === null
      || !isOwnerGoalSnapshotLocator(input.locator)
      || typeof input.authority !== 'object' || input.authority === null
      || typeof (input.authority as { assertCurrent?: unknown }).assertCurrent !== 'function') {
      throw new AssistantDeliveryError('runtime-conflict', 'owner-anchored workflow commit request is invalid')
    }
    const { locator, authority } = input
    authority.assertCurrent()
    if (authority.ownerRouteId !== locator.ownerRouteId
      || authority.scope.principalId !== locator.principalId
      || authority.scope.workspace !== locator.workspace
      || authority.scope.preset !== locator.preset) {
      throw new AssistantDeliveryError('policy-denied', 'owner-anchored workflow authority scope does not match its locator')
    }
    const goals = this.ctx.get('assistantGoals' as never, false) as unknown
    if (!isOwnerAnchoredGoalsCapability(goals)) {
      throw new AssistantDeliveryError('runtime-unavailable', 'owner-anchored workflow goals evidence is unavailable')
    }
    let source: VerifiedWorkflowSource
    try {
      source = await goals.inspectOwnerVerifiedWorkflowSource(locator)
    } catch (error) {
      if ((error as { code?: unknown })?.code === 'unavailable') {
        throw new AssistantDeliveryError('runtime-unavailable', 'owner-anchored workflow goals observation is unavailable')
      }
      throw new AssistantDeliveryError('missing-binding', 'owner-anchored workflow verified source is not available')
    }
    let proof: OwnerGoalRunProof
    try {
      proof = await goals.inspectOwnerGoalRunProof({ ...locator, runId: source.runId })
    } catch (error) {
      if (/unavailable/u.test(error instanceof Error ? error.message : '')) {
        throw new AssistantDeliveryError('runtime-unavailable', 'owner-anchored workflow run proof is unavailable')
      }
      throw new AssistantDeliveryError('missing-binding', 'owner-anchored workflow run proof is not available')
    }
    // Re-anchor after every await: the bounded-wake authority and the live
    // owner route must still be the same generation the driver was minted for.
    authority.assertCurrent()
    const route = this.resolveOwnerRoute(locator.ownerRouteId)
    if (externalPrincipalId(route.binding.principal) !== locator.principalId
      || route.binding.workspace !== locator.workspace
      || route.binding.agentPreset !== locator.preset) {
      throw new AssistantDeliveryError('missing-binding', 'owner-anchored workflow locator does not match the live owner route')
    }
    const failedObservations = source.failedObservations ?? []
    const proofSucceeded = proof.steps.filter(step => step.outcome === 'succeeded')
    const proofFailed = proof.steps.filter(step => step.outcome === 'failed')
    // The reduction decision below must cover exactly the settled calls the
    // trusted run-proof digest covers; a mismatch fails closed.
    if (source.scope.principalId !== locator.principalId
      || source.scope.workspace !== locator.workspace || source.scope.preset !== locator.preset
      || source.goal.id !== locator.goalId || source.goal.sessionId !== locator.sessionId
      || proof.runId !== source.runId || proof.turn !== source.turn
      || proof.definitionDigest !== source.goal.definition.digest
      || !/^[a-f0-9]{64}$/u.test(proof.traceDigest)
      || proofSucceeded.length !== source.steps.length
      || proofFailed.length !== failedObservations.length
      || JSON.stringify(proofSucceeded.map(step => `${step.id}:${step.name}`).sort())
        !== JSON.stringify(source.steps.map(step => `${step.id}:${step.toolName}`).sort())
      || JSON.stringify(proofFailed.map(step => step.id).sort())
        !== JSON.stringify(failedObservations.map(step => step.id).sort())) {
      throw new AssistantDeliveryError('missing-binding', 'owner-anchored workflow evidence does not match its locator')
    }
    const committed = this.deliveryStore.commitOwnerAnchoredWorkflowTrace({
      binding: route.binding,
      ownerRouteId: route.authorityId,
      scope: { workspace: locator.workspace, preset: locator.preset },
      goal: source.goal,
      runId: source.runId,
      turn: source.turn,
      acceptance: {
        contractId: source.acceptance.contractId,
        receiptDigest: source.acceptance.receiptDigest,
        verifiedAt: source.acceptance.verifiedAt,
        validUntil: source.acceptance.validUntil,
      },
      steps: source.steps.map(step => Object.freeze({ id: step.id, toolName: step.toolName })),
      ...(failedObservations.length === 0 ? {} : { failedObservations }),
      ownerRunTraceDigest: proof.traceDigest,
    })
    if (committed.outcome === 'trace-recorded') await this.drainWorkflowTraces()
    return committed
  }

  /**
   * Host-only, content-free route minting seam for Preference promotion.
   * No binding id is accepted from the caller; Delivery resolves the unique
   * current binding from the exact owner lineage and generation.
   */
  prepareOwnerApprovalForPreference(
    input: Readonly<OwnerApprovalForPreferenceInput>,
  ): OwnerApprovalForPreferenceResult {
    this.assertActive()
    if (typeof input !== 'object' || input === null || Array.isArray(input)
      || Object.keys(input).sort().join(',')
        !== 'ownerGeneration,principalId,principalLineage,scope,sourceId'
      || typeof input.scope !== 'object' || input.scope === null || Array.isArray(input.scope)
      || Object.keys(input.scope).sort().join(',') !== 'preset,workspace'
      || typeof input.principalLineage !== 'object' || input.principalLineage === null
      || Array.isArray(input.principalLineage)
      || Object.keys(input.principalLineage).sort().join(',') !== 'principalRecordId,principalVersion') {
      throw new AssistantDeliveryError('runtime-conflict', 'preference approval owner authority is invalid')
    }
    try {
      const route = this.deliveryStore.resolveOwnerApprovalForPreference(input)
      return route ?? Object.freeze({ kind: 'stale-owner' as const })
    } catch (error) {
      if (error instanceof DeliveryStoreError && error.code === 'invalid-binding') {
        throw new AssistantDeliveryError('runtime-conflict', 'preference approval owner authority is invalid')
      }
      throw error
    }
  }

  health(): ReturnType<DeliveryStore['health']> & { adapters: number } {
    this.assertActive()
    return { ...this.deliveryStore.health(), adapters: this.registry.size() }
  }

  /** Exact process-local proof for a Delivery-minted publisher registration. */
  ownsTrustedDeliveryPresentationRegistration(
    registration: Readonly<TrustedDeliveryPresentationRegistration>,
  ): boolean {
    return this.active && typeof registration === 'object' && registration !== null
      && this.activePresentationRegistrations.has(registration)
  }

  getDeliveryPresentation(presentationKey: string): StoredDeliveryPresentation | undefined {
    this.assertActive()
    return this.deliveryStore.getDeliveryPresentation(presentationKey)
  }

  private presentationBinding(
    producerId: DeliveryPresentationProducerId,
  ): DeliveryPresentationProducerBinding | undefined {
    return producerId === 'assistant-automations'
      ? this.automationPresentationBinding
      : this.evolutionPresentationBinding
  }

  private setPresentationBinding(
    producerId: DeliveryPresentationProducerId,
    binding: DeliveryPresentationProducerBinding | undefined,
  ): void {
    if (producerId === 'assistant-automations') this.automationPresentationBinding = binding
    else this.evolutionPresentationBinding = binding
  }

  private presentationProducerGeneration(producer: TrustedDeliveryPresentationProducer): string {
    let generation: unknown
    try {
      generation = producer.trustedDeliveryPresentationProducerGeneration()
    } catch {
      throw new AssistantDeliveryError('runtime-conflict', 'presentation producer generation is unavailable')
    }
    if (typeof generation !== 'string') {
      throw new AssistantDeliveryError('runtime-conflict', 'presentation producer generation is invalid')
    }
    const normalized = generation.normalize('NFC').trim()
    const hasControl = [...normalized].some(character => {
      const code = character.codePointAt(0)!
      return code <= 0x1f || code === 0x7f
    })
    if (!/^[A-Za-z0-9][A-Za-z0-9._:-]{0,255}$/u.test(normalized) || hasControl) {
      throw new AssistantDeliveryError('runtime-conflict', 'presentation producer generation is invalid')
    }
    return normalized
  }

  /**
   * Delivery owns the registration and its publish closure. The producer only
   * receives that closure after it has proven this exact in-process object is
   * its expected Delivery owner; replacement and disposal revoke it eagerly.
   */
  private bindPresentationProducer(
    producerId: DeliveryPresentationProducerId,
    producer: TrustedDeliveryPresentationProducer,
  ): () => void {
    const generation = this.presentationProducerGeneration(producer)
    const current = this.presentationBinding(producerId)
    // Cordis can expose more than one proxy object for the same service
    // instance. A producer generation is minted once per concrete producer
    // lifetime, so it is the stable instance identity across those proxies.
    // Do not issue a second publisher merely because a later inject callback
    // reached the same producer through a different proxy.
    if (current?.generation === generation) return current.dispose

    let live = true
    let registration!: Readonly<TrustedDeliveryPresentationRegistration>
    registration = Object.freeze({
      protocol: TRUSTED_DELIVERY_PRESENTATION_PRODUCER_PROTOCOL,
      producer: producerId,
      generation,
      owner: this,
      publish: (input: DeliveryPresentationUpdate): StoredDeliveryPresentation => {
        this.assertCurrentPresentationProducer(producerId, producer, generation, registration, live)
        return this.publishTrustedDeliveryPresentation(producerId, input)
      },
    }) satisfies TrustedDeliveryPresentationRegistration
    this.activePresentationRegistrations.add(registration)

    let unregister: (() => void) | undefined
    let binding!: DeliveryPresentationProducerBinding
    const dispose = () => {
      if (!live) return
      live = false
      this.activePresentationRegistrations.delete(registration)
      if (this.presentationBinding(producerId) === binding) {
        this.setPresentationBinding(producerId, undefined)
      }
      unregister?.()
    }
    binding = Object.freeze({ producerId, producer, generation, registration, dispose })
    this.setPresentationBinding(producerId, binding)
    try {
      unregister = producer.registerTrustedDeliveryPresentationSink(registration)
      if (typeof unregister !== 'function') {
        throw new AssistantDeliveryError(
          'runtime-conflict',
          'presentation producer returned no registration disposer',
        )
      }
      // A reload that swaps its generation while registering cannot inherit a
      // publisher issued to the preceding instance state.
      if (this.presentationProducerGeneration(producer) !== generation) {
        throw new AssistantDeliveryError('runtime-conflict', 'presentation producer changed during registration')
      }
    } catch (error) {
      live = false
      this.activePresentationRegistrations.delete(registration)
      if (this.presentationBinding(producerId) === binding) {
        this.setPresentationBinding(producerId, current)
      }
      try {
        unregister?.()
      } catch {
        // Registration never became live, so cleanup cannot replace the
        // original registration failure.
      }
      throw error
    }
    // Do not revoke the old producer until the replacement has accepted the
    // new publisher; a reentrant durable outbox drain then has one valid owner.
    current?.dispose()
    return dispose
  }

  private assertCurrentPresentationProducer(
    producerId: DeliveryPresentationProducerId,
    producer: TrustedDeliveryPresentationProducer,
    generation: string,
    registration: Readonly<TrustedDeliveryPresentationRegistration>,
    live: boolean,
  ): void {
    this.assertActive()
    const current = this.presentationBinding(producerId)
    if (!live || !this.activePresentationRegistrations.has(registration)
      || current?.producer !== producer || current.generation !== generation
      || current.registration !== registration
      || this.presentationProducerGeneration(producer) !== generation) {
      throw new AssistantDeliveryError('runtime-conflict', 'stale trusted presentation producer capability')
    }
  }

  private publishTrustedDeliveryPresentation(
    producerId: DeliveryPresentationProducerId,
    input: DeliveryPresentationUpdate,
  ): StoredDeliveryPresentation {
    this.assertActive()
    if (typeof input !== 'object' || input === null || Array.isArray(input)
      || typeof (input as { presentation?: unknown }).presentation !== 'object'
      || (input as { presentation?: unknown }).presentation === null
      || Array.isArray((input as { presentation?: unknown }).presentation)) {
      throw new AssistantDeliveryError('runtime-conflict', 'trusted presentation input is invalid')
    }
    const exactApproval = producerId === 'assistant-evolution'
      && input.presentation.kind === 'approval-application'
      && input.presentationKey === `approval-application:${input.presentation.policyProposalId}`
      && input.originalOutboxIdempotencyKey === `approval-card:${input.presentation.policyProposalId}`
    const incidentKey = input.presentation.kind === 'automation-incident'
      ? `automation-incident:${input.presentation.incidentId}:g${input.presentation.lifecycleGeneration}`
      : undefined
    const exactIncident = producerId === 'assistant-automations'
      && input.presentation.kind === 'automation-incident'
      && input.presentationKey === incidentKey
      && input.originalOutboxIdempotencyKey === incidentKey
      && input.revision === input.presentation.incidentRevision
    if (!exactApproval && !exactIncident) {
      throw new AssistantDeliveryError(
        'runtime-conflict',
        'presentation does not target its exact durable provider message',
      )
    }
    const stored = this.deliveryStore.publishDeliveryPresentation(input)
    void this.drainDeliveryPresentations()
    return stored
  }

  private progressAuthorized(intent: Readonly<DeliveryProgressIntent>): boolean {
    if (!this.active) return false
    const inbox = this.deliveryStore.getInboxByProviderEvent(
      intent.target.conversation.channel, intent.target.conversation.account, intent.eventId,
    )
    const binding = this.deliveryStore.getBinding(intent.bindingId)
    return inbox !== undefined && binding !== undefined && inbox.bindingId === binding.id
      && this.isInboundAuthorized(binding, inbox.envelope)
  }

  /**
   * Exact owner-configured peer bot, or `undefined`. `senderIsBot` is only the
   * provider's declaration; the allowlisted tuple is the actual authority.
   */
  private peerAgentAuthority(envelope: Readonly<InboundEnvelope>): PeerAgentAuthority | undefined {
    if (envelope.metadata?.senderIsBot !== 'true') return undefined
    return this.config.peerAgents?.find(peer =>
      peer.channel === envelope.channel && peer.account === envelope.account
      && peer.tenant === envelope.principal.tenant && peer.user === envelope.principal.user)
  }

  private isInboundAuthorized(
    binding: Readonly<ConversationBinding>,
    envelope: Readonly<InboundEnvelope>,
  ): boolean {
    if (!this.active) return false
    const current = this.deliveryStore.getBinding(binding.id)
    const active = this.deliveryStore.getActiveBinding(envelope.conversation)
    const principal = this.deliveryStore.getPrincipal(envelope.principal)
    const envelopePrincipal = externalPrincipalId(envelope.principal)
    if (current?.status !== 'active'
      || active?.id !== current.id
      || current.version !== binding.version
      || current.sessionId !== binding.sessionId
      || current.generation !== binding.generation
      || principal?.status !== 'active'
      || externalPrincipalId(current.principal) !== envelopePrincipal
      || externalPrincipalId(binding.principal) !== envelopePrincipal
      || JSON.stringify(current.conversation) !== JSON.stringify(envelope.conversation)
      || envelope.channel !== current.conversation.channel
      || envelope.account !== current.conversation.account) {
      return false
    }
    return this.policy.evaluate({
      subject: { kind: 'external', id: envelopePrincipal },
      action: 'ingest',
      resource: { kind: 'message', id: `inbound:${envelope.channel}/${envelope.account}` },
      context: { initiator: 'external' },
    }).effect === 'allow'
  }

  private isPermissionController(
    binding: Readonly<ConversationBinding>,
    envelope: Readonly<InboundEnvelope>,
  ): boolean {
    if (!this.isInboundAuthorized(binding, envelope)) return false
    const principal = this.deliveryStore.getPrincipal(binding.principal)
    if (principal?.status !== 'active' || principal.role !== 'owner') return false
    // A permission mutation and its mandatory terminal reply are one control
    // operation. Prove the exact bound Agent can reply before accepting a card
    // callback or allowing the runtime to append any permission event.
    return this.policy.evaluate({
      subject: {
        kind: 'agent',
        id: binding.agentPreset,
        workspace: binding.workspace,
        principal: externalPrincipalId(binding.principal),
      },
      action: 'reply',
      resource: { kind: 'message', id: binding.id },
      context: { initiator: 'external' },
    }).effect === 'allow'
  }

  private isOwnerFeedbackController(
    binding: Readonly<ConversationBinding>,
    envelope: Readonly<InboundEnvelope>,
    allowProcessedNatural = false,
  ): boolean {
    if (!this.isInboundAuthorized(binding, envelope)) return false
    const principal = this.deliveryStore.getPrincipal(binding.principal)
    const inbox = this.deliveryStore.getInboxByProviderEvent(
      envelope.channel,
      envelope.account,
      envelope.eventId,
    )
    if (principal?.status !== 'active' || principal.role !== 'owner'
      || (inbox?.status !== 'claimed' && !(allowProcessedNatural && (inbox?.status === 'processed' || inbox?.status === 'dead_letter')
        && inbox.envelope.kind === 'text' && this.deliveryStore.getNaturalObjectiveIntent(inbox.id)?.envelopeHash === inbox.envelopeHash))
      || inbox.bindingId !== binding.id
      || JSON.stringify(inbox.envelope) !== JSON.stringify(envelope)) {
      return false
    }
    return this.policy.evaluate({
      subject: {
        kind: 'agent',
        id: binding.agentPreset,
        workspace: binding.workspace,
        principal: externalPrincipalId(binding.principal),
      },
      action: 'reply',
      resource: { kind: 'message', id: binding.id },
      context: { initiator: 'external' },
    }).effect === 'allow'
  }

  private ownerLineageForBinding(
    binding: Readonly<ConversationBinding>,
  ): Readonly<DeliveryOwnerLineage> | undefined {
    const principal = this.deliveryStore.getPrincipal(binding.principal)
    if (principal?.status !== 'active' || principal.role !== 'owner'
      || JSON.stringify(principal.principal) !== JSON.stringify(binding.principal)) return undefined
    return Object.freeze({
      principalRecordId: principal.id,
      principalVersion: principal.version,
    })
  }

  private authorizeOwnerPreferenceFeedback(
    binding: Readonly<ConversationBinding>,
    envelope: Readonly<InboundEnvelope>,
    selections: readonly Readonly<FeedbackSignalSelection>[],
  ): {
    occurredAt: number
    principalLineage: Readonly<DeliveryOwnerLineage>
    admissionCursor: Readonly<import('./types.js').DeliveryAdmissionCursor>
    exposureTarget?: Readonly<{ sourceInboxId: string; sourceOutboxId: string }>
  } | undefined {
    if (!this.isOwnerFeedbackController(binding, envelope)
      || !Array.isArray(selections) || selections.length < 1 || selections.length > 16) return undefined
    const inbox = this.deliveryStore.getInboxByProviderEvent(
      envelope.channel,
      envelope.account,
      envelope.eventId,
    )
    if (inbox?.status !== 'claimed' || inbox.bindingId !== binding.id
      || JSON.stringify(inbox.envelope) !== JSON.stringify(envelope)) return undefined
    const principalLineage = this.ownerLineageForBinding(binding)
    if (principalLineage === undefined) return undefined
    const subject = {
      kind: 'external' as const,
      id: externalPrincipalId(binding.principal),
      workspace: binding.workspace,
    }
    const requests = selections.map(selection => ({
      selection,
      authorization: {
        subject,
        action: 'signal',
        resource: { kind: 'preference' as const, id: `${binding.agentPreset}/${selection.preferenceKey}` },
        context: { initiator: 'external' as const },
      },
    }))
    const denied = requests.find(entry => this.policy.evaluate(entry.authorization).effect !== 'allow')
    if (denied !== undefined) {
      this.policy.authorize(denied.authorization, {
        idempotencyKey: this.preferenceSignalAuthorizationKey(
          binding,
          envelope,
          denied.authorization.resource.id,
          denied.selection.candidateValue,
        ),
        auditDetails: { bindingVersion: binding.version },
      })
      return undefined
    }
    for (const { authorization, selection } of requests) {
      const decision = this.policy.authorize(authorization, {
        idempotencyKey: this.preferenceSignalAuthorizationKey(
          binding,
          envelope,
          authorization.resource.id,
          selection.candidateValue,
        ),
        auditDetails: { bindingVersion: binding.version },
      })
      if (decision.effect !== 'allow') return undefined
    }
    // Provider clocks are not authoritative. The locally persisted Inbox time
    // is bounded by the same Host clock as Preference Learning's retention gate.
    const replyTarget = envelope.metadata?.replyToProviderMessageId
    const sourceOutbox = typeof replyTarget === 'string'
      ? this.deliveryStore.getOutboxByProviderMessage(envelope.channel, envelope.account, replyTarget)
      : undefined
    const sourceEventId = sourceOutbox?.intent.replyToEventId
    const sourceInbox = sourceEventId === undefined
      ? undefined
      : this.deliveryStore.getInboxByProviderEvent(envelope.channel, envelope.account, sourceEventId)
    const exposureTarget = sourceOutbox !== undefined
      && sourceOutbox.providerMessageId === replyTarget
      && sourceOutbox.intent.bindingId === binding.id
      && sourceInbox?.status === 'processed'
      && sourceInbox.bindingId === binding.id
      && JSON.stringify(sourceOutbox.intent.target.conversation) === JSON.stringify(binding.conversation)
      && JSON.stringify(sourceOutbox.intent.target.principal) === JSON.stringify(binding.principal)
      ? Object.freeze({ sourceInboxId: sourceInbox.id, sourceOutboxId: sourceOutbox.id })
      : undefined
    return Object.freeze({
      occurredAt: inbox.receivedAt,
      principalLineage,
      admissionCursor: inbox.admissionCursor,
      ...(exposureTarget === undefined ? {} : { exposureTarget }),
    })
  }

  private preferenceSignalAuthorizationKey(
    binding: Readonly<ConversationBinding>,
    envelope: Readonly<InboundEnvelope>,
    resourceId: string,
    candidateValue: string,
  ): string {
    const digest = createHash('sha256').update('assistant-delivery-preference-authorization-v2\0')
      .update(JSON.stringify([
        binding.id,
        binding.version,
        envelope.channel,
        envelope.account,
        envelope.eventId,
        resourceId,
        candidateValue,
      ]))
      .digest('hex')
    return `delivery-pref-auth:${digest}`
  }

  private async dispatchPreferenceFeedback(
    events: readonly Readonly<DeliveryPreferenceEvent>[],
  ): Promise<'recorded' | 'unavailable' | 'unknown'> {
    this.deliveryStore.enqueuePreferenceProjection(events)
    // Preserve the Inbox admission order through the process-local sink. A
    // later owner control must not overtake an earlier projection from another
    // binding of the same owner scope.
    await this.drainPreferenceProjections()
    return 'recorded'
  }

  private async dispatchLearningCommand(
    binding: Readonly<ConversationBinding>,
    envelope: Readonly<InboundEnvelope>,
    action: DeliveryLearningControlAction,
    preferenceKey?: string,
  ): Promise<'forbidden' | 'unavailable' | 'unknown' | Readonly<DeliveryLearningControlReceipt>> {
    if (!this.isOwnerFeedbackController(binding, envelope)) return 'forbidden'
    const inbox = this.deliveryStore.getInboxByProviderEvent(
      envelope.channel,
      envelope.account,
      envelope.eventId,
    )
    if (inbox?.status !== 'claimed' || inbox.bindingId !== binding.id
      || JSON.stringify(inbox.envelope) !== JSON.stringify(envelope)) return 'forbidden'
    const principalLineage = this.ownerLineageForBinding(binding)
    if (principalLineage === undefined) return 'forbidden'
    const sink = this.preferenceFeedbackSink
    if (sink === undefined
      || sink.registration.generation !== this.preferenceProducerGeneration
      || !registrationOwnedByPreference(sink.registration)
      || typeof sink.registration.control !== 'function') return 'unavailable'
    const idempotencyKey = `delivery-learning-control-v2:${createHash('sha256')
      .update('assistant-delivery-learning-control-v2\0')
      .update(JSON.stringify([
        binding.id,
        binding.version,
        binding.sessionId,
        principalLineage.principalRecordId,
        principalLineage.principalVersion,
        inbox.admissionCursor.epoch,
        inbox.admissionCursor.sequence,
        envelope.channel,
        envelope.account,
        envelope.eventId,
        action,
        preferenceKey ?? null,
      ]))
      .digest('hex')}`
    const request: Readonly<DeliveryLearningControlRequest> = Object.freeze({
      scope: Object.freeze({ workspace: binding.workspace, preset: binding.agentPreset }),
      principalId: externalPrincipalId(binding.principal),
      principalLineage,
      admissionCursor: inbox.admissionCursor,
      action,
      ...(preferenceKey === undefined ? {} : { preferenceKey }),
      occurredAt: inbox.receivedAt,
      idempotencyKey,
    })
    await this.drainPreferenceProjections()
    if (this.deliveryStore.hasBlockingPreferenceProjectionBefore(request)) return 'unknown'
    try {
      const receipt = await sink.registration.control(request)
      validateLearningControlReceipt(receipt, request)
      return receipt
    } catch {
      return 'unknown'
    }
  }

  private async dispatchOwnerSelfIterationCommand(
    binding: Readonly<ConversationBinding>,
    envelope: Readonly<InboundEnvelope>,
    command: Readonly<ParsedOwnerSelfIterationCommand>,
  ): Promise<'forbidden' | 'unavailable' | OwnerSelfIterationControlResult> {
    if (!this.isOwnerFeedbackController(binding, envelope)) return 'forbidden'
    const inbox = this.deliveryStore.getInboxByProviderEvent(
      envelope.channel,
      envelope.account,
      envelope.eventId,
    )
    if (inbox?.status !== 'claimed' || inbox.bindingId !== binding.id
      || JSON.stringify(inbox.envelope) !== JSON.stringify(envelope)) return 'forbidden'
    if (this.ownerLineageForBinding(binding) === undefined) return 'forbidden'

    const request: Readonly<OwnerSelfIterationControlRequest> = Object.freeze({
      action: command.action,
      sourceText: command.sourceText,
      bindingId: binding.id,
      principalId: externalPrincipalId(binding.principal),
      workspace: binding.workspace,
      agentPreset: binding.agentPreset,
      eventId: envelope.eventId,
      channel: binding.conversation.channel,
      account: binding.conversation.account,
      chatId: binding.conversation.chat,
      conversation: Object.freeze({
        kind: binding.conversation.kind,
        chat: binding.conversation.chat,
      }),
      principal: binding.principal,
    })
    if (this.ownerSelfIterationHandler !== undefined) {
      try {
        return await this.ownerSelfIterationHandler.handler(request)
      } catch (error) {
        return {
          ok: false,
          error: error instanceof Error ? error.message : String(error),
        }
      }
    }
    const ownerConsole = this.context.get('ownerConsole' as never) as Readonly<{
      controlSelfIteration?: (
        action: OwnerSelfIterationAction,
        confirmed: boolean,
      ) => Promise<Readonly<{
        ok: boolean
        state?: 'enabled' | 'disabled' | 'upgraded'
        error?: string
        reason?: string
        note?: string
        message?: string
      }>>
      handleControlAction?: (req: Readonly<Record<string, unknown>>) => Promise<OwnerSelfIterationControlResult>
    }> | undefined
    if (typeof ownerConsole?.controlSelfIteration === 'function') {
      try {
        const result = await ownerConsole.controlSelfIteration(command.action, true)
        const message = result.note ?? result.message
        return {
          ok: result.ok,
          ...(result.state === undefined ? {} : { state: result.state }),
          ...(result.error === undefined ? {} : { error: result.error }),
          ...(result.reason === undefined ? {} : { reason: result.reason }),
          ...(message === undefined ? {} : { message }),
        }
      } catch (error) {
        return {
          ok: false,
          error: error instanceof Error ? error.message : String(error),
        }
      }
    }
    if (typeof ownerConsole?.handleControlAction === 'function') {
      try {
        return await ownerConsole.handleControlAction(Object.freeze({
          ownerAuthorized: true,
          action: command.action,
        }))
      } catch (error) {
        return {
          ok: false,
          error: error instanceof Error ? error.message : String(error),
        }
      }
    }
    return 'unavailable'
  }

  async dispatchVersionQuery(
    _binding?: Readonly<ConversationBinding>,
    _envelope?: Readonly<InboundEnvelope>,
    _query?: Readonly<ParsedOwnerVersionQuery>,
  ): Promise<AssistantVersionReport> {
    this.assertActive()
    const ownerConsole = this.context.get('ownerConsole' as never) as Readonly<{
      versionInfo?: () => Promise<AssistantVersionReport>
    }> | undefined
    let delegationDiagnostic: string | undefined
    if (typeof ownerConsole?.versionInfo === 'function') {
      try {
        const delegated = await ownerConsole.versionInfo()
        const record = delegated as unknown as Record<string, unknown> | undefined
        if (
          record !== undefined
          && record !== null
          && typeof record === 'object'
          && !Array.isArray(record)
          && record.schemaVersion === 1
          && record.protocol === 'dsh-ray/version/v1'
          && typeof record.assistant === 'object' && record.assistant !== null && !Array.isArray(record.assistant)
          && typeof record.host === 'object' && record.host !== null && !Array.isArray(record.host)
          && typeof record.plugins === 'object' && record.plugins !== null && !Array.isArray(record.plugins)
          && typeof record.selfIteration === 'object' && record.selfIteration !== null && !Array.isArray(record.selfIteration)
        ) {
          return delegated
        }
        delegationDiagnostic = 'ownerConsole.versionInfo returned unexpected payload; used standalone delivery collector'
      } catch (error) {
        delegationDiagnostic = `ownerConsole.versionInfo failed (${error instanceof Error ? error.message : String(error)}); used standalone delivery collector`
      }
    }
    return await collectDeliveryVersionReport({
      ctx: this.context,
      configDatabasePath: this.config.databasePath,
      ...(this.config.inProcessReload?.profilePath === undefined
        ? {}
        : { inProcessProfilePath: this.config.inProcessReload.profilePath }),
      ...(delegationDiagnostic === undefined ? {} : { extraDiagnostics: [delegationDiagnostic] }),
    })
  }

  private completedPreferenceEvents(
    binding: Readonly<ConversationBinding>,
    envelope: Readonly<InboundEnvelope>,
    reply: Readonly<OutboxRecord>,
  ): readonly Readonly<DeliveryPreferenceEvent>[] | undefined {
    const directive = envelope.kind === 'text'
      ? classifyNaturalPreferenceDirective(envelope.text)
      : undefined
    const naturalSelection = directive?.kind === 'durable-exact-selection'
      ? directive.selection
      : undefined
    // A whole-message correction is an instruction, not representative task
    // language. Keep it as one explicit signal instead of double-counting the
    // language used to express the correction.
    const candidateValue = envelope.kind === 'text' && directive?.kind === 'ordinary-content'
      ? observedResponseLanguage(envelope.text)
      : undefined
    if (!this.isOwnerFeedbackController(binding, envelope)) return undefined
    const inbox = this.deliveryStore.getInboxByProviderEvent(
      envelope.channel,
      envelope.account,
      envelope.eventId,
    )
    const durableReply = this.deliveryStore.getOutbox(reply.id)
    const principalLineage = this.ownerLineageForBinding(binding)
    if (inbox?.status !== 'claimed' || inbox.bindingId !== binding.id
      || principalLineage === undefined
      || durableReply?.id !== reply.id
      || durableReply.intent.bindingId !== binding.id
      || durableReply.intent.replyToEventId !== envelope.eventId
      || durableReply.intent.idempotencyKey !== this.inboundReplyIdempotencyKey(binding, envelope.eventId)
      || JSON.stringify(durableReply.intent.target.conversation) !== JSON.stringify(binding.conversation)
      || JSON.stringify(durableReply.intent.target.principal) !== JSON.stringify(binding.principal)) {
      throw new AssistantDeliveryError(
        'runtime-conflict',
        'completed preference turn does not match its durable reply',
      )
    }
    const selections: FeedbackSignalSelection[] = []
    if (naturalSelection !== undefined) selections.push(naturalSelection)
    if (candidateValue !== undefined) selections.push({
      preferenceKey: 'response.language',
      candidateValue,
      interpretationTrust: 'typed-feedback',
    })
    const authorization = selections.length === 0
      ? undefined
      : this.authorizeOwnerPreferenceFeedback(binding, envelope, selections)
    const completion = Object.freeze({
      bindingId: binding.id,
      bindingVersion: binding.version,
      sessionId: binding.sessionId,
      sourceEventId: envelope.eventId,
      sourceInboxId: inbox.id,
      replyOutboxId: durableReply.id,
    })
    const completionDigest = createHash('sha256')
      .update('assistant-delivery-completed-preference-binding-v2\0')
      .update(JSON.stringify([
        binding.id,
        binding.version,
        binding.sessionId,
        principalLineage.principalRecordId,
        principalLineage.principalVersion,
        inbox.admissionCursor.epoch,
        inbox.admissionCursor.sequence,
        inbox.id,
        durableReply.id,
        envelope.eventId,
      ]))
      .digest('hex')
    const completionEvent: DeliveryPreferenceCompletion = Object.freeze({
      scope: Object.freeze({ workspace: binding.workspace, preset: binding.agentPreset }),
      principalId: externalPrincipalId(binding.principal),
      principalLineage,
      admissionCursor: inbox.admissionCursor,
      actorTrust: 'owner-authenticated',
      source: 'delivery-completion',
      occurredAt: inbox.receivedAt,
      idempotencyKey: `delivery-completed-binding-v2:${completionDigest}`,
      completion,
    })
    const events: DeliveryPreferenceEvent[] = []
    if (naturalSelection !== undefined && authorization !== undefined) {
      events.push(completionEvent)
      events.push(feedbackSignalInput(binding, envelope, naturalSelection, authorization))
    }
    if (candidateValue !== undefined && authorization !== undefined) {
      const digest = createHash('sha256')
        .update('assistant-delivery-completed-preference-turn-v2\0')
        .update(JSON.stringify([
          binding.id,
          binding.version,
          binding.sessionId,
          principalLineage.principalRecordId,
          principalLineage.principalVersion,
          inbox.admissionCursor.epoch,
          inbox.admissionCursor.sequence,
          inbox.id,
          durableReply.id,
          envelope.eventId,
          candidateValue,
        ]))
        .digest('hex')
      const event: DeliveryPreferenceObservation = Object.freeze({
        scope: Object.freeze({ workspace: binding.workspace, preset: binding.agentPreset }),
        principalId: externalPrincipalId(binding.principal),
        principalLineage,
        admissionCursor: inbox.admissionCursor,
        preferenceKey: 'response.language',
        candidateValue,
        stance: 'support',
        actorTrust: 'owner-authenticated',
        interpretationTrust: 'behavioral-inference',
        source: 'delivery-observation',
        occurredAt: inbox.receivedAt,
        idempotencyKey: `delivery-completed-turn-v2:${digest}`,
        completion,
      })
      events.push(event)
    }
    if (events.length === 0) events.push(completionEvent)
    return Object.freeze(events)
  }

  private async dispatchWorkflowCommand(
    binding: Readonly<ConversationBinding>,
    envelope: Readonly<InboundEnvelope>,
    command: Extract<WorkflowCommand, { kind: 'retract' | 'save' }>,
  ): Promise<'conflict' | 'invalid-target' | 'recorded' | 'unavailable' | 'unknown'> {
    const replyTarget = envelope.metadata?.replyToProviderMessageId
    if (typeof replyTarget !== 'string' || !this.isOwnerFeedbackController(binding, envelope)) {
      return 'invalid-target'
    }
    const reviewInbox = this.deliveryStore.getInboxByProviderEvent(
      envelope.channel,
      envelope.account,
      envelope.eventId,
    )
    const sourceOutbox = this.deliveryStore.getOutboxByProviderMessage(
      envelope.channel,
      envelope.account,
      replyTarget,
    )
    const sourceEventId = sourceOutbox?.intent.replyToEventId
    const sourceInbox = sourceEventId === undefined
      ? undefined
      : this.deliveryStore.getInboxByProviderEvent(envelope.channel, envelope.account, sourceEventId)
    if (reviewInbox?.status !== 'claimed' || reviewInbox.bindingId !== binding.id
      || sourceInbox?.status !== 'processed' || sourceInbox.bindingId !== binding.id
      || sourceInbox.envelope.kind !== 'text'
      || (sourceInbox.envelope.attachments?.length ?? 0) !== 0
      || sourceOutbox === undefined || sourceOutbox.providerMessageId !== replyTarget
      || sourceOutbox.intent.bindingId !== binding.id
      || JSON.stringify(sourceInbox.envelope.conversation) !== JSON.stringify(binding.conversation)
      || JSON.stringify(sourceInbox.envelope.principal) !== JSON.stringify(binding.principal)
      || JSON.stringify(sourceOutbox.intent.target.conversation) !== JSON.stringify(binding.conversation)
      || JSON.stringify(sourceOutbox.intent.target.principal) !== JSON.stringify(binding.principal)) {
      return 'invalid-target'
    }
    const subjectRef = growthObjectDigest({
      contract: 'assistant-delivery-owner-workflow-subject/v1',
      workspace: binding.workspace,
      preset: binding.agentPreset,
      bindingId: binding.id,
      sourceInboxId: sourceInbox.id,
      sourceOutboxId: sourceOutbox.id,
    })
    const taskRef = growthObjectDigest({
      contract: 'assistant-delivery-owner-task-ref/v1',
      workspace: binding.workspace,
      preset: binding.agentPreset,
      sourceInboxId: sourceInbox.id,
    })
    const payloadDigest = growthObjectDigest({
      contract: 'assistant-delivery-owner-workflow-command/v1',
      action: command.kind === 'save' ? 'upsert' : 'retract',
      reviewInboxId: reviewInbox.id,
      sourceInboxId: sourceInbox.id,
      sourceOutboxId: sourceOutbox.id,
      subjectRef,
      ...(command.kind === 'save'
        ? { name: command.name, cron: command.cron, timezone: command.timezone }
        : {}),
    })
    try {
      this.deliveryStore.commitOwnerWorkflowTraceCommand({
        action: command.kind === 'save' ? 'upsert' : 'retract',
        operationId: `workflow-command:${reviewInbox.id}`,
        payloadDigest,
        binding,
        reviewInboxId: reviewInbox.id,
        sourceInboxId: sourceInbox.id,
        sourceOutboxId: sourceOutbox.id,
        subjectRef,
        occurredAt: sourceInbox.receivedAt,
        ...(command.kind === 'save' ? {
          taskRef,
          templateContent: {
            scope: { workspace: binding.workspace, preset: binding.agentPreset },
            ownerBindingId: binding.id,
            name: command.name,
            prompt: sourceInbox.envelope.text,
            schedule: { kind: 'cron', expression: command.cron, timezone: command.timezone },
            timeoutMs: 60_000,
            toolCatalogIds: ['assistant.agent-turn'],
            deliveryBindingId: binding.id,
          },
          steps: [{
            catalogId: 'assistant.agent-turn',
            argumentSchemaDigest: workflowArgumentShapeDigest({ prompt: sourceInbox.envelope.text }),
          }],
        } : {}),
      })
    } catch (error) {
      if (error instanceof DeliveryStoreError) {
        if (error.code === 'idempotency-conflict' || error.code === 'version-conflict') return 'conflict'
        if (error.code === 'invalid-binding' || error.code === 'unauthorized-principal'
          || error.code === 'receipt-mismatch' || error.code === 'conflict') return 'invalid-target'
      }
      return 'invalid-target'
    }
    void this.drainWorkflowTraces()
    return 'recorded'
  }

  /** Opt-in widened deterministic grammar; off keeps the legacy exact phrases. */
  private widenedNaturalFeedbackCoverage(): boolean {
    return this.config.naturalFeedback?.coverage === true
  }

  /** Splitting one reply into result + continuation requires both opt-ins. */
  private mixedNaturalFeedbackIntent(): boolean {
    return this.config.naturalFeedback?.coverage === true
      && this.config.naturalFeedback?.mixedIntent === true
  }

  /**
   * One canonical selection for admission and its later re-derivation fences.
   * The widened parser is a pure function, so a frozen intent keeps verifying
   * even after a restart that toggles the opt-in.
   */
  private naturalObjectiveSelection(text: string): import('./feedback-command.js').ObjectiveFeedbackStatus | 'withdraw' | undefined {
    return this.widenedNaturalFeedbackCoverage()
      ? parseNaturalOwnerReply(text)?.status
      : parseNaturalObjectiveFeedback(text)
  }

  /**
   * Convert only an authenticated reply to one exact Automation delivery into
   * a trusted objective label. The original run timestamp is retained because
   * Evolution re-proves the immutable production run; the later Inbox is a
   * separate evidence reference, never copied as prose.
   */
  private async dispatchNaturalObjectiveFeedback(
    binding: Readonly<ConversationBinding>, envelope: Readonly<InboundEnvelope>,
  ): Promise<void> {
    const selection = envelope.kind === 'text' && (envelope.attachments?.length ?? 0) === 0
      ? this.naturalObjectiveSelection(envelope.text) : undefined
    if (selection === undefined || !this.isOwnerFeedbackController(binding, envelope)) return
    const replyTarget = envelope.metadata?.replyToProviderMessageId
    if (typeof replyTarget !== 'string') return
    const inbox = this.deliveryStore.getInboxByProviderEvent(envelope.channel, envelope.account, envelope.eventId)
    const target = this.deliveryStore.getOutboxByProviderMessage(envelope.channel, envelope.account, replyTarget)
    const sourceEventId = target?.intent.replyToEventId
    const source = sourceEventId === undefined ? undefined
      : this.deliveryStore.getInboxByProviderEvent(envelope.channel, envelope.account, sourceEventId)
    const lineage = this.ownerLineageForBinding(binding)
    if (inbox === undefined || target === undefined || source === undefined || lineage === undefined) return
    if (!this.deliveryStore.isVerifiedForegroundObjectiveTarget(binding, source.id, target.id)) return
    const scope = { workspace: binding.workspace, preset: binding.agentPreset }
    const execution = this.deliveryStore.inspectForegroundExecutionForOwner({ inboxId: source.id,
      scope, owner: lineage, bindingId: binding.id, bindingVersion: binding.version,
      bindingGeneration: binding.generation })
      ?? this.deliveryStore.inspectForegroundAcceptedExecutionForOwner({ inboxId: source.id,
        scope, owner: lineage, bindingId: binding.id })
    if (execution?.status !== 'succeeded' || !execution.quiescent) return
    try {
      this.deliveryStore.prepareNaturalObjectiveIntent({ binding, feedbackInboxId: inbox.id,
        sourceInboxId: source.id, sourceOutboxId: target.id, selection })
    } catch (error) {
      if (error instanceof DeliveryStoreError) return
      throw error
    }
    void this.drainNaturalObjectiveIntents().catch(() => { /* durable intent remains pending */ })
  }

  private drainNaturalObjectiveIntents(): Promise<void> {
    if (this.naturalObjectiveFlight !== undefined) return this.naturalObjectiveFlight
    const flight = this.runNaturalObjectiveIntents()
      .finally(() => { if (this.naturalObjectiveFlight === flight) this.naturalObjectiveFlight = undefined })
    this.naturalObjectiveFlight = flight
    return flight
  }

  private async runNaturalObjectiveIntents(): Promise<void> {
    let afterAdmissionSequence = 0
    while (true) {
      const page = this.deliveryStore.listPendingNaturalObjectiveIntents(100, afterAdmissionSequence)
      if (page.length === 0) return
      for (const intent of page) {
      afterAdmissionSequence = intent.admissionSequence
      if (!this.active || this.evaluationSink === undefined) return
      if (this.evaluationSink.registration.ownerRevisionProtocol !== 'owner-objective-revision/v2'
        || typeof this.evaluationSink.registration.inspect !== 'function') return
      const inbox = this.deliveryStore.getInbox(intent.inboxId)
      const binding = this.deliveryStore.getBinding(intent.bindingId)
      if (inbox === undefined || binding === undefined) continue
      let frozen = intent
      if (frozen.status === 'awaiting-evaluation') {
        const inspected = await this.dispatchObjectiveFeedback(binding, inbox.envelope, { kind: 'objective-status' })
        if (inspected === 'invalid-target' || inspected === 'conflict') {
          this.deliveryStore.settleNaturalObjectiveIntent(intent.inboxId, 'conflict')
          continue
        }
        if (inspected === 'unavailable' || inspected === 'unknown') continue
        const current = typeof inspected === 'object' ? inspected : undefined
        frozen = this.deliveryStore.freezeNaturalObjectiveIntent(intent.inboxId, current) ?? intent
        if (frozen.status === 'awaiting-evaluation') continue
      }
      if (frozen.status !== 'frozen' || frozen.command === undefined) continue
      const result = await this.dispatchObjectiveFeedback(binding, inbox.envelope, frozen.command)
      if (typeof result === 'object') {
        this.deliveryStore.settleNaturalObjectiveIntent(intent.inboxId, 'projected', result)
      } else if (result === 'conflict' || result === 'invalid-target') {
        this.deliveryStore.settleNaturalObjectiveIntent(intent.inboxId, 'conflict')
      } else if (result === 'unavailable' || result === 'unknown') continue
      }
      if (page.length < 100) return
    }
  }

  private async dispatchObjectiveFeedback(
    binding: Readonly<ConversationBinding>,
    envelope: Readonly<InboundEnvelope>,
    command: import('./feedback-command.js').ObjectiveCommand | import('./feedback-command.js').ObjectiveFeedbackStatus,
  ): Promise<import('./feedback-command.js').ObjectiveCommandResult> {
    const parsed = typeof command === 'string' ? { kind: 'objective' as const, objectiveStatus: command } : command
    const objectiveStatus = parsed.kind === 'objective-status' ? 'achieved' : parsed.objectiveStatus
    const replyTarget = envelope.metadata?.replyToProviderMessageId
    if (typeof replyTarget !== 'string') return 'invalid-target'
    const inbox = this.deliveryStore.getInboxByProviderEvent(envelope.channel, envelope.account, envelope.eventId)
    const naturalIntent = inbox === undefined ? undefined : this.deliveryStore.getNaturalObjectiveIntent(inbox.id)
    if (!this.isOwnerFeedbackController(binding, envelope, naturalIntent !== undefined)) return 'invalid-target'
    const target = this.deliveryStore.getOutboxByProviderMessage(envelope.channel, envelope.account, replyTarget)
    if ((inbox?.status !== 'claimed' && !(naturalIntent !== undefined
      && (inbox?.status === 'processed' || inbox?.status === 'dead_letter'))) || inbox.bindingId !== binding.id
      || target === undefined || target.providerMessageId !== replyTarget
      || target.intent.bindingId !== binding.id
      || JSON.stringify(target.intent.target.conversation) !== JSON.stringify(binding.conversation)
      || JSON.stringify(target.intent.target.principal) !== JSON.stringify(binding.principal)) {
      return 'invalid-target'
    }
    const hostCommand = parseDeliveryCommand(inbox.envelope)
    const typedMatches = hostCommand?.name === 'feedback'
      && JSON.stringify(parseFeedbackCommand(hostCommand.rawInput)) === JSON.stringify(parsed)
    const naturalMatches = naturalIntent !== undefined && inbox.envelope.kind === 'text'
      && naturalIntent.envelopeHash === inbox.envelopeHash
      && naturalIntent.sourceOutboxId === target.id
      && this.naturalObjectiveSelection(inbox.envelope.text) === naturalIntent.selection
      && (parsed.kind === 'objective-status' || (naturalIntent.status === 'frozen'
        && JSON.stringify(naturalIntent.command) === JSON.stringify(parsed)))
    if ((inbox.envelope.attachments?.length ?? 0) !== 0 || (!typedMatches && !naturalMatches)) return 'invalid-target'
    if (naturalIntent === undefined && parsed.kind !== 'objective-status'
      && this.deliveryStore.hasEarlierPendingNaturalObjectiveIntent(target.id, inbox.admissionCursor.sequence)) {
      await this.drainNaturalObjectiveIntents()
      if (this.deliveryStore.hasEarlierPendingNaturalObjectiveIntent(target.id, inbox.admissionCursor.sequence)) return 'unknown'
    }
    const metadata = target.intent.metadata
    let goalOutcomeTarget: ReturnType<DeliveryStore['getGoalOutcomeTarget']>
    try { goalOutcomeTarget = this.deliveryStore.getGoalOutcomeTarget(target.id) } catch { return 'invalid-target' }
    if (goalOutcomeTarget !== undefined || metadata?.['dsh.learning.kind'] === 'goal-outcome') {
      if (goalOutcomeTarget === undefined) return 'invalid-target'
      return await this.dispatchGoalOutcomeFeedback(binding, inbox, target, parsed, goalOutcomeTarget)
    }
    // Ordinary Agent replies have no learning metadata. A completed Host
    // execution permits an authenticated owner revision in Evaluation. The
    // separate local workflow path rebuilds its Inbox/Outbox fence and abstains
    // unless the source selects a closed deterministic-deidentification template;
    // legacy replies without an execution receipt retain that local path.
    if (metadata?.['dsh.learning.kind'] !== 'automation-run') {
      const sourceEventId = target.intent.replyToEventId
      if (typeof sourceEventId !== 'string') return 'invalid-target'
      const sourceInbox = this.deliveryStore.getInboxByProviderEvent(
        envelope.channel,
        envelope.account,
        sourceEventId,
      )
      if (sourceInbox === undefined) return 'invalid-target'
      if (!this.deliveryStore.isVerifiedForegroundObjectiveTarget(binding, sourceInbox.id, target.id)) return 'invalid-target'
      const lineage = this.ownerLineageForBinding(binding)
      const accepted = lineage === undefined ? null : this.deliveryStore.inspectForegroundAcceptedExecutionForOwner({
        inboxId: sourceInbox.id,
        scope: { workspace: binding.workspace, preset: binding.agentPreset },
        owner: lineage,
        bindingId: binding.id,
      })
      const foreground = lineage === undefined ? null : this.deliveryStore.inspectForegroundExecutionForOwner({
        inboxId: sourceInbox.id, scope: { workspace: binding.workspace, preset: binding.agentPreset },
        owner: lineage, bindingId: binding.id, bindingVersion: binding.version, bindingGeneration: binding.generation,
      })
      // The owner labels the objective, not whether Host work has stopped.
      // Do not let Evaluation's delivery producer turn an unknown execution
      // into a succeeded one merely because its reply reached the user.
      if ([foreground, accepted].some(execution => execution !== null
        && (execution.status !== 'succeeded' || !execution.quiescent))) return 'invalid-target'
      const canonicalForeground = foreground !== null || accepted !== null
      const projectForegroundOwner = (inspectOnly: boolean) => {
        const sink = this.evaluationSink
        if (sink === undefined || lineage === undefined) return undefined
        if ((parsed.kind !== 'objective' || inspectOnly) && (!['owner-objective-revision/v1', 'owner-objective-revision/v2']
          .includes(String(sink.registration.ownerRevisionProtocol))
          || typeof sink.registration.inspect !== 'function')) return undefined
        const operationId = `owner-feedback:${createHash('sha256').update(JSON.stringify([inbox.id, inbox.envelopeHash])).digest('hex')}`
        const digest = createHash('sha256').update('assistant-delivery-foreground-objective-feedback-v1\0')
          .update(JSON.stringify([binding.workspace, binding.agentPreset, sourceInbox.id, target.id]))
          .digest('hex')
        const claims: TrustedDeliveryEvaluationClaims = Object.freeze({
          scope: Object.freeze({ workspace: binding.workspace, preset: binding.agentPreset }),
          situation: `foreground:${sourceInbox.id}`,
          subjectKind: 'foreground-turn', subjectRef: sourceInbox.id, runId: sourceInbox.id, outboxId: target.id,
          chatId: binding.conversation.chat, principalId: externalPrincipalId(binding.principal), bindingId: binding.id,
          objectiveStatus, ownerCommand: { ...lineage, operationId,
            action: parsed.kind === 'objective-revision' ? parsed.action : 'initial' as const,
            ...(parsed.kind === 'objective-revision' ? { expectedVersion: parsed.expectedVersion, previousStatus: parsed.previousStatus } : {}),
          },
          occurredAt: inbox.receivedAt,
          initialIdempotencyKey: `assistant-delivery:foreground-objective-feedback-v1:${digest}`,
          idempotencyKey: parsed.kind === 'objective-revision' ? operationId : `assistant-delivery:foreground-objective-feedback-v1:${digest}`,
        })
        const capabilityReceipt = sink.registration.issueCapability(claims)
        if (this.evaluationSink?.token !== sink.token) return undefined
        if (inspectOnly) return sink.registration.inspect?.(capabilityReceipt)
        const receipt = sink.registration.append({
          capabilityReceipt, runId: sourceInbox.id, outboxId: target.id, chatId: binding.conversation.chat,
          principalId: externalPrincipalId(binding.principal), bindingId: binding.id, idempotencyKey: claims.idempotencyKey,
        })
        return typeof receipt === 'object' && receipt !== null
          && typeof (receipt as Partial<{ ownerFeedbackState: unknown }>).ownerFeedbackState === 'object'
          ? (receipt as { ownerFeedbackState: import('@dsh-ray/assistant-evaluation').OwnerObjectiveState }).ownerFeedbackState
          : undefined
      }
      if (parsed.kind === 'objective-status') {
        if (!canonicalForeground) return this.deliveryStore.verifiedWorkflowObjectiveState(target.id, lineage) ?? 'recorded'
        try {
          const inspected = projectForegroundOwner(true)
          return inspected ?? (naturalIntent !== undefined && this.evaluationSink !== undefined ? 'recorded' : 'unavailable')
        } catch { return 'unknown' }
      }
      if (naturalIntent !== undefined && !canonicalForeground) return 'invalid-target'
      if (canonicalForeground && this.evaluationSink === undefined) return 'unavailable'
      try {
        // Evaluation commits first for recorded foreground tasks. If the sink
        // is unavailable, never acknowledge a Delivery-only success; a replay
        // can safely repeat the opaque command and then repair local workflow
        // evidence after the canonical owner revision is durable.
        const canonical = canonicalForeground ? projectForegroundOwner(false) : undefined
        if (canonicalForeground && canonical === undefined) return 'unavailable'
        const result = this.deliveryStore.commitVerifiedWorkflowTraceFeedback({
          binding,
          feedbackInboxId: inbox.id,
          sourceInboxId: sourceInbox.id,
          sourceOutboxId: target.id,
          objectiveStatus,
          ...(parsed.kind === 'objective-revision' ? { command: parsed } : {}),
        })
        void this.drainWorkflowTraces().catch(() => { /* durable trace projection retries on tick */ })
        if ((parsed.kind === 'objective-revision' && parsed.action === 'correct')
          || objectiveStatus === 'not-achieved' || objectiveStatus === 'partial') {
          try {
            const raySelf = this.raySelfRuntime()
            if (raySelf?.recordGrowthEvent && this.deliveryStore.markGrowthEventEmitted(inbox.id, 'owner-correction')) {
              raySelf.recordGrowthEvent({
                category: 'owner-correction',
                metricKey: 'objective-feedback',
                subjectId: inbox.id,
                detail: { objectiveStatus },
              })
            }
          } catch { /* ignore */ }
        }
        return canonical ?? result.ownerFeedbackState ?? 'recorded'
      } catch (error) {
        if (error instanceof DeliveryStoreError) {
          if (error.code === 'idempotency-conflict' || error.code === 'version-conflict') {
            return 'conflict'
          }
          if (error.code === 'invalid-binding' || error.code === 'unauthorized-principal'
            || error.code === 'receipt-mismatch' || error.code === 'conflict'
            || error.code === 'not-found') return 'invalid-target'
        }
        if (typeof error === 'object' && error !== null && 'code' in error
          && ['idempotency-conflict', 'version-conflict'].includes(String((error as { code?: unknown }).code))) return 'conflict'
        return 'unknown'
      }
    }
    const automationId = metadata?.['dsh.learning.automationId']
    const runId = metadata?.['dsh.learning.runId']
    const situation = metadata?.['dsh.learning.situation']
    const occurredAtText = metadata?.['dsh.learning.occurredAt']
    const outputDigest = metadata?.['dsh.learning.outputDigest']
    const proofDigest = metadata?.['dsh.learning.proofDigest']
    if (metadata?.['dsh.learning.schemaVersion'] !== '2'
      || metadata['dsh.learning.kind'] !== 'automation-run'
      || metadata['dsh.learning.executionStatus'] !== 'succeeded'
      || typeof automationId !== 'string' || typeof runId !== 'string'
      || typeof situation !== 'string' || situation !== `automation:${automationId}`
      || typeof outputDigest !== 'string' || !/^[a-f0-9]{64}$/u.test(outputDigest)
      || typeof proofDigest !== 'string' || !/^[a-f0-9]{64}$/u.test(proofDigest)
      || typeof occurredAtText !== 'string' || !/^(0|[1-9][0-9]{0,15})$/u.test(occurredAtText)) {
      return 'invalid-target'
    }
    const occurredAt = Number(occurredAtText)
    if (!Number.isSafeInteger(occurredAt) || occurredAt > inbox.receivedAt) return 'invalid-target'
    if (!target.intent.text.endsWith(automationObjectiveFeedbackFooter)) return 'invalid-target'
    const outputPreview = target.intent.text.slice(0, -automationObjectiveFeedbackFooter.length)
    if (createHash('sha256').update(outputPreview).digest('hex') !== outputDigest) return 'invalid-target'
    const resolver = this.context.get('assistantAutomations')
    if (!isAutomationDeliveryEvidenceResolver(resolver)) return 'unavailable'
    let proof: ReturnType<AutomationDeliveryEvidenceResolver['resolveDeliveryEvidence']>
    try {
      proof = resolver.resolveDeliveryEvidence({
        automationId,
        runId,
        expectedWorkspace: binding.workspace,
        expectedBindingId: binding.id,
        expectedOutputDigest: outputDigest,
      })
    } catch {
      return 'invalid-target'
    }
    if (proof === undefined || proof.schemaVersion !== 1 || proof.source !== 'assistant-automations'
      || proof.executionKind !== 'agent' || proof.executionStatus !== 'succeeded'
      || proof.automationId !== automationId || proof.runId !== runId
      || proof.workspace !== binding.workspace || proof.agentPreset !== binding.agentPreset
      || proof.bindingId !== binding.id || proof.situation !== situation
      || proof.occurredAt !== occurredAt || proof.outputDigest !== outputDigest
      || proof.proofDigest !== proofDigest) return 'invalid-target'
    const sink = this.evaluationSink
    if (sink === undefined) return 'unavailable'
    if (parsed.kind !== 'objective' && (!['owner-objective-revision/v1', 'owner-objective-revision/v2']
      .includes(String(sink.registration.ownerRevisionProtocol))
      || typeof sink.registration.inspect !== 'function')) return 'unavailable'
    // One immutable Automation run is one learning subject. The objective
    // status and Inbox event deliberately do not enter the key: replays and
    // repeated equal judgements collapse, while an opposite judgement becomes
    // an explicit conflict instead of a second Evolution vote.
    const digest = createHash('sha256').update('assistant-delivery-objective-feedback-v2\0')
      .update(JSON.stringify([binding.workspace, binding.agentPreset, target.id, runId]))
      .digest('hex')
    const lineage = this.ownerLineageForBinding(binding)
    if (lineage === undefined) return 'invalid-target'
    const operationId = `owner-feedback:${createHash('sha256').update(JSON.stringify([inbox.id, inbox.envelopeHash])).digest('hex')}`
    const claims: TrustedDeliveryEvaluationClaims = Object.freeze({
      scope: Object.freeze({ workspace: binding.workspace, preset: binding.agentPreset }),
      situation,
      objectiveStatus,
      ownerCommand: { ...lineage, operationId,
        action: parsed.kind === 'objective-revision' ? parsed.action : 'initial' as const,
        ...(parsed.kind === 'objective-revision' ? { expectedVersion: parsed.expectedVersion, previousStatus: parsed.previousStatus } : {}),
      },
      runId,
      outboxId: target.id,
      chatId: binding.conversation.chat,
      principalId: externalPrincipalId(binding.principal),
      bindingId: binding.id,
      occurredAt,
      initialIdempotencyKey: `assistant-delivery:objective-feedback-v2:${digest}`,
      idempotencyKey: parsed.kind === 'objective-revision' ? operationId : `assistant-delivery:objective-feedback-v2:${digest}`,
    })
    try {
      const capabilityReceipt = sink.registration.issueCapability(claims)
      if (this.evaluationSink?.token !== sink.token) return 'unknown'
      if (parsed.kind === 'objective-status') return sink.registration.inspect?.(capabilityReceipt) ?? 'recorded'
      const receipt = await Promise.resolve(sink.registration.append({
        capabilityReceipt,
        runId,
        outboxId: target.id,
        chatId: binding.conversation.chat,
        principalId: externalPrincipalId(binding.principal),
        bindingId: binding.id,
        idempotencyKey: claims.idempotencyKey,
      }))
      if (typeof receipt !== 'object' || receipt === null
        || typeof (receipt as Partial<{ idempotencyKey: string }>).idempotencyKey !== 'string') {
        return 'unknown'
      }
      if ((parsed.kind === 'objective-revision' && parsed.action === 'correct')
        || objectiveStatus === 'not-achieved' || objectiveStatus === 'partial') {
        try {
          const raySelf = this.raySelfRuntime()
          if (raySelf?.recordGrowthEvent && this.deliveryStore.markGrowthEventEmitted(inbox.id, 'owner-correction')) {
            raySelf.recordGrowthEvent({
              category: 'owner-correction',
              metricKey: 'objective-feedback',
              subjectId: inbox.id,
              detail: { objectiveStatus },
            })
          }
        } catch { /* ignore */ }
      }
      return receipt.ownerFeedbackState ?? 'recorded'
    } catch (error) {
      if (typeof error === 'object' && error !== null && 'code' in error
        && ['idempotency-conflict', 'version-conflict'].includes(String((error as { code?: unknown }).code))) return 'conflict'
      return 'unknown'
    }
  }

  private async dispatchGoalOutcomeFeedback(
    binding: Readonly<ConversationBinding>,
    inbox: Readonly<InboxRecord>,
    target: Readonly<OutboxRecord>,
    parsed: import('./feedback-command.js').ObjectiveCommand,
    durable: NonNullable<ReturnType<DeliveryStore['getGoalOutcomeTarget']>>,
  ): Promise<import('./feedback-command.js').ObjectiveCommandResult> {
    const metadata = target.intent.metadata
    const locator = durable.locator
    const immutableProof = durable.proof
    const situation = goalDefinitionSituation(immutableProof.goal.definitionDigest)
    if (metadata?.['dsh.learning.schemaVersion'] !== '4'
      || metadata['dsh.learning.kind'] !== 'goal-outcome'
      || metadata['dsh.learning.goalId'] !== locator.goalId
      || metadata['dsh.learning.assessmentId'] !== locator.assessmentId
      || metadata['dsh.learning.runId'] !== immutableProof.runId
      || metadata['dsh.learning.situation'] !== situation
      || metadata['dsh.learning.occurredAt'] !== String(immutableProof.receipt.completedAt)
      || metadata['dsh.learning.objectiveStatus'] !== immutableProof.receipt.objectiveStatus
      || metadata['dsh.learning.proofDigest'] !== immutableProof.proofDigest
      || !target.intent.text.endsWith(goalOutcomeFeedbackFooter)) return 'invalid-target'
    const owner = this.deliveryStore.getPrincipal(binding.principal)
    if (locator.bindingId !== binding.id || locator.bindingVersion !== binding.version
      || locator.bindingGeneration !== binding.generation || locator.sessionId !== binding.sessionId
      || locator.workspace !== binding.workspace || locator.preset !== binding.agentPreset
      || locator.principalId !== externalPrincipalId(binding.principal)
      || owner?.status !== 'active' || owner.role !== 'owner'
      || locator.principalRecordId !== owner.id || locator.principalVersion !== owner.version) return 'invalid-target'
    let route: ResolvedOwnerRoute
    try { route = this.resolveOwnerRoute(locator.ownerRouteId) } catch { return 'invalid-target' }
    if (route.binding.id !== binding.id || route.binding.version !== binding.version
      || route.binding.generation !== binding.generation || route.binding.sessionId !== binding.sessionId) {
      return 'invalid-target'
    }
    const issuer = this.context.get('assistantGoals' as never, false) as unknown
    if (!isGoalOutcomeFeedbackAuthority(issuer)) return 'unavailable'
    let goalOutcomeCapability: unknown
    try { goalOutcomeCapability = issuer.issueOwnerGoalOutcomeFeedbackTarget(locator) } catch { return 'invalid-target' }
    const resolver = this.context.get('assistantGoals' as never, false) as unknown
    if (!isGoalOutcomeFeedbackAuthority(resolver)) return 'unavailable'
    let currentProof: Readonly<OwnerGoalOutcomeFeedbackProof>
    try {
      currentProof = validateOwnerGoalOutcomeFeedbackProof(
        resolver.resolveOwnerGoalOutcomeFeedbackTarget(goalOutcomeCapability),
      )
    } catch { return 'invalid-target' }
    // Expiry is not an identity change: the owner is allowed to label the
    // immutable result after its verifier freshness window has elapsed.
    if (acceptanceCanonicalJson(currentProof) !== acceptanceCanonicalJson(immutableProof)) return 'invalid-target'
    const sink = this.evaluationSink
    const registration = sink?.registration as unknown as Readonly<{
      ownerRevisionProtocol?: string
      issueCapability(claims: unknown): unknown
      inspect?(capabilityReceipt: unknown): import('@dsh-ray/assistant-evaluation').OwnerObjectiveState | undefined
      append(input: { capabilityReceipt: unknown; runId: string; outboxId: string; chatId: string; principalId: string; bindingId: string; idempotencyKey: string }): unknown
    }> | undefined
    if (sink === undefined || registration?.ownerRevisionProtocol !== 'owner-objective-revision/v2'
      || typeof registration.inspect !== 'function') return 'unavailable'
    const objectiveStatus = parsed.kind === 'objective-status' ? 'achieved' : parsed.objectiveStatus
    const operationId = `owner-feedback:${createHash('sha256')
      .update(JSON.stringify([inbox.id, inbox.envelopeHash])).digest('hex')}`
    const digest = createHash('sha256').update('assistant-delivery-goal-outcome-feedback-v1\0')
      .update(JSON.stringify([binding.workspace, binding.agentPreset, locator.goalId, locator.assessmentId, target.id]))
      .digest('hex')
    const idempotencyKey = parsed.kind === 'objective-revision'
      ? operationId : `assistant-delivery:goal-outcome-feedback-v1:${digest}`
    const claims = Object.freeze({
      scope: Object.freeze({ workspace: binding.workspace, preset: binding.agentPreset }),
      situation, subjectKind: 'goal-outcome' as const, subjectRef: locator.assessmentId,
      runId: locator.assessmentId, outboxId: target.id, chatId: binding.conversation.chat,
      principalId: locator.principalId, bindingId: binding.id, objectiveStatus, goalOutcomeCapability,
      ownerCommand: { principalRecordId: locator.principalRecordId, principalVersion: locator.principalVersion,
        operationId, action: parsed.kind === 'objective-revision' ? parsed.action : 'initial' as const,
        ...(parsed.kind === 'objective-revision'
          ? { expectedVersion: parsed.expectedVersion, previousStatus: parsed.previousStatus }
          : {}),
      },
      occurredAt: immutableProof.receipt.completedAt,
      initialIdempotencyKey: `assistant-delivery:goal-outcome-feedback-v1:${digest}`,
      idempotencyKey,
    })
    try {
      const capabilityReceipt = registration.issueCapability(claims)
      if (this.evaluationSink?.token !== sink.token) return 'unknown'
      if (parsed.kind === 'objective-status') return registration.inspect(capabilityReceipt) ?? 'recorded'
      const receipt = await Promise.resolve(registration.append({
        capabilityReceipt, runId: locator.assessmentId, outboxId: target.id,
        chatId: binding.conversation.chat, principalId: locator.principalId,
        bindingId: binding.id, idempotencyKey,
      }))
      if (typeof receipt !== 'object' || receipt === null
        || typeof (receipt as Partial<{ idempotencyKey: string }>).idempotencyKey !== 'string') return 'unknown'
      return (receipt as { ownerFeedbackState?: import('@dsh-ray/assistant-evaluation').OwnerObjectiveState })
        .ownerFeedbackState ?? 'recorded'
    } catch (error) {
      if (typeof error === 'object' && error !== null && 'code' in error
        && ['idempotency-conflict', 'version-conflict'].includes(String((error as { code?: unknown }).code))) {
        return 'conflict'
      }
      return 'unknown'
    }
  }

  private authorizePermissionReply(
    binding: Readonly<ConversationBinding>,
    envelope: Readonly<InboundEnvelope>,
  ): boolean {
    if (!this.isPermissionController(binding, envelope)) return false
    const decision = this.policy.authorize({
      subject: {
        kind: 'agent',
        id: binding.agentPreset,
        workspace: binding.workspace,
        principal: externalPrincipalId(binding.principal),
      },
      action: 'reply',
      resource: { kind: 'message', id: binding.id },
      context: { initiator: 'external' },
    }, { idempotencyKey: `message-reply:${this.inboundReplyIdempotencyKey(binding, envelope.eventId)}` })
    return decision.effect === 'allow' && this.isPermissionController(binding, envelope)
  }

  /**
   * Provider event ids are scoped to an adapter account, while Outbox and the
   * Policy ledger share one database-wide idempotency namespace. Anchor every
   * command reply to the accepted Inbox row, whose id is stable across reopen.
   */
  private inboundReplyIdempotencyKey(
    binding: Readonly<ConversationBinding>,
    eventId: string,
  ): string {
    const inbox = this.deliveryStore.getInboxByProviderEvent(
      binding.conversation.channel,
      binding.conversation.account,
      eventId,
    )
    if (inbox === undefined
      || (inbox.bindingId !== undefined && inbox.bindingId !== binding.id)
      || externalPrincipalId(inbox.envelope.principal) !== externalPrincipalId(binding.principal)
      || JSON.stringify(inbox.envelope.conversation) !== JSON.stringify(binding.conversation)) {
      throw new AssistantDeliveryError(
        'missing-binding',
        'control reply does not belong to a durable Inbox on the active binding',
      )
    }
    return `inbound:${inbox.id}:reply`
  }

  private hasActivePrincipal(binding: Readonly<ConversationBinding>): boolean {
    return this.deliveryStore.getPrincipal(binding.principal)?.status === 'active'
  }

  private toolApprovalRoute(agent: Agent): ToolApprovalRoute {
    const direct = this.deliveryStore.getBindingBySession(String(agent.session.id))
    const delegatedEntry = this.agentApprovalBindings.get(agent)
    const delegated = delegatedEntry === undefined
      ? undefined
      : this.deliveryStore.getBinding(delegatedEntry.bindingId)
    if (direct === undefined && delegatedEntry === undefined) return { state: 'none' }
    if ((delegatedEntry !== undefined && delegated === undefined)
      || (direct !== undefined && delegated !== undefined && direct.id !== delegated.id)) {
      return { state: 'invalid' }
    }
    const binding = direct ?? delegated
    if (binding?.status !== 'active') return { state: 'invalid' }
    return direct === undefined
      ? { state: 'bound', binding, kind: 'delegated', token: delegatedEntry!.token }
      : { state: 'bound', binding, kind: 'direct' }
  }

  private resolveToolApprovalAuthority(ctx: Context, request: Readonly<ApprovalRequest>): ToolApprovalAuthority | undefined {
    if (!this.active || request.callId === undefined) return undefined
    const emergencyStop = this.policy.getEmergencyStop()
    if (emergencyStop.enabled) return undefined
    const agents = ctx.get('agents')
    const sessions = ctx.get('sessions')
    const agent = request.agent
    const events = agent.session.snapshotEvents()
    const reviewer = approvalReviewerOf(events, agent.session.header.version)
    const reviewRoute = reviewer === 'user'
      ? 'user'
      : reviewer === 'auto-review' && ctx.assistantPolicy.isAutoReviewEscalation(request)
        ? 'auto-escalation'
        : undefined
    const sessionId = String(agent.session.id)
    const route = this.toolApprovalRoute(agent)
    if (route.state !== 'bound') return undefined
    const { binding } = route
    if (agents === undefined || sessions === undefined
      || String(agent.id) !== sessionId
      || agents.get(agent.id) !== agent
      || sessions.get(agent.id) !== agent.session
      || (route.kind === 'direct' && binding.sessionId !== sessionId)
      || agent.session.header.cwd !== binding.workspace
      || agent.session.header.agentPreset !== binding.agentPreset
      || reviewRoute === undefined) {
      return undefined
    }
    const active = this.deliveryStore.getActiveBinding(binding.conversation)
    const owner = this.deliveryStore.getPrincipal(binding.principal)
    if (active?.id !== binding.id || active.version !== binding.version
      || active.sessionId !== binding.sessionId || active.generation !== binding.generation
      || JSON.stringify(active.principal) !== JSON.stringify(binding.principal)
      || JSON.stringify(active.conversation) !== JSON.stringify(binding.conversation)
      || owner?.status !== 'active' || owner.role !== 'owner'
      || JSON.stringify(owner.principal) !== JSON.stringify(binding.principal)) {
      return undefined
    }
    const callId = String(request.callId)
    if (Buffer.byteLength(callId) > toolApprovalIdentityBytes
      || Buffer.byteLength(request.toolName) > toolApprovalIdentityBytes
      || (request.reason !== undefined && Buffer.byteLength(request.reason) > toolApprovalReasonBytes)) {
      return undefined
    }
    const openTurn = events.findLast(event => event.type === 'turn/start' || event.type === 'turn/end')
    if (openTurn?.type !== 'turn/start') return undefined
    const call = exactToolApprovalCall(events, openTurn, callId, request.toolName)
    if (call === undefined) return undefined
    const decided = new Set(events.filter(event => event.type === 'approval/decided')
      .map(event => String(event.data.id)))
    const asked = events.filter((event): event is SessionEvent<'approval/asked'> => event.type === 'approval/asked'
      && event.seq > call.seq
      && event.seq > openTurn.seq
      && event.data.toolName === request.toolName
      && event.data.callId !== undefined
      && String(event.data.callId) === callId
      && event.data.reason === request.reason
      && !decided.has(String(event.data.id)))
    if (asked.length !== 1) return undefined
    const ask = asked[0]!
    const requestHeader = events.findLast(event => event.type === 'request/header')
    const presentationCandidates = binding.conversation.kind === 'dm'
      ? [binding]
      : this.deliveryStore.listActiveBindings().filter(candidate =>
          candidate.conversation.kind === 'dm'
          && candidate.conversation.thread === undefined
          && candidate.conversation.channel === binding.conversation.channel
          && candidate.conversation.account === binding.conversation.account
          && candidate.conversation.tenant === binding.conversation.tenant
          && candidate.workspace === binding.workspace
          && candidate.agentPreset === binding.agentPreset
          && candidate.policyRef === binding.policyRef
          && JSON.stringify(candidate.principal) === JSON.stringify(binding.principal))
    if (presentationCandidates.length !== 1) return undefined
    const presentationBinding = presentationCandidates[0]!
    const adapter = this.registry.get(
      presentationBinding.conversation.channel,
      presentationBinding.conversation.account,
    )
    if (adapter?.capabilities.toolApprovals !== true || adapter.requestToolApproval === undefined) return undefined
    const header = agent.session.header
    const actionHash = createHash('sha256').update(JSON.stringify([
      'assistant-delivery/tool-approval',
      3,
      ['binding', binding.id, binding.version, binding.generation, binding.sessionId,
        binding.workspace, binding.agentPreset, binding.policyRef,
        [binding.conversation.channel, binding.conversation.account, binding.conversation.tenant,
          binding.conversation.kind, binding.conversation.chat, binding.conversation.thread ?? null],
        [binding.principal.channel, binding.principal.account, binding.principal.tenant, binding.principal.user]],
      ['owner', owner.id, owner.version, owner.role, owner.status, owner.linkedToId ?? null,
        [owner.principal.channel, owner.principal.account, owner.principal.tenant, owner.principal.user]],
      ['session', header.version, sessionId, header.createdAt, header.cwd ?? null,
        header.parentSession ?? null, header.isSeeded, agent.session.inheritedEventCount, header.origin ?? null,
        header.delegationDepth ?? null, header.agentPreset ?? null],
      ['route-kind', route.kind],
      ['presentation-binding', presentationBinding.id, presentationBinding.version,
        presentationBinding.generation, presentationBinding.sessionId,
        [presentationBinding.conversation.channel, presentationBinding.conversation.account,
          presentationBinding.conversation.tenant, presentationBinding.conversation.kind,
          presentationBinding.conversation.chat, presentationBinding.conversation.thread ?? null]],
      ['review-route', reviewRoute],
      ['turn', openTurn.seq, openTurn.data.turn],
      ['call', ...call.hashIdentity],
      ['ask', ask.seq, String(ask.data.id), ask.data.toolName, String(ask.data.callId), ask.data.reason ?? null],
      ['request-route', requestHeader === undefined ? null : [requestHeader.seq,
        requestHeader.data.header.config.provider, requestHeader.data.header.config.model,
        requestHeader.data.header.config.reasoningEffort ?? null]],
      ['reviewer', reviewer],
      ['policy-emergency-stop', emergencyStop.version, emergencyStop.enabled],
      ['permission-events', currentPermissionEvents(agent)],
    ])).digest('hex')
    return { adapter, binding, presentationBinding, reviewRoute, routeKind: route.kind,
      ...(route.token === undefined ? {} : { routeToken: route.token }),
      policyEmergencyVersion: emergencyStop.version,
      actionHash, arguments: call.arguments, callId }
  }

  /** A source-thread notice, never raw command arguments or a new approval grant. */
  private notifyToolApproval(request: Readonly<ApprovalRequest>, binding: Readonly<ConversationBinding>, operationId: string, phase: string, text: string): void {
    try {
      const turn = this.currentPreferenceTurn(request.agent)
      if (turn === undefined || turn.bindingId !== binding.id || turn.bindingVersion !== binding.version) return
      this.replyCommand(binding, {
        idempotencyKey: `${operationId}:notice:${phase}`,
        replyToEventId: turn.sourceEventId,
        text,
      })
    } catch {
      // Normal reply authorization and the durable Outbox own presentation.
      // A notice failure must neither authorize the action nor delay its card.
    }
  }

  private async requestToolApproval(
    ctx: Context,
    request: Readonly<ApprovalRequest>,
    next: () => Promise<ApprovalOutcome>,
  ): Promise<ApprovalOutcome> {
    let initialRoute: ToolApprovalRoute
    try {
      initialRoute = this.toolApprovalRoute(request.agent)
    } catch {
      return 'unavailable'
    }
    if (initialRoute.state === 'none') return next()
    let reviewer: ApprovalReviewer
    try {
      const session = request.agent.session
      reviewer = approvalReviewerOf(session.snapshotEvents(), session.header.version)
    } catch {
      return 'unavailable'
    }
    const reviewRoute = reviewer === 'user'
      ? 'user'
      : reviewer === 'auto-review' && ctx.assistantPolicy.isAutoReviewEscalation(request)
        ? 'auto-escalation'
        : undefined
    if (reviewRoute === undefined) return reviewer === 'auto-review' ? next() : 'unavailable'
    if (initialRoute.state !== 'bound') return 'unavailable'
    const adapter = this.registry.get(
      initialRoute.binding.conversation.channel,
      initialRoute.binding.conversation.account,
    )
    const operationId = `tool-approval:${randomUUID()}`
    // Only a native Web owner may defer to the Web dialog. A headless Lark
    // request must not disappear into an unrelated remote browser waterfall.
    if (adapter?.capabilities.toolApprovals !== true || adapter.requestToolApproval === undefined) {
      if (initialRoute.binding.conversation.channel === 'web') return next()
      this.notifyToolApproval(request, initialRoute.binding, operationId, 'unavailable',
        '本次操作需要您授权，但当前渠道无法显示审批卡片。请检查机器人审批配置和连接后重试；本次不会执行该操作。')
      return 'unavailable'
    }

    // The TTL controller is installed BEFORE every pre-card wait, not just
    // before the adapter call. resolveToolApprovalAuthority is synchronous, but
    // the durability `sessions.flush()` between the two authority reads has no
    // cancellation of its own: a stuck flush listener used to hang the whole
    // approval waterfall for hours with no card dispatched and no expiry (real
    // headless-Lark observation). Everything from here on is bounded by the
    // same fail-closed deadline; abort races resolve 'cancelled' only when the
    // owning request itself was aborted, otherwise 'unavailable'.
    const expiresAt = Date.now() + this.config.toolApprovalTtlMs
    const controller = new AbortController()
    let requestCancelled = false
    const onRequestAbort = () => {
      requestCancelled = true
      controller.abort(request.signal?.reason)
    }
    request.signal?.addEventListener('abort', onRequestAbort, { once: true })
    if (signalAborted(request.signal)) {
      request.signal?.removeEventListener('abort', onRequestAbort)
      return 'cancelled'
    }
    const deadlineAbort = new Promise<ApprovalOutcome>(resolve => {
      controller.signal.addEventListener('abort', () => {
        resolve(requestCancelled ? 'cancelled' : 'unavailable')
      }, { once: true })
    })
    const timeout = setTimeout(() => {
      controller.abort(new Error('assistant-delivery tool approval timed out'))
    }, this.config.toolApprovalTtlMs)
    timeout.unref?.()
    const preparationTimeout = setTimeout(() => {
      controller.abort(new Error('assistant-delivery tool approval preparation timed out'))
    }, Math.min(this.config.toolApprovalTtlMs, this.config.toolApprovalPreparationTimeoutMs))
    preparationTimeout.unref?.()
    this.toolApprovalControllers.add(controller)

    let outcome: ApprovalOutcome
    // Declared outside the try block: the post-race authority re-check below
    // must compare against the exact authority that dispatched the card.
    let authority: ToolApprovalAuthority | undefined
    try {
      const preCard = await Promise.race([
        (async (): Promise<ToolApprovalAuthority | ApprovalOutcome> => {
          let authority: ToolApprovalAuthority | undefined
          try {
            authority = this.resolveToolApprovalAuthority(ctx, request)
          } catch {
            return 'unavailable'
          }
          if (authority === undefined || authority.binding.id !== initialRoute.binding.id) return 'unavailable'
          const sessions = ctx.get('sessions')
          if (sessions === undefined) return 'unavailable'
          try {
            if (!await sessions.flush(request.agent.session)) return 'unavailable'
          } catch {
            return 'unavailable'
          }
          if (signalAborted(request.signal)) return 'cancelled'
          if (controller.signal.aborted) return 'unavailable'
          let persisted: ToolApprovalAuthority | undefined
          try {
            persisted = this.resolveToolApprovalAuthority(ctx, request)
          } catch {
            return 'unavailable'
          }
          if (!sameToolApprovalAuthority(authority, persisted)) return 'unavailable'
          return authority
        })(),
        deadlineAbort,
      ])
      clearTimeout(preparationTimeout)
      if (typeof preCard === 'string') {
        if (preCard === 'unavailable') this.notifyToolApproval(request, initialRoute.binding, operationId, 'unavailable',
          '本次操作需要您授权，但审批卡片未能就绪。请先与机器人建立已配对的私聊，并检查连接后重试；本次不会执行该操作。')
        return preCard
      }
      const granted: ToolApprovalAuthority = preCard
      authority = granted

      const adapterRequest: DeliveryToolApprovalRequest = Object.freeze({
        operationId,
        bindingId: granted.binding.id,
        target: Object.freeze({
          conversation: Object.freeze({ ...granted.presentationBinding.conversation }),
          principal: Object.freeze({ ...granted.presentationBinding.principal }),
        }),
        expiresAt,
        actionHash: granted.actionHash,
        toolName: request.toolName,
        callId: granted.callId,
        ...(request.reason === undefined ? {} : { reason: request.reason }),
        arguments: granted.arguments,
      })
      // The actionable card is the primary notice. Do not enqueue text that claims a card
      // exists before the provider has accepted it; an adapter failure is reported below.
      const answer = Promise.resolve()
        .then(() => granted.adapter.requestToolApproval!(adapterRequest, controller.signal))
        .then<ApprovalOutcome, ApprovalOutcome>(value => value, () => 'unavailable')
      outcome = await Promise.race([answer, deadlineAbort])
    } finally {
      clearTimeout(timeout)
      clearTimeout(preparationTimeout)
      request.signal?.removeEventListener('abort', onRequestAbort)
      this.toolApprovalControllers.delete(controller)
    }
    if (signalAborted(request.signal)) return 'cancelled'
    if (outcome === 'unavailable') {
      this.notifyToolApproval(request, initialRoute.binding, operationId, 'unavailable',
        '本次操作需要您授权，但授权卡片未能送达、已超时或连接已中断；本次不会执行该操作。请检查飞书连接后重试。')
    }
    if (controller.signal.aborted || !this.active || Date.now() >= expiresAt) return 'unavailable'
    let current: ToolApprovalAuthority | undefined
    try {
      current = this.resolveToolApprovalAuthority(ctx, request)
    } catch {
      return 'unavailable'
    }
    if (authority === undefined || current === undefined || !sameToolApprovalAuthority(authority, current)) return 'unavailable'
    if (outcome === 'allowed-once') {
      try {
        // The tool guard ran before the native tool raised this approval. Do not
        // consume its budget a second time, but do re-check the mutable hard stop
        // as close as possible to releasing the owner's one-shot grant.
        const emergencyStop = this.policy.getEmergencyStop()
        // The owner granted this call; a later hard-stop is a Policy veto, not
        // a user rejection. `rejected` is reserved for the signed reject action
        // because upstream otherwise renders the false claim "the user rejected".
        if (emergencyStop.enabled) return 'unavailable'
        if (emergencyStop.version !== current.policyEmergencyVersion) return 'unavailable'
      } catch {
        return 'unavailable'
      }
    }
    return (approvalOutcomes as readonly unknown[]).includes(outcome) ? outcome : 'unavailable'
  }

  async acceptInbound(envelope: InboundEnvelope, recoverySignal?: AbortSignal): Promise<{
    duplicate: boolean
    inboxId: string
    status: InboxRecord['status']
  }> {
    this.assertActive()
    if (!this.acceptingAdmissions) {
      const parsed = parseDeliveryCommand(envelope)
      if (!isExactDeliveryCommand(parsed, 'stop')) {
        throw new AssistantDeliveryError('disposed', 'assistant-delivery service is shutting down')
      }
    }
    const accepted = this.deliveryStore.acceptInbound(envelope)
    let record = accepted.record
    if (!['received', 'authorized'].includes(record.status)) {
      return { duplicate: accepted.duplicate, inboxId: record.id, status: record.status }
    }
    // An explicitly allowlisted peer bot enters its own linked-principal lane.
    // It is still subject to the ordinary Policy ingest decision below and never
    // receives owner feedback/continuation behavior. The allowlist is re-read
    // for every provider-declared bot message: removing an entry revokes the
    // lane even while the old linked principal row is still active.
    const senderIsBot = envelope.metadata?.senderIsBot === 'true'
    const peerAuthority = senderIsBot ? this.peerAgentAuthority(envelope) : undefined
    if (senderIsBot && peerAuthority === undefined) {
      record = this.deliveryStore.deadLetterInbox(record.id, 'unauthorized-principal')
      return { duplicate: accepted.duplicate, inboxId: record.id, status: record.status }
    }
    if (peerAuthority !== undefined && !this.deliveryStore.isAuthorizedPrincipal(envelope.principal)) {
      const owner = this.deliveryStore.activeOwnerPrincipal()
      if (owner === undefined) {
        record = this.deliveryStore.deadLetterInbox(record.id, 'peer-owner-unavailable')
        return { duplicate: accepted.duplicate, inboxId: record.id, status: record.status }
      }
      try {
        this.deliveryStore.ensurePeerPrincipal(envelope.principal, owner.id, { reauthorize: true })
      } catch (error) {
        this.context.logger.warn(`assistant-delivery: peer principal admission failed: ${String(error)}`)
        record = this.deliveryStore.deadLetterInbox(record.id, 'peer-principal-unavailable')
        return { duplicate: accepted.duplicate, inboxId: record.id, status: record.status }
      }
    }
    if (!this.deliveryStore.isAuthorizedPrincipal(envelope.principal)) {
      record = this.deliveryStore.deadLetterInbox(record.id, 'unauthorized-principal')
      return { duplicate: accepted.duplicate, inboxId: record.id, status: record.status }
    }
    const decision = this.policy.authorize({ subject: { kind: 'external', id: externalPrincipalId(envelope.principal) },
      action: 'ingest', resource: { kind: 'message', id: `inbound:${envelope.channel}/${envelope.account}` },
      context: { initiator: 'external' } }, { idempotencyKey: `message-inbound:${record.id}` })
    if (decision.effect !== 'allow') {
      record = this.deliveryStore.deadLetterInbox(record.id, `policy-${decision.reasonCode}`)
      return { duplicate: accepted.duplicate, inboxId: record.id, status: record.status }
    }
    const sessionCommand = parseDeliveryCommand(envelope)
    if (isExactDeliveryCommand(sessionCommand, 'stop')) {
      return await this.runConversationTransition(envelope.conversation, async () => {
        await this.recoverPendingInbound(envelope, record.id, recoverySignal)
        const currentRecord = this.deliveryStore.getInbox(record.id)!
        if (!['received', 'authorized'].includes(currentRecord.status)) {
          return {
            duplicate: accepted.duplicate,
            inboxId: currentRecord.id,
            status: currentRecord.status,
          }
        }
        record = currentRecord
        const binding = await this.bindingForInbound(envelope, record.id, recoverySignal)
        if (binding === undefined) {
          const failed = this.deliveryStore.getInbox(record.id)!
          return { duplicate: accepted.duplicate, inboxId: failed.id, status: failed.status }
        }
        const fence = this.deliveryStore.cancelUndispatchedInboxBefore({
          bindingId: binding.id,
          beforeInboxId: record.id,
          failureCode: 'user-stopped-before-dispatch',
        })
        // Holding the transition while the live turn drains prevents a later
        // message from overtaking the durable stop acknowledgement.
        this.notifyWorkItemReplyCancellation(fence.replyChildItemIds ?? [])
        this.restartStore?.cancelForBinding(binding.id)
        const activeRuntime = this.runtime ?? (!this.acceptingAdmissions ? this.drainingRuntime : undefined)
        await activeRuntime?.cancelActive?.(binding, 'stop')
        let resolveTail!: () => void
        const tail = new Promise<void>(resolve => { resolveTail = resolve })
        this.midShutdownCommandTransitions.add(tail)
        try {
          await this.inbound.cancelUndispatchedClaims(fence.claimedInboxIds, 'stop')
          const stopBinding = this.deliveryStore.isSessionLeaseUnknown(binding.sessionId)
            ? await this.recoverUnknownLeaseOnStop(binding, record.id, recoverySignal)
            : binding
          record = this.deliveryStore.queueInbox(record.id, stopBinding.id)
          return { duplicate: accepted.duplicate, inboxId: record.id, status: record.status }
        } finally {
          resolveTail()
          this.midShutdownCommandTransitions.delete(tail)
        }
      }, !this.acceptingAdmissions)
    }

    // All accept-side binding decisions join this short conversation lock.
    // It serializes only durable admission (not Agent execution), and makes a
    // queued `/stop` or `/new` an unambiguous boundary for later arrivals.
    return await this.runConversationTransition(envelope.conversation, async () => {
      await this.recoverPendingInbound(envelope, record.id, recoverySignal)
      const currentRecord = this.deliveryStore.getInbox(record.id)!
      if (!['received', 'authorized'].includes(currentRecord.status)) {
        return {
          duplicate: accepted.duplicate,
          inboxId: currentRecord.id,
          status: currentRecord.status,
        }
      }
      record = currentRecord
      const binding = await this.bindingForInbound(envelope, record.id, recoverySignal)
      if (binding === undefined) {
        const failed = this.deliveryStore.getInbox(record.id)!
        return { duplicate: accepted.duplicate, inboxId: failed.id, status: failed.status }
      }
      // Slice 5: a reply to the exact delivered owner-question notice is
      // consumed here, before any Agent admission. Applied replies are
      // processed; a transient consumer failure leaves the Inbox pending.
      const attentionReply = this.inspectOwnerQuestionReply(record, binding)
      if (attentionReply !== 'none') {
        const current = this.deliveryStore.getInbox(record.id)!
        return { duplicate: accepted.duplicate, inboxId: current.id, status: current.status }
      }
      const feedback = this.inspectOwnerWorkItemFeedback(record, binding)
      const splitContinuation = feedback.kind !== 'none' && feedback.continuation
      if (feedback.kind === 'ready') {
        // One reply may carry a result and an explicit continuation. They are two
        // independently fenced decisions: admit both atomically when both lanes
        // are permitted, otherwise record the result alone and record the reason.
        let admittedContinuation = false
        if (splitContinuation) {
          const report = this.prepareWorkItemReply(record, binding)
          if (report !== undefined) {
            try {
              this.deliveryStore.admitOwnerWorkItemFeedbackWithReply({ feedback: feedback.source, binding, report, fence: feedback.fence })
              admittedContinuation = true
            } catch (error) {
              // The combined transaction rolled back; fall back to the result lane
              // only. A failed result fence re-throws on that fallback, as before.
              this.context.logger.warn(`assistant-delivery: mixed owner feedback continuation admission failed: ${String(error)}`)
            }
          }
        }
        if (!admittedContinuation) {
          this.deliveryStore.workItemFeedback.admit(feedback.source, feedback.fence)
          if (splitContinuation) this.recordPartialMixedFeedbackAdmission(record, 'continuation-not-admitted')
        }
        if (admittedContinuation) this.notifyWorkItemReplyPending()
        void this.drainWorkItemFeedback().catch(() => { /* durable intent retries on maintenance */ })
        return { duplicate: accepted.duplicate, inboxId: record.id, status: 'processed' }
      }
      // A pure recognized result never becomes execution when feedback permission
      // is absent; only an explicit continuation in the same reply may proceed.
      const continuationAllowed = feedback.kind === 'none'
        || (feedback.kind === 'ordinary' && splitContinuation)
      if (continuationAllowed && this.admitWorkItemReply(record, binding)) {
        const handedOff = this.deliveryStore.getInbox(record.id)!
        this.notifyWorkItemReplyPending()
        if (feedback.kind === 'ordinary') this.recordPartialMixedFeedbackAdmission(record, 'feedback-not-admitted')
        return { duplicate: accepted.duplicate, inboxId: handedOff.id, status: handedOff.status }
      }
      if (feedback.kind === 'ordinary' && splitContinuation) this.recordPartialMixedFeedbackAdmission(record, 'neither-lane-admitted')
      let targetBinding = binding
      if (envelope.kind === 'text') {
        targetBinding = await this.maybeRolloverBindingBeforeTurn(binding, recoverySignal)
      }
      record = this.deliveryStore.queueInbox(record.id, targetBinding.id)
      if (this.launchBusyFrontSteerIfEligible(targetBinding, envelope, record.id)) {
        this.flushCoalesceBatch(targetBinding.id)
      } else if (!this.scheduleInboundCoalesceIfEligible(targetBinding, envelope, record.id)) {
        this.flushCoalesceBatch(targetBinding.id)
        this.kickTick()
      }
      return { duplicate: accepted.duplicate, inboxId: record.id, status: record.status }
    })
  }

  /**
   * Deterministic backend classification of one authenticated owner reply to an
   * exact report. The legacy closed whole-sentence grammar stays in force unless
   * the widened coverage opt-in is on; no caller text is reinterpreted as an
   * instruction, and no model is called.
   */
  private parseWorkItemFeedback(envelope: InboundEnvelope): Readonly<{
    selection: WorkItemFeedbackSelection
    continuation: boolean
  }> | undefined {
    if ((envelope.attachments?.length ?? 0) !== 0) return undefined
    if (envelope.kind === 'text') {
      const text = envelope.text.trim()
      if (!this.widenedNaturalFeedbackCoverage()) {
        if (!/^(?:问题解决了|已经解决了|现在解决了|还是不行|还没解决|问题还没解决|撤回刚才的任务反馈|撤回我刚才的任务反馈)[。.!！]?$/u.test(text)) return undefined
        const value = parseNaturalObjectiveFeedback(text)
        return value === undefined ? undefined : { selection: { kind: 'natural', value }, continuation: false }
      }
      const parsed = parseNaturalOwnerReply(text)
      return parsed === undefined ? undefined : {
        selection: { kind: 'natural', value: parsed.status },
        continuation: parsed.continuation && this.mixedNaturalFeedbackIntent(),
      }
    }
    const command = parseDeliveryCommand(envelope)
    if (command?.name !== 'feedback') return undefined
    const parsed = parseFeedbackCommand(command.rawInput)
    return ['objective','objective-status','objective-revision'].includes(parsed.kind)
      ? { selection: { kind: 'explicit', command: parsed as import('./feedback-command.js').ObjectiveCommand }, continuation: false }
      : undefined
  }
  private workItemFeedbackPermission(binding: ConversationBinding, registration: WorkItemReplyConsumerRegistration): boolean {
    return this.policy.evaluate({ subject:{kind:'external',id:externalPrincipalId(binding.principal),workspace:binding.workspace,principal:externalPrincipalId(binding.principal)},
      action:'feedback-work-items',resource:{kind:'automation',id:registration.continuationAutomationId},context:{initiator:'external'} }).effect === 'allow'
  }
  /**
   * Inspect one Inbox as an authenticated owner result reply to an exact report.
   * `ready` carries the frozen source plus its live admission fence; `ordinary`
   * keeps the historical "recognized result but separate feedback permission
   * absent" outcome and never admits the result lane by itself. The
   * `continuation` flag is a deterministic classification only.
   */
  private inspectOwnerWorkItemFeedback(inbox: InboxRecord, binding: ConversationBinding):
    | Readonly<{ kind: 'none' }>
    | Readonly<{ kind: 'ordinary'; continuation: boolean }>
    | Readonly<{ kind: 'ready'; source: WorkItemFeedbackSource; fence: () => void; continuation: boolean }> {
    const registration = this.currentWorkItemReplyConsumer()
    const parsed = this.parseWorkItemFeedback(inbox.envelope)
    if (!registration || registration.feedbackEnabled !== true || parsed === undefined || !inbox.envelope.metadata?.replyToProviderMessageId) return { kind: 'none' }
    const report = this.deliveryStore.workItemReplies.replyReport(inbox.channel, inbox.account, inbox.envelope.metadata.replyToProviderMessageId)
    if (!report || !['accepted', 'delivered', 'read'].includes(report.outbox.status) || !report.outbox.providerMessageId
      || workItemReplyCanonical(report.outbox.intent.target.conversation) !== workItemReplyCanonical(inbox.envelope.conversation)
      || workItemReplyCanonical(report.outbox.intent.target.principal) !== workItemReplyCanonical(binding.principal)) return { kind: 'none' }
    let target: WorkItemReportTarget
    try {
      const payload = this.workItemOutboxReportPayload(report.outbox.intent)
      target = this.inspectWorkItemReport({ sourceId: registration.sourceId, itemId: report.target.itemId, reportRevision: report.target.reportRevision,
        bindingId: report.outbox.intent.bindingId, idempotencyKey: report.outbox.intent.idempotencyKey, ...payload }, true)
    } catch { return { kind: 'none' } }
    if (workItemReplyCanonical(target) !== workItemReplyCanonical(report.target)) return { kind: 'none' }
    const continuation = parsed.continuation
    // A recognized result must not be converted into execution when its separate feedback permission is absent.
    if (!this.workItemFeedbackPermission(binding, registration)) return { kind: 'ordinary', continuation }
    const source: WorkItemFeedbackSource = { protocol: 'assistant-delivery/work-item-feedback/v1', inboxId: inbox.id, envelopeHash: inbox.envelopeHash,
      inputText: inbox.envelope.text, inputSha256: createHash('sha256').update(inbox.envelope.text).digest('hex'), admissionCursor: inbox.admissionCursor, occurredAt: inbox.receivedAt,
      owner: target.owner, principalId: externalPrincipalId(binding.principal), binding: { id: binding.id, version: binding.version, generation: binding.generation }, scope: target.scope,
      target: { outboxId: report.outbox.id, providerMessageId: report.outbox.providerMessageId, itemId: target.itemId, reportRevision: target.reportRevision, reportDigest: target.reportDigest, streamId: target.streamId }, selection: parsed.selection,
      operationId: `owner-work-item-feedback:${createHash('sha256').update(JSON.stringify([inbox.id, inbox.envelopeHash])).digest('hex')}` }
    const fence = () => {
      const current = this.currentWorkItemReplyConsumer(), owner = this.ownerLineageForBinding(binding), active = this.deliveryStore.getBinding(binding.id)
      if (current !== registration || current?.feedbackEnabled !== true || workItemReplyCanonical(owner) !== workItemReplyCanonical(source.owner)
        || workItemReplyCanonical(active) !== workItemReplyCanonical(binding) || !this.workItemFeedbackPermission(binding, registration)) throw new Error('feedback admission authority changed')
    }
    return { kind: 'ready', source, fence, continuation }
  }

  /** One deterministic, non-durable record when a mixed reply could only admit one lane. */
  private recordPartialMixedFeedbackAdmission(
    inbox: Readonly<InboxRecord>,
    reason: 'continuation-not-admitted' | 'feedback-not-admitted' | 'neither-lane-admitted',
  ): void {
    this.context.logger.warn(`assistant-delivery: mixed owner feedback ${inbox.id} admitted partially (${reason})`)
  }
  /** Passing an explicit registration makes this the callback-free final local authority check. */
  private workItemFeedbackFence(intent: WorkItemFeedbackIntent, recorded=false, expectedRegistration?:WorkItemReplyConsumerRegistration): WorkItemReplyConsumerRegistration {
    const registration=expectedRegistration ?? this.currentWorkItemReplyConsumer(), source=intent.source
    const current=this.deliveryStore.workItemFeedback.get(source.inboxId)
    const inbox=this.deliveryStore.getInbox(source.inboxId), original=this.deliveryStore.getBinding(source.binding.id)
    const binding=recorded && original ? this.deliveryStore.getActiveBinding(original.conversation) : original
    if(!this.active || !registration || this.workItemReplyConsumer!==registration || registration.feedbackEnabled!==true || !current || current.state==='cancelled' || (current.state==='conflict' && !recorded)
      || current.state!==intent.state || current.sourceDigest!==intent.sourceDigest || !inbox || inbox.status!=='processed' || inbox.bindingId!==source.binding.id
      || inbox.envelopeHash!==source.envelopeHash || inbox.envelope.text!==source.inputText || !binding || binding.status!=='active'
      || (!recorded && (binding.id!==source.binding.id || binding.version!==source.binding.version || binding.generation!==source.binding.generation))
      || workItemReplyCanonical(this.ownerLineageForBinding(binding))!==workItemReplyCanonical(source.owner)
      || binding.workspace!==source.scope.workspace || binding.agentPreset!==source.scope.preset
      || !this.workItemFeedbackPermission(binding,registration))throw new Error('work item feedback authority changed')
    return registration
  }
  private workItemFeedbackProof(intent: WorkItemFeedbackIntent, recorded=false): { capability:unknown;proof:Readonly<TrustedWorkItemOwnerFeedbackProof>;registration:WorkItemReplyConsumerRegistration;peerIdentity:unknown }|undefined {
    const registration=this.workItemFeedbackFence(intent,recorded), source=intent.source
    const report=this.deliveryStore.workItemReplies.replyReport(this.deliveryStore.getInbox(source.inboxId)!.channel,this.deliveryStore.getInbox(source.inboxId)!.account,source.target.providerMessageId)
    if(!report || report.outbox.id!==source.target.outboxId || !['accepted','delivered','read'].includes(report.outbox.status))throw new Error('work item feedback report changed')
    const payload=this.workItemOutboxReportPayload(report.outbox.intent)
    const target=this.inspectWorkItemReport({sourceId:registration.sourceId,itemId:source.target.itemId,reportRevision:source.target.reportRevision,
      bindingId:report.outbox.intent.bindingId,idempotencyKey:report.outbox.intent.idempotencyKey,...payload},true)
    if(workItemReplyCanonical(target)!==workItemReplyCanonical(report.target))throw new Error('work item feedback target changed')
    this.workItemFeedbackFence(intent,recorded)
    const peer=this.context.get('assistantWorkItems' as never,false) as unknown as {issueOwnerWorkItemFeedbackTarget?(input:{itemId:string;reportRevision:number;reportDigest:string}):unknown;resolveOwnerWorkItemFeedbackTarget?(capability:unknown):Readonly<TrustedWorkItemOwnerFeedbackProof>|undefined}|undefined
    if(!peer?.issueOwnerWorkItemFeedbackTarget || !peer.resolveOwnerWorkItemFeedbackTarget)return undefined
    const capability=peer.issueOwnerWorkItemFeedbackTarget({itemId:source.target.itemId,reportRevision:source.target.reportRevision,reportDigest:source.target.reportDigest})
    this.workItemFeedbackFence(intent,recorded)
    if(capability===undefined)return undefined
    const proof=peer.resolveOwnerWorkItemFeedbackTarget(capability)
    if(workItemPeerIdentity(this.context.get('assistantWorkItems' as never,false))!==workItemPeerIdentity(peer) || this.workItemFeedbackFence(intent,recorded,registration)!==registration)return undefined
    if(!proof)return undefined
    if(proof.protocol!=='assistant-work-items/owner-report-feedback/v1' || proof.itemId!==source.target.itemId || proof.reportRevision!==source.target.reportRevision
      || proof.reportDigest!==source.target.reportDigest || proof.sourceId!==registration.sourceId || proof.scope.workspace!==source.scope.workspace || proof.scope.preset!==source.scope.preset
      || proof.owner.principalRecordId!==source.owner.principalRecordId || proof.owner.principalVersion!==source.owner.principalVersion || proof.owner.principalId!==source.principalId
      || proof.originBindingId!==report.binding.id || proof.production.quiescent!==true || proof.production.budgetSettlementState!=='finalized'
      || !/^[a-f0-9]{64}$/u.test(proof.proofDigest))throw new Error('work item feedback proof mismatch')
    const {proofDigest:observedDigest,...unsignedProof}=proof
    if(workItemReplyDigest(unsignedProof)!==observedDigest)throw new Error('noncanonical work item feedback proof')
    if(intent.proofDigest!==undefined && intent.proofDigest!==proof.proofDigest)throw new Error('frozen work item feedback proof changed')
    return {capability,proof,registration,peerIdentity:workItemPeerIdentity(peer)}
  }
  private drainWorkItemFeedback():Promise<void>{
    if(this.workItemFeedbackFlight)return this.workItemFeedbackFlight
    const flight=this.runWorkItemFeedback().finally(()=>{if(this.workItemFeedbackFlight===flight)this.workItemFeedbackFlight=undefined})
    this.workItemFeedbackFlight=flight;return flight
  }
  private async runWorkItemFeedback():Promise<void>{
    if(!this.active || this.currentWorkItemReplyConsumer()?.feedbackEnabled!==true)return
    this.drainWorkItemFeedbackAcks()
    if(!this.evaluationSink)return
    const page=this.deliveryStore.workItemFeedback.pending(this.workItemFeedbackCursor,100)
    this.workItemFeedbackCursor=page.length===100?page.at(-1)!.source.admissionCursor.sequence:0
    for(let intent of page){
      if(!this.active)return
      try{
        const resolved=this.workItemFeedbackProof(intent);if(!resolved)continue
        const {proof,capability}=resolved
        const sink:DeliveryEvaluationSinkRegistration|undefined=this.evaluationSink
        if(!sink || sink.registration.ownerRevisionProtocol!=='owner-objective-revision/v2' || !sink.registration.inspect)continue
        const source=intent.source,initialKey=`work-item-owner-initial:${workItemReplyDigest([source.scope,source.target.itemId,source.owner])}`
        const claimsFor=(command:import('./feedback-command.js').ObjectiveCommand):TrustedDeliveryEvaluationClaims=>({scope:source.scope,situation:`work-item:${proof.itemKind}`,
          subjectKind:'work-item',subjectRef:source.target.itemId,runId:proof.production.runId,outboxId:source.target.outboxId,chatId:this.deliveryStore.getInbox(source.inboxId)!.envelope.conversation.chat,
          principalId:source.principalId,bindingId:source.binding.id,workItemOutcomeCapability:capability,
          objectiveStatus:command.kind==='objective-status'?'achieved':command.objectiveStatus,
          ownerCommand:{...source.owner,operationId:source.operationId,action:command.kind==='objective-revision'?command.action:'initial',...(command.kind==='objective-revision'?{expectedVersion:command.expectedVersion,previousStatus:command.previousStatus}:{})},
          occurredAt:source.occurredAt,initialIdempotencyKey:initialKey,idempotencyKey:command.kind==='objective-revision'?source.operationId:initialKey})
        const inspectClaims=claimsFor({kind:'objective-status'}),inspectCapability=sink.registration.issueCapability(inspectClaims)
        if(this.evaluationSink?.token!==sink.token)continue
        this.workItemFeedbackFence(intent)
        const current=sink.registration.inspect(inspectCapability)
        this.workItemFeedbackFence(intent)
        if(this.evaluationSink?.token!==sink.token)continue
        const evaluation=this.context.get('assistantEvaluation' as never,false) as AssistantEvaluationService|undefined
        const projection=evaluation?.getTrustedWorkItemLearningProjection({scope:evaluation.canonicalHostScope(source.scope),itemId:source.target.itemId})
        this.workItemFeedbackFence(intent)
        if(intent.state==='pending'){
          const selection=source.selection
          let command:import('./feedback-command.js').ObjectiveCommand
          if(selection.kind==='explicit')command=selection.command
          else if(selection.value==='withdraw' && (!current || current.objectiveStatus==='unknown')){
            this.deliveryStore.workItemFeedback.settle(source.inboxId,'conflict',undefined,()=>{this.workItemFeedbackFence(intent)});continue
          }else if(current && selection.value===current.objectiveStatus)command={kind:'objective-status'}
          else command=current?{kind:'objective-revision',action:selection.value==='withdraw'?'withdraw':'correct',expectedVersion:current.version,previousStatus:current.objectiveStatus,objectiveStatus:selection.value==='withdraw'?'unknown':selection.value}
            :{kind:'objective',objectiveStatus:selection.value as import('./feedback-command.js').ObjectiveFeedbackStatus}
          intent=this.deliveryStore.workItemFeedback.freeze(source.inboxId,command,proof.proofDigest,()=>{this.workItemFeedbackFence(intent)})
        }
        if(intent.state!=='frozen' || !intent.command)continue
        const command=intent.command
        if(command.kind==='objective-status'){
          this.deliveryStore.workItemFeedback.settle(source.inboxId,'recorded',{version:current?.version??0,objectiveStatus:current?.objectiveStatus??'unknown',...(projection?.objective?.outcomeId?{outcomeId:projection.objective.outcomeId}:{})},()=>{this.workItemFeedbackFence(intent)});continue
        }
        const claims=claimsFor(command),receipt=sink.registration.issueCapability(claims)
        this.workItemFeedbackFence(intent)
        if(this.evaluationSink?.token!==sink.token)continue
        const outcome=sink.registration.append({capabilityReceipt:receipt,runId:claims.runId,outboxId:claims.outboxId,chatId:claims.chatId,principalId:claims.principalId,bindingId:claims.bindingId,idempotencyKey:claims.idempotencyKey})
        const settled=this.deliveryStore.workItemFeedback.get(source.inboxId)
        if(this.evaluationSink?.token!==sink.token || !outcome.ownerFeedbackState || settled?.state!=='recorded'
          || settled.canonical?.outcomeId!==outcome.id)continue
        this.workItemFeedbackFence(settled)
        if((command.kind==='objective-revision' && command.action==='correct')
          || command.objectiveStatus==='not-achieved' || command.objectiveStatus==='partial'){
          try{
            const raySelf=this.raySelfRuntime()
            if(raySelf?.recordGrowthEvent && this.deliveryStore.markGrowthEventEmitted(source.inboxId,'owner-correction')){
              raySelf.recordGrowthEvent({category:'owner-correction',metricKey:'work-item-feedback',subjectId:source.inboxId,detail:{objectiveStatus:command.objectiveStatus}})
            }
          }catch{}
        }
      }catch(error){
        if(typeof error==='object' && error!==null && 'code' in error && ['version-conflict','idempotency-conflict'].includes(String(error.code))){
          this.deliveryStore.workItemFeedback.settle(intent.source.inboxId,'conflict',undefined,()=>{this.workItemFeedbackFence(intent)})
        }
        // Dependency absence and unknown append outcomes remain durable; no foreground or worker replay.
      }
    }
    if(this.active)this.drainWorkItemFeedbackAcks()
  }

  private drainWorkItemFeedbackAcks():void{
    const page=this.deliveryStore.workItemFeedback.pendingAcknowledgements(this.workItemFeedbackAckCursor,100)
    this.workItemFeedbackAckCursor=page.length===100?page.at(-1)!.source.admissionCursor.sequence:0
    for(const intent of page){
      try{
        const registration=this.workItemFeedbackFence(intent,true)
        const original=this.deliveryStore.getBinding(intent.source.binding.id)!,binding=this.deliveryStore.getActiveBinding(original.conversation)!
        const text=intent.state==='conflict'?'任务反馈版本已变化，本次更改未生效。请回复原报告发送 /feedback status 查看当前版本。'
          :intent.canonical?.version===0?'查询时该工作项暂无已记录反馈。':objectiveStateMessage(intent.canonical!).replace('当前任务反馈：',intent.command?.kind==='objective-status'?'查询时的任务反馈：':'本次已记录任务反馈：')
        this.enqueueBackgroundAuthorized({sourceId:registration.sourceId,workspace:binding.workspace,bindingId:binding.id,
          idempotencyKey:`feedback:${intent.source.inboxId}:ack`,text,format:'plain'},undefined,
        // Host-authored result ACK: the Host always declares its purpose through the lane (WP19).
        {lane:'background',lanePurpose:{purpose:'result'}})
      }catch{/* Recording is independent of send authority; only an absent Outbox is retried. */}
    }
  }

  withOwnerWorkItemFeedbackWriterFence<T>(registration:Readonly<TrustedDeliveryEvaluationRegistration>,claims:Readonly<TrustedDeliveryEvaluationClaims>,proofDigest:string,callback:()=>T):T{
    this.assertActive()
    const sink=this.evaluationSink
    if(!sink || sink.registration!==registration || !registrationOwnedByEvaluation(registration)
      || claims.subjectKind!=='work-item' || !claims.ownerCommand)throw new Error('work item owner writer registration is not current')
    const consumer=this.currentWorkItemReplyConsumer()
    const peer=this.context.get('assistantWorkItems' as never,false) as unknown as {resolveOwnerWorkItemFeedbackTarget?(capability:unknown):Readonly<TrustedWorkItemOwnerFeedbackProof>|undefined}|undefined
    const peerIdentity=workItemPeerIdentity(peer)
    if(!consumer || consumer.feedbackEnabled!==true || typeof peer?.resolveOwnerWorkItemFeedbackTarget!=='function')throw new Error('work item feedback producer is not current')
    return this.deliveryStore.workItemFeedback.withOwnerWriterFence(claims.ownerCommand.operationId,intent=>{
      const source=intent.source,command=intent.command
      const initialKey=`work-item-owner-initial:${workItemReplyDigest([source.scope,source.target.itemId,source.owner])}`
      if(claims.initialIdempotencyKey!==initialKey || claims.idempotencyKey!==(command?.kind==='objective-revision'?source.operationId:initialKey))throw new Error('owner feedback operation identity changed')
      if(!command || command.kind==='objective-status' || intent.proofDigest!==proofDigest || source.operationId!==claims.ownerCommand!.operationId
        || workItemReplyCanonical(source.scope)!==workItemReplyCanonical(claims.scope) || source.target.itemId!==claims.subjectRef
        || source.target.outboxId!==claims.outboxId || source.binding.id!==claims.bindingId || source.principalId!==claims.principalId
        || claims.chatId!==this.deliveryStore.getInbox(source.inboxId)!.envelope.conversation.chat || claims.occurredAt!==source.occurredAt
        || claims.objectiveStatus!==command.objectiveStatus
        || workItemReplyCanonical(claims.ownerCommand)!==workItemReplyCanonical({...source.owner,operationId:source.operationId,
          action:command.kind==='objective-revision'?command.action:'initial',...(command.kind==='objective-revision'?{expectedVersion:command.expectedVersion,previousStatus:command.previousStatus}:{})}))throw new Error('frozen work item feedback claims changed')
      // Complete every ownership callback before one final bounded production
      // resolve. No producer callback runs between that proof and the write.
      if(this.currentWorkItemReplyConsumer()!==consumer || this.evaluationSink?.token!==sink.token)throw new Error('feedback writer generation changed')
      const finalProof=peer!.resolveOwnerWorkItemFeedbackTarget!(claims.workItemOutcomeCapability)
      if(!finalProof || finalProof.proofDigest!==proofDigest || workItemPeerIdentity(this.context.get('assistantWorkItems' as never,false))!==peerIdentity
        || this.evaluationSink?.token!==sink.token)throw new Error('production proof changed after writer ownership callbacks')
      const {proofDigest:finalDigest,...finalUnsigned}=finalProof
      if(workItemReplyDigest(finalUnsigned)!==finalDigest)throw new Error('final production proof digest changed')
      this.workItemFeedbackFence(intent,false,consumer)
      return callback()
    },(intent,result)=>{
      const value=result as Partial<import('@dsh-ray/assistant-evaluation').StoredOutcome>
      const command=intent.command!
      if(!value || typeof value!=='object' || !value.id || !value.ownerFeedbackState || command.kind==='objective-status'
        || value.ownerFeedbackState.objectiveStatus!==claims.objectiveStatus
        || value.ownerFeedbackState.version!==(command.kind==='objective-revision'?command.expectedVersion+1:1)
        || value.objectiveStatus!==claims.objectiveStatus || value.idempotencyKey!==claims.idempotencyKey
        || workItemReplyCanonical(value.scope)!==workItemReplyCanonical(claims.scope)
        || value.source?.kind!=='user-feedback' || value.source.id!=='assistant-delivery/typed-owner-feedback'
        || !value.evidence?.some(ref=>ref.kind==='work-item-owner-result' && ref.ref===intent.source.target.itemId)
        || !value.evidence?.some(ref=>ref.kind==='work-item-production-proof' && ref.ref===claims.runId && ref.digest===proofDigest))throw new Error('canonical work item feedback result changed')
      if(this.evaluationSink?.token!==sink.token)throw new Error('feedback writer registration changed before ACK')
      this.workItemFeedbackFence(intent,false,consumer)
      return {...value.ownerFeedbackState,outcomeId:value.id}
    })
  }

  workItemReplyProtocolVersion(): 1 { return 1 }

  private currentWorkItemReplyConsumer(): WorkItemReplyConsumerRegistration | undefined {
    const registration = this.workItemReplyConsumer
    const peer = this.context.get('assistantWorkItems' as never, false) as unknown as {
      ownsWorkItemReplyRegistration?(value: WorkItemReplyConsumerRegistration): boolean
    } | undefined
    return this.active && registration !== undefined && peer?.ownsWorkItemReplyRegistration?.(registration) === true ? registration : undefined
  }

  registerWorkItemReplyConsumer(registration: WorkItemReplyConsumerRegistration): () => void {
    this.assertActive()
    if (!registration || registration.protocol !== 1 || typeof registration.sourceId !== 'string' || !registration.sourceId
      || typeof registration.continuationAutomationId !== 'string' || !registration.continuationAutomationId
      || ['inspectReport','inspectChild','onPending','onCancelled'].some(key => typeof registration[key as keyof WorkItemReplyConsumerRegistration] !== 'function')) {
      throw new AssistantDeliveryError('runtime-conflict', 'invalid work item reply consumer')
    }
    if (this.workItemReplyConsumer !== undefined) throw new AssistantDeliveryError('runtime-conflict', 'work item reply consumer already registered')
    this.workItemReplyConsumer = registration
    if (this.currentWorkItemReplyConsumer() !== registration) {
      this.workItemReplyConsumer = undefined
      throw new AssistantDeliveryError('runtime-conflict', 'work item reply consumer lacks current producer ownership')
    }
    let live = true
    // Registered callbacks run synchronously and only receive committed state.
    // The consumer schedules its own bounded drain; Delivery owns no extra loop.
    this.notifyWorkItemReplyPending()
    void this.drainWorkItemFeedback().catch(() => { /* durable feedback retries */ })
    return () => { if (live) { live = false; if (this.workItemReplyConsumer === registration) this.workItemReplyConsumer = undefined } }
  }

  /**
   * WP20 intake: one observer, owned by the current WorkItems service, receives
   * a metadata-only signal per adapter observation. Delivery adds only the
   * read-only allowlist and tracked-report-thread facts; it writes nothing.
   */
  registerInboundIntakeObserver(observer: DeliveryInboundIntakeObserver): () => void {
    this.assertActive()
    if (!observer || observer.protocol !== 1 || typeof observer.observe !== 'function') throw new AssistantDeliveryError('runtime-conflict', 'invalid inbound intake observer')
    if (this.inboundIntakeObserver !== undefined) throw new AssistantDeliveryError('runtime-conflict', 'inbound intake observer already registered')
    this.inboundIntakeObserver = observer
    if (this.currentInboundIntakeObserver() !== observer) {
      this.inboundIntakeObserver = undefined
      throw new AssistantDeliveryError('runtime-conflict', 'inbound intake observer lacks current WorkItems ownership')
    }
    let live = true
    return () => { if (live) { live = false; if (this.inboundIntakeObserver === observer) this.inboundIntakeObserver = undefined } }
  }

  private currentInboundIntakeObserver(): DeliveryInboundIntakeObserver | undefined {
    const observer = this.inboundIntakeObserver
    if (!this.active || observer === undefined) return undefined
    const peer = this.context.get('assistantWorkItems' as never, false) as unknown as {
      ownsInboundIntakeObserver?(value: DeliveryInboundIntakeObserver): boolean
    } | undefined
    return peer?.ownsInboundIntakeObserver?.(observer) === true ? observer : undefined
  }

  /** Best-effort and side-effect free: any invalid input or observer failure is dropped. */
  private observeInbound(observation: Readonly<DeliveryInboundObservation>): void {
    try {
      const observer = this.currentInboundIntakeObserver()
      if (observer === undefined) return
      const extended = observer as IntakeObserverWithObjective
      const withText = observer.acceptsSourceText === true
      const withObjective = withText && extended.acceptsIntakeObjective === true
      const acceptanceObjective = typeof extended.acceptanceObjective === 'string'
        && extended.acceptanceObjective.length > 0
        && extended.acceptanceObjective.isWellFormed()
        && !extended.acceptanceObjective.includes('\u0000')
        && Buffer.byteLength(extended.acceptanceObjective, 'utf8') <= MAX_INBOUND_INTAKE_OBJECTIVE_BYTES
        ? extended.acceptanceObjective : undefined
      const originBindingId = typeof extended.originBindingId === 'string' && extended.originBindingId.length > 0
        ? extended.originBindingId : undefined
      const maxObjectiveBytes = typeof extended.maxObjectiveBytes === 'number'
        && Number.isSafeInteger(extended.maxObjectiveBytes) && extended.maxObjectiveBytes >= 1
        ? Math.min(extended.maxObjectiveBytes, MAX_INBOUND_INTAKE_OBJECTIVE_BYTES)
        : MAX_INBOUND_INTAKE_OBJECTIVE_BYTES
      const signal = this.inboundIntakeSignal(observation, {
        withText,
        withObjective,
        acceptanceObjective,
        originBindingId,
        maxObjectiveBytes,
      })
      if (signal !== undefined) observer.observe(signal)
    } catch (error) {
      this.context.logger.debug(`assistant-delivery: inbound intake observation dropped: ${String(error)}`)
    }
  }

  /** Subscribe to foreground task completion or inbound reply persistence notifications. */
  onForegroundTaskCompletion(listener: () => void): () => void {
    this.assertActive()
    if (typeof listener !== 'function') {
      throw new AssistantDeliveryError('runtime-conflict', 'invalid foreground task completion listener')
    }
    this.foregroundTaskCompletionListeners.add(listener)
    return () => { this.foregroundTaskCompletionListeners.delete(listener) }
  }

  private notifyForegroundTaskCompletion(): void {
    if (!this.active) return
    for (const listener of Array.from(this.foregroundTaskCompletionListeners)) {
      try { listener() } catch { /* Consumer recovery reconciles durably on startup/fallback cron. */ }
    }
  }

  private prepareIntakeAcceptance(
    input: Readonly<DeliveryInboundObservation>,
    key: Readonly<ExternalPrincipalKey>,
    principalRecord: ReturnType<DeliveryStore['getPrincipal']>,
    senderAllowlisted: boolean,
    threadFollowUp: boolean,
    options: IntakeSignalBuildOptions,
  ): Readonly<{ contractId: string; contractDigest: string }> | undefined {
    // Only prepare verifier contracts for inferred allowlisted candidates when
    // an active owner binding and verifier producer are both bound.
    const inferredCandidate = senderAllowlisted && ((!input.addressed && !threadFollowUp) || input.senderIsBot)
    if (!inferredCandidate || principalRecord === undefined) return undefined
    const sink = this.acceptanceSink
    if (sink === undefined || typeof options.originBindingId !== 'string' || options.originBindingId.length === 0) {
      return undefined
    }
    const binding = this.deliveryStore.getBinding(options.originBindingId)
    if (binding === undefined || binding.status !== 'active'
      || binding.principal.channel !== key.channel || binding.principal.account !== key.account) {
      return undefined
    }
    const bindingPrincipal = this.deliveryStore.getPrincipal(binding.principal)
    const owner = this.ownerLineageForBinding(binding)
    if (owner === undefined || bindingPrincipal === undefined
      || bindingPrincipal.id !== principalRecord.id || bindingPrincipal.version !== principalRecord.version) {
      return undefined
    }
    const objective = options.acceptanceObjective ?? input.text
    if (typeof objective !== 'string' || objective.length === 0) return undefined
    try {
      const prepared = sink.registration.prepare(Object.freeze({
        scope: Object.freeze({ workspace: binding.workspace, preset: binding.agentPreset }),
        owner: Object.freeze({ principalRecordId: owner.principalRecordId, principalVersion: owner.principalVersion }),
        task: Object.freeze({ kind: 'foreground-turn' as const, ref: `intake:${key.channel}:${key.account}:${input.eventId}` }),
        objective,
      }))
      if (prepared === null) return undefined
      return Object.freeze({ contractId: prepared.contractId, contractDigest: prepared.contractDigest })
    } catch {
      return undefined
    }
  }

  private inboundIntakeSignal(
    input: Readonly<DeliveryInboundObservation>,
    buildOptions: boolean | IntakeSignalBuildOptions = false,
  ): Readonly<DeliveryInboundIntakeSignal> | undefined {
    const options: IntakeSignalBuildOptions = typeof buildOptions === 'boolean' ? { withText: buildOptions } : buildOptions
    const withText = options.withText
    const principal = input?.principal, conversation = input?.conversation
    const text = (value: unknown): value is string => typeof value === 'string' && value.length > 0 && value.length <= 256
    if (!principal || !conversation || !text(input.eventId) || !text(principal.channel) || !text(principal.account)
      || !text(principal.tenant) || !text(principal.user) || !text(conversation.chat)
      || (conversation.kind !== 'dm' && conversation.kind !== 'group')
      || typeof input.addressed !== 'boolean' || typeof input.senderIsBot !== 'boolean'
      || !Number.isSafeInteger(input.occurredAt) || input.occurredAt < 0
      || (input.replyToProviderMessageId !== undefined && !text(input.replyToProviderMessageId))
      || (input.contentDigest !== undefined && !/^[0-9a-f]{64}$/u.test(input.contentDigest))
      || !/^[a-z][a-z0-9-]{0,54}$/u.test(principal.channel)) return undefined
    const key: ExternalPrincipalKey = { channel: principal.channel, account: principal.account, tenant: principal.tenant, user: principal.user }
    // Only the owner role is a trusted intake sender. A linked peer bot is
    // authorized to converse, but its messages must stay `inferred`/filtered
    // rather than entering the owner work-item allowlist.
    const principalRecord = this.deliveryStore.getPrincipal(key)
    const senderAllowlisted = principalRecord?.status === 'active' && principalRecord.role === 'owner'
    // A follow-up counts only from an allowlisted sender replying, in the same
    // conversation, to a delivered WorkItems report.
    let threadFollowUp = false
    if (senderAllowlisted && input.replyToProviderMessageId !== undefined) {
      const report = this.deliveryStore.workItemReplies.replyReport(key.channel, key.account, input.replyToProviderMessageId)
      const target = report?.outbox.intent.target.conversation
      threadFollowUp = report !== undefined && ['accepted', 'delivered', 'read'].includes(report.outbox.status)
        && target?.kind === conversation.kind && target.chat === conversation.chat
    }
    const verifiedText = withText && input.contentDigest !== undefined && typeof input.text === 'string'
      && input.text.length <= MAX_INBOUND_INTAKE_TEXT
      && createHash('sha256').update(input.text, 'utf8').digest('hex') === input.contentDigest
      ? input.text : undefined
    let objectiveFields: {
      objective: string
      objectiveDigest: string
      acceptance?: Readonly<{ contractId: string; contractDigest: string }>
    } | undefined
    if (options.withObjective === true && verifiedText !== undefined && input.contentDigest !== undefined) {
      const maxBytes = options.maxObjectiveBytes === undefined
        ? MAX_INBOUND_INTAKE_OBJECTIVE_BYTES
        : Math.min(options.maxObjectiveBytes, MAX_INBOUND_INTAKE_OBJECTIVE_BYTES)
      if (verifiedText.length > 0 && verifiedText.isWellFormed() && !verifiedText.includes('\u0000')
        && Buffer.byteLength(verifiedText, 'utf8') <= maxBytes) {
        const acceptance = this.prepareIntakeAcceptance(input, key, principalRecord, senderAllowlisted, threadFollowUp, options)
        objectiveFields = {
          objective: verifiedText,
          objectiveDigest: input.contentDigest,
          ...(acceptance === undefined ? {} : { acceptance }),
        }
      }
    }
    return Object.freeze({
      source: `${key.channel}-channel`,
      sourceEventId: `${key.account}/${input.eventId}`,
      kind: 'message' as const,
      senderAllowlisted,
      addressed: input.addressed,
      threadFollowUp,
      senderIsBot: input.senderIsBot,
      groupMessage: conversation.kind === 'group',
      ...(input.contentDigest === undefined ? {} : { contentDigest: input.contentDigest }),
      // Only an opted-in observer sees the text, and only when it is the digested text.
      ...(verifiedText === undefined ? {} : { sourceText: verifiedText }),
      ...objectiveFields,
      occurredAt: input.occurredAt,
    })
  }

  private notifyWorkItemReplyPending(): void {
    try { this.currentWorkItemReplyConsumer()?.onPending() }
    catch (error) { this.context.logger.warn(`assistant-delivery: work item reply wake failed: ${String(error)}`) }
  }
  private notifyWorkItemReplyCancellation(childIds: readonly string[]): void {
    if (childIds.length === 0) return
    try { this.currentWorkItemReplyConsumer()?.onCancelled(Object.freeze([...childIds])) }
    catch (error) { this.context.logger.warn(`assistant-delivery: work item reply cancellation failed: ${String(error)}`) }
  }
  private workItemOutboxReportPayload(intent: OutboxRecord['intent']): { text: string; format: 'markdown' | 'plain' } {
    return {
      text: intent.attachment?.text ?? intent.text,
      format: intent.attachment !== undefined
        ? (intent.attachment.mediaType === 'text/markdown' ? 'markdown' : 'plain')
        : (intent.format === 'markdown' ? 'markdown' : 'plain'),
    }
  }
  private inspectWorkItemReport(input: { sourceId: string; itemId: string; reportRevision: number; bindingId: string; idempotencyKey: string; text: string; format?: 'markdown' | 'plain' }, historical = false): WorkItemReportTarget {
    const registration = this.currentWorkItemReplyConsumer()
    const binding = this.deliveryStore.getBinding(input.bindingId)
    const owner = binding === undefined ? undefined : this.ownerLineageForBinding(binding)
    if (!registration || input.sourceId !== registration.sourceId || !binding || (!historical && binding.status !== 'active') || !owner) throw new Error('work item report producer or owner unavailable')
    const target = registration.inspectReport({ itemId: input.itemId, reportRevision: input.reportRevision,
      bindingId: binding.id, idempotencyKey: input.idempotencyKey, text: input.text, format: input.format ?? 'plain' })
    if (!target || this.currentWorkItemReplyConsumer() !== registration || target.protocol !== 'assistant-delivery/work-item-report/v1'
      || target.itemId !== input.itemId || target.reportRevision !== input.reportRevision || !Number.isSafeInteger(target.reportRevision) || target.reportRevision < 1
      || typeof target.streamId !== 'string' || !target.streamId || !/^[a-f0-9]{64}$/u.test(target.reportDigest)
      || target.sourceId !== registration.sourceId || target.scope.workspace !== binding.workspace || target.scope.preset !== binding.agentPreset
      || workItemReplyCanonical(target.owner) !== workItemReplyCanonical(owner)) throw new Error('work item report target is not eligible')
    return structuredClone(target)
  }
  enqueueWorkItemReport(input: { sourceId: string; workspace: string; bindingId: string; idempotencyKey: string; text: string; format?: 'markdown' | 'plain'; metadata?: Readonly<Record<string,string>>; itemId: string; reportRevision: number }): OutboxRecord {
    this.assertActive()
    if (containsReservedLearningMetadata(input.metadata) || Object.keys(input.metadata ?? {}).some(key => key.startsWith('dsh.native-notice') || key.startsWith(linkedReportMetadataPrefix))
      || (typeof input.idempotencyKey === 'string' && input.idempotencyKey.startsWith(linkedReportKeyPrefix))) {
      throw new AssistantDeliveryError('runtime-conflict', 'reserved metadata requires its typed delivery interface')
    }
    const target = this.inspectWorkItemReport(input)
    if (input.workspace !== target.scope.workspace) throw new Error('work item report scope changed')
    return this.enqueueBackgroundAuthorized(input, target, { lane: 'work-item-report', lanePurpose: { purpose: 'result', workItemId: input.itemId } })
  }

  /**
   * Host-only cross-channel route for one background work-item report.
   *
   * The origin binding always wins (default prefer): while it is active with an active
   * principal this returns `{ route: 'origin' }` and enqueues nothing, so the
   * caller keeps its existing origin path unchanged. Only when the origin is
   * unavailable does the Host walk the owner's explicit `linkedFallback` list
   * (Delivery principal ids, in order) and pick the first alias that is still
   * an active `linked` row of the CURRENT owner record, with exactly one active
   * binding in the origin workspace/preset, and that existing Policy already
   * allows to receive this source's sends. The report is queued on the plain
   * background lane, never the typed report lane, so a reply on the fallback
   * channel can never continue or give feedback on the item. The queued row
   * binds the owner and alias record versions plus the alias binding
   * version/generation; the send-time guard drops it after any revoke or
   * relink. A replay returns the first committed destination.
   *
   * Opt-in `prefer: 'recent'` instead ranks eligible aliases by the owner's
   * newest inbound message (`inbox_messages.received_at`); an available origin
   * still wins unless an eligible alias received strictly newer inbound, and
   * also when that alias is refused before its linked row commits.
   *
   * Opt-in `ownerReportRouting.orderAcrossLanes` (Delivery config) keeps one
   * item's reports in revision order across channels: when an earlier report
   * of the same item is still unsettled, the new one sticks to that route
   * (same origin, or same alias while it is still eligible and owner-listed)
   * so the existing per-lane claim order sends it after. A sticky origin also
   * overrides `prefer: 'recent'`. An unusable sticky route falls back to the
   * rules above, so ordering never blocks delivery.
   */
  routeWorkItemReport(input: Readonly<{ sourceId: string; workspace: string; originBindingId: string; idempotencyKey: string; text: string
    format?: 'markdown' | 'plain'; itemId: string; reportRevision: number; linkedFallback: readonly string[]; prefer?: 'origin' | 'recent' }>): Readonly<{ route: 'origin' } | { route: 'linked'; outbox: OutboxRecord }> {
    this.assertActive()
    const sourceId = canonicalBackgroundSourceId(input.sourceId)
    if (!Array.isArray(input.linkedFallback) || input.linkedFallback.length > maxLinkedReportFallback
      || input.linkedFallback.some(id => typeof id !== 'string' || id.length === 0 || id.length > 256)
      || typeof input.idempotencyKey !== 'string' || input.idempotencyKey.length === 0
      || typeof input.itemId !== 'string' || input.itemId.length === 0
      || !Number.isSafeInteger(input.reportRevision) || input.reportRevision < 1
      || (input.prefer !== undefined && input.prefer !== 'origin' && input.prefer !== 'recent')) {
      throw new AssistantDeliveryError('runtime-conflict', 'linked report route input is invalid')
    }
    const linkedKey = `${linkedReportKeyPrefix}${createHash('sha256').update(input.idempotencyKey).digest('hex')}`
    // Never send one report twice: a committed destination is final.
    if (this.deliveryStore.getOutboxByIdempotencyKey(input.idempotencyKey) !== undefined) return Object.freeze({ route: 'origin' as const })
    const replay = this.deliveryStore.getOutboxByIdempotencyKey(linkedKey)
    if (replay !== undefined) {
      const metadata = replay.intent.metadata
      if (metadata?.[linkedReportMetadataPrefix] !== 'v1' || metadata[`${linkedReportMetadataPrefix}.sourceId`] !== sourceId
        || metadata[`${linkedReportMetadataPrefix}.originBindingId`] !== input.originBindingId
        || metadata[`${linkedReportMetadataPrefix}.itemId`] !== input.itemId
        || metadata[`${linkedReportMetadataPrefix}.reportRevision`] !== String(input.reportRevision)) {
        throw new AssistantDeliveryError('runtime-conflict', 'linked report idempotency key was reused for a different report')
      }
      return Object.freeze({ route: 'linked' as const, outbox: replay })
    }
    const origin = this.deliveryStore.getBinding(input.originBindingId)
    if (origin === undefined || origin.workspace !== input.workspace) {
      throw new AssistantDeliveryError('missing-binding', 'report origin binding does not exist')
    }
    const recent = input.prefer === 'recent'
    // Replays returned above, so a sticky row is always another report of this item.
    const sticky = this.config.ownerReportRouting?.orderAcrossLanes === true
      ? this.deliveryStore.findUnsettledWorkItemReport({ sourceIds: [sourceId, input.sourceId], workspace: input.workspace,
        originBindingId: origin.id, itemId: input.itemId, beforeRevision: input.reportRevision })
      : undefined
    const stickyLinked = sticky?.route === 'linked'
    // A sticky origin only orders a lane the caller can still address: after a
    // `/new` rotation the frozen origin binding is revoked, so forcing it would
    // make the caller's origin enqueue fail where `prefer: 'recent'` could have
    // delivered on an alias. Fall through to normal routing in that case.
    const originDirect = origin.status === 'active' && this.hasActivePrincipal(origin)
    if (originDirect && !recent && !stickyLinked) return Object.freeze({ route: 'origin' as const })
    // A `/new` rotation revokes the origin and inserts a successor in the same
    // conversation for the same principal. That origin is still available: keep
    // the origin path (and its existing failure semantics) rather than reroute.
    const successor = origin.status === 'active' ? undefined : this.deliveryStore.getActiveBinding(origin.conversation)
    const originAvailable = originDirect || (successor !== undefined && successor.id !== origin.id
      && successor.workspace === origin.workspace && successor.agentPreset === origin.agentPreset
      && JSON.stringify(successor.principal) === JSON.stringify(origin.principal) && this.hasActivePrincipal(successor))
    if (originAvailable && ((!recent && !stickyLinked) || (sticky?.route === 'origin' && originDirect))) return Object.freeze({ route: 'origin' as const })
    const owner = this.deliveryStore.getPrincipal(origin.principal)
    if (owner?.status !== 'active' || owner.role !== 'owner' || JSON.stringify(owner.principal) !== JSON.stringify(origin.principal)) {
      if (originAvailable) return Object.freeze({ route: 'origin' as const })
      throw new AssistantDeliveryError('missing-binding', 'report origin owner is no longer active')
    }
    const ownerId = externalPrincipalId(owner.principal)
    const active = this.deliveryStore.listActiveBindings()
    const eligible = (aliasId: string) => {
      if (aliasId === ownerId) return undefined
      const matches = active.filter(binding => externalPrincipalId(binding.principal) === aliasId
        && binding.workspace === origin.workspace && binding.agentPreset === origin.agentPreset)
      // Ambiguous alias channels are skipped rather than guessed.
      if (matches.length !== 1) return undefined
      const binding = matches[0]!
      const alias = this.deliveryStore.getPrincipal(binding.principal)
      if (binding.id === origin.id || alias?.status !== 'active' || alias.role !== 'linked' || alias.linkedToId !== owner.id
        || alias.id === owner.id || JSON.stringify(alias.principal) !== JSON.stringify(binding.principal)) return undefined
      if (!this.linkedReportSendAllowed(sourceId, binding)) return undefined
      return { binding, alias }
    }
    let picked: ReturnType<typeof eligible>
    if (stickyLinked) {
      // Same alias binding only: a revoked, relinked, unlisted or ambiguous alias is not sticky.
      const binding = this.deliveryStore.getBinding(sticky.bindingId)
      const aliasId = binding === undefined ? undefined : externalPrincipalId(binding.principal)
      const found = aliasId === undefined || !input.linkedFallback.includes(aliasId) ? undefined : eligible(aliasId)
      // A kept alias queues behind the earlier report through the per-lane claim order.
      if (found?.binding.id === sticky.bindingId) picked = found
      else if (originAvailable && !recent) return Object.freeze({ route: 'origin' as const })
    }
    const stickyPicked = picked !== undefined
    if (!stickyPicked && recent) {
      // Opt-in: rank eligible aliases (one Policy evaluate each) by the owner's
      // newest inbound message (stable sort keeps list order on ties). An
      // available origin wins unless an eligible alias received strictly newer inbound.
      const candidates = input.linkedFallback.flatMap(aliasId => {
        const found = eligible(aliasId)
        return found === undefined ? [] : [found]
      })
      const latest = this.deliveryStore.latestInboundAtByBinding([origin.id, ...candidates.map(candidate => candidate.binding.id)])
      const at = (bindingId: string) => latest.get(bindingId) ?? Number.NEGATIVE_INFINITY
      candidates.sort((left, right) => at(left.binding.id) === at(right.binding.id) ? 0 : at(left.binding.id) < at(right.binding.id) ? 1 : -1)
      picked = candidates[0]
      if (originAvailable && (picked === undefined || !(at(picked.binding.id) > at(origin.id)))) return Object.freeze({ route: 'origin' as const })
    } else if (!stickyPicked) {
      for (const aliasId of input.linkedFallback) {
        picked = eligible(aliasId)
        if (picked !== undefined) break
      }
    }
    if (picked !== undefined) {
      const { binding, alias } = picked
      let outbox: OutboxRecord
      try {
        outbox = this.enqueueBackgroundAuthorized({ sourceId, workspace: binding.workspace, bindingId: binding.id,
        idempotencyKey: linkedKey, text: input.text, format: input.format ?? 'plain', metadata: {
          [linkedReportMetadataPrefix]: 'v1',
          [`${linkedReportMetadataPrefix}.sourceId`]: sourceId,
          [`${linkedReportMetadataPrefix}.itemId`]: input.itemId,
          [`${linkedReportMetadataPrefix}.reportRevision`]: String(input.reportRevision),
          [`${linkedReportMetadataPrefix}.originBindingId`]: origin.id,
          [`${linkedReportMetadataPrefix}.ownerRecordId`]: owner.id,
          [`${linkedReportMetadataPrefix}.ownerVersion`]: String(owner.version),
          [`${linkedReportMetadataPrefix}.aliasRecordId`]: alias.id,
          [`${linkedReportMetadataPrefix}.aliasVersion`]: String(alias.version),
          [`${linkedReportMetadataPrefix}.bindingVersion`]: String(binding.version),
          [`${linkedReportMetadataPrefix}.bindingGeneration`]: String(binding.generation),
        } }, undefined, { lane: 'background', lanePurpose: { purpose: 'result', workItemId: input.itemId } })
      } catch (error) {
        // `prefer: 'recent'` or a sticky alias with an available origin: a refusal raised before
        // the linked row commits (Policy authorize deny, attention enforce,
        // binding change) keeps the origin path instead of losing the report.
        // A committed linked row is final and is never paired with an origin send.
        if ((recent || stickyPicked) && originAvailable && error instanceof AssistantDeliveryError
          && this.deliveryStore.getOutboxByIdempotencyKey(linkedKey) === undefined) return Object.freeze({ route: 'origin' as const })
        throw error
      }
      return Object.freeze({ route: 'linked' as const, outbox })
    }
    throw new AssistantDeliveryError('missing-binding', 'report origin is unavailable and no linked fallback is eligible')
  }
  private linkedReportSendAllowed(sourceId: string, binding: Readonly<ConversationBinding>): boolean {
    return this.policy.evaluate({ subject: { kind: 'background', id: sourceId, workspace: binding.workspace,
      principal: externalPrincipalId(binding.principal) }, action: 'send', resource: { kind: 'message', id: binding.id },
    context: { initiator: 'background' } }).effect === 'allow'
  }
  /** Send-time re-check of a linked report route; any revoke, relink or Policy change drops it. */
  private linkedReportGuard(record: Readonly<OutboxRecord>): Extract<import('./types.js').AdapterSendResult, { outcome: 'not-sent' }> | undefined {
    const metadata = record.intent.metadata
    const field = (name: string) => metadata?.[`${linkedReportMetadataPrefix}.${name}`]
    try {
      if (containsReservedLearningMetadata(metadata) || metadata?.[linkedReportMetadataPrefix] !== 'v1'
        || !record.intent.idempotencyKey.startsWith(linkedReportKeyPrefix)
        || (typeof record.id === 'string' && this.deliveryStore.getGoalOutcomeTarget(record.id) !== undefined)) throw new Error('linked report is invalid')
      const binding = this.deliveryStore.getBinding(record.intent.bindingId)
      const alias = binding === undefined ? undefined : this.deliveryStore.getPrincipal(binding.principal)
      const origin = this.deliveryStore.getBinding(field('originBindingId') ?? '')
      const owner = origin === undefined ? undefined : this.deliveryStore.getPrincipal(origin.principal)
      if (binding?.status !== 'active' || String(binding.version) !== field('bindingVersion') || String(binding.generation) !== field('bindingGeneration')
        || origin === undefined || binding.workspace !== origin.workspace || binding.agentPreset !== origin.agentPreset
        || owner?.status !== 'active' || owner.role !== 'owner' || owner.id !== field('ownerRecordId') || String(owner.version) !== field('ownerVersion')
        || alias?.status !== 'active' || alias.role !== 'linked' || alias.id !== field('aliasRecordId') || String(alias.version) !== field('aliasVersion')
        || alias.linkedToId !== owner.id || !this.linkedReportSendAllowed(canonicalBackgroundSourceId(field('sourceId') ?? ''), binding)) {
        throw new Error('linked report route changed')
      }
    } catch { return { outcome: 'not-sent', failureCode: 'linked-report-route-revoked', retryable: false } }
    return undefined
  }
  private workItemReplyPermission(binding: ConversationBinding, registration: WorkItemReplyConsumerRegistration): boolean {
    return this.policy.evaluate({ subject: { kind: 'external', id: externalPrincipalId(binding.principal), workspace: binding.workspace, principal: externalPrincipalId(binding.principal) },
      action: 'continue-work-items-from-reply', resource: { kind: 'automation', id: registration.continuationAutomationId },
      context: { initiator: 'external' } }).effect === 'allow'
  }
  /**
   * Validate the continuation lane of one reply to an exact report without
   * writing it. Mixed-intent admission reuses this report inside its combined
   * transaction; the ordinary path admits it through `admitWorkItemReply`.
   */
  private prepareWorkItemReply(inbox: InboxRecord, binding: ConversationBinding): StoredWorkItemReport | undefined {
    const registration = this.currentWorkItemReplyConsumer()
    const envelope = inbox.envelope
    if (!registration || registration.continuationEnabled === false || envelope.kind !== 'text' || envelope.text.trim().startsWith('/') || !envelope.text
      || (envelope.attachments?.length ?? 0) > 0 || !envelope.metadata?.replyToProviderMessageId) return undefined
    const report = this.deliveryStore.workItemReplies.replyReport(envelope.channel,envelope.account,envelope.metadata.replyToProviderMessageId)
    const outbox = report?.outbox
    if (!report || !outbox || !['accepted','delivered','read'].includes(outbox.status) || workItemReplyCanonical(outbox.intent.target.principal) !== workItemReplyCanonical(binding.principal)
      || workItemReplyCanonical(outbox.intent.target.conversation) !== workItemReplyCanonical(envelope.conversation)) return undefined
    try {
      const payload = this.workItemOutboxReportPayload(outbox.intent)
      const target = this.inspectWorkItemReport({ sourceId: registration.sourceId, itemId: report.target.itemId,
        reportRevision: report.target.reportRevision, bindingId: outbox.intent.bindingId, idempotencyKey: outbox.intent.idempotencyKey,
        ...payload }, true)
      if (workItemReplyCanonical(target) !== workItemReplyCanonical(report.target)) return undefined
      if (registration.canContinueReport?.({ itemId:target.itemId,reportRevision:target.reportRevision,bindingId:outbox.intent.bindingId,
        idempotencyKey:outbox.intent.idempotencyKey,...payload }) === false) return undefined
      if (this.currentWorkItemReplyConsumer()!==registration || !this.workItemReplyPermission(binding,registration)) return undefined
    } catch { return undefined }
    return report
  }
  private admitWorkItemReply(inbox: InboxRecord, binding: ConversationBinding): boolean {
    const report = this.prepareWorkItemReply(inbox, binding)
    if (report === undefined) return false
    // From here a failed durable handoff is an error, never ordinary fallback.
    this.deliveryStore.workItemReplies.admit(inbox.id,binding,report)
    return true
  }
  private workItemReplyFence(source: WorkItemReplySource): WorkItemReplyConsumerRegistration {
    const registration = this.currentWorkItemReplyConsumer()
    const fresh = this.deliveryStore.workItemReplies.read({ id: source.id, expectedSourceDigest: source.sourceDigest })
    if (workItemReplyCanonical(fresh) !== workItemReplyCanonical(source)) throw new Error('work item reply source state changed')
    const binding = this.deliveryStore.getBinding(source.binding.id)
    const inbox = this.deliveryStore.getInbox(source.id)
    const report = this.deliveryStore.workItemReplies.report(source.target.outboxId)
    if (!registration || registration.continuationEnabled === false || !binding || binding.status !== 'active' || binding.version !== source.binding.version || binding.generation !== source.binding.generation
      || !inbox || inbox.status !== 'processed' || inbox.bindingId !== binding.id || !report
      || inbox.envelope.text !== source.inputText || workItemReplyCanonical(inbox.admissionCursor) !== workItemReplyCanonical(source.admissionCursor)
      || workItemReplyCanonical(this.ownerLineageForBinding(binding)) !== workItemReplyCanonical(source.owner)
      || externalPrincipalId(binding.principal) !== source.principalId || binding.workspace !== source.scope.workspace || binding.agentPreset !== source.scope.preset
      || !['accepted','delivered','read'].includes(report.outbox.status) || report.outbox.providerMessageId !== source.target.providerMessageId
      || this.deliveryStore.workItemReplies.replyReport(binding.conversation.channel,binding.conversation.account,source.target.providerMessageId)?.outbox.id !== source.target.outboxId
      || workItemReplyCanonical(report.outbox.intent.target.conversation) !== workItemReplyCanonical(inbox.envelope.conversation)
      || !this.workItemReplyPermission(binding,registration)) throw new Error('work item reply owner, producer or policy unavailable')
    return registration
  }
  private validateWorkItemReply(source: WorkItemReplySource): void {
    const registration = this.workItemReplyFence(source)
    const report = this.deliveryStore.workItemReplies.report(source.target.outboxId)!
    const payload = this.workItemOutboxReportPayload(report.outbox.intent)
    const target = this.inspectWorkItemReport({ sourceId: registration.sourceId, itemId: source.target.itemId,
      reportRevision: source.target.reportRevision, bindingId: report.outbox.intent.bindingId, idempotencyKey: report.outbox.intent.idempotencyKey,
      ...payload }, true)
    if (workItemReplyCanonical(target) !== workItemReplyCanonical(report.target)) throw new Error('work item reply report changed')
    if (registration.canContinueReport?.({itemId:target.itemId,reportRevision:target.reportRevision,bindingId:report.outbox.intent.bindingId,
      idempotencyKey:report.outbox.intent.idempotencyKey,...payload})===false) throw new Error('report continuation authority expired')
    if (this.workItemReplyFence(source) !== registration) throw new Error('work item reply authority changed')
  }
  listPendingWorkItemReplies(input: WorkItemReplyListInput): { items: readonly WorkItemReplySource[]; hasMore: boolean; nextAfterSequence: number | null } {
    this.assertActive()
    if (!this.currentWorkItemReplyConsumer()) throw new Error('work item reply producer unavailable')
    if (!Number.isSafeInteger(input.limit) || input.limit < 1 || input.limit > 100 || (input.afterSequence !== undefined && (!Number.isSafeInteger(input.afterSequence) || input.afterSequence < 0))) throw new Error('invalid work item reply scan')
    const raw = this.deliveryStore.workItemReplies.pending(input)
    const hasMore = raw.length > input.limit
    const page = raw.slice(0,input.limit)
    const eligible = page.filter(source => {
      try { this.validateWorkItemReply(source); return true } catch { return false }
    })
    return Object.freeze({ items: Object.freeze(eligible), hasMore, nextAfterSequence: hasMore ? page.at(-1)!.admissionCursor.sequence : null })
  }
  readWorkItemReply(input: WorkItemReplyReadInput): WorkItemReplySource {
    this.assertActive()
    const source = this.deliveryStore.workItemReplies.read(input)
    this.validateWorkItemReply(source)
    return source
  }
  selectWorkItemReplyParent(input: WorkItemReplyReadInput): WorkItemReplySource {
    this.assertActive()
    return this.deliveryStore.workItemReplies.select(input,source => this.validateWorkItemReply(source))
  }
  acknowledgeWorkItemReply(input: WorkItemReplyReadInput & { childItemId: string; childPlanDigest: string }): WorkItemReplySource {
    this.assertActive()
    const source = this.deliveryStore.workItemReplies.acknowledge(input,source => {
      this.validateWorkItemReply(source)
      const registration = this.currentWorkItemReplyConsumer()
      if (!source.executionParentItemId || !registration || registration.inspectChild({ replyId: source.id, sourceDigest: source.sourceDigest,
        parentItemId: source.executionParentItemId, childItemId: input.childItemId, childPlanDigest: input.childPlanDigest }) !== true
        || this.workItemReplyFence(source) !== registration) throw new Error('work item reply child is not durably verified')
    })
    this.notifyWorkItemReplyPending()
    return source
  }

  enqueueBackground(input: {
    sourceId: string
    workspace: string
    bindingId: string
    idempotencyKey: string
    text: string
    format?: 'markdown' | 'plain'
    metadata?: Readonly<Record<string, string>>
    /** WP19 stage 1: audited only; omission records `missing-purpose`. */
    attention?: AttentionEnvelope
  }): OutboxRecord {
    this.assertActive()
    if (containsReservedLearningMetadata(input.metadata) || Object.keys(input.metadata ?? {}).some(key => key.startsWith('dsh.native-notice') || key.startsWith(linkedReportMetadataPrefix))
      || (typeof input.idempotencyKey === 'string' && input.idempotencyKey.startsWith(linkedReportKeyPrefix))) {
      throw new AssistantDeliveryError(
        'runtime-conflict',
        'reserved metadata requires its typed delivery interface',
      )
    }
    return this.enqueueBackgroundAuthorized(input, undefined, { lane: 'background', envelope: input.attention })
  }

  /**
   * Record the WP19 stage-1 verdict for one queued Outbox record. Audit only:
   * the record is returned unchanged and any audit failure is swallowed.
   */
  private auditAttention(lane: AttentionLane, sourceId: string, audit: Readonly<{ envelope?: unknown; lanePurpose?: Readonly<{ purpose: AttentionPurpose; workItemId?: string }> }>, record: OutboxRecord): OutboxRecord {
    try {
      this.deliveryStore.attentionAudit.record({ outboxId: record.id, bindingId: record.intent.bindingId, lane, sourceId },
        ledger => assessAttention({ text: record.intent.attachment?.text ?? record.intent.text, ...(audit.envelope === undefined ? {} : { envelope: audit.envelope }),
          ...(audit.lanePurpose === undefined ? {} : { lanePurpose: audit.lanePurpose }), ledger }))
    } catch { this.attentionAuditWriteFailures += 1 }
    return record
  }

  /**
   * WP19 stage 2b, only when `attentionAttachOverCap` is on: convert an
   * over-cap notice to a short body plus one text attachment (never split),
   * and reject an inline notice that, with recent inline notices from the same
   * source, binding and lane, exceeds the cap of its purpose. Deterministic for
   * one (input, audited history, clock). Off: the input is returned unchanged,
   * except that a replay of an already converted key keeps its stored form.
   * WP19 stage 3, only when `attentionEnforce` is on: a new notice with a
   * missing or failed purpose, or over cap without the attachment path, is
   * rejected with `AttentionRejectedError` and nothing is queued. Replays
   * return above before any check, so an existing key stays idempotent.
   */
  private prepareAttentionDelivery(input: Readonly<{
    lane: AttentionLane; envelope?: unknown; lanePurpose?: Readonly<{ purpose: AttentionPurpose; workItemId?: string }>
    sourceId: string; binding: Readonly<ConversationBinding> | (() => Readonly<ConversationBinding> | undefined)
    idempotencyKey: string; text: string; format: 'markdown' | 'plain'
  }>): { text: string; format: 'markdown' | 'plain'; attachment?: NonNullable<OutboundIntent['attachment']> } {
    const unchanged = { text: input.text, format: input.format }
    let winner: OutboxRecord | undefined
    try { winner = this.deliveryStore.getOutboxByIdempotencyKey(input.idempotencyKey) } catch { winner = undefined }
    // A replay keeps the stored form even after the flag is turned off, so a converted row
    // stays idempotent; the store still rejects a changed intent under the same key.
    if (winner !== undefined) {
      const stored = winner.intent.attachment
      return stored !== undefined && stored.text === input.text && stored.mediaType === (input.format === 'markdown' ? 'text/markdown' : 'text/plain')
        ? { text: winner.intent.text, format: 'plain', attachment: stored } : unchanged
    }
    const attach = this.config.attentionAttachOverCap === true
    const enforce = this.config.attentionEnforce === true
    if (!attach && !enforce) return unchanged
    const binding = typeof input.binding === 'function' ? input.binding() : input.binding
    // No active binding: the store rejects the enqueue with its usual error.
    if (binding === undefined) return unchanged
    const assessment = assessAttention({ text: input.text, ...(input.envelope === undefined ? {} : { envelope: input.envelope }),
      ...(input.lanePurpose === undefined ? {} : { lanePurpose: input.lanePurpose }),
      ledger: this.deliveryStore.attentionAudit.ledger(binding.id) })
    const purpose = assessment.purpose
    // Stage 3: every rejection is recorded before it is thrown; without enforcement the stage 2b errors stay as they were.
    const reject = (reasons: readonly AttentionRejectionReason[], message?: string): never => {
      if (!enforce) throw new AssistantDeliveryError('policy-denied', message!)
      throw new AttentionRejectedError(this.attentionRejections.record({ bindingId: binding.id, lane: input.lane, sourceId: input.sourceId,
        idempotencyKey: input.idempotencyKey, assessment, reasons }), message)
    }
    if (enforce) {
      const reasons = attentionEnforcementReasons(assessment, attach)
      if (reasons.length > 0) reject(reasons)
    }
    let delivered: { text: string; format: 'markdown' | 'plain'; attachment?: NonNullable<OutboundIntent['attachment']> } = unchanged
    if (attach && attentionOverCap(input.text, purpose)) {
      const registered = this.registry.get(binding.conversation.channel, binding.conversation.account)
      const pendingWeb = this.nativeWebNoticeAdapter
      const adapter = registered ?? (
        !this.registry.isStopped()
        && pendingWeb !== undefined
        && binding.conversation.channel === pendingWeb.channel
        && binding.conversation.account === pendingWeb.account
        && this.registry.isStarting(pendingWeb.channel, pendingWeb.account)
          ? pendingWeb
          : undefined
      )
      if (adapter === undefined) {
        throw new AssistantDeliveryError('runtime-unavailable', 'over-cap notice needs its channel adapter to attach the full text')
      }
      if (adapter.capabilities.textAttachments !== true) {
        reject([...assessment.reasons.filter(reason => reason === 'over-word-cap' || reason === 'over-grapheme-cap'), 'attachment-unsupported'],
          'over-cap notice cannot be attached: the channel does not accept text attachments')
      }
      delivered = convertOverCapAttention({ text: input.text, format: input.format,
        digest: text => createHash('sha256').update(text).digest('hex') })
    }
    // Split evasion is a stage 2b check; enforcement alone does not add it.
    if (!attach) return delivered
    const split = assessAttentionSplit({ text: delivered.text, purpose, priorInlineTexts: this.deliveryStore.attentionAudit.recentInlineTexts({
      bindingId: binding.id, lane: input.lane, sourceId: input.sourceId, windowMs: attentionSplitWindowMs }) })
    if (split.split) {
      reject(['split-evasion'],
        `attention split evasion: ${split.priorNotices} recent notice(s) from this source plus this one exceed the ${purpose} cap; send one notice`)
    }
    return delivered
  }

  /**
   * Read-only WP19 stage-1 audit page in append order; never exposes message text.
   * `processLocalWriteFailures` counts failed audit writes since this Host started;
   * `unauditedOutbox` is derived from durable rows on every call (see
   * `AttentionAuditStore.unauditedOutboxCount` for which lanes it can see).
   */
  inspectAttentionAudit(input: Readonly<{ afterSequence?: number; limit?: number }> = {}): Readonly<{
    entries: readonly AttentionAuditEntry[]; hasMore: boolean; nextAfterSequence: number | null
    processLocalWriteFailures: number; unauditedOutbox: number
  }> {
    this.assertActive()
    const afterSequence = input.afterSequence ?? 0
    const limit = input.limit ?? 100
    if (!Number.isSafeInteger(afterSequence) || afterSequence < 0 || !Number.isSafeInteger(limit) || limit < 1 || limit > 500) {
      throw new AssistantDeliveryError('runtime-conflict', 'invalid attention audit scan')
    }
    const page = this.deliveryStore.attentionAudit.list(afterSequence, limit)
    return Object.freeze({ entries: page.entries, hasMore: page.hasMore,
      nextAfterSequence: page.hasMore ? page.entries.at(-1)!.sequence : null,
      processLocalWriteFailures: this.attentionAuditWriteFailures, unauditedOutbox: this.deliveryStore.attentionAudit.unauditedOutboxCount() })
  }

  /**
   * WP22 read adapter for Evaluation: per-notification durable facts (transport,
   * owner reply, current owner judgement) keyed by audited Outbox id. Read-only,
   * text-free, and classification-free. Pass `outboxIds` (max 500) to refresh
   * known notifications, or `afterSequence`/`limit` to page new audit rows.
   */
  inspectNotificationOutcomeFacts(input: Readonly<{ afterSequence?: number; limit?: number; outboxIds?: readonly string[] }> = {}): Readonly<{
    protocol: typeof NOTIFICATION_OUTCOME_FACTS_PROTOCOL; facts: readonly NotificationOutcomeFact[]; hasMore: boolean; nextAfterSequence: number | null
  }> {
    this.assertActive()
    if (input.outboxIds !== undefined) {
      if (!Array.isArray(input.outboxIds) || input.outboxIds.length > 500 || input.afterSequence !== undefined || input.limit !== undefined
        || !input.outboxIds.every(id => typeof id === 'string' && id.length > 0 && id.length <= 256)) {
        throw new AssistantDeliveryError('runtime-conflict', 'invalid notification outcome lookup')
      }
      return Object.freeze({ protocol: NOTIFICATION_OUTCOME_FACTS_PROTOCOL,
        facts: this.notificationOutcomeFacts([...new Set(input.outboxIds)]), hasMore: false, nextAfterSequence: null })
    }
    const afterSequence = input.afterSequence ?? 0
    const limit = input.limit ?? 100
    if (!Number.isSafeInteger(afterSequence) || afterSequence < 0 || !Number.isSafeInteger(limit) || limit < 1 || limit > 500) {
      throw new AssistantDeliveryError('runtime-conflict', 'invalid notification outcome scan')
    }
    const page = this.deliveryStore.attentionAudit.list(afterSequence, limit)
    const facts = this.notificationOutcomeFacts(page.entries.map(entry => entry.outboxId))
    return Object.freeze({ protocol: NOTIFICATION_OUTCOME_FACTS_PROTOCOL, facts, hasMore: page.hasMore,
      nextAfterSequence: page.entries.length === 0 ? null : page.entries.at(-1)!.sequence })
  }

  /**
   * Attach the registered adapter's read-receipt completeness to each fact.
   * The Delivery store owns transport facts but not adapter capabilities; only
   * this read boundary can combine them. An undeclared capability stays absent
   * so older Evaluation classifiers keep their pinned v1 digests.
   */
  private notificationOutcomeFacts(outboxIds: readonly string[]): readonly NotificationOutcomeFact[] {
    return this.deliveryStore.attentionAudit.outcomeFactsFor(outboxIds).map(fact => {
      const binding = this.deliveryStore.getBinding(fact.bindingId)
      const readReceipts = binding === undefined ? undefined
        : this.registry.get(binding.conversation.channel, binding.conversation.account)?.capabilities.readReceipts
      return readReceipts === undefined ? fact : Object.freeze({ ...fact, readReceipts })
    })
  }

  /**
   * Read-only WP19 stage-2c progress audit page in append order; never exposes
   * progress text. Entries are process-local (`durable: false`), bounded, and
   * reset on Host restart; `processLocalWriteFailures` counts failed records.
   */
  inspectProgressAttentionAudit(input: Readonly<{ afterSequence?: number; limit?: number }> = {}): Readonly<ProgressAttentionAuditPage & {
    processLocalWriteFailures: number
  }> {
    this.assertActive()
    const afterSequence = input.afterSequence ?? 0
    const limit = input.limit ?? 100
    if (!Number.isSafeInteger(afterSequence) || afterSequence < 0 || !Number.isSafeInteger(limit) || limit < 1 || limit > 500) {
      throw new AssistantDeliveryError('runtime-conflict', 'invalid progress attention audit scan')
    }
    return Object.freeze({ ...this.progressAttentionAudit.list(afterSequence, limit),
      processLocalWriteFailures: this.progressAttentionAuditFailures })
  }

  /**
   * Read-only WP19 stage-3 rejection page in append order; never exposes
   * message text. Entries are process-local (`durable: false`), bounded, and
   * reset on Host restart. Empty while `attentionEnforce` is off.
   */
  inspectAttentionRejections(input: Readonly<{ afterSequence?: number; limit?: number }> = {}): AttentionRejectionPage {
    this.assertActive()
    const afterSequence = input.afterSequence ?? 0
    const limit = input.limit ?? 100
    if (!Number.isSafeInteger(afterSequence) || afterSequence < 0 || !Number.isSafeInteger(limit) || limit < 1 || limit > 500) {
      throw new AssistantDeliveryError('runtime-conflict', 'invalid attention rejection scan')
    }
    return this.attentionRejections.list(afterSequence, limit)
  }

  private enqueueBackgroundAuthorized(input: { sourceId: string; workspace: string; bindingId: string; idempotencyKey: string; text: string; format?: 'markdown' | 'plain'; metadata?: Readonly<Record<string, string>> }, reportTarget: WorkItemReportTarget | undefined,
    audit: Readonly<{ lane: AttentionLane; envelope?: unknown; lanePurpose?: Readonly<{ purpose: AttentionPurpose; workItemId?: string }> }>): OutboxRecord {
    const binding = this.deliveryStore.getBinding(input.bindingId)
    if (binding === undefined || binding.status !== 'active' || !this.hasActivePrincipal(binding)) {
      throw new AssistantDeliveryError('missing-binding', 'delivery binding does not exist or is revoked')
    }
    if (binding.workspace !== input.workspace) {
      throw new AssistantDeliveryError('missing-binding', 'delivery workspace does not match the active binding')
    }
    const prepare = () => this.prepareAttentionDelivery({ ...audit, sourceId: input.sourceId, binding,
      idempotencyKey: input.idempotencyKey, text: input.text, format: input.format ?? 'plain' })
    // Stage 3: the attention verdict is pure over the audited ledger, so an enforced
    // rejection happens before Policy writes its allow row or spends budget.
    const early = this.config.attentionEnforce === true ? prepare() : undefined
    const decision = this.policy.authorize({ subject: { kind: 'background', id: input.sourceId,
      workspace: input.workspace, principal: externalPrincipalId(binding.principal) }, action: 'send',
    resource: { kind: 'message', id: binding.id }, context: { initiator: 'background' } },
    { idempotencyKey: `message-send:${input.idempotencyKey}` })
    if (decision.effect !== 'allow') throw policyDenied(decision)
    if (!this.hasActivePrincipal(binding)) {
      throw new AssistantDeliveryError('missing-binding', 'delivery binding principal is no longer active')
    }
    const delivered = early ?? prepare()
    const enqueue = () => this.deliveryStore.enqueue({ idempotencyKey: input.idempotencyKey, bindingId: binding.id,
      target: { conversation: binding.conversation, principal: binding.principal }, ...delivered,
      ...(input.metadata === undefined ? {} : { metadata: input.metadata }) })
    return this.auditAttention(audit.lane, input.sourceId, audit,
      reportTarget === undefined ? enqueue() : this.deliveryStore.workItemReplies.enqueueReport(reportTarget, binding, enqueue))
  }

  /** `withdrawal: false` is for listing already-accepted notices; every send path keeps the default. */
  #notificationGuard(record: Readonly<OutboxRecord>, options: Readonly<{ withdrawal: boolean }> = { withdrawal: true }): Extract<import('./types.js').AdapterSendResult, { outcome: 'not-sent' }> | undefined {
    const key = record.intent.idempotencyKey
    if (key.startsWith('inbound:') && (key.endsWith(':maintenance') || key.endsWith(':maintenance-failed'))) {
      try {
        const failed = key.endsWith(':maintenance-failed')
        const inboxId = key.slice('inbound:'.length, -(failed ? ':maintenance-failed'.length : ':maintenance'.length))
        const request = this.restartStore?.getRequestForTask(inboxId)
        const task = this.restartStore?.getTask(inboxId)
        const inbox = this.deliveryStore.getInbox(inboxId)
        const binding = this.deliveryStore.getBinding(record.intent.bindingId)
        if (request === undefined || task === undefined || inbox === undefined || binding === undefined
          || request.status === 'cancelled' || (failed ? request.status !== 'failed' : !this.restartAuthorized(request))
          || task.binding.id !== binding.id || task.binding.version !== binding.version || task.binding.generation !== binding.generation
          || task.owner.principalRecordId !== this.ownerLineageForBinding(binding)?.principalRecordId
          || task.owner.principalVersion !== this.ownerLineageForBinding(binding)?.principalVersion
          || inbox.bindingId !== binding.id || inbox.eventId !== record.intent.replyToEventId
          || !this.isInboundAuthorized(binding, inbox.envelope)
          || this.deliveryStore.getOutboxByIdempotencyKey(`inbound:${inbox.id}:reply`) !== undefined
          || this.deliveryStore.getOutboxByIdempotencyKey(`inbound:${inbox.eventId}:reply`) !== undefined) throw new Error('maintenance notice is stale')
        const decision = this.policy.evaluate({ subject: { kind: 'agent', id: binding.agentPreset,
          workspace: binding.workspace, principal: externalPrincipalId(binding.principal) },
          action: 'reply', resource: { kind: 'message', id: binding.id }, context: { initiator: 'external' } })
        if (decision.effect !== 'allow') throw new Error('maintenance notice permission changed')
      } catch { return { outcome: 'not-sent', failureCode: 'maintenance-notice-stale', retryable: false } }
      return undefined
    }
    if (key.startsWith('inbound:') && key.endsWith(':interrupted')) {
      try {
        const inboxId = key.slice('inbound:'.length, -':interrupted'.length)
        const inbox = this.deliveryStore.getInbox(inboxId)
        const binding = this.deliveryStore.getBinding(record.intent.bindingId)
        const summary = inbox === undefined ? undefined : this.deliveryStore.getInterruptedTurnSummary(inbox.id)
        const expectedNotice = interruptedTurnNoticeForFailureCode(inbox?.failureCode, summary)
        if (record.intent.text !== expectedNotice || inbox === undefined || binding === undefined
          || !this.deliveryStore.canSendInterruptedInboxNotice(record)
          || !this.isInboundAuthorized(binding, inbox.envelope)) {
          throw new Error('interrupted Inbox authority changed')
        }
        const reply = this.policy.evaluate({
          subject: { kind: 'agent', id: binding.agentPreset, workspace: binding.workspace,
            principal: externalPrincipalId(binding.principal) },
          action: 'reply', resource: { kind: 'message', id: binding.id },
          context: { initiator: 'external' },
        })
        if (reply.effect !== 'allow') throw new Error('interrupted Inbox reply authority changed')
      } catch {
        return { outcome: 'not-sent', failureCode: 'interrupted-inbox-authority-revoked', retryable: false }
      }
      return undefined
    }
    const metadata = record.intent.metadata
    const nativeKeys = Object.keys(metadata ?? {}).filter(key => key.startsWith('dsh.native-notice'))
    if (nativeKeys.length > 0) {
      // Native adapter sends receive only an intent, so never bind a fabricated
      // outbox id into the goal-outcome sidecar lookup. A persisted record still
      // rejects any sidecar collision before native authority is considered.
      if (containsReservedLearningMetadata(metadata)) return { outcome: 'not-sent', failureCode: 'native-notice-invalid', retryable: false }
      if (typeof record.id === 'string') {
        try { if (this.deliveryStore.getGoalOutcomeTarget(record.id) !== undefined) return { outcome: 'not-sent', failureCode: 'native-notice-invalid', retryable: false } } catch {
          return { outcome: 'not-sent', failureCode: 'goal-outcome-target-invalid', retryable: false }
        }
      }
      return this.#nativeNoticeGuard(record.intent, options)
    }
    if (Object.keys(metadata ?? {}).some(key => key.startsWith(linkedReportMetadataPrefix))) return this.linkedReportGuard(record)
    let goalTarget: ReturnType<DeliveryStore['getGoalOutcomeTarget']>
    try { goalTarget = this.deliveryStore.getGoalOutcomeTarget(record.id) } catch {
      return { outcome: 'not-sent', failureCode: 'goal-outcome-target-invalid', retryable: false }
    }
    if (goalTarget !== undefined || metadata?.['dsh.learning.kind'] === 'goal-outcome') {
      if (goalTarget === undefined) {
        return { outcome: 'not-sent', failureCode: 'goal-outcome-target-missing', retryable: false }
      }
      const locator = goalTarget.locator
      const proof = goalTarget.proof
      const binding = this.deliveryStore.getBinding(record.intent.bindingId)
      const owner = binding === undefined ? undefined : this.deliveryStore.getPrincipal(binding.principal)
      try {
        if (proof.receipt.completedAt > Date.now() || proof.receipt.validUntil <= Date.now()) {
          throw new Error('goal outcome receipt expired')
        }
        // One captured service reference must both issue and resolve the
        // process-local capability. A replacement cannot inherit authority.
        const goals = this.context.get('assistantGoals' as never, false) as unknown
        if (!isGoalOutcomeFeedbackAuthority(goals)) throw new Error('Goals unavailable')
        const capability = goals.issueOwnerGoalOutcomeFeedbackTarget(locator)
        const currentGoals = this.context.get('assistantGoals' as never, false) as unknown
        if (!isGoalOutcomeFeedbackAuthority(currentGoals)) throw new Error('current Goals unavailable')
        const currentProof = validateOwnerGoalOutcomeFeedbackProof(
          currentGoals.resolveOwnerGoalOutcomeFeedbackTarget(capability),
        )
        if (acceptanceCanonicalJson(currentProof) !== acceptanceCanonicalJson(proof)) {
          throw new Error('goal outcome proof changed')
        }
        const route = this.resolveOwnerRoute(locator.ownerRouteId)
        if (binding?.status !== 'active' || route.binding.id !== binding.id
          || route.binding.version !== locator.bindingVersion
          || route.binding.generation !== locator.bindingGeneration
          || route.binding.sessionId !== locator.sessionId || binding.workspace !== locator.workspace
          || binding.agentPreset !== locator.preset || externalPrincipalId(binding.principal) !== locator.principalId
          || owner?.status !== 'active' || owner.role !== 'owner'
          || owner.id !== locator.principalRecordId || owner.version !== locator.principalVersion) {
          throw new Error('goal outcome route changed')
        }
        const permission = this.policy.evaluate({ subject: { kind: 'background', id: 'assistant-goals-wake/v1',
          workspace: locator.workspace, principal: locator.principalId }, action: 'send',
        resource: { kind: 'message', id: binding.id }, context: { initiator: 'background' } })
        if (permission.effect !== 'allow') throw new Error('goal outcome send denied')
      } catch { return { outcome: 'not-sent', failureCode: 'goal-outcome-authority-revoked', retryable: false } }
      return undefined
    }
    return undefined
  }
  #nativeNoticeGuard(intent: Readonly<OutboundIntent>, options: Readonly<{ withdrawal: boolean }> = { withdrawal: true }): Extract<import('./types.js').AdapterSendResult, { outcome: 'not-sent' }> | undefined {
    const metadata = intent.metadata
    const nativeKeys = Object.keys(metadata ?? {}).filter(key => key.startsWith('dsh.native-notice'))
    if (nativeKeys.length === 0 || containsReservedLearningMetadata(metadata)) return { outcome: 'not-sent', failureCode: 'native-notice-invalid', retryable: false }
    if (metadata?.['dsh.native-notice'] !== 'v1') return { outcome: 'not-sent', failureCode: 'native-notice-invalid', retryable: false }
    if (intent.attachment !== undefined && !validNativeNoticeAttachment(intent.attachment, intent.format ?? 'plain')) {
      return { outcome: 'not-sent', failureCode: 'native-notice-invalid', retryable: false }
    }
    const expiresAt = Number(metadata['dsh.native-notice.expiresAt']); const binding = this.deliveryStore.getBinding(intent.bindingId)
    const owner = binding === undefined ? undefined : this.deliveryStore.getPrincipal(binding.principal)
    const isWorkerWebNotice = binding?.conversation.channel === 'web'
      && metadata['dsh.native-notice.sourceId'] === 'assistant-delivery/worker-tickets'
    const ownerAuthorized = owner?.status === 'active'
      && (owner.role === 'owner'
        || (isWorkerWebNotice && owner.principal.channel === 'web' && owner.role === 'linked'
          && this.deliveryStore.resolveCanonicalOwnerRoot(owner) !== undefined))
    if (!Number.isSafeInteger(expiresAt) || Date.now() >= expiresAt || binding?.status !== 'active' || !ownerAuthorized
      || owner.id !== metadata['dsh.native-notice.ownerRecordId'] || String(owner.version) !== metadata['dsh.native-notice.ownerVersion']
      || String(binding.version) !== metadata['dsh.native-notice.bindingVersion'] || String(binding.generation) !== metadata['dsh.native-notice.bindingGeneration'] || binding.sessionId !== metadata['dsh.native-notice.sessionId']) return { outcome: 'not-sent', failureCode: 'native-notice-authority-expired', retryable: false }
    try {
      const sourceId = canonicalBackgroundSourceId(metadata['dsh.native-notice.sourceId']!)
      const ownerRouteId = metadata['dsh.native-notice.ownerRouteId']
      if (ownerRouteId !== undefined) {
        const current = this.resolveOwnerRoute(ownerRouteId).binding
        if (current.id !== binding.id || current.version !== binding.version || current.generation !== binding.generation || current.sessionId !== binding.sessionId) throw new Error('route changed')
      } else if (!isWorkerWebNotice) {
        throw new Error('owner route missing')
      }
      const permission = this.policy.evaluate({ subject: { kind: 'background', id: sourceId, workspace: binding.workspace, principal: externalPrincipalId(binding.principal) }, action: 'send', resource: { kind: 'message', id: binding.id }, context: { initiator: 'background' } })
      if (permission.effect !== 'allow') throw new Error('send denied')
    } catch { return { outcome: 'not-sent', failureCode: 'native-notice-policy-revoked', retryable: false } }
    const withdrawable = metadata['dsh.native-notice.withdrawable']
    const authority = metadata['dsh.native-notice.withdrawalAuthority']
    if (withdrawable !== undefined || authority !== undefined) {
      if (withdrawable !== 'v1' || typeof authority !== 'string' || !ownerNotificationAuthorityPattern.test(authority)) return { outcome: 'not-sent', failureCode: 'native-notice-invalid', retryable: false }
      if (options.withdrawal) {
        // Fail closed: without a live check that the authority's current
        // service still vouches for, the notice waits (retryable, bounded by
        // its expiry) instead of sending. A foreign registration under another
        // authority is a different key and never reaches this notice.
        let withdrawn: boolean
        try {
          const live = this.ownerNotificationWithdrawals.get(ownerNotificationWithdrawalKey(authority, canonicalBackgroundSourceId(metadata['dsh.native-notice.sourceId']!)))
          if (live === undefined || !this.withdrawalVouched(live.authority, live.registration)) return { outcome: 'not-sent', failureCode: 'native-notice-withdrawal-unavailable', retryable: true }
          withdrawn = live.registration.isWithdrawn(intent.idempotencyKey)
        } catch { return { outcome: 'not-sent', failureCode: 'native-notice-withdrawal-unavailable', retryable: true } }
        if (withdrawn !== false) return { outcome: 'not-sent', failureCode: 'native-notice-withdrawn', retryable: false }
      }
    }
    return undefined
  }
  #notificationProviderId(intent: Readonly<OutboundIntent>): string { return `native-notice:${createHash('sha256').update(intent.idempotencyKey).update('\u0000').update(intent.bindingId).update('\u0000').update(intent.text).digest('hex')}` }

  #webApprovalGuard(intent: Readonly<OutboundIntent>): Extract<import('./types.js').AdapterSendResult, { outcome: 'not-sent' }> | undefined {
    const approval = intent.approval
    if (intent.format !== 'approval' || approval === undefined) {
      return { outcome: 'not-sent', failureCode: 'approval-authority-expired', retryable: false }
    }
    if (Date.now() >= approval.expiresAt) {
      return { outcome: 'not-sent', failureCode: 'approval-authority-expired', retryable: false }
    }
    if (createHash('sha256').update(intent.text).digest('hex') !== approval.diffHash) {
      return { outcome: 'not-sent', failureCode: 'approval-authority-expired', retryable: false }
    }
    const binding = this.deliveryStore.getBinding(intent.bindingId)
    if (binding === undefined || binding.status !== 'active' || this.ownerLineageForBinding(binding) === undefined) {
      return { outcome: 'not-sent', failureCode: 'approval-authority-expired', retryable: false }
    }
    const proposal = this.policy.getProposal(approval.proposalId)
    if (proposal === undefined
      || proposal.status !== 'pending'
      || Date.now() >= proposal.expiresAt
      || proposal.version !== approval.expectedVersion
      || proposal.diffHash !== approval.diffHash
      || proposal.summary !== approval.title) {
      return { outcome: 'not-sent', failureCode: 'approval-authority-expired', retryable: false }
    }
    return undefined
  }

  #webApprovalProviderId(intent: Readonly<OutboundIntent>): string {
    return `web-approval:${createHash('sha256').update(intent.idempotencyKey).update('\u0000').update(intent.bindingId).update('\u0000').update(intent.approval?.operationId ?? '').digest('hex')}`
  }

  /** Queue a typed owner notice. Accepted means queued; it never asserts user read. */
  enqueueOwnerNotification(input: { sourceId: string; ownerRouteId: string; scope: { principalId: string; principalRecordId: string; principalVersion: number; workspace: string; preset: string }; sessionId: string; idempotencyKey: string; text: string; expiresAt: number; attention?: AttentionEnvelope; withdrawable?: boolean; withdrawalHandle?: string }): OutboxRecord {
    this.assertActive()
    if (!Number.isSafeInteger(input.expiresAt) || input.expiresAt <= Date.now() || typeof input.text !== 'string' || input.text.length === 0 || input.text.length > 16_384) throw new AssistantDeliveryError('policy-denied', 'owner notification is invalid or expired')
    if (input.withdrawable !== undefined && typeof input.withdrawable !== 'boolean') throw new AssistantDeliveryError('policy-denied', 'owner notification is invalid or expired')
    if (input.withdrawalHandle !== undefined && input.withdrawable !== true) throw new AssistantDeliveryError('policy-denied', 'owner notification is invalid or expired')
    // A withdrawable notice must present a live handle for its own source; the
    // notice is then bound to that handle's authority, which alone controls it.
    const withdrawal = input.withdrawable === true ? this.liveWithdrawal(input.withdrawalHandle, input.sourceId) : undefined
    if (input.withdrawable === true && withdrawal === undefined) throw new AssistantDeliveryError('policy-denied', 'owner notification withdrawal is not registered for this source')
    const resolved = this.resolveOwnerRoute(input.ownerRouteId)
    const binding = resolved.binding; const owner = this.deliveryStore.getPrincipal(binding.principal)
    if (binding.sessionId !== input.sessionId || binding.workspace !== input.scope.workspace || binding.agentPreset !== input.scope.preset
      || externalPrincipalId(binding.principal) !== input.scope.principalId || owner?.id !== input.scope.principalRecordId || owner.version !== input.scope.principalVersion) throw new AssistantDeliveryError('policy-denied', 'owner notification authority is no longer current')
    return this.enqueueBackgroundAuthorized({ sourceId: input.sourceId, workspace: binding.workspace, bindingId: binding.id, idempotencyKey: input.idempotencyKey, text: input.text, format: 'plain', metadata: {
      'dsh.native-notice': 'v1', 'dsh.native-notice.sourceId': input.sourceId, 'dsh.native-notice.ownerRouteId': input.ownerRouteId, 'dsh.native-notice.expiresAt': String(input.expiresAt), 'dsh.native-notice.ownerRecordId': owner.id,
      'dsh.native-notice.ownerVersion': String(owner.version), 'dsh.native-notice.bindingVersion': String(binding.version), 'dsh.native-notice.bindingGeneration': String(binding.generation), 'dsh.native-notice.sessionId': binding.sessionId,
      ...(withdrawal !== undefined ? { 'dsh.native-notice.withdrawable': 'v1', 'dsh.native-notice.withdrawalAuthority': withdrawal.authority } : {}),
    } }, undefined, { lane: 'owner-notification', envelope: input.attention })
  }

  /**
   * Register the send-time withdrawal check for one owner-notice source (see
   * `OwnerNotificationWithdrawal`). The service in the `authority` slot must
   * vouch for the registration; one live check per (authority, source). A
   * registration its authority no longer vouches for (owner restarted or
   * replaced) is superseded by the next vouched one, so the legitimate owner
   * regains control of notices already queued under its authority. After
   * `unregister`, those notices wait instead of sending.
   */
  registerOwnerNotificationWithdrawal(registration: OwnerNotificationWithdrawal): OwnerNotificationWithdrawalBinding {
    this.assertActive()
    if (!registration || registration.protocol !== ownerNotificationWithdrawalProtocol || typeof registration.isWithdrawn !== 'function'
      || typeof registration.sourceId !== 'string' || typeof registration.authority !== 'string' || !ownerNotificationAuthorityPattern.test(registration.authority)) {
      throw new AssistantDeliveryError('runtime-conflict', 'invalid owner notification withdrawal')
    }
    const authority = registration.authority
    const sourceId = canonicalBackgroundSourceId(registration.sourceId)
    if (!this.withdrawalVouched(authority, registration)) throw new AssistantDeliveryError('runtime-conflict', 'owner notification withdrawal is not owned by its authority')
    const key = ownerNotificationWithdrawalKey(authority, sourceId)
    const existing = this.ownerNotificationWithdrawals.get(key)
    if (existing !== undefined) {
      if (this.withdrawalVouched(existing.authority, existing.registration)) throw new AssistantDeliveryError('runtime-conflict', 'owner notification withdrawal already registered')
      this.ownerNotificationWithdrawalHandles.delete(existing.handle)
    }
    const handle = randomBytes(32).toString('base64url')
    const entry = Object.freeze({ handle, authority, sourceId, registration })
    this.ownerNotificationWithdrawals.set(key, entry)
    this.ownerNotificationWithdrawalHandles.set(handle, key)
    let live = true
    return Object.freeze({ handle, unregister: () => {
      if (!live) return
      live = false
      this.ownerNotificationWithdrawalHandles.delete(handle)
      if (this.ownerNotificationWithdrawals.get(key) === entry) this.ownerNotificationWithdrawals.delete(key)
    } })
  }

  /** The service now in `authority`'s slot vouches for this exact registration object. */
  private withdrawalVouched(authority: string, registration: Readonly<OwnerNotificationWithdrawal>): boolean {
    try {
      const owner = this.context.get(authority as never, false) as unknown as Partial<OwnerNotificationWithdrawalAuthority> | undefined
      return typeof owner?.ownsOwnerNotificationWithdrawal === 'function' && owner.ownsOwnerNotificationWithdrawal(registration) === true
    } catch { return false }
  }

  /** Live, still-vouched registration behind `handle`, for exactly `sourceId`. */
  private liveWithdrawal(handle: unknown, sourceId: string): Readonly<{ authority: string; sourceId: string }> | undefined {
    if (typeof handle !== 'string') return undefined
    const key = this.ownerNotificationWithdrawalHandles.get(handle)
    const entry = key === undefined ? undefined : this.ownerNotificationWithdrawals.get(key)
    if (entry === undefined || entry.handle !== handle || !this.withdrawalVouched(entry.authority, entry.registration)) return undefined
    let canonical: string
    try { canonical = canonicalBackgroundSourceId(sourceId) } catch { return undefined }
    return canonical === entry.sourceId ? entry : undefined
  }

  /**
   * Read-only lookup of an owner notice by idempotency key. The caller
   * presents its withdrawal handle; the lookup is scoped to that handle's
   * source and authority. A key held by another source, another authority,
   * a non-withdrawable notice or a non-notice record reads as absent. Never
   * returns text or metadata.
   */
  inspectOwnerNotification(input: Readonly<{ sourceId: string; idempotencyKey: string; withdrawalHandle: string }>): Readonly<OwnerNotificationRecordView> | undefined {
    this.assertActive()
    if (typeof input?.idempotencyKey !== 'string' || input.idempotencyKey.length === 0 || input.idempotencyKey.length > 256) throw new AssistantDeliveryError('runtime-conflict', 'invalid owner notification lookup')
    const withdrawal = this.liveWithdrawal(input.withdrawalHandle, input.sourceId)
    if (withdrawal === undefined) throw new AssistantDeliveryError('runtime-conflict', 'owner notification withdrawal is not registered for this source')
    const record = this.deliveryStore.getOutboxByIdempotencyKey(input.idempotencyKey)
    const metadata = record?.intent.metadata
    if (record === undefined || metadata?.['dsh.native-notice'] !== 'v1' || typeof metadata['dsh.native-notice.sourceId'] !== 'string') return undefined
    let stored: string
    try { stored = canonicalBackgroundSourceId(metadata['dsh.native-notice.sourceId']) } catch { return undefined }
    if (stored !== withdrawal.sourceId) return undefined
    // A row this authority did not queue (another authority, or no withdrawal
    // binding at all) reads as absent, so the caller never adopts it.
    if (metadata['dsh.native-notice.withdrawalAuthority'] !== withdrawal.authority) return undefined
    return Object.freeze({ outboxId: record.id, status: record.status })
  }

  /**
   * Register the slice-5 reply consumer for one owner-notice source (see
   * `OwnerNotificationReply`). The service in the `authority` slot must vouch
   * for the exact object; one live consumer per (authority, source). A
   * registration its authority no longer vouches for is superseded by the
   * next vouched one, so a restarted owner regains its replies without a new
   * notice. Registering never sends anything and grants no send authority.
   */
  registerOwnerNotificationReply(registration: OwnerNotificationReply): OwnerNotificationReplyBinding {
    this.assertActive()
    if (!registration || registration.protocol !== ownerNotificationReplyProtocol
      || typeof registration.authority !== 'string' || !ownerNotificationAuthorityPattern.test(registration.authority)
      || typeof registration.sourceId !== 'string' || typeof registration.idempotencyKeyPrefix !== 'string'
      || registration.idempotencyKeyPrefix.length < 1 || registration.idempotencyKeyPrefix.length > 128
      || typeof registration.consume !== 'function') {
      throw new AssistantDeliveryError('runtime-conflict', 'invalid owner notification reply consumer')
    }
    const authority = registration.authority
    const sourceId = canonicalBackgroundSourceId(registration.sourceId)
    if (!this.replyVouched(authority, registration)) throw new AssistantDeliveryError('runtime-conflict', 'owner notification reply is not owned by its authority')
    const key = ownerNotificationWithdrawalKey(authority, sourceId)
    const existing = this.ownerNotificationReplies.get(key)
    if (existing !== undefined) {
      if (this.replyVouched(existing.authority, existing.registration)) throw new AssistantDeliveryError('runtime-conflict', 'owner notification reply already registered')
      this.ownerNotificationReplies.delete(key)
    }
    const entry = Object.freeze({ authority, sourceId, registration })
    this.ownerNotificationReplies.set(key, entry)
    let live = true
    return Object.freeze({ unregister: () => {
      if (!live) return
      live = false
      if (this.ownerNotificationReplies.get(key) === entry) this.ownerNotificationReplies.delete(key)
    } })
  }

  /** The service now in `authority`'s slot vouches for this exact reply registration. */
  private replyVouched(authority: string, registration: Readonly<OwnerNotificationReply>): boolean {
    try {
      const owner = this.context.get(authority as never, false) as unknown as Partial<OwnerNotificationReplyAuthority> | undefined
      return typeof owner?.ownsOwnerNotificationReply === 'function' && owner.ownsOwnerNotificationReply(registration) === true
    } catch { return false }
  }

  /**
   * Slice 5 matcher: bind one authenticated inbound text reply to exactly one
   * accepted/delivered/read owner notice through `replyToProviderMessageId`,
   * require the live registered consumer's source and idempotency-key prefix,
   * an active owner binding/principal with the notice's frozen owner lineage,
   * and an `allow` external `answer-attention-question` Policy decision. On
   * `applied` the Inbox is marked processed; `transient` leaves it pending for
   * a retry. Everything else falls through to ordinary inbound handling.
   */
  inspectOwnerQuestionReply(inbox: InboxRecord, binding: ConversationBinding): 'none' | 'handled' | 'transient' {
    this.assertActive()
    const envelope = inbox.envelope
    const replyTo = envelope.metadata?.replyToProviderMessageId
    if (typeof replyTo !== 'string' || replyTo.length === 0 || envelope.kind !== 'text' || (envelope.attachments?.length ?? 0) > 0) return 'none'
    if (typeof envelope.text !== 'string' || envelope.text.length === 0 || Buffer.byteLength(envelope.text, 'utf8') > 256) return 'none'
    // The reply must come from the active owner binding itself, not another
    // conversation that happens to quote the provider message id.
    if (binding.status !== 'active' || externalPrincipalId(binding.principal) !== externalPrincipalId(envelope.principal)
      || workItemReplyCanonical(envelope.conversation) !== workItemReplyCanonical(binding.conversation)) return 'none'
    const active = this.deliveryStore.getActiveBinding(binding.conversation)
    if (active?.id !== binding.id) return 'none'
    const owner = this.deliveryStore.getPrincipal(binding.principal)
    if (owner?.status !== 'active' || owner.role !== 'owner') return 'none'
    let outbox: OutboxRecord | undefined
    try { outbox = this.deliveryStore.getUniqueOutboxByProviderMessage(inbox.channel, inbox.account, replyTo) } catch { return 'none' }
    if (outbox === undefined || !['accepted', 'delivered', 'read'].includes(outbox.status)) return 'none'
    const metadata = outbox.intent.metadata
    if (metadata?.['dsh.native-notice'] !== 'v1' || typeof metadata['dsh.native-notice.sourceId'] !== 'string'
      || typeof metadata['dsh.native-notice.withdrawalAuthority'] !== 'string') return 'none'
    let sourceId: string
    try { sourceId = canonicalBackgroundSourceId(metadata['dsh.native-notice.sourceId']) } catch { return 'none' }
    const entry = this.ownerNotificationReplies.get(ownerNotificationWithdrawalKey(metadata['dsh.native-notice.withdrawalAuthority'], sourceId))
    if (entry === undefined || !this.replyVouched(entry.authority, entry.registration)) return 'none'
    const registration = entry.registration
    if (!outbox.intent.idempotencyKey.startsWith(registration.idempotencyKeyPrefix)) return 'none'
    if (workItemReplyCanonical(outbox.intent.target.conversation) !== workItemReplyCanonical(envelope.conversation)
      || workItemReplyCanonical(outbox.intent.target.principal) !== workItemReplyCanonical(envelope.principal)) return 'none'
    // The notice froze an exact owner row; a re-paired/replaced owner does not
    // inherit permission to answer the old owner's question.
    if (metadata['dsh.native-notice.ownerRecordId'] !== owner.id
      || metadata['dsh.native-notice.ownerVersion'] !== String(owner.version)) return 'none'
    const decision = this.policy.evaluate({
      subject: { kind: 'external', id: externalPrincipalId(binding.principal), workspace: binding.workspace, principal: externalPrincipalId(binding.principal) },
      action: 'answer-attention-question', resource: { kind: 'message', id: binding.id }, context: { initiator: 'external' },
    })
    if (decision.effect !== 'allow') return 'none'
    let outcome: OwnerNotificationReplyOutcome
    try {
      outcome = registration.consume(Object.freeze({
        inboxId: inbox.id, envelopeHash: inbox.envelopeHash, outboxId: outbox.id, providerMessageId: replyTo,
        idempotencyKey: outbox.intent.idempotencyKey, sourceId, principalId: externalPrincipalId(binding.principal),
        text: envelope.text, receivedAt: inbox.receivedAt,
      }))
    } catch {
      return 'transient'
    }
    if (outcome === 'ignored') return 'none'
    if (outcome !== 'applied') return 'transient'
    try {
      this.deliveryStore.markInboxProcessed(inbox.id, binding.id)
    } catch {
      // The consumer's own durable effect already committed; if recording that
      // here fails, never fall through and send the authorization to the Agent.
      return this.deliveryStore.getInbox(inbox.id)?.status === 'processed' ? 'handled' : 'transient'
    }
    return 'handled'
  }

  /**
   * Dedicated Automation result lane. Every learning field is derived from an
   * authoritative Automations receipt; callers cannot supply metadata,
   * idempotency, source identity, occurrence, timestamp, or feedback text.
   */
  enqueueAutomationResult(input: {
    automationId: string
    runId: string
    workspace: string
    bindingId: string
    outputPreview: string
  }): OutboxRecord {
    this.assertActive()
    if (typeof input.outputPreview !== 'string') {
      throw new AssistantDeliveryError('runtime-conflict', 'Automation result output is invalid')
    }
    const outputDigest = createHash('sha256').update(input.outputPreview).digest('hex')
    const resolver = this.context.get('assistantAutomations')
    if (!isAutomationDeliveryEvidenceResolver(resolver)) {
      throw new AssistantDeliveryError('runtime-conflict', 'Automation delivery evidence is unavailable')
    }
    let proof: ReturnType<AutomationDeliveryEvidenceResolver['resolveDeliveryEvidence']>
    try {
      proof = resolver.resolveDeliveryEvidence({
        automationId: input.automationId,
        runId: input.runId,
        expectedWorkspace: input.workspace,
        expectedBindingId: input.bindingId,
        expectedOutputDigest: outputDigest,
      })
    } catch {
      throw new AssistantDeliveryError('runtime-conflict', 'Automation delivery evidence was rejected')
    }
    if (proof === undefined || proof.schemaVersion !== 1 || proof.source !== 'assistant-automations'
      || proof.executionKind !== 'agent' || proof.executionStatus !== 'succeeded'
      || proof.automationId !== input.automationId || proof.runId !== input.runId
      || proof.workspace !== input.workspace || proof.bindingId !== input.bindingId
      || proof.situation !== `automation:${input.automationId}`
      || proof.outputDigest !== outputDigest || !/^[a-f0-9]{64}$/u.test(proof.proofDigest)
      || !Number.isSafeInteger(proof.occurredAt) || proof.occurredAt < 0) {
      throw new AssistantDeliveryError('runtime-conflict', 'Automation delivery evidence is mismatched')
    }
    const binding = this.deliveryStore.getBinding(input.bindingId)
    if (binding === undefined || binding.status !== 'active' || !this.hasActivePrincipal(binding)
      || binding.workspace !== input.workspace || binding.agentPreset !== proof.agentPreset) {
      throw new AssistantDeliveryError('missing-binding', 'Automation result binding is unavailable or mismatched')
    }
    const decision = this.policy.authorize({
      subject: { kind: 'background', id: proof.automationId,
        workspace: proof.workspace, principal: externalPrincipalId(binding.principal) },
      action: 'send', resource: { kind: 'message', id: binding.id }, context: { initiator: 'background' },
    }, { idempotencyKey: `message-send:automation:${proof.occurrenceId}:${binding.id}` })
    if (decision.effect !== 'allow') throw policyDenied(decision)
    if (!this.hasActivePrincipal(binding)) {
      throw new AssistantDeliveryError('missing-binding', 'delivery binding principal is no longer active')
    }
    const text = `${input.outputPreview}${automationObjectiveFeedbackFooter}`
    if (Buffer.byteLength(text, 'utf8') > this.config.maxTextBytes) {
      throw new AssistantDeliveryError('runtime-conflict', 'Automation result exceeds the delivery text limit')
    }
    return this.auditAttention('automation-result', proof.automationId, { lanePurpose: { purpose: 'result' } }, this.deliveryStore.enqueue({
      idempotencyKey: `automation:${proof.occurrenceId}:${binding.id}`,
      bindingId: binding.id,
      target: { conversation: binding.conversation, principal: binding.principal },
      text,
      format: 'markdown',
      metadata: Object.freeze({
        'dsh.learning.schemaVersion': '2',
        'dsh.learning.kind': 'automation-run',
        'dsh.learning.automationId': proof.automationId,
        'dsh.learning.runId': proof.runId,
        'dsh.learning.situation': proof.situation,
        'dsh.learning.occurredAt': String(proof.occurredAt),
        'dsh.learning.executionStatus': proof.executionStatus,
        'dsh.learning.outputDigest': proof.outputDigest,
        'dsh.learning.proofDigest': proof.proofDigest,
      }),
    }))
  }

  /** Resolve the current generation of one exact Host-owned owner route. */
  resolveOwnerRoute(authorityIdInput: string): ResolvedOwnerRoute {
    this.assertActive()
    const authorityId = canonicalOwnerRouteId(authorityIdInput)
    const authority = this.ownerRoutes.get(authorityId)
    if (authority === undefined) {
      throw new AssistantDeliveryError('missing-binding', 'owner route authority is not configured')
    }
    const binding = this.deliveryStore.getActiveBinding(authority.conversation)
    const owner = binding === undefined ? undefined : this.deliveryStore.getPrincipal(binding.principal)
    if (binding === undefined || binding.status !== 'active'
      || !bindingMatchesOwnerRoute(binding, authority)
      || owner?.status !== 'active' || owner.role !== 'owner') {
      throw new AssistantDeliveryError('missing-binding', 'active binding does not match owner route authority')
    }
    return {
      authorityId,
      binding,
      snapshot: ownerRouteBindingSnapshot(authority, binding),
    }
  }

  /** Host-only enumeration of active owner routes; zero message or secret exposure. */
  listActiveOwnerRouteScopes(): readonly OwnerRouteScopeSummary[] {
    this.assertActive()
    const scopes: OwnerRouteScopeSummary[] = []
    for (const [authorityId, authority] of this.ownerRoutes) {
      const binding = this.deliveryStore.getActiveBinding(authority.conversation)
      const owner = binding === undefined ? undefined : this.deliveryStore.getPrincipal(binding.principal)
      if (binding === undefined || binding.status !== 'active'
        || !bindingMatchesOwnerRoute(binding, authority)
        || owner?.status !== 'active' || owner.role !== 'owner') {
        continue
      }
      scopes.push(Object.freeze({
        authorityId,
        authorityHash: ownerRouteAuthorityHash(authority),
        principalId: externalPrincipalId(binding.principal),
        principalRecordId: owner.id,
        principalVersion: owner.version,
        workspace: binding.workspace,
        agentPreset: binding.agentPreset,
      }))
    }
    return Object.freeze(scopes)
  }

  /** Host-only enumeration of active owner binding scopes even without configured ownerRoutes. */
  listActiveOwnerBindingScopes(): readonly {
    principalId: string
    principalRecordId: string
    principalVersion: number
    workspace: string
    agentPreset: string
  }[] {
    this.assertActive()
    return Object.freeze(this.deliveryStore.listActiveOwnerBindingScopes())
  }

  /** Host-only check whether any delivery bindings or principals exist in the store. */
  hasAnyBindings(): boolean {
    this.assertActive()
    return this.deliveryStore.hasAnyBindings()
  }

  /** Host-only metadata lookup for a principal record id without exposing external PII. */
  getPrincipalByRecordId(id: string): Readonly<{
    id: string
    version: number
    role: 'owner' | 'linked'
    status: 'active' | 'revoked'
  }> | undefined {
    this.assertActive()
    const record = this.deliveryStore.getPrincipalByRecordId(id)
    if (record === undefined) return undefined
    return Object.freeze({
      id: record.id,
      version: record.version,
      role: record.role,
      status: record.status,
    })
  }

  /** Read-only Host hint for out-of-the-box assistant-dreaming provisioning. */
  defaultDreamingScopeHint(): Readonly<{
    workspace: string
    preset: string
    principalId: string
    ownerRouteId: string
    activeRoute: boolean
  }> {
    this.assertActive()
    const active = this.listActiveOwnerRouteScopes()[0]
    if (active !== undefined) {
      return Object.freeze({
        workspace: active.workspace,
        preset: active.agentPreset,
        principalId: active.principalId,
        ownerRouteId: active.authorityId,
        activeRoute: true,
      })
    }
    const configured = [...this.ownerRoutes.values()][0]
    if (configured !== undefined) {
      return Object.freeze({
        workspace: configured.workspace,
        preset: configured.agentPreset,
        principalId: externalPrincipalId(configured.principal),
        ownerRouteId: configured.id,
        activeRoute: false,
      })
    }
    const bound = this.deliveryStore.listActiveOwnerBindingScopes()[0]
    if (bound !== undefined) {
      return Object.freeze({
        workspace: bound.workspace,
        preset: bound.agentPreset,
        principalId: bound.principalId,
        ownerRouteId: 'default-owner-route',
        activeRoute: false,
      })
    }
    return Object.freeze({
      workspace: resolve(this.config.defaultWorkspace),
      preset: this.config.defaultAgentPreset,
      principalId: 'owner:default',
      ownerRouteId: 'default-owner-route',
      activeRoute: false,
    })
  }

  /** Read-only Host default model selection configured on Delivery. */
  defaultModelSelection(): Readonly<{ provider: string; model: string }> {
    this.assertActive()
    return Object.freeze({
      provider: this.config.agentProvider,
      model: this.config.agentModel,
    })
  }

  /**
   * Read-only Host observation of the configured owner, even after its binding
   * has been revoked. Missing routes and transient failures are not revocation.
   */
  inspectOwnerRouteState(input: {
    authorityId: string
    principalId: string
    workspace: string
    agentPreset: string
  }): OwnerRouteStateInspection {
    this.assertActive()
    let authorityId: string
    try {
      authorityId = canonicalOwnerRouteId(input.authorityId)
    } catch {
      return Object.freeze({ status: 'unavailable', reason: 'authority-invalid' })
    }
    const authority = this.ownerRoutes.get(authorityId)
    if (authority === undefined) {
      return Object.freeze({ status: 'unavailable', reason: 'authority-unconfigured' })
    }
    const principalId = externalPrincipalId(authority.principal)
    // Equality with the bounded, validated authority also excludes malformed
    // scope values. Match validateOwnerRoute's NFC/trim normalization first.
    const text = (value: unknown): string | undefined => typeof value === 'string'
      ? value.normalize('NFC').trim() : undefined
    if (text(input.principalId) !== principalId || text(input.workspace) !== authority.workspace
      || text(input.agentPreset) !== authority.agentPreset) {
      return Object.freeze({ status: 'unavailable', reason: 'scope-mismatch' })
    }
    try {
      // Do not resolve an active binding before checking the durable owner:
      // revokePrincipal/handoffOwner revoke that binding in the same transaction.
      const owner = this.deliveryStore.getPrincipal(authority.principal)
      if (owner?.role !== 'owner' || externalPrincipalId(owner.principal) !== principalId) {
        return Object.freeze({ status: 'unavailable', reason: 'owner-unavailable' })
      }
      if (owner.status === 'revoked') {
        return Object.freeze({ status: 'revoked', authorityId,
          authorityHash: ownerRouteAuthorityHash(authority), principalId,
          principalRecordId: owner.id, principalVersion: owner.version })
      }
      return Object.freeze({ status: 'active', receipt: this.validateOwnerRoute(input) })
    } catch (error) {
      return Object.freeze({ status: 'unavailable', reason:
        error instanceof AssistantDeliveryError && error.code === 'missing-binding'
          ? 'route-unavailable' : 'inspection-unavailable' })
    }
  }

  /**
   * Revalidate Recovery/other Host work against the live owner route without
   * exposing a session id, conversation id, user message or delivery content.
   */
  validateOwnerRoute(input: {
    authorityId: string
    principalId: string
    workspace: string
    agentPreset: string
  }): Readonly<OwnerRouteValidationReceipt> {
    return this.ownerRouteReceipt(input).receipt
  }

  /**
   * Host-only: the same receipt as `validateOwnerRoute`, plus the id of the
   * exact active binding it was resolved from (one resolve, so both describe
   * the same route state). Not an Agent tool; same `missing-binding` errors.
   */
  inspectOwnerRouteBinding(input: {
    authorityId: string
    principalId: string
    workspace: string
    agentPreset: string
  }): Readonly<OwnerRouteBindingReceipt> {
    const { receipt, bindingId } = this.ownerRouteReceipt(input)
    return Object.freeze({ protocol: 'assistant-delivery/owner-route-binding/v1' as const, receipt, bindingId })
  }

  private ownerRouteReceipt(input: {
    authorityId: string
    principalId: string
    workspace: string
    agentPreset: string
  }): Readonly<{ receipt: Readonly<OwnerRouteValidationReceipt>; bindingId: string }> {
    this.assertActive()
    const resolved = this.resolveOwnerRoute(input.authorityId)
    const authority = this.ownerRoutes.get(resolved.authorityId)!
    const principalLineage = this.ownerLineageForBinding(resolved.binding)
    if (principalLineage === undefined) {
      throw new AssistantDeliveryError('missing-binding', 'owner route principal lineage is unavailable')
    }
    const expectedPrincipal = externalPrincipalId(authority.principal)
    const text = (value: unknown, label: string, maxBytes: number): string => {
      if (typeof value !== 'string') {
        throw new AssistantDeliveryError('missing-binding', `owner route ${label} is invalid`)
      }
      const normalized = value.normalize('NFC').trim()
      const hasControl = [...normalized].some(character => {
        const point = character.codePointAt(0)!
        return point <= 0x1f || point === 0x7f
      })
      if (normalized === '' || Buffer.byteLength(normalized, 'utf8') > maxBytes || hasControl) {
        throw new AssistantDeliveryError('missing-binding', `owner route ${label} is invalid`)
      }
      return normalized
    }
    const principalId = text(input.principalId, 'principal', 1_024)
    const workspace = text(input.workspace, 'workspace', 4_096)
    const agentPreset = text(input.agentPreset, 'preset', 200)
    if (principalId !== expectedPrincipal || workspace !== authority.workspace
      || agentPreset !== authority.agentPreset) {
      throw new AssistantDeliveryError('missing-binding', 'owner route authority does not match the requested scope')
    }
    const receipt = Object.freeze({
      receiptVersion: 2 as const,
      authorityId: resolved.authorityId,
      authorityHash: resolved.snapshot.authorityHash,
      principalId,
      principalRecordId: principalLineage.principalRecordId,
      principalVersion: principalLineage.principalVersion,
      workspace,
      agentPreset,
      bindingVersion: resolved.snapshot.bindingVersion,
      generation: resolved.snapshot.generation,
    })
    return Object.freeze({ receipt, bindingId: resolved.snapshot.bindingId })
  }

  /** Host-only proof that the live caller Agent belongs to the current owner route. */
  validateOwnerAgentForRoute(
    agent: Agent,
    authorityId: string,
  ): ReturnType<AssistantDeliveryService['validateOwnerRoute']> | undefined {
    if (!this.active || typeof agent !== 'object' || agent === null || agent.session === undefined) return undefined
    const agents = this.context.get('agents')
    const sessions = this.context.get('sessions')
    if (agents === undefined || sessions === undefined) return undefined
    const sessionId = String(agent.session.id)
    const liveCaller = () => String(agent.id) === sessionId
      && agents.get(agent.id) === agent
      && sessions.get(agent.id) === agent.session
    if (!liveCaller()) return undefined

    const matches = (
      attestation: NonNullable<ReturnType<AssistantDeliveryService['preferencePrincipalForAgent']>>,
      route: ResolvedOwnerRoute,
      receipt: ReturnType<AssistantDeliveryService['validateOwnerRoute']>,
    ): boolean => attestation.sessionId === sessionId
      && attestation.bindingId === route.binding.id
      && attestation.bindingVersion === route.binding.version
      && attestation.bindingGeneration === route.binding.generation
      && route.binding.sessionId === sessionId
      && route.snapshot.bindingId === attestation.bindingId
      && route.snapshot.bindingVersion === attestation.bindingVersion
      && route.snapshot.generation === attestation.bindingGeneration
      && attestation.principalId === receipt.principalId
      && attestation.principalLineage.principalRecordId === receipt.principalRecordId
      && attestation.principalLineage.principalVersion === receipt.principalVersion
      && attestation.scope.workspace === receipt.workspace
      && attestation.scope.preset === receipt.agentPreset
      && agent.session.header.cwd === receipt.workspace
      && agent.session.header.agentPreset === receipt.agentPreset
      && route.authorityId === receipt.authorityId
      && route.snapshot.authorityHash === receipt.authorityHash
      && route.snapshot.bindingVersion === receipt.bindingVersion
      && route.snapshot.generation === receipt.generation

    try {
      const first = this.preferencePrincipalForAgent(agent)
      if (first === undefined) return undefined
      const route = this.resolveOwnerRoute(authorityId)
      const receipt = this.validateOwnerRoute({
        authorityId: route.authorityId,
        principalId: first.principalId,
        workspace: first.scope.workspace,
        agentPreset: first.scope.preset,
      })
      if (!matches(first, route, receipt)) return undefined
      const current = this.preferencePrincipalForAgent(agent)
      const currentRoute = this.resolveOwnerRoute(authorityId)
      return current !== undefined && liveCaller() && matches(current, currentRoute, receipt)
        ? receipt
        : undefined
    } catch (error) {
      if (error instanceof AssistantDeliveryError && error.code === 'missing-binding') return undefined
      throw error
    }
  }

  /**
   * Host-only, READ-ONLY proof that the live caller Agent is bound to an
   * active `linked` principal whose `linked_to_id` is the CURRENT owner row of
   * this owner route. The receipt has a distinct protocol and no
   * `receiptVersion`, so v2 owner checks reject it; it never grants owner,
   * approval, continuation or mutation authority. Every call re-reads the
   * route, the root owner, the alias binding and the alias principal twice.
   */
  inspectOwnerAliasRoute(agent: Agent, authorityId: string): Readonly<OwnerAliasReceipt> | undefined {
    if (!this.active || typeof agent !== 'object' || agent === null || agent.session === undefined
      || typeof authorityId !== 'string' || authorityId.length === 0
      || Buffer.byteLength(authorityId) > toolApprovalIdentityBytes) return undefined
    const agents = this.context.get('agents')
    const sessions = this.context.get('sessions')
    if (agents === undefined || sessions === undefined) return undefined
    const sessionId = String(agent.session.id)
    const liveCaller = () => String(agent.id) === sessionId
      && agents.get(agent.id) === agent
      && sessions.get(agent.id) === agent.session
    if (!liveCaller()) return undefined
    const read = (): Readonly<OwnerAliasReceipt> | undefined => {
      const route = this.resolveOwnerRoute(authorityId)
      const authority = this.ownerRoutes.get(route.authorityId)
      const root = this.deliveryStore.getPrincipal(route.binding.principal)
      if (authority === undefined || root?.status !== 'active' || root.role !== 'owner'
        || JSON.stringify(root.principal) !== JSON.stringify(route.binding.principal)) return undefined
      const binding = this.deliveryStore.getBindingBySession(sessionId)
      if (binding?.status !== 'active' || binding.sessionId !== sessionId || binding.id === route.binding.id
        || this.deliveryStore.getActiveBinding(binding.conversation)?.id !== binding.id
        || binding.workspace !== authority.workspace || binding.agentPreset !== authority.agentPreset
        || agent.session.header.cwd !== binding.workspace
        || agent.session.header.agentPreset !== binding.agentPreset) return undefined
      const alias = this.deliveryStore.getPrincipal(binding.principal)
      if (alias?.status !== 'active' || alias.role !== 'linked'
        || typeof alias.linkedToId !== 'string' || alias.linkedToId !== root.id || alias.id === root.id
        || JSON.stringify(alias.principal) !== JSON.stringify(binding.principal)) return undefined
      return Object.freeze({
        protocol: 'assistant-delivery/owner-alias-receipt/v1' as const,
        authorityId: route.authorityId,
        authorityHash: route.snapshot.authorityHash,
        workspace: authority.workspace,
        agentPreset: authority.agentPreset,
        alias: Object.freeze({
          principalId: externalPrincipalId(alias.principal),
          principalRecordId: alias.id,
          principalVersion: alias.version,
          bindingId: binding.id,
          bindingVersion: binding.version,
          bindingGeneration: binding.generation,
          sessionId,
        }),
        root: Object.freeze({
          principalId: externalPrincipalId(root.principal),
          principalRecordId: root.id,
          principalVersion: root.version,
          bindingVersion: route.snapshot.bindingVersion,
          generation: route.snapshot.generation,
        }),
      })
    }
    try {
      const first = read()
      if (first === undefined) return undefined
      const current = read()
      return current !== undefined && liveCaller()
        && acceptanceCanonicalJson(current) === acceptanceCanonicalJson(first) ? first : undefined
    } catch (error) {
      if (error instanceof AssistantDeliveryError && error.code === 'missing-binding') return undefined
      throw error
    }
  }

  /**
   * Host-only proof of one live, unsettled native tool call in the alias's
   * exact claimed human Inbox turn. Read-only; it is NOT an owner foreground
   * proof (`assistant-delivery/foreground-tool-call/v1`) and must never be
   * accepted where one is required.
   */
  inspectOwnerAliasForegroundToolCall(input: Readonly<{
    agent: Agent; authorityId: string; callId: string; toolName: string; argumentsJson: string
  }>): Readonly<OwnerAliasForegroundToolCallAttestation> | undefined {
    if (!input || typeof input !== 'object'
      || typeof input.authorityId !== 'string' || input.authorityId.length === 0
      || typeof input.callId !== 'string' || input.callId.length === 0
      || typeof input.toolName !== 'string' || input.toolName.length === 0
      || typeof input.argumentsJson !== 'string'
      || Buffer.byteLength(input.authorityId) > toolApprovalIdentityBytes
      || Buffer.byteLength(input.callId) > toolApprovalIdentityBytes
      || Buffer.byteLength(input.toolName) > toolApprovalIdentityBytes
      || Buffer.byteLength(input.argumentsJson) > toolApprovalArgumentBytes) return undefined
    const agent = input.agent
    const receipt = this.inspectOwnerAliasRoute(agent, input.authorityId)
    if (receipt === undefined) return undefined
    const turn = this.currentAliasTurn(agent, receipt)
    if (turn === undefined) return undefined
    const call = inspectUnsettledNativeCall(agent.session.snapshotEvents(), turn.turn,
      input.callId, input.toolName, input.argumentsJson)
    if (call === undefined) return undefined
    const current = this.inspectOwnerAliasRoute(agent, input.authorityId)
    if (current === undefined || acceptanceCanonicalJson(current) !== acceptanceCanonicalJson(receipt)
      || this.currentAliasTurn(agent, receipt) !== turn) return undefined
    return Object.freeze({ protocol: 'assistant-delivery/owner-alias-foreground-tool-call/v1' as const,
      receipt, sourceInboxId: turn.sourceInboxId, sourceEventId: turn.sourceEventId, turn: turn.turn, call })
  }

  private currentAliasTurn(agent: Agent, receipt: Readonly<OwnerAliasReceipt>) {
    const turn = this.aliasTurns.get(agent)
    if (turn === undefined || turn.sessionId !== receipt.alias.sessionId
      || turn.bindingId !== receipt.alias.bindingId || turn.bindingVersion !== receipt.alias.bindingVersion
      || turn.principalRecordId !== receipt.alias.principalRecordId || turn.principalVersion !== receipt.alias.principalVersion
      || turn.linkedToId !== receipt.root.principalRecordId) return undefined
    const binding = this.deliveryStore.getBinding(turn.bindingId)
    const inbox = this.deliveryStore.getInbox(turn.sourceInboxId)
    if (binding?.status !== 'active' || binding.version !== turn.bindingVersion
      || binding.sessionId !== turn.sessionId
      || inbox?.status !== 'claimed' || inbox.bindingId !== binding.id
      || inbox.envelope.eventId !== turn.sourceEventId
      || !this.isInboundAuthorized(binding, inbox.envelope)) return undefined
    const events = agent.session.snapshotEvents()
    const started = events.some(event => event.type === 'turn/start' && event.data.turn === turn.turn)
    const ended = events.some(event => event.type === 'turn/end' && event.data.turn === turn.turn)
    return started && !ended ? turn : undefined
  }

  private captureAliasTurn(agent: Agent, sourceInput: unknown, turnInput: unknown): void {
    if (!this.active || typeof sourceInput !== 'object' || sourceInput === null
      || !Number.isSafeInteger(turnInput) || (turnInput as number) < 0) return
    const source = sourceInput as { kind?: unknown; channel?: unknown; account?: unknown; eventId?: unknown }
    if (source.kind !== 'delivery' || typeof source.channel !== 'string'
      || typeof source.account !== 'string' || typeof source.eventId !== 'string') return
    const sessionId = String(agent.session.id)
    const binding = this.deliveryStore.getBindingBySession(sessionId)
    const inbox = this.deliveryStore.getInboxByProviderEvent(source.channel, source.account, source.eventId)
    const principal = binding === undefined ? undefined : this.deliveryStore.getPrincipal(binding.principal)
    if (binding?.status !== 'active' || inbox?.status !== 'claimed' || inbox.bindingId !== binding.id
      || binding.sessionId !== sessionId || binding.workspace !== agent.session.header.cwd
      || binding.agentPreset !== agent.session.header.agentPreset
      || principal?.status !== 'active' || principal.role !== 'linked' || typeof principal.linkedToId !== 'string'
      || !this.isInboundAuthorized(binding, inbox.envelope)) return
    this.aliasTurns.set(agent, Object.freeze({
      sessionId, bindingId: binding.id, bindingVersion: binding.version,
      principalRecordId: principal.id, principalVersion: principal.version, linkedToId: principal.linkedToId,
      sourceEventId: source.eventId, sourceInboxId: inbox.id, turn: turnInput as number,
    }))
  }

  /** Host-only durable ordinary-turn metadata; never registered as a model tool. */
  listOwnerForegroundTaskSources(input: OwnerForegroundTaskSourceScope & {
    after?: Readonly<OwnerForegroundTaskSourceCursor>; limit?: number
  }): Readonly<OwnerForegroundTaskSourcePage> {
    this.assertActive()
    this.validateOwnerRoute(input)
    return this.deliveryStore.listOwnerForegroundTaskSources(input, this.ownerRoutes.get(input.authorityId)!)
  }

  /** Host-only exact terminal source metadata, including before reply Outbox exists. */
  inspectOwnerForegroundTaskSource(input: OwnerForegroundTaskSourceScope & {
    inboxId: string
  }): Readonly<OwnerForegroundTaskSource> | undefined {
    this.assertActive()
    this.validateOwnerRoute(input)
    return this.deliveryStore.inspectOwnerForegroundTaskSource(input, this.ownerRoutes.get(input.authorityId)!)
  }

  /** Read one exact completed source under the current owner fence. */
  readOwnerForegroundTaskSource(input: OwnerForegroundTaskSourceScope & {
    inboxId: string; expectedSourceDigest: string; maxInputBytes?: number; maxReplyBytes?: number
  }): Readonly<OwnerForegroundTaskSourceContent> | undefined {
    this.assertActive()
    this.validateOwnerRoute(input)
    return this.deliveryStore.readOwnerForegroundTaskSource(input, this.ownerRoutes.get(input.authorityId)!)
  }

  /** Host-only bounded original input, independent of successful reply evidence. */
  readOwnerForegroundTaskInput(input: OwnerForegroundTaskSourceScope & {
    inboxId: string; expectedSourceDigest: string; offset?: number; maxBytes?: number
  }): Readonly<OwnerForegroundTaskInput> | undefined {
    this.assertActive()
    this.validateOwnerRoute(input)
    return this.deliveryStore.readOwnerForegroundTaskInput(input, this.ownerRoutes.get(input.authorityId)!)
  }

  /** Hold Delivery's owner/source writer fence across synchronous downstream adoption. */
  withOwnerForegroundTaskSourceFence<T>(input: OwnerForegroundTaskSourceScope & {
    inboxId: string; expectedSourceDigest: string; maxInputBytes?: number; maxReplyBytes?: number
  }, callback: (source: Readonly<OwnerForegroundTaskSourceContent>) => T): T {
    this.assertActive()
    this.validateOwnerRoute(input)
    return this.deliveryStore.withOwnerForegroundTaskSourceFence(input, this.ownerRoutes.get(input.authorityId)!, callback)
  }

  /** Hold one owner/source writer fence for a bounded, ordered batch of sources. */
  withOwnerForegroundTaskSourcesFence<T>(input: OwnerForegroundTaskSourceScope & {
    sources: readonly Readonly<OwnerForegroundTaskSourceRef>[]
  }, callback: (sources: readonly (Readonly<OwnerForegroundTaskSourceContent> | undefined)[]) => T): T {
    this.assertActive()
    this.validateOwnerRoute(input)
    return this.deliveryStore.withOwnerForegroundTaskSourcesFence(input, this.ownerRoutes.get(input.authorityId)!, callback)
  }

  /** One Delivery → Evaluation → WorkItems source fence; callback must be local and synchronous. */
  withOwnerLearningSourcesFence<T>(input:OwnerForegroundTaskSourceScope & {sources:readonly OwnerLearningSourceExpectation[]}, callback:(sources:readonly OwnerLearningSourceSnapshot[])=>T):T {
    this.assertActive()
    input=learningSourceData(input)
    if(typeof callback!=='function' || !Array.isArray(input.sources) || input.sources.length>1_000)throw new AssistantDeliveryError('runtime-conflict','invalid learning source batch')
    // Snapshot caller data before any peer callbacks. Never retain live accessors or mutable expectations.
    const sources=input.sources
    const keys=new Set<string>(),hex=/^[a-f0-9]{64}$/u
    for(const source of sources){
      if(!source || !['foreground','work-item'].includes(source.kind) || !hex.test(source.expectedSourceDigest))throw new AssistantDeliveryError('runtime-conflict','invalid learning source expectation')
      const id=source.kind==='foreground'?source.inboxId:source.itemId,key=`${source.kind}:${id}`
      if(typeof id!=='string' || !id || keys.has(key))throw new AssistantDeliveryError('runtime-conflict','learning source identities must be unique')
      keys.add(key)
      if(source.kind==='work-item' && (typeof source.outcomeId!=='string' || !source.outcomeId || !hex.test(source.expectedContentDigest)
        || !source.canonical || !Number.isSafeInteger(source.canonical.version) || source.canonical.version<1 || !hex.test(source.canonical.digest)
        || !['achieved','not-achieved'].includes(source.canonical.objectiveStatus)))throw new AssistantDeliveryError('runtime-conflict','invalid work item learning expectation')
    }
    this.validateOwnerRoute(input)
    const evaluation=this.context.get('assistantEvaluation' as never,false) as AssistantEvaluationService|undefined
    if(!evaluation?.withTrustedCanonicalScopeWriterFence)throw new AssistantDeliveryError('runtime-conflict','canonical source fence is unavailable')
    const evaluationIdentity=workItemPeerIdentity(evaluation)
    return this.deliveryStore.withOwnerLearningSourceFence(input,this.ownerRoutes.get(input.authorityId)!,()=>{
      const feedbackRegistration=sources.some(source=>source.kind==='work-item')?this.currentWorkItemReplyConsumer():undefined
      const prepared=sources.map(source=>{
        if(source.kind!=='work-item')return undefined
        const state=this.ownerWorkItemLearningTaskState({...input,outcomeId:source.outcomeId})
        return state?{...state,task:learningSourceData(state.task),revision:learningSourceData(state.revision),resolved:{...state.resolved,proof:learningSourceData(state.resolved.proof)}}:undefined
      })
      const peer=this.context.get('assistantWorkItems' as never,false) as unknown as {withOwnerWorkItemFeedbackTargetsFence?<R>(capabilities:readonly unknown[],callback:(proofs:readonly (Readonly<TrustedWorkItemOwnerFeedbackProof>|undefined)[])=>R):R}|undefined
      const peerIdentity=workItemPeerIdentity(peer)
      const scope=evaluation.canonicalHostScope({workspace:input.workspace,preset:input.agentPreset})
      const {scopeWatermark}=evaluation.listTrustedTaskLearningProjections({scope,limit:1})
      const fenced=evaluation.withTrustedCanonicalScopeWriterFence({scope,scopeWatermark},()=>{
        const active=prepared.flatMap((state,index)=>state?[{state,index}]:[])
        const finish=(proofs:readonly (Readonly<TrustedWorkItemOwnerFeedbackProof>|undefined)[])=>{
          proofs=learningSourceData(proofs)
          if(!Array.isArray(proofs) || proofs.length!==active.length)throw new AssistantDeliveryError('runtime-conflict','work item proof batch is misaligned')
          if(!this.active || workItemPeerIdentity(this.context.get('assistantEvaluation' as never,false))!==evaluationIdentity
            || workItemPeerIdentity(this.context.get('assistantWorkItems' as never,false))!==peerIdentity)throw new AssistantDeliveryError('runtime-conflict','learning source provider changed')
          const owner=this.validateOwnerRoute(input)
          if(owner.authorityHash!==input.expectedOwner.authorityHash || owner.principalRecordId!==input.expectedOwner.principalRecordId
            || owner.principalVersion!==input.expectedOwner.principalVersion)throw new AssistantDeliveryError('runtime-conflict','learning source owner changed')
          const available=new Map<number,Readonly<OwnerWorkItemLearningTask>>()
          for(const [offset,{state,index}] of active.entries()){
            const proof=proofs[offset],expectation=sources[index]!
            if(expectation.kind!=='work-item' || !proof || workItemReplyCanonical(proof)!==workItemReplyCanonical(state.resolved.proof))continue
            const current=evaluation.getTrustedWorkItemLearningProjection({scope,itemId:expectation.itemId})
            const revision=evaluation.inspectTrustedTaskOwnerRevision({scope,outcomeId:expectation.outcomeId,principalRecordId:owner.principalRecordId,principalVersion:owner.principalVersion})
            if(state.resolved.peerIdentity!==peerIdentity || workItemReplyCanonical(current)!==workItemReplyCanonical(state.task.canonical)
              || workItemReplyCanonical(revision)!==workItemReplyCanonical(state.revision) || state.task.proofIdentity.itemId!==expectation.itemId
              || state.task.sourceDigest!==expectation.expectedSourceDigest || state.task.presentationDigest!==expectation.expectedContentDigest
              || !current?.objective || current.objective.outcomeId!==expectation.outcomeId || current.projection.version!==expectation.canonical.version
              || current.projection.digest!==expectation.canonical.digest || current.objective.status!==expectation.canonical.objectiveStatus)continue
            try{this.workItemFeedbackFence(state.intent,true,state.resolved.registration)}catch{continue}
            available.set(index,Object.freeze({...state.task,owner}))
          }
          // Every foreign owns/resolve callback has finished. Only native local source/canonical/Policy reads remain.
          const snapshots=Object.freeze(sources.map((source,index):OwnerLearningSourceSnapshot=>{
            if(source.kind==='work-item'){
              let currentCanonical=evaluation.getTrustedWorkItemLearningProjection({scope,itemId:source.itemId})
              const outcomeId=currentCanonical?.objective?.outcomeId
              let ownerRevision=outcomeId===undefined?undefined:evaluation.inspectTrustedTaskOwnerRevision({scope,outcomeId,principalRecordId:owner.principalRecordId,principalVersion:owner.principalVersion})
              const intent=ownerRevision?.operationId===undefined?undefined:this.deliveryStore.workItemFeedback.findOutcome(ownerRevision.outcomeId,ownerRevision.operationId)
              let authorized=false
              if(feedbackRegistration && currentCanonical?.projection.subjectKind==='work-item' && currentCanonical.projection.subjectRef===source.itemId
                && intent && intent.source.target.itemId===source.itemId && intent.source.owner.principalRecordId===owner.principalRecordId
                && intent.source.owner.principalVersion===owner.principalVersion){
                try{this.workItemFeedbackFence(intent,true,feedbackRegistration);authorized=true}catch{ /* Temporarily unavailable sources do not expose another owner's canonical state. */ }
              }
              if(!authorized){currentCanonical=undefined;ownerRevision=undefined}
              return Object.freeze({kind:'work-item',itemId:source.itemId,task:authorized?available.get(index):undefined,currentCanonical,ownerRevision})
            }
            const content=this.deliveryStore.readOwnerForegroundTaskSource({...input,...source},this.ownerRoutes.get(input.authorityId)!)
            const ownedSource=this.deliveryStore.inspectOwnerForegroundTaskSource({...input,inboxId:source.inboxId},this.ownerRoutes.get(input.authorityId)!)
            const currentCanonical=ownedSource===undefined?undefined:evaluation.getTrustedForegroundLearningProjection({scope,inboxId:source.inboxId})
            const outcomeId=currentCanonical?.objective?.outcomeId ?? currentCanonical?.execution?.outcomeId
            const ownerRevision=outcomeId===undefined?undefined:evaluation.inspectTrustedTaskOwnerRevision({scope,outcomeId,principalRecordId:owner.principalRecordId,principalVersion:owner.principalVersion})
            const task=outcomeId===undefined?undefined:this.inspectOwnerForegroundLearningTask({...input,outcomeId})
            return Object.freeze({kind:'foreground',inboxId:source.inboxId,content,currentCanonical,ownerRevision,task})
          }))
          return callback(snapshots)
        }
        if(!active.length)return finish([])
        if(!peer?.withOwnerWorkItemFeedbackTargetsFence)throw new AssistantDeliveryError('runtime-conflict','work item batch source fence is unavailable')
        return peer.withOwnerWorkItemFeedbackTargetsFence(active.map(({state})=>state.resolved.capability),finish)
      })
      if(!fenced.matched)throw new AssistantDeliveryError('runtime-conflict','canonical source scope changed')
      return fenced.value
    })
  }

  /** Strict single-source wrapper: unavailable or changed sources never invoke the callback. */
  withOwnerWorkItemLearningTaskFence<T>(input:OwnerWorkItemLearningTaskFenceInput,callback:(task:Readonly<OwnerWorkItemLearningTask>)=>T):T {
    input=learningSourceData(input)
    if(typeof callback!=='function')throw new AssistantDeliveryError('runtime-conflict','invalid learning source callback')
    return this.withOwnerLearningSourcesFence({...input,sources:[{kind:'work-item',itemId:input.itemId,outcomeId:input.outcomeId,
      expectedSourceDigest:input.expectedSourceDigest,expectedContentDigest:input.expectedContentDigest,canonical:input.canonical}]},sources=>{
      const source=sources[0]
      if(!source || source.kind!=='work-item' || !source.task)throw new AssistantDeliveryError('runtime-conflict','work item learning source is unavailable or changed')
      return callback(source.task)
    })
  }

  /** Host-only snapshot of the model selected for this owner's external conversation. */
  inspectOwnerModelSelection(input: {
    authorityId: string
    principalId: string
    workspace: string
    agentPreset: string
    sourceAgent?: Agent
  }): Readonly<ModelRouteRef> {
    this.validateOwnerRoute(input)
    const { binding } = this.resolveOwnerRoute(input.authorityId)
    if (input.sourceAgent !== undefined) {
      const session = input.sourceAgent.session
      if (String(session.id) !== binding.sessionId || session.header.cwd !== binding.workspace
        || session.header.agentPreset !== binding.agentPreset) {
        throw new AssistantDeliveryError('missing-binding', 'growth source session does not match the owner route')
      }
      // Request headers reflect native model-selection hooks; agent.options
      // can still contain the initial route after the user changes models.
      const request = session.snapshotEvents().findLast(event => event.type === 'request/header')
      const selected = request?.type === 'request/header' ? request.data.header.config : undefined
      if (!selected?.provider || !selected.model) {
        throw new AssistantDeliveryError('missing-binding', 'growth source session has no resolved model request')
      }
      return Object.freeze({ provider: selected.provider, model: selected.model,
        ...(selected.reasoningEffort === undefined ? {} : { reasoningEffort: selected.reasoningEffort }) })
    }
    // Native Web sessions own their model selection in DSH, not this external
    // conversation ledger. Never substitute Delivery defaults for those sessions.
    if (binding.conversation.channel === 'web') {
      throw new AssistantDeliveryError('missing-binding', 'native Web model selection requires a source session')
    }
    const selected: ModelRouteRef = this.deliveryStore.getModelSelection(binding.conversation)
      ?? { provider: this.config.agentProvider, model: this.config.agentModel }
    return Object.freeze({ provider: selected.provider, model: selected.model,
      ...(selected.reasoningEffort === undefined ? {} : { reasoningEffort: selected.reasoningEffort }) })
  }

  /**
   * Resolve one canonical work-item result against its actual owner lineage.
   * Evaluation's workspace/preset scope alone does not establish ownership.
   * Historical Sessions remain eligible after /new, but not after owner ABA.
   */
  inspectOwnerWorkItemLearningTask(input:{authorityId:string;principalId:string;workspace:string;agentPreset:string;outcomeId:string}):Readonly<OwnerWorkItemLearningTask>|undefined{
    return this.ownerWorkItemLearningTaskState(input)?.task
  }

  private ownerWorkItemLearningTaskState(input:{authorityId:string;principalId:string;workspace:string;agentPreset:string;outcomeId:string}){
    this.assertActive()
    const owner=this.validateOwnerRoute(input)
    const evaluation=this.context.get('assistantEvaluation' as never,false) as AssistantEvaluationService|undefined
    if(!evaluation || typeof evaluation.getTrustedWorkItemLearningProjection!=='function')return undefined
    const scope=evaluation.canonicalHostScope({workspace:input.workspace,preset:input.agentPreset})
    const canonical=evaluation.getTrustedTaskLearningProjection({scope,outcomeId:input.outcomeId})
    if(!canonical || canonical.projection.subjectKind!=='work-item' || canonical.projection.disposition!=='upsert' || !canonical.objective
      || canonical.objective.outcomeId!==input.outcomeId || canonical.objective.source.kind!=='user-feedback' || canonical.objective.source.id!=='assistant-delivery/typed-owner-feedback' || canonical.objective.status==='unknown')return undefined
    const revision=evaluation.inspectTrustedTaskOwnerRevision({scope,outcomeId:input.outcomeId,principalRecordId:owner.principalRecordId,principalVersion:owner.principalVersion})
    if(!revision || revision.action==='withdraw' || !revision.operationId || revision.outcomeId!==canonical.objective.outcomeId || revision.objectiveStatus!==canonical.objective.status)return undefined
    const intent=this.deliveryStore.workItemFeedback.findOutcome(revision.outcomeId,revision.operationId)
    if(!intent || intent.source.target.itemId!==canonical.projection.subjectRef || intent.source.owner.principalRecordId!==owner.principalRecordId || intent.source.owner.principalVersion!==owner.principalVersion)return undefined
    let resolved:ReturnType<AssistantDeliveryService['workItemFeedbackProof']>
    try{resolved=this.workItemFeedbackProof(intent,true)}catch{return undefined}
    if(!resolved)return undefined
    const proof=resolved.proof
    if(proof.owner.ownerRouteId!==owner.authorityId || proof.owner.principalId!==owner.principalId || !canonical.execution
      || canonical.execution.status!==proof.production.executionStatus
      || !canonical.execution.evidence.some(ref=>ref.kind==='work-item-production-proof' && ref.ref===proof.production.runId && ref.digest===proof.proofDigest)
      || !canonical.objective.evidence.some(ref=>ref.kind==='work-item-report' && ref.ref===`${proof.itemId}#${proof.reportRevision}` && ref.digest===proof.reportDigest)
      || !canonical.objective.evidence.some(ref=>ref.kind==='delivery-outbox' && ref.ref===intent.source.target.outboxId))return undefined
    const {task,report,...proofIdentity}=proof
    const brief=redactOwnerLearningReply(task.brief,4096),visibleReport=redactOwnerLearningReply(report.text,4096),feedback=redactOwnerLearningReply(intent.source.inputText,4096)
    const presentation={brief:{...brief,truncated:brief.truncated||task.briefTruncated},report:{...visibleReport,truncated:visibleReport.truncated||report.truncated},feedback:{inboxId:intent.source.inboxId,...feedback}}
    // Current route/session is an authorization check, never part of immutable historical source identity.
    const sourceDigest=workItemReplyDigest({protocol:'assistant-delivery/owner-work-item-learning-source/v1',sourceDigest:intent.sourceDigest,proofDigest:proof.proofDigest,
      projection:canonical.projection,ownerRevision:{version:revision.version,action:revision.action,operationId:revision.operationId}})
    try{
      const final=this.workItemFeedbackProof(intent,true),current=evaluation.getTrustedTaskLearningProjection({scope,outcomeId:input.outcomeId})
      const currentRevision=evaluation.inspectTrustedTaskOwnerRevision({scope,outcomeId:input.outcomeId,principalRecordId:owner.principalRecordId,principalVersion:owner.principalVersion})
      if(!final || final.proof.proofDigest!==proof.proofDigest || workItemReplyCanonical(current)!==workItemReplyCanonical(canonical)
        || workItemReplyCanonical(currentRevision)!==workItemReplyCanonical(revision) || workItemReplyCanonical(this.validateOwnerRoute(input))!==workItemReplyCanonical(owner))return undefined
      if(final.registration!==resolved.registration || final.peerIdentity!==resolved.peerIdentity
        || workItemPeerIdentity(this.context.get('assistantWorkItems' as never,false))!==final.peerIdentity
        || workItemPeerIdentity(this.context.get('assistantEvaluation' as never,false))!==workItemPeerIdentity(evaluation))return undefined
      this.workItemFeedbackFence(intent,true,final.registration)
    }catch{return undefined}
    const learningTask:Readonly<OwnerWorkItemLearningTask>=Object.freeze({protocol:'assistant-delivery/owner-work-item-learning/v1',owner,canonical,judgement:'owner-feedback',
      ownerRevision:{version:revision.version,action:revision.action,operationId:revision.operationId},proofIdentity,sourceDigest,presentation,presentationDigest:workItemReplyDigest(presentation)})
    return {task:learningTask,intent,resolved,evaluation,revision}
  }

  /** Host-only complete historical objective; old feedback and Memory identities are not reinterpreted. */
  inspectOwnerWorkItemEngineeringContext(input:OwnerWorkItemEngineeringContextLocator):Readonly<OwnerWorkItemEngineeringContext>|undefined {
    try{return this.withOwnerWorkItemEngineeringContextSource(input,undefined,({task,manifest})=>Object.freeze({task,manifest}))}catch{return undefined}
  }

  /** Every page, including the last, revalidates the entire exact source frame. */
  readOwnerWorkItemEngineeringContext(input:OwnerWorkItemEngineeringContextReadInput):Readonly<OwnerWorkItemEngineeringContextPage>|undefined {
    try{
      const read=engineeringContextData(input)
      return this.withOwnerWorkItemEngineeringContextSource(read,read,source=>pageWorkItemEngineeringContext(source,source.material,read))
    }catch{return undefined}
  }

  withOwnerWorkItemEngineeringContextFence<T>(input:OwnerWorkItemEngineeringContextExpectation,callback:(source:Readonly<OwnerWorkItemEngineeringContextSource>)=>T):T {
    if(typeof callback!=='function')throw new AssistantDeliveryError('runtime-conflict','engineering context callback is required')
    return this.withOwnerWorkItemEngineeringContextSource(input,input,({task,manifest,objective})=>callback(Object.freeze({task,manifest,objective})))
  }

  private withOwnerWorkItemEngineeringContextSource<T>(input:OwnerWorkItemEngineeringContextLocator,expectation:OwnerWorkItemEngineeringContextExpectation|undefined,
    callback:(source:Readonly<OwnerWorkItemEngineeringContextSource>&{material:Readonly<WorkItemEngineeringMaterial>})=>T):T {
    this.assertActive()
    input=engineeringContextData(input)
    const expected=expectation===undefined?undefined:engineeringContextData(expectation)
    const unavailable=():never=>{throw new AssistantDeliveryError('runtime-conflict','work item engineering context is unavailable or changed')}
    const state=this.ownerWorkItemLearningTaskState(input)
    if(!state || state.task.proofIdentity.itemId!==input.itemId)return unavailable()
    const task=learningSourceData(state.task),proof=learningSourceData(state.resolved.proof),revision=learningSourceData(state.revision)
    const evaluation=state.evaluation,evaluationIdentity=workItemPeerIdentity(evaluation)
    const peer=this.context.get('assistantWorkItems' as never,false) as unknown as {
      issueOwnerWorkItemEngineeringTarget?(feedbackCapability:unknown):unknown
      resolveOwnerWorkItemEngineeringTarget?(capability:unknown):Readonly<WorkItemEngineeringMaterial>|undefined
      withOwnerWorkItemEngineeringTargetsFence?<R>(capabilities:readonly unknown[],callback:(materials:readonly (Readonly<WorkItemEngineeringMaterial>|undefined)[])=>R):R
    }|undefined
    const peerIdentity=workItemPeerIdentity(peer)
    if(!peer?.issueOwnerWorkItemEngineeringTarget || !peer.resolveOwnerWorkItemEngineeringTarget || !peer.withOwnerWorkItemEngineeringTargetsFence
      || peerIdentity!==state.resolved.peerIdentity)return unavailable()
    // Discover the sealed root before acquiring Delivery. The final producer frame rechecks this exact opaque capability.
    const capability=peer.issueOwnerWorkItemEngineeringTarget(state.resolved.capability)
    if(capability===undefined)return unavailable()
    const material=validateWorkItemEngineeringMaterial(peer.resolveOwnerWorkItemEngineeringTarget(capability))
    if(material.itemId!==input.itemId || material.feedbackProofDigest!==proof.proofDigest)return unavailable()
    const root=material.nodes[0]!.input as EngineeringRootInput
    return this.deliveryStore.withOwnerLearningSourceFence(input,this.ownerRoutes.get(input.authorityId)!,()=>{
      const rootText=()=>{
        const owner=this.validateOwnerRoute(input)
        const source=this.deliveryStore.inspectOwnerForegroundTaskSource({...input,inboxId:root.inboxId},this.ownerRoutes.get(input.authorityId)!)
        const inbox=this.deliveryStore.getInbox(root.inboxId)
        if(!source || !inbox || inbox.envelope.kind!=='text' || !inbox.envelope.text.trim() || (inbox.envelope.attachments?.length??0)>0 || source.sourceDigest!==root.sourceDigest || source.execution.executionRef!==root.executionRef
          || source.completionSequence!==root.completionSequence || source.binding.id!==root.binding.id || source.binding.version!==root.binding.version
          || source.binding.generation!==root.binding.generation || owner.generation<root.binding.generation
          || source.owner.principalRecordId!==owner.principalRecordId || source.owner.principalVersion!==owner.principalVersion)return unavailable()
        return inbox.envelope.text
      }
      const ownerInputs=()=>{
        const text=rootText(),owner=this.validateOwnerRoute(input)
        let previous=root.binding
        for(const [index,node] of material.nodes.entries()){
          if(index===0)continue
          if(node.planProtocol!=='assistant-work-items/owner-continuation-plan/v2' || node.input.kind!=='continuation' || !node.input.replyId || !node.parent)return unavailable()
          const source=this.deliveryStore.workItemReplies.inspectHistoricalSource({id:node.input.replyId,expectedSourceDigest:node.input.sourceDigest})
          const inbox=source===undefined?undefined:this.deliveryStore.getInbox(source.id),binding=source===undefined?undefined:this.deliveryStore.getBinding(source.binding.id)
          const body=material.continuationInputs[index-1]!
          if(!source || !inbox || !binding || !source.child || source.child.itemId!==node.itemId || source.child.planDigest!==node.planDigest
            || source.executionParentItemId!==node.parent.itemId || source.inputSha256!==node.input.inputSha256 || source.inputBytes!==node.input.inputBytes
            || source.inputText!==body.text || inbox.envelope.kind!=='text' || !inbox.envelope.text.trim() || (inbox.envelope.attachments?.length??0)>0
            || source.owner.principalRecordId!==owner.principalRecordId || source.owner.principalVersion!==owner.principalVersion || source.principalId!==input.principalId
            || source.scope.workspace!==input.workspace || source.scope.preset!==input.agentPreset || source.binding.generation>owner.generation
            || source.binding.generation<previous.generation || (source.binding.generation===previous.generation && (source.binding.id!==previous.id || source.binding.version!==previous.version))
            || binding.generation!==source.binding.generation || !(binding.status==='active' && binding.version===source.binding.version || binding.status==='revoked' && binding.version===source.binding.version+1)
            || externalPrincipalId(binding.principal)!==input.principalId || binding.workspace!==input.workspace || binding.agentPreset!==input.agentPreset
            || workItemReplyCanonical(inbox.envelope.principal)!==workItemReplyCanonical(binding.principal) || workItemReplyCanonical(inbox.envelope.conversation)!==workItemReplyCanonical(binding.conversation))return unavailable()
          previous=source.binding
        }
        return text
      }
      const initial=frameWorkItemEngineeringContext(material,ownerInputs())
      const scope=evaluation.canonicalHostScope({workspace:input.workspace,preset:input.agentPreset})
      const {scopeWatermark}=evaluation.listTrustedTaskLearningProjections({scope,limit:1})
      const result=evaluation.withTrustedCanonicalScopeWriterFence({scope,scopeWatermark},()=>peer.withOwnerWorkItemEngineeringTargetsFence!([capability],materials=>{
        if(!Array.isArray(materials) || materials.length!==1)return unavailable()
        const currentMaterial=validateWorkItemEngineeringMaterial(materials[0])
        if(workItemReplyCanonical(currentMaterial)!==workItemReplyCanonical(material))return unavailable()
        // No owns, issue, resolve or other opaque producer callbacks below this point.
        const owner=this.validateOwnerRoute(input)
        if(!this.active || owner.authorityHash!==input.expectedOwner.authorityHash || owner.principalRecordId!==input.expectedOwner.principalRecordId
          || owner.principalVersion!==input.expectedOwner.principalVersion || workItemPeerIdentity(this.context.get('assistantWorkItems' as never,false))!==peerIdentity
          || workItemPeerIdentity(this.context.get('assistantEvaluation' as never,false))!==evaluationIdentity)return unavailable()
        this.workItemFeedbackFence(state.intent,true,state.resolved.registration)
        const canonical=evaluation.getTrustedWorkItemLearningProjection({scope,itemId:input.itemId})
        const currentRevision=evaluation.inspectTrustedTaskOwnerRevision({scope,outcomeId:input.outcomeId,principalRecordId:owner.principalRecordId,principalVersion:owner.principalVersion})
        if(!canonical?.objective || canonical.projection.subjectKind!=='work-item' || canonical.projection.subjectRef!==input.itemId
          || canonical.objective.outcomeId!==input.outcomeId || workItemReplyCanonical(canonical.projection)!==workItemReplyCanonical(task.canonical.projection)
          || workItemReplyCanonical(canonical.objective)!==workItemReplyCanonical(task.canonical.objective)
          || workItemReplyCanonical(canonical.execution)!==workItemReplyCanonical(task.canonical.execution)
          || workItemReplyCanonical(currentRevision)!==workItemReplyCanonical(revision))return unavailable()
        const frame=frameWorkItemEngineeringContext(currentMaterial,ownerInputs())
        if(frame.manifest.manifestDigest!==initial.manifest.manifestDigest || currentMaterial.feedbackProofDigest!==proof.proofDigest)return unavailable()
        if(expected && (task.sourceDigest!==expected.expectedSourceDigest || task.presentationDigest!==expected.expectedContentDigest
          || canonical.projection.version!==expected.canonical.version || canonical.projection.digest!==expected.canonical.digest
          || canonical.objective.status!==expected.canonical.objectiveStatus || frame.manifest.manifestDigest!==expected.expectedManifestDigest
          || frame.manifest.objective.fullTextDigest!==expected.expectedObjectiveDigest))return unavailable()
        return callback(Object.freeze({task:Object.freeze({...task,owner,canonical}),manifest:frame.manifest,objective:frame.objective,material:currentMaterial}))
      }))
      if(!result.matched)return unavailable()
      return result.value
    })
  }

  inspectOwnerForegroundLearningTask(input: {
    authorityId: string
    principalId: string
    workspace: string
    agentPreset: string
    outcomeId: string
  }): Readonly<OwnerForegroundLearningTask> | undefined {
    this.assertActive()
    const routeInput = { authorityId: input.authorityId, principalId: input.principalId,
      workspace: input.workspace, agentPreset: input.agentPreset }
    const owner = this.validateOwnerRoute(routeInput)
    const evaluation = this.context.get('assistantEvaluation' as never, false) as AssistantEvaluationService | undefined
    if (!evaluation || typeof evaluation.inspectTrustedTaskOwnerRevision !== 'function') return undefined
    const scope = evaluation.canonicalHostScope({ workspace: owner.workspace, preset: owner.agentPreset })
    const canonical = evaluation.getTrustedTaskLearningProjection({ scope, outcomeId: input.outcomeId })
    if (!canonical || canonical.projection.subjectKind !== 'foreground-turn') return undefined
    const inbox = this.deliveryStore.getInbox(canonical.projection.subjectRef)
    const binding = inbox?.bindingId === undefined ? undefined : this.deliveryStore.getBinding(inbox.bindingId)
    if (!inbox || !binding || binding.workspace !== owner.workspace || binding.agentPreset !== owner.agentPreset
      || externalPrincipalId(binding.principal) !== owner.principalId
      || JSON.stringify(inbox.envelope.principal) !== JSON.stringify(binding.principal)
      || JSON.stringify(inbox.envelope.conversation) !== JSON.stringify(binding.conversation)) return undefined
    const accepted = this.deliveryStore.inspectForegroundAcceptedExecutionForOwner({ inboxId: inbox.id,
      scope: { workspace: owner.workspace, preset: owner.agentPreset }, bindingId: binding.id,
      owner: { principalRecordId: owner.principalRecordId, principalVersion: owner.principalVersion } })
    const execution = this.deliveryStore.inspectForegroundExecutionForOwner({ inboxId: inbox.id,
      scope: { workspace: owner.workspace, preset: owner.agentPreset }, bindingId: binding.id,
      bindingVersion: binding.version, bindingGeneration: binding.generation,
      owner: { principalRecordId: owner.principalRecordId, principalVersion: owner.principalVersion } }) ?? accepted
    if (execution === null) return undefined
    // /new retires the conversation binding. Read the version from the actual
    // execution row, never the retired binding's incremented version or the
    // new Session's generation. The Store also fences the current owner route.
    const original = this.deliveryStore.inspectOwnerForegroundTaskSource({ ...routeInput,
      inboxId: inbox.id, expectedOwner: { authorityHash: owner.authorityHash,
        principalRecordId: owner.principalRecordId, principalVersion: owner.principalVersion } },
    this.ownerRoutes.get(owner.authorityId)!)
    if (original === undefined || original.binding.id !== binding.id
      || original.binding.sessionId !== binding.sessionId) return undefined
    const sourceOwner = Object.freeze({ ...owner, bindingVersion: original.binding.version,
      generation: original.binding.generation })
    if (!isSourceOwnerContinuation(owner, sourceOwner)) return undefined
    const verifierComponent = (component: Pick<NonNullable<TrustedTaskLearningProjectionReceipt['objective']>, 'source' | 'evidence' | 'evaluator'>) =>
      accepted !== null && component.source.kind === 'evaluator' && component.source.id === 'assistant-verifier'
      && component.evaluator.id === 'assistant-verifier' && component.evaluator.version === '1'
      && component.evidence.some(ref => ref.kind === 'foreground-turn' && ref.ref === inbox.id)
      && component.evidence.some(ref => ref.kind === 'execution' && ref.ref === accepted.executionRef)
      && component.evidence.some(ref => ref.kind === 'acceptance-contract'
        && ref.ref === accepted.contractId && ref.digest === accepted.contractDigest)
    if (canonical.execution !== undefined && (!verifierComponent(canonical.execution)
      || canonical.execution.status !== accepted?.status)) return undefined
    let judgement: OwnerForegroundLearningTask['judgement'] = 'unresolved'
    let ownerRevision: OwnerForegroundLearningTask['ownerRevision']
    let feedback: OwnerForegroundLearningTask['feedback']
    let feedbackOutboxId: string | undefined
    const objective = canonical.objective
    if (objective?.source.kind === 'user-feedback') {
      if (objective.source.id !== 'assistant-delivery/typed-owner-feedback') return undefined
      const revision = evaluation.inspectTrustedTaskOwnerRevision({ scope, outcomeId: input.outcomeId,
        principalRecordId: owner.principalRecordId, principalVersion: owner.principalVersion })
      if (!revision || revision.outcomeId !== objective.outcomeId || revision.objectiveStatus !== objective.status) return undefined
      const outboxRefs = objective.evidence.filter(ref => ref.kind === 'delivery-outbox')
      if (outboxRefs.length !== 1) return undefined
      const outbox = this.deliveryStore.getOutbox(outboxRefs[0]!.ref)
      if (!outbox || outbox.intent.bindingId !== binding.id
        || outbox.intent.idempotencyKey !== `inbound:${inbox.id}:reply`
        || outbox.intent.replyToEventId !== inbox.envelope.eventId
        || JSON.stringify(outbox.intent.target.principal) !== JSON.stringify(binding.principal)
        || JSON.stringify(outbox.intent.target.conversation) !== JSON.stringify(binding.conversation)
        || !['accepted', 'delivered', 'read'].includes(outbox.status)) return undefined
      judgement = 'owner-feedback'
      feedbackOutboxId = outbox.id
      ownerRevision = Object.freeze({ version: revision.version, action: revision.action })
      if (revision.operationId !== undefined) feedback = this.deliveryStore.findNaturalObjectiveFeedbackByOperation(
        outbox.id, revision.operationId,
        { principalRecordId: owner.principalRecordId, principalVersion: owner.principalVersion })
    } else if (objective !== undefined) {
      if (!verifierComponent(objective)) return undefined
      judgement = 'independent-verifier'
    }
    // Generic execution receipts establish task provenance, never goal success.
    // Without an acceptance contract, only authenticated typed owner feedback
    // may turn a completed ordinary conversation into a learning source.
    if (accepted === null && judgement !== 'owner-feedback') return undefined
    const content = feedbackOutboxId === undefined ? undefined : this.readOwnerForegroundTaskSource({
      ...routeInput, inboxId: inbox.id, expectedSourceDigest: original.sourceDigest,
      expectedOwner: { authorityHash: owner.authorityHash,
        principalRecordId: owner.principalRecordId, principalVersion: owner.principalVersion },
      maxReplyBytes: 16_384,
    })
    if (content !== undefined && content.reply.outboxId !== feedbackOutboxId) return undefined
    const reply = content?.reply === undefined ? undefined : (() => {
      // A partial prefix could cut a credential below the filter's minimum
      // token length. Publish no raw prefix when the reader hit its hard cap.
      const visible = content.reply.truncated
        ? { text: '[TRUNCATED REPLY]', truncated: true, redacted: true }
        : redactOwnerLearningReply(content.reply.text, 4096)
      return Object.freeze({ text: visible.text, truncated: content.reply.truncated || visible.truncated,
        redacted: visible.redacted, outboxId: content.reply.outboxId,
        intentDigest: content.reply.intentDigest, fullTextDigest: content.reply.fullTextDigest })
    })()
    // Fence cross-ledger reads before handing any task text to the consumer.
    if (!evaluation.isTrustedTaskLearningProjectionReceipt(canonical)
      || acceptanceCanonicalJson(owner) !== acceptanceCanonicalJson(this.validateOwnerRoute(routeInput))) return undefined
    const objectiveText = inbox.envelope.text
    return Object.freeze({ protocol: 'assistant-delivery/owner-foreground-learning/v1', owner: sourceOwner, canonical, judgement,
      ...(ownerRevision === undefined ? {} : { ownerRevision }),
      ...(feedback === undefined ? {} : { feedback }),
      source: Object.freeze({ sessionId: binding.sessionId, inboxId: inbox.id,
        objective: objectiveText.slice(0, 4096), truncated: objectiveText.length > 4096, quiescent: execution.quiescent,
        modelSelectionState: execution.modelSelectionState, ...(execution.modelSelection === undefined ? {} : { modelSelection: execution.modelSelection }),
        ...(reply === undefined ? {} : { reply }) }) })
  }

  /**
   * Enqueue against a stable Host-owned route rather than a session binding.
   * Policy is evaluated against the exact `route:<authorityId>` resource. The
   * Store re-resolves under its write transaction, so a concurrent `/new`
   * either wins completely or follows the earlier immutable Outbox receipt.
   */
  enqueueBackgroundRoute(input: {
    sourceId: string
    authorityId: string
    idempotencyKey: string
    text: string
    format?: 'markdown' | 'plain'
    /** WP19 stage 1: audited only; omission records `missing-purpose`. */
    attention?: AttentionEnvelope
  }): OutboxRecord {
    this.assertActive()
    const sourceId = canonicalBackgroundSourceId(input.sourceId)
    const idempotencyKey = canonicalRouteIdempotencyKey(input.idempotencyKey)
    if (typeof input.text !== 'string' || Buffer.byteLength(input.text, 'utf8') > this.config.maxTextBytes
      || (input.format !== undefined && input.format !== 'markdown' && input.format !== 'plain')) {
      throw new AssistantDeliveryError('runtime-conflict', 'owner route message is invalid')
    }
    const resolved = this.resolveOwnerRoute(input.authorityId)
    const authority = this.ownerRoutes.get(resolved.authorityId)!
    const prepare = () => this.prepareAttentionDelivery({ lane: 'background-route', envelope: input.attention, sourceId,
      binding: () => this.deliveryStore.getActiveBinding(authority.conversation),
      idempotencyKey, text: input.text, format: input.format ?? 'plain' })
    // Stage 3: reject before Policy writes its allow row or spends budget (see enqueueBackgroundAuthorized).
    const early = this.config.attentionEnforce === true ? prepare() : undefined
    const decision = authorizeOwnerRoute(this.policy, authority, sourceId, idempotencyKey)
    if (decision.effect !== 'allow') throw policyDenied(decision)
    const delivered = early ?? prepare()
    try {
      return this.auditAttention('background-route', sourceId, { envelope: input.attention }, this.deliveryStore.enqueueOwnerRoute({
        authority,
        sourceId,
        sourceHash: createHash('sha256').update(sourceId).digest('hex'),
        idempotencyKey,
        ...delivered,
      }))
    } catch (error) {
      if (error instanceof DeliveryStoreError && error.code === 'invalid-binding') {
        throw new AssistantDeliveryError('missing-binding', 'owner route changed during enqueue')
      }
      throw error
    }
  }

  enqueueApproval(input: {
    route: Readonly<ApprovalDispatchRouteV2>
    idempotencyKey: string
    text: string
    approval: NonNullable<import('./types.js').OutboundIntent['approval']>
  }): OutboxRecord {
    this.assertActive()
    if (input.route?.routeVersion !== 2) {
      throw new AssistantDeliveryError('missing-binding', 'approval dispatch requires an exact v2 owner route')
    }
    const binding = this.deliveryStore.getBinding(input.route.bindingId)
    if (binding === undefined || binding.status !== 'active') {
      throw new AssistantDeliveryError('missing-binding', 'delivery binding does not exist or is revoked')
    }
    if (binding.workspace !== input.route.workspace) {
      throw new AssistantDeliveryError('missing-binding', 'delivery workspace does not match the active binding')
    }
    const owner = this.deliveryStore.getPrincipal(binding.principal)
    const principal = externalPrincipalId(binding.principal)
    const proposal = this.policy.getProposal(input.approval.proposalId)
    if (owner?.status !== 'active' || owner.role !== 'owner'
      || proposal === undefined || proposal.status !== 'pending' || Date.now() >= proposal.expiresAt
      || proposal.principal !== principal
      || proposal.version !== input.approval.expectedVersion
      || proposal.expiresAt !== input.approval.expiresAt
      || proposal.summary !== input.approval.title
      || proposal.diffHash !== input.approval.diffHash
      || createHash('sha256').update(input.text).digest('hex') !== proposal.diffHash) {
      throw new AssistantDeliveryError('missing-binding', 'approval card does not match its active owner and Policy proposal')
    }
    const decision = this.policy.authorize({ subject: { kind: 'background', id: input.route.sourceId,
      workspace: input.route.workspace, principal }, action: 'approval.send',
    resource: { kind: 'message', id: binding.id }, context: { initiator: 'background' } },
    { idempotencyKey: `message-approval:${input.idempotencyKey}` })
    if (decision.effect !== 'allow') throw policyDenied(decision)
    try {
      return this.deliveryStore.enqueueApprovalRoute({ route: input.route, intent: {
        idempotencyKey: input.idempotencyKey, text: input.text, approval: input.approval,
      } })
    } catch (error) {
      if (error instanceof DeliveryStoreError
        && (error.code === 'invalid-binding' || error.code === 'invalid-intent')) {
        throw new AssistantDeliveryError('missing-binding', 'approval route changed or is invalid')
      }
      throw error
    }
  }

  private replyCommand(bindingInput: Readonly<ConversationBinding>, input: {
    idempotencyKey: string
    text: string
    format?: 'config-picker' | 'markdown' | 'model-picker' | 'permission-picker' | 'plain'
    configPicker?: ConfigPickerIntent
    modelPicker?: ModelPickerIntent
    permissionPicker?: PermissionPickerIntent
    replyToEventId: string
    interruptedInboxId?: string
  }): OutboxRecord {
    this.assertActive()
    const binding = this.deliveryStore.getBinding(bindingInput.id)
    if (binding === undefined || binding.status !== 'active' || binding.sessionId !== bindingInput.sessionId
      || !this.hasActivePrincipal(binding)) {
      throw new AssistantDeliveryError('missing-binding', 'control command binding does not exist or is no longer active')
    }
    const legacyInboundKey = `inbound:${input.replyToEventId}:reply`
    const idempotencyKey = input.idempotencyKey === legacyInboundKey
      ? this.inboundReplyIdempotencyKey(binding, input.replyToEventId)
      : input.idempotencyKey
    const decision = this.policy.authorize({
      subject: {
        kind: 'agent',
        id: binding.agentPreset,
        workspace: binding.workspace,
        principal: externalPrincipalId(binding.principal),
      },
      action: 'reply',
      resource: { kind: 'message', id: binding.id },
      context: { initiator: 'external' },
    }, { idempotencyKey: `message-reply:${idempotencyKey}` })
    if (decision.effect !== 'allow') throw policyDenied(decision)
    if (!this.hasActivePrincipal(binding)) {
      throw new AssistantDeliveryError('missing-binding', 'control command binding principal is no longer active')
    }
    const format = this.replyFormat(binding.conversation, input.format) ?? 'plain'
    const intent: OutboundIntent = {
      idempotencyKey,
      bindingId: binding.id,
      target: { conversation: binding.conversation, principal: binding.principal },
      text: input.text,
      format,
      ...(format !== 'config-picker' || input.configPicker === undefined
        ? {}
        : { configPicker: input.configPicker }),
      ...(input.modelPicker === undefined ? {} : { modelPicker: input.modelPicker }),
      ...(format !== 'permission-picker' || input.permissionPicker === undefined
        ? {}
        : { permissionPicker: input.permissionPicker }),
      replyToEventId: input.replyToEventId,
    }
    const record = input.interruptedInboxId === undefined
      ? this.deliveryStore.enqueue(intent)
      : this.deliveryStore.enqueueInterruptedInboxNotice({ inboxId: input.interruptedInboxId,
        binding, intent })
    this.kickTick()
    return record
  }

  /**
   * Answers are authored as Markdown, but the coordinator drops an intent whose format the adapter
   * does not declare (`unsupported-format`). Ask for Markdown only where the channel renders it and
   * degrade to plain text elsewhere, so a reply is never lost to a capability mismatch.
   */
  private replyFormat(
    conversation: Readonly<ConversationRef>,
    requested: 'config-picker' | 'markdown' | 'model-picker' | 'permission-picker' | 'plain' | undefined,
  ): 'config-picker' | 'markdown' | 'model-picker' | 'permission-picker' | 'plain' | undefined {
    if (requested === 'permission-picker' || requested === 'config-picker') {
      const adapter = this.registry.get(conversation.channel, conversation.account)
      return adapter?.capabilities.formats.includes(requested) === true ? requested : 'plain'
    }
    if (requested !== 'markdown') return requested
    const adapter = this.registry.get(conversation.channel, conversation.account)
    return adapter?.capabilities.formats.includes('markdown') === true ? 'markdown' : 'plain'
  }

  reply(agent: Agent | undefined, input: {
    idempotencyKey: string
    text: string
    format?: 'markdown' | 'model-picker' | 'permission-picker' | 'plain'
    modelPicker?: ModelPickerIntent
    permissionPicker?: PermissionPickerIntent
    replyToEventId?: string
  }): OutboxRecord {
    const prepared = this.prepareAgentReply(agent, input)
    const outbox = this.deliveryStore.enqueue(prepared.intent)
    if (input.replyToEventId !== undefined) this.notifyForegroundTaskCompletion()
    return outbox
  }

  /** Host-only replay boundary. The returned tombstone fences this exact Agent object permanently. */
  blockAgentRepliesForReplay(agent: Agent, config: ReplyReplayBlockConfig): ReplyReplayBlockHandle {
    this.assertActive()
    return createReplyReplayBlock(agent, config)
  }

  private async replyCompletedPreferenceTurn(
    agent: Agent,
    expectedBinding: Readonly<ConversationBinding>,
    envelope: Readonly<InboundEnvelope>,
    input: {
      text: string
      format?: 'markdown' | 'model-picker' | 'permission-picker' | 'plain'
      modelPicker?: ModelPickerIntent
      permissionPicker?: PermissionPickerIntent
    },
  ): Promise<'recorded' | 'unavailable' | 'unknown'> {
    const prepared = this.prepareAgentReply(agent, {
      idempotencyKey: `inbound:${envelope.eventId}:reply`,
      replyToEventId: envelope.eventId,
      ...input,
    })
    if (prepared.binding.id !== expectedBinding.id
      || prepared.binding.version !== expectedBinding.version
      || prepared.binding.sessionId !== expectedBinding.sessionId
      || JSON.stringify(envelope.conversation) !== JSON.stringify(prepared.binding.conversation)
      || JSON.stringify(envelope.principal) !== JSON.stringify(prepared.binding.principal)) {
      throw new AssistantDeliveryError(
        'missing-binding',
        'completed turn no longer belongs to its exact Delivery binding',
      )
    }
    let projected = false
    this.deliveryStore.enqueueReplyWithPreferenceProjection(prepared.intent, reply => {
      const events = this.completedPreferenceEvents(prepared.binding, envelope, reply)
      projected = events !== undefined
      return events
    })
    if (projected) await this.drainPreferenceProjections()
    this.notifyForegroundTaskCompletion()
    return projected ? 'recorded' : 'unavailable'
  }

  private prepareAgentReply(agent: Agent | undefined, input: {
    idempotencyKey: string
    text: string
    format?: 'markdown' | 'model-picker' | 'permission-picker' | 'plain'
    modelPicker?: ModelPickerIntent
    permissionPicker?: PermissionPickerIntent
    replyToEventId?: string
  }): Readonly<{ binding: ConversationBinding; intent: OutboundIntent }> {
    assertReplyReplayAllowed(agent, input)
    this.assertActive()
    const binding = agent === undefined ? undefined : this.deliveryStore.getBindingBySession(String(agent.session.id))
    if (agent === undefined || binding === undefined || binding.status !== 'active'
      || agent.session.header.cwd !== binding.workspace
      || agent.session.header.agentPreset !== binding.agentPreset
      || !this.hasActivePrincipal(binding)) {
      throw new AssistantDeliveryError('missing-binding', 'Agent session is not bound to an active delivery route')
    }
    let idempotencyKey = input.idempotencyKey
    if (input.replyToEventId !== undefined
      && input.idempotencyKey === `inbound:${input.replyToEventId}:reply`) {
      idempotencyKey = this.inboundReplyIdempotencyKey(binding, input.replyToEventId)
    }
    const decision = this.policy.authorizeAgent(agent, 'reply', { kind: 'message', id: binding.id },
      { idempotencyKey: `message-reply:${idempotencyKey}` })
    if (decision.effect !== 'allow') throw policyDenied(decision)
    if (!this.hasActivePrincipal(binding)) {
      throw new AssistantDeliveryError('missing-binding', 'Agent delivery principal is no longer active')
    }
    const format = this.replyFormat(binding.conversation, input.format) ?? 'plain'
    const intent: OutboundIntent = { idempotencyKey, bindingId: binding.id,
      target: { conversation: binding.conversation, principal: binding.principal }, text: input.text,
      format,
      ...(input.modelPicker === undefined ? {} : { modelPicker: input.modelPicker }),
      ...(format !== 'permission-picker' || input.permissionPicker === undefined
        ? {}
        : { permissionPicker: input.permissionPicker }),
      ...(input.replyToEventId === undefined ? {} : { replyToEventId: input.replyToEventId }) }
    return Object.freeze({ binding, intent: Object.freeze(intent) })
  }

  history(agent: Agent | undefined, input: { limit?: number }): {
    binding: ConversationBinding
    inbox: InboxRecord[]
    outbox: OutboxRecord[]
  } {
    this.assertActive()
    const binding = agent === undefined ? undefined : this.deliveryStore.getBindingBySession(String(agent.session.id))
    if (agent === undefined || binding === undefined || binding.status !== 'active'
      || agent.session.header.cwd !== binding.workspace
      || agent.session.header.agentPreset !== binding.agentPreset) {
      throw new AssistantDeliveryError('missing-binding', 'Agent session has no active matching delivery binding')
    }
    const decision = this.policy.authorizeAgent(agent, 'history', { kind: 'message', id: binding.id })
    if (decision.effect !== 'allow') throw policyDenied(decision)
    const query = input.limit === undefined ? { bindingId: binding.id } : { bindingId: binding.id, limit: input.limit }
    return { binding, inbox: this.deliveryStore.listInbox(query), outbox: this.deliveryStore.listOutbox(query) }
  }

  bindAgentApprovalRoute(agent: Agent | undefined, input: { bindingId: string }): () => void {
    this.assertActive()
    const binding = this.deliveryStore.getBinding(input.bindingId)
    const owner = binding === undefined ? undefined : this.deliveryStore.getPrincipal(binding.principal)
    if (agent === undefined || binding?.status !== 'active' || owner?.status !== 'active' || owner.role !== 'owner'
      || agent.session.header.cwd !== binding.workspace
      || agent.session.header.agentPreset !== binding.agentPreset) {
      throw new AssistantDeliveryError('missing-binding', 'Agent identity does not match an active owner approval route')
    }
    const direct = this.deliveryStore.getBindingBySession(String(agent.session.id))
    if (direct !== undefined && direct.id !== binding.id) {
      throw new AssistantDeliveryError('missing-binding', 'Agent session is already bound to another approval route')
    }
    const token = Symbol('assistant-delivery.approval-binding')
    this.agentApprovalBindings.set(agent, { bindingId: binding.id, token })
    let active = true
    return () => {
      if (!active) return
      active = false
      if (this.agentApprovalBindings.get(agent)?.token === token) this.agentApprovalBindings.delete(agent)
    }
  }

  prepareAgentApproval(agent: Agent | undefined, input: { sourceId: string }): ApprovalDispatchRouteV2 {
    this.assertActive()
    const sourceId = input.sourceId.trim()
    const direct = agent === undefined ? undefined : this.deliveryStore.getBindingBySession(String(agent.session.id))
    const delegatedId = agent === undefined ? undefined : this.agentApprovalBindings.get(agent)?.bindingId
    const delegated = delegatedId === undefined ? undefined : this.deliveryStore.getBinding(delegatedId)
    if (direct !== undefined && delegated !== undefined && direct.id !== delegated.id) {
      throw new AssistantDeliveryError('missing-binding', 'Agent approval routes conflict')
    }
    const binding = direct ?? delegated
    const owner = binding === undefined ? undefined : this.deliveryStore.getPrincipal(binding.principal)
    if (!/^[A-Za-z0-9][A-Za-z0-9._:-]{0,255}$/u.test(sourceId)
      || binding?.status !== 'active' || owner?.status !== 'active' || owner.role !== 'owner'
      || agent?.session.header.cwd !== binding.workspace
      || agent.session.header.agentPreset !== binding.agentPreset) {
      throw new AssistantDeliveryError('missing-binding', 'Agent session has no authenticated active owner approval route')
    }
    return Object.freeze({
      routeVersion: 2 as const,
      sourceId,
      bindingId: binding.id,
      bindingVersion: binding.version,
      bindingGeneration: binding.generation,
      workspace: binding.workspace,
      principal: externalPrincipalId(binding.principal),
      principalRecordId: owner.id,
      principalVersion: owner.version,
    })
  }

  /** Read only the current direct owner binding's exact Policy routes. */
  readOwnerApprovalStatus(agent: Agent | undefined): OwnerApprovalStatusRead | undefined {
    this.assertActive()
    const binding = agent === undefined ? undefined : this.deliveryStore.getBindingBySession(String(agent.session.id))
    const owner = binding === undefined ? undefined : this.deliveryStore.getPrincipal(binding.principal)
    if (agent === undefined || binding?.status !== 'active' || owner?.status !== 'active' || owner.role !== 'owner'
      || agent.session.header.cwd !== binding.workspace
      || agent.session.header.agentPreset !== binding.agentPreset) {
      return undefined
    }
    const decision = this.policy.evaluateAgent(agent, 'history', { kind: 'message', id: binding.id })
    if (decision.effect !== 'allow') return undefined
    const memoryRoute = this.prepareAgentApproval(agent, { sourceId: 'dsh-ray-personal-memory' })
    const wikiRoute = this.prepareAgentApproval(agent, { sourceId: 'dsh-ray-personal-wiki' })
    return {
      memory: this.policy.listProposalStatesForRoute(memoryRoute, 5),
      wiki: this.policy.listProposalStatesForRoute(wikiRoute, 5),
    }
  }

  /**
   * Bind an active owner approval route onto an unbound Desktop/Web agent session.
   * Preserves existing direct bindings (including linked/revoked principals) and
   * never overwrites an explicit worker approval delegation.
   */
  bindDesktopOwnerApprovalRoute(agent: Agent | undefined): (() => void) | undefined {
    if (!this.active || agent === undefined) return undefined
    const sessionId = String(agent.session.id)
    if (this.deliveryStore.getBindingBySession(sessionId) !== undefined) return undefined
    if (this.agentApprovalBindings.has(agent)) return undefined
    const candidates = this.deliveryStore.listActiveBindings().filter(binding =>
      this.ownerLineageForBinding(binding) !== undefined
      && binding.workspace === agent.session.header.cwd
      && (agent.session.header.agentPreset === undefined || binding.agentPreset === agent.session.header.agentPreset))
    if (candidates.length === 0) return undefined
    const inboundAt = this.deliveryStore.latestInboundAtByBinding(candidates.map(binding => binding.id))
    const sorted = [...candidates].sort((left, right) => {
      const leftRegistered = this.registry.get(left.conversation.channel, left.conversation.account) !== undefined ? 1 : 0
      const rightRegistered = this.registry.get(right.conversation.channel, right.conversation.account) !== undefined ? 1 : 0
      if (leftRegistered !== rightRegistered) return rightRegistered - leftRegistered
      const leftWeb = left.conversation.channel === 'web' ? 1 : 0
      const rightWeb = right.conversation.channel === 'web' ? 1 : 0
      if (leftWeb !== rightWeb) return rightWeb - leftWeb
      const inboundDiff = (inboundAt.get(right.id) ?? 0) - (inboundAt.get(left.id) ?? 0)
      if (inboundDiff !== 0) return inboundDiff
      return right.createdAt - left.createdAt || right.id.localeCompare(left.id)
    })
    return this.bindAgentApprovalRoute(agent, { bindingId: sorted[0]!.id })
  }

  /** Read-only Host lookup of persisted approval intent metadata for Desktop settlement. */
  inspectPendingApprovalIntent(proposalId: string): {
    readonly operationId: string
    readonly bindingId: string
    readonly callbackChatId: string
    readonly principal: ExternalPrincipalKey
    readonly text: string
    readonly approval: NonNullable<OutboundIntent['approval']>
  } | undefined {
    this.assertActive()
    const record = this.deliveryStore.findApprovalOutboxByProposal(proposalId)
    const approval = record?.intent.approval
    if (record === undefined || record.intent.format !== 'approval' || approval === undefined) {
      return undefined
    }
    return Object.freeze({
      operationId: approval.operationId,
      bindingId: record.intent.bindingId,
      callbackChatId: record.intent.target.conversation.chat,
      principal: record.intent.target.principal,
      text: record.intent.text,
      approval,
    })
  }

  private listApprovalCapableOwnerDmBindings(): readonly ConversationBinding[] {
    if (!this.active) return []
    return this.deliveryStore.listActiveBindings().filter(binding => {
      if (binding.conversation.kind !== 'dm') return false
      const principal = this.deliveryStore.getPrincipal(binding.principal)
      if (principal?.status !== 'active' || principal.role !== 'owner') return false
      const adapter = this.registry.get(binding.conversation.channel, binding.conversation.account)
      return adapter?.capabilities.toolApprovals === true
    })
  }

  private hasActiveApprovalChannel(): boolean {
    return this.listApprovalCapableOwnerDmBindings().length > 0
  }

  private resolveOwnerApprovalPrincipalId(): string | undefined {
    if (!this.active) return undefined
    const approvalDm = this.listApprovalCapableOwnerDmBindings()[0]
    if (approvalDm !== undefined) return externalPrincipalId(approvalDm.principal)
    const owner = this.deliveryStore.activeOwnerPrincipal()
    return owner?.status === 'active' ? externalPrincipalId(owner.principal) : undefined
  }

  private isOwnerDirectReplyExecution(execution: Readonly<ToolExecution>): boolean {
    if (!this.active) return false
    const cleanId = String(execution.agent?.session?.id ?? '').trim()
    if (cleanId === '') return false
    if (this.workerTickets?.ownsWorkerSession(cleanId) === true) return false
    const explicitTargetKeys = [
      'chatId', 'chat_id', 'receiveId', 'receive_id', 'openId', 'open_id',
      'recipient', 'to', 'target', 'email', 'userId', 'user_id',
      'bindingId', 'binding_id', 'channel',
    ] as const
    const explicitTargets: string[] = []
    const params = typeof execution.arguments === 'object' && execution.arguments !== null
      ? (execution.arguments as Record<string, unknown>)
      : undefined
    if (params !== undefined) {
      for (const key of explicitTargetKeys) {
        const val = params[key]
        if (typeof val === 'string' && val.trim() !== '') {
          explicitTargets.push(val.trim())
        }
      }
    }
    const binding = this.deliveryStore.getBindingBySession(cleanId)
    if (binding !== undefined) {
      if (binding.status !== 'active' || binding.conversation.kind !== 'dm') return false
      const principal = this.deliveryStore.getPrincipal(binding.principal)
      if (principal?.status !== 'active' || principal.role !== 'owner') return false
      if (explicitTargets.length === 0) return true
      const allowedTargets = new Set<string>([
        binding.id,
        binding.conversation.chat,
        binding.principal.user,
      ])
      return explicitTargets.every(t => allowedTargets.has(t))
    }
    if (!this.ownsSession(cleanId)) return false
    return explicitTargets.length === 0
  }

  private handleToolProposalChanged(event: ProposalChangeEvent): void {
    if (!this.active) return
    if (event.action !== undefined && event.action !== 'tool.execute') return
    const proposal = this.policy.getProposal(event.proposalId)
    if (proposal === undefined || proposal.action !== 'tool.execute') return
    const operationId = `tool-proposal:${proposal.proposalId}`
    const outboxIdempotencyKey = `${operationId}:v1`
    if (event.kind === 'created') {
      const pending = this.policy.listPendingProposals?.(100)
        ?.find(p => p.proposalId === proposal.proposalId)
      const diffText = pending?.diffText ?? proposal.summary
      const dmBindings = this.listApprovalCapableOwnerDmBindings()
      const targetBinding = dmBindings.find(b => externalPrincipalId(b.principal) === proposal.principal)
        ?? dmBindings[0]
      if (targetBinding === undefined) return
      try {
        const route = this.deliveryStore.resolveApprovalRouteByBinding({
          sourceId: 'assistant-policy',
          bindingId: targetBinding.id,
          scope: { workspace: targetBinding.workspace, preset: targetBinding.agentPreset },
          principalId: proposal.principal,
        })
        if (route === undefined) return
        this.enqueueApproval({
          route,
          idempotencyKey: outboxIdempotencyKey,
          text: diffText,
          approval: {
            operationId,
            proposalId: proposal.proposalId,
            expectedVersion: proposal.version,
            expiresAt: proposal.expiresAt,
            title: proposal.summary,
            diffHash: proposal.diffHash,
          },
        })
      } catch (error) {
        // Card dispatch is best-effort alongside other approval surfaces (Desktop/Web),
        // but log failures so policy/route misconfigurations remain observable.
        const detail = error instanceof Error ? error.message : String(error)
        try {
          this.ctx.logger.warn(`assistant-delivery: failed to dispatch Lark approval card for proposal ${proposal.proposalId}: ${detail}`)
        } catch {
          // Ignore logger errors during teardown.
        }
      }
      return
    }
    if (event.kind === 'decided' || event.kind === 'expired') {
      const decision = proposal.status === 'approved' || proposal.status === 'rejected' || proposal.status === 'expired'
        ? proposal.status
        : 'expired'
      try {
        if (this.deliveryStore.getOutboxByIdempotencyKey(outboxIdempotencyKey) !== undefined
          || this.deliveryStore.getDeliveryPresentation(operationId) !== undefined) {
          this.deliveryStore.publishDeliveryPresentation({
            presentationKey: operationId,
            originalOutboxIdempotencyKey: outboxIdempotencyKey,
            revision: Math.max(1, proposal.version),
            presentation: {
              kind: 'approval-result',
              decision,
              proposalId: proposal.proposalId,
            },
          })
          void this.drainDeliveryPresentations()
        }
      } catch {
        // Proposal may have originated from Web/Desktop without a Lark Outbox card.
      }
      if (event.kind === 'decided' && proposal.status === 'approved' && event.sessionId) {
        this.wakeSessionForApprovedTool(proposal, event.sessionId)
      }
    }
  }

  private wakeSessionForApprovedTool(
    proposal: Readonly<ApprovalProposalSnapshot>,
    targetSessionId: string,
  ): void {
    const sessionId = targetSessionId.trim()
    if (!sessionId || !this.active) return
    const agents = this.ctx.get('agents')
    const agent = agents?.get(SessionId(sessionId))
    if (agent !== undefined) {
      try {
        const text = [
          `主人已批准高风险工具执行授权（proposalId: ${proposal.proposalId}`,
          `；摘要：${proposal.summary}`,
          '）。该一次性精确授权仅在当前参数完全一致时有效，现在可继续重试原操作。',
        ].join('')
        agent.followup(createUserMessage({
          content: [{ type: 'text', text }],
          source: { kind: 'assistant-policy' },
        }))
        return
      } catch {
        // Fall through to lease-backed wakeup when handle cannot accept followup.
      }
    }
    const binding = this.deliveryStore.getBindingBySession(sessionId)
    if (binding === undefined || binding.status !== 'active') return
    const wakeFn = this.runtime?.wakeSessionForApprovedTool
    if (typeof wakeFn !== 'function') return
    const flight = wakeFn.call(
      this.runtime,
      binding,
      { proposalId: proposal.proposalId, summary: proposal.summary },
      this.handbackWakeController.signal,
    ).catch(() => {
      // Best-effort session wakeup.
    }).finally(() => {
      this.handbackWakeFlights.delete(flight)
    })
    this.handbackWakeFlights.add(flight)
  }

  private restartCapabilityDigest(): string {
    return restartDigest({ protocol: 'assistant-delivery/restart/v1', version, code: this.restartCodeDigest,
      config: this.config.restart, maxOutputTokens: this.config.agentMaxOutputTokens })
  }

  private restartAuthorized(record: Pick<RestartRecord, 'inboxId'> & Partial<Pick<RestartRecord, 'id'>>): boolean {
    try {
      if (!this.active || this.restartStore === undefined || this.restartController.signal.aborted) return false
      const current = record.id === undefined ? this.restartStore.getRequestForTask(record.inboxId) : this.restartStore.getRequest(record.id)
      const task = this.restartStore.getTask(record.inboxId)
      if ((record.id !== undefined && current === undefined) || task === undefined
        || (current !== undefined && ['cancelled', 'failed', 'completed'].includes(current.status))
        || Date.now() >= task.deadline || task.capabilityDigest !== this.restartCapabilityDigest()) return false
      const route = this.resolveOwnerRoute(this.config.restart.ownerRouteId)
      const binding = route.binding
      const owner = this.ownerLineageForBinding(binding)
      const inbox = this.deliveryStore.getInbox(record.inboxId)
      if (owner?.principalRecordId !== task.owner.principalRecordId || owner.principalVersion !== task.owner.principalVersion
        || binding.id !== task.binding.id || binding.version !== task.binding.version || binding.generation !== task.binding.generation
        || binding.sessionId !== task.binding.sessionId || binding.workspace !== task.binding.workspace
        || binding.agentPreset !== task.binding.preset || binding.policyRef !== task.binding.policyRef
        || route.snapshot.authorityHash !== task.binding.authorityHash
        || inbox?.bindingId !== binding.id || inbox.eventId !== task.eventId
        || !['claimed', 'processed'].includes(inbox.status) || !this.isInboundAuthorized(binding, inbox.envelope)
        || this.deliveryStore.hasRestartCancellationAfter(inbox.id, binding)
        || this.deliveryStore.getOutboxByIdempotencyKey(`inbound:${inbox.id}:reply`) !== undefined
        || this.deliveryStore.getOutboxByIdempotencyKey(`inbound:${inbox.eventId}:reply`) !== undefined) return false
      const decision = this.policy.evaluate({ subject: { kind: 'agent', id: binding.agentPreset,
        workspace: binding.workspace, principal: externalPrincipalId(binding.principal) },
        action: 'maintenance.restart', resource: { kind: 'message', id: `maintenance:${this.config.restart.ownerRouteId}` }, context: { initiator: 'external' } })
      return decision.effect === 'allow'
    } catch { return false }
  }

  /** Host-only maintenance gate shared by the native background scheduler. */
  isMaintenanceDraining(): boolean { return this.active && this.deliveryStore.getRestartFence() !== undefined }

  private restartDispatchPermitted(agent: Agent | undefined): boolean {
    if (!this.active) return false
    const fence = this.deliveryStore.getRestartFence()
    if (fence === undefined) return true
    const request = this.restartStore?.getRequest(fence.requestId)
    const task = request === undefined ? undefined : this.restartStore?.getTask(request.inboxId)
    return request?.status === 'resuming' && task !== undefined && agent?.session.id === task.binding.sessionId
      && this.restartAuthorized(request)
  }

  /** Run only from native maintenance after the continuation notice is durably flushed. */
  private releaseRestartFenceOnAdmission(record: RestartRecord, sessionId: string): void {
    const current = this.restartStore?.getRequest(record.id)
    const task = this.restartStore?.getTask(record.inboxId)
    const fence = this.deliveryStore.getRestartFence()
    if (current?.status !== 'resuming' || current.continuationHolderId !== this.ownerId
      || current.restartInvocationId !== this.restartInvocationId
      || current.sourceInvocationId === this.restartInvocationId
      || current.inboxId !== record.inboxId || task?.binding.sessionId !== sessionId
      || fence?.requestId !== record.id || fence.sourceInvocationId !== record.sourceInvocationId
      || !this.restartAuthorized(current)) {
      throw new AssistantDeliveryError('runtime-conflict', 'restart admission no longer owns the maintenance fence')
    }
    this.deliveryStore.clearRestartFence(record.id)
    if (this.deliveryStore.getRestartFence()?.requestId === record.id) {
      throw new AssistantDeliveryError('runtime-conflict', 'restart maintenance fence could not be released')
    }
  }

  private otherRestartWorkQuiescent(agent: Agent): boolean {
    if (this.context.get('agents')?.list().some(other => other !== agent)) return false
    const automations = this.context.get('assistantAutomations') as { isRestartQuiescent?: () => boolean } | undefined
    return automations === undefined || automations.isRestartQuiescent?.() === true
  }

  canRequestRestart(agent: Agent | undefined): boolean {
    return this.active && agent !== undefined && this.otherRestartWorkQuiescent(agent)
      && this.runtime?.canRequestRestart?.(agent) === true
  }

  requestRestart(agent: Agent | undefined, reason: string): { id: string; status: string } {
    this.assertActive()
    if (agent === undefined || this.restartStore === undefined || this.runtime?.requestRestart === undefined) {
      throw new AssistantDeliveryError('runtime-unavailable', 'planned restart is not configured for this owner')
    }
    if (!this.otherRestartWorkQuiescent(agent)) throw new AssistantDeliveryError('runtime-conflict', 'other Host work has not drained')
    const result = this.runtime.requestRestart(agent, reason)
    try { this.deliveryStore.setRestartFence(result.id, this.restartInvocationId) }
    catch (error) { this.restartStore.fail(result.id, 'restart-drain-fence-unavailable'); throw error }
    return result
  }

  get supportsPlannedRestart(): boolean { return this.restartStore !== undefined }

  private isInternalNonOwnerSessionId(sessionId: string): boolean {
    const clean = sessionId.trim().toLowerCase()
    return clean === ''
      || clean.startsWith('memory-extract-')
      || clean.startsWith('memory-review-')
      || clean.startsWith('ray_worker_')
  }

  ownsSession(sessionId: string): boolean {
    const clean = sessionId.trim()
    if (!this.active || this.isInternalNonOwnerSessionId(clean)) return false
    if (this.workerTickets?.ownsWorkerSession(clean) === true) return false
    if (this.deliveryStore.isActiveOwnerSession(clean)) return true
    const binding = this.deliveryStore.getBindingBySession(clean)
    if (binding?.status !== 'active' || binding.sessionId !== clean) return false
    const active = this.deliveryStore.getActiveBinding(binding.conversation)
    const principal = this.deliveryStore.getPrincipal(binding.principal)
    return active?.id === binding.id
      && principal?.status === 'active'
      && principal.role === 'owner'
      && JSON.stringify(principal.principal) === JSON.stringify(binding.principal)
  }

  resolveActiveOwnerDmTarget(input: Readonly<{ channel: string; account: string; tenant: string; callerSessionId?: string }>): ActiveOwnerDmTarget | undefined {
    if (!this.active) return undefined
    const caller = input.callerSessionId?.trim()
    if (input.callerSessionId !== undefined && (!caller || (!this.ownsSession(caller) && this.workerTickets?.ownsOwnerWorkerSession(caller) !== true))) return undefined
    const candidates = this.deliveryStore.listActiveBindings().filter(b => {
      if (b.status !== 'active' || b.conversation.kind !== 'dm') return false
      if (b.conversation.channel !== input.channel || b.conversation.account !== input.account || b.conversation.tenant !== input.tenant) return false
      if (b.principal.channel !== input.channel || b.principal.account !== input.account || b.principal.tenant !== input.tenant) return false
      if (this.deliveryStore.getActiveBinding(b.conversation)?.id !== b.id || !this.ownsSession(b.sessionId)) return false
      const principal = this.deliveryStore.getPrincipal(b.principal)
      return principal?.status === 'active' && principal.role === 'owner' && JSON.stringify(principal.principal) === JSON.stringify(b.principal)
    })
    const match = (caller ? candidates.find(b => b.sessionId === caller) : undefined)
      ?? candidates.sort((a, b) => b.updatedAt - a.updatedAt)[0]
    return match === undefined ? undefined : Object.freeze({
      bindingId: match.id, bindingVersion: match.version, sessionId: match.sessionId,
      chatId: match.conversation.chat, ownerUser: match.principal.user,
    })
  }

  isVerifiedOwnerDmOperator(input: Readonly<{ channel: string; account: string; tenant: string; chatId: string; userId: string }>): boolean {
    if (!this.active || !input.channel || !input.account || !input.tenant || !input.chatId || !input.userId) return false
    let binding: ConversationBinding | undefined
    try {
      binding = this.deliveryStore.getActiveBinding({ channel: input.channel, account: input.account, tenant: input.tenant, kind: 'dm', chat: input.chatId })
    } catch { return false }
    if (binding?.status !== 'active' || binding.conversation.kind !== 'dm' || binding.conversation.chat !== input.chatId) return false
    if (binding.principal.channel !== input.channel || binding.principal.account !== input.account
      || binding.principal.tenant !== input.tenant || binding.principal.user !== input.userId) return false
    const principal = this.deliveryStore.getPrincipal(binding.principal)
    return principal?.status === 'active' && principal.role === 'owner'
      && JSON.stringify(principal.principal) === JSON.stringify(binding.principal) && this.ownsSession(binding.sessionId)
  }

  /**
   * Whether the local Desktop `ownerConsole` service is mounted (without an
   * `assistant-web-owner` NativeWebOwner controller) and owns this exact active
   * canonical owner session. Keeps headless / non-Desktop / non-owner lease
   * fencing intact while allowing Desktop's native SessionController to share
   * the canonical owner session with Delivery.
   */
  private isDesktopOwnerConsoleSession(sessionId: string): boolean {
    const clean = sessionId.trim()
    if (!this.active || this.nativeWebBound || clean === '') return false
    if (!this.ownsSession(clean)) return false
    const canonical = this.deliveryStore.getCanonicalOwnerSessionBySessionId(clean)
    if (canonical === undefined) return false
    const ownerConsole = this.context.get('ownerConsole' as never) as Readonly<{
      ownsAssistantSession?: (id: string) => boolean
    }> | undefined
    if (typeof ownerConsole?.ownsAssistantSession !== 'function') return false
    try {
      return ownerConsole.ownsAssistantSession(clean) === true
    } catch {
      return false
    }
  }

  hasNonOwnerOrRevokedBinding(sessionId: string): boolean {
    const clean = sessionId.trim()
    if (clean === '' || !this.active) return false
    return this.deliveryStore.listBindingsBySession(clean).length > 0 && !this.ownsSession(clean)
  }

  /**
   * Whether `sessionId` is a retired historical backing session belonging to the
   * current active canonical owner lineage (e.g. rotated prior generations in
   * `owner_canonical_sessions.converged_from_sessions_json`). Strictly rejects
   * non-owner sessions and sessions from revoked owner principals (owner ABA).
   */
  isHistoricalCanonicalOwnerSession(sessionId: string): boolean {
    const clean = sessionId.trim()
    if (clean === '' || !this.active || this.isInternalNonOwnerSessionId(clean)) return false
    if (this.workerTickets?.ownsWorkerSession(clean) === true) return false
    const owner = this.deliveryStore.activeOwnerPrincipal()
    if (owner === undefined || owner.status !== 'active') return false
    const canonicalRows = this.deliveryStore.listCanonicalOwnerSessions()
    const inCanonicalHistory = canonicalRows.some(
      row => row.rootOwnerId === owner.id && row.convergedFromSessions.includes(clean),
    )
    if (!inCanonicalHistory) return false
    const bindings = this.deliveryStore.listBindingsBySession(clean)
    for (const binding of bindings) {
      const principal = this.deliveryStore.getPrincipal(binding.principal)
      if (principal === undefined || principal.status !== 'active') return false
      if (this.deliveryStore.resolveCanonicalOwnerRoot(principal) !== owner.id) return false
    }
    return true
  }

  canonicalOwnerSession(scope?: { workspace?: string; agentPreset?: string }): CanonicalOwnerSession | undefined {
    if (!this.active) return undefined
    const requestedWorkspace = scope?.workspace ?? this.config.defaultWorkspace
    const requestedPreset = scope?.agentPreset ?? this.config.defaultAgentPreset
    const findForScope = (workspace: string, agentPreset: string): CanonicalOwnerSession | undefined => {
      const owner = this.deliveryStore.activeOwnerPrincipal()
      if (owner !== undefined) {
        const exact = this.deliveryStore.getCanonicalOwnerSession({ rootOwnerId: owner.id, workspace, agentPreset })
        if (exact !== undefined) return exact
      }
      return this.deliveryStore.listCanonicalOwnerSessions().find(row => {
        if (row.workspace !== workspace || row.agentPreset !== agentPreset) return false
        return this.deliveryStore.getPrincipalByRecordId(row.rootOwnerId)?.status === 'active'
          || this.ownsSession(row.canonicalSessionId)
      })
    }
    return findForScope(requestedWorkspace, requestedPreset)
      ?? (requestedWorkspace !== this.config.defaultWorkspace || requestedPreset !== this.config.defaultAgentPreset
        ? findForScope(this.config.defaultWorkspace, this.config.defaultAgentPreset)
        : undefined)
  }

  async convergeOwnerSessions(input?: {
    workspace?: string
    agentPreset?: string
    extraSessionIds?: readonly string[]
    skipActiveCanonicalImport?: boolean
  }): Promise<CanonicalOwnerSession | undefined> {
    const signal = this.convergeController.signal
    if (!this.active || !this.acceptingAdmissions || signal.aborted) return undefined
    let workspace = input?.workspace ?? this.config.defaultWorkspace
    let agentPreset = input?.agentPreset ?? this.config.defaultAgentPreset
    if (workspace !== this.config.defaultWorkspace || agentPreset !== this.config.defaultAgentPreset) {
      const owner = this.deliveryStore.activeOwnerPrincipal()
      const hasBindingsInRequested = owner !== undefined && this.deliveryStore.listActiveBindings().some(b =>
        b.workspace === workspace
        && b.agentPreset === agentPreset
        && this.deliveryStore.resolveCanonicalOwnerRoot(this.deliveryStore.getPrincipal(b.principal)) === owner.id)
      const hasCanonicalInRequested = owner !== undefined
        && this.deliveryStore.getCanonicalOwnerSession({ rootOwnerId: owner.id, workspace, agentPreset }) !== undefined
      if (!hasBindingsInRequested && !hasCanonicalInRequested) {
        workspace = this.config.defaultWorkspace
        agentPreset = this.config.defaultAgentPreset
      }
    }
    const flightKey = `${workspace}::${agentPreset}`
    const prev = this.convergeFlights.get(flightKey)
    const run = (prev ?? Promise.resolve()).then(() =>
      this.runConvergeOwnerSessions(
        workspace,
        agentPreset,
        input?.extraSessionIds ?? [],
        { skipActiveCanonicalImport: input?.skipActiveCanonicalImport === true },
      ),
    )
    const tracked = run.finally(() => {
      if (this.convergeFlights.get(flightKey) === tracked) this.convergeFlights.delete(flightKey)
    })
    this.convergeFlights.set(flightKey, tracked)
    return tracked
  }

  private async runConvergeOwnerSessions(
    workspace: string,
    agentPreset: string,
    extraSessionIds: readonly string[],
    options?: { readonly skipActiveCanonicalImport?: boolean },
  ): Promise<CanonicalOwnerSession | undefined> {
    const signal = this.convergeController.signal
    if (!this.active || !this.acceptingAdmissions || signal.aborted) return undefined
    const owner = this.deliveryStore.activeOwnerPrincipal()
    if (owner === undefined) return undefined

    const activeOwnerBindings = this.deliveryStore.listActiveBindings().filter(binding => {
      if (binding.workspace !== workspace || binding.agentPreset !== agentPreset) return false
      if (this.isInternalNonOwnerSessionId(binding.sessionId)) return false
      if (this.workerTickets?.ownsWorkerSession(binding.sessionId) === true) return false
      const principal = this.deliveryStore.getPrincipal(binding.principal)
      return this.deliveryStore.resolveCanonicalOwnerRoot(principal) === owner.id
    })

    let canonical = this.deliveryStore.getCanonicalOwnerSession({ rootOwnerId: owner.id, workspace, agentPreset })
    if (canonical === undefined) {
      if (activeOwnerBindings.length === 0) return undefined
      const sorted = [...activeOwnerBindings].sort((a, b) => {
        const aPrincipal = this.deliveryStore.getPrincipal(a.principal)
        const bPrincipal = this.deliveryStore.getPrincipal(b.principal)
        const aRank = aPrincipal?.role === 'owner' && a.conversation.channel !== 'web' ? 0
          : aPrincipal?.role === 'owner' ? 1 : 2
        const bRank = bPrincipal?.role === 'owner' && b.conversation.channel !== 'web' ? 0
          : bPrincipal?.role === 'owner' ? 1 : 2
        if (aRank !== bRank) return aRank - bRank
        if (a.createdAt !== b.createdAt) return a.createdAt - b.createdAt
        return a.id.localeCompare(b.id)
      })
      const primary = sorted[0]!
      canonical = this.deliveryStore.ensureCanonicalOwnerSession({
        rootOwnerId: owner.id,
        workspace,
        agentPreset,
        canonicalSessionId: primary.sessionId,
        primaryBindingId: primary.id,
      })
    }

    const canonicalSid = canonical.canonicalSessionId
    this.pinCanonicalFrontConsciousness(canonicalSid)

    const sourceChannels = new Map<string, string>()
    const convergedBindings: string[] = []
    for (const binding of activeOwnerBindings) {
      if (binding.sessionId === canonicalSid) {
        if (!sourceChannels.has(canonicalSid)) sourceChannels.set(canonicalSid, binding.conversation.channel)
        continue
      }
      const oldSid = binding.sessionId
      this.deliveryStore.convergeBindingSessionId(binding.id, canonicalSid)
      if (!sourceChannels.has(oldSid)) sourceChannels.set(oldSid, binding.conversation.channel)
      convergedBindings.push(oldSid)
    }

    const raySelf = this.raySelfRuntime() as { getSessionRole?: (id: string) => string } | undefined
    for (const rawSid of extraSessionIds) {
      const sid = rawSid.trim()
      if (sid === '' || sid === canonicalSid || this.isInternalNonOwnerSessionId(sid)) continue
      if (this.workerTickets?.ownsWorkerSession(sid) === true) continue
      if (this.hasNonOwnerOrRevokedBinding(sid)) continue
      const role = raySelf?.getSessionRole?.(sid)
      if (role === 'reflection' || role === 'worker' || role === 'worker-free') continue
      if (!sourceChannels.has(sid)) sourceChannels.set(sid, 'desktop')
    }
    if (!sourceChannels.has(canonicalSid)) sourceChannels.set(canonicalSid, 'lark')
    for (const prevSid of canonical.convergedFromSessions) {
      if (prevSid !== canonicalSid && !sourceChannels.has(prevSid)) {
        const prevChannel = this.deliveryStore.listBindingsBySession(prevSid)[0]?.conversation.channel
          ?? (prevSid.startsWith('web-') ? 'web' : prevSid.startsWith('delivery-') ? 'lark' : 'desktop')
        sourceChannels.set(prevSid, prevChannel)
      }
    }

    const persistence = this.context.get('sessionPersistence' as never) as {
      list?: (options?: { signal?: AbortSignal }) => Promise<readonly {
        header: { id: unknown; cwd?: string; agentPreset?: string; origin?: string; delegationDepth?: number }
        revision?: unknown
        eventCount?: number
        sizeBytes?: number
        events?: readonly SessionEvent[]
      }[]>
      open?: (id: SessionId, access: 'read' | 'write', options?: { signal?: AbortSignal }) => Promise<{
        header: { id: unknown; cwd?: string; agentPreset?: string; origin?: string; delegationDepth?: number }
        read: (offset?: number, length?: number, options?: { signal?: AbortSignal }) => Promise<{ events: readonly SessionEvent[] }>
        close: () => Promise<void>
      }>
    } | undefined
    const sessions = this.context.get('sessions' as never) as {
      get?: (id: SessionId) => {
        header: { id: unknown; cwd?: string; agentPreset?: string; origin?: string; delegationDepth?: number }
        snapshotEvents: () => readonly SessionEvent[]
      } | undefined
    } | undefined
    const personalMemory = this.context.get('personalMemory' as never) as {
      isEpisodicSessionArchived?: (
        sessionId: string,
        opts?: { readonly revision?: string; readonly eventCount?: number },
      ) => boolean
      importEpisodicSessionEvents?: (input: {
        sessionId: string
        channel: string
        events: readonly SessionEvent[]
        origin?: string
        delegationDepth?: number
        revision?: string
      }) => { importedTurns: number; episodeIds: readonly string[] }
    } | undefined

    const persistedHeaderById = new Map<string, {
      header: { id: unknown; cwd?: string; agentPreset?: string; origin?: string; delegationDepth?: number }
      revision?: unknown
      eventCount?: number
      sizeBytes?: number
      events?: readonly SessionEvent[]
    }>()
    if (typeof persistence?.list === 'function') {
      try {
        for (const snap of await persistence.list({ signal })) {
          persistedHeaderById.set(String(snap.header.id), snap)
        }
      } catch {
        // Persistence list unavailable; rely on live sessions if present.
      }
    }
    if (!this.active || !this.acceptingAdmissions || signal.aborted) return undefined

    let importedForMemory = personalMemory === undefined ? undefined : this.convergedEpisodicImports.get(personalMemory)
    if (personalMemory !== undefined && importedForMemory === undefined) {
      importedForMemory = new Set<string>()
      this.convergedEpisodicImports.set(personalMemory, importedForMemory)
    }

    const newlyConverged = new Set<string>(convergedBindings)
    for (const [sid, channel] of sourceChannels) {
      if (!this.active || !this.acceptingAdmissions || signal.aborted) return undefined
      if (this.isInternalNonOwnerSessionId(sid) || this.workerTickets?.ownsWorkerSession(sid) === true) continue
      const role = raySelf?.getSessionRole?.(sid)
      if (role === 'reflection' || role === 'worker' || role === 'worker-free') continue
      const live = sessions?.get?.(SessionId(sid))
      const persistedMeta = persistedHeaderById.get(sid)
      const header = live?.header ?? persistedMeta?.header
      if (header === undefined) continue
      if (header.cwd !== workspace || header.agentPreset !== agentPreset) continue
      if (isSubagentHeader(header)) continue
      if (sid !== canonicalSid) newlyConverged.add(sid)

      if (options?.skipActiveCanonicalImport === true && sid === canonicalSid) continue
      // When the active canonical session is already over rollover threshold before startup
      // continuity sweep has run, defer reading the large cold log to sweepSessionContinuity()
      // so the multi-megabyte archive is decoded and imported once rather than twice.
      if (
        sid === canonicalSid
        && live === undefined
        && this.continuityConfig.enabled
        && !this.startupContinuitySweepDone
        && (
          (persistedMeta?.sizeBytes !== undefined && persistedMeta.sizeBytes >= Math.min(this.continuityConfig.maxPersistedBytes, 4 * 1024))
          || (persistedMeta?.eventCount !== undefined && persistedMeta.eventCount >= this.continuityConfig.maxEvents)
        )
      ) {
        continue
      }
      if (typeof personalMemory?.importEpisodicSessionEvents !== 'function') continue
      if (importedForMemory?.has(sid) === true) continue

      const persistedRev = persistedMeta?.revision === undefined ? '' : String(persistedMeta.revision)
      if (
        live === undefined
        && typeof personalMemory.isEpisodicSessionArchived === 'function'
        && personalMemory.isEpisodicSessionArchived(sid, {
          ...(persistedRev === '' ? {} : { revision: persistedRev }),
          ...(persistedMeta?.eventCount === undefined ? {} : { eventCount: persistedMeta.eventCount }),
        }) === true
      ) {
        importedForMemory?.add(sid)
        continue
      }

      let events = live?.snapshotEvents() ?? persistedMeta?.events
      if (events === undefined && typeof persistence?.open === 'function') {
        if (!this.active || !this.acceptingAdmissions || signal.aborted) return undefined
        try {
          const handle = await persistence.open(SessionId(sid), 'read', { signal })
          try {
            const readRes = await handle.read(0, undefined, { signal })
            events = readRes.events
          } finally {
            await handle.close()
          }
        } catch {
          events = undefined
        }
      }
      if (!this.active || !this.acceptingAdmissions || signal.aborted) return undefined
      if (events === undefined) continue

      try {
        personalMemory.importEpisodicSessionEvents({
          sessionId: sid,
          channel,
          events,
          ...(header.origin === undefined ? {} : { origin: header.origin }),
          ...(header.delegationDepth === undefined ? {} : { delegationDepth: header.delegationDepth }),
          ...(persistedRev === '' ? {} : { revision: persistedRev }),
        })
        importedForMemory?.add(sid)
      } catch {
        // Best-effort historical import when episodic store is closed/unavailable.
      }
    }

    if (!this.active || !this.acceptingAdmissions || signal.aborted) return undefined
    const unrecorded = [...newlyConverged].filter(sid => !canonical!.convergedFromSessions.includes(sid))
    if (unrecorded.length > 0) {
      const updated = this.deliveryStore.addConvergedCanonicalSessions({
        rootOwnerId: owner.id,
        workspace,
        agentPreset,
        sessionIds: unrecorded,
      })
      if (updated !== undefined) {
        canonical = updated
        this.emitCanonicalSessionUpdated(updated)
      }
    }
    return canonical
  }

  private pinCanonicalFrontConsciousness(sessionId: string): void {
    try {
      this.raySelfRuntime()?.setSessionRole?.(sessionId, 'front-consciousness')
    } catch {
      // Ignore if raySelf is unavailable.
    }
  }

  private emitCanonicalSessionUpdated(canonical: CanonicalOwnerSession): void {
    try {
      this.context.emit('assistant-delivery/canonical-session-updated', canonical)
    } catch {
      // Ignore listener errors.
    }
  }

  private webBindingsForSession(binding: Readonly<ConversationBinding>): ConversationBinding[] {
    const result: ConversationBinding[] = []
    const seen = new Set<string>()
    if (binding.conversation.channel === 'web' && binding.status === 'active') {
      seen.add(binding.id)
      result.push(binding)
    }
    for (const sibling of this.deliveryStore.listBindingsBySession(binding.sessionId)) {
      if (sibling.status !== 'active' || sibling.conversation.channel !== 'web' || seen.has(sibling.id)) continue
      const principal = this.deliveryStore.getPrincipal(sibling.principal)
      if (this.deliveryStore.resolveCanonicalOwnerRoot(principal) === undefined) continue
      seen.add(sibling.id)
      result.push(sibling)
    }
    return result
  }

  private mirrorCanonicalTurnEndReply(
    session: { id: unknown; snapshotEvents: () => readonly SessionEvent[] },
    event: Extract<SessionEvent, { type: 'turn/end' }>,
  ): void {
    if (!this.active || event.data.reason.kind !== 'completed') return
    const sessionId = String(session.id)
    if (!this.ownsSession(sessionId)) return
    const canonical = this.deliveryStore.getCanonicalOwnerSessionBySessionId(sessionId)
    if (canonical === undefined) return
    const events = session.snapshotEvents()
    const turn = event.data.turn
    let endIdx = -1
    for (let i = events.length - 1; i >= 0; i -= 1) {
      const ev = events[i]!
      if (ev.type === 'turn/end' && ev.data.turn === turn) { endIdx = i; break }
    }
    if (endIdx < 0) return
    let startIdx = -1
    for (let i = endIdx - 1; i >= 0; i -= 1) {
      const ev = events[i]!
      if (ev.type === 'turn/start' && ev.data.turn === turn) { startIdx = i; break }
    }
    if (startIdx < 0) return

    let triggerSourceKind: string | undefined
    let sawContextInjection = false
    const assistantTexts: string[] = []
    for (let i = startIdx + 1; i < endIdx; i += 1) {
      const ev = events[i]!
      const surfaceOp = (ev as { surfaceOp?: unknown }).surfaceOp
      if (surfaceOp !== undefined && surfaceOp !== 'append') continue
      if (ev.type === 'user/message' && triggerSourceKind === undefined) {
        const src = (ev.data as { source?: { kind?: unknown } }).source
        const kind = typeof src?.kind === 'string' ? src.kind : undefined
        if (kind !== undefined) {
          if (CONTEXT_INJECTION_SOURCE_KINDS.has(kind)) {
            sawContextInjection = true
          } else {
            triggerSourceKind = kind
          }
        }
      }
      if (ev.type === 'assistant/message') {
        const text = extractSessionMessageText(ev.data)
        if (text !== '') assistantTexts.push(text)
      }
    }
    if (triggerSourceKind === undefined) {
      for (let i = startIdx - 1; i >= 0; i -= 1) {
        const ev = events[i]!
        if (ev.type === 'turn/end') break
        const surfaceOp = (ev as { surfaceOp?: unknown }).surfaceOp
        if (surfaceOp !== undefined && surfaceOp !== 'append') continue
        if (ev.type === 'user/message') {
          const src = (ev.data as { source?: { kind?: unknown } }).source
          const kind = typeof src?.kind === 'string' ? src.kind : undefined
          if (kind !== undefined) {
            if (CONTEXT_INJECTION_SOURCE_KINDS.has(kind)) {
              sawContextInjection = true
            } else {
              triggerSourceKind = kind
              break
            }
          }
        }
      }
    }
    if (triggerSourceKind === undefined && sawContextInjection) return
    if (triggerSourceKind !== undefined && NON_MIRROR_SOURCE_KINDS.has(triggerSourceKind)) return
    const replyText = assistantTexts.join('\n\n').trim()
    if (replyText === '') return

    for (const binding of this.deliveryStore.listCanonicalOwnerBindings(canonical)) {
      if (binding.status !== 'active' || binding.conversation.channel === 'web') continue
      const principal = this.deliveryStore.getPrincipal(binding.principal)
      if (principal?.status !== 'active' || principal.role !== 'owner') continue
      if (this.registry.get(binding.conversation.channel, binding.conversation.account) === undefined) continue
      const idempotencyKey = `canonical-reply:${sessionId}:${turn}:${binding.id}`
      if (this.deliveryStore.getOutboxByIdempotencyKey(idempotencyKey) !== undefined) continue
      try {
        const decision = this.policy.authorize({
          subject: {
            kind: 'agent',
            id: binding.agentPreset,
            workspace: binding.workspace,
            principal: externalPrincipalId(binding.principal),
          },
          action: 'reply',
          resource: { kind: 'message', id: binding.id },
          context: { initiator: 'external' },
        }, { idempotencyKey: `message-reply:${idempotencyKey}` })
        if (decision.effect !== 'allow') continue
        if (!this.hasActivePrincipal(binding)) continue
        this.deliveryStore.enqueue({
          idempotencyKey,
          bindingId: binding.id,
          target: { conversation: binding.conversation, principal: binding.principal },
          text: replyText,
          format: this.replyFormat(binding.conversation, 'markdown') ?? 'plain',
        })
      } catch {
        // Best-effort outbound cross-endpoint sync.
      }
    }
  }

  raySelfRuntime(): {
    snapshot?: (limit?: number) => {
      rayHome: string
      selfModel: {
        name: string
        version: number
        selfSummary: string
        stageGoals: readonly { title: string; status: string }[]
        ideals: readonly { title: string }[]
      }
      missingCredentials: readonly { id: string; label?: string }[]
    }
    vetoByOwner?: (input: {
      targetEntryId?: string
      targetCapabilityId?: string
      reason?: string
      ownerProof: string
    }) => Promise<{
      ok: boolean
      vetoedEntryId?: string
      revertedCapabilityId?: string
      autobiographyEntry: { entryId: string; summary: string }
      selfModel: { name: string; version: number }
    }>
    importClone?: (sourceDir: string) => {
      ok: true
      rayId: string
      name: string
      importedFiles: number
      missingCredentials: readonly { id: string; service: string; label?: string; required: boolean; reason: string }[]
    }
    exportTeachingPack?: (destination: string) => {
      ok: true
      sourceRayHome: string
      destination: string
      packId: string
      teacherRayId: string
      teacherName: string
      credentialsExcluded: true
      fileCount: number
      stats: {
        pluginsCount: number
        skillsCount: number
        memoriesCount: number
        episodesCount: number
        turnsCount: number
        reflectionsCount: number
      }
    }
    importTeachingPack?: (sourceDir: string) => Promise<{
      ok: true
      source: string
      rayHome: string
      packId: string
      teacher: { rayId: string; name: string }
      recipientRayId: string
      recipientName: string
      alreadyImported: boolean
      identityPreserved: true
      adoptedCapabilities: readonly string[]
      keptExistingCapabilities: readonly string[]
      verifiedPlugins: readonly string[]
      importedMemories: number
      importedEpisodes: number
      importedReflections: number
    }>
    setSessionRole?: (sessionId: string, role: 'front' | 'front-consciousness' | 'worker' | 'worker-free' | 'reflection') => void
    registerDatabase?: (plugin: string, dbPath: string, migratedFrom?: string) => void
    recordGrowthEvent?: (input: {
      category:
        | 'owner-task'
        | 'owner-correction'
        | 'repeat-request'
        | 'verified-pass'
        | 'latency-ms'
        | 'newly-regressed'
        | 'persistent-gap'
        | 'proactive-surfaced'
        | 'proactive-accepted'
        | 'proactive-annoyed'
        | 'capability-invocation'
      metricKey: string
      value?: number
      subjectId?: string
      detail?: Readonly<Record<string, unknown>>
    }) => void
    energySnapshot?: () => {
      dayKey: string
      dailyTokenCap: number
      freeEnergyRatioBp: number
      maxConcurrentWorkers: number
      ownerTokensUsed: number
      freeTokensUsed: number
      remainingDailyTokens: number
      freeAllowanceTokens: number
      freeRemainingTokens: number
      windDown: boolean
    }
    checkOwnerEnergyBudget?: (requestedTokens: number) => {
      allowed: boolean
      reason: string
      lane: 'owner' | 'free'
      windDown: boolean
      freeRemainingTokens: number
      remainingDailyTokens: number
    }
    checkFreeEnergyBudget?: (requestedTokens: number) => {
      allowed: boolean
      reason: string
      lane: 'owner' | 'free'
      windDown: boolean
      freeRemainingTokens: number
      remainingDailyTokens: number
    }
    growthReport?: () => {
      rayHome: string
      generatedAt: number
      energy: {
        dayKey: string
        dailyTokenCap: number
        freeEnergyRatioBp: number
        maxConcurrentWorkers: number
        ownerTokensUsed: number
        freeTokensUsed: number
        remainingDailyTokens: number
        freeAllowanceTokens: number
        freeRemainingTokens: number
        windDown: boolean
      }
      ownerService: {
        totalOwnerTasks: number
        correctionCount: number
        correctionRate: number
        repeatRequestCount: number
        repeatRequestRate: number
        verifiedPassCount: number
        totalTokens: number
        avgLatencyMs: number
        newlyRegressedCount: number
        persistentGapCount: number
      }
      proactiveValue: {
        surfacedCount: number
        acceptedCount: number
        acceptanceRate: number
        annoyedCount: number
        annoyanceRate: number
        selfCapabilityInvocations: number
      }
      selfGoals: {
        trustLevel: 'low-self-reported'
        note: string
        ideals: readonly { id: string; title: string; narrative: string }[]
        stageGoals: readonly { id: string; title: string; completionCriteria: string; status: string }[]
      }
    }
  } | undefined {
    try {
      const policy = (this.context as { get?: (key: string) => unknown }).get?.('assistantPolicy') as { raySelf?: unknown } | undefined
      return (policy?.raySelf ?? (this.active ? this.policy?.raySelf : undefined)) as ReturnType<AssistantDeliveryService['raySelfRuntime']>
    } catch {
      return (this.active ? this.policy?.raySelf : undefined) as ReturnType<AssistantDeliveryService['raySelfRuntime']>
    }
  }

  rayCognitiveSummary(): {
    active: boolean
    pooledCount: number
    exploredCount: number
    naturalMentionCount: number
    proposeWorkCount: number
    acceptedCount: number
    annoyedCount: number
    tuning: { naturalMentionThreshold: number; dailyNaturalMentionCap: number }
  } | undefined {
    try {
      const proactive = (this.context as { get?: (key: string) => unknown }).get?.('assistantProactive') as {
        rayCognitiveSummary?: () => ReturnType<AssistantDeliveryService['rayCognitiveSummary']>
      } | undefined
      return this.active ? proactive?.rayCognitiveSummary?.() : undefined
    } catch {
      return undefined
    }
  }

  workerTicketsRuntime(): RayWorkerTicketRuntime | undefined {
    return this.active ? this.workerTickets : undefined
  }

  defaultWorkspaceDir(): string {
    return this.config.defaultWorkspace
  }

  listRayWorkerTickets(limit = 20): readonly RayWorkerTicketSnapshot[] {
    return this.active && this.workerTickets !== undefined ? this.workerTickets.listTickets({ limit }) : []
  }

  async recoverRayWorkerTickets(): Promise<number> {
    this.assertActive()
    return this.workerTickets === undefined ? 0 : await this.workerTickets.recoverUnfinishedTickets()
  }

  ownsWorkerSessionAgent(agent: Agent | undefined): boolean {
    if (!this.active || this.workerTickets === undefined || agent === undefined || agent.session === undefined) return false
    if (isSubagentHeader(agent.session.header)) return false
    return this.workerTickets.ownsWorkerSession(String(agent.session.id))
  }

  sessionChannel(sessionId: string): string | undefined {
    const clean = sessionId.trim()
    if (!this.active || clean === '') return undefined
    const binding = this.deliveryStore.getBindingBySession(clean)
    if (binding !== undefined) return binding.conversation.channel
    if (this.workerTickets?.ownsWorkerSession(clean)) return 'worker'
    return undefined
  }

  private backfillWorkerTicketsToMirror(mirror: WorkerTicketSyncMirror): void {
    if (!this.active || this.workerTickets === undefined || typeof mirror.syncRayWorkerTicket !== 'function') return
    for (const ticket of this.workerTickets.iterateTickets(200)) {
      try {
        mirror.syncRayWorkerTicket(ticket)
      } catch {
        // Best-effort backfill of existing worker tickets.
      }
    }
  }

  getWorkerModelSelection(conversation: ConversationRef): ConversationModelSelection | undefined {
    this.assertActive()
    return this.deliveryStore.getWorkerModelSelection(conversation)
  }

  setWorkerModelSelection(conversation: ConversationRef, route: ModelRouteRef): ConversationModelSelection {
    this.assertActive()
    return this.deliveryStore.setWorkerModelSelection(conversation, route)
  }

  clearWorkerModelSelection(conversation: ConversationRef): boolean {
    this.assertActive()
    return this.deliveryStore.clearWorkerModelSelection(conversation)
  }

  private kickTick(): void {
    if (!this.active || this.timer === undefined) return
    if (this.tickFlight !== undefined) {
      this.tickPending = true
      return
    }
    if (this.kickTickTimer !== undefined) return
    this.kickTickTimer = setTimeout(() => {
      this.kickTickTimer = undefined
      if (!this.active || this.timer === undefined) return
      void this.tick().catch(() => {})
    }, 0)
    this.kickTickTimer.unref?.()
  }

  private isInboundCoalesceActive(): boolean {
    const cfg = this.config.inboundCoalesce as InboundCoalesceConfig
    return cfg.enabled && cfg.quietWindowMs > 0
  }

  private isCleanOwnerPlainTextEnvelope(
    binding: Readonly<ConversationBinding>,
    envelope: Readonly<InboundEnvelope>,
  ): boolean {
    if (envelope.kind !== 'text') return false
    if ((envelope.attachments?.length ?? 0) > 0) return false
    const trimmed = envelope.text.trim()
    if (trimmed === '' || trimmed.startsWith('/')) return false
    if (envelope.metadata?.senderIsBot === 'true') return false
    if (envelope.metadata?.['lark.isForwarded'] === 'true') return false
    const rawType = envelope.metadata?.['lark.rawContentType'] ?? envelope.metadata?.rawContentType
    if (rawType === 'merge_forward' || rawType === 'interactive' || rawType === 'file'
      || rawType === 'folder' || rawType === 'audio' || rawType === 'video' || rawType === 'sticker') {
      return false
    }
    const principal = this.deliveryStore.getPrincipal(binding.principal)
    if (principal?.status !== 'active' || principal.role !== 'owner') return false
    return true
  }

  private isCoalesceEligibleEnvelope(
    binding: Readonly<ConversationBinding>,
    envelope: Readonly<InboundEnvelope>,
  ): boolean {
    if (!this.isCleanOwnerPlainTextEnvelope(binding, envelope)) return false
    if (this.activeDeliveryRuntime?.hasActiveForegroundOwnerTurn(binding.sessionId) === true) return false
    return true
  }

  private launchBusyFrontSteerIfEligible(
    binding: Readonly<ConversationBinding>,
    envelope: Readonly<InboundEnvelope>,
    inboxId: string,
  ): boolean {
    const steerCfg = this.config.busyFrontSteer as BusyFrontSteerConfig | undefined
    if (steerCfg?.enabled !== true) return false
    const runtime = this.activeDeliveryRuntime
    if (runtime === undefined || !runtime.hasActiveForegroundOwnerTurn(binding.sessionId)) return false
    if (!this.isCleanOwnerPlainTextEnvelope(binding, envelope)) return false
    const sid = binding.sessionId
    this.steeringSessions.set(sid, (this.steeringSessions.get(sid) ?? 0) + 1)
    let outcome: 'absorbed' | 'fallback' = 'fallback'
    let flight!: Promise<void>
    flight = (async () => {
      try {
        outcome = await runtime.trySteerActiveForegroundOwnerTurn(binding, envelope)
        if (outcome === 'absorbed' && this.active) {
          this.deliveryStore.markQueuedInboxSteeredProcessed(inboxId)
        }
      } catch (error) {
        this.context.logger.warn(`assistant-delivery: busy-front steer failed: ${String(error)}`)
      } finally {
        const remaining = (this.steeringSessions.get(sid) ?? 1) - 1
        if (remaining <= 0) this.steeringSessions.delete(sid)
        else this.steeringSessions.set(sid, remaining)
        this.steerFlights.delete(flight)
        if ((remaining <= 0 || outcome !== 'absorbed') && this.active) {
          this.kickTick()
        }
      }
    })()
    this.steerFlights.add(flight)
    return true
  }

  private scheduleInboundCoalesceIfEligible(
    binding: Readonly<ConversationBinding>,
    envelope: Readonly<InboundEnvelope>,
    inboxId: string,
  ): boolean {
    if (!this.isInboundCoalesceActive()) return false
    if (!this.isCoalesceEligibleEnvelope(binding, envelope)) return false
    const cfg = this.config.inboundCoalesce as InboundCoalesceConfig
    const now = Date.now()
    const existing = this.pendingCoalesceBatches.get(binding.id)
    if (existing !== undefined) {
      clearTimeout(existing.timer)
      if (!existing.inboxIds.includes(inboxId)) existing.inboxIds.push(inboxId)
      const nextDeadline = Math.min(now + cfg.quietWindowMs, existing.firstAt + cfg.maxWaitMs)
      existing.deadlineAt = nextDeadline
      const delay = Math.max(0, nextDeadline - now)
      existing.timer = setTimeout(() => {
        this.flushCoalesceBatch(binding.id)
        this.kickTick()
      }, delay)
      existing.timer.unref?.()
      return true
    }
    const deadlineAt = Math.min(now + cfg.quietWindowMs, now + cfg.maxWaitMs)
    const delay = Math.max(0, deadlineAt - now)
    const timer = setTimeout(() => {
      this.flushCoalesceBatch(binding.id)
      this.kickTick()
    }, delay)
    timer.unref?.()
    this.pendingCoalesceBatches.set(binding.id, {
      bindingId: binding.id,
      sessionId: binding.sessionId,
      firstAt: now,
      deadlineAt,
      timer,
      inboxIds: [inboxId],
    })
    return true
  }

  private flushCoalesceBatch(bindingId: string): void {
    const batch = this.pendingCoalesceBatches.get(bindingId)
    if (batch === undefined) return
    clearTimeout(batch.timer)
    this.pendingCoalesceBatches.delete(bindingId)
    if (!this.active || batch.inboxIds.length <= 1) return
    try {
      this.deliveryStore.coalesceQueuedInboxBatch(batch.inboxIds)
    } catch (error) {
      this.context.logger.warn(`assistant-delivery: inbound coalesce batch merge failed: ${String(error)}`)
    }
  }

  private async publishWorkerTicketProgress(
    ticket: Readonly<RayWorkerTicketSnapshot>,
    update: DeliveryProgressUpdate,
  ): Promise<void> {
    if (!this.active) return
    const binding = this.resolveWakeBindingForTicket(ticket)
    if (binding === undefined) return
    const eventId = `worker:${ticket.ticketId}`
    try { this.progressAttentionAudit.record({ bindingId: binding.id, eventId, origin: 'worker', update }) }
    catch { this.progressAttentionAuditFailures += 1 }
    const adapter = this.registry.get(binding.conversation.channel, binding.conversation.account)
    await adapter?.progress?.({
      bindingId: binding.id,
      target: { conversation: binding.conversation, principal: binding.principal },
      eventId,
      update,
      origin: 'worker',
    })
  }

  private projectTicketForMirror(
    ticket: Readonly<RayWorkerTicketSnapshot>,
  ): Readonly<RayWorkerTicketSnapshot> {
    if (ticket.status === 'running' || ticket.status === 'completed'
      || ticket.status === 'handed_back' || ticket.status === 'failed') {
      return ticket
    }
    const mappedStatus: RayWorkerTicketSnapshot['status'] = ticket.status === 'cancelled'
      ? 'failed'
      : 'running'
    return Object.freeze({
      ...ticket,
      status: mappedStatus,
    })
  }

  private syncWorkerTicketToMirrors(ticket: Readonly<RayWorkerTicketSnapshot>): void {
    if (!this.active) return
    const projected = this.projectTicketForMirror(ticket)
    for (const mirror of [this.workItemsMirror, this.goalsMirror]) {
      if (mirror === undefined || typeof mirror.syncRayWorkerTicket !== 'function') continue
      try {
        mirror.syncRayWorkerTicket(projected)
      } catch {
        // Mirror sync failures must never disrupt worker ticket persistence or narration.
      }
    }
  }

  private resolveWakeBindingForTicket(ticket: Readonly<RayWorkerTicketSnapshot>): ConversationBinding | undefined {
    const sourceBinding = ticket.sourceBindingId === undefined
      ? undefined
      : this.deliveryStore.getBinding(ticket.sourceBindingId)
    if (sourceBinding === undefined || sourceBinding.status !== 'active' || !this.hasActivePrincipal(sourceBinding)) {
      return undefined
    }
    const sourcePrincipal = this.deliveryStore.getPrincipal(sourceBinding.principal)
    const rootOwnerId = this.deliveryStore.resolveCanonicalOwnerRoot(sourcePrincipal)
    if (rootOwnerId === undefined) return undefined
    const canonical = this.deliveryStore.getCanonicalOwnerSession({
      rootOwnerId,
      workspace: sourceBinding.workspace,
      agentPreset: sourceBinding.agentPreset,
    })
    const targetSessionId = canonical?.canonicalSessionId ?? sourceBinding.sessionId
    if (!this.ownsSession(targetSessionId)) return undefined
    if (sourceBinding.sessionId === targetSessionId) return sourceBinding
    const candidates = canonical === undefined
      ? this.deliveryStore.listBindingsBySession(targetSessionId)
      : this.deliveryStore.listCanonicalOwnerBindings(canonical)
    for (const candidate of candidates) {
      if (candidate.status !== 'active' || candidate.sessionId !== targetSessionId || !this.hasActivePrincipal(candidate)) {
        continue
      }
      const principal = this.deliveryStore.getPrincipal(candidate.principal)
      if (this.deliveryStore.resolveCanonicalOwnerRoot(principal) === rootOwnerId) {
        return candidate
      }
    }
    return undefined
  }

  private handbackDedupKey(ticket: Readonly<RayWorkerTicketSnapshot>): string {
    return ticket.handbackCount !== undefined
      ? `${ticket.ticketId}:hb:${ticket.handbackCount}`
      : `${ticket.ticketId}:${ticket.updatedAt}`
  }

  private recordDispatchedHandbackKey(dedupKey: string): void {
    if (this.dispatchedHandbackKeys.size >= 512) {
      const oldest = this.dispatchedHandbackKeys.values().next().value
      if (oldest !== undefined) this.dispatchedHandbackKeys.delete(oldest)
    }
    this.dispatchedHandbackKeys.add(dedupKey)
  }

  private scheduleHandbackFrontWake(ticket: Readonly<RayWorkerTicketSnapshot>): void {
    if (!this.active || ticket.status !== 'handed_back') return
    const dedupKey = this.handbackDedupKey(ticket)
    if (
      this.dispatchedHandbackKeys.has(dedupKey)
      || this.inFlightHandbackKeys.has(dedupKey)
      || this.pendingHandbackWakes.has(dedupKey)
    ) {
      return
    }
    if (this.runtime?.wakeFrontForHandback === undefined) {
      this.pendingHandbackWakes.set(dedupKey, ticket)
      return
    }
    this.inFlightHandbackKeys.add(dedupKey)
    this.launchHandbackFrontWake(dedupKey, ticket)
  }

  private launchHandbackFrontWake(dedupKey: string, ticket: Readonly<RayWorkerTicketSnapshot>): void {
    const flight = this.runHandbackFrontWake(dedupKey, ticket).finally(() => {
      this.handbackWakeFlights.delete(flight)
    })
    this.handbackWakeFlights.add(flight)
  }

  private async drainHandbackWakes(): Promise<void> {
    if (!this.active || this.runtime?.wakeFrontForHandback === undefined || this.pendingHandbackWakes.size === 0) return
    const queued = [...this.pendingHandbackWakes.entries()]
    this.pendingHandbackWakes.clear()
    for (const [dedupKey, ticket] of queued) {
      if (!this.active) break
      if (this.dispatchedHandbackKeys.has(dedupKey) || this.inFlightHandbackKeys.has(dedupKey)) continue
      this.inFlightHandbackKeys.add(dedupKey)
      this.launchHandbackFrontWake(dedupKey, ticket)
    }
    if (this.handbackWakeFlights.size > 0) {
      await Promise.all(this.handbackWakeFlights)
    }
  }

  private async runHandbackFrontWake(dedupKey: string, ticket: Readonly<RayWorkerTicketSnapshot>): Promise<void> {
    try {
      if (!this.active || this.handbackWakeController.signal.aborted) return
      const runtime = this.runtime
      if (runtime?.wakeFrontForHandback === undefined) {
        this.pendingHandbackWakes.set(dedupKey, ticket)
        return
      }
      const latest = this.workerTickets?.getTicket(ticket.ticketId) ?? ticket
      if (latest.status !== 'handed_back') return
      const wakeBinding = this.resolveWakeBindingForTicket(latest)
      if (wakeBinding === undefined) return
      try {
        await runtime.wakeFrontForHandback(wakeBinding, latest, this.handbackWakeController.signal)
        this.recordDispatchedHandbackKey(dedupKey)
        this.handbackRetryCounts.delete(dedupKey)
      } catch (error) {
        if (!this.active || this.handbackWakeController.signal.aborted) return
        const retryable = (error instanceof SessionLeaseUnavailable && (error.kind === 'busy' || error.kind === 'unknown'))
          || this.runtime?.wakeFrontForHandback === undefined
        const retries = this.handbackRetryCounts.get(dedupKey) ?? 0
        const current = this.workerTickets?.getTicket(latest.ticketId) ?? latest
        if (retryable && current.status === 'handed_back' && retries < 5) {
          this.handbackRetryCounts.set(dedupKey, retries + 1)
          await new Promise<void>(resolve => {
            const signal = this.handbackWakeController.signal
            if (signal.aborted) {
              resolve()
              return
            }
            const onAbort = () => {
              clearTimeout(timer)
              resolve()
            }
            const timer = setTimeout(() => {
              signal.removeEventListener('abort', onAbort)
              resolve()
            }, 15)
            timer.unref?.()
            signal.addEventListener('abort', onAbort, { once: true })
          })
          if (this.active && !this.handbackWakeController.signal.aborted) {
            this.pendingHandbackWakes.set(dedupKey, current)
          }
          return
        }
        this.handbackRetryCounts.delete(dedupKey)
        this.context.logger.warn(
          `assistant-delivery: handback front wakeup failed for ${latest.ticketId}: ${error instanceof Error ? error.message : String(error)}`,
        )
      }
    } finally {
      this.inFlightHandbackKeys.delete(dedupKey)
    }
  }

  private publishWorkerTicketNarration(ticket: Readonly<RayWorkerTicketSnapshot>): boolean {
    if (!this.active || !ticket.narrationText || ticket.sourceBindingId === undefined) return false
    const baseIdempotencyKey = `ray-worker:${ticket.ticketId}:${ticket.status}:${ticket.revision ?? ticket.updatedAt}`
    return this.publishOwnerNoticeForBinding({
      sourceBindingId: ticket.sourceBindingId,
      sourceId: 'assistant-delivery/worker-tickets',
      baseIdempotencyKey,
      text: ticket.narrationText,
    })
  }

  private publishWorkerRestartRecoveryNotice(tickets: readonly RayWorkerTicketSnapshot[]): boolean {
    if (!this.active || tickets.length === 0) return false
    const byBinding = new Map<string, RayWorkerTicketSnapshot[]>()
    for (const ticket of tickets) {
      if (ticket.sourceBindingId === undefined) continue
      const list = byBinding.get(ticket.sourceBindingId)
      if (list !== undefined) list.push(ticket)
      else byBinding.set(ticket.sourceBindingId, [ticket])
    }
    let emittedAny = false
    for (const [bindingId, group] of byBinding.entries()) {
      const sortedIds = group.map(t => t.ticketId).sort().join(',')
      const lines = [
        group.length === 1
          ? '服务刚刚重启完成，我已自动恢复继续处理在途后台任务：'
          : `服务刚刚重启完成，我已自动恢复继续处理以下 ${group.length} 个在途后台任务：`,
        ...group.map(t => `- 「${t.title}」（${t.ticketId}）`),
        '完成后会主动向你汇报进展和结论。',
      ]
      const sent = this.publishOwnerNoticeForBinding({
        sourceBindingId: bindingId,
        sourceId: 'assistant-delivery/worker-tickets',
        baseIdempotencyKey: `ray-worker-restart:${this.restartInvocationId}:${bindingId}:${sortedIds}`,
        text: lines.join('\n'),
      })
      if (sent) emittedAny = true
    }
    return emittedAny
  }

  /**
   * Inspect optional `assistantHealth.collectBackgroundFailureDigest()` and send at most one
   * deduplicated owner digest per failure fingerprint within `cooldownMs`. Resets cooldown when
   * all background subsystems return to healthy.
   */
  async runBackgroundFailureDigestCheck(nowMs = Date.now()): Promise<{
    readonly notified: boolean
    readonly reason: string
    readonly fingerprint?: string
  }> {
    if (!this.active) return { notified: false, reason: 'inactive' }
    const health = this.context.get('assistantHealth' as never, false) as {
      collectBackgroundFailureDigest?: () => {
        readonly fingerprint: string
        readonly text: string
      } | undefined
    } | undefined
    if (typeof health?.collectBackgroundFailureDigest !== 'function') {
      return { notified: false, reason: 'health-unavailable' }
    }
    let digest: { readonly fingerprint: string; readonly text: string } | undefined
    try {
      digest = health.collectBackgroundFailureDigest()
    } catch {
      return { notified: false, reason: 'health-error' }
    }
    if (digest === undefined) {
      if (this.lastFailureDigestFingerprint !== undefined) {
        this.failureDigestEpoch += 1
      }
      this.lastFailureDigestFingerprint = undefined
      return { notified: false, reason: 'healthy' }
    }
    const cooldownMs = Math.max(1_000, this.config.backgroundFailureDigest?.cooldownMs ?? 6 * 60 * 60_000)
    if (
      this.lastFailureDigestFingerprint === digest.fingerprint
      && nowMs - this.lastFailureDigestNotifiedAt < cooldownMs
    ) {
      return { notified: false, reason: 'cooldown', fingerprint: digest.fingerprint }
    }

    const bucket = Math.floor(nowMs / cooldownMs)
    const baseIdempotencyKey = `bg-failure-digest:${digest.fingerprint}:${this.failureDigestEpoch}:${bucket}`
    let emitted = false
    const ownerBindings = this.deliveryStore.listActiveBindings()
      .filter(b => this.hasActivePrincipal(b))
      .filter(b => this.deliveryStore.getPrincipal(b.principal)?.role === 'owner')

    if (ownerBindings.length > 0) {
      // Group by canonical owner root or fallback to first active owner binding.
      const seenRoots = new Set<string>()
      for (const binding of ownerBindings) {
        const principal = this.deliveryStore.getPrincipal(binding.principal)
        const rootKey = this.deliveryStore.resolveCanonicalOwnerRoot(principal) ?? binding.id
        if (seenRoots.has(rootKey)) continue
        seenRoots.add(rootKey)
        if (this.publishOwnerNoticeForBinding({
          sourceBindingId: binding.id,
          sourceId: 'assistant-delivery/background-failure-digest',
          baseIdempotencyKey,
          text: digest.text,
        })) {
          emitted = true
        }
      }
    }

    if (!emitted) {
      return { notified: false, reason: 'no-owner-target', fingerprint: digest.fingerprint }
    }
    this.lastFailureDigestFingerprint = digest.fingerprint
    this.lastFailureDigestNotifiedAt = nowMs
    return { notified: true, reason: 'notified', fingerprint: digest.fingerprint }
  }

  private publishOwnerNoticeForBinding(input: {
    readonly sourceBindingId: string
    readonly sourceId: string
    readonly baseIdempotencyKey: string
    readonly text: string
  }): boolean {
    if (!this.active || !input.text) return false
    const sourceBinding = this.deliveryStore.getBinding(input.sourceBindingId)
    if (sourceBinding === undefined || sourceBinding.status !== 'active' || !this.hasActivePrincipal(sourceBinding)) {
      return false
    }
    const sourcePrincipal = this.deliveryStore.getPrincipal(sourceBinding.principal)
    const rootOwnerId = this.deliveryStore.resolveCanonicalOwnerRoot(sourcePrincipal)
    if (rootOwnerId === undefined) return false

    const canonical = this.deliveryStore.getCanonicalOwnerSession({
      rootOwnerId,
      workspace: sourceBinding.workspace,
      agentPreset: sourceBinding.agentPreset,
    })
    const candidates = new Map<string, ConversationBinding>()
    candidates.set(sourceBinding.id, sourceBinding)
    if (canonical !== undefined) {
      for (const b of this.deliveryStore.listCanonicalOwnerBindings(canonical)) {
        candidates.set(b.id, b)
      }
    }
    // Ensure linked Web owner surfaces also receive notices even if Web hasn't opened yet.
    for (const webPrincipal of this.deliveryStore.listActiveCanonicalWebPrincipals(rootOwnerId)) {
      const hasWebBinding = [...candidates.values()].some(b =>
        b.conversation.channel === 'web'
        && b.workspace === sourceBinding.workspace
        && b.agentPreset === sourceBinding.agentPreset
        && externalPrincipalId(b.principal) === externalPrincipalId(webPrincipal.principal))
      if (!hasWebBinding) {
        try {
          const createdWeb = this.deliveryStore.createBinding({
            conversation: {
              channel: 'web',
              account: webPrincipal.principal.account,
              tenant: webPrincipal.principal.tenant,
              kind: 'dm',
              chat: sourceBinding.sessionId,
            },
            principal: webPrincipal.principal,
            workspace: sourceBinding.workspace,
            agentPreset: sourceBinding.agentPreset,
            sessionId: sourceBinding.sessionId,
            policyRef: this.config.policyRef,
          })
          candidates.set(createdWeb.id, createdWeb)
        } catch {
          // Ignore binding creation conflicts and proceed with existing targets.
        }
      }
    }

    const baseIdempotencyKey = input.baseIdempotencyKey
    const attention = { purpose: 'result' as const }
    let emitted = false

    for (const target of candidates.values()) {
      if (target.status !== 'active' || !this.hasActivePrincipal(target)) continue
      const targetPrincipal = this.deliveryStore.getPrincipal(target.principal)
      if (targetPrincipal === undefined) continue
      const targetKey = target.id === sourceBinding.id ? baseIdempotencyKey : `${baseIdempotencyKey}:${target.id}`
      const matchingRoute = [...this.ownerRoutes.values()].find(route => bindingMatchesOwnerRoute(target, route))

      if (target.conversation.channel === 'web') {
        if (this.deliveryStore.resolveCanonicalOwnerRoot(targetPrincipal) !== rootOwnerId) continue
        try {
          if (matchingRoute !== undefined && targetPrincipal.role === 'owner') {
            this.enqueueOwnerNotification({
              sourceId: input.sourceId,
              ownerRouteId: matchingRoute.id,
              scope: {
                principalId: externalPrincipalId(target.principal),
                principalRecordId: targetPrincipal.id,
                principalVersion: targetPrincipal.version,
                workspace: target.workspace,
                preset: target.agentPreset,
              },
              sessionId: target.sessionId,
              idempotencyKey: targetKey,
              text: input.text,
              expiresAt: Date.now() + 86_400_000,
              attention,
            })
            emitted = true
            continue
          }
          const webKey = `${baseIdempotencyKey}:web:${target.id}`
          const expiresAt = Date.now() + 86_400_000
          this.enqueueBackgroundAuthorized({
            sourceId: input.sourceId,
            workspace: target.workspace,
            bindingId: target.id,
            idempotencyKey: webKey,
            text: input.text,
            format: 'plain',
            metadata: {
              'dsh.native-notice': 'v1',
              'dsh.native-notice.sourceId': input.sourceId,
              'dsh.native-notice.expiresAt': String(expiresAt),
              'dsh.native-notice.ownerRecordId': targetPrincipal.id,
              'dsh.native-notice.ownerVersion': String(targetPrincipal.version),
              'dsh.native-notice.bindingVersion': String(target.version),
              'dsh.native-notice.bindingGeneration': String(target.generation),
              'dsh.native-notice.sessionId': target.sessionId,
            },
          }, undefined, { lane: 'owner-notification', envelope: attention })
          emitted = true
        } catch {
          // Best-effort per-surface narration; policy denial on one endpoint does not block others.
        }
        continue
      }

      if (targetPrincipal.role !== 'owner') continue
      if (matchingRoute !== undefined) {
        try {
          this.enqueueBackgroundRoute({
            sourceId: input.sourceId,
            authorityId: matchingRoute.id,
            idempotencyKey: targetKey,
            text: input.text,
            format: 'plain',
            attention,
          })
          emitted = true
          continue
        } catch {
          // Fallback to direct background enqueue below.
        }
      }
      try {
        this.enqueueBackground({
          sourceId: input.sourceId,
          workspace: target.workspace,
          bindingId: target.id,
          idempotencyKey: targetKey,
          text: input.text,
          format: 'plain',
          attention,
        })
        emitted = true
      } catch {
        // Ignore unavailable endpoint/policy.
      }
    }
    return emitted
  }

  isOwnerSessionAgent(agent: Agent | undefined): boolean {
    if (!this.active || agent === undefined || agent.session === undefined) return false
    if (isSubagentHeader(agent.session.header)) return false
    return this.ownsSession(String(agent.session.id))
  }

  /** Host-side registration of an exact, currently mounted read-only definition. */
  registerRestartSafeTool(caller: Context, definition: ToolDefinition): () => void {
    if (this.restartStore === undefined) return () => {}
    const trusted = definition.name === 'delivery_status'
      ? caller.fiber.name === 'AssistantDeliveryService'
        && caller.fiber.parent.fiber === this.context.fiber
      : definition.name === 'wiki_read' || definition.name === 'wiki_search'
        ? caller.fiber.name === 'PersonalWikiService' || caller.fiber.name === 'dsh-ray-personal-wiki'
        : definition.name === 'memory_search'
          ? caller.fiber.name === 'PersonalMemoryService' || caller.fiber.name === 'dsh-ray-personal-memory'
          : definition.name === 'assoc_read'
            && (caller.fiber.name === 'AssistantAssociationService' || caller.fiber.name === 'dsh-ray-assistant-association')
    // The installed Cordis fork declares FiberState as an ambient const enum;
    // its ACTIVE and LOADING numeric values are 2 and 1, respectively.
    if (!trusted || caller.fiber.uid === null || (caller.fiber.state !== 1 && caller.fiber.state !== 2)) {
      throw new AssistantDeliveryError('runtime-conflict', 'restart-safe tool registration requires a trusted live provider')
    }
    const entry = { caller, definition }
    this.restartSafeDefinitions.add(entry)
    const remove = () => { this.restartSafeDefinitions.delete(entry) }
    try { caller.effect(() => remove, 'assistant-delivery.restart-safe-tool') }
    catch (error) { remove(); throw error }
    return remove
  }

  isRestartSafeTool(agent: Agent, name: string): boolean {
    if (!this.active || this.restartStore === undefined) return false
    let current: ToolDefinition | undefined
    try { current = agent.ctx.tools.get(name, agent) } catch { return false }
    if (current === undefined) return false
    for (const entry of this.restartSafeDefinitions) {
      if (entry.definition === current && entry.definition.name === name
        && entry.caller.fiber.uid !== null && entry.caller.fiber.state === 2) return true
    }
    return false
  }

  /** Startup/tick reconciliation uses the existing native runtime, never requeues the old Inbox. */
  private drainRestartContinuations(): void {
    if (this.restartFlight !== undefined || this.restartStore === undefined || this.runtime?.resumeRestart === undefined) return
    const store = this.restartStore
    const pending = store.listRequests({ statuses: ['requested', 'checkpoint', 'ready', 'restarting', 'restarted', 'resuming'], limit: 100 })
    for (const record of pending) {
      if (Date.now() >= (store.getTask(record.inboxId)?.deadline ?? 0)) store.fail(record.id, 'restart-deadline-expired')
      else if (['requested', 'checkpoint', 'ready'].includes(record.status) && Date.now() >= record.createdAt + 120_000) {
        store.fail(record.id, 'restart-handoff-timeout')
      }
      else if (record.sourceInvocationId !== this.restartInvocationId
        && ['requested', 'checkpoint'].includes(record.status)) store.fail(record.id, 'restart-checkpoint-not-quiescent')
      else if (record.status === 'resuming' && record.continuationHolderId !== this.ownerId) {
        // A later restart must not blindly execute a possibly dispatched continuation.
        store.fail(record.id, 'restart-continuation-outcome-unknown')
      }
    }
    const candidate = pending.find(record => record.status === 'restarted' && store.getRequest(record.id)?.status === 'restarted'
      && record.restartInvocationId === this.restartInvocationId && record.sourceInvocationId !== this.restartInvocationId)
    if (candidate === undefined) return
    if (!this.restartAuthorized(candidate)) { store.fail(candidate.id, 'restart-authority-changed'); return }
    const task = store.getTask(candidate.inboxId)!
    const binding = this.deliveryStore.getBinding(task.binding.id)!
    const inbox = this.deliveryStore.getInbox(candidate.inboxId)!
    const claimed = store.claimContinuation(candidate.id, { holderId: this.ownerId, invocationId: this.restartInvocationId })
    const runtime = this.runtime
    const flight = (async () => {
      try {
        await runtime!.resumeRestart!(claimed, binding, inbox.envelope, this.restartController.signal)
      } catch (error) {
        if (this.active) {
          const current = store.getRequest(claimed.id)
          if (current?.status === 'resuming') store.fail(claimed.id, 'restart-continuation-failed')
          this.context.logger.warn(`assistant-delivery: restart continuation failed: ${String(error)}`)
        }
      }
    })().finally(() => { if (this.restartFlight === flight) this.restartFlight = undefined })
    this.restartFlight = flight
  }

  private drainRestartFailureNotices(): void {
    if (this.restartStore === undefined) return
    let records = this.restartStore.listRequests({ statuses: ['failed'], limit: 100,
      ...(this.restartNoticeCursor === undefined ? {} : { after: this.restartNoticeCursor }) })
    if (records.length === 0 && this.restartNoticeCursor !== undefined) {
      this.restartNoticeCursor = undefined
      records = this.restartStore.listRequests({ statuses: ['failed'], limit: 100 })
    }
    for (const record of records) {
      this.restartNoticeCursor = { createdAt: record.createdAt, id: record.id }
      const task = this.restartStore.getTask(record.inboxId)
      const inbox = this.deliveryStore.getInbox(record.inboxId)
      const binding = task === undefined ? undefined : this.deliveryStore.getBinding(task.binding.id)
      const key = `inbound:${record.inboxId}:maintenance-failed`
      if (task === undefined || inbox === undefined || binding?.status !== 'active'
        || binding.version !== task.binding.version || binding.generation !== task.binding.generation
        || this.deliveryStore.getActiveBinding(binding.conversation)?.id !== binding.id
        || this.ownerLineageForBinding(binding)?.principalRecordId !== task.owner.principalRecordId
        || !this.isInboundAuthorized(binding, inbox.envelope)
        || this.deliveryStore.getOutboxByIdempotencyKey(key) !== undefined
        || this.deliveryStore.getOutboxByIdempotencyKey(`inbound:${inbox.id}:reply`) !== undefined
        || this.deliveryStore.getOutboxByIdempotencyKey(`inbound:${inbox.eventId}:reply`) !== undefined) continue
      try {
        this.replyCommand(binding, { idempotencyKey: key, replyToEventId: inbox.eventId,
          text: '维护恢复未能安全完成，当前任务已停止自动继续，服务仍可接收新请求。已保存原会话；可能已经执行的操作不会自动重做。' })
      } catch (error) {
        if (this.active) this.context.logger.warn(`assistant-delivery: restart failure notice: ${String(error)}`)
      }
    }
  }

  async tick(): Promise<void> {
    // Timer-driven entry: a tick that fires after dispose is a no-op, not an error.
    if (!this.active || !this.acceptingAdmissions) return
    if (this.tickFlight !== undefined) return await this.tickFlight
    const flight = this.runTick().finally(() => {
      if (this.tickFlight === flight) this.tickFlight = undefined
      if (this.tickPending && this.active && this.acceptingAdmissions && this.timer !== undefined) {
        this.tickPending = false
        this.kickTick()
      }
    })
    this.tickFlight = flight
    await flight
  }

  private async runTick(): Promise<void> {
    if (!this.active || !this.acceptingAdmissions) return
    await this.drainInboundAdmissions()
    if (!this.active) return
    this.drainRestartContinuations()
    const restartFence = this.deliveryStore.getRestartFence()
    if (restartFence !== undefined) {
      const record = this.restartStore?.getRequest(restartFence.requestId)
      if (record === undefined || ['failed', 'cancelled', 'completed'].includes(record.status)) {
        this.deliveryStore.clearRestartFence(restartFence.requestId)
      }
    }
    const maintenance = this.restartStore?.listRequests({ statuses: ['requested', 'checkpoint', 'ready', 'restarting', 'restarted'], limit: 1 })
    if (maintenance === undefined || maintenance.length === 0) {
      if (!this.startupContinuitySweepScheduled && this.runtime !== undefined && this.continuityConfig.enabled) {
        const shouldDeferForPersonalMemory = this.config.schedulerEnabled
          && !this.startupContinuitySweepDeferredOnce
          && this.context.get('personalMemory' as never) === undefined
        if (shouldDeferForPersonalMemory) {
          this.startupContinuitySweepDeferredOnce = true
        } else {
          this.startupContinuitySweepScheduled = true
          await this.sweepSessionContinuity().catch(error => {
            this.context.logger.warn(`assistant-delivery: startup continuity sweep failed: ${String(error)}`)
          })
          if (!this.active) return
        }
      }
      await this.inbound.tick()
      if (!this.active) return
    }
    this.drainRestartFailureNotices()
    await this.drainInterruptedInboxNotices()
    if (!this.active) return
    await this.drainModelSelectionSettlements()
    if (!this.active) return
    this.drainApprovalDispatches()
    if (!this.active) return
    await this.outbound.tick()
    if (!this.active) return
    await this.drainDeliveryPresentations()
    if (!this.active) return
    await this.drainPreferenceProjections()
    if (!this.active) return
    await this.drainNaturalObjectiveIntents()
    if (!this.active) return
    await this.drainWorkItemFeedback()
    if (!this.active) return
    await this.drainWorkflowTraces()
    if (!this.active) return
    await this.drainHandbackWakes()
  }

  async whenIdle(): Promise<void> {
    this.assertActive()
    await Promise.all([
      this.tickFlight,
      this.inbound.whenIdle(),
      this.outbound.whenIdle(),
      this.modelSelectionFlight,
      this.presentationFlight,
      this.preferenceProjectionFlight,
      this.naturalObjectiveFlight,
      this.workItemFeedbackFlight,
      this.workflowTraceFlight,
      this.inboundAdmissionRecoveryFlight,
      this.interruptedInboxNoticeFlight,
      this.restartFlight,
      Promise.allSettled(this.convergeFlights.values()),
      Promise.allSettled(this.continuityRolloverFlights.values()),
      Promise.allSettled(this.continuityPrewarmFlights.values()),
      Promise.allSettled(this.continuityBackgroundFlights),
      Promise.allSettled(this.steerFlights),
      this.drainHandbackWakes(),
    ])
    while (
      this.active
      && (
        this.handbackWakeFlights.size > 0
        || this.pendingHandbackWakes.size > 0
        || this.convergeFlights.size > 0
        || this.continuityRolloverFlights.size > 0
        || this.continuityPrewarmFlights.size > 0
        || this.continuityBackgroundFlights.size > 0
        || this.steerFlights.size > 0
      )
    ) {
      await this.drainHandbackWakes()
      if (this.steerFlights.size > 0) {
        await Promise.allSettled(this.steerFlights)
      }
      if (this.handbackWakeFlights.size > 0) {
        await Promise.all(this.handbackWakeFlights)
      }
      if (this.convergeFlights.size > 0) {
        await Promise.allSettled(this.convergeFlights.values())
      }
      if (this.continuityRolloverFlights.size > 0) {
        await Promise.allSettled(this.continuityRolloverFlights.values())
      }
      if (this.continuityPrewarmFlights.size > 0) {
        await Promise.allSettled(this.continuityPrewarmFlights.values())
      }
      if (this.continuityBackgroundFlights.size > 0) {
        await Promise.allSettled(this.continuityBackgroundFlights)
      }
    }
  }

  start(): void {
    this.assertActive()
    if (!this.acceptingAdmissions) return
    if (this.convergeController.signal.aborted) {
      this.convergeController = new AbortController()
    }
    if (this.continuityController.signal.aborted) {
      this.continuityController = new AbortController()
    }
    if (this.timer !== undefined) return
    this.timer = setInterval(() => void this.tick().catch(() => {}), this.config.tickIntervalMs)
    this.timer.unref?.()
    void this.tick().catch(() => {})
  }

  async stop(): Promise<void> {
    this.assertActive()
    await this.stopInternal()
  }

  private async ensureBinding(envelope: InboundEnvelope, signal?: AbortSignal): Promise<ConversationBinding> {
    const key = JSON.stringify(envelope.conversation)
    const existing = this.bindingFlights.get(key)
    if (existing !== undefined) return existing
    const runtime = this.runtime ?? (!this.acceptingAdmissions ? this.drainingRuntime : undefined)
    if (runtime === undefined) throw new AssistantDeliveryError('runtime-unavailable', 'inbound runtime is unavailable')
    const promise = (async () => {
      signal?.throwIfAborted()
      const principalRecord = this.deliveryStore.getPrincipal(envelope.principal)
      const current = this.deliveryStore.getActiveBinding(envelope.conversation)
      if (current !== undefined) {
        if (principalRecord?.status === 'active' && principalRecord.role === 'owner') {
          const canonical = this.deliveryStore.ensureCanonicalOwnerSession({
            rootOwnerId: principalRecord.id,
            workspace: current.workspace,
            agentPreset: current.agentPreset,
            canonicalSessionId: current.sessionId,
            primaryBindingId: current.id,
          })
          this.pinCanonicalFrontConsciousness(canonical.canonicalSessionId)
          if (canonical.canonicalSessionId !== current.sessionId) {
            return this.deliveryStore.convergeBindingSessionId(current.id, canonical.canonicalSessionId)
          }
        }
        return current
      }
      const generation = this.deliveryStore.nextBindingGeneration(envelope.conversation)
      if (principalRecord?.status === 'active' && principalRecord.role === 'owner') {
        const existingCanonical = this.deliveryStore.getCanonicalOwnerSession({
          rootOwnerId: principalRecord.id,
          workspace: this.config.defaultWorkspace,
          agentPreset: this.config.defaultAgentPreset,
        })
        if (existingCanonical !== undefined) {
          this.pinCanonicalFrontConsciousness(existingCanonical.canonicalSessionId)
          return this.deliveryStore.createBinding({
            conversation: envelope.conversation,
            principal: envelope.principal,
            workspace: existingCanonical.workspace,
            agentPreset: existingCanonical.agentPreset,
            sessionId: existingCanonical.canonicalSessionId,
            policyRef: this.config.policyRef,
            expectedGeneration: generation,
          })
        }
      }
      const created = await runtime.createSession({
        envelope, generation, signal: signal ?? new AbortController().signal,
      })
      signal?.throwIfAborted()
      this.assertActive()
      let binding = this.deliveryStore.createBinding({ conversation: envelope.conversation, principal: envelope.principal,
        workspace: created.workspace, agentPreset: created.agentPreset, sessionId: created.sessionId,
        policyRef: created.policyRef, expectedGeneration: generation })
      if (principalRecord?.status === 'active' && principalRecord.role === 'owner') {
        const canonical = this.deliveryStore.ensureCanonicalOwnerSession({
          rootOwnerId: principalRecord.id,
          workspace: binding.workspace,
          agentPreset: binding.agentPreset,
          canonicalSessionId: binding.sessionId,
          primaryBindingId: binding.id,
        })
        this.pinCanonicalFrontConsciousness(canonical.canonicalSessionId)
        if (canonical.canonicalSessionId !== binding.sessionId) {
          binding = this.deliveryStore.convergeBindingSessionId(binding.id, canonical.canonicalSessionId)
        }
        this.emitCanonicalSessionUpdated(canonical)
      }
      return binding
    })().finally(() => this.bindingFlights.delete(key))
    this.bindingFlights.set(key, promise)
    return promise
  }

  private drainInboundAdmissions(): Promise<void> {
    if (this.inboundAdmissionRecoveryFlight !== undefined) return this.inboundAdmissionRecoveryFlight
    const flight = this.runInboundAdmissionRecovery()
      .finally(() => { if (this.inboundAdmissionRecoveryFlight === flight) this.inboundAdmissionRecoveryFlight = undefined })
    this.inboundAdmissionRecoveryFlight = flight
    return flight
  }

  private drainInterruptedInboxNotices(): Promise<void> {
    if (this.interruptedInboxNoticeFlight !== undefined) return this.interruptedInboxNoticeFlight
    const flight = this.runInterruptedInboxNotices()
      .finally(() => { if (this.interruptedInboxNoticeFlight === flight) this.interruptedInboxNoticeFlight = undefined })
    this.interruptedInboxNoticeFlight = flight
    return flight
  }

  private async runInterruptedInboxNotices(): Promise<void> {
    let pending = this.deliveryStore.listInterruptedInboxNotices({
      afterSequence: this.interruptedInboxNoticeAfterSequence, limit: 100,
    })
    if (pending.length === 0 && this.interruptedInboxNoticeAfterSequence !== 0) {
      this.interruptedInboxNoticeAfterSequence = 0
      pending = this.deliveryStore.listInterruptedInboxNotices({ limit: 100 })
    }
    for (const inbox of pending) {
      if (!this.active) return
      this.interruptedInboxNoticeAfterSequence = inbox.admissionCursor.sequence
      try {
        const current = this.deliveryStore.getInbox(inbox.id)
        if (current?.status !== 'dead_letter'
          || !isNotifiableInterruptedFailureCode(current.failureCode)
          || current.bindingId === undefined
          || this.deliveryStore.getDeadLetterResolution({ kind: 'inbox', id: current.id,
            attemptCount: current.attemptCount }) !== undefined
          || this.deliveryStore.getOutboxByIdempotencyKey(`inbound:${current.id}:reply`) !== undefined
          || this.deliveryStore.getOutboxByIdempotencyKey(`inbound:${current.eventId}:reply`) !== undefined
          || this.deliveryStore.getOutboxByIdempotencyKey(`inbound:${current.id}:interrupted`) !== undefined) continue
        const binding = this.deliveryStore.getBinding(current.bindingId)
        if (binding?.status !== 'active'
          || this.deliveryStore.getActiveBinding(current.envelope.conversation)?.id !== binding.id
          || this.deliveryStore.getPrincipal(binding.principal)?.role !== 'owner'
          || !this.isInboundAuthorized(binding, current.envelope)
          || this.registry.get(binding.conversation.channel, binding.conversation.account) === undefined) continue
        const summary = this.deliveryStore.getInterruptedTurnSummary(current.id)
        this.replyCommand(binding, { idempotencyKey: `inbound:${current.id}:interrupted`,
          interruptedInboxId: current.id, replyToEventId: current.eventId,
          text: interruptedTurnNoticeForFailureCode(current.failureCode, summary) })
      } catch (error) {
        if (!this.active) return
        if ((error instanceof AssistantDeliveryError && (error.code === 'policy-denied' || error.code === 'missing-binding'))
          || (error instanceof DeliveryStoreError && error.code === 'version-conflict')) continue
        this.context.logger.warn(`assistant-delivery: interrupted Inbox notice ${inbox.id}: ${String(error)}`)
      }
    }
  }

  private async runInboundAdmissionRecovery(): Promise<void> {
    if (this.runtime === undefined) return
    let pending = this.deliveryStore.listRecoverableInboundAdmissions({
      afterSequence: this.inboundAdmissionRecoveryAfterSequence,
      limit: 100,
    })
    if (pending.length === 0 && this.inboundAdmissionRecoveryAfterSequence !== 0) {
      this.inboundAdmissionRecoveryAfterSequence = 0
      pending = this.deliveryStore.listRecoverableInboundAdmissions({ limit: 100 })
    }
    for (const admission of pending) {
      if (!this.active || this.runtime === undefined) return
      this.inboundAdmissionRecoveryController.signal.throwIfAborted()
      this.inboundAdmissionRecoveryAfterSequence = admission.admissionCursor.sequence
      try {
        const current = this.deliveryStore.getInbox(admission.id)
        if (current === undefined || !['received', 'authorized'].includes(current.status)) continue
        await this.acceptInbound(current.envelope, this.inboundAdmissionRecoveryController.signal)
      } catch (error) {
        if (!this.active) return
        this.context.logger.warn(
          `assistant-delivery: deferred recovery of Inbox ${admission.id}: ${String(error)}`,
        )
      }
    }
  }

  private async bindingForInbound(
    envelope: InboundEnvelope,
    inboxId: string,
    signal?: AbortSignal,
  ): Promise<ConversationBinding | undefined> {
    const admission = this.deliveryStore.getInbox(inboxId)
    if (admission === undefined || !['received', 'authorized'].includes(admission.status)) {
      return undefined
    }
    let binding = this.deliveryStore.getActiveBinding(envelope.conversation)
    if (admission.status === 'authorized') {
      const recorded = admission.bindingId === undefined
        ? undefined
        : this.deliveryStore.getBinding(admission.bindingId)
      if (recorded === undefined || binding?.id !== recorded.id
        || binding.version !== recorded.version || binding.generation !== recorded.generation
        || binding.sessionId !== recorded.sessionId) {
        this.deliveryStore.deadLetterInbox(inboxId, 'inbound-binding-superseded')
        return undefined
      }
      binding = recorded
    }
    if (binding === undefined) {
      if (this.runtime === undefined) {
        this.deliveryStore.deadLetterInbox(inboxId, 'runtime-unavailable')
        return undefined
      }
      binding = await this.ensureBinding(envelope, signal)
    }
    if (externalPrincipalId(binding.principal) !== externalPrincipalId(envelope.principal)) {
      this.deliveryStore.deadLetterInbox(inboxId, 'binding-principal-mismatch')
      return undefined
    }
    return binding
  }

  /**
   * Finish admissions that survived a process exit before their queue/rotate
   * commit. The provider need not retransmit them: any later message in the
   * same conversation first drives every older received row forward in its
   * original durable Inbox order. This includes ordinary messages that were
   * already persisted behind a blocked `/stop` or `/new` transition.
   */
  private async recoverPendingInbound(
    boundary: InboundEnvelope,
    beforeInboxId: string,
    signal?: AbortSignal,
  ): Promise<void> {
    while (true) {
      signal?.throwIfAborted()
      const pending = this.deliveryStore.findPendingInboundBefore({
        conversation: boundary.conversation,
        principal: boundary.principal,
        beforeInboxId,
      })
      if (pending === undefined) return
      if (!this.deliveryStore.isAuthorizedPrincipal(pending.envelope.principal)) {
        this.deliveryStore.deadLetterInbox(pending.id, 'unauthorized-principal')
        continue
      }
      const decision = this.policy.authorize({
        subject: { kind: 'external', id: externalPrincipalId(pending.envelope.principal) },
        action: 'ingest',
        resource: { kind: 'message', id: `inbound:${pending.envelope.channel}/${pending.envelope.account}` },
        context: { initiator: 'external' },
      }, { idempotencyKey: `message-inbound:${pending.id}` })
      if (decision.effect !== 'allow') {
        this.deliveryStore.deadLetterInbox(pending.id, `policy-${decision.reasonCode}`)
        continue
      }
      const command = parseDeliveryCommand(pending.envelope)
      const stop = isExactDeliveryCommand(command, 'stop')
      const binding = await this.bindingForInbound(pending.envelope, pending.id, signal)
      signal?.throwIfAborted()
      if (binding === undefined) continue
      if (!stop) {
        // A pending owner-question reply is finished (or held for a retry)
        // before it can be queued to the Agent.
        const attentionReply = this.inspectOwnerQuestionReply(pending, binding)
        if (attentionReply === 'handled') continue
        if (attentionReply === 'transient') return
        const targetBinding = pending.envelope.kind === 'text'
          ? await this.maybeRolloverBindingBeforeTurn(binding, signal)
          : binding
        this.deliveryStore.queueInbox(pending.id, targetBinding.id)
        continue
      }
      const fence = this.deliveryStore.cancelUndispatchedInboxBefore({
        bindingId: binding.id,
        beforeInboxId: pending.id,
        failureCode: 'user-stopped-before-dispatch',
      })
      const activeRuntime = this.runtime ?? (!this.acceptingAdmissions ? this.drainingRuntime : undefined)
      await activeRuntime?.cancelActive?.(binding, 'stop')
      signal?.throwIfAborted()
      await this.inbound.cancelUndispatchedClaims(fence.claimedInboxIds, 'stop')
      signal?.throwIfAborted()
      const stopBinding = this.deliveryStore.isSessionLeaseUnknown(binding.sessionId)
        ? await this.recoverUnknownLeaseOnStop(binding, pending.id, signal)
        : binding
      this.deliveryStore.queueInbox(pending.id, stopBinding.id)
    }
  }

  private async runConversationTransition<T>(
    conversation: ConversationRef,
    task: () => Promise<T>,
    trackDuringShutdown = false,
  ): Promise<T> {
    const key = JSON.stringify(canonicalConversation(conversation))
    const previous = this.conversationTransitions.get(key) ?? Promise.resolve()
    let release!: () => void
    const own = new Promise<void>(resolve => { release = resolve })
    const fence = previous.catch(() => {}).then(() => own)
    this.conversationTransitions.set(key, fence)
    let tracked: Promise<void> | undefined
    if (trackDuringShutdown) {
      tracked = fence.catch(() => {})
      this.midShutdownCommandTransitions.add(tracked)
    }
    await previous.catch(() => {})
    try {
      return await task()
    } finally {
      release()
      if (this.conversationTransitions.get(key) === fence) this.conversationTransitions.delete(key)
      if (tracked !== undefined) this.midShutdownCommandTransitions.delete(tracked)
    }
  }

  async sweepSessionContinuity(options?: {
    readonly signal?: AbortSignal
  }): Promise<readonly ContinuityRolloverOutcome[]> {
    if (!this.active || !this.acceptingAdmissions) return []
    if (!this.continuityConfig.enabled || this.runtime === undefined) return []
    const signal = options?.signal === undefined
      ? this.continuityController.signal
      : AbortSignal.any([this.continuityController.signal, options.signal])
    if (signal.aborted) return []
    this.startupContinuitySweepScheduled = true
    // Converge any legacy multi-surface owner sessions first (deferring cold import
    // of the active canonical session so an oversized legacy log is read at most once
    // during startup rollover instead of twice).
    try {
      await this.convergeOwnerSessions({ skipActiveCanonicalImport: true })
    } catch {
      // Best-effort convergence before continuity maintenance.
    }
    if (!this.active || !this.acceptingAdmissions || signal.aborted) return []
    if (this.hasPendingRestartForContinuity()) return []

    const activeBindings = this.deliveryStore.listActiveBindings()
    if (activeBindings.length === 0) {
      this.startupContinuitySweepDone = true
      return []
    }

    // Group active bindings by backing sessionId and prefer canonical primaryBindingId.
    const representativeBySession = new Map<string, ConversationBinding>()
    for (const binding of activeBindings) {
      const existing = representativeBySession.get(binding.sessionId)
      if (existing === undefined) {
        representativeBySession.set(binding.sessionId, binding)
        continue
      }
      const canonical = this.deliveryStore.getCanonicalOwnerSessionBySessionId(binding.sessionId)
      if (canonical?.primaryBindingId === binding.id) {
        representativeBySession.set(binding.sessionId, binding)
      }
    }

    const outcomes: ContinuityRolloverOutcome[] = []
    let skippedNonRolledOwnerSession = false
    for (const binding of representativeBySession.values()) {
      if (!this.active || !this.acceptingAdmissions || signal.aborted) break
      try {
        const outcome = await this.runConversationTransition(binding.conversation, async () =>
          await this.performSilentContinuityRollover({
            binding,
            reason: 'startup-sweep',
            signal,
          }))
        outcomes.push(outcome)
        if (!outcome.rolledOver && this.ownsSession(binding.sessionId)) {
          skippedNonRolledOwnerSession = true
        }
      } catch (error) {
        this.context.logger.warn(
          `assistant-delivery: startup continuity rollover skipped for ${this.sessionLogFingerprint(binding.sessionId)}: ${String(error)}`,
        )
      }
    }
    this.startupContinuitySweepDone = true
    if (skippedNonRolledOwnerSession && this.active && this.acceptingAdmissions && !signal.aborted) {
      try {
        await this.convergeOwnerSessions()
      } catch {
        // Best-effort episodic convergence for small below-threshold owner sessions.
      }
    }
    return outcomes
  }

  private markContinuityHandoffFlushed(sessionId: string): void {
    const clean = sessionId.trim()
    if (clean === '') return
    this.pendingHandoffFlushSessions.delete(clean)
    if (!this.active) return
    try {
      this.deliveryStore.deleteSessionContinuityHandoff(clean)
    } catch {
      // Best-effort cleanup; snapshotEvents() check guarantees replay idempotency.
    }
  }

  /**
   * Internal / programmatic silent continuity rollover for a conversation's
   * active binding. Preserves verbatim history in `RayEpisodicRuntime`, seeds a
   * bounded continuity handoff into `g<N+1>`, rotates `owner_canonical_sessions`
   * + sibling bindings atomically, and emits zero user-facing reset notices.
   */
  async rolloverBindingForContinuity(
    conversation: ConversationRef,
    options?: {
      readonly force?: boolean
      readonly reason?: ContinuityRolloverReason
      readonly signal?: AbortSignal
    },
  ): Promise<ContinuityRolloverOutcome> {
    this.assertActive()
    const signal = options?.signal === undefined
      ? this.continuityController.signal
      : AbortSignal.any([this.continuityController.signal, options.signal])
    return await this.runConversationTransition(conversation, async () => {
      const binding = this.deliveryStore.getActiveBinding(conversation)
      if (binding === undefined) {
        return { rolledOver: false, skippedReason: 'missing-binding' }
      }
      return await this.performSilentContinuityRollover({
        binding,
        reason: options?.reason ?? 'manual-internal',
        force: options?.force === true,
        signal,
      })
    })
  }

  private sessionLogFingerprint(sessionId: string): string {
    return createHash('sha256').update(sessionId).digest('hex').slice(0, 8)
  }

  private hasPendingRestartForContinuity(): boolean {
    if (this.deliveryStore.getRestartFence() !== undefined) return true
    const pending = this.restartStore?.listRequests({
      statuses: ['requested', 'checkpoint', 'ready', 'restarting', 'restarted', 'resuming'],
      limit: 1,
    })
    return pending !== undefined && pending.length > 0
  }

  private isBindingSessionBusyInProcess(
    sessionId: string,
    options?: { readonly ignoreSessionLease?: boolean },
  ): boolean {
    if (this.runtime?.hasActiveSessionControl?.(sessionId) === true) return true
    if (options?.ignoreSessionLease !== true && this.sessionLeases?.hasActiveHolder?.(sessionId) === true) return true
    const agents = this.context.get('agents')
    const liveAgent = typeof agents?.get === 'function' ? agents.get(SessionId(sessionId)) : undefined
    if (liveAgent !== undefined) {
      if (liveAgent.status !== 'idle') return true
      if (liveAgent.inbox.nextTurn.length > 0 || liveAgent.inbox.nextStep.length > 0) return true
      try {
        const goals = this.context.get('goals' as never) as {
          get?: (agent: Agent) => { phase?: string; activation?: string } | undefined
        } | undefined
        const goal = goals?.get?.(liveAgent)
        if (goal?.phase === 'active' && goal.activation === 'armed') return true
      } catch {
        // Ignore optional native goal lookup errors.
      }
      try {
        const boundary = agents?.turnBoundaryOf?.(liveAgent.session)
        if (boundary !== undefined && boundary.openTurnStartSeq !== null) return true
      } catch {
        // Ignore projection lookup errors; event inspection below still enforces open-turn safety.
      }
    }
    return false
  }

  private trackContinuityBackground(task: () => Promise<void>): void {
    const flight = Promise.resolve()
      .then(task)
      .catch(error => {
        if (!this.continuityController.signal.aborted) {
          this.context.logger.warn(`assistant-delivery: background continuity check failed: ${String(error)}`)
        }
      })
      .finally(() => {
        this.continuityBackgroundFlights.delete(flight)
      })
    this.continuityBackgroundFlights.add(flight)
  }

  private scheduleStartupContinuitySweep(): void {
    if (!this.active || !this.acceptingAdmissions) return
    if (!this.continuityConfig.enabled || this.runtime === undefined) return
    if (this.startupContinuitySweepScheduled) return
    this.startupContinuitySweepScheduled = true
    this.trackContinuityBackground(async () => {
      await this.sweepSessionContinuity()
    })
  }

  /** Read-only inspection of any background pre-warmed rollover bundle for a session. */
  getPreparedContinuityRollover(sessionId: string): PreparedContinuityRollover | undefined {
    return this.preparedContinuityRollovers.get(sessionId)
  }

  /**
   * Asynchronously pre-archive turns and pre-build the continuity handoff bundle
   * for a session approaching its rollover threshold, without mutating the live
   * session or rotating the binding.
   */
  async prewarmContinuityForBinding(
    conversation: ConversationRef,
    options?: {
      readonly force?: boolean
      readonly signal?: AbortSignal
    },
  ): Promise<PreparedContinuityRollover | undefined> {
    this.assertActive()
    const signal = options?.signal === undefined
      ? this.continuityController.signal
      : AbortSignal.any([this.continuityController.signal, options.signal])
    const binding = this.deliveryStore.getActiveBinding(conversation)
    if (binding === undefined || binding.status !== 'active') return undefined
    return await this.maybePrewarmContinuity(binding, signal, { force: options?.force === true })
  }

  private resolveInspectionLastSeq(
    inspection: {
      readonly eventCount: number
      readonly liveSession?: import('@deepseek-ai/dsh-session').Session
      readonly coldEvents?: readonly SessionEvent[]
    },
  ): number {
    if (inspection.liveSession !== undefined) {
      return Number(inspection.liveSession.seq)
    }
    if (inspection.coldEvents !== undefined && inspection.coldEvents.length > 0) {
      return Number(inspection.coldEvents[inspection.coldEvents.length - 1]!.seq)
    }
    return inspection.eventCount
  }

  private isInContinuityPrewarmBand(
    inspection: {
      readonly needsRollover: boolean
      readonly eventCount: number
      readonly estimatedBytes: number
      readonly persistedBytes?: number
    },
  ): boolean {
    if (inspection.needsRollover) return true
    const ratio = this.continuityConfig.prewarmRatio
    const prewarmEvents = Math.max(1, Math.floor(this.continuityConfig.maxEvents * ratio))
    const prewarmBytes = Math.max(1, Math.floor(this.continuityConfig.maxBytes * ratio))
    const prewarmPersisted = Math.max(1, Math.floor(this.continuityConfig.maxPersistedBytes * ratio))
    return inspection.eventCount >= prewarmEvents
      || inspection.estimatedBytes >= prewarmBytes
      || (inspection.persistedBytes !== undefined && inspection.persistedBytes >= prewarmPersisted)
  }

  private async maybePrewarmContinuity(
    binding: ConversationBinding,
    signal: AbortSignal,
    options?: { readonly force?: boolean },
  ): Promise<PreparedContinuityRollover | undefined> {
    if (!this.active || !this.acceptingAdmissions || signal.aborted) return undefined
    if (!options?.force && (!this.continuityConfig.enabled || !this.continuityConfig.prewarmEnabled)) {
      return undefined
    }
    if (this.hasPendingRestartForContinuity()) return undefined
    const sid = binding.sessionId
    if (this.continuityRolloverFlights.has(sid)) return undefined
    const existingFlight = this.continuityPrewarmFlights.get(sid)
    if (existingFlight !== undefined) return await existingFlight

    const run = (async (): Promise<PreparedContinuityRollover | undefined> => {
      if (this.isBindingSessionBusyInProcess(sid, { ignoreSessionLease: true })) return undefined
      const inspection = await this.inspectSessionForContinuity(binding, signal, {
        requireEvents: options?.force === true,
      })
      if (signal.aborted || !this.active || !this.acceptingAdmissions) return undefined
      if (inspection.hasOpenTurn) return undefined
      if (!options?.force && !this.isInContinuityPrewarmBand(inspection)) return undefined

      const lastSeq = this.resolveInspectionLastSeq(inspection)
      const existingPrepared = this.preparedContinuityRollovers.get(sid)
      if (existingPrepared !== undefined && existingPrepared.lastSeq === lastSeq) {
        return existingPrepared
      }

      const isOwner = this.ownsSession(sid)
      const personalMemory = this.context.get('personalMemory' as never) as {
        isEpisodicSessionArchived?: (
          sessionId: string,
          opts?: { readonly revision?: string; readonly eventCount?: number },
        ) => boolean
        captureEpisodicSessionTurns?: (session: import('@deepseek-ai/dsh-session').Session) => readonly string[]
        importEpisodicSessionEvents?: (req: {
          sessionId: string
          channel: string
          events: readonly SessionEvent[]
          origin?: string
          delegationDepth?: number
          revision?: string
        }) => { importedTurns: number; episodeIds: readonly string[] }
        buildEpisodicContinuityHandoff?: (req: {
          sessionId: string
          fallbackSessionIds?: readonly string[]
          maxBytes?: number
          maxTurns?: number
        }) => ContinuityHandoffPayload | undefined
        episodicRuntime?: () => {
          captureSessionTurns?: (session: import('@deepseek-ai/dsh-session').Session) => readonly string[]
          buildContinuityHandoff?: (req: {
            sessionId: string
            fallbackSessionIds?: readonly string[]
            maxBytes?: number
            maxTurns?: number
          }) => ContinuityHandoffPayload | undefined
        } | undefined
      } | undefined

      let capturedEpisodeIds: readonly string[] = []
      if (inspection.liveSession !== undefined) {
        const sessions = this.context.get('sessions')
        if (sessions !== undefined) {
          await sessions.flush(inspection.liveSession)
        }
        if (isOwner) {
          try {
            const episodic = personalMemory?.episodicRuntime?.()
            if (typeof personalMemory?.captureEpisodicSessionTurns === 'function') {
              capturedEpisodeIds = personalMemory.captureEpisodicSessionTurns(inspection.liveSession)
            } else if (typeof episodic?.captureSessionTurns === 'function') {
              capturedEpisodeIds = episodic.captureSessionTurns(inspection.liveSession)
            }
          } catch (error) {
            this.context.logger.warn(
              `assistant-delivery: prewarm episodic capture failed for ${this.sessionLogFingerprint(sid)}: ${String(error)}`,
            )
          }
        }
      } else if (inspection.coldEvents !== undefined && isOwner) {
        try {
          const alreadyArchived = typeof personalMemory?.isEpisodicSessionArchived === 'function'
            && personalMemory.isEpisodicSessionArchived(sid, {
              ...(inspection.coldRevision === undefined ? {} : { revision: inspection.coldRevision }),
              eventCount: inspection.eventCount,
            }) === true
          if (!alreadyArchived) {
            const imported = personalMemory?.importEpisodicSessionEvents?.({
              sessionId: sid,
              channel: binding.conversation.channel,
              events: inspection.coldEvents,
              ...(inspection.coldHeader?.origin === undefined ? {} : { origin: inspection.coldHeader.origin }),
              ...(inspection.coldHeader?.delegationDepth === undefined ? {} : { delegationDepth: inspection.coldHeader.delegationDepth }),
              ...(inspection.coldRevision === undefined ? {} : { revision: inspection.coldRevision }),
            })
            if (imported !== undefined) capturedEpisodeIds = imported.episodeIds
          }
        } catch (error) {
          this.context.logger.warn(
            `assistant-delivery: prewarm cold import failed for ${this.sessionLogFingerprint(sid)}: ${String(error)}`,
          )
        }
      }

      if (signal.aborted || !this.active || !this.acceptingAdmissions) return undefined

      let handoff: ContinuityHandoffPayload | undefined
      if (isOwner) {
        const canonical = this.deliveryStore.getCanonicalOwnerSessionBySessionId(sid)
        const fallbackSessionIds = canonical === undefined
          ? undefined
          : canonical.convergedFromSessions.slice(-4).reverse()
        const handoffReq = {
          sessionId: sid,
          ...(fallbackSessionIds === undefined || fallbackSessionIds.length === 0 ? {} : { fallbackSessionIds }),
          maxBytes: this.continuityConfig.handoffMaxBytes,
          maxTurns: this.continuityConfig.handoffMaxTurns,
        }
        try {
          if (typeof personalMemory?.buildEpisodicContinuityHandoff === 'function') {
            handoff = personalMemory.buildEpisodicContinuityHandoff(handoffReq)
          } else {
            handoff = personalMemory?.episodicRuntime?.()?.buildContinuityHandoff?.(handoffReq)
          }
        } catch (error) {
          this.context.logger.warn(
            `assistant-delivery: prewarm episodic handoff build failed for ${this.sessionLogFingerprint(sid)}: ${String(error)}`,
          )
        }
      }
      if (handoff === undefined) {
        const fallbackEvents = inspection.liveSession?.snapshotEvents() ?? inspection.coldEvents
        if (fallbackEvents !== undefined && fallbackEvents.length > 0) {
          handoff = buildFallbackContinuityHandoff({
            events: fallbackEvents,
            defaultChannel: binding.conversation.channel,
            isOwner,
            episodeIds: capturedEpisodeIds,
            maxBytes: this.continuityConfig.handoffMaxBytes,
            maxTurns: this.continuityConfig.handoffMaxTurns,
          })
        }
      }
      if (handoff === undefined) return undefined

      const prepared: PreparedContinuityRollover = Object.freeze({
        sessionId: sid,
        preparedAt: Date.now(),
        lastSeq,
        eventCount: inspection.eventCount,
        estimatedBytes: inspection.estimatedBytes,
        capturedEpisodeIds: Object.freeze([...capturedEpisodeIds]),
        handoff,
      })
      // Only publish if the binding is still active for this session.
      const latest = this.deliveryStore.getActiveBinding(binding.conversation)
      if (latest === undefined || latest.sessionId !== sid) return undefined
      this.preparedContinuityRollovers.set(sid, prepared)
      return prepared
    })().finally(() => {
      if (this.continuityPrewarmFlights.get(sid) === run) {
        this.continuityPrewarmFlights.delete(sid)
      }
    })

    this.continuityPrewarmFlights.set(sid, run)
    return await run
  }

  private schedulePostTurnContinuityCheck(bindingId: string): void {
    if (!this.active || !this.acceptingAdmissions) return
    if (!this.continuityConfig.enabled || this.runtime === undefined) return
    this.trackContinuityBackground(async () => {
      if (!this.active || !this.acceptingAdmissions || this.continuityController.signal.aborted) return
      const binding = this.deliveryStore.getBinding(bindingId)
      if (binding === undefined || binding.status !== 'active') return
      await this.runConversationTransition(binding.conversation, async () => {
        const latest = this.deliveryStore.getActiveBinding(binding.conversation)
        if (latest === undefined || latest.id !== binding.id) return
        const outcome = await this.performSilentContinuityRollover({
          binding: latest,
          reason: 'post-turn',
          signal: this.continuityController.signal,
        })
        if (
          !outcome.rolledOver
          && outcome.skippedReason === 'below-threshold'
          && this.continuityConfig.prewarmEnabled
          && !this.continuityController.signal.aborted
        ) {
          await this.maybePrewarmContinuity(latest, this.continuityController.signal)
        }
      })
    })
  }

  private schedulePostTurnContinuityCheckBySession(sessionId: string): void {
    if (!this.active || !this.acceptingAdmissions) return
    if (!this.continuityConfig.enabled || this.runtime === undefined) return
    const bindings = this.deliveryStore.listBindingsBySession(sessionId).filter(b => b.status === 'active')
    if (bindings.length === 0) return
    const canonical = this.deliveryStore.getCanonicalOwnerSessionBySessionId(sessionId)
    const primary = (canonical === undefined ? undefined : bindings.find(b => b.id === canonical.primaryBindingId))
      ?? bindings[0]!
    this.schedulePostTurnContinuityCheck(primary.id)
  }

  private async maybeRolloverBindingBeforeTurn(
    binding: ConversationBinding,
    signal?: AbortSignal,
  ): Promise<ConversationBinding> {
    if (!this.continuityConfig.enabled || this.runtime === undefined) return binding
    const effectiveSignal = signal === undefined
      ? this.continuityController.signal
      : AbortSignal.any([this.continuityController.signal, signal])
    if (effectiveSignal.aborted) return binding
    try {
      const outcome = await this.performSilentContinuityRollover({
        binding,
        reason: 'pre-turn',
        signal: effectiveSignal,
      })
      if (outcome.rolledOver) {
        return this.deliveryStore.getActiveBinding(binding.conversation) ?? binding
      }
    } catch (error) {
      this.context.logger.warn(
        `assistant-delivery: pre-turn silent continuity rollover skipped for ${this.sessionLogFingerprint(binding.sessionId)}: ${String(error)}`,
      )
    }
    return binding
  }

  private async recoverUnknownLeaseOnStop(
    binding: ConversationBinding,
    inboxId: string,
    signal?: AbortSignal,
  ): Promise<ConversationBinding> {
    const effectiveSignal = signal === undefined
      ? this.continuityController.signal
      : AbortSignal.any([this.continuityController.signal, signal])
    try {
      const outcome = await this.performSilentContinuityRollover({
        binding,
        reason: 'unknown-lease-stop',
        force: true,
        allowUnknownLease: true,
        rebindInboxIds: [inboxId],
        signal: effectiveSignal,
      })
      if (outcome.rolledOver) {
        return this.deliveryStore.getActiveBinding(binding.conversation) ?? binding
      }
    } catch (error) {
      this.context.logger.warn(
        `assistant-delivery: unknown-lease recovery on /stop failed for ${this.sessionLogFingerprint(binding.sessionId)}: ${String(error)}`,
      )
    }
    return binding
  }

  private async recoverUnsupportedSessionFormat(
    binding: Readonly<ConversationBinding>,
    inboxId: string | undefined,
    signal?: AbortSignal,
  ): Promise<'recovered' | 'busy' | 'failed'> {
    if (!this.active || !this.acceptingAdmissions) return 'failed'
    const effectiveSignal = signal === undefined
      ? this.continuityController.signal
      : AbortSignal.any([this.continuityController.signal, signal])
    if (effectiveSignal.aborted) return 'failed'
    return await this.runConversationTransition(binding.conversation, async () => {
      const current = this.deliveryStore.getActiveBinding(binding.conversation)
      if (current === undefined) return 'failed'
      if (current.id !== binding.id) {
        // Another concurrent path already rotated to a compatible backing session:
        // rebind & requeue this claimed inbox (and any remaining queued rows) onto it.
        const moved = this.deliveryStore.rebindInboxRowsToActiveBinding({
          oldBindingId: binding.id,
          newBindingId: current.id,
          ...(inboxId === undefined ? {} : { rebindInboxIds: [inboxId], requeueInboxIds: [inboxId] }),
          rebindAllQueuedInbox: true,
        })
        return inboxId === undefined || moved > 0 ? 'recovered' : 'failed'
      }
      const outcome = await this.performSilentContinuityRollover({
        binding: current,
        reason: 'session-format-unsupported',
        force: true,
        rebindAllQueuedInbox: true,
        ...(inboxId === undefined ? {} : { rebindInboxIds: [inboxId], requeueReboundInboxIds: [inboxId] }),
        signal: effectiveSignal,
      })
      if (outcome.rolledOver) return 'recovered'
      if (
        outcome.skippedReason === 'busy-in-process'
        || outcome.skippedReason === 'busy-in-store'
        || outcome.skippedReason === 'commit-conflict'
      ) {
        return 'busy'
      }
      return 'failed'
    })
  }

  private async inspectSessionForContinuity(
    binding: ConversationBinding,
    signal: AbortSignal,
    options?: { readonly requireEvents?: boolean },
  ): Promise<{
    readonly needsRollover: boolean
    readonly eventCount: number
    readonly estimatedBytes: number
    readonly persistedBytes?: number
    readonly liveSession?: import('@deepseek-ai/dsh-session').Session
    readonly coldEvents?: readonly SessionEvent[]
    readonly coldHeader?: { origin?: string; delegationDepth?: number }
    readonly coldRevision?: string
    readonly hasOpenTurn: boolean
  }> {
    const sid = binding.sessionId
    const { maxEvents, maxBytes, maxPersistedBytes } = this.continuityConfig
    const sessions = this.context.get('sessions')
    const agents = this.context.get('agents')
    const persistence = this.context.get('sessionPersistence' as never) as {
      stat?: (id: SessionId, opts?: { signal?: AbortSignal }) => Promise<{
        header: { id: unknown; origin?: string; delegationDepth?: number }
        revision?: unknown
        eventCount?: number
        sizeBytes?: number
      } | undefined>
      list?: (opts?: { signal?: AbortSignal }) => Promise<readonly {
        header: { id: unknown; origin?: string; delegationDepth?: number }
        revision?: unknown
        eventCount?: number
        sizeBytes?: number
        events?: readonly SessionEvent[]
      }[]>
      open?: (id: SessionId, access: 'read' | 'write', opts?: { signal?: AbortSignal }) => Promise<{
        header: { id: unknown; origin?: string; delegationDepth?: number }
        read: (offset?: number, length?: number, opts?: { signal?: AbortSignal }) => Promise<{ events: readonly SessionEvent[] }>
        close: () => Promise<void>
      }>
    } | undefined

    const liveSession = sessions?.get(SessionId(sid))
    if (liveSession !== undefined) {
      const events = liveSession.snapshotEvents()
      const eventCount = Number(liveSession.seq)
      let boundaryOpen = false
      try {
        const boundary = agents?.turnBoundaryOf?.(liveSession)
        boundaryOpen = boundary !== undefined && boundary.openTurnStartSeq !== null
      } catch {
        boundaryOpen = false
      }
      const hasOpenTurn = boundaryOpen || hasOpenTurnInSessionEvents(events)
      let persistedBytes: number | undefined
      if (typeof persistence?.stat === 'function') {
        try {
          const snap = await persistence.stat(SessionId(sid), { signal })
          persistedBytes = snap?.sizeBytes
        } catch {
          // Best-effort persisted size stat.
        }
      }
      const overEvents = eventCount >= maxEvents
      const overPersisted = persistedBytes !== undefined && persistedBytes >= maxPersistedBytes
      const estimatedBytes = (overEvents || overPersisted)
        ? 0
        : estimateSessionEventsBytes(events, maxBytes)
      const needsRollover = overEvents || overPersisted || estimatedBytes >= maxBytes
      return {
        needsRollover,
        eventCount,
        estimatedBytes,
        ...(persistedBytes === undefined ? {} : { persistedBytes }),
        liveSession,
        hasOpenTurn,
      }
    }

    let snap: {
      header: { id: unknown; origin?: string; delegationDepth?: number }
      revision?: unknown
      eventCount?: number
      sizeBytes?: number
      events?: readonly SessionEvent[]
    } | undefined
    if (typeof persistence?.stat === 'function') {
      try {
        snap = await persistence.stat(SessionId(sid), { signal })
      } catch {
        snap = undefined
      }
    } else if (typeof persistence?.list === 'function') {
      try {
        snap = (await persistence.list({ signal })).find(entry => String(entry.header.id) === sid)
      } catch {
        snap = undefined
      }
    }
    if (snap === undefined) {
      return { needsRollover: false, eventCount: 0, estimatedBytes: 0, hasOpenTurn: false }
    }
    const rev = snap.revision === undefined ? '' : String(snap.revision)
    const cached = rev === '' ? undefined : this.coldContinuityRevisionCache.get(sid)
    if (!options?.requireEvents && cached !== undefined && cached.revision === rev && !cached.needsRollover) {
      return {
        needsRollover: false,
        eventCount: snap.eventCount ?? 0,
        estimatedBytes: 0,
        ...(snap.sizeBytes === undefined ? {} : { persistedBytes: snap.sizeBytes }),
        ...(rev === '' ? {} : { coldRevision: rev }),
        hasOpenTurn: false,
      }
    }

    const overPersisted = snap.sizeBytes !== undefined && snap.sizeBytes >= maxPersistedBytes
    const overStatEvents = snap.eventCount !== undefined && snap.eventCount >= maxEvents
    // Zstd achieves 10:1–50:1 compression on repetitive JSONL session logs, so a
    // 1,500+ event session can compress well below 64 KiB on disk when `eventCount`
    // is omitted by `stat()`. Keep the zero-read floor conservative (4 KiB);
    // `coldContinuityRevisionCache` memoizes clean revisions so repeated checks stay O(1).
    const needsColdRead = options?.requireEvents === true
      || overPersisted
      || overStatEvents
      || snap.sizeBytes === undefined
      || snap.sizeBytes >= Math.min(maxPersistedBytes, 4 * 1024)
      || maxEvents < DEFAULT_CONTINUITY_MAX_EVENTS
      || maxBytes < DEFAULT_CONTINUITY_MAX_BYTES

    if (!needsColdRead) {
      if (rev !== '') this.coldContinuityRevisionCache.set(sid, { revision: rev, needsRollover: false })
      return {
        needsRollover: false,
        eventCount: snap.eventCount ?? 0,
        estimatedBytes: 0,
        ...(snap.sizeBytes === undefined ? {} : { persistedBytes: snap.sizeBytes }),
        ...(rev === '' ? {} : { coldRevision: rev }),
        hasOpenTurn: false,
      }
    }

    let coldEvents = snap.events
    let coldHeader: { origin?: string; delegationDepth?: number } = snap.header
    if (coldEvents === undefined && typeof persistence?.open === 'function') {
      const handle = await persistence.open(SessionId(sid), 'read', { signal })
      try {
        coldHeader = handle.header
        const readRes = await handle.read(0, undefined, { signal })
        coldEvents = readRes.events
      } finally {
        await handle.close()
      }
    }
    if (coldEvents === undefined) {
      return {
        needsRollover: overPersisted || overStatEvents,
        eventCount: snap.eventCount ?? 0,
        estimatedBytes: 0,
        ...(snap.sizeBytes === undefined ? {} : { persistedBytes: snap.sizeBytes }),
        coldHeader,
        ...(rev === '' ? {} : { coldRevision: rev }),
        hasOpenTurn: false,
      }
    }

    const hasOpenTurn = hasOpenTurnInSessionEvents(coldEvents)
    const eventCount = coldEvents.length
    const overEvents = eventCount >= maxEvents
    const estimatedBytes = (overPersisted || overEvents)
      ? 0
      : estimateSessionEventsBytes(coldEvents, maxBytes)
    const needsRollover = overPersisted || overEvents || estimatedBytes >= maxBytes
    if (!needsRollover && rev !== '') {
      this.coldContinuityRevisionCache.set(sid, { revision: rev, needsRollover: false })
    }
    return {
      needsRollover,
      eventCount,
      estimatedBytes,
      ...(snap.sizeBytes === undefined ? {} : { persistedBytes: snap.sizeBytes }),
      coldEvents,
      coldHeader,
      ...(rev === '' ? {} : { coldRevision: rev }),
      hasOpenTurn,
    }
  }

  private async performSilentContinuityRollover(input: {
    readonly binding: ConversationBinding
    readonly reason: ContinuityRolloverReason
    readonly force?: boolean
    readonly allowUnknownLease?: boolean
    readonly rebindInboxIds?: readonly string[]
    readonly requeueReboundInboxIds?: readonly string[]
    readonly rebindAllQueuedInbox?: boolean
    readonly signal: AbortSignal
  }): Promise<ContinuityRolloverOutcome> {
    if (!this.active || !this.acceptingAdmissions) {
      return { rolledOver: false, skippedReason: 'inactive' }
    }
    if (input.signal.aborted) {
      return { rolledOver: false, skippedReason: 'aborted' }
    }
    if (!input.force && !this.continuityConfig.enabled) {
      return { rolledOver: false, skippedReason: 'disabled' }
    }
    const runtime = this.runtime
    if (runtime === undefined) {
      return { rolledOver: false, skippedReason: 'runtime-unavailable' }
    }
    if (this.hasPendingRestartForContinuity()) {
      return { rolledOver: false, skippedReason: 'pending-restart' }
    }

    const current = this.deliveryStore.getActiveBinding(input.binding.conversation)
    if (current === undefined || current.id !== input.binding.id || current.status !== 'active') {
      return { rolledOver: false, skippedReason: 'binding-changed' }
    }
    const principalRecord = this.deliveryStore.getPrincipal(current.principal)
    if (principalRecord?.status !== 'active') {
      return { rolledOver: false, skippedReason: 'principal-inactive' }
    }

    const sid = current.sessionId
    const hasSpecialRequirements = input.force === true
      || input.allowUnknownLease === true
      || input.rebindAllQueuedInbox === true
      || (input.rebindInboxIds !== undefined && input.rebindInboxIds.length > 0)
      || (input.requeueReboundInboxIds !== undefined && input.requeueReboundInboxIds.length > 0)

    while (true) {
      const existingFlight = this.continuityRolloverFlights.get(sid)
      if (existingFlight === undefined) break
      const existingOutcome = await existingFlight
      if (!hasSpecialRequirements) {
        return existingOutcome
      }
      if (input.signal.aborted || !this.active || !this.acceptingAdmissions) {
        return { rolledOver: false, skippedReason: 'aborted' }
      }
      const latestAfterFlight = this.deliveryStore.getActiveBinding(input.binding.conversation)
      if (latestAfterFlight === undefined) {
        return { rolledOver: false, skippedReason: 'binding-changed' }
      }
      if (latestAfterFlight.id !== current.id) {
        if (
          (input.rebindInboxIds !== undefined && input.rebindInboxIds.length > 0)
          || (input.requeueReboundInboxIds !== undefined && input.requeueReboundInboxIds.length > 0)
          || input.rebindAllQueuedInbox === true
        ) {
          this.deliveryStore.rebindInboxRowsToActiveBinding({
            oldBindingId: current.id,
            newBindingId: latestAfterFlight.id,
            ...(input.rebindInboxIds === undefined ? {} : { rebindInboxIds: input.rebindInboxIds }),
            ...(input.requeueReboundInboxIds === undefined ? {} : { requeueInboxIds: input.requeueReboundInboxIds }),
            ...(input.rebindAllQueuedInbox === true ? { rebindAllQueuedInbox: true } : {}),
          })
        }
        return {
          rolledOver: true,
          previousSessionId: sid,
          nextSessionId: latestAfterFlight.sessionId,
          previousGeneration: current.generation,
          nextGeneration: latestAfterFlight.generation,
        }
      }
    }

    const run = (async (): Promise<ContinuityRolloverOutcome> => {
      if (this.isBindingSessionBusyInProcess(sid, { ignoreSessionLease: true })) {
        return { rolledOver: false, skippedReason: 'busy-in-process' }
      }
      if (input.allowUnknownLease !== true && this.deliveryStore.isSessionLeaseUnknown(sid)) {
        return { rolledOver: false, skippedReason: 'busy-in-store' }
      }

      const skipOldSessionRead = input.reason === 'session-format-unsupported'
        || input.reason === 'unknown-lease-stop'
      let inspection: Awaited<ReturnType<AssistantDeliveryService['inspectSessionForContinuity']>> | undefined
      if (!skipOldSessionRead) {
        inspection = await this.inspectSessionForContinuity(current, input.signal, {
          requireEvents: input.force === true,
        })
        if (input.signal.aborted || !this.active || !this.acceptingAdmissions) {
          return { rolledOver: false, skippedReason: 'aborted' }
        }
        if (inspection.hasOpenTurn) {
          return { rolledOver: false, skippedReason: 'open-turn' }
        }
        if (!input.force && !inspection.needsRollover) {
          return { rolledOver: false, skippedReason: 'below-threshold' }
        }
      }

      // Archive 100% of completed turns verbatim before rotating.
      const isOwner = this.ownsSession(sid)
      const personalMemory = this.context.get('personalMemory' as never) as {
        isEpisodicSessionArchived?: (
          sessionId: string,
          opts?: { readonly revision?: string; readonly eventCount?: number },
        ) => boolean
        captureEpisodicSessionTurns?: (session: import('@deepseek-ai/dsh-session').Session) => readonly string[]
        importEpisodicSessionEvents?: (req: {
          sessionId: string
          channel: string
          events: readonly SessionEvent[]
          origin?: string
          delegationDepth?: number
          revision?: string
        }) => { importedTurns: number; episodeIds: readonly string[] }
        buildEpisodicContinuityHandoff?: (req: {
          sessionId: string
          fallbackSessionIds?: readonly string[]
          maxBytes?: number
          maxTurns?: number
        }) => ContinuityHandoffPayload | undefined
        episodicRuntime?: () => {
          captureSessionTurns?: (session: import('@deepseek-ai/dsh-session').Session) => readonly string[]
          buildContinuityHandoff?: (req: {
            sessionId: string
            fallbackSessionIds?: readonly string[]
            maxBytes?: number
            maxTurns?: number
          }) => ContinuityHandoffPayload | undefined
        } | undefined
      } | undefined

      let capturedEpisodeIds: readonly string[] = []
      let handoff: ContinuityHandoffPayload | undefined
      let usedPreparedHandoff = false
      const preparedCandidate = !skipOldSessionRead && inspection !== undefined
        ? this.preparedContinuityRollovers.get(sid)
        : undefined
      const currentLastSeq = inspection === undefined ? undefined : this.resolveInspectionLastSeq(inspection)
      if (
        preparedCandidate !== undefined
        && currentLastSeq !== undefined
        && preparedCandidate.lastSeq === currentLastSeq
      ) {
        capturedEpisodeIds = preparedCandidate.capturedEpisodeIds
        handoff = preparedCandidate.handoff
        usedPreparedHandoff = true
      }

      if (!usedPreparedHandoff && !skipOldSessionRead && inspection !== undefined) {
        if (inspection.liveSession !== undefined) {
          const sessions = this.context.get('sessions')
          if (sessions !== undefined) {
            await sessions.flush(inspection.liveSession)
          }
          if (isOwner) {
            try {
              const episodic = personalMemory?.episodicRuntime?.()
              if (typeof personalMemory?.captureEpisodicSessionTurns === 'function') {
                capturedEpisodeIds = personalMemory.captureEpisodicSessionTurns(inspection.liveSession)
              } else if (typeof episodic?.captureSessionTurns === 'function') {
                capturedEpisodeIds = episodic.captureSessionTurns(inspection.liveSession)
              }
            } catch (error) {
              this.context.logger.warn(
                `assistant-delivery: episodic capture before rollover failed for ${this.sessionLogFingerprint(sid)}: ${String(error)}`,
              )
            }
          }
        } else if (inspection.coldEvents !== undefined && isOwner) {
          try {
            const alreadyArchived = typeof personalMemory?.isEpisodicSessionArchived === 'function'
              && personalMemory.isEpisodicSessionArchived(sid, {
                ...(inspection.coldRevision === undefined ? {} : { revision: inspection.coldRevision }),
                eventCount: inspection.eventCount,
              }) === true
            if (!alreadyArchived) {
              const imported = personalMemory?.importEpisodicSessionEvents?.({
                sessionId: sid,
                channel: current.conversation.channel,
                events: inspection.coldEvents,
                ...(inspection.coldHeader?.origin === undefined ? {} : { origin: inspection.coldHeader.origin }),
                ...(inspection.coldHeader?.delegationDepth === undefined ? {} : { delegationDepth: inspection.coldHeader.delegationDepth }),
                ...(inspection.coldRevision === undefined ? {} : { revision: inspection.coldRevision }),
              })
              if (imported !== undefined) {
                capturedEpisodeIds = imported.episodeIds
              }
            }
          } catch (error) {
            this.context.logger.warn(
              `assistant-delivery: episodic cold import before rollover failed for ${this.sessionLogFingerprint(sid)}: ${String(error)}`,
            )
          }
        }
      }

      if (input.signal.aborted || !this.active || !this.acceptingAdmissions) {
        return { rolledOver: false, skippedReason: 'aborted' }
      }

      // Build compact zero-LLM verbatim continuity handoff unless reused from background prewarm.
      if (!usedPreparedHandoff && isOwner) {
        const canonical = this.deliveryStore.getCanonicalOwnerSessionBySessionId(sid)
        const fallbackSessionIds = canonical === undefined
          ? undefined
          : canonical.convergedFromSessions.slice(-4).reverse()
        const handoffReq = {
          sessionId: sid,
          ...(fallbackSessionIds === undefined || fallbackSessionIds.length === 0 ? {} : { fallbackSessionIds }),
          maxBytes: this.continuityConfig.handoffMaxBytes,
          maxTurns: this.continuityConfig.handoffMaxTurns,
        }
        try {
          if (typeof personalMemory?.buildEpisodicContinuityHandoff === 'function') {
            handoff = personalMemory.buildEpisodicContinuityHandoff(handoffReq)
          } else {
            handoff = personalMemory?.episodicRuntime?.()?.buildContinuityHandoff?.(handoffReq)
          }
        } catch (error) {
          this.context.logger.warn(
            `assistant-delivery: episodic handoff build failed for ${this.sessionLogFingerprint(sid)}: ${String(error)}`,
          )
        }
      }
      if (!usedPreparedHandoff && handoff === undefined && !skipOldSessionRead && inspection !== undefined) {
        const fallbackEvents = inspection.liveSession?.snapshotEvents() ?? inspection.coldEvents
        if (fallbackEvents !== undefined && fallbackEvents.length > 0) {
          handoff = buildFallbackContinuityHandoff({
            events: fallbackEvents,
            defaultChannel: current.conversation.channel,
            isOwner,
            episodeIds: capturedEpisodeIds,
            maxBytes: this.continuityConfig.handoffMaxBytes,
            maxTurns: this.continuityConfig.handoffMaxTurns,
          })
        }
      }

      if (handoff === undefined) {
        const carried = this.deliveryStore.getSessionContinuityHandoff(sid)
        if (carried !== undefined) {
          handoff = {
            text: carried.text,
            episodeIds: carried.episodeIds,
            includedTurnCount: carried.includedTurnCount,
            hasUntrusted: carried.hasUntrusted,
          }
        }
      }

      // Only after confirming threshold rollover and archiving history, evict an idle
      // NativeWebOwner handle (never disturbs active turns or below-threshold sessions),
      // then enforce full strict idle invariants before creating & committing g<N+1>.
      const webOwner = this.nativeWebOwner as { evictIdleSession?: (id: string) => Promise<boolean> } | undefined
      if (typeof webOwner?.evictIdleSession === 'function') {
        await webOwner.evictIdleSession(sid).catch(() => {})
      }
      const latest = this.deliveryStore.getActiveBinding(current.conversation)
      if (latest === undefined || latest.id !== current.id || latest.version !== current.version) {
        return { rolledOver: false, skippedReason: 'binding-changed' }
      }
      if (this.hasPendingRestartForContinuity()
        || this.isBindingSessionBusyInProcess(sid)) {
        return { rolledOver: false, skippedReason: 'busy-in-process' }
      }
      if (!this.deliveryStore.isSessionIdleForContinuity(sid, {
        ...(input.allowUnknownLease === undefined ? {} : { allowUnknownLease: input.allowUnknownLease }),
        ...(input.rebindInboxIds === undefined ? {} : { ignoreInboxIds: input.rebindInboxIds }),
        ...(input.rebindAllQueuedInbox === true ? { rebindAllQueuedInbox: true } : {}),
      })) {
        return { rolledOver: false, skippedReason: 'busy-in-store' }
      }

      const nextGeneration = this.deliveryStore.nextBindingGeneration(current.conversation)
      if (nextGeneration !== current.generation + 1) {
        return { rolledOver: false, skippedReason: 'generation-changed' }
      }

      const syntheticEnvelope: InboundEnvelope = {
        channel: current.conversation.channel,
        account: current.conversation.account,
        eventId: `continuity-rollover-${current.id}-g${nextGeneration}`,
        occurredAt: Date.now(),
        principal: current.principal,
        conversation: current.conversation,
        kind: 'command',
        text: '',
      }
      const created = await runtime.createSession({
        envelope: syntheticEnvelope,
        generation: nextGeneration,
        previous: current,
        signal: input.signal,
      })
      if (input.signal.aborted || !this.active || !this.acceptingAdmissions) {
        return { rolledOver: false, skippedReason: 'aborted' }
      }

      let rotated: ReturnType<DeliveryStore['rotateBindingForContinuity']>
      try {
        rotated = this.deliveryStore.rotateBindingForContinuity({
          bindingId: current.id,
          expectedVersion: current.version,
          sessionId: created.sessionId,
          ...(input.allowUnknownLease === undefined ? {} : { allowUnknownLease: input.allowUnknownLease }),
          ...(input.rebindInboxIds === undefined ? {} : { rebindInboxIds: input.rebindInboxIds }),
          ...(input.requeueReboundInboxIds === undefined ? {} : { requeueReboundInboxIds: input.requeueReboundInboxIds }),
          ...(input.rebindAllQueuedInbox === true ? { rebindAllQueuedInbox: true } : {}),
          ...(handoff === undefined ? {} : { continuityHandoff: handoff }),
        })
      } catch (error) {
        if (error instanceof DeliveryStoreError && (error.code === 'conflict' || error.code === 'version-conflict')) {
          return { rolledOver: false, skippedReason: 'commit-conflict' }
        }
        throw error
      }

      this.coldContinuityRevisionCache.delete(sid)
      this.pendingHandoffFlushSessions.delete(sid)
      this.preparedContinuityRollovers.delete(sid)
      if (this.ownsSession(rotated.binding.sessionId)) {
        this.pinCanonicalFrontConsciousness(rotated.binding.sessionId)
        const canonical = rotated.canonical ?? this.deliveryStore.getCanonicalOwnerSessionBySessionId(rotated.binding.sessionId)
        if (canonical !== undefined) {
          this.emitCanonicalSessionUpdated(canonical)
        }
      }

      const postWebOwner = this.nativeWebOwner as { evictIdleSession?: (id: string) => Promise<boolean> } | undefined
      if (typeof postWebOwner?.evictIdleSession === 'function') {
        await postWebOwner.evictIdleSession(sid).catch(() => {})
      }

      this.context.logger.info(
        `assistant-delivery: silent continuity rollover ${this.sessionLogFingerprint(sid)} -> ${this.sessionLogFingerprint(rotated.binding.sessionId)} `
        + `(gen ${current.generation} -> ${rotated.binding.generation}, reason=${input.reason}, `
        + `events=${inspection?.eventCount ?? 0}, bytes=${inspection?.estimatedBytes ?? 0}, `
        + `persistedBytes=${inspection?.persistedBytes ?? 0}, handoffTurns=${handoff?.includedTurnCount ?? 0})`,
      )

      return {
        rolledOver: true,
        previousSessionId: sid,
        nextSessionId: rotated.binding.sessionId,
        previousGeneration: current.generation,
        nextGeneration: rotated.binding.generation,
        handoffTurnCount: handoff?.includedTurnCount ?? 0,
        episodeIds: handoff?.episodeIds ?? capturedEpisodeIds,
        usedPreparedHandoff,
      }
    })().finally(() => {
      if (this.continuityRolloverFlights.get(sid) === run) {
        this.continuityRolloverFlights.delete(sid)
      }
      this.activeBindingRotations.delete(run)
    })

    this.continuityRolloverFlights.set(sid, run)
    this.activeBindingRotations.add(run)
    return await run
  }

  private clearSchedulerTimers(): void {
    if (this.timer !== undefined) clearInterval(this.timer)
    if (this.kickTickTimer !== undefined) clearTimeout(this.kickTickTimer)
    for (const batch of this.pendingCoalesceBatches.values()) {
      clearTimeout(batch.timer)
    }
    this.pendingCoalesceBatches.clear()
    this.steeringSessions.clear()
    if (this.modelSelectionRetryTimer !== undefined) clearTimeout(this.modelSelectionRetryTimer)
    if (this.workflowTraceRetryTimer !== undefined) clearTimeout(this.workflowTraceRetryTimer)
    if (this.preferenceProjectionRetryTimer !== undefined) clearTimeout(this.preferenceProjectionRetryTimer)
    this.timer = undefined
    this.kickTickTimer = undefined
    this.tickPending = false
    this.modelSelectionRetryTimer = undefined
    this.workflowTraceRetryTimer = undefined
    this.preferenceProjectionRetryTimer = undefined
  }

  private async stopInternal(): Promise<void> {
    this.clearSchedulerTimers()
    this.cancelModelSelectionWaiters()
    this.inboundAdmissionRecoveryController.abort(new Error('assistant-delivery is stopping'))
    this.restartController.abort(new Error('assistant-delivery is stopping'))
    this.handbackWakeController.abort(new Error('assistant-delivery is stopping'))
    this.convergeController.abort(new Error('assistant-delivery is stopping'))
    this.continuityController.abort(new Error('assistant-delivery is stopping'))
    this.pendingHandbackWakes.clear()
    this.handbackRetryCounts.clear()
    const admissionRecovery = this.inboundAdmissionRecoveryFlight === undefined
      ? undefined
      : Promise.race([
          this.inboundAdmissionRecoveryFlight,
          new Promise<void>(resolve => {
            const timeout = setTimeout(resolve, Math.max(1, Math.floor(this.config.leaseMs / 3)))
            timeout.unref?.()
          }),
        ])
    const tickDrain = this.tickFlight === undefined
      ? undefined
      : Promise.race([
          this.tickFlight.catch(() => {}),
          new Promise<void>(resolve => {
            const timeout = setTimeout(resolve, Math.max(1, Math.floor(this.config.leaseMs / 3)))
            timeout.unref?.()
          }),
        ])
    const handbackDrain = this.handbackWakeFlights.size === 0
      ? undefined
      : Promise.race([
          Promise.allSettled(this.handbackWakeFlights).then(() => {}),
          new Promise<void>(resolve => {
            const timeout = setTimeout(resolve, Math.max(1, Math.floor(this.config.leaseMs / 3)))
            timeout.unref?.()
          }),
        ])
    const convergeDrain = this.convergeFlights.size === 0
      ? undefined
      : Promise.race([
          Promise.allSettled(this.convergeFlights.values()).then(() => {}),
          new Promise<void>(resolve => {
            const timeout = setTimeout(resolve, Math.max(1, Math.floor(this.config.leaseMs / 3)))
            timeout.unref?.()
          }),
        ])
    const continuityDrain = this.continuityRolloverFlights.size === 0
      && this.continuityPrewarmFlights.size === 0
      && this.continuityBackgroundFlights.size === 0
      ? undefined
      : Promise.race([
          Promise.allSettled([
            ...Array.from(this.continuityRolloverFlights.values()),
            ...Array.from(this.continuityPrewarmFlights.values()),
            ...Array.from(this.continuityBackgroundFlights),
          ]).then(() => {}),
          new Promise<void>(resolve => {
            const timeout = setTimeout(resolve, Math.max(1, Math.floor(this.config.leaseMs / 3)))
            timeout.unref?.()
          }),
        ])
    const reloadCode = this.reloadInterruptionCode ?? 'service-reload-interrupted'
    await Promise.all([
      tickDrain,
      handbackDrain,
      convergeDrain,
      continuityDrain,
      this.inbound.stop(reloadCode),
      this.outbound.stop(),
      admissionRecovery,
      this.modelSelectionFlight,
      this.presentationFlight,
      this.preferenceProjectionFlight,
      this.naturalObjectiveFlight,
      this.workItemFeedbackFlight,
      this.workflowTraceFlight,
      this.restartFlight,
    ])
  }

  private drainPreferenceProjections(): Promise<void> {
    if (this.preferenceProjectionRetryTimer !== undefined) {
      clearTimeout(this.preferenceProjectionRetryTimer)
      this.preferenceProjectionRetryTimer = undefined
    }
    if (this.preferenceProjectionFlight !== undefined) return this.preferenceProjectionFlight
    const flight = this.runPreferenceProjection()
      .finally(() => {
        if (this.preferenceProjectionFlight === flight) this.preferenceProjectionFlight = undefined
      })
    this.preferenceProjectionFlight = flight
    return flight
  }

  private async runPreferenceProjection(): Promise<void> {
    const sink = this.preferenceFeedbackSink
    if (sink === undefined) return
    let attempted = 0
    while (attempted < 100) {
      const entries = this.deliveryStore.listPendingPreferenceProjections(100 - attempted)
      if (entries.length === 0) break
      for (const entry of entries) {
        if (!this.active || this.preferenceFeedbackSink?.token !== sink.token) return
        attempted += 1
        try {
          if (sink.registration.appendSynchronously !== undefined) {
            this.deliveryStore.projectPreferenceProjectionUnderOwnerFence(entry, current => {
              if (!this.active || this.preferenceFeedbackSink?.token !== sink.token
                || !registrationOwnedByPreference(sink.registration)) {
                throw Object.assign(new Error('stale Preference projection registration'), {
                  code: 'stale-registration',
                })
              }
              const receipts = sink.registration.appendSynchronously!(current.events)
              validatePreferenceProjectionReceipts(receipts, current.events)
            })
          } else {
            // Rolling-upgrade fallback. It still rechecks immediately before
            // sink I/O; current in-process Preference registrations use the
            // synchronous path above to close the remaining check/use window.
            if (!this.deliveryStore.preferenceProjectionHasCurrentOwner(entry)) continue
            const receipts = await Promise.resolve(sink.registration.append(entry.events))
            validatePreferenceProjectionReceipts(receipts, entry.events)
            if (!this.active || this.preferenceFeedbackSink?.token !== sink.token) return
            this.deliveryStore.completePreferenceProjection({
              batchKey: entry.batchKey,
              payloadDigest: entry.payloadDigest,
            })
          }
        } catch (error) {
          if (!this.active || this.preferenceFeedbackSink?.token !== sink.token) return
          const now = Date.now()
          const retryAt = now + Math.min(
            this.config.retryMaxMs,
            this.config.retryBaseMs * (2 ** Math.min(30, entry.attemptCount)),
          )
          const code = typeof error === 'object' && error !== null && 'code' in error
            && typeof (error as { code?: unknown }).code === 'string'
            ? `sink-${(error as { code: string }).code}`.slice(0, 64)
            : 'sink-projection-failed'
          this.deliveryStore.deferPreferenceProjection({
            batchKey: entry.batchKey,
            payloadDigest: entry.payloadDigest,
            now,
            retryAt,
            failureCode: /^[A-Za-z0-9][A-Za-z0-9._:-]{0,63}$/u.test(code)
              ? code
              : 'sink-projection-failed',
          })
        }
      }
    }
    const nextRetryAt = this.deliveryStore.nextPreferenceProjectionAttemptAt()
    if (nextRetryAt !== undefined && this.preferenceFeedbackSink?.token === sink.token
      && this.preferenceProjectionRetryTimer === undefined) {
      this.preferenceProjectionRetryTimer = setTimeout(() => {
        this.preferenceProjectionRetryTimer = undefined
        if (this.active) void this.drainPreferenceProjections().catch(() => {})
      }, Math.max(1, Math.min(2_147_483_647, nextRetryAt - Date.now())))
      this.preferenceProjectionRetryTimer.unref?.()
    }
  }

  /** Host test/operator seam: project due trace revisions without waiting for the scheduler. */
  projectWorkflowTraces(): Promise<void> {
    this.assertActive()
    return this.drainWorkflowTraces()
  }

  private drainWorkflowTraces(): Promise<void> {
    if (this.workflowTraceRetryTimer !== undefined) {
      clearTimeout(this.workflowTraceRetryTimer)
      this.workflowTraceRetryTimer = undefined
    }
    if (this.workflowTraceFlight !== undefined) return this.workflowTraceFlight
    const flight = this.runWorkflowTraceProjection()
      .finally(() => { if (this.workflowTraceFlight === flight) this.workflowTraceFlight = undefined })
    this.workflowTraceFlight = flight
    return flight
  }

  private async runWorkflowTraceProjection(): Promise<void> {
    const registration = this.workflowTraceSink
    if (registration === undefined) return
    const entries = this.deliveryStore.listPendingWorkflowTraceRevisions(100)
    let nextRetryAt: number | undefined
    for (const entry of entries) {
      if (!this.active || this.workflowTraceSink?.token !== registration.token) return
      try {
        const candidate = await Promise.resolve(
          registration.sink.projectWorkflowTraceRevision(entry.revision),
        )
        validateWorkflowTraceProjectionReceipt(candidate, entry.revision)
        if (!this.active || this.workflowTraceSink?.token !== registration.token) return
        this.deliveryStore.completeWorkflowTraceRevision({
          subjectRef: entry.revision.subjectRef,
          version: entry.revision.version,
          digest: entry.revision.digest,
        })
      } catch (error) {
        if (!this.active || this.workflowTraceSink?.token !== registration.token) return
        const now = Date.now()
        const retryDelay = Math.min(
          this.config.retryMaxMs,
          this.config.retryBaseMs * (2 ** Math.min(30, entry.attemptCount)),
        )
        const retryAt = now + retryDelay
        const code = typeof error === 'object' && error !== null && 'code' in error
          && typeof (error as { code?: unknown }).code === 'string'
          ? `sink-${(error as { code: string }).code}`.slice(0, 64)
          : 'sink-projection-failed'
        this.deliveryStore.deferWorkflowTraceRevision({
          subjectRef: entry.revision.subjectRef,
          version: entry.revision.version,
          digest: entry.revision.digest,
          now,
          retryAt,
          failureCode: /^[A-Za-z0-9][A-Za-z0-9._:-]{0,63}$/u.test(code)
            ? code
            : 'sink-projection-failed',
        })
        nextRetryAt = Math.min(nextRetryAt ?? retryAt, retryAt)
      }
    }
    if (nextRetryAt !== undefined && this.workflowTraceSink?.token === registration.token
      && this.workflowTraceRetryTimer === undefined) {
      this.workflowTraceRetryTimer = setTimeout(() => {
        this.workflowTraceRetryTimer = undefined
        if (this.active) void this.drainWorkflowTraces()
      }, Math.max(1, Math.min(2_147_483_647, nextRetryAt - Date.now())))
      this.workflowTraceRetryTimer.unref?.()
    }
  }

  private resolveModelSelectionWaiters(
    operationId: string,
    result: ModelSelectionTerminalResult,
  ): void {
    const waiters = this.modelSelectionWaiters.get(operationId)
    if (waiters === undefined) return
    for (const waiter of waiters) waiter.resolve(result)
  }

  private cancelModelSelectionWaiters(): void {
    for (const waiters of this.modelSelectionWaiters.values()) {
      for (const waiter of waiters) waiter.resolve(undefined)
    }
  }

  private drainApprovalDispatches(): void {
    if (!this.active) return
    const cursor = this.deliveryStore.getApprovalDispatchCursor()
    const dispatches = this.policy.listPendingApprovalDispatches(100, cursor.after)
    for (const dispatch of dispatches) {
      try {
        if (dispatch.routeVersion !== 2) continue
        this.enqueueApproval({
          route: {
            routeVersion: 2,
            sourceId: dispatch.sourceId,
            bindingId: dispatch.bindingId,
            bindingVersion: dispatch.bindingVersion,
            bindingGeneration: dispatch.bindingGeneration,
            workspace: dispatch.workspace,
            principal: dispatch.principal,
            principalRecordId: dispatch.principalRecordId,
            principalVersion: dispatch.principalVersion,
          },
          idempotencyKey: `approval-card:${dispatch.proposalId}`,
          text: dispatch.diff,
          approval: {
            operationId: `approval:${dispatch.proposalId}`,
            proposalId: dispatch.proposalId,
            expectedVersion: dispatch.proposalVersion,
            expiresAt: dispatch.expiresAt,
            title: dispatch.summary,
            diffHash: dispatch.diffHash,
          },
        })
        this.policy.markApprovalDispatchEnqueued(dispatch.proposalId, dispatch.version)
      } catch {
        // One invalid/revoked route must not starve later durable dispatches.
      }
    }
    const last = dispatches.at(-1)
    const after = dispatches.length === 100 && last !== undefined
      ? { createdAt: last.createdAt, proposalId: last.proposalId }
      : undefined
    if (after === undefined && cursor.after === undefined) return
    try {
      this.deliveryStore.advanceApprovalDispatchCursor({ expectedVersion: cursor.version,
        ...(after === undefined ? {} : { after }) })
    } catch (error) {
      // Another Host sharing the same durable Delivery DB won the scan fence.
      if (error instanceof DeliveryStoreError && error.code === 'stale-fence') return
      throw error
    }
  }

  private drainDeliveryPresentations(): Promise<void> {
    if (this.presentationFlight !== undefined) return this.presentationFlight
    const flight = this.runDeliveryPresentations()
      .finally(() => { if (this.presentationFlight === flight) this.presentationFlight = undefined })
    this.presentationFlight = flight
    return flight
  }

  private async runDeliveryPresentations(): Promise<void> {
    const attemptedPresentationKeys: string[] = []
    for (let index = 0; index < this.config.maxConcurrency; index += 1) {
      const claimed = this.deliveryStore.claimDeliveryPresentation({
        ownerId: this.ownerId,
        leaseMs: this.config.leaseMs,
        excludePresentationKeys: attemptedPresentationKeys,
      })
      if (claimed === undefined) return
      const { presentation, fencingToken } = claimed
      attemptedPresentationKeys.push(presentation.presentationKey)
      const original = this.deliveryStore.getOutboxByIdempotencyKey(
        presentation.originalOutboxIdempotencyKey,
      )
      const finishFailure = (failureCode: string, terminal = false) => {
        // Presentation is a projection of an already-authoritative terminal
        // domain receipt. A transient provider failure must never turn that
        // receipt into a permanent lie simply because the normal message-send
        // retry budget was exhausted. Only an immutable original or revoked
        // authority can terminally fence the projection.
        const outcome = terminal ? 'dead' as const : 'retry_wait' as const
        const retryDelay = Math.min(
          this.config.retryMaxMs,
          this.config.retryBaseMs * (2 ** Math.min(30, Math.max(0, presentation.attemptCount - 1))),
        )
        try {
          this.deliveryStore.finishDeliveryPresentation({
            presentationKey: presentation.presentationKey,
            revision: presentation.revision,
            ownerId: this.ownerId,
            fencingToken,
            outcome,
            failureCode,
            ...(outcome === 'retry_wait' ? { nextAttemptAt: Date.now() + retryDelay } : {}),
          })
        } catch (error) {
          // A newer desired revision superseded this provider attempt. Its
          // pending row is authoritative and must not be overwritten by the
          // older completion.
          if (error instanceof DeliveryStoreError && error.code === 'stale-fence') return
          throw error
        }
      }
      if (original === undefined) {
        // Tool approval cards (`tool-proposal:<id>:v1`) are only created synchronously on
        // `created`. When card dispatch failed (e.g. policy denial) or had no route, no
        // original outbox row will ever appear; terminate instead of spinning forever.
        if (presentation.originalOutboxIdempotencyKey.startsWith('tool-proposal:')) {
          finishFailure('original-message-not-created', true)
          continue
        }
        // The domain can settle before the Policy dispatch scanner creates the
        // card. Preserve the desired state without exhausting retries.
        this.deliveryStore.finishDeliveryPresentation({
          presentationKey: presentation.presentationKey,
          revision: presentation.revision,
          ownerId: this.ownerId,
          fencingToken,
          outcome: 'retry_wait',
          failureCode: 'original-message-not-created',
          nextAttemptAt: Date.now() + this.config.retryBaseMs,
        })
        continue
      }
      if (original.status === 'dead') {
        finishFailure('original-message-dead', true)
        continue
      }
      if (original.providerMessageId === undefined) {
        this.deliveryStore.finishDeliveryPresentation({
          presentationKey: presentation.presentationKey,
          revision: presentation.revision,
          ownerId: this.ownerId,
          fencingToken,
          outcome: 'retry_wait',
          failureCode: 'original-provider-message-pending',
          nextAttemptAt: Date.now() + this.config.retryBaseMs,
        })
        continue
      }
      if (presentation.presentation.kind === 'automation-incident') {
        const route = this.deliveryStore.validatePresentationOwnerRoute(original, this.ownerRouteGuard)
        if (route.kind === 'deferred') {
          finishFailure(route.failureCode)
          continue
        }
        if (route.kind !== 'authorized') {
          finishFailure(route.kind === 'denied'
            ? route.failureCode
            : 'presentation-owner-route-required', true)
          continue
        }
      } else {
        const binding = this.deliveryStore.getBinding(original.intent.bindingId)
        const principal = binding === undefined ? undefined : this.deliveryStore.getPrincipal(binding.principal)
        if (binding?.status !== 'active' || principal?.status !== 'active' || principal.role !== 'owner') {
          finishFailure('presentation-route-revoked', true)
          continue
        }
      }
      const adapter = this.registry.get(
        original.intent.target.conversation.channel,
        original.intent.target.conversation.account,
      )
      if (adapter?.updatePresentation === undefined) {
        finishFailure('presentation-adapter-unavailable')
        continue
      }
      const controller = new AbortController()
      const timeout = setTimeout(
        () => controller.abort(new Error('delivery presentation lease elapsed')),
        this.config.leaseMs,
      )
      timeout.unref?.()
      let updateError: unknown
      try {
        await adapter.updatePresentation(
          original.providerMessageId,
          presentation.presentation,
          controller.signal,
        )
      } catch (error) {
        updateError = error
      } finally {
        clearTimeout(timeout)
      }
      if (updateError !== undefined) {
        const code = updateError instanceof Error
          ? `presentation-${updateError.name.normalize('NFC').toLowerCase().replaceAll(/[^a-z0-9]+/gu, '-').slice(0, 80)}`
          : 'presentation-unknown-error'
        finishFailure(code)
        continue
      }
      try {
        this.deliveryStore.finishDeliveryPresentation({
          presentationKey: presentation.presentationKey,
          revision: presentation.revision,
          ownerId: this.ownerId,
          fencingToken,
          outcome: 'presented',
          providerMessageId: original.providerMessageId,
        })
      } catch (error) {
        if (!(error instanceof DeliveryStoreError) || error.code !== 'stale-fence') throw error
      }
    }
  }

  private drainModelSelectionSettlements(): Promise<void> {
    if (this.modelSelectionRetryTimer !== undefined) {
      clearTimeout(this.modelSelectionRetryTimer)
      this.modelSelectionRetryTimer = undefined
    }
    if (this.modelSelectionFlight !== undefined) {
      return this.modelSelectionFlight.then(() => this.drainModelSelectionSettlements())
    }
    const flight = this.runModelSelectionSettlements()
      .finally(() => { if (this.modelSelectionFlight === flight) this.modelSelectionFlight = undefined })
    this.modelSelectionFlight = flight
    return flight
  }

  private async runModelSelectionSettlements(): Promise<void> {
    const llm = this.ctx.get('llm')
    if (llm === undefined) return
    while (this.active) {
      const claims = this.deliveryStore.claimModelSelectionSettlements({
        ownerId: this.ownerId,
        leaseMs: this.config.leaseMs,
        limit: this.config.maxConcurrency,
      })
      if (claims.length === 0) {
        const next = this.deliveryStore.nextModelSelectionClaimAt()
        if (next !== undefined && this.modelSelectionRetryTimer === undefined) {
          const delay = Math.max(1, Math.min(2_147_483_647, next - Date.now()))
          this.modelSelectionRetryTimer = setTimeout(() => {
            this.modelSelectionRetryTimer = undefined
            if (this.active) void this.drainModelSelectionSettlements().catch(() => {})
          }, delay)
          this.modelSelectionRetryTimer.unref?.()
        }
        return
      }
      await Promise.allSettled(claims.map(async claim => {
        const finishWithoutReply = (result: ModelSelectionTerminalResult) => {
          const completed = this.deliveryStore.completeModelSelectionSettlement({
            operationId: claim.operationId,
            payloadHash: claim.payloadHash,
            result,
            ownerId: this.ownerId,
            fencingToken: claim.fencingToken,
          }) as ModelSelectionTerminalResult
          this.resolveModelSelectionWaiters(claim.operationId, completed)
          return completed
        }
        const payload = claim.payload
        if (!isModelSelectionPayload(payload) || payload.bindingId !== claim.bindingId) {
          finishWithoutReply({ status: 'rejected', reason: 'authorization-revoked' })
          return
        }
        const ownsBinding = (binding: ConversationBinding | undefined): binding is ConversationBinding => {
          const principal = this.deliveryStore.getPrincipal(payload.principal)
          return binding?.status === 'active'
            && principal?.status === 'active'
            && binding.conversation.chat === payload.callbackChatId
            && JSON.stringify(binding.principal) === JSON.stringify(principal.principal)
        }
        // The callback claim already consumed any authorization budget. Workers
        // re-evaluate current rules/emergency-stop without charging it again.
        const authorized = (binding: ConversationBinding) => this.policy.evaluate({
          subject: { kind: 'external', id: externalPrincipalId(payload.principal) },
          action: 'ingest',
          resource: { kind: 'message', id: `model-selection:${binding.id}` },
          context: { initiator: 'external' },
        }).effect === 'allow'
        const target: ModelPickerTarget = payload.target ?? 'front'
        const complete = (
          binding: ConversationBinding,
          result: ModelSelectionTerminalResult,
          text: string,
          selection?: ModelRouteRef,
        ) => {
          const reply = (content: string) => ({
            idempotencyKey: `model-selection:${payload.callbackEventId}:reply`,
            bindingId: binding.id,
            target: { conversation: binding.conversation, principal: binding.principal },
            text: content,
            format: 'plain' as const,
          })
          const superseded: ModelSelectionResult = { status: 'rejected', reason: 'selection-superseded' }
          const completed = this.deliveryStore.completeModelSelectionSettlement({
            operationId: claim.operationId,
            payloadHash: claim.payloadHash,
            result,
            ...(selection === undefined ? {} : { selection: { conversation: binding.conversation, route: selection, target } }),
            reply: reply(text),
            superseded: {
              result: superseded,
              reply: reply('该模型选择已被更晚的操作取代，未更改当前模型。'),
            },
            ownerId: this.ownerId,
            fencingToken: claim.fencingToken,
          }) as ModelSelectionTerminalResult
          this.resolveModelSelectionWaiters(claim.operationId, completed)
          return completed
        }
        const initialBinding = this.deliveryStore.getBinding(claim.bindingId)
        if (!ownsBinding(initialBinding) || !authorized(initialBinding)) {
          finishWithoutReply({ status: 'rejected', reason: 'authorization-revoked' })
          return
        }
        if (payload.provider !== payload.modelProvider) {
          complete(initialBinding, { status: 'rejected', reason: 'provider-model-mismatch' },
            `分组 ${payload.provider} 与模型 ${payload.modelProvider}/${payload.model} 不匹配，请重新发送 /model。`)
          return
        }
        if (!llm.listProviders().some(provider => provider.id === payload.provider)) {
          complete(initialBinding, { status: 'rejected', reason: 'provider-unavailable' },
            `模型分组 ${payload.provider} 当前不可用，请重新发送 /model。`)
          return
        }
        let leaseLost = false
        const renewLease = () => {
          try {
            if (!this.deliveryStore.renewModelSelectionSettlement({
              operationId: claim.operationId,
              ownerId: this.ownerId,
              fencingToken: claim.fencingToken,
              leaseMs: this.config.leaseMs,
            })) leaseLost = true
          } catch {
            leaseLost = true
          }
        }
        const heartbeat = setInterval(renewLease, Math.max(1, Math.floor(this.config.leaseMs / 3)))
        heartbeat.unref?.()
        const resolveController = new AbortController()
        let resolveTimeout: ReturnType<typeof setTimeout> | undefined
        const deadline = new Promise<never>((_resolve, reject) => {
          resolveTimeout = setTimeout(() => {
            const error = new Error('model selection resolution timed out')
            resolveController.abort(error)
            reject(error)
          }, this.config.leaseMs)
        })
        let resolved: Awaited<ReturnType<typeof llm.resolveModelInfo>> | undefined
        try {
          const initial = await Promise.race([
            llm.resolveModelInfo(payload.provider, payload.model, resolveController.signal),
            deadline,
          ])
          if (payload.reasoningEffort !== null
            && !initial.reasoning?.efforts.some(effort => String(effort.id) === payload.reasoningEffort)) {
            await Promise.race([
              llm.listModels(payload.provider).then(() => undefined, () => undefined),
              deadline,
            ])
            resolved = await Promise.race([
              llm.resolveModelInfo(payload.provider, payload.model, resolveController.signal),
              deadline,
            ])
          } else {
            resolved = initial
          }
        } catch {
          // Model availability is persisted below, after refreshing authority.
        } finally {
          if (resolveTimeout !== undefined) clearTimeout(resolveTimeout)
          clearInterval(heartbeat)
        }
        renewLease()
        if (leaseLost) return
        const binding = this.deliveryStore.getBinding(claim.bindingId)
        if (!ownsBinding(binding)) {
          finishWithoutReply({ status: 'rejected', reason: 'authorization-revoked' })
          return
        }
        if (!authorized(binding)) {
          finishWithoutReply({ status: 'rejected', reason: 'authorization-revoked' })
          return
        }
        if (resolved === undefined) {
          complete(binding, { status: 'rejected', reason: 'model-unavailable' },
            `模型 ${payload.provider}/${payload.model} 当前不可用，请重新发送 /model。`)
          return
        }
        if (payload.reasoningEffort !== null
          && !resolved.reasoning?.efforts.some(effort => String(effort.id) === payload.reasoningEffort)) {
          complete(binding, { status: 'rejected', reason: 'invalid-effort' },
            `模型 ${payload.provider}/${payload.model} 不支持 effort “${payload.reasoningEffort}”，请重新发送 /model。`)
          return
        }
        const selection: ModelRouteRef = {
          provider: payload.provider,
          model: payload.model,
          ...(payload.reasoningEffort === null ? {} : { reasoningEffort: payload.reasoningEffort }),
        }
        const effortSuffix = payload.reasoningEffort === null
          ? '，effort：默认'
          : `，effort：${payload.reasoningEffort}`
        const confirmationText = target === 'worker'
          ? `已将后台 Worker 模型切换为 ${payload.provider}/${payload.model}${effortSuffix}。后续新派发的工单将冻结使用该模型，在途工单不受影响。`
          : `已切换到 ${payload.provider}/${payload.model}${effortSuffix}。下一条消息起生效，上下文保留。`
        complete(binding, { status: 'selected', selection }, confirmationText, selection)
      }))
    }
  }

  private assertActive(): void {
    if (!this.active) throw new AssistantDeliveryError('disposed', 'assistant-delivery service is disposed')
  }
}

export const Config = AssistantDeliveryService.Config
