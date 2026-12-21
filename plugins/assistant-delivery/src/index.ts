import type { Context } from '@deepseek-ai/cordis'
import { DeliveryAdapterRegistryStoppedError } from './coordinator.js'
import { AssistantDeliveryService, Config, isTrustedDeliveryPreferenceProducer, normalizeForegroundToolArguments, ownerNotificationReplyProtocol, ownerNotificationWithdrawalProtocol } from './service.js'
import { version } from './version.js'

export const name = 'dsh-ray-assistant-delivery'
export { AssistantDeliveryService, Config, DeliveryAdapterRegistryStoppedError, isTrustedDeliveryPreferenceProducer, normalizeForegroundToolArguments, ownerNotificationReplyProtocol, ownerNotificationWithdrawalProtocol, version }
export type {
  CanonicalOwnerSession,
  CommitOwnerAnchoredWorkflowTraceServiceResult,
  DeliveryInboundRuntime,
  OwnerForegroundLearningTask,
  OwnerNotificationReply,
  OwnerNotificationReplyBinding,
  OwnerNotificationReplyInput,
  OwnerNotificationReplyOutcome,
  OwnerNotificationWithdrawal,
  OwnerNotificationWithdrawalBinding,
} from './service.js'
export type { ForegroundExecution } from './acceptance.js'
export type { ForegroundTerminationObservation } from './foreground-termination.js'
export type { ForegroundTaskIdentity, ForegroundTaskObservationRegistration, ForegroundToolCallAttestation, ForegroundToolInputPage, OwnerForegroundToolInput } from './foreground-observation.js'
export type {
  DeliveryGoalWakeInput, DeliveryGoalWakeResult, OwnerGoalOutcomeFeedbackLocator,
  OwnerGoalOutcomeFeedbackProof, OwnerGoalOutcomeFeedbackTarget,
} from './goal-wake-types.js'
export * from './types.js'
export type {
  RayWorkerTicketEventKind,
  RayWorkerTicketPriority,
  RayWorkerTicketSnapshot,
  RayWorkerTicketStatus,
} from './ray-worker-runtime.js'
export * from './operator.js'
export { ReplyReplayBlockedError, replyReplayInputDigest, replyReplayBlockContract } from './reply-replay.js'
export type { ReplyReplayBlockConfig, ReplyReplayBlockHandle, ReplyReplayBlockSnapshot, ReplyReplayBlockedAttempt } from './reply-replay.js'
export * from './learning-command.js'
export * from './command-catalog.js'
export type {
  ContinuityHandoffPayload,
  ContinuityRolloverOutcome,
  ContinuityRolloverReason,
  PreparedContinuityRollover,
  SessionContinuityConfig,
} from './session-continuity.js'
export { externalPrincipalId, ownerRouteAuthorityHash } from './canonical.js'
export { deliverySchemaVersion } from './sqlite.js'
export {
  IN_PROCESS_RELOAD_DENYLIST,
  computeInProcessArtifactDigest,
  computeInProcessPatchDigest,
  createInProcessReloadRuntime,
  stageInProcessArtifact,
} from './in-process-reload-runtime.js'
export type {
  InProcessReloadArtifactSpec,
  InProcessReloadMode,
  InProcessReloadRuntime, InProcessReloadRuntimeActivationInput, InProcessReloadRuntimeActivationResult,
  InProcessReloadRuntimeOptions, InProcessReloadRuntimeProbe, InProcessReloadRuntimeRollbackInput,
  InProcessReloadRuntimeRollbackResult, InProcessReloadRuntimeTarget,
  StageInProcessArtifactResult,
} from './in-process-reload-runtime.js'
export type { InProcessReloadServiceConfig } from './service.js'
export {
  ActiveLarkOwnerBindingsSnapshotError, activeLarkOwnerBindingsSnapshotProtocol,
  inspectActiveLarkOwnerBindingsLocally, inspectActiveWebOwnerBindingLocally,
  listActiveIdleWebOwnerBindingsLocally, inspectRevokedOwnerRouteLocally, revokedOwnerRouteSnapshotProtocol,
} from './operator-snapshot.js'
export type {
  ActiveIdleWebOwnerBindingsInspection, ActiveLarkOwnerBinding, ActiveLarkOwnerBindingsQuery,
  ActiveLarkOwnerBindingsSnapshot, ActiveLarkOwnerBindingsSnapshotErrorCode,
  ActiveWebOwnerBindingInspection, ActiveWebOwnerBindingQuery, ActiveWebOwnerBindingSnapshot,
  DeliveryOperatorFileIdentity, RevokedOwnerRouteQuery, RevokedOwnerRouteSnapshot,
} from './operator-snapshot.js'

export function apply(ctx: Context, config: import('./service.js').Config): void {
  new AssistantDeliveryService(ctx, config)
}

export default AssistantDeliveryService

export type { NativeWebNotice, NativeWebOwnerAccess, NativeWebOwnerConfig, NativeWebNoticeAckStatus, NativeWebNoticeStatus } from './native-web-owner.js'

export type { WorkItemReportTarget, WorkItemReplySource, WorkItemReplyConsumerRegistration, WorkItemReplyReadInput, WorkItemReplyListInput } from './work-item-replies.js'
export { WorkItemReplyCancelledError } from './work-item-replies.js'
export { assessAttention, assessAttentionSplit, attentionAttachmentSummaryGraphemes, attentionAttachmentSummaryWords, attentionAuditReasons, attentionGraphemeCaps, attentionOverCap, attentionSplitWindowMs, attentionWordCaps, convertOverCapAttention, countAttentionWords, defaultAttentionPurpose, measureAttentionText, NOTIFICATION_OUTCOME_FACTS_PROTOCOL } from './attention.js'
export type { AttentionAssessment, AttentionAuditEntry, AttentionAuditReason, AttentionEnvelope, AttentionLane, AttentionLedgerView, AttentionPurpose, AttentionPurposeSource, AttentionQuestion, AttentionSplitVerdict, AttentionTextMeasure, AttentionVerdict, NotificationOutcomeFact } from './attention.js'
export { ProgressAttentionAudit, progressAttentionText } from './progress-attention.js'
export { AttentionRejectedError } from './service.js'
export { AttentionRejectionLog, attentionEnforcedPurposeReasons, attentionEnforcementOnlyReasons, attentionEnforcementReasons } from './attention-enforcement.js'
export type { AttentionRejectionEntry, AttentionRejectionPage, AttentionRejectionReason } from './attention-enforcement.js'
export type { ProgressAttentionAuditEntry, ProgressAttentionAuditPage } from './progress-attention.js'

export type { OwnerWorkItemLearningTask, OwnerLearningSourceExpectation, OwnerLearningSourceSnapshot, OwnerWorkItemLearningSourceExpectation, OwnerWorkItemLearningTaskFenceInput } from './work-item-feedback.js'

export type { EngineeringReportRef, EngineeringNode, EngineeringRootInput, EngineeringContinuationInput, WorkItemEngineeringMaterial, OwnerWorkItemEngineeringManifest, OwnerWorkItemEngineeringContextLocator, OwnerWorkItemEngineeringContextExpectation, OwnerWorkItemEngineeringContextReadInput, OwnerWorkItemEngineeringContextPage, OwnerWorkItemEngineeringContext, OwnerWorkItemEngineeringContextSource } from './work-item-engineering-context.js'
export {
  isOwnerUpdateSlashAttempt,
  OWNER_UPDATE_USAGE,
  parseConfigDeliveryCommand,
  parseOwnerSelfIterationCommand,
  parseOwnerVersionQuery,
  type ConfigCommandCategory,
  type OwnerSelfIterationAction,
  type OwnerVersionQueryKind,
  type ParsedConfigDeliveryCommand,
  type ParsedOwnerSelfIterationCommand,
  type ParsedOwnerVersionQuery,
} from './session-commands.js'
export {
  isAllowedConfigField,
  isExcludedConfigTarget,
  redactConfigSecret,
} from './config-control.js'
export {
  collectDeliveryVersionReport,
  formatAssistantVersionSummary,
  type AssistantVersionPluginEntry,
  type AssistantVersionReport,
} from './version-query.js'
export type {
  OwnerSelfIterationControlHandler,
  OwnerSelfIterationControlRequest,
  OwnerSelfIterationControlResult,
} from './service.js'
export {
  installDiagnosticStderrExporter,
  redactDiagnosticSecrets,
  type DiagnosticStderrExporterOptions,
} from './stderr-logger.js'
export {
  CLASSIFIED_AGENT_TURN_FAILURE_CODES,
  INTERRUPTED_INBOX_NOTICE_FAILURE_CODES,
  RELOAD_INTERRUPTION_FAILURE_CODES,
  classifyMidTurnFailure,
  interruptedTurnNoticeForFailureCode,
  isClassifiedAgentTurnFailureCode,
  isNotifiableInterruptedFailureCode,
  isReloadInterruptionFailureCode,
  redactOwnerVisibleDiagnostic,
  summarizeTurnToolMutations,
  type ClassifiedAgentTurnFailureCode,
  type InterruptedInboxNoticeFailureCode,
  type InterruptedTurnMutationState,
  type InterruptedTurnMutationSummary,
  type ReloadInterruptionFailureCode,
} from './interrupted-notices.js'
