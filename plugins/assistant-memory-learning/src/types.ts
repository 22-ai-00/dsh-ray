import type { MemoryLearningOwner, MemoryLearningReviewRequest } from '@dsh-ray/assistant-growth-contract'
import type { OwnerForegroundTaskSourceCursor } from '@dsh-ray/assistant-delivery'
import type { MemoryKnowledge } from '@dsh-ray/personal-memory'

export interface LearningModel { provider: string; model: string; reasoningEffort?: string }
export interface LearningConfig {
  databasePath: string
  authorityId: string
  owner: MemoryLearningOwner
  expiresAt?: number
  maxExtractions: number
  maxPending: number
  lookbackMs: number
  policy: string
  maxInputBytes: number
  maxOutputTokens: number
  timeoutMs: number
  budgetId: string
  budgetAmount: number
  scanBudgetId: string
  scanBudgetAmount: number
  reviewAuthorityId: string
  reviewAuthorityDigest: string
  adoptionAuthorityId: string
  adoptionGrantDigest: string
  workItemExperiences?: boolean
  model?: LearningModel
}
export type LearningConfigInput = Pick<LearningConfig,
  'databasePath' | 'authorityId' | 'owner' | 'budgetId' | 'scanBudgetId'
  | 'reviewAuthorityId' | 'reviewAuthorityDigest' | 'adoptionAuthorityId' | 'adoptionGrantDigest'>
  & Partial<Pick<LearningConfig,
    'expiresAt' | 'maxExtractions' | 'maxPending' | 'lookbackMs' | 'policy' | 'maxInputBytes' | 'maxOutputTokens'
    | 'timeoutMs' | 'budgetAmount' | 'scanBudgetAmount' | 'workItemExperiences' | 'model'>>
export type DormantLearningServiceConfig = Readonly<{
  enabled: boolean
  configured: false
  workItemExperiences: boolean
}>
export type LearningServiceConfig =
  | (LearningConfigInput & { enabled?: boolean })
  | { enabled?: boolean; configured?: false; workItemExperiences?: boolean }
export type ParsedLearningServiceConfig =
  | DormantLearningServiceConfig
  | (LearningConfig & { enabled?: false })
export type LearningCursor = OwnerForegroundTaskSourceCursor | Readonly<{ scopeKey: string; watermark: number }>
/** Feed metadata only. Source text/model are frozen later, once reply is readable. */
interface LearningIntentBase {
  configDigest: string
  owner: MemoryLearningOwner
  kind: 'fact' | 'experience'
  subject: string
  expectedSourceDigest?: string
  canonical?: { outcomeId: string; version: number; digest: string; objectiveStatus: 'achieved' | 'not-achieved' }
  createdAt: number
  expiresAt: number
}
export type LearningIntent = LearningIntentBase & (
  { sourceKind?: never; inboxId: string; itemId?: never } |
  { sourceKind: 'work-item'; itemId: string; inboxId?: never; kind: 'experience'; canonical: NonNullable<LearningIntentBase['canonical']> }
)
interface LearningSnapshotBase {
  model: LearningModel
  targets: readonly Readonly<{ id: string; version: number; kind: 'fact' | 'experience'; content: string;
    knowledge?: import('@dsh-ray/assistant-growth-contract').MemoryLearningEntry['knowledge'] }>[]
}
export type WorkItemPresentationFlags = Readonly<Record<'brief' | 'report' | 'feedback', Readonly<{ truncated: boolean; redacted: boolean }>>>
export type LearningSnapshot = LearningSnapshotBase & (
  { source: Extract<MemoryLearningReviewRequest, { protocol: 'memory-learning-review/v1' }>['source']; sourceKind?: never; ownerStatement: string; assistantReply: string; ownerFeedback?: string; taskBrief?: never; workerReport?: never } |
  { presentationFlags: WorkItemPresentationFlags; source: Extract<MemoryLearningReviewRequest, { protocol: 'memory-learning-review/v2' }>['source']; sourceKind: 'work-item'; taskBrief: string; workerReport: string; ownerFeedback: string; ownerStatement?: never; assistantReply?: never }
)
export type LearningState = 'pending' | 'queued' | 'running' | 'unknown' | 'adopted' | 'rejected' | 'noop' | 'failed' | 'superseded'
export interface LearningJob {
  id: string
  intent: LearningIntent
  digest: string
  state: LearningState
  snapshot: LearningSnapshot | null
  definitionHash: string | null
  occurrenceId: string | null
  request: MemoryLearningReviewRequest | null
  resultDigest: string | null
  reason: string | null
}

export interface AutonomousLocalLearningConfig {
  mode: 'autonomous-local'
  databasePath: string
  maxExtractions: number
  maxPending: number
  lookbackMs: number
  policy: string
  maxInputBytes: number
  maxOutputTokens: number
  timeoutMs: number
  workItemExperiences: boolean
  workspace?: string
  agentPreset?: string
  model?: LearningModel
}

export interface AutonomousExtractionIdentity {
  owner?: 'user' | 'agent'
  scope?: 'workspace' | 'user-global'
  workspace?: string
  agentPreset?: string
}

export interface AutonomousExtractionEntry {
  kind: 'fact' | 'experience' | 'preference' | 'instruction'
  content: string
  trust?: 'user-confirmed' | 'agent-observed' | 'external'
  confidence?: number
  expiresAt?: number
  knowledge?: MemoryKnowledge
}

export type AutonomousExtractionOperation =
  | {
    op: 'add'
    identity?: AutonomousExtractionIdentity
    supersedesIds?: readonly string[]
    entry: AutonomousExtractionEntry
  }
  | {
    op: 'replace'
    id: string
    expectedVersion?: number
    supersedesIds?: readonly string[]
    entry: AutonomousExtractionEntry
  }
  | {
    op: 'remove' | 'retire' | 'supersede'
    id: string
    expectedVersion?: number
    status?: 'removed' | 'superseded'
    supersededBy?: string
  }

export type AutonomousMemorySource =
  | {
    sourceKind: 'foreground'
    sourceId: string
    workspace: string
    agentPreset: string
    sessionId?: string
    inboxId?: string
    outcomeId?: string
    principalId?: string
    principalRecordId?: string
    principalVersion?: number
    ownerStatement: string
    assistantReply: string
    ownerFeedback?: string
    objectiveStatus?: 'achieved' | 'not-achieved'
    model: LearningModel
    tainted: boolean
    createdAt: number
  }
  | {
    sourceKind: 'work-item'
    sourceId: string
    itemId: string
    outcomeId: string
    workspace: string
    agentPreset: string
    principalId?: string
    principalRecordId?: string
    principalVersion?: number
    taskBrief: string
    workerReport: string
    ownerFeedback: string
    objectiveStatus: 'achieved' | 'not-achieved'
    presentationFlags: WorkItemPresentationFlags
    model: LearningModel
    tainted: boolean
    createdAt: number
  }

export interface AutonomousExtractionResult {
  operations: readonly AutonomousExtractionOperation[]
  reason: string
  sessionId: string
  outputDigest: string
  tokensUsed: number
}
