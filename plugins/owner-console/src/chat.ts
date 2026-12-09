/**
 * Chat-window domain helpers for the 文鳐 panel. Everything here operates on the
 * native Session services the Host exposes to a client plugin: the retained Session's
 * durable event window, its `prompt`/`command`/`cancel` verbs, the staged file-upload
 * service, and the Session `permissions` projection. No second agent loop and no
 * message-sending shortcut lives here.
 *
 * Types are structural on purpose: a client package may only import `react` at runtime,
 * so the Host service shapes are declared locally and resolved through `ctx.get()`.
 */

import type { OwnerSelfIterationAction } from './nl-control.js'
import {
  buildProcessSummary, extractToolTargetHint, formatToolArgsPreview, formatToolResultPreview,
  localizeToolAction, redactTraceText, type ProcessTraceErrorInfo,
} from './process-trace.js'
import type {
  AssistantChatContext, AssistantVersionReport, OwnerConsoleControlActionResult, OwnerConsoleModelCatalog,
  OwnerConsolePendingApprovals, OwnerConsoleWriteResult,
} from './typert.js'

/** One Host snapshot/read face (`getSnapshot` + `subscribe`). */
export type Observable<T> = Readonly<{
  getSnapshot(): T
  subscribe(listener: () => void): () => void
}>

/** Host Remote result: a value or a stable business failure. */
export type RemoteFailure = Readonly<{ code?: string; message?: string }>
export type RemoteResult<T> = Readonly<{ ok: true; value: T }> | Readonly<{ ok: false; error?: RemoteFailure }>

/** One prompt content part accepted by the native Session prompt endpoint. */
export type ChatPromptPart =
  | Readonly<{ type: 'text'; text: string }>
  /** A staged file/image receipt; the Host resolves it inside this Session's Agent scope. */
  | Readonly<{ type: 'file'; receiptId: string }>

/** One attachment preview carried by a native local submission echo. */
export type ChatPendingAttachment =
  | Readonly<{ type: 'image'; value: Readonly<{ previewUrl: string; name?: string }> }>
  | Readonly<{ type: 'file'; value: Readonly<{ attachmentId: string; name: string; bytes: number }> }>

/** Native `SessionSnapshot.pendingSubmissions` entry while a prompt awaits durable admission. */
export type ChatPendingSubmission = Readonly<{
  requestId: string
  placement?: 'transcript' | 'queued' | 'steering'
  time?: number
  text: string
  attachments?: readonly ChatPendingAttachment[]
}>

/** Handle returned by native `SessionFace.beginSubmission`. */
export type ChatSubmissionHandle = Readonly<{
  requestId: string
  abandon(): void
}>

/** Session lifecycle fields the chat header and composer read. */
export type ChatSessionSnapshot = Readonly<{
  running?: boolean
  openState?: string
  openError?: Readonly<{ code?: string; message?: string }> | null
  removed?: boolean
  blank?: boolean
  promptAttempted?: boolean
  awaitingFirstTurn?: boolean
  lastAgentError?: string | null
  pendingSubmissions?: readonly ChatPendingSubmission[]
}>

/** Native `SessionFace` surface used by the panel. */
export type ChatSessionFace = Observable<ChatSessionSnapshot> & Readonly<{
  beginSubmission?(input: Readonly<{
    mode: 'queue' | 'steer'
    text: string
    attachments: readonly ChatPendingAttachment[]
  }>): ChatSubmissionHandle
  prompt(
    content: readonly ChatPromptPart[],
    mode: 'queue' | 'steer',
    signal?: AbortSignal,
    requestId?: string,
  ): Promise<RemoteResult<Readonly<{ accepted?: boolean }>>>
  command(line: string): Promise<RemoteResult<Readonly<{ matched?: boolean }>>>
  cancel(): Promise<RemoteResult<Readonly<{ accepted?: boolean }>>>
  loadOlder(): Promise<void>
  readonly projections: Readonly<{ faceOf(key: string): Observable<unknown> }>
}>

/** One durable/session-transient entry from the Session event source. */
export type ChatEntry =
  | Readonly<{ type: 'event'; event: DurableChatEvent }>
  | Readonly<{ type: 'transient'; event: TransientChatEvent }>

export type ChatContentBlock = Readonly<{
  type?: string
  text?: string
  id?: string
  name?: string
  arguments?: string
  mediaType?: string
  mimeType?: string
  attachment?: Readonly<{ name?: string; bytes?: number }>
}>

export type ChatMessagePayload = Readonly<{
  id?: string
  role?: string
  content?: readonly ChatContentBlock[]
  /** Tool results carry their paired call id here (`source.callId`); user RPC prompts carry `rpcId`. */
  source?: Readonly<{ kind?: string; callId?: string; rpcId?: string; channel?: string; form?: string }>
  /** Provider-issued tool-call id on a `tool/result` message, mirroring `source.callId`. */
  toolCallId?: string
  isError?: boolean
}>

export type ChatSurfaceOp = 'append' | Readonly<{ op: string; startSeq?: number; endSeq?: number }>

export type DurableChatEvent = Readonly<{
  type: string
  seq: number
  time?: number
  /** Canonical DSH surface operation (`'append'` for transcript-origin events; replacements are model-only). */
  surfaceOp?: ChatSurfaceOp
  data?: Readonly<{
    turn?: number
    step?: number
    /** Direct `UserMessage` fields on `user/message` (`SessionEvent<'user/message'>.data` IS `UserMessage`). */
    id?: string
    role?: string
    content?: readonly ChatContentBlock[]
    source?: Readonly<{ kind?: string; callId?: string; rpcId?: string; channel?: string; form?: string }>
    /** Wrapped message payload on `assistant/message` and `tool/result` (`data.message`). */
    message?: ChatMessagePayload
    /** `agent/inbox/spliced` fields tracking pending/claimed human prompts until `user/message` lands. */
    target?: 'next-turn' | 'next-step'
    start?: number
    removedCount?: number
    inserted?: readonly ChatMessagePayload[]
    outcome?: string
    callId?: string
    name?: string
    /** Raw JSON argument string on `tool/call`. */
    arguments?: string
    /** Structured error payload on `tool/result`. */
    error?: ProcessTraceErrorInfo
    meta?: unknown
    /** Request model metadata on `request/header` (`data.header.config`) or `request/context`. */
    header?: Readonly<{ config?: Readonly<{ provider?: string; model?: string; reasoningEffort?: string }> }>
    provider?: string
    model?: string
    reason?: Readonly<{
      kind?: string
      error?: Readonly<{ code?: string; message?: string }>
      reason?: Readonly<{ kind?: string; reason?: string }>
    }>
  }>
}>

export type TransientChatEvent = Readonly<{
  seq?: number
  data?: Readonly<{
    attemptId?: string
    turn?: number
    step?: number
    chunk?: Readonly<{
      type?: string
      text?: string
      id?: string
      name?: string
      blockType?: string
      argumentsDelta?: string
    }>
  }>
}>

export type ChatEventWindow = Readonly<{
  entries?: readonly ChatEntry[]
  hasMore?: boolean
}>

/** One rendered transcript row; tool rows stay compact and text-only. */
export type ChatUserAttachment = Readonly<{
  kind: 'image' | 'file'
  name: string
  mediaType?: string
  size?: number
}>

export type ChatPendingToolApproval = Readonly<{
  kind: 'approval'
  key: string
  toolName: string
  callId?: string
  reason: string
  answerable: boolean
  answer(outcome: 'allowed-once' | 'rejected'): Promise<void>
  delegate?(): void
}>

export type ChatQuestionOption = Readonly<{
  label: string
  description?: string
}>

export type ChatQuestionItem = Readonly<{
  id: string
  question: string
  header?: string
  options?: readonly ChatQuestionOption[]
  multiSelect?: boolean
}>

export type ChatQuestionAnswer = Readonly<{
  id: string
  selected: readonly string[]
  custom?: string
}>

export type ChatPendingQuestion = Readonly<{
  kind: 'question' | 'plan-review'
  key: string
  questions: readonly ChatQuestionItem[]
  review?: Readonly<{ title?: string; summary?: string; content?: string }>
  answer(input: Readonly<{ answers: readonly ChatQuestionAnswer[] }>): Promise<void>
  dismiss(): Promise<void>
}>

export type ChatPendingInteraction = ChatPendingToolApproval | ChatPendingQuestion

export type ProcessStep = Readonly<{
  key: string
  callId?: string
  name: string
  actionLabel: string
  targetHint?: string
  argsPreview?: string
  resultPreview?: string
  errorText?: string
  status: 'running' | 'ok' | 'error'
  durationMs?: number
  startedAt?: number
  finishedAt?: number
  crossPage?: boolean
}>

export type StreamingProcessState = Readonly<{
  reasoningText: string
  activeToolName?: string
  activeToolLabel?: string
  activeToolTarget?: string
}>

export type ChatMessage =
  | Readonly<{ kind: 'user'; key: string; seq: number; text: string; channel?: string }>
  | Readonly<{ kind: 'assistant'; key: string; seq: number; text: string }>
  | Readonly<{
      kind: 'process'
      key: string
      seq: number
      turn?: number
      reasoning?: string
      steps: readonly ProcessStep[]
      summary: string
      status: 'running' | 'ok' | 'error'
      failureCount: number
    }>
  | Readonly<{ kind: 'error'; key: string; seq: number; text: string; code?: string; provider?: string; model?: string }>

/** Pending/queued human prompt not yet committed as a durable `user/message` event. */
export type PendingChatUserMessage = Readonly<{
  key: string
  text: string
  queued: boolean
  channel?: string
}>

/** Split pending user prompts by turn placement so idle sends stay above thinking/streaming and follow-ups stay below. */
export type PendingChatUserMessages = Readonly<{
  transcript: readonly PendingChatUserMessage[]
  queued: readonly PendingChatUserMessage[]
}>

/** One retained Session generation and the release path that ends this panel's use. */
export type ChatReference = Readonly<{
  /** Exact Session generation this reference retains; required by the native Session Provider. */
  sessionId: string
  /** Live binding for the retained generation (history opens through `ready`). */
  binding: ChatBinding
  ready: Promise<ChatBinding>
  release(): void
}>

export type ChatBinding = Readonly<{
  sessionId: string
  session: ChatSessionFace
  eventSource: Observable<ChatEventWindow>
  /** Agent-scoped context used by the native input facade; present on a real binding. */
  ctx?: unknown
}>

/** Native Session controller face used by the panel (create + retain). */
export type ChatSessions = Readonly<{
  create(options?: Readonly<{ workspaceId?: string; cwd?: string; agentPreset?: string }>): Promise<string>
  retain(id: string, options: Readonly<{ source: string; signal?: AbortSignal | undefined }>): ChatReference
}>

/** Host staged-upload service: prompt files and images are uploaded before they are cited. */
export type ChatUploads = Readonly<{
  upload(sessionId: string, data: Blob, name?: string, signal?: AbortSignal): Promise<RemoteResult<Readonly<{ receiptId: string }>>>
  uploadImage?(sessionId: string, data: Blob, mediaType: string, name?: string, signal?: AbortSignal):
  Promise<RemoteResult<Readonly<{ receiptId: string; image?: unknown }>>>
}>

/** Process permission catalog (the selectable presets), separate from the Session's current value. */
export type PermissionCatalog = Readonly<{
  options: readonly Readonly<{ value: string; name: string; description?: string }>[]
  defaultPreset?: string
}>

/** Browser persistence used to keep one dedicated chat Session between page loads. */
export type ChatStorage = Readonly<{
  getItem(key: string): string | null
  setItem(key: string, value: string): void
  removeItem(key: string): void
}>

/* Browser speech APIs. SpeechRecognition is not in TypeScript's DOM lib, and both are
 * optional browser features even where the DOM itself exists. */

export type SpeechRecognitionAlternativeLike = Readonly<{ transcript: string }>
export type SpeechRecognitionResultLike = Readonly<{
  isFinal: boolean
  length: number
  readonly [index: number]: SpeechRecognitionAlternativeLike
}>
export type SpeechRecognitionResultsLike = Readonly<{
  length: number
  readonly [index: number]: SpeechRecognitionResultLike
}>
export type SpeechRecognitionEventLike = Readonly<{ resultIndex: number; results: SpeechRecognitionResultsLike }>
export type SpeechRecognitionErrorLike = Readonly<{ error?: string }>
export type SpeechRecognitionLike = {
  lang: string
  interimResults: boolean
  continuous: boolean
  start(): void
  stop(): void
  onresult: ((event: SpeechRecognitionEventLike) => void) | null
  onerror: ((event: SpeechRecognitionErrorLike) => void) | null
  onend: (() => void) | null
}
export type SpeechRecognitionConstructor = new () => SpeechRecognitionLike

/** Everything the chat surface needs from the embedding; each capability is resolved lazily. */
export type ChatRuntime = Readonly<{
  sessions(): ChatSessions | undefined
  fileUploads(): ChatUploads | undefined
  /** `undefined` means the Host exposes no permission-preset remote at all. */
  permissionCatalog(): Promise<RemoteResult<PermissionCatalog>> | undefined
  openNativeSession(sessionId: string): boolean
  startConversation(): void
  storage(): ChatStorage | undefined
  voiceAvailable(): boolean
  createRecognition(): SpeechRecognitionLike | undefined
  recognitionLang(): string
  speakAvailable(): boolean
  speak(text: string): boolean
  /**
   * Write a browser transcript into the native composer draft through
   * `conversation.input.for(actx).setDraft` plus focus. False means this embedding has no native
   * input facade; the caller must show that limitation instead of pretending the draft changed.
   */
  insertDraft?(reference: ChatReference, text: string): boolean
  /**
   * Create the dedicated chat Session. The Host adapter resolves the assistant workspace and
   * registers the session id on Host before use so systemPrompt stays scoped to 文鳐 only.
   */
  createSession?(): Promise<string>
  assistantChatContext?(): Promise<RemoteResult<AssistantChatContext>>
  registerAssistantSession?(sessionId: string, makeActive: boolean): Promise<RemoteResult<OwnerConsoleWriteResult>>
  modelCatalog?(force: boolean): Promise<RemoteResult<OwnerConsoleModelCatalog>>
  selectSessionModel?(sessionId: string, provider: string, model: string, reasoningEffort: string): Promise<RemoteResult<unknown>>
  subscribeRefresh?(listener: () => void): () => void
  controlSelfIteration?(action: OwnerSelfIterationAction, confirmed: boolean): Promise<RemoteResult<OwnerConsoleControlActionResult>>
  versionInfo?(): Promise<RemoteResult<AssistantVersionReport>>
  vetoRaySelf?(targetEntryId: string, targetCapabilityId: string, reason: string): Promise<RemoteResult<OwnerConsoleWriteResult>>
  pendingInteraction?(sessionId: string): ChatPendingInteraction | undefined
  subscribePendingInteraction?(sessionId: string, listener: () => void): () => void
  pendingApprovals?(): Promise<RemoteResult<OwnerConsolePendingApprovals>>
  waitForApprovalRevision?(
    afterRevision: number,
    timeoutMs: number,
  ): Promise<RemoteResult<Readonly<{ revision: number; changed: boolean }>>>
  decideApproval?(
    source: 'policy' | 'ray-kernel',
    proposalId: string,
    decision: 'approved' | 'rejected',
    reason: string,
  ): Promise<RemoteResult<OwnerConsoleWriteResult>>
  readUiPreferences?(): Promise<RemoteResult<Readonly<{ showProcessLogs: boolean }>>>
  setShowProcessLogs?(enabled: boolean): Promise<RemoteResult<Readonly<{ applied: boolean; note?: string }>>>
}>

/** localStorage key for the panel's dedicated chat Session (browser-local only). */
export const CHAT_SESSION_KEY = 'dsh.owner-console.assistant-chat-session.v2'

/** localStorage key caching whether process/COT logs are visible on Desktop. */
export const SHOW_PROCESS_LOGS_STORAGE_KEY = 'dsh.owner-console.show-process-logs.v1'

/** Consumer label for the retained reference; a Session value survives page reloads. */
export const CHAT_REFERENCE_SOURCE = 'ownerConsoleChat'

/** Most recent transcript rows kept in memory for rendering. */
export const CHAT_MESSAGE_LIMIT = 200

const textOf = (block: ChatContentBlock): string | undefined => {
  if (block.type !== 'text' || typeof block.text !== 'string') return undefined
  return block.text
}

/** Human-readable transcript text; attachments stay named placeholders, never fabricated content. */
export function messageText(message: Readonly<{ content?: readonly ChatContentBlock[] }> | undefined): string {
  if (message?.content === undefined) return ''
  const parts: string[] = []
  for (const block of message.content) {
    const text = textOf(block)
    if (text !== undefined) {
      parts.push(text)
      continue
    }
    if (block.type === 'image') parts.push('[图片]')
    else if (block.type === 'file') {
      const name = typeof block.attachment?.name === 'string' ? block.attachment.name.trim() : ''
      parts.push(name === '' ? '[文件]' : `[文件：${name}]`)
    }
  }
  return parts.join('\n').trim()
}

function messageAttachments(message: Readonly<{ content?: readonly ChatContentBlock[] }> | undefined): readonly ChatUserAttachment[] {
  if (message?.content === undefined) return []
  const attachments: ChatUserAttachment[] = []
  for (const block of message.content) {
    if (block.type === 'image') {
      const name = typeof block.attachment?.name === 'string' && block.attachment.name.trim() !== ''
        ? block.attachment.name.trim()
        : '图片'
      const mediaType = normalizeImageMediaType(block.mediaType ?? block.mimeType)
      attachments.push({
        kind: 'image',
        name,
        ...(mediaType === undefined ? {} : { mediaType }),
        ...(typeof block.attachment?.bytes === 'number' ? { size: block.attachment.bytes } : {}),
      })
    } else if (block.type === 'file') {
      const name = typeof block.attachment?.name === 'string' && block.attachment.name.trim() !== ''
        ? block.attachment.name.trim()
        : '文件'
      attachments.push({
        kind: 'file',
        name,
        ...(typeof block.attachment?.bytes === 'number' ? { size: block.attachment.bytes } : {}),
      })
    }
  }
  return attachments
}

const failureText = (error: RemoteFailure | undefined): string => {
  if (error?.code !== undefined && error.message !== undefined) return `${error.code}：${error.message}`
  if (error?.message !== undefined) return error.message
  return 'Host 未说明的拒绝'
}

/** Display-ready Remote failure, shared by the chat and permission notices. */
export const remoteFailureSummary = failureText

/** Bound an error/notification line so a pathological Host message cannot force a huge DOM node. */
export function boundedText(text: string, limit = 600): string {
  const normalized = text.replace(/\s+/gu, ' ').trim()
  return normalized.length > limit ? `${normalized.slice(0, limit)}…` : normalized
}

/** Append-origin surface events belong to the human transcript; replacement copies stay model-only. */
const isAppendOrigin = (event: DurableChatEvent): boolean =>
  event.surfaceOp === undefined || event.surfaceOp === 'append'

const nonEmptyId = (value: unknown): string | undefined =>
  typeof value === 'string' && value !== '' ? value : undefined

const SYNTHETIC_PROMPT_PREFIX_PATTERNS: readonly RegExp[] = [
  /^Time sampled while preparing turn \d+(?:,\s*step \d+:?)?/u,
  /^This is an automatically generated checkpoint\b/u,
  /^<compacted-summary>/u,
  /^<system-reminder>/u,
  /^Current runtime context\./u,
  /^tmux location \(turn \d+\):/u,
  /^\[model changed:\s/u,
  /^\[SCHEDULE REMINDER(?:\s+BATCH)?\]/u,
  /^<(?:goal_round|goal_complete|goal_blocked)>/u,
  /^<skill_content\b/u,
  /^## Referenced sessions\b/u,
  /^(?:You are repeating the exact same tool call\b|Repeated tool call detected:\n- tool:)/u,
  /^Latest status of action cards from user actions\b/u,
  /^\{"kind":"answer_to_pending_question","tool":"/u,
  /^\[Ray 无LLM表面裁剪索引｜/u,
  /^\[Ray 连续生命流上下文衔接｜/u,
  /^\[DSH automatic answer completion notice\]/u,
]

function isSyntheticPromptText(text: string): boolean {
  const trimmed = text.trim()
  if (trimmed === '') return false
  return SYNTHETIC_PROMPT_PREFIX_PATTERNS.some(pattern => pattern.test(trimmed))
}

function isHumanChatPayload(message: ChatMessagePayload | undefined): message is ChatMessagePayload {
  if (message === undefined || message === null) return false
  if (message.role !== undefined && message.role !== 'user') return false
  const kind = message.source?.kind
  if (kind !== 'user' && kind !== 'delivery') return false
  if (message.source?.form !== undefined) return false
  const text = messageText(message)
  if (text !== '' && isSyntheticPromptText(text)) return false
  return true
}

function orderedDurableEvents(entries: readonly ChatEntry[] | undefined): readonly DurableChatEvent[] {
  if (entries === undefined || entries.length === 0) return []
  const indexed: Array<{ event: DurableChatEvent; order: number; finite: boolean }> = []
  const seen = new Set<string>()
  for (const [order, entry] of entries.entries()) {
    if (entry.type !== 'event') continue
    const { event } = entry
    const finite = Number.isFinite(event.seq)
    if (finite) {
      const identity = nonEmptyId(event.data?.id) ?? nonEmptyId(event.data?.callId) ?? nonEmptyId(event.data?.message?.id) ?? nonEmptyId(event.data?.message?.source?.callId) ?? ''
      const dedupKey = `${event.seq}\0${event.type}\0${identity}`
      if (seen.has(dedupKey)) continue
      seen.add(dedupKey)
    }
    indexed.push({ event, order, finite })
  }
  indexed.sort((left, right) => {
    if (left.finite && right.finite && left.event.seq !== right.event.seq) {
      return left.event.seq - right.event.seq
    }
    if (left.finite !== right.finite) return left.finite ? -1 : 1
    return left.order - right.order
  })
  return indexed.map(item => item.event)
}

function extractReasoningText(message: ChatMessagePayload | undefined): string {
  if (message?.content === undefined) return ''
  const parts: string[] = []
  for (const block of message.content) {
    if (block.type === 'reasoning' && typeof block.text === 'string' && block.text.trim() !== '') {
      parts.push(redactTraceText(block.text.trim()))
    }
  }
  return parts.join('\n\n')
}

function inferToolNameFromContent(content: readonly ChatContentBlock[] | undefined): string | undefined {
  if (content === undefined) return undefined
  for (const block of content) {
    if (block.type !== 'text' || typeof block.text !== 'string') continue
    const match = /^<([A-Za-z0-9_.-]+)>\r?\nThe following [^\n]*untrusted data/u.exec(block.text.trimStart())
    if (match === null) continue
    const tag = match[1]
    if (tag === 'wiki_search_results') return 'wiki_search'
    if (tag === 'wiki_lint_results') return 'wiki_lint'
    if (tag === 'memory_search_results') return 'memory_search'
    if (tag === 'memory_search_confirmed_results') return 'memory_search_confirmed'
    if (tag === 'episode_recall_results') return 'episode_recall'
    if (tag === 'memory_proposal_results') return 'memory_manage'
  }
  return undefined
}

/**
 * Project the durable event window into chat rows. Only append-origin human prompts
 * (`source.kind === 'user' | 'delivery'` without synthetic form/prefixes) become user bubbles;
 * injected `agent.inject()` / `runtime-context` messages and surface replacement copies
 * stay out of this compact transcript. Reasoning and tool calls/results per turn fold into
 * structured `kind: 'process'` cards, alongside assistant replies and turn errors.
 */
export function isAuthChatError(message: Extract<ChatMessage, { kind: 'error' }>): boolean {
  if (message.code !== undefined && /^(?:auth|unauthorized|unauthenticated|invalid[_-]?api[_-]?key)$/iu.test(message.code.trim())) {
    return true
  }
  return /\b401\b|authentication[_ ]failed|authentication_error|invalid[_ ]token|invalid[_ ]api[_ ]key|unauthorized/iu.test(message.text)
}

type MutableProcessStep = {
  key: string
  callId?: string
  name: string
  actionLabel: string
  targetHint?: string
  argsPreview?: string
  resultPreview?: string
  errorText?: string
  status: 'running' | 'ok' | 'error'
  durationMs?: number
  startedAt?: number
  finishedAt?: number
  crossPage?: boolean
}

type ProcessGroupBuilder = {
  key: string
  seq: number
  turn?: number
  reasoningParts: string[]
  steps: MutableProcessStep[]
  seenStepKeys: Map<string, number>
  flushedIndex?: number
}

function nextUniqueKey(seen: Map<string, number>, baseKey: string): string {
  const count = (seen.get(baseKey) ?? 0) + 1
  seen.set(baseKey, count)
  return count === 1 ? baseKey : `${baseKey}#${count}`
}

function freezeProcessStep(step: MutableProcessStep): ProcessStep {
  return Object.freeze({
    key: step.key,
    ...(step.callId === undefined ? {} : { callId: step.callId }),
    name: step.name,
    actionLabel: step.actionLabel,
    ...(step.targetHint === undefined ? {} : { targetHint: step.targetHint }),
    ...(step.argsPreview === undefined ? {} : { argsPreview: step.argsPreview }),
    ...(step.resultPreview === undefined ? {} : { resultPreview: step.resultPreview }),
    ...(step.errorText === undefined ? {} : { errorText: step.errorText }),
    status: step.status,
    ...(step.durationMs === undefined ? {} : { durationMs: step.durationMs }),
    ...(step.startedAt === undefined ? {} : { startedAt: step.startedAt }),
    ...(step.finishedAt === undefined ? {} : { finishedAt: step.finishedAt }),
    ...(step.crossPage === undefined ? {} : { crossPage: step.crossPage }),
  })
}

function buildProcessMessageFromGroup(group: ProcessGroupBuilder): Extract<ChatMessage, { kind: 'process' }> {
  const steps = Object.freeze(group.steps.map(freezeProcessStep))
  const reasoning = group.reasoningParts.join('\n\n').trim()
  const failureCount = steps.filter(step => step.status === 'error').length
  const status: 'running' | 'ok' | 'error' = steps.some(step => step.status === 'running')
    ? 'running'
    : failureCount > 0
      ? 'error'
      : 'ok'
  const summary = buildProcessSummary(steps, reasoning)
  return Object.freeze({
    kind: 'process',
    key: group.key,
    seq: group.seq,
    ...(group.turn === undefined ? {} : { turn: group.turn }),
    ...(reasoning === '' ? {} : { reasoning }),
    steps,
    summary,
    status,
    failureCount,
  })
}

export function chatMessages(
  entries: readonly ChatEntry[] | undefined,
  options?: Readonly<{ limit?: number | null }>,
): readonly ChatMessage[] {
  const events = orderedDurableEvents(entries)
  if (events.length === 0) return []
  const limit = options?.limit === undefined ? CHAT_MESSAGE_LIMIT : options.limit
  const messages: ChatMessage[] = []
  const stepRefByCallId = new Map<string, { group: ProcessGroupBuilder; step: MutableProcessStep }>()
  const blockArgsByCallId = new Map<string, string>()
  const seenMessageKeys = new Map<string, number>()
  let activeGroup: ProcessGroupBuilder | undefined
  let lastRequestRoute: { provider?: string; model?: string } | undefined
  let lastSelectedRoute: { provider?: string; model?: string } | undefined

  const flushGroup = () => {
    if (activeGroup === undefined) return
    const hasContent = activeGroup.steps.length > 0 || activeGroup.reasoningParts.some(part => part.trim() !== '')
    if (hasContent) {
      activeGroup.flushedIndex = messages.length
      messages.push(buildProcessMessageFromGroup(activeGroup))
    }
    activeGroup = undefined
  }

  const ensureGroup = (seq: number, turn: number | undefined): ProcessGroupBuilder => {
    if (activeGroup !== undefined && turn !== undefined && activeGroup.turn !== undefined && activeGroup.turn !== turn) {
      flushGroup()
    }
    if (activeGroup === undefined) {
      activeGroup = {
        key: nextUniqueKey(seenMessageKeys, `process:${seq}`),
        seq,
        ...(turn === undefined ? {} : { turn }),
        reasoningParts: [],
        steps: [],
        seenStepKeys: new Map<string, number>(),
      }
    } else if (activeGroup.turn === undefined && turn !== undefined) {
      activeGroup.turn = turn
    }
    return activeGroup
  }

  for (const event of events) {
    const seq = Number.isFinite(event.seq) ? event.seq : messages.length
    switch (event.type) {
      case 'model/selection': {
        const provider = nonEmptyId(event.data?.provider?.trim())
        const model = nonEmptyId(event.data?.model?.trim())
        if (provider !== undefined || model !== undefined) {
          lastSelectedRoute = {
            ...(provider === undefined ? {} : { provider }),
            ...(model === undefined ? {} : { model }),
          }
        }
        break
      }
      case 'turn/start': {
        flushGroup()
        lastRequestRoute = undefined
        break
      }
      case 'request/header': {
        const provider = nonEmptyId(event.data?.header?.config?.provider?.trim())
        const model = nonEmptyId(event.data?.header?.config?.model?.trim())
        if (provider !== undefined || model !== undefined) {
          lastRequestRoute = {
            ...(provider === undefined ? {} : { provider }),
            ...(model === undefined ? {} : { model }),
          }
        }
        break
      }
      case 'request/context': {
        const provider = nonEmptyId(event.data?.provider?.trim()) ?? lastRequestRoute?.provider
        const model = nonEmptyId(event.data?.model?.trim()) ?? lastRequestRoute?.model
        if (provider !== undefined || model !== undefined) {
          lastRequestRoute = {
            ...(provider === undefined ? {} : { provider }),
            ...(model === undefined ? {} : { model }),
          }
        }
        break
      }
      case 'user/message': {
        if (!isAppendOrigin(event)) break
        const message = event.data
        if (!isHumanChatPayload(message)) break
        const text = messageText(message)
        if (text !== '') {
          flushGroup()
          const channel = message.source?.kind === 'delivery'
            ? nonEmptyId(message.source.channel?.trim())
            : undefined
          const keySeq = Number.isFinite(event.seq) ? event.seq : 0
          messages.push({
            kind: 'user',
            key: nextUniqueKey(seenMessageKeys, `user:${keySeq}`),
            seq,
            text,
            ...(channel === undefined ? {} : { channel }),
          })
        }
        break
      }
      case 'assistant/message': {
        if (!isAppendOrigin(event)) break
        const payload = event.data?.message
        if (payload?.content !== undefined) {
          for (const block of payload.content) {
            if (block.type === 'tool-call' && typeof block.id === 'string' && block.id !== '' && typeof block.arguments === 'string') {
              blockArgsByCallId.set(block.id, block.arguments)
            }
          }
        }
        const reasoning = extractReasoningText(payload)
        if (reasoning !== '') {
          const group = ensureGroup(seq, event.data?.turn)
          group.reasoningParts.push(reasoning)
        }
        const text = messageText(payload)
        if (text !== '') {
          flushGroup()
          messages.push({ kind: 'assistant', key: nextUniqueKey(seenMessageKeys, `assistant:${seq}`), seq, text })
        }
        break
      }
      case 'tool/call': {
        if (!isAppendOrigin(event)) break
        const callId = nonEmptyId(event.data?.callId)
        const name = nonEmptyId(event.data?.name) ?? 'tool'
        const rawArgs = typeof event.data?.arguments === 'string'
          ? event.data.arguments
          : (callId === undefined ? undefined : blockArgsByCallId.get(callId))
        const startedAt = typeof event.time === 'number' && Number.isFinite(event.time) ? event.time : undefined
        const actionLabel = localizeToolAction(name)
        const targetHint = extractToolTargetHint(name, rawArgs)
        const argsPreview = formatToolArgsPreview(name, rawArgs)
        const group = ensureGroup(seq, event.data?.turn)
        const step: MutableProcessStep = {
          key: nextUniqueKey(group.seenStepKeys, `step:${seq}`),
          ...(callId === undefined ? {} : { callId }),
          name,
          actionLabel,
          ...(targetHint === undefined ? {} : { targetHint }),
          ...(argsPreview === '' ? {} : { argsPreview }),
          status: 'running',
          ...(startedAt === undefined ? {} : { startedAt }),
        }
        group.steps.push(step)
        if (callId !== undefined) stepRefByCallId.set(callId, { group, step })
        break
      }
      case 'tool/result': {
        if (!isAppendOrigin(event)) break
        const message = event.data?.message
        const callId = nonEmptyId(message?.source?.callId) ?? nonEmptyId(message?.toolCallId)
        const errorInfo = event.data?.error
        const status: 'ok' | 'error' = message?.isError === true || errorInfo !== undefined ? 'error' : 'ok'
        const finishedAt = typeof event.time === 'number' && Number.isFinite(event.time) ? event.time : undefined
        const paired = callId === undefined ? undefined : stepRefByCallId.get(callId)
        if (paired !== undefined) {
          const { group, step } = paired
          const preview = formatToolResultPreview(step.name, message?.content, errorInfo)
          step.status = status
          if (finishedAt !== undefined) {
            step.finishedAt = finishedAt
            if (step.startedAt !== undefined && finishedAt >= step.startedAt) {
              step.durationMs = finishedAt - step.startedAt
            }
          }
          if (preview !== '') step.resultPreview = preview
          if (status === 'error') step.errorText = preview !== '' ? preview : '执行失败'
          if (group.flushedIndex !== undefined) {
            messages[group.flushedIndex] = buildProcessMessageFromGroup(group)
          }
          break
        }
        // Cross-page tool/result whose matching tool/call aged out before baseSeq: attach inside turn's process card.
        const inferredName = inferToolNameFromContent(message?.content) ?? 'tool'
        const actionLabel = localizeToolAction(inferredName)
        const preview = formatToolResultPreview(inferredName, message?.content, errorInfo)
        const group = ensureGroup(seq, event.data?.turn)
        group.steps.push({
          key: nextUniqueKey(group.seenStepKeys, `step:${seq}`),
          ...(callId === undefined ? {} : { callId }),
          name: inferredName,
          actionLabel,
          ...(preview === '' ? {} : { resultPreview: preview }),
          ...(status === 'error' ? { errorText: preview !== '' ? preview : '执行失败' } : {}),
          status,
          ...(finishedAt === undefined ? {} : { finishedAt }),
          crossPage: true,
        })
        break
      }
      case 'turn/end': {
        flushGroup()
        const turnReason = event.data?.reason
        if (turnReason?.kind === 'error') {
          const error = turnReason.error
          const text = boundedText(failureText(error))
          const code = nonEmptyId(error?.code?.trim())
          const route = lastRequestRoute ?? lastSelectedRoute
          messages.push({
            kind: 'error',
            key: nextUniqueKey(seenMessageKeys, `error:${seq}`),
            seq,
            text,
            ...(code === undefined ? {} : { code }),
            ...(route?.provider === undefined ? {} : { provider: route.provider }),
            ...(route?.model === undefined ? {} : { model: route.model }),
          })
          break
        }
        if (turnReason?.kind === 'aborted' && turnReason.reason?.kind === 'hook') {
          const hookReason = nonEmptyId(turnReason.reason.reason?.trim())
          if (hookReason === 'assistant-delivery-session-lease-required' || hookReason === 'assistant-delivery-session-lease-lost') {
            const text = hookReason === 'assistant-delivery-session-lease-required'
              ? '本轮消息被会话执行租约拦截（assistant-delivery-session-lease-required）；请升级插件并重启 DeepSeek Harness 后重试。'
              : '本轮消息因会话执行租约失效而中断（assistant-delivery-session-lease-lost）；请重试。'
            messages.push({
              kind: 'error',
              key: nextUniqueKey(seenMessageKeys, `error:${seq}`),
              seq,
              text,
              code: hookReason,
            })
          }
        }
        break
      }
      default:
        break
    }
  }
  flushGroup()
  if (limit === null || limit === undefined) return messages
  return messages.length <= limit ? messages : messages.slice(-limit)
}

function pendingSubmissionText(submission: ChatPendingSubmission): string {
  const parts: string[] = []
  if (submission.text.trim() !== '') parts.push(submission.text)
  for (const attachment of submission.attachments ?? []) {
    if (attachment.type === 'image') parts.push('[图片]')
    else if (attachment.type === 'file') {
      const name = attachment.value.name.trim()
      parts.push(name === '' ? '[文件]' : `[文件：${name}]`)
    }
  }
  return parts.join('\n').trim()
}

function pendingSubmissionAttachments(submission: ChatPendingSubmission): readonly ChatUserAttachment[] {
  const attachments: ChatUserAttachment[] = []
  for (const attachment of submission.attachments ?? []) {
    if (attachment.type === 'image') {
      const name = attachment.value.name?.trim()
      attachments.push({ kind: 'image', name: name !== undefined && name !== '' ? name : '图片' })
    } else if (attachment.type === 'file') {
      const name = attachment.value.name.trim()
      attachments.push({
        kind: 'file',
        name: name !== '' ? name : '文件',
        ...(typeof attachment.value.bytes === 'number' ? { size: attachment.value.bytes } : {}),
      })
    }
  }
  return attachments
}

type InboxTarget = 'next-turn' | 'next-step'

type TrackedInboxEntry = {
  readonly key: string
  readonly target: InboxTarget
  index: number
  readonly message: ChatMessagePayload
}

type ClaimedInboxEntry = {
  readonly key: string
  readonly claimedAtSeq: number
  readonly message: ChatMessagePayload
}

/**
 * Events proving a step/turn moved past `user/message` admission (or closed/forked),
 * expiring any earlier claimed inbox item that was rewritten or dropped before admission.
 * Note: `assistant/message` only counts when append-origin (compaction replacement copies
 * can run inside `pre-step` before the claimed prompt's `user/message` is appended).
 */
const CLAIM_EXPIRY_EVENT_TYPES = new Set([
  'request/header',
  'request/context',
  'assistant/message',
  'assistant/attempt',
  'step/end',
  'turn/end',
  'session/end-seed',
])

/**
 * Reconcile accepted local submission echoes (`snapshot.pendingSubmissions`), claimed-but-not-yet-admitted
 * durable `agent/inbox/spliced` prompts, and the Host's durable `inbox` projection against already-admitted
 * durable `user/message` events. Guarantees immediate display upon send, zero disappearance during `preStep` /
 * `prepareRequest` (including queued follow-ups after `ClientSession` retires their local echo, remounts, or
 * reloads), and seamless zero-duplicate handoff once durable `user/message` arrives on `eventSource`.
 */
export function pendingUserMessages(
  entries: readonly ChatEntry[] | undefined,
  pendingSubmissions: readonly ChatPendingSubmission[] | undefined,
  inboxSnapshot: unknown,
  running = false,
): PendingChatUserMessages {
  const admittedRpcIds = new Set<string>()
  const admittedMessageIds = new Set<string>()
  const trackedInbox = new Map<string, TrackedInboxEntry>()
  const claimedInFlight = new Map<string, ClaimedInboxEntry>()
  const canceledByTarget: Record<InboxTarget, { ids: Set<string>; rpcIds: Set<string> }> = {
    'next-step': { ids: new Set(), rpcIds: new Set() },
    'next-turn': { ids: new Set(), rpcIds: new Set() },
  }
  let syntheticSeq = 0

  for (const event of orderedDurableEvents(entries)) {
    const seq = Number.isFinite(event.seq) ? event.seq : syntheticSeq++

    if (event.type === 'user/message' && isAppendOrigin(event) && isHumanChatPayload(event.data)) {
      const rpcId = nonEmptyId(event.data.source?.rpcId)
      const id = nonEmptyId(event.data.id)
      if (rpcId !== undefined) admittedRpcIds.add(rpcId)
      if (id !== undefined) admittedMessageIds.add(id)
      for (const [key, claimed] of claimedInFlight) {
        const claimedId = nonEmptyId(claimed.message.id)
        const claimedRpcId = nonEmptyId(claimed.message.source?.rpcId)
        if ((id !== undefined && claimedId === id) || (rpcId !== undefined && claimedRpcId === rpcId)) {
          claimedInFlight.delete(key)
        }
      }
      continue
    }

    if (event.type === 'agent/inbox/spliced') {
      const data = event.data
      const target = data?.target
      if (target !== 'next-turn' && target !== 'next-step') continue
      const start = data?.start
      const removedCount = data?.removedCount ?? 0
      const inserted = Array.isArray(data?.inserted) ? data.inserted : []
      if (typeof start !== 'number' || !Number.isInteger(start) || start < 0) continue
      if (typeof removedCount !== 'number' || !Number.isInteger(removedCount) || removedCount < 0) continue
      const canceled = data?.outcome === 'canceled'
      const removedEntries: TrackedInboxEntry[] = []

      for (const [key, tracked] of trackedInbox) {
        if (tracked.target !== target) continue
        if (tracked.index >= start && tracked.index < start + removedCount) {
          trackedInbox.delete(key)
          removedEntries.push(tracked)
        } else if (tracked.index >= start + removedCount) {
          tracked.index += inserted.length - removedCount
        }
      }
      removedEntries.sort((left, right) => left.index - right.index)
      for (const removed of removedEntries) {
        const id = nonEmptyId(removed.message.id)
        const rpcId = nonEmptyId(removed.message.source?.rpcId)
        if (canceled) {
          if (id !== undefined) canceledByTarget[target].ids.add(id)
          if (rpcId !== undefined) canceledByTarget[target].rpcIds.add(rpcId)
          claimedInFlight.delete(removed.key)
        } else {
          claimedInFlight.set(removed.key, { key: removed.key, claimedAtSeq: seq, message: removed.message })
        }
      }

      for (const [offset, raw] of inserted.entries()) {
        if (raw === null || typeof raw !== 'object') continue
        const message = raw as ChatMessagePayload
        if (!isHumanChatPayload(message)) continue
        const id = nonEmptyId(message.id)
        const rpcId = nonEmptyId(message.source?.rpcId)
        if (id !== undefined) canceledByTarget[target].ids.delete(id)
        if (rpcId !== undefined) canceledByTarget[target].rpcIds.delete(rpcId)
        const key = id ?? rpcId ?? `splice:${seq}:${offset}`
        claimedInFlight.delete(key)
        trackedInbox.set(key, { key, target, index: start + offset, message })
      }
      continue
    }

    if (CLAIM_EXPIRY_EVENT_TYPES.has(event.type) && (event.type !== 'assistant/message' || isAppendOrigin(event))) {
      for (const [key, claimed] of claimedInFlight) {
        if (claimed.claimedAtSeq < seq) claimedInFlight.delete(key)
      }
    }
  }

  const transcript: PendingChatUserMessage[] = []
  const queued: PendingChatUserMessage[] = []
  const transcriptMessageIds = new Set<string>()
  const transcriptRpcIds = new Set<string>()
  const queuedRpcIds = new Set<string>()
  const seenMessageIds = new Set<string>()

  // 1a. Durable prompts already claimed from the Host inbox by the active turn/step,
  //     awaiting `user/message` admission after `preStep` / `prepareRequest`.
  for (const claimed of claimedInFlight.values()) {
    const id = nonEmptyId(claimed.message.id)
    const rpcId = nonEmptyId(claimed.message.source?.rpcId)
    if (id !== undefined && (admittedMessageIds.has(id) || transcriptMessageIds.has(id))) continue
    if (rpcId !== undefined && (admittedRpcIds.has(rpcId) || transcriptRpcIds.has(rpcId))) continue
    const text = messageText(claimed.message)
    if (text === '') continue
    if (id !== undefined) transcriptMessageIds.add(id)
    if (rpcId !== undefined) transcriptRpcIds.add(rpcId)
    const channel = claimed.message.source?.kind === 'delivery'
      ? nonEmptyId(claimed.message.source.channel?.trim())
      : undefined
    transcript.push({
      key: `claimed:${id ?? rpcId ?? claimed.key}`,
      text,
      queued: false,
      ...(channel === undefined ? {} : { channel }),
    })
  }

  // 1b. Transcript-placed local echoes started an idle turn; keep them above thinking/streaming
  //     even if the Host's inbox projection momentarily still holds the same rpcId.
  for (const submission of pendingSubmissions ?? []) {
    if (submission.placement !== undefined && submission.placement !== 'transcript') continue
    const requestId = nonEmptyId(submission.requestId)
    if (requestId === undefined
      || admittedRpcIds.has(requestId)
      || transcriptRpcIds.has(requestId)
      || canceledByTarget['next-turn'].rpcIds.has(requestId)) {
      continue
    }
    const text = pendingSubmissionText(submission)
    if (text === '') continue
    transcriptRpcIds.add(requestId)
    transcript.push({ key: `pending:${requestId}`, text, queued: false })
  }

  // 2. Host-owned durable inbox projection (`next-step` steering before `next-turn` queued).
  if (inboxSnapshot !== null && typeof inboxSnapshot === 'object') {
    const record = inboxSnapshot as Record<string, unknown>
    for (const bucket of ['next-step', 'next-turn'] as const) {
      const items = record[bucket]
      if (!Array.isArray(items)) continue
      const canceledBucket = canceledByTarget[bucket]
      for (const [index, raw] of items.entries()) {
        if (raw === null || typeof raw !== 'object') continue
        const message = raw as ChatMessagePayload
        if (!isHumanChatPayload(message)) continue
        const id = nonEmptyId(message.id)
        const rpcId = nonEmptyId(message.source?.rpcId)
        if (id !== undefined && (admittedMessageIds.has(id) || transcriptMessageIds.has(id) || seenMessageIds.has(id) || canceledBucket.ids.has(id))) {
          continue
        }
        if (rpcId !== undefined && (admittedRpcIds.has(rpcId) || transcriptRpcIds.has(rpcId) || queuedRpcIds.has(rpcId) || canceledBucket.rpcIds.has(rpcId))) {
          continue
        }
        const text = messageText(message)
        if (text === '') continue
        if (id !== undefined) seenMessageIds.add(id)
        if (rpcId !== undefined) queuedRpcIds.add(rpcId)
        const key = id !== undefined ? `inbox:${id}` : rpcId !== undefined ? `inbox:${rpcId}` : `inbox:${bucket}:${index}`
        const channel = message.source?.kind === 'delivery'
          ? nonEmptyId(message.source.channel?.trim())
          : undefined
        const row: PendingChatUserMessage = {
          key,
          text,
          queued: running,
          ...(channel === undefined ? {} : { channel }),
        }
        if (running) queued.push(row)
        else transcript.push(row)
      }
    }
  }

  // 3. Queued/steering local echoes that have not yet appeared in the Host inbox projection.
  for (const submission of pendingSubmissions ?? []) {
    if (submission.placement === undefined || submission.placement === 'transcript') continue
    const requestId = nonEmptyId(submission.requestId)
    if (requestId === undefined || admittedRpcIds.has(requestId) || transcriptRpcIds.has(requestId) || queuedRpcIds.has(requestId)) {
      continue
    }
    const target: InboxTarget = submission.placement === 'steering' ? 'next-step' : 'next-turn'
    if (canceledByTarget[target].rpcIds.has(requestId)) continue
    const text = pendingSubmissionText(submission)
    if (text === '') continue
    queuedRpcIds.add(requestId)
    if (running) queued.push({ key: `pending:${requestId}`, text, queued: true })
    else transcript.push({ key: `pending:${requestId}`, text, queued: false })
  }

  return { transcript, queued }
}

/** Side-table lookup of image/file attachments per transcript/pending message key without altering `ChatMessage` shapes. */
export function chatUserAttachmentsByKey(
  entries: readonly ChatEntry[] | undefined,
  pendingSubmissions: readonly ChatPendingSubmission[] | undefined,
  inboxSnapshot: unknown,
): ReadonlyMap<string, readonly ChatUserAttachment[]> {
  const map = new Map<string, readonly ChatUserAttachment[]>()
  const seenUserKeys = new Map<string, number>()
  for (const event of orderedDurableEvents(entries)) {
    const seq = Number.isFinite(event.seq) ? event.seq : 0
    if (event.type === 'user/message' && isAppendOrigin(event) && isHumanChatPayload(event.data)) {
      if (messageText(event.data) === '') continue
      const key = nextUniqueKey(seenUserKeys, `user:${seq}`)
      const attachments = messageAttachments(event.data)
      if (attachments.length > 0) map.set(key, attachments)
    } else if (event.type === 'agent/inbox/spliced' && isHumanChatPayload(event.data?.message)) {
      const id = nonEmptyId(event.data.message.id)
      const rpcId = nonEmptyId(event.data.message.source?.rpcId)
      const attachments = messageAttachments(event.data.message)
      if (attachments.length > 0) map.set(`claimed:${id ?? rpcId ?? seq}`, attachments)
    }
  }
  for (const submission of pendingSubmissions ?? []) {
    const requestId = nonEmptyId(submission.requestId)
    if (requestId === undefined) continue
    const attachments = pendingSubmissionAttachments(submission)
    if (attachments.length > 0) map.set(`pending:${requestId}`, attachments)
  }
  if (inboxSnapshot !== null && typeof inboxSnapshot === 'object') {
    const record = inboxSnapshot as Record<string, unknown>
    for (const bucket of ['next-step', 'next-turn'] as const) {
      const items = record[bucket]
      if (!Array.isArray(items)) continue
      for (const [index, raw] of items.entries()) {
        if (raw === null || typeof raw !== 'object') continue
        const message = raw as ChatMessagePayload
        if (!isHumanChatPayload(message)) continue
        const attachments = messageAttachments(message)
        if (attachments.length === 0) continue
        const id = nonEmptyId(message.id)
        const rpcId = nonEmptyId(message.source?.rpcId)
        const key = id !== undefined ? `inbox:${id}` : rpcId !== undefined ? `inbox:${rpcId}` : `inbox:${bucket}:${index}`
        map.set(key, attachments)
      }
    }
  }
  return map
}

/** Text streamed by the open Assistant attempt, before its durable message settles. */
export function streamingAssistantText(entries: readonly ChatEntry[] | undefined): string {
  if (entries === undefined) return ''
  // ClientAssistantStream retains a successful attempt's transient rows until `step/end` (after tool calls);
  // suppress those chunks once the durable append-origin `assistant/message` for that `(turn, step)` is present.
  const settledSteps = new Set<string>()
  for (const entry of entries) {
    if (entry.type !== 'event') continue
    const { event } = entry
    if (event.type !== 'assistant/message' || !isAppendOrigin(event)) continue
    if (typeof event.data?.turn === 'number' && typeof event.data?.step === 'number') {
      settledSteps.add(`${event.data.turn}:${event.data.step}`)
    }
  }
  const attempts = new Map<string, string>()
  let last: string | undefined
  for (const entry of entries) {
    if (entry.type !== 'transient') continue
    const data = entry.event.data
    const attempt = data?.attemptId
    if (attempt === undefined) continue
    if (typeof data?.turn === 'number' && typeof data?.step === 'number'
      && settledSteps.has(`${data.turn}:${data.step}`)) {
      continue
    }
    if (!attempts.has(attempt)) attempts.set(attempt, '')
    const chunk = data?.chunk
    if (chunk?.type !== 'text-delta' || typeof chunk.text !== 'string') continue
    attempts.set(attempt, (attempts.get(attempt) ?? '') + chunk.text)
    last = attempt
  }
  if (last === undefined) return ''
  return (attempts.get(last) ?? '').trim()
}

/** Live reasoning / tool-call progress streamed by the open Assistant attempt before durable events settle. */
export function streamingProcessState(entries: readonly ChatEntry[] | undefined): StreamingProcessState | undefined {
  if (entries === undefined) return undefined
  const settledSteps = new Set<string>()
  for (const entry of entries) {
    if (entry.type !== 'event') continue
    const { event } = entry
    if (event.type !== 'assistant/message' || !isAppendOrigin(event)) continue
    if (typeof event.data?.turn === 'number' && typeof event.data?.step === 'number') {
      settledSteps.add(`${event.data.turn}:${event.data.step}`)
    }
  }
  const attempts = new Map<string, {
    reasoning: string
    activeToolName?: string
    activeToolArgs: string
  }>()
  let last: string | undefined
  for (const entry of entries) {
    if (entry.type !== 'transient') continue
    const data = entry.event.data
    const attempt = data?.attemptId
    if (attempt === undefined) continue
    if (typeof data?.turn === 'number' && typeof data?.step === 'number'
      && settledSteps.has(`${data.turn}:${data.step}`)) {
      continue
    }
    let state = attempts.get(attempt)
    if (state === undefined) {
      state = { reasoning: '', activeToolArgs: '' }
      attempts.set(attempt, state)
    }
    const chunk = data?.chunk
    if (chunk === undefined) continue
    if (chunk.type === 'reasoning-delta' && typeof chunk.text === 'string') {
      state.reasoning += chunk.text
      last = attempt
    } else if (chunk.type === 'block-start' && chunk.blockType === 'tool-call' && typeof chunk.name === 'string' && chunk.name !== '') {
      state.activeToolName = chunk.name
      state.activeToolArgs = ''
      last = attempt
    } else if (chunk.type === 'tool-call-delta') {
      if (typeof chunk.name === 'string' && chunk.name !== '') {
        if (state.activeToolName !== chunk.name) state.activeToolArgs = ''
        state.activeToolName = chunk.name
      }
      if (typeof chunk.argumentsDelta === 'string') {
        state.activeToolArgs += chunk.argumentsDelta
      }
      last = attempt
    }
  }
  if (last === undefined) return undefined
  const active = attempts.get(last)
  if (active === undefined) return undefined
  const reasoningText = redactTraceText(active.reasoning.trim())
  const activeToolName = active.activeToolName
  const activeToolLabel = activeToolName === undefined ? undefined : localizeToolAction(activeToolName)
  const activeToolTarget = activeToolName === undefined
    ? undefined
    : extractToolTargetHint(activeToolName, active.activeToolArgs)
  if (reasoningText === '' && activeToolName === undefined) return undefined
  return {
    reasoningText,
    ...(activeToolName === undefined ? {} : { activeToolName }),
    ...(activeToolLabel === undefined ? {} : { activeToolLabel }),
    ...(activeToolTarget === undefined ? {} : { activeToolTarget }),
  }
}

/** Read cached desktop preference for displaying COT / tool-trace process logs. */
export function storedShowProcessLogs(storage: ChatStorage | undefined): boolean | undefined {
  try {
    const raw = storage?.getItem(SHOW_PROCESS_LOGS_STORAGE_KEY)?.trim().toLowerCase()
    if (raw === 'true') return true
    if (raw === 'false') return false
    return undefined
  } catch {
    return undefined
  }
}

/** Persist desktop preference for displaying COT / tool-trace process logs locally. */
export function rememberShowProcessLogs(storage: ChatStorage | undefined, enabled: boolean): void {
  try {
    storage?.setItem(SHOW_PROCESS_LOGS_STORAGE_KEY, enabled ? 'true' : 'false')
  } catch {
    // Private-mode/quota refusal is non-fatal.
  }
}

/** Read a stored chat Session id, rejecting empty/whitespace values from a stale store. */
export function storedChatSession(storage: ChatStorage | undefined): string | undefined {
  try {
    const value = storage?.getItem(CHAT_SESSION_KEY)?.trim()
    return value === undefined || value === '' ? undefined : value
  } catch {
    return undefined
  }
}

/** Persist the dedicated chat Session; a browser refusing storage is not fatal to the chat. */
export function rememberChatSession(storage: ChatStorage | undefined, sessionId: string): void {
  try {
    storage?.setItem(CHAT_SESSION_KEY, sessionId)
  } catch {
    // A private-mode/quota failure only loses the reuse convenience, not the Session.
  }
}

/** Remove a stale id after its Session generation could not be opened. */
export function forgetChatSession(storage: ChatStorage | undefined): void {
  try {
    storage?.removeItem(CHAT_SESSION_KEY)
  } catch {
    // Nothing else to release.
  }
}

/** A retained Session whose history failed to open must be replaced, not shown as ready. */
function chatOpenFailed(reference: ChatReference): boolean {
  try {
    const snapshot = reference.binding.session.getSnapshot()
    return snapshot.openState === 'error' || snapshot.removed === true
  } catch {
    return true
  }
}

/** Abort reason for a cancelled acquisition; falls back when the caller gave the signal no reason. */
function abortReason(signal: AbortSignal | undefined): unknown {
  return signal?.reason ?? new Error('会话打开已取消。')
}

/** Read `aborted` through a call so control-flow narrowing is not retained across the awaits. */
function isAborted(signal: AbortSignal | undefined): boolean {
  return signal?.aborted === true
}

export interface OpenDedicatedChatOptions {
  readonly forceNew?: boolean
  readonly preferredSessionId?: string | null
  readonly onSessionReady?: (sessionId: string) => Promise<void> | void
}

/**
 * Open the dedicated chat Session: reuse the stored/preferred one when it is still openable (unless
 * `forceNew` is set), otherwise create one through the native Session controller and remember it.
 * `ready` resolves even when the Host failed to open the retained history (`openState: 'error'`), so
 * the snapshot decides. `signal` cancels the acquisition itself (the Host also stops waiting through
 * `retain`), so an unmounted chat surface cannot keep a hung open retained. The caller owns the
 * returned reference and must release it when the chat surface unmounts.
 */
export async function openDedicatedChatSession(
  sessions: ChatSessions,
  storage: ChatStorage | undefined,
  source: string = CHAT_REFERENCE_SOURCE,
  create: (() => Promise<string>) | undefined = undefined,
  signal?: AbortSignal,
  extra: OpenDedicatedChatOptions = {},
): Promise<ChatReference> {
  const candidates = extra.forceNew
    ? []
    : [...new Set([extra.preferredSessionId?.trim(), storedChatSession(storage)]
      .filter((id): id is string => typeof id === 'string' && id !== ''))]

  for (const candidateId of candidates) {
    let reference: ChatReference | undefined
    try {
      reference = sessions.retain(candidateId, { source, signal })
      await reference.ready
      if (!chatOpenFailed(reference)) {
        if (isAborted(signal)) throw abortReason(signal)
        rememberChatSession(storage, candidateId)
        try { await extra.onSessionReady?.(candidateId) } catch { /* non-fatal */ }
        return reference
      }
    } catch {
      // A stale generation or a failed open both fall through to the next candidate or a fresh Session.
    }
    if (isAborted(signal)) {
      // Cancellation is not a stale generation: keep the stored id for the next attempt.
      reference?.release()
      throw abortReason(signal)
    }
    reference?.release()
    if (candidateId === storedChatSession(storage)) forgetChatSession(storage)
  }

  const sessionId = create === undefined ? await sessions.create() : await create()
  if (isAborted(signal)) throw abortReason(signal)
  const reference = sessions.retain(sessionId, { source, signal })
  try {
    await reference.ready
  } catch (error) {
    reference.release()
    forgetChatSession(storage)
    throw isAborted(signal) ? abortReason(signal) : error
  }
  if (isAborted(signal)) {
    reference.release()
    forgetChatSession(storage)
    throw abortReason(signal)
  }
  if (chatOpenFailed(reference)) {
    reference.release()
    forgetChatSession(storage)
    throw new Error('新建的会话无法打开，请重试。')
  }
  rememberChatSession(storage, sessionId)
  try { await extra.onSessionReady?.(sessionId) } catch { /* non-fatal */ }
  return reference
}

/** Supported prompt-image media types; other blobs travel as ordinary files. */
const PROMPT_IMAGE_TYPES = new Set(['image/png', 'image/jpeg', 'image/webp', 'image/gif'])
const CLIPBOARD_IMAGE_EXT: Readonly<Record<string, string>> = {
  'image/png': 'png',
  'image/jpeg': 'jpg',
  'image/webp': 'webp',
  'image/gif': 'gif',
}

export function normalizeImageMediaType(type: string | undefined): string | undefined {
  if (typeof type !== 'string') return undefined
  const lower = type.trim().toLowerCase().split(';', 1)[0]?.trim() ?? ''
  if (lower === '') return undefined
  return lower === 'image/jpg' ? 'image/jpeg' : lower
}

export function isImageBlob(blob: Blob): boolean {
  const mediaType = normalizeImageMediaType((blob as Blob & { type?: unknown }).type as string | undefined)
  return mediaType !== undefined && PROMPT_IMAGE_TYPES.has(mediaType)
}

export function formatFileSize(bytes: number): string {
  if (!Number.isFinite(bytes) || bytes < 0) return '0 B'
  if (bytes < 1024) return `${Math.round(bytes)} B`
  if (bytes < 1024 * 1024) return `${(bytes / 1024).toFixed(1).replace(/\.0$/u, '')} KB`
  return `${(bytes / (1024 * 1024)).toFixed(1).replace(/\.0$/u, '')} MB`
}

function formatClipboardTimestamp(now: number): string {
  const date = new Date(now)
  const pad = (value: number) => String(value).padStart(2, '0')
  return `${date.getFullYear()}${pad(date.getMonth() + 1)}${pad(date.getDate())}-${pad(date.getHours())}${pad(date.getMinutes())}${pad(date.getSeconds())}`
}

function namedClipboardBlob(blob: Blob, stamp: string, index: number): Blob {
  const normalizedType = normalizeImageMediaType((blob as Blob & { type?: unknown }).type as string | undefined)
  const rawName = (blob as Blob & { name?: unknown }).name
  if (typeof rawName === 'string' && rawName.trim() !== '') {
    if (normalizedType === undefined || normalizedType === blob.type) return blob
    if (typeof File === 'function') return new File([blob], rawName.trim(), { type: normalizedType })
    return Object.assign(blob.slice(0, blob.size, normalizedType), { name: rawName.trim() })
  }
  const imageExt = normalizedType === undefined ? undefined : CLIPBOARD_IMAGE_EXT[normalizedType]
  const suffix = index > 0 ? `-${index + 1}` : ''
  const generatedName = imageExt !== undefined
    ? `screenshot-${stamp}${suffix}.${imageExt}`
    : `pasted-file-${stamp}${suffix}.bin`
  if (typeof File === 'function') {
    return new File([blob], generatedName, normalizedType === undefined ? undefined : { type: normalizedType })
  }
  const cloned = blob.slice(0, blob.size, normalizedType ?? blob.type)
  return Object.assign(cloned, { name: generatedName })
}

export function extractClipboardFiles(clipboardData: unknown, now = Date.now()): readonly Blob[] {
  if (clipboardData === null || typeof clipboardData !== 'object') return []
  const data = clipboardData as {
    items?: ArrayLike<{ kind?: unknown; getAsFile?: () => Blob | null }>
    files?: ArrayLike<Blob | null>
  }
  const rawFiles: Blob[] = []
  const seen = new Set<Blob>()
  const pushBlob = (candidate: Blob | null | undefined) => {
    if (candidate === null || candidate === undefined || typeof candidate !== 'object' || seen.has(candidate)) return
    seen.add(candidate)
    rawFiles.push(candidate)
  }
  const items = data.items
  if (items !== undefined && typeof items.length === 'number') {
    for (let index = 0; index < items.length; index += 1) {
      const item = items[index]
      if (item?.kind === 'file' && typeof item.getAsFile === 'function') {
        pushBlob(item.getAsFile())
      }
    }
  }
  if (rawFiles.length === 0 && data.files !== undefined && typeof data.files.length === 'number') {
    for (let index = 0; index < data.files.length; index += 1) {
      pushBlob(data.files[index])
    }
  }
  if (rawFiles.length === 0) return []
  const stamp = formatClipboardTimestamp(now)
  return rawFiles.map((blob, index) => namedClipboardBlob(blob, stamp, index))
}

const nameOf = (file: Blob): string | undefined => {
  const name = (file as Blob & { name?: unknown }).name
  return typeof name === 'string' && name !== '' ? name : undefined
}

const mediaTypeOf = (file: Blob): string | undefined => {
  const mediaType = (file as Blob & { type?: unknown }).type
  return normalizeImageMediaType(typeof mediaType === 'string' ? mediaType : undefined)
}

/** Upload a file/image and turn it into the native prompt part that cites its staged receipt. */
async function stagedPart(uploads: ChatUploads, sessionId: string, file: Blob): Promise<ChatPromptPart> {
  const name = nameOf(file)
  const mediaType = mediaTypeOf(file)
  if (mediaType !== undefined && PROMPT_IMAGE_TYPES.has(mediaType) && uploads.uploadImage !== undefined) {
    const result = await uploads.uploadImage(sessionId, file, mediaType, name)
    if (!result.ok) throw new ChatSendError(`附件上传被 Host 拒绝（${failureText(result.error)}）`)
    return { type: 'file', receiptId: result.value.receiptId }
  }
  const result = await uploads.upload(sessionId, file, name)
  if (!result.ok) throw new ChatSendError(`附件上传被 Host 拒绝（${failureText(result.error)}）`)
  return { type: 'file', receiptId: result.value.receiptId }
}

/** Local send failure with user-facing text, kept distinct from Host Remote failures. */
export class ChatSendError extends Error {
  override readonly name = 'ChatSendError'

  /** @param message - already display-ready Chinese text. */
  constructor(message: string) {
    super(message)
  }
}

export type ChatSendOutcome = Readonly<{ ok: true }> | Readonly<{ ok: false; error: string }>

/**
 * Upload ordered attachments, then submit one prompt through the native Session.
 * Nothing is reported as sent until the Host accepts the prompt; a failed upload
 * aborts the whole send and keeps the caller's draft/attachment state intact.
 */
export async function sendChatMessage(input: Readonly<{
  sessionId: string
  session: Pick<ChatSessionFace, 'prompt' | 'beginSubmission'>
  uploads?: ChatUploads | undefined
  text: string
  files?: readonly Blob[] | undefined
  signal?: AbortSignal | undefined
}>): Promise<ChatSendOutcome> {
  if (input.text.trim() === '' && (input.files === undefined || input.files.length === 0)) {
    return { ok: false, error: '消息不能为空。' }
  }
  let submission: ChatSubmissionHandle | undefined
  try {
    const fileParts: ChatPromptPart[] = []
    const pendingAttachments: ChatPendingAttachment[] = []
    for (const file of input.files ?? []) {
      if (input.uploads === undefined) {
        return { ok: false, error: '当前界面未提供附件上传服务（fileUpload 未加载），无法上传附件。' }
      }
      fileParts.push(await stagedPart(input.uploads, input.sessionId, file))
      const name = nameOf(file)
      const mediaType = mediaTypeOf(file)
      if (mediaType !== undefined && PROMPT_IMAGE_TYPES.has(mediaType) && input.uploads.uploadImage !== undefined) {
        pendingAttachments.push({ type: 'image', value: { previewUrl: '', ...(name === undefined ? {} : { name }) } })
      } else {
        pendingAttachments.push({
          type: 'file',
          value: { attachmentId: '', name: name ?? '', bytes: typeof file.size === 'number' ? file.size : 0 },
        })
      }
    }
    const content: ChatPromptPart[] = input.text.trim() === ''
      ? fileParts
      : [{ type: 'text', text: input.text }, ...fileParts]
    submission = input.session.beginSubmission?.({
      mode: 'queue',
      text: input.text.trim() === '' ? '' : input.text,
      attachments: pendingAttachments,
    })
    const result = submission === undefined
      ? await input.session.prompt(content, 'queue', input.signal)
      : await input.session.prompt(content, 'queue', input.signal, submission.requestId)
    if (!result.ok) {
      submission?.abandon()
      return { ok: false, error: `消息未发送（${failureText(result.error)}）` }
    }
    return { ok: true }
  } catch (error) {
    submission?.abandon()
    return { ok: false, error: error instanceof Error ? boundedText(error.message) : '消息未发送，稍后重试。' }
  }
}

const PERMISSION_LABELS: Readonly<Record<string, string>> = {
  'read-only': '只读',
  'workspace-write': '工作区写入',
  'danger-full-access': '完全自主（沙箱保护）',
  'auto': '自动审查',
  'custom': '自定义',
}

/** Display label for one permission value, preferring the product label over a raw key. */
export function permissionLabel(value: string | undefined, catalog?: PermissionCatalog): string {
  if (value === undefined || value === '') return '权限不可用'
  const builtIn = PERMISSION_LABELS[value]
  if (builtIn !== undefined) return builtIn
  const option = catalog?.options.find(item => item.value === value)
  return option === undefined ? value : option.name
}

/** High-risk presets need an explicit in-panel confirmation before the native command runs. */
export function requiresPermissionConfirmation(value: string): boolean {
  return value === 'danger-full-access' || value === 'auto'
}

/** Current value of the Session `permissions` projection; absence means no permission service. */
export function permissionValue(snapshot: unknown): string | undefined {
  if (snapshot === null || typeof snapshot !== 'object') return undefined
  const value = (snapshot as { currentValue?: unknown }).currentValue
  return typeof value === 'string' && value !== '' ? value : undefined
}

/** Options for the permission select, including a current value the catalog does not list. */
export function permissionOptions(catalog: PermissionCatalog, current: string | undefined):
readonly Readonly<{ value: string; name: string }>[] {
  const options = catalog.options.map(option => ({ value: option.value, name: option.name }))
  if (current !== undefined && current !== '' && !options.some(option => option.value === current)) {
    return [...options, { value: current, name: permissionLabel(current) }]
  }
  return options
}

/** Current value of the Session `modelSelection` projection (`next`/`pending` override `lastUsed`). */
export function modelSelectionFromProjection(snapshot: unknown): Readonly<{ provider: string; model: string; reasoningEffort?: string }> | undefined {
  if (snapshot === null || typeof snapshot !== 'object') return undefined
  const record = snapshot as { next?: unknown; pending?: unknown; lastUsed?: unknown }
  const pick = (candidate: unknown) => {
    if (candidate === null || typeof candidate !== 'object') return undefined
    const sel = candidate as { provider?: unknown; model?: unknown; reasoningEffort?: unknown }
    if (typeof sel.provider !== 'string' || sel.provider.trim() === '' || typeof sel.model !== 'string' || sel.model.trim() === '') {
      return undefined
    }
    const effort = typeof sel.reasoningEffort === 'string' && sel.reasoningEffort.trim() !== '' ? sel.reasoningEffort.trim() : undefined
    return {
      provider: sel.provider.trim(),
      model: sel.model.trim(),
      ...(effort === undefined ? {} : { reasoningEffort: effort }),
    }
  }
  return pick(record.next) ?? pick(record.pending) ?? pick(record.lastUsed)
}

/** Browser localStorage when the embedding actually provides a usable one. */
export function browserStorage(): ChatStorage | undefined {
  try {
    const storage = (globalThis as { localStorage?: unknown }).localStorage
    if (storage === null || typeof storage !== 'object') return undefined
    const candidate = storage as Partial<ChatStorage>
    if (typeof candidate.getItem !== 'function' || typeof candidate.setItem !== 'function'
      || typeof candidate.removeItem !== 'function') return undefined
    return storage as ChatStorage
  } catch {
    return undefined
  }
}

/** Browser SpeechRecognition constructor, including the WebKit-prefixed spelling. */
export function browserSpeechRecognition(): SpeechRecognitionConstructor | undefined {
  try {
    const scope = globalThis as { SpeechRecognition?: unknown; webkitSpeechRecognition?: unknown }
    for (const candidate of [scope.SpeechRecognition, scope.webkitSpeechRecognition]) {
      if (typeof candidate === 'function') return candidate as SpeechRecognitionConstructor
    }
  } catch {
    // A locked-down embedding may deny access to the global; treat it as unsupported.
  }
  return undefined
}

/** Document language used for recognition/synthesis; a safe Chinese default. */
export function browserLang(): string {
  try {
    const document = (globalThis as { document?: { documentElement?: { lang?: string } } }).document
    const lang = document?.documentElement?.lang
    return typeof lang === 'string' && lang !== '' ? lang : 'zh-CN'
  } catch {
    return 'zh-CN'
  }
}

type SpeechSynthesisLike = Readonly<{ speak(utterance: unknown): void; cancel(): void }>
type UtteranceConstructor = new (text: string) => { text: string; lang: string }

/** Speak text with the browser's built-in synthesis; false means this browser cannot. */
export function speakInBrowser(text: string): boolean {
  try {
    const synthesis = (globalThis as { speechSynthesis?: SpeechSynthesisLike }).speechSynthesis
    const Utterance = (globalThis as { SpeechSynthesisUtterance?: UtteranceConstructor }).SpeechSynthesisUtterance
    if (synthesis === undefined || typeof Utterance !== 'function' || text.trim() === '') return false
    synthesis.cancel()
    const utterance = new Utterance(text)
    utterance.lang = browserLang()
    synthesis.speak(utterance)
    return true
  } catch {
    return false
  }
}

/** Whether browser speech synthesis is installed; keeps the read-aloud button honest. */
export function browserSpeechSynthesisAvailable(): boolean {
  try {
    const scope = globalThis as { speechSynthesis?: unknown; SpeechSynthesisUtterance?: unknown }
    return typeof scope.speechSynthesis === 'object' && scope.speechSynthesis !== null
      && typeof scope.SpeechSynthesisUtterance === 'function'
  } catch {
    return false
  }
}
