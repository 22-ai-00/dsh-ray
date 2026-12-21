import { createHash } from 'node:crypto'
import {
  redactOwnerVisibleDiagnostic,
  type DeliveryProgressIntent,
  type DeliveryProgressJournal,
  type DeliveryProgressRecord,
  type DeliveryProgressUpdate,
} from '@dsh-ray/assistant-delivery'
import {
  formatProgressStepText,
  formatProgressToolArguments,
  formatProgressToolResult,
  formatProgressToolTitle,
} from './progress-format.js'
import { renderLarkMessage } from './sdk.js'
import type { LarkProgressEvent, LarkProgressHandle, LarkTransport } from './types.js'

const INITIAL_STREAM_INTERVAL_MS = 400
const MAX_STREAM_INTERVAL_MS = 6_400
const MAX_STREAM_RATE_LIMIT_STRIKES = 3

function markdownRawCard(markdown: string): Readonly<Record<string, unknown>> {
  const rendered = renderLarkMessage({ markdown })
  return JSON.parse(rendered.content) as Readonly<Record<string, unknown>>
}

function isRateLimitError(error: unknown): boolean {
  if (typeof error === 'object' && error !== null && 'code' in error) {
    const code = (error as { code?: unknown }).code
    if (code === 'rate_limited' || code === 'rate-limited' || code === 429) return true
  }
  const msg = error instanceof Error ? error.message : String(error)
  return /rate.?limit|too many requests|\b429\b/iu.test(msg)
}

interface DeferredForegroundStart {
  readonly startedIntent: Readonly<DeliveryProgressIntent>
  readonly buffered: Readonly<DeliveryProgressIntent>[]
  timer: ReturnType<typeof setTimeout>
  materialized: boolean
}

interface WorkerProgressCardState {
  readonly messageId: string
  readonly chatId: string
  lastMarkdown: string
}

interface StreamDraftState {
  messageId?: string
  readonly createdAt: number
  lastText: string
  lastEmitAt: number
  minIntervalMs: number
  rateLimitStrikes: number
  disabled: boolean
}

const STREAM_DRAFT_MAX_ENTRIES = 64
const STREAM_DRAFT_TTL_MS = 600_000

const MAX_EVENT_CONTENT_CHARS = 4_096
const MAX_VISIBLE_TEXT_CHARS = 1_500
const MAX_TRACKED_TOOL_CALLS = 200
let lastTimestamp = 0

function bounded(value: string, limit = MAX_VISIBLE_TEXT_CHARS): string {
  const characters = [...value]
  return characters.length <= limit ? value : `${characters.slice(0, limit - 1).join('')}…`
}

function boundedLabel(value: string, limit: number): string {
  return bounded(redactOwnerVisibleDiagnostic(value).replace(/[\p{Cc}\p{Cf}]/gu, '�'), limit)
}

/** Preserve ordinary provider ids while making truncation and control cleanup collision-resistant. */
function progressIdentity(value: string, limit = 240): string {
  const characters = [...value]
  if (value !== '' && characters.length <= limit && /^[A-Za-z0-9][A-Za-z0-9._:-]*$/u.test(value)) return value
  const safe = value.replace(/[^A-Za-z0-9._:-]/gu, '_')
  const digest = createHash('sha256').update(value).digest('hex').slice(0, 16)
  const suffix = `-${digest}`
  const prefix = [...safe].slice(0, Math.max(0, limit - suffix.length)).join('') || 'call'
  return `${prefix}${suffix}`
}

function encodedWithBoundedText(
  value: string,
  replace: (text: string) => Record<string, unknown>,
): string | undefined {
  const characters = [...value]
  let low = 0
  let high = characters.length
  let accepted: string | undefined
  while (low <= high) {
    const middle = Math.floor((low + high) / 2)
    const text = middle === characters.length
      ? value
      : `${characters.slice(0, Math.max(0, middle - 1)).join('')}…`
    const encoded = JSON.stringify({ ...replace(text), truncated: true })
    if (encoded.length <= MAX_EVENT_CONTENT_CHARS) {
      accepted = encoded
      low = middle + 1
    } else {
      high = middle - 1
    }
  }
  return accepted
}

function progressEvent(eventType: string, content: object): LarkProgressEvent {
  let encoded = JSON.stringify(content)
  if (encoded.length > MAX_EVENT_CONTENT_CHARS) {
    const record = content as Record<string, unknown>
    if (typeof record.delta === 'string') {
      encoded = encodedWithBoundedText(record.delta, delta => ({ ...record, delta }))
        ?? JSON.stringify({ truncated: true })
    } else if (record.content !== null && typeof record.content === 'object'
      && typeof (record.content as Record<string, unknown>).code === 'string') {
      const nested = record.content as Record<string, unknown>
      encoded = encodedWithBoundedText(nested.code as string, code => ({
        ...record,
        content: { ...nested, code },
      })) ?? JSON.stringify({ truncated: true })
    } else if (typeof record.message === 'string') {
      encoded = encodedWithBoundedText(record.message, message => ({ ...record, message }))
        ?? JSON.stringify({ truncated: true })
    } else {
      encoded = JSON.stringify({ truncated: true })
    }
  }
  lastTimestamp = Math.max(Date.now(), lastTimestamp + 1)
  return {
    eventType,
    content: encoded,
    timestamp: String(lastTimestamp),
  }
}

function textEvents(messageId: string, text: string): LarkProgressEvent[] {
  return [
    // `message_cot` has two independent payload conventions. Its HTTP envelope
    // is OpenAPI snake_case, while each event's JSON `content` is an AG-UI event
    // payload and therefore uses its camelCase fields. Sending OpenAPI-shaped
    // JSON here makes Feishu render that JSON literally instead of a COT bubble.
    progressEvent('TEXT_MESSAGE_START', { messageId, role: 'assistant' }),
    progressEvent('TEXT_MESSAGE_CONTENT', { messageId, delta: bounded(text) }),
    progressEvent('TEXT_MESSAGE_END', { messageId }),
  ]
}

function todoText(update: Extract<DeliveryProgressUpdate, { kind: 'todos' }>): string {
  const marker = { pending: '⏳', in_progress: '🔄', completed: '✅' } as const
  return update.todos.slice(0, 20)
    .map(todo => `${marker[todo.status]} ${bounded(redactOwnerVisibleDiagnostic(todo.content), 240)}`)
    .join('\n')
}

const ACP_PROVIDER_ERROR_CODES = new Set([
  'ACP_PROTOCOL_ERROR',
  'ACP_PROCESS_FAILED',
  'ACP_TIMEOUT',
  'ACP_MODEL_UNAVAILABLE',
  'ACP_IMAGE_UNSUPPORTED',
  'ACP_PROMPT_INVALID',
  'ACP_ABORTED',
  'CLI_NOT_FOUND',
  'LOCAL_SESSION_CWD_REQUIRED',
  'UNSUPPORTED_REASONING_EFFORT',
])

interface ProgressRenderContext {
  readonly hasProgressContent: boolean
  readonly toolName?: string
}

function updateEvents(
  update: DeliveryProgressUpdate,
  chatId: string,
  sequence: number,
  step: number,
  showDetails: boolean,
  context: ProgressRenderContext,
): LarkProgressEvent[] {
  if (update.kind === 'started') return [
    progressEvent('RUN_STARTED', { threadId: chatId, runId: `delivery-${sequence}` }),
    ...textEvents(`status-${sequence}`, '正在分析请求并制定执行步骤…'),
  ]
  if (update.kind === 'step') {
    // A turn may produce no tool or todo event, so its neutral phase can be the only panel content.
    // Each step needs its own messageId: reusing one id would make every later step overwrite the
    // previous bubble instead of appending a new one.
    const formatted = formatProgressStepText(update.text, context.hasProgressContent)
    return formatted === undefined ? [] : textEvents(`step-${sequence}-${step}`, formatted)
  }
  if (update.kind === 'tool-started') {
    const callId = progressIdentity(update.callId)
    const toolName = boundedLabel(update.toolName, 240)
    const title = boundedLabel(
      formatProgressToolTitle(update.toolName, showDetails ? update.argumentsPreview : undefined, showDetails),
      120,
    )
    return [
      progressEvent('TOOL_CALL_START', {
        toolCallId: callId,
        icon: 'default',
        title,
        toolCallName: toolName,
      }),
      ...(showDetails && update.argumentsPreview !== undefined
        ? [progressEvent('TOOL_CALL_ARGS', {
            toolCallId: callId,
            delta: bounded(formatProgressToolArguments(update.toolName, update.argumentsPreview)),
          })]
        : []),
      progressEvent('TOOL_CALL_END', { toolCallId: callId }),
    ]
  }
  if (update.kind === 'tool-finished') {
    const callId = progressIdentity(update.callId)
    return [progressEvent('TOOL_CALL_RESULT', {
      messageId: `result-${callId}`,
      toolCallId: callId,
      role: 'tool',
      content: {
        type: 'code',
        code: showDetails && update.resultPreview !== undefined
          ? bounded(formatProgressToolResult(context.toolName, update.resultPreview, update.failed))
          : (update.failed ? '执行失败' : '已完成'),
      },
      ...(update.failed ? { error: showDetails
        ? boundedLabel(update.code ?? 'TOOL_FAILED', 80)
        : 'TOOL_FAILED' } : {}),
    })]
  }
  if (update.kind === 'todos') {
    const text = todoText(update)
    return text === '' ? [] : textEvents(`todos-${sequence}-${step}`, text)
  }
  if (update.kind === 'text-stream') {
    return []
  }
  if (update.kind === 'paused') return [
    ...textEvents(`paused-${sequence}-${step}`, '任务已保存，维护重启后将自动继续。'),
    progressEvent('RUN_FINISHED', { threadId: chatId, runId: `delivery-${sequence}`, status: 'done' }),
  ]
  if (update.kind === 'completed') return [progressEvent('RUN_FINISHED', {
    threadId: chatId, runId: `delivery-${sequence}`, status: 'done',
  })]
  // A failed turn may have produced no step at all (the provider can fail before any output), so
  // state the failure in the panel body too; RUN_ERROR alone leaves the surface on its opening line.
  if (update.code === 'agent-task-timeout') return [
    ...textEvents(`failed-${sequence}-${step}`, '本次等待已超时；已有操作的结果尚未确认，不会自动重跑。'),
    progressEvent('RUN_ERROR', { message: '任务等待已超时，结果尚未确认。', code: 'TASK_TIMEOUT' }),
  ]
  if (update.code === 'INTERRUPTED_RESULT_UNKNOWN') return [
    ...textEvents(`failed-${sequence}-${step}`, '执行被中断，已有操作的结果尚未确认。'),
    progressEvent('RUN_ERROR', { message: '执行被中断，结果尚未确认。', code: 'TASK_RESULT_UNKNOWN' }),
  ]
  if (update.code === 'service-reload-interrupted') return [
    ...textEvents(`failed-${sequence}-${step}`, '服务热更新/重载中断了本次等待，不会自动重跑；请查看最新状态通知。'),
    progressEvent('RUN_ERROR', { message: '服务热更新/重载中断了本次等待。', code: 'SERVICE_RELOAD_INTERRUPTED' }),
  ]
  if (update.code === 'config-reload-interrupted') return [
    ...textEvents(`failed-${sequence}-${step}`, '配置更新触发服务重载，已中断本次等待，不会自动重跑；请查看最新状态通知。'),
    progressEvent('RUN_ERROR', { message: '配置更新触发服务重载，已中断本次等待。', code: 'CONFIG_RELOAD_INTERRUPTED' }),
  ]
  if (update.code === 'user-stopped') return [
    ...textEvents(`failed-${sequence}-${step}`, '已响应停止请求，结束本次等待。'),
    progressEvent('RUN_ERROR', { message: '已结束本次等待。', code: 'TASK_STOPPED' }),
  ]
  if (update.code === 'new-session') return [
    ...textEvents(`failed-${sequence}-${step}`, '当前任务已结束，停止本次等待。'),
    progressEvent('RUN_ERROR', { message: '当前任务已结束，停止本次等待。', code: 'TASK_STOPPED' }),
  ]
  if (update.code === 'CONTENT_REFUSED' || update.code === 'ACP_REFUSAL') return [
    ...textEvents(`failed-${sequence}-${step}`, '模型提供方拒绝了本次请求。'),
    progressEvent('RUN_ERROR', { message: '模型提供方拒绝了本次请求。', code: 'CONTENT_REFUSED' }),
  ]
  if (
    update.code === 'agent-turn-missing-credential'
    || update.code === 'ACP_AUTH_REQUIRED'
    || update.code === 'ACP_ENTITLEMENT_REQUIRED'
  ) return [
    ...textEvents(`failed-${sequence}-${step}`, '任务未完成：模型凭据缺失或登录态失效，不会自动重跑。请检查凭据或切换模型后重试。'),
    progressEvent('RUN_ERROR', { message: '模型凭据缺失或登录态失效。', code: 'MISSING_CREDENTIAL' }),
  ]
  if (
    update.code === 'agent-turn-prompt-limit'
    || update.code === 'ACP_OUTPUT_LIMIT'
    || update.code === 'CONTEXT_WINDOW_EXCEEDED'
  ) return [
    ...textEvents(`failed-${sequence}-${step}`, '任务未完成：上下文或提示词体积超出上限（自动上下文裁剪后仍超出当前模型限制），不会自动重跑。无需手动管理上下文，可缩小单次读取/命令范围或用 /model 切换更大上限模型后重试。'),
    progressEvent('RUN_ERROR', { message: '上下文或提示词体积超出上限。', code: 'PROMPT_LIMIT' }),
  ]
  if (update.code === 'agent-turn-rate-limited') return [
    ...textEvents(`failed-${sequence}-${step}`, '任务未完成：上游模型接口触发频率（TPM/RPM）或供应商额度限制（非助手自身限额），不会自动重跑。请稍后重试或用 /model 切换模型。'),
    progressEvent('RUN_ERROR', { message: '上游模型接口触发频率或供应商额度限制。', code: 'RATE_LIMITED' }),
  ]
  if (
    update.code === 'agent-turn-provider-aborted'
    || (update.code !== undefined && ACP_PROVIDER_ERROR_CODES.has(update.code))
  ) {
    const safeCode = !showDetails || update.code === 'agent-turn-provider-aborted'
      ? undefined
      : boundedLabel(update.code, 80)
    return [
      ...textEvents(
        `failed-${sequence}-${step}`,
        safeCode === undefined
          ? '任务未完成：外部 ACP 运行器或模型流中断，已停止等待。'
          : `任务未完成：外部 ACP 运行器或模型流中断（${safeCode}）。`,
      ),
      progressEvent('RUN_ERROR', {
        message: safeCode === undefined ? '外部 ACP 运行器或模型流中断。' : `任务未完成：${safeCode}`,
        code: update.code === 'ACP_PROTOCOL_ERROR' && showDetails ? 'ACP_PROTOCOL_ERROR' : 'PROVIDER_ABORTED',
      }),
    ]
  }
  if (update.code === 'agent-turn-runtime-failed') return [
    ...textEvents(`failed-${sequence}-${step}`, '任务未完成：模型或运行环境发生异常，已停止等待。请发送 /status 查看状态后重试。'),
    progressEvent('RUN_ERROR', { message: '模型或运行环境异常。', code: 'AGENT_RUNTIME_FAILED' }),
  ]
  const code = !showDetails || update.code === undefined ? undefined : boundedLabel(update.code, 80)
  return [
    ...textEvents(`failed-${sequence}-${step}`,
      code === undefined ? '任务未完成' : `任务未完成（${code}）`),
    progressEvent('RUN_ERROR', {
      message: code === undefined ? '任务未完成' : `任务未完成：${code}`,
      code: 'TASK_FAILED',
    }),
  ]
}

interface LiveProgress {
  handle: LarkProgressHandle
  chatId: string
  sequence: number
  /** Monotonic per-run counter that keeps each appended step/todo bubble on its own messageId. */
  step: number
  /** Detail authority is fixed when the provider handle is created; later intents cannot widen it. */
  showDetails: boolean
  targetKey: string
  hasProgressContent: boolean
  readonly toolNames: Map<string, string>
}

function trackToolCall(run: LiveProgress, callId: string, toolName: string): void {
  if (!run.toolNames.has(callId) && run.toolNames.size >= MAX_TRACKED_TOOL_CALLS) {
    const oldest = run.toolNames.keys().next().value
    if (oldest !== undefined) run.toolNames.delete(oldest)
  }
  run.toolNames.set(callId, toolName)
}

function consumeToolName(run: LiveProgress, update: DeliveryProgressUpdate): string | undefined {
  if (update.kind !== 'tool-finished') return undefined
  const toolName = run.toolNames.get(update.callId)
  run.toolNames.delete(update.callId)
  return toolName
}

/** Serial, best-effort renderer for Feishu's native agent progress message. */
export class LarkProgressPresenter {
  private readonly runs = new Map<string, LiveProgress>()
  private readonly queues = new Map<string, Promise<void>>()
  private readonly deferredStarts = new Map<string, DeferredForegroundStart>()
  private readonly workerCards = new Map<string, WorkerProgressCardState>()
  private readonly streamDrafts = new Map<string, StreamDraftState>()
  private journal: DeliveryProgressJournal | undefined
  private credentialFingerprint: string | undefined
  private closed = false
  private sequence = 0

  constructor(
    private readonly transport: LarkTransport,
    private enabled: boolean,
    private details: 'off' | 'direct',
    private readonly onFailure: (error: unknown) => void,
    /**
     * WP19 stage 2c opt-in. When false (default) non-terminal `background`
     * updates, such as native Goal continuation rounds, are not rendered.
     */
    private showBackground = false,
    private foregroundDelayMs = 0,
  ) {}

  updateOptions(options: {
    enabled: boolean
    details: 'off' | 'direct'
    showBackground: boolean
    foregroundDelayMs?: number
  }): void {
    this.enabled = options.enabled
    this.details = options.details
    this.showBackground = options.showBackground
    if (options.foregroundDelayMs !== undefined) {
      this.foregroundDelayMs = Math.max(0, Math.trunc(options.foregroundDelayMs))
    }
  }

  bindJournal(journal: DeliveryProgressJournal | undefined, credentialFingerprint: string | undefined): void {
    this.closed = false
    this.journal = journal
    this.credentialFingerprint = credentialFingerprint
  }

  stop(): void {
    this.closed = true
    for (const deferred of this.deferredStarts.values()) {
      clearTimeout(deferred.timer)
    }
    this.deferredStarts.clear()
    this.workerCards.clear()
    this.streamDrafts.clear()
  }

  consumeStreamDraft(bindingId: string, eventId: string): { readonly messageId: string } | undefined {
    const key = JSON.stringify([bindingId, eventId])
    const draft = this.streamDrafts.get(key)
    this.streamDrafts.delete(key)
    if (draft?.messageId === undefined) return undefined
    return { messageId: draft.messageId }
  }

  private cancelDeferred(key: string): void {
    const deferred = this.deferredStarts.get(key)
    if (deferred === undefined) return
    clearTimeout(deferred.timer)
    this.deferredStarts.delete(key)
  }

  private async applyWorkerProgress(key: string, intent: Readonly<DeliveryProgressIntent>): Promise<void> {
    if (this.closed) return
    const chatId = intent.target.conversation.chat
    const update = intent.update
    const card = this.workerCards.get(key)
    const terminal = update.kind === 'completed' || update.kind === 'failed' || update.kind === 'paused'

    const bodyFor = (): string | undefined => {
      if (update.kind === 'started') return '⏳ **后台任务已启动**，正在准备执行…'
      if (update.kind === 'step') return `⏳ ${bounded(update.text, MAX_VISIBLE_TEXT_CHARS)}`
      if (update.kind === 'completed') {
        const prev = card?.lastMarkdown ? `${card.lastMarkdown.replace(/^⏳\s*/u, '')}\n\n` : ''
        return `${prev}✅ 后台任务已完成。`
      }
      if (update.kind === 'paused') {
        const prev = card?.lastMarkdown ? `${card.lastMarkdown.replace(/^⏳\s*/u, '')}\n\n` : ''
        return `${prev}⏸️ 后台任务已暂挂或交回前台协调。`
      }
      if (update.kind === 'failed') {
        const prev = card?.lastMarkdown ? `${card.lastMarkdown.replace(/^⏳\s*/u, '')}\n\n` : ''
        return `${prev}${update.code === 'user-stopped' ? '🛑 后台任务已取消。' : '⚠️ 后台任务未顺利完成。'}`
      }
      return undefined
    }
    const markdown = bodyFor()
    if (markdown === undefined) return

    if (card === undefined) {
      if (terminal) return
      const res = await this.transport.send(chatId, { markdown }, {
        requestKey: `worker-progress:${createHash('sha256').update(key).digest('hex').slice(0, 16)}`,
      })
      this.workerCards.set(key, { messageId: res.messageId, chatId, lastMarkdown: markdown })
      return
    }
    if (markdown === card.lastMarkdown && !terminal) return
    card.lastMarkdown = markdown
    if (this.transport.updateRawCard !== undefined) {
      await this.transport.updateRawCard(card.messageId, markdownRawCard(markdown), new AbortController().signal)
    }
    if (terminal) {
      this.workerCards.delete(key)
    }
  }

  private async applyTextStream(key: string, intent: Readonly<DeliveryProgressIntent>): Promise<void> {
    if (this.closed || intent.update.kind !== 'text-stream') return
    if (this.transport.updateRawCard === undefined) return
    this.cancelDeferred(key)
    const now = Date.now()
    let draft = this.streamDrafts.get(key)
    if (draft === undefined) {
      for (const [existingKey, existingDraft] of this.streamDrafts) {
        if ((now - existingDraft.createdAt) >= STREAM_DRAFT_TTL_MS) {
          this.streamDrafts.delete(existingKey)
        }
      }
      while (this.streamDrafts.size >= STREAM_DRAFT_MAX_ENTRIES) {
        const oldestKey = this.streamDrafts.keys().next().value
        if (oldestKey === undefined) break
        this.streamDrafts.delete(oldestKey)
      }
      draft = {
        createdAt: now,
        lastText: '',
        lastEmitAt: 0,
        minIntervalMs: INITIAL_STREAM_INTERVAL_MS,
        rateLimitStrikes: 0,
        disabled: false,
      }
      this.streamDrafts.set(key, draft)
    }
    if (draft.disabled) return
    const nextText = bounded(intent.update.text, 12_000)
    if (nextText === '' || nextText === draft.lastText) return
    if (draft.lastEmitAt > 0 && (now - draft.lastEmitAt) < draft.minIntervalMs) return
    const markdown = `${nextText} ▍`
    try {
      if (draft.messageId === undefined) {
        const res = await this.transport.send(intent.target.conversation.chat, { markdown }, {
          replyTo: intent.eventId,
          requestKey: `stream-draft:${createHash('sha256').update(key).digest('hex').slice(0, 16)}`,
        })
        draft.messageId = res.messageId
      } else {
        await this.transport.updateRawCard(draft.messageId, markdownRawCard(markdown), new AbortController().signal)
      }
      draft.lastText = nextText
      draft.lastEmitAt = Date.now()
      draft.rateLimitStrikes = 0
      draft.minIntervalMs = INITIAL_STREAM_INTERVAL_MS
    } catch (error) {
      if (isRateLimitError(error)) {
        draft.rateLimitStrikes += 1
        draft.minIntervalMs = Math.min(MAX_STREAM_INTERVAL_MS, draft.minIntervalMs * 2)
        draft.lastEmitAt = Date.now()
        if (draft.rateLimitStrikes >= MAX_STREAM_RATE_LIMIT_STRIKES) {
          draft.disabled = true
        }
        return
      }
      throw error
    }
  }

  private fromRecord(key: string, record: DeliveryProgressRecord): LiveProgress | undefined {
    if (record.providerHandle === undefined) return undefined
    let handle: LarkProgressHandle
    try {
      const parsed = JSON.parse(record.providerHandle) as LarkProgressHandle
      if (typeof parsed.cotId !== 'string' || typeof parsed.messageId !== 'string'
        || parsed.cotId === '' || parsed.messageId === '') return undefined
      handle = parsed
    } catch { return undefined }
    const run: LiveProgress = {
      handle, chatId: record.target.conversation.chat, sequence: record.sequence,
      step: record.step, showDetails: record.showDetails && record.target.conversation.kind === 'dm',
      targetKey: JSON.stringify(record.target),
      hasProgressContent: true,
      toolNames: new Map(),
    }
    this.sequence = Math.max(this.sequence, run.sequence)
    this.runs.set(key, run)
    return run
  }

  async recover(channel: string, account: string): Promise<void> {
    const journal = this.journal
    const fingerprint = this.credentialFingerprint
    if (!this.enabled || journal === undefined || fingerprint === undefined) return
    for (const record of await journal.recover(channel, account, fingerprint, 1_000)) {
      if (this.closed) return
      if (record.terminal === undefined) continue
      await this.publish({ bindingId: record.bindingId, eventId: record.eventId,
        target: record.target, update: record.terminal })
    }
  }

  private showDetails(intent: Readonly<DeliveryProgressIntent>): boolean {
    return this.details === 'direct' && intent.target.conversation.kind === 'dm'
  }

  async publish(intent: Readonly<DeliveryProgressIntent>): Promise<void> {
    if (!this.enabled || this.closed) return
    const terminal = intent.update.kind === 'completed' || intent.update.kind === 'failed'
      || intent.update.kind === 'paused'
    // Background work never opens an owner-visible card, and is hidden by
    // default. Terminals always pass so an existing foreground card still closes.
    if (intent.origin === 'background'
      && (intent.update.kind === 'started' || (!terminal && !this.showBackground))) return
    const key = JSON.stringify([intent.bindingId, intent.eventId])
    if (intent.origin === 'worker') {
      const previous = this.queues.get(key) ?? Promise.resolve()
      const current = previous.then(() => this.applyWorkerProgress(key, intent)).catch(this.onFailure)
      this.queues.set(key, current)
      await current
      if (terminal && this.queues.get(key) === current) this.queues.delete(key)
      return
    }
    if (intent.update.kind === 'text-stream') {
      const previous = this.queues.get(key) ?? Promise.resolve()
      const current = previous.then(() => this.applyTextStream(key, intent)).catch(this.onFailure)
      this.queues.set(key, current)
      await current
      return
    }
    if (intent.update.kind === 'failed') {
      this.streamDrafts.delete(key)
    }
    // Delayed foreground card creation: short fast-lane replies finish within foregroundDelayMs
    // without popping a robotic "正在处理请求…" card.
    if (this.foregroundDelayMs > 0) {
      if (intent.update.kind === 'started' && !this.runs.has(key) && !this.deferredStarts.has(key)) {
        const deferred: DeferredForegroundStart = {
          startedIntent: intent,
          buffered: [],
          materialized: false,
          timer: setTimeout(() => {
            const pending = this.deferredStarts.get(key)
            if (pending === undefined || pending.materialized || this.closed) return
            pending.materialized = true
            this.deferredStarts.delete(key)
            const prev = this.queues.get(key) ?? Promise.resolve()
            const flush = prev.then(async () => {
              await this.apply(key, pending.startedIntent)
              for (const item of pending.buffered) {
                await this.apply(key, item)
              }
            }).catch(this.onFailure)
            this.queues.set(key, flush)
          }, this.foregroundDelayMs),
        }
        deferred.timer.unref?.()
        this.deferredStarts.set(key, deferred)
        return
      }
      const pending = this.deferredStarts.get(key)
      if (pending !== undefined && !pending.materialized) {
        if (intent.update.kind === 'completed') {
          this.cancelDeferred(key)
          return
        }
        if (intent.update.kind === 'failed' || intent.update.kind === 'paused') {
          // Always materialize the card before failed/paused terminals so RUN_ERROR / pause notices are never lost.
          this.cancelDeferred(key)
          const prev = this.queues.get(key) ?? Promise.resolve()
          const materialized = prev.then(async () => {
            await this.apply(key, pending.startedIntent)
            for (const item of pending.buffered) {
              await this.apply(key, item)
            }
          }).catch(this.onFailure)
          this.queues.set(key, materialized)
          await materialized
          // Fall through to journal.stageTerminal + apply(key, intent) below.
        } else {
          pending.buffered.push(intent)
          return
        }
      }
    }
    if (terminal && this.journal !== undefined && this.credentialFingerprint !== undefined) {
      try {
        // This durable write precedes the provider queue. A slow earlier step cannot strand the
        // only terminal signal in process memory when the Host stops.
        await this.journal.stageTerminal(intent, this.credentialFingerprint)
      } catch (error) {
        this.onFailure(error)
        return
      }
    }
    const previous = this.queues.get(key) ?? Promise.resolve()
    const current = previous.then(() => this.apply(key, intent)).catch(this.onFailure)
    this.queues.set(key, current)
    await current
    if (terminal && this.queues.get(key) === current) this.queues.delete(key)
  }

  private async apply(key: string, intent: Readonly<DeliveryProgressIntent>): Promise<void> {
    if (this.closed) return
    const journal = this.journal
    const fingerprint = this.credentialFingerprint
    if (intent.update.kind === 'started') {
      if (this.runs.has(key)) return
      if (journal !== undefined && fingerprint !== undefined) {
        const reservation = await journal.begin(intent, fingerprint, ++this.sequence, this.showDetails(intent))
        if (reservation === undefined || !reservation.created) {
          if (reservation !== undefined) this.fromRecord(key, reservation.record)
          return
        }
      }
      const handle = await this.transport.createProgress(intent.target.conversation.chat, {
        replyTo: intent.eventId,
        hidden: false,
      })
      const recorded = journal !== undefined && fingerprint !== undefined
        ? await journal.created(intent, fingerprint, JSON.stringify(handle)) : undefined
      if (journal !== undefined && fingerprint !== undefined && recorded === undefined) return
      const run: LiveProgress = {
        handle,
        chatId: intent.target.conversation.chat,
        sequence: recorded?.sequence ?? ++this.sequence,
        step: 0,
        showDetails: this.showDetails(intent),
        targetKey: JSON.stringify(intent.target),
        hasProgressContent: false,
        toolNames: new Map(),
      }
      this.runs.set(key, run)
      await this.transport.writeProgress(handle, updateEvents(
        intent.update,
        run.chatId,
        run.sequence,
        run.step,
        run.showDetails,
        { hasProgressContent: run.hasProgressContent },
      ))
      return
    }
    let run = this.runs.get(key)
    if (run === undefined && journal !== undefined && fingerprint !== undefined) {
      const record = await journal.get(intent, fingerprint)
      if (record !== undefined) run = this.fromRecord(key, record)
    }
    if (run === undefined) return
    const terminal = intent.update.kind === 'completed' || intent.update.kind === 'failed' || intent.update.kind === 'paused'
    if (journal !== undefined && fingerprint !== undefined) {
      const record = terminal
        ? await journal.stageTerminal(intent, fingerprint)
        : await journal.advance(intent, fingerprint)
      if (record === undefined || record.state === 'delivered' || record.state === 'creating') return
      run.step = record.step
      if (terminal && record.terminal === undefined) return
      const effectiveUpdate = terminal ? record.terminal! : intent.update
      if (effectiveUpdate.kind === 'tool-started') trackToolCall(run, effectiveUpdate.callId, effectiveUpdate.toolName)
      const toolName = consumeToolName(run, effectiveUpdate)
      const events = updateEvents(
        effectiveUpdate,
        run.chatId,
        run.sequence,
        run.step,
        run.showDetails && run.targetKey === JSON.stringify(intent.target),
        { hasProgressContent: run.hasProgressContent, ...(toolName === undefined ? {} : { toolName }) },
      )
      if (events.length > 0) {
        run.hasProgressContent = true
        await this.transport.writeProgress(run.handle, events)
      }
      if (terminal) {
        await journal.delivered(intent, fingerprint)
        this.runs.delete(key)
      }
      return
    }
    if (intent.update.kind === 'tool-started') trackToolCall(run, intent.update.callId, intent.update.toolName)
    const toolName = consumeToolName(run, intent.update)
    const events = updateEvents(intent.update, run.chatId, run.sequence, ++run.step,
      run.showDetails && run.targetKey === JSON.stringify(intent.target),
      { hasProgressContent: run.hasProgressContent, ...(toolName === undefined ? {} : { toolName }) })
    if (events.length > 0) {
      run.hasProgressContent = true
      await this.transport.writeProgress(run.handle, events)
    }
    if (terminal) this.runs.delete(key)
  }
}
