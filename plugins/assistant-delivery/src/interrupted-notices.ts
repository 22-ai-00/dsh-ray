import type { SessionEvent } from '@deepseek-ai/dsh-session'

/**
 * Shared classification and trusted constant user notices for mid-turn dispatched failures.
 *
 * Safety invariants:
 * - Every code keeps `outcome: 'dead_letter'` and `retry: false` (never auto-replayed).
 * - Notices are fixed constants or structured counts keyed strictly on classified failure codes;
 *   raw upstream error text, tokens, API keys, and filesystem paths never cross into outbox
 *   messages or progress events.
 */

export const RELOAD_INTERRUPTION_FAILURE_CODES = [
  'service-reload-interrupted',
  'config-reload-interrupted',
] as const

export type ReloadInterruptionFailureCode = typeof RELOAD_INTERRUPTION_FAILURE_CODES[number]

export const CLASSIFIED_AGENT_TURN_FAILURE_CODES = [
  'agent-turn-missing-credential',
  'agent-turn-provider-aborted',
  'agent-turn-prompt-limit',
  'agent-turn-rate-limited',
  'agent-turn-runtime-failed',
] as const

export type ClassifiedAgentTurnFailureCode = typeof CLASSIFIED_AGENT_TURN_FAILURE_CODES[number]

export const INTERRUPTED_INBOX_NOTICE_FAILURE_CODES = [
  'dispatch-ambiguous',
  'agent-task-timeout',
  ...RELOAD_INTERRUPTION_FAILURE_CODES,
  ...CLASSIFIED_AGENT_TURN_FAILURE_CODES,
] as const

export type InterruptedInboxNoticeFailureCode = typeof INTERRUPTED_INBOX_NOTICE_FAILURE_CODES[number]

export type InterruptedTurnMutationState = 'none' | 'completed' | 'in-flight' | 'read-only-only'

export interface InterruptedTurnMutationSummary {
  readonly totalToolCalls: number
  readonly completedMutations: number
  readonly pendingMutations: number
  readonly readOnlyCalls: number
  readonly mutationState: InterruptedTurnMutationState
}

const RELOAD_INTERRUPTION_CODE_SET = new Set<string>(RELOAD_INTERRUPTION_FAILURE_CODES)
const CLASSIFIED_AGENT_TURN_CODE_SET = new Set<string>(CLASSIFIED_AGENT_TURN_FAILURE_CODES)
const INTERRUPTED_INBOX_NOTICE_CODE_SET = new Set<string>(INTERRUPTED_INBOX_NOTICE_FAILURE_CODES)

const READ_ONLY_TOOL_NAMES = new Set([
  'read',
  'read_file',
  'view_file',
  'glob',
  'grep',
  'grep_search',
  'find_by_name',
  'list_dir',
  'ls',
  'stat',
  'head',
  'tail',
  'web_search',
  'web_fetch',
  'ray_read_self',
  'ray_energy_status',
  'ray_list_ideas',
  'ray_list_reflections',
  'ray_list_skills',
  'ray_list_plugins',
  'ray_search_episodes',
  'episode_recall',
  'memory_search',
  'memory_get',
  'wiki_search',
  'wiki_read',
  'ticket_list',
  'ticket_status',
  'goal_status',
  'goal_list',
  'skill_status',
])

function isReadOnlyToolName(name: string): boolean {
  return READ_ONLY_TOOL_NAMES.has(name.trim().toLowerCase())
}

export function summarizeTurnToolMutations(
  events: readonly SessionEvent[],
  from: number,
  expectedTurn: number | undefined,
): InterruptedTurnMutationSummary {
  if (expectedTurn === undefined) {
    return Object.freeze({
      totalToolCalls: 0,
      completedMutations: 0,
      pendingMutations: 0,
      readOnlyCalls: 0,
      mutationState: 'none',
    })
  }
  const calls = new Map<string, { name: string; completed: boolean }>()
  for (const event of events.slice(Math.max(0, from))) {
    if (event.type === 'assistant/message' && event.data.turn === expectedTurn) {
      for (const block of event.data.message.content) {
        if (block.type === 'tool-call') {
          const callId = String(block.id)
          const name = typeof (block as { name?: unknown }).name === 'string'
            ? (block as { name: string }).name
            : ''
          const existing = calls.get(callId)
          if (existing === undefined) {
            calls.set(callId, { name, completed: false })
          } else if (existing.name === '' && name !== '') {
            existing.name = name
          }
        }
      }
    } else if (event.type === 'tool/call' && event.data.turn === expectedTurn) {
      const callId = String(event.data.callId)
      const name = typeof event.data.name === 'string' ? event.data.name : ''
      const existing = calls.get(callId)
      if (existing === undefined) {
        calls.set(callId, { name, completed: false })
      } else if (existing.name === '' && name !== '') {
        existing.name = name
      }
    } else if (event.type === 'tool/result' && event.data.turn === expectedTurn) {
      const msg = event.data.message as { toolCallId?: unknown; isError?: unknown; source?: { callId?: unknown } }
      const rawId = msg.toolCallId ?? msg.source?.callId
      const failedOrAborted = msg.isError === true || event.data.error !== undefined
      if (rawId !== undefined && !failedOrAborted) {
        const entry = calls.get(String(rawId))
        if (entry !== undefined) entry.completed = true
      }
    }
  }
  let readOnlyCalls = 0
  let completedMutations = 0
  let pendingMutations = 0
  for (const call of calls.values()) {
    if (isReadOnlyToolName(call.name)) {
      readOnlyCalls += 1
    } else if (call.completed) {
      completedMutations += 1
    } else {
      pendingMutations += 1
    }
  }
  const totalToolCalls = calls.size
  const mutationState: InterruptedTurnMutationState = totalToolCalls === 0
    ? 'none'
    : pendingMutations > 0
      ? 'in-flight'
      : completedMutations > 0
        ? 'completed'
        : 'read-only-only'
  return Object.freeze({
    totalToolCalls,
    completedMutations,
    pendingMutations,
    readOnlyCalls,
    mutationState,
  })
}

export function normalizeInterruptedTurnMutationSummary(
  value: unknown,
): InterruptedTurnMutationSummary | undefined {
  if (typeof value !== 'object' || value === null || Array.isArray(value)) return undefined
  const record = value as Record<string, unknown>
  const { totalToolCalls, completedMutations, pendingMutations, readOnlyCalls, mutationState } = record
  if (
    typeof totalToolCalls !== 'number' || !Number.isSafeInteger(totalToolCalls) || totalToolCalls < 0
    || typeof completedMutations !== 'number' || !Number.isSafeInteger(completedMutations) || completedMutations < 0
    || typeof pendingMutations !== 'number' || !Number.isSafeInteger(pendingMutations) || pendingMutations < 0
    || typeof readOnlyCalls !== 'number' || !Number.isSafeInteger(readOnlyCalls) || readOnlyCalls < 0
    || (mutationState !== 'none' && mutationState !== 'completed' && mutationState !== 'in-flight' && mutationState !== 'read-only-only')
  ) {
    return undefined
  }
  return Object.freeze({
    totalToolCalls,
    completedMutations,
    pendingMutations,
    readOnlyCalls,
    mutationState,
  })
}

export function redactOwnerVisibleDiagnostic(value: string): string {
  return value
    .replace(/-----BEGIN [^-]*PRIVATE KEY-----[\s\S]*?(?:-----END [^-]*PRIVATE KEY-----|$)/giu, '[REDACTED_KEY]')
    .replace(/\b([a-z][a-z0-9+.-]*:\/\/)[^/\s@]+@/giu, '$1[REDACTED]@')
    .replace(/([?&](?:token|api[_-]?key|key|secret|password|passwd|access[_-]?token|auth)=)[^&\s#]+/giu, '$1[REDACTED]')
    .replace(/\b((?:proxy-)?authorization\s*[:=]\s*)(?:basic|bearer)\s+[^\s,;]+/giu, '$1[REDACTED]')
    .replace(/\bBearer\s+[A-Za-z0-9._~+/=-]{4,}(?=$|[^A-Za-z0-9._~+/=-])/giu, 'Bearer [REDACTED]')
    .replace(/(["']?(?:proxy[_-]?)?(?:api[_-]?key|access[_-]?key|private[_-]?key|auth(?:orization)?|bearer|credentials?|passwd|password|secret|session[_-]?(?:id|token)|token)["']?\s*[:=]\s*)(?:"[^"\r\n]*"|'[^'\r\n]*'|[^\s,;}\]]+)/giu, '$1[REDACTED]')
    .replace(/(?:^|(?<=[\s"'`(=:,;[\]_./]))(?:~\/[^\s"'`<>|;]+|\/(?:Users|home|data\d*|root|var|etc|tmp|opt|private|mnt|srv)\/[^\s"'`<>|;]+)/gu, '[REDACTED_PATH]')
    .replace(/(?:^|(?<=[\s"'`(=:,;[\]_]))[A-Za-z]:\\[^\s"'`<>|;]+/gu, '[REDACTED_PATH]')
    .replace(/(?:^|(?<=[^A-Za-z0-9]))(?:github_pat_[A-Za-z0-9_]{12,}|gh[pousr]_[A-Za-z0-9]{12,}|(?:sk|xai|pk)[-_][A-Za-z0-9_-]{8,}|xox[bpoa]-[A-Za-z0-9-]{8,}|eyJ[A-Za-z0-9_-]{8,}\.[A-Za-z0-9_-]{8,}\.[A-Za-z0-9_-]{8,})(?=$|[^A-Za-z0-9_-])/gu, '[REDACTED]')
}

export const interruptedTurnNotice = '这次请求在执行过程中被中断，当前已停止等待；已有操作的结果尚未确认，因此没有自动重跑。你可以继续发送消息；涉及写入的任务需要先核对现有结果。'

export const timedOutTurnNotice = '这次请求等待超时；已有操作的结果尚未确认，因此不会自动重跑。可发送 /status 查看当前会话状态，或缩小单次文件读取范围、拆分任务，也可以用 /model 切换其他模型后重试。'

function mutationStatusClause(summary: InterruptedTurnMutationSummary | undefined): string {
  if (summary === undefined) return '如有已发起的操作请先核对当前状态'
  if (summary.mutationState === 'none') return '中断前未执行工具操作，不存在未确认的写入'
  if (summary.mutationState === 'read-only-only') return '中断前仅执行了只读查询，未发生写入或外部变更'
  if (summary.mutationState === 'completed') {
    return `中断前已完成 ${summary.completedMutations} 项操作，无进行中的未确认写入`
  }
  return `中断时仍有 ${summary.pendingMutations} 项操作正在执行，已有操作的结果尚未确认`
}

function buildClassifiedAgentTurnNotice(
  code: ClassifiedAgentTurnFailureCode,
  summary: InterruptedTurnMutationSummary | undefined,
): string {
  const clause = mutationStatusClause(summary)
  switch (code) {
    case 'agent-turn-missing-credential':
      return `这次执行因缺少或失效的模型凭据（API Key / 登录态）而中断，不会自动重跑；${clause}。请检查模型凭据配置，或使用 /model 切换可用模型后重试；运行 /status 可查看当前会话状态。`
    case 'agent-turn-provider-aborted':
      return `这次执行在外部运行器 / ACP 或模型流中途被中止，当前已停止等待，不会自动重跑；${clause}。请发送 /status 检查会话状态，使用 /model 切换模型，或核对后重新发起任务。`
    case 'agent-turn-prompt-limit':
      return `这次执行因单次请求体积在自动上下文裁剪后仍超出当前模型上限而中断，不会自动重跑；${clause}。你无需手动管理上下文，请缩小单次读取的文件范围或拆分大命令/大输入，也可用 /model 切换到更大上限模型。`
    case 'agent-turn-rate-limited':
      return `这次执行因上游模型接口触发频率（TPM/RPM）或供应商额度限制而中断（非助手自身限额），不会自动重跑；${clause}。请稍后重试，或使用 /model 切换到其他可用模型；发送 /status 可查看当前会话状态与消耗统计。`
    case 'agent-turn-runtime-failed':
      return `这次执行因模型或运行环境异常而中断，不会自动重跑；${clause}。请发送 /status 查看会话状态，或使用 /model 切换模型后重新发起；涉及写入的任务请先核对现有结果。`
  }
}

export function isReloadInterruptionFailureCode(
  code: string | undefined,
): code is ReloadInterruptionFailureCode {
  return typeof code === 'string' && RELOAD_INTERRUPTION_CODE_SET.has(code)
}

export function isClassifiedAgentTurnFailureCode(
  code: string | undefined,
): code is ClassifiedAgentTurnFailureCode {
  return typeof code === 'string' && CLASSIFIED_AGENT_TURN_CODE_SET.has(code)
}

export function isNotifiableInterruptedFailureCode(
  code: string | undefined,
): code is InterruptedInboxNoticeFailureCode {
  return typeof code === 'string' && INTERRUPTED_INBOX_NOTICE_CODE_SET.has(code)
}

export function interruptedTurnNoticeForFailureCode(
  failureCode: string | undefined,
  summary?: InterruptedTurnMutationSummary,
): string {
  if (failureCode === 'agent-task-timeout') {
    return timedOutTurnNotice
  }
  if (failureCode === 'service-reload-interrupted') {
    return `这次请求因服务热更新/重载在缓冲等待后被中断，当前已停止等待，不会自动重跑；${mutationStatusClause(summary)}。可发送 /status 查看当前会话状态后继续或重发请求。`
  }
  if (failureCode === 'config-reload-interrupted') {
    return `这次请求因配置更新触发服务重载，在缓冲等待后被中断，当前已停止等待，不会自动重跑；${mutationStatusClause(summary)}。可发送 /status 查看当前会话状态后继续或重发请求。`
  }
  if (isClassifiedAgentTurnFailureCode(failureCode)) {
    return buildClassifiedAgentTurnNotice(failureCode, summary)
  }
  return interruptedTurnNotice
}

interface ExtractedErrorSignal {
  readonly code?: string
  readonly name?: string
  readonly message?: string
  readonly status?: number
}

function collectErrorSignals(error: unknown, maxNodes = 24): ExtractedErrorSignal[] {
  const out: ExtractedErrorSignal[] = []
  const seen = new Set<object>()
  const queue: unknown[] = [error]
  while (queue.length > 0 && out.length < maxNodes) {
    const current = queue.shift()
    if (current === undefined || current === null) continue
    if (typeof current === 'string') {
      out.push({ message: current })
      continue
    }
    if (typeof current !== 'object') continue
    if (seen.has(current)) continue
    seen.add(current)
    const record = current as Record<string, unknown>
    const code = typeof record.code === 'string' ? record.code : undefined
    const name = typeof record.name === 'string' ? record.name : undefined
    const message = typeof record.message === 'string' ? record.message : undefined
    const status = typeof record.status === 'number'
      ? record.status
      : typeof record.statusCode === 'number'
        ? record.statusCode
        : undefined
    out.push({
      ...(code === undefined ? {} : { code }),
      ...(name === undefined ? {} : { name }),
      ...(message === undefined ? {} : { message }),
      ...(status === undefined ? {} : { status }),
    })
    if (record.cause !== undefined) queue.push(record.cause)
    if (record.failure !== undefined) queue.push(record.failure)
    if (record.lastError !== undefined) queue.push(record.lastError)
    if (record.error !== undefined) queue.push(record.error)
    if (Array.isArray(record.errors)) {
      for (const nested of record.errors) queue.push(nested)
    }
  }
  return out
}

const CREDENTIAL_CODE_SET = new Set([
  'MISSING_CREDENTIAL',
  'AUTHENTICATION_FAILED',
  'INVALID_API_KEY',
  'UNAUTHORIZED',
  'AUTH_REQUIRED',
  'ACP_AUTH_REQUIRED',
  'ACP_ENTITLEMENT_REQUIRED',
])

const PROMPT_LIMIT_CODE_SET = new Set([
  'PROMPT_LIMIT',
  'PROMPT_TOO_LONG',
  'CONTEXT_LENGTH_EXCEEDED',
  'CONTEXT_WINDOW_EXCEEDED',
  'MAX_PROMPT_BYTES',
  'PAYLOAD_TOO_LARGE',
  'ACP_OUTPUT_LIMIT',
])

const RATE_LIMIT_CODE_SET = new Set([
  'RATE_LIMIT',
  'RATE_LIMITED',
  'QUOTA_EXCEEDED',
  'INSUFFICIENT_QUOTA',
  'TOO_MANY_REQUESTS',
])

const PROVIDER_ABORT_CODE_SET = new Set([
  'ACP_ABORTED',
  'PROVIDER_ABORTED',
  'STREAM_ABORTED',
  'EXECUTION_ABORTED',
  'ACP_PROTOCOL_ERROR',
  'ACP_PROCESS_FAILED',
  'ACP_TIMEOUT',
  'ACP_REFUSAL',
  'ACP_MODEL_UNAVAILABLE',
  'ACP_IMAGE_UNSUPPORTED',
  'ACP_PROMPT_INVALID',
  'CLI_NOT_FOUND',
  'LOCAL_SESSION_CWD_REQUIRED',
  'UNSUPPORTED_REASONING_EFFORT',
])

const CREDENTIAL_TEXT_RE = /\bmissing\b[^.\n]{0,80}\b(?:api[_ -]?key|credential|credentials|token|auth(?:entication)?)\b|(?:api[_ -]?key|credential|credentials|token)\b[^.\n]{0,60}\b(?:missing|absent|required|invalid|expired|unset|not\s+(?:set|found|configured))\b|invalid[_ -]?api[_ -]?key|\bunauthorized\b|authentication\s+failed|acp\s+requires\s+a\s+local\s+login|did\s+not\s+expose\s+any\s+model\s+for\s+the\s+active\s+account|未配置[^。\n]{0,40}(?:api[_ -]?key|密钥|凭据)|缺少[^。\n]{0,40}(?:api[_ -]?key|密钥|凭据)|\b401\b/iu
const PROMPT_LIMIT_TEXT_RE = /prompt[-_ ]?limit|context[-_ ]?(?:length|window)[-_ ]?(?:exceeded|limit)|maximum\s+context|prompt\b[^.\n]{0,40}\btoo\s+(?:large|long|big)|max(?:imum)?\s+prompt\s+bytes|exceeds?\b[^.\n]{0,40}\b(?:prompt|context|request)\b[^.\n]{0,30}\b(?:limit|size|bytes|tokens)|acp\s+output\s+exceeded|payload\s+too\s+large|too\s+many\s+tokens|\b413\b/iu
const RATE_LIMIT_TEXT_RE = /rate[-_ ]?limit|too\s+many\s+requests|insufficient[_ -]?quota|quota[-_ ]?exceeded|credit[-_ ]?(?:exhausted|balance|limit)|requests?\s+per\s+(?:minute|second)\s+limit|\b429\b/iu
const PROVIDER_ABORT_TEXT_RE = /(?:traex|antigravity)\s+acp\s+execution\s+was\s+aborted|\bacp\b[^.\n]{0,80}\b(?:abort(?:ed)?|protocol|process\s+failed|timed\s+out|refused|unavailable|unsupported|invalid)\b|\bprovider\b[^.\n]{0,60}\babort(?:ed)?\b|execution\s+was\s+aborted|stream\s+(?:was\s+)?aborted|request\s+(?:was\s+)?aborted/iu

export function classifyMidTurnFailure(input: Readonly<{
  error?: unknown
  upstreamCode?: string | undefined
  upstreamMessage?: string | undefined
  turnEndKind?: string | undefined
  userCancelled?: boolean | undefined
}>): {
  readonly code: ClassifiedAgentTurnFailureCode
  readonly matchedSpecific: boolean
} {
  const codes: string[] = []
  const texts: string[] = []
  const statuses: number[] = []
  let hasAbortName = false

  if (typeof input.upstreamCode === 'string' && input.upstreamCode.trim() !== '') {
    codes.push(input.upstreamCode.trim().toUpperCase())
  }
  if (typeof input.upstreamMessage === 'string' && input.upstreamMessage.trim() !== '') {
    texts.push(input.upstreamMessage)
  }

  for (const sig of collectErrorSignals(input.error)) {
    if (sig.code) codes.push(sig.code.trim().toUpperCase())
    if (sig.name) {
      if (sig.name === 'AbortError') hasAbortName = true
      texts.push(sig.name)
    }
    if (sig.message) texts.push(sig.message)
    if (sig.status !== undefined) statuses.push(sig.status)
  }

  const combinedText = texts.join('\n')

  if (
    codes.some(c => CREDENTIAL_CODE_SET.has(c))
    || statuses.includes(401)
    || CREDENTIAL_TEXT_RE.test(combinedText)
  ) {
    return { code: 'agent-turn-missing-credential', matchedSpecific: true }
  }

  if (
    codes.some(c => PROMPT_LIMIT_CODE_SET.has(c))
    || statuses.includes(413)
    || PROMPT_LIMIT_TEXT_RE.test(combinedText)
  ) {
    return { code: 'agent-turn-prompt-limit', matchedSpecific: true }
  }

  if (
    codes.some(c => RATE_LIMIT_CODE_SET.has(c))
    || statuses.includes(429)
    || RATE_LIMIT_TEXT_RE.test(combinedText)
  ) {
    return { code: 'agent-turn-rate-limited', matchedSpecific: true }
  }

  if (
    codes.some(c => PROVIDER_ABORT_CODE_SET.has(c))
    || (input.turnEndKind === 'aborted' && input.userCancelled !== true)
    || (hasAbortName && input.userCancelled !== true)
    || PROVIDER_ABORT_TEXT_RE.test(combinedText)
  ) {
    return { code: 'agent-turn-provider-aborted', matchedSpecific: true }
  }

  return { code: 'agent-turn-runtime-failed', matchedSpecific: false }
}
