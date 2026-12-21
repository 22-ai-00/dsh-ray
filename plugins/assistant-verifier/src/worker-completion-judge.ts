/**
 * Independent, rule-based Body Kernel completion judge for Ray persistent Worker tickets.
 *
 * Security & self-iteration invariants:
 * - Lives strictly inside `@dsh-ray/assistant-verifier` (Body Kernel, outside worker/candidate
 *   write authority).
 * - Inspects ONLY factual session events (`tool/call`, `tool/result`, `turn/end`), ticket contract
 *   budgets, and final output shape — NEVER trusts model self-ratings or successful tool exits alone.
 * - Produces a deterministic, explainable verdict: `done`, `continue` (within bounded rounds and
 *   token budget), or `blocked` (escalating cleanly to owner decision / handback).
 */

export type WorkerCompletionVerdict = 'done' | 'continue' | 'blocked'

export interface WorkerCompletionSessionEvent {
  readonly type: string
  readonly data?: unknown
}

export interface WorkerCompletionJudgeInput {
  readonly ticketId: string
  readonly title: string
  readonly objective: string
  readonly scopeSummary: string
  readonly assistantText: string
  readonly turnEndKind?: string
  readonly errorMessage?: string
  readonly events: readonly WorkerCompletionSessionEvent[]
  readonly verificationRound: number
  readonly maxVerificationRounds: number
  readonly usedTokens: number
  readonly tokenBudget?: number
}

export interface WorkerCompletionEvidence {
  readonly hadMutationTool: boolean
  readonly hadVerificationTool: boolean
  readonly trailingToolErrors: readonly string[]
  readonly assistantChars: number
}

export interface WorkerCompletionJudgeResult {
  readonly verdict: WorkerCompletionVerdict
  readonly code: string
  readonly reason: string
  readonly followupGuidance?: string
  readonly evidence: WorkerCompletionEvidence
}

const MUTATION_TOOL_NAMES = new Set([
  'write',
  'write_file',
  'edit',
  'edit_file',
  'apply_patch',
  'notebook_edit',
  'patch',
  'delete_file',
  'move_file',
  'replace_file_content',
  'multi_replace_file_content',
])

const VERIFICATION_TOOL_NAMES = new Set([
  'bash',
  'shell',
  'exec',
  'run_command',
  'test',
  'read',
  'read_file',
  'view_file',
  'grep',
  'grep_search',
  'glob',
  'ls',
  'list_dir',
  'find_by_name',
])

const BLOCKER_SIGNAL_PATTERNS: readonly RegExp[] = [
  /\b(?:policy[-_ ]?denied|approval[-_ ]?denied|permission[-_ ]?denied|EACCES|EPERM|ACP_AUTH_REQUIRED|AUTH_REQUIRED|unauthorized)\b/iu,
  /(?:需要主人(?:授权|确认|审批|决定|决策)|需要你的(?:授权|确认|审批|决定|决策)|请确认是否|等待主人(?:确认|授权|决策)|权限不足无法继续|已被策略拒绝)/u,
]

const PLACEHOLDER_PROMISE_PATTERNS: readonly RegExp[] = [
  /(?:我现在|马上|接下来|稍后|正在)(?:去|开始|为你|帮你|检查|处理|查看|执行|排查|修改)/u,
  /^(?:好的|收到|明白|没问题)[，,。！!\s]*(?:我(?:先|马上去|去|来|开始)|正在)/u,
  /^(?:let me|i(?:'ll| will) (?:now )?(?:check|look|start|investigate|run|fix|handle))\b/iu,
]

const RESOLUTION_SIGNAL_PATTERNS: readonly RegExp[] = [
  /(?:已(?:解决|修复|绕过|改用|完成|通过)|最终(?:成功|通过|完成)|fixed|resolved|succeeded|passed)/iu,
]

function normalizeToolName(raw: unknown): string {
  if (typeof raw !== 'string') return ''
  return raw.trim().toLowerCase()
}

function extractTextFromResultContent(content: unknown): string {
  if (typeof content === 'string') return content
  if (!Array.isArray(content)) return ''
  const parts: string[] = []
  for (const block of content) {
    if (
      block !== null
      && typeof block === 'object'
      && (block as { type?: unknown }).type === 'text'
      && typeof (block as { text?: unknown }).text === 'string'
    ) {
      parts.push((block as { text: string }).text)
    }
  }
  return parts.join('\n')
}

function scanSessionEvidence(events: readonly WorkerCompletionSessionEvent[]): {
  readonly hadMutationTool: boolean
  readonly lastMutationIndex: number
  readonly hadVerificationTool: boolean
  readonly lastVerificationIndex: number
  readonly trailingToolErrors: readonly string[]
  readonly blockerErrorText: string | undefined
} {
  const toolNameByCallId = new Map<string, string>()
  const unresolvedErrorsByTool = new Map<string, string>()
  let lastMutationIndex = -1
  let lastVerificationIndex = -1
  let blockerErrorText: string | undefined

  for (let index = 0; index < events.length; index += 1) {
    const event = events[index]
    if (event === undefined || event.data === null || typeof event.data !== 'object') continue
    const data = event.data as Record<string, unknown>

    if (event.type === 'tool/call') {
      const name = normalizeToolName(data.name)
      const callId = typeof data.id === 'string'
        ? data.id
        : (typeof data.callId === 'string' ? data.callId : undefined)
      if (callId !== undefined && name !== '') {
        toolNameByCallId.set(callId, name)
      }
      if (MUTATION_TOOL_NAMES.has(name)) {
        lastMutationIndex = index
      }
      if (VERIFICATION_TOOL_NAMES.has(name)) {
        lastVerificationIndex = index
      }
      continue
    }

    if (event.type === 'tool/result') {
      const callId = typeof data.callId === 'string'
        ? data.callId
        : (typeof data.toolCallId === 'string' ? data.toolCallId : undefined)
      const name = normalizeToolName(data.name) || (callId !== undefined ? (toolNameByCallId.get(callId) ?? '') : '')
      const isError = data.isError === true
      const text = extractTextFromResultContent(data.content)
      if (isError) {
        const label = name || 'tool'
        const snippet = text.trim().slice(0, 160)
        unresolvedErrorsByTool.set(label, snippet !== '' ? `${label}: ${snippet}` : label)
        if (blockerErrorText === undefined && BLOCKER_SIGNAL_PATTERNS.some(re => re.test(text))) {
          blockerErrorText = snippet || `${label} failed with authorization/policy blocker`
        }
      } else {
        if (name !== '') unresolvedErrorsByTool.delete(name)
        if (VERIFICATION_TOOL_NAMES.has(name)) {
          lastVerificationIndex = index
          // A passing verification command after an earlier tool failure clears earlier transient tool errors.
          unresolvedErrorsByTool.clear()
        }
      }
    }
  }

  return {
    hadMutationTool: lastMutationIndex >= 0,
    lastMutationIndex,
    hadVerificationTool: lastVerificationIndex >= 0,
    lastVerificationIndex,
    trailingToolErrors: Object.freeze([...unresolvedErrorsByTool.values()]),
    blockerErrorText,
  }
}

function isPlaceholderPromise(text: string): boolean {
  const trimmed = text.trim()
  if (trimmed === '' || trimmed.length > 160) return false
  if (RESOLUTION_SIGNAL_PATTERNS.some(re => re.test(trimmed))) return false
  return PLACEHOLDER_PROMISE_PATTERNS.some(re => re.test(trimmed))
}

/**
 * Evaluate whether a persistent Worker turn actually completed its contract (`done`),
 * needs a bounded verification/remediation continuation (`continue`), or must escalate
 * to owner coordination (`blocked`).
 */
export function evaluateWorkerCompletionRules(
  input: WorkerCompletionJudgeInput,
): WorkerCompletionJudgeResult {
  const trimmedText = input.assistantText.trim()
  const scanned = scanSessionEvidence(input.events)
  const evidence: WorkerCompletionEvidence = Object.freeze({
    hadMutationTool: scanned.hadMutationTool,
    hadVerificationTool: scanned.hadVerificationTool,
    trailingToolErrors: scanned.trailingToolErrors,
    assistantChars: trimmedText.length,
  })

  const maxRounds = Math.max(0, Math.trunc(input.maxVerificationRounds))
  const currentRound = Math.max(0, Math.trunc(input.verificationRound))
  const budgetExhausted = input.tokenBudget !== undefined
    && Number.isFinite(input.tokenBudget)
    && input.usedTokens >= input.tokenBudget

  // 1. Hard blockers always escalate directly to owner decision (`blocked`).
  if (input.turnEndKind !== undefined && input.turnEndKind !== 'completed' && input.turnEndKind !== 'max-tokens') {
    return Object.freeze({
      verdict: 'blocked',
      code: 'worker-turn-failed',
      reason: input.errorMessage?.trim() || `后台 Worker 异常中止（${input.turnEndKind}），需要主人决定是否重试或调整方案。`,
      evidence,
    })
  }
  if (scanned.blockerErrorText !== undefined) {
    return Object.freeze({
      verdict: 'blocked',
      code: 'policy-or-auth-blocker',
      reason: `后台任务遇到权限/授权或策略阻塞（${scanned.blockerErrorText}），需要主人授权或决策。`,
      evidence,
    })
  }
  if (trimmedText !== '' && BLOCKER_SIGNAL_PATTERNS.some(re => re.test(trimmedText)) && !RESOLUTION_SIGNAL_PATTERNS.some(re => re.test(trimmedText))) {
    return Object.freeze({
      verdict: 'blocked',
      code: 'owner-decision-required',
      reason: '后台任务明确表示需要主人授权或进一步决策后才能继续。',
      evidence,
    })
  }

  // 2. Detect factual completion gaps (never trusting self-ratings).
  let gap: { readonly code: string; readonly reason: string; readonly guidance: string } | undefined
  if (trimmedText === '') {
    gap = {
      code: 'empty-result',
      reason: 'Worker 未输出可交付的最终结论文本。',
      guidance: '请检查工单目标，补全实际执行与验证结果，并用清晰简洁的语言给出最终结论；若无法完成请调用 ticket_handback 说明阻塞原因。',
    }
  } else if (input.turnEndKind === 'max-tokens') {
    gap = {
      code: 'truncated-output',
      reason: 'Worker 回复因达到输出长度上限被截断，尚未完整收口。',
      guidance: '上一步输出被截断，请紧接上文补齐剩余结论与验证要点，确保回复完整可交付。',
    }
  } else if (isPlaceholderPromise(trimmedText)) {
    gap = {
      code: 'placeholder-promise',
      reason: 'Worker 仅回复了“马上处理/正在查看”等承诺性占位文本，尚未给出实际结果。',
      guidance: '请不要只回复“正在处理/马上去查”，而是实际执行所需工具并给出有证据支撑的最终结果；若受阻请调用 ticket_handback。',
    }
  } else if (scanned.trailingToolErrors.length > 0 && !RESOLUTION_SIGNAL_PATTERNS.some(re => re.test(trimmedText))) {
    gap = {
      code: 'unresolved-tool-error',
      reason: `存在未闭环的工具报错：${scanned.trailingToolErrors.slice(0, 2).join('；')}`,
      guidance: `检测到未解决的工具报错（${scanned.trailingToolErrors.slice(0, 2).join('；')}）。请修复后重新验证，若确属外部环境或权限阻塞请调用 ticket_handback 明确告知主人。`,
    }
  } else if (scanned.hadMutationTool && scanned.lastVerificationIndex < scanned.lastMutationIndex) {
    gap = {
      code: 'unverified-mutation',
      reason: 'Worker 修改了文件但未在修改后执行任何读回、测试或命令验证。',
      guidance: '你在本次工单中执行了写入/编辑变更，但修改后尚无验证步骤。请至少运行一次相关验证（如测试、typecheck、lint 或读回检查）确认改动生效无误后再总结交付。',
    }
  }

  if (gap !== undefined) {
    if (budgetExhausted) {
      return Object.freeze({
        verdict: 'blocked',
        code: 'token-budget-exhausted',
        reason: `工单预算已用尽（${input.usedTokens}/${input.tokenBudget} tokens），且仍存在未闭环缺口：${gap.reason}`,
        evidence,
      })
    }
    if (currentRound < maxRounds) {
      return Object.freeze({
        verdict: 'continue',
        code: gap.code,
        reason: gap.reason,
        followupGuidance: gap.guidance,
        evidence,
      })
    }
    return Object.freeze({
      verdict: 'blocked',
      code: 'verification-rounds-exhausted',
      reason: `已达到独立验收补救上限（${currentRound}/${maxRounds} 轮），仍存在未闭环缺口：${gap.reason}`,
      evidence,
    })
  }

  return Object.freeze({
    verdict: 'done',
    code: 'verified-complete',
    reason: '独立完成裁判校验通过，未发现未闭环缺口或未解决工具错误。',
    evidence,
  })
}
