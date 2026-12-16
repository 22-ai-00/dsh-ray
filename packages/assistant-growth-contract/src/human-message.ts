export interface HumanUserMessageFilterOptions {
  readonly allowedSourceKinds?: ReadonlySet<string> | undefined
}

export interface HumanUserMessageCandidate {
  readonly role?: unknown
  readonly source?: { readonly kind?: unknown; readonly form?: unknown } | null | undefined
  readonly content?: unknown
  readonly surfaceOp?: unknown
}

export interface HumanUserSessionEventCandidate {
  readonly type?: unknown
  readonly surfaceOp?: unknown
  readonly data?: {
    readonly role?: unknown
    readonly source?: { readonly kind?: unknown; readonly form?: unknown } | null | undefined
    readonly content?: unknown
  } | null | undefined
}

/**
 * Only direct interactive user input (`user`) and external channel deliveries
 * (`delivery`, e.g. Lark) represent real human turns in DSH sessions.
 */
export const HUMAN_USER_SOURCE_KINDS: ReadonlySet<string> = new Set([
  'user',
  'delivery',
])

/**
 * Start-anchored patterns matching auto-injected DSH / Ray prompt preambles.
 * Anchored at string start so genuine human messages quoting or discussing
 * these phrases mid-sentence are not dropped.
 */
export const SYNTHETIC_PROMPT_PREFIX_PATTERNS: readonly RegExp[] = [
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
  /^\[Ray 无LLM单轮步骤裁剪检查点｜/u,
  /^\[Ray 情景记忆召回已折叠/u,
  /^\[Ray 连续生命流上下文衔接｜/u,
  /^## 情景记忆与生活流（Verbatim Episodic Recall）/u,
  /^\[DSH automatic answer completion notice\]/u,
]

export function isSyntheticPromptText(text: string): boolean {
  const trimmed = text.trim()
  if (trimmed === '') return false
  return SYNTHETIC_PROMPT_PREFIX_PATTERNS.some(pattern => pattern.test(trimmed))
}

export function extractPlainTextFromContent(content: unknown): string {
  if (!Array.isArray(content)) return ''
  const parts: string[] = []
  for (const block of content) {
    if (
      typeof block === 'object'
      && block !== null
      && (block as { type?: unknown }).type === 'text'
      && typeof (block as { text?: unknown }).text === 'string'
      && (block as { text: string }).text.trim() !== ''
    ) {
      parts.push((block as { text: string }).text)
    }
  }
  return parts.join('\n')
}

export function isHumanUserMessage(
  message: HumanUserMessageCandidate | undefined,
  options?: HumanUserMessageFilterOptions,
): boolean {
  if (message === undefined || message === null || message.role !== 'user') return false
  if (message.surfaceOp !== undefined && message.surfaceOp !== 'append') return false
  const allowed = options?.allowedSourceKinds ?? HUMAN_USER_SOURCE_KINDS
  const kind = message.source?.kind
  if (typeof kind !== 'string' || !allowed.has(kind)) return false
  if (message.source?.form !== undefined) return false
  if (Array.isArray(message.content)) {
    const text = extractPlainTextFromContent(message.content)
    if (text !== '' && isSyntheticPromptText(text)) return false
  }
  return true
}

export function isHumanUserSessionEvent(
  event: HumanUserSessionEventCandidate | undefined,
  options?: HumanUserMessageFilterOptions,
): boolean {
  if (event === undefined || event === null || event.type !== 'user/message') return false
  const data = event.data ?? undefined
  return isHumanUserMessage(
    {
      role: data?.role === undefined ? 'user' : data.role,
      source: data?.source,
      content: data?.content,
      surfaceOp: event.surfaceOp,
    },
    options,
  )
}
