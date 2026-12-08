import { createHash } from 'node:crypto'
import {
  assistantT1PreferenceKeys,
  assistantT1PreferenceValues,
  type AssistantT1PreferenceKey,
} from '@dsh-ray/assistant-growth-contract'
import type { LlmRuntime } from '@deepseek-ai/dsh-llm'
import type {
  ConfigCategoryId,
  ConfigPickerCategorySnapshot,
  ConfigPickerField,
  ConfigPickerIntent,
  ConfigPickerProviderItem,
  ConfigPickerSelectOption,
  ConversationKind,
  DeliveryLearningControlReceipt,
} from './types.js'

export interface SettingsDescriptorLike {
  readonly ns: string
  readonly autoGenerate?: boolean
  readonly schema?: unknown
  readonly value: unknown
  readonly revision: number
}

export type SettingsPathOpLike =
  | { readonly op: 'set'; readonly path: readonly string[]; readonly value: unknown }
  | { readonly op: 'unset'; readonly path: readonly string[] }

export interface SettingsFormsLike {
  describe(options?: { redactSecrets?: boolean }): readonly SettingsDescriptorLike[]
  mutate(ns: string, ops: readonly SettingsPathOpLike[], expectedRevision?: number): Promise<void>
}

export interface CredentialInfoLike {
  readonly configured: boolean
  readonly source?: string
  readonly writable: boolean
  readonly masked?: string
}

export interface CredentialsLike {
  describe(ref: unknown): Promise<CredentialInfoLike>
  set(ref: unknown, value: string): Promise<void>
}

export interface AgentDefaultModelLike {
  currentSelection(): { readonly provider: string; readonly model: string; readonly reasoningEffort?: unknown }
  saveSelection(next: { readonly provider: string; readonly model: string; readonly reasoningEffort?: string }): Promise<void>
}

export interface PreferenceLearningLike {
  health?: () => Readonly<{ enabled?: boolean }>
  hostReview?: (input: {
    workspace: string
    preset: string
    principal: string
    principalLineage: Readonly<{ principalRecordId: string; principalVersion: number }>
    operationId: string
    limit?: number
  }) => Readonly<{
    hypotheses: readonly Readonly<{ key: string; value: string; state: string; version: number }>[]
  }>
}

export const CONFIG_CATEGORY_ORDER: readonly ConfigCategoryId[] = Object.freeze([
  'conversation',
  'lark',
  'routing',
  'providers',
])

export const NEW_PROVIDER_SENTINEL = '__new__' as const
const DEFAULT_EFFORT_SENTINEL = '__default__' as const
const CREDENTIAL_REF_PATTERN = /^[A-Za-z_][A-Za-z0-9_]*$/u
const PROVIDER_ID_PATTERN = /^[A-Za-z0-9][A-Za-z0-9._-]{0,63}$/u
const LARK_NAMESPACE_PATTERN = /^dsh-ray-lark-channel(?:$|[:@])/u
const TRAEX_NAMESPACE_PATTERN = /^dsh-ray-traex-acp-provider(?:$|[:@])/u
const OWNER_CONSOLE_NAMESPACE_PATTERN = /^dsh-ray-owner-console(?:$|[:@])/u
const DEFAULT_MODEL_NAMESPACE_PATTERN = /^agent-default-model(?:$|[:@])/u
export const OWNER_CONSOLE_PROCESS_LOGS_KEY = 'showProcessLogs' as const
const PI_AI_NAMESPACE_PATTERN = /^llm-pi-ai(?:$|[:@])/u
const DEEPSEEK_NAMESPACE_PATTERN = /^(?:dsh-llm-deepseek|deepseek-official)(?:$|[:@])/u

const EXCLUDED_NAMESPACES = new Set([
  'kernel',
  'kernel.json',
  'assistant-policy',
  'dsh-ray-assistant-policy',
  'assistant-isolation',
  'dsh-ray-assistant-isolation',
  'assistant-actions',
  'dsh-ray-assistant-actions',
  'assistant-verifier',
  'dsh-ray-assistant-verifier',
  'credentials-keychain',
  'dsh-ray-credentials-keychain',
  'assistant-delivery',
  'dsh-ray-assistant-delivery',
])

const ALLOWED_LARK_UX_FIELDS = new Set([
  'showProgress',
  'progressDetails',
  'showBackgroundProgress',
  'statusReactions',
  'requireMentionInGroups',
  'groupTopicThreads',
  'maxTextBytes',
  'staleAfterMs',
])

const EXCLUDED_LARK_FIELDS = new Set([
  'enabled',
  'account',
  'tenant',
  'appId',
  'appSecretEnv',
  'credentialHandle',
  'secretSource',
  'credentialPurpose',
  'credentialLeaseMs',
  'domain',
  'handshakeTimeoutMs',
  'requestTimeoutMs',
  'imageDownloadTimeoutMs',
  'userQuestionTtlMs',
  'allowedCalendarIds',
])

const ALLOWED_TRAEX_FIELDS = new Set([
  'enabled',
  'agyEnabled',
  'cwdMode',
  'traexMode',
  'agyMode',
  'agyDisableTelemetry',
  'logDiagnostics',
])

const RESERVED_PI_AI_PROVIDER_IDS = new Set([
  'traex-agent',
  'agy-agent',
  'deepseek-official',
  NEW_PROVIDER_SENTINEL,
])

export const PI_AI_SUPPORTED_APIS = Object.freeze([
  'openai-completions',
  'openai-responses',
  'anthropic-messages',
] as const)

const T1_KEY_METADATA: Readonly<Record<AssistantT1PreferenceKey, {
  readonly label: string
  readonly description: string
  readonly defaultDisplay: string
  readonly optionLabels: Readonly<Record<string, string>>
}>> = Object.freeze({
  'response.verbosity': {
    label: '回复详略度',
    description: '控制日常回答的篇幅与信息密度',
    defaultDisplay: 'balanced',
    optionLabels: { concise: '简洁（concise）', balanced: '均衡（balanced）', detailed: '详细（detailed）' },
  },
  'response.structure': {
    label: '回复结构风格',
    description: '控制回答的组织形式（段落或列表）',
    defaultDisplay: 'mixed',
    optionLabels: { prose: '自然段落（prose）', bullets: '要点列表（bullets）', mixed: '混合排版（mixed）' },
  },
  'response.language': {
    label: '默认回复语言',
    description: '控制助手优先使用的语言',
    defaultDisplay: 'zh-CN',
    optionLabels: { 'zh-CN': '简体中文（zh-CN）', en: 'English（en）' },
  },
  'response.explanation_depth': {
    label: '解释深度',
    description: '先给结论还是展开原理与步骤',
    defaultDisplay: 'balanced',
    optionLabels: { 'result-first': '结论优先（result-first）', balanced: '均衡（balanced）', tutorial: '教程展开（tutorial）' },
  },
  'suggestion.frequency': {
    label: '主动建议频率',
    description: '控制完成任务后附带扩展建议的频率',
    defaultDisplay: 'normal',
    optionLabels: { low: '低频（low）', normal: '正常（normal）' },
  },
  'recommendation.ranking': {
    label: '记忆与推荐排序',
    description: '控制上下文召回与候选排序倾向',
    defaultDisplay: 'evidence',
    optionLabels: { recency: '最近优先（recency）', familiarity: '熟悉度优先（familiarity）', evidence: '证据强度优先（evidence）' },
  },
})

export const T1_TEXT_KEY_ALIASES: Readonly<Record<string, AssistantT1PreferenceKey>> = Object.freeze({
  'response.verbosity': 'response.verbosity',
  verbosity: 'response.verbosity',
  'response.structure': 'response.structure',
  structure: 'response.structure',
  'response.language': 'response.language',
  language: 'response.language',
  'response.explanation_depth': 'response.explanation_depth',
  explanation_depth: 'response.explanation_depth',
  explanation: 'response.explanation_depth',
  'suggestion.frequency': 'suggestion.frequency',
  suggestion_frequency: 'suggestion.frequency',
  'recommendation.ranking': 'recommendation.ranking',
  recommendation_ranking: 'recommendation.ranking',
})

export function isExcludedConfigTarget(target: string): boolean {
  const normalized = target.trim().toLowerCase()
  if (normalized === '') return true
  if (normalized.includes('kernel.json') || normalized.startsWith('kernel/') || normalized.startsWith('kernel.')) {
    return true
  }
  const baseNs = normalized.split(/[:@.]/u)[0] ?? normalized
  return EXCLUDED_NAMESPACES.has(normalized) || EXCLUDED_NAMESPACES.has(baseNs)
}

export function isAllowedConfigField(namespace: string, field: string): boolean {
  if (isExcludedConfigTarget(namespace)) return false
  if (LARK_NAMESPACE_PATTERN.test(namespace)) {
    return !EXCLUDED_LARK_FIELDS.has(field) && ALLOWED_LARK_UX_FIELDS.has(field)
  }
  if (TRAEX_NAMESPACE_PATTERN.test(namespace)) {
    return ALLOWED_TRAEX_FIELDS.has(field)
  }
  if (OWNER_CONSOLE_NAMESPACE_PATTERN.test(namespace)) {
    return field === OWNER_CONSOLE_PROCESS_LOGS_KEY
  }
  if (DEFAULT_MODEL_NAMESPACE_PATTERN.test(namespace)) {
    return field === 'provider' || field === 'model' || field === 'reasoningEffort'
  }
  if (DEEPSEEK_NAMESPACE_PATTERN.test(namespace)) {
    return field === 'baseURL' || field === 'thinking' || field === 'reasoningEffort' || field === 'maxTokens'
  }
  if (PI_AI_NAMESPACE_PATTERN.test(namespace)) {
    return field === 'providers'
  }
  return false
}

export function redactConfigSecret(text: string, secret?: string): string {
  if (typeof secret !== 'string') return text
  const trimmed = secret.trim()
  if (trimmed === '') return text
  const candidates = new Set<string>([secret, trimmed])
  const ordered = [...candidates].sort((a, b) => b.length - a.length)
  let out = text
  for (const candidate of ordered) {
    out = out.split(candidate).join('[REDACTED]')
    const hexLower = Buffer.from(candidate, 'utf8').toString('hex')
    const hexUpper = hexLower.toUpperCase()
    if (hexLower.length >= 8) {
      out = out.split(hexLower).join('[REDACTED]')
      if (hexUpper !== hexLower) out = out.split(hexUpper).join('[REDACTED]')
    }
  }
  return out
}

export function deriveCredentialRefName(providerId: string): string {
  const trimmed = providerId.trim()
  if (trimmed === 'deepseek-official') return 'DEEPSEEK_API_KEY'
  const normalized = trimmed
    .replaceAll(/[^A-Za-z0-9]+/gu, '_')
    .replaceAll(/^_+|_+$/gu, '')
    .toUpperCase()
  return `${normalized || 'PROVIDER'}_API_KEY`
}

export function validateCredentialRefName(raw: string): string {
  const trimmed = raw.trim()
  if (!CREDENTIAL_REF_PATTERN.test(trimmed)) {
    throw new Error(`凭据引用名无效（须为合法环境变量名，如 OPENROUTER_API_KEY）：${trimmed}`)
  }
  return trimmed
}

export function validateApiKeyInput(raw: string): string {
  const trimmed = raw.trim()
  if (trimmed.length === 0) {
    throw new Error('API Key 不能为空')
  }
  if (/^bearer\s+/iu.test(trimmed)) {
    throw new Error('API Key 不应包含 "Bearer " 前缀，请只输入 Key 本身')
  }
  if (!/^[\x21-\x7E]+$/u.test(trimmed)) {
    throw new Error('API Key 包含空白、换行或非 ASCII 可打印字符，请检查后重试')
  }
  return trimmed
}

function asRecord(value: unknown): Record<string, unknown> {
  return value !== null && typeof value === 'object' && !Array.isArray(value)
    ? (value as Record<string, unknown>)
    : {}
}

function findSettingsEntry(
  entries: readonly SettingsDescriptorLike[],
  pattern: RegExp,
): SettingsDescriptorLike | undefined {
  return entries.find(entry => !isExcludedConfigTarget(entry.ns) && pattern.test(entry.ns))
}

function boolSelect(
  key: string,
  label: string,
  description: string,
  currentValue: boolean,
  trueLabel = '开启（true）',
  falseLabel = '关闭（false）',
): ConfigPickerField {
  return {
    kind: 'select',
    key,
    label,
    description,
    options: [
      { value: 'true', label: trueLabel },
      { value: 'false', label: falseLabel },
    ],
    currentValue: currentValue ? 'true' : 'false',
  }
}

function parseBoolString(raw: string, label: string): boolean {
  const normalized = raw.trim().toLowerCase()
  if (normalized === 'true' || normalized === '1' || normalized === 'on' || normalized === 'yes') return true
  if (normalized === 'false' || normalized === '0' || normalized === 'off' || normalized === 'no') return false
  throw new Error(`${label} 必须为 true 或 false`)
}

function parseBoundedInt(raw: string, min: number, max: number, label: string): number {
  const trimmed = raw.trim()
  if (!/^-?\d+$/u.test(trimmed)) throw new Error(`${label} 必须是整数`)
  const parsed = Number(trimmed)
  if (!Number.isSafeInteger(parsed) || parsed < min || parsed > max) {
    throw new Error(`${label} 必须在 ${min} 到 ${max} 之间`)
  }
  return parsed
}

function validateHttpUrl(raw: string, label: string): string {
  const trimmed = raw.trim()
  if (trimmed === '' || /[\s\p{Cc}]/u.test(trimmed)) {
    throw new Error(`${label} 不能为空或包含空白/控制字符`)
  }
  let parsed: URL
  try {
    parsed = new URL(trimmed)
  } catch {
    throw new Error(`${label} 不是合法的 URL`)
  }
  if (parsed.protocol !== 'http:' && parsed.protocol !== 'https:') {
    throw new Error(`${label} 仅支持 http:// 或 https://`)
  }
  return trimmed
}

function formatCredentialBadge(info: CredentialInfoLike | undefined, available: boolean): string {
  if (!available) return '凭证服务未挂载'
  if (info === undefined || !info.configured) return '未配置'
  const masked = typeof info.masked === 'string' && info.masked.trim() !== '' ? info.masked : '***'
  const source = typeof info.source === 'string' && info.source.trim() !== '' ? ` · ${info.source}` : ''
  return `已配置（${masked}${source}）`
}

export interface ConfigSnapshotBuildInput {
  readonly operationId: string
  readonly issuedAt: number
  readonly expiresAt: number
  readonly bindingVersion: number
  readonly sessionId: string
  readonly conversationKind: ConversationKind
  readonly activeCategory: ConfigCategoryId
  readonly activeProviderId?: string
  readonly workspace: string
  readonly preset: string
  readonly principalId: string
  readonly principalLineage?: Readonly<{ principalRecordId: string; principalVersion: number }>
  readonly settings?: SettingsFormsLike
  readonly credentials?: CredentialsLike
  readonly agentDefaultModel?: AgentDefaultModelLike
  readonly llm?: LlmRuntime
  readonly preferenceLearning?: PreferenceLearningLike
  readonly learningExplainReceipt?: DeliveryLearningControlReceipt
  readonly categoryNotices?: Partial<Record<ConfigCategoryId, string>>
}

export async function buildConfigPickerSnapshot(
  input: ConfigSnapshotBuildInput,
): Promise<ConfigPickerIntent> {
  const descriptors = input.settings?.describe({ redactSecrets: true }) ?? []

  // 1. Conversation (T1 Preferences via assistantPreferenceLearning + optional owner-console showProcessLogs)
  const conversationCategory = buildConversationCategory(input, descriptors, input.settings !== undefined)

  // 2. Lark UX (dsh-ray-lark-channel)
  const larkCategory = buildLarkCategory(descriptors, input.settings !== undefined, input.categoryNotices?.lark)

  // 3. Routing (agent-default-model + dsh-ray-traex-acp-provider + optional dsh-llm-deepseek)
  const routingCategory = await buildRoutingCategory({
    descriptors,
    hasSettings: input.settings !== undefined,
    ...(input.agentDefaultModel === undefined ? {} : { agentDefaultModel: input.agentDefaultModel }),
    ...(input.llm === undefined ? {} : { llm: input.llm }),
    ...(input.categoryNotices?.routing === undefined ? {} : { notice: input.categoryNotices.routing }),
  })

  // 4. Providers & Credentials (STRICT DM-ONLY)
  const providersCategory = await buildProvidersCategory({
    conversationKind: input.conversationKind,
    descriptors,
    hasSettings: input.settings !== undefined,
    ...(input.credentials === undefined ? {} : { credentials: input.credentials }),
    ...(input.activeProviderId === undefined ? {} : { activeProviderId: input.activeProviderId }),
    ...(input.categoryNotices?.providers === undefined ? {} : { notice: input.categoryNotices.providers }),
  })

  const categories: readonly ConfigPickerCategorySnapshot[] = [
    conversationCategory,
    larkCategory,
    routingCategory,
    providersCategory,
  ]

  const resolvedActiveProviderId = input.conversationKind === 'dm'
    ? providersCategory.activeProviderId
    : undefined

  const digestInput = {
    bindingVersion: input.bindingVersion,
    sessionId: input.sessionId,
    conversationKind: input.conversationKind,
    categories: categories.map(cat => ({
      id: cat.id,
      available: cat.available,
      namespace: cat.namespace ?? null,
      revision: cat.revision ?? null,
      fields: cat.fields.map(f => ({
        key: f.key,
        val: f.kind === 'select' ? f.currentValue : (f.inputType === 'password' ? (f.statusBadge ?? '') : (f.currentValue ?? '')),
      })),
      providers: cat.providers?.map(p => ({
        id: p.id,
        ref: p.credentialRef ?? null,
        masked: p.credentialMasked ?? null,
        configured: p.credentialConfigured ?? false,
        fields: p.fields.map(f => ({
          key: f.key,
          val: f.kind === 'select' ? f.currentValue : (f.inputType === 'password' ? (f.statusBadge ?? '') : (f.currentValue ?? '')),
        })),
      })),
    })),
  }
  const stateHash = createHash('sha256')
    .update('assistant-delivery-config-picker-state-v1\0')
    .update(JSON.stringify(digestInput))
    .digest('hex')

  return {
    operationId: input.operationId,
    issuedAt: input.issuedAt,
    expiresAt: input.expiresAt,
    bindingVersion: input.bindingVersion,
    sessionId: input.sessionId,
    conversationKind: input.conversationKind,
    activeCategory: input.activeCategory,
    ...(resolvedActiveProviderId === undefined ? {} : { activeProviderId: resolvedActiveProviderId }),
    stateHash,
    categories,
  }
}

function buildConversationCategory(
  input: ConfigSnapshotBuildInput,
  descriptors: readonly SettingsDescriptorLike[],
  hasSettings: boolean,
): ConfigPickerCategorySnapshot {
  const explain = input.learningExplainReceipt
  const health = input.preferenceLearning?.health?.()
  const activeValues = new Map<string, string>()

  if (explain !== undefined && explain.outcome === 'applied' && explain.explanation !== undefined) {
    for (const item of explain.explanation) {
      if (item.state === 'active') activeValues.set(item.key, item.value)
    }
  } else if (input.preferenceLearning?.hostReview !== undefined && input.principalLineage !== undefined) {
    try {
      const review = input.preferenceLearning.hostReview({
        workspace: input.workspace,
        preset: input.preset,
        principal: input.principalId,
        principalLineage: input.principalLineage,
        operationId: `cfg-view:${input.operationId}`,
        limit: 50,
      })
      for (const h of review.hypotheses) {
        if (h.state === 'active') activeValues.set(h.key, h.value)
      }
    } catch {
      // Fall back cleanly if hostReview is unavailable or unauthorized for read.
    }
  }

  const appliedExplain = explain?.outcome === 'applied' ? explain : undefined
  const prefAvailable = appliedExplain !== undefined || explain !== undefined || input.preferenceLearning !== undefined
  const ownerConsoleEntry = hasSettings ? findSettingsEntry(descriptors, OWNER_CONSOLE_NAMESPACE_PATTERN) : undefined
  const available = prefAvailable || ownerConsoleEntry !== undefined
  const mode = appliedExplain?.state?.mode ?? (health?.enabled === false ? 'disabled' : 'active')
  const collectionMode = appliedExplain?.state?.collectionMode
  let subtitle = '调整助手回复风格与偏好（立即通过 T1 偏好账本生效）'
  let notice = input.categoryNotices?.conversation
  if (!prefAvailable && ownerConsoleEntry !== undefined) {
    subtitle = '偏好学习服务（preference-learning）当前未挂载，仅可配置桌面端过程日志开关'
    notice ??= '偏好学习服务（preference-learning）当前未挂载，仅可修改桌面端过程日志开关。'
  } else if (!available) {
    subtitle = '偏好学习服务（preference-learning）当前未挂载'
  } else if (mode === 'disabled') {
    subtitle = '偏好学习服务当前已停用（enabled=false）'
    notice ??= '偏好学习服务当前已停用；提交修改可能不会立即激活。'
  } else if (collectionMode === 'paused' || mode === 'paused') {
    subtitle = '偏好学习当前处于暂停状态（可发送 /learning resume 恢复）'
    notice ??= '当前偏好学习已暂停，新提交仅在恢复后激活。'
  }

  const t1Fields: ConfigPickerField[] = assistantT1PreferenceKeys.map(key => {
    const meta = T1_KEY_METADATA[key]
    const options: readonly ConfigPickerSelectOption[] = assistantT1PreferenceValues[key].map(val => ({
      value: val,
      label: meta.optionLabels[val] ?? val,
    }))
    const currentValue = activeValues.get(key) ?? meta.defaultDisplay
    return {
      kind: 'select',
      key,
      label: meta.label,
      description: meta.description,
      options,
      currentValue,
    }
  })

  const showProcessLogsField = ownerConsoleEntry === undefined
    ? undefined
    : boolSelect(
        OWNER_CONSOLE_PROCESS_LOGS_KEY,
        '桌面端过程日志（COT / 工具细节）',
        '开启后在桌面端对话中保留可展开的思考与工具执行过程；关闭时默认隐藏仅保留简洁状态',
        asRecord(ownerConsoleEntry.value)[OWNER_CONSOLE_PROCESS_LOGS_KEY] === true,
        '开启展示（true）',
        '默认隐藏（false）',
      )

  const fields: ConfigPickerField[] = showProcessLogsField === undefined
    ? t1Fields
    : prefAvailable
      ? [...t1Fields, showProcessLogsField]
      : [showProcessLogsField]

  return {
    id: 'conversation',
    label: '对话偏好',
    subtitle,
    available,
    ...(ownerConsoleEntry === undefined ? {} : { namespace: ownerConsoleEntry.ns, revision: ownerConsoleEntry.revision }),
    ...(available ? {} : { unavailableReason: 'assistantPreferenceLearning 服务未挂载' }),
    ...(notice === undefined ? {} : { notice }),
    fields,
  }
}

function buildLarkCategory(
  descriptors: readonly SettingsDescriptorLike[],
  hasSettings: boolean,
  notice?: string,
): ConfigPickerCategorySnapshot {
  const entry = findSettingsEntry(descriptors, LARK_NAMESPACE_PATTERN)
  if (!hasSettings || entry === undefined) {
    return {
      id: 'lark',
      label: '飞书体验',
      subtitle: '实时调整飞书进度展示、群聊 @ 触发与消息限额（热更新不断连）',
      available: false,
      unavailableReason: hasSettings ? 'dsh-ray-lark-channel 未挂载或未处于活动状态' : 'Host settings 服务未挂载',
      ...(notice === undefined ? {} : { notice }),
      fields: [],
    }
  }
  const value = asRecord(entry.value)
  const showProgress = value['showProgress'] !== false
  const progressDetails = value['progressDetails'] === 'off' ? 'off' : 'direct'
  const showBackgroundProgress = value['showBackgroundProgress'] === true
  const statusReactions = value['statusReactions'] !== false
  const requireMentionInGroups = value['requireMentionInGroups'] !== false
  const groupTopicThreads = value['groupTopicThreads'] === true
  const maxTextBytes = typeof value['maxTextBytes'] === 'number' && Number.isSafeInteger(value['maxTextBytes'])
    ? value['maxTextBytes']
    : 65_536
  const staleAfterMs = typeof value['staleAfterMs'] === 'number' && Number.isSafeInteger(value['staleAfterMs'])
    ? value['staleAfterMs']
    : 300_000

  const fields: ConfigPickerField[] = [
    boolSelect('showProgress', '执行进度卡片', '在回复过程中展示实时执行进度卡', showProgress),
    {
      kind: 'select',
      key: 'progressDetails',
      label: '私聊工具执行详情',
      description: '控制私聊进度卡是否展示具体工具调用摘要',
      options: [
        { value: 'direct', label: '私聊展示详情（direct）' },
        { value: 'off', label: '关闭详情（off）' },
      ],
      currentValue: progressDetails,
    },
    boolSelect('showBackgroundProgress', '后台任务进度展示', '是否展示后台 Goal 轮次的非终态进度', showBackgroundProgress),
    boolSelect('statusReactions', '消息状态表情反馈', '收到消息和回复完成后自动添加状态表情', statusReactions),
    boolSelect('requireMentionInGroups', '群聊必须 @ 机器人', '开启后群聊仅响应 @ 机器人的消息', requireMentionInGroups),
    boolSelect('groupTopicThreads', '群聊按话题串隔离会话', '开启后每个飞书群话题 thread_id 作为独立会话', groupTopicThreads),
    {
      kind: 'input',
      key: 'maxTextBytes',
      label: '单条消息最大字节（1..1048576）',
      description: '超出该字节预算将触发自动压缩或文本附件发送',
      inputType: 'number',
      currentValue: String(maxTextBytes),
      placeholder: '65536',
      maxLength: 16,
    },
    {
      kind: 'input',
      key: 'staleAfterMs',
      label: '过期消息忽略阈值（毫秒 1000..86400000）',
      description: '超过该延迟的积压飞书事件将被安全跳过',
      inputType: 'number',
      currentValue: String(staleAfterMs),
      placeholder: '300000',
      maxLength: 16,
    },
  ]

  return {
    id: 'lark',
    label: '飞书体验',
    subtitle: '实时热更新飞书通道交互参数（不重启 WebSocket 长连接）',
    available: true,
    namespace: entry.ns,
    revision: entry.revision,
    ...(notice === undefined ? {} : { notice }),
    fields,
  }
}

async function buildRoutingCategory(input: {
  readonly descriptors: readonly SettingsDescriptorLike[]
  readonly hasSettings: boolean
  readonly agentDefaultModel?: AgentDefaultModelLike
  readonly llm?: LlmRuntime
  readonly notice?: string
}): Promise<ConfigPickerCategorySnapshot> {
  const defaultEntry = findSettingsEntry(input.descriptors, DEFAULT_MODEL_NAMESPACE_PATTERN)
  const traexEntry = findSettingsEntry(input.descriptors, TRAEX_NAMESPACE_PATTERN)
  const deepseekEntry = findSettingsEntry(input.descriptors, DEEPSEEK_NAMESPACE_PATTERN)
  const fields: ConfigPickerField[] = []

  // Default Model fields
  let currentProvider = ''
  let currentModel = ''
  let currentEffort = ''
  if (input.agentDefaultModel !== undefined) {
    try {
      const sel = input.agentDefaultModel.currentSelection()
      currentProvider = sel.provider
      currentModel = sel.model
      currentEffort = sel.reasoningEffort === undefined ? '' : String(sel.reasoningEffort)
    } catch {
      // Fallback to settings descriptor below.
    }
  }
  if (currentProvider === '' && defaultEntry !== undefined) {
    const val = asRecord(defaultEntry.value)
    if (typeof val['provider'] === 'string') currentProvider = val['provider']
    if (typeof val['model'] === 'string') currentModel = val['model']
    if (typeof val['reasoningEffort'] === 'string') currentEffort = val['reasoningEffort']
  }

  const defaultRouteAvailable = defaultEntry !== undefined || input.agentDefaultModel !== undefined
  if (defaultRouteAvailable) {
    const routeOptions: ConfigPickerSelectOption[] = []
    const seenRoutes = new Set<string>()
    const addRoute = (provider: string, model: string, label?: string) => {
      const route = `${provider}/${model}`
      if (seenRoutes.has(route) || routeOptions.length >= 60) return
      seenRoutes.add(route)
      routeOptions.push({ value: route, label: label ?? route })
    }
    if (currentProvider !== '' && currentModel !== '') {
      addRoute(currentProvider, currentModel, `${currentProvider}/${currentModel}（当前默认）`)
    }
    if (input.llm !== undefined) {
      const providers = input.llm.listProviders()
      for (const p of providers) {
        try {
          const models = await input.llm.listModels(p.id)
          for (const m of models.slice(0, 25)) {
            addRoute(p.id, m.id, `${p.name} / ${m.name === m.id ? m.id : `${m.name} (${m.id})`}`)
          }
        } catch {
          // Ignore providers whose model directory probe fails.
        }
      }
    }
    if (routeOptions.length > 0) {
      fields.push({
        kind: 'select',
        key: 'defaultRoute',
        label: '全局默认模型（新会话生效）',
        description: '配置新建会话与未指定会话覆盖时的默认 provider/model',
        options: routeOptions,
        currentValue: currentProvider !== '' && currentModel !== ''
          ? `${currentProvider}/${currentModel}`
          : routeOptions[0]!.value,
      })
    }
    const effortOptions: ConfigPickerSelectOption[] = [
      { value: DEFAULT_EFFORT_SENTINEL, label: '默认（由模型决定）' },
      { value: 'low', label: '低（low）' },
      { value: 'medium', label: '中（medium）' },
      { value: 'high', label: '高（high）' },
      { value: 'xhigh', label: '极高（xhigh）' },
      { value: 'max', label: '最高（max）' },
    ]
    if (input.llm !== undefined && typeof input.llm.resolveModelInfo === 'function'
      && currentProvider !== '' && currentModel !== '') {
      try {
        const resolved = await input.llm.resolveModelInfo(currentProvider, currentModel)
        for (const effort of resolved?.reasoning?.efforts ?? []) {
          const effortId = typeof effort?.id === 'string' ? effort.id.trim() : ''
          if (effortId === '' || effortOptions.some(opt => opt.value === effortId)) continue
          const effortName = typeof effort?.name === 'string' ? effort.name.trim() : ''
          effortOptions.push({
            value: effortId,
            label: effortName !== '' && effortName !== effortId ? `${effortName}（${effortId}）` : effortId,
          })
        }
      } catch {
        // Best-effort effort discovery; keep baseline effort options on failure.
      }
    }
    if (currentEffort !== '' && !effortOptions.some(opt => opt.value === currentEffort)) {
      effortOptions.push({ value: currentEffort, label: currentEffort })
    }
    fields.push({
      kind: 'select',
      key: 'defaultReasoningEffort',
      label: '默认 Reasoning Effort 档位',
      description: '控制支持推理强度的默认模型档位',
      options: effortOptions,
      currentValue: currentEffort === '' ? DEFAULT_EFFORT_SENTINEL : currentEffort,
    })
  }

  // TraeX / Antigravity ACP volatile flags
  if (traexEntry !== undefined) {
    const val = asRecord(traexEntry.value)
    fields.push(
      boolSelect('acpEnabled', 'TraeX 本地路由（traex-agent）', '实时注册或注销 TraeX ACP 编码模型路由', val['enabled'] === true),
      boolSelect('acpAgyEnabled', 'Antigravity 本地路由（agy-agent）', '实时注册或注销 Antigravity ACP 编码模型路由', val['agyEnabled'] === true),
      {
        kind: 'select',
        key: 'acpCwdMode',
        label: 'ACP 工作目录模式（cwdMode）',
        description: '使用当前 DSH 会话工作区或固定配置目录',
        options: [
          { value: 'session', label: '跟随会话工作区（session）' },
          { value: 'exact', label: '固定 cwd（exact）' },
        ],
        currentValue: val['cwdMode'] === 'exact' ? 'exact' : 'session',
      },
      {
        kind: 'select',
        key: 'acpTraexMode',
        label: 'TraeX 会话模式（traexMode）',
        description: '控制 traex acp serve session/new 后的权限模式',
        options: [
          { value: 'default', label: '默认执行模式（default）' },
          { value: 'plan', label: '只读规划模式（plan）' },
        ],
        currentValue: val['traexMode'] === 'plan' ? 'plan' : 'default',
      },
      {
        kind: 'select',
        key: 'acpAgyMode',
        label: 'Antigravity 会话模式（agyMode）',
        description: '控制 agy acp session/new 后的权限模式',
        options: [
          { value: 'default', label: '默认执行模式（default）' },
          { value: 'plan', label: '只读规划模式（plan）' },
        ],
        currentValue: val['agyMode'] === 'plan' ? 'plan' : 'default',
      },
      boolSelect('acpAgyDisableTelemetry', '禁用 Antigravity 遥测', '向 agy acp 传递 --disable-telemetry', val['agyDisableTelemetry'] !== false),
      boolSelect('acpLogDiagnostics', '记录 ACP stderr 诊断日志', '在宿主日志中输出脱敏后的子进程 stderr 尾部', val['logDiagnostics'] === true),
    )
  }

  // Optional DeepSeek settings when mounted
  if (deepseekEntry !== undefined) {
    const val = asRecord(deepseekEntry.value)
    if (val['thinking'] === 'enabled' || val['thinking'] === 'disabled' || val['thinking'] === undefined) {
      fields.push({
        kind: 'select',
        key: 'deepseekThinking',
        label: 'DeepSeek 思考模式（thinking）',
        description: '控制 deepseek-official 默认思考模式',
        options: [
          { value: 'enabled', label: '开启（enabled）' },
          { value: 'disabled', label: '关闭（disabled）' },
        ],
        currentValue: val['thinking'] === 'disabled' ? 'disabled' : 'enabled',
      })
    }
    const dsEffort = typeof val['reasoningEffort'] === 'string' ? val['reasoningEffort'] : DEFAULT_EFFORT_SENTINEL
    fields.push({
      kind: 'select',
      key: 'deepseekReasoningEffort',
      label: 'DeepSeek Reasoning Effort',
      options: [
        { value: DEFAULT_EFFORT_SENTINEL, label: '默认' },
        { value: 'off', label: '关闭（off）' },
        { value: 'low', label: '低（low）' },
        { value: 'high', label: '高（high）' },
        { value: 'max', label: '最高（max）' },
      ],
      currentValue: dsEffort,
    })
  }

  const available = fields.length > 0
  return {
    id: 'routing',
    label: '默认模型与路由',
    subtitle: '修改全局默认模型及本地 ACP 编码路由开关（实时生效）',
    available,
    ...(available ? {} : {
      unavailableReason: input.hasSettings
        ? 'agent-default-model 与 dsh-ray-traex-acp-provider 均未挂载'
        : 'Host settings 与默认模型服务均未挂载',
    }),
    ...(defaultEntry !== undefined
      ? { namespace: defaultEntry.ns, revision: defaultEntry.revision }
      : traexEntry !== undefined
        ? { namespace: traexEntry.ns, revision: traexEntry.revision }
        : {}),
    ...(input.notice === undefined ? {} : { notice: input.notice }),
    fields,
  }
}

async function describeRefSafe(
  credentials: CredentialsLike | undefined,
  refName: string,
): Promise<CredentialInfoLike | undefined> {
  if (credentials === undefined || !CREDENTIAL_REF_PATTERN.test(refName)) return undefined
  try {
    return await credentials.describe(refName)
  } catch {
    return undefined
  }
}

async function buildProvidersCategory(input: {
  readonly conversationKind: ConversationKind
  readonly descriptors: readonly SettingsDescriptorLike[]
  readonly hasSettings: boolean
  readonly credentials?: CredentialsLike
  readonly activeProviderId?: string
  readonly notice?: string
}): Promise<ConfigPickerCategorySnapshot> {
  if (input.conversationKind !== 'dm') {
    return {
      id: 'providers',
      label: 'Provider 与密钥',
      subtitle: '仅限私聊（DM）查看与修改模型 Provider 及 API Key',
      available: false,
      dmOnly: true,
      unavailableReason: '安全限制：模型 Provider 与 API Key 配置仅限在机器人私聊（DM）中进行，群聊已自动屏蔽。',
      ...(input.notice === undefined ? {} : { notice: input.notice }),
      fields: [],
    }
  }

  const piAiEntry = findSettingsEntry(input.descriptors, PI_AI_NAMESPACE_PATTERN)
  const deepseekEntry = findSettingsEntry(input.descriptors, DEEPSEEK_NAMESPACE_PATTERN)
  const providersMap = asRecord(asRecord(piAiEntry?.value)['providers'])
  const providerItems: ConfigPickerProviderItem[] = []

  // Existing llm-pi-ai providers
  for (const [providerId, rawProfile] of Object.entries(providersMap)) {
    if (providerItems.length >= 25) break
    const profile = asRecord(rawProfile)
    const displayName = typeof profile['displayName'] === 'string' && profile['displayName'].trim() !== ''
      ? profile['displayName'].trim()
      : providerId
    const api = typeof profile['api'] === 'string' && (PI_AI_SUPPORTED_APIS as readonly string[]).includes(profile['api'])
      ? profile['api']
      : 'openai-completions'
    const baseURL = typeof profile['baseURL'] === 'string' ? profile['baseURL'] : ''
    const apiKeyEnv = typeof profile['apiKeyEnv'] === 'string' && CREDENTIAL_REF_PATTERN.test(profile['apiKeyEnv'])
      ? profile['apiKeyEnv']
      : deriveCredentialRefName(providerId)
    const modelsArr = Array.isArray(profile['models']) ? profile['models'] : []
    const modelIds = modelsArr
      .map(entry => typeof entry === 'string' ? entry : asRecord(entry)['id'])
      .filter((id): id is string => typeof id === 'string' && id.trim() !== '')
      .join(', ')
    const credInfo = await describeRefSafe(input.credentials, apiKeyEnv)

    providerItems.push({
      id: providerId,
      label: `${displayName} [${providerId}]`,
      credentialRef: apiKeyEnv,
      credentialConfigured: credInfo?.configured === true,
      ...(credInfo?.masked === undefined ? {} : { credentialMasked: credInfo.masked }),
      credentialWritable: credInfo?.writable ?? (input.credentials !== undefined),
      fields: [
        {
          kind: 'input',
          key: 'displayName',
          label: '显示名称',
          inputType: 'text',
          currentValue: displayName,
          maxLength: 120,
        },
        {
          kind: 'select',
          key: 'api',
          label: '接口协议（api）',
          options: [
            { value: 'openai-completions', label: 'OpenAI Chat Completions' },
            { value: 'openai-responses', label: 'OpenAI Responses' },
            { value: 'anthropic-messages', label: 'Anthropic Messages' },
          ],
          currentValue: api,
        },
        {
          kind: 'input',
          key: 'baseURL',
          label: 'Base URL',
          description: '完整接口基础地址（https://...）',
          inputType: 'text',
          currentValue: baseURL,
          placeholder: 'https://api.example.com/v1',
          maxLength: 512,
        },
        {
          kind: 'input',
          key: 'models',
          label: '模型 ID 列表（逗号分隔）',
          description: '至少一个模型 ID，例如 gpt-4.1, gpt-4.1-mini',
          inputType: 'text',
          currentValue: modelIds,
          placeholder: 'gpt-4.1, gpt-4.1-mini',
          maxLength: 1_024,
        },
        {
          kind: 'input',
          key: 'apiKeyEnv',
          label: '凭据引用名（apiKeyEnv）',
          description: '写入 $DSH_HOME/.credentials.yaml 的环境变量键名',
          inputType: 'text',
          currentValue: apiKeyEnv,
          placeholder: 'PROVIDER_API_KEY',
          maxLength: 128,
        },
        {
          kind: 'input',
          key: 'apiKey',
          label: 'API Key（只写不回显）',
          description: '留空则保持当前存储密钥不变；提交后写入 0600 凭据文件',
          inputType: 'password',
          placeholder: '留空保持不变，或粘贴新 API Key',
          statusBadge: formatCredentialBadge(credInfo, input.credentials !== undefined),
          maxLength: 512,
          ...(input.credentials === undefined ? { unavailableReason: '凭证服务未挂载' } : {}),
        },
      ],
    })
  }

  // Built-in DeepSeek official credential & optional baseURL
  if (deepseekEntry !== undefined || input.credentials !== undefined) {
    const credInfo = await describeRefSafe(input.credentials, 'DEEPSEEK_API_KEY')
    const dsFields: ConfigPickerField[] = []
    if (deepseekEntry !== undefined) {
      const dsValue = asRecord(deepseekEntry.value)
      dsFields.push({
        kind: 'input',
        key: 'baseURL',
        label: 'DeepSeek Base URL',
        inputType: 'text',
        currentValue: typeof dsValue['baseURL'] === 'string' ? dsValue['baseURL'] : 'https://api.deepseek.com',
        maxLength: 512,
      })
    }
    dsFields.push({
      kind: 'input',
      key: 'apiKey',
      label: 'DEEPSEEK_API_KEY（只写不回显）',
      description: '留空则保持当前密钥不变；更新后立即对下一次调用生效',
      inputType: 'password',
      placeholder: '留空保持不变，或粘贴新 DEEPSEEK_API_KEY',
      statusBadge: formatCredentialBadge(credInfo, input.credentials !== undefined),
      maxLength: 512,
      ...(input.credentials === undefined ? { unavailableReason: '凭证服务未挂载' } : {}),
    })
    providerItems.push({
      id: 'deepseek-official',
      label: 'DeepSeek Official [deepseek-official]',
      credentialRef: 'DEEPSEEK_API_KEY',
      credentialConfigured: credInfo?.configured === true,
      ...(credInfo?.masked === undefined ? {} : { credentialMasked: credInfo.masked }),
      credentialWritable: credInfo?.writable ?? (input.credentials !== undefined),
      fields: dsFields,
    })
  }

  // Always offer "+ New Custom Provider" when llm-pi-ai is mounted
  if (piAiEntry !== undefined) {
    providerItems.push({
      id: NEW_PROVIDER_SENTINEL,
      label: '＋ 新增自定义 Provider（llm-pi-ai）',
      isNew: true,
      credentialWritable: input.credentials !== undefined,
      fields: [
        {
          kind: 'input',
          key: 'providerId',
          label: '新 Provider ID（必填）',
          description: '如 openrouter、my-gateway（字母数字及 ._-）',
          inputType: 'text',
          currentValue: '',
          placeholder: 'my-provider',
          required: true,
          maxLength: 64,
        },
        {
          kind: 'input',
          key: 'displayName',
          label: '显示名称（可选）',
          inputType: 'text',
          currentValue: '',
          placeholder: 'My Provider',
          maxLength: 120,
        },
        {
          kind: 'select',
          key: 'api',
          label: '接口协议（api）',
          options: [
            { value: 'openai-completions', label: 'OpenAI Chat Completions' },
            { value: 'openai-responses', label: 'OpenAI Responses' },
            { value: 'anthropic-messages', label: 'Anthropic Messages' },
          ],
          currentValue: 'openai-completions',
        },
        {
          kind: 'input',
          key: 'baseURL',
          label: 'Base URL（必填）',
          description: '例如 https://openrouter.ai/api/v1',
          inputType: 'text',
          currentValue: '',
          placeholder: 'https://api.example.com/v1',
          required: true,
          maxLength: 512,
        },
        {
          kind: 'input',
          key: 'models',
          label: '模型 ID 列表（必填，逗号分隔）',
          inputType: 'text',
          currentValue: '',
          placeholder: 'gpt-4.1, gpt-4.1-mini',
          required: true,
          maxLength: 1_024,
        },
        {
          kind: 'input',
          key: 'apiKeyEnv',
          label: '凭据引用名（可选，默认自动派生）',
          inputType: 'text',
          currentValue: '',
          placeholder: 'MY_PROVIDER_API_KEY',
          maxLength: 128,
        },
        {
          kind: 'input',
          key: 'apiKey',
          label: 'API Key（只写不回显）',
          description: '仅写入本地 $DSH_HOME/.credentials.yaml（0600），绝不回显',
          inputType: 'password',
          placeholder: '粘贴 API Key（可选，稍后补写）',
          statusBadge: input.credentials === undefined ? '凭证服务未挂载' : '新增时可填写',
          maxLength: 512,
          ...(input.credentials === undefined ? { unavailableReason: '凭证服务未挂载' } : {}),
        },
      ],
    })
  }

  const activeProvider = providerItems.find(item => item.id === input.activeProviderId) ?? providerItems[0]
  const available = providerItems.length > 0 && (piAiEntry !== undefined || input.credentials !== undefined)
  return {
    id: 'providers',
    label: 'Provider 与密钥',
    subtitle: '管理 llm-pi-ai 自定义模型网关与 API Key（仅私聊 · 只写不回显）',
    available,
    dmOnly: true,
    ...(available ? {} : {
      unavailableReason: input.hasSettings || input.credentials !== undefined
        ? 'llm-pi-ai 与凭证服务当前均未挂载'
        : 'Host settings 与 credentials 服务未挂载',
    }),
    ...(piAiEntry !== undefined
      ? { namespace: piAiEntry.ns, revision: piAiEntry.revision }
      : deepseekEntry !== undefined
        ? { namespace: deepseekEntry.ns, revision: deepseekEntry.revision }
        : {}),
    ...(input.notice === undefined ? {} : { notice: input.notice }),
    ...(activeProvider === undefined ? {} : { activeProviderId: activeProvider.id }),
    fields: activeProvider?.fields ?? [],
    providers: providerItems,
  }
}

export interface ConfigMutationOutcome {
  readonly ok: boolean
  readonly conflict?: boolean
  readonly message: string
  readonly activeProviderId?: string
}

export function readOwnerConsoleShowProcessLogs(settings?: SettingsFormsLike): boolean | undefined {
  if (settings === undefined) return undefined
  const descriptors = settings.describe({ redactSecrets: true })
  const entry = findSettingsEntry(descriptors, OWNER_CONSOLE_NAMESPACE_PATTERN)
  if (entry === undefined) return undefined
  return asRecord(entry.value)[OWNER_CONSOLE_PROCESS_LOGS_KEY] === true
}

export type T1ConversationSelection = Readonly<{
  preferenceKey: AssistantT1PreferenceKey
  candidateValue: string
}>

export function parseT1ConversationSelections(
  pairs: Readonly<Record<string, string>>,
):
  | Readonly<{ ok: true; selections: readonly T1ConversationSelection[] }>
  | Readonly<{ ok: false; message: string }> {
  const selections: T1ConversationSelection[] = []
  for (const [rawKey, rawValue] of Object.entries(pairs)) {
    const canonicalKey = Object.hasOwn(T1_TEXT_KEY_ALIASES, rawKey)
      ? T1_TEXT_KEY_ALIASES[rawKey]
      : undefined
    if (canonicalKey === undefined) {
      return { ok: false, message: `不支持的对话偏好字段：${rawKey}` }
    }
    const allowedValues = (assistantT1PreferenceValues as Readonly<Record<string, readonly string[]>>)[canonicalKey]
    const cleanVal = rawValue.trim()
    if (allowedValues === undefined || !allowedValues.includes(cleanVal)) {
      return {
        ok: false,
        message: `字段 ${canonicalKey} 不支持取值 “${cleanVal}”（可选：${allowedValues?.join(' / ') ?? ''}）`,
      }
    }
    selections.push({
      preferenceKey: canonicalKey,
      candidateValue: cleanVal,
    })
  }
  if (selections.length === 0) {
    return { ok: false, message: '未检测到可修改的对话偏好字段' }
  }
  return { ok: true, selections }
}

export type OwnerConsoleConversationValidation =
  | Readonly<{
      ok: true
      entry: SettingsDescriptorLike
      nextBool: boolean
      prevBool: boolean
    }>
  | Readonly<{
      ok: false
      conflict?: boolean
      message: string
    }>

export function validateOwnerConsoleConversationMutation(input: {
  readonly values: Readonly<Record<string, string>>
  readonly expectedRevisions?: Readonly<Record<string, number>>
  readonly settings?: SettingsFormsLike
}): OwnerConsoleConversationValidation {
  if (input.settings === undefined) {
    return { ok: false, message: 'Host settings 服务未挂载，无法修改桌面端过程日志开关' }
  }
  const descriptors = input.settings.describe({ redactSecrets: true })
  const entry = findSettingsEntry(descriptors, OWNER_CONSOLE_NAMESPACE_PATTERN)
  if (entry === undefined) {
    return { ok: false, message: 'dsh-ray-owner-console 当前未挂载或未启用，无法修改桌面端过程日志开关' }
  }
  if (!isAllowedConfigField(entry.ns, OWNER_CONSOLE_PROCESS_LOGS_KEY)) {
    return { ok: false, message: '拒绝修改受保护的 owner-console 字段' }
  }
  const expected = input.expectedRevisions?.[entry.ns]
  if (expected !== undefined && expected !== entry.revision) {
    return { ok: false, conflict: true, message: '桌面端过程日志配置已被其他操作更新，请确认最新值后重试' }
  }
  const rawVal = input.values[OWNER_CONSOLE_PROCESS_LOGS_KEY]
  if (rawVal === undefined) {
    return { ok: false, message: '缺少 showProcessLogs 参数值' }
  }
  try {
    const nextBool = parseBoolString(rawVal, OWNER_CONSOLE_PROCESS_LOGS_KEY)
    const prevBool = asRecord(entry.value)[OWNER_CONSOLE_PROCESS_LOGS_KEY] === true
    return { ok: true, entry, nextBool, prevBool }
  } catch (error) {
    return {
      ok: false,
      message: error instanceof Error ? error.message : String(error),
    }
  }
}

export async function applyOwnerConsoleConversationMutation(input: {
  readonly values: Readonly<Record<string, string>>
  readonly expectedRevisions?: Readonly<Record<string, number>>
  readonly settings?: SettingsFormsLike
}): Promise<ConfigMutationOutcome & { readonly changed?: boolean }> {
  const validated = validateOwnerConsoleConversationMutation(input)
  if (!validated.ok) return validated
  try {
    await input.settings!.mutate(
      validated.entry.ns,
      [{ op: 'set', path: [OWNER_CONSOLE_PROCESS_LOGS_KEY], value: validated.nextBool }],
      validated.entry.revision,
    )
    return {
      ok: true,
      changed: validated.prevBool !== validated.nextBool,
      message: validated.nextBool
        ? '桌面端思考与工具过程日志已开启（实时生效）'
        : '桌面端思考与工具过程日志已关闭（默认隐藏，实时生效）',
    }
  } catch (error) {
    const isConflict = typeof error === 'object' && error !== null
      && ((error as { code?: unknown }).code === 'SETTINGS_CONFLICT'
        || (error as { name?: unknown }).name === 'SettingsConflictError')
    return {
      ok: false,
      ...(isConflict ? { conflict: true } : {}),
      message: isConflict
        ? '桌面端过程日志配置已被其他操作更新，已为您刷新最新状态，请确认后重试'
        : (error instanceof Error ? error.message : String(error)),
    }
  }
}

export async function applyNonPreferenceConfigMutation(input: {
  readonly category: Exclude<ConfigCategoryId, 'conversation'>
  readonly conversationKind: ConversationKind
  readonly values: Readonly<Record<string, string>>
  readonly ephemeralSecret?: string
  readonly targetProviderId?: string
  readonly expectedRevisions?: Readonly<Record<string, number>>
  readonly settings?: SettingsFormsLike
  readonly credentials?: CredentialsLike
  readonly agentDefaultModel?: AgentDefaultModelLike
}): Promise<ConfigMutationOutcome> {
  if (input.category === 'providers' && input.conversationKind !== 'dm') {
    return { ok: false, message: '安全限制：模型 Provider 与 API Key 配置仅限在机器人私聊（DM）中使用' }
  }

  const descriptors = input.settings?.describe({ redactSecrets: true }) ?? []

  try {
    if (input.category === 'lark') {
      if (input.settings === undefined) {
        return { ok: false, message: 'Host settings 服务未挂载，无法保存飞书体验参数' }
      }
      const entry = findSettingsEntry(descriptors, LARK_NAMESPACE_PATTERN)
      if (entry === undefined) {
        return { ok: false, message: 'dsh-ray-lark-channel 当前未挂载或未启用，无法保存' }
      }
      const expected = input.expectedRevisions?.[entry.ns]
      if (expected !== undefined && expected !== entry.revision) {
        return { ok: false, conflict: true, message: '飞书配置已被其他操作更新，请确认最新值后重试' }
      }
      const ops: SettingsPathOpLike[] = []
      for (const [key, rawVal] of Object.entries(input.values)) {
        if (!isAllowedConfigField(entry.ns, key)) {
          return { ok: false, message: `拒绝修改受保护或不支持的字段：${key}` }
        }
        if (key === 'showProgress' || key === 'showBackgroundProgress' || key === 'statusReactions'
          || key === 'requireMentionInGroups' || key === 'groupTopicThreads') {
          ops.push({ op: 'set', path: [key], value: parseBoolString(rawVal, key) })
        } else if (key === 'progressDetails') {
          const val = rawVal.trim()
          if (val !== 'off' && val !== 'direct') {
            return { ok: false, message: 'progressDetails 仅支持 direct 或 off' }
          }
          ops.push({ op: 'set', path: [key], value: val })
        } else if (key === 'maxTextBytes') {
          ops.push({ op: 'set', path: [key], value: parseBoundedInt(rawVal, 1, 1_048_576, 'maxTextBytes') })
        } else if (key === 'staleAfterMs') {
          ops.push({ op: 'set', path: [key], value: parseBoundedInt(rawVal, 1_000, 86_400_000, 'staleAfterMs') })
        }
      }
      if (ops.length === 0) return { ok: false, message: '未检测到可修改的飞书参数' }
      await input.settings.mutate(entry.ns, ops, entry.revision)
      return { ok: true, message: '飞书体验参数已保存并实时生效（长连接未中断）' }
    }

    if (input.category === 'routing') {
      const updates: string[] = []
      const values = input.values

      // Default model update
      const routeValue = values['defaultRoute']?.trim()
      const explicitProvider = values['provider']?.trim()
      const explicitModel = values['model']?.trim()
      let nextProvider = explicitProvider
      let nextModel = explicitModel
      if (routeValue !== undefined && routeValue !== '') {
        const slash = routeValue.indexOf('/')
        if (slash <= 0 || slash === routeValue.length - 1) {
          return { ok: false, message: '默认模型格式无效，应为 provider/model' }
        }
        nextProvider = routeValue.slice(0, slash)
        nextModel = routeValue.slice(slash + 1)
      }
      const effortValue = values['defaultReasoningEffort'] ?? values['reasoningEffort']
      if (nextProvider !== undefined || nextModel !== undefined || effortValue !== undefined) {
        const defaultEntry = findSettingsEntry(descriptors, DEFAULT_MODEL_NAMESPACE_PATTERN)
        const current = input.agentDefaultModel?.currentSelection()
        const currentRec = asRecord(defaultEntry?.value)
        const resolvedProvider = nextProvider ?? current?.provider ?? (typeof currentRec['provider'] === 'string' ? currentRec['provider'] : '')
        const resolvedModel = nextModel ?? current?.model ?? (typeof currentRec['model'] === 'string' ? currentRec['model'] : '')
        if (!PROVIDER_ID_PATTERN.test(resolvedProvider) || resolvedModel.trim() === '' || /[\p{Cc}]/u.test(resolvedModel)) {
          return { ok: false, message: '默认模型的 provider 或 model 无效' }
        }
        const rawEffort = effortValue === undefined
          ? (current?.reasoningEffort === undefined ? '' : String(current.reasoningEffort))
          : effortValue.trim()
        const resolvedEffort = rawEffort === DEFAULT_EFFORT_SENTINEL || rawEffort === '' ? undefined : rawEffort
        if (resolvedEffort !== undefined && (resolvedEffort.length > 128 || /[\p{Cc}\s]/u.test(resolvedEffort))) {
          return { ok: false, message: 'reasoningEffort 格式无效' }
        }
        if (defaultEntry !== undefined && input.settings !== undefined) {
          const ops: SettingsPathOpLike[] = [
            { op: 'set', path: ['provider'], value: resolvedProvider },
            { op: 'set', path: ['model'], value: resolvedModel },
            resolvedEffort === undefined
              ? { op: 'unset', path: ['reasoningEffort'] }
              : { op: 'set', path: ['reasoningEffort'], value: resolvedEffort },
          ]
          await input.settings.mutate(defaultEntry.ns, ops, defaultEntry.revision)
          updates.push(`默认模型 ${resolvedProvider}/${resolvedModel}`)
        } else if (input.agentDefaultModel !== undefined) {
          await input.agentDefaultModel.saveSelection({
            provider: resolvedProvider,
            model: resolvedModel,
            ...(resolvedEffort === undefined ? {} : { reasoningEffort: resolvedEffort }),
          })
          updates.push(`默认模型 ${resolvedProvider}/${resolvedModel}`)
        } else {
          return { ok: false, message: 'agent-default-model 服务未挂载，无法保存默认模型' }
        }
      }

      // TraeX / Antigravity ACP volatile flags
      const acpOps: SettingsPathOpLike[] = []
      const acpFieldMap: readonly [string, string, 'bool' | 'cwdMode' | 'sessionMode'][] = [
        ['acpEnabled', 'enabled', 'bool'],
        ['enabled', 'enabled', 'bool'],
        ['acpAgyEnabled', 'agyEnabled', 'bool'],
        ['agyEnabled', 'agyEnabled', 'bool'],
        ['acpCwdMode', 'cwdMode', 'cwdMode'],
        ['cwdMode', 'cwdMode', 'cwdMode'],
        ['acpTraexMode', 'traexMode', 'sessionMode'],
        ['traexMode', 'traexMode', 'sessionMode'],
        ['acpAgyMode', 'agyMode', 'sessionMode'],
        ['agyMode', 'agyMode', 'sessionMode'],
        ['acpAgyDisableTelemetry', 'agyDisableTelemetry', 'bool'],
        ['agyDisableTelemetry', 'agyDisableTelemetry', 'bool'],
        ['acpLogDiagnostics', 'logDiagnostics', 'bool'],
        ['logDiagnostics', 'logDiagnostics', 'bool'],
      ]
      const seenAcp = new Set<string>()
      for (const [formKey, targetKey, kind] of acpFieldMap) {
        const rawVal = values[formKey]
        if (rawVal === undefined || seenAcp.has(targetKey)) continue
        seenAcp.add(targetKey)
        if (kind === 'bool') {
          acpOps.push({ op: 'set', path: [targetKey], value: parseBoolString(rawVal, formKey) })
        } else if (kind === 'cwdMode') {
          const val = rawVal.trim()
          if (val !== 'session' && val !== 'exact') return { ok: false, message: 'cwdMode 仅支持 session 或 exact' }
          acpOps.push({ op: 'set', path: [targetKey], value: val })
        } else {
          const val = rawVal.trim()
          if (val !== 'default' && val !== 'plan') return { ok: false, message: `${targetKey} 仅支持 default 或 plan` }
          acpOps.push({ op: 'set', path: [targetKey], value: val })
        }
      }
      if (acpOps.length > 0) {
        if (input.settings === undefined) return { ok: false, message: 'Host settings 服务未挂载' }
        const traexEntry = findSettingsEntry(descriptors, TRAEX_NAMESPACE_PATTERN)
        if (traexEntry === undefined) {
          return { ok: false, message: 'dsh-ray-traex-acp-provider 未挂载，无法保存 ACP 路由配置' }
        }
        await input.settings.mutate(traexEntry.ns, acpOps, traexEntry.revision)
        updates.push('本地 ACP 路由')
      }

      // Optional DeepSeek settings
      const dsOps: SettingsPathOpLike[] = []
      if (values['deepseekThinking'] !== undefined) {
        const val = values['deepseekThinking'].trim()
        if (val !== 'enabled' && val !== 'disabled') return { ok: false, message: 'thinking 仅支持 enabled 或 disabled' }
        dsOps.push({ op: 'set', path: ['thinking'], value: val })
      }
      if (values['deepseekReasoningEffort'] !== undefined) {
        const val = values['deepseekReasoningEffort'].trim()
        if (val === DEFAULT_EFFORT_SENTINEL || val === '') dsOps.push({ op: 'unset', path: ['reasoningEffort'] })
        else if (val === 'off' || val === 'low' || val === 'high' || val === 'max') {
          dsOps.push({ op: 'set', path: ['reasoningEffort'], value: val })
        } else {
          return { ok: false, message: 'DeepSeek reasoningEffort 仅支持 off/low/high/max' }
        }
      }
      if (dsOps.length > 0) {
        if (input.settings === undefined) return { ok: false, message: 'Host settings 服务未挂载' }
        const dsEntry = findSettingsEntry(descriptors, DEEPSEEK_NAMESPACE_PATTERN)
        if (dsEntry === undefined) return { ok: false, message: 'dsh-llm-deepseek 未挂载' }
        await input.settings.mutate(dsEntry.ns, dsOps, dsEntry.revision)
        updates.push('DeepSeek 默认参数')
      }

      if (updates.length === 0) return { ok: false, message: '未检测到可修改的模型路由参数' }
      return { ok: true, message: `已保存并实时生效：${updates.join('、')}` }
    }

    // Category: 'providers' (DM-only already enforced at entry)
    const values = input.values
    const targetProviderId = input.targetProviderId?.trim()
    const formProviderId = values['providerId']?.trim()
    if (targetProviderId !== undefined && targetProviderId !== '' && targetProviderId !== NEW_PROVIDER_SENTINEL
      && formProviderId !== undefined && formProviderId !== '' && formProviderId !== targetProviderId) {
      return {
        ok: false,
        message: `当前正在编辑 Provider「${targetProviderId}」，不能将 Provider ID 修改为「${formProviderId}」；如需新增请先切换至「＋ 新增自定义 Provider」`,
      }
    }
    const selectedTarget = targetProviderId !== undefined && targetProviderId !== ''
      ? targetProviderId
      : (formProviderId ?? '')
    const rawSecret = input.ephemeralSecret?.trim() ?? ''

    if (selectedTarget === 'deepseek-official') {
      const hasBaseUrlUpdate = values['baseURL'] !== undefined && values['baseURL'].trim() !== ''
      let dsEntry: SettingsDescriptorLike | undefined
      let validatedUrl: string | undefined
      if (hasBaseUrlUpdate) {
        dsEntry = findSettingsEntry(descriptors, DEEPSEEK_NAMESPACE_PATTERN)
        if (dsEntry === undefined || input.settings === undefined) {
          return { ok: false, message: 'dsh-llm-deepseek 未挂载，无法修改 baseURL' }
        }
        validatedUrl = validateHttpUrl(values['baseURL']!, 'DeepSeek Base URL')
      }
      let cleanSecret: string | undefined
      if (rawSecret !== '') {
        if (input.credentials === undefined) {
          return { ok: false, message: '凭证服务（credentials）未挂载，无法写入 DEEPSEEK_API_KEY' }
        }
        cleanSecret = validateApiKeyInput(rawSecret)
      }
      if (validatedUrl === undefined && cleanSecret === undefined) {
        return { ok: false, message: '未检测到改动（若只需保留现有密钥，请修改其他字段或填写新 API Key）' }
      }
      const updates: string[] = []
      if (validatedUrl !== undefined && dsEntry !== undefined && input.settings !== undefined) {
        await input.settings.mutate(dsEntry.ns, [{ op: 'set', path: ['baseURL'], value: validatedUrl }], dsEntry.revision)
        updates.push('Base URL')
      }
      if (cleanSecret !== undefined && input.credentials !== undefined) {
        await input.credentials.set('DEEPSEEK_API_KEY', cleanSecret)
        updates.push('DEEPSEEK_API_KEY（已加密写入 0600 凭据库）')
      }
      return { ok: true, activeProviderId: 'deepseek-official', message: `deepseek-official 已更新：${updates.join('、')}` }
    }

    // llm-pi-ai provider create/update
    const piAiEntry = findSettingsEntry(descriptors, PI_AI_NAMESPACE_PATTERN)
    const providerIdRaw = selectedTarget === NEW_PROVIDER_SENTINEL || selectedTarget === ''
      ? (values['providerId'] ?? '').trim()
      : selectedTarget
    if (!PROVIDER_ID_PATTERN.test(providerIdRaw) || RESERVED_PI_AI_PROVIDER_IDS.has(providerIdRaw)) {
      return { ok: false, message: `Provider ID 无效或不可用于自定义网关：${providerIdRaw || '(空)'}` }
    }

    const providersMap = asRecord(asRecord(piAiEntry?.value)['providers'])
    const existingProfile = asRecord(providersMap[providerIdRaw])
    const isCreate = !Object.hasOwn(providersMap, providerIdRaw)

    const baseURLInput = values['baseURL']?.trim()
    const resolvedBaseURL = baseURLInput !== undefined && baseURLInput !== ''
      ? validateHttpUrl(baseURLInput, 'Base URL')
      : typeof existingProfile['baseURL'] === 'string' && existingProfile['baseURL'].trim() !== ''
        ? existingProfile['baseURL'].trim()
        : undefined
    if (resolvedBaseURL === undefined) {
      return { ok: false, message: 'Base URL 为必填项，请填写 http:// 或 https:// 地址' }
    }

    const apiInput = values['api']?.trim()
    const resolvedApi = apiInput !== undefined && apiInput !== ''
      ? apiInput
      : typeof existingProfile['api'] === 'string'
        ? existingProfile['api']
        : 'openai-completions'
    if (!(PI_AI_SUPPORTED_APIS as readonly string[]).includes(resolvedApi)) {
      return { ok: false, message: `接口协议不受支持：${resolvedApi}` }
    }

    const modelsInput = values['models']
    let resolvedModels: unknown[]
    if (modelsInput !== undefined && modelsInput.trim() !== '') {
      const ids = [...new Set(modelsInput.split(/[,，\n\s]+/u).map(item => item.trim()).filter(Boolean))]
      if (ids.length === 0 || ids.length > 50 || ids.some(id => /[\p{Cc}]/u.test(id) || id.length > 256)) {
        return { ok: false, message: '模型 ID 列表无效，请使用逗号分隔合法模型 ID' }
      }
      const existingModels = Array.isArray(existingProfile['models']) ? existingProfile['models'] : []
      resolvedModels = ids.map(id => {
        const match = existingModels.find(entry => asRecord(entry)['id'] === id)
        return match !== undefined && typeof match === 'object' ? { ...asRecord(match), id } : { id }
      })
    } else if (!isCreate && Array.isArray(existingProfile['models']) && existingProfile['models'].length > 0) {
      resolvedModels = existingProfile['models']
    } else {
      return { ok: false, message: '请至少填写一个模型 ID（逗号分隔）' }
    }

    const displayNameInput = values['displayName']?.trim()
    const resolvedDisplayName = displayNameInput !== undefined && displayNameInput !== ''
      ? displayNameInput.slice(0, 120)
      : typeof existingProfile['displayName'] === 'string' && existingProfile['displayName'].trim() !== ''
        ? existingProfile['displayName'].trim()
        : providerIdRaw

    const apiKeyEnvInput = values['apiKeyEnv']?.trim()
    const resolvedApiKeyEnv = validateCredentialRefName(
      apiKeyEnvInput !== undefined && apiKeyEnvInput !== ''
        ? apiKeyEnvInput
        : typeof existingProfile['apiKeyEnv'] === 'string' && CREDENTIAL_REF_PATTERN.test(existingProfile['apiKeyEnv'])
          ? existingProfile['apiKeyEnv']
          : deriveCredentialRefName(providerIdRaw),
    )

    if (piAiEntry === undefined || input.settings === undefined) {
      return { ok: false, message: 'llm-pi-ai 或 Host settings 服务未挂载，无法保存 Provider' }
    }

    let cleanSecret: string | undefined
    if (rawSecret !== '') {
      if (input.credentials === undefined) {
        return {
          ok: false,
          message: `凭证服务（credentials）未挂载，无法写入 ${resolvedApiKeyEnv}；本次未保存 Provider ${providerIdRaw}`,
        }
      }
      cleanSecret = validateApiKeyInput(rawSecret)
    }

    const nextProfile: Record<string, unknown> = {
      ...existingProfile,
      displayName: resolvedDisplayName,
      api: resolvedApi,
      baseURL: resolvedBaseURL,
      apiKeyEnv: resolvedApiKeyEnv,
      models: resolvedModels,
    }

    await input.settings.mutate(
      piAiEntry.ns,
      [{ op: 'set', path: ['providers', providerIdRaw], value: nextProfile }],
      piAiEntry.revision,
    )

    let keyNote = '（密钥未修改）'
    if (cleanSecret !== undefined && input.credentials !== undefined) {
      await input.credentials.set(resolvedApiKeyEnv, cleanSecret)
      keyNote = `（API Key 已安全写入 ${resolvedApiKeyEnv}）`
    }

    return {
      ok: true,
      activeProviderId: providerIdRaw,
      message: `${isCreate ? '已新增' : '已更新'} Provider ${providerIdRaw}${keyNote}`,
    }
  } catch (error) {
    const isConflict = typeof error === 'object' && error !== null
      && ((error as { code?: unknown }).code === 'SETTINGS_CONFLICT'
        || (error as { name?: unknown }).name === 'SettingsConflictError')
    const rawMessage = error instanceof Error ? error.message : String(error)
    const safeMessage = redactConfigSecret(rawMessage, input.ephemeralSecret)
    return {
      ok: false,
      ...(isConflict ? { conflict: true } : {}),
      message: isConflict
        ? '配置已被其他操作更新，已为您刷新最新状态，请确认后重试'
        : safeMessage,
    }
  }
}

export function formatConfigPickerPlainSummary(
  intent: Readonly<ConfigPickerIntent>,
  notice?: string,
): string {
  const active = intent.categories.find(cat => cat.id === intent.activeCategory) ?? intent.categories[0]
  const lines = [
    `当前配置分类：${active?.label ?? intent.activeCategory}（${intent.conversationKind === 'dm' ? '私聊' : '群聊'}）`,
    ...(notice === undefined ? [] : [`提示：${notice}`]),
    '',
  ]
  if (active !== undefined) {
    lines.push(active.subtitle)
    if (!active.available && active.unavailableReason !== undefined) {
      lines.push(`状态：不可用（${active.unavailableReason}）`)
    }
    for (const field of active.fields) {
      if (field.kind === 'select') {
        lines.push(`- ${field.key}（${field.label}）：${field.currentValue}`)
      } else {
        const display = field.inputType === 'password'
          ? (field.statusBadge ?? '已脱敏')
          : (field.currentValue ?? '')
        lines.push(`- ${field.key}（${field.label}）：${display}`)
      }
    }
  }
  lines.push(
    '',
    '可用命令：',
    '- /config conversation | lark | routing' + (intent.conversationKind === 'dm' ? ' | providers' : ''),
    '- /config <分类> set <键>=<值>',
  )
  return lines.join('\n')
}
