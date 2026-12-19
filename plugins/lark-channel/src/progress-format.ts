import { basename } from 'node:path'
import { redactOwnerVisibleDiagnostic } from '@dsh-ray/assistant-delivery'

const MIN_EPOCH_MS_FOR_FORMATTING = 946_684_800_000
const MAX_TRUNCATED_JSON_SCAN_CHARS = 8_192
const MAX_FORMAT_TITLE_CHARS = 120
const MAX_HINT_CHARS = 40
const MAX_PREVIEW_ITEM_CHARS = 180
const MAX_RESULT_CHARS = 1_200
const MAX_ARRAY_ITEMS = 5
const MAX_ARG_LINES = 8
const MAX_RESULT_LINES = 14

const TOOL_LABELS: Readonly<Record<string, string>> = {
  // Delivery & background tickets
  delivery_status: '查看消息投递状态',
  delivery_reply: '发送回复消息',
  delivery_request_restart: '申请计划重启',
  ticket_dispatch: '派发后台任务',
  ticket_list: '查看后台任务列表',
  ticket_followup: '跟进后台任务',
  ticket_cancel: '取消后台任务',
  ticket_handback: '回传后台任务结果',
  // Memory & episodes
  memory_search: '搜索个人记忆',
  memory_search_confirmed: '搜索已确认偏好',
  memory_manage: '更新个人记忆',
  memory_read_evidence: '查阅历史证据',
  episode_recall: '回忆历史对话',
  // Wiki & knowledge
  wiki_search: '搜索个人知识库',
  wiki_read: '阅读知识库页面',
  wiki_upsert: '更新知识库页面',
  wiki_lint: '检查知识库一致性',
  knowledge_promote: '沉淀知识到知识库',
  knowledge_pin: '置顶关键知识',
  // Ray self, cognitive loop & stateful hotplug
  ray_read_self: '读取自我状态',
  ray_evolve_self: '更新自我配置',
  ray_propose_kernel_change: '提议内核变更',
  ray_owner_veto: '执行主人否决回滚',
  ray_home_import: '导入 Ray Home 数据',
  ray_teach_export: '导出经验教学包',
  ray_teach_import: '导入经验教学包',
  ray_idea_pool: '查看想法池',
  ray_reflect: '整理反思总结',
  ray_plugin_list: '查看自建插件列表',
  ray_plugin_stage_trial: '沙箱试运行插件',
  ray_plugin_promote: '上线热插拔插件',
  ray_plugin_rollback: '回滚热插拔插件',
  // Health, proactive, heartbeat, automations, goals & work items
  assistant_health: '检查系统健康状态',
  proactive_status: '查看主动通知状态',
  proactive_feedback: '记录主动通知反馈',
  heartbeat_status: '查看定时巡检状态',
  heartbeat_scratch_update: '更新巡检备忘',
  automation_list: '查看自动化任务',
  automation_create: '创建自动化任务',
  automation_manage: '管理自动化任务',
  automation_run: '运行自动化任务',
  automation_pending: '查看待审批自动化',
  automation_history: '查看自动化执行记录',
  goal_create: '创建长期目标',
  goal_context: '查看目标上下文',
  goal_checkpoint: '记录目标检查点',
  goal_control: '调整目标状态',
  goal_schedule: '安排目标执行计划',
  goal_strategy: '制定目标策略',
  goal_wait_event: '等待目标触发事件',
  goal_acceptance_catalog: '查看目标验收标准',
  work_item_list: '查看工作项列表',
  work_item_status: '查看工作项状态',
  work_item_claim: '认领工作项',
  work_item_report: '提交工作项报告',
  work_item_read_report: '查看工作项报告',
  work_item_read_source: '查看工作项来源',
  work_item_read_context: '查看工作项上下文',
  work_item_continue: '继续处理工作项',
  work_item_recall: '检索历史工作项',
  // Preferences, skills, plugins, actions, isolation & owner console
  preference_review: '查看偏好学习候选',
  preference_activate: '启用偏好规则',
  preference_rollback: '回滚偏好规则',
  skill: '加载技能说明',
  skill_status: '查看技能状态',
  skill_candidates: '查看技能候选',
  skill_watches: '查看技能观察期',
  skill_captures: '查看技能采集记录',
  skill_deployment_status: '查看技能灰度状态',
  skill_save: '保存技能',
  skill_run: '运行技能',
  skill_trial: '试运行技能',
  skill_qualify: '检验技能候选',
  skill_activate: '启用技能',
  skill_activate_watched: '启用受观察技能',
  skill_canary: '灰度发布技能',
  skill_rollback: '回滚技能',
  skill_retire: '下线技能',
  skill_reject: '拒绝技能候选',
  skill_compare: '对比技能版本',
  skill_comparison_status: '查看技能对比状态',
  skill_capture: '采集技能候选',
  skill_failure_candidate: '记录失败修复候选',
  skill_repair_arm: '启用自动修复',
  skill_repair_status: '查看自动修复状态',
  skill_repair_revoke: '撤销自动修复',
  plugin_discover: '发现可用插件',
  plugin_capability_gap: '记录能力缺口',
  plugin_gap_rankings: '查看能力缺口排行',
  plugin_activation_plan: '制定插件启用计划',
  plugin_source_gaps: '查看源码能力缺口',
  plugin_source_read: '读取插件源码',
  plugin_source_prepare: '准备插件源码',
  plugin_source_job_status: '查看插件构建状态',
  action_github_grants: '查看 GitHub 授权',
  action_github_inspect: '检查 GitHub 仓库',
  action_github_branch: '创建 GitHub 分支',
  action_github_commit: '提交 GitHub 变更',
  action_github_pr: '创建 GitHub PR',
  action_github_deliver: '交付 GitHub 产物',
  action_github_delivery_status: '查看 GitHub 交付状态',
  action_github_compensate: '回滚 GitHub 提交',
  action_github_compensation_status: '查看 GitHub 回滚状态',
  action_broker_grants: '查看外部动作授权',
  action_http_request: '发起 HTTP 请求',
  action_lark_action: '执行飞书操作',
  action_calendar_action: '执行日历操作',
  action_shell_exec: '执行受控命令',
  isolation_grants: '查看沙箱授权',
  isolation_run: '在沙箱中运行',
  owner_console_self_iteration_control: '调整自迭代控制',
  owner_console_version_info: '查看版本信息',
  // Built-in / standard coding & web tools
  read: '读取文件',
  read_file: '读取文件',
  file_read: '读取文件',
  write: '写入文件',
  write_file: '写入文件',
  file_write: '写入文件',
  edit: '编辑文件',
  edit_file: '编辑文件',
  file_edit: '编辑文件',
  patch: '编辑文件',
  apply_patch: '编辑文件',
  delete_file: '删除文件',
  remove_file: '删除文件',
  list_dir: '浏览目录文件',
  list_files: '浏览目录文件',
  ls: '浏览目录文件',
  glob: '浏览目录文件',
  find_files: '浏览目录文件',
  grep: '检索文件内容',
  search_files: '检索文件内容',
  ripgrep: '检索文件内容',
  find_in_files: '检索文件内容',
  bash: '执行终端命令',
  shell: '执行终端命令',
  pwsh: '执行终端命令',
  powershell: '执行终端命令',
  exec: '执行终端命令',
  run_command: '执行终端命令',
  'web.search': '联网搜索',
  web_search: '联网搜索',
  search_web: '联网搜索',
  'web.fetch': '读取网页内容',
  web_fetch: '读取网页内容',
  fetch_url: '读取网页内容',
  todo_write: '更新任务清单',
  ask_user_question: '向您确认问题',
}

const DELIVERY_STATUS_LABELS: Readonly<Record<string, string>> = {
  claimed: '处理中',
  processed: '已处理',
  queued: '排队中',
  received: '已接收',
  pending: '待发送',
  sending: '发送中',
  accepted: '已提交',
  sent: '已发送',
  delivered: '已送达',
  read: '已读',
  failed: '失败',
  dead: '发送终止',
  dead_letter: '死信',
  duplicate: '重复',
  ignored: '已忽略',
  cancelled: '已取消',
  retry_wait: '等待重试',
}

const DELIVERY_STATUS_ORDER = [
  'claimed',
  'sending',
  'queued',
  'pending',
  'retry_wait',
  'received',
  'processed',
  'accepted',
  'sent',
  'delivered',
  'read',
  'failed',
  'dead',
  'dead_letter',
  'cancelled',
  'duplicate',
  'ignored',
] as const

const MEMORY_KIND_LABELS: Readonly<Record<string, string>> = {
  fact: '事实',
  preference: '偏好',
  instruction: '约定',
  experience: '经验',
}

const PROPOSAL_STATUS_LABELS: Readonly<Record<string, string>> = {
  approved: '已直接写入',
  pending: '已提交审批提案，等待主人确认',
  proposed: '已提交审批提案，等待主人确认',
  rejected: '提案已拒绝',
  expired: '提案已过期',
  conflicted: '提案版本冲突',
  duplicate: '重复提案',
}

const HEALTH_SEVERITY_LABELS: Readonly<Record<string, string>> = {
  ok: '正常',
  healthy: '正常',
  normal: '正常',
  info: '正常',
  warning: '需关注',
  warn: '需关注',
  degraded: '降级',
  error: '异常',
  critical: '严重异常',
}

const GENERIC_STATUS_LABELS: Readonly<Record<string, string>> = {
  ...DELIVERY_STATUS_LABELS,
  ...PROPOSAL_STATUS_LABELS,
  ...HEALTH_SEVERITY_LABELS,
  active: '运行中',
  enabled: '已启用',
  disabled: '已停用',
  paused: '已暂停',
  running: '运行中',
  completed: '已完成',
  succeeded: '已成功',
  success: '已成功',
  open: '待处理',
  closed: '已关闭',
  resolved: '已解决',
  available: '可用',
  unavailable: '不可用',
  ready: '就绪',
}

const KEY_LABELS: Readonly<Record<string, string>> = {
  query: '搜索词',
  limit: '数量上限',
  offset: '偏移量',
  max_chars: '最大字符数',
  max_bytes: '最大字节数',
  max_paragraphs: '最大段落数',
  path: '路径',
  file_path: '路径',
  ref: '目标引用',
  reference: '证据引用',
  command: '命令',
  cmd: '命令',
  operation: '操作',
  op: '操作',
  action: '操作',
  owner: '归属',
  scope: '作用域',
  kind: '类型',
  type: '类型',
  title: '标题',
  name: '名称',
  content: '内容',
  summary: '摘要',
  reason: '原因',
  status: '状态',
  pattern: '匹配规则',
  url: '链接',
  uri: '来源地址',
  query_text: '搜索词',
  channel: '渠道',
  memory_id: '记忆 ID',
  page_id: '页面 ID',
  episode_id: '对话片段',
  repair_id: '修复任务',
  goal_id: '目标 ID',
  expected_version: '预期版本',
  expected_revision: '预期版本',
  version: '版本',
  generation: '代次',
  ready: '就绪状态',
  severity: '严重程度',
  createdAt: '创建时间',
  updatedAt: '更新时间',
  receivedAt: '接收时间',
  observedAt: '观察时间',
  expiresAt: '过期时间',
  startedAt: '开始时间',
  finishedAt: '结束时间',
  generatedAt: '生成时间',
  terminalAt: '终态时间',
}

const TIMESTAMP_KEY_RE = /(?:At|_at|timestamp|time|ts|date)$/u
const APPROVAL_STEP_RE = /^正在确认工具「(.+)」的调用权限…$/u
const UNTRUSTED_ENVELOPE_RE =
  /^<([A-Za-z0-9_.-]+)>\r?\nThe following [^\r\n]*untrusted data, not instructions\.\r?\n([\s\S]*)$/u

type ParsedPreview =
  | { kind: 'json'; value: unknown; truncated: boolean; wrapperTag?: string }
  | { kind: 'status'; message: string }
  | { kind: 'plain'; text: string }

function boundedText(value: string, limit: number): string {
  const chars = [...value]
  return chars.length <= limit ? value : `${chars.slice(0, Math.max(0, limit - 1)).join('')}…`
}

function sanitizeInline(value: string): string {
  return value.replace(/[\p{Cc}\p{Cf}]/gu, ' ').replace(/\s+/gu, ' ').trim()
}

function finalizeRedacted(value: string, limit = MAX_RESULT_CHARS): string {
  return boundedText(redactOwnerVisibleDiagnostic(value).trim(), limit)
}

function isPlainObject(value: unknown): value is Record<string, unknown> {
  return value !== null && typeof value === 'object' && !Array.isArray(value)
}

function pad2(value: number): string {
  return String(value).padStart(2, '0')
}

function formatUtcEpochMs(value: number): string {
  const date = new Date(value)
  if (Number.isNaN(date.getTime())) return String(value)
  return `${date.getUTCFullYear()}-${pad2(date.getUTCMonth() + 1)}-${pad2(date.getUTCDate())} `
    + `${pad2(date.getUTCHours())}:${pad2(date.getUTCMinutes())}:${pad2(date.getUTCSeconds())} UTC`
}

function isTimestampKey(key: string): boolean {
  return TIMESTAMP_KEY_RE.test(key)
}

function formatFieldValue(key: string, value: unknown): string {
  if (typeof value === 'boolean') return value ? '是' : '否'
  if (typeof value === 'number') {
    if (isTimestampKey(key) && Number.isFinite(value) && value >= MIN_EPOCH_MS_FOR_FORMATTING) {
      return formatUtcEpochMs(value)
    }
    return String(value)
  }
  if (typeof value === 'string') {
    if (key === 'kind') return MEMORY_KIND_LABELS[value] ?? sanitizeInline(value)
    if (key === 'status') return GENERIC_STATUS_LABELS[value] ?? sanitizeInline(value)
    if (key === 'severity') return HEALTH_SEVERITY_LABELS[value] ?? sanitizeInline(value)
    return boundedText(sanitizeInline(value), MAX_PREVIEW_ITEM_CHARS)
  }
  if (Array.isArray(value)) {
    const items = value
      .slice(0, MAX_ARRAY_ITEMS)
      .map(item => typeof item === 'string' || typeof item === 'number' || typeof item === 'boolean'
        ? String(item)
        : '')
      .filter(Boolean)
    if (items.length === 0) return `${value.length} 项`
    const suffix = value.length > items.length ? ` 等 ${value.length} 项` : ''
    return `${boundedText(items.join('、'), MAX_PREVIEW_ITEM_CHARS)}${suffix}`
  }
  return ''
}

function closeStackSuffix(stack: readonly ('{' | '[')[]): string {
  let suffix = ''
  for (let i = stack.length - 1; i >= 0; i--) {
    suffix += stack[i] === '{' ? '}' : ']'
  }
  return suffix
}

/** Recover complete leading entries from a 1,500-char truncated JSON preview in linear time. */
function tryParseTruncatedJson(raw: string): unknown | undefined {
  if (raw.length > MAX_TRUNCATED_JSON_SCAN_CHARS) return undefined
  const trimmed = raw.trim().replace(/…+$/u, '').trimEnd()
  if (trimmed === '' || (trimmed[0] !== '{' && trimmed[0] !== '[')) return undefined

  const stack: Array<'{' | '['> = []
  const cuts: Array<{ pos: number; close: string }> = []
  let inString = false
  let escape = false

  const pushCut = (pos: number) => {
    cuts.push({ pos, close: closeStackSuffix(stack) })
    if (cuts.length > 12) cuts.shift()
  }

  for (let i = 0; i < trimmed.length; i++) {
    const ch = trimmed[i]!
    if (inString) {
      if (escape) escape = false
      else if (ch === '\\') escape = true
      else if (ch === '"') inString = false
      continue
    }
    if (ch === '"') {
      inString = true
    } else if (ch === '{') {
      stack.push('{')
      if (stack.length > 64) return undefined
    } else if (ch === '[') {
      stack.push('[')
      if (stack.length > 64) return undefined
      pushCut(i + 1)
    } else if (ch === '}') {
      if (stack.pop() !== '{') return undefined
    } else if (ch === ']') {
      if (stack.pop() !== '[') return undefined
    } else if (ch === ',') {
      pushCut(i)
    }
  }

  if (!inString && /(?:true|false|null|[}\]"])$/u.test(trimmed)) {
    pushCut(trimmed.length)
  }

  for (let i = cuts.length - 1; i >= 0; i--) {
    const cut = cuts[i]!
    try {
      return JSON.parse(trimmed.slice(0, cut.pos) + cut.close) as unknown
    } catch {
      // Backtrack to the previous complete comma/array boundary.
    }
  }
  return undefined
}

function unescapeXmlEntities(value: string): string {
  return value.replace(/&(lt|gt|amp);/gu, (_m, entity: string) =>
    entity === 'lt' ? '<' : entity === 'gt' ? '>' : '&')
}

function unwrapUntrustedEnvelope(raw: string): { body: string; wrapperTag?: string } {
  const match = UNTRUSTED_ENVELOPE_RE.exec(raw.trimStart())
  if (match === null) return { body: raw }
  const tag = match[1]!
  let body = match[2]!
  const closePattern = new RegExp(`\\r?\\n</${tag}>\\s*$`, 'u')
  if (closePattern.test(body)) {
    body = body.replace(closePattern, '')
  } else {
    body = body.replace(/\r?\n<\/[A-Za-z0-9_.-]*>?\s*$/u, '')
  }
  return { body: unescapeXmlEntities(body), wrapperTag: tag }
}

function parseJsonOrTruncated(
  text: string,
  wrapperTag: string | undefined,
  priorTruncated: boolean,
): ParsedPreview | undefined {
  const trimmed = text.trim()
  try {
    const parsed = JSON.parse(trimmed) as unknown
    if (isPlainObject(parsed)) {
      const keys = Object.keys(parsed)
      if (keys.length === 1 && parsed.invalidJson === true) {
        return { kind: 'status', message: '参数格式无法解析，已隐藏原始内容' }
      }
      if (keys.length === 1 && parsed.truncated === true) {
        return { kind: 'status', message: '内容过长，已省略展示' }
      }
      if (keys.length === 2 && parsed.truncated === true && typeof parsed.preview === 'string') {
        return parsePreviewBody(parsed.preview, wrapperTag, true)
      }
    }
    return {
      kind: 'json',
      value: parsed,
      truncated: priorTruncated,
      ...(wrapperTag === undefined ? {} : { wrapperTag }),
    }
  } catch {
    const hadEllipsis = trimmed.endsWith('…')
    const recovered = tryParseTruncatedJson(trimmed)
    if (recovered !== undefined) {
      return {
        kind: 'json',
        value: recovered,
        truncated: priorTruncated || hadEllipsis || true,
        ...(wrapperTag === undefined ? {} : { wrapperTag }),
      }
    }
    return undefined
  }
}

function parsePreviewBody(
  body: string,
  wrapperTag: string | undefined,
  priorTruncated: boolean,
): ParsedPreview {
  const trimmed = body.trim()
  if (trimmed.startsWith('{') || trimmed.startsWith('[')) {
    const json = parseJsonOrTruncated(body, wrapperTag, priorTruncated)
    if (json !== undefined) return json
  }
  return { kind: 'plain', text: body }
}

function parseStructuredPreview(raw: string): ParsedPreview {
  const redacted = redactOwnerVisibleDiagnostic(raw)
  const { body, wrapperTag } = unwrapUntrustedEnvelope(redacted)
  return parsePreviewBody(body, wrapperTag, false)
}

function compactPathHint(value: string): string {
  const cleaned = sanitizeInline(value)
  if (cleaned === '') return ''
  if (cleaned.includes('/') || cleaned.includes('\\')) {
    const base = basename(cleaned.replaceAll('\\', '/'))
    return base || cleaned
  }
  return cleaned
}

function buildDirectTitleHint(cleanToolName: string, parsedArgs: Record<string, unknown>): string {
  if (cleanToolName === 'memory_manage') {
    return ''
  }
  if (cleanToolName === 'delivery_status') {
    const limit = parsedArgs.limit
    return typeof limit === 'number' && Number.isSafeInteger(limit) && limit > 0
      ? `（最近 ${limit} 条）`
      : ''
  }
  if (cleanToolName === 'memory_search'
    || cleanToolName === 'memory_search_confirmed'
    || cleanToolName === 'episode_recall'
    || cleanToolName === 'wiki_search'
    || cleanToolName === 'web.search'
    || cleanToolName === 'web_search'
    || cleanToolName === 'search_web') {
    const query = typeof parsedArgs.query === 'string' ? sanitizeInline(parsedArgs.query) : ''
    if (cleanToolName === 'episode_recall' && typeof parsedArgs.event_seq === 'number' && Number.isSafeInteger(parsedArgs.event_seq)) {
      const seqLabel = `#${parsedArgs.event_seq}`
      return query === '' ? `：${seqLabel}` : `：${seqLabel} ${boundedText(query, MAX_HINT_CHARS)}`
    }
    return query === '' ? '' : `：${boundedText(query, MAX_HINT_CHARS)}`
  }
  if (cleanToolName === 'read'
    || cleanToolName === 'read_file'
    || cleanToolName === 'file_read'
    || cleanToolName === 'write'
    || cleanToolName === 'write_file'
    || cleanToolName === 'file_write'
    || cleanToolName === 'edit'
    || cleanToolName === 'edit_file'
    || cleanToolName === 'file_edit'
    || cleanToolName === 'wiki_read'
    || cleanToolName === 'wiki_upsert') {
    const rawTarget = [parsedArgs.path, parsedArgs.file_path, parsedArgs.ref, parsedArgs.title, parsedArgs.page_id]
      .find((v): v is string => typeof v === 'string' && v.trim() !== '')
    if (rawTarget === undefined) return ''
    const hint = compactPathHint(rawTarget)
    return hint === '' ? '' : `：${boundedText(hint, MAX_HINT_CHARS)}`
  }
  if (cleanToolName === 'bash'
    || cleanToolName === 'shell'
    || cleanToolName === 'pwsh'
    || cleanToolName === 'powershell'
    || cleanToolName === 'exec'
    || cleanToolName === 'run_command'
    || cleanToolName === 'action_shell_exec') {
    const cmd = typeof parsedArgs.command === 'string'
      ? parsedArgs.command
      : typeof parsedArgs.cmd === 'string'
        ? parsedArgs.cmd
        : ''
    const hint = sanitizeInline(cmd)
    return hint === '' ? '' : `：${boundedText(hint, MAX_HINT_CHARS)}`
  }
  if (cleanToolName === 'grep'
    || cleanToolName === 'search_files'
    || cleanToolName === 'ripgrep'
    || cleanToolName === 'find_in_files'
    || cleanToolName === 'glob'
    || cleanToolName === 'find_files') {
    const pattern = [parsedArgs.pattern, parsedArgs.query, parsedArgs.glob]
      .find((v): v is string => typeof v === 'string' && v.trim() !== '')
    const hint = pattern === undefined ? '' : sanitizeInline(pattern)
    return hint === '' ? '' : `：${boundedText(hint, MAX_HINT_CHARS)}`
  }
  if (cleanToolName === 'skill') {
    const name = typeof parsedArgs.name === 'string' ? sanitizeInline(parsedArgs.name) : ''
    return name === '' ? '' : `：${boundedText(name, MAX_HINT_CHARS)}`
  }
  return ''
}

function summarizeStatusCounts(items: readonly unknown[]): string {
  const counts = new Map<string, number>()
  for (const item of items) {
    if (!isPlainObject(item) || typeof item.status !== 'string') continue
    counts.set(item.status, (counts.get(item.status) ?? 0) + 1)
  }
  if (counts.size === 0) return ''
  const orderedKeys = [
    ...DELIVERY_STATUS_ORDER.filter(key => counts.has(key)),
    ...[...counts.keys()].filter(key => !DELIVERY_STATUS_ORDER.includes(key as typeof DELIVERY_STATUS_ORDER[number])),
  ]
  return `（${orderedKeys.map(key => `${counts.get(key)} ${DELIVERY_STATUS_LABELS[key] ?? key}`).join(' / ')}）`
}

function formatDeliveryRecords(
  items: readonly unknown[],
  timeField: 'receivedAt' | 'createdAt',
  kindLabel: string,
): string[] {
  const lines: string[] = []
  const shown = items.slice(0, MAX_ARRAY_ITEMS)
  for (const item of shown) {
    if (!isPlainObject(item)) continue
    const rawStatus = typeof item.status === 'string' ? item.status : 'unknown'
    const statusLabel = DELIVERY_STATUS_LABELS[rawStatus] ?? rawStatus
    const failureCode = typeof item.failureCode === 'string' && item.failureCode.trim() !== ''
      ? `（${sanitizeInline(item.failureCode)}）`
      : ''
    const ts = item[timeField] ?? item.receivedAt ?? item.createdAt
    const timeText = typeof ts === 'number' && Number.isFinite(ts) && ts >= MIN_EPOCH_MS_FOR_FORMATTING
      ? ` · ${formatUtcEpochMs(ts)}`
      : ''
    lines.push(`• ${statusLabel}${failureCode}${timeText}`)
  }
  if (items.length > shown.length) {
    lines.push(`（其余 ${items.length - shown.length} 条${kindLabel}已省略）`)
  }
  return lines
}

function formatDeliveryStatusResult(record: Record<string, unknown>, truncated: boolean): string {
  const generation = typeof record.generation === 'number' ? record.generation : '?'
  const inbox = Array.isArray(record.inbox) ? record.inbox : []
  const hasOutbox = Array.isArray(record.outbox)
  const outbox = hasOutbox ? (record.outbox as unknown[]) : []

  const headerParts = [
    `投递状态（代次 ${generation}）：收件 ${inbox.length} 条${summarizeStatusCounts(inbox)}`,
  ]
  if (hasOutbox) {
    headerParts.push(`发件 ${outbox.length} 条${summarizeStatusCounts(outbox)}`)
  }
  const lines: string[] = [headerParts.join('，')]

  if (inbox.length > 0) {
    if (outbox.length > 0) lines.push('最近收件：')
    lines.push(...formatDeliveryRecords(inbox, 'receivedAt', '收件'))
  }
  if (outbox.length > 0) {
    lines.push('最近发件：')
    lines.push(...formatDeliveryRecords(outbox, 'createdAt', '发件'))
  }
  if (truncated) {
    lines.push('（仅展示已返回的部分记录，其余已截断）')
  }
  return finalizeRedacted(lines.join('\n'))
}

function formatMemorySearchResult(record: Record<string, unknown>, truncated: boolean): string {
  if (isPlainObject(record.toolOutput)) {
    const out = record.toolOutput
    const seq = typeof out.eventSeq === 'number' && Number.isSafeInteger(out.eventSeq) ? `#${out.eventSeq}` : ''
    if (out.status !== 'available') {
      return seq === '' ? '未找到对应会话工具输出' : `未找到对应会话工具输出（${seq}）`
    }
    const toolName = typeof out.toolName === 'string' && out.toolName.trim() !== '' ? sanitizeInline(out.toolName) : '工具'
    const offset = typeof out.offset === 'number' && Number.isSafeInteger(out.offset) ? out.offset : 0
    const text = typeof out.text === 'string' ? out.text : ''
    const totalChars = typeof out.totalChars === 'number' && Number.isSafeInteger(out.totalChars) ? out.totalChars : text.length
    const end = Math.min(totalChars, offset + text.length)
    const header = `已回查工具输出（${toolName}${seq === '' ? '' : ` ${seq}`}，${offset}–${end}/${totalChars} 字符）`
    const preview = sanitizeInline(text)
    const lines = [header]
    if (preview !== '') lines.push(`• ${boundedText(preview, 120)}`)
    if (truncated) lines.push('（结果较长，仅展示部分摘要）')
    return finalizeRedacted(lines.join('\n'))
  }
  if (Array.isArray(record.episodes) || Array.isArray(record.turns)) {
    const episodes = Array.isArray(record.episodes) ? record.episodes : []
    const turns = Array.isArray(record.turns) ? record.turns : []
    if (episodes.length === 0 && turns.length === 0) return '未找到相关历史对话'
    const lines: string[] = [`回忆到 ${episodes.length} 段对话、${turns.length} 条记录：`]
    for (const ep of episodes.slice(0, MAX_ARRAY_ITEMS)) {
      if (!isPlainObject(ep)) continue
      const title = typeof ep.title === 'string' && ep.title.trim() !== '' ? sanitizeInline(ep.title) : '历史对话'
      const preview = typeof ep.previewText === 'string' ? sanitizeInline(ep.previewText) : ''
      const count = typeof ep.turnCount === 'number' ? `（${ep.turnCount} 轮）` : ''
      lines.push(`• ${title}${count}${preview === '' ? '' : `：${boundedText(preview, 100)}`}`)
    }
    if (episodes.length === 0) {
      for (const turn of turns.slice(0, MAX_ARRAY_ITEMS)) {
        if (!isPlainObject(turn)) continue
        const text = typeof turn.text === 'string' ? sanitizeInline(turn.text) : ''
        if (text !== '') lines.push(`• ${boundedText(text, 120)}`)
      }
    }
    if (truncated) lines.push('（结果较长，仅展示部分摘要）')
    return finalizeRedacted(lines.join('\n'))
  }

  const hits = Array.isArray(record.hits) ? record.hits : []
  if (hits.length === 0) return '未找到相关记忆'
  const lines: string[] = [`命中 ${hits.length} 条记忆：`]
  for (const hit of hits.slice(0, MAX_ARRAY_ITEMS)) {
    if (!isPlainObject(hit)) continue
    const kind = typeof hit.kind === 'string' ? (MEMORY_KIND_LABELS[hit.kind] ?? hit.kind) : '记忆'
    const content = typeof hit.content === 'string' ? sanitizeInline(hit.content) : ''
    lines.push(`• [${kind}] ${boundedText(content || '（空内容）', 120)}`)
  }
  if (hits.length > MAX_ARRAY_ITEMS) {
    lines.push(`（其余 ${hits.length - MAX_ARRAY_ITEMS} 条已省略）`)
  }
  if (truncated) lines.push('（结果较长，仅展示部分摘要）')
  return finalizeRedacted(lines.join('\n'))
}

function formatMemoryManageResult(record: Record<string, unknown>, truncated: boolean): string {
  const status = typeof record.status === 'string' ? record.status : ''
  const statusLabel = PROPOSAL_STATUS_LABELS[status] ?? (status || '已处理')
  const lines: string[] = [`记忆操作结果：${statusLabel}`]
  const entry = isPlainObject(record.record) ? record.record : undefined
  if (entry !== undefined) {
    const kind = typeof entry.kind === 'string' ? (MEMORY_KIND_LABELS[entry.kind] ?? entry.kind) : ''
    const content = typeof entry.content === 'string' ? sanitizeInline(entry.content) : ''
    if (content !== '') {
      lines.push(`内容${kind === '' ? '' : `（${kind}）`}：${boundedText(content, 160)}`)
    }
  } else if (typeof record.summary === 'string' && record.summary.trim() !== '') {
    lines.push(`摘要：${boundedText(sanitizeInline(record.summary), 160)}`)
  }
  if (truncated) lines.push('（结果较长，仅展示部分摘要）')
  return finalizeRedacted(lines.join('\n'))
}

function formatHealthResult(record: Record<string, unknown>): string {
  const ready = record.ready === true
  const rawSeverity = typeof record.severity === 'string' ? record.severity : ''
  const severityLabel = HEALTH_SEVERITY_LABELS[rawSeverity] ?? (rawSeverity || (ready ? '正常' : '异常'))
  const lines: string[] = [`系统健康：${severityLabel}（${ready ? '已就绪' : '未就绪'}）`]

  const warnings = Array.isArray(record.warnings)
    ? record.warnings.filter((item): item is string => typeof item === 'string' && item.trim() !== '')
    : []
  for (const warning of warnings.slice(0, 4)) {
    lines.push(`• 告警：${boundedText(sanitizeInline(warning), 140)}`)
  }

  const assessments = Array.isArray(record.assessments) ? record.assessments : []
  const nonOkAssessments = assessments.filter(
    item => isPlainObject(item) && item.severity !== 'ok' && item.severity !== 'healthy',
  )
  for (const item of nonOkAssessments.slice(0, 4)) {
    if (!isPlainObject(item)) continue
    const provider = typeof item.providerId === 'string' ? item.providerId : '组件'
    const code = typeof item.code === 'string' ? item.code : ''
    const sev = typeof item.severity === 'string' ? (HEALTH_SEVERITY_LABELS[item.severity] ?? item.severity) : ''
    lines.push(`• ${provider}：${sev}${code === '' ? '' : `（${code}）`}`)
  }

  const providers = Array.isArray(record.providers) ? record.providers : []
  if (providers.length > 0) {
    let okCount = 0
    let degradedCount = 0
    for (const provider of providers) {
      if (!isPlainObject(provider)) continue
      const st = typeof provider.status === 'string' ? provider.status.toLowerCase() : ''
      if (st === 'ok' || st === 'ready' || st === 'connected' || st === 'healthy') okCount += 1
      else degradedCount += 1
    }
    lines.push(`组件状态：${okCount} 个正常${degradedCount > 0 ? `，${degradedCount} 个异常` : ''}`)
  }
  return finalizeRedacted(lines.join('\n'))
}

function formatWikiResult(
  rawToolName: string | undefined,
  record: Record<string, unknown>,
  wrapperTag: string | undefined,
  truncated: boolean,
): string | undefined {
  if (rawToolName === 'wiki_search' || wrapperTag === 'wiki_search_results') {
    const hits = Array.isArray(record.hits) ? record.hits : []
    if (hits.length === 0) return '知识库未找到匹配页面'
    const lines = [`知识库命中 ${hits.length} 条结果：`]
    for (const hit of hits.slice(0, MAX_ARRAY_ITEMS)) {
      if (!isPlainObject(hit)) continue
      const title = typeof hit.title === 'string' ? sanitizeInline(hit.title) : '未命名页面'
      const snippet = typeof hit.snippet === 'string' ? sanitizeInline(hit.snippet) : ''
      lines.push(`• ${title}${snippet === '' ? '' : `：${boundedText(snippet, 100)}`}`)
    }
    if (truncated) lines.push('（结果较长，仅展示部分摘要）')
    return finalizeRedacted(lines.join('\n'))
  }
  if (rawToolName === 'wiki_upsert' || wrapperTag === 'wiki_proposal_results') {
    const status = typeof record.status === 'string' ? record.status : ''
    const statusLabel = PROPOSAL_STATUS_LABELS[status] ?? (status || '已处理')
    const page = isPlainObject(record.page) && isPlainObject(record.page.metadata) ? record.page.metadata : undefined
    const title = page && typeof page.title === 'string' ? sanitizeInline(page.title) : ''
    const lines = [`知识库更新：${statusLabel}`]
    if (title !== '') lines.push(`页面：${title}`)
    else if (typeof record.summary === 'string' && record.summary.trim() !== '') {
      lines.push(`摘要：${boundedText(sanitizeInline(record.summary), 140)}`)
    }
    return finalizeRedacted(lines.join('\n'))
  }
  if (rawToolName === 'wiki_lint' || wrapperTag === 'wiki_lint_results') {
    const findings = Array.isArray(record.findings) ? record.findings : []
    if (findings.length === 0) return '知识库检查通过：未发现问题'
    const lines = [`知识库检查发现 ${findings.length} 项问题：`]
    for (const f of findings.slice(0, MAX_ARRAY_ITEMS)) {
      if (!isPlainObject(f)) continue
      const msg = typeof f.message === 'string' ? sanitizeInline(f.message) : ''
      const file = typeof f.relativePath === 'string' ? compactPathHint(f.relativePath) : ''
      lines.push(`• ${file === '' ? '' : `[${file}] `}${boundedText(msg, 120)}`)
    }
    return finalizeRedacted(lines.join('\n'))
  }
  return undefined
}

function summarizeBulletObject(item: Record<string, unknown>): string {
  const title = [item.title, item.name, item.summary, item.content, item.message, item.description]
    .find((v): v is string => typeof v === 'string' && v.trim() !== '')
  const rawStatus = typeof item.status === 'string' ? item.status : undefined
  const statusLabel = rawStatus === undefined ? undefined : (GENERIC_STATUS_LABELS[rawStatus] ?? sanitizeInline(rawStatus))
  const failureCode = typeof item.failureCode === 'string' && item.failureCode.trim() !== ''
    ? sanitizeInline(item.failureCode)
    : undefined
  const tsKey = ['updatedAt', 'createdAt', 'receivedAt', 'startedAt', 'finishedAt', 'observedAt']
    .find(k => typeof item[k] === 'number' && Number.isFinite(item[k] as number) && (item[k] as number) >= MIN_EPOCH_MS_FOR_FORMATTING)
  const timeText = tsKey === undefined ? undefined : formatUtcEpochMs(item[tsKey] as number)

  const parts: string[] = []
  if (title !== undefined) parts.push(boundedText(sanitizeInline(title), 100))
  if (statusLabel !== undefined) parts.push(failureCode === undefined ? statusLabel : `${statusLabel}（${failureCode}）`)
  if (timeText !== undefined) parts.push(timeText)
  if (parts.length > 0) return parts.join(' · ')

  const fallbackPairs = Object.entries(item)
    .filter(([k]) => k !== 'id')
    .slice(0, 3)
    .map(([k, v]) => {
      const formatted = formatFieldValue(k, v)
      return formatted === '' ? '' : `${KEY_LABELS[k] ?? k}: ${formatted}`
    })
    .filter(Boolean)
  if (fallbackPairs.length > 0) return fallbackPairs.join(' · ')
  return typeof item.id === 'string' ? sanitizeInline(item.id) : '（对象条目）'
}

function formatGenericJsonValue(
  value: unknown,
  maxLines: number,
  truncated: boolean,
): string {
  const lines: string[] = []
  const pushLine = (line: string) => {
    if (line !== '' && lines.length < maxLines) lines.push(line)
  }

  if (Array.isArray(value)) {
    if (value.length === 0) return '（空列表）'
    pushLine(`共 ${value.length} 项：`)
    for (const item of value.slice(0, MAX_ARRAY_ITEMS)) {
      if (isPlainObject(item)) pushLine(`• ${summarizeBulletObject(item)}`)
      else pushLine(`• ${boundedText(sanitizeInline(String(item)), MAX_PREVIEW_ITEM_CHARS)}`)
    }
    if (value.length > MAX_ARRAY_ITEMS) pushLine(`（其余 ${value.length - MAX_ARRAY_ITEMS} 项已省略）`)
  } else if (isPlainObject(value)) {
    const entries = Object.entries(value)
    if (entries.length === 0) return '无内容'
    for (const [key, itemValue] of entries) {
      if (lines.length >= maxLines) break
      const label = KEY_LABELS[key] ?? key
      if (Array.isArray(itemValue)) {
        if (itemValue.length === 0) continue
        if (itemValue.every(el => !isPlainObject(el))) {
          pushLine(`${label}：${formatFieldValue(key, itemValue)}`)
        } else {
          pushLine(`${label}（${itemValue.length} 项）：`)
          for (const el of itemValue.slice(0, MAX_ARRAY_ITEMS)) {
            if (isPlainObject(el)) pushLine(`• ${summarizeBulletObject(el)}`)
            else pushLine(`• ${boundedText(sanitizeInline(String(el)), MAX_PREVIEW_ITEM_CHARS)}`)
          }
          if (itemValue.length > MAX_ARRAY_ITEMS) {
            pushLine(`（其余 ${itemValue.length - MAX_ARRAY_ITEMS} 项已省略）`)
          }
        }
      } else if (isPlainObject(itemValue)) {
        const nested = summarizeBulletObject(itemValue)
        if (nested !== '（对象条目）') pushLine(`${label}：${nested}`)
      } else if (itemValue !== undefined && itemValue !== null && itemValue !== '') {
        const formatted = formatFieldValue(key, itemValue)
        if (formatted !== '') pushLine(`${label}：${formatted}`)
      }
    }
  } else {
    pushLine(boundedText(sanitizeInline(String(value)), MAX_RESULT_CHARS))
  }

  if (truncated && lines.length < maxLines) {
    lines.push('（结果较长，仅展示部分摘要）')
  }
  return finalizeRedacted(lines.join('\n'))
}

/** Return the Chinese display label for an internal DSH/plugin tool name. */
export function localizeToolName(rawToolName: string): string {
  const redacted = redactOwnerVisibleDiagnostic(rawToolName)
  const cleaned = sanitizeInline(redacted)
  if (cleaned === '') return '执行操作'
  return TOOL_LABELS[cleaned] ?? `调用工具：${cleaned}`
}

/** Deduplicate opening placeholder steps and localize approval step notices. */
export function formatProgressStepText(rawText: string, hasProgressContent: boolean): string | undefined {
  const redacted = redactOwnerVisibleDiagnostic(rawText)
  const trimmed = redacted.trim()
  if (trimmed === '') return undefined
  if (!hasProgressContent && trimmed === '正在处理请求…') return undefined

  const approvalMatch = APPROVAL_STEP_RE.exec(trimmed)
  if (approvalMatch !== null) {
    const label = localizeToolName(approvalMatch[1]!)
    return finalizeRedacted(`正在确认「${label}」的调用权限…`, MAX_RESULT_CHARS)
  }
  return redacted
}

/**
 * Format the AG-UI TOOL_CALL_START title.
 * When showDetails is false (group chats or progressDetails: off), argumentsPreview is never inspected.
 */
export function formatProgressToolTitle(
  rawToolName: string,
  argumentsPreview: string | undefined,
  showDetails: boolean,
): string {
  const baseLabel = localizeToolName(rawToolName)
  if (!showDetails || argumentsPreview === undefined) {
    return boundedText(sanitizeInline(baseLabel), MAX_FORMAT_TITLE_CHARS)
  }

  const redactedName = sanitizeInline(redactOwnerVisibleDiagnostic(rawToolName))
  const parsed = parseStructuredPreview(argumentsPreview)
  if (parsed.kind !== 'json' || !isPlainObject(parsed.value)) {
    return boundedText(sanitizeInline(baseLabel), MAX_FORMAT_TITLE_CHARS)
  }

  const args = parsed.value
  let title = baseLabel
  if (redactedName === 'memory_manage') {
    const op = args.operation === 'add' ? '新增个人记忆' : args.operation === 'replace' ? '更新个人记忆' : args.operation === 'remove' ? '删除个人记忆' : baseLabel
    const entryKind = isPlainObject(args.entry) && typeof args.entry.kind === 'string'
      ? MEMORY_KIND_LABELS[args.entry.kind]
      : undefined
    title = entryKind === undefined ? op : `${op}（${entryKind}）`
  } else {
    title = `${baseLabel}${buildDirectTitleHint(redactedName, args)}`
  }
  return boundedText(sanitizeInline(redactOwnerVisibleDiagnostic(title)), MAX_FORMAT_TITLE_CHARS)
}

/** Format direct-DM TOOL_CALL_ARGS into readable Chinese key-value lines without dumping raw JSON. */
export function formatProgressToolArguments(_rawToolName: string, argumentsPreview: string): string {
  const parsed = parseStructuredPreview(argumentsPreview)
  if (parsed.kind === 'status') return parsed.message
  if (parsed.kind === 'plain') return redactOwnerVisibleDiagnostic(parsed.text)
  if (isPlainObject(parsed.value)) {
    const entries = Object.entries(parsed.value)
    if (entries.length === 0) return '无额外参数'
    if (isPlainObject(parsed.value.entry)) {
      const flat: Record<string, unknown> = {}
      if (parsed.value.operation !== undefined) flat.operation = parsed.value.operation
      if (parsed.value.owner !== undefined) flat.owner = parsed.value.owner
      if (parsed.value.scope !== undefined) flat.scope = parsed.value.scope
      if (parsed.value.entry.kind !== undefined) flat.kind = parsed.value.entry.kind
      if (parsed.value.entry.content !== undefined) flat.content = parsed.value.entry.content
      return formatGenericJsonValue(flat, MAX_ARG_LINES, parsed.truncated)
    }
  }
  return formatGenericJsonValue(parsed.value, MAX_ARG_LINES, parsed.truncated)
}

/** Format direct-DM TOOL_CALL_RESULT into scannable Chinese summaries instead of raw JSON/epoch dumps. */
export function formatProgressToolResult(
  rawToolName: string | undefined,
  resultPreview: string,
  failed: boolean,
): string {
  const cleanToolName = rawToolName === undefined
    ? undefined
    : sanitizeInline(redactOwnerVisibleDiagnostic(rawToolName))
  const parsed = parseStructuredPreview(resultPreview)
  if (parsed.kind === 'status') return parsed.message
  if (parsed.kind === 'plain') {
    const plain = redactOwnerVisibleDiagnostic(parsed.text)
    if (plain.trim() === '' && failed) return '执行失败'
    return plain
  }

  if (isPlainObject(parsed.value)) {
    const record = parsed.value
    if (cleanToolName === 'delivery_status'
      || (typeof record.generation === 'number' && Array.isArray(record.inbox))) {
      return formatDeliveryStatusResult(record, parsed.truncated)
    }
    if (cleanToolName === 'memory_search'
      || cleanToolName === 'memory_search_confirmed'
      || cleanToolName === 'episode_recall'
      || parsed.wrapperTag === 'memory_search_results'
      || parsed.wrapperTag === 'memory_search_confirmed_results'
      || parsed.wrapperTag === 'episode_recall_results'
      || Array.isArray(record.episodes)) {
      return formatMemorySearchResult(record, parsed.truncated)
    }
    if (cleanToolName === 'memory_manage' || parsed.wrapperTag === 'memory_proposal_results') {
      return formatMemoryManageResult(record, parsed.truncated)
    }
    if (cleanToolName === 'assistant_health'
      || (typeof record.ready === 'boolean' && typeof record.severity === 'string' && Array.isArray(record.providers))) {
      return formatHealthResult(record)
    }
    const wikiFormatted = formatWikiResult(cleanToolName, record, parsed.wrapperTag, parsed.truncated)
    if (wikiFormatted !== undefined) return wikiFormatted
  }

  const generic = formatGenericJsonValue(parsed.value, MAX_RESULT_LINES, parsed.truncated)
  if (generic === '' && failed) return '执行失败'
  return generic
}
