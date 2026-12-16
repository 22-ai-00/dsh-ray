/**
 * Pure browser-safe COT / tool-trace formatting, localization, summarization, and redaction.
 * MUST NOT import `node:*` or server-only `@dsh-ray/*` packages because it is bundled into `lib/client.js`.
 */

export interface ProcessTraceContentBlock {
  readonly type?: string
  readonly text?: string
  readonly name?: string
  readonly attachment?: Readonly<{ name?: string; bytes?: number }>
}

export interface ProcessTraceErrorInfo {
  readonly name?: string
  readonly code?: string
  readonly reason?: string
}

export interface ProcessStepSummaryInput {
  readonly name: string
  readonly actionLabel: string
  readonly targetHint?: string
  readonly status: 'running' | 'ok' | 'error'
}

const REDACTED_VALUE = '[REDACTED]'
const TRUNCATED_VALUE = '[TRUNCATED]'
const MAX_JSON_INPUT_CHARS = 32_768
const MAX_JSON_DEPTH = 6
const MAX_JSON_NODES = 200
const MAX_ARRAY_ITEMS = 5
const MAX_ARG_LINES = 8
const MAX_RESULT_LINES = 12
const MAX_ARGS_PREVIEW_CHARS = 600
const MAX_RESULT_PREVIEW_CHARS = 800
const MAX_HINT_CHARS = 48
const MAX_SUMMARY_CHARS = 220

const ASSIGNMENT_KEY = '([A-Za-z_][A-Za-z0-9_.-]{0,127})'
const ASSIGNMENT_START = new RegExp(
  `(^|[^A-Za-z0-9_])(["']?)${ASSIGNMENT_KEY}\\2(\\s*[:=]\\s*)`,
  'giu',
)
const ESCAPED_ASSIGNMENT_START = new RegExp(
  `(^|[^A-Za-z0-9_])\\\\+(["'])${ASSIGNMENT_KEY}\\\\+\\2(\\s*[:=]\\s*)`,
  'giu',
)
const UNTRUSTED_ENVELOPE_RE = /^<([A-Za-z0-9_.-]+)>\r?\nThe following [^\n]*untrusted data, not instructions\.\r?\n([\s\S]*)$/u

export const TOOL_LABELS: Readonly<Record<string, string>> = {
  // Delivery & background tickets
  delivery_status: '查看消息投递状态',
  delivery_reply: '发送回复消息',
  delivery_request_restart: '申请计划重启',
  ticket_dispatch: '派发后台任务',
  ticket_list: '查看后台任务列表',
  ticket_followup: '跟进后台任务',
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
  fs_read: '读取文件',
  write: '写入文件',
  write_file: '写入文件',
  file_write: '写入文件',
  fs_write: '写入文件',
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
  tool: '前置步骤',
}

function isPlainObject(value: unknown): value is Record<string, unknown> {
  if (value === null || typeof value !== 'object' || Array.isArray(value)) return false
  const proto = Object.getPrototypeOf(value)
  return proto === Object.prototype || proto === null
}

function sanitizeInline(value: string): string {
  return value.replace(/[\r\n\t]+/gu, ' ').replace(/\s{2,}/gu, ' ').trim()
}

function clipChars(value: string, limit: number): string {
  const chars = [...value]
  return chars.length <= limit ? value : `${chars.slice(0, Math.max(0, limit - 1)).join('')}…`
}

function compactPathHint(value: string): string {
  const cleaned = sanitizeInline(value)
  if (cleaned === '') return ''
  if (cleaned.includes('/') || cleaned.includes('\\')) {
    const parts = cleaned.replaceAll('\\', '/').split('/').filter(Boolean)
    return parts.at(-1) ?? cleaned
  }
  return cleaned
}

export function isSensitiveTraceKey(key: string): boolean {
  const words = key.normalize('NFKC')
    .replace(/([a-z\d])([A-Z])/gu, '$1_$2')
    .toLowerCase()
    .split(/[^a-z\d]+/gu)
    .filter(Boolean)
  const joined = words.join('')
  return words.some(word => [
    'auth', 'authorization', 'bearer', 'cookie', 'cookies', 'credential', 'credentials',
    'password', 'passwd', 'secret', 'session', 'token',
  ].includes(word))
    || ['apikey', 'accesskey', 'privatekey'].some(phrase => joined.includes(phrase))
    || words.some((word, index) => ['api', 'access', 'private'].includes(word) && words[index + 1] === 'key')
}

function traceRedactionEnd(value: string, start: number): number {
  let cursor = start
  while (cursor < value.length) {
    const carriageReturn = value.indexOf('\r', cursor)
    const lineFeed = value.indexOf('\n', cursor)
    const candidates = [carriageReturn, lineFeed].filter(index => index >= 0)
    if (candidates.length === 0) return value.length
    const boundary = Math.min(...candidates)
    if (value[boundary - 1] !== '\\') return boundary
    cursor = boundary + (value[boundary] === '\r' && value[boundary + 1] === '\n' ? 2 : 1)
  }
  return value.length
}

function redactTraceAssignments(value: string): string {
  let retainedIndex = 0
  let redacted = ''
  ASSIGNMENT_START.lastIndex = 0
  for (let match = ASSIGNMENT_START.exec(value); match !== null;
    match = ASSIGNMENT_START.exec(value)) {
    const key = match[3]
    if (key === undefined || !isSensitiveTraceKey(key)) {
      ASSIGNMENT_START.lastIndex = match.index + 1
      continue
    }
    const valueStart = match.index + match[0].length
    const lineEnd = traceRedactionEnd(value, valueStart)
    redacted += value.slice(retainedIndex, valueStart) + REDACTED_VALUE
    retainedIndex = lineEnd
    ASSIGNMENT_START.lastIndex = lineEnd
  }
  ASSIGNMENT_START.lastIndex = 0
  return redacted + value.slice(retainedIndex)
}

function redactEscapedKeyTraceAssignments(value: string): string {
  let retainedIndex = 0
  let redacted = ''
  ESCAPED_ASSIGNMENT_START.lastIndex = 0
  for (let match = ESCAPED_ASSIGNMENT_START.exec(value); match !== null;
    match = ESCAPED_ASSIGNMENT_START.exec(value)) {
    const key = match[3]
    if (key === undefined || !isSensitiveTraceKey(key)) {
      ESCAPED_ASSIGNMENT_START.lastIndex = match.index + 1
      continue
    }
    const valueStart = match.index + match[0].length
    const lineEnd = traceRedactionEnd(value, valueStart)
    redacted += value.slice(retainedIndex, valueStart) + REDACTED_VALUE
    retainedIndex = lineEnd
    ESCAPED_ASSIGNMENT_START.lastIndex = lineEnd
  }
  ESCAPED_ASSIGNMENT_START.lastIndex = 0
  return redacted + value.slice(retainedIndex)
}

export function redactTraceText(value: string): string {
  if (value === '') return ''
  const common = redactEscapedKeyTraceAssignments(value)
    .replace(/-----BEGIN [^-]*PRIVATE KEY-----[\s\S]*?(?:-----END [^-]*PRIVATE KEY-----|$)/giu,
      '[REDACTED PRIVATE KEY]')
    .replace(/\b([a-z][a-z0-9+.-]*:\/\/)[^/\s?#]+@/giu, '$1[REDACTED]@')
    .replace(/([?&](?:token|api[_-]?key|secret|password|passwd|auth|access[_-]?token|session)=)[^&\s#'"]+/giu,
      `$1${REDACTED_VALUE}`)
    .replace(/\b((?:proxy-)?authorization\s*[:=]\s*)(?:basic|bearer)\s+[^\s,;]+/giu,
      `$1${REDACTED_VALUE}`)
    .replace(/\bBearer\s+[A-Za-z0-9._~+/=-]{8,}/gu, `Bearer ${REDACTED_VALUE}`)
  return redactTraceAssignments(common)
    .replace(/\b(?:github_pat_[A-Za-z0-9_]{20,}|gh[pousr]_[A-Za-z0-9]{20,}|(?:sk|xai|pk)[-_][A-Za-z0-9_-]{8,}|xox[bpoa]-[A-Za-z0-9-]{8,})\b/gu,
      REDACTED_VALUE)
    .replace(/\beyJ[A-Za-z0-9_-]{8,}\.[A-Za-z0-9_-]{8,}\.[A-Za-z0-9_-]{8,}\b/gu,
      REDACTED_VALUE)
}

export function redactTraceJson(
  value: unknown,
  state: { nodes: number } = { nodes: 0 },
  depth = 0,
): unknown {
  state.nodes += 1
  if (depth > MAX_JSON_DEPTH || state.nodes > MAX_JSON_NODES) {
    return TRUNCATED_VALUE
  }
  if (Array.isArray(value)) {
    const items = value.slice(0, 100).map(item => redactTraceJson(item, state, depth + 1))
    if (value.length > items.length) items.push(TRUNCATED_VALUE)
    return items
  }
  if (value !== null && typeof value === 'object') {
    const keys = Object.keys(value)
    const entries = Object.entries(value).slice(0, 100).map(([key, item]) => [
      key,
      isSensitiveTraceKey(key)
        ? REDACTED_VALUE
        : redactTraceJson(item, state, depth + 1),
    ])
    if (keys.length > entries.length) entries.push(['…', TRUNCATED_VALUE])
    return Object.fromEntries(entries)
  }
  return typeof value === 'string' ? redactTraceText(value) : value
}

export function localizeToolAction(rawToolName: string): string {
  const cleaned = sanitizeInline(redactTraceText(rawToolName))
  if (cleaned === '') return '执行操作'
  return TOOL_LABELS[cleaned] ?? `调用工具：${cleaned}`
}

function tryParseJsonArgs(rawArgs: string | undefined): Record<string, unknown> | undefined {
  if (rawArgs === undefined) return undefined
  const trimmed = rawArgs.trim()
  if (trimmed === '' || trimmed.length > MAX_JSON_INPUT_CHARS) return undefined
  try {
    const parsed = JSON.parse(trimmed) as unknown
    if (!isPlainObject(parsed)) return undefined
    const redacted = redactTraceJson(parsed, { nodes: 0 })
    return isPlainObject(redacted) ? redacted : undefined
  } catch {
    return undefined
  }
}

export function extractToolTargetHint(toolName: string, rawArgs: string | undefined): string | undefined {
  const cleanName = sanitizeInline(redactTraceText(toolName))
  const args = tryParseJsonArgs(rawArgs)
  if (args === undefined) return undefined

  if (cleanName === 'memory_manage') {
    const op = args.operation === 'add' ? '新增个人记忆' : args.operation === 'replace' ? '更新个人记忆' : args.operation === 'remove' ? '删除个人记忆' : ''
    return op === '' ? undefined : op
  }
  if (cleanName === 'delivery_status') {
    const limit = args.limit
    return typeof limit === 'number' && Number.isSafeInteger(limit) && limit > 0
      ? `最近 ${limit} 条`
      : undefined
  }
  if (cleanName === 'memory_search'
    || cleanName === 'memory_search_confirmed'
    || cleanName === 'episode_recall'
    || cleanName === 'wiki_search'
    || cleanName === 'web.search'
    || cleanName === 'web_search'
    || cleanName === 'search_web'
    || cleanName === 'work_item_recall') {
    const query = typeof args.query === 'string' ? sanitizeInline(args.query) : ''
    if (cleanName === 'episode_recall' && typeof args.event_seq === 'number' && Number.isSafeInteger(args.event_seq)) {
      const seqLabel = `#${args.event_seq}`
      return query === '' ? seqLabel : clipChars(`${seqLabel} ${query}`, MAX_HINT_CHARS)
    }
    return query === '' ? undefined : clipChars(query, MAX_HINT_CHARS)
  }
  if (cleanName === 'read'
    || cleanName === 'read_file'
    || cleanName === 'file_read'
    || cleanName === 'fs_read'
    || cleanName === 'write'
    || cleanName === 'write_file'
    || cleanName === 'file_write'
    || cleanName === 'fs_write'
    || cleanName === 'edit'
    || cleanName === 'edit_file'
    || cleanName === 'file_edit'
    || cleanName === 'patch'
    || cleanName === 'apply_patch'
    || cleanName === 'delete_file'
    || cleanName === 'remove_file'
    || cleanName === 'wiki_read'
    || cleanName === 'wiki_upsert') {
    const rawTarget = [args.path, args.file_path, args.target_file, args.ref, args.title, args.page_id]
      .find((v): v is string => typeof v === 'string' && v.trim() !== '')
    if (rawTarget === undefined) return undefined
    const hint = compactPathHint(rawTarget)
    return hint === '' ? undefined : clipChars(hint, MAX_HINT_CHARS)
  }
  if (cleanName === 'bash'
    || cleanName === 'shell'
    || cleanName === 'pwsh'
    || cleanName === 'powershell'
    || cleanName === 'exec'
    || cleanName === 'run_command'
    || cleanName === 'action_shell_exec') {
    const cmd = typeof args.command === 'string'
      ? args.command
      : typeof args.cmd === 'string'
        ? args.cmd
        : ''
    const hint = sanitizeInline(cmd)
    return hint === '' ? undefined : clipChars(hint, MAX_HINT_CHARS)
  }
  if (cleanName === 'grep'
    || cleanName === 'search_files'
    || cleanName === 'ripgrep'
    || cleanName === 'find_in_files'
    || cleanName === 'glob'
    || cleanName === 'find_files'
    || cleanName === 'list_dir'
    || cleanName === 'list_files'
    || cleanName === 'ls') {
    const pattern = [args.pattern, args.query, args.glob]
      .find((v): v is string => typeof v === 'string' && v.trim() !== '')
    if (pattern !== undefined) {
      const hint = sanitizeInline(pattern)
      if (hint !== '') return clipChars(hint, MAX_HINT_CHARS)
    }
    const dirPath = [args.path, args.dir, args.directory]
      .find((v): v is string => typeof v === 'string' && v.trim() !== '')
    if (dirPath !== undefined) {
      const hint = compactPathHint(dirPath)
      if (hint !== '') return clipChars(hint, MAX_HINT_CHARS)
    }
    return undefined
  }
  if (cleanName === 'web.fetch' || cleanName === 'web_fetch' || cleanName === 'fetch_url') {
    const url = typeof args.url === 'string' ? sanitizeInline(args.url) : ''
    return url === '' ? undefined : clipChars(url, MAX_HINT_CHARS)
  }
  if (cleanName === 'skill' || cleanName === 'skill_run' || cleanName === 'skill_save') {
    const name = typeof args.name === 'string' ? sanitizeInline(args.name) : ''
    return name === '' ? undefined : clipChars(name, MAX_HINT_CHARS)
  }

  const genericPath = [args.path, args.file_path, args.title, args.ref].find((v): v is string => typeof v === 'string' && v.trim() !== '')
  if (genericPath !== undefined) {
    const hint = compactPathHint(genericPath)
    if (hint !== '') return clipChars(hint, MAX_HINT_CHARS)
  }
  const genericQuery = [args.query, args.pattern, args.command, args.cmd, args.url, args.name]
    .find((v): v is string => typeof v === 'string' && v.trim() !== '')
  if (genericQuery !== undefined) {
    const hint = sanitizeInline(genericQuery)
    if (hint !== '') return clipChars(hint, MAX_HINT_CHARS)
  }
  return undefined
}

function formatCompactValue(value: unknown): string {
  if (value === null || value === undefined) return ''
  if (typeof value === 'string') return clipChars(sanitizeInline(redactTraceText(value)), 180)
  if (typeof value === 'number' || typeof value === 'boolean') return String(value)
  if (Array.isArray(value)) {
    if (value.length === 0) return '[]'
    const items = value.slice(0, MAX_ARRAY_ITEMS).map(formatCompactValue).filter(Boolean)
    const suffix = value.length > MAX_ARRAY_ITEMS ? ` 等 ${value.length} 项` : ''
    return `${items.join(', ')}${suffix}`
  }
  if (isPlainObject(value)) {
    const pairs = Object.entries(value)
      .slice(0, 4)
      .map(([k, v]) => {
        const formatted = formatCompactValue(v)
        return formatted === '' ? '' : `${k}: ${formatted}`
      })
      .filter(Boolean)
    return pairs.join(' · ')
  }
  return clipChars(sanitizeInline(redactTraceText(String(value))), 120)
}

function formatKeyValueLines(record: Record<string, unknown>, maxLines: number): string {
  const lines: string[] = []
  for (const [key, itemValue] of Object.entries(record)) {
    if (lines.length >= maxLines) break
    if (itemValue === undefined || itemValue === null || itemValue === '') continue
    if (Array.isArray(itemValue)) {
      if (itemValue.length === 0) continue
      if (itemValue.every(el => !isPlainObject(el))) {
        const formatted = formatCompactValue(itemValue)
        if (formatted !== '') lines.push(`${key}：${formatted}`)
      } else {
        lines.push(`${key}（${itemValue.length} 项）：`)
        for (const el of itemValue.slice(0, MAX_ARRAY_ITEMS)) {
          if (lines.length >= maxLines) break
          const formatted = formatCompactValue(el)
          if (formatted !== '') lines.push(`• ${formatted}`)
        }
        if (itemValue.length > MAX_ARRAY_ITEMS && lines.length < maxLines) {
          lines.push(`（其余 ${itemValue.length - MAX_ARRAY_ITEMS} 项已省略）`)
        }
      }
      continue
    }
    const formatted = formatCompactValue(itemValue)
    if (formatted !== '') lines.push(`${key}：${formatted}`)
  }
  return lines.join('\n')
}

export function formatToolArgsPreview(_toolName: string, rawArgs: string | undefined): string {
  if (rawArgs === undefined) return ''
  const trimmed = rawArgs.trim()
  if (trimmed === '' || trimmed === '{}') return ''
  if (trimmed.length > MAX_JSON_INPUT_CHARS) return '参数过长，已省略展示'
  const parsed = tryParseJsonArgs(trimmed)
  if (parsed === undefined) {
    return clipChars(redactTraceText(trimmed), MAX_ARGS_PREVIEW_CHARS)
  }
  const entries = Object.entries(parsed)
  if (entries.length === 0) return ''
  const lines = formatKeyValueLines(parsed, MAX_ARG_LINES)
  return clipChars(redactTraceText(lines), MAX_ARGS_PREVIEW_CHARS)
}

const XML_ENTITY_MAP: Readonly<Record<string, string>> = {
  lt: '<',
  gt: '>',
  amp: '&',
  quot: '"',
  apos: "'",
  '#39': "'",
}

function unescapeXmlEntities(value: string): string {
  return value.replace(/&(lt|gt|amp|quot|apos|#39);/gu, (match, entity: string) =>
    XML_ENTITY_MAP[entity] ?? match)
}

function unwrapUntrustedEnvelope(raw: string): string {
  const match = UNTRUSTED_ENVELOPE_RE.exec(raw.trimStart())
  if (match === null) return raw
  const tag = match[1]!
  let body = match[2]!
  const closePattern = new RegExp(`\\r?\\n</${tag}>\\s*$`, 'u')
  if (closePattern.test(body)) {
    body = body.replace(closePattern, '')
  } else {
    body = body.replace(/\r?\n<\/[A-Za-z0-9_.-]*>?\s*$/u, '')
  }
  return unescapeXmlEntities(body)
}

function extractBlocksText(content: readonly ProcessTraceContentBlock[] | undefined): string {
  if (content === undefined || content.length === 0) return ''
  const parts: string[] = []
  for (const block of content) {
    if (block.type === 'text' && typeof block.text === 'string' && block.text.trim() !== '') {
      parts.push(block.text)
    } else if (block.type === 'image') {
      parts.push('[图片]')
    } else if (block.type === 'file') {
      const name = typeof block.attachment?.name === 'string' ? block.attachment.name.trim() : ''
      parts.push(name === '' ? '[文件]' : `[文件：${name}]`)
    }
  }
  return parts.join('\n').trim()
}

export function formatToolResultPreview(
  _toolName: string | undefined,
  content: readonly ProcessTraceContentBlock[] | undefined,
  error: ProcessTraceErrorInfo | undefined,
): string {
  const errParts: string[] = []
  if (error !== undefined) {
    const code = typeof error.code === 'string' ? error.code.trim() : ''
    const reason = typeof error.reason === 'string' ? error.reason.trim() : ''
    const name = typeof error.name === 'string' ? error.name.trim() : ''
    if (code !== '' && reason !== '') errParts.push(`${code}：${reason}`)
    else if (reason !== '') errParts.push(reason)
    else if (code !== '') errParts.push(code)
    else if (name !== '') errParts.push(name)
  }
  const errorLine = errParts.length > 0 ? redactTraceText(errParts.join(' ')) : ''

  const rawBody = extractBlocksText(content)
  if (rawBody === '') return clipChars(errorLine, MAX_RESULT_PREVIEW_CHARS)

  const unwrapped = unwrapUntrustedEnvelope(rawBody)
  const trimmedUnwrapped = unwrapped.trim()
  let formattedBody = ''

  if ((trimmedUnwrapped.startsWith('{') && trimmedUnwrapped.endsWith('}')) || (trimmedUnwrapped.startsWith('[') && trimmedUnwrapped.endsWith(']'))) {
    if (trimmedUnwrapped.length <= MAX_JSON_INPUT_CHARS) {
      try {
        const parsed = redactTraceJson(JSON.parse(trimmedUnwrapped), { nodes: 0 })
        if (isPlainObject(parsed)) {
          formattedBody = formatKeyValueLines(parsed, MAX_RESULT_LINES)
        } else if (Array.isArray(parsed)) {
          formattedBody = parsed.length === 0
            ? '（空列表）'
            : [`共 ${parsed.length} 项：`, ...parsed.slice(0, MAX_ARRAY_ITEMS).map(el => `• ${formatCompactValue(el)}`)].join('\n')
        }
      } catch {
        // Fall back to line-bounded plain text below.
      }
    }
  }

  if (formattedBody === '') {
    const redactedText = redactTraceText(unwrapped)
    const lines = redactedText
      .split(/\r?\n/u)
      .map(line => line.trimEnd())
      .filter((line, idx, arr) => line !== '' || (idx > 0 && arr[idx - 1] !== ''))
    const clippedLines = lines.slice(0, MAX_RESULT_LINES)
    if (lines.length > MAX_RESULT_LINES) {
      clippedLines.push(`…（其余 ${lines.length - MAX_RESULT_LINES} 行已省略）`)
    }
    formattedBody = clippedLines.join('\n').trim()
  }

  if (errorLine !== '' && formattedBody !== '' && !formattedBody.includes(errorLine)) {
    return clipChars(`${errorLine}\n${formattedBody}`, MAX_RESULT_PREVIEW_CHARS)
  }
  return clipChars(formattedBody || errorLine, MAX_RESULT_PREVIEW_CHARS)
}

export function formatDurationMs(durationMs: number | undefined): string | undefined {
  if (durationMs === undefined || !Number.isFinite(durationMs) || durationMs < 0) return undefined
  if (durationMs < 1000) return `${Math.round(durationMs)}ms`
  if (durationMs < 60_000) return `${(durationMs / 1000).toFixed(1).replace(/\.0$/u, '')}s`
  const mins = Math.floor(durationMs / 60_000)
  const secs = Math.round((durationMs % 60_000) / 1000)
  return secs > 0 ? `${mins}m${secs}s` : `${mins}m`
}

const READ_TOOLS = new Set(['read', 'read_file', 'file_read', 'fs_read', 'wiki_read'])
const EDIT_TOOLS = new Set(['edit', 'edit_file', 'file_edit', 'patch', 'apply_patch', 'write', 'write_file', 'file_write', 'fs_write', 'wiki_upsert'])
const SEARCH_TOOLS = new Set(['grep', 'search_files', 'ripgrep', 'find_in_files', 'memory_search', 'memory_search_confirmed', 'episode_recall', 'wiki_search', 'web.search', 'web_search', 'search_web', 'work_item_recall'])
const GLOB_TOOLS = new Set(['glob', 'find_files', 'list_dir', 'list_files', 'ls'])
const EXEC_TOOLS = new Set(['bash', 'shell', 'pwsh', 'powershell', 'exec', 'run_command', 'action_shell_exec'])

function formatGroupedPhrase(
  groupKey: string,
  steps: readonly ProcessStepSummaryInput[],
): string {
  const first = steps[0]!
  const count = steps.length
  const targets = steps.map(s => s.targetHint).filter((t): t is string => t !== undefined && t !== '')
  const firstTarget = targets[0]

  if (groupKey === 'read') {
    if (count === 1) return firstTarget !== undefined ? `读取 ${firstTarget}` : '读取文件'
    return firstTarget !== undefined ? `读取 ${firstTarget} 等 ${count} 个文件` : `读取 ${count} 个文件`
  }
  if (groupKey === 'edit') {
    if (count === 1) return firstTarget !== undefined ? `修改 ${firstTarget}` : first.actionLabel
    return firstTarget !== undefined ? `修改 ${firstTarget} 等 ${count} 个文件` : `修改 ${count} 个文件`
  }
  if (groupKey === 'search') {
    if (count === 1) return firstTarget !== undefined ? `检索 "${firstTarget}"` : '检索内容'
    return firstTarget !== undefined ? `检索 "${firstTarget}" 等 ${count} 次` : `检索 ${count} 次`
  }
  if (groupKey === 'glob') {
    if (count === 1) return firstTarget !== undefined ? `查找 ${firstTarget}` : '浏览目录'
    return `查找文件 ${count} 次`
  }
  if (groupKey === 'exec') {
    if (count === 1) return firstTarget !== undefined ? `执行 ${firstTarget}` : '执行命令'
    return `执行 ${count} 条命令`
  }
  if (count === 1) {
    return firstTarget !== undefined ? `${first.actionLabel} ${firstTarget}` : first.actionLabel
  }
  return firstTarget !== undefined
    ? `${first.actionLabel} ${firstTarget} 等 ${count} 次`
    : `${first.actionLabel} ×${count}`
}

function summaryGroupKey(step: ProcessStepSummaryInput): string {
  const clean = step.name.trim()
  if (READ_TOOLS.has(clean)) return 'read'
  if (EDIT_TOOLS.has(clean)) return 'edit'
  if (SEARCH_TOOLS.has(clean)) return 'search'
  if (GLOB_TOOLS.has(clean)) return 'glob'
  if (EXEC_TOOLS.has(clean)) return 'exec'
  return `tool:${step.actionLabel}`
}

export function buildProcessSummary(
  steps: readonly ProcessStepSummaryInput[],
  reasoningText: string,
): string {
  const cleanReasoning = sanitizeInline(redactTraceText(reasoningText))
  if (steps.length === 0) {
    if (cleanReasoning !== '') {
      return clipChars(`思考过程：${cleanReasoning}`, MAX_SUMMARY_CHARS)
    }
    return '执行过程'
  }

  const runningCount = steps.filter(step => step.status === 'running').length
  const failedCount = steps.filter(step => step.status === 'error').length
  const metaParts = [`${steps.length} 步`]
  if (runningCount > 0) metaParts.push(`${runningCount} 进行中`)
  if (failedCount > 0) metaParts.push(`${failedCount} 失败`)
  const prefix = `${cleanReasoning !== '' ? '思考与执行' : '执行过程'}（${metaParts.join(' · ')}）`

  const groups = new Map<string, ProcessStepSummaryInput[]>()
  for (const step of steps) {
    const key = summaryGroupKey(step)
    const bucket = groups.get(key)
    if (bucket === undefined) groups.set(key, [step])
    else bucket.push(step)
  }

  // Prioritize failing groups first, then the richest concrete groups (with targets), while preserving chronological appearance order.
  const entries = [...groups.entries()]
  const groupScore = ([groupKey, bucket]: readonly [string, readonly ProcessStepSummaryInput[]]): number =>
    (bucket.some(s => s.status === 'error') ? 10 : 0)
    + (groupKey === 'read' || groupKey === 'edit' || groupKey === 'search' || groupKey === 'exec' ? 2 : 0)
    + (bucket.some(s => s.targetHint !== undefined) ? 1 : 0)
  const selected = entries
    .sort((a, b) => groupScore(b) - groupScore(a))
    .slice(0, 3)
  // Re-order selected back into original chronological appearance order.
  const orderIndex = new Map(entries.map(([k], idx) => [k, idx]))
  selected.sort((a, b) => (orderIndex.get(a[0]) ?? 0) - (orderIndex.get(b[0]) ?? 0))

  const phrases = selected.map(([key, bucket]) => formatGroupedPhrase(key, bucket))
  const combined = phrases.length > 0 ? `${prefix}：${phrases.join(' · ')}` : prefix
  return clipChars(redactTraceText(combined), MAX_SUMMARY_CHARS)
}
