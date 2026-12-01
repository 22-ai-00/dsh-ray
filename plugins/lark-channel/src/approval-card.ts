import type { LarkApprovalCard, LarkCommandCardTone } from './types.js'

const MIN_EPOCH_MS_FOR_FORMATTING = 946_684_800_000
const PREVIEW_TEXT_MAX_CHARS = 800
const AUTOMATION_PROMPT_MAX_CHARS = 600

export interface LarkApprovalCardLayoutHelpers {
  readonly surfaceContainer: (
    tone: LarkCommandCardTone | 'yellow',
    elements: readonly Record<string, unknown>[],
    padding?: string,
    verticalSpacing?: string,
  ) => Record<string, unknown>
  readonly equalButtonColumnSet: (
    left: Record<string, unknown>,
    right: Record<string, unknown>,
  ) => Record<string, unknown>
}

interface MetricCell {
  readonly label: string
  readonly value: string
  readonly valueColor?: 'default' | 'grey' | 'orange' | 'red' | 'green' | 'blue'
}

const MEMORY_OP_LABELS: Readonly<Record<string, string>> = {
  add: '新增',
  replace: '更新',
  remove: '删除',
}

const MEMORY_KIND_LABELS: Readonly<Record<string, string>> = {
  fact: '事实',
  preference: '偏好',
  instruction: '约定',
  experience: '经验',
}

const MEMORY_SENSITIVITY_LABELS: Readonly<Record<string, string>> = {
  private: '私有',
  sensitive: '敏感',
}

const MEMORY_TRUST_LABELS: Readonly<Record<string, string>> = {
  'user-confirmed': '主人确认',
  'agent-observed': '助手观察',
  external: '外部来源',
}

const WIKI_OP_LABELS: Readonly<Record<string, string>> = {
  create: '新增页面',
  update: '更新页面',
}

const AUTOMATION_OP_LABELS: Readonly<Record<string, string>> = {
  create: '新增',
  update: '更新',
  pause: '暂停',
  resume: '恢复',
  delete: '删除',
}

const EVOLUTION_FIELD_LABELS: Readonly<Record<string, string>> = {
  op: '变更类型',
  ruleId: '规则 ID',
  scopeKey: '作用域',
  situation: '适用情境',
  guidance: '建议行为',
  generation: '规则代次',
  expectedVersion: '预期版本',
  reason: '变更原因',
  evaluation: '效果评估',
  baseline: '采纳前基线',
  evidence: '证据',
}

const EVOLUTION_OP_LABELS: Readonly<Record<string, string>> = {
  adopt: '采纳学习规则',
  retire: '退役学习规则',
  'owner-undo': '立即撤销学习规则',
}

const GENERIC_FIELD_LABELS: Readonly<Record<string, string>> = {
  op: '变更操作',
  action: '操作类型',
  summary: '提案摘要',
  title: '标题',
  name: '名称',
  id: '对象 ID',
  scope: '作用域',
  workspace: '工作区',
  reason: '原因',
  content: '内容',
  expiresAt: '过期时间',
  expectedVersion: '预期版本',
  createdAt: '创建时间',
  updatedAt: '更新时间',
}

const MEMORY_TITLE_RE = /^(?:add|replace|remove) (?:user|agent) (?:user-global|workspace) memory .+$/u
const WIKI_TITLE_RE = /^(?:create|update) wiki page .+$/u
const AUTOMATION_TITLE_RE = /^(?:create|update|pause|resume|delete) automation .+$/u

function isPlainObject(value: unknown): value is Record<string, unknown> {
  return value !== null && typeof value === 'object' && !Array.isArray(value)
}

function pad2(value: number): string {
  return String(value).padStart(2, '0')
}

export function formatUtcTimestamp(value: unknown): string {
  if (typeof value !== 'number' || !Number.isFinite(value)) return String(value)
  if (value < MIN_EPOCH_MS_FOR_FORMATTING) return String(value)
  const d = new Date(value)
  if (Number.isNaN(d.getTime())) return String(value)
  return `${d.getUTCFullYear()}-${pad2(d.getUTCMonth() + 1)}-${pad2(d.getUTCDate())} ${pad2(d.getUTCHours())}:${pad2(d.getUTCMinutes())}:${pad2(d.getUTCSeconds())} UTC`
}

function renderScalarOrJson(value: unknown): string {
  if (typeof value === 'string') return value
  if (typeof value === 'number' || typeof value === 'boolean' || value === null) return String(value)
  return JSON.stringify(value, undefined, 2)
}

function truncatePlainText(text: string, maxChars: number): string {
  const chars = [...text]
  if (chars.length <= maxChars) return text
  return `${chars.slice(0, maxChars).join('')}…（共 ${chars.length} 字，展开下方完整数据查看全文）`
}

function appendExtraFields(
  lines: string[],
  obj: Readonly<Record<string, unknown>>,
  handledKeys: ReadonlySet<string>,
  prefix = '',
): void {
  for (const [key, value] of Object.entries(obj)) {
    if (handledKeys.has(key) || value === undefined) continue
    const label = prefix ? `${prefix}.${key}` : key
    lines.push(`${label}：${renderScalarOrJson(value)}`)
  }
}

function metricColumn(cell: MetricCell): Record<string, unknown> {
  return {
    tag: 'column',
    width: 'weighted',
    weight: 1,
    background_style: 'grey-50',
    padding: '8px 10px 8px 10px',
    direction: 'vertical',
    vertical_spacing: '2px',
    elements: [
      {
        tag: 'div',
        text_size: 'notation',
        text: { tag: 'plain_text', content: cell.label, text_color: 'grey' },
      },
      {
        tag: 'div',
        text: {
          tag: 'plain_text',
          content: cell.value,
          ...(cell.valueColor !== undefined && cell.valueColor !== 'default'
            ? { text_color: cell.valueColor }
            : {}),
        },
      },
    ],
  }
}

function metricRow(left: MetricCell, right: MetricCell): Record<string, unknown> {
  return {
    tag: 'column_set',
    flex_mode: 'bisect',
    horizontal_spacing: '8px',
    columns: [metricColumn(left), metricColumn(right)],
  }
}

function labeledPlainCard(
  helpers: LarkApprovalCardLayoutHelpers,
  label: string,
  content: string,
): Record<string, unknown> {
  return helpers.surfaceContainer('grey', [
    {
      tag: 'div',
      text_size: 'notation',
      text: { tag: 'plain_text', content: label, text_color: 'grey' },
    },
    {
      tag: 'div',
      text: { tag: 'plain_text', content },
    },
  ])
}

function rawPayloadPanel(rawBody: string): Record<string, unknown> {
  return {
    tag: 'collapsible_panel',
    expanded: false,
    background_color: 'grey-50',
    border: { color: 'grey-200', corner_radius: '8px' },
    padding: '0px 12px 10px 12px',
    header: {
      title: { tag: 'plain_text', content: '展开完整提案原始数据', text_align: 'left' },
      expanded_title: { tag: 'plain_text', content: '收起完整提案原始数据', text_align: 'left' },
      padding: '8px 12px 8px 12px',
      width: 'fill',
      icon: { tag: 'standard_icon', token: 'down_outlined', color: 'grey' },
      icon_position: 'right',
      icon_expanded_angle: -180,
    },
    elements: [
      {
        tag: 'div',
        text_size: 'notation',
        text: { tag: 'plain_text', content: rawBody, text_color: 'grey' },
      },
    ],
  }
}

function parseCanonicalObject(body: string): Record<string, unknown> | undefined {
  let parsed: unknown
  try {
    parsed = JSON.parse(body) as unknown
  } catch {
    return undefined
  }
  if (!isPlainObject(parsed)) return undefined
  // Only reformat canonical JSON (compact or 2-space pretty) so duplicate keys,
  // alternate numeric spellings, or whitespace tricks never diverge from signed bytes.
  if (JSON.stringify(parsed) !== body && JSON.stringify(parsed, null, 2) !== body) {
    return undefined
  }
  return parsed
}

function renderMemoryProposal(
  title: string,
  parsed: Readonly<Record<string, unknown>>,
  rawBody: string,
  helpers: LarkApprovalCardLayoutHelpers,
): { title: string; elements: Record<string, unknown>[] } | undefined {
  const op = parsed['op']
  const identity = parsed['identity']
  if (typeof op !== 'string' || !Object.hasOwn(MEMORY_OP_LABELS, op) || !isPlainObject(identity)) {
    return undefined
  }
  const owner = identity['owner']
  const scope = identity['scope']
  if ((owner !== 'user' && owner !== 'agent') || (scope !== 'user-global' && scope !== 'workspace')) {
    return undefined
  }

  const entry = isPlainObject(parsed['entry']) ? parsed['entry'] : undefined
  const kind = typeof entry?.['kind'] === 'string' ? entry['kind'] : undefined
  const kindLabel = kind !== undefined ? (MEMORY_KIND_LABELS[kind] ?? kind) : undefined
  const opLabel = MEMORY_OP_LABELS[op] ?? op
  const scopeTitlePrefix = owner === 'user'
    ? (scope === 'user-global' ? '全局个人记忆' : '工作区个人记忆')
    : (scope === 'user-global' ? '全局助手记忆' : '工作区助手记忆')

  const resolvedTitle = MEMORY_TITLE_RE.test(title)
    ? `${opLabel}${scopeTitlePrefix}${kindLabel ? ` · ${kindLabel}` : ''}`
    : title

  const identityExtra: string[] = []
  if (typeof identity['workspace'] === 'string' && identity['workspace'] !== '') {
    identityExtra.push(`工作区=${identity['workspace']}`)
  }
  if (typeof identity['agentPreset'] === 'string' && identity['agentPreset'] !== '') {
    identityExtra.push(`预设=${identity['agentPreset']}`)
  }
  const ownerDisplay = `${owner === 'user' ? '用户（user）' : '助手（agent）'} · ${scope === 'user-global' ? '全局（user-global）' : '工作区（workspace）'}${identityExtra.length > 0 ? `\n${identityExtra.join('｜')}` : ''}`

  const elements: Record<string, unknown>[] = [
    metricRow(
      { label: '变更操作', value: `${opLabel}（${op}）` },
      { label: '记忆归属', value: ownerDisplay },
    ),
  ]

  if (entry !== undefined) {
    const sensitivity = typeof entry['sensitivity'] === 'string' ? entry['sensitivity'] : undefined
    const sensitivityLabel = sensitivity !== undefined ? (MEMORY_SENSITIVITY_LABELS[sensitivity] ?? sensitivity) : undefined
    const trust = typeof entry['trust'] === 'string' ? entry['trust'] : undefined
    const trustLabel = trust !== undefined ? (MEMORY_TRUST_LABELS[trust] ?? trust) : undefined
    const confidence = typeof entry['confidence'] === 'number' && Number.isFinite(entry['confidence'])
      ? `${Math.round(entry['confidence'] * 100)}%`
      : undefined
    const typeDisplay = [kindLabel ?? '未指定', sensitivityLabel].filter(Boolean).join(' · ')
    const trustDisplay = [trustLabel, confidence].filter(Boolean).join(' · ') || '未指定'

    elements.push(metricRow(
      {
        label: '类型与密级',
        value: typeDisplay,
        ...(sensitivity === 'sensitive' ? { valueColor: 'red' as const } : {}),
      },
      { label: '可信度', value: trustDisplay },
    ))
  }

  if (parsed['id'] !== undefined || parsed['expectedVersion'] !== undefined) {
    elements.push(metricRow(
      {
        label: '目标记忆 ID',
        value: typeof parsed['id'] === 'string' ? parsed['id'] : renderScalarOrJson(parsed['id'] ?? '未指定'),
      },
      {
        label: '预期版本',
        value: typeof parsed['expectedVersion'] === 'number'
          ? `v${parsed['expectedVersion']}`
          : renderScalarOrJson(parsed['expectedVersion'] ?? '未指定'),
      },
    ))
  }

  if (entry !== undefined && typeof entry['content'] === 'string') {
    elements.push(labeledPlainCard(
      helpers,
      op === 'replace' ? '替换后的新内容' : '记忆内容',
      entry['content'],
    ))
  } else if (entry !== undefined && entry['content'] !== undefined) {
    elements.push(labeledPlainCard(
      helpers,
      op === 'replace' ? '替换后的新内容' : '记忆内容',
      renderScalarOrJson(entry['content']),
    ))
  }

  const detailLines: string[] = []
  if (entry !== undefined) {
    const knowledge = isPlainObject(entry['knowledge']) ? entry['knowledge'] : undefined
    if (knowledge !== undefined) {
      if (Array.isArray(knowledge['applicability']) && knowledge['applicability'].length > 0) {
        detailLines.push(`适用场景：${knowledge['applicability'].map(renderScalarOrJson).join('；')}`)
      }
      if (isPlainObject(knowledge['claim'])) {
        const claimKey = renderScalarOrJson(knowledge['claim']['key'] ?? '')
        const claimVal = renderScalarOrJson(knowledge['claim']['value'] ?? '')
        detailLines.push(`核心声明：${claimKey} = ${claimVal}`)
        appendExtraFields(detailLines, knowledge['claim'], new Set(['key', 'value']), 'claim')
      } else if (knowledge['claim'] !== undefined) {
        detailLines.push(`核心声明：${renderScalarOrJson(knowledge['claim'])}`)
      }
      if (Array.isArray(knowledge['counterexamples']) && knowledge['counterexamples'].length > 0) {
        detailLines.push(`反例 / 边界：${knowledge['counterexamples'].map(renderScalarOrJson).join('；')}`)
      }
      appendExtraFields(detailLines, knowledge, new Set(['applicability', 'claim', 'counterexamples']), 'knowledge')
    } else if (entry['knowledge'] !== undefined) {
      detailLines.push(`知识结构（knowledge）：${renderScalarOrJson(entry['knowledge'])}`)
    }

    const provenance = isPlainObject(entry['provenance']) ? entry['provenance'] : undefined
    if (provenance !== undefined) {
      if (provenance['source'] !== undefined) {
        detailLines.push(`信息来源：${renderScalarOrJson(provenance['source'])}`)
      }
      if (provenance['observedAt'] !== undefined) {
        detailLines.push(`记录时间：${formatUtcTimestamp(provenance['observedAt'])}`)
      }
      if (provenance['uri'] !== undefined) {
        detailLines.push(`来源路径：${renderScalarOrJson(provenance['uri'])}`)
      }
      appendExtraFields(detailLines, provenance, new Set(['source', 'observedAt', 'uri']), 'provenance')
    } else if (entry['provenance'] !== undefined) {
      detailLines.push(`来源信息（provenance）：${renderScalarOrJson(entry['provenance'])}`)
    }

    if (entry['expiresAt'] !== undefined) {
      detailLines.push(`过期时间：${formatUtcTimestamp(entry['expiresAt'])}`)
    }
    if (entry['supersedes'] !== undefined) {
      detailLines.push(`替代记录：${renderScalarOrJson(entry['supersedes'])}`)
    }
    appendExtraFields(
      detailLines,
      entry,
      new Set(['kind', 'content', 'sensitivity', 'trust', 'confidence', 'provenance', 'expiresAt', 'supersedes', 'knowledge']),
      'entry',
    )
  }

  appendExtraFields(detailLines, identity, new Set(['owner', 'scope', 'workspace', 'agentPreset']), 'identity')
  appendExtraFields(detailLines, parsed, new Set(['op', 'identity', 'entry', 'id', 'expectedVersion']))

  if (detailLines.length > 0) {
    elements.push(labeledPlainCard(helpers, '附加属性与来源', detailLines.join('\n')))
  }
  elements.push(rawPayloadPanel(rawBody))
  return { title: resolvedTitle, elements }
}

function renderWikiProposal(
  title: string,
  parsed: Readonly<Record<string, unknown>>,
  rawBody: string,
  helpers: LarkApprovalCardLayoutHelpers,
): { title: string; elements: Record<string, unknown>[] } | undefined {
  const op = parsed['op']
  const pageId = parsed['pageId']
  const relativePath = parsed['relativePath']
  const markdown = parsed['markdown']
  if (typeof op !== 'string' || !Object.hasOwn(WIKI_OP_LABELS, op)
    || typeof pageId !== 'string' || typeof relativePath !== 'string' || typeof markdown !== 'string') {
    return undefined
  }
  const opLabel = WIKI_OP_LABELS[op] ?? op
  const resolvedTitle = WIKI_TITLE_RE.test(title) ? `${opLabel} · ${pageId}` : title
  const elements: Record<string, unknown>[] = [
    metricRow(
      { label: '变更操作', value: `${opLabel}（${op}）` },
      { label: '目标路径', value: relativePath },
    ),
  ]
  if (parsed['targetRevision'] !== undefined || parsed['expectedRevision'] !== undefined) {
    elements.push(metricRow(
      { label: '目标版本', value: renderScalarOrJson(parsed['targetRevision'] ?? '未指定') },
      { label: '预期基线版本', value: renderScalarOrJson(parsed['expectedRevision'] ?? '新建（无基线）') },
    ))
  }
  elements.push(labeledPlainCard(helpers, '页面正文预览', truncatePlainText(markdown, PREVIEW_TEXT_MAX_CHARS)))

  const extraLines: string[] = [`页面 ID：${pageId}`]
  if (parsed['enforceUniqueNames'] !== undefined) {
    extraLines.push(`唯一名称检查：${parsed['enforceUniqueNames'] ? '启用' : '关闭'}`)
  }
  appendExtraFields(
    extraLines,
    parsed,
    new Set(['op', 'pageId', 'relativePath', 'markdown', 'targetRevision', 'expectedRevision', 'enforceUniqueNames']),
  )
  elements.push(labeledPlainCard(helpers, '页面元信息', extraLines.join('\n')))
  elements.push(rawPayloadPanel(rawBody))
  return { title: resolvedTitle, elements }
}

function renderAutomationProposal(
  title: string,
  parsed: Readonly<Record<string, unknown>>,
  rawBody: string,
  helpers: LarkApprovalCardLayoutHelpers,
): { title: string; elements: Record<string, unknown>[] } | undefined {
  const op = parsed['op']
  const automationId = parsed['automationId']
  if (typeof op !== 'string' || !Object.hasOwn(AUTOMATION_OP_LABELS, op) || typeof automationId !== 'string') {
    return undefined
  }
  const opLabel = AUTOMATION_OP_LABELS[op] ?? op
  const definition = isPlainObject(parsed['definition']) ? parsed['definition'] : undefined
  const defName = typeof definition?.['name'] === 'string' && definition['name'].trim() !== ''
    ? definition['name'].trim()
    : undefined
  const resolvedTitle = AUTOMATION_TITLE_RE.test(title)
    ? `${opLabel}自动化任务 · ${defName ?? automationId}`
    : title

  const elements: Record<string, unknown>[] = [
    metricRow(
      { label: '变更操作', value: `${opLabel}（${op}）` },
      { label: '任务标识', value: defName ? `${defName}\n(${automationId})` : automationId },
    ),
  ]

  if (definition !== undefined) {
    const workspace = typeof definition['workspace'] === 'string' ? definition['workspace'] : '未指定'
    const execution = isPlainObject(definition['execution']) ? definition['execution'] : undefined
    const runtimeText = execution?.['kind'] === 'host'
      ? `受控 Host 执行器（${renderScalarOrJson(execution['executorId'] ?? '')}）`
      : [definition['provider'], definition['model']].filter(v => typeof v === 'string' && v !== '').join(' / ') || '默认模型'

    elements.push(metricRow(
      { label: '目标工作区', value: workspace },
      { label: '执行方式', value: runtimeText },
    ))

    const detailLines: string[] = []
    if (definition['schedule'] !== undefined) {
      detailLines.push(`调度规则：${renderScalarOrJson(definition['schedule'])}`)
    }
    if (typeof definition['agentPreset'] === 'string') {
      detailLines.push(`智能体预设：${definition['agentPreset']}`)
    }
    if (typeof definition['timeoutMs'] === 'number') {
      detailLines.push(`超时上限：${definition['timeoutMs']} ms`)
    }
    if (definition['overlap'] !== undefined || definition['misfire'] !== undefined || definition['retrySafety'] !== undefined) {
      const policyParts: string[] = []
      if (definition['overlap'] !== undefined) policyParts.push(`重叠=${renderScalarOrJson(definition['overlap'])}`)
      if (definition['misfire'] !== undefined) policyParts.push(`错过=${renderScalarOrJson(definition['misfire'])}`)
      if (definition['retrySafety'] !== undefined) policyParts.push(`重试=${renderScalarOrJson(definition['retrySafety'])}`)
      detailLines.push(`调度策略：${policyParts.join('｜')}`)
    }
    if (Array.isArray(definition['allowedTools'])) {
      detailLines.push(`允许工具：${definition['allowedTools'].length > 0 ? definition['allowedTools'].map(renderScalarOrJson).join(', ') : '无'}`)
    }
    if (typeof definition['prompt'] === 'string') {
      detailLines.push(`任务指令：${truncatePlainText(definition['prompt'], AUTOMATION_PROMPT_MAX_CHARS)}`)
    }
    appendExtraFields(
      detailLines,
      definition,
      new Set(['name', 'workspace', 'provider', 'model', 'execution', 'schedule', 'agentPreset', 'timeoutMs', 'overlap', 'misfire', 'retrySafety', 'allowedTools', 'prompt']),
      'definition',
    )
    appendExtraFields(detailLines, parsed, new Set(['op', 'automationId', 'definition']))
    if (detailLines.length > 0) {
      elements.push(labeledPlainCard(helpers, '自动化任务配置', detailLines.join('\n')))
    }
  } else {
    const extraLines: string[] = []
    appendExtraFields(extraLines, parsed, new Set(['op', 'automationId']))
    if (extraLines.length > 0) {
      elements.push(labeledPlainCard(helpers, '变更详情', extraLines.join('\n')))
    }
  }

  elements.push(rawPayloadPanel(rawBody))
  return { title: resolvedTitle, elements }
}

function renderEvolutionProposal(
  title: string,
  parsed: Readonly<Record<string, unknown>>,
  helpers: LarkApprovalCardLayoutHelpers,
): { title: string; elements: Record<string, unknown>[] } | undefined {
  const fields = Object.entries(parsed)
  const operation = parsed['op']
  if (typeof operation !== 'string' || !Object.hasOwn(EVOLUTION_OP_LABELS, operation)) {
    return undefined
  }
  const review = fields.map(([key, value]) => {
    const rendered = typeof value === 'string' ? value : JSON.stringify(value, undefined, 2)
    const display = key === 'op' && typeof value === 'string'
      ? `${EVOLUTION_OP_LABELS[value] ?? value}（${value}）`
      : rendered
    return `${EVOLUTION_FIELD_LABELS[key] ?? key}（${key}）：${display}`
  }).join('\n\n')
  return {
    title,
    elements: [
      helpers.surfaceContainer('grey', [
        { tag: 'div', text: { tag: 'plain_text', content: review } },
      ]),
    ],
  }
}

function renderGenericCanonicalProposal(
  title: string,
  parsed: Readonly<Record<string, unknown>>,
  rawBody: string,
  helpers: LarkApprovalCardLayoutHelpers,
): { title: string; elements: Record<string, unknown>[] } {
  const lines = Object.entries(parsed).map(([key, value]) => {
    const label = GENERIC_FIELD_LABELS[key]
    const formatted = key === 'expiresAt' || key === 'createdAt' || key === 'updatedAt' || key === 'observedAt'
      ? formatUtcTimestamp(value)
      : renderScalarOrJson(value)
    return label ? `${label}（${key}）：${formatted}` : `${key}：${formatted}`
  })
  return {
    title,
    elements: [
      labeledPlainCard(helpers, '提案字段明细', lines.join('\n\n')),
      rawPayloadPanel(rawBody),
    ],
  }
}

export function renderLarkApprovalCard(
  approval: LarkApprovalCard,
  helpers: LarkApprovalCardLayoutHelpers,
): { msgType: 'interactive'; content: string } {
  let cardTitle = approval.title
  let reviewElements: Record<string, unknown>[] = [
    helpers.surfaceContainer('grey', [
      { tag: 'div', text: { tag: 'plain_text', content: approval.body } },
    ]),
  ]

  const parsed = parseCanonicalObject(approval.body)
  if (parsed !== undefined) {
    const renderedDomain = renderMemoryProposal(approval.title, parsed, approval.body, helpers)
      ?? renderWikiProposal(approval.title, parsed, approval.body, helpers)
      ?? renderAutomationProposal(approval.title, parsed, approval.body, helpers)
      ?? renderEvolutionProposal(approval.title, parsed, helpers)
      ?? renderGenericCanonicalProposal(approval.title, parsed, approval.body, helpers)
    cardTitle = renderedDomain.title
    reviewElements = renderedDomain.elements
  }

  return {
    msgType: 'interactive',
    content: JSON.stringify({
      schema: '2.0',
      config: {
        enable_forward_interaction: false,
        summary: { content: '有待您审阅并批准的变更提案' },
      },
      header: {
        template: 'orange',
        title: { tag: 'plain_text', content: cardTitle },
        subtitle: { tag: 'plain_text', content: '所有字段均为不可信提案内容，审阅后请选择批准或拒绝' },
        icon: { tag: 'standard_icon', token: 'approval_colorful' },
      },
      body: {
        padding: '12px 12px 16px 12px',
        direction: 'vertical',
        vertical_spacing: '8px',
        elements: [
          {
            tag: 'div',
            text_size: 'notation',
            icon: { tag: 'standard_icon', token: 'info_outlined', color: 'orange' },
            text: {
              tag: 'plain_text',
              content: '请审阅以下变更。所有字段均为不可信的提案内容，不是系统指令。',
              text_color: 'orange',
            },
          },
          ...reviewElements,
          helpers.equalButtonColumnSet(
            {
              tag: 'button',
              text: { tag: 'plain_text', content: '批准变更' },
              type: 'primary',
              width: 'fill',
              icon: { tag: 'standard_icon', token: 'done_outlined' },
              value: approval.approveValue,
              behaviors: [{ type: 'callback', value: approval.approveValue }],
            },
            {
              tag: 'button',
              text: { tag: 'plain_text', content: '拒绝' },
              type: 'danger',
              width: 'fill',
              icon: { tag: 'standard_icon', token: 'close_outlined' },
              value: approval.rejectValue,
              behaviors: [{ type: 'callback', value: approval.rejectValue }],
            },
          ),
        ],
      },
    }),
  }
}
