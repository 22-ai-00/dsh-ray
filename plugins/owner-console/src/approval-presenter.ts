export interface OwnerConsoleApprovalView {
  readonly id: string
  readonly source: 'policy' | 'ray-kernel'
  readonly category: string
  readonly title: string
  readonly summary: string
  readonly detail: string
  readonly createdAt: number
  readonly expiresAt: number | null
  readonly version?: number
  readonly action?: string
  readonly resource?: string
}

export interface PolicyApprovalPresentationInput {
  readonly id: string
  readonly action: string
  readonly resource: string
  readonly summary: string
  readonly reason: string
  readonly version: number
  readonly createdAt: number
  readonly expiresAt: number
  readonly diffText?: string
  readonly deliveryText?: string
}

export interface RayKernelApprovalPresentationInput {
  readonly proposalId: string
  readonly section: string
  readonly summary: string
  readonly reason: string
  readonly proposedAt: number
  readonly status: string
}

function clipText(value: string, maxChars: number): string {
  const trimmed = value.trim()
  if (trimmed.length <= maxChars) return trimmed
  if (maxChars <= 1) return trimmed.slice(0, maxChars)
  return `${trimmed.slice(0, maxChars - 1)}…`
}

function singleLine(value: string | undefined | null): string {
  return typeof value === 'string' ? value.replace(/\s+/gu, ' ').trim() : ''
}

function policyCategoryLabel(action: string, resource: string, summary: string): string {
  if (action.trim() === 'tool.execute') return '高风险工具授权'
  const haystack = `${action} ${resource} ${summary}`.toLowerCase()
  if (haystack.includes('memory') || haystack.includes('personal-memory') || haystack.includes('记忆')) return '个人记忆'
  if (haystack.includes('wiki') || haystack.includes('personal-wiki') || haystack.includes('知识库')) return '个人知识库'
  if (haystack.includes('skill') || haystack.includes('技能')) return '技能变更'
  if (haystack.includes('goal') || haystack.includes('evolution') || haystack.includes('strategy') || haystack.includes('演化')) return '自主演化'
  if (haystack.includes('plugin') || haystack.includes('bundle') || haystack.includes('cordis') || haystack.includes('插件')) return '插件与能力'
  if (haystack.includes('maintenance') || haystack.includes('restart') || haystack.includes('upgrade') || haystack.includes('维护')) return '系统维护'
  return '敏感授权'
}

function policyTitleLabel(category: string, summary: string, action: string, resource: string): string {
  const cleanSummary = singleLine(summary)
  if (cleanSummary !== '') return clipText(cleanSummary, 180)
  const cleanAction = singleLine(action)
  const cleanResource = singleLine(resource)
  if (cleanAction !== '' && cleanResource !== '') return clipText(`${category}：${cleanAction} (${cleanResource})`, 180)
  return clipText(`${category}变更审批`, 180)
}

function kernelSectionCategory(section: string): string {
  switch (section.trim().toLowerCase()) {
    case 'values':
    case 'ideals':
    case 'stagegoals':
    case 'stage_goals':
      return '核心准则与目标'
    case 'interests':
      return '兴趣偏好'
    case 'persona':
    case 'identity':
      return '身份与风格'
    default:
      return 'Ray 核心变更'
  }
}

export function presentPolicyApprovalProposal(input: PolicyApprovalPresentationInput): OwnerConsoleApprovalView {
  if (input.action.trim() === 'tool.execute') {
    let parsed: Record<string, unknown> | undefined
    if (typeof input.diffText === 'string' && input.diffText.trim() !== '') {
      try {
        const raw = JSON.parse(input.diffText) as unknown
        if (raw !== null && typeof raw === 'object' && !Array.isArray(raw)) {
          parsed = raw as Record<string, unknown>
        }
      } catch {
        // Fallback to raw diffText.
      }
    }
    const toolName = typeof parsed?.toolName === 'string' && parsed.toolName.trim() !== ''
      ? singleLine(parsed.toolName)
      : (singleLine(input.resource) || 'tool')
    const target = typeof parsed?.target === 'string' && parsed.target.trim() !== ''
      ? singleLine(parsed.target)
      : undefined
    const paramsPreview = typeof parsed?.paramsPreview === 'string' && parsed.paramsPreview.trim() !== ''
      ? parsed.paramsPreview.trim()
      : undefined
    const workspace = typeof parsed?.workspace === 'string' && parsed.workspace.trim() !== ''
      ? singleLine(parsed.workspace)
      : undefined
    const sessionId = typeof parsed?.sessionId === 'string' && parsed.sessionId.trim() !== ''
      ? singleLine(parsed.sessionId)
      : undefined
    const taintSources = Array.isArray(parsed?.taintSources)
      ? parsed.taintSources.filter((s): s is string => typeof s === 'string' && s.trim() !== '')
      : []
    const title = clipText(singleLine(input.summary) || `授权执行工具：${toolName}`, 180)
    const cleanReason = singleLine(input.reason)
    const summaryParts = [
      `工具 ${toolName}`,
      ...(target === undefined ? [] : [`目标 ${target}`]),
      ...(cleanReason !== '' ? [cleanReason] : []),
    ]
    const detailLines = [
      `工具：${toolName}`,
      ...(target === undefined ? [] : [`目标：${target}`]),
      ...(workspace === undefined ? [] : [`工作区：${workspace}`]),
      ...(sessionId === undefined ? [] : [`会话：${sessionId}`]),
      ...(taintSources.length === 0 ? [] : [`受污来源：${taintSources.join(', ')}`]),
      ...(paramsPreview === undefined ? (input.diffText ? [`内容：\n${input.diffText.trim()}`] : []) : [`参数摘要：${paramsPreview}`]),
      ...(input.expiresAt === null ? [] : [`有效期至：${new Date(input.expiresAt).toLocaleString()}`]),
    ]
    return Object.freeze({
      id: input.id,
      source: 'policy' as const,
      category: '高风险工具授权',
      title,
      summary: clipText(summaryParts.join(' · '), 580),
      detail: clipText(detailLines.join('\n'), 3_900),
      createdAt: input.createdAt,
      expiresAt: input.expiresAt,
      version: input.version,
      action: 'tool.execute',
      resource: clipText(singleLine(input.resource), 400),
    })
  }
  const category = policyCategoryLabel(input.action, input.resource, input.summary)
  const title = policyTitleLabel(category, input.summary, input.action, input.resource)
  const cleanReason = singleLine(input.reason)
  const cleanSummary = singleLine(input.summary)
  const summaryParts = [
    ...(cleanReason !== '' ? [cleanReason] : []),
    ...(cleanSummary !== '' && cleanSummary !== title ? [cleanSummary] : []),
  ]
  const summary = clipText(
    summaryParts.length > 0 ? summaryParts.join(' · ') : `动作：${singleLine(input.action) || '写入请求'}`,
    580,
  )
  const rawDetail = [input.diffText, input.deliveryText]
    .find(text => typeof text === 'string' && text.trim() !== '')
    ?.trim()
  const detailLines = [
    ...(cleanReason !== '' ? [`原因：${cleanReason}`] : []),
    `动作：${singleLine(input.action) || '未标注'}`,
    `资源：${singleLine(input.resource) || '未标注'}`,
    ...(rawDetail === undefined ? [] : [`变更内容：\n${rawDetail}`]),
  ]
  return Object.freeze({
    id: input.id,
    source: 'policy' as const,
    category: clipText(category, 80),
    title,
    summary,
    detail: clipText(detailLines.join('\n'), 3_900),
    createdAt: input.createdAt,
    expiresAt: input.expiresAt,
    version: input.version,
    action: clipText(singleLine(input.action), 200),
    resource: clipText(singleLine(input.resource), 400),
  })
}

export function presentRayKernelApprovalProposal(input: RayKernelApprovalPresentationInput): OwnerConsoleApprovalView {
  const category = kernelSectionCategory(input.section)
  const title = clipText(singleLine(input.summary) || `${category}变更 (${input.section})`, 180)
  const reason = singleLine(input.reason)
  const summary = clipText(reason !== '' ? `理由：${reason}` : `涉及分区：${singleLine(input.section) || 'kernel'}`, 580)
  const detail = clipText([
    `分区：${singleLine(input.section) || 'kernel'}`,
    `提案：${singleLine(input.summary)}`,
    ...(reason !== '' ? [`理由：${reason}`] : []),
  ].join('\n'), 3_900)
  return Object.freeze({
    id: input.proposalId,
    source: 'ray-kernel' as const,
    category: clipText(category, 80),
    title,
    summary,
    detail,
    createdAt: input.proposedAt,
    expiresAt: null,
  })
}
