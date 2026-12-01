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

function singleLine(value: string): string {
  return value.replace(/\s+/gu, ' ').trim()
}

function policyCategoryLabel(action: string, resource: string, summary: string): string {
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
