import {
  IMAGE_OFFLOAD_REQUIRED_CODE,
  LlmError,
  projectOffloadedImages,
  requiredImageOffload,
  type ContentBlock,
  type GenerateOptions,
  type RequestMessage,
  type ToolSchema,
} from '@deepseek-ai/dsh-llm'
import { DEFAULT_MAX_REQUEST_IMAGE_BYTES } from './config.js'

export const DSH_TOOL_CALL_PROTOCOL = 'dsh-tool-calls/v1'

const MAX_TOOL_RESULT_IMAGE_DESCRIPTION_CHARS = 640
const MAX_ATTACHMENT_ID_DESCRIPTION_CHARS = 192
const MAX_ATTACHMENT_MEDIA_TYPE_DESCRIPTION_CHARS = 48
const MAX_ATTACHMENT_NAME_DESCRIPTION_CHARS = 128

export const OFFLOADED_IMAGE_PLACEHOLDER =
  '[image omitted to keep the request within its image limit; older images are omitted first. If this image is still needed, read its file again when a path is available; otherwise ask the user to attach it again.]'
const ATTACHED_ACP_IMAGE_INSTRUCTION =
  ' Attached ACP image blocks follow this JSON request in 1-based order: each {"type":"image","index":N,...} entry in conversation or tool-result content corresponds to the Nth attached image.'

export type ImageAttachmentRef = Extract<ContentBlock, { type: 'image' }>['attachment']

export interface BuiltAcpPrompt {
  readonly prompt: string
  readonly imageRefs: readonly ImageAttachmentRef[]
}

export interface BuildPromptOptions {
  readonly allowImages?: boolean
  readonly maxRequestImageBytes?: number
}

export interface DelegatedToolCall {
  readonly name: string
  readonly arguments: string
}

interface TranscriptBlock {
  type: string
  text?: string
  index?: number
  mediaType?: string
  width?: number
  height?: number
  name?: string
  id?: string
  arguments?: string
  toolCallId?: string
  isError?: boolean
  content?: TranscriptBlock[]
}

interface TranscriptMessage {
  role: RequestMessage['role']
  content: TranscriptBlock[]
}

function boundedDescription(value: unknown, maxChars: number): string {
  const input = String(value)
  let output = ''
  let chars = 0
  for (const character of input) {
    if (chars >= maxChars - 1) return `${output}…`
    output += character
    chars += 1
  }
  return output
}

function boundedQuotedDescription(value: unknown, maxEncodedChars: number): string {
  const input = String(value)
  let output = ''
  for (const character of input) {
    // Encode controls and delimiters exactly as JSON would, without first
    // materializing an unbounded copy of an attacker-controlled metadata field.
    const encoded = JSON.stringify(character).slice(1, -1)
    if (output.length + encoded.length > maxEncodedChars) return `"${output}…"`
    output += encoded
  }
  return `"${output}"`
}

function imageAttachmentDescription(
  block: Extract<ContentBlock, { type: 'image' }>,
  prefix: string,
): string {
  const attachment = block.attachment
  const fields = [
    `attachmentId=${boundedQuotedDescription(attachment.attachmentId, MAX_ATTACHMENT_ID_DESCRIPTION_CHARS)}`,
    `mediaType=${boundedQuotedDescription(attachment.mediaType, MAX_ATTACHMENT_MEDIA_TYPE_DESCRIPTION_CHARS)}`,
    `bytes=${boundedDescription(attachment.bytes, 32)}`,
    `width=${boundedDescription(attachment.width, 32)}`,
    `height=${boundedDescription(attachment.height, 32)}`,
    ...(attachment.name === undefined
      ? []
      : [`name=${boundedQuotedDescription(attachment.name, MAX_ATTACHMENT_NAME_DESCRIPTION_CHARS)}`]),
  ]
  return boundedDescription(
    `[${prefix}; ${fields.join('; ')}]`,
    MAX_TOOL_RESULT_IMAGE_DESCRIPTION_CHARS,
  )
}

function imageDescriptorBlock(index: number, attachment: ImageAttachmentRef): TranscriptBlock {
  return {
    type: 'image',
    index,
    mediaType: boundedDescription(attachment.mediaType, MAX_ATTACHMENT_MEDIA_TYPE_DESCRIPTION_CHARS),
    width: attachment.width,
    height: attachment.height,
    ...(attachment.name === undefined
      ? {}
      : { name: boundedDescription(attachment.name, MAX_ATTACHMENT_NAME_DESCRIPTION_CHARS) }),
  }
}

type ImageSerializationMode = 'text-only' | 'images' | 'compaction'

function serializeBlock(
  block: ContentBlock,
  agentLabel: string,
  role: RequestMessage['role'],
  mode: ImageSerializationMode,
  imageRefs: ImageAttachmentRef[],
): TranscriptBlock {
  switch (block.type) {
    case 'text':
      return { type: 'text', text: block.text }
    case 'reasoning':
      return { type: 'reasoning-omitted' }
    case 'tool-call':
      return { type: 'tool-call', id: block.id, name: block.name, arguments: block.arguments }
    case 'image':
      if (mode === 'compaction') {
        if (role === 'user' || role === 'tool') {
          return { type: 'text', text: imageAttachmentDescription(block, 'DSH image attachment in history') }
        }
        throw new Error(`${agentLabel} ACP provider cannot serialize image in a ${role} message`)
      }
      if (mode === 'images') {
        if (role === 'user' || role === 'tool') {
          imageRefs.push(block.attachment)
          return imageDescriptorBlock(imageRefs.length, block.attachment)
        }
        throw new Error(`${agentLabel} ACP provider cannot serialize image in a ${role} message`)
      }
      if (role === 'tool') {
        return {
          type: 'text',
          text: imageAttachmentDescription(block, 'DSH image attachment omitted by text-only backend'),
        }
      }
      throw new Error(`${agentLabel} ACP provider currently accepts text-only DSH requests`)
    default:
      throw new Error(`${agentLabel} ACP provider does not support content block type: ${String((block as { type?: unknown }).type)}`)
  }
}

function serializeMessage(
  message: RequestMessage,
  agentLabel: string,
  mode: ImageSerializationMode,
  imageRefs: ImageAttachmentRef[],
): TranscriptMessage {
  if (message.role === 'tool') {
    return {
      role: 'tool',
      content: [{
        type: 'tool-result',
        toolCallId: message.toolCallId,
        ...(message.isError === undefined ? {} : { isError: message.isError }),
        content: message.content.map(block => serializeBlock(block, agentLabel, 'tool', mode, imageRefs)),
      }],
    }
  }
  if (message.role === 'user' && message.source?.kind === 'tool') {
    throw new Error(`${agentLabel} ACP provider received a tool result in a user message`)
  }
  return {
    role: message.role,
    content: message.content.map(block => serializeBlock(block, agentLabel, message.role, mode, imageRefs)),
  }
}

const COMPACTION_TEXT_BLOCK_MAX_BYTES = 8_192
const COMPACTION_TEXT_TRUNCATION_SUFFIX = '…[truncated for compaction]'
const COMPACTION_OMISSION_MARKER: TranscriptMessage = {
  role: 'user',
  content: [{
    type: 'text',
    text: '[Earlier conversation messages omitted to fit local ACP prompt byte limit during compaction.]',
  }],
}

const COMPACTED_TOOL_DESCRIPTION_MAX_CHARS = 160
const COMPACTED_PARAM_DESCRIPTION_MAX_CHARS = 80
const TIGHT_TOOL_DESCRIPTION_MAX_CHARS = 80
const LARGE_TOOL_CATALOG_BYTES_THRESHOLD = 24_576
const PROMPT_COMPACT_PRESSURE_RATIO = 0.65
const NON_STRUCTURAL_SCHEMA_KEYS = new Set(['$schema', '$id', '$comment', 'title', 'examples'])

const EARLIER_TOOL_RESULT_TRUNCATION_SUFFIX =
  '…[earlier tool output truncated to fit local ACP prompt byte limit; re-read specific line range if needed]'
const EARLIER_TOOL_RESULT_BYTE_CAPS = [2_048, 1_024, 512, 256, 0] as const

export interface ToolSchemaCompactionPolicy {
  readonly toolDescriptionMaxChars: number
  readonly paramDescriptionMaxChars: number
  readonly stripParamDescriptionsFromDepth: number
}

export const DEFAULT_TOOL_SCHEMA_COMPACTION: ToolSchemaCompactionPolicy = {
  toolDescriptionMaxChars: COMPACTED_TOOL_DESCRIPTION_MAX_CHARS,
  paramDescriptionMaxChars: COMPACTED_PARAM_DESCRIPTION_MAX_CHARS,
  stripParamDescriptionsFromDepth: 2,
}

export const TIGHT_TOOL_SCHEMA_COMPACTION: ToolSchemaCompactionPolicy = {
  toolDescriptionMaxChars: TIGHT_TOOL_DESCRIPTION_MAX_CHARS,
  paramDescriptionMaxChars: 0,
  stripParamDescriptionsFromDepth: 1,
}

export const ULTRA_TIGHT_TOOL_SCHEMA_COMPACTION: ToolSchemaCompactionPolicy = {
  toolDescriptionMaxChars: 0,
  paramDescriptionMaxChars: 0,
  stripParamDescriptionsFromDepth: 1,
}

function compactDescription(value: unknown, maxChars: number): string {
  if (typeof value !== 'string' || maxChars <= 0) return ''
  const normalized = value.replace(/\s+/gu, ' ').trim()
  if (normalized.length === 0) return ''
  let codePoints = 0
  for (const _character of normalized) {
    codePoints += 1
    if (codePoints > maxChars) return boundedDescription(normalized, maxChars)
  }
  return normalized
}

function compactSchemaNode(
  node: unknown,
  depth: number,
  policy: ToolSchemaCompactionPolicy,
): unknown {
  if (Array.isArray(node)) {
    return node.map(item => compactSchemaNode(item, depth, policy))
  }
  if (!isRecord(node)) return node

  const result: Record<string, unknown> = {}
  for (const [key, value] of Object.entries(node)) {
    if (NON_STRUCTURAL_SCHEMA_KEYS.has(key)) continue
    if (key === 'description') {
      // Root `parameters.description` duplicates `tool.description`, and deep sub-descriptions
      // bloat large tool catalogs without changing argument schema validation.
      if (depth === 0 || depth >= policy.stripParamDescriptionsFromDepth) continue
      const summary = compactDescription(value, policy.paramDescriptionMaxChars)
      if (summary.length > 0) result[key] = summary
      continue
    }
    if (key === 'properties' && isRecord(value)) {
      const properties: Record<string, unknown> = {}
      for (const [propName, propSchema] of Object.entries(value)) {
        properties[propName] = compactSchemaNode(propSchema, depth + 1, policy)
      }
      result[key] = properties
      continue
    }
    if (key === 'items') {
      result[key] = compactSchemaNode(value, depth + 1, policy)
      continue
    }
    if ((key === 'anyOf' || key === 'oneOf' || key === 'allOf') && Array.isArray(value)) {
      result[key] = value.map(branch => compactSchemaNode(branch, depth + 1, policy))
      continue
    }
    if ((key === 'not' || key === 'if' || key === 'then' || key === 'else' || key === 'propertyNames')
      && isRecord(value)) {
      result[key] = compactSchemaNode(value, depth + 1, policy)
      continue
    }
    if ((key === '$defs' || key === 'definitions' || key === 'patternProperties' || key === 'dependentSchemas')
      && isRecord(value)) {
      const defs: Record<string, unknown> = {}
      for (const [defName, defSchema] of Object.entries(value)) {
        defs[defName] = compactSchemaNode(defSchema, depth + 1, policy)
      }
      result[key] = defs
      continue
    }
    if (key === 'additionalProperties' && isRecord(value)) {
      result[key] = compactSchemaNode(value, depth + 1, policy)
      continue
    }
    result[key] = value
  }
  return result
}

export function projectAvailableTools(
  tools: readonly ToolSchema[],
  policy: ToolSchemaCompactionPolicy,
): Array<Record<string, unknown>> {
  return tools.map((tool) => {
    const description = compactDescription(tool.description, policy.toolDescriptionMaxChars)
    return {
      ...(tool.deferLoading === undefined ? {} : { deferLoading: tool.deferLoading }),
      name: tool.name,
      ...(description.length === 0 ? {} : { description }),
      parameters: compactSchemaNode(tool.parameters, 0, policy),
    }
  })
}

function isRecord(value: unknown): value is Record<string, unknown> {
  return value !== null && typeof value === 'object' && !Array.isArray(value)
}

function safeCodeUnitBoundary(text: string, index: number): number {
  if (index <= 0) return 0
  if (index >= text.length) return text.length
  const prev = text.charCodeAt(index - 1)
  const curr = text.charCodeAt(index)
  if (prev >= 0xd800 && prev <= 0xdbff && curr >= 0xdc00 && curr <= 0xdfff) {
    return index - 1
  }
  return index
}

export function sliceUtf8Bounded(text: string, maxBytes: number): string {
  if (maxBytes <= 0 || text.length === 0) return ''
  if (Buffer.byteLength(text, 'utf8') <= maxBytes) return text
  let low = 0
  let high = text.length
  while (low < high) {
    const rawMid = (low + high + 1) >>> 1
    const mid = safeCodeUnitBoundary(text, rawMid)
    if (mid <= low) {
      const candidate = safeCodeUnitBoundary(text, high)
      if (candidate > low && Buffer.byteLength(text.slice(0, candidate), 'utf8') <= maxBytes) {
        low = candidate
      }
      break
    }
    if (Buffer.byteLength(text.slice(0, mid), 'utf8') <= maxBytes) {
      low = mid
    } else {
      high = mid - 1
    }
  }
  return text.slice(0, safeCodeUnitBoundary(text, low))
}

function isRuntimeContextSnapshot(message: RequestMessage): boolean {
  if (message.role !== 'user' || !isRecord(message.source)) return false
  const source = message.source as { kind?: unknown; form?: unknown }
  return source.kind === 'runtime-context' && source.form === 'snapshot'
}

interface SkillCatalogEntry {
  readonly name: string
  readonly description: string
}

interface SkillCatalogSource {
  readonly update?: unknown
  readonly entries: readonly SkillCatalogEntry[]
}

const SKILL_CATALOG_COMPACTION_CHAR_CAPS = [120, 60, 0] as const

function skillCatalogSource(message: RequestMessage): SkillCatalogSource | undefined {
  if (message.role !== 'user' || !isRecord(message.source)) return undefined
  const source = message.source as { kind?: unknown; form?: unknown; update?: unknown; entries?: unknown }
  if (source.kind !== 'skill-catalog' || source.form !== 'catalog' || !Array.isArray(source.entries)) {
    return undefined
  }
  for (const entry of source.entries) {
    if (!isRecord(entry)) return undefined
    const fields = entry as { name?: unknown; description?: unknown }
    if (typeof fields.name !== 'string' || fields.name.length === 0 || typeof fields.description !== 'string') {
      return undefined
    }
  }
  return source as SkillCatalogSource
}

function compactSkillCatalogText(source: SkillCatalogSource, maxDescChars: number): string {
  const header = source.update === true
    ? 'The available skill catalog changed. This complete catalog replaces every earlier available-skills list in this session:'
    : 'A skill is a reusable set of task-specific instructions. The following skills are available in this session:'
  const rows = source.entries.map(entry => {
    if (maxDescChars <= 0) return '- `' + entry.name + '`'
    const summary = compactDescription(entry.description, maxDescChars)
    return summary.length > 0 ? '- `' + entry.name + '`: ' + summary : '- `' + entry.name + '`'
  })
  return [
    '<system-reminder>',
    header,
    '',
    '<available_skills>',
    ...rows,
    '</available_skills>',
    '',
    'Use only listed names via the `skill` tool when a task matches a skill.',
    '</system-reminder>',
  ].join('\n')
}

const PTC_SDK_BLOCK_PATTERN = /(Program-only SDK bindings:\n\n```ts\n)([\s\S]*?)(\n```)/u

export function compactPtcSystemPromptText(text: string, aggressive: boolean): string {
  const match = PTC_SDK_BLOCK_PATTERN.exec(text)
  if (match === null) return text
  const [full, prefix, tsBlock, suffix] = match
  let compacted = tsBlock!
    // Strip JSDoc comments inside the generated SDK declarations while preserving
    // every tool name and parameter type signature.
    .replace(/^[ \t]*\/\*\*[\s\S]*?\*\/[ \t]*\n?/gmu, '')
    .replace(/\n{2,}/gu, '\n')
  if (aggressive) {
    // Under severe prompt byte pressure (e.g. Antigravity's 180 KiB cap with 80+ PTC tools),
    // collapse verbose ToolOutputMap return-type expansions while keeping ToolArgsMap intact.
    const outIdx = compacted.indexOf('interface ToolOutputMap')
    const declIdx = outIdx >= 0 ? compacted.indexOf('type ToolName =', outIdx) : -1
    if (outIdx >= 0 && declIdx > outIdx) {
      compacted = compacted.slice(0, outIdx) + 'interface ToolOutputMap { [K in keyof ToolArgsMap]: unknown }\n' + compacted.slice(declIdx)
    }
    compacted = compacted.replace(/^[ \t]+/gmu, '').replace(/\n+/gu, '\n')
  }
  const replacement = `${prefix}${compacted}${suffix}`
  if (Buffer.byteLength(replacement, 'utf8') >= Buffer.byteLength(full, 'utf8')) return text
  return `${text.slice(0, match.index)}${replacement}${text.slice(match.index + full.length)}`
}

function compactSystemPromptInRequest(
  request: SerializedPromptRequest,
  aggressive: boolean,
): SerializedPromptRequest {
  let changed = false
  const nextSystem = typeof request.system === 'string'
    ? compactPtcSystemPromptText(request.system, aggressive)
    : request.system
  if (nextSystem !== request.system) changed = true
  const nextConversation = request.conversation.map(message => {
    if (message.role !== 'system') return message
    let msgChanged = false
    const nextContent = message.content.map(block => {
      if (block.type !== 'text' || typeof block.text !== 'string') return block
      const nextText = compactPtcSystemPromptText(block.text, aggressive)
      if (nextText === block.text) return block
      msgChanged = true
      return { ...block, text: nextText }
    })
    if (!msgChanged) return message
    changed = true
    return { ...message, content: nextContent }
  })
  return changed ? { ...request, system: nextSystem, conversation: nextConversation } : request
}

function compactSkillCatalogsInRequest(
  request: SerializedPromptRequest,
  catalogByIndex: ReadonlyMap<number, SkillCatalogSource>,
  maxDescChars: number,
): SerializedPromptRequest {
  if (catalogByIndex.size === 0) return request
  let changed = false
  const nextConversation = request.conversation.map((message, index) => {
    const source = catalogByIndex.get(index)
    if (source === undefined) return message
    const compactText = compactSkillCatalogText(source, maxDescChars)
    const existingText = message.content.find(b => b.type === 'text')?.text
    if (existingText !== undefined && Buffer.byteLength(compactText, 'utf8') >= Buffer.byteLength(existingText, 'utf8')) {
      return message
    }
    changed = true
    return { ...message, content: [{ type: 'text', text: compactText }] }
  })
  return changed ? { ...request, conversation: nextConversation } : request
}

function isStatusMeterMessage(message: RequestMessage): boolean {
  return message.role === 'user' && (message.source as { kind?: unknown } | undefined)?.kind === 'ray-status-meter'
}

function isTimeContextSnapshot(message: RequestMessage): boolean {
  if (message.role !== 'user' || !isRecord(message.source)) return false
  const source = message.source as { kind?: unknown; form?: unknown }
  return source.kind === 'time-context' && source.form === 'snapshot'
}

function isEpisodicRecallMessage(message: RequestMessage): boolean {
  if (message.role !== 'user' || !isRecord(message.source)) return false
  const source = message.source as { kind?: unknown; form?: unknown }
  return source.kind === 'ray-episodic' && source.form === 'recall'
}

/**
 * Each ACP invocation runs in a fresh stateless process without cross-step KV cache, so drop
 * superseded `runtime-context` snapshots, `time-context` snapshots, `ray-episodic` auto-recall
 * snapshots, replaced `skill-catalog` messages, and empty/superseded `ray-status-meter` tombstones
 * before serializing.
 */
export function effectiveMessages(messages: readonly RequestMessage[]): readonly RequestMessage[] {
  let newestRuntimeContext = -1
  let newestCatalog = -1
  let newestStatusMeter = -1
  let newestTimeContext = -1
  let newestEpisodicRecall = -1
  let hasStatusMeter = false
  for (let index = messages.length - 1; index >= 0; index -= 1) {
    const message = messages[index]!
    if (newestRuntimeContext < 0 && isRuntimeContextSnapshot(message)) {
      newestRuntimeContext = index
    }
    if (newestCatalog < 0 && skillCatalogSource(message) !== undefined) {
      newestCatalog = index
    }
    if (newestTimeContext < 0 && isTimeContextSnapshot(message)) {
      newestTimeContext = index
    }
    if (newestEpisodicRecall < 0 && isEpisodicRecallMessage(message)) {
      newestEpisodicRecall = index
    }
    if (isStatusMeterMessage(message)) {
      hasStatusMeter = true
      if (newestStatusMeter < 0 && message.content.length > 0) {
        newestStatusMeter = index
      }
    }
  }
  const dropOlderCatalogs = newestCatalog >= 0 && skillCatalogSource(messages[newestCatalog]!)?.update === true
  if (
    newestRuntimeContext < 0
    && !dropOlderCatalogs
    && !hasStatusMeter
    && newestTimeContext < 0
    && newestEpisodicRecall < 0
  ) {
    return messages
  }
  return messages.filter((message, index) => {
    if (newestRuntimeContext >= 0 && index < newestRuntimeContext && isRuntimeContextSnapshot(message)) {
      return false
    }
    if (dropOlderCatalogs && index !== newestCatalog && skillCatalogSource(message) !== undefined) {
      return false
    }
    if (newestTimeContext >= 0 && index < newestTimeContext && isTimeContextSnapshot(message)) {
      return false
    }
    if (newestEpisodicRecall >= 0 && index < newestEpisodicRecall && isEpisodicRecallMessage(message)) {
      return false
    }
    if (isStatusMeterMessage(message)) {
      return message.content.length > 0 && index === newestStatusMeter
    }
    return true
  })
}

function boundTranscriptBlock(block: TranscriptBlock): TranscriptBlock {
  if (block.type === 'text' && typeof block.text === 'string') {
    if (Buffer.byteLength(block.text, 'utf8') <= COMPACTION_TEXT_BLOCK_MAX_BYTES) return block
    return {
      ...block,
      text: `${sliceUtf8Bounded(block.text, COMPACTION_TEXT_BLOCK_MAX_BYTES)}${COMPACTION_TEXT_TRUNCATION_SUFFIX}`,
    }
  }
  if (block.type === 'tool-result' && Array.isArray(block.content)) {
    return { ...block, content: block.content.map(boundTranscriptBlock) }
  }
  return block
}

interface SerializedPromptRequest {
  protocol: string
  instruction: string
  constraints: Record<string, unknown>
  system: string | null
  conversation: TranscriptMessage[]
}

function renderPrompt(request: SerializedPromptRequest): string {
  return `Act as a text model backend for DeepSeek Harness. The JSON request follows.\n${JSON.stringify(request)}`
}

function boundCompactionConversation(
  request: SerializedPromptRequest,
  maxPromptBytes: number,
): string | undefined {
  const { conversation } = request
  if (conversation.length < 2) return undefined
  const head = conversation[0]?.role === 'system' ? [conversation[0]] : []
  const directive = conversation.at(-1)!
  const body = conversation.slice(head.length, -1)
  if (body.length === 0) return undefined

  const boundedBody: TranscriptMessage[] = body.map(message => ({
    ...message,
    content: message.content.map(boundTranscriptBlock),
  }))
  const pass1Prompt = renderPrompt({ ...request, conversation: [...head, ...boundedBody, directive] })
  if (Buffer.byteLength(pass1Prompt, 'utf8') <= maxPromptBytes) return pass1Prompt

  const minimalPrompt = renderPrompt({ ...request, conversation: [...head, COMPACTION_OMISSION_MARKER, directive] })
  if (Buffer.byteLength(minimalPrompt, 'utf8') > maxPromptBytes) return undefined

  let low = 1
  let high = boundedBody.length
  let bestPrompt = minimalPrompt
  while (low <= high) {
    const mid = (low + high) >>> 1
    const candidate = renderPrompt({
      ...request,
      conversation: [...head, COMPACTION_OMISSION_MARKER, ...boundedBody.slice(mid), directive],
    })
    if (Buffer.byteLength(candidate, 'utf8') <= maxPromptBytes) {
      bestPrompt = candidate
      high = mid - 1
    } else {
      low = mid + 1
    }
  }
  return bestPrompt
}

function boundEarlierToolResultBlock(block: TranscriptBlock, maxBytes: number): TranscriptBlock {
  if (block.type === 'text' && typeof block.text === 'string') {
    const originalBytes = Buffer.byteLength(block.text, 'utf8')
    if (originalBytes <= maxBytes) return block
    const truncated = `${sliceUtf8Bounded(block.text, maxBytes)}${EARLIER_TOOL_RESULT_TRUNCATION_SUFFIX}`
    if (Buffer.byteLength(truncated, 'utf8') >= originalBytes) return block
    return { ...block, text: truncated }
  }
  if (block.type === 'tool-result' && Array.isArray(block.content)) {
    return { ...block, content: block.content.map(child => boundEarlierToolResultBlock(child, maxBytes)) }
  }
  return block
}

function boundEarlierToolResults(
  request: SerializedPromptRequest,
  maxPromptBytes: number,
): string | undefined {
  const { conversation } = request
  let lastAssistantIdx = -1
  let lastToolIdx = -1
  for (let index = conversation.length - 1; index >= 0; index -= 1) {
    const role = conversation[index]?.role
    if (lastToolIdx < 0 && role === 'tool') lastToolIdx = index
    if (lastAssistantIdx < 0 && role === 'assistant') lastAssistantIdx = index
    if (lastToolIdx >= 0 && lastAssistantIdx >= 0) break
  }
  if (lastToolIdx < 0) return undefined

  let latestBatchStart = lastToolIdx
  while (latestBatchStart > 0 && conversation[latestBatchStart - 1]?.role === 'tool') {
    latestBatchStart -= 1
  }

  const candidateLimits: number[] = []
  if (latestBatchStart > 0 && conversation.slice(0, latestBatchStart).some(message => message.role === 'tool')) {
    candidateLimits.push(latestBatchStart)
  }
  // If the assistant already responded after the last tool result, there is no pending
  // trailing tool batch, so all historical tool results are eligible when earlier batches alone fail.
  if (lastToolIdx < lastAssistantIdx) {
    candidateLimits.push(lastToolIdx + 1)
  }

  for (const boundExclusiveEnd of candidateLimits) {
    for (const byteCap of EARLIER_TOOL_RESULT_BYTE_CAPS) {
      const boundedConversation = conversation.map((message, index) => (
        message.role === 'tool' && index < boundExclusiveEnd
          ? { ...message, content: message.content.map(block => boundEarlierToolResultBlock(block, byteCap)) }
          : message
      ))
      const candidate = renderPrompt({ ...request, conversation: boundedConversation })
      if (Buffer.byteLength(candidate, 'utf8') <= maxPromptBytes) return candidate
    }
  }
  return undefined
}

function buildToolConstraints(
  tools: readonly ToolSchema[],
  purpose: GenerateOptions['purpose'],
  policy: ToolSchemaCompactionPolicy,
): Record<string, unknown> {
  if (purpose === 'compaction') {
    return { available: tools.map(tool => ({ name: tool.name })) }
  }
  if (tools.length === 0) {
    return { available: [] }
  }
  return {
    responseProtocol: DSH_TOOL_CALL_PROTOCOL,
    responseFormat: {
      protocol: DSH_TOOL_CALL_PROTOCOL,
      calls: [{ name: '<exact available tool name>', arguments: { '<parameter name>': '<value matching that parameter schema>' } }],
    },
    available: projectAvailableTools(tools, policy),
  }
}

/** Serialize one provider-neutral DSH call into a stateless ACP turn and collect ordered image references. */
export function buildPromptPayload(
  options: GenerateOptions,
  maxPromptBytes: number,
  agentLabel = 'TraeX',
  promptOptions?: BuildPromptOptions,
): BuiltAcpPrompt {
  const isCompaction = options.purpose === 'compaction'
  const mode: ImageSerializationMode = isCompaction
    ? 'compaction'
    : (promptOptions?.allowImages === true ? 'images' : 'text-only')

  if (mode === 'images') {
    const maxRequestImageBytes = promptOptions?.maxRequestImageBytes ?? DEFAULT_MAX_REQUEST_IMAGE_BYTES
    const offloadImages = requiredImageOffload(
      options.messages,
      { maxBytes: maxRequestImageBytes, representation: 'raw' },
      block => block.attachment.bytes,
    )
    if (offloadImages > 0) {
      throw LlmError.fromFailure({
        message: `${agentLabel} ACP provider requires older images to be offloaded`,
        code: IMAGE_OFFLOAD_REQUIRED_CODE,
        offloadImages,
      })
    }
  }

  const projectedMessages = projectOffloadedImages(options.messages, () => OFFLOADED_IMAGE_PLACEHOLDER)
  const imageRefs: ImageAttachmentRef[] = []
  const effective = effectiveMessages(projectedMessages)
  const skillCatalogByIndex = new Map<number, SkillCatalogSource>()
  const conversation = effective.map((message, index) => {
    const catalog = skillCatalogSource(message)
    if (catalog !== undefined) skillCatalogByIndex.set(index, catalog)
    return serializeMessage(message, agentLabel, mode, imageRefs)
  })

  const tools = options.tools ?? []
  const planGuard = agentLabel === 'Antigravity'
    ? ' Do not enter or use plan mode and never invoke exit_plan_mode, ask_question, subagents, or swarms; produce the complete response directly in this single turn.'
    : ''
  const imageAttachmentNote = imageRefs.length > 0 ? ATTACHED_ACP_IMAGE_INSTRUCTION : ''
  const baseInstruction = isCompaction
    ? 'Produce only the requested compaction checkpoint as normal assistant text. Do not request or invoke any tool, and do not emit a DSH tool-call JSON envelope. Tool schemas remain present only so the host can verify that this auxiliary request is an exact projection of the active Agent Loop request.'
    : tools.length === 0
    ? `Continue the conversation as the assistant within the DSH system and user instructions in this request. Return only the next assistant response. Do not modify files or execute commands inside ${agentLabel}.`
    : `Continue the conversation as the assistant within the DSH system and user instructions in this request. Do not modify files or execute commands inside ${agentLabel} and do not invoke ${agentLabel}-native tools; they are unavailable in this backend session. Tools can only be used through DSH. Declared tools describe availability, not authorization: follow the applicable DSH system, user, policy, and prior tool-result constraints before requesting one. If a tool action was rejected or denied by the user, by policy, or because authorization is absent, do not retry it, bypass the rejection, or substitute an equivalent action unless a later authorized user or system instruction explicitly permits it. You may correct invalid arguments through authorized read-only discovery when the tool result recommends it. You may continue independent permitted work, or honestly report that the requested work is blocked; do not claim completion for work that did not occur. When an authorized tool call is needed, request it now instead of merely describing future work: return exactly one JSON object matching constraints.tools.responseFormat. Each call.arguments value must be a JSON object matching that tool's parameter schema, never a JSON-encoded string. Ensure valid RFC 8259 JSON escaping inside all string values (for example, escape every literal backslash as \\\\). The first output character must be { and the last must be }; do not add a preamble, progress update, explanation, Markdown fence, or any other text before or after the object. Otherwise, return only the next assistant response as normal text.`
  const buildRequest = (policy: ToolSchemaCompactionPolicy): SerializedPromptRequest => ({
    protocol: 'dsh-traex-acp-provider/v1',
    instruction: `${baseInstruction}${planGuard}${imageAttachmentNote}`,
    constraints: {
      tools: buildToolConstraints(tools, options.purpose, policy),
      stop: options.stop ?? null,
      maxTokens: options.maxTokens ?? null,
      temperature: options.temperature ?? null,
      reasoningEffort: options.reasoningEffort ?? null,
      purpose: options.purpose ?? null,
    },
    system: options.system ?? null,
    conversation,
  })

  let request = buildRequest(DEFAULT_TOOL_SCHEMA_COMPACTION)
  let prompt = renderPrompt(request)
  let size = Buffer.byteLength(prompt, 'utf8')

  if (!isCompaction && tools.length > 0) {
    const available = (request.constraints.tools as { available?: unknown }).available
    const availableBytes = Buffer.byteLength(JSON.stringify(available), 'utf8')
    if (availableBytes > LARGE_TOOL_CATALOG_BYTES_THRESHOLD
      || size > Math.floor(maxPromptBytes * PROMPT_COMPACT_PRESSURE_RATIO)) {
      request = {
        ...request,
        constraints: {
          ...request.constraints,
          tools: buildToolConstraints(tools, options.purpose, TIGHT_TOOL_SCHEMA_COMPACTION),
        },
      }
      prompt = renderPrompt(request)
      size = Buffer.byteLength(prompt, 'utf8')
    }
  }

  if (size <= maxPromptBytes) return { prompt, imageRefs }

  // Progressive structural compaction for oversized PTC SDK declarations & skill catalogs
  // (common on Antigravity's 180 KiB cap when PTC embeds 80+ tool declarations + 120+ skills).
  // Preserves all tool names/argument schemas and all skill names; never mutates user prose.
  const applyRequest = (candidate: SerializedPromptRequest): boolean => {
    if (candidate === request) return false
    request = candidate
    prompt = renderPrompt(request)
    size = Buffer.byteLength(prompt, 'utf8')
    return size <= maxPromptBytes
  }

  if (applyRequest(compactSystemPromptInRequest(request, false))) return { prompt, imageRefs }
  if (skillCatalogByIndex.size > 0) {
    for (const maxDescChars of SKILL_CATALOG_COMPACTION_CHAR_CAPS) {
      if (applyRequest(compactSkillCatalogsInRequest(request, skillCatalogByIndex, maxDescChars))) {
        return { prompt, imageRefs }
      }
    }
  }
  if (applyRequest(compactSystemPromptInRequest(request, true))) return { prompt, imageRefs }

  if (isCompaction) {
    const bounded = boundCompactionConversation(request, maxPromptBytes)
    if (bounded !== undefined) return { prompt: bounded, imageRefs }
  } else {
    const bounded = boundEarlierToolResults(request, maxPromptBytes)
    if (bounded !== undefined) return { prompt: bounded, imageRefs }
    if (tools.length > 0) {
      // Last structural pass before failing closed: strip tool prose descriptions while
      // preserving every tool name and structural JSON Schema parameter constraint.
      if (applyRequest({
        ...request,
        constraints: {
          ...request.constraints,
          tools: buildToolConstraints(tools, options.purpose, ULTRA_TIGHT_TOOL_SCHEMA_COMPACTION),
        },
      })) {
        return { prompt, imageRefs }
      }
      const boundedUltraTight = boundEarlierToolResults(request, maxPromptBytes)
      if (boundedUltraTight !== undefined) return { prompt: boundedUltraTight, imageRefs }
    }
  }

  throw new Error(
    `serialized DSH request is ${size} bytes; configured limit is ${maxPromptBytes}. `
    + 'Raise `maxPromptBytes` (or `agyMaxPromptBytes` within Antigravity\'s 190000-byte input cap) or compact the conversation.',
    { cause: 'prompt-limit' },
  )
}

/** Serialize one provider-neutral DSH call into a stateless ACP turn. */
export function buildPrompt(
  options: GenerateOptions,
  maxPromptBytes: number,
  agentLabel = 'TraeX',
): string {
  return buildPromptPayload(options, maxPromptBytes, agentLabel, { allowImages: false }).prompt
}

const HEX_4_PATTERN = /^[0-9a-fA-F]{4}$/u
const MAX_PROTOCOL_KEY_CHARS = 8
const MAX_PROTOCOL_VALUE_SCAN_CHARS = 32
const OPENING_JSON_FENCE_SUFFIX = /```(?:json)?[ \t]*\r?\n\s*$/iu

function isValidSimpleJsonEscape(ch: string): boolean {
  return ch === '"' || ch === '\\' || ch === '/' || ch === 'b' || ch === 'f' || ch === 'n' || ch === 'r' || ch === 't'
}

/**
 * Deterministically escape invalid RFC 8259 backslash sequences inside JSON string literals
 * (for example `\{`, `\}`, `\d`, `\s`, `\.`, `\'`, or malformed `\u` inside embedded shell/Python
 * regexes). Valid JSON escapes (`\"`, `\\`, `\/`, `\b`, `\f`, `\n`, `\r`, `\t`, `\uXXXX`),
 * string boundaries, and non-string tokens are preserved verbatim.
 */
function repairInvalidJsonEscapes(input: string): string {
  const parts: string[] = []
  let lastCopied = 0
  let inString = false
  for (let index = 0; index < input.length; index += 1) {
    const ch = input[index]!
    if (!inString) {
      if (ch === '"') inString = true
      continue
    }
    if (ch === '"') {
      inString = false
      continue
    }
    if (ch === '\\') {
      if (index + 1 >= input.length) continue
      const next = input[index + 1]!
      if (isValidSimpleJsonEscape(next)) {
        index += 1
        continue
      }
      if (next === 'u' && index + 5 < input.length && HEX_4_PATTERN.test(input.slice(index + 2, index + 6))) {
        index += 5
        continue
      }
      if (next.charCodeAt(0) < 0x20) continue
      parts.push(input.slice(lastCopied, index), '\\')
      lastCopied = index
      index += 1
    }
  }
  if (parts.length === 0) return input
  parts.push(input.slice(lastCopied))
  return parts.join('')
}

function parseJsonCandidate(raw: string): { readonly ok: true; readonly value: unknown } | { readonly ok: false } {
  try {
    return { ok: true, value: JSON.parse(raw) as unknown }
  } catch {
    const repaired = repairInvalidJsonEscapes(raw)
    if (repaired === raw) return { ok: false }
    try {
      return { ok: true, value: JSON.parse(repaired) as unknown }
    } catch {
      return { ok: false }
    }
  }
}

interface JsonStringToken {
  readonly decoded: string
  readonly end: number
  readonly closed: boolean
  readonly overflowed: boolean
}

function decodeJsonEscape(
  text: string,
  backslashIndex: number,
): { readonly char: string; readonly next: number } | undefined {
  const escape = text[backslashIndex + 1]
  if (escape === undefined) return undefined
  if (escape === 'u') {
    const hex = text.slice(backslashIndex + 2, backslashIndex + 6)
    if (!HEX_4_PATTERN.test(hex)) return undefined
    return { char: String.fromCharCode(Number.parseInt(hex, 16)), next: backslashIndex + 6 }
  }
  switch (escape) {
    case '"': return { char: '"', next: backslashIndex + 2 }
    case '\\': return { char: '\\', next: backslashIndex + 2 }
    case '/': return { char: '/', next: backslashIndex + 2 }
    case 'b': return { char: '\b', next: backslashIndex + 2 }
    case 'f': return { char: '\f', next: backslashIndex + 2 }
    case 'n': return { char: '\n', next: backslashIndex + 2 }
    case 'r': return { char: '\r', next: backslashIndex + 2 }
    case 't': return { char: '\t', next: backslashIndex + 2 }
    default: return undefined
  }
}

function readBoundedJsonString(
  text: string,
  quoteStart: number,
  maxDecodedChars: number,
  allowPrefixOverflow: boolean,
): JsonStringToken | undefined {
  if (text[quoteStart] !== '"') return undefined
  let decoded = ''
  let index = quoteStart + 1
  while (index < text.length) {
    const ch = text[index]!
    if (ch === '"') {
      return { decoded, end: index + 1, closed: true, overflowed: false }
    }
    if (ch === '\n' || ch === '\r') {
      return allowPrefixOverflow && decoded.length > 0
        ? { decoded, end: index, closed: false, overflowed: false }
        : undefined
    }
    if (decoded.length >= maxDecodedChars) {
      return allowPrefixOverflow
        ? { decoded, end: index, closed: false, overflowed: true }
        : undefined
    }
    if (ch === '\\') {
      const esc = decodeJsonEscape(text, index)
      if (esc !== undefined) {
        decoded += esc.char
        index = esc.next
        continue
      }
      const next = text[index + 1]
      if (next === undefined || next === '\n' || next === '\r') {
        return allowPrefixOverflow && decoded.length > 0
          ? { decoded, end: index, closed: false, overflowed: false }
          : undefined
      }
      decoded += next
      index += 2
      continue
    }
    decoded += ch
    index += 1
  }
  return { decoded, end: text.length, closed: false, overflowed: false }
}

function isJsonWhitespace(ch: string | undefined): boolean {
  return ch === ' ' || ch === '\t' || ch === '\n' || ch === '\r'
}

function countPrecedingBackslashes(text: string, index: number): number {
  let count = 0
  for (let cursor = index - 1; cursor >= 0 && text[cursor] === '\\'; cursor -= 1) {
    count += 1
  }
  return count
}

function hasPrecedingJsonObjectDelimiter(text: string, quoteIndex: number): boolean {
  for (let cursor = quoteIndex - 1; cursor >= 0; cursor -= 1) {
    const ch = text[cursor]
    if (isJsonWhitespace(ch)) continue
    return ch === '{' || ch === ','
  }
  return false
}

function isDelegatedProtocolValue(token: JsonStringToken, textLength: number): boolean {
  if (token.decoded === DSH_TOOL_CALL_PROTOCOL || token.decoded.startsWith('dsh-tool-calls')) {
    return true
  }
  return !token.closed
    && !token.overflowed
    && token.end === textLength
    && token.decoded.startsWith('dsh-tool')
    && DSH_TOOL_CALL_PROTOCOL.startsWith(token.decoded)
}

/** Detect whether text contains a JSON `"protocol":"dsh-tool-calls..."` tool-envelope marker. */
export function hasDelegatedToolEnvelopeMarker(text: string): boolean {
  for (let index = 0; index < text.length; index += 1) {
    if (text[index] !== '"') continue
    const first = text[index + 1]
    if (first !== 'p' && first !== '\\') continue
    if (countPrecedingBackslashes(text, index) % 2 !== 0) continue
    if (!hasPrecedingJsonObjectDelimiter(text, index)) continue
    const key = readBoundedJsonString(text, index, MAX_PROTOCOL_KEY_CHARS, false)
    if (key === undefined || !key.closed || key.decoded !== 'protocol') continue
    let cursor = key.end
    while (cursor < text.length && isJsonWhitespace(text[cursor])) cursor += 1
    if (text[cursor] !== ':') continue
    cursor += 1
    while (cursor < text.length && isJsonWhitespace(text[cursor])) cursor += 1
    if (text[cursor] !== '"') continue
    const value = readBoundedJsonString(text, cursor, MAX_PROTOCOL_VALUE_SCAN_CHARS, true)
    if (value !== undefined && isDelegatedProtocolValue(value, text.length)) {
      return true
    }
  }
  return false
}

function toolArguments(value: unknown): Record<string, unknown> | undefined {
  if (isRecord(value)) return value
  if (typeof value !== 'string') return undefined
  const parsed = parseJsonCandidate(value)
  return parsed.ok && isRecord(parsed.value) ? parsed.value : undefined
}

function jsonPayload(value: string): string {
  const trimmed = value.trim()
  const fenced = /^```(?:json)?[ \t]*\r?\n([\s\S]*?)\r?\n?```$/iu.exec(trimmed)
  return fenced?.[1]?.trim() ?? trimmed
}

const MAX_SKIPPED_ENVELOPE_CLOSERS = 4

/**
 * Deterministically repair minor structural JSON glitches produced at the end of large
 * `dsh-tool-calls/v1` tool envelopes — specifically trailing commas before `}` / `]` and up to
 * `MAX_SKIPPED_ENVELOPE_CLOSERS` redundant unmatched/trailing closing brackets (`}` / `]`)
 * outside JSON strings.
 *
 * Fail-closed invariants:
 * - Never touches characters inside JSON string literals.
 * - Aborts (returns `input` unchanged) on truncated strings/objects (`stack.length !== 0`),
 *   multiple root objects (`{...}{...}`), trailing non-whitespace prose after root close, or
 *   more than `MAX_SKIPPED_ENVELOPE_CLOSERS` extra closing brackets.
 */
function repairToolEnvelopeJsonStructure(input: string): string {
  const trimmed = input.trim()
  if (!trimmed.startsWith('{')) return input
  const escaped = repairInvalidJsonEscapes(trimmed)
  const out: string[] = []
  const stack: ('{' | '[')[] = []
  let inString = false
  let hasOpenedRoot = false
  let skippedClosers = 0
  let modified = escaped !== trimmed

  for (let index = 0; index < escaped.length; index += 1) {
    const ch = escaped[index]!
    if (inString) {
      out.push(ch)
      if (ch === '\\' && index + 1 < escaped.length) {
        out.push(escaped[index + 1]!)
        index += 1
      } else if (ch === '"') {
        inString = false
      }
      continue
    }
    if (ch === '"') {
      if (hasOpenedRoot && stack.length === 0) return input
      inString = true
      out.push(ch)
      continue
    }
    if (ch === '{' || ch === '[') {
      if (hasOpenedRoot && stack.length === 0) return input
      hasOpenedRoot = true
      stack.push(ch)
      out.push(ch)
      continue
    }
    if (ch === '}' || ch === ']') {
      const top = stack[stack.length - 1]
      const expected = top === '{' ? '}' : top === '[' ? ']' : undefined
      if (ch === expected) {
        stack.pop()
        out.push(ch)
        continue
      }
      if (!hasOpenedRoot) return input
      skippedClosers += 1
      if (skippedClosers > MAX_SKIPPED_ENVELOPE_CLOSERS) return input
      modified = true
      continue
    }
    if (ch === ',') {
      if (hasOpenedRoot && stack.length === 0) return input
      let look = index + 1
      while (look < escaped.length && isJsonWhitespace(escaped[look])) look += 1
      const nextNonWs = escaped[look]
      if (nextNonWs === '}' || nextNonWs === ']') {
        modified = true
        continue
      }
      out.push(ch)
      continue
    }
    if (isJsonWhitespace(ch)) {
      out.push(ch)
      continue
    }
    if (hasOpenedRoot && stack.length === 0) return input
    out.push(ch)
  }

  if (inString || !hasOpenedRoot || stack.length !== 0 || !modified) return input
  return out.join('')
}

function parseToolEnvelopeJson(raw: string): { readonly ok: true; readonly value: unknown } | { readonly ok: false } {
  const direct = parseJsonCandidate(raw)
  if (direct.ok) return direct
  const repaired = repairToolEnvelopeJsonStructure(raw)
  if (repaired === raw) return { ok: false }
  try {
    return { ok: true, value: JSON.parse(repaired) as unknown }
  } catch {
    return { ok: false }
  }
}

function parsedToolEnvelope(
  candidate: string,
  tools: readonly ToolSchema[],
): readonly DelegatedToolCall[] | undefined {
  const parsed = parseToolEnvelopeJson(jsonPayload(candidate))
  if (!parsed.ok) return undefined
  const value = parsed.value
  if (!isRecord(value) || value.protocol !== DSH_TOOL_CALL_PROTOCOL) return undefined
  if (!Array.isArray(value.calls) || value.calls.length === 0 || value.calls.length > 64) {
    throw new Error('TraeX returned an invalid DSH tool-call envelope', { cause: 'protocol' })
  }
  const names = new Set(tools.map(tool => tool.name))
  return value.calls.map((call): DelegatedToolCall => {
    const argumentsObject = isRecord(call) ? toolArguments(call.arguments) : undefined
    if (!isRecord(call) || typeof call.name !== 'string' || !names.has(call.name) || argumentsObject === undefined) {
      throw new Error('TraeX returned an invalid or unavailable DSH tool call', { cause: 'protocol' })
    }
    return { name: call.name, arguments: JSON.stringify(argumentsObject) }
  })
}

/**
 * Walk backward from a closing `}` to its matching outer `{` in linear time.
 * Anchoring at the end of the response ignores stray quotes/braces in a progress preamble
 * and skips nested JSON objects inside tool arguments before evaluating the outer envelope.
 */
function findMatchingObjectStartBackward(text: string, closeIndex: number): number {
  if (closeIndex < 0 || text[closeIndex] !== '}') return -1
  let depth = 0
  let inString = false
  for (let index = closeIndex; index >= 0; index -= 1) {
    const character = text[index]!
    if (inString) {
      if (character === '"' && countPrecedingBackslashes(text, index) % 2 === 0) {
        inString = false
      }
      continue
    }
    if (character === '"') {
      if (countPrecedingBackslashes(text, index) % 2 === 0) {
        inString = true
      }
      continue
    }
    if (character === '}') {
      depth += 1
    } else if (character === '{') {
      depth -= 1
      if (depth === 0) return index
    }
  }
  return -1
}

function findDelegatedToolEnvelopeObjectStarts(text: string, endInclusive: number): number[] {
  const starts: number[] = []
  for (let index = 0; index <= endInclusive; index += 1) {
    if (text[index] !== '"') continue
    const first = text[index + 1]
    if (first !== 'p' && first !== '\\') continue
    if (countPrecedingBackslashes(text, index) % 2 !== 0) continue
    let braceIndex = index - 1
    while (braceIndex >= 0 && isJsonWhitespace(text[braceIndex])) braceIndex -= 1
    if (braceIndex < 0 || text[braceIndex] !== '{') continue
    const key = readBoundedJsonString(text, index, MAX_PROTOCOL_KEY_CHARS, false)
    if (key === undefined || !key.closed || key.decoded !== 'protocol') continue
    let cursor = key.end
    while (cursor <= endInclusive && isJsonWhitespace(text[cursor])) cursor += 1
    if (text[cursor] !== ':') continue
    cursor += 1
    while (cursor <= endInclusive && isJsonWhitespace(text[cursor])) cursor += 1
    if (text[cursor] !== '"') continue
    const value = readBoundedJsonString(text, cursor, MAX_PROTOCOL_VALUE_SCAN_CHARS, true)
    if (value !== undefined && isDelegatedProtocolValue(value, endInclusive + 1)) {
      starts.push(braceIndex)
    }
  }
  return starts
}

function tryEmbeddedToolEnvelopeAtStart(
  response: string,
  start: number,
  end: number,
  strippedClosingFence: boolean,
  tools: readonly ToolSchema[],
): readonly DelegatedToolCall[] | undefined {
  let prefix = response.slice(0, start)
  if (strippedClosingFence) {
    const openingFence = OPENING_JSON_FENCE_SUFFIX.exec(prefix)
    if (openingFence === null) return undefined
    prefix = prefix.slice(0, openingFence.index)
  }

  const calls = parsedToolEnvelope(response.slice(start, end + 1), tools)
  if (calls === undefined) return undefined
  if (hasDelegatedToolEnvelopeMarker(prefix)) {
    throw new Error('TraeX returned multiple DSH tool-call envelopes', { cause: 'protocol' })
  }
  return calls
}

function tryEmbeddedToolEnvelope(
  response: string,
  tools: readonly ToolSchema[],
): readonly DelegatedToolCall[] | undefined {
  let end = response.length - 1
  while (end >= 0 && isJsonWhitespace(response[end])) end -= 1
  if (end < 0) return undefined

  let strippedClosingFence = false
  if (end >= 2 && response[end] === '`' && response[end - 1] === '`' && response[end - 2] === '`') {
    strippedClosingFence = true
    end -= 3
    while (end >= 0 && isJsonWhitespace(response[end])) end -= 1
    if (end < 0) return undefined
  }

  if (response[end] !== '}' && response[end] !== ']') return undefined
  if (response[end] === '}') {
    const start = findMatchingObjectStartBackward(response, end)
    if (start >= 0) {
      const matched = tryEmbeddedToolEnvelopeAtStart(response, start, end, strippedClosingFence, tools)
      if (matched !== undefined) return matched
    }
  }

  // Fallback for embedded envelopes whose tail has redundant closing brackets (e.g. `...}}]}]}`
  // or `...}}}]}`), where backward brace matching cannot locate the opening `{`.
  const starts = findDelegatedToolEnvelopeObjectStarts(response, end)
  const candidates = starts.length <= 16 ? starts : [starts[0]!, starts[starts.length - 1]!]
  for (const start of candidates) {
    const matched = tryEmbeddedToolEnvelopeAtStart(response, start, end, strippedClosingFence, tools)
    if (matched !== undefined) return matched
  }
  return undefined
}

const LEADING_JSON_FENCE_PREFIX = /^```(?:json)?[ \t]*\r?\n\s*/iu
const CLOSING_FENCE_LINE = /\r?\n[ \t]*```/u

/** Detect whether a response begins with a JSON or fenced-JSON DSH tool-envelope marker. */
export function startsWithDelegatedToolEnvelope(text: string): boolean {
  const trimmed = text.trimStart()
  if (trimmed.length === 0) return false
  if (trimmed.startsWith('{')) {
    return hasDelegatedToolEnvelopeMarker(trimmed)
  }
  const fenceMatch = LEADING_JSON_FENCE_PREFIX.exec(trimmed)
  if (fenceMatch === null) return false
  const body = trimmed.slice(fenceMatch[0].length)
  if (!body.startsWith('{')) return false
  const closing = CLOSING_FENCE_LINE.exec(body)
  const block = closing === null ? body : body.slice(0, closing.index)
  return hasDelegatedToolEnvelopeMarker(block)
}

/**
 * Decode the model-hidden tool envelope; ordinary assistant text returns `undefined`.
 * Any response containing a `dsh-tool-calls` JSON protocol marker that cannot be parsed as a valid
 * tool envelope fails closed with `cause: 'protocol'` instead of leaking raw JSON to the user.
 */
export function parseDelegatedToolCalls(
  response: string,
  tools: readonly ToolSchema[],
): readonly DelegatedToolCall[] | undefined {
  if (tools.length === 0) {
    if (startsWithDelegatedToolEnvelope(response)) {
      throw new Error('TraeX returned a DSH tool-call envelope when no tools were available', { cause: 'protocol' })
    }
    return undefined
  }
  const exact = parsedToolEnvelope(response, tools)
  if (exact !== undefined) return exact
  if (!hasDelegatedToolEnvelopeMarker(response)) return undefined
  const embedded = tryEmbeddedToolEnvelope(response, tools)
  if (embedded !== undefined) return embedded
  throw new Error('TraeX returned a malformed DSH tool-call envelope', { cause: 'protocol' })
}
