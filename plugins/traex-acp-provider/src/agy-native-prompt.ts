import { createHash } from 'node:crypto'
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
import {
  compactPtcSystemPromptText,
  DEFAULT_TOOL_SCHEMA_COMPACTION,
  effectiveMessages,
  OFFLOADED_IMAGE_PLACEHOLDER,
  projectAvailableTools,
  sliceUtf8Bounded,
  TIGHT_TOOL_SCHEMA_COMPACTION,
  ULTRA_TIGHT_TOOL_SCHEMA_COMPACTION,
  type BuildPromptOptions,
  type BuiltAcpPrompt,
  type ImageAttachmentRef,
  type ToolSchemaCompactionPolicy,
} from './prompt.js'

const COMPACTION_TEXT_MAX_BYTES = 8_192
const EARLIER_TOOL_RESULT_BYTE_CAPS = [2_048, 1_024, 512, 256, 0] as const
const TRUNCATED_TOOL_SUFFIX = '…[earlier tool output truncated to fit local ACP prompt byte limit]'
const COMPACTION_TRUNCATION_SUFFIX = '…[truncated for compaction]'
const ATTACHED_IMAGE_NOTE =
  'Attached ACP image blocks follow this text in 1-based order: each [image #N ...] reference corresponds to the Nth attached image.'

function sha256(value: string): string {
  return createHash('sha256').update(value, 'utf8').digest('hex')
}

function canonicalBlockForDigest(block: ContentBlock): unknown {
  switch (block.type) {
    case 'text':
      return { type: 'text', text: block.text }
    case 'reasoning':
      // Reasoning blocks are not forwarded to ACP and do not change conversation equivalence.
      return null
    case 'tool-call':
      return { type: 'tool-call', id: block.id, name: block.name, arguments: block.arguments }
    case 'image':
      return {
        type: 'image',
        attachmentId: block.attachment.attachmentId,
        mediaType: block.attachment.mediaType,
        bytes: block.attachment.bytes,
        width: block.attachment.width,
        height: block.attachment.height,
        offloaded: block.offloaded === true,
      }
    default:
      return { type: String((block as { type?: unknown }).type) }
  }
}

/** Deterministic SHA-256 digest of a single DSH `RequestMessage` for session-prefix matching. */
export function digestMessage(message: RequestMessage): string {
  const source = message.role === 'user' && message.source !== undefined
    ? {
        kind: (message.source as { kind?: unknown }).kind ?? null,
        form: (message.source as { form?: unknown }).form ?? null,
      }
    : null
  const content = message.content
    .map(canonicalBlockForDigest)
    .filter(item => item !== null)
  const payload = message.role === 'tool'
    ? {
        role: 'tool',
        toolCallId: message.toolCallId,
        isError: message.isError === true,
        content,
      }
    : {
        role: message.role,
        source,
        content,
      }
  return sha256(JSON.stringify(payload))
}

/**
 * Digest for an assistant turn emitted by `AgyNativePool`, guaranteed to match `digestMessage`
 * on the `{ role: 'assistant', content }` message that DSH appends on the next step.
 */
export function digestAssistantBlocks(blocks: readonly ContentBlock[]): string {
  const content = blocks
    .map(canonicalBlockForDigest)
    .filter(item => item !== null)
  return sha256(JSON.stringify({ role: 'assistant', source: null, content }))
}

/** Deterministic SHA-256 digest of the active DSH tool catalog. */
export function digestTools(tools: readonly ToolSchema[]): string {
  if (tools.length === 0) return 'empty-tools'
  return sha256(JSON.stringify(tools.map(tool => ({
    name: tool.name,
    description: tool.description ?? '',
    parameters: tool.parameters,
    deferLoading: tool.deferLoading ?? false,
  }))))
}

export function digestSystemPromptAppend(appendText: string): string {
  return sha256(appendText)
}

export function messagesPrefixMatches(
  messages: readonly RequestMessage[],
  expectedDigests: readonly string[],
): boolean {
  if (messages.length < expectedDigests.length) return false
  for (let index = 0; index < expectedDigests.length; index += 1) {
    if (digestMessage(messages[index]!) !== expectedDigests[index]) return false
  }
  return true
}

export interface BuildAgySystemPromptAppendOptions {
  readonly system?: string
  readonly tools: readonly ToolSchema[]
  readonly purpose?: GenerateOptions['purpose']
  readonly maxBytes: number
}

function renderToolsInventorySection(
  tools: readonly ToolSchema[],
  policy: ToolSchemaCompactionPolicy,
): string {
  const projected = projectAvailableTools(tools, policy)
  return [
    '<dsh_tools_inventory server="dsh">',
    'All DSH tools are exposed on MCP server "dsh". When a tool is needed and authorized, invoke it directly via `call_mcp_tool` with `ServerName: "dsh"`, `ToolName: "<tool name>"`, and `Arguments: { ... }` matching its parameter schema.',
    'Declared tools describe availability, not authorization: follow DSH system, user, policy, and prior tool-result constraints. Never retry or bypass a user/policy denial unless later explicitly permitted. Never invoke any non-DSH tool or enter plan mode.',
    JSON.stringify(projected),
    '</dsh_tools_inventory>',
  ].join('\n')
}

/**
 * Build the `_meta.antigravity.systemPrompt.append` payload combining DSH's system prompt with a
 * compact native-MCP tool inventory so `agy` calls `call_mcp_tool(ServerName="dsh", ...)` in one
 * round-trip without built-in tools or fragile JSON envelopes.
 */
export function buildAgySystemPromptAppend(options: BuildAgySystemPromptAppendOptions): string {
  const { purpose, tools, maxBytes } = options
  if (purpose === 'compaction') {
    const parts = [
      options.system?.trim(),
      'Produce only the requested compaction checkpoint as plain assistant text. Do not invoke any tool or enter plan mode.',
    ].filter((part): part is string => typeof part === 'string' && part.length > 0)
    return parts.join('\n\n')
  }

  const noToolsFooter = 'Respond directly as the assistant following the DSH instructions. Do not invoke any tools or enter plan mode.'
  if (tools.length === 0) {
    const raw = [options.system?.trim(), noToolsFooter]
      .filter((part): part is string => typeof part === 'string' && part.length > 0)
      .join('\n\n')
    if (Buffer.byteLength(raw, 'utf8') <= maxBytes) return raw
    const compactedSystem = options.system !== undefined
      ? compactPtcSystemPromptText(options.system, true).trim()
      : undefined
    const compacted = [compactedSystem, noToolsFooter]
      .filter((part): part is string => typeof part === 'string' && part.length > 0)
      .join('\n\n')
    return Buffer.byteLength(compacted, 'utf8') <= maxBytes
      ? compacted
      : sliceUtf8Bounded(compacted, maxBytes)
  }

  const assemble = (systemText: string | undefined, policy: ToolSchemaCompactionPolicy): string => {
    const parts = [
      systemText?.trim(),
      renderToolsInventorySection(tools, policy),
    ].filter((part): part is string => typeof part === 'string' && part.length > 0)
    return parts.join('\n\n')
  }

  const candidates: Array<() => string> = [
    () => assemble(options.system, DEFAULT_TOOL_SCHEMA_COMPACTION),
    () => assemble(options.system, TIGHT_TOOL_SCHEMA_COMPACTION),
    () => assemble(
      options.system !== undefined ? compactPtcSystemPromptText(options.system, false) : undefined,
      TIGHT_TOOL_SCHEMA_COMPACTION,
    ),
    () => assemble(
      options.system !== undefined ? compactPtcSystemPromptText(options.system, true) : undefined,
      ULTRA_TIGHT_TOOL_SCHEMA_COMPACTION,
    ),
  ]

  let last = ''
  for (const build of candidates) {
    last = build()
    if (Buffer.byteLength(last, 'utf8') <= maxBytes) return last
  }
  return sliceUtf8Bounded(last, maxBytes)
}

interface RenderedEntry {
  readonly role: RequestMessage['role']
  readonly label: string
  readonly text: string
}

function renderMessageContent(
  message: RequestMessage,
  mode: 'images' | 'text-only' | 'compaction',
  imageRefs: ImageAttachmentRef[],
  toolTextCapBytes?: number,
): string {
  const parts: string[] = []
  for (const block of message.content) {
    switch (block.type) {
      case 'text': {
        let text = block.text
        if (toolTextCapBytes !== undefined && message.role === 'tool') {
          if (Buffer.byteLength(text, 'utf8') > toolTextCapBytes) {
            const clipped = sliceUtf8Bounded(text, toolTextCapBytes)
            if (Buffer.byteLength(`${clipped}${TRUNCATED_TOOL_SUFFIX}`, 'utf8') < Buffer.byteLength(text, 'utf8')) {
              text = `${clipped}${TRUNCATED_TOOL_SUFFIX}`
            }
          }
        } else if (mode === 'compaction' && Buffer.byteLength(text, 'utf8') > COMPACTION_TEXT_MAX_BYTES) {
          text = `${sliceUtf8Bounded(text, COMPACTION_TEXT_MAX_BYTES)}${COMPACTION_TRUNCATION_SUFFIX}`
        }
        parts.push(text)
        break
      }
      case 'reasoning':
        break
      case 'tool-call':
        parts.push(`[Tool Call id=${block.id} name=${block.name} arguments=${block.arguments}]`)
        break
      case 'image': {
        if (mode === 'compaction') {
          if (message.role === 'user' || message.role === 'tool') {
            parts.push(`[DSH image attachment in history: ${block.attachment.mediaType} ${block.attachment.width}x${block.attachment.height}]`)
            break
          }
          throw new Error(`Antigravity ACP provider cannot serialize image in a ${message.role} message`)
        }
        if (mode === 'images') {
          if (message.role === 'user' || message.role === 'tool') {
            imageRefs.push(block.attachment)
            parts.push(`[image #${imageRefs.length} mediaType=${block.attachment.mediaType} ${block.attachment.width}x${block.attachment.height}${block.attachment.name ? ` name=${block.attachment.name}` : ''}]`)
            break
          }
          throw new Error(`Antigravity ACP provider cannot serialize image in a ${message.role} message`)
        }
        if (message.role === 'tool') {
          parts.push(`[DSH image attachment omitted by text-only backend: ${block.attachment.mediaType}]`)
          break
        }
        throw new Error('Antigravity ACP provider currently accepts text-only DSH requests')
      }
      default:
        throw new Error(`Antigravity ACP provider does not support content block type: ${String((block as { type?: unknown }).type)}`)
    }
  }
  return parts.join('\n')
}

function labelForMessage(message: RequestMessage): string {
  if (message.role === 'tool') {
    return `Tool Result (toolCallId=${message.toolCallId}${message.isError ? ', isError=true' : ''})`
  }
  if (message.role === 'system') return 'System'
  if (message.role === 'assistant') return 'Assistant'
  const sourceKind = (message.source as { kind?: unknown } | undefined)?.kind
  if (typeof sourceKind === 'string' && sourceKind !== 'user') {
    return `Context (${sourceKind})`
  }
  return 'User'
}

function isPlainDirectUserMessage(message: RequestMessage): boolean {
  if (message.role !== 'user') return false
  const sourceKind = (message.source as { kind?: unknown } | undefined)?.kind
  if (sourceKind !== undefined && sourceKind !== 'user') return false
  return message.content.every(block => block.type === 'text' || block.type === 'image')
}

function renderEntries(
  entries: readonly RenderedEntry[],
  prefixSystemText: string | undefined,
  hasImages: boolean,
): string {
  const sections: string[] = []
  if (prefixSystemText !== undefined && prefixSystemText.length > 0) {
    sections.push(`[System Instructions]\n${prefixSystemText}`)
  }
  if (entries.length === 1 && entries[0]!.label === 'User' && sections.length === 0) {
    sections.push(entries[0]!.text)
  } else {
    for (const entry of entries) {
      sections.push(`[${entry.label}]\n${entry.text}`)
    }
  }
  if (hasImages) {
    sections.push(ATTACHED_IMAGE_NOTE)
  }
  return sections.join('\n\n')
}

export interface BuildAgyNativePromptOptions extends BuildPromptOptions {
  /** Included inline at the top of an `initial` prompt only when `systemPrompt.append` is unsupported. */
  readonly inlineSystemPrompt?: string
}

/**
 * Format either a fresh (`initial`) or delta (`incremental`) prompt for a live `agy acp` session
 * using native MCP tool calling (no `dsh-tool-calls/v1` JSON envelope).
 */
export function buildAgyNativePrompt(
  options: GenerateOptions,
  mode: 'initial' | 'incremental',
  sliceFromIndex: number,
  maxPromptBytes: number,
  promptOptions?: BuildAgyNativePromptOptions,
): BuiltAcpPrompt {
  const isCompaction = options.purpose === 'compaction'
  const imageMode: 'images' | 'text-only' | 'compaction' = isCompaction
    ? 'compaction'
    : (promptOptions?.allowImages === true ? 'images' : 'text-only')

  const targetRawMessages = mode === 'incremental'
    ? options.messages.slice(sliceFromIndex)
    : options.messages

  if (imageMode === 'images') {
    const maxRequestImageBytes = promptOptions?.maxRequestImageBytes ?? DEFAULT_MAX_REQUEST_IMAGE_BYTES
    const offloadImages = requiredImageOffload(
      targetRawMessages,
      { maxBytes: maxRequestImageBytes, representation: 'raw' },
      block => block.attachment.bytes,
    )
    if (offloadImages > 0) {
      throw LlmError.fromFailure({
        message: 'Antigravity ACP provider requires older images to be offloaded',
        code: IMAGE_OFFLOAD_REQUIRED_CODE,
        offloadImages,
      })
    }
  }

  const projected = projectOffloadedImages(targetRawMessages, () => OFFLOADED_IMAGE_PLACEHOLDER)
  const selected = mode === 'initial' ? effectiveMessages(projected) : projected
  const inlineSystem = mode === 'initial' ? promptOptions?.inlineSystemPrompt : undefined

  for (const message of selected) {
    if (message.role === 'user' && message.source?.kind === 'tool') {
      throw new Error('Antigravity ACP provider received a tool result in a user message')
    }
  }

  // Fast path: single plain user turn in incremental mode (or first user turn with systemPrompt.append).
  if (
    selected.length === 1
    && isPlainDirectUserMessage(selected[0]!)
    && (inlineSystem === undefined || inlineSystem.length === 0)
  ) {
    const imageRefs: ImageAttachmentRef[] = []
    const text = renderMessageContent(selected[0]!, imageMode, imageRefs)
    const prompt = imageRefs.length > 0 ? `${text}\n\n${ATTACHED_IMAGE_NOTE}` : text
    if (Buffer.byteLength(prompt, 'utf8') <= maxPromptBytes) {
      return { prompt, imageRefs }
    }
  }

  const buildWithToolCap = (
    messagesToRender: readonly RequestMessage[],
    capBeforeIndex: number,
    toolCapBytes: number | undefined,
  ): BuiltAcpPrompt => {
    const imageRefs: ImageAttachmentRef[] = []
    const entries: RenderedEntry[] = messagesToRender.map((message, index) => ({
      role: message.role,
      label: labelForMessage(message),
      text: renderMessageContent(
        message,
        imageMode,
        imageRefs,
        toolCapBytes !== undefined && index < capBeforeIndex ? toolCapBytes : undefined,
      ),
    }))
    return {
      prompt: renderEntries(entries, inlineSystem, imageRefs.length > 0),
      imageRefs,
    }
  }

  const initial = buildWithToolCap(selected, 0, undefined)
  if (Buffer.byteLength(initial.prompt, 'utf8') <= maxPromptBytes) return initial

  // Bound earlier tool results (preserving the latest trailing tool batch intact).
  if (!isCompaction && selected.some(m => m.role === 'tool')) {
    let lastToolIdx = -1
    let lastAssistantIdx = -1
    for (let idx = selected.length - 1; idx >= 0; idx -= 1) {
      const role = selected[idx]!.role
      if (lastToolIdx < 0 && role === 'tool') lastToolIdx = idx
      if (lastAssistantIdx < 0 && role === 'assistant') lastAssistantIdx = idx
      if (lastToolIdx >= 0 && lastAssistantIdx >= 0) break
    }
    let latestBatchStart = lastToolIdx
    while (latestBatchStart > 0 && selected[latestBatchStart - 1]?.role === 'tool') {
      latestBatchStart -= 1
    }
    const limits: number[] = []
    if (latestBatchStart > 0) limits.push(latestBatchStart)
    if (lastToolIdx < lastAssistantIdx) limits.push(lastToolIdx + 1)
    for (const exclusiveEnd of limits) {
      for (const cap of EARLIER_TOOL_RESULT_BYTE_CAPS) {
        const candidate = buildWithToolCap(selected, exclusiveEnd, cap)
        if (Buffer.byteLength(candidate.prompt, 'utf8') <= maxPromptBytes) {
          return candidate
        }
      }
    }
  }

  // Compaction: omit oldest body messages while retaining head system message + trailing directive.
  if (isCompaction && selected.length >= 2) {
    const head = selected[0]?.role === 'system' ? [selected[0]] : []
    const directive = selected.at(-1)!
    const body = selected.slice(head.length, -1)
    const marker: RequestMessage = {
      role: 'user',
      content: [{ type: 'text', text: '[Earlier conversation messages omitted to fit local ACP prompt byte limit during compaction.]' }],
    }
    let low = 1
    let high = body.length
    let best: BuiltAcpPrompt | undefined
    while (low <= high) {
      const mid = (low + high) >>> 1
      const candidate = buildWithToolCap([...head, marker, ...body.slice(mid), directive], 0, undefined)
      if (Buffer.byteLength(candidate.prompt, 'utf8') <= maxPromptBytes) {
        best = candidate
        high = mid - 1
      } else {
        low = mid + 1
      }
    }
    if (best !== undefined) return best
  }

  const size = Buffer.byteLength(initial.prompt, 'utf8')
  throw new Error(
    `serialized DSH request is ${size} bytes; configured limit is ${maxPromptBytes}. `
    + 'Raise `maxPromptBytes` (or `agyMaxPromptBytes` within Antigravity\'s 190000-byte input cap) or compact the conversation.',
    { cause: 'prompt-limit' },
  )
}
