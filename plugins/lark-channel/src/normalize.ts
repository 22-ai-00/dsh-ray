import type { InboundEnvelope } from '@dsh-ray/assistant-delivery'
import { wrapQuarantinedData } from '@dsh-ray/assistant-growth-contract'
import { larkProviderReplyThread, larkTopicThread, larkTopLevelSenderThread } from './group-thread.js'
import type { LarkInboundConfig, LarkMessage } from './types.js'

export type LarkIgnoreReason = 'bot-mention-required' | 'empty-content' | 'stale-event'

export type LarkNormalizeResult =
  | { outcome: 'accept'; envelope: InboundEnvelope }
  | { outcome: 'ignore'; reason: LarkIgnoreReason }

const keyPattern = /^[A-Za-z0-9][A-Za-z0-9._@/-]{0,255}$/u
const providerCapabilityPattern = /^[A-Za-z0-9][A-Za-z0-9._@-]{0,255}$/u

function key(value: string, field: string): string {
  const normalized = value.trim()
  if (!keyPattern.test(normalized)) throw new Error(`lark-channel: ${field} is invalid`)
  return normalized
}

function providerCapability(value: string, field: string): string {
  const normalized = value.trim()
  if (!providerCapabilityPattern.test(normalized)) throw new Error(`lark-channel: ${field} is invalid`)
  return normalized
}

function content(value: string, maxTextBytes: number): string {
  if (/\p{Cc}/u.test(value.replaceAll('\n', '').replaceAll('\r', '').replaceAll('\t', ''))) {
    throw new Error('lark-channel: message contains a forbidden control character')
  }
  const normalized = value.replaceAll('\r\n', '\n').trim()
  if (Buffer.byteLength(normalized, 'utf8') > maxTextBytes) {
    throw new Error('lark-channel: message exceeds maxTextBytes')
  }
  return normalized
}

export function normalizeLarkMessage(
  config: LarkInboundConfig,
  input: LarkMessage,
  now: number,
): LarkNormalizeResult {
  if (!Number.isSafeInteger(input.createTime) || input.createTime < 0) {
    throw new Error('lark-channel: createTime is invalid')
  }
  if (now - input.createTime > config.staleAfterMs) return { outcome: 'ignore', reason: 'stale-event' }
  if (input.chatType === 'group' && config.requireMentionInGroups && !input.mentionedBot) {
    return { outcome: 'ignore', reason: 'bot-mention-required' }
  }
  if (input.resources.length > 10) throw new Error('lark-channel: message has too many attachment descriptors')
  const normalizedText = content(input.content, config.maxTextBytes)
  if (normalizedText.length === 0 && input.resources.length === 0) return { outcome: 'ignore', reason: 'empty-content' }
  const rawText = input.chatType === 'group' && input.mentionedBot
    ? (normalizedText.replace(/^(?:@_user_\d+\s+)+/u, '').trim() || normalizedText)
    : normalizedText
  const rawContentType = key(input.rawContentType, 'rawContentType')
  const isForwarded = rawContentType === 'merge_forward'
  const isInteractiveCard = rawContentType === 'interactive'
  const hasAttachments = input.resources.length > 0
    || rawContentType === 'folder'
    || rawContentType === 'file'
    || rawContentType === 'audio'
    || rawContentType === 'video'
    || rawContentType === 'sticker'
  const hasQuote = input.replyToMessageId !== undefined
  const hasNonTextOrForwardedData = isForwarded
    || isInteractiveCard
    || hasAttachments
    || hasQuote
    || (rawContentType !== 'text' && rawContentType !== 'post')
  const isBotSender = input.senderIsBot === true
  const nonImageResources = input.resources.filter(resource => resource.type !== 'image')
  const isNonImageRawType = rawContentType === 'folder'
    || rawContentType === 'file'
    || rawContentType === 'audio'
    || rawContentType === 'video'
    || rawContentType === 'sticker'
  const hasNonImageStub = /\[(?:File|Folder|Audio|Video|Sticker) attachment\]/u.test(rawText)
  const isReplyScopedCommand = /^\/(?:feedback|workflow)(?=$|[\t\n\r ])/u.test(rawText)
  const canClassifyAsCommand = rawText.startsWith('/')
    && !isForwarded
    && !isInteractiveCard
    && !isBotSender
    && !hasAttachments
    && (!hasQuote || isReplyScopedCommand)
  let text = rawText
  let quarantinedWrapped = false
  let dataWrapped = false
  if (isForwarded || isInteractiveCard) {
    text = wrapQuarantinedData(
      'untrusted',
      {
        kind: isForwarded ? 'forwarded' : 'interactive-card',
        raw_type: rawContentType,
        ...(isBotSender ? { sender_is_bot: 'true' } : {}),
      },
      rawText || `[${rawContentType}]`,
    )
    quarantinedWrapped = true
  } else if (isBotSender) {
    text = wrapQuarantinedData(
      'untrusted',
      {
        kind: 'peer-bot',
        sender_id: input.senderId,
        raw_type: rawContentType,
      },
      rawText || `[${rawContentType}]`,
    )
    quarantinedWrapped = true
  } else if (!canClassifyAsCommand) {
    const quotedLines = text.split('\n')
    const hasMarkdownQuoteLines = quotedLines.some(line => /^>\s?/u.test(line))
    if (hasMarkdownQuoteLines) {
      const rebuilt: string[] = []
      let quoteBuf: string[] = []
      const flushQuote = () => {
        if (quoteBuf.length === 0) return
        rebuilt.push(wrapQuarantinedData(
          'data',
          {
            kind: 'quoted-message',
            ...(input.replyToMessageId === undefined ? {} : { reply_to: providerCapability(input.replyToMessageId, 'replyToMessageId') }),
          },
          quoteBuf.join('\n'),
        ))
        quoteBuf = []
        dataWrapped = true
      }
      for (const line of quotedLines) {
        if (/^>\s?/u.test(line)) {
          quoteBuf.push(line)
        } else {
          flushQuote()
          rebuilt.push(line)
        }
      }
      flushQuote()
      text = rebuilt.join('\n')
    }
    if (isNonImageRawType || hasNonImageStub) {
      text = wrapQuarantinedData(
        'data',
        { kind: 'attachment', raw_type: rawContentType },
        text || `[${rawContentType}]`,
      )
      dataWrapped = true
    } else if (nonImageResources.length > 0) {
      const stubLines = nonImageResources
        .map(r => `[${r.type[0]!.toUpperCase()}${r.type.slice(1)} attachment${r.fileName ? `: ${r.fileName}` : ''}]`)
        .join('\n')
      const attachmentBlock = wrapQuarantinedData(
        'data',
        {
          kind: 'attachment',
          resource_type: nonImageResources.map(r => r.type).join(','),
        },
        stubLines,
      )
      text = text === '' ? attachmentBlock : `${text}\n${attachmentBlock}`
      dataWrapped = true
    }
  }
  const account = key(config.account, 'account')
  const tenant = key(config.tenant, 'tenant')
  const eventId = providerCapability(input.messageId, 'messageId')
  const chat = key(input.chatId, 'chatId')
  const user = key(input.senderId, 'senderId')
  const principal = { channel: 'lark', account, tenant, user }
  const conversation: InboundEnvelope['conversation'] = input.chatType === 'p2p'
    ? { channel: 'lark', account, tenant, kind: 'dm', chat }
    : { channel: 'lark', account, tenant, kind: 'group', chat,
        thread: input.threadId !== undefined && config.groupTopicThreads === true
          ? larkTopicThread(key(input.threadId, 'threadId'), user)
          : input.rootId === undefined
            ? larkTopLevelSenderThread(user)
            : larkProviderReplyThread(key(input.rootId, 'rootId')) }
  return {
    outcome: 'accept',
    envelope: {
      channel: 'lark',
      account,
      eventId,
      occurredAt: input.createTime,
      principal,
      conversation,
      kind: canClassifyAsCommand ? 'command' : 'text',
      text,
      metadata: {
        providerMessageId: eventId,
        rawContentType,
        resourceCount: String(Math.min(input.resources.length, 999)),
        ...(hasNonTextOrForwardedData
          ? {
              'lark.rawContentType': rawContentType,
              'lark.hasNonTextOrForwardedData': 'true',
            }
          : {}),
        ...(isForwarded ? { 'lark.isForwarded': 'true' } : {}),
        ...(quarantinedWrapped ? { 'lark.quarantinedWrapped': 'true' } : {}),
        ...(dataWrapped ? { 'lark.dataWrapped': 'true' } : {}),
        ...(isBotSender ? { senderIsBot: 'true' } : {}),
        ...(input.replyToMessageId === undefined
          ? {}
          : { replyToProviderMessageId: providerCapability(input.replyToMessageId, 'replyToMessageId') }),
      },
      ...(input.resources.length === 0 ? {} : { attachments: input.resources.map(resource => ({
        resourceType: resource.type,
        providerRef: providerCapability(resource.fileKey, 'resource.fileKey'),
        ...(resource.fileName === undefined ? {} : { fileName: resource.fileName }),
      })) }),
    },
  }
}
