import { describe, expect, test, vi } from 'vitest'
import type { DeliveryProgressIntent, OutboundIntent } from '@dsh-ray/assistant-delivery'
import { LarkDeliveryAdapter } from '../src/adapter.ts'
import { LarkProgressPresenter } from '../src/progress.ts'
import type { LarkTransport } from '../src/types.ts'

const target = {
  conversation: { channel: 'lark', account: 'bot', tenant: 'tenant', kind: 'dm' as const, chat: 'oc-chat-1' },
  principal: { channel: 'lark', account: 'bot', tenant: 'tenant', user: 'ou-owner-1' },
}

function makeMockTransport() {
  let msgSeq = 0
  const sent: Array<{ chatId: string; input: unknown; options?: unknown; messageId: string }> = []
  const cardUpdates: Array<{ messageId: string; card: Readonly<Record<string, unknown>> }> = []
  const createProgress = vi.fn(async () => ({ cotId: `cot-${++msgSeq}`, messageId: `om_prog_${msgSeq}` }))
  const writeProgress = vi.fn(async () => {})
  const send = vi.fn(async (chatId: string, input: unknown, options?: unknown) => {
    const messageId = `om_msg_${++msgSeq}`
    sent.push({ chatId, input, options, messageId })
    return { messageId }
  })
  const updateRawCard = vi.fn(async (messageId: string, card: Readonly<Record<string, unknown>>) => {
    cardUpdates.push({ messageId, card })
  })
  const transport: LarkTransport = {
    subscribe: vi.fn(() => () => {}),
    connect: vi.fn(async () => {}),
    disconnect: vi.fn(async () => {}),
    send: send as unknown as LarkTransport['send'],
    updateRawCard: updateRawCard as unknown as NonNullable<LarkTransport['updateRawCard']>,
    createProgress,
    writeProgress,
    addReaction: vi.fn(async () => 'react-1'),
  }
  return { transport, sent, cardUpdates, createProgress, writeProgress, send, updateRawCard }
}

describe('Slice 1: Lark human-like progress, worker single-card, and streaming finalization', () => {
  test('progressForegroundDelayMs suppresses card for fast replies and opens card once delay elapses', async () => {
    const { transport, createProgress, writeProgress } = makeMockTransport()
    const presenter = new LarkProgressPresenter(transport, true, 'direct', () => {}, false, 80)

    // 1. Fast reply completes within 20ms -> zero createProgress calls
    const fastBase: Omit<DeliveryProgressIntent, 'update'> = { bindingId: 'b1', eventId: 'om_fast', target, origin: 'foreground' }
    await presenter.publish({ ...fastBase, update: { kind: 'started' } })
    await presenter.publish({ ...fastBase, update: { kind: 'step', text: '正在处理请求…' } })
    await new Promise(r => setTimeout(r, 20))
    await presenter.publish({ ...fastBase, update: { kind: 'completed' } })
    await new Promise(r => setTimeout(r, 110))
    expect(createProgress).toHaveBeenCalledTimes(0)

    // 2. Slow turn exceeds 80ms -> card opens once and flushes buffered step
    const slowBase: Omit<DeliveryProgressIntent, 'update'> = { bindingId: 'b1', eventId: 'om_slow', target, origin: 'foreground' }
    await presenter.publish({ ...slowBase, update: { kind: 'started' } })
    await presenter.publish({ ...slowBase, update: { kind: 'step', text: '正在继续处理（第 2 步）…' } })
    expect(createProgress).toHaveBeenCalledTimes(0)
    await new Promise(r => setTimeout(r, 120))
    expect(createProgress).toHaveBeenCalledTimes(1)
    expect(writeProgress).toHaveBeenCalled()
    await presenter.publish({ ...slowBase, update: { kind: 'completed' } })

    // 3. Fast failed turn within foregroundDelayMs STILL materializes the progress card and emits RUN_ERROR
    const failBase: Omit<DeliveryProgressIntent, 'update'> = { bindingId: 'b1', eventId: 'om_fast_fail', target, origin: 'foreground' }
    await presenter.publish({ ...failBase, update: { kind: 'started' } })
    await presenter.publish({ ...failBase, update: { kind: 'failed', code: 'ACP_PROTOCOL_ERROR' } })
    expect(createProgress).toHaveBeenCalledTimes(2)
    const runErrors = (writeProgress.mock.calls as unknown as Array<[unknown, Array<{ eventType: string }>]>)
      .flatMap(([, events]) => events)
      .filter(ev => ev.eventType === 'RUN_ERROR')
    expect(runErrors.length).toBeGreaterThanOrEqual(1)

    // 4. stop() cancels pending deferred timer cleanly
    const stopBase: Omit<DeliveryProgressIntent, 'update'> = { bindingId: 'b1', eventId: 'om_stop', target, origin: 'foreground' }
    await presenter.publish({ ...stopBase, update: { kind: 'started' } })
    presenter.stop()
    await new Promise(r => setTimeout(r, 120))
    expect(createProgress).toHaveBeenCalledTimes(2)
  })

  test('origin: worker maintains one in-place Markdown card without createProgress while background remains hidden', async () => {
    const { transport, createProgress, send, updateRawCard, cardUpdates } = makeMockTransport()
    const presenter = new LarkProgressPresenter(transport, true, 'direct', () => {}, false, 4_000)

    // Background automation remains hidden by default
    await presenter.publish({
      bindingId: 'b1',
      eventId: 'bg-1',
      target,
      origin: 'background',
      update: { kind: 'started' },
    })
    await presenter.publish({
      bindingId: 'b1',
      eventId: 'bg-1',
      target,
      origin: 'background',
      update: { kind: 'step', text: 'hidden background step' },
    })
    expect(send).toHaveBeenCalledTimes(0)
    expect(createProgress).toHaveBeenCalledTimes(0)

    // Worker opens exactly 1 Markdown card via transport.send and updates in place via updateRawCard
    const workerBase: Omit<DeliveryProgressIntent, 'update'> = {
      bindingId: 'b1',
      eventId: 'worker:tkt_abc123',
      target,
      origin: 'worker',
    }
    await presenter.publish({ ...workerBase, update: { kind: 'started' } })
    await presenter.publish({ ...workerBase, update: { kind: 'step', text: '后台任务「调研日志」· 已推进 1 分钟 · 第 2 步 · 当前：执行工具 read' } })
    await presenter.publish({ ...workerBase, update: { kind: 'step', text: '后台任务「调研日志」· 已推进 3 分钟 · 第 5 步 · 当前：执行工具 grep' } })
    await presenter.publish({ ...workerBase, update: { kind: 'completed' } })

    expect(createProgress).toHaveBeenCalledTimes(0)
    expect(send).toHaveBeenCalledTimes(1)
    expect(updateRawCard).toHaveBeenCalledTimes(3)
    const finalCardText = JSON.stringify(cardUpdates.at(-1)!.card)
    expect(finalCardText).toContain('后台任务已完成')
  })

  test('text-stream edits a single draft card with rate-limit backoff and adapter.send finalizes in place with zero duplicate bubbles', async () => {
    const { transport, createProgress, send, updateRawCard, cardUpdates } = makeMockTransport()
    const adapter = new LarkDeliveryAdapter({
      account: 'bot',
      tenant: 'tenant',
      requireMentionInGroups: true,
      maxTextBytes: 65_536,
      staleAfterMs: 300_000,
    }, transport, {
      showProgress: true,
      progressDetails: 'direct',
      progressForegroundDelayMs: 4_000,
      statusReactions: false,
    })

    const eventId = 'om_user_stream_1'
    await adapter.progress({ bindingId: 'b1', eventId, target, origin: 'foreground', update: { kind: 'started' } })
    // First text-stream cancels deferred progress card and opens 1 draft card with cursor
    await adapter.progress({
      bindingId: 'b1',
      eventId,
      target,
      origin: 'foreground',
      update: { kind: 'text-stream', text: '这是一段较长的流式回答初稿，正在持续输出中…' },
    })
    expect(createProgress).toHaveBeenCalledTimes(0)
    expect(send).toHaveBeenCalledTimes(1)
    const draftMessageId = (await send.mock.results[0]!.value as { messageId: string }).messageId

    // Simulate 3 rate-limit strikes on subsequent streaming edits -> stops streaming without crashing
    let strikes = 0
    updateRawCard.mockImplementation(async (messageId: string, card: Readonly<Record<string, unknown>>) => {
      if (strikes < 3) {
        strikes += 1
        throw Object.assign(new Error('rate limited 429'), { code: 'rate_limited' })
      }
      cardUpdates.push({ messageId, card })
    })

    // Trigger rate-limit handling (note: initial minIntervalMs is 400ms; wait >400ms before strike 1)
    await new Promise(r => setTimeout(r, 420))
    await adapter.progress({
      bindingId: 'b1',
      eventId,
      target,
      origin: 'foreground',
      update: { kind: 'text-stream', text: '流式回答第二段内容更新，触发第一次限流退避' },
    })
    expect(strikes).toBe(1)

    // Final adapter.send() must finalize that EXACT draftMessageId in place via updateRawCard -> ZERO duplicate bubble!
    strikes = 3
    const intent: OutboundIntent = {
      idempotencyKey: 'idem-stream-1',
      bindingId: 'b1',
      target,
      text: '这是最终完整版回复正文（已收口，无游标）。',
      format: 'markdown',
      replyToEventId: eventId,
    }
    const result = await adapter.send(intent, new AbortController().signal)
    expect(result).toEqual({ outcome: 'accepted', providerMessageId: draftMessageId })
    // Total transport.send calls remains strictly 1 (no duplicate bubble!)
    expect(send).toHaveBeenCalledTimes(1)
    expect(cardUpdates.length).toBeGreaterThanOrEqual(1)
    expect(cardUpdates.at(-1)!.messageId).toBe(draftMessageId)
    const finalJson = JSON.stringify(cardUpdates.at(-1)!.card)
    expect(finalJson).toContain('这是最终完整版回复正文')
    expect(finalJson).not.toContain('▍')
  })
})
