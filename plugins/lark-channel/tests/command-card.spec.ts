import { createHash } from 'node:crypto'
import { describe, expect, test, vi } from 'vitest'
import {
  DELIVERY_COMMAND_CATALOG,
  formatDeliverySessionHelp,
  type DeliveryAdapterContext,
  type OutboundIntent,
} from '@dsh-ray/assistant-delivery'
import { LarkDeliveryAdapter } from '../src/adapter.ts'
import { tryBuildLarkCommandCard } from '../src/command-card.ts'
import { LARK_APPROVAL_CARD_MAX_BYTES, renderLarkMessage } from '../src/sdk.ts'
import {
  LarkTransportError,
  type LarkSendInput,
  type LarkSendOptions,
  type LarkTransport,
  type LarkTransportHandlers,
} from '../src/types.ts'

function cardElements(value: unknown): Array<Record<string, unknown>> {
  if (Array.isArray(value)) return value.flatMap(cardElements)
  if (value === null || typeof value !== 'object') return []
  const record = value as Record<string, unknown>
  return [record, ...Object.values(record).flatMap(cardElements)]
}

function makeIntent(overrides: Partial<OutboundIntent> = {}): OutboundIntent {
  return {
    idempotencyKey: 'cmd-1',
    bindingId: 'binding-1',
    target: {
      principal: { channel: 'lark', account: 'primary-bot', tenant: 'tenant-a', user: 'ou_owner' },
      conversation: { channel: 'lark', account: 'primary-bot', tenant: 'tenant-a', kind: 'dm', chat: 'oc_dm' },
    },
    text: 'reply',
    format: 'plain',
    replyToEventId: 'om_in',
    ...overrides,
  }
}

describe('tryBuildLarkCommandCard & command card rendering', () => {
  test('builds Card 2.0 help cards with grouped markdown commands and plain_text preset descriptions', () => {
    const hostileDesc = '**evil** [click](https://evil.invalid) <at user_id="all">all</at>'
    const text = [
      '会话命令：',
      '- /stop：停止当前任务，保留会话与已完成上下文',
      '- /help：显示当前实际可用命令。',
      '',
      'DSH / 当前 preset 命令：',
      `- /compact：${hostileDesc}`,
    ].join('\n')

    const commandCard = tryBuildLarkCommandCard(text)
    expect(commandCard).toBeDefined()
    const rendered = renderLarkMessage({ commandCard: commandCard! })
    expect(rendered.msgType).toBe('interactive')
    const card = JSON.parse(rendered.content) as {
      schema: string
      config: { summary: { content: string } }
      header: { template: string; icon: { tag: string; token: string } }
      body: { elements: Array<Record<string, unknown>> }
    }
    expect(card.schema).toBe('2.0')
    expect(card.config.summary.content.length).toBeGreaterThanOrEqual(8)
    expect(card.config.summary.content.length).toBeLessThanOrEqual(60)
    expect(card.header.template).toBe('blue')
    expect(card.header.icon).toEqual({ tag: 'standard_icon', token: 'info_outlined' })

    const elements = cardElements(card.body.elements)
    expect(elements.some(el => el.tag === 'note' || el.tag === 'action' || el.tag === 'form')).toBe(false)
    expect(elements.filter(el => el.tag === 'interactive_container').every(el =>
      Array.isArray(el.behaviors) && el.behaviors.length === 0)).toBe(true)

    const markdownText = elements
      .filter(el => el.tag === 'markdown')
      .map(el => String(el.content ?? ''))
      .join('\n')
    expect(markdownText).toContain('`/stop`')
    expect(markdownText).toContain('`/help`')
    expect(markdownText).not.toContain('`/new`')
    expect(markdownText).not.toContain(hostileDesc)

    expect(elements.some(el => el.tag === 'div'
      && (el.text as { tag?: unknown; content?: unknown } | undefined)?.tag === 'plain_text'
      && (el.text as { content?: unknown } | undefined)?.content === `/compact：${hostileDesc}`)).toBe(true)
  })

  test('builds Card 2.0 status and unreadable-session cards with dynamic values in plain_text', () => {
    const hostileModel = '**gpt-fake** [link](https://evil.invalid)'
    const statusText = [
      '当前会话',
      '- 状态：运行中',
      '- 上下文消息：14',
      '- 已记录轮次：5',
      `- 模型：${hostileModel}`,
      '',
      '对话记忆与上下文会自动持续整理衔接；/stop 只停止当前任务，不清空上下文。',
    ].join('\n')

    const renderedStatus = renderLarkMessage({ commandCard: tryBuildLarkCommandCard(statusText)! }).content
    expect(renderedStatus).not.toContain('/new')
    expect(renderedStatus).not.toContain('空白新')
    expect(renderedStatus).not.toMatch(/第\s*\d+\s*代/u)
    const statusCard = JSON.parse(renderedStatus) as Record<string, unknown>
    const statusElements = cardElements(statusCard)
    const columnSet = statusElements.find(el => el.tag === 'column_set') as {
      columns: Array<{ width: string; weight: number }>
    } | undefined
    expect(columnSet?.columns).toHaveLength(2)
    expect(columnSet?.columns.every(col => col.width === 'weighted' && col.weight === 1)).toBe(true)
    expect(statusElements
      .filter(el => el.tag === 'markdown')
      .some(el => String(el.content ?? '').includes(hostileModel))).toBe(false)
    expect(statusElements.some(el => el.tag === 'div'
      && (el.text as { tag?: unknown; content?: unknown } | undefined)?.tag === 'plain_text'
      && (el.text as { content?: unknown } | undefined)?.content === hostileModel)).toBe(true)

    const unreadableText = [
      '当前会话暂时无法恢复；原历史未删除。',
      '- 诊断：**corrupted** [link](https://evil.invalid)',
      '',
      '请先修复或升级对应 DSH 插件后重试；原历史记录已完整保留，恢复后将自动衔接。',
    ].join('\n')
    const unreadableCard = JSON.parse(renderLarkMessage({ commandCard: tryBuildLarkCommandCard(unreadableText)! }).content) as {
      header: { template: string; icon: { token: string } }
      body: unknown
    }
    expect(unreadableCard.header.template).toBe('orange')
    expect(unreadableCard.header.icon.token).toBe('warning_outlined')
    expect(cardElements(unreadableCard.body).some(el => el.tag === 'div'
      && (el.text as { tag?: unknown; content?: unknown } | undefined)?.tag === 'plain_text'
      && String((el.text as { content?: unknown } | undefined)?.content ?? '').includes('**corrupted**'))).toBe(true)
  })

  test('builds Card 2.0 /version, /autonomy, /learning, and /feedback cards with plain_text dynamic payloads', () => {
    const versionText = [
      '助手版本：dsh-ray v0.2.0（CLI v0.2.0）',
      'Host（@deepseek-ai/dsh）：运行 0.2.2；绑定 0.2.2（ready）',
      '当前 Profile：assistant',
      '插件概览：核心插件 36 个；自演进插件 1 个（启用 1 个）',
      '自演进插件列表：**evil-plugin**@0.1.0',
      '自迭代演进统计（已采集）：',
      '- 累计自迭代次数：11',
    ].join('\n')

    const samples = [
      versionText,
      '自迭代控制命令（仅限 owner，不进入模型）：\n- /autonomy enable（或「开启自迭代」）',
      '已开启 profile assistant 的自迭代能力（更新 3 项配置）。',
      '当前身份不是此会话的 owner；本次自迭代控制未执行。',
      '学习控制命令：\n- /learning status：查看当前工作区与 preset 的学习状态。',
      '组件状态：已启用\n管理员开关：已开启\n收集状态：运行中\nowner 控制：未暂停\n- 已保存信号：3',
      '当前 owner 与 lineage 的 T1 偏好摘要（不含原始内容）：\n- key=response.verbosity\n  value=**concise**',
      '已暂停当前工作区与 preset 的偏好学习。\n\n组件状态：已启用\n收集状态：已暂停',
      '尚未删除任何学习记录。若确定永久删除当前工作区与 preset 的记录，请发送 /learning forget confirm。',
      '反馈命令：\n- 回复一条自动化或普通 Agent 任务结果，并发送 /feedback achieved|partial|not-achieved（记录该次任务结果）',
      '当前任务反馈：**achieved**，版本 1。\n继续回复原任务结果：\n/feedback status',
      '已把该次任务结果记录为 achieved；同一次任务只计一票。',
      '当前身份不能提交反馈；本次反馈未记录。',
    ]

    for (const sample of samples) {
      const commandCard = tryBuildLarkCommandCard(sample)
      expect(commandCard).toBeDefined()
      const card = JSON.parse(renderLarkMessage({ commandCard: commandCard! }).content) as {
        schema: string
        config: { summary: { content: string } }
        body: { elements: Array<Record<string, unknown>> }
      }
      expect(card.schema).toBe('2.0')
      expect(card.config.summary.content.length).toBeGreaterThanOrEqual(8)
      expect(card.config.summary.content.length).toBeLessThanOrEqual(60)
      const elements = cardElements(card.body.elements)
      expect(elements.some(el => el.tag === 'note' || el.tag === 'action' || el.tag === 'form')).toBe(false)
      const markdownText = elements
        .filter(el => el.tag === 'markdown')
        .map(el => String(el.content ?? ''))
        .join('\n')
      expect(markdownText).not.toContain('**evil-plugin**')
      expect(markdownText).not.toContain('**concise**')
      expect(markdownText).not.toContain('https://evil.invalid')
      expect(markdownText).not.toContain('**achieved**')
    }
  })

  test('ignores arbitrary plain strings, /learning export JSON, and oversized texts', () => {
    expect(tryBuildLarkCommandCard('')).toBeUndefined()
    expect(tryBuildLarkCommandCard('hello')).toBeUndefined()
    expect(tryBuildLarkCommandCard('delegated:disableSelfIteration:true')).toBeUndefined()

    const learningExport = JSON.stringify({
      format: 'dsh-preference-learning',
      records: [],
      version: 1,
    }, null, 2)
    expect(tryBuildLarkCommandCard(learningExport)).toBeUndefined()

    const hugeText = `当前 owner 与 lineage 的 T1 偏好摘要（不含原始内容）：\n- ${'a'.repeat(21 * 1_024)}`
    expect(tryBuildLarkCommandCard(hugeText)).toBeUndefined()
  })
})

describe('LarkDeliveryAdapter command card routing & fallback', () => {
  function makeTransport(sendImpl?: LarkTransport['send']) {
    const send = vi.fn(sendImpl ?? (async (_chatId: string, _input: LarkSendInput, _options?: LarkSendOptions) => ({
      messageId: 'om_sent',
    })))
    const transport: LarkTransport = {
      subscribe: (_handlers: LarkTransportHandlers) => () => {},
      connect: async () => {},
      disconnect: async () => {},
      addReaction: async () => 'reaction-1',
      createProgress: async () => ({ cotId: 'cot-1', messageId: 'om_cot' }),
      writeProgress: async () => {},
      uploadTextFile: vi.fn(async () => 'file_v2_uploaded'),
      send,
    }
    return { transport, send }
  }

  test('routes plain slash-command replies as commandCard, preserves markdown/attachments/synthetic plain text, and falls back on format_error', async () => {
    const { transport, send } = makeTransport()
    const adapter = new LarkDeliveryAdapter({
      account: 'primary-bot',
      tenant: 'tenant-a',
      requireMentionInGroups: true,
      maxTextBytes: 65_536,
      staleAfterMs: 60_000,
    }, transport, { now: () => 1_000 })
    await adapter.start({ accept: vi.fn(), receipt: vi.fn() } as unknown as DeliveryAdapterContext)

    const helpText = '会话命令：\n- /stop：停止当前任务，保留会话与已完成上下文'
    await expect(adapter.send(makeIntent({ idempotencyKey: 'help-1', text: helpText, format: 'plain' }),
      new AbortController().signal)).resolves.toEqual({ outcome: 'accepted', providerMessageId: 'om_sent' })
    expect(send).toHaveBeenLastCalledWith('oc_dm', {
      commandCard: expect.objectContaining({ title: '可用命令与操作指南' }),
    }, expect.objectContaining({ requestKey: 'help-1' }))

    await adapter.send(makeIntent({ idempotencyKey: 'md-1', text: helpText, format: 'markdown' }),
      new AbortController().signal)
    expect(send).toHaveBeenLastCalledWith('oc_dm', { markdown: helpText }, expect.objectContaining({ requestKey: 'md-1' }))

    await adapter.send(makeIntent({ idempotencyKey: 'plain-1', text: 'delegated:disableSelfIteration:true', format: 'plain' }),
      new AbortController().signal)
    expect(send).toHaveBeenLastCalledWith('oc_dm', { text: 'delegated:disableSelfIteration:true' },
      expect.objectContaining({ requestKey: 'plain-1' }))

    await adapter.send(makeIntent({
      idempotencyKey: 'att-1',
      text: helpText,
      format: 'plain',
      attachment: {
        kind: 'text',
        name: 'help.txt',
        mediaType: 'text/plain',
        text: helpText,
        sha256: createHash('sha256').update(helpText, 'utf8').digest('hex'),
      },
    }), new AbortController().signal)
    expect(send).toHaveBeenNthCalledWith(4, 'oc_dm', { fileKey: 'file_v2_uploaded' },
      expect.objectContaining({ requestKey: 'att-1:attachment' }))
    expect(send).toHaveBeenLastCalledWith('oc_dm', { text: helpText },
      expect.objectContaining({ requestKey: 'att-1' }))

    send.mockRejectedValueOnce(new LarkTransportError('format_error', 'rejected command card'))
    send.mockResolvedValueOnce({ messageId: 'om_fallback' })
    await expect(adapter.send(makeIntent({ idempotencyKey: 'help-fallback', text: helpText, format: 'plain' }),
      new AbortController().signal)).resolves.toEqual({ outcome: 'accepted', providerMessageId: 'om_fallback' })
    expect(send).toHaveBeenLastCalledWith('oc_dm', { text: helpText },
      expect.objectContaining({ requestKey: 'help-fallback:command-card-fallback' }))

    const oversizedBoundaryCard = tryBuildLarkCommandCard(
      `当前 owner 与 lineage 的 T1 偏好摘要（不含原始内容）：\n- ${'a'.repeat(19 * 1_024)}`,
    )
    expect(oversizedBoundaryCard).toBeDefined()
    expect(Buffer.byteLength(renderLarkMessage({ commandCard: oversizedBoundaryCard! }).content, 'utf8'))
      .toBeLessThan(LARK_APPROVAL_CARD_MAX_BYTES)
  })

  test('renders /update, /upgrade, /help with /update, usage warnings, and completion/rollback notices as Card 2.0', () => {
    const helpWithUpdate = tryBuildLarkCommandCard([
      '会话命令：',
      '- /stop：停止当前任务，保留会话与已完成上下文',
      '- /update（/upgrade）：在后台升级整体助手并自动重启恢复（仅限 owner）；不进入模型。',
      '- /help：显示当前实际可用命令。',
    ].join('\n'))
    expect(helpWithUpdate).toBeDefined()
    const helpRendered = renderLarkMessage({ commandCard: helpWithUpdate! }).content
    expect(helpRendered).toContain('/update')

    const launchingCard = tryBuildLarkCommandCard(
      '🔄 已启动后台自动升级与服务恢复（v0.2.0 -> v0.2.2），完成后服务将自动重启恢复并通知结果，全程无需人工干预。',
    )
    expect(launchingCard).toMatchObject({ template: 'green' })

    const currentCard = tryBuildLarkCommandCard('当前已是最新版本 v0.2.2 且服务运行正常，无需升级。')
    expect(currentCard).toMatchObject({ template: 'green' })

    const completedCard = tryBuildLarkCommandCard('✅ 自动升级完成：当前版本 v0.2.2，服务已恢复运行。')
    expect(completedCard).toMatchObject({ template: 'green' })

    const usageWarnCard = tryBuildLarkCommandCard('用法：/update 或 /upgrade（不接受额外参数）；如需升级并恢复整体助手，请直接发送 /update。')
    expect(usageWarnCard).toMatchObject({ template: 'orange' })

    const failedCard = tryBuildLarkCommandCard('⚠️ 自动升级失败并已回滚保护：doctor failed')
    expect(failedCard).toMatchObject({ template: 'orange' })
  })

  test('renders dedicated upgrade lifecycle & actionable error cards safely with plain_text payloads', () => {
    const hostilePayload = '**evil** [link](https://evil.invalid)'
    const cases: Array<{
      text: string
      expectedTitle: string
      expectedTemplate: 'green' | 'blue' | 'orange'
      expectedSectionHeadings: string[]
      expectFooter?: boolean
    }> = [
      {
        text: `🔄 已启动后台自动升级与服务恢复（v0.3.0 -> v0.3.1），${hostilePayload}`,
        expectedTitle: '助手升级已启动',
        expectedTemplate: 'green',
        expectedSectionHeadings: ['升级进度'],
      },
      {
        text: `🔄 后台自动升级与服务恢复正在进行中，${hostilePayload}`,
        expectedTitle: '助手升级进行中',
        expectedTemplate: 'blue',
        expectedSectionHeadings: ['当前状态'],
      },
      {
        text: `✅ 自动升级完成：当前版本 v0.3.2，${hostilePayload}`,
        expectedTitle: '助手升级完成',
        expectedTemplate: 'green',
        expectedSectionHeadings: ['升级结果'],
      },
      {
        text: `当前已是最新版本 v0.3.2，${hostilePayload}`,
        expectedTitle: '助手已是最新版本',
        expectedTemplate: 'green',
        expectedSectionHeadings: ['版本检查'],
      },
      {
        text: `⚠️ 自动升级失败并已回滚保护：${hostilePayload}`,
        expectedTitle: '助手升级失败（已自动回滚）',
        expectedTemplate: 'orange',
        expectedSectionHeadings: ['失败原因与恢复状态'],
        expectFooter: true,
      },
      {
        text: [
          `升级整体助手未完成：${hostilePayload}`,
          '请按以下方式操作：',
          '- 一键升级 CLI 与全部 Profile：在助手主机终端执行 dsh-ray update --all --yes',
          '- 仅升级单个 Profile：在主机终端执行 dsh-ray upgrade --profile web --yes',
        ].join('\n'),
        expectedTitle: '助手升级未完成',
        expectedTemplate: 'orange',
        expectedSectionHeadings: ['原因说明', '操作指引'],
        expectFooter: true,
      },
      {
        text: '用法：/update 或 /upgrade（不接受额外参数）；如需升级并恢复整体助手，请直接发送 /update。',
        expectedTitle: '助手升级命令用法',
        expectedTemplate: 'orange',
        expectedSectionHeadings: ['使用方式'],
      },
    ]

    for (const c of cases) {
      const commandCard = tryBuildLarkCommandCard(c.text)
      expect(commandCard).toBeDefined()
      expect(commandCard?.title).toBe(c.expectedTitle)
      expect(commandCard?.template).toBe(c.expectedTemplate)
      expect(commandCard?.sections.map(s => s.heading)).toEqual(c.expectedSectionHeadings)
      if (c.expectFooter) expect(commandCard?.footer).toBeTruthy()

      const card = JSON.parse(renderLarkMessage({ commandCard: commandCard! }).content) as {
        schema: string
        config: { summary: { content: string } }
        body: { elements: Array<Record<string, unknown>> }
      }
      expect(card.schema).toBe('2.0')
      expect(card.config.summary.content.length).toBeGreaterThanOrEqual(8)
      expect(card.config.summary.content.length).toBeLessThanOrEqual(60)
      const elements = cardElements(card.body.elements)
      expect(elements.some(el => el.tag === 'note' || el.tag === 'action' || el.tag === 'form')).toBe(false)
      const markdownText = elements
        .filter(el => el.tag === 'markdown')
        .map(el => String(el.content ?? ''))
        .join('\n')
      expect(markdownText).not.toContain('**evil**')
      expect(markdownText).not.toContain('https://evil.invalid')
    }
  })

  test('renders optional Ray Self Model section inside /status card without changing legacy /status cards', () => {
    const rayStatusText = [
      '当前会话',
      '- 状态：空闲',
      '- 上下文消息：6',
      '- 已记录轮次：2',
      '- 模型：deepseek / deepseek-reasoner',
      '',
      '自我模型（Ray Home）',
      '- 身份：文鳐（v1）',
      '- 家目录：/data/ray',
      '- 自述：喜欢先给结论再展开细节',
      '- 阶段目标：建立独立之家',
      '- 长期理想：成为真正陪伴并替你分担事务的助手',
      '',
      '对话记忆与上下文会自动持续整理衔接；/stop 只停止当前任务，不清空上下文。',
    ].join('\n')

    const card = tryBuildLarkCommandCard(rayStatusText)
    expect(card).toBeDefined()
    expect(card?.sections.some(s => s.heading === '自我模型（Ray Home）')).toBe(true)
    const rendered = renderLarkMessage({ commandCard: card! }).content
    expect(rendered).toContain('文鳐（v1）')
    expect(rendered).toContain('/data/ray')
    expect(rendered).toContain('成为真正陪伴并替你分担事务的助手')
  })

  test('renders Token 消耗 and 自我模型（Ray Home） as distinct plain_text sections in /status card', () => {
    const hostileValue = '**999,999** [fake](https://evil.invalid)'
    const statusWithTokens = [
      '当前会话',
      '- 状态：空闲',
      '- 上下文消息：6',
      '- 已记录轮次：2',
      '- 模型：deepseek / deepseek-reasoner',
      '',
      'Token 消耗',
      '- 当天消耗（2026-12-10）：13,023 tokens（对话 12,345 · 做梦/自主思考 678）',
      `- 累计总消耗：${hostileValue}`,
      '- 自主思考/做梦额度：正常对话不限额；今日自由精力剩余 199,322 / 200,000 tokens（自由思考已降噪休眠，正常对话不受影响）',
      '',
      '自我模型（Ray Home）',
      '- 身份：文鳐（v1）',
      '- 家目录：/data/ray',
      '',
      '对话记忆与上下文会自动持续整理衔接；/stop 只停止当前任务，不清空上下文。',
    ].join('\n')

    const card = tryBuildLarkCommandCard(statusWithTokens)
    expect(card).toBeDefined()
    expect(card?.sections.map(s => s.heading)).toEqual(['当前模型', 'Token 消耗', '自我模型（Ray Home）'])
    const tokenSection = card?.sections.find(s => s.heading === 'Token 消耗')
    expect(tokenSection?.items).toHaveLength(3)
    const raySection = card?.sections.find(s => s.heading === '自我模型（Ray Home）')
    expect(raySection?.items).toHaveLength(2)

    const rendered = renderLarkMessage({ commandCard: card! }).content
    const parsed = JSON.parse(rendered) as Record<string, unknown>
    const elements = cardElements(parsed)
    expect(elements
      .filter(el => el.tag === 'markdown')
      .some(el => String(el.content ?? '').includes(hostileValue))).toBe(false)
    expect(elements.some(el => el.tag === 'div'
      && (el.text as { tag?: unknown; content?: unknown } | undefined)?.tag === 'plain_text'
      && String((el.text as { content?: unknown } | undefined)?.content ?? '').includes(hostileValue))).toBe(true)

    const growthReportText = [
      'Ray 独立成长度量报告（身体内核不可篡改口径 · 2026-12-10）：',
      `【今日精力账本】Owner=${hostileValue} tokens（不限额）｜自由精力=170000/200000 tokens（基准=1000000×20%）（自由精力已进入休眠降噪 wind-down）`,
    ].join('\n')
    const growthCard = tryBuildLarkCommandCard(growthReportText)
    expect(growthCard).toBeDefined()
    expect(growthCard?.title).toBe('Ray 独立成长度量报告')
    const growthRendered = renderLarkMessage({ commandCard: growthCard! }).content
    const growthParsed = JSON.parse(growthRendered) as Record<string, unknown>
    expect(growthParsed).toMatchObject({ schema: '2.0' })
    const growthElements = cardElements(growthParsed)
    expect(growthElements
      .filter(el => el.tag === 'markdown')
      .some(el => String(el.content ?? '').includes(hostileValue))).toBe(false)
    expect(growthElements.some(el => el.tag === 'div'
      && (el.text as { tag?: unknown; content?: unknown } | undefined)?.tag === 'plain_text'
      && String((el.text as { content?: unknown } | undefined)?.content ?? '').includes(hostileValue))).toBe(true)
  })

  test('renders every canonical Delivery command including /workflow, /veto, /tickets and keeps unknown bullets in plain_text', () => {
    const helpText = formatDeliverySessionHelp([])
    const card = tryBuildLarkCommandCard(helpText)
    expect(card).toBeDefined()
    const rendered = renderLarkMessage({ commandCard: card! }).content
    for (const descriptor of DELIVERY_COMMAND_CATALOG) {
      expect(rendered).toContain(`\`/${descriptor.name}\``)
    }
    expect(rendered).not.toContain('`/new`')
    expect(rendered).not.toContain('`/clear`')
    expect(rendered).toContain('`/workflow`')
    expect(rendered).toContain('`/veto`')
    expect(rendered).toContain('`/tickets`')
    expect(rendered).toContain('`/permission`')
    expect(rendered).toContain('`/config`')

    const hostileUnknown = '**evil** [click](https://evil.invalid)'
    const cardWithUnknown = tryBuildLarkCommandCard([
      '会话命令：',
      '- /stop：停止当前任务，保留会话与已完成上下文',
      `- /unknown_cmd：${hostileUnknown}`,
    ].join('\n'))
    expect(cardWithUnknown).toBeDefined()
    const parsed = JSON.parse(renderLarkMessage({ commandCard: cardWithUnknown! }).content) as {
      body: { elements: Array<Record<string, unknown>> }
    }
    const elements = cardElements(parsed.body.elements)
    const markdownText = elements
      .filter(el => el.tag === 'markdown')
      .map(el => String(el.content ?? ''))
      .join('\n')
    expect(markdownText).toContain('`/stop`')
    expect(markdownText).not.toContain('`/new`')
    expect(markdownText).not.toContain(hostileUnknown)
    expect(elements.some(el => el.tag === 'div'
      && (el.text as { tag?: unknown; content?: unknown } | undefined)?.tag === 'plain_text'
      && (el.text as { content?: unknown } | undefined)?.content === `/unknown_cmd：${hostileUnknown}`)).toBe(true)
  })
})
