import { Context } from '@deepseek-ai/cordis'
import type { ConfigPickerActionInput, ConfigPickerActionResult, ConfigPickerIntent } from '@dsh-ray/assistant-delivery'
import { afterEach, describe, expect, test, vi } from 'vitest'
import { LarkDeliveryAdapter } from '../src/adapter.ts'
import {
  buildLarkConfigPickerCardData,
  parseLarkConfigPickerCallback,
  signLarkConfigPickerAction,
  verifyLarkConfigPickerAction,
  LarkConfigPickerError,
} from '../src/config-picker.ts'
import { LARK_UX_VOLATILE_FIELDS, extractLarkUxConfig } from '../src/config.ts'
import plugin from '../src/index.ts'
import { OfficialLarkTransport, renderLarkMessage } from '../src/sdk.ts'
import type {
  LarkCardAction,
  LarkTransport,
  LarkTransportHandlers,
} from '../src/types.ts'

const VOLATILE_WRITE = Symbol.for('cosmokit.volatile.write')
const TEST_SECRET = 'lark-config-picker-test-secret-0123456789'

function samplePicker(overrides: Partial<ConfigPickerIntent> = {}): ConfigPickerIntent {
  return {
    operationId: 'cfg-op-1',
    issuedAt: 10_000,
    expiresAt: 100_000,
    bindingVersion: 2,
    sessionId: 'sess-1',
    conversationKind: 'dm',
    activeCategory: 'conversation',
    stateHash: 'a'.repeat(64),
    categories: [
      {
        id: 'conversation',
        label: '对话偏好',
        subtitle: '偏好学习 T1',
        available: true,
        fields: [
          {
            kind: 'select',
            key: 'response.verbosity',
            label: '回复详略',
            currentValue: 'balanced',
            options: [
              { value: 'concise', label: '简洁' },
              { value: 'balanced', label: '适中' },
              { value: 'detailed', label: '详细' },
            ],
          },
          {
            kind: 'select',
            key: 'suggestion.frequency',
            label: '主动建议频率',
            currentValue: 'normal',
            options: [
              { value: 'rare', label: '较少' },
              { value: 'normal', label: '正常' },
            ],
          },
        ],
      },
      {
        id: 'lark',
        label: '飞书体验',
        subtitle: 'dsh-ray-lark-channel',
        available: true,
        namespace: 'dsh-ray-lark-channel',
        revision: 3,
        fields: [
          {
            kind: 'select',
            key: 'showProgress',
            label: '显示过程进度',
            currentValue: 'true',
            options: [
              { value: 'true', label: '开启' },
              { value: 'false', label: '关闭' },
            ],
          },
          {
            kind: 'input',
            key: 'maxTextBytes',
            label: '文本字节上限',
            inputType: 'number',
            currentValue: '131072',
          },
        ],
      },
      {
        id: 'routing',
        label: '模型与编码路由',
        subtitle: 'agent-default-model / ACP',
        available: true,
        namespace: 'dsh-ray-traex-acp-provider',
        revision: 5,
        fields: [
          {
            kind: 'select',
            key: 'defaultModel.route',
            label: '默认模型路由',
            currentValue: 'deepseek/deepseek-chat',
            options: [
              { value: 'deepseek/deepseek-chat', label: 'deepseek/deepseek-chat' },
              { value: 'traex-acp/default', label: 'traex-acp/default' },
            ],
          },
          {
            kind: 'select',
            key: 'traex.agyMode',
            label: 'Antigravity 会话模式',
            currentValue: 'session',
            options: [
              { value: 'session', label: 'session' },
              { value: 'ephemeral', label: 'ephemeral' },
            ],
          },
        ],
      },
      {
        id: 'providers',
        label: 'Provider 与密钥',
        subtitle: 'llm-pi-ai',
        available: overrides.conversationKind !== 'group',
        dmOnly: true,
        ...(overrides.conversationKind === 'group' ? { unavailableReason: '安全限制：仅限在私聊中配置 Provider 与 API Key' } : {}),
        fields: [],
        ...(overrides.conversationKind === 'group'
          ? {}
          : {
              activeProviderId: 'custom_openai',
              providers: [
                {
                  id: 'custom_openai',
                  label: 'Custom OpenAI (custom_openai)',
                  credentialRef: 'CUSTOM_OPENAI_API_KEY',
                  credentialConfigured: true,
                  credentialMasked: 'sk-****1234',
                  credentialWritable: true,
                  fields: [
                    {
                      kind: 'select',
                      key: 'api',
                      label: '协议类型',
                      currentValue: 'openai-completions',
                      options: [
                        { value: 'openai-completions', label: 'OpenAI Completions' },
                        { value: 'anthropic-messages', label: 'Anthropic Messages' },
                      ],
                    },
                    {
                      kind: 'input',
                      key: 'baseURL',
                      label: 'Base URL',
                      inputType: 'text',
                      currentValue: 'https://api.example.com/v1',
                    },
                    {
                      kind: 'input',
                      key: 'apiKeyEnv',
                      label: 'API Key 凭据键名',
                      inputType: 'text',
                      currentValue: 'CUSTOM_OPENAI_API_KEY',
                      statusBadge: '已配置 (sk-****1234)',
                    },
                    {
                      kind: 'input',
                      key: 'apiKey',
                      label: 'API Key（仅写入，不回显）',
                      inputType: 'password',
                      placeholder: '留空则保持当前密钥不变',
                    },
                    {
                      kind: 'input',
                      key: 'models',
                      label: '模型 ID 列表',
                      inputType: 'text',
                      currentValue: 'gpt-4o-mini, gpt-4o',
                    },
                  ],
                },
                {
                  id: '__new__',
                  label: '新增 Provider',
                  isNew: true,
                  fields: [
                    {
                      kind: 'input',
                      key: 'providerId',
                      label: 'Provider ID',
                      inputType: 'text',
                      currentValue: '',
                    },
                    {
                      kind: 'input',
                      key: 'apiKey',
                      label: 'API Key（仅写入，不回显）',
                      inputType: 'password',
                    },
                  ],
                },
              ],
            }),
      },
    ],
    ...overrides,
  }
}

describe('Lark config picker HMAC tokens, Card JSON 2.0, transport form_value, and live UX reload', () => {
  afterEach(() => {
    vi.restoreAllMocks()
    vi.unstubAllEnvs()
  })

  test('signs, verifies, and rejects tampered/expired/non-canonical config picker tokens', () => {
    const basePayload = {
      version: 1 as const,
      channel: 'lark',
      account: 'primary',
      tenant: 'tenant-a',
      operationId: 'cfg-op-1',
      bindingId: 'bind-1',
      bindingVersion: 2,
      sessionId: 'sess-1',
      chatId: 'oc_dm',
      conversationKind: 'dm' as const,
      ownerUser: 'ou_owner',
      issuedAt: 1_000,
      expiresAt: 10_000,
      stateHash: 'a'.repeat(64),
      category: 'lark' as const,
      action: 'submit_form' as const,
      providerId: null,
    }
    const token = signLarkConfigPickerAction(TEST_SECRET, basePayload)
    expect(verifyLarkConfigPickerAction(TEST_SECRET, token, 5_000)).toEqual(basePayload)
    expect(parseLarkConfigPickerCallback({ configPicker: token })).toEqual({ configPicker: token })

    expect(() => parseLarkConfigPickerCallback({ configPicker: token, extra: true })).toThrow(LarkConfigPickerError)
    expect(() => verifyLarkConfigPickerAction(TEST_SECRET, token, 10_000)).toThrowError(/expired/u)
    expect(() => verifyLarkConfigPickerAction(TEST_SECRET, `${token.slice(0, -2)}AA`, 5_000)).toThrow(LarkConfigPickerError)
    expect(() => signLarkConfigPickerAction('short', basePayload)).toThrow(LarkConfigPickerError)
  })

  test('renders mobile-friendly Card JSON 2.0 passing validate_card.ts across all 4 categories, DM/group, and closed states', () => {
    const route = {
      channel: 'lark',
      account: 'primary',
      tenant: 'tenant-a',
      bindingId: 'bind-1',
      chatId: 'oc_chat',
      ownerUser: 'ou_owner',
    }
    const cards: Record<string, string> = {
      conversation: renderLarkMessage({
        configPicker: buildLarkConfigPickerCardData(samplePicker({ activeCategory: 'conversation' }), TEST_SECRET, route),
      }).content,
      lark: renderLarkMessage({
        configPicker: buildLarkConfigPickerCardData(samplePicker({ activeCategory: 'lark' }), TEST_SECRET, route),
      }).content,
      routing: renderLarkMessage({
        configPicker: buildLarkConfigPickerCardData(samplePicker({ activeCategory: 'routing' }), TEST_SECRET, route),
      }).content,
      providersDm: renderLarkMessage({
        configPicker: buildLarkConfigPickerCardData(
          samplePicker({ activeCategory: 'providers', activeProviderId: 'custom_openai', conversationKind: 'dm' }),
          TEST_SECRET,
          route,
        ),
      }).content,
      providersGroup: renderLarkMessage({
        configPicker: buildLarkConfigPickerCardData(
          samplePicker({ activeCategory: 'providers', conversationKind: 'group' }),
          TEST_SECRET,
          route,
        ),
      }).content,
      closed: renderLarkMessage({
        configPickerClosed: { summary: '配置面板已关闭' },
      }).content,
    }

    for (const [name, content] of Object.entries(cards)) {
      expect(Buffer.byteLength(content, 'utf8'), `${name} byte budget`).toBeLessThanOrEqual(28 * 1024)
      const parsed = JSON.parse(content) as {
        schema?: string
        body?: { elements?: Array<Record<string, unknown>> }
      }
      expect(parsed.schema, name).toBe('2.0')
      const elements = parsed.body?.elements ?? []
      for (const el of elements) {
        if (el.tag === 'column_set') {
          const cols = (el.columns as Array<Record<string, unknown>> | undefined) ?? []
          for (const col of cols) expect(col.weight, `${name} column_set weight`).toBe(1)
        }
        if (el.tag === 'select_static') {
          expect(Array.isArray(el.behaviors), `${name} select_static behaviors`).toBe(true)
          expect(el).not.toHaveProperty('label')
          expect(el).not.toHaveProperty('label_position')
        }
        if (el.tag === 'form') {
          const formEls = (el.elements as Array<Record<string, unknown>> | undefined) ?? []
          for (const fel of formEls) {
            if (fel.tag === 'select_static') {
              expect(fel.behaviors).toEqual([])
              expect(fel).not.toHaveProperty('label')
              expect(fel).not.toHaveProperty('label_position')
            }
          }
          expect(formEls.some(fel => fel.tag === 'button' && fel.form_action_type === 'submit'), `${name} submit button`).toBe(true)
        }
      }
    }

    const providersGroupParsed = JSON.parse(cards.providersGroup!) as { body: { elements: Array<Record<string, unknown>> } }
    expect(providersGroupParsed.body.elements.some(el => el.tag === 'form')).toBe(false)
    expect(cards.providersGroup!).toContain('仅限机器人私聊（DM）')

    const providersDmParsed = JSON.parse(cards.providersDm!) as { body: { elements: Array<Record<string, unknown>> } }
    const form = providersDmParsed.body.elements.find(el => el.tag === 'form') as { elements: Array<Record<string, unknown>> } | undefined
    expect(form).toBeDefined()
    const flattenElements = (list: Array<Record<string, unknown>>): Array<Record<string, unknown>> => list.flatMap(item => [
      item,
      ...(Array.isArray(item.elements) ? flattenElements(item.elements as Array<Record<string, unknown>>) : []),
    ])
    const passwordInput = flattenElements(form!.elements).find(el => el.tag === 'input' && el.name === 'apiKey')
    expect(passwordInput).toBeDefined()
    expect(passwordInput!.input_type).toBe('password')
    expect(passwordInput).not.toHaveProperty('default_value')
    expect(flattenElements(form!.elements).some(el => el.tag === 'input' && el.name === 'providerId')).toBe(false)
    expect(cards.providersDm!).toContain('当前 Provider ID：custom_openai（只读')
    expect(cards.providersDm!).not.toContain('secret-value')

    const providersNewCard = renderLarkMessage({
      configPicker: buildLarkConfigPickerCardData(
        samplePicker({ activeCategory: 'providers', activeProviderId: '__new__', conversationKind: 'dm' }),
        TEST_SECRET,
        route,
      ),
    }).content
    const providersNewParsed = JSON.parse(providersNewCard) as { body: { elements: Array<Record<string, unknown>> } }
    const newForm = providersNewParsed.body.elements.find(el => el.tag === 'form') as { elements: Array<Record<string, unknown>> }
    expect(flattenElements(newForm.elements).some(el => el.tag === 'input' && el.name === 'providerId')).toBe(true)
  })

  test('OfficialLarkTransport preserves formValue and inputValue with includeRaw without logging secrets', async () => {
    const consoleSpy = vi.spyOn(console, 'info').mockImplementation(() => {})
    const logSpy = vi.spyOn(console, 'log').mockImplementation(() => {})
    const warnSpy = vi.spyOn(console, 'warn').mockImplementation(() => {})
    const errSpy = vi.spyOn(console, 'error').mockImplementation(() => {})

    const transport = new OfficialLarkTransport({
      appId: 'cli_0123456789abcdef',
      appSecret: 'app-secret-0123456789',
      domain: 'feishu',
      handshakeTimeoutMs: 1_000,
      imageDownloadTimeoutMs: 1_000,
    })
    const cardAction = vi.fn(async (_action: LarkCardAction) => ({ toast: { type: 'success', content: 'ok' } }))
    transport.subscribe({
      message: async () => {},
      cardAction,
      readReceipt: () => {},
      reconnecting: () => {},
      reconnected: () => {},
      error: () => {},
    })

    const dispatcher = (transport as unknown as {
      dispatcher: { handles: Map<string, (data: unknown) => Promise<unknown>> }
    }).dispatcher
    const handler = dispatcher.handles.get('card.action.trigger')!
    const secretVal = 'sk-top-secret-api-key-999'
    await handler({
      operator: { open_id: 'ou_owner', user_id: 'u1', union_id: 'un1' },
      token: 'cb-token',
      action: {
        value: { configPicker: 'signed-token' },
        tag: 'button',
        form_value: {
          providerId: 'custom_openai',
          apiKey: secretVal,
        },
        input_value: 'typed-input',
      },
      context: {
        open_message_id: 'om_card_1',
        open_chat_id: 'oc_dm',
      },
    })

    expect(cardAction).toHaveBeenCalledOnce()
    const received = cardAction.mock.calls[0]![0]
    expect(received.formValue).toEqual({
      providerId: 'custom_openai',
      apiKey: secretVal,
    })
    expect(received.inputValue).toBe('typed-input')
    for (const spy of [consoleSpy, logSpy, warnSpy, errSpy]) {
      expect(JSON.stringify(spy.mock.calls)).not.toContain(secretVal)
    }
  })

  test('LarkDeliveryAdapter routes config-picker callbacks, isolates apiKey as ephemeralSecret, and handles group/non-owner guards without logging secrets', async () => {
    let handlers!: LarkTransportHandlers
    const transport: LarkTransport = {
      subscribe: h => { handlers = h; return () => {} },
      connect: async () => {},
      disconnect: async () => {},
      addReaction: async () => 'r1',
      createProgress: async () => ({ cotId: 'c1', messageId: 'om_c1' }),
      writeProgress: async () => {},
      send: vi.fn(async () => ({ messageId: 'om_cfg_card_1' })),
    }
    const settleConfigAction = vi.fn(async (_input: ConfigPickerActionInput): Promise<ConfigPickerActionResult> => ({
      ok: true,
      toastType: 'success',
      toastMessage: '已保存 Provider 配置与凭据',
      configPicker: samplePicker({ activeCategory: 'providers', activeProviderId: 'custom_openai' }),
    }))
    const adapter = new LarkDeliveryAdapter({
      account: 'primary',
      tenant: 'tenant-a',
      requireMentionInGroups: true,
      groupTopicThreads: false,
      maxTextBytes: 32_768,
      staleAfterMs: 300_000,
    }, transport, {
      approvalSecret: TEST_SECRET,
      now: () => 50_000,
      settleConfigAction,
    })
    const stop = await adapter.start({ accept: vi.fn(), receipt: vi.fn() })
    try {
      const picker = samplePicker({ activeCategory: 'providers', activeProviderId: 'custom_openai', conversationKind: 'dm' })
      const sent = await adapter.send({
        idempotencyKey: 'cfg-send-1',
        bindingId: 'bind-1',
        target: {
          principal: { channel: 'lark', account: 'primary', tenant: 'tenant-a', user: 'ou_owner' },
          conversation: { channel: 'lark', account: 'primary', tenant: 'tenant-a', kind: 'dm', chat: 'oc_dm' },
        },
        text: 'config',
        format: 'config-picker',
        configPicker: picker,
      }, new AbortController().signal)
      expect(sent).toEqual({ outcome: 'accepted', providerMessageId: 'om_cfg_card_1' })

      const sendMock = transport.send as ReturnType<typeof vi.fn>
      const cardData = (sendMock.mock.calls[0]![1] as { configPicker: ReturnType<typeof buildLarkConfigPickerCardData> }).configPicker

      // Non-owner rejection
      const nonOwnerRes = await handlers.cardAction({
        messageId: 'om_cfg_card_1',
        chatId: 'oc_dm',
        operatorId: 'ou_stranger',
        tag: 'button',
        value: cardData.submitValue,
      }) as { toast?: { content?: string } }
      expect(nonOwnerRes.toast?.content).toContain('仅限配置发起者')
      expect(settleConfigAction).not.toHaveBeenCalled()

      // Submit with apiKey -> stripped from formValues, passed as ephemeralSecret, never echoed in result/toast
      const apiSecret = 'sk-ephemeral-secret-abcdef'
      const warnSpy = vi.spyOn(console, 'warn').mockImplementation(() => {})
      const submitRes = await handlers.cardAction({
        messageId: 'om_cfg_card_1',
        chatId: 'oc_dm',
        operatorId: 'ou_owner',
        tag: 'button',
        value: cardData.submitValue,
        formValue: {
          providerId: 'custom_openai',
          baseURL: 'https://api.example.com/v1',
          apiKey: apiSecret,
        },
      }) as { toast?: { type: string; content: string }; card?: { data?: unknown } }
      expect(settleConfigAction).toHaveBeenCalledOnce()
      const settledArg = settleConfigAction.mock.calls[0]![0] as {
        formValues?: Record<string, string>
        ephemeralSecret?: string
      }
      expect(settledArg.ephemeralSecret).toBe(apiSecret)
      expect(settledArg.formValues).toEqual({
        providerId: 'custom_openai',
        baseURL: 'https://api.example.com/v1',
      })
      expect(JSON.stringify(submitRes)).not.toContain(apiSecret)
      expect(JSON.stringify(warnSpy.mock.calls)).not.toContain(apiSecret)

      // Group providers switch rejection
      const groupPicker = samplePicker({ activeCategory: 'conversation', conversationKind: 'group' })
      const groupCard = buildLarkConfigPickerCardData(groupPicker, TEST_SECRET, {
        channel: 'lark',
        account: 'primary',
        tenant: 'tenant-a',
        bindingId: 'bind-1',
        chatId: 'oc_group',
        ownerUser: 'ou_owner',
      })
      const groupProvidersRes = await handlers.cardAction({
        messageId: 'om_cfg_group_1',
        chatId: 'oc_group',
        operatorId: 'ou_owner',
        tag: 'select_static',
        option: 'providers',
        value: groupCard.switchCategorySelectValue,
      }) as { toast?: { content?: string } }
      expect(groupProvidersRes.toast?.content).toContain('私聊（DM）')

      // Whitespace-padded apiKey trims ephemeralSecret and redacts trimmed, raw, and hex forms in toast/notice/errors
      const paddedSecret = '  sk-padded-secret-123  '
      const trimmedSecret = 'sk-padded-secret-123'
      const trimmedHex = Buffer.from(trimmedSecret, 'utf8').toString('hex')
      settleConfigAction.mockResolvedValueOnce({
        ok: false,
        toastType: 'warning',
        toastMessage: `Keychain failed for ${trimmedSecret} (${trimmedHex})`,
        notice: `Keychain failed for ${trimmedSecret}`,
        configPicker: samplePicker({ activeCategory: 'providers', activeProviderId: 'custom_openai' }),
      })
      const paddedResult = await handlers.cardAction({
        messageId: 'om_cfg_card_1',
        chatId: 'oc_dm',
        operatorId: 'ou_owner',
        tag: 'button',
        value: cardData.submitValue,
        formValue: {
          baseURL: 'https://api.example.com/v1',
          apiKey: paddedSecret,
        },
      }) as { toast?: { content?: string }; card?: { data?: unknown } }
      const lastArg = settleConfigAction.mock.calls.at(-1)![0] as { ephemeralSecret?: string }
      expect(lastArg.ephemeralSecret).toBe(trimmedSecret)
      expect(paddedResult.toast?.content).toBe('Keychain failed for [REDACTED] ([REDACTED])')
      expect(JSON.stringify(paddedResult)).not.toContain(trimmedSecret)
      expect(JSON.stringify(paddedResult)).not.toContain(trimmedHex)

      // Thrown error containing raw or trimmed padded secret is also redacted before recording
      settleConfigAction.mockRejectedValueOnce(new Error(`boom ${paddedSecret} / ${trimmedSecret}`))
      const thrownResult = await handlers.cardAction({
        messageId: 'om_cfg_card_1',
        chatId: 'oc_dm',
        operatorId: 'ou_owner',
        tag: 'button',
        value: cardData.submitValue,
        formValue: {
          apiKey: paddedSecret,
        },
      }) as { toast?: { content?: string } }
      expect(thrownResult.toast?.content).toContain('配置卡片状态已更新')
      expect(JSON.stringify(warnSpy.mock.calls)).not.toContain(trimmedSecret)
      expect(JSON.stringify(warnSpy.mock.calls)).not.toContain(paddedSecret)
    } finally {
      await stop?.()
    }
  })

  test('applies volatile UX flags in-place without disconnecting WebSocket while non-UX changes trigger Cordis restart', async () => {
    vi.stubEnv('LARK_APP_SECRET', 'test-app-secret-0123456789')
    const connectSpy = vi.spyOn(OfficialLarkTransport.prototype, 'connect').mockResolvedValue(undefined)
    const disconnectSpy = vi.spyOn(OfficialLarkTransport.prototype, 'disconnect').mockResolvedValue(undefined)

    const root = new Context()
    const registeredAdapters: Array<{ updateUxConfig?: (next: unknown) => void }> = []
    root.provide('assistantDelivery', {
      registerAdapter: async (adapter: {
        start: (ctx: unknown) => Promise<() => Promise<void>>
      }) => {
        registeredAdapters.push(adapter as { updateUxConfig?: (next: unknown) => void })
        const stop = await adapter.start({ accept: vi.fn(), receipt: vi.fn() })
        return async () => { await stop?.() }
      },
      settleApproval: vi.fn(),
      recoverApprovalSettlement: vi.fn(),
      settleModelSelection: vi.fn(),
      awaitModelSelection: vi.fn(),
      settlePermissionSelection: vi.fn(),
      getModelPickerForCallback: vi.fn(),
      advanceModelPickerForCallback: vi.fn(),
      settleConfigAction: vi.fn(),
    } as never)

    const liveConfig = {
      enabled: true,
      account: 'primary',
      tenant: 'tenant-a',
      appId: 'cli_0123456789abcdef',
      appSecretEnv: 'LARK_APP_SECRET',
      showProgress: true,
      progressDetails: 'direct' as const,
      showBackgroundProgress: false,
      statusReactions: true,
      requireMentionInGroups: true,
      groupTopicThreads: false,
      maxTextBytes: 32_768,
      staleAfterMs: 300_000,
    }
    const fork = await root.plugin(plugin, liveConfig)
    const initialUid = fork.uid
    await vi.waitFor(() => expect(connectSpy).toHaveBeenCalledTimes(1))
    expect(disconnectSpy).toHaveBeenCalledTimes(0)
    expect(LARK_UX_VOLATILE_FIELDS).toHaveLength(8)

    // 1. Mutate Cordis Volatile<T> UX refs in fiber.effectiveConfig + emit loader/volatile-update
    const effective = fork.effectiveConfig as unknown as Record<string, unknown>
    for (const key of ['showProgress', 'requireMentionInGroups', 'maxTextBytes'] as const) {
      const ref = effective[key] as { [VOLATILE_WRITE]?: (value: unknown) => void }
      expect(typeof ref?.[VOLATILE_WRITE], `${key} volatile ref`).toBe('function')
    }

    const activeAdapter = registeredAdapters[0]!
    const updateUxSpy = vi.spyOn(activeAdapter as { updateUxConfig: (next: unknown) => void }, 'updateUxConfig')

    ;(effective.showProgress as { [VOLATILE_WRITE]: (value: boolean) => void })[VOLATILE_WRITE](false)
    ;(effective.requireMentionInGroups as { [VOLATILE_WRITE]: (value: boolean) => void })[VOLATILE_WRITE](false)
    ;(effective.maxTextBytes as { [VOLATILE_WRITE]: (value: number) => void })[VOLATILE_WRITE](65_536)

    const self = Object.create(fork.ctx) as Record<symbol, unknown>
    self[Context.filter] = (owner: Context) => owner.fiber === fork
    fork.ctx.emit(self as unknown as Context, 'loader/volatile-update' as never, [['showProgress'], ['requireMentionInGroups'], ['maxTextBytes']])

    expect(updateUxSpy).toHaveBeenCalledTimes(1)
    expect(updateUxSpy.mock.calls[0]![0]).toEqual(extractLarkUxConfig({
      ...liveConfig,
      showProgress: false,
      requireMentionInGroups: false,
      maxTextBytes: 65_536,
    }))
    expect(connectSpy).toHaveBeenCalledTimes(1)
    expect(disconnectSpy).toHaveBeenCalledTimes(0)

    // 2. Also verify internal/update via fork.update() keeps exact fiber.uid without WebSocket bounce
    await fork.update({
      ...liveConfig,
      showProgress: true,
      progressDetails: 'off',
      statusReactions: false,
      requireMentionInGroups: false,
      maxTextBytes: 65_536,
    })
    expect(fork.uid).toBe(initialUid)
    expect(updateUxSpy).toHaveBeenCalledTimes(2)
    expect(connectSpy).toHaveBeenCalledTimes(1)
    expect(disconnectSpy).toHaveBeenCalledTimes(0)

    // 3. Non-UX identity change falls through to next() and restarts WebSocket cleanly
    await fork.update({
      ...liveConfig,
      appId: 'cli_fedcba9876543210',
    })
    await vi.waitFor(() => expect(connectSpy).toHaveBeenCalledTimes(2))
    expect(disconnectSpy).toHaveBeenCalledTimes(1)

    await root.fiber.dispose()
  })
})
