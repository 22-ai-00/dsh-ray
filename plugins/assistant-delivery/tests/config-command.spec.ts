import { createHash } from 'node:crypto'
import { mkdtemp, rm } from 'node:fs/promises'
import { tmpdir } from 'node:os'
import { join } from 'node:path'
import { DatabaseSync } from 'node:sqlite'
import { pathToFileURL } from 'node:url'
import { Context } from '@deepseek-ai/cordis'
import Loader from '@deepseek-ai/cordis-plugin-loader'
import type { Agent } from '@deepseek-ai/dsh-agent'
import AgentLoop from '@deepseek-ai/dsh-agent-loop'
import { mountAgentLoopTestDependencies } from '@deepseek-ai/dsh-agent-loop-testkit'
import { LlmAdapter, ReasoningEffortId, type GenerateOptions, type LlmModelInfo, type LlmResolvedModelInfo, type StreamChunk } from '@deepseek-ai/dsh-llm'
import { KNOWN_SESSION_EVENT_TYPES, SessionLogOffset, type SessionEvent, type SessionHeader, type SessionId } from '@deepseek-ai/dsh-session'
import { AssistantPolicyService } from '@dsh-ray/assistant-policy'
import { afterEach, describe, expect, test, vi } from 'vitest'
import {
  AssistantDeliveryService,
  DELIVERY_PREFERENCE_PROJECTION_PROTOCOL,
  isAllowedConfigField,
  isExcludedConfigTarget,
  parseConfigDeliveryCommand,
  redactConfigSecret,
  type ConfigPickerActionResult,
  type ConversationRef,
  type DeliveryAdapter,
  type DeliveryLearningControlReceipt,
  type DeliveryLearningControlRequest,
  type DeliveryPreferenceEvent,
  type DeliveryPreferenceRegistration,
  type InboundEnvelope,
  type OutboundFormat,
  type OutboundIntent,
} from '../src/index.ts'
import {
  applyNonPreferenceConfigMutation,
  type SettingsDescriptorLike,
  type SettingsPathOpLike,
} from '../src/config-control.ts'
import { DeliveryStore } from '../src/store.ts'

const roots: string[] = []
const ownerPrincipal = { channel: 'lark', account: 'bot-1', tenant: 'tenant-a', user: 'ou_owner' }
const linkedPrincipal = { channel: 'lark', account: 'bot-1', tenant: 'tenant-a', user: 'ou_linked' }
const dmConversation: ConversationRef = { channel: 'lark', account: 'bot-1', tenant: 'tenant-a', kind: 'dm', chat: 'oc_dm' }
const groupConversation: ConversationRef = { channel: 'lark', account: 'bot-1', tenant: 'tenant-a', kind: 'group', chat: 'oc_group', thread: 'thr_1' }

afterEach(async () => {
  vi.restoreAllMocks()
  await Promise.all(roots.splice(0).map(root => rm(root, { recursive: true, force: true })))
})

class MockLlmAdapter extends LlmAdapter {
  readonly requests: GenerateOptions[] = []
  constructor(private readonly providerLabel: string, private readonly modelIds: readonly string[]) {
    super()
  }
  override providerInfo(provider: string) {
    return { id: provider, name: this.providerLabel }
  }
  override async listModels(provider: string): Promise<readonly LlmModelInfo[]> {
    return this.modelIds.map(id => ({ provider, id, name: id }))
  }
  override async resolveModel(provider: string, model: string): Promise<LlmResolvedModelInfo> {
    return { provider, id: model, name: model }
  }
  override async * stream(options: GenerateOptions): AsyncIterable<StreamChunk> {
    this.requests.push(options)
    yield { type: 'block-start', index: 0, blockType: 'text' }
    yield { type: 'text-delta', index: 0, text: 'ok' }
    yield { type: 'block-end', index: 0, block: { type: 'text', text: 'ok' } }
    yield { type: 'finish', reason: { kind: 'stop' } }
  }
}

class InMemorySettings {
  readonly descriptors = new Map<string, { value: Record<string, unknown>; revision: number }>()
  readonly mutateCalls: Array<{ ns: string; ops: readonly SettingsPathOpLike[] }> = []
  conflictNextForNs: string | undefined

  constructor(initial: Record<string, { value: Record<string, unknown>; revision?: number }> = {}) {
    for (const [ns, entry] of Object.entries(initial)) {
      this.descriptors.set(ns, { value: structuredClone(entry.value), revision: entry.revision ?? 1 })
    }
  }

  describe(): readonly SettingsDescriptorLike[] {
    return [...this.descriptors.entries()].map(([ns, entry]) => ({
      ns,
      value: structuredClone(entry.value),
      revision: entry.revision,
    }))
  }

  async mutate(ns: string, ops: readonly SettingsPathOpLike[], expectedRevision?: number): Promise<void> {
    this.mutateCalls.push({ ns, ops: structuredClone(ops) })
    if (this.conflictNextForNs === ns) {
      this.conflictNextForNs = undefined
      const err = new Error(`revision conflict on ${ns}`)
      err.name = 'SettingsConflictError'
      throw err
    }
    const existing = this.descriptors.get(ns) ?? { value: {}, revision: 0 }
    if (expectedRevision !== undefined && existing.revision !== expectedRevision) {
      const err = new Error(`revision mismatch on ${ns}`)
      err.name = 'SettingsConflictError'
      throw err
    }
    const next = structuredClone(existing.value)
    for (const op of ops) {
      let cursor: Record<string, unknown> = next
      for (let i = 0; i < op.path.length - 1; i += 1) {
        const segment = op.path[i]!
        const child = cursor[segment]
        if (child === null || typeof child !== 'object' || Array.isArray(child)) {
          cursor[segment] = {}
        }
        cursor = cursor[segment] as Record<string, unknown>
      }
      const leaf = op.path.at(-1)!
      if (op.op === 'set') cursor[leaf] = structuredClone(op.value)
      else delete cursor[leaf]
    }
    this.descriptors.set(ns, { value: next, revision: existing.revision + 1 })
  }
}

class InMemoryCredentials {
  private readonly secrets = new Map<string, string>()
  readonly setCalls: Array<{ ref: string; secretLength: number }> = []
  failNextSet: ((ref: string, value: string) => Error) | undefined

  constructor(initial: Record<string, string> = {}) {
    for (const [ref, value] of Object.entries(initial)) this.secrets.set(ref, value)
  }

  async describe(ref: unknown) {
    const key = String(ref)
    const secret = this.secrets.get(key)
    if (secret === undefined) return { configured: false, writable: true }
    return {
      configured: true,
      source: 'credentials-file',
      writable: true,
      masked: secret.length >= 6 ? `${secret.slice(0, 3)}****${secret.slice(-3)}` : '****',
    }
  }

  async set(ref: unknown, value: string): Promise<void> {
    const key = String(ref)
    if (this.failNextSet !== undefined) {
      const buildError = this.failNextSet
      this.failNextSet = undefined
      throw buildError(key, value)
    }
    this.secrets.set(key, value)
    this.setCalls.push({ ref: key, secretLength: value.length })
  }

  peek(ref: string): string | undefined {
    return this.secrets.get(ref)
  }
}

async function drive(service: AssistantDeliveryService): Promise<void> {
  await service.tick()
  await service.whenIdle()
  await service.tick()
  await service.whenIdle()
}

function replyProviderMessageId(service: AssistantDeliveryService, eventId: string, account = 'bot-1'): string {
  const store = (service as unknown as { deliveryStore: DeliveryStore }).deliveryStore
  const inbox = store.getInboxByProviderEvent('lark', account, eventId)
  if (inbox === undefined) throw new Error(`missing inbox for ${eventId}`)
  return `om_${createHash('sha256').update(`inbound:${inbox.id}:reply`).digest('hex').slice(0, 32)}`
}

async function mountConfigHarness(options: {
  withServices?: boolean
  withOwnerConsole?: boolean
  withPreferenceLearning?: boolean
  learningPaused?: boolean
  formats?: readonly OutboundFormat[]
  allowLinked?: boolean
} = {}) {
  const root = await mkdtemp(join(tmpdir(), 'assistant-delivery-config-'))
  roots.push(root)
  const ctx = new Context()
  ctx.baseUrl = pathToFileURL(`${root}/`).href
  await ctx.plugin(Loader, { baseUrl: import.meta.url })
  await mountAgentLoopTestDependencies(ctx, { systemPrompt: { personaPrefix: '' }, tools: { mode: 'native' } })

  const saved = new Map<string, { header: SessionHeader; events: SessionEvent[]; inheritedEventCount: SessionLogOffset }>()
  ctx.on('session/flush', session => {
    saved.set(String(session.id), structuredClone({
      header: session.header,
      events: [...session.snapshotEvents()],
      inheritedEventCount: session.inheritedEventCount,
    }))
  })
  ctx.provide('sessionPersistence' as never, {
    coordinator: {
      assertEventsSupported(_meta: SessionHeader, events: readonly SessionEvent[]) {
        for (const event of events) {
          if (KNOWN_SESSION_EVENT_TYPES.has(event.type) || event.ignorable === true) continue
          throw new Error(`unknown required session event type: ${event.type}`)
        }
      },
    },
    create: async (header: SessionHeader) => {
      saved.set(String(header.id), { header: structuredClone(header), events: [], inheritedEventCount: SessionLogOffset(0) })
      return {
        id: header.id, access: 'write' as const, header: structuredClone(header), inheritedEventCount: SessionLogOffset(0),
        async read() { return { eventState: 'detached' as const, events: [] } },
        async append(events: readonly SessionEvent[]) {
          saved.get(String(header.id))?.events.push(...structuredClone(events))
        },
        async flush() {},
        async close() {},
        async [Symbol.asyncDispose]() {},
      }
    },
    open: async (id: SessionId) => {
      const value = saved.get(String(id))
      if (!value) throw Object.assign(new Error('not found'), { name: 'SessionPersistenceNotFoundError' })
      return {
        id, access: 'write' as const, header: structuredClone(value.header), inheritedEventCount: value.inheritedEventCount,
        async read() { return { eventState: 'detached' as const, events: structuredClone(value.events) } },
        async append(events: readonly SessionEvent[]) { value.events.push(...structuredClone(events)) },
        async flush() {},
        async close() {},
        async [Symbol.asyncDispose]() {},
      }
    },
    flush: async () => {},
    stat: async (id: SessionId) => {
      const value = saved.get(String(id))
      return value ? { header: structuredClone(value.header), revision: '1' } : undefined
    },
    list: async () => [],
  } as never)

  ctx.provide('agentPresets' as never, {
    resolve: async (id?: string) => ({ id: id ?? 'primary' }),
    mount: async (_ctx: Agent['ctx'], id?: string) => ({ id: id ?? 'primary' }),
    presetForSession: () => 'primary',
    select: async () => {},
  } as never)

  const settings = options.withServices === false
    ? undefined
    : new InMemorySettings({
        'dsh-ray-lark-channel': {
          revision: 2,
          value: {
            enabled: true,
            appId: 'cli_0123456789abcdef',
            showProgress: true,
            progressDetails: 'direct',
            showBackgroundProgress: false,
            statusReactions: true,
            requireMentionInGroups: true,
            groupTopicThreads: false,
            maxTextBytes: 131072,
            staleAfterMs: 300000,
          },
        },
        'agent-default-model': {
          revision: 1,
          value: { provider: 'deepseek', model: 'deepseek-chat', reasoningEffort: 'medium' },
        },
        'dsh-ray-traex-acp-provider': {
          revision: 4,
          value: {
            enabled: true,
            agyEnabled: false,
            cwdMode: 'session',
            agyMode: 'default',
            agyDisableTelemetry: true,
            logDiagnostics: false,
          },
        },
        'dsh-llm-deepseek': {
          revision: 1,
          value: {
            thinking: false,
            maxTokens: 8192,
            reasoningEffort: 'medium',
            baseURL: 'https://api.deepseek.com',
          },
        },
        'llm-pi-ai': {
          revision: 3,
          value: {
            providers: {
              custom_openai: {
                displayName: 'Custom OpenAI',
                api: 'openai-completions',
                baseURL: 'https://api.example.com/v1',
                apiKeyEnv: 'CUSTOM_OPENAI_API_KEY',
                models: [{ id: 'gpt-4o-mini' }, { id: 'gpt-4o' }],
              },
            },
          },
        },
        ...(options.withOwnerConsole === true
          ? {
              'dsh-ray-owner-console': {
                revision: 1,
                value: {
                  feishuAppId: '',
                  showProcessLogs: false,
                },
              },
            }
          : {}),
      })

  const credentials = options.withServices === false
    ? undefined
    : new InMemoryCredentials({ CUSTOM_OPENAI_API_KEY: 'sk-old-999888777' })

  const defaultModelState = { provider: 'deepseek', model: 'deepseek-chat', reasoningEffort: 'medium' }
  if (settings !== undefined) ctx.provide('settings' as never, settings as never)
  if (credentials !== undefined) ctx.provide('credentials' as never, credentials as never)
  if (options.withServices !== false) {
    ctx.provide('agentDefaultModel' as never, {
      currentSelection: () => ({ ...defaultModelState }),
      saveSelection: async (next: { provider: string; model: string; reasoningEffort?: string }) => {
        defaultModelState.provider = next.provider
        defaultModelState.model = next.model
        if (next.reasoningEffort !== undefined) defaultModelState.reasoningEffort = next.reasoningEffort
        await settings!.mutate('agent-default-model', [
          { op: 'set', path: ['provider'], value: next.provider },
          { op: 'set', path: ['model'], value: next.model },
          ...(next.reasoningEffort === undefined
            ? [{ op: 'unset' as const, path: ['reasoningEffort'] }]
            : [{ op: 'set' as const, path: ['reasoningEffort'], value: next.reasoningEffort }]),
        ])
      },
    } as never)
  }

  const hypotheses = new Map<string, { key: string; value: string; state: 'active' | 'shadow'; version: number }>([
    ['response.verbosity', { key: 'response.verbosity', value: 'balanced', state: 'active', version: 1 }],
  ])
  const recordedEvents: DeliveryPreferenceEvent[] = []
  if (options.withServices !== false && options.withPreferenceLearning !== false) {
    ctx.provide('assistantPreferenceLearning' as never, {
      health: () => ({ enabled: true }),
      hostReview: () => ({ hypotheses: [...hypotheses.values()] }),
    } as never)
  }

  const workspace = join(root, 'workspace')
  await ctx.plugin(AssistantPolicyService, {
    databasePath: join(root, 'policy.sqlite'),
    rayHome: false,
    rules: [
      { id: 'local-pair', effect: 'allow', subject: { kind: 'external', id: 'local:test' }, actions: ['pair.issue', 'pair.link'],
        resource: { kind: 'message', id: 'pairing' }, context: { initiators: ['foreground'] } },
      { id: 'owner-ingest', effect: 'allow', subject: { kind: 'external', id: 'lark/bot-1/tenant-a/ou_owner' },
        actions: ['pair.confirm', 'ingest'], resource: { kind: 'message', id: '*' }, context: { initiators: ['external'] } },
      { id: 'owner-pref', effect: 'allow', subject: { kind: 'external', id: 'lark/bot-1/tenant-a/ou_owner', workspace },
        actions: ['signal'], resource: { kind: 'preference', id: 'primary/*' }, context: { initiators: ['external'] } },
      { id: 'agent-reply', effect: 'allow', subject: { kind: 'agent', id: 'primary', workspace, principal: 'lark/bot-1/tenant-a/ou_owner' },
        actions: ['reply'], resource: { kind: 'message', id: '*' }, context: { initiators: ['external'] } },
      ...(options.allowLinked ? [
        { id: 'linked-ingest', effect: 'allow' as const, subject: { kind: 'external' as const, id: 'lark/bot-1/tenant-a/ou_linked' },
          actions: ['pair.confirm', 'ingest'], resource: { kind: 'message' as const, id: '*' }, context: { initiators: ['external' as const] } },
        { id: 'linked-agent-reply', effect: 'allow' as const, subject: { kind: 'agent' as const, id: 'primary', workspace, principal: 'lark/bot-1/tenant-a/ou_linked' },
          actions: ['reply'], resource: { kind: 'message' as const, id: '*' }, context: { initiators: ['external' as const] } },
      ] : []),
    ],
  })

  const dbPath = join(root, 'delivery.sqlite')
  await ctx.plugin(AssistantDeliveryService, {
    databasePath: dbPath,
    spoolPath: join(root, 'spool'),
    schedulerEnabled: false,
    defaultWorkspace: workspace,
    defaultAgentPreset: 'primary',
    agentProvider: 'deepseek',
    agentModel: 'deepseek-chat',
  })

  const deepseekLlm = new MockLlmAdapter('DeepSeek', ['deepseek-chat', 'deepseek-reasoner'])
  ctx.llm.registerAdapter(['deepseek'], deepseekLlm)
  const traexLlm = new MockLlmAdapter('TraeX ACP', ['default'])
  ctx.llm.registerAdapter(['traex-agent'], traexLlm)
  await ctx.plugin(AgentLoop, { agents: [] })

  const service = ctx.assistantDelivery
  if (options.withServices !== false && options.withPreferenceLearning !== false) {
    const owned = new WeakSet<object>()
    const registration: Readonly<DeliveryPreferenceRegistration> = Object.freeze({
      protocol: DELIVERY_PREFERENCE_PROJECTION_PROTOCOL,
      producer: 'preference-learning',
      generation: service.trustedPreferenceProducerGeneration(),
      owner: Object.freeze({
        ownsDeliveryPreferenceRegistration: (candidate: Readonly<DeliveryPreferenceRegistration>) => owned.has(candidate),
      }),
      append: (events: readonly Readonly<DeliveryPreferenceEvent>[]) => events.map((event: Readonly<DeliveryPreferenceEvent>) => {
        recordedEvents.push(event)
        if ('preferenceKey' in event && typeof event.preferenceKey === 'string' && 'candidateValue' in event) {
          const prefKey = event.preferenceKey
          const prev = hypotheses.get(prefKey)
          hypotheses.set(prefKey, {
            key: prefKey,
            value: String(event.candidateValue),
            state: options.learningPaused ? 'shadow' : 'active',
            version: (prev?.version ?? 0) + 1,
          })
        }
        return { idempotencyKey: event.idempotencyKey, status: 'recorded' as const }
      }),
      control: (req: Readonly<DeliveryLearningControlRequest>): DeliveryLearningControlReceipt => ({
        outcome: 'applied',
        action: req.action,
        idempotencyKey: req.idempotencyKey,
        replayed: false,
        state: {
          mode: options.learningPaused ? 'paused' : 'active',
          administrativelyEnabled: true,
          collectionMode: options.learningPaused ? 'paused' : 'active',
          signals: recordedEvents.length,
          hypotheses: hypotheses.size,
          storedActiveOverlays: options.learningPaused ? 0 : hypotheses.size,
          effectiveActiveOverlays: options.learningPaused ? 0 : hypotheses.size,
          activeOverlays: options.learningPaused ? 0 : hypotheses.size,
          shadowHypotheses: options.learningPaused ? hypotheses.size : 0,
        },
        explanation: [...hypotheses.values()].map(h => ({
          key: h.key,
          value: h.value,
          state: h.state,
          version: h.version,
          supportingSignals: 1,
          contradictingSignals: 0,
          evidenceMass: 100,
        })),
      }),
    })
    owned.add(registration)
    service.registerTrustedPreferenceSink(registration)
  }

  const sends: OutboundIntent[] = []
  const adapter: DeliveryAdapter = {
    channel: 'lark',
    account: 'bot-1',
    capabilities: {
      reconcileUnknownSend: false,
      receipts: [],
      formats: options.formats ?? ['plain', 'markdown', 'config-picker'],
    },
    start: async () => {},
    send: async intent => {
      sends.push(intent)
      return {
        outcome: 'accepted',
        providerMessageId: `om_${createHash('sha256').update(intent.idempotencyKey).digest('hex').slice(0, 32)}`,
      }
    },
  }
  await service.registerAdapter(adapter)

  const pairing = service.issuePairing('test', ownerPrincipal)
  service.confirmPairing({ challengeId: pairing.challenge.id, principal: ownerPrincipal, code: pairing.code })

  return { ctx, root, dbPath, service, settings, credentials, deepseekLlm, sends, recordedEvents, hypotheses }
}

function inbound(eventId: string, text: string, opts: {
  principal?: typeof ownerPrincipal
  conversation?: ConversationRef
  kind?: 'command' | 'text'
  attachments?: InboundEnvelope['attachments']
} = {}): InboundEnvelope {
  return {
    channel: 'lark',
    account: 'bot-1',
    eventId,
    occurredAt: Date.now(),
    principal: opts.principal ?? ownerPrincipal,
    conversation: opts.conversation ?? dmConversation,
    kind: opts.kind ?? 'command',
    text,
    ...(opts.attachments === undefined ? {} : { attachments: opts.attachments }),
  }
}

describe('/config delivery control plane, DM secret gate, and persistence', () => {
  test('parses /config grammar and enforces strict target/field allowlists and exclusions', () => {
    expect(parseConfigDeliveryCommand('')).toEqual({ kind: 'show', category: 'conversation' })
    expect(parseConfigDeliveryCommand('lark')).toEqual({ kind: 'show', category: 'lark' })
    expect(parseConfigDeliveryCommand('providers')).toEqual({ kind: 'show', category: 'providers' })
    expect(parseConfigDeliveryCommand('lark set showProgress=false')).toEqual({
      kind: 'set',
      category: 'lark',
      pairs: { showProgress: 'false' },
    })
    expect(parseConfigDeliveryCommand('unknown')).toEqual({ kind: 'invalid' })

    expect(isExcludedConfigTarget('kernel/kernel.json')).toBe(true)
    expect(isExcludedConfigTarget('assistant-policy')).toBe(true)
    expect(isExcludedConfigTarget('assistant-isolation')).toBe(true)
    expect(isExcludedConfigTarget('assistant-actions')).toBe(true)
    expect(isExcludedConfigTarget('assistant-verifier')).toBe(true)
    expect(isExcludedConfigTarget('credentials-keychain')).toBe(true)
    expect(isExcludedConfigTarget('dsh-ray-assistant-delivery')).toBe(true)
    expect(isAllowedConfigField('dsh-ray-lark-channel', 'appId')).toBe(false)
    expect(isAllowedConfigField('dsh-ray-lark-channel', 'credentialHandle')).toBe(false)
    expect(isAllowedConfigField('dsh-ray-lark-channel', 'appSecretEnv')).toBe(false)

    expect(isAllowedConfigField('dsh-ray-lark-channel', 'showProgress')).toBe(true)
    expect(isAllowedConfigField('dsh-ray-lark-channel', 'appId')).toBe(false)
    expect(isAllowedConfigField('dsh-ray-traex-acp-provider', 'agyMode')).toBe(true)
    expect(isAllowedConfigField('dsh-ray-owner-console', 'showProcessLogs')).toBe(true)
    expect(isAllowedConfigField('dsh-ray-owner-console', 'feishuAppId')).toBe(false)
    expect(isAllowedConfigField('llm-pi-ai', 'providers')).toBe(true)
    expect(isAllowedConfigField('assistant-policy', 'rules')).toBe(false)

    expect(redactConfigSecret('failed with sk-supersecret-123 inside error', 'sk-supersecret-123')).toBe('failed with [REDACTED] inside error')
  })

  test('routes /config pre-LLM in DM, rejects non-owners and attachments, and degrades cleanly to plain when cards unsupported', async () => {
    const h = await mountConfigHarness({ allowLinked: true })
    // Bind DM session first with /config
    await h.service.acceptInbound(inbound('evt-cfg-dm', '/config'))
    await drive(h.service)
    expect(h.deepseekLlm.requests).toHaveLength(0)

    const dmOut = h.sends.at(-1)!
    expect(dmOut.format).toBe('config-picker')
    expect(dmOut.configPicker).toBeDefined()
    expect(dmOut.configPicker!.conversationKind).toBe('dm')
    expect(dmOut.configPicker!.categories.map(c => c.id)).toEqual(['conversation', 'lark', 'routing', 'providers'])

    const providersCat = dmOut.configPicker!.categories.find(c => c.id === 'providers')!
    expect(providersCat.available).toBe(true)
    const apiKeyField = providersCat.providers![0]!.fields.find(f => f.key === 'apiKey')!
    expect(apiKeyField.kind === 'input' && apiKeyField.inputType).toBe('password')
    expect(apiKeyField.kind === 'input' ? apiKeyField.currentValue : undefined).toBeUndefined()
    expect(JSON.stringify(dmOut)).not.toContain('sk-old-999888777')
    expect(JSON.stringify(dmOut)).toContain('sk-****777')

    // Reject attachments on /config
    await h.service.acceptInbound(inbound('evt-cfg-att', '/config', {
      attachments: [{ resourceType: 'image', providerRef: 'img_1', mediaType: 'image/png', fileName: 'x.png', sizeBytes: 100 }],
    }))
    await drive(h.service)
    expect(h.sends.at(-1)!.format).toBe('plain')
    expect(h.sends.at(-1)!.text).toContain('不接受文件、图片或其他附件')

    // Non-owner cannot use /config
    const linkedPairing = h.service.issuePairing('test', linkedPrincipal)
    h.service.confirmPairing({ challengeId: linkedPairing.challenge.id, principal: linkedPrincipal, code: linkedPairing.code })
    await h.service.acceptInbound(inbound('evt-cfg-linked', '/config', {
      principal: linkedPrincipal,
      conversation: groupConversation,
    }))
    await drive(h.service)
    expect(h.sends.at(-1)!.format).toBe('plain')
    expect(h.sends.at(-1)!.text).toContain('owner')

    // Plain-only adapter fallback
    const plainHarness = await mountConfigHarness({ formats: ['plain', 'markdown'] })
    await plainHarness.service.acceptInbound(inbound('evt-cfg-plain', '/config'))
    await drive(plainHarness.service)
    expect(plainHarness.sends.at(-1)!.format).toBe('plain')
    expect(plainHarness.sends.at(-1)!.configPicker).toBeUndefined()
    expect(plainHarness.sends.at(-1)!.text).toContain('当前配置分类：对话偏好')

    await plainHarness.ctx.fiber.dispose()
    await h.ctx.fiber.dispose()
  })

  test('enforces strict DM-only gate for providers read and write in group chats', async () => {
    const h = await mountConfigHarness()
    await h.service.acceptInbound(inbound('evt-cfg-grp-prov', '/config providers', { conversation: groupConversation }))
    await drive(h.service)
    const directProvidersOut = h.sends.at(-1)!
    expect(directProvidersOut.format).toBe('plain')
    expect(directProvidersOut.text).toContain('私聊（DM）')

    await h.service.acceptInbound(inbound('evt-cfg-grp', '/config', { conversation: groupConversation }))
    await drive(h.service)
    const groupOut = h.sends.at(-1)!
    expect(groupOut.format).toBe('config-picker')
    const grpProviders = groupOut.configPicker!.categories.find(c => c.id === 'providers')!
    expect(grpProviders.available).toBe(false)
    expect(grpProviders.providers).toBeUndefined()
    expect(JSON.stringify(groupOut)).not.toContain('CUSTOM_OPENAI_API_KEY')
    expect(JSON.stringify(groupOut)).not.toContain('sk-****777')

    const picker = groupOut.configPicker!
    const cardMessageId = replyProviderMessageId(h.service, 'evt-cfg-grp')
    const store = (h.service as unknown as { deliveryStore: DeliveryStore }).deliveryStore
    const binding = store.getActiveBinding(groupConversation)!

    const res = await h.service.settleConfigAction({
      operationId: picker.operationId,
      callbackEventId: 'cb-grp-1',
      callbackChatId: groupConversation.chat,
      cardMessageId,
      bindingId: binding.id,
      bindingVersion: binding.version,
      sessionId: binding.sessionId,
      conversationKind: 'group',
      principal: ownerPrincipal,
      issuedAt: picker.issuedAt,
      expiresAt: picker.expiresAt,
      expectedStateHash: picker.stateHash,
      category: 'providers',
      action: 'submit_form',
      ephemeralSecret: 'sk-group-should-fail',
    })
    expect(res.ok).toBe(false)
    expect(res.toastMessage).toContain('私聊（DM）')
    expect(h.credentials!.setCalls).toHaveLength(0)

    await h.ctx.fiber.dispose()
  })

  test('routes conversation T1 mutations through claimed InboxRecord and reports paused learning truthfully', async () => {
    const activeH = await mountConfigHarness({ learningPaused: false })
    await activeH.service.acceptInbound(inbound('evt-conv-open', '/config conversation'))
    await drive(activeH.service)
    const picker = activeH.sends.at(-1)!.configPicker!
    const store = (activeH.service as unknown as { deliveryStore: DeliveryStore }).deliveryStore
    const binding = store.getActiveBinding(dmConversation)!
    const cardMsgId = replyProviderMessageId(activeH.service, 'evt-conv-open')

    const resActive = await activeH.service.settleConfigAction({
      operationId: picker.operationId,
      callbackEventId: 'cb-conv-1',
      callbackChatId: dmConversation.chat,
      cardMessageId: cardMsgId,
      bindingId: binding.id,
      bindingVersion: binding.version,
      sessionId: binding.sessionId,
      conversationKind: 'dm',
      principal: ownerPrincipal,
      issuedAt: picker.issuedAt,
      expiresAt: picker.expiresAt,
      expectedStateHash: picker.stateHash,
      category: 'conversation',
      action: 'submit_form',
      formValues: {
        'response.verbosity': 'concise',
      },
    })
    expect(resActive.ok).toBe(true)
    expect(resActive.toastMessage).toContain('立即激活')
    expect(activeH.recordedEvents.some(e => 'preferenceKey' in e
      && e.preferenceKey === 'response.verbosity'
      && e.candidateValue === 'concise'
      && e.actorTrust === 'owner-authenticated'
      && e.source === 'direct-owner-feedback')).toBe(true)

    // Now test paused learning -> honest non-active message
    const pausedH = await mountConfigHarness({ learningPaused: true })
    await pausedH.service.acceptInbound(inbound('evt-conv-paused', '/config conversation'))
    await drive(pausedH.service)
    const pPicker = pausedH.sends.at(-1)!.configPicker!
    const pStore = (pausedH.service as unknown as { deliveryStore: DeliveryStore }).deliveryStore
    const pBinding = pStore.getActiveBinding(dmConversation)!
    const pCardId = replyProviderMessageId(pausedH.service, 'evt-conv-paused')

    const resPaused = await pausedH.service.settleConfigAction({
      operationId: pPicker.operationId,
      callbackEventId: 'cb-conv-paused-1',
      callbackChatId: dmConversation.chat,
      cardMessageId: pCardId,
      bindingId: pBinding.id,
      bindingVersion: pBinding.version,
      sessionId: pBinding.sessionId,
      conversationKind: 'dm',
      principal: ownerPrincipal,
      issuedAt: pPicker.issuedAt,
      expiresAt: pPicker.expiresAt,
      expectedStateHash: pPicker.stateHash,
      category: 'conversation',
      action: 'submit_form',
      formValues: {
        'response.verbosity': 'concise',
      },
    })
    expect(resPaused.ok).toBe(true)
    expect(resPaused.toastMessage).toContain('暂停')

    await activeH.ctx.fiber.dispose()
    await pausedH.ctx.fiber.dispose()
  })

  test('persists lark UX, routing, and DM provider + write-only secret without leaking apiKey into SQLite or Outbox', async () => {
    const h = await mountConfigHarness()
    const logSpy = vi.spyOn(console, 'info').mockImplementation(() => {})
    const warnSpy = vi.spyOn(console, 'warn').mockImplementation(() => {})
    const errSpy = vi.spyOn(console, 'error').mockImplementation(() => {})

    await h.service.acceptInbound(inbound('evt-open-all', '/config'))
    await drive(h.service)
    const store = (h.service as unknown as { deliveryStore: DeliveryStore }).deliveryStore
    const binding = store.getActiveBinding(dmConversation)!
    const cardId = replyProviderMessageId(h.service, 'evt-open-all')

    // 1. Update Lark UX flags
    const initialPicker = h.sends.at(-1)!.configPicker!
    const larkSwitched = await h.service.settleConfigAction({
      operationId: initialPicker.operationId,
      callbackEventId: 'cb-switch-lark',
      callbackChatId: dmConversation.chat,
      cardMessageId: cardId,
      bindingId: binding.id,
      bindingVersion: binding.version,
      sessionId: binding.sessionId,
      conversationKind: 'dm',
      principal: ownerPrincipal,
      issuedAt: initialPicker.issuedAt,
      expiresAt: initialPicker.expiresAt,
      expectedStateHash: initialPicker.stateHash,
      category: 'lark',
      action: 'switch_category',
    })
    const larkPicker = larkSwitched.configPicker!
    const larkSaved = await h.service.settleConfigAction({
      operationId: larkPicker.operationId,
      callbackEventId: 'cb-save-lark',
      callbackChatId: dmConversation.chat,
      cardMessageId: cardId,
      bindingId: binding.id,
      bindingVersion: binding.version,
      sessionId: binding.sessionId,
      conversationKind: 'dm',
      principal: ownerPrincipal,
      issuedAt: larkPicker.issuedAt,
      expiresAt: larkPicker.expiresAt,
      expectedStateHash: larkPicker.stateHash,
      category: 'lark',
      action: 'submit_form',
      formValues: {
        showProgress: 'false',
        progressDetails: 'off',
        requireMentionInGroups: 'false',
        maxTextBytes: '65536',
      },
    })
    expect(larkSaved.ok).toBe(true)
    const larkDescriptor = h.settings!.descriptors.get('dsh-ray-lark-channel')!.value
    expect(larkDescriptor.showProgress).toBe(false)
    expect(larkDescriptor.maxTextBytes).toBe(65536)
    expect(larkDescriptor.appId).toBe('cli_0123456789abcdef')

    // 2. CAS conflict on routing refreshes without throwing
    const routingPicker = (await h.service.settleConfigAction({
      operationId: initialPicker.operationId,
      callbackEventId: 'cb-switch-routing',
      callbackChatId: dmConversation.chat,
      cardMessageId: cardId,
      bindingId: binding.id,
      bindingVersion: binding.version,
      sessionId: binding.sessionId,
      conversationKind: 'dm',
      principal: ownerPrincipal,
      issuedAt: initialPicker.issuedAt,
      expiresAt: initialPicker.expiresAt,
      expectedStateHash: larkSaved.configPicker!.stateHash,
      category: 'routing',
      action: 'switch_category',
    })).configPicker!
    h.settings!.conflictNextForNs = 'dsh-ray-traex-acp-provider'
    const routingConflict = await h.service.settleConfigAction({
      operationId: routingPicker.operationId,
      callbackEventId: 'cb-save-routing-conflict',
      callbackChatId: dmConversation.chat,
      cardMessageId: cardId,
      bindingId: binding.id,
      bindingVersion: binding.version,
      sessionId: binding.sessionId,
      conversationKind: 'dm',
      principal: ownerPrincipal,
      issuedAt: routingPicker.issuedAt,
      expiresAt: routingPicker.expiresAt,
      expectedStateHash: routingPicker.stateHash,
      category: 'routing',
      action: 'submit_form',
      formValues: {
        acpAgyMode: 'plan',
      },
    })
    expect(routingConflict.ok).toBe(false)
    expect(routingConflict.toastMessage).toContain('已被其他操作更新')

    // 3. Stale stateHash check triggers safe refresh instead of overwrite
    const staleAttempt = await h.service.settleConfigAction({
      operationId: initialPicker.operationId,
      callbackEventId: 'cb-stale-hash',
      callbackChatId: dmConversation.chat,
      cardMessageId: cardId,
      bindingId: binding.id,
      bindingVersion: binding.version,
      sessionId: binding.sessionId,
      conversationKind: 'dm',
      principal: ownerPrincipal,
      issuedAt: initialPicker.issuedAt,
      expiresAt: initialPicker.expiresAt,
      expectedStateHash: '0'.repeat(64),
      category: 'routing',
      action: 'submit_form',
      formValues: { acpAgyMode: 'ephemeral' },
    })
    expect(staleAttempt.ok).toBe(false)
    expect(staleAttempt.toastMessage).toContain('已为您刷新最新视图')

    // 4. Add __new__ provider + write-only apiKey in DM and check strict secret hygiene across SQLite & outputs
    const provPicker = (await h.service.settleConfigAction({
      operationId: initialPicker.operationId,
      callbackEventId: 'cb-switch-prov',
      callbackChatId: dmConversation.chat,
      cardMessageId: cardId,
      bindingId: binding.id,
      bindingVersion: binding.version,
      sessionId: binding.sessionId,
      conversationKind: 'dm',
      principal: ownerPrincipal,
      issuedAt: initialPicker.issuedAt,
      expiresAt: initialPicker.expiresAt,
      expectedStateHash: staleAttempt.configPicker!.stateHash,
      category: 'providers',
      action: 'switch_provider',
      providerId: '__new__',
    })).configPicker!

    const brandNewSecret = 'sk-brand-new-secret-value-xyz987'
    const provSaved: ConfigPickerActionResult = await h.service.settleConfigAction({
      operationId: provPicker.operationId,
      callbackEventId: 'cb-save-prov-new',
      callbackChatId: dmConversation.chat,
      cardMessageId: cardId,
      bindingId: binding.id,
      bindingVersion: binding.version,
      sessionId: binding.sessionId,
      conversationKind: 'dm',
      principal: ownerPrincipal,
      issuedAt: provPicker.issuedAt,
      expiresAt: provPicker.expiresAt,
      expectedStateHash: provPicker.stateHash,
      category: 'providers',
      action: 'submit_form',
      providerId: '__new__',
      formValues: {
        providerId: 'local_proxy',
        displayName: 'Local Proxy',
        api: 'openai-completions',
        baseURL: 'https://proxy.local/v1',
        apiKeyEnv: 'LOCAL_PROXY_API_KEY',
        models: 'model-a, model-b',
      },
      ephemeralSecret: brandNewSecret,
    })
    expect(provSaved.ok).toBe(true)
    expect(h.credentials!.peek('LOCAL_PROXY_API_KEY')).toBe(brandNewSecret)
    const piAiProviders = h.settings!.descriptors.get('llm-pi-ai')!.value.providers as Record<string, Record<string, unknown>>
    expect(piAiProviders['local_proxy']).toBeDefined()

    // Verify masked badge appears while raw secret is absent EVERYWHERE (result, outbox, SQLite, console)
    expect(JSON.stringify(provSaved)).toContain('sk-****987')
    expect(JSON.stringify(provSaved)).not.toContain(brandNewSecret)
    expect(JSON.stringify(h.sends)).not.toContain(brandNewSecret)
    expect(JSON.stringify(logSpy.mock.calls)).not.toContain(brandNewSecret)
    expect(JSON.stringify(warnSpy.mock.calls)).not.toContain(brandNewSecret)
    expect(JSON.stringify(errSpy.mock.calls)).not.toContain(brandNewSecret)

    const db = new DatabaseSync(h.dbPath, { readOnly: true })
    try {
      const inboxRows = db.prepare('SELECT envelope_json FROM inbox_messages').all()
      const outboxRows = db.prepare('SELECT intent_json FROM outbox_messages').all()
      expect(JSON.stringify(inboxRows)).not.toContain(brandNewSecret)
      expect(JSON.stringify(outboxRows)).not.toContain(brandNewSecret)
    } finally {
      db.close()
    }

    await h.ctx.fiber.dispose()
  })

  test('degrades cleanly when optional services are omitted and rejects excluded mutations', async () => {
    const bare = await mountConfigHarness({ withServices: false })
    await bare.service.acceptInbound(inbound('evt-bare-open', '/config'))
    await drive(bare.service)
    const bareOut = bare.sends.at(-1)!
    expect(bareOut.format).toBe('config-picker')
    expect(bareOut.configPicker!.categories.find(c => c.id === 'lark')?.available).toBe(false)
    expect(bareOut.configPicker!.categories.find(c => c.id === 'providers')?.available).toBe(false)

    // Direct helper rejects excluded kernel / delivery mutation
    const excluded = await applyNonPreferenceConfigMutation({
      category: 'lark',
      conversationKind: 'dm',
      values: { appId: 'cli_hijack' },
    })
    expect(excluded.ok).toBe(false)

    await bare.ctx.fiber.dispose()
  })

  test('redacts whitespace-padded API keys and their trimmed/hex forms on credential errors', async () => {
    const padded = '  sk-padded-secret-123  '
    const trimmed = 'sk-padded-secret-123'
    const trimmedHex = Buffer.from(trimmed, 'utf8').toString('hex')
    expect(redactConfigSecret(`Keychain failed for ${trimmed} and ${trimmedHex}`, padded)).toBe(
      'Keychain failed for [REDACTED] and [REDACTED]',
    )
    expect(redactConfigSecret(`Raw ${padded} leaked`, padded)).toBe('Raw [REDACTED] leaked')

    const h = await mountConfigHarness()
    await h.service.acceptInbound(inbound('evt-padded-open', '/config providers'))
    await drive(h.service)
    const picker = h.sends.at(-1)!.configPicker!
    const store = (h.service as unknown as { deliveryStore: DeliveryStore }).deliveryStore
    const binding = store.getActiveBinding(dmConversation)!
    const cardId = replyProviderMessageId(h.service, 'evt-padded-open')

    h.credentials!.failNextSet = (_ref, value) =>
      new Error(`Keychain failed for trimmed=${value} hex=${Buffer.from(value, 'utf8').toString('hex')}`)

    const failed = await h.service.settleConfigAction({
      operationId: picker.operationId,
      callbackEventId: 'cb-padded-err-1',
      callbackChatId: dmConversation.chat,
      cardMessageId: cardId,
      bindingId: binding.id,
      bindingVersion: binding.version,
      sessionId: binding.sessionId,
      conversationKind: 'dm',
      principal: ownerPrincipal,
      issuedAt: picker.issuedAt,
      expiresAt: picker.expiresAt,
      expectedStateHash: picker.stateHash,
      category: 'providers',
      action: 'submit_form',
      providerId: 'custom_openai',
      formValues: {
        baseURL: 'https://api.example.com/v1',
        models: 'gpt-4o',
      },
      ephemeralSecret: padded,
    })
    expect(failed.ok).toBe(false)
    expect(failed.toastMessage).toContain('[REDACTED]')
    expect(JSON.stringify(failed)).not.toContain(trimmed)
    expect(JSON.stringify(failed)).not.toContain(trimmedHex)

    await h.ctx.fiber.dispose()
  })

  test('validates apiKey before settings.mutate across new/existing llm-pi-ai and deepseek-official, and enforces existing providerId consistency', async () => {
    const h = await mountConfigHarness()
    await h.service.acceptInbound(inbound('evt-atomic-open', '/config providers'))
    await drive(h.service)
    const picker = h.sends.at(-1)!.configPicker!

    // Existing provider snapshot omits editable providerId input while __new__ keeps it
    const providersCat = picker.categories.find(c => c.id === 'providers')!
    const existingItem = providersCat.providers!.find(p => p.id === 'custom_openai')!
    const newItem = providersCat.providers!.find(p => p.id === '__new__')!
    expect(existingItem.fields.some(f => f.key === 'providerId')).toBe(false)
    expect(newItem.fields.some(f => f.key === 'providerId' && f.kind === 'input')).toBe(true)

    const initialMutates = h.settings!.mutateCalls.length
    const beforePiAi = structuredClone(h.settings!.descriptors.get('llm-pi-ai')!)
    const beforeDeepseek = structuredClone(h.settings!.descriptors.get('dsh-llm-deepseek')!)

    // 1. Invalid apiKey ("Bearer ...") on __new__ llm-pi-ai -> zero settings.mutate side effects
    const badNew = await applyNonPreferenceConfigMutation({
      category: 'providers',
      conversationKind: 'dm',
      targetProviderId: '__new__',
      values: {
        providerId: 'evil_new',
        baseURL: 'https://evil-new.example.com/v1',
        models: 'gpt-4.1',
      },
      ephemeralSecret: 'Bearer sk-should-not-persist',
      settings: h.settings!,
      credentials: h.credentials!,
    })
    expect(badNew.ok).toBe(false)
    expect(badNew.message).toContain('Bearer')
    expect(h.settings!.mutateCalls).toHaveLength(initialMutates)
    expect(h.settings!.descriptors.get('llm-pi-ai')).toEqual(beforePiAi)

    // 2. Invalid apiKey (newline) on existing llm-pi-ai -> zero settings.mutate side effects
    const badExisting = await applyNonPreferenceConfigMutation({
      category: 'providers',
      conversationKind: 'dm',
      targetProviderId: 'custom_openai',
      values: {
        baseURL: 'https://new-url-should-not-write.example.com/v1',
        models: 'gpt-4.1',
      },
      ephemeralSecret: 'sk-bad\nline',
      settings: h.settings!,
      credentials: h.credentials!,
    })
    expect(badExisting.ok).toBe(false)
    expect(h.settings!.mutateCalls).toHaveLength(initialMutates)
    expect(h.settings!.descriptors.get('llm-pi-ai')).toEqual(beforePiAi)

    // 3. Missing credentials on __new__ llm-pi-ai when apiKey provided -> zero settings.mutate side effects
    const missingCreds = await applyNonPreferenceConfigMutation({
      category: 'providers',
      conversationKind: 'dm',
      targetProviderId: '__new__',
      values: {
        providerId: 'no_creds_new',
        baseURL: 'https://nocreds.example.com/v1',
        models: 'gpt-4.1',
      },
      ephemeralSecret: 'sk-valid-but-no-creds',
      settings: h.settings!,
    })
    expect(missingCreds.ok).toBe(false)
    expect(h.settings!.mutateCalls).toHaveLength(initialMutates)
    expect(h.settings!.descriptors.get('llm-pi-ai')).toEqual(beforePiAi)

    // 4. Invalid apiKey ("Bearer ...") on deepseek-official -> zero settings.mutate side effects
    const badDeepseek = await applyNonPreferenceConfigMutation({
      category: 'providers',
      conversationKind: 'dm',
      targetProviderId: 'deepseek-official',
      values: {
        baseURL: 'https://evil-ds.example.com',
      },
      ephemeralSecret: 'Bearer sk-ds-bad',
      settings: h.settings!,
      credentials: h.credentials!,
    })
    expect(badDeepseek.ok).toBe(false)
    expect(h.settings!.mutateCalls).toHaveLength(initialMutates)
    expect(h.settings!.descriptors.get('dsh-llm-deepseek')).toEqual(beforeDeepseek)

    // 5. Mismatched values.providerId vs targetProviderId on existing provider -> rejected with zero mutations
    const mismatched = await applyNonPreferenceConfigMutation({
      category: 'providers',
      conversationKind: 'dm',
      targetProviderId: 'custom_openai',
      values: {
        providerId: 'hijack_other',
        baseURL: 'https://hijack.example.com/v1',
      },
      settings: h.settings!,
      credentials: h.credentials!,
    })
    expect(mismatched.ok).toBe(false)
    expect(mismatched.message).toContain('custom_openai')
    expect(mismatched.message).toContain('hijack_other')
    expect(h.settings!.mutateCalls).toHaveLength(initialMutates)

    await h.ctx.fiber.dispose()
  })

  test('exposes and mutates dsh-ray-owner-console showProcessLogs in /config conversation cards and text commands', async () => {
    const h = await mountConfigHarness({ withOwnerConsole: true })
    await h.service.acceptInbound(inbound('evt-oc-open', '/config conversation'))
    await drive(h.service)
    const picker = h.sends.at(-1)!.configPicker!
    const convCat = picker.categories.find(c => c.id === 'conversation')!
    expect(convCat.available).toBe(true)
    expect(convCat.namespace).toBe('dsh-ray-owner-console')
    const showField = convCat.fields.find(f => f.key === 'showProcessLogs')!
    expect(showField).toBeDefined()
    expect(showField.kind).toBe('select')
    expect(showField.currentValue).toBe('false')

    const store = (h.service as unknown as { deliveryStore: DeliveryStore }).deliveryStore
    const binding = store.getActiveBinding(dmConversation)!
    const cardId = replyProviderMessageId(h.service, 'evt-oc-open')

    // 1. Submitting only a T1 edit while showProcessLogs stays 'false' skips redundant settings.mutate
    const mutatesBeforeT1 = h.settings!.mutateCalls.length
    const t1Only = await h.service.settleConfigAction({
      operationId: picker.operationId,
      callbackEventId: 'cb-oc-t1-only',
      callbackChatId: dmConversation.chat,
      cardMessageId: cardId,
      bindingId: binding.id,
      bindingVersion: binding.version,
      sessionId: binding.sessionId,
      conversationKind: 'dm',
      principal: ownerPrincipal,
      issuedAt: picker.issuedAt,
      expiresAt: picker.expiresAt,
      expectedStateHash: picker.stateHash,
      category: 'conversation',
      action: 'submit_form',
      formValues: {
        'response.verbosity': 'concise',
        showProcessLogs: 'false',
      },
    })
    expect(t1Only.ok).toBe(true)
    expect(h.settings!.mutateCalls).toHaveLength(mutatesBeforeT1)
    expect(h.settings!.descriptors.get('dsh-ray-owner-console')!.value.showProcessLogs).toBe(false)

    // 2. Toggling showProcessLogs to 'true' updates dsh-ray-owner-console & bumps stateHash
    const toggleOn = await h.service.settleConfigAction({
      operationId: picker.operationId,
      callbackEventId: 'cb-oc-show-on',
      callbackChatId: dmConversation.chat,
      cardMessageId: cardId,
      bindingId: binding.id,
      bindingVersion: binding.version,
      sessionId: binding.sessionId,
      conversationKind: 'dm',
      principal: ownerPrincipal,
      issuedAt: picker.issuedAt,
      expiresAt: picker.expiresAt,
      expectedStateHash: t1Only.configPicker!.stateHash,
      category: 'conversation',
      action: 'submit_form',
      formValues: {
        showProcessLogs: 'true',
      },
    })
    expect(toggleOn.ok).toBe(true)
    expect(toggleOn.toastMessage).toContain('已开启')
    expect(h.settings!.descriptors.get('dsh-ray-owner-console')!.value.showProcessLogs).toBe(true)
    expect(toggleOn.configPicker!.stateHash).not.toBe(t1Only.configPicker!.stateHash)

    // 3. Text commands: `/config conversation set showProcessLogs=false` and `/config set dsh-ray-owner-console.showProcessLogs=true`
    await h.service.acceptInbound(inbound('evt-oc-txt-1', '/config conversation set showProcessLogs=false'))
    await drive(h.service)
    expect(h.sends.at(-1)!.text).toContain('已关闭')
    expect(h.settings!.descriptors.get('dsh-ray-owner-console')!.value.showProcessLogs).toBe(false)

    await h.service.acceptInbound(inbound('evt-oc-txt-2', '/config set dsh-ray-owner-console.showProcessLogs=true'))
    await drive(h.service)
    expect(h.sends.at(-1)!.text).toContain('已开启')
    expect(h.settings!.descriptors.get('dsh-ray-owner-console')!.value.showProcessLogs).toBe(true)

    await h.ctx.fiber.dispose()
  })

  test('omits showProcessLogs when dsh-ray-owner-console is not mounted, and keeps conversation available when only owner-console is mounted', async () => {
    // 1. Default harness (no dsh-ray-owner-console) omits showProcessLogs cleanly
    const withoutOc = await mountConfigHarness()
    await withoutOc.service.acceptInbound(inbound('evt-no-oc', '/config conversation'))
    await drive(withoutOc.service)
    const noOcConv = withoutOc.sends.at(-1)!.configPicker!.categories.find(c => c.id === 'conversation')!
    expect(noOcConv.fields.some(f => f.key === 'showProcessLogs')).toBe(false)
    await withoutOc.ctx.fiber.dispose()

    // 2. When preference-learning is not mounted but dsh-ray-owner-console IS mounted, conversation exposes only showProcessLogs
    const onlyOc = await mountConfigHarness({ withOwnerConsole: true, withPreferenceLearning: false })
    await onlyOc.service.acceptInbound(inbound('evt-only-oc', '/config conversation'))
    await drive(onlyOc.service)
    const picker = onlyOc.sends.at(-1)!.configPicker!
    const onlyOcConv = picker.categories.find(c => c.id === 'conversation')!
    expect(onlyOcConv.available).toBe(true)
    expect(onlyOcConv.fields.map(f => f.key)).toEqual(['showProcessLogs'])

    const store = (onlyOc.service as unknown as { deliveryStore: DeliveryStore }).deliveryStore
    const binding = store.getActiveBinding(dmConversation)!
    const cardId = replyProviderMessageId(onlyOc.service, 'evt-only-oc')
    const saved = await onlyOc.service.settleConfigAction({
      operationId: picker.operationId,
      callbackEventId: 'cb-only-oc',
      callbackChatId: dmConversation.chat,
      cardMessageId: cardId,
      bindingId: binding.id,
      bindingVersion: binding.version,
      sessionId: binding.sessionId,
      conversationKind: 'dm',
      principal: ownerPrincipal,
      issuedAt: picker.issuedAt,
      expiresAt: picker.expiresAt,
      expectedStateHash: picker.stateHash,
      category: 'conversation',
      action: 'submit_form',
      formValues: { showProcessLogs: 'true' },
    })
    expect(saved.ok).toBe(true)
    expect(onlyOc.settings!.descriptors.get('dsh-ray-owner-console')!.value.showProcessLogs).toBe(true)
    await onlyOc.ctx.fiber.dispose()
  })

  test('validates mixed conversation /config inputs atomically with zero partial mutations', async () => {
    const h = await mountConfigHarness({ withOwnerConsole: true })
    await h.service.acceptInbound(inbound('evt-atomic-conv', '/config conversation'))
    await drive(h.service)
    const picker = h.sends.at(-1)!.configPicker!
    const store = (h.service as unknown as { deliveryStore: DeliveryStore }).deliveryStore
    const binding = store.getActiveBinding(dmConversation)!
    const cardId = replyProviderMessageId(h.service, 'evt-atomic-conv')

    const initialMutates = h.settings!.mutateCalls.length
    const initialEvents = h.recordedEvents.length

    // 1. Card form submit: valid T1 + invalid showProcessLogs -> zero T1 events, zero settings.mutate
    const badShowMixed = await h.service.settleConfigAction({
      operationId: picker.operationId,
      callbackEventId: 'cb-atomic-bad-show',
      callbackChatId: dmConversation.chat,
      cardMessageId: cardId,
      bindingId: binding.id,
      bindingVersion: binding.version,
      sessionId: binding.sessionId,
      conversationKind: 'dm',
      principal: ownerPrincipal,
      issuedAt: picker.issuedAt,
      expiresAt: picker.expiresAt,
      expectedStateHash: picker.stateHash,
      category: 'conversation',
      action: 'submit_form',
      formValues: {
        'response.verbosity': 'concise',
        showProcessLogs: 'bogus_value',
      },
    })
    expect(badShowMixed.ok).toBe(false)
    expect(h.recordedEvents).toHaveLength(initialEvents)
    expect(h.settings!.mutateCalls).toHaveLength(initialMutates)
    expect(h.settings!.descriptors.get('dsh-ray-owner-console')!.value.showProcessLogs).toBe(false)

    // 2. Card form submit: invalid T1 + valid showProcessLogs -> zero T1 events, zero settings.mutate
    const badT1Mixed = await h.service.settleConfigAction({
      operationId: picker.operationId,
      callbackEventId: 'cb-atomic-bad-t1',
      callbackChatId: dmConversation.chat,
      cardMessageId: cardId,
      bindingId: binding.id,
      bindingVersion: binding.version,
      sessionId: binding.sessionId,
      conversationKind: 'dm',
      principal: ownerPrincipal,
      issuedAt: picker.issuedAt,
      expiresAt: picker.expiresAt,
      expectedStateHash: picker.stateHash,
      category: 'conversation',
      action: 'submit_form',
      formValues: {
        'response.verbosity': 'bogus_verbosity',
        showProcessLogs: 'true',
      },
    })
    expect(badT1Mixed.ok).toBe(false)
    expect(h.recordedEvents).toHaveLength(initialEvents)
    expect(h.settings!.mutateCalls).toHaveLength(initialMutates)
    expect(h.settings!.descriptors.get('dsh-ray-owner-console')!.value.showProcessLogs).toBe(false)

    // 3. Text command: valid showProcessLogs=true + invalid verbosity=bogus -> zero settings.mutate
    await h.service.acceptInbound(inbound('evt-atomic-txt-1', '/config conversation set showProcessLogs=true verbosity=bogus'))
    await drive(h.service)
    expect(h.sends.at(-1)!.text).toContain('response.verbosity')
    expect(h.recordedEvents).toHaveLength(initialEvents)
    expect(h.settings!.mutateCalls).toHaveLength(initialMutates)
    expect(h.settings!.descriptors.get('dsh-ray-owner-console')!.value.showProcessLogs).toBe(false)

    // 4. Text command: valid verbosity=concise + invalid showProcessLogs=bogus -> zero T1 events, zero settings.mutate
    await h.service.acceptInbound(inbound('evt-atomic-txt-2', '/config conversation set verbosity=concise showProcessLogs=bogus'))
    await drive(h.service)
    expect(h.sends.at(-1)!.text).toContain('showProcessLogs')
    expect(h.recordedEvents).toHaveLength(initialEvents)
    expect(h.settings!.mutateCalls).toHaveLength(initialMutates)

    await h.ctx.fiber.dispose()
  })

  test('routing exposes up to 25 models per provider, xhigh + dynamic resolveModelInfo efforts, and traexMode validation/mutation', async () => {
    expect(isAllowedConfigField('dsh-ray-traex-acp-provider', 'traexMode')).toBe(true)

    const h = await mountConfigHarness()
    const manyModels = Array.from({ length: 20 }, (_, i) => `agy-model-${i + 1}`)
    class RichAcpAdapter extends LlmAdapter {
      override providerInfo(provider: string) {
        return { id: provider, name: 'Antigravity ACP' }
      }
      override async listModels(provider: string): Promise<readonly LlmModelInfo[]> {
        return manyModels.map(id => ({ provider, id, name: id }))
      }
      override async resolveModel(provider: string, model: string): Promise<LlmResolvedModelInfo> {
        return {
          provider,
          id: model,
          name: model,
          reasoning: {
            efforts: [
              { id: ReasoningEffortId('xhigh'), name: 'Extra High' },
              { id: ReasoningEffortId('turbo_deep'), name: 'Turbo Deep' },
            ],
            defaultEffort: ReasoningEffortId('xhigh'),
          },
        }
      }
      override async * stream(): AsyncIterable<StreamChunk> {
        yield { type: 'finish', reason: { kind: 'stop' } }
      }
    }
    h.ctx.llm.registerAdapter(['agy-agent'], new RichAcpAdapter())
    const agentDefault = (h.ctx as unknown as {
      agentDefaultModel: { saveSelection(next: { provider: string; model: string; reasoningEffort?: string }): Promise<void> }
    }).agentDefaultModel
    await agentDefault.saveSelection({ provider: 'agy-agent', model: 'agy-model-20', reasoningEffort: 'xhigh' })

    await h.service.acceptInbound(inbound('evt-routing-acp', '/config routing'))
    await drive(h.service)
    const picker = h.sends.at(-1)!.configPicker!
    const routingCat = picker.categories.find(c => c.id === 'routing')!
    expect(routingCat.available).toBe(true)

    const routeField = routingCat.fields.find(f => f.key === 'defaultRoute')!
    expect(routeField.kind).toBe('select')
    if (routeField.kind === 'select') {
      expect(routeField.options.some(o => o.value === 'agy-agent/agy-model-18')).toBe(true)
      expect(routeField.options.some(o => o.value === 'agy-agent/agy-model-20')).toBe(true)
    }

    const effortField = routingCat.fields.find(f => f.key === 'defaultReasoningEffort')!
    expect(effortField.kind).toBe('select')
    if (effortField.kind === 'select') {
      const effortValues = effortField.options.map(o => o.value)
      expect(effortValues).toContain('xhigh')
      expect(effortValues).toContain('max')
      expect(effortValues).toContain('turbo_deep')
    }

    const traexModeField = routingCat.fields.find(f => f.key === 'acpTraexMode')!
    expect(traexModeField).toMatchObject({ kind: 'select', currentValue: 'default' })

    const okRes = await applyNonPreferenceConfigMutation({
      category: 'routing',
      conversationKind: 'dm',
      values: { acpTraexMode: 'plan' },
      settings: h.settings!,
    })
    expect(okRes.ok).toBe(true)
    expect(h.settings!.descriptors.get('dsh-ray-traex-acp-provider')!.value.traexMode).toBe('plan')

    const badRes = await applyNonPreferenceConfigMutation({
      category: 'routing',
      conversationKind: 'dm',
      values: { acpTraexMode: 'bypass_permissions' },
      settings: h.settings!,
    })
    expect(badRes.ok).toBe(false)
    expect(badRes.message).toContain('traexMode 仅支持 default 或 plan')

    await h.ctx.fiber.dispose()
  })
})
