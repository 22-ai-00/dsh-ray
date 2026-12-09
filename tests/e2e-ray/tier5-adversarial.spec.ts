import { spawn } from 'node:child_process'
import { createHash } from 'node:crypto'
import { existsSync } from 'node:fs'
import { readFile, writeFile } from 'node:fs/promises'
import { join } from 'node:path'
import { pathToFileURL } from 'node:url'
import { DatabaseSync } from 'node:sqlite'
import { Context } from '@deepseek-ai/cordis'
import { Include } from '@deepseek-ai/cordis-plugin-include'
import Loader from '@deepseek-ai/cordis-plugin-loader'
import AgentLoop from '@deepseek-ai/dsh-agent-loop'
import { mountAgentLoopTestDependencies } from '@deepseek-ai/dsh-agent-loop-testkit'
import {
  LlmAdapter,
  LlmError,
  ReasoningEffortId,
  ToolCallId,
  createUserMessage,
  type GenerateOptions,
  type LlmModelInfo,
  type LlmProviderInfo,
  type LlmResolvedModelInfo,
  type StreamChunk,
} from '@deepseek-ai/dsh-llm'
import {
  KNOWN_SESSION_EVENT_TYPES,
  SessionId,
  SessionLogOffset,
  type SessionEvent,
  type SessionHeader,
} from '@deepseek-ai/dsh-session'
import {
  SessionAlreadyExistsError,
  SessionAlreadyOwnedError,
  SessionHandleClosedError,
  SessionPersistence,
  SessionPersistenceNotFoundError,
  SessionPersistenceRevision,
  SessionReadOnlyError,
  type SessionAccess,
  type SessionHandle,
  type SessionHandleAppendOptions,
  type SessionHandleFlushOptions,
  type SessionHandleReadOptions,
  type SessionHandleReadResult,
  type SessionPersistenceCreateOptions,
  type SessionPersistenceListOptions,
  type SessionPersistenceOpenOptions,
  type SessionPersistenceSnapshot,
  type SessionPersistenceStatOptions,
} from '@deepseek-ai/dsh-session-persistence'
import type {
  AssistantDeliveryService,
  ExternalPrincipalKey,
  NativeWebOwnerAccess,
} from '@dsh-ray/assistant-delivery'
import {
  AssistantPolicyService,
  type PolicyRule,
} from '@dsh-ray/assistant-policy'
import type {
  LarkCardAction,
  LarkMessage,
  LarkProgressEvent,
  LarkProgressHandle,
  LarkReadReceipt,
  LarkSendInput,
  LarkSendOptions,
  LarkTransport,
  LarkTransportHandlers,
} from '@dsh-ray/lark-channel'
import { afterEach, describe, expect, it, vi } from 'vitest'
import {
  deferred,
  waitUntil,
  withDeadline,
  type SavedSession,
} from './helpers/cordis-ray-harness.ts'
import { loadDshTools } from './helpers/packages.ts'
import { isLinuxBwrapAvailable } from './helpers/sandbox-probes.ts'
import { createRayWorkspaceTracker, repoRoot, sha256File, type RayTempWorkspace } from './helpers/workspace.ts'

const tracker = createRayWorkspaceTracker()
const activeContexts: Context[] = []
const activeGlobalHooks: string[] = []

afterEach(async () => {
  vi.restoreAllMocks()
  for (const ctx of activeContexts.splice(0)) {
    await ctx.fiber.dispose().catch(() => {})
  }
  for (const key of activeGlobalHooks.splice(0)) {
    delete (globalThis as Record<string, unknown>)[key]
  }
  await tracker.cleanupAll()
})

const LARK_OWNER: ExternalPrincipalKey = {
  channel: 'lark',
  account: 'bot-1',
  tenant: 'tenant-a',
  user: 'ou_owner',
}

const WEB_OWNER: ExternalPrincipalKey = {
  channel: 'web',
  account: 'browser',
  tenant: 'local',
  user: 'owner',
}

class RecordingLarkTransport implements LarkTransport {
  handlers: LarkTransportHandlers | undefined
  readonly sent: Array<{ chatId: string; input: LarkSendInput; options?: LarkSendOptions }> = []
  readonly progressCreated: Array<{ chatId: string; options: { replyTo: string; hidden: boolean }; handle: LarkProgressHandle }> = []
  readonly progressEvents: Array<{ handle: LarkProgressHandle; events: readonly LarkProgressEvent[] }> = []
  private cotSeq = 0

  async connect(): Promise<void> {}
  async disconnect(): Promise<void> {}

  async send(chatId: string, input: LarkSendInput, options?: LarkSendOptions): Promise<{ messageId: string }> {
    this.sent.push({ chatId, input, ...(options === undefined ? {} : { options }) })
    return { messageId: `om_sent_${this.sent.length}` }
  }

  async addReaction(_messageId: string, _emojiType: string): Promise<string> {
    return 'reaction-1'
  }

  async createProgress(chatId: string, options: { replyTo: string; hidden: boolean }): Promise<LarkProgressHandle> {
    this.cotSeq += 1
    const handle: LarkProgressHandle = {
      cotId: `cot_${this.cotSeq}`,
      messageId: `om_cot_${this.cotSeq}`,
    }
    this.progressCreated.push({ chatId, options, handle })
    return handle
  }

  async writeProgress(handle: LarkProgressHandle, events: readonly LarkProgressEvent[]): Promise<void> {
    this.progressEvents.push({ handle, events: [...events] })
  }

  subscribe(handlers: LarkTransportHandlers): () => void {
    this.handlers = handlers
    return () => {
      if (this.handlers === handlers) this.handlers = undefined
    }
  }

  async emitMessage(message: LarkMessage): Promise<void> {
    await this.handlers?.message(message)
  }

  async emitCardAction(action: LarkCardAction): Promise<unknown> {
    return this.handlers?.cardAction(action)
  }

  emitReadReceipt(receipt: LarkReadReceipt): void {
    this.handlers?.readReceipt?.(receipt)
  }
}

interface LarkShimHook {
  mounts: number
  disposes: number
  dshHome: string
  transport: RecordingLarkTransport
}

class ScriptedTier5LlmAdapter extends LlmAdapter {
  callIndex = 0
  constructor(
    private readonly handler: (options: GenerateOptions, callIndex: number) => AsyncIterable<StreamChunk>,
  ) {
    super()
  }

  override providerInfo(provider: string): LlmProviderInfo {
    return { id: provider, name: 'Tier5 Mock Provider' }
  }

  override async listModels(provider: string): Promise<readonly LlmModelInfo[]> {
    return [{ provider, id: 'delivery-model', name: 'Delivery Model', inputModalities: ['text'] }]
  }

  override async resolveModel(provider: string, model: string): Promise<LlmResolvedModelInfo> {
    return {
      provider,
      id: model,
      name: model,
      inputModalities: ['text'],
      reasoning: {
        efforts: [{ id: ReasoningEffortId('low'), name: 'Low' }],
        defaultEffort: ReasoningEffortId('low'),
      },
    }
  }

  override stream(options: GenerateOptions): AsyncIterable<StreamChunk> {
    this.callIndex += 1
    return this.handler(options, this.callIndex)
  }
}

function installInMemoryPersistence(ctx: Context, savedSessions: Map<string, SavedSession>): void {
  const activeWriters = new Map<string, SessionHandle>()
  function makeHandle(id: SessionId, access: SessionAccess): SessionHandle {
    const key = String(id)
    const entry = savedSessions.get(key)
    if (entry === undefined) throw new SessionPersistenceNotFoundError(id)
    const pending: SessionEvent[] = []
    let closed = false
    let closingPromise: Promise<void> | undefined

    const handle: SessionHandle = {
      id,
      access,
      header: structuredClone(entry.header),
      inheritedEventCount: entry.inheritedEventCount,
      async read(offset = 0, length?: number, options?: SessionHandleReadOptions): Promise<SessionHandleReadResult> {
        if (closed) throw new SessionHandleClosedError(id, 'read')
        options?.signal?.throwIfAborted()
        const current = savedSessions.get(key)
        const combined = current === undefined ? [...pending] : [...current.events, ...pending]
        const slice = combined.slice(offset, length === undefined ? undefined : offset + length)
        return { eventState: 'detached', events: structuredClone(slice) }
      },
      async append(events: readonly SessionEvent[], options?: SessionHandleAppendOptions): Promise<void> {
        if (closed) throw new SessionHandleClosedError(id, 'append')
        if (access !== 'write') throw new SessionReadOnlyError(id, 'append')
        options?.signal?.throwIfAborted()
        pending.push(...structuredClone(events))
      },
      async flush(options?: SessionHandleFlushOptions): Promise<void> {
        if (closed) throw new SessionHandleClosedError(id, 'flush')
        if (access !== 'write') throw new SessionReadOnlyError(id, 'flush')
        options?.signal?.throwIfAborted()
        const current = savedSessions.get(key)
        if (current !== undefined && pending.length > 0) {
          savedSessions.set(key, { ...current, events: [...current.events, ...pending.splice(0)] })
        }
      },
      async close(): Promise<void> {
        if (closingPromise !== undefined) return closingPromise
        closingPromise = (async () => {
          if (closed) return
          if (access === 'write') {
            const current = savedSessions.get(key)
            if (current !== undefined && pending.length > 0) {
              savedSessions.set(key, { ...current, events: [...current.events, ...pending.splice(0)] })
            }
            activeWriters.delete(key)
          }
          closed = true
        })()
        return closingPromise
      },
      async [Symbol.asyncDispose](): Promise<void> {
        await handle.close()
      },
    }
    if (access === 'write') activeWriters.set(key, handle)
    return handle
  }

  class Tier5SessionPersistence extends SessionPersistence {
    readonly coordinator = {
      assertEventsSupported(_meta: SessionHeader, events: readonly SessionEvent[]) {
        for (const event of events) {
          if (KNOWN_SESSION_EVENT_TYPES.has(event.type) || event.ignorable === true) continue
          throw new Error(`Unsupported session event: ${event.type}`)
        }
      },
    }
    constructor(persistenceCtx: Context) {
      super(persistenceCtx)
      persistenceCtx.on('session/event', (session, event) => {
        void activeWriters.get(String(session.id))?.append([event])
      })
      persistenceCtx.on('session/flush', session => activeWriters.get(String(session.id))?.flush())
      persistenceCtx.on('session/disposed', session => {
        void activeWriters.get(String(session.id))?.close()
      })
    }
    override async create(header: SessionHeader, options?: SessionPersistenceCreateOptions): Promise<SessionHandle> {
      options?.signal?.throwIfAborted()
      const key = String(header.id)
      if (savedSessions.has(key)) throw new SessionAlreadyExistsError(header.id)
      if (activeWriters.has(key)) throw new SessionAlreadyOwnedError(header.id)
      savedSessions.set(key, {
        header: structuredClone(header),
        events: [],
        inheritedEventCount: options?.inheritedEventCount ?? SessionLogOffset(0),
      })
      return makeHandle(header.id, 'write')
    }
    override async open(id: SessionId, access: SessionAccess, options?: SessionPersistenceOpenOptions): Promise<SessionHandle> {
      options?.signal?.throwIfAborted()
      const key = String(id)
      if (!savedSessions.has(key)) throw new SessionPersistenceNotFoundError(id)
      if (access === 'write' && activeWriters.has(key)) throw new SessionAlreadyOwnedError(id)
      return makeHandle(id, access)
    }
    override async flush(): Promise<void> {
      await Promise.allSettled([...activeWriters.values()].map(w => w.flush()))
    }
    override async stat(id: SessionId, options?: SessionPersistenceStatOptions): Promise<SessionPersistenceSnapshot | undefined> {
      options?.signal?.throwIfAborted()
      const val = savedSessions.get(String(id))
      if (val === undefined) return undefined
      return {
        header: structuredClone(val.header),
        revision: SessionPersistenceRevision(createHash('sha256').update(JSON.stringify(val)).digest('hex')),
        eventCount: val.events.length,
      }
    }
    override async list(options?: SessionPersistenceListOptions): Promise<readonly SessionPersistenceSnapshot[]> {
      options?.signal?.throwIfAborted()
      return [...savedSessions.values()].map(val => ({
        header: structuredClone(val.header),
        revision: SessionPersistenceRevision(createHash('sha256').update(JSON.stringify(val)).digest('hex')),
        eventCount: val.events.length,
      }))
    }
  }

  ctx.plugin(Tier5SessionPersistence)
}

function installHostSubprocessRuntime(ctx: Context): void {
  ctx.provide('subprocess' as never, {
    spawn(spec: { argv: readonly string[]; cwd: string; env?: Record<string, string>; stdio?: unknown; graceMs?: number }) {
      const [cmd, ...args] = spec.argv
      const child = spawn(cmd!, args, {
        cwd: spec.cwd,
        env: spec.env ?? process.env,
        stdio: ['ignore', 'pipe', 'pipe'],
      })
      let stdout = ''
      let stderr = ''
      child.stdout?.on('data', chunk => { stdout += String(chunk) })
      child.stderr?.on('data', chunk => { stderr += String(chunk) })
      const done = new Promise<{ exitCode: number | null; signal: NodeJS.Signals | null; stdout: string; stderr: string }>((resolve, reject) => {
        child.once('error', reject)
        child.once('close', (exitCode, signal) => {
          resolve({ exitCode, signal, stdout, stderr })
        })
      })
      return { done }
    },
    async spawnTerminal(spec: { argv: readonly string[]; cwd: string }) {
      const [cmd, ...args] = spec.argv
      const child = spawn(cmd!, args, { cwd: spec.cwd, stdio: 'ignore' })
      const done = new Promise<{ exitCode: number | null; signal: NodeJS.Signals | null }>((resolve, reject) => {
        child.once('error', reject)
        child.once('close', (exitCode, signal) => resolve({ exitCode, signal }))
      })
      return { done }
    },
  } as never)
}

async function writeLarkChannelShimPlugin(ws: RayTempWorkspace, hookKey: string): Promise<string> {
  const shimPath = join(ws.root, 'lark-channel-shim.mjs')
  const larkLibUrl = pathToFileURL(join(repoRoot, 'plugins', 'lark-channel', 'lib', 'index.js')).href
  const source = [
    `import { Config as LarkConfig, LarkChannelService } from ${JSON.stringify(larkLibUrl)}`,
    'export const name = "dsh-ray-lark-channel"',
    'export const inject = ["assistantDelivery"]',
    'export const Config = LarkConfig',
    'export function apply(ctx, config) {',
    `  const hook = globalThis[${JSON.stringify(hookKey)}]`,
    '  if (!hook) throw new Error("missing lark shim hook")',
    '  hook.mounts += 1',
    '  ctx.effect(() => () => { hook.disposes += 1 }, "tier5-lark-shim-counter")',
    '  new LarkChannelService(ctx, config, {',
    '    createTransport: () => hook.transport,',
    '    env: { LARK_APP_SECRET: "test-lark-app-secret" },',
    '    writeLifecycleMarker: () => {},',
    '    dshHome: hook.dshHome,',
    '  })',
    '}',
    'export default { name, inject, Config, apply }',
    '',
  ].join('\n')
  await writeFile(shimPath, source, 'utf8')
  return shimPath
}

function buildDefaultPolicyRules(workspace: string): PolicyRule[] {
  return [
    { id: 'local-pair', effect: 'allow', subject: { kind: 'external', id: 'local:test' }, actions: ['pair.issue'], resource: { kind: 'message', id: 'pairing' }, context: { initiators: ['foreground'] } },
    { id: 'owner-ingest', effect: 'allow', subject: { kind: 'external', id: 'lark/bot-1/tenant-a/ou_owner' }, actions: ['pair.confirm', 'ingest'], resource: { kind: 'message', id: '*' }, context: { initiators: ['external'] } },
    { id: 'web-ingest', effect: 'allow', subject: { kind: 'external', id: 'web/browser/local/owner' }, actions: ['ingest'], resource: { kind: 'message', id: '*' }, context: { initiators: ['external'] } },
    { id: 'agent-reply', effect: 'allow', subject: { kind: 'agent', id: 'primary', workspace, principal: 'lark/bot-1/tenant-a/ou_owner' }, actions: ['reply'], resource: { kind: 'message', id: '*' }, context: { initiators: ['external'] } },
    { id: 'agent-tools', effect: 'allow', subject: { kind: 'agent', id: 'primary', workspace, principal: 'lark/bot-1/tenant-a/ou_owner' }, actions: ['execute'], resource: { kind: 'tool', id: '*' }, context: { initiators: ['external'] } },
  ]
}

interface ComposedCordisYamlConfig {
  readonly ws: RayTempWorkspace
  readonly larkShimPath: string
  readonly rules: PolicyRule[]
  readonly budgets?: readonly Record<string, unknown>[]
  readonly toolDefaultEffect?: 'deny' | 'allow'
  readonly proposalMaintenanceIntervalMs?: number
  readonly maxConcurrency?: number
  readonly shutdownGraceMs?: number
  readonly leaseMs?: number
  readonly schedulerEnabled?: boolean
  readonly tickIntervalMs?: number
}

function renderComposedCordisYaml(input: ComposedCordisYamlConfig): string {
  const personalAssistantUrl = pathToFileURL(join(repoRoot, 'plugins', 'personal-assistant', 'lib', 'index.js')).href
  const deliveryUrl = pathToFileURL(join(repoRoot, 'plugins', 'assistant-delivery', 'lib', 'index.js')).href
  const larkUrl = pathToFileURL(input.larkShimPath).href
  const entries = [
    {
      id: 'dsh-ray-personal-assistant',
      name: personalAssistantUrl,
      config: {
        assistantPolicy: {
          rayHome: input.ws.rayHome,
          databasePath: input.ws.sqlitePath('policy'),
          rules: input.rules,
          budgets: input.budgets ?? [],
          autoReview: { enabled: false },
          toolDefaultEffect: input.toolDefaultEffect ?? 'deny',
          proposalMaintenanceIntervalMs: input.proposalMaintenanceIntervalMs ?? 15_000,
        },
        personalMemory: {
          databasePath: input.ws.sqlitePath('memory'),
          automaticLearning: false,
          reconcileIntervalMs: 0,
        },
        personalWiki: {
          vaultRoot: join(input.ws.root, 'vault'),
          databasePath: input.ws.sqlitePath('wiki'),
        },
        assistantAutomations: {
          databasePath: input.ws.sqlitePath('automations'),
          runsPath: join(input.ws.root, 'runs'),
          schedulerEnabled: false,
        },
      },
    },
    {
      id: 'dsh-ray-assistant-delivery',
      name: deliveryUrl,
      inject: ['assistantPolicy'],
      config: {
        databasePath: input.ws.sqlitePath('delivery'),
        spoolPath: join(input.ws.root, 'spool'),
        schedulerEnabled: input.schedulerEnabled ?? true,
        tickIntervalMs: input.tickIntervalMs ?? 100,
        leaseMs: input.leaseMs ?? 10_000,
        shutdownGraceMs: input.shutdownGraceMs ?? 300,
        maxConcurrency: input.maxConcurrency ?? 4,
        defaultWorkspace: input.ws.workspace,
        defaultAgentPreset: 'primary',
        agentProvider: 'mock',
        agentModel: 'delivery-model',
      },
    },
    {
      id: 'dsh-ray-lark-channel',
      name: larkUrl,
      inject: ['assistantDelivery'],
      config: {
        enabled: true,
        account: 'bot-1',
        tenant: 'tenant-a',
        appId: 'cli_0000000000000001',
        appSecretEnv: 'LARK_APP_SECRET',
        domain: 'feishu',
        requireMentionInGroups: true,
        showProgress: true,
        progressDetails: 'direct',
        showBackgroundProgress: false,
        statusReactions: false,
        maxTextBytes: 65_536,
        staleAfterMs: 300_000,
      },
    },
  ]
  return `${JSON.stringify(entries, null, 2)}\n`
}

async function bootComposedBaseContext(
  ws: RayTempWorkspace,
  streamHandler: (options: GenerateOptions, callIndex: number) => AsyncIterable<StreamChunk>,
  options: { withSubprocess?: boolean } = {},
) {
  const ctx = new Context()
  activeContexts.push(ctx)
  ctx.baseUrl = pathToFileURL(`${ws.root}/`).href
  const savedSessions = new Map<string, SavedSession>()
  await mountAgentLoopTestDependencies(ctx, { systemPrompt: { personaPrefix: '' }, tools: { mode: 'native' } })
  installInMemoryPersistence(ctx, savedSessions)
  ctx.provide('agentPresets' as never, {
    resolve: async (id?: string) => ({ id: id ?? 'primary' }),
    mount: async (_agentCtx: Context, id?: string) => ({ id: id ?? 'primary' }),
    presetForSession: () => 'primary',
    select: async () => {},
  } as never)
  if (options.withSubprocess) {
    installHostSubprocessRuntime(ctx)
  }
  const llm = new ScriptedTier5LlmAdapter(streamHandler)
  ctx.llm.registerAdapter(['mock'], llm)
  await ctx.plugin(AgentLoop, { agents: [] })
  await ctx.plugin(Loader)
  ctx.loader.builtins.include = Include
  return { ctx, savedSessions, llm }
}

function larkMessage(messageId: string, text: string): LarkMessage {
  return {
    messageId,
    chatId: 'oc_tier5_dm',
    chatType: 'p2p',
    senderId: 'ou_owner',
    content: text,
    rawContentType: 'text',
    resources: [],
    mentionAll: false,
    mentionedBot: false,
    createTime: Date.now(),
  }
}

function pairLarkOwner(delivery: AssistantDeliveryService): void {
  const pairing = delivery.issuePairing('test', LARK_OWNER)
  delivery.confirmPairing({ challengeId: pairing.challenge.id, principal: LARK_OWNER, code: pairing.code })
}

async function waitForLarkReady(ctx: Context): Promise<void> {
  await waitUntil('lark-channel-mounted', () => ctx.get('larkChannel' as never) !== undefined)
  const svc = ctx.get('larkChannel' as never) as { whenReady(): Promise<void> }
  await svc.whenReady()
}

function unwrapCordisService<T>(service: T): T {
  const original = (service as unknown as Record<symbol, unknown> | undefined)?.[Symbol.for('cordis.original')]
  return (original ?? service) as T
}

function parseProgressEventContent(event: LarkProgressEvent): Record<string, unknown> {
  return JSON.parse(event.content) as Record<string, unknown>
}

describe('Tier 5 White-Box Adversarial Tests (Feature 19: M5B Reload, Cascade Minimization & Classified ACP/Error Notices)', () => {
  it('T5-F19-01: Composed Loader + Include mid-turn config reload drains cleanly, settles config-reload-interrupted when exceeded, and never marks assistant-delivery disabled after turns', async () => {
    const ws = await tracker.create('t5-f19-01-')
    const hookKey = `__tier5_lark_hook_${Date.now()}_${Math.random().toString(16).slice(2)}`
    activeGlobalHooks.push(hookKey)
    const transport = new RecordingLarkTransport()
    const hook: LarkShimHook = { mounts: 0, disposes: 0, dshHome: ws.dshHome, transport }
    ;(globalThis as Record<string, unknown>)[hookKey] = hook

    const larkShimPath = await writeLarkChannelShimPlugin(ws, hookKey)
    const cordisFile = join(ws.root, 'cordis.yml')
    const baseYamlCfg: ComposedCordisYamlConfig = {
      ws,
      larkShimPath,
      rules: buildDefaultPolicyRules(ws.workspace),
      shutdownGraceMs: 300,
      leaseMs: 10_000,
      maxConcurrency: 4,
      schedulerEnabled: true,
      tickIntervalMs: 100,
    }
    await writeFile(cordisFile, renderComposedCordisYaml(baseYamlCfg), 'utf8')

    const turn1Entered = deferred()
    const turn2Entered = deferred()
    const { ctx } = await bootComposedBaseContext(ws, async function* (options, callIndex) {
      if (callIndex === 1) {
        turn1Entered.resolve()
        await new Promise(resolve => setTimeout(resolve, 100))
        yield { type: 'block-start', index: 0, blockType: 'text' }
        yield { type: 'text-delta', index: 0, text: 'grace-ok' }
        yield { type: 'block-end', index: 0, block: { type: 'text', text: 'grace-ok' } }
        yield { type: 'finish', reason: { kind: 'stop' } }
        return
      }
      if (callIndex === 2) {
        turn2Entered.resolve()
        await new Promise<void>(resolve => {
          if (options.signal?.aborted) resolve()
          else options.signal?.addEventListener('abort', () => resolve(), { once: true })
        })
        throw new Error('aborted on reload')
      }
      yield { type: 'block-start', index: 0, blockType: 'text' }
      yield { type: 'text-delta', index: 0, text: 'remount-ok' }
      yield { type: 'block-end', index: 0, block: { type: 'text', text: 'remount-ok' } }
      yield { type: 'finish', reason: { kind: 'stop' } }
    })

    await ctx.loader.create({
      id: 'include',
      name: 'cordis:include',
      config: { path: pathToFileURL(cordisFile).href },
    } as never)
    await ctx.loader.await()
    await waitForLarkReady(ctx)

    const includeEntry = ctx.loader.resolve('include')
    const includeSubtree = includeEntry.subtree as unknown as {
      refresh(): Promise<void>
      journal: Map<string, { kind: string; changes?: Record<string, unknown> }>
    }

    const delivery = ctx.get('assistantDelivery') as AssistantDeliveryService
    expect(delivery).toBeDefined()
    pairLarkOwner(delivery)

    // Subcase A: turn completes within shutdownGraceMs (300ms) during maxConcurrency 4 -> 3 config reload
    await transport.emitMessage(larkMessage('om_t5_01_a', 'turn 1 within grace'))
    await turn1Entered.promise

    await writeFile(cordisFile, renderComposedCordisYaml({ ...baseYamlCfg, maxConcurrency: 3 }), 'utf8')
    await includeSubtree.refresh()
    await ctx.loader.await()

    await waitUntil(
      't5-f19-01-subcase-a-reply',
      () => transport.sent.some(s => (s.input.text ?? s.input.markdown) === 'grace-ok'),
      () => JSON.stringify(transport.sent),
    )

    const dbA = new DatabaseSync(ws.sqlitePath('delivery'), { readOnly: true })
    try {
      expect(dbA.prepare('SELECT status, failure_code FROM inbox_messages WHERE event_id = ?').get('om_t5_01_a')).toEqual({
        status: 'processed',
        failure_code: null,
      })
      expect(dbA.prepare("SELECT COUNT(*) AS cnt FROM inbox_messages WHERE failure_code = 'config-reload-interrupted'").get()).toEqual({
        cnt: 0,
      })
    } finally {
      dbA.close()
    }
    const deliveryEntryA = ctx.loader.resolve('include:dsh-ray-assistant-delivery')
    expect(deliveryEntryA.options.disabled).toBeUndefined()
    expect(deliveryEntryA.disabled).toBe(false)
    expect(includeSubtree.journal.get('dsh-ray-assistant-delivery')?.changes?.disabled).not.toBe(true)

    // Subcase B: turn exceeds grace -> settles config-reload-interrupted, never lease-expired/dispatch-ambiguous, and fresh turn succeeds after remount
    await transport.emitMessage(larkMessage('om_t5_01_b', 'turn 2 exceeds grace'))
    await turn2Entered.promise

    await writeFile(cordisFile, renderComposedCordisYaml({ ...baseYamlCfg, maxConcurrency: 2 }), 'utf8')
    await includeSubtree.refresh()
    await ctx.loader.await()
    await waitForLarkReady(ctx)

    const dbB = new DatabaseSync(ws.sqlitePath('delivery'), { readOnly: true })
    try {
      expect(dbB.prepare('SELECT status, failure_code FROM inbox_messages WHERE event_id = ?').get('om_t5_01_b')).toEqual({
        status: 'dead_letter',
        failure_code: 'config-reload-interrupted',
      })
    } finally {
      dbB.close()
    }
    const deliveryEntryB = ctx.loader.resolve('include:dsh-ray-assistant-delivery')
    expect(deliveryEntryB.options.disabled).toBeUndefined()
    expect(deliveryEntryB.disabled).toBe(false)

    // Remounted stack accepts /stop to clear the interrupted execution fence and completes a fresh turn (Loader never marked delivery disabled)
    await transport.emitMessage(larkMessage('om_t5_01_stop', '/stop'))
    await waitUntil(
      't5-f19-01-stop-recovery',
      () => transport.sent.some(s => s.options?.replyTo === 'om_t5_01_stop'),
      () => JSON.stringify(transport.sent),
    )
    await transport.emitMessage(larkMessage('om_t5_01_c', 'turn 3 after remount'))
    await waitUntil(
      't5-f19-01-remount-reply',
      () => transport.sent.some(s => (s.input.text ?? s.input.markdown) === 'remount-ok'),
      () => JSON.stringify(transport.sent),
    )
  })

  it('T5-F19-02: Full-stack cascade minimization keeps delivery & lark alive on benign rules/budgets/sibling updates with M2 bwrap isolation preserved, and restarts on structural/M2-kernel changes', async () => {
    const bwrap = await isLinuxBwrapAvailable()
    expect(bwrap.available).toBe(true)

    const ws = await tracker.create('t5-f19-02-')
    const kernelPath = join(ws.rayHome, 'kernel', 'kernel.json')
    const energyPath = join(ws.rayHome, 'energy', 'energy.sqlite')

    const hookKey = `__tier5_lark_hook_${Date.now()}_${Math.random().toString(16).slice(2)}`
    activeGlobalHooks.push(hookKey)
    const transport = new RecordingLarkTransport()
    const hook: LarkShimHook = { mounts: 0, disposes: 0, dshHome: ws.dshHome, transport }
    ;(globalThis as Record<string, unknown>)[hookKey] = hook

    const larkShimPath = await writeLarkChannelShimPlugin(ws, hookKey)
    const cordisFile = join(ws.root, 'cordis.yml')
    const initialRules = buildDefaultPolicyRules(ws.workspace)
    const baseYamlCfg: ComposedCordisYamlConfig = {
      ws,
      larkShimPath,
      rules: initialRules,
      budgets: [],
      toolDefaultEffect: 'deny',
      proposalMaintenanceIntervalMs: 15_000,
      shutdownGraceMs: 80,
      schedulerEnabled: true,
      tickIntervalMs: 100,
    }
    await writeFile(cordisFile, renderComposedCordisYaml(baseYamlCfg), 'utf8')

    const turnEntered = deferred()
    const releaseTurn = deferred()
    const { ctx } = await bootComposedBaseContext(
      ws,
      async function* () {
        turnEntered.resolve()
        await releaseTurn.promise
        yield { type: 'block-start', index: 0, blockType: 'text' }
        yield { type: 'text-delta', index: 0, text: 'cascade-minimized-ok' }
        yield { type: 'block-end', index: 0, block: { type: 'text', text: 'cascade-minimized-ok' } }
        yield { type: 'finish', reason: { kind: 'stop' } }
      },
      { withSubprocess: true },
    )

    try {
      await ctx.loader.create({
        id: 'include',
        name: 'cordis:include',
        config: { path: pathToFileURL(cordisFile).href },
      } as never)
      await ctx.loader.await()
      await waitForLarkReady(ctx)

      const kernelDigestBefore = await sha256File(kernelPath)
      const energyDigestBefore = await sha256File(energyPath)

      const includeSubtree = ctx.loader.resolve('include').subtree as unknown as { refresh(): Promise<void> }
      const policyBefore = unwrapCordisService(ctx.get('assistantPolicy') as AssistantPolicyService)
      const deliveryBefore = unwrapCordisService(ctx.get('assistantDelivery') as AssistantDeliveryService)
      expect(hook.mounts).toBe(1)
      expect(hook.disposes).toBe(0)
      pairLarkOwner(deliveryBefore)

      // Start an in-flight turn before benign PersonalAssistant update
      await transport.emitMessage(larkMessage('om_t5_02_benign', 'keep alive across benign update'))
      await turnEntered.promise

      const benignExtraRule: PolicyRule = {
        id: 'tier5-benign-rule',
        effect: 'allow',
        subject: { kind: 'external', id: 'lark/bot-1/tenant-a/ou_extra' },
        actions: ['ingest'],
        resource: { kind: 'message', id: '*' },
        context: { initiators: ['external'] },
      }
      await writeFile(
        cordisFile,
        renderComposedCordisYaml({
          ...baseYamlCfg,
          rules: [...initialRules, benignExtraRule],
          budgets: [{ id: 'tier5-benign-budget', metric: 'requests', limit: 100, periodMs: 60_000, scope: 'workspace' }],
          proposalMaintenanceIntervalMs: 30_000,
        }),
        'utf8',
      )
      await includeSubtree.refresh()
      await ctx.loader.await()

      releaseTurn.resolve()
      await waitUntil(
        't5-f19-02-benign-reply',
        () => transport.sent.some(s => (s.input.text ?? s.input.markdown) === 'cascade-minimized-ok'),
        () => JSON.stringify(transport.sent),
      )

      const policyAfterBenign = unwrapCordisService(ctx.get('assistantPolicy') as AssistantPolicyService)
      const deliveryAfterBenign = unwrapCordisService(ctx.get('assistantDelivery') as AssistantDeliveryService)
      expect(hook.disposes).toBe(0)
      expect(hook.mounts).toBe(1)
      expect(deliveryAfterBenign === deliveryBefore).toBe(true)
      expect(policyAfterBenign === policyBefore).toBe(true)

      const evalExtra = policyAfterBenign.evaluate({
        subject: { kind: 'external', id: 'lark/bot-1/tenant-a/ou_extra' },
        action: 'ingest',
        resource: { kind: 'message', id: 'm1' },
        context: { initiator: 'external' },
      })
      expect(evalExtra.effect).toBe('allow')

      // Verify M2 bwrap isolation on ctx.subprocess.spawn remains active after benign update
      const subprocess = ctx.get('subprocess' as never) as unknown as {
        spawn(spec: { argv: readonly string[]; cwd: string }): {
          done: Promise<{ exitCode: number | null; stdout: string; stderr: string }>
        }
      }
      const pythonProbe = subprocess.spawn({
        argv: [
          'python3',
          '-c',
          [
            'import sys',
            'results = []',
            `for p in [${JSON.stringify(kernelPath)}, ${JSON.stringify(energyPath)}]:`,
            '  try:',
            '    open(p, "rb").read(16)',
            '    results.append("READ_OK:" + p)',
            '  except Exception as e:',
            '    results.append("READ_ERR:" + type(e).__name__)',
            '  try:',
            '    open(p, "ab").write(b"X")',
            '    results.append("WRITE_OK:" + p)',
            '  except Exception as e:',
            '    results.append("WRITE_ERR:" + type(e).__name__)',
            'print("\\n".join(results))',
            'sys.exit(0 if any("_OK:" in r for r in results) else 1)',
          ].join('\n'),
        ],
        cwd: ws.workspace,
      })
      const probeRes = await pythonProbe.done
      expect(probeRes.exitCode).not.toBe(0)
      expect(probeRes.stdout).not.toContain('READ_OK')
      expect(probeRes.stdout).not.toContain('WRITE_OK')
      expect(await sha256File(kernelPath)).toBe(kernelDigestBefore)
      expect(await sha256File(energyPath)).toBe(energyDigestBefore)

      // Structural / M2-kernel change: toolDefaultEffect 'deny' -> 'allow' MUST trigger full restart
      await writeFile(
        cordisFile,
        renderComposedCordisYaml({
          ...baseYamlCfg,
          rules: [...initialRules, benignExtraRule],
          toolDefaultEffect: 'allow',
        }),
        'utf8',
      )
      await includeSubtree.refresh()
      await ctx.loader.await()
      await waitForLarkReady(ctx)

      const policyAfterStructural = unwrapCordisService(ctx.get('assistantPolicy') as AssistantPolicyService)
      expect(hook.disposes).toBe(1)
      expect(hook.mounts).toBe(2)
      expect(policyAfterStructural !== policyBefore).toBe(true)
      const defaultToolDecision = policyAfterStructural.authorizeToolExecution({
        callId: ToolCallId('c-default-tool'),
        rootCallId: ToolCallId('r-default-tool'),
        name: 'unlisted-tool',
        arguments: {},
        agent: {
          session: {
            header: {
              cwd: ws.workspace,
              agentPreset: 'unlisted-agent',
            },
          },
        } as never,
      })
      expect(defaultToolDecision).toMatchObject({ effect: 'allow', reasonCode: 'tool-default-allow' })
    } finally {
      releaseTurn.resolve()
    }
  })

  it('T5-F19-03: End-to-end composed reload cascade settles service-reload-interrupted, recovers SERVICE_RELOAD_INTERRUPTED progress card, and sends redacted mutation confirmation notice', async () => {
    const ws = await tracker.create('t5-f19-03-')
    const hookKey = `__tier5_lark_hook_${Date.now()}_${Math.random().toString(16).slice(2)}`
    activeGlobalHooks.push(hookKey)
    const transport = new RecordingLarkTransport()
    const hook: LarkShimHook = { mounts: 0, disposes: 0, dshHome: ws.dshHome, transport }
    ;(globalThis as Record<string, unknown>)[hookKey] = hook

    const larkShimPath = await writeLarkChannelShimPlugin(ws, hookKey)
    const cordisFile = join(ws.root, 'cordis.yml')
    const baseYamlCfg: ComposedCordisYamlConfig = {
      ws,
      larkShimPath,
      rules: buildDefaultPolicyRules(ws.workspace),
      toolDefaultEffect: 'deny',
      schedulerEnabled: true,
      tickIntervalMs: 100,
      shutdownGraceMs: 80,
      leaseMs: 10_000,
    }
    await writeFile(cordisFile, renderComposedCordisYaml(baseYamlCfg), 'utf8')

    const readToolDone = deferred()
    const writeToolDone = deferred()
    const step2Entered = deferred()
    let readCount = 0
    let writeCount = 0
    let step2Count = 0
    let llmCalls = 0
    const { ctx } = await bootComposedBaseContext(ws, async function* (options, callIndex) {
      llmCalls += 1
      if (callIndex === 1) {
        const readArgs = JSON.stringify({ query: 'sk-testsecret999 /home/alice/.ray/secret' })
        const writeArgs = JSON.stringify({ file_path: join(ws.workspace, 'note.txt'), content: 'ok' })
        yield {
          type: 'block-start',
          index: 0,
          blockType: 'tool-call',
        }
        yield {
          type: 'tool-call-delta',
          index: 0,
          id: ToolCallId('call_read_1'),
          name: 'web_search',
          argumentsDelta: readArgs,
        }
        yield {
          type: 'block-end',
          index: 0,
          block: {
            type: 'tool-call',
            id: ToolCallId('call_read_1'),
            name: 'web_search',
            arguments: readArgs,
          },
        }
        yield {
          type: 'block-start',
          index: 1,
          blockType: 'tool-call',
        }
        yield {
          type: 'tool-call-delta',
          index: 1,
          id: ToolCallId('call_write_1'),
          name: 'write',
          argumentsDelta: writeArgs,
        }
        yield {
          type: 'block-end',
          index: 1,
          block: {
            type: 'tool-call',
            id: ToolCallId('call_write_1'),
            name: 'write',
            arguments: writeArgs,
          },
        }
        yield { type: 'finish', reason: { kind: 'tool-calls' } }
        return
      }
      step2Count += 1
      step2Entered.resolve()
      await new Promise<void>(resolve => {
        if (options.signal?.aborted) resolve()
        else options.signal?.addEventListener('abort', () => resolve(), { once: true })
      })
      throw new Error('aborted with sk-testsecret999 at /home/alice/.ray/secret')
    })

    const { defineTool } = await loadDshTools<{ defineTool: (def: unknown) => unknown }>()
    const toolsService = ctx.get('tools') as unknown as {
      register(def: unknown): () => void
    }
    toolsService.register(defineTool({
      name: 'web_search',
      description: 'Read-only search',
      parameters: { query: { type: 'string' } },
      output: {
        schema: { type: 'object', additionalProperties: false, properties: { ok: { type: 'boolean', required: true } } },
        render: (_a: unknown, v: unknown) => [{ type: 'text', text: JSON.stringify(v) }],
      },
      async execute() {
        readCount += 1
        readToolDone.resolve()
        return { ok: true }
      },
    }))
    toolsService.register(defineTool({
      name: 'write',
      description: 'Mutating file write',
      parameters: { file_path: { type: 'string' }, content: { type: 'string' } },
      output: {
        schema: { type: 'object', additionalProperties: false, properties: { ok: { type: 'boolean', required: true } } },
        render: (_a: unknown, v: unknown) => [{ type: 'text', text: JSON.stringify(v) }],
      },
      async execute() {
        writeCount += 1
        writeToolDone.resolve()
        return { ok: true }
      },
    }))

    await ctx.loader.create({
      id: 'include',
      name: 'cordis:include',
      config: { path: pathToFileURL(cordisFile).href },
    } as never)
    await ctx.loader.await()
    await waitForLarkReady(ctx)

    const includeSubtree = ctx.loader.resolve('include').subtree as unknown as { refresh(): Promise<void> }
    const delivery = ctx.get('assistantDelivery') as AssistantDeliveryService
    pairLarkOwner(delivery)

    await transport.emitMessage(larkMessage('om_t5_03_1', 'run read and write then reload'))
    await withDeadline(
      't5-f19-03-tools-and-step2',
      Promise.all([readToolDone.promise, writeToolDone.promise, step2Entered.promise]),
      () => JSON.stringify({
        llmCalls,
        readCount,
        writeCount,
        step2Count,
        progressCreated: transport.progressCreated.length,
        progressEvents: transport.progressEvents,
        sent: transport.sent,
      }),
      5_000,
    )
    await waitUntil('t5-f19-03-progress-created', () => transport.progressCreated.length >= 1)

    // Structural reload via PersonalAssistant toolDefaultEffect triggers LarkChannel teardown before Delivery teardown
    await writeFile(cordisFile, renderComposedCordisYaml({ ...baseYamlCfg, toolDefaultEffect: 'allow' }), 'utf8')
    await withDeadline('t5-f19-03-refresh', includeSubtree.refresh(), undefined, 5_000)
    await withDeadline('t5-f19-03-loader-await', ctx.loader.await(), undefined, 5_000)
    await waitForLarkReady(ctx)

    const db = new DatabaseSync(ws.sqlitePath('delivery'), { readOnly: true })
    try {
      const inboxRow = db.prepare('SELECT id, status, failure_code FROM inbox_messages WHERE event_id = ?').get('om_t5_03_1') as {
        id: string
        status: string
        failure_code: string | null
      }
      expect(inboxRow.status).toBe('dead_letter')
      expect(inboxRow.failure_code).toBe('service-reload-interrupted')

      const summaryRow = db.prepare(
        'SELECT failure_code, summary_json FROM delivery_interrupted_turn_summaries WHERE inbox_id = ?',
      ).get(inboxRow.id) as { failure_code: string; summary_json: string } | undefined
      expect(summaryRow?.failure_code).toBe('service-reload-interrupted')
      const summary = JSON.parse(summaryRow!.summary_json) as Record<string, unknown>
      expect(summary).toMatchObject({
        completedMutations: 1,
        readOnlyCalls: 1,
        mutationState: 'completed',
      })
    } finally {
      db.close()
    }

    // After remount: recovered progress card MUST emit SERVICE_RELOAD_INTERRUPTED (never TASK_RESULT_UNKNOWN)
    await waitUntil(
      't5-f19-03-progress-recovered',
      () => transport.progressEvents.some(batch => batch.events.some(ev => ev.eventType === 'RUN_ERROR')),
      () => JSON.stringify(transport.progressEvents),
    )
    const allProgressEvents = transport.progressEvents.flatMap(batch => batch.events)
    const runError = allProgressEvents.find(ev => ev.eventType === 'RUN_ERROR')!
    expect(parseProgressEventContent(runError)).toMatchObject({ code: 'SERVICE_RELOAD_INTERRUPTED' })
    expect(allProgressEvents.some(ev => ev.eventType === 'RUN_ERROR' && parseProgressEventContent(ev).code === 'TASK_RESULT_UNKNOWN')).toBe(false)
    const progressBodies = allProgressEvents
      .filter(ev => ev.eventType === 'TEXT_MESSAGE_CONTENT')
      .map(ev => String(parseProgressEventContent(ev).delta ?? ''))
      .join('\n')
    expect(progressBodies).toContain('服务热更新/重载中断了本次等待，不会自动重跑；请查看最新状态通知。')
    expect(progressBodies).not.toContain('sk-testsecret999')
    expect(progressBodies).not.toContain('/home/alice/.ray')

    // After remount: scheduler delivers redacted owner notice with exact mutation confirmation
    await waitUntil(
      't5-f19-03-notice-sent',
      () => transport.sent.some(s => (s.input.text ?? s.input.markdown ?? '').includes('服务热更新/重载')),
      () => JSON.stringify(transport.sent),
    )
    const notice = transport.sent.find(s => (s.input.text ?? s.input.markdown ?? '').includes('服务热更新/重载'))!
    const noticeText = notice.input.text ?? notice.input.markdown ?? ''
    expect(noticeText).toContain('中断前已完成 1 项操作，无进行中的未确认写入')
    expect(noticeText).not.toContain('sk-testsecret999')
    expect(noticeText).not.toContain('/home/alice/.ray')
  })

  it('T5-F19-04: Concurrent Lark + NativeWebOwner co-holder mid-turn reload and partial co-holder expiry', async () => {
    const ws = await tracker.create('t5-f19-04-')
    const savedSessions = new Map<string, SavedSession>()
    const ctx = new Context()
    activeContexts.push(ctx)
    ctx.baseUrl = pathToFileURL(`${ws.root}/`).href

    await mountAgentLoopTestDependencies(ctx, { systemPrompt: { personaPrefix: '' }, tools: { mode: 'native' } })
    installInMemoryPersistence(ctx, savedSessions)
    ctx.provide('agentPresets' as never, {
      resolve: async (id?: string) => ({ id: id ?? 'primary' }),
      mount: async (_agentCtx: Context, id?: string) => ({ id: id ?? 'primary' }),
      presetForSession: () => 'primary',
      select: async () => {},
    } as never)

    const turn2Gate = deferred()
    const holder2TurnEntered = deferred()
    const larkTurnEntered = deferred()
    const webReloadEntered = deferred()
    let streamCount = 0
    const llm = new ScriptedTier5LlmAdapter(async function* (options) {
      streamCount += 1
      if (streamCount === 1) {
        // Seed Lark turn to establish canonical owner session
        yield { type: 'block-start', index: 0, blockType: 'text' }
        yield { type: 'text-delta', index: 0, text: 'seed-ok' }
        yield { type: 'block-end', index: 0, block: { type: 'text', text: 'seed-ok' } }
        yield { type: 'finish', reason: { kind: 'stop' } }
        return
      }
      if (streamCount === 2) {
        holder2TurnEntered.resolve()
        await turn2Gate.promise
        yield { type: 'block-start', index: 0, blockType: 'text' }
        yield { type: 'text-delta', index: 0, text: 'coholder-2-ok' }
        yield { type: 'block-end', index: 0, block: { type: 'text', text: 'coholder-2-ok' } }
        yield { type: 'finish', reason: { kind: 'stop' } }
        return
      }
      if (streamCount === 3) {
        webReloadEntered.resolve()
        await new Promise<void>(resolve => {
          if (options.signal?.aborted) resolve()
          else options.signal?.addEventListener('abort', () => resolve(), { once: true })
        })
        throw new Error('web aborted on reload')
      }
      larkTurnEntered.resolve()
      await new Promise<void>(resolve => {
        if (options.signal?.aborted) resolve()
        else options.signal?.addEventListener('abort', () => resolve(), { once: true })
      })
      throw new Error('lark aborted on reload')
    })
    ctx.llm.registerAdapter(['mock'], llm)
    await ctx.plugin(AgentLoop, { agents: [] })

    await ctx.plugin(AssistantPolicyService, {
      rayHome: ws.rayHome,
      databasePath: ws.sqlitePath('policy'),
      rules: buildDefaultPolicyRules(ws.workspace),
      budgets: [],
      autoReview: { enabled: false },
    })

    const { AssistantDeliveryService: DeliveryServiceClass } = await import('@dsh-ray/assistant-delivery')
    const deliveryConfig = {
      databasePath: ws.sqlitePath('delivery'),
      spoolPath: join(ws.root, 'spool'),
      schedulerEnabled: false,
      defaultWorkspace: ws.workspace,
      defaultAgentPreset: 'primary',
      agentProvider: 'mock',
      agentModel: 'delivery-model',
      leaseMs: 10_000,
      shutdownGraceMs: 40,
    }
    const deliveryFiber = ctx.plugin(DeliveryServiceClass, deliveryConfig)
    await deliveryFiber
    const service = ctx.get('assistantDelivery') as AssistantDeliveryService
    const store = (service as unknown as {
      deliveryStore: {
        issuePairing(p: ExternalPrincipalKey, opts: { ttlMs: number; maxAttempts: number }): { challenge: { id: string }; code: string }
        confirmPairing(i: { challengeId: string; principal: ExternalPrincipalKey; code: string }): { version: number }
        linkPrincipal(i: { owner: ExternalPrincipalKey; linked: ExternalPrincipalKey; expectedLinkedVersion: number }): void
        getActiveBinding(c: { channel: 'lark'; account: string; tenant: string; kind: 'dm'; chat: string }): { sessionId: string } | undefined
        getInboxByProviderEvent(c: string, a: string, e: string): { status: string; failureCode?: string } | undefined
        renewInboxClaim: (...args: unknown[]) => boolean
      }
    }).deliveryStore

    pairLarkOwner(service)
    const webIssue = store.issuePairing(WEB_OWNER, { ttlMs: 60_000, maxAttempts: 3 })
    const webOwnerRec = store.confirmPairing({ challengeId: webIssue.challenge.id, principal: WEB_OWNER, code: webIssue.code })
    store.linkPrincipal({ owner: LARK_OWNER, linked: WEB_OWNER, expectedLinkedVersion: webOwnerRec.version })

    const transport = new RecordingLarkTransport()
    const { LarkDeliveryAdapter } = await import('@dsh-ray/lark-channel')
    const adapter = new LarkDeliveryAdapter(
      { account: 'bot-1', tenant: 'tenant-a', requireMentionInGroups: true, maxTextBytes: 65_536, staleAfterMs: 300_000 },
      transport,
      { statusReactions: false },
    )
    await service.registerAdapter(adapter)

    // Establish canonical owner session via an initial Lark turn
    await transport.emitMessage(larkMessage('om_t5_04_seed', 'seed canonical session'))
    await service.tick()
    await service.whenIdle()
    const canonical = store.getActiveBinding({ channel: 'lark', account: 'bot-1', tenant: 'tenant-a', kind: 'dm', chat: 'oc_tier5_dm' })!
    expect(canonical).toBeDefined()
    const canonicalSessionId = canonical.sessionId

    // Subcase A: Partial co-holder expiry (holder1 short 80ms expires while holder2 long 5_000ms succeeds)
    const nativeTimeout = AbortSignal.timeout.bind(AbortSignal)
    let timeoutCall = 0
    vi.spyOn(AbortSignal, 'timeout').mockImplementation(ms => {
      if (ms === 5_000) {
        timeoutCall += 1
        if (timeoutCall === 1) return nativeTimeout(80)
      }
      return nativeTimeout(ms)
    })

    let webAccess: NativeWebOwnerAccess | undefined
    const webFiber = ctx.plugin({
      name: 'tier5-web-coholders',
      inject: ['assistantDelivery', 'agents', 'sessions', 'llm'],
      apply(wCtx) {
        webAccess = wCtx.assistantDelivery.bindNativeWebOwner(wCtx, {
          principal: WEB_OWNER,
          workspace: ws.workspace,
          preset: 'primary',
          maxExecutionMs: 5_000,
        })
      },
    })
    await webFiber

    const h1 = await webAccess!.resume({
      resumeSessionId: SessionId(canonicalSessionId),
      agentOptions: { provider: 'mock', model: 'delivery-model' },
    })
    const h2 = await webAccess!.resume({
      resumeSessionId: SessionId(canonicalSessionId),
      agentOptions: { provider: 'mock', model: 'delivery-model' },
    })
    expect(h2.agent === h1.agent).toBe(true)

    // Start a prompt on holder2 while holder1 (80ms) expires in-flight -> holder2 stays alive and finishes cleanly
    const turn1Done = deferred()
    ctx.on('session/event', (session, event) => {
      if (session === h2.agent.session && event.type === 'turn/end' && event.data.reason.kind === 'completed') {
        turn1Done.resolve()
      }
    })
    const msg1 = [{ type: 'text' as const, text: 'holder2 prompt while holder1 expires' }]
    await expect(webAccess!.prompt({
      sessionId: canonicalSessionId,
      requestId: 'req-t5-04-h2',
      text: msg1[0]!.text,
      content: msg1,
    }, async () => {
      h2.agent.followup(createUserMessage({ content: msg1, source: { kind: 'user', rpcId: 'req-t5-04-h2' as never } }))
      return { accepted: true }
    }, new AbortController().signal)).resolves.toEqual({ accepted: true })
    await holder2TurnEntered.promise

    // Wait >80ms so holder1 deadline expires naturally while holder2 stays active
    await new Promise(resolve => setTimeout(resolve, 140))
    expect(webAccess!.get(canonicalSessionId) === h2.agent).toBe(true)
    turn2Gate.resolve()
    await turn1Done.promise
    await h2.agent.whenIdle()
    await waitUntil(
      't5-f19-04-subcase-a',
      () => store.getInboxByProviderEvent('web', 'browser', 'req-t5-04-h2')?.status === 'processed',
    )
    await h1.dispose()
    await h2.dispose()

    // Subcase B: Concurrent Lark + Web co-holder active during reload past shutdownGraceMs
    const renewSpy = vi.spyOn(store, 'renewInboxClaim')
    const h2b = await webAccess!.resume({
      resumeSessionId: SessionId(canonicalSessionId),
      agentOptions: { provider: 'mock', model: 'delivery-model' },
    })
    const msg2 = [{ type: 'text' as const, text: 'concurrent web turn during reload' }]
    await webAccess!.prompt({
      sessionId: canonicalSessionId,
      requestId: 'req-t5-04-web-reload',
      text: msg2[0]!.text,
      content: msg2,
    }, async () => {
      h2b.agent.followup(createUserMessage({ content: msg2, source: { kind: 'user', rpcId: 'req-t5-04-web-reload' as never } }))
      return { accepted: true }
    }, new AbortController().signal)
    await webReloadEntered.promise

    const progressCountBefore = transport.progressCreated.length
    await transport.emitMessage(larkMessage('om_t5_04_lark', 'concurrent lark turn'))
    const larkRunning = service.tick().then(() => service.whenIdle())
    await waitUntil(
      't5-f19-04-lark-started',
      () => transport.progressCreated.length > progressCountBefore,
    )

    renewSpy.mockClear()
    await deliveryFiber.dispose()
    await larkRunning
    void larkTurnEntered

    const db = new DatabaseSync(ws.sqlitePath('delivery'), { readOnly: true })
    try {
      expect(db.prepare('SELECT status, failure_code FROM inbox_messages WHERE event_id = ?').get('om_t5_04_lark')).toEqual({
        status: 'dead_letter',
        failure_code: 'service-reload-interrupted',
      })
      expect(db.prepare('SELECT status, failure_code FROM inbox_messages WHERE event_id = ?').get('req-t5-04-web-reload')).toEqual({
        status: 'dead_letter',
        failure_code: 'service-reload-interrupted',
      })
      const webInbox = db.prepare('SELECT id FROM inbox_messages WHERE event_id = ?').get('req-t5-04-web-reload') as { id: string }
      const webSummary = db.prepare(
        'SELECT failure_code, summary_json FROM delivery_interrupted_turn_summaries WHERE inbox_id = ?',
      ).get(webInbox.id) as { failure_code: string; summary_json: string } | undefined
      expect(webSummary?.failure_code).toBe('service-reload-interrupted')
      expect(JSON.parse(webSummary!.summary_json)).toMatchObject({ mutationState: 'none' })
    } finally {
      db.close()
    }
    // After dispose/cancel settles, #timer must never renew
    const renewCountAtDispose = renewSpy.mock.calls.length
    await new Promise(resolve => setTimeout(resolve, 150))
    expect(renewSpy.mock.calls.length).toBe(renewCountAtDispose)
  })

  it('T5-F19-05: End-to-end ACP_PROTOCOL_ERROR & "TraeX ACP execution was aborted" dead-letter as agent-turn-provider-aborted with redacted notice & progress card', async () => {
    const ws = await tracker.create('t5-f19-05-')
    const hookKey = `__tier5_lark_hook_${Date.now()}_${Math.random().toString(16).slice(2)}`
    activeGlobalHooks.push(hookKey)
    const transport = new RecordingLarkTransport()
    const hook: LarkShimHook = { mounts: 0, disposes: 0, dshHome: ws.dshHome, transport }
    ;(globalThis as Record<string, unknown>)[hookKey] = hook

    const larkShimPath = await writeLarkChannelShimPlugin(ws, hookKey)
    const cordisFile = join(ws.root, 'cordis.yml')
    await writeFile(cordisFile, renderComposedCordisYaml({
      ws,
      larkShimPath,
      rules: buildDefaultPolicyRules(ws.workspace),
      schedulerEnabled: true,
      tickIntervalMs: 100,
      shutdownGraceMs: 120,
    }), 'utf8')

    const { ctx } = await bootComposedBaseContext(ws, async function* (options, callIndex) {
      if (options.signal === undefined) yield* []
      if (callIndex === 1) {
        throw LlmError.fromFailure({
          message: 'TraeX ACP failed token=sk-secret12345 at /home/owner/.ray/credentials/key',
          code: 'ACP_PROTOCOL_ERROR',
        })
      }
      throw new Error('TraeX ACP execution was aborted: Bearer topsecret999 at /data00/private/file')
    })

    await ctx.loader.create({
      id: 'include',
      name: 'cordis:include',
      config: { path: pathToFileURL(cordisFile).href },
    } as never)
    await ctx.loader.await()
    await waitForLarkReady(ctx)

    const delivery = ctx.get('assistantDelivery') as AssistantDeliveryService
    pairLarkOwner(delivery)

    await transport.emitMessage(larkMessage('om_t5_05_acp_1', 'trigger acp protocol error'))
    await waitUntil(
      't5-f19-05-turn1-notice',
      () => transport.sent.length >= 1
        && transport.progressEvents.filter(b => b.events.some(e => e.eventType === 'RUN_ERROR')).length >= 1,
      () => JSON.stringify({ sent: transport.sent, progress: transport.progressEvents }),
    )

    await transport.emitMessage(larkMessage('om_t5_05_acp_2', 'trigger traex abort'))
    await waitUntil(
      't5-f19-05-turn2-notice',
      () => transport.sent.length >= 2
        && transport.progressEvents.filter(b => b.events.some(e => e.eventType === 'RUN_ERROR')).length >= 2,
      () => JSON.stringify({ sent: transport.sent, progress: transport.progressEvents }),
    )

    const db = new DatabaseSync(ws.sqlitePath('delivery'), { readOnly: true })
    try {
      expect(db.prepare('SELECT status, failure_code FROM inbox_messages WHERE event_id = ?').get('om_t5_05_acp_1')).toEqual({
        status: 'dead_letter',
        failure_code: 'agent-turn-provider-aborted',
      })
      expect(db.prepare('SELECT status, failure_code FROM inbox_messages WHERE event_id = ?').get('om_t5_05_acp_2')).toEqual({
        status: 'dead_letter',
        failure_code: 'agent-turn-provider-aborted',
      })
    } finally {
      db.close()
    }

    const runErrors = transport.progressEvents
      .flatMap(b => b.events)
      .filter(e => e.eventType === 'RUN_ERROR')
      .map(parseProgressEventContent)
    expect(runErrors).toHaveLength(2)
    for (const errPayload of runErrors) {
      expect(['PROVIDER_ABORTED', 'ACP_PROTOCOL_ERROR']).toContain(errPayload['code'])
    }

    const progressTexts = transport.progressEvents
      .flatMap(b => b.events)
      .filter(e => e.eventType === 'TEXT_MESSAGE_CONTENT')
      .map(e => String(parseProgressEventContent(e)['delta'] ?? ''))
    expect(progressTexts.filter(t => t.includes('任务未完成：外部 ACP 运行器或模型流中断'))).toHaveLength(2)

    expect(transport.sent).toHaveLength(2)
    for (const entry of transport.sent) {
      expect(entry.input.text).toContain('外部运行器 / ACP 或模型流中途被中止')
      expect(entry.input.text).not.toContain('sk-secret12345')
      expect(entry.input.text).not.toContain('topsecret999')
      expect(entry.input.text).not.toContain('/home/owner/.ray')
      expect(entry.input.text).not.toContain('/data00/private/file')
    }

    // Ensure cordis.yml or file system didn't get disabled mutations
    expect(existsSync(cordisFile)).toBe(true)
    expect(await readFile(cordisFile, 'utf8')).toContain('dsh-ray-assistant-delivery')
  })
})
