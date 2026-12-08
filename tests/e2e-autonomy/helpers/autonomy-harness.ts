import { createHash, randomUUID } from 'node:crypto'
import { existsSync, readFileSync } from 'node:fs'
import { chmod, mkdir } from 'node:fs/promises'
import { join, resolve } from 'node:path'
import { DatabaseSync, type SQLInputValue } from 'node:sqlite'
import { pathToFileURL } from 'node:url'
import { Context } from '@deepseek-ai/cordis'
import Loader from '@deepseek-ai/cordis-plugin-loader'
import type { Agent, AgentHandle } from '@deepseek-ai/dsh-agent'
import AgentLoop from '@deepseek-ai/dsh-agent-loop'
import { mountAgentLoopTestDependencies } from '@deepseek-ai/dsh-agent-loop-testkit'
import {
  LlmAdapter,
  ReasoningEffortId,
  ToolCallId,
  createUserMessage,
  type GenerateOptions,
  type LlmModelInfo,
  type LlmProviderInfo,
  type LlmResolvedModelInfo,
  type StreamChunk,
} from '@deepseek-ai/dsh-llm'
import PermissionPresets from '@deepseek-ai/dsh-permission-presets'
import {
  KNOWN_SESSION_EVENT_TYPES,
  SessionId,
  SessionLogOffset,
  type Session,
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
import TypertRegistry from '@deepseek-ai/dsh-typert-registry'
import ApprovalService, { type ApprovalOutcome, type ApprovalRequest } from '@deepseek-ai/dsh-user-approval'
import type { AssistantAutomationsService, Config as AssistantAutomationsConfig } from '@dsh-ray/assistant-automations'
import type {
  AssistantDeliveryService,
  Config as AssistantDeliveryConfig,
  DeliveryAdapter,
  ExternalPrincipalKey,
  OutboundIntent,
} from '@dsh-ray/assistant-delivery'
import type { AssistantPolicyService, Config as AssistantPolicyConfig, PolicyRule } from '@dsh-ray/assistant-policy'
import type { PersonalMemoryService, Config as PersonalMemoryConfig } from '@dsh-ray/personal-memory'
import type { PersonalWikiService, Config as PersonalWikiConfig } from '@dsh-ray/personal-wiki'
import { parse as parseYaml } from 'yaml'
import type {
  AssistantProactiveService,
  Config as AssistantProactiveConfig,
} from '../../../plugins/assistant-proactive/lib/index.js'
import type { Config as PersonalAssistantConfig } from '../../../plugins/personal-assistant/lib/index.js'
import { readCordisPatch } from '../../e2e-ray/helpers/packages.ts'
import { isLinuxBwrapAvailable } from '../../e2e-ray/helpers/sandbox-probes.ts'
import {
  createRayWorkspaceTracker,
  repoRoot,
  type RayTempWorkspace,
  type RayWorkspaceTracker,
} from '../../e2e-ray/helpers/workspace.ts'

export { repoRoot, isLinuxBwrapAvailable }
export type { RayTempWorkspace, RayWorkspaceTracker }

export interface AutonomyEnvTracker extends RayWorkspaceTracker {
  setRayHomeEnv(rayHome: string | undefined): void
  setDshHomeEnv(dshHome: string | undefined): void
  restoreEnv(): void
}

export function createAutonomyTracker(): AutonomyEnvTracker {
  const base = createRayWorkspaceTracker()
  const hadRayHome = Object.hasOwn(process.env, 'RAY_HOME')
  const prevRayHome = process.env['RAY_HOME']
  const hadDshHome = Object.hasOwn(process.env, 'DSH_HOME')
  const prevDshHome = process.env['DSH_HOME']
  const hadTmpdir = Object.hasOwn(process.env, 'TMPDIR')
  const prevTmpdir = process.env['TMPDIR']

  const restoreEnv = (): void => {
    if (hadRayHome) {
      process.env['RAY_HOME'] = prevRayHome
    } else {
      delete process.env['RAY_HOME']
    }
    if (hadDshHome) {
      process.env['DSH_HOME'] = prevDshHome
    } else {
      delete process.env['DSH_HOME']
    }
    if (hadTmpdir) {
      process.env['TMPDIR'] = prevTmpdir
    } else {
      delete process.env['TMPDIR']
    }
  }

  return {
    create: prefix => base.create(prefix),
    setRayHomeEnv(rayHome: string | undefined): void {
      if (rayHome === undefined) {
        delete process.env['RAY_HOME']
      } else {
        process.env['RAY_HOME'] = rayHome
      }
    },
    setDshHomeEnv(dshHome: string | undefined): void {
      if (dshHome === undefined) {
        delete process.env['DSH_HOME']
      } else {
        process.env['DSH_HOME'] = dshHome
      }
    },
    restoreEnv,
    async cleanupAll(): Promise<void> {
      try {
        await base.cleanupAll()
      } finally {
        restoreEnv()
      }
    },
  }
}

export interface ParsedPersonalAssistantPatch {
  readonly permission: Record<string, unknown>
  readonly personalAssistant: Partial<PersonalAssistantConfig>
}

export async function readPersonalAssistantPatchConfig(): Promise<ParsedPersonalAssistantPatch> {
  const patch = await readCordisPatch('personal-assistant')
  const sections = patch.raw.split('\n- insert:')
  const topList = (parseYaml(sections[0] ?? '') ?? []) as Array<{ id?: string; config?: Record<string, unknown> }>
  const permissionEntry = topList.find(entry => entry.id === 'permission')
  const insertPart = sections[1] ? (parseYaml(sections[1]) ?? []) as Array<{ id?: string; config?: Partial<PersonalAssistantConfig> }> : []
  const paEntry = insertPart.find(entry => entry.id === 'dsh-ray-personal-assistant')
  return {
    permission: permissionEntry?.config ?? {},
    personalAssistant: paEntry?.config ?? {},
  }
}

export async function readPluginPatchEntry(slug: string, rowId?: string): Promise<Record<string, unknown> | undefined> {
  const patch = await readCordisPatch(slug)
  const parsed = patch.parsed
  if (!Array.isArray(parsed)) return undefined
  for (const item of parsed) {
    if (item && typeof item === 'object') {
      const rec = item as { id?: string; insert?: Array<{ id?: string; config?: Record<string, unknown> }>; config?: Record<string, unknown> }
      if (rowId === undefined || rec.id === rowId) {
        if (rec.config) return rec.config
      }
      if (Array.isArray(rec.insert)) {
        for (const sub of rec.insert) {
          if (sub && typeof sub === 'object' && (rowId === undefined || sub.id === rowId)) {
            return sub.config
          }
        }
      }
    }
  }
  return undefined
}

export type ScriptedLlmHandler = (
  options: GenerateOptions,
  context: Readonly<{ callIndex: number }>,
) => AsyncIterable<StreamChunk>

export class ScriptedAutonomyLlmAdapter extends LlmAdapter {
  private seq = 0
  private readonly handler: ScriptedLlmHandler | undefined

  constructor(handler?: ScriptedLlmHandler) {
    super()
    this.handler = handler
  }

  override providerInfo(provider: string): LlmProviderInfo {
    return { id: provider, name: `Autonomy Mock (${provider})` }
  }

  override async listModels(provider: string): Promise<readonly LlmModelInfo[]> {
    return [{ provider, id: 'ray-fast', name: 'ray-fast', inputModalities: ['text'] }]
  }

  override async resolveModel(
    provider: string,
    model: string,
    _signal?: AbortSignal,
  ): Promise<LlmResolvedModelInfo> {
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

  override async * stream(options: GenerateOptions): AsyncIterable<StreamChunk> {
    const callIndex = ++this.seq
    if (this.handler !== undefined) {
      yield* this.handler(options, { callIndex })
      return
    }
    const text = `ack-${callIndex}`
    yield { type: 'block-start', index: 0, blockType: 'text' }
    yield { type: 'text-delta', index: 0, text }
    yield { type: 'block-end', index: 0, block: { type: 'text', text } }
    yield { type: 'usage', usage: { inputTokens: 10, outputTokens: 5, totalTokens: 15 } }
    yield { type: 'finish', reason: { kind: 'stop' } }
  }
}

export function createTextLlmHandler(replyOrFn: string | ((options: GenerateOptions, callIndex: number) => string)): ScriptedLlmHandler {
  return async function* (options, { callIndex }) {
    const text = typeof replyOrFn === 'function' ? replyOrFn(options, callIndex) : replyOrFn
    yield { type: 'block-start', index: 0, blockType: 'text' }
    yield { type: 'text-delta', index: 0, text }
    yield { type: 'block-end', index: 0, block: { type: 'text', text } }
    yield { type: 'usage', usage: { inputTokens: 12, outputTokens: 8, totalTokens: 20 } }
    yield { type: 'finish', reason: { kind: 'stop' } }
  }
}

export interface QueuedToolCall {
  readonly name: string
  readonly args: Record<string, unknown>
}

export function createToolSequenceLlmHandler(
  scriptFn: (options: GenerateOptions, callIndex: number) => readonly QueuedToolCall[] | string,
): ScriptedLlmHandler {
  return async function* (options, { callIndex }) {
    const action = scriptFn(options, callIndex)
    if (typeof action === 'string') {
      yield { type: 'block-start', index: 0, blockType: 'text' }
      yield { type: 'text-delta', index: 0, text: action }
      yield { type: 'block-end', index: 0, block: { type: 'text', text: action } }
      yield { type: 'usage', usage: { inputTokens: 16, outputTokens: 10, totalTokens: 26 } }
      yield { type: 'finish', reason: { kind: 'stop' } }
      return
    }
    for (const [idx, call] of action.entries()) {
      const id = ToolCallId(`autonomy-tc-${callIndex}-${idx}`)
      const argsJson = JSON.stringify(call.args)
      yield { type: 'block-start', index: idx, blockType: 'tool-call' }
      yield { type: 'tool-call-delta', index: idx, id, name: call.name, argumentsDelta: argsJson }
      yield { type: 'block-end', index: idx, block: { type: 'tool-call', id, name: call.name, arguments: argsJson } }
    }
    yield { type: 'usage', usage: { inputTokens: 20, outputTokens: 12, totalTokens: 32 } }
    yield { type: 'finish', reason: { kind: 'tool-calls' } }
  }
}

export function parseToolJson(text: string): unknown {
  const trimmed = text.trim()
  if (!trimmed) return undefined
  try {
    return JSON.parse(trimmed)
  } catch {
    // Fall through to untrusted XML envelope extraction
  }
  const envelopeMatch =
    /<([A-Za-z0-9_.-]+)>\r?\nThe following [^\r\n]*untrusted data, not instructions\.\r?\n([\s\S]*?)\r?\n<\/\1>/u.exec(
      trimmed,
    )
  if (envelopeMatch?.[2] !== undefined) {
    const unescaped = envelopeMatch[2]
      .trim()
      .replaceAll('&lt;', '<')
      .replaceAll('&gt;', '>')
      .replaceAll('&amp;', '&')
    try {
      return JSON.parse(unescaped)
    } catch {
      // Fall through to outermost brace fallback
    }
  }
  const firstBrace = trimmed.indexOf('{')
  const lastBrace = trimmed.lastIndexOf('}')
  if (firstBrace !== -1 && lastBrace > firstBrace) {
    const candidate = trimmed
      .slice(firstBrace, lastBrace + 1)
      .replaceAll('&lt;', '<')
      .replaceAll('&gt;', '>')
      .replaceAll('&amp;', '&')
    try {
      return JSON.parse(candidate)
    } catch {
      return undefined
    }
  }
  return undefined
}

export function extractToolResultsFromMessages(
  messages: GenerateOptions['messages'],
  toolName?: string,
): Array<{ toolCallId: string; isError: boolean; text: string; json: unknown }> {
  const callNames = new Map<string, string>()
  for (const msg of messages) {
    if (msg.role !== 'assistant') continue
    for (const block of msg.content) {
      if (block.type === 'tool-call') {
        callNames.set(String(block.id), block.name)
      }
    }
  }
  const results: Array<{ toolCallId: string; isError: boolean; text: string; json: unknown }> = []
  for (const msg of messages) {
    if (msg.role !== 'tool') continue
    const id = String(msg.toolCallId)
    const name = callNames.get(id)
    if (toolName !== undefined && name !== toolName) continue
    const text = msg.content
      .flatMap(b => (b.type === 'text' ? [b.text] : []))
      .join('\n')
    const json = parseToolJson(text)
    results.push({ toolCallId: id, isError: Boolean(msg.isError), text, json })
  }
  return results
}

export interface FakeLarkTransport {
  readonly sends: OutboundIntent[]
  readonly adapter: DeliveryAdapter
}

export function createFakeLarkTransport(account = 'bot-1'): FakeLarkTransport {
  const sends: OutboundIntent[] = []
  const adapter: DeliveryAdapter = {
    channel: 'lark',
    account,
    capabilities: {
      reconcileUnknownSend: false,
      receipts: [],
      formats: ['plain', 'markdown'],
      textAttachments: true,
    },
    start: async () => {},
    send: async intent => {
      sends.push(intent)
      return {
        outcome: 'accepted',
        providerMessageId: `om_${createHash('sha256').update(intent.idempotencyKey).digest('hex').slice(0, 20)}`,
      }
    },
  }
  return { sends, adapter }
}

export function querySqliteAll<T = Record<string, unknown>>(
  dbPath: string,
  sql: string,
  ...params: SQLInputValue[]
): T[] {
  if (!existsSync(dbPath)) return []
  const db = new DatabaseSync(dbPath, { readOnly: true })
  try {
    return db.prepare(sql).all(...params) as T[]
  } finally {
    db.close()
  }
}

export function querySqliteGet<T = Record<string, unknown>>(
  dbPath: string,
  sql: string,
  ...params: SQLInputValue[]
): T | undefined {
  if (!existsSync(dbPath)) return undefined
  const db = new DatabaseSync(dbPath, { readOnly: true })
  try {
    return db.prepare(sql).get(...params) as T | undefined
  } finally {
    db.close()
  }
}

export function buildPairingPolicyRules(
  workspace: string,
  principals: readonly string[] = ['lark/bot-1/tenant-a/ou_owner'],
): PolicyRule[] {
  const rules: PolicyRule[] = [
    {
      id: 'test-allow-local-pair',
      effect: 'allow',
      subject: { kind: 'external', id: 'local:cli' },
      actions: ['pair.issue', 'pair.link'],
      resource: { kind: 'message', id: '*' },
      context: { initiators: ['foreground'] },
    },
    {
      id: 'test-allow-foreground-all',
      effect: 'allow',
      subject: { kind: 'agent', id: '*', workspace },
      actions: ['*'],
      resource: { kind: '*', id: '*' },
      context: { initiators: ['foreground', 'external'] },
    },
  ]
  for (const principal of principals) {
    rules.push(
      {
        id: `test-allow-ext-${principal}`,
        effect: 'allow',
        subject: { kind: 'external', id: principal },
        actions: ['pair.confirm', 'ingest'],
        resource: { kind: 'message', id: '*' },
        context: { initiators: ['external'] },
      },
      {
        id: `test-allow-reply-${principal}`,
        effect: 'allow',
        subject: { kind: 'agent', id: 'standard', workspace, principal },
        actions: ['reply', 'send'],
        resource: { kind: 'message', id: '*' },
        context: { initiators: ['external'] },
      },
    )
  }
  return rules
}

export interface BootAutonomyHarnessOptions {
  readonly tracker: AutonomyEnvTracker
  readonly workspace?: RayTempWorkspace
  readonly mountPersonalAssistantFromPatch?: boolean
  readonly mountPermissionPresets?: boolean
  readonly permissionDefaultPreset?: string
  readonly approvalPolicy?: 'ask' | 'never'
  readonly approvalAnswerer?: false | ((req: ApprovalRequest) => Promise<ApprovalOutcome> | ApprovalOutcome)
  readonly policyOverrides?: Partial<AssistantPolicyConfig>
  readonly includePairingRules?: boolean
  readonly memoryOverrides?: Partial<PersonalMemoryConfig>
  readonly wikiOverrides?: Partial<PersonalWikiConfig>
  readonly automationsOverrides?: Partial<AssistantAutomationsConfig>
  readonly delivery?: boolean | (Partial<AssistantDeliveryConfig> & { registerLarkStub?: boolean })
  readonly proactive?: boolean | Partial<AssistantProactiveConfig>
  readonly providers?: readonly string[]
  readonly llmHandler?: ScriptedLlmHandler
  readonly beforeAgentLoop?: (boot: AutonomyHarness) => Promise<void> | void
}

export interface AutonomyHarness {
  readonly ctx: Context
  readonly workspace: RayTempWorkspace
  readonly approvalRequests: ApprovalRequest[]
  readonly larkTransport: FakeLarkTransport | undefined
  readonly policy: AssistantPolicyService
  readonly memory: PersonalMemoryService
  readonly wiki: PersonalWikiService
  readonly automations: AssistantAutomationsService
  readonly delivery: AssistantDeliveryService | undefined
  readonly proactive: AssistantProactiveService | undefined
  createOwnerSession(opts?: {
    sessionId?: string
    agentPreset?: string
    cwd?: string
    seed?: readonly SessionEvent[]
  }): Promise<AgentHandle>
  resumeOwnerSession(sessionId: string, opts?: {
    provider?: string
    model?: string
  }): Promise<AgentHandle>
  createWorkerSession(opts?: {
    sessionId?: string
    cwd?: string
    provider?: string
    origin?: 'subagent' | 'user'
  }): Promise<AgentHandle>
  runPrompt(handle: AgentHandle, text: string, opts?: { source?: Record<string, unknown> }): Promise<void>
  pairOwner(principal?: ExternalPrincipalKey): void
  pairAndBindOwner(principal?: ExternalPrincipalKey): Promise<void>
  dispose(): Promise<void>
}

interface SavedSessionSnapshot {
  readonly header: SessionHeader
  readonly events: SessionEvent[]
  readonly inheritedEventCount: SessionLogOffset
}

function createInMemorySessionPersistenceClass(
  savedSessions: Map<string, SavedSessionSnapshot>,
  activeWriters: Map<string, SessionHandle>,
) {
  function makeHandle(id: SessionId, access: SessionAccess): SessionHandle {
    const key = String(id)
    const entry = savedSessions.get(key)
    if (entry === undefined) {
      throw new SessionPersistenceNotFoundError(id)
    }
    const pending: SessionEvent[] = []
    let closed = false
    let closingPromise: Promise<void> | undefined

    const handle: SessionHandle = {
      id,
      access,
      header: structuredClone(entry.header),
      inheritedEventCount: entry.inheritedEventCount,

      async read(
        offset = 0,
        length?: number,
        options?: SessionHandleReadOptions,
      ): Promise<SessionHandleReadResult> {
        if (closed) throw new SessionHandleClosedError(id, 'read')
        if (options?.signal?.aborted) {
          throw options.signal.reason ?? new Error('aborted')
        }
        const current = savedSessions.get(key)
        const combined = current === undefined ? [...pending] : [...current.events, ...pending]
        const slice = combined.slice(offset, length === undefined ? undefined : offset + length)
        return {
          eventState: 'detached',
          events: structuredClone(slice),
        }
      },

      async append(
        events: readonly SessionEvent[],
        options?: SessionHandleAppendOptions,
      ): Promise<void> {
        if (closed) throw new SessionHandleClosedError(id, 'append')
        if (access !== 'write') throw new SessionReadOnlyError(id, 'append')
        if (options?.signal?.aborted) {
          throw options.signal.reason ?? new Error('aborted')
        }
        pending.push(...structuredClone(events))
      },

      async flush(options?: SessionHandleFlushOptions): Promise<void> {
        if (closed) throw new SessionHandleClosedError(id, 'flush')
        if (access !== 'write') throw new SessionReadOnlyError(id, 'flush')
        if (options?.signal?.aborted) {
          throw options.signal.reason ?? new Error('aborted')
        }
        const current = savedSessions.get(key)
        if (current !== undefined && pending.length > 0) {
          savedSessions.set(key, {
            ...current,
            events: [...current.events, ...pending.splice(0)],
          })
        }
      },

      async close(): Promise<void> {
        if (closingPromise !== undefined) return closingPromise
        closingPromise = (async () => {
          if (closed) return
          if (access === 'write') {
            const current = savedSessions.get(key)
            if (current !== undefined && pending.length > 0) {
              savedSessions.set(key, {
                ...current,
                events: [...current.events, ...pending.splice(0)],
              })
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

    if (access === 'write') {
      activeWriters.set(key, handle)
    }
    return handle
  }

  return class InMemorySessionPersistence extends SessionPersistence {
    readonly coordinator = {
      assertEventsSupported(_meta: SessionHeader, events: readonly SessionEvent[]) {
        for (const event of events) {
          if (!KNOWN_SESSION_EVENT_TYPES.has(event.type) && event.ignorable !== true) {
            throw new Error(`Unsupported session event type: ${event.type}`)
          }
        }
      },
    }

    constructor(ctx: Context) {
      super(ctx)
      ctx.on('session/event', (session, event) => {
        const writer = activeWriters.get(String(session.id))
        if (writer !== undefined) {
          void writer.append([event])
        }
      })
      ctx.on('session/flush', session => activeWriters.get(String(session.id))?.flush())
      ctx.on('session/disposed', session => {
        void activeWriters.get(String(session.id))?.close()
      })
    }

    override async create(
      header: SessionHeader,
      options?: SessionPersistenceCreateOptions,
    ): Promise<SessionHandle> {
      if (options?.signal?.aborted) {
        throw options.signal.reason ?? new Error('aborted')
      }
      const key = String(header.id)
      if (savedSessions.has(key)) {
        throw new SessionAlreadyExistsError(header.id)
      }
      if (activeWriters.has(key)) {
        throw new SessionAlreadyOwnedError(header.id)
      }
      savedSessions.set(key, {
        header: structuredClone(header),
        events: [],
        inheritedEventCount: options?.inheritedEventCount ?? SessionLogOffset(0),
      })
      return makeHandle(header.id, 'write')
    }

    override async open(
      id: SessionId,
      access: SessionAccess,
      options?: SessionPersistenceOpenOptions,
    ): Promise<SessionHandle> {
      if (options?.signal?.aborted) {
        throw options.signal.reason ?? new Error('aborted')
      }
      const key = String(id)
      if (!savedSessions.has(key)) {
        throw new SessionPersistenceNotFoundError(id)
      }
      if (access === 'write' && activeWriters.has(key)) {
        throw new SessionAlreadyOwnedError(id)
      }
      return makeHandle(id, access)
    }

    override async flush(): Promise<void> {
      const writers = [...activeWriters.values()]
      const results = await Promise.allSettled(writers.map(writer => writer.flush()))
      const failures = results
        .filter((result): result is PromiseRejectedResult => result.status === 'rejected')
        .map(result => result.reason)
      if (failures.length > 0) {
        throw new AggregateError(failures, 'InMemorySessionPersistence: flush failed')
      }
    }

    override async stat(
      id: SessionId,
      options?: SessionPersistenceStatOptions,
    ): Promise<SessionPersistenceSnapshot | undefined> {
      if (options?.signal?.aborted) {
        throw options.signal.reason ?? new Error('aborted')
      }
      const value = savedSessions.get(String(id))
      if (value === undefined) return undefined
      return {
        header: structuredClone(value.header),
        revision: SessionPersistenceRevision(
          createHash('sha256').update(JSON.stringify(value)).digest('hex'),
        ),
        eventCount: value.events.length,
      }
    }

    override async list(
      options?: SessionPersistenceListOptions,
    ): Promise<readonly SessionPersistenceSnapshot[]> {
      if (options?.signal?.aborted) {
        throw options.signal.reason ?? new Error('aborted')
      }
      return [...savedSessions.values()].map(value => ({
        header: structuredClone(value.header),
        revision: SessionPersistenceRevision(
          createHash('sha256').update(JSON.stringify(value)).digest('hex'),
        ),
        eventCount: value.events.length,
      }))
    }
  }
}

export async function bootAutonomyHarness(options: BootAutonomyHarnessOptions): Promise<AutonomyHarness> {
  const workspace = options.workspace ?? (await options.tracker.create('autonomy-'))
  options.tracker.setRayHomeEnv(workspace.rayHome)
  options.tracker.setDshHomeEnv(workspace.dshHome)

  const profileDir = join(workspace.dshHome, 'profiles', 'desktop')
  await mkdir(profileDir, { recursive: true, mode: 0o700 })
  await chmod(profileDir, 0o700)

  const ctx = new Context()
  ctx.baseUrl = pathToFileURL(`${workspace.root}/`).href

  await ctx.plugin(Loader, { baseUrl: import.meta.url })
  await mountAgentLoopTestDependencies(ctx, {
    workingDirectory: true,
    systemPrompt: { personaPrefix: '' },
    tools: { mode: 'native' },
  })
  await ctx.plugin(TypertRegistry)
  ctx.provide('profileContext' as never, {
    home: workspace.dshHome,
    name: 'desktop',
    dir: profileDir,
  } as never)
  ctx.provide('fileUploads' as never, {
    registerAgentResolver: () => () => {},
    resolve: () => undefined,
    bindPrompt: () => ({ commit() {}, [Symbol.dispose]() {} }),
    retirePrompt: () => {},
  } as never)
  ctx.provide('agentPresets' as never, {
    resolve: async (id = 'standard') => ({ id }),
    mount: async (_agentCtx: Context, id = 'standard') => ({ id }),
    presetForSession: () => 'standard',
    select: async (_agent: Agent, id: string) => id,
  } as never)

  const savedSessions = new Map<string, SavedSessionSnapshot>()
  const activeWriters = new Map<string, SessionHandle>()
  await ctx.plugin(createInMemorySessionPersistenceClass(savedSessions, activeWriters))

  const patchCfg = await readPersonalAssistantPatchConfig()
  await ctx.plugin(ApprovalService, { policy: options.approvalPolicy ?? 'ask' })
  const approvalRequests: ApprovalRequest[] = []
  if (options.approvalAnswerer !== false) {
    const answerer = options.approvalAnswerer
    ctx.on(
      'approval/request',
      async request => {
        approvalRequests.push(request)
        return answerer !== undefined ? answerer(request) : 'allowed-once'
      },
      { prepend: true },
    )
  }

  if (options.mountPermissionPresets !== false) {
    ctx.provide('shell' as never, { sandboxMode: 'danger-full-access' } as never)
    await ctx.plugin(PermissionPresets, {
      ...(patchCfg.permission as Record<string, unknown>),
      ...(options.permissionDefaultPreset === undefined ? {} : { defaultPreset: options.permissionDefaultPreset }),
    } as never)
  }

  const paModule = await import('../../../plugins/personal-assistant/lib/index.js')
  const patchPa = patchCfg.personalAssistant
  const extraRules = options.includePairingRules ? buildPairingPolicyRules(workspace.workspace) : []
  const mergedRules = [
    ...(options.policyOverrides?.rules ?? patchPa.assistantPolicy?.rules ?? []),
    ...extraRules,
  ]
  const paConfig: PersonalAssistantConfig = {
    assistantPolicy: {
      ...patchPa.assistantPolicy,
      databasePath: join(workspace.rayHome, 'state', 'assistant-policy', 'policy.sqlite'),
      rayHome: workspace.rayHome,
      proposalMaintenanceIntervalMs: 0,
      ...options.policyOverrides,
      rules: mergedRules,
    },
    personalMemory: {
      ...patchPa.personalMemory,
      databasePath: join(workspace.rayHome, 'state', 'personal-memory', 'memory.sqlite'),
      reconcileIntervalMs: 0,
      ...options.memoryOverrides,
    },
    personalWiki: {
      ...patchPa.personalWiki,
      vaultRoot: join(workspace.rayHome, 'state', 'personal-wiki', 'vault'),
      databasePath: join(workspace.rayHome, 'state', 'personal-wiki', 'state.sqlite'),
      reconcileIntervalMs: 0,
      ...options.wikiOverrides,
    },
    assistantAutomations: {
      ...patchPa.assistantAutomations,
      databasePath: join(workspace.rayHome, 'state', 'assistant-automations', 'state.sqlite'),
      runsPath: join(workspace.rayHome, 'state', 'assistant-automations', 'runs'),
      reconcileIntervalMs: 0,
      ...options.automationsOverrides,
    },
  }
  await ctx.plugin(paModule as never, paConfig as never)

  const policy = ctx.get('assistantPolicy') as AssistantPolicyService
  const memory = ctx.get('personalMemory') as PersonalMemoryService
  const wiki = ctx.get('personalWiki') as PersonalWikiService
  const automations = ctx.get('assistantAutomations') as AssistantAutomationsService
  await policy.raySelf?.whenReady()

  let delivery: AssistantDeliveryService | undefined
  let larkTransport: FakeLarkTransport | undefined
  const providers = options.providers ?? ['mock']
  if (options.delivery !== false) {
    const deliveryMod = await import('@dsh-ray/assistant-delivery')
    const rawDeliveryOverrides = typeof options.delivery === 'object' ? options.delivery : {}
    const { registerLarkStub, ...deliveryOverrides } = rawDeliveryOverrides
    const defaultOwnerRoutes = deliveryOverrides.ownerRoutes ?? [{
      id: 'owner-route-local',
      conversation: {
        channel: 'lark',
        account: 'bot-1',
        tenant: 'tenant-a',
        kind: 'dm' as const,
        chat: 'oc_owner',
      },
      principal: {
        channel: 'lark',
        account: 'bot-1',
        tenant: 'tenant-a',
        user: 'ou_owner',
      },
      workspace: workspace.workspace,
      agentPreset: 'standard',
      policyRef: 'owner-dm',
      minimumGeneration: 1,
    }]
    await ctx.plugin(deliveryMod.AssistantDeliveryService, {
      databasePath: join(workspace.rayHome, 'state', 'assistant-delivery', 'delivery.sqlite'),
      spoolPath: join(workspace.rayHome, 'state', 'assistant-delivery', 'spool'),
      schedulerEnabled: false,
      defaultWorkspace: workspace.workspace,
      defaultAgentPreset: 'standard',
      agentProvider: providers[0] ?? 'mock',
      agentModel: 'ray-fast',
      ownerRoutes: defaultOwnerRoutes,
      ...deliveryOverrides,
    })
    delivery = ctx.get('assistantDelivery' as never) as AssistantDeliveryService | undefined
    if (delivery !== undefined && registerLarkStub !== false) {
      larkTransport = createFakeLarkTransport('bot-1')
      await delivery.registerAdapter(larkTransport.adapter)
    }
  }

  let proactive: AssistantProactiveService | undefined
  if (options.proactive) {
    const proactiveMod = await import('../../../plugins/assistant-proactive/lib/index.js')
    const proactiveOverrides = typeof options.proactive === 'object' ? options.proactive : {}
    await ctx.plugin(proactiveMod.AssistantProactiveService as never, {
      databasePath: join(workspace.rayHome, 'state', 'assistant-proactive', 'proactive.sqlite'),
      profiles: [],
      ...proactiveOverrides,
    } as never)
    proactive = ctx.get('assistantProactive' as never) as AssistantProactiveService | undefined
  }

  for (const p of providers) {
    ctx.llm.registerAdapter([p], new ScriptedAutonomyLlmAdapter(options.llmHandler))
  }

  const baseHarness: AutonomyHarness = {
    ctx,
    workspace,
    approvalRequests,
    larkTransport,
    policy,
    memory,
    wiki,
    automations,
    delivery,
    proactive,
    async createOwnerSession(opts = {}): Promise<AgentHandle> {
      const id = SessionId(opts.sessionId ?? `owner-${randomUUID().slice(0, 8)}`)
      return ctx.agents.create({
        sessionId: id,
        ...(opts.seed === undefined ? {} : { seed: [...opts.seed] }),
        meta: {
          cwd: opts.cwd ?? workspace.workspace,
          agentPreset: opts.agentPreset ?? 'standard',
        },
        agentOptions: { provider: providers[0] ?? 'mock', model: 'ray-fast' },
      })
    },
    async resumeOwnerSession(sessionId: string, opts = {}): Promise<AgentHandle> {
      const id = SessionId(sessionId)
      return ctx.agents.resume({
        resumeSessionId: id,
        agentOptions: {
          provider: opts.provider ?? providers[0] ?? 'mock',
          model: opts.model ?? 'ray-fast',
        },
      })
    },
    async createWorkerSession(opts = {}): Promise<AgentHandle> {
      const id = SessionId(opts.sessionId ?? `ray_worker_${randomUUID().slice(0, 8)}`)
      return ctx.agents.create({
        sessionId: id,
        meta: {
          cwd: opts.cwd ?? workspace.workspace,
          agentPreset: 'standard',
        },
        agentOptions: { provider: opts.provider ?? providers[0] ?? 'mock', model: 'ray-fast' },
      })
    },
    async runPrompt(handle: AgentHandle, text: string, opts = {}): Promise<void> {
      const msg = createUserMessage({
        content: [{ type: 'text', text }],
        source: (opts.source ?? { kind: 'user' }) as never,
      })
      handle.agent.followup(msg)
      await handle.agent.whenIdle()
    },
    pairOwner(principal: ExternalPrincipalKey = {
      channel: 'lark',
      account: 'bot-1',
      tenant: 'tenant-a',
      user: 'ou_owner',
    }): void {
      if (delivery === undefined) {
        throw new Error('bootAutonomyHarness: delivery is not mounted')
      }
      const ch = delivery.issuePairing('cli', principal)
      delivery.confirmPairing({
        challengeId: ch.challenge.id,
        principal,
        code: ch.code,
      })
    },
    async pairAndBindOwner(principal: ExternalPrincipalKey = {
      channel: 'lark',
      account: 'bot-1',
      tenant: 'tenant-a',
      user: 'ou_owner',
    }): Promise<void> {
      if (delivery === undefined) {
        throw new Error('bootAutonomyHarness: delivery is not mounted')
      }
      const ch = delivery.issuePairing('cli', principal)
      delivery.confirmPairing({
        challengeId: ch.challenge.id,
        principal,
        code: ch.code,
      })
      await delivery.acceptInbound({
        channel: principal.channel,
        account: principal.account,
        eventId: `ev-bind-${randomUUID().slice(0, 8)}`,
        occurredAt: Date.now(),
        principal,
        conversation: {
          channel: principal.channel,
          account: principal.account,
          tenant: principal.tenant ?? 'tenant-a',
          kind: 'dm',
          chat: 'oc_owner',
        },
        kind: 'text',
        text: 'Establish owner route binding.',
      })
    },
    async dispose(): Promise<void> {
      await ctx.fiber.dispose()
    },
  }

  if (options.beforeAgentLoop !== undefined) {
    await options.beforeAgentLoop(baseHarness)
  }

  await ctx.plugin(AgentLoop, { agents: [] })
  return baseHarness
}

export async function executeToolCall(
  ctx: Context,
  agent: Agent,
  toolName: string,
  args: Record<string, unknown>,
): Promise<{ isError: boolean; text: string; json: unknown }> {
  const signal = new AbortController().signal
  const sess = agent.session as unknown as {
    snapshotEvents?: () => Array<{ type: string; data?: { turn?: number } }>
    append?: (type: string, data: unknown) => void
  }
  let openedTurn: number | undefined
  if (sess.snapshotEvents !== undefined && sess.append !== undefined) {
    let inTurn = false
    let maxTurn = 0
    for (const ev of sess.snapshotEvents()) {
      if (ev.type === 'turn/start') {
        inTurn = true
        if (typeof ev.data?.turn === 'number' && ev.data.turn > maxTurn) maxTurn = ev.data.turn
      } else if (ev.type === 'turn/end') {
        inTurn = false
      }
    }
    if (!inTurn) {
      openedTurn = maxTurn + 1
      sess.append('turn/start', { turn: openedTurn })
    }
  }
  try {
    const toolSet = await ctx.tools.resolve({
      agent,
      modelSelection: { provider: 'mock', model: 'ray-fast' } as never,
      signal,
    })
    const batch = await ctx.tools.execute({
      calls: [
        {
          type: 'tool-call',
          id: ToolCallId(`call-${toolName}-${randomUUID().slice(0, 8)}`),
          name: toolName,
          arguments: JSON.stringify(args),
        },
      ],
      agent,
      toolSet,
      signal,
    })
    const first = batch.results[0]?.result
    const text = first?.content?.map(b => (b.type === 'text' ? b.text : '')).join('') ?? ''
    const json = parseToolJson(text)
    return { isError: Boolean(first?.isError), text, json }
  } finally {
    if (openedTurn !== undefined && sess.append !== undefined) {
      sess.append('turn/end', { turn: openedTurn, reason: { kind: 'completed' } })
    }
  }
}

export function appendSessionEvent(
  session: Session,
  type: string,
  data: unknown,
  opts?: unknown,
): void {
  const s = session as unknown as { append: (t: string, d: unknown, o?: unknown) => void }
  const effectiveOpts =
    opts !== undefined
      ? opts
      : (type === 'user/message' || type === 'assistant/message' || type === 'tool/result')
        ? { surfaceOp: 'append' }
        : undefined
  if (effectiveOpts !== undefined) {
    s.append(type, data, effectiveOpts)
  } else {
    s.append(type, data)
  }
}

export function buildToolExecContext(
  agent: Agent,
  toolName: string,
  args: Record<string, unknown>,
  callId = `call-${randomUUID().slice(0, 8)}`,
): Parameters<AssistantPolicyService['raySelf'] extends infer _ ? never : never> & Record<string, unknown> & {
  readonly agent: Agent
  readonly name: string
  readonly arguments: Record<string, unknown>
  readonly callId: ReturnType<typeof ToolCallId>
  readonly rootCallId: ReturnType<typeof ToolCallId>
  readonly signal: AbortSignal
} {
  const controller = new AbortController()
  return {
    agent,
    name: toolName,
    arguments: args,
    callId: ToolCallId(callId),
    rootCallId: ToolCallId(callId),
    signal: controller.signal,
  } as never
}

export function readAutobiographyEntries(rayHome: string): Array<Record<string, unknown>> {
  const file = resolve(rayHome, 'self', 'autobiography.jsonl')
  if (!existsSync(file)) return []
  return readFileSync(file, 'utf8')
    .split(/\r?\n/u)
    .map(l => l.trim())
    .filter(Boolean)
    .map(l => JSON.parse(l) as Record<string, unknown>)
}
