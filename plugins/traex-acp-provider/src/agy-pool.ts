import { isAbsolute } from 'node:path'
import { Readable, Transform, Writable } from 'node:stream'
import {
  ClientSideConnection,
  PROTOCOL_VERSION,
  RequestError,
  ndJsonStream,
  type Agent,
  type AnyMessage,
  type Client,
  type PromptResponse,
  type RequestPermissionRequest,
  type RequestPermissionResponse,
  type SessionConfigOption,
  type SessionNotification,
  type Stream,
} from '@agentclientprotocol/sdk'
import {
  zCloseSessionResponse,
  zLoadSessionResponse,
  zNewSessionResponse,
  zRequestPermissionRequest,
  zRequestPermissionResponse,
  zSessionNotification,
  zSetSessionConfigOptionResponse,
} from '@agentclientprotocol/sdk/dist/schema/zod.gen.js'
import type { ContentBlock, GenerateOptions, RequestMessage, StreamChunk, ToolSchema } from '@deepseek-ai/dsh-llm'
import type { IsolationSandboxMode, TurnIsolationScope } from '@dsh-ray/assistant-isolation'
import {
  AGY_ACP_AGENT_NAMES,
  BoundedBytes,
  TraexAcpError,
  buildAgyArgs,
  buildCatalogObservation,
  buildTraexEnv,
  cancelledPermissionResponse,
  catalogReasoning,
  defaultSpawn,
  exactKeys,
  failureMessage,
  isAgyAuthMethod,
  isSafeAgyArgs,
  jsonObject,
  normalizeFailure,
  own,
  parseJsonObject,
  processFailure,
  rpcIdKey,
  selectEntries,
  selectValues,
  snapshotUsage,
  tryValidateReasoningCatalog,
  validInitializeResponse,
  validJsonRpcError,
  validPromptResponse,
  validRawConfigOptions,
  validateModeCatalog,
  validateModelCatalog,
  validateReasoningCatalog,
  type AcpUsageSnapshot,
  type CatalogModelReasoning,
  type CatalogObservation,
  type PromptSubmissionState,
  type ProviderFailureContext,
  type SpawnProcess,
  type SpawnedProcess,
  type TeardownState,
  type TraexAcpPromptImage,
  type TraexLifecycleMetrics,
  type TraexLifecyclePhase,
  type TraexSuccessfulStopReason,
} from './acp-client.js'
import { AGY_DSH_RELAY_AGENT_NAME, createAgyRelayAgentDir, type AgyRelayAgentDir } from './agy-agent-dir.js'
import {
  AGY_DSH_MCP_SERVER_NAME,
  AgyLoopbackMcpServer,
  type HeldMcpToolCall,
  type McpContentBlock,
  type McpSessionSlot,
} from './agy-mcp-server.js'
import {
  buildAgyNativePrompt,
  buildAgySystemPromptAppend,
  digestAssistantBlocks,
  digestMessage,
  digestSystemPromptAppend,
  digestTools,
  messagesPrefixMatches,
} from './agy-native-prompt.js'
import type { AgySessionMode, TraexAcpProviderConfig } from './config.js'
import { wrapTraexWithOsIsolation } from './isolation.js'
import type { ImageAttachmentRef } from './prompt.js'
import { version } from './version.js'

const PERSISTENT_CLIENT_REQUEST_METHODS = new Set([
  'initialize',
  'session/new',
  'session/load',
  'session/set_config_option',
  'session/prompt',
  'session/close',
])

const TOOL_CALL_BATCH_WINDOW_MS = 15
const SYSTEM_PROMPT_APPEND_MAX_BYTES = 160 * 1024

type JsonObject = Record<string, unknown>

interface AgyWorkerCapabilities {
  readonly supportsImages: boolean | undefined
  readonly supportsHttpMcp: boolean
  readonly supportsSystemPromptAppend: boolean
  readonly supportsLoadSession: boolean
  readonly supportsCloseSession: boolean
}

interface PendingAgentRequest {
  readonly method: string
  readonly authorizedOptionId: string | undefined
}

type PermissionAuthorizer = (
  sessionId: string,
  toolCall: JsonObject | undefined,
  options: readonly unknown[],
) => string | undefined

interface RawToolCallDetails {
  readonly name: string | undefined
  readonly serverName: string | undefined
  readonly toolName: string | undefined
}

class AgyPersistentJsonRpcGuard {
  private readonly pendingClientRequests = new Map<string, { readonly method: string; readonly sessionId?: string }>()
  private readonly pendingAgentRequests = new Map<string, PendingAgentRequest>()
  private readonly authorizedPermissionsByCallKey = new Map<string, Array<string | undefined>>()
  private readonly knownSessionIds = new Set<string>()
  private inFlightSessionCreates = 0

  constructor(
    private readonly authorizePermission: PermissionAuthorizer,
    private readonly onRawToolCall?: (sessionId: string, details: RawToolCallDetails) => void,
    private readonly onSessionRegistered?: (sessionId: string) => void,
  ) {}

  consumeAuthorizedPermission(sessionId: string, toolCallId: string | undefined): string | undefined {
    const key = `${sessionId}:${toolCallId ?? ''}`
    const queue = this.authorizedPermissionsByCallKey.get(key)
    if (queue === undefined || queue.length === 0) return undefined
    const next = queue.shift()
    if (queue.length === 0) this.authorizedPermissionsByCallKey.delete(key)
    return next
  }

  registerKnownSession(sessionId: string): void {
    this.knownSessionIds.add(sessionId)
  }

  unregisterKnownSession(sessionId: string): void {
    this.knownSessionIds.delete(sessionId)
  }

  acceptIncoming(envelope: JsonObject): void {
    if (envelope.jsonrpc !== '2.0') throw new TraexAcpError('protocol', failureMessage('protocol', 'agy'))
    const hasMethod = own(envelope, 'method')
    const hasId = own(envelope, 'id')
    const hasResult = own(envelope, 'result')
    const hasError = own(envelope, 'error')

    if (hasMethod) {
      if (typeof envelope.method !== 'string' || envelope.method.length === 0 || hasResult || hasError) {
        throw new TraexAcpError('protocol', failureMessage('protocol', 'agy'))
      }
      if (hasId) this.acceptAgentRequest(envelope)
      else this.acceptAgentNotification(envelope)
      return
    }

    if (!hasId || hasResult === hasError || own(envelope, 'params')) {
      throw new TraexAcpError('protocol', failureMessage('protocol', 'agy'))
    }
    exactKeys(envelope, hasResult ? ['jsonrpc', 'id', 'result'] : ['jsonrpc', 'id', 'error'])
    const key = rpcIdKey(envelope.id)
    const pending = this.pendingClientRequests.get(key)
    if (pending === undefined) throw new TraexAcpError('protocol', failureMessage('protocol', 'agy'))
    this.pendingClientRequests.delete(key)

    if (pending.method === 'session/new') {
      this.inFlightSessionCreates = Math.max(0, this.inFlightSessionCreates - 1)
    }

    if (hasResult) {
      if (!validPersistentClientResponse(pending.method, envelope.result)) {
        throw new TraexAcpError('protocol', failureMessage('protocol', 'agy'))
      }
      if (pending.method === 'session/new') {
        const created = jsonObject(envelope.result)?.sessionId
        if (typeof created !== 'string' || created.length === 0) {
          throw new TraexAcpError('protocol', failureMessage('protocol', 'agy'))
        }
        this.knownSessionIds.add(created)
        this.onSessionRegistered?.(created)
      } else if (pending.method === 'session/load' && pending.sessionId !== undefined) {
        this.knownSessionIds.add(pending.sessionId)
        this.onSessionRegistered?.(pending.sessionId)
      } else if (pending.method === 'session/close' && pending.sessionId !== undefined) {
        this.knownSessionIds.delete(pending.sessionId)
      }
    } else if (!validJsonRpcError(envelope.error)) {
      throw new TraexAcpError('protocol', failureMessage('protocol', 'agy'))
    }
  }

  observeOutgoing(message: AnyMessage): void {
    const envelope = jsonObject(message)
    if (envelope === undefined || envelope.jsonrpc !== '2.0') {
      throw new TraexAcpError('protocol', failureMessage('protocol', 'agy'))
    }
    const hasMethod = own(envelope, 'method')
    const hasId = own(envelope, 'id')
    const hasResult = own(envelope, 'result')
    const hasError = own(envelope, 'error')

    if (hasMethod) {
      if (typeof envelope.method !== 'string' || hasResult || hasError) {
        throw new TraexAcpError('protocol', failureMessage('protocol', 'agy'))
      }
      if (hasId) {
        exactKeys(envelope, own(envelope, 'params')
          ? ['jsonrpc', 'id', 'method', 'params']
          : ['jsonrpc', 'id', 'method'])
        if (!PERSISTENT_CLIENT_REQUEST_METHODS.has(envelope.method)) {
          throw new TraexAcpError('protocol', failureMessage('protocol', 'agy'))
        }
        const paramsObj = jsonObject(envelope.params)
        const targetSessionId = typeof paramsObj?.sessionId === 'string' ? paramsObj.sessionId : undefined
        if (envelope.method === 'session/new') {
          this.inFlightSessionCreates += 1
        } else if (envelope.method === 'session/load' && targetSessionId !== undefined) {
          // Session replay notifications may arrive while session/load is in flight.
          this.knownSessionIds.add(targetSessionId)
        }
        const key = rpcIdKey(envelope.id)
        if (this.pendingClientRequests.has(key)) {
          throw new TraexAcpError('protocol', failureMessage('protocol', 'agy'))
        }
        this.pendingClientRequests.set(key, {
          method: envelope.method,
          ...(targetSessionId !== undefined ? { sessionId: targetSessionId } : {}),
        })
      } else {
        exactKeys(envelope, own(envelope, 'params')
          ? ['jsonrpc', 'method', 'params']
          : ['jsonrpc', 'method'])
        if (envelope.method !== 'session/cancel') {
          throw new TraexAcpError('protocol', failureMessage('protocol', 'agy'))
        }
      }
      return
    }

    if (!hasId || hasResult === hasError || own(envelope, 'params')) {
      throw new TraexAcpError('protocol', failureMessage('protocol', 'agy'))
    }
    exactKeys(envelope, hasResult ? ['jsonrpc', 'id', 'result'] : ['jsonrpc', 'id', 'error'])
    const key = rpcIdKey(envelope.id)
    const pending = this.pendingAgentRequests.get(key)
    if (pending === undefined || pending.method !== 'session/request_permission' || hasError
      || !zRequestPermissionResponse.safeParse(envelope.result).success) {
      throw new TraexAcpError('protocol', failureMessage('protocol', 'agy'))
    }
    this.pendingAgentRequests.delete(key)

    if (cancelledPermissionResponse(envelope.result)) return

    if (pending.authorizedOptionId !== undefined) {
      const resultObj = jsonObject(envelope.result)
      const outcomeObj = jsonObject(resultObj?.outcome)
      if (outcomeObj?.outcome === 'selected' && outcomeObj.optionId === pending.authorizedOptionId) {
        return
      }
    }
    throw new TraexAcpError('protocol', failureMessage('protocol', 'agy'))
  }

  private acceptAgentNotification(envelope: JsonObject): void {
    exactKeys(envelope, own(envelope, 'params')
      ? ['jsonrpc', 'method', 'params']
      : ['jsonrpc', 'method'])
    if (envelope.method !== 'session/update'
      || !zSessionNotification.safeParse(envelope.params).success) {
      throw new TraexAcpError('protocol', failureMessage('protocol', 'agy'))
    }
    const paramsObj = jsonObject(envelope.params)
    const notifSessionId = paramsObj?.sessionId
    if (typeof notifSessionId !== 'string' || notifSessionId.length === 0) {
      throw new TraexAcpError('protocol', failureMessage('protocol', 'agy'))
    }
    if (!this.knownSessionIds.has(notifSessionId) && this.inFlightSessionCreates <= 0) {
      throw new TraexAcpError('protocol', failureMessage('protocol', 'agy'))
    }
    // Inspect unstripped raw `tool_call` fields before `@agentclientprotocol/sdk` Zod parsing
    // strips `agy`-specific extension keys (`name` / `args`).
    const rawUpdate = jsonObject(paramsObj?.update)
    if (rawUpdate?.sessionUpdate === 'tool_call') {
      this.onRawToolCall?.(notifSessionId, extractMcpCallDetails(rawUpdate))
    }
  }

  private acceptAgentRequest(envelope: JsonObject): void {
    exactKeys(envelope, own(envelope, 'params')
      ? ['jsonrpc', 'id', 'method', 'params']
      : ['jsonrpc', 'id', 'method'])
    if (envelope.method !== 'session/request_permission'
      || !zRequestPermissionRequest.safeParse(envelope.params).success) {
      throw new TraexAcpError('protocol', failureMessage('protocol', 'agy'))
    }
    const key = rpcIdKey(envelope.id)
    if (this.pendingAgentRequests.has(key)) {
      throw new TraexAcpError('protocol', failureMessage('protocol', 'agy'))
    }
    const paramsObj = jsonObject(envelope.params)
    const sessionId = typeof paramsObj?.sessionId === 'string' ? paramsObj.sessionId : ''
    const toolCall = jsonObject(paramsObj?.toolCall)
    const toolCallId = typeof toolCall?.toolCallId === 'string' ? toolCall.toolCallId : ''
    const options = Array.isArray(paramsObj?.options) ? paramsObj.options : []
    const authorizedOptionId = this.authorizePermission(sessionId, toolCall, options)
    this.pendingAgentRequests.set(key, {
      method: envelope.method,
      authorizedOptionId,
    })
    const permKey = `${sessionId}:${toolCallId}`
    const queue = this.authorizedPermissionsByCallKey.get(permKey)
    if (queue !== undefined) queue.push(authorizedOptionId)
    else this.authorizedPermissionsByCallKey.set(permKey, [authorizedOptionId])
  }
}

function validPersistentClientResponse(method: string, result: unknown): boolean {
  if (method === 'initialize') return validInitializeResponse(result, 'agy')
  if (method === 'session/new') {
    return zNewSessionResponse.safeParse(result).success && validRawConfigOptions(result)
  }
  if (method === 'session/load') {
    return zLoadSessionResponse.safeParse(result).success && validRawConfigOptions(result)
  }
  if (method === 'session/set_config_option') {
    return zSetSessionConfigOptionResponse.safeParse(result).success && validRawConfigOptions(result)
  }
  if (method === 'session/prompt') return validPromptResponse(result)
  if (method === 'session/close') return zCloseSessionResponse.safeParse(result).success
  return false
}

class ResettableBoundedNdjsonTransform extends Transform {
  private pending = Buffer.alloc(0)
  private protocolBytes = 0
  private protocolMessages = 0

  constructor(
    private readonly maxMessageBytes: number,
    private readonly maxProtocolBytes: number,
    private readonly maxProtocolMessages: number,
    private readonly guard: AgyPersistentJsonRpcGuard,
    private readonly onAcceptedMessage?: () => void,
  ) {
    super({ readableHighWaterMark: 64 * 1024, writableHighWaterMark: 64 * 1024 })
  }

  resetTurnCounters(): void {
    this.protocolBytes = 0
    this.protocolMessages = 0
  }

  override _transform(chunk: Buffer | string, _encoding: BufferEncoding, callback: (error?: Error | null) => void): void {
    try {
      const bytes = Buffer.isBuffer(chunk) ? chunk : Buffer.from(chunk)
      if (bytes.byteLength > this.maxProtocolBytes - this.protocolBytes) {
        callback(new TraexAcpError('output-limit', failureMessage('output-limit', 'agy')))
        return
      }
      this.protocolBytes += bytes.byteLength
      let start = 0
      for (let index = 0; index < bytes.length; index += 1) {
        if (bytes[index] !== 0x0a) continue
        const part = bytes.subarray(start, index)
        this.consumeLine(part)
        start = index + 1
      }
      const tail = bytes.subarray(start)
      if (this.pending.byteLength + tail.byteLength > this.maxMessageBytes) {
        callback(new TraexAcpError('output-limit', failureMessage('output-limit', 'agy')))
        return
      }
      if (tail.byteLength > 0) this.pending = Buffer.concat([this.pending, tail])
      callback()
    } catch (error) {
      callback(error instanceof Error ? error : new TraexAcpError('protocol', failureMessage('protocol', 'agy')))
    }
  }

  override _flush(callback: (error?: Error | null) => void): void {
    try {
      if (this.pending.byteLength > 0) {
        this.acceptMessage(this.pending)
        this.push(this.pending)
      }
      this.pending = Buffer.alloc(0)
      callback()
    } catch (error) {
      callback(error instanceof Error ? error : new TraexAcpError('protocol', failureMessage('protocol', 'agy')))
    }
  }

  private consumeLine(part: Buffer): void {
    if (this.pending.byteLength + part.byteLength > this.maxMessageBytes) {
      throw new TraexAcpError('output-limit', failureMessage('output-limit', 'agy'))
    }
    const line = this.pending.byteLength === 0 ? part : Buffer.concat([this.pending, part])
    this.pending = Buffer.alloc(0)
    this.acceptMessage(line)
    this.push(Buffer.concat([line, Buffer.from('\n')]))
  }

  private acceptMessage(line: Buffer): void {
    if (this.protocolMessages >= this.maxProtocolMessages) {
      throw new TraexAcpError('output-limit', failureMessage('output-limit', 'agy'))
    }
    this.protocolMessages += 1
    this.guard.acceptIncoming(parseJsonObject(line))
    this.onAcceptedMessage?.()
  }
}

function guardPersistentOutgoingStream(stream: Stream, guard: AgyPersistentJsonRpcGuard): Stream {
  return {
    readable: stream.readable,
    writable: new WritableStream<AnyMessage>({
      async write(message) {
        guard.observeOutgoing(message)
        const writer = stream.writable.getWriter()
        try {
          await writer.write(message)
        } finally {
          writer.releaseLock()
        }
      },
      async close() {
        const writer = stream.writable.getWriter()
        try {
          await writer.close()
        } finally {
          writer.releaseLock()
        }
      },
      async abort(reason) {
        const writer = stream.writable.getWriter()
        try {
          await writer.abort(reason)
        } finally {
          writer.releaseLock()
        }
      },
    }),
  }
}

function extractMcpCallDetails(candidate: JsonObject | undefined): {
  readonly name: string | undefined
  readonly serverName: string | undefined
  readonly toolName: string | undefined
} {
  if (candidate === undefined) {
    return { name: undefined, serverName: undefined, toolName: undefined }
  }
  const name = typeof candidate.name === 'string' ? candidate.name : undefined
  const args = jsonObject(candidate.args) ?? jsonObject(candidate.rawInput)
  const serverName = typeof args?.ServerName === 'string' ? args.ServerName : undefined
  const toolName = typeof args?.ToolName === 'string' ? args.ToolName : undefined
  return { name, serverName, toolName }
}

function findAllowOnceOptionId(options: readonly unknown[]): string | undefined {
  for (const option of options) {
    const obj = jsonObject(option)
    if (obj?.kind === 'allow_once' && typeof obj.optionId === 'string' && obj.optionId.length > 0) {
      return obj.optionId
    }
  }
  return undefined
}

function extractTurnUsageSnapshot(update: JsonObject): AcpUsageSnapshot | undefined {
  const meta = jsonObject(update._meta)
  const agyMeta = jsonObject(meta?.antigravity)
  const turnUsage = jsonObject(agyMeta?.turnUsage)
  if (turnUsage === undefined) return undefined
  try {
    return snapshotUsage(turnUsage as unknown as PromptResponse['usage'])
  } catch {
    return undefined
  }
}

interface SessionDispatchHandler {
  readonly allowMcpTools: boolean
  readonly allowedToolNames: ReadonlySet<string>
  readonly suppressUpdates: () => boolean
  readonly onTextChunk: (text: string) => void
  readonly onUsage: (usage: AcpUsageSnapshot) => void
  readonly onViolation: (reason: string) => void
}

interface WorkerSpawnSpec {
  readonly partitionKey: string
  readonly command: string
  readonly args: readonly string[]
  readonly workspaceCwd: string
  readonly agentDir: string
  readonly extraEnvNames: readonly string[]
  readonly killGraceMs: number
  readonly maxMessageBytes: number
  readonly maxProtocolBytes: number
  readonly maxProtocolMessages: number
  readonly maxStderrBytes: number
  readonly sessionId?: string
  readonly turnIsolationScope?: TurnIsolationScope
  readonly sandboxMode?: IsolationSandboxMode
  readonly allowNetwork: boolean
  readonly spawnOverride?: SpawnProcess
  readonly onDiagnostic?: (diagnostic: string) => void
}

class WarmAgyWorker {
  readonly partitionKey: string
  readonly client: ClientSideConnection
  readonly guard: AgyPersistentJsonRpcGuard
  readonly capabilities: AgyWorkerCapabilities
  lastUsedAt = Date.now()
  private readonly child: SpawnedProcess
  private readonly cleanupIsolation: (() => void) | undefined
  private readonly guardedStdout: ResettableBoundedNdjsonTransform
  private readonly stderr: BoundedBytes
  private readonly killGraceMs: number
  private readonly onDiagnostic: ((diagnostic: string) => void) | undefined
  private readonly sessionHandlers = new Map<string, SessionDispatchHandler>()
  private readonly activeSessionIds = new Set<string>()
  private readonly fatalListeners = new Set<(error: TraexAcpError) => void>()
  private fatal: TraexAcpError | undefined
  private closeResult: { code: number | null; signal: NodeJS.Signals | null } | undefined
  private resolveClosed: (() => void) | undefined
  private readonly childClosed: Promise<void>
  private terminating = false
  private shutdownPromise: Promise<void> | undefined
  private activeTurns = 0
  private childSpawnedAt: number | undefined
  private firstProtocolMessageAt: number | undefined

  private constructor(
    spec: WorkerSpawnSpec,
    child: SpawnedProcess,
    cleanupIsolation: (() => void) | undefined,
    client: ClientSideConnection,
    guard: AgyPersistentJsonRpcGuard,
    guardedStdout: ResettableBoundedNdjsonTransform,
    stderr: BoundedBytes,
    capabilities: AgyWorkerCapabilities,
    childClosed: Promise<void>,
    resolveClosed: () => void,
  ) {
    this.partitionKey = spec.partitionKey
    this.child = child
    this.cleanupIsolation = cleanupIsolation
    this.client = client
    this.guard = guard
    this.guardedStdout = guardedStdout
    this.stderr = stderr
    this.killGraceMs = spec.killGraceMs
    this.onDiagnostic = spec.onDiagnostic
    this.capabilities = capabilities
    this.childClosed = childClosed
    this.resolveClosed = resolveClosed
  }

  static async start(spec: WorkerSpawnSpec, signal: AbortSignal, timeoutMs: number): Promise<WarmAgyWorker> {
    if (!isSafeAgyArgs(spec.args)) {
      throw new TraexAcpError('protocol', failureMessage('protocol', 'agy'))
    }
    if (signal.aborted) {
      throw new TraexAcpError('abort', failureMessage('abort', 'agy'))
    }

    let child: SpawnedProcess
    let cleanupIsolation: (() => void) | undefined
    try {
      const baseEnv = buildTraexEnv(spec.extraEnvNames)
      if (spec.spawnOverride !== undefined) {
        child = spec.spawnOverride(spec.command, spec.args, {
          cwd: spec.agentDir,
          shell: false,
          detached: process.platform !== 'win32',
          stdio: ['pipe', 'pipe', 'pipe'],
          env: baseEnv,
        })
      } else {
        const isolated = wrapTraexWithOsIsolation({
          backend: 'agy',
          command: spec.command,
          args: spec.args,
          cwd: spec.workspaceCwd,
          processCwd: spec.agentDir,
          env: baseEnv,
          ...(spec.sessionId !== undefined ? { sessionId: spec.sessionId } : {}),
          ...(spec.turnIsolationScope !== undefined ? { turnIsolationScope: spec.turnIsolationScope } : {}),
          ...(spec.sandboxMode !== undefined ? { sandboxMode: spec.sandboxMode } : {}),
          allowNetwork: spec.allowNetwork,
        })
        cleanupIsolation = isolated.cleanup
        child = defaultSpawn(isolated.command, isolated.args, {
          cwd: spec.agentDir,
          shell: false,
          detached: process.platform !== 'win32',
          stdio: ['pipe', 'pipe', 'pipe'],
          env: isolated.env,
        })
      }
    } catch (error) {
      try { cleanupIsolation?.() } catch {}
      throw processFailure(error, 'agy')
    }

    let resolveClosed!: () => void
    const childClosed = new Promise<void>(resolve => { resolveClosed = resolve })
    const stderr = new BoundedBytes(spec.maxStderrBytes)
    let workerRef: WarmAgyWorker | undefined
    let initFatal: TraexAcpError | undefined
    const initFatalDeferred = Promise.withResolvers<TraexAcpError>()

    const recordInitOrWorkerFatal = (error: TraexAcpError): void => {
      if (workerRef !== undefined) {
        workerRef.failWorker(error)
        return
      }
      if (initFatal === undefined) {
        initFatal = error
        initFatalDeferred.resolve(error)
      }
    }

    const authorizePermission: PermissionAuthorizer = (sessionId, toolCall, options) => {
      const handler = workerRef?.sessionHandlers.get(sessionId)
      if (handler === undefined || !handler.allowMcpTools) return undefined
      const details = extractMcpCallDetails(toolCall)
      if (
        details.name !== 'call_mcp_tool'
        || details.serverName !== AGY_DSH_MCP_SERVER_NAME
        || details.toolName === undefined
        || !handler.allowedToolNames.has(details.toolName)
      ) {
        return undefined
      }
      return findAllowOnceOptionId(options)
    }

    const guard = new AgyPersistentJsonRpcGuard(
      authorizePermission,
      (sessionId, details) => {
        workerRef?.handleRawToolCall(sessionId, details)
      },
    )

    let childSpawnedAt: number | undefined
    let firstProtocolMessageAt: number | undefined

    const guardedStdout = new ResettableBoundedNdjsonTransform(
      spec.maxMessageBytes,
      spec.maxProtocolBytes,
      spec.maxProtocolMessages,
      guard,
      () => {
        firstProtocolMessageAt ??= performance.now()
        if (workerRef !== undefined && workerRef.firstProtocolMessageAt === undefined) {
          workerRef.firstProtocolMessageAt = firstProtocolMessageAt
        }
      },
    )
    guardedStdout.once('error', (error: Error) => {
      recordInitOrWorkerFatal(error instanceof TraexAcpError ? error : new TraexAcpError('protocol', failureMessage('protocol', 'agy')))
    })

    child.once('error', error => recordInitOrWorkerFatal(processFailure(error, 'agy')))
    child.once('spawn', () => {
      childSpawnedAt ??= performance.now()
      if (workerRef !== undefined && workerRef.childSpawnedAt === undefined) {
        workerRef.childSpawnedAt = childSpawnedAt
      }
    })
    child.once('close', (code, sig) => {
      try { cleanupIsolation?.() } catch {}
      if (workerRef !== undefined) {
        workerRef.handleChildClose(code, sig)
      } else {
        resolveClosed()
        recordInitOrWorkerFatal(new TraexAcpError('process', failureMessage('process', 'agy')))
      }
    })
    child.stderr.on('data', (chunk: Buffer | string) => stderr.append(chunk))
    child.stderr.on('error', () => recordInitOrWorkerFatal(new TraexAcpError('process', failureMessage('process', 'agy'))))
    child.stdin.on('error', () => recordInitOrWorkerFatal(new TraexAcpError('process', failureMessage('process', 'agy'))))
    child.stdout.on('error', () => recordInitOrWorkerFatal(new TraexAcpError('process', failureMessage('process', 'agy'))))
    child.stdout.pipe(guardedStdout)

    const rawStream = ndJsonStream(Writable.toWeb(child.stdin), Readable.toWeb(guardedStdout))
    const stream = guardPersistentOutgoingStream(rawStream, guard)
    const makeClient = (_agent: Agent): Client => ({
      sessionUpdate(notification: SessionNotification): Promise<void> {
        workerRef?.handleSessionUpdate(notification)
        return Promise.resolve()
      },
      requestPermission(request: RequestPermissionRequest): Promise<RequestPermissionResponse> {
        return Promise.resolve(workerRef?.handleRequestPermission(request) ?? { outcome: { outcome: 'cancelled' } })
      },
    })
    const client = new ClientSideConnection(makeClient, stream)

    const initTimeout = setTimeout(() => {
      recordInitOrWorkerFatal(new TraexAcpError('timeout', failureMessage('timeout', 'agy')))
    }, timeoutMs)
    initTimeout.unref?.()
    const onAbort = (): void => {
      recordInitOrWorkerFatal(new TraexAcpError('abort', failureMessage('abort', 'agy')))
    }
    signal.addEventListener('abort', onAbort, { once: true })

    try {
      const initResult = await Promise.race([
        client.initialize({
          protocolVersion: PROTOCOL_VERSION,
          clientCapabilities: {},
          clientInfo: {
            name: 'dsh-ray-traex-acp-provider',
            title: 'DSH Antigravity ACP Provider',
            version,
          },
        }).then(value => ({ kind: 'ok' as const, value })),
        initFatalDeferred.promise.then(error => ({ kind: 'err' as const, error })),
      ])
      if (initResult.kind === 'err') throw initResult.error
      if (initFatal !== undefined) throw initFatal

      const initialized = initResult.value
      if (initialized.protocolVersion !== PROTOCOL_VERSION
        || !AGY_ACP_AGENT_NAMES.has(initialized.agentInfo?.name ?? '')) {
        throw new TraexAcpError('protocol', failureMessage('protocol', 'agy'))
      }
      if (!initialized.authMethods?.some(isAgyAuthMethod)) {
        throw new TraexAcpError('auth', failureMessage('auth', 'agy'))
      }

      const rawCaps = jsonObject(initialized.agentCapabilities)
      const promptCaps = jsonObject(rawCaps?.promptCapabilities)
      const mcpCaps = jsonObject(rawCaps?.mcpCapabilities)
      const sessionCaps = jsonObject(rawCaps?.sessionCapabilities)
      const metaObj = jsonObject(rawCaps?._meta)
      const agyMeta = jsonObject(metaObj?.antigravity)
      const sysPromptMeta = jsonObject(agyMeta?.systemPrompt)

      const capabilities: AgyWorkerCapabilities = {
        supportsImages: typeof promptCaps?.image === 'boolean' ? promptCaps.image : undefined,
        supportsHttpMcp: mcpCaps?.http === true,
        supportsSystemPromptAppend: sysPromptMeta?.append === true,
        supportsLoadSession: rawCaps?.loadSession === true,
        supportsCloseSession: sessionCaps?.close !== undefined && sessionCaps.close !== null,
      }

      const worker = new WarmAgyWorker(
        spec,
        child,
        cleanupIsolation,
        client,
        guard,
        guardedStdout,
        stderr,
        capabilities,
        childClosed,
        resolveClosed,
      )
      worker.childSpawnedAt = childSpawnedAt
      worker.firstProtocolMessageAt = firstProtocolMessageAt
      workerRef = worker
      return worker
    } catch (error) {
      const normalized = initFatal ?? normalizeFailure(error, 'agy')
      await killProcessGroup(child, spec.killGraceMs, childClosed)
      try { cleanupIsolation?.() } catch {}
      const diag = stderr.text()
      if (diag.length > 0) {
        try { spec.onDiagnostic?.(diag) } catch {}
      }
      throw normalized
    } finally {
      clearTimeout(initTimeout)
      signal.removeEventListener('abort', onAbort)
    }
  }

  get isAlive(): boolean {
    return this.fatal === undefined && this.closeResult === undefined && !this.terminating
  }

  get activeTurnCount(): number {
    return this.activeTurns
  }

  get sessionCount(): number {
    return this.activeSessionIds.size
  }

  get spawnToFirstProtocolMessageMs(): number | undefined {
    if (this.childSpawnedAt !== undefined && this.firstProtocolMessageAt !== undefined) {
      return this.firstProtocolMessageAt - this.childSpawnedAt
    }
    return undefined
  }

  get exitInfo(): { code: number | null; signal: NodeJS.Signals | null } | undefined {
    return this.closeResult
  }

  beginTurn(): void {
    if (this.activeTurns === 0) {
      this.guardedStdout.resetTurnCounters()
    }
    this.activeTurns += 1
    this.lastUsedAt = Date.now()
  }

  endTurn(): void {
    this.activeTurns = Math.max(0, this.activeTurns - 1)
    this.lastUsedAt = Date.now()
    if (this.activeTurns === 0) {
      this.guardedStdout.resetTurnCounters()
    }
  }

  registerSession(acpSessionId: string): void {
    this.activeSessionIds.add(acpSessionId)
    this.guard.registerKnownSession(acpSessionId)
    this.lastUsedAt = Date.now()
  }

  unregisterSession(acpSessionId: string): void {
    this.activeSessionIds.delete(acpSessionId)
    this.sessionHandlers.delete(acpSessionId)
    this.guard.unregisterKnownSession(acpSessionId)
    this.lastUsedAt = Date.now()
  }

  setSessionHandler(acpSessionId: string, handler: SessionDispatchHandler | undefined): void {
    if (handler === undefined) {
      this.sessionHandlers.delete(acpSessionId)
    } else {
      this.sessionHandlers.set(acpSessionId, handler)
    }
  }

  onFatal(listener: (error: TraexAcpError) => void): () => void {
    if (this.fatal !== undefined) {
      listener(this.fatal)
      return () => {}
    }
    this.fatalListeners.add(listener)
    return () => { this.fatalListeners.delete(listener) }
  }

  async awaitRpc<T>(rpc: Promise<T>, signal?: AbortSignal, timeoutMs?: number): Promise<T> {
    if (this.fatal !== undefined) throw this.fatal
    if (signal?.aborted) throw new TraexAcpError('abort', failureMessage('abort', 'agy'))

    return new Promise<T>((resolve, reject) => {
      let settled = false
      const cleanup = (): void => {
        offFatal()
        if (timer !== undefined) clearTimeout(timer)
        signal?.removeEventListener('abort', onAbort)
      }
      const finishResolve = (value: T): void => {
        if (settled) return
        settled = true
        cleanup()
        resolve(value)
      }
      const finishReject = (error: unknown): void => {
        if (settled) return
        settled = true
        cleanup()
        reject(error)
      }
      const offFatal = this.onFatal(error => finishReject(error))
      const onAbort = (): void => finishReject(new TraexAcpError('abort', failureMessage('abort', 'agy')))
      signal?.addEventListener('abort', onAbort, { once: true })
      const timer = timeoutMs !== undefined
        ? setTimeout(() => finishReject(new TraexAcpError('timeout', failureMessage('timeout', 'agy'))), timeoutMs)
        : undefined
      timer?.unref?.()

      void rpc.then(finishResolve, finishReject)
    })
  }

  async cancelAndCloseSession(acpSessionId: string, sendCancel: boolean): Promise<void> {
    this.sessionHandlers.delete(acpSessionId)
    if (!this.isAlive) {
      this.unregisterSession(acpSessionId)
      return
    }
    if (sendCancel) {
      let cancelTimer: ReturnType<typeof setTimeout> | undefined
      try {
        await Promise.race([
          this.client.cancel({ sessionId: acpSessionId }).catch(() => undefined),
          new Promise<void>(resolve => {
            cancelTimer = setTimeout(resolve, Math.min(150, this.killGraceMs))
            cancelTimer.unref?.()
          }),
        ])
      } finally {
        if (cancelTimer !== undefined) clearTimeout(cancelTimer)
      }
    }
    if (this.capabilities.supportsCloseSession && this.isAlive) {
      let closeTimer: ReturnType<typeof setTimeout> | undefined
      try {
        await Promise.race([
          this.client.closeSession({ sessionId: acpSessionId }).catch(() => undefined),
          new Promise<void>(resolve => {
            closeTimer = setTimeout(resolve, Math.min(1_000, this.killGraceMs))
            closeTimer.unref?.()
          }),
        ])
      } finally {
        if (closeTimer !== undefined) clearTimeout(closeTimer)
      }
    }
    this.unregisterSession(acpSessionId)
  }

  flushStderrDiagnostic(): void {
    const diag = this.stderr.text()
    if (diag.length > 0) {
      try { this.onDiagnostic?.(diag) } catch {}
    }
  }

  dispose(): Promise<void> {
    if (this.shutdownPromise !== undefined) return this.shutdownPromise
    this.terminating = true
    this.failWorker(new TraexAcpError('abort', failureMessage('abort', 'agy')))
    this.sessionHandlers.clear()
    this.shutdownPromise = (async () => {
      for (const sid of Array.from(this.activeSessionIds)) {
        if (!this.client.signal.aborted) {
          let cancelTimer: ReturnType<typeof setTimeout> | undefined
          try {
            await Promise.race([
              this.client.cancel({ sessionId: sid }).catch(() => undefined),
              new Promise<void>(resolve => {
                cancelTimer = setTimeout(resolve, Math.min(100, this.killGraceMs))
                cancelTimer.unref?.()
              }),
            ])
          } finally {
            if (cancelTimer !== undefined) clearTimeout(cancelTimer)
          }
        }
      }
      this.activeSessionIds.clear()
      await killProcessGroup(this.child, this.killGraceMs, this.childClosed)
      try { this.cleanupIsolation?.() } catch {}
      this.flushStderrDiagnostic()
    })()
    return this.shutdownPromise
  }

  private handleRawToolCall(sessionId: string, details: RawToolCallDetails): void {
    const handler = this.sessionHandlers.get(sessionId)
    if (handler === undefined || handler.suppressUpdates()) return
    if (
      !handler.allowMcpTools
      || details.name !== 'call_mcp_tool'
      || details.serverName !== AGY_DSH_MCP_SERVER_NAME
      || details.toolName === undefined
      || !handler.allowedToolNames.has(details.toolName)
    ) {
      handler.onViolation(`non-dsh-tool-call:${details.name ?? 'unknown'}:${details.serverName ?? ''}:${details.toolName ?? ''}`)
    }
  }

  private handleSessionUpdate(notification: SessionNotification): void {
    const handler = this.sessionHandlers.get(notification.sessionId)
    if (handler === undefined || handler.suppressUpdates()) return

    const update = notification.update
    const rawUpdate = jsonObject(update)
    if (rawUpdate === undefined) return

    if (update.sessionUpdate === 'usage_update') {
      const usage = extractTurnUsageSnapshot(rawUpdate)
      if (usage !== undefined) handler.onUsage(usage)
      return
    }

    if (update.sessionUpdate === 'tool_call') {
      // Raw unstripped wire validation already executed in `handleRawToolCall`.
      return
    }

    if (update.sessionUpdate === 'agent_message_chunk' && update.content.type === 'text') {
      if (update.content.text.length > 0) {
        handler.onTextChunk(update.content.text)
      }
    }
  }

  private handleRequestPermission(request: RequestPermissionRequest): RequestPermissionResponse {
    const handler = this.sessionHandlers.get(request.sessionId)
    const toolCall = jsonObject(request.toolCall)
    const toolCallId = typeof toolCall?.toolCallId === 'string' ? toolCall.toolCallId : ''
    const authorizedOptionId = this.guard.consumeAuthorizedPermission(request.sessionId, toolCallId)

    if (handler !== undefined && handler.allowMcpTools && authorizedOptionId !== undefined) {
      return { outcome: { outcome: 'selected', optionId: authorizedOptionId } }
    }

    const details = extractMcpCallDetails(toolCall)
    handler?.onViolation(`non-dsh-permission:${details.name ?? 'unknown'}:${details.serverName ?? ''}:${details.toolName ?? ''}`)
    return { outcome: { outcome: 'cancelled' } }
  }

  private handleChildClose(code: number | null, signal: NodeJS.Signals | null): void {
    this.closeResult = { code, signal }
    this.resolveClosed?.()
    if (!this.terminating) {
      this.failWorker(new TraexAcpError('process', failureMessage('process', 'agy')))
    }
  }

  private failWorker(error: TraexAcpError): void {
    if (this.fatal !== undefined) return
    this.fatal = error
    for (const listener of Array.from(this.fatalListeners)) {
      try { listener(error) } catch {}
    }
    this.fatalListeners.clear()
  }
}

async function killProcessGroup(
  child: SpawnedProcess,
  killGraceMs: number,
  childClosed: Promise<void>,
): Promise<boolean> {
  const signalChild = (sig: NodeJS.Signals): void => {
    if (process.platform !== 'win32' && child.pid !== undefined && child.pid > 0) {
      try {
        process.kill(-child.pid, sig)
        return
      } catch {
        // Detached process group may already be gone; try direct child.
      }
    }
    try {
      child.kill(sig)
    } catch {}
  }

  const waitClose = (ms: number): Promise<boolean> => new Promise(resolve => {
    let settled = false
    const done = (closed: boolean): void => {
      if (settled) return
      settled = true
      clearTimeout(timer)
      resolve(closed)
    }
    const timer = setTimeout(() => done(false), ms)
    timer.unref?.()
    void childClosed.then(() => done(true))
  })

  if (child.exitCode !== undefined && child.exitCode !== null) return true
  if (child.signalCode !== undefined && child.signalCode !== null) return true

  signalChild('SIGINT')
  if (await waitClose(killGraceMs)) return true
  signalChild('SIGKILL')
  return waitClose(killGraceMs)
}

interface PendingToolTurnState {
  prefixBeforeAssistantDigests: readonly string[]
  assistantDigest: string
  heldCalls: Map<string, HeldMcpToolCall>
  readonly inFlightPrompt: Promise<PromptResponse>
  readonly promptAt: number
  settled: boolean
  promptResponse: PromptResponse | undefined
  promptError: unknown
  latestUsage: AcpUsageSnapshot | undefined
  reasoningEffortFallback: boolean
}

interface LiveAgySession {
  readonly dshSessionId: string
  readonly partitionKey: string
  readonly worker: WarmAgyWorker
  readonly acpSessionId: string
  readonly mcpSlot: McpSessionSlot | undefined
  readonly cwd: string
  readonly model: string | undefined
  readonly reasoningEffort: string | undefined
  readonly agyMode: AgySessionMode
  readonly systemPromptDigest: string
  readonly toolsDigest: string
  readonly allowedToolNames: ReadonlySet<string>
  committedDigests: string[]
  pendingToolTurn: PendingToolTurnState | undefined
  lastUsedAt: number
}

interface DormantAgySession {
  readonly dshSessionId: string
  readonly partitionKey: string
  readonly acpSessionId: string
  readonly cwd: string
  readonly model: string | undefined
  readonly reasoningEffort: string | undefined
  readonly agyMode: AgySessionMode
  readonly systemPromptDigest: string
  readonly toolsDigest: string
  readonly committedDigests: readonly string[]
  readonly savedAt: number
}

export interface AgyPoolDiscoverInput {
  readonly command: string
  readonly cwd: string
  readonly signal: AbortSignal
  readonly timeoutMs: number
  readonly onDiagnostic?: (diagnostic: string) => void
  readonly onCatalogObserved?: (observation: CatalogObservation) => void
}

export interface AgyPoolStreamInput {
  readonly command: string
  readonly cwd: string
  readonly options: GenerateOptions
  readonly signal: AbortSignal
  readonly hydrateImages: (refs: readonly ImageAttachmentRef[]) => Promise<readonly TraexAcpPromptImage[]>
  readonly allowImages: boolean
  readonly onDiagnostic?: (diagnostic: string) => void
  readonly onCatalogObserved?: (observation: CatalogObservation) => void
  readonly onSettled?: (context: ProviderFailureContext) => void
  readonly turnIsolationScope?: TurnIsolationScope
  readonly sandboxMode?: IsolationSandboxMode
  readonly allowNetwork?: boolean
}

export type AgyPoolStreamEvent =
  | { readonly kind: 'chunk'; readonly chunk: StreamChunk }
  | { readonly kind: 'fallback-legacy' }

type TurnQueueItem =
  | { readonly kind: 'text'; readonly text: string }
  | { readonly kind: 'tool-call'; readonly call: HeldMcpToolCall }
  | { readonly kind: 'prompt-done'; readonly response: PromptResponse }
  | { readonly kind: 'error'; readonly error: TraexAcpError }

class TurnEventQueue {
  private readonly items: TurnQueueItem[] = []
  private waiter: (() => void) | undefined
  private closed = false

  push(item: TurnQueueItem): void {
    if (this.closed) return
    this.items.push(item)
    const waiter = this.waiter
    this.waiter = undefined
    waiter?.()
  }

  close(): void {
    if (this.closed) return
    this.closed = true
    const waiter = this.waiter
    this.waiter = undefined
    waiter?.()
  }

  shiftImmediate(): TurnQueueItem | undefined {
    return this.items.shift()
  }

  async next(): Promise<TurnQueueItem | undefined> {
    while (true) {
      if (this.items.length > 0) return this.items.shift()!
      if (this.closed) return undefined
      await new Promise<void>(resolve => { this.waiter = resolve })
    }
  }
}

export interface AgyNativePoolDependencies {
  readonly spawn?: SpawnProcess
}

/**
 * Persistent warm `agy acp` process pool + live ACP session multiplexer + local loopback
 * inventory-only MCP server for `agy-agent`.
 */
export class AgyNativePool {
  private config: TraexAcpProviderConfig
  private readonly spawnOverride: SpawnProcess | undefined
  private readonly mcpServer: AgyLoopbackMcpServer
  private agentDir: AgyRelayAgentDir | undefined
  private readonly workers = new Set<WarmAgyWorker>()
  private readonly liveSessions = new Map<string, LiveAgySession>()
  private readonly dormantSessions = new Map<string, DormantAgySession>()
  private idleSweepTimer: ReturnType<typeof setInterval> | undefined
  private shutdownRequested = false

  constructor(config: TraexAcpProviderConfig, dependencies: AgyNativePoolDependencies = {}) {
    this.config = config
    this.spawnOverride = dependencies.spawn
    this.mcpServer = new AgyLoopbackMcpServer({ maxBodyBytes: config.maxMessageBytes })
  }

  updateConfig(next: TraexAcpProviderConfig): void {
    const prev = this.config
    this.config = next
    const spawnShapeChanged =
      prev.agyCommand !== next.agyCommand
      || prev.agyIncludeDefaultCustomizations !== next.agyIncludeDefaultCustomizations
      || prev.agyDisableTelemetry !== next.agyDisableTelemetry
      || JSON.stringify(prev.extraEnvNames) !== JSON.stringify(next.extraEnvNames)
      || prev.agyPoolMaxProcesses !== next.agyPoolMaxProcesses
    if (!next.agyNativeSession || spawnShapeChanged) {
      void this.drainPool()
    }
  }

  /** Diagnostic/test inspection counters. */
  stats(): {
    readonly workerCount: number
    readonly liveSessionCount: number
    readonly dormantSessionCount: number
    readonly mcpPort: number | undefined
    readonly agentDir: string | undefined
  } {
    return {
      workerCount: this.workers.size,
      liveSessionCount: this.liveSessions.size,
      dormantSessionCount: this.dormantSessions.size,
      mcpPort: this.mcpServer.listeningPort,
      agentDir: this.agentDir?.dir,
    }
  }

  private ensureAgentDir(): AgyRelayAgentDir {
    if (this.agentDir === undefined) {
      this.agentDir = createAgyRelayAgentDir()
    }
    return this.agentDir
  }

  private ensureIdleSweeper(): void {
    if (this.idleSweepTimer !== undefined || this.shutdownRequested) return
    const intervalMs = Math.max(2_000, Math.min(30_000, Math.floor(this.config.agyPoolIdleTtlMs / 2)))
    this.idleSweepTimer = setInterval(() => {
      void this.sweepIdle()
    }, intervalMs)
    this.idleSweepTimer.unref?.()
  }

  /** Exposed for deterministic idle-eviction tests. */
  async sweepIdle(now = Date.now()): Promise<void> {
    const ttl = this.config.agyPoolIdleTtlMs
    for (const [dshSessionId, session] of Array.from(this.liveSessions.entries())) {
      if (session.pendingToolTurn !== undefined) continue
      if (now - session.lastUsedAt < ttl) continue
      this.saveDormantSession(session)
      this.liveSessions.delete(dshSessionId)
      session.mcpSlot?.dispose()
      await session.worker.cancelAndCloseSession(session.acpSessionId, false)
    }

    for (const [dshSessionId, dormant] of Array.from(this.dormantSessions.entries())) {
      if (now - dormant.savedAt >= Math.max(ttl * 4, 30 * 60_000)) {
        this.dormantSessions.delete(dshSessionId)
      }
    }

    for (const worker of Array.from(this.workers)) {
      if (worker.activeTurnCount > 0) continue
      const hasLiveSession = [...this.liveSessions.values()].some(s => s.worker === worker)
      if (!worker.isAlive || (!hasLiveSession && now - worker.lastUsedAt >= ttl)) {
        await this.evictWorker(worker)
      }
    }
  }

  private saveDormantSession(session: LiveAgySession): void {
    if (session.committedDigests.length === 0) return
    this.dormantSessions.set(session.dshSessionId, {
      dshSessionId: session.dshSessionId,
      partitionKey: session.partitionKey,
      acpSessionId: session.acpSessionId,
      cwd: session.cwd,
      model: session.model,
      reasoningEffort: session.reasoningEffort,
      agyMode: session.agyMode,
      systemPromptDigest: session.systemPromptDigest,
      toolsDigest: session.toolsDigest,
      committedDigests: [...session.committedDigests],
      savedAt: Date.now(),
    })
  }

  private buildAgyWorkerArgs(): readonly string[] {
    return buildAgyArgs({
      includeDefaultCustomizations: this.config.agyIncludeDefaultCustomizations,
      disableTelemetry: this.config.agyDisableTelemetry,
      agent: AGY_DSH_RELAY_AGENT_NAME,
    })
  }

  private partitionKeyFor(input: {
    readonly command: string
    readonly args: readonly string[]
    readonly allowNetwork: boolean
    readonly tainted: boolean
    readonly boundWorkspace: string | undefined
  }): string {
    return JSON.stringify({
      command: input.command,
      args: input.args,
      extraEnvNames: this.config.extraEnvNames,
      allowNetwork: input.allowNetwork,
      tainted: input.tainted,
      boundWorkspace: input.tainted ? (input.boundWorkspace ?? null) : null,
    })
  }

  private resolveNetworkAndTaint(
    scope: TurnIsolationScope | undefined,
    sandboxMode: IsolationSandboxMode | undefined,
    explicitAllowNetwork: boolean | undefined,
  ): { readonly tainted: boolean; readonly allowNetwork: boolean; readonly boundWorkspace: string | undefined } {
    const tainted = scope?.tainted === true
    const isRestricted = sandboxMode === 'workspace-write' || sandboxMode === 'read-only'
    const allowNetwork = explicitAllowNetwork !== undefined
      ? explicitAllowNetwork
      : (!tainted || !isRestricted)
    return {
      tainted,
      allowNetwork,
      boundWorkspace: tainted ? scope?.boundWorkspace : undefined,
    }
  }

  private async acquireWorker(
    spec: Omit<WorkerSpawnSpec, 'agentDir' | 'killGraceMs' | 'maxMessageBytes' | 'maxProtocolBytes' | 'maxProtocolMessages' | 'maxStderrBytes' | 'spawnOverride'>,
    signal: AbortSignal,
    timeoutMs: number,
  ): Promise<WarmAgyWorker> {
    if (this.shutdownRequested) {
      throw new TraexAcpError('abort', failureMessage('abort', 'agy'))
    }

    // Prefer an existing live worker in the exact same security/isolation partition.
    let bestCandidate: WarmAgyWorker | undefined
    for (const worker of this.workers) {
      if (!worker.isAlive) {
        void this.evictWorker(worker)
        continue
      }
      if (worker.partitionKey !== spec.partitionKey) continue
      if (bestCandidate === undefined || worker.activeTurnCount < bestCandidate.activeTurnCount) {
        bestCandidate = worker
      }
    }
    if (bestCandidate !== undefined) {
      bestCandidate.lastUsedAt = Date.now()
      return bestCandidate
    }

    // Enforce max pool size by evicting LRU idle worker before spawning a new one.
    const maxWorkers = this.config.agyPoolMaxProcesses
    if (maxWorkers > 0 && this.workers.size >= maxWorkers) {
      const idleWorkers = [...this.workers]
        .filter(w => w.activeTurnCount === 0)
        .sort((a, b) => a.lastUsedAt - b.lastUsedAt)
      if (idleWorkers.length > 0) {
        await this.evictWorker(idleWorkers[0]!)
      }
    }

    const agentDir = this.ensureAgentDir()
    const worker = await WarmAgyWorker.start({
      ...spec,
      agentDir: agentDir.dir,
      killGraceMs: this.config.killGraceMs,
      maxMessageBytes: this.config.maxMessageBytes,
      maxProtocolBytes: this.config.maxProtocolBytes,
      maxProtocolMessages: this.config.maxProtocolMessages,
      maxStderrBytes: this.config.maxStderrBytes,
      ...(this.spawnOverride !== undefined ? { spawnOverride: this.spawnOverride } : {}),
    }, signal, timeoutMs)

    if (this.shutdownRequested) {
      await worker.dispose()
      throw new TraexAcpError('abort', failureMessage('abort', 'agy'))
    }

    this.workers.add(worker)
    this.ensureIdleSweeper()
    return worker
  }

  private async evictWorker(worker: WarmAgyWorker): Promise<void> {
    this.workers.delete(worker)
    for (const [dshSessionId, session] of Array.from(this.liveSessions.entries())) {
      if (session.worker !== worker) continue
      if (session.pendingToolTurn !== undefined) {
        for (const held of session.pendingToolTurn.heldCalls.values()) {
          held.abort('Worker evicted')
        }
      } else {
        this.saveDormantSession(session)
      }
      session.mcpSlot?.dispose()
      this.liveSessions.delete(dshSessionId)
    }
    await worker.dispose()
  }

  private async discardLiveSession(dshSessionId: string, sendCancel: boolean): Promise<void> {
    const existing = this.liveSessions.get(dshSessionId)
    if (existing === undefined) return
    this.liveSessions.delete(dshSessionId)
    if (existing.pendingToolTurn !== undefined) {
      for (const held of existing.pendingToolTurn.heldCalls.values()) {
        held.abort('DSH session reset')
      }
      existing.pendingToolTurn = undefined
    }
    existing.mcpSlot?.dispose()
    await existing.worker.cancelAndCloseSession(existing.acpSessionId, sendCancel)
  }

  private async evictOldestIdleSessionOnWorker(worker: WarmAgyWorker): Promise<void> {
    if (worker.sessionCount < this.config.agyMaxSessionsPerProcess) return
    const candidates = [...this.liveSessions.values()]
      .filter(s => s.worker === worker && s.pendingToolTurn === undefined)
      .sort((a, b) => a.lastUsedAt - b.lastUsedAt)
    if (candidates.length === 0) return
    const oldest = candidates[0]!
    this.saveDormantSession(oldest)
    this.liveSessions.delete(oldest.dshSessionId)
    oldest.mcpSlot?.dispose()
    await worker.cancelAndCloseSession(oldest.acpSessionId, false)
  }

  /**
   * Prompt-free catalog discovery using a warm pooled worker (warming the pool on first use so the
   * first real user prompt skips cold startup!).
   */
  async discoverModels(input: AgyPoolDiscoverInput): Promise<CatalogObservation> {
    if (!isAbsolute(input.cwd)) {
      throw new TraexAcpError('protocol', failureMessage('protocol', 'agy'))
    }
    const args = this.buildAgyWorkerArgs()
    const partitionKey = this.partitionKeyFor({
      command: input.command,
      args,
      allowNetwork: true,
      tainted: false,
      boundWorkspace: undefined,
    })

    let attempt = 0
    while (true) {
      attempt += 1
      const worker = await this.acquireWorker({
        partitionKey,
        command: input.command,
        args,
        workspaceCwd: input.cwd,
        extraEnvNames: this.config.extraEnvNames,
        allowNetwork: true,
        ...(input.onDiagnostic !== undefined ? { onDiagnostic: input.onDiagnostic } : {}),
      }, input.signal, input.timeoutMs)

      worker.beginTurn()
      let acpSessionId: string | undefined
      try {
        const session = await worker.awaitRpc(
          worker.client.newSession({ cwd: input.cwd, mcpServers: [] }),
          input.signal,
          input.timeoutMs,
        )
        acpSessionId = session.sessionId
        if (acpSessionId.length === 0) throw new TraexAcpError('protocol', failureMessage('protocol', 'agy'))
        worker.registerSession(acpSessionId)

        const initialModelOption = validateModelCatalog(session.configOptions)
        let activeModelOption = initialModelOption
        let activeConfigOptions = session.configOptions
        const initialReasoning = tryValidateReasoningCatalog(activeConfigOptions)
        const initialCurrentValue = initialModelOption.currentValue
        const reasoningByModel = new Map<string, CatalogModelReasoning>()
        if (initialReasoning !== undefined) {
          reasoningByModel.set(initialCurrentValue, catalogReasoning(initialReasoning))
        }

        for (const entry of selectEntries(initialModelOption)) {
          if (activeModelOption.currentValue !== entry.value) {
            let updated: Awaited<ReturnType<ClientSideConnection['setSessionConfigOption']>>
            try {
              updated = await worker.awaitRpc(
                worker.client.setSessionConfigOption({
                  sessionId: acpSessionId,
                  configId: initialModelOption.id,
                  value: entry.value,
                }),
                input.signal,
                input.timeoutMs,
              )
            } catch (error: unknown) {
              if (error instanceof RequestError && error.code !== -32000) {
                continue
              }
              throw error
            }
            const nextModelOption = validateModelCatalog(updated.configOptions)
            if (nextModelOption.id !== initialModelOption.id || nextModelOption.currentValue !== entry.value) {
              throw new TraexAcpError('protocol', failureMessage('protocol', 'agy'))
            }
            activeModelOption = nextModelOption
            activeConfigOptions = updated.configOptions
          }
          const reasoning = tryValidateReasoningCatalog(activeConfigOptions)
          if (reasoning !== undefined) reasoningByModel.set(entry.value, catalogReasoning(reasoning))
        }

        const observation = buildCatalogObservation(
          initialModelOption,
          reasoningByModel,
          true,
          initialCurrentValue,
          worker.capabilities.supportsImages,
        )
        try { input.onCatalogObserved?.(observation) } catch {}

        await worker.cancelAndCloseSession(acpSessionId, false)
        acpSessionId = undefined
        worker.endTurn()
        if (this.config.agyPoolMaxProcesses === 0) {
          await this.evictWorker(worker)
        }
        return observation
      } catch (error) {
        if (acpSessionId !== undefined) {
          await worker.cancelAndCloseSession(acpSessionId, true)
        }
        worker.endTurn()
        const normalized = normalizeFailure(error, 'agy')
        if (normalized.failure === 'process' && attempt === 1 && !input.signal.aborted) {
          await this.evictWorker(worker)
          continue
        }
        if (normalized.failure === 'process' || normalized.failure === 'protocol') {
          await this.evictWorker(worker)
        } else if (this.config.agyPoolMaxProcesses === 0) {
          await this.evictWorker(worker)
        }
        throw normalized
      }
    }
  }

  /**
   * Stream one DSH turn over a warm `agy acp` session with native loopback MCP tool calling,
   * Held-HTTP-Response tool continuation, incremental multi-turn `session/prompt`, and `session/load`
   * recovery. Yields `{ kind: 'fallback-legacy' }` before any prompt is submitted if the local
   * `agy` binary does not advertise `mcpCapabilities.http: true`.
   */
  async *streamTurn(input: AgyPoolStreamInput): AsyncIterable<AgyPoolStreamEvent> {
    const { options, signal } = input
    const isCompaction = options.purpose === 'compaction'
    const dshSessionId = typeof options.sessionId === 'string' && options.sessionId.length > 0
      ? options.sessionId
      : undefined
    const tools: readonly ToolSchema[] = isCompaction ? [] : (options.tools ?? [])
    const requestedModel = options.model === 'default' ? undefined : options.model
    const requestedReasoning = options.reasoningEffort === undefined ? undefined : String(options.reasoningEffort)
    const agyMode = this.config.agyMode
    const maxPromptBytes = Math.min(this.config.maxPromptBytes, this.config.agyMaxPromptBytes)
    const { tainted, allowNetwork, boundWorkspace } = this.resolveNetworkAndTaint(
      input.turnIsolationScope,
      input.sandboxMode,
      input.allowNetwork,
    )
    const args = this.buildAgyWorkerArgs()
    const partitionKey = this.partitionKeyFor({
      command: input.command,
      args,
      allowNetwork,
      tainted,
      boundWorkspace,
    })

    const systemPromptAppend = buildAgySystemPromptAppend({
      ...(options.system !== undefined ? { system: options.system } : {}),
      tools,
      ...(options.purpose !== undefined ? { purpose: options.purpose } : {}),
      maxBytes: SYSTEM_PROMPT_APPEND_MAX_BYTES,
    })
    const systemPromptDigest = digestSystemPromptAppend(systemPromptAppend)
    const toolsDigest = digestTools(tools)

    let phase: TraexLifecyclePhase = 'initialize'
    let promptSubmissionState: PromptSubmissionState = 'not-submitted'
    let assistantTextObserved = false
    let teardownState: TeardownState = 'not-started'
    let terminalReason: string | undefined
    let reasoningEffortFallback = false
    let latestUsage: AcpUsageSnapshot | undefined
    let promptAt: number | undefined
    let firstTextAt: number | undefined
    let terminalAt: number | undefined
    let activeWorker: WarmAgyWorker | undefined
    let reported = false

    const reportSettled = (): void => {
      if (reported || input.onSettled === undefined) return
      reported = true
      const metrics: Record<string, number> = {}
      const spawnMs = activeWorker?.spawnToFirstProtocolMessageMs
      if (spawnMs !== undefined) metrics.spawnToFirstProtocolMessageMs = spawnMs
      if (promptAt !== undefined && firstTextAt !== undefined) metrics.promptToFirstTextMs = firstTextAt - promptAt
      if (promptAt !== undefined && terminalAt !== undefined) metrics.promptToTerminalMs = terminalAt - promptAt
      const exitInfo = activeWorker?.exitInfo
      const context: ProviderFailureContext = {
        phase,
        promptSubmissionState,
        assistantTextObserved,
        teardownState,
        ...(reasoningEffortFallback ? { reasoningEffortFallback: true as const } : {}),
        ...(terminalReason !== undefined ? { terminalReason } : {}),
        ...(exitInfo !== undefined ? { exitCode: exitInfo.code, signal: exitInfo.signal } : {}),
        ...(Object.keys(metrics).length > 0 ? { metrics: metrics as TraexLifecycleMetrics } : {}),
        ...(latestUsage !== undefined ? { usage: latestUsage } : {}),
      }
      try { input.onSettled(context) } catch {}
    }

    const runWithHeldContinuation = async function* (
      this: AgyNativePool,
      liveSession: LiveAgySession,
      pending: PendingToolTurnState,
      toolMessages: readonly Extract<RequestMessage, { role: 'tool' }>[],
    ): AsyncIterable<AgyPoolStreamEvent> {
      const worker = liveSession.worker
      activeWorker = worker
      promptAt = performance.now()
      phase = 'prompt'
      promptSubmissionState = 'submitted'
      reasoningEffortFallback = pending.reasoningEffortFallback

      // Hydrate tool result contents (including any image blocks) before resolving held HTTP calls.
      const payloads = new Map<string, { content: McpContentBlock[]; isError: boolean }>()
      for (const toolMsg of toolMessages) {
        const blocks: McpContentBlock[] = []
        const imgRefs: ImageAttachmentRef[] = []
        const imgIndices: number[] = []
        for (const block of toolMsg.content) {
          if (block.type === 'text') {
            blocks.push({ type: 'text', text: block.text })
          } else if (block.type === 'image') {
            if (block.offloaded === true || !input.allowImages) {
              blocks.push({
                type: 'text',
                text: `[DSH image attachment omitted: ${block.attachment.mediaType} ${block.attachment.width}x${block.attachment.height}]`,
              })
            } else {
              imgIndices.push(blocks.length)
              imgRefs.push(block.attachment)
              blocks.push({ type: 'text', text: '' })
            }
          }
        }
        if (imgRefs.length > 0) {
          const hydrated = await input.hydrateImages(imgRefs)
          for (let i = 0; i < hydrated.length; i += 1) {
            const img = hydrated[i]!
            blocks[imgIndices[i]!] = { type: 'image', data: img.data, mimeType: img.mimeType }
          }
        }
        if (blocks.length === 0) {
          blocks.push({ type: 'text', text: '' })
        }
        payloads.set(toolMsg.toolCallId, { content: blocks, isError: toolMsg.isError === true })
      }

      // Attach a new consumer to the already in-flight session/prompt.
      liveSession.pendingToolTurn = undefined
      worker.beginTurn()

      const queue = new TurnEventQueue()
      let outputBytes = 0
      const emittedBlocks: ContentBlock[] = []
      let currentText = ''
      let textBlockIndex: number | undefined
      let nextBlockIndex = 0
      let protocolViolation: TraexAcpError | undefined

      const triggerViolation = (reason: string): void => {
        if (protocolViolation !== undefined) return
        protocolViolation = new TraexAcpError('protocol', `${failureMessage('protocol', 'agy')} (${reason})`)
        queue.push({ kind: 'error', error: protocolViolation })
      }

      worker.setSessionHandler(liveSession.acpSessionId, {
        allowMcpTools: liveSession.allowedToolNames.size > 0,
        allowedToolNames: liveSession.allowedToolNames,
        suppressUpdates: () => false,
        onTextChunk: text => {
          outputBytes += Buffer.byteLength(text, 'utf8')
          if (outputBytes > this.config.maxOutputBytes) {
            queue.push({ kind: 'error', error: new TraexAcpError('output-limit', failureMessage('output-limit', 'agy')) })
            return
          }
          queue.push({ kind: 'text', text })
        },
        onUsage: usage => {
          latestUsage = usage
          pending.latestUsage = usage
        },
        onViolation: triggerViolation,
      })

      liveSession.mcpSlot?.setHandlers({
        onToolCall: call => queue.push({ kind: 'tool-call', call }),
        onViolation: triggerViolation,
      })

      const offFatal = worker.onFatal(error => queue.push({ kind: 'error', error }))
      const onAbort = (): void => queue.push({ kind: 'error', error: new TraexAcpError('abort', failureMessage('abort', 'agy')) })
      signal.addEventListener('abort', onAbort, { once: true })
      const timer = setTimeout(() => {
        queue.push({ kind: 'error', error: new TraexAcpError('timeout', failureMessage('timeout', 'agy')) })
      }, this.config.timeoutMs)
      timer.unref?.()

      const wireInFlight = (): void => {
        if (pending.settled) {
          if (pending.promptError !== undefined) {
            queue.push({ kind: 'error', error: normalizeFailure(pending.promptError, 'agy') })
          } else if (pending.promptResponse !== undefined) {
            queue.push({ kind: 'prompt-done', response: pending.promptResponse })
          }
          return
        }
        void pending.inFlightPrompt.then(
          response => queue.push({ kind: 'prompt-done', response }),
          error => queue.push({ kind: 'error', error: normalizeFailure(error, 'agy') }),
        )
      }
      wireInFlight()

      // Resolve all held HTTP tool calls now that handlers are armed!
      let allResolved = true
      for (const [callId, held] of pending.heldCalls.entries()) {
        const payload = payloads.get(callId)
        if (payload === undefined || !held.resolveResult(payload.content, payload.isError)) {
          allResolved = false
        }
      }
      if (!allResolved) {
        offFatal()
        clearTimeout(timer)
        signal.removeEventListener('abort', onAbort)
        liveSession.mcpSlot?.setHandlers(undefined)
        worker.setSessionHandler(liveSession.acpSessionId, undefined)
        worker.endTurn()
        await this.discardLiveSession(liveSession.dshSessionId, true)
        throw new TraexAcpError('process', failureMessage('process', 'agy'))
      }

      let finishedCleanly = false
      let handedOffToNextToolStep = false
      try {
        while (true) {
          const item = await queue.next()
          if (item === undefined) break

          if (item.kind === 'error') {
            throw item.error
          }

          if (item.kind === 'text') {
            if (textBlockIndex === undefined) {
              textBlockIndex = nextBlockIndex
              nextBlockIndex += 1
              yield { kind: 'chunk', chunk: { type: 'block-start', index: textBlockIndex, blockType: 'text' } }
            }
            assistantTextObserved = true
            firstTextAt ??= performance.now()
            if (phase === 'prompt') phase = 'stream'
            currentText += item.text
            yield { kind: 'chunk', chunk: { type: 'text-delta', index: textBlockIndex, text: item.text } }
            continue
          }

          if (item.kind === 'tool-call') {
            // Brief micro-batch window to collect concurrent MCP calls if any arrive together.
            const batch: HeldMcpToolCall[] = [item.call]
            await new Promise<void>(resolve => {
              const t = setTimeout(resolve, TOOL_CALL_BATCH_WINDOW_MS)
              t.unref?.()
            })
            while (true) {
              const extra = queue.shiftImmediate()
              if (extra === undefined) break
              if (extra.kind === 'tool-call') {
                batch.push(extra.call)
              } else if (extra.kind === 'error') {
                for (const h of batch) h.abort('Turn errored')
                throw extra.error
              } else {
                queue.push(extra)
                break
              }
            }

            if (textBlockIndex !== undefined) {
              const textBlock: ContentBlock = { type: 'text', text: currentText }
              emittedBlocks.push(textBlock)
              yield { kind: 'chunk', chunk: { type: 'block-end', index: textBlockIndex, block: textBlock } }
              textBlockIndex = undefined
              currentText = ''
            }

            const nextHeldMap = new Map<string, HeldMcpToolCall>()
            for (const heldCall of batch) {
              const idx = nextBlockIndex
              nextBlockIndex += 1
              nextHeldMap.set(heldCall.id, heldCall)
              const toolBlock: ContentBlock = {
                type: 'tool-call',
                id: heldCall.id,
                name: heldCall.toolName,
                arguments: heldCall.argumentsJson,
              }
              emittedBlocks.push(toolBlock)
              yield { kind: 'chunk', chunk: { type: 'block-start', index: idx, blockType: 'tool-call' } }
              yield {
                kind: 'chunk',
                chunk: {
                  type: 'tool-call-delta',
                  index: idx,
                  id: heldCall.id,
                  name: heldCall.toolName,
                  argumentsDelta: heldCall.argumentsJson,
                },
              }
              yield { kind: 'chunk', chunk: { type: 'block-end', index: idx, block: toolBlock } }
            }

            phase = 'terminal'
            terminalAt = performance.now()
            terminalReason = 'tool_calls'
            teardownState = 'completed'
            liveSession.lastUsedAt = Date.now()
            pending.prefixBeforeAssistantDigests = options.messages.map(digestMessage)
            pending.assistantDigest = digestAssistantBlocks(emittedBlocks)
            pending.heldCalls = nextHeldMap
            pending.latestUsage = latestUsage
            pending.reasoningEffortFallback = reasoningEffortFallback
            liveSession.pendingToolTurn = pending
            handedOffToNextToolStep = true
            finishedCleanly = true
            yield { kind: 'chunk', chunk: { type: 'finish', reason: { kind: 'tool-calls' } } }
            return
          }

          if (item.kind === 'prompt-done') {
            const response = item.response
            phase = 'terminal'
            terminalAt = performance.now()
            terminalReason = response.stopReason
            const respUsage = snapshotUsage(response.usage)
            if (respUsage !== undefined) latestUsage = respUsage
            if (response.stopReason === 'refusal') {
              throw new TraexAcpError('refusal', failureMessage('refusal', 'agy'))
            }
            if (response.stopReason === 'cancelled') {
              throw new TraexAcpError('abort', failureMessage('abort', 'agy'))
            }
            if (!['end_turn', 'max_tokens', 'max_turn_requests'].includes(response.stopReason)) {
              throw new TraexAcpError('protocol', failureMessage('protocol', 'agy'))
            }
            if (textBlockIndex === undefined && emittedBlocks.length === 0) {
              throw new TraexAcpError('protocol', failureMessage('protocol', 'agy'))
            }
            if (textBlockIndex !== undefined) {
              const textBlock: ContentBlock = { type: 'text', text: currentText }
              emittedBlocks.push(textBlock)
              yield { kind: 'chunk', chunk: { type: 'block-end', index: textBlockIndex, block: textBlock } }
              textBlockIndex = undefined
              currentText = ''
            }
            const stopReason = response.stopReason as TraexSuccessfulStopReason
            teardownState = 'completed'
            liveSession.lastUsedAt = Date.now()
            liveSession.committedDigests = [
              ...options.messages.map(digestMessage),
              digestAssistantBlocks(emittedBlocks),
            ]
            finishedCleanly = true
            yield {
              kind: 'chunk',
              chunk: {
                type: 'finish',
                reason: stopReason === 'end_turn' ? { kind: 'stop' } : { kind: 'max-tokens' },
              },
            }
            return
          }
        }
      } catch (error) {
        const normalized = normalizeFailure(error, 'agy')
        await this.discardLiveSession(liveSession.dshSessionId, true)
        if (normalized.failure === 'protocol' || normalized.failure === 'process') {
          await this.evictWorker(worker)
        }
        teardownState = 'completed'
        throw normalized
      } finally {
        offFatal()
        clearTimeout(timer)
        signal.removeEventListener('abort', onAbort)
        liveSession.mcpSlot?.setHandlers(undefined)
        worker.setSessionHandler(liveSession.acpSessionId, undefined)
        worker.endTurn()
        if (!finishedCleanly && !handedOffToNextToolStep) {
          // Consumer broke out early; clean up the in-flight ACP session.
          await this.discardLiveSession(liveSession.dshSessionId, true)
        }
      }
    }

    try {
      // Path 1: Check for an eligible Held-HTTP-Response tool continuation!
      if (!isCompaction && dshSessionId !== undefined) {
        const existing = this.liveSessions.get(dshSessionId)
        if (
          existing !== undefined
          && existing.pendingToolTurn !== undefined
          && existing.worker.isAlive
          && existing.partitionKey === partitionKey
          && existing.cwd === input.cwd
          && existing.model === requestedModel
          && existing.reasoningEffort === requestedReasoning
          && existing.agyMode === agyMode
          && existing.systemPromptDigest === systemPromptDigest
          && existing.toolsDigest === toolsDigest
        ) {
          const pending = existing.pendingToolTurn
          const allHeldAlive = pending.heldCalls.size > 0
            && [...pending.heldCalls.values()].every(h => !h.aborted)
          const prefixCount = pending.prefixBeforeAssistantDigests.length
          const hasMatchingPrefix = allHeldAlive
            && options.messages.length === prefixCount + 1 + pending.heldCalls.size
            && messagesPrefixMatches(options.messages, pending.prefixBeforeAssistantDigests)
            && digestMessage(options.messages[prefixCount]!) === pending.assistantDigest

          if (hasMatchingPrefix) {
            const trailing = options.messages.slice(prefixCount + 1)
            const matchedTools: Extract<RequestMessage, { role: 'tool' }>[] = []
            const seenIds = new Set<string>()
            let exactToolMatch = true
            for (const msg of trailing) {
              if (msg.role !== 'tool' || !pending.heldCalls.has(msg.toolCallId) || seenIds.has(msg.toolCallId)) {
                exactToolMatch = false
                break
              }
              seenIds.add(msg.toolCallId)
              matchedTools.push(msg)
            }
            if (exactToolMatch && seenIds.size === pending.heldCalls.size) {
              yield* runWithHeldContinuation.call(this, existing, pending, matchedTools)
              return
            }
          }
          // Messages diverged (e.g. steer injection, aborted HTTP call, compaction, etc.) — reset cleanly.
          await this.discardLiveSession(dshSessionId, true)
        }
      }

      // Paths 2, 3, 4 (with 1x transparent pre-submission retry if a cached warm worker died).
      let preSubmitAttempt = 0
      while (true) {
        preSubmitAttempt += 1
        phase = 'initialize'
        const worker = await this.acquireWorker({
          partitionKey,
          command: input.command,
          args,
          workspaceCwd: input.cwd,
          extraEnvNames: this.config.extraEnvNames,
          ...(dshSessionId !== undefined ? { sessionId: dshSessionId } : {}),
          ...(input.turnIsolationScope !== undefined ? { turnIsolationScope: input.turnIsolationScope } : {}),
          ...(input.sandboxMode !== undefined ? { sandboxMode: input.sandboxMode } : {}),
          allowNetwork,
          ...(input.onDiagnostic !== undefined ? { onDiagnostic: input.onDiagnostic } : {}),
        }, signal, this.config.timeoutMs)
        activeWorker = worker

        // Older `agy` binary lacking HTTP MCP capability: transparently fall back to legacy bridge
        // BEFORE submitting any prompt!
        if (!worker.capabilities.supportsHttpMcp) {
          if (this.config.agyPoolMaxProcesses === 0) {
            await this.evictWorker(worker)
          }
          yield { kind: 'fallback-legacy' }
          return
        }

        worker.beginTurn()
        let workerTurnEnded = false
        const endWorkerTurnOnce = (): void => {
          if (workerTurnEnded) return
          workerTurnEnded = true
          worker.endTurn()
        }
        let disposableSessionId: string | undefined
        let disposableMcpSlot: McpSessionSlot | undefined
        let sessionForTurn: LiveAgySession | undefined
        let turnSucceeded = false
        let handedOff = false
        let caughtError = false

        try {
          let acpSessionId: string
          let mcpSlot: McpSessionSlot | undefined
          let promptMode: 'initial' | 'incremental' = 'initial'
          let incrementalFromIndex = 0
          let allowedToolNames: ReadonlySet<string> = new Set(tools.map(t => t.name))

          // Path 2: Live in-memory incremental session reuse!
          const existingLive = !isCompaction && dshSessionId !== undefined
            ? this.liveSessions.get(dshSessionId)
            : undefined

          if (
            existingLive !== undefined
            && existingLive.pendingToolTurn === undefined
            && existingLive.worker === worker
            && existingLive.partitionKey === partitionKey
            && existingLive.cwd === input.cwd
            && existingLive.model === requestedModel
            && existingLive.reasoningEffort === requestedReasoning
            && existingLive.agyMode === agyMode
            && existingLive.systemPromptDigest === systemPromptDigest
            && existingLive.toolsDigest === toolsDigest
            && messagesPrefixMatches(options.messages, existingLive.committedDigests)
            && options.messages.length > existingLive.committedDigests.length
          ) {
            sessionForTurn = existingLive
            acpSessionId = existingLive.acpSessionId
            mcpSlot = existingLive.mcpSlot
            allowedToolNames = existingLive.allowedToolNames
            promptMode = 'incremental'
            incrementalFromIndex = existingLive.committedDigests.length
          } else {
            if (!isCompaction && dshSessionId !== undefined && existingLive !== undefined) {
              await this.discardLiveSession(dshSessionId, true)
            }

            // Path 3: Attempt `session/load` if a dormant session matches after idle worker recycle.
            let loadedFromDormant = false
            const dormant = !isCompaction && dshSessionId !== undefined
              ? this.dormantSessions.get(dshSessionId)
              : undefined
            if (
              dormant !== undefined
              && worker.capabilities.supportsLoadSession
              && dormant.partitionKey === partitionKey
              && dormant.cwd === input.cwd
              && dormant.model === requestedModel
              && dormant.reasoningEffort === requestedReasoning
              && dormant.agyMode === agyMode
              && dormant.systemPromptDigest === systemPromptDigest
              && dormant.toolsDigest === toolsDigest
              && messagesPrefixMatches(options.messages, dormant.committedDigests)
              && options.messages.length > dormant.committedDigests.length
            ) {
              this.dormantSessions.delete(dshSessionId!)
              const tempSlot = tools.length > 0 ? await this.mcpServer.registerSlot(tools) : undefined
              const mcpServers = tempSlot !== undefined
                ? [{ type: 'http' as const, name: AGY_DSH_MCP_SERVER_NAME, url: tempSlot.url, headers: [...tempSlot.headers] }]
                : []
              // Suppress replayed historical `session/update` notifications while `session/load` runs.
              worker.setSessionHandler(dormant.acpSessionId, {
                allowMcpTools: false,
                allowedToolNames: new Set(),
                suppressUpdates: () => true,
                onTextChunk: () => {},
                onUsage: () => {},
                onViolation: () => {},
              })
              try {
                phase = 'new-session'
                const loaded = await worker.awaitRpc(
                  worker.client.loadSession({
                    sessionId: dormant.acpSessionId,
                    cwd: input.cwd,
                    mcpServers,
                  }),
                  signal,
                  this.config.timeoutMs,
                )
                worker.registerSession(dormant.acpSessionId)
                if (loaded.configOptions !== undefined && loaded.configOptions !== null && loaded.configOptions.length > 0) {
                  const applied = await this.applySessionConfigOptions(
                    worker,
                    dormant.acpSessionId,
                    loaded.configOptions,
                    requestedModel,
                    requestedReasoning,
                    agyMode,
                    signal,
                    input.onCatalogObserved,
                  )
                  if (applied.reasoningEffortFallback) reasoningEffortFallback = true
                }
                acpSessionId = dormant.acpSessionId
                mcpSlot = tempSlot
                allowedToolNames = tempSlot?.allowedToolNames ?? new Set()
                promptMode = 'incremental'
                incrementalFromIndex = dormant.committedDigests.length
                loadedFromDormant = true
                sessionForTurn = {
                  dshSessionId: dshSessionId!,
                  partitionKey,
                  worker,
                  acpSessionId,
                  mcpSlot,
                  cwd: input.cwd,
                  model: requestedModel,
                  reasoningEffort: requestedReasoning,
                  agyMode,
                  systemPromptDigest,
                  toolsDigest,
                  allowedToolNames,
                  committedDigests: [...dormant.committedDigests],
                  pendingToolTurn: undefined,
                  lastUsedAt: Date.now(),
                }
                this.liveSessions.set(dshSessionId!, sessionForTurn)
              } catch {
                // `session/load` failed (e.g. session purged); cleanly fall back to fresh `session/new`.
                worker.setSessionHandler(dormant.acpSessionId, undefined)
                worker.unregisterSession(dormant.acpSessionId)
                tempSlot?.dispose()
              }
            }

            // Path 4: Fresh `session/new` (28ms on warm worker!).
            if (!loadedFromDormant) {
              await this.evictOldestIdleSessionOnWorker(worker)
              const slot = tools.length > 0 ? await this.mcpServer.registerSlot(tools) : undefined
              disposableMcpSlot = slot
              const mcpServers = slot !== undefined
                ? [{ type: 'http' as const, name: AGY_DSH_MCP_SERVER_NAME, url: slot.url, headers: [...slot.headers] }]
                : []
              phase = 'new-session'
              const created = await worker.awaitRpc(
                worker.client.newSession({
                  cwd: input.cwd,
                  mcpServers,
                  ...(worker.capabilities.supportsSystemPromptAppend
                    ? { _meta: { antigravity: { systemPrompt: { append: systemPromptAppend } } } }
                    : {}),
                }),
                signal,
                this.config.timeoutMs,
              )
              if (created.sessionId.length === 0) {
                throw new TraexAcpError('protocol', failureMessage('protocol', 'agy'))
              }
              acpSessionId = created.sessionId
              disposableSessionId = acpSessionId
              worker.registerSession(acpSessionId)

              phase = 'model-catalog'
              const applied = await this.applySessionConfigOptions(
                worker,
                acpSessionId,
                created.configOptions,
                requestedModel,
                requestedReasoning,
                agyMode,
                signal,
                input.onCatalogObserved,
              )
              if (applied.reasoningEffortFallback) reasoningEffortFallback = true

              mcpSlot = slot
              allowedToolNames = slot?.allowedToolNames ?? new Set()
              promptMode = 'initial'
              incrementalFromIndex = 0

              if (!isCompaction && dshSessionId !== undefined && this.config.agyPoolMaxProcesses > 0) {
                sessionForTurn = {
                  dshSessionId,
                  partitionKey,
                  worker,
                  acpSessionId,
                  mcpSlot,
                  cwd: input.cwd,
                  model: requestedModel,
                  reasoningEffort: requestedReasoning,
                  agyMode,
                  systemPromptDigest,
                  toolsDigest,
                  allowedToolNames,
                  committedDigests: [],
                  pendingToolTurn: undefined,
                  lastUsedAt: Date.now(),
                }
                this.liveSessions.set(dshSessionId, sessionForTurn)
                disposableSessionId = undefined
                disposableMcpSlot = undefined
              }
            }
          }

          // Build prompt & hydrate images BEFORE submitting `session/prompt`.
          const built = buildAgyNativePrompt(options, promptMode, incrementalFromIndex, maxPromptBytes, {
            allowImages: input.allowImages,
            maxRequestImageBytes: this.config.maxRequestImageBytes,
            ...(!worker.capabilities.supportsSystemPromptAppend ? { inlineSystemPrompt: systemPromptAppend } : {}),
          })
          if (built.imageRefs.length > 0 && worker.capabilities.supportsImages !== true) {
            throw new TraexAcpError('image-unsupported', failureMessage('image-unsupported', 'agy'))
          }
          const hydratedImages = built.imageRefs.length === 0
            ? []
            : await input.hydrateImages(built.imageRefs)

          // Arm turn handlers before submitting `session/prompt`.
          const queue = new TurnEventQueue()
          let outputBytes = 0
          const emittedBlocks: ContentBlock[] = []
          let currentText = ''
          let textBlockIndex: number | undefined
          let nextBlockIndex = 0
          let protocolViolation: TraexAcpError | undefined

          const triggerViolation = (reason: string): void => {
            if (protocolViolation !== undefined) return
            protocolViolation = new TraexAcpError('protocol', `${failureMessage('protocol', 'agy')} (${reason})`)
            queue.push({ kind: 'error', error: protocolViolation })
          }

          worker.setSessionHandler(acpSessionId!, {
            allowMcpTools: !isCompaction && allowedToolNames.size > 0,
            allowedToolNames,
            suppressUpdates: () => false,
            onTextChunk: text => {
              outputBytes += Buffer.byteLength(text, 'utf8')
              if (outputBytes > this.config.maxOutputBytes) {
                queue.push({ kind: 'error', error: new TraexAcpError('output-limit', failureMessage('output-limit', 'agy')) })
                return
              }
              queue.push({ kind: 'text', text })
            },
            onUsage: usage => { latestUsage = usage },
            onViolation: triggerViolation,
          })

          mcpSlot?.setHandlers({
            onToolCall: call => queue.push({ kind: 'tool-call', call }),
            onViolation: triggerViolation,
          })

          const offFatal = worker.onFatal(error => queue.push({ kind: 'error', error }))
          const onAbort = (): void => queue.push({ kind: 'error', error: new TraexAcpError('abort', failureMessage('abort', 'agy')) })
          signal.addEventListener('abort', onAbort, { once: true })
          const timer = setTimeout(() => {
            queue.push({ kind: 'error', error: new TraexAcpError('timeout', failureMessage('timeout', 'agy')) })
          }, this.config.timeoutMs)
          timer.unref?.()

          // Submit `session/prompt` (from this point replay is never safe).
          phase = 'prompt'
          promptSubmissionState = 'submitted'
          promptAt = performance.now()
          const inFlightPrompt = worker.client.prompt({
            sessionId: acpSessionId!,
            prompt: [
              { type: 'text', text: built.prompt },
              ...hydratedImages.map(image => ({
                type: 'image' as const,
                mimeType: image.mimeType,
                data: image.data,
              })),
            ],
          })

          const pendingTracker: PendingToolTurnState = {
            prefixBeforeAssistantDigests: [],
            assistantDigest: '',
            heldCalls: new Map(),
            inFlightPrompt,
            promptAt,
            settled: false,
            promptResponse: undefined,
            promptError: undefined,
            latestUsage: undefined,
            reasoningEffortFallback,
          }

          void inFlightPrompt.then(
            response => {
              pendingTracker.settled = true
              pendingTracker.promptResponse = response
              queue.push({ kind: 'prompt-done', response })
            },
            error => {
              pendingTracker.settled = true
              pendingTracker.promptError = error
              queue.push({ kind: 'error', error: normalizeFailure(error, 'agy') })
            },
          )

          try {
            while (true) {
              const item = await queue.next()
              if (item === undefined) break

              if (item.kind === 'error') {
                throw item.error
              }

              if (item.kind === 'text') {
                if (textBlockIndex === undefined) {
                  textBlockIndex = nextBlockIndex
                  nextBlockIndex += 1
                  yield { kind: 'chunk', chunk: { type: 'block-start', index: textBlockIndex, blockType: 'text' } }
                }
                assistantTextObserved = true
                firstTextAt ??= performance.now()
                if (phase === 'prompt') phase = 'stream'
                currentText += item.text
                yield { kind: 'chunk', chunk: { type: 'text-delta', index: textBlockIndex, text: item.text } }
                continue
              }

              if (item.kind === 'tool-call') {
                const batch: HeldMcpToolCall[] = [item.call]
                await new Promise<void>(resolve => {
                  const t = setTimeout(resolve, TOOL_CALL_BATCH_WINDOW_MS)
                  t.unref?.()
                })
                while (true) {
                  const extra = queue.shiftImmediate()
                  if (extra === undefined) break
                  if (extra.kind === 'tool-call') {
                    batch.push(extra.call)
                  } else if (extra.kind === 'error') {
                    for (const h of batch) h.abort('Turn errored')
                    throw extra.error
                  } else {
                    queue.push(extra)
                    break
                  }
                }

                if (textBlockIndex !== undefined) {
                  const textBlock: ContentBlock = { type: 'text', text: currentText }
                  emittedBlocks.push(textBlock)
                  yield { kind: 'chunk', chunk: { type: 'block-end', index: textBlockIndex, block: textBlock } }
                  textBlockIndex = undefined
                  currentText = ''
                }

                const heldMap = new Map<string, HeldMcpToolCall>()
                for (const heldCall of batch) {
                  const idx = nextBlockIndex
                  nextBlockIndex += 1
                  heldMap.set(heldCall.id, heldCall)
                  const toolBlock: ContentBlock = {
                    type: 'tool-call',
                    id: heldCall.id,
                    name: heldCall.toolName,
                    arguments: heldCall.argumentsJson,
                  }
                  emittedBlocks.push(toolBlock)
                  yield { kind: 'chunk', chunk: { type: 'block-start', index: idx, blockType: 'tool-call' } }
                  yield {
                    kind: 'chunk',
                    chunk: {
                      type: 'tool-call-delta',
                      index: idx,
                      id: heldCall.id,
                      name: heldCall.toolName,
                      argumentsDelta: heldCall.argumentsJson,
                    },
                  }
                  yield { kind: 'chunk', chunk: { type: 'block-end', index: idx, block: toolBlock } }
                }

                phase = 'terminal'
                terminalAt = performance.now()
                terminalReason = 'tool_calls'
                teardownState = 'completed'

                if (sessionForTurn !== undefined) {
                  sessionForTurn.lastUsedAt = Date.now()
                  pendingTracker.prefixBeforeAssistantDigests = options.messages.map(digestMessage)
                  pendingTracker.assistantDigest = digestAssistantBlocks(emittedBlocks)
                  pendingTracker.heldCalls = heldMap
                  pendingTracker.latestUsage = latestUsage
                  pendingTracker.reasoningEffortFallback = reasoningEffortFallback
                  sessionForTurn.pendingToolTurn = pendingTracker
                  handedOff = true
                } else {
                  // Unpooled (`agyPoolMaxProcesses === 0` or no sessionId): abort held calls & cancel turn
                  // after yielding the tool-call blocks; next step starts fresh with tool results.
                  for (const h of heldMap.values()) h.abort('Unpooled turn handed off to DSH')
                  await worker.cancelAndCloseSession(acpSessionId!, true)
                  disposableSessionId = undefined
                  disposableMcpSlot?.dispose()
                  disposableMcpSlot = undefined
                }
                turnSucceeded = true
                yield { kind: 'chunk', chunk: { type: 'finish', reason: { kind: 'tool-calls' } } }
                return
              }

              if (item.kind === 'prompt-done') {
                const response = item.response
                phase = 'terminal'
                terminalAt = performance.now()
                terminalReason = response.stopReason
                const respUsage = snapshotUsage(response.usage)
                if (respUsage !== undefined) latestUsage = respUsage
                if (response.stopReason === 'refusal') {
                  throw new TraexAcpError('refusal', failureMessage('refusal', 'agy'))
                }
                if (response.stopReason === 'cancelled') {
                  throw new TraexAcpError('abort', failureMessage('abort', 'agy'))
                }
                if (!['end_turn', 'max_tokens', 'max_turn_requests'].includes(response.stopReason)) {
                  throw new TraexAcpError('protocol', failureMessage('protocol', 'agy'))
                }
                if (textBlockIndex === undefined && emittedBlocks.length === 0) {
                  throw new TraexAcpError('protocol', failureMessage('protocol', 'agy'))
                }
                if (textBlockIndex !== undefined) {
                  const textBlock: ContentBlock = { type: 'text', text: currentText }
                  emittedBlocks.push(textBlock)
                  yield { kind: 'chunk', chunk: { type: 'block-end', index: textBlockIndex, block: textBlock } }
                  textBlockIndex = undefined
                  currentText = ''
                }

                const stopReason = response.stopReason as TraexSuccessfulStopReason
                if (sessionForTurn !== undefined) {
                  sessionForTurn.lastUsedAt = Date.now()
                  sessionForTurn.committedDigests = [
                    ...options.messages.map(digestMessage),
                    digestAssistantBlocks(emittedBlocks),
                  ]
                } else if (disposableSessionId !== undefined) {
                  await worker.cancelAndCloseSession(disposableSessionId, false)
                  disposableSessionId = undefined
                }
                disposableMcpSlot?.dispose()
                disposableMcpSlot = undefined
                teardownState = 'completed'
                turnSucceeded = true
                yield {
                  kind: 'chunk',
                  chunk: {
                    type: 'finish',
                    reason: stopReason === 'end_turn' ? { kind: 'stop' } : { kind: 'max-tokens' },
                  },
                }
                return
              }
            }
          } finally {
            offFatal()
            clearTimeout(timer)
            signal.removeEventListener('abort', onAbort)
            mcpSlot?.setHandlers(undefined)
            worker.setSessionHandler(acpSessionId!, undefined)
          }
        } catch (error) {
          caughtError = true
          if (disposableSessionId !== undefined) {
            await worker.cancelAndCloseSession(disposableSessionId, true)
            disposableSessionId = undefined
          }
          disposableMcpSlot?.dispose()
          disposableMcpSlot = undefined

          if (sessionForTurn !== undefined) {
            await this.discardLiveSession(sessionForTurn.dshSessionId, true)
          }

          endWorkerTurnOnce()

          const normalized = error instanceof TraexAcpError
            ? error
            : (error instanceof RequestError ? normalizeFailure(error, 'agy') : undefined)

          // Pre-submission dead warm worker: evict & transparently retry ONCE!
          const isPreSubmitProcessFailure =
            promptSubmissionState === 'not-submitted'
            && preSubmitAttempt === 1
            && !signal.aborted
            && normalized?.failure === 'process'
          if (isPreSubmitProcessFailure) {
            await this.evictWorker(worker)
            continue
          }

          if (normalized !== undefined && (normalized.failure === 'process' || normalized.failure === 'protocol')) {
            await this.evictWorker(worker)
          } else if (this.config.agyPoolMaxProcesses === 0) {
            await this.evictWorker(worker)
          }
          teardownState = 'completed'
          throw normalized ?? error
        } finally {
          if (turnSucceeded) {
            endWorkerTurnOnce()
            if (this.config.agyPoolMaxProcesses === 0 && !handedOff) {
              await this.evictWorker(worker)
            }
          } else if (!caughtError && !handedOff) {
            // Consumer aborted/returned mid-stream before normal completion.
            if (sessionForTurn !== undefined) {
              await this.discardLiveSession(sessionForTurn.dshSessionId, true)
            } else if (disposableSessionId !== undefined) {
              await worker.cancelAndCloseSession(disposableSessionId, true)
            }
            disposableMcpSlot?.dispose()
            endWorkerTurnOnce()
          }
        }
      }
    } finally {
      reportSettled()
    }
  }

  private async applySessionConfigOptions(
    worker: WarmAgyWorker,
    acpSessionId: string,
    initialConfigOptions: readonly SessionConfigOption[] | null | undefined,
    requestedModel: string | undefined,
    requestedReasoning: string | undefined,
    agyMode: AgySessionMode,
    signal: AbortSignal,
    onCatalogObserved?: (observation: CatalogObservation) => void,
  ): Promise<{ readonly reasoningEffortFallback: boolean }> {
    const initialModelOption = validateModelCatalog(initialConfigOptions)
    let activeModelOption = initialModelOption
    let activeConfigOptions = initialConfigOptions
    let reasoningEffortFallback = false

    if (requestedModel !== undefined) {
      if (!selectValues(initialModelOption).includes(requestedModel)) {
        throw new TraexAcpError('model', failureMessage('model', 'agy'))
      }
      if (activeModelOption.currentValue !== requestedModel) {
        const updated = await worker.awaitRpc(
          worker.client.setSessionConfigOption({
            sessionId: acpSessionId,
            configId: initialModelOption.id,
            value: requestedModel,
          }),
          signal,
          this.config.timeoutMs,
        )
        activeModelOption = validateModelCatalog(updated.configOptions)
        activeConfigOptions = updated.configOptions
        if (activeModelOption.id !== initialModelOption.id || activeModelOption.currentValue !== requestedModel) {
          throw new TraexAcpError('protocol', failureMessage('protocol', 'agy'))
        }
      }
    }

    if (requestedReasoning !== undefined) {
      const reasoningOption = validateReasoningCatalog(activeConfigOptions)
      if (reasoningOption === undefined || !selectValues(reasoningOption).includes(requestedReasoning)) {
        reasoningEffortFallback = true
      } else if (reasoningOption.currentValue !== requestedReasoning) {
        const updated = await worker.awaitRpc(
          worker.client.setSessionConfigOption({
            sessionId: acpSessionId,
            configId: reasoningOption.id,
            value: requestedReasoning,
          }),
          signal,
          this.config.timeoutMs,
        )
        activeModelOption = validateModelCatalog(updated.configOptions)
        activeConfigOptions = updated.configOptions
        const selectedReasoning = validateReasoningCatalog(activeConfigOptions)
        if (activeModelOption.currentValue !== (requestedModel ?? initialModelOption.currentValue)
          || selectedReasoning?.id !== reasoningOption.id
          || selectedReasoning.currentValue !== requestedReasoning) {
          throw new TraexAcpError('protocol', failureMessage('protocol', 'agy'))
        }
      }
    }

    if (agyMode !== 'default') {
      const modeOption = validateModeCatalog(activeConfigOptions)
      if (modeOption === undefined || !selectValues(modeOption).includes(agyMode)) {
        throw new TraexAcpError('protocol', failureMessage('protocol', 'agy'))
      }
      if (modeOption.currentValue !== agyMode) {
        const updated = await worker.awaitRpc(
          worker.client.setSessionConfigOption({
            sessionId: acpSessionId,
            configId: modeOption.id,
            value: agyMode,
          }),
          signal,
          this.config.timeoutMs,
        )
        activeModelOption = validateModelCatalog(updated.configOptions)
        activeConfigOptions = updated.configOptions
        const selectedMode = validateModeCatalog(activeConfigOptions)
        if (activeModelOption.currentValue !== (requestedModel ?? initialModelOption.currentValue)
          || selectedMode?.id !== modeOption.id
          || selectedMode.currentValue !== agyMode) {
          throw new TraexAcpError('protocol', failureMessage('protocol', 'agy'))
        }
      }
    }

    const activeReasoning = validateReasoningCatalog(activeConfigOptions)
    if (onCatalogObserved !== undefined) {
      try {
        onCatalogObserved(buildCatalogObservation(
          activeModelOption,
          activeReasoning === undefined
            ? new Map()
            : new Map([[activeModelOption.currentValue, catalogReasoning(activeReasoning)]]),
          false,
          activeModelOption.currentValue,
          worker.capabilities.supportsImages,
        ))
      } catch {}
    }

    return { reasoningEffortFallback }
  }

  private async drainPool(): Promise<void> {
    for (const [dshSessionId] of Array.from(this.liveSessions.entries())) {
      await this.discardLiveSession(dshSessionId, true)
    }
    this.dormantSessions.clear()
    await Promise.all([...this.workers].map(w => this.evictWorker(w)))
  }

  /** Synchronously trigger shutdown (for Cordis synchronous disposers). */
  shutdown(): void {
    void this.shutdownAsync()
  }

  /** Awaitable full teardown of every warm worker, loopback MCP server, timer, and agent directory. */
  async shutdownAsync(): Promise<void> {
    this.shutdownRequested = true
    if (this.idleSweepTimer !== undefined) {
      clearInterval(this.idleSweepTimer)
      this.idleSweepTimer = undefined
    }
    await this.drainPool()
    await this.mcpServer.shutdown()
    this.agentDir?.cleanup()
    this.agentDir = undefined
  }
}
