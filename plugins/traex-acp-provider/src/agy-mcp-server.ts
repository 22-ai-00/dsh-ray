import { randomBytes, randomUUID, timingSafeEqual } from 'node:crypto'
import { createServer, type IncomingMessage, type Server, type ServerResponse } from 'node:http'
import { ToolCallId, type ToolSchema } from '@deepseek-ai/dsh-llm'
import { version } from './version.js'

export const AGY_DSH_MCP_SERVER_NAME = 'dsh' as const

export type McpContentBlock =
  | { readonly type: 'text'; readonly text: string }
  | { readonly type: 'image'; readonly data: string; readonly mimeType: string }

export interface HeldMcpToolCall {
  readonly id: ToolCallId
  readonly toolName: string
  readonly argumentsJson: string
  readonly aborted: boolean
  resolveResult(content: readonly McpContentBlock[], isError?: boolean): boolean
  abort(message?: string): void
  onAbort(listener: () => void): () => void
}

export interface McpSlotHandlers {
  readonly onToolCall: (call: HeldMcpToolCall) => void
  readonly onViolation: (reason: string) => void
}

export interface McpSessionSlot {
  readonly routeId: string
  readonly url: string
  readonly headers: readonly [{ readonly name: 'Authorization'; readonly value: string }]
  readonly allowedToolNames: ReadonlySet<string>
  updateTools(tools: readonly ToolSchema[]): void
  setHandlers(handlers: McpSlotHandlers | undefined): void
  abortAllHeld(message?: string): void
  dispose(): void
}

export interface AgyLoopbackMcpServerOptions {
  readonly maxBodyBytes?: number
}

interface McpToolDefinition {
  readonly name: string
  readonly description: string
  readonly inputSchema: Record<string, unknown>
}

interface InternalHeldCall extends HeldMcpToolCall {
  markAbortedFromSocket(): void
}

interface InternalSlot {
  readonly routeId: string
  readonly secret: string
  tools: McpToolDefinition[]
  allowedToolNames: Set<string>
  handlers: McpSlotHandlers | undefined
  readonly heldCalls: Set<InternalHeldCall>
  disposed: boolean
}

const DEFAULT_MAX_BODY_BYTES = 2 * 1024 * 1024
const NON_STRUCTURAL_SCHEMA_KEYS = new Set(['$schema', '$id', '$comment', 'title', 'examples'])

function isPlainObject(value: unknown): value is Record<string, unknown> {
  return value !== null && typeof value === 'object' && !Array.isArray(value)
}

function sanitizeSchemaNode(node: unknown): unknown {
  if (Array.isArray(node)) return node.map(sanitizeSchemaNode)
  if (!isPlainObject(node)) return node
  const result: Record<string, unknown> = {}
  for (const [key, value] of Object.entries(node)) {
    if (NON_STRUCTURAL_SCHEMA_KEYS.has(key)) continue
    result[key] = sanitizeSchemaNode(value)
  }
  return result
}

function normalizeMcpInputSchema(parameters: unknown): Record<string, unknown> {
  const sanitized = sanitizeSchemaNode(parameters)
  if (isPlainObject(sanitized)) {
    if (sanitized.type === undefined) {
      return { type: 'object', ...sanitized }
    }
    return sanitized
  }
  return { type: 'object', properties: {} }
}

function toMcpToolDefinition(tool: ToolSchema): McpToolDefinition {
  return {
    name: tool.name,
    description: typeof tool.description === 'string' ? tool.description.trim() : '',
    inputSchema: normalizeMcpInputSchema(tool.parameters),
  }
}

function constantTimeTokenMatch(actual: string | undefined, expected: string): boolean {
  if (typeof actual !== 'string') return false
  const actualBuf = Buffer.from(actual, 'utf8')
  const expectedBuf = Buffer.from(expected, 'utf8')
  if (actualBuf.byteLength !== expectedBuf.byteLength) return false
  return timingSafeEqual(actualBuf, expectedBuf)
}

function sendJson(res: ServerResponse, status: number, payload: unknown): void {
  if (res.writableEnded || res.destroyed) return
  const body = JSON.stringify(payload)
  res.writeHead(status, {
    'content-type': 'application/json; charset=utf-8',
    'content-length': Buffer.byteLength(body, 'utf8'),
  })
  res.end(body)
}

function readBoundedBody(req: IncomingMessage, maxBytes: number): Promise<string | 'too-large'> {
  return new Promise((resolve, reject) => {
    const chunks: Buffer[] = []
    let bytes = 0
    let done = false
    const finish = (value: string | 'too-large'): void => {
      if (done) return
      done = true
      resolve(value)
    }
    req.on('data', (chunk: Buffer | string) => {
      if (done) return
      const buf = Buffer.isBuffer(chunk) ? chunk : Buffer.from(chunk)
      bytes += buf.byteLength
      if (bytes > maxBytes) {
        finish('too-large')
        return
      }
      chunks.push(buf)
    })
    req.on('end', () => finish(Buffer.concat(chunks, bytes).toString('utf8')))
    req.on('error', err => {
      if (done) return
      done = true
      reject(err)
    })
  })
}

/**
 * Local loopback (`127.0.0.1:0`) inventory-only Streamable HTTP MCP server for `agy acp`.
 *
 * Security invariants:
 * - Binds strictly to `127.0.0.1` on an ephemeral port (never `0.0.0.0` or `::`).
 * - Every session slot has a unique random path (`/mcp/<routeId>`) and per-session Bearer secret
 *   verified in constant time.
 * - Never executes tools itself: `tools/call` either fails closed on undeclared tools/invalid args
 *   or holds the HTTP response open until DSH executes the tool and supplies the result.
 */
export class AgyLoopbackMcpServer {
  private readonly maxBodyBytes: number
  private readonly slots = new Map<string, InternalSlot>()
  private server: Server | undefined
  private port: number | undefined
  private startPromise: Promise<number> | undefined
  private closed = false

  constructor(options: AgyLoopbackMcpServerOptions = {}) {
    this.maxBodyBytes = options.maxBodyBytes ?? DEFAULT_MAX_BODY_BYTES
  }

  get listeningPort(): number | undefined {
    return this.port
  }

  async ensureStarted(): Promise<number> {
    if (this.closed) throw new Error('AgyLoopbackMcpServer is shut down')
    if (this.port !== undefined) return this.port
    if (this.startPromise !== undefined) return this.startPromise

    this.startPromise = new Promise<number>((resolve, reject) => {
      const server = createServer((req, res) => {
        void this.handleRequest(req, res)
      })
      // Disable Node's default 5-minute requestTimeout so long-running DSH tools or owner
      // approvals can keep a held `tools/call` open up to the provider's own `timeoutMs`.
      server.requestTimeout = 0
      server.headersTimeout = 30_000
      server.keepAliveTimeout = 60_000

      const onError = (error: Error): void => {
        this.startPromise = undefined
        reject(error)
      }
      server.once('error', onError)
      server.listen(0, '127.0.0.1', () => {
        server.off('error', onError)
        const address = server.address()
        if (address === null || typeof address === 'string') {
          server.close()
          this.startPromise = undefined
          reject(new Error('AgyLoopbackMcpServer failed to bind a loopback TCP port'))
          return
        }
        server.unref()
        this.server = server
        this.port = address.port
        resolve(address.port)
      })
    })
    return this.startPromise
  }

  async registerSlot(tools: readonly ToolSchema[]): Promise<McpSessionSlot> {
    const port = await this.ensureStarted()
    const routeId = randomBytes(16).toString('hex')
    const secret = randomBytes(32).toString('hex')
    const internal: InternalSlot = {
      routeId,
      secret,
      tools: tools.map(toMcpToolDefinition),
      allowedToolNames: new Set(tools.map(t => t.name)),
      handlers: undefined,
      heldCalls: new Set(),
      disposed: false,
    }
    this.slots.set(routeId, internal)

    const abortAllHeld = (message?: string): void => {
      for (const held of Array.from(internal.heldCalls)) {
        held.abort(message)
      }
      internal.heldCalls.clear()
    }

    return {
      routeId,
      url: `http://127.0.0.1:${port}/mcp/${routeId}`,
      headers: [{ name: 'Authorization', value: `Bearer ${secret}` }],
      get allowedToolNames(): ReadonlySet<string> {
        return internal.allowedToolNames
      },
      updateTools(nextTools: readonly ToolSchema[]): void {
        internal.tools = nextTools.map(toMcpToolDefinition)
        internal.allowedToolNames = new Set(nextTools.map(t => t.name))
      },
      setHandlers(handlers: McpSlotHandlers | undefined): void {
        internal.handlers = handlers
      },
      abortAllHeld,
      dispose: (): void => {
        if (internal.disposed) return
        internal.disposed = true
        internal.handlers = undefined
        abortAllHeld('DSH closed MCP session slot')
        this.slots.delete(routeId)
      },
    }
  }

  private async handleRequest(req: IncomingMessage, res: ServerResponse): Promise<void> {
    try {
      if (req.method !== 'POST') {
        res.writeHead(405, { allow: 'POST' })
        res.end()
        return
      }
      const rawUrl = req.url ?? ''
      const pathname = rawUrl.split('?', 1)[0] ?? ''
      const match = /^\/mcp\/([a-f0-9]{32})$/u.exec(pathname)
      const routeId = match?.[1]
      const slot = routeId !== undefined ? this.slots.get(routeId) : undefined
      if (slot === undefined || slot.disposed) {
        res.writeHead(404)
        res.end()
        return
      }
      const expectedAuth = `Bearer ${slot.secret}`
      if (!constantTimeTokenMatch(req.headers.authorization, expectedAuth)) {
        res.writeHead(401)
        res.end()
        return
      }

      const rawBody = await readBoundedBody(req, this.maxBodyBytes)
      if (rawBody === 'too-large') {
        res.writeHead(413)
        res.end()
        return
      }

      let parsed: unknown
      try {
        parsed = JSON.parse(rawBody) as unknown
      } catch {
        res.writeHead(400)
        res.end()
        return
      }
      if (!isPlainObject(parsed) || parsed.jsonrpc !== '2.0' || typeof parsed.method !== 'string') {
        res.writeHead(400)
        res.end()
        return
      }

      const hasId = Object.prototype.hasOwnProperty.call(parsed, 'id') && parsed.id !== undefined
      const rpcId = parsed.id
      if (!hasId) {
        // JSON-RPC notification (e.g. `notifications/initialized`)
        res.writeHead(202)
        res.end()
        return
      }

      switch (parsed.method) {
        case 'server/discover':
          sendJson(res, 200, {
            jsonrpc: '2.0',
            id: rpcId,
            error: { code: -32601, message: 'Method not found' },
          })
          return
        case 'initialize':
          sendJson(res, 200, {
            jsonrpc: '2.0',
            id: rpcId,
            result: {
              protocolVersion: '2025-11-25',
              capabilities: { tools: { listChanged: false } },
              serverInfo: { name: AGY_DSH_MCP_SERVER_NAME, version },
            },
          })
          return
        case 'tools/list':
          sendJson(res, 200, {
            jsonrpc: '2.0',
            id: rpcId,
            result: { tools: slot.tools },
          })
          return
        case 'tools/call':
          this.handleToolsCall(slot, rpcId, parsed.params, res)
          return
        default:
          sendJson(res, 200, {
            jsonrpc: '2.0',
            id: rpcId,
            error: { code: -32601, message: 'Method not found' },
          })
          return
      }
    } catch {
      if (!res.writableEnded && !res.destroyed) {
        res.writeHead(500)
        res.end()
      }
    }
  }

  private handleToolsCall(
    slot: InternalSlot,
    rpcId: unknown,
    params: unknown,
    res: ServerResponse,
  ): void {
    const record = isPlainObject(params) ? params : undefined
    const toolName = typeof record?.name === 'string' ? record.name : undefined
    const rawArgs = record?.arguments
    const validArgs = rawArgs === undefined ? {} : (isPlainObject(rawArgs) ? rawArgs : undefined)

    if (toolName === undefined || !slot.allowedToolNames.has(toolName) || validArgs === undefined) {
      sendJson(res, 200, {
        jsonrpc: '2.0',
        id: rpcId,
        error: { code: -32602, message: 'Unauthorized or undeclared DSH tool call' },
      })
      slot.handlers?.onViolation(`undeclared-or-invalid-mcp-tool:${toolName ?? 'unknown'}`)
      return
    }

    const handlers = slot.handlers
    if (handlers === undefined) {
      sendJson(res, 200, {
        jsonrpc: '2.0',
        id: rpcId,
        error: { code: -32000, message: 'No active DSH turn accepting tool calls' },
      })
      return
    }

    const id = ToolCallId(`agy-${randomUUID()}`)
    const argumentsJson = JSON.stringify(validArgs)
    let settled = false
    let aborted = false
    const abortListeners = new Set<() => void>()

    const notifyAborted = (): void => {
      for (const listener of Array.from(abortListeners)) {
        try {
          listener()
        } catch {
          // Listeners must not break server teardown.
        }
      }
      abortListeners.clear()
    }

    const held: InternalHeldCall = {
      id,
      toolName,
      argumentsJson,
      get aborted(): boolean {
        return aborted
      },
      resolveResult(content: readonly McpContentBlock[], isError?: boolean): boolean {
        if (settled || aborted || res.writableEnded || res.destroyed) return false
        settled = true
        slot.heldCalls.delete(held)
        abortListeners.clear()
        try {
          sendJson(res, 200, {
            jsonrpc: '2.0',
            id: rpcId,
            result: {
              content,
              ...(isError === true ? { isError: true } : {}),
            },
          })
          return true
        } catch {
          aborted = true
          return false
        }
      },
      abort(message?: string): void {
        if (settled) return
        settled = true
        aborted = true
        slot.heldCalls.delete(held)
        try {
          if (!res.writableEnded && !res.destroyed) {
            sendJson(res, 200, {
              jsonrpc: '2.0',
              id: rpcId,
              error: { code: -32000, message: message ?? 'DSH cancelled tool call' },
            })
          }
        } catch {
          try { res.destroy() } catch {}
        }
        notifyAborted()
      },
      markAbortedFromSocket(): void {
        if (settled) return
        settled = true
        aborted = true
        slot.heldCalls.delete(held)
        notifyAborted()
      },
      onAbort(listener: () => void): () => void {
        if (aborted) {
          listener()
          return () => {}
        }
        abortListeners.add(listener)
        return () => { abortListeners.delete(listener) }
      },
    }

    slot.heldCalls.add(held)
    res.once('close', () => {
      if (!res.writableEnded) {
        held.markAbortedFromSocket()
      }
    })
    handlers.onToolCall(held)
  }

  async shutdown(): Promise<void> {
    this.closed = true
    for (const slot of Array.from(this.slots.values())) {
      slot.disposed = true
      slot.handlers = undefined
      for (const held of Array.from(slot.heldCalls)) {
        held.abort('DSH MCP server shutting down')
      }
      slot.heldCalls.clear()
    }
    this.slots.clear()

    const server = this.server
    this.server = undefined
    this.port = undefined
    this.startPromise = undefined
    if (server === undefined) return
    await new Promise<void>(resolve => {
      server.closeAllConnections?.()
      server.close(() => resolve())
    })
  }
}
