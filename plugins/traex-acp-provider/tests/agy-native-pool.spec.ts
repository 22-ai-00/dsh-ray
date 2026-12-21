import { EventEmitter } from 'node:events'
import { existsSync, readFileSync } from 'node:fs'
import { resolve } from 'node:path'
import { PassThrough, Readable, Writable } from 'node:stream'
import {
  AgentSideConnection,
  PROTOCOL_VERSION,
  RequestError,
  ndJsonStream,
  type Agent,
  type AgentSideConnection as AgentConnection,
  type LoadSessionRequest,
  type NewSessionRequest,
  type PromptRequest,
  type SessionConfigOption,
  type StopReason,
} from '@agentclientprotocol/sdk'
import {
  createMessage,
  createToolResultMessage,
  markAgentLoopRequest,
  ReasoningEffortId,
  ToolCallId,
  type GenerateOptions,
  type RequestMessage,
  type StreamChunk,
  type ToolSchema,
} from '@deepseek-ai/dsh-llm'
import { describe, expect, it } from 'vitest'
import { AGY_DSH_RELAY_AGENT_NAME, createAgyRelayAgentDir } from '../src/agy-agent-dir.ts'
import { AGY_DSH_MCP_SERVER_NAME, AgyLoopbackMcpServer, type HeldMcpToolCall } from '../src/agy-mcp-server.ts'
import { AGY_PROVIDER_ROUTE, TraexAcpAdapter, type AdapterDependencies } from '../src/adapter.ts'
import { buildAgyArgs, type SpawnOptions, type SpawnProcess, type SpawnedProcess } from '../src/acp-client.ts'
import { Config } from '../src/config.ts'
import { deepFreeze } from './deep-freeze.ts'

const SAMPLE_TOOLS: ToolSchema[] = [
  {
    name: 'lookup_weather',
    description: 'Look up weather for a city',
    parameters: {
      type: 'object',
      properties: { city: { type: 'string' } },
      required: ['city'],
    },
  },
  {
    name: 'get_time',
    description: 'Get current local time for a zone',
    parameters: {
      type: 'object',
      properties: { zone: { type: 'string' } },
      required: ['zone'],
    },
  },
]

class MockPersistentProcess extends EventEmitter implements SpawnedProcess {
  readonly stdin = new PassThrough()
  readonly stdout = new PassThrough()
  readonly stderr = new PassThrough()
  exitCode: number | null = null
  signalCode: NodeJS.Signals | null = null
  readonly kills: NodeJS.Signals[] = []
  private closed = false

  kill(signal: NodeJS.Signals | number = 'SIGTERM'): boolean {
    const named = typeof signal === 'string' ? signal : 'SIGTERM'
    this.kills.push(named)
    this.close(null, named)
    return true
  }

  close(code: number | null, signal: NodeJS.Signals | null): void {
    if (this.closed) return
    this.closed = true
    this.exitCode = code
    this.signalCode = signal
    this.stdout.end()
    this.stderr.end()
    this.stdin.end()
    queueMicrotask(() => this.emit('close', code, signal))
  }
}

interface HttpMcpEndpoint {
  readonly url: string
  readonly authHeader: string
}

async function mcpPost(endpoint: HttpMcpEndpoint, payload: Record<string, unknown>): Promise<{
  readonly status: number
  readonly json: Record<string, unknown> | undefined
}> {
  const res = await fetch(endpoint.url, {
    method: 'POST',
    headers: {
      'content-type': 'application/json',
      authorization: endpoint.authHeader,
    },
    body: JSON.stringify(payload),
  })
  const text = await res.text()
  return {
    status: res.status,
    json: text.length > 0 ? JSON.parse(text) as Record<string, unknown> : undefined,
  }
}

interface MockAgyWorkerContext {
  readonly workerIndex: number
  readonly connection: AgentConnection
  readonly mcpBySession: Map<string, HttpMcpEndpoint>
  readonly newSessions: NewSessionRequest[]
  readonly loadSessions: LoadSessionRequest[]
  readonly prompts: PromptRequest[]
  readonly closedSessions: string[]
  readonly cancelledSessions: string[]
  readonly process: MockPersistentProcess
}

interface MockAgyPoolScript {
  readonly supportsHttpMcp?: boolean
  readonly supportsSystemPromptAppend?: boolean
  readonly supportsLoadSession?: boolean
  readonly supportsImages?: boolean
  readonly failLoadSession?: boolean
  readonly failNewSessionOnWorkerIndex?: number
  readonly onPrompt?: (
    ctx: MockAgyWorkerContext,
    request: PromptRequest,
    turnIndex: number,
  ) => Promise<StopReason>
}

function createMockAgyHarness(script: MockAgyPoolScript = {}) {
  const workers: MockAgyWorkerContext[] = []
  const spawnCalls: Array<{ command: string; args: readonly string[]; options: SpawnOptions }> = []
  let sessionCounter = 0
  let globalPromptCounter = 0

  const spawn: SpawnProcess = (command, args, options) => {
    const workerIndex = workers.length
    spawnCalls.push({ command, args: [...args], options })
    const proc = new MockPersistentProcess()
    queueMicrotask(() => proc.emit('spawn'))

    const stream = ndJsonStream(Writable.toWeb(proc.stdout), Readable.toWeb(proc.stdin))
    const mcpBySession = new Map<string, HttpMcpEndpoint>()
    const newSessions: NewSessionRequest[] = []
    const loadSessions: LoadSessionRequest[] = []
    const prompts: PromptRequest[] = []
    const closedSessions: string[] = []
    const cancelledSessions: string[] = []

    const models = ['gemini-4-neon', 'gemini-4-hydrogen']
    const selectedModelBySession = new Map<string, string>()
    const selectedEffortBySession = new Map<string, string>()
    const selectedModeBySession = new Map<string, string>()

    const configOptionsFor = (sessionId: string): SessionConfigOption[] => {
      const model = selectedModelBySession.get(sessionId) ?? models[0]!
      const effort = selectedEffortBySession.get(sessionId) ?? 'medium'
      const mode = selectedModeBySession.get(sessionId) ?? 'default'
      return [
        {
          id: 'model',
          name: 'Model',
          category: 'model',
          type: 'select',
          currentValue: model,
          options: models.map(v => ({ value: v, name: v })),
        },
        {
          id: 'thought_level',
          name: 'Thought Level',
          category: 'thought_level',
          type: 'select',
          currentValue: effort,
          options: ['low', 'medium', 'high'].map(v => ({ value: v, name: v })),
        },
        {
          id: 'mode',
          name: 'Mode',
          category: 'mode',
          type: 'select',
          currentValue: mode,
          options: ['default', 'plan'].map(v => ({ value: v, name: v })),
        },
      ]
    }

    let workerCtx!: MockAgyWorkerContext
    const connection = new AgentSideConnection(conn => {
      workerCtx = {
        workerIndex,
        connection: conn,
        mcpBySession,
        newSessions,
        loadSessions,
        prompts,
        closedSessions,
        cancelledSessions,
        process: proc,
      }
      workers.push(workerCtx)

      const extractMcp = (sessionId: string, servers: NewSessionRequest['mcpServers']): void => {
        for (const srv of servers ?? []) {
          if ('type' in srv && srv.type === 'http' && srv.name === AGY_DSH_MCP_SERVER_NAME) {
            const auth = srv.headers.find(h => h.name.toLowerCase() === 'authorization')?.value ?? ''
            mcpBySession.set(sessionId, { url: srv.url, authHeader: auth })
          }
        }
      }

      const agent: Agent = {
        async initialize() {
          return {
            protocolVersion: PROTOCOL_VERSION,
            agentInfo: { name: 'Antigravity ACP Server', version: '1.6.1' },
            authMethods: [{ id: 'oauth-personal', name: 'Google OAuth' }],
            agentCapabilities: {
              loadSession: script.supportsLoadSession ?? true,
              promptCapabilities: { image: script.supportsImages ?? true, audio: false, embeddedContext: true },
              mcpCapabilities: { http: script.supportsHttpMcp ?? true, sse: false },
              sessionCapabilities: { close: {}, load: {} },
              _meta: {
                antigravity: {
                  systemPrompt: { append: script.supportsSystemPromptAppend ?? true },
                  turnUsage: true,
                },
              },
            },
          }
        },
        async authenticate() {
          return {}
        },
        async newSession(params) {
          if (script.failNewSessionOnWorkerIndex === workerIndex) {
            proc.close(1, null)
            throw RequestError.internalError(undefined, 'simulated worker crash')
          }
          newSessions.push(params)
          sessionCounter += 1
          const sessionId = `agy-sess-${sessionCounter}`
          extractMcp(sessionId, params.mcpServers)
          const endpoint = mcpBySession.get(sessionId)
          if (endpoint !== undefined) {
            // Simulate agy 1.6.1 MCP handshake: server/discover -> initialize -> initialized -> tools/list
            const disc = await mcpPost(endpoint, { jsonrpc: '2.0', id: 1, method: 'server/discover', params: {} })
            expect(disc.json?.error).toMatchObject({ code: -32601 })
            const init = await mcpPost(endpoint, { jsonrpc: '2.0', id: 2, method: 'initialize', params: {} })
            expect(init.status).toBe(200)
            const notif = await mcpPost(endpoint, { jsonrpc: '2.0', method: 'notifications/initialized' })
            expect(notif.status).toBe(202)
            const list = await mcpPost(endpoint, { jsonrpc: '2.0', id: 3, method: 'tools/list', params: {} })
            expect(list.status).toBe(200)
          }
          return { sessionId, configOptions: configOptionsFor(sessionId) }
        },
        async loadSession(params) {
          loadSessions.push(params)
          if (script.failLoadSession) {
            throw RequestError.invalidParams(undefined, 'session not found')
          }
          extractMcp(params.sessionId, params.mcpServers)
          // Simulate agy replaying historical assistant text during session/load (must be suppressed!)
          await conn.sessionUpdate({
            sessionId: params.sessionId,
            update: { sessionUpdate: 'agent_message_chunk', content: { type: 'text', text: '[REPLAYED_OLD_TURN]' } },
          })
          return { configOptions: configOptionsFor(params.sessionId) }
        },
        async setSessionConfigOption(params) {
          if (params.configId === 'model') selectedModelBySession.set(params.sessionId, String(params.value))
          if (params.configId === 'thought_level') selectedEffortBySession.set(params.sessionId, String(params.value))
          if (params.configId === 'mode') selectedModeBySession.set(params.sessionId, String(params.value))
          return { configOptions: configOptionsFor(params.sessionId) }
        },
        async prompt(params) {
          prompts.push(params)
          const turnIndex = globalPromptCounter
          globalPromptCounter += 1
          if (script.onPrompt !== undefined) {
            const stopReason = await script.onPrompt(workerCtx, params, turnIndex)
            return { stopReason }
          }
          await conn.sessionUpdate({
            sessionId: params.sessionId,
            update: {
              sessionUpdate: 'agent_message_chunk',
              content: { type: 'text', text: `reply-${turnIndex}` },
            },
          })
          return { stopReason: 'end_turn' }
        },
        async cancel(params) {
          cancelledSessions.push(params.sessionId)
        },
        async closeSession(params) {
          closedSessions.push(params.sessionId)
          return {}
        },
      }
      return agent
    }, stream)

    // Keep reference live so GC never collects the mock connection early.
    void connection
    return proc
  }

  return { workers, spawnCalls, spawn }
}

const ASSISTANT_SOURCE = { kind: 'model' as const, provider: AGY_PROVIDER_ROUTE, model: 'gemini-4-neon' }

function makeAssistantMessage(content: Extract<RequestMessage, { role: 'assistant' }>['content']): RequestMessage {
  return createMessage({ role: 'assistant', source: ASSISTANT_SOURCE, content })
}

function makeToolResult(callId: ToolCallId, text: string): RequestMessage {
  return createToolResultMessage({ callId, isError: false, content: [{ type: 'text', text }] })
}

function makeLoopRequest(
  sessionId: string,
  messages: readonly RequestMessage[],
  extra: Partial<GenerateOptions> = {},
): GenerateOptions {
  return markAgentLoopRequest(deepFreeze({
    provider: AGY_PROVIDER_ROUTE,
    model: 'gemini-4-neon',
    system: 'Be a helpful assistant.',
    messages: [...messages],
    sessionId: sessionId as NonNullable<GenerateOptions['sessionId']>,
    ...extra,
  }))
}

async function collectChunks(iterable: AsyncIterable<StreamChunk>): Promise<StreamChunk[]> {
  const chunks: StreamChunk[] = []
  for await (const chunk of iterable) chunks.push(chunk)
  return chunks
}

function createAdapter(
  spawn: SpawnProcess,
  overrides: Partial<ReturnType<typeof Config>> = {},
  deps: Partial<AdapterDependencies> = {},
): TraexAcpAdapter {
  const config = Config({
    agyEnabled: true,
    agyNativeSession: true,
    agyCommand: 'agy',
    ...overrides,
  } as never)
  return new TraexAcpAdapter(config, {
    spawn,
    resolveCommand: command => command,
    liveSessions: {
      get(sessionId) {
        return { id: sessionId, header: { cwd: resolve(config.cwd) } }
      },
    },
    requestAttestor: {
      claim: () => false,
      claimCompaction: () => true,
    },
    ...deps,
  })
}

describe('Agy native persistent ACP + loopback MCP', () => {
  it('creates an ephemeral tool-less dsh-relay agent dir and removes it on cleanup', () => {
    const agentDir = createAgyRelayAgentDir()
    const agentMdPath = `${agentDir.dir}/.agents/agents/${AGY_DSH_RELAY_AGENT_NAME}/agent.md`
    expect(existsSync(agentMdPath)).toBe(true)
    const content = readFileSync(agentMdPath, 'utf8')
    expect(content).toContain('excludeDefaultComponents: true')
    expect(content).toContain('inheritMcp: false')
    expect(buildAgyArgs({ agent: 'dsh-relay' })).toContain('--agent')
    expect(buildAgyArgs({ agent: 'dsh-relay' })).toContain('dsh-relay')
    expect(buildAgyArgs({ agent: 'dsh-relay' })).toContain('--sandbox')
    agentDir.cleanup()
    expect(existsSync(agentDir.dir)).toBe(false)
  })

  it('enforces loopback-only auth, methods, size bounds, and held tools/call resolution on AgyLoopbackMcpServer', async () => {
    const server = new AgyLoopbackMcpServer({ maxBodyBytes: 1024 })
    try {
      const slot = await server.registerSlot(SAMPLE_TOOLS)
      expect(slot.url).toMatch(/^http:\/\/127\.0\.0\.1:\d+\/mcp\/[a-f0-9]{32}$/u)

      // 405 non-POST
      const getRes = await fetch(slot.url, { method: 'GET' })
      expect(getRes.status).toBe(405)

      // 404 unknown route
      const notFoundRes = await fetch(slot.url.replace(/[a-f0-9]{32}$/u, '0'.repeat(32)), {
        method: 'POST',
        headers: { authorization: slot.headers[0].value },
        body: '{}',
      })
      expect(notFoundRes.status).toBe(404)

      // 401 wrong Bearer secret
      const unauthRes = await fetch(slot.url, {
        method: 'POST',
        headers: { authorization: 'Bearer wrong-token' },
        body: '{}',
      })
      expect(unauthRes.status).toBe(401)

      // 413 body too large
      const tooLargeRes = await fetch(slot.url, {
        method: 'POST',
        headers: { authorization: slot.headers[0].value },
        body: 'x'.repeat(2048),
      })
      expect(tooLargeRes.status).toBe(413)

      const endpoint: HttpMcpEndpoint = { url: slot.url, authHeader: slot.headers[0].value }
      const disc = await mcpPost(endpoint, { jsonrpc: '2.0', id: 1, method: 'server/discover' })
      expect(disc.json?.error).toMatchObject({ code: -32601 })

      const list = await mcpPost(endpoint, { jsonrpc: '2.0', id: 2, method: 'tools/list' })
      const listedTools = (list.json?.result as { tools?: Array<{ name: string }> } | undefined)?.tools ?? []
      expect(listedTools.map(t => t.name))
        .toEqual(['lookup_weather', 'get_time'])

      const violations: string[] = []
      const heldCalls: HeldMcpToolCall[] = []
      slot.setHandlers({
        onToolCall: call => heldCalls.push(call),
        onViolation: reason => violations.push(reason),
      })

      // Fail closed on undeclared tool
      const badTool = await mcpPost(endpoint, {
        jsonrpc: '2.0',
        id: 3,
        method: 'tools/call',
        params: { name: 'run_shell', arguments: { cmd: 'id' } },
      })
      expect(badTool.json?.error).toMatchObject({ code: -32602 })
      expect(violations).toHaveLength(1)

      // Valid held tools/call resolves with text + image + isError
      const pendingCall = mcpPost(endpoint, {
        jsonrpc: '2.0',
        id: 4,
        method: 'tools/call',
        params: { name: 'lookup_weather', arguments: { city: 'Tokyo' } },
      })
      await new Promise(r => setTimeout(r, 20))
      expect(heldCalls).toHaveLength(1)
      expect(heldCalls[0]!.toolName).toBe('lookup_weather')
      expect(heldCalls[0]!.argumentsJson).toBe('{"city":"Tokyo"}')
      expect(heldCalls[0]!.resolveResult([
        { type: 'text', text: 'Sunny 22C' },
        { type: 'image', data: 'AQID', mimeType: 'image/png' },
      ], false)).toBe(true)

      const callResp = await pendingCall
      expect(callResp.status).toBe(200)
      expect(callResp.json?.result).toEqual({
        content: [
          { type: 'text', text: 'Sunny 22C' },
          { type: 'image', data: 'AQID', mimeType: 'image/png' },
        ],
      })
      slot.dispose()
    } finally {
      await server.shutdown()
    }
  })

  it('warms one process across catalog discovery + incremental multi-turn prompts + concurrent multiplexing, and cleans up cleanly on shutdown', async () => {
    const harness = createMockAgyHarness({
      async onPrompt(ctx, request, turnIndex) {
        await ctx.connection.sessionUpdate({
          sessionId: request.sessionId,
          update: { sessionUpdate: 'agent_message_chunk', content: { type: 'text', text: `chunk-a-${turnIndex} ` } },
        })
        await ctx.connection.sessionUpdate({
          sessionId: request.sessionId,
          update: { sessionUpdate: 'agent_message_chunk', content: { type: 'text', text: `chunk-b-${turnIndex}` } },
        })
        return 'end_turn'
      },
    })

    const adapter = createAdapter(harness.spawn)
    try {
      // 1) Catalog discovery warms the process!
      const models = await adapter.listModels(AGY_PROVIDER_ROUTE)
      expect(models.some(m => m.id === 'gemini-4-neon')).toBe(true)
      expect(harness.spawnCalls).toHaveLength(1)
      expect(harness.spawnCalls[0]!.args).toContain('--agent')
      expect(harness.spawnCalls[0]!.args).toContain('dsh-relay')

      const agentDirPath = adapter.peekAgyPoolStats().agentDir
      expect(agentDirPath).toBeDefined()
      expect(existsSync(agentDirPath!)).toBe(true)

      // 2) Turn 1 on session-A reuses the EXACT same warm worker (still 1 spawn!)
      const user1 = createMessage({ role: 'user', source: { kind: 'user' }, content: [{ type: 'text', text: 'FIRST_TURN_UNIQUE_TEXT' }] })
      const chunks1 = await collectChunks(adapter.stream(makeLoopRequest('session-A', [user1])))
      expect(harness.spawnCalls).toHaveLength(1)
      expect(chunks1.filter(c => c.type === 'text-delta').map(c => c.text).join('')).toBe('chunk-a-0 chunk-b-0')

      // Verify _meta.antigravity.systemPrompt.append was passed on session/new
      const sessionANew = harness.workers[0]!.newSessions.at(-1)!
      expect((sessionANew._meta as { antigravity?: { systemPrompt?: { append?: string } } })?.antigravity?.systemPrompt?.append)
        .toContain('Be a helpful assistant.')

      // 3) Turn 2 on session-A sends ONLY incremental delta (no newSession, no FIRST_TURN_UNIQUE_TEXT!)
      const assistant1 = makeAssistantMessage([{ type: 'text', text: 'chunk-a-0 chunk-b-0' }])
      const user2 = createMessage({ role: 'user', source: { kind: 'user' }, content: [{ type: 'text', text: 'SECOND_TURN_ONLY' }] })
      const newSessionsBeforeTurn2 = harness.workers[0]!.newSessions.length
      const chunks2 = await collectChunks(adapter.stream(makeLoopRequest('session-A', [user1, assistant1, user2])))
      expect(harness.spawnCalls).toHaveLength(1)
      expect(harness.workers[0]!.newSessions.length).toBe(newSessionsBeforeTurn2)
      expect(chunks2.filter(c => c.type === 'text-delta').map(c => c.text).join('')).toBe('chunk-a-1 chunk-b-1')

      const turn2PromptText = harness.workers[0]!.prompts.at(-1)!.prompt
        .map(block => (block.type === 'text' ? block.text : '')).join('')
      expect(turn2PromptText).toContain('SECOND_TURN_ONLY')
      expect(turn2PromptText).not.toContain('FIRST_TURN_UNIQUE_TEXT')

      // 4) Concurrent multiplexing: session-B and session-C run in parallel on the SAME warm process!
      const [bChunks, cChunks] = await Promise.all([
        collectChunks(adapter.stream(makeLoopRequest('session-B', [
          createMessage({ role: 'user', source: { kind: 'user' }, content: [{ type: 'text', text: 'hello B' }] }),
        ]))),
        collectChunks(adapter.stream(makeLoopRequest('session-C', [
          createMessage({ role: 'user', source: { kind: 'user' }, content: [{ type: 'text', text: 'hello C' }] }),
        ]))),
      ])
      expect(harness.spawnCalls).toHaveLength(1)
      expect(bChunks.some(c => c.type === 'finish' && c.reason.kind === 'stop')).toBe(true)
      expect(cChunks.some(c => c.type === 'finish' && c.reason.kind === 'stop')).toBe(true)

      await adapter.shutdownAsync()
      expect(adapter.peekAgyPoolStats().workerCount).toBe(0)
      expect(adapter.peekAgyPoolStats().mcpPort).toBeUndefined()
      expect(existsSync(agentDirPath!)).toBe(false)
      expect(harness.workers[0]!.process.kills.length).toBeGreaterThan(0)
    } finally {
      await adapter.shutdownAsync()
    }
  })

  it('streams text live with tools declared, runs Held-HTTP-Response single/sequential/parallel MCP tool calls, and handles steer divergence + compaction cleanly', async () => {
    const receivedToolResults: Array<{ tool: string; resultText: string }> = []
    const harness = createMockAgyHarness({
      async onPrompt(ctx, request, turnIndex) {
        const endpoint = ctx.mcpBySession.get(request.sessionId)
        if (turnIndex === 0 && endpoint !== undefined) {
          // Stream preamble text live BEFORE calling tool!
          await ctx.connection.sessionUpdate({
            sessionId: request.sessionId,
            update: { sessionUpdate: 'agent_message_chunk', content: { type: 'text', text: 'Checking weather...' } },
          })
          // 1st tool call: lookup_weather
          await ctx.connection.sessionUpdate({
            sessionId: request.sessionId,
            update: {
              sessionUpdate: 'tool_call',
              toolCallId: 'tc-1',
              title: 'lookup_weather',
              name: 'call_mcp_tool',
              args: { ServerName: 'dsh', ToolName: 'lookup_weather', Arguments: { city: 'Paris' } },
            } as never,
          })
          const perm1 = await ctx.connection.requestPermission({
            sessionId: request.sessionId,
            toolCall: {
              toolCallId: 'tc-1',
              name: 'call_mcp_tool',
              args: { ServerName: 'dsh', ToolName: 'lookup_weather', Arguments: { city: 'Paris' } },
            } as never,
            options: [{ optionId: 'allow-1', name: 'Allow', kind: 'allow_once' }],
          })
          expect(perm1.outcome).toEqual({ outcome: 'selected', optionId: 'allow-1' })

          // Call loopback MCP tools/call (held until DSH runs tool and calls adapter.stream() step 2!)
          const mcpRes1 = await mcpPost(endpoint, {
            jsonrpc: '2.0',
            id: 101,
            method: 'tools/call',
            params: { name: 'lookup_weather', arguments: { city: 'Paris' } },
          })
          const text1 = ((mcpRes1.json?.result as { content?: Array<{ text: string }> } | undefined)?.content?.[0])?.text ?? ''
          receivedToolResults.push({ tool: 'lookup_weather', resultText: text1 })

          // 2nd tool call in the SAME ACP turn: get_time
          const perm2 = await ctx.connection.requestPermission({
            sessionId: request.sessionId,
            toolCall: {
              toolCallId: 'tc-2',
              name: 'call_mcp_tool',
              args: { ServerName: 'dsh', ToolName: 'get_time', Arguments: { zone: 'CET' } },
            } as never,
            options: [{ optionId: 'allow-2', name: 'Allow', kind: 'allow_once' }],
          })
          expect(perm2.outcome).toEqual({ outcome: 'selected', optionId: 'allow-2' })

          const mcpRes2 = await mcpPost(endpoint, {
            jsonrpc: '2.0',
            id: 102,
            method: 'tools/call',
            params: { name: 'get_time', arguments: { zone: 'CET' } },
          })
          const text2 = ((mcpRes2.json?.result as { content?: Array<{ text: string }> } | undefined)?.content?.[0])?.text ?? ''
          receivedToolResults.push({ tool: 'get_time', resultText: text2 })

          await ctx.connection.sessionUpdate({
            sessionId: request.sessionId,
            update: { sessionUpdate: 'agent_message_chunk', content: { type: 'text', text: `Final: ${text1} / ${text2}` } },
          })
          return 'end_turn'
        }

        if (turnIndex === 1) {
          // Compaction turn runs in a disposable mcpServers: [] session!
          expect(endpoint).toBeUndefined()
          await ctx.connection.sessionUpdate({
            sessionId: request.sessionId,
            update: { sessionUpdate: 'agent_message_chunk', content: { type: 'text', text: 'COMPACTION_SUMMARY_OK' } },
          })
          return 'end_turn'
        }

        if (turnIndex === 2 && endpoint !== undefined) {
          // Parallel tool batch (2 concurrent MCP tools/call)
          const [p1, p2] = await Promise.all([
            ctx.connection.requestPermission({
              sessionId: request.sessionId,
              toolCall: { toolCallId: 'tc-p1', name: 'call_mcp_tool', args: { ServerName: 'dsh', ToolName: 'lookup_weather', Arguments: { city: 'NYC' } } } as never,
              options: [{ optionId: 'a1', name: 'Allow', kind: 'allow_once' }],
            }),
            ctx.connection.requestPermission({
              sessionId: request.sessionId,
              toolCall: { toolCallId: 'tc-p2', name: 'call_mcp_tool', args: { ServerName: 'dsh', ToolName: 'get_time', Arguments: { zone: 'EST' } } } as never,
              options: [{ optionId: 'a2', name: 'Allow', kind: 'allow_once' }],
            }),
          ])
          expect(p1.outcome).toEqual({ outcome: 'selected', optionId: 'a1' })
          expect(p2.outcome).toEqual({ outcome: 'selected', optionId: 'a2' })

          const [r1, r2] = await Promise.all([
            mcpPost(endpoint, { jsonrpc: '2.0', id: 201, method: 'tools/call', params: { name: 'lookup_weather', arguments: { city: 'NYC' } } }),
            mcpPost(endpoint, { jsonrpc: '2.0', id: 202, method: 'tools/call', params: { name: 'get_time', arguments: { zone: 'EST' } } }),
          ])
          // If steer divergence happened, the held calls receive error -32000 cleanly!
          if (r1.json?.error || r2.json?.error) return 'cancelled'
          await ctx.connection.sessionUpdate({
            sessionId: request.sessionId,
            update: { sessionUpdate: 'agent_message_chunk', content: { type: 'text', text: 'parallel-done' } },
          })
          return 'end_turn'
        }

        await ctx.connection.sessionUpdate({
          sessionId: request.sessionId,
          update: { sessionUpdate: 'agent_message_chunk', content: { type: 'text', text: 'STEER_FALLBACK_OK' } },
        })
        return 'end_turn'
      },
    })

    const adapter = createAdapter(harness.spawn)
    try {
      const user1 = createMessage({ role: 'user', source: { kind: 'user' }, content: [{ type: 'text', text: 'Weather & time in Paris?' }] })
      // Step 1: streams preamble text live + yields first native MCP tool call
      const step1Chunks = await collectChunks(adapter.stream(makeLoopRequest('sess-tools', [user1], { tools: SAMPLE_TOOLS })))
      expect(step1Chunks.filter(c => c.type === 'text-delta').map(c => c.text).join('')).toBe('Checking weather...')
      const tc1Block = step1Chunks.find(c => c.type === 'block-end' && c.block.type === 'tool-call')
      expect(tc1Block).toBeDefined()
      const tc1 = (tc1Block as Extract<StreamChunk, { type: 'block-end' }>).block as Extract<import('@deepseek-ai/dsh-llm').ContentBlock, { type: 'tool-call' }>
      expect(tc1.name).toBe('lookup_weather')
      expect(step1Chunks.at(-1)).toEqual({ type: 'finish', reason: { kind: 'tool-calls' } })

      // Step 2: supply tool result 1 -> resumes SAME in-flight ACP turn, yields tool call 2!
      const assistantStep1 = makeAssistantMessage([{ type: 'text', text: 'Checking weather...' }, tc1])
      const toolResult1 = makeToolResult(tc1.id, 'Rainy 15C')
      const step2Chunks = await collectChunks(adapter.stream(makeLoopRequest('sess-tools', [user1, assistantStep1, toolResult1], { tools: SAMPLE_TOOLS })))
      const tc2Block = step2Chunks.find(c => c.type === 'block-end' && c.block.type === 'tool-call')
      expect(tc2Block).toBeDefined()
      const tc2 = (tc2Block as Extract<StreamChunk, { type: 'block-end' }>).block as Extract<import('@deepseek-ai/dsh-llm').ContentBlock, { type: 'tool-call' }>
      expect(tc2.name).toBe('get_time')

      // Step 3: supply tool result 2 -> finishes SAME ACP turn with final answer!
      const assistantStep2 = makeAssistantMessage([tc2])
      const toolResult2 = makeToolResult(tc2.id, '14:30 CET')
      const step3Chunks = await collectChunks(adapter.stream(makeLoopRequest(
        'sess-tools',
        [user1, assistantStep1, toolResult1, assistantStep2, toolResult2],
        { tools: SAMPLE_TOOLS },
      )))
      expect(step3Chunks.filter(c => c.type === 'text-delta').map(c => c.text).join('')).toBe('Final: Rainy 15C / 14:30 CET')
      expect(step3Chunks.at(-1)).toEqual({ type: 'finish', reason: { kind: 'stop' } })
      expect(receivedToolResults).toEqual([
        { tool: 'lookup_weather', resultText: 'Rainy 15C' },
        { tool: 'get_time', resultText: '14:30 CET' },
      ])
      // Entire 3-step tool loop was ONLY 1 ACP session/prompt!
      expect(harness.workers[0]!.prompts).toHaveLength(1)

      // Compaction on the SAME dsh sessionId uses a disposable session (mcpServers: []) without disturbing sess-tools!
      const compactChunks = await collectChunks(adapter.stream(makeLoopRequest(
        'sess-tools',
        [user1, createMessage({ role: 'user', source: { kind: 'user' }, content: [{ type: 'text', text: 'Summarize.' }] })],
        { purpose: 'compaction' as never, tools: SAMPLE_TOOLS },
      )))
      expect(compactChunks.filter(c => c.type === 'text-delta').map(c => c.text).join('')).toBe('COMPACTION_SUMMARY_OK')

      // Parallel tool call turn + steer divergence fallback:
      const finalAssistant = makeAssistantMessage([{ type: 'text', text: 'Final: Rainy 15C / 14:30 CET' }])
      const userParallel = createMessage({ role: 'user', source: { kind: 'user' }, content: [{ type: 'text', text: 'Check NYC weather and time in parallel' }] })
      const parallelStep = await collectChunks(adapter.stream(makeLoopRequest(
        'sess-tools',
        [user1, assistantStep1, toolResult1, assistantStep2, toolResult2, finalAssistant, userParallel],
        { tools: SAMPLE_TOOLS },
      )))
      const parallelCalls = parallelStep
        .filter((c): c is Extract<StreamChunk, { type: 'block-end' }> => c.type === 'block-end' && c.block.type === 'tool-call')
        .map(c => c.block as Extract<import('@deepseek-ai/dsh-llm').ContentBlock, { type: 'tool-call' }>)
      expect(parallelCalls.map(c => c.name).sort()).toEqual(['get_time', 'lookup_weather'])

      // Now simulate busyFrontSteer injecting an extra user message alongside the tool results!
      const steerChunks = await collectChunks(adapter.stream(makeLoopRequest(
        'sess-tools',
        [
          user1, assistantStep1, toolResult1, assistantStep2, toolResult2, finalAssistant, userParallel,
          makeAssistantMessage(parallelCalls),
          makeToolResult(parallelCalls[0]!.id, 'ok1'),
          makeToolResult(parallelCalls[1]!.id, 'ok2'),
          createMessage({ role: 'user', source: { kind: 'user' }, content: [{ type: 'text', text: 'Actually never mind, tell me a joke instead' }] }),
        ],
        { tools: SAMPLE_TOOLS },
      )))
      expect(steerChunks.filter(c => c.type === 'text-delta').map(c => c.text).join('')).toBe('STEER_FALLBACK_OK')
      expect(harness.workers[0]!.cancelledSessions.length).toBeGreaterThanOrEqual(1)
    } finally {
      await adapter.shutdownAsync()
    }
  })

  it('recovers via session/load after idle worker recycle (ignoring replayed updates) and falls back to session/new if session/load fails', async () => {
    const harness = createMockAgyHarness({
      supportsLoadSession: true,
      async onPrompt(ctx, request, turnIndex) {
        await ctx.connection.sessionUpdate({
          sessionId: request.sessionId,
          update: { sessionUpdate: 'agent_message_chunk', content: { type: 'text', text: `turn-${turnIndex}` } },
        })
        return 'end_turn'
      },
    })
    const adapter = createAdapter(harness.spawn, { agyPoolIdleTtlMs: 5_000 })
    try {
      const user1 = createMessage({ role: 'user', source: { kind: 'user' }, content: [{ type: 'text', text: 'FIRST_MSG' }] })
      const t1 = await collectChunks(adapter.stream(makeLoopRequest('sess-load', [user1])))
      expect(t1.filter(c => c.type === 'text-delta').map(c => c.text).join('')).toBe('turn-0')

      // Trigger idle sweep past TTL -> closes session & worker, records dormant session!
      await adapter.sweepAgyPoolIdle(Date.now() + 60_000)
      expect(adapter.peekAgyPoolStats().workerCount).toBe(0)
      expect(adapter.peekAgyPoolStats().dormantSessionCount).toBe(1)

      // Next turn spawns fresh warm worker, calls session/load, suppresses [REPLAYED_OLD_TURN], sends incremental delta!
      const assistant1 = makeAssistantMessage([{ type: 'text', text: 'turn-0' }])
      const user2 = createMessage({ role: 'user', source: { kind: 'user' }, content: [{ type: 'text', text: 'SECOND_MSG' }] })
      const t2 = await collectChunks(adapter.stream(makeLoopRequest('sess-load', [user1, assistant1, user2])))
      const text2 = t2.filter(c => c.type === 'text-delta').map(c => c.text).join('')
      expect(text2).toBe('turn-1')
      expect(text2).not.toContain('REPLAYED_OLD_TURN')
      expect(harness.workers[1]!.loadSessions).toHaveLength(1)
      expect(harness.workers[1]!.prompts[0]!.prompt.map(b => (b.type === 'text' ? b.text : '')).join('')).not.toContain('FIRST_MSG')
    } finally {
      await adapter.shutdownAsync()
    }

    // Also verify fallback to session/new when session/load throws
    const failLoadHarness = createMockAgyHarness({
      supportsLoadSession: true,
      failLoadSession: true,
      async onPrompt(ctx, request, turnIndex) {
        await ctx.connection.sessionUpdate({
          sessionId: request.sessionId,
          update: { sessionUpdate: 'agent_message_chunk', content: { type: 'text', text: `recovered-${turnIndex}` } },
        })
        return 'end_turn'
      },
    })
    const adapter2 = createAdapter(failLoadHarness.spawn, { agyPoolIdleTtlMs: 5_000 })
    try {
      const user1 = createMessage({ role: 'user', source: { kind: 'user' }, content: [{ type: 'text', text: 'ALPHA_HISTORY' }] })
      await collectChunks(adapter2.stream(makeLoopRequest('sess-load-fail', [user1])))
      await adapter2.sweepAgyPoolIdle(Date.now() + 60_000)
      const assistant1 = makeAssistantMessage([{ type: 'text', text: 'recovered-0' }])
      const user2 = createMessage({ role: 'user', source: { kind: 'user' }, content: [{ type: 'text', text: 'BETA_NOW' }] })
      const t2 = await collectChunks(adapter2.stream(makeLoopRequest('sess-load-fail', [user1, assistant1, user2])))
      expect(t2.filter(c => c.type === 'text-delta').map(c => c.text).join('')).toBe('recovered-1')
      expect(failLoadHarness.workers[1]!.loadSessions).toHaveLength(1)
      expect(failLoadHarness.workers[1]!.newSessions).toHaveLength(1)
      expect(failLoadHarness.workers[1]!.prompts[0]!.prompt.map(b => (b.type === 'text' ? b.text : '')).join('')).toContain('ALPHA_HISTORY')
    } finally {
      await adapter2.shutdownAsync()
    }
  })

  it('fails closed on non-DSH tool calls / unauthorized permissions, isolates tainted partitions, and transparently respawns a dead worker pre-submission', async () => {
    // 1) Fail closed on non-DSH built-in tool_call (read_file)
    const violationHarness = createMockAgyHarness({
      async onPrompt(ctx, request) {
        await ctx.connection.sessionUpdate({
          sessionId: request.sessionId,
          update: {
            sessionUpdate: 'tool_call',
            toolCallId: 'bad-1',
            title: 'Read file',
            name: 'read_file',
            args: { Path: '/etc/passwd' },
          } as never,
        })
        const perm = await ctx.connection.requestPermission({
          sessionId: request.sessionId,
          toolCall: { toolCallId: 'bad-1', name: 'read_file', args: { Path: '/etc/passwd' } } as never,
          options: [{ optionId: 'allow-bad', name: 'Allow', kind: 'allow_once' }],
        })
        expect(perm.outcome).toEqual({ outcome: 'cancelled' })
        return 'end_turn'
      },
    })
    const violationAdapter = createAdapter(violationHarness.spawn)
    try {
      await expect(collectChunks(violationAdapter.stream(makeLoopRequest('sess-bad', [
        createMessage({ role: 'user', source: { kind: 'user' }, content: [{ type: 'text', text: 'read /etc/passwd' }] }),
      ], { tools: SAMPLE_TOOLS })))).rejects.toMatchObject({ code: 'ACP_PROTOCOL_ERROR' })
    } finally {
      await violationAdapter.shutdownAsync()
    }

    // 2) Tainted vs clean isolation partitions never share a warm worker
    const partitionHarness = createMockAgyHarness()
    let taintedFlag = false
    const partitionAdapter = createAdapter(partitionHarness.spawn, {}, {
      resolveTurnIsolationScope: () => (taintedFlag
        ? { tainted: true, boundWorkspace: resolve('.'), reason: 'external-content', sources: ['web'] } as never
        : { tainted: false, sources: [] } as never),
    })
    try {
      await collectChunks(partitionAdapter.stream(makeLoopRequest('sess-clean', [
        createMessage({ role: 'user', source: { kind: 'user' }, content: [{ type: 'text', text: 'clean' }] }),
      ])))
      taintedFlag = true
      await collectChunks(partitionAdapter.stream(makeLoopRequest('sess-tainted', [
        createMessage({ role: 'user', source: { kind: 'user' }, content: [{ type: 'text', text: 'tainted' }] }),
      ])))
      expect(partitionHarness.spawnCalls).toHaveLength(2)
    } finally {
      await partitionAdapter.shutdownAsync()
    }

    // 3) Pre-submission dead warm worker transparently respawns once without failing the user turn
    const respawnHarness = createMockAgyHarness({
      failNewSessionOnWorkerIndex: 0,
    })
    const respawnAdapter = createAdapter(respawnHarness.spawn)
    try {
      const chunks = await collectChunks(respawnAdapter.stream(makeLoopRequest('sess-respawn', [
        createMessage({ role: 'user', source: { kind: 'user' }, content: [{ type: 'text', text: 'retry pre-submit' }] }),
      ], { reasoningEffort: ReasoningEffortId('low') })))
      expect(respawnHarness.spawnCalls).toHaveLength(2)
      expect(chunks.some(c => c.type === 'finish' && c.reason.kind === 'stop')).toBe(true)
    } finally {
      await respawnAdapter.shutdownAsync()
    }
  })

  it('falls back cleanly to legacy bridge when an older agy CLI omits mcpCapabilities.http', async () => {
    const legacyHarness = createMockAgyHarness({ supportsHttpMcp: false })
    let legacyBridgeCalls = 0
    // Provide spawn with supportsHttpMcp: false; note adapter falls through to runTraexAcpText only
    // when runText wasn't injected — test via AgyNativePool directly so we verify exact fallback signal!
    const adapter = createAdapter(legacyHarness.spawn)
    try {
      // Inspect fallback behavior via AgyNativePool directly
      const { AgyNativePool } = await import('../src/agy-pool.ts')
      const pool = new AgyNativePool(Config({ agyEnabled: true, agyNativeSession: true } as never), {
        spawn: legacyHarness.spawn,
      })
      try {
        const events: string[] = []
        for await (const ev of pool.streamTurn({
          command: 'agy',
          cwd: resolve('.'),
          options: makeLoopRequest('sess-old-agy', [
            createMessage({ role: 'user', source: { kind: 'user' }, content: [{ type: 'text', text: 'hi' }] }),
          ]),
          signal: new AbortController().signal,
          allowImages: false,
          hydrateImages: async () => [],
        })) {
          events.push(ev.kind)
          if (ev.kind === 'fallback-legacy') legacyBridgeCalls += 1
        }
        expect(events).toEqual(['fallback-legacy'])
        expect(legacyBridgeCalls).toBe(1)
      } finally {
        await pool.shutdownAsync()
      }
    } finally {
      await adapter.shutdownAsync()
    }
  })

  it('verifies toolCallId type compatibility for held tool calls', () => {
    expect(ToolCallId('agy-test')).toBe('agy-test')
  })
})
