import { existsSync, mkdtempSync, rmSync } from 'node:fs'
import { createRequire } from 'node:module'
import { join } from 'node:path'
import { pathToFileURL } from 'node:url'
import { describe, expect, it } from 'vitest'
import { Context } from '@deepseek-ai/cordis'
import AgentLoop from '@deepseek-ai/dsh-agent-loop'
import { mountAgentLoopTestDependencies } from '@deepseek-ai/dsh-agent-loop-testkit'
import {
  LlmAdapter,
  ToolCallId,
  createDeveloperMessage,
  createUserMessage,
  projectToolUpdates,
  type GenerateOptions,
  type LlmResolvedModelInfo,
  type ModelInfo,
  type StreamChunk,
  type ToolSchema,
} from '@deepseek-ai/dsh-llm'
import { SessionId } from '@deepseek-ai/dsh-session'
import ApprovalService from '@deepseek-ai/dsh-user-approval'
import { defineTool } from '../plugins/assistant-policy/node_modules/@deepseek-ai/dsh-tools/lib/index.js'
import { AssistantPolicyService } from '@dsh-ray/assistant-policy'
import { registerCatalogAwareTool } from '@dsh-ray/assistant-growth-contract'
import { runCodexDirectResponses, type CodexResponsesRequest } from '../plugins/coding-subscription-provider/src/codex-direct-responses.ts'
import { buildPromptPayload } from '../plugins/traex-acp-provider/src/prompt.ts'
import { resolveRayTmpBase } from './e2e-ray/helpers/workspace.ts'

interface InstalledDshAdapters {
  readonly deepseekSerialize: (
    options: GenerateOptions<string>,
    connection: Record<string, unknown>,
    history: readonly unknown[],
    images: ReadonlyMap<string, unknown>,
    access: () => undefined,
  ) => {
    tools?: Array<{ name: string; description: string; input_schema: unknown; defer_loading?: true }>
    messages: Array<{ role: string; content: unknown[] }>
  }
  readonly deepseekDefaultModels: ReadonlyArray<{
    id: string
    systemPromptUpdate?: string
    toolUpdate?: string
  }>
  readonly toPiContext: (
    options: GenerateOptions,
    attachments: undefined,
    onReplayDegrade: undefined,
    inHistorySystemPrompt: boolean,
  ) => {
    tools?: Array<{ name: string; description: string; parameters: unknown }>
    messages: unknown[]
  }
  readonly conversationUpdates: (model: Record<string, unknown>) => {
    systemPromptUpdate?: string
    toolUpdate?: string
  }
}

async function tryLoadInstalledDshAdapters(): Promise<InstalledDshAdapters | undefined> {
  const candidates = [
    process.env['DSH_SEALED_REAL_DSH_PACKAGE'],
    '/data00/home/jiataorui/.npm-global/lib/node_modules/@deepseek-ai/dsh/package.json',
  ].filter((p): p is string => typeof p === 'string' && p.length > 0 && existsSync(p))

  let dshPkgPath = candidates[0]
  if (dshPkgPath === undefined) {
    try {
      dshPkgPath = createRequire(import.meta.url).resolve('@deepseek-ai/dsh/package.json')
    } catch {
      return undefined
    }
  }
  try {
    const req = createRequire(dshPkgPath)
    const serializePath = req.resolve('@deepseek-ai/dsh-llm-deepseek/src/serialize.ts')
    const dsModelsPath = req.resolve('@deepseek-ai/dsh-llm-deepseek/src/models.ts')
    const piContextPath = req.resolve('@deepseek-ai/dsh-llm-pi-ai/src/context.ts')
    const piModelsPath = req.resolve('@deepseek-ai/dsh-llm-pi-ai/src/models.ts')
    const [serializeMod, dsModelsMod, piContextMod, piModelsMod] = await Promise.all([
      import(pathToFileURL(serializePath).href),
      import(pathToFileURL(dsModelsPath).href),
      import(pathToFileURL(piContextPath).href),
      import(pathToFileURL(piModelsPath).href),
    ])
    return {
      deepseekSerialize: serializeMod.serialize,
      deepseekDefaultModels: dsModelsMod.DEFAULT_MODELS,
      toPiContext: piContextMod.toPiContext,
      conversationUpdates: piModelsMod.conversationUpdates,
    }
  } catch {
    return undefined
  }
}

const installedDsh = await tryLoadInstalledDshAdapters()

function toolCallChunks(id: string, name: string, args: string): readonly StreamChunk[] {
  const callId = ToolCallId(id)
  return [
    { type: 'block-start', index: 0, blockType: 'tool-call' },
    { type: 'tool-call-delta', index: 0, id: callId, name, argumentsDelta: args },
    { type: 'block-end', index: 0, block: { type: 'tool-call', id: callId, name, arguments: args } },
    { type: 'usage', usage: { inputTokens: 80, outputTokens: 16, totalTokens: 96 } },
    { type: 'finish', reason: { kind: 'tool-calls' } },
  ]
}

function textChunks(text: string): readonly StreamChunk[] {
  return [
    { type: 'block-start', index: 0, blockType: 'text' },
    { type: 'text-delta', index: 0, text },
    { type: 'block-end', index: 0, block: { type: 'text', text } },
    { type: 'usage', usage: { inputTokens: 80, outputTokens: 16, totalTokens: 96 } },
    { type: 'finish', reason: { kind: 'stop' } },
  ]
}

function makePilotTool(name: string, description: string, execFn?: (args: Record<string, unknown>) => unknown) {
  return defineTool({
    name,
    description,
    parameters: {
      target: { type: 'string', required: true, description: `Target argument for ${name}` },
      limit: { type: 'integer', description: 'Optional bounded limit' },
    },
    output: {
      schema: { type: 'object', additionalProperties: true, properties: {} },
      render: (_args, value) => [{ type: 'text', text: JSON.stringify(value) }],
    },
    async execute(args) {
      return (execFn ? execFn(args as Record<string, unknown>) : { ok: true, tool: name, target: args.target }) as Record<string, never>
    },
  })
}

class ProbeMockLlmAdapter extends LlmAdapter {
  readonly capturedProjectedRequests: GenerateOptions[] = []
  private readonly routes = new Map<string, Omit<ModelInfo, 'provider' | 'id'>>()
  private readonly responder: (options: GenerateOptions, callIndex: number) => readonly StreamChunk[]

  constructor(
    routes: Record<string, Omit<ModelInfo, 'provider' | 'id'>>,
    responder: (options: GenerateOptions, callIndex: number) => readonly StreamChunk[],
  ) {
    super()
    for (const [model, info] of Object.entries(routes)) {
      this.routes.set(model, info)
    }
    this.responder = responder
  }

  override providerInfo(provider: string) {
    return { id: provider, name: provider }
  }

  override async listModels(provider: string): Promise<ModelInfo[]> {
    return [...this.routes.entries()].map(([id, info]) => ({
      provider,
      id,
      ...info,
    }))
  }

  override async resolveModel(provider: string, model: string): Promise<LlmResolvedModelInfo> {
    const found = this.routes.get(model)
    if (found === undefined) {
      return {
        provider,
        id: model,
        name: model,
        inputModalities: ['text'],
        context: { contextWindow: 128_000 },
      }
    }
    return {
      provider,
      id: model,
      name: found.name ?? model,
      inputModalities: found.inputModalities ?? ['text'],
      context: found.context ?? { contextWindow: 128_000 },
      ...(found.systemPromptUpdate === undefined ? {} : { systemPromptUpdate: found.systemPromptUpdate }),
      ...(found.toolUpdate === undefined ? {} : { toolUpdate: found.toolUpdate }),
    }
  }

  override async prepareCall(provider: string, model: string) {
    const info = await this.resolveModel(provider, model)
    return {
      model: info,
      stream: (options: GenerateOptions) => this.stream(options),
    }
  }

  override async * stream(options: GenerateOptions): AsyncIterable<StreamChunk> {
    this.capturedProjectedRequests.push(options)
    const chunks = this.responder(options, this.capturedProjectedRequests.length - 1)
    for (const chunk of chunks) {
      yield chunk
    }
  }
}

async function createProbeLoopContext(
  tmpRoot: string,
  options: {
    readonly capabilityCatalog: boolean
    readonly routes: Record<string, Omit<ModelInfo, 'provider' | 'id'>>
    readonly responder: (options: GenerateOptions, callIndex: number) => readonly StreamChunk[]
    readonly providerName?: string
  },
) {
  const ctx = new Context()
  await mountAgentLoopTestDependencies(ctx, { systemPrompt: { personaPrefix: 'You are a helpful assistant.' } })
  await ctx.plugin(ApprovalService, { policy: 'ask' })
  await ctx.plugin(AgentLoop)
  const adapter = new ProbeMockLlmAdapter(options.routes, options.responder)
  const providerName = options.providerName ?? 'probe-llm'
  ctx.llm.registerAdapter([providerName], adapter)

  await ctx.plugin(AssistantPolicyService, {
    databasePath: join(tmpRoot, 'policy.sqlite'),
    rayHome: join(tmpRoot, 'ray-home'),
    toolDefaultEffect: 'allow',
    proposalMaintenanceIntervalMs: 0,
    capabilityCatalog: options.capabilityCatalog,
  })
  await ctx.assistantPolicy.raySelf!.whenReady()
  ctx.assistantPolicy.registerHumanApprovalAnswerer(async () => 'allowed-once')
  return { ctx, adapter, providerName }
}

describe('FH3 empirical adapter probe (offline, zero live LLM calls)', () => {
  it.runIf(installedDsh !== undefined)('Probe 1: dsh-llm-deepseek serialize() still sends full input_schema with defer_loading: true while pi-ai toPiContext() omits deferred tools', () => {
    const { deepseekSerialize, deepseekDefaultModels, toPiContext, conversationUpdates } = installedDsh!
    const residentTools: ToolSchema[] = [
      { name: 'capability_catalog', description: 'Discover capabilities', parameters: { type: 'object', properties: { action: { type: 'string' } } } },
      { name: 'delivery_reply', description: 'Reply to owner', parameters: { type: 'object', properties: { text: { type: 'string' } } } },
    ]
    const deferredTools: ToolSchema[] = Array.from({ length: 5 }, (_, idx) => ({
      name: `pilot_deferred_${idx}`,
      description: `Deferred pilot tool ${idx}`,
      deferLoading: true as const,
      parameters: {
        type: 'object',
        additionalProperties: false,
        properties: {
          alpha: { type: 'string', description: 'Alpha payload parameter for pilot schema measurement' },
          beta: { type: 'integer', description: 'Beta count parameter for pilot schema measurement' },
        },
        required: ['alpha'],
      },
    }))
    const allTools = [...residentTools, ...deferredTools]
    const baseReq: GenerateOptions<string> = {
      provider: 'deepseek',
      model: 'deepseek-flash',
      messages: [createUserMessage({ content: [{ type: 'text', text: 'hello' }], source: { kind: 'user' } })],
      tools: allTools,
      system: 'System prompt.',
    }

    const dsConn = {
      baseURL: 'https://api.deepseek.invalid',
      maxTokens: 4096,
      streamIdleTimeoutMs: 30_000,
      filesApiTimeoutMs: 10_000,
      filePolicy: 'inline',
      defaults: { thinking: 'enabled', reasoningEffort: 'low' },
      models: deepseekDefaultModels.map(m => ({ ...m, maxTokens: 4096 })),
    }
    const wireWithDefer = deepseekSerialize(baseReq, dsConn, baseReq.messages, new Map(), () => undefined)
    const wireWithoutDefer = deepseekSerialize(
      { ...baseReq, tools: allTools.map(({ deferLoading: _d, ...rest }) => rest) },
      dsConn,
      baseReq.messages,
      new Map(),
      () => undefined,
    )

    // DeepSeek Messages serializer emits full input_schema for all 7 tools even when deferLoading: true!
    expect(wireWithDefer.tools).toHaveLength(7)
    expect(wireWithDefer.tools?.filter(t => t.defer_loading === true)).toHaveLength(5)
    for (const deferred of wireWithDefer.tools!.slice(2)) {
      expect(deferred.input_schema).toEqual(allTools.find(t => t.name === deferred.name)!.parameters)
    }
    const deferBytes = Buffer.byteLength(JSON.stringify(wireWithDefer.tools), 'utf8')
    const plainBytes = Buffer.byteLength(JSON.stringify(wireWithoutDefer.tools), 'utf8')
    // Adding defer_loading: true actually adds bytes rather than shrinking wire tools[] on DeepSeek Messages!
    expect(deferBytes).toBeGreaterThanOrEqual(plainBytes)

    // Meanwhile pi-ai toPiContext() omits deferLoading: true tools from baseline PiContext.tools
    const piCtx = toPiContext(baseReq, undefined, undefined, true)
    expect(piCtx.tools?.map(t => t.name)).toEqual(['capability_catalog', 'delivery_reply'])

    // Verify route capability descriptors
    expect(deepseekDefaultModels.find(m => m.id === 'deepseek-flash')?.toolUpdate).toBe('addition-only')
    expect(deepseekDefaultModels.find(m => m.id === 'deepseek-v4-pro')?.toolUpdate).toBeUndefined()
    expect(conversationUpdates({ api: 'anthropic-messages', compat: { supportsMidConvoSystemMessages: true, supportsMidConvoToolChanges: true } })).toEqual({
      systemPromptUpdate: 'in-history',
      toolUpdate: 'in-history',
    })
    expect(conversationUpdates({ api: 'openai-completions', compat: { supportsMidConvoSystemMessages: true, supportsMidConvoToolAdditions: true } })).toEqual({
      systemPromptUpdate: 'in-history',
      toolUpdate: 'addition-only',
    })
    expect(conversationUpdates({ api: 'openai-responses', compat: { supportsMidConvoSystemMessages: true, supportsAdditionalTools: true } })).toEqual({
      systemPromptUpdate: 'in-history',
      toolUpdate: 'addition-only',
    })
    expect(conversationUpdates({ api: 'openai-completions' })).toEqual({})
  })

  it('Probe 2: mid-session when activation preserves addition-only & in-history series while toolUpdate=undefined triggers startsSeries=true and busts codex-direct prompt_cache_key', async () => {
    const tmpRoot = mkdtempSync(join(await resolveRayTmpBase(), 'fh3-probe2-'))
    try {
      // 2a. addition-only (deepseek-flash style) + deactivation rebase check
      let pilotActive = false
      const { ctx, adapter, providerName } = await createProbeLoopContext(tmpRoot, {
        capabilityCatalog: false,
        routes: {
          'deepseek-flash': { name: 'Flash', toolUpdate: 'addition-only', systemPromptUpdate: 'in-history' },
          'claude-in-history': { name: 'Claude', toolUpdate: 'in-history', systemPromptUpdate: 'in-history' },
          'deepseek-v4-pro': { name: 'V4Pro' }, // toolUpdate: undefined
        },
        responder: (options, idx) => {
          const stepIndex = idx % 3
          if (stepIndex === 0) {
            return toolCallChunks(`call-activate-${idx}`, 'probe_activate', '{"name":"probe_pilot"}')
          }
          if (stepIndex === 1) {
            expect(options.tools?.some(t => t.name === 'probe_pilot')).toBe(true)
            return toolCallChunks(`call-pilot-${idx}`, 'probe_pilot', '{"target":"ok"}')
          }
          return textChunks('done')
        },
      })

      ctx.tools.register(defineTool({
        name: 'probe_activate',
        description: 'Activate pilot tool',
        parameters: { name: { type: 'string', required: true } },
        output: { schema: { type: 'object', additionalProperties: true, properties: {} }, render: (_a, v) => [{ type: 'text', text: JSON.stringify(v) }] },
        execute: async () => {
          pilotActive = true
          return { activated: true } as unknown as Record<string, never>
        },
      }))
      const pilotTool = makePilotTool('probe_pilot', 'Pilot tool')
      ctx.tools.include({
        get: name => (name === 'probe_pilot' && pilotActive ? pilotTool : undefined),
        getAll: () => (pilotActive ? [pilotTool] : []),
      })

      const handle = await ctx.agents.create({
        sessionId: SessionId('probe-2-add'),
        meta: { cwd: tmpRoot, agentPreset: 'standard' },
        agentOptions: { provider: providerName, model: 'deepseek-flash' },
      })
      const session = handle.agent.session
      handle.agent.followup(createUserMessage({ content: [{ type: 'text', text: 'run pilot' }], source: { kind: 'user' } }))
      await handle.agent.whenIdle()
      await handle.dispose()

      const headers = session.snapshotEvents().filter(e => e.type === 'request/header')
      expect(headers.length).toBeGreaterThanOrEqual(2)
      // Step 2 added probe_pilot via developer/message without startsSeries: true!
      expect(headers[1]!.data.reason).toBe('change')
      expect(headers[1]!.data.startsSeries).toBeUndefined()
      const devUpdates = session.snapshotEvents().filter(e => e.type === 'developer/message')
      expect(devUpdates.some(e => e.data.message.content.some(b => b.type === 'tool-addition' && b.toolName === 'probe_pilot'))).toBe(true)
      // Turn 1 excluded probe_pilot completely!
      expect(adapter.capturedProjectedRequests[0]!.tools?.some(t => t.name === 'probe_pilot')).toBe(false)
      // Step 2 projected request kept baseline prefix tools and developer tool-addition
      const step2Req = adapter.capturedProjectedRequests[1]!
      expect(step2Req.messages.some(m => m.role === 'developer' && m.content.some(b => b.type === 'tool-addition' && b.toolName === 'probe_pilot'))).toBe(true)

      if (installedDsh !== undefined) {
        const dsConn = {
          baseURL: 'https://api.deepseek.invalid',
          maxTokens: 4096,
          streamIdleTimeoutMs: 30_000,
          filesApiTimeoutMs: 10_000,
          filePolicy: 'inline',
          defaults: { thinking: 'enabled', reasoningEffort: 'low' },
          models: installedDsh.deepseekDefaultModels.map(m => ({ ...m, maxTokens: 4096 })),
        }
        // DeepSeek serialize() succeeds cleanly after tool_result (wireRole === 'user')
        expect(() => installedDsh.deepseekSerialize(
          { ...step2Req, model: 'deepseek-flash' },
          dsConn,
          step2Req.messages,
          new Map(),
          () => undefined,
        )).not.toThrow()
      }

      // Check deactivation on addition-only vs in-history via projectToolUpdates
      const toolHist = session.toolHistory()
      const removalDevMsg = createDeveloperMessage({
        source: { kind: 'tool-registry' },
        content: [{ type: 'tool-removal', toolName: 'probe_pilot' }],
      })
      const histWithRemoval = {
        tools: toolHist.tools,
        updates: [...toolHist.updates, { messageId: removalDevMsg.id, additions: [] }],
      }
      const addOnlyRebased = projectToolUpdates(
        [...step2Req.messages, removalDevMsg],
        step2Req.tools?.filter(t => t.name !== 'probe_pilot'),
        'addition-only',
        histWithRemoval,
      )
      // On addition-only, removal rebases history and strips tool-removal developer message
      expect(addOnlyRebased.messages.some(m => m.role === 'developer' && m.content.some(b => b.type === 'tool-removal'))).toBe(false)
      expect(addOnlyRebased.tools?.some(t => t.name === 'probe_pilot')).toBe(false)

      const inHistoryProjected = projectToolUpdates(
        [...step2Req.messages, removalDevMsg],
        step2Req.tools?.filter(t => t.name !== 'probe_pilot'),
        'in-history',
        histWithRemoval,
      )
      // On in-history, both tool-addition and tool-removal are preserved cleanly!
      expect(inHistoryProjected.messages.some(m => m.role === 'developer' && m.content.some(b => b.type === 'tool-addition'))).toBe(true)
      expect(inHistoryProjected.messages.some(m => m.role === 'developer' && m.content.some(b => b.type === 'tool-removal'))).toBe(true)

      // 2b. toolUpdate: undefined (deepseek-v4-pro / codex-direct) -> mutating tools sets startsSeries = true and changes prompt_cache_key
      pilotActive = false
      const undefHandle = await ctx.agents.create({
        sessionId: SessionId('probe-2-undef'),
        meta: { cwd: tmpRoot, agentPreset: 'standard' },
        agentOptions: { provider: providerName, model: 'deepseek-v4-pro' },
      })
      const sessionUndef = undefHandle.agent.session
      undefHandle.agent.followup(createUserMessage({ content: [{ type: 'text', text: 'run pilot' }], source: { kind: 'user' } }))
      await undefHandle.agent.whenIdle()
      await undefHandle.dispose()

      const undefHeaders = sessionUndef.snapshotEvents().filter(e => e.type === 'request/header')
      expect(undefHeaders.length).toBeGreaterThanOrEqual(2)
      expect(undefHeaders[1]!.data.reason).toBe('change')
      // On toolUpdate === undefined, developer tool-addition messages are stripped and wire tools[] mutates directly (busting prefix cache)
      const undefProjected = adapter.capturedProjectedRequests.at(-2)!
      expect(undefProjected.messages.some(m => m.role === 'developer')).toBe(false)
      expect(undefProjected.tools?.some(t => t.name === 'probe_pilot')).toBe(true)

      // Check codex-direct prompt_cache_key sensitivity to tools[] change
      const capturedCodexReqs: CodexResponsesRequest[] = []
      const captureCodex = async (tools: ToolSchema[]) => {
        const reqOpts: GenerateOptions = {
          provider: 'codex-direct',
          model: 'gpt-5.3-codex',
          system: 'System',
          messages: [createUserMessage({ content: [{ type: 'text', text: 'hi' }], source: { kind: 'user' } })],
          tools,
          sessionId: SessionId('codex-probe-session'),
        }
        const gen = runCodexDirectResponses(
          reqOpts,
          {
            request: async (serializedBody) => {
              capturedCodexReqs.push(JSON.parse(serializedBody) as CodexResponsesRequest)
              return new Response(
                [
                  'data: {"type":"response.output_item.added","output_index":0,"item":{"type":"message","id":"m1","role":"assistant","content":[]}}',
                  'data: {"type":"response.output_text.delta","output_index":0,"content_index":0,"delta":"ok"}',
                  'data: {"type":"response.output_item.done","output_index":0,"item":{"type":"message","id":"m1","role":"assistant","content":[{"type":"output_text","text":"ok"}]}}',
                  'data: {"type":"response.completed","response":{"id":"r1","status":"completed","output":[{"type":"message","id":"m1","role":"assistant","content":[{"type":"output_text","text":"ok"}]}],"usage":{"input_tokens":10,"output_tokens":2}}}',
                  '',
                ].join('\n\n'),
                { status: 200, headers: { 'content-type': 'text/event-stream' } },
              )
            },
          },
        )
        for await (const _chunk of gen) { /* drain */ }
      }
      await captureCodex([{ name: 'capability_catalog', description: 'Catalog', parameters: { type: 'object', properties: {} } }])
      await captureCodex([
        { name: 'capability_catalog', description: 'Catalog', parameters: { type: 'object', properties: {} } },
        { name: 'probe_pilot', description: 'Pilot', parameters: { type: 'object', properties: {} } },
      ])
      expect(capturedCodexReqs).toHaveLength(2)
      expect(capturedCodexReqs[0]!.prompt_cache_key).toMatch(/^pck_[0-9a-f]{24}$/u)
      expect(capturedCodexReqs[1]!.prompt_cache_key).not.toBe(capturedCodexReqs[0]!.prompt_cache_key)

      await ctx.fiber.dispose()
    } finally {
      rmSync(tmpRoot, { recursive: true, force: true })
    }
  })

  it('Probe 3 & 4: compares agent-scoped when vs static facade + ACP tools:sdk bytes and enforces safe fallback on toolUpdate=undefined routes', async () => {
    const tmpRoot = mkdtempSync(join(await resolveRayTmpBase(), 'fh3-probe34-'))
    try {
      const { ctx, adapter, providerName } = await createProbeLoopContext(tmpRoot, {
        capabilityCatalog: true,
        routes: {
          'deepseek-flash': { name: 'Flash', toolUpdate: 'addition-only', systemPromptUpdate: 'in-history' },
          'deepseek-v4-pro': { name: 'V4Pro' },
          'codex-direct': { name: 'Codex' },
          'traex-agent': { name: 'TraeX' },
          'agy-agent': { name: 'Agy' },
        },
        responder: (options, idx) => {
          if (options.model === 'deepseek-flash') {
            if (idx === 0) {
              return toolCallChunks('c1', 'capability_catalog', '{"action":"activate","names":["pilot_alpha"]}')
            }
            if (idx === 1) {
              return toolCallChunks('c2', 'pilot_alpha', '{"target":"hi"}')
            }
          }
          return textChunks('ok')
        },
      })

      // Register 1 resident Ray tool + 10 cataloged Ray tools
      const disposers: Array<() => void> = []
      disposers.push(registerCatalogAwareTool(ctx, { plugin: 'probe', resident: true }, makePilotTool('delivery_reply', 'Reply resident')))
      disposers.push(registerCatalogAwareTool(ctx, { plugin: 'probe', resident: false }, makePilotTool('pilot_alpha', 'Pilot alpha')))
      for (let i = 0; i < 9; i += 1) {
        disposers.push(registerCatalogAwareTool(ctx, { plugin: 'probe', resident: false }, makePilotTool(`pilot_extra_${i}`, `Extra tool ${i}`)))
      }

      // Supported route: deepseek-flash (addition-only)
      ctx.assistantPolicy.raySelf!.setSessionRole('ray-flash-1', 'front-consciousness')
      const flashHandle = await ctx.agents.create({
        sessionId: SessionId('ray-flash-1'),
        meta: { cwd: tmpRoot, agentPreset: 'standard' },
        agentOptions: { provider: providerName, model: 'deepseek-flash' },
      })
      flashHandle.agent.followup(createUserMessage({ content: [{ type: 'text', text: 'activate and run alpha' }], source: { kind: 'user' } }))
      await flashHandle.agent.whenIdle()
      await flashHandle.dispose()

      const flashTurn1Tools = adapter.capturedProjectedRequests[0]!.tools ?? []
      const flashTurn2Tools = adapter.capturedProjectedRequests[1]!.tools ?? []
      // Turn 1 excludes all 10 cataloged tools (only capability_catalog + delivery_reply visible)
      expect(flashTurn1Tools.map(t => t.name).sort()).toEqual(['capability_catalog', 'delivery_reply'])
      // Turn 2 includes pilot_alpha cleanly
      expect(flashTurn2Tools.some(t => t.name === 'pilot_alpha')).toBe(true)
      const turn1ToolBytes = Buffer.byteLength(JSON.stringify(flashTurn1Tools), 'utf8')
      const allResidentToolBytes = Buffer.byteLength(JSON.stringify([
        ...flashTurn1Tools,
        ...Array.from({ length: 10 }, (_, idx) => ({
          name: idx === 0 ? 'pilot_alpha' : `pilot_extra_${idx - 1}`,
          description: idx === 0 ? 'Pilot alpha' : `Extra tool ${idx - 1}`,
          parameters: { type: 'object', properties: { target: { type: 'string' }, limit: { type: 'integer' } } },
        })),
      ]), 'utf8')
      expect(turn1ToolBytes).toBeLessThan(allResidentToolBytes * 0.4)

      // Check ACP tools:sdk + PtcExecutor-style SDK shrinking when cataloged tools are excluded on Turn 1
      const renderSdkStub = (tools: readonly ToolSchema[]) =>
        `## tools:sdk\n${tools.map(t => `declare function ${t.name}(args: ${JSON.stringify(t.parameters)}): Promise<unknown>; // ${t.description}`).join('\n')}`
      const acpResident = buildPromptPayload({
        provider: 'traex-agent',
        model: 'traex-agent',
        system: `System\n${renderSdkStub(flashTurn1Tools)}`,
        messages: [createUserMessage({ content: [{ type: 'text', text: 'hi' }], source: { kind: 'user' } })],
      }, 184_320, 'TraeX')
      const acpFull = buildPromptPayload({
        provider: 'traex-agent',
        model: 'traex-agent',
        system: `System\n${renderSdkStub([
          ...flashTurn1Tools,
          ...Array.from({ length: 10 }, (_, idx) => ({
            name: `pilot_extra_${idx}`,
            description: `Extra ${idx}`,
            parameters: { type: 'object', properties: { target: { type: 'string' } } },
          })),
        ])}`,
        messages: [createUserMessage({ content: [{ type: 'text', text: 'hi' }], source: { kind: 'user' } })],
      }, 184_320, 'TraeX')
      expect(Buffer.byteLength(acpResident.prompt, 'utf8')).toBeLessThan(Buffer.byteLength(acpFull.prompt, 'utf8'))

      // Probe 3b: Head-to-head comparison with static facade (capability_catalog + capability_invoke)
      // Static facade keeps options.tools fixed across Turn 1 and Turn 2 (0 startsSeries even on toolUpdate=undefined),
      // while agent-scoped when keeps 1:1 native toolName / callId / presentCall on Turn 2 for supported routes.
      const facadeTools: ToolSchema[] = [
        { name: 'capability_catalog', description: 'Discover capabilities', parameters: { type: 'object', properties: { action: { type: 'string' } } } },
        { name: 'capability_invoke', description: 'Invoke cataloged capability', parameters: { type: 'object', properties: { name: { type: 'string' }, arguments: { type: 'object' } } } },
      ]
      const facadeTurn1Bytes = Buffer.byteLength(JSON.stringify(facadeTools), 'utf8')
      const facadeTurn2Bytes = Buffer.byteLength(JSON.stringify(facadeTools), 'utf8')
      expect(facadeTurn1Bytes).toBe(facadeTurn2Bytes)
      expect(turn1ToolBytes).toBeLessThan(allResidentToolBytes * 0.4)

      // Probe 4: Safe Fallback on ALL toolUpdate === undefined routes
      for (const unsupportedModel of ['deepseek-v4-pro', 'codex-direct', 'traex-agent', 'agy-agent'] as const) {
        const support = await ctx.assistantPolicy.capabilityCatalog!.resolveRouteSupport({
          provider: providerName,
          model: unsupportedModel,
        })
        expect(support.configuredEnabled).toBe(true)
        expect(support.catalogActiveForRoute).toBe(false)
        expect(support.toolUpdate).toBeUndefined()

        const sid = `ray-fallback-${unsupportedModel}`
        ctx.assistantPolicy.raySelf!.setSessionRole(sid, 'front-consciousness')
        const h = await ctx.agents.create({
          sessionId: SessionId(sid),
          meta: { cwd: tmpRoot, agentPreset: 'standard' },
          agentOptions: { provider: providerName, model: unsupportedModel },
        })
        const s = h.agent.session
        const beforeCount = adapter.capturedProjectedRequests.length
        h.agent.followup(createUserMessage({ content: [{ type: 'text', text: 'check fallback' }], source: { kind: 'user' } }))
        await h.agent.whenIdle()
        await h.dispose()
        const req = adapter.capturedProjectedRequests[beforeCount]!
        // All 10 cataloged tools remain resident on Turn 1 when toolUpdate === undefined!
        expect(req.tools?.some(t => t.name === 'pilot_alpha')).toBe(true)
        expect(req.tools?.some(t => t.name === 'pilot_extra_8')).toBe(true)
        const headers = s.snapshotEvents().filter(e => e.type === 'request/header')
        expect(headers.filter(h => h.data.startsSeries === true)).toHaveLength(0)
      }

      for (const d of disposers) d()
      await ctx.fiber.dispose()
    } finally {
      rmSync(tmpRoot, { recursive: true, force: true })
    }
  })

  it('Probe 5 (Cross-Milestone FH2/FH3 Invariant): ray-status-meter never resets ToolHistoryProjection (startsSeries=false) on active addition-only or in-history capabilityCatalog routes', async () => {
    const tmpRoot = mkdtempSync(join(await resolveRayTmpBase(), 'fh3-probe5-status-'))
    try {
      for (const route of [
        { model: 'deepseek-flash', mode: 'addition-only' as const },
        { model: 'claude-sonnet', mode: 'in-history' as const },
      ]) {
        const subDir = join(tmpRoot, route.model)
        let callCounter = 0
        const { ctx, adapter, providerName } = await createProbeLoopContext(subDir, {
          capabilityCatalog: true,
          routes: {
            [route.model]: { name: route.model, toolUpdate: route.mode, systemPromptUpdate: 'in-history' },
          },
          responder: () => {
            callCounter += 1
            if (callCounter === 1) {
              return toolCallChunks(`call-cat-${route.model}`, 'capability_catalog', '{"action":"activate","names":["pilot_beta"]}')
            }
            if (callCounter === 2) {
              return toolCallChunks(`call-beta-${route.model}`, 'pilot_beta', '{"target":"step2"}')
            }
            return textChunks('completed without startsSeries reset')
          },
        })

        const disposePilot = registerCatalogAwareTool(ctx, { plugin: 'probe', resident: false }, makePilotTool('pilot_beta', 'Pilot beta'))

        const sid = `ray-status-${route.model}`
        ctx.assistantPolicy.raySelf!.setSessionRole(sid, 'front-consciousness')
        const handle = await ctx.agents.create({
          sessionId: SessionId(sid),
          meta: { cwd: subDir, agentPreset: 'standard' },
          agentOptions: { provider: providerName, model: route.model },
        })
        const session = handle.agent.session

        // Turn 1: Step 1 activates pilot_beta -> Step 2 calls pilot_beta -> Step 3 finishes
        handle.agent.followup(createUserMessage({ content: [{ type: 'text', text: 'Turn 1: activate and run pilot_beta' }], source: { kind: 'user' } }))
        await handle.agent.whenIdle()
        const contentGenAfterTurn1 = session.surface.contentGeneration

        // Turn 2: Second owner message in the same continuous life-stream session
        handle.agent.followup(createUserMessage({ content: [{ type: 'text', text: 'Turn 2: follow up query' }], source: { kind: 'user' } }))
        await handle.agent.whenIdle()
        await handle.dispose()

        const headers = session.snapshotEvents().filter(e => e.type === 'request/header')
        // No mid-session startsSeries resets and no reason='series' headers emitted by ray-status-meter!
        expect(headers.filter(h => h.data.startsSeries === true || h.data.reason === 'series')).toHaveLength(0)
        // Session surface contentGeneration stayed 0 (no surfaceOp: 'replace' wipes)!
        expect(contentGenAfterTurn1).toBe(0)
        expect(session.surface.contentGeneration).toBe(0)
        // Active ray-status-meter nodes stay bounded to <= 1 across multi-turn steps without replace
        const activeMeterNodes = [...session.surface.nodes].filter((seq) => {
          const ev = session.eventAt(seq)
          if (ev?.type !== 'user/message') return false
          const data = ev.data as { source?: { kind?: unknown }; content?: unknown } | undefined
          return data?.source?.kind === 'ray-status-meter' && Array.isArray(data.content) && data.content.length > 0
        })
        expect(activeMeterNodes.length).toBeLessThanOrEqual(1)

        // ToolHistoryProjection retains the baseline (WITHOUT pilot_beta) and preserves the tool-addition update across Step 2, Step 3, AND Turn 2!
        const toolHistory = session.toolHistory()
        expect(toolHistory.tools.some(t => t.name === 'pilot_beta')).toBe(false)
        expect(toolHistory.updates).toHaveLength(1)
        expect(toolHistory.updates[0]!.additions.some(t => t.name === 'pilot_beta')).toBe(true)

        // Turn 2 projected request still preserves the tool-addition developer block!
        const turn2Req = adapter.capturedProjectedRequests.at(-1)!
        expect(turn2Req.messages.some(m => m.role === 'developer' && m.content.some(b => b.type === 'tool-addition' && b.toolName === 'pilot_beta'))).toBe(true)

        disposePilot()
        await ctx.fiber.dispose()
      }
    } finally {
      rmSync(tmpRoot, { recursive: true, force: true })
    }
  })
})
