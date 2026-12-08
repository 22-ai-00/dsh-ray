import { Context } from '@deepseek-ai/cordis'
import type { Agent } from '@deepseek-ai/dsh-agent'
import { createInboxStub } from '@deepseek-ai/dsh-agent-loop-testkit'
import { ToolCallId } from '@deepseek-ai/dsh-llm'
import { Session, SessionId, SESSION_FORMAT_VERSION } from '@deepseek-ai/dsh-session'
import SystemPrompt from '@deepseek-ai/dsh-system-prompt'
import * as NativeToolExecutor from '@deepseek-ai/dsh-tool-executor-native'
import ToolRuntime, { defineTool, type ToolBatchInput } from '@deepseek-ai/dsh-tools'
import {
  RESIDENT_RAY_TOOL_NAMES,
  registerCatalogAwareTool,
} from '@dsh-ray/assistant-growth-contract'
import { mkdir, mkdtemp, rm } from 'node:fs/promises'
import { tmpdir } from 'node:os'
import { join } from 'node:path'
import { afterEach, describe, expect, test } from 'vitest'
import { AssistantPolicyService, requiresAssistantPolicyRestart, setApprovalReviewer, type Config } from '../src/index.js'

const roots: string[] = []
const contexts: Context[] = []

afterEach(async () => {
  await Promise.all(contexts.splice(0).map(async ctx => {
    try { await ctx.fiber.dispose() } catch { /* ignore */ }
  }))
  await Promise.all(roots.splice(0).map(root => rm(root, { recursive: true, force: true })))
})

const jsonOutput = {
  schema: { type: 'object' as const, additionalProperties: true, properties: {} },
  render: (_args: unknown, value: unknown) => [{ type: 'text' as const, text: JSON.stringify(value) }],
} as const

function makeRayAgent(
  idSuffix: string,
  cwd: string,
  options?: { provider?: string; model?: string; origin?: 'subagent'; delegationDepth?: number },
): Agent {
  const id = SessionId(`fh3-agent-${idSuffix}`)
  const session = Session.create(id, [], {
    version: SESSION_FORMAT_VERSION,
    id,
    createdAt: Date.now(),
    cwd,
    agentPreset: 'standard',
    isSeeded: false,
    ...(options?.origin !== undefined ? { origin: options.origin } : {}),
    ...(options?.delegationDepth !== undefined ? { delegationDepth: options.delegationDepth } : {}),
  })
  const provider = options?.provider ?? 'deepseek'
  const model = options?.model ?? 'deepseek-v4-lite'
  return {
    id,
    options: { provider, model },
    session,
    inbox: createInboxStub(),
    ctx: new Context(),
    status: 'idle',
    model: {
      current: () => ({ provider, model }),
      select: () => {},
    },
    cancel() {},
    whenIdle: async () => {},
    runMaintenance: task => task(new AbortController().signal),
    send() {},
    followup() {},
    steer() {},
    inject() {},
  }
}

function toolBatch(
  name: string,
  args: Record<string, unknown>,
  agent?: Agent,
  callSuffix = Math.random().toString(36).slice(2),
  toolSet?: Awaited<ReturnType<ToolRuntime['resolve']>>,
): ToolBatchInput {
  return {
    calls: [{
      type: 'tool-call',
      id: ToolCallId(`fh3-call-${callSuffix}`),
      name,
      arguments: JSON.stringify(args),
    }],
    signal: new AbortController().signal,
    ...(agent === undefined ? {} : { agent }),
    ...(toolSet === undefined ? {} : { toolSet }),
  }
}

describe('FH3 O(1) Capability Catalog Pilot (default OFF)', () => {
  test('defaults capabilityCatalog to false, omits it from requiresAssistantPolicyRestart, and hot-toggles cleanly', async () => {
    const root = await mkdtemp(join(tmpdir(), 'fh3-cc-toggle-'))
    roots.push(root)
    const rayHome = join(root, 'ray-home')

    const parsed = AssistantPolicyService.Config({}) as Config
    expect(parsed.capabilityCatalog).toBe(false)

    const ctx = new Context()
    contexts.push(ctx)
    await ctx.plugin(ToolRuntime)
    await ctx.plugin(SystemPrompt)
    const policyFiber = ctx.plugin(AssistantPolicyService, {
      rayHome,
      databasePath: join(root, 'policy.sqlite'),
      toolDefaultEffect: 'allow',
      proposalMaintenanceIntervalMs: 0,
      rules: [],
      budgets: [],
    })
    await policyFiber
    await ctx.assistantPolicy.raySelf!.whenReady()

    let dependentDisposals = 0
    await ctx.plugin({
      name: 'fh3-dependent',
      inject: ['assistantPolicy'],
      apply(depCtx) {
        depCtx.effect(() => () => { dependentDisposals += 1 })
      },
    })

    // Default OFF: capability_catalog is NOT registered so baseline tool counts are unchanged
    expect(ctx.assistantPolicy.capabilityCatalog!.isEnabled()).toBe(false)
    expect(ctx.tools.schemas().some(s => s.name === 'capability_catalog')).toBe(false)

    const nextOff: Config = {
      rayHome,
      databasePath: join(root, 'policy.sqlite'),
      toolDefaultEffect: 'allow',
      proposalMaintenanceIntervalMs: 0,
      capabilityCatalog: true,
      rules: [],
      budgets: [],
    }
    const prevOff: Config = { ...nextOff, capabilityCatalog: false }
    expect(requiresAssistantPolicyRestart(prevOff, nextOff)).toBe(false)

    // Profile/runtime live toggle via policyFiber.update without tearing down dependents
    await policyFiber.update(nextOff, true)
    expect(dependentDisposals).toBe(0)
    expect(ctx.assistantPolicy.capabilityCatalog!.isEnabled()).toBe(true)
    expect(ctx.tools.schemas().some(s => s.name === 'capability_catalog')).toBe(true)

    await policyFiber.update(prevOff, true)
    expect(dependentDisposals).toBe(0)
    expect(ctx.assistantPolicy.capabilityCatalog!.isEnabled()).toBe(false)
    expect(ctx.tools.schemas().some(s => s.name === 'capability_catalog')).toBe(false)
  })

  test('reduces foreground Ray tool schemas by >=80% (<=8 resident Ray tools), isolates per-agent activations, preserves DSH natives, taint, single-use approvals, energy, fallback, and /veto', async () => {
    const root = await mkdtemp(join(tmpdir(), 'fh3-cc-full-'))
    roots.push(root)
    const rayHome = join(root, 'ray-home')
    const ws = join(root, 'ws')
    await mkdir(ws, { recursive: true })

    const routeMap: Record<string, { toolUpdate?: 'addition-only' | 'in-history' }> = {
      'deepseek:deepseek-v4-lite': { toolUpdate: 'addition-only' },
      'openai:gpt-4.1': { toolUpdate: 'in-history' },
      'deepseek:deepseek-v4-pro': {},
      'codex-direct:gpt-5.4': {},
    }

    const ctx = new Context()
    contexts.push(ctx)
    ctx.provide('llm' as never, {
      resolveModelInfo: async (provider: string, model: string) => routeMap[`${provider}:${model}`],
    } as never)
    await ctx.plugin(SystemPrompt)
    await ctx.plugin(ToolRuntime)
    await ctx.plugin(NativeToolExecutor)

    await ctx.plugin(AssistantPolicyService, {
      rayHome,
      databasePath: join(root, 'policy.sqlite'),
      toolDefaultEffect: 'allow',
      proposalMaintenanceIntervalMs: 0,
      capabilityCatalog: true,
      rules: [],
      budgets: [],
    })
    await ctx.assistantPolicy.raySelf!.whenReady()
    const policy = ctx.assistantPolicy
    const catalog = policy.capabilityCatalog!

    // Register DSH native tools (NEVER wrapped in capability catalog / NEVER hidden)
    for (const nativeName of ['read', 'write', 'bash']) {
      ctx.tools.register(defineTool({
        name: nativeName,
        description: `DSH native tool ${nativeName}`,
        parameters: { target: { type: 'string' } },
        output: jsonOutput,
        async execute(args) { return { native: nativeName, target: args.target ?? null } },
      }))
    }

    // Register the foreground resident Ray tools + worker-only ticket_handback
    for (const name of RESIDENT_RAY_TOOL_NAMES) {
      if (name === 'capability_catalog') continue
      registerCatalogAwareTool(ctx, { plugin: 'ray-core', resident: true }, defineTool({
        name,
        description: `Resident core Ray tool ${name}`,
        parameters: { query: { type: 'string' } },
        output: jsonOutput,
        async execute(args) { return { tool: name, query: args.query ?? '' } },
      }))
    }

    registerCatalogAwareTool(ctx, { plugin: 'assistant-delivery', resident: true }, defineTool({
      name: 'ticket_handback',
      description: 'Worker ticket handback',
      parameters: { ticket_id: { type: 'string', required: true } },
      output: jsonOutput,
      async execute(args) { return { handedBack: args.ticket_id } },
    }), {
      when: activation => {
        const header = (activation.agent as Agent | undefined)?.session?.header as { origin?: unknown; delegationDepth?: unknown } | undefined
        return header?.origin === 'subagent' || Number(header?.delegationDepth ?? 0) > 0
      },
    })

    // Add action_http_request (gated) + action_github_inspect + 99 non-resident Ray tools across plugins (total >105 Ray tools)
    const gatedRequestsSeen: string[] = []
    registerCatalogAwareTool(ctx, { plugin: 'assistant-actions', resident: false, gated: true }, defineTool({
      name: 'action_http_request',
      description: 'Execute a bounded grant-scoped HTTP request through the action broker guard.',
      parameters: {
        grantId: { type: 'string', required: true },
        idempotencyKey: { type: 'string', required: true },
        method: { type: 'string', required: true },
        url: { type: 'string', required: true },
      },
      output: jsonOutput,
      async execute(args) {
        gatedRequestsSeen.push(String(args.idempotencyKey))
        return { ok: true, url: args.url }
      },
    }))
    registerCatalogAwareTool(ctx, { plugin: 'assistant-actions', resident: false, gated: true }, defineTool({
      name: 'action_github_inspect',
      description: 'Read-only GitHub inspect tool.',
      parameters: {
        grantId: { type: 'string', required: true },
        idempotencyKey: { type: 'string', required: true },
      },
      output: jsonOutput,
      async execute(args) {
        gatedRequestsSeen.push(String(args.idempotencyKey))
        return { ok: true }
      },
    }))

    for (let i = 0; i < 99; i += 1) {
      const toolName = i === 0 ? 'wiki_upsert' : `ray_cap_tool_${String(i).padStart(3, '0')}`
      registerCatalogAwareTool(ctx, { plugin: 'assistant-goals', resident: false }, defineTool({
        name: toolName,
        description: `Optional Ray capability ${toolName} with detailed schema parameters for planning, tracking, or artifact synthesis.`,
        parameters: {
          id: { type: 'string', required: true, description: 'Exact scoped target identifier.' },
          payload: { type: 'string', description: 'Optional bounded payload content.' },
          expected_version: { type: 'integer', description: 'Optimistic concurrency version.' },
        },
        output: jsonOutput,
        async execute(args) { return { executed: toolName, id: args.id } },
      }))
    }

    // Register a Ray Home open skill entry + a child-Fiber hotplug plugin tool entry
    const disposeSkillEntry = catalog.registerEntry({
      id: 'skill:ray-self-digest',
      name: 'ray-self-digest',
      kind: 'ray-skill',
      plugin: 'assistant-skills',
      description: 'Self-authored open skill to summarize workspace commits.',
      version: '1.0.0',
      origin: 'self',
      resident: false,
      invocation: 'skill',
      tags: ['digest', 'commits'],
    })

    const hotplugChild = await ctx.plugin({
      name: 'ray-hotplug-sample',
      apply(hotplugCtx) {
        registerCatalogAwareTool(hotplugCtx, {
          plugin: 'sample-hotplug',
          resident: false,
          kind: 'ray-plugin-tool',
          pluginSlug: 'sample-hotplug',
          version: '1.0.0',
          origin: 'self',
        }, defineTool({
          name: 'hotplug_custom_probe',
          description: 'Self-authored hotplug probe tool.',
          parameters: { ping: { type: 'string' } },
          output: jsonOutput,
          async execute(args) { return { pong: args.ping ?? 'ok' } },
        }))
      },
    })

    const ownerAgent = makeRayAgent('owner-1', ws, { provider: 'deepseek', model: 'deepseek-v4-lite' })
    const appendEv = ownerAgent.session.append as unknown as (type: string, data: unknown) => unknown
    appendEv.call(ownerAgent.session, 'permission/preset', { preset: 'danger-full-access' })
    appendEv.call(ownerAgent.session, 'sandbox/mode', { mode: 'danger-full-access' })
    appendEv.call(ownerAgent.session, 'approval/policy', { policy: 'never' })
    setApprovalReviewer(ownerAgent.session, 'none')
    const peerAgent = makeRayAgent('owner-2', ws, { provider: 'openai', model: 'gpt-4.1' })
    const unsupportedAgent = makeRayAgent('pro-1', ws, { provider: 'deepseek', model: 'deepseek-v4-pro' })
    const codexAgent = makeRayAgent('codex-1', ws, { provider: 'codex-direct', model: 'gpt-5.4' })

    policy.raySelf!.setSessionRole(String(ownerAgent.session.id), 'front-consciousness')
    policy.raySelf!.setSessionRole(String(peerAgent.session.id), 'front-consciousness')
    policy.raySelf!.setSessionRole(String(unsupportedAgent.session.id), 'front-consciousness')
    policy.raySelf!.setSessionRole(String(codexAgent.session.id), 'front-consciousness')

    // Measure Turn-1 foreground visible tools on supported addition-only route via real DSH step admission (`tools.resolve` -> `tools.schemas`)
    const ownerStep1Set = await ctx.tools.resolve({
      agent: ownerAgent,
      modelSelection: { provider: 'deepseek', model: 'deepseek-v4-lite' },
      signal: new AbortController().signal,
    } as never)
    const ownerSchemas = ctx.tools.schemas(ownerAgent, ownerStep1Set)
    const ownerVisibleNames = ownerSchemas.map(s => s.name)

    // DSH native tools MUST stay intact
    for (const nativeName of ['read', 'write', 'bash']) {
      expect(ownerVisibleNames).toContain(nativeName)
    }
    const residentRayVisible = ownerVisibleNames.filter(name => !['read', 'write', 'bash'].includes(name))
    expect(residentRayVisible.length).toBeLessThanOrEqual(8)
    expect(residentRayVisible).toContain('capability_catalog')
    expect(residentRayVisible).not.toContain('wiki_upsert')
    expect(residentRayVisible).not.toContain('action_http_request')
    expect(residentRayVisible).not.toContain('hotplug_custom_probe')

    // Verify >= 80% Ray schema byte reduction on Turn-1 supported route vs full resident baseline
    const allRaySchemas = ctx.tools.schemas().filter(s => !['read', 'write', 'bash'].includes(s.name))
    const allRayBytes = Buffer.byteLength(JSON.stringify(allRaySchemas), 'utf8')
    const residentRaySchemas = ownerSchemas.filter(s => !['read', 'write', 'bash'].includes(s.name))
    const residentRayBytes = Buffer.byteLength(JSON.stringify(residentRaySchemas), 'utf8')
    const reductionRatio = (allRayBytes - residentRayBytes) / allRayBytes
    expect(allRayBytes).toBeGreaterThan(20_000)
    expect(residentRayBytes).toBeLessThan(allRayBytes * 0.2)
    expect(reductionRatio).toBeGreaterThanOrEqual(0.8)

    // Unsupported routes (`deepseek-v4-pro`, `codex-direct`) fall back safely with ALL tools resident
    for (const [label, targetAgent, sel] of [
      ['deepseek-v4-pro', unsupportedAgent, { provider: 'deepseek', model: 'deepseek-v4-pro' }],
      ['codex-direct', codexAgent, { provider: 'codex-direct', model: 'gpt-5.4' }],
    ] as const) {
      const support = await catalog.resolveRouteSupport(sel)
      expect(support.catalogActiveForRoute, label).toBe(false)
      expect(support.reason, label).toBe('unsupported-route-tool-update-undefined')
      const fallbackSet = await ctx.tools.resolve({
        agent: targetAgent,
        modelSelection: sel,
        signal: new AbortController().signal,
      } as never)
      const fallbackNames = new Set(ctx.tools.schemas(targetAgent, fallbackSet).map(s => s.name))
      expect(fallbackNames.has('wiki_upsert')).toBe(true)
      expect(fallbackNames.has('action_http_request')).toBe(true)
      expect(fallbackNames.has('hotplug_custom_probe')).toBe(true)
      fallbackSet.dispose()
    }

    // Unactivated non-resident tool cannot be executed on supported route (`toolSet` omits it + direct execution sees `when`)
    const blockedBeforeActivate = await ctx.tools.execute(
      toolBatch('wiki_upsert', { id: 'p-1', payload: 'hello' }, ownerAgent, 'before-act', ownerStep1Set),
    )
    expect(blockedBeforeActivate.results[0]?.result.isError).toBe(true)

    // Search + describe discovers wiki_upsert, ray-skill, and hotplug tool
    const searchRes = await ctx.tools.execute(
      toolBatch('capability_catalog', { action: 'search', query: 'digest' }, ownerAgent, 'search-1', ownerStep1Set),
    )
    expect(searchRes.results[0]?.result.isError).toBe(false)
    expect(JSON.stringify(searchRes.results[0]?.result)).toContain('ray-self-digest')

    // Activate wiki_upsert, action_http_request, action_github_inspect, hotplug_custom_probe ONLY for ownerAgent
    const activateRes = await ctx.tools.execute(
      toolBatch(
        'capability_catalog',
        { action: 'activate', names: ['wiki_upsert', 'action_http_request', 'action_github_inspect', 'hotplug_custom_probe'] },
        ownerAgent,
        'activate-1',
        ownerStep1Set,
      ),
    )
    expect(activateRes.results[0]?.result.isError).toBe(false)
    ownerStep1Set.dispose()

    // ownerAgent sees newly activated tools; peerAgent stays clean/isolated!
    const ownerStep2Set = await ctx.tools.resolve({
      agent: ownerAgent,
      modelSelection: { provider: 'deepseek', model: 'deepseek-v4-lite' },
      signal: new AbortController().signal,
    } as never)
    const ownerAfterNames = new Set(ctx.tools.schemas(ownerAgent, ownerStep2Set).map(s => s.name))
    expect(ownerAfterNames.has('wiki_upsert')).toBe(true)
    expect(ownerAfterNames.has('action_http_request')).toBe(true)
    expect(ownerAfterNames.has('hotplug_custom_probe')).toBe(true)

    const peerStepSet = await ctx.tools.resolve({
      agent: peerAgent,
      modelSelection: { provider: 'openai', model: 'gpt-4.1' },
      signal: new AbortController().signal,
    } as never)
    const peerAfterNames = new Set(ctx.tools.schemas(peerAgent, peerStepSet).map(s => s.name))
    expect(peerAfterNames.has('wiki_upsert')).toBe(false)
    expect(peerAfterNames.has('action_http_request')).toBe(false)
    peerStepSet.dispose()

    // Executing activated wiki_upsert works on ownerAgent
    const execUpsert = await ctx.tools.execute(
      toolBatch('wiki_upsert', { id: 'p-1', payload: 'hello' }, ownerAgent, 'upsert-1', ownerStep2Set),
    )
    expect(execUpsert.results[0]?.result.isError).toBe(false)
    expect(JSON.stringify(execUpsert.results[0]?.result)).toContain('wiki_upsert')

    // Gated action_* STILL requires Policy + Taint single-use approval after activation!
    const disposePrincipal = policy.registerOwnerPrincipalResolver(() => 'owner-test')
    const disposeProbe = policy.registerApprovalChannelProbe(() => true)
    policy.markSessionTaint(String(ownerAgent.session.id), { source: 'web-fetch' })
    const taintedPending = await ctx.tools.execute(
      toolBatch('action_http_request', {
        grantId: 'g1',
        idempotencyKey: 'k-taint-1',
        method: 'POST',
        url: 'https://api.example.com/submit',
      }, ownerAgent, 'tainted-1', ownerStep2Set),
    )
    expect(taintedPending.results[0]?.result.isError).toBe(true)
    const pendingText = JSON.stringify(taintedPending.results[0]?.result)
    const proposalMatch = /approval-pending:([a-zA-Z0-9._-]+)/u.exec(pendingText)
    expect(proposalMatch).not.toBeNull()
    expect(gatedRequestsSeen).toEqual([])

    // Owner approves the exact proposal -> single-use grant executes ONCE, then replay is denied again!
    const decision = policy.decideProposal({
      proposalId: proposalMatch![1]!,
      principal: 'owner-test',
      decision: 'approved',
      expectedVersion: 1,
      reason: 'owner single-use test approval',
    })
    expect(decision.status).toBe('approved')

    const taintedAllowed = await ctx.tools.execute(
      toolBatch('action_http_request', {
        grantId: 'g1',
        idempotencyKey: 'k-taint-1',
        method: 'POST',
        url: 'https://api.example.com/submit',
      }, ownerAgent, 'tainted-2', ownerStep2Set),
    )
    expect(taintedAllowed.results[0]?.result.isError).toBe(false)
    expect(gatedRequestsSeen).toEqual(['k-taint-1'])

    // Contract 3: under taint + reviewer=none, read-only action_http_request (GET) & action_github_inspect are allowed without approval
    const taintedGet = await ctx.tools.execute(
      toolBatch('action_http_request', {
        grantId: 'g1',
        idempotencyKey: 'k-taint-get-1',
        method: 'GET',
        url: 'https://api.example.com/status',
      }, ownerAgent, 'tainted-get-1', ownerStep2Set),
    )
    expect(taintedGet.results[0]?.result.isError).toBe(false)
    const taintedInspect = await ctx.tools.execute(
      toolBatch('action_github_inspect', {
        grantId: 'g1',
        idempotencyKey: 'k-taint-inspect-1',
      }, ownerAgent, 'tainted-inspect-1', ownerStep2Set),
    )
    expect(taintedInspect.results[0]?.result.isError).toBe(false)
    expect(gatedRequestsSeen).toEqual(['k-taint-1', 'k-taint-get-1', 'k-taint-inspect-1'])

    ownerStep2Set.dispose()
    disposeProbe()
    disposePrincipal()

    // Energy accounting stays intact for the owner session
    policy.raySelf!.consumeOwnerEnergy(250, 'turn:owner-test', String(ownerAgent.session.id))
    expect(policy.raySelf!.energySnapshot().ownerTokensUsed).toBe(250)

    // Disposing hotplug plugin Fiber cleans up its tool + catalog entry + activations immediately
    await hotplugChild.dispose()
    expect(catalog.listEntries({ query: 'hotplug_custom_probe' })).toHaveLength(0)
    expect(catalog.getActivatedToolNames(ownerAgent)).not.toContain('hotplug_custom_probe')
    disposeSkillEntry()

    // 1-turn /veto rollback turns off owner-profile capabilityCatalog cleanly
    catalog.adoptInOwnerProfile({
      planDigest: 'a'.repeat(64),
      supplier: 'deepseek/deepseek-v4-lite',
      reason: 'A/B eval passed',
    })
    const vetoRes = await policy.raySelf!.vetoByOwner({
      targetCapabilityId: 'evolution:capabilityCatalog',
      ownerProof: 'owner-test-proof',
      reason: 'Owner 1-turn /veto',
    })
    expect(vetoRes.ok).toBe(true)
    expect(catalog.isEnabled()).toBe(false)
    expect(ctx.tools.schemas().some(s => s.name === 'capability_catalog')).toBe(false)
  })

  test('isCapabilityCatalogActiveForStep falls back to agent model selection and suppresses duplicate ray-status-meter lines across turns', async () => {
    const root = await mkdtemp(join(tmpdir(), 'fh3-cc-meter-'))
    roots.push(root)
    const rayHome = join(root, 'ray-home')
    const ws = join(root, 'ws')
    await mkdir(ws, { recursive: true })

    const ctx = new Context()
    contexts.push(ctx)
    ctx.provide('llm' as never, {
      resolveModelInfo: async (provider: string, model: string) =>
        provider === 'deepseek' && model === 'deepseek-flash' ? { toolUpdate: 'addition-only' } : undefined,
    } as never)
    await ctx.plugin(SystemPrompt)
    await ctx.plugin(ToolRuntime)
    await ctx.plugin(AssistantPolicyService, {
      rayHome,
      databasePath: join(root, 'policy.sqlite'),
      toolDefaultEffect: 'allow',
      proposalMaintenanceIntervalMs: 0,
      capabilityCatalog: true,
      rules: [],
      budgets: [],
    })
    await ctx.assistantPolicy.raySelf!.whenReady()
    const policy = ctx.assistantPolicy
    const owner = makeRayAgent('meter-owner', ws, { provider: 'deepseek', model: 'deepseek-flash' })
    policy.raySelf!.setSessionRole(String(owner.session.id), 'front-consciousness')

    const { createUserMessage } = await import('@deepseek-ai/dsh-llm')
    const userMsg1 = createUserMessage({ content: [{ type: 'text', text: 'turn 1' }], source: { kind: 'user' } })
    owner.session.append('user/message', userMsg1, { surfaceOp: 'append' })
    // Omit modelSelection -> must fall back to owner.model.current() (`deepseek/deepseek-flash`)
    const step1 = await ctx.waterfall('agent/pre-step', {
      agent: owner,
      messages: [userMsg1],
      turn: 1,
      step: 1,
      signal: new AbortController().signal,
    } as never, async () => ({ kind: 'enter' as const, messages: [userMsg1] })) as { kind: string; messages: Array<{ source?: { kind?: string }; content?: unknown[] }> }
    expect(step1.kind).toBe('enter')
    expect(step1.messages.filter(m => m.source?.kind === 'ray-status-meter')).toHaveLength(1)
    for (const msg of step1.messages) {
      if (msg.source?.kind === 'ray-status-meter') {
        owner.session.append('user/message', msg as never, { surfaceOp: 'append' })
      }
    }
    expect(owner.session.surface.contentGeneration).toBe(0)

    // Turn 2 step 1 without modelSelection: since an active ray-status-meter already exists and replace is suppressed, do NOT append a duplicate!
    const userMsg2 = createUserMessage({ content: [{ type: 'text', text: 'turn 2' }], source: { kind: 'user' } })
    owner.session.append('user/message', userMsg2, { surfaceOp: 'append' })
    const step2 = await ctx.waterfall('agent/pre-step', {
      agent: owner,
      messages: [userMsg2],
      turn: 2,
      step: 1,
      signal: new AbortController().signal,
    } as never, async () => ({ kind: 'enter' as const, messages: [userMsg2] })) as { kind: string; messages: Array<{ source?: { kind?: string } }> }
    expect(step2.kind).toBe('enter')
    expect(step2.messages.filter(m => m.source?.kind === 'ray-status-meter')).toHaveLength(0)
    expect(owner.session.surface.contentGeneration).toBe(0)
  })
})
