import { Buffer } from 'node:buffer'
import { createHash } from 'node:crypto'
import { mkdirSync } from 'node:fs'
import { join } from 'node:path'
import { DatabaseSync } from 'node:sqlite'
import type { Context } from '@deepseek-ai/cordis'
import {
  createAssistantMessage,
  createUserMessage,
  type GenerateOptions,
  type StreamChunk,
  type ToolSchema,
} from '@deepseek-ai/dsh-llm'
import { Session, SessionId, SESSION_FORMAT_VERSION } from '@deepseek-ai/dsh-session'
import {
  renderContextSections,
  renderPrompt,
  type PromptSection,
} from '../../plugins/assistant-policy/node_modules/@deepseek-ai/dsh-system-prompt/lib/index.js'
import TokenMeter from '@deepseek-ai/dsh-token-meter'
import { estimateMessage, estimateToolsTokens } from '@deepseek-ai/dsh-token-meter/estimate'
import { defineTool } from '../../plugins/assistant-delivery/node_modules/@deepseek-ai/dsh-tools/lib/index.js'
import {
  createRayCordisHarness,
  flattenMessagesText,
  type RayCordisHarness,
} from '../e2e-ray/helpers/cordis-ray-harness.ts'
import { loadWorkspacePackage } from '../e2e-ray/helpers/packages.ts'
import { createRayWorkspaceTracker } from '../e2e-ray/helpers/workspace.ts'
import { buildPromptPayload } from '../../plugins/traex-acp-provider/src/prompt.ts'

export interface PromptBaselineProbeOptions {
  readonly targetToolCount?: number
  readonly personaPrefix?: string
}

export interface PromptBaselineProbeReport {
  readonly toolCount: number
  readonly toolsJsonBytes: number
  readonly toolsEstimatedTokens: number
  readonly systemNode0Bytes: number
  readonly systemPrefixBeforeTailBytes: number
  readonly systemPrefixIdenticalOnModelSwitch: boolean
  readonly systemTailTurn1: string
  readonly systemTailTurn3: string
  readonly systemEstimatedTokens: number
  readonly runtimeContextSnapshotsCount: number
  readonly runtimeContextBaseBytesTurn1: number
  readonly runtimeContextBaseBytesTurn2: number
  readonly runtimeContextBaseBytesStable: boolean
  readonly runtimeContextSectionBreakdown: Readonly<Record<string, number>>
  readonly assistantAssociationIncluded: boolean
  readonly assistantAssociationStable: boolean
  readonly separateChannelBytes: Readonly<{
    rayEpisodic: number
    assistantProactive: number
    rayWorker: number
    rayStatusMeter: number
  }>
  readonly statusMeterCountInSurface: number
  readonly statusMeterMaxTokens: number
  readonly statusMeterLine: string
  readonly node0UntouchedAfterMultiStep: boolean
  readonly traexDropsEmptyStatusTombstones: boolean
  readonly turn1RecalledReefAndPort: boolean
  readonly preFh2: Readonly<{
    systemNode0Bytes: number
    runtimeContextBytes: number
    turn1TotalWireBytes: number
    turn1EstimatedTokens: number
    volatileSectionBytes: Readonly<{
      selfStateFull: number
      episodicRecall: number
      workerTickets: number
      proactiveMentions: number
    }>
  }>
  readonly postFh2: Readonly<{
    systemNode0Bytes: number
    runtimeContextBaseBytes: number
    separateChannelBytesTotal: number
    turn1TotalWireBytes: number
    turn1EstimatedTokens: number
  }>
}

function utf8Bytes(text: string): number {
  return Buffer.byteLength(text, 'utf8')
}

function canonicalWirePayloadBytes(options: GenerateOptions): number {
  const systemMsg = options.messages.find(m => m.role === 'system')
  const systemText = systemMsg === undefined ? '' : flattenMessagesText([systemMsg])
  const wireMessages = options.messages
    .filter(m => m.role !== 'system' && m.content.length > 0)
    .map(m => ({
      role: m.role,
      content: m.content,
    }))
  return utf8Bytes(JSON.stringify({
    model: options.model,
    system: systemText,
    messages: wireMessages,
    tools: options.tools ?? [],
  }))
}

function estimateRequestTokens(options: GenerateOptions): number {
  let total = estimateToolsTokens({
    config: { provider: options.provider, model: options.model },
    ...(options.tools !== undefined ? { tools: options.tools as ToolSchema[] } : {}),
  })
  for (const msg of options.messages) {
    if (msg.role !== 'system' && msg.content.length === 0) continue
    total += estimateMessage(msg as never)
  }
  return total
}

function appendHistoricalEpisodeTurn(
  session: Session,
  turn: number,
  userText: string,
  assistantText: string,
  time: number,
): void {
  const raw = session as unknown as { append(type: string, data: unknown, opts?: unknown): void }
  raw.append('turn/start', { turn }, { time })
  raw.append('user/message', createUserMessage({
    content: [{ type: 'text', text: userText }],
    source: { kind: 'user' },
  }), { surfaceOp: 'append', time })
  raw.append('assistant/message', {
    turn,
    step: 1,
    attemptId: `probe-att-${turn}`,
    revision: 1,
    message: createAssistantMessage({
      content: [{ type: 'text', text: assistantText }],
      source: { provider: 'mock', model: 'ray-fast' },
    }),
  }, { surfaceOp: 'append', time })
  raw.append('turn/end', { turn, reason: { kind: 'completed' } }, { time })
}

function registerRepresentativeBaselineTools(
  ctx: Context,
  targetCount: number,
  probeAgent?: unknown,
): () => void {
  const disposers: Array<() => void> = []
  const toolsSvc = ctx.get('tools' as never) as unknown as {
    register: (def: ReturnType<typeof defineTool>) => () => void
    schemas: (activation?: { agent?: unknown }) => readonly ToolSchema[]
  }

  disposers.push(toolsSvc.register(defineTool({
    name: 'probe_echo',
    description: 'Deterministic multi-step echo probe tool for FH2 continuity verification.',
    parameters: {
      query: { type: 'string', required: true },
    },
    output: {
      schema: { type: 'object', additionalProperties: true, properties: {} },
      render: (_args: unknown, value: unknown) => [{ type: 'text', text: JSON.stringify(value) }],
    },
    execute: async (args: { query?: unknown }) => ({ ok: true, echoed: String(args.query) }),
  })))

  const representativeHostTools = [
    'bash', 'read', 'write', 'edit', 'read_image', 'glob', 'grep', 'jobs', 'schedule', 'skill',
    'goal_start', 'goal_update', 'goal_complete', 'subagent', 'subagent_fork', 'workflow',
    'ask_user_question', 'todo_write', 'web_search', 'web_fetch', 'present', 'office',
  ]
  const visibleCount = () => (probeAgent !== undefined
    ? toolsSvc.schemas({ agent: probeAgent }).length
    : toolsSvc.schemas().length)
  const existingNames = new Set(toolsSvc.schemas().map(s => s.name))
  const padDesc = (name: string) =>
    `Execute ${name} operation within the active workspace and Ray capability boundary; validate inputs, enforce limits, preserve provenance, and return structured diagnostics for the session.`
  let idx = 0
  while (visibleCount() < targetCount) {
    const candidateName = idx < representativeHostTools.length
      ? representativeHostTools[idx]!
      : `ray_catalog_stub_${String(idx).padStart(3, '0')}`
    idx += 1
    if (existingNames.has(candidateName)) continue
    existingNames.add(candidateName)
    disposers.push(toolsSvc.register(defineTool({
      name: candidateName,
      description: padDesc(candidateName),
      parameters: {
        target: { type: 'string', required: true, description: 'Target workspace path, resource identifier, or scoped object key for the operation.' },
        mode: { type: 'string', description: 'Execution mode or strategy selector validated against policy constraints.' },
        scope: { type: 'string', description: 'Optional workspace or capability scope boundary identifier.' },
        optionsJson: { type: 'string', description: 'JSON-encoded parameter payload specifying structured options and limits.' },
        timeoutMs: { type: 'integer', description: 'Bounded execution timeout in milliseconds enforced by the runtime.' },
        dryRun: { type: 'boolean', description: 'When true, validate preconditions and return preview output without mutating state.' },
      },
      output: {
        schema: { type: 'object', additionalProperties: true, properties: {} },
        render: (_args: unknown, value: unknown) => [{ type: 'text', text: JSON.stringify(value) }],
      },
      execute: async () => ({ ok: true, tool: candidateName }),
    })))
  }

  return () => {
    for (const d of disposers.splice(0).reverse()) {
      try { d() } catch { /* ignore */ }
    }
  }
}

export async function runPromptBaselineProbe(
  options: PromptBaselineProbeOptions = {},
): Promise<PromptBaselineProbeReport> {
  const targetToolCount = options.targetToolCount ?? 116
  const personaPrefix = options.personaPrefix ?? 'You are a coding agent powered by the {{model}} model.'
  const tracker = createRayWorkspaceTracker()
  const ws = await tracker.create('fh2-probe-')
  const capturedRequests: GenerateOptions[] = []
  let harness: RayCordisHarness | undefined
  let cleanupTools: (() => void) | undefined

  try {
    let assocSvc: {
      store?: {
        upsertBatch: (batch: {
          nodes: Array<Record<string, unknown>>
          edges: unknown[]
          derivedRefs: unknown[]
        }) => void
      } | null
      syncScope: (scope: Record<string, unknown>) => Promise<void>
      refreshIndex: () => Promise<void>
      isTaskInHoldout?: (taskId: string) => {
        readonly taskId: string
        readonly inHoldout: boolean
        readonly bucketBps: number
        readonly rateBps: number
        readonly hmacDigest: string
      }
    } | undefined

    harness = await createRayCordisHarness({
      workspace: ws,
      personaPrefix,
      policy: {
        toolDefaultEffect: 'allow',
        rules: [
          {
            id: 'probe-pair-issue',
            effect: 'allow',
            subject: { kind: 'external', id: 'local:cli' },
            actions: ['pair.issue', 'pair.link'],
            resource: { kind: 'message', id: 'pairing' },
            context: { initiators: ['foreground'] },
          },
          {
            id: 'probe-pair-confirm',
            effect: 'allow',
            subject: { kind: 'external', id: '*' },
            actions: ['pair.confirm', 'ingest'],
            resource: { kind: 'message', id: '*' },
            context: { initiators: ['external'] },
          },
          {
            id: 'probe-agent-reply',
            effect: 'allow',
            subject: { kind: 'agent', id: '*', workspace: ws.workspace, principal: 'lark/bot-1/t-fh2/owner-fh2' },
            actions: ['reply'],
            resource: { kind: 'message', id: '*' },
            context: { initiators: ['external', 'foreground'] },
          },
          {
            id: 'probe-worker-send',
            effect: 'allow',
            subject: { kind: 'background', id: 'assistant-delivery/worker-tickets', workspace: ws.workspace, principal: 'lark/bot-1/t-fh2/owner-fh2' },
            actions: ['send'],
            resource: { kind: 'message', id: '*' },
            context: { initiators: ['background'] },
          },
          {
            id: 'probe-agent-tools',
            effect: 'allow',
            subject: { kind: 'agent', id: '*', workspace: ws.workspace, principal: 'lark/bot-1/t-fh2/owner-fh2' },
            actions: ['execute', 'snapshot'],
            resource: { kind: 'tool', id: '*' },
            context: { initiators: ['external', 'foreground'] },
          },
        ],
      },
      personalMemory: {
        approvalMode: 'delivery-or-headless',
        reconcileIntervalMs: 0,
        toolEvidence: false,
        episodicIdleSplitMs: 1,
      },
      proactive: true,
      delivery: true,
      async *llmStream(req) {
        capturedRequests.push(req)
        const lastHuman = [...req.messages]
          .reverse()
          .find(m => m.role === 'user' && (String(m.source?.kind) === 'user' || String(m.source?.kind) === 'delivery'))
        const humanText = lastHuman ? flattenMessagesText([lastHuman]) : ''
        const hasProbeResult = req.messages.some(m => m.role === 'tool')
        if (humanText.includes('probe_echo') && !hasProbeResult) {
          const callId = 'probe-call-1' as never
          const args = JSON.stringify({ query: 'probe-ok' })
          yield { type: 'block-start', index: 0, blockType: 'tool-call' } satisfies StreamChunk
          yield { type: 'tool-call-delta', index: 0, id: callId, name: 'probe_echo', argumentsDelta: args } satisfies StreamChunk
          yield { type: 'block-end', index: 0, block: { type: 'tool-call', id: callId, name: 'probe_echo', arguments: args } } satisfies StreamChunk
          yield { type: 'usage', usage: { inputTokens: 120, outputTokens: 20, totalTokens: 140 } } satisfies StreamChunk
          yield { type: 'finish', reason: { kind: 'tool-calls' } } satisfies StreamChunk
          return
        }
        const text = `Probe reply for ${req.model} (messages=${req.messages.length})`
        yield { type: 'block-start', index: 0, blockType: 'text' } satisfies StreamChunk
        yield { type: 'text-delta', index: 0, text } satisfies StreamChunk
        yield { type: 'block-end', index: 0, block: { type: 'text', text } } satisfies StreamChunk
        yield { type: 'usage', usage: { inputTokens: 180, outputTokens: 32, totalTokens: 212 } } satisfies StreamChunk
        yield { type: 'finish', reason: { kind: 'stop' } } satisfies StreamChunk
      },
      async beforeAgentLoop(boot) {
        await boot.ctx.plugin(TokenMeter)

        const goalsMod = await loadWorkspacePackage<{
          AssistantGoalsService: new (ctx: Context, cfg?: Record<string, unknown>) => unknown
        }>('assistant-goals')
        await boot.ctx.plugin(goalsMod.AssistantGoalsService as never, {
          databasePath: join(ws.rayHome, 'state', 'goals.sqlite'),
        } as never)

        const assocMod = await loadWorkspacePackage<{
          AssistantAssociationService: new (ctx: Context, cfg?: Record<string, unknown>) => typeof assocSvc
        }>('assistant-association')
        await boot.ctx.plugin(assocMod.AssistantAssociationService as never, {
          enabled: true,
          allowHeadlessScope: true,
          holdoutRateBps: 1000,
          holdoutSeed: 'fh2-probe-seed-0123456789abcdef',
          databasePath: join(ws.rayHome, 'state', 'association.sqlite'),
        } as never)
        assocSvc = boot.ctx.get('assistantAssociation' as never) as typeof assocSvc
        // Deterministic FH2 probe: Delivery keys foreground turns by a random sourceInboxId UUID
        // (`foreground-turn:${turn.sourceInboxId}`), so wrap this probe instance cleanly to keep
        // foreground probe turns out of holdout without altering production holdout logic.
        if (assocSvc !== undefined && typeof assocSvc.isTaskInHoldout === 'function') {
          const origIsTaskInHoldout = assocSvc.isTaskInHoldout.bind(assocSvc)
          assocSvc.isTaskInHoldout = (taskId: string) => {
            const decision = origIsTaskInHoldout(taskId)
            return taskId.startsWith('foreground-turn:')
              ? { ...decision, inHoldout: false }
              : decision
          }
        }

        const prefMod = await loadWorkspacePackage<{
          PreferenceLearningService: new (ctx: Context, cfg?: Record<string, unknown>) => unknown
        }>('preference-learning')
        await boot.ctx.plugin(prefMod.PreferenceLearningService as never, {
          databasePath: join(ws.rayHome, 'state', 'preferences.sqlite'),
        } as never)

        const EvoMod = await loadWorkspacePackage<{
          AssistantEvolutionService: new (ctx: Context, cfg?: Record<string, unknown>) => unknown
        }>('assistant-evolution')
        await boot.ctx.plugin(EvoMod.AssistantEvolutionService as never, {
          databasePath: join(ws.rayHome, 'state', 'evolution.sqlite'),
        } as never)

        const probeSession = Session.create(SessionId('fh2-tool-count-probe'), [], {
          version: SESSION_FORMAT_VERSION,
          id: SessionId('fh2-tool-count-probe'),
          createdAt: 1,
          cwd: ws.workspace,
          agentPreset: 'standard',
          isSeeded: false,
        })
        boot.policy!.raySelf!.setSessionRole('fh2-tool-count-probe', 'front-consciousness')
        // +1 accounts for 1 worker/subagent-scoped tool counted on bare probe before delivery binds owner session
        cleanupTools = registerRepresentativeBaselineTools(boot.ctx, targetToolCount + 1, {
          id: SessionId('fh2-tool-count-probe'),
          session: probeSession,
        })
      },
    })

    // Seed deterministic self-model goals and interests
    harness.policy!.raySelf!.evolveSelfModel({
      reason: 'FH2 deterministic probe baseline seed',
      stageGoals: [
        {
          id: 'goal-fh2-1',
          title: '保持前台轻量与缓存稳定',
          completionCriteria: '通过首轮提示词字节、连续两轮快照稳定性及模型切换前缀不可变性门禁，同时保留情景召回连续性。',
          targetHorizonDays: 14,
          status: 'active',
          createdAt: 1_700_000_000_000,
          updatedAt: 1_700_000_000_000,
        },
        {
          id: 'goal-fh2-2',
          title: '守护生命流完整性',
          completionCriteria: '所有跨端原话无损持久化至 turns.jsonl 与 episodes.sqlite，并在无需手工调用工具的情况下自动召回。',
          targetHorizonDays: 30,
          status: 'active',
          createdAt: 1_700_000_000_000,
          updatedAt: 1_700_000_000_000,
        },
      ],
      interests: [
        { id: 'int-cache', topic: 'KV缓存命中与提示词前缀稳定', weight: 0.91, lastActiveAt: 1_700_000_000_000, source: 'owner' },
        { id: 'int-memory', topic: '无损情景记忆召回', weight: 0.87, lastActiveAt: 1_700_000_000_000, source: 'owner' },
        { id: 'int-workers', topic: '持久后台 Worker 协作', weight: 0.79, lastActiveAt: 1_700_000_000_000, source: 'owner' },
      ],
    })

    // Seed 10 episodes in RayEpisodicRuntime
    const seedSessionId = SessionId('fh2-probe-seed')
    harness.policy!.raySelf!.setSessionRole(String(seedSessionId), 'front-consciousness')
    const seedSession = Session.create(seedSessionId, [], {
      version: SESSION_FORMAT_VERSION,
      id: seedSessionId,
      createdAt: 1,
      cwd: ws.workspace,
      agentPreset: 'standard',
      isSeeded: false,
    })
    const epRuntime = harness.personalMemory!.episodicRuntime()!
    appendHistoricalEpisodeTurn(
      seedSession,
      1,
      '请记住核心配置：暗礁坐标-X47，Redis Sentinel 端口 26379，校验码 REEF-X47-OK。',
      '已原话记录：暗礁坐标-X47，Sentinel 端口 26379。',
      1_700_000_001_000,
    )
    for (let ep = 2; ep <= 10; ep += 1) {
      appendHistoricalEpisodeTurn(
        seedSession,
        ep,
        `第 ${ep} 轮常规巡检记录：节点监控与日志归档正常。`,
        `第 ${ep} 轮巡检确认无异常。`,
        1_700_000_000_000 + ep * 10_000,
      )
    }
    epRuntime.captureSessionTurns(seedSession)

    // Seed 2 natural_mention ideas in RayCognitiveLoopRuntime
    const cogLoop = harness.proactive!.rayCognitiveRuntime()!
    cogLoop.ingestSignal({
      ideaId: 'idea-fh2-sentinel',
      source: 'conversation',
      title: 'Sentinel 端口健康巡检自动化',
      summary: '在核对暗礁坐标与 Sentinel 端口时可顺便检查哨兵主从切换延迟。',
      topic: '暗礁坐标 Sentinel',
      interestHint: 0.62,
      ownerValueHint: 0.64,
      autoExplore: false,
    })
    cogLoop.ingestSignal({
      ideaId: 'idea-fh2-reef',
      source: 'reflection',
      title: '暗礁坐标多活备份校验',
      summary: '定期核对暗礁坐标配置与 Sentinel 端口是否跨端一致。',
      topic: '暗礁坐标 Sentinel 端口',
      interestHint: 0.60,
      ownerValueHint: 0.63,
      autoExplore: false,
    })

    // Seed 1 running ticket + 1 completed pending-narration ticket in tickets.sqlite
    mkdirSync(join(ws.rayHome, 'state'), { recursive: true })
    const workerRuntime = harness.delivery!.workerTicketsRuntime()!
    const now = Date.now()
    const ticketsDb = (workerRuntime as unknown as {
      db: {
        prepare: (sql: string) => { run: (...args: unknown[]) => void }
      }
    }).db
    ticketsDb.prepare(`
      INSERT INTO ray_tickets (
        ticket_id, session_id, title, objective, scope_summary, status, lane,
        principal_id, workspace, agent_preset, provider, model, token_budget, used_tokens,
        result_summary, narration_text, front_narrated, tainted, created_at, updated_at, completed_at
      ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, 0, ?, ?, ?)
    `).run(
      'tk-fh2-running',
      'ray_worker_fh2_running',
      '后台检查 Sentinel 配置文件',
      '比对哨兵主从节点端口配置',
      '只读检查',
      'running',
      'owner',
      'headless:owner',
      ws.workspace,
      'standard',
      'mock',
      'ray-fast',
      20_000,
      4_321,
      null,
      null,
      0,
      now,
      now,
      null,
    )
    ticketsDb.prepare(`
      INSERT INTO ray_tickets (
        ticket_id, session_id, title, objective, scope_summary, status, lane,
        principal_id, workspace, agent_preset, provider, model, token_budget, used_tokens,
        result_summary, narration_text, front_narrated, tainted, created_at, updated_at, completed_at
      ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, 0, ?, ?, ?)
    `).run(
      'tk-fh2-done',
      'ray_worker_fh2_done',
      '暗礁坐标连通性核验',
      '核验暗礁坐标节点响应延迟',
      '只读连通性检查',
      'completed',
      'owner',
      'headless:owner',
      ws.workspace,
      'standard',
      'mock',
      'ray-fast',
      15_000,
      2_100,
      '暗礁坐标节点连通正常，延迟 14ms。',
      '后台已完成暗礁坐标连通性核验，延迟 14ms，一切正常。',
      0,
      now - 5_000,
      now - 1_000,
      now - 1_000,
    )

    // Pair owner principal on Delivery and seed assistant-association for the exact delivery ownerScopeKey
    const ownerPrincipal = { channel: 'lark', account: 'bot-1', tenant: 't-fh2', user: 'owner-fh2' } as const
    const challenge = harness.delivery!.issuePairing('cli', ownerPrincipal)
    const pairedOwner = harness.delivery!.confirmPairing({
      challengeId: challenge.challenge.id,
      principal: ownerPrincipal,
      code: challenge.code,
    })
    if (assocSvc?.store != null) {
      const assocModHelpers = await loadWorkspacePackage<{
        computeOwnerScopeKey: (input: {
          mode: 'delivery' | 'headless'
          principalDigest: string
          principalRecordId: string | null
          principalVersion: number | null
          workspace: string
          agentPreset: string
        }) => string
        extractEntities: (text: string) => readonly string[]
        tokenizeAssociationText: (text: string) => readonly string[]
      }>('assistant-association')
      const principalId = `lark/bot-1/t-fh2/owner-fh2`
      const principalDigest = createHash('sha256').update(principalId).digest('hex')
      const ownerScopeKey = assocModHelpers.computeOwnerScopeKey({
        mode: 'delivery',
        principalDigest,
        principalRecordId: pairedOwner.id,
        principalVersion: pairedOwner.version,
        workspace: ws.workspace,
        agentPreset: 'standard',
      })
      const title = 'Sentinel 端口校验说明'
      const body = 'Redis Sentinel 默认端口 26379 需要与暗礁坐标一致。'
      const combined = `${title}\n${body}`
      assocSvc.store.upsertBatch({
        nodes: [{
          id: 'a:fh2-sentinel',
          kind: 'memory',
          sourcePlugin: 'personal-memory',
          sourceRef: 'memory:a:fh2-sentinel',
          sourceVersion: 1,
          ownerScopeKey,
          ownerMode: 'delivery',
          principalDigest,
          principalRecordId: pairedOwner.id,
          principalVersion: pairedOwner.version,
          scopeMode: 'workspace',
          workspace: ws.workspace,
          agentPreset: 'standard',
          trust: 'trusted',
          sensitivity: 'private',
          title,
          body,
          entities: assocModHelpers.extractEntities(combined),
          tokens: assocModHelpers.tokenizeAssociationText(combined),
          createdAt: now,
          updatedAt: now,
        }],
        edges: [],
        derivedRefs: [],
      })
      await assocSvc.syncScope({
        mode: 'delivery',
        ownerScopeKey,
        principalId,
        principalDigest,
        principalRecordId: pairedOwner.id,
        principalVersion: pairedOwner.version,
        workspace: ws.workspace,
        agentPreset: 'standard',
      })
      await assocSvc.refreshIndex()
    }

    // Drive Turn 1 through Delivery inbound (activates full production setupAgent + ray:worker-tickets + association delivery scope)
    const driveDelivery = async () => {
      await harness!.delivery!.tick()
      await harness!.delivery!.whenIdle()
      await harness!.delivery!.tick()
      await harness!.delivery!.whenIdle()
    }
    const readActiveBindingSessionId = (): string => {
      const db = new DatabaseSync(join(ws.stateDir, 'delivery.sqlite'), { readOnly: true })
      try {
        const row = db
          .prepare("SELECT session_id FROM conversation_bindings WHERE status = 'active' LIMIT 1")
          .get() as { session_id?: string } | undefined
        return row?.session_id ?? ''
      } finally {
        db.close()
      }
    }

    const queryA = '之前提过的暗礁坐标和 Sentinel 端口是多少？'
    const conversation = {
      channel: 'lark',
      account: 'bot-1',
      tenant: 't-fh2',
      kind: 'dm' as const,
      chat: 'oc_fh2_1',
    }
    const t1Accept = await harness.delivery!.acceptInbound({
      channel: 'lark',
      account: 'bot-1',
      eventId: 'ev-fh2-t1-1',
      occurredAt: now + 100,
      principal: ownerPrincipal,
      conversation,
      kind: 'text',
      text: queryA,
    })
    await driveDelivery()
    const boundSidStr = readActiveBindingSessionId()
    const ownerRequests = () => capturedRequests.filter(r => String(r.sessionId) === boundSidStr)
    if (boundSidStr === '' || ownerRequests().length === 0) {
      throw new Error(`Delivery Turn 1 failed to dispatch: accept=${JSON.stringify(t1Accept)} captured=${capturedRequests.length}`)
    }
    const ownerSessionId = SessionId(boundSidStr)
    harness.policy!.raySelf!.setSessionRole(String(ownerSessionId), 'front-consciousness')

    const turn1Req = ownerRequests().at(0)!
    const turn1IdxAfter = ownerRequests().length

    // Turn 2: Identical Query A via Delivery inbound (holdout excluded deterministically on probe assocSvc)
    await harness.delivery!.acceptInbound({
      channel: 'lark',
      account: 'bot-1',
      eventId: 'ev-fh2-t2-1',
      occurredAt: now + 200,
      principal: ownerPrincipal,
      conversation,
      kind: 'text',
      text: queryA,
    })
    await driveDelivery()
    const turn2Req = ownerRequests().at(turn1IdxAfter)!
    const turn2RuntimeMsgCount = turn2Req.messages.filter(
      m => m.role === 'user' && String(m.source?.kind) === 'runtime-context',
    ).length
    const turn2ExistingAgent = harness.ctx.agents.get(ownerSessionId)
    const turn2Resumed = turn2ExistingAgent === undefined
      ? await harness.ctx.agents.resume({ resumeSessionId: ownerSessionId })
      : undefined
    const turn2OwnerAgent = turn2ExistingAgent ?? turn2Resumed!.agent
    const runtimeSnapshotsAfterTurn2 = turn2OwnerAgent.session
      .snapshotEvents()
      .filter(ev => ev.type === 'user/message' && (ev.data.source as { kind?: unknown } | undefined)?.kind === 'runtime-context')
    await turn2Resumed?.dispose()
    const turn2IdxAfter = ownerRequests().length

    // Turn 3: /model switch -> ray-pro-next
    await harness.delivery!.acceptInbound({
      channel: 'lark',
      account: 'bot-1',
      eventId: 'ev-fh2-model-cmd',
      occurredAt: now + 250,
      principal: ownerPrincipal,
      conversation,
      kind: 'command',
      text: '/model use mock/ray-pro-next',
    })
    await driveDelivery()
    await harness.delivery!.acceptInbound({
      channel: 'lark',
      account: 'bot-1',
      eventId: 'ev-fh2-t3',
      occurredAt: now + 300,
      principal: ownerPrincipal,
      conversation,
      kind: 'text',
      text: '继续核对配置状态',
    })
    await driveDelivery()
    const turn3Req = ownerRequests().at(turn2IdxAfter)!
    const turn3IdxAfter = ownerRequests().length

    // Turn 4: Multi-step tool turn -> step 1 calls probe_echo -> step 2 finishes
    await harness.delivery!.acceptInbound({
      channel: 'lark',
      account: 'bot-1',
      eventId: 'ev-fh2-t4',
      occurredAt: now + 400,
      principal: ownerPrincipal,
      conversation,
      kind: 'text',
      text: '请调用 probe_echo 工具检查状态',
    })
    await driveDelivery()
    const turn4ReqLast = ownerRequests().at(-1)!
    if (ownerRequests().length < turn3IdxAfter + 2) {
      throw new Error(`Expected multi-step Turn 4 (>= 2 requests), got ${ownerRequests().length - turn3IdxAfter}`)
    }

    const existingOwner = harness.ctx.agents.get(ownerSessionId)
    const resumedHandle = existingOwner === undefined
      ? await harness.ctx.agents.resume({ resumeSessionId: ownerSessionId })
      : undefined
    const ownerAgent = existingOwner ?? resumedHandle!.agent

    // System prompt prefix invariance check across Turn 1 -> Turn 3 (/model switch)
    const sysNode1 = turn1Req.messages.find(m => m.role === 'system')!
    const sysNode3 = turn3Req.messages.find(m => m.role === 'system')!
    const sysText1 = flattenMessagesText([sysNode1])
    const sysText3 = flattenMessagesText([sysNode3])
    const tailMarker = 'Current runtime model: '
    const tailIdx1 = sysText1.indexOf(tailMarker)
    const tailIdx3 = sysText3.indexOf(tailMarker)
    const prefix1 = tailIdx1 >= 0 ? sysText1.slice(0, tailIdx1) : sysText1
    const prefix3 = tailIdx3 >= 0 ? sysText3.slice(0, tailIdx3) : sysText3
    const systemPrefixIdenticalOnModelSwitch = tailIdx1 >= 0 && tailIdx3 >= 0 && prefix1 === prefix3

    // Base runtime-context snapshot checks (Turn 1 vs Turn 2)
    const assembledBase = await harness.ctx.systemPrompt.assemble({
      scope: ownerAgent as never,
      agent: ownerAgent,
      modelSelection: { provider: 'mock', model: 'ray-fast' },
    } as never)
    const assembledSections = renderContextSections(assembledBase)
    const runtimeContextSectionBreakdown: Record<string, number> = {}
    for (const sec of assembledSections) {
      runtimeContextSectionBreakdown[sec.name] = utf8Bytes(sec.text)
    }

    const turn1RuntimeMsg = turn1Req.messages.find(m => m.role === 'user' && String(m.source?.kind) === 'runtime-context')
    const turn2RuntimeMsgs = turn2Req.messages.filter(m => m.role === 'user' && String(m.source?.kind) === 'runtime-context')
    const runtimeContextBaseBytesTurn1 = turn1RuntimeMsg ? utf8Bytes(flattenMessagesText([turn1RuntimeMsg])) : 0
    const runtimeContextBaseBytesTurn2 = turn2RuntimeMsgs.at(-1)
      ? utf8Bytes(flattenMessagesText([turn2RuntimeMsgs.at(-1)!]))
      : 0

    const assocTextTurn1 = turn1RuntimeMsg ? flattenMessagesText([turn1RuntimeMsg]) : ''
    const assocTextTurn2 = turn2RuntimeMsgs.at(-1) ? flattenMessagesText([turn2RuntimeMsgs.at(-1)!]) : ''
    const assistantAssociationIncluded = assocTextTurn1.includes('<association>')
    const assistantAssociationStable = assocTextTurn1 === assocTextTurn2

    // Separate channel byte counts on Turn 1
    const msgBytesByKind = (kind: string): number =>
      turn1Req.messages
        .filter(m => m.role === 'user' && m.source?.kind === kind)
        .reduce((acc, m) => acc + utf8Bytes(flattenMessagesText([m])), 0)
    const separateChannelBytes = {
      rayEpisodic: msgBytesByKind('ray-episodic'),
      assistantProactive: msgBytesByKind('assistant-proactive'),
      rayWorker: msgBytesByKind('ray-worker'),
      rayStatusMeter: msgBytesByKind('ray-status-meter'),
    }

    // Status meter invariants after Turn 4 multi-step
    const finalDerived = ownerAgent.session.deriveMessages()
    const nonEmptyStatusMsgs = finalDerived.filter(
      m => m.role === 'user' && (m.source as { kind?: unknown } | undefined)?.kind === 'ray-status-meter' && m.content.length > 0,
    )
    const statusMeterMaxTokens = nonEmptyStatusMsgs.reduce((max, m) => Math.max(max, estimateMessage(m)), 0)
    const statusMeterLine = nonEmptyStatusMsgs.at(-1) ? flattenMessagesText([nonEmptyStatusMsgs.at(-1)!]) : ''

    // Node 0 must remain a system/message matching Turn 3's system prompt (not overwritten by status meter)
    const node0Event = ownerAgent.session.eventAt(ownerAgent.session.surface.nodes[0]!)
    const node0UntouchedAfterMultiStep = node0Event?.type === 'system/message'
      && flattenMessagesText([node0Event.data.message]) === sysText3

    // Verify traex-acp-provider drops empty ray-status-meter tombstones on Turn 4's last request
    const acpBuilt = buildPromptPayload({ ...turn4ReqLast, system: sysText3 }, 184_320, 'Antigravity')
    const acpJson = JSON.parse(acpBuilt.prompt.slice(acpBuilt.prompt.indexOf('{'))) as {
      conversation: Array<{ role: string; content: Array<{ text?: string }> }>
    }
    const emptyAcpMsgs = acpJson.conversation.filter(m => m.content.length === 0)
    const acpStatusMsgs = acpJson.conversation.filter(m => m.role === 'user' && m.content.some(b => (b.text ?? '').includes('[status ')))
    const traexDropsEmptyStatusTombstones = emptyAcpMsgs.length === 0 && acpStatusMsgs.length === 1
    if (!traexDropsEmptyStatusTombstones) {
      console.info('[FH2_DEBUG_ACP]', JSON.stringify({ emptyAcpMsgsCount: emptyAcpMsgs.length, acpStatusMsgsCount: acpStatusMsgs.length, acpStatusMsgs }))
    }

    const turn1RecalledReefAndPort = flattenMessagesText(turn1Req.messages).includes('暗礁坐标-X47')
      && flattenMessagesText(turn1Req.messages).includes('26379')

    // Reconstruct deterministic Pre-FH2 Turn-1 equivalent for side-by-side baseline comparison
    const preFh2PersonaSection: PromptSection = {
      name: 'deployment:persona-prefix',
      text: personaPrefix,
    }
    const preFh2Sections = assembledBase.sections
      .filter(s => s.name !== 'ray:model-identity-tail')
      .map(s => (s.name === 'deployment:persona-prefix' ? preFh2PersonaSection : s))
    const preFh2SystemText = renderPrompt({
      ...assembledBase,
      sections: preFh2Sections,
    })
    const selfSnap = harness.policy!.raySelf!.snapshot().selfModel
    const kernelEnergy = harness.policy!.raySelf!.snapshot().kernel.energy
    const freeDailyAllowance = Math.floor(kernelEnergy.dailyTokenCap * (kernelEnergy.freeEnergyRatioBp / 10_000))
    const preFh2SelfStateFull = [
      `Ray Home：${ws.rayHome}`,
      `当前身份：${selfSnap.name}（${selfSnap.aliases.join(' / ')}）｜版本 v${selfSnap.version}｜会话角色：front-consciousness`,
      `当前自述：${selfSnap.selfSummary}`,
      `当下阶段目标：\n${selfSnap.stageGoals.filter(g => g.status === 'active').map((g, i) => `${i + 1}. [${g.id}] ${g.title}（完成标准：${g.completionCriteria}）`).join('\n')}`,
      `当下兴趣焦点：${[...selfSnap.interests].sort((a, b) => b.weight - a.weight).slice(0, 3).map(i => `${i.topic}(${i.weight.toFixed(2)})`).join('、')}`,
      `当前工作区：${ws.workspace}`,
      `精力规则：owner 对话与任务不限额且永远优先；自主思考/做梦每日自由精力上限 ${freeDailyAllowance} tokens（基准 ${kernelEnergy.dailyTokenCap} × ${(kernelEnergy.freeEnergyRatioBp / 100).toFixed(0)}%）。`,
    ].join('\n')
    const preFh2Episodic = epRuntime.renderPromptContext({ query: queryA, agent: ownerAgent, session: ownerAgent.session })
    const preFh2Worker = workerRuntime.renderFrontPromptContext(String(ownerSessionId))
    const preFh2Mentions = cogLoop.renderNaturalMentionsContext(ownerAgent, [
      createUserMessage({ content: [{ type: 'text', text: queryA }], source: { kind: 'user' } }),
    ])
    const preFh2RuntimeText = `<system-reminder>\n${[
      preFh2SelfStateFull,
      preFh2Episodic,
      preFh2Worker,
      preFh2Mentions,
      ...assembledSections
        .filter((s: { name: string; text: string }) => s.name !== 'ray:self-state')
        .map((s: { name: string; text: string }) => s.text),
    ].filter(Boolean).join('\n\n')}\n</system-reminder>`
    const preFh2RuntimeMsg = createUserMessage({
      content: [{ type: 'text', text: preFh2RuntimeText }],
      source: { kind: 'runtime-context', form: 'snapshot', sections: [] } as never,
    })
    const preFh2Turn1Req: GenerateOptions = {
      ...turn1Req,
      messages: [
        { ...sysNode1, content: [{ type: 'text', text: preFh2SystemText }] },
        createUserMessage({ content: [{ type: 'text', text: queryA }], source: { kind: 'user' } }),
        preFh2RuntimeMsg,
      ],
    }

    const postFh2SeparateTotal = separateChannelBytes.rayEpisodic
      + separateChannelBytes.assistantProactive
      + separateChannelBytes.rayWorker
      + separateChannelBytes.rayStatusMeter
    const toolsJsonBytes = utf8Bytes(JSON.stringify(turn1Req.tools ?? []))
    const toolsEstimatedTokens = estimateToolsTokens({
      config: { provider: turn1Req.provider, model: turn1Req.model },
      ...(turn1Req.tools !== undefined ? { tools: turn1Req.tools as ToolSchema[] } : {}),
    })

    await resumedHandle?.dispose()
    return {
      toolCount: turn1Req.tools?.length ?? 0,
      toolsJsonBytes,
      toolsEstimatedTokens,
      systemNode0Bytes: utf8Bytes(sysText1),
      systemPrefixBeforeTailBytes: utf8Bytes(prefix1),
      systemPrefixIdenticalOnModelSwitch,
      systemTailTurn1: tailIdx1 >= 0 ? sysText1.slice(tailIdx1) : '',
      systemTailTurn3: tailIdx3 >= 0 ? sysText3.slice(tailIdx3) : '',
      systemEstimatedTokens: estimateMessage(sysNode1),
      runtimeContextSnapshotsCount: Math.max(runtimeSnapshotsAfterTurn2.length, turn2RuntimeMsgCount),
      runtimeContextBaseBytesTurn1,
      runtimeContextBaseBytesTurn2,
      runtimeContextBaseBytesStable: runtimeContextBaseBytesTurn1 === runtimeContextBaseBytesTurn2,
      runtimeContextSectionBreakdown,
      assistantAssociationIncluded,
      assistantAssociationStable,
      separateChannelBytes,
      statusMeterCountInSurface: nonEmptyStatusMsgs.length,
      statusMeterMaxTokens,
      statusMeterLine,
      node0UntouchedAfterMultiStep,
      traexDropsEmptyStatusTombstones,
      turn1RecalledReefAndPort,
      preFh2: {
        systemNode0Bytes: utf8Bytes(preFh2SystemText),
        runtimeContextBytes: utf8Bytes(preFh2RuntimeText),
        turn1TotalWireBytes: canonicalWirePayloadBytes(preFh2Turn1Req),
        turn1EstimatedTokens: estimateRequestTokens(preFh2Turn1Req),
        volatileSectionBytes: {
          selfStateFull: utf8Bytes(preFh2SelfStateFull),
          episodicRecall: utf8Bytes(preFh2Episodic),
          workerTickets: utf8Bytes(preFh2Worker),
          proactiveMentions: utf8Bytes(preFh2Mentions),
        },
      },
      postFh2: {
        systemNode0Bytes: utf8Bytes(sysText1),
        runtimeContextBaseBytes: runtimeContextBaseBytesTurn1,
        separateChannelBytesTotal: postFh2SeparateTotal,
        turn1TotalWireBytes: canonicalWirePayloadBytes(turn1Req),
        turn1EstimatedTokens: estimateRequestTokens(turn1Req),
      },
    }
  } finally {
    cleanupTools?.()
    await harness?.disposeAll()
    await tracker.cleanupAll()
  }
}
