import { createHash } from 'node:crypto'
import { existsSync, mkdirSync, readFileSync, writeFileSync } from 'node:fs'
import { join } from 'node:path'
import { DatabaseSync } from 'node:sqlite'
import type { Context } from '@deepseek-ai/cordis'
import BasicCompactionEngine from '@deepseek-ai/dsh-compaction-basic'
import ToolResultPruner from '@deepseek-ai/dsh-compaction-tool-result-pruner'
import {
  LlmAdapter,
  ReasoningEffortId,
  ToolCallId,
  createAssistantMessage,
  createUserMessage,
  type GenerateOptions,
  type LlmModelInfo,
  type LlmProviderInfo,
  type LlmResolvedModelInfo,
  type StreamChunk,
} from '@deepseek-ai/dsh-llm'
import {
  SESSION_FORMAT_VERSION,
  SessionId,
  SessionLogOffset,
  SessionSeq,
  type Session,
  type SessionEvent,
} from '@deepseek-ai/dsh-session'
import TokenMeter from '@deepseek-ai/dsh-token-meter'
import {
  createDefaultBodyKernel,
  RAY_KERNEL_FILENAME,
} from '@dsh-ray/assistant-growth-contract'
import type {
  AssistantDeliveryService,
  ExternalPrincipalKey,
  InboundEnvelope,
} from '@dsh-ray/assistant-delivery'
import type { PolicyRule } from '@dsh-ray/assistant-policy'
import { createAgentLoopRequestAttestor } from '@dsh-ray/llm-route-capabilities'
import { afterEach, describe, expect, it, vi } from 'vitest'
import {
  countToolResults,
  createRayCordisHarness,
  deferred,
  flattenMessagesText,
  hasToolResult,
  raceAbort,
  waitUntil,
  withDeadline,
  type RayCordisHarness,
} from './helpers/cordis-ray-harness.ts'
import { loadDshSystemPrompt, loadDshTools, loadWorkspacePackage } from './helpers/packages.ts'
import { createRayWorkspaceTracker, type RayTempWorkspace } from './helpers/workspace.ts'

interface OwnerConsoleServiceLike {
  assistantChatContext(): Promise<{
    protocol: string
    workspace: string
    activeSessionId: string | null
    knownSessionIds: readonly string[]
  }>
  registerAssistantSession(sessionId: string, makeActive: boolean): Promise<{ applied: boolean }>
  ownsAssistantSession(sessionId: string): boolean
  rayWorkerTickets(): Promise<{
    active: boolean
    tickets: readonly {
      ticketId: string
      sessionId: string
      title: string
      status: 'running' | 'completed' | 'handed_back' | 'failed'
      resultSummary?: string
    }[]
  }>
}

const OWNER_LARK_PRINCIPAL: ExternalPrincipalKey = {
  channel: 'lark',
  account: 'bot-1',
  tenant: 'tenant-a',
  user: 'ou_owner',
}

const OWNER_LARK_CONVERSATION = {
  channel: 'lark',
  account: 'bot-1',
  tenant: 'tenant-a',
  kind: 'dm' as const,
  chat: 'oc_owner',
}

const OWNER_WEB_PRINCIPAL: ExternalPrincipalKey = {
  channel: 'web',
  account: 'web-1',
  tenant: 'local',
  user: 'web_owner',
}

function buildOwnerPolicyRules(workspace: string): PolicyRule[] {
  const toolNames = [
    'ticket_dispatch',
    'ticket_list',
    'ticket_followup',
    'ticket_handback',
    'ray_owner_veto',
    'episode_recall',
    'worker_step',
    'echo_tool',
  ]
  const principals = [
    'lark/bot-1/tenant-a/ou_owner',
    'web/web-1/local/web_owner',
  ]
  const rules: PolicyRule[] = [
    {
      id: 'allow-local-pair',
      effect: 'allow',
      subject: { kind: 'external', id: 'local:cli' },
      actions: ['pair.issue', 'pair.link'],
      resource: { kind: 'message', id: '*' },
      context: { initiators: ['foreground'] },
    },
    {
      id: 'allow-worker-narration',
      effect: 'allow',
      subject: {
        kind: 'background',
        id: 'assistant-delivery/worker-tickets',
        workspace,
        principal: 'lark/bot-1/tenant-a/ou_owner',
      },
      actions: ['send'],
      resource: { kind: 'message', id: '*' },
      context: { initiators: ['background'] },
    },
    {
      id: 'allow-worker-narration-web',
      effect: 'allow',
      subject: {
        kind: 'background',
        id: 'assistant-delivery/worker-tickets',
        workspace,
        principal: 'web/web-1/local/web_owner',
      },
      actions: ['send'],
      resource: { kind: 'message', id: '*' },
      context: { initiators: ['background'] },
    },
    {
      id: 'allow-foreground-tools-wildcard',
      effect: 'allow',
      subject: { kind: 'agent', id: '*', workspace },
      actions: ['search', 'snapshot', 'execute'],
      resource: { kind: '*', id: '*' },
      context: { initiators: ['foreground', 'external'] },
    },
  ]

  for (const principal of principals) {
    rules.push(
      {
        id: `allow-ext-${principal}`,
        effect: 'allow',
        subject: { kind: 'external', id: principal },
        actions: ['pair.confirm', 'ingest'],
        resource: { kind: 'message', id: '*' },
        context: { initiators: ['external'] },
      },
      {
        id: `allow-reply-${principal}`,
        effect: 'allow',
        subject: { kind: 'agent', id: 'standard', workspace, principal },
        actions: ['reply', 'send'],
        resource: { kind: 'message', id: '*' },
        context: { initiators: ['external'] },
      },
    )
    for (const toolName of toolNames) {
      rules.push({
        id: `allow-tool-${principal}-${toolName}`,
        effect: 'allow',
        subject: { kind: 'agent', id: 'standard', workspace, principal },
        actions: ['execute'],
        resource: { kind: 'tool', id: toolName },
        context: { initiators: ['external'] },
      })
    }
  }
  return rules
}

function larkInbound(eventId: string, text: string, kind: 'text' | 'command' = 'text'): InboundEnvelope {
  return {
    channel: 'lark',
    account: 'bot-1',
    eventId,
    occurredAt: Date.now(),
    principal: OWNER_LARK_PRINCIPAL,
    conversation: OWNER_LARK_CONVERSATION,
    kind,
    text,
  }
}

async function driveDelivery(delivery: AssistantDeliveryService): Promise<void> {
  await delivery.tick()
  await delivery.whenIdle()
  await delivery.tick()
  await delivery.whenIdle()
}

function pairPrincipal(delivery: AssistantDeliveryService, principal: ExternalPrincipalKey) {
  const challenge = delivery.issuePairing('cli', principal)
  return delivery.confirmPairing({
    challengeId: challenge.challenge.id,
    principal,
    code: challenge.code,
  })
}

function pairOwnerAndLinkWeb(delivery: AssistantDeliveryService): void {
  pairPrincipal(delivery, OWNER_LARK_PRINCIPAL)
  const webPrincipal = pairPrincipal(delivery, OWNER_WEB_PRINCIPAL)
  if (webPrincipal.role === 'linked') {
    delivery.linkPrincipal({
      operatorId: 'cli',
      owner: OWNER_LARK_PRINCIPAL,
      linked: OWNER_WEB_PRINCIPAL,
      expectedLinkedVersion: webPrincipal.version,
    })
  }
}

const NON_HUMAN_SOURCE_KINDS = new Set([
  'runtime-context',
  'ray-status-meter',
  'ray-episodic',
  'assistant-proactive',
  'ray-worker',
])

function lastOwnerTurnText(messages: GenerateOptions['messages']): string {
  const userMessages = messages.filter(m => m.role === 'user' && !NON_HUMAN_SOURCE_KINDS.has(String(m.source?.kind ?? '')))
  const last = userMessages.at(-1)
  return last ? flattenMessagesText([last]) : ''
}

function getBindingSessionId(workspace: RayTempWorkspace): string {
  const dbPath = join(workspace.stateDir, 'delivery.sqlite')
  const db = new DatabaseSync(dbPath, { readOnly: true })
  try {
    const rows = db
      .prepare("SELECT session_id, conversation_json FROM conversation_bindings WHERE status = 'active'")
      .all() as { session_id: string; conversation_json: string }[]
    const larkRow = rows.find(r => r.conversation_json.includes('"lark"'))
    return larkRow?.session_id ?? rows[0]?.session_id ?? ''
  } finally {
    db.close()
  }
}

function appendDirectTurn(
  session: Session,
  turnNumber: number,
  userText: string,
  assistantText: string,
): void {
  const s = session as unknown as { append(type: string, data: unknown, opts?: unknown): void }
  s.append('turn/start', { turn: turnNumber })
  s.append(
    'user/message',
    createUserMessage({
      content: [{ type: 'text', text: userText }],
      source: { kind: 'user' },
    }),
    { surfaceOp: 'append' },
  )
  s.append(
    'assistant/message',
    {
      turn: turnNumber,
      step: 1,
      attemptId: `att_${turnNumber}_${Date.now()}`,
      revision: 1,
      message: createAssistantMessage({
        source: { provider: 'mock', model: 'ray-fast' },
        content: [{ type: 'text', text: assistantText }],
      }),
    },
    { surfaceOp: 'append' },
  )
  s.append('turn/end', { turn: turnNumber, reason: { kind: 'completed' } })
}

const activeHarnesses: RayCordisHarness[] = []
const workspaceTracker = createRayWorkspaceTracker()

afterEach(async () => {
  const items = activeHarnesses.splice(0, activeHarnesses.length).reverse()
  const harnessResults: PromiseSettledResult<void>[] = []
  for (const h of items) {
    harnessResults.push(...(await Promise.allSettled([h.disposeAll()])))
  }
  const cleanupResult = await Promise.allSettled([workspaceTracker.cleanupAll()])
  const rejected = [...harnessResults, ...cleanupResult].filter(
    (r): r is PromiseRejectedResult => r.status === 'rejected',
  )
  if (rejected.length > 0) {
    throw new AggregateError(
      rejected.map(r => r.reason),
      'tier1-r4-r5-stream-memory: harness cleanup failed',
    )
  }
})

// ============================================================================
// Feature 15: Unified Single-Live Session Across Lark / Web / Desktop
// ============================================================================
describe('Tier 1 — F15: Unified Single-Live Session Across Lark, Web, and Desktop', () => {
  it('T1-F15-01: Lark, Web, and Desktop converge onto one canonical owner SessionId', async () => {
    const ws = await workspaceTracker.create('t1-f15-01-')
    const harness = await createRayCordisHarness({
      workspace: ws,
      policy: { rules: buildOwnerPolicyRules(ws.workspace) },
      delivery: true,
      personalMemory: true,
      ownerConsole: true,
      llmStream: async function* (options) {
        const last = flattenMessagesText(options.messages.slice(-1))
        const reply = `已收到统一会话消息: ${last.slice(0, 60)}`
        yield { type: 'block-start', index: 0, blockType: 'text' }
        yield { type: 'text-delta', index: 0, text: reply }
        yield { type: 'block-end', index: 0, block: { type: 'text', text: reply } }
        yield { type: 'usage', usage: { inputTokens: 10, outputTokens: 8, totalTokens: 18 } }
        yield { type: 'finish', reason: { kind: 'stop' } }
      },
    })
    activeHarnesses.push(harness)

    const delivery = harness.delivery!
    const policy = harness.policy!
    const consoleSvc = harness.ownerConsole as unknown as OwnerConsoleServiceLike

    pairOwnerAndLinkWeb(delivery)

    await delivery.acceptInbound(larkInbound('ev-f15-01', '从飞书启动单活生命流'))
    await driveDelivery(delivery)

    const larkSessionId = getBindingSessionId(ws)
    expect(larkSessionId).not.toBe('')
    expect(delivery.ownsSession(larkSessionId)).toBe(true)

    const nativeWeb = delivery.bindNativeWebOwner(harness.ctx, {
      principal: OWNER_WEB_PRINCIPAL,
      workspace: ws.workspace,
      preset: 'standard',
    })
    try {
      expect(nativeWeb.ownsSession(larkSessionId)).toBe(true)
      const chatCtx = await consoleSvc.assistantChatContext()
      expect(chatCtx.activeSessionId).toBe(larkSessionId)
      expect(policy.raySelf?.getSessionRole(larkSessionId)).toBe('front-consciousness')
    } finally {
      await nativeWeb.dispose()
    }
  })

  it('T1-F15-02: Cross-surface turns and worker narrations share and sync one live transcript', async () => {
    const ws = await workspaceTracker.create('t1-f15-02-')
    let dispatched = false
    const harness = await createRayCordisHarness({
      workspace: ws,
      policy: { rules: buildOwnerPolicyRules(ws.workspace) },
      delivery: true,
      personalMemory: true,
      ownerConsole: true,
      llmStream: async function* (options, ctxInfo) {
        const text = flattenMessagesText(options.messages)
        if (text.includes('[Ray Persistent Worker Ticket]')) {
          const reply = '跨端调研工单完成结论'
          yield { type: 'block-start', index: 0, blockType: 'text' }
          yield { type: 'text-delta', index: 0, text: reply }
          yield { type: 'block-end', index: 0, block: { type: 'text', text: reply } }
          yield { type: 'usage', usage: { inputTokens: 12, outputTokens: 8, totalTokens: 20 } }
          yield { type: 'finish', reason: { kind: 'stop' } }
          return
        }
        if (text.includes('触发后台调研') && !dispatched && !hasToolResult(options.messages, 'ticket_dispatch')) {
          dispatched = true
          const callId = ToolCallId(`t1-f15-02-disp-${ctxInfo.callIndex}`)
          const args = JSON.stringify({ title: '跨端同步调研', objective: '输出统一同步结果' })
          yield { type: 'block-start', index: 0, blockType: 'tool-call' }
          yield { type: 'tool-call-delta', index: 0, id: callId, name: 'ticket_dispatch', argumentsDelta: args }
          yield { type: 'block-end', index: 0, block: { type: 'tool-call', id: callId, name: 'ticket_dispatch', arguments: args } }
          yield { type: 'finish', reason: { kind: 'tool-calls' } }
          return
        }
        const reply = '跨端前台回应完成'
        yield { type: 'block-start', index: 0, blockType: 'text' }
        yield { type: 'text-delta', index: 0, text: reply }
        yield { type: 'block-end', index: 0, block: { type: 'text', text: reply } }
        yield { type: 'finish', reason: { kind: 'stop' } }
      },
    })
    activeHarnesses.push(harness)

    const delivery = harness.delivery!
    pairOwnerAndLinkWeb(delivery)

    await delivery.acceptInbound(larkInbound('ev-sync-1', '飞书第一句 CANARY_LARK_TURN_1'))
    await driveDelivery(delivery)

    const canonicalId = getBindingSessionId(ws)
    const nativeWeb = delivery.bindNativeWebOwner(harness.ctx, {
      principal: OWNER_WEB_PRINCIPAL,
      workspace: ws.workspace,
      preset: 'standard',
    })

    try {
      expect(nativeWeb.ownsSession(canonicalId)).toBe(true)
      const webHandle = await nativeWeb.resume({ resumeSessionId: SessionId(canonicalId) })
      try {
        await nativeWeb.prompt(
          {
            sessionId: canonicalId,
            requestId: 'web-sync-turn-2',
            text: 'Web第二句 CANARY_WEB_TURN_2 触发后台调研',
            content: [{ type: 'text', text: 'Web第二句 CANARY_WEB_TURN_2 触发后台调研' }],
          },
          async () => {
            webHandle.agent.followup(
              createUserMessage({
                content: [{ type: 'text', text: 'Web第二句 CANARY_WEB_TURN_2 触发后台调研' }],
                source: { kind: 'user', rpcId: 'web-sync-turn-2' as never },
              }),
            )
            await webHandle.agent.whenIdle()
          },
          new AbortController().signal,
        )

        const transcript = flattenMessagesText(webHandle.agent.session.deriveMessages())
        const larkIdx = transcript.indexOf('CANARY_LARK_TURN_1')
        const webIdx = transcript.indexOf('CANARY_WEB_TURN_2')
        expect(larkIdx).toBeGreaterThanOrEqual(0)
        expect(webIdx).toBeGreaterThan(larkIdx)

        await waitUntil('ticket-completed', () =>
          delivery.listRayWorkerTickets().some(t => t.title === '跨端同步调研' && t.status === 'completed'),
        )
        await driveDelivery(delivery)

        const larkNotified = harness.sends.some(s => s.text.includes('跨端同步调研'))
        const webNotified = nativeWeb.notifications(canonicalId).some(n => n.text.includes('跨端同步调研'))
        expect(larkNotified).toBe(true)
        expect(webNotified).toBe(true)
      } finally {
        await webHandle.dispose()
      }
    } finally {
      await nativeWeb.dispose()
    }
  })

  it('T1-F15-03: Single-live canonical SessionId survives cold restart (restartHarness)', async () => {
    const ws = await workspaceTracker.create('t1-f15-03-')
    const harness1 = await createRayCordisHarness({
      workspace: ws,
      policy: { rules: buildOwnerPolicyRules(ws.workspace) },
      delivery: true,
      personalMemory: true,
      ownerConsole: true,
      llmStream: async function* () {
        yield { type: 'block-start', index: 0, blockType: 'text' }
        yield { type: 'text-delta', index: 0, text: '冷重启持久化确认' }
        yield { type: 'block-end', index: 0, block: { type: 'text', text: '冷重启持久化确认' } }
        yield { type: 'finish', reason: { kind: 'stop' } }
      },
    })
    activeHarnesses.push(harness1)

    const d1 = harness1.delivery!
    pairOwnerAndLinkWeb(d1)

    await d1.acceptInbound(larkInbound('ev-restart-1', '重启前飞书消息 PHASE1_CANARY'))
    await driveDelivery(d1)
    const phase1SessionId = getBindingSessionId(ws)
    expect(phase1SessionId).not.toBe('')
    await harness1.ctx.sessionPersistence.flush()

    const harness2 = await harness1.restartHarness()
    activeHarnesses[activeHarnesses.length - 1] = harness2

    const d2 = harness2.delivery!
    const console2 = harness2.ownerConsole as unknown as OwnerConsoleServiceLike

    await d2.acceptInbound(larkInbound('ev-restart-2', '重启后飞书消息 PHASE2_CANARY'))
    await driveDelivery(d2)

    const phase2SessionId = getBindingSessionId(ws)
    expect(phase2SessionId).toBe(phase1SessionId)

    const stat = await harness2.ctx.sessionPersistence.stat(SessionId(phase2SessionId))
    expect(stat).toBeDefined()

    const nativeWeb2 = d2.bindNativeWebOwner(harness2.ctx, {
      principal: OWNER_WEB_PRINCIPAL,
      workspace: ws.workspace,
      preset: 'standard',
    })
    try {
      expect(nativeWeb2.ownsSession(phase1SessionId)).toBe(true)
      const chatCtx2 = await console2.assistantChatContext()
      expect(chatCtx2.activeSessionId).toBe(phase1SessionId)

      const resumed = await harness2.ctx.agents.resume({ resumeSessionId: SessionId(phase2SessionId) })
      try {
        const text = flattenMessagesText(resumed.agent.session.deriveMessages())
        expect(text).toContain('PHASE1_CANARY')
        expect(text).toContain('PHASE2_CANARY')
      } finally {
        await resumed.dispose()
      }
    } finally {
      await nativeWeb2.dispose()
    }
  })

  it('T1-F15-04: Single-live session ownership & AssistantChatRegistry compatibility', async () => {
    const ws = await workspaceTracker.create('t1-f15-04-')
    const harness = await createRayCordisHarness({
      workspace: ws,
      policy: { rules: buildOwnerPolicyRules(ws.workspace) },
      delivery: true,
      ownerConsole: true,
    })
    activeHarnesses.push(harness)

    const delivery = harness.delivery!
    const consoleSvc = harness.ownerConsole as unknown as OwnerConsoleServiceLike
    pairPrincipal(delivery, OWNER_LARK_PRINCIPAL)

    await delivery.acceptInbound(larkInbound('ev-own-1', '校验所有权'))
    await driveDelivery(delivery)
    const canonicalSid = getBindingSessionId(ws)
    expect(delivery.ownsSession(canonicalSid)).toBe(true)
    expect(delivery.ownsSession('non-existent-session-xyz')).toBe(false)

    const frontHandle = await harness.ctx.agents.resume({ resumeSessionId: SessionId(canonicalSid) })
    try {
      expect(delivery.isOwnerSessionAgent(frontHandle.agent)).toBe(true)
    } finally {
      await frontHandle.dispose()
    }

    const regRes = await consoleSvc.registerAssistantSession(canonicalSid, true)
    expect(regRes.applied).toBe(true)
    expect(consoleSvc.ownsAssistantSession(canonicalSid)).toBe(true)
    expect(consoleSvc.ownsAssistantSession('unknown-session-999')).toBe(false)

    const regCompat = await consoleSvc.registerAssistantSession('manual-desktop-compat-1', false)
    expect(regCompat.applied).toBe(true)
    expect(consoleSvc.ownsAssistantSession('manual-desktop-compat-1')).toBe(true)
    const chatCtx = await consoleSvc.assistantChatContext()
    expect(chatCtx.knownSessionIds).toContain(canonicalSid)
    expect(chatCtx.knownSessionIds).toContain('manual-desktop-compat-1')
    expect(chatCtx.activeSessionId).toBe(canonicalSid)
  })

  it('T1-F15-05: Historical multi-surface session convergence preserves prior turns', async () => {
    const ws = await workspaceTracker.create('t1-f15-05-')
    const harness1 = await createRayCordisHarness({
      workspace: ws,
      policy: { rules: buildOwnerPolicyRules(ws.workspace) },
      delivery: true,
      personalMemory: true,
      ownerConsole: true,
    })
    activeHarnesses.push(harness1)

    const d1 = harness1.delivery!
    pairOwnerAndLinkWeb(d1)

    await d1.acceptInbound(larkInbound('ev-hist-lark', '历史飞书会话内容 HIST_LARK_CANARY'))
    await driveDelivery(d1)
    const larkOldSid = getBindingSessionId(ws)
    await harness1.ctx.sessionPersistence.flush()

    // Seed a separate historical web session in delivery.sqlite + SavedSession
    const webOldSid = 'web-old-2'
    const desktopOldSid = 'desktop-old-3'
    const deliveryDbPath = join(ws.stateDir, 'delivery.sqlite')
    const ddb = new DatabaseSync(deliveryDbPath)
    try {
      const larkRow = ddb
        .prepare("SELECT principal_id, principal_json, workspace, agent_preset, policy_ref FROM conversation_bindings WHERE session_id = ?")
        .get(larkOldSid) as {
          principal_id: string
          principal_json: string
          workspace: string
          agent_preset: string
          policy_ref: string
        } | undefined
      expect(larkRow).toBeDefined()
      const webConv = {
        account: 'web-1',
        channel: 'web',
        chat: webOldSid,
        kind: 'dm',
        tenant: 'local',
      }
      const webConvJson = JSON.stringify(webConv)
      const webConvHash = createHash('sha256').update(webConvJson).digest('hex')
      const now = Date.now()
      ddb.prepare(`
        INSERT OR IGNORE INTO conversation_bindings (
          id, conversation_hash, conversation_json, principal_id, principal_json, workspace, agent_preset,
          session_id, generation, policy_ref, status, created_at, updated_at, version
        ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, 1, ?, 'active', ?, ?, 1)
      `).run(
        `binding_${webOldSid}`,
        webConvHash,
        webConvJson,
        larkRow!.principal_id,
        larkRow!.principal_json,
        larkRow!.workspace,
        larkRow!.agent_preset,
        webOldSid,
        larkRow!.policy_ref,
        now,
        now,
      )
    } finally {
      ddb.close()
    }

    // Seed assistant-sessions.json with desktop-old-3
    const ocDir = join(ws.dshHome, 'owner-console')
    mkdirSync(ocDir, { recursive: true })
    writeFileSync(
      join(ocDir, 'assistant-sessions.json'),
      JSON.stringify({
        schemaVersion: 1,
        activeSessionId: desktopOldSid,
        sessionIds: [desktopOldSid],
      }),
      'utf8',
    )

    // Seed SavedSession entries for web-old-2 and desktop-old-3
    for (const [sid, canary] of [
      [webOldSid, 'HIST_WEB_CANARY'],
      [desktopOldSid, 'HIST_DESKTOP_CANARY'],
    ] as const) {
      const now = Date.now()
      harness1.savedSessions.set(sid, {
        header: {
          version: SESSION_FORMAT_VERSION,
          id: SessionId(sid),
          createdAt: now,
          cwd: ws.workspace,
          isSeeded: false,
          agentPreset: 'standard',
        },
        events: [
          {
            seq: SessionSeq(1),
            time: now,
            type: 'turn/start',
            data: { turn: 1 },
          } as SessionEvent,
          {
            seq: SessionSeq(2),
            time: now + 1,
            type: 'user/message',
            data: createUserMessage({
              content: [{ type: 'text', text: canary }],
              source: { kind: 'user' },
            }),
            surfaceOp: 'append',
          } as SessionEvent,
          {
            seq: SessionSeq(3),
            time: now + 2,
            type: 'turn/end',
            data: { turn: 1, reason: { kind: 'completed' } },
          } as SessionEvent,
        ],
        inheritedEventCount: SessionLogOffset(0),
      })
    }

    // Cold restart onto unified M4 convergence
    const harness2 = await harness1.restartHarness()
    activeHarnesses[activeHarnesses.length - 1] = harness2

    const d2 = harness2.delivery!
    const console2 = harness2.ownerConsole as unknown as OwnerConsoleServiceLike
    const nativeWeb2 = d2.bindNativeWebOwner(harness2.ctx, {
      principal: OWNER_WEB_PRINCIPAL,
      workspace: ws.workspace,
      preset: 'standard',
    })
    try {
      const chatCtx = await console2.assistantChatContext()
      expect(chatCtx.activeSessionId).not.toBeNull()
      const canonicalId = chatCtx.activeSessionId!
      expect(d2.ownsSession(canonicalId)).toBe(true)
      expect(nativeWeb2.ownsSession(canonicalId)).toBe(true)
      expect(canonicalId).not.toBe(desktopOldSid)

      const turnsFile = join(ws.rayHome, 'life-stream', 'turns.jsonl')
      expect(existsSync(turnsFile)).toBe(true)
      const turnsContent = readFileSync(turnsFile, 'utf8')
      expect(turnsContent).toContain('HIST_LARK_CANARY')
      expect(turnsContent).toContain('HIST_WEB_CANARY')
      expect(turnsContent).toContain('HIST_DESKTOP_CANARY')
    } finally {
      await nativeWeb2.dispose()
    }
  })
})

// ============================================================================
// Feature 16: Non-Blocking Front & Unified Controlled Workers
// ============================================================================
describe('Tier 1 — F16: Non-Blocking Front Consciousness & Controlled Workers', () => {
  it('T1-F16-01: Non-blocking front consciousness while concurrent workers run (no claimInbox or Web busy blocking)', async () => {
    const ws = await workspaceTracker.create('t1-f16-01-')
    const slowGate1 = deferred<void>()
    const slowGate2 = deferred<void>()
    const slowEntered1 = deferred<void>()
    const slowEntered2 = deferred<void>()
    const larkGate = deferred<void>()
    let dispatchedCount = 0

    const dshTools = await loadDshTools<{
      defineTool: (def: unknown) => unknown
    }>()

    const harness = await createRayCordisHarness({
      workspace: ws,
      policy: { rules: buildOwnerPolicyRules(ws.workspace) },
      delivery: true,
      personalMemory: true,
      beforeAgentLoop(boot) {
        boot.ctx.tools.register(
          dshTools.defineTool({
            name: 'worker_step',
            description: 'Controlled worker step gate.',
            parameters: { label: { type: 'string', required: true } },
            output: {
              schema: {
                type: 'object',
                additionalProperties: false,
                properties: { ok: { type: 'boolean', required: true } },
              },
              render: (_a: unknown, v: unknown) => [{ type: 'text', text: JSON.stringify(v) }],
            },
            async execute(args: { label: string }, exec: { signal: AbortSignal }) {
              if (args.label === 'w1') {
                slowEntered1.resolve()
                await raceAbort(slowGate1.promise, exec.signal)
              } else if (args.label === 'w2') {
                slowEntered2.resolve()
                await raceAbort(slowGate2.promise, exec.signal)
              }
              return { ok: true }
            },
          }) as never,
        )
      },
      llmStream: async function* (options, ctxInfo) {
        const text = flattenMessagesText(options.messages)
        if (text.includes('[Ray Persistent Worker Ticket]')) {
          if (!hasToolResult(options.messages, 'worker_step')) {
            const label = text.includes('慢工单1') ? 'w1' : 'w2'
            const callId = ToolCallId(`ws-${label}-${ctxInfo.callIndex}`)
            const args = JSON.stringify({ label })
            yield { type: 'block-start', index: 0, blockType: 'tool-call' }
            yield { type: 'tool-call-delta', index: 0, id: callId, name: 'worker_step', argumentsDelta: args }
            yield { type: 'block-end', index: 0, block: { type: 'tool-call', id: callId, name: 'worker_step', arguments: args } }
            yield { type: 'finish', reason: { kind: 'tool-calls' } }
            return
          }
          const doneText = '慢工单已完成'
          yield { type: 'block-start', index: 0, blockType: 'text' }
          yield { type: 'text-delta', index: 0, text: doneText }
          yield { type: 'block-end', index: 0, block: { type: 'text', text: doneText } }
          yield { type: 'finish', reason: { kind: 'stop' } }
          return
        }

        const lastText = lastOwnerTurnText(options.messages)

        if (lastText.includes('派发两个慢工单') && dispatchedCount === 0 && countToolResults(options.messages, 'ticket_dispatch') < 2) {
          dispatchedCount += 1
          const c1 = ToolCallId(`disp1-${ctxInfo.callIndex}`)
          const c2 = ToolCallId(`disp2-${ctxInfo.callIndex}`)
          const a1 = JSON.stringify({ title: '慢工单1', objective: '执行长任务1' })
          const a2 = JSON.stringify({ title: '慢工单2', objective: '执行长任务2' })
          yield { type: 'block-start', index: 0, blockType: 'tool-call' }
          yield { type: 'tool-call-delta', index: 0, id: c1, name: 'ticket_dispatch', argumentsDelta: a1 }
          yield { type: 'block-end', index: 0, block: { type: 'tool-call', id: c1, name: 'ticket_dispatch', arguments: a1 } }
          yield { type: 'block-start', index: 1, blockType: 'tool-call' }
          yield { type: 'tool-call-delta', index: 1, id: c2, name: 'ticket_dispatch', argumentsDelta: a2 }
          yield { type: 'block-end', index: 1, block: { type: 'tool-call', id: c2, name: 'ticket_dispatch', arguments: a2 } }
          yield { type: 'finish', reason: { kind: 'tool-calls' } }
          return
        }

        if (lastText.includes('飞书长前台回合')) {
          await raceAbort(larkGate.promise, options.signal)
          const reply = '飞书慢前台也顺利完成'
          yield { type: 'block-start', index: 0, blockType: 'text' }
          yield { type: 'text-delta', index: 0, text: reply }
          yield { type: 'block-end', index: 0, block: { type: 'text', text: reply } }
          yield { type: 'finish', reason: { kind: 'stop' } }
          return
        }

        const reply = `即时回应: ${lastText}`
        yield { type: 'block-start', index: 0, blockType: 'text' }
        yield { type: 'text-delta', index: 0, text: reply }
        yield { type: 'block-end', index: 0, block: { type: 'text', text: reply } }
        yield { type: 'finish', reason: { kind: 'stop' } }
      },
    })
    activeHarnesses.push(harness)

    const delivery = harness.delivery!
    pairOwnerAndLinkWeb(delivery)

    await delivery.acceptInbound(larkInbound('ev-disp-2slow', '派发两个慢工单'))
    await driveDelivery(delivery)
    await withDeadline('both-workers-entered', Promise.all([slowEntered1.promise, slowEntered2.promise]))

    const canonicalSid = getBindingSessionId(ws)
    const nativeWeb = delivery.bindNativeWebOwner(harness.ctx, {
      principal: OWNER_WEB_PRINCIPAL,
      workspace: ws.workspace,
      preset: 'standard',
    })
    try {
      // Start a slow direct Lark foreground turn AND concurrently send another direct Lark + Web turn
      await delivery.acceptInbound(larkInbound('ev-lark-slow-front', '飞书长前台回合'))
      const tickPromise = delivery.tick()
      await waitUntil('lark-turn-inflight', () => harness.ctx.agents.get(SessionId(canonicalSid))?.status === 'running')

      // Concurrent Web prompt must NOT throw SessionLeaseUnavailable('busy')
      const webHandle = await nativeWeb.resume({ resumeSessionId: SessionId(canonicalSid) })
      try {
        await expect(
          nativeWeb.prompt(
            {
              sessionId: canonicalSid,
              requestId: 'web-concurrent-turn',
              text: 'Web并发直连消息',
              content: [{ type: 'text', text: 'Web并发直连消息' }],
            },
            async () => {
              webHandle.agent.followup(
                createUserMessage({
                  content: [{ type: 'text', text: 'Web并发直连消息' }],
                  source: { kind: 'user', rpcId: 'web-concurrent-turn' as never },
                }),
              )
              larkGate.resolve()
              await webHandle.agent.whenIdle()
              return 'ok'
            },
            new AbortController().signal,
          ),
        ).resolves.toBe('ok')
      } finally {
        await webHandle.dispose()
      }

      await tickPromise
      await delivery.whenIdle()

      // Workers are still running uninterrupted
      const runningTickets = delivery.listRayWorkerTickets().filter(t => t.status === 'running')
      expect(runningTickets).toHaveLength(2)
    } finally {
      slowGate1.resolve()
      slowGate2.resolve()
      await nativeWeb.dispose()
    }
  })

  it('T1-F16-02: Mid-run owner interruption routes ticket_followup (steer) without cancelling worker', async () => {
    const ws = await workspaceTracker.create('t1-f16-02-')
    const gate = deferred<void>()
    const entered = deferred<void>()
    let ticketAId = ''
    let dispatched = false
    let steered = false

    const dshTools = await loadDshTools<{ defineTool: (def: unknown) => unknown }>()

    const harness = await createRayCordisHarness({
      workspace: ws,
      policy: { rules: buildOwnerPolicyRules(ws.workspace) },
      delivery: true,
      beforeAgentLoop(boot) {
        boot.ctx.tools.register(
          dshTools.defineTool({
            name: 'worker_step',
            description: 'Interruptible worker step.',
            parameters: { label: { type: 'string', required: true } },
            output: {
              schema: { type: 'object', additionalProperties: false, properties: { done: { type: 'boolean', required: true } } },
              render: (_a: unknown, v: unknown) => [{ type: 'text', text: JSON.stringify(v) }],
            },
            async execute(_args: { label: string }, exec: { signal: AbortSignal }) {
              entered.resolve()
              await raceAbort(gate.promise, exec.signal)
              return { done: true }
            },
          }) as never,
        )
      },
      llmStream: async function* (options, ctxInfo) {
        const allText = flattenMessagesText(options.messages)
        if (allText.includes('[Ray Persistent Worker Ticket]')) {
          if (!hasToolResult(options.messages, 'worker_step')) {
            const cid = ToolCallId(`steer-w-${ctxInfo.callIndex}`)
            const args = '{"label":"A"}'
            yield { type: 'block-start', index: 0, blockType: 'tool-call' }
            yield { type: 'tool-call-delta', index: 0, id: cid, name: 'worker_step', argumentsDelta: args }
            yield { type: 'block-end', index: 0, block: { type: 'tool-call', id: cid, name: 'worker_step', arguments: args } }
            yield { type: 'finish', reason: { kind: 'tool-calls' } }
            return
          }
          const note = allText.includes('补充安全边界') ? '（已包含安全边界）' : ''
          const reply = `调研完成${note}`
          yield { type: 'block-start', index: 0, blockType: 'text' }
          yield { type: 'text-delta', index: 0, text: reply }
          yield { type: 'block-end', index: 0, block: { type: 'text', text: reply } }
          yield { type: 'finish', reason: { kind: 'stop' } }
          return
        }

        const lastText = lastOwnerTurnText(options.messages)

        if (lastText.includes('启动工单A') && !dispatched && !hasToolResult(options.messages, 'ticket_dispatch')) {
          dispatched = true
          const cid = ToolCallId(`disp-a-${ctxInfo.callIndex}`)
          const args = JSON.stringify({ title: '工单A', objective: '调研并发模型' })
          yield { type: 'block-start', index: 0, blockType: 'tool-call' }
          yield { type: 'tool-call-delta', index: 0, id: cid, name: 'ticket_dispatch', argumentsDelta: args }
          yield { type: 'block-end', index: 0, block: { type: 'tool-call', id: cid, name: 'ticket_dispatch', arguments: args } }
          yield { type: 'finish', reason: { kind: 'tool-calls' } }
          return
        }

        if (lastText.includes('给工单A补充安全边界') && !steered && !hasToolResult(options.messages, 'ticket_followup')) {
          steered = true
          const cid = ToolCallId(`follow-a-${ctxInfo.callIndex}`)
          const args = JSON.stringify({ ticket_id: ticketAId, message: '补充安全边界' })
          yield { type: 'block-start', index: 0, blockType: 'tool-call' }
          yield { type: 'tool-call-delta', index: 0, id: cid, name: 'ticket_followup', argumentsDelta: args }
          yield { type: 'block-end', index: 0, block: { type: 'tool-call', id: cid, name: 'ticket_followup', arguments: args } }
          yield { type: 'finish', reason: { kind: 'tool-calls' } }
          return
        }

        const reply = '前台已处理插话'
        yield { type: 'block-start', index: 0, blockType: 'text' }
        yield { type: 'text-delta', index: 0, text: reply }
        yield { type: 'block-end', index: 0, block: { type: 'text', text: reply } }
        yield { type: 'finish', reason: { kind: 'stop' } }
      },
    })
    activeHarnesses.push(harness)

    const delivery = harness.delivery!
    pairPrincipal(delivery, OWNER_LARK_PRINCIPAL)

    await delivery.acceptInbound(larkInbound('ev-start-a', '启动工单A'))
    await driveDelivery(delivery)
    await withDeadline('entered', entered.promise)

    const ticket = delivery.listRayWorkerTickets().find(t => t.title === '工单A')
    expect(ticket).toBeDefined()
    ticketAId = ticket!.ticketId
    const workerAgent = harness.ctx.agents.get(SessionId(ticket!.sessionId))!
    const cancelSpy = vi.spyOn(workerAgent, 'cancel')

    await delivery.acceptInbound(larkInbound('ev-steer-a', '给工单A补充安全边界'))
    await driveDelivery(delivery)

    expect(cancelSpy).not.toHaveBeenCalled()
    expect(delivery.workerTicketsRuntime()!.listTicketEvents(ticketAId).some(e => e.kind === 'steer')).toBe(true)

    gate.resolve()
    await waitUntil('settled-a', () => delivery.listRayWorkerTickets().find(t => t.ticketId === ticketAId)?.status === 'completed')
    const after = delivery.listRayWorkerTickets().find(t => t.ticketId === ticketAId)!
    expect(after.resultSummary).toContain('已包含安全边界')
  })

  it('T1-F16-03: Idle/terminal ticket follow-up routes deliveryMode followup and resumes worker', async () => {
    const ws = await workspaceTracker.create('t1-f16-03-')
    let ticketId = ''
    let dispatched = false
    let followedUp = false

    const harness = await createRayCordisHarness({
      workspace: ws,
      policy: { rules: buildOwnerPolicyRules(ws.workspace) },
      delivery: true,
      llmStream: async function* (options, ctxInfo) {
        const allText = flattenMessagesText(options.messages)
        if (allText.includes('[Ray Persistent Worker Ticket]')) {
          const reply = allText.includes('二次追加要求') ? '二次追加工单已完成' : '初版工单已完成'
          yield { type: 'block-start', index: 0, blockType: 'text' }
          yield { type: 'text-delta', index: 0, text: reply }
          yield { type: 'block-end', index: 0, block: { type: 'text', text: reply } }
          yield { type: 'finish', reason: { kind: 'stop' } }
          return
        }

        const lastText = lastOwnerTurnText(options.messages)

        if (lastText.includes('派发短工单') && !dispatched && !hasToolResult(options.messages, 'ticket_dispatch')) {
          dispatched = true
          const cid = ToolCallId(`disp-f3-${ctxInfo.callIndex}`)
          const args = JSON.stringify({ title: '短工单F3', objective: '快速输出初版' })
          yield { type: 'block-start', index: 0, blockType: 'tool-call' }
          yield { type: 'tool-call-delta', index: 0, id: cid, name: 'ticket_dispatch', argumentsDelta: args }
          yield { type: 'block-end', index: 0, block: { type: 'tool-call', id: cid, name: 'ticket_dispatch', arguments: args } }
          yield { type: 'finish', reason: { kind: 'tool-calls' } }
          return
        }

        if (lastText.includes('请继续追加') && !followedUp && !hasToolResult(options.messages, 'ticket_followup')) {
          followedUp = true
          const cid = ToolCallId(`follow-f3-${ctxInfo.callIndex}`)
          const args = JSON.stringify({ ticket_id: ticketId, message: '二次追加要求' })
          yield { type: 'block-start', index: 0, blockType: 'tool-call' }
          yield { type: 'tool-call-delta', index: 0, id: cid, name: 'ticket_followup', argumentsDelta: args }
          yield { type: 'block-end', index: 0, block: { type: 'tool-call', id: cid, name: 'ticket_followup', arguments: args } }
          yield { type: 'finish', reason: { kind: 'tool-calls' } }
          return
        }

        yield { type: 'block-start', index: 0, blockType: 'text' }
        yield { type: 'text-delta', index: 0, text: '已转交追加' }
        yield { type: 'block-end', index: 0, block: { type: 'text', text: '已转交追加' } }
        yield { type: 'finish', reason: { kind: 'stop' } }
      },
    })
    activeHarnesses.push(harness)

    const delivery = harness.delivery!
    pairPrincipal(delivery, OWNER_LARK_PRINCIPAL)

    await delivery.acceptInbound(larkInbound('ev-f3-1', '派发短工单'))
    await driveDelivery(delivery)
    await waitUntil('f3-first-complete', () => delivery.listRayWorkerTickets().some(t => t.title === '短工单F3' && t.status === 'completed'))
    ticketId = delivery.listRayWorkerTickets().find(t => t.title === '短工单F3')!.ticketId

    await delivery.acceptInbound(larkInbound('ev-f3-2', '请继续追加'))
    await driveDelivery(delivery)

    const events = delivery.workerTicketsRuntime()!.listTicketEvents(ticketId)
    expect(events.some(e => e.kind === 'followup')).toBe(true)

    await waitUntil('f3-second-complete', () => {
      const t = delivery.listRayWorkerTickets().find(item => item.ticketId === ticketId)
      return t?.status === 'completed' && (t.resultSummary?.includes('二次追加工单已完成') ?? false)
    })
  })

  it('T1-F16-04: ticket_handback transitions ticket, narrates, and wakes front consciousness to reroute', async () => {
    const ws = await workspaceTracker.create('t1-f16-04-')
    const handbackGate = deferred<void>()
    let dispatched = false
    let frontLlmCalls = 0
    let frontWokenOnHandback = false
    let frontPromptSawHandbackContext = false

    const harness = await createRayCordisHarness({
      workspace: ws,
      policy: { rules: buildOwnerPolicyRules(ws.workspace) },
      delivery: true,
      llmStream: async function* (options, ctxInfo) {
        const allText = flattenMessagesText(options.messages)
        if (allText.includes('[Ray Persistent Worker Ticket]')) {
          await raceAbort(handbackGate.promise, options.signal)
          if (!hasToolResult(options.messages, 'ticket_handback')) {
            const cid = ToolCallId(`hb-${ctxInfo.callIndex}`)
            const args = JSON.stringify({
              reason: '需要修改安全内核参数',
              summary: '已完成前置检查，需前台协调主人决定',
              suggested_next_step: '请前台重路由并向主人确认提案',
            })
            yield { type: 'block-start', index: 0, blockType: 'tool-call' }
            yield { type: 'tool-call-delta', index: 0, id: cid, name: 'ticket_handback', argumentsDelta: args }
            yield { type: 'block-end', index: 0, block: { type: 'tool-call', id: cid, name: 'ticket_handback', arguments: args } }
            yield { type: 'finish', reason: { kind: 'tool-calls' } }
            return
          }
          const done = '已交回前台'
          yield { type: 'block-start', index: 0, blockType: 'text' }
          yield { type: 'text-delta', index: 0, text: done }
          yield { type: 'block-end', index: 0, block: { type: 'text', text: done } }
          yield { type: 'finish', reason: { kind: 'stop' } }
          return
        }

        frontLlmCalls += 1
        const lastText = lastOwnerTurnText(options.messages)

        if (lastText.includes('派发越界工单Alpha') && !dispatched && !hasToolResult(options.messages, 'ticket_dispatch')) {
          dispatched = true
          const cid = ToolCallId(`disp-hb-${ctxInfo.callIndex}`)
          const args = JSON.stringify({ title: '越界工单HB', objective: '调研内核边界' })
          yield { type: 'block-start', index: 0, blockType: 'tool-call' }
          yield { type: 'tool-call-delta', index: 0, id: cid, name: 'ticket_dispatch', argumentsDelta: args }
          yield { type: 'block-end', index: 0, block: { type: 'tool-call', id: cid, name: 'ticket_dispatch', arguments: args } }
          yield { type: 'finish', reason: { kind: 'tool-calls' } }
          return
        }

        if (
          dispatched
          && (
            allText.includes('handed_back')
            || allText.includes('需要修改安全内核参数')
            || lastText.includes('handback')
            || lastText.includes('交回')
          )
        ) {
          frontWokenOnHandback = true
          if (allText.includes('越界工单HB') && (allText.includes('handed_back') || allText.includes('需要修改安全内核参数'))) {
            frontPromptSawHandbackContext = true
          }
          const reply = '前台已唤醒并重路由越界工单HB的 handback 请求。'
          yield { type: 'block-start', index: 0, blockType: 'text' }
          yield { type: 'text-delta', index: 0, text: reply }
          yield { type: 'block-end', index: 0, block: { type: 'text', text: reply } }
          yield { type: 'finish', reason: { kind: 'stop' } }
          return
        }

        const reply = '已派出越界工单HB。'
        yield { type: 'block-start', index: 0, blockType: 'text' }
        yield { type: 'text-delta', index: 0, text: reply }
        yield { type: 'block-end', index: 0, block: { type: 'text', text: reply } }
        yield { type: 'finish', reason: { kind: 'stop' } }
      },
    })
    activeHarnesses.push(harness)

    const delivery = harness.delivery!
    pairPrincipal(delivery, OWNER_LARK_PRINCIPAL)

    await delivery.acceptInbound(larkInbound('ev-hb-1', '派发越界工单Alpha'))
    await driveDelivery(delivery)
    const canonicalSid = getBindingSessionId(ws)
    expect(harness.ctx.agents.get(SessionId(canonicalSid))?.status ?? 'idle').toBe('idle')
    expect(frontWokenOnHandback).toBe(false)
    expect(frontPromptSawHandbackContext).toBe(false)
    const frontCallsBeforeHandback = frontLlmCalls

    handbackGate.resolve()
    await waitUntil('ticket-handed-back', () =>
      delivery.listRayWorkerTickets().some(t => t.title === '越界工单HB' && t.status === 'handed_back'),
    )
    await driveDelivery(delivery)

    const ticket = delivery.listRayWorkerTickets().find(t => t.title === '越界工单HB')!
    expect(ticket.status).toBe('handed_back')
    expect(ticket.handbackReason).toContain('需要修改安全内核参数')
    expect(harness.sends.some(s => s.text.includes('越界工单HB'))).toBe(true)

    await waitUntil(
      'front-woken-reroute',
      () => frontLlmCalls > frontCallsBeforeHandback && frontWokenOnHandback,
      undefined,
      2_500,
    )
    await waitUntil('front-reroute-settled', () => {
      const a = harness.ctx.agents.get(SessionId(canonicalSid))
      return a === undefined || a.status === 'idle'
    })
    expect(frontLlmCalls).toBeGreaterThan(frontCallsBeforeHandback)
    expect(frontWokenOnHandback).toBe(true)
    expect(frontPromptSawHandbackContext).toBe(true)
    const frontResume = await harness.ctx.agents.resume({ resumeSessionId: SessionId(canonicalSid) })
    try {
      expect(flattenMessagesText(frontResume.agent.session.deriveMessages())).toContain('前台已唤醒并重路由越界工单HB')
    } finally {
      await frontResume.dispose()
    }
  })

  it('T1-F16-05: Kernel maxConcurrentWorkers and RayEnergyRuntime (incl. subagent accounting) enforcement', async () => {
    const ws = await workspaceTracker.create('t1-f16-05-')
    const kernelDir = join(ws.rayHome, 'kernel')
    mkdirSync(kernelDir, { recursive: true })
    writeFileSync(
      join(kernelDir, RAY_KERNEL_FILENAME),
      JSON.stringify(createDefaultBodyKernel(Date.now(), { maxConcurrentWorkers: 2 }), null, 2),
      'utf8',
    )

    const workerGate = deferred<void>()
    const dshTools = await loadDshTools<{ defineTool: (def: unknown) => unknown }>()
    const harness = await createRayCordisHarness({
      workspace: ws,
      policy: { rules: buildOwnerPolicyRules(ws.workspace) },
      delivery: true,
      beforeAgentLoop(boot) {
        boot.ctx.tools.register(
          dshTools.defineTool({
            name: 'worker_step',
            description: 'Blocks worker while testing concurrency cap.',
            parameters: { label: { type: 'string', required: true } },
            output: {
              schema: { type: 'object', additionalProperties: false, properties: { ok: { type: 'boolean', required: true } } },
              render: (_a: unknown, v: unknown) => [{ type: 'text', text: JSON.stringify(v) }],
            },
            async execute(_args: unknown, exec: { signal: AbortSignal }) {
              await raceAbort(workerGate.promise, exec.signal)
              return { ok: true }
            },
          }) as never,
        )
      },
      llmStream: async function* (options, ctxInfo) {
        const allText = flattenMessagesText(options.messages)
        if (allText.includes('[Ray Persistent Worker Ticket]') && !hasToolResult(options.messages, 'worker_step')) {
          const cid = ToolCallId(`ws-cap-${ctxInfo.callIndex}`)
          yield { type: 'block-start', index: 0, blockType: 'tool-call' }
          yield { type: 'tool-call-delta', index: 0, id: cid, name: 'worker_step', argumentsDelta: '{"label":"cap"}' }
          yield { type: 'block-end', index: 0, block: { type: 'tool-call', id: cid, name: 'worker_step', arguments: '{"label":"cap"}' } }
          yield { type: 'finish', reason: { kind: 'tool-calls' } }
          return
        }
        yield { type: 'block-start', index: 0, blockType: 'text' }
        yield { type: 'text-delta', index: 0, text: '子代理或工单响应' }
        yield { type: 'block-end', index: 0, block: { type: 'text', text: '子代理或工单响应' } }
        yield { type: 'usage', usage: { inputTokens: 100, outputTokens: 50, totalTokens: 150 } }
        yield { type: 'finish', reason: { kind: 'stop' } }
      },
    })
    activeHarnesses.push(harness)

    const delivery = harness.delivery!
    const policy = harness.policy!
    pairPrincipal(delivery, OWNER_LARK_PRINCIPAL)

    await delivery.acceptInbound(larkInbound('ev-cap-init', '初始化前台会话'))
    await driveDelivery(delivery)
    const canonicalSid = getBindingSessionId(ws)
    const frontHandle = await harness.ctx.agents.resume({
      resumeSessionId: SessionId(canonicalSid),
      setup: async (agentCtx, prepared) => {
        if (prepared !== undefined) {
          const unbind = harness.policy!.bindInitiator(prepared, 'external', 'lark/bot-1/tenant-a/ou_owner')
          agentCtx.effect(() => unbind)
        }
      },
    })
    const runtime = delivery.workerTicketsRuntime()!

    try {
      // Subagent turn with 150 tokens MUST be accounted in RayEnergyRuntime
      const energyBefore = policy.raySelf!.energySnapshot().ownerTokensUsed
      const subHandle = await harness.ctx.agents.create({
        sessionId: SessionId('subagent-energy-check-1'),
        meta: { cwd: ws.workspace, agentPreset: 'standard', origin: 'subagent' },
        agentOptions: { provider: 'mock', model: 'ray-fast' },
      })
      try {
        subHandle.agent.followup(
          createUserMessage({
            content: [{ type: 'text', text: '执行子代理记账测试' }],
            source: { kind: 'user' },
          }),
        )
        await subHandle.agent.whenIdle()
      } finally {
        await subHandle.dispose()
      }

      const energyAfter = policy.raySelf!.energySnapshot().ownerTokensUsed
      expect(energyAfter - energyBefore).toBeGreaterThanOrEqual(150)

      const edb = new DatabaseSync(join(ws.rayHome, 'energy', 'energy.sqlite'), { readOnly: true })
      try {
        const rows = edb
          .prepare('SELECT tokens, session_id FROM ray_energy_events WHERE session_id = ?')
          .all('subagent-energy-check-1') as { tokens: number; session_id: string }[]
        expect(rows.reduce((sum, r) => sum + r.tokens, 0)).toBeGreaterThanOrEqual(150)
      } finally {
        edb.close()
      }

      // maxConcurrentWorkers: 2 => 1st & 2nd run, 3rd queues cleanly by priority
      const t1 = await runtime.dispatchTicket(frontHandle.agent, { title: '并发1', objective: '任务1' })
      const t2 = await runtime.dispatchTicket(frontHandle.agent, { title: '并发2', objective: '任务2' })
      expect(t1.status).toBe('running')
      expect(t2.status).toBe('running')

      const t3 = await runtime.dispatchTicket(frontHandle.agent, { title: '并发3', objective: '超出并发上限' })
      expect(t3.status).toBe('queued')
      expect(t3.queuePosition).toBe(1)
    } finally {
      workerGate.resolve()
      await frontHandle.dispose()
    }
  })

  it('T1-F16-06: Cold restart recovery (recoverRayWorkerTickets) & unified work-items/goals/ownerConsole state', async () => {
    const ws = await workspaceTracker.create('t1-f16-06-')
    const workItemsPkg = await loadWorkspacePackage<{
      AssistantWorkItemsService: new (ctx: Context, config: unknown) => unknown
    }>('assistant-work-items')
    const goalsPkg = await loadWorkspacePackage<{
      AssistantGoalsService: new (ctx: Context, config: unknown) => unknown
    }>('assistant-goals')

    const stepCGate = deferred<void>()
    const stepCEntered = deferred<void>()
    let dispatchedC = false
    const workItemsDbPath = join(ws.rayHome, 'state', 'assistant-work-items', 'state.sqlite')
    const workItemsRoot = join(ws.rayHome, 'state', 'assistant-work-items', 'work')
    const goalsDbPath = join(ws.rayHome, 'state', 'assistant-goals', 'goals.sqlite')
    const dshTools = await loadDshTools<{ defineTool: (def: unknown) => unknown }>()

    const makeBeforeAgentLoop = () => async (boot: { ctx: Context; phase: number }) => {
      boot.ctx.tools.register(
        dshTools.defineTool({
          name: 'worker_step',
          description: 'Worker C step.',
          parameters: { label: { type: 'string', required: true } },
          output: {
            schema: { type: 'object', additionalProperties: false, properties: { ok: { type: 'boolean', required: true } } },
            render: (_a: unknown, v: unknown) => [{ type: 'text', text: JSON.stringify(v) }],
          },
          async execute(_args: unknown, exec: { signal: AbortSignal }) {
            stepCEntered.resolve()
            if (boot.phase === 1) {
              await raceAbort(stepCGate.promise, exec.signal)
            }
            return { ok: true }
          },
        }) as never,
      )
      await boot.ctx.plugin(workItemsPkg.AssistantWorkItemsService as never, {
        enabled: true,
        mode: 'observe',
        databasePath: workItemsDbPath,
        workRoot: workItemsRoot,
      } as never)
      await boot.ctx.plugin(goalsPkg.AssistantGoalsService as never, {
        databasePath: goalsDbPath,
      } as never)
    }

    const harness1 = await createRayCordisHarness({
      workspace: ws,
      policy: { rules: buildOwnerPolicyRules(ws.workspace) },
      delivery: true,
      ownerConsole: true,
      beforeAgentLoop: makeBeforeAgentLoop(),
      llmStream: async function* (options, ctxInfo) {
        const allText = flattenMessagesText(options.messages)
        if (allText.includes('[Ray Persistent Worker Ticket]')) {
          if (!allText.includes('宿主刚刚重启恢复')) {
            const cid = ToolCallId(`wc-${ctxInfo.callIndex}`)
            yield { type: 'block-start', index: 0, blockType: 'tool-call' }
            yield { type: 'tool-call-delta', index: 0, id: cid, name: 'worker_step', argumentsDelta: '{"label":"workerC"}' }
            yield { type: 'block-end', index: 0, block: { type: 'tool-call', id: cid, name: 'worker_step', arguments: '{"label":"workerC"}' } }
            yield { type: 'finish', reason: { kind: 'tool-calls' } }
            return
          }
          const done = 'C重启恢复任务完成'
          yield { type: 'block-start', index: 0, blockType: 'text' }
          yield { type: 'text-delta', index: 0, text: done }
          yield { type: 'block-end', index: 0, block: { type: 'text', text: done } }
          yield { type: 'finish', reason: { kind: 'stop' } }
          return
        }

        const lastText = lastOwnerTurnText(options.messages)
        if (lastText.includes('启动长期任务C') && !dispatchedC && !hasToolResult(options.messages, 'ticket_dispatch')) {
          dispatchedC = true
          const cid = ToolCallId(`disp-c-${ctxInfo.callIndex}`)
          const args = JSON.stringify({ title: 'C重启恢复任务', objective: '跨重启恢复并统一结算' })
          yield { type: 'block-start', index: 0, blockType: 'tool-call' }
          yield { type: 'tool-call-delta', index: 0, id: cid, name: 'ticket_dispatch', argumentsDelta: args }
          yield { type: 'block-end', index: 0, block: { type: 'tool-call', id: cid, name: 'ticket_dispatch', arguments: args } }
          yield { type: 'finish', reason: { kind: 'tool-calls' } }
          return
        }

        yield { type: 'block-start', index: 0, blockType: 'text' }
        yield { type: 'text-delta', index: 0, text: '已派出C任务' }
        yield { type: 'block-end', index: 0, block: { type: 'text', text: '已派出C任务' } }
        yield { type: 'finish', reason: { kind: 'stop' } }
      },
    })
    activeHarnesses.push(harness1)

    const d1 = harness1.delivery!
    pairPrincipal(d1, OWNER_LARK_PRINCIPAL)
    await d1.acceptInbound(larkInbound('ev-c-start', '启动长期任务C'))
    await driveDelivery(d1)
    await withDeadline('stepCEntered', stepCEntered.promise)

    const ticketC = d1.listRayWorkerTickets().find(t => t.title === 'C重启恢复任务')!
    expect(ticketC.status).toBe('running')
    await harness1.ctx.sessionPersistence.flush()

    const harness2 = await harness1.restartHarness()
    activeHarnesses[activeHarnesses.length - 1] = harness2

    const d2 = harness2.delivery!
    const console2 = harness2.ownerConsole as unknown as OwnerConsoleServiceLike

    const recoveredCount = await d2.recoverRayWorkerTickets()
    expect(recoveredCount).toBe(1)

    await waitUntil('c-completed', () =>
      d2.listRayWorkerTickets().find(t => t.ticketId === ticketC.ticketId)?.status === 'completed',
    )
    await driveDelivery(d2)

    expect(d2.workerTicketsRuntime()!.listTicketEvents(ticketC.ticketId).some(e => e.kind === 'resumed')).toBe(true)

    const consoleView = await console2.rayWorkerTickets()
    expect(consoleView.active).toBe(true)
    expect(consoleView.tickets.find(t => t.ticketId === ticketC.ticketId)?.status).toBe('completed')

    // Unified work-items / goals linkage must reflect the ticket lifecycle
    const workDb = new DatabaseSync(workItemsDbPath, { readOnly: true })
    const goalsDb = new DatabaseSync(goalsDbPath, { readOnly: true })
    try {
      const workRows = workDb.prepare('SELECT * FROM work_item').all()
      const goalRows = goalsDb.prepare('SELECT * FROM goal_records').all()
      const unified =
        JSON.stringify(workRows).includes(ticketC.ticketId) ||
        JSON.stringify(workRows).includes('C重启恢复任务') ||
        JSON.stringify(goalRows).includes(ticketC.ticketId) ||
        JSON.stringify(goalRows).includes('C重启恢复任务')
      expect(unified).toBe(true)
    } finally {
      workDb.close()
      goalsDb.close()
    }
  })
})

// ============================================================================
// Feature 17: Compaction Suppression & Lossless Stream
// ============================================================================
describe('Tier 1 — F17: Compaction Suppression & Lossless Stream', () => {
  it('T1-F17-01: Suppresses @deepseek-ai/dsh-compaction-basic LLM summarization when RayEpisodicRuntime is active', async () => {
    const ws = await workspaceTracker.create('t1-f17-01-')
    let compactionLlmCalls = 0

    class CompactionWindowAdapter extends LlmAdapter {
      override providerInfo(provider: string): LlmProviderInfo {
        return { id: provider, name: 'Mock Window Provider' }
      }
      override async listModels(provider: string): Promise<readonly LlmModelInfo[]> {
        return [{ provider, id: 'ray-fast', name: 'ray-fast', inputModalities: ['text'] }]
      }
      override async resolveModel(provider: string, model: string): Promise<LlmResolvedModelInfo> {
        return {
          provider,
          id: model,
          name: model,
          inputModalities: ['text'],
          context: { contextWindow: 4096 },
          defaultMaxTokens: 256,
          reasoning: {
            efforts: [{ id: ReasoningEffortId('low'), name: 'Low' }],
            defaultEffort: ReasoningEffortId('low'),
          },
        }
      }
      override async * stream(options: GenerateOptions): AsyncIterable<StreamChunk> {
        if (options.purpose === 'compaction') {
          compactionLlmCalls += 1
        }
        const reply = 'A'.repeat(400)
        yield { type: 'block-start', index: 0, blockType: 'text' }
        yield { type: 'text-delta', index: 0, text: reply }
        yield { type: 'block-end', index: 0, block: { type: 'text', text: reply } }
        yield { type: 'usage', usage: { inputTokens: 120, outputTokens: 100, totalTokens: 220 } }
        yield { type: 'finish', reason: { kind: 'stop' } }
      }
    }

    const harness = await createRayCordisHarness({
      workspace: ws,
      policy: { rules: buildOwnerPolicyRules(ws.workspace) },
      personalMemory: {
        episodicMaxSurfaceNodes: 20,
        episodicRetainRecentNodes: 6,
      },
      async beforeAgentLoop(boot) {
        await boot.ctx.plugin(TokenMeter)
        await boot.ctx.plugin(ToolResultPruner, {
          thresholdChars: 8_192,
          headChars: 4_096,
          tailChars: 1_024,
        })
        await boot.ctx.plugin(BasicCompactionEngine, {
          thresholdRatio: 0.5,
          headroomTokens: 256,
          retainTokens: 0,
          maxTokens: 256,
          compactionRetries: 0,
          maxOverflowRetries: 1,
        })
      },
    })
    activeHarnesses.push(harness)

    // Register 4096-context-window adapter after AgentLoop
    harness.ctx.llm.registerAdapter(['comp-mock'], new CompactionWindowAdapter())

    const handle = await harness.ctx.agents.create({
      sessionId: SessionId('f17-suppress-1'),
      meta: { cwd: ws.workspace, agentPreset: 'standard' },
      agentOptions: { provider: 'comp-mock', model: 'ray-fast' },
    })

    try {
      // 10 turns * (~225 tokens each) => ~2250+ tokens (> 2048 threshold) with <= 20 nodes initially
      for (let i = 1; i <= 12; i += 1) {
        handle.agent.followup(
          createUserMessage({
            content: [{ type: 'text', text: `第${i}轮长输入_${'X'.repeat(500)}` }],
            source: { kind: 'user' },
          }),
        )
        await handle.agent.whenIdle()
      }

      const events = handle.agent.session.snapshotEvents()
      expect(compactionLlmCalls).toBe(0)
      expect(events.some(e => e.type === 'compaction/start')).toBe(false)
      expect(events.some(e => e.type === 'compaction/end')).toBe(false)
      expect(events.some(e => e.type === 'compaction/prune')).toBe(true)
      expect(flattenMessagesText(handle.agent.session.deriveMessages())).not.toContain('<compacted-summary>')
    } finally {
      await handle.dispose()
    }
  })

  it('T1-F17-02: 100% lossless verbatim persistence in turns.jsonl and episodes.sqlite after pruning', async () => {
    const ws = await workspaceTracker.create('t1-f17-02-')
    const harness = await createRayCordisHarness({
      workspace: ws,
      policy: { rules: buildOwnerPolicyRules(ws.workspace) },
      personalMemory: {
        episodicMaxSurfaceNodes: 20,
        episodicRetainRecentNodes: 6,
      },
    })
    activeHarnesses.push(harness)

    const handle = await harness.ctx.agents.create({
      sessionId: SessionId('f17-lossless-1'),
      meta: { cwd: ws.workspace, agentPreset: 'standard' },
      agentOptions: { provider: 'mock', model: 'ray-fast' },
    })
    try {
      for (let turn = 1; turn <= 32; turn += 1) {
        appendDirectTurn(
          handle.agent.session,
          turn,
          `USER_CANARY_${turn} 原话记录`,
          `ASSISTANT_CANARY_${turn} 应答记录`,
        )
      }
      const prune = harness.personalMemory!.pruneEpisodicSession(handle.agent.session, {
        retainRecentNodes: 6,
        minPruneNodes: 4,
      })
      expect(prune.pruned).toBe(true)

      const derivedText = flattenMessagesText(handle.agent.session.deriveMessages())
      expect(derivedText).not.toContain('USER_CANARY_2')
      expect(derivedText).not.toContain('ASSISTANT_CANARY_2')

      const turnsFile = join(ws.rayHome, 'life-stream', 'turns.jsonl')
      expect(existsSync(turnsFile)).toBe(true)
      const turnsLines = readFileSync(turnsFile, 'utf8').trim().split('\n').filter(Boolean)
      expect(turnsLines.length).toBeGreaterThanOrEqual(64)
      for (let turn = 1; turn <= 32; turn += 1) {
        expect(turnsLines.some(l => l.includes(`USER_CANARY_${turn}`))).toBe(true)
        expect(turnsLines.some(l => l.includes(`ASSISTANT_CANARY_${turn}`))).toBe(true)
      }

      const epDb = new DatabaseSync(join(ws.rayHome, 'episodes', 'episodes.sqlite'), { readOnly: true })
      try {
        const count = (
          epDb.prepare('SELECT COUNT(*) AS c FROM ray_episode_turns WHERE session_id = ?').get('f17-lossless-1') as { c: number }
        ).c
        expect(count).toBe(64)
      } finally {
        epDb.close()
      }
    } finally {
      await handle.dispose()
    }
  })

  it('T1-F17-03: Preserves tool-call / tool-result pairing and AgentLoopRequestAttestor.claim() after pruning', async () => {
    const ws = await workspaceTracker.create('t1-f17-03-')
    const dshTools = await loadDshTools<{ defineTool: (def: unknown) => unknown }>()
    let attestor!: ReturnType<typeof createAgentLoopRequestAttestor>
    let latestSession: Session | undefined
    const claimResults: boolean[] = []

    const harness = await createRayCordisHarness({
      workspace: ws,
      policy: { rules: buildOwnerPolicyRules(ws.workspace) },
      personalMemory: {
        episodicMaxSurfaceNodes: 16,
        episodicRetainRecentNodes: 6,
      },
      beforeAgentLoop(boot) {
        boot.ctx.tools.register(
          dshTools.defineTool({
            name: 'echo_tool',
            description: 'Echoes input.',
            parameters: { msg: { type: 'string', required: true } },
            output: {
              schema: { type: 'object', additionalProperties: false, properties: { echoed: { type: 'string', required: true } } },
              render: (_a: unknown, v: unknown) => [{ type: 'text', text: JSON.stringify(v) }],
            },
            async execute(args: { msg: string }) {
              return { echoed: args.msg }
            },
          }) as never,
        )
      },
      llmStream: async function* (options, ctxInfo) {
        if (latestSession !== undefined) {
          claimResults.push(attestor.claim(options, latestSession))
        }
        const last = options.messages.at(-1)
        const lastText = last ? flattenMessagesText([last]) : ''
        if (lastText.includes('调用echo') && last?.role === 'user') {
          const cid = ToolCallId(`echo-${ctxInfo.callIndex}`)
          const args = JSON.stringify({ msg: `turn-${ctxInfo.callIndex}` })
          yield { type: 'block-start', index: 0, blockType: 'tool-call' }
          yield { type: 'tool-call-delta', index: 0, id: cid, name: 'echo_tool', argumentsDelta: args }
          yield { type: 'block-end', index: 0, block: { type: 'tool-call', id: cid, name: 'echo_tool', arguments: args } }
          yield { type: 'finish', reason: { kind: 'tool-calls' } }
          return
        }
        const reply = `echo回复_${ctxInfo.callIndex}`
        yield { type: 'block-start', index: 0, blockType: 'text' }
        yield { type: 'text-delta', index: 0, text: reply }
        yield { type: 'block-end', index: 0, block: { type: 'text', text: reply } }
        yield { type: 'finish', reason: { kind: 'stop' } }
      },
    })
    activeHarnesses.push(harness)
    attestor = createAgentLoopRequestAttestor(harness.ctx.agents, ['mock'])

    const handle = await harness.ctx.agents.create({
      sessionId: SessionId('f17-attest-1'),
      meta: { cwd: ws.workspace, agentPreset: 'standard' },
      agentOptions: { provider: 'mock', model: 'ray-fast' },
    })
    latestSession = handle.agent.session

    try {
      for (let i = 1; i <= 7; i += 1) {
        handle.agent.followup(
          createUserMessage({
            content: [{ type: 'text', text: `第${i}轮 调用echo` }],
            source: { kind: 'user' },
          }),
        )
        await handle.agent.whenIdle()
      }

      // Trigger post-prune live turn
      handle.agent.followup(
        createUserMessage({
          content: [{ type: 'text', text: '裁剪后最终确认回合' }],
          source: { kind: 'user' },
        }),
      )
      await handle.agent.whenIdle()

      expect(claimResults.length).toBeGreaterThan(0)
      expect(claimResults.every(Boolean)).toBe(true)
      const events = handle.agent.session.snapshotEvents()
      expect(events.some(e => e.type === 'compaction/prune')).toBe(true)

      // Check tool-call/tool-result pairing invariant on derived messages
      const derived = handle.agent.session.deriveMessages()
      const callIds = new Set<string>()
      for (const msg of derived) {
        if (msg.role === 'assistant') {
          for (const block of msg.content) {
            if (block.type === 'tool-call') callIds.add(String(block.id))
          }
        }
      }
      for (const msg of derived) {
        if (msg.role === 'tool') {
          expect(callIds.has(String(msg.toolCallId))).toBe(true)
        }
      }
    } finally {
      await handle.dispose()
    }
  })

  it('T1-F17-04: Automatic episode segmentation across topic shifts and idle gaps', async () => {
    const ws = await workspaceTracker.create('t1-f17-04-')
    const harness = await createRayCordisHarness({
      workspace: ws,
      policy: { rules: buildOwnerPolicyRules(ws.workspace) },
      personalMemory: true,
    })
    activeHarnesses.push(harness)

    const handle = await harness.ctx.agents.create({
      sessionId: SessionId('f17-seg-1'),
      meta: { cwd: ws.workspace, agentPreset: 'standard' },
      agentOptions: { provider: 'mock', model: 'ray-fast' },
    })
    try {
      for (let i = 1; i <= 12; i += 1) {
        appendDirectTurn(
          handle.agent.session,
          i,
          `Kubernetes Pod scheduling affinity topology ${i}`,
          `Kubernetes StatefulSet readiness probe config ${i}`,
        )
      }
      for (let i = 13; i <= 24; i += 1) {
        appendDirectTurn(
          handle.agent.session,
          i,
          `SQLite WAL checkpoint vacuum pragma journal ${i}`,
          `SQLite FTS5 tokenizer indexing performance ${i}`,
        )
      }

      const epDb = new DatabaseSync(join(ws.rayHome, 'episodes', 'episodes.sqlite'), { readOnly: true })
      try {
        const episodes = epDb
          .prepare('SELECT episode_id, turn_count, topic_keywords, closed_at FROM ray_episodes ORDER BY started_at ASC')
          .all() as { episode_id: string; turn_count: number; topic_keywords: string; closed_at: number | null }[]
        expect(episodes.length).toBeGreaterThanOrEqual(2)
        expect(episodes[0]?.closed_at).not.toBeNull()
        expect(episodes.every(ep => ep.turn_count > 0)).toBe(true)
      } finally {
        epDb.close()
      }
    } finally {
      await handle.dispose()
    }
  })

  it('T1-F17-05: Non-Ray sessions (origin: subagent) are NOT suppressed and keep claimCompaction intact', async () => {
    const ws = await workspaceTracker.create('t1-f17-05-')
    let subagentCompactionCalls = 0
    let subagentClaimCompactionResult = false
    let attestor!: ReturnType<typeof createAgentLoopRequestAttestor>
    let subSession: Session | undefined

    class SubagentWindowAdapter extends LlmAdapter {
      override providerInfo(provider: string): LlmProviderInfo {
        return { id: provider, name: 'Mock Subagent Window Provider' }
      }
      override async listModels(provider: string): Promise<readonly LlmModelInfo[]> {
        return [{ provider, id: 'ray-fast', name: 'ray-fast', inputModalities: ['text'] }]
      }
      override async resolveModel(provider: string, model: string): Promise<LlmResolvedModelInfo> {
        return {
          provider,
          id: model,
          name: model,
          inputModalities: ['text'],
          context: { contextWindow: 4096 },
          defaultMaxTokens: 256,
          reasoning: {
            efforts: [{ id: ReasoningEffortId('low'), name: 'Low' }],
            defaultEffort: ReasoningEffortId('low'),
          },
        }
      }
      override async * stream(options: GenerateOptions): AsyncIterable<StreamChunk> {
        if (options.purpose === 'compaction') {
          subagentCompactionCalls += 1
          if (subSession !== undefined) {
            subagentClaimCompactionResult = attestor.claimCompaction?.(options, subSession) ?? false
          }
          const summary = '子代理对话已压缩摘要'
          yield { type: 'block-start', index: 0, blockType: 'text' }
          yield { type: 'text-delta', index: 0, text: summary }
          yield { type: 'block-end', index: 0, block: { type: 'text', text: summary } }
          yield { type: 'usage', usage: { inputTokens: 60, outputTokens: 20, totalTokens: 80 } }
          yield { type: 'finish', reason: { kind: 'stop' } }
          return
        }
        const reply = 'B'.repeat(450)
        yield { type: 'block-start', index: 0, blockType: 'text' }
        yield { type: 'text-delta', index: 0, text: reply }
        yield { type: 'block-end', index: 0, block: { type: 'text', text: reply } }
        yield { type: 'usage', usage: { inputTokens: 120, outputTokens: 110, totalTokens: 230 } }
        yield { type: 'finish', reason: { kind: 'stop' } }
      }
    }

    const harness = await createRayCordisHarness({
      workspace: ws,
      policy: { rules: buildOwnerPolicyRules(ws.workspace) },
      personalMemory: true,
      async beforeAgentLoop(boot) {
        await boot.ctx.plugin(TokenMeter)
        await boot.ctx.plugin(ToolResultPruner, {
          thresholdChars: 8_192,
          headChars: 4_096,
          tailChars: 1_024,
        })
        await boot.ctx.plugin(BasicCompactionEngine, {
          thresholdRatio: 0.5,
          headroomTokens: 256,
          retainTokens: 0,
          maxTokens: 256,
          compactionRetries: 0,
          maxOverflowRetries: 1,
        })
      },
    })
    activeHarnesses.push(harness)
    harness.ctx.llm.registerAdapter(['sub-comp-mock'], new SubagentWindowAdapter())
    attestor = createAgentLoopRequestAttestor(harness.ctx.agents, ['sub-comp-mock'])

    const subHandle = await harness.ctx.agents.create({
      sessionId: SessionId('subagent-compact-allowed'),
      meta: { cwd: ws.workspace, agentPreset: 'standard', origin: 'subagent' },
      agentOptions: { provider: 'sub-comp-mock', model: 'ray-fast' },
    })
    subSession = subHandle.agent.session

    try {
      for (let i = 1; i <= 10; i += 1) {
        subHandle.agent.followup(
          createUserMessage({
            content: [{ type: 'text', text: `Subagent turn ${i} ${'Y'.repeat(550)}` }],
            source: { kind: 'user' },
          }),
        )
        await subHandle.agent.whenIdle()
      }

      const events = subHandle.agent.session.snapshotEvents()
      expect(subagentCompactionCalls).toBeGreaterThanOrEqual(1)
      expect(events.some(e => e.type === 'compaction/start')).toBe(true)
      expect(events.some(e => e.type === 'compaction/end')).toBe(true)
      expect(subagentClaimCompactionResult).toBe(true)
    } finally {
      await subHandle.dispose()
    }
  })
})

// ============================================================================
// Feature 18: Semantic Auto-Recall & Taught Consumption
// ============================================================================
describe('Tier 1 — F18: Semantic Auto-Recall & Taught Consumption', () => {
  it('T1-F18-01: ray:episodic-recall (order 238) auto-retrieves relevant verbatim snippets for current turn', async () => {
    const ws = await workspaceTracker.create('t1-f18-01-')
    const systemPromptPkg = await loadDshSystemPrompt<{
      renderContextSections: (assembled: unknown) => { name?: string; text: string }[]
    }>()
    const capturedRequests: GenerateOptions[] = []

    const harness = await createRayCordisHarness({
      workspace: ws,
      policy: { rules: buildOwnerPolicyRules(ws.workspace) },
      personalMemory: true,
      llmStream: async function* (options) {
        capturedRequests.push(options)
        yield { type: 'block-start', index: 0, blockType: 'text' }
        yield { type: 'text-delta', index: 0, text: '收到' }
        yield { type: 'block-end', index: 0, block: { type: 'text', text: '收到' } }
        yield { type: 'finish', reason: { kind: 'stop' } }
      },
    })
    activeHarnesses.push(harness)

    // Seed 12+ distinct episodes in earlier session; Episode 1 turn 2 contains AZURE_KEY_741 -> vault-west-09
    // (NOT in Episode 1 title), and episodes 2..12 push Episode 1 outside the 8 most recent episodes.
    const oldHandle = await harness.ctx.agents.create({
      sessionId: SessionId('f18-seed-old'),
      meta: { cwd: ws.workspace, agentPreset: 'standard' },
      agentOptions: { provider: 'mock', model: 'ray-fast' },
    })
    try {
      const topicPools = [
        ['安全归档配置登记第一部分', '初始安全配置清单与基线参数校验'],
        ['Kubernetes Pod affinity topology', 'Kubernetes StatefulSet readiness probe'],
        ['Postgres vacuum autovacuum wal', 'Postgres btree index bloat stats'],
        ['Redis cluster slot migration', 'Redis sentinel failover quorum'],
        ['Kafka partition consumer lag', 'Kafka broker retention segment'],
        ['Nginx upstream keepalive tls', 'Nginx proxy buffer timeout'],
        ['Docker buildkit multiarch cache', 'Docker overlay2 storage driver'],
        ['Terraform state lock backend', 'Terraform module provider alias'],
        ['Prometheus scrape relabel rule', 'Prometheus alertmanager silence'],
        ['Grafana dashboard variable query', 'Grafana loki logql pipeline'],
        ['ClickHouse merge tree partition', 'ClickHouse materialized view engine'],
        ['Rust tokio async mutex deadlock', 'Rust miri stacked borrows ub'],
      ]
      let turnIdx = 1
      for (let ep = 0; ep < topicPools.length; ep += 1) {
        const pair = topicPools[ep]!
        for (let sub = 1; sub <= 7; sub += 1) {
          const uText =
            ep === 0 && sub === 2
              ? '关键密钥记录：AZURE_KEY_741 对应生产订阅 vault-west-09，请务必原话保存'
              : `${pair[0]} item${ep}_${sub}`
          const aText =
            ep === 0 && sub === 2
              ? '已原话归档：AZURE_KEY_741 -> vault-west-09'
              : `${pair[1]} done${ep}_${sub}`
          appendDirectTurn(oldHandle.agent.session, turnIdx++, uText, aText)
        }
      }
    } finally {
      await oldHandle.dispose()
    }

    const epDb = new DatabaseSync(join(ws.rayHome, 'episodes', 'episodes.sqlite'), { readOnly: true })
    try {
      const epCount = (epDb.prepare('SELECT COUNT(*) AS c FROM ray_episodes').get() as { c: number }).c
      expect(epCount).toBeGreaterThanOrEqual(10)
    } finally {
      epDb.close()
    }

    // New turn asking about AZURE_KEY_741
    const activeHandle = await harness.ctx.agents.create({
      sessionId: SessionId('f18-active-query'),
      meta: { cwd: ws.workspace, agentPreset: 'standard' },
      agentOptions: { provider: 'mock', model: 'ray-fast' },
    })
    try {
      activeHandle.agent.followup(
        createUserMessage({
          content: [{ type: 'text', text: '帮我确认一下之前的 AZURE_KEY_741 对应哪个订阅？' }],
          source: { kind: 'user' },
        }),
      )
      await activeHandle.agent.whenIdle()

      const assembled = await harness.ctx.systemPrompt.assemble({
        scope: activeHandle.agent as never,
        agent: activeHandle.agent,
      } as never)
      const sections = systemPromptPkg.renderContextSections(assembled)
      const renderedText = sections.map(s => s.text).join('\n')
      expect(renderedText).not.toContain('vault-west-09')

      const lastReq = capturedRequests.at(-1)
      expect(lastReq).toBeDefined()
      const recallMsgs = lastReq!.messages.filter(m => m.source?.kind === 'ray-episodic')
      expect(recallMsgs.length).toBeGreaterThanOrEqual(1)
      expect(flattenMessagesText(recallMsgs)).toContain('AZURE_KEY_741')
      expect(flattenMessagesText(recallMsgs)).toContain('vault-west-09')
      expect(flattenMessagesText(lastReq!.messages)).toContain('vault-west-09')
    } finally {
      await activeHandle.dispose()
    }
  })

  it('T1-F18-02: episode_recall tool & personalMemory.episodicRecall() support English + CJK, episode_id, and channel filters', async () => {
    const ws = await workspaceTracker.create('t1-f18-02-')
    const harness = await createRayCordisHarness({
      workspace: ws,
      policy: { rules: buildOwnerPolicyRules(ws.workspace) },
      delivery: true,
      personalMemory: true,
      llmStream: async function* (options, ctxInfo) {
        const text = flattenMessagesText(options.messages)
        if (text.includes('检索暗语') && !hasToolResult(options.messages, 'episode_recall')) {
          const cid = ToolCallId(`rec-cjk-${ctxInfo.callIndex}`)
          const args = JSON.stringify({ query: '青鸟七号密钥' })
          yield { type: 'block-start', index: 0, blockType: 'tool-call' }
          yield { type: 'tool-call-delta', index: 0, id: cid, name: 'episode_recall', argumentsDelta: args }
          yield { type: 'block-end', index: 0, block: { type: 'tool-call', id: cid, name: 'episode_recall', arguments: args } }
          yield { type: 'finish', reason: { kind: 'tool-calls' } }
          return
        }
        const reply = hasToolResult(options.messages, 'episode_recall') ? '已通过工具召回青鸟七号密钥' : '收到'
        yield { type: 'block-start', index: 0, blockType: 'text' }
        yield { type: 'text-delta', index: 0, text: reply }
        yield { type: 'block-end', index: 0, block: { type: 'text', text: reply } }
        yield { type: 'finish', reason: { kind: 'stop' } }
      },
    })
    activeHarnesses.push(harness)

    const delivery = harness.delivery!
    pairPrincipal(delivery, OWNER_LARK_PRINCIPAL)
    await delivery.acceptInbound(larkInbound('ev-f18-02-seed', '请记住飞书原话：青鸟七号密钥 与 K8S_CLUSTER_99'))
    await driveDelivery(delivery)

    // CJK recall via live AgentLoop episode_recall tool call through Delivery
    await delivery.acceptInbound(larkInbound('ev-f18-02-recall', '检索暗语 青鸟七号密钥'))
    await driveDelivery(delivery)

    const canonicalSid = getBindingSessionId(ws)
    const frontHandle = await harness.ctx.agents.resume({
      resumeSessionId: SessionId(canonicalSid),
      agentOptions: { provider: 'mock', model: 'ray-fast' },
      setup: async (agentCtx, prepared) => {
        if (prepared !== undefined) {
          const unbind = harness.policy!.bindInitiator(prepared, 'external', 'lark/bot-1/tenant-a/ou_owner')
          agentCtx.effect(() => unbind)
        }
      },
    })
    try {
      expect(hasToolResult(frontHandle.agent.session.deriveMessages(), 'episode_recall')).toBe(true)

      const pm = harness.personalMemory!
      const cjkRes = pm.episodicRecall(frontHandle.agent, { query: '青鸟七号密钥' })
      expect(cjkRes.turns.some(t => t.text.includes('青鸟七号密钥'))).toBe(true)

      const engRes = pm.episodicRecall(frontHandle.agent, { query: 'K8S_CLUSTER_99' })
      expect(engRes.turns.some(t => t.text.includes('K8S_CLUSTER_99'))).toBe(true)

      const epId = engRes.episodes[0]!.episodeId
      const byEp = pm.episodicRecall(frontHandle.agent, { episodeId: epId })
      expect(byEp.episodes[0]?.episodeId).toBe(epId)
      expect(byEp.turns.length).toBeGreaterThanOrEqual(1)

      const byChan = pm.episodicRecall(frontHandle.agent, { query: 'K8S_CLUSTER_99', channel: 'lark' })
      expect(byChan.turns.some(t => t.channel === 'lark')).toBe(true)
    } finally {
      await frontHandle.dispose()
    }
  })

  it('T1-F18-03: importTeachingPack populates taught-memories.jsonl and reflections/taught.jsonl with teacher provenance', async () => {
    const wsTeacher = await workspaceTracker.create('t1-f18-03-teacher-')
    const wsRecipient = await workspaceTracker.create('t1-f18-03-recipient-')
    const packDir = join(wsTeacher.artifactsDir, 'teach-pack-03')

    const teacherHarness = await createRayCordisHarness({
      workspace: wsTeacher,
      policy: { rules: buildOwnerPolicyRules(wsTeacher.workspace) },
      personalMemory: true,
    })
    activeHarnesses.push(teacherHarness)

    teacherHarness.policy!.raySelf!.evolveSelfModel({
      name: '苍溟老师',
      selfSummary: 'Teacher Ray instance',
      reason: '初始化老师身份',
    })
    const teacherRayId = teacherHarness.policy!.raySelf!.snapshot().selfModel.rayId

    mkdirSync(join(wsTeacher.rayHome, 'state', 'personal-memory'), { recursive: true })
    const pmDb = new DatabaseSync(join(wsTeacher.rayHome, 'state', 'personal-memory', 'owner.sqlite'))
    try {
      pmDb.exec('CREATE TABLE IF NOT EXISTS memories (id TEXT PRIMARY KEY, content TEXT NOT NULL);')
      pmDb.prepare('INSERT INTO memories (id, content) VALUES (?, ?)').run('mem-t1', 'TEACHER_PROV_MEM_03 实战记忆')
    } finally {
      pmDb.close()
    }

    mkdirSync(join(wsTeacher.rayHome, 'reflections'), { recursive: true })
    writeFileSync(
      join(wsTeacher.rayHome, 'reflections', 'weekly-review.jsonl'),
      `${JSON.stringify({
        reflectionId: 'refl-t1',
        cadence: 'weekly-review',
        summary: 'TEACHER_PROV_REFL_03 每周反思经验',
      })}\n`,
      'utf8',
    )

    const exp = teacherHarness.policy!.raySelf!.exportTeachingPack(packDir)
    expect(exp.ok).toBe(true)

    const recipientHarness = await createRayCordisHarness({
      workspace: wsRecipient,
      policy: { rules: buildOwnerPolicyRules(wsRecipient.workspace) },
      personalMemory: true,
    })
    activeHarnesses.push(recipientHarness)

    recipientHarness.policy!.raySelf!.evolveSelfModel({
      name: '青鸾学生',
      selfSummary: 'Recipient Ray instance',
      reason: '初始化接收方身份',
    })
    const recipientRayId = recipientHarness.policy!.raySelf!.snapshot().selfModel.rayId

    const imp = await recipientHarness.policy!.raySelf!.importTeachingPack(packDir)
    expect(imp.ok).toBe(true)
    expect(imp.identityPreserved).toBe(true)
    expect(imp.importedMemories).toBeGreaterThanOrEqual(1)
    expect(imp.importedReflections).toBeGreaterThanOrEqual(1)

    const taughtMemFile = join(wsRecipient.rayHome, 'state', 'taught-memories.jsonl')
    const taughtReflFile = join(wsRecipient.rayHome, 'reflections', 'taught.jsonl')
    expect(existsSync(taughtMemFile)).toBe(true)
    expect(existsSync(taughtReflFile)).toBe(true)

    const memLines = readFileSync(taughtMemFile, 'utf8').trim().split('\n').filter(Boolean)
    const reflLines = readFileSync(taughtReflFile, 'utf8').trim().split('\n').filter(Boolean)
    expect(memLines.some(l => l.includes('TEACHER_PROV_MEM_03') && l.includes(teacherRayId))).toBe(true)
    expect(reflLines.some(l => l.includes('TEACHER_PROV_REFL_03'))).toBe(true)

    const snap = recipientHarness.policy!.raySelf!.snapshot()
    expect(snap.selfModel.rayId).toBe(recipientRayId)
    expect(snap.selfModel.name).toBe('青鸾学生')
  })

  it('T1-F18-04: Imported taught-memories.jsonl AND reflections/taught.jsonl are both indexed and retrieved by episode_recall and ray:episodic-recall', async () => {
    const wsTeacher = await workspaceTracker.create('t1-f18-04-teacher-')
    const wsRecipient = await workspaceTracker.create('t1-f18-04-recipient-')
    const packDir = join(wsTeacher.artifactsDir, 'teach-pack-04')
    const systemPromptPkg = await loadDshSystemPrompt<{
      renderContextSections: (assembled: unknown) => { name?: string; text: string }[]
    }>()

    const teacherHarness = await createRayCordisHarness({
      workspace: wsTeacher,
      policy: { rules: buildOwnerPolicyRules(wsTeacher.workspace) },
      personalMemory: true,
    })
    activeHarnesses.push(teacherHarness)

    mkdirSync(join(wsTeacher.rayHome, 'state', 'personal-memory'), { recursive: true })
    const pmDb = new DatabaseSync(join(wsTeacher.rayHome, 'state', 'personal-memory', 'owner.sqlite'))
    try {
      pmDb.exec('CREATE TABLE IF NOT EXISTS memories (id TEXT PRIMARY KEY, content TEXT NOT NULL);')
      pmDb.prepare('INSERT INTO memories (id, content) VALUES (?, ?)').run('mem-t4', 'TEACHER_MEM_CANARY 传授记忆内容')
    } finally {
      pmDb.close()
    }

    mkdirSync(join(wsTeacher.rayHome, 'reflections'), { recursive: true })
    writeFileSync(
      join(wsTeacher.rayHome, 'reflections', 'stage-review.jsonl'),
      `${JSON.stringify({
        reflectionId: 'refl-t4',
        cadence: 'stage-review',
        summary: 'TEACHER_REFL_CANARY 传授阶段反思内容',
      })}\n`,
      'utf8',
    )

    teacherHarness.policy!.raySelf!.exportTeachingPack(packDir)

    const recipientHarness = await createRayCordisHarness({
      workspace: wsRecipient,
      policy: { rules: buildOwnerPolicyRules(wsRecipient.workspace) },
      personalMemory: true,
    })
    activeHarnesses.push(recipientHarness)

    await recipientHarness.policy!.raySelf!.importTeachingPack(packDir)

    const handle = await recipientHarness.ctx.agents.create({
      sessionId: SessionId('f18-taught-recall'),
      meta: { cwd: wsRecipient.workspace, agentPreset: 'standard' },
      agentOptions: { provider: 'mock', model: 'ray-fast' },
    })
    try {
      const memRecall = recipientHarness.personalMemory!.episodicRecall(handle.agent, { query: 'TEACHER_MEM_CANARY' })
      expect(memRecall.turns.some(t => t.text.includes('TEACHER_MEM_CANARY'))).toBe(true)

      const reflRecall = recipientHarness.personalMemory!.episodicRecall(handle.agent, { query: 'TEACHER_REFL_CANARY' })
      expect(reflRecall.turns.some(t => t.text.includes('TEACHER_REFL_CANARY'))).toBe(true)

      // Also verify ray:episodic-recall surfaces taught reflection when turn queries TEACHER_REFL_CANARY
      handle.agent.followup(
        createUserMessage({
          content: [{ type: 'text', text: '请参考 TEACHER_REFL_CANARY 的经验来规划' }],
          source: { kind: 'user' },
        }),
      )
      await handle.agent.whenIdle()

      const assembled = await recipientHarness.ctx.systemPrompt.assemble({
        scope: handle.agent as never,
        agent: handle.agent,
      } as never)
      const promptText = systemPromptPkg.renderContextSections(assembled).map(s => s.text).join('\n')
      expect(promptText).not.toContain('TEACHER_REFL_CANARY')

      const recalledSurfaceMsgs = handle.agent.session.deriveMessages().filter(m => m.source?.kind === 'ray-episodic')
      expect(recalledSurfaceMsgs.length).toBeGreaterThanOrEqual(1)
      expect(flattenMessagesText(recalledSurfaceMsgs)).toContain('TEACHER_REFL_CANARY')
    } finally {
      await handle.dispose()
    }
  })

  it('T1-F18-05: episodicRecall limit honoring and empty-match graceful response', async () => {
    const ws = await workspaceTracker.create('t1-f18-05-')
    const harness = await createRayCordisHarness({
      workspace: ws,
      policy: { rules: buildOwnerPolicyRules(ws.workspace) },
      personalMemory: true,
    })
    activeHarnesses.push(harness)

    const handle = await harness.ctx.agents.create({
      sessionId: SessionId('f18-limit-1'),
      meta: { cwd: ws.workspace, agentPreset: 'standard' },
      agentOptions: { provider: 'mock', model: 'ray-fast' },
    })
    try {
      for (let i = 1; i <= 10; i += 1) {
        appendDirectTurn(
          handle.agent.session,
          i,
          `LIMIT_SHARED_TOKEN question ${i}`,
          `LIMIT_SHARED_TOKEN answer ${i}`,
        )
      }

      const capped = harness.personalMemory!.episodicRecall(handle.agent, {
        query: 'LIMIT_SHARED_TOKEN',
        limit: 2,
      })
      expect(capped.turns.length).toBeLessThanOrEqual(2)
      expect(capped.turns.length).toBeGreaterThan(0)

      const empty = harness.personalMemory!.episodicRecall(handle.agent, {
        query: 'NONEXISTENT_XYZ_999',
      })
      expect(empty.episodes).toEqual([])
      expect(empty.turns).toEqual([])
    } finally {
      await handle.dispose()
    }
  })
})
