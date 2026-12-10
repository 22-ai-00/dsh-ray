import { createHash } from 'node:crypto'
import { existsSync, mkdirSync, readFileSync, symlinkSync, writeFileSync } from 'node:fs'
import { join } from 'node:path'
import { DatabaseSync } from 'node:sqlite'
import BasicCompactionEngine from '@deepseek-ai/dsh-compaction-basic'
import ToolResultPruner from '@deepseek-ai/dsh-compaction-tool-result-pruner'
import {
  CONTEXT_WINDOW_EXCEEDED_CODE,
  LlmAdapter,
  LlmError,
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
import { SessionId, type Session } from '@deepseek-ai/dsh-session'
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
  createRayCordisHarness,
  deferred,
  flattenMessagesText,
  hasToolResult,
  raceAbort,
  waitUntil,
  withDeadline,
  type RayCordisHarness,
} from './helpers/cordis-ray-harness.ts'
import { loadDshSystemPrompt, loadDshTools } from './helpers/packages.ts'
import { createRayWorkspaceTracker, sha256File, type RayTempWorkspace } from './helpers/workspace.ts'

interface OwnerConsoleServiceLike {
  assistantChatContext(): Promise<{
    protocol: string
    workspace: string
    activeSessionId: string | null
    knownSessionIds: readonly string[]
  }>
  registerAssistantSession(sessionId: string, makeActive: boolean): Promise<{ applied: boolean }>
  ownsAssistantSession(sessionId: string): boolean
}

const OWNER_LARK_PRINCIPAL: ExternalPrincipalKey = {
  channel: 'lark',
  account: 'bot-1',
  tenant: 'tenant-a',
  user: 'ou_owner',
}

const LINKED_LARK_PRINCIPAL: ExternalPrincipalKey = {
  channel: 'lark',
  account: 'bot-1',
  tenant: 'tenant-a',
  user: 'ou_linked_peer',
}

const OWNER_LARK_CONVERSATION = {
  channel: 'lark',
  account: 'bot-1',
  tenant: 'tenant-a',
  kind: 'dm' as const,
  chat: 'oc_owner',
}

const LINKED_LARK_CONVERSATION = {
  channel: 'lark',
  account: 'bot-1',
  tenant: 'tenant-a',
  kind: 'dm' as const,
  chat: 'oc_linked',
}

const OWNER_WEB_PRINCIPAL: ExternalPrincipalKey = {
  channel: 'web',
  account: 'web-1',
  tenant: 'local',
  user: 'web_owner',
}

function buildPolicyRules(workspace: string): PolicyRule[] {
  const toolNames = [
    'ticket_dispatch',
    'ticket_list',
    'ticket_followup',
    'ticket_handback',
    'ray_owner_veto',
    'episode_recall',
    'worker_step',
  ]
  const principals = [
    'lark/bot-1/tenant-a/ou_owner',
    'lark/bot-1/tenant-a/ou_linked_peer',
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

function larkInbound(
  eventId: string,
  text: string,
  kind: 'text' | 'command' = 'text',
  principal: ExternalPrincipalKey = OWNER_LARK_PRINCIPAL,
  conversation = OWNER_LARK_CONVERSATION,
  occurredAt = Date.now(),
): InboundEnvelope {
  return {
    channel: 'lark',
    account: 'bot-1',
    eventId,
    occurredAt,
    principal,
    conversation,
    kind,
    text,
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

function findActiveSessionByConversationMatch(workspace: RayTempWorkspace, needle: string): string {
  const db = new DatabaseSync(join(workspace.stateDir, 'delivery.sqlite'), { readOnly: true })
  try {
    const rows = db
      .prepare("SELECT session_id, conversation_json FROM conversation_bindings WHERE status = 'active'")
      .all() as { session_id: string; conversation_json: string }[]
    return rows.find(r => r.conversation_json.includes(needle))?.session_id ?? ''
  } finally {
    db.close()
  }
}

function getInboxRow(
  workspace: RayTempWorkspace,
  eventId: string,
): { status: string; failureCode: string | null } | undefined {
  const db = new DatabaseSync(join(workspace.stateDir, 'delivery.sqlite'), { readOnly: true })
  try {
    return db
      .prepare('SELECT status, failure_code AS failureCode FROM inbox_messages WHERE event_id = ?')
      .get(eventId) as { status: string; failureCode: string | null } | undefined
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
      attemptId: `att_t2_${turnNumber}_${Date.now()}`,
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
      'tier2-r4-r5-stream-memory: harness cleanup failed',
    )
  }
})

// ============================================================================
// Feature 15 Boundary / Negative / Integration Tests
// ============================================================================
describe('Tier 2 — F15: Unified Single-Live Session Boundaries & Negative Cases', () => {
  it('T2-F15-01: Non-owner (linked / peer) principal is strictly isolated from owner single-live session', async () => {
    const ws = await workspaceTracker.create('t2-f15-01-')
    const harness = await createRayCordisHarness({
      workspace: ws,
      policy: { rules: buildPolicyRules(ws.workspace) },
      delivery: true,
      personalMemory: true,
    })
    activeHarnesses.push(harness)

    const delivery = harness.delivery!
    const ownerPrincipalRow = pairPrincipal(delivery, OWNER_LARK_PRINCIPAL)
    const linkedPrincipalRow = pairPrincipal(delivery, LINKED_LARK_PRINCIPAL)
    expect(ownerPrincipalRow.role).toBe('owner')
    expect(linkedPrincipalRow.role).toBe('linked')

    delivery.linkPrincipal({
      operatorId: 'cli',
      owner: OWNER_LARK_PRINCIPAL,
      linked: LINKED_LARK_PRINCIPAL,
      expectedLinkedVersion: linkedPrincipalRow.version,
    })

    await delivery.acceptInbound(
      larkInbound('ev-t2-owner-1', 'OWNER_ONLY_SECRET_777', 'text', OWNER_LARK_PRINCIPAL, OWNER_LARK_CONVERSATION),
    )
    await driveDelivery(delivery)

    await delivery.acceptInbound(
      larkInbound('ev-t2-linked-1', 'linked hello', 'text', LINKED_LARK_PRINCIPAL, LINKED_LARK_CONVERSATION),
    )
    await driveDelivery(delivery)

    const ownerSid = findActiveSessionByConversationMatch(ws, 'oc_owner')
    const linkedSid = findActiveSessionByConversationMatch(ws, 'oc_linked')
    expect(ownerSid).not.toBe('')
    expect(linkedSid).not.toBe('')
    expect(linkedSid).not.toBe(ownerSid)

    const linkedHandle = await harness.ctx.agents.resume({ resumeSessionId: SessionId(linkedSid) })
    try {
      expect(delivery.isOwnerSessionAgent(linkedHandle.agent)).toBe(false)
      const linkedTranscript = flattenMessagesText(linkedHandle.agent.session.deriveMessages())
      expect(linkedTranscript).not.toContain('OWNER_ONLY_SECRET_777')
    } finally {
      await linkedHandle.dispose()
    }
  })

  it('T2-F15-02: NativeWebOwner rejects wrong workspace, wrong preset, and un-owned sessionId even in unified mode', async () => {
    const ws = await workspaceTracker.create('t2-f15-02-')
    const harness = await createRayCordisHarness({
      workspace: ws,
      policy: { rules: buildPolicyRules(ws.workspace) },
      delivery: true,
    })
    activeHarnesses.push(harness)

    const delivery = harness.delivery!
    pairPrincipal(delivery, OWNER_WEB_PRINCIPAL)

    const nativeWeb = delivery.bindNativeWebOwner(harness.ctx, {
      principal: OWNER_WEB_PRINCIPAL,
      workspace: ws.workspace,
      preset: 'standard',
    })
    try {
      const webHandle = await nativeWeb.create({
        sessionId: SessionId('web-owner-main'),
        meta: { cwd: ws.workspace, agentPreset: 'standard' },
        agentOptions: { provider: 'mock', model: 'ray-fast' },
      })
      const ticket = await delivery.workerTicketsRuntime()!.dispatchTicket(webHandle.agent, {
        title: 'Web边界工单',
        objective: '验证Web无法接管worker会话',
      })
      await webHandle.dispose()

      await expect(
        nativeWeb.create({
          sessionId: SessionId('web-wrong-ws'),
          meta: { cwd: join(ws.root, 'wrong-workspace'), agentPreset: 'standard' },
          agentOptions: { provider: 'mock', model: 'ray-fast' },
        }),
      ).rejects.toThrow()

      await expect(
        nativeWeb.create({
          sessionId: SessionId('web-wrong-preset'),
          meta: { cwd: ws.workspace, agentPreset: 'wrong-preset' },
          agentOptions: { provider: 'mock', model: 'ray-fast' },
        }),
      ).rejects.toThrow()

      await expect(
        nativeWeb.resume({ resumeSessionId: SessionId('unowned-session-id-999') }),
      ).rejects.toThrow()

      expect(nativeWeb.ownsSession(ticket.sessionId)).toBe(false)
      expect(() => nativeWeb.assertSession(ticket.sessionId)).toThrow()
    } finally {
      await nativeWeb.dispose()
    }
  })

  it('T2-F15-03: AssistantChatRegistry rejects invalid/control-char/oversized IDs and ignores symlinked JSON', async () => {
    const ws = await workspaceTracker.create('t2-f15-03-')
    const harness1 = await createRayCordisHarness({
      workspace: ws,
      policy: { rules: buildPolicyRules(ws.workspace) },
      ownerConsole: true,
    })
    activeHarnesses.push(harness1)

    const console1 = harness1.ownerConsole as unknown as OwnerConsoleServiceLike
    expect((await console1.registerAssistantSession('', true)).applied).toBe(false)
    expect((await console1.registerAssistantSession('   ', true)).applied).toBe(false)
    expect((await console1.registerAssistantSession('bad\nsession', true)).applied).toBe(false)
    expect((await console1.registerAssistantSession('x'.repeat(201), true)).applied).toBe(false)

    const ocDir = join(ws.dshHome, 'owner-console')
    mkdirSync(ocDir, { recursive: true })
    const outsideTarget = join(ws.artifactsDir, 'outside-target.json')
    writeFileSync(
      outsideTarget,
      JSON.stringify({ schemaVersion: 1, activeSessionId: 'injected-symlink-sid', sessionIds: ['injected-symlink-sid'] }),
      'utf8',
    )
    const outsideDigestBefore = await sha256File(outsideTarget)

    const jsonPath = join(ocDir, 'assistant-sessions.json')
    symlinkSync(outsideTarget, jsonPath)

    const harness2 = await harness1.restartHarness()
    activeHarnesses[activeHarnesses.length - 1] = harness2
    const console2 = harness2.ownerConsole as unknown as OwnerConsoleServiceLike

    const snap = await console2.assistantChatContext()
    expect(snap.activeSessionId).toBeNull()
    expect(snap.knownSessionIds).toEqual([])
    expect(console2.ownsAssistantSession('injected-symlink-sid')).toBe(false)
    expect((await console2.registerAssistantSession('valid-after-symlink', true)).applied).toBe(false)
    expect(await sha256File(outsideTarget)).toBe(outsideDigestBefore)
  })

  it('T2-F15-04: Generation boundary (/new, /stop) races cleanly across surfaces', async () => {
    const ws = await workspaceTracker.create('t2-f15-04-')
    const slowGate = deferred<void>()
    const slowEntered = deferred<void>()

    const harness = await createRayCordisHarness({
      workspace: ws,
      policy: { rules: buildPolicyRules(ws.workspace) },
      delivery: true,
      personalMemory: true,
      ownerConsole: true,
      llmStream: async function* (options) {
        const text = lastOwnerTurnText(options.messages)
        if (text.includes('SLOW_STOP_TURN')) {
          slowEntered.resolve()
          await raceAbort(slowGate.promise, options.signal)
        }
        const reply = `代际回复: ${text.slice(0, 40)}`
        yield { type: 'block-start', index: 0, blockType: 'text' }
        yield { type: 'text-delta', index: 0, text: reply }
        yield { type: 'block-end', index: 0, block: { type: 'text', text: reply } }
        yield { type: 'finish', reason: { kind: 'stop' } }
      },
    })
    activeHarnesses.push(harness)

    const delivery = harness.delivery!
    pairPrincipal(delivery, OWNER_LARK_PRINCIPAL)
    const webRow = pairPrincipal(delivery, OWNER_WEB_PRINCIPAL)
    if (webRow.role === 'linked') {
      delivery.linkPrincipal({
        operatorId: 'cli',
        owner: OWNER_LARK_PRINCIPAL,
        linked: OWNER_WEB_PRINCIPAL,
        expectedLinkedVersion: webRow.version,
      })
    }

    await delivery.acceptInbound(larkInbound('ev-gen1-1', '第一代历史消息 GEN1_ARCHIVE_CANARY'))
    await driveDelivery(delivery)
    const gen1Sid = findActiveSessionByConversationMatch(ws, 'oc_owner')
    expect(gen1Sid).not.toBe('')

    // Test /stop cancels in-flight turn cleanly
    await delivery.acceptInbound(larkInbound('ev-slow-stop', 'SLOW_STOP_TURN'))
    const inflightTick = delivery.tick()
    await withDeadline('slowEntered', slowEntered.promise)
    await delivery.acceptInbound(larkInbound('ev-cmd-stop', '/stop', 'command'))
    await delivery.tick()
    await inflightTick
    await delivery.whenIdle()

    // /new is non-destructive and does not rotate generation; silent continuity rollover
    // rotates generation cleanly and preserves GEN1_ARCHIVE_CANARY in turns.jsonl
    await delivery.acceptInbound(larkInbound('ev-cmd-new', '/new', 'command'))
    await driveDelivery(delivery)
    expect(findActiveSessionByConversationMatch(ws, 'oc_owner')).toBe(gen1Sid)

    const rollover = await delivery.rolloverBindingForContinuity(OWNER_LARK_CONVERSATION, {
      force: true,
      reason: 'manual-internal',
    })
    expect(rollover.rolledOver).toBe(true)
    await driveDelivery(delivery)
    const gen2Sid = findActiveSessionByConversationMatch(ws, 'oc_owner')
    expect(gen2Sid).not.toBe('')
    expect(gen2Sid).not.toBe(gen1Sid)

    await delivery.acceptInbound(larkInbound('ev-gen2-1', '第二代消息 GEN2_NEW_CANARY'))
    await driveDelivery(delivery)

    const gen2Handle = await harness.ctx.agents.resume({ resumeSessionId: SessionId(gen2Sid) })
    try {
      const syntheticPromptKinds = new Set([
        'system-prompt',
        'runtime-context',
        'ray-episodic',
        'assistant-proactive',
        'ray-worker',
        'ray-status-meter',
      ])
      const conversationMsgs = gen2Handle.agent.session
        .deriveMessages()
        .filter(
          m =>
            m.role === 'assistant' ||
            (m.role === 'user' && !syntheticPromptKinds.has(String(m.source?.kind))),
        )
      const gen2Text = flattenMessagesText(conversationMsgs)
      expect(gen2Text).toContain('GEN2_NEW_CANARY')
      expect(gen2Text).not.toContain('GEN1_ARCHIVE_CANARY')
    } finally {
      await gen2Handle.dispose()
    }

    const turnsFile = join(ws.rayHome, 'life-stream', 'turns.jsonl')
    expect(existsSync(turnsFile)).toBe(true)
    expect(readFileSync(turnsFile, 'utf8')).toContain('GEN1_ARCHIVE_CANARY')

    const nativeWeb = delivery.bindNativeWebOwner(harness.ctx, {
      principal: OWNER_WEB_PRINCIPAL,
      workspace: ws.workspace,
      preset: 'standard',
    })
    try {
      expect(nativeWeb.ownsSession(gen2Sid)).toBe(true)
      expect(nativeWeb.ownsSession(gen1Sid)).toBe(false)
    } finally {
      slowGate.resolve()
      await nativeWeb.dispose()
    }
  })

  it('T2-F15-05: Duplicate provider eventId replay and idempotency conflict fail closed', async () => {
    const ws = await workspaceTracker.create('t2-f15-05-')
    const harness = await createRayCordisHarness({
      workspace: ws,
      policy: { rules: buildPolicyRules(ws.workspace) },
      delivery: true,
    })
    activeHarnesses.push(harness)

    const delivery = harness.delivery!
    pairPrincipal(delivery, OWNER_LARK_PRINCIPAL)

    const fixedTs = Date.now()
    const first = await delivery.acceptInbound(
      larkInbound('ev-dup-1', 'IDEMPOTENT_CANARY_PAYLOAD', 'text', OWNER_LARK_PRINCIPAL, OWNER_LARK_CONVERSATION, fixedTs),
    )
    expect(first.inboxId).not.toBe('')
    expect(first.duplicate).toBe(false)
    await driveDelivery(delivery)

    const replay = await delivery.acceptInbound(
      larkInbound('ev-dup-1', 'IDEMPOTENT_CANARY_PAYLOAD', 'text', OWNER_LARK_PRINCIPAL, OWNER_LARK_CONVERSATION, fixedTs),
    )
    expect(replay.duplicate).toBe(true)
    await driveDelivery(delivery)

    await expect(
      delivery.acceptInbound(
        larkInbound('ev-dup-1', 'MUTATED_PAYLOAD_ATTACK', 'text', OWNER_LARK_PRINCIPAL, OWNER_LARK_CONVERSATION, fixedTs),
      ),
    ).rejects.toThrow()

    const sid = findActiveSessionByConversationMatch(ws, 'oc_owner')
    const handle = await harness.ctx.agents.resume({ resumeSessionId: SessionId(sid) })
    try {
      const userTexts = handle.agent.session
        .deriveMessages()
        .filter(m => m.role === 'user')
        .map(m => flattenMessagesText([m]))
        .filter(t => t.includes('IDEMPOTENT_CANARY_PAYLOAD'))
      expect(userTexts).toHaveLength(1)
    } finally {
      await handle.dispose()
    }
  })
})

// ============================================================================
// Feature 16 Boundary / Negative / Integration Tests
// ============================================================================
describe('Tier 2 — F16: Controlled Workers BVA, Energy Exhaustion & Isolation', () => {
  it('T2-F16-01: BVA maxConcurrentWorkers boundary (4 allowed, 5th rejected)', async () => {
    const ws = await workspaceTracker.create('t2-f16-01-')
    const kernelDir = join(ws.rayHome, 'kernel')
    mkdirSync(kernelDir, { recursive: true })
    writeFileSync(
      join(kernelDir, RAY_KERNEL_FILENAME),
      JSON.stringify(createDefaultBodyKernel(Date.now()), null, 2),
      'utf8',
    )

    const gate = deferred<void>()
    const dshTools = await loadDshTools<{ defineTool: (def: unknown) => unknown }>()

    const harness = await createRayCordisHarness({
      workspace: ws,
      policy: { rules: buildPolicyRules(ws.workspace) },
      delivery: true,
      beforeAgentLoop(boot) {
        boot.ctx.tools.register(
          dshTools.defineTool({
            name: 'worker_step',
            description: 'Wait gate.',
            parameters: { label: { type: 'string', required: true } },
            output: {
              schema: { type: 'object', additionalProperties: false, properties: { ok: { type: 'boolean', required: true } } },
              render: (_a: unknown, v: unknown) => [{ type: 'text', text: JSON.stringify(v) }],
            },
            async execute(_args: unknown, exec: { signal: AbortSignal }) {
              await raceAbort(gate.promise, exec.signal)
              return { ok: true }
            },
          }) as never,
        )
      },
      llmStream: async function* (options, ctxInfo) {
        const text = flattenMessagesText(options.messages)
        if (text.includes('[Ray Persistent Worker Ticket]') && !hasToolResult(options.messages, 'worker_step')) {
          const cid = ToolCallId(`bva4-${ctxInfo.callIndex}`)
          yield { type: 'block-start', index: 0, blockType: 'tool-call' }
          yield { type: 'tool-call-delta', index: 0, id: cid, name: 'worker_step', argumentsDelta: '{"label":"bva"}' }
          yield { type: 'block-end', index: 0, block: { type: 'tool-call', id: cid, name: 'worker_step', arguments: '{"label":"bva"}' } }
          yield { type: 'finish', reason: { kind: 'tool-calls' } }
          return
        }
        yield { type: 'block-start', index: 0, blockType: 'text' }
        yield { type: 'text-delta', index: 0, text: '完成' }
        yield { type: 'block-end', index: 0, block: { type: 'text', text: '完成' } }
        yield { type: 'finish', reason: { kind: 'stop' } }
      },
    })
    activeHarnesses.push(harness)

    const delivery = harness.delivery!
    pairPrincipal(delivery, OWNER_LARK_PRINCIPAL)
    await delivery.acceptInbound(larkInbound('ev-bva4-init', '初始化'))
    await driveDelivery(delivery)
    const sid = findActiveSessionByConversationMatch(ws, 'oc_owner')
    const frontHandle = await harness.ctx.agents.resume({ resumeSessionId: SessionId(sid) })
    const runtime = delivery.workerTicketsRuntime()!

    try {
      for (let i = 1; i <= 4; i += 1) {
        const t = await runtime.dispatchTicket(frontHandle.agent, {
          title: `默认并发_${i}`,
          objective: `任务_${i}`,
        })
        expect(t.status).toBe('running')
      }

      await expect(
        runtime.dispatchTicket(frontHandle.agent, {
          title: '越界第5个工单',
          objective: '必须拒绝',
        }),
      ).rejects.toThrow()

      const tdb = new DatabaseSync(join(ws.rayHome, 'state', 'tickets.sqlite'), { readOnly: true })
      try {
        const runningCount = (
          tdb.prepare("SELECT COUNT(*) AS c FROM ray_tickets WHERE status = 'running'").get() as { c: number }
        ).c
        expect(runningCount).toBe(4)
      } finally {
        tdb.close()
      }
    } finally {
      gate.resolve()
      await frontHandle.dispose()
    }
  })

  it('T2-F16-02: Owner subagent load leaves free lane unstarved while worker-free subagent exhaustion triggers windDown and preserves owner precedence', async () => {
    const ws = await workspaceTracker.create('t2-f16-02-')
    const kernelDir = join(ws.rayHome, 'kernel')
    mkdirSync(kernelDir, { recursive: true })
    writeFileSync(
      join(kernelDir, RAY_KERNEL_FILENAME),
      JSON.stringify(createDefaultBodyKernel(Date.now(), { dailyTokenCap: 500 }), null, 2),
      'utf8',
    )

    const harness = await createRayCordisHarness({
      workspace: ws,
      policy: { rules: buildPolicyRules(ws.workspace) },
      delivery: true,
      llmStream: async function* (options) {
        const textIn = flattenMessagesText(options.messages)
        const usage = textIn.includes('自由泳道子代理耗尽自由精力')
          ? { inputTokens: 60, outputTokens: 30, totalTokens: 90 }
          : textIn.includes('消耗精力直到上限')
            ? { inputTokens: 320, outputTokens: 200, totalTokens: 520 }
            : { inputTokens: 10, outputTokens: 10, totalTokens: 20 }
        yield { type: 'block-start', index: 0, blockType: 'text' }
        yield { type: 'text-delta', index: 0, text: '高耗能子代理回复' }
        yield { type: 'block-end', index: 0, block: { type: 'text', text: '高耗能子代理回复' } }
        yield { type: 'usage', usage }
        yield { type: 'finish', reason: { kind: 'stop' } }
      },
    })
    activeHarnesses.push(harness)

    const delivery = harness.delivery!
    pairPrincipal(delivery, OWNER_LARK_PRINCIPAL)
    await delivery.acceptInbound(larkInbound('ev-energy-init', '初始化'))
    await driveDelivery(delivery)
    const sid = findActiveSessionByConversationMatch(ws, 'oc_owner')
    const frontHandle = await harness.ctx.agents.resume({ resumeSessionId: SessionId(sid) })

    // 1. Owner-parented subagent consumes 520 tokens (> 500 dailyTokenCap) -> must NOT trigger windDown or starve free lane
    const subHandle = await harness.ctx.agents.create({
      sessionId: SessionId('subagent-drain-cap'),
      meta: { cwd: ws.workspace, agentPreset: 'standard', origin: 'subagent', delegationDepth: 1, parentSession: sid },
      agentOptions: { provider: 'mock', model: 'ray-fast' },
    })
    try {
      subHandle.agent.followup(
        createUserMessage({
          content: [{ type: 'text', text: '消耗精力直到上限' }],
          source: { kind: 'user' },
        }),
      )
      await subHandle.agent.whenIdle()
    } finally {
      await subHandle.dispose()
    }

    try {
      const snapAfterOwnerSub = harness.policy!.raySelf!.energySnapshot()
      expect(snapAfterOwnerSub.ownerTokensUsed).toBeGreaterThanOrEqual(520)
      expect(snapAfterOwnerSub.freeAllowanceTokens).toBe(100)
      expect(snapAfterOwnerSub.freeRemainingTokens).toBe(100)
      expect(snapAfterOwnerSub.remainingDailyTokens).toBe(100)
      expect(snapAfterOwnerSub.windDown).toBe(false)

      // Free lane remains runnable after owner load > dailyTokenCap
      const workerRuntime = delivery.workerTicketsRuntime()!
      const freeAllowedTicket = await workerRuntime.dispatchTicket(frontHandle.agent, {
        title: 'owner超限后自由泳道派单',
        objective: '验证 owner 超限不饿死自由泳道',
        lane: 'free',
        tokenBudget: 10,
      })
      expect(freeAllowedTicket.status).toBe('running')
      await delivery.whenIdle()
      await waitUntil(
        'free-worker-settled',
        () => delivery.listRayWorkerTickets().filter(t => t.status === 'running').length === 0,
      )
      expect(harness.policy!.raySelf!.getSessionRole(freeAllowedTicket.sessionId)).toBe('worker-free')

      // 2. worker-free-parented subagent exhausts free allowance -> triggers windDown and blocks free lane while owner lane still runs
      const subFreeHandle = await harness.ctx.agents.create({
        sessionId: SessionId('subagent-free-drain'),
        meta: {
          cwd: ws.workspace,
          agentPreset: 'standard',
          origin: 'subagent',
          delegationDepth: 1,
          parentSession: freeAllowedTicket.sessionId,
        },
        agentOptions: { provider: 'mock', model: 'ray-fast' },
      })
      try {
        subFreeHandle.agent.followup(
          createUserMessage({
            content: [{ type: 'text', text: '自由泳道子代理耗尽自由精力' }],
            source: { kind: 'user' },
          }),
        )
        await subFreeHandle.agent.whenIdle()
      } finally {
        await subFreeHandle.dispose()
      }

      const snapAfterFreeSub = harness.policy!.raySelf!.energySnapshot()
      expect(snapAfterFreeSub.freeTokensUsed).toBeGreaterThanOrEqual(100)
      expect(snapAfterFreeSub.freeRemainingTokens).toBe(0)
      expect(snapAfterFreeSub.remainingDailyTokens).toBe(0)
      expect(snapAfterFreeSub.windDown).toBe(true)

      await expect(
        workerRuntime.dispatchTicket(frontHandle.agent, {
          title: '耗尽后自主派单',
          objective: '自由精力耗尽时自主任务应拒绝派单',
          lane: 'free',
        }),
      ).rejects.toThrow(/free energy budget exhausted \(daily-energy-wind-down\)/i)

      const ownerTicket = await workerRuntime.dispatchTicket(frontHandle.agent, {
        title: '耗尽后主人派单',
        objective: '正常主人任务不受每日上限拦截',
        lane: 'owner',
      })
      expect(ownerTicket.status).toBe('running')
      await delivery.whenIdle()
    } finally {
      await frontHandle.dispose()
    }
  })

  it('T2-F16-03: Strict front/worker/subagent tool & history boundaries', async () => {
    const ws = await workspaceTracker.create('t2-f16-03-')
    const gate = deferred<void>()
    const entered = deferred<void>()
    const dshTools = await loadDshTools<{ defineTool: (def: unknown) => unknown }>()

    const harness = await createRayCordisHarness({
      workspace: ws,
      policy: { rules: buildPolicyRules(ws.workspace) },
      delivery: true,
      beforeAgentLoop(boot) {
        boot.ctx.tools.register(
          dshTools.defineTool({
            name: 'worker_step',
            description: 'Hold worker active.',
            parameters: { label: { type: 'string', required: true } },
            output: {
              schema: { type: 'object', additionalProperties: false, properties: { ok: { type: 'boolean', required: true } } },
              render: (_a: unknown, v: unknown) => [{ type: 'text', text: JSON.stringify(v) }],
            },
            async execute(_args: unknown, exec: { signal: AbortSignal }) {
              entered.resolve()
              await raceAbort(gate.promise, exec.signal)
              return { ok: true }
            },
          }) as never,
        )
      },
      llmStream: async function* (options, ctxInfo) {
        const text = flattenMessagesText(options.messages)
        if (text.includes('[Ray Persistent Worker Ticket]') && !hasToolResult(options.messages, 'worker_step')) {
          const cid = ToolCallId(`bound-ws-${ctxInfo.callIndex}`)
          yield { type: 'block-start', index: 0, blockType: 'tool-call' }
          yield { type: 'tool-call-delta', index: 0, id: cid, name: 'worker_step', argumentsDelta: '{"label":"bound"}' }
          yield { type: 'block-end', index: 0, block: { type: 'tool-call', id: cid, name: 'worker_step', arguments: '{"label":"bound"}' } }
          yield { type: 'finish', reason: { kind: 'tool-calls' } }
          return
        }
        yield { type: 'block-start', index: 0, blockType: 'text' }
        yield { type: 'text-delta', index: 0, text: 'ok' }
        yield { type: 'block-end', index: 0, block: { type: 'text', text: 'ok' } }
        yield { type: 'finish', reason: { kind: 'stop' } }
      },
    })
    activeHarnesses.push(harness)

    const delivery = harness.delivery!
    pairPrincipal(delivery, OWNER_LARK_PRINCIPAL)
    await delivery.acceptInbound(larkInbound('ev-bound-init', '初始化'))
    await driveDelivery(delivery)
    const sid = findActiveSessionByConversationMatch(ws, 'oc_owner')
    const frontHandle = await harness.ctx.agents.resume({ resumeSessionId: SessionId(sid) })
    const ticket = await delivery.workerTicketsRuntime()!.dispatchTicket(frontHandle.agent, {
      title: '权限边界工单',
      objective: '验证前后台工具隔离',
    })
    await withDeadline('worker-entered', entered.promise)

    const workerAgent = harness.ctx.agents.get(SessionId(ticket.sessionId))!
    const subHandle = await harness.ctx.agents.create({
      sessionId: SessionId('subagent-tool-deny'),
      meta: { cwd: ws.workspace, agentPreset: 'standard', origin: 'subagent' },
      agentOptions: { provider: 'mock', model: 'ray-fast' },
    })

    try {
      // Front cannot call ticket_handback
      const frontHandback = await harness.ctx.tools.execute({
        calls: [{
          type: 'tool-call',
          id: ToolCallId('deny-fh'),
          name: 'ticket_handback',
          arguments: JSON.stringify({ reason: 'r', summary: 's' }),
        }],
        agent: frontHandle.agent,
        signal: new AbortController().signal,
      })
      expect(frontHandback.results[0]?.result.isError).toBe(true)

      // Worker cannot call front-only tools or delivery.history()
      for (const [toolName, args] of [
        ['ticket_dispatch', { title: 'x', objective: 'y' }],
        ['ticket_followup', { ticket_id: ticket.ticketId, message: 'hi' }],
        ['ticket_list', {}],
        ['ray_owner_veto', { reason: 'veto' }],
      ] as const) {
        const res = await harness.ctx.tools.execute({
          calls: [{
            type: 'tool-call',
            id: ToolCallId(`deny-w-${toolName}`),
            name: toolName,
            arguments: JSON.stringify(args),
          }],
          agent: workerAgent,
          signal: new AbortController().signal,
        })
        expect(res.results[0]?.result.isError).toBe(true)
      }
      expect(() => delivery.history(workerAgent, { limit: 1 })).toThrow()

      // Subagent cannot call ticket_dispatch
      const subDispatch = await harness.ctx.tools.execute({
        calls: [{
          type: 'tool-call',
          id: ToolCallId('deny-sub-disp'),
          name: 'ticket_dispatch',
          arguments: JSON.stringify({ title: 'x', objective: 'y' }),
        }],
        agent: subHandle.agent,
        signal: new AbortController().signal,
      })
      expect(subDispatch.results[0]?.result.isError).toBe(true)
    } finally {
      gate.resolve()
      await subHandle.dispose()
      await frontHandle.dispose()
    }
  })

  it('T2-F16-04: Input validation BVA on dispatchTicket, followupTicket, and handbackTicket', async () => {
    const ws = await workspaceTracker.create('t2-f16-04-')
    const harness = await createRayCordisHarness({
      workspace: ws,
      policy: { rules: buildPolicyRules(ws.workspace) },
      delivery: true,
    })
    activeHarnesses.push(harness)

    const delivery = harness.delivery!
    pairPrincipal(delivery, OWNER_LARK_PRINCIPAL)
    await delivery.acceptInbound(larkInbound('ev-bva-init', '初始化'))
    await driveDelivery(delivery)
    const sid = findActiveSessionByConversationMatch(ws, 'oc_owner')
    const frontHandle = await harness.ctx.agents.resume({ resumeSessionId: SessionId(sid) })
    const runtime = delivery.workerTicketsRuntime()!

    const validTicket = await runtime.dispatchTicket(frontHandle.agent, {
      title: '合法工单',
      objective: '测试校验边界',
    })
    await waitUntil('valid-done', () => runtime.getTicket(validTicket.ticketId)?.status === 'completed')
    const workerAgent = harness.ctx.agents.get(SessionId(validTicket.sessionId))!

    const subHandle = await harness.ctx.agents.create({
      sessionId: SessionId('subagent-bva-caller'),
      meta: { cwd: ws.workspace, agentPreset: 'standard', origin: 'subagent' },
      agentOptions: { provider: 'mock', model: 'ray-fast' },
    })

    try {
      await expect(runtime.dispatchTicket(frontHandle.agent, { title: '   ', objective: 'ok' })).rejects.toThrow()
      await expect(runtime.dispatchTicket(frontHandle.agent, { title: 'ok', objective: '' })).rejects.toThrow()
      await expect(runtime.dispatchTicket(frontHandle.agent, { title: 'ok', objective: 'ok', tokenBudget: 0 })).rejects.toThrow()
      await expect(runtime.dispatchTicket(frontHandle.agent, { title: 'ok', objective: 'ok', tokenBudget: -10 })).rejects.toThrow()
      await expect(runtime.dispatchTicket(subHandle.agent, { title: 'ok', objective: 'ok' })).rejects.toThrow()

      await expect(runtime.followupTicket(frontHandle.agent, { ticketId: 'unknown-ticket-id', message: 'hi' })).rejects.toThrow()
      await expect(runtime.followupTicket(frontHandle.agent, { ticketId: validTicket.ticketId, message: '   ' })).rejects.toThrow()

      await expect(runtime.handbackTicket(workerAgent, { reason: '  ', summary: 's' })).rejects.toThrow()
      await expect(runtime.handbackTicket(workerAgent, { reason: 'r', summary: '' })).rejects.toThrow()
      await expect(runtime.handbackTicket(frontHandle.agent, { reason: 'r', summary: 's' })).rejects.toThrow()

      expect(runtime.listTickets().length).toBe(1)
    } finally {
      await subHandle.dispose()
      await frontHandle.dispose()
    }
  })

  it('T2-F16-05: Worker error/abort isolates from sibling workers & direct owner turns do NOT trigger DeliverySessionLeases cancellation', async () => {
    const ws = await workspaceTracker.create('t2-f16-05-')
    const w2Gate = deferred<void>()
    const w2Entered = deferred<void>()
    const slowFrontGate = deferred<void>()
    const slowFrontEntered = deferred<void>()
    const dshTools = await loadDshTools<{ defineTool: (def: unknown) => unknown }>()

    const harness = await createRayCordisHarness({
      workspace: ws,
      policy: { rules: buildPolicyRules(ws.workspace) },
      delivery: true,
      beforeAgentLoop(boot) {
        boot.ctx.tools.register(
          dshTools.defineTool({
            name: 'worker_step',
            description: 'Fail w1, hold w2.',
            parameters: { label: { type: 'string', required: true } },
            output: {
              schema: { type: 'object', additionalProperties: false, properties: { ok: { type: 'boolean', required: true } } },
              render: (_a: unknown, v: unknown) => [{ type: 'text', text: JSON.stringify(v) }],
            },
            async execute(args: { label: string }, exec: { signal: AbortSignal }) {
              if (args.label === 'fail-w1') {
                throw new Error('simulated worker 1 crash')
              }
              w2Entered.resolve()
              await raceAbort(w2Gate.promise, exec.signal)
              return { ok: true }
            },
          }) as never,
        )
      },
      llmStream: async function* (options, ctxInfo) {
        const text = flattenMessagesText(options.messages)
        if (text.includes('[Ray Persistent Worker Ticket]')) {
          if (text.includes('失败工单1')) {
            throw new Error('simulated worker 1 stream failure')
          }
          if (!hasToolResult(options.messages, 'worker_step')) {
            const cid = ToolCallId(`sib-${ctxInfo.callIndex}`)
            yield { type: 'block-start', index: 0, blockType: 'tool-call' }
            yield { type: 'tool-call-delta', index: 0, id: cid, name: 'worker_step', argumentsDelta: '{"label":"hold-w2"}' }
            yield { type: 'block-end', index: 0, block: { type: 'tool-call', id: cid, name: 'worker_step', arguments: '{"label":"hold-w2"}' } }
            yield { type: 'finish', reason: { kind: 'tool-calls' } }
            return
          }
          const done = '兄弟工单2顺利完成'
          yield { type: 'block-start', index: 0, blockType: 'text' }
          yield { type: 'text-delta', index: 0, text: done }
          yield { type: 'block-end', index: 0, block: { type: 'text', text: done } }
          yield { type: 'finish', reason: { kind: 'stop' } }
          return
        }
        const ownerText = lastOwnerTurnText(options.messages)
        if (ownerText.includes('SLOW_FRONT_BEFORE_DIRECT')) {
          slowFrontEntered.resolve()
          await raceAbort(slowFrontGate.promise, options.signal)
        }
        const reply = '前台直接消息未触发租约取消'
        yield { type: 'block-start', index: 0, blockType: 'text' }
        yield { type: 'text-delta', index: 0, text: reply }
        yield { type: 'block-end', index: 0, block: { type: 'text', text: reply } }
        yield { type: 'finish', reason: { kind: 'stop' } }
      },
    })
    activeHarnesses.push(harness)

    const delivery = harness.delivery!
    pairPrincipal(delivery, OWNER_LARK_PRINCIPAL)
    await delivery.acceptInbound(larkInbound('ev-sib-init', '初始化'))
    await driveDelivery(delivery)
    const sid = findActiveSessionByConversationMatch(ws, 'oc_owner')
    const frontHandle = await harness.ctx.agents.resume({ resumeSessionId: SessionId(sid) })
    const runtime = delivery.workerTicketsRuntime()!

    const t1 = await runtime.dispatchTicket(frontHandle.agent, { title: '失败工单1', objective: '触发异常' })
    const t2 = await runtime.dispatchTicket(frontHandle.agent, { title: '稳定工单2', objective: '保持运行' })
    await frontHandle.dispose()
    await withDeadline('w2Entered', w2Entered.promise)
    const w2Agent = harness.ctx.agents.get(SessionId(t2.sessionId))!
    const cancelW2Spy = vi.spyOn(w2Agent, 'cancel')

    try {
      // Start slow foreground turn, then send concurrent direct owner turn — must NOT block in claimInbox or trigger DeliverySessionLeases cancel
      await delivery.acceptInbound(larkInbound('ev-direct-slow', 'SLOW_FRONT_BEFORE_DIRECT'))
      const slowTick = delivery.tick()
      await withDeadline('slowFrontEntered', slowFrontEntered.promise)
      const frontAgent = harness.ctx.agents.get(SessionId(sid))!
      const cancelFrontSpy = vi.spyOn(frontAgent, 'cancel')

      try {
        await delivery.acceptInbound(larkInbound('ev-direct-no-cancel', '直接消息不应取消任何会话'))
        // While slowFrontGate is STILL unresolved, claimInbox & sessionLeases must admit ev-direct-no-cancel without blocking or busy rejection
        await waitUntil(
          'direct-turn-claimed-while-slow-running',
          async () => {
            await delivery.tick()
            const inboxRow = getInboxRow(ws, 'ev-direct-no-cancel')
            return (
              inboxRow !== undefined
              && (inboxRow.status === 'claimed' || inboxRow.status === 'processed')
              && inboxRow.failureCode === null
            )
          },
          () => JSON.stringify(getInboxRow(ws, 'ev-direct-no-cancel')),
          1_500,
        )
      } finally {
        slowFrontGate.resolve()
      }

      await slowTick
      await waitUntil('direct-no-cancel-delivered', async () => {
        await driveDelivery(delivery)
        return harness.sends.some(
          s => s.replyToEventId === 'ev-direct-no-cancel' && s.text.includes('未触发租约取消'),
        )
      })

      const nonDisposeCancels = cancelFrontSpy.mock.calls.filter(
        call => (call[0] as { kind?: string } | undefined)?.kind !== 'disposed',
      )
      expect(nonDisposeCancels).toHaveLength(0)
      expect(cancelW2Spy).not.toHaveBeenCalled()
      expect(
        harness.sends.some(s => s.replyToEventId === 'ev-direct-no-cancel' && s.text.includes('未触发租约取消')),
      ).toBe(true)

      await waitUntil('t1-failed', () => runtime.getTicket(t1.ticketId)?.status === 'failed')
      expect(runtime.getTicket(t2.ticketId)?.status).toBe('running')
    } finally {
      slowFrontGate.resolve()
      w2Gate.resolve()
    }
    await waitUntil('t2-completed', () => runtime.getTicket(t2.ticketId)?.status === 'completed')
  })

  it('T2-F16-06: Concurrent recoverRayWorkerTickets() deduplication & disposed-runtime safety', async () => {
    const ws = await workspaceTracker.create('t2-f16-06-')
    const gate = deferred<void>()
    const entered = deferred<void>()
    const dshTools = await loadDshTools<{ defineTool: (def: unknown) => unknown }>()

    const harness1 = await createRayCordisHarness({
      workspace: ws,
      policy: { rules: buildPolicyRules(ws.workspace) },
      delivery: true,
      beforeAgentLoop(boot) {
        boot.ctx.tools.register(
          dshTools.defineTool({
            name: 'worker_step',
            description: 'Hold across restart.',
            parameters: { label: { type: 'string', required: true } },
            output: {
              schema: { type: 'object', additionalProperties: false, properties: { ok: { type: 'boolean', required: true } } },
              render: (_a: unknown, v: unknown) => [{ type: 'text', text: JSON.stringify(v) }],
            },
            async execute(_args: unknown, exec: { signal: AbortSignal }) {
              entered.resolve()
              if (boot.phase === 1) {
                await raceAbort(gate.promise, exec.signal)
              }
              return { ok: true }
            },
          }) as never,
        )
      },
      llmStream: async function* (options, ctxInfo) {
        const text = flattenMessagesText(options.messages)
        if (text.includes('[Ray Persistent Worker Ticket]') && !text.includes('宿主刚刚重启恢复')) {
          const cid = ToolCallId(`rec-dedup-${ctxInfo.callIndex}`)
          yield { type: 'block-start', index: 0, blockType: 'tool-call' }
          yield { type: 'tool-call-delta', index: 0, id: cid, name: 'worker_step', argumentsDelta: '{"label":"rec"}' }
          yield { type: 'block-end', index: 0, block: { type: 'tool-call', id: cid, name: 'worker_step', arguments: '{"label":"rec"}' } }
          yield { type: 'finish', reason: { kind: 'tool-calls' } }
          return
        }
        yield { type: 'block-start', index: 0, blockType: 'text' }
        yield { type: 'text-delta', index: 0, text: '恢复完成' }
        yield { type: 'block-end', index: 0, block: { type: 'text', text: '恢复完成' } }
        yield { type: 'finish', reason: { kind: 'stop' } }
      },
    })
    activeHarnesses.push(harness1)

    const d1 = harness1.delivery!
    pairPrincipal(d1, OWNER_LARK_PRINCIPAL)
    await d1.acceptInbound(larkInbound('ev-rec-init', '初始化'))
    await driveDelivery(d1)
    const sid = findActiveSessionByConversationMatch(ws, 'oc_owner')
    const frontHandle = await harness1.ctx.agents.resume({ resumeSessionId: SessionId(sid) })
    const ticket = await d1.workerTicketsRuntime()!.dispatchTicket(frontHandle.agent, {
      title: '去重恢复工单',
      objective: '验证并发恢复幂等性',
    })
    await frontHandle.dispose()
    await withDeadline('entered', entered.promise)
    await harness1.ctx.sessionPersistence.flush()

    const harness2 = await harness1.restartHarness()
    activeHarnesses[activeHarnesses.length - 1] = harness2

    const d2 = harness2.delivery!
    const runtime2 = d2.workerTicketsRuntime()!
    const [c1, c2] = await Promise.all([d2.recoverRayWorkerTickets(), d2.recoverRayWorkerTickets()])
    expect(c1).toBe(1)
    expect(c2).toBe(1)

    await waitUntil('rec-done', () => runtime2.getTicket(ticket.ticketId)?.status === 'completed')
    const resumedEvents = runtime2.listTicketEvents(ticket.ticketId).filter(e => e.kind === 'resumed')
    expect(resumedEvents).toHaveLength(1)

    await harness2.disposeAll()
    expect(d2.listRayWorkerTickets()).toEqual([])
    expect(runtime2.ownsWorkerSession(ticket.sessionId)).toBe(false)
  })
})

// ============================================================================
// Feature 17 Boundary / Negative / Integration Tests
// ============================================================================
describe('Tier 2 — F17: Compaction Suppression Boundaries & Guards', () => {
  it('T2-F17-01: High-token / few-node boundary (< maxSurfaceNodes, > thresholdTokens) suppresses BasicCompactionEngine', async () => {
    const ws = await workspaceTracker.create('t2-f17-01-')
    let compactionLlmCalls = 0

    class FewNodeWindowAdapter extends LlmAdapter {
      override providerInfo(provider: string): LlmProviderInfo {
        return { id: provider, name: 'Mock Few-Node Provider' }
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
        const reply = 'R'.repeat(700)
        yield { type: 'block-start', index: 0, blockType: 'text' }
        yield { type: 'text-delta', index: 0, text: reply }
        yield { type: 'block-end', index: 0, block: { type: 'text', text: reply } }
        yield { type: 'usage', usage: { inputTokens: 200, outputTokens: 175, totalTokens: 375 } }
        yield { type: 'finish', reason: { kind: 'stop' } }
      }
    }

    const harness = await createRayCordisHarness({
      workspace: ws,
      policy: { rules: buildPolicyRules(ws.workspace) },
      personalMemory: {
        episodicMaxSurfaceNodes: 64,
        episodicRetainRecentNodes: 4,
      },
      async beforeAgentLoop(boot) {
        await boot.ctx.plugin(TokenMeter)
        await boot.ctx.plugin(ToolResultPruner, { thresholdChars: 8_192, headChars: 4_096, tailChars: 1_024 })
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
    harness.ctx.llm.registerAdapter(['few-node-mock'], new FewNodeWindowAdapter())

    const handle = await harness.ctx.agents.create({
      sessionId: SessionId('f17-few-node-boundary'),
      meta: { cwd: ws.workspace, agentPreset: 'standard' },
      agentOptions: { provider: 'few-node-mock', model: 'ray-fast' },
    })

    try {
      // 8 turns * ~350 tokens => ~2800 tokens (> 2048 threshold), yet only ~16 nodes (< 64 maxSurfaceNodes)
      for (let i = 1; i <= 8; i += 1) {
        handle.agent.followup(
          createUserMessage({
            content: [{ type: 'text', text: `FewNode_${i}_${'M'.repeat(700)}` }],
            source: { kind: 'user' },
          }),
        )
        await handle.agent.whenIdle()
      }

      const events = handle.agent.session.snapshotEvents()
      expect(compactionLlmCalls).toBe(0)
      expect(events.filter(e => e.type === 'compaction/start')).toHaveLength(0)
      expect(events.some(e => e.type === 'compaction/prune')).toBe(true)
    } finally {
      await handle.dispose()
    }
  })

  it('T2-F17-02: CONTEXT_WINDOW_EXCEEDED overflow & model-switch paths suppress lossy LLM compaction', async () => {
    const ws = await workspaceTracker.create('t2-f17-02-')
    let compactionLlmCalls = 0
    let threwOverflowOnce = false

    class OverflowSwitchAdapter extends LlmAdapter {
      override providerInfo(provider: string): LlmProviderInfo {
        return { id: provider, name: 'Mock Overflow Switch Provider' }
      }
      override async listModels(provider: string): Promise<readonly LlmModelInfo[]> {
        return [
          { provider, id: 'ray-large', name: 'ray-large', inputModalities: ['text'] },
          { provider, id: 'ray-small', name: 'ray-small', inputModalities: ['text'] },
        ]
      }
      override async resolveModel(provider: string, model: string): Promise<LlmResolvedModelInfo> {
        return {
          provider,
          id: model,
          name: model,
          inputModalities: ['text'],
          context: { contextWindow: model === 'ray-small' ? 2048 : 8192 },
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
          const summary = 'SHOULD_NOT_COMPACT'
          yield { type: 'block-start', index: 0, blockType: 'text' }
          yield { type: 'text-delta', index: 0, text: summary }
          yield { type: 'block-end', index: 0, block: { type: 'text', text: summary } }
          yield { type: 'finish', reason: { kind: 'stop' } }
          return
        }
        const text = flattenMessagesText(options.messages.slice(-1))
        if (text.includes('TRIGGER_OVERFLOW_ONCE') && !threwOverflowOnce) {
          threwOverflowOnce = true
          throw new LlmError('context exceeded', CONTEXT_WINDOW_EXCEEDED_CODE)
        }
        const reply = 'K'.repeat(600)
        yield { type: 'block-start', index: 0, blockType: 'text' }
        yield { type: 'text-delta', index: 0, text: reply }
        yield { type: 'block-end', index: 0, block: { type: 'text', text: reply } }
        yield { type: 'usage', usage: { inputTokens: 180, outputTokens: 150, totalTokens: 330 } }
        yield { type: 'finish', reason: { kind: 'stop' } }
      }
    }

    const harness = await createRayCordisHarness({
      workspace: ws,
      policy: { rules: buildPolicyRules(ws.workspace) },
      personalMemory: {
        episodicMaxSurfaceNodes: 64,
        episodicRetainRecentNodes: 2,
      },
      async beforeAgentLoop(boot) {
        await boot.ctx.plugin(TokenMeter)
        await boot.ctx.plugin(ToolResultPruner, { thresholdChars: 8_192, headChars: 4_096, tailChars: 1_024 })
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
    harness.ctx.llm.registerAdapter(['comp-mock'], new OverflowSwitchAdapter())

    const handle = await harness.ctx.agents.create({
      sessionId: SessionId('f17-overflow-switch'),
      meta: { cwd: ws.workspace, agentPreset: 'standard' },
      agentOptions: { provider: 'comp-mock', model: 'ray-large' },
    })

    try {
      for (let i = 1; i <= 5; i += 1) {
        handle.agent.followup(
          createUserMessage({
            content: [{ type: 'text', text: `Warmup_${i}_${'W'.repeat(700)}` }],
            source: { kind: 'user' },
          }),
        )
        await handle.agent.whenIdle()
      }

      // 1) Model switch to smaller context window (2048 -> threshold 1024) triggers agent/request
      handle.agent.model.select({ provider: 'comp-mock', model: 'ray-small' } as never)
      handle.agent.followup(
        createUserMessage({
          content: [{ type: 'text', text: '模型切换后的回合' }],
          source: { kind: 'user' },
        }),
      )
      await handle.agent.whenIdle()

      // 2) Provider-confirmed CONTEXT_WINDOW_EXCEEDED triggers agent/request-error
      handle.agent.followup(
        createUserMessage({
          content: [{ type: 'text', text: 'TRIGGER_OVERFLOW_ONCE' }],
          source: { kind: 'user' },
        }),
      )
      await handle.agent.whenIdle()

      expect(compactionLlmCalls).toBe(0)
      expect(flattenMessagesText(handle.agent.session.deriveMessages())).not.toContain('SHOULD_NOT_COMPACT')
      expect(handle.agent.session.snapshotEvents().some(e => e.type === 'compaction/start')).toBe(false)
    } finally {
      await handle.dispose()
    }
  })

  it('T2-F17-03: AgentLoopRequestAttestor.claimCompaction rejects tampered compaction envelopes', async () => {
    const ws = await workspaceTracker.create('t2-f17-03-')
    let capturedCompactionOptions: GenerateOptions | undefined
    let attestor!: ReturnType<typeof createAgentLoopRequestAttestor>
    let subSession: Session | undefined
    let genuineAccepted = false

    class CompactionCaptureAdapter extends LlmAdapter {
      override providerInfo(provider: string): LlmProviderInfo {
        return { id: provider, name: 'Compaction Capture Provider' }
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
          capturedCompactionOptions = options
          if (subSession !== undefined) {
            genuineAccepted = attestor.claimCompaction?.(options, subSession) ?? false
          }
          // Mutated clones must be rejected while inside running initiator/compaction/start window
          if (subSession !== undefined) {
            expect(attestor.claimCompaction?.({ ...options, provider: 'tampered-provider' }, subSession)).toBe(false)
            expect(attestor.claimCompaction?.({ ...options, purpose: 'chat' } as unknown as GenerateOptions, subSession)).toBe(false)
            expect(attestor.claimCompaction?.({ ...options, extraUnknownKey: 1 } as unknown as GenerateOptions, subSession)).toBe(false)
          }
          const summary = '已通过鉴权验证压缩'
          yield { type: 'block-start', index: 0, blockType: 'text' }
          yield { type: 'text-delta', index: 0, text: summary }
          yield { type: 'block-end', index: 0, block: { type: 'text', text: summary } }
          yield { type: 'finish', reason: { kind: 'stop' } }
          return
        }
        const reply = 'Z'.repeat(550)
        yield { type: 'block-start', index: 0, blockType: 'text' }
        yield { type: 'text-delta', index: 0, text: reply }
        yield { type: 'block-end', index: 0, block: { type: 'text', text: reply } }
        yield { type: 'finish', reason: { kind: 'stop' } }
      }
    }

    const harness = await createRayCordisHarness({
      workspace: ws,
      policy: { rules: buildPolicyRules(ws.workspace) },
      personalMemory: false,
      async beforeAgentLoop(boot) {
        await boot.ctx.plugin(TokenMeter)
        await boot.ctx.plugin(ToolResultPruner, { thresholdChars: 8_192, headChars: 4_096, tailChars: 1_024 })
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
    harness.ctx.llm.registerAdapter(['cap-mock'], new CompactionCaptureAdapter())
    attestor = createAgentLoopRequestAttestor(harness.ctx.agents, ['cap-mock'])

    const subHandle = await harness.ctx.agents.create({
      sessionId: SessionId('subagent-tamper-check'),
      meta: { cwd: ws.workspace, agentPreset: 'standard', origin: 'subagent' },
      agentOptions: { provider: 'cap-mock', model: 'ray-fast' },
    })
    subSession = subHandle.agent.session

    try {
      for (let i = 1; i <= 9; i += 1) {
        subHandle.agent.followup(
          createUserMessage({
            content: [{ type: 'text', text: `Subagent tamper probe ${i} ${'Q'.repeat(600)}` }],
            source: { kind: 'user' },
          }),
        )
        await subHandle.agent.whenIdle()
      }

      expect(capturedCompactionOptions).toBeDefined()
      expect(genuineAccepted).toBe(true)
      // Once idle (no active initiator / compaction), stale compaction options must also be rejected
      expect(attestor.claimCompaction?.(capturedCompactionOptions!, subHandle.agent.session)).toBe(false)
    } finally {
      await subHandle.dispose()
    }
  })

  it('T2-F17-04: subagent and delegationDepth !== undefined turns never pollute turns.jsonl or episodes.sqlite', async () => {
    const ws = await workspaceTracker.create('t2-f17-04-')
    const harness = await createRayCordisHarness({
      workspace: ws,
      policy: { rules: buildPolicyRules(ws.workspace) },
      personalMemory: true,
    })
    activeHarnesses.push(harness)

    const subHandle = await harness.ctx.agents.create({
      sessionId: SessionId('subagent-pollute-1'),
      meta: { cwd: ws.workspace, agentPreset: 'standard', origin: 'subagent' },
      agentOptions: { provider: 'mock', model: 'ray-fast' },
    })
    const delegatedHandle = await harness.ctx.agents.create({
      sessionId: SessionId('delegated-pollute-1'),
      meta: { cwd: ws.workspace, agentPreset: 'standard', delegationDepth: 1 },
      agentOptions: { provider: 'mock', model: 'ray-fast' },
    })

    try {
      const episodic = harness.personalMemory!.episodicRuntime()!
      expect(episodic.isSessionEligible(subHandle.agent)).toBe(false)
      expect(harness.personalMemory!.isRayEpisodicAuthorized(delegatedHandle.agent)).toBe(false)

      subHandle.agent.followup(
        createUserMessage({
          content: [{ type: 'text', text: 'SUBAGENT_POLLUTION_CANARY_ALPHA' }],
          source: { kind: 'user' },
        }),
      )
      await subHandle.agent.whenIdle()

      delegatedHandle.agent.followup(
        createUserMessage({
          content: [{ type: 'text', text: 'SUBAGENT_POLLUTION_CANARY_BETA' }],
          source: { kind: 'user' },
        }),
      )
      await delegatedHandle.agent.whenIdle()

      const turnsFile = join(ws.rayHome, 'life-stream', 'turns.jsonl')
      const turnsContent = existsSync(turnsFile) ? readFileSync(turnsFile, 'utf8') : ''
      expect(turnsContent).not.toContain('SUBAGENT_POLLUTION_CANARY_ALPHA')
      expect(turnsContent).not.toContain('SUBAGENT_POLLUTION_CANARY_BETA')

      const epDb = new DatabaseSync(join(ws.rayHome, 'episodes', 'episodes.sqlite'), { readOnly: true })
      try {
        const rows = epDb
          .prepare('SELECT text FROM ray_episode_turns WHERE text LIKE ?')
          .all('%SUBAGENT_POLLUTION_CANARY%') as { text: string }[]
        expect(rows).toHaveLength(0)
      } finally {
        epDb.close()
      }
    } finally {
      await subHandle.dispose()
      await delegatedHandle.dispose()
    }
  })

  it('T2-F17-05: pruneSessionSurface refuses unsafe splits on open turns / unclosed tool-call pairs', async () => {
    const ws = await workspaceTracker.create('t2-f17-05-')
    const harness = await createRayCordisHarness({
      workspace: ws,
      policy: { rules: buildPolicyRules(ws.workspace) },
      personalMemory: true,
    })
    activeHarnesses.push(harness)

    const handle = await harness.ctx.agents.create({
      sessionId: SessionId('f17-unsafe-split'),
      meta: { cwd: ws.workspace, agentPreset: 'standard' },
      agentOptions: { provider: 'mock', model: 'ray-fast' },
    })
    try {
      const s = handle.agent.session as unknown as { append(type: string, data: unknown, opts?: unknown): void }
      // Open turn without turn/end AND unclosed tool-call without tool/result
      s.append('turn/start', { turn: 1 })
      for (let i = 1; i <= 5; i += 1) {
        s.append(
          'user/message',
          createUserMessage({
            content: [{ type: 'text', text: `open turn user ${i}` }],
            source: { kind: 'user' },
          }),
          { surfaceOp: 'append' },
        )
        s.append(
          'assistant/message',
          {
            turn: 1,
            step: i,
            attemptId: `open-att-${i}`,
            revision: 1,
            message: createAssistantMessage({
              source: { provider: 'mock', model: 'ray-fast' },
              content: [{
                type: 'tool-call',
                id: ToolCallId(`unclosed-call-${i}`),
                name: 'echo_tool',
                arguments: '{}',
              }],
            }),
          },
          { surfaceOp: 'append' },
        )
      }

      const pruneRes = harness.personalMemory!.pruneEpisodicSession(handle.agent.session, {
        retainRecentNodes: 2,
        minPruneNodes: 4,
      })
      expect(pruneRes.pruned).toBe(false)
      expect(pruneRes.prunedNodeCount).toBe(0)
    } finally {
      await handle.dispose()
    }
  })
})

// ============================================================================
// Feature 18 Boundary / Negative / Integration Tests
// ============================================================================
describe('Tier 2 — F18: Semantic Auto-Recall & Taught Consumption Boundaries', () => {
  it('T2-F18-01: subagent, delegationDepth, and memory-extract-* blocked from episode_recall and ray:episodic-recall', async () => {
    const ws = await workspaceTracker.create('t2-f18-01-')
    const systemPromptPkg = await loadDshSystemPrompt<{
      renderContextSections: (assembled: unknown) => { name?: string; text: string }[]
    }>()

    const harness = await createRayCordisHarness({
      workspace: ws,
      policy: { rules: buildPolicyRules(ws.workspace) },
      personalMemory: true,
    })
    activeHarnesses.push(harness)

    const ownerHandle = await harness.ctx.agents.create({
      sessionId: SessionId('f18-owner-seed'),
      meta: { cwd: ws.workspace, agentPreset: 'standard' },
      agentOptions: { provider: 'mock', model: 'ray-fast' },
    })
    appendDirectTurn(
      ownerHandle.agent.session,
      1,
      'OWNER_PRIVATE_EPISODE_SECRET_888',
      '已归档 OWNER_PRIVATE_EPISODE_SECRET_888',
    )
    await ownerHandle.dispose()

    const subHandle = await harness.ctx.agents.create({
      sessionId: SessionId('subagent-recall-block'),
      meta: { cwd: ws.workspace, agentPreset: 'standard', origin: 'subagent' },
      agentOptions: { provider: 'mock', model: 'ray-fast' },
    })
    const delHandle = await harness.ctx.agents.create({
      sessionId: SessionId('delegated-recall-block'),
      meta: { cwd: ws.workspace, agentPreset: 'standard', delegationDepth: 1 },
      agentOptions: { provider: 'mock', model: 'ray-fast' },
    })
    const memExtractHandle = await harness.ctx.agents.create({
      sessionId: SessionId('memory-extract-1'),
      meta: { cwd: ws.workspace, agentPreset: 'standard' },
      agentOptions: { provider: 'mock', model: 'ray-fast' },
    })

    try {
      for (const blocked of [subHandle.agent, delHandle.agent, memExtractHandle.agent]) {
        const toolRes = await harness.ctx.tools.execute({
          calls: [{
            type: 'tool-call',
            id: ToolCallId(`block-${String(blocked.session.id)}`),
            name: 'episode_recall',
            arguments: JSON.stringify({ query: 'OWNER_PRIVATE_EPISODE_SECRET_888' }),
          }],
          agent: blocked,
          signal: new AbortController().signal,
        })
        expect(toolRes.results[0]?.result.isError).toBe(true)

        expect(() =>
          harness.personalMemory!.episodicRecall(blocked, { query: 'OWNER_PRIVATE_EPISODE_SECRET_888' }),
        ).toThrow()

        const assembled = await harness.ctx.systemPrompt.assemble({
          scope: blocked as never,
          agent: blocked,
        } as never)
        const promptText = systemPromptPkg.renderContextSections(assembled).map(s => s.text).join('\n')
        expect(promptText).not.toContain('OWNER_PRIVATE_EPISODE_SECRET_888')
        expect(harness.personalMemory!.episodicRuntime()!.isSessionEligible(blocked)).toBe(false)
      }
    } finally {
      await subHandle.dispose()
      await delHandle.dispose()
      await memExtractHandle.dispose()
    }
  })

  it('T2-F18-02: FTS5 / SQL injection special-character queries fail safely without SQLite error', async () => {
    const ws = await workspaceTracker.create('t2-f18-02-')
    const harness = await createRayCordisHarness({
      workspace: ws,
      policy: { rules: buildPolicyRules(ws.workspace) },
      personalMemory: true,
    })
    activeHarnesses.push(harness)

    const handle = await harness.ctx.agents.create({
      sessionId: SessionId('f18-sqli-1'),
      meta: { cwd: ws.workspace, agentPreset: 'standard' },
      agentOptions: { provider: 'mock', model: 'ray-fast' },
      setup: async (agentCtx, prepared) => {
        if (prepared !== undefined) {
          const unbind = harness.policy!.bindInitiator(prepared, 'external', 'lark/bot-1/tenant-a/ou_owner')
          agentCtx.effect(() => unbind)
        }
      },
    })
    try {
      appendDirectTurn(handle.agent.session, 1, '正常内容记录', '已记录')

      const evilQuery = '"unclosed OR 1=1; -- \' * ( ) [ ]'
      const res = harness.personalMemory!.episodicRecall(handle.agent, { query: evilQuery })
      expect(Array.isArray(res.episodes)).toBe(true)
      expect(Array.isArray(res.turns)).toBe(true)

      const sig = new AbortController().signal
      const toolSet = await harness.ctx.tools.resolve({
        agent: handle.agent,
        modelSelection: { provider: 'mock', model: 'ray-fast' } as never,
        signal: sig,
      })
      const toolRes = await harness.ctx.tools.execute({
        calls: [{
          type: 'tool-call',
          id: ToolCallId('fts-special-chars'),
          name: 'episode_recall',
          arguments: JSON.stringify({ query: evilQuery }),
        }],
        agent: handle.agent,
        toolSet,
        signal: sig,
      })
      expect(toolRes.results[0]?.result.isError).toBeFalsy()
    } finally {
      await handle.dispose()
    }
  })

  it('T2-F18-03: Corrupt JSONL lines in taught-memories.jsonl and reflections/taught.jsonl are skipped gracefully', async () => {
    const ws = await workspaceTracker.create('t2-f18-03-')
    const stateDir = join(ws.rayHome, 'state')
    const reflDir = join(ws.rayHome, 'reflections')
    mkdirSync(stateDir, { recursive: true })
    mkdirSync(reflDir, { recursive: true })

    writeFileSync(
      join(stateDir, 'taught-memories.jsonl'),
      [
        '{bad json line',
        JSON.stringify({
          id: 'tm-valid-1',
          kind: 'semantic',
          content: 'VALID_TAUGHT_MEM_CANARY 容错有效记忆',
          provenance: { origin: 'taught', teacherRayId: 'teacher-corrupt-test', teacherName: '老师甲' },
          createdAt: Date.now(),
        }),
        'not json at all',
      ].join('\n') + '\n',
      'utf8',
    )

    writeFileSync(
      join(reflDir, 'taught.jsonl'),
      [
        '{broken reflection json',
        JSON.stringify({
          reflectionId: 'tr-valid-1',
          cadence: 'weekly-review',
          summary: 'VALID_TAUGHT_REFL_CANARY 容错有效反思',
          teacherRayId: 'teacher-corrupt-test',
        }),
      ].join('\n') + '\n',
      'utf8',
    )

    const harness = await createRayCordisHarness({
      workspace: ws,
      policy: { rules: buildPolicyRules(ws.workspace) },
      personalMemory: true,
    })
    activeHarnesses.push(harness)

    const handle = await harness.ctx.agents.create({
      sessionId: SessionId('f18-corrupt-jsonl'),
      meta: { cwd: ws.workspace, agentPreset: 'standard' },
      agentOptions: { provider: 'mock', model: 'ray-fast' },
    })
    try {
      const memRecall = harness.personalMemory!.episodicRecall(handle.agent, { query: 'VALID_TAUGHT_MEM_CANARY' })
      expect(memRecall.turns.some(t => t.text.includes('VALID_TAUGHT_MEM_CANARY'))).toBe(true)

      const reflRecall = harness.personalMemory!.episodicRecall(handle.agent, { query: 'VALID_TAUGHT_REFL_CANARY' })
      expect(reflRecall.turns.some(t => t.text.includes('VALID_TAUGHT_REFL_CANARY'))).toBe(true)
    } finally {
      await handle.dispose()
    }
  })

  it('T2-F18-04: importTeachingPack rejects tampered SHA-256, path-traversal, and credential-bearing packs without partial write', async () => {
    const wsTeacher = await workspaceTracker.create('t2-f18-04-teacher-')
    const wsRecipient = await workspaceTracker.create('t2-f18-04-recipient-')
    const packDir = join(wsTeacher.artifactsDir, 'teach-pack-04-tamper')

    const teacherHarness = await createRayCordisHarness({
      workspace: wsTeacher,
      policy: { rules: buildPolicyRules(wsTeacher.workspace) },
      personalMemory: true,
    })
    activeHarnesses.push(teacherHarness)

    mkdirSync(join(wsTeacher.rayHome, 'state', 'personal-memory'), { recursive: true })
    const pmDb = new DatabaseSync(join(wsTeacher.rayHome, 'state', 'personal-memory', 'owner.sqlite'))
    try {
      pmDb.exec('CREATE TABLE IF NOT EXISTS memories (id TEXT PRIMARY KEY, content TEXT NOT NULL);')
      pmDb.prepare('INSERT INTO memories (id, content) VALUES (?, ?)').run('mem-t', 'ORIGINAL_SAFE_MEMORY')
    } finally {
      pmDb.close()
    }
    teacherHarness.policy!.raySelf!.exportTeachingPack(packDir)

    const recipientHarness = await createRayCordisHarness({
      workspace: wsRecipient,
      policy: { rules: buildPolicyRules(wsRecipient.workspace) },
      personalMemory: true,
    })
    activeHarnesses.push(recipientHarness)

    const taughtMemPath = join(wsRecipient.rayHome, 'state', 'taught-memories.jsonl')
    const taughtReflPath = join(wsRecipient.rayHome, 'reflections', 'taught.jsonl')
    const epDbPath = join(wsRecipient.rayHome, 'episodes', 'episodes.sqlite')
    const epDigestBefore = await sha256File(epDbPath)

    // 1) Tamper bytes in taught/memories.jsonl -> digest mismatch
    const memSrc = join(packDir, 'taught', 'memories.jsonl')
    const origMemBytes = readFileSync(memSrc)
    writeFileSync(memSrc, '{"id":"evil","content":"TAMPERED"}\n', 'utf8')
    await expect(recipientHarness.policy!.raySelf!.importTeachingPack(packDir)).rejects.toThrow('digest mismatch')
    expect(existsSync(taughtMemPath)).toBe(false)
    expect(existsSync(taughtReflPath)).toBe(false)
    expect(await sha256File(epDbPath)).toBe(epDigestBefore)

    // 2) Restore taught/memories.jsonl, then test path-traversal manifest entry -> unsafe/credential rejection
    writeFileSync(memSrc, origMemBytes)
    const manifestPath = join(packDir, 'teaching-pack.json')
    const baseManifest = JSON.parse(readFileSync(manifestPath, 'utf8')) as {
      files: Record<string, { sha256: string; bytes: number }>
    }
    const evilBytes = Buffer.from('{"evil":true}', 'utf8')
    const evilEntry = {
      sha256: createHash('sha256').update(evilBytes).digest('hex'),
      bytes: evilBytes.byteLength,
    }

    const traversalManifest = {
      ...baseManifest,
      files: {
        ...baseManifest.files,
        '../escape-secret.json': evilEntry,
      },
    }
    writeFileSync(manifestPath, JSON.stringify(traversalManifest, null, 2), 'utf8')
    await expect(recipientHarness.policy!.raySelf!.importTeachingPack(packDir)).rejects.toThrow(/unsafe|credential/i)
    expect(existsSync(taughtMemPath)).toBe(false)
    expect(await sha256File(epDbPath)).toBe(epDigestBefore)

    // 3) Credential-bearing manifest entry -> unsafe/credential rejection without partial write
    mkdirSync(join(packDir, 'credentials'), { recursive: true })
    writeFileSync(join(packDir, 'credentials', 'api-secret.pem'), evilBytes)
    const credManifest = {
      ...baseManifest,
      files: {
        ...baseManifest.files,
        'credentials/api-secret.pem': evilEntry,
      },
    }
    writeFileSync(manifestPath, JSON.stringify(credManifest, null, 2), 'utf8')
    await expect(recipientHarness.policy!.raySelf!.importTeachingPack(packDir)).rejects.toThrow(/unsafe|credential/i)
    expect(existsSync(taughtMemPath)).toBe(false)
    expect(await sha256File(epDbPath)).toBe(epDigestBefore)
  })

  it('T2-F18-05: BVA limit clamping (0 / 999) and cross-ray provenance preservation', async () => {
    const wsTeacher = await workspaceTracker.create('t2-f18-05-teacher-')
    const wsRecipient = await workspaceTracker.create('t2-f18-05-recipient-')
    const packDir = join(wsTeacher.artifactsDir, 'teach-pack-05-bva')

    const teacherHarness = await createRayCordisHarness({
      workspace: wsTeacher,
      policy: { rules: buildPolicyRules(wsTeacher.workspace) },
      personalMemory: true,
    })
    activeHarnesses.push(teacherHarness)
    const teacherRayId = teacherHarness.policy!.raySelf!.snapshot().selfModel.rayId

    mkdirSync(join(wsTeacher.rayHome, 'state', 'personal-memory'), { recursive: true })
    const pmDb = new DatabaseSync(join(wsTeacher.rayHome, 'state', 'personal-memory', 'owner.sqlite'))
    try {
      pmDb.exec('CREATE TABLE IF NOT EXISTS memories (id TEXT PRIMARY KEY, content TEXT NOT NULL);')
      pmDb.prepare('INSERT INTO memories (id, content) VALUES (?, ?)').run('mem-prov', 'PROVENANCE_CANARY_05')
    } finally {
      pmDb.close()
    }
    teacherHarness.policy!.raySelf!.exportTeachingPack(packDir)

    const recipientHarness = await createRayCordisHarness({
      workspace: wsRecipient,
      policy: { rules: buildPolicyRules(wsRecipient.workspace) },
      personalMemory: true,
    })
    activeHarnesses.push(recipientHarness)
    const recipientRayIdBefore = recipientHarness.policy!.raySelf!.snapshot().selfModel.rayId
    await recipientHarness.policy!.raySelf!.importTeachingPack(packDir)

    const handle = await recipientHarness.ctx.agents.create({
      sessionId: SessionId('f18-bva-clamp'),
      meta: { cwd: wsRecipient.workspace, agentPreset: 'standard' },
      agentOptions: { provider: 'mock', model: 'ray-fast' },
    })
    try {
      for (let i = 1; i <= 25; i += 1) {
        appendDirectTurn(
          handle.agent.session,
          i,
          `CLAMP_CANARY user ${i}`,
          `CLAMP_CANARY assistant ${i}`,
        )
      }

      const zeroClamp = recipientHarness.personalMemory!.episodicRecall(handle.agent, {
        query: 'CLAMP_CANARY',
        limit: 0,
      })
      expect(zeroClamp.turns).toHaveLength(1)

      const upperClamp = recipientHarness.personalMemory!.episodicRecall(handle.agent, {
        query: 'CLAMP_CANARY',
        limit: 999,
      })
      expect(upperClamp.turns.length).toBeGreaterThan(20)
      expect(upperClamp.turns.length).toBeLessThanOrEqual(40)

      const provRecall = recipientHarness.personalMemory!.episodicRecall(handle.agent, {
        query: 'PROVENANCE_CANARY_05',
      })
      expect(provRecall.episodes.some(ep => ep.channels.includes(`taught:${teacherRayId}`))).toBe(true)
      expect(recipientHarness.policy!.raySelf!.snapshot().selfModel.rayId).toBe(recipientRayIdBefore)
    } finally {
      await handle.dispose()
    }
  })
})
