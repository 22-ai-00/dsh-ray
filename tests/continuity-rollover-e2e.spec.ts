import { existsSync, readdirSync, readFileSync } from 'node:fs'
import { mkdtemp, rm } from 'node:fs/promises'
import { tmpdir } from 'node:os'
import { join } from 'node:path'
import { DatabaseSync } from 'node:sqlite'
import { Context } from '@deepseek-ai/cordis'
import Loader from '@deepseek-ai/cordis-plugin-loader'
import AgentLoop from '@deepseek-ai/dsh-agent-loop'
import { mountAgentLoopTestDependencies } from '@deepseek-ai/dsh-agent-loop-testkit'
import {
  LlmAdapter,
  ToolCallId,
  createAssistantMessage,
  createSystemMessage,
  createUserMessage,
  type GenerateOptions,
  type LlmModelInfo,
  type LlmResolvedModelInfo,
  type StreamChunk,
} from '@deepseek-ai/dsh-llm'
import { SessionId, type SessionEvent } from '@deepseek-ai/dsh-session'
import {
  AssistantDeliveryService,
  type DeliveryAdapter,
  type ExternalPrincipalKey,
  type InboundEnvelope,
  type OutboundIntent,
  type SessionContinuityConfig,
} from '@dsh-ray/assistant-delivery'
import { AssistantPolicyService, type PolicyRule } from '@dsh-ray/assistant-policy'
import { PersonalMemoryService } from '@dsh-ray/personal-memory'
import { afterEach, describe, expect, it, vi } from 'vitest'
import {
  createRayCordisHarness,
  hasToolResult,
  type RayCordisHarness,
} from './e2e-ray/helpers/cordis-ray-harness.ts'
import { createRayWorkspaceTracker } from './e2e-ray/helpers/workspace.ts'

interface OwnerConsoleServiceLike {
  assistantChatContext(): Promise<{
    protocol: string
    workspace: string
    activeSessionId: string | null
    knownSessionIds: readonly string[]
  }>
}

const OWNER_PRINCIPAL: ExternalPrincipalKey = {
  channel: 'lark',
  account: 'bot-1',
  tenant: 'tenant-a',
  user: 'ou_owner',
}

const OWNER_CONVERSATION = {
  channel: 'lark',
  account: 'bot-1',
  tenant: 'tenant-a',
  kind: 'dm' as const,
  chat: 'oc_owner_continuity',
}

function makeInbound(eventId: string, text: string, kind: 'text' | 'command' = 'text'): InboundEnvelope {
  return {
    channel: 'lark',
    account: 'bot-1',
    eventId,
    occurredAt: Date.now(),
    principal: OWNER_PRINCIPAL,
    conversation: OWNER_CONVERSATION,
    kind,
    text,
  }
}

function ownerRules(workspace: string): PolicyRule[] {
  return [
    {
      id: 'local-pair',
      effect: 'allow',
      subject: { kind: 'external', id: 'local:test' },
      actions: ['pair.issue'],
      resource: { kind: 'message', id: 'pairing' },
      context: { initiators: ['foreground'] },
    },
    {
      id: 'owner-ingest',
      effect: 'allow',
      subject: { kind: 'external', id: 'lark/bot-1/tenant-a/ou_owner' },
      actions: ['pair.confirm', 'ingest'],
      resource: { kind: 'message', id: '*' },
      context: { initiators: ['external'] },
    },
    {
      id: 'owner-reply',
      effect: 'allow',
      subject: { kind: 'agent', id: 'standard', workspace, principal: 'lark/bot-1/tenant-a/ou_owner' },
      actions: ['reply'],
      resource: { kind: 'message', id: '*' },
      context: { initiators: ['external'] },
    },
    {
      id: 'owner-tools',
      effect: 'allow',
      subject: { kind: 'agent', id: 'standard', workspace, principal: 'lark/bot-1/tenant-a/ou_owner' },
      actions: ['execute'],
      resource: { kind: 'tool', id: '*' },
      context: { initiators: ['external'] },
    },
  ]
}

async function driveDelivery(delivery: AssistantDeliveryService): Promise<void> {
  await delivery.tick()
  await delivery.whenIdle()
  await delivery.tick()
  await delivery.whenIdle()
}

function readActiveSessionId(deliveryDbPath: string): string {
  const db = new DatabaseSync(deliveryDbPath, { readOnly: true })
  try {
    const row = db
      .prepare("SELECT session_id FROM conversation_bindings WHERE status = 'active' LIMIT 1")
      .get() as { session_id: string } | undefined
    return row?.session_id ?? ''
  } finally {
    db.close()
  }
}

describe('Cross-plugin silent continuity rollover E2E (Delivery + PersonalMemory + Policy + OwnerConsole)', () => {
  const tracker = createRayWorkspaceTracker()
  const activeHarnesses: RayCordisHarness[] = []

  afterEach(async () => {
    for (const h of activeHarnesses.splice(0).reverse()) {
      await h.ctx.fiber.dispose()
    }
    await tracker.cleanupAll()
  })

  it('silently rolls over g1 -> g2 -> g3 with real PersonalMemory episodic archival, verbatim recent handoff, episode_recall of older g1 turns, and zero re-archival of continuity-handoff', async () => {
    const ws = await tracker.create('continuity-e2e-')
    const requests: GenerateOptions[] = []
    let recallToolResultText = ''

    const streamHandler = async function* (options: GenerateOptions): AsyncIterable<StreamChunk> {
      requests.push(options)
      const allText = JSON.stringify(options.messages)
      if (allText.includes('ASK_RECALL_G1_EARLY') && !hasToolResult(options.messages, 'episode_recall')) {
        const args = JSON.stringify({ query: 'G1_EARLY_ARCHIVE_1999' })
        const callId = ToolCallId('call-recall-g1')
        yield { type: 'block-start', index: 0, blockType: 'tool-call' }
        yield { type: 'tool-call-delta', index: 0, id: callId, name: 'episode_recall', argumentsDelta: args }
        yield {
          type: 'block-end',
          index: 0,
          block: {
            type: 'tool-call',
            id: callId,
            name: 'episode_recall',
            arguments: args,
          },
        }
        yield { type: 'finish', reason: { kind: 'tool-calls' } }
        return
      }
      if (hasToolResult(options.messages, 'episode_recall')) {
        for (const msg of options.messages) {
          if (msg.role !== 'tool') continue
          for (const part of msg.content) {
            if (part.type === 'text') recallToolResultText += part.text
          }
        }
      }
      const reply = allText.includes('ASK_RECALL_G1_EARLY')
        ? 'RECALL_COMPLETED_ON_G2'
        : `ACK_${requests.length}`
      yield { type: 'block-start', index: 0, blockType: 'text' }
      yield { type: 'text-delta', index: 0, text: reply }
      yield { type: 'block-end', index: 0, block: { type: 'text', text: reply } }
      yield { type: 'finish', reason: { kind: 'stop' } }
    }

    const harness = await createRayCordisHarness({
      workspace: ws,
      llmStream: streamHandler,
      approvalPolicy: 'never',
      policy: {
        toolDefaultEffect: 'allow',
        rules: ownerRules(ws.workspace),
      },
      delivery: {
        ownerRoutes: [],
        sessionContinuity: {
          enabled: true,
          maxEvents: 10_000,
          maxBytes: 100 * 1024 * 1024,
          maxPersistedBytes: 100 * 1024 * 1024,
        },
      },
      personalMemory: true,
      ownerConsole: true,
    })
    activeHarnesses.push(harness)
    harness.ctx.on('approval/request', async () => 'allowed-once', { prepend: true })

    const delivery = harness.delivery!
    const ch = delivery.issuePairing('test', OWNER_PRINCIPAL)
    delivery.confirmPairing({ challengeId: ch.challenge.id, principal: OWNER_PRINCIPAL, code: ch.code })

    // 1. Complete 3 turns in g1 (early unique secret + middle + recent handoff canary).
    await delivery.acceptInbound(makeInbound('ev-g1-1', '请记住早期历史暗号 G1_EARLY_ARCHIVE_1999'))
    await driveDelivery(delivery)
    await delivery.acceptInbound(makeInbound('ev-g1-2', '中间轮次消息 MIDDLE_EXCHANGE_2025'))
    await driveDelivery(delivery)
    await delivery.acceptInbound(makeInbound('ev-g1-3', '刚刚讨论的最新计划 G1_RECENT_HANDOFF_2026'))
    await driveDelivery(delivery)

    const deliveryDbPath = join(ws.stateDir, 'delivery.sqlite')
    const g1Sid = readActiveSessionId(deliveryDbPath)
    expect(g1Sid).toContain('-g1')
    const sendsBeforeRollover = harness.sends.length

    // 2. Trigger silent continuity rollover g1 -> g2 (bounded handoff keeps recent exchange, older archived in episodes.sqlite).
    const rollover1 = await delivery.rolloverBindingForContinuity(OWNER_CONVERSATION, {
      force: true,
      reason: 'post-turn',
    })
    expect(rollover1.rolledOver).toBe(true)
    expect(rollover1.previousSessionId).toBe(g1Sid)
    expect(rollover1.nextGeneration).toBe(2)
    expect(rollover1.handoffTurnCount).toBeGreaterThanOrEqual(2)
    // Zero user-facing reset notices emitted!
    expect(harness.sends.length).toBe(sendsBeforeRollover)

    const g2Sid = readActiveSessionId(deliveryDbPath)
    expect(g2Sid).toBe(rollover1.nextSessionId)
    expect(g2Sid).not.toBe(g1Sid)

    // OwnerConsole activeSessionId automatically converged via assistant-delivery/canonical-session-updated.
    const consoleSvc = harness.ownerConsole as unknown as OwnerConsoleServiceLike
    const chatCtx = await consoleSvc.assistantChatContext()
    expect(chatCtx.activeSessionId).toBe(g2Sid)

    // 3. Execute a turn on g2 that needs BOTH recent verbatim continuity AND episode_recall of g1 early turn.
    await delivery.acceptInbound(makeInbound('ev-g2-1', 'ASK_RECALL_G1_EARLY'))
    await driveDelivery(delivery)

    const g2FirstRequest = requests.find(r => JSON.stringify(r.messages).includes('ASK_RECALL_G1_EARLY'))
    expect(g2FirstRequest).toBeDefined()
    const g2PromptJson = JSON.stringify(g2FirstRequest!.messages)
    expect(g2PromptJson).toContain('G1_RECENT_HANDOFF_2026')
    expect(recallToolResultText).toContain('G1_EARLY_ARCHIVE_1999')
    expect(harness.sends.at(-1)?.text).toContain('RECALL_COMPLETED_ON_G2')

    // 4. Roll over g2 -> g3 and verify continuity-handoff was NEVER re-archived as a fake human turn.
    const rollover2 = await delivery.rolloverBindingForContinuity(OWNER_CONVERSATION, {
      force: true,
      reason: 'post-turn',
    })
    expect(rollover2.rolledOver).toBe(true)
    expect(rollover2.nextGeneration).toBe(3)
    expect(harness.ctx.agents.get(SessionId(g2Sid))).toBeUndefined()

    const episodesDbPath = join(ws.rayHome, 'episodes', 'episodes.sqlite')
    expect(existsSync(episodesDbPath)).toBe(true)
    const epDb = new DatabaseSync(episodesDbPath, { readOnly: true })
    try {
      const fakeHandoffs = epDb
        .prepare("SELECT turn_id, text FROM ray_episode_turns WHERE text LIKE '%连续生命流上下文衔接%'")
        .all()
      expect(fakeHandoffs).toEqual([])
      const earlyRows = epDb
        .prepare("SELECT session_id, text FROM ray_episode_turns WHERE text LIKE '%G1_EARLY_ARCHIVE_1999%'")
        .all()
      expect(earlyRows.length).toBeGreaterThanOrEqual(1)
    } finally {
      epDb.close()
    }

    const turnsFile = join(ws.rayHome, 'life-stream', 'turns.jsonl')
    expect(existsSync(turnsFile)).toBe(true)
    const turnsRaw = readFileSync(turnsFile, 'utf8')
    expect(turnsRaw).toContain('G1_EARLY_ARCHIVE_1999')
    expect(turnsRaw).toContain('G1_RECENT_HANDOFF_2026')
    expect(turnsRaw).not.toContain('连续生命流上下文衔接')
  })

  it('delivers continuity handoff cleanly on a real Web-originated first turn after rollover and survives restart on real Zstd JSONL persistence', async () => {
    const root = await mkdtemp(join(tmpdir(), 'continuity-web-first-zstd-'))
    const localContexts: Context[] = []
    try {
      const workspace = join(root, 'workspace')
      const rayHome = join(root, 'ray-home')
      const sessionsRoot = join(root, 'sessions')
      const webPrincipal: ExternalPrincipalKey = {
        channel: 'web',
        account: 'web-owner',
        tenant: 'local',
        user: 'owner-web',
      }
      const requests: GenerateOptions[] = []

      class RealJsonlTestLlm extends LlmAdapter {
        override providerInfo(provider: string) {
          return { id: provider, name: 'Continuity Zstd Provider' }
        }
        override listModels(provider: string): Promise<readonly LlmModelInfo[]> {
          return Promise.resolve([{ provider, id: 'delivery-model', name: 'Delivery Model' }])
        }
        override resolveModel(provider: string, model: string): Promise<LlmResolvedModelInfo> {
          return Promise.resolve({ provider, id: model, name: model })
        }
        override stream(options: GenerateOptions): AsyncIterable<StreamChunk> {
          requests.push(options)
          const reply = `zstd_reply_${requests.length}`
          return (async function* () {
            yield { type: 'block-start', index: 0, blockType: 'text' }
            yield { type: 'text-delta', index: 0, text: reply }
            yield { type: 'block-end', index: 0, block: { type: 'text', text: reply } }
            yield { type: 'finish', reason: { kind: 'stop' } }
          })()
        }
      }

      const mountRealHost = async (sessionContinuity: SessionContinuityConfig) => {
        const ctx = new Context()
        localContexts.push(ctx)
        await mountAgentLoopTestDependencies(ctx, {
          systemPrompt: { personaPrefix: 'Ray continuous assistant' },
          tools: { mode: 'native' },
        })
        await ctx.plugin(Loader, { baseUrl: import.meta.url })
        await ctx.loader.create({
          name: '@deepseek-ai/dsh-session-persistence-jsonl',
          config: { root: sessionsRoot, compression: 'zstd' },
        })
        await ctx.loader.await()
        ctx.provide('agentPresets' as never, {
          resolve: async (id?: string) => ({ id: id ?? 'standard' }),
          mount: async (_agentCtx: Context, id?: string) => ({ id: id ?? 'standard' }),
          presetForSession: () => 'standard',
          select: async () => {},
        } as never)
        ctx.llm.registerAdapter(['mock'], new RealJsonlTestLlm())
        await ctx.plugin(AssistantPolicyService, {
          databasePath: join(root, 'policy.sqlite'),
          rayHome,
          toolDefaultEffect: 'allow',
          rules: [
            ...ownerRules(workspace),
            {
              id: 'web-ingest',
              effect: 'allow',
              subject: { kind: 'external', id: 'web/web-owner/local/owner-web' },
              actions: ['pair.confirm', 'ingest'],
              resource: { kind: 'message', id: '*' },
              context: { initiators: ['external'] },
            },
            {
              id: 'web-reply',
              effect: 'allow',
              subject: { kind: 'agent', id: 'standard', workspace, principal: 'web/web-owner/local/owner-web' },
              actions: ['reply'],
              resource: { kind: 'message', id: '*' },
              context: { initiators: ['external'] },
            },
          ],
          budgets: [],
          autoReview: { enabled: false },
          proposalMaintenanceIntervalMs: 0,
        })
        await ctx.assistantPolicy.raySelf!.whenReady()
        await ctx.plugin(PersonalMemoryService, {
          databasePath: join(root, 'memory.sqlite'),
          approvalMode: 'delivery-or-headless',
        })
        await ctx.plugin(AssistantDeliveryService, {
          databasePath: join(root, 'delivery.sqlite'),
          spoolPath: join(root, 'spool'),
          defaultWorkspace: workspace,
          defaultAgentPreset: 'standard',
          agentProvider: 'mock',
          agentModel: 'delivery-model',
          schedulerEnabled: false,
          tickIntervalMs: 100,
          leaseMs: 5_000,
          sessionContinuity,
        })
        await ctx.plugin(AgentLoop, { agents: [] })
        const sends: OutboundIntent[] = []
        const adapter: DeliveryAdapter = {
          channel: 'lark',
          account: 'bot-1',
          capabilities: { reconcileUnknownSend: false, receipts: [], formats: ['plain', 'markdown'] },
          start: async () => {},
          async send(intent) {
            sends.push(intent)
            return { outcome: 'accepted', providerMessageId: `msg-${sends.length}` }
          },
          async progress() {},
        }
        await ctx.assistantDelivery.registerAdapter(adapter)
        return { ctx, delivery: ctx.assistantDelivery, sends }
      }

      const h1 = await mountRealHost({
        enabled: true,
        maxEvents: 10_000,
        maxBytes: 100 * 1024 * 1024,
        maxPersistedBytes: 100 * 1024 * 1024,
      })
      const ch = h1.delivery.issuePairing('test', OWNER_PRINCIPAL)
      h1.delivery.confirmPairing({ challengeId: ch.challenge.id, principal: OWNER_PRINCIPAL, code: ch.code })
      const store1 = (h1.delivery as unknown as {
        deliveryStore: {
          issuePairing: (p: ExternalPrincipalKey, opts: { ttlMs: number; maxAttempts: number }) => { challenge: { id: string }; code: string }
          confirmPairing: (req: { challengeId: string; principal: ExternalPrincipalKey; code: string }) => { version: number }
          linkPrincipal: (req: { owner: ExternalPrincipalKey; linked: ExternalPrincipalKey; expectedLinkedVersion: number }) => unknown
          getSessionContinuityHandoff: (sid: string) => unknown
        }
      }).deliveryStore
      const webIssue = store1.issuePairing(webPrincipal, { ttlMs: 60_000, maxAttempts: 3 })
      const webRec = store1.confirmPairing({ challengeId: webIssue.challenge.id, principal: webPrincipal, code: webIssue.code })
      store1.linkPrincipal({ owner: OWNER_PRINCIPAL, linked: webPrincipal, expectedLinkedVersion: webRec.version })

      // 1. Seed g1 via Lark, then silently roll over g1 -> g2.
      await h1.delivery.acceptInbound(makeInbound('ev-web-first-g1', 'LARK_G1_MEMORY_CANARY_WEB_HANDOFF'))
      await driveDelivery(h1.delivery)
      const rolled = await h1.delivery.rolloverBindingForContinuity(OWNER_CONVERSATION, {
        force: true,
        reason: 'post-turn',
      })
      expect(rolled.rolledOver).toBe(true)
      const g2Sid = rolled.nextSessionId!
      expect(store1.getSessionContinuityHandoff(g2Sid)).toBeDefined()

      // 2. Send the VERY FIRST turn on g2 from NativeWebOwner (Web)!
      let webAccess: ReturnType<AssistantDeliveryService['bindNativeWebOwner']> | undefined
      const webFiber = h1.ctx.plugin({
        name: 'e2e-web-first-turn',
        inject: ['assistantDelivery', 'agents', 'sessions', 'llm'],
        apply(wCtx) {
          webAccess = wCtx.assistantDelivery.bindNativeWebOwner(wCtx, {
            principal: webPrincipal,
            workspace,
            preset: 'standard',
          })
        },
      })
      await webFiber
      const webHandle = await webAccess!.resume({
        resumeSessionId: SessionId(g2Sid),
        agentOptions: { provider: 'mock', model: 'delivery-model' },
      })
      const webContent = [{ type: 'text' as const, text: 'WEB_FIRST_TURN_PROMPT' }]
      await webAccess!.prompt(
        {
          sessionId: g2Sid,
          requestId: 'web-req-first-after-rollover',
          text: 'WEB_FIRST_TURN_PROMPT',
          content: webContent,
        },
        async () => {
          webHandle.agent.followup(createUserMessage({
            content: webContent,
            source: { kind: 'user', rpcId: 'web-req-first-after-rollover' as never },
          }))
          return true
        },
        new AbortController().signal,
      )
      // Wait for Web turn to finish on g2.
      const deadline = Date.now() + 10_000
      while (Date.now() < deadline) {
        if (webHandle.agent.status === 'idle' && webHandle.agent.session.snapshotEvents().some(e => e.type === 'turn/end')) {
          break
        }
        await new Promise(resolve => setTimeout(resolve, 25))
      }
      if (h1.ctx.sessions.get(SessionId(g2Sid)) !== undefined) {
        await h1.ctx.sessions.flush(webHandle.agent.session)
      }
      await webHandle.dispose()
      await h1.ctx.sessionPersistence.flush()
      await webFiber.dispose()
      await h1.delivery.whenIdle()

      // Verify Web Turn 1 received the verbatim g1 continuity handoff AND cleared the SQLite row after flush!
      const webReq = requests.find(r => JSON.stringify(r.messages).includes('WEB_FIRST_TURN_PROMPT'))
      expect(webReq).toBeDefined()
      expect(JSON.stringify(webReq!.messages)).toContain('LARK_G1_MEMORY_CANARY_WEB_HANDOFF')
      expect(store1.getSessionContinuityHandoff(g2Sid)).toBeUndefined()
      await h1.ctx.fiber.dispose()

      // 3. Restart fresh Host from real Zstd JSONL on disk and run a Lark Turn 2 on g2 (zero corruption, zero duplication!).
      const h2 = await mountRealHost({
        enabled: true,
        maxEvents: 10_000,
        maxBytes: 100 * 1024 * 1024,
        maxPersistedBytes: 100 * 1024 * 1024,
      })
      await h2.delivery.acceptInbound(makeInbound('ev-web-first-g2-lark', 'LARK_TURN2_AFTER_WEB_FIRST'))
      await driveDelivery(h2.delivery)
      expect(h2.sends).toHaveLength(1)
      expect(h2.sends[0]!.text).toContain('zstd_reply_')

      // Verify persisted g2 .jsonl.zst log has system/message first and exactly ONE continuity-handoff event!
      const persistedG2 = await h2.ctx.sessionPersistence.open(SessionId(g2Sid), 'read')
      try {
        const readRes = await persistedG2.read(0, undefined)
        const handoffEvents = readRes.events.filter(
          e => e.type === 'user/message'
            && (e.data as { source?: { kind?: unknown; form?: unknown } }).source?.kind === 'ray-episodic'
            && (e.data as { source?: { form?: unknown } }).source?.form === 'continuity-handoff',
        )
        expect(handoffEvents).toHaveLength(1)
        const firstSurface = readRes.events.find(e => e.type === 'system/message' || e.type === 'user/message')
        expect(firstSurface?.type).toBe('system/message')
      } finally {
        await persistedG2.close()
      }
      await h2.ctx.fiber.dispose()
    } finally {
      for (const c of localContexts.reverse()) {
        await c.fiber.dispose().catch(() => {})
      }
      await rm(root, { recursive: true, force: true })
    }
  })

  it('cold-rolls over a real Zstd-compressed multi-thousand-event .jsonl.zst session on startup sweep in one read and never re-opens it on later restarts', async () => {
    const root = await mkdtemp(join(tmpdir(), 'continuity-cold-zstd-large-'))
    const localContexts: Context[] = []
    try {
      const workspace = join(root, 'workspace')
      const rayHome = join(root, 'ray-home')
      const sessionsRoot = join(root, 'sessions')
      const requests: GenerateOptions[] = []
      let recalledEarlyText = ''

      class ColdZstdLlm extends LlmAdapter {
        override providerInfo(provider: string) {
          return { id: provider, name: 'Cold Zstd Provider' }
        }
        override listModels(provider: string): Promise<readonly LlmModelInfo[]> {
          return Promise.resolve([{ provider, id: 'delivery-model', name: 'Delivery Model' }])
        }
        override resolveModel(provider: string, model: string): Promise<LlmResolvedModelInfo> {
          return Promise.resolve({ provider, id: model, name: model })
        }
        override stream(options: GenerateOptions): AsyncIterable<StreamChunk> {
          requests.push(options)
          const allText = JSON.stringify(options.messages)
          return (async function* () {
            if (allText.includes('VERIFY_ZSTD_EARLY_RECALL') && !hasToolResult(options.messages, 'episode_recall')) {
              const callId = ToolCallId('call-zstd-recall-1')
              const args = JSON.stringify({ query: 'ZSTD_TURN_0001_UNIQUE_CANARY' })
              yield { type: 'block-start', index: 0, blockType: 'tool-call' }
              yield { type: 'tool-call-delta', index: 0, id: callId, name: 'episode_recall', argumentsDelta: args }
              yield { type: 'block-end', index: 0, block: { type: 'tool-call', id: callId, name: 'episode_recall', arguments: args } }
              yield { type: 'finish', reason: { kind: 'tool-calls' } }
              return
            }
            if (hasToolResult(options.messages, 'episode_recall')) {
              for (const msg of options.messages) {
                if (msg.role !== 'tool') continue
                for (const part of msg.content) {
                  if (part.type === 'text') recalledEarlyText += part.text
                }
              }
            }
            const reply = `zstd_cold_ok_${requests.length}`
            yield { type: 'block-start', index: 0, blockType: 'text' }
            yield { type: 'text-delta', index: 0, text: reply }
            yield { type: 'block-end', index: 0, block: { type: 'text', text: reply } }
            yield { type: 'finish', reason: { kind: 'stop' } }
          })()
        }
      }

      const mountHost = async (sessionContinuity: SessionContinuityConfig) => {
        const ctx = new Context()
        localContexts.push(ctx)
        await mountAgentLoopTestDependencies(ctx, {
          systemPrompt: { personaPrefix: 'Ray continuous assistant' },
          tools: { mode: 'native' },
        })
        await ctx.plugin(Loader, { baseUrl: import.meta.url })
        await ctx.loader.create({
          name: '@deepseek-ai/dsh-session-persistence-jsonl',
          config: { root: sessionsRoot, compression: 'zstd' },
        })
        await ctx.loader.await()
        ctx.provide('agentPresets' as never, {
          resolve: async (id?: string) => ({ id: id ?? 'standard' }),
          mount: async (_agentCtx: Context, id?: string) => ({ id: id ?? 'standard' }),
          presetForSession: () => 'standard',
          select: async () => {},
        } as never)
        ctx.llm.registerAdapter(['mock'], new ColdZstdLlm())
        ctx.on('approval/request', async () => 'allowed-once', { prepend: true })
        await ctx.plugin(AssistantPolicyService, {
          databasePath: join(root, 'policy.sqlite'),
          rayHome,
          toolDefaultEffect: 'allow',
          rules: ownerRules(workspace),
          budgets: [],
          autoReview: { enabled: false },
          proposalMaintenanceIntervalMs: 0,
        })
        await ctx.assistantPolicy.raySelf!.whenReady()
        await ctx.plugin(PersonalMemoryService, {
          databasePath: join(root, 'memory.sqlite'),
          approvalMode: 'delivery-or-headless',
        })
        await ctx.plugin(AssistantDeliveryService, {
          databasePath: join(root, 'delivery.sqlite'),
          spoolPath: join(root, 'spool'),
          defaultWorkspace: workspace,
          defaultAgentPreset: 'standard',
          agentProvider: 'mock',
          agentModel: 'delivery-model',
          schedulerEnabled: false,
          tickIntervalMs: 100,
          leaseMs: 5_000,
          sessionContinuity,
        })
        await ctx.plugin(AgentLoop, { agents: [] })
        const sends: OutboundIntent[] = []
        await ctx.assistantDelivery.registerAdapter({
          channel: 'lark',
          account: 'bot-1',
          capabilities: { reconcileUnknownSend: false, receipts: [], formats: ['plain', 'markdown'] },
          start: async () => {},
          async send(intent) {
            sends.push(intent)
            return { outcome: 'accepted', providerMessageId: `msg-${sends.length}` }
          },
          async progress() {},
        })
        return { ctx, delivery: ctx.assistantDelivery, sends }
      }

      // 1. Seed a real owner binding g1 and write 1,600+ real DSH v4 events into its Zstd .jsonl.zst file!
      const h1 = await mountHost({
        enabled: false,
        maxEvents: 10_000,
        maxBytes: 100 * 1024 * 1024,
        maxPersistedBytes: 100 * 1024 * 1024,
      })
      const ch = h1.delivery.issuePairing('test', OWNER_PRINCIPAL)
      h1.delivery.confirmPairing({ challengeId: ch.challenge.id, principal: OWNER_PRINCIPAL, code: ch.code })
      await h1.delivery.acceptInbound(makeInbound('ev-zstd-seed', 'ZSTD_TURN_0001_UNIQUE_CANARY'))
      await driveDelivery(h1.delivery)
      const g1Sid = readActiveSessionId(join(root, 'delivery.sqlite'))
      expect(g1Sid).toContain('-g1')

      // Append 320 additional completed turns (320 * 6 = 1,920 events -> > 1,500 default maxEvents!) directly to g1's real Zstd log.
      const writeHandle = await h1.ctx.sessionPersistence.open(SessionId(g1Sid), 'write')
      try {
        const existing = await writeHandle.read(0, undefined)
        let seq = existing.events.length
        let time = Date.now() + 1_000
        const batch: SessionEvent[] = []
        if (existing.events.length === 0) {
          batch.push({
            seq: seq++,
            time: time++,
            type: 'system/message',
            surfaceOp: 'append',
            data: { turn: 1, step: 1, message: createSystemMessage('Ray') },
          } as unknown as SessionEvent)
        }
        for (let turn = 2; turn <= 321; turn += 1) {
          const userText = turn === 321
            ? 'ZSTD_TURN_0321_LATEST_HANDOFF_CANARY'
            : `ZSTD_HISTORICAL_TURN_${String(turn).padStart(4, '0')} ${'x'.repeat(256)}`
          const assistantText = turn === 321
            ? 'ZSTD_REPLY_0321_LATEST_HANDOFF_CANARY'
            : `ZSTD_REPLY_${String(turn).padStart(4, '0')} ok`
          batch.push(
            { seq: seq++, time: time++, type: 'turn/start', data: { turn } } as unknown as SessionEvent,
            { seq: seq++, time: time++, type: 'step/start', data: { turn, step: 1 } } as unknown as SessionEvent,
            {
              seq: seq++,
              time: time++,
              type: 'user/message',
              surfaceOp: 'append',
              data: createUserMessage({
                content: [{ type: 'text', text: userText }],
                source: { kind: 'delivery', channel: 'lark', account: 'bot-1', eventId: `ev-synth-${turn}` } as never,
              }),
            } as unknown as SessionEvent,
            {
              seq: seq++,
              time: time++,
              type: 'assistant/message',
              surfaceOp: 'append',
              data: {
                turn,
                step: 1,
                message: createAssistantMessage({
                  content: [{ type: 'text', text: assistantText }],
                  source: { provider: 'mock', model: 'delivery-model' },
                }),
              },
            } as unknown as SessionEvent,
            { seq: seq++, time: time++, type: 'step/end', data: { turn, step: 1 } } as unknown as SessionEvent,
            { seq: seq++, time: time++, type: 'turn/end', data: { turn, reason: { kind: 'completed' } } } as unknown as SessionEvent,
          )
        }
        await writeHandle.append(batch)
        await writeHandle.flush()
      } finally {
        await writeHandle.close()
      }
      await h1.ctx.fiber.dispose()

      // Verify a real .jsonl.zst artifact exists on disk!
      const walkFiles = (dir: string): string[] => {
        const out: string[] = []
        for (const entry of readdirSync(dir, { withFileTypes: true })) {
          const full = join(dir, entry.name)
          if (entry.isDirectory()) out.push(...walkFiles(full))
          else out.push(full)
        }
        return out
      }
      expect(walkFiles(sessionsRoot).some(f => f.endsWith('.jsonl.zstd'))).toBe(true)

      // 2. Restart with production default 1,500 event / 8 MiB / 2 MiB thresholds & spy on persistence.open!
      const h2 = await mountHost({
        enabled: true,
        maxEvents: 1_500,
        maxBytes: 8 * 1024 * 1024,
        maxPersistedBytes: 2 * 1024 * 1024,
      })
      const openSpy2 = vi.spyOn(h2.ctx.sessionPersistence, 'open')
      const statSnap = await h2.ctx.sessionPersistence.stat(SessionId(g1Sid))
      expect(statSnap?.sizeBytes).toBeGreaterThan(4 * 1024)
      expect(statSnap?.sizeBytes).toBeLessThan(64 * 1024)
      const outcomes = await h2.delivery.sweepSessionContinuity()
      expect(outcomes).toHaveLength(1)
      expect(outcomes[0]?.rolledOver).toBe(true)
      expect(outcomes[0]?.previousSessionId).toBe(g1Sid)
      expect(outcomes[0]?.nextGeneration).toBe(2)
      expect(h2.sends).toHaveLength(0)

      // Cold Zstd log was opened for read AT MOST ONCE during startup sweep!
      const g1ReadOpens2 = openSpy2.mock.calls.filter(c => String(c[0]) === g1Sid && c[1] === 'read')
      expect(g1ReadOpens2.length).toBeLessThanOrEqual(1)

      // Turn 1 on g2 receives verbatim recent g1 exchange AND can episode_recall Turn 1 from g1!
      await h2.delivery.acceptInbound(makeInbound('ev-zstd-g2-recall', 'VERIFY_ZSTD_EARLY_RECALL'))
      await driveDelivery(h2.delivery)
      const g2Req = requests.find(r => JSON.stringify(r.messages).includes('VERIFY_ZSTD_EARLY_RECALL'))
      expect(g2Req).toBeDefined()
      expect(JSON.stringify(g2Req!.messages)).toContain('ZSTD_TURN_0321_LATEST_HANDOFF_CANARY')
      expect(recalledEarlyText).toContain('ZSTD_TURN_0001_UNIQUE_CANARY')
      await h2.ctx.fiber.dispose()

      // 3. Restart a third time -> g1 is durably marked archived in episodes.sqlite -> ZERO read opens!
      const h3 = await mountHost({
        enabled: true,
        maxEvents: 1_500,
        maxBytes: 8 * 1024 * 1024,
        maxPersistedBytes: 2 * 1024 * 1024,
      })
      const openSpy3 = vi.spyOn(h3.ctx.sessionPersistence, 'open')
      await h3.delivery.convergeOwnerSessions()
      await h3.delivery.sweepSessionContinuity()
      const g1ReadOpens3 = openSpy3.mock.calls.filter(c => String(c[0]) === g1Sid && c[1] === 'read')
      expect(g1ReadOpens3).toHaveLength(0)
      await h3.ctx.fiber.dispose()
    } finally {
      for (const c of localContexts.reverse()) {
        await c.fiber.dispose().catch(() => {})
      }
      await rm(root, { recursive: true, force: true })
    }
  }, 30_000)
})
