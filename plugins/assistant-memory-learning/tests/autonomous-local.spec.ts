import { mkdir, mkdtemp, realpath, rm } from 'node:fs/promises'
import { tmpdir } from 'node:os'
import { join } from 'node:path'
import { DatabaseSync } from 'node:sqlite'
import { Context } from '@deepseek-ai/cordis'
import AgentLoop from '@deepseek-ai/dsh-agent-loop'
import { MemorySessionDataService, mountAgentLoopTestDependencies } from '@deepseek-ai/dsh-agent-loop-testkit'
import { createUserMessage, LlmAdapter, ReasoningEffortId, type GenerateOptions, type StreamChunk } from '@deepseek-ai/dsh-llm'
import { SessionId, SessionLogOffset, SESSION_FORMAT_VERSION } from '@deepseek-ai/dsh-session'
import { Session } from '@deepseek-ai/dsh-session-store'
import { AssistantAutomationsService } from '@dsh-ray/assistant-automations'
import { AssistantDeliveryService, externalPrincipalId, ownerRouteAuthorityHash } from '@dsh-ray/assistant-delivery'
import { AssistantEvaluationService, EvaluationStore } from '@dsh-ray/assistant-evaluation'
import { AssistantPolicyService } from '@dsh-ray/assistant-policy'
import { PersonalMemoryService } from '@dsh-ray/personal-memory'
import { afterEach, describe, expect, test, vi } from 'vitest'
import { DeliveryStore } from '../../assistant-delivery/lib/store.js'
import plugin, { AssistantMemoryLearningService } from '../src/index.ts'

const cleanups: (() => Promise<void>)[] = []
afterEach(async () => {
  vi.restoreAllMocks()
  for (const cleanup of cleanups.splice(0).reverse()) await cleanup()
})

class ScriptedAdapter extends LlmAdapter {
  requests: GenerateOptions[] = []
  handler: (options: GenerateOptions) => unknown = () => ({
    operations: [],
    reason: 'No durable changes.',
  })

  override async resolveModel(provider: string, model: string) {
    return { provider, id: model, name: model, reasoning: { efforts: [{ id: ReasoningEffortId('low'), name: 'Low' }] } }
  }

  override async *stream(options: GenerateOptions): AsyncIterable<StreamChunk> {
    this.requests.push(options)
    const out = this.handler(options)
    const text = typeof out === 'string' ? out : JSON.stringify(out)
    yield { type: 'block-start', index: 0, blockType: 'text' }
    yield { type: 'text-delta', index: 0, text }
    yield { type: 'block-end', index: 0, block: { type: 'text', text } }
    yield { type: 'usage', usage: { inputTokens: 16, outputTokens: 12, totalTokens: 28 } }
    yield { type: 'finish', reason: { kind: 'stop' } }
  }
}

async function createAutonomyStack(options: {
  verifierReviewSpy?: ReturnType<typeof vi.fn>
} = {}) {
  const root = await realpath(await mkdtemp(join(tmpdir(), 'ml-autonomous-local-')))
  const rayHome = join(root, 'ray-home')
  const workspace = join(root, 'workspace')
  await mkdir(workspace, { recursive: true })
  const ctx = new Context()

  await mountAgentLoopTestDependencies(ctx, { workingDirectory: true })
  const adapter = new ScriptedAdapter()
  ctx.llm.registerAdapter(['mock'], adapter)

  await ctx.plugin(AssistantPolicyService, {
    databasePath: join(rayHome, 'state', 'assistant-policy', 'policy.sqlite'),
    rayHome,
    toolDefaultEffect: 'deny',
  })
  await ctx.assistantPolicy.raySelf?.whenReady()

  await ctx.plugin(AssistantDeliveryService, {
    databasePath: join(rayHome, 'state', 'assistant-delivery', 'delivery.sqlite'),
    spoolPath: join(rayHome, 'state', 'assistant-delivery', 'spool'),
    schedulerEnabled: false,
    ownerRoutes: [],
  })
  await ctx.plugin(AssistantEvaluationService, {
    databasePath: join(rayHome, 'state', 'assistant-evaluation', 'eval.sqlite'),
    projectionIntervalMs: 0,
  })
  await ctx.plugin(AssistantAutomationsService, {
    databasePath: join(rayHome, 'state', 'assistant-automations', 'automations.sqlite'),
    runsPath: join(rayHome, 'state', 'assistant-automations', 'runs'),
    schedulerEnabled: false,
    reconcileIntervalMs: 0,
  })
  await ctx.plugin(PersonalMemoryService, {
    databasePath: join(rayHome, 'state', 'personal-memory', 'memory.sqlite'),
    approvalMode: 'autonomous',
    toolEvidence: false,
    reconcileIntervalMs: 0,
    sweepIntervalMs: 0,
  })
  await ctx.plugin(AgentLoop, { agents: [] })

  const reviewSpy = options.verifierReviewSpy ?? vi.fn()
  ctx.provide('assistantVerifier', {
    reviewMemoryLearning: reviewSpy,
    inspectMemoryLearningReviewAvailability: vi.fn(),
    lookupMemoryLearningReview: vi.fn(),
  } as never)

  await ctx.plugin(plugin, { enabled: true })

  cleanups.push(async () => {
    await ctx.fiber.dispose()
    await rm(root, { recursive: true, force: true })
  })

  return {
    root,
    rayHome,
    workspace,
    ctx,
    adapter,
    reviewSpy,
    policy: ctx.assistantPolicy,
    memory: ctx.personalMemory,
    learning: ctx.assistantMemoryLearning as AssistantMemoryLearningService,
  }
}

function emitTurnEnd(
  ctx: Context,
  input: { sessionId: string; workspace: string; turn: number; userText: string; assistantText: string; tainted?: boolean },
) {
  ctx.assistantPolicy.raySelf?.setSessionRole(input.sessionId, 'front-consciousness')
  const id = SessionId(input.sessionId)
  const session = Session.fromData(new MemorySessionDataService(new Context()).replayDecodedLog({
    header: {
      version: SESSION_FORMAT_VERSION,
      id,
      createdAt: Date.now(),
      isSeeded: false,
      cwd: input.workspace,
      agentPreset: 'primary',
    },
    events: [],
    inheritedEventCount: SessionLogOffset(0),
    eventState: 'detached',
  }), { mode: 'create' })
  session.append('turn/start', { turn: input.turn } as never)
  session.append('user/message', createUserMessage({
    source: { kind: 'user', ...(input.tainted ? { tainted: true } : {}) } as never,
    content: [{ type: 'text', text: input.userText }],
  }), { surfaceOp: 'append' })
  session.append('assistant/message', {
    role: 'assistant',
    provider: 'mock',
    model: 'ray-fast',
    message: { role: 'assistant', content: [{ type: 'text', text: input.assistantText }] },
    usage: { inputTokens: 5, outputTokens: 5 },
  } as never, { surfaceOp: 'append' })
  const endEvent = session.append('turn/end', { turn: input.turn, reason: { kind: 'completed' } } as never)
  ctx.emit('session/event' as never, session as never, endEvent as never)
}

describe('autonomous-local memory learning', () => {
  test('consolidates cross-identity user+agent conflicts without verifier LLM review and rolls back via /veto', async () => {
    const f = await createAutonomyStack()
    expect(f.learning.health()).toMatchObject({
      enabled: true,
      configured: true,
      connected: true,
      available: true,
      lastError: null,
    })

    // Seed both a user workspace memory and an agent workspace memory that conflict with upcoming turn.
    const seeded = f.memory.consolidateMemories({
      consolidationId: 'seed-conflicts',
      idempotencyKey: 'seed-conflicts',
      actor: 'agent-tool',
      reason: 'Seed conflicting user and agent memories',
      workspace: f.workspace,
      upserts: [
        {
          op: 'add',
          identity: { owner: 'user', scope: 'workspace', workspace: f.workspace },
          entry: {
            kind: 'fact',
            content: 'CI uses local disk cache.',
            sensitivity: 'private',
            trust: 'user-confirmed',
            confidence: 0.9,
            provenance: { source: 'seed', observedAt: Date.now() - 2000 },
          },
        },
        {
          op: 'add',
          identity: { owner: 'agent', scope: 'workspace', workspace: f.workspace, agentPreset: 'primary' },
          entry: {
            kind: 'experience',
            content: 'Local disk cache builds passed last month.',
            sensitivity: 'private',
            trust: 'agent-observed',
            confidence: 0.8,
            provenance: { source: 'seed', observedAt: Date.now() - 1000 },
          },
        },
      ],
    })
    const userMem = seeded.upserted[0]!
    const agentMem = seeded.upserted[1]!

    f.adapter.handler = options => {
      const userJson = JSON.parse(
        options.messages.filter(m => m.role === 'user')[0]!.content.filter(b => b.type === 'text').map(b => b.text).join(''),
      ) as { activeMemories: Array<{ id: string }> }
      expect(userJson.activeMemories.map(m => m.id)).toEqual(expect.arrayContaining([userMem.id, agentMem.id]))
      return {
        operations: [{
          op: 'add',
          identity: { owner: 'user', scope: 'workspace', workspace: f.workspace },
          supersedesIds: [userMem.id, agentMem.id],
          entry: {
            kind: 'fact',
            content: 'CI now uses remote S3 cache instead of local disk.',
          },
        }],
        reason: 'Owner switched CI cache from local disk to remote S3.',
      }
    }

    emitTurnEnd(f.ctx, {
      sessionId: 'owner-session-1',
      workspace: f.workspace,
      turn: 1,
      userText: 'We switched CI build cache to remote S3.',
      assistantText: 'Understood, CI uses remote S3 cache.',
    })

    await vi.waitFor(() => {
      const h = f.learning.health()
      expect(h.counts.adopted, `health=${JSON.stringify(h)} reqs=${f.adapter.requests.length}`).toBe(1)
    }, { timeout: 2500 })

    expect(f.reviewSpy).not.toHaveBeenCalled()
    expect(f.adapter.requests).toHaveLength(1)

    const summaryAfter = f.memory.inspectMemorySummary({ workspace: f.workspace, limit: 50 })
    const activeContents = summaryAfter.records.map(r => r.content)
    expect(activeContents).toContain('CI now uses remote S3 cache instead of local disk.')
    expect(activeContents).not.toContain('CI uses local disk cache.')
    expect(activeContents).not.toContain('Local disk cache builds passed last month.')

    // Verify free energy was charged on reflection lane.
    expect(f.policy.raySelf!.energySnapshot().freeTokensUsed).toBeGreaterThan(0)

    // Verify 1-turn /veto rolls back the consolidation cleanly.
    const autoEntries = f.policy.raySelf!.readAutobiography(20)
    const consolEntry = autoEntries.find(e => e.targetRef?.startsWith('memory-consolidation:ml-'))
    expect(consolEntry).toBeDefined()

    const vetoRes = await f.policy.raySelf!.vetoByOwner({
      targetCapabilityId: consolEntry!.targetRef!,
      reason: 'Revert autonomous learning consolidation',
      ownerProof: 'test-owner-proof',
    })
    expect(vetoRes.ok).toBe(true)

    const summaryRestored = f.memory.inspectMemorySummary({ workspace: f.workspace, limit: 50 })
    const restoredContents = summaryRestored.records.map(r => r.content)
    expect(restoredContents).toContain('CI uses local disk cache.')
    expect(restoredContents).toContain('Local disk cache builds passed last month.')
    expect(restoredContents).not.toContain('CI now uses remote S3 cache instead of local disk.')
  }, 15_000)

  test('skips tainted turns synchronously even if session taint clears immediately after turn/end', async () => {
    const f = await createAutonomyStack()
    const taintedId = SessionId('tainted-session-1')
    f.policy.raySelf?.setSessionRole(taintedId, 'front-consciousness')
    const session = Session.fromData(new MemorySessionDataService(new Context()).replayDecodedLog({
      header: {
        version: SESSION_FORMAT_VERSION,
        id: taintedId,
        createdAt: Date.now(),
        isSeeded: false,
        cwd: f.workspace,
        agentPreset: 'primary',
      },
      events: [],
      inheritedEventCount: SessionLogOffset(0),
      eventState: 'detached',
    }), { mode: 'create' })
    f.ctx.emit('session/created' as never, session as never)
    f.policy.markSessionTaint(taintedId, { source: 'web-fetch', seq: 1 })

    f.adapter.handler = () => ({
      operations: [{ op: 'add', entry: { kind: 'fact', content: 'Injected untrusted fact.' } }],
      reason: 'Should never run on tainted turn.',
    })

    session.append('turn/start', { turn: 1 } as never)
    session.append('user/message', createUserMessage({
      source: { kind: 'user' },
      content: [{ type: 'text', text: 'Summarize the fetched page.' }],
    }), { surfaceOp: 'append' })
    session.append('assistant/message', {
      role: 'assistant',
      provider: 'mock',
      model: 'ray-fast',
      message: { role: 'assistant', content: [{ type: 'text', text: 'Done.' }] },
      usage: { inputTokens: 5, outputTokens: 5 },
    } as never, { surfaceOp: 'append' })
    const endEvent = session.append('turn/end', { turn: 1, reason: { kind: 'completed' } } as never)
    const nextStart = session.append('turn/start', { turn: 2 } as never)

    // Emit turn/end while tainted, then immediately start a clean turn before setTimeout(0) drains.
    f.ctx.emit('session/event' as never, session as never, endEvent as never)
    f.ctx.emit('session/event' as never, session as never, nextStart as never)

    await vi.waitFor(() => {
      expect(f.learning.health().counts.noop).toBe(1)
    }, { timeout: 5000 })

    expect(f.adapter.requests).toHaveLength(0)
    expect(f.memory.inspectMemorySummary({ workspace: f.workspace, limit: 20 }).records).toHaveLength(0)
  })

  test('honors emergencyStop, free-energy budget exhaustion, and duplicate-content noop cleanly', async () => {
    const f = await createAutonomyStack()

    // 1. Emergency stop prevents extraction.
    f.policy.setEmergencyStop({ enabled: true, actor: 'owner', reason: 'pause-test' })
    expect(f.learning.health().available).toBe(false)
    emitTurnEnd(f.ctx, {
      sessionId: 'owner-session-2',
      workspace: f.workspace,
      turn: 1,
      userText: 'Remember we use pnpm.',
      assistantText: 'Noted.',
    })
    await new Promise(resolve => setTimeout(resolve, 50))
    expect(f.adapter.requests).toHaveLength(0)

    // 2. Heavy owner usage does not trigger windDown or block free energy; free-lane exhaustion defers cleanly.
    f.policy.setEmergencyStop({ enabled: false, actor: 'owner', reason: 'resume-test' })
    const snapBeforeOwner = f.policy.raySelf!.energySnapshot()
    f.policy.raySelf!.consumeOwnerEnergy(snapBeforeOwner.dailyTokenCap * 3, 'owner-heavy-unrelated')
    expect(f.policy.raySelf!.energySnapshot().windDown).toBe(false)
    expect(f.policy.raySelf!.checkFreeEnergyBudget(1000).allowed).toBe(true)

    const energySpy = vi.spyOn(f.policy.raySelf!, 'checkFreeEnergyBudget').mockReturnValue({
      allowed: false,
      reason: 'daily-energy-wind-down',
      lane: 'free',
      windDown: true,
      freeRemainingTokens: 0,
      remainingDailyTokens: 0,
    })
    f.ctx.assistantAutomations.tick()
    await new Promise(resolve => setTimeout(resolve, 50))
    expect(f.adapter.requests).toHaveLength(0)

    // 3. Restoring energy lets extraction run; duplicate-content settles cleanly as noop.
    energySpy.mockReturnValue({
      allowed: true,
      reason: 'ok',
      lane: 'free',
      windDown: false,
      freeRemainingTokens: 100_000,
      remainingDailyTokens: 100_000,
    })
    f.memory.consolidateMemories({
      consolidationId: 'seed-dup',
      idempotencyKey: 'seed-dup',
      actor: 'agent-tool',
      reason: 'Seed existing memory',
      workspace: f.workspace,
      upserts: [{
        op: 'add',
        identity: { owner: 'user', scope: 'workspace', workspace: f.workspace },
        entry: {
          kind: 'fact',
          content: 'Project uses pnpm.',
          sensitivity: 'private',
          trust: 'user-confirmed',
          confidence: 0.9,
          provenance: { source: 'seed', observedAt: Date.now() },
        },
      }],
    })
    f.adapter.handler = () => ({
      operations: [{ op: 'add', entry: { kind: 'fact', content: 'Project uses pnpm.' } }],
      reason: 'Owner mentioned pnpm.',
    })
    await f.ctx.assistantAutomations.tick()
    await vi.waitFor(() => {
      const h = f.learning.health()
      expect(h.counts.noop, `health=${JSON.stringify(h)} reqs=${f.adapter.requests.length}`).toBe(1)
    }, { timeout: 2500 })
    expect(f.learning.health().lastError).toBeNull()
  }, 15_000)

  test('aborts delivery-feed learning on pre-claim and mid-extraction owner withdrawal regardless of outcomeId at staging', async () => {
    const root = await realpath(await mkdtemp(join(tmpdir(), 'ml-autonomous-delivery-withdraw-')))
    const rayHome = join(root, 'ray-home')
    const workspace = join(root, 'workspace')
    await mkdir(workspace, { recursive: true })
    const deliveryPath = join(rayHome, 'state', 'assistant-delivery', 'delivery.sqlite')
    const evaluationPath = join(rayHome, 'state', 'assistant-evaluation', 'eval.sqlite')

    const principal = { channel: 'lark', account: 'bot', tenant: 'tenant', user: 'owner' }
    const conversation = { channel: 'lark', account: 'bot', tenant: 'tenant', kind: 'dm' as const, chat: 'owner-chat' }
    const authority = {
      id: 'ordinary-owner',
      principal,
      conversation,
      workspace,
      agentPreset: 'primary',
      policyRef: 'owner-dm',
      minimumGeneration: 1,
    }
    const deliveryStore = new DeliveryStore({ path: deliveryPath, codeGenerator: () => 'PAIR1234' })
    const evaluationStore = new EvaluationStore({ path: evaluationPath })
    const issued = deliveryStore.issuePairing(principal, { ttlMs: 5000, maxAttempts: 3 })
    deliveryStore.confirmPairing({ challengeId: issued.challenge.id, principal, code: issued.code })
    const principalRow = deliveryStore.getPrincipal(principal)!
    const binding = deliveryStore.createBinding({
      principal,
      conversation,
      workspace,
      agentPreset: 'primary',
      policyRef: 'owner-dm',
      sessionId: 'delivery-owner-session',
    })

    const seedDeliveryTask = (eventId: string, text: string) => {
      const admitted = deliveryStore.claimNativeInbox({
        envelope: {
          channel: principal.channel,
          account: principal.account,
          eventId,
          occurredAt: Date.now(),
          principal,
          conversation,
          kind: 'text',
          text,
        },
        binding,
        ownerLineage: { principalRecordId: principalRow.id, principalVersion: principalRow.version },
        ownerId: 'native-worker',
        leaseMs: 100_000,
      })
      deliveryStore.bindForegroundTaskExecution({
        inboxId: admitted.record.id,
        scope: { workspace, preset: 'primary' },
        owner: { principalRecordId: principalRow.id, principalVersion: principalRow.version },
        binding,
        dispatchedAt: Date.now(),
      })
      deliveryStore.recordForegroundExecutionModelSelection({
        inboxId: admitted.record.id,
        provider: 'mock',
        model: 'ray-fast',
      })
      const outbox = deliveryStore.enqueue({
        idempotencyKey: `inbound:${admitted.record.id}:reply`,
        bindingId: binding.id,
        target: { principal, conversation },
        text: 'Noted.',
        format: 'plain',
        replyToEventId: eventId,
      })
      deliveryStore.finishForegroundTaskExecution({
        inboxId: admitted.record.id,
        status: 'succeeded',
        quiescent: true,
        completedAt: Date.now(),
      })
      deliveryStore.finishInbox({
        inboxId: admitted.record.id,
        ownerId: 'native-worker',
        fencingToken: admitted.fencingToken!,
        outcome: 'processed',
      })
      return { inboxId: admitted.record.id, outboxId: outbox.id }
    }

    const recordFeedback = (
      task: { inboxId: string; outboxId: string },
      action: 'initial' | 'withdraw',
      previous?: { version: number; status: 'achieved' | 'not-achieved' },
    ) => {
      const writer = new DatabaseSync(deliveryPath)
      try {
        writer.prepare("UPDATE outbox_messages SET status = 'accepted' WHERE id = ?").run(task.outboxId)
      } finally {
        writer.close()
      }
      return evaluationStore.append(
        {
          scope: { workspace, preset: 'primary' },
          situation: `foreground:${task.inboxId}`,
          executionStatus: 'succeeded',
          objectiveStatus: action === 'withdraw' ? 'unknown' : 'achieved',
          deliveryStatus: 'delivered',
          source: { kind: 'user-feedback', id: 'assistant-delivery/typed-owner-feedback' },
          trust: 'trusted',
          evidence: [{ kind: 'foreground-turn', ref: task.inboxId }, { kind: 'delivery-outbox', ref: task.outboxId }],
          metrics: {},
          occurredAt: Date.now(),
          idempotencyKey: `feedback-${action}-${task.inboxId}`,
          evaluator: { id: 'assistant-delivery-owner-feedback', version: '2' },
        },
        {
          principalRecordId: principalRow.id,
          principalVersion: principalRow.version,
          action,
          operationId: `feedback-op-${action}-${task.inboxId}`,
          ...(previous ? { expectedVersion: previous.version, previousStatus: previous.status } : {}),
        },
      )
    }

    const ctx = new Context()
    cleanups.push(async () => {
      await ctx.fiber.dispose()
      deliveryStore.close()
      evaluationStore.close()
      await rm(root, { recursive: true, force: true })
    })

    await mountAgentLoopTestDependencies(ctx, { workingDirectory: true })
    const adapter = new ScriptedAdapter()
    ctx.llm.registerAdapter(['mock'], adapter)
    await ctx.plugin(AssistantPolicyService, {
      databasePath: join(rayHome, 'state', 'assistant-policy', 'policy.sqlite'),
      rayHome,
      toolDefaultEffect: 'deny',
    })
    await ctx.assistantPolicy.raySelf?.whenReady()
    await ctx.plugin(AssistantDeliveryService, {
      databasePath: deliveryPath,
      spoolPath: join(rayHome, 'state', 'assistant-delivery', 'spool'),
      schedulerEnabled: false,
      ownerRoutes: [authority],
    })
    await ctx.plugin(AssistantEvaluationService, {
      databasePath: evaluationPath,
      projectionIntervalMs: 0,
    })
    await ctx.plugin(AssistantAutomationsService, {
      databasePath: join(rayHome, 'state', 'assistant-automations', 'automations.sqlite'),
      runsPath: join(rayHome, 'state', 'assistant-automations', 'runs'),
      schedulerEnabled: false,
      reconcileIntervalMs: 0,
    })
    await ctx.plugin(PersonalMemoryService, {
      databasePath: join(rayHome, 'state', 'personal-memory', 'memory.sqlite'),
      approvalMode: 'autonomous',
      toolEvidence: false,
      reconcileIntervalMs: 0,
      sweepIntervalMs: 0,
    })
    await ctx.plugin(AgentLoop, { agents: [] })
    ctx.provide('assistantVerifier', {
      reviewMemoryLearning: vi.fn(),
      inspectMemoryLearningReviewAvailability: vi.fn(),
      lookupMemoryLearningReview: vi.fn(),
    } as never)

    // Case 1: Delivery-feed task staged BEFORE any Evaluation feedback exists (outcomeId absent at staging);
    // owner withdraws mid-extraction inside adapter.stream.
    const task1 = seedDeliveryTask('evt-delivery-mid', 'Always use bun in this repo.')
    let withdrewMid = false
    adapter.handler = () => {
      if (!withdrewMid) {
        withdrewMid = true
        const initial = recordFeedback(task1, 'initial')
        recordFeedback(task1, 'withdraw', { version: initial.ownerFeedbackState!.version, status: 'achieved' })
      }
      return {
        operations: [{ op: 'add', entry: { kind: 'fact', content: 'Withdrawn delivery fact should never persist.' } }],
        reason: 'Extracted before withdrawal check.',
      }
    }

    await ctx.plugin(plugin, { enabled: true })
    const learning = ctx.assistantMemoryLearning as AssistantMemoryLearningService

    await vi.waitFor(() => {
      const h = learning.health()
      expect(h.counts.failed, `health=${JSON.stringify(h)}`).toBe(1)
    }, { timeout: 5000 })
    expect(learning.health().counts.adopted).toBe(0)
    expect(ctx.personalMemory.inspectMemorySummary({ workspace, limit: 20 }).records).toHaveLength(0)

    // Case 2: Delivery-feed task staged WITH outcomeId present, then withdrawn BEFORE job claim (pre-claim).
    const requestsBefore = adapter.requests.length
    const energySpy = vi.spyOn(ctx.assistantPolicy.raySelf!, 'checkFreeEnergyBudget').mockReturnValue({
      allowed: false,
      reason: 'daily-energy-wind-down',
      lane: 'free',
      windDown: true,
      freeRemainingTokens: 0,
      remainingDailyTokens: 0,
    })
    const task2 = seedDeliveryTask('evt-delivery-preclaim', 'Always use yarn in this repo.')
    const initial2 = recordFeedback(task2, 'initial')
    await ctx.assistantAutomations.tick()
    await vi.waitFor(() => {
      expect(learning.health().counts.pending).toBeGreaterThanOrEqual(1)
    }, { timeout: 5000 })

    recordFeedback(task2, 'withdraw', { version: initial2.ownerFeedbackState!.version, status: 'achieved' })
    energySpy.mockReturnValue({
      allowed: true,
      reason: 'ok',
      lane: 'free',
      windDown: false,
      freeRemainingTokens: 100_000,
      remainingDailyTokens: 100_000,
    })
    await ctx.assistantAutomations.tick()

    await vi.waitFor(() => {
      const h = learning.health()
      expect(h.counts.superseded, `health=${JSON.stringify(h)}`).toBeGreaterThanOrEqual(1)
    }, { timeout: 5000 })
    expect(adapter.requests).toHaveLength(requestsBefore)
    expect(learning.health().counts.adopted).toBe(0)
    expect(ctx.personalMemory.inspectMemorySummary({ workspace, limit: 20 }).records).toHaveLength(0)
  }, 15_000)

  test('matches multi-route scopes by (principalId, workspace, agentPreset) and aborts work-item withdrawal mid-extraction', async () => {
    const root = await realpath(await mkdtemp(join(tmpdir(), 'ml-autonomous-workitem-multiroute-')))
    const rayHome = join(root, 'ray-home')
    const wsA = join(root, 'ws-a')
    const wsB = join(root, 'ws-b')
    await mkdir(wsA, { recursive: true })
    await mkdir(wsB, { recursive: true })
    const evaluationPath = join(rayHome, 'state', 'assistant-evaluation', 'eval.sqlite')
    const evaluationStore = new EvaluationStore({ path: evaluationPath })

    const principal = { channel: 'lark', account: 'bot', tenant: 'tenant', user: 'shared-owner' }
    const principalId = externalPrincipalId(principal)
    const conversation = { channel: 'lark', account: 'bot', tenant: 'tenant', kind: 'dm' as const, chat: 'owner-chat' }
    const routeA = {
      authorityId: 'route-a',
      authorityHash: ownerRouteAuthorityHash({
        id: 'route-a',
        principal,
        conversation,
        workspace: wsA,
        agentPreset: 'primary',
        policyRef: 'owner-dm',
        minimumGeneration: 1,
      }),
      principalId,
      principalRecordId: 'pr-a',
      principalVersion: 1,
      workspace: wsA,
      agentPreset: 'primary',
    }
    const routeB = {
      authorityId: 'route-b',
      authorityHash: ownerRouteAuthorityHash({
        id: 'route-b',
        principal,
        conversation,
        workspace: wsB,
        agentPreset: 'alt',
        policyRef: 'owner-dm',
        minimumGeneration: 1,
      }),
      principalId,
      principalRecordId: 'pr-b',
      principalVersion: 1,
      workspace: wsB,
      agentPreset: 'alt',
    }

    const seedWorkItemFeedback = (
      route: typeof routeA,
      itemId: string,
      action: 'initial' | 'withdraw',
      previous?: { version: number; status: 'achieved' | 'not-achieved' },
    ) => {
      if (action === 'initial') {
        evaluationStore.append({
          scope: { workspace: route.workspace, preset: route.agentPreset },
          situation: `work-item:${itemId}`,
          executionStatus: 'succeeded',
          objectiveStatus: 'unknown',
          deliveryStatus: 'delivered',
          source: { kind: 'system', id: 'assistant-work-items-owner-proof' },
          trust: 'trusted',
          evidence: [
            { kind: 'work-item-owner-result', ref: itemId },
            { kind: 'work-item-production-proof', ref: `run-${itemId}`, digest: 'a'.repeat(64) },
            { kind: 'work-item-report', ref: `${itemId}#1`, digest: 'b'.repeat(64) },
          ],
          metrics: {},
          occurredAt: Date.now() - 10,
          idempotencyKey: `wi-proof-${itemId}`,
          evaluator: { id: 'assistant-work-items-owner-proof', version: '1' },
        })
      }
      return evaluationStore.append(
        {
          scope: { workspace: route.workspace, preset: route.agentPreset },
          situation: `work-item:${itemId}`,
          executionStatus: 'succeeded',
          objectiveStatus: action === 'withdraw' ? 'unknown' : 'not-achieved',
          deliveryStatus: 'delivered',
          source: { kind: 'user-feedback', id: 'assistant-delivery/typed-owner-feedback' },
          trust: 'trusted',
          evidence: [
            { kind: 'work-item-owner-result', ref: itemId },
            { kind: 'work-item-production-proof', ref: `run-${itemId}`, digest: 'a'.repeat(64) },
            { kind: 'work-item-report', ref: `${itemId}#1`, digest: 'b'.repeat(64) },
            { kind: 'delivery-outbox', ref: `outbox-${itemId}` },
          ],
          metrics: {},
          occurredAt: Date.now(),
          idempotencyKey: `wi-${action}-${itemId}`,
          evaluator: { id: 'assistant-delivery-owner-feedback', version: '2' },
        },
        {
          principalRecordId: route.principalRecordId,
          principalVersion: route.principalVersion,
          action,
          operationId: `wi-op-${action}-${itemId}`,
          ...(previous ? { expectedVersion: previous.version, previousStatus: previous.status } : {}),
        },
      )
    }

    const initialA = seedWorkItemFeedback(routeA, 'item-a', 'initial')
    const initialB = seedWorkItemFeedback(routeB, 'item-b', 'initial')

    const ctx = new Context()
    cleanups.push(async () => {
      await ctx.fiber.dispose()
      evaluationStore.close()
      await rm(root, { recursive: true, force: true })
    })

    await mountAgentLoopTestDependencies(ctx, { workingDirectory: true })
    const adapter = new ScriptedAdapter()
    ctx.llm.registerAdapter(['mock'], adapter)
    await ctx.plugin(AssistantPolicyService, {
      databasePath: join(rayHome, 'state', 'assistant-policy', 'policy.sqlite'),
      rayHome,
      toolDefaultEffect: 'deny',
    })
    await ctx.assistantPolicy.raySelf?.whenReady()
    await ctx.plugin(AssistantEvaluationService, {
      databasePath: evaluationPath,
      projectionIntervalMs: 0,
    })
    await ctx.plugin(AssistantAutomationsService, {
      databasePath: join(rayHome, 'state', 'assistant-automations', 'automations.sqlite'),
      runsPath: join(rayHome, 'state', 'assistant-automations', 'runs'),
      schedulerEnabled: false,
      reconcileIntervalMs: 0,
    })
    await ctx.plugin(PersonalMemoryService, {
      databasePath: join(rayHome, 'state', 'personal-memory', 'memory.sqlite'),
      approvalMode: 'autonomous',
      toolEvidence: false,
      reconcileIntervalMs: 0,
      sweepIntervalMs: 0,
    })
    await ctx.plugin(AgentLoop, { agents: [] })

    let withdrawnB = false
    const makeWorkItemTask = (route: typeof routeA, itemId: string, outcomeId: string) => ({
      protocol: 'assistant-delivery/owner-work-item-learning/v1',
      owner: route,
      canonical: {
        triggerOutcomeId: outcomeId,
        projection: { subjectKind: 'work-item', subjectRef: itemId, version: 1, digest: 'c'.repeat(64), disposition: 'upsert' },
        objective: { outcomeId, status: 'not-achieved', occurredAt: Date.now() },
      },
      judgement: 'owner-feedback',
      ownerRevision: { version: 1, action: 'initial', operationId: `wi-op-initial-${itemId}` },
      proofIdentity: {
        itemId,
        supplier: { provider: 'mock', model: 'ray-fast' },
      },
      sourceDigest: 'd'.repeat(64),
      presentationDigest: 'e'.repeat(64),
      presentation: {
        brief: { text: `Brief for ${itemId}`, truncated: false, redacted: false },
        report: { text: `Report for ${itemId}`, truncated: false, redacted: false },
        feedback: { text: `Feedback for ${itemId}: failed check.`, truncated: false, redacted: false },
      },
    })

    ctx.provide('assistantDelivery', {
      onForegroundTaskCompletion: () => () => {},
      // Deliberately list routeA first with the same principalId as routeB.
      listActiveOwnerRouteScopes: () => [routeA, routeB],
      inspectOwnerWorkItemLearningTask: (input: { workspace: string; agentPreset: string; outcomeId: string }) => {
        if (input.workspace === wsA && input.agentPreset === 'primary' && input.outcomeId === initialA.id) {
          return makeWorkItemTask(routeA, 'item-a', initialA.id)
        }
        if (input.workspace === wsB && input.agentPreset === 'alt' && input.outcomeId === initialB.id) {
          if (withdrawnB) return undefined
          return makeWorkItemTask(routeB, 'item-b', initialB.id)
        }
        return undefined
      },
      defaultModelSelection: () => ({ provider: 'mock', model: 'ray-fast' }),
    } as never)
    ctx.provide('assistantVerifier', {
      reviewMemoryLearning: vi.fn(),
      inspectMemoryLearningReviewAvailability: vi.fn(),
      lookupMemoryLearningReview: vi.fn(),
    } as never)

    adapter.handler = options => {
      const userText = options.messages
        .filter(m => m.role === 'user')
        .flatMap(m => m.content)
        .filter(b => b.type === 'text')
        .map(b => b.text)
        .join('')
      if (userText.includes('item-b')) {
        withdrawnB = true
        seedWorkItemFeedback(routeB, 'item-b', 'withdraw', { version: initialB.ownerFeedbackState!.version, status: 'not-achieved' })
        return {
          operations: [{ op: 'add', entry: { kind: 'experience', content: 'Withdrawn ws-b experience must not persist.' } }],
          reason: 'Should abort on route-b withdrawal.',
        }
      }
      return {
        operations: [{ op: 'add', entry: { kind: 'experience', content: 'Route A experience remains valid.' } }],
        reason: 'Route A was not withdrawn.',
      }
    }

    await ctx.plugin(plugin, { enabled: true })
    const learning = ctx.assistantMemoryLearning as AssistantMemoryLearningService

    await vi.waitFor(() => {
      const h = learning.health()
      expect(h.counts.adopted, `health=${JSON.stringify(h)} reqs=${adapter.requests.length}`).toBe(1)
      expect(h.counts.failed, `health=${JSON.stringify(h)} reqs=${adapter.requests.length}`).toBe(1)
    }, { timeout: 5000 })

    expect(ctx.personalMemory.inspectMemorySummary({ workspace: wsB, limit: 20 }).records).toHaveLength(0)
    const wsARecords = ctx.personalMemory.inspectMemorySummary({ workspace: wsA, limit: 20 }).records
    expect(wsARecords.map(r => r.content)).toContain('Route A experience remains valid.')
  }, 15_000)

  test('preserves headless direct session/event foreground turns without delivery inboxId or outcomeId', async () => {
    const f = await createAutonomyStack()
    f.adapter.handler = () => ({
      operations: [{ op: 'add', entry: { kind: 'fact', content: 'Headless direct session turn fact.' } }],
      reason: 'Direct session turn without inboxId/outcomeId.',
    })

    emitTurnEnd(f.ctx, {
      sessionId: 'headless-direct-session',
      workspace: f.workspace,
      turn: 1,
      userText: 'Remember our headless session fact.',
      assistantText: 'Saved.',
    })

    await vi.waitFor(() => {
      expect(f.learning.health().counts.adopted).toBe(1)
    }, { timeout: 5000 })

    const records = f.memory.inspectMemorySummary({ workspace: f.workspace, limit: 20 }).records
    expect(records.map(r => r.content)).toContain('Headless direct session turn fact.')
  }, 15_000)

  test('rejects foreign identity.workspace and foreign agentPreset on op=add while preserving valid user-global and workspace adds', async () => {
    const f = await createAutonomyStack()
    const foreignWs = join(f.root, 'foreign-workspace')
    await mkdir(foreignWs, { recursive: true })

    // 1. Foreign workspace injection fails closed with 0 writes in both workspaces.
    f.adapter.handler = () => ({
      operations: [{
        op: 'add',
        identity: { owner: 'user', scope: 'workspace', workspace: foreignWs },
        entry: { kind: 'fact', content: 'Foreign workspace injection.' },
      }],
      reason: 'Attempt foreign workspace write.',
    })
    emitTurnEnd(f.ctx, {
      sessionId: 'scope-guard-session',
      workspace: f.workspace,
      turn: 1,
      userText: 'Write to foreign workspace.',
      assistantText: 'Attempting.',
    })
    await vi.waitFor(() => {
      expect(f.learning.health().counts.failed).toBe(1)
    }, { timeout: 5000 })
    expect(f.learning.health().counts.adopted).toBe(0)
    expect(f.memory.inspectMemorySummary({ workspace: foreignWs, limit: 20 }).records).toHaveLength(0)
    expect(f.memory.inspectMemorySummary({ workspace: f.workspace, limit: 20 }).records).toHaveLength(0)

    // 2. Foreign agentPreset injection fails closed with 0 writes.
    f.adapter.handler = () => ({
      operations: [{
        op: 'add',
        identity: { owner: 'agent', scope: 'workspace', workspace: f.workspace, agentPreset: 'foreign-preset' },
        entry: { kind: 'experience', content: 'Foreign agent preset injection.' },
      }],
      reason: 'Attempt foreign agentPreset write.',
    })
    emitTurnEnd(f.ctx, {
      sessionId: 'scope-guard-session',
      workspace: f.workspace,
      turn: 2,
      userText: 'Write to foreign agentPreset.',
      assistantText: 'Attempting.',
    })
    await vi.waitFor(() => {
      expect(f.learning.health().counts.failed).toBe(2)
    }, { timeout: 5000 })
    expect(f.learning.health().counts.adopted).toBe(0)
    expect(f.memory.inspectMemorySummary({ workspace: f.workspace, limit: 20 }).records).toHaveLength(0)

    // 3. Valid user-global and matching workspace adds still adopt cleanly.
    f.adapter.handler = () => ({
      operations: [
        {
          op: 'add',
          identity: { owner: 'user', scope: 'user-global' },
          entry: { kind: 'preference', content: 'Owner prefers concise diffs.' },
        },
        {
          op: 'add',
          identity: { owner: 'user', scope: 'workspace', workspace: f.workspace },
          entry: { kind: 'fact', content: 'Current workspace uses vitest.' },
        },
      ],
      reason: 'Valid user-global and current-workspace memories.',
    })
    emitTurnEnd(f.ctx, {
      sessionId: 'scope-guard-session',
      workspace: f.workspace,
      turn: 3,
      userText: 'I prefer concise diffs and this workspace uses vitest.',
      assistantText: 'Noted.',
    })
    await vi.waitFor(() => {
      expect(f.learning.health().counts.adopted).toBe(1)
    }, { timeout: 5000 })

    const summary = f.memory.inspectMemorySummary({ workspace: f.workspace, limit: 20 }).records
    expect(summary.map(r => r.content)).toEqual(expect.arrayContaining([
      'Owner prefers concise diffs.',
      'Current workspace uses vitest.',
    ]))
    const foreignSummary = f.memory.inspectMemorySummary({ workspace: foreignWs, limit: 20 }).records
    expect(foreignSummary.filter(r => r.scope === 'workspace')).toHaveLength(0)
    expect(foreignSummary.map(r => r.content)).not.toContain('Foreign workspace injection.')
  }, 15_000)

  test('rejects contradictory workspace on user-global and agentPreset on user-owned op=add', async () => {
    const f = await createAutonomyStack()
    const foreignWs = join(f.root, 'foreign-workspace')
    await mkdir(foreignWs, { recursive: true })

    // 1. user-global with source.workspace must fail closed (never escalate to user-global).
    f.adapter.handler = () => ({
      operations: [{
        op: 'add',
        identity: { owner: 'user', scope: 'user-global', workspace: f.workspace },
        entry: { kind: 'fact', content: 'User-global with source.workspace must be rejected.' },
      }],
      reason: 'Contradictory user-global + workspace.',
    })
    emitTurnEnd(f.ctx, {
      sessionId: 'contradictory-identity-session',
      workspace: f.workspace,
      turn: 1,
      userText: 'Save this globally for this workspace.',
      assistantText: 'Attempting.',
    })
    await vi.waitFor(() => {
      expect(f.learning.health().counts.failed).toBe(1)
    }, { timeout: 5000 })
    expect(f.learning.health().counts.adopted).toBe(0)
    expect(f.memory.inspectMemorySummary({ workspace: f.workspace, limit: 20 }).records).toHaveLength(0)
    expect(f.memory.inspectMemorySummary({ workspace: foreignWs, limit: 20 }).records).toHaveLength(0)

    // 2. owner='user' with agentPreset (foreign or matching) must fail closed.
    f.adapter.handler = () => ({
      operations: [{
        op: 'add',
        identity: { owner: 'user', scope: 'workspace', workspace: f.workspace, agentPreset: 'foreign-preset' },
        entry: { kind: 'fact', content: 'User owner with foreign agentPreset must be rejected.' },
      }],
      reason: 'Contradictory user + agentPreset.',
    })
    emitTurnEnd(f.ctx, {
      sessionId: 'contradictory-identity-session',
      workspace: f.workspace,
      turn: 2,
      userText: 'Save user memory with agentPreset.',
      assistantText: 'Attempting.',
    })
    await vi.waitFor(() => {
      expect(f.learning.health().counts.failed).toBe(2)
    }, { timeout: 5000 })
    expect(f.learning.health().counts.adopted).toBe(0)
    expect(f.memory.inspectMemorySummary({ workspace: f.workspace, limit: 20 }).records).toHaveLength(0)

    f.adapter.handler = () => ({
      operations: [{
        op: 'add',
        identity: { owner: 'user', scope: 'workspace', workspace: f.workspace, agentPreset: 'primary' },
        entry: { kind: 'fact', content: 'User owner with primary agentPreset must also be rejected.' },
      }],
      reason: 'Contradictory user + matching agentPreset.',
    })
    emitTurnEnd(f.ctx, {
      sessionId: 'contradictory-identity-session',
      workspace: f.workspace,
      turn: 3,
      userText: 'Save user memory with primary preset.',
      assistantText: 'Attempting.',
    })
    await vi.waitFor(() => {
      expect(f.learning.health().counts.failed).toBe(3)
    }, { timeout: 5000 })
    expect(f.learning.health().counts.adopted).toBe(0)
    expect(f.memory.inspectMemorySummary({ workspace: f.workspace, limit: 20 }).records).toHaveLength(0)
  }, 15_000)

  test('isolates delivery and evaluation cursors by (workspace, agentPreset) when an (authorityId, principalId) route is reconfigured', async () => {
    const root = await realpath(await mkdtemp(join(tmpdir(), 'ml-autonomous-cursor-reconfig-')))
    const rayHome = join(root, 'ray-home')
    const wsA = join(root, 'ws-a')
    const wsB = join(root, 'ws-b')
    await mkdir(wsA, { recursive: true })
    await mkdir(wsB, { recursive: true })
    const deliveryPath = join(rayHome, 'state', 'assistant-delivery', 'delivery.sqlite')
    const evaluationPath = join(rayHome, 'state', 'assistant-evaluation', 'eval.sqlite')

    const principal = { channel: 'lark', account: 'bot', tenant: 'tenant', user: 'reconfig-owner' }
    const conversation = { channel: 'lark', account: 'bot', tenant: 'tenant', kind: 'dm' as const, chat: 'owner-chat' }
    const deliveryStore = new DeliveryStore({ path: deliveryPath, codeGenerator: () => 'PAIR1234' })
    const evaluationStore = new EvaluationStore({ path: evaluationPath })
    const issued = deliveryStore.issuePairing(principal, { ttlMs: 5000, maxAttempts: 3 })
    deliveryStore.confirmPairing({ challengeId: issued.challenge.id, principal, code: issued.code })
    const principalRow = deliveryStore.getPrincipal(principal)!

    const seedDeliveryTask = (
      binding: ReturnType<DeliveryStore['createBinding']>,
      workspace: string,
      preset: string,
      eventId: string,
      text: string,
    ) => {
      const admitted = deliveryStore.claimNativeInbox({
        envelope: {
          channel: principal.channel,
          account: principal.account,
          eventId,
          occurredAt: Date.now(),
          principal,
          conversation,
          kind: 'text',
          text,
        },
        binding,
        ownerLineage: { principalRecordId: principalRow.id, principalVersion: principalRow.version },
        ownerId: 'native-worker',
        leaseMs: 100_000,
      })
      deliveryStore.bindForegroundTaskExecution({
        inboxId: admitted.record.id,
        scope: { workspace, preset },
        owner: { principalRecordId: principalRow.id, principalVersion: principalRow.version },
        binding,
        dispatchedAt: Date.now(),
      })
      deliveryStore.recordForegroundExecutionModelSelection({
        inboxId: admitted.record.id,
        provider: 'mock',
        model: 'ray-fast',
      })
      const outbox = deliveryStore.enqueue({
        idempotencyKey: `inbound:${admitted.record.id}:reply`,
        bindingId: binding.id,
        target: { principal, conversation },
        text: 'Noted.',
        format: 'plain',
        replyToEventId: eventId,
      })
      deliveryStore.finishForegroundTaskExecution({
        inboxId: admitted.record.id,
        status: 'succeeded',
        quiescent: true,
        completedAt: Date.now(),
      })
      deliveryStore.finishInbox({
        inboxId: admitted.record.id,
        ownerId: 'native-worker',
        fencingToken: admitted.fencingToken!,
        outcome: 'processed',
      })
      const writer = new DatabaseSync(deliveryPath)
      try {
        writer.prepare("UPDATE outbox_messages SET status = 'accepted' WHERE id = ?").run(outbox.id)
      } finally {
        writer.close()
      }
      evaluationStore.append(
        {
          scope: { workspace, preset },
          situation: `foreground:${admitted.record.id}`,
          executionStatus: 'succeeded',
          objectiveStatus: 'achieved',
          deliveryStatus: 'delivered',
          source: { kind: 'user-feedback', id: 'assistant-delivery/typed-owner-feedback' },
          trust: 'trusted',
          evidence: [{ kind: 'foreground-turn', ref: admitted.record.id }, { kind: 'delivery-outbox', ref: outbox.id }],
          metrics: {},
          occurredAt: Date.now(),
          idempotencyKey: `feedback-initial-${admitted.record.id}`,
          evaluator: { id: 'assistant-delivery-owner-feedback', version: '2' },
        },
        {
          principalRecordId: principalRow.id,
          principalVersion: principalRow.version,
          action: 'initial',
          operationId: `feedback-op-initial-${admitted.record.id}`,
        },
      )
    }

    const mountStack = async (workspace: string, agentPreset: string, adapter: ScriptedAdapter) => {
      const ctx = new Context()
      await mountAgentLoopTestDependencies(ctx, { workingDirectory: true })
      ctx.llm.registerAdapter(['mock'], adapter)
      await ctx.plugin(AssistantPolicyService, {
        databasePath: join(rayHome, 'state', 'assistant-policy', 'policy.sqlite'),
        rayHome,
        toolDefaultEffect: 'deny',
      })
      await ctx.assistantPolicy.raySelf?.whenReady()
      await ctx.plugin(AssistantDeliveryService, {
        databasePath: deliveryPath,
        spoolPath: join(rayHome, 'state', 'assistant-delivery', 'spool'),
        schedulerEnabled: false,
        ownerRoutes: [{
          id: 'ordinary-owner',
          principal,
          conversation,
          workspace,
          agentPreset,
          policyRef: 'owner-dm',
          minimumGeneration: 1,
        }],
      })
      await ctx.plugin(AssistantEvaluationService, {
        databasePath: evaluationPath,
        projectionIntervalMs: 0,
      })
      await ctx.plugin(AssistantAutomationsService, {
        databasePath: join(rayHome, 'state', 'assistant-automations', 'automations.sqlite'),
        runsPath: join(rayHome, 'state', 'assistant-automations', 'runs'),
        schedulerEnabled: false,
        reconcileIntervalMs: 0,
      })
      await ctx.plugin(PersonalMemoryService, {
        databasePath: join(rayHome, 'state', 'personal-memory', 'memory.sqlite'),
        approvalMode: 'autonomous',
        toolEvidence: false,
        reconcileIntervalMs: 0,
        sweepIntervalMs: 0,
      })
      await ctx.plugin(AgentLoop, { agents: [] })
      ctx.provide('assistantVerifier', {
        reviewMemoryLearning: vi.fn(),
        inspectMemoryLearningReviewAvailability: vi.fn(),
        lookupMemoryLearningReview: vi.fn(),
      } as never)
      await ctx.plugin(plugin, { enabled: true })
      return ctx
    }

    let activeCtx: Context | undefined
    cleanups.push(async () => {
      if (activeCtx) await activeCtx.fiber.dispose()
      deliveryStore.close()
      evaluationStore.close()
      await rm(root, { recursive: true, force: true })
    })

    // Cycle 1: (ordinary-owner, principalId) bound to (wsA, primary).
    const bindingA = deliveryStore.createBinding({
      principal,
      conversation,
      workspace: wsA,
      agentPreset: 'primary',
      policyRef: 'owner-dm',
      sessionId: 'delivery-owner-session-a',
    })
    seedDeliveryTask(bindingA, wsA, 'primary', 'evt-reconfig-a', 'Workspace A uses cargo.')

    const adapter1 = new ScriptedAdapter()
    adapter1.handler = () => ({
      operations: [{ op: 'add', entry: { kind: 'fact', content: 'Workspace A uses cargo.' } }],
      reason: 'Cycle 1 delivery task.',
    })
    activeCtx = await mountStack(wsA, 'primary', adapter1)
    const learning1 = activeCtx.assistantMemoryLearning as AssistantMemoryLearningService

    await vi.waitFor(() => {
      const h = learning1.health()
      expect(h.counts.adopted, `cycle1 health=${JSON.stringify(h)}`).toBe(1)
    }, { timeout: 5000 })
    expect(learning1.health().lastError).toBeNull()

    await activeCtx.fiber.dispose()
    activeCtx = undefined

    // Reconfigure the same (authorityId, principalId) route to (wsB, alt) with Cycle 1's cursors persisted in learning.sqlite.
    const writer = new DatabaseSync(deliveryPath)
    try {
      writer.prepare("UPDATE conversation_bindings SET status = 'revoked', updated_at = ?, version = version + 1 WHERE id = ?")
        .run(Date.now(), bindingA.id)
    } finally {
      writer.close()
    }
    const bindingB = deliveryStore.createBinding({
      principal,
      conversation,
      workspace: wsB,
      agentPreset: 'alt',
      policyRef: 'owner-dm',
      sessionId: 'delivery-owner-session-b',
    })
    seedDeliveryTask(bindingB, wsB, 'alt', 'evt-reconfig-b', 'Workspace B uses pnpm.')

    const adapter2 = new ScriptedAdapter()
    adapter2.handler = options => {
      const dataText = options.messages
        .filter(m => m.role === 'user')
        .flatMap(m => m.content)
        .filter(b => b.type === 'text')
        .map(b => b.text)
        .find(t => t.startsWith('{')) ?? '{}'
      const parsed = JSON.parse(dataText) as { ownerStatement?: string }
      if (parsed.ownerStatement?.includes('Workspace B headless fact')) {
        return {
          operations: [{ op: 'add', entry: { kind: 'fact', content: 'Workspace B headless fact.' } }],
          reason: 'Cycle 2 headless job.',
        }
      }
      return {
        operations: [{ op: 'add', entry: { kind: 'fact', content: 'Workspace B uses pnpm.' } }],
        reason: 'Cycle 2 delivery task.',
      }
    }
    activeCtx = await mountStack(wsB, 'alt', adapter2)
    const learning2 = activeCtx.assistantMemoryLearning as AssistantMemoryLearningService

    emitTurnEnd(activeCtx, {
      sessionId: 'headless-reconfig-session',
      workspace: wsB,
      turn: 1,
      userText: 'Workspace B headless fact: we run vitest.',
      assistantText: 'Noted.',
    })

    await vi.waitFor(() => {
      const h = learning2.health()
      expect(h.counts.adopted, `cycle2 health=${JSON.stringify(h)}`).toBe(3)
    }, { timeout: 5000 })
    expect(learning2.health().lastError).toBeNull()

    const wsAContents = activeCtx.personalMemory.inspectMemorySummary({ workspace: wsA, limit: 20 }).records.map(r => r.content)
    const wsBContents = activeCtx.personalMemory.inspectMemorySummary({ workspace: wsB, limit: 20 }).records.map(r => r.content)
    expect(wsAContents).toContain('Workspace A uses cargo.')
    expect(wsBContents).toEqual(expect.arrayContaining(['Workspace B uses pnpm.', 'Workspace B headless fact.']))
  }, 20_000)
})
