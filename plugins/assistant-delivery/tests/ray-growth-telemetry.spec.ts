import { Context } from '@deepseek-ai/cordis'
import { AssistantPolicyService, type PolicyRule } from '@dsh-ray/assistant-policy'
import { mkdtemp, rm } from 'node:fs/promises'
import { tmpdir } from 'node:os'
import { join } from 'node:path'
import { afterEach, describe, expect, test } from 'vitest'
import { parseLearningCommand, learningCommandUsage } from '../src/learning-command.ts'
import { AssistantDeliveryService } from '../src/service.ts'
import type { DeliveryStore } from '../src/store.ts'
import type { ConversationBinding, ConversationRef, ExternalPrincipalKey, InboundEnvelope } from '../src/types.ts'

const roots: string[] = []
const contexts: Context[] = []

afterEach(async () => {
  await Promise.all(contexts.splice(0).map(ctx => ctx.fiber.dispose()))
  await Promise.all(roots.splice(0).map(root => rm(root, { recursive: true, force: true })))
})

const ownerPrincipal: ExternalPrincipalKey = { channel: 'lark', account: 'bot-g', tenant: 'tenant-g', user: 'ou_owner' }
const ownerConv: ConversationRef = { channel: 'lark', account: 'bot-g', tenant: 'tenant-g', kind: 'dm', chat: 'oc_owner' }

describe('assistant-delivery Ray growth telemetry emitters & /learning growth', () => {
  test('emits owner-task, latency-ms (>=1), repeat-request (adjacent & non-adjacent), and owner-correction while preserving /learning usage', async () => {
    const root = await mkdtemp(join(tmpdir(), 'delivery-growth-'))
    roots.push(root)
    const rayHome = join(root, 'ray-home')
    const workspace = join(root, 'ws')
    const ctx = new Context()
    contexts.push(ctx)

    const rules: PolicyRule[] = [
      { id: 'pair-issue', effect: 'allow', subject: { kind: 'external', id: 'local:cli' }, actions: ['pair.issue', 'pair.link'], resource: { kind: 'message', id: '*' }, context: { initiators: ['foreground'] } },
      { id: 'pair-confirm', effect: 'allow', subject: { kind: 'external', id: 'lark/bot-g/tenant-g/ou_owner' }, actions: ['pair.confirm', 'ingest'], resource: { kind: 'message', id: '*' }, context: { initiators: ['external'] } },
      { id: 'agent-ext', effect: 'allow', subject: { kind: 'agent', id: 'standard', workspace, principal: 'lark/bot-g/tenant-g/ou_owner' }, actions: ['*'], resource: { kind: '*', id: '*' }, context: { initiators: ['external'] } },
    ]
    await ctx.plugin(AssistantPolicyService, {
      databasePath: join(root, 'policy.sqlite'),
      rayHome,
      toolDefaultEffect: 'allow',
      rules,
      proposalMaintenanceIntervalMs: 0,
    })
    const raySelf = ctx.assistantPolicy.raySelf!
    await raySelf.whenReady()

    await ctx.plugin(AssistantDeliveryService, {
      databasePath: join(root, 'delivery.sqlite'),
      ownerRoutes: [{
        id: 'route-1',
        conversation: ownerConv,
        principal: ownerPrincipal,
        workspace,
        agentPreset: 'standard',
        policyRef: 'owner-dm',
        minimumGeneration: 1,
      }],
    })
    const delivery = ctx.get('assistantDelivery' as never) as unknown as AssistantDeliveryService
    const store = (delivery as unknown as { deliveryStore: DeliveryStore }).deliveryStore
    const ch = delivery.issuePairing('cli', ownerPrincipal)
    delivery.confirmPairing({ challengeId: ch.challenge.id, principal: ownerPrincipal, code: ch.code })
    const binding = store.createBinding({
      conversation: ownerConv,
      principal: ownerPrincipal,
      workspace,
      agentPreset: 'standard',
      sessionId: 'sess-growth-1',
      policyRef: 'owner-dm',
    })
    const internals = delivery as unknown as {
      beginForegroundTaskExecution(b: ConversationBinding, envelope: InboundEnvelope): string | undefined
      completeForegroundTaskExecution(inboxId: string, input: { status: 'succeeded'; quiescent: boolean }): void
    }

    const runTurn = (eventId: string, text: string, nowTs: number) => {
      const envelope: InboundEnvelope = {
        channel: 'lark',
        account: 'bot-g',
        eventId,
        occurredAt: nowTs,
        principal: ownerPrincipal,
        conversation: ownerConv,
        kind: 'text',
        text,
      }
      const accepted = store.acceptInbound(envelope).record
      store.queueInbox(accepted.id, binding.id)
      const [claimed] = store.claimInbox({ ownerId: `w-${eventId}`, leaseMs: 10_000, limit: 1, maxAttempts: 3 })
      expect(claimed?.record.id).toBe(accepted.id)
      const inboxId = internals.beginForegroundTaskExecution(binding, envelope)
      expect(inboxId).toBe(accepted.id)
      internals.completeForegroundTaskExecution(accepted.id, { status: 'succeeded', quiescent: true })
      store.finishInbox({ inboxId: accepted.id, ownerId: claimed!.record.claimedBy!, fencingToken: claimed!.fencingToken, outcome: 'processed' })
    }

    runTurn('ev-1', '请帮我整理 sqlite wal 优化清单', 1_000)
    runTurn('ev-2', '另外查看一下磁盘监控指标', 2_000)
    runTurn('ev-3', '请帮我整理 sqlite wal 优化清单', 3_000)
    runTurn('ev-4', '不对，不是这样做的，请重新按步骤输出', 4_000)

    const report = raySelf.growthReport()
    expect(report.ownerService.totalOwnerTasks).toBe(4)
    expect(report.ownerService.avgLatencyMs).toBeGreaterThanOrEqual(1)
    expect(report.ownerService.repeatRequestRate).toBeCloseTo(0.25, 5)
    expect(report.ownerService.correctionRate).toBeCloseTo(0.25, 5)

    expect(parseLearningCommand(' growth')).toEqual({ kind: 'growth' })
    expect(learningCommandUsage).not.toContain('growth')
  })
})
