import { SessionId, SESSION_FORMAT_VERSION, type SessionEvent } from '@deepseek-ai/dsh-session'
import { ToolCallId } from '@deepseek-ai/dsh-llm'
import { mkdtemp, rm } from 'node:fs/promises'
import { tmpdir } from 'node:os'
import { join } from 'node:path'
import { afterEach, describe, expect, test } from 'vitest'
import { InboundCoordinator } from '../src/coordinator.js'
import {
  CLASSIFIED_AGENT_TURN_FAILURE_CODES,
  RELOAD_INTERRUPTION_FAILURE_CODES,
  classifyMidTurnFailure,
  interruptedTurnNoticeForFailureCode,
  isClassifiedAgentTurnFailureCode,
  isNotifiableInterruptedFailureCode,
  isReloadInterruptionFailureCode,
  redactOwnerVisibleDiagnostic,
  summarizeTurnToolMutations,
  timedOutTurnNotice,
} from '../src/interrupted-notices.js'
import { DeliveryStore } from '../src/store.js'
import type { ConversationRef, ExternalPrincipalKey, InboundEnvelope } from '../src/types.js'

const roots: string[] = []
afterEach(async () => {
  await Promise.all(roots.splice(0).map(root => rm(root, { recursive: true, force: true })))
})

const principal: ExternalPrincipalKey = {
  channel: 'lark',
  account: 'bot-1',
  tenant: 'tenant-a',
  user: 'ou_owner',
}

const conversation: ConversationRef = {
  channel: 'lark',
  account: 'bot-1',
  tenant: 'tenant-a',
  kind: 'dm',
  chat: 'oc_chat',
}

function envelope(eventId: string, text = 'hello'): InboundEnvelope {
  return {
    channel: 'lark',
    account: 'bot-1',
    eventId,
    occurredAt: 1_000,
    principal,
    conversation,
    kind: 'text',
    text,
  }
}

describe('mid-turn error classification and non-replay notices', () => {
  test('classifies missing credential, ACP aborted, prompt limit, rate limit, and runtime failures without leaking secrets or paths', () => {
    const secretToken = 'sk-live-secret-1234567890'
    const privatePath = '/data00/home/alice/.dsh/.credentials.yaml'

    const cred = classifyMidTurnFailure({
      upstreamCode: 'MISSING_CREDENTIAL',
      upstreamMessage: `missing api key at ${privatePath} near ${secretToken}`,
    })
    expect(cred).toEqual({ code: 'agent-turn-missing-credential', matchedSpecific: true })
    expect(interruptedTurnNoticeForFailureCode(cred.code)).toContain('凭据')
    expect(interruptedTurnNoticeForFailureCode(cred.code)).toContain('/model')
    expect(interruptedTurnNoticeForFailureCode(cred.code)).toContain('/status')
    expect(interruptedTurnNoticeForFailureCode(cred.code)).not.toContain(secretToken)
    expect(interruptedTurnNoticeForFailureCode(cred.code)).not.toContain(privatePath)

    const acp = classifyMidTurnFailure({
      upstreamCode: 'UNKNOWN',
      upstreamMessage: 'TraeX ACP execution was aborted with Bearer secretABC',
    })
    expect(acp).toEqual({ code: 'agent-turn-provider-aborted', matchedSpecific: true })
    expect(interruptedTurnNoticeForFailureCode(acp.code)).toContain('ACP')
    expect(interruptedTurnNoticeForFailureCode(acp.code)).not.toContain('secretABC')

    const promptLimit = classifyMidTurnFailure({
      error: new Error('prompt-limit: payload exceeded 184320 bytes'),
    })
    expect(promptLimit).toEqual({ code: 'agent-turn-prompt-limit', matchedSpecific: true })
    expect(interruptedTurnNoticeForFailureCode(promptLimit.code)).toContain('无需手动管理上下文')
    expect(interruptedTurnNoticeForFailureCode(promptLimit.code)).toContain('自动上下文裁剪')
    expect(interruptedTurnNoticeForFailureCode(promptLimit.code)).toContain('缩小单次读取的文件范围')
    expect(interruptedTurnNoticeForFailureCode(promptLimit.code)).not.toContain('/compact')

    const rate = classifyMidTurnFailure({
      error: Object.assign(new Error('rate limit exceeded 429'), { status: 429 }),
    })
    expect(rate).toEqual({ code: 'agent-turn-rate-limited', matchedSpecific: true })
    expect(interruptedTurnNoticeForFailureCode(rate.code)).toContain('额度')

    const generic = classifyMidTurnFailure({
      error: new Error(`upstream transport blew up with ${secretToken}`),
      turnEndKind: 'error',
    })
    expect(generic).toEqual({ code: 'agent-turn-runtime-failed', matchedSpecific: false })
    expect(interruptedTurnNoticeForFailureCode(generic.code)).not.toContain(secretToken)

    expect(timedOutTurnNotice).toContain('/status')
    expect(timedOutTurnNotice).toContain('/model')
    expect(timedOutTurnNotice).toContain('缩小单次文件读取范围')
  })

  test('InboundCoordinator dead-letters classified mid-turn failures without auto-replay even if processor marked retryable', async () => {
    const root = await mkdtemp(join(tmpdir(), 'delivery-classified-coord-'))
    roots.push(root)
    const store = new DeliveryStore({ path: join(root, 'delivery.sqlite'), codeGenerator: () => 'PAIR1234' })
    try {
      const pairing = store.issuePairing(principal, { ttlMs: 60_000, maxAttempts: 3 })
      store.confirmPairing({ challengeId: pairing.challenge.id, principal, code: pairing.code })
      const binding = store.createBinding({
        principal, conversation, workspace: '/work/alpha', agentPreset: 'primary', sessionId: 'sess-1', policyRef: 'owner-dm',
      })
      for (const code of CLASSIFIED_AGENT_TURN_FAILURE_CODES) {
        expect(isClassifiedAgentTurnFailureCode(code)).toBe(true)
        expect(isNotifiableInterruptedFailureCode(code)).toBe(true)
        const rec = store.acceptInbound(envelope(`evt-${code}`)).record
        store.queueInbox(rec.id, binding.id)
      }
      const calls: string[] = []
      const coordinator = new InboundCoordinator({
        store,
        ownerId: 'worker',
        leaseMs: 30_000,
        maxConcurrency: 1,
        maxAttempts: 3,
        retryBaseMs: 10,
        retryMaxMs: 50,
        processor: () => ({
          prepare: async () => ({ outcome: 'prepared', message: { imageAttachments: [] } }),
          process: async (_b, env, _sig, _prep, markDispatching) => {
            calls.push(env.eventId)
            markDispatching?.()
            const code = env.eventId.slice('evt-'.length)
            return { outcome: 'not-processed', failureCode: code, retryable: true }
          },
        }),
      })
      try {
        for (let i = 0; i < CLASSIFIED_AGENT_TURN_FAILURE_CODES.length; i += 1) {
          await coordinator.tick()
          await coordinator.whenIdle()
        }
        expect(calls).toHaveLength(CLASSIFIED_AGENT_TURN_FAILURE_CODES.length)
        for (const code of CLASSIFIED_AGENT_TURN_FAILURE_CODES) {
          const rec = store.getInboxByProviderEvent('lark', 'bot-1', `evt-${code}`)
          expect(rec).toMatchObject({ status: 'dead_letter', attemptCount: 1, failureCode: code })
        }
      } finally {
        await coordinator.stop()
      }
    } finally {
      store.close()
    }
  })

  test('classifies all ACP_* error codes, nested AggregateError/failure wrappers, and Antigravity/TraeX aborts', () => {
    const providerAbortedCodes = [
      'ACP_PROTOCOL_ERROR',
      'ACP_PROCESS_FAILED',
      'ACP_TIMEOUT',
      'ACP_REFUSAL',
      'ACP_MODEL_UNAVAILABLE',
      'ACP_IMAGE_UNSUPPORTED',
      'ACP_PROMPT_INVALID',
      'CLI_NOT_FOUND',
      'LOCAL_SESSION_CWD_REQUIRED',
      'UNSUPPORTED_REASONING_EFFORT',
    ] as const
    for (const code of providerAbortedCodes) {
      expect(classifyMidTurnFailure({ upstreamCode: code })).toEqual({
        code: 'agent-turn-provider-aborted',
        matchedSpecific: true,
      })
    }

    expect(classifyMidTurnFailure({ upstreamCode: 'ACP_AUTH_REQUIRED' })).toEqual({
      code: 'agent-turn-missing-credential',
      matchedSpecific: true,
    })
    expect(classifyMidTurnFailure({ upstreamCode: 'ACP_ENTITLEMENT_REQUIRED' })).toEqual({
      code: 'agent-turn-missing-credential',
      matchedSpecific: true,
    })
    expect(classifyMidTurnFailure({ upstreamCode: 'ACP_OUTPUT_LIMIT' })).toEqual({
      code: 'agent-turn-prompt-limit',
      matchedSpecific: true,
    })
    expect(classifyMidTurnFailure({ upstreamCode: 'CONTEXT_WINDOW_EXCEEDED' })).toEqual({
      code: 'agent-turn-prompt-limit',
      matchedSpecific: true,
    })
    expect(classifyMidTurnFailure({
      error: new Error('Antigravity ACP execution was aborted'),
    })).toEqual({
      code: 'agent-turn-provider-aborted',
      matchedSpecific: true,
    })

    // Nested AggregateError + .failure + cyclic safety
    const inner = Object.assign(new Error('TraeX ACP protocol error'), { code: 'ACP_PROTOCOL_ERROR' })
    const cyclic: Record<string, unknown> = { message: 'wrapper' }
    cyclic['cause'] = cyclic
    const agg = new AggregateError([cyclic, { failure: inner }], 'multiple failures')
    expect(classifyMidTurnFailure({ error: agg })).toEqual({
      code: 'agent-turn-provider-aborted',
      matchedSpecific: true,
    })
    expect(classifyMidTurnFailure({
      error: { lastError: Object.assign(new Error('login needed'), { code: 'ACP_AUTH_REQUIRED' }) },
    })).toEqual({
      code: 'agent-turn-missing-credential',
      matchedSpecific: true,
    })
  })

  test('summarizes turn tool mutations without false ambiguity and formats reload notices', () => {
    for (const code of RELOAD_INTERRUPTION_FAILURE_CODES) {
      expect(isReloadInterruptionFailureCode(code)).toBe(true)
      expect(isNotifiableInterruptedFailureCode(code)).toBe(true)
    }

    const makeEvents = (calls: Array<{ id: string; name: string; completed: boolean }>): SessionEvent[] => {
      const out: SessionEvent[] = [
        {
          seq: 1 as never,
          timestamp: 1,
          type: 'assistant/message',
          data: {
            turn: 1,
            step: 1,
            message: {
              id: 'msg-1',
              role: 'assistant',
              source: { kind: 'model', provider: 'mock', model: 'mock-model' },
              content: calls.map(call => ({
                type: 'tool-call' as const,
                id: ToolCallId(call.id),
                name: call.name,
                arguments: JSON.stringify({ path: '/Users/alice/.ray/secret.json', token: 'sk-live-secret123456' }),
              })),
            },
          },
        } as unknown as SessionEvent,
      ]
      let seq = 2
      for (const call of calls) {
        if (!call.completed) continue
        out.push({
          seq: (seq++) as never,
          timestamp: seq,
          type: 'tool/result',
          data: {
            turn: 1,
            step: 1,
            message: {
              id: `res-${call.id}`,
              role: 'tool',
              toolCallId: ToolCallId(call.id),
              content: [{ type: 'text', text: 'ok' }],
              isError: false,
              source: { kind: 'tool', callId: ToolCallId(call.id) },
            },
          },
        } as unknown as SessionEvent)
      }
      return out
    }

    const noCalls = summarizeTurnToolMutations([], 0, 1)
    expect(noCalls).toEqual({
      totalToolCalls: 0,
      completedMutations: 0,
      pendingMutations: 0,
      readOnlyCalls: 0,
      mutationState: 'none',
    })
    const noCallNotice = interruptedTurnNoticeForFailureCode('service-reload-interrupted', noCalls)
    expect(noCallNotice).toContain('服务热更新/重载')
    expect(noCallNotice).toContain('未执行工具操作')
    expect(noCallNotice).not.toContain('已有操作的结果尚未确认')

    const readOnly = summarizeTurnToolMutations(makeEvents([{ id: 'c1', name: 'read_file', completed: true }]), 0, 1)
    expect(readOnly.mutationState).toBe('read-only-only')
    const readOnlyNotice = interruptedTurnNoticeForFailureCode('config-reload-interrupted', readOnly)
    expect(readOnlyNotice).toContain('配置更新触发服务重载')
    expect(readOnlyNotice).toContain('仅执行了只读查询')
    expect(readOnlyNotice).not.toContain('已有操作的结果尚未确认')

    const completedWrite = summarizeTurnToolMutations(
      makeEvents([{ id: 'c1', name: 'read', completed: true }, { id: 'c2', name: 'edit', completed: true }]),
      0,
      1,
    )
    expect(completedWrite.mutationState).toBe('completed')
    const completedNotice = interruptedTurnNoticeForFailureCode('config-reload-interrupted', completedWrite)
    expect(completedNotice).toContain('已完成 1 项操作')
    expect(completedNotice).not.toContain('已有操作的结果尚未确认')

    const inFlightWrite = summarizeTurnToolMutations(
      makeEvents([{ id: 'c1', name: 'bash', completed: false }]),
      0,
      1,
    )
    expect(inFlightWrite.mutationState).toBe('in-flight')
    const inFlightNotice = interruptedTurnNoticeForFailureCode('service-reload-interrupted', inFlightWrite)
    expect(inFlightNotice).toContain('仍有 1 项操作正在执行')
    expect(inFlightNotice).toContain('已有操作的结果尚未确认')

    const acpNoMutation = interruptedTurnNoticeForFailureCode('agent-turn-provider-aborted', noCalls)
    expect(acpNoMutation).toContain('ACP')
    expect(acpNoMutation).not.toContain('已有操作的结果尚未确认')

    const redacted = redactOwnerVisibleDiagnostic(
      'Failed at /data00/home/alice/.ray/kernel/kernel.json and ~/.dsh/credentials with sk-live-9876543210 and Bearer tok123456',
    )
    expect(redacted).not.toContain('/data00/home/alice')
    expect(redacted).not.toContain('~/.dsh/credentials')
    expect(redacted).not.toContain('sk-live-9876543210')
    expect(redacted).not.toContain('tok123456')

    const extendedRedacted = redactOwnerVisibleDiagnostic(
      'keys: sk_live_abc1234567890xyz sk_test_0987654321ab xoxb-123456789-987654321-abcdef123456 xoxp-999999999-111111111-xyz123456 Bearer dGVzdDp0b2tlbg== and safe task_executor',
    )
    expect(extendedRedacted).not.toContain('sk_live_abc1234567890xyz')
    expect(extendedRedacted).not.toContain('sk_test_0987654321ab')
    expect(extendedRedacted).not.toContain('xoxb-123456789-987654321-abcdef123456')
    expect(extendedRedacted).not.toContain('xoxp-999999999-111111111-xyz123456')
    expect(extendedRedacted).not.toContain('dGVzdDp0b2tlbg')
    expect(extendedRedacted).not.toContain('==')
    expect(extendedRedacted).toContain('Bearer [REDACTED]')
    expect(extendedRedacted).toContain('safe task_executor')

    expect(redactOwnerVisibleDiagnostic('use /status or /model')).toBe('use /status or /model')
    expect(SessionId('s1')).toBe('s1')
    expect(SESSION_FORMAT_VERSION).toBeTypeOf('number')
  })

  test('InboundCoordinator settles dispatched reload-aborted rows even when cleanupGraceMs expires and memoizes concurrent stop()', async () => {
    const root = await mkdtemp(join(tmpdir(), 'delivery-coord-timeout-settle-'))
    roots.push(root)
    const store = new DeliveryStore({ path: join(root, 'delivery.sqlite'), codeGenerator: () => 'PAIR1234' })
    const releaseProcessor = Promise.withResolvers<void>()
    const enteredProcess = Promise.withResolvers<void>()
    try {
      const pairing = store.issuePairing(principal, { ttlMs: 60_000, maxAttempts: 3 })
      store.confirmPairing({ challengeId: pairing.challenge.id, principal, code: pairing.code })
      const binding = store.createBinding({
        principal, conversation, workspace: '/work/alpha', agentPreset: 'primary', sessionId: 'sess-timeout', policyRef: 'owner-dm',
      })
      const rec = store.acceptInbound(envelope('evt-hung-unwind')).record
      store.queueInbox(rec.id, binding.id)

      const coordinator = new InboundCoordinator({
        store,
        ownerId: 'worker',
        leaseMs: 1_200,
        shutdownGraceMs: 20,
        maxConcurrency: 1,
        maxAttempts: 3,
        retryBaseMs: 10,
        retryMaxMs: 50,
        processor: () => ({
          dispatchControl: 'explicit',
          prepare: async () => ({ outcome: 'prepared', message: { imageAttachments: [] } }),
          process: async (_b, _env, _sig, _prep, markDispatching) => {
            markDispatching?.()
            enteredProcess.resolve()
            // Ignore abort until after cleanupGraceMs expires and store closes
            await releaseProcessor.promise
            return { outcome: 'not-processed', failureCode: 'service-reload-interrupted', retryable: false }
          },
        }),
      })

      await coordinator.tick()
      await enteredProcess.promise

      // Concurrent stop() calls share memoized stopPromise and settle row before store closes
      await Promise.all([
        coordinator.stop('service-reload-interrupted'),
        coordinator.stop('service-reload-interrupted'),
      ])
      expect(store.getInbox(rec.id)).toMatchObject({
        status: 'dead_letter',
        failureCode: 'service-reload-interrupted',
      })
      store.close()
      releaseProcessor.resolve()
      await new Promise(resolve => setTimeout(resolve, 20))
    } finally {
      releaseProcessor.resolve()
      store.close()
    }
  }, 6_000)
})
