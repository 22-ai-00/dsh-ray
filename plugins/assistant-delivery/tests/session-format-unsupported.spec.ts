import type { Context } from '@deepseek-ai/cordis'
import { expect, test, vi } from 'vitest'
import { DshDeliveryRuntime } from '../src/agent-runtime.js'
import type { ConversationBinding, InboundEnvelope } from '../src/types.js'

const binding: ConversationBinding = {
  id: 'binding-1', conversation: { channel: 'test', account: 'account', tenant: 'tenant', kind: 'dm', chat: 'chat' },
  principal: { channel: 'test', account: 'account', tenant: 'tenant', user: 'owner' }, workspace: '/tmp', agentPreset: 'standard',
  sessionId: 'delivery-cold-session', generation: 1, policyRef: 'policy-1', status: 'active', createdAt: 1, updatedAt: 1, version: 1,
}

const envelope: InboundEnvelope = {
  channel: 'test', account: 'account', eventId: 'event-1', occurredAt: 1, principal: binding.principal,
  conversation: binding.conversation, kind: 'text', text: 'continue the old session',
}

function unsupportedError(): Error {
  const error = new Error('untrusted persistence payload')
  error.name = 'SessionFormatUnsupportedError'
  return error
}

function runtime(
  replyCommand: ReturnType<typeof vi.fn>,
  extra?: { recoverUnsupportedSessionFormat?: ReturnType<typeof vi.fn> },
) {
  const resume = vi.fn(async () => { throw unsupportedError() })
  const controller = new AbortController()
  const lease = { signal: controller.signal, dispatch: vi.fn(), close: vi.fn(), assert: vi.fn(),
    cancel: vi.fn((reason: unknown) => controller.abort(reason)) }
  const sessionLeases = {
    open: vi.fn(() => lease), assert: lease.assert, resume,
  }
  const llm = { resolveCallConfig: vi.fn() }
  const ctx = {
    get: (name: string) => name === 'agents' || name === 'sessions' ? {} : name === 'llm' ? llm : undefined,
    logger: { warn: vi.fn() },
  } as unknown as Context
  const options = {
    sessionLeases, workspace: binding.workspace, agentPreset: binding.agentPreset, policyRef: binding.policyRef,
    provider: 'provider', model: 'model', maxOutputTokens: 100, maxAutoContinuationTurns: 0, goalContinuationTimeoutMs: 0,
    taskTimeoutMs: 1_800_000,
    maxTextBytes: 1_000, permissionPickerTtlMs: 1_000, modelPickerTtlMs: 1_000,
    getAgentPresets: () => undefined, getModelSelection: () => undefined,
    clearStaleModelReasoningEffort: () => ({ applied: false }), imageMaterializer: { materialize: async () => [] },
    isInboundAuthorized: () => true, isPermissionController: () => false, isOwnerFeedbackController: () => false,
    authorizeOwnerPreferenceFeedback: () => undefined, dispatchPreferenceFeedback: async () => 'recorded',
    replyCompletedPreferenceTurn: () => 'recorded', dispatchObjectiveFeedback: async () => ({ status: 'recorded' }),
    dispatchWorkflowCommand: async () => 'recorded', dispatchLearningCommand: async () => 'forbidden',
    authorizePermissionReply: () => true, beginModelCommand: () => 1, commitModelCommand: () => ({ applied: false }),
    progress: async () => {}, prepareForegroundTaskAcceptance: () => undefined, completeForegroundTaskAcceptance: async () => {}, replyCommand,
    ...(extra?.recoverUnsupportedSessionFormat === undefined ? {} : { recoverUnsupportedSessionFormat: extra.recoverUnsupportedSessionFormat }),
  }
  return { runtime: new DshDeliveryRuntime(ctx, {} as never, options as never), resume, replyCommand, llm, lease }
}

test('dead-letters an unsupported cold session after one owner reply without requesting a model or mentioning /new', async () => {
  const replyCommand = vi.fn()
  const fixture = runtime(replyCommand)

  await expect(fixture.runtime.process(binding, envelope, new AbortController().signal, undefined, vi.fn())).resolves.toEqual({
    outcome: 'not-processed', failureCode: 'session-format-unsupported', retryable: false,
  })

  expect(fixture.resume).toHaveBeenCalledTimes(1)
  expect(fixture.llm.resolveCallConfig).not.toHaveBeenCalled()
  expect(replyCommand).toHaveBeenCalledTimes(1)
  expect(replyCommand).toHaveBeenCalledWith(binding, envelope.eventId, {
    text: '旧会话格式无法由当前 Host 直接载入，原历史记录已完整保留；请稍后重试或检查 Host 版本。', format: 'plain',
  })
  expect(replyCommand.mock.calls[0]?.[2]?.text).not.toContain('/new')
})

test('keeps the unsupported-session diagnostic retryable until the durable reply path succeeds', async () => {
  const replyCommand = vi.fn()
    .mockImplementationOnce(() => { throw new Error('outbox write unavailable') })
  const fixture = runtime(replyCommand)

  await expect(fixture.runtime.process(binding, envelope, new AbortController().signal, undefined, vi.fn())).resolves.toEqual({
    outcome: 'not-processed', failureCode: 'session-format-unsupported-notice-failed', retryable: true,
  })
  await expect(fixture.runtime.process(binding, envelope, new AbortController().signal, undefined, vi.fn())).resolves.toEqual({
    outcome: 'not-processed', failureCode: 'session-format-unsupported', retryable: false,
  })

  expect(fixture.resume).toHaveBeenCalledTimes(2)
  expect(replyCommand).toHaveBeenCalledTimes(2)
  expect(replyCommand.mock.calls[1]).toEqual([binding, envelope.eventId, {
    text: '旧会话格式无法由当前 Host 直接载入，原历史记录已完整保留；请稍后重试或检查 Host 版本。', format: 'plain',
  }])
})

test('automatically rolls over an unsupported legacy session silently after closing the old lease', async () => {
  const replyCommand = vi.fn()
  const recoverUnsupportedSessionFormat = vi.fn(async () => true)
  const fixture = runtime(replyCommand, { recoverUnsupportedSessionFormat })

  await expect(fixture.runtime.process(
    binding,
    envelope,
    new AbortController().signal,
    { inboxId: 'inbox-legacy-1', text: envelope.text, images: [] } as never,
    vi.fn(),
  )).resolves.toEqual({
    outcome: 'not-processed', failureCode: 'session-format-recovered', retryable: true,
  })

  expect(fixture.lease.close).toHaveBeenCalledTimes(1)
  expect(recoverUnsupportedSessionFormat).toHaveBeenCalledWith(binding, 'inbox-legacy-1', expect.any(AbortSignal))
  expect(replyCommand).not.toHaveBeenCalled()
})
