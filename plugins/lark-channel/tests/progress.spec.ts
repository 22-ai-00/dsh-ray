import { mkdtemp, rm } from 'node:fs/promises'
import { tmpdir } from 'node:os'
import { join } from 'node:path'
import { DatabaseSync } from 'node:sqlite'
import { describe, expect, test, vi } from 'vitest'
import type {
  DeliveryProgressIntent, DeliveryProgressJournal, DeliveryProgressRecord,
} from '@dsh-ray/assistant-delivery'
import { LarkProgressPresenter } from '../src/progress.ts'
import type { LarkTransport } from '../src/types.ts'
import { DeliveryStore } from '../../assistant-delivery/lib/store.js'

const target = {
  conversation: { channel: 'lark', account: 'bot', tenant: 'tenant', kind: 'dm' as const, chat: 'oc-chat' },
  principal: { channel: 'lark', account: 'bot', tenant: 'tenant', user: 'ou-user' },
}
const base = { bindingId: 'binding', eventId: 'evt', target }
const fingerprint = 'a'.repeat(64)
const roots: string[] = []

async function cleanupRoots(): Promise<void> {
  await Promise.all(roots.splice(0).map(root => rm(root, { recursive: true, force: true })))
}

function sqliteJournal(store: DeliveryStore): DeliveryProgressJournal {
  return {
    begin: async (intent, credential, sequence, showDetails) =>
      store.beginProgress(intent, credential, sequence, showDetails),
    get: async (intent, credential) => store.getProgress(intent, credential),
    created: async (intent, credential, handle) => store.attachProgressHandle(intent, credential, handle),
    advance: async (intent, credential) => store.advanceProgress(intent, credential),
    stageTerminal: async (intent, credential) => store.stageProgressTerminal(intent, credential),
    delivered: async (intent, credential) => store.confirmProgressTerminal(intent, credential),
    recover: async (channel, account, credential, limit) =>
      store.recoverProgress(channel, account, credential, limit),
  }
}

function journalFixture() {
  let record: DeliveryProgressRecord | undefined
  const journal: DeliveryProgressJournal = {
    begin: async (_intent, _fingerprint, sequence, showDetails) => {
      if (record !== undefined) return { record, created: false }
      record = { ...base, sequence, step: 0, showDetails, state: 'creating' }
      return { record, created: true }
    },
    get: async () => record,
    created: async (_intent, _fingerprint, providerHandle) => {
      record = { ...record!, providerHandle, state: 'active' }
      return record
    },
    advance: async () => {
      if (record?.state !== 'active') return undefined
      record = { ...record, step: record.step + 1 }
      return record
    },
    stageTerminal: async intent => {
      if (record?.state === 'active') record = { ...record, state: 'pending',
        terminal: intent.update as NonNullable<DeliveryProgressRecord['terminal']>, step: record.step + 1 }
      return record
    },
    delivered: async () => { record = { ...record!, state: 'delivered' } },
    recover: async () => record?.state === 'pending' ? [record] : [],
  }
  return { journal, record: () => record }
}

describe('Lark durable progress presentation', () => {
  test('closes the original provider handle from real SQLite after a Host rebuild without replaying Inbox', async () => {
    const root = await mkdtemp(join(tmpdir(), 'lark-progress-sqlite-'))
    roots.push(root)
    const path = join(root, 'delivery.sqlite')
    let now = 1_000
    const open = () => new DeliveryStore({ path, now: () => now, codeGenerator: () => 'PAIR1234' })
    const firstStore = open()
    try {
      const issued = firstStore.issuePairing(target.principal, { ttlMs: 5_000, maxAttempts: 3 })
      firstStore.confirmPairing({ challengeId: issued.challenge.id, principal: target.principal, code: issued.code })
      const binding = firstStore.createBinding({ conversation: target.conversation, principal: target.principal,
        workspace: '/work/progress', agentPreset: 'primary', sessionId: 'session-progress', policyRef: 'owner-dm' })
      const inbox = firstStore.acceptInbound({ channel: 'lark', account: 'bot', eventId: 'evt-sqlite',
        occurredAt: 1, principal: target.principal, conversation: target.conversation,
        kind: 'text', text: 'complex request' }).record
      firstStore.queueInbox(inbox.id, binding.id)
      const claim = firstStore.claimInbox({ ownerId: 'worker-sqlite', leaseMs: 30_000, limit: 1, maxAttempts: 3 })[0]!
      const owner = firstStore.getPrincipal(target.principal)!
      firstStore.bindForegroundTaskExecution({ inboxId: inbox.id,
        scope: { workspace: '/work/progress', preset: 'primary' },
        owner: { principalRecordId: owner.id, principalVersion: owner.version },
        binding, dispatchedAt: now })
      const started: DeliveryProgressIntent = { bindingId: binding.id, eventId: inbox.eventId,
        target, update: { kind: 'started' } }
      const handle = { cotId: 'cot-sqlite', messageId: 'om-sqlite' }
      const createProgress = vi.fn(async () => handle)
      const writeProgress = vi.fn(async () => {})
      const transport = { createProgress, writeProgress } as unknown as LarkTransport
      const failures = vi.fn()
      const first = new LarkProgressPresenter(transport, true, 'off', failures)
      first.bindJournal(sqliteJournal(firstStore), fingerprint)
      await first.publish(started)
      expect(firstStore.getProgress(started, fingerprint)).toMatchObject({
        state: 'active', providerHandle: JSON.stringify(handle),
      })
      firstStore.finishInbox({ inboxId: inbox.id, ownerId: 'worker-sqlite',
        fencingToken: claim.fencingToken, outcome: 'dead_letter', failureCode: 'dispatch-ambiguous' })
      firstStore.close()

      now = 1_001
      const reopened = open()
      try {
        const second = new LarkProgressPresenter(transport, true, 'off', failures)
        second.bindJournal(sqliteJournal(reopened), fingerprint)
        await second.recover('lark', 'bot')
        expect(failures).not.toHaveBeenCalled()
        expect(createProgress).toHaveBeenCalledOnce()
        expect(writeProgress).toHaveBeenCalledTimes(2)
        const writes = writeProgress.mock.calls as unknown as Array<[unknown, unknown]>
        expect(writes.at(-1)?.[0]).toEqual(handle)
        expect(JSON.stringify(writes.at(-1)?.[1])).toContain('RUN_ERROR')
        expect(reopened.getProgress(started, fingerprint)).toMatchObject({
          state: 'delivered', providerHandle: JSON.stringify(handle),
          terminal: { kind: 'failed', code: 'INTERRUPTED_RESULT_UNKNOWN' },
        })
        expect(reopened.getInbox(inbox.id)).toMatchObject({ status: 'dead_letter', attemptCount: 1 })
        const raw = new DatabaseSync(path)
        try {
          expect(raw.prepare('SELECT state, provider_handle FROM delivery_progress WHERE inbox_id = ?')
            .get(inbox.id)).toEqual({ state: 'delivered', provider_handle: JSON.stringify(handle) })
        } finally { raw.close() }
      } finally { reopened.close() }
    } finally {
      firstStore.close()
      await cleanupRoots()
    }
  })

  test('retries a failed terminal update against the same provider handle after a presenter restart', async () => {
    const state = journalFixture()
    const createProgress = vi.fn(async () => ({ cotId: 'cot-1', messageId: 'om-progress' }))
    const writeProgress = vi.fn(async () => {})
    const transport = { createProgress, writeProgress } as unknown as LarkTransport
    const failures = vi.fn()
    const first = new LarkProgressPresenter(transport, true, 'direct', failures)
    first.bindJournal(state.journal, fingerprint)
    await first.publish({ ...base, update: { kind: 'started' } })
    writeProgress.mockRejectedValueOnce(new Error('provider temporarily unavailable'))
    await first.publish({ ...base, update: { kind: 'failed', code: 'agent-task-timeout' } })
    expect(failures).toHaveBeenCalledOnce()
    expect(state.record()).toMatchObject({ state: 'pending', terminal: { kind: 'failed', code: 'agent-task-timeout' } })

    const second = new LarkProgressPresenter(transport, true, 'direct', failures)
    second.bindJournal(state.journal, fingerprint)
    await second.recover('lark', 'bot')
    expect(createProgress).toHaveBeenCalledOnce()
    const writes = writeProgress.mock.calls as unknown as Array<[unknown, unknown]>
    expect(writes.at(-1)?.[0]).toEqual({ cotId: 'cot-1', messageId: 'om-progress' })
    expect(JSON.stringify(writes.at(-1)?.[1])).toContain('任务等待已超时，结果尚未确认')
    expect(JSON.stringify(writes.at(-1)?.[1])).not.toContain('处理已停止')
    expect(state.record()?.state).toBe('delivered')
    await second.recover('lark', 'bot')
    expect(writeProgress).toHaveBeenCalledTimes(3)
  })

  test('does not create a second progress message while the first creation result is unknown', async () => {
    const state = journalFixture()
    const createProgress = vi.fn(async () => { throw new Error('timeout after request dispatch') })
    const transport = { createProgress, writeProgress: vi.fn(async () => {}) } as unknown as LarkTransport
    const first = new LarkProgressPresenter(transport, true, 'off', vi.fn())
    first.bindJournal(state.journal, fingerprint)
    const started: DeliveryProgressIntent = { ...base, update: { kind: 'started' } }
    await first.publish(started)
    expect(state.record()?.state).toBe('creating')
    const restarted = new LarkProgressPresenter(transport, true, 'off', vi.fn())
    restarted.bindJournal(state.journal, fingerprint)
    await restarted.publish(started)
    expect(createProgress).toHaveBeenCalledOnce()
  })

  test('renders classified reload, ACP, runtime, and new-session progress cards while redacting secrets and host paths', async () => {
    const cases: Array<{
      code: string
      expectedBody: string
      expectedErrorCode: string
      expectedErrorMsg?: string
    }> = [
      { code: 'service-reload-interrupted', expectedBody: '服务热更新/重载中断了本次等待', expectedErrorCode: 'SERVICE_RELOAD_INTERRUPTED' },
      { code: 'config-reload-interrupted', expectedBody: '配置更新触发服务重载', expectedErrorCode: 'CONFIG_RELOAD_INTERRUPTED' },
      { code: 'agent-turn-missing-credential', expectedBody: '模型凭据缺失或登录态失效', expectedErrorCode: 'MISSING_CREDENTIAL' },
      { code: 'ACP_AUTH_REQUIRED', expectedBody: '模型凭据缺失或登录态失效', expectedErrorCode: 'MISSING_CREDENTIAL' },
      { code: 'ACP_ENTITLEMENT_REQUIRED', expectedBody: '模型凭据缺失或登录态失效', expectedErrorCode: 'MISSING_CREDENTIAL' },
      { code: 'agent-turn-prompt-limit', expectedBody: '上下文或提示词体积超出上限', expectedErrorCode: 'PROMPT_LIMIT' },
      { code: 'ACP_OUTPUT_LIMIT', expectedBody: '上下文或提示词体积超出上限', expectedErrorCode: 'PROMPT_LIMIT' },
      { code: 'CONTEXT_WINDOW_EXCEEDED', expectedBody: '上下文或提示词体积超出上限', expectedErrorCode: 'PROMPT_LIMIT' },
      { code: 'agent-turn-rate-limited', expectedBody: '触发模型额度或频率限制', expectedErrorCode: 'RATE_LIMITED' },
      { code: 'agent-turn-provider-aborted', expectedBody: '外部 ACP 运行器或模型流中断', expectedErrorCode: 'PROVIDER_ABORTED' },
      { code: 'ACP_PROTOCOL_ERROR', expectedBody: '任务未完成', expectedErrorCode: 'ACP_PROTOCOL_ERROR', expectedErrorMsg: 'ACP_PROTOCOL_ERROR' },
      { code: 'ACP_PROCESS_FAILED', expectedBody: '外部 ACP 运行器或模型流中断', expectedErrorCode: 'PROVIDER_ABORTED' },
      { code: 'agent-turn-runtime-failed', expectedBody: '模型或运行环境发生异常', expectedErrorCode: 'AGENT_RUNTIME_FAILED' },
      { code: 'new-session', expectedBody: '已开启新会话，结束本次等待', expectedErrorCode: 'TASK_STOPPED' },
    ]

    for (const item of cases) {
      const createProgress = vi.fn(async () => ({ cotId: `cot-${item.code}`, messageId: `om-${item.code}` }))
      const writeProgress = vi.fn(async () => {})
      const transport = { createProgress, writeProgress } as unknown as LarkTransport
      const presenter = new LarkProgressPresenter(transport, true, 'direct', vi.fn())
      await presenter.publish({ ...base, eventId: `evt-${item.code}`, update: { kind: 'started' } })
      await presenter.publish({ ...base, eventId: `evt-${item.code}`, update: { kind: 'failed', code: item.code } })

      const serialized = JSON.stringify(writeProgress.mock.calls)
      expect(serialized).toContain(item.expectedBody)
      expect(serialized).toContain(item.expectedErrorCode)
      if (item.expectedErrorMsg) expect(serialized).toContain(item.expectedErrorMsg)
    }

    // Secret & host filesystem path redaction across step, tool-started, tool-finished, todos, and unknown failure codes
    const createProgress = vi.fn(async () => ({ cotId: 'cot-redact', messageId: 'om-redact' }))
    const writeProgress = vi.fn(async () => {})
    const transport = { createProgress, writeProgress } as unknown as LarkTransport
    const presenter = new LarkProgressPresenter(transport, true, 'direct', vi.fn())
    await presenter.publish({ ...base, eventId: 'evt-redact', update: { kind: 'started' } })
    await presenter.publish({
      ...base,
      eventId: 'evt-redact',
      update: {
        kind: 'step',
        text: 'Reading /data00/home/alice/.ray/kernel/kernel.json with Bearer secretToken123 and Bearer dGVzdDp0b2tlbg==',
      },
    })
    await presenter.publish({
      ...base,
      eventId: 'evt-redact',
      update: {
        kind: 'tool-started',
        callId: 'c-redact',
        toolName: 'bash',
        argumentsPreview: 'curl -H "Authorization: Bearer supersecret99" /Users/alice/.dsh/auth.yaml sk_live_abc1234567890xyz',
      },
    })
    await presenter.publish({
      ...base,
      eventId: 'evt-redact',
      update: {
        kind: 'tool-finished',
        callId: 'c-redact',
        failed: true,
        resultPreview: 'api_key=sk-live-secret123456789 sk_test_0987654321ab xoxb-123456789-987654321-abcdef123456 at C:\\Users\\alice\\.ray\\cred',
        code: 'ERR_AT_/home/alice/.ray_sk-live-123456789',
      },
    })
    await presenter.publish({
      ...base,
      eventId: 'evt-redact',
      update: {
        kind: 'todos',
        todos: [{ content: 'Check ~/.ray/credentials with sk-proj-abcdef123456 and xoxp-111111111-222222222-token1234', status: 'in_progress' }],
      },
    })
    await presenter.publish({
      ...base,
      eventId: 'evt-redact',
      update: {
        kind: 'failed',
        code: 'FAIL_/data00/home/alice_sk-live-987654321',
      },
    })

    const serialized = JSON.stringify(writeProgress.mock.calls)
    expect(serialized).not.toContain('secretToken123')
    expect(serialized).not.toContain('dGVzdDp0b2tlbg')
    expect(serialized).not.toContain('==')
    expect(serialized).not.toContain('supersecret99')
    expect(serialized).not.toContain('sk-live-secret123456789')
    expect(serialized).not.toContain('sk-live-123456789')
    expect(serialized).not.toContain('sk-proj-abcdef123456')
    expect(serialized).not.toContain('sk-live-987654321')
    expect(serialized).not.toContain('sk_live_abc1234567890xyz')
    expect(serialized).not.toContain('sk_test_0987654321ab')
    expect(serialized).not.toContain('xoxb-123456789-987654321-abcdef123456')
    expect(serialized).not.toContain('xoxp-111111111-222222222-token1234')
    expect(serialized).not.toContain('/data00/home/alice')
    expect(serialized).not.toContain('/Users/alice')
    expect(serialized).not.toContain('/home/alice')
    expect(serialized).not.toContain('~/.ray/credentials')
    expect(serialized).not.toContain('C:\\\\Users\\\\alice')
  })
})
