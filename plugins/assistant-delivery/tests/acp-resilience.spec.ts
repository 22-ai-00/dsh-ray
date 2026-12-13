import { afterEach, describe, expect, it, vi } from 'vitest'
import type { Agent, RequestErrorAction } from '@deepseek-ai/dsh-agent'
import type { LlmFailure } from '@deepseek-ai/dsh-llm'
import { installAcpTransientRequestRetry } from '../src/acp-request-retry.js'
import { PausableTaskDeadline } from '../src/pausable-task-deadline.js'

type RequestErrorPayload = {
  agent: Agent
  turn: number
  step: number
  provider: string
  failure: LlmFailure
  retryPolicy: undefined
  signal: AbortSignal
}

type RequestErrorHandler = (
  payload: RequestErrorPayload,
  next: () => Promise<RequestErrorAction>,
) => Promise<RequestErrorAction>

function makeAgentCtx(events: unknown[] = []): {
  agentCtx: Agent['ctx']
  agent: Agent
  dispatch: (
    overrides?: Partial<RequestErrorPayload>,
    next?: () => Promise<RequestErrorAction>,
  ) => Promise<RequestErrorAction>
} {
  let handler: RequestErrorHandler | undefined
  const agent = {
    session: {
      snapshotEvents: () => events,
    },
  } as unknown as Agent
  const agentCtx = {
    on(event: string, listener: RequestErrorHandler) {
      if (event === 'agent/request-error') handler = listener
      return () => {
        if (handler === listener) handler = undefined
      }
    },
  } as unknown as Agent['ctx']

  return {
    agentCtx,
    agent,
    dispatch: async (overrides = {}, next = async () => undefined) => {
      if (handler === undefined) throw new Error('request-error handler was not registered')
      return await handler({
        agent,
        turn: 1,
        step: 1,
        provider: 'agy-agent',
        failure: { message: 'invalid tool envelope', code: 'ACP_PROTOCOL_ERROR' },
        retryPolicy: undefined,
        signal: new AbortController().signal,
        ...overrides,
      }, next)
    },
  }
}

describe('installAcpTransientRequestRetry', () => {
  it('retries side-effect-free ACP_PROTOCOL_ERROR and pre-output ACP_PROCESS_FAILED up to maxRetriesPerStep per step', async () => {
    const events: unknown[] = [
      { type: 'step/start', data: { turn: 7, step: 16 } },
      {
        type: 'assistant/attempt',
        data: {
          turn: 7,
          step: 16,
          stream: [
            { type: 'chunk', time: 1, chunk: { type: 'finish', reason: { kind: 'error', failure: { message: 'bad json', code: 'ACP_PROTOCOL_ERROR' } } } },
          ],
        },
      },
    ]
    const warnings: string[] = []
    const { agentCtx, dispatch } = makeAgentCtx(events)
    installAcpTransientRequestRetry(agentCtx, {
      maxRetriesPerStep: 2,
      baseDelayMs: 0,
      logger: { warn: msg => { warnings.push(msg) } },
    })

    expect(await dispatch({ turn: 7, step: 16, provider: 'agy-agent', failure: { message: 'bad json', code: 'ACP_PROTOCOL_ERROR' } })).toEqual({ kind: 'retry' })
    expect(await dispatch({ turn: 7, step: 16, provider: 'traex-agent', failure: { message: 'process crashed', code: 'ACP_PROCESS_FAILED' } })).toEqual({ kind: 'retry' })
    // 3rd failure on the same (turn, step) stops retrying.
    expect(await dispatch({ turn: 7, step: 16, provider: 'agy-agent', failure: { message: 'bad json', code: 'ACP_PROTOCOL_ERROR' } })).toBeUndefined()
    // Next step gets its own fresh retry budget.
    expect(await dispatch({ turn: 7, step: 17, provider: 'agy-agent', failure: { message: 'bad json', code: 'ACP_PROTOCOL_ERROR' } })).toEqual({ kind: 'retry' })
    expect(warnings).toHaveLength(3)
    expect(warnings[0]).toContain('code=ACP_PROTOCOL_ERROR')
    expect(warnings[0]).toContain('retry=1/2')
  })

  it('never retries non-ACP providers, non-transient error codes, aborted signals, or downstream-handled retries', async () => {
    const { agentCtx, dispatch } = makeAgentCtx([])
    installAcpTransientRequestRetry(agentCtx, { maxRetriesPerStep: 2, baseDelayMs: 0 })

    expect(await dispatch({ provider: 'deepseek', failure: { message: 'err', code: 'ACP_PROTOCOL_ERROR' } })).toBeUndefined()
    for (const code of ['ACP_AUTH_REQUIRED', 'UNSUPPORTED_REASONING_EFFORT', 'ACP_REFUSAL', 'ACP_TIMEOUT', 'CONTEXT_WINDOW_EXCEEDED']) {
      expect(await dispatch({ failure: { message: 'err', code } })).toBeUndefined()
    }
    const aborted = new AbortController()
    aborted.abort()
    expect(await dispatch({ signal: aborted.signal })).toBeUndefined()

    // Downstream retry does not consume ACP retry budget.
    expect(await dispatch({ turn: 2, step: 1 }, async () => ({ kind: 'retry' }))).toEqual({ kind: 'retry' })
    expect(await dispatch({ turn: 2, step: 1 })).toEqual({ kind: 'retry' })
    expect(await dispatch({ turn: 2, step: 1 })).toEqual({ kind: 'retry' })
    expect(await dispatch({ turn: 2, step: 1 })).toBeUndefined()
  })

  it('refuses to retry when partial text deltas or committed tool calls already exist for the step', async () => {
    const streamedText = makeAgentCtx([
      { type: 'step/start', data: { turn: 1, step: 3 } },
      {
        type: 'assistant/attempt',
        data: {
          turn: 1,
          step: 3,
          stream: [
            { type: 'text-chunks', time0: 1, index: 0, dt: [0], texts: ['partial streamed reply'] },
          ],
        },
      },
    ])
    installAcpTransientRequestRetry(streamedText.agentCtx, { maxRetriesPerStep: 2, baseDelayMs: 0 })
    expect(await streamedText.dispatch({ turn: 1, step: 3, failure: { message: 'eof', code: 'ACP_PROCESS_FAILED' } })).toBeUndefined()

    const committedTool = makeAgentCtx([
      { type: 'step/start', data: { turn: 1, step: 4 } },
      { type: 'tool/call', data: { turn: 1, step: 4, callId: 'c1', name: 'bash', arguments: '{}' } },
    ])
    installAcpTransientRequestRetry(committedTool.agentCtx, { maxRetriesPerStep: 2, baseDelayMs: 0 })
    expect(await committedTool.dispatch({ turn: 1, step: 4 })).toBeUndefined()
  })

  it('stops waiting and does not return retry if signal aborts during backoff', async () => {
    const { agentCtx, dispatch } = makeAgentCtx([])
    installAcpTransientRequestRetry(agentCtx, { maxRetriesPerStep: 2, baseDelayMs: 5_000 })
    const controller = new AbortController()
    const pending = dispatch({ signal: controller.signal })
    controller.abort()
    expect(await pending).toBeUndefined()
  })
})

describe('PausableTaskDeadline', () => {
  afterEach(() => {
    vi.useRealTimers()
  })

  it('excludes paused human-wait intervals from active task timeout and elapsed budget', () => {
    vi.useFakeTimers()
    vi.setSystemTime(1_000)
    const onExpire = vi.fn()
    const deadline = new PausableTaskDeadline(10_000, onExpire)

    // 4s active execution
    vi.advanceTimersByTime(4_000)
    expect(deadline.activeElapsedMs()).toBe(4_000)
    expect(onExpire).not.toHaveBeenCalled()

    // Pause for 25 minutes waiting on human ask_user_question
    deadline.pause('ask-call-1')
    expect(deadline.isPaused()).toBe(true)
    vi.advanceTimersByTime(25 * 60_000)
    expect(onExpire).not.toHaveBeenCalled()
    expect(deadline.activeElapsedMs()).toBe(4_000)

    // Resume after user replies: 6s active budget remains
    deadline.resume('ask-call-1')
    expect(deadline.isPaused()).toBe(false)
    vi.advanceTimersByTime(5_999)
    expect(onExpire).not.toHaveBeenCalled()
    expect(deadline.activeElapsedMs()).toBe(9_999)

    // Final 1ms exhausts active budget
    vi.advanceTimersByTime(1)
    expect(onExpire).toHaveBeenCalledTimes(1)
    deadline.dispose()
  })

  it('handles overlapping pause tokens, resumeAll, and dispose cleanly', () => {
    vi.useFakeTimers()
    vi.setSystemTime(10_000)
    const onExpire = vi.fn()
    const deadline = new PausableTaskDeadline(5_000, onExpire)

    vi.advanceTimersByTime(2_000)
    deadline.pause('call-a')
    deadline.pause('call-b')
    vi.advanceTimersByTime(60_000)
    deadline.resume('call-a')
    expect(deadline.isPaused()).toBe(true)
    vi.advanceTimersByTime(60_000)
    expect(onExpire).not.toHaveBeenCalled()

    deadline.resumeAll()
    expect(deadline.isPaused()).toBe(false)
    vi.advanceTimersByTime(1_000)
    expect(deadline.activeElapsedMs()).toBe(3_000)

    deadline.dispose()
    vi.advanceTimersByTime(10_000)
    expect(onExpire).not.toHaveBeenCalled()
  })
})
