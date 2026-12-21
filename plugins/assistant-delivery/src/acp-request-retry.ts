import type { Agent } from '@deepseek-ai/dsh-agent'
import type { AssistantStreamRecord } from '@deepseek-ai/dsh-llm'

export const ACP_RETRYABLE_PROVIDERS: ReadonlySet<string> = new Set([
  'agy-agent',
  'traex-agent',
])

export const ACP_TRANSIENT_FAILURE_CODES: ReadonlySet<string> = new Set([
  'ACP_PROTOCOL_ERROR',
  'ACP_PROCESS_FAILED',
])

export const DEFAULT_ACP_MAX_RETRIES_PER_STEP = 2
export const DEFAULT_ACP_RETRY_BASE_DELAY_MS = 750

export interface AcpTransientRequestRetryOptions {
  readonly maxRetriesPerStep?: number | undefined
  readonly baseDelayMs?: number | undefined
  readonly logger?: { warn(message: string): void } | undefined
}

function hasAttemptEmittedOutput(stream: readonly AssistantStreamRecord[]): boolean {
  for (const record of stream) {
    if (record.type === 'text-chunks') {
      if (record.texts.some(text => text.length > 0)) return true
      continue
    }
    if (record.type === 'tool-call-chunks') {
      return true
    }
    if (record.type === 'chunk') {
      if (record.chunk.type === 'text-delta' && record.chunk.text.length > 0) return true
      if (record.chunk.type === 'tool-call-delta') return true
    }
  }
  return false
}

function stepHasCommittedEffectsOrStreamedOutput(agent: Agent, turn: number, step: number): boolean {
  const events = agent.session.snapshotEvents()
  for (let index = events.length - 1; index >= 0; index -= 1) {
    const event = events[index]!
    const data = event.data as { turn?: number; step?: number; stream?: readonly AssistantStreamRecord[] } | undefined
    if (typeof data?.turn === 'number' && data.turn < turn) break
    if (data?.turn !== turn) continue
    if (event.type === 'assistant/message' || event.type === 'tool/call') {
      if (data.step === step) return true
      continue
    }
    if (event.type === 'assistant/attempt' && data.step === step) {
      if (Array.isArray(data.stream) && hasAttemptEmittedOutput(data.stream)) {
        return true
      }
      // Only inspect the most recent failed attempt for this step.
      break
    }
    if (event.type === 'step/start' && data.step === step) {
      break
    }
  }
  return false
}

function delayWithAbort(delayMs: number, signal: AbortSignal): Promise<boolean> {
  if (signal.aborted) return Promise.resolve(false)
  if (delayMs <= 0) return Promise.resolve(true)
  return new Promise<boolean>(resolve => {
    const onAbort = (): void => {
      clearTimeout(timer)
      resolve(false)
    }
    const timer = setTimeout(() => {
      signal.removeEventListener('abort', onAbort)
      resolve(!signal.aborted)
    }, delayMs)
    timer.unref?.()
    signal.addEventListener('abort', onAbort, { once: true })
  })
}

/**
 * Install bounded per-step automatic retry for side-effect-free external ACP transient failures
 * (`ACP_PROTOCOL_ERROR` / pre-output `ACP_PROCESS_FAILED`) on `agy-agent` and `traex-agent`.
 *
 * Both stateless bridge (`traex-agent`) and native persistent (`agy-agent`, where DSH still owns
 * every tool execution via the inventory-only loopback MCP server) preserve side-effect-free
 * pre-output retry safety: when a step fails before any assistant text delta or tool call is
 * emitted, retrying that single model request avoids aborting long multi-step turns on stochastic
 * protocol or transport glitches.
 */
export function installAcpTransientRequestRetry(
  agentCtx: Agent['ctx'],
  options?: AcpTransientRequestRetryOptions,
): () => void {
  const maxRetriesPerStep = Math.max(0, options?.maxRetriesPerStep ?? DEFAULT_ACP_MAX_RETRIES_PER_STEP)
  const baseDelayMs = Math.max(0, options?.baseDelayMs ?? DEFAULT_ACP_RETRY_BASE_DELAY_MS)
  const retriesByStep = new Map<string, number>()

  return agentCtx.on('agent/request-error', async (payload, next) => {
    const downstream = await next()
    if (downstream?.kind === 'retry' || payload.signal.aborted) return downstream
    if (maxRetriesPerStep === 0) return downstream
    if (!ACP_RETRYABLE_PROVIDERS.has(payload.provider)) return downstream
    const code = payload.failure.code
    if (code === undefined || !ACP_TRANSIENT_FAILURE_CODES.has(code)) return downstream
    if (stepHasCommittedEffectsOrStreamedOutput(payload.agent, payload.turn, payload.step)) {
      return downstream
    }

    const key = `${payload.turn}:${payload.step}`
    const used = retriesByStep.get(key) ?? 0
    if (used >= maxRetriesPerStep) return downstream
    const attempt = used + 1
    retriesByStep.set(key, attempt)

    options?.logger?.warn(
      `assistant-delivery: retrying transient ACP step failure (provider=${payload.provider}, code=${code}, turn=${payload.turn}, step=${payload.step}, retry=${attempt}/${maxRetriesPerStep})`,
    )
    const waited = await delayWithAbort(baseDelayMs * attempt, payload.signal)
    if (!waited || payload.signal.aborted) return downstream
    return { kind: 'retry' }
  })
}
