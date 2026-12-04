import { createHash } from 'node:crypto'
import { mkdtemp, rm } from 'node:fs/promises'
import { tmpdir } from 'node:os'
import { join } from 'node:path'
import { Context } from '@deepseek-ai/cordis'
import type { Agent } from '@deepseek-ai/dsh-agent'
import AgentLoop from '@deepseek-ai/dsh-agent-loop'
import { mountAgentLoopTestDependencies } from '@deepseek-ai/dsh-agent-loop-testkit'
import {
  LlmAdapter,
  ReasoningEffortId,
  type GenerateOptions,
  type LlmResolvedModelInfo,
  type StreamChunk,
} from '@deepseek-ai/dsh-llm'
import { AssistantPolicyService } from '@dsh-ray/assistant-policy'
import { afterEach, describe, expect, test } from 'vitest'
import { AssistantAutomationsService } from '../src/service.ts'

const roots: string[] = []
const contexts: Context[] = []

afterEach(async () => {
  await Promise.all(contexts.splice(0).map(ctx => ctx.fiber.dispose()))
  await Promise.all(roots.splice(0).map(root => rm(root, { recursive: true, force: true })))
})

class CaptureAdapter extends LlmAdapter {
  readonly requests: GenerateOptions[] = []
  override async resolveModel(provider: string, model: string): Promise<LlmResolvedModelInfo> {
    return {
      provider,
      id: model,
      name: model,
      inputModalities: ['text'],
      reasoning: { defaultEffort: ReasoningEffortId('low'), efforts: [{ id: ReasoningEffortId('low'), name: 'low' }] },
    }
  }
  override async * stream(request: GenerateOptions): AsyncIterable<StreamChunk> {
    this.requests.push(request)
    yield { type: 'block-start', index: 0, blockType: 'text' }
    yield { type: 'text-delta', index: 0, text: 'Done external check' }
    yield { type: 'block-end', index: 0, block: { type: 'text', text: 'Done external check' } }
    yield { type: 'usage', usage: { inputTokens: 4, outputTokens: 2 } }
    yield { type: 'finish', reason: { kind: 'stop' } }
  }
}

describe('SM2 assistant-automations external event trigger quarantine and taint', () => {
  test('wraps externalEvent triggers in <untrusted kind="event-trigger"> and marks execution session tainted', async () => {
    const root = await mkdtemp(join(tmpdir(), 'sm2-auto-ext-'))
    roots.push(root)
    const ctx = new Context()
    contexts.push(ctx)
    await mountAgentLoopTestDependencies(ctx, { systemPrompt: { personaPrefix: '' } })
    ctx.provide('agentPresets' as never, {
      resolve: async (id?: string) => ({ id: id ?? 'primary' }),
      mount: async (_ctx: Agent['ctx'], id?: string) => ({ id: id ?? 'primary' }),
    } as never)
    await ctx.plugin(AssistantPolicyService, {
      databasePath: join(root, 'policy.sqlite'),
      rules: [
        { id: 'bg-auto', effect: 'allow', subject: { kind: 'background', id: '*' },
          actions: ['execute', 'reconcile', 'run-dry'], resource: { kind: 'automation', id: '*' }, context: { initiators: ['background'] } },
        { id: 'ext-ingest', effect: 'allow', subject: { kind: 'external', id: 'webhook:github' },
          actions: ['ingest'], resource: { kind: 'automation', id: '*' }, context: { initiators: ['external'] } },
      ],
    })

    const adapter = new CaptureAdapter()
    ctx.llm.registerAdapter(['mock'], adapter)
    await ctx.plugin(AgentLoop, { agents: [] })

    let capturedSessionId: string | undefined
    const policy = ctx.assistantPolicy
    ctx.on('agent/created', ({ agent }) => {
      capturedSessionId = String(agent.session.id)
      agent.session.append('approval/policy', { policy: 'never' })
      agent.session.append('assistant-policy/approval-reviewer', { reviewer: 'none' })
      ;(agent.session.append as unknown as (t: string, d: unknown) => void)('sandbox/mode', { mode: 'danger-full-access' })
    })

    await ctx.plugin(AssistantAutomationsService, {
      databasePath: join(root, 'automations.sqlite'),
      runsPath: join(root, 'runs'),
      schedulerEnabled: false,
      allowUnbudgetedExecution: true,
    })
    const service = ctx.assistantAutomations

    const automationId = 'auto-ext-event'
    service.reconcileSystem({
      owner: 'system:webhook',
      automationId,
      idempotencyKey: 'seed-ext-auto-1',
      definition: {
        name: 'Handle GitHub Webhook',
        schedule: { kind: 'at', at: '2099-01-01T00:00:00.000Z' },
        workspace: root,
        agentPreset: 'primary',
        principal: 'owner:local',
        timeoutMs: 10_000,
        misfire: { kind: 'latest' },
        overlap: 'skip',
        retrySafety: 'never',
        maxRetries: 0,
        provider: 'mock',
        model: 'mock-fast',
        prompt: 'Inspect incoming external event.',
        allowedTools: [],
        maxToolCalls: 0,
        maxOutputTokens: 128,
      },
    })

    const occurredAt = Date.now()
    const obsDigest = createHash('sha256').update('payload-1').digest('hex')
    service.ingestExternal({
      sourceId: 'webhook:github',
      automationId,
      eventId: 'evt-1',
      occurredAt,
      envelope: {
        protocol: 'dsh-external-event/v1',
        source: { id: 'webhook:github', kind: 'webhook', version: '1', configDigest: 'b'.repeat(64) },
        event: { id: 'evt-1', occurredAt, receivedAt: occurredAt },
        observation: { digest: obsDigest, revision: 'rev-1', timeBasis: 'source-signed' },
        trust: { method: 'hmac-sha256', content: 'untrusted' },
        target: { automationId },
        deduplicationKey: 'webhook:github:evt-1',
      },
    })
    await service.tick()
    await service.whenIdle()

    expect(adapter.requests.length).toBeGreaterThan(0)
    const userMsg = adapter.requests[0]!.messages.find(m => m.role === 'user')
    const rendered = (userMsg?.content ?? []).map(b => (b.type === 'text' ? b.text : '')).join('\n')
    expect(rendered).toContain('<untrusted kind="event-trigger"')
    expect(rendered).toContain('webhook:github')
    expect(rendered).toContain('evt-1')
    expect(capturedSessionId).toBeDefined()
    const scope = policy.resolveTurnIsolationScope(capturedSessionId)
    expect(scope?.tainted).toBe(true)
    expect(scope?.taintSources).toContain('event-trigger')
    expect(scope?.taintSeqs?.length).toBeGreaterThan(0)
  })
})
