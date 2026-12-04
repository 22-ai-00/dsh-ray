import { Context } from '@deepseek-ai/cordis'
import type { Agent } from '@deepseek-ai/dsh-agent'
import { AssistantPolicyService } from '@dsh-ray/assistant-policy'
import { mkdtemp, rm } from 'node:fs/promises'
import { tmpdir } from 'node:os'
import { join } from 'node:path'
import { afterEach, describe, expect, test } from 'vitest'
import { AssistantProactiveService } from '../src/index.ts'

const roots: string[] = []
const contexts: Context[] = []

afterEach(async () => {
  await Promise.all(contexts.splice(0).map(ctx => ctx.fiber.dispose()))
  await Promise.all(roots.splice(0).map(root => rm(root, { recursive: true, force: true })))
})

describe('RayCognitiveLoopRuntime owner isolation', () => {
  test('gates ray:proactive-mentions and Ray cognitive tools to eligible owner sessions', async () => {
    const root = await mkdtemp(join(tmpdir(), 'proactive-owner-iso-'))
    roots.push(root)
    const rayHome = join(root, 'ray-home')
    const workspace = join(root, 'ws')
    const ctx = new Context()
    contexts.push(ctx)

    const promptContexts: Array<{
      name: string
      text: (input: { agent?: Agent; scope?: { session?: Agent['session'] } }) => string
    }> = []
    ctx.provide('systemPrompt' as never, {
      context: (opts: { name: string; text: (input: { agent?: Agent; scope?: { session?: Agent['session'] } }) => string }) => {
        promptContexts.push(opts)
        return () => {}
      },
    } as never)
    ctx.provide('tools' as never, {
      register: () => () => {},
    } as never)
    ctx.provide('assistantDelivery' as never, {
      ownsSession: (id: string) => id === 'owner-main',
      isOwnerSessionAgent: (a: { session?: { id?: unknown } }) => String(a?.session?.id ?? '') === 'owner-main',
      hasNonOwnerOrRevokedBinding: (id: string) => id === 'linked-side',
      workerTicketsRuntime: () => ({
        getTicketBySession: (id: string) => (id === 'unhydrated-free-worker' ? { lane: 'free' } : undefined),
      }),
    } as never)

    await ctx.plugin(AssistantPolicyService, {
      databasePath: join(root, 'policy.sqlite'),
      rayHome,
      proposalMaintenanceIntervalMs: 0,
    })
    await ctx.assistantPolicy.raySelf!.whenReady()
    ctx.assistantPolicy.raySelf!.setSessionRole('reflection-1', 'reflection')

    await ctx.plugin(AssistantProactiveService, {
      databasePath: join(root, 'proactive.sqlite'),
      profiles: [],
    })

    const loop = ctx.assistantProactive.rayCognitiveRuntime()!
    const ingested = loop.ingestSignal({
      source: 'conversation',
      title: '性能优化架构思路',
      summary: '优化并发缓存命中率',
      topic: '性能优化',
      interestHint: 0.65,
      ownerValueHint: 0.65,
      autoExplore: false,
    })
    expect(ingested.idea.tier).toBe('natural_mention')

    const makeAgent = (id: string, meta: Record<string, unknown> = {}): Agent => {
      const session = {
        id,
        header: { cwd: workspace, agentPreset: 'standard', ...meta },
        deriveMessages: () => [{
          role: 'user',
          source: { kind: 'user' },
          content: [{ type: 'text', text: '我们来聊聊性能优化和缓存' }],
        }],
      } as unknown as Agent['session']
      return { id, session, ctx } as unknown as Agent
    }

    const owner = makeAgent('owner-main')
    expect(loop.renderNaturalMentionsContext(owner)).toContain('性能优化架构思路')
    const resumedOwner = makeAgent('owner-main', { delegationDepth: 0 })
    expect(loop.renderNaturalMentionsContext(resumedOwner)).toContain('性能优化架构思路')

    ctx.assistantPolicy.raySelf!.setSessionRole('worker-free-1', 'worker-free')
    for (const blocked of [
      makeAgent('linked-side'),
      makeAgent('memory-extract-1'),
      makeAgent('memory-review-1'),
      makeAgent(' Memory-Extract-1 '),
      makeAgent('MEMORY-REVIEW-1'),
      makeAgent('reflection-1'),
      makeAgent('worker-free-1', { delegationDepth: 0 }),
      makeAgent('sub-1', { origin: 'subagent' }),
      makeAgent('sub-depth0', { origin: 'subagent', delegationDepth: 0 }),
      makeAgent('del-1', { delegationDepth: 1 }),
      makeAgent('unhydrated-free-worker', { delegationDepth: 0 }),
    ]) {
      expect(loop.renderNaturalMentionsContext(blocked)).toBe('')
      expect(loop.renderNaturalMentionsContext({ id: String(blocked.session.id), session: blocked.session } as unknown as Agent)).toBe('')
    }
    expect(promptContexts.find(p => p.name === 'ray:proactive-mentions')).toBeUndefined()
  })
})
