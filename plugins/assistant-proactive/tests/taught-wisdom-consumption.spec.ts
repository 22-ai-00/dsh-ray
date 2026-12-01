import { Context } from '@deepseek-ai/cordis'
import type { StreamChunk } from '@deepseek-ai/dsh-llm'
import { AssistantPolicyService } from '@dsh-ray/assistant-policy'
import { mkdirSync, writeFileSync } from 'node:fs'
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

function makeTextStream(text: string, tokens = 24): AsyncIterable<StreamChunk> {
  return (async function* () {
    yield { type: 'block-start', index: 0, blockType: 'text' }
    yield { type: 'text-delta', index: 0, text }
    yield { type: 'block-end', index: 0, block: { type: 'text', text } }
    yield { type: 'usage', usage: { inputTokens: Math.floor(tokens / 2), outputTokens: tokens - Math.floor(tokens / 2), totalTokens: tokens } }
    yield { type: 'finish', reason: { kind: 'stop' } }
  })()
}

describe('RayCognitiveLoopRuntime taught memory & reflection consumption', () => {
  test('loads taught-memories.jsonl & reflections/taught.jsonl tolerating corrupt lines, invalidates on teaching pack import, and injects taught wisdom into synthesizeReflectionWithLlm', async () => {
    const root = await mkdtemp(join(tmpdir(), 'proactive-taught-'))
    roots.push(root)
    const rayHome = join(root, 'ray-home')
    const teacherHome = join(root, 'teacher-home')
    const packDir = join(root, 'teach-pack')
    const ctx = new Context()
    contexts.push(ctx)

    const capturedPrompts: string[] = []
    ctx.provide('systemPrompt' as never, { context: () => () => {} } as never)
    ctx.provide('tools' as never, { register: () => () => {} } as never)
    ctx.provide('llm' as never, {
      listProviders: () => [{ id: 'mock' }],
      listModels: async () => [{ id: 'ray-fast' }],
      stream: (opts: { messages?: Array<{ content?: Array<{ text?: string }> }> }) => {
        const text = (opts.messages ?? [])
          .flatMap(m => m.content ?? [])
          .map(b => b.text ?? '')
          .join('\n')
        capturedPrompts.push(text)
        return makeTextStream(JSON.stringify({ summary: 'Combined reflection with taught wisdom' }), 24)
      },
    } as never)

    await ctx.plugin(AssistantPolicyService, {
      databasePath: join(root, 'policy.sqlite'),
      rayHome,
      proposalMaintenanceIntervalMs: 0,
    })
    const raySelf = ctx.assistantPolicy.raySelf!
    await raySelf.whenReady()

    // Seed initial pre-existing taught files with corrupt lines
    mkdirSync(join(rayHome, 'state'), { recursive: true })
    mkdirSync(join(rayHome, 'reflections'), { recursive: true })
    writeFileSync(
      join(rayHome, 'state', 'taught-memories.jsonl'),
      [
        '{corrupt memory json',
        JSON.stringify({
          id: 'tm-init',
          kind: 'semantic',
          content: 'PostgreSQL wal_keep_size 调优经验：避免归档堆积',
          provenance: { origin: 'taught', teacherRayId: 'teacher-1', teacherName: '苍溟老师' },
          createdAt: 1_700_000_001_000,
        }),
      ].join('\n') + '\n',
      'utf8',
    )
    writeFileSync(
      join(rayHome, 'reflections', 'taught.jsonl'),
      [
        'broken line',
        JSON.stringify({
          reflectionId: 'tr-init',
          cadence: 'weekly-review',
          summary: '每周复盘：PostgreSQL archive_timeout 需与检查点协同校准',
          provenance: { origin: 'taught', teacherRayId: 'teacher-1', teacherName: '苍溟老师' },
          createdAt: 1_700_000_002_000,
        }),
      ].join('\n') + '\n',
      'utf8',
    )

    await ctx.plugin(AssistantProactiveService, {
      databasePath: join(root, 'proactive.sqlite'),
      profiles: [],
    })
    const loop = ctx.assistantProactive.rayCognitiveRuntime()!

    // Corrupt lines skipped; valid taught records loaded with provenance
    const refls = loop.listTaughtReflections()
    const mems = loop.listTaughtMemories()
    expect(refls).toHaveLength(1)
    expect(refls[0]?.provenance.teacherName).toBe('苍溟老师')
    expect(mems).toHaveLength(1)
    expect(mems[0]?.provenance.teacherRayId).toBe('teacher-1')

    const relevance = loop.findRelevantTaughtWisdom('archive_timeout wal_keep_size')
    expect(relevance.reflections.some(r => r.summary.includes('archive_timeout'))).toBe(true)
    expect(relevance.memories.some(m => m.content.includes('wal_keep_size'))).toBe(true)

    const initialIdeasCount = loop.listIdeas().length
    const initialCap = loop.summary().tuning.dailyNaturalMentionCap

    // Trigger reflection and verify taught wisdom is passed into LLM synthesis prompt
    const reflRes = loop.runReflection('aftertaste', {
      conversationNote: '讨论 PostgreSQL archive_timeout 与 wal_keep_size 配置',
      seedTopics: ['archive_timeout'],
    })
    expect(reflRes.ok).toBe(true)
    // Allow background LLM reflection task to finish before calling dispose()
    for (let i = 0; i < 40 && loop.schedulerStatus().inFlightTasks > 0; i += 1) {
      await new Promise(resolve => setTimeout(resolve, 10))
    }
    await loop.dispose()
    expect(capturedPrompts.some(p =>
      p.includes('[传授自 苍溟老师')
      && p.includes('archive_timeout')
      && p.includes('wal_keep_size'),
    )).toBe(true)
    // Verify ray_ideas & dailyNaturalMentionCap were not unexpectedly mutated by taught wisdom loading
    expect(initialCap).toBe(3)
    expect(initialIdeasCount).toBe(0)

    // Test cache invalidation via importTeachingPack on a fresh proactive instance
    const ctxTeacher = new Context()
    contexts.push(ctxTeacher)
    await ctxTeacher.plugin(AssistantPolicyService, {
      databasePath: join(root, 'teacher-policy.sqlite'),
      rayHome: teacherHome,
      proposalMaintenanceIntervalMs: 0,
    })
    await ctxTeacher.assistantPolicy.raySelf!.whenReady()
    ctxTeacher.assistantPolicy.raySelf!.evolveSelfModel({ name: '青鸾导师', reason: 'teacher' })
    mkdirSync(join(teacherHome, 'reflections'), { recursive: true })
    writeFileSync(
      join(teacherHome, 'reflections', 'stage-review.jsonl'),
      `${JSON.stringify({
        reflectionId: 'tr-pack-2',
        cadence: 'stage-review',
        summary: 'STAGE_TAUGHT_WISDOM_CANARY_99 阶段传授反思',
      })}\n`,
      'utf8',
    )
    ctxTeacher.assistantPolicy.raySelf!.exportTeachingPack(packDir)

    const ctx2 = new Context()
    contexts.push(ctx2)
    ctx2.provide('systemPrompt' as never, { context: () => () => {} } as never)
    ctx2.provide('tools' as never, { register: () => () => {} } as never)
    await ctx2.plugin(AssistantPolicyService, {
      databasePath: join(root, 'policy2.sqlite'),
      rayHome,
      proposalMaintenanceIntervalMs: 0,
    })
    await ctx2.assistantPolicy.raySelf!.whenReady()
    await ctx2.plugin(AssistantProactiveService, {
      databasePath: join(root, 'proactive2.sqlite'),
      profiles: [],
    })
    const loop2 = ctx2.assistantProactive.rayCognitiveRuntime()!
    // Prime cache before importTeachingPack
    expect(loop2.listTaughtReflections().some(r => r.summary.includes('STAGE_TAUGHT_WISDOM_CANARY_99'))).toBe(false)

    await ctx2.assistantPolicy.raySelf!.importTeachingPack(packDir)
    expect(loop2.listTaughtReflections().some(r => r.summary.includes('STAGE_TAUGHT_WISDOM_CANARY_99'))).toBe(true)
  })
})
