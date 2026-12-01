import { Context, Service } from '@deepseek-ai/cordis'
import { mkdtemp, rm, writeFile } from 'node:fs/promises'
import { tmpdir } from 'node:os'
import { join } from 'node:path'
import { afterEach, describe, expect, test } from 'vitest'
import { EventTriggersService } from '../src/service.ts'

const roots: string[] = []
const contexts: Context[] = []

afterEach(async () => {
  await Promise.all(contexts.splice(0).map(ctx => ctx.fiber.dispose()))
  await Promise.all(roots.splice(0).map(root => rm(root, { recursive: true, force: true })))
})

describe('event-triggers proactive idea bridge', () => {
  test('forwards delivered event envelopes into assistantProactive.rayIngestIdea with source="event" and autoExplore=false', async () => {
    const root = await mkdtemp(join(tmpdir(), 'event-triggers-proactive-'))
    roots.push(root)
    const watched = join(root, 'signal.txt')
    await writeFile(watched, 'initial\n')

    const ctx = new Context()
    contexts.push(ctx)
    const ingested: Array<Record<string, unknown>> = []

    class FakePolicy extends Service {
      constructor(c: Context) { super(c, 'assistantPolicy') }
      authorize() { return { effect: 'allow', reasonCode: 'rule-allow' } }
    }
    class FakeAutomations extends Service {
      constructor(c: Context) { super(c, 'assistantAutomations') }
      ingestExternal(input: unknown) { return input }
    }
    new FakePolicy(ctx)
    new FakeAutomations(ctx)
    ctx.provide('assistantProactive' as never, {
      rayIngestIdea: (input: Record<string, unknown>) => {
        ingested.push(input)
        return input
      },
    } as never)

    await ctx.plugin(EventTriggersService, {
      databasePath: join(root, 'triggers.sqlite'),
      pollIntervalMs: 1_000,
      pollerEnabled: false,
      allowedFileRoots: [root],
      triggers: [
        {
          id: 'watch-signal',
          kind: 'file',
          enabled: true,
          path: watched,
          fireWhen: 'changed',
          debounceMs: 0,
          cooldownMs: 0,
          automationId: 'auto-watch',
          intake: { summaryLabel: 'Config Watch' },
        },
      ],
    })
    const svc = ctx.get('eventTriggers' as never) as unknown as EventTriggersService

    await svc.pollOnce()
    await writeFile(watched, 'updated content\n')
    await svc.pollOnce()
    await svc.flushPending()

    expect(ingested.length).toBeGreaterThanOrEqual(1)
    expect(ingested[0]).toMatchObject({
      source: 'event',
      topic: 'watch-signal',
      autoExplore: false,
    })
    expect(String(ingested[0]?.title)).toContain('watch-signal')
  })
})
