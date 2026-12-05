import { Context } from '@deepseek-ai/cordis'
import { AssistantPolicyService } from '@dsh-ray/assistant-policy'
import { AssistantVerifierService } from '@dsh-ray/assistant-verifier'
import { mkdtemp, rm } from 'node:fs/promises'
import { tmpdir } from 'node:os'
import { join } from 'node:path'
import { afterEach, describe, expect, test } from 'vitest'
import { RayStatefulHotplugService } from '../src/ray-stateful-hotplug.ts'

const roots: string[] = []
const contexts: Context[] = []

afterEach(async () => {
  await Promise.all(contexts.splice(0).map(ctx => ctx.fiber.dispose()))
  await Promise.all(roots.splice(0).map(root => rm(root, { recursive: true, force: true })))
})

describe('plugin-control-plane Ray hotplug telemetry & candidate outcome wiring', () => {
  test('emits capability-invocation, verified-pass, non-veto newly-regressed, and keeps /veto rollback out of newly-regressed', async () => {
    const root = await mkdtemp(join(tmpdir(), 'hotplug-telemetry-'))
    roots.push(root)
    const rayHome = join(root, 'ray-home')
    const ctx = new Context()
    contexts.push(ctx)

    const outcomes: Array<Record<string, unknown>> = []
    const registeredTools = new Map<string, { name: string }>()
    ctx.provide('systemPrompt' as never, { context: () => () => {} } as never)
    ctx.provide('tools' as never, {
      list: () => [...registeredTools.values()],
      view: () => ({ visible: registeredTools }),
      register: (def: { name: string }) => {
        registeredTools.set(def.name, def)
        return () => { registeredTools.delete(def.name) }
      },
    } as never)
    ctx.provide('assistantDelivery' as never, {
      ownsSession: (id: string) => id === 'owner-main',
      isOwnerSessionAgent: (a: { session?: { id?: unknown } }) => String(a?.session?.id ?? '') === 'owner-main',
    } as never)
    ctx.provide('assistantProactive' as never, {
      rayRecordCandidateOutcome: (entry: Record<string, unknown>) => {
        outcomes.push(entry)
        return entry
      },
    } as never)

    await ctx.plugin(AssistantPolicyService, {
      databasePath: join(root, 'policy.sqlite'),
      rayHome,
      toolDefaultEffect: 'allow',
      proposalMaintenanceIntervalMs: 0,
    })
    const raySelf = ctx.assistantPolicy.raySelf!
    await raySelf.whenReady()

    await ctx.plugin(AssistantVerifierService, {
      databasePath: join(rayHome, 'state', 'assistant-verifier', 'verification.sqlite'),
      tickIntervalMs: 0,
      authorities: [],
      profiles: [],
      requireAcceptance: false,
    })
    const hotplugSvc = new RayStatefulHotplugService(ctx)
    await hotplugSvc.whenReady()
    const rt = hotplugSvc.getRuntime()!

    const toolSource = [
      'export const name = "ray-self-ping-tool"',
      'export function apply(ctx) {',
      '  ctx.tools.register({ name: "ray_self_ping", description: "ping", parameters: {}, output: { schema: {}, render: () => [] }, execute: async () => ({ ok: true }) })',
      '}',
    ].join('\n')

    const stageRes = await rt.stageAndTrialPlugin({
      slug: 'ping-tool',
      version: '1.0.0',
      kind: 'tool',
      entryFile: 'index.mjs',
      files: [
        { path: 'package.json', content: JSON.stringify({ name: '@ray-self/ping-tool', version: '1.0.0', type: 'module', main: './index.mjs' }) },
        { path: 'index.mjs', content: toolSource },
      ],
      reason: 'test telemetry hotplug',
    })
    expect(stageRes.ok).toBe(true)

    const promo = await rt.promotePluginLive({
      slug: 'ping-tool',
      version: '1.0.0',
      reason: 'verified live promotion',
    })
    expect(promo.promoted).toBe(true)

    const serial = ctx.serial as (ev: string, ...args: unknown[]) => Promise<unknown>
    await serial('tools/execute', {
      name: 'ray_self_ping',
      agent: { id: 'lead', session: { id: 'owner-main', header: { cwd: root, origin: 'interactive' } } },
    }, async () => ({ isError: false }))

    await rt.rollbackPluginLive('ping-tool', 'owner vetoed self tool', {
      isOwnerVeto: true,
    })

    let report = raySelf.growthReport()
    expect(report.proactiveValue.selfCapabilityInvocations).toBe(1)
    expect(report.ownerService.newlyRegressedCount).toBe(0)

    await rt.stageAndTrialPlugin({
      slug: 'ping-tool',
      version: '1.0.1',
      kind: 'tool',
      entryFile: 'index.mjs',
      files: [
        { path: 'package.json', content: JSON.stringify({ name: '@ray-self/ping-tool', version: '1.0.1', type: 'module', main: './index.mjs' }) },
        { path: 'index.mjs', content: toolSource },
      ],
      reason: 'v2 test',
    })
    await rt.promotePluginLive({ slug: 'ping-tool', version: '1.0.1', reason: 'v2 promo' })
    await rt.rollbackPluginLive('ping-tool', 'regression detected', { isOwnerVeto: false })

    report = raySelf.growthReport()
    expect(report.ownerService.newlyRegressedCount).toBe(1)
    expect(outcomes.some(o => o.disposition === 'vetoed')).toBe(true)
    expect(outcomes.some(o => o.disposition === 'rolled_back')).toBe(true)
    expect(outcomes.some(o => o.disposition === 'adopted')).toBe(true)
  })
})
