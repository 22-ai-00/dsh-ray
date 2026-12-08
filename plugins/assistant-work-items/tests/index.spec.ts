import { Context } from '@deepseek-ai/cordis'
import { AssistantPolicyService } from '@dsh-ray/assistant-policy'
import { readFileSync } from 'node:fs'
import { mkdtemp, readdir, rm } from 'node:fs/promises'
import { tmpdir } from 'node:os'
import { join } from 'node:path'
import { afterEach, describe, expect, test } from 'vitest'
import {
  AssistantWorkItemsService,
  ConfigSchema,
  type Config,
  isActive,
  normalizeConfig,
  WorkItemError,
  version,
} from '../src/index.ts'
import * as entrypoint from '../src/index.ts'

const manifest = JSON.parse(readFileSync(new URL('../package.json', import.meta.url), 'utf8')) as { version: string }
const roots: string[] = []

afterEach(async () => {
  await Promise.all(roots.splice(0).map(root => rm(root, { recursive: true, force: true })))
})

async function location() {
  const root = await mkdtemp(join(tmpdir(), 'assistant-work-items-config-'))
  roots.push(root)
  return { root, databasePath: join(root, 'state', 'state.sqlite'), workRoot: join(root, 'work') }
}

function active(overrides: Record<string, unknown> = {}): Config {
  const now = Date.now()
  return {
    enabled: true,
    mode: 'active',
    databasePath: '/state/work-items.sqlite',
    workRoot: '/state/work',
    workerAutomationId: 'work-items-worker',
    scope: {
      workspace: '/work/alpha',
      preset: 'primary',
      principalId: 'owner:me',
      ownerRouteId: 'route-1',
      expiresAt: now + 3_600_000,
    },
    admission: { allowedKinds: ['review'] },
    ...overrides,
  } as Config
}

describe('dsh-ray-assistant-work-items entrypoint', () => {
  test('exposes stable identity, service and config', () => {
    expect(entrypoint.name).toBe('dsh-ray-assistant-work-items')
    expect(version).toBe(manifest.version)
    expect(entrypoint.default).toBe(AssistantWorkItemsService)
    expect(ConfigSchema).toBe(AssistantWorkItemsService.Config)
  })

  test('defaults to enabled observe mode with passive intake ledger and evaluation ready', async () => {
    const paths = await location()
    const config = normalizeConfig({ databasePath: paths.databasePath, workRoot: paths.workRoot }, Date.now())
    expect(config.enabled).toBe(true)
    expect(config.mode).toBe('observe')
    expect(config.intakeSourceId).toBe('work-items/v1')
    expect(config.workerAutomationId).toBeNull()
    expect(config.scope).toBeNull()
    expect(config.admission).toMatchObject({ allowedKinds: [], maxOpenItems: 8, maxAdmitsPerHour: 4 })
    expect(config.limits).toMatchObject({ leaseMs: 900_000, maxAttempts: 3, maxReportsPerItem: 20, waitingResumeMs: 300_000 })
    expect(config.notifyOn).toEqual(['ready', 'blocked', 'failed'])
    expect(config.settlement.enabled).toBe(true)
    expect(config.sources.foregroundFailures.enabled).toBe(true)
    expect(config.intakeLedger).toMatchObject({ enabled: true, evaluation: { enabled: true } })
    expect(isActive(config)).toBe(false)
    const disabled = normalizeConfig({ enabled: false, databasePath: paths.databasePath, workRoot: paths.workRoot }, Date.now())
    expect(disabled.enabled).toBe(false)
    expect(disabled.sources.foregroundFailures.enabled).toBe(false)
  })

  test('rejects a waitingResumeMs outside its bounded range', async () => {
    const paths = await location()
    const base = { databasePath: paths.databasePath, workRoot: paths.workRoot }
    expect(() => normalizeConfig({ ...base, limits: { waitingResumeMs: 59_999 } }, Date.now())).toThrow(/limits.waitingResumeMs/)
    expect(() => normalizeConfig({ ...base, limits: { waitingResumeMs: 3_600_001 } }, Date.now())).toThrow(/limits.waitingResumeMs/)
    expect(normalizeConfig({ ...base, limits: { waitingResumeMs: 60_000 } }, Date.now()).limits.waitingResumeMs).toBe(60_000)
  })

  test('rejects unknown fields and unsafe paths', async () => {
    const paths = await location()
    expect(() => normalizeConfig({ databasePath: paths.databasePath, workRoot: paths.workRoot, extra: true } as unknown as Config, Date.now()))
      .toThrow(/unknown field extra/)
    expect(() => normalizeConfig({ databasePath: 'relative.sqlite', workRoot: paths.workRoot }, Date.now()))
      .toThrow(/absolute path/)
    expect(() => normalizeConfig({ databasePath: paths.databasePath, workRoot: '/' }, Date.now()))
      .toThrow(/filesystem root/)
    expect(() => normalizeConfig({ databasePath: paths.workRoot, workRoot: paths.workRoot }, Date.now()))
      .toThrow(/must differ/)
  })

  test('active mode fails closed without a worker, owner scope and kind allowlist', () => {
    const now = Date.now()
    expect(() => normalizeConfig(active({ workerAutomationId: undefined }), now)).toThrow(/workerAutomationId/)
    expect(() => normalizeConfig(active({ scope: undefined }), now)).toThrow(/scope/)
    expect(() => normalizeConfig(active({ admission: { allowedKinds: [] } }), now)).toThrow(/allowedKinds/)
    expect(() => normalizeConfig(active({
      scope: { ...active().scope!, expiresAt: now - 1 },
    }), now)).toThrow(/expiresAt/)
  })

  test('accepts observe mode without an active worker automation', async () => {
    const paths = await location()
    const config = normalizeConfig({ databasePath: paths.databasePath, workRoot: paths.workRoot, enabled: true, mode: 'observe' }, Date.now())
    expect(config.enabled).toBe(true)
    expect(config.mode).toBe('observe')
    expect(isActive(config)).toBe(false)
  })

  test('a disabled service opens no directory and reports a neutral health view', async () => {
    const paths = await location()
    const ctx = new Context()
    const service = new AssistantWorkItemsService(ctx, {
      enabled: false,
      databasePath: paths.databasePath,
      workRoot: paths.workRoot,
    })
    expect(service.enabled).toBe(false)
    expect(service.mode).toBe('observe')
    expect(await readdir(paths.root)).toEqual([])
    expect(service.health()).toEqual({
      enabled: false,
      mode: 'observe',
      openItems: 0,
      lastAdmitAt: null,
      lastDispatchAt: null,
      dispatchUnknown: 0,
      workerConnected: false,
      ownerRouteValid: false,
      schedulerWake: { subscribed: false, lastWakeAt: null, lastError: null },
      follows: { open: 0, closed: 0, unresolved: 0, degraded: null },
      authority: { legacy: 0, parked: 0, lastDeniedAt: null, lastDeniedReason: null },
      settlement: {
        enabled: false,
        pending: 0,
        observed: 0,
        unverified: 0,
        degraded: null,
      },
      evaluation: {
        enabled: false,
        connected: false,
        pending: 0,
        exported: 0,
        skipped: 0,
        degraded: null,
      },
    })
    service.close()
    expect(await readdir(paths.root)).toEqual([])
  })

  test('settlement defaults are conservative and host controlled', async () => {
    const paths = await location()
    const config = normalizeConfig({ databasePath: paths.databasePath, workRoot: paths.workRoot }, Date.now())
    expect(config.settlement).toEqual({
      enabled: true,
      windowMs: 604_800_000,
      sweepIntervalMs: 600_000,
      maxSourcesPerSweep: 25,
      maxPendingPerSweep: 10,
      maxSettlementsPerSweep: 10,
    })
  })

  test('settlement bounds reject out of range values and unknown keys', async () => {
    const paths = await location()
    expect(() => normalizeConfig({
      databasePath: paths.databasePath,
      workRoot: paths.workRoot,
      settlement: { windowMs: 1_000 },
    } as unknown as Config, Date.now())).toThrow(/windowMs/)
    expect(() => normalizeConfig({
      databasePath: paths.databasePath,
      workRoot: paths.workRoot,
      settlement: { maxSettlementsPerSweep: 0 },
    } as unknown as Config, Date.now())).toThrow(/maxSettlementsPerSweep/)
    expect(() => normalizeConfig({
      databasePath: paths.databasePath,
      workRoot: paths.workRoot,
      settlement: { windowMs: 604_800_000, extra: true },
    } as unknown as Config, Date.now())).toThrow(/unknown field extra/)
  })

  test('settlement can be disabled without disabling intake', async () => {
    const paths = await location()
    const input: Config = {
      databasePath: paths.databasePath,
      workRoot: paths.workRoot,
      enabled: true,
      mode: 'observe',
      settlement: { enabled: false },
    }
    const config = normalizeConfig(input, Date.now())
    expect(config.settlement.enabled).toBe(false)
    expect(config.settlement.windowMs).toBe(604_800_000)
    expect(isActive(config)).toBe(false)
    const ctx = new Context()
    const service = new AssistantWorkItemsService(ctx, input)
    expect(service.health().settlement.enabled).toBe(false)
    expect(service.settleOutcomes(true)).toEqual({
      skipped: 'disabled',
      degraded: null,
      failed: false,
      scanned: 0,
      settled: 0,
      expired: 0,
      deferred: 0,
      closedByThread: 0,
      followDegraded: null,
      observedItemIds: [],
    })
    service.close()
  })

  test('defaults to active mode with non-expiring local scope and ownerContinuation when RaySelf and Delivery scope hint are available', async () => {
    const paths = await location()
    const ctx = new Context()
    const policy = new AssistantPolicyService(ctx, {
      databasePath: join(paths.root, 'policy.sqlite'),
      rayHome: join(paths.root, 'ray-home'),
      rules: [],
    })
    await policy.raySelf!.whenReady()
    const workspace = join(paths.root, 'workspace')
    ctx.provide('assistantDelivery' as never, {
      defaultDreamingScopeHint: () => ({
        workspace,
        preset: 'primary',
        principalId: 'owner:default',
        ownerRouteId: 'default-owner-route',
        activeRoute: false,
      }),
    } as never)

    const parsed = ConfigSchema({
      databasePath: paths.databasePath,
      workRoot: paths.workRoot,
    })
    const service = new AssistantWorkItemsService(ctx, parsed)
    const internalConfig = (service as unknown as {
      workItemsConfig: ReturnType<typeof normalizeConfig>
    }).workItemsConfig
    expect(service.health()).toMatchObject({ enabled: true, mode: 'active' })
    expect(internalConfig.workerAutomationId).toBe('work-items-worker')
    expect(internalConfig.scope).toEqual({
      workspace,
      preset: 'primary',
      principalId: 'owner:default',
      ownerRouteId: 'default-owner-route',
    })
    expect('expiresAt' in internalConfig.scope!).toBe(false)
    expect(internalConfig.admission.allowedKinds).toEqual([
      'foreground-repair',
      'learning',
      'owner-continuation',
    ])
    expect(internalConfig.ownerContinuation).toEqual({
      enabled: true,
      automationId: 'work-items-owner-continuation',
      allowedTools: ['work_item_claim', 'work_item_read_context', 'work_item_report'],
      budgetId: 'assistant-work-items-continuation',
      budgetAmount: 1,
      maxModelCalls: 12,
      maxToolCalls: 24,
      maxOutputTokens: 4096,
      timeoutMs: 120_000,
    })
    expect('expiresAt' in internalConfig.ownerContinuation!).toBe(false)
    expect(policy.getBudgetConfig('assistant-work-items-continuation')).toMatchObject({
      id: 'assistant-work-items-continuation',
      metric: 'automation-runs',
    })

    // Explicit opt-out (`mode: 'observe'` and `ownerContinuation: { enabled: false }`) is respected
    const observeCtx = new Context()
    new AssistantPolicyService(observeCtx, {
      databasePath: join(paths.root, 'policy-observe.sqlite'),
      rayHome: join(paths.root, 'ray-home'),
      rules: [],
    })
    observeCtx.provide('assistantDelivery' as never, {
      defaultDreamingScopeHint: () => ({
        workspace,
        preset: 'primary',
        principalId: 'owner:default',
        ownerRouteId: 'default-owner-route',
        activeRoute: false,
      }),
    } as never)
    const observeService = new AssistantWorkItemsService(observeCtx, ConfigSchema({
      databasePath: join(paths.root, 'state', 'observe.sqlite'),
      workRoot: join(paths.root, 'work-observe'),
      mode: 'observe',
    }))
    const observeConfig = (observeService as unknown as {
      workItemsConfig: ReturnType<typeof normalizeConfig>
    }).workItemsConfig
    expect(observeService.health().mode).toBe('observe')
    expect(observeConfig.ownerContinuation).toBeUndefined()

    const noContCtx = new Context()
    new AssistantPolicyService(noContCtx, {
      databasePath: join(paths.root, 'policy-nocont.sqlite'),
      rayHome: join(paths.root, 'ray-home'),
      rules: [],
    })
    noContCtx.provide('assistantDelivery' as never, {
      defaultDreamingScopeHint: () => ({
        workspace,
        preset: 'primary',
        principalId: 'owner:default',
        ownerRouteId: 'default-owner-route',
        activeRoute: false,
      }),
    } as never)
    const noContService = new AssistantWorkItemsService(noContCtx, ConfigSchema({
      databasePath: join(paths.root, 'state', 'nocont.sqlite'),
      workRoot: join(paths.root, 'work-nocont'),
      ownerContinuation: { enabled: false },
    }))
    const noContConfig = (noContService as unknown as {
      workItemsConfig: ReturnType<typeof normalizeConfig>
    }).workItemsConfig
    expect(noContService.health().mode).toBe('active')
    expect(noContConfig.ownerContinuation).toBeUndefined()

    await noContCtx.fiber.restart()
    await observeCtx.fiber.restart()
    await ctx.fiber.restart()
  })

  test('stays in observe mode when admission.allowedKinds is explicitly [] and mode is omitted under RaySelf, while explicit active mode still fails closed', async () => {
    const paths = await location()
    const workspace = join(paths.root, 'workspace')
    const setupCtx = async (suffix: string) => {
      const ctx = new Context()
      const policy = new AssistantPolicyService(ctx, {
        databasePath: join(paths.root, `policy-${suffix}.sqlite`),
        rayHome: join(paths.root, `ray-home-${suffix}`),
        rules: [],
      })
      await policy.raySelf!.whenReady()
      ctx.provide('assistantDelivery' as never, {
        defaultDreamingScopeHint: () => ({
          workspace,
          preset: 'primary',
          principalId: 'owner:default',
          ownerRouteId: 'default-owner-route',
          activeRoute: false,
        }),
      } as never)
      return ctx
    }

    const pluginCtx = await setupCtx('plugin')
    const directCtx = await setupCtx('direct')
    const activeFailCtx = await setupCtx('active-fail')
    try {
      await pluginCtx.plugin(entrypoint.default, {
        databasePath: join(paths.root, 'state', 'plugin.sqlite'),
        workRoot: join(paths.root, 'work-plugin'),
        admission: { allowedKinds: [] },
      })
      const pluginService = pluginCtx.get('assistantWorkItems')!
      expect(pluginService.mode).toBe('observe')
      expect(pluginService.health().mode).toBe('observe')

      const directService = new AssistantWorkItemsService(
        directCtx,
        ConfigSchema({
          databasePath: join(paths.root, 'state', 'direct.sqlite'),
          workRoot: join(paths.root, 'work-direct'),
          admission: { allowedKinds: [] },
        }),
      )
      expect(directService.mode).toBe('observe')
      expect(directService.health().mode).toBe('observe')

      try {
        new AssistantWorkItemsService(
          activeFailCtx,
          ConfigSchema({
            databasePath: join(paths.root, 'state', 'active-fail.sqlite'),
            workRoot: join(paths.root, 'work-active-fail'),
            mode: 'active',
            admission: { allowedKinds: [] },
          }),
        )
        expect.unreachable('expected kind-rejected error')
      } catch (error) {
        expect(error).toBeInstanceOf(WorkItemError)
        expect((error as WorkItemError).code).toBe('kind-rejected')
      }
    } finally {
      await activeFailCtx.fiber.restart()
      await directCtx.fiber.restart()
      await pluginCtx.fiber.restart()
    }
  })
})
