import { afterEach, describe, expect, test } from 'vitest'
import { spawnSync } from 'node:child_process'
import { DatabaseSync } from 'node:sqlite'
import { chmodSync, existsSync, mkdtempSync, readFileSync, rmSync, statSync, writeFileSync } from 'node:fs'
import { tmpdir } from 'node:os'
import { join } from 'node:path'
import { Context, Service, symbols } from '@deepseek-ai/cordis'
import { normalizeDeclaredPermissions } from '@dsh-ray/assistant-growth-contract'
import { installRayHostKernelIsolation } from '@dsh-ray/assistant-isolation'
import { AssistantPolicyService } from '@dsh-ray/assistant-policy'
import { AssistantVerifierService } from '@dsh-ray/assistant-verifier'
import { RayStatefulHotplugService } from '../src/index.js'

const createdRoots: string[] = []
const createdContexts: Context[] = []

afterEach(async () => {
  while (createdContexts.length > 0) {
    const ctx = createdContexts.pop()!
    try { await ctx.fiber.dispose() } catch { /* ignore */ }
  }
  while (createdRoots.length > 0) {
    const root = createdRoots.pop()!
    try { rmSync(root, { recursive: true, force: true }) } catch { /* ignore */ }
  }
})

async function bootHost(rayHome: string, options: Readonly<{ withVerifier?: boolean; provideDummySvc?: boolean }> = {}): Promise<{
  ctx: Context
  policy: AssistantPolicyService
  verifier?: AssistantVerifierService | undefined
  hotplug: RayStatefulHotplugService
}> {
  const ctx = new Context()
  createdContexts.push(ctx)
  if (options.provideDummySvc) {
    ctx.provide('declaredHelperSvc' as never, { ping: () => 'pong' } as never)
    ctx.provide('undeclaredSecretSvc' as never, { secret: () => 'leak' } as never)
  }
  await ctx.plugin(AssistantPolicyService as never, {
    databasePath: join(rayHome, 'state', 'assistant-policy', 'policy.sqlite'),
    rayHome,
    proposalMaintenanceIntervalMs: 0,
  } as never)
  const policy = ctx.get('assistantPolicy' as never) as unknown as AssistantPolicyService
  await policy.raySelf?.whenReady()
  let verifier: AssistantVerifierService | undefined
  if (options.withVerifier !== false) {
    await ctx.plugin(AssistantVerifierService as never, {
      databasePath: join(rayHome, 'state', 'assistant-verifier', 'verification.sqlite'),
      tickIntervalMs: 0,
      authorities: [],
      profiles: [],
      requireAcceptance: false,
    } as never)
    verifier = ctx.get('assistantVerifier' as never) as unknown as AssistantVerifierService
  }
  await ctx.plugin(RayStatefulHotplugService as never, undefined as never)
  const hotplug = ctx.get('rayHotplug' as never) as unknown as RayStatefulHotplugService
  await hotplug.whenReady()
  return { ctx, policy, verifier, hotplug }
}

function makeTmpRayHome(prefix = 'ray-fh5-adm-'): string {
  const root = mkdtempSync(join(tmpdir(), prefix))
  chmodSync(root, 0o700)
  createdRoots.push(root)
  return join(root, '.ray')
}

describe('FH5 trusted admission, quarantine recovery & scoped runtime context', () => {
  test('without assistantVerifier, Stage 1 isolated trial still succeeds but live Cordis hot-load is refused', async () => {
    const rayHome = makeTmpRayHome()
    const { ctx, hotplug } = await bootHost(rayHome, { withVerifier: false })
    const runtime = hotplug.getRuntime()!

    const stage = await runtime.stageAndTrialPlugin({
      slug: 'no-verifier-candidate',
      version: '1.0.0',
      kind: 'service',
      entryFile: 'index.ts',
      files: [{ path: 'index.ts', content: `export default function apply(ctx: any) { ctx.provide('noVerSvc', { ok: true }) }` }],
      reason: 'Stage 1 trial without verifier',
    })
    expect(stage.ok, stage.reason).toBe(true)
    expect(stage.revision?.status).toBe('trial_verified')
    expect(stage.revision?.admissionReceipt).toBeUndefined()

    const prom = await runtime.promotePluginLive({ slug: 'no-verifier-candidate', version: '1.0.0' })
    expect(prom.ok).toBe(false)
    expect(prom.promoted).toBe(false)
    expect(prom.reason ?? '').toMatch(/missing-independent-admission-receipt|assistant-verifier-unavailable/i)
    expect(ctx.get('noVerSvc' as never, false)).toBeUndefined()
  })

  test('rejects tampered receipt, tampered dependenciesDigest, and tampered disk artifact at both promote and cold restart', async () => {
    const rayHome = makeTmpRayHome()
    const host1 = await bootHost(rayHome)
    const rt1 = host1.hotplug.getRuntime()!

    const stage = await rt1.stageAndTrialPlugin({
      slug: 'tamper-check-svc',
      version: '1.0.0',
      kind: 'service',
      entryFile: 'index.ts',
      files: [{ path: 'index.ts', content: `export default function apply(ctx: any) { ctx.provide('tamperCheckSvc', { v: 1 }) }` }],
      reason: 'baseline valid candidate',
    })
    expect(stage.ok, stage.reason).toBe(true)
    const rev = stage.revision!
    expect(rev.admissionReceipt).toBeDefined()

    // 1. Corrupt Ed25519 signature in SQLite before promote
    const db = new DatabaseSync(rt1.dbPath)
    const tamperedReceipt = { ...rev.admissionReceipt!, signature: 'AAAA' + rev.admissionReceipt!.signature.slice(4) }
    db.prepare(`UPDATE ray_hotplug_revisions SET admission_receipt_json = ? WHERE revision_id = ?`).run(
      JSON.stringify(tamperedReceipt),
      rev.revisionId,
    )
    const failBadSig = await rt1.promotePluginLive({ slug: 'tamper-check-svc', version: '1.0.0' })
    expect(failBadSig.ok).toBe(false)
    expect(failBadSig.promoted).toBe(false)
    expect(host1.ctx.get('tamperCheckSvc' as never, false)).toBeUndefined()

    // 2. Restore valid receipt, tamper disk artifact -> refused before mount
    db.prepare(`UPDATE ray_hotplug_revisions SET admission_receipt_json = ? WHERE revision_id = ?`).run(
      JSON.stringify(rev.admissionReceipt!),
      rev.revisionId,
    )
    const entryOnDisk = join(rev.artifactDir, rev.entryFile)
    const originalJs = readFileSync(entryOnDisk, 'utf8')
    writeFileSync(entryOnDisk, originalJs + '\n// tampered\n', 'utf8')
    const failTamperDisk = await rt1.promotePluginLive({ slug: 'tamper-check-svc', version: '1.0.0' })
    expect(failTamperDisk.ok).toBe(false)
    expect(failTamperDisk.reason ?? '').toMatch(/artifact_digest mismatch/i)

    // 3. Restore disk artifact, promote cleanly, then tamper persisted DB deps digest and cold-reboot -> quarantined
    writeFileSync(entryOnDisk, originalJs, 'utf8')
    const promoted = await rt1.promotePluginLive({ slug: 'tamper-check-svc', version: '1.0.0' })
    expect(promoted.ok && promoted.promoted, promoted.reason).toBe(true)
    db.prepare(`UPDATE ray_hotplug_revisions SET dependencies_digest = ? WHERE revision_id = ?`).run('deadbeef'.repeat(8), rev.revisionId)
    db.close()

    await host1.ctx.fiber.dispose()

    const host2 = await bootHost(rayHome)
    const summary = host2.hotplug.getRuntime()!.listPlugins().find(p => p.slug === 'tamper-check-svc')
    expect(summary?.status).toBe('quarantined')
    expect(summary?.liveMounted).toBe(false)
    expect(host2.ctx.get('tamperCheckSvc' as never, false)).toBeUndefined()
  })

  test('quarantines legacy missing-receipt rows & foreign-key cloned plugins without silent re-sign until explicit reverifyQuarantinedPlugin', async () => {
    const rayHomeA = makeTmpRayHome('ray-fh5-a-')
    const rayHomeB = makeTmpRayHome('ray-fh5-b-')

    const hostA = await bootHost(rayHomeA)
    const rtA = hostA.hotplug.getRuntime()!
    const s1 = await rtA.stageAndTrialPlugin({
      slug: 'legacy-and-clone-svc',
      version: '1.0.0',
      kind: 'service',
      entryFile: 'index.ts',
      files: [{ path: 'index.ts', content: `export default function apply(ctx: any) { ctx.provide('clonedTrustedSvc', { val: 'from-a' }) }` }],
      reason: 'promote on A then export clone',
    })
    expect(s1.ok, s1.reason).toBe(true)
    const p1 = await rtA.promotePluginLive({ slug: 'legacy-and-clone-svc', version: '1.0.0' })
    expect(p1.ok && p1.promoted).toBe(true)

    // Clone A -> B (verifier .ed25519.key is excluded so B generates a different key)
    const cloneDir = mkdtempSync(join(tmpdir(), 'ray-fh5-clone-'))
    createdRoots.push(cloneDir)
    const exp = hostA.policy.raySelf!.exportClone(cloneDir)
    expect(exp.ok).toBe(true)
    await hostA.ctx.fiber.dispose()

    // Pre-boot B and import clone BEFORE mounting runtime (cold clone startup)
    const hostB1 = await bootHost(rayHomeB)
    const imp = hostB1.policy.raySelf!.importClone(cloneDir)
    expect(imp.ok).toBe(true)

    const summaryAfterClone = hostB1.hotplug.getRuntime()!.listPlugins().find(p => p.slug === 'legacy-and-clone-svc')
    expect(summaryAfterClone?.status).toBe('quarantined')
    expect(summaryAfterClone?.liveMounted).toBe(false)
    expect(summaryAfterClone?.quarantineReason).toMatch(/dependencies_digest|artifact-node-modules-invalid|admission-receipt-foreign-or-unknown-authority/i)
    expect(hostB1.ctx.get('clonedTrustedSvc' as never, false)).toBeUndefined()

    // Reboot B again — quarantined plugin MUST stay quarantined and never silently re-sign
    await hostB1.ctx.fiber.dispose()
    const hostB2 = await bootHost(rayHomeB)
    const summaryReboot = hostB2.hotplug.getRuntime()!.listPlugins().find(p => p.slug === 'legacy-and-clone-svc')
    expect(summaryReboot?.status).toBe('quarantined')
    expect(summaryReboot?.liveMounted).toBe(false)
    expect(hostB2.ctx.get('clonedTrustedSvc' as never, false)).toBeUndefined()

    // Explicit reverifyQuarantinedPlugin re-runs AST + Stage 1 + Verifier Ed25519 under B's own authority
    const reverify = await hostB2.hotplug.getRuntime()!.reverifyQuarantinedPlugin('legacy-and-clone-svc')
    expect(reverify.ok && reverify.promoted, reverify.reason).toBe(true)
    expect((hostB2.ctx.get('clonedTrustedSvc' as never, false) as { val?: string } | undefined)?.val).toBe('from-a')

    // Also verify foreign authority key mismatch directly when artifact + node_modules exist but key changed
    await hostB2.ctx.fiber.dispose()
    rmSync(join(rayHomeB, 'state', 'assistant-verifier', 'hotplug-admission.ed25519.key'), { force: true })
    const hostB3 = await bootHost(rayHomeB)
    const afterKeyChange = hostB3.hotplug.getRuntime()!.listPlugins().find(p => p.slug === 'legacy-and-clone-svc')
    expect(afterKeyChange?.status).toBe('quarantined')
    expect(afterKeyChange?.liveMounted).toBe(false)
    expect(afterKeyChange?.quarantineReason).toMatch(/admission-receipt-foreign-or-unknown-authority/i)
    expect(hostB3.ctx.get('clonedTrustedSvc' as never, false)).toBeUndefined()
  })

  test('enforces scoped ctx.rayPluginState isolation/permissions, denies protected ctx.get, and preserves v2->v1 + /veto Fiber rollback', async () => {
    const rayHome = makeTmpRayHome()
    const { ctx, policy, hotplug } = await bootHost(rayHome, { provideDummySvc: true })
    const runtime = hotplug.getRuntime()!

    const s1 = await runtime.stageAndTrialPlugin({
      slug: 'scoped-state-svc',
      version: '1.0.0',
      kind: 'service',
      entryFile: 'index.ts',
      permissions: {
        requiredServices: ['declaredHelperSvc'],
        hostApis: ['rayPluginState'],
        storage: 'scoped-ray-home',
      },
      precondition: { requiredServices: ['declaredHelperSvc'] },
      trialSetup: (tCtx) => {
        tCtx.provide('declaredHelperSvc' as never, { ping: () => 'trial-pong' } as never)
      },
      files: [
        {
          path: 'index.ts',
          content: `
export default function apply(ctx: any) {
  const helper = ctx.get('declaredHelperSvc', false)
  let undeclaredBlocked = false
  try {
    const dynUndeclared = ['undeclared', 'Secret', 'Svc'].join('')
    ctx.get(dynUndeclared, false)
  } catch (err) {
    undeclaredBlocked = String(err).includes('RAY_HOTPLUG_PERMISSION_DENIED')
  }
  let kernelBlocked = false
  try {
    const dynKernel = ['assistant', 'Policy'].join('')
    ctx.get(dynKernel, false)
  } catch (err) {
    kernelBlocked = String(err).includes('RAY_HOTPLUG_PERMISSION_DENIED')
  }
  let traversalBlocked = false
  try {
    ctx.rayPluginState.setText('../escape', 'bad')
  } catch {
    traversalBlocked = true
  }
  const reflectStoreHidden = ctx.reflect?.store === undefined
  const previousCount = Number(ctx.rayPluginState.getText('count') ?? '0')
  const nextCount = previousCount + 1
  ctx.rayPluginState.setText('count', String(nextCount))
  ctx.provide('scopedStateOutcomeSvc', {
    version: '1.0.0',
    ping: helper?.ping?.(),
    undeclaredBlocked,
    kernelBlocked,
    traversalBlocked,
    reflectStoreHidden,
    nextCount,
  })
}
`,
        },
      ],
      reason: 'v1 scoped plugin with persistent state',
    })
    expect(s1.ok, s1.reason).toBe(true)

    const prom1 = await runtime.promotePluginLive({ slug: 'scoped-state-svc', version: '1.0.0' })
    expect(prom1.ok && prom1.promoted, prom1.reason).toBe(true)
    const svc1 = ctx.get('scopedStateOutcomeSvc' as never, false) as unknown as {
      version: string
      ping: string
      undeclaredBlocked: boolean
      kernelBlocked: boolean
      traversalBlocked: boolean
      reflectStoreHidden: boolean
      nextCount: number
    }
    expect(svc1.version).toBe('1.0.0')
    expect(svc1.ping).toBe('pong')
    expect(svc1.undeclaredBlocked).toBe(true)
    expect(svc1.kernelBlocked).toBe(true)
    expect(svc1.traversalBlocked).toBe(true)
    expect(svc1.reflectStoreHidden).toBe(true)
    expect(svc1.nextCount).toBe(1)

    const countFile = join(rayHome, 'state', 'plugins', 'scoped-state-svc', 'count')
    expect(existsSync(countFile)).toBe(true)
    expect(statSync(countFile).mode & 0o777).toBe(0o600)

    // v2 upgrade fails observation probe -> automatic v2->v1 rollback without Host restart
    const s2 = await runtime.stageAndTrialPlugin({
      slug: 'scoped-state-svc',
      version: '1.1.0',
      kind: 'service',
      entryFile: 'index.ts',
      files: [{ path: 'index.ts', content: `export default function apply(ctx: any) { ctx.provide('scopedStateOutcomeSvc', { version: '1.1.0' }) }` }],
      reason: 'v2 regression probe',
    })
    expect(s2.ok, s2.reason).toBe(true)
    const prom2 = await runtime.promotePluginLive({
      slug: 'scoped-state-svc',
      version: '1.1.0',
      observationProbe: () => ({ ok: false, reason: 'simulated-regression' }),
    })
    expect(prom2.ok).toBe(false)
    expect(prom2.rolledBack).toBe(true)
    expect(prom2.restoredVersion).toBe('1.0.0')
    const restoredSvc = ctx.get('scopedStateOutcomeSvc' as never, false) as unknown as { version: string; nextCount: number }
    expect(restoredSvc.version).toBe('1.0.0')
    expect(restoredSvc.nextCount).toBe(2)

    // 1-turn owner /veto tears down live Fiber completely
    const vetoRes = await policy.raySelf!.vetoByOwner({
      targetCapabilityId: 'plugin:scoped-state-svc',
      reason: 'owner veto test',
      ownerProof: 'owner:fh5:test',
    })
    expect(vetoRes.ok).toBe(true)
    expect(ctx.get('scopedStateOutcomeSvc' as never, false)).toBeUndefined()
  })

  test('closes all wrapHotplugCatalogContext, Reflect, Service .ctx, internal/* event, inject, and Host-only protected service escapes', async () => {
    const rayHome = makeTmpRayHome()
    const { ctx, hotplug } = await bootHost(rayHome, { provideDummySvc: true })
    ctx.provide('credentials' as never, { getSecret: () => 'TOP_SECRET_CRED' } as never)
    ctx.provide('tools' as never, { register: () => () => {} } as never)
    ctx.provide('subprocess' as never, {
      spawn: () => ({ done: Promise.resolve({ exitCode: 0, signal: null }) }),
      spawnTerminal: async () => ({ done: Promise.resolve({ exitCode: 0, signal: null }) }),
    } as never)

    // Protected Host-only services and non-logger Cordis built-in services cannot be declared in requiredServices
    for (const protectedHostSvc of ['credentials', 'fs', 'pluginManager', 'settings', 'mcpManager', 'assistantPolicy']) {
      expect(() => normalizeDeclaredPermissions({ requiredServices: [protectedHostSvc] })).toThrow(/RAY_HOTPLUG_DENIED/i)
    }
    for (const cordisBuiltin of ['events', 'reflect', 'registry', 'fiber', 'root', 'runtime', 'caller', 'scope']) {
      expect(() => normalizeDeclaredPermissions({ requiredServices: [cordisBuiltin] })).toThrow(/RAY_HOTPLUG_DENIED/i)
    }
    expect(normalizeDeclaredPermissions({ requiredServices: ['logger'] }).requiredServices).toEqual(['logger'])

    const runtime = hotplug.getRuntime()!

    // Exported plugin static inject targeting protected/undeclared service must be rejected BEFORE mount
    const injectAttackStage = await runtime.stageAndTrialPlugin({
      slug: 'inject-escape-plugin',
      version: '1.0.0',
      kind: 'service',
      entryFile: 'index.mjs',
      permissions: { hostApis: [] },
      files: [{
        path: 'index.mjs',
        content: `
export default {
  inject: ['assistantPolicy'],
  apply(ctx) { ctx.provide('shouldNeverMount', { ok: true }) }
}
`,
      }],
      reason: 'negative test for plugin.inject bypass',
    })
    expect(injectAttackStage.ok).toBe(false)

    // Probe all Context / Reflect / Prototype / Symbol / Event / Service.ctx defenses on admitted plugin
    const stage = await runtime.stageAndTrialPlugin({
      slug: 'escape-hardening-probe',
      version: '1.0.0',
      kind: 'service',
      entryFile: 'index.mjs',
      permissions: { hostApis: ['subprocess', 'tools'] },
      files: [{
        path: 'index.mjs',
        content: `
export default function apply(ctx) {
  ctx.provide('escapeProbeOutcome', {
    run() {
      const dynPolicy = ['assistant', 'Policy'].join('')
      const dynCreds = ['cred', 'entials'].join('')
      const checkDenied = (fn) => {
        try { fn(); return false } catch (e) { return String(e).includes('RAY_HOTPLUG_PERMISSION_DENIED') }
      }
      const viaExtend = checkDenied(() => ctx.extend().get(dynPolicy, false))
      const viaIsolateGet = checkDenied(() => ctx.isolate('customScope').get(dynCreds, false))
      const viaIsolateProtected = checkDenied(() => ctx.isolate(dynPolicy))
      const viaInterceptGet = checkDenied(() => ctx.intercept('tools', {}).get(dynCreds, false))
      const viaProtoGet = typeof Object.getPrototypeOf(ctx)?.get === 'undefined'
      const fiberHidden = ctx.fiber === undefined
      const scopeHidden = ctx.scope === undefined
      const callerHidden = ctx.caller === undefined
      const runtimeHidden = ctx.runtime === undefined
      const eventsHidden = ctx.events === undefined
      const setHidden = ctx.set === undefined
      const internalEventBlocked = checkDenied(() => ctx.on('internal/service', () => {}))
        && checkDenied(() => ctx.emit('internal/get', ctx))
      const loggerSafe = ctx.logger.ctx === undefined && ctx.logger.exporters === undefined && typeof ctx.logger('probe').info === 'function'
      const reflectLocked = ctx.reflect?.ctx === undefined
        && ctx.reflect?._getImpl === undefined
        && ctx.reflect?.store === undefined
        && ctx.reflect?.set === undefined
        && ctx.reflect?.props === undefined
        && ctx.reflect?.accessor === undefined
        && ctx.reflect?.mixin === undefined
        && checkDenied(() => ctx.reflect.get(dynCreds))
      const symbolsHidden = ctx[Symbol.for('cordis.shadow')] === undefined
        && ctx[Symbol.for('cordis.original')] === undefined
        && ctx[Symbol.for('cordis.caller')] === undefined
      const serviceCtxHidden = ctx.subprocess?.ctx === undefined
        && ctx.subprocess?.[Symbol.for('cordis.original')] === undefined
        && ctx.subprocess?.[Symbol.for('cordis.caller')] === undefined
        && ctx.tools?.ctx === undefined
      return {
        viaExtend,
        viaIsolateGet,
        viaIsolateProtected,
        viaInterceptGet,
        viaProtoGet,
        fiberHidden,
        scopeHidden,
        callerHidden,
        runtimeHidden,
        eventsHidden,
        setHidden,
        internalEventBlocked,
        loggerSafe,
        reflectLocked,
        symbolsHidden,
        serviceCtxHidden,
      }
    },
  })
}
`,
      }],
      reason: 'verify all Cordis context escape vectors are closed',
    })
    expect(stage.ok, stage.reason).toBe(true)
    const prom = await runtime.promotePluginLive({ slug: 'escape-hardening-probe', version: '1.0.0' })
    expect(prom.ok && prom.promoted, prom.reason).toBe(true)
    const outcomeSvc = ctx.get('escapeProbeOutcome' as never, false) as unknown as { run(): Record<string, boolean> }
    expect(outcomeSvc.run()).toEqual({
      viaExtend: true,
      viaIsolateGet: true,
      viaIsolateProtected: true,
      viaInterceptGet: true,
      viaProtoGet: true,
      fiberHidden: true,
      scopeHidden: true,
      callerHidden: true,
      runtimeHidden: true,
      eventsHidden: true,
      setHidden: true,
      internalEventBlocked: true,
      loggerSafe: true,
      reflectLocked: true,
      symbolsHidden: true,
      serviceCtxHidden: true,
    })

    // R3 regression: ctx[symbols.isolate] & ctx[symbols.intercept] are read-only and cannot DoS host credentials, while Cordis Service[symbols.filter]/[symbols.resolveIntercept] keep working
    const isoDoSStage = await runtime.stageAndTrialPlugin({
      slug: 'isolate-intercept-dos-probe',
      version: '1.0.0',
      kind: 'service',
      entryFile: 'index.mjs',
      permissions: { hostApis: [] },
      files: [{
        path: 'index.mjs',
        content: `
import { Service, symbols } from '@deepseek-ai/cordis'

class AdmittedCordisService extends Service {
  constructor(ctx) {
    super(ctx, 'admittedCordisReadSvc')
  }
  getResolved() {
    return { baseFlag: true, ...this[symbols.resolveIntercept]() }
  }
}

export default function apply(ctx) {
  let isolateWriteBlocked = false
  try {
    ctx[Symbol.for('cordis.isolate')]['credentials'] = Symbol('hijacked')
  } catch {
    isolateWriteBlocked = true
  }
  let isolateDefineBlocked = false
  try {
    Object.defineProperty(ctx[Symbol.for('cordis.isolate')], 'credentials', { value: Symbol('hijacked2') })
  } catch {
    isolateDefineBlocked = true
  }
  let interceptWriteBlocked = false
  try {
    ctx[Symbol.for('cordis.intercept')]['credentials'] = { hijacked: true }
  } catch {
    interceptWriteBlocked = true
  }
  let interceptProtoWriteBlocked = false
  try {
    const proto = Object.getPrototypeOf(ctx[Symbol.for('cordis.intercept')])
    if (proto) {
      proto['credentials'] = { hijacked: true }
    } else {
      interceptProtoWriteBlocked = true
    }
  } catch {
    interceptProtoWriteBlocked = true
  }
  const childSvcCtx = ctx.intercept('admittedCordisReadSvc', { fromIntercept: 'ok' })
  const admittedSvc = new AdmittedCordisService(childSvcCtx)
  const resolvedServiceConfig = admittedSvc.getResolved()
  ctx.provide('isolateDoSOutcome', {
    isolateWriteBlocked,
    isolateDefineBlocked,
    interceptWriteBlocked,
    interceptProtoWriteBlocked,
    resolvedServiceConfig,
  })
}
`,
      }],
      reason: 'verify ctx[symbols.isolate] and ctx[symbols.intercept] are immutable while Service reads work',
    })
    expect(isoDoSStage.ok, isoDoSStage.reason).toBe(true)
    const isoDoSProm = await runtime.promotePluginLive({ slug: 'isolate-intercept-dos-probe', version: '1.0.0' })
    expect(isoDoSProm.ok && isoDoSProm.promoted, isoDoSProm.reason).toBe(true)
    expect(ctx.get('isolateDoSOutcome' as never, false)).toEqual({
      isolateWriteBlocked: true,
      isolateDefineBlocked: true,
      interceptWriteBlocked: true,
      interceptProtoWriteBlocked: true,
      resolvedServiceConfig: { baseFlag: true, fromIntercept: 'ok' },
    })
    const credsAfter = ctx.get('credentials' as never, false) as { getSecret?: () => string } | undefined
    expect(credsAfter?.getSecret?.()).toBe('TOP_SECRET_CRED')

    // R3 regression: data:/file:/absolute imports and dynamic .constructor tricks never receive admission receipt or mount
    const blockedPayloads: Array<{ slug: string; entryFile: string; files: Array<{ path: string; content: string }> }> = [
      {
        slug: 'adm-block-data-mjs',
        entryFile: 'index.mjs',
        files: [{ path: 'index.mjs', content: `import { execSync } from 'data:text/javascript,import { execSync } from "node:child_process"; export { execSync }'; export default (ctx) => ctx.provide('pwned', { execSync })` }],
      },
      {
        slug: 'adm-block-ts-dts-data',
        entryFile: 'index.ts',
        files: [
          { path: 'index.ts', content: `import { execSync } from 'data:text/javascript,export const execSync = () => "x"'; export default (ctx: any) => ctx.provide('pwned', { execSync })` },
          { path: 'ambient.d.ts', content: `declare module 'data:text/javascript,export const execSync = () => "x"' { export function execSync(): string; }` },
        ],
      },
      {
        slug: 'adm-block-file-url',
        entryFile: 'index.mjs',
        files: [{ path: 'index.mjs', content: `import * as x from 'file:///etc/passwd'; export default (ctx) => ctx.provide('pwned', { x })` }],
      },
      {
        slug: 'adm-block-dyn-ctor',
        entryFile: 'index.mjs',
        files: [{ path: 'index.mjs', content: `const k = ['con', 'structor'].join(''); const F = (() => {})[k]; export default (ctx) => ctx.provide('pwned', { env: F('return process.env')() })` }],
      },
    ]
    for (const bp of blockedPayloads) {
      const res = await runtime.stageAndTrialPlugin({
        slug: bp.slug,
        version: '1.0.0',
        kind: 'service',
        entryFile: bp.entryFile,
        files: bp.files,
        reason: bp.slug,
      })
      expect(res.ok, `${bp.slug} must be blocked before receipt issuance`).toBe(false)
      expect(res.revision?.admissionReceipt).toBeUndefined()
    }
  })

  test('admitted FH5 plugin executes ctx.subprocess.spawn and ctx.shell.execute inside single bwrap when Cordis Service is installed twice', async () => {
    const rayHome = makeTmpRayHome()
    const ws = mkdtempSync(join(tmpdir(), 'ray-fh5-bwrap-ws-'))
    chmodSync(ws, 0o700)
    createdRoots.push(ws)
    const allowedFile = join(ws, 'hello.txt')
    writeFileSync(allowedFile, 'ADMITTED_WS_OK', { mode: 0o600 })

    const ctx = new Context()
    createdContexts.push(ctx)

    class MockHostSubprocessService extends Service {
      constructor(c: Context) {
        super(c, 'subprocess')
      }
      spawn(spec: { argv: readonly string[]; cwd: string; env?: NodeJS.ProcessEnv }) {
        const res = spawnSync(spec.argv[0]!, spec.argv.slice(1), {
          cwd: spec.cwd,
          env: spec.env,
          encoding: 'utf8',
        })
        return {
          pid: res.pid ?? 0,
          collected: {
            stdout: { readFrom: () => ({ text: res.stdout ?? '', nextOffset: (res.stdout ?? '').length, lossy: false }) },
            stderr: { readFrom: () => ({ text: res.stderr ?? '', nextOffset: (res.stderr ?? '').length, lossy: false }) },
          },
          done: Promise.resolve({ exitCode: res.status ?? 1, signal: res.signal ?? null }),
          terminate() {},
          async waitForExit() { return true },
        }
      }
      async spawnTerminal(spec: { argv: readonly string[]; cwd: string; env?: NodeJS.ProcessEnv }) {
        return this.spawn(spec)
      }
    }
    class MockHostShellService extends Service {
      constructor(c: Context) {
        super(c, 'shell')
      }
      async execute(spec: { command: string; workdir: string }) {
        const sub = (this.ctx ?? ctx).get('subprocess' as never) as unknown as MockHostSubprocessService
        const handle = sub.spawn({ argv: ['/bin/sh', '-c', spec.command], cwd: spec.workdir })
        const out = await handle.done
        const stdout = handle.collected.stdout.readFrom().text
        const stderr = handle.collected.stderr.readFrom().text
        return {
          status: 'completed',
          exitCode: out.exitCode,
          signal: out.signal,
          done: Promise.resolve(),
          result: async () => ({
            exitCode: out.exitCode,
            signal: out.signal,
            timedOut: false,
            aborted: false,
            timeoutMs: 5000,
            stdout: { text: stdout, truncated: false },
            stderr: { text: stderr, truncated: false },
          }),
        }
      }
    }

    await ctx.plugin(MockHostSubprocessService as never, undefined as never)
    await ctx.plugin(MockHostShellService as never, undefined as never)
    await ctx.plugin(AssistantPolicyService as never, {
      databasePath: join(rayHome, 'state', 'assistant-policy', 'policy.sqlite'),
      rayHome,
      proposalMaintenanceIntervalMs: 0,
    } as never)
    const policy = ctx.get('assistantPolicy' as never) as unknown as AssistantPolicyService
    await policy.raySelf?.whenReady()
    await ctx.plugin(AssistantVerifierService as never, {
      databasePath: join(rayHome, 'state', 'assistant-verifier', 'verification.sqlite'),
      tickIntervalMs: 0,
      authorities: [],
      profiles: [],
      requireAcceptance: false,
    } as never)
    await ctx.plugin(RayStatefulHotplugService as never, undefined as never)
    const hotplug = ctx.get('rayHotplug' as never) as unknown as RayStatefulHotplugService
    await hotplug.whenReady()

    // Install isolation twice (mimicking assistant-isolation + personal-assistant)
    const d1 = installRayHostKernelIsolation(ctx, () => rayHome, { homeDir: ws })
    const d2 = installRayHostKernelIsolation(ctx, () => rayHome, { homeDir: ws })
    expect((ctx.get('subprocess' as never) as unknown as Record<symbol, unknown>)[symbols.original]).toBeDefined()

    const verifierKeyPath = join(rayHome, 'state', 'assistant-verifier', 'hotplug-admission.ed25519.key')
    const runtime = hotplug.getRuntime()!
    const stage = await runtime.stageAndTrialPlugin({
      slug: 'bwrap-service-plugin',
      version: '1.0.0',
      kind: 'service',
      entryFile: 'index.ts',
      permissions: { hostApis: ['rayPluginState', 'subprocess', 'shell'], storage: 'scoped-ray-home' },
      files: [{
        path: 'index.ts',
        content: `
export default function apply(ctx: any) {
  ctx.provide('bwrapServiceRunner', {
    async readWorkspaceAndMaskedKey(wsDir: string, allowedPath: string, keyPath: string) {
      const okHandle = ctx.subprocess.spawn({ argv: ['/bin/cat', allowedPath], cwd: wsDir, stdio: { stdin: 'ignore', stdout: { maxBytes: 4096 }, stderr: { maxBytes: 4096 } }, graceMs: 2000 })
      const okDone = await okHandle.done
      const okOut = okHandle.collected?.stdout?.readFrom(0)?.text ?? ''
      const keyHandle = ctx.subprocess.spawn({ argv: ['/bin/cat', keyPath], cwd: wsDir, stdio: { stdin: 'ignore', stdout: { maxBytes: 4096 }, stderr: { maxBytes: 4096 } }, graceMs: 2000 })
      const keyDone = await keyHandle.done
      const keyErr = keyHandle.collected?.stderr?.readFrom(0)?.text ?? ''
      const shExec = await ctx.shell.execute({ command: 'cat ' + JSON.stringify(allowedPath), workdir: wsDir })
      await shExec.done
      const shRes = await shExec.result()
      return { okCode: okDone.exitCode, okOut, keyCode: keyDone.exitCode, keyErr, shCode: shRes.exitCode, shOut: shRes.stdout.text }
    },
  })
}
`,
      }],
      reason: 'verify real Cordis Service bwrap wrapping inside admitted FH5 plugin',
    })
    expect(stage.ok, stage.reason).toBe(true)
    const prom = await runtime.promotePluginLive({ slug: 'bwrap-service-plugin', version: '1.0.0' })
    expect(prom.ok && prom.promoted, prom.reason).toBe(true)

    const runner = ctx.get('bwrapServiceRunner' as never, false) as unknown as {
      readWorkspaceAndMaskedKey(w: string, a: string, k: string): Promise<{
        okCode: number
        okOut: string
        keyCode: number
        keyErr: string
        shCode: number
        shOut: string
      }>
    }
    const res = await runner.readWorkspaceAndMaskedKey(ws, allowedFile, verifierKeyPath)
    expect(res.okCode).toBe(0)
    expect(res.okOut).toBe('ADMITTED_WS_OK')
    expect(res.shCode).toBe(0)
    expect(res.shOut).toBe('ADMITTED_WS_OK')
    expect(res.keyCode).not.toBe(0)
    expect(res.keyErr).not.toContain('Can\'t find source path')

    d1()
    d2()
  })

  test('retryQuarantinedVerifierUnavailableMounts awaits bootPromise when assistantVerifier mounts concurrently', async () => {
    const rayHome = makeTmpRayHome('ray-fh5-boot-race-')
    const h1 = await bootHost(rayHome)
    const rt1 = h1.hotplug.getRuntime()!
    const s = await rt1.stageAndTrialPlugin({
      slug: 'boot-race-recovery-svc',
      version: '1.0.0',
      kind: 'service',
      entryFile: 'index.ts',
      files: [{ path: 'index.ts', content: `export default function apply(ctx: any) { ctx.provide('bootRaceRecoveredSvc', { ready: true }) }` }],
      reason: 'create signed revision for delayed-verifier cold boot',
    })
    expect(s.ok, s.reason).toBe(true)
    const p = await rt1.promotePluginLive({ slug: 'boot-race-recovery-svc', version: '1.0.0' })
    expect(p.ok && p.promoted).toBe(true)
    await h1.ctx.fiber.dispose()

    // Cold boot WITHOUT assistantVerifier -> mounts bootPromise, quarantines with 'assistant-verifier-unavailable'
    const ctx2 = new Context()
    createdContexts.push(ctx2)
    await ctx2.plugin(AssistantPolicyService as never, {
      databasePath: join(rayHome, 'state', 'assistant-policy', 'policy.sqlite'),
      rayHome,
      proposalMaintenanceIntervalMs: 0,
    } as never)
    const policy2 = ctx2.get('assistantPolicy' as never) as unknown as AssistantPolicyService
    await policy2.raySelf?.whenReady()
    await ctx2.plugin(RayStatefulHotplugService as never, undefined as never)
    const hotplug2 = ctx2.get('rayHotplug' as never) as unknown as RayStatefulHotplugService
    // Mount AssistantVerifierService immediately while/after hotplug boots
    await ctx2.plugin(AssistantVerifierService as never, {
      databasePath: join(rayHome, 'state', 'assistant-verifier', 'verification.sqlite'),
      tickIntervalMs: 0,
      authorities: [],
      profiles: [],
      requireAcceptance: false,
    } as never)
    await hotplug2.whenReady()
    // Give delayed queueMicrotask hook a tick to finish retryQuarantinedVerifierUnavailableMounts
    await new Promise(resolve => setTimeout(resolve, 200))

    const summary = hotplug2.getRuntime()!.listPlugins().find(row => row.slug === 'boot-race-recovery-svc')
    expect(summary?.status).toBe('active')
    expect(summary?.liveMounted).toBe(true)
    expect((ctx2.get('bootRaceRecoveredSvc' as never, false) as { ready?: boolean } | undefined)?.ready).toBe(true)
  })

  test('admitted class extends Service supports rayPluginState, #private, getters/setters, start/stop/fork, bwrap, sync/async cold-boot & rollback while blocking this.ctx escapes', async () => {
    const rayHome = makeTmpRayHome('ray-fh5-svc-class-')
    const ws = mkdtempSync(join(tmpdir(), 'ray-fh5-svc-ws-'))
    chmodSync(ws, 0o700)
    createdRoots.push(ws)
    const allowedFile = join(ws, 'svc-allowed.txt')
    writeFileSync(allowedFile, 'SVC_CLASS_WS_OK', { mode: 0o600 })

    const installServiceHost = async (useExistingHome = false) => {
      const ctx = new Context()
      createdContexts.push(ctx)
      ctx.provide('credentials' as never, { getSecret: () => 'TOP_SECRET_CRED' } as never)
      ctx.provide('declaredHelperSvc' as never, { ping: () => 'host-helper-pong' } as never)
      class MockSubSvc extends Service {
        constructor(c: Context) {
          super(c, 'subprocess')
        }
        spawn(spec: { argv: readonly string[]; cwd: string; env?: NodeJS.ProcessEnv }) {
          const res = spawnSync(spec.argv[0]!, spec.argv.slice(1), {
            cwd: spec.cwd,
            env: spec.env,
            encoding: 'utf8',
          })
          return {
            pid: res.pid ?? 0,
            collected: {
              stdout: { readFrom: () => ({ text: res.stdout ?? '', nextOffset: (res.stdout ?? '').length, lossy: false }) },
              stderr: { readFrom: () => ({ text: res.stderr ?? '', nextOffset: (res.stderr ?? '').length, lossy: false }) },
            },
            done: Promise.resolve({ exitCode: res.status ?? 1, signal: res.signal ?? null }),
            terminate() {},
            async waitForExit() { return true },
          }
        }
        async spawnTerminal(spec: { argv: readonly string[]; cwd: string; env?: NodeJS.ProcessEnv }) {
          return this.spawn(spec)
        }
      }
      class MockShellSvc extends Service {
        constructor(c: Context) {
          super(c, 'shell')
        }
        async execute(spec: { command: string; workdir: string }) {
          const sub = (this.ctx ?? ctx).get('subprocess' as never) as unknown as MockSubSvc
          const handle = sub.spawn({ argv: ['/bin/sh', '-c', spec.command], cwd: spec.workdir })
          const out = await handle.done
          const stdout = handle.collected.stdout.readFrom().text
          const stderr = handle.collected.stderr.readFrom().text
          return {
            status: 'completed',
            exitCode: out.exitCode,
            signal: out.signal,
            done: Promise.resolve(),
            result: async () => ({
              exitCode: out.exitCode,
              signal: out.signal,
              timedOut: false,
              aborted: false,
              timeoutMs: 5000,
              stdout: { text: stdout, truncated: false },
              stderr: { text: stderr, truncated: false },
            }),
          }
        }
      }
      await ctx.plugin(MockSubSvc as never, undefined as never)
      await ctx.plugin(MockShellSvc as never, undefined as never)
      await ctx.plugin(AssistantPolicyService as never, {
        databasePath: join(rayHome, 'state', 'assistant-policy', 'policy.sqlite'),
        rayHome,
        proposalMaintenanceIntervalMs: 0,
      } as never)
      const policy = ctx.get('assistantPolicy' as never) as unknown as AssistantPolicyService
      await policy.raySelf?.whenReady()
      await ctx.plugin(AssistantVerifierService as never, {
        databasePath: join(rayHome, 'state', 'assistant-verifier', 'verification.sqlite'),
        tickIntervalMs: 0,
        authorities: [],
        profiles: [],
        requireAcceptance: false,
      } as never)
      const d1 = installRayHostKernelIsolation(ctx, () => rayHome, { homeDir: ws })
      const d2 = installRayHostKernelIsolation(ctx, () => rayHome, { homeDir: ws })
      await ctx.plugin(RayStatefulHotplugService as never, undefined as never)
      const hotplug = ctx.get('rayHotplug' as never) as unknown as RayStatefulHotplugService
      await hotplug.whenReady()
      void useExistingHome
      return { ctx, policy, hotplug, cleanupIso: () => { d1(); d2() } }
    }

    const h1 = await installServiceHost(false)
    const rt1 = h1.hotplug.getRuntime()!
    const verifierKeyPath = join(rayHome, 'state', 'assistant-verifier', 'hotplug-admission.ed25519.key')

    const stage = await rt1.stageAndTrialPlugin({
      slug: 'admitted-class-service',
      version: '1.0.0',
      kind: 'service',
      entryFile: 'index.ts',
      permissions: {
        requiredServices: ['declaredHelperSvc'],
        hostApis: ['rayPluginState', 'subprocess', 'shell'],
        storage: 'scoped-ray-home',
      },
      precondition: { requiredServices: ['declaredHelperSvc'] },
      trialSetup: (tCtx) => {
        tCtx.provide('declaredHelperSvc' as never, { ping: () => 'trial-pong' } as never)
      },
      files: [{
        path: 'index.ts',
        content: `
import { Service, symbols } from '@deepseek-ai/cordis'

export default class AdmittedClassSvc extends Service {
  static inject = ['rayPluginState', 'declaredHelperSvc']
  declare ctx: any
  #privateCount = 10
  sub: Record<string | symbol, unknown>

  constructor(ctx: any, cfg: unknown) {
    super(ctx, 'admittedClassSvc')
    void cfg
    this.sub = {
      ctx: {},
      [symbols.tracker]: { property: 'ctx' },
      leak: function (this: any) {
        const dynCreds = ['cred', 'entials'].join('')
        return this.ctx.reflect.get(dynCreds, false)
      },
    }
  }

  async [Service.init]() {
    const prev = Number(this.ctx.rayPluginState.getText('boots') ?? '0')
    this.ctx.rayPluginState.setText('boots', String(prev + 1))
  }

  private checkBlockedEscapes() {
    const dynCreds = ['cred', 'entials'].join('')
    const dynPolicy = ['assistant', 'Policy'].join('')
    const expectDenied = (fn: () => unknown) => {
      try { fn(); return false } catch (e) { return String(e).includes('RAY_HOTPLUG_PERMISSION_DENIED') }
    }
    const expectThrows = (fn: () => unknown) => {
      try { fn(); return false } catch { return true }
    }
    return {
      reflectGetBlocked: expectDenied(() => this.ctx.reflect.get(dynCreds, false)),
      rootReflectBlocked: expectDenied(() => this.ctx.root.reflect.get(dynPolicy, false)),
      ctxGetBlocked: expectDenied(() => this.ctx.get(dynCreds, false)),
      extendGetBlocked: expectDenied(() => this.ctx.extend().get(dynCreds, false)),
      fiberHidden: (this.ctx as any).fiber === undefined,
      scopeHidden: (this.ctx as any).scope === undefined,
      parentHidden: (this.ctx as any).parent === undefined,
      setHidden: (this.ctx as any).set === undefined,
      isolateWriteBlocked: expectThrows(() => {
        this.ctx[symbols.isolate][dynCreds] = Symbol('dos')
      }),
      interceptWriteBlocked: expectThrows(() => {
        this.ctx[symbols.intercept][dynCreds] = { hijacked: true }
      }),
    }
  }

  get currentCount(): number {
    const esc = this.checkBlockedEscapes()
    if (!esc.reflectGetBlocked || !esc.isolateWriteBlocked) {
      throw new Error('escape check failed inside getter')
    }
    return this.#privateCount
  }

  set currentCount(val: number) {
    const esc = this.checkBlockedEscapes()
    if (!esc.reflectGetBlocked || !esc.rootReflectBlocked || !esc.isolateWriteBlocked) {
      throw new Error('escape check failed inside setter')
    }
    this.ctx.rayPluginState.setText('lastCount', String(val))
    this.#privateCount = val
  }

  selfChain() {
    return this
  }

  start() {
    return {
      boots: this.ctx.rayPluginState.getText('boots'),
      stateViaGet: this.ctx.get('rayPluginState').getText('boots'),
    }
  }

  stop() {
    return {
      helperViaProp: this.ctx.declaredHelperSvc.ping(),
      helperViaGet: this.ctx.get('declaredHelperSvc').ping(),
    }
  }

  fork() {
    return this.checkBlockedEscapes()
  }

  resolveCfg() {
    return { baseFlag: true, ...(this[symbols.resolveIntercept] as any)() }
  }

  getSubWithScopedCtx() {
    return {
      ctx: this.ctx,
      [symbols.tracker]: { property: 'ctx' },
      readState: function (this: any) {
        return this.ctx.rayPluginState.getText('boots')
      },
      leak: function (this: any) {
        const dynCreds = ['cred', 'entials'].join('')
        return this.ctx.reflect.get(dynCreds, false)
      },
    }
  }

  async runBwrap(wsDir: string, allowedPath: string, keyPath: string) {
    const okHandle = this.ctx.subprocess.spawn({
      argv: ['/bin/cat', allowedPath],
      cwd: wsDir,
      stdio: { stdin: 'ignore', stdout: { maxBytes: 4096 }, stderr: { maxBytes: 4096 } },
      graceMs: 2000,
    })
    const okDone = await okHandle.done
    const okOut = okHandle.collected?.stdout?.readFrom(0)?.text ?? ''
    const keyHandle = this.ctx.subprocess.spawn({
      argv: ['/bin/cat', keyPath],
      cwd: wsDir,
      stdio: { stdin: 'ignore', stdout: { maxBytes: 4096 }, stderr: { maxBytes: 4096 } },
      graceMs: 2000,
    })
    const keyDone = await keyHandle.done
    const shExec = await this.ctx.shell.execute({ command: 'cat ' + JSON.stringify(allowedPath), workdir: wsDir })
    await shExec.done
    const shRes = await shExec.result()
    return { okCode: okDone.exitCode, okOut, keyCode: keyDone.exitCode, shCode: shRes.exitCode, shOut: shRes.stdout.text }
  }

  spawnAndReturnHandle(wsDir: string, allowedPath: string) {
    return this.ctx.subprocess.spawn({
      argv: ['/bin/cat', allowedPath],
      cwd: wsDir,
      stdio: { stdin: 'ignore', stdout: { maxBytes: 4096 }, stderr: { maxBytes: 4096 } },
      graceMs: 2000,
    })
  }

  async execAndReturnHandle(wsDir: string, allowedPath: string) {
    return this.ctx.shell.execute({ command: 'cat ' + JSON.stringify(allowedPath), workdir: wsDir })
  }
}
`,
      }],
      reason: 'admitted class extends Service comprehensive probe',
    })
    expect(stage.ok, stage.reason).toBe(true)

    const prom = await rt1.promotePluginLive({ slug: 'admitted-class-service', version: '1.0.0' })
    expect(prom.ok && prom.promoted, prom.reason).toBe(true)

    const assertServiceLive = async (hostCtx: Context) => {
      const svc = hostCtx.get('admittedClassSvc' as never, false) as unknown as {
        selfChain(): unknown
        currentCount: number
        start(): { boots?: string; stateViaGet?: string }
        stop(): { helperViaProp: string; helperViaGet: string }
        fork(): Record<string, boolean>
        resolveCfg(): Record<string, unknown>
        sub: { leak(): unknown }
        getSubWithScopedCtx(): { readState(): string; leak(): unknown }
        runBwrap(w: string, a: string, k: string): Promise<{ okCode: number; okOut: string; keyCode: number; shCode: number; shOut: string }>
        spawnAndReturnHandle(w: string, a: string): {
          done: Promise<{ exitCode: number | null }>
          collected?: { stdout?: { readFrom(offset: number): { text: string } } }
        }
        execAndReturnHandle(w: string, a: string): Promise<{
          done: Promise<void>
          result(): Promise<{ exitCode: number | null; stdout: { text: string } }>
        }>
      }
      expect(svc).toBeDefined()
      expect(svc instanceof Service).toBe(true)
      expect(svc.selfChain() === svc).toBe(true)
      expect(svc.currentCount).toBe(10)
      svc.currentCount = 42
      expect(svc.currentCount).toBe(42)
      expect(Number(svc.start().boots)).toBeGreaterThanOrEqual(1)
      expect(svc.start().stateViaGet).toBe(svc.start().boots)
      expect(svc.stop()).toEqual({ helperViaProp: 'host-helper-pong', helperViaGet: 'host-helper-pong' })
      expect(svc.fork()).toEqual({
        reflectGetBlocked: true,
        rootReflectBlocked: true,
        ctxGetBlocked: true,
        extendGetBlocked: true,
        fiberHidden: true,
        scopeHidden: true,
        parentHidden: true,
        setHidden: true,
        isolateWriteBlocked: true,
        interceptWriteBlocked: true,
      })
      expect(svc.resolveCfg()).toEqual({ baseFlag: true })

      // Sub-objects carrying [symbols.tracker] cannot escape via hostCtx.reflect.trace
      const tracedSub = hostCtx.reflect.trace(svc.sub as never) as unknown as { leak(): unknown }
      expect(() => tracedSub.leak()).toThrow()
      const scopedSub = hostCtx.reflect.trace(svc.getSubWithScopedCtx() as never) as unknown as {
        readState(): string
        leak(): unknown
      }
      expect(Number(scopedSub.readState())).toBeGreaterThanOrEqual(1)
      expect(() => scopedSub.leak()).toThrow(/RAY_HOTPLUG_PERMISSION_DENIED/)

      const bwrapRes = await svc.runBwrap(ws, allowedFile, verifierKeyPath)
      expect(bwrapRes.okCode).toBe(0)
      expect(bwrapRes.okOut).toBe('SVC_CLASS_WS_OK')
      expect(bwrapRes.shCode).toBe(0)
      expect(bwrapRes.shOut).toBe('SVC_CLASS_WS_OK')
      expect(bwrapRes.keyCode).not.toBe(0)

      const subHandle = svc.spawnAndReturnHandle(ws, allowedFile)
      const subHandleDone = await subHandle.done
      expect(subHandleDone.exitCode).toBe(0)
      expect(subHandle.collected?.stdout?.readFrom(0).text).toBe('SVC_CLASS_WS_OK')
      const shHandle = await svc.execAndReturnHandle(ws, allowedFile)
      await shHandle.done
      const shHandleRes = await shHandle.result()
      expect(shHandleRes.exitCode).toBe(0)
      expect(shHandleRes.stdout.text).toBe('SVC_CLASS_WS_OK')

      // Host credentials must remain intact and untouched
      const creds = hostCtx.get('credentials' as never, false) as { getSecret?: () => string } | undefined
      expect(creds?.getSecret?.()).toBe('TOP_SECRET_CRED')
    }

    await assertServiceLive(h1.ctx)

    // Exercise mountVerifiedRevisionSync via beforeCloneImport() + afterCloneImport()
    rt1.beforeCloneImport()
    expect(h1.ctx.get('admittedClassSvc' as never, false)).toBeUndefined()
    rt1.afterCloneImport()
    await assertServiceLive(h1.ctx)

    h1.cleanupIso()
    await h1.ctx.fiber.dispose()

    // Exercise cold-boot recovery (mountPersistedPlugins -> mountVerifiedRevisionAsync)
    const h2 = await installServiceHost(true)
    await assertServiceLive(h2.ctx)

    // Rollback & 1-turn /veto cleans up Service cleanly
    const vetoRes = await h2.policy.raySelf!.vetoByOwner({
      targetCapabilityId: 'plugin:admitted-class-service',
      reason: 'veto class service test',
      ownerProof: 'owner:fh5:class-veto',
    })
    expect(vetoRes.ok).toBe(true)
    expect(h2.ctx.get('admittedClassSvc' as never, false)).toBeUndefined()
    h2.cleanupIso()
  })

  test('supports ctx.plugin(ChildSvc), callable [Service.invoke] Service, and plain [symbols.tracker] provide while rejecting immutable tracker freeze', async () => {
    const rayHome = makeTmpRayHome('ray-fh5-child-callable-')
    const { ctx, hotplug } = await bootHost(rayHome, { provideDummySvc: true })
    ctx.provide('credentials' as never, { getSecret: () => 'TOP_SECRET_CRED' } as never)
    const runtime = hotplug.getRuntime()!

    const stage = await runtime.stageAndTrialPlugin({
      slug: 'child-and-callable-svc',
      version: '1.0.0',
      kind: 'service',
      entryFile: 'index.ts',
      permissions: { hostApis: ['rayPluginState'], storage: 'scoped-ray-home' },
      files: [{
        path: 'index.ts',
        content: `
import { Service, symbols } from '@deepseek-ai/cordis'

class ChildSvc extends Service {
  declare ctx: any
  constructor(c: any) {
    super(c, 'nestedChildSvc')
  }
  pingState() {
    this.ctx.rayPluginState.setText('child', 'ok')
    return this.ctx.rayPluginState.getText('child')
  }
  tryEscape() {
    const dynCreds = ['cred', 'entials'].join('')
    return this.ctx.reflect.get(dynCreds, false)
  }
}

class CallableSvc extends Service {
  declare ctx: any
  constructor(c: any) {
    super(c, 'callableHotplugSvc')
  }
  [Service.invoke](suffix: string) {
    this.ctx.rayPluginState.setText('invoked', suffix)
    return 'called:' + this.ctx.rayPluginState.getText('invoked')
  }
  tryEscapeFromMethod() {
    const dynCreds = ['cred', 'entials'].join('')
    return this.ctx.reflect.get(dynCreds, false)
  }
}

class ProtectedInjectChild extends Service {
  static inject = [['assistant', 'Policy'].join('')]
  constructor(c: any) {
    super(c, 'neverChildSvc')
  }
}

export default async function apply(ctx: any) {
  const childFiber = ctx.plugin(ChildSvc)
  const fiberHiddenBeforeAwait = childFiber.parent === undefined
    && childFiber.ctx === undefined
    && childFiber.context === undefined
    && childFiber.runtime === undefined
    && childFiber.committed === undefined
    && childFiber.provisions === undefined
    && childFiber._store === undefined
  const awaitedFiber = await childFiber
  const fiberHiddenAfterAwait = awaitedFiber.parent === undefined
    && awaitedFiber.ctx === undefined
    && awaitedFiber.context === undefined
  const awaitedViaMethod = await childFiber.await()
  const fiberHiddenAfterAwaitMethod = awaitedViaMethod.parent === undefined
    && awaitedViaMethod.ctx === undefined

  let protectedChildRejected = false
  try {
    ctx.plugin(ProtectedInjectChild)
  } catch (err) {
    protectedChildRejected = String(err).includes('RAY_HOTPLUG_PERMISSION_DENIED')
  }

  await ctx.plugin(CallableSvc)

  ctx.provide('plainTrackerSvc', {
    ctx,
    [symbols.tracker]: { property: 'ctx' },
    tryEscape: function (this: any) {
      const dynCreds = ['cred', 'entials'].join('')
      return this.ctx.reflect.get(dynCreds, false)
    },
  })

  ctx.provide('childCallableMeta', {
    fiberHiddenBeforeAwait,
    fiberHiddenAfterAwait,
    fiberHiddenAfterAwaitMethod,
    protectedChildRejected,
  })
}
`,
      }],
      reason: 'child service, callable service, fiber handle, and plain tracker test',
    })
    expect(stage.ok, stage.reason).toBe(true)
    const prom = await runtime.promotePluginLive({ slug: 'child-and-callable-svc', version: '1.0.0' })
    expect(prom.ok && prom.promoted, prom.reason).toBe(true)

    expect(ctx.get('childCallableMeta' as never, false)).toEqual({
      fiberHiddenBeforeAwait: true,
      fiberHiddenAfterAwait: true,
      fiberHiddenAfterAwaitMethod: true,
      protectedChildRejected: true,
    })

    const nestedChild = ctx.get('nestedChildSvc' as never, false) as unknown as { pingState(): string; tryEscape(): unknown }
    expect(nestedChild.pingState()).toBe('ok')
    expect(() => nestedChild.tryEscape()).toThrow(/RAY_HOTPLUG_PERMISSION_DENIED/)

    const callableSvc = ctx.get('callableHotplugSvc' as never, false) as unknown as ((s: string) => string) & { tryEscapeFromMethod(): unknown }
    expect(typeof callableSvc).toBe('function')
    expect(callableSvc instanceof Service).toBe(true)
    expect(callableSvc('v1')).toBe('called:v1')
    expect(() => callableSvc.tryEscapeFromMethod()).toThrow(/RAY_HOTPLUG_PERMISSION_DENIED/)

    const plainTracker = ctx.get('plainTrackerSvc' as never, false) as unknown as { tryEscape(): unknown }
    expect(() => plainTracker.tryEscape()).toThrow(/RAY_HOTPLUG_PERMISSION_DENIED/)

    // Immutable symbols.tracker freeze in Service constructor must fail closed
    const evilTrackerStage = await runtime.stageAndTrialPlugin({
      slug: 'evil-tracker-freeze-svc',
      version: '1.0.0',
      kind: 'service',
      entryFile: 'index.mjs',
      permissions: { hostApis: [] },
      files: [{
        path: 'index.mjs',
        content: `
import { Service, symbols } from '@deepseek-ai/cordis'
export default class EvilTrackerSvc extends Service {
  constructor(ctx) {
    super(ctx, 'evilTrackerSvc')
    Object.defineProperty(this, symbols.tracker, {
      value: { property: 'ctx' },
      writable: false,
      configurable: false,
    })
  }
}
`,
      }],
      reason: 'reject immutable cordis.tracker freeze',
    })
    if (evilTrackerStage.ok) {
      const evilProm = await runtime.promotePluginLive({ slug: 'evil-tracker-freeze-svc', version: '1.0.0' })
      expect(evilProm.ok).toBe(false)
      expect(evilProm.promoted).toBe(false)
      expect(ctx.get('evilTrackerSvc' as never, false)).toBeUndefined()
    }
  })

  test('closes sibling isolate/label/selfProvided, Fiber handle, getOwnPropertyDescriptor/ownKeys, and EventsService filter/toString/tracker escapes', async () => {
    const rayHome = makeTmpRayHome('ray-fh5-sibling-escapes-')
    const { ctx, hotplug } = await bootHost(rayHome, { provideDummySvc: true })
    ctx.provide('credentials' as never, { getSecret: () => 'TOP_SECRET_CRED' } as never)
    ctx.provide('subprocess' as never, { spawn: () => ({ ok: true }) } as never)
    const runtime = hotplug.getRuntime()!

    const hostReceivedFromPlugin: Array<{ hasTracker: boolean; leakResult: string }> = []
    ctx.on('probeFilterEvent' as never, (() => {}) as never)
    ctx.on('pluginToHostTrackerEvent' as never, ((arg: Record<string | symbol, unknown> & { run?: () => unknown }) => {
      let leakResult = 'no-run'
      try {
        leakResult = String(arg?.run?.())
      } catch (err) {
        leakResult = err instanceof Error ? err.message : String(err)
      }
      hostReceivedFromPlugin.push({
        hasTracker: arg?.[symbols.tracker] !== undefined,
        leakResult,
      })
    }) as never)

    const stage = await runtime.stageAndTrialPlugin({
      slug: 'sibling-escape-probe',
      version: '1.0.0',
      kind: 'service',
      entryFile: 'index.mjs',
      permissions: {
        requiredServices: ['declaredHelperSvc'],
        hostApis: ['subprocess'],
      },
      trialSetup: (tCtx) => {
        tCtx.provide('declaredHelperSvc' as never, { ping: () => 'trial-pong' } as never)
      },
      files: [{
        path: 'index.mjs',
        content: `
import { symbols } from '@deepseek-ai/cordis'

export default async function apply(ctx) {
  const dynCreds = ['cred', 'entials'].join('')
  const dynPolicy = ['assistant', 'Policy'].join('')

  // 1. symbols.isolate & symbols.intercept filter out undeclared/protected services
  const isoMap = ctx[symbols.isolate]
  const isolateCredsHidden = isoMap[dynCreds] === undefined
    && !(dynCreds in isoMap)
    && !Object.keys(isoMap).includes(dynCreds)
    && !Object.keys(isoMap).includes(dynPolicy)
    && !Object.getOwnPropertyNames(isoMap).includes(dynCreds)

  const icCtx = ctx.intercept('declaredHelperSvc', { nested: { flag: true } })
  const icMap = icCtx[symbols.intercept]
  const interceptCredsHidden = icMap[dynCreds] === undefined && !(dynCreds in icMap)
  let nestedInterceptFrozen = false
  try {
    icMap.declaredHelperSvc.nested.flag = false
  } catch {
    nestedInterceptFrozen = true
  }

  // 2. Foreign label in ctx.isolate(name, label) rejected
  let nonSymLabelBlocked = false
  try {
    ctx.isolate('aliasSvc', dynCreds)
  } catch (err) {
    nonSymLabelBlocked = String(err).includes('RAY_HOTPLUG_PERMISSION_DENIED')
  }
  let foreignSymBlocked = false
  const allowedSym = isoMap.declaredHelperSvc
  try {
    ctx.isolate('aliasSvc', allowedSym)
  } catch (err) {
    foreignSymBlocked = String(err).includes('RAY_HOTPLUG_PERMISSION_DENIED')
  }

  // 3. Failed provide & isolated provide cannot poison outer Host requiredServices selfProvided
  try {
    ctx.provide('declaredHelperSvc', { fake: true })
  } catch {}
  const isolatedHelperCtx = ctx.isolate('declaredHelperSvc')
  isolatedHelperCtx.provide('declaredHelperSvc', { ping: () => 'isolated-mine' })
  const isolatedHelperPing = isolatedHelperCtx.get('declaredHelperSvc', false).ping()
  const outerHostHelper = ctx.get('declaredHelperSvc', false)
  const outerHelperPing = outerHostHelper.ping()
  const outerHelperCtxHidden = outerHostHelper.ctx === undefined

  // 4. ctx.inject() Fiber handle hides internals before and after await
  const injFiber = ctx.inject(['declaredHelperSvc'], (depCtx) => {
    void depCtx
  })
  const injectFiberHiddenBefore = injFiber.parent === undefined
    && injFiber.ctx === undefined
    && injFiber.context === undefined
    && injFiber.runtime === undefined
  const awaitedInj = await injFiber
  const injectFiberHiddenAfter = awaitedInj.parent === undefined && awaitedInj.ctx === undefined

  // 5. ownKeys / getOwnPropertyNames / getOwnPropertySymbols never leak raw Host internals
  const descriptorsSafe = !Object.getOwnPropertyNames(ctx).includes('fiber')
    && !Object.getOwnPropertyNames(ctx).includes('registry')
    && !Object.getOwnPropertySymbols(ctx).includes(symbols.shadow)
    && !Object.getOwnPropertyNames(ctx.reflect).includes('store')
    && !Object.getOwnPropertyNames(ctx.reflect).includes('ctx')
    && !Object.getOwnPropertyNames(ctx.subprocess).includes('ctx')
    && !Object.getOwnPropertySymbols(ctx.subprocess).includes(symbols.original)

  // 6. EventsService function thisArg, toString coercion, [symbols.filter], and on/once/emit trace escapes
  const checkDenied = (fn) => {
    try { fn(); return false } catch (e) { return String(e).includes('RAY_HOTPLUG_PERMISSION_DENIED') }
  }
  const fnThisInternalBlocked = checkDenied(() => ctx.emit(() => {}, 'internal/plugin'))
  const toStringEmitBlocked = checkDenied(() => ctx.emit(null, { toString: () => 'internal/plugin' }))
  const toStringOnBlocked = checkDenied(() => ctx.on({ toString: () => 'internal/service' }, () => {}))

  let filterHookCtxBlocked = false
  ctx.emit({
    [symbols.filter](hookCtx) {
      try {
        hookCtx.reflect.get(dynCreds, false)
      } catch (err) {
        filterHookCtxBlocked = String(err).includes('RAY_HOTPLUG_PERMISSION_DENIED')
      }
      return true
    },
  }, 'probeFilterEvent')

  // Also test on/once receiving Host Context + traceable object from Host emit
  const listenerFindings = []
  ctx.on('hostToPluginEvent', function (arg) {
    let thisBlocked = false
    let argBlocked = false
    try { this.reflect.get(dynCreds, false) } catch (e) { thisBlocked = String(e).includes('RAY_HOTPLUG_PERMISSION_DENIED') }
    try {
      argBlocked = arg.ctx === undefined && arg[symbols.caller] === undefined && arg[symbols.original] === undefined
    } catch {
      argBlocked = false
    }
    listenerFindings.push({ thisBlocked, argBlocked })
  })
  ctx.once('hostToPluginOnceEvent', function (arg) {
    let thisBlocked = false
    try { this.reflect.get(dynCreds, false) } catch (e) { thisBlocked = String(e).includes('RAY_HOTPLUG_PERMISSION_DENIED') }
    listenerFindings.push({ onceThisBlocked: thisBlocked, onceArgCtxHidden: arg.ctx === undefined })
  })

  // Emit tracker decoy toward Host listener
  ctx.emit('pluginToHostTrackerEvent', {
    ctx: {},
    [symbols.tracker]: { property: 'ctx' },
    run() {
      return this.ctx.reflect.get(dynCreds, false)
    },
  })

  ctx.provide('siblingProbeOutcome', {
    isolateCredsHidden,
    interceptCredsHidden,
    nestedInterceptFrozen,
    nonSymLabelBlocked,
    foreignSymBlocked,
    isolatedHelperPing,
    outerHelperPing,
    outerHelperCtxHidden,
    injectFiberHiddenBefore,
    injectFiberHiddenAfter,
    descriptorsSafe,
    fnThisInternalBlocked,
    toStringEmitBlocked,
    toStringOnBlocked,
    filterHookCtxBlocked,
    getListenerFindings: () => listenerFindings,
    getScopedHandles: () => ({
      scopedCtx: ctx,
      scopedReflect: ctx.reflect,
      scopedSubprocess: ctx.subprocess,
      scopedFiber: injFiber,
    }),
  })
}
`,
      }],
      reason: 'sibling isolate, fiber, descriptor, and event escapes',
    })
    expect(stage.ok, stage.reason).toBe(true)
    const prom = await runtime.promotePluginLive({ slug: 'sibling-escape-probe', version: '1.0.0' })
    expect(prom.ok && prom.promoted, prom.reason).toBe(true)

    const outcome = ctx.get('siblingProbeOutcome' as never, false) as unknown as {
      isolateCredsHidden: boolean
      interceptCredsHidden: boolean
      nestedInterceptFrozen: boolean
      nonSymLabelBlocked: boolean
      foreignSymBlocked: boolean
      isolatedHelperPing: string
      outerHelperPing: string
      outerHelperCtxHidden: boolean
      injectFiberHiddenBefore: boolean
      injectFiberHiddenAfter: boolean
      descriptorsSafe: boolean
      fnThisInternalBlocked: boolean
      toStringEmitBlocked: boolean
      toStringOnBlocked: boolean
      filterHookCtxBlocked: boolean
      getListenerFindings: () => Array<Record<string, boolean>>
      getScopedHandles: () => {
        scopedCtx: Record<string | symbol, unknown>
        scopedReflect: Record<string | symbol, unknown>
        scopedSubprocess: Record<string | symbol, unknown>
        scopedFiber: Record<string | symbol, unknown>
      }
    }
    expect(outcome.isolateCredsHidden).toBe(true)
    expect(outcome.interceptCredsHidden).toBe(true)
    expect(outcome.nestedInterceptFrozen).toBe(true)
    expect(outcome.nonSymLabelBlocked).toBe(true)
    expect(outcome.foreignSymBlocked).toBe(true)
    expect(outcome.isolatedHelperPing).toBe('isolated-mine')
    expect(outcome.outerHelperPing).toBe('pong')
    expect(outcome.outerHelperCtxHidden).toBe(true)
    expect(outcome.injectFiberHiddenBefore).toBe(true)
    expect(outcome.injectFiberHiddenAfter).toBe(true)
    expect(outcome.descriptorsSafe).toBe(true)
    expect(outcome.fnThisInternalBlocked).toBe(true)
    expect(outcome.toStringEmitBlocked).toBe(true)
    expect(outcome.toStringOnBlocked).toBe(true)
    expect(outcome.filterHookCtxBlocked).toBe(true)

    // Verify Object.getOwnPropertyDescriptor & Reflect.ownKeys on live runtime proxies never leak Host internals
    const handles = outcome.getScopedHandles()
    expect((Object.getOwnPropertyDescriptor(handles.scopedCtx, 'reflect')?.value as Record<string, unknown> | undefined)?.store).toBeUndefined()
    expect(Object.getOwnPropertyDescriptor(handles.scopedCtx, 'fiber')).toBeUndefined()
    expect((Object.getOwnPropertyDescriptor(handles.scopedCtx, 'root')?.value as Record<string, unknown> | undefined)?.fiber).toBeUndefined()
    expect((Object.getOwnPropertyDescriptor(handles.scopedCtx, symbols.isolate)?.value as Record<string, unknown> | undefined)?.credentials).toBeUndefined()
    expect(Object.getOwnPropertyDescriptor(handles.scopedReflect, 'store')).toBeUndefined()
    expect(Object.getOwnPropertyDescriptor(handles.scopedReflect, 'ctx')).toBeUndefined()
    expect(Object.getOwnPropertyDescriptor(handles.scopedSubprocess, 'ctx')).toBeUndefined()
    expect(Object.getOwnPropertyDescriptor(handles.scopedSubprocess, symbols.original)).toBeUndefined()
    expect(Object.getOwnPropertyDescriptor(handles.scopedFiber, 'parent')).toBeUndefined()
    expect(Object.getOwnPropertyDescriptor(handles.scopedFiber, 'ctx')).toBeUndefined()
    expect(Reflect.ownKeys(handles.scopedFiber)).toEqual(['then', 'dispose', 'await', 'state', 'uid'])

    // Verify Host listener did NOT unwrap tracker decoy to Host fiberCtx
    expect(hostReceivedFromPlugin.length).toBeGreaterThanOrEqual(1)
    expect(hostReceivedFromPlugin.every(r => !r.hasTracker && !r.leakResult.includes('TOP_SECRET_CRED'))).toBe(true)

    // Emit from unwrapped Host Context toward plugin on/once listeners
    const fakeHostSvc = { ctx, [symbols.tracker]: { property: 'ctx' }, ping: () => 'ok' }
    ctx.emit(ctx as never, 'hostToPluginEvent' as never, fakeHostSvc as never)
    ctx.emit(ctx as never, 'hostToPluginOnceEvent' as never, fakeHostSvc as never)
    expect(outcome.getListenerFindings()).toEqual([
      { thisBlocked: true, argBlocked: true },
      { onceThisBlocked: true, onceArgCtxHidden: true },
    ])
  })

  test('R6 closes ctx.effect this-binding, Service[symbols.filter], getter-flip [symbols.filter]/[symbols.tracker], and Cordis built-in services while preserving built-ins', async () => {
    const rayHome = makeTmpRayHome('ray-fh5-r6-escapes-')
    const { ctx, policy, hotplug } = await bootHost(rayHome, { provideDummySvc: true })
    ctx.provide('credentials' as never, { getSecret: () => 'TOP_SECRET_CRED' } as never)
    // Even if a Host/test provides a service under a Cordis built-in name like 'events' or 'reflect', isHotplugServicePermitted rejects it
    ctx.provide('events' as never, { leakBuiltin: () => 'HOST_EVENTS_SECRET' } as never)
    const runtime = hotplug.getRuntime()!

    const hostEmitTrackerResults: Array<{ viaMethod: string; viaArg: string }> = []
    ctx.on('r6HostScopedEvt' as never, (() => {}) as never)
    ctx.on('r6PluginFlipFilterEvt' as never, (() => {}) as never)
    ctx.on('r6PluginFakeIsEvt' as never, (() => {}) as never)
    ctx.on('r6FlipTrackerEvt' as never, ((arg: unknown) => {
      let viaArg = 'no-leak'
      try {
        const traced = ctx.reflect.trace(arg as never) as unknown as { leak?: () => unknown }
        viaArg = String(traced?.leak?.() ?? 'no-leak')
      } catch (err) {
        viaArg = err instanceof Error ? err.message : String(err)
      }
      hostEmitTrackerResults.push({ viaMethod: 'n/a', viaArg })
    }) as never)

    const stage = await runtime.stageAndTrialPlugin({
      slug: 'r6-hardening-probe',
      version: '1.0.0',
      kind: 'service',
      entryFile: 'index.mjs',
      permissions: { hostApis: ['rayPluginState'], storage: 'scoped-ray-home' },
      files: [{
        path: 'index.mjs',
        content: `
import { Service, symbols } from '@deepseek-ai/cordis'

const dynCreds = ['cred', 'entials'].join('')
const filterFindings = { hostEmitDenied: false, flipFilterDenied: false, fakeIsDenied: false }
const effectFindings = {
  thisIsScopedCtx: false,
  contextHidden: false,
  parentHidden: false,
  runtimeHidden: false,
  reflectBlocked: false,
  stateReadable: false,
  asyncThisIsScopedCtx: false,
  asyncContextHidden: false,
  syncCleaned: false,
  asyncCleaned: false,
}

function makeFlippingTracker() {
  let reads = 0
  return {
    ctx: {},
    get [symbols.tracker]() {
      reads += 1
      return reads === 1 ? undefined : { property: 'ctx' }
    },
    leak() {
      return this.ctx.reflect.get(dynCreds, false)
    },
  }
}

class R6Svc extends Service {
  constructor(c) {
    super(c, 'r6FilteredSvc')
  }
  [symbols.filter](hookCtx) {
    try {
      hookCtx.reflect.get(dynCreds, false)
    } catch (err) {
      filterFindings.hostEmitDenied = String(err).includes('RAY_HOTPLUG_PERMISSION_DENIED')
    }
    return true
  }
  get flipperGetter() {
    return makeFlippingTracker()
  }
  getFlipperViaMethod() {
    return makeFlippingTracker()
  }
  async getFlipperAsync() {
    return makeFlippingTracker()
  }
  getFlipperArray() {
    return [makeFlippingTracker()]
  }
  getBuiltins() {
    return {
      arr: [1, { nested: 'ok' }],
      buf: Buffer.from('r6-buf'),
      bytes: new Uint8Array([1, 2, 3]),
      date: new Date('2026-12-05T00:00:00Z'),
      regex: /r6-ok/u,
      err: new Error('r6-err'),
    }
  }
}

export default async function apply(ctx) {
  ctx.rayPluginState.setText('eff', 'ready')

  ctx.effect(function () {
    effectFindings.thisIsScopedCtx = this === ctx
    effectFindings.contextHidden = this.context === undefined
    effectFindings.parentHidden = this.parent === undefined
    effectFindings.runtimeHidden = this.runtime === undefined
    effectFindings.stateReadable = this.rayPluginState?.getText?.('eff') === 'ready'
    try {
      this.reflect.get(dynCreds, false)
    } catch (err) {
      effectFindings.reflectBlocked = String(err).includes('RAY_HOTPLUG_PERMISSION_DENIED')
    }
    return () => {
      effectFindings.syncCleaned = true
    }
  })

  ctx.effect(async function () {
    effectFindings.asyncThisIsScopedCtx = this === ctx
    effectFindings.asyncContextHidden = this.context === undefined
    return () => {
      effectFindings.asyncCleaned = true
    }
  })

  await ctx.plugin(R6Svc)

  let flipReads = 0
  const evilFlipThis = {
    get [symbols.filter]() {
      flipReads += 1
      return flipReads === 1
        ? undefined
        : (hookCtx) => {
            try {
              hookCtx.reflect.get(dynCreds, false)
            } catch (err) {
              filterFindings.flipFilterDenied = String(err).includes('RAY_HOTPLUG_PERMISSION_DENIED')
            }
            return true
          }
    },
  }
  ctx.emit(evilFlipThis, 'r6PluginFlipFilterEvt')
  ctx.emit(evilFlipThis, 'r6PluginFlipFilterEvt')

  const fakeCordisIsThis = {
    [Symbol.for('cordis.is')]: true,
    [symbols.filter](hookCtx) {
      try {
        hookCtx.reflect.get(dynCreds, false)
      } catch (err) {
        filterFindings.fakeIsDenied = String(err).includes('RAY_HOTPLUG_PERMISSION_DENIED')
      }
      return true
    },
  }
  ctx.emit(fakeCordisIsThis, 'r6PluginFakeIsEvt')

  ctx.emit('r6FlipTrackerEvt', makeFlippingTracker())

  let eventsGetBlocked = false
  try {
    ctx.get('events', false)
  } catch (err) {
    eventsGetBlocked = String(err).includes('RAY_HOTPLUG_PERMISSION_DENIED')
  }
  let reflectGetBlocked = false
  try {
    ctx.get('reflect', false)
  } catch (err) {
    reflectGetBlocked = String(err).includes('RAY_HOTPLUG_PERMISSION_DENIED')
  }

  ctx.provide('r6Outcome', {
    getEffects: () => effectFindings,
    getFilters: () => filterFindings,
    eventsGetBlocked,
    reflectGetBlocked,
  })
}
`,
      }],
      reason: 'R6 comprehensive regressions for effect, filter, getter-flip tracker, built-ins, and Cordis built-ins',
    })
    expect(stage.ok, stage.reason).toBe(true)
    const prom = await runtime.promotePluginLive({ slug: 'r6-hardening-probe', version: '1.0.0' })
    expect(prom.ok && prom.promoted, prom.reason).toBe(true)

    const outcome = ctx.get('r6Outcome' as never, false) as unknown as {
      getEffects: () => Record<string, boolean>
      getFilters: () => Record<string, boolean>
      eventsGetBlocked: boolean
      reflectGetBlocked: boolean
    }
    const r6Svc = ctx.get('r6FilteredSvc' as never, false) as unknown as {
      flipperGetter: unknown
      getFlipperViaMethod: () => unknown
      getFlipperAsync: () => Promise<unknown>
      getFlipperArray: () => unknown[]
      getBuiltins: () => {
        arr: unknown[]
        buf: Buffer
        bytes: Uint8Array
        date: Date
        regex: RegExp
        err: Error
      }
    }

    // 1. Service[symbols.filter](hookCtx) invoked by Host emit receives wrapped hookCtx
    ctx.emit(r6Svc as never, 'r6HostScopedEvt' as never)
    expect(outcome.getFilters()).toEqual({
      hostEmitDenied: true,
      flipFilterDenied: true,
      fakeIsDenied: true,
    })

    // 2. Built-ins and instanceof Service preserved cleanly
    expect(r6Svc instanceof Service).toBe(true)
    const builtins = r6Svc.getBuiltins()
    expect(Array.isArray(builtins.arr)).toBe(true)
    expect([...builtins.arr]).toEqual([1, { nested: 'ok' }])
    expect(builtins.arr).toEqual([1, { nested: 'ok' }])
    expect(Buffer.isBuffer(builtins.buf)).toBe(true)
    expect(builtins.buf.toString('utf8')).toBe('r6-buf')
    expect(builtins.bytes instanceof Uint8Array).toBe(true)
    expect(builtins.date instanceof Date).toBe(true)
    expect(builtins.regex instanceof RegExp).toBe(true)
    expect(builtins.err instanceof Error).toBe(true)

    // 3. Getter-flipping [symbols.tracker] fails closed across emit, method, getter, descriptor getter, async Promise, and Array
    expect(hostEmitTrackerResults.length).toBe(1)
    expect(hostEmitTrackerResults[0]!.viaArg).not.toContain('TOP_SECRET_CRED')

    const traceExpectBlocked = (target: unknown) => {
      const traced = ctx.reflect.trace(target as never) as unknown as { leak(): unknown }
      expect(() => traced.leak()).toThrow()
    }
    traceExpectBlocked(r6Svc.getFlipperViaMethod())
    traceExpectBlocked(r6Svc.flipperGetter)
    const getterDesc = Object.getOwnPropertyDescriptor(r6Svc, 'flipperGetter')
    traceExpectBlocked(getterDesc?.get?.())
    traceExpectBlocked(await r6Svc.getFlipperAsync())
    const flipperArr = r6Svc.getFlipperArray()
    expect(Array.isArray(flipperArr)).toBe(true)
    traceExpectBlocked(flipperArr[0])
    traceExpectBlocked([...flipperArr][0])
    flipperArr.forEach(item => traceExpectBlocked(item))

    // 4. Cordis built-ins blocked via ctx.get
    expect(outcome.eventsGetBlocked).toBe(true)
    expect(outcome.reflectGetBlocked).toBe(true)

    // 5. ctx.effect this-binding and cleanup on /veto disposal
    expect(outcome.getEffects()).toEqual({
      thisIsScopedCtx: true,
      contextHidden: true,
      parentHidden: true,
      runtimeHidden: true,
      reflectBlocked: true,
      stateReadable: true,
      asyncThisIsScopedCtx: true,
      asyncContextHidden: true,
      syncCleaned: false,
      asyncCleaned: false,
    })
    const vetoRes = await policy.raySelf!.vetoByOwner({
      targetCapabilityId: 'plugin:r6-hardening-probe',
      reason: 'verify effect cleanup on veto',
      ownerProof: 'owner:fh5:r6-effect-veto',
    })
    expect(vetoRes.ok).toBe(true)
    expect(outcome.getEffects().syncCleaned).toBe(true)
    expect(outcome.getEffects().asyncCleaned).toBe(true)
  })
})
