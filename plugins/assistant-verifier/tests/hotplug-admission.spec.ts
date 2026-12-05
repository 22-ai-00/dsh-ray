import { afterEach, describe, expect, test } from 'vitest'
import { chmodSync, existsSync, mkdirSync, mkdtempSync, readFileSync, rmSync, statSync, writeFileSync } from 'node:fs'
import { tmpdir } from 'node:os'
import { dirname, join } from 'node:path'
import { createRequire } from 'node:module'
import { parse as parseYaml } from 'yaml'
import { Context } from '@deepseek-ai/cordis'
import {
  RAY_HOTPLUG_ACCEPTANCE_CONTRACT_PROTOCOL,
  collectHotplugArtifactDependencies,
  computeHotplugDependenciesDigest,
  computeHotplugDirectoryFilesDigest,
  normalizeDeclaredPermissions,
  normalizeHotplugAcceptanceContract,
  verifyHotplugAdmissionReceipt,
} from '@dsh-ray/assistant-growth-contract'
import { AssistantVerifierService } from '../src/service.js'

const createdRoots: string[] = []
const createdContexts: Context[] = []
const req = createRequire(import.meta.url)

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

function prepareValidArtifactDir(rayHome: string, slug: string, version: string, code: string): {
  artifactDir: string
  artifactDigest: string
  dependenciesDigest: string
} {
  const artifactDir = join(rayHome, 'plugins', 'artifacts', slug, `${version}-test`)
  mkdirSync(artifactDir, { recursive: true, mode: 0o700 })
  writeFileSync(join(artifactDir, 'package.json'), JSON.stringify({
    name: `@ray-self/${slug}`,
    version,
    type: 'module',
    main: './index.mjs',
  }, null, 2) + '\n', { mode: 0o600 })
  writeFileSync(join(artifactDir, 'index.mjs'), code, { mode: 0o600 })

  const cordisPkg = req.resolve('@deepseek-ai/cordis/package.json')
  const cordisSrc = dirname(cordisPkg)
  const nmScopeDir = join(artifactDir, 'node_modules', '@deepseek-ai')
  mkdirSync(nmScopeDir, { recursive: true, mode: 0o700 })
  const cordisTarget = join(nmScopeDir, 'cordis')
  mkdirSync(cordisTarget, { recursive: true, mode: 0o700 })
  writeFileSync(join(cordisTarget, 'package.json'), readFileSync(cordisPkg, 'utf8'), { mode: 0o600 })
  const cordisPkgJson = JSON.parse(readFileSync(cordisPkg, 'utf8')) as { main?: string; module?: string }
  const cordisEntryRel = cordisPkgJson.main ?? 'lib/index.js'
  const cordisEntryDst = join(cordisTarget, cordisEntryRel)
  mkdirSync(dirname(cordisEntryDst), { recursive: true, mode: 0o700 })
  const libDir = dirname(join(cordisSrc, cordisEntryRel))
  for (const name of ['index.js', 'index.cjs', 'index.mjs']) {
    const src = join(libDir, name)
    if (existsSync(src)) {
      writeFileSync(join(dirname(cordisEntryDst), name), readFileSync(src, 'utf8'), { mode: 0o600 })
    }
  }
  const actualCordisEntry = existsSync(join(cordisSrc, cordisEntryRel)) ? readFileSync(join(cordisSrc, cordisEntryRel)) : undefined
  if (actualCordisEntry) {
    writeFileSync(cordisEntryDst, actualCordisEntry, { mode: 0o600 })
  }

  const artifactDigest = computeHotplugDirectoryFilesDigest(artifactDir)
  const deps = collectHotplugArtifactDependencies(artifactDir, rayHome)
  const dependenciesDigest = computeHotplugDependenciesDigest(deps)
  return { artifactDir, artifactDigest, dependenciesDigest }
}

describe('assistant-verifier hotplug Ed25519 admission', () => {
  test('cordis.patch.yml defaults keep ordinary conversation unblocked (profiles: [], authorities: [], requireAcceptance: false)', () => {
    const patchPath = join(import.meta.dirname, '..', 'cordis.patch.yml')
    const parsed = parseYaml(readFileSync(patchPath, 'utf8')) as Array<{
      insert?: Array<{
        id?: string
        name?: string
        config?: { authorities?: unknown[]; profiles?: unknown[]; requireAcceptance?: boolean }
      }>
    }>
    const rows = parsed.flatMap(entry => entry.insert ?? [])
    const row = rows.find(entry => entry.id === 'dsh-ray-assistant-verifier' || entry.name === '@dsh-ray/assistant-verifier')
    expect(row).toBeDefined()
    expect(row?.config?.requireAcceptance).toBe(false)
    expect(row?.config?.authorities).toEqual([])
    expect(row?.config?.profiles).toEqual([])
  })

  test('ordinary verifier health stays ready with profiles=[] and requireAcceptance=false while certifying valid plugins with 0o600 Ed25519 key', async () => {
    const root = mkdtempSync(join(tmpdir(), 'verifier-hotplug-adm-'))
    chmodSync(root, 0o700)
    createdRoots.push(root)
    const rayHome = join(root, '.ray')
    mkdirSync(rayHome, { recursive: true, mode: 0o700 })
    const dbPath = join(rayHome, 'state', 'assistant-verifier', 'verification.sqlite')

    const ctx = new Context()
    createdContexts.push(ctx)
    await ctx.plugin(AssistantVerifierService as never, {
      databasePath: dbPath,
      tickIntervalMs: 0,
      authorities: [],
      profiles: [],
      requireAcceptance: false,
    } as never)
    const verifier = ctx.get('assistantVerifier' as never) as unknown as AssistantVerifierService

    const health = verifier.health()
    expect(health.ready).toBe(true)
    expect(health.requireAcceptance).toBe(false)
    expect(health.profiles).toBe(0)

    const auth = verifier.trustedHotplugAdmissionAuthority()
    const keyPath = join(rayHome, 'state', 'assistant-verifier', 'hotplug-admission.ed25519.key')
    expect(existsSync(keyPath)).toBe(true)
    expect(statSync(keyPath).mode & 0o777).toBe(0o600)

    const { artifactDir, artifactDigest, dependenciesDigest } = prepareValidArtifactDir(
      rayHome,
      'good-verifier-plugin',
      '1.0.0',
      `export default function apply(ctx) { ctx.provide('goodVerifierSvc', { ok: true }) }\n`,
    )
    const permissions = normalizeDeclaredPermissions({ hostApis: [] })
    const acceptanceContract = normalizeHotplugAcceptanceContract({
      protocol: RAY_HOTPLUG_ACCEPTANCE_CONTRACT_PROTOCOL,
      slug: 'good-verifier-plugin',
      version: '1.0.0',
      kind: 'service',
      entryFile: 'index.mjs',
      requiredServices: [],
      registeredTools: [],
      observedServices: [],
      probeMode: 'stage1-isolated-lifecycle-v1',
    })

    const cert = await verifier.verifyAndCertifyHotplugPlugin({
      slug: 'good-verifier-plugin',
      version: '1.0.0',
      kind: 'service',
      entryFile: 'index.mjs',
      artifactDir,
      artifactDigest,
      sourceDigest: artifactDigest,
      rayHome,
      declaredPermissions: permissions,
      acceptanceContract,
      expectedDependenciesDigest: dependenciesDigest,
    })
    expect(cert.ok, cert.ok ? undefined : cert.reason).toBe(true)
    if (!cert.ok) throw new Error(cert.reason)

    const sigOk = verifyHotplugAdmissionReceipt(cert.receipt, auth.publicKey)
    expect(sigOk.ok).toBe(true)

    // Foreign key verifier rejects receipt
    const otherCtx = new Context()
    createdContexts.push(otherCtx)
    const otherDbPath = join(root, 'other.ray', 'state', 'assistant-verifier', 'verification.sqlite')
    await otherCtx.plugin(AssistantVerifierService as never, {
      databasePath: otherDbPath,
      tickIntervalMs: 0,
      authorities: [],
      profiles: [],
      requireAcceptance: false,
    } as never)
    const otherVerifier = otherCtx.get('assistantVerifier' as never) as unknown as AssistantVerifierService
    const otherAuth = otherVerifier.trustedHotplugAdmissionAuthority()
    expect(verifyHotplugAdmissionReceipt(cert.receipt, otherAuth.publicKey).ok).toBe(false)
  })

  test('rejects AST-banned builtins, artifact digest mismatch, and undeclared Host APIs in certification probe', async () => {
    const root = mkdtempSync(join(tmpdir(), 'verifier-hotplug-neg-'))
    chmodSync(root, 0o700)
    createdRoots.push(root)
    const rayHome = join(root, '.ray')
    mkdirSync(rayHome, { recursive: true, mode: 0o700 })

    const ctx = new Context()
    createdContexts.push(ctx)
    await ctx.plugin(AssistantVerifierService as never, {
      databasePath: join(rayHome, 'state', 'assistant-verifier', 'verification.sqlite'),
      tickIntervalMs: 0,
      authorities: [],
      profiles: [],
      requireAcceptance: false,
    } as never)
    const verifier = ctx.get('assistantVerifier' as never) as unknown as AssistantVerifierService

    const badAst = prepareValidArtifactDir(
      rayHome,
      'evil-child-proc',
      '1.0.0',
      `import { execSync } from 'node:child_process'; export default () => { void execSync }\n`,
    )
    const resAst = await verifier.verifyAndCertifyHotplugPlugin({
      slug: 'evil-child-proc',
      version: '1.0.0',
      kind: 'service',
      entryFile: 'index.mjs',
      artifactDir: badAst.artifactDir,
      artifactDigest: badAst.artifactDigest,
      sourceDigest: badAst.artifactDigest,
      rayHome,
      declaredPermissions: normalizeDeclaredPermissions({ hostApis: [] }),
      acceptanceContract: normalizeHotplugAcceptanceContract({
        protocol: RAY_HOTPLUG_ACCEPTANCE_CONTRACT_PROTOCOL,
        slug: 'evil-child-proc',
        version: '1.0.0',
        kind: 'service',
        entryFile: 'index.mjs',
        requiredServices: [],
        registeredTools: [],
        observedServices: [],
        probeMode: 'stage1-isolated-lifecycle-v1',
      }),
      expectedDependenciesDigest: badAst.dependenciesDigest,
    })
    expect(resAst.ok).toBe(false)
    if (!resAst.ok) {
      expect(resAst.reason).toMatch(/RAY_AST_BANNED_MODULE|child_process/i)
    }

    const undeclared = prepareValidArtifactDir(
      rayHome,
      'undeclared-subproc',
      '1.0.0',
      `export default function apply(ctx) { ctx.subprocess?.spawn({ argv: ['/bin/echo', 'hi'], cwd: '.' }) }\n`,
    )
    const resUndeclared = await verifier.verifyAndCertifyHotplugPlugin({
      slug: 'undeclared-subproc',
      version: '1.0.0',
      kind: 'service',
      entryFile: 'index.mjs',
      artifactDir: undeclared.artifactDir,
      artifactDigest: undeclared.artifactDigest,
      sourceDigest: undeclared.artifactDigest,
      rayHome,
      declaredPermissions: normalizeDeclaredPermissions({ hostApis: [] }),
      acceptanceContract: normalizeHotplugAcceptanceContract({
        protocol: RAY_HOTPLUG_ACCEPTANCE_CONTRACT_PROTOCOL,
        slug: 'undeclared-subproc',
        version: '1.0.0',
        kind: 'service',
        entryFile: 'index.mjs',
        requiredServices: [],
        registeredTools: [],
        observedServices: [],
        probeMode: 'stage1-isolated-lifecycle-v1',
      }),
      expectedDependenciesDigest: undeclared.dependenciesDigest,
    })
    expect(resUndeclared.ok).toBe(false)
    if (!resUndeclared.ok) {
      expect(resUndeclared.reason).toMatch(/RAY_AST_UNDECLARED_HOST_API|subprocess/i)
    }

    const good = prepareValidArtifactDir(
      rayHome,
      'digest-mismatch-svc',
      '1.0.0',
      `export default () => {}\n`,
    )
    const resMismatch = await verifier.verifyAndCertifyHotplugPlugin({
      slug: 'digest-mismatch-svc',
      version: '1.0.0',
      kind: 'service',
      entryFile: 'index.mjs',
      artifactDir: good.artifactDir,
      artifactDigest: '0'.repeat(64),
      sourceDigest: good.artifactDigest,
      rayHome,
      declaredPermissions: normalizeDeclaredPermissions({ hostApis: [] }),
      acceptanceContract: normalizeHotplugAcceptanceContract({
        protocol: RAY_HOTPLUG_ACCEPTANCE_CONTRACT_PROTOCOL,
        slug: 'digest-mismatch-svc',
        version: '1.0.0',
        kind: 'service',
        entryFile: 'index.mjs',
        requiredServices: [],
        registeredTools: [],
        observedServices: [],
        probeMode: 'stage1-isolated-lifecycle-v1',
      }),
      expectedDependenciesDigest: good.dependenciesDigest,
    })
    expect(resMismatch.ok).toBe(false)
    if (!resMismatch.ok) {
      expect(resMismatch.reason).toMatch(/artifactDigest mismatch/i)
    }

    for (const cordisBuiltin of ['events', 'reflect', 'registry', 'fiber', 'root', 'runtime', 'caller', 'scope']) {
      expect(() => normalizeDeclaredPermissions({ requiredServices: [cordisBuiltin] })).toThrow(/RAY_HOTPLUG_DENIED/i)
    }
    expect(normalizeDeclaredPermissions({ requiredServices: ['logger'] }).requiredServices).toEqual(['logger'])
  })
})
