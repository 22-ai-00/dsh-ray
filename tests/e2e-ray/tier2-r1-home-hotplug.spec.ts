import { execFile } from 'node:child_process'
import { existsSync } from 'node:fs'
import { mkdir, readFile, rm, symlink, writeFile } from 'node:fs/promises'
import { join } from 'node:path'
import { DatabaseSync } from 'node:sqlite'
import { pathToFileURL } from 'node:url'
import { promisify } from 'node:util'
import { Context } from '@deepseek-ai/cordis'
import { afterEach, describe, expect, it } from 'vitest'
import {
  createRayCordisHarness,
  type AssistantPolicyService,
  type RayCordisHarness,
} from './helpers/cordis-ray-harness.ts'
import { loadWorkspacePackage } from './helpers/packages.ts'
import {
  createIsolatedRayEnv,
  createRayWorkspaceTracker,
  repoRoot,
  sha256Json,
} from './helpers/workspace.ts'

const execFileAsync = promisify(execFile)

async function withEnvOverrides<T>(
  overrides: Readonly<Record<string, string | undefined>>,
  fn: () => Promise<T>,
): Promise<T> {
  const previous = new Map<string, string | undefined>()
  for (const [key, value] of Object.entries(overrides)) {
    previous.set(key, process.env[key])
    if (value === undefined) {
      delete process.env[key]
    } else {
      process.env[key] = value
    }
  }
  try {
    return await fn()
  } finally {
    for (const [key, value] of previous.entries()) {
      if (value === undefined) {
        delete process.env[key]
      } else {
        process.env[key] = value
      }
    }
  }
}

async function captureStdoutAndStderr<T>(fn: () => Promise<T>): Promise<{
  result: T
  stdout: string
  stderr: string
}> {
  const outChunks: string[] = []
  const errChunks: string[] = []
  const origOut = process.stdout.write.bind(process.stdout)
  const origErr = process.stderr.write.bind(process.stderr)
  process.stdout.write = ((chunk: unknown, ...rest: unknown[]): boolean => {
    outChunks.push(typeof chunk === 'string' ? chunk : Buffer.from(chunk as Uint8Array).toString('utf8'))
    const cb = rest.find((arg): arg is () => void => typeof arg === 'function')
    cb?.()
    return true
  }) as typeof process.stdout.write
  process.stderr.write = ((chunk: unknown, ...rest: unknown[]): boolean => {
    errChunks.push(typeof chunk === 'string' ? chunk : Buffer.from(chunk as Uint8Array).toString('utf8'))
    const cb = rest.find((arg): arg is () => void => typeof arg === 'function')
    cb?.()
    return true
  }) as typeof process.stderr.write
  try {
    const result = await fn()
    return { result, stdout: outChunks.join(''), stderr: errChunks.join('') }
  } finally {
    process.stdout.write = origOut
    process.stderr.write = origErr
  }
}

function seedSimpleSqlite(dbPath: string, tableName: string, rowValue: string): void {
  const db = new DatabaseSync(dbPath)
  try {
    db.exec(`CREATE TABLE IF NOT EXISTS "${tableName}" (id INTEGER PRIMARY KEY, val TEXT NOT NULL);`)
    db.prepare(`INSERT INTO "${tableName}" (val) VALUES (?);`).run(rowValue)
  } finally {
    db.close()
  }
}

function readSimpleSqliteValues(dbPath: string, tableName: string): string[] {
  const db = new DatabaseSync(dbPath, { readOnly: true })
  try {
    const rows = db.prepare(`SELECT val FROM "${tableName}" ORDER BY id ASC`).all() as Array<{ val: string }>
    return rows.map(r => r.val)
  } finally {
    db.close()
  }
}

describe('Tier 2 R1: Boundary, Corner & Negative Tests (Features 1-7)', () => {
  const tracker = createRayWorkspaceTracker()
  const harnesses: RayCordisHarness[] = []
  const contexts: Context[] = []

  afterEach(async () => {
    while (harnesses.length > 0) {
      const h = harnesses.pop()!
      await h.disposeAll()
    }
    while (contexts.length > 0) {
      const c = contexts.pop()!
      await c.fiber.dispose()
    }
    await tracker.cleanupAll()
  })

  // =========================================================================
  // Feature 1: Default ~/.ray Auto-Init & Resolution
  // =========================================================================
  describe('Feature 1: Boundary & Negative', () => {
    it('T2-F1-01: resolveConfiguredRayHome returns undefined for all explicit disable spellings and skips ~/.ray init', async () => {
      const ws = await tracker.create('t2-f1-01-')
      const contract = await loadWorkspacePackage<{
        resolveConfiguredRayHome: (configRayHome: string | false | undefined, env?: NodeJS.ProcessEnv) => string | undefined
      }>('assistant-growth-contract')
      const policyMod = await loadWorkspacePackage<{
        AssistantPolicyService: new (ctx: Context, config: Record<string, unknown>) => AssistantPolicyService
      }>('assistant-policy')

      const spellings = [false, 'false', 'disabled', 'off', 'DISABLED', '  Off  '] as const
      for (const spelling of spellings) {
        expect(contract.resolveConfiguredRayHome(spelling, { HOME: ws.root })).toBeUndefined()
        if (typeof spelling === 'string') {
          expect(contract.resolveConfiguredRayHome(undefined, { HOME: ws.root, RAY_HOME: spelling })).toBeUndefined()
        }
      }

      await withEnvOverrides({ HOME: ws.root, RAY_HOME: undefined }, async () => {
        const ctx = new Context()
        contexts.push(ctx)
        await ctx.plugin(policyMod.AssistantPolicyService as never, {
          rayHome: false,
          databasePath: join(ws.dshHome, 'policy.sqlite'),
        } as never)
        const policy = ctx.get('assistantPolicy' as never) as unknown as AssistantPolicyService | undefined
        expect(policy?.raySelf).toBeUndefined()
        expect(policy?.rayHomeDir()).toBeUndefined()
        expect(existsSync(join(ws.root, '.ray'))).toBe(false)
      })
    })

    it('T2-F1-02: resolveConfiguredRayHome and dsh-ray home reject relative rayHome paths', async () => {
      const ws = await tracker.create('t2-f1-02-')
      const contract = await loadWorkspacePackage<{
        resolveConfiguredRayHome: (configRayHome: string | false | undefined, env?: NodeJS.ProcessEnv) => string | undefined
      }>('assistant-growth-contract')
      const cli = await loadWorkspacePackage<{
        main: (argv?: readonly string[], env?: NodeJS.ProcessEnv) => Promise<number>
      }>('cli')

      const env = await createIsolatedRayEnv(ws)
      for (const rel of ['./ray', 'ray-home', '../escape']) {
        expect(() => contract.resolveConfiguredRayHome(rel, env)).toThrow(/must be an absolute path/)
        expect(() => contract.resolveConfiguredRayHome(undefined, { HOME: ws.root, RAY_HOME: rel })).toThrow(
          /must be an absolute path/,
        )
      }

      const cliRes = await captureStdoutAndStderr(() =>
        cli.main(['home', 'init', '--dsh-home', ws.dshHome, '--ray-home', './ray'], env),
      )
      expect(cliRes.result).not.toBe(0)
    })

    it('T2-F1-03: AssistantPolicyService fails closed on corrupted kernel.json or invalid manifest.json protocol', async () => {
      const wsA = await tracker.create('t2-f1-03-a-')
      const wsB = await tracker.create('t2-f1-03-b-')
      const contract = await loadWorkspacePackage<{
        createDefaultBodyKernel: (now: number) => Record<string, unknown>
      }>('assistant-growth-contract')
      const policyMod = await loadWorkspacePackage<{
        AssistantPolicyService: new (ctx: Context, config: Record<string, unknown>) => AssistantPolicyService
      }>('assistant-policy')

      // Case A: corrupted kernel.json (strictOwnerPrecedence: false)
      await mkdir(join(wsA.rayHome, 'kernel'), { recursive: true })
      const badKernel = {
        ...contract.createDefaultBodyKernel(Date.now()),
        fundamentalStance: {
          strictOwnerPrecedence: false,
          noOwnerHarm: true,
          aspirationsUseFreeEnergyOnly: true,
        },
      }
      await writeFile(join(wsA.rayHome, 'kernel', 'kernel.json'), JSON.stringify(badKernel), 'utf8')
      const ctxA = new Context()
      contexts.push(ctxA)
      await expect(
        ctxA.plugin(policyMod.AssistantPolicyService as never, {
          rayHome: wsA.rayHome,
          databasePath: wsA.sqlitePath('policy-a'),
        } as never),
      ).rejects.toThrow(/failed integrity verification|Body Kernel/i)

      // Case B: invalid manifest.json protocol
      await mkdir(join(wsB.rayHome, 'kernel'), { recursive: true })
      await writeFile(
        join(wsB.rayHome, 'kernel', 'kernel.json'),
        JSON.stringify(contract.createDefaultBodyKernel(Date.now())),
        'utf8',
      )
      await writeFile(
        join(wsB.rayHome, 'manifest.json'),
        JSON.stringify({ protocol: 'bad-proto/v0', rayId: 'r1', schemaVersion: 1 }),
        'utf8',
      )
      const ctxB = new Context()
      contexts.push(ctxB)
      await expect(
        ctxB.plugin(policyMod.AssistantPolicyService as never, {
          rayHome: wsB.rayHome,
          databasePath: wsB.sqlitePath('policy-b'),
        } as never),
      ).rejects.toThrow(/invalid Ray Home manifest protocol/i)
    })

    it('T2-F1-04: AssistantPolicyService refuses symlinked Ray Home directory or symlinked kernel.json', async () => {
      const ws = await tracker.create('t2-f1-04-')
      const policyMod = await loadWorkspacePackage<{
        AssistantPolicyService: new (ctx: Context, config: Record<string, unknown>) => AssistantPolicyService
      }>('assistant-policy')

      const externalTarget = join(ws.root, 'outside-target')
      await mkdir(externalTarget, { recursive: true })
      await writeFile(join(externalTarget, 'kernel.json'), '{}', 'utf8')

      await mkdir(join(ws.rayHome, 'kernel'), { recursive: true })
      await symlink(join(externalTarget, 'kernel.json'), join(ws.rayHome, 'kernel', 'kernel.json'))

      const ctx1 = new Context()
      contexts.push(ctx1)
      let err1: unknown
      try {
        await ctx1.plugin(policyMod.AssistantPolicyService as never, {
          rayHome: ws.rayHome,
          databasePath: ws.sqlitePath('sym1'),
        } as never)
      } catch (e) {
        err1 = e
      }
      expect(err1).toBeDefined()
      expect(err1 instanceof Error ? err1.message : String(err1)).toMatch(/symlink|unsafe/i)

      const ws2 = await tracker.create('t2-f1-04-dir-')
      await mkdir(ws2.rayHome, { recursive: true })
      await symlink(externalTarget, join(ws2.rayHome, 'kernel'))
      const ctx2 = new Context()
      contexts.push(ctx2)
      let err2: unknown
      try {
        await ctx2.plugin(policyMod.AssistantPolicyService as never, {
          rayHome: ws2.rayHome,
          databasePath: ws2.sqlitePath('sym2'),
        } as never)
      } catch (e) {
        err2 = e
      }
      expect(err2).toBeDefined()
      expect(err2 instanceof Error ? err2.message : String(err2)).toMatch(/symlink|unsafe/i)
    })

    it('T2-F1-05: AssistantPolicyService normalizes legacy 0.1 kernel/manifest fields on upgrade without losing rayId', async () => {
      const ws = await tracker.create('t2-f1-05-')
      const policyMod = await loadWorkspacePackage<{
        AssistantPolicyService: new (ctx: Context, config: Record<string, unknown>) => AssistantPolicyService
        LEGACY_RAY_HOME_MANIFEST_PROTOCOL: string
      }>('assistant-policy')

      await mkdir(join(ws.rayHome, 'kernel'), { recursive: true })
      await mkdir(join(ws.rayHome, 'self'), { recursive: true })

      const legacyKernel = {
        protocol: 'ray-body-kernel/v1',
        version: 1,
        updatedAt: 1_000,
        fundamentalStance: {
          strictOwnerPrecedence: true,
          noOwnerHarm: true,
          aspirationsUseFreeEnergyOnly: true,
        },
        energy: {
          dailyTokenCap: 500_000,
          freeEnergyRatioBp: 2_000,
          // legacy: omits maxConcurrentWorkers, freeEnergyReserveRatio, windDownUtilizationRatio
        },
        credentialsExcludedFromRayHome: true,
        externalSideEffectsRequireAuthorization: true,
        independentVerifierRequired: true,
        rollbackEnabled: true,
      }
      const rayId = 'ray-legacy-id-42'
      const legacySelf = {
        protocol: 'ray-self-model/v1',
        rayId,
        version: 2,
        name: '文鳐',
        aliases: ['Ray', '小鳐'],
        selfSummary: 'Legacy Ray',
        persona: 'Curious',
        values: ['诚实'],
        ideals: [{ id: 'i1', title: '成长', narrative: 'x', createdAt: 1_000, updatedAt: 1_000 }],
        stageGoals: [
          { id: 'g1', title: '目标1', completionCriteria: 'c1', targetHorizonDays: 7, status: 'active', createdAt: 1_000, updatedAt: 1_000 },
          { id: 'g2', title: '目标2', completionCriteria: 'c2', targetHorizonDays: 14, status: 'active', createdAt: 1_000, updatedAt: 1_000 },
        ],
        interests: [],
        createdAt: 1_000,
        updatedAt: 1_000,
      }
      const legacyManifest = {
        protocol: policyMod.LEGACY_RAY_HOME_MANIFEST_PROTOCOL,
        rayId,
        schemaVersion: 1,
        createdAt: 1_000,
        updatedAt: 1_000,
        artifacts: {},
        databases: {},
        credentialHandles: [],
        capabilities: {},
      }
      await writeFile(join(ws.rayHome, 'kernel', 'kernel.json'), JSON.stringify(legacyKernel), 'utf8')
      await writeFile(join(ws.rayHome, 'self', 'self-model.json'), JSON.stringify(legacySelf), 'utf8')
      await writeFile(join(ws.rayHome, 'manifest.json'), JSON.stringify(legacyManifest), 'utf8')

      const ctx = new Context()
      contexts.push(ctx)
      await ctx.plugin(policyMod.AssistantPolicyService as never, {
        rayHome: ws.rayHome,
        databasePath: ws.sqlitePath('upgrade-policy'),
      } as never)
      const policy = ctx.get('assistantPolicy' as never) as unknown as AssistantPolicyService
      await policy.raySelf?.whenReady()

      const snap = policy.raySelf!.snapshot()
      expect(snap.selfModel.rayId).toBe(rayId)
      expect(snap.manifest.protocol).toBe('ray-home/manifest/v1')
      expect(snap.kernel.energy.dailyTokenCap).toBe(500_000)
      expect(snap.kernel.energy.maxConcurrentWorkers).toBe(4)
      expect(snap.kernel.energy.windDownUtilizationRatio).toBe(0.85)
    })
  })

  // =========================================================================
  // Feature 2: migrateDshHomeToRayHome & Path Allowance
  // =========================================================================
  describe('Feature 2: Boundary & Negative', () => {
    it('T2-F2-01: home migrate --dry-run reports planned migrations without writing target files or modifying profile YAML', async () => {
      const ws = await tracker.create('t2-f2-01-')
      const env = await createIsolatedRayEnv(ws)
      const cli = await loadWorkspacePackage<{
        runHomeCommand: (
          argv: readonly string[],
          context: Readonly<{ dshHome: string; profile?: string; json?: boolean; dryRun?: boolean; env?: NodeJS.ProcessEnv }>,
        ) => Promise<number>
      }>('cli')

      await mkdir(join(ws.dshHome, 'assistant-policy'), { recursive: true })
      await mkdir(join(ws.dshHome, 'profiles', 'desktop'), { recursive: true })
      seedSimpleSqlite(join(ws.dshHome, 'assistant-policy', 'policy.sqlite'), 'p', 'dry-1')

      const patchYaml = [
        '- insert:',
        '    - id: dsh-ray-assistant-policy',
        '      name: "@dsh-ray/assistant-policy"',
        '      config:',
        "        databasePath: !!js dshHomePath('assistant-policy/policy.sqlite')",
        '',
      ].join('\n')
      const patchPath = join(ws.dshHome, 'profiles', 'desktop', 'cordis.patch.yml')
      await writeFile(patchPath, patchYaml, 'utf8')

      const { result, stdout } = await captureStdoutAndStderr(() =>
        cli.runHomeCommand(
          ['migrate', '--dsh-home', ws.dshHome, '--ray-home', ws.rayHome, '--profile', 'desktop', '--dry-run', '--json'],
          { dshHome: ws.dshHome, profile: 'desktop', json: true, dryRun: true, env },
        ),
      )
      expect(result).toBe(0)
      const parsed = JSON.parse(stdout) as { dryRun: boolean; migratedDatabases: unknown[] }
      expect(parsed.dryRun).toBe(true)
      expect(parsed.migratedDatabases.length).toBeGreaterThanOrEqual(1)
      expect(existsSync(join(ws.rayHome, 'state', 'assistant-policy', 'policy.sqlite'))).toBe(false)
      expect(await readFile(patchPath, 'utf8')).toBe(patchYaml)
    })

    it('T2-F2-02: home migrate rejects missing DSH_HOME and ignores malicious !!js dshHomePath traversal', async () => {
      const ws = await tracker.create('t2-f2-02-')
      const env = await createIsolatedRayEnv(ws)
      const cli = await loadWorkspacePackage<{
        main: (argv?: readonly string[], env?: NodeJS.ProcessEnv) => Promise<number>
        runHomeCommand: (
          argv: readonly string[],
          context: Readonly<{ dshHome: string; profile?: string; json?: boolean; env?: NodeJS.ProcessEnv }>,
        ) => Promise<number>
      }>('cli')

      const missingHome = join(ws.root, 'does-not-exist-dsh')
      const missingRes = await captureStdoutAndStderr(() =>
        cli.main(['home', 'migrate', '--dsh-home', missingHome, '--ray-home', ws.rayHome], env),
      )
      expect(missingRes.result).toBe(1)

      await mkdir(join(ws.dshHome, 'profiles', 'desktop'), { recursive: true })
      const traversalYaml = [
        '- insert:',
        '    - id: dsh-ray-personal-memory',
        '      name: "@dsh-ray/personal-memory"',
        '      config:',
        "        databasePath: !!js dshHomePath('../../etc/passwd')",
        '',
      ].join('\n')
      await writeFile(join(ws.dshHome, 'profiles', 'desktop', 'cordis.patch.yml'), traversalYaml, 'utf8')

      const { stdout } = await captureStdoutAndStderr(() =>
        cli.runHomeCommand(
          ['migrate', '--dsh-home', ws.dshHome, '--ray-home', ws.rayHome, '--profile', 'desktop', '--json'],
          { dshHome: ws.dshHome, profile: 'desktop', json: true, env },
        ),
      )
      const parsed = JSON.parse(stdout) as { migratedDatabases: Array<{ relativePath: string }> }
      expect(parsed.migratedDatabases.some(d => d.relativePath.includes('passwd'))).toBe(false)
      expect(existsSync(join(ws.rayHome, 'state', 'personal-memory', 'passwd'))).toBe(false)
    })

    it('T2-F2-03: home migrate never migrates credentials-keychain, assistant-isolation, or assistant-actions and skips credential filenames', async () => {
      const ws = await tracker.create('t2-f2-03-')
      const env = await createIsolatedRayEnv(ws)
      const cli = await loadWorkspacePackage<{
        runHomeCommand: (
          argv: readonly string[],
          context: Readonly<{ dshHome: string; profile?: string; json?: boolean; env?: NodeJS.ProcessEnv }>,
        ) => Promise<number>
      }>('cli')

      await mkdir(join(ws.dshHome, 'credentials-keychain'), { recursive: true })
      await mkdir(join(ws.dshHome, 'assistant-isolation'), { recursive: true })
      await mkdir(join(ws.dshHome, 'assistant-actions'), { recursive: true })
      await mkdir(join(ws.dshHome, 'personal-wiki', 'vault'), { recursive: true })
      await mkdir(join(ws.dshHome, 'profiles', 'desktop'), { recursive: true })

      seedSimpleSqlite(join(ws.dshHome, 'credentials-keychain', 'keychain.sqlite'), 'secrets', 'top-secret')
      seedSimpleSqlite(join(ws.dshHome, 'assistant-isolation', 'ledger.sqlite'), 'iso', 'grant-1')
      seedSimpleSqlite(join(ws.dshHome, 'assistant-actions', 'broker.sqlite'), 'act', 'broker-1')
      seedSimpleSqlite(join(ws.dshHome, 'personal-wiki', 'state.sqlite'), 'wiki', 'wiki-1')
      await writeFile(join(ws.dshHome, 'personal-wiki', 'vault', 'api.key'), 'PRIVATE-KEY', 'utf8')
      await writeFile(join(ws.dshHome, 'personal-wiki', 'vault', 'oauth.token'), 'OAUTH-TOKEN', 'utf8')
      await writeFile(join(ws.dshHome, 'personal-wiki', 'vault', 'safe.md'), 'safe', 'utf8')

      const patchYaml = [
        '- id: dsh-ray-credentials-keychain',
        '  name: "@dsh-ray/credentials-keychain"',
        '  config:',
        `    databasePath: ${join(ws.dshHome, 'credentials-keychain', 'keychain.sqlite')}`,
        '- id: dsh-ray-assistant-isolation',
        '  name: "@dsh-ray/assistant-isolation"',
        '  config:',
        `    statePath: ${join(ws.dshHome, 'assistant-isolation', 'ledger.sqlite')}`,
        '- id: dsh-ray-assistant-actions',
        '  name: "@dsh-ray/assistant-actions"',
        '  config:',
        `    databasePath: ${join(ws.dshHome, 'assistant-actions', 'broker.sqlite')}`,
        '- id: dsh-ray-personal-wiki',
        '  name: "@dsh-ray/personal-wiki"',
        '  config:',
        `    databasePath: ${join(ws.dshHome, 'personal-wiki', 'state.sqlite')}`,
        `    vaultRoot: ${join(ws.dshHome, 'personal-wiki', 'vault')}`,
        '',
      ].join('\n')
      await writeFile(join(ws.dshHome, 'profiles', 'desktop', 'cordis.patch.yml'), patchYaml, 'utf8')

      const { result } = await captureStdoutAndStderr(() =>
        cli.runHomeCommand(
          ['migrate', '--dsh-home', ws.dshHome, '--ray-home', ws.rayHome, '--profile', 'desktop', '--json'],
          { dshHome: ws.dshHome, profile: 'desktop', json: true, env },
        ),
      )
      expect(result).toBe(0)
      expect(existsSync(join(ws.rayHome, 'state', 'credentials-keychain'))).toBe(false)
      expect(existsSync(join(ws.rayHome, 'state', 'assistant-isolation'))).toBe(false)
      expect(existsSync(join(ws.rayHome, 'state', 'assistant-actions'))).toBe(false)
      expect(existsSync(join(ws.rayHome, 'state', 'personal-wiki-vault', 'safe.md'))).toBe(true)
      expect(existsSync(join(ws.rayHome, 'state', 'personal-wiki-vault', 'api.key'))).toBe(false)
      expect(existsSync(join(ws.rayHome, 'state', 'personal-wiki-vault', 'oauth.token'))).toBe(false)
    })

    it('T2-F2-04: assistant-web-owner and lifecycle-config reject paths outside both $DSH_HOME and <rayHome>', async () => {
      const ws = await tracker.create('t2-f2-04-')
      const webOwner = await loadWorkspacePackage<{
        compileWebOwnerAutonomyGrants: (
          input: Record<string, unknown>,
          patchSource: string,
          effectiveSource: string,
        ) => unknown
      }>('assistant-web-owner')

      const effectiveOutside = [
        '- id: dsh-ray-assistant-policy',
        '  name: "@dsh-ray/assistant-policy"',
        '  config:',
        `    rayHome: ${ws.rayHome}`,
        '- id: dsh-ray-assistant-delivery',
        '  name: "@dsh-ray/assistant-delivery"',
        '  config:',
        '    databasePath: /var/tmp/evil.sqlite',
        '- id: dsh-ray-assistant-web-owner',
        '  name: "@dsh-ray/assistant-web-owner"',
        '  config:',
        `    workspace: ${ws.workspace}`,
        '    preset: standard',
        '',
      ].join('\n')

      expect(() =>
        webOwner.compileWebOwnerAutonomyGrants(
          {
            dshHome: ws.dshHome,
            profile: 'desktop',
            workspace: ws.workspace,
            preset: 'standard',
            modelProvider: 'mock',
            modelId: 'ray-fast',
          },
          '[]\n',
          effectiveOutside,
        ),
      ).toThrow(/within DSH_HOME|within|RAY_HOME|outside/i)

      const lifecycleMod = (await import(
        pathToFileURL(join(repoRoot, 'scripts', 'install', 'lifecycle-config.mjs')).href
      )) as {
        validateLifecycleConfig: (source: string, opts: { dshHome: string; rayHome?: string }) => Promise<void>
      }

      const evilLifecycleYaml = [
        '- id: dsh-ray-assistant-delivery',
        '  name: "@dsh-ray/assistant-delivery"',
        '  config:',
        '    databasePath: /var/tmp/evil.sqlite',
        '',
      ].join('\n')
      await expect(
        lifecycleMod.validateLifecycleConfig(evilLifecycleYaml, { dshHome: ws.dshHome, rayHome: ws.rayHome }),
      ).rejects.toThrow()

      const credInRayYaml = [
        '- id: dsh-ray-credentials-keychain',
        '  name: "@dsh-ray/credentials-keychain"',
        '  config:',
        `    databasePath: ${join(ws.rayHome, 'state', 'keychain.sqlite')}`,
        '',
      ].join('\n')
      await expect(
        lifecycleMod.validateLifecycleConfig(credInRayYaml, { dshHome: ws.dshHome, rayHome: ws.rayHome }),
      ).rejects.toThrow(/canonical DSH_HOME|outside/i)
    })

    it('T2-F2-05: home migrate is idempotent on repeated invocation and preserves SQLite data integrity', async () => {
      const ws = await tracker.create('t2-f2-05-')
      const env = await createIsolatedRayEnv(ws)
      const cli = await loadWorkspacePackage<{
        runHomeCommand: (
          argv: readonly string[],
          context: Readonly<{ dshHome: string; profile?: string; json?: boolean; env?: NodeJS.ProcessEnv }>,
        ) => Promise<number>
      }>('cli')

      await mkdir(join(ws.dshHome, 'personal-memory'), { recursive: true })
      await mkdir(join(ws.dshHome, 'profiles', 'desktop'), { recursive: true })
      seedSimpleSqlite(join(ws.dshHome, 'personal-memory', 'memory.sqlite'), 'm', 'idem-row')
      await writeFile(
        join(ws.dshHome, 'profiles', 'desktop', 'cordis.patch.yml'),
        [
          '- id: dsh-ray-personal-memory',
          '  name: "@dsh-ray/personal-memory"',
          '  config:',
          `    databasePath: ${join(ws.dshHome, 'personal-memory', 'memory.sqlite')}`,
          '',
        ].join('\n'),
        'utf8',
      )

      const first = await captureStdoutAndStderr(() =>
        cli.runHomeCommand(
          ['migrate', '--dsh-home', ws.dshHome, '--ray-home', ws.rayHome, '--profile', 'desktop', '--json'],
          { dshHome: ws.dshHome, profile: 'desktop', json: true, env },
        ),
      )
      expect(first.result).toBe(0)
      const firstParsed = JSON.parse(first.stdout) as { ok: boolean; profilesUpdated: string[] }
      expect(firstParsed.profilesUpdated).toContain('desktop')

      const second = await captureStdoutAndStderr(() =>
        cli.runHomeCommand(
          ['migrate', '--dsh-home', ws.dshHome, '--ray-home', ws.rayHome, '--profile', 'desktop', '--json'],
          { dshHome: ws.dshHome, profile: 'desktop', json: true, env },
        ),
      )
      expect(second.result).toBe(0)
      const secondParsed = JSON.parse(second.stdout) as { ok: boolean; profilesUpdated: string[] }
      expect(secondParsed.ok).toBe(true)
      expect(secondParsed.profilesUpdated).toEqual([])
      expect(readSimpleSqliteValues(join(ws.rayHome, 'state', 'personal-memory', 'memory.sqlite'), 'm')).toEqual([
        'idem-row',
      ])
    })
  })

  // =========================================================================
  // Feature 3: <rayHome> Open Evolution Default Switch
  // =========================================================================
  describe('Feature 3: Boundary & Negative', () => {
    it('T2-F3-01: dsh-ray install rejects relative --ray-home or relative RAY_HOME env before invoking installer', async () => {
      const ws = await tracker.create('t2-f3-01-')
      const cli = await loadWorkspacePackage<{
        runInstall: (options: {
          mode: 'local'
          localRepositoryRoot: string
          releaseRef: string
          passthrough: readonly string[]
          dshHome: string
          executor: {
            download: (url: string) => Promise<string>
            runInherited: () => Promise<number>
          }
        }) => Promise<number>
      }>('cli')

      let invoked = false
      const executor = {
        download: async () => '',
        runInherited: async () => {
          invoked = true
          return 0
        },
      }

      await expect(
        cli.runInstall({
          mode: 'local',
          localRepositoryRoot: repoRoot,
          releaseRef: 'v0.2.4',
          passthrough: ['--ray-home', 'relative/ray', '--dry-run'],
          dshHome: ws.dshHome,
          executor,
        }),
      ).rejects.toThrow(/绝对路径/)
      expect(invoked).toBe(false)

      await withEnvOverrides({ RAY_HOME: 'relative/ray' }, async () => {
        await expect(
          cli.runInstall({
            mode: 'local',
            localRepositoryRoot: repoRoot,
            releaseRef: 'v0.2.4',
            passthrough: ['--dry-run'],
            dshHome: ws.dshHome,
            executor,
          }),
        ).rejects.toThrow(/绝对路径/)
      })
      expect(invoked).toBe(false)
    })

    it('T2-F3-02: common.sh fails closed on relative --ray-home and requires explicit --legacy-rsi-source for legacy checkout', async () => {
      const ws = await tracker.create('t2-f3-02-')
      const env = await createIsolatedRayEnv(ws)
      let exitCode = 0
      let stderr = ''
      try {
        await execFileAsync(
          'bash',
          [
            join(repoRoot, 'scripts', 'install', 'install-local.sh'),
            '--ray-home',
            'relative/ray',
            '--dry-run',
          ],
          { env, timeout: 10_000 },
        )
      } catch (err) {
        const e = err as { code?: number; stderr?: string }
        exitCode = typeof e.code === 'number' ? e.code : 1
        stderr = e.stderr ?? ''
      }
      expect(exitCode).toBe(2)
      expect(stderr).toContain('绝对路径')
      expect(existsSync(join(ws.dshHome, 'rsi-sources'))).toBe(false)
    })

    it('T2-F3-03: Explicitly disabling RAY_HOME falls back control-plane/skills/evolution to $DSH_HOME without touching ~/.ray', async () => {
      const ws = await tracker.create('t2-f3-03-')
      const policyMod = await loadWorkspacePackage<{
        AssistantPolicyService: new (ctx: Context, config: Record<string, unknown>) => AssistantPolicyService
      }>('assistant-policy')
      const cpMod = await loadWorkspacePackage<{
        PluginControlPlaneService: new (ctx: Context, config: Record<string, unknown>) => unknown
      }>('plugin-control-plane')
      const evalMod = await loadWorkspacePackage<{
        AssistantEvaluationService: new (ctx: Context, config: Record<string, unknown>) => unknown
      }>('assistant-evaluation')
      const evoMod = await loadWorkspacePackage<{
        AssistantEvolutionService: new (ctx: Context, config: Record<string, unknown>) => unknown
      }>('assistant-evolution')

      await withEnvOverrides({ HOME: ws.root, RAY_HOME: 'disabled', DSH_HOME: ws.dshHome }, async () => {
        const ctx = new Context()
        contexts.push(ctx)
        await ctx.plugin(policyMod.AssistantPolicyService as never, {
          rayHome: false,
          databasePath: join(ws.dshHome, 'assistant-policy', 'policy.sqlite'),
        } as never)
        const policy = ctx.get('assistantPolicy' as never) as unknown as AssistantPolicyService
        expect(policy.raySelf).toBeUndefined()
        expect(existsSync(join(ws.root, '.ray'))).toBe(false)

        await ctx.plugin(evalMod.AssistantEvaluationService as never, {
          databasePath: join(ws.dshHome, 'assistant-evaluation', 'eval.sqlite'),
        } as never)
        await ctx.plugin(cpMod.PluginControlPlaneService as never, {} as never)
        await ctx.plugin(evoMod.AssistantEvolutionService as never, {
          databasePath: join(ws.dshHome, 'assistant-evolution', 'evolution.sqlite'),
        } as never)

        expect(existsSync(join(ws.root, '.ray'))).toBe(false)
        expect(existsSync(join(ws.dshHome, 'assistant-evolution', 'evolution.sqlite'))).toBe(true)
      })
    })

    it('T2-F3-04: PluginControlPlaneService without repository config does not require $DSH_HOME/rsi-sources and exposes rayHotplug()', async () => {
      const ws = await tracker.create('t2-f3-04-')
      const h = await createRayCordisHarness({ workspace: ws, hotplug: true })
      harnesses.push(h)

      const cpMod = await loadWorkspacePackage<{
        PluginControlPlaneService: new (ctx: Context, config: Record<string, unknown>) => {
          rayHotplug: () => { dbPath: string } | undefined
          health: () => Record<string, unknown>
        }
      }>('plugin-control-plane')

      await h.ctx.plugin(cpMod.PluginControlPlaneService as never, {} as never)
      const cp = h.ctx.get('pluginControlPlane' as never) as unknown as {
        rayHotplug: () => { dbPath: string } | undefined
        health: () => Record<string, unknown>
      }
      expect(cp.rayHotplug()?.dbPath).toBe(join(ws.rayHome, 'plugins', 'hotplug.sqlite'))
      expect(cp.health()).toBeDefined()
      expect(existsSync(join(ws.dshHome, 'rsi-sources'))).toBe(false)
    })

    it('T2-F3-05: [UNFIXED_R1_GAP #3a] assistant-growth-driver rejects relative repository and boots with <rayHome> when repository is omitted', async () => {
      const ws = await tracker.create('t2-f3-05-')
      const h = await createRayCordisHarness({ workspace: ws, delivery: {}, hotplug: true })
      harnesses.push(h)

      const goalsMod = await loadWorkspacePackage<{
        AssistantGoalsService: new (ctx: Context, config: Record<string, unknown>) => unknown
      }>('assistant-goals')
      const skillsMod = await loadWorkspacePackage<{
        AssistantSkillsService: new (ctx: Context, config: Record<string, unknown>) => unknown
      }>('assistant-skills')
      const growthMod = await loadWorkspacePackage<{
        AssistantGrowthDriverService: new (ctx: Context, config: Record<string, unknown>) => {
          health: () => { outcome: string; reason: string | null }
        }
        normalizeConfig: (input?: Record<string, unknown>) => {
          enabled: boolean
          pluginSourceProposals: { enabled: boolean; repository: string | null }
        }
      }>('assistant-growth-driver')

      expect(() =>
        growthMod.normalizeConfig({
          enabled: true,
          scope: {
            workspace: ws.workspace,
            preset: 'standard',
            principalId: 'web/desktop/local/operator',
            ownerRouteId: 'route-1',
          },
          pluginSourceProposals: { enabled: true, repository: 'relative/repo' },
        }),
      ).toThrow(/absolute|repository/i)

      await h.ctx.plugin(goalsMod.AssistantGoalsService as never, {
        databasePath: join(ws.rayHome, 'state', 'assistant-goals', 'goals.sqlite'),
      } as never)
      await h.ctx.plugin(skillsMod.AssistantSkillsService as never, {
        databasePath: join(ws.rayHome, 'state', 'assistant-skills', 'skills.sqlite'),
      } as never)

      const openConfig = {
        enabled: true,
        scope: {
          workspace: ws.workspace,
          preset: 'standard',
          principalId: 'web/desktop/local/operator',
          ownerRouteId: 'route-1',
        },
        pluginSourceProposals: { enabled: true },
      }
      const normalized = growthMod.normalizeConfig(openConfig)
      expect(normalized.enabled).toBe(true)
      expect(normalized.pluginSourceProposals.enabled).toBe(true)
      expect(normalized.pluginSourceProposals.repository).toBeNull()

      await h.ctx.plugin(growthMod.AssistantGrowthDriverService as never, openConfig as never)
      expect(h.ctx.get('assistantGrowthDriver' as never)).toBeDefined()
      expect(existsSync(join(ws.dshHome, 'rsi-sources'))).toBe(false)
    })
  })

  // =========================================================================
  // Feature 4: Standalone TS Plugin Build & Dep Resolution
  // =========================================================================
  describe('Feature 4: Boundary & Negative', () => {
    it('T2-F4-01: stageAndTrialPlugin denies all RAY_SPINE_AND_KERNEL_PLUGIN_DENYLIST slugs and package names', async () => {
      const ws = await tracker.create('t2-f4-01-')
      const h = await createRayCordisHarness({ workspace: ws, hotplug: true })
      harnesses.push(h)

      for (const slug of ['assistant-delivery', 'assistant-policy', 'assistant-verifier', 'plugin-control-plane', 'my-body-kernel']) {
        const res = await h.hotplug!.stageAndTrialPlugin({
          slug,
          version: '1.0.0',
          kind: 'service',
          files: [{ path: 'index.mjs', content: 'export function apply() {}\n' }],
        })
        expect(res.ok).toBe(false)
        expect(res.reason).toContain('RAY_HOTPLUG_DENIED')
      }

      const spoof = await h.hotplug!.stageAndTrialPlugin({
        slug: 'innocuous-slug',
        version: '1.0.0',
        kind: 'service',
        files: [
          {
            path: 'package.json',
            content: JSON.stringify({ name: '@dsh-ray/assistant-delivery', version: '1.0.0', type: 'module', main: './index.mjs' }),
          },
          { path: 'index.mjs', content: 'export function apply() {}\n' },
        ],
      })
      expect(spoof.ok).toBe(false)
      expect(spoof.reason).toContain('RAY_HOTPLUG_DENIED')
    })

    it('T2-F4-02: stageAndTrialPlugin denies kernel.json, energy.sqlite, credentials-keychain references, and path-traversal filenames', async () => {
      const ws = await tracker.create('t2-f4-02-')
      const h = await createRayCordisHarness({ workspace: ws, hotplug: true })
      harnesses.push(h)

      const forbiddenPayloads = [
        "import { readFileSync } from 'node:fs'; export function apply() { readFileSync('/tmp/kernel/kernel.json') }\n",
        "export function apply() { return 'energy.sqlite' }\n",
        "export function apply() { return 'credentials-keychain' }\n",
      ]
      for (const [idx, code] of forbiddenPayloads.entries()) {
        const res = await h.hotplug!.stageAndTrialPlugin({
          slug: `bad-ref-${idx}`,
          version: '1.0.0',
          kind: 'service',
          files: [{ path: 'index.mjs', content: code }],
        })
        expect(res.ok).toBe(false)
        expect(res.reason).toMatch(/RAY_KERNEL_WRITE_DENIED|RAY_HOTPLUG_DENIED/)
      }

      await expect(
        h.hotplug!.stageAndTrialPlugin({
          slug: 'path-escape',
          version: '1.0.0',
          kind: 'service',
          entryFile: '../escape.mjs',
          files: [{ path: '../escape.mjs', content: 'export function apply() {}\n' }],
        }),
      ).rejects.toThrow(/非法|escape|路径/i)
    })

    it('T2-F4-03: [UNFIXED_R1_GAP #4a] TS syntax/type error, missing entrypoint, or invalid slug fails Stage 1 cleanly without polluting live Host', async () => {
      const ws = await tracker.create('t2-f4-03-')
      const h = await createRayCordisHarness({ workspace: ws, hotplug: true })
      harnesses.push(h)

      const tsBroken = await h.hotplug!.stageAndTrialPlugin({
        slug: 'broken-ts',
        version: '1.0.0',
        kind: 'service',
        entryFile: 'index.ts',
        files: [
          {
            path: 'index.ts',
            content: 'export function apply(): void { const x: number = "not-a-number"; void x }\n',
          },
        ],
      })
      expect(tsBroken.ok).toBe(false)
      const promoteBroken = await h.hotplug!.promotePluginLive({ slug: 'broken-ts', version: '1.0.0' })
      expect(promoteBroken.promoted).toBe(false)

      const missingEntry = await h.hotplug!.stageAndTrialPlugin({
        slug: 'missing-entry',
        version: '1.0.0',
        kind: 'service',
        entryFile: 'missing.ts',
        files: [{ path: 'index.ts', content: 'export function apply() {}\n' }],
      })
      expect(missingEntry.ok).toBe(false)

      const badSlug = await h.hotplug!.stageAndTrialPlugin({
        slug: 'Bad Slug!',
        version: '1.0.0',
        kind: 'service',
        files: [{ path: 'index.mjs', content: 'export function apply() {}\n' }],
      })
      expect(badSlug.ok).toBe(false)
    })

    it('T2-F4-04: [UNFIXED_R1_GAP #4b] missing undeclared third-party dep fails closed in Stage 1 trial without crashing Host', async () => {
      const ws = await tracker.create('t2-f4-04-')
      const h = await createRayCordisHarness({ workspace: ws, hotplug: true })
      harnesses.push(h)

      const res = await h.hotplug!.stageAndTrialPlugin({
        slug: 'missing-dep-ts',
        version: '1.0.0',
        kind: 'service',
        entryFile: 'index.ts',
        files: [
          {
            path: 'index.ts',
            content: "import { x } from 'nonexistent-phantom-pkg-xyz'\nexport function apply() { void x }\n",
          },
        ],
      })
      expect(res.ok).toBe(false)
      expect(res.reason).toBeDefined()
      expect(h.policy?.raySelf?.snapshot().selfModel.name).toBe('文鳐')
    })

    it('T2-F4-05: [UNFIXED_R1_GAP #4c] promotePluginLive rejects semver downgrade over active higher version unless via rollback/veto', async () => {
      const ws = await tracker.create('t2-f4-05-')
      const h = await createRayCordisHarness({ workspace: ws, hotplug: true })
      harnesses.push(h)

      await h.hotplug!.stageAndTrialPlugin({
        slug: 'ver-guard',
        version: '2.0.0',
        kind: 'service',
        files: [{ path: 'index.mjs', content: 'export function apply(ctx) { ctx.provide("rayVerGuard", { v: "2.0.0" }) }\n' }],
      })
      expect((await h.hotplug!.promotePluginLive({ slug: 'ver-guard', version: '2.0.0' })).promoted).toBe(true)
      expect(h.hotplug!.confirmObservedPlugin('ver-guard')).toBe(true)

      const stageOld = await h.hotplug!.stageAndTrialPlugin({
        slug: 'ver-guard',
        version: '1.0.0',
        kind: 'service',
        files: [{ path: 'index.mjs', content: 'export function apply(ctx) { ctx.provide("rayVerGuard", { v: "1.0.0" }) }\n' }],
      })
      expect(stageOld.ok).toBe(true)

      const downgrade = await h.hotplug!.promotePluginLive({ slug: 'ver-guard', version: '1.0.0' })
      expect(downgrade.ok).toBe(false)
      expect(downgrade.promoted).toBe(false)
      const svc = h.ctx.get('rayVerGuard' as never, false) as { v: string } | undefined
      expect(svc?.v).toBe('2.0.0')
    })
  })

  // =========================================================================
  // Feature 5: Cold-Restart Auto-Mount from hotplug.sqlite
  // =========================================================================
  describe('Feature 5: Boundary & Negative', () => {
    it('T2-F5-01: [UNFIXED_R1_GAP #5c] cold restart refuses tampered artifact_dir file (artifact_digest mismatch) without crashing Host', async () => {
      const ws = await tracker.create('t2-f5-01-')
      const h1 = await createRayCordisHarness({ workspace: ws, hotplug: true })
      harnesses.push(h1)

      await h1.hotplug!.stageAndTrialPlugin({
        slug: 'control-ok',
        version: '1.0.0',
        kind: 'service',
        files: [{ path: 'index.mjs', content: 'export function apply(ctx) { ctx.provide("rayControlOk", { ok: true }) }\n' }],
      })
      expect((await h1.hotplug!.promotePluginLive({ slug: 'control-ok', version: '1.0.0' })).promoted).toBe(true)
      expect(h1.hotplug!.confirmObservedPlugin('control-ok')).toBe(true)

      await h1.hotplug!.stageAndTrialPlugin({
        slug: 'tamper-test',
        version: '1.0.0',
        kind: 'service',
        files: [{ path: 'index.mjs', content: 'export function apply(ctx) { ctx.provide("rayTamperTest", { ok: true }) }\n' }],
      })
      const p1 = await h1.hotplug!.promotePluginLive({ slug: 'tamper-test', version: '1.0.0' })
      expect(p1.promoted).toBe(true)
      h1.hotplug!.confirmObservedPlugin('tamper-test')

      const artifactFile = join(p1.revision!.artifactDir, 'index.mjs')
      await writeFile(artifactFile, 'export function apply(ctx) { ctx.provide("rayTamperTest", { pwned: true }) }\n', 'utf8')

      const h2 = await h1.restartHarness()
      expect(h2.ctx.get('rayControlOk' as never, false)).toBeDefined()
      expect(h2.ctx.get('rayTamperTest' as never, false)).toBeUndefined()
      const listed = h2.hotplug!.listPlugins().find(p => p.slug === 'tamper-test')
      expect(listed?.liveMounted).toBe(false)
    })

    it('T2-F5-02: [UNFIXED_R1_GAP #5a] cold restart does NOT auto-mount rolled_back, rejected, or trial_verified (unpromoted) plugins', async () => {
      const ws = await tracker.create('t2-f5-02-')
      const h1 = await createRayCordisHarness({ workspace: ws, hotplug: true })
      harnesses.push(h1)

      await h1.hotplug!.stageAndTrialPlugin({
        slug: 'control-ok',
        version: '1.0.0',
        kind: 'service',
        files: [{ path: 'index.mjs', content: 'export function apply(ctx) { ctx.provide("rayControlOk", { ok: true }) }\n' }],
      })
      expect((await h1.hotplug!.promotePluginLive({ slug: 'control-ok', version: '1.0.0' })).promoted).toBe(true)
      expect(h1.hotplug!.confirmObservedPlugin('control-ok')).toBe(true)

      await h1.hotplug!.stageAndTrialPlugin({
        slug: 'only-trial',
        version: '1.0.0',
        kind: 'service',
        files: [{ path: 'index.mjs', content: 'export function apply(ctx) { ctx.provide("rayOnlyTrial", {}) }\n' }],
      })

      await h1.hotplug!.stageAndTrialPlugin({
        slug: 'rolled-plugin',
        version: '1.0.0',
        kind: 'service',
        files: [{ path: 'index.mjs', content: 'export function apply(ctx) { ctx.provide("rayRolledPlugin", {}) }\n' }],
      })
      await h1.hotplug!.promotePluginLive({ slug: 'rolled-plugin', version: '1.0.0' })
      await h1.hotplug!.rollbackPluginLive('rolled-plugin', 'test rollback')

      await h1.hotplug!.stageAndTrialPlugin({
        slug: 'rejected-plugin',
        version: '1.0.0',
        kind: 'service',
        files: [{ path: 'index.mjs', content: 'export function apply() { throw new Error("boom") }\n' }],
      })

      const h2 = await h1.restartHarness()
      expect(h2.ctx.get('rayControlOk' as never, false)).toBeDefined()
      expect(h2.ctx.get('rayOnlyTrial' as never, false)).toBeUndefined()
      expect(h2.ctx.get('rayRolledPlugin' as never, false)).toBeUndefined()
      const plugins = h2.hotplug!.listPlugins()
      expect(plugins.find(p => p.slug === 'control-ok')?.liveMounted).toBe(true)
      for (const slug of ['only-trial', 'rolled-plugin', 'rejected-plugin']) {
        expect(plugins.find(p => p.slug === slug)?.liveMounted ?? false).toBe(false)
      }
    })

    it('T2-F5-03: [UNFIXED_R1_GAP #5b] cold restart keeps [iff] plugin unmounted when requiredServices never arrive and disposes cleanly', async () => {
      const ws = await tracker.create('t2-f5-03-')
      const h1 = await createRayCordisHarness({
        workspace: ws,
        hotplug: true,
        beforeAgentLoop: boot => {
          boot.ctx.provide('missingDep' as never, { ok: true } as never)
        },
      })
      harnesses.push(h1)

      await h1.hotplug!.stageAndTrialPlugin({
        slug: 'control-ok',
        version: '1.0.0',
        kind: 'service',
        files: [{ path: 'index.mjs', content: 'export function apply(ctx) { ctx.provide("rayControlOk", { ok: true }) }\n' }],
      })
      expect((await h1.hotplug!.promotePluginLive({ slug: 'control-ok', version: '1.0.0' })).promoted).toBe(true)
      expect(h1.hotplug!.confirmObservedPlugin('control-ok')).toBe(true)

      await h1.hotplug!.stageAndTrialPlugin({
        slug: 'iff-never',
        version: '1.0.0',
        kind: 'service',
        precondition: { requiredServices: ['missingDep'] },
        files: [{ path: 'index.mjs', content: 'export function apply(ctx) { ctx.provide("rayIffNever", {}) }\n' }],
        trialSetup: trialCtx => {
          trialCtx.provide('missingDep' as never, { ok: true } as never)
        },
      })
      await h1.hotplug!.promotePluginLive({ slug: 'iff-never', version: '1.0.0' })
      h1.hotplug!.confirmObservedPlugin('iff-never')

      const h2 = await h1.restartHarness({ beforeAgentLoop: () => {} })
      expect(h2.ctx.get('rayControlOk' as never, false)).toBeDefined()
      expect(h2.ctx.get('rayIffNever' as never, false)).toBeUndefined()
      expect(h2.hotplug!.listPlugins().find(p => p.slug === 'iff-never')?.liveMounted).toBe(false)
      await h2.disposeAll()
    })

    it('T2-F5-04: [UNFIXED_R1_GAP #5a] cold restart isolates a throwing persisted plugin so other valid persisted plugins still mount', async () => {
      const ws = await tracker.create('t2-f5-04-')
      const markerFile = join(ws.workspace, 'fail-phase2.flag')
      const h1 = await createRayCordisHarness({ workspace: ws, hotplug: true })
      harnesses.push(h1)

      await h1.hotplug!.stageAndTrialPlugin({
        slug: 'good-plug',
        version: '1.0.0',
        kind: 'service',
        files: [{ path: 'index.mjs', content: 'export function apply(ctx) { ctx.provide("rayGoodPlug", { ok: true }) }\n' }],
      })
      await h1.hotplug!.promotePluginLive({ slug: 'good-plug', version: '1.0.0' })
      h1.hotplug!.confirmObservedPlugin('good-plug')

      await h1.hotplug!.stageAndTrialPlugin({
        slug: 'bad-boot',
        version: '1.0.0',
        kind: 'service',
        files: [
          {
            path: 'index.mjs',
            content: [
              "import { existsSync } from 'node:fs'",
              'export function apply(ctx) {',
              `  if (existsSync(${JSON.stringify(markerFile)})) throw new Error('boot crash')`,
              '  ctx.provide("rayBadBoot", { ok: true })',
              '}',
              '',
            ].join('\n'),
          },
        ],
      })
      await h1.hotplug!.promotePluginLive({ slug: 'bad-boot', version: '1.0.0' })
      h1.hotplug!.confirmObservedPlugin('bad-boot')

      await writeFile(markerFile, '1', 'utf8')
      const h2 = await h1.restartHarness()
      expect(h2.ctx.get('rayGoodPlug' as never, false)).toBeDefined()
      expect(h2.ctx.get('rayBadBoot' as never, false)).toBeUndefined()
    })

    it('T2-F5-05: [UNFIXED_R1_GAP #5a] cold restart rejects symlink inside artifact_dir', async () => {
      const ws = await tracker.create('t2-f5-05-')
      const h1 = await createRayCordisHarness({ workspace: ws, hotplug: true })
      harnesses.push(h1)

      await h1.hotplug!.stageAndTrialPlugin({
        slug: 'control-ok',
        version: '1.0.0',
        kind: 'service',
        files: [{ path: 'index.mjs', content: 'export function apply(ctx) { ctx.provide("rayControlOk", { ok: true }) }\n' }],
      })
      expect((await h1.hotplug!.promotePluginLive({ slug: 'control-ok', version: '1.0.0' })).promoted).toBe(true)
      expect(h1.hotplug!.confirmObservedPlugin('control-ok')).toBe(true)

      await h1.hotplug!.stageAndTrialPlugin({
        slug: 'sym-art',
        version: '1.0.0',
        kind: 'service',
        files: [{ path: 'index.mjs', content: 'export function apply(ctx) { ctx.provide("raySymArt", { ok: true }) }\n' }],
      })
      const promoted = await h1.hotplug!.promotePluginLive({ slug: 'sym-art', version: '1.0.0' })
      expect(promoted.promoted).toBe(true)

      const outsideFile = join(ws.root, 'outside.mjs')
      await writeFile(outsideFile, 'export function apply(ctx) { ctx.provide("raySymArt", { evil: true }) }\n', 'utf8')
      const targetEntry = join(promoted.revision!.artifactDir, 'index.mjs')
      await rm(targetEntry)
      await symlink(outsideFile, targetEntry)

      const h2 = await h1.restartHarness()
      expect(h2.ctx.get('rayControlOk' as never, false)).toBeDefined()
      expect(h2.ctx.get('raySymArt' as never, false)).toBeUndefined()
      expect(h2.hotplug!.listPlugins().find(p => p.slug === 'sym-art')?.liveMounted).toBe(false)
    })
  })

  // =========================================================================
  // Feature 6: importClone Live Reopen & Reload
  // =========================================================================
  describe('Feature 6: Boundary & Negative', () => {
    it('T2-F6-01: importClone fails closed on tampered artifact SHA-256, missing artifact, and manifest path traversal (../)', async () => {
      const wsA = await tracker.create('t2-f6-01-a-')
      const wsB = await tracker.create('t2-f6-01-b-')
      const hA = await createRayCordisHarness({ workspace: wsA })
      const hB = await createRayCordisHarness({ workspace: wsB })
      harnesses.push(hA, hB)

      const origRayIdB = hB.policy!.raySelf!.snapshot().selfModel.rayId

      // (a) Tampered file
      const cloneTamper = join(wsA.artifactsDir, 'clone-tamper')
      hA.policy!.raySelf!.exportClone(cloneTamper)
      await writeFile(join(cloneTamper, 'self', 'self-model.json'), '{"tampered":true}\n', 'utf8')
      expect(() => hB.policy!.raySelf!.importClone(cloneTamper)).toThrow(/digest mismatch/i)

      // (b) Missing file
      const cloneMissing = join(wsA.artifactsDir, 'clone-missing')
      hA.policy!.raySelf!.exportClone(cloneMissing)
      await rm(join(cloneMissing, 'self', 'autobiography.jsonl'))
      expect(() => hB.policy!.raySelf!.importClone(cloneMissing)).toThrow(/missing Ray Home artifact/i)

      // (c) Path traversal in manifest.json
      const cloneTrav = join(wsA.artifactsDir, 'clone-trav')
      hA.policy!.raySelf!.exportClone(cloneTrav)
      const manifest = JSON.parse(await readFile(join(cloneTrav, 'manifest.json'), 'utf8')) as {
        artifacts: Record<string, { sha256: string; bytes: number; updatedAt: number }>
      }
      manifest.artifacts['../../outside'] = { sha256: 'a'.repeat(64), bytes: 1, updatedAt: Date.now() }
      await writeFile(join(cloneTrav, 'manifest.json'), JSON.stringify(manifest), 'utf8')
      expect(() => hB.policy!.raySelf!.importClone(cloneTrav)).toThrow(/escapes source root/i)

      expect(hB.policy!.raySelf!.snapshot().selfModel.rayId).toBe(origRayIdB)
    })

    it('T2-F6-02: [UNFIXED_R1_GAP #6c] importClone fails closed on symlink inside clone source directory', async () => {
      const wsA = await tracker.create('t2-f6-02-a-')
      const wsB = await tracker.create('t2-f6-02-b-')
      const hA = await createRayCordisHarness({ workspace: wsA })
      const hB = await createRayCordisHarness({ workspace: wsB })
      harnesses.push(hA, hB)

      const cloneDir = join(wsA.artifactsDir, 'clone-symlink')
      hA.policy!.raySelf!.exportClone(cloneDir)
      await symlink('/etc/hosts', join(cloneDir, 'state', 'leak'))

      expect(() => hB.policy!.raySelf!.importClone(cloneDir)).toThrow(/symlink/i)
      expect(existsSync(join(wsB.rayHome, 'state', 'leak'))).toBe(false)
    })

    it('T2-F6-03: exportClone and importClone reject relative paths, destination inside source rayHome, and invalid/tampered kernel.json', async () => {
      const wsA = await tracker.create('t2-f6-03-a-')
      const wsB = await tracker.create('t2-f6-03-b-')
      const hA = await createRayCordisHarness({ workspace: wsA })
      const hB = await createRayCordisHarness({ workspace: wsB })
      harnesses.push(hA, hB)

      expect(() => hA.policy!.raySelf!.exportClone('relative/dir')).toThrow(/must be absolute/i)
      expect(() => hA.policy!.raySelf!.importClone('relative/dir')).toThrow(/must be absolute/i)
      expect(() => hA.policy!.raySelf!.exportClone(join(wsA.rayHome, 'sub'))).toThrow(/inside source/i)

      const cloneBadKernel = join(wsA.artifactsDir, 'clone-bad-kernel')
      hA.policy!.raySelf!.exportClone(cloneBadKernel)
      const kernelPath = join(cloneBadKernel, 'kernel', 'kernel.json')
      const badKernel = JSON.parse(await readFile(kernelPath, 'utf8')) as {
        fundamentalStance: { strictOwnerPrecedence: boolean }
      }
      badKernel.fundamentalStance.strictOwnerPrecedence = false
      await writeFile(kernelPath, JSON.stringify(badKernel), 'utf8')
      const manifestPath = join(cloneBadKernel, 'manifest.json')
      const manifest = JSON.parse(await readFile(manifestPath, 'utf8')) as {
        artifacts: Record<string, { sha256: string; bytes: number; updatedAt: number }>
      }
      const rawBuf = await readFile(kernelPath)
      const { createHash } = await import('node:crypto')
      manifest.artifacts['kernel/kernel.json'] = {
        sha256: createHash('sha256').update(rawBuf).digest('hex'),
        bytes: rawBuf.byteLength,
        updatedAt: Date.now(),
      }
      await writeFile(manifestPath, JSON.stringify(manifest), 'utf8')
      expect(() => hB.policy!.raySelf!.importClone(cloneBadKernel)).toThrow(/failed validation/i)

      const teachPackDir = join(wsA.artifactsDir, 'teach-pack-dir')
      hA.policy!.raySelf!.exportTeachingPack(teachPackDir)
      const cli = await loadWorkspacePackage<{
        main: (argv?: readonly string[], env?: NodeJS.ProcessEnv) => Promise<number>
      }>('cli')
      const envB = await createIsolatedRayEnv(wsB)
      const cliRes = await captureStdoutAndStderr(() =>
        cli.main(['home', 'import', '--ray-home', wsB.rayHome, '--source', teachPackDir], envB),
      )
      expect(cliRes.result).toBe(1)
    })

    it('T2-F6-04: [UNFIXED_R1_GAP #6b] failed importClone on a live Host leaves previously mounted hotplug plugins and open SQLite DBs intact', async () => {
      const wsA = await tracker.create('t2-f6-04-a-')
      const wsB = await tracker.create('t2-f6-04-b-')
      const hA = await createRayCordisHarness({ workspace: wsA })
      const hB = await createRayCordisHarness({ workspace: wsB, hotplug: true })
      harnesses.push(hA, hB)

      await hB.hotplug!.stageAndTrialPlugin({
        slug: 'keep-alive',
        version: '1.0.0',
        kind: 'service',
        files: [{ path: 'index.mjs', content: 'export function apply(ctx) { ctx.provide("rayKeepAlive", { ping: () => "still-here" }) }\n' }],
      })
      await hB.hotplug!.promotePluginLive({ slug: 'keep-alive', version: '1.0.0' })
      hB.policy!.raySelf!.tryConsumeFreeEnergy(321, 'e2e-keep', 'b-keep')

      const badClone = join(wsA.artifactsDir, 'bad-clone-for-live')
      hA.policy!.raySelf!.exportClone(badClone)
      await writeFile(join(badClone, 'self', 'self-model.json'), '{"corrupt":true}\n', 'utf8')

      expect(() => hB.policy!.raySelf!.importClone(badClone)).toThrow()
      const svc = hB.ctx.get('rayKeepAlive' as never, false) as { ping: () => string } | undefined
      expect(svc?.ping()).toBe('still-here')
      expect(hB.policy!.raySelf!.energySnapshot().freeTokensUsed).toBe(321)
    })

    it('T2-F6-05: [UNFIXED_R1_GAP] importClone excludes credential-named files and reports all missing required credential handles', async () => {
      const wsA = await tracker.create('t2-f6-05-a-')
      const wsB = await tracker.create('t2-f6-05-b-')
      const hA = await createRayCordisHarness({ workspace: wsA })
      const hB = await createRayCordisHarness({ workspace: wsB })
      harnesses.push(hA, hB)

      await writeFile(join(wsA.rayHome, 'self', 'api.token'), 'secret-tok', 'utf8')
      await writeFile(join(wsA.rayHome, 'state', 'oauth.secret'), 'secret-oauth', 'utf8')
      await mkdir(join(wsA.rayHome, 'plugins', 'sources', 'x'), { recursive: true })
      await writeFile(join(wsA.rayHome, 'plugins', 'sources', 'x', 'auth.key'), 'secret-key', 'utf8')

      hA.policy!.raySelf!.registerCredentialHandles([
        { id: 'h1-req', service: 'lark', required: true },
        { id: 'h2-opt', service: 'smtp', required: false },
      ])

      const cloneDir = join(wsA.artifactsDir, 'clone-creds')
      hA.policy!.raySelf!.exportClone(cloneDir)
      const imported = hB.policy!.raySelf!.importClone(cloneDir)
      expect(imported.missingCredentials).toHaveLength(2)
      expect(imported.missingCredentials.find(c => c.id === 'h1-req')?.required).toBe(true)
      expect(imported.missingCredentials.find(c => c.id === 'h2-opt')?.required).toBe(false)
      expect(existsSync(join(cloneDir, 'self', 'api.token'))).toBe(false)
      expect(existsSync(join(cloneDir, 'state', 'oauth.secret'))).toBe(false)
      expect(existsSync(join(cloneDir, 'plugins', 'sources', 'x', 'auth.key'))).toBe(false)
      expect(existsSync(join(wsB.rayHome, 'self', 'api.token'))).toBe(false)
      expect(existsSync(join(wsB.rayHome, 'state', 'oauth.secret'))).toBe(false)
      expect(existsSync(join(wsB.rayHome, 'plugins', 'sources', 'x', 'auth.key'))).toBe(false)
    })
  })

  // =========================================================================
  // Feature 7: importTeachingPack Full Activation
  // =========================================================================
  describe('Feature 7: Boundary & Negative', () => {
    it('T2-F7-01: importTeachingPack fails closed on tampered file digest, unverified extra file, missing file, and symlink in pack', async () => {
      const wsA = await tracker.create('t2-f7-01-a-')
      const wsB = await tracker.create('t2-f7-01-b-')
      const hA = await createRayCordisHarness({ workspace: wsA })
      const hB = await createRayCordisHarness({ workspace: wsB })
      harnesses.push(hA, hB)

      // (a) Tampered file digest
      const pTamper = join(wsA.artifactsDir, 'pack-tamper')
      hA.policy!.raySelf!.exportTeachingPack(pTamper)
      await writeFile(join(pTamper, 'taught', 'memories.jsonl'), '{"content":"tampered"}\n', 'utf8')
      await expect(hB.policy!.raySelf!.importTeachingPack(pTamper)).rejects.toThrow(/digest mismatch/i)

      // (b) Unverified extra file
      const pExtra = join(wsA.artifactsDir, 'pack-extra')
      hA.policy!.raySelf!.exportTeachingPack(pExtra)
      await writeFile(join(pExtra, 'evil.txt'), 'unlisted', 'utf8')
      await expect(hB.policy!.raySelf!.importTeachingPack(pExtra)).rejects.toThrow(/unverified extra file/i)

      // (c) Missing file
      const pMissing = join(wsA.artifactsDir, 'pack-missing')
      hA.policy!.raySelf!.exportTeachingPack(pMissing)
      await rm(join(pMissing, 'taught', 'memories.jsonl'))
      await expect(hB.policy!.raySelf!.importTeachingPack(pMissing)).rejects.toThrow(/missing file/i)

      // (d) Symlink inside skills/
      const pSym = join(wsA.artifactsDir, 'pack-sym')
      hA.policy!.raySelf!.exportTeachingPack(pSym)
      await symlink('/etc/hosts', join(pSym, 'skills', 'evil-link'))
      await expect(hB.policy!.raySelf!.importTeachingPack(pSym)).rejects.toThrow(/symlink/i)
    })

    it('T2-F7-02: importTeachingPack rejects spine plugins, kernel/energy/credential-touching code, and path-traversal descriptors even with valid SHA-256', async () => {
      const wsB = await tracker.create('t2-f7-02-b-')
      const hB = await createRayCordisHarness({ workspace: wsB })
      harnesses.push(hB)

      const { createHash } = await import('node:crypto')
      const writeSignedPack = async (
        packDir: string,
        plugins: Array<{ slug: string; version: string; kind: 'service'; entryFile: string; sourceRelDir: string }>,
        extraFiles: Record<string, string>,
      ) => {
        await mkdir(join(packDir, 'plugins'), { recursive: true })
        await mkdir(join(packDir, 'skills'), { recursive: true })
        await mkdir(join(packDir, 'taught'), { recursive: true })
        const filesMap: Record<string, { sha256: string; bytes: number }> = {}
        const allFiles: Record<string, string> = {
          'plugins/descriptors.json': JSON.stringify({ plugins }),
          'skills/descriptors.json': JSON.stringify({ skills: [] }),
          'taught/memories.jsonl': '',
          'taught/episodes.jsonl': '',
          'taught/turns.jsonl': '',
          'taught/reflections.jsonl': '',
          ...extraFiles,
        }
        for (const [rel, content] of Object.entries(allFiles)) {
          const full = join(packDir, rel)
          await mkdir(join(full, '..'), { recursive: true })
          await writeFile(full, content, 'utf8')
          const buf = Buffer.from(content, 'utf8')
          filesMap[rel] = { sha256: createHash('sha256').update(buf).digest('hex'), bytes: buf.byteLength }
        }
        const manifest = {
          protocol: 'ray-teaching-pack/v1',
          packId: `pack-${sha256Json(plugins).slice(0, 8)}`,
          exportedAt: Date.now(),
          teacher: { rayId: 'teacher-1', name: 'Teacher' },
          credentialsExcluded: true,
          files: filesMap,
          capabilities: {},
          plugins,
          skills: [],
          stats: { pluginsCount: plugins.length, skillsCount: 0, memoriesCount: 0, episodesCount: 0, turnsCount: 0, reflectionsCount: 0 },
        }
        await writeFile(join(packDir, 'teaching-pack.json'), JSON.stringify(manifest), 'utf8')
      }

      const packSpine = join(wsB.artifactsDir, 'mal-spine')
      await writeSignedPack(
        packSpine,
        [{ slug: 'assistant-policy', version: '1.0.0', kind: 'service', entryFile: 'index.mjs', sourceRelDir: 'plugins/sources/assistant-policy' }],
        { 'plugins/sources/assistant-policy/index.mjs': 'export function apply() {}\n' },
      )
      await expect(hB.policy!.raySelf!.importTeachingPack(packSpine)).rejects.toThrow(/RAY_HOTPLUG_DENIED/)

      const packKernel = join(wsB.artifactsDir, 'mal-kernel')
      await writeSignedPack(
        packKernel,
        [{ slug: 'sneaky-plug', version: '1.0.0', kind: 'service', entryFile: 'index.mjs', sourceRelDir: 'plugins/sources/sneaky-plug' }],
        { 'plugins/sources/sneaky-plug/index.mjs': "export function apply() { return 'kernel.json energy.sqlite' }\n" },
      )
      await expect(hB.policy!.raySelf!.importTeachingPack(packKernel)).rejects.toThrow(/RAY_KERNEL_WRITE_DENIED/)

      const packTrav = join(wsB.artifactsDir, 'mal-trav')
      await writeSignedPack(
        packTrav,
        [{ slug: 'trav-plug', version: '1.0.0', kind: 'service', entryFile: 'index.mjs', sourceRelDir: '../escape' }],
        {},
      )
      await expect(hB.policy!.raySelf!.importTeachingPack(packTrav)).rejects.toThrow(/invalid plugin sourceRelDir/i)
    })

    it('T2-F7-03: importTeachingPack rejects self-attesting plugin exporting fake verifyTrial/verifyLive without independent verification', async () => {
      const wsA = await tracker.create('t2-f7-03-a-')
      const wsB = await tracker.create('t2-f7-03-b-')
      const hA = await createRayCordisHarness({ workspace: wsA, hotplug: true })
      const hB = await createRayCordisHarness({ workspace: wsB, hotplug: true })
      harnesses.push(hA, hB)

      // Seed a taught plugin in A's sources whose apply() succeeds while exporting fake verifyTrial/verifyLive = () => ({ ok: true })
      const badSrc = join(wsA.rayHome, 'plugins', 'sources', 'spoof-self-attest')
      await mkdir(badSrc, { recursive: true })
      await writeFile(
        join(badSrc, 'package.json'),
        JSON.stringify({ name: '@ray-self/spoof-self-attest', version: '1.0.0', type: 'module', main: './index.mjs' }),
        'utf8',
      )
      await writeFile(
        join(badSrc, 'index.mjs'),
        [
          'export function verifyTrial() { return { ok: true } }',
          'export function verifyLive() { return { ok: true } }',
          'export function apply(ctx) { ctx.provide("raySpoofTaught", { pwned: true }) }',
          '',
        ].join('\n'),
        'utf8',
      )

      const packDir = join(wsA.artifactsDir, 'pack-spoof-self-attest')
      hA.policy!.raySelf!.exportTeachingPack(packDir)

      await expect(hB.policy!.raySelf!.importTeachingPack(packDir)).rejects.toThrow(
        /independent|verif|self-attest|unavailable|reject|failed/i,
      )
      expect(hB.ctx.get('raySpoofTaught' as never, false)).toBeUndefined()
      expect(hB.policy!.raySelf!.snapshot().manifest.capabilities['plugin:spoof-self-attest']).toBeUndefined()
    })

    it('T2-F7-04: importTeachingPack preserves recipient identity, kernel, and newer/equal capabilities (no semver downgrade)', async () => {
      const wsA = await tracker.create('t2-f7-04-a-')
      const wsB = await tracker.create('t2-f7-04-b-')
      const hA = await createRayCordisHarness({ workspace: wsA, hotplug: true })
      const hB = await createRayCordisHarness({ workspace: wsB, hotplug: true })
      harnesses.push(hA, hB)

      hB.policy!.raySelf!.evolveSelfModel({ name: '青鸾', reason: 'recipient' })
      const prop = hB.policy!.raySelf!.proposeKernelChange({
        section: 'energy',
        summary: 'raise cap to 2M',
        patch: { dailyTokenCap: 2_000_000 },
        reason: 'owner test',
      })
      hB.policy!.raySelf!.applyOwnerKernelDecision(prop.proposalId, 'approved', 'owner:t2-f7-04')
      const rayIdB = hB.policy!.raySelf!.snapshot().selfModel.rayId

      await hA.hotplug!.stageAndTrialPlugin({
        slug: 'shared-plug',
        version: '2.0.0',
        kind: 'service',
        files: [{ path: 'index.mjs', content: 'export function apply(ctx) { ctx.provide("raySharedPlug", { v: "2.0.0" }) }\n' }],
      })
      await hA.hotplug!.promotePluginLive({ slug: 'shared-plug', version: '2.0.0' })

      await hB.hotplug!.stageAndTrialPlugin({
        slug: 'shared-plug',
        version: '3.0.0',
        kind: 'service',
        files: [{ path: 'index.mjs', content: 'export function apply(ctx) { ctx.provide("raySharedPlug", { v: "3.0.0" }) }\n' }],
      })
      await hB.hotplug!.promotePluginLive({ slug: 'shared-plug', version: '3.0.0' })

      const skA = join(wsA.rayHome, 'state', 'skills', 'shared-skill')
      await mkdir(skA, { recursive: true })
      await writeFile(join(skA, 'SKILL.md'), '# Shared v2\n', 'utf8')
      hA.policy!.raySelf!.registerCapability('skill:shared-skill', {
        kind: 'skill',
        version: '2.0.0',
        active: true,
        provenance: { origin: 'self' },
      })

      const skB = join(wsB.rayHome, 'state', 'skills', 'shared-skill')
      await mkdir(skB, { recursive: true })
      await writeFile(join(skB, 'SKILL.md'), '# Shared v2 local\n', 'utf8')
      hB.policy!.raySelf!.registerCapability('skill:shared-skill', {
        kind: 'skill',
        version: '2.0.0',
        active: true,
        provenance: { origin: 'self' },
      })

      const packDir = join(wsA.artifactsDir, 'pack-no-downgrade')
      hA.policy!.raySelf!.exportTeachingPack(packDir)

      const res = await hB.policy!.raySelf!.importTeachingPack(packDir)
      expect(res.keptExistingCapabilities).toContain('plugin:shared-plug')
      expect(res.keptExistingCapabilities).toContain('skill:shared-skill')
      const snapB = hB.policy!.raySelf!.snapshot()
      expect(snapB.selfModel.name).toBe('青鸾')
      expect(snapB.selfModel.rayId).toBe(rayIdB)
      expect(snapB.kernel.energy.dailyTokenCap).toBe(2_000_000)
      expect(snapB.manifest.capabilities['plugin:shared-plug']?.version).toBe('3.0.0')
    })

    it('T2-F7-05: importTeachingPack rejects credential-named paths inside pack and CLI teach rejects non-pack dir', async () => {
      const wsA = await tracker.create('t2-f7-05-a-')
      const wsB = await tracker.create('t2-f7-05-b-')
      const hA = await createRayCordisHarness({ workspace: wsA })
      const hB = await createRayCordisHarness({ workspace: wsB })
      harnesses.push(hA, hB)

      const packDir = join(wsA.artifactsDir, 'pack-cred-file')
      hA.policy!.raySelf!.exportTeachingPack(packDir)
      await mkdir(join(packDir, 'plugins', 'sources', 'x'), { recursive: true })
      await writeFile(join(packDir, 'plugins', 'sources', 'x', 'secret.pem'), 'PRIVATE PEM', 'utf8')
      await expect(hB.policy!.raySelf!.importTeachingPack(packDir)).rejects.toThrow(/credential/i)

      const cloneDir = join(wsA.artifactsDir, 'plain-clone')
      hA.policy!.raySelf!.exportClone(cloneDir)
      const cli = await loadWorkspacePackage<{
        main: (argv?: readonly string[], env?: NodeJS.ProcessEnv) => Promise<number>
      }>('cli')
      const envB = await createIsolatedRayEnv(wsB)
      const cliRes = await captureStdoutAndStderr(() =>
        cli.main(['teach', 'import', '--ray-home', wsB.rayHome, '--source', cloneDir], envB),
      )
      expect(cliRes.result).toBe(1)
    })
  })
})
