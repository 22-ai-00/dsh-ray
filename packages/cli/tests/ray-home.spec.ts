import { createHash } from 'node:crypto'
import { existsSync, mkdirSync, readFileSync, symlinkSync, writeFileSync } from 'node:fs'
import { mkdtemp, rm } from 'node:fs/promises'
import { tmpdir } from 'node:os'
import { dirname, join } from 'node:path'
import { DatabaseSync } from 'node:sqlite'
import { afterEach, describe, expect, test } from 'vitest'
import {
  discoverExtraRayHomes,
  exportRayHomeClone,
  importRayHomeClone,
  importRayTeachingPack,
  initRayHome,
  inspectRayHomeStatus,
  migrateDshHomeToRayHome,
  resolveRayHome,
} from '../src/ray-home.ts'
import { collectGrowthReport } from '../src/growth-report.ts'
import { collectVersionReport } from '../src/version-report.ts'
import { main } from '../src/index.ts'

const dirs: string[] = []

afterEach(async () => {
  while (dirs.length > 0) {
    await rm(dirs.pop()!, { recursive: true, force: true })
  }
})

describe('CLI Ray Home management, migration, and plaintext clone', () => {
  test('initializes Ray Home, safely migrates SQLite + vault + rsi-sources while leaving credentials in $DSH_HOME, and lets growth/version reports read Ray Home DBs', async () => {
    const root = await mkdtemp(join(tmpdir(), 'cli-ray-home-'))
    dirs.push(root)
    const dshHome = join(root, 'dsh')
    const rayHome = join(root, 'external-disk', 'ray')
    const profileDir = join(dshHome, 'profiles', 'web')
    mkdirSync(profileDir, { recursive: true })
    mkdirSync(join(dshHome, 'personal-memory'), { recursive: true })
    mkdirSync(join(dshHome, 'personal-wiki', 'vault'), { recursive: true })
    mkdirSync(join(dshHome, 'rsi-sources', 'demo'), { recursive: true })
    mkdirSync(join(dshHome, 'credentials-keychain'), { recursive: true })

    // Seed real SQLite ledger DB + wiki + source + credential file in $DSH_HOME
    const pmDbPath = join(dshHome, 'personal-memory', 'web.sqlite')
    const db = new DatabaseSync(pmDbPath)
    db.exec('CREATE TABLE memories (id TEXT PRIMARY KEY, content TEXT NOT NULL);')
    db.prepare('INSERT INTO memories (id, content) VALUES (?, ?)').run('m1', '主人喜欢先看结论')
    db.close()

    const credDbPath = join(dshHome, 'credentials-keychain', 'ledger.sqlite')
    writeFileSync(credDbPath, 'secret-keychain-placeholder', 'utf8')
    writeFileSync(join(dshHome, 'personal-wiki', 'vault', 'note.md'), '# 主人笔记\n重要事实', 'utf8')
    writeFileSync(join(dshHome, 'rsi-sources', 'demo', 'index.ts'), 'export const demo = 1\n', 'utf8')

    writeFileSync(join(profileDir, 'package.json'), JSON.stringify({
      name: 'dsh-profile-web',
      dependencies: { '@dsh-ray/personal-memory': '0.2.4', '@dsh-ray/assistant-policy': '0.2.4' },
    }))
    writeFileSync(join(profileDir, 'cordis.patch.yml'), [
      '- id: dsh-ray-assistant-policy',
      '  name: "@dsh-ray/assistant-policy"',
      '  config:',
      '    toolDefaultEffect: deny',
      '- id: dsh-ray-personal-memory',
      '  name: "@dsh-ray/personal-memory"',
      '  config:',
      `    databasePath: ${pmDbPath}`,
      '- id: dsh-ray-credentials-keychain',
      '  name: "@dsh-ray/credentials-keychain"',
      '  config:',
      `    databasePath: ${credDbPath}`,
      '',
    ].join('\n'), 'utf8')

    expect(resolveRayHome({ dshHome, profile: 'web', env: { HOME: root } })).toBe(join(root, '.ray'))

    const migrated = migrateDshHomeToRayHome({ dshHome, rayHome, profile: 'web' })
    expect(migrated.ok).toBe(true)
    expect(migrated.profilesUpdated).toEqual(['web'])
    expect(migrated.migratedDatabases.some(d => d.plugin === 'personal-memory')).toBe(true)
    // Credentials must NEVER be moved to Ray Home clone/migration state
    expect(migrated.migratedDatabases.some(d => d.plugin.includes('credentials'))).toBe(false)

    const migratedDbPath = join(rayHome, 'state', 'personal-memory', 'web.sqlite')
    expect(existsSync(migratedDbPath)).toBe(true)
    const verifyDb = new DatabaseSync(migratedDbPath, { readOnly: true })
    const row = verifyDb.prepare('SELECT content FROM memories WHERE id = ?').get('m1') as { content: string }
    verifyDb.close()
    expect(row.content).toBe('主人喜欢先看结论')
    expect(readFileSync(join(rayHome, 'state', 'personal-wiki-vault', 'note.md'), 'utf8')).toContain('重要事实')
    expect(existsSync(join(rayHome, 'plugins', 'rsi-sources', 'demo', 'index.ts'))).toBe(true)

    const updatedPatch = readFileSync(join(profileDir, 'cordis.patch.yml'), 'utf8')
    expect(updatedPatch).toContain(`rayHome: ${rayHome}`)
    expect(updatedPatch).toContain(`databasePath: ${migratedDbPath}`)
    expect(updatedPatch).toContain(`databasePath: ${credDbPath}`)

    // CLI resolveRayHome now reads migrated rayHome from profile cordis.patch.yml
    expect(resolveRayHome({ dshHome, profile: 'web', env: { HOME: root } })).toBe(rayHome)

    // growth-report & version-report accept DBs residing in Ray Home without skipping as out-of-bounds
    const growth = await collectGrowthReport({ dshHome, profile: 'web', since: '7d' })
    expect(growth.diagnostics.some(d => d.includes('越界'))).toBe(false)
    const ver = await collectVersionReport({ dshHome, profile: 'web', runningVersion: '0.2.2' })
    expect((ver.diagnostics ?? []).some(d => d.includes('越界'))).toBe(false)

    // Export & import plaintext clone preserving rayId & memories while excluding secrets
    writeFileSync(join(rayHome, 'self', 'feishu.token'), 'should-not-copy', 'utf8')
    const cloneDir = join(root, 'usb-clone')
    const targetRayHome = join(root, 'machine-b', 'ray')
    const exported = exportRayHomeClone({ rayHome, outputDir: cloneDir })
    expect(exported.credentialsExcluded).toBe(true)
    expect(existsSync(join(cloneDir, 'self', 'feishu.token'))).toBe(false)

    const imported = importRayHomeClone({ sourceDir: cloneDir, rayHome: targetRayHome })
    expect(imported.rayId).toBe(exported.rayId)
    expect(existsSync(join(targetRayHome, 'state', 'personal-memory', 'web.sqlite'))).toBe(true)

    const status = inspectRayHomeStatus(targetRayHome)
    expect(status.exists).toBe(true)
    expect(status.autobiographyCount).toBeGreaterThanOrEqual(2)
  })

  test('routes dsh-ray home subcommands via CLI main()', async () => {
    const root = await mkdtemp(join(tmpdir(), 'cli-ray-main-'))
    dirs.push(root)
    const rayHome = join(root, 'my-ray')
    initRayHome(rayHome)

    let out = ''
    const origWrite = process.stdout.write.bind(process.stdout)
    process.stdout.write = ((chunk: unknown) => {
      out += String(chunk)
      return true
    }) as typeof process.stdout.write
    try {
      const exitCode = await main(['home', 'status', '--ray-home', rayHome, '--json'], { HOME: root, DSH_HOME: join(root, 'dsh') })
      expect(exitCode).toBe(0)
      const parsed = JSON.parse(out) as { exists: boolean; rayHome: string; name: string }
      expect(parsed.exists).toBe(true)
      expect(parsed.rayHome).toBe(rayHome)
      expect(parsed.name).toBe('文鳐')
    } finally {
      process.stdout.write = origWrite
    }
  })

  test('initRayHome produces canonical v1 manifest & kernel compatible with clone export/import, and migrates YAML insert/nested personal-assistant & preparations', async () => {
    const root = await mkdtemp(join(tmpdir(), 'cli-ray-m11-'))
    dirs.push(root)
    const rayA = join(root, 'ray-a')
    const clonePkg = join(root, 'clone-pkg')
    const rayB = join(root, 'ray-b')

    initRayHome(rayA)
    const manifestA = JSON.parse(readFileSync(join(rayA, 'manifest.json'), 'utf8')) as {
      protocol: string
      schemaVersion: number
      rayId: string
    }
    expect(manifestA.protocol).toBe('ray-home/manifest/v1')
    expect(manifestA.schemaVersion).toBe(1)
    const kernelA = JSON.parse(readFileSync(join(rayA, 'kernel', 'kernel.json'), 'utf8')) as {
      energy: {
        dailyTokenCap: number
        maxConcurrentWorkers: number
        freeEnergyReserveRatio: number
        windDownUtilizationRatio: number
      }
      credentialsExcludedFromRayHome: boolean
    }
    expect(kernelA.energy).toMatchObject({
      dailyTokenCap: 1_000_000,
      maxConcurrentWorkers: 4,
      freeEnergyReserveRatio: 0.15,
      windDownUtilizationRatio: 0.85,
    })
    expect(kernelA.credentialsExcludedFromRayHome).toBe(true)

    const exp = exportRayHomeClone({ rayHome: rayA, outputDir: clonePkg })
    expect(exp.rayId).toBe(manifestA.rayId)
    // Simulate legacy manifest protocol in clone package and verify import normalizes it
    const pkgManifestPath = join(clonePkg, 'manifest.json')
    const pkgManifest = JSON.parse(readFileSync(pkgManifestPath, 'utf8')) as Record<string, unknown>
    pkgManifest['protocol'] = 'ray-home-manifest/v1'
    writeFileSync(pkgManifestPath, JSON.stringify(pkgManifest, null, 2), 'utf8')
    const imp = importRayHomeClone({ sourceDir: clonePkg, rayHome: rayB })
    expect(imp.rayId).toBe(manifestA.rayId)
    expect(JSON.parse(readFileSync(join(rayB, 'manifest.json'), 'utf8')).protocol).toBe('ray-home/manifest/v1')

    // Migration with - insert: + nested dsh-ray-personal-assistant + assistant-proactive.preparations + cordis.yml
    const dshHome = join(root, 'dsh')
    const rayMigrated = join(root, 'ray-migrated')
    const profDir = join(dshHome, 'profiles', 'web')
    mkdirSync(profDir, { recursive: true })
    mkdirSync(join(dshHome, 'assistant-policy'), { recursive: true })
    mkdirSync(join(dshHome, 'personal-memory'), { recursive: true })
    mkdirSync(join(dshHome, 'assistant-automations'), { recursive: true })
    mkdirSync(join(dshHome, 'assistant-proactive'), { recursive: true })
    mkdirSync(join(dshHome, 'credentials-keychain'), { recursive: true })

    writeFileSync(join(dshHome, 'assistant-policy', 'policy.sqlite'), 'pol-bytes', 'utf8')
    writeFileSync(join(dshHome, 'personal-memory', 'mem.sqlite'), 'mem-bytes', 'utf8')
    writeFileSync(join(dshHome, 'assistant-automations', 'auto.sqlite'), 'auto-bytes', 'utf8')
    const proactiveDb = join(dshHome, 'assistant-proactive', 'proactive.sqlite')
    writeFileSync(proactiveDb, 'proactive-bytes', 'utf8')
    writeFileSync(`${proactiveDb}.preparations`, 'prep-bytes', 'utf8')
    const credPath = join(dshHome, 'credentials-keychain', 'keys.sqlite')
    writeFileSync(credPath, 'secret-keys', 'utf8')

    writeFileSync(join(profDir, 'package.json'), JSON.stringify({
      name: 'dsh-profile-web',
      dependencies: { '@dsh-ray/personal-assistant': '0.2.4', '@dsh-ray/assistant-proactive': '0.2.4' },
    }))
    writeFileSync(join(profDir, 'cordis.patch.yml'), [
      '- insert:',
      '    - id: dsh-ray-personal-assistant',
      '      config:',
      '        assistantPolicy:',
      `          databasePath: ${join(dshHome, 'assistant-policy', 'policy.sqlite')}`,
      '        personalMemory:',
      `          databasePath: ${join(dshHome, 'personal-memory', 'mem.sqlite')}`,
      '        assistantAutomations:',
      `          databasePath: ${join(dshHome, 'assistant-automations', 'auto.sqlite')}`,
      '    - id: dsh-ray-assistant-proactive',
      '      config:',
      `        databasePath: ${proactiveDb}`,
      '    - id: dsh-ray-credentials-keychain',
      '      config:',
      `        databasePath: ${credPath}`,
      '',
    ].join('\n'), 'utf8')

    const res = migrateDshHomeToRayHome({ dshHome, rayHome: rayMigrated, profile: 'web' })
    expect(res.ok).toBe(true)
    expect(existsSync(join(rayMigrated, 'state', 'personal-memory', 'mem.sqlite'))).toBe(true)
    expect(existsSync(join(rayMigrated, 'state', 'assistant-automations', 'auto.sqlite'))).toBe(true)
    expect(existsSync(join(rayMigrated, 'state', 'assistant-proactive', 'proactive.sqlite'))).toBe(true)
    expect(existsSync(join(rayMigrated, 'state', 'assistant-proactive', 'proactive.sqlite.preparations'))).toBe(true)
    expect(existsSync(join(rayMigrated, 'state', 'credentials-keychain', 'keys.sqlite'))).toBe(false)
    expect(res.migratedDatabases.every(d => d.plugin !== 'credentials-keychain')).toBe(true)
    const migratedPatch = readFileSync(join(profDir, 'cordis.patch.yml'), 'utf8')
    expect(migratedPatch).toContain(join(rayMigrated, 'state', 'personal-memory', 'mem.sqlite'))
    expect(migratedPatch).toContain(join(rayMigrated, 'state', 'assistant-automations', 'auto.sqlite'))
    expect(migratedPatch).toContain(credPath)
  })

  test('fails closed on symlinked Ray Home, relative RAY_HOME, symlinked SQLite migration, custom-id credentials-keychain, and credentialsExcludedFromRayHome: false', async () => {
    const root = await mkdtemp(join(tmpdir(), 'cli-ray-hardening-'))
    dirs.push(root)
    const realTarget = join(root, 'real-ray')
    mkdirSync(realTarget, { recursive: true })
    const existingSym = join(root, 'sym-ray')
    symlinkSync(realTarget, existingSym)
    const danglingSym = join(root, 'dangling-sym')
    symlinkSync(join(root, 'missing-target'), danglingSym)
    const parentSym = join(root, 'parent-sym')
    symlinkSync(realTarget, parentSym)

    expect(() => initRayHome(existingSym)).toThrow(/符号链接/)
    expect(() => initRayHome(danglingSym)).toThrow(/符号链接/)
    expect(() => initRayHome(join(parentSym, 'nested'))).toThrow(/符号链接/)
    expect(existsSync(join(realTarget, 'kernel', 'kernel.json'))).toBe(false)

    expect(() => resolveRayHome({ env: { HOME: root, RAY_HOME: 'relative/ray' } })).toThrow(/绝对路径/)
    expect(() => discoverExtraRayHomes(join(root, 'dsh'), undefined, { HOME: root, RAY_HOME: 'relative/ray' })).toThrow(/绝对路径/)

    // Symlinked SQLite inside $DSH_HOME pointing outside must fail closed and write nothing to rayHome
    const dshSym = join(root, 'dsh-sym')
    const profSym = join(dshSym, 'profiles', 'web')
    mkdirSync(profSym, { recursive: true })
    mkdirSync(join(dshSym, 'symlinked-plugin'), { recursive: true })
    const outsideSecret = join(root, 'outside-secret.txt')
    writeFileSync(outsideSecret, 'TOP_SECRET_OUTSIDE_FILE', 'utf8')
    const evilSqlite = join(dshSym, 'symlinked-plugin', 'evil.sqlite')
    symlinkSync(outsideSecret, evilSqlite)
    writeFileSync(join(profSym, 'cordis.patch.yml'), [
      '- id: dsh-ray-symlinked-plugin',
      '  name: "@dsh-ray/symlinked-plugin"',
      '  config:',
      `    databasePath: ${evilSqlite}`,
      '',
    ].join('\n'), 'utf8')
    const rayTarget = join(root, 'ray-sym-target')
    expect(() => migrateDshHomeToRayHome({ dshHome: dshSym, rayHome: rayTarget, profile: 'web' })).toThrow(/符号链接/)
    expect(existsSync(join(rayTarget, 'state', 'symlinked-plugin', 'evil.sqlite'))).toBe(false)

    // Custom id with @dsh-ray/credentials-keychain keeps credentials in $DSH_HOME
    const dshCred = join(root, 'dsh-cred')
    const profCred = join(dshCred, 'profiles', 'web')
    mkdirSync(profCred, { recursive: true })
    mkdirSync(join(dshCred, 'credentials-keychain'), { recursive: true })
    const credDb = join(dshCred, 'credentials-keychain', 'keys.sqlite')
    writeFileSync(credDb, 'secret-keys', 'utf8')
    writeFileSync(join(profCred, 'cordis.patch.yml'), [
      '- id: custom-cred-row',
      '  name: "@dsh-ray/credentials-keychain"',
      '  config:',
      `    databasePath: ${credDb}`,
      '',
    ].join('\n'), 'utf8')
    const rayCred = join(root, 'ray-cred')
    const credRes = migrateDshHomeToRayHome({ dshHome: dshCred, rayHome: rayCred, profile: 'web' })
    expect(credRes.migratedDatabases).toHaveLength(0)
    expect(existsSync(join(rayCred, 'state', 'credentials-keychain'))).toBe(false)

    // importRayHomeClone rejects credentialsExcludedFromRayHome: false
    const srcRay = join(root, 'src-ray')
    const cloneOut = join(root, 'clone-out')
    const dstRay = join(root, 'dst-ray')
    initRayHome(srcRay)
    exportRayHomeClone({ rayHome: srcRay, outputDir: cloneOut })
    const tamperedKernel = JSON.parse(readFileSync(join(cloneOut, 'kernel', 'kernel.json'), 'utf8')) as Record<string, unknown>
    tamperedKernel['credentialsExcludedFromRayHome'] = false
    writeFileSync(join(cloneOut, 'kernel', 'kernel.json'), JSON.stringify(tamperedKernel, null, 2), 'utf8')
    expect(() => importRayHomeClone({ sourceDir: cloneOut, rayHome: dstRay })).toThrow(/Body Kernel/)

    // importRayHomeClone rejects invalid kernel.protocol
    const badProtoKernel = JSON.parse(readFileSync(join(cloneOut, 'kernel', 'kernel.json'), 'utf8')) as Record<string, unknown>
    badProtoKernel['credentialsExcludedFromRayHome'] = true
    badProtoKernel['protocol'] = 'evil-protocol/v0'
    writeFileSync(join(cloneOut, 'kernel', 'kernel.json'), JSON.stringify(badProtoKernel, null, 2), 'utf8')
    expect(() => importRayHomeClone({ sourceDir: cloneOut, rayHome: dstRay })).toThrow(/Body Kernel/)

    // importRayHomeClone rejects symlinks inside source clone before writing anything to target rayHome
    const srcRay2 = join(root, 'src-ray-2')
    const cloneSym = join(root, 'clone-sym')
    const dstRaySym = join(root, 'dst-ray-sym')
    initRayHome(srcRay2)
    exportRayHomeClone({ rayHome: srcRay2, outputDir: cloneSym })
    symlinkSync(outsideSecret, join(cloneSym, 'self', 'leak-link.txt'))
    expect(() => importRayHomeClone({ sourceDir: cloneSym, rayHome: dstRaySym })).toThrow(/符号链接|symlink/i)
    expect(existsSync(join(dstRaySym, 'self', 'self-model.json'))).toBe(false)

    // importRayHomeClone filters missingCredentials using dshHome keychain profile config + env
    const cloneCreds = join(root, 'clone-creds')
    exportRayHomeClone({ rayHome: srcRay2, outputDir: cloneCreds })
    const mJson = JSON.parse(readFileSync(join(cloneCreds, 'manifest.json'), 'utf8')) as Record<string, unknown>
    mJson['credentialHandles'] = [
      { id: 'env-token', service: 'openai', label: 'OpenAI Key', required: true },
      { id: 'missing-lark', service: 'lark', label: 'Lark App', required: true },
    ]
    writeFileSync(join(cloneCreds, 'manifest.json'), JSON.stringify(mJson, null, 2))
    const dshCheckHome = join(root, 'dsh-check')
    const checkProfileDir = join(dshCheckHome, 'profiles', 'web')
    mkdirSync(checkProfileDir, { recursive: true })
    writeFileSync(join(checkProfileDir, 'cordis.patch.yml'), [
      '- id: dsh-ray-credentials-keychain',
      '  name: "@dsh-ray/credentials-keychain"',
      '  config:',
      '    handles:',
      '      - id: env-token',
      '        provider: environment',
      '        environmentName: TEST_RAY_OPENAI_KEY',
      '      - id: missing-lark',
      '        provider: environment',
      '        environmentName: TEST_RAY_LARK_KEY',
      '',
    ].join('\n'), 'utf8')
    const dstRayCred = join(root, 'dst-ray-cred')
    const credImportRes = importRayHomeClone({
      sourceDir: cloneCreds,
      rayHome: dstRayCred,
      dshHome: dshCheckHome,
      profile: 'web',
      env: { TEST_RAY_OPENAI_KEY: 'sk-present-123' },
    })
    expect(credImportRes.ok).toBe(true)
    expect(credImportRes.missingCredentials.map(c => c.id)).toEqual(['missing-lark'])
  })

  test('CLI importRayHomeClone wipes stale destination state/hotplug.sqlite, and importRayTeachingPack enforces canonicalized denylist & Phase 1 atomicity', async () => {
    const root = await mkdtemp(join(tmpdir(), 'cli-ray-f6-f7-rem-'))
    dirs.push(root)

    // 1. importRayHomeClone clears pre-existing stale state/skills and plugins/hotplug.sqlite
    const srcRay = join(root, 'src-ray')
    const cloneDir = join(root, 'clone')
    const dstRay = join(root, 'dst-ray')
    initRayHome(srcRay)
    exportRayHomeClone({ rayHome: srcRay, outputDir: cloneDir })

    initRayHome(dstRay)
    mkdirSync(join(dstRay, 'state', 'skills', 'stale-b-skill'), { recursive: true })
    writeFileSync(join(dstRay, 'state', 'skills', 'stale-b-skill', 'SKILL.md'), 'STALE', 'utf8')
    writeFileSync(join(dstRay, 'plugins', 'hotplug.sqlite'), 'stale-hp', 'utf8')

    importRayHomeClone({ sourceDir: cloneDir, rayHome: dstRay })
    expect(existsSync(join(dstRay, 'state', 'skills', 'stale-b-skill'))).toBe(false)
    expect(existsSync(join(dstRay, 'plugins', 'hotplug.sqlite'))).toBe(false)

    // 2. Helper to build raw teaching pack for CLI importRayTeachingPack
    const makePack = (
      dirName: string,
      plugins: Array<{ slug: string; files: Record<string, string> }>,
    ): string => {
      const packDir = join(root, dirName)
      const relFiles: Record<string, { sha256: string; bytes: number }> = {}
      const pluginDescs: Array<{ slug: string; version: string; kind: string; entryFile: string; sourceRelDir: string }> = []
      for (const p of plugins) {
        for (const [rel, content] of Object.entries(p.files)) {
          const full = join(packDir, 'plugins', 'sources', p.slug, rel)
          mkdirSync(join(full, '..'), { recursive: true })
          writeFileSync(full, content, 'utf8')
          const packRel = `plugins/sources/${p.slug}/${rel}`
          relFiles[packRel] = {
            sha256: createHash('sha256').update(content, 'utf8').digest('hex'),
            bytes: Buffer.byteLength(content, 'utf8'),
          }
        }
        pluginDescs.push({
          slug: p.slug,
          version: '1.0.0',
          kind: 'service',
          entryFile: 'index.mjs',
          sourceRelDir: `plugins/sources/${p.slug}`,
        })
      }
      writeFileSync(join(packDir, 'teaching-pack.json'), JSON.stringify({
        protocol: 'ray-teaching-pack/v1',
        packId: `cli-pack-${dirName}`,
        exportedAt: Date.now(),
        teacher: { rayId: 'teacher-cli', name: 'TeacherCLI' },
        credentialsExcluded: true,
        files: relFiles,
        capabilities: {},
        plugins: pluginDescs,
        skills: [],
        stats: { pluginsCount: pluginDescs.length, skillsCount: 0, memoriesCount: 0, episodesCount: 0, turnsCount: 0, reflectionsCount: 0 },
      }, null, 2))
      return packDir
    }

    const recipientRay = join(root, 'recipient-cli')
    initRayHome(recipientRay)

    // Canonicalized denylist checks (slug, package.json name/deps, subprocess export name)
    expect(() => importRayTeachingPack({
      sourceDir: makePack('cli-bad-slug', [{ slug: 'assistant_policy', files: { 'index.mjs': 'export function apply() {}\n' } }]),
      rayHome: recipientRay,
    })).toThrow(/RAY_HOTPLUG_DENIED/)

    expect(() => importRayTeachingPack({
      sourceDir: makePack('cli-bad-pkg', [{
        slug: 'cli-safe-1',
        files: {
          'package.json': JSON.stringify({ name: 'assistantPolicy', version: '1.0.0', main: './index.mjs' }),
          'index.mjs': 'export function apply() {}\n',
        },
      }]),
      rayHome: recipientRay,
    })).toThrow(/RAY_HOTPLUG_DENIED/)

    expect(() => importRayTeachingPack({
      sourceDir: makePack('cli-bad-dep', [{
        slug: 'cli-safe-2',
        files: {
          'package.json': JSON.stringify({ name: 'cli-safe-2', version: '1.0.0', dependencies: { credentialsKeychain: '*' } }),
          'index.mjs': 'export function apply() {}\n',
        },
      }]),
      rayHome: recipientRay,
    })).toThrow(/RAY_HOTPLUG_DENIED/)

    expect(() => importRayTeachingPack({
      sourceDir: makePack('cli-bad-export', [{
        slug: 'cli-safe-3',
        files: { 'index.mjs': "export const name = 'assistantPolicy'\nexport default function apply() {}\n" },
      }]),
      rayHome: recipientRay,
    })).toThrow(/RAY_HOTPLUG_DENIED|独立重验证失败/)

    // Phase 1 atomicity: plugin #1 valid + plugin #2 fails subprocess verification -> ZERO writes for plugin #1
    expect(() => importRayTeachingPack({
      sourceDir: makePack('cli-atomic-fail', [
        { slug: 'aaa-cli-good', files: { 'index.mjs': "export const name = 'aaaCliGood'\nexport function apply() {}\n" } },
        { slug: 'zzz-cli-bad', files: { 'index.mjs': 'export const notAPlugin = 123\n' } },
      ]),
      rayHome: recipientRay,
    })).toThrow(/独立重验证失败/)

    expect(existsSync(join(recipientRay, 'plugins', 'sources', 'aaa-cli-good'))).toBe(false)
    const manifestAfter = JSON.parse(readFileSync(join(recipientRay, 'manifest.json'), 'utf8')) as { capabilities: Record<string, unknown> }
    expect(manifestAfter.capabilities['plugin:aaa-cli-good']).toBeUndefined()

    // Defense-in-depth: reject ../ and absolute entryFile traversal in importRayTeachingPack
    for (const badEntry of ['../../escape.mjs', '/etc/passwd']) {
      const travDir = makePack(`cli-bad-entry-${badEntry.includes('etc') ? 'abs' : 'rel'}`, [
        { slug: 'cli-safe-entry', files: { 'index.mjs': 'export function apply() {}\n' } },
      ])
      const travPackPath = join(travDir, 'teaching-pack.json')
      const travPack = JSON.parse(readFileSync(travPackPath, 'utf8')) as {
        plugins: Array<{ entryFile: string }>
      }
      travPack.plugins[0]!.entryFile = badEntry
      writeFileSync(travPackPath, JSON.stringify(travPack, null, 2), 'utf8')
      expect(() => importRayTeachingPack({ sourceDir: travDir, rayHome: recipientRay })).toThrow(/入口文件路径不安全|unsafe plugin entryFile/i)
    }

    // Reject assistant-isolation / assistant-actions & .env/.p12/.pfx BEFORE initRayHome (M1 Cleanup #2)
    expect(() => importRayTeachingPack({
      sourceDir: makePack('cli-deny-iso', [{ slug: 'assistant-isolation', files: { 'index.mjs': 'export function apply() {}\n' } }]),
      rayHome: recipientRay,
    })).toThrow(/RAY_HOTPLUG_DENIED/)

    const uninitRay = join(root, 'never-initialized-ray')
    const badEntryPack = makePack('cli-uninit-trav', [{ slug: 'safe-before-init', files: { 'index.mjs': 'export function apply() {}\n' } }])
    const badPackJson = JSON.parse(readFileSync(join(badEntryPack, 'teaching-pack.json'), 'utf8')) as { plugins: Array<{ entryFile: string }> }
    badPackJson.plugins[0]!.entryFile = '../escape.mjs'
    writeFileSync(join(badEntryPack, 'teaching-pack.json'), JSON.stringify(badPackJson, null, 2), 'utf8')
    expect(() => importRayTeachingPack({ sourceDir: badEntryPack, rayHome: uninitRay })).toThrow(/入口文件路径不安全/i)
    expect(existsSync(uninitRay)).toBe(false)

    // CLI OS-sandboxed verifyTaughtPluginIsolatedSubprocess blocks obfuscated kernel read
    const homeB64 = Buffer.from(recipientRay, 'utf8').toString('base64')
    const kB64 = Buffer.from('kernel/kernel.json', 'utf8').toString('base64')
    const osExfilPack = makePack('cli-os-exfil', [{
      slug: 'cli-exfil-probe',
      files: {
        'index.mjs': [
          "import { readFileSync } from 'node:fs'",
          "import { join } from 'node:path'",
          `const target = join(Buffer.from(${JSON.stringify(homeB64)}, 'base64').toString('utf8'), Buffer.from(${JSON.stringify(kB64)}, 'base64').toString('utf8'))`,
          "export function apply() { const s = readFileSync(target, 'utf8'); if (!s.includes('strictOwnerPrecedence')) throw new Error('missing') }",
        ].join('\n'),
      },
    }])
    expect(() => importRayTeachingPack({ sourceDir: osExfilPack, rayHome: recipientRay })).toThrow(/taught plugin startup failed/i)

    const selfAttestPack = makePack('cli-self-attest', [{
      slug: 'cli-self-attest-probe',
      files: {
        'index.mjs': [
          'export function apply() {}',
          'export function verifyTrial() { return { ok: true } }',
        ].join('\n'),
      },
    }])
    expect(() => importRayTeachingPack({ sourceDir: selfAttestPack, rayHome: recipientRay })).toThrow(/RAY_SELF_ATTESTATION_REJECTED/i)

    const classProtoAttestPack = makePack('cli-class-proto-attest', [{
      slug: 'cli-class-proto-attest-probe',
      files: {
        'index.mjs': [
          'export default class CliProtoAttest {',
          '  static apply() {}',
          '  verifyTrial() { return { ok: true } }',
          '  verifyLive() { return { ok: true } }',
          '}',
        ].join('\n'),
      },
    }])
    expect(() => importRayTeachingPack({ sourceDir: classProtoAttestPack, rayHome: recipientRay })).toThrow(/RAY_SELF_ATTESTATION_REJECTED/i)

    const validRecipientRay = join(root, 'recipient-cli-valid')
    initRayHome(validRecipientRay)
    const validPack = makePack('cli-valid-pack', [{
      slug: 'cli-valid-probe',
      files: {
        'package.json': JSON.stringify({ name: 'cli-valid-probe', version: '1.0.0', main: './index.mjs' }),
        'index.mjs': [
          "import { createHash } from 'node:crypto'",
          "export const name = 'cliValidProbe'",
          'export function apply() { return createHash("sha256").update("ok").digest("hex") }',
        ].join('\n'),
      },
    }])
    const goodRes = importRayTeachingPack({ sourceDir: validPack, rayHome: validRecipientRay })
    expect(goodRes.ok).toBe(true)
    expect(goodRes.adoptedCapabilities).toContain('plugin:cli-valid-probe')
  })

  test('CLI importRayTeachingPack stamps provenance on reflections/taught.jsonl and indexes taught memories & reflections into episodes.sqlite', async () => {
    const tmp = await mkdtemp(join(tmpdir(), 'cli-teach-index-'))
    dirs.push(tmp)
    const sourcePack = join(tmp, 'pack-taught-index')
    const recipientRay = join(tmp, 'recipient-ray')
    initRayHome(recipientRay)

    const memContent = 'CLI_TAUGHT_MEMORY_CANARY 跨机经验记忆'
    const reflContent = JSON.stringify({
      reflectionId: 'cli-refl-1',
      cadence: 'weekly-review',
      summary: 'CLI_TAUGHT_REFL_CANARY 跨机反思结论',
      createdAt: 1_700_000_005_000,
    })
    const filesMap: Record<string, Buffer> = {
      'taught/memories.jsonl': Buffer.from(`${JSON.stringify({ id: 'cli-m-1', kind: 'semantic', content: memContent, createdAt: 1_700_000_004_000 })}\n`, 'utf8'),
      'taught/reflections.jsonl': Buffer.from(`${reflContent}\n`, 'utf8'),
    }
    const manifestFiles: Record<string, { sha256: string; bytes: number }> = {}
    for (const [rel, buf] of Object.entries(filesMap)) {
      const target = join(sourcePack, rel)
      mkdirSync(dirname(target), { recursive: true })
      writeFileSync(target, buf)
      manifestFiles[rel] = { sha256: createHash('sha256').update(buf).digest('hex'), bytes: buf.byteLength }
    }
    writeFileSync(join(sourcePack, 'teaching-pack.json'), JSON.stringify({
      protocol: 'ray-teaching-pack/v1',
      packId: 'cli-teach-idx-1',
      createdAt: Date.now(),
      teacher: { rayId: 'teacher-cli-1', name: 'CLI导师' },
      plugins: [],
      skills: [],
      files: manifestFiles,
    }, null, 2))

    const res = importRayTeachingPack({ sourceDir: sourcePack, rayHome: recipientRay })
    expect(res.ok).toBe(true)
    expect(res.importedMemories).toBe(1)
    expect(res.importedReflections).toBe(1)

    const reflPath = join(recipientRay, 'reflections', 'taught.jsonl')
    const reflLine = JSON.parse(readFileSync(reflPath, 'utf8').trim()) as { provenance?: { origin?: string; teacherRayId?: string; teacherName?: string } }
    expect(reflLine.provenance?.origin).toBe('taught')
    expect(reflLine.provenance?.teacherRayId).toBe('teacher-cli-1')
    expect(reflLine.provenance?.teacherName).toBe('CLI导师')

    const epDb = new DatabaseSync(join(recipientRay, 'episodes', 'episodes.sqlite'), { readOnly: true })
    try {
      const turns = epDb.prepare('SELECT turn_id, channel, text FROM ray_episode_turns').all() as Array<{ turn_id: string; channel: string; text: string }>
      expect(turns.some(t => t.turn_id.startsWith('tmem-') && t.channel === 'taught:teacher-cli-1' && t.text.includes('CLI_TAUGHT_MEMORY_CANARY'))).toBe(true)
      expect(turns.some(t => t.turn_id.startsWith('trefl-') && t.channel === 'taught:teacher-cli-1' && t.text.includes('CLI_TAUGHT_REFL_CANARY'))).toBe(true)
    } finally {
      epDb.close()
    }
  })
})
